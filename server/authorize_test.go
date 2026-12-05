// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/auth"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// sweepHooks counts what the VTN asks of its webhook sender.
type sweepHooks struct{ verifies, sends atomic.Int64 }

func (h *sweepHooks) Verify(context.Context, string) error { h.verifies.Add(1); return nil }
func (h *sweepHooks) Send(string, string, []byte)          { h.sends.Add(1) }

// sweepPublisher counts the MQTT messages of the VTN, by topic.
type sweepPublisher struct {
	mu     sync.Mutex
	topics []string
}

func (p *sweepPublisher) Publish(topic string, _ []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.topics = append(p.topics, topic)
}

func (p *sweepPublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.topics)
}

// rigTokens are tokens, and "other", a second VEN.
var rigTokens = auth.ValidatorFunc(func(ctx context.Context, token string) (auth.Identity, error) {
	if token == "other" {
		return auth.Identity{ClientID: "other", Scopes: auth.VENScopes()}, nil
	}
	return tokens(ctx, token)
})

// fullMetrics implements Metrics and its extensions.
type fullMetrics struct{}

func (fullMetrics) OnRequest(string)                                             {}
func (fullMetrics) OnResponse(string, int, time.Duration)                        {}
func (fullMetrics) OnNotification(string, openadr.ObjectType, openadr.Operation) {}
func (fullMetrics) OnSocketOpened()                                              {}
func (fullMetrics) OnSocketClosed(string)                                        {}

// rig is a VTN with every feature, objects of every kind, and an
// Authorizer that a test can turn to refuse.
type rig struct {
	vtn    *server.Server
	mem    *storage.Memory
	hooks  *sweepHooks
	pub    *sweepPublisher
	decide atomic.Pointer[func(*server.AuthorizationRequest) error]
	asked  atomic.Int64

	mu        sync.Mutex
	decisions []server.AuthorizationDecision
	reports   []server.RequestReport

	program, event, report, ven, resource, subscription, group string
}

func newRig(t *testing.T, cfg server.Config) *rig {
	t.Helper()
	rg := &rig{mem: storage.NewMemory(), hooks: &sweepHooks{}, pub: &sweepPublisher{}}
	if cfg.Validator == nil {
		cfg.Validator, cfg.TokenURL = rigTokens, "https://idp.example/token"
	}
	cfg.Store, cfg.Webhooks = rg.mem, rg.hooks
	cfg.MQTT = &server.MQTTConfig{Publisher: rg.pub, URIs: []string{"mqtts://broker.example"}}
	cfg.WebSocket = &server.WebSocketConfig{}
	cfg.ResourceGroups = true
	cfg.Authorizer = func(_ context.Context, req *server.AuthorizationRequest) error {
		rg.asked.Add(1)
		if f := rg.decide.Load(); f != nil {
			return (*f)(req)
		}
		return nil
	}
	cfg.OnAuthorization = func(d server.AuthorizationDecision) {
		rg.mu.Lock()
		defer rg.mu.Unlock()
		rg.decisions = append(rg.decisions, d)
	}
	cfg.OnRequestDone = func(r server.RequestReport) {
		rg.mu.Lock()
		defer rg.mu.Unlock()
		rg.reports = append(rg.reports, r)
	}
	vtn, err := server.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = vtn.Close() })
	rg.vtn = vtn
	id := func(r response) string {
		t.Helper()
		if r.status != http.StatusCreated {
			t.Fatalf("seeding: %d %s", r.status, r.body)
		}
		return r.json["id"].(string)
	}
	rg.program = id(call(vtn, "POST", "/programs", "bl", `{"programName":"p"}`))
	rg.event = id(call(vtn, "POST", "/events", "bl", `{"programID":"`+rg.program+`","eventName":"e"}`))
	rg.ven = id(call(vtn, "POST", "/vens", "ven", `{"objectType":"VEN_VEN_REQUEST","venName":"v"}`))
	rg.resource = id(call(vtn, "POST", "/resources", "ven", `{"objectType":"VEN_RESOURCE_REQUEST","resourceName":"r","venID":"`+rg.ven+`"}`))
	rg.report = id(call(vtn, "POST", "/reports", "ven", rg.reportBody()))
	rg.subscription = id(call(vtn, "POST", "/subscriptions", "bl", subscriptionBody))
	rg.group = id(call(vtn, "POST", "/resource_groups", "bl", `{"resourceGroupName":"g"}`))
	settled(t, vtn)
	rg.reset()
	return rg
}

const subscriptionBody = `{"clientName":"c","objectOperations":[{"objects":["PROGRAM","EVENT","REPORT","VEN","RESOURCE","SUBSCRIPTION"],"operations":["CREATE","UPDATE","DELETE"],"callbackUrl":"https://example.com/hook"}]}`

func (rg *rig) reportBody() string {
	return `{"programID":"` + rg.program + `","eventID":"` + rg.event + `","clientName":"c","resources":[]}`
}

// refuse makes the Authorizer return err for every request; nil allows.
func (rg *rig) refuse(f func(*server.AuthorizationRequest) error) { rg.decide.Store(&f) }

func (rg *rig) reset() {
	rg.asked.Store(0)
	rg.hooks.verifies.Store(0)
	rg.hooks.sends.Store(0)
	rg.pub.mu.Lock()
	rg.pub.topics = nil
	rg.pub.mu.Unlock()
	rg.mu.Lock()
	rg.decisions, rg.reports = nil, nil
	rg.mu.Unlock()
}

func (rg *rig) lastReport() server.RequestReport {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	if len(rg.reports) == 0 {
		return server.RequestReport{}
	}
	return rg.reports[len(rg.reports)-1]
}

func (rg *rig) lastDecision() server.AuthorizationDecision {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	if len(rg.decisions) == 0 {
		return server.AuthorizationDecision{}
	}
	return rg.decisions[len(rg.decisions)-1]
}

// snapshot is everything the store holds.
func (rg *rig) snapshot(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	var b strings.Builder
	add := func(v any, err error) {
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%+v\n", v)
	}
	add(rg.mem.Programs().List(ctx, storage.ProgramFilter{}))
	add(rg.mem.Events().List(ctx, storage.EventFilter{}))
	add(rg.mem.Reports().List(ctx, storage.ReportFilter{}))
	add(rg.mem.VENs().List(ctx, storage.VENFilter{}))
	add(rg.mem.Resources().List(ctx, storage.ResourceFilter{}))
	add(rg.mem.Subscriptions().List(ctx, storage.SubscriptionFilter{}))
	add(rg.mem.ResourceGroups().List(ctx, storage.ResourceGroupFilter{}))
	return b.String()
}

// operation is one request of the sweep.
type operation struct{ method, path, token, body string }

// operations returns a request for every operation the VTN serves, each
// one that its own checks let through to the Authorizer.
func (rg *rig) operations() []operation {
	const topics = "/notifiers/mqtt/topics/"
	ops := []operation{
		{"GET", "/programs", "bl", ""},
		{"POST", "/programs", "bl", `{"programName":"p2"}`},
		{"GET", "/programs/" + rg.program, "bl", ""},
		{"PUT", "/programs/" + rg.program, "bl", `{"programName":"p3"}`},
		{"DELETE", "/programs/" + rg.program, "bl", ""},
		{"GET", "/events", "ven", ""},
		{"POST", "/events", "bl", `{"programID":"` + rg.program + `","eventName":"e2"}`},
		{"GET", "/events/" + rg.event, "ven", ""},
		{"PUT", "/events/" + rg.event, "bl", `{"programID":"` + rg.program + `","eventName":"e3"}`},
		{"DELETE", "/events/" + rg.event, "bl", ""},
		{"GET", "/reports", "ven", ""},
		{"POST", "/reports", "ven", rg.reportBody()},
		{"GET", "/reports/" + rg.report, "bl", ""},
		{"PUT", "/reports/" + rg.report, "ven", rg.reportBody()},
		{"DELETE", "/reports/" + rg.report, "ven", ""},
		{"GET", "/vens", "ven", ""},
		{"POST", "/vens", "ven", `{"objectType":"VEN_VEN_REQUEST","venName":"v2"}`},
		{"POST", "/vens", "bl", `{"objectType":"BL_VEN_REQUEST","venName":"v3","clientID":"other"}`},
		{"GET", "/vens/" + rg.ven, "ven", ""},
		{"PUT", "/vens/" + rg.ven, "ven", `{"objectType":"VEN_VEN_REQUEST","venName":"v4"}`},
		{"DELETE", "/vens/" + rg.ven, "bl", ""},
		{"GET", "/resources", "ven", ""},
		{"POST", "/resources", "ven", `{"objectType":"VEN_RESOURCE_REQUEST","resourceName":"r2","venID":"` + rg.ven + `"}`},
		{"GET", "/resources/" + rg.resource, "ven", ""},
		{"PUT", "/resources/" + rg.resource, "ven", `{"objectType":"VEN_RESOURCE_REQUEST","resourceName":"r3","venID":"` + rg.ven + `"}`},
		{"DELETE", "/resources/" + rg.resource, "ven", ""},
		{"GET", "/subscriptions", "bl", ""},
		{"POST", "/subscriptions", "ven", subscriptionBody},
		{"GET", "/subscriptions/" + rg.subscription, "bl", ""},
		{"PUT", "/subscriptions/" + rg.subscription, "bl", strings.Replace(subscriptionBody, "hook", "other", 1)},
		{"DELETE", "/subscriptions/" + rg.subscription, "bl", ""},
		{"GET", "/resource_groups", "ven", ""},
		{"POST", "/resource_groups", "bl", `{"resourceGroupName":"g2"}`},
		{"GET", "/resource_groups/" + rg.group, "bl", ""},
		{"PUT", "/resource_groups/" + rg.group, "bl", `{"resourceGroupName":"g3"}`},
		{"DELETE", "/resource_groups/" + rg.group, "bl", ""},
		{"GET", "/notifiers", "ven", ""},
		{"GET", "/notifiers/ws", "ven", ""},
		{"GET", topics + "programs/" + rg.program, "bl", ""},
		{"GET", topics + "programs/" + rg.program + "/events", "bl", ""},
		{"GET", topics + "vens/" + rg.ven, "ven", ""},
		{"GET", topics + "vens/" + rg.ven + "/events", "ven", ""},
		{"GET", topics + "vens/" + rg.ven + "/programs", "ven", ""},
		{"GET", topics + "vens/" + rg.ven + "/resources", "ven", ""},
	}
	for _, kind := range []string{"programs", "events", "reports", "subscriptions", "vens", "resources"} {
		ops = append(ops, operation{"GET", topics + kind, "bl", ""})
	}
	return ops
}

// TestAuthorizerRefuseAllSweep sends every operation of the VTN with an
// Authorizer that refuses everything: each is asked once and refused with
// a 403 Problem, and nothing is stored, verified, notified or published.
func TestAuthorizerRefuseAllSweep(t *testing.T) {
	rg := newRig(t, server.Config{NotifyReads: true})
	before := rg.snapshot(t)
	refused := errors.New("policy")
	rg.refuse(func(*server.AuthorizationRequest) error { return refused })
	for _, op := range rg.operations() {
		asked := rg.asked.Load()
		r := call(rg.vtn, op.method, op.path, op.token, op.body)
		if r.status != http.StatusForbidden || r.json["status"] != float64(403) || r.header.Get("Content-Type") != "application/json" {
			t.Errorf("%s %s: %d %s, want a 403 Problem", op.method, op.path, r.status, r.body)
		}
		if n := rg.asked.Load() - asked; n != 1 {
			t.Errorf("%s %s: the Authorizer was asked %d times", op.method, op.path, n)
		}
		d, rep := rg.lastDecision(), rg.lastReport()
		if d.Outcome != server.DecisionRefused || d.Status != 403 || !errors.Is(d.Err, refused) || d.ID == 0 || d.ID != rep.ID {
			t.Errorf("%s %s: decision %+v, report ID %d", op.method, op.path, d, rep.ID)
		}
		if rep.Outcome != server.OutcomeRefused || rep.Status != 403 || !errors.Is(rep.Err, refused) || rep.ClientID != map[string]string{"bl": "bl", "ven": "ven"}[op.token] {
			t.Errorf("%s %s: report %+v", op.method, op.path, rep)
		}
	}
	if after := rg.snapshot(t); after != before {
		t.Errorf("the store changed:\n%s\n%s", before, after)
	}
	settled(t, rg.vtn)
	if v, s, p := rg.hooks.verifies.Load(), rg.hooks.sends.Load(), rg.pub.count(); v+s != 0 || p != 0 {
		t.Errorf("verifies %d, sends %d, published %d", v, s, p)
	}
}

// TestAuthorizerSweepAllows sends the same operations with an Authorizer
// that allows: the VTN serves each of them, as without it.
func TestAuthorizerSweepAllows(t *testing.T) {
	rg := newRig(t, server.Config{})
	for _, op := range rg.operations() {
		r := call(rg.vtn, op.method, op.path, op.token, op.body)
		// Served by the VTN: the WebSocket without an upgrade answers 426,
		// and the order of the sweep makes some writes conflict (409).
		upgrade := op.path == "/notifiers/ws" && r.status == http.StatusUpgradeRequired
		if r.status >= 300 && r.status != http.StatusConflict && !upgrade {
			t.Errorf("%s %s: %d %s", op.method, op.path, r.status, r.body)
		}
		if rep := rg.lastReport(); rep.Outcome != server.OutcomeAnswered || rep.Status != r.status {
			t.Errorf("%s %s: report %+v", op.method, op.path, rep)
		}
	}
}

// The error of the Authorizer selects the answer, and its text stays in
// the VTN.
func TestAuthorizerRefusals(t *testing.T) {
	rg := newRig(t, server.Config{})
	for _, c := range []struct {
		err    error
		status int
		detail string
	}{
		{errors.New("secret reason"), 403, "the VTN refuses this operation"},
		{fmt.Errorf("x: %w", openadr.ErrNotFound), 404, ""},
		{openadr.ErrBadRequest, 400, ""},
		{openadr.ErrInvalid, 400, ""},
		{&openadr.ValidationError{Field: "eventName", Reason: "is not allowed here"}, 400, "eventName is not allowed here"},
		{openadr.ErrUnauthorized, 401, ""},
		{openadr.ErrConflict, 409, ""},
		{openadr.ErrTooManyRequests, 429, ""},
		{openadr.ErrServer, 500, ""},
		{openadr.ErrUnavailable, 503, ""},
	} {
		rg.refuse(func(*server.AuthorizationRequest) error { return c.err })
		r := call(rg.vtn, "GET", "/events/"+rg.event, "ven", "")
		if r.status != c.status || r.json["status"] != float64(c.status) || (r.json["detail"] != nil && r.json["detail"] != c.detail) || strings.Contains(r.body, "secret") {
			t.Errorf("%v: %d %s", c.err, r.status, r.body)
		}
		if c.status == 401 && r.header.Get("WWW-Authenticate") != "Bearer" {
			t.Errorf("401 without a challenge")
		}
	}
}

// What an Authorizer is told, and that it is a copy.
func TestAuthorizationRequest(t *testing.T) {
	rg := newRig(t, server.Config{})
	var got *server.AuthorizationRequest
	rg.refuse(func(req *server.AuthorizationRequest) error {
		if req.Notification != nil {
			return nil
		}
		got = req
		if rep, ok := req.Object.(openadr.Report); ok {
			rep.ClientName = "changed"
			rep.Resources = append(rep.Resources, openadr.ReportResource{ResourceName: "x"})
		}
		return nil
	})
	r := call(rg.vtn, "POST", "/reports?x=1", "ven", rg.reportBody())
	if r.status != 201 || r.json["clientName"] != "c" {
		t.Fatalf("%d %s", r.status, r.body)
	}
	rep, ok := got.Object.(openadr.Report)
	if !ok || rep.ClientID != "ven" || got.ClientID != "ven" || got.Anonymous || got.BusinessLogic ||
		got.Operation != "POST /reports" || got.ObjectType != openadr.ObjectReport || got.ObjectID != "" ||
		got.Query.Get("x") != "1" || got.RemoteAddr == "" || got.ID == 0 || !slices.Contains(got.Scopes, auth.ScopeWriteReports) {
		t.Errorf("request %+v", got)
	}
	stored, err := rg.mem.Reports().Get(context.Background(), r.json["id"].(string))
	if err != nil || stored.ClientName != "c" || len(stored.Resources) != 0 {
		t.Errorf("stored %+v, %v", stored, err)
	}
	// An update names the object, and shows it as it would be stored.
	call(rg.vtn, "PUT", "/vens/"+rg.ven, "ven", `{"objectType":"VEN_VEN_REQUEST","venName":"renamed","targets":["t"]}`)
	if v, ok := got.Object.(openadr.VEN); !ok || got.ObjectID != rg.ven || v.Name != "renamed" || v.ClientID != "ven" || len(v.Targets) != 0 || v.ID != rg.ven {
		t.Errorf("update request %+v", got)
	}
	// A search has no object.
	call(rg.vtn, "GET", "/programs", "bl", "")
	if got.Object != nil || !got.BusinessLogic || got.ObjectType != openadr.ObjectProgram {
		t.Errorf("search request %+v", got)
	}
}

// The Authorizer is supplemental: what the VTN refuses itself is refused
// before it is asked, whatever it would say.
func TestAuthorizerSupplemental(t *testing.T) {
	rg := newRig(t, server.Config{})
	rg.refuse(func(*server.AuthorizationRequest) error { return nil })
	for _, c := range []struct {
		op      operation
		status  int
		outcome server.RequestOutcome
	}{
		{operation{"GET", "/programs", "", ""}, 401, server.OutcomeUnauthenticated},
		{operation{"GET", "/programs", "nobody", ""}, 401, server.OutcomeUnauthenticated},
		{operation{"GET", "/programs", "broken", ""}, 500, server.OutcomeValidatorFailed},
		{operation{"POST", "/programs", "ven", `{"programName":"x"}`}, 403, server.OutcomeScope},
		{operation{"POST", "/vens", "ven", `{"objectType":"BL_VEN_REQUEST","venName":"x","clientID":"y"}`}, 403, server.OutcomeForbidden},
		{operation{"POST", "/resource_groups", "ven", `{"resourceGroupName":"x"}`}, 403, server.OutcomeForbidden},
		{operation{"GET", "/reports/" + rg.report, "other", ""}, 404, server.OutcomeHidden},
		{operation{"PUT", "/reports/" + rg.report, "other", rg.reportBody()}, 404, server.OutcomeHidden},
		{operation{"DELETE", "/vens/" + rg.ven, "other", ""}, 404, server.OutcomeHidden},
		{operation{"GET", "/notifiers/mqtt/topics/vens/" + rg.ven, "other", ""}, 404, server.OutcomeHidden},
		{operation{"POST", "/resources", "other", `{"objectType":"VEN_RESOURCE_REQUEST","resourceName":"x","venID":"` + rg.ven + `"}`}, 409, server.OutcomeHidden},
		{operation{"GET", "/events/xx", "ven", ""}, 404, server.OutcomeAnswered},
		{operation{"POST", "/events", "bl", `{}`}, 400, server.OutcomeAnswered},
	} {
		asked := rg.asked.Load()
		r := call(rg.vtn, c.op.method, c.op.path, c.op.token, c.op.body)
		if r.status != c.status || rg.asked.Load() != asked {
			t.Errorf("%+v: %d %s, asked %d", c.op, r.status, r.body, rg.asked.Load()-asked)
		}
		if rep := rg.lastReport(); rep.Outcome != c.outcome || rep.Status != c.status {
			t.Errorf("%+v: report %+v", c.op, rep)
		}
	}
}

// A refused notification is not sent; the subscription stays, and the
// write it is about is done.
func TestAuthorizerNotifications(t *testing.T) {
	rg := newRig(t, server.Config{})
	var mu sync.Mutex
	var notes []server.NotificationDecision
	rg.refuse(func(req *server.AuthorizationRequest) error {
		if req.Notification == nil {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		notes = append(notes, *req.Notification)
		if req.Object == nil || req.ObjectType != openadr.ObjectProgram || req.ID == 0 {
			return fmt.Errorf("unexpected request %+v", req)
		}
		return errors.New("not for you")
	})
	r := call(rg.vtn, "PUT", "/programs/"+rg.program, "bl", `{"programName":"p9"}`)
	if r.status != 200 {
		t.Fatalf("%d %s", r.status, r.body)
	}
	settled(t, rg.vtn)
	if n := rg.hooks.sends.Load(); n != 0 {
		t.Errorf("%d notifications sent", n)
	}
	mu.Lock()
	defer mu.Unlock()
	var webhook, mqtt int
	for _, nd := range notes {
		switch {
		case nd.Mechanism == server.MechanismWebhook && nd.SubscriptionID == rg.subscription && nd.CallbackURL == "https://example.com/hook" && nd.Operation == openadr.OperationUpdate:
			webhook++
		case nd.Mechanism == server.MechanismMQTT && nd.VENID == rg.ven && strings.HasPrefix(nd.Topic, "vens/"+rg.ven+"/"):
			mqtt++
		default:
			t.Errorf("notification %+v", nd)
		}
	}
	if webhook != 1 || mqtt != 1 {
		t.Errorf("asked about %d webhook and %d MQTT notifications: %+v", webhook, mqtt, notes)
	}
	// The topics of Business Logic are published: the VTN does not know
	// who reads them.
	rg.pub.mu.Lock()
	defer rg.pub.mu.Unlock()
	for _, topic := range rg.pub.topics {
		if strings.HasPrefix(topic, "vens/") {
			t.Errorf("published %s", topic)
		}
	}
	if len(rg.pub.topics) == 0 {
		t.Error("nothing published to Business Logic")
	}
	if _, err := rg.mem.Subscriptions().Get(context.Background(), rg.subscription); err != nil {
		t.Errorf("the subscription is gone: %v", err)
	}
}

// A decision that panics refuses with 500; one that calls runtime.Goexit
// is not answered. Neither has an effect, and the VTN goes on.
func TestAuthorizerPanicAndGoexit(t *testing.T) {
	rg := newRig(t, server.Config{})
	srv := httptest.NewServer(rg.vtn)
	defer srv.Close()
	before := rg.snapshot(t)
	for _, mode := range []string{"panic", "goexit"} {
		rg.refuse(func(*server.AuthorizationRequest) error {
			if mode == "panic" {
				panic("decision")
			}
			runtime.Goexit()
			return nil
		})
		status, err := post(srv.URL+"/programs", "bl", `{"programName":"x"}`)
		switch mode {
		case "panic":
			if status != 500 || err != nil {
				t.Errorf("panic: %d %v", status, err)
			}
		case "goexit":
			if err == nil {
				t.Errorf("goexit: answered %d", status)
			}
		}
		if d := rg.lastDecision(); d.Outcome != server.DecisionFailed || d.Err == nil {
			t.Errorf("%s: decision %+v", mode, d)
		}
		rep := rg.lastReport()
		if rep.Outcome != server.OutcomeRefused || (mode == "goexit") != (rep.Status == 0) {
			t.Errorf("%s: report %+v", mode, rep)
		}
	}
	if after := rg.snapshot(t); after != before {
		t.Error("the store changed")
	}
	rg.refuse(func(*server.AuthorizationRequest) error { return nil })
	if status, err := post(srv.URL+"/programs", "bl", `{"programName":"x"}`); status != 201 || err != nil {
		t.Errorf("after: %d %v", status, err)
	}
}

func post(url, token, body string) (int, error) {
	req, _ := http.NewRequest("POST", url, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// A decision that allows after Close, or after its context ended, has
// refused: 503, and no effect.
func TestAuthorizerLateDecision(t *testing.T) {
	rg := newRig(t, server.Config{})
	before := rg.snapshot(t)
	rg.refuse(func(*server.AuthorizationRequest) error {
		_ = rg.vtn.Close()
		return nil
	})
	if r := call(rg.vtn, "POST", "/programs", "bl", `{"programName":"x"}`); r.status != 503 {
		t.Errorf("after Close: %d %s", r.status, r.body)
	}
	if d, rep := rg.lastDecision(), rg.lastReport(); d.Outcome != server.DecisionEnded || !errors.Is(d.Err, server.ErrDecisionEnded) ||
		rep.Outcome != server.OutcomeDecisionEnded || rep.Status != 503 {
		t.Errorf("decision %+v, report %+v", d, rep)
	}

	rg = newRig(t, server.Config{})
	ctx, cancel := context.WithCancel(context.Background())
	rg.refuse(func(*server.AuthorizationRequest) error {
		cancel()
		return nil
	})
	req := httptest.NewRequestWithContext(ctx, "POST", "/programs", strings.NewReader(`{"programName":"x"}`))
	req.Header.Set("Authorization", "Bearer bl")
	rec := httptest.NewRecorder()
	rg.vtn.ServeHTTP(rec, req)
	if rec.Code != 503 || rg.lastDecision().Outcome != server.DecisionEnded {
		t.Errorf("after the request ended: %d", rec.Code)
	}
	if after := rg.snapshot(t); !strings.Contains(before, "Name:p ") || strings.Contains(after, "Name:x") {
		t.Error("stored after a late decision")
	}
}

// A decision that blocks holds its request, and no lock of the VTN: other
// requests, writes among them, are served meanwhile.
func TestAuthorizerBlockingHoldsItsRequest(t *testing.T) {
	rg := newRig(t, server.Config{})
	release, entered := make(chan struct{}), make(chan struct{})
	rg.refuse(func(req *server.AuthorizationRequest) error {
		if req.Operation == "POST /events" {
			close(entered)
			<-release
		}
		return nil
	})
	done := make(chan response)
	go func() {
		done <- call(rg.vtn, "POST", "/events", "bl", `{"programID":"`+rg.program+`","eventName":"held"}`)
	}()
	<-entered
	if r := call(rg.vtn, "POST", "/programs", "bl", `{"programName":"meanwhile"}`); r.status != 201 {
		t.Errorf("a write while a decision blocks: %d", r.status)
	}
	events, _ := rg.mem.Events().List(context.Background(), storage.EventFilter{})
	if len(events) != 1 {
		t.Errorf("%d events while the decision blocks", len(events))
	}
	close(release)
	if r := <-done; r.status != 201 {
		t.Errorf("held: %d", r.status)
	}
}

func TestOnAuthorizationNeedsAuthorizer(t *testing.T) {
	_, err := server.New(server.Config{Store: storage.NewMemory(), Validator: tokens, TokenURL: "https://idp.example/token",
		OnAuthorization: func(server.AuthorizationDecision) {}})
	if !errors.Is(err, openadr.ErrConfiguration) {
		t.Errorf("New: %v", err)
	}
}

// What observes the decisions and the requests cannot change them.
func TestDecisionObserversThatPanic(t *testing.T) {
	for _, mode := range []string{"panic", "goexit"} {
		stop := func() {
			if mode == "panic" {
				panic("observer")
			}
			runtime.Goexit()
		}
		vtn, err := server.New(server.Config{Store: storage.NewMemory(), Validator: tokens, TokenURL: "https://idp.example/token",
			Authorizer:      func(context.Context, *server.AuthorizationRequest) error { return nil },
			OnAuthorization: func(server.AuthorizationDecision) { stop() },
			OnRequestDone:   func(server.RequestReport) { stop() }})
		if err != nil {
			t.Fatal(err)
		}
		if r := call(vtn, "POST", "/programs", "bl", `{"programName":"x"}`); r.status != 201 {
			t.Errorf("%s: %d", mode, r.status)
		}
	}
}

func TestMetricsExtensions(t *testing.T) {
	vtn, err := server.New(server.Config{Store: storage.NewMemory(), Validator: tokens, TokenURL: "https://idp.example/token", Metrics: fullMetrics{}})
	if err != nil {
		t.Fatal(err)
	}
	if got := vtn.MetricsExtensions(); !got.Notification || !got.Socket {
		t.Errorf("full metrics: %+v", got)
	}
	// A wrapper that embeds the interface hides the extensions.
	vtn, _ = server.New(server.Config{Store: storage.NewMemory(), Validator: tokens, TokenURL: "https://idp.example/token",
		Metrics: struct{ server.Metrics }{fullMetrics{}}})
	if got := vtn.MetricsExtensions(); got.Notification || got.Socket {
		t.Errorf("wrapped metrics: %+v", got)
	}
}

func TestOutcomeStrings(t *testing.T) {
	for o := server.DecisionAllowed; o <= server.DecisionEnded+1; o++ {
		if o.String() == "" {
			t.Errorf("%d", o)
		}
	}
	for o := server.OutcomeAnswered; o <= server.OutcomeDecisionEnded+1; o++ {
		if o.String() == "" {
			t.Errorf("%d", o)
		}
	}
	if server.DecisionOutcome(99).String() != "DecisionOutcome(99)" || server.RequestOutcome(99).String() != "RequestOutcome(99)" {
		t.Error("unknown outcomes")
	}
}

// A client sees its own objects, and those of others not at all.
func TestCrossVENAccess(t *testing.T) {
	rg := newRig(t, server.Config{})
	other := id(t, call(rg.vtn, "POST", "/vens", "other", `{"objectType":"VEN_VEN_REQUEST","venName":"o"}`))
	for _, op := range []operation{
		{"GET", "/vens/" + rg.ven, "other", ""},
		{"PUT", "/vens/" + rg.ven, "other", `{"objectType":"VEN_VEN_REQUEST","venName":"stolen"}`},
		{"DELETE", "/vens/" + rg.ven, "other", ""},
		{"GET", "/resources/" + rg.resource, "other", ""},
		{"PUT", "/resources/" + rg.resource, "other", `{"objectType":"VEN_RESOURCE_REQUEST","resourceName":"x","venID":"` + other + `"}`},
		{"DELETE", "/resources/" + rg.resource, "other", ""},
		{"GET", "/reports/" + rg.report, "other", ""},
		{"PUT", "/reports/" + rg.report, "other", rg.reportBody()},
		{"DELETE", "/reports/" + rg.report, "other", ""},
		{"GET", "/subscriptions/" + rg.subscription, "ven", ""},
		{"DELETE", "/subscriptions/" + rg.subscription, "ven", ""},
		{"GET", "/notifiers/mqtt/topics/vens/" + rg.ven + "/events", "other", ""},
	} {
		r := call(rg.vtn, op.method, op.path, op.token, op.body)
		if rep := rg.lastReport(); r.status != 404 || rep.Outcome != server.OutcomeHidden || !errors.Is(rep.Err, openadr.ErrNotFound) || rep.Err.Error() == "" {
			t.Errorf("%s %s by %s: %d %s", op.method, op.path, op.token, r.status, r.body)
		}
	}
	for _, path := range []string{"/vens", "/resources", "/reports"} {
		r := call(rg.vtn, "GET", path, "other", "")
		if strings.Contains(r.body, rg.ven) || strings.Contains(r.body, rg.resource) || strings.Contains(r.body, rg.report) {
			t.Errorf("%s shows another client's objects: %s", path, r.body)
		}
	}
	// A report made by another client carries its client ID, whatever it says.
	r := call(rg.vtn, "POST", "/reports", "other", strings.Replace(rg.reportBody(), `"clientName"`, `"clientID":"ven","clientName"`, 1))
	if r.status != 201 || r.json["clientID"] != "other" {
		t.Errorf("report: %d %s", r.status, r.body)
	}
}

func id(t *testing.T, r response) string {
	t.Helper()
	if r.status != http.StatusCreated {
		t.Fatalf("%d %s", r.status, r.body)
	}
	return r.json["id"].(string)
}

// The Validator is a decision point too: one that panics refuses, one that
// accepts after the request ended has refused, and neither has an effect.
func TestValidatorFailures(t *testing.T) {
	mem := storage.NewMemory()
	var mode atomic.Value
	mode.Store("")
	var reports []server.RequestReport
	var mu sync.Mutex
	vtn, err := server.New(server.Config{Store: mem, TokenURL: "https://idp.example/token",
		Validator: auth.ValidatorFunc(func(ctx context.Context, token string) (auth.Identity, error) {
			switch mode.Load() {
			case "panic":
				panic("validator")
			case "goexit":
				runtime.Goexit()
			case "late":
				<-ctx.Done()
			}
			return tokens(ctx, token)
		}),
		OnRequestDone: func(r server.RequestReport) { mu.Lock(); reports = append(reports, r); mu.Unlock() }})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(vtn)
	defer srv.Close()
	last := func() server.RequestReport { mu.Lock(); defer mu.Unlock(); return reports[len(reports)-1] }

	mode.Store("panic")
	if status, err := post(srv.URL+"/programs", "bl", `{"programName":"x"}`); status != 500 || err != nil || last().Outcome != server.OutcomeValidatorFailed {
		t.Errorf("panic: %d %v %+v", status, err, last())
	}
	mode.Store("goexit")
	if _, err := post(srv.URL+"/programs", "bl", `{"programName":"x"}`); err == nil || last().Outcome != server.OutcomeValidatorFailed || last().Status != 0 {
		t.Errorf("goexit: %v %+v", err, last())
	}
	mode.Store("late")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "POST", "/programs", strings.NewReader(`{"programName":"x"}`))
	req.Header.Set("Authorization", "Bearer bl")
	rec := httptest.NewRecorder()
	vtn.ServeHTTP(rec, req)
	if rec.Code != 503 || last().Outcome != server.OutcomeDecisionEnded {
		t.Errorf("late: %d %+v", rec.Code, last())
	}
	if programs, _ := mem.Programs().List(context.Background(), storage.ProgramFilter{}); len(programs) != 0 {
		t.Errorf("%d programs stored", len(programs))
	}
	mode.Store("")
	if status, err := post(srv.URL+"/programs", "bl", `{"programName":"x"}`); status != 201 || err != nil || last().Outcome != server.OutcomeAnswered || last().ClientID != "bl" {
		t.Errorf("after: %d %v %+v", status, err, last())
	}
}

type panickingLimiter struct{ mode string }

func (l panickingLimiter) Allow(string, string) (bool, time.Duration) {
	switch l.mode {
	case "panic":
		panic("limiter")
	case "goexit":
		runtime.Goexit()
	}
	return false, time.Second
}

func TestLimiterFailures(t *testing.T) {
	for _, c := range []struct {
		mode   string
		status int
	}{{"panic", 500}, {"refuse", 429}, {"goexit", 0}} {
		mem := storage.NewMemory()
		var rep server.RequestReport
		vtn, err := server.New(server.Config{Store: mem, Validator: tokens, TokenURL: "https://idp.example/token",
			Limiter: panickingLimiter{c.mode}, OnRequestDone: func(r server.RequestReport) { rep = r }})
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(vtn)
		status, _ := post(srv.URL+"/programs", "bl", `{"programName":"x"}`)
		srv.Close()
		if status != c.status || rep.Outcome != server.OutcomeLimited || rep.Status != c.status {
			t.Errorf("%s: %d, report %+v", c.mode, status, rep)
		}
		if programs, _ := mem.Programs().List(context.Background(), storage.ProgramFilter{}); len(programs) != 0 {
			t.Errorf("%s: stored", c.mode)
		}
	}
}

// A request whose store does not return normally is reported as not
// answered.
func TestRequestNotAnswered(t *testing.T) {
	var rep server.RequestReport
	vtn, err := server.New(server.Config{Store: panicking{storage.NewMemory()}, Validator: tokens, TokenURL: "https://idp.example/token",
		OnRequestDone: func(r server.RequestReport) { rep = r }})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(vtn)
	defer srv.Close()
	if _, err := post(srv.URL+"/programs", "bl", `{"programName":"x"}`); err == nil {
		t.Error("answered")
	}
	if rep.Outcome != server.OutcomeNotAnswered || rep.Status != 0 || rep.ID != 1 || rep.Operation != "POST /programs" {
		t.Errorf("report %+v", rep)
	}
}

// panicking is a store whose programs panic on create.
type panicking struct{ *storage.Memory }

func (p panicking) Programs() storage.Collection[openadr.Program, storage.ProgramFilter] {
	return panickingPrograms{p.Memory.Programs()}
}

type panickingPrograms struct {
	storage.Collection[openadr.Program, storage.ProgramFilter]
}

func (panickingPrograms) Create(context.Context, openadr.Program) error { panic("store") }

// Anonymous clients are told apart from those with a token.
func TestRequestReportAnonymous(t *testing.T) {
	var rep server.RequestReport
	vtn, err := server.New(server.Config{Store: storage.NewMemory(), Validator: tokens, TokenURL: "https://idp.example/token", AllowAnonymous: true,
		OnRequestDone: func(r server.RequestReport) { rep = r }})
	if err != nil {
		t.Fatal(err)
	}
	if r := call(vtn, "GET", "/programs", "", ""); r.status != 200 || !rep.Anonymous || rep.ClientID != "" || rep.Outcome != server.OutcomeAnswered {
		t.Errorf("%d %+v", r.status, rep)
	}
	if r := call(vtn, "GET", "/reports", "", ""); r.status != 401 || rep.Outcome != server.OutcomeUnauthenticated {
		t.Errorf("%d %+v", r.status, rep)
	}
}
