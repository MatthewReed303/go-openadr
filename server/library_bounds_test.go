// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/auth"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// The tests of this file are deterministic: testing/synctest, gates and
// fakes; no network, no sleeps in real time.

// lbTokens: "bl" and "bl2" are Business Logic clients, "ven" a VEN.
var lbTokens = auth.ValidatorFunc(func(_ context.Context, token string) (auth.Identity, error) {
	switch token {
	case "bl", "bl2":
		return auth.Identity{ClientID: token, Scopes: auth.BusinessLogicScopes()}, nil
	case "ven":
		return auth.Identity{ClientID: token, Scopes: auth.VENScopes()}, nil
	}
	return auth.Identity{}, auth.ErrInvalidToken
})

type lbResponse struct {
	status int
	body   string
	json   map[string]any
}

func lbCall(h http.Handler, method, target, token, body, remote string) lbResponse {
	return lbCallContext(context.Background(), h, method, target, token, body, remote)
}

// lbCallContext is lbCall with the request's context.
func lbCallContext(ctx context.Context, h http.Handler, method, target, token, body, remote string) lbResponse {
	req := httptest.NewRequestWithContext(ctx, method, target, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if remote != "" {
		req.RemoteAddr = remote
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	raw, _ := io.ReadAll(rec.Body)
	out := lbResponse{status: rec.Code, body: string(raw)}
	_ = json.Unmarshal(raw, &out.json)
	return out
}

// lbStart runs a request, with a context that never ends, on a goroutine
// of its own; the channel gets its answer.
func lbStart(h http.Handler, method, target, token, body, remote string) <-chan lbResponse {
	ch := make(chan lbResponse, 1)
	go func() { ch <- lbCall(h, method, target, token, body, remote) }()
	return ch
}

func lbCreated(t *testing.T, h http.Handler, path, token, body string) string {
	t.Helper()
	r := lbCall(h, "POST", path, token, body, "")
	if r.status != http.StatusCreated {
		t.Fatalf("POST %s = %d %s", path, r.status, r.body)
	}
	return r.json["id"].(string)
}

// lbGate blocks every call that enters it until it is opened, whatever
// the call's context, and counts the calls inside.
type lbGate struct {
	in      atomic.Int64
	release chan struct{}
	once    sync.Once
}

func newLBGate() *lbGate { return &lbGate{release: make(chan struct{})} }

func (g *lbGate) block() {
	g.in.Add(1)
	<-g.release
	g.in.Add(-1)
}

func (g *lbGate) open() { g.once.Do(func() { close(g.release) }) }

// lbHooks is a WebhookSender that records what it is handed; Verify blocks
// in verify, when set.
type lbHooks struct {
	verify *lbGate
	mu     sync.Mutex
	sent   []string
}

func (h *lbHooks) Verify(context.Context, string) error {
	if h.verify != nil {
		h.verify.block()
	}
	return nil
}
func (h *lbHooks) Send(url, _ string, _ []byte) { h.record(url) }
func (h *lbHooks) SendConfirmed(url, _ string, _ []byte, done func(error)) {
	h.record(url)
	if done != nil {
		done(nil)
	}
}
func (h *lbHooks) record(url string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sent = append(h.sent, url)
}
func (h *lbHooks) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.sent)
}

// lbMetrics are Metrics whose OnNotification blocks.
type lbMetrics struct{ g *lbGate }

func (lbMetrics) OnRequest(string)                      {}
func (lbMetrics) OnResponse(string, int, time.Duration) {}
func (m lbMetrics) OnNotification(string, openadr.ObjectType, openadr.Operation) {
	m.g.block()
}

func lbVTN(t *testing.T, cfg server.Config) *server.Server {
	t.Helper()
	if cfg.Store == nil {
		cfg.Store = storage.NewMemory()
	}
	if cfg.Validator == nil {
		cfg.Validator = lbTokens
	}
	cfg.TokenURL = "https://idp.example/token"
	vtn, err := server.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return vtn
}

// Shutdown, with a context that never ends, waits for a callback that does
// not return only as long as its own bound: it returns an error that
// matches context.DeadlineExceeded, and counts what it left running.
func TestShutdownWithoutDeadlineIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newLBGate()
		defer g.open()
		vtn := lbVTN(t, server.Config{Webhooks: &lbHooks{}, Metrics: lbMetrics{g}})
		lbCreated(t, vtn, "/subscriptions", "bl", `{"clientName":"bl","objectOperations":[{"objects":["PROGRAM"],"operations":["CREATE"],"callbackUrl":"http://ok.test/hook"}]}`)
		lbCreated(t, vtn, "/programs", "bl", `{"programName":"p"}`)
		synctest.Wait()
		if g.in.Load() != 1 {
			t.Fatalf("OnNotification: %d inside, want 1", g.in.Load())
		}
		done := make(chan error, 1)
		go func() { done <- vtn.Shutdown(context.Background()) }()
		time.Sleep(time.Hour)
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Shutdown(context.Background()) = %v, want an error that matches context.DeadlineExceeded", err)
			}
			if st := vtn.Stats(); st.ShutdownAbandoned == 0 {
				t.Errorf("ShutdownAbandoned = 0, want what Shutdown left running counted")
			}
		default:
			t.Errorf("Shutdown(context.Background()) has not returned 1h (fake time) after it began, while OnNotification blocks")
			g.open()
			t.Log(<-done)
			return
		}
		g.open()
		synctest.Wait()
	})
}

// decisionCase is a decision hook of requests made to block.
type decisionCase struct {
	name string
	cfg  func(g *lbGate) server.Config
	// request is the request whose decision blocks.
	method, path, token, body string
	stats                     func(server.ServerDecisionStats) server.DecisionStats
}

var decisionCases = []decisionCase{{
	name: "Authorizer",
	cfg: func(g *lbGate) server.Config {
		return server.Config{Authorizer: func(_ context.Context, req *server.AuthorizationRequest) error {
			if req.Notification == nil && req.Operation == "GET /programs" {
				g.block()
			}
			return nil
		}}
	},
	method: "GET", path: "/programs", token: "ven",
	stats: func(s server.ServerDecisionStats) server.DecisionStats { return s.Authorizer },
}, {
	name: "Validator",
	cfg: func(g *lbGate) server.Config {
		return server.Config{Validator: auth.ValidatorFunc(func(ctx context.Context, token string) (auth.Identity, error) {
			if token == "stuck" {
				g.block()
				token = "ven"
			}
			return lbTokens(ctx, token)
		})}
	},
	method: "GET", path: "/programs", token: "stuck",
	stats: func(s server.ServerDecisionStats) server.DecisionStats { return s.Validator },
}, {
	name: "Limiter",
	cfg: func(g *lbGate) server.Config {
		return server.Config{Limiter: lbLimiter{g}}
	},
	method: "GET", path: "/programs", token: "ven",
	stats: func(s server.ServerDecisionStats) server.DecisionStats { return s.Limiter },
}, {
	name: "Verify",
	cfg: func(g *lbGate) server.Config {
		return server.Config{Webhooks: &lbHooks{verify: g}}
	},
	method: "POST", path: "/subscriptions", token: "bl",
	body:  `{"clientName":"bl","objectOperations":[{"objects":["PROGRAM"],"operations":["CREATE"],"callbackUrl":"http://ok.test/hook"}]}`,
	stats: func(s server.ServerDecisionStats) server.DecisionStats { return s.Verify },
}}

// lbLimiter blocks the decision about GET /programs of the VEN.
type lbLimiter struct{ g *lbGate }

func (l lbLimiter) Allow(clientID, op string) (bool, time.Duration) {
	if clientID == "ven" && op == "GET /programs" {
		l.g.block()
	}
	return true, 0
}

// A decision hook of a request that does not return refuses the request
// with 503 within DecisionTimeout, whatever the request's context: the
// request is not served, and the call is counted until it returns, and
// then as late.
func TestRequestDecisionsHaveALibraryBound(t *testing.T) {
	for _, tc := range decisionCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newLBGate()
				defer g.open()
				vtn := lbVTN(t, tc.cfg(g))
				answer := lbStart(vtn, tc.method, tc.path, tc.token, tc.body, "")
				time.Sleep(time.Hour)
				synctest.Wait()
				select {
				case r := <-answer:
					if r.status != http.StatusServiceUnavailable {
						t.Errorf("answer = %d %s, want 503", r.status, r.body)
					}
				default:
					t.Errorf("1h (fake time) after a request whose %s blocks, it is not answered (%d calls inside)", tc.name, g.in.Load())
					g.open()
					<-answer
					return
				}
				if st := tc.stats(vtn.DecisionStats()); st != (server.DecisionStats{Running: 1, Abandoned: 1, AbandonedTotal: 1}) {
					t.Errorf("DecisionStats while the call runs = %+v", st)
				}
				g.open()
				synctest.Wait()
				if st := tc.stats(vtn.DecisionStats()); st != (server.DecisionStats{AbandonedTotal: 1, Late: 1}) {
					t.Errorf("DecisionStats after the call returned = %+v", st)
				}
				if tc.name == "Verify" {
					if r := lbCall(vtn, "GET", "/subscriptions", "bl", "", ""); r.status != http.StatusOK || strings.Contains(r.body, "ok.test") {
						t.Errorf("a subscription whose callback URL was not verified in time was stored: %d %s", r.status, r.body)
					}
				}
				_ = vtn.Close()
			})
		})
	}
}

// A decision hook of a request whose context ends before the hook returns
// refuses the request when the context ends, without waiting for the
// hook: the request is not served, and the call is counted until it
// returns.
func TestRequestDecisionsEndWithTheirRequest(t *testing.T) {
	for _, tc := range decisionCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newLBGate()
				defer g.open()
				vtn := lbVTN(t, tc.cfg(g))
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				answer := make(chan lbResponse, 1)
				go func() { answer <- lbCallContext(ctx, vtn, tc.method, tc.path, tc.token, tc.body, "") }()
				time.Sleep(2 * time.Second)
				synctest.Wait()
				select {
				case r := <-answer:
					if r.status < 400 {
						t.Errorf("answer = %d %s, want a refusal", r.status, r.body)
					}
				default:
					t.Errorf("2s (fake time) after a request whose context ended after 1s, while its %s blocks, it is not answered", tc.name)
					g.open()
					<-answer
					return
				}
				if st := tc.stats(vtn.DecisionStats()); st != (server.DecisionStats{Running: 1, Abandoned: 1, AbandonedTotal: 1}) {
					t.Errorf("DecisionStats while the call runs = %+v", st)
				}
				g.open()
				synctest.Wait()
				_ = vtn.Close()
			})
		})
	}
}

// The calls of a decision hook from one source keep their places until
// they return: past 64 of them, a request from that source is refused
// without a call, while one from another source is still decided.
func TestRequestDecisionsHaveAShareBySource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newLBGate()
		defer g.open()
		vtn := lbVTN(t, server.Config{DecisionTimeout: time.Second,
			Validator: auth.ValidatorFunc(func(ctx context.Context, token string) (auth.Identity, error) {
				if token == "stuck" {
					g.block()
				}
				return lbTokens(ctx, "ven")
			})})
		const share = 64
		for range share {
			if r := <-lbStart(vtn, "GET", "/programs", "stuck", "", "192.0.2.1:1234"); r.status != http.StatusServiceUnavailable {
				t.Fatalf("answer = %d, want 503", r.status)
			}
		}
		if st := vtn.DecisionStats().Validator; st != (server.DecisionStats{Running: share, Abandoned: share, AbandonedTotal: share}) {
			t.Fatalf("DecisionStats after %d calls that do not return = %+v", share, st)
		}
		if r := <-lbStart(vtn, "GET", "/programs", "ven", "", "192.0.2.1:9999"); r.status != http.StatusServiceUnavailable {
			t.Errorf("request past the share of its source = %d, want 503", r.status)
		}
		if st := vtn.DecisionStats().Validator; st.NotCalled != 1 || st.Running != share {
			t.Errorf("DecisionStats = %+v, want NotCalled 1, Running %d", st, share)
		}
		if r := <-lbStart(vtn, "GET", "/programs", "ven", "", "198.51.100.1:1234"); r.status != http.StatusOK {
			t.Errorf("request from another source = %d %s, want 200", r.status, r.body)
		}
		g.open()
		synctest.Wait()
		if st := vtn.DecisionStats().Validator; st.Running != 0 || st.Late != share {
			t.Errorf("DecisionStats after the calls returned = %+v, want Running 0, Late %d", st, share)
		}
		_ = vtn.Close()
	})
}

// The Authorizer's decisions about notifications that ignore their context
// are given up at NotificationTimeout; while one of a subscriber runs, no
// other decision of that subscriber is asked for: such notifications are
// refused (undecided) and counted, and the goroutines left in the
// Authorizer do not grow with the writes.
func TestNotificationDecisionsHaveABudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newLBGate()
		defer g.open()
		hooks := &lbHooks{}
		vtn := lbVTN(t, server.Config{Webhooks: hooks,
			Authorizer: func(_ context.Context, req *server.AuthorizationRequest) error {
				if req.Notification != nil {
					g.block()
				}
				return nil
			}})
		var entries []string
		for i := range 16 {
			entries = append(entries, fmt.Sprintf(`{"objects":["PROGRAM"],"operations":["CREATE"],"callbackUrl":"http://ok%d.test/hook"}`, i))
		}
		lbCreated(t, vtn, "/subscriptions", "bl", `{"clientName":"bl","objectOperations":[`+strings.Join(entries, ",")+`]}`)
		const writes = 8
		for i := range writes {
			lbCreated(t, vtn, "/programs", "bl", fmt.Sprintf(`{"programName":"p%d"}`, i))
			time.Sleep(time.Hour)
			synctest.Wait()
		}
		if n := g.in.Load(); n != 1 {
			t.Errorf("%d decisions about notifications run in the Authorizer after %d writes, want 1", n, writes)
		}
		st := vtn.Stats()
		if st.AbandonedCallsRunning != 1 || st.NotificationsUndecided != 16*writes || st.CallsRefused != 16*writes-1 {
			t.Errorf("Stats = %+v, want AbandonedCallsRunning 1, NotificationsUndecided %d, CallsRefused %d", st, 16*writes, 16*writes-1)
		}
		if hooks.count() != 0 {
			t.Errorf("%d notifications handed over without a decision", hooks.count())
		}
		g.open()
		synctest.Wait()
		if st := vtn.Stats(); st.AbandonedCallsRunning != 0 {
			t.Errorf("AbandonedCallsRunning = %d after the decision returned, want 0", st.AbandonedCallsRunning)
		}
		_ = vtn.Close()
	})
}

// lbSubscriptions is a collection of subscriptions whose List blocks in g,
// whatever its context, once armed.
type lbSubscriptions struct {
	storage.Collection[storage.SubscriptionRecord, storage.SubscriptionFilter]
	armed atomic.Bool
	g     *lbGate
}

func (c *lbSubscriptions) List(ctx context.Context, f storage.SubscriptionFilter) ([]storage.SubscriptionRecord, error) {
	if c.armed.Load() {
		c.g.block()
	}
	return c.Collection.List(ctx, f)
}

type lbSubStore struct {
	storage.Store
	subs *lbSubscriptions
}

func (s lbSubStore) Subscriptions() storage.Collection[storage.SubscriptionRecord, storage.SubscriptionFilter] {
	return s.subs
}

// A store read of the preparation of notifications that ignores its
// context is given up at NotificationTimeout; while it runs, no other such
// read is made: the later writes are answered, their reads are refused
// and counted, and the goroutines left in the store do not grow with the
// writes.
func TestNotificationReadsHaveABudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newLBGate()
		defer g.open()
		mem := storage.NewMemory()
		subs := &lbSubscriptions{Collection: mem.Subscriptions(), g: g}
		vtn := lbVTN(t, server.Config{Store: lbSubStore{Store: mem, subs: subs}, Webhooks: &lbHooks{}})
		subs.armed.Store(true)
		const writes = 8
		for i := range writes {
			lbCreated(t, vtn, "/programs", "bl", fmt.Sprintf(`{"programName":"p%d"}`, i))
			time.Sleep(time.Hour)
			synctest.Wait()
		}
		if n := g.in.Load(); n != 1 {
			t.Errorf("%d reads of the preparation run in the store after %d writes, want 1", n, writes)
		}
		if st := vtn.Stats(); st.AbandonedCallsRunning != 1 || st.CallsRefused != writes-1 {
			t.Errorf("Stats = %+v, want AbandonedCallsRunning 1, CallsRefused %d", st, writes-1)
		}
		subs.armed.Store(false)
		g.open()
		synctest.Wait()
		_ = vtn.Close()
	})
}

// lbPrograms is a program collection whose Create blocks in g, whatever
// its context.
type lbPrograms struct {
	storage.Collection[openadr.Program, storage.ProgramFilter]
	g *lbGate
}

func (c *lbPrograms) Create(ctx context.Context, v openadr.Program) error {
	c.g.block()
	return c.Collection.Create(ctx, v)
}

type lbProgStore struct {
	storage.Store
	programs *lbPrograms
}

func (s lbProgStore) Programs() storage.Collection[openadr.Program, storage.ProgramFilter] {
	return s.programs
}

// The store calls of writes that ignore their context are given up at
// StoreTimeout (the write is answered 504, it may still take effect); at
// most 16 of them run: past that, a write is answered 503 at once without
// a store call, and counted.
func TestWriteStoreCallsHaveABudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newLBGate()
		defer g.open()
		mem := storage.NewMemory()
		vtn := lbVTN(t, server.Config{Store: lbProgStore{Store: mem, programs: &lbPrograms{Collection: mem.Programs(), g: g}}})
		const writes = 20
		for i := range writes {
			want := http.StatusGatewayTimeout
			if i >= 16 {
				want = http.StatusServiceUnavailable
			}
			if r := lbCall(vtn, "POST", "/programs", "bl", fmt.Sprintf(`{"programName":"p%d"}`, i), ""); r.status != want {
				t.Errorf("write %d = %d %s, want %d", i, r.status, r.body, want)
			}
		}
		if n := g.in.Load(); n != 16 {
			t.Errorf("%d store calls of writes run after %d writes whose store calls do not return, want 16", n, writes)
		}
		if st := vtn.Stats(); st.AbandonedCallsRunning != 16 || st.CallsRefused != writes-16 || st.UncertainWrites != 16 {
			t.Errorf("Stats = %+v, want AbandonedCallsRunning 16, CallsRefused %d, UncertainWrites 16", st, writes-16)
		}
		g.open()
		synctest.Wait()
		if st := vtn.Stats(); st.AbandonedCallsRunning != 0 {
			t.Errorf("AbandonedCallsRunning = %d after the store calls returned, want 0", st.AbandonedCallsRunning)
		}
		_ = vtn.Close()
	})
}

// A DecisionTimeout above MaxDecisionTimeout is refused.
func TestDecisionTimeoutHasAMaximum(t *testing.T) {
	cfg := server.Config{Store: storage.NewMemory(), Validator: lbTokens, TokenURL: "https://idp.example/token"}
	cfg.DecisionTimeout = server.MaxDecisionTimeout
	vtn, err := server.New(cfg)
	if err != nil {
		t.Fatalf("New with MaxDecisionTimeout: %v", err)
	}
	_ = vtn.Close()
	cfg.DecisionTimeout = server.MaxDecisionTimeout + time.Nanosecond
	if _, err := server.New(cfg); err == nil || !strings.Contains(err.Error(), "DecisionTimeout") {
		t.Errorf("New with a DecisionTimeout above MaxDecisionTimeout = %v, want an error about it", err)
	}
}

// The calls of Verify from one source keep their places until they return:
// past 64 of them, a subscription from that source is refused without a
// call of Verify.
func TestVerifyHasAShareBySource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newLBGate()
		defer g.open()
		vtn := lbVTN(t, server.Config{DecisionTimeout: time.Second, Webhooks: &lbHooks{verify: g}})
		body := `{"clientName":"bl","objectOperations":[{"objects":["PROGRAM"],"operations":["CREATE"],"callbackUrl":"http://ok.test/hook"}]}`
		const share = 64
		for range share {
			if r := <-lbStart(vtn, "POST", "/subscriptions", "bl", body, "192.0.2.1:1234"); r.status < 400 {
				t.Fatalf("answer = %d, want a refusal", r.status)
			}
		}
		if r := <-lbStart(vtn, "POST", "/subscriptions", "bl", body, "192.0.2.1:9999"); r.status < 400 {
			t.Errorf("subscription past the share of its source = %d, want a refusal", r.status)
		}
		if st := vtn.DecisionStats().Verify; st.NotCalled != 1 || st.Running != share {
			t.Errorf("DecisionStats = %+v, want NotCalled 1, Running %d", st, share)
		}
		g.open()
		synctest.Wait()
		_ = vtn.Close()
	})
}
