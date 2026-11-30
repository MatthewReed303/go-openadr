// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"errors"
	"math"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// An object the VTN cannot encode, as a store may hold one, is described
// to the Authorizer without a copy of it.
func TestAuthorizationRequestOfAnObjectThatDoesNotEncode(t *testing.T) {
	rg := newRig(t, server.Config{})
	if err := rg.mem.Programs().Create(context.Background(), openadr.Program{Metadata: openadr.Metadata{ID: "bad"}, Name: "unencodable",
		Attributes: []openadr.ValuesMap{{Type: "X", Values: []openadr.Value{openadr.Number(math.NaN())}}}}); err != nil {
		t.Fatal(err)
	}
	var object atomic.Value
	rg.refuse(func(req *server.AuthorizationRequest) error {
		object.Store(struct{ v any }{req.Object})
		return errors.New("no")
	})
	if r := call(rg.vtn, "GET", "/programs/bad", "bl", ""); r.status != 403 {
		t.Fatalf("%d %s", r.status, r.body)
	}
	if got := object.Load().(struct{ v any }).v; got != nil {
		t.Errorf("object %+v", got)
	}
}

// goneVENs is a store whose vens cannot be read.
type goneVENs struct{ *storage.Memory }

func (g goneVENs) VENs() storage.Collection[openadr.VEN, storage.VENFilter] {
	return goneVEN{g.Memory.VENs()}
}

type goneVEN struct {
	storage.Collection[openadr.VEN, storage.VENFilter]
}

func (goneVEN) Get(context.Context, string) (openadr.VEN, error) {
	return openadr.VEN{}, openadr.ErrNotFound
}

// A resource whose ven cannot be read is still asked about for the MQTT
// topics of that ven, by the ven's ID.
func TestAuthorizerTopicOfAVENThatIsGone(t *testing.T) {
	mem := storage.NewMemory()
	ven := openadr.VEN{Metadata: openadr.Metadata{ID: "v1"}, Name: "v", ClientID: "ven"}
	if err := mem.VENs().Create(context.Background(), ven); err != nil {
		t.Fatal(err)
	}
	res := openadr.Resource{Metadata: openadr.Metadata{ID: "r1"}, Name: "r", VENID: "v1", ClientID: "ven"}
	if err := mem.Resources().Create(context.Background(), res); err != nil {
		t.Fatal(err)
	}
	var asked atomic.Bool
	vtn := newServer(t, server.Config{Store: goneVENs{mem}, MQTT: &server.MQTTConfig{Publisher: &sweepPublisher{}, URIs: []string{"mqtts://b.example"}},
		Authorizer: func(_ context.Context, req *server.AuthorizationRequest) error {
			if n := req.Notification; n != nil && n.VENID == "v1" && strings.Contains(n.Topic, "/resources") {
				asked.Store(true)
			}
			return nil
		}})
	if r := call(vtn, "DELETE", "/resources/r1", "bl", ""); r.status != 200 {
		t.Fatalf("%d %s", r.status, r.body)
	}
	if !asked.Load() {
		t.Error("the topic of the ven was not asked about")
	}
}

// A subscription whose new callback URL cannot be verified is not changed.
func TestUpdateSubscriptionThatIsNotVerified(t *testing.T) {
	mem := storage.NewMemory()
	hooks := &goexitHooks{}
	vtn := newServer(t, server.Config{Store: mem, Webhooks: hooks})
	r := call(vtn, "POST", "/subscriptions", "bl", subscriptionWith(1))
	if r.status != 201 {
		t.Fatalf("%d %s", r.status, r.body)
	}
	hooks.verify = "panic"
	body := strings.Replace(subscriptionWith(1), "example.com/0", "example.com/new", 1)
	if u := call(vtn, "PUT", "/subscriptions/"+r.json["id"].(string), "bl", body); u.status != 400 {
		t.Errorf("%d %s", u.status, u.body)
	}
	if got := call(vtn, "GET", "/subscriptions/"+r.json["id"].(string), "bl", ""); strings.Contains(got.body, "example.com/new") {
		t.Errorf("changed: %s", got.body)
	}
}

// blockingVerify holds every verification until its context ends, and
// then until released.
type blockingVerify struct {
	started atomic.Int64
	release chan struct{}
}

func (b *blockingVerify) Verify(ctx context.Context, _ string) error {
	b.started.Add(1)
	<-ctx.Done()
	<-b.release
	return ctx.Err()
}
func (*blockingVerify) Send(string, string, []byte) {}

// URLs that wait for their turn to be verified when the client goes away
// are not verified, and the request ends.
func TestVerifyWaitingWhenTheRequestEnds(t *testing.T) {
	hooks := &blockingVerify{release: make(chan struct{})}
	vtn := newServer(t, server.Config{Webhooks: hooks})
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequestWithContext(ctx, "POST", "/subscriptions", strings.NewReader(subscriptionWith(6)))
	req.Header.Set("Authorization", "Bearer bl")
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { vtn.ServeHTTP(rec, req); close(done) }()
	for hooks.started.Load() < 4 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	// The two that wait see the end of the context; the four that verify
	// return once released.
	time.Sleep(50 * time.Millisecond)
	close(hooks.release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("no answer")
	}
	if rec.Code != 503 || hooks.started.Load() != 4 {
		t.Errorf("%d, %d verified", rec.Code, hooks.started.Load())
	}
}

// failingOutbox records nothing.
type failingOutbox struct{ storage.Outbox }

func (failingOutbox) AddDelivery(context.Context, storage.Delivery) error {
	return errors.New("full")
}

// A notification the outbox cannot record is sent all the same, once.
func TestOutboxThatCannotRecord(t *testing.T) {
	mem := storage.NewMemory()
	sender := &confirming{sent: make(chan string, 4)}
	vtn := newServer(t, server.Config{Store: mem, Webhooks: sender, Outbox: failingOutbox{mem}})
	defer func() { _ = vtn.(*server.Server).Close() }()
	if r := call(vtn, "POST", "/subscriptions", "bl", subscriptionWith(1)); r.status != 201 {
		t.Fatalf("%d %s", r.status, r.body)
	}
	if r := call(vtn, "POST", "/programs", "bl", `{"programName":"p"}`); r.status != 201 {
		t.Fatalf("%d %s", r.status, r.body)
	}
	select {
	case body := <-sender.sent:
		if !strings.Contains(body, `"p"`) {
			t.Errorf("sent %s", body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("not sent")
	}
}

// An Authorizer without OnRequestDone keeps track of the request for
// itself only.
func TestAuthorizerWithoutRequestReports(t *testing.T) {
	vtn := newServer(t, server.Config{Authorizer: func(context.Context, *server.AuthorizationRequest) error { return nil }})
	if r := call(vtn, "POST", "/programs", "bl", `{"programName":"p"}`); r.status != 201 {
		t.Errorf("%d %s", r.status, r.body)
	}
}
