// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/guard/guardtest"
	"github.com/otfabric/go-openadr/internal/ws"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// waitGoexit waits for the report of a call of callback that ended its
// goroutine with runtime.Goexit.
func waitGoexit(t *testing.T, logs *guardtest.Handler, callback string) {
	t.Helper()
	logs.Wait(t, callback+" reported", func(entries []guardtest.Entry) bool {
		for _, e := range entries {
			if e.Level == slog.LevelError && e.Attrs["callback"] == callback && e.Attrs["value"] == "runtime.Goexit" {
				return true
			}
		}
		return false
	})
}

// A read has no place in the order of writes: with NotifyReads, the
// notifications of a read are handed over without waiting for a ticket,
// for objects and for subscriptions alike.
func TestReadsAreNotifiedAtOnce(t *testing.T) {
	sender := &recordingHooks{}
	vtn := newBoundedVTN(t, server.Config{Store: storage.NewMemory(), Webhooks: sender, NotifyReads: true})
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	body := `{"clientName":"bl","objectOperations":[{"objects":["PROGRAM","SUBSCRIPTION"],"operations":["READ"],"callbackUrl":"https://example.com/hook"}]}`
	r := call(vtn, "POST", "/subscriptions", "bl", body)
	if r.status != 201 {
		t.Fatalf("subscription: %d %s", r.status, r.body)
	}
	sub, _ := r.json["id"].(string)
	for _, path := range []string{"/programs/" + id, "/subscriptions/" + sub, "/subscriptions"} {
		before := len(sender.sent())
		if r := call(vtn, "GET", path, "bl", ""); r.status != 200 {
			t.Fatalf("GET %s: %d %s", path, r.status, r.body)
		}
		settled(t, vtn)
		if got := sender.sent(); len(got) != before+1 || !strings.Contains(got[before], `"READ"`) {
			t.Errorf("GET %s notified %q", path, got[before:])
		}
	}
}

// secondGetFails is a collection of vens whose Get fails from its second
// call on, once armed.
type secondGetFails struct {
	storage.Collection[openadr.VEN, storage.VENFilter]
	armed atomic.Bool
	calls atomic.Int64
}

func (c *secondGetFails) Get(ctx context.Context, id string) (openadr.VEN, error) {
	if c.armed.Load() && c.calls.Add(1) > 1 {
		return openadr.VEN{}, openadr.ErrNotFound
	}
	return c.Collection.Get(ctx, id)
}

// A create is admitted again once it holds its reservations: a ven that is
// gone by then refuses the resource, and nothing is stored.
func TestCreateIsAdmittedAgainUnderItsReservation(t *testing.T) {
	mem := storage.NewMemory()
	vens := &secondGetFails{Collection: mem.VENs()}
	vtn := newBoundedVTN(t, server.Config{Store: writeStore{Store: mem, vens: vens}})
	r := call(vtn, "POST", "/vens", "ven", `{"objectType":"VEN_VEN_REQUEST","venName":"v"}`)
	if r.status != 201 {
		t.Fatalf("ven: %d %s", r.status, r.body)
	}
	venID, _ := r.json["id"].(string)
	vens.armed.Store(true)
	if r := call(vtn, "POST", "/resources", "ven", `{"objectType":"VEN_RESOURCE_REQUEST","resourceName":"r","venID":"`+venID+`"}`); r.status != 409 {
		t.Errorf("resource of a ven gone meanwhile: %d %s, want 409", r.status, r.body)
	}
	if list, _ := mem.Resources().List(context.Background(), storage.ResourceFilter{}); len(list) != 0 {
		t.Errorf("stored: %+v", list)
	}
}

// An update or a delete finds its object under its reservation: one that
// does not exist is 404.
func TestWritesOfNothing(t *testing.T) {
	vtn := newBoundedVTN(t, server.Config{Store: storage.NewMemory(), Webhooks: &recordingHooks{}})
	for _, method := range []string{"PUT", "DELETE"} {
		if r := call(vtn, method, "/programs/0123456789abcdef", "bl", `{"programName":"p"}`); r.status != 404 {
			t.Errorf("%s of a program that does not exist: %d %s", method, r.status, r.body)
		}
	}
	// What admits an update, under the reservation, refuses one that is
	// not a request of the kind it takes.
	r := call(vtn, "POST", "/vens", "ven", `{"objectType":"VEN_VEN_REQUEST","venName":"v"}`)
	if r.status != 201 {
		t.Fatalf("ven: %d %s", r.status, r.body)
	}
	venID, _ := r.json["id"].(string)
	if r := call(vtn, "PUT", "/vens/"+venID, "ven", `{"venName":"w"}`); r.status != 400 {
		t.Errorf("an update of a ven that is not a request: %d %s, want 400", r.status, r.body)
	}
}

// listFails is a collection of vens whose List fails, for every filter or
// only for the vens of one client, once armed.
type listFails struct {
	storage.Collection[openadr.VEN, storage.VENFilter]
	armed       atomic.Bool
	clientsOnly bool
}

func (c *listFails) List(ctx context.Context, f storage.VENFilter) ([]openadr.VEN, error) {
	if c.armed.Load() && (!c.clientsOnly || f.ClientID != "") {
		return nil, errors.New("the database is down")
	}
	return c.Collection.List(ctx, f)
}

// publisher is an MQTTPublisher that records the topics it is handed.
type publisher struct {
	mu     sync.Mutex
	topics []string
}

func (p *publisher) Publish(topic string, _ []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.topics = append(p.topics, topic)
}

func (p *publisher) published() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.topics...)
}

// A program is published to the topics of Business Logic even when the
// vens, or what one of them was granted, cannot be read for the topics of
// the vens; the failure is logged.
func TestPublishingWhenTheVENsCannotBeRead(t *testing.T) {
	for _, clientsOnly := range []bool{false, true} {
		mem := storage.NewMemory()
		vens := &listFails{Collection: mem.VENs(), clientsOnly: clientsOnly}
		pub := &publisher{}
		logs := guardtest.NewHandler()
		vtn := newBoundedVTN(t, server.Config{Store: writeStore{Store: mem, vens: vens}, Logger: logs.Logger(),
			MQTT: &server.MQTTConfig{Publisher: pub, URIs: []string{"mqtt://broker.example"}}})
		if r := call(vtn, "POST", "/vens", "bl", `{"objectType":"BL_VEN_REQUEST","venName":"v","clientID":"ven"}`); r.status != 201 {
			t.Fatalf("ven: %d %s", r.status, r.body)
		}
		vens.armed.Store(true)
		created(t, vtn, "/programs", `{"programName":"p"}`)
		settled(t, vtn)
		got := pub.published()
		if len(got) == 0 || got[len(got)-1] != "programs/create" {
			t.Errorf("clientsOnly=%v: published %q", clientsOnly, got)
		}
		if warnings(logs, "notification failed") != 1 {
			t.Errorf("clientsOnly=%v: the failure was not logged once: %+v", clientsOnly, logs.Entries())
		}
	}
}

// eventsStore replaces the collection of events of a store.
type eventsStore struct {
	storage.Store
	events storage.Collection[openadr.Event, storage.EventFilter]
}

func (s eventsStore) Events() storage.Collection[openadr.Event, storage.EventFilter] { return s.events }

// eventGetExits is a collection of events whose Get, once armed, ends its
// goroutine with runtime.Goexit.
type eventGetExits struct {
	storage.Collection[openadr.Event, storage.EventFilter]
	armed atomic.Bool
}

func (c *eventGetExits) Get(ctx context.Context, id string) (openadr.Event, error) {
	if c.armed.Load() {
		runtime.Goexit()
	}
	return c.Collection.Get(ctx, id)
}

// A report is described to its subscribers by way of its event, which is
// read within the bound of the preparation on a goroutine of its own: a
// read that does not return normally is logged, costs the report's
// notifications, and not the request.
func TestDescribingAReportThatDoesNotReturnNormally(t *testing.T) {
	mem := storage.NewMemory()
	events := &eventGetExits{Collection: mem.Events()}
	sender := &recordingHooks{}
	logs := guardtest.NewHandler()
	vtn := newBoundedVTN(t, server.Config{Store: eventsStore{Store: mem, events: events}, Webhooks: sender, Logger: logs.Logger()})
	program := created(t, vtn, "/programs", `{"programName":"p"}`)
	event := created(t, vtn, "/events", `{"programID":"`+program+`","eventName":"e"}`)
	subscribeWebhook(t, vtn, "bl", "REPORT", "CREATE", "https://example.com/hook")
	events.armed.Store(true)
	if r := call(vtn, "POST", "/reports", "ven", `{"programID":"`+program+`","eventID":"`+event+`","clientName":"c","resources":[]}`); r.status != 201 {
		t.Fatalf("report: %d %s", r.status, r.body)
	}
	waitGoexit(t, logs, "Store")
	if got := sender.sent(); len(got) != 0 {
		t.Errorf("notified %q", got)
	}
}

// An Authorizer that ends its goroutine with runtime.Goexit when asked
// about a notification refuses it; that is logged, and the write is
// answered.
func TestNotificationDecisionThatGoexits(t *testing.T) {
	sender := &recordingHooks{}
	logs := guardtest.NewHandler()
	vtn := newBoundedVTN(t, server.Config{Store: storage.NewMemory(), Webhooks: sender, Logger: logs.Logger(),
		Authorizer: func(_ context.Context, ar *server.AuthorizationRequest) error {
			if ar.Notification != nil {
				runtime.Goexit()
			}
			return nil
		}})
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")
	created(t, vtn, "/programs", `{"programName":"p"}`)
	waitGoexit(t, logs, "Config.Authorizer")
	if got := sender.sent(); len(got) != 0 {
		t.Errorf("notified %q", got)
	}
}

// What a sender says after the VTN has shut down is not taken up: the
// notification stays recorded, for the next VTN.
func TestSenderAnswerAfterShutdown(t *testing.T) {
	mem := storage.NewMemory()
	sender := &parkedSender{handed: make(chan struct{}, 16)}
	vtn := newBoundedVTN(t, server.Config{Store: mem, Outbox: mem, Webhooks: sender})
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")
	created(t, vtn, "/programs", `{"programName":"p"}`)
	select {
	case <-sender.handed:
	case <-time.After(10 * time.Second):
		t.Fatal("the notification was not handed to the sender")
	}
	if err := vtn.Close(); err != nil {
		t.Fatal(err)
	}
	sender.mu.Lock()
	done := sender.dones[0]
	sender.mu.Unlock()
	done(nil)
	if n := pending(t, mem); n != 1 {
		t.Errorf("%d recorded, want 1", n)
	}
}

// C6: the outbox gives up a Config.Now that does not return within a
// second, counts it, and takes the notification up again in a later
// round.
func TestOutboxAbandonsASlowClock(t *testing.T) {
	mem := storage.NewMemory()
	sender := &recordingHooks{}
	stuck := make(chan struct{})
	release := sync.OnceFunc(func() { close(stuck) })
	t.Cleanup(release)
	var armed atomic.Bool
	vtn := newBoundedVTN(t, server.Config{Store: mem, Outbox: mem, Webhooks: sender, RedeliverEvery: 10 * time.Millisecond,
		Now: func() time.Time {
			if calledFrom("server.(*outbox).old.func1") && armed.CompareAndSwap(true, false) {
				<-stuck
			}
			return time.Now()
		}})
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")
	armed.Store(true)
	created(t, vtn, "/programs", `{"programName":"p"}`)
	// While the call given up on runs, Config.Now is not called again: the
	// delivery waits, recorded.
	eventually(t, "a call of Config.Now refused", func() bool { return statsOf(vtn).CallsRefused > 0 })
	if n := len(sender.sent()); n != 0 {
		t.Errorf("%d sent while the clock had not returned", n)
	}
	if n := statsOf(vtn).AbandonedCallsRunning; n != 1 {
		t.Errorf("AbandonedCallsRunning = %d, want 1", n)
	}
	release()
	eventually(t, "the notification delivered after all", func() bool { return len(sender.sent()) == 1 && pending(t, mem) == 0 })
	if n := statsOf(vtn).AbandonedCalls; n != 1 {
		t.Errorf("AbandonedCalls = %d, want 1", n)
	}
}

// recordingFails is storage.Memory whose AddDelivery, once armed, panics
// or does not return until released.
type recordingFails struct {
	*storage.Memory
	panics, stalls atomic.Bool
	release        chan struct{}
}

func (o *recordingFails) AddDelivery(ctx context.Context, d storage.Delivery) error {
	if o.panics.CompareAndSwap(true, false) {
		guardtest.Stop()
	}
	if o.stalls.CompareAndSwap(true, false) {
		<-o.release
	}
	return o.Memory.AddDelivery(ctx, d)
}

// An AddDelivery that does not return normally is logged, and the
// notification is sent once, unrecorded. One that does not return within
// Config.StoreTimeout is abandoned and counted; what it records in the
// end is taken up by the outbox's next round.
func TestRecordingANotificationThatFails(t *testing.T) {
	mem := storage.NewMemory()
	box := &recordingFails{Memory: mem, release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(box.release) })
	sender := &recordingHooks{}
	logs := guardtest.NewHandler()
	vtn := newBoundedVTN(t, bounded(server.Config{Store: mem, Outbox: box, Webhooks: sender, Logger: logs.Logger(), RedeliverEvery: 10 * time.Millisecond},
		0, 300*time.Millisecond, 0))
	t.Cleanup(release)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")

	box.panics.Store(true)
	created(t, vtn, "/programs", `{"programName":"first"}`)
	logs.WaitFailures(t, "Outbox.AddDelivery", 1)
	settled(t, vtn)
	if got := sender.sent(); len(got) != 1 || !strings.Contains(got[0], `"first"`) || pending(t, mem) != 0 {
		t.Errorf("sent %q with %d recorded, want the notification sent once, unrecorded", got, pending(t, mem))
	}

	box.stalls.Store(true)
	created(t, vtn, "/programs", `{"programName":"second"}`)
	settled(t, vtn)
	if n := statsOf(vtn).AbandonedCalls; n != 1 {
		t.Errorf("AbandonedCalls = %d, want 1", n)
	}
	eventually(t, "a warning of a notification not recorded in time", func() bool { return warnings(logs, "not recorded in time") == 1 })
	release()
	eventually(t, "the notification recorded late, delivered", func() bool { return len(sender.sent()) == 2 && pending(t, mem) == 0 })
	if got := sender.sent(); !strings.Contains(got[1], `"second"`) {
		t.Errorf("sent %q", got)
	}
}

// readFails is storage.Memory whose DeliveriesTo fails once, when armed.
type readFails struct {
	*storage.Memory
	armed atomic.Bool
}

func (o *readFails) DeliveriesTo(ctx context.Context, url string) ([]storage.Delivery, error) {
	if o.armed.CompareAndSwap(true, false) {
		return nil, errors.New("the journal cannot be read")
	}
	return o.Memory.DeliveriesTo(ctx, url)
}

// When what is recorded for a callback URL cannot be read, that is
// logged and the outbox takes the URL up again in a later round.
func TestOutboxReadOfAURLThatFails(t *testing.T) {
	mem := storage.NewMemory()
	box := &readFails{Memory: mem}
	sender := &recordingHooks{}
	logs := guardtest.NewHandler()
	vtn := newBoundedVTN(t, server.Config{Store: mem, Outbox: box, Webhooks: sender, Logger: logs.Logger(), RedeliverEvery: 10 * time.Millisecond})
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")
	box.armed.Store(true)
	created(t, vtn, "/programs", `{"programName":"p"}`)
	eventually(t, "the notification delivered after all", func() bool { return len(sender.sent()) == 1 && pending(t, mem) == 0 })
	logs.Wait(t, "the failure logged", func([]guardtest.Entry) bool { return warnings(logs, "could not be read") == 1 })
}

// roundFails is storage.Memory whose Deliveries, the outbox's reading of
// all that is recorded, fails until released.
type roundFails struct {
	*storage.Memory
	failing atomic.Bool
}

func (o *roundFails) Deliveries(ctx context.Context) ([]storage.Delivery, error) {
	if o.failing.Load() {
		return nil, errors.New("the journal cannot be read")
	}
	return o.Memory.Deliveries(ctx)
}

// When what is recorded cannot be read in a round of the outbox, that is
// logged, and a later round takes it up.
func TestOutboxRoundThatFails(t *testing.T) {
	mem := storage.NewMemory()
	box := &roundFails{Memory: mem}
	box.failing.Store(true)
	sender := &recordingHooks{}
	logs := guardtest.NewHandler()
	if err := mem.AddDelivery(context.Background(), storage.Delivery{ID: "d-left", SubscriptionID: "gone",
		CallbackURL: "https://example.com/gone", Body: []byte(`{}`), Created: time.Now()}); err != nil {
		t.Fatal(err)
	}
	newBoundedVTN(t, server.Config{Store: mem, Outbox: box, Webhooks: sender, Logger: logs.Logger(), RedeliverEvery: 10 * time.Millisecond})
	logs.Wait(t, "the failure logged", func([]guardtest.Entry) bool { return warnings(logs, "could not be read") >= 1 })
	box.failing.Store(false)
	eventually(t, "what was left taken up", func() bool { return pending(t, mem) == 0 })
}

// closingMetrics are Metrics whose OnSocketClosed does not return until
// released.
type closingMetrics struct {
	fullMetrics
	closing chan struct{}
	release chan struct{}
}

func (m closingMetrics) OnSocketClosed(string) {
	close(m.closing)
	<-m.release
}

// C11: Shutdown stops waiting for a WebSocket whose end is still being
// reported when its context ends, and counts it; the connection ends once
// the report has returned.
func TestShutdownWhileAWebSocketEnds(t *testing.T) {
	m := closingMetrics{closing: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(m.release) })
	vtn := newBoundedVTN(t, server.Config{Store: storage.NewMemory(), WebSocket: &server.WebSocketConfig{}, Metrics: m})
	t.Cleanup(release)
	srv := httptest.NewServer(vtn)
	defer srv.Close()
	header := http.Header{"Authorization": {"Bearer ven"}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := ws.Dial(ctx, srv.Client(), "ws"+strings.TrimPrefix(srv.URL, "http")+"/notifiers/ws", header)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ws.CloseNormal, "") }()
	go func() {
		for {
			if _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	short, cancelShort := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancelShort()
	if err := vtn.Shutdown(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown = %v, want the end of its context", err)
	}
	arrived(t, "the end of the WebSocket reported", m.closing)
	if n := statsOf(vtn).ShutdownAbandoned; n != 1 {
		t.Errorf("ShutdownAbandoned = %d, want 1", n)
	}
	release()
	if err := vtn.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown once the report returned = %v", err)
	}
}

// C1, C7: with an Outbox, the clock that dates a notification's delivery
// is read within the bound of the preparation; one that does not answer
// in time is given up and counted, the write is answered, and the
// notification is sent once, unrecorded.
func TestNotificationClockIsBounded(t *testing.T) {
	mem := storage.NewMemory()
	sender := &recordingHooks{}
	stuck := make(chan struct{})
	t.Cleanup(sync.OnceFunc(func() { close(stuck) }))
	var armed atomic.Bool
	vtn := newBoundedVTN(t, bounded(server.Config{Store: mem, Outbox: mem, Webhooks: sender, RedeliverEvery: time.Hour,
		Now: func() time.Time {
			if calledWithin("server.(*prep).subscribers.") && armed.CompareAndSwap(true, false) {
				<-stuck
			}
			return time.Now()
		}}, 0, 0, 300*time.Millisecond))
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")
	armed.Store(true)
	start := time.Now()
	created(t, vtn, "/programs", `{"programName":"p"}`)
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("the write took %v", d)
	}
	eventually(t, "the notification sent", func() bool { return len(sender.sent()) == 1 })
	if n := statsOf(vtn).AbandonedCalls; n != 1 {
		t.Errorf("AbandonedCalls = %d, want 1", n)
	}
	if n := pending(t, mem); n != 0 {
		t.Errorf("%d recorded, want the notification sent unrecorded", n)
	}
}

// calledWithin reports whether a function whose name starts with prefix,
// such as the closures of a method, is on the stack.
func calledWithin(prefix string) bool {
	pcs := make([]uintptr, 64)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(1, pcs)])
	for {
		f, more := frames.Next()
		if strings.Contains(f.Function, prefix) {
			return true
		}
		if !more {
			return false
		}
	}
}
