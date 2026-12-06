// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// recordingHooks is a ConfirmingSender that records what it is handed, in
// order, and confirms it at once.
type recordingHooks struct {
	mu     sync.Mutex
	bodies []string
	owners []string
}

func (*recordingHooks) Verify(context.Context, string) error { return nil }
func (h *recordingHooks) Send(_, _ string, body []byte)      { h.record("", body) }
func (h *recordingHooks) SendConfirmed(_, _ string, body []byte, done func(error)) {
	h.record("", body)
	done(nil)
}

func (h *recordingHooks) record(owner string, body []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.bodies = append(h.bodies, string(body))
	h.owners = append(h.owners, owner)
}

func (h *recordingHooks) sent() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.bodies...)
}

// ownedHooks is recordingHooks that keeps each client's notifications
// apart: the VTN hands it every one with SendFor.
type ownedHooks struct{ recordingHooks }

func (h *ownedHooks) SendFor(owner, _, _ string, body []byte, done func(error)) {
	h.record(owner, body)
	done(nil)
}

// answer waits for the answer to a request, for at most d.
func answer(t *testing.T, what string, d time.Duration, ch <-chan *httptest.ResponseRecorder) *httptest.ResponseRecorder {
	t.Helper()
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case rec := <-ch:
		return rec
	case <-timer.C:
		t.Fatalf("%s: no answer within %v", what, d)
		return nil
	}
}

// eventually waits until ok, for at most 10 seconds.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); {
		if time.Now().After(deadline) {
			t.Fatalf("waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// settled waits until vtn has handed over the notifications of the writes
// and reads it has answered, and made the observations they posted, for at
// most 10 seconds.
func settled(t *testing.T, vtn *server.Server) {
	t.Helper()
	eventually(t, "the notifications to be handed over", func() bool { return server.HandedOver(vtn) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.FlushObservations(vtn, ctx); err != nil {
		t.Fatalf("waiting for the observations: %v", err)
	}
}

// arrived waits for ch to be closed, for at most 10 seconds.
func arrived(t *testing.T, what string, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("waiting for %s", what)
	}
}

func subscribeWebhook(t *testing.T, vtn *server.Server, token, objects, operations, url string) {
	t.Helper()
	body := fmt.Sprintf(`{"clientName":%q,"objectOperations":[{"objects":[%q],"operations":[%q],"callbackUrl":%q}]}`, token, objects, operations, url)
	if r := call(vtn, "POST", "/subscriptions", token, body); r.status != 201 {
		t.Fatalf("subscription: %d %s", r.status, r.body)
	}
}

func put(vtn *server.Server, path, body string) <-chan *httptest.ResponseRecorder {
	return start(vtn, requestAs(context.Background(), "PUT", "bl", path, body))
}

func newBoundedVTN(t *testing.T, cfg server.Config) *server.Server {
	t.Helper()
	cfg.Validator, cfg.TokenURL = tokens, "https://idp.example/token"
	vtn, err := server.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = vtn.Close() })
	return vtn
}

// C1, C8 (OpenADR notifications of one object in the order of its writes):
// while the Authorizer takes its time over the notification of a first
// update of a program, a second update of it is answered, and its
// notification is handed over after the first's, so that the last one a
// subscriber gets is the program as stored.
func TestNotificationsFollowTheOrderOfWrites(t *testing.T) {
	sender := &recordingHooks{}
	entered, release := make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	var held atomic.Bool
	vtn := newBoundedVTN(t, server.Config{Store: storage.NewMemory(), Webhooks: sender,
		Authorizer: func(_ context.Context, ar *server.AuthorizationRequest) error {
			if ar.Notification != nil && strings.Contains(fmt.Sprintf("%+v", ar.Object), "first") && held.CompareAndSwap(false, true) {
				close(entered)
				<-release
			}
			return nil
		}})
	t.Cleanup(releaseOnce)
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", "https://example.com/hook")

	first := put(vtn, "/programs/"+id, `{"programName":"first"}`)
	arrived(t, "the decision about the first notification", entered)
	if r := answer(t, "a second update while the first one's notification is decided", 10*time.Second, put(vtn, "/programs/"+id, `{"programName":"second"}`)); r.Code != 200 {
		t.Fatalf("second update: %d %s", r.Code, r.Body)
	}
	if got := sender.sent(); len(got) != 0 {
		t.Errorf("handed over before the first update's notification: %q", got)
	}
	releaseOnce()
	if r := answer(t, "the first update", 10*time.Second, first); r.Code != 200 {
		t.Fatalf("first update: %d %s", r.Code, r.Body)
	}
	eventually(t, "both notifications", func() bool { return len(sender.sent()) == 2 })
	got := sender.sent()
	if !strings.Contains(got[0], `"first"`) || !strings.Contains(got[1], `"second"`) {
		t.Errorf("notified in the order %q, want first then second", got)
	}
	if r := call(vtn, "GET", "/programs/"+id, "bl", ""); r.json["programName"] != "second" {
		t.Errorf("stored: %s", r.body)
	}
}

// stuckOutbox is storage.Memory whose Deliveries, once armed, does not
// return until released, whatever its context says.
type stuckOutbox struct {
	*storage.Memory
	armed            atomic.Bool
	entered, release chan struct{}
}

func (o *stuckOutbox) Deliveries(ctx context.Context) ([]storage.Delivery, error) {
	if o.armed.CompareAndSwap(true, false) {
		close(o.entered)
		<-o.release
	}
	return o.Memory.Deliveries(ctx)
}

// C11 and C6: the outbox reads the recorded notifications on a goroutine
// of its own, within Config.StoreTimeout and until Shutdown: Close does not
// wait for a read that does not return; it gives it up at once, counted
// (ServerStats.AbandonedCalls), and the outbox stops. The read keeps its
// goroutine until it returns, and no other is made meanwhile.
func TestCloseIsBoundedWhileTheOutboxIsStuck(t *testing.T) {
	mem := storage.NewMemory()
	box := &stuckOutbox{Memory: mem, entered: make(chan struct{}), release: make(chan struct{})}
	box.armed.Store(true)
	release := sync.OnceFunc(func() { close(box.release) })
	vtn := newBoundedVTN(t, server.Config{Store: mem, Outbox: box, Webhooks: &recordingHooks{}})
	t.Cleanup(release)
	arrived(t, "the outbox reading the store", box.entered)

	closed := make(chan error, 1)
	began := time.Now()
	go func() { closed <- vtn.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close = %v, want nil: the outbox stopped within the bound", err)
		}
		if took := time.Since(began); took > 2*time.Second {
			t.Errorf("Close returned after %v, want it to give the read up at once", took)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Close did not return while the outbox was stuck")
	}
	st := statsOf(vtn)
	if st.AbandonedCalls != 1 || st.ShutdownAbandoned != 0 {
		t.Errorf("AbandonedCalls = %d, ShutdownAbandoned = %d, want 1 and 0", st.AbandonedCalls, st.ShutdownAbandoned)
	}
	release()
}

// patientOutbox is storage.Memory whose Deliveries waits for its context
// to end.
type patientOutbox struct {
	*storage.Memory
	entered chan struct{}
	once    sync.Once
}

func (o *patientOutbox) Deliveries(ctx context.Context) ([]storage.Delivery, error) {
	o.once.Do(func() { close(o.entered) })
	<-ctx.Done()
	return nil, ctx.Err()
}

// C11: the store calls of the outbox are given a context that Shutdown
// ends: a store that honours it lets Shutdown return at once, with
// nothing left behind.
func TestShutdownEndsTheStoreCallsOfTheOutbox(t *testing.T) {
	mem := storage.NewMemory()
	box := &patientOutbox{Memory: mem, entered: make(chan struct{})}
	vtn := newBoundedVTN(t, server.Config{Store: mem, Outbox: box, Webhooks: &recordingHooks{}})
	arrived(t, "the outbox reading the store", box.entered)
	done := make(chan error, 1)
	go func() { done <- shutdown(context.Background(), vtn) }()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Shutdown = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown waits for a store call that its context has ended")
	}
	if n := statsOf(vtn).ShutdownAbandoned; n != 0 {
		t.Errorf("ShutdownAbandoned = %d, want 0", n)
	}
}

// parkedSender is a ConfirmingSender that keeps the done function of
// every notification, for the test to call as a sender's worker would.
type parkedSender struct {
	mu     sync.Mutex
	dones  []func(error)
	handed chan struct{}
}

func (*parkedSender) Verify(context.Context, string) error { return nil }
func (*parkedSender) Send(string, string, []byte)          {}
func (p *parkedSender) SendConfirmed(_, _ string, _ []byte, done func(error)) {
	p.mu.Lock()
	p.dones = append(p.dones, done)
	p.mu.Unlock()
	p.handed <- struct{}{}
}

// stallingOutbox is storage.Memory whose RemoveDelivery, once armed, does
// not return until released.
type stallingOutbox struct {
	*storage.Memory
	armed   atomic.Bool
	release chan struct{}
}

func (o *stallingOutbox) RemoveDelivery(ctx context.Context, id string) error {
	if o.armed.Load() {
		<-o.release
	}
	return o.Memory.RemoveDelivery(ctx, id)
}

// stallingHandler is a slog.Handler whose Handle, once armed, does not
// return until released.
type stallingHandler struct {
	armed   atomic.Bool
	release chan struct{}
}

func (*stallingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *stallingHandler) Handle(context.Context, slog.Record) error {
	if h.armed.Load() {
		<-h.release
	}
	return nil
}
func (h *stallingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *stallingHandler) WithGroup(string) slog.Handler      { return h }

// refusedForGood is the error of a webhook that refuses a notification for
// good.
type refusedForGood struct{}

func (refusedForGood) Error() string   { return "410 Gone" }
func (refusedForGood) Permanent() bool { return true }

// C1, C8: with an Outbox, the sender's answer about a notification is
// handed to the outbox's own goroutine: the done function returns at once
// while the VTN's Logger and its Outbox do not return, and what it says
// is taken up once they do.
func TestSenderAnswerRunsNothingOnTheSenderGoroutine(t *testing.T) {
	mem := storage.NewMemory()
	box := &stallingOutbox{Memory: mem, release: make(chan struct{})}
	h := &stallingHandler{release: make(chan struct{})}
	unstall := sync.OnceFunc(func() { close(box.release); close(h.release) })
	sender := &parkedSender{handed: make(chan struct{}, 16)}
	vtn := newBoundedVTN(t, server.Config{Store: mem, Outbox: box, Webhooks: sender, Logger: slog.New(h)})
	t.Cleanup(unstall)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")
	created(t, vtn, "/programs", `{"programName":"p"}`)
	select {
	case <-sender.handed:
	case <-time.After(10 * time.Second):
		t.Fatal("the notification was not handed to the sender")
	}
	box.armed.Store(true)
	h.armed.Store(true)
	sender.mu.Lock()
	done := sender.dones[0]
	sender.mu.Unlock()

	// The sender's worker: told the webhook refused it for good, which
	// the VTN logs and forgets.
	returned := make(chan struct{})
	go func() {
		done(refusedForGood{})
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("the done function ran the VTN's Logger or Outbox on the sender's goroutine")
	}
	if n := pending(t, mem); n != 1 {
		t.Errorf("%d recorded before the outbox took the answer up, want 1", n)
	}
	unstall()
	eventually(t, "the refused notification forgotten", func() bool { return pending(t, mem) == 0 })
}

// C1, C5: a write waits for another write of the same object for at most
// Config.WriteWait, without a deadline of its own, and is then answered
// 503 and counted; writes of other objects go on meanwhile.
func TestWriteWaitBoundsTheWaitForAnObject(t *testing.T) {
	mem := storage.NewMemory()
	g := newGate()
	free := sync.OnceFunc(func() { close(g.release) })
	t.Cleanup(free)
	vtn := newBoundedVTN(t, bounded(server.Config{Store: writeStore{Store: mem, programs: gatedWrites[openadr.Program, storage.ProgramFilter]{mem.Programs(), g}}},
		300*time.Millisecond, time.Hour, 0))
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	g.armed.Store(true)
	first := put(vtn, "/programs/"+id, `{"programName":"first"}`)
	arrived(t, "the first update in the store", g.entered)

	if r := answer(t, "an update of the same object", 10*time.Second, put(vtn, "/programs/"+id, `{"programName":"second"}`)); r.Code != 503 {
		t.Errorf("second update: %d %s, want 503", r.Code, r.Body)
	}
	if n := statsOf(vtn).ReservationTimeouts; n != 1 {
		t.Errorf("ReservationTimeouts = %d, want 1", n)
	}
	if r := call(vtn, "POST", "/programs", "bl", `{"programName":"other"}`); r.status != 201 {
		t.Errorf("another program: %d %s", r.status, r.body)
	}
	free()
	if r := answer(t, "the first update", 10*time.Second, first); r.Code != 200 {
		t.Errorf("first update: %d %s", r.Code, r.Body)
	}
}

// C5: at most 16 writes wait for one object; one more is answered 503 at
// once, and counted. Those that waited are let in, one after the other.
func TestAtMostSixteenWritesWaitForAnObject(t *testing.T) {
	mem := storage.NewMemory()
	g := newGate()
	free := sync.OnceFunc(func() { close(g.release) })
	t.Cleanup(free)
	vtn := newBoundedVTN(t, bounded(server.Config{Store: writeStore{Store: mem, programs: gatedWrites[openadr.Program, storage.ProgramFilter]{mem.Programs(), g}}},
		time.Minute, time.Hour, 0))
	var waits atomic.Int64
	server.SetReserveWaiting(vtn, func() { waits.Add(1) })
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	g.armed.Store(true)
	first := put(vtn, "/programs/"+id, `{"programName":"first"}`)
	arrived(t, "the first update in the store", g.entered)

	var parked []<-chan *httptest.ResponseRecorder
	for i := range 16 {
		parked = append(parked, put(vtn, "/programs/"+id, fmt.Sprintf(`{"programName":"w%d"}`, i)))
		eventually(t, fmt.Sprintf("update %d waiting", i), func() bool { return waits.Load() == int64(i+1) })
	}
	if r := answer(t, "a seventeenth update", 5*time.Second, put(vtn, "/programs/"+id, `{"programName":"late"}`)); r.Code != 503 {
		t.Errorf("seventeenth update: %d %s, want 503", r.Code, r.Body)
	}
	if n := statsOf(vtn).ReservationsRefused; n != 1 {
		t.Errorf("ReservationsRefused = %d, want 1", n)
	}
	free()
	for i, ch := range append([]<-chan *httptest.ResponseRecorder{first}, parked...) {
		if r := answer(t, "a waiting update", 10*time.Second, ch); r.Code != 200 {
			t.Errorf("update %d: %d %s", i, r.Code, r.Body)
		}
	}
}

// failingWrites is a collection whose Update goes through a gate and then
// fails.
type failingWrites[T, F any] struct {
	storage.Collection[T, F]
	gate *gate
}

func (c failingWrites[T, F]) Update(context.Context, T) error {
	c.gate.pass()
	return errors.New("the database lost the connection")
}

// C7, C9: an update whose store does not answer within
// Config.StoreTimeout is answered 503 and counted as uncertain. It keeps
// the program reserved: another update of it is not let in until the store
// has answered. When the store then says it succeeded, its notification is
// handed over, before that of any update after it.
func TestUncertainWriteKeepsItsObjectReserved(t *testing.T) {
	mem := storage.NewMemory()
	g := newGate()
	free := sync.OnceFunc(func() { close(g.release) })
	t.Cleanup(free)
	sender := &recordingHooks{}
	vtn := newBoundedVTN(t, bounded(server.Config{Store: writeStore{Store: mem, programs: gatedWrites[openadr.Program, storage.ProgramFilter]{mem.Programs(), g}}, Webhooks: sender},
		300*time.Millisecond, 300*time.Millisecond, 0))
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", "https://example.com/hook")
	g.armed.Store(true)

	if r := answer(t, "an update whose store does not answer", 10*time.Second, put(vtn, "/programs/"+id, `{"programName":"slow"}`)); r.Code != 504 {
		t.Fatalf("update: %d %s, want 504", r.Code, r.Body)
	}
	if st := statsOf(vtn); st.UncertainWrites != 1 || st.AbandonedCalls != 1 {
		t.Errorf("UncertainWrites = %d, AbandonedCalls = %d, want 1, 1", st.UncertainWrites, st.AbandonedCalls)
	}
	if r := answer(t, "another update", 10*time.Second, put(vtn, "/programs/"+id, `{"programName":"next"}`)); r.Code != 503 {
		t.Errorf("an update while the uncertain one holds the program: %d %s, want 503", r.Code, r.Body)
	}
	if n := statsOf(vtn).ReservationTimeouts; n != 1 {
		t.Errorf("ReservationTimeouts = %d, want 1", n)
	}
	if got := sender.sent(); len(got) != 0 {
		t.Errorf("notified before the store answered: %q", got)
	}

	free()
	eventually(t, "the notification of the update that took effect late", func() bool { return len(sender.sent()) == 1 })
	if got := sender.sent(); !strings.Contains(got[0], `"slow"`) {
		t.Errorf("notified %q, want the update that took effect", got)
	}
	if r := answer(t, "an update after", 10*time.Second, put(vtn, "/programs/"+id, `{"programName":"after"}`)); r.Code != 200 {
		t.Fatalf("update after: %d %s", r.Code, r.Body)
	}
	eventually(t, "the notification of the update after", func() bool { return len(sender.sent()) == 2 })
	if got := sender.sent(); !strings.Contains(got[1], `"after"`) {
		t.Errorf("notified %q, want the update after last", got)
	}
}

// C7, C9: an uncertain update whose store fails in the end is not
// notified, and lets the program go: the next update of it is.
func TestUncertainWriteThatFails(t *testing.T) {
	mem := storage.NewMemory()
	g := newGate()
	free := sync.OnceFunc(func() { close(g.release) })
	t.Cleanup(free)
	sender := &recordingHooks{}
	programs := &switchedPrograms{Collection: mem.Programs(), failing: failingWrites[openadr.Program, storage.ProgramFilter]{mem.Programs(), g}}
	vtn := newBoundedVTN(t, bounded(server.Config{Store: writeStore{Store: mem, programs: programs}, Webhooks: sender},
		time.Minute, 300*time.Millisecond, 0))
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", "https://example.com/hook")
	g.armed.Store(true)
	programs.fail.Store(true)
	if r := answer(t, "an update whose store does not answer", 10*time.Second, put(vtn, "/programs/"+id, `{"programName":"lost"}`)); r.Code != 504 {
		t.Fatalf("update: %d %s, want 504", r.Code, r.Body)
	}
	programs.fail.Store(false)
	// It waits for the uncertain update to end.
	next := put(vtn, "/programs/"+id, `{"programName":"next"}`)
	free()
	if r := answer(t, "the next update", 10*time.Second, next); r.Code != 200 {
		t.Fatalf("next update: %d %s", r.Code, r.Body)
	}
	eventually(t, "the notification of the next update", func() bool { return len(sender.sent()) == 1 })
	if got := sender.sent(); !strings.Contains(got[0], `"next"`) {
		t.Errorf("notified %q, want the next update only", got)
	}
}

// switchedPrograms fails its updates by way of failing while fail is set.
type switchedPrograms struct {
	storage.Collection[openadr.Program, storage.ProgramFilter]
	failing failingWrites[openadr.Program, storage.ProgramFilter]
	fail    atomic.Bool
}

func (c *switchedPrograms) Update(ctx context.Context, p openadr.Program) error {
	if c.fail.Load() {
		return c.failing.Update(ctx, p)
	}
	return c.Collection.Update(ctx, p)
}

// C1, C6, C7: the preparation of the notifications of a write is bounded
// by Config.NotificationTimeout: a notification the Authorizer does not
// decide about in time is not sent, and counted; the write is answered.
// While that decision runs, the Authorizer is not asked about another
// notification of the same subscriber: those are refused (undecided), and
// the decision given up on is not replaced. Once it has returned, the next
// write of the object is notified.
func TestNotificationDecisionsAreBounded(t *testing.T) {
	sender := &recordingHooks{}
	stuck := make(chan struct{})
	release := sync.OnceFunc(func() { close(stuck) })
	t.Cleanup(release)
	vtn := newBoundedVTN(t, bounded(server.Config{Store: storage.NewMemory(), Webhooks: sender,
		Authorizer: func(_ context.Context, ar *server.AuthorizationRequest) error {
			if ar.Notification != nil && strings.Contains(fmt.Sprintf("%+v", ar.Object), "held") {
				<-stuck
			}
			return nil
		}}, 0, 0, 300*time.Millisecond))
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", "https://example.com/hook")
	if r := answer(t, "an update whose notification is not decided", 10*time.Second, put(vtn, "/programs/"+id, `{"programName":"held"}`)); r.Code != 200 {
		t.Fatalf("update: %d %s", r.Code, r.Body)
	}
	if st := statsOf(vtn); st.NotificationsUndecided != 1 || st.AbandonedCalls != 1 || st.AbandonedCallsRunning != 1 {
		t.Errorf("NotificationsUndecided = %d, AbandonedCalls = %d, AbandonedCallsRunning = %d, want 1, 1, 1", st.NotificationsUndecided, st.AbandonedCalls, st.AbandonedCallsRunning)
	}
	if r := answer(t, "the next update", 10*time.Second, put(vtn, "/programs/"+id, `{"programName":"refused"}`)); r.Code != 200 {
		t.Fatalf("next update: %d %s", r.Code, r.Body)
	}
	if st := statsOf(vtn); st.NotificationsUndecided != 2 || st.CallsRefused != 1 || st.AbandonedCalls != 1 {
		t.Errorf("while the decision runs: %+v", st)
	}
	release()
	eventually(t, "the decision given up on returned", func() bool { return statsOf(vtn).AbandonedCallsRunning == 0 })
	if r := answer(t, "a later update", 10*time.Second, put(vtn, "/programs/"+id, `{"programName":"free"}`)); r.Code != 200 {
		t.Fatalf("later update: %d %s", r.Code, r.Body)
	}
	eventually(t, "the notification of the later update", func() bool { return len(sender.sent()) == 1 })
	if got := sender.sent(); !strings.Contains(got[0], `"free"`) {
		t.Errorf("notified %q, want the later update only", got)
	}
}

// stallingSubscriptions is a collection of subscriptions whose List, once
// armed, does not return until released.
type stallingSubscriptions struct {
	storage.Collection[storage.SubscriptionRecord, storage.SubscriptionFilter]
	armed atomic.Bool
	stuck chan struct{}
}

func (c *stallingSubscriptions) List(ctx context.Context, f storage.SubscriptionFilter) ([]storage.SubscriptionRecord, error) {
	if c.armed.Load() {
		<-c.stuck
	}
	return c.Collection.List(ctx, f)
}

// C1, C7: so are the reads of the store that the preparation needs: a
// write whose subscribers cannot be read in time is answered, and the
// read is counted as abandoned.
func TestNotificationReadsAreBounded(t *testing.T) {
	mem := storage.NewMemory()
	subs := &stallingSubscriptions{Collection: mem.Subscriptions(), stuck: make(chan struct{})}
	t.Cleanup(sync.OnceFunc(func() { close(subs.stuck) }))
	vtn := newBoundedVTN(t, bounded(server.Config{Store: writeStore{Store: mem, subs: subs}, Webhooks: &recordingHooks{}}, 0, 0, 300*time.Millisecond))
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	subs.armed.Store(true)
	if r := answer(t, "an update whose subscribers cannot be read", 10*time.Second, put(vtn, "/programs/"+id, `{"programName":"q"}`)); r.Code != 200 {
		t.Fatalf("update: %d %s", r.Code, r.Body)
	}
	if n := statsOf(vtn).AbandonedCalls; n != 1 {
		t.Errorf("AbandonedCalls = %d, want 1", n)
	}
}

// C5: a sender that keeps each client's notifications apart is handed
// every notification with the client of its subscription, with an Outbox
// and without.
func TestWebhooksAreHandedOverWithTheirOwner(t *testing.T) {
	for _, withOutbox := range []bool{false, true} {
		t.Run(fmt.Sprintf("outbox=%v", withOutbox), func(t *testing.T) {
			mem := storage.NewMemory()
			sender := &ownedHooks{}
			cfg := server.Config{Store: mem, Webhooks: sender}
			if withOutbox {
				cfg.Outbox = mem
			}
			vtn := newBoundedVTN(t, cfg)
			subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/bl")
			subscribeWebhook(t, vtn, "ven", "VEN", "CREATE", "https://example.com/ven")
			created(t, vtn, "/programs", `{"programName":"p"}`)
			if r := call(vtn, "POST", "/vens", "ven", `{"objectType":"VEN_VEN_REQUEST","venName":"v"}`); r.status != 201 {
				t.Fatalf("ven: %d %s", r.status, r.body)
			}
			eventually(t, "both notifications", func() bool { return len(sender.sent()) == 2 })
			sender.mu.Lock()
			defer sender.mu.Unlock()
			for i, body := range sender.bodies {
				want := "bl"
				if strings.Contains(body, `"VEN"`) {
					want = "ven"
				}
				if sender.owners[i] != want {
					t.Errorf("%s handed over for %q, want %q", body, sender.owners[i], want)
				}
			}
		})
	}
}
