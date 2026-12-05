// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// pause waits d, or until ctx ends.
func pause(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// paced is storage.Memory as the outbox sees it, taking d for each call of
// the Outbox and each read of a subscription, within its context.
type paced struct {
	*storage.Memory
	d time.Duration
}

func (p paced) AddDelivery(ctx context.Context, d storage.Delivery) error {
	if err := pause(ctx, p.d); err != nil {
		return err
	}
	return p.Memory.AddDelivery(ctx, d)
}

func (p paced) RemoveDelivery(ctx context.Context, id string) error {
	if err := pause(ctx, p.d); err != nil {
		return err
	}
	return p.Memory.RemoveDelivery(ctx, id)
}

func (p paced) Deliveries(ctx context.Context) ([]storage.Delivery, error) {
	if err := pause(ctx, p.d); err != nil {
		return nil, err
	}
	return p.Memory.Deliveries(ctx)
}

func (p paced) DeliveriesTo(ctx context.Context, url string) ([]storage.Delivery, error) {
	if err := pause(ctx, p.d); err != nil {
		return nil, err
	}
	return p.Memory.DeliveriesTo(ctx, url)
}

func (p paced) Subscriptions() storage.Collection[storage.SubscriptionRecord, storage.SubscriptionFilter] {
	return pacedSubscriptions{p.Memory.Subscriptions(), p.d}
}

type pacedSubscriptions struct {
	storage.Collection[storage.SubscriptionRecord, storage.SubscriptionFilter]
	d time.Duration
}

func (c pacedSubscriptions) Get(ctx context.Context, id string) (storage.SubscriptionRecord, error) {
	if err := pause(ctx, c.d); err != nil {
		return storage.SubscriptionRecord{}, err
	}
	return c.Collection.Get(ctx, id)
}

// retry is an error a ConfirmingSender gives for a notification to be
// sent again later.
type retry struct{}

func (retry) Error() string   { return "try again later" }
func (retry) Permanent() bool { return false }

// unevenSender is a ConfirmingSender for which the callback URLs with
// "busy" in them never answer, those with "later" answer at once that the
// notification is to be sent again, and the others are delivered: when,
// it sends on delivered.
type unevenSender struct {
	delivered chan time.Time
}

func (*unevenSender) Verify(context.Context, string) error { return nil }
func (s *unevenSender) Send(url, token string, body []byte) {
	s.SendConfirmed(url, token, body, func(error) {})
}

func (s *unevenSender) SendConfirmed(url, _ string, _ []byte, done func(error)) {
	switch {
	case strings.Contains(url, "busy"):
	case strings.Contains(url, "later"):
		go done(retry{})
	default:
		s.delivered <- time.Now()
		go done(nil)
	}
}

// The outbox takes the clients whose notifications it delivers in turn:
// a client with many callback URLs, of which some never answer and some
// want each notification again, holds up the delivery of another
// client's notification by a turn, not by all of its own.
func TestOutboxServesTheClientsInTurn(t *testing.T) {
	mem := storage.NewMemory()
	store := paced{mem, 10 * time.Millisecond}
	sender := &unevenSender{delivered: make(chan time.Time, 16)}
	vtn := newBoundedVTN(t, server.Config{Store: store, Outbox: store, Webhooks: sender, RedeliverEvery: time.Second})
	for i := range 100 {
		body := fmt.Sprintf(`{"clientName":"ven","objectOperations":[`+
			`{"objects":["PROGRAM"],"operations":["CREATE"],"callbackUrl":"https://later%d.example/hook"},`+
			`{"objects":["PROGRAM"],"operations":["CREATE"],"callbackUrl":"https://busy%d.example/hook"}]}`, i, i)
		if r := call(vtn, "POST", "/subscriptions", "ven", body); r.status != 201 {
			t.Fatalf("subscription %d: %d %s", i, r.status, r.body)
		}
	}
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")
	const bound = time.Second
	for i := range 3 {
		began := time.Now()
		created(t, vtn, "/programs", fmt.Sprintf(`{"programName":"p%d"}`, i))
		select {
		case at := <-sender.delivered:
			if took := at.Sub(began); took > bound {
				t.Errorf("write %d: the other client's notification was delivered after %v, want within %v", i, took, bound)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("write %d: the other client's notification was not delivered", i)
		}
	}
}

// stuckReads is storage.Memory as the outbox sees it, whose Deliveries,
// once armed, does not return until released, whatever its context says.
type stuckReads struct {
	*storage.Memory
	armed            atomic.Bool
	calls            atomic.Int32
	entered, release chan struct{}
}

func (o *stuckReads) Deliveries(ctx context.Context) ([]storage.Delivery, error) {
	o.read()
	return o.Memory.Deliveries(ctx)
}

func (o *stuckReads) DeliveriesTo(ctx context.Context, url string) ([]storage.Delivery, error) {
	o.read()
	return o.Memory.DeliveriesTo(ctx, url)
}

// read counts the reads made before it is released, and is the one that
// does not return when armed.
func (o *stuckReads) read() {
	select {
	case <-o.release:
		return
	default:
		o.calls.Add(1)
	}
	if o.armed.CompareAndSwap(true, false) {
		close(o.entered)
		<-o.release
	}
}

// An outbox read that does not return, whatever its context says, is given
// up at Config.StoreTimeout and counted. While it has not returned the
// outbox makes no other such read (it costs one goroutine), and nothing
// else waits for it: writes are answered at once, their notifications are
// recorded, and the other mechanisms are notified. Once it has returned,
// what was recorded is delivered.
func TestOutboxReadThatDoesNotReturn(t *testing.T) {
	mem := storage.NewMemory()
	box := &stuckReads{Memory: mem, entered: make(chan struct{}), release: make(chan struct{})}
	box.armed.Store(true)
	release := sync.OnceFunc(func() { close(box.release) })
	sender := &recordingHooks{}
	pub := &publisher{}
	const storeTimeout = 200 * time.Millisecond
	vtn := newBoundedVTN(t, bounded(server.Config{Store: mem, Outbox: box, Webhooks: sender, RedeliverEvery: 10 * time.Millisecond,
		MQTT: &server.MQTTConfig{Publisher: pub, URIs: []string{"mqtt://broker.example"}}}, 0, storeTimeout, 0))
	t.Cleanup(release)
	arrived(t, "the outbox reading what is recorded", box.entered)
	eventually(t, "the read given up", func() bool { return statsOf(vtn).AbandonedCalls == 1 })

	subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")
	for i := range 3 {
		began := time.Now()
		created(t, vtn, "/programs", fmt.Sprintf(`{"programName":"p%d"}`, i))
		if took := time.Since(began); took > storeTimeout {
			t.Errorf("write %d was answered after %v", i, took)
		}
	}
	settled(t, vtn)
	if n := pending(t, mem); n != 3 {
		t.Errorf("%d notifications recorded, want 3", n)
	}
	if got := pub.published(); len(slices.DeleteFunc(got, func(topic string) bool { return topic != "programs/create" })) != 3 {
		t.Errorf("published %q, want the three programs", pub.published())
	}
	// Some rounds of the outbox pass.
	time.Sleep(10 * storeTimeout / 4)
	if n, a := box.calls.Load(), statsOf(vtn).AbandonedCalls; n != 1 || a != 1 {
		t.Errorf("while the read had not returned, the outbox read %d times and gave up %d, want 1 and 1", n, a)
	}
	if got := sender.sent(); len(got) != 0 {
		t.Errorf("delivered %d before the read returned", len(got))
	}
	release()
	eventually(t, "what was recorded delivered", func() bool { return len(sender.sent()) == 3 && pending(t, mem) == 0 })
}

// stuckRecording is storage.Memory as the outbox sees it, whose
// AddDelivery, once armed, does not return until released, whatever its
// context says.
type stuckRecording struct {
	*storage.Memory
	armed            atomic.Bool
	calls            atomic.Int32
	entered, release chan struct{}
}

func (o *stuckRecording) AddDelivery(ctx context.Context, d storage.Delivery) error {
	o.calls.Add(1)
	if o.armed.CompareAndSwap(true, false) {
		close(o.entered)
		<-o.release
	}
	return o.Memory.AddDelivery(ctx, d)
}

// Recording a notification that does not return, whatever its context
// says, holds up no write. It is given up at Config.StoreTimeout and
// counted; while it has not returned no other notification is recorded:
// each is sent once, unrecorded, as without an outbox.
func TestOutboxRecordingThatDoesNotReturn(t *testing.T) {
	mem := storage.NewMemory()
	box := &stuckRecording{Memory: mem, entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(box.release) })
	sender := &recordingHooks{}
	const storeTimeout = 200 * time.Millisecond
	vtn := newBoundedVTN(t, bounded(server.Config{Store: mem, Outbox: box, Webhooks: sender, RedeliverEvery: time.Hour}, 0, storeTimeout, 0))
	t.Cleanup(release)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")
	box.armed.Store(true)
	for i := range 3 {
		began := time.Now()
		created(t, vtn, "/programs", fmt.Sprintf(`{"programName":"p%d"}`, i))
		if took := time.Since(began); took > storeTimeout {
			t.Errorf("write %d was answered after %v", i, took)
		}
		if i == 0 {
			arrived(t, "the recording", box.entered)
			eventually(t, "the recording given up", func() bool { return statsOf(vtn).AbandonedCalls == 1 })
		}
	}
	settled(t, vtn)
	if n, a := box.calls.Load(), statsOf(vtn).AbandonedCalls; n != 1 || a != 1 {
		t.Errorf("the outbox recorded %d times and gave up %d, want 1 and 1", n, a)
	}
	got := sender.sent()
	if len(got) != 2 || !strings.Contains(got[0], `"p1"`) || !strings.Contains(got[1], `"p2"`) {
		t.Errorf("sent %q, want p1 and p2, once each, unrecorded", got)
	}
	if r := call(vtn, "GET", "/programs", "bl", ""); r.status != http.StatusOK {
		t.Errorf("GET: %d", r.status)
	}
}

// slowForgetting is storage.Memory as the outbox sees it, whose
// RemoveDelivery takes d.
type slowForgetting struct {
	*storage.Memory
	d time.Duration
}

func (o slowForgetting) RemoveDelivery(ctx context.Context, id string) error {
	if err := pause(ctx, o.d); err != nil {
		return err
	}
	return o.Memory.RemoveDelivery(ctx, id)
}

// Shutdown lets the outbox take up the answers the sender gave before it
// began: what was delivered is forgotten, not sent again by the next VTN.
func TestShutdownLetsTheOutboxTakeUpTheAnswers(t *testing.T) {
	mem := storage.NewMemory()
	sender := &holding{}
	vtn := newBoundedVTN(t, server.Config{Store: mem, Outbox: slowForgetting{mem, 20 * time.Millisecond}, Webhooks: sender, RedeliverEvery: time.Hour})
	var urls []string
	for i := range 5 {
		urls = append(urls, fmt.Sprintf(`{"objects":["PROGRAM"],"operations":["CREATE"],"callbackUrl":"https://example.com/hook%d"}`, i))
	}
	if r := call(vtn, "POST", "/subscriptions", "bl", `{"clientName":"bl","objectOperations":[`+strings.Join(urls, ",")+`]}`); r.status != 201 {
		t.Fatalf("subscription: %d %s", r.status, r.body)
	}
	created(t, vtn, "/programs", `{"programName":"p"}`)
	sender.wait(t, "the five deliveries", func(sent []string, _ map[string]string) bool { return len(sent) == 5 })
	sender.confirmAll()
	if err := vtn.Close(); err != nil {
		t.Errorf("Close = %v", err)
	}
	if n := pending(t, mem); n != 0 {
		t.Errorf("%d delivered notifications are still recorded after Close", n)
	}
}

// confirmingURLSender is a ConfirmingSender that holds every notification
// to stuckURL for hold, and confirms and counts the others.
type confirmingURLSender struct {
	urlSender
}

func (s *confirmingURLSender) SendConfirmed(url, token string, body []byte, done func(error)) {
	s.Send(url, token, body)
	if url != stuckURL {
		done(nil)
	}
}

// With an outbox, a sender that does not return for one subscriber's
// callback URL within NotificationTimeout is given up on for that
// subscriber only: another subscriber's notifications are delivered
// meanwhile, not left for a later round.
func TestOutboxSlowCallbackURLHoldsUpOnlyItsSubscriber(t *testing.T) {
	s := &confirmingURLSender{urlSender{hold: 2 * time.Second}}
	mem := storage.NewMemory()
	vtn, ids := newSubscribersVTN(t, bounded(server.Config{Webhooks: s, Outbox: mem, RedeliverEvery: time.Hour}, 0, 0, 200*time.Millisecond), 6)
	for i, id := range ids {
		if r := call(vtn, "PUT", "/programs/"+id, "bl", fmt.Sprintf(`{"programName":"q%d"}`, i)); r.status != http.StatusOK {
			t.Fatalf("update %d: %d %s", i, r.status, r.body)
		}
		eventually(t, "the other subscriber notified", func() bool { return s.delivered() == i+1 })
		time.Sleep(300 * time.Millisecond)
	}
	if n := statsOf(vtn).AbandonedCalls; n == 0 {
		t.Error("the sender was not given up on for the stuck subscriber")
	}
}

// Shutdown waits for the outbox to take up what was posted to it for the
// bound of its drain and no longer, nor past its context: what the outbox
// has not done then stays recorded.
func TestShutdownDrainOfTheOutboxIsBounded(t *testing.T) {
	for _, c := range []struct {
		name  string
		drain time.Duration
		ctx   time.Duration
	}{{"drain", 50 * time.Millisecond, 5 * time.Second}, {"context", 5 * time.Second, 50 * time.Millisecond}} {
		t.Run(c.name, func(t *testing.T) {
			t.Cleanup(server.SetHandoffDrain(c.drain))
			mem := storage.NewMemory()
			sender := &holding{}
			vtn := newBoundedVTN(t, server.Config{Store: mem, Outbox: slowForgetting{mem, time.Second}, Webhooks: sender, RedeliverEvery: time.Hour})
			subscribeWebhook(t, vtn, "bl", "PROGRAM", "CREATE", "https://example.com/hook")
			created(t, vtn, "/programs", `{"programName":"p"}`)
			sender.wait(t, "the delivery", func(sent []string, _ map[string]string) bool { return len(sent) == 1 })
			sender.confirmAll()
			ctx, cancel := context.WithTimeout(context.Background(), c.ctx)
			defer cancel()
			began := time.Now()
			_ = vtn.Shutdown(ctx)
			if took := time.Since(began); took > 500*time.Millisecond {
				t.Errorf("Shutdown took %v", took)
			}
			if n := pending(t, mem); n != 1 {
				t.Errorf("%d recorded, want the one the outbox had not forgotten yet", n)
			}
		})
	}
}
