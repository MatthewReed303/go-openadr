// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// blockedHook is Metrics whose first OnNotification, of any mechanism,
// blocks until released.
type blockedHook struct {
	first            atomic.Bool
	entered, release chan struct{}
}

func (*blockedHook) OnRequest(string)                      {}
func (*blockedHook) OnResponse(string, int, time.Duration) {}
func (m *blockedHook) OnNotification(string, openadr.ObjectType, openadr.Operation) {
	if m.first.CompareAndSwap(false, true) {
		close(m.entered)
		<-m.release
	}
}

// An OnNotification that blocks for an object holds up no write of it:
// a later write of the same object is answered within the bound of a
// write, and the notifications of both go out, in the order of the
// writes, while the hook still blocks.
func TestBlockedNotificationHookHoldsNoWriteOfItsObject(t *testing.T) {
	m := &blockedHook{entered: make(chan struct{}), release: make(chan struct{})}
	sender := &recordingHooks{}
	const storeTimeout = 2 * time.Second
	vtn := newBoundedVTN(t, bounded(server.Config{Store: storage.NewMemory(), Webhooks: sender, Metrics: m}, 0, storeTimeout, 0))
	release := sync.OnceFunc(func() { close(m.release) })
	t.Cleanup(release)
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", "https://example.com/hook")

	first := put(vtn, "/programs/"+id, `{"programName":"first"}`)
	arrived(t, "OnNotification", m.entered)
	if r := answer(t, "the write OnNotification blocks for", storeTimeout+time.Second, first); r.Code != http.StatusOK {
		t.Fatalf("first update: %d %s", r.Code, r.Body)
	}
	began := time.Now()
	if r := answer(t, "a later write of the same object", storeTimeout+time.Second, put(vtn, "/programs/"+id, `{"programName":"second"}`)); r.Code != http.StatusOK {
		t.Fatalf("second update: %d %s", r.Code, r.Body)
	}
	if took := time.Since(began); took > storeTimeout {
		t.Errorf("the later write was answered after %v, past the bound of %v", took, storeTimeout)
	}
	eventually(t, "both notifications", func() bool { return len(sender.sent()) == 2 })
	if got := sender.sent(); !strings.Contains(got[0], `"first"`) || !strings.Contains(got[1], `"second"`) {
		t.Errorf("notified in the order %q, want first then second", got)
	}
	release()
}

// blockedMechanism is a WebhookSender and an MQTT Publisher whose calls
// block, whatever their context, until released; calls counts them.
type blockedMechanism struct {
	calls   atomic.Int32
	entered chan struct{}
	once    sync.Once
	release chan struct{}
}

func (b *blockedMechanism) block() {
	b.calls.Add(1)
	b.once.Do(func() { close(b.entered) })
	<-b.release
}
func (*blockedMechanism) Verify(context.Context, string) error { return nil }
func (b *blockedMechanism) Send(string, string, []byte)        { b.block() }
func (b *blockedMechanism) Publish(string, []byte)             { b.block() }

// A Send or a Publish of the application that does not return holds up no
// write: each is answered at once. The call is given up at
// NotificationTimeout and counted, and while it has not returned no other
// call of that mechanism is made: those notifications are dropped and
// counted, and the call costs one goroutine, not one per notification.
func TestBlockedMechanismHoldsNoWrite(t *testing.T) {
	for _, mechanism := range []string{"webhook", "MQTT"} {
		t.Run(mechanism, func(t *testing.T) {
			b := &blockedMechanism{entered: make(chan struct{}), release: make(chan struct{})}
			cfg := server.Config{Store: storage.NewMemory()}
			if mechanism == "webhook" {
				cfg.Webhooks = b
			} else {
				cfg.MQTT = &server.MQTTConfig{Publisher: b, URIs: []string{"mqtt://broker.example"}}
			}
			const notificationTimeout = 200 * time.Millisecond
			vtn := newBoundedVTN(t, bounded(cfg, 0, 2*time.Second, notificationTimeout))
			release := sync.OnceFunc(func() { close(b.release) })
			t.Cleanup(release)
			id := created(t, vtn, "/programs", `{"programName":"p"}`)
			if mechanism == "webhook" {
				subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", "https://example.com/hook")
			}
			arrivedOrNot := b.entered
			for i := range 5 {
				began := time.Now()
				if r := answer(t, "an update", time.Second, put(vtn, "/programs/"+id, fmt.Sprintf(`{"programName":"p%d"}`, i))); r.Code != http.StatusOK {
					t.Fatalf("update %d: %d %s", i, r.Code, r.Body)
				}
				if took := time.Since(began); took > notificationTimeout {
					t.Errorf("update %d was answered after %v", i, took)
				}
			}
			arrived(t, "the mechanism", arrivedOrNot)
			settled(t, vtn)
			st := statsOf(vtn)
			if n := b.calls.Load(); n != 1 {
				t.Errorf("the mechanism was called %d times while a call it was given up on had not returned, want 1", n)
			}
			if st.AbandonedCalls != 1 || st.NotificationsDropped == 0 {
				t.Errorf("AbandonedCalls = %d, NotificationsDropped = %d, want 1 and more than 0", st.AbandonedCalls, st.NotificationsDropped)
			}
			// Once it has returned, the mechanism is called again.
			release()
			eventually(t, "the mechanism called again", func() bool {
				if r := call(vtn, "PUT", "/programs/"+id, "bl", `{"programName":"again"}`); r.status != http.StatusOK {
					t.Fatalf("update: %d %s", r.status, r.body)
				}
				settled(t, vtn)
				return b.calls.Load() > 1
			})
		})
	}
}

// slowSender is a WebhookSender whose first Send waits until released,
// within its NotificationTimeout, and that records what it is sent.
type slowSender struct {
	recordingHooks
	first            atomic.Bool
	entered, release chan struct{}
}

func (s *slowSender) Send(callbackURL, token string, body []byte) {
	if s.first.CompareAndSwap(false, true) {
		close(s.entered)
		<-s.release
	}
	s.recordingHooks.Send(callbackURL, token, body)
}

// lossRecorder is Metrics with NotificationLossMetrics.
type lossRecorder struct {
	mu   sync.Mutex
	lost []string
}

func (*lossRecorder) OnRequest(string)                      {}
func (*lossRecorder) OnResponse(string, int, time.Duration) {}
func (r *lossRecorder) OnNotificationsLost(object openadr.ObjectType, lostBefore int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lost = append(r.lost, fmt.Sprintf("%s %d", object, lostBefore))
}

func (r *lossRecorder) losses() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.lost...)
}

// The notifications waiting to be handed over for an object and a
// subscriber are bounded: past the bound the oldest is dropped and
// counted, the writes are answered all the same, and the next one handed
// over says how many were lost before it. The others go out in the order
// of their writes.
func TestHandOffsWaitingAreBounded(t *testing.T) {
	sender := &slowSender{entered: make(chan struct{}), release: make(chan struct{})}
	m := &lossRecorder{}
	vtn := newBoundedVTN(t, bounded(server.Config{Store: storage.NewMemory(), Webhooks: sender, Metrics: m}, 0, 0, 30*time.Second))
	release := sync.OnceFunc(func() { close(sender.release) })
	t.Cleanup(release)
	if !vtn.MetricsExtensions().NotificationLoss {
		t.Fatal("NotificationLossMetrics was not found")
	}
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", "https://example.com/hook")

	// The first is being handed over; 64 wait; the 36 before them are
	// dropped.
	const writes, waiting = 101, 64
	for i := range writes {
		if r := call(vtn, "PUT", "/programs/"+id, "bl", fmt.Sprintf(`{"programName":"w%d"}`, i)); r.status != http.StatusOK {
			t.Fatalf("update %d: %d %s", i, r.status, r.body)
		}
		if i == 0 {
			arrived(t, "the first hand-off", sender.entered)
		}
	}
	lost := writes - 1 - waiting
	if n := statsOf(vtn).NotificationsDropped; n != uint64(lost) {
		t.Errorf("NotificationsDropped = %d, want %d", n, lost)
	}
	release()
	eventually(t, "the notifications kept", func() bool { return len(sender.sent()) == 1+waiting })
	settled(t, vtn)
	got := sender.sent()
	if !strings.Contains(got[0], `"w0"`) {
		t.Errorf("first sent %s", got[0])
	}
	for i, body := range got[1:] {
		if want := fmt.Sprintf(`"w%d"`, writes-waiting+i); !strings.Contains(body, want) {
			t.Errorf("sent %d: %s, want %s", i+1, body, want)
			break
		}
	}
	if l := m.losses(); len(l) != 1 || l[0] != fmt.Sprintf("PROGRAM %d", lost) {
		t.Errorf("losses told: %q, want one of %d", l, lost)
	}
}

// Shutdown lets the VTN make the hand-offs waiting when it begins for a
// bound of its own; what is still waiting past it is discarded and
// counted, and a hand-off that does not return is given up and counted.
func TestShutdownDiscardsTheHandOffsWaiting(t *testing.T) {
	b := &blockedMechanism{entered: make(chan struct{}), release: make(chan struct{})}
	vtn := newBoundedVTN(t, server.Config{Store: storage.NewMemory(), Webhooks: b})
	release := sync.OnceFunc(func() { close(b.release) })
	t.Cleanup(release)
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", "https://example.com/hook")
	for i := range 4 {
		if r := call(vtn, "PUT", "/programs/"+id, "bl", fmt.Sprintf(`{"programName":"w%d"}`, i)); r.status != http.StatusOK {
			t.Fatalf("update %d: %d %s", i, r.status, r.body)
		}
		if i == 0 {
			arrived(t, "the first hand-off", b.entered)
		}
	}
	t.Cleanup(server.SetHandoffDrain(200 * time.Millisecond))
	began := time.Now()
	if err := vtn.Close(); err != nil {
		t.Errorf("Close = %v", err)
	}
	if took := time.Since(began); took < 200*time.Millisecond || took > 2*time.Second {
		t.Errorf("Close took %v, want the bound of the drain, 200ms, and little more", took)
	}
	st := statsOf(vtn)
	if st.HandoffsDiscarded != 3 || st.AbandonedCalls != 1 {
		t.Errorf("HandoffsDiscarded = %d, AbandonedCalls = %d, want 3 and 1", st.HandoffsDiscarded, st.AbandonedCalls)
	}
	if r := call(vtn, "PUT", "/programs/"+id, "bl", `{"programName":"after"}`); r.status != http.StatusOK {
		t.Fatalf("update after Close: %d %s", r.status, r.body)
	}
	if n := statsOf(vtn).HandoffsDiscarded; n != 4 {
		t.Errorf("after Close, HandoffsDiscarded = %d, want 4", n)
	}
}

// When what may wait to be handed over is full in all, a notification of
// an object and subscriber with nothing waiting is dropped and counted:
// at once announced when nothing of them is being handed over, and after
// the one being handed over otherwise.
func TestHandOffsWaitingAreFullInAll(t *testing.T) {
	t.Cleanup(server.SetHandoffQueue(2))
	sender := &slowSender{entered: make(chan struct{}), release: make(chan struct{})}
	m := &lossRecorder{}
	vtn := newBoundedVTN(t, bounded(server.Config{Store: storage.NewMemory(), Webhooks: sender, Metrics: m}, 0, 0, 30*time.Second))
	release := sync.OnceFunc(func() { close(sender.release) })
	t.Cleanup(release)
	a := created(t, vtn, "/programs", `{"programName":"a"}`)
	b := created(t, vtn, "/programs", `{"programName":"b"}`)
	c := created(t, vtn, "/programs", `{"programName":"c"}`)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", "https://example.com/hook")
	update := func(id, name string) {
		t.Helper()
		if r := call(vtn, "PUT", "/programs/"+id, "bl", `{"programName":"`+name+`"}`); r.status != http.StatusOK {
			t.Fatalf("update %s: %d %s", name, r.status, r.body)
		}
	}
	update(a, "a0")
	arrived(t, "the first hand-off", sender.entered)
	update(b, "b1")
	update(b, "b2")
	// Full in all: a's is being handed over, and tells the loss after it.
	update(a, "a1")
	// Full in all, and nothing of c's on its way: told at once.
	update(c, "c1")
	eventually(t, "the loss of c told", func() bool { return len(m.losses()) == 1 })
	// Full in all, and b's oldest makes room.
	update(b, "b3")
	if n := statsOf(vtn).NotificationsDropped; n != 3 {
		t.Errorf("NotificationsDropped = %d, want 3", n)
	}
	release()
	eventually(t, "the notifications kept", func() bool { return len(sender.sent()) == 3 })
	settled(t, vtn)
	got := sender.sent()
	for i, want := range []string{`"a0"`, `"b2"`, `"b3"`} {
		if !strings.Contains(got[i], want) {
			t.Errorf("sent %d: %s, want %s", i, got[i], want)
		}
	}
	if l := m.losses(); len(l) != 3 || l[0] != "PROGRAM 1" || l[1] != "PROGRAM 1" || l[2] != "PROGRAM 1" {
		t.Errorf("losses told: %q, want three of 1", l)
	}
}

// C11: Shutdown stops waiting for a hand-off that does not return when its
// context ends, and counts it.
func TestShutdownIsBoundedWhileAHandOffRuns(t *testing.T) {
	vtn := newBoundedVTN(t, server.Config{Store: storage.NewMemory(), Webhooks: &recordingHooks{}})
	entered, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(sync.OnceFunc(func() { close(release) }))
	server.HoldHandOff(vtn, entered, release)
	arrived(t, "the hand-off", entered)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := vtn.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown = %v, want the end of its context", err)
	}
	if n := statsOf(vtn).ShutdownAbandoned; n != 1 {
		t.Errorf("ShutdownAbandoned = %d, want 1", n)
	}
}

// Shutdown hands over what waits to be handed over when it begins, while
// the mechanism is healthy: nothing is discarded.
func TestShutdownHandsOverWhatWaits(t *testing.T) {
	sender := &slowSender{entered: make(chan struct{}), release: make(chan struct{})}
	vtn := newBoundedVTN(t, server.Config{Store: storage.NewMemory(), Webhooks: sender})
	release := sync.OnceFunc(func() { close(sender.release) })
	t.Cleanup(release)
	id := created(t, vtn, "/programs", `{"programName":"p"}`)
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", "https://example.com/hook")
	for i := range 4 {
		if r := call(vtn, "PUT", "/programs/"+id, "bl", fmt.Sprintf(`{"programName":"w%d"}`, i)); r.status != http.StatusOK {
			t.Fatalf("update %d: %d %s", i, r.status, r.body)
		}
		if i == 0 {
			arrived(t, "the first hand-off", sender.entered)
		}
	}
	closed := make(chan error, 1)
	go func() { closed <- vtn.Close() }()
	time.Sleep(50 * time.Millisecond)
	release()
	if err := <-closed; err != nil {
		t.Errorf("Close = %v", err)
	}
	if got := sender.sent(); len(got) != 4 {
		t.Errorf("sent %d of 4", len(got))
	}
	if st := statsOf(vtn); st.HandoffsDiscarded != 0 || st.AbandonedCalls != 0 {
		t.Errorf("HandoffsDiscarded = %d, AbandonedCalls = %d, want none", st.HandoffsDiscarded, st.AbandonedCalls)
	}
}

// stuckURL is the callback URL whose webhook does not answer in the tests
// below.
const stuckURL = "https://stuck.example/hook"

// urlSender is a WebhookSender that holds every Send to stuckURL until
// released, or for hold when that is set, and counts the others.
type urlSender struct {
	hold    time.Duration
	release chan struct{}
	mu      sync.Mutex
	others  int
}

func (*urlSender) Verify(context.Context, string) error { return nil }
func (s *urlSender) Send(url, _ string, _ []byte) {
	if url == stuckURL {
		if s.hold > 0 {
			time.Sleep(s.hold)
		} else {
			<-s.release
		}
		return
	}
	s.mu.Lock()
	s.others++
	s.mu.Unlock()
}

func (s *urlSender) delivered() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.others
}

// newSubscribersVTN is a VTN with two subscribers of updates of programs,
// bl to stuckURL and other to another webhook, and n programs.
func newSubscribersVTN(t *testing.T, cfg server.Config, n int) (*server.Server, []string) {
	t.Helper()
	cfg.Store = storage.NewMemory()
	cfg.Validator, cfg.TokenURL = rigTokens, "https://idp.example/token"
	vtn, err := server.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = vtn.Close() })
	ids := make([]string, n)
	for i := range n {
		ids[i] = created(t, vtn, "/programs", fmt.Sprintf(`{"programName":"p%d"}`, i))
	}
	subscribeWebhook(t, vtn, "bl", "PROGRAM", "UPDATE", stuckURL)
	subscribeWebhook(t, vtn, "other", "PROGRAM", "UPDATE", "https://example.com/hook")
	return vtn, ids
}

// When what may wait to be handed over is full in all, the subscriber with
// the most waiting makes room: another subscriber's notifications are not
// dropped for the backlog of one whose webhook does not answer.
func TestOneSubscribersBacklogLeavesOthersTheirPlace(t *testing.T) {
	t.Cleanup(server.SetHandoffQueue(4))
	s := &urlSender{release: make(chan struct{})}
	t.Cleanup(sync.OnceFunc(func() { close(s.release) }))
	vtn, ids := newSubscribersVTN(t, bounded(server.Config{Webhooks: s}, 0, 0, 30*time.Second), 8)
	for i, id := range ids {
		if r := call(vtn, "PUT", "/programs/"+id, "bl", fmt.Sprintf(`{"programName":"q%d"}`, i)); r.status != http.StatusOK {
			t.Fatalf("update %d: %d %s", i, r.status, r.body)
		}
		eventually(t, "the other subscriber notified", func() bool { return s.delivered() == i+1 })
	}
	if n := statsOf(vtn).NotificationsDropped; n == 0 {
		t.Error("nothing of the subscriber whose webhook does not answer was dropped")
	}
}

// A subscriber at its share of what may wait to be handed over (an eighth
// of it, no less than what one object may have waiting) makes room with
// its own oldest, and another subscriber's notifications all go out.
func TestSubscriberAtItsShareDropsItsOwn(t *testing.T) {
	t.Cleanup(server.SetHandoffQueue(1024)) // a share of 128
	s := &urlSender{release: make(chan struct{})}
	t.Cleanup(sync.OnceFunc(func() { close(s.release) }))
	vtn, ids := newSubscribersVTN(t, bounded(server.Config{Webhooks: s}, 0, 0, 30*time.Second), 5)
	const updates = 200
	for i := range updates {
		if r := call(vtn, "PUT", "/programs/"+ids[i%4], "bl", fmt.Sprintf(`{"programName":"q%d"}`, i)); r.status != http.StatusOK {
			t.Fatalf("update %d: %d %s", i, r.status, r.body)
		}
	}
	// At its share, a program of its with nothing waiting makes room with
	// the oldest of another.
	if r := call(vtn, "PUT", "/programs/"+ids[4], "bl", `{"programName":"last"}`); r.status != http.StatusOK {
		t.Fatalf("update: %d %s", r.status, r.body)
	}
	eventually(t, "the other subscriber notified of every update", func() bool { return s.delivered() == updates+1 })
	// One is with the webhook, 128 wait.
	if n := statsOf(vtn).NotificationsDropped; n != updates+1-1-128 {
		t.Errorf("NotificationsDropped = %d, want %d", n, updates+1-1-128)
	}
}

// A webhook sender that does not return for one subscriber's callback URL
// within NotificationTimeout is given up on for that subscriber only: the
// notifications of another subscriber are all handed to it meanwhile.
func TestOneSlowCallbackURLHoldsUpOnlyItsSubscriber(t *testing.T) {
	s := &urlSender{hold: 2 * time.Second}
	vtn, ids := newSubscribersVTN(t, bounded(server.Config{Webhooks: s}, 0, 0, 200*time.Millisecond), 6)
	for i, id := range ids {
		if r := call(vtn, "PUT", "/programs/"+id, "bl", fmt.Sprintf(`{"programName":"q%d"}`, i)); r.status != http.StatusOK {
			t.Fatalf("update %d: %d %s", i, r.status, r.body)
		}
		eventually(t, "the other subscriber notified", func() bool { return s.delivered() == i+1 })
		time.Sleep(300 * time.Millisecond)
	}
	st := statsOf(vtn)
	if st.AbandonedCalls == 0 || st.NotificationsDropped == 0 {
		t.Errorf("AbandonedCalls = %d, NotificationsDropped = %d, want the stuck subscriber's given up and dropped", st.AbandonedCalls, st.NotificationsDropped)
	}
}

// When all is full and the subscriber with the most waiting makes room
// with the last it had waiting for an object, the loss is told when that
// object's turn comes.
func TestLossOfALaneEmptiedForAnotherSubscriber(t *testing.T) {
	t.Cleanup(server.SetHandoffQueue(1))
	s := &urlSender{release: make(chan struct{})}
	t.Cleanup(sync.OnceFunc(func() { close(s.release) }))
	m := &lossRecorder{}
	vtn, ids := newSubscribersVTN(t, bounded(server.Config{Webhooks: s, Metrics: m}, 0, 0, 30*time.Second), 2)
	for i, id := range ids {
		if r := call(vtn, "PUT", "/programs/"+id, "bl", fmt.Sprintf(`{"programName":"q%d"}`, i)); r.status != http.StatusOK {
			t.Fatalf("update %d: %d %s", i, r.status, r.body)
		}
		eventually(t, "the other subscriber notified", func() bool { return s.delivered() == i+1 })
	}
	// Each time, the other subscriber's makes room with the one of bl
	// waiting.
	if n := statsOf(vtn).NotificationsDropped; n != 2 {
		t.Errorf("NotificationsDropped = %d, want 2", n)
	}
	eventually(t, "the losses told", func() bool { return len(m.losses()) == 2 })
	if l := m.losses(); l[0] != "PROGRAM 1" || l[1] != "PROGRAM 1" {
		t.Errorf("losses told: %q", l)
	}
}
