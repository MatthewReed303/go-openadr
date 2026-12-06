// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
)

// The code of the application (Notify, the Metrics, the Logger's handler)
// runs apart from the goroutines that publish and read connections: what
// it does holds up its own kind of call and nothing else. Rows of the
// callback isolation matrix: C1 a blocking callback, C5 saturation, C6
// repeated cycles, C8 a failing observer, C10 panic and Goexit, C11 a
// bounded Close.

// setKeepAlive shortens the keep-alive of the connections the test makes.
func setKeepAlive(t *testing.T, d time.Duration) {
	t.Helper()
	old := keepAlive.Swap(int64(d))
	t.Cleanup(func() { keepAlive.Store(old) })
}

// soon reports whether ok holds within 10 seconds: for a check the test
// goes on after.
func soon(ok func() bool) bool {
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

// gate is a Notify whose first call reports on entered and waits for
// release, ignoring its context; the calls after return at once.
type gate struct {
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func newGate() *gate { return &gate{entered: make(chan struct{}), release: make(chan struct{})} }

func (g *gate) notify(context.Context, string, openadr.Notification) {
	if g.calls.Add(1) == 1 {
		close(g.entered)
		<-g.release
	}
}

// open releases a gate that may already be open.
func (g *gate) open() {
	select {
	case <-g.release:
	default:
		close(g.release)
	}
}

// C1: while Notify blocks for longer than two keep-alive periods, the
// connection is still read: the broker's answers to the pings keep it up,
// and what arrives meanwhile is received and queued.
func TestSubscriberReaderKeepsReadingWhileNotifyBlocks(t *testing.T) {
	setKeepAlive(t, time.Second)
	broker, pub := startBroker(t)
	g, m := newGate(), &counts{}
	s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: broker.URL(), Backoff: 10 * time.Millisecond}, Topics: []string{"events/+"},
		Metrics: m, Notify: g.notify})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	defer g.open()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	pub.Publish("events/create", []byte(eventNotification))
	within(t, "Notify", g.entered)
	// The phenomenon is a duration: two and a half keep-alive periods.
	time.Sleep(2500 * time.Millisecond)
	if n := s.Sessions(); n != 1 {
		t.Errorf("%d sessions: the connection was given up while Notify blocked", n)
	}
	pub.Publish("events/create", []byte(eventNotification))
	eventually(t, "the second notification received while Notify blocks", func() bool { return s.Stats().Received == 2 })
	g.open()
	eventually(t, "the second notification delivered", func() bool { return g.calls.Load() == 2 })
	if got := m.get(); got.disconnected != 0 || got.connected != 1 {
		t.Errorf("the Subscriber reported %+v", got)
	}
}

// C11: Close returns within its bound while Notify blocks and ignores its
// context. The Notify is abandoned and counted, what was queued behind it
// is discarded and counted, and Notify is not called again.
func TestSubscriberCloseIsBoundedWhileNotifyBlocks(t *testing.T) {
	broker, pub := startBroker(t)
	g := newGate()
	defer g.open()
	s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: broker.URL(), Backoff: 10 * time.Millisecond}, Topics: []string{"events/+"},
		Notify: g.notify})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		pub.Publish("events/create", []byte(eventNotification))
	}
	within(t, "Notify", g.entered)
	if !soon(func() bool { return s.Stats().Received == 3 }) {
		t.Errorf("Stats %+v: want three notifications received while Notify blocks", s.Stats())
	}
	start := time.Now()
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close: %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(closeBound + 5*time.Second):
		t.Fatal("Close did not return within its bound while Notify blocked")
	}
	if d := time.Since(start); d < closeBound {
		t.Errorf("Close returned after %v, before its bound, while Notify blocked", d)
	}
	if st := s.Stats(); st.AbandonedCallbacks != 1 || st.Discarded != 2 || st.Delivered != 1 {
		t.Errorf("Stats %+v: want the Notify abandoned and the two behind it discarded", st)
	}
	g.open()
	eventually(t, "the end of the abandoned Notify", func() bool {
		return s.Stats().AbandonedCallbacks == 0 && !s.deliveries.Running()
	})
	if n := g.calls.Load(); n != 1 {
		t.Errorf("Notify called %d times", n)
	}
}

// C11: Shutdown is bounded by its context, and Close after it by its own.
func TestSubscriberShutdownReturnsWhenItsContextEnds(t *testing.T) {
	broker, pub := startBroker(t)
	g := newGate()
	defer g.open()
	s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: broker.URL(), Backoff: 10 * time.Millisecond}, Topics: []string{"events/+"},
		Notify: g.notify})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	pub.Publish("events/create", []byte(eventNotification))
	within(t, "Notify", g.entered)
	short, stop := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stop()
	if err := s.Shutdown(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown: %v, want context.DeadlineExceeded", err)
	}
	if err := s.Ready(ctx); !errors.Is(err, openadr.ErrClosed) {
		t.Errorf("Ready after Shutdown: %v", err)
	}
	if n := s.Stats().AbandonedCallbacks; n != 1 {
		t.Errorf("%d abandoned, want the Notify", n)
	}
	g.open()
	eventually(t, "the end of the abandoned Notify", func() bool { return !s.deliveries.Running() })
	if err := s.Close(); err != nil {
		t.Errorf("Close once nothing runs: %v", err)
	}
}

// C6: while Notify blocks, connections that are lost and made again leave
// no goroutine behind: what each one receives is queued, and its reader
// ends with it.
func TestSubscriberGoroutinesBoundedAcrossReconnects(t *testing.T) {
	setKeepAlive(t, time.Second)
	broker, pub := startBroker(t)
	g := newGate()
	s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: broker.URL(), Backoff: 10 * time.Millisecond}, Topics: []string{"events/+"},
		Notify: g.notify})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	defer g.open()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	pub.Publish("events/create", []byte(eventNotification))
	within(t, "Notify", g.entered)
	before := runtime.NumGoroutine()
	const cycles = 6
	for i := range cycles {
		broker.DropClients()
		eventually(t, "a new session", func() bool { return s.Sessions() == i+2 })
		pub.Publish("events/create", []byte(eventNotification))
		// Wait for the subscriber's delivery, not the broker log: the broker
		// logs a message before it writes it to the subscriber, and the log
		// also counts a publisher's resend of a message it did not see
		// acknowledged. Dropping clients on the log alone can close the
		// connection before the subscriber has read the message, and with
		// clean sessions that message is missed, as documented.
		eventually(t, "the notification received", func() bool { return s.Stats().Received >= uint64(i+2) })
	}
	eventually(t, "as many goroutines as before the reconnects", func() bool { return runtime.NumGoroutine() <= before+2 })
	eventually(t, "every notification received", func() bool { return s.Stats().Received >= cycles+1 })
	g.open()
	eventually(t, "every notification delivered", func() bool { return uint64(g.calls.Load()) == s.Stats().Received })
}

// C5: a Notify that falls behind fills the queue; what arrives then is
// dropped, counted and reported to OnDropped, and the rest is delivered
// in order once Notify returns.
func TestSubscriberQueueOverflowCounted(t *testing.T) {
	broker, pub := startBroker(t)
	g, m := newGate(), &counts{}
	s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: broker.URL(), Backoff: 10 * time.Millisecond}, Topics: []string{"events/+"},
		Queue: 2, Metrics: m, Notify: g.notify})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	defer g.open()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	pub.Publish("events/create", []byte(eventNotification))
	within(t, "Notify", g.entered)
	// Two wait behind the one in Notify: the queue is full.
	for range 2 {
		pub.Publish("events/create", []byte(eventNotification))
	}
	eventually(t, "the queue full", func() bool { return s.Stats().Received == 3 && s.deliveries.Waiting() == 2 })
	for range 7 {
		pub.Publish("events/create", []byte(eventNotification))
	}
	// A notification is counted as received before it is queued or
	// dropped: Stats are read once each of the ten is accounted for.
	eventually(t, "ten notifications received and accounted for", func() bool {
		st := s.Stats()
		return st.Received == 10 && st.Delivered+st.Dropped+st.Discarded+uint64(s.deliveries.Waiting()) == st.Received
	})
	if st, queued := s.Stats(), s.deliveries.Waiting(); st.Delivered != 1 || st.Dropped != 7 || st.Discarded != 0 || queued != 2 {
		t.Errorf("Stats %+v, %d queued: want one in Notify, two queued and 7 dropped", st, queued)
	}
	eventually(t, "OnDropped for each", func() bool { return m.get().dropped == 7 })
	g.open()
	eventually(t, "the queued delivered", func() bool { return g.calls.Load() == 3 })
	if st := s.Stats(); st.Delivered != 3 || st.Discarded != 0 {
		t.Errorf("Stats %+v", st)
	}
	if n := s.Sessions(); n != 1 {
		t.Errorf("%d sessions", n)
	}
}

// C10: a Notify that panics or ends its goroutine with runtime.Goexit is
// reported, and costs that call: the connection is kept and the next
// notification is delivered.
func TestSubscriberNotifyFailureKeepsConnection(t *testing.T) {
	for _, how := range []string{"panic", "Goexit"} {
		t.Run(how, func(t *testing.T) {
			broker, pub := startBroker(t)
			m := &counts{}
			var calls atomic.Int32
			s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: broker.URL(), Backoff: 10 * time.Millisecond}, Topics: []string{"events/+"},
				Metrics: m, Notify: func(context.Context, string, openadr.Notification) {
					if calls.Add(1) == 1 {
						if how == "panic" {
							panic("notify")
						}
						runtime.Goexit()
					}
				}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := s.Ready(ctx); err != nil {
				t.Fatal(err)
			}
			pub.Publish("events/create", []byte(eventNotification))
			eventually(t, "the first Notify", func() bool { return calls.Load() == 1 })
			pub.Publish("events/create", []byte(eventNotification))
			eventually(t, "the second Notify", func() bool { return calls.Load() == 2 })
			if n := s.Sessions(); n != 1 {
				t.Errorf("%d sessions: the failure of Notify ended the connection", n)
			}
			if got := m.get(); got.disconnected != 0 {
				t.Errorf("the Subscriber reported %+v", got)
			}
		})
	}
}

// heldLog is a log handler that blocks at the first entry whose message
// contains match, until released.
type heldLog struct {
	match   string
	first   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func newHeldLog(match string) *heldLog {
	return &heldLog{match: match, entered: make(chan struct{}), release: make(chan struct{})}
}

func (h *heldLog) Enabled(context.Context, slog.Level) bool { return true }
func (h *heldLog) Handle(_ context.Context, r slog.Record) error {
	if strings.Contains(r.Message, h.match) && h.first.CompareAndSwap(false, true) {
		close(h.entered)
		<-h.release
	}
	return nil
}
func (h *heldLog) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *heldLog) WithGroup(string) slog.Handler      { return h }

// C8: a Logger whose handler blocks does not hold up receiving: the
// notification after the entry it blocks in is delivered.
func TestSubscriberBlockedLoggerDoesNotHoldReceiving(t *testing.T) {
	broker, pub := startBroker(t)
	h := newHeldLog("not a notification")
	got := make(chan struct{}, 1)
	s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: broker.URL(), Backoff: 10 * time.Millisecond}, Topics: []string{"events/+"},
		Logger: slog.New(h), Notify: func(context.Context, string, openadr.Notification) {
			select {
			case got <- struct{}{}:
			default:
			}
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	defer close(h.release)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	pub.Publish("events/create", []byte("noise"))
	within(t, "the Logger's handler", h.entered)
	pub.Publish("events/create", []byte(eventNotification))
	within(t, "Notify while the Logger's handler blocks", got)
}

// C8: a Logger whose handler blocks does not hold up publishing: what is
// published after the entry it blocks in reaches the broker.
func TestPublisherBlockedLoggerDoesNotHoldPublishing(t *testing.T) {
	broker, _ := startBroker(t)
	h := newHeldLog("cannot be published")
	p, err := NewPublisher(PublisherConfig{Broker: Broker{URL: broker.URL(), Backoff: 10 * time.Millisecond}, Logger: slog.New(h)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = p.Close(ctx)
	}()
	defer close(h.release)
	// A wildcard: MQTT cannot carry it, and the entry for it blocks.
	p.Publish("events/#", []byte(eventNotification))
	within(t, "the Logger's handler", h.entered)
	p.Publish("events/create", []byte(eventNotification))
	eventually(t, "the next notification at the broker while the handler blocks", func() bool { return len(broker.Published()) == 1 })
	if st := p.Stats(); st.Dropped != 1 || st.Published != 1 {
		t.Errorf("Stats %+v", st)
	}
}

// C5: Metrics that block do not make Publish wait, however many are
// dropped: the callbacks beyond what may wait are dropped and counted.
func TestPublisherObservationsBounded(t *testing.T) {
	b := &blocker{entered: make(chan struct{}), release: make(chan struct{})}
	p, err := NewPublisher(PublisherConfig{Broker: nowhere, Queue: 1, Metrics: b})
	if err != nil {
		t.Fatal(err)
	}
	released := false
	defer func() {
		if !released {
			close(b.release)
		}
		expired, cancel := context.WithCancel(context.Background())
		cancel()
		_ = p.Close(expired)
	}()
	const n = 1000
	published := make(chan struct{})
	go func() {
		defer close(published)
		for range n {
			p.Publish("events/create", []byte(eventNotification))
		}
	}()
	within(t, "the Publish calls while OnDropped blocks", published)
	st := p.Stats()
	if st.Dropped < n-2 {
		t.Errorf("Stats %+v: want at least %d dropped", st, n-2)
	}
	if st.ObservationsDropped == 0 || st.ObservationsDropped > st.Dropped {
		t.Errorf("Stats %+v: want the OnDropped calls beyond the queue dropped", st)
	}
	close(b.release)
	released = true
	eventually(t, "the Metrics caught up", func() bool { return !p.obs.lane.Running() })
}

// A notification that arrives once the Subscriber is closed is counted as
// discarded, not dropped; a Shutdown whose context has already ended still
// stops the Subscriber.
func TestSubscriberReceiveAfterShutdown(t *testing.T) {
	s, err := NewSubscriber(SubscriberConfig{Broker: nowhere, Topics: []string{"events/+"},
		Notify: func(context.Context, string, openadr.Notification) {}})
	if err != nil {
		t.Fatal(err)
	}
	waiting := make(chan error, 1)
	go func() { waiting <- s.Ready(context.Background()) }()
	time.Sleep(10 * time.Millisecond) // into the wait, which Shutdown ends
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Shutdown(expired); err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Shutdown: %v", err)
	}
	within(t, "the Subscriber", s.done)
	if err := <-waiting; !errors.Is(err, openadr.ErrClosed) {
		t.Errorf("Ready waiting at Shutdown: %v", err)
	}
	s.receive("events/create", openadr.Notification{})
	if st := s.Stats(); st.Received != 1 || st.Discarded != 1 || st.Dropped != 0 {
		t.Errorf("Stats %+v", st)
	}
}
