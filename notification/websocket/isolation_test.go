// SPDX-License-Identifier: MIT

package websocket

import (
	"context"
	"errors"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/client"
	"github.com/otfabric/go-openadr/internal/guard/guardtest"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// The code of the application (Notify, the Metrics, the Logger's handler)
// runs apart from the goroutine that reads the WebSocket. Rows of the
// callback isolation matrix: C1 a blocking callback, C5 saturation, C11 a
// bounded Close.

// vtn is a VTN with WebSocket notifications, a BL that creates programs,
// and a VEN subscribed to their creation over the WebSocket.
type vtn struct {
	bl  *client.BL
	ven *client.VEN
	n   atomic.Int32
}

func startVTN(t *testing.T) *vtn {
	t.Helper()
	srv, err := server.New(server.Config{Store: storage.NewMemory(), Validator: tokens, TokenURL: "https://idp.example/token",
		WebSocket: &server.WebSocketConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	t.Cleanup(func() {
		_ = srv.Close()
		hs.Close()
	})
	bl, _ := client.NewBL(client.Config{BaseURL: hs.URL, Tokens: client.StaticToken("bl")})
	ven, _ := client.NewVEN(client.Config{BaseURL: hs.URL, Tokens: client.StaticToken("ven")})
	sub := openadr.Subscription{ClientName: "ws", ObjectOperations: []openadr.ObjectOperation{{
		Objects: []openadr.ObjectType{openadr.ObjectProgram}, Operations: []openadr.Operation{openadr.OperationCreate}, Mechanism: openadr.MechanismWebSocket}}}
	if _, err := ven.CreateSubscription(context.Background(), sub); err != nil {
		t.Fatal(err)
	}
	return &vtn{bl: bl, ven: ven}
}

// notify makes the VTN send one notification.
func (v *vtn) notify(t *testing.T) {
	t.Helper()
	name := "p" + strconv.Itoa(int(v.n.Add(1)))
	if _, err := v.bl.CreateProgram(context.Background(), openadr.Program{Name: name}); err != nil {
		t.Fatal(err)
	}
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
	once    sync.Once
}

func newGate() *gate { return &gate{entered: make(chan struct{}), release: make(chan struct{})} }

func (g *gate) notify(context.Context, openadr.Notification) {
	if g.calls.Add(1) == 1 {
		close(g.entered)
		<-g.release
	}
}

func (g *gate) open() { g.once.Do(func() { close(g.release) }) }

// tally counts the Metrics callbacks.
type tally struct{ connected, disconnected, received atomic.Int32 }

func (m *tally) OnConnected()         { m.connected.Add(1) }
func (m *tally) OnDisconnected(error) { m.disconnected.Add(1) }
func (m *tally) OnReceived()          { m.received.Add(1) }

func within(t *testing.T, what string, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not happen within 10s", what)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not within 10s", what)
		}
	}
}

// C1: while Notify blocks for longer than two keep-alive periods, the
// WebSocket is still read: the VTN's answers to the pings keep it up, and
// what arrives meanwhile is received and queued.
func TestReaderKeepsReadingWhileNotifyBlocks(t *testing.T) {
	v := startVTN(t)
	g, m := newGate(), &tally{}
	const keepAlive = 100 * time.Millisecond
	s, err := NewSubscriber(SubscriberConfig{Dial: v.ven.NotificationStream, Notify: g.notify, Metrics: m,
		KeepAlive: keepAlive, Backoff: 10 * time.Millisecond})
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
	v.notify(t)
	within(t, "Notify", g.entered)
	// The phenomenon is a duration: ten keep-alive periods.
	time.Sleep(10 * keepAlive)
	v.notify(t)
	if !soon(func() bool { return s.Stats().Received == 2 }) {
		t.Errorf("Stats %+v: want the second notification received while Notify blocks", s.Stats())
	}
	g.open()
	// A WebSocket given up meanwhile would have lost it.
	eventually(t, "the second notification delivered", func() bool { return g.calls.Load() == 2 })
	if n := s.Sessions(); n != 1 {
		t.Errorf("%d sessions: the WebSocket was given up while Notify blocked", n)
	}
	if n := m.disconnected.Load(); n != 0 {
		t.Errorf("%d disconnections", n)
	}
}

// C11: Close returns within its bound while Notify blocks and ignores its
// context; Shutdown within its context. The Notify is abandoned and
// counted, and what was queued behind it is discarded and counted.
func TestCloseIsBoundedWhileNotifyBlocks(t *testing.T) {
	v := startVTN(t)
	g := newGate()
	defer g.open()
	s, err := NewSubscriber(SubscriberConfig{Dial: v.ven.NotificationStream, Notify: g.notify, Backoff: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		v.notify(t)
	}
	within(t, "Notify", g.entered)
	if !soon(func() bool { return s.Stats().Received == 3 }) {
		t.Errorf("Stats %+v: want three notifications received while Notify blocks", s.Stats())
	}

	short, stop := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stop()
	if err := s.Shutdown(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown: %v, want context.DeadlineExceeded", err)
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

// C5: a Notify that falls behind fills the queue; what arrives then is
// dropped and counted, and the rest is delivered once Notify returns.
func TestQueueOverflowCounted(t *testing.T) {
	v := startVTN(t)
	g := newGate()
	h := guardtest.NewHandler()
	s, err := NewSubscriber(SubscriberConfig{Dial: v.ven.NotificationStream, Notify: g.notify, Queue: 2, Backoff: 10 * time.Millisecond, Logger: h.Logger()})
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
	v.notify(t)
	within(t, "Notify", g.entered)
	// Two wait behind the one in Notify: the queue is full.
	for range 2 {
		v.notify(t)
	}
	eventually(t, "the queue full", func() bool { return s.Stats().Received == 3 && s.deliveries.Waiting() == 2 })
	for range 4 {
		v.notify(t)
	}
	// A notification is counted as received before it is queued or
	// dropped: Stats are read once each of the seven is accounted for.
	eventually(t, "seven notifications received and accounted for", func() bool {
		st := s.Stats()
		return st.Received == 7 && st.Delivered+st.Dropped+st.Discarded+uint64(s.deliveries.Waiting()) == st.Received
	})
	if st, queued := s.Stats(), s.deliveries.Waiting(); st.Delivered != 1 || st.Dropped != 4 || st.Discarded != 0 || queued != 2 {
		t.Errorf("Stats %+v, %d queued: want one in Notify, two queued and 4 dropped", st, queued)
	}
	h.Wait(t, "the dropped notifications logged", hasEntry("queue full"))
	g.open()
	eventually(t, "the queued delivered", func() bool { return g.calls.Load() == 3 })
	if n := s.Sessions(); n != 1 {
		t.Errorf("%d sessions", n)
	}
}

// Close from Notify, from a Metrics callback and from Dial returns, and the
// Subscriber stops.
func TestCloseFromCallbacks(t *testing.T) {
	for _, from := range []string{"Notify", "OnConnected", "Dial"} {
		t.Run(from, func(t *testing.T) {
			v := startVTN(t)
			var (
				s        *Subscriber
				created  = make(chan struct{})
				returned = make(chan struct{})
				once     sync.Once
			)
			closeHere := func(at string) {
				if at != from {
					return
				}
				once.Do(func() {
					<-created
					if err := s.Close(); err != nil {
						t.Errorf("Close from %s: %v", from, err)
					}
					close(returned)
				})
			}
			m := &hookMetrics{connected: func() { closeHere("OnConnected") }}
			sub, err := NewSubscriber(SubscriberConfig{
				Dial: func(ctx context.Context) (*client.NotificationStream, error) {
					closeHere("Dial")
					return v.ven.NotificationStream(ctx)
				},
				Notify:  func(context.Context, openadr.Notification) { closeHere("Notify") },
				Metrics: m, Backoff: 10 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			s = sub
			close(created)
			if from == "Notify" {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := s.Ready(ctx); err != nil {
					t.Fatal(err)
				}
				v.notify(t)
			}
			within(t, "Close from "+from, returned)
			within(t, "the Subscriber", s.done)
			if err := s.Close(); err != nil {
				t.Errorf("Close after: %v", err)
			}
		})
	}
}

// hookMetrics calls connected at OnConnected.
type hookMetrics struct{ connected func() }

func (m *hookMetrics) OnConnected()       { m.connected() }
func (*hookMetrics) OnDisconnected(error) {}
func (*hookMetrics) OnReceived()          {}
