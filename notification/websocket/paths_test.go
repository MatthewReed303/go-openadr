// SPDX-License-Identifier: MIT

package websocket

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/client"
	"github.com/otfabric/go-openadr/internal/guard/guardtest"
)

func TestConfig(t *testing.T) {
	notify := func(context.Context, openadr.Notification) {}
	dial := func(context.Context) (*client.NotificationStream, error) { return nil, errors.New("no") }
	for name, cfg := range map[string]SubscriberConfig{
		"no Dial":   {Notify: notify},
		"no Notify": {Dial: dial},
	} {
		if _, err := NewSubscriber(cfg); !errors.Is(err, openadr.ErrConfiguration) {
			t.Errorf("%s: %v", name, err)
		}
	}
	s, err := NewSubscriber(SubscriberConfig{Dial: dial, Notify: notify})
	if err != nil {
		t.Fatal(err)
	}
	if s.cfg.KeepAlive != 30*time.Second || s.cfg.Backoff != time.Second || s.cfg.Queue != 256 {
		t.Errorf("defaults: %+v", s.cfg)
	}
	_ = s.Close()
}

// hasEntry reports whether an entry's message contains text.
func hasEntry(text string) func([]guardtest.Entry) bool {
	return func(entries []guardtest.Entry) bool {
		for _, e := range entries {
			if strings.Contains(e.Message, text) {
				return true
			}
		}
		return false
	}
}

// A VTN that cannot be reached: logged once, Ready waits for its context,
// a Close during the wait before the next attempt returns, and Ready after
// it says so.
func TestWithoutVTN(t *testing.T) {
	h := guardtest.NewHandler()
	var dials atomic.Int32
	s, err := NewSubscriber(SubscriberConfig{Logger: h.Logger(), Backoff: time.Hour,
		Dial: func(context.Context) (*client.NotificationStream, error) {
			dials.Add(1)
			return nil, errors.New("unreachable")
		},
		Notify: func(context.Context, openadr.Notification) {}})
	if err != nil {
		t.Fatal(err)
	}
	h.Wait(t, "the failure to connect logged", hasEntry("cannot connect"))
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := s.Ready(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Ready without a VTN: %v", err)
	}
	waiting := make(chan error, 1)
	go func() { waiting <- s.Ready(context.Background()) }()
	time.Sleep(10 * time.Millisecond) // into the wait, which Close ends
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if err := <-waiting; !errors.Is(err, openadr.ErrClosed) {
		t.Errorf("Ready waiting at Close: %v", err)
	}
	if err := s.Ready(context.Background()); !errors.Is(err, openadr.ErrClosed) {
		t.Errorf("Ready after Close: %v", err)
	}
	if n := dials.Load(); n != 1 {
		t.Errorf("%d dials", n)
	}
}

// A Dial that does not return normally is logged, and counts as one that
// failed.
func TestDialThatDoesNotReturnNormally(t *testing.T) {
	v := startVTN(t)
	h := guardtest.NewHandler()
	var dials atomic.Int32
	s, err := NewSubscriber(SubscriberConfig{Logger: h.Logger(), Backoff: 10 * time.Millisecond,
		Dial: func(ctx context.Context) (*client.NotificationStream, error) {
			if dials.Add(1) == 1 {
				guardtest.Stop()
			}
			return v.ven.NotificationStream(ctx)
		},
		Notify: func(context.Context, openadr.Notification) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	h.WaitFailures(t, "Dial", 1)
}

// Shutdown whose context ends while Dial, on the Subscriber's goroutine,
// ignores its own returns ctx.Err(); the Subscriber stops once Dial has
// returned.
func TestShutdownWhileDialBlocks(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	s, err := NewSubscriber(SubscriberConfig{
		Dial: func(context.Context) (*client.NotificationStream, error) {
			close(entered)
			<-release
			return nil, errors.New("released")
		},
		Notify: func(context.Context, openadr.Notification) {}})
	if err != nil {
		t.Fatal(err)
	}
	within(t, "Dial", entered)
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := s.Shutdown(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown: %v", err)
	}
	close(release)
	within(t, "the Subscriber", s.done)
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// A Dial that calls Close and then opens a WebSocket: the WebSocket is
// closed, and the Subscriber stops.
func TestDialThatClosesAndConnects(t *testing.T) {
	v := startVTN(t)
	var s *Subscriber
	created := make(chan struct{})
	sub, err := NewSubscriber(SubscriberConfig{
		Dial: func(context.Context) (*client.NotificationStream, error) {
			<-created
			_ = s.Close()
			return v.ven.NotificationStream(context.Background())
		},
		Notify: func(context.Context, openadr.Notification) {}})
	if err != nil {
		t.Fatal(err)
	}
	s = sub
	close(created)
	within(t, "the Subscriber", s.done)
	if n := s.Sessions(); n != 0 {
		t.Errorf("%d sessions", n)
	}
	_ = s.Close()
}

// receiving is Metrics whose OnReceived does what f says.
type receiving struct{ f func() }

func (*receiving) OnConnected()         {}
func (*receiving) OnDisconnected(error) {}
func (m *receiving) OnReceived()        { m.f() }

// An OnReceived that does not return normally is logged, and Notify is
// still called; one that calls Close keeps its notification from Notify.
func TestOnReceived(t *testing.T) {
	t.Run("does not return normally", func(t *testing.T) {
		v := startVTN(t)
		h := guardtest.NewHandler()
		var notified atomic.Int32
		s, err := NewSubscriber(SubscriberConfig{Dial: v.ven.NotificationStream, Logger: h.Logger(), Metrics: &receiving{f: guardtest.Stop},
			Notify: func(context.Context, openadr.Notification) { notified.Add(1) }})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.Ready(ctx); err != nil {
			t.Fatal(err)
		}
		v.notify(t)
		h.WaitFailures(t, "Metrics.OnReceived", 1)
		eventually(t, "Notify", func() bool { return notified.Load() == 1 })
	})
	t.Run("calls Close", func(t *testing.T) {
		v := startVTN(t)
		var (
			s        *Subscriber
			notified atomic.Int32
			created  = make(chan struct{})
			returned = make(chan struct{})
		)
		m := &receiving{f: func() {
			<-created
			_ = s.Close()
			close(returned)
		}}
		sub, err := NewSubscriber(SubscriberConfig{Dial: v.ven.NotificationStream, Metrics: m,
			Notify: func(context.Context, openadr.Notification) { notified.Add(1) }})
		if err != nil {
			t.Fatal(err)
		}
		s = sub
		close(created)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.Ready(ctx); err != nil {
			t.Fatal(err)
		}
		v.notify(t)
		within(t, "Close from OnReceived", returned)
		if err := s.Close(); err != nil {
			t.Error(err)
		}
		if n := notified.Load(); n != 0 {
			t.Errorf("Notify called %d times", n)
		}
		if st := s.Stats(); st.Discarded != 1 || st.Delivered != 0 {
			t.Errorf("Stats %+v", st)
		}
	})
}

// A notification that arrives once the Subscriber is closed is counted as
// discarded, not dropped.
func TestReceiveAfterClose(t *testing.T) {
	s, err := NewSubscriber(SubscriberConfig{
		Dial:   func(ctx context.Context) (*client.NotificationStream, error) { <-ctx.Done(); return nil, ctx.Err() },
		Notify: func(context.Context, openadr.Notification) {}})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	s.receive(openadr.Notification{})
	if st := s.Stats(); st.Received != 1 || st.Discarded != 1 || st.Dropped != 0 {
		t.Errorf("Stats %+v", st)
	}
}

// A WebSocket that the VTN ends is logged and reported; a Close during the
// wait before the next attempt returns.
func TestConnectionLost(t *testing.T) {
	v := startVTN(t)
	h := guardtest.NewHandler()
	m := &tally{}
	s, err := NewSubscriber(SubscriberConfig{Dial: v.ven.NotificationStream, Logger: h.Logger(), Metrics: m, Backoff: time.Hour,
		Notify: func(context.Context, openadr.Notification) {}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	stream := s.stream
	s.mu.Unlock()
	// Ended under the Subscriber, as by the VTN.
	_ = stream.Close()
	h.Wait(t, "the lost connection logged", hasEntry("connection to the VTN lost"))
	eventually(t, "OnDisconnected", func() bool { return m.disconnected.Load() == 1 })
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}
