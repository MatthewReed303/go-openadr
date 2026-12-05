// SPDX-License-Identifier: MIT

package webhook

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// gatedDelivered are Metrics whose OnDelivered reports on entered and then
// waits for release.
type gatedDelivered struct {
	entered   chan struct{}
	release   chan struct{}
	delivered atomic.Int32
}

func (m *gatedDelivered) OnDelivered(int, time.Duration) {
	m.delivered.Add(1)
	m.entered <- struct{}{}
	<-m.release
}
func (*gatedDelivered) OnFailed(int, time.Duration, error) {}
func (*gatedDelivered) OnDropped()                         {}

// stackHas reports whether a goroutine's stack holds fn.
func stackHas(fn string) bool {
	buf := make([]byte, 1<<20)
	return strings.Contains(string(buf[:runtime.Stack(buf, true)]), fn)
}

// C1, C8, C11: a callback of the Metrics that blocks holds no worker: a
// notification sent after it is delivered while it blocks. Close(ctx)
// returns ctx.Err() when ctx ends while the callback blocks; the callback
// is counted as abandoned, and is the only goroutine of the Sender left.
// Once it returns, nothing of the Sender is left.
func TestSenderCloseAbandonsACallback(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	defer srv.Close()
	m := &gatedDelivered{entered: make(chan struct{}, 1), release: make(chan struct{})}
	released := false
	release := func() {
		if !released {
			released = true
			close(m.release)
		}
	}
	defer release()
	s := NewSender(SenderConfig{AllowInsecure: true, Workers: 1, Metrics: m})
	s.SendConfirmed(srv.URL+"/a", "", []byte("n"), nil)
	within(t, "OnDelivered", m.entered)
	second := make(chan error, 1)
	s.SendConfirmed(srv.URL+"/a", "", []byte("n"), func(err error) { second <- err })
	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("the second notification: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a blocked OnDelivered held the only worker")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	closed := make(chan error, 1)
	go func() { closed <- s.Close(ctx) }()
	select {
	case err := <-closed:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Close: %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		release()
		t.Fatal("Close did not return when its context had ended")
	}
	if st := s.Stats(); st.AbandonedCallbacks != 1 || st.Delivered != 2 {
		t.Fatalf("stats %+v; want 2 delivered and the callback abandoned", st)
	}
	if !stackHas("webhook.(*gatedDelivered).OnDelivered") {
		t.Fatal("the callback is not running")
	}
	release()
	deadline := time.Now().Add(10 * time.Second)
	for s.observe.Running() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s.observe.Running() {
		t.Fatal("the observation goroutine did not end after its callback returned")
	}
	if st := s.Stats(); st.AbandonedCallbacks != 0 || st.ObservationsDiscarded != 1 {
		t.Fatalf("stats %+v; want the second OnDelivered discarded and nothing abandoned", st)
	}
	if n := requests.Load(); n != 2 {
		t.Fatalf("%d requests, want 2", n)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close after the callback ended: %v", err)
	}
}

// A worker in the library's code when ctx ends is waited for: a request
// that never answers is cancelled, and Close returns once the worker has
// given up.
func TestSenderCloseWaitsForItsOwnWork(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// Once the body is read, the server sees the client go away.
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer srv.Close()
	given := make(chan error, 1)
	s := NewSender(SenderConfig{AllowInsecure: true, Workers: 1, Timeout: time.Hour})
	s.SendConfirmed(srv.URL, "", []byte("n"), func(err error) { given <- err })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := s.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close: %v", err)
	}
	within(t, "the end of the worker", s.idle)
	if err := <-given; err == nil {
		t.Fatal("delivered")
	}
}
