// SPDX-License-Identifier: MIT

package webhook

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// gatedHandler is a log handler whose entries at Warn and above wait for
// release.
type gatedHandler struct {
	entered chan struct{}
	release chan struct{}
}

func (h *gatedHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *gatedHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Level < slog.LevelWarn {
		return nil
	}
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	return nil
}
func (h *gatedHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *gatedHandler) WithGroup(string) slog.Handler      { return h }

// gatedFailures is Metrics whose OnFailed waits for release.
type gatedFailures struct {
	entered chan struct{}
	release chan struct{}
}

func (m *gatedFailures) OnDelivered(int, time.Duration) {}
func (m *gatedFailures) OnFailed(int, time.Duration, error) {
	select {
	case m.entered <- struct{}{}:
	default:
	}
	<-m.release
}
func (m *gatedFailures) OnDropped() {}

// failuresHoldNoWorker sends four notifications that are refused for good,
// so that the Logger or the Metrics are told, while they block, and then
// one to another webhook: it is delivered.
func failuresHoldNoWorker(t *testing.T, cfg func(entered, release chan struct{}) SenderConfig) {
	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://203.0.113.1/elsewhere", http.StatusFound)
	}))
	defer refusing.Close()
	var once sync.Once
	delivered := make(chan struct{})
	good := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { once.Do(func() { close(delivered) }) }))
	defer good.Close()

	entered, release := make(chan struct{}, 1), make(chan struct{})
	c := cfg(entered, release)
	c.AllowInsecure, c.Workers = true, 4
	s := NewSender(c)
	defer func() {
		close(release)
		closeSender(t, s)
	}()
	for i := range 4 {
		s.SendConfirmed(refusing.URL+"/"+string(rune('a'+i)), "", []byte("n"), nil)
	}
	within(t, "a failure reported", entered)
	waitFor(t, "the four failures", func() bool { return s.Stats().Failed == 4 })
	s.SendConfirmed(good.URL+"/other", "", []byte("n"), nil)
	within(t, "the other notification", delivered)
}

func TestSenderBlockedLoggerHoldsNoWorker(t *testing.T) {
	failuresHoldNoWorker(t, func(entered, release chan struct{}) SenderConfig {
		return SenderConfig{Logger: slog.New(&gatedHandler{entered: entered, release: release})}
	})
}

func TestSenderBlockedMetricsHoldNoWorker(t *testing.T) {
	failuresHoldNoWorker(t, func(entered, release chan struct{}) SenderConfig {
		return SenderConfig{Metrics: &gatedFailures{entered: entered, release: release}}
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not within 10s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// hangingHosts is a webhook server that every host name reaches, through
// the Sender's own client; requests to hosts that start with "hang" are
// answered when the test ends.
type hangingHosts struct {
	srv     *httptest.Server
	release chan struct{}
	now     atomic.Int32
	most    atomic.Int32
	other   chan time.Time
}

func newHangingHosts(t *testing.T) *hangingHosts {
	h := &hangingHosts{release: make(chan struct{}), other: make(chan time.Time, 16)}
	h.srv = httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Host, "hang") {
			h.other <- time.Now()
			return
		}
		n := h.now.Add(1)
		defer h.now.Add(-1)
		for {
			m := h.most.Load()
			if n <= m || h.most.CompareAndSwap(m, n) {
				break
			}
		}
		select {
		case <-h.release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		close(h.release)
		h.srv.Close()
	})
	return h
}

// route makes every host name of the Sender's own client reach h.
func (h *hangingHosts) route(s *Sender) {
	addr := h.srv.Listener.Addr().String()
	var d net.Dialer
	s.client.Transport.(*http.Transport).DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return d.DialContext(ctx, network, addr)
	}
}

// One owner's notifications to webhooks that do not answer have half the
// workers at most, with the default configuration: another owner's is
// delivered at once, not after their timeout.
func TestSenderOwnerHasHalfTheWorkers(t *testing.T) {
	h := newHangingHosts(t)
	s := NewSender(SenderConfig{AllowInsecure: true})
	h.route(s)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = s.Close(ctx)
	}()
	for round := range 3 {
		for i := range 4 {
			s.SendFor("peer", "http://hang"+string(rune('a'+i))+".example/hook", "", []byte("n"), nil)
		}
		if round == 0 {
			waitFor(t, "two requests of the owner", func() bool { return h.now.Load() == 2 })
		}
		start := time.Now()
		s.SendFor("other", "http://other.example/hook", "", []byte("n"), nil)
		select {
		case at := <-h.other:
			if d := at.Sub(start); d > 2*time.Second {
				t.Errorf("round %d: the other owner's notification took %v", round, d)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d: the other owner's notification was not delivered within 5s", round)
		}
	}
	if most := h.most.Load(); most != 2 {
		t.Errorf("the owner had %d requests on their way at most, want 2 (half of 4 workers)", most)
	}
}

// One owner takes no more than its share of what may wait: past it, its
// notifications are dropped, another owner's are not.
func TestSenderOwnerHasItsShareOfTheQueue(t *testing.T) {
	h := newHangingHosts(t)
	s := NewSender(SenderConfig{AllowInsecure: true, Workers: 2, Queue: 1})
	h.route(s)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = s.Close(ctx)
	}()
	dropped := make(chan error, 8)
	for i := range 4 {
		s.SendFor("peer", "http://hang"+string(rune('a'+i))+".example/hook", "", []byte("n"), func(err error) {
			if err != nil {
				dropped <- err
			}
		})
	}
	if s.Stats().Dropped == 0 {
		t.Fatal("the owner's notifications past its share were not dropped")
	}
	got := make(chan error, 1)
	s.SendFor("other", "http://other.example/hook", "", []byte("n"), func(err error) { got <- err })
	select {
	case err := <-got:
		if err != nil {
			t.Fatalf("the other owner's notification: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the other owner's notification was not delivered within 5s")
	}
	select {
	case err := <-dropped:
		if !strings.Contains(err.Error(), "queue") {
			t.Errorf("a dropped notification's error: %v", err)
		}
	default:
		t.Error("the done function of a dropped notification was not called")
	}
}

// stuckClient is an HTTPClient whose requests to hosts that start with
// "stuck" do not end with their context.
type stuckClient struct {
	srv     *httptest.Server
	release chan struct{}
}

func (c *stuckClient) Do(r *http.Request) (*http.Response, error) {
	if strings.HasPrefix(r.URL.Hostname(), "stuck") {
		<-c.release
		return nil, errors.New("released")
	}
	return c.srv.Client().Do(r.Clone(r.Context()))
}

// An application's HTTPClient that does not end with the request's
// context is given up on a grace period after the timeout: the worker
// goes on, and the request is counted.
func TestSenderHTTPClientThatDoesNotReturnIsAbandoned(t *testing.T) {
	grace := abandonGrace
	abandonGrace = 50 * time.Millisecond
	defer func() { abandonGrace = grace }()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	release := make(chan struct{})
	defer close(release)
	client := &stuckClient{srv: srv, release: release}
	s := NewSender(SenderConfig{AllowInsecure: true, Workers: 1, Attempts: 1, Timeout: 100 * time.Millisecond, HTTPClient: &http.Client{Transport: stuckTransport(client.Do)}})
	defer closeSender(t, s)

	failed := make(chan error, 1)
	s.SendConfirmed("http://stuck.example/hook", "", []byte("n"), func(err error) { failed <- err })
	delivered := make(chan error, 1)
	s.SendConfirmed(srv.URL+"/ok", "", []byte("n"), func(err error) { delivered <- err })
	select {
	case err := <-failed:
		if err == nil || !strings.Contains(err.Error(), "did not return") {
			t.Errorf("the stuck request: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the stuck request was not given up within 5s")
	}
	select {
	case err := <-delivered:
		if err != nil {
			t.Errorf("the next notification: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the next notification was not delivered within 5s")
	}
	if n := s.Stats().AbandonedRequests; n != 1 {
		t.Errorf("AbandonedRequests = %d, want 1", n)
	}
}

type stuckTransport func(*http.Request) (*http.Response, error)

func (f stuckTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A done function that has not returned keeps its notification in the
// shares of its host and owner: that owner's next notifications are
// dropped past the share, another owner's are still delivered.
func TestSenderBlockedDoneHoldsItsShare(t *testing.T) {
	h := newHangingHosts(t)
	s := NewSender(SenderConfig{AllowInsecure: true, Workers: 2, Queue: 1})
	h.route(s)
	release := make(chan struct{})
	defer func() {
		close(release)
		closeSender(t, s)
	}()
	entered := make(chan struct{})
	s.SendFor("peer", "http://first.example/hook", "", []byte("n"), func(error) {
		close(entered)
		<-release
	})
	within(t, "the done function", entered)
	<-h.other
	dropped := make(chan error, 1)
	s.SendFor("peer", "http://second.example/hook", "", []byte("n"), func(err error) { dropped <- err })
	select {
	case err := <-dropped:
		if err == nil || !strings.Contains(err.Error(), "queue is full") {
			t.Errorf("the owner's next notification: %v, want dropped", err)
		}
	default:
		t.Error("the owner's next notification was queued while its done function holds the share")
	}
	s.SendFor("other", "http://third.example/hook", "", []byte("n"), nil)
	select {
	case <-h.other:
	case <-time.After(5 * time.Second):
		t.Fatal("another owner's notification was not delivered while a done function blocks")
	}
	waitFor(t, "two delivered", func() bool { return s.Stats().Delivered == 2 })
	if st := s.Stats(); st.Dropped != 1 {
		t.Errorf("Stats: %+v, want 1 dropped", st)
	}
}
