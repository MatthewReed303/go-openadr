// SPDX-License-Identifier: MIT

package webhook

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-openadr/internal/guard/guardtest"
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

// The notifications of one owner to webhooks that do not answer have one
// worker of the default eight at most: two owners with two such webhooks
// each leave six workers, and another owner's notification is delivered at
// once, not after their timeout.
func TestSenderOwnerHasItsShareOfTheWorkers(t *testing.T) {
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
			owner := "peer-" + string(rune('a'+i%2))
			s.SendFor(owner, "http://hang"+string(rune('a'+i))+".example/hook", "", []byte("n"), nil)
		}
		if round == 0 {
			waitFor(t, "one request of each owner", func() bool { return h.now.Load() == 2 })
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
		t.Errorf("%d requests to webhooks that do not answer were on their way at most, want 2 (one per owner)", most)
	}
}

// With more workers, an owner's share grows with them: an eighth.
func TestSenderOwnerShareGrowsWithTheWorkers(t *testing.T) {
	h := newHangingHosts(t)
	s := NewSender(SenderConfig{AllowInsecure: true, Workers: 16})
	h.route(s)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = s.Close(ctx)
	}()
	for i := range 4 {
		s.SendFor("peer", "http://hang"+string(rune('a'+i))+".example/hook", "", []byte("n"), nil)
	}
	waitFor(t, "two requests of the owner", func() bool { return h.now.Load() == 2 })
	time.Sleep(50 * time.Millisecond)
	if n := h.now.Load(); n != 2 {
		t.Errorf("%d requests of one owner on their way, want 2 (an eighth of 16 workers)", n)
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

// When what may wait is full in all, an owner with nothing waiting takes
// the place of the newest notification of the owner with the most waiting.
func TestSenderFullQueueMakesRoomForAnotherOwner(t *testing.T) {
	h := newHangingHosts(t)
	s := NewSender(SenderConfig{AllowInsecure: true, Workers: 2, Queue: 2, Timeout: 200 * time.Millisecond, Attempts: 1})
	h.route(s)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = s.Close(ctx)
	}()
	var mu sync.Mutex
	outcomes := map[string]error{}
	record := func(name string) func(error) {
		return func(err error) {
			mu.Lock()
			outcomes[name] = err
			mu.Unlock()
		}
	}
	// Each owner: one on its way, two waiting behind it.
	for k, owner := range []string{"a", "b"} {
		s.SendFor(owner, "http://hang"+owner+".example/hook", "", []byte("n"), record(owner+"0"))
		waitFor(t, "the request of "+owner, func() bool { return h.now.Load() == int32(k+1) })
		for i := 1; i < 3; i++ {
			s.SendFor(owner, "http://hang"+owner+".example/hook", "", []byte("n"), record(fmt.Sprint(owner, i)))
		}
	}
	if st := s.Stats(); st.Dropped != 0 {
		t.Fatalf("dropped before the queue was full: %+v", st)
	}
	s.SendFor("c", "http://other.example/hook", "", []byte("n"), record("c"))
	select {
	case <-h.other:
	case <-time.After(5 * time.Second):
		t.Fatal("the notification of an owner with nothing waiting was not delivered")
	}
	waitFor(t, "the outcome of the newest of a or b", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return outcomes["a2"] != nil || outcomes["b2"] != nil
	})
	mu.Lock()
	for _, k := range []string{"a2", "b2"} {
		if err := outcomes[k]; err != nil && !strings.Contains(err.Error(), "queue is full") {
			t.Errorf("%s: %v", k, err)
		}
	}
	mu.Unlock()
	if n := s.Stats().Dropped; n != 1 {
		t.Errorf("Dropped = %d, want 1", n)
	}
}

// When what may wait is full in all and the owner with the most waiting
// has it all at the heads of lanes, or no owner has more waiting than the
// sender's owner, the new notification is the one dropped.
func TestSenderFullQueueWithoutALargerBacklog(t *testing.T) {
	h := newHangingHosts(t)
	// 6 may wait in all, 3 for one host or owner.
	s := NewSender(SenderConfig{AllowInsecure: true, Workers: 2, Queue: 3, Timeout: time.Minute})
	h.route(s)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = s.Close(ctx)
	}()
	// a: one on its way, three waiting, each at the head of a lane of its
	// own (a lane's head waits while its host has a request on its way).
	s.SendFor("a", "http://hanga.example/0", "", []byte("n"), nil)
	waitFor(t, "the request of a", func() bool { return h.now.Load() == 1 })
	for i := 1; i <= 3; i++ {
		s.SendFor("a", fmt.Sprintf("http://hanga.example/%d", i), "", []byte("n"), nil)
	}
	// b: one on its way, two waiting behind it.
	s.SendFor("b", "http://hangb.example/0", "", []byte("n"), nil)
	waitFor(t, "the request of b", func() bool { return h.now.Load() == 2 })
	s.SendFor("b", "http://hangb.example/0", "", []byte("n"), nil)
	s.SendFor("b", "http://hangb.example/0", "", []byte("n"), nil)
	// c: waits for a worker; now full in all.
	s.SendFor("c", "http://hangc.example/0", "", []byte("n"), nil)
	if n := s.Stats().Dropped; n != 0 {
		t.Fatalf("Dropped = %d before the queue was full", n)
	}
	s.SendFor("d", "http://hangd.example/0", "", []byte("n"), nil)
	if n := s.Stats().Dropped; n != 1 {
		t.Fatalf("Dropped = %d, want 1: a has the most waiting, all at the heads of its lanes", n)
	}
	s.SendFor("b", "http://hangb.example/1", "", []byte("n"), nil)
	if n := s.Stats().Dropped; n != 2 {
		t.Fatalf("Dropped = %d, want 2: no owner has more waiting than b and one more", n)
	}
}

// A done function that does not return before Close's context ends is
// abandoned and counted, and Close returns the context's error.
func TestSenderCloseAbandonsADoneFunction(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	release := make(chan struct{})
	defer close(release)
	entered := make(chan struct{})
	s := NewSender(SenderConfig{AllowInsecure: true})
	s.SendConfirmed(srv.URL, "", []byte("n"), func(error) {
		close(entered)
		<-release
	})
	within(t, "the done function", entered)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := s.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Close: %v, want the context's error", err)
	}
	if n := s.Stats().AbandonedCallbacks; n != 1 {
		t.Errorf("AbandonedCallbacks = %d, want 1", n)
	}
}

// An HTTPClient that panics fails the attempt, and the panic is logged.
func TestSenderHTTPClientThatPanics(t *testing.T) {
	h := guardtest.NewHandler()
	client := &http.Client{Transport: stuckTransport(func(*http.Request) (*http.Response, error) { guardtest.Stop(); return nil, nil })}
	s := NewSender(SenderConfig{AllowInsecure: true, Attempts: 1, HTTPClient: client, Logger: h.Logger()})
	defer closeSender(t, s)
	failed := make(chan error, 1)
	s.SendConfirmed("http://panics.example/hook", "", []byte("n"), func(err error) { failed <- err })
	select {
	case err := <-failed:
		if err == nil || !strings.Contains(err.Error(), "did not return normally") {
			t.Errorf("the attempt: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no outcome within 5s")
	}
	h.WaitFailures(t, "SenderConfig.HTTPClient", 1)
}

// When Close runs out of time, a request of an HTTPClient that does not
// end with its context is abandoned at once, not after the grace period.
func TestSenderCloseAbandonsAStuckRequestAtOnce(t *testing.T) {
	grace := abandonGrace
	abandonGrace = time.Hour
	defer func() { abandonGrace = grace }()
	release := make(chan struct{})
	defer close(release)
	entered := make(chan struct{})
	client := &http.Client{Transport: stuckTransport(func(*http.Request) (*http.Response, error) {
		close(entered)
		<-release
		return nil, errors.New("released")
	})}
	s := NewSender(SenderConfig{AllowInsecure: true, HTTPClient: client, Timeout: time.Hour})
	s.Send("http://stuck.example/hook", "", []byte("n"))
	within(t, "the request", entered)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := s.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Close: %v, want the context's error", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("Close took %v", d)
	}
	if n := s.Stats().AbandonedRequests; n != 1 {
		t.Errorf("AbandonedRequests = %d, want 1", n)
	}
}
