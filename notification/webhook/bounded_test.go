// SPDX-License-Identifier: MIT

package webhook_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/notification/webhook"
)

// boundTransport answers each request by its host: "hang*" hosts never
// (it ignores the request's context, as an application's transport may),
// until release is closed; any other host 200.
type boundTransport struct {
	hanging atomic.Int32
	release chan struct{}
}

func newBoundTransport() *boundTransport { return &boundTransport{release: make(chan struct{})} }

func (t *boundTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
	}
	if strings.HasPrefix(req.URL.Hostname(), "hang") {
		t.hanging.Add(1)
		defer t.hanging.Add(-1)
		<-t.release
		return nil, io.ErrUnexpectedEOF
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}, Request: req}, nil
}

// blockingMetrics blocks OnDelivered, from the call numbered from on,
// until release is closed; before that it calls first, if set.
type blockingMetrics struct {
	from    int32
	first   func()
	calls   atomic.Int32
	entered atomic.Int32
	release chan struct{}
}

func (m *blockingMetrics) OnDelivered(int, time.Duration) {
	if n := m.calls.Add(1); n < m.from {
		if m.first != nil {
			m.first()
		}
		return
	}
	m.entered.Add(1)
	<-m.release
}
func (*blockingMetrics) OnFailed(int, time.Duration, error) {}
func (*blockingMetrics) OnDropped()                         {}

// Close, with a context that never ends, waits for a Metrics callback that
// does not return only as long as its own bound: it returns an error that
// matches context.DeadlineExceeded, and counts the callback abandoned.
func TestSenderCloseWithoutDeadlineIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newBoundTransport()
		defer close(tr.release)
		m := &blockingMetrics{from: 1, release: make(chan struct{})}
		s := webhook.NewSender(webhook.SenderConfig{AllowInsecure: true, Workers: 1, HTTPClient: &http.Client{Transport: tr}, Metrics: m})
		s.Send("http://ok.test/hook", "", []byte(`{}`))
		synctest.Wait()
		if m.entered.Load() != 1 {
			t.Fatal("OnDelivered was not called")
		}
		closed := make(chan error, 1)
		go func() { closed <- s.Close(context.Background()) }()
		time.Sleep(time.Hour)
		synctest.Wait()
		select {
		case err := <-closed:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Close(context.Background()) = %v, want an error that matches context.DeadlineExceeded", err)
			}
			if st := s.Stats(); st.AbandonedCallbacks != 1 {
				t.Errorf("AbandonedCallbacks = %d, want 1", st.AbandonedCallbacks)
			}
		default:
			t.Errorf("Close(context.Background()) has not returned 1h (fake time) after it began, while OnDelivered blocks")
			close(m.release)
			t.Log(<-closed)
			return
		}
		close(m.release)
		synctest.Wait()
	})
}

// Close called from a Metrics callback returns at once, and the wait it
// leaves to run by itself is bounded too: a later callback that does not
// return is abandoned within the bound, and counted.
func TestSenderCloseFromACallbackIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newBoundTransport()
		defer close(tr.release)
		var s *webhook.Sender
		closed := make(chan error, 1)
		m := &blockingMetrics{from: 2, release: make(chan struct{}),
			first: func() { closed <- s.Close(context.Background()) }}
		s = webhook.NewSender(webhook.SenderConfig{AllowInsecure: true, Workers: 1, HTTPClient: &http.Client{Transport: tr}, Metrics: m})
		s.Send("http://ok.test/hook", "", []byte(`{}`))
		s.Send("http://ok.test/hook", "", []byte(`{}`))
		synctest.Wait()
		if err := <-closed; err != nil {
			t.Errorf("Close from OnDelivered = %v, want nil", err)
		}
		if m.entered.Load() != 1 {
			t.Fatalf("OnDelivered of the second notification: %d calls, want 1", m.entered.Load())
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if st := s.Stats(); st.AbandonedCallbacks != 1 {
			t.Errorf("1h (fake time) after a Close from a callback, while a later callback blocks: AbandonedCallbacks = %d, want 1 (the wait has no bound)", st.AbandonedCallbacks)
		}
		close(m.release)
		synctest.Wait()
	})
}

// A callback that Close stopped waiting for stays counted once it has
// returned: AbandonedCallbacksTotal never decreases.
func TestSenderAbandonedCallbacksHaveATotal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newBoundTransport()
		defer close(tr.release)
		m := &blockingMetrics{from: 1, release: make(chan struct{})}
		s := webhook.NewSender(webhook.SenderConfig{AllowInsecure: true, Workers: 1, HTTPClient: &http.Client{Transport: tr}, Metrics: m})
		s.Send("http://ok.test/hook", "", []byte(`{}`))
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := s.Close(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close = %v, want context.DeadlineExceeded", err)
		}
		during := s.Stats()
		close(m.release)
		synctest.Wait()
		after := s.Stats()
		if during.AbandonedCallbacks != 1 || after.AbandonedCallbacks != 0 {
			t.Errorf("AbandonedCallbacks = %d while it ran and %d after it returned, want 1 and 0", during.AbandonedCallbacks, after.AbandonedCallbacks)
		}
		if during.AbandonedCallbacksTotal != 1 || after.AbandonedCallbacksTotal != 1 {
			t.Errorf("AbandonedCallbacksTotal = %d while it ran and %d after it returned, want 1 and 1", during.AbandonedCallbacksTotal, after.AbandonedCallbacksTotal)
		}
	})
}

// A request of the application's HTTPClient that ignores its context is
// abandoned at its bound, and no other request to the same host is made
// while it runs: the attempts fail without one, and are counted. Once it
// returns, requests are made again.
func TestSenderAbandonedRequestsHaveABudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newBoundTransport()
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(tr.release) }) }
		defer release()
		s := webhook.NewSender(webhook.SenderConfig{AllowInsecure: true, Workers: 1, Attempts: 1, Timeout: time.Second,
			HTTPClient: &http.Client{Transport: tr}})
		const sent = 20
		for range sent {
			s.Send("http://hang.test/hook", "", []byte(`{}`))
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if in := tr.hanging.Load(); in != 1 {
			t.Errorf("%d abandoned requests of the HTTPClient run for one webhook host, want 1 (AbandonedRequests %d)", in, s.Stats().AbandonedRequests)
		}
		st := s.Stats()
		if st.AbandonedRequests != 1 || st.AbandonedRequestsRunning != 1 || st.RequestsNotMade != sent-1 || st.Failed != sent {
			t.Errorf("Stats = %+v, want AbandonedRequests 1, AbandonedRequestsRunning 1, RequestsNotMade %d, Failed %d", st, sent-1, sent)
		}
		release()
		synctest.Wait()
		if st := s.Stats(); st.AbandonedRequestsRunning != 0 {
			t.Errorf("AbandonedRequestsRunning = %d after the request returned, want 0", st.AbandonedRequestsRunning)
		}
		s.Send("http://ok.test/hook", "", []byte(`{}`))
		synctest.Wait()
		if st := s.Stats(); st.Delivered != 1 {
			t.Errorf("Delivered = %d after the abandoned request returned, want 1", st.Delivered)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Errorf("Close = %v", err)
		}
	})
}

// The abandoned requests of all hosts together are bounded by four times
// Workers: past that, no request is made to any host until one returns.
func TestSenderAbandonedRequestsHaveATotalBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newBoundTransport()
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(tr.release) }) }
		defer release()
		s := webhook.NewSender(webhook.SenderConfig{AllowInsecure: true, Workers: 1, Attempts: 1, Timeout: time.Second,
			HTTPClient: &http.Client{Transport: tr}})
		const hosts = 6
		for i := range hosts {
			s.Send("http://hang"+string(rune('a'+i))+".test/hook", "", []byte(`{}`))
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if in := tr.hanging.Load(); in != 4 {
			t.Errorf("%d abandoned requests of the HTTPClient run for one worker, want 4", in)
		}
		if st := s.Stats(); st.AbandonedRequestsRunning != 4 || st.RequestsNotMade != hosts-4 {
			t.Errorf("Stats = %+v, want AbandonedRequestsRunning 4, RequestsNotMade %d", st, hosts-4)
		}
		release()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = s.Close(ctx)
	})
}

const boundNotification = `{"objectType":"PROGRAM","operation":"CREATE","object":{"id":"p1","objectType":"PROGRAM",
	"createdDateTime":"2026-01-01T00:00:00Z","modificationDateTime":"2026-01-01T00:00:00Z","programName":"p"}}`

// serveNotification runs one notification request from remote through h on
// a goroutine of its own, with a context that never ends; the channel
// gets the status of its answer.
func serveNotification(h http.Handler, remote string) <-chan int {
	return serveNotificationContext(context.Background(), h, remote)
}

// serveNotificationContext is serveNotification with the request's context.
func serveNotificationContext(ctx context.Context, h http.Handler, remote string) <-chan int {
	answer := make(chan int, 1)
	go func() {
		req := httptest.NewRequestWithContext(ctx, "POST", "/", strings.NewReader(boundNotification))
		req.Header.Set("Authorization", "Bearer tok")
		req.Header.Set("Content-Type", "application/json")
		req.RemoteAddr = remote
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		answer <- rec.Code
	}()
	return answer
}

// An Authorize that does not return refuses the notification with 503
// within DecisionTimeout, whatever the request's context; Notify is not
// called, and the call is counted until it returns, and then as late.
func TestHandlerAuthorizeHasALibraryBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var releaseOnce sync.Once
		open := func() { releaseOnce.Do(func() { close(release) }) }
		defer open()
		var notified atomic.Int32
		var reports []webhook.NotificationReport
		var mu sync.Mutex
		h := &webhook.Handler{BearerToken: "tok",
			Authorize: func(context.Context, *webhook.NotificationRequest) error { <-release; return nil },
			Notify:    func(context.Context, openadr.Notification) error { notified.Add(1); return nil },
			OnNotification: func(r webhook.NotificationReport) {
				mu.Lock()
				defer mu.Unlock()
				reports = append(reports, r)
			}}
		answer := serveNotification(h, "192.0.2.1:1234")
		time.Sleep(time.Hour)
		synctest.Wait()
		select {
		case status := <-answer:
			if status != http.StatusServiceUnavailable {
				t.Errorf("answer = %d, want 503", status)
			}
		default:
			t.Fatalf("1h (fake time) after a notification whose Authorize blocks, it is not answered")
		}
		if notified.Load() != 0 {
			t.Errorf("Notify was called for a notification Authorize did not decide")
		}
		mu.Lock()
		if len(reports) != 1 || reports[0].Outcome != webhook.NotificationDecisionTimedOut || !errors.Is(reports[0].Err, webhook.ErrDecisionTimedOut) {
			t.Errorf("reports = %+v, want one NotificationDecisionTimedOut with ErrDecisionTimedOut", reports)
		}
		mu.Unlock()
		if st := h.DecisionStats(); st != (webhook.DecisionStats{Running: 1, Abandoned: 1, AbandonedTotal: 1}) {
			t.Errorf("DecisionStats while it runs = %+v", st)
		}
		open()
		synctest.Wait()
		if st := h.DecisionStats(); st != (webhook.DecisionStats{AbandonedTotal: 1, Late: 1}) {
			t.Errorf("DecisionStats after it returned = %+v", st)
		}
	})
}

// The calls of Authorize from one source keep their places until they
// return: past 32 of them, a notification from that source is refused
// without a call, while one from another source is still decided.
func TestHandlerAuthorizeHasAShareBySource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var releaseOnce sync.Once
		open := func() { releaseOnce.Do(func() { close(release) }) }
		defer open()
		h := &webhook.Handler{BearerToken: "tok", DecisionTimeout: time.Second,
			Authorize: func(_ context.Context, req *webhook.NotificationRequest) error {
				if strings.HasPrefix(req.RemoteAddr, "192.0.2.1:") {
					<-release
				}
				return nil
			},
			Notify: func(context.Context, openadr.Notification) error { return nil }}
		const share = 32
		for range share {
			<-serveNotification(h, "192.0.2.1:1234")
		}
		if st := h.DecisionStats(); st != (webhook.DecisionStats{Running: share, Abandoned: share, AbandonedTotal: share}) {
			t.Fatalf("DecisionStats after %d calls that do not return = %+v", share, st)
		}
		if status := <-serveNotification(h, "192.0.2.1:9999"); status != http.StatusServiceUnavailable {
			t.Errorf("notification past the share of its source = %d, want 503", status)
		}
		if st := h.DecisionStats(); st.NotCalled != 1 || st.Running != share {
			t.Errorf("DecisionStats = %+v, want NotCalled 1, Running %d", st, share)
		}
		if status := <-serveNotification(h, "198.51.100.1:1234"); status != http.StatusNoContent && status != http.StatusOK {
			t.Errorf("notification from another source = %d, want it decided and taken", status)
		}
		open()
		synctest.Wait()
		if st := h.DecisionStats(); st.Running != 0 || st.Late != share {
			t.Errorf("DecisionStats after the calls returned = %+v, want Running 0, Late %d", st, share)
		}
	})
}

// An Authorize that has not returned when the request's context ends
// refuses the notification with 503 then, with
// NotificationDecisionEnded; Notify is not called, and the call is counted
// until it returns. A DecisionTimeout above MaxDecisionTimeout is
// MaxDecisionTimeout.
func TestHandlerAuthorizeEndsWithItsRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var releaseOnce sync.Once
		open := func() { releaseOnce.Do(func() { close(release) }) }
		defer open()
		var notified atomic.Int32
		var reports []webhook.NotificationReport
		var mu sync.Mutex
		h := &webhook.Handler{BearerToken: "tok", DecisionTimeout: time.Hour,
			Authorize: func(context.Context, *webhook.NotificationRequest) error { <-release; return nil },
			Notify:    func(context.Context, openadr.Notification) error { notified.Add(1); return nil },
			OnNotification: func(r webhook.NotificationReport) {
				mu.Lock()
				defer mu.Unlock()
				reports = append(reports, r)
			}}
		ctx, cancel := context.WithTimeout(context.Background(), 2*webhook.MaxDecisionTimeout)
		defer cancel()
		answer := serveNotificationContext(ctx, h, "192.0.2.1:1234")
		time.Sleep(webhook.MaxDecisionTimeout + time.Second)
		synctest.Wait()
		select {
		case status := <-answer:
			if status != http.StatusServiceUnavailable {
				t.Errorf("answer = %d, want 503", status)
			}
			mu.Lock()
			if len(reports) != 1 || reports[0].Outcome != webhook.NotificationDecisionTimedOut {
				t.Errorf("reports = %+v, want one NotificationDecisionTimedOut", reports)
			}
			reports = nil
			mu.Unlock()
		default:
			t.Fatalf("MaxDecisionTimeout after a notification whose Authorize blocks, with a DecisionTimeout of an hour, it is not answered")
		}
		answer = serveNotificationContext(ctx, h, "192.0.2.2:1234")
		time.Sleep(webhook.MaxDecisionTimeout)
		synctest.Wait()
		select {
		case status := <-answer:
			if status != http.StatusServiceUnavailable {
				t.Errorf("answer = %d, want 503", status)
			}
		default:
			t.Fatalf("after its context ended, a notification whose Authorize blocks is not answered")
		}
		if notified.Load() != 0 {
			t.Errorf("Notify was called for a notification Authorize did not decide")
		}
		mu.Lock()
		if len(reports) != 1 || reports[0].Outcome != webhook.NotificationDecisionEnded || !errors.Is(reports[0].Err, webhook.ErrDecisionEnded) {
			t.Errorf("reports = %+v, want one NotificationDecisionEnded with ErrDecisionEnded", reports)
		}
		mu.Unlock()
		if st := h.DecisionStats(); st != (webhook.DecisionStats{Running: 2, Abandoned: 2, AbandonedTotal: 2}) {
			t.Errorf("DecisionStats while they run = %+v", st)
		}
		open()
		synctest.Wait()
	})
}
