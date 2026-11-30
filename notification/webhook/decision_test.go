// SPDX-License-Identifier: MIT

package webhook

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	openadr "github.com/otfabric/go-openadr"
)

func stopBy(mode string) {
	if mode == "panic" {
		panic("stopped by test")
	}
	runtime.Goexit()
}

const programNotification = `{"objectType":"PROGRAM","operation":"CREATE","object":{"id":"p1","objectType":"PROGRAM",
	"createdDateTime":"2026-01-01T00:00:00Z","modificationDateTime":"2026-01-01T00:00:00Z","programName":"p"}}`

// handlerRig serves a Handler and records its reports.
type handlerRig struct {
	h       *Handler
	srv     *httptest.Server
	mu      sync.Mutex
	reports []NotificationReport
	notify  atomic.Int64
}

func newHandlerRig(t *testing.T, authorize func(context.Context, *NotificationRequest) error) *handlerRig {
	rg := &handlerRig{}
	rg.h = &Handler{BearerToken: "tok", Authorize: authorize,
		Notify: func(context.Context, openadr.Notification) error { rg.notify.Add(1); return nil },
		OnNotification: func(r NotificationReport) {
			rg.mu.Lock()
			defer rg.mu.Unlock()
			rg.reports = append(rg.reports, r)
		}}
	rg.srv = httptest.NewServer(rg.h)
	t.Cleanup(rg.srv.Close)
	return rg
}

func (rg *handlerRig) post(token, body string) (int, error) {
	req, _ := http.NewRequest("POST", rg.srv.URL, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func (rg *handlerRig) last() NotificationReport {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	if len(rg.reports) == 0 {
		return NotificationReport{}
	}
	return rg.reports[len(rg.reports)-1]
}

// Authorize is asked after the bearer token and the decoding, and its
// refusal keeps the notification from Notify.
func TestHandlerAuthorize(t *testing.T) {
	var got *NotificationRequest
	type result struct{ err error }
	var verdict atomic.Value
	verdict.Store(result{})
	rg := newHandlerRig(t, func(_ context.Context, req *NotificationRequest) error {
		got = req
		req.Notification.ObjectType = "CHANGED"
		return verdict.Load().(result).err
	})
	if status, err := rg.post("tok", programNotification); status != 200 || err != nil || rg.notify.Load() != 1 {
		t.Fatalf("allowed: %d %v", status, err)
	}
	if got == nil || !got.BearerChecked || got.RemoteAddr == "" || got.TLS != nil || got.Notification.Operation != openadr.OperationCreate {
		t.Errorf("request %+v", got)
	}
	if r := rg.last(); r.Outcome != NotificationDelivered || r.Status != 200 || r.ObjectType != openadr.ObjectProgram || r.Operation != openadr.OperationCreate {
		t.Errorf("report %+v", r)
	}
	got = nil
	for _, c := range []struct {
		token, body string
		verdict     error
		status      int
		outcome     NotificationOutcome
		asked       bool
	}{
		{"wrong", programNotification, nil, 401, NotificationUnauthorized, false},
		{"tok", `{"objectType":"PROGRAM"}`, nil, 400, NotificationInvalid, false},
		{"tok", programNotification, errors.New("not from there"), 403, NotificationRefused, true},
		{"tok", programNotification, openadr.ErrUnavailable, 503, NotificationRefused, true},
	} {
		verdict.Store(result{c.verdict})
		got = nil
		status, err := rg.post(c.token, c.body)
		if status != c.status || err != nil || (got != nil) != c.asked {
			t.Errorf("%+v: %d %v asked %v", c, status, err, got != nil)
		}
		if r := rg.last(); r.Outcome != c.outcome || r.Status != c.status {
			t.Errorf("%+v: report %+v", c, r)
		}
	}
	if n := rg.notify.Load(); n != 1 {
		t.Errorf("Notify was called %d times", n)
	}
}

// An Authorize that does not return normally refuses; one that allows
// after the request ended has refused.
func TestHandlerAuthorizeFailures(t *testing.T) {
	for _, mode := range []string{"panic", "goexit"} {
		rg := newHandlerRig(t, func(context.Context, *NotificationRequest) error { stopBy(mode); return nil })
		status, err := rg.post("tok", programNotification)
		switch {
		case mode == "panic" && (status != 500 || err != nil || rg.last().Outcome != NotificationRefused):
			t.Errorf("panic: %d %v %+v", status, err, rg.last())
		case mode == "goexit" && (err == nil || rg.last().Outcome != NotificationNotAnswered):
			t.Errorf("goexit: %d %v %+v", status, err, rg.last())
		}
		if rg.notify.Load() != 0 {
			t.Errorf("%s: notified", mode)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	rg := newHandlerRig(t, func(context.Context, *NotificationRequest) error { cancel(); return nil })
	req := httptest.NewRequestWithContext(ctx, "POST", "/", strings.NewReader(programNotification))
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	rg.h.ServeHTTP(rec, req)
	if rec.Code != 503 || rg.notify.Load() != 0 || rg.last().Outcome != NotificationDecisionEnded || !errors.Is(rg.last().Err, ErrDecisionEnded) {
		t.Errorf("late: %d %+v", rec.Code, rg.last())
	}
}

// Every request is reported, with what became of it; an OnNotification
// that does not return normally changes nothing.
func TestHandlerReports(t *testing.T) {
	var reports []NotificationReport
	failNotify := false
	h := &Handler{
		Notify: func(context.Context, openadr.Notification) error {
			if failNotify {
				return errors.New("down")
			}
			return nil
		},
		MaxBodyBytes:   64,
		OnNotification: func(r NotificationReport) { reports = append(reports, r); stopBy("goexit") },
	}
	do := func(method, target, body string) int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
		return rec.Code
	}
	for _, c := range []struct {
		method, target, body string
		status               int
		outcome              NotificationOutcome
	}{
		{"GET", "/?echo=x", "", 200, NotificationVerified},
		{"GET", "/", "", 400, NotificationOther},
		{"PUT", "/", "", 405, NotificationOther},
		{"POST", "/", strings.Repeat("x", 100), 413, NotificationInvalid},
		{"POST", "/", `not json`, 400, NotificationInvalid},
	} {
		if status := do(c.method, c.target, c.body); status != c.status || reports[len(reports)-1].Outcome != c.outcome || reports[len(reports)-1].Status != c.status {
			t.Errorf("%+v: %d %+v", c, status, reports[len(reports)-1])
		}
	}
	h.MaxBodyBytes = 0
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/", iotest.ErrReader(errors.New("cut"))))
	if rec.Code != 400 || reports[len(reports)-1].Outcome != NotificationInvalid {
		t.Errorf("unreadable: %d %+v", rec.Code, reports[len(reports)-1])
	}
	failNotify = true
	if status := do("POST", "/", programNotification); status != 500 || reports[len(reports)-1].Outcome != NotificationFailed {
		t.Errorf("failed: %d %+v", status, reports[len(reports)-1])
	}
	h.Version = "9.9.9"
	if status := do("POST", "/", programNotification); status != 500 || reports[len(reports)-1].Outcome != NotificationFailed {
		t.Errorf("version: %d %+v", status, reports[len(reports)-1])
	}
	h.Version, h.Notify = "", nil
	if status := do("POST", "/", programNotification); status != 500 || reports[len(reports)-1].Outcome != NotificationFailed {
		t.Errorf("no Notify: %d %+v", status, reports[len(reports)-1])
	}
	for o := NotificationDelivered; o <= NotificationNotAnswered+1; o++ {
		if o.String() == "" {
			t.Error(o)
		}
	}
}

// counting is sender Metrics of which OnDelivered or OnFailed stops.
type counting struct {
	at, mode  string
	delivered atomic.Int64
}

func (m *counting) OnDelivered(int, time.Duration) {
	if m.delivered.Add(1) == 1 && m.at == "OnDelivered" {
		stopBy(m.mode)
	}
}

func (m *counting) OnFailed(int, time.Duration, error) {
	if m.at == "OnFailed" {
		stopBy(m.mode)
	}
}

func (m *counting) OnDropped() {}

// A callback that ends a worker's goroutine ends that worker only: the
// notifications after it are delivered, done is called for each, and Close
// returns.
func TestSenderWorkerThatGoexits(t *testing.T) {
	for _, at := range []string{"OnDelivered", "OnFailed"} {
		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			if strings.HasSuffix(r.URL.Path, "/gone") {
				w.WriteHeader(http.StatusGone)
			}
		}))
		m := &counting{at: at, mode: "goexit"}
		s := NewSender(SenderConfig{AllowInsecure: true, Workers: 1, Metrics: m})
		var done atomic.Int64
		path := "/ok"
		if at == "OnFailed" {
			path = "/gone"
		}
		for range 4 {
			s.SendConfirmed(srv.URL+path, "", []byte("{}"), func(error) { done.Add(1) })
		}
		closeSender(t, s)
		srv.Close()
		if hits.Load() != 4 || done.Load() != 4 {
			t.Errorf("%s: %d sent, %d done", at, hits.Load(), done.Load())
		}
	}
}

// roundTripper stops.
type roundTripper struct{ mode string }

func (rt roundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	stopBy(rt.mode)
	return nil, nil
}

// An HTTP client of the application that does not return normally fails
// the attempt, and stops neither the worker nor the process.
func TestSenderTransportThatDoesNotReturn(t *testing.T) {
	for _, mode := range []string{"panic", "goexit"} {
		s := NewSender(SenderConfig{AllowInsecure: true, Workers: 1, Attempts: 1, HTTPClient: &http.Client{Transport: roundTripper{mode}}})
		errs := make(chan error, 2)
		for range 2 {
			s.SendConfirmed("http://example.com/", "", []byte("{}"), func(err error) { errs <- err })
		}
		for range 2 {
			if err := <-errs; err == nil || !strings.Contains(err.Error(), "did not return normally") {
				t.Errorf("%s: %v", mode, err)
			}
		}
		closeSender(t, s)
	}
}
