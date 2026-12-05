// SPDX-License-Identifier: MIT

package server_test

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// stop ends the call that runs it: by a panic, or runtime.Goexit.
func stop(mode string) {
	if mode == "panic" {
		panic("stopped by test")
	}
	runtime.Goexit()
}

var stopModes = []string{"panic", "goexit"}

// goexitHooks is a WebhookSender whose Verify or Send can be made to stop.
type goexitHooks struct {
	verify, send   string
	verified, sent atomic.Int64
	// late makes Verify cancel the request and then allow.
	late func()
}

func (h *goexitHooks) Verify(context.Context, string) error {
	h.verified.Add(1)
	if h.late != nil {
		h.late()
		return nil
	}
	if h.verify != "" {
		stop(h.verify)
	}
	return nil
}

func (h *goexitHooks) Send(string, string, []byte) {
	if h.sent.Add(1) == 1 && h.send != "" {
		stop(h.send)
	}
}

func subscriptionWith(urls int) string {
	var oos []string
	for i := range urls {
		oos = append(oos, fmt.Sprintf(`{"objects":["PROGRAM"],"operations":["CREATE"],"callbackUrl":"https://example.com/%d"}`, i))
	}
	return `{"clientName":"c","objectOperations":[` + strings.Join(oos, ",") + `]}`
}

// A Verify that does not return normally has not verified the URL: the
// subscription is refused, also when more URLs wait than are verified at
// a time.
func TestVerifyThatDoesNotReturn(t *testing.T) {
	for _, mode := range stopModes {
		for _, urls := range []int{1, 6} {
			mem := storage.NewMemory()
			hooks := &goexitHooks{verify: mode}
			vtn := newServer(t, server.Config{Store: mem, Webhooks: hooks})
			done := make(chan response, 1)
			go func() { done <- call(vtn, "POST", "/subscriptions", "bl", subscriptionWith(urls)) }()
			select {
			case r := <-done:
				if r.status != 400 || !strings.Contains(r.body, "could not be verified") {
					t.Errorf("%s, %d URLs: %d %s", mode, urls, r.status, r.body)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s, %d URLs: no answer", mode, urls)
			}
			if subs, _ := mem.Subscriptions().List(context.Background(), storage.SubscriptionFilter{}); len(subs) != 0 {
				t.Errorf("%s, %d URLs: stored", mode, urls)
			}
		}
	}
}

// A verification that succeeds after the client went away makes no
// subscription.
func TestVerifyAfterTheRequestEnded(t *testing.T) {
	mem := storage.NewMemory()
	ctx, cancel := context.WithCancel(context.Background())
	vtn := newServer(t, server.Config{Store: mem, Webhooks: &goexitHooks{late: cancel}})
	req := httptest.NewRequestWithContext(ctx, "POST", "/subscriptions", strings.NewReader(subscriptionWith(1)))
	req.Header.Set("Authorization", "Bearer bl")
	rec := httptest.NewRecorder()
	vtn.ServeHTTP(rec, req)
	if rec.Code != 503 {
		t.Errorf("%d %s", rec.Code, rec.Body)
	}
	if subs, _ := mem.Subscriptions().List(context.Background(), storage.SubscriptionFilter{}); len(subs) != 0 {
		t.Error("stored")
	}
}

// goexitMetrics is Metrics, NotificationMetrics and SocketMetrics of which
// the callback named at stops.
type goexitMetrics struct{ at, mode string }

func (m goexitMetrics) hit(name string) {
	if name == m.at {
		stop(m.mode)
	}
}
func (m goexitMetrics) OnRequest(string)                      { m.hit("OnRequest") }
func (m goexitMetrics) OnResponse(string, int, time.Duration) { m.hit("OnResponse") }
func (m goexitMetrics) OnNotification(string, openadr.ObjectType, openadr.Operation) {
	m.hit("OnNotification")
}
func (m goexitMetrics) OnSocketOpened()       { m.hit("OnSocketOpened") }
func (m goexitMetrics) OnSocketClosed(string) { m.hit("OnSocketClosed") }

// A callback of the metrics, the sender or the publisher that does not
// return normally changes nothing a client sees: the request is answered,
// and every other subscriber is notified.
func TestCallbacksThatDoNotReturnOnTheRequestPath(t *testing.T) {
	for _, mode := range stopModes {
		for _, c := range []struct {
			name string
			cfg  func(*goexitHooks, *sweepPublisher) server.Config
		}{
			{"OnRequest", func(*goexitHooks, *sweepPublisher) server.Config {
				return server.Config{Metrics: goexitMetrics{"OnRequest", mode}}
			}},
			{"OnResponse", func(*goexitHooks, *sweepPublisher) server.Config {
				return server.Config{Metrics: goexitMetrics{"OnResponse", mode}}
			}},
			{"OnNotification", func(*goexitHooks, *sweepPublisher) server.Config {
				return server.Config{Metrics: goexitMetrics{"OnNotification", mode}}
			}},
			{"Send", func(h *goexitHooks, _ *sweepPublisher) server.Config { h.send = mode; return server.Config{} }},
			{"Publish", func(_ *goexitHooks, p *sweepPublisher) server.Config {
				return server.Config{MQTT: &server.MQTTConfig{Publisher: stoppingPublisher{p, mode}, URIs: []string{"mqtts://b.example"}}}
			}},
		} {
			hooks, pub := &goexitHooks{}, &sweepPublisher{}
			cfg := c.cfg(hooks, pub)
			cfg.Store, cfg.Webhooks = storage.NewMemory(), hooks
			cfg.Validator, cfg.TokenURL = tokens, "https://idp.example/token"
			vtn, err := server.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(vtn)
			for range 2 {
				if r := call(vtn, "POST", "/subscriptions", "bl", subscriptionWith(1)); r.status != 201 {
					t.Fatalf("%d %s", r.status, r.body)
				}
			}
			status, err := post(srv.URL+"/programs", "bl", `{"programName":"p"}`)
			srv.Close()
			if status != 201 || err != nil {
				t.Errorf("%s %s: %d %v", c.name, mode, status, err)
			}
			settled(t, vtn)
			if n := hooks.sent.Load(); n != 2 {
				t.Errorf("%s %s: %d of 2 subscribers notified", c.name, mode, n)
			}
		}
	}
}

type stoppingPublisher struct {
	*sweepPublisher
	mode string
}

func (p stoppingPublisher) Publish(topic string, body []byte) {
	p.sweepPublisher.Publish(topic, body)
	if p.count() == 1 {
		stop(p.mode)
	}
}

// upgrade opens /notifiers/ws by hand and returns the status line of the
// answer, or the read error.
func upgrade(t *testing.T, base string) string {
	t.Helper()
	addr := strings.TrimPrefix(base, "http://")
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_, _ = c.Write([]byte("GET /notifiers/ws HTTP/1.1\r\nHost: " + addr + "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nAuthorization: Bearer ven\r\n\r\n"))
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	line, err := bufio.NewReader(c).ReadString('\n')
	if err != nil {
		return err.Error()
	}
	return strings.TrimSpace(line)
}

// A SocketMetrics callback that does not return normally does not keep a
// client from its WebSocket.
func TestSocketMetricsThatDoNotReturn(t *testing.T) {
	for _, mode := range stopModes {
		for _, at := range []string{"OnSocketOpened", "OnSocketClosed"} {
			vtn, err := server.New(server.Config{Store: storage.NewMemory(), Validator: tokens, TokenURL: "https://idp.example/token",
				Metrics: goexitMetrics{at, mode}, WebSocket: &server.WebSocketConfig{MaxPerClient: 1}})
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(vtn)
			for i := range 2 {
				// The second finds the first's place free: it was given back.
				if line := upgrade(t, srv.URL); line != "HTTP/1.1 101 Switching Protocols" {
					t.Errorf("%s %s, #%d: %q", at, mode, i, line)
				}
				time.Sleep(20 * time.Millisecond)
			}
			_ = vtn.Close()
			srv.Close()
		}
	}
}

// The allocations of a request with nothing optional configured are those
// of v0.9.1 (unsetBudget): an Authorizer, OnRequestDone and the rest cost
// nothing unless they are set.
func TestServeHTTPAllocationBudgetUnset(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("allocation counts")
	}
	mem := storage.NewMemory()
	vtn := newServer(t, server.Config{Store: mem})
	r := call(vtn, "POST", "/programs", "bl", `{"programName":"p"}`)
	path := "/programs/" + r.json["id"].(string)
	req := httptest.NewRequest("GET", path, nil)
	req.Header.Set("Authorization", "Bearer bl")
	list := httptest.NewRequest("GET", "/programs", nil)
	list.Header.Set("Authorization", "Bearer bl")
	measure := func(req *http.Request) float64 {
		return testing.AllocsPerRun(200, func() {
			rec := httptest.NewRecorder()
			vtn.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatal(rec.Code)
			}
		})
	}
	wantGet, wantList := unsetBudget()
	if got := measure(req); got > wantGet {
		t.Errorf("GET /programs/{id}: %.0f allocations, budget %.0f (%s)", got, wantGet, runtime.Version())
	}
	if got := measure(list); got > wantList {
		t.Errorf("GET /programs: %.0f allocations, budget %.0f (%s)", got, wantList, runtime.Version())
	}
}
