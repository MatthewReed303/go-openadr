// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-openadr/internal/guard/guardtest"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// prepLogs is a slog.Handler whose Handle blocks, for the error records,
// until released, once armed.
type prepLogs struct {
	armed   atomic.Bool
	entered atomic.Int32
	release chan struct{}
	once    sync.Once
}

func newPrepLogs() *prepLogs { return &prepLogs{release: make(chan struct{})} }

func (h *prepLogs) Enabled(context.Context, slog.Level) bool { return true }
func (h *prepLogs) Handle(_ context.Context, r slog.Record) error {
	if h.armed.Load() && r.Level >= slog.LevelError {
		h.entered.Add(1)
		<-h.release
	}
	return nil
}
func (h *prepLogs) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *prepLogs) WithGroup(string) slog.Handler      { return h }
func (h *prepLogs) open()                              { h.once.Do(func() { close(h.release) }) }

// bodyHooks is a WebhookSender that records the bodies it is handed, in
// order.
type bodyHooks struct {
	mu     sync.Mutex
	bodies []string
}

func (*bodyHooks) Verify(context.Context, string) error { return nil }
func (h *bodyHooks) Send(_, _ string, body []byte)      { h.record(body) }
func (h *bodyHooks) SendConfirmed(_, _ string, body []byte, done func(error)) {
	h.record(body)
	if done != nil {
		done(nil)
	}
}
func (h *bodyHooks) record(body []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.bodies = append(h.bodies, string(body))
}
func (h *bodyHooks) names() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, b := range h.bodies {
		for _, n := range []string{"q", "r", "s"} {
			if strings.Contains(b, `"programName":"`+n+`"`) {
				out = append(out, n)
			}
		}
	}
	return out
}

// prepSubscriptions is a collection of subscriptions whose List, once
// armed, does what fail says, once.
type prepSubscriptions struct {
	storage.Collection[storage.SubscriptionRecord, storage.SubscriptionFilter]
	armed atomic.Bool
	fail  func(ctx context.Context) error
}

func (c *prepSubscriptions) List(ctx context.Context, f storage.SubscriptionFilter) ([]storage.SubscriptionRecord, error) {
	if c.armed.CompareAndSwap(true, false) {
		if err := c.fail(ctx); err != nil {
			return nil, err
		}
	}
	return c.Collection.List(ctx, f)
}

type prepStore struct {
	storage.Store
	subs *prepSubscriptions
}

func (s prepStore) Subscriptions() storage.Collection[storage.SubscriptionRecord, storage.SubscriptionFilter] {
	return s.subs
}

// notifyTimeout is server.Config.NotificationTimeout of the tests below.
const notifyTimeout = 10 * time.Second

// prepCase makes the preparation of the notifications of the first update
// fail, in one way.
type prepCase struct {
	name string
	// list is what the List of subscriptions does once, for the first
	// update; nil: it answers.
	list func(ctx context.Context) error
	// panics makes the Authorizer panic on the decision about the first
	// update's notification.
	panics bool
	// fails is when the preparation of the first update has failed.
	fails time.Duration
}

var prepCases = []prepCase{{
	name: "StoreReadFails",
	list: func(context.Context) error { return errors.New("store unavailable") },
}, {
	name: "StoreReadExceedsNotificationTimeout",
	list: func(context.Context) error {
		time.Sleep(notifyTimeout + time.Second)
		return nil
	},
	fails: notifyTimeout + time.Second,
}, {
	name:   "AuthorizerPanics",
	panics: true,
}}

// A write whose preparation of notifications fails, while the VTN's Logger
// blocks on what it logs about that, holds up no later write of the same
// object: the notifications of later writes reach another subscriber at
// once (within a second, and so within NotificationTimeout), and the
// notifications of the object keep the order of its writes.
func TestFailedPreparationHoldsNoLaterWriteOfItsObject(t *testing.T) {
	for _, tc := range prepCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := newPrepLogs()
				defer logs.open()
				hooks := &bodyHooks{}
				mem := storage.NewMemory()
				subs := &prepSubscriptions{Collection: mem.Subscriptions(), fail: tc.list}
				var panicked atomic.Bool
				cfg := server.Config{Store: prepStore{Store: mem, subs: subs}, Webhooks: hooks, Logger: slog.New(logs), NotificationTimeout: notifyTimeout}
				if tc.panics {
					cfg.Authorizer = func(_ context.Context, req *server.AuthorizationRequest) error {
						if req.Notification != nil && strings.Contains(fmt.Sprintf("%+v", req.Object), "Name:q ") && panicked.CompareAndSwap(false, true) {
							panic("decision failed")
						}
						return nil
					}
				}
				vtn := lbVTN(t, cfg)
				lbCreated(t, vtn, "/subscriptions", "bl2", `{"clientName":"bl2","objectOperations":[{"objects":["PROGRAM"],"operations":["UPDATE"],"callbackUrl":"http://ok.test/hook"}]}`)
				id := lbCreated(t, vtn, "/programs", "bl", `{"programName":"p"}`)
				synctest.Wait()
				logs.armed.Store(true)
				subs.armed.Store(tc.list != nil)
				first := lbStart(vtn, "PUT", "/programs/"+id, "bl", `{"programName":"q"}`, "")
				time.Sleep(tc.fails)
				synctest.Wait()
				if logs.entered.Load() == 0 {
					t.Fatal("the VTN did not log the failed preparation")
				}
				for _, name := range []string{"r", "s"} {
					if r := lbCall(vtn, "PUT", "/programs/"+id, "bl", `{"programName":"`+name+`"}`, ""); r.status != http.StatusOK {
						t.Fatalf("PUT %s = %d %s", name, r.status, r.body)
					}
				}
				time.Sleep(time.Second)
				synctest.Wait()
				if got := hooks.names(); strings.Join(got, ",") != "r,s" {
					t.Errorf("while the Logger blocks on the failed preparation of an earlier write, the later writes' notifications handed over within a second: %q, want r then s", got)
				}
				logs.open()
				<-first
				synctest.Wait()
				if got := hooks.names(); strings.Join(got, ",") != "r,s" {
					t.Errorf("notifications after the Logger returned: %q, want r then s", got)
				}
				_ = vtn.Close()
			})
		})
	}
}

// A decision about a notification that was given up on at
// NotificationTimeout and fails later, after the write's notifications
// were handed over, is logged when it fails.
func TestLateFailureOfAPreparationIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := guardtest.NewHandler()
		release := make(chan struct{})
		var once sync.Once
		open := func() { once.Do(func() { close(release) }) }
		defer open()
		cfg := server.Config{Store: storage.NewMemory(), Webhooks: &bodyHooks{}, Logger: logs.Logger(), NotificationTimeout: notifyTimeout,
			Authorizer: func(_ context.Context, req *server.AuthorizationRequest) error {
				if req.Notification != nil && strings.Contains(fmt.Sprintf("%+v", req.Object), "Name:q ") {
					<-release
					panic("late decision failed")
				}
				return nil
			}}
		vtn := lbVTN(t, cfg)
		lbCreated(t, vtn, "/subscriptions", "bl2", `{"clientName":"bl2","objectOperations":[{"objects":["PROGRAM"],"operations":["UPDATE"],"callbackUrl":"http://ok.test/hook"}]}`)
		id := lbCreated(t, vtn, "/programs", "bl", `{"programName":"p"}`)
		if r := lbCall(vtn, "PUT", "/programs/"+id, "bl", `{"programName":"q"}`, ""); r.status != http.StatusOK {
			t.Fatalf("PUT = %d %s", r.status, r.body)
		}
		time.Sleep(notifyTimeout + time.Second)
		synctest.Wait()
		reported := func() int {
			n := 0
			for _, e := range logs.Entries() {
				if e.Attrs["callback"] == "Config.Authorizer" {
					n++
				}
			}
			return n
		}
		if n := reported(); n != 0 {
			t.Fatalf("%d failures of the Authorizer logged before it failed", n)
		}
		open()
		synctest.Wait()
		if n := reported(); n != 1 {
			t.Errorf("the late failure of the Authorizer was logged %d times, want 1: %+v", n, logs.Entries())
		}
		_ = vtn.Close()
	})
}
