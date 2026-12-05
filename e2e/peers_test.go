// SPDX-License-Identifier: MIT

package e2e_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/client"
	"github.com/otfabric/go-openadr/notification/webhook"
)

// gatedLog is a log handler whose entries at Warn and above wait for
// release, as a log destination that stalls.
type gatedLog struct{ entered, release chan struct{} }

func (h *gatedLog) Enabled(context.Context, slog.Level) bool { return true }
func (h *gatedLog) Handle(_ context.Context, r slog.Record) error {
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
func (h *gatedLog) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *gatedLog) WithGroup(string) slog.Handler      { return h }

// refusingWebhooks subscribes VEN 1 four times with webhooks that pass the
// verification and refuse every notification, and VEN 2 once with one
// that takes them.
func refusingWebhooks(t *testing.T, vtn *stack) *hook {
	t.Helper()
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(r.URL.Query().Get("echo")))
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(peer.Close)
	for i := range 4 {
		h := &hook{URL: peer.URL + "/" + string(rune('a'+i))}
		subscribe(t, vtn.VEN1.CreateSubscription, h, "tok", openadr.Subscription{ObjectOperations: all(openadr.ObjectProgram)})
	}
	other := newHook(t, "ven-2-token")
	subscribe(t, vtn.VEN2.CreateSubscription, other, "ven-2-token", openadr.Subscription{ObjectOperations: all(openadr.ObjectProgram)})
	return other
}

// otherVENIsNotified creates programs while the log blocks on what one
// VEN's webhooks cause: the other VEN is notified of each.
func otherVENIsNotified(t *testing.T, vtn *stack, gate *gatedLog, other *hook) {
	t.Helper()
	mustProgram(t, vtn.BL, openadr.Program{Name: "one"})
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("nothing was logged of the refused notifications")
	}
	for _, name := range []string{"one", "two", "three"} {
		if name != "one" {
			mustProgram(t, vtn.BL, openadr.Program{Name: name})
		}
		select {
		case n := <-other.received:
			if got := n.Object.(openadr.Program).Name; got != name {
				t.Errorf("VEN 2 was notified of %q, want %q", got, name)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("VEN 2 was not notified of %q while the log blocks", name)
		}
	}
}

// A log destination of the webhook sender that stalls on what one VEN's
// webhooks cause holds up no other VEN's notifications.
func TestBlockedSenderLogHoldsNoOtherVEN(t *testing.T) {
	gate := &gatedLog{entered: make(chan struct{}, 1), release: make(chan struct{})}
	defer close(gate.release)
	vtn := start(t, options{sender: &webhook.SenderConfig{Backoff: 20 * time.Millisecond, Logger: slog.New(gate)}})
	otherVENIsNotified(t, vtn, gate, refusingWebhooks(t, vtn))
}

// With an outbox, the VTN's own log that stalls on what one VEN's
// webhooks cause holds up no other VEN's notifications.
func TestBlockedVTNLogHoldsNoOtherVENWithOutbox(t *testing.T) {
	gate := &gatedLog{entered: make(chan struct{}, 1), release: make(chan struct{})}
	defer close(gate.release)
	vtn := start(t, options{outbox: true, logger: slog.New(gate)})
	otherVENIsNotified(t, vtn, gate, refusingWebhooks(t, vtn))
}

// gatedPublished is MQTT publisher Metrics whose first OnPublished after
// arming waits for release.
type gatedPublished struct {
	armed   chan struct{}
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (m *gatedPublished) OnPublished() {
	select {
	case <-m.armed:
		m.once.Do(func() { close(m.entered); <-m.release })
	default:
	}
}
func (*gatedPublished) OnConnected()         {}
func (*gatedPublished) OnDisconnected(error) {}
func (*gatedPublished) OnDropped()           {}
func (*gatedPublished) OnReceived()          {}

// Publisher Metrics that stall on what one VEN's write publishes hold up
// no other VEN's MQTT notifications.
func TestBlockedPublisherMetricsHoldNoOtherVEN(t *testing.T) {
	m := &gatedPublished{armed: make(chan struct{}), entered: make(chan struct{}), release: make(chan struct{})}
	defer close(m.release)
	ctx := context.Background()
	vtn := start(t, options{mqtt: true, publisherMetrics: m})
	site1, err := vtn.BL.CreateVEN(ctx, openadr.VEN{Name: "site-1", ClientID: "ven-1"})
	if err != nil {
		t.Fatal(err)
	}
	site2, err := vtn.BL.CreateVEN(ctx, openadr.VEN{Name: "site-2", ClientID: "ven-2"})
	if err != nil {
		t.Fatal(err)
	}
	events2, err := vtn.VEN2.MQTTTopics(ctx, client.EventsForVEN(site2.ID))
	if err != nil {
		t.Fatal(err)
	}
	ven2 := subscribeMQTT(t, vtn, "ven-2", events2.All)
	program := mustProgram(t, vtn.BL, openadr.Program{Name: "tariff"})

	close(m.armed)
	site1.Name = "site-1-renamed"
	if _, err := vtn.VEN1.UpdateVEN(ctx, site1); err != nil {
		t.Fatalf("VEN 1 updates its VEN: %v", err)
	}
	select {
	case <-m.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("OnPublished was not called for VEN 1's write")
	}
	ev := mustEvent(t, vtn.BL, openadr.Event{ProgramID: program.ID, Name: "for-ven-2"})
	select {
	case n := <-ven2.received:
		<-ven2.topics
		if id := n.Object.(openadr.Event).ID; id != ev.ID {
			t.Errorf("VEN 2 was notified of event %s, want %s", id, ev.ID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("VEN 2 got no MQTT notification while OnPublished blocks")
	}
}
