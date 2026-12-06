// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/guard/guardtest"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// typedDeletes is a collection of programs whose Delete returns the program
// with targets of OpenADR 3.0.1, which a 3.1.0 notification cannot carry.
type typedDeletes struct {
	storage.Collection[openadr.Program, storage.ProgramFilter]
}

func (c typedDeletes) Delete(ctx context.Context, id string) (openadr.Program, error) {
	p, err := c.Collection.Delete(ctx, id)
	p.TypedTargets = []openadr.ValuesMap{{Type: "GROUP", Values: []openadr.Value{openadr.String("g")}}}
	return p, err
}

type typedDeletesStore struct {
	storage.Store
	programs typedDeletes
}

func (s typedDeletesStore) Programs() storage.Collection[openadr.Program, storage.ProgramFilter] {
	return s.programs
}

// deleteHooks is a WebhookSender that records the bodies it is handed.
type deleteHooks struct {
	mu     sync.Mutex
	bodies []string
}

func (*deleteHooks) Verify(context.Context, string) error { return nil }
func (h *deleteHooks) Send(_, _ string, body []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.bodies = append(h.bodies, string(body))
}
func (h *deleteHooks) SendConfirmed(_, _ string, body []byte, done func(error)) {
	h.Send("", "", body)
	if done != nil {
		done(nil)
	}
}
func (h *deleteHooks) deletes() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, b := range h.bodies {
		if strings.Contains(b, `"DELETE"`) {
			n++
		}
	}
	return n
}

// A notification that cannot be encoded is not handed over, to a webhook
// or to the MQTT publisher, and is logged, for each of them.
func TestNotificationThatCannotBeEncoded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := storage.NewMemory()
		hooks := &deleteHooks{}
		pub := &publisher{}
		logs := guardtest.NewHandler()
		vtn := lbVTN(t, server.Config{Store: typedDeletesStore{Store: mem, programs: typedDeletes{mem.Programs()}},
			Webhooks: hooks, Logger: logs.Logger(),
			MQTT: &server.MQTTConfig{Publisher: pub, URIs: []string{"mqtt://broker.example"}}})
		lbCreated(t, vtn, "/subscriptions", "bl", `{"clientName":"bl","objectOperations":[{"objects":["PROGRAM"],"operations":["DELETE"],"callbackUrl":"http://hooks.example/p"}]}`)
		id := lbCreated(t, vtn, "/programs", "bl", `{"programName":"p"}`)
		lbCall(vtn, "DELETE", "/programs/"+id, "bl", "", "")
		synctest.Wait()
		if n := hooks.deletes(); n != 0 {
			t.Errorf("%d notifications of the delete handed to the webhook sender, want none", n)
		}
		for _, topic := range pub.published() {
			if strings.HasSuffix(topic, "/delete") {
				t.Errorf("published to %q", topic)
			}
		}
		if n := warnings(logs, "notification failed"); n < 2 {
			t.Errorf("the failure was logged %d times, want once for the webhook and once for each topic of MQTT: %+v", n, logs.Entries())
		}
		_ = vtn.Close()
	})
}
