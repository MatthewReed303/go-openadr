// SPDX-License-Identifier: MIT

package e2e_test

import (
	"context"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/client"
	"github.com/otfabric/go-openadr/notification/mqtt"
)

// A VTN whose broker logs clients in by their OAuth2 token: the VEN logs in
// with the token it sends the VTN (the client as the Tokens of the Broker),
// under the user name the VTN announces, and receives its notifications. A
// client that presents its token under another client's ID is refused.
func TestMQTTBearerToken(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	vtn := start(t, options{mqtt: true, mqttBearer: true})

	notifiers, err := vtn.VEN1.Notifiers(ctx)
	if err != nil || notifiers.MQTT == nil || notifiers.MQTT.Authentication.Method != openadr.MQTTBearerToken || notifiers.MQTT.Authentication.Username != "{clientID}" {
		t.Fatalf("Notifiers = %+v, %v", notifiers, err)
	}
	site1, err := vtn.BL.CreateVEN(ctx, openadr.VEN{Name: "site-1", ClientID: "ven-1"})
	if err != nil {
		t.Fatal(err)
	}
	events, err := vtn.VEN1.MQTTTopics(ctx, client.EventsForVEN(site1.ID))
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan openadr.Notification, 4)
	sub, err := mqtt.NewSubscriber(mqtt.SubscriberConfig{
		Broker: mqtt.Broker{URL: notifiers.MQTT.URIs[0], ClientID: "ven-1", Username: "ven-1", Tokens: vtn.VEN1, Backoff: 20 * time.Millisecond},
		Topics: []string{events.All},
		Notify: func(_ context.Context, _ string, n openadr.Notification) { got <- n },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()
	if err := sub.Ready(ctx); err != nil {
		t.Fatalf("the VEN did not log in with its token: %v", err)
	}
	program := mustProgram(t, vtn.BL, openadr.Program{Name: "tariff"})
	event := mustEvent(t, vtn.BL, openadr.Event{ProgramID: program.ID, Name: "price",
		Intervals: []openadr.Interval{{ID: 0, Payloads: []openadr.ValuesMap{{Type: "PRICE", Values: []openadr.Value{openadr.Number(0.3)}}}}}})
	select {
	case n := <-got:
		if e, ok := n.Object.(openadr.Event); !ok || e.ID != event.ID {
			t.Errorf("notification %+v", n)
		}
	case <-ctx.Done():
		t.Fatal("no notification arrived")
	}

	// ven-1's token under ven-2's ID: the broker refuses every attempt.
	other, err := mqtt.NewSubscriber(mqtt.SubscriberConfig{
		Broker: mqtt.Broker{URL: notifiers.MQTT.URIs[0], ClientID: "impostor", Username: "ven-2", Tokens: vtn.VEN1, Backoff: 20 * time.Millisecond},
		Topics: []string{events.All},
		Notify: func(context.Context, string, openadr.Notification) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Close() }()
	short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	defer stop()
	if err := other.Ready(short); err == nil {
		t.Error("a token was taken under another client's ID")
	}
}
