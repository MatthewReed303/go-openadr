// SPDX-License-Identifier: MIT

package mqtt_test

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/otfabric/go-openadr/internal/mqtt"
	"github.com/otfabric/go-openadr/internal/mqtttest"
)

// An OnMessage that ends the reader's goroutine with runtime.Goexit ends
// the connection with it, at once and with the reason: the one who uses it
// notices, and connects again.
func TestOnMessageThatGoexits(t *testing.T) {
	broker, err := mqtttest.Start(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sub, err := mqtt.Dial(ctx, broker.URL(), mqtt.Options{ClientID: "sub", OnMessage: func(string, []byte) { runtime.Goexit() }})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()
	if err := sub.Subscribe(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	pub, err := mqtt.Dial(ctx, broker.URL(), mqtt.Options{ClientID: "pub"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pub.Close() }()
	if err := pub.Publish(ctx, "t", []byte("x")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sub.Done():
	case <-ctx.Done():
		t.Fatal("the connection did not end")
	}
	if err := sub.Err(); err == nil || !strings.Contains(err.Error(), "Goexit") {
		t.Errorf("Err() = %v", err)
	}
}
