// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-openadr/internal/mqtttest"
)

// gatedPublished are Metrics whose OnPublished reports on entered and then
// waits for release.
type gatedPublished struct {
	entered   chan struct{}
	release   chan struct{}
	published atomic.Int32
}

func (m *gatedPublished) OnPublished() {
	m.published.Add(1)
	m.entered <- struct{}{}
	<-m.release
}
func (*gatedPublished) OnConnected()         {}
func (*gatedPublished) OnDisconnected(error) {}
func (*gatedPublished) OnDropped()           {}
func (*gatedPublished) OnReceived()          {}

// C1, C11: Close(ctx) returns ctx.Err() when ctx ends while run is held in
// a callback (OnPublished); the callback stays counted, and it is the only
// goroutine of the Publisher left. Once it returns, run ends and publishes
// nothing more.
func TestPublisherCloseAbandonsACallback(t *testing.T) {
	broker, err := mqtttest.Start(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	m := &gatedPublished{entered: make(chan struct{}, 1), release: make(chan struct{})}
	released := false
	release := func() {
		if !released {
			released = true
			close(m.release)
		}
	}
	defer release()
	p, err := NewPublisher(PublisherConfig{Broker: Broker{URL: broker.URL()}, Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	p.Publish("events/create", []byte(eventNotification))
	within(t, "OnPublished", m.entered)
	p.Publish("events/create", []byte(eventNotification))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	closed := make(chan error, 1)
	go func() { closed <- p.Close(ctx) }()
	select {
	case err := <-closed:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Close: %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		release()
		t.Fatal("Close did not return when its context had ended")
	}
	if in, _ := p.calls.In(); in != 1 {
		t.Fatalf("%d in a callback, want the abandoned one counted", in)
	}
	select {
	case <-p.done:
		t.Fatal("run ended while its callback was held")
	default:
	}
	buf := make([]byte, 1<<20)
	if !strings.Contains(string(buf[:runtime.Stack(buf, true)]), "mqtt.(*gatedPublished).OnPublished") {
		t.Fatal("the remaining goroutine is not in the callback")
	}

	release()
	within(t, "the end of run", p.done)
	if n := m.published.Load(); n != 1 {
		t.Fatalf("%d published, want only the first: nothing after Close gave up", n)
	}
	if in, _ := p.calls.In(); in != 0 {
		t.Fatalf("%d in a callback after it returned", in)
	}
}
