// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"errors"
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
	select {
	case m.entered <- struct{}{}:
	default:
	}
	<-m.release
}
func (*gatedPublished) OnConnected()         {}
func (*gatedPublished) OnDisconnected(error) {}
func (*gatedPublished) OnDropped()           {}
func (*gatedPublished) OnReceived()          {}

// C1, C8: an OnPublished that blocks does not hold up publishing: what is
// published after it reaches the broker while it blocks.
func TestPublisherObserverDoesNotHoldPublishing(t *testing.T) {
	broker, err := mqtttest.Start(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	m := &gatedPublished{entered: make(chan struct{}, 1), release: make(chan struct{})}
	p, err := NewPublisher(PublisherConfig{Broker: Broker{URL: broker.URL()}, Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		close(m.release)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = p.Close(ctx)
	}()
	p.Publish("events/create", []byte(eventNotification))
	within(t, "OnPublished", m.entered)
	for range 5 {
		p.Publish("events/create", []byte(eventNotification))
	}
	eventually(t, "six notifications at the broker while OnPublished blocks", func() bool {
		return len(broker.Published()) == 6 && p.Stats().Published == 6
	})
	if n := m.published.Load(); n != 1 {
		t.Errorf("OnPublished entered %d times while the first blocked", n)
	}
}

// C1, C11: Close(ctx) returns ctx.Err() when ctx ends while a callback
// (OnPublished) blocks; the Publisher itself has stopped, and the callback
// is counted as abandoned until it returns. The callbacks that waited
// behind it are discarded and counted.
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
	eventually(t, "the second notification published", func() bool { return p.Stats().Published == 2 })

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- p.Close(ctx) }()
	select {
	case err := <-closed:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close: %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(10 * time.Second):
		release()
		t.Fatal("Close did not return when its context had ended")
	}
	select {
	case <-p.done:
	default:
		t.Fatal("the Publisher runs after Close")
	}
	s := p.Stats()
	if s.AbandonedCallbacks != 1 || s.ObservationsDiscarded != 1 {
		t.Fatalf("Stats %+v: want the blocked OnPublished abandoned and the second discarded", s)
	}

	release()
	eventually(t, "the end of the abandoned callback", func() bool {
		return p.Stats().AbandonedCallbacks == 0 && !p.obs.lane.Running()
	})
	if n := m.published.Load(); n != 1 {
		t.Fatalf("OnPublished called %d times, want only the first: the second was discarded", n)
	}
}
