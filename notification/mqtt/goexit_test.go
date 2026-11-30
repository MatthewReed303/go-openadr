// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/mqtttest"
)

// goexitMetrics are Metrics of which the callback named at calls
// runtime.Goexit, the first time only.
type goexitMetrics struct {
	at   string
	done atomic.Bool
}

func (m *goexitMetrics) hit(name string) {
	if name == m.at && m.done.CompareAndSwap(false, true) {
		runtime.Goexit()
	}
}
func (m *goexitMetrics) OnConnected()         { m.hit("OnConnected") }
func (m *goexitMetrics) OnDisconnected(error) { m.hit("OnDisconnected") }
func (m *goexitMetrics) OnPublished()         { m.hit("OnPublished") }
func (m *goexitMetrics) OnDropped()           { m.hit("OnDropped") }
func (m *goexitMetrics) OnReceived()          { m.hit("OnReceived") }

// A callback that ends the goroutine it runs on with runtime.Goexit ends
// the connection it was on: the Subscriber and the Publisher connect again,
// what follows is delivered, and Close returns.
func TestCallbacksThatGoexit(t *testing.T) {
	for _, c := range []struct{ side, at string }{
		{"subscriber", "Notify"}, {"subscriber", "OnReceived"}, {"subscriber", "OnConnected"}, {"subscriber", "OnDisconnected"},
		{"publisher", "OnConnected"}, {"publisher", "OnPublished"},
	} {
		broker, err := mqtttest.Start(nil)
		if err != nil {
			t.Fatal(err)
		}
		login := Broker{URL: broker.URL(), Backoff: 5 * time.Millisecond}
		subMetrics, pubMetrics := &goexitMetrics{}, &goexitMetrics{}
		if c.side == "subscriber" {
			subMetrics.at = c.at
		} else {
			pubMetrics.at = c.at
		}
		var notified atomic.Int32
		var stopped atomic.Bool
		sub, err := NewSubscriber(SubscriberConfig{Broker: login, Topics: []string{"events/+"}, Metrics: subMetrics,
			Notify: func(context.Context, string, openadr.Notification) {
				if c.at == "Notify" && stopped.CompareAndSwap(false, true) {
					runtime.Goexit()
				}
				notified.Add(1)
			}})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := sub.Ready(ctx); err != nil {
			t.Fatalf("%+v: %v", c, err)
		}
		if c.at == "OnDisconnected" {
			// The connection is lost while the Subscriber is connected.
			broker.DropClients()
		}
		pub, err := NewPublisher(PublisherConfig{Broker: login, Metrics: pubMetrics})
		if err != nil {
			t.Fatal(err)
		}
		// Until one arrives after the callback ended its goroutine.
		for deadline := time.Now().Add(10 * time.Second); notified.Load() == 0 && time.Now().Before(deadline); {
			pub.Publish("events/create", []byte(eventNotification))
			time.Sleep(20 * time.Millisecond)
		}
		if notified.Load() == 0 {
			t.Errorf("%+v: nothing delivered", c)
		}
		if ended := stopped.Load() || subMetrics.done.Load() || pubMetrics.done.Load(); !ended {
			t.Errorf("%+v: the callback was not called", c)
		}
		closed := make(chan struct{})
		go func() {
			_ = sub.Close()
			_ = pub.Close(ctx)
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(10 * time.Second):
			t.Fatalf("%+v: Close did not return", c)
		}
		cancel()
		broker.Close()
	}
}

// A message that arrives as the Subscriber is closed is not delivered.
func TestDeliverAfterClose(t *testing.T) {
	var notified atomic.Int32
	s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: "mqtt://127.0.0.1:1", Backoff: time.Millisecond}, Topics: []string{"events/+"},
		Notify: func(context.Context, string, openadr.Notification) { notified.Add(1) }})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	s.deliver(context.Background(), "events/create", openadr.Notification{})
	if notified.Load() != 0 {
		t.Error("delivered after Close")
	}
}
