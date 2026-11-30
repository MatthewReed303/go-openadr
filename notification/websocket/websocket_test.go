// SPDX-License-Identifier: MIT

package websocket

import (
	"context"
	"net/http/httptest"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/auth"
	"github.com/otfabric/go-openadr/client"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

var tokens = auth.ValidatorFunc(func(_ context.Context, token string) (auth.Identity, error) {
	switch token {
	case "bl":
		return auth.Identity{ClientID: "bl", Scopes: auth.BusinessLogicScopes()}, nil
	case "ven":
		return auth.Identity{ClientID: "ven", Scopes: auth.VENScopes()}, nil
	}
	return auth.Identity{}, auth.ErrInvalidToken
})

// goexitMetrics are Metrics whose callback named at calls runtime.Goexit,
// the first time.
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
func (m *goexitMetrics) OnReceived()          { m.hit("OnReceived") }

// A callback that ends the Subscriber's goroutine with runtime.Goexit ends
// the connection it was on: the Subscriber connects again, what follows is
// delivered, and Close returns.
func TestCallbacksThatGoexit(t *testing.T) {
	for _, at := range []string{"Notify", "OnReceived", "Dial", "OnConnected"} {
		vtn, err := server.New(server.Config{Store: storage.NewMemory(), Validator: tokens, TokenURL: "https://idp.example/token",
			WebSocket: &server.WebSocketConfig{}})
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(vtn)
		bl, _ := client.NewBL(client.Config{BaseURL: srv.URL, Tokens: client.StaticToken("bl")})
		ven, _ := client.NewVEN(client.Config{BaseURL: srv.URL, Tokens: client.StaticToken("ven")})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		sub := openadr.Subscription{ClientName: "ws", ObjectOperations: []openadr.ObjectOperation{{
			Objects: []openadr.ObjectType{openadr.ObjectProgram}, Operations: []openadr.Operation{openadr.OperationCreate}, Mechanism: openadr.MechanismWebSocket}}}
		if _, err := ven.CreateSubscription(ctx, sub); err != nil {
			t.Fatal(err)
		}
		m := &goexitMetrics{at: at}
		var notified atomic.Int32
		var stopped atomic.Bool
		s, err := NewSubscriber(SubscriberConfig{
			Dial: func(ctx context.Context) (*client.NotificationStream, error) {
				if at == "Dial" && stopped.CompareAndSwap(false, true) {
					runtime.Goexit()
				}
				return ven.NotificationStream(ctx)
			},
			Notify: func(context.Context, openadr.Notification) {
				if at == "Notify" && stopped.CompareAndSwap(false, true) {
					runtime.Goexit()
				}
				notified.Add(1)
			},
			Metrics: m,
			Backoff: 10 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Ready(ctx); err != nil {
			t.Fatalf("%s: %v", at, err)
		}
		for deadline := time.Now().Add(10 * time.Second); notified.Load() == 0 && time.Now().Before(deadline); {
			if _, err := bl.CreateProgram(ctx, openadr.Program{Name: "p" + time.Now().Format("150405.000000000")}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if called := stopped.Load() || m.done.Load(); notified.Load() == 0 || !called {
			t.Errorf("%s: notified %d, callback called %v", at, notified.Load(), stopped.Load() || m.done.Load())
		}
		closed := make(chan struct{})
		go func() { _ = s.Close(); close(closed) }()
		select {
		case <-closed:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: Close did not return", at)
		}
		cancel()
		_ = vtn.Close()
		srv.Close()
	}
}

// A notification that arrives as the Subscriber is closed is not delivered.
func TestDeliverAfterClose(t *testing.T) {
	var notified atomic.Int32
	s, err := NewSubscriber(SubscriberConfig{
		Dial:    func(ctx context.Context) (*client.NotificationStream, error) { <-ctx.Done(); return nil, ctx.Err() },
		Notify:  func(context.Context, openadr.Notification) { notified.Add(1) },
		Backoff: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	s.deliver(context.Background(), openadr.Notification{})
	if notified.Load() != 0 {
		t.Error("delivered after Close")
	}
}
