// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/mqtttest"
)

// tokens is a TokenSource that gives tok-1, tok-2… one per call, after
// failing the calls fail asks it to, and panicking on the call panicAt.
type tokens struct {
	mu      sync.Mutex
	calls   int
	fail    int
	panicAt int
}

func (s *tokens) Token(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.calls == s.panicAt {
		panic("token source")
	}
	if s.fail > 0 {
		s.fail--
		return "", errors.New("the token endpoint is down")
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	return fmt.Sprintf("tok-%d", s.calls), nil
}

func (s *tokens) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// A broker that takes the newest token only, as one that checks a token's
// expiry does: each connection asks the source again.
func TestBrokerTokens(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	src := &tokens{fail: 1, panicAt: 2}
	var (
		mu    sync.Mutex
		seen  []string
		valid = map[string]bool{}
	)
	broker, err := mqtttest.StartChecking(func(user, password string) bool {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, user+":"+password)
		return user == "ven-1" && valid[password]
	})
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	mu.Lock()
	valid["tok-3"] = true
	mu.Unlock()
	sub, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: broker.URL(), Username: "ven-1", Password: "ignored", Tokens: src, Backoff: 10 * time.Millisecond},
		Topics: []string{"events/+"}, Notify: func(context.Context, string, openadr.Notification) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()
	// The first call fails and the second panics: neither reaches the
	// broker, and the third token logs in.
	if err := sub.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if len(seen) != 1 || seen[0] != "ven-1:tok-3" {
		t.Errorf("logins %q, want only ven-1:tok-3", seen)
	}
	// The broker drops the client and takes tok-3 no more: the next
	// connection asks for a token again, and logs in with it.
	valid = map[string]bool{"tok-4": true}
	mu.Unlock()
	broker.DropClients()
	for broker.Clients() != 1 || src.count() < 4 {
		if ctx.Err() != nil {
			t.Fatalf("no new connection: %d tokens asked for", src.count())
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if seen[len(seen)-1] != "ven-1:tok-4" {
		t.Errorf("logins %q, want the last with tok-4", seen)
	}
}

// A source that does not return holds the connection attempt within its
// bound only: Close gives the attempt up when its wait ends, and counts it.
func TestBrokerTokensBlocked(t *testing.T) {
	broker, err := mqtttest.Start(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	release := make(chan struct{})
	defer close(release)
	blocked := tokenFunc(func(context.Context) (string, error) { <-release; return "", nil })
	pub, err := NewPublisher(PublisherConfig{Broker: Broker{URL: broker.URL(), Tokens: blocked}})
	if err != nil {
		t.Fatal(err)
	}
	pub.Publish("events/create", []byte("{}"))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	began := time.Now()
	if err := pub.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close: %v, want the end of its context", err)
	}
	if took := time.Since(began); took > 6*time.Second {
		t.Errorf("Close took %s", took)
	}
	if st := pub.Stats(); st.AbandonedDialsTotal != 1 {
		t.Errorf("AbandonedDialsTotal = %d, want 1", st.AbandonedDialsTotal)
	}
}

type tokenFunc func(context.Context) (string, error)

func (f tokenFunc) Token(ctx context.Context) (string, error) { return f(ctx) }
