// SPDX-License-Identifier: MIT

package client_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/client"
)

// tokenServer is a VTN whose token endpoint answers with status, and
// holds the first token request until release is closed.
type tokenServer struct {
	srv      *httptest.Server
	tokens   atomic.Int32
	entered  chan struct{}
	release  chan struct{}
	status   atomic.Int32
	holdOnce sync.Once
}

func newTokenServer(t *testing.T) *tokenServer {
	t.Helper()
	ts := &tokenServer{entered: make(chan struct{}), release: make(chan struct{})}
	ts.status.Store(http.StatusOK)
	ts.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/token" {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		if ts.tokens.Add(1) == 1 {
			close(ts.entered)
			select {
			case <-ts.release:
			case <-r.Context().Done():
			}
		}
		if s := int(ts.status.Load()); s != http.StatusOK {
			w.WriteHeader(s)
			_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
			return
		}
		_, _ = w.Write([]byte(`{"access_token":"t","token_type":"Bearer","expires_in":3600}`))
	}))
	t.Cleanup(ts.srv.Close)
	t.Cleanup(ts.open)
	return ts
}

// open lets the held token request answer.
func (ts *tokenServer) open() { ts.holdOnce.Do(func() { close(ts.release) }) }

func (ts *tokenServer) ven(t *testing.T) *client.VEN {
	t.Helper()
	ven, err := client.NewVEN(client.Config{BaseURL: ts.srv.URL, HTTPClient: &http.Client{},
		Credentials: &client.Credentials{ClientID: "v", ClientSecret: "s", TokenURL: ts.srv.URL + "/token"}})
	if err != nil {
		t.Fatal(err)
	}
	return ven
}

// C1: while the token endpoint holds the one token request on its way,
// another call of the same client waits for it only as long as its own
// context lets it; the call that started the request does too, and the
// token is had by the next call once the endpoint answers.
func TestTokenRequestHoldsNoOtherCall(t *testing.T) {
	ts := newTokenServer(t)
	ven := ts.ven(t)
	first := make(chan error, 1)
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	go func() {
		_, err := ven.Programs(firstCtx, client.ProgramQuery{})
		first <- err
	}()
	<-ts.entered

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	second := make(chan error, 1)
	go func() {
		_, err := ven.Programs(ctx, client.ProgramQuery{})
		second <- err
	}()
	select {
	case err := <-second:
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, openadr.ErrTimeout) {
			t.Errorf("the call that gave up: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a call with a 300ms deadline waited for the token request of another call")
	}
	// The caller that started the request gives up too: the request goes on.
	cancelFirst()
	select {
	case err := <-first:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("the call that started the request: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the call that started the token request did not return when its context ended")
	}
	ts.open()
	if _, err := ven.Programs(context.Background(), client.ProgramQuery{}); err != nil {
		t.Fatalf("after the endpoint answered: %v", err)
	}
	if n := ts.tokens.Load(); n != 1 {
		t.Errorf("%d token requests, want the one that was held", n)
	}
}

// C2, C4: calls that wait for one token request all see its failure, and
// the next call asks again.
func TestTokenRequestFailureIsShared(t *testing.T) {
	ts := newTokenServer(t)
	ts.status.Store(http.StatusUnauthorized)
	ven := ts.ven(t)
	errs := make(chan error, 3)
	for range 3 {
		go func() {
			_, err := ven.Programs(context.Background(), client.ProgramQuery{})
			errs <- err
		}()
	}
	<-ts.entered
	// All three wait for the one request.
	time.Sleep(50 * time.Millisecond)
	ts.open()
	for range 3 {
		if err := <-errs; !errors.Is(err, openadr.ErrUnauthorized) {
			t.Errorf("a waiting call: %v", err)
		}
	}
	if n := ts.tokens.Load(); n != 1 {
		t.Errorf("%d token requests for three calls that waited together, want 1", n)
	}
	ts.status.Store(http.StatusOK)
	if _, err := ven.Programs(context.Background(), client.ProgramQuery{}); err != nil {
		t.Fatalf("the next call: %v", err)
	}
	if n := ts.tokens.Load(); n != 2 {
		t.Errorf("%d token requests, want a second one after the failure", n)
	}
}

// panicTransport fails every request by panicking, on the goroutine of
// the token request.
type panicTransport struct{}

func (panicTransport) RoundTrip(*http.Request) (*http.Response, error) { panic("transport") }

// C10: an HTTP client whose transport panics during the token request
// fails that request, and the process goes on.
func TestTokenRequestTransportPanics(t *testing.T) {
	ven, err := client.NewVEN(client.Config{BaseURL: "http://vtn.example", HTTPClient: &http.Client{Transport: panicTransport{}},
		Credentials: &client.Credentials{ClientID: "v", ClientSecret: "s", TokenURL: "http://vtn.example/token"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ven.Programs(context.Background(), client.ProgramQuery{}); err == nil {
		t.Fatal("a token request whose transport panicked succeeded")
	}
}

// A token request that fails, whatever the way, fails the call that
// waited for it.
func TestTokenRequestFailures(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	for name, tc := range map[string]struct {
		body string
		url  string
		want error
	}{
		"no access token": {body: `{"token_type":"Bearer"}`, want: openadr.ErrProtocol},
		"not a bearer":    {body: `{"access_token":"t","token_type":"mac"}`, want: openadr.ErrProtocol},
		"unreachable":     {url: gone.URL + "/token"},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/token" {
					_, _ = w.Write([]byte(tc.body))
					return
				}
				_, _ = w.Write([]byte(`[]`))
			}))
			defer srv.Close()
			tokenURL := tc.url
			if tokenURL == "" {
				tokenURL = srv.URL + "/token"
			}
			ven, err := client.NewVEN(client.Config{BaseURL: srv.URL, HTTPClient: &http.Client{},
				Credentials: &client.Credentials{ClientID: "v", ClientSecret: "s", TokenURL: tokenURL}})
			if err != nil {
				t.Fatal(err)
			}
			_, err = ven.Programs(context.Background(), client.ProgramQuery{})
			if err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("got %v, want %v", err, tc.want)
			}
		})
	}
}
