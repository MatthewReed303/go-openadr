// SPDX-License-Identifier: MIT

package client_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-openadr/client"
)

// hangingTransport blocks every request until it is released, whatever
// the request's context; then it fails at once.
type hangingTransport struct {
	calls, in atomic.Int32
	release   chan struct{}
	once      sync.Once
}

func (h *hangingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	h.calls.Add(1)
	h.in.Add(1)
	defer h.in.Add(-1)
	<-h.release
	return nil, errors.New("released")
}

func (h *hangingTransport) open() { h.once.Do(func() { close(h.release) }) }

// A token request whose transport ignores its context is given up at its
// bound: the call that waits for it fails with an error that matches
// context.DeadlineExceeded, whatever its own context; while it runs, a
// call that needs a token fails at once without another request
// (ErrTokenFetchRunning); once it has returned, a token is requested
// again.
func TestTokenWaitHasALibraryBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &hangingTransport{release: make(chan struct{})}
		defer h.open()
		bl, err := client.NewBL(client.Config{BaseURL: "https://vtn.test", HTTPClient: &http.Client{Transport: h},
			Credentials: &client.Credentials{ClientID: "bl", ClientSecret: "secret", TokenURL: "https://idp.test/token"}})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { _, err := bl.Programs(context.Background(), client.ProgramQuery{}); done <- err }()
		time.Sleep(time.Hour)
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Programs = %v, want an error that matches context.DeadlineExceeded", err)
			}
		default:
			t.Errorf("1h (fake time) after a call whose token request's transport ignores its context, the call has not returned (%d requests in the transport)", h.in.Load())
			h.open()
			t.Log(<-done)
			return
		}
		if st := bl.TokenStats(); st != (client.TokenStats{AbandonedFetches: 1, AbandonedFetchesTotal: 1}) {
			t.Errorf("TokenStats while the request runs = %+v", st)
		}
		if _, err := bl.Programs(context.Background(), client.ProgramQuery{}); !errors.Is(err, client.ErrTokenFetchRunning) {
			t.Errorf("Programs while the token request runs = %v, want ErrTokenFetchRunning", err)
		}
		if n := h.calls.Load(); n != 1 {
			t.Errorf("%d token requests made while one given up on runs, want 1", n)
		}
		h.open()
		synctest.Wait()
		if st := bl.TokenStats(); st != (client.TokenStats{AbandonedFetchesTotal: 1}) {
			t.Errorf("TokenStats after the request returned = %+v", st)
		}
		if _, err := bl.Programs(context.Background(), client.ProgramQuery{}); err == nil || errors.Is(err, client.ErrTokenFetchRunning) {
			t.Errorf("Programs after the token request returned = %v, want the error of a new request", err)
		}
		if n := h.calls.Load(); n != 2 {
			t.Errorf("%d token requests made, want 2", n)
		}
	})
}

// A client without Credentials makes no token requests: its TokenStats are
// zero.
func TestTokenStatsWithoutCredentials(t *testing.T) {
	ven, err := client.NewVEN(client.Config{BaseURL: "https://vtn.test"})
	if err != nil {
		t.Fatal(err)
	}
	if st := ven.TokenStats(); st != (client.TokenStats{}) {
		t.Errorf("TokenStats = %+v, want zero", st)
	}
}
