// SPDX-License-Identifier: MIT

package auth_test

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-openadr/auth"
)

// hangingTransport blocks every request until it is released, whatever
// the request's context; then it fails at once.
type hangingTransport struct {
	calls, in atomic.Int32
	release   chan struct{}
	once      sync.Once
}

func newHangingTransport() *hangingTransport { return &hangingTransport{release: make(chan struct{})} }

func (h *hangingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	h.calls.Add(1)
	h.in.Add(1)
	defer h.in.Add(-1)
	<-h.release
	return nil, errors.New("released")
}

func (h *hangingTransport) open() { h.once.Do(func() { close(h.release) }) }

func unknownKeyToken(kid string) string {
	enc := base64.RawURLEncoding
	return enc.EncodeToString([]byte(`{"alg":"RS256","kid":"`+kid+`"}`)) + "." + enc.EncodeToString([]byte(`{}`)) + "." + enc.EncodeToString([]byte("sig"))
}

// A fetch of the key set whose transport ignores its context is given up
// at its bound: the validation that waits for it fails with an error that
// matches context.DeadlineExceeded, whatever its own context, and no other
// fetch is made while it runs; once it has returned, a later validation of
// an unknown key fetches again.
func TestKeySetWaitHasALibraryBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHangingTransport()
		defer h.open()
		v, err := auth.NewJWTValidator(auth.JWTConfig{JWKSURL: "https://idp.test/jwks", HTTPClient: &http.Client{Transport: h}})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 2)
		go func() { _, err := v.Validate(context.Background(), unknownKeyToken("k1")); done <- err }()
		time.Sleep(time.Hour)
		go func() { _, err := v.Validate(context.Background(), unknownKeyToken("k2")); done <- err }()
		time.Sleep(time.Hour)
		synctest.Wait()
		for i := range 2 {
			select {
			case err := <-done:
				if err == nil {
					t.Errorf("validation %d of an unknown key succeeded", i)
				}
			default:
				t.Errorf("validation %d of an unknown key has not returned 2h (fake time) after the fetch began, while the transport ignores its context (%d requests in it)", i, h.in.Load())
				h.open()
				t.Log(<-done)
			}
		}
		if n := h.calls.Load(); n != 1 {
			t.Errorf("%d fetches of the key set made while one given up on runs, want 1", n)
		}
		if st := v.Stats(); st != (auth.JWTStats{AbandonedFetches: 1, AbandonedFetchesTotal: 1}) {
			t.Errorf("Stats while the fetch runs = %+v", st)
		}
		h.open()
		synctest.Wait()
		if st := v.Stats(); st != (auth.JWTStats{AbandonedFetchesTotal: 1}) {
			t.Errorf("Stats after the fetch returned = %+v", st)
		}
		time.Sleep(time.Hour)
		if _, err := v.Validate(context.Background(), unknownKeyToken("k3")); err == nil {
			t.Error("validation of an unknown key succeeded")
		}
		if n := h.calls.Load(); n != 2 {
			t.Errorf("%d fetches of the key set made, want 2: once the abandoned fetch returned, a later validation fetches again", n)
		}
	})
}

// The first validation that waits for a fetch whose transport ignores its
// context fails with an error that matches context.DeadlineExceeded.
func TestKeySetFetchGivenUpIsADeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHangingTransport()
		defer h.open()
		v, err := auth.NewJWTValidator(auth.JWTConfig{JWKSURL: "https://idp.test/jwks", HTTPClient: &http.Client{Transport: h, Timeout: time.Second}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := v.Validate(context.Background(), unknownKeyToken("k1")); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Validate = %v, want an error that matches context.DeadlineExceeded", err)
		}
		h.open()
		synctest.Wait()
	})
}

// A clock (JWTConfig.Now) that does not return when a fetch ends is given
// up after a second: the fetch ends, the validations go on with time.Now,
// and the call is counted until it returns, and after.
func TestJWTClockIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &failingTransport{}
		release := make(chan struct{})
		var once sync.Once
		open := func() { once.Do(func() { close(release) }) }
		defer open()
		var blocked atomic.Int32
		v, err := auth.NewJWTValidator(auth.JWTConfig{JWKSURL: "https://idp.example/jwks", HTTPClient: &http.Client{Transport: tr},
			Now: func() time.Time {
				// The first call when the fetch ends blocks.
				if tr.asked.Load() && blocked.CompareAndSwap(0, 1) {
					<-release
				}
				return time.Now()
			}})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { _, err := v.Validate(context.Background(), unknownKeyToken("k1")); done <- err }()
		time.Sleep(time.Hour)
		synctest.Wait()
		select {
		case err := <-done:
			if err == nil {
				t.Error("validation of an unknown key succeeded")
			}
		default:
			t.Errorf("validation has not returned 1h (fake time) after it began, while JWTConfig.Now blocks")
			open()
			t.Log(<-done)
			return
		}
		if st := v.Stats(); st != (auth.JWTStats{AbandonedClockCalls: 1, AbandonedClockCallsTotal: 1}) {
			t.Errorf("Stats while the clock runs = %+v", st)
		}
		// While it runs, the next fetch reads time.Now instead.
		time.Sleep(time.Hour)
		if _, err := v.Validate(context.Background(), unknownKeyToken("k2")); err == nil {
			t.Error("validation of an unknown key succeeded")
		}
		open()
		synctest.Wait()
		if st := v.Stats(); st != (auth.JWTStats{AbandonedClockCallsTotal: 1}) {
			t.Errorf("Stats after the clock returned = %+v", st)
		}
	})
}
