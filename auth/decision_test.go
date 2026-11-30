// SPDX-License-Identifier: MIT

package auth_test

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-openadr/auth"
)

// stoppingTransport is application code in the HTTP client of a
// JWTValidator that does not return normally.
type stoppingTransport struct {
	mode  string
	calls atomic.Int32
}

func (tr *stoppingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	tr.calls.Add(1)
	if tr.mode == "panic" {
		panic("stopped by test")
	}
	runtime.Goexit()
	return nil, nil
}

// A key-set fetch whose HTTP client does not return normally has failed:
// the token is refused at once, nothing waits for a fetch that will never
// end, and the process goes on.
func TestJWTFetchThatDoesNotReturn(t *testing.T) {
	b := base64.RawURLEncoding.EncodeToString
	token := b([]byte(`{"alg":"RS256","kid":"k1"}`)) + "." + b([]byte(`{}`)) + "." + b([]byte("sig"))
	for _, mode := range []string{"panic", "goexit"} {
		tr := &stoppingTransport{mode: mode}
		v, err := auth.NewJWTValidator(auth.JWTConfig{JWKSURL: "https://idp.example/jwks", HTTPClient: &http.Client{Transport: tr}})
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			began := time.Now()
			_, err := v.Validate(ctx, token)
			cancel()
			if err == nil || strings.Contains(err.Error(), "waiting") || time.Since(began) > time.Second {
				t.Errorf("%s: %v after %v", mode, err, time.Since(began))
			}
		}
		if n := tr.calls.Load(); n != 1 {
			t.Errorf("%s: %d fetches within the interval", mode, n)
		}
	}
}

// failingTransport fails every request, and says it was asked.
type failingTransport struct{ asked atomic.Bool }

func (tr *failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	tr.asked.Store(true)
	return nil, errors.New("down")
}

// A clock that does not return normally when a fetch of the key set ends
// does not keep the fetch from ending.
func TestJWTClockThatDoesNotReturn(t *testing.T) {
	b := base64.RawURLEncoding.EncodeToString
	token := b([]byte(`{"alg":"RS256","kid":"k1"}`)) + "." + b([]byte(`{}`)) + "." + b([]byte("sig"))
	for _, mode := range []string{"panic", "goexit"} {
		tr := &failingTransport{}
		var stopped atomic.Bool
		v, err := auth.NewJWTValidator(auth.JWTConfig{JWKSURL: "https://idp.example/jwks", HTTPClient: &http.Client{Transport: tr},
			Now: func() time.Time {
				if tr.asked.Load() && stopped.CompareAndSwap(false, true) {
					if mode == "panic" {
						panic("stopped by test")
					}
					runtime.Goexit()
				}
				return time.Now()
			}})
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err := v.Validate(ctx, token)
			cancel()
			if err == nil || strings.Contains(err.Error(), "waiting") {
				t.Errorf("%s: %v", mode, err)
			}
		}
		if !stopped.Load() {
			t.Errorf("%s: the clock was not read after the fetch", mode)
		}
	}
}

// Every request of the token endpoint is reported, with the client as it
// was established and never its secret.
func TestIssuerOnToken(t *testing.T) {
	var reports []auth.TokenReport
	is, err := auth.NewIssuer(auth.IssuerConfig{Clients: []auth.Client{{ID: "ven1", Secret: "s3cret", Scopes: auth.VENScopes()}},
		OnToken: func(r auth.TokenReport) {
			reports = append(reports, r)
			panic("observer")
		}})
	if err != nil {
		t.Fatal(err)
	}
	do := func(method string, form url.Values, basic bool) int {
		req := httptest.NewRequest(method, "/auth/token", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if basic {
			req.SetBasicAuth(form.Get("client_id"), form.Get("client_secret"))
		}
		rec := httptest.NewRecorder()
		is.ServeHTTP(rec, req)
		return rec.Code
	}
	long := strings.Repeat("x", 300)
	for _, c := range []struct {
		method  string
		form    url.Values
		basic   bool
		status  int
		outcome auth.TokenOutcome
		client  string
		authed  bool
	}{
		{"POST", url.Values{"grant_type": {"client_credentials"}, "client_id": {"ven1"}, "client_secret": {"s3cret"}}, false, 200, auth.TokenIssued, "ven1", true},
		{"POST", url.Values{"grant_type": {"client_credentials"}, "client_id": {"ven1"}, "client_secret": {"s3cret"}, "scope": {"read_all"}}, true, 400, auth.TokenInvalidScope, "ven1", true},
		{"POST", url.Values{"grant_type": {"client_credentials"}, "client_id": {"ven1"}, "client_secret": {"wrong"}}, true, 401, auth.TokenInvalidClient, "ven1", false},
		{"POST", url.Values{"grant_type": {"client_credentials"}, "client_id": {long}, "client_secret": {"x"}}, false, 401, auth.TokenInvalidClient, long[:256], false},
		{"POST", url.Values{"grant_type": {"password"}}, false, 400, auth.TokenUnsupportedGrant, "", false},
		{"POST", url.Values{}, false, 400, auth.TokenInvalidRequest, "", false},
		{"GET", url.Values{}, false, 405, auth.TokenInvalidRequest, "", false},
	} {
		if status := do(c.method, c.form, c.basic); status != c.status {
			t.Errorf("%+v: %d", c, status)
		}
		r := reports[len(reports)-1]
		if r.Outcome != c.outcome || r.Status != c.status || r.ClientID != c.client || r.Authenticated != c.authed || r.RemoteAddr == "" {
			t.Errorf("%+v: report %+v", c.outcome, r)
		}
		if strings.Contains(r.ClientID, "s3cret") {
			t.Error("a secret in a report")
		}
	}
	if r := reports[0]; len(r.Scopes) != len(auth.VENScopes()) {
		t.Errorf("issued scopes %v", r.Scopes)
	}
	for o := auth.TokenIssued; o <= auth.TokenUnsupportedGrant+1; o++ {
		if o.String() == "" {
			t.Error(o)
		}
	}
}
