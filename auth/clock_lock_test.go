// SPDX-License-Identifier: MIT

package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// gatedClock is a clock that blocks the call it is armed for until
// released.
type gatedClock struct {
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func newGatedClock() *gatedClock {
	return &gatedClock{entered: make(chan struct{}), release: make(chan struct{})}
}

func (c *gatedClock) now() time.Time {
	if c.armed.CompareAndSwap(true, false) {
		close(c.entered)
		<-c.release
	}
	return jwtNow
}

// C1: the clock read for a token with a key ID the validator does not know
// holds that validation only; the validation of another client's token
// does not wait for it.
func TestJWTClockHoldsOneValidation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(claims{"keys": []claims{jwk("rsa-1", &rsaKey.PublicKey)}})
	}))
	defer srv.Close()
	clock := newGatedClock()
	v, err := NewJWTValidator(JWTConfig{JWKSURL: srv.URL, Issuer: "https://idp.example", Audiences: []string{"https://vtn.example"}, Now: clock.now})
	if err != nil {
		t.Fatal(err)
	}
	good := sign(t, "RS256", "rsa-1", rsaKey, good())
	if _, err := v.Validate(context.Background(), good); err != nil {
		t.Fatalf("a token of a known key: %v", err)
	}
	unknown := b64.EncodeToString([]byte(`{"alg":"RS256","kid":"other"}`)) + "." + b64.EncodeToString([]byte(`{}`)) + "." + b64.EncodeToString([]byte("x"))
	clock.armed.Store(true)
	held := make(chan error, 1)
	go func() { _, err := v.Validate(context.Background(), unknown); held <- err }()
	<-clock.entered
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := v.Validate(ctx, good)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("another token while the clock is held: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Error("the validation of another token waited for the clock read of the first")
	}
	close(clock.release)
	if err := <-held; err == nil {
		t.Error("a token of an unknown key validated")
	}
}

// C1: the clock read of one validation holds that validation only.
func TestIssuerClockHoldsOneValidation(t *testing.T) {
	clock := newGatedClock()
	is, err := NewIssuer(IssuerConfig{Clients: []Client{{ID: "a", Secret: "s", Scopes: VENScopes()}}, Now: clock.now})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/auth/token", strings.NewReader("grant_type=client_credentials"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth("a", "s")
	rec := httptest.NewRecorder()
	is.ServeHTTP(rec, req)
	var body struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body.AccessToken == "" {
		t.Fatalf("token endpoint: %d %s", rec.Code, rec.Body)
	}
	clock.armed.Store(true)
	held := make(chan error, 1)
	go func() { _, err := is.Validate(context.Background(), body.AccessToken); held <- err }()
	<-clock.entered
	done := make(chan error, 1)
	go func() { _, err := is.Validate(context.Background(), "another-token"); done <- err }()
	select {
	case err := <-done:
		if err != ErrInvalidToken {
			t.Errorf("another validation: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Error("a validation waited for the clock read of another")
	}
	close(clock.release)
	if err := <-held; err != nil {
		t.Errorf("the held validation: %v", err)
	}
}
