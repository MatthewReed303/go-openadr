// SPDX-License-Identifier: MIT

package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/guard"
)

// TokenSource supplies the bearer token for a request. Implementations
// must be safe for concurrent use.
//
// A TokenSource that also has a method Invalidate(token string) is told
// when the VTN rejects a token with 401; the request is then retried once
// with the next token it returns.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// StaticToken is a TokenSource that always returns the same token.
type StaticToken string

// Token implements TokenSource.
func (t StaticToken) Token(context.Context) (string, error) { return string(t), nil }

// Credentials are OAuth2 client credentials (RFC 6749 section 4.4).
type Credentials struct {
	ClientID     string
	ClientSecret string
	// Scopes are requested from the token endpoint when not empty.
	Scopes []string
	// TokenURL is the token endpoint. When empty it is discovered from the
	// VTN with GET /auth/server; a client of OpenADR 3.0.1, which has no
	// such operation, uses /auth/token under the VTN's BaseURL.
	TokenURL string
}

// TokenError is a failed request to the OAuth2 token endpoint.
type TokenError struct {
	// StatusCode is the HTTP status of the response.
	StatusCode int
	// Code is the RFC 6749 error code, such as "invalid_client", when the
	// response carried one.
	Code        string
	Description string
}

func (e *TokenError) Error() string {
	msg := fmt.Sprintf("openadr: token endpoint answered %d", e.StatusCode)
	if e.Code != "" {
		msg += " " + e.Code
	}
	if e.Description != "" {
		msg += ": " + e.Description
	}
	return msg
}

// Is matches the sentinel of package openadr for the status: a client the
// token endpoint does not know, or will not serve, is openadr.ErrUnauthorized
// (the status is 400 with invalid_client, or 401, or 403); 429 is
// openadr.ErrTooManyRequests, and a 5xx openadr.ErrServer.
func (e *TokenError) Is(target error) bool {
	switch {
	case e.StatusCode == http.StatusUnauthorized, e.StatusCode == http.StatusForbidden,
		e.StatusCode == http.StatusBadRequest && (e.Code == "invalid_client" || e.Code == "unauthorized_client" || e.Code == "access_denied"):
		return target == openadr.ErrUnauthorized
	case e.StatusCode == http.StatusTooManyRequests:
		return target == openadr.ErrTooManyRequests
	case e.StatusCode >= 500:
		return target == openadr.ErrServer
	}
	return false
}

// credentialSource obtains tokens with the client-credentials flow and
// keeps each one until shortly before it expires.
type credentialSource struct {
	creds Credentials
	core  *core

	// mu guards the fields below; it is never held across a request.
	mu       sync.Mutex
	tokenURL string
	token    string
	// expires is zero for a token without a stated lifetime, which is used
	// until the VTN rejects it.
	expires time.Time
	// fetching is the fetch on its way, nil when there is none: callers
	// that need a token while it runs wait for it, each only as long as
	// its own context lets it, and at most tokenFetchTimeout, instead of
	// starting one of their own.
	fetching *tokenFetch
	// stuck is set while a fetch that was given up on at
	// tokenFetchTimeout has not returned: no other fetch is made
	// meanwhile, and a caller that needs a token fails at once.
	stuck bool

	abandoned atomic.Uint64
}

// TokenStats counts the token requests of a client with Credentials
// given up on because they had not returned 30 seconds after they began
// (an HTTPClient whose transport does not end with the request's context).
type TokenStats struct {
	// AbandonedFetches is 1 while such a request has not returned, 0
	// otherwise: no other token request is made until it has, and a call
	// that needs a new token fails at once (ErrTokenFetchRunning).
	// AbandonedFetchesTotal counts every request given up on.
	AbandonedFetches, AbandonedFetchesTotal uint64
}

// ErrTokenFetchRunning is the error of a call that needs a new token while
// a token request that was given up on has not returned (see TokenStats).
var ErrTokenFetchRunning = errors.New("client: no token request made: an earlier one that did not return within 30 seconds still runs")

// tokenStats returns the TokenStats of the core's token source.
func (c *core) tokenStats() TokenStats {
	src, ok := c.tokens.(*credentialSource)
	if !ok {
		return TokenStats{}
	}
	src.mu.Lock()
	defer src.mu.Unlock()
	st := TokenStats{AbandonedFetchesTotal: src.abandoned.Load()}
	if src.stuck {
		st.AbandonedFetches = 1
	}
	return st
}

// TokenStats returns the counts of the token requests of the client's
// Credentials; zero without Credentials.
func (c *VEN) TokenStats() TokenStats { return c.core.tokenStats() }

// TokenStats returns the counts of the token requests of the client's
// Credentials; zero without Credentials.
func (c *BL) TokenStats() TokenStats { return c.core.tokenStats() }

// Token returns the bearer token the client sends with its requests: the
// one it holds, or a new one from its Credentials when it holds none or the
// one it holds is about to expire, as a request would get it. A
// notification binding that authenticates with the client's own token takes
// it from here: an MQTT broker whose authentication is
// openadr.MQTTBearerToken, with the client as the Tokens of mqtt.Broker. It
// fails with an error that matches openadr.ErrConfiguration when the client
// has neither Credentials nor Tokens.
func (c *VEN) Token(ctx context.Context) (string, error) { return c.core.token(ctx) }

// Token returns the bearer token the client sends with its requests, as
// Token of VEN does.
func (c *BL) Token(ctx context.Context) (string, error) { return c.core.token(ctx) }

func (c *core) token(ctx context.Context) (string, error) {
	if c.tokens == nil {
		return "", fmt.Errorf("%w: the client has neither Credentials nor Tokens", openadr.ErrConfiguration)
	}
	return c.tokens.Token(ctx)
}

// tokenFetch is one request for a token, shared by the callers that wait
// for it. token and err are set before done is closed.
type tokenFetch struct {
	done  chan struct{}
	token string
	err   error
}

// tokenFetchTimeout bounds one fetch of a token (discovery and the token
// request), whatever the contexts of the callers waiting for it: it is
// not tied to any one of them, so that a caller that gives up does not
// fail the others.
const tokenFetchTimeout = 30 * time.Second

func newCredentialSource(creds Credentials, c *core) (*credentialSource, error) {
	if creds.ClientID == "" || creds.ClientSecret == "" {
		return nil, errors.New("client: Credentials need a ClientID and a ClientSecret")
	}
	if creds.TokenURL != "" {
		if u, err := url.Parse(creds.TokenURL); err != nil || !u.IsAbs() {
			return nil, fmt.Errorf("client: Credentials.TokenURL %q is not an absolute URL", creds.TokenURL)
		}
	}
	tokenURL := creds.TokenURL
	if tokenURL == "" {
		tokenURL = c.defaultTokenURL()
	}
	return &credentialSource{creds: creds, core: c, tokenURL: tokenURL}, nil
}

// expirySlack is how long before its expiry a token stops being used, so
// that it does not expire on the way to the VTN.
const expirySlack = 10 * time.Second

// maxTokenLifetime is the longest a token is kept without the VTN
// rejecting it. An expires_in beyond it, which a Duration may not even
// hold, is taken as this.
const maxTokenLifetime = 100 * 365 * 24 * time.Hour

// tokenLifetime is how long a token that expires in the given number of
// seconds is used: until expirySlack before it expires.
func tokenLifetime(expiresIn float64) time.Duration {
	life := maxTokenLifetime
	if expiresIn < maxTokenLifetime.Seconds() {
		life = time.Duration(expiresIn * float64(time.Second))
	}
	return life - expirySlack
}

// expiresIn is the expires_in of a token response: a number (RFC 6749
// section 5.1), or a string of digits, as some identity providers send it.
type expiresIn float64

func (e *expiresIn) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		if s == "" || strings.Trim(s, "0123456789") != "" {
			return fmt.Errorf("expires_in %q is not a number of seconds", s)
		}
		b = []byte(s)
	}
	return json.Unmarshal(b, (*float64)(e))
}

func (s *credentialSource) Token(ctx context.Context) (string, error) {
	s.mu.Lock()
	if s.token != "" && (s.expires.IsZero() || time.Now().Before(s.expires)) {
		token := s.token
		s.mu.Unlock()
		return token, nil
	}
	f := s.fetching
	if f == nil && s.stuck {
		s.mu.Unlock()
		return "", ErrTokenFetchRunning
	}
	if f == nil {
		f = &tokenFetch{done: make(chan struct{})}
		s.fetching = f
		go s.run(context.WithoutCancel(ctx), f)
	}
	s.mu.Unlock()
	select {
	case <-f.done:
		return f.token, f.err
	case <-ctx.Done():
		return "", transportError(ctx, ctx.Err())
	}
}

// run makes the fetch f on a goroutine of its own and hands its outcome
// to everyone waiting for it, within tokenFetchTimeout. A transport of the
// application that panics or calls runtime.Goexit fails the fetch, and the
// next caller fetches again. One that has not returned by then is given up
// and counted: the fetch fails, what it returns later is discarded, and
// no other fetch is made until it has returned.
func (s *credentialSource) run(ctx context.Context, f *tokenFetch) {
	ctx, cancel := context.WithTimeout(ctx, tokenFetchTimeout)
	defer cancel()
	s.mu.Lock()
	tokenURL := s.tokenURL
	s.mu.Unlock()
	type answer struct {
		token, discovered string
		expires           time.Time
		err               error
	}
	// 0: running, 1: returned, 2: abandoned.
	var state atomic.Int32
	a, fail, ok := guard.Within(ctx, "Config.HTTPClient", func() answer {
		defer func() {
			if !state.CompareAndSwap(0, 1) {
				s.mu.Lock()
				s.stuck = false
				s.mu.Unlock()
			}
		}()
		var a answer
		a.token, a.expires, a.discovered, a.err = s.fetch(ctx, tokenURL)
		return a
	})
	token, expires, discovered, err := a.token, a.expires, a.discovered, a.err
	switch {
	case fail != nil:
		err = fmt.Errorf("client: the token request did not return normally: %v", fail.Value())
	case !ok:
		err = fmt.Errorf("client: the token request did not return within %v: %w", tokenFetchTimeout, context.DeadlineExceeded)
		s.mu.Lock()
		if state.CompareAndSwap(0, 2) {
			s.stuck = true
			s.abandoned.Add(1)
		}
		s.mu.Unlock()
	}
	s.mu.Lock()
	if discovered != "" {
		s.tokenURL = discovered
	}
	if err == nil {
		s.token, s.expires = token, expires
	}
	s.fetching = nil
	s.mu.Unlock()
	f.token, f.err = token, err
	close(f.done)
}

// fetch discovers the token endpoint when tokenURL is empty, and asks it
// for a token. discovered is the endpoint it discovered, if it did.
func (s *credentialSource) fetch(ctx context.Context, tokenURL string) (token string, expires time.Time, discovered string, err error) {
	if tokenURL == "" {
		if discovered, err = s.discover(ctx); err != nil {
			return "", time.Time{}, "", err
		}
		tokenURL = discovered
	}

	form := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {s.creds.ClientID},
		"client_secret": {s.creds.ClientSecret},
	}
	if len(s.creds.Scopes) > 0 {
		form.Set("scope", strings.Join(s.creds.Scopes, " "))
	}
	body, status, _, err := s.core.roundTrip(ctx, http.MethodPost, tokenURL, "", "application/x-www-form-urlencoded", []byte(form.Encode()))
	if err != nil {
		return "", time.Time{}, discovered, err
	}
	var resp struct {
		AccessToken      string    `json:"access_token"`
		TokenType        string    `json:"token_type"`
		ExpiresIn        expiresIn `json:"expires_in"`
		Error            string    `json:"error"`
		ErrorDescription string    `json:"error_description"`
	}
	// The body of an error response is not always JSON; the status decides.
	decodeErr := json.Unmarshal(body, &resp)
	if status != http.StatusOK {
		return "", time.Time{}, discovered, &TokenError{StatusCode: status, Code: resp.Error, Description: resp.ErrorDescription}
	}
	if decodeErr != nil || resp.AccessToken == "" {
		return "", time.Time{}, discovered, fmt.Errorf("%w: the token endpoint answered 200 without an access_token", openadr.ErrProtocol)
	}
	if !strings.EqualFold(resp.TokenType, "Bearer") {
		return "", time.Time{}, discovered, fmt.Errorf("%w: the token endpoint issued a %q token, not a bearer token", openadr.ErrProtocol, resp.TokenType)
	}
	if resp.ExpiresIn > 0 {
		expires = time.Now().Add(tokenLifetime(float64(resp.ExpiresIn)))
	}
	return resp.AccessToken, expires, discovered, nil
}

// Invalidate drops the cached token if it is the one the VTN rejected.
func (s *credentialSource) Invalidate(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.token == token {
		s.token = ""
	}
}

// discover asks the VTN for its token endpoint.
func (s *credentialSource) discover(ctx context.Context) (string, error) {
	c := s.core
	body, status, header, err := c.roundTrip(ctx, http.MethodGet, c.url("auth/server", nil), "", "", nil)
	if err != nil {
		return "", err
	}
	if status != http.StatusOK {
		apiErr := &openadr.Error{Method: http.MethodGet, Path: "/auth/server", StatusCode: status, RetryAfter: parseRetryAfter(header, time.Now())}
		if p, err := c.codec.UnmarshalProblem(body); err == nil {
			apiErr.Problem = p
		}
		return "", fmt.Errorf("openadr: discovering the token endpoint: %w", apiErr)
	}
	tokenURL, err := c.codec.UnmarshalAuthServer(body)
	if err != nil {
		return "", fmt.Errorf("%w: discovering the token endpoint: %w", openadr.ErrProtocol, err)
	}
	// The VTN may name its own endpoint relative to the API.
	ref, err := url.Parse(tokenURL)
	if err != nil {
		return "", fmt.Errorf("openadr: discovering the token endpoint: %w", err)
	}
	resolved := c.base.ResolveReference(ref)
	// The client secret goes to this URL: do not let a VTN reached over
	// TLS send it somewhere in the clear.
	if c.base.Scheme == "https" && resolved.Scheme != "https" {
		return "", fmt.Errorf("%w: discovering the token endpoint: the VTN named %q, which is not https", openadr.ErrProtocol, tokenURL)
	}
	return resolved.String(), nil
}
