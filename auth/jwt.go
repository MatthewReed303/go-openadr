// SPDX-License-Identifier: MIT

package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math/big"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/guard"
)

// JWTConfig configures a JWTValidator.
type JWTConfig struct {
	// Keys are keys to verify signatures with. See JWTKey.
	Keys []JWTKey
	// JWKSURL is where the identity provider publishes its signing keys as a
	// JSON Web Key Set (RFC 7517). Its keys are used in addition to Keys,
	// and fetched again when a token names a key that is not known.
	JWKSURL string
	// HTTPClient fetches the key set; a client with a 10 second timeout
	// when nil. A fetch is given up when it has not returned within the
	// client's Timeout (10 seconds when it has none, at most a minute),
	// whether or not its transport ends the request then: the validations
	// that wait for it go on with the keys known, and no other fetch is
	// made until it has returned (see JWTValidator.Stats).
	HTTPClient *http.Client

	// Issuer, when set, is the iss a token must have.
	Issuer string
	// Audiences, when set, are the audiences this VTN answers to: the aud
	// of a token must name one of them. Set it whenever the identity
	// provider issues tokens for other services too.
	Audiences []string
	// ClientIDClaim names the claim that identifies the client. When empty,
	// the first of client_id, azp and sub that the token has.
	ClientIDClaim string
	// ScopeClaim names the claim that holds the scopes: a string of scopes
	// separated by spaces, or an array of them. When empty, scope, then scp.
	ScopeClaim string
	// Leeway is how far the clock of the issuer may differ; none when zero.
	Leeway time.Duration
	// Now replaces the clock, for tests.
	Now func() time.Time
}

// JWTKey is a key to verify token signatures with.
type JWTKey struct {
	// ID is the kid of the tokens the key signs. A key without an ID is
	// tried for tokens without a kid, and for every token when it is the
	// only key.
	ID string
	// Key is an *rsa.PublicKey, an *ecdsa.PublicKey, an ed25519.PublicKey,
	// or a []byte holding the secret of an HMAC.
	//
	// The kind of key decides which algorithms it verifies: a public key is
	// never used as an HMAC secret, whatever the token claims.
	Key any
}

// JWTValidator is a Validator for bearer tokens that are JSON Web Tokens
// (RFC 7519) signed by an identity provider: the usual form of an OAuth2
// access token.
//
// It verifies the signature (RS256/384/512, ES256/384/512, EdDSA with
// Ed25519, HS256/384/512), requires an expiry that has not passed, honours
// nbf, and checks iss and aud as configured. A token without a signature is
// never accepted.
//
// A JWTValidator is safe for concurrent use.
type JWTValidator struct {
	cfg JWTConfig

	mu sync.Mutex
	// fetched are the keys of the key set, by kid.
	fetched   map[string]any
	lastFetch time.Time
	// fetchErr is why the last fetch failed, while no key set was had.
	fetchErr error
	// fetching is closed when the fetch in flight ends; nil when none is.
	fetching chan struct{}
	// stuck is set while a fetch that was given up on has not returned:
	// no other fetch is made meanwhile.
	stuck bool

	// clockStuck is set while a call of JWTConfig.Now made after a fetch,
	// that was given up on, has not returned.
	clockStuck bool

	abandoned, clockAbandoned atomic.Uint64
}

// JWTStats counts the calls of the application's code a JWTValidator gave
// up waiting for, when it fetches the key set.
type JWTStats struct {
	// AbandonedFetches is 1 while a fetch of the key set that had not
	// returned within its bound (see JWTConfig.HTTPClient) has not
	// returned, 0 otherwise: no other fetch is made until it has.
	// AbandonedFetchesTotal counts every fetch given up on.
	AbandonedFetches, AbandonedFetchesTotal uint64
	// AbandonedClockCalls is 1 while a call of JWTConfig.Now made when a
	// fetch ended, that had not returned within a second, has not
	// returned, 0 otherwise: time.Now stands in for it meanwhile.
	// AbandonedClockCallsTotal counts every such call given up on.
	AbandonedClockCalls, AbandonedClockCallsTotal uint64
}

// Stats returns what the validator gave up waiting for.
func (v *JWTValidator) Stats() JWTStats {
	v.mu.Lock()
	st := JWTStats{AbandonedFetchesTotal: v.abandoned.Load(), AbandonedClockCallsTotal: v.clockAbandoned.Load()}
	if v.stuck {
		st.AbandonedFetches = 1
	}
	if v.clockStuck {
		st.AbandonedClockCalls = 1
	}
	v.mu.Unlock()
	return st
}

// maxFetchTimeout is the longest a fetch of the key set is waited for,
// whatever the timeout of JWTConfig.HTTPClient.
const maxFetchTimeout = time.Minute

// clockWait is how long the call of JWTConfig.Now made when a fetch ends is
// waited for.
const clockWait = time.Second

// defaultFetchTimeout bounds a fetch of the key set when the HTTP client
// has no timeout of its own.
var defaultFetchTimeout = 10 * time.Second

// refetchAfter is the least time between two fetches of the key set, so
// that tokens with made-up key IDs cannot be used to flood the provider.
const refetchAfter = time.Minute

// NewJWTValidator returns a validator for cfg. It does not fetch the key
// set: that happens with the first token that needs it.
func NewJWTValidator(cfg JWTConfig) (*JWTValidator, error) {
	v, err := newJWTValidator(cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", openadr.ErrConfiguration, err)
	}
	return v, nil
}

func newJWTValidator(cfg JWTConfig) (*JWTValidator, error) {
	if len(cfg.Keys) == 0 && cfg.JWKSURL == "" {
		return nil, errors.New("auth: a JWTValidator needs Keys or a JWKSURL")
	}
	for i, k := range cfg.Keys {
		// A key verify cannot use would panic in crypto, with every token
		// that names it.
		switch key := k.Key.(type) {
		case *rsa.PublicKey:
			if key == nil || key.N == nil || key.N.Sign() <= 0 || key.E < 2 {
				return nil, fmt.Errorf("auth: JWTConfig.Keys[%d]: not an RSA public key", i)
			}
		case *ecdsa.PublicKey:
			if key == nil || !validPoint(key) {
				return nil, fmt.Errorf("auth: JWTConfig.Keys[%d]: not an ECDSA public key", i)
			}
		case ed25519.PublicKey:
			if len(key) != ed25519.PublicKeySize {
				return nil, fmt.Errorf("auth: JWTConfig.Keys[%d]: an Ed25519 public key has %d bytes, not %d", i, ed25519.PublicKeySize, len(key))
			}
		case []byte:
			// RFC 7518 section 3.2: at least the size of the hash.
			if len(key) < 32 {
				return nil, fmt.Errorf("auth: JWTConfig.Keys[%d]: an HMAC secret needs at least 32 bytes", i)
			}
		default:
			return nil, fmt.Errorf("auth: JWTConfig.Keys[%d]: a %T is not a key this validator can use", i, k.Key)
		}
	}
	if cfg.JWKSURL != "" && !strings.HasPrefix(cfg.JWKSURL, "https://") && !strings.HasPrefix(cfg.JWKSURL, "http://") {
		return nil, fmt.Errorf("auth: JWTConfig.JWKSURL %q is not an http or https URL", cfg.JWKSURL)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 10 * time.Second}
	}
	return &JWTValidator{cfg: cfg}, nil
}

// validPoint reports whether key is a point on a curve that verify knows.
func validPoint(key *ecdsa.PublicKey) (ok bool) {
	// Bytes panics on a key without coordinates.
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	_, err := key.Bytes()
	return err == nil
}

var b64 = base64.RawURLEncoding

// maxRSABits bounds the RSA keys taken from a key set: verifying with a
// larger key costs much, and no provider publishes one.
const maxRSABits = 16384

// Validate implements Validator. Every way a token can be wrong is
// ErrInvalidToken; an error that is not means the key set could not be had.
func (v *JWTValidator) Validate(ctx context.Context, token string) (Identity, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return Identity{}, ErrInvalidToken
	}
	var header struct {
		Alg  string          `json:"alg"`
		Kid  string          `json:"kid"`
		Crit json.RawMessage `json:"crit"`
	}
	headerJSON, err := b64.DecodeString(parts[0])
	if err != nil || json.Unmarshal(headerJSON, &header) != nil {
		return Identity{}, ErrInvalidToken
	}
	if header.Crit != nil {
		// RFC 7515 section 4.1.11: a token that names extensions the
		// recipient must understand is refused by one that understands
		// none.
		return Identity{}, ErrInvalidToken
	}
	signature, err := b64.DecodeString(parts[2])
	if err != nil {
		return Identity{}, ErrInvalidToken
	}
	payload, err := b64.DecodeString(parts[1])
	if err != nil {
		return Identity{}, ErrInvalidToken
	}

	keys, err := v.keysFor(ctx, header.Kid)
	if err != nil {
		return Identity{}, err
	}
	signed := []byte(parts[0] + "." + parts[1])
	if !slices.ContainsFunc(keys, func(key any) bool { return verify(header.Alg, key, signed, signature) }) {
		return Identity{}, ErrInvalidToken
	}

	// Only now is anything in the payload believed.
	var claims map[string]any
	if json.Unmarshal(payload, &claims) != nil {
		return Identity{}, ErrInvalidToken
	}
	now := v.cfg.Now()
	exp, ok := numeric(claims["exp"])
	if !ok || !now.Before(exp.Add(v.cfg.Leeway)) {
		return Identity{}, ErrInvalidToken
	}
	// An nbf that is not a NumericDate (RFC 7519 section 4.1.5) cannot be
	// honoured, and is not ignored either.
	if raw, present := claims["nbf"]; present {
		if nbf, ok := numeric(raw); !ok || now.Before(nbf.Add(-v.cfg.Leeway)) {
			return Identity{}, ErrInvalidToken
		}
	}
	if v.cfg.Issuer != "" && claims["iss"] != v.cfg.Issuer {
		return Identity{}, ErrInvalidToken
	}
	if len(v.cfg.Audiences) > 0 {
		aud := stringsOf(claims["aud"], false)
		if !slices.ContainsFunc(aud, func(a string) bool { return slices.Contains(v.cfg.Audiences, a) }) {
			return Identity{}, ErrInvalidToken
		}
	}

	id := Identity{}
	for _, name := range claimNames(v.cfg.ClientIDClaim, "client_id", "azp", "sub") {
		if s, ok := claims[name].(string); ok && s != "" {
			id.ClientID = s
			break
		}
	}
	if id.ClientID == "" {
		// Without it the VTN could not tell whose objects are whose.
		return Identity{}, ErrInvalidToken
	}
	for _, name := range claimNames(v.cfg.ScopeClaim, "scope", "scp") {
		if raw, ok := claims[name]; ok {
			id.Scopes = stringsOf(raw, true)
			break
		}
	}
	return id, nil
}

func claimNames(configured string, defaults ...string) []string {
	if configured != "" {
		return []string{configured}
	}
	return defaults
}

// numeric reads a NumericDate claim.
func numeric(v any) (time.Time, bool) {
	f, ok := v.(float64)
	if !ok || f < 0 || f > 1e12 {
		return time.Time{}, false
	}
	return time.Unix(int64(f), 0), true
}

// stringsOf reads a claim that is a string or an array of strings; with
// split, a string is a list separated by spaces.
func stringsOf(v any, split bool) []string {
	switch v := v.(type) {
	case string:
		if split {
			return strings.Fields(v)
		}
		return []string{v}
	case []any:
		var out []string
		for _, item := range v {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

// verify checks a signature with one key. The algorithm has to be one that
// goes with the kind of key: this is what keeps a token "signed" with a
// public key as an HMAC secret from being accepted.
func verify(alg string, key any, signed, signature []byte) bool {
	var h crypto.Hash
	switch alg[max(len(alg)-3, 0):] {
	case "256":
		h = crypto.SHA256
	case "384":
		h = crypto.SHA384
	case "512":
		h = crypto.SHA512
	}
	digest := func() []byte {
		var w hash.Hash
		switch h {
		case crypto.SHA256:
			w = sha256.New()
		case crypto.SHA384:
			w = sha512.New384()
		default:
			w = sha512.New()
		}
		w.Write(signed)
		return w.Sum(nil)
	}
	switch key := key.(type) {
	case *rsa.PublicKey:
		if alg != "RS256" && alg != "RS384" && alg != "RS512" {
			return false
		}
		return rsa.VerifyPKCS1v15(key, h, digest(), signature) == nil
	case *ecdsa.PublicKey:
		// The curve goes with the algorithm.
		want := map[string]elliptic.Curve{"ES256": elliptic.P256(), "ES384": elliptic.P384(), "ES512": elliptic.P521()}[alg]
		size := (key.Curve.Params().BitSize + 7) / 8
		if want == nil || key.Curve != want || len(signature) != 2*size {
			return false
		}
		r, s := new(big.Int).SetBytes(signature[:size]), new(big.Int).SetBytes(signature[size:])
		return ecdsa.Verify(key, digest(), r, s)
	case ed25519.PublicKey:
		return alg == "EdDSA" && ed25519.Verify(key, signed, signature)
	case []byte:
		var mac hash.Hash
		switch alg {
		case "HS256":
			mac = hmac.New(sha256.New, key)
		case "HS384":
			mac = hmac.New(sha512.New384, key)
		case "HS512":
			mac = hmac.New(sha512.New, key)
		default:
			return false
		}
		mac.Write(signed)
		return hmac.Equal(mac.Sum(nil), signature)
	}
	return false
}

// keysFor returns the keys a token with the given kid may be signed with.
func (v *JWTValidator) keysFor(ctx context.Context, kid string) ([]any, error) {
	var keys []any
	for _, k := range v.cfg.Keys {
		if k.ID == kid || k.ID == "" && len(v.cfg.Keys) == 1 {
			keys = append(keys, k.Key)
		}
	}
	if v.cfg.JWKSURL == "" {
		return keys, nil
	}
	// The clock is the application's (JWTConfig.Now): it is read with no
	// lock held, so that one that is slow holds this validation only.
	var now time.Time
	clocked := false
	v.mu.Lock()
	for {
		_, known := v.fetched[kid]
		if known || v.fetching != nil || v.lastFetch.IsZero() || clocked {
			break
		}
		v.mu.Unlock()
		now, clocked = v.cfg.Now(), true
		v.mu.Lock()
	}
	_, known := v.fetched[kid]
	// The interval holds while the key set has never been had too:
	// otherwise every request would wait on a provider that is down.
	if !known && v.fetching == nil && !v.stuck && (v.lastFetch.IsZero() || clocked && now.Sub(v.lastFetch) >= refetchAfter) {
		v.fetching = make(chan struct{})
		// The fetch is not tied to the request that asked for it: a client
		// that goes away must not decide whether, or when, the key set is
		// had. No lock is held while it runs, so tokens with known keys do
		// not wait for it.
		go v.refresh(context.WithoutCancel(ctx), v.fetching)
	}
	wait := v.fetching
	v.mu.Unlock()
	if !known && wait != nil {
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, fmt.Errorf("auth: waiting for the key set: %w", context.Cause(ctx))
		}
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if v.fetched == nil && len(keys) == 0 && v.fetchErr != nil {
		return nil, fmt.Errorf("auth: fetching the key set: %w", v.fetchErr)
	}
	if key, ok := v.fetched[kid]; ok {
		keys = append(keys, key)
	} else if kid == "" && len(v.fetched) == 1 {
		// A provider with one key need not name it.
		for _, key := range v.fetched {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

// refresh fetches the key set once and closes done when it is had or the
// fetch failed. A fetch through an HTTPClient that panics has failed; one
// that ends the goroutine (runtime.Goexit) has failed too, and the next
// unknown key fetches again after the interval. The fetch runs on a
// goroutine of its own, and is given up when it has not returned within
// its timeout (the HTTPClient's, at most maxFetchTimeout): it has failed,
// what it returns later is discarded, and no other fetch is made until it
// has returned.
func (v *JWTValidator) refresh(ctx context.Context, done chan struct{}) {
	var fetched map[string]any
	err := errFetchNotReturned
	defer func() {
		// The clock is the application's (JWTConfig.Now): read on a
		// goroutine of its own, within clockWait, so that one that does not
		// return normally, or at all, cannot keep the fetch from ending.
		now := v.clock()
		v.mu.Lock()
		defer v.mu.Unlock()
		if err != nil {
			// Keep verifying with what is known; the provider may be back
			// by the time a new key is really needed.
			if v.fetched == nil {
				v.fetchErr = err
			}
		} else {
			v.fetched, v.fetchErr = fetched, nil
		}
		v.lastFetch = now
		v.fetching = nil
		close(done)
	}()
	timeout := v.cfg.HTTPClient.Timeout
	if timeout <= 0 {
		timeout = defaultFetchTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, min(timeout, maxFetchTimeout))
	defer cancel()
	type answer struct {
		keys map[string]any
		err  error
	}
	// 0: running, 1: returned, 2: abandoned. The state changes under
	// v.mu, so that stuck is set before the late return clears it.
	var state atomic.Int32
	a, fail, ok := guard.Within(ctx, "JWTConfig.HTTPClient", func() answer {
		defer func() {
			v.mu.Lock()
			if !state.CompareAndSwap(0, 1) {
				v.stuck = false
			}
			v.mu.Unlock()
		}()
		keys, err := v.fetch(ctx)
		return answer{keys, err}
	})
	switch {
	case fail != nil:
		fetched, err = nil, fail
	case !ok:
		fetched, err = nil, errFetchAbandoned
		// stuck is set in the same critical section as the state, so that
		// a late return, which clears it, comes after.
		v.mu.Lock()
		if state.CompareAndSwap(0, 2) {
			v.stuck = true
			v.abandoned.Add(1)
		}
		v.mu.Unlock()
	default:
		fetched, err = a.keys, a.err
	}
}

// errFetchAbandoned is the error of a fetch of the key set that did not
// return within its bound.
var errFetchAbandoned = fmt.Errorf("auth: fetching the key set did not return within its bound: %w", context.DeadlineExceeded)

// clock reads JWTConfig.Now on a goroutine of its own, within clockWait:
// time.Now when it does not return normally, or in time, and while a call
// that did not return in time still runs.
func (v *JWTValidator) clock() time.Time {
	v.mu.Lock()
	stuck := v.clockStuck
	v.mu.Unlock()
	if stuck {
		return time.Now()
	}
	ctx, cancel := context.WithTimeout(context.Background(), clockWait)
	defer cancel()
	// 0: running, 1: returned, 2: abandoned; changed under v.mu.
	var state atomic.Int32
	now, fail, ok := guard.Within(ctx, "JWTConfig.Now", func() time.Time {
		defer func() {
			v.mu.Lock()
			if !state.CompareAndSwap(0, 1) {
				v.clockStuck = false
			}
			v.mu.Unlock()
		}()
		return v.cfg.Now()
	})
	switch {
	case fail != nil:
		return time.Now()
	case !ok:
		v.mu.Lock()
		if state.CompareAndSwap(0, 2) {
			v.clockStuck = true
			v.clockAbandoned.Add(1)
		}
		v.mu.Unlock()
		return time.Now()
	}
	return now
}

// errFetchNotReturned is the error of a fetch of the key set that ended
// its goroutine.
var errFetchNotReturned = errors.New("auth: fetching the key set did not return")

// fetch reads the key set. Keys it cannot use are skipped: a provider may
// publish keys for purposes other than signing tokens.
func (v *JWTValidator) fetch(ctx context.Context) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.cfg.JWKSURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := v.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the key set answered %d", resp.StatusCode)
	}
	return parseKeySet(resp.Body)
}

// maxKeySet bounds the key set read.
const maxKeySet = 1 << 20

// parseKeySet reads a JSON Web Key Set (RFC 7517 section 5) and returns
// the keys to verify signatures with, by kid.
func parseKeySet(r io.Reader) (map[string]any, error) {
	var set struct {
		Keys []struct {
			Kty string `json:"kty"`
			Kid string `json:"kid"`
			Use string `json:"use"`
			Crv string `json:"crv"`
			N   string `json:"n"`
			E   string `json:"e"`
			X   string `json:"x"`
			Y   string `json:"y"`
		} `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(r, maxKeySet)).Decode(&set); err != nil {
		return nil, fmt.Errorf("the key set is not JSON: %w", err)
	}
	keys := map[string]any{}
	for _, k := range set.Keys {
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		num := func(s string) *big.Int {
			b, err := b64.DecodeString(s)
			if err != nil || len(b) == 0 {
				return nil
			}
			return new(big.Int).SetBytes(b)
		}
		switch k.Kty {
		case "RSA":
			n, e := num(k.N), num(k.E)
			if n == nil || e == nil || !e.IsInt64() || e.Int64() < 3 || e.Int64() > 1<<31-1 || n.BitLen() < 2048 || n.BitLen() > maxRSABits {
				continue
			}
			keys[k.Kid] = &rsa.PublicKey{N: n, E: int(e.Int64())}
		case "EC":
			curve := map[string]elliptic.Curve{"P-256": elliptic.P256(), "P-384": elliptic.P384(), "P-521": elliptic.P521()}[k.Crv]
			x, y := num(k.X), num(k.Y)
			if curve == nil || x == nil || y == nil {
				continue
			}
			size := (curve.Params().BitSize + 7) / 8
			if x.BitLen() > 8*size || y.BitLen() > 8*size {
				continue
			}
			point := append([]byte{4}, x.FillBytes(make([]byte, size))...)
			point = append(point, y.FillBytes(make([]byte, size))...)
			// Refuses a point that is not on the curve.
			key, err := ecdsa.ParseUncompressedPublicKey(curve, point)
			if err != nil {
				continue
			}
			keys[k.Kid] = key
		case "OKP":
			x, err := b64.DecodeString(k.X)
			if k.Crv != "Ed25519" || err != nil || len(x) != ed25519.PublicKeySize {
				continue
			}
			keys[k.Kid] = ed25519.PublicKey(x)
		}
		// Symmetric keys ("oct") are never taken from a URL.
	}
	if len(keys) == 0 {
		return nil, errors.New("the key set has no key to verify signatures with")
	}
	return keys, nil
}
