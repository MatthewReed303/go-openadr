// SPDX-License-Identifier: MIT

// Package client holds the two clients of a VTN: VEN, for a virtual end
// node, and BL, for the Business Logic of a utility or aggregator. Both
// speak OpenADR 3.1.0 over HTTP, or 3.0.1 with Config.Version, and differ
// only in the operations they offer, which follow the scopes the
// specification gives each role.
//
// A client is safe for concurrent use. Its methods take a context that
// bounds the whole call, including a token request it may have to make
// first.
//
// Failures reported by the VTN are returned as *openadr.Error and match the
// sentinels of package openadr, such as openadr.ErrNotFound, with errors.Is.
// An object that does not satisfy the schema is rejected before any request
// is sent, with an *openadr.ValidationError.
package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/guard"
	"github.com/otfabric/go-openadr/internal/tlssession"
	"github.com/otfabric/go-openadr/internal/wire"
	"github.com/otfabric/go-openadr/internal/wire/codecs"
)

// Config configures a client.
type Config struct {
	// BaseURL is the URL of the VTN's API, the one the paths of the
	// specification, such as /programs, are appended to. Required.
	BaseURL string
	// Version is the revision of OpenADR the VTN speaks: openadr.Version310
	// (the default when empty) or openadr.Version301. See
	// openadr.Version301 for what a 3.0.1 client does differently.
	Version openadr.Version
	// HTTPClient makes the requests; it is where TLS, proxies and timeouts
	// are configured. When nil, a client with a 30 second timeout is used.
	// A client without a CheckRedirect of its own follows a redirect only
	// to the scheme, host and port the request went to: elsewhere the
	// bearer token, or the client secret of a token request, would follow
	// it. A redirect it does not follow is answered as the status it is.
	HTTPClient *http.Client
	// Credentials authenticate with the OAuth2 client-credentials flow.
	Credentials *Credentials
	// Tokens supplies bearer tokens some other way. Set at most one of
	// Credentials and Tokens; with neither, requests carry no token, which
	// only a VTN that does not authenticate will accept.
	Tokens TokenSource
	// UserAgent is sent with every request when not empty.
	UserAgent string
	// MaxResponseBytes limits the size of a response body; 16 MiB when zero.
	MaxResponseBytes int64
	// RetryPolicy decides whether a call that failed in a way another
	// attempt can cure is tried again, and after how long: see
	// RetryPolicy for which failures those are. When nil, nothing is
	// retried (NoRetry); ExponentialBackoff is the usual choice.
	RetryPolicy RetryPolicy
	// RetryCreates lets the policy also retry a create whose fate is not
	// known: the connection was lost, or a gateway got no answer. The VTN
	// may then have created the object, and the second attempt may create
	// it again, or be answered with openadr.ErrConflict where names are
	// unique. Without it such a create is returned to the caller, who can
	// look before trying again.
	RetryCreates bool
	// Metrics receives a callback for every call; see Metrics. Nil
	// disables them.
	Metrics Metrics
	// Logger receives what a client does beside what it returns: at debug
	// level every call, with its operation, duration and outcome; at info
	// level a token that was renewed because the VTN refused the old one;
	// at warn level every retry. Never bodies, tokens or secrets. Nil
	// disables logging. At error level it also receives "openadr: callback
	// did not return normally", with the fields callback, value and stack,
	// for a Metrics callback that did not return normally; the call goes
	// on as if it had returned. A handler of the Logger that does not
	// return normally loses that entry.
	Logger *slog.Logger
}

// core is what VEN and BL share: the HTTP exchange with the VTN.
type core struct {
	base    *url.URL
	hc      *http.Client
	tokens  TokenSource
	ua      string
	maxBody int64
	codec   *wire.Codec

	retry        RetryPolicy
	retryCreates bool
	metrics      Metrics
	attempts     AttemptMetrics
	logger       guard.Logger
	// puts keeps the code of the TLS configuration of a notification
	// stream off the goroutine that reads it (see streamClient).
	puts *tlssession.Puts
}

func newCore(cfg Config) (*core, error) {
	if cfg.BaseURL == "" {
		return nil, errors.New("client: Config.BaseURL is required")
	}
	base, err := url.Parse(cfg.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("client: Config.BaseURL: %w", err)
	}
	if base.Scheme != "http" && base.Scheme != "https" || base.Host == "" {
		return nil, fmt.Errorf("client: Config.BaseURL %q is not an absolute http or https URL", cfg.BaseURL)
	}
	if cfg.Credentials != nil && cfg.Tokens != nil {
		return nil, errors.New("client: set Config.Credentials or Config.Tokens, not both")
	}
	codec, err := codecs.For(cfg.Version)
	if err != nil {
		return nil, fmt.Errorf("client: Config.Version: %w", err)
	}
	// Paths are appended to the base, so it must end in a slash for
	// relative resolution to keep its last segment.
	base.Path = strings.TrimSuffix(base.Path, "/") + "/"
	base.RawQuery, base.Fragment = "", ""

	c := &core{
		base:    base,
		hc:      cfg.HTTPClient,
		tokens:  cfg.Tokens,
		ua:      cfg.UserAgent,
		maxBody: cfg.MaxResponseBytes,
		codec:   codec,

		retry:        cfg.RetryPolicy,
		retryCreates: cfg.RetryCreates,
		metrics:      cfg.Metrics,
		logger:       guard.NewLogger(cfg.Logger, "openadr"),
	}
	c.puts = tlssession.New(c.logger)
	if c.retry == nil {
		c.retry = NoRetry()
	}
	c.attempts, _ = cfg.Metrics.(AttemptMetrics)
	if c.hc == nil {
		c.hc = &http.Client{Timeout: 30 * time.Second}
	}
	if c.hc.CheckRedirect == nil {
		// A copy: the caller's client may serve others too.
		copied := *c.hc
		copied.CheckRedirect = sameOrigin
		c.hc = &copied
	}
	if c.maxBody <= 0 {
		c.maxBody = 16 << 20
	}
	if cfg.Credentials != nil {
		src, err := newCredentialSource(*cfg.Credentials, c)
		if err != nil {
			return nil, err
		}
		c.tokens = src
	}
	return c, nil
}

// maxRedirects is how many redirects a request follows, as many as the
// default of net/http.
const maxRedirects = 10

// sameOrigin is the redirect policy of a client that was not given one: a
// redirect is followed within the origin of the first request only. Go
// drops the Authorization header on a redirect to another host name, but
// not to another port or from https to http, and it sends the body of a
// POST again on a 307 or 308 wherever it leads: the client secret of a
// token request with it.
func sameOrigin(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return fmt.Errorf("openadr: stopped after %d redirects", maxRedirects)
	}
	first := via[0].URL
	if !strings.EqualFold(req.URL.Scheme, first.Scheme) || !strings.EqualFold(req.URL.Host, first.Host) {
		return http.ErrUseLastResponse
	}
	return nil
}

// url returns the URL of an API path such as "programs/abc".
func (c *core) url(path string, query url.Values) string {
	u := *c.base
	u.Path += path
	u.RawQuery = query.Encode()
	return u.String()
}

// opName names an API call for metrics and logs: the method and the path
// as the specification writes it, with {id} where an ID stands.
func opName(method, path string) string {
	segments := strings.Split(path, "/")
	for i, segment := range segments {
		switch segment {
		case "programs", "events", "reports", "vens", "resources", "subscriptions", "resource_groups",
			"notifiers", "mqtt", "topics", "ws", "auth", "server":
		default:
			segments[i] = "{id}"
		}
	}
	return method + " /" + strings.Join(segments, "/")
}

// do performs one API call and returns the body of a 2xx response. It is
// where a call is counted, logged and, by the policy, tried again.
func (c *core) do(ctx context.Context, method, path string, query url.Values, body []byte) ([]byte, error) {
	var out []byte
	err := c.call(ctx, opName(method, path), method, func() (err error) {
		out, err = c.once(ctx, method, path, query, body)
		return err
	})
	return out, err
}

// call runs the attempts of one call, as the retry policy has it, and
// reports the call to the metrics and the log.
func (c *core) call(ctx context.Context, op, method string, attempt func() error) error {
	start := time.Now()
	c.metric("Metrics.OnRequest", func(m Metrics) { m.OnRequest(op) })
	var (
		err error
		n   int
	)
attempts:
	for n = 1; ; n++ {
		began := time.Now()
		err = attempt()
		if c.attempts != nil {
			c.logger.Call("AttemptMetrics.OnAttempt", func() { c.attempts.OnAttempt(op, n, time.Since(began), err) })
		}
		if err == nil || !retryable(method, err, c.retryCreates) {
			break
		}
		again, wait := c.retry.ShouldRetry(n, err)
		if !again {
			break
		}
		// The VTN's own word on when to come back counts for more.
		wait = max(wait, retryAfter(err))
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < wait {
			// The call would run out of time while it waits: it fails
			// now as it would then, without keeping the caller.
			break
		}
		c.logger.Log(ctx, slog.LevelWarn, "openadr: retrying", slog.String("op", op), slog.Int("attempt", n), slog.Duration("wait", wait), slog.Any("error", err))
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			// The caller is told why the call failed, not that it
			// stopped waiting to try again.
			timer.Stop()
			break attempts
		}
	}
	duration := time.Since(start)
	switch {
	case err == nil:
		c.metric("Metrics.OnResponse", func(m Metrics) { m.OnResponse(op, duration) })
	case errors.Is(err, openadr.ErrTimeout):
		c.metric("Metrics.OnTimeout", func(m Metrics) { m.OnTimeout(op, duration) })
	default:
		c.metric("Metrics.OnError", func(m Metrics) { m.OnError(op, duration, err) })
	}
	if c.logger.Enabled(ctx, slog.LevelDebug) {
		attrs := []any{slog.String("op", op), slog.Duration("duration", duration)}
		if err != nil {
			attrs = append(attrs, slog.Any("error", err))
		}
		c.logger.Log(ctx, slog.LevelDebug, "openadr: call", attrs...)
	}
	return err
}

// metric calls a callback of the Metrics, when there are any.
func (c *core) metric(callback string, f func(Metrics)) {
	if c.metrics != nil {
		c.logger.Call(callback, func() { f(c.metrics) })
	}
}

// once sends a request and returns the body of a 2xx response. A 401 is
// answered once with a fresh token: the VTN did not act on the request,
// and the usual cause is a token that expired or was revoked early.
func (c *core) once(ctx context.Context, method, path string, query url.Values, body []byte) ([]byte, error) {
	for attempt := 0; ; attempt++ {
		token := ""
		if c.tokens != nil {
			var err error
			if token, err = c.tokens.Token(ctx); err != nil {
				return nil, fmt.Errorf("%w: obtaining a token: %w", errNotSent, err)
			}
		}
		respBody, status, header, err := c.roundTrip(ctx, method, c.url(path, query), token, "application/json", body)
		if err != nil {
			return nil, err
		}
		if status >= 200 && status < 300 {
			return respBody, nil
		}
		if status == http.StatusUnauthorized && attempt == 0 && token != "" {
			if inv, ok := c.tokens.(interface{ Invalidate(token string) }); ok {
				inv.Invalidate(token)
				c.logger.Log(ctx, slog.LevelInfo, "openadr: the VTN refused the token; asking for a new one", slog.String("op", opName(method, path)))
				continue
			}
		}
		apiErr := &openadr.Error{Method: method, Path: "/" + path, StatusCode: status, RetryAfter: parseRetryAfter(header, time.Now())}
		if p, err := c.codec.UnmarshalProblem(respBody); err == nil {
			apiErr.Problem = p
		}
		return nil, apiErr
	}
}

// transportError says what kind of failure the lack of an answer is.
func transportError(ctx context.Context, err error) error {
	var timeout net.Error
	switch {
	case errors.Is(err, context.Canceled) && ctx.Err() != nil:
		return err
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
		return fmt.Errorf("%w: %w", openadr.ErrTimeout, err)
	}
	return err
}

// roundTrip sends one HTTP request and reads the whole response.
func (c *core) roundTrip(ctx context.Context, method, target, token, contentType string, body []byte) ([]byte, int, http.Header, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return nil, 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", contentType)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if c.ua != "" {
		req.Header.Set("User-Agent", c.ua)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, 0, nil, transportError(ctx, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBody+1))
	if err != nil {
		// The answer broke off: as much a failure of the transport as a
		// connection that was never made, except that the VTN acted.
		return nil, 0, nil, transportError(ctx, fmt.Errorf("openadr: reading the response to %s %s: %w", method, req.URL.Path, err))
	}
	if int64(len(respBody)) > c.maxBody {
		return nil, 0, nil, fmt.Errorf("%w: the response to %s %s exceeds %d bytes", openadr.ErrProtocol, method, req.URL.Path, c.maxBody)
	}
	return respBody, resp.StatusCode, resp.Header, nil
}

// --- typed operations

func objectPath(collection, id string) (string, error) {
	if !openadr.ValidID(id) {
		return "", &openadr.ValidationError{Field: "id", Reason: fmt.Sprintf("%q is not an object ID", id)}
	}
	return collection + "/" + id, nil
}

func decodeObject[T any](oc wire.ObjectCodec[T], body []byte, err error) (T, error) {
	var zero T
	if err != nil {
		return zero, err
	}
	v, _, err := oc.Unmarshal(body)
	if err != nil {
		return zero, fmt.Errorf("%w: decoding the response: %w", openadr.ErrProtocol, err)
	}
	return v, nil
}

func getObject[T any](ctx context.Context, c *core, oc wire.ObjectCodec[T], collection, id string) (T, error) {
	path, err := objectPath(collection, id)
	if err != nil {
		var zero T
		return zero, err
	}
	body, err := c.do(ctx, http.MethodGet, path, nil, nil)
	return decodeObject(oc, body, err)
}

func deleteObject[T any](ctx context.Context, c *core, oc wire.ObjectCodec[T], collection, id string) (T, error) {
	path, err := objectPath(collection, id)
	if err != nil {
		var zero T
		return zero, err
	}
	body, err := c.do(ctx, http.MethodDelete, path, nil, nil)
	return decodeObject(oc, body, err)
}

// sendObject creates v, or with an id replaces the object that has it.
func sendObject[T interface{ Validate() error }](ctx context.Context, c *core, oc wire.ObjectCodec[T], collection, id string, v T, form wire.Form) (T, error) {
	var zero T
	method, path := http.MethodPost, collection
	if id != "" {
		var err error
		if path, err = objectPath(collection, id); err != nil {
			return zero, err
		}
		method = http.MethodPut
	}
	if err := v.Validate(); err != nil {
		return zero, err
	}
	reqBody, err := oc.Marshal(v, form)
	if err != nil {
		return zero, err
	}
	body, err := c.do(ctx, method, path, nil, reqBody)
	return decodeObject(oc, body, err)
}

func listObjects[T any](ctx context.Context, c *core, oc wire.ObjectCodec[T], collection string, q query) ([]T, error) {
	values, err := q.values(c.codec.Version)
	if err != nil {
		return nil, err
	}
	body, err := c.do(ctx, http.MethodGet, collection, values, nil)
	if err != nil {
		return nil, err
	}
	vs, err := oc.UnmarshalList(body)
	if err != nil {
		return nil, fmt.Errorf("%w: decoding the response: %w", openadr.ErrProtocol, err)
	}
	return vs, nil
}

// --- queries

// Page selects a part of a search result. The zero Page asks for the
// beginning of the result in the page size the VTN chooses; a VTN returns
// at most 50 objects per request.
type Page struct {
	// Skip is the number of objects to skip.
	Skip int
	// Limit is the maximum number of objects to return; 0 leaves it to the VTN.
	Limit int
}

type params struct{ url.Values }

func newParams(p Page) params {
	q := params{url.Values{}}
	if p.Skip > 0 {
		q.Set("skip", strconv.Itoa(p.Skip))
	}
	if p.Limit > 0 {
		q.Set("limit", strconv.Itoa(p.Limit))
	}
	return q
}

func (q params) str(name, value string) params {
	if value != "" {
		q.Set(name, value)
	}
	return q
}

func (q params) list(name string, values []string) params {
	for _, v := range values {
		q.Add(name, v)
	}
	return q
}

// query is a search's filters, as one revision writes them.
type query interface {
	values(v openadr.Version) (url.Values, error)
}

// targets writes a filter on targets: targets=... in 3.1.0, and in 3.0.1
// targetType=...&targetValues=..., which needs a type.
func (q params) targets(v openadr.Version, typ string, targets []string) error {
	if v == openadr.Version301 {
		if len(targets) > 0 && typ == "" {
			return &openadr.ValidationError{Field: "TargetType", Reason: "is required by OpenADR 3.0.1 to search by targets"}
		}
		if len(targets) > 0 {
			q.Set("targetType", typ)
			q.list("targetValues", targets)
		}
		return nil
	}
	if typ != "" {
		return &openadr.ValidationError{Field: "TargetType", Reason: "is of OpenADR 3.0.1; 3.1.0 targets have no type"}
	}
	q.list("targets", targets)
	return nil
}

// ProgramQuery filters a search for programs.
type ProgramQuery struct {
	// Targets selects programs that have one of these targets. A VEN has to
	// name the targets it was granted to see the programs that carry them.
	Targets []string
	// TargetType is the type of Targets, which OpenADR 3.0.1 requires
	// (such as "GROUP") and 3.1.0 does not have.
	TargetType string
	Page
}

func (q ProgramQuery) values(v openadr.Version) (url.Values, error) {
	p := newParams(q.Page)
	err := p.targets(v, q.TargetType, q.Targets)
	return p.Values, err
}

// EventQuery filters a search for events.
type EventQuery struct {
	ProgramID string
	// Targets and TargetType work as in ProgramQuery.
	Targets    []string
	TargetType string
	// ActiveOnly leaves out events that have transpired. OpenADR 3.0.1
	// does not have it.
	ActiveOnly bool
	Page
}

func (q EventQuery) values(v openadr.Version) (url.Values, error) {
	p := newParams(q.Page).str("programID", q.ProgramID)
	if err := p.targets(v, q.TargetType, q.Targets); err != nil {
		return nil, err
	}
	if q.ActiveOnly {
		if v == openadr.Version301 {
			return nil, &openadr.ValidationError{Field: "ActiveOnly", Reason: "is of OpenADR 3.1.0; 3.0.1 cannot search for active events"}
		}
		p.Set("active", "true")
	}
	return p.Values, nil
}

// ReportQuery filters a search for reports.
type ReportQuery struct {
	ProgramID  string
	EventID    string
	ClientName string
	Page
}

func (q ReportQuery) values(openadr.Version) (url.Values, error) {
	return newParams(q.Page).str("programID", q.ProgramID).str("eventID", q.EventID).str("clientName", q.ClientName).Values, nil
}

// VENQuery filters a search for VENs.
type VENQuery struct {
	Name string
	// Targets and TargetType work as in ProgramQuery.
	Targets    []string
	TargetType string
	Page
}

func (q VENQuery) values(v openadr.Version) (url.Values, error) {
	p := newParams(q.Page).str("venName", q.Name)
	err := p.targets(v, q.TargetType, q.Targets)
	return p.Values, err
}

// ResourceQuery filters a search for resources.
type ResourceQuery struct {
	Name string
	// VENID selects the resources of one VEN. OpenADR 3.0.1 requires it:
	// its resources are reached through their VEN.
	VENID string
	// Targets and TargetType work as in ProgramQuery.
	Targets    []string
	TargetType string
	Page
}

func (q ResourceQuery) values(v openadr.Version) (url.Values, error) {
	p := newParams(q.Page).str("resourceName", q.Name)
	if v != openadr.Version301 {
		// In 3.0.1 the VEN is in the path.
		p.str("venID", q.VENID)
	}
	err := p.targets(v, q.TargetType, q.Targets)
	return p.Values, err
}

// ResourceGroupQuery filters a search for resource groups.
type ResourceGroupQuery struct {
	Name    string
	Targets []string
	Page
}

func (q ResourceGroupQuery) values(openadr.Version) (url.Values, error) {
	return newParams(q.Page).str("resourceGroupName", q.Name).list("targets", q.Targets).Values, nil
}

// SubscriptionQuery filters a search for subscriptions.
type SubscriptionQuery struct {
	ProgramID  string
	ClientName string
	// Objects selects subscriptions to any of these kinds of object.
	Objects []openadr.ObjectType
	Page
}

func (q SubscriptionQuery) values(openadr.Version) (url.Values, error) {
	p := newParams(q.Page).str("programID", q.ProgramID).str("clientName", q.ClientName)
	for _, o := range q.Objects {
		p.Add("objects", string(o))
	}
	return p.Values, nil
}

// TopicSet names a set of objects whose MQTT topics a VTN can be asked for.
// The functions below return the twelve sets OpenADR 3.1.0 defines.
type TopicSet struct {
	path string
	id   string
}

// Topics of every object of a kind. A VTN gives them to Business Logic.

// AllPrograms is every program.
func AllPrograms() TopicSet { return TopicSet{path: "programs"} }

// AllEvents is every event.
func AllEvents() TopicSet { return TopicSet{path: "events"} }

// AllReports is every report.
func AllReports() TopicSet { return TopicSet{path: "reports"} }

// AllSubscriptions is every subscription.
func AllSubscriptions() TopicSet { return TopicSet{path: "subscriptions"} }

// AllVENs is every ven.
func AllVENs() TopicSet { return TopicSet{path: "vens"} }

// AllResources is every resource.
func AllResources() TopicSet { return TopicSet{path: "resources"} }

// OneProgram is the program with the given ID.
func OneProgram(programID string) TopicSet { return TopicSet{path: "programs/%s", id: programID} }

// EventsOfProgram is the events of the program with the given ID.
func EventsOfProgram(programID string) TopicSet {
	return TopicSet{path: "programs/%s/events", id: programID}
}

// Topics of one ven. A VTN gives them to the VEN the ven object belongs to.

// OneVEN is the ven object with the given ID.
func OneVEN(venID string) TopicSet { return TopicSet{path: "vens/%s", id: venID} }

// EventsForVEN is the events the VEN may see.
func EventsForVEN(venID string) TopicSet { return TopicSet{path: "vens/%s/events", id: venID} }

// ProgramsForVEN is the programs the VEN may see.
func ProgramsForVEN(venID string) TopicSet { return TopicSet{path: "vens/%s/programs", id: venID} }

// ResourcesOfVEN is the resources of the ven.
func ResourcesOfVEN(venID string) TopicSet { return TopicSet{path: "vens/%s/resources", id: venID} }

func (c *core) notifiers(ctx context.Context) (openadr.Notifiers, error) {
	if err := c.only310("GET /notifiers"); err != nil {
		return openadr.Notifiers{}, err
	}
	body, err := c.do(ctx, http.MethodGet, "notifiers", nil, nil)
	if err != nil {
		return openadr.Notifiers{}, err
	}
	n, err := c.codec.UnmarshalNotifiers(body)
	if err != nil {
		return openadr.Notifiers{}, fmt.Errorf("%w: decoding the response: %w", openadr.ErrProtocol, err)
	}
	return n, nil
}

func (c *core) topics(ctx context.Context, of TopicSet) (openadr.Topics, error) {
	if err := c.only310("MQTT"); err != nil {
		return openadr.Topics{}, err
	}
	path := of.path
	if path == "" {
		return openadr.Topics{}, &openadr.ValidationError{Field: "of", Reason: "is the zero TopicSet"}
	}
	if strings.Contains(path, "%s") {
		if !openadr.ValidID(of.id) {
			return openadr.Topics{}, &openadr.ValidationError{Field: "id", Reason: fmt.Sprintf("%q is not an object ID", of.id)}
		}
		path = fmt.Sprintf(path, of.id)
	}
	body, err := c.do(ctx, http.MethodGet, "notifiers/mqtt/topics/"+path, nil, nil)
	if err != nil {
		return openadr.Topics{}, err
	}
	t, err := c.codec.UnmarshalTopics(body)
	if err != nil {
		return openadr.Topics{}, fmt.Errorf("%w: decoding the response: %w", openadr.ErrProtocol, err)
	}
	return t, nil
}
