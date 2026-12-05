// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// gate holds up the first write it is asked about once armed: the write
// says so on entered and waits for release, whatever its context says, as
// a store does whose database waits on a lock.
type gate struct {
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func newGate() *gate { return &gate{entered: make(chan struct{}), release: make(chan struct{})} }

func (g *gate) pass() {
	if g.armed.CompareAndSwap(true, false) {
		close(g.entered)
		<-g.release
	}
}

// gatedWrites is a collection whose Create and Update go through a gate.
type gatedWrites[T, F any] struct {
	storage.Collection[T, F]
	gate *gate
}

func (c gatedWrites[T, F]) Create(ctx context.Context, v T) error {
	c.gate.pass()
	return c.Collection.Create(ctx, v)
}

func (c gatedWrites[T, F]) Update(ctx context.Context, v T) error {
	c.gate.pass()
	return c.Collection.Update(ctx, v)
}

// writeStore replaces the collections of programs, vens and
// subscriptions of a store when they are set.
type writeStore struct {
	storage.Store
	programs storage.Collection[openadr.Program, storage.ProgramFilter]
	vens     storage.Collection[openadr.VEN, storage.VENFilter]
	subs     storage.Collection[storage.SubscriptionRecord, storage.SubscriptionFilter]
}

func (s writeStore) Subscriptions() storage.Collection[storage.SubscriptionRecord, storage.SubscriptionFilter] {
	if s.subs != nil {
		return s.subs
	}
	return s.Store.Subscriptions()
}

func (s writeStore) Programs() storage.Collection[openadr.Program, storage.ProgramFilter] {
	if s.programs != nil {
		return s.programs
	}
	return s.Store.Programs()
}

func (s writeStore) VENs() storage.Collection[openadr.VEN, storage.VENFilter] {
	if s.vens != nil {
		return s.vens
	}
	return s.Store.VENs()
}

func newVTN(t *testing.T, store storage.Store) *server.Server {
	t.Helper()
	vtn, err := server.New(server.Config{Store: store, Validator: tokens, TokenURL: "https://idp.example/token"})
	if err != nil {
		t.Fatal(err)
	}
	return vtn
}

func requestAs(ctx context.Context, method, token, target, body string) *http.Request {
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req := httptest.NewRequestWithContext(ctx, method, target, r)
	req.Header.Set("Authorization", "Bearer "+token)
	return req
}

// C1: a store write that blocks holds what that write reserved, nothing
// else. Writes of other objects, of the same kind or another, and reads
// are served meanwhile; the held write completes when the store returns.
func TestStoreWriteHoldsOnlyItsObject(t *testing.T) {
	mem := storage.NewMemory()
	g := newGate()
	vtn := newVTN(t, writeStore{Store: mem, programs: gatedWrites[openadr.Program, storage.ProgramFilter]{mem.Programs(), g}})
	program := created(t, vtn, "/programs", `{"programName":"before"}`)
	ven := created(t, vtn, "/vens", `{"objectType":"BL_VEN_REQUEST","venName":"v","clientID":"ven"}`)

	g.armed.Store(true)
	held := start(vtn, requestAs(context.Background(), "POST", "bl", "/programs", `{"programName":"held"}`))
	<-g.entered
	for _, c := range []struct {
		method, path, body string
		want               int
	}{
		{"POST", "/programs", `{"programName":"other"}`, 201},
		{"PUT", "/programs/" + program, `{"programName":"renamed"}`, 200},
		{"POST", "/vens", `{"objectType":"BL_VEN_REQUEST","venName":"w","clientID":"ven"}`, 201},
		{"PUT", "/vens/" + ven, `{"objectType":"BL_VEN_REQUEST","venName":"v","clientID":"other"}`, 200},
		{"GET", "/programs/" + program, "", 200},
	} {
		if r := call(vtn, c.method, c.path, "bl", c.body); r.status != c.want {
			t.Errorf("%s %s while a program is being stored = %d %s, want %d", c.method, c.path, r.status, r.body, c.want)
		}
	}
	close(g.release)
	if rec := <-held; rec.Code != 201 {
		t.Errorf("the held create = %d %s", rec.Code, rec.Body)
	}
}

// reentrantPrograms is a collection of programs whose Create, once armed,
// writes through the VTN itself: a store that runs Business Logic.
type reentrantPrograms struct {
	storage.Collection[openadr.Program, storage.ProgramFilter]
	armed atomic.Bool
	vtn   http.Handler
	got   []int
}

func (c *reentrantPrograms) Create(ctx context.Context, p openadr.Program) error {
	if c.armed.CompareAndSwap(true, false) {
		c.got = append(c.got,
			call(c.vtn, "POST", "/vens", "bl", `{"objectType":"BL_VEN_REQUEST","venName":"from the store","clientID":"ven"}`).status,
			call(c.vtn, "POST", "/programs", "bl", `{"programName":"from the store"}`).status)
	}
	return c.Collection.Create(ctx, p)
}

// C2: a store that writes through the VTN while it stores an object is
// served: the VTN holds no lock that the inner write needs.
func TestStoreThatWritesThroughTheVTN(t *testing.T) {
	mem := storage.NewMemory()
	programs := &reentrantPrograms{Collection: mem.Programs()}
	vtn := newVTN(t, writeStore{Store: mem, programs: programs})
	programs.vtn = vtn
	programs.armed.Store(true)
	if r := call(vtn, "POST", "/programs", "bl", `{"programName":"outer"}`); r.status != 201 {
		t.Errorf("the outer create = %d %s", r.status, r.body)
	}
	if len(programs.got) != 2 || programs.got[0] != 201 || programs.got[1] != 201 {
		t.Errorf("the writes of the store = %v, want [201 201]", programs.got)
	}
}

// C5: a write that needs what another write holds waits for it within its
// own context: when that ends, it is answered 503 at once, and its
// goroutine returns. Each kind of reservation is checked: the object
// (update, delete), the ven of a resource (create), and the quota of a
// client (counted create).
func TestConflictingWriteWaitsWithinItsContext(t *testing.T) {
	mem := storage.NewMemory()
	g := newGate()
	vtn, err := server.New(server.Config{Store: writeStore{Store: mem, vens: gatedWrites[openadr.VEN, storage.VENFilter]{mem.VENs(), g}},
		Validator: tokens, TokenURL: "https://idp.example/token", Limits: server.Limits{VENs: 10}})
	if err != nil {
		t.Fatal(err)
	}
	waiting := make(chan struct{})
	server.SetReserveWaiting(vtn, func() { waiting <- struct{}{} })
	ven := created(t, vtn, "/vens", `{"objectType":"BL_VEN_REQUEST","venName":"v","clientID":"ven"}`)

	// The update of the ven holds the ven while the store stores it.
	g.armed.Store(true)
	held := start(vtn, requestAs(context.Background(), "PUT", "bl", "/vens/"+ven, `{"objectType":"BL_VEN_REQUEST","venName":"v","clientID":"ven"}`))
	<-g.entered
	for _, c := range []struct{ method, path, body string }{
		{"PUT", "/vens/" + ven, `{"objectType":"BL_VEN_REQUEST","venName":"v2","clientID":"ven"}`},
		{"DELETE", "/vens/" + ven, ""},
		{"POST", "/resources", `{"objectType":"BL_RESOURCE_REQUEST","resourceName":"r","venID":"` + ven + `","clientID":"ven"}`},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		waiter := start(vtn, requestAs(ctx, c.method, "bl", c.path, c.body))
		<-waiting
		cancel()
		if rec := <-waiter; rec.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s whose context ends while it waits = %d %s, want 503", c.method, c.path, rec.Code, rec.Body)
		}
	}
	close(g.release)
	if rec := <-held; rec.Code != 200 {
		t.Errorf("the held update = %d %s", rec.Code, rec.Body)
	}

	// A create of a ven holds the quota of its client while it is stored.
	g2 := newGate()
	vtn2, err := server.New(server.Config{Store: writeStore{Store: mem, vens: gatedWrites[openadr.VEN, storage.VENFilter]{mem.VENs(), g2}},
		Validator: tokens, TokenURL: "https://idp.example/token", Limits: server.Limits{VENs: 10}})
	if err != nil {
		t.Fatal(err)
	}
	server.SetReserveWaiting(vtn2, func() { waiting <- struct{}{} })
	g2.armed.Store(true)
	held = start(vtn2, requestAs(context.Background(), "POST", "bl", "/vens", `{"objectType":"BL_VEN_REQUEST","venName":"a","clientID":"ven"}`))
	<-g2.entered
	if r := call(vtn2, "POST", "/vens", "bl", `{"objectType":"BL_VEN_REQUEST","venName":"b","clientID":"another"}`); r.status != 201 {
		t.Errorf("a ven of another client while one is created = %d %s", r.status, r.body)
	}
	ctx, cancel := context.WithCancel(context.Background())
	waiter := start(vtn2, requestAs(ctx, "POST", "bl", "/vens", `{"objectType":"BL_VEN_REQUEST","venName":"c","clientID":"ven"}`))
	<-waiting
	cancel()
	if rec := <-waiter; rec.Code != http.StatusServiceUnavailable {
		t.Errorf("a ven of the same client whose context ends while it waits = %d %s, want 503", rec.Code, rec.Body)
	}
	close(g2.release)
	if rec := <-held; rec.Code != 201 {
		t.Errorf("the held create = %d %s", rec.Code, rec.Body)
	}

	// So does a create of a subscription, which is always counted.
	g3 := newGate()
	vtn3, err := server.New(server.Config{Store: writeStore{Store: mem, subs: gatedWrites[storage.SubscriptionRecord, storage.SubscriptionFilter]{mem.Subscriptions(), g3}},
		Validator: tokens, TokenURL: "https://idp.example/token", Webhooks: fakeWebhooks{}})
	if err != nil {
		t.Fatal(err)
	}
	server.SetReserveWaiting(vtn3, func() { waiting <- struct{}{} })
	g3.armed.Store(true)
	held = start(vtn3, requestAs(context.Background(), "POST", "ven", "/subscriptions", subscriptionBody))
	<-g3.entered
	if r := call(vtn3, "POST", "/subscriptions", "bl", subscriptionBody); r.status != 201 {
		t.Errorf("a subscription of another client while one is created = %d %s", r.status, r.body)
	}
	ctx, cancel = context.WithCancel(context.Background())
	waiter = start(vtn3, requestAs(ctx, "POST", "ven", "/subscriptions", subscriptionBody))
	<-waiting
	cancel()
	if rec := <-waiter; rec.Code != http.StatusServiceUnavailable {
		t.Errorf("a subscription of the same client whose context ends while it waits = %d %s, want 503", rec.Code, rec.Body)
	}
	close(g3.release)
	if rec := <-held; rec.Code != 201 {
		t.Errorf("the held subscription = %d %s", rec.Code, rec.Body)
	}
}

// An update or delete whose path does not end in an object ID reserves
// nothing and is answered 400.
func TestWriteToAPathWithoutAnID(t *testing.T) {
	vtn := newVTN(t, storage.NewMemory())
	for _, method := range []string{"PUT", "DELETE"} {
		body := ""
		if method == "PUT" {
			body = `{"programName":"p"}`
		}
		if r := call(vtn, method, "/programs/a.b", "bl", body); r.status != 400 {
			t.Errorf("%s /programs/a.b = %d %s, want 400", method, r.status, r.body)
		}
	}
}

// racedVENs is a conditional collection of vens. With between armed, the
// first Get is followed by a write of another VTN on the same store; with
// lost armed, the first conditional update is stored but reported as
// ended by its context, so that the VTN does not learn its outcome.
type racedVENs struct {
	storage.Collection[openadr.VEN, storage.VENFilter]
	between, lost atomic.Bool
}

func (c *racedVENs) Get(ctx context.Context, id string) (openadr.VEN, error) {
	v, err := c.Collection.Get(ctx, id)
	if err == nil && c.between.CompareAndSwap(true, false) {
		other := v
		other.Name, other.Modified = "elsewhere", v.Modified.Add(time.Second)
		if err := c.Update(ctx, other); err != nil {
			return v, err
		}
	}
	return v, err
}

func (c *racedVENs) UpdateIf(ctx context.Context, v openadr.VEN, modified time.Time) error {
	err := c.Collection.(storage.Conditional[openadr.VEN]).UpdateIf(ctx, v, modified)
	if err == nil && c.lost.CompareAndSwap(true, false) {
		return context.DeadlineExceeded
	}
	return err
}

// C9: an update of an object that was written since the VTN read it,
// by a write the VTN does not know of, fails with 409 on a conditional
// store instead of overwriting it; and after a write whose outcome the
// VTN did not learn, the next update reads the object again and is
// stored.
func TestConditionalStoreFencesUpdates(t *testing.T) {
	mem := storage.NewMemory()
	vens := &racedVENs{Collection: mem.VENs()}
	vtn := newVTN(t, writeStore{Store: mem, vens: vens})
	ven := created(t, vtn, "/vens", `{"objectType":"BL_VEN_REQUEST","venName":"v","clientID":"ven"}`)
	name := func() string {
		v, err := mem.VENs().Get(context.Background(), ven)
		if err != nil {
			t.Fatal(err)
		}
		return v.Name
	}

	vens.between.Store(true)
	if r := call(vtn, "PUT", "/vens/"+ven, "bl", `{"objectType":"BL_VEN_REQUEST","venName":"mine","clientID":"ven"}`); r.status != 409 {
		t.Errorf("an update of a ven written in between = %d %s, want 409", r.status, r.body)
	}
	if got := name(); got != "elsewhere" {
		t.Errorf("stored name %q, want the write in between kept", got)
	}

	vens.lost.Store(true)
	if r := call(vtn, "PUT", "/vens/"+ven, "bl", `{"objectType":"BL_VEN_REQUEST","venName":"lost","clientID":"ven"}`); r.status != 503 {
		t.Errorf("an update whose outcome is not known = %d %s, want 503", r.status, r.body)
	}
	if got := name(); got != "lost" {
		t.Errorf("stored name %q, want the update stored", got)
	}
	if r := call(vtn, "PUT", "/vens/"+ven, "bl", `{"objectType":"BL_VEN_REQUEST","venName":"next","clientID":"ven"}`); r.status != 200 {
		t.Errorf("the next update = %d %s, want 200", r.status, r.body)
	}
	if got := name(); got != "next" {
		t.Errorf("stored name %q, want %q", got, "next")
	}
}

// failingUpdates is a collection whose Update fails, as a store's that is
// down.
type failingUpdates[T, F any] struct {
	storage.Collection[T, F]
}

func (failingUpdates[T, F]) Update(context.Context, T) error {
	return errors.New("the store is down")
}

// A subscription whose update the store fails is answered with that
// failure, and stays as it was.
func TestSubscriptionUpdateThatTheStoreFails(t *testing.T) {
	mem := storage.NewMemory()
	store := writeStore{Store: mem, subs: failingUpdates[storage.SubscriptionRecord, storage.SubscriptionFilter]{mem.Subscriptions()}}
	vtn := newServer(t, server.Config{Store: store, Webhooks: fakeWebhooks{}})
	r := call(vtn, "POST", "/subscriptions", "bl", subscriptionBody)
	if r.status != 201 {
		t.Fatalf("create = %d %s", r.status, r.body)
	}
	id := r.json["id"].(string)
	if u := call(vtn, "PUT", "/subscriptions/"+id, "bl", strings.Replace(subscriptionBody, "hook", "other", 1)); u.status != 500 {
		t.Errorf("update the store failed = %d %s, want 500", u.status, u.body)
	}
	if g := call(vtn, "GET", "/subscriptions/"+id, "bl", ""); g.status != 200 || strings.Contains(g.body, "example.com/other") {
		t.Errorf("after the failed update = %d %s, want the subscription as it was", g.status, g.body)
	}
}
