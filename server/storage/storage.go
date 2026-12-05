// SPDX-License-Identifier: MIT

// Package storage is the persistence boundary of the VTN. The server keeps
// no state of its own: everything goes through a Store.
//
// Memory is the in-process implementation, for tests and for deployments
// that do not need to survive a restart.
package storage

import (
	"context"
	"time"

	openadr "github.com/otfabric/go-openadr"
)

// Store gives access to the collections of a VTN. Implementations must be
// safe for concurrent use.
//
// A Store enforces what has to be decided atomically with a write:
//
//   - program names and VEN names are unique, and so is a resource name
//     within its VEN;
//   - an event refers to an existing program, a report to an existing event,
//     a resource to an existing VEN, and a subscription that is created
//     with, or updated to, a program to an existing one;
//   - a program that has events and a VEN that has resources cannot be
//     deleted;
//   - the children of a resource group exist, and a resource or resource
//     group that is deleted leaves the groups it was a child of.
//
// A violation is reported as a *ConstraintError. Reports outlive the event
// they refer to, and subscriptions the program they name: such a
// subscription may still be updated as long as it keeps its programID, and
// a store that is reopened holds it as it was.
//
// The VTN calls a store with no lock of its own held. A read is made on the
// goroutine of the request, with the request's context. The store calls of
// a write are made on a goroutine of their own, with the request's context
// bounded by server.Config.StoreTimeout; the reads that prepare
// notifications on goroutines of their own, within
// server.Config.NotificationTimeout; the calls of the VTN's outbox on
// goroutines of their own, within StoreTimeout, given up whether or not
// they honour their context. A write reserves what it reads before
// it writes and what its write decides, from its first look at the store
// to the end of its write: the object it replaces or deletes, the VEN of a
// resource it creates or replaces, and, for a create that server.Limits
// counts, the quota of that client for that kind. Writes whose
// reservations differ reach the store at the same time; a write that needs
// a reservation another holds waits for it for at most
// server.Config.WriteWait and as long as its request's context lets it,
// and is then answered 503. A write whose store calls have not returned
// within StoreTimeout is answered 504 and keeps its reservations until
// they return. So a store call that blocks holds what that write reserved,
// and no other write. A store may call the VTN, also to write, but not to
// write what the write in progress reserved: that waits for it as any
// other write. A collection that is Conditional is updated with UpdateIf.
type Store interface {
	Programs() Collection[openadr.Program, ProgramFilter]
	Events() Collection[openadr.Event, EventFilter]
	Reports() Collection[openadr.Report, ReportFilter]
	VENs() Collection[openadr.VEN, VENFilter]
	Resources() Collection[openadr.Resource, ResourceFilter]
	Subscriptions() Collection[SubscriptionRecord, SubscriptionFilter]
	// ResourceGroups holds what is not part of OpenADR 3.1.0; see
	// openadr.ResourceGroup. A store whose VTN does not serve resource
	// groups may return an empty collection that refuses every write.
	ResourceGroups() Collection[openadr.ResourceGroup, ResourceGroupFilter]
}

// SubscriptionRecord is a subscription as the VTN keeps it: the object of
// the API, and what the VTN has to remember about the subscriber to decide
// later, without a request and its token at hand, what to notify it of.
type SubscriptionRecord struct {
	openadr.Subscription
	// ReadsAll says the subscriber could read every object when it
	// subscribed: it is Business Logic. A VEN is notified of what it could
	// read itself.
	ReadsAll bool
}

// SubscriptionFilter selects subscriptions; empty fields match everything.
type SubscriptionFilter struct {
	ProgramID  string
	ClientName string
	ClientID   string
}

// Collection stores objects of one type under their Metadata.ID, which the
// caller assigns.
//
// Values are shared between the caller and the store: neither side modifies
// a value, or anything it points to, after handing it over.
type Collection[T, F any] interface {
	// Create adds v. It returns a *ConstraintError if the ID is in use.
	Create(ctx context.Context, v T) error
	// Get returns the object with the given ID, or openadr.ErrNotFound.
	Get(ctx context.Context, id string) (T, error)
	// Update replaces the object that has v's ID, or returns
	// openadr.ErrNotFound.
	Update(ctx context.Context, v T) error
	// Delete removes and returns the object, or returns openadr.ErrNotFound.
	Delete(ctx context.Context, id string) (T, error)
	// List returns the objects that match every set field of filter, in the
	// order they were created.
	List(ctx context.Context, filter F) ([]T, error)
}

// Conditional is an optional extension of Collection for a store that can
// make an update depend on what it holds. When a collection has it, the
// VTN replaces an object with UpdateIf, giving the Metadata.Modified of
// the object as it read it, instead of Update. A write that came in
// between, from another VTN on the same store or one whose outcome the
// VTN did not learn because its context ended in the store, then makes
// the update fail instead of being overwritten. Memory and File implement
// it.
type Conditional[T any] interface {
	// UpdateIf is Update, done only if the stored object's
	// Metadata.Modified equals modified. Otherwise it returns a
	// *ConstraintError, or openadr.ErrNotFound if there is no object with
	// v's ID.
	UpdateIf(ctx context.Context, v T, modified time.Time) error
}

// ProgramFilter selects programs. It has no fields yet: target matching is
// done by the server, which also has to decide visibility per client.
type ProgramFilter struct{}

// EventFilter selects events; empty fields match everything.
type EventFilter struct {
	ProgramID string
}

// ReportFilter selects reports; empty fields match everything.
type ReportFilter struct {
	// ProgramID matches reports whose event belongs to the program.
	ProgramID  string
	EventID    string
	ClientName string
	ClientID   string
}

// VENFilter selects VENs; empty fields match everything.
type VENFilter struct {
	Name     string
	ClientID string
}

// ResourceFilter selects resources; empty fields match everything.
type ResourceFilter struct {
	Name     string
	VENID    string
	ClientID string
}

// Outbox keeps the notifications a VTN has decided to send to webhooks
// until each has been delivered, so that a VTN that stops with
// notifications on their way sends them when it starts again. It is not
// part of Store: a VTN is given one with server.Config.Outbox, or does
// without. Memory and File are both a Store and an Outbox.
//
// Implementations must be safe for concurrent use.
type Outbox interface {
	// AddDelivery records a notification that is to be delivered.
	AddDelivery(ctx context.Context, d Delivery) error
	// RemoveDelivery forgets one, because it was delivered or given up
	// on. Removing one that is not there is not an error.
	RemoveDelivery(ctx context.Context, id string) error
	// Deliveries returns those that are recorded, oldest first.
	Deliveries(ctx context.Context) ([]Delivery, error)
}

// URLOutbox is an optional extension of Outbox for an outbox that can find
// the deliveries of one callback URL without going through all of them.
// The VTN uses it, when its Outbox has it, to take up the next
// notification of a URL. Memory and File implement it.
type URLOutbox interface {
	Outbox
	// DeliveriesTo returns the deliveries recorded for a callback URL,
	// oldest first: those Deliveries returns whose CallbackURL is
	// callbackURL.
	DeliveriesTo(ctx context.Context, callbackURL string) ([]Delivery, error)
}

// Delivery is one notification on its way to one webhook.
type Delivery struct {
	// ID is assigned by the VTN.
	ID string
	// SubscriptionID is the subscription the notification is for: when it
	// is gone, so is the reason to deliver.
	SubscriptionID string
	// CallbackURL and BearerToken are those of the subscription when the
	// notification was decided.
	CallbackURL string
	BearerToken string
	// Body is the notification as it is to be sent.
	Body []byte
	// Created is when the VTN decided to send it.
	Created time.Time
}

// ResourceGroupFilter selects resource groups; empty fields match
// everything.
type ResourceGroupFilter struct {
	Name string
}

// ConstraintError reports a write that would break one of the rules listed
// on Store. It matches openadr.ErrConflict.
type ConstraintError struct {
	// Detail says which rule, in words fit for an API response.
	Detail string
}

func (e *ConstraintError) Error() string { return "openadr: conflict: " + e.Detail }

// Is matches openadr.ErrConflict.
func (e *ConstraintError) Is(target error) bool { return target == openadr.ErrConflict }
