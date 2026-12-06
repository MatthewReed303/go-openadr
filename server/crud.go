// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"net/http"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/auth"
	"github.com/otfabric/go-openadr/internal/wire"
	"github.com/otfabric/go-openadr/server/storage"
)

// kind describes one type of object to the operations all types share:
// read, create, update and delete by ID. Searches differ per type and are
// written out in handlers.go.
type kind[T interface{ Validate() error }, F any] struct {
	// objType is the type of the objects, as an Authorizer is told it.
	objType openadr.ObjectType
	codec   wire.ObjectCodec[T]
	coll    storage.Collection[T, F]
	meta    func(*T) *openadr.Metadata
	// see returns v as the client may see it, or false if the client may
	// not know of it; the client is then told it does not exist.
	see func(ctx context.Context, id auth.Identity, v T) (T, bool, error)
	// admit applies the access rules to a create request, or to an update
	// of old, and returns the object to store. Nil admits v as it is.
	admit func(ctx context.Context, id auth.Identity, v T, form wire.Form, old *T) (T, error)
	// subject describes v to the notifications; see notify. Nil for a
	// kind of object that nobody is notified of.
	subject func(ctx context.Context, v T) subject
	// owner is the client that keeps v, for quota; nil for a kind that
	// is not limited per client.
	owner func(v T) string
	quota quota
	// parents returns the reservations of the objects that admit reads
	// for v (the VEN of a resource); nil if it reads none.
	parents func(v T) []string
}

// createKeys returns what a create of v reserves: the objects admit reads
// for it, and the quota of the client that keeps it when that is counted.
func (k kind[T, F]) createKeys(v T) []string {
	var keys []string
	if k.parents != nil {
		keys = k.parents(v)
	}
	if k.owner != nil && k.quota.max > 0 {
		keys = append(keys, quotaKey(k.quota.noun, k.owner(v)))
	}
	return keys
}

// notifier returns what notifies of a write of the object v points to,
// once the write has succeeded: see Server.writeReserved.
func (k kind[T, F]) notifier(s *Server, op openadr.Operation, v *T) func(context.Context, *ticket) {
	return func(ctx context.Context, tk *ticket) {
		if k.subject == nil {
			s.handIn(tk, nil)
			return
		}
		k.notifyOf(s, ctx, tk, op, *v)
	}
}

// notifyOf notifies of what op did to v. Describing v may read the store
// (the event of a report).
func (k kind[T, F]) notifyOf(s *Server, ctx context.Context, tk *ticket, op openadr.Operation, v T) {
	s.notifyOf(ctx, tk, op, k.objType, func(ctx context.Context) subject { return k.subject(ctx, v) }, true)
}

// find loads the object named in the path, if the client may see it.
func (k kind[T, F]) find(r *http.Request, id auth.Identity) (T, error) {
	var zero T
	objectID, err := pathID(r)
	if err != nil {
		return zero, err
	}
	return k.findID(r.Context(), id, objectID)
}

// findID loads an object, if the client may see it.
func (k kind[T, F]) findID(ctx context.Context, id auth.Identity, objectID string) (T, error) {
	var zero T
	v, err := k.coll.Get(ctx, objectID)
	if err != nil {
		return zero, err
	}
	v, ok, err := k.see(ctx, id, v)
	if err != nil {
		return zero, err
	}
	if !ok {
		return zero, errHidden
	}
	return v, nil
}

// copy returns a copy of v for an Authorizer.
func (k kind[T, F]) copy(v T) func() any {
	return func() any { return copyOf(k.codec, v) }
}

func get[T interface{ Validate() error }, F any](s *Server, k kind[T, F]) handler {
	return func(w http.ResponseWriter, r *http.Request, id auth.Identity) {
		v, err := k.find(r, id)
		if err != nil {
			s.fail(w, r, err)
			return
		}
		if !s.authorize(w, r, id, k.objType, k.meta(&v).ID, k.copy(v)) {
			return
		}
		k.notifyRead(s, r, k.meta(&v).ID)
		writeObject(s, w, r, http.StatusOK, k.codec, v)
	}
}

// notifyRead tells the subscribers to READ that the objects with the given
// IDs were read, on a VTN that does that. Each is notified of the object
// as it may see it itself, which is not always as the reader saw it, so
// the objects are taken from the store again.
func (k kind[T, F]) notifyRead(s *Server, r *http.Request, ids ...string) {
	if !s.reads || k.subject == nil {
		return
	}
	for _, id := range ids {
		if v, err := k.coll.Get(r.Context(), id); err == nil {
			k.notifyOf(s, r.Context(), nil, openadr.OperationRead, v)
		}
	}
}

// readPage is notifyRead for the page of a search that is about to be
// written.
func readPage[T interface{ Validate() error }, F any](s *Server, r *http.Request, k kind[T, F], items []T, p page) {
	if !s.reads || k.subject == nil {
		return
	}
	shown := paginate(items, p)
	ids := make([]string, len(shown))
	for i := range shown {
		ids[i] = k.meta(&shown[i]).ID
	}
	k.notifyRead(s, r, ids...)
}

func create[T interface{ Validate() error }, F any](s *Server, k kind[T, F]) handler {
	return func(w http.ResponseWriter, r *http.Request, id auth.Identity) {
		v, form, err := readObject(s, w, r, k.codec)
		if err == nil && s.authorizer != nil {
			err = k.authorizeWrite(w, r, s, id, v, form, nil)
		}
		if err == nil {
			v, err = k.admitNew(r.Context(), s, id, v, form)
		}
		if errors.Is(err, errAnswered) {
			return
		}
		if err != nil {
			s.fail(w, r, err)
			return
		}
		writeObject(s, w, r, http.StatusCreated, k.codec, v)
	}
}

// errAnswered says the request has been answered: an Authorizer refused.
var errAnswered = errors.New("server: answered")

// authorizeWrite asks the Authorizer about a create (old nil) or an update
// of old to v: after the access rules have admitted v, as they will again
// when it is stored, and with v as it would be stored. It returns
// errAnswered when the Authorizer refused, and the error of the access
// rules when they did.
func (k kind[T, F]) authorizeWrite(w http.ResponseWriter, r *http.Request, s *Server, id auth.Identity, v T, form wire.Form, old *T) error {
	admitted := v
	if k.admit != nil {
		var err error
		if admitted, err = k.admit(r.Context(), id, v, form, old); err != nil {
			return err
		}
	}
	objectID := ""
	if old != nil {
		objectID = k.meta(old).ID
		*k.meta(&admitted) = *k.meta(old)
	}
	if !s.authorize(w, r, id, k.objType, objectID, k.copy(admitted)) {
		return errAnswered
	}
	return nil
}

// admitNew admits and stores a new object, and notifies of it. It
// reserves what admit looks up (the ven of a resource) and the client's
// quota, so that both are still so when the object is stored; see
// reservations.
func (k kind[T, F]) admitNew(ctx context.Context, s *Server, id auth.Identity, v T, form wire.Form) (T, error) {
	admitted := v
	var err error
	if k.admit != nil {
		if admitted, err = k.admit(ctx, id, v, form, nil); err != nil {
			return v, err
		}
	}
	objectID := newID()
	stored := v
	err = s.writeReserved(ctx, k.createKeys(admitted), objectKey(k.objType, objectID), func(ctx context.Context) error {
		if k.admit != nil {
			var err error
			if stored, err = k.admit(ctx, id, v, form, nil); err != nil {
				return err
			}
		}
		now := s.now().UTC()
		*k.meta(&stored) = openadr.Metadata{ID: objectID, Created: now, Modified: now}
		return k.store(ctx, stored)
	}, k.notifier(s, openadr.OperationCreate, &stored))
	if err != nil {
		// stored may be the write's still (errUncertain).
		return v, err
	}
	return stored, nil
}

// store creates v, within the quota of the client that keeps it, which
// the caller has reserved.
func (k kind[T, F]) store(ctx context.Context, v T) error {
	if k.owner == nil || k.quota.max <= 0 {
		return k.coll.Create(ctx, v)
	}
	if err := k.quota.admit(ctx, k.owner(v)); err != nil {
		return err
	}
	return k.coll.Create(ctx, v)
}

func update[T interface{ Validate() error }, F any](s *Server, k kind[T, F]) handler {
	return func(w http.ResponseWriter, r *http.Request, id auth.Identity) {
		// The body is read before the stored object is looked at: what
		// the update keeps of the stored object (the targets of a VEN's
		// ven, say) is then what is stored when it is replaced, however
		// long the client takes to send the body.
		v, form, err := readObject(s, w, r, k.codec)
		if err == nil && s.authorizer != nil {
			var old T
			if old, err = k.find(r, id); err == nil {
				err = k.authorizeWrite(w, r, s, id, v, form, &old)
			}
		}
		if err == nil {
			v, err = k.replace(r, s, id, v, form)
		}
		if errors.Is(err, errAnswered) {
			return
		}
		if err != nil {
			s.fail(w, r, err)
			return
		}
		writeObject(s, w, r, http.StatusOK, k.codec, v)
	}
}

// replace finds the object named in the path, admits v in its place,
// stores it and notifies of it. It reserves the object and what admit
// reads, so that no other write of them comes between what it read and the
// update: of two clients that replace the same object, the one that comes
// last wins. A write that ended without the VTN learning its outcome (its
// context ended in the store) is no obstacle: the object is read again
// under the reservation, and a store that is storage.Conditional replaces
// it only while it is as read.
func (k kind[T, F]) replace(r *http.Request, s *Server, id auth.Identity, v T, form wire.Form) (T, error) {
	objectID, err := pathID(r)
	if err != nil {
		return v, err
	}
	key := objectKey(k.objType, objectID)
	keys := []string{key}
	if k.parents != nil {
		keys = append(keys, k.parents(v)...)
	}
	stored := v
	err = s.writeReserved(r.Context(), keys, key, func(ctx context.Context) error {
		old, err := k.findID(ctx, id, objectID)
		if err != nil {
			return err
		}
		if k.admit != nil {
			if stored, err = k.admit(ctx, id, v, form, &old); err != nil {
				return err
			}
		}
		*k.meta(&stored) = s.modified(*k.meta(&old))
		if c, ok := k.coll.(storage.Conditional[T]); ok {
			return c.UpdateIf(ctx, stored, k.meta(&old).Modified)
		}
		return k.coll.Update(ctx, stored)
	}, k.notifier(s, openadr.OperationUpdate, &stored))
	if err != nil {
		return v, err
	}
	return stored, nil
}

func remove[T interface{ Validate() error }, F any](s *Server, k kind[T, F]) handler {
	return func(w http.ResponseWriter, r *http.Request, id auth.Identity) {
		if s.authorizer != nil {
			v, err := k.find(r, id)
			if err != nil {
				s.fail(w, r, err)
				return
			}
			if !s.authorize(w, r, id, k.objType, k.meta(&v).ID, k.copy(v)) {
				return
			}
		}
		v, err := k.delete(r, s, id)
		if err != nil {
			s.fail(w, r, err)
			return
		}
		writeObject(s, w, r, http.StatusOK, k.codec, v)
	}
}

// delete deletes the object named in the path if the client may see it,
// with the object reserved like replace, and notifies of it: a VEN cannot
// delete a ven that Business Logic has just given to another client, and
// a ven is not deleted while a resource is admitted to it.
func (k kind[T, F]) delete(r *http.Request, s *Server, id auth.Identity) (T, error) {
	var zero, gone T
	objectID, err := pathID(r)
	if err != nil {
		return zero, err
	}
	key := objectKey(k.objType, objectID)
	err = s.writeReserved(r.Context(), []string{key}, key, func(ctx context.Context) error {
		v, err := k.findID(ctx, id, objectID)
		if err != nil {
			return err
		}
		gone, err = k.coll.Delete(ctx, k.meta(&v).ID)
		return err
	}, k.notifier(s, openadr.OperationDelete, &gone))
	if err != nil {
		return zero, err
	}
	return gone, nil
}

// writeReserved makes a write: it reserves keys (see reservations), takes
// the ticket of the object key names (see tickets) and runs f, the write's
// store calls, within Config.StoreTimeout (see commit). When f succeeds,
// notify prepares the write's notifications and hands in its ticket: on
// the request's goroutine before writeReserved returns, or, for a write
// answered before f returned (errUncertain), on f's goroutine once it has.
// When f fails the ticket is handed in empty.
func (s *Server) writeReserved(ctx context.Context, keys []string, key string, f func(context.Context) error, notify func(context.Context, *ticket)) error {
	release, err := s.reserved.reserve(ctx, keys)
	if err != nil {
		return err
	}
	tk := s.take(key)
	abandoned, fail, err := s.commit(ctx, key, release, f, func(err error) {
		if err != nil {
			s.handIn(tk, nil)
			return
		}
		notify(context.WithoutCancel(ctx), tk)
	})
	switch {
	case fail != nil:
		s.handIn(tk, nil)
		raise(fail)
	case abandoned:
	case err != nil:
		s.handIn(tk, nil)
	default:
		notify(ctx, tk)
	}
	return err
}
