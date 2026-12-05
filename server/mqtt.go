// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"net/http"
	"strings"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/auth"
	"github.com/otfabric/go-openadr/server/storage"
)

// The topics of the MQTT binding, below MQTTConfig.TopicPrefix. <op> is
// create, update or delete.
//
//	programs/<op>                  every program               Business Logic
//	programs/{id}/<op>             one program (no create)     Business Logic
//	programs/{id}/events/<op>      the events of one program   Business Logic
//	events/<op>                    every event                 Business Logic
//	reports/<op>                   every report                Business Logic
//	subscriptions/<op>             every subscription          Business Logic
//	vens/<op>                      every ven                   Business Logic
//	resources/<op>                 every resource              Business Logic
//	vens/{id}/<op>                 one ven (no create)         that VEN
//	vens/{id}/programs/<op>        programs the VEN may see    that VEN
//	vens/{id}/events/<op>          events the VEN may see      that VEN
//	vens/{id}/resources/<op>       the resources of the ven    that VEN
//
// The topics for Business Logic carry objects as Business Logic sees them,
// with all their targets. Those below vens/{id} carry what that VEN may
// see, with the targets it was granted. Who may subscribe to which topic is
// enforced by the broker, not here: the VTN only decides what it publishes
// where, and tells a client the topics it is entitled to.

func (s *Server) topics(base string, withCreate bool) openadr.Topics {
	base = s.mqtt.TopicPrefix + base
	t := openadr.Topics{Update: base + "/update", Delete: base + "/delete", All: base + "/+"}
	if withCreate {
		t.Create = base + "/create"
	}
	return t
}

func (s *Server) writeTopics(w http.ResponseWriter, r *http.Request, id auth.Identity, objectID string, t openadr.Topics) {
	if !s.authorize(w, r, id, "", objectID, nil) {
		return
	}
	body, err := s.codec.MarshalTopics(t)
	s.write(w, r, http.StatusOK, body, err)
}

func (s *Server) getNotifiers(w http.ResponseWriter, r *http.Request, id auth.Identity) {
	if !s.authorize(w, r, id, "", "", nil) {
		return
	}
	n := openadr.Notifiers{Webhook: s.webhooks != nil, WebSocket: s.sockets != nil}
	if s.mqtt != nil {
		n.MQTT = &openadr.MQTTBinding{URIs: s.mqtt.URIs, Serialization: "JSON", Authentication: s.mqtt.Authentication}
	}
	body, err := s.codec.MarshalNotifiers(n)
	s.write(w, r, http.StatusOK, body, err)
}

func (s *Server) mqttRoutes(op func(method, path, scope string, h handler)) {
	const root = "/notifiers/mqtt/topics/"
	// Topics that carry every object of a kind are for clients that may
	// read every object. (The document asks for a scope "read_bl" on some
	// of them, which it does not define.)
	for _, kind := range []string{"programs", "events", "reports", "subscriptions", "vens", "resources"} {
		op("GET", root+kind, auth.ScopeReadAll, func(w http.ResponseWriter, r *http.Request, id auth.Identity) {
			s.writeTopics(w, r, id, "", s.topics(kind, true))
		})
	}
	program := func(suffix string, withCreate bool) handler {
		return func(w http.ResponseWriter, r *http.Request, client auth.Identity) {
			id, err := pathID(r)
			if err == nil {
				_, err = s.store.Programs().Get(r.Context(), id)
			}
			if err != nil {
				s.fail(w, r, err)
				return
			}
			s.writeTopics(w, r, client, id, s.topics("programs/"+id+suffix, withCreate))
		}
	}
	op("GET", root+"programs/{id}", auth.ScopeReadAll, program("", false))
	op("GET", root+"programs/{id}/events", auth.ScopeReadAll, program("/events", true))

	// Topics of one ven are for the client the ven belongs to.
	ven := func(suffix string, withCreate bool) handler {
		return func(w http.ResponseWriter, r *http.Request, id auth.Identity) {
			venID, err := pathID(r)
			if err == nil {
				var v openadr.VEN
				if v, err = s.store.VENs().Get(r.Context(), venID); err == nil && !owns(id, v.ClientID) {
					err = errHidden
				}
			}
			if err != nil {
				s.fail(w, r, err)
				return
			}
			s.writeTopics(w, r, id, venID, s.topics("vens/"+venID+suffix, withCreate))
		}
	}
	op("GET", root+"vens/{id}", auth.ScopeReadVENObjects, ven("", false))
	op("GET", root+"vens/{id}/events", auth.ScopeReadVENObjects, ven("/events", true))
	op("GET", root+"vens/{id}/programs", auth.ScopeReadVENObjects, ven("/programs", true))
	op("GET", root+"vens/{id}/resources", auth.ScopeReadVENObjects, ven("/resources", true))
}

// publish prepares what happened to an object for the topics it belongs
// on.
func (p *prep) publish(op openadr.Operation, sub subject) {
	s := p.s
	verb := "/" + strings.ToLower(string(op))
	prefix := s.mqtt.TopicPrefix
	// send prepares a message to a topic; ven is the ven whose topic it is,
	// and nil for a topic of Business Logic, about which the Authorizer is
	// not asked: the VTN does not know who reads it.
	send := func(topic string, shown []string, ven *openadr.VEN) {
		body, err := s.codec.MarshalNotification(openadr.Notification{
			ObjectType: sub.kind, Operation: op, Object: sub.object(shown), Targets: shown,
		})
		if err != nil {
			s.logNotify(sub, err)
			return
		}
		if ven != nil && !p.allowed(ven.ClientID, false, sub, body,
			NotificationDecision{Operation: op, Mechanism: MechanismMQTT, Topic: prefix + topic, VENID: ven.ID}) {
			return
		}
		owner := ""
		if ven != nil {
			owner = ven.ClientID
		}
		p.work = append(p.work, handoff{owner: owner, object: sub.kind, f: func() {
			s.notified(MechanismMQTT, sub, op)
			s.deliver(&s.mqttGate, "", "MQTTPublisher.Publish", func() { s.mqtt.Publisher.Publish(prefix+topic, body) })
		}})
	}
	single := op != openadr.OperationCreate // an object has no topic for its own creation

	switch sub.kind {
	case openadr.ObjectProgram:
		send("programs"+verb, sub.targets, nil)
		if single {
			send("programs/"+sub.id+verb, sub.targets, nil)
		}
		p.publishToVENs(sub, "/programs"+verb, send)
	case openadr.ObjectEvent:
		send("events"+verb, sub.targets, nil)
		send("programs/"+sub.programID+"/events"+verb, sub.targets, nil)
		p.publishToVENs(sub, "/events"+verb, send)
	case openadr.ObjectReport:
		send("reports"+verb, nil, nil)
	case openadr.ObjectSubscription:
		send("subscriptions"+verb, nil, nil)
	case openadr.ObjectVEN:
		send("vens"+verb, nil, nil)
		if single {
			send("vens/"+sub.id+verb, nil, &openadr.VEN{Metadata: openadr.Metadata{ID: sub.id}, ClientID: sub.owner})
		}
	case openadr.ObjectResource:
		send("resources"+verb, nil, nil)
		send("vens/"+sub.venID+"/resources"+verb, nil, p.venOf(sub.venID))
	case openadr.ObjectResourceGroup:
		// Not of OpenADR 3.1.0, which has no topic for it: nobody is
		// notified of resource groups.
	}
}

// venOf returns the ven with the ID, for an Authorizer: what is known of
// it when it cannot be read, and nil without an Authorizer.
func (p *prep) venOf(venID string) *openadr.VEN {
	if p.s.authorizer == nil {
		return nil
	}
	v, err := read(p, "Store", func(ctx context.Context) (openadr.VEN, error) { return p.s.store.VENs().Get(ctx, venID) })
	if err != nil {
		v = openadr.VEN{Metadata: openadr.Metadata{ID: venID}}
	}
	return &v
}

// publishToVENs prepares a program or event for the topic of every ven that
// may see it: an object without targets for all of them, one with targets
// for those that were granted one of them, showing those.
func (p *prep) publishToVENs(sub subject, suffix string, send func(topic string, shown []string, ven *openadr.VEN)) {
	vens, err := read(p, "Store", func(ctx context.Context) ([]openadr.VEN, error) {
		return p.s.store.VENs().List(ctx, storage.VENFilter{})
	})
	if err != nil {
		p.s.logNotify(sub, err)
		return
	}
	grants := map[string][]string{}
	for _, v := range vens {
		granted, ok := grants[v.ClientID]
		if !ok {
			if granted, err = p.granted(v.ClientID); err != nil {
				p.s.logNotify(sub, err)
				continue
			}
			grants[v.ClientID] = granted
		}
		if shown, visible := (targetView{match: granted}).show(sub.targets); visible {
			send("vens/"+v.ID+suffix, shown, &v)
		}
	}
}
