# Architecture

```text
go-openadr/
├── *.go                 package openadr: domain model, durations, validation, errors
├── client/              VEN and BL clients, OAuth2 token handling
├── server/              the VTN http.Handler and its access rules
│   └── storage/         the persistence interface; Memory and File
│       └── storagetest/ the test suite a store is held to
├── auth/                Identity, scopes, Validator; Issuer and JWTValidator
├── notification/
│   ├── webhook/         Sender (VTN side) and Handler (client side)
│   ├── mqtt/            Publisher (VTN side) and Subscriber (client side)
│   └── websocket/       Subscriber (client side; the VTN side is in server)
├── timeline/            intervals as a table; CSV
├── discovery/           DNS-SD over Multicast DNS: Browse and Advertise
├── objectjson/          an object as JSON of a revision, for tools
├── internal/
│   ├── wire/            what a protocol revision has to provide
│   │   ├── common/      the JSON both revisions write alike
│   │   ├── codecs/      the codec of a revision
│   │   ├── v301/        the JSON of OpenADR 3.0.1 (clients only)
│   │   └── v310/        the JSON of OpenADR 3.1.0, and of the extensions
│   ├── mqtt/            an MQTT 3.1.1 client
│   ├── mqtttest/        a broker for tests
│   └── ws/              the WebSocket protocol (RFC 6455), both ends
├── e2e/                 this module's clients against this module's VTN
├── interop/             against other implementations (build tag)
└── examples/
    └── storage/         a module of its own: the store on SQLite and PostgreSQL
```

Dependencies point one way: `client`, `server` and `objectjson` use the
domain model and a wire codec; nothing in the root package knows about HTTP or JSON.
`timeline` and `discovery` stand apart: the first uses the domain model
only, the second nothing of this module at all.

The module has no dependencies outside the standard library. That is why it
carries its own MQTT client, WebSocket framing and DNS codec: each is the
small part of its protocol that OpenADR needs, each behind an internal or
narrow API, and each fuzzed.

## Domain model and wire model

The public types (`openadr.Program`, `Event`, `Report`, `VEN`, `Resource`)
are designed by hand and carry no JSON tags. The JSON of a revision lives in
`internal/wire/<revision>`, as unexported structures and the conversions to
and from the domain model.

This keeps the JSON shape of one revision out of the public API. It matters
because OpenADR 3.1 is not backward compatible with 3.0: targets changed
from `valuesMap` objects to strings, VEN resources moved from
`/vens/{venID}/resources` to `/resources`, and the scopes were redefined.
A second revision is a second `wire.Codec`, not a second set of public types.

That is how 3.0.1 was added (v0.5.0), for the clients:

- `internal/wire/common` holds the JSON both revisions write alike: values
  maps, intervals, periods, payload descriptors, problems. `v310` and `v301`
  build on it, and differ in the objects themselves.
- The domain model gained what 3.0.1 has and 3.1.0 has not, as fields
  of their own rather than reinterpretations: `TypedTargets` (3.0.1's
  values-map targets) and `Report.ProgramID`. The program properties 3.0.1
  had and 3.1.0 turned into program attributes need no field: the 3.0.1
  codec maps them onto the attributes of the types 3.1.0 defines.
- Each codec refuses, with a `ValidationError`, what its revision cannot
  carry, so that nothing is lost in either direction: the 3.1.0 codec
  refuses typed targets, the 3.0.1 codec string targets.
- What is not a body is in `client/revision.go`, a table per revision of
  the rest: the collection of resources
  (`/resources` or `/vens/{venID}/resources`), how a search names targets
  (`targets`, or `targetType` and `targetValues`), where the token endpoint
  is, what 3.0.1 does not have (`errors.ErrUnsupported`, before a request),
  and the program a 3.0.1 report needs.

Scopes are the VTN's business, and the VTN speaks 3.1.0 only; a 3.0.1
client asks for the scopes it is configured with, as a 3.1.0 one does.

A `wire.ObjectCodec` distinguishes three forms of an object: the VTN's
representation, a request from a VEN, and a request from Business Logic. The
last two differ for VENs and resources only, where the specification uses
separate request schemas with an `objectType` discriminator.

The domain model follows 3.1 where the revisions differ (targets are
strings), and has fields of its own for what only 3.0.1 has.

## The server

`server.Server` holds no state besides the WebSockets of its clients, when
it has any. A request goes through:

1. **Routing** (`net/http.ServeMux` patterns). Unknown paths and methods get
   a problem body like every other error.
2. **Authentication.** The bearer token goes to the `auth.Validator`, which
   returns an `auth.Identity`: a client ID and scopes. On a VTN that allows
   it, a request without a token gets an identity with no client ID and
   the scope to read programs and events. Nothing further down knows of
   anonymous clients: having no client ID, such a client owns nothing and
   was granted no targets, and the rules for everyone do the rest.
3. **Scope check** against the scope the specification assigns to the
   operation. `read_all` includes the narrower read scopes.
4. **The operation**, which applies ownership and targeting and calls the
   store.

Read, create, update and delete by ID are one generic implementation
(`server/crud.go`) parameterized per object type with two rules: `see`
(may this client know of this object, and which of its targets) and `admit`
(what a client may put in a create or update). Searches are written out per
type because their filters differ.

A client that may not see an object is told it does not exist (404), so
that object IDs cannot be probed.

### Storage

`storage.Store` is the only place state lives. It enforces what has to be
decided atomically with a write: name uniqueness, references to parent
objects, and refusing to delete a program that has events or a VEN that has
resources. Everything else — who may see or write what — stays in the
server, so that every backend behaves the same.

`storage.Memory` holds everything in the process. `storage.File` is the
same with a journal: a change is applied to memory and appended to a file
as one step, under one lock, so that the file replays to the state memory
has; the objects are written in the JSON of 3.1.0 through the wire codec.
It gives a standalone VTN persistence without a dependency. It is not a
database, and a SQL store remains to be written: the pure-Go SQLite driver
needs a newer Go than this module supports, so it will be a module of its
own.

Searches filter on simple fields in the store and apply target visibility
and paging in the server, which is correct but loads every candidate; a SQL
backend will want the store interface to take paging and target filters.
That is the known cost of this cut.

### Authentication

The server validates tokens through an interface and does not issue them.
`auth.JWTValidator` is the implementation for an identity provider that
issues JSON Web Tokens. `auth.Issuer` exists so that tests, examples and
small deployments are self-contained; it keeps tokens in memory and is not
meant to replace an identity provider.

## The clients

`client.VEN` and `client.BL` share one transport (`client/transport.go`):
URL building, token handling, error mapping. They differ in the methods
they expose and in the request form they send for VENs and resources.

A 401 is retried once with a fresh token, for any method: a VTN that answers
401 has not acted on the request. Nothing else is retried; retry policy for
transport failures belongs to the application or its `http.Client`.

The token endpoint is discovered from the VTN unless configured. Because the
client secret is sent there, a VTN reached over HTTPS cannot redirect the
client to a cleartext token endpoint.

## Notifications

After a write has succeeded, the server works out who is to be told
(`server/notify.go`): it lists the subscriptions and, for each, applies the
same visibility rules as a search by that client would meet, with the
subscription's targets in the place of the search's. It does this in the
request, so that what is decided reflects the state the write left; the
reads of the store and the decisions of the `Authorizer` it needs are each
made on a goroutine of their own, all within `Config.NotificationTimeout`,
so that a store or an `Authorizer` that does not answer costs those
notifications and not the request. The delivery itself is handed to a
`WebhookSender` and never waits.

The notifications of an object are handed over in the order of its writes
(`server/order.go`). A write takes a ticket of its object while it holds
the object's reservation, and hands the ticket in with its notifications
once they are prepared, and is answered: it never waits for a hand-off.
The ready tickets at the head of an object's queue are split by the
subscriber they are for, and queued per object and subscriber; at most
eight goroutines of the VTN's own make the hand-offs, the subscribers in
turn and one goroutine per subscriber at a time, so that a subscriber with
many notifications or a mechanism that is slow holds up that subscriber's
notifications only. Those queues are bounded (64 writes per object and
subscriber, an eighth of all per subscriber, 16384 in all); past that the
subscriber's own oldest are dropped (when all is full, those of the
subscriber with the most waiting), counted and announced with the next
one handed over (`lost_before`). The calls of the application's
mechanisms (`Send`, `Publish`) are bounded by
`Config.NotificationTimeout` (`server/bounded.go`): one that does not
return is given up, and while it runs no other call of that mechanism is
made for the same subscriber, the webhook sender's calls given up on
being at most 8 of all subscribers (`Publish`, to the application's own
broker, for all at once). `OnNotification` is posted to the VTN's goroutine of observations. A
write whose store calls did not return within `Config.StoreTimeout`
(`server/bounds.go`) keeps its reservation and its ticket until they do,
and is notified, or not, then.

A notification is decided without a request and its token, so the store
keeps with each subscription whether its client was Business Logic
(`storage.SubscriptionRecord`).

`notification/webhook.Sender` owns delivery: one lane per callback URL, of
which only the head is attempted, so that order per callback holds across
retries; the webhook hosts take turns, each with one request on its way at
a time and its own share of the queue; and a retry waits on a timer, not on
a worker, so that a webhook that is slow, down or asks to wait holds up
only its own notifications. It also owns the rules for URLs that
clients choose, because they have to hold for the verification request and
for every delivery alike. The server sees an interface with two methods and
does not import the package; a sender that also has `SendFor` is given the
client ID of each subscription with its notifications, and the Sender
keeps each such owner to an eighth of its workers and of what may wait.

The same package has the receiving side, `Handler`, so that both ends of
the webhook binding are tested against each other in one place.

The MQTT binding has no subscriptions to evaluate: a topic is the
subscription. The server publishes each change on the topics it belongs to
(`server/mqtt.go`): the topics of all objects of the kind, and for a
program or event the topic of every ven that may see it, with the object
cut down to what that VEN may see. That is one message per ven for an
untargeted object, which is the price of privacy on a medium without
per-message access control.

`notification/mqtt` wraps `internal/mqtt`, an MQTT 3.1.1 client written for
this module so that it stays free of dependencies: CONNECT, PUBLISH and
SUBSCRIBE at QoS 1, keep-alive, TLS. Reconnecting and resending live one
level up, in `Publisher` and `Subscriber`, where the policy is.

The WebSocket binding is a third delivery for the same decision: an entry
of a subscription names its mechanism, and where a webhook entry hands the
notification to the sender, a WebSocket entry hands it to the connections
the subscriber has open (`server/websocket.go`). Each connection has a
bounded queue and one goroutine that writes; a connection that does not
keep up is closed, not waited for, so that one slow client costs nobody
else anything. The server owns these connections, which is the one piece
of state it has and the reason it has a `Shutdown`.

On the client side the stream is opened by the client itself
(`client.NotificationStream`), because that is where the HTTP client, the
base URL and the token are; `notification/websocket.Subscriber` adds what a
program wants around it, reconnecting and keep-alive, and takes the opening
as a function so that it depends on no client type.

## Extensions

Resource groups and WebSocket notifications are not OpenADR 3.1.0. They
are kept apart so that the 3.1.0 surface stays what the specification says:

- each is off unless `server.Config` turns it on, and a VTN without it
  answers as one that never heard of it;
- nothing of them appears in a 3.1.0 message unless used: no `mechanism`
  on a webhook subscription, no `WEBSOCKET` in the notifiers of a VTN
  without WebSockets;
- their JSON is OpenLEADR's (`internal/wire/v310/experimental.go`), since
  the point of an extension two implementations share is that they share it;
- the store has a collection for resource groups whether they are served
  or not, because an interface cannot be optional.

## Tables and discovery

`timeline` is a pure function of an event: the timing rules of the User
Guide, applied once, in one place, with a test per rule. It returns rows
rather than changing the event, so the event a program holds stays what the
VTN sent.

`discovery` has two halves that share a DNS codec and nothing else.
`Browse` asks as a one-shot resolver, from a port of its own, and is
answered directly; that needs no shared port and works beside the resolver
of the system. `Advertise` has to listen on port 5353, shared with that
resolver, one socket per network interface, and answers both kinds of
querier. The sockets are behind an interface, and the tests run both halves
against each other on a network in memory, where loss and off-link queries
can be arranged.

## Errors, logs, metrics, retries

**Errors** are categories first. A caller asks `errors.Is(err, openadr.ErrNotFound)`
and gets the same answer whether the error is an HTTP status of a VTN, what
a store returned, or a wrapped cause three layers down. The sentinels live
in the root package because every other package already imports it; the
types that carry detail (`*Error`, `*ValidationError`, `*TokenError`,
`*ConstraintError`) match them with an `Is` method. `discovery` has
sentinels of its own, since it imports nothing of the module.

**Logs and metrics** are hooks, not machinery. Each part that does
something a program cannot see from a return value takes a `*slog.Logger`
and a metrics interface of a few callbacks in its configuration, and does
nothing with either when they are nil. There is no global logger, no
registry and no metrics library: an implementation of the interface is the
adapter to whatever the program uses. Operations are named by route
(`GET /programs/{id}`), on both sides the same, so that they can be labels.
A component whose goroutines deliver, publish, read a connection or answer
queries does not make its callbacks and log entries there: it hands them
to `internal/lane`, a bounded queue with a goroutine of its own, and counts
what does not fit, so that a slow handler holds up other callbacks and not
the protocol. What it drops, discards or gives up waiting for is counted by
a `Stats` method that needs neither a logger nor metrics.

On the client, a call goes through one place (`core.call`): it is where a
call is counted, logged and retried, and so a call is one unit to all
three, whatever HTTP requests it took. On the VTN it is the wrapper around
the mux (`server/observe.go`), which also knows the one case where the end
of the handler is not the end of the request: a WebSocket.

**Retries** are split in two. *Whether* a failed request may be sent again
is a property of HTTP and of the operation, and the client decides it: a
policy can never make it repeat a create whose fate it does not know. *How
often and how long to wait* is the policy's, an interface of one method.
The client takes a 503 as refused before anything was done. This module's
VTN answers a write whose store did not answer in time, which may still
take effect, with 504, as a gateway that got no answer, so that a create is
not repeated after it.
The default policy does not retry, so that a program that wants its own
loop around the client is not surprised by a second one inside.

## Tests

- Unit tests sit next to the code.
- `e2e/` runs this module's clients against this module's VTN over HTTPS,
  with every feature, including those no other implementation can exercise
  yet. A bug both sides share is invisible there.
- `e2e/matrix_test.go` is the access control in one table: every operation
  as every kind of client.
- `server/storage/storagetest` is the contract of a store as a test, run
  against the two stores here and the two in `examples/storage`.
- `e2e/chaos_test.go` runs many clients at once, and injects failures: a
  store that fails one call in five, a network that cuts connections, a
  webhook that fails most of the time, a broker that drops everyone, tokens
  that expire, a journal cut at any byte. They assert what survives:
  consistency, privacy, and recovery.
- `interop/` (build tag `interop`) runs each side against another
  implementation, from the images of otfabric/openadr-interop.
- That repository's conformance suite checks the VTN against the
  specification's own OpenAPI document.

`examples/storage` is a second module in the repository, with its own
`go.mod`: it needs database drivers, and the main module's `go.mod` must
stay without a `require`. `make nodeps` fails when it does not, and `go get`
of the main module never sees the drivers.

Durable delivery of webhook notifications is `server/outbox.go`, behind
`storage.Outbox`, which is not part of `Store`: three methods that record a
delivery, forget it and list what is left. The VTN records before it sends,
and a pump per callback URL hands the sender one delivery at a time, the
oldest first, and the next when that one is confirmed; what was given up on
for now waits for the next round (`RedeliverEvery`) and holds back what
came after it for the same URL, so that the order survives failures and
restarts. The sender stays what it was, a queue with retries in memory; it
only tells the outbox what became of each delivery (`SendConfirmed`), and
the done function it calls only hands that to the outbox: everything the
outbox does is directed from one goroutine of its own, so that none of it
runs on the sender's goroutines. That goroutine takes the clients in turn,
one step of a delivery each, and makes each call of the `Outbox`, the
`Store`, the clock and the sender on a goroutine of its own within its
bound (`StoreTimeout`, `NotificationTimeout`, a second for the clock): a
call that does not return is given up and counted, and no other of its
kind is made until it has returned (`server/bounded.go`). Its log entries
are posted to the VTN's goroutine of observations.
The outbox counts what the subscriptions of each client have recorded, in
memory, and records nothing past `Limits.Deliveries` and `DeliveryBytes`;
the count is set right against `Deliveries` on each round, so that what a
previous VTN left is counted too. An outbox that implements
`storage.URLOutbox` is asked for one callback URL at a time.
`server/limit.go` is the rate limiting hook, asked in the one place every
request is authorized.
