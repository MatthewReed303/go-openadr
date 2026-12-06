# Limitations

What go-openadr does not do, and what has not been verified. Operation
coverage is in [docs/CONFORMANCE.md](docs/CONFORMANCE.md), the test evidence
in [INTEROP.md](INTEROP.md), the security consequences in
[SECURITY.md](SECURITY.md).

## Scope not implemented

- OpenADR 2.x, and OpenADR 3.0.0: not implemented.
- The VTN server serves OpenADR 3.1.0 only. The VEN and Business Logic clients
  and the webhook handler also speak 3.0.1, which has no `GET /auth/server`, no
  notifiers and no MQTT: `Notifiers` returns `errors.ErrUnsupported` without a
  request, and what a revision cannot carry is refused with an
  `*openadr.ValidationError`.
- Properties the schema does not define are ignored, not retained, as the
  specification allows.
- A VTN given no way to deliver notifications has no subscriptions, and one
  given no MQTT publisher has no topic operations: those answer 501.
- Dispatch or optimization logic, integrations with physical resources, a web
  UI and a CLI are out of scope. What to do with a price or a load-shed request
  is the application's business.
- The stores in `examples/storage` are examples and are not covered by the
  support of this module.

## Limits not enforced

- VENs, resources and reports have no limit per client unless
  `server.Config.Limits` sets one. Subscriptions are limited to 100 per
  client by default, and callback URLs to 16 per subscription. With an
  `Outbox`, the webhook notifications recorded and not yet delivered for the
  subscriptions of one client are limited to 10000 and 64 MiB by default;
  past that, notifications for that client are dropped and logged, not
  recorded.
- A notification recorded in the `Outbox` is kept once for each
  subscription and callback URL it goes to, body included.
- `discovery.Browse` reads responses only from sources on the link: in a
  subnet of the interface, or IPv4 link-local (169.254/16). A responder
  that answers from any other address, such as one on a subnet the host has
  no address in, is not found.
- `timeline.ReadCSV` stops after about a million rows, and bounds neither
  the length of a line nor the size of its input: wrap an input that is not
  trusted in an `io.LimitReader`.
- The Metrics and the Logger's handler of `webhook.Sender`,
  `mqtt.Publisher`, the MQTT and WebSocket `Subscriber`s and
  `discovery.Advertiser`, and the log entries of the VTN's outbox, are
  made after the event, on a goroutine of the component's own, one at a
  time. At most 256 wait (`SenderConfig.ObservationQueue` for the webhook
  sender, 64 for the advertiser); past that they are dropped, and only the
  component's `Stats` counts them. A program that needs every count reads
  `Stats`, not the callbacks. One that blocks holds up those after it; it
  is not ended, and `Close` abandons it.
- The done functions of `webhook.Sender.SendConfirmed` and `SendFor` run
  one at a time: one that blocks delays the others, though no delivery,
  and keeps its notification counted against the queue, so that the
  Sender drops once the queue is full.
- The webhook sender keeps owners apart by the owner it is given: the VTN
  passes the client ID of the subscription. When as many clients as there
  are `Workers` (8 by default) each have webhooks that do not answer,
  every worker can be in a request to one of them for up to `Timeout` (10
  seconds) per attempt, and a notification of another client waits up to
  that long for a worker; none is lost for it. More `Workers` or a shorter
  `Timeout` shorten that wait.
- A `SenderConfig.HTTPClient` whose request does not end with its context
  is abandoned a second after the request's `Timeout`, or at once when
  `Close(ctx)` runs out of time, and keeps its goroutine until it returns.
  While it runs, no other request is made to the same webhook host, nor to
  any host while four times `Workers` of them run: those attempts fail
  without a request (`SenderStats.RequestsNotMade`), and the notifications
  are given up once their `Attempts` are used.
- `Close` of `webhook.Sender` and `mqtt.Publisher`, and `Shutdown` of the
  VTN and of the MQTT and WebSocket `Subscriber`s, wait at most 30 seconds
  whatever their context, a bound that cannot be configured; past it they
  give up and count what they left, as when their context ends.
- A connection attempt of `mqtt.Publisher` or `mqtt.Subscriber` (TCP, the
  TLS handshake with the callbacks of `Broker.TLS`, CONNECT) runs on a
  goroutine of its own. One that has not returned within 30 seconds, or
  when the Publisher or Subscriber stops, is given up and counted
  (`AbandonedDials`); it keeps its goroutine until it returns, no other
  attempt is made meanwhile (the queue of a Publisher fills, then drops
  and counts), and a connection it makes then is closed. After the
  handshake, `Put` of a `ClientSessionCache` runs on a goroutine of its
  own, in order: one that blocks holds up the `Put`s after it (16 wait,
  then they are dropped and counted) and nothing else. TLS renegotiation
  is never accepted, and `Rand` is `crypto/rand`. The same holds for the
  notification stream of `client.VEN` and `client.BL` over an
  `*http.Transport`; another `RoundTripper` is the application's code,
  and its stream is read through it.
- The `Notify` of the MQTT and WebSocket `Subscriber`s is fed from a queue
  of `SubscriberConfig.Queue` (256). A notification that arrives while it
  is full is dropped; an MQTT one has already been acknowledged to the
  broker then, which does not send it again, and so is one still queued
  when `Close` begins, which is discarded. The WebSocket `Metrics` has no
  `OnDropped`: those drops are in `Stats` and the log only.
- A write's store calls run on a goroutine of their own. One that has not
  returned within `server.Config.StoreTimeout` (10 seconds) is answered
  504, and the write may still be applied; until the store returns, the
  object, the ven of a resource or the quota of a client that the write
  reserved stays reserved, and every other write of it is answered 503
  after `WriteWait` (5 seconds). A store call that never returns holds
  them, and its goroutine, for good. A client of this module does not
  repeat a create answered so unless `Config.RetryCreates` is set, which
  can then make a second event, report or subscription (a program, VEN or
  resource of the same name is answered 409 while the other exists; with
  `RetryCreates`, an object deleted between the attempts can be created
  again by the earlier attempt). Without a `storage.Conditional` collection, a write whose
  outcome the VTN did not learn can still be applied by the store after a
  later write.
- The notifications waiting to be handed over are bounded: those of 64
  writes per object and subscriber, of 2048 writes per subscriber (an
  eighth of all), and of 16384 writes in all, on 8 goroutines of the VTN's
  own; none of these can be configured. Past them a subscriber's oldest
  are dropped (when all is full, those of the subscriber with the most
  waiting), counted (`ServerStats.NotificationsDropped`) and announced
  with the next one handed over for that object and subscriber
  (`NotificationLossMetrics`, `lost_before`); the subscriber is not told
  over the mechanism itself. `Shutdown` hands over what waits for at most
  2 seconds (a bound that cannot be configured) and its context, and then
  discards what is left (counted).
- A call of `Config.Webhooks` (`Send`, `SendFor`, `SendConfirmed`) that
  has not returned within `NotificationTimeout`, from a hand-off or from
  the outbox, is given up (`ServerStats.AbandonedCalls`) and keeps its
  goroutine until it returns. At most 1 such call per subscriber, and 8
  in all, are outstanding; none of these can be configured. While a
  subscriber has one, its other webhook notifications are refused, and
  while 8 subscribers each have one, so are those of every other
  subscriber: a hand-off is dropped and counted
  (`ServerStats.NotificationsDropped`), and a delivery of the outbox stays
  recorded until the calls return. `webhook.Sender` returns at once, so
  only a `WebhookSender` of the application's own is affected. A
  `Publish` of the MQTT publisher that has not returned holds up every
  MQTT notification so.
- The other calls of the application's code that the VTN gives up on, at
  their bound, when they ignore their context are budgeted the same way:
  the `Authorizer`'s decisions about notifications, at most one given up
  on per subscriber and 16 in all; the store calls of writes, one per
  object and 16 in all; and the reads of the store and the calls of
  `Config.Now` that prepare notifications, and those of `Config.Now` by
  the outbox, one of each in all (`ServerStats.AbandonedCallsRunning`).
  None of these can be configured.
  Past that the call is not made, and counted (`CallsRefused`): a
  notification is refused (`NotificationsUndecided`), a read fails, a
  write is answered 503 at once.
- The decision hooks of a request (`Validator`, `Limiter`, the
  `Authorizer` of a request, the `Verify` of `Config.Webhooks`) and
  `webhook.Handler.Authorize` run on a goroutine of their own, within
  `DecisionTimeout` (10 seconds by default, at most a minute). One that
  ignores its context keeps its goroutine, and its place, until it
  returns: at most 512 calls of each hook of the VTN (256 for the
  `Handler`), and 64 (32) for one network address; a request past that is
  answered 503 without a call. The address is not an identity: a gateway
  or NAT in front of the VTN makes its clients one source.
- With an `Outbox`, `Config.Now` gives the time of each record while
  notifications are prepared, within `NotificationTimeout`: a notification
  whose clock has not answered by then is sent once, unrecorded. A call of
  the `Outbox` or the `Store` that the outbox gave up on keeps its
  goroutine until it returns, and until then the outbox makes no other
  call of its kind (for the sender, see above): what is recorded waits,
  and a notification that cannot be recorded meanwhile is sent once,
  unrecorded. A write served while `Shutdown` runs may not record its
  notifications.
- `ServerStats.AbandonedCalls` counts calls given up, not those still
  running; `ShutdownAbandoned` counts per `Shutdown` or `Close` that ran
  out of time, so two of them count what they left twice.
- A `client.VEN` or `client.BL` has no `Close`. A token request is waited
  for at most 30 seconds, a bound that cannot be configured (the
  `http.Client`'s `Timeout` ends it sooner when shorter), whatever the
  contexts of the calls. One whose transport does not end it then is
  given up: it keeps its goroutine and connection until it returns, no
  other token request is made meanwhile, and a call that needs a new token
  fails at once (`ErrTokenFetchRunning`, `TokenStats`).
- `auth.JWTValidator` waits for a fetch of the provider's key set for the
  `HTTPClient`'s `Timeout` (10 seconds without one), at most a minute,
  and for `JWTConfig.Now` after a fetch for a second. One that does not
  return then is given up and counted (`JWTStats`): it keeps its
  goroutine until it returns, and no other fetch is made meanwhile, so a
  token signed with a key not yet known is refused until it has.
- `discovery.Advertiser` keeps at most 64 log entries waiting, and its
  `Close` waits at most 5 seconds for them; neither can be configured. A
  `Close` from the Logger's handler while another goroutine's `Close` waits
  for the handler waits for that one, up to its 5 seconds.
- `client.Each` stops at a VTN that returns the same full page again, which
  means it ignores `skip`. A VTN that keeps returning full pages of new
  objects is not told apart from a long result: end it with the context or
  by breaking out of the loop.

## Decision points

[SECURITY.md](SECURITY.md#decision-points) lists the decision points. They do
not cover:

- **Answers that do nothing.** `server.Config.Authorizer` is not asked about
  `GET /auth/server`, `POST /auth/token`, the 501 of an operation the VTN does
  not serve, or the 404 and 405 of a path or method it does not have. A
  `TokenHandler` on `/auth/token` decides for itself.
- **The MQTT topics of Business Logic.** A message to the topics of a program,
  an event or all VENs is not asked about; who reads it is the broker's ACL.
  Messages to the topics of one VEN are asked about.
- **Redelivery.** A notification the `Outbox` recorded is not asked about
  again when it is sent again, after a restart or a failed attempt.
- **Grants that last.** An open WebSocket and a stored subscription are not
  decided again; their notifications are, one by one. Whether a subscriber
  reads every object is what its token allowed when it subscribed.
- **The client side.** `client` has no decision point for what it sends: its
  scopes come from the token, and an `http.Client` with a transport of the
  application's is where to put one. The WebSocket and MQTT `Subscriber`s
  deliver what arrives to `Notify`, which decides.
- **Discovery.** `discovery.Browse` returns addresses; nothing it finds is
  trusted until the VTN at that address is reached over TLS and authenticated.
- **Code that ends the request's goroutine.** A store or a `Metrics`
  callback that calls `runtime.Goexit` on the goroutine of a request ends
  that request (the `Validator`, `Limiter` and `Authorizer` of a request run
  on goroutines of their own, and one that does is answered 500): `net/http` closes the connection without an
  answer. What the store did before it ended stays done, and is not notified.

## Verification

- Tested against the images of
  [otfabric/openadr-interop](https://github.com/otfabric/openadr-interop),
  pinned by digest: OpenLEADR v0.2.8 and v0.1.4, the ElaadNL openadr3-client
  2.4.2, cB-Sigma openadr v0.2.0, Avahi 0.8, and four MQTT brokers. The matrix, with how and where each
  row last ran, is in [INTEROP.md](INTEROP.md#matrix). Mosquitto, NanoMQ,
  HiveMQ CE and EMQX were tested with this module's own publisher and
  subscriber. Apple mDNSResponder and the specification-driven conformance suite
  were run by hand.
- Not verified ([INTEROP.md](INTEROP.md#not-covered)):
  - a webhook receiver of another library, or a WebSocket client of another
    implementation: no reference library has one. cB-Sigma's VTN delivers to
    this module's handler, and this module's sender to the receiver of
    openadr-interop's `cbsigma` image, which is that repository's code;
  - subscriptions with the ElaadNL client beyond `DELETE`;
  - MQTT with a login or over TLS with another implementation's client;
  - a client of this module without credentials against another VTN;
  - TLS towards the OpenLEADR reference, which serves plain HTTP on loopback;
  - any VTN other than OpenLEADR, and any client other than ElaadNL's and the
    conformance suite;
  - hardware and vendor products: [INTEROP.md](INTEROP.md) makes no claim about
    them.
- 3.0.1 is tested against OpenLEADR v0.1.4 only, which does not serve
  subscriptions.
- Recorded traffic: the transcripts of
  [testdata/transcripts](testdata/transcripts/README.md) are of a software
  testbed (the reference images on loopback) and of the specification's
  examples. No production VTN or VEN transcript was found; no transcript
  shows a physical device. Implementations not pinned by openadr-interop
  (such as clj-oa3-vtn, toadr3) are not recorded.
- A request body without a `Content-Type` is read as JSON; OpenLEADR and
  cB-Sigma refuse it.
- Certification: none. OpenADR Alliance certification has not been attempted.
