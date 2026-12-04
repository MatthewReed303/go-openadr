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
- The Metrics, the done function of `SendConfirmed` and the Logger's
  handler run synchronously on the `webhook.Sender`'s workers (4 by
  default) and on the `mqtt.Publisher`'s one publishing goroutine: one that
  blocks holds that worker, or every MQTT publish. `Close(ctx)` returns
  when ctx ends and abandons such a callback; it does not end it.
- A store call that does not return holds the goroutine of its request and
  what that write reserved (the object, the ven of a resource, the quota
  of a client) until it returns. A write that needs one of those waits as
  long as its request's context lets it; `net/http` gives a request no
  deadline of its own, so bound it with `http.Server`'s timeouts or a
  deadline in middleware. Without a `storage.Conditional` collection, a
  write whose context ended in the store with its outcome unknown can
  still be applied by the store after a later write.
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
- **Code that ends the request's goroutine.** A `Validator`, `Limiter`,
  `Authorizer` or store that calls `runtime.Goexit` on the goroutine of a
  request ends that request: `net/http` closes the connection without an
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
