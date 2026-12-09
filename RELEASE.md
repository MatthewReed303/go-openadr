# go-openadr Releases

## Unreleased

A VEN or a Business Logic client logs in to a VTN's MQTT broker with its OAuth2 token, as OpenADR 3.1.0 has it for the authentication method `OAUTH2_BEARER_TOKEN`: the clients give the token they send the VTN, and the MQTT publisher and subscriber ask for it before every connection attempt.

Who notices: a program that subscribes to a VTN's MQTT notifications with a bearer token, which had no way to get the client's token, and gave a static password that stopped working when the token expired.

### Added

- `client`: `(*VEN).Token` and `(*BL).Token`, the bearer token the client sends (an error matching `openadr.ErrConfiguration` without `Credentials` or `Tokens`).
- `notification/mqtt`: `Broker.Tokens` and `TokenSource`: the password of each connection is a token from it, asked for before every attempt, within the attempt's bound; `*client.VEN` and `*client.BL` are TokenSources. `Broker` stays comparable.

### Tests

- `client`: `TestToken` (the token a request sends, renewed after a 401, the token endpoint's refusal, a static source, none).
- `notification/mqtt`: `TestBrokerTokens` (a source that fails and one that panics do not reach the broker; a dropped connection asks again), `TestBrokerTokensBlocked` (a source that does not return is given up with the attempt).
- `e2e`: `TestMQTTBearerToken`, a VTN announcing `OAUTH2_BEARER_TOKEN` with a broker that logs clients in by their token: the VEN logs in with its own and receives its notifications; its token under another client's ID is refused.

## v0.14.0

**Date:** 2026-12-05
**Previous release:** v0.13.0

A minor release that gives every wait of the module on the application's code a bound of the library's own, whatever the caller's context, and counts what it gives up. `Close` and `Shutdown` of the webhook sender, the MQTT publisher and subscriber, the WebSocket subscriber and the VTN wait at most 30 seconds. The decision hooks on the path of a request (the VTN's `Validator`, `Limiter`, `Authorizer` and the `Verify` of its webhook sender, and `webhook.Handler.Authorize`) run on a goroutine of their own within a `DecisionTimeout` and refuse when no decision comes in time. The calls that the module gives up on and that ignore their context (the `Authorizer`'s decisions about notifications, the store reads, store writes and `Config.Now` of the VTN, the requests of a webhook sender's `HTTPClient`, the MQTT connection attempts with the callbacks of `Broker.TLS`, the token requests of the clients and the key-set fetches of `auth.JWTValidator`) are budgeted: while one of a kind runs, no other of that kind is made for the same owner, and past a fixed number in all none is made; what is not made is counted. Every gauge of calls still running has a cumulative total beside it. Whether code runs inside a callback of the module is now told by the frame through which the module calls it, not by a goroutine ID. No dependency changes; the policy pin stays at 1.7.

Who notices: openadrctl, openadr-interop, and any program that embeds the VTN, the notification types, the clients or `auth.JWTValidator`. See Breaking: a decision hook that does not return within 10 seconds now refuses its request with 503; one that calls `runtime.Goexit` answers 500 instead of closing the connection; `Close` and `Shutdown` return an error that matches `context.DeadlineExceeded` after 30 seconds also when their context has no deadline; and calls past a budget fail at once instead of starting another goroutine.

### Breaking

- **`Close` and `Shutdown` wait at most 30 seconds, whatever their context.** `webhook.Sender.Close(ctx)`, `mqtt.Publisher.Close(ctx)`, `server.Server.Shutdown(ctx)` and `Shutdown(ctx)` of `mqtt.Subscriber` and `websocket.Subscriber`. Before: they waited until ctx ended, for ever with `context.Background()` while a callback blocked. Now: past 30 seconds they do what they do when ctx ends (give up what is queued, abandon what runs, count both) and return an error that matches `context.DeadlineExceeded`. The wait that a `Close` from a callback of the Sender or the Publisher leaves to run by itself has the same bound. Who notices: a program that called them with a context without a deadline and a callback that blocks; it gets an error where it waited. `Close()` of the VTN, the subscribers and the advertiser keep their bound of 5 seconds.
- **`server.Config.Validator`, `Limiter`, the `Authorizer` deciding about a request, and the `Verify` of `Config.Webhooks` run on a goroutine of their own, within `Config.DecisionTimeout`** (new; 10 seconds when zero, at most `MaxDecisionTimeout`, a minute: more is a configuration error of `New`). Before: they ran on the request's goroutine, bounded only by the request's context. Now: a decision not had in time refuses the request with 503 (`server.ErrDecisionTimedOut`, which matches `openadr.ErrUnavailable`; `RequestOutcome` `decision timed out`, `DecisionOutcome` `timed out`), nothing is done on its behalf, and the call is given up and counted (`Server.DecisionStats`); its answer, when it comes, is discarded. A call keeps its place until it returns: 512 per hook, 64 for one client network address; a request past that is refused the same way without a call. The `Verify` calls of one subscription share one bound. A hook that calls `runtime.Goexit` refuses with 500; before, the request's goroutine ended and `net/http` closed the connection without an answer. Each request with a token costs 9 allocations more (the call of the `Validator`). Who notices: a VTN whose hooks take longer than 10 seconds (raise `DecisionTimeout`), or that relied on a `Goexit` closing the connection; openadrctl and openadr-interop, which embed the VTN.
- **`webhook.Handler.Authorize` runs on a goroutine of its own, within `Handler.DecisionTimeout`** (new; 10 seconds when zero, at most a minute). Before: it ran on the request's goroutine without a bound of its own. Now: one that has not returned in time refuses with 503 (`webhook.ErrDecisionTimedOut`, `NotificationDecisionTimedOut`), and the VTN sends the notification again; 256 calls run at most, 32 for one sender address. One that calls `runtime.Goexit` refuses with 500 (`NotificationRefused`) instead of closing the connection. A `Handler` keeps the admission and the counts of its `Authorize` from its first request on, and must not be copied after that (`go vet` reports a copy of one). Who notices: a client with an `Authorize` slower than 10 seconds, or that copies a `Handler` value it has served with.
- **The VTN budgets the calls it gave up on that still run.** Before: each later call of the same kind started another goroutine, so an `Authorizer`, store or `Config.Now` that ignored its context accumulated goroutines with every write. Now: while one of a kind given up on runs, no other of that kind is made for the same owner, and past 16 in all none is made, counted in `ServerStats.CallsRefused` (`AbandonedCallsRunning` is how many run): the `Authorizer`'s decisions about notifications, by subscriber (the notification is refused, `NotificationsUndecided`); the store reads and `Config.Now` calls that prepare notifications, and `Config.Now` of the outbox, one in all (the read fails; the notification is sent unrecorded); the store calls of writes, by object (the write is answered 503 at once). Who notices: a VTN whose store or `Authorizer` ignores its context, which sees refusals instead of a growing number of goroutines.
- **`webhook.Sender` budgets the requests of an `HTTPClient` that it gave up on.** Before: every attempt made a new request, also while earlier ones to the same host had not returned. Now: while one to a webhook host runs (`SenderStats.AbandonedRequestsRunning`), no other request is made to that host, nor to any host while four times `Workers` of them run; such an attempt fails without a request, as one the webhook did not answer, and is counted (`RequestsNotMade`). Who notices: a program whose `HTTPClient` transport ignores the request's context.
- **The MQTT `Publisher` and `Subscriber` make each connection attempt on a goroutine of its own.** Before: the attempt, with the TLS handshake and the callbacks of `Broker.TLS`, ran on the Publisher's goroutine (on the Subscriber's for a Subscriber), and one that did not return held `Close` for ever. Now: an attempt that has not returned within 30 seconds, or when the Publisher or Subscriber stops, is given up and counted (`AbandonedDials`, `AbandonedDialsTotal`); until it returns no other attempt is made (the Publisher's queue fills, then drops and counts), and a connection it makes then is closed. Who notices: a program with `Broker.TLS` callbacks that block.
- **After the TLS handshake, the MQTT `Publisher` and `Subscriber` and the notification streams of `client.VEN` and `client.BL` run no code of the TLS configuration on the goroutine that reads the connection.** Before: a session ticket from the broker or the VTN called `ClientSessionCache.Put` and `Config.Time` there, and nothing was read until they returned (no acknowledgement, no keep-alive); a renegotiation request ran the handshake there. Now, for `Broker.TLS` and for a `TLSClientConfig` of a client's `*http.Transport` that has a `ClientSessionCache`, `Renegotiation` or `Rand`, when it opens a stream: `Put` runs on a goroutine of the component's own, one at a time and in order, and returns to crypto/tls at once (asynchronous: a session is in the cache some time after the ticket, not when `Put` is called by crypto/tls); at most 16 wait, those beyond are dropped and counted (`TLSSessionsDropped` of `mqtt.PublisherStats` and `mqtt.SubscriberStats`, `client.StreamStats`); `Config.Time` is read until the end of the handshake and once more in `VerifyConnection`, after the application's, and later times follow from that reading; renegotiation is never accepted whatever `Renegotiation` says; `Rand` is `crypto/rand` whatever `Rand` says. Who notices: a program with a `ClientSessionCache`, a clock, `Renegotiation` or `Rand` in those configurations.
- **The token requests of `client.VEN` and `client.BL` and the key-set fetches of `auth.JWTValidator` are given up at their bound.** Before: the calls waiting for one whose transport ignored its context waited until their own context ended, for ever with `context.Background()`, and no later call asked again. Now: a token request is given up after 30 seconds (the `http.Client`'s `Timeout` when shorter), the calls waiting for it fail with an error that matches `context.DeadlineExceeded`, and until it returns a call that needs a new token fails at once with `client.ErrTokenFetchRunning` (`TokenStats`). A key-set fetch is given up after the `HTTPClient`'s `Timeout` (10 seconds without one, at most a minute), the validations waiting for it fail as for a provider that cannot be reached (an error that matches `context.DeadlineExceeded`), and no other fetch is made until it returns (`JWTValidator.Stats`); `JWTConfig.Now` after a fetch is waited for a second, then `time.Now` stands in. Who notices: a program whose `HTTPClient` transport ignores its context.

### Added

- `server`: `Config.DecisionTimeout`, `DefaultDecisionTimeout`, `MaxDecisionTimeout`, `ErrDecisionTimedOut`, `DecisionStats`, `ServerDecisionStats`, `(*Server).DecisionStats`, `OutcomeDecisionTimedOut`, `DecisionTimedOut`; `ServerStats.AbandonedCallsRunning` and `CallsRefused`.
- `notification/webhook`: `Handler.DecisionTimeout`, `DefaultDecisionTimeout`, `MaxDecisionTimeout`, `ErrDecisionTimedOut`, `DecisionStats`, `(*Handler).DecisionStats`, `NotificationDecisionTimedOut`; `SenderStats.AbandonedRequestsRunning`, `RequestsNotMade` and `AbandonedCallbacksTotal`.
- `notification/mqtt`: `PublisherStats` and `SubscriberStats` `AbandonedCallbacksTotal`, `AbandonedDials`, `AbandonedDialsTotal` and `TLSSessionsDropped`.
- `notification/websocket`: `Stats.AbandonedCallbacksTotal`.
- `discovery`: `AdvertiserStats.AbandonedLogCallsTotal`.
- `auth`: `JWTStats`, `(*JWTValidator).Stats`.
- `client`: `TokenStats`, `(*VEN).TokenStats`, `(*BL).TokenStats`, `ErrTokenFetchRunning`, `StreamStats`, `(*VEN).StreamStats`, `(*BL).StreamStats`.

### Fixed

- **The log entries of a write's preparation of notifications are made after the write has handed its notifications in.** Before: when the preparation failed (a store read that failed or did not answer within `NotificationTimeout`, an `Authorizer` that panicked on a decision about a notification), the VTN logged that on the request's goroutine before handing the write's notifications in, and a Logger that blocked then held up the notifications of every later write of the same object, for every subscriber. Now: the entries are made once the notifications are handed in, and a Logger that blocks holds up its own request only; the later writes of the object are notified, in order. Who notices: a VTN whose Logger's handler can block.
- Whether `Close` or `Shutdown` runs inside a callback of the component is told by the frame through which the module calls the application's code (`internal/appframe`), not by a goroutine ID parsed from a stack dump; `internal/goid` is removed. A `Close` called, while a callback of a component runs, from a callback of another component of the module is taken for one from a callback, and does not wait for the callbacks.

### Tests

New, deterministic (`testing/synctest`, gates and fakes; no network, no sleeps in real time):

- module root: `TestNoGoroutineIdentity`, no library code calls `runtime.Stack` or keeps goroutine IDs.
- `server` (`library_bounds_test.go`): `TestShutdownWithoutDeadlineIsBounded`; `TestRequestDecisionsHaveALibraryBound` (the `Validator`, `Limiter`, `Authorizer` and `Verify` of a request that do not return: 503, counted while they run and as late after); `TestRequestDecisionsEndWithTheirRequest` (refused when the request's context ends first); `TestRequestDecisionsHaveAShareBySource`, `TestVerifyHasAShareBySource`; `TestDecisionTimeoutHasAMaximum`; `TestNotificationDecisionsHaveABudget`, `TestNotificationReadsHaveABudget`, `TestWriteStoreCallsHaveABudget`. `TestNotificationThatCannotBeEncoded` (`encode_fail_test.go`): not handed over, and logged.
- `notification/webhook` (`bounded_test.go`): `TestSenderCloseWithoutDeadlineIsBounded`, `TestSenderCloseFromACallbackIsBounded`, `TestSenderAbandonedCallbacksHaveATotal`, `TestSenderAbandonedRequestsHaveABudget`, `TestSenderAbandonedRequestsHaveATotalBudget`, `TestHandlerAuthorizeHasALibraryBound`, `TestHandlerAuthorizeEndsWithItsRequest`, `TestHandlerAuthorizeHasAShareBySource`.
- `notification/mqtt` (`bounded_test.go`, with a replaceable dial of the broker): `TestPublisherCloseWithoutDeadlineIsBounded`, `TestPublisherCloseFromACallbackIsBounded`, `TestPublisherDialIsAbandonedAtItsBound`, `TestPublisherCloseWhileDialBlocks`, `TestPublisherAbandonedCallbacksHaveATotal`, `TestSubscriberShutdownWithoutDeadlineIsBounded`, `TestSubscriberAbandonedCallbacksHaveATotal`, `TestSubscriberShutdownWhileDialBlocks`; `TestDialReturnsAtItsBound`, `TestDialClosesTheConnectionOfAStoppedAttempt`, `TestDialClosesTheConnectionOfAnAbandonedAttempt`, `TestDialOfATLSCallbackThatPanics`. `TestBlockingSessionCacheHoldsNoConnection`, `TestBlockingSessionCacheHoldsNoSubscriberConnection` (`tls_session_test.go`, an in-process broker over TLS 1.3 on `net.Pipe`): a `ClientSessionCache.Put` and a clock that block when the broker sends a session ticket hold up neither acknowledgements nor keep-alive. `client`: `TestStreamTLSConfigurationKeepsPutOffTheReader`, `TestStreamClientOfOtherTransports`. `internal/tlssession`: the configuration it makes, the order and bound of `Put`, the clock.
- `notification/websocket` (`bounded_test.go`): `TestShutdownWithoutDeadlineIsBoundedWhileDialBlocks`, `TestShutdownWithoutDeadlineIsBoundedWhileNotifyBlocks`, `TestAbandonedCallbacksHaveATotal`.
- `server` (`prep_log_test.go`): `TestFailedPreparationHoldsNoLaterWriteOfItsObject`, with a store read that fails, one that exceeds `NotificationTimeout`, and an `Authorizer` that panics on a decision about a notification, each while the Logger blocks; `TestLateFailureOfAPreparationIsLogged`.
- `discovery`: `TestAbandonedLogCallsHaveATotal`. `auth`: `TestKeySetWaitHasALibraryBound`, `TestKeySetFetchGivenUpIsADeadline`, `TestJWTClockIsBounded`. `client`: `TestTokenWaitHasALibraryBound`, `TestTokenStatsWithoutCredentials`.
- `internal/appframe`: `TestInside`, `TestCallNotInlined`. `internal/decide`: each outcome of a bounded call, the wait for a slot, a call that returns as its bound passes.
- Changed: `TestAuthorizerPanicAndGoexit`, `TestValidatorFailures`, `TestLimiterFailures` (`server`) and the `Authorize` cases of `notification/webhook` expect 500 for `runtime.Goexit`; `TestNotificationDecisionsAreBounded` and `TestOutboxAbandonsASlowClock` expect the call made while one given up on runs to be refused; `TestServeHTTPAllocationBudgetUnset` allows the 9 allocations of the bounded `Validator`.

Each new test fails at v0.13.0 or does not compile there (the counters it reads are new) and passes here.

### Documentation

- API.md, ERRORS.md, SECURITY.md (decision points), OBSERVABILITY.md (the new counters and outcomes; each gauge with its total) and LIMITATIONS.md (the bounds of `Close` and `Shutdown`, of the decision hooks, of the calls given up on, of MQTT connection attempts, of token requests and key-set fetches) describe the above. The doc comments of the types they name, and docs/api, regenerated.
- TESTING.md: rows C1, C5, C6, C8, C10, C11 and C12 name the new tests and bounds; the introduction of the callback-isolation rows says where the entries of a write's preparation of notifications are made.
- The v0.12.0 notes below said the Publisher's own goroutine runs no application code; until this release it made the connection attempts, and with them ran the callbacks of `Broker.TLS`.

### Verification

- `make check`.

---

## v0.13.0

**Date:** 2026-12-05
**Previous release:** v0.12.0

A minor release that changes one default: `webhook.Sender` runs 8 workers when `SenderConfig.Workers` is zero, where it ran 4. LIMITATIONS.md now states the bound on the VTN's calls of `Config.Webhooks` that have not returned. No API changes and no dependency changes; the policy pin stays at 1.7.

Who notices: a program that builds a `webhook.Sender` without setting `Workers`, as openadrctl does. It has up to 8 webhook requests on their way at once, where it had 4, and up to 2048 notifications waiting in all (`Queue` x `Workers`), where it had 1024. A program that sets `Workers` sees no change.

### Breaking

- **`notification/webhook`: the default of `SenderConfig.Workers` is 8** (it was 4). One owner still has at most one of them with a request on its way, and at most an eighth of what may wait in all, no less than `Queue`, so 256 by default, as before. With the new default, as many owners as there are workers each with webhooks that do not answer means 8 owners, not 4. Measured with the default `Timeout` (10 s): 4 hosts whose webhooks never answer, held by 1, 3 or 4 owners, while another owner's notification was sent once a second for 20 seconds, or after 1200 notifications were queued for those hosts. With 8 workers, the other owner's notification was delivered within 3 ms in every case. With 4 workers, the case of 4 owners kept it waiting up to 10 s, and nothing was lost in either. Set `Workers: 4` to keep the earlier behaviour.

### Tests

- `notification/webhook` (`sender_internal_test.go`): `TestDefaultWorkers`. Without a configuration, 8 workers run, one owner has one of them, and 2048 notifications may wait in all, 256 of them for one owner. `TestSenderOwnerHasItsShareOfTheWorkers` now runs with the default of 8.
- e2e (`observe_test.go`): `TestChaosRetryPolicy` counts the attempts of each create. With `RetryCreates`, the first attempt of a create that was tried again can reach the store after the second attempt's program was deleted, when its name is free again, and its program stays, as `Config.RetryCreates` and LIMITATIONS.md describe. The test required the number of programs to match the creates exactly and failed when that happened (about once in 400 runs). It now accepts such a program only for a deleted name whose create made more than one attempt, and still requires every program that was kept, no other, unique names, and a conflict only for a create that made more than one attempt.
- e2e (`observe_test.go`): `TestRetriedCreateAppliedAfterDelete`. With `RetryCreates`, the first attempt of a create is held in the store while its caller is told the connection was lost. The second attempt creates the program, which the caller deletes; then the first attempt is answered 201, and its program is the one the store holds.
- `notification/webhook` (`abandon_test.go`): `TestSenderCloseAbandonsACallback` lets the second notification's done function return before it closes the Sender. It counted on the function having returned once it had sent its error, and failed when Close found it still running, which counts as a second callback abandoned (about once in many runs, with the race detector). The done function is now held until the test lets it return, and the test waits until it has. New: `TestSenderCloseAbandonsTwoCallbacks`, a callback of the Metrics and a done function both running at Close are two callbacks abandoned, and none once both return.

### Documentation

- LIMITATIONS.md states the bound on the VTN's calls of `Config.Webhooks` that have not returned, from a hand-off or from the outbox. At most 1 such call per subscriber, and 8 in all, are outstanding. Past that, the subscriber's webhook notifications, or every subscriber's, are refused: a hand-off is dropped and counted (`ServerStats.NotificationsDropped`), and a delivery of the outbox stays recorded until the calls return.
- OBSERVABILITY.md (retries) and LIMITATIONS.md: a repeated create of a program, VEN or resource is answered 409 while the other attempt's object exists; with `RetryCreates`, an object deleted between the attempts can be created again by the earlier attempt.
- The default of `Workers` in the doc comments of `webhook.Sender` and `SenderConfig`, API.md and LIMITATIONS.md. docs/api regenerated.

### Verification

- `make check`.
- gorelease against v0.12.0: no API changes; v0.13.0 is a valid semantic version.

---

## v0.12.0

**Date:** 2026-12-05
**Previous release:** v0.11.0

A minor release for engineering policy 1.9 and 1.10 (CONC-R01, application code off the protocol and shared workers; CONC-R02, a bounded `Close` that accounts for what it leaves behind). The application's code that a component calls without needing an answer from it (the Metrics, the done functions of the webhook sender, the handler of a Logger) no longer runs on the goroutines that deliver, publish, read a connection or answer a query: each component hands it to a goroutine of its own, one call at a time and in order, behind a bounded queue that drops and counts what does not fit. The `Notify` of a subscriber gets a bounded queue of its own, so that one that blocks no longer stops its connection from being read. The VTN bounds what a write waits for (another write of the same object, its store calls, the preparation of its notifications) and answers it without waiting for any hand-off of notifications; it hands the notifications of an object over in the order of its writes on goroutines of its own, the subscribers in turn, behind bounded queues that drop, count and announce what does not fit; it bounds every call of the application's mechanisms and of the outbox's store; and it gives the webhook sender each client's notifications under that client's ID, so that one client's webhooks take at most an eighth of the sender. Every `Close` is bounded, and what a component drops, discards or abandons is counted by a new `Stats` method. No dependency changes; the policy pin stays at 1.7.

Who notices: openadrctl and openadr-interop, and any program that embeds the VTN, the notification types or the advertiser. `Close` of `server.Server`, `mqtt.Subscriber`, `websocket.Subscriber` and `discovery.Advertiser`, which returned nil, returns an error that matches `context.DeadlineExceeded` when it stopped waiting after its bound of 5 seconds, and `webhook.Sender.Close(ctx)` returns `ctx.Err()` whenever its context ended first: a caller that treats every error of `Close` as a failure now sees one where it saw none. The Metrics callbacks and log entries of the webhook sender, the MQTT publisher and subscriber, the WebSocket subscriber, the advertiser and the VTN's outbox are made after the event, not during it: a test that reads its counters or its log right after `Send`, `Publish`, a received notification or a packet that could not be sent has to wait for them, or read `Stats()`, which is up to date when the call that counted returns. A VTN answers 503 to a write that waited 5 seconds (`WriteWait`) for another write of the same object, also when its client set no deadline; at once to a write that finds 16 others waiting for that object; and 504 after 10 seconds (`StoreTimeout`) to a write whose store has not answered, which may still take effect; a client of this module does not repeat a create after that 504. The VTN's notifications, its `OnNotification` and its outbox's deliveries come after the write is answered: a test that looks for them right after the response has to wait for them. A `Notify` that blocks no longer costs its subscriber the connection: what arrives meanwhile waits in a queue of 256, and past that is dropped and counted.

### Breaking

No exported identifier changes or goes; the API changes are additions (see Added). What changes is where the module runs the application's code, what a write of the VTN waits for, and what `Close` returns:

- **`notification/webhook`, `Sender`:**
  - **The Metrics and the Logger's entries run on a goroutine of the Sender's own**, one at a time and in the order they were made, never on a worker and never on the caller of `Send`. At most `SenderConfig.ObservationQueue` (256) wait; past that they are dropped and counted (`SenderStats.ObservationsDropped`). Before, they ran on the worker that made the delivery, or on the caller of `Send` for a full queue, and one that blocked held that worker; two of them could run at the same time. Code that reads its metrics right after `Send` now has to wait for them.
  - **The done function of `SendConfirmed` runs on a goroutine of the Sender's own** for a notification that was queued, one at a time, never on a worker. A notification counts against the queue of its webhook host and of its owner, and against what may wait in all, until its done function has returned: done functions that block fill the queue, and the Sender then drops, instead of holding up deliveries. The done function of a notification that was not queued (the Sender is closed, the queue is full) still runs on the caller's goroutine before `SendConfirmed` returns.
  - **A `SenderConfig.HTTPClient` is called on a goroutine of its own.** A request that has not returned a second after the request's `Timeout` is abandoned and counted (`SenderStats.AbandonedRequests`), and the attempt fails and is tried again as any failure. One that panics or calls `runtime.Goexit` fails the attempt and is logged as callback `SenderConfig.HTTPClient`. The default client (`HTTPClient` nil) is called on the worker, as before.
  - **`Close(ctx)` returns `ctx.Err()` whenever its context ends first.** It then cancels the requests on their way, gives up what waits (the done functions are still called, on the Sender's goroutine, with an error that matches `openadr.ErrClosed`), discards the Metrics callbacks and log entries still waiting (`ObservationsDiscarded`) and abandons one that runs (`AbandonedCallbacks`). Before, it could return nil once the workers were idle after its context ended, and it abandoned a worker held by a callback; no worker runs a callback now. A `Close` from a Metrics callback, the Logger's handler or a done function still returns nil at once, and the Sender finishes in the background.
- **`notification/mqtt`:**
  - **The Metrics and the Logger's entries of a `Publisher` and a `Subscriber` run on a goroutine of their own**, one at a time and in order, not on the goroutine that publishes, a connection's reader or the caller of `Publish`. At most 256 wait; past that they are dropped and counted (`ObservationsDropped`). `OnReceived` runs just before `Notify`, on its goroutine. `Publish` on a full queue counts the drop at once (`PublisherStats.Dropped`) and no longer calls `OnDropped` or the Logger on the caller's goroutine. A `Close` from `OnDropped` therefore no longer waits, and returns nil at once as from the other callbacks.
  - **`Publisher.Close(ctx)`**, when its context ends, gives up and counts what is queued and a PUBLISH waiting for its acknowledgement (`PublisherStats.Discarded`), waits for the Publisher's own goroutine (which, until v0.14.0, also made the connection attempts and with them ran the callbacks of `Broker.TLS`), and then for the callbacks handed over before, within ctx: those still waiting are discarded and one that runs is abandoned, both counted. Before, it returned as soon as the Publisher was held in a callback, and the Publisher's goroutine ended only once that callback returned.
  - **A `Subscriber`'s connection reader no longer calls `Notify`.** What it receives waits in a queue (`SubscriberConfig.Queue`, 256) for one goroutine that calls `OnReceived` and `Notify`, one notification at a time and in order. A notification is acknowledged to the broker (QoS 1) when it is queued, or dropped, not when `Notify` has returned. One that arrives while the queue is full is dropped, counted (`SubscriberStats.Dropped`), logged and reported to `Metrics.OnDropped`. A `Notify` that blocks no longer stops the keep-alive: before, the connection was given up after one and a half keep-alive periods.
  - **A `Notify` or `OnReceived` that panics or calls `runtime.Goexit` costs that call only**, and the connection is kept. Before, a `runtime.Goexit` ended the connection and the Subscriber connected again.
  - **`Subscriber.Close()` is bounded**: it is the new `Shutdown` with a context of 5 seconds. When a `Notify` or another callback still runs then, it is abandoned and counted (`SubscriberStats.AbandonedCallbacks`), and `Close` returns `context.DeadlineExceeded`. Before, it waited for `Notify` without bound. Notifications received and not yet handed to `Notify` when `Close` begins are discarded and counted (`SubscriberStats.Discarded`). A `Close` from `Notify`, a Metrics callback or the Logger's handler returns once the Subscriber has stopped receiving, without waiting for the callbacks.
  - **`Ready` also waits**, within its context, until the callbacks handed over before it, `OnConnected` of that connection among them, have been made.
- **`notification/websocket`, `Subscriber`:** the same as the MQTT `Subscriber`: `OnConnected`, `OnDisconnected` and the Logger's entries on a goroutine of their own (256, dropped and counted); `Notify` and `OnReceived` on a goroutine of their own behind `SubscriberConfig.Queue` (256), past which a notification is dropped, counted (`Stats.Dropped`) and logged (the WebSocket `Metrics` has no `OnDropped`); a `Notify` that blocks no longer lets the idle timer close the connection, and the VTN no longer disconnects such a client for reading too slowly; a `Notify` that ends with `runtime.Goexit` costs that call only; `Close()` is `Shutdown` with 5 seconds and returns `context.DeadlineExceeded` when it abandoned a callback (before, it waited without bound), and discards what was received and not yet handed to `Notify`; `Ready` waits for the callbacks handed over before it.
- **`server`:**
  - **A write waits for another write of the same object for at most `Config.WriteWait`** (5 seconds), and within its request's context, and is then answered 503. Before, it waited as long as its request's context let it, which `net/http` does not bound. At most 16 writes wait for one object (or for the ven of a resource, or the quota of a client); one more is answered 503 at once. The 503s carry a detail: `another write of the same object did not end in time`, `too many writes of the same object are waiting`.
  - **The store calls of a write run on a goroutine of their own, for at most `Config.StoreTimeout`** (10 seconds) and within the request's context: its look-up of the stored object, what `admit` reads, `Config.Now` for the time of the object, the quota count and the `Create`, `Update`, `UpdateIf` or `Delete`. When they have not returned by then, the write is answered 504 (as a gateway that got no answer, so that a client does not take it for a refusal and repeat a create) with the detail `the store did not answer in time; the write may still take effect` and counted (`ServerStats.UncertainWrites`). It keeps its reservations until the store returns; when the store then succeeds, its notifications are sent, in order with the other writes of the object, and when it fails, none are. Before, the request waited for the store however long it took. A store that panics or calls `runtime.Goexit` in time still ends the request as before.
  - **A write no longer waits for any hand-off of notifications.** It is answered once its store calls are done (or with 504 at `StoreTimeout`) and its notifications are prepared. The notifications of an object are handed over in the order of its writes on goroutines of the VTN's own: at most 8, one per subscriber at a time, the subscribers in turn. Before, a write handed over its own notifications, and those of later writes of the object that were ready, before it was answered, so that a slow `Send`, `Publish` or `OnNotification` held up the answer of that write and the notifications of the object after it. The notifications of one write for one subscriber wait with those of at most 63 other writes of the same object, those of at most 2048 writes (an eighth of all) for one subscriber, and those of 16384 writes in all; past that the subscriber's own oldest are dropped (when all is full, those of the subscriber with the most waiting), counted (`ServerStats.NotificationsDropped`) and announced before the next one handed over for that object and subscriber (`NotificationLossMetrics.OnNotificationsLost`, and a warning with `lost_before`). `Shutdown` first lets them be handed over, and the outbox take up what was posted to it (the sender's answers, the deliveries just recorded), for up to 2 seconds and within its context; what still waits then is discarded and counted (`HandoffsDiscarded`), and what the outbox recorded stays recorded.
  - **`Send`, `SendFor` and `SendConfirmed` of `Config.Webhooks`, and `Publish` of the MQTT `Publisher`, are called on a goroutine of their own, for at most `NotificationTimeout`**, when they hand a notification over. One that has not returned by then is given up and counted (`AbandonedCalls`), and until it returns no other call of that mechanism is made for the same subscriber, nor of `Config.Webhooks` for another while 8 subscribers each have one (`Publish`, to the application's own broker, is held up for all): those notifications are dropped and counted (`NotificationsDropped`). `webhook.Sender` and `mqtt.Publisher` return at once.
  - **`OnNotification` runs on the VTN's goroutine of observations**, one call at a time with the VTN's log entries, after the notification was handed over, and after the write may have been answered; at most 256 wait, past which they are dropped and counted (`ObservationsDropped`). Before, it ran on the goroutine of the write that handed the notification over, and one that blocked held that write's answer.
  - **The preparation of a write's notifications is bounded by `Config.NotificationTimeout`** (10 seconds). Each decision of the `Authorizer` about a notification and each read of the store it needs (the subscriptions, the vens and their targets, the event of a report), and with an `Outbox` the `Config.Now` that dates each record, is made on a goroutine of its own; a notification whose clock has not answered by then is sent once, unrecorded. A decision that has not come by then refuses the notification (`ServerStats.NotificationsUndecided`), and one that comes later is reported to `OnAuthorization` as `ended`; a read that has not returned costs the notifications that need it, which are logged as `notification failed`. Both are counted in `ServerStats.AbandonedCalls`.
  - **`PUT` and `DELETE /subscriptions/{id}` reserve the subscription**, as the other writes reserve their object: two writes of one subscription no longer interleave, and they are subject to `WriteWait`, the limit of 16 waiting and `StoreTimeout`.
  - **With an `Outbox`, everything the outbox does is directed from one goroutine of its own, and each of its calls of the application's code runs on a goroutine of its own, within a bound of the VTN's.** The done function it gives the sender only hands the answer over; forgetting a delivery, its log entries and handing over the next delivery of the callback URL follow on the outbox's goroutine, which takes the clients in turn, one step of a delivery each. Its calls of the `Outbox` and the `Store` are given up after `StoreTimeout` or when `Shutdown` begins, whether or not they honour their context (before, they were made on the outbox's goroutine with `context.Background()`, and one that did not return held up every delivery); its calls of the sender after `NotificationTimeout`; `Config.Now` after a second. A call given up is counted (`AbandonedCalls`), and until it returns no other call of its kind is made (of the sender: for the same subscriber, and for another while 8 subscribers each have one): what is recorded stays recorded and is delivered once it has. Recording a notification (`AddDelivery`) is bounded the same way: one that has not returned is not sent now, logged, and taken up by the outbox if it was recorded after all; while it has not returned, the notifications that follow are sent once, unrecorded. Its log entries are written on a goroutine of the VTN's own, 256 at most waiting, past which they are dropped and counted (`ServerStats.ObservationsDropped`).
  - **`Close` is bounded.** It is the new `Shutdown` with a context of 5 seconds, and returns `context.DeadlineExceeded` when it stopped waiting for the outbox, the hand-offs, a WebSocket or a log entry, which it counts (`ServerStats.ShutdownAbandoned`); a call of the outbox or a hand-off that does not return is given up at once and counted (`AbandonedCalls`). Before, it always returned nil, waited without bound for the outbox and every WebSocket, and was not to be called from the callbacks it waited for. It may now be called from any callback, and is bounded there as anywhere else.
  - **A `WebhookSender` that also has `SendFor`**, as `*webhook.Sender` does, is handed every webhook notification with it, with the client ID of the subscription as the owner; without an `Outbox` its done function does nothing.
- **`client`:** a call that needs a token no longer waits on a lock held across discovery and the token request. One token request runs at a time, on a goroutine of its own; every call that needs it, the one that started it included, waits for it only until its own context ends and then returns its context's error (`context.DeadlineExceeded` also matches `openadr.ErrTimeout`). The request is no longer cancelled with the context of the call that started it: it runs with that context's values, for at most 30 seconds (less when the `http.Client` has a shorter `Timeout`), and a token it gets after every caller gave up is kept for the next call. Its failure is returned to every call that waited for it, and the next call asks again, as before.
- **`auth`:** `JWTConfig.Now` and `IssuerConfig.Now` are no longer called with the validator's or the issuer's lock held. `Issuer.Validate` reads the clock once, before it looks the token up; `JWTValidator` reads it, for a token with a key ID it does not know, with the lock released and checks again under it.
- **`discovery`, `Advertiser`:** the handler of `Advertisement.Logger` no longer runs on the goroutines that answer queries and announce: its entries are handed to a goroutine of their own, one at a time and in order, at most 64 waiting, past which they are dropped and counted. `Close` waits up to 5 seconds for the handler to take what waits; then it discards it, abandons a call of the handler that runs (both counted) and returns an error that matches `context.DeadlineExceeded`, and so does every later `Close`. Before, it returned nil, and waited without bound for a handler that blocked. `Close` may now be called from the Logger's handler.

### Added

- **`server.Config.WriteWait`, `StoreTimeout` and `NotificationTimeout`**: the bounds above, 5, 10 and 10 seconds when zero or less.
- **`(*server.Server).Shutdown(ctx)`**: lets the VTN hand over the notifications waiting and its outbox take up what was posted to it, for up to 2 seconds, then discards and counts what is left; ends the WebSockets, the outbox and the VTN's log entries, waits for them until ctx ends, and then counts what it left and returns `ctx.Err()`. `Close` is `Shutdown` for 5 seconds.
- **`(*server.Server).Stats()`** and **`server.ServerStats`**: `AbandonedCalls`, `UncertainWrites`, `ReservationTimeouts`, `ReservationsRefused`, `NotificationsUndecided`, `NotificationsDropped`, `HandoffsDiscarded`, `ObservationsDropped`, `ObservationsDiscarded`, `ShutdownAbandoned`.
- **`server.NotificationLossMetrics`** (`OnNotificationsLost(object, lostBefore)`), an optional extension of `Metrics`, and **`server.MetricsExtensions.NotificationLoss`**.
- **`(*webhook.Sender).SendFor(owner, callbackURL, bearerToken, body, done)`**: `SendConfirmed` for a notification of an owner. The notifications of one owner have at most an eighth of the workers (at least one) with a request on their way, and take at most an eighth of what may wait in all (no less than `Queue`). When what may wait is full in all, a notification takes the place of the newest waiting notification of the owner with the most waiting, if that owner has more than one more waiting than the notification's owner; that one is dropped (counted, logged, `OnDropped`, and its done function told that the queue is full). `SendConfirmed` is `SendFor` without an owner, and `Send` is unchanged.
- **`webhook.SenderConfig.ObservationQueue`**, **`(*webhook.Sender).Stats()`** and **`webhook.SenderStats`**: `Delivered`, `Failed`, `Dropped`, `AbandonedRequests`, `ObservationsDropped`, `ObservationsDiscarded`, `AbandonedCallbacks`.
- **`(*mqtt.Publisher).Stats()`** and **`mqtt.PublisherStats`**: `Published`, `Dropped`, `Discarded`, `LateAcks`, `ObservationsDropped`, `ObservationsDiscarded`, `AbandonedCallbacks`.
- **`mqtt.SubscriberConfig.Queue`**, **`(*mqtt.Subscriber).Shutdown(ctx)`**, **`(*mqtt.Subscriber).Stats()`** and **`mqtt.SubscriberStats`**: `Received`, `Delivered`, `Dropped`, `Discarded`, `LateAcks`, `ObservationsDropped`, `ObservationsDiscarded`, `AbandonedCallbacks`.
- **`websocket.SubscriberConfig.Queue`**, **`(*websocket.Subscriber).Shutdown(ctx)`**, **`(*websocket.Subscriber).Stats()`** and **`websocket.Stats`**: the fields of `mqtt.SubscriberStats` but `LateAcks`.
- **`(*discovery.Advertiser).Stats()`** and **`discovery.AdvertiserStats`**: `SendFailures`, `ReceiveFailures` (counted with or without a Logger), `LogEntriesDropped`, `LogEntriesDiscarded`, `AbandonedLogCalls`.

### Fixed

- **`client`:** a transport of `Config.HTTPClient` that panics or calls `runtime.Goexit` during the token request fails that request, with an error that says so, for every call that waited for it. Before, a panic there was not recovered and ended the program.
- **`discovery`:** a `Close` from the Logger's handler no longer waits for itself without end; it was documented as not allowed.

### Tests

- `notification/webhook` (`fairness_test.go`): `TestSenderBlockedLoggerHoldsNoWorker` and `TestSenderBlockedMetricsHoldNoWorker` (C1, C8: with the Logger's handler or `OnFailed` blocked, another webhook is delivered), `TestSenderOwnerHasItsShareOfTheWorkers` (C1, C5: with the default configuration, two owners with two webhooks each that do not answer leave another owner's notification delivered within 2 seconds, three rounds over, and each of them never has more than one request on its way), `TestSenderOwnerShareGrowsWithTheWorkers` (C5: with 16 workers an owner has two), `TestSenderOwnerHasItsShareOfTheQueue`, `TestSenderFullQueueMakesRoomForAnotherOwner`, `TestSenderFullQueueWithoutALargerBacklog` (C5), `TestSenderBlockedDoneHoldsItsShare` (C1, C5), `TestSenderHTTPClientThatDoesNotReturnIsAbandoned` (C1, C6), `TestSenderHTTPClientThatPanics` (C10), `TestSenderCloseAbandonsADoneFunction` (C11). `TestSenderCloseAbandonsACallback` (C1, C8, C11: a blocked `OnDelivered` holds no worker; `Close` returns the context's error and counts it), `TestSenderCloseFromTwoCallbacks`, `TestSenderCallbacksThatDoNotReturnNormally` and `TestSenderMetricsDroppedAndClosed` (what is reported and what is discarded add up to what was given up) are rewritten for callbacks that run one at a time, after the event.
- `notification/mqtt` (`isolation_test.go`, `abandon_test.go`): `TestPublisherObserverDoesNotHoldPublishing` (C1, C8), `TestPublisherCloseAbandonsACallback` (C1, C11), `TestSubscriberReaderKeepsReadingWhileNotifyBlocks` (C1), `TestSubscriberCloseIsBoundedWhileNotifyBlocks` and `TestSubscriberShutdownReturnsWhenItsContextEnds` (C11), `TestSubscriberGoroutinesBoundedAcrossReconnects` (C6), `TestSubscriberQueueOverflowCounted` and `TestPublisherObservationsBounded` (C5), `TestSubscriberNotifyFailureKeepsConnection` (C10), `TestSubscriberBlockedLoggerDoesNotHoldReceiving` and `TestPublisherBlockedLoggerDoesNotHoldPublishing` (C8), `TestSubscriberReceiveAfterShutdown`. `TestPublisherCloseFromOnDroppedDoesNotWait` (C4) replaces `TestPublisherCloseFromOnDroppedWaits`. `TestMetrics`, `TestLateAcksAreCounted`, `TestSubscriberOnLateAckCallsClose` and others wait for the callbacks, which now come after the event.
- `notification/websocket` (`isolation_test.go`, `paths_test.go`): `TestReaderKeepsReadingWhileNotifyBlocks` (C1), `TestCloseIsBoundedWhileNotifyBlocks` (C11), `TestQueueOverflowCounted` (C5), `TestCloseFromCallbacks` (C4), and `TestConfig`, `TestWithoutVTN`, `TestDialThatDoesNotReturnNormally`, `TestShutdownWhileDialBlocks`, `TestDialThatClosesAndConnects`, `TestOnReceived`, `TestReceiveAfterClose`, `TestConnectionLost`.
- `server` (`handoff_test.go`, `outbox_bound_test.go`): `TestBlockedNotificationHookHoldsNoWriteOfItsObject` (C1, C8: while `OnNotification` blocks for an object, a later write of it is answered within its bound and both notifications go out in order), `TestBlockedMechanismHoldsNoWrite` (C1, C6: a `Send` or `Publish` that does not return holds no write, is given up at `NotificationTimeout`, counted, and called no more until it returns), `TestHandOffsWaitingAreBounded` (C5: 101 writes while a hand-off waits; 36 dropped, counted and announced with `lostBefore` 36; the rest in order), `TestHandOffsWaitingAreFullInAll` (C5: past what may wait in all, a notification is dropped, counted and announced at once, or after the one of its object being handed over), `TestShutdownHandsOverWhatWaits` and `TestShutdownLetsTheOutboxTakeUpTheAnswers` (C11: with the mechanism healthy, what waited when `Shutdown` began is handed over and the delivered notifications are forgotten; nothing is discarded), `TestShutdownDiscardsTheHandOffsWaiting` (past the bound of the drain, what waits is discarded and counted) and `TestShutdownIsBoundedWhileAHandOffRuns` (C11), `TestOneSubscribersBacklogLeavesOthersTheirPlace` and `TestSubscriberAtItsShareDropsItsOwn` (C5: the hand-offs waiting are shared by subscriber), `TestOneSlowCallbackURLHoldsUpOnlyItsSubscriber` and `TestOutboxSlowCallbackURLHoldsUpOnlyItsSubscriber` (C1, C5: a sender that does not return for one subscriber's callback URL is given up on for that subscriber only; another subscriber's notifications are all delivered), `TestGateByOwner`, `TestOutboxRoundThatFails`, `TestOutboxReadThatDoesNotReturn` and `TestOutboxRecordingThatDoesNotReturn` (C1, C6: an outbox call that ignores its context is given up at `StoreTimeout`, counted, made no more until it returns, and holds up no write and no other mechanism), `TestOutboxServesTheClientsInTurn` (C5: with a store that takes 10 ms a call, a client with 200 callback URLs that never answer or want each notification again leaves another client's notification delivered within a second). `TestCloseIsBoundedWhileTheOutboxIsStuck` now finds `Close` returning at once, the stuck read given up and counted; `TestNotificationHookDoesNotHoldUpOthers` and `TestNotificationHookCallsTheVTN` find the notifications handed over before `OnNotification`; the tests that read what was notified right after a response wait for the hand-offs.
- `server` (`bounds_test.go`, `bounds_paths_test.go`): `TestNotificationsFollowTheOrderOfWrites` (C1, C8), `TestCloseIsBoundedWhileTheOutboxIsStuck` and `TestShutdownEndsTheStoreCallsOfTheOutbox` (C11), `TestSenderAnswerRunsNothingOnTheSenderGoroutine` (C1, C8), `TestWriteWaitBoundsTheWaitForAnObject` (C1, C5), `TestAtMostSixteenWritesWaitForAnObject` (C5), `TestUncertainWriteKeepsItsObjectReserved` and `TestUncertainWriteThatFails` (C7, C9), `TestNotificationDecisionsAreBounded`, `TestNotificationReadsAreBounded` and `TestNotificationClockIsBounded` (C1, C7), `TestWebhooksAreHandedOverWithTheirOwner` (C5), `TestOutboxAbandonsASlowClock` (C6), `TestShutdownWhileAWebSocketEnds` (C11), and `TestReadsAreNotifiedAtOnce`, `TestCreateIsAdmittedAgainUnderItsReservation`, `TestWritesOfNothing`, `TestPublishingWhenTheVENsCannotBeRead`, `TestDescribingAReportThatDoesNotReturnNormally`, `TestNotificationDecisionThatGoexits`, `TestSenderAnswerAfterShutdown`, `TestRecordingANotificationThatFails`, `TestOutboxReadOfAURLThatFails`. `TestLimitsUnderConcurrency` tries again the creates answered 503 by the limit of 16 waiting, and still finds exactly 5 created.
- `server` (`commit_internal_test.go`, `reserve_test.go`): `TestCommitOfAStoreThatGoexits`, `TestCommitOfAStoreThatFailsAfterItWasGivenUp` (C7, C10: a store call that panics or calls `runtime.Goexit` after its write was answered 504 is reported, and its reservations are released), `TestCommitOfAStoreThatReturnsAsItsTimeRunsOut` (C7), `TestRaise`, `TestUnavailableErrors`, `TestShutdownCountsAnObservationLeftRunning` (C11), `TestSubscriptionUpdateThatTheStoreFails`. `notification/webhook`: `TestFinishAfterTheDoneLaneClosed` (C11).
- `client` (`token_flight_test.go`): `TestTokenRequestHoldsNoOtherCall` (C1, C5: while the token endpoint holds the one token request, a call with a 300 ms deadline returns within it), `TestTokenRequestFailureIsShared` and `TestTokenRequestFailures` (the failure of the one request reaches every call that waited for it), `TestTokenRequestTransportPanics` (C10). `TestEach` covers `client.Each` in the package. `TestRetry` has a create answered 504 by a VTN whose store did not answer in time: it is not repeated (C7).
- `auth` (`clock_lock_test.go`): `TestJWTClockHoldsOneValidation` and `TestIssuerClockHoldsOneValidation` (C1).
- `discovery` (`guard_test.go`): `TestBlockedLoggerDoesNotStopAnswers` (C1, C8, C11), `TestCloseFromTheLogger` (C4), `TestStatsWithoutLogger`.
- `e2e`: `TestBlockedSenderLogHoldsNoOtherVEN`, `TestBlockedVTNLogHoldsNoOtherVENWithOutbox` and `TestBlockedPublisherMetricsHoldNoOtherVEN` (C1, C8: a log handler or `OnPublished` that blocks on what one VEN's notifications cause holds up no other VEN's), `TestWebSocketSubscriberStuckNotifyKeepsConnection` (a `Notify` that blocks: 600 notifications read, the overflow dropped and counted, delivery resumed on the same connection). `TestMetricsAreNotBehind` waits for the VTN's `OnNotification`, which now comes after the hand-off, to count what the clients read. `TestWebSocketSlowClientAndReconnect` shows the VTN's disconnection of a client that reads too slowly with a `NotificationStream` that does not read, since a `Subscriber` whose `Notify` blocks now keeps reading.
- `internal/lane`, the queue of calls the components above share: `TestOrderAndIdle`, `TestBoundAndRequiredCalls` (C5), `TestCallsThatDoNotReturn` and `TestGoexitLastCall` (C10), `TestReportThatFails`, `TestClose` (C11), `TestCloseAndFlushFromACall` (C4), `TestFlushContext`, `TestOwn`; `internal/guard`: `TestWithin`.

### Documentation

- The new and changed doc comments of `webhook.Sender`, `SenderConfig`, `Metrics`; `mqtt.Publisher`, `Subscriber`, `SubscriberConfig`, `Metrics`; `websocket.Subscriber`, `SubscriberConfig`, `Metrics`; `server.Config`, `WebhookSender`, `ConfirmingSender`, `Server.Shutdown`; `discovery.Advertisement.Logger`, `Advertiser.Close`; `storage.Store` (on which goroutine and with which bounds the VTN calls it). docs/api regenerated.
- API.md (the new configuration, `Stats`, `Shutdown`, `SendFor`, concurrency, limits), LIMITATIONS.md, OBSERVABILITY.md (where callbacks and log entries run, counters), ERRORS.md (the new 503s, `Close` errors, the token request), ARCHITECTURE.md (notifications in the order of writes, the outbox's goroutine), TESTING.md (callback isolation, C1 to C12; store writes; L10 to L12, L15).

### Verification

- `make check`.
- gorelease against v0.11.0: compatible changes only (the additions above in `discovery`, `notification/mqtt`, `notification/webhook`, `notification/websocket` and `server`); v0.12.0 is a valid semantic version

---

## v0.11.0

**Date:** 2026-12-04
**Previous release:** v0.10.0

A minor release for engineering policy 1.8 (CONC-R01, application code outside internal locks; CONC-R02, bounded impact of application code). The VTN no longer holds a lock of its own across the application's store: a create, update or delete reserves only what it reads and writes, so a store write that blocks holds its own request and object and no other write. `webhook.Sender.Close(ctx)` and `mqtt.Publisher.Close(ctx)` keep the contract they document: they return when their context ends, also while a callback of the application blocks. One addition (`storage.Conditional`); no dependency changes; the policy pin stays at 1.7.

Policy 1.8 findings ([gap assessment](https://github.com/otfabric/engineering/blob/main/audit/reviews/policy-1.8/go-openadr.md)): OADR-1 (priority P1) is closed. OADR-3 (priority P0) is mitigated, not closed: the bounded `Close(ctx)`, which the assessment gives as its first step, is done; the Metrics, done functions and the Logger still run synchronously on the Sender's workers and the Publisher's goroutine, so one that blocks still holds them (the staged move to asynchronous, counted delivery is a later minor). Still open: OADR-2 and the other findings of the assessment.

### Breaking

No exported identifier changes or goes. What changes is when the VTN calls the store, for an application whose `storage.Store` relied on it:

- **Store writes of unrelated objects are no longer one at a time.** Before, one server-wide lock was held across every create, update and delete, from the look-up of the stored object to the write, and one more across every create that `Limits` counts. Now a write reserves the object it replaces or deletes, the ven of a resource it creates or replaces, and, for a counted create, the quota of that client for that kind; writes whose reservations differ reach the store at the same time. A `Store` must already be safe for concurrent use; one that relied on the VTN for writes one at a time must now do that itself.
- **A write that needs a held reservation waits only as long as its request's context lets it**, and is then answered 503 (`openadr.ErrUnavailable` for a client of this module). Before, it waited in the lock however long the store took, also after its client had gone.
- **A store may call the VTN**, also to write, while it stores, except to write what the write in progress reserved (that waits until its own context ends). Before, every such write deadlocked.
- **A collection that implements `storage.Conditional` is updated with `UpdateIf`**, and an update of an object that was written since the VTN read it is answered 409. `storage.Memory` and `storage.File` implement it. Before, such a write was overwritten.

### Added

- **`storage.Conditional`**, an optional extension of `storage.Collection`: `UpdateIf(ctx, v, modified)` replaces an object only while its `Metadata.Modified` is `modified`, and otherwise returns a `*storage.ConstraintError`. `storagetest.Run` checks a store whose collections have it.

### Fixed

- **`webhook.Sender.Close(ctx)`** returns `ctx.Err()` once its context has ended and each worker has stopped or is in a callback of the application (the Metrics, a done function, the Logger's handler, the `SenderConfig.HTTPClient`). Before, it went on waiting for the workers without bound after the context ended. A worker held by a callback is abandoned: it stays counted until the callback returns, then gives up what is left without another request and ends. Done functions and `OnFailed` for what is given up may now run after `Close` returned. A worker in the library's own code is still waited for.
- **`mqtt.Publisher.Close(ctx)`** returns `ctx.Err()` once its context has ended and the Publisher has stopped or is held by a callback (the Metrics, the Logger's handler, `OnLateAck`). Before, it waited for the callback without bound. Once the callback returns, the Publisher publishes nothing more.
- `webhook.Sender.Close` no longer starts a goroutine per call to wait for the workers.

### Tests

- `server`: `TestStoreWriteHoldsOnlyItsObject` (C1: while a program is stored by a store that blocks, other programs, vens and reads are served), `TestStoreThatWritesThroughTheVTN` (C2), `TestConflictingWriteWaitsWithinItsContext` (C5: an update, a delete, a resource create, a counted create and a subscription that wait for a held reservation are answered 503 when their context ends; another client's create goes on), `TestWriteToAPathWithoutAnID` and `TestConditionalStoreFencesUpdates` (C9). The first two fail at v0.10.0 (the test times out). `server/storage`: the new `Conditional` subtest of `storagetest.Run` checks `UpdateIf` of every collection that has it, for `Memory` and `File` (with a reopen).
- `TestSenderCloseAbandonsACallback`, `TestSenderCloseWaitsForItsOwnWork` (`notification/webhook`) and `TestPublisherCloseAbandonsACallback` (`notification/mqtt`): C1, C11. With `OnDelivered` or `OnPublished` held, `Close` with an ended context returns `context.Canceled`; the abandoned callback is counted and is the only goroutine left; once released, nothing more is sent and no goroutine remains (the package's leak check). Both "abandons" tests fail at v0.10.0 (`Close` does not return).
- `TestCloseDoesNotSendWhatIsQueued` waits for the give-up of the queue, which may now end after `Close` returned.

### Documentation

- `webhook.Sender.Close`, `mqtt.Publisher.Close`; API.md, LIMITATIONS.md, TESTING.md (L15).
- `storage.Store` (what the VTN reserves, and that it calls the store with no lock held), `storage.Conditional`; API.md (concurrency, `Limits`, the storage package), LIMITATIONS.md, TESTING.md (store writes). docs/api regenerated.

### Verification

- `make check`.
- gorelease against v0.10.0: compatible changes (`storage.Conditional`); v0.11.0 is a valid version.

---

## v0.10.0

**Date:** 2026-11-30
**Previous release:** v0.9.1

Engineering policy 1.7: decision points the application defines (SEC-R02) and the facts it is told about them (OBS-R02). The API changes are additions only (gorelease against v0.9.1: compatible). Nothing that is unset changes what a VTN, a client or a handler does or costs.

### Added

- **`server.Config.Authorizer`**, a supplemental decision point (`server.Authorizer`, `server.AuthorizationRequest`, `server.NotificationDecision`). It is asked once for every operation, after the VTN's own checks (token, scope, `Limiter`, path, body, the object the client may see, the access rules of a write) and before any effect, with the client ID and scopes the `Validator` returned, the remote address, the operation, the object type and ID, a copy of the object and a copy of the query. It is also asked before each notification by webhook or WebSocket and before each message to the MQTT topics of one VEN. It can only refuse. Its error selects a Problem answer: 400, 401, 404, 409, 429, 500 or 503 for the sentinels of `openadr`, and 403 for any other error. The text of the error is never sent. A refused notification is dropped and the subscription kept. A panic refuses with 500. An allow after `Close`, or after the client went away, refuses with **`server.ErrDecisionEnded`** (503, matches `openadr.ErrUnavailable`).
- **`server.Config.OnAuthorization`** (`server.AuthorizationDecision`, `server.DecisionOutcome`) receives every decision. **`server.Config.OnRequestDone`** (`server.RequestReport`, `server.RequestOutcome`) receives what became of every request: answered, not answered, unauthenticated, validator failed, scope, limited, forbidden, hidden, refused or decision ended. The two are joined by a request ID. `OnAuthorization` without an `Authorizer` is a configuration error.
- **`(*server.Server).MetricsExtensions()`** says which of `NotificationMetrics` and `SocketMetrics` the configured `Metrics` implements. A wrapper that embeds a `Metrics` implements neither, and so silently loses those callbacks.
- **`webhook.Handler.Authorize`** (`webhook.NotificationRequest`) is asked after the bearer token and the decoding, before `Notify`. It gets a copy of the notification, whether the token was checked, and the connection's remote address and TLS state. A refusal answers 403, or 503 for an error that matches `openadr.ErrUnavailable`. A panic answers 500. An allow after the request ended answers 503 (**`webhook.ErrDecisionEnded`**). **`webhook.Handler.OnNotification`** (`webhook.NotificationReport`, `webhook.NotificationOutcome`) receives what became of every request.
- **`auth.IssuerConfig.OnToken`** (`auth.TokenReport`, `auth.TokenOutcome`) receives what became of every request of the token endpoint: the outcome, the status, the client ID claimed (cut to 256 bytes) and whether it authenticated, and the scopes issued. It never gets a secret or a token.
- SECURITY.md has a section on decision points: which are delegated and which supplemental, what identity each sees, what a failure does, and what a decision grants. LIMITATIONS.md lists what the decision points do not cover. OBSERVABILITY.md has a section on the security-relevant facts. ERRORS.md maps refusals to answers. API.md and `docs/api` (regenerated) cover the new API.

### Changed

- **A `Validator` that panics is answered 500**, where `net/http` closed the connection before. One that accepts a token after the request's context ended is answered 503, and the request has no effect.
- **A `Limiter` that panics is answered 500**, and the request has no effect.
- **A verification by `WebhookSender.Verify` that succeeds after the client went away stores no subscription**; the request is answered 503.
- **`Metrics` callbacks of the VTN, `WebhookSender.Send` and `MQTTPublisher.Publish` run on a goroutine of their own while the request waits.** So a callback that calls `runtime.Goexit` no longer ends the request or cuts the notifications short. This costs a goroutine per call, and only when they are configured.
- Who notices: only an application whose `Validator`, `Limiter` or callbacks panic, call `runtime.Goexit` or return after the client left. Each now gets the documented answer instead of a dropped connection, a request that took effect late, or a component that stopped. No consumer has to change. openadrctl (v0.7.2) and openadr-interop (v0.6.0) can take v0.10.0 when they next update; neither needs to change in lockstep.

### Fixed

- **Application code that calls `runtime.Goexit` no longer stops the component that called it.** `recover` does not see `runtime.Goexit`, and in these places it ended a goroutine that the module needed:
  - **VTN:** a `WebhookSender.Verify` that ends this way counts as not verified, and a request with more callback URLs than are verified at a time is still answered. With an `Outbox`, the outbox loop starts again and the callback URL being delivered is released. `OnSocketOpened` gives the connection back.
  - **Webhook sender:** a worker starts again, and an `http.Client` transport that panics or ends this way fails the attempt. Before, a panic in the transport was not recovered.
  - **WebSocket and MQTT subscribers:** they reconnect, and `Close` returns.
  - **MQTT publisher and connection reader:** they go on.
  - **`auth.JWTValidator`:** a key-set fetch that ends this way lets the next fetch happen. A panic in its `HTTPClient` transport fails the fetch, where it was not recovered before. So does a `JWTConfig.Now` that does not return normally when a fetch ends.
- An `OnNotification` of the VTN's `NotificationMetrics` that ends this way no longer cuts a fan-out short or leaves a WebSocket queue slot taken. A `Send`, `Publish` or `OnResponse` that ends this way no longer cuts the notifications or the answer short.

### Tests

- `server/authorize_test.go` covers the Authorizer:
  - `TestAuthorizerRefuseAllSweep` sends every operation of the VTN to an Authorizer that refuses everything. Each operation is asked about once, answered with a 403 Problem, and stores, verifies, notifies and publishes nothing.
  - `TestAuthorizerSweepAllows`: an Authorizer that allows changes nothing.
  - `TestAuthorizerRefusals`: every sentinel maps to its status.
  - `TestAuthorizationRequest`: what the Authorizer is asked.
  - `TestAuthorizerSupplemental`: it cannot widen what the VTN allows.
  - `TestAuthorizerNotifications`: webhook, WebSocket and the topics of a VEN.
  - `TestAuthorizerPanicAndGoexit`, `TestAuthorizerLateDecision` (after `Close` and after the client left), `TestAuthorizerBlockingHoldsItsRequest`.
  - `TestCrossVENAccess`: one VEN cannot read, change or delete another's VENs, resources, reports, subscriptions or topics, and is answered 404.
  - `TestValidatorFailures`, `TestLimiterFailures`, `TestRequestNotAnswered`, `TestRequestReportAnonymous`, `TestDecisionObserversThatPanic`, `TestMetricsExtensions`, `TestOnAuthorizationNeedsAuthorizer`.
  - `server/paths_test.go`: an object the VTN cannot encode, the topics of a ven the store cannot read, an update whose new callback URL is not verified, URLs still waiting to be verified when the client goes away, an outbox that cannot record, and an Authorizer without `OnRequestDone`.
- `server/goexit_test.go` and `TestOutboxCallsThatGoexit` cover Goexit in the VTN:
  - `TestVerifyThatDoesNotReturn` (one and six URLs), `TestVerifyAfterTheRequestEnded`.
  - `TestCallbacksThatDoNotReturnOnTheRequestPath`: `OnRequest`, `OnResponse`, `OnNotification`, `Send`, `Publish`.
  - `TestSocketMetricsThatDoNotReturn`.
  - `TestOutboxCallsThatGoexit`: every outbox call.
- `TestServeHTTPAllocationBudgetUnset` holds a request to a VTN with nothing optional configured to the allocations of v0.9.1 (`server/budget_test.go`, per Go release).
- Same-package tests:
  - `notification/webhook`: `TestHandlerAuthorize`, `TestHandlerAuthorizeFailures`, `TestHandlerReports`, `TestSenderWorkerThatGoexits`, `TestSenderTransportThatDoesNotReturn`.
  - `auth`: `TestJWTFetchThatDoesNotReturn`, `TestJWTClockThatDoesNotReturn`, `TestIssuerOnToken`.
  - `notification/mqtt` and `internal/mqtt`: `TestCallbacksThatGoexit` (with a lost connection for `OnDisconnected`), `TestDeliverAfterClose`, `TestOnMessageThatGoexits`.
  - `notification/websocket`: `TestCallbacksThatGoexit` and `TestDeliverAfterClose`, the package's first tests.
  - `internal/guard`: `TestIsolate`.
- `e2e`: `TestAuthorizerPolicy` runs an application policy over TLS against the clients. Refused reads come back 404, refused writes 403, refused notifications are not sent over the WebSocket, and every decision and request is reported.

### CI

- Engineering policy 1.7 (`.otfabric/policy.yaml`); the docs workflow checks against policy v1.7.0.

---

## v0.9.1

**Date:** 2026-11-29
**Previous release:** v0.9.0

### Fixed

- **`Duration.TimeDuration` is exact to the nanosecond.** It added the parts up as a `float64`, which counts every nanosecond only up to 2^53 (about 104 days): `P70000DT1S` came out 512 ns short of 70000 days and one second, and disagreed with `AddTo`, which applies the days on the calendar. Weeks, days, hours and minutes are now counted in whole nanoseconds and seconds are the value of their `float64` rounded to the nearest nanosecond. Near the limit of a `time.Duration` the result follows from that: `PT9223372036.854774784S` (whose `float64` is 9223372036.85477447509765625) is 9223372036854774475 ns, where it was rounded up to 9223372036854774784, and minus the next `float64` of seconds no longer rounds to -2^63 but does not fit. A `Duration` built in code with a part that does not fit a `time.Duration` on its own, brought back within range by a part of the other sign (no ISO 8601 duration has one), is reported as not fitting.

### Tests

- `FuzzDurationAddTo`: the six inputs the Nightly fuzz job found (`P70000DT01S` and `P70000DT001S` from around 2030-01-01) are in `testdata/fuzz/FuzzDurationAddTo`; each fails on v0.9.0's code. `TestTimeDurationRange` checks durations past 2^53 ns and the exact limits of a `time.Duration`.

### CI

- The Nightly fuzz job runs on Go 1.27 (`go-version: "1.27"`).

---

## v0.9.0

**Date:** 2026-11-16
**Previous release:** v0.8.0

### Breaking

- **`Close` of `webhook.Sender` and `mqtt.Publisher`, called from a callback on one of their own goroutines, returns at once.** From a Metrics callback, the done function of `SendConfirmed` or the Logger's handler on a worker of the Sender, and from a Metrics callback (`OnLateAck` included) or the Logger's handler on a goroutine of the Publisher, `Close` stops accepting notifications and returns `nil` without waiting, also when two callbacks call it at the same time. The Sender or Publisher goes on once that callback has returned: what is queued is delivered or given up on, or reaches the broker, as for a `Close` on another goroutine, and the context of that `Close` still bounds it. Until now such a `Close` waited for the goroutine it was called on, for ever, and API.md said it was not allowed; the subscribers have done the same since v0.7.3. The goroutine is told apart by its ID (`internal/goid`). Who notices: only a program that called `Close` from such a callback, which now goes on instead of waiting. A `Close` on any other goroutine, `OnDropped` for a full queue and a done function called before `SendConfirmed` returns included, waits as before. To wait until the Sender or Publisher has stopped, call `Close` from a goroutine of the application's own.

### Added

- **`mqtt.LateAckMetrics`**, an extension of `mqtt.Metrics` with one method, `OnLateAck()`. A `Metrics` of a Publisher or Subscriber that also implements it is told of every acknowledgement from the broker (PUBACK, SUBACK, UNSUBACK) that nothing waits for: the answer to a publish or a subscription that was given up on, which came after all, or one that answers nothing. Such an acknowledgement is dropped and completes no other request, as before; now it is counted. It runs on the goroutine that reads the connection, and one that does not return normally is logged as the other callbacks are. `mqtt.Metrics` does not change.
- **`webhook.Handler.Logger`**, a `*slog.Logger`; nil, the zero value, logs nothing, as before. It receives each request the Handler refuses at warn level (`webhook: request refused`: a verification request without a usable echo, a method other than GET and POST, a bearer token missing or wrong, a body too long, unreadable or not a notification) and each notification it answers 500 at error level (`webhook: notification failed`: `Notify` returned an error, there is no `Notify`, `Version` is not supported), with the fields `status`, `reason`, `method` and `error`. No token, body, path or query is logged; the method, an error that may quote the body and the error of `Notify` are cut to 256 bytes and quoted. A `Notify` that does not return normally is reported through the Logger, as `webhook: callback did not return normally`, instead of the `ErrorLog` of the `http.Server`, which keeps it when there is no Logger.
- The exported API changes only by these additions. `gorelease` against v0.8.0 is checked by CI on release.

### Tests

- L7: `TestCancelledRequestAndLateAnswer` (`internal/mqtt`) counts a late SUBACK and a PUBACK that answers nothing; `TestLateAcksAreCounted` and `TestLateAckThatDoesNotReturnNormally` (`notification/mqtt`) against a broker that sends an acknowledgement nothing waits for before every answer.
- L10: `TestPublisherCallbackCallsClose` (OnConnected, OnPublished, OnDropped, OnLateAck), `TestPublisherLoggerCallsClose`, `TestPublisherCloseFromOnDroppedWaits` and, for the Subscriber, `TestSubscriberOnLateAckCallsClose` (`notification/mqtt`); `TestSenderCallbackCallsClose` (OnDelivered, OnFailed, the done function, the Logger), `TestSenderCloseFromTwoCallbacks` and `TestSenderCloseFromCallbackGivesUp` (`notification/webhook`). On v0.8.0's code each of these but `TestPublisherCloseFromOnDroppedWaits`, which holds what stays, fails when its bound of 10 seconds runs out.
- `TestHandlerLogger`, `TestHandlerWithoutLoggerIsSilent`, `TestHandlerLoggerThatDoesNotReturnNormally` and `TestQuoted` (`notification/webhook`): the entry of each refusal and failure, no token, body, path or query in any entry, nothing written without a Logger.

### Documentation

- API.md: `webhook.Handler.Logger`, `mqtt.LateAckMetrics`, and in "Concurrency" what a `Close` of the Sender and the Publisher from their own callbacks does, in place of the sentence that did not allow it; so do the doc comments of `Sender.Close`, `SendConfirmed` and `Publisher.Close`.
- OBSERVABILITY.md: the entries of the webhook handler, its fields and how they are quoted, and `OnLateAck`. SECURITY.md: what the webhook handler leaves out of its log. TESTING.md: L7 and L10 with the new tests, and the tests of what is logged.

---

## v0.8.0

**Date:** 2026-11-15
**Previous release:** v0.7.3

### Fixed

- **An update of a VEN's ven or resource no longer writes back what Business Logic changed meanwhile.** The VTN read the stored object, then the body, then wrote: an update whose body was slow to arrive could restore targets that Business Logic had removed, or a ven that Business Logic had given to another client. Creates, updates and deletes are now serialised from the look-up of the stored object to the write, and the body of an update is read first, so an update applies to the object as stored when its body has arrived. A VEN's delete of a ven that Business Logic has just given to another client is answered 404.
- **`storage.File` opens a journal that holds a subscription whose program was deleted.** Deleting a program that subscriptions name is allowed, as before; the journal written after it could not be opened again. Such a subscription is now replayed as it was, also from a snapshot, and both `storage.Memory` and `storage.File` accept an update of it that keeps its `programID`; one that moves it to a program that does not exist is still a `*ConstraintError`. The SQLite and PostgreSQL stores of `examples/storage` do the same.
- **`storage.File` refuses a change longer than a journal line holds (64 MiB)**, with an error and without applying it, instead of writing a journal it cannot read back. The store goes on accepting changes. A line too long found while a journal is replayed is `ErrCorrupt`.
- **The key set of a `JWTValidator` is fetched independently of the request that asked for it.** A client that went away cancelled the fetch, and its error held back the next fetch for a minute. The fetch now runs on its own, bounded by the timeout of the HTTP client (10 s when it has none); requests that wait at the same time share it, a token with a known key never waits for it, and a request whose context ends while it waits gets an error that wraps its context's error, not `ErrInvalidToken`.
- **`mqtt.Publisher.Close` with a context that ends gives up on a notification the broker has not acknowledged**, instead of waiting up to 30 seconds for it.
- **`mqtt.Publisher` drops a notification MQTT cannot carry, and goes on.** A topic with a wildcard or NUL, or a topic or body too long, failed on every connection and was sent again for ever, holding up the queue. It is now dropped, logged and given to `Metrics.OnDropped`, and the connection is kept. The VTN does not publish such topics: every part of its topics is an object ID.
- **The MQTT client returns an error when every packet identifier is in use**, instead of searching for a free one without end.
- **A token endpoint that sends `expires_in` as a string of digits is understood** by the clients.
- **`timeline.OfEvent` refuses a table of too many rows before it lays out any repetition**, so an event that would repeat into millions of rows costs an error and not the memory of all of them; the boundary (about a million rows) is unchanged.
- **`NewRateLimiter` with a NaN rate takes no request**, as a rate of 0 does, and one with +Inf takes every request.

### Changed

- **A webhook that is slow, down or asks to wait holds up only its own notifications.** `webhook.Sender` had one queue per worker, and a callback URL that waited for its next attempt held its worker and the URLs that shared it. Now each callback URL has a lane of its own (only its head is attempted, so the order per URL holds across retries), each webhook host (the host name of the callback URL) has one request on its way at a time and the hosts take turns, and a retry waits on a timer, not on a worker. `SenderConfig.Queue` is now per webhook host, retries included, and `Queue` times `max(Workers, 2)` may wait in all, so a `Sender` with one worker holds twice `Queue`. Callback URLs on one host are delivered one after another, and outcomes across URLs no longer come in the order the notifications were sent.
- **The webhook notifications the subscriptions of one client keep recorded in an `Outbox` are bounded.** `server.Limits.Deliveries` (10000 when zero) and `Limits.DeliveryBytes` (64 MiB when zero: bodies, callback URLs and tokens) apply with `Config.Outbox`; a negative value is no limit. A notification past either is neither recorded nor sent, and a warning is logged once until one is recorded again. The count is kept in memory and set right against `Outbox.Deliveries` on each round, so what a previous VTN left counts too.
- **A recorded webhook notification is sent with the subscription's current bearer token**, and given up, with a warning, once the subscription no longer names its callback URL. Before, it went with the token and to the URL of the moment it was decided.
- **A present but empty `Authorization` header is answered 401** on a VTN with `AllowAnonymous`; only a request without the header is anonymous.
- **A `Validator` identity without a `ClientID` is answered 500 and logged.** Every object and target of a client is found by its client ID.
- **For `PUT`, a body error (400, 413, 415) is answered before a 404 of the ID in the path**, since the body is now read first.
- **Answers about subscriptions are never compressed.** `/subscriptions` and `/subscriptions/{id}`, every method: they carry bearer tokens, and a list of them holds the tokens of several clients next to text other clients chose.
- **A well-formed WebSocket close is answered with the peer's own code** (RFC 6455 section 5.5.1), and an empty one still with 1000. A close frame with a body of one byte, a code that may not be sent, or a reason that is not UTF-8 is answered 1002 and ends the stream with a plain error. A handshake answer that names a subprotocol that was not offered is refused.
- **`discovery.Browse` reads only responses from port 5353 whose source is on the link**: in a subnet of the interface, or IPv4 link-local (169.254/16, RFC 3927), as RFC 6762 section 11 has it; the Advertiser also counts a link-local source as on the link. `Browse` keeps at most 64 instances and 8 addresses per host, asks again about at most 16 records at a time, and takes a PTR record only for a name of one label under `_openadr3._tcp.local.`.
- **The DNS parser of `discovery` bounds what the names of a packet may expand to** (about four times the packet) and requires a compression pointer to point back, before the name that uses it (RFC 1035 section 4.1.4); a name of 255 bytes, root included, is the longest read. A reply of the Advertiser to a one-shot resolver repeats only the questions it answers (RFC 6762 section 6.7).
- **The default client of `webhook.Sender` refuses more address ranges**: the special-purpose IPv4 ranges 0.0.0.0/8, 192.0.0.0/24, 198.18.0.0/15 and 240.0.0.0/4, IPv4-compatible and IPv4-translated IPv6, site-local (fec0::/10), Teredo (2001::/32) and local-use NAT64 (64:ff9b:1::/48). A NAT64 (64:ff9b::/96) or 6to4 (2002::/16) address is judged by the IPv4 address it carries.
- **`Retry-After` is read as whole seconds (digits only, RFC 9110 section 10.2.3) or an HTTP date**, by the clients and by the webhook sender. A value such as `1.5` or `5m` is ignored, where the client read `1.5` as one and a half seconds and the sender read `1m` as one millisecond; a number of seconds beyond what a `time.Duration` holds is the longest wait.
- **A JSON body with a `\u` escape of a surrogate that is not one of a pair is refused** (RFC 8259 section 8.2), as a body that is not UTF-8 already was.
- **A 3.1.0 notification whose `operation` is not `CREATE`, `READ`, `UPDATE` or `DELETE` is refused** as a `*ValidationError`, which does not repeat the value. **A notification whose object carries an `objectType` naming another kind of object** than the notification's `objectType` is refused, in both revisions; an object without one, or with a value that names no kind, is read as before.
- **The MQTT client accepts an acknowledgement only of the type, flags and length that answer its request** (MQTT 3.1.1 sections 2.2.2, 3.4, 3.9 and 3.11); anything else ends the connection as malformed. An acknowledgement of an ID that is not waited for is still dropped.
- **The webhook sender takes the query of a callback URL out of the error of a failed request**, before it is logged, given to `Metrics.OnFailed` or to the done function of `SendConfirmed`. MQTT log entries cut topics and decoding errors from the broker to 256 bytes.
- **The targets granted to a client through its resources are found with at most one search of resources**, not one per ven of the client.
- **`storagetest.Run` checks a subscription whose program is gone** (`ProgramGone`): the delete is allowed, the subscription stays, may be updated keeping its `programID`, and survives a reopen. A store of your own that refuses such an update fails it until it skips the program check when `programID` does not change. It also checks `DeliveriesTo` of an outbox that has it.

### Added

- **`server.Limits.Deliveries` and `server.Limits.DeliveryBytes`**, above.
- **`storage.URLOutbox`**, an optional extension of `storage.Outbox` with `DeliveriesTo(ctx, callbackURL)`: the deliveries of one callback URL, oldest first. `storage.Memory` and `storage.File` implement it, with indexes by ID and by URL, and the VTN uses it when its `Outbox` has it; otherwise it reads all deliveries, as before.
- The exported API changes only by these additions. `gorelease` against v0.7.3 is checked by CI on release.

### Tests

- Regression tests for each change above: a slow update or a delete against a concurrent change by Business Logic; answers about subscriptions without compression; an empty `Authorization` header; an identity without a client ID; webhooks that ask to wait and one host that would fill the queue of another; a failed request whose URL has a query; the address table of the default webhook client; an outbox bounded per client by count and by bytes, also across a restart, a delivery that follows its subscription's token and URL; `storagetest` `ProgramGone`, old journals with such a subscription in order and as a snapshot, and the journal line limit; the key set fetched apart from the request that asked for it, and its timeout; close frame bodies and offered subprotocols; MQTT acknowledgements of the wrong kind, every packet identifier in use, a `Close` that gives up an unacknowledged publish, notifications MQTT cannot carry, and bounded log entries; `Browse` bounded and reading only from the link, link-local sources, names that point at each other, name length limits and legacy replies; `OfEvent` refusing a large repetition under 8 MiB; `Retry-After` and `expires_in` tables; lone surrogates, the notification operation enum and the object discriminator.
- `TestNotificationAllocationBudget`: decoding values maps and intervals allocates less (numeric values about half as much), and the budgets are lowered to match (intervals 20 to 15, points 52 to 45, numbers 310 to 140 bytes per byte). Error field paths are unchanged.
- The `objectjson` fuzz target fails on an error of `Marshal`, except for the known 3.0.1 gap of a report or subscription without `programID`.
- The nightly fuzz workflow passes its `fuzztime` input through the environment and checks it is a Go duration or a count before it runs.

### Documentation

- API.md: concurrency of creates, updates and deletes; `Retry-After`; an empty `Authorization` header; compression of answers about subscriptions; `NewRateLimiter` with NaN and +Inf; `Limits.Deliveries` and `DeliveryBytes`, also in the limits table; the Outbox and its tokens and URLs; `storage.URLOutbox`; the Store contract for a subscription whose program is gone; the journal line limit; `SenderConfig.Queue` and `Workers` and the order of webhook deliveries; the MQTT publisher's drops and `Close`; `Browse` and its limits; the key set fetch; an identity without a client ID.
- SECURITY.md, LIMITATIONS.md, OBSERVABILITY.md, ERRORS.md: the same changes where each document covers them, the new warnings of the VTN and the MQTT publisher, and the address ranges of the webhook client. TESTING.md: the new tests in the lifecycle matrix and the allocation budgets. ARCHITECTURE.md: the scheduling of `webhook.Sender` and the outbox bounds. docs/CONFORMANCE.md: deleting a program that subscriptions name, the notification discriminator and operation enum, lone surrogates, and compression. README.md: compression and the outbox bound.

---

## v0.7.3

**Date:** 2026-11-14
**Previous release:** v0.7.2

### Fixed

- **`Close` may be called from several goroutines at the same time** on `server.Server` with an `Outbox`, `webhook.Sender`, `mqtt.Publisher` and `mqtt.Subscriber`, as API.md said. Two calls at the same moment could both close the same channel, and the second did not return normally. The stop channels are now closed once (`sync.Once`); each call waits as the first does.
- **A `Notify` of `mqtt.Subscriber` or `websocket.Subscriber` that calls `Close` no longer waits for itself for ever.** `Close` called from `Notify`, from `Dial`, from a Metrics callback or from the Logger's handler returns without waiting for the callback it is called from, also when two callbacks call it at the same time; the Subscriber has stopped, or stops once that callback returns, and no `Notify` begins after: a notification whose `OnReceived` closed the Subscriber is not handed to `Notify`. A `Close` from any other goroutine still waits for a `Notify` in progress. The goroutine is told apart by its ID (`internal/goid`).
- **Callbacks and metrics hooks run without a lock held.** `mqtt.Publisher.Publish` called the Logger and `Metrics.OnDropped` under its lock, and the VTN called `NotificationMetrics.OnNotification` for a WebSocket under the lock of its WebSockets: a hook that blocked held up every `Publish`, or every WebSocket send, connect and disconnect of the VTN. They are now called after the lock is released, in the same order, and before the notification is queued, as before.
- **Durations built in code that no ISO 8601 duration says are refused.** `Validate` of `Program`, `Event` and `Report` refuses a `Duration` (an event's `duration`, and the `duration` and `randomizeStart` of every interval period) with seconds that are not a finite number, a negative component, or more weeks and days together than one number of days holds, and the 3.1.0 and 3.0.1 encoders refuse to write one, with a `*ValidationError` that names the field: before, they wrote strings such as `PTNaNS` and `PT-5H` that their own decoders refuse. `timeline.Table.WriteCSV` refuses such a `RandomizeStart` likewise. `Duration.TimeDuration` reports false for a total that is not a number or does not fit a `time.Duration`, where it returned a result that depended on the platform; `AddTo` leaves out seconds that are not a number.

### Changed

- **Application code that the module calls and that does not return normally is logged, and the component goes on.** Callbacks (`Notify`, `Dial`, the done function of `SendConfirmed`), metrics hooks, the handler of a logger, and, on the goroutines of a VTN, `Verify` of its `WebhookSender` and, with an `Outbox`, the outbox, the store, `SendConfirmed` and `Config.Now`, are stopped where they were called. Once the module holds no lock, the component's logger writes `<prefix>: callback did not return normally` at error level, with the fields `callback`, `value` and `stack`; the module goes on as if a callback had returned and as if the other code had failed. A callback URL whose `Verify` does not return normally is refused as one that could not be verified. A `Notify` of `webhook.Handler` that does not return normally is answered 500 and written to the `ErrorLog` of the `http.Server`. Before, it went on up the stack of the goroutine it was called on: to the caller of a client, to `net/http` in a request of the VTN, and to the runtime on a goroutine of the module's own. See OBSERVABILITY.md.
- The exported API does not change. `gorelease` against v0.7.2: no change.

### Tests

- The lifecycle contract matrix L1–L16 is in TESTING.md, with the tests of each row or why it does not apply. New: `Close` from eight goroutines at once for the Server with an Outbox, `webhook.Sender`, both MQTT types, `websocket.Subscriber`, `discovery.Advertiser` and `storage.File`; `Close` from `Notify`, `Dial`, Metrics and the Logger of both subscribers, and from two callbacks at once; a VTN closed while a WebSocket is being opened; an MQTT request whose context ended, and its answer that comes after all; callbacks that call `Publish`, `Ready`, `Sessions` and the VTN they are called by; hooks that block while other calls go on; a test per place application code is called from, with `internal/guard/guardtest`.
- Allocation budgets: what the MQTT packet and WebSocket frame decoders allocate for a declared length at their limit and past it, and what decoding a notification allocates per byte, for the shapes that cost the most. They are measured with one processor, and the budgets of a notification hold for Go 1.26 and 1.27.
- Durations: a boundary table of `TimeDuration` and `Validate`, and every valid duration written and read back by both codecs.
- Tests that slept until something had happened now wait for it: the announcements of the Advertiser, the arrival of a webhook request and its answer, the start of a stuck MQTT write, the pong of a WebSocket. `TestRateLimiter` runs in a bubble of `testing/synctest`.
- Coverage is measured over the new packages `internal/goid`, `internal/guard` and `internal/isoduration` too, in the Makefile and in `.github/workflows/ci.yml`; the test helper `internal/guard/guardtest` is left out, as `internal/mqtttest` is.

### Documentation

- TESTING.md: the matrix, the allocation budgets, how tests wait, and the number of fuzz targets (15, found by `go test -list`), which said six; so did README.md. README.md and API.md say what may call `Close` and where callbacks run. The `Close` of each type says whether it may be called again and from several goroutines.
- API.md: the limits table names the MQTT packet limit (4 MiB) and the body limit of `webhook.Handler`; `timeline.ReadCSV` bounds neither a line nor its input, which is for an `io.LimitReader` (also in SECURITY.md and LIMITATIONS.md); the rows of a `timeline.Table` share their `Values` with the event and with the rows that repeat them.
- OBSERVABILITY.md: the entry for application code that does not return normally, and its fields.
- ERRORS.md: a `Duration` that has no ISO 8601 form is a `*ValidationError`, and `WriteCSV` refuses such a `RandomizeStart`.

---

## v0.7.2

**Date:** 2026-11-13
**Previous release:** v0.7.1

### Changed

- **The interop suite pins openadr-interop v0.8.2** (contract 1.5, unchanged), which it had at v0.8.1. The Makefile, `interop/harness_test.go` and the Interop workflow take the four reference images by the digests of its `manifest.json`. In v0.8.2, `cbsigma` moves to cB-Sigma openadr v0.2.1, and the alpine and python base images move to their current digests. OpenLEADR v0.2.8 and v0.1.4, ElaadNL openadr3-client 2.4.2 and the fixtures do not change. The library does not change.
- **cB-Sigma openadr v0.2.1 fixes [cB-Sigma/openadr#1](https://github.com/cB-Sigma/openadr/issues/1)**, found by this suite: a VEN now reads a program targeted at it by ID. `TestCbsigmaVTNReadsTargetedProgramByID` drops its waiver for v0.2.0 and asserts the program; the helper that read the image's upstream version for it is removed.
- **The MQTT brokers of `interop/brokers_test.go` move to their latest images:** NanoMQ 0.25.6 to 0.25.7, EMQX 6.3.1 to 6.3.3, and Eclipse Mosquitto 2.1.2 to the digest its tag now points at. HiveMQ CE 2026.5 is current.
- **On NanoMQ, the burst check of `TestMQTTBrokers` no longer requires every message.** The Interop workflow failed on it once in CI: the VEN missed one of 200 events. Reproduced locally, NanoMQ now and then logs `Client ID collision` for a subscriber that connected once and closes its connection, and the subscriber, with its clean session, misses what is published until it is back (0.25.6: 3 of 160 runs; 0.25.7: 38 of 120). Mosquitto, HiveMQ CE and EMQX, 10 runs each, delivered every burst with no dropped connection. On NanoMQ the test now asserts that what arrives comes in order and once, and logs what was lost; on the other three it still asserts every message. INTEROP.md has the finding. The library does not change.
- `make interop` passes against the v0.8.2 images (linux/arm64 containers on macOS): 29 tests pass, 101 with their subtests, none fail; 10 skip that need no reference (the own-stack tests without `OPENADR_INTEROP_OTFABRIC_IMAGE`, and the transcript recorders without `OPENADR_TRANSCRIPT_RECORD`). One earlier run, made while another Docker suite was running on the same daemon, failed `TestCbsigmaListensToGoVTNWebhook`: the VTN could not reach the receiver's callback for its echo check. Run alone, the cbsigma tests passed three times in a row and the whole suite passed twice.

### Documentation

- INTEROP.md names openadr-interop v0.8.2 and cB-Sigma openadr v0.2.1, records the fix, and gives the date of the run. The recorded transcripts keep the v0.8.0 image references they were recorded with.

---

## v0.7.1

**Date:** 2026-11-12
**Previous release:** v0.7.0

### Changed

- **The interop suite pins openadr-interop v0.8.1** (contract 1.5, unchanged), which it had at v0.8.0: the Makefile, `interop/harness_test.go` and the Interop workflow take the four reference images (OpenLEADR v0.2.8 and v0.1.4, ElaadNL openadr3-client 2.4.2, cB-Sigma openadr v0.2.0) by the digests of its `manifest.json`. The upstream versions and the fixtures do not change; v0.8.1 fixes what the `otfabric` adapter reports for `listen-webhook`, which this suite does not use. The library does not change.
- `make interop` passes against the v0.8.1 images (linux/arm64 containers on macOS): 29 tests pass, 101 with their subtests, none fail; 10 skip that need no reference (the own-stack tests without `OPENADR_INTEROP_OTFABRIC_IMAGE`, and the transcript recorders without `OPENADR_TRANSCRIPT_RECORD`).

### Documentation

- INTEROP.md names openadr-interop v0.8.1 and the date of the run. The recorded transcripts keep the v0.8.0 image references they were recorded with.

---

## v0.7.0

**Date:** 2026-11-08
**Previous release:** v0.6.0

## Summary

Validation against recorded exchanges. The interop suite now records what
passes between this module and OpenLEADR v0.2.8 and v0.1.4, cB-Sigma v0.2.0
and the ElaadNL client 2.4.2, and the tests replay those transcripts, and
the examples of the OpenADR 3.1.0 and 3.0.1 OpenAPI documents, through the
codecs, the clients, the VTN and the webhook handler. Sending the same
requests to this module's VTN and to the others found two defects of the
VTN, fixed here. The exported API does not change. The evidence is a
software testbed and the specification: no hardware, and no production
traffic, of which none was found.

**Upgrade notes**

- The VTN answers a request body whose `Content-Type` is not
  `application/json` (or `application/*+json`) with 415 Unsupported Media
  Type. Before, it read any body as JSON. A body without `Content-Type` is
  still read as JSON.
- `auth.Issuer` adds `WWW-Authenticate: Basic realm="openadr"` to every 401
  of the token endpoint, also for credentials sent in the form.

## Changes

### Fixed

- **The VTN accepted a body declared `text/plain`, or as a form, as JSON**
  and created the object. OpenLEADR answers 415 and cB-Sigma 400
  (testdata/transcripts, "create program, as text/plain"); a `text/plain`
  POST is also one a browser sends cross-origin without asking first.
  Regression test `TestNonJSONBodyRefused`.
- **The token endpoint answered 401 without a challenge** when the client
  sent its credentials in the form. RFC 9110 requires `WWW-Authenticate`
  with a 401; OpenLEADR and cB-Sigma send one (transcripts, "token: wrong
  secret"). Regression test `TestIssuerUnauthorizedHasChallenge`.

### Added

- `testdata/transcripts`: 31 transcripts (1281 exchanges, level D) recorded
  against the pinned openadr-interop v0.8.0 images, the OpenAPI documents
  of the specification at a pinned revision with cases built from them
  (level E), the fixtures, `manifest.json` and `SHA256SUMS`. Credentials
  and endpoints are redacted deterministically (README there).
- Replays in `make test`: every body decoded and encoded again
  (`internal/transcript`), the clients against recorded VTN answers, the
  VTN against recorded client requests, the VTN against the requests sent
  to OpenLEADR and cB-Sigma with every difference classified, and the
  webhook handler against cB-Sigma's notifications.
- `make transcripts-verify` (also `captures-verify`, in CI as the
  `transcripts` job), `transcripts-record`, `transcripts-spec`,
  `transcripts-manifest`.
- Fuzz seeds of `FuzzCodec` from the recorded bodies.

### Changed

- INTEROP.md lists what the transcripts show of the other implementations;
  docs/CONFORMANCE.md records the two readings above.

---

## v0.6.0

**Date:** 2026-11-05
**Previous release:** v0.5.1

## Summary

A security hardening release, after a static analysis (gosec, opengrep) at its
lowest thresholds and new hostile-peer, chaos and fuzz tests. Go 1.26 is now the
minimum. The exported API does not change. A few behaviours change: see the
upgrade notes.

**Upgrade notes**

- Go 1.26 or later is required. CI tests Go 1.26 and 1.27.
- Clients follow a redirect only to the scheme, host and port of the request,
  when the `http.Client` they are given has no `CheckRedirect` of their own.
  Any other redirect is returned as its 3xx status (`*openadr.Error`, or
  `*client.TokenError` for the token endpoint).
- A request body that is not valid UTF-8 is answered 400 by the VTN.
- `auth.Issuer` keeps at most 1024 valid tokens per client; a new token beyond
  that replaces the oldest.
- `auth` refuses at setup a configured key it cannot verify with (an Ed25519 key
  of the wrong length, an RSA or ECDSA key without its numbers), and refuses
  tokens with a `crit` header or an `nbf` that is not a number.
- The MQTT publisher and subscriber of `notification/mqtt` now wait `Backoff`
  before they reconnect after a lost connection. Before, they reconnected at
  once.
- `webhook.Sender.Close`: when its context ends, requests in flight are cancelled
  and queued notifications are given up without being sent, with
  `openadr.ErrClosed`.
- A client retry whose wait would outlast the context's deadline fails at once,
  with the error the wait would have ended in.
- **The VTN limits what one client keeps:** at most 100 subscriptions per
  client by default, each with at most 16 distinct callback URLs. A create past
  a limit is answered 409, and too many URLs 400. `server.Config.Limits`
  changes the limits, adds limits on VENs, resources and reports, and a
  negative value removes a limit.
- `client.Each` ends with an error that matches `openadr.ErrProtocol` when the
  VTN returns the same full page again: such a VTN does not honour `skip`.

## Changes

### Fixed

- **Credentials no longer follow a redirect off-origin.** A VTN or token
  endpoint that redirected with 307 or 308 got the form with `client_secret`
  sent again to the target. A redirect to another port, or from https to http,
  also kept the bearer token.
- **`auth`:**
  - An Ed25519 key of the wrong length made every EdDSA token panic the request.
  - A JWKS provider that was never reached was fetched again on every request,
    holding a lock, which serialised all validations.
  - HTTP Basic credentials are now form-decoded as RFC 6749 2.3.1 asks, so a
    secret with `+`, `/`, `=` or `%` works with golang.org/x/oauth2.
  - The issuer's token map no longer grows without bound.
  - The issuer no longer echoes arbitrary requested scopes in
    `error_description`.
  - The secret compare of the test MQTT broker is now constant-time.
- **WebSocket:**
  - A client write, and with it `Close`, `NotificationStream.Next` and
    `websocket.Subscriber.Close`, could block for ever on a VTN that floods pings
    and never reads.
  - A close code outside the codes that may be sent was cut to 16 bits; it is
    now sent as a close frame without a body.
  - A close reason is cut between UTF-8 characters.
- **MQTT:**
  - A client identifier, user name, password, topic or filter longer than 65535
    bytes had its length wrapped. It is now refused with `ErrTooLong`, before
    anything is sent.
  - The publisher and subscriber reconnected in a hot loop to a broker that drops
    every session.
  - `Publish` cut off by `Close` reported success.
  - `Close` could block for up to twice the keep-alive.
- **Backoff:** the waits of the client retry policy, the webhook sender and the
  MQTT and WebSocket reconnects no longer overflow when they are near the largest
  `time.Duration`. The client policy panicked; the reconnects turned into hot
  loops.
- **`server.RateLimiter`** with a very low rate reset every bucket on each call
  on amd64 (a float-to-Duration overflow), so it limited nothing. `Retry-After`
  is now correct on 32-bit platforms.
- **`Duration.AddTo`:** a clock part longer than a `time.Duration` (for example
  `PT3000000H`) was dropped, so such an event counted as already ended. Years,
  months and days were truncated on 32-bit. Components now saturate at about
  two million years.
- **`timeline`:** intervals longer than about 292 years were split and repeated
  wrongly.
- **`discovery`:** DNS records with more than 65535 bytes of data, and messages
  with more records than a header count can hold, are refused instead of having
  their lengths wrapped.
- **`client`:** a token `expires_in` beyond what a Duration holds is capped at
  100 years.
- **webhook:** the queue of a callback URL is chosen without a
  platform-dependent conversion. The echo of the verification request is
  answered with `X-Content-Type-Options: nosniff` and `Cache-Control: no-store`.

### Added

- **`server.Config.Limits`**: limits per client on subscriptions, VENs,
  resources and reports, and on the callback URLs of one subscription. The
  callback URLs of a subscription are now verified four at a time instead of
  one after another.
- Fuzz targets:
  - `FuzzCodec` for every decoder of both revisions;
  - `FuzzUnmarshal` (objectjson);
  - `FuzzJWTValidate`, `FuzzParseKeySet` and `FuzzIssuer` (auth);
  - `FuzzOfEvent` and `FuzzOfSplit` (timeline);
  - `FuzzDurationAddTo`.
- Hostile-peer tests:
  - the VTN against hostile bodies, queries and concurrent deletes;
  - the clients against redirecting, endless and truncating VTNs;
  - WebSocket, MQTT and webhook peers that do not read, flood or drop.

### Changed

- Go 1.26 minimum, with `go fix` applied. EC keys are built with
  `ecdsa.ParseUncompressedPublicKey`, not the deprecated coordinates.
- The reference images are those of openadr-interop v0.6.3 (OpenLEADR v0.2.8),
  pinned by digest. The shared workflows are at v3.3.1.
- LIMITATIONS.md now names what is still not bounded: VENs, resources and
  reports without a configured limit, and `client.Each` against a VTN that
  keeps returning full pages of new objects.

---

## v0.5.1

**Date:** 2026-10-31
**Previous release:** v0.5.0

### Changed

- Policy 1.2: build output in `bin/` and `release/`, a per-package coverage floor, and more tests and CI. No change in behaviour.

---

## v0.5.0

**Date:** 2026-10-29
**Previous release:** v0.4.0

## Summary

OpenADR 3.0.1, milestone M5: the VEN and Business Logic clients and the
webhook handler speak the earlier revision with `Config.Version:
openadr.Version301`, and are tested against OpenLEADR v0.1.4, the last
OpenLEADR for OpenADR 3.0. The domain model stays that of 3.1.0, with what
only 3.0.1 has added to it; each revision has a codec of its own, and what
one cannot carry is refused, never dropped. The VTN server serves 3.1.0.

**Upgrade notes**

- Nothing changes for a 3.1.0 client: `Config.Version` defaults to 3.1.0.
- `openadr.Program`, `Event`, `VEN`, `Resource`, `ReportDescriptor`, `Subscription` and `Notification` have a new field, `TypedTargets`, and `openadr.Report` has `ProgramID`. A 3.1.0 client and the VTN refuse an object that sets them. Code that builds these structs with unkeyed fields has to be adjusted.
- `client.ProgramQuery`, `EventQuery`, `VENQuery` and `ResourceQuery` have a new field, `TargetType`, refused with 3.1.0.
- The reference images are those of openadr-interop v0.5.0, pinned by digest, with a third, `openleadr301`.

## Changes

### Added

- **`openadr.Version301`** and `Version.Supported`. The godoc of `Version301` lists what differs from 3.1.0.
- **`client.Config.Version`.** With 3.0.1: typed targets (`TypedTargets`, `TargetType` in a search, sent as `targetType` and `targetValues`); the program properties 3.1.0 made attributes (`programLongName` … `localPrice`) read into and written from those attributes, and `timeZoneOffset` as `TIME_ZONE_OFFSET`; a report's `ProgramID`, which `CreateReport` and `UpdateReport` read from the event when it is empty; resources under `/vens/{venID}/resources`; the token from `/auth/token` unless `TokenURL` says otherwise. Notifiers, MQTT topics and resource groups return an error that matches `errors.ErrUnsupported`, without a request.
- **`ResourceOf` and `DeleteResourceOf`** on both clients: a resource by its VEN and ID, for either revision.
- **`webhook.Handler.Version`**: reads the notifications of a 3.0.1 VTN, whose operations are named `POST`, `PUT`, `GET`, `DELETE`.
- **Package `objectjson`**: `Marshal` and `Unmarshal` give an object the JSON of either revision, for tools that show objects or read them from files.
- **`examples/openadr301`**: a 3.0.1 VEN end to end, and one program as JSON of either revision.
- **Interoperability with a 3.0.1 VTN** (`interop/openleadr301_test.go`): see Verification.

### Changed

- The revision-independent JSON moved from `internal/wire/v310` to `internal/wire/common`, shared by `v310` and the new `v301`; `internal/wire/codecs` returns the codec of a revision. The 3.1.0 JSON is unchanged, byte for byte, as its tests show.
- `README.md` has an OpenADR 3.0.1 section; `API.md`, `ARCHITECTURE.md`, `ERRORS.md`, `docs/CONFORMANCE.md`, `PLAN.md` (M5 done) and `INTEROP.md` say what is there now.

### Fixed

- **Documentation:** the subscription operations of the ElaadNL client were said to be named "as OpenADR 3.0.1 did". 3.0.1 names subscription operations `READ`, `CREATE`, `UPDATE`, `DELETE`, as 3.1.0 does; it uses the HTTP methods for the operation of a notification. `INTEROP.md` and the README say so now.
- Two tests that ignored a received value (`internal/ws`, `notification/webhook`) assert it, as golangci-lint 2.15 asks.

### Verification

- `make check`: coverage of 91.5% of the library's statements, eight self-contained examples.
- The 3.0.1 codec is tested against the pinned OpenAPI file of 3.0.1 (`grid-coordination/openadr3-specification`, SHA-256 `3418d267…e7e7`): round trips of every object, the shape of the JSON, what it refuses, notifications and decoding. The client is tested against a 3.0.1 VTN double for every request it makes differently.
- **go-openadr's clients against OpenLEADR v0.1.4** (openadr-interop v0.5.0, `openleadr301`), 4 tests: the fixture and who sees what, a search by typed targets, the program attributes of 3.0.1 both ways, an event, a report that names its program, VENs and resources through their VEN, and what 3.0.1 does not have. Two things OpenLEADR does its own way are pinned down: a search for `VEN_NAME` targets finds no program, and a VEN cannot delete its report (403).
- `make interop` is green against the images of openadr-interop v0.5.0, pinned by digest, and the four MQTT brokers; everything of v0.4.0 passes unchanged.
- `make e2e`, and the library's tests on Linux with Go 1.26, in a container, with the race detector.

### Known limitations

- **3.0.1 for the clients only.** The VTN serves 3.1.0; a 3.0.1 VTN is not planned.
- **MQTT and WebSocket subscribers are of 3.1.0**: 3.0.1 has neither.
- **Only OpenLEADR v0.1.4 has been met as a 3.0.1 peer.** It serves no subscriptions, so the subscription and webhook path of 3.0.1 is tested against the specification's schema and a double, not another implementation.

---

## v0.4.0

**Date:** 2026-10-13
**Previous release:** v0.3.0

## Summary

Three things the VTN left to others until now, each behind a field of its
configuration that is off by default: webhook notifications that survive a
restart, a hook for rate limiting that answers 429 with `Retry-After`, and
notifications of reads. And the VTN's side of what goes beyond reading and
writing objects has met another implementation's client: the ElaadNL
client manages subscriptions on it and gets a webhook delivered, listens on
its MQTT topics, groups resources, reads without a token, takes compressed
answers and talks to it over TLS.

**Upgrade notes**

- Nothing changes for a VTN that sets none of the new fields.
- `server.Config` has new fields (`Outbox`, `NotificationTTL`, `RedeliverEvery`, `Limiter`, `NotifyReads`). Code that builds it with unkeyed fields has to be adjusted.
- A VTN with an `Outbox` has background work of its own: call `Server.Close` when it stops, as a VTN with WebSockets already had to.
- A store of your own does not have to change: `storage.Outbox` is an interface beside `storage.Store`, not a part of it. `storagetest.Run` tests it when your store implements it.
- The reference images are those of openadr-interop v0.4.0 (contract 1.3), pinned by digest. The four tests of the VTN against the ElaadNL client's new operations need them, and skip on an older image given by environment variable.

## Changes

### Added

- **Durable webhook notifications** — `server.Config.Outbox`. The VTN records a notification before it hands it to the sender and forgets it when the webhook has confirmed it. What is recorded and not on its way is sent again when the VTN starts and every `RedeliverEvery` (a minute), until it is delivered, the webhook refuses it for good, its subscription is deleted or `NotificationTTL` (a day) has passed. One callback URL gets one notification at a time, oldest first, so the order holds across failures and restarts. `storage.Outbox` is three methods; `storage.Memory`, `storage.File` (in its journal) and the SQLite and PostgreSQL examples implement it.
- **`webhook.Sender.SendConfirmed`** — `Send` with a function that is told what became of the notification: delivered, refused for good (`*webhook.RefusedError`), or given up on for now. `server.ConfirmingSender` is the interface the outbox asks for.
- **Rate limiting hook** — `server.Config.Limiter`, one method, asked for every request of a client the VTN has identified. A refusal is answered 429 with a problem object and `Retry-After`, which this module's clients honour when they have a retry policy. `server.NewRateLimiter(perSecond, burst)` is a token bucket per client ID.
- **Notifications of `READ`** — `server.Config.NotifyReads`. A subscriber to the operation `READ` is told of every object of that type that is read, by ID or in a search, as it may see it; by webhook and over WebSockets. OpenADR 3.1.0 lists the operation and does not say what it means, so it is off by default.
- **`examples/vtn`**: `-rate` and `-notify-reads`, and with `-store` and `-webhooks` together the file is the outbox too.
- **Interoperability, the VTN's side** (`interop/elaadnl_client_test.go`, `interop/tls_test.go`): see Verification.

### Changed

- The README's comparison has rows for durable webhooks, notifications of reads and rate limiting, and says what the ElaadNL client's subscriptions are on a 3.1.0 VTN. `INTEROP.md` has the new tests, what they showed, and a shorter list of what is not covered. `docs/CONFORMANCE.md`, `API.md`, `ERRORS.md`, `OBSERVABILITY.md`, `SECURITY.md` and `ARCHITECTURE.md` say what is there now.
- The interop harness starts this module's VTN with options (TLS, a configuration, a wrapper around the handler), and skips a test whose operation the reference client of the image does not have, saying which.

### Verification

- `make check`: coverage of 91.6% of the library's statements, seven self-contained examples.
- Unit tests of the token bucket (burst, refill, one client not holding up another, the wait it names) and of the hook; of `SendConfirmed` for a delivery, a final refusal and one given up on.
- `make e2e`: 48 end-to-end tests. New: a VTN on a journal file that is stopped as a crash stops it, with notifications for a webhook that is down, and whose successor delivers them all, in order; a webhook that refuses for good, a subscription deleted while its notifications wait, and one that expires; subscribers to `READ` told of reads by ID and by search, each as it may see the object, and nobody told without `NotifyReads`; a client that asks too much answered 429 with `Retry-After` while another is not held up, and a client with a retry policy that waits as told without its caller noticing.
- `storagetest.Run` covers the outbox for the four stores: memory, journal file, SQLite, PostgreSQL (`make storage`), including what a reopened store still holds.
- **The ElaadNL openadr3-client 2.4.0 against this module's VTN**, beyond objects:
  - over **TLS**, with a certificate of an authority it was given, token request and API calls; without the authority it sends nothing;
  - **compressed** answers: it asks for gzip and reads what it gets;
  - **without a token** on a VTN with `AllowAnonymous`: it reads what is open, and gets 404 and 401 for the rest;
  - **subscriptions**: it creates, reads, searches, updates and deletes one, another VEN does not see it, and when the ElaadNL Business Logic client deletes an event the notification arrives at the callback URL of the subscription, with its bearer token;
  - **MQTT**: it reads the broker and the topics of ten scopes from the VTN, and its MQTT client receives on a Mosquitto broker what the VTN publishes, as Business Logic and as a VEN on its own topic;
  - **resource groups**: create, read, search by name and target, update, delete, a group of groups, and what a VEN sees of them.
  The last four need operations the reference client has from openadr-interop v0.4.0.
- `make interop` is green against the reference images of openadr-interop v0.4.0 (OpenLEADR v0.2.7, ElaadNL openadr3-client 2.4.0), pinned by digest, and the four MQTT brokers; everything of v0.3.0 passes unchanged on them.
- `make chaos`, five rounds. The library's tests on Linux with Go 1.23 and Go 1.26, in containers, with the race detector; the ElaadNL tests also from a Linux container with host networking, as CI runs them.

### Known limitations

- **Durable means webhooks.** Notifications by MQTT and over WebSockets are not kept: a broker has its own persistence, and a WebSocket client searches after it reconnects.
- **At least once, not exactly once.** A VTN that stops between a webhook's answer and the removal of the record sends that notification again. A webhook has to take a notification twice.
- **One VTN per outbox.** Two VTN processes on one database would each send what is recorded: the outbox has no claim on a delivery.
- **The rate limiter knows clients, not addresses.** It is asked after the token was checked; what arrives without a valid token never reaches it and is for a gateway to limit. `NewRateLimiter` keeps its buckets in memory, per process.
- **What the ElaadNL client cannot do on a 3.1.0 VTN** (this one or OpenLEADR's), all pinned down by tests: subscribe to anything but `DELETE`, because it names the operations as OpenADR 3.0.1 did; read `GET /notifiers` of a VTN without an MQTT broker; read the topics of one program or ven. See `INTEROP.md`.
- **No other implementation receives this VTN's webhooks or WebSockets**: neither reference has a webhook receiver or a WebSocket client. The webhook in the test above is received by this module's handler.
- MQTT with a login or over TLS has met no other implementation's client: the ElaadNL MQTT client connects without credentials.

---

## v0.3.0

**Date:** 2026-10-13
**Previous release:** v0.2.0

## Summary

What a library is expected to give a program that runs in production, in
line with go-modbus and go-opcua: errors that can be told apart without
reading their text, hooks for logging and for metrics on both sides, and a
retry policy for the clients. And the storage interface gets what it takes
to bring your own: a public way to serialize objects, a test suite for a
store, and two stores on a database as examples, SQLite and PostgreSQL, in
a module of their own so that this one still depends on nothing.

**Upgrade notes**

- Nothing is retried, logged or counted that was not before: every new behaviour is behind a field of a configuration that is nil or zero by default.
- **The text of some errors changed**, because they now wrap a sentinel: an error of a constructor begins with "openadr: invalid configuration:", an answer that cannot be decoded with "openadr: protocol error:", a call that ran out of time with "openadr: timeout:". Code that compared error strings has to use `errors.Is`; code that already did is unaffected, and `errors.As` finds the same types as before.
- A failed discovery of the token endpoint (`GET /auth/server` refused) now wraps an `*openadr.Error`, where it was a plain error.
- `openadr.Error` has a new field, `RetryAfter`, and `client.Config`, `server.Config`, `webhook.SenderConfig`, `mqtt.PublisherConfig`, `mqtt.SubscriberConfig` and `websocket.SubscriberConfig` have new fields. Code that builds these with unkeyed fields has to be adjusted.
- The webhook sender now waits as long as a webhook's `Retry-After` says, up to `MaxBackoff`, where it waited its own backoff only.

## Changes

### Added

- **Error sentinels** — every failure matches a category with `errors.Is`. New in package `openadr`: `ErrTooManyRequests` (429), `ErrServer` (any 5xx), `ErrNotImplemented` (501), `ErrUnavailable` (502, 503, 504), `ErrInvalid` (every `*ValidationError`, and what `timeline` refuses), `ErrConfiguration` (what a constructor refuses), `ErrTimeout`, `ErrProtocol` (an answer that is not what the protocol says) and `ErrClosed`. Also `storage.ErrReadOnly`, `discovery.ErrNoNetwork` and `discovery.ErrInvalidAdvertisement`. A `*client.TokenError` matches `ErrUnauthorized`, `ErrTooManyRequests` or `ErrServer` by its status.
- **`openadr.Error.RetryAfter`** — how long a VTN, or a gateway before it, asked the client to wait.
- **Retry policy for the clients** — `client.Config.RetryPolicy`, with `NoRetry` (the default), `ExponentialBackoff` and `NewExponentialBackoff` (backoff with jitter, a limit on attempts, optionally retrying timeouts), or an implementation of the one-method interface. The client decides what may be retried at all, and a policy cannot widen it: failures another attempt can cure (no answer, 429, 502, 503, 504), and requests that are safe to send twice. A create is repeated only when it certainly did not happen, unless `Config.RetryCreates`. `Retry-After` is honoured, the call's context bounds everything, and a token that cannot be had is retried like the call it was for.
- **Metrics hooks** — interfaces of a few callbacks, with no metrics library behind them. `client.Metrics` (and the optional `client.AttemptMetrics`) per call of a client; `server.Metrics` per request of a VTN, with the optional `server.NotificationMetrics` and `server.SocketMetrics`; `webhook.Metrics`, `mqtt.Metrics` and `websocket.Metrics` for what becomes of notifications and connections. Operations are named by route (`GET /programs/{id}`), a fixed set that is fit to be a label.
- **Logging on the client** — `client.Config.Logger`: every call at debug level, a token renewed after a 401 at info, every retry at warn. And on the VTN, one debug line per request. Never bodies, tokens or secrets, and operations, not paths.
- **For a store of your own** — `storage.Encode` and `storage.Decode` turn any object a store keeps into JSON and back, in a form that is stable across releases; the domain types have no JSON form of their own, so until now a store outside the module had no way to serialize them. `storagetest.Run` (`server/storage/storagetest`) is the suite the stores of this module pass, for yours.
- **The VTN on SQLite and on PostgreSQL** (`examples/storage`) — `storage.Store` implemented on `database/sql`, opened on a SQLite file or a PostgreSQL server, with a runnable VTN for each. **A module of its own**: the database drivers are in `examples/storage/go.mod` and nowhere else.
- **`webhook.SenderConfig.Metrics`**, and the sender honours a webhook's `Retry-After`.
- **`interop/mdnsprobe`** — a few lines around `discovery.Advertise` and `discovery.Browse`, to put them on a network beside another implementation.
- **`OBSERVABILITY.md`**, and `examples/observability`: metrics and logs of a client and a VTN, a retry policy at work against a gateway that fails, failures told apart by `errors.Is`.
- **Metrics are not behind what a client has seen.** The opening of a WebSocket is reported (`OnResponse`, `OnSocketOpened`) before the handshake is answered, a notification (`OnNotification`) before it is handed to the sender, the broker or the WebSocket, and a subscriber's `OnConnected` before its `Ready` returns. A reading taken right after an effect was observed includes it.
- `make storage`, `make nodeps` (part of `make check`: fails when `go.mod` requires anything), and a CI job for both.

### Changed

- The comparison in the README has rows for metrics hooks, client retries and error categories, the storage rows say what is there now, and its lower half lists what this module has that the others do not show: brokers and mDNS implementations tested against, failure injection, fuzzing, the authorization matrix. The README has the badges of the other OT Fabric libraries, and links to the specification.
- `PLAN.md`: the SQL store and the metrics hooks are no longer open.

### Fixed

- **`discovery.Browse` did not find responders that answer only by multicast**, which OpenLEADR's does. It asked as a one-shot resolver and waited for a direct answer, which Avahi and Apple's mDNSResponder give. It now also listens and asks on the Multicast DNS port, where that can be shared. Found by the new test against OpenLEADR.

### Verification

- `make check`: as before, with coverage of 91.8% of the library's statements and seven self-contained examples.
- Unit tests of the retry rules as a table (which method is repeated after which failure, with and without `RetryCreates`), of `Retry-After` in both its forms, of the backoff with and without jitter, of timeouts by the context and by the HTTP client, of the metrics and the log of a client call by call, and of every sentinel against every status.
- `make e2e`: 43 end-to-end tests. New: sixteen clients opening WebSockets, reading and closing at once, each checking after every step that the VTN's metrics already include what it has just seen; a client with a retry policy on a network that cuts a third of its connections, whose calls succeed without its caller doing anything and whose creates end in exactly one object each; both ends of a WebSocket reporting the same to their metrics; the sentinels across packages.
- `storagetest.Run` against four stores: memory, journal file, SQLite and PostgreSQL. It covers the rules of a store, the order of a search, concurrent writers, every property of every kind of object through a write and a read, and a restart.
- `make storage`: beside the suite, a VTN on each database driven by the module's clients across a restart, and for PostgreSQL two stores on one database, as two VTN processes would be. PostgreSQL 18 in a container; SQLite through `modernc.org/sqlite`.
- The three example programs (`vtn`, `tariff`, `ven`) against the VTN of `examples/storage` on both databases, by hand: a tariff published, the VTN restarted, the prices read and reported on.
- **Discovery against Avahi and OpenLEADR**, in both directions each, on a container network (`interop/mdns_test.go`, part of `make interop`): Avahi 0.8 finds and resolves what this module announces, with every key of the TXT record, and this module finds what Avahi publishes; this module finds the VTN OpenLEADR v0.2.7 announces, and OpenLEADR's client library finds the one this module announces. The OpenLEADR half needs a reference image built with OpenLEADR's mDNS, which openadr-interop has from v0.3.0.
- `make interop` is green against the reference images of openadr-interop v0.3.0 (OpenLEADR v0.2.7 with mDNS, ElaadNL openadr3-client 2.4.0), pinned by digest, and the four MQTT brokers; everything of v0.2.0 passes unchanged on them.
- The whole suite on Linux with Go 1.23 and Go 1.26, in containers.

### Known limitations

- **The stores in `examples/storage` are examples.** They serialize writes, have no migrations, and are not covered by the compatibility promises of the module. They need Go 1.26, which the SQLite driver decides.
- A retried create of an object without a unique name (an event, a report, a subscription) can leave two, which is why `RetryCreates` is off by default and why the policy never repeats a create whose fate is not known without it.
- Operations are named from the path of a request, so an object whose ID is a word of the API (`events`, `vens`) is named wrongly in the client's metrics. The VTN's metrics use its routes and are not affected.
- The VTN does not send `Retry-After` itself, and does no rate limiting: both belong to a gateway before it.
- No ready-made adapters for Prometheus or OpenTelemetry: the interfaces are a few lines to implement, and an adapter would be a dependency.
- Unchanged: notifications are not durable, and the VTN's side of the extensions has met no other implementation's client.

---

## v0.2.0

**Date:** 2026-10-13
**Previous release:** v0.1.0

## Summary

The gaps the comparison with OpenLEADR and the ElaadNL client showed are
closed, and the module is put under load and failure. A VTN can serve
clients that do not authenticate, compress its answers and announce itself
on the local network; intervals can be read as a table; and the two things
OpenLEADR has beyond the specification, resource groups and notifications
over a WebSocket, are here too, off unless asked for and tested against
OpenLEADR. The test suite now runs many clients at once and injects
failures: a store that fails, connections that are cut, webhooks and a
broker that do not answer, tokens that expire, a journal cut mid-write.

Still no dependencies outside the standard library: the WebSocket framing
and the Multicast DNS are this module's own, like its MQTT client.

**Upgrade notes**

- `storage.Store` has a new method, `ResourceGroups`. An implementation of the interface outside this module has to add it, also for a VTN that does not serve resource groups; it may return a collection that is always empty. `storage.Memory` and `storage.File` have it, and a journal written by v0.1.0 opens unchanged.
- The VTN now compresses answers of 1 KiB and more, with gzip or deflate, for clients that ask for it, which Go's HTTP client and most others do without being told. `server.Config.DisableCompression` turns it off.
- `openadr.ObjectOperation` has a new field, `Mechanism`, and `openadr.Notification` a new field, `ID`. Code that builds these with unkeyed fields has to be adjusted; the zero value of both means what it meant before.
- A subscription to a webhook is unchanged on the wire. One by another mechanism is written without `callbackUrl`.
- A VTN with `Config.WebSocket` has connections of its own: call `Server.Close` when it stops, before shutting down the HTTP server.
- Everything new is off by default except compression. A v0.1.0 configuration gives the same VTN.

## Changes

### Added

- **A VTN without authentication** — `server.Config.AllowAnonymous` answers requests that carry no token, as the specification provides for public information such as price lists. Such a client reads the programs and events that have no targets and nothing else; every other operation answers 401, and a request with a token is validated as before. With it, `Validator` and `TokenURL` may be left out, for a VTN that authenticates nobody. A client without `Credentials` sends no token, as it already did.
- **Response compression** — gzip or deflate for answers of 1 KiB and more, negotiated with `Accept-Encoding` and its weights, with `Vary` set. These are the two codings the standard library can write; br and zstd, which OpenLEADR also has, would each need a dependency.
- **MQTT on four brokers** (`interop/brokers_test.go`, part of `make interop`) — see Verification.
- **Discovery of local VTNs** (`discovery`) — DNS-SD over Multicast DNS as the specification describes it. `Advertise` announces a VTN as `_openadr3._tcp` with the TXT record of the specification (`version`, `base_path`, `local_url`, `program_names`, `requires_auth`, `openapi_url`), answers queries, and says goodbye when closed. `Browse` finds the VTNs on the local network and returns their name, host, port, addresses and TXT record; `VTN.URL` is where its API is.
- **Intervals as tables** (`timeline`) — `OfEvent` and `Of` lay out the intervals of an event or a report as rows with a start and an end, applying the timing rules of the User Guide: defaults of the event, intervals that follow each other or have a start of their own, a start that means "now", `P9999Y`, payloads that pack several values into sub-intervals, and an event duration that cuts the intervals short or repeats them. `Table.At` answers what applies at a time, `Table.Intervals` makes intervals of rows again, and `WriteCSV` and `ReadCSV` exchange a table with a spreadsheet.
- **Resource groups** — `openadr.ResourceGroup`, served at `/resource_groups` by a VTN with `server.Config.ResourceGroups`, and `ResourceGroups`, `ResourceGroup`, `CreateResourceGroup`, `UpdateResourceGroup` and `DeleteResourceGroup` on the clients. Business Logic writes them and reads all; a VEN reads the groups that lead to a resource of its own, and of their children only those. **Not part of OpenADR 3.1.0**: proposed for a later revision, and implemented as OpenLEADR implements them.
- **Notifications over a WebSocket** — a subscription entry can name `openadr.MechanismWebSocket` in place of a callback URL; a VTN with `server.Config.WebSocket` serves `GET /notifiers/ws` and sends each client what such entries select, as that client may see it. `(*VEN).NotificationStream` and `(*BL).NotificationStream` open the stream, and `notification/websocket.Subscriber` keeps one open, with keep-alive and reconnecting. `Notifiers.WebSocket` says whether a VTN has it. **Not part of OpenADR 3.1.0**: an extension of OpenLEADR, which this module shares.
- **`Server.Close`** — ends the WebSockets of a VTN.
- **`Notification.ID`** — the ID OpenLEADR gives the operation a notification is about, when a VTN sends one.
- **`webhook.SenderConfig.MaxBackoff`** — the longest wait between two attempts to deliver a notification; one minute by default.
- **Parallel and failure-injection tests** (`e2e/chaos_test.go`, `make chaos`) — see Verification.
- **Examples** — `prices` (a public tariff, a client without credentials, the prices as a table), `websocket`, `resourcegroups` and `discovery`, each self-contained and run in CI; `ven`, a VEN for the command line that finds a VTN, registers, prints its schedule, reports and watches; and `tariff`, Business Logic that publishes a schedule from a CSV file and reads the reports on it. Together with `examples/vtn` they are the three roles of an OpenADR system as three programs, which the README now introduces. `examples/vtn` takes `-anonymous`, `-websocket`, `-resource-groups` and `-advertise`.

### Changed

- The start of an interval period is accepted as `0001-01-01` and as `0001-01-01T00:00:00`, the two ways the User Guide writes "now", which are not date-times of the schema. v0.1.0 rejected them.
- `storage.Store` gained `ResourceGroups()`. A resource that is deleted leaves the resource groups that held it.
- `GET /notifiers` and subscriptions are served when a VTN has any way to notify: a webhook sender, an MQTT publisher or WebSockets. A subscription that asks for a mechanism the VTN has not is refused with 400.
- `callbackUrl` is left out of a subscription entry that is not to a webhook.
- The README's comparison with OpenLEADR and the ElaadNL client is brought up to date, and corrected in one row: OpenLEADR has subscriptions, which it delivers over WebSockets.
- API.md, ERRORS.md, SECURITY.md, ARCHITECTURE.md, INTEROP.md, docs/CONFORMANCE.md, PLAN.md and CONTRIBUTING.md are revised for all of the above.

### Fixed

- **The webhook sender's wait between attempts grew without bound.** It doubled after every failed attempt; with a large `Attempts` a notification could wait for hours behind a webhook that had long recovered, and after some thirty attempts the wait overflowed. It is now capped (`MaxBackoff`). With the default of four attempts nothing changes. Found by the new failure-injection test of webhooks.

- **Closing an MQTT connection could report it as lost.** A broker hangs up when it is told goodbye; when the client noticed that before it had finished closing, the connection ended with "connection lost" where it had been closed, and a publish after `Close` returned that error in place of the one for a closed connection. Seen on Linux only, and rarely.

### Verification

- `make check`: formatting for Go 1.23 and the local toolchain, staticcheck, golangci-lint, vet, govulncheck, all tests with the race detector, coverage of 91.8% of the library's statements, and the six self-contained examples.
- `make e2e`: 39 end-to-end tests of this module's clients against this module's VTN over HTTPS. Every feature above has one, through the public API of both sides. One of them builds and runs the three example programs as processes: a 24-hour tariff is published, the VTN is restarted and still has it, the VEN reads the prices and reports, and the publisher reads the report. The authorization matrix has 54 rows, the seven new ones for resource groups and WebSockets, each as five kinds of client.
- **Parallel and failure injection**, with the race detector: twelve clients at once on every kind of object, on the memory and the journal store, with the store checked for consistency after and every notification for order; a store that fails one call in five, before or after doing it (clients are told 500 and nothing of the cause, nobody is notified of a change whose request failed, the store stays consistent, everything works after); a network that cuts a third of the connections mid-request (every create is retried to exactly one object; the WebSocket subscriber reconnects); a webhook that answers 500, hangs, hangs up or loses its answer (every notification arrives, in order, while the API does not wait); a broker that drops every connection every 15 ms; tokens that expire while eight goroutines use them; and a journal cut at 44 different bytes, each of which opens to a consistent store that takes writes.
- Unit tests of the WebSocket protocol against frames written out by hand (fragments, control frames between them, masking in both directions, every violation and its close code); of the Multicast DNS codec against a compressed response as other implementations write one, and of both halves of `discovery` against each other on a network in memory, with loss, off-link queries, one-shot and multicast queriers; of `timeline` with a case per timing rule.
- The whole suite also on Linux, in containers with Go 1.23 and Go 1.26, the parallel and failure-injection tests four times over on each: they must not depend on the speed of the machine, and two of them did until this was done.
- Six fuzz targets, three of them new: WebSocket frames, DNS messages and CSV tables, beside durations, events and MQTT packets.
- `make interop` is green against the reference images of openadr-interop v0.2.0 (OpenLEADR v0.2.7, ElaadNL openadr3-client 2.4.0), pinned by digest: everything of v0.1.0, and new, against OpenLEADR, **resource groups** (create, nest, read, update, delete as Business Logic; visibility as two VENs) and **WebSocket notifications** (this module's subscriber receives the create, update and delete of an event, and nothing it may not see).
- **The MQTT client on brokers other people wrote**, which until now it had met only as a subscriber on Mosquitto: this module's VTN publishes to, and this module's subscriber receives from, Eclipse Mosquitto 2.1.2, NanoMQ 0.25.6, HiveMQ Community Edition 2026.5 and EMQX 6.3.1, each in a container as its maker ships it. On each: create, update and delete in order, to Business Logic with every target and to a VEN with its own; nothing on a VEN's topic that is not for it; a burst of 200 without loss or reordering; an event of a thousand intervals; and a restart of the broker, after which publisher and subscriber are both back. All four passed without a change to the client.
- `discovery` against the Multicast DNS responder of macOS, by hand, in both directions: the system's browser finds and resolves what `Advertise` announces, and `Browse` finds what the system registers.
- The conformance suite of openadr-interop v0.2.0: 24 of 24 against the VTN, as before, also with every new option turned on.

### Known limitations

- **The VTN's side of the new features has met no other implementation's client**: WebSockets, resource groups, anonymous access and compression are tested from this module's own clients, and, for the first two, this module's clients against OpenLEADR's VTN. The reference client of openadr-interop has no operations for them yet.
- **Resource groups and WebSocket notifications are not OpenADR 3.1.0** and may change: the first with the revision of the specification that adopts them, the second with OpenLEADR, which calls it experimental.
- A WebSocket is authenticated when it is opened and not again: a client whose token is revoked receives until it disconnects or the VTN restarts. Nothing is kept for a client that is not connected, and one that does not read fast enough is disconnected.
- An OpenLEADR VTN allows one WebSocket per client and frees the place of a closed one only when it next fails to send to it: a client that reconnects to it may be refused for a while. The subscriber keeps trying.
- A notification is lost when the store fails while the VTN looks up whom to tell. The request that caused it has succeeded.
- `discovery` speaks Multicast DNS over IPv4 only, does not probe for names that are already taken, and has been tried with one other responder, Apple's. Multicast DNS is not authenticated: a discovered VTN is an address to try, and the TLS certificate decides.
- `AllowAnonymous` makes every program and event without targets public. There is no rate limiting in the VTN.
- `timeline` cannot tell from an event whether several values in a payload are sub-intervals or belong together: the caller says (`Options.SubIntervals`). `RandomizeStart` is carried, not applied.
- Nobody is notified of changes to resource groups.
- The brokers are tested without TLS and without a login. With a login the MQTT client has met Mosquitto, in the OpenLEADR image; with TLS, this module's own test broker only.
- Unchanged from v0.1.0: webhooks have not been tested against another implementation, and the VTN's MQTT notifications have been read by this module's own subscriber only; notifications are not durable; no SQL store.

---

## v0.1.0

**Date:** 2026-10-13
**Previous release:** v0.0.1

## Summary

The rest of OpenADR 3.1.0: subscriptions, notifications by webhook and by
MQTT on both sides, and the MQTT topic operations, which brings the VTN to
all 45 operations of the specification. With it a validator for JSON Web
Tokens, a store that survives a restart, and an end-to-end test suite of
this module's clients against this module's VTN.

**Upgrade notes**

- `storage.Store` has a new method, `Subscriptions`. An implementation of the interface outside this module has to add it; `storage.Memory` and the new `storage.File` have it.
- `server.Config.TokenURL` was already required to be an absolute URL in v0.0.1; nothing else in a v0.0.1 configuration changes meaning. A VTN that is given neither `Webhooks` nor `MQTT` answers 501 for subscriptions and notifiers, as before.

## Changes

### Added

- **Subscriptions** — `openadr.Subscription`, `ObjectOperation` and `Notification`, and on both clients `Subscriptions`, `Subscription`, `CreateSubscription`, `UpdateSubscription` and `DeleteSubscription`. In the VTN: all five operations, with the `programID`, `clientName` and `objects` filters.
- **Webhook notifications** (`notification/webhook`) — `Sender` delivers a VTN's notifications: in order per callback URL, with retries and backoff, with the subscription's bearer token. By default it accepts https URLs only, follows no redirect and connects to public addresses only, checked on the address actually connected to. `Handler` is the receiving side: it answers the VTN's verification request, checks the bearer token and decodes the notification.
- **Callback verification** — before the VTN accepts a subscription it sends `GET <callbackUrl>?echo=<random>` and requires the value back, as the specification asks. A URL that fails is refused with 400.
- **MQTT notifications** (`notification/mqtt`) — `Publisher` sends a VTN's notifications to a broker at QoS 1, in order, reconnecting as needed; `Subscriber` receives them in a client and resubscribes after a lost connection. Both use this module's own MQTT 3.1.1 client: no dependency was added.
- **Notifier discovery** — `GET /notifiers` and the 12 MQTT topic operations in the VTN; `Notifiers` and `MQTTTopics` on both clients. Topics that carry every object of a kind are given to Business Logic; a VEN is given the topics of its own ven object, on which the VTN publishes what that VEN may see.
- **Who is told what** — by webhook, a subscriber is notified of what a search of its own would show it; by MQTT, each ven's topics carry what its VEN may read by ID. In both, a VEN is shown only the targets it was granted.
- **`auth.JWTValidator`** — validates JSON Web Tokens of an identity provider: RS256/384/512, ES256/384/512, EdDSA and HS256/384/512, with static keys or the provider's key set (JWKS, fetched on demand and rate-limited), and checks of expiry, `nbf`, issuer and audience. The kind of key decides the algorithms it verifies.
- **`storage.File`** (`storage.OpenFile`) — a store that survives a restart: everything in memory, every change appended to a journal file and synced before the write returns, the journal replayed and compacted at start. For a standalone VTN of modest size.
- **End-to-end tests** (`e2e/`, `make e2e`) — this module's clients against this module's VTN over HTTPS: the workflow, roles and ownership, targeting, paging, webhooks, MQTT with a broker in the test, JWTs, a restart on the journal store, and a matrix of every operation as five kinds of client.
- **Examples** — `examples/notifications`: a VEN that subscribes and is told of a new event. `examples/vtn` takes `-webhooks`, `-insecure-webhooks`, `-mqtt` and `-store`.

### Changed

- `storage.Store` gained `Subscriptions()`, which stores `storage.SubscriptionRecord`: the subscription, and whether the subscriber was Business Logic when it subscribed.
- A `server.Server` that is given `Webhooks` or `MQTT` causes background activity: the sender and the publisher have goroutines of their own, and the embedding program closes them on shutdown.
- The README has a comparison with OpenLEADR and the ElaadNL client.

### Verification

- `make e2e`: 16 end-to-end tests, among them an authorization matrix of 47 operations, each as no client, a client with a forged token, the owning VEN, another VEN and Business Logic.
- Unit tests of the webhook sender's address rules, ordering, retries and shutdown; of the MQTT client against packet bytes written out from the MQTT 3.1.1 standard, and against connection loss; of the JWT validator against forged tokens (no signature, `alg: none`, a public key used as an HMAC secret, wrong key, changed payload, wrong issuer and audience); of the journal store against restart, a crash in the middle of a write, corruption and a disk that stops taking writes.
- Three fuzz targets: the duration parser, the event decoder and the MQTT packet reader.
- `make interop` is green against the reference images of openadr-interop v0.2.0 (OpenLEADR v0.2.7 with a Mosquitto broker, ElaadNL openadr3-client 2.4.0), pinned by digest: everything of v0.0.1, and MQTT notifications from OpenLEADR. The VEN finds the broker and its topics through OpenLEADR's API, and this module's subscriber receives the create, update and delete of an event on Mosquitto.
- The conformance suite of openadr-interop v0.2.0, with its authorization scenarios: 24 of 24 against the VTN.

### Known limitations

- **Webhooks, and the VTN's side of MQTT, have not been tested against another implementation.** OpenLEADR has no webhook subscriptions, and the reference client cannot subscribe yet. The MQTT publisher has met this module's test broker only; the subscriber is tested on Mosquitto with OpenLEADR's notifications.
- Notifications are delivered at least once while the VTN runs, and are not durable: what is queued when the process stops is lost. A client that must not miss a change still polls, and does so after a reconnect.
- The VTN decides what it publishes on which MQTT topic; who may read a topic is for the broker's access control, which this module does not configure.
- No notification for `READ`, which the schema lists as an operation.
- `storage.File` is not a database: one process, all objects in memory. A SQL store is not included: the pure-Go SQLite driver needs a newer Go than this module supports and would end its freedom from dependencies. It is to follow as a separate module.
- What a webhook subscriber may be told is decided by its role when it subscribed, not by its token at the time of the notification.

---

## v0.0.1

**Date:** 2026-10-12
**Previous release:** none

## Summary

First release: an OpenADR 3.1.0 VEN client and Business Logic client
(`client`) and a VTN as an embeddable `http.Handler` (`server`) in pure Go,
on a shared domain model. Programs, events, reports, VENs and resources,
with OAuth2 client credentials, scopes, object ownership and targeting. No
dependencies outside the standard library; Go 1.23 or later.

The clients are tested against the OpenLEADR VTN v0.2.7, and the VTN with
the ElaadNL openadr3-client 2.4.0, through the reference images of
[otfabric/openadr-interop](https://github.com/otfabric/openadr-interop)
v0.1.0.

Subscriptions, webhooks and MQTT notifications are not implemented, and the
only store is in memory. The API is not frozen: until v1.0.0 a minor release
may change it.

## Changes

### Added

- **`openadr`** (the module root) — the domain model: `Program`, `Event`, `Report`, `VEN`, `Resource`, intervals, payload descriptors and report descriptors, independent of any one revision's JSON. `Value` holds a number, string, boolean or point. `Duration` is an ISO 8601 duration as the specification's pattern defines it, with calendar arithmetic (`AddTo`) and conversion to and from `time.Duration`. `Validate` on every object checks it against the 3.1.0 schema.
- **`client`** — `VEN` and `BL`, the two roles of the specification, each with the operations its scopes allow: searching and reading everything they may see, and creating, updating and deleting programs and events (BL), reports (VEN), VENs and resources (both). `context.Context` on every call; `Each` iterates over a whole search result page by page.
- **OAuth2 in the client** — the client-credentials grant, token endpoint discovery through `GET /auth/server`, a token cache that renews shortly before expiry, and one retry with a fresh token when the VTN answers 401. A VTN reached over HTTPS cannot redirect the client secret to a cleartext token endpoint. `TokenSource` plugs in any other way of getting a token.
- **`server`** — the VTN: every operation on programs, events, reports, VENs and resources, with filters and paging, the scope checks of the specification, ownership of VEN-created objects, and targeting with target hiding. Errors are problem objects. `GET /auth/server` and an optional `POST /auth/token`.
- **`auth`** — `Validator`, the interface through which the VTN resolves a bearer token to a client ID and scopes, so that it works with any identity provider; the scopes of OpenADR 3.1.0; and `Issuer`, an in-memory client-credentials token service for tests, examples and small deployments.
- **`server/storage`** — `Store`, the persistence boundary of the VTN, which enforces name uniqueness and references atomically, and `Memory`, the in-process implementation.
- **Errors** — `*openadr.Error` for a VTN's error answer, matching `ErrBadRequest`, `ErrUnauthorized`, `ErrForbidden`, `ErrNotFound` and `ErrConflict` through `errors.Is`; `*openadr.ValidationError` for an object that violates the schema, raised before anything is sent; `*client.TokenError` for a refused token request. See [ERRORS.md](ERRORS.md).
- **Examples** — `examples/quickstart` runs a VTN, a Business Logic client and a VEN through the program → event → report workflow in one process; `examples/vtn` is a standalone VTN.
- **Version strategy** — the JSON of a revision lives in `internal/wire/<revision>` behind one codec interface, so that OpenADR 3.0.1 can be added without a second public model. See [ARCHITECTURE.md](ARCHITECTURE.md).

### Verification

- Unit and end-to-end tests with the race detector; 86% statement coverage of the library packages.
- Fuzz targets for the duration parser and the event decoder.
- `make interop`: the clients against the OpenLEADR VTN v0.2.7 (workflow, token handling, errors, VENs, resources, targeting), and the ElaadNL openadr3-client 2.4.0 against the VTN (34 read operations and the workflow, checked in the VTN's store). See [INTEROP.md](INTEROP.md).
- The conformance suite of openadr-interop, which asserts the specification's OpenAPI document: 21 of 21 scenarios against the VTN.

Two faults were found by these runs and fixed before the release: the client rejected `ven` objects without `objectType`, which OpenLEADR sends, and the VTN announced a relative token URL, which the ElaadNL client cannot use and the schema does not allow.

### Known limitations

- Subscriptions and the notifier endpoints answer 501: 27 of the 45 operations of OpenADR 3.1.0 are implemented. No webhook or MQTT notification delivery.
- The only `Store` is in memory: a VTN loses its objects when it stops.
- OpenADR 3.1.0 only; no 3.0.x.
- No gzip, no mDNS discovery of local VTNs, no VTN mode without authentication.
- Properties the schema does not define are ignored, not kept.
- Where the specification leaves room, the VTN has made choices that another implementation may make differently: see [docs/CONFORMANCE.md](docs/CONFORMANCE.md).
- Verified against OpenLEADR and the ElaadNL client only. Not certified by the OpenADR Alliance.

---
