# Observability: otfabric/go-openadr

What a program can know about a client and a VTN beside what their calls
return: logs, metrics, and the errors to tell failures apart by. Retries are
here too, because they are what the logs and metrics are most often read
for. Signatures are in [API.md](API.md), the errors in [ERRORS.md](ERRORS.md);
[examples/observability](examples/observability/main.go) runs all of it.

Everything here but the [counters](#counters) is off by default and costs
nothing when off: a client or a VTN that is given no logger, no metrics and
no retry policy behaves as it did before they existed. The counters are
kept always, as a few atomic integers.

## Logging (silent by default)

Logging uses `*slog.Logger`, given in the configuration of whatever is to
log. Without one, nothing is written anywhere: not to `slog.Default()`, not
to standard error.

| Who | Configuration | Debug | Info | Warn | Error |
|---|---|---|---|---|---|
| Client | `client.Config.Logger` | every call: operation, duration, error | a token renewed because the VTN refused the old one | every retry: operation, attempt, wait, error | a callback that did not return normally |
| VTN | `server.Config.Logger` | every request: operation, status, duration | | with an `Outbox`: a recorded notification given up (too old, its subscription gone or no longer naming its callback URL, refused for good), the notifications recorded for the subscriptions of a client at their limit (once, until one is recorded again), a notification not recorded within `StoreTimeout` (sent only if it is recorded later) or not recorded at all (sent once, unrecorded), the recorded notifications that could not be read | a failure answered with 500: method, path, error; a notification that could not be decided, or whose reads of the store failed or did not return within `NotificationTimeout` (`openadr: notification failed`); a callback that did not return normally |
| Webhook sender | `webhook.SenderConfig.Logger` | | | a notification dropped (its host's, its owner's or the whole queue full, or its place taken by another owner's) or not delivered | a callback that did not return normally |
| Webhook handler | `webhook.Handler.Logger` | | | a request refused (below) | a notification answered 500 (below); a `Notify` that did not return normally |
| MQTT publisher, subscriber | `mqtt.PublisherConfig.Logger`, `mqtt.SubscriberConfig.Logger` | | | broker unreachable, connection lost, notification dropped (the publisher's queue, or the subscriber's queue for `Notify`, full), a notification MQTT cannot carry (dropped), a message that is not a notification (topic and error cut to 256 bytes) | a callback that did not return normally |
| WebSocket subscriber | `websocket.SubscriberConfig.Logger` | | | VTN unreachable, connection lost, notification dropped (the queue for `Notify` full) | a callback that did not return normally |
| Advertiser | `discovery.Advertisement.Logger` | | | a packet that could not be sent or received | a handler of the Logger that did not return normally |

```go
logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
ven, err := client.NewVEN(client.Config{BaseURL: url, Credentials: creds, Logger: logger})
```

**What is never logged:** request and response bodies, bearer tokens, client
secrets, and the query of a callback URL, which may hold a secret of its
subscriber; the webhook sender takes that query out of the error of a
failed request, before it is logged or given to `Metrics.OnFailed` or the
done function of `SendConfirmed`. The line of a call or a request names the *operation*
(`GET /events/{id}`), not the path, so object IDs stay out of the debug log;
an error names its path, as the error itself does.

The context of a call is passed to the logger (`DebugContext`, ...), so a
handler that reads trace IDs from the context sees them.

**Where entries are written.** The client, the VTN for a request and
`webhook.Handler` write an entry on the goroutine of the call or request
it is about. The webhook sender, the MQTT publisher and subscriber, the
WebSocket subscriber, the advertiser and the VTN's outbox hand their
entries to a goroutine of the component's own, which writes them one at a
time, in order, after the event: a handler that blocks holds up the
entries after it, and no delivery, publish, connection or answer. At most
256 entries and Metrics callbacks wait for that goroutine
(`webhook.SenderConfig.ObservationQueue`; 64 entries for the advertiser);
past that they are dropped, and counted in `Stats` (see
[Counters](#counters)). A test or a program that reads the log right after
an event waits for its entry.

### The webhook handler

`webhook.Handler` writes one entry for each request it refuses or fails
on, and none for a request it answers 200; the context of the request goes
to the logger. Every entry has the fields `status` and `reason`:

| Level | Message | `reason` | Other fields |
|---|---|---|---|
| Warn | `webhook: request refused` | `echo parameter missing or longer than 256 bytes` (400), `method not allowed` (405), `bearer token missing or wrong` (401), `body longer than MaxBodyBytes` (413), `body could not be read` (400), `not a notification` (400) | `method`; `error` for a body that could not be read or is not a notification |
| Error | `webhook: notification failed` | `Notify returned an error`, `no Notify`, `Version not supported` (500) | `error`, the error of `Notify` or of `Version` |

The handler never logs a token, the body, the path or the query of the
request (the callback URL may hold a secret of the subscription). What the
request chose, the `method` and an `error` that may quote the body, and the
error of `Notify`, are cut to 256 bytes at a character boundary and quoted
as a Go string, so that no line break or control character of the peer's
reaches the log: `"PUT"`, and for one that was cut its first 256 bytes and
its length, `"XX…XX"... (300 bytes)`.

## Metrics

Metrics are interfaces of a few callbacks, given in the configuration. The
module has no metrics library of its own and depends on none: an
implementation is a few lines that feed whatever the program uses, a
Prometheus counter and histogram, OpenTelemetry instruments, `expvar`.

The callbacks of a client and of a VTN run on the path of the call or
request, without a lock of the module held: one that is slow holds up the
call it is made for, and no other. Those of the deliveries (the webhook
sender, the MQTT publisher and subscriber, the WebSocket subscriber) are
handed to a goroutine of the component's own, as its log entries are, and
made after the event, one at a time and in order: one that is slow holds
up the callbacks after it, and those that do not fit in the queue are
dropped and counted. The one exception is `OnReceived` of a subscriber,
which runs just before `Notify`, on its goroutine. None of them may block:
count, observe, return. They are called from many goroutines.

### A client's calls

`client.Config.Metrics` takes a `client.Metrics`:

| Callback | When |
|---|---|
| `OnRequest(op)` | a call begins |
| `OnResponse(op, duration)` | it succeeded |
| `OnError(op, duration, err)` | it failed for any reason but time |
| `OnTimeout(op, duration)` | it ran out of time (`openadr.ErrTimeout`) |

Every call gives one `OnRequest` and exactly one of the other three. A call
is what a method of `VEN` or `BL` does, however many HTTP requests that
takes: the token request before it, the one retry with a fresh token after a
401, and the retries of the policy are all inside it. So these numbers are
what the *caller* experienced.

A value that also has `OnAttempt(op, attempt, duration, err)`
(`client.AttemptMetrics`) is told of every attempt as well, which is where
retries show: attempts minus calls is the number of retries.

`op` is the operation as the specification names it, by method and path,
with `{id}` where an ID stands: `GET /events`, `PUT /programs/{id}`,
`GET /notifiers/mqtt/topics/vens/{id}/events`, `GET /notifiers/ws`. The set
is small and fixed, so it is fit to be a label. `err` is the error the
method returns: label by `errors.Is` against the sentinels of
[ERRORS.md](ERRORS.md), never by its text.

A call that is refused before anything is sent, an invalid object or ID, is
not a call to the VTN and is not reported.

### A VTN's requests

`server.Config.Metrics` takes a `server.Metrics`:

| Callback | When |
|---|---|
| `OnRequest(op)` | a request arrives |
| `OnResponse(op, status, duration)` | it has been answered |

`op` is the route, in the same form as on the client; a request that is no
operation of the VTN (an unknown path, a method the path does not have) is
`other`, so that a scanner cannot make labels. A request that opens a
WebSocket is answered when the WebSocket is open, with status 101: its
duration is that of the handshake, not of the connection.

The same value may implement three extensions:

| Interface | Callback | When |
|---|---|---|
| `server.NotificationMetrics` | `OnNotification(mechanism, object, operation)` | a notification is handed to a mechanism: `WEBHOOK`, `MQTT` or `WEBSOCKET`; once per webhook request, per message to the broker, per WebSocket. It runs on the VTN's goroutine of observations, one call at a time with the log entries of the VTN's own goroutines, after the write it is for may have been answered; at most 256 wait, past which they are dropped and counted (`ObservationsDropped`) |
| `server.NotificationLossMetrics` | `OnNotificationsLost(object, lostBefore)` | before the next notification of an object is handed over for a subscriber, when `lostBefore` of them were dropped because too many waited to be handed over (`ServerStats.NotificationsDropped`); also logged as a warning with `lost_before`. On the same goroutine as `OnNotification` |
| `server.SocketMetrics` | `OnSocketOpened()`, `OnSocketClosed(reason)` | a client's WebSocket opens, and ends: `closed` (by the client, or lost), `slow` (its queue was full), `shutdown` |

`OnNotification` says what the VTN *decided* to send. What became of it is
for the sender to say:

### Deliveries

| Who | Configuration | Callbacks |
|---|---|---|
| Webhook sender | `webhook.SenderConfig.Metrics` | `OnDelivered(attempts, duration)`, `OnFailed(attempts, duration, err)`, `OnDropped()`: every notification ends in exactly one |
| MQTT publisher | `mqtt.PublisherConfig.Metrics` | `OnPublished()`, `OnDropped()` (a full queue, or a notification MQTT cannot carry: a topic with a wildcard or NUL, a topic or body too long), `OnConnected()`, `OnDisconnected(err)`; `OnLateAck()` with `mqtt.LateAckMetrics` |
| MQTT subscriber | `mqtt.SubscriberConfig.Metrics` | `OnReceived()`, `OnDropped()` (the queue for `Notify` full), `OnConnected()`, `OnDisconnected(err)`; `OnLateAck()` with `mqtt.LateAckMetrics` |
| WebSocket subscriber | `websocket.SubscriberConfig.Metrics` | `OnReceived()`, `OnConnected()`, `OnDisconnected(err)`; a notification dropped for a full queue is counted in `Stats().Dropped` and logged |

A `Metrics` of the MQTT publisher or subscriber that also implements
`mqtt.LateAckMetrics` is told by `OnLateAck()` of every acknowledgement
from the broker (PUBACK, SUBACK, UNSUBACK) that nothing waits for: the
answer to a publish or a subscription that was given up on (its 30 seconds
ran out, or `Close` gave it up), which came after all, or one that answers
nothing. It is dropped and completes no other request. A few after a
timeout are expected; a steady count is a broker that answers late or
answers what was not asked. It is handed over like the other callbacks, not
made on the goroutine that reads the connection, and must not block either.

The ones to alert on: `OnDropped` anywhere (a queue was full: a webhook or
the broker has been away too long, or a subscriber's `Notify` has fallen
behind, and notifications are being lost; for the webhook sender the queue
is that of the webhook's host or of its owner),
`OnFailed` of the webhook sender, `slow` WebSockets, a subscriber whose
`OnDisconnected` keeps coming without an `OnConnected` between, and any of
the counters below that grows.

## Counters

What a component gave up waiting for, dropped or discarded is counted by
the component itself, whether or not it has a `Metrics` or a `Logger`, and
read with its `Stats` method. The counts start at zero when the component
is made and only grow, but for the gauges `AbandonedCallbacks`,
`AbandonedLogCalls`, `AbandonedDials`, `AbandonedRequestsRunning`,
`AbandonedCallsRunning`, the `Running` and `Abandoned` of `DecisionStats`
and the `AbandonedFetches` and `AbandonedClockCalls` of `auth.JWTStats` and
`client.TokenStats`: those are calls given up on that are still running,
and go back to zero when they return. Each has a cumulative count beside it
that never decreases (`AbandonedCallbacksTotal`, `AbandonedLogCallsTotal`,
`AbandonedDialsTotal`, `AbandonedRequests`, `AbandonedCalls`,
`AbandonedTotal`, `AbandonedFetchesTotal`, `AbandonedClockCallsTotal`). `Stats` is up to date when the call that counted returns; the
Metrics callbacks that report the same events come after it, and may be
dropped.

| Who | Method | Counters |
|---|---|---|
| VTN | `(*server.Server).Stats()`, `server.ServerStats` | `AbandonedCalls`: calls of the application's code it stopped waiting for (the store calls of a write after `StoreTimeout`, the reads and `Authorizer` decisions that prepare notifications after `NotificationTimeout`, the calls of `Config.Webhooks` and the MQTT `Publisher` that hand a notification over after `NotificationTimeout`, the outbox's `Outbox`, `Store`, sender and `Now`); `AbandonedCallsRunning`: those of them still running; `CallsRefused`: calls not made because one of the same kind for the same owner, or 16 in all, given up on still ran, or because their bound had ended (a read of the preparation fails, a decision about a notification refuses, a write is answered 503 at once); `UncertainWrites`: writes answered 504 whose store had not answered; `ReservationTimeouts`, `ReservationsRefused`: writes answered 503 after `WriteWait`, or at once with 16 waiting for the same object; `NotificationsUndecided`; `NotificationsDropped`: notifications not handed over, because too many waited for the same object and subscriber, for the subscriber or in all, or because a call of the same mechanism (of the webhook sender: for the same subscriber, or 8 in all) that was given up on had not returned; `HandoffsDiscarded`: those still waiting after `Shutdown` had let them be handed over for up to 2 seconds; `ObservationsDropped`, `ObservationsDiscarded`: log entries of the VTN's own goroutines and `OnNotification` calls; `ShutdownAbandoned`: what a `Shutdown` or `Close` left running |
| VTN decision hooks | `(*server.Server).DecisionStats()`, `server.ServerDecisionStats` | per hook (`Validator`, `Limiter`, `Authorizer`, `Verify`): `Running`, `Abandoned`, `AbandonedTotal`, `Late` (returned after the VTN stopped waiting), `NotCalled` (refused without a call) |
| Webhook handler | `(*webhook.Handler).DecisionStats()`, `webhook.DecisionStats` | the same, for `Authorize` |
| JWT validator | `(*auth.JWTValidator).Stats()`, `auth.JWTStats` | `AbandonedFetches`, `AbandonedFetchesTotal`: fetches of the key set given up on; `AbandonedClockCalls`, `AbandonedClockCallsTotal`: calls of `JWTConfig.Now` given up on |
| VEN and BL clients | `(*client.VEN).TokenStats()`, `(*client.BL).TokenStats()`, `client.TokenStats` | `AbandonedFetches`, `AbandonedFetchesTotal`: token requests given up on |
| VEN and BL notification streams | `(*client.VEN).StreamStats()`, `(*client.BL).StreamStats()`, `client.StreamStats` | `TLSSessionsDropped`: session tickets not handed to the `ClientSessionCache` of the transport's TLS configuration, because 16 waited for its `Put` |
| Webhook sender | `(*webhook.Sender).Stats()`, `webhook.SenderStats` | `Delivered`, `Failed`, `Dropped`; `AbandonedRequests`: requests of a `SenderConfig.HTTPClient` given up a second after their `Timeout`; `AbandonedRequestsRunning`: those of them still running; `RequestsNotMade`: attempts failed without a request while one of them ran for the same host, or four times `Workers` in all; `ObservationsDropped`, `ObservationsDiscarded`; `AbandonedCallbacks`, `AbandonedCallbacksTotal` |
| MQTT publisher | `(*mqtt.Publisher).Stats()`, `mqtt.PublisherStats` | `Published`, `Dropped`, `Discarded` (given up by `Close`), `LateAcks`, `ObservationsDropped`, `ObservationsDiscarded`, `AbandonedCallbacks`, `AbandonedCallbacksTotal`; `AbandonedDials`, `AbandonedDialsTotal`: connection attempts given up on; `TLSSessionsDropped`: session tickets not handed to the `ClientSessionCache` of `Broker.TLS`, because 16 waited for its `Put` |
| MQTT subscriber | `(*mqtt.Subscriber).Stats()`, `mqtt.SubscriberStats` | `Received`, `Delivered` (handed to `Notify`), `Dropped`, `Discarded` (received and not handed to `Notify` before `Close`), `LateAcks`, `ObservationsDropped`, `ObservationsDiscarded`, `AbandonedCallbacks`, `AbandonedCallbacksTotal`, `AbandonedDials`, `AbandonedDialsTotal`, `TLSSessionsDropped` |
| WebSocket subscriber | `(*websocket.Subscriber).Stats()`, `websocket.Stats` | as the MQTT subscriber, without `LateAcks`, `AbandonedDials` and `TLSSessionsDropped` (those of its stream are the client's `StreamStats`) |
| Advertiser | `(*discovery.Advertiser).Stats()`, `discovery.AdvertiserStats` | `SendFailures`, `ReceiveFailures`, `LogEntriesDropped`, `LogEntriesDiscarded`, `AbandonedLogCalls`, `AbandonedLogCallsTotal` |

`ObservationsDropped` (and `LogEntriesDropped`) are Metrics callbacks and
log entries that did not fit in the queue of the goroutine that makes them;
`ObservationsDiscarded` those still waiting when `Close` ran out of time;
`AbandonedCallbacks` a callback, done function or `Notify` still running
then (at most one per goroutine that makes them). A growing
`ObservationsDropped` means a Metrics or a log handler slower than what it
reports on; the callbacks then undercount, the other counters do not.

## Security-relevant facts

Who asked for what, and what became of it, is reported as a typed value, not
as a log line, by four callbacks. Each is off unless set, costs nothing then
(`TestServeHTTPAllocationBudgetUnset` holds a request to the allocations of
v0.9.1, and the 9 that the bounded call of the required `Validator` adds
since v0.14.0), runs on a goroutine of its own while the caller waits, and cannot
change an outcome: one that does not return normally is logged as below and
the answer stands. A decision about a notification that has not come within
`server.Config.NotificationTimeout` refuses it: it is counted
(`ServerStats.NotificationsUndecided`), and reported to `OnAuthorization`
as `ended` if it comes later.

| Callback | Value | Stage | Key |
|---|---|---|---|
| `server.Config.OnRequestDone` | `server.RequestReport`: client ID or anonymous, remote address, operation, status, `RequestOutcome` (`answered`, `not answered`, `unauthenticated`, `validator failed`, `scope`, `limited`, `forbidden`, `hidden`, `refused`, `decision ended`, `decision timed out`), the error, the duration | answered: the status was written, or the request ended without one | `ID`, from 1, per `Server` |
| `server.Config.OnAuthorization` | `server.AuthorizationDecision`: what the Authorizer was asked (a request, or a notification with its mechanism, subscription and callback URL or topic), `DecisionOutcome` (`allowed`, `refused`, `failed`, `ended`, `timed out`), the status of a refusal, the error, the duration | decided: an allowed operation can still be refused when it is stored | `ID`, that of the request; a notification has that of the request that changed the object |
| `webhook.Handler.OnNotification` | `webhook.NotificationReport`: `NotificationOutcome` (`delivered`, `failed`, `unauthorized`, `refused`, `decision ended`, `invalid`, `verified`, `other`, `not answered`, `decision timed out`), status, object type and operation, remote address, error | answered | the request |
| `auth.IssuerConfig.OnToken` | `auth.TokenReport`: `TokenOutcome` (`issued`, `invalid client`, `invalid scope`, `invalid request`, `unsupported grant`), status, the client ID claimed (at most 256 bytes) and whether it authenticated, the scopes issued, remote address | answered | the request |

No value holds a token, a secret, a body or the query of a callback URL. An
error is the one the decision returned or the failure of the code that made
it: for the application's log, never for a label. A client ID is the
Validator's, or for `TokenReport` the one claimed; neither is fit to be a
label.

`(*server.Server).MetricsExtensions()` says which of `NotificationMetrics`
and `SocketMetrics` the configured `Metrics` implements, and so which of
their callbacks are called: a wrapper that embeds a `Metrics` implements
neither, and its `OnNotification` and socket callbacks are silently never
called.

## Callbacks that do not return normally

Application code that the module calls and that does not return normally (a
callback such as `Notify` or `Dial`, a metrics hook, the handler of a
logger, a `SenderConfig.HTTPClient`, and, on the goroutines of a VTN,
`Verify` of its `WebhookSender`, the store calls of a write that was
answered before they returned, the reads and decisions that prepare
notifications and, with an `Outbox`, the outbox, the store, `SendConfirmed`
and `Config.Now`) is stopped where it was called. Once the module has
released its locks, the logger of the component writes, at error level:

| Field | Value |
|---|---|
| message | `<prefix>: callback did not return normally`; the prefix is `openadr` for the client and the VTN, `webhook`, `mqtt`, `websocket` or `discovery` |
| `callback` | what was called: `Notify`, `Dial`, `Metrics.OnReceived`, `SendConfirmed done`, `SenderConfig.HTTPClient`, `WebhookSender.Verify`, `Config.Authorizer`, `Store`, `Outbox.Deliveries`, `Config.Now`, `Logger`, ... |
| `value` | what it ended with |
| `stack` | the stack of the goroutine where it ended |

The module then goes on: as if a callback or a metrics hook had returned,
and as if the other code had failed (a callback URL that could not be
verified, a notification that stays recorded for the next attempt). A
handler of the logger that does not return normally loses that entry and is
reported once more in the same way, with `callback` `Logger`; when it does
not return normally for that entry either, the entry is dropped. Without a
logger nothing is written, and the module goes on all the same.

A `Notify` of `webhook.Handler` runs in an HTTP request instead: one that
does not return normally is answered 500. With a `Logger` it is reported
there as above; without one it is written with its stack where the
`http.Server` that serves the Handler writes errors (its `ErrorLog`, or the
standard logger), as `net/http` writes a handler that does not return
normally. `http.ErrAbortHandler` is passed on to `net/http`.

## Retries

A client retries one thing by itself: a request answered with 401 is sent
once more with a fresh token. Everything else is for a policy,
`client.Config.RetryPolicy`, and without one nothing else is retried.

```go
ven, err := client.NewVEN(client.Config{
    BaseURL:     url,
    Credentials: creds,
    RetryPolicy: client.ExponentialBackoff(200*time.Millisecond, 30*time.Second, 4),
})
```

`ExponentialBackoff(base, max, attempts)` waits `base` before the second
attempt and twice as long before each one after, up to `max`, randomized
between half and all of that so that clients that failed together do not
come back together, and gives up after `attempts` attempts.
`NewExponentialBackoff` has the rest: no jitter, no limit, retrying
timeouts. A policy of your own is one method.

**What a policy is asked about** is decided by the client, and a policy
cannot widen it:

| Failure | Read, update, delete | Create (POST) |
|---|---|---|
| The connection could not be made | retried | retried: nothing was sent |
| 429, 503 | retried | retried: refused before anything was done |
| The connection was lost, or timed out ¹ | retried | **not** retried ² |
| 502, 504 | retried | **not** retried ² ³ |
| A token could not be had (the token endpoint failed the same way) | retried | retried: nothing was sent |
| 400, 401 after a fresh token, 403, 404, 409, 500, 501 | never | never |
| The context was cancelled | never | never |

¹ A timeout only with `RetryOnTimeout`: a call that used up its time once
often does again, and a caller that set a short timeout meant it.

² The VTN may have created the object, and a second create would make a
second one, or fail on its name. `Config.RetryCreates` lets the policy
retry these too, for a caller that takes that on: where names are unique
(programs, VENs, resources within a VEN) the second attempt is answered
`openadr.ErrConflict`, which then means "your first attempt arrived".
That holds while the other attempt's object exists: with `RetryCreates`,
an object deleted between the attempts can be created again by the
earlier attempt, when it reaches the VTN's store after the later one.
Events, reports and subscriptions have no such guard, and a retried create
of one can leave two.

³ This module's VTN answers 504 to a write whose store did not answer
within `server.Config.StoreTimeout`, with the detail `the store did not
answer in time; the write may still take effect`: it may have been applied,
and a create is not repeated after it.

**`Retry-After`.** When the VTN, or a gateway before it, says how long to
wait, the client waits at least that long, whatever the policy computed,
and the wait is in `openadr.Error.RetryAfter` for a caller without a
policy. The webhook sender does the same with a webhook's `Retry-After`,
up to its `MaxBackoff`.

**The context still rules.** A call's context bounds all its attempts and
the waits between them. When it ends during a wait, the call returns the
failure it was going to retry, not the context's error: that is what went
wrong. A wait that would outlast the context's deadline is not begun: the
call returns that failure at once.

**A delete that is retried** after the first attempt arrived finds nothing
and is answered 404. The object is gone either way.

**What the specification says.** OpenADR 3.1.0 does not speak of client
retries. It asks a VTN to back off when a webhook fails, which the webhook
sender does (`Attempts`, `Backoff`, `MaxBackoff`), and expects rate limiting
to be done by a gateway before the VTN, which is one place the 429 and the
`Retry-After` handled here come from. The other is this module's VTN when
it is given a `server.Config.Limiter`: it answers 429 with `Retry-After`
itself, for a client that has gone wrong. A limited request is counted like
any other, as a response with status 429 for its operation.

The other things that reconnect by themselves have a backoff of their own,
doubling to a minute: `mqtt.Publisher`, `mqtt.Subscriber` and
`websocket.Subscriber` (`Backoff` in their configuration). The MQTT ones
also wait it out after a connection that was lost, so that a broker that
drops every connection at once is not dialled again at once.
