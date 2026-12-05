# Testing go-openadr

How to run each tier. No external VTN is needed: tests run the clients against this module's VTN over loopback. Conventions are in [CONTRIBUTING.md](CONTRIBUTING.md#tests); peers and results in [INTEROP.md](INTEROP.md).

## Tiers

| Tier | Command | Prerequisites | In CI |
|---|---|---|---|
| Unit | `make test` | none | yes, Go 1.26 and 1.27, with `-race` |
| End-to-end | `make e2e` | none | yes |
| Parallel, failure injection | `make chaos` (`CHAOS_COUNT`, default 5) | none | once, as part of the tests |
| Fuzz | `make fuzz` (`FUZZTIME`, default 30s) | none | yes, 10s per target |
| Benchmarks | `make bench` | none | no |
| Example stores | `make storage` | Docker for PostgreSQL | yes, `storage` job |
| Recorded transcripts | `make transcripts-verify` | none | yes, `transcripts` job; the replays also run in `make test` |
| Interop | `make interop` | Docker | Interop workflow |
| Cross-compile | `make cross` | none | no |
| No dependencies | `make nodeps` | none | yes |

## Environment variables

| Variable | Effect |
|---|---|
| `OPENADR_CHAOS_SEED` | Replays one chaos seed |
| `OPENADR_INTEROP_REQUIRE` | A missing prerequisite fails the interop suite instead of skipping it (`make interop` sets it) |
| `OPENADR_INTEROP_<STACK>_IMAGE` | Replaces the pinned image of one stack |
| `OPENADR_STORAGE_REQUIRE`, `OPENADR_POSTGRES_DSN`, `OPENADR_POSTGRES_IMAGE` | The PostgreSQL store test |
| `OPENADR_TEST_MDNS` | Enables the multicast DNS test |

## Recorded transcripts

[testdata/transcripts](testdata/transcripts/README.md) holds exchanges
recorded against OpenLEADR v0.2.8 and v0.1.4, cB-Sigma v0.2.0 and the
ElaadNL client 2.4.2 (level D, software testbed), and cases built from the
OpenAPI documents of 3.1.0 and 3.0.1 (level E). The tests over them:

| Test | Package | What it does |
|---|---|---|
| `TestCorpusDecode` | `internal/transcript` | Decodes every JSON body (1263, 706 of them sent by another implementation) with the codec of its revision, encodes it again and compares |
| `TestSpecCases` | `internal/transcript` | The same for the specification cases (37 of 3.1.0, 13 of 3.0.1) and its example values |
| `TestTranscriptClientReplay` | `client` | Replays 515 recorded VTN answers through the VEN and BL clients: the request must be the recorded one, the result or error the recorded answer |
| `TestTranscriptServerReplay` | `server` | Replays 643 requests (498 of another implementation's client) to a new VTN set up as the recorded one; every answer must match |
| `TestTranscriptDifferential` | `server` | Sends the 312 requests of the scenarios recorded against OpenLEADR and cB-Sigma to this module's VTN; every different answer is classified |
| `TestTranscriptWebhooks` | `notification/webhook` | Replays cB-Sigma's webhook requests to `webhook.Handler` |
| `TestCorpusManifest`, `TestKnownTableUsed` | `internal/transcript` | The manifest and SHA256SUMS agree with the files; no entry of a table of known differences is stale |

`make transcripts-record` records them again (Docker), `make transcripts-spec`
rebuilds the cases (yq, python3), `make transcripts-manifest` the manifest.
`internal/transcript` is test infrastructure and is not in `COVER_PKGS`, as
`internal/mqtttest` and `internal/leakcheck` are not.

## Coverage

`make coverage` measures `COVER_PKGS`: the library packages, whichever package's tests exercise them. Excluded: the examples, `e2e`, the interop suite and the test helpers `internal/mqtttest` and `internal/guard/guardtest` (see the `COVER_PKGS` line of the [Makefile](Makefile)). `make coverage-check` fails below `COVER_MIN` (91), the same minimum as `coverage-min` in `.github/workflows/ci.yml`.

Each package of `COVER_PKGS` must also reach `COVER_PKG_MIN` (`make coverage-pkg-check`, in CI). Measured lowest at the time of writing: `internal/mqtt` at 83.6 %.

## Goroutine leaks

The packages that start goroutines, and `e2e`, run through `internal/leakcheck` in `TestMain`: the binary fails when a goroutine of this module is still running after the last test, and prints its stack. `internal/leakcheck` is a test helper of the standard library only, as the module has no dependencies.

## Lifecycle contract

What a type that runs goroutines or holds a connection promises about its `Close` and its callbacks, row by row of the contract matrix of otfabric/engineering (L1–L16), with the tests that hold it to that, or why a row does not apply.

| Row | What | Tests, or n/a |
|---|---|---|
| L1 Close twice | A second `Close` returns at once and changes nothing | `TestServerCloseFromSeveralGoroutines` (`server`), `TestPublisherCloseFromSeveralGoroutines`, `TestSubscriberCloseFromSeveralGoroutines` (`notification/mqtt`), `TestSenderCloseFromSeveralGoroutines` (`notification/webhook`), `TestSubscriberValidatesAndCloses`, `TestWebSocketSubscriberCloseFromSeveralGoroutines` (`e2e`), `TestAdvertiserCloseFromSeveralGoroutines` (`discovery`), `TestFileClosed` (`server/storage`), `TestCloseByClient` (`internal/ws`) |
| L2 Close from two goroutines | Eight goroutines call `Close` at once, up to 200 times over: all return, under `-race` | the tests of L1 but `TestSubscriberValidatesAndCloses` and `TestCloseByClient` |
| L3 Close during a blocked read | The read returns | `TestWebSocketShutdown` (`e2e`), `TestIdleTimeout` (`internal/ws`) |
| L4 Close during a write | `Close` does not wait for a write to a peer that reads nothing | `TestCloseWhileAWriteIsStuck` (`internal/mqtt`), `TestClientWriteToAPeerThatDoesNotRead` (`internal/ws`) |
| L5 Close during the handshake | The handshake ends and what it held is released | MQTT: `TestDialFailures` (`internal/mqtt`), `TestSubscriberCloseWhileSubscribing` (`notification/mqtt`); `websocket.Subscriber`: `TestWebSocketSubscriberCallbackCallsClose/Dial`; a VTN closed while a WebSocket is being opened: `TestServerCloseWhileAWebSocketOpens` (`server`) |
| L6 Cancel a pending request | The call returns the error of its context and is no longer waited for; the next request succeeds | `TestCancelledRequestAndLateAnswer` (`internal/mqtt`). HTTP: n/a, a call is one exchange of `net/http` and holds nothing of this module |
| L7 Late response | An answer to a request that is no longer waited for is dropped and counted by `OnLateAck` of a `Metrics` that has it (`mqtt.LateAckMetrics`); it completes no other request | `TestCancelledRequestAndLateAnswer` (`internal/mqtt`), `TestLateAcksAreCounted`, `TestLateAckThatDoesNotReturnNormally` (`notification/mqtt`). HTTP: n/a, as L6 |
| L8 Response after reconnect | | n/a: an MQTT session is clean and a new `Conn` each time; HTTP has no correlation IDs |
| L9 Callback calls a public method | The call returns with its usual result: callbacks run without a lock of the type held that another of its methods waits for; `Close` is L10 | `TestOnDroppedCallsPublish`, `TestNotifyCallsMethods` (`notification/mqtt`), `TestWebSocketSubscriberNotifyCallsMethods` (`e2e`), `TestNotificationHookCallsTheVTN` (`server`); L11 has the callbacks that block. `webhook.Handler.Notify` runs on the goroutine of its request, with no lock of the Handler |
| L10 Callback calls Close | Subscribers: `Close` from `Notify`, `Dial`, a Metrics callback or the Logger's handler returns once the Subscriber has stopped receiving, also when two callbacks call it at the same time, and no `Notify` begins after; one from another goroutine waits for a `Notify` in progress, for at most its bound (5 seconds, or the context of `Shutdown`). `webhook.Sender` and `mqtt.Publisher`: `Close` from a Metrics callback, a done function or the Logger's handler returns at once, also from two at the same time; what is queued is still sent, or given up when the context of that `Close` ends; the done function of a notification the Sender did not queue runs on the caller's goroutine, where `Close` waits. The VTN: `Close` from the `Authorizer`. `discovery.Advertiser`: `Close` from the Logger's handler | `TestSubscriberNotifyCallsClose`, `TestSubscriberCallbackCallsClose`, `TestSubscriberCloseFromTwoCallbacks`, `TestSubscriberOnReceivedCallsClose`, `TestSubscriberOnLateAckCallsClose`, `TestSubscriberCloseWaitsForNotify`, `TestPublisherCallbackCallsClose` (OnConnected, OnPublished, OnDropped, OnLateAck), `TestPublisherLoggerCallsClose`, `TestPublisherCloseFromOnDroppedDoesNotWait` (`notification/mqtt`), `TestSenderCallbackCallsClose` (OnDelivered, OnFailed, done, Logger), `TestSenderCloseFromTwoCallbacks`, `TestSenderCloseFromCallbackGivesUp` (`notification/webhook`), `TestCloseFromCallbacks` (`notification/websocket`), `TestWebSocketSubscriberNotifyCallsClose`, `TestWebSocketSubscriberCallbackCallsClose`, `TestWebSocketSubscriberOnReceivedCallsClose`, `TestWebSocketSubscriberCloseWaitsForNotify` (`e2e`), `TestAuthorizerLateDecision` (`server`), `TestCloseFromTheLogger` (`discovery`) |
| L11 Slow callback | One the module waits for (`Notify`, a hook on the path of a request) holds up its own caller, and no other; one it hands over (the Metrics and the Logger's handler of the senders, publishers, subscribers and the advertiser, a done function) holds up the callbacks after it, and nothing else. C1 below has the rest | `TestWebSocketSubscriberStuckNotifyKeepsConnection` (`e2e`), `TestPublishDoesNotWaitForAnotherPublishesCallback`, `TestPublisherObserverDoesNotHoldPublishing`, `TestSubscriberReaderKeepsReadingWhileNotifyBlocks` (`notification/mqtt`), `TestReaderKeepsReadingWhileNotifyBlocks` (`notification/websocket`), `TestSenderBlockedMetricsHoldNoWorker` (`notification/webhook`), `TestNotificationHookDoesNotHoldUpOthers` (`server`); a webhook that asks to wait delays only its own notifications: `TestWebhooksThatAskToWaitDelayOnlyThemselves` (`notification/webhook`) |
| L12 Queue at capacity | Dropped and reported | `TestWebSocketSlowClientAndReconnect` (`e2e`), `TestSenderMetricsDroppedAndClosed`, `TestOneHostDoesNotFillTheQueueOfAnother` and `TestSenderOwnerHasItsShareOfTheQueue` (`notification/webhook`), `TestMetrics`, `TestPublisherWithoutBroker`, `TestSubscriberQueueOverflowCounted` and `TestPublisherObservationsBounded` (`notification/mqtt`), `TestQueueOverflowCounted` (`notification/websocket`), `TestOutboxBoundsWhatOneClientRecords` and `TestAtMostSixteenWritesWaitForAnObject` (`server`) |
| L13 Concurrent sessions | | the e2e matrix (`TestAuthorizationMatrix`), `TestParallelClients` (`e2e`) |
| L14 Failure during construction | A constructor that fails leaves nothing behind: each checks what can fail before it starts a goroutine or keeps a socket or a file open | `TestNewRequiresConfig` (`server`), `TestConfig` (`notification/mqtt`), `TestSubscriberValidatesAndCloses` (`e2e`), `TestNoNetwork` (`discovery`), all under the leak check; `TestFileCrashAndCorruption` (`server/storage`). `webhook.NewSender` cannot fail |
| L15 Shutdown with a context | `Close(ctx)` of the webhook sender and the MQTT publisher, and `Shutdown(ctx)` of the subscribers and the VTN, give up on what is queued when ctx ends, and on what is on its way, and return the context's error; a callback still running is abandoned and counted (C11 below). `Close()` of the subscribers, the VTN and the advertiser does the same after 5 seconds | `TestSendDoesNotBlockAndCloseGivesUp`, `TestCloseDoesNotSendWhatIsQueued`, `TestWebhooksThatAskToWaitDelayOnlyThemselves`, `TestSenderCloseWaitsForItsOwnWork` (`notification/webhook`), `TestPublisherWithoutBroker`, `TestPublisherCloseGivesUpAnUnacknowledgedPublish`, `TestSubscriberShutdownReturnsWhenItsContextEnds` (`notification/mqtt`), `TestCloseIsBoundedWhileNotifyBlocks` (`notification/websocket`), `TestShutdownEndsTheStoreCallsOfTheOutbox` (`server`); the tests of C11 |
| L16 Close racing a reconnect | | `TestSubscriberCloseWhileSubscribing`, `TestPublisherWithoutBroker` (`notification/mqtt`), `TestSubscriberValidatesAndCloses` (`e2e`) |

## Callback isolation (C1–C12)

What a component promises about the application's code it calls, by row of the callback-isolation matrix of otfabric/engineering (policy 1.9 and 1.10, CONC-R01 and CONC-R02), with the tests that hold it to that, or why a row does not apply. The rows extend L9 to L12 above. The application's code that a component does not wait for (the Metrics and the Logger's handler of `webhook.Sender`, `mqtt.Publisher`, the MQTT and WebSocket `Subscriber`s and `discovery.Advertiser`, the done functions of the sender, the log entries of the VTN's own goroutines and its `OnNotification`) runs on a goroutine of the component's own, one call at a time, behind a bounded queue (`internal/lane`); what a component waits for (a `Notify`, a store, the `Authorizer`, a clock, an application `http.Client`, the VTN's webhook sender and MQTT publisher, the calls of its outbox) runs on a goroutine of its own for a bounded time where the component can go on without it. The VTN answers a write without waiting for any hand-off of its notifications, which its own goroutines make, the subscribers in turn, behind bounded queues.

| Row | What | Tests, or n/a |
|---|---|---|
| C1 A callback blocks | Unrelated work goes on; what waits for the callback fails within its bound | `server`: `TestStoreWriteHoldsOnlyItsObject`, `TestWriteWaitBoundsTheWaitForAnObject`, `TestNotificationDecisionsAreBounded`, `TestNotificationReadsAreBounded`, `TestNotificationsFollowTheOrderOfWrites`, `TestSenderAnswerRunsNothingOnTheSenderGoroutine`, `TestNotificationHookDoesNotHoldUpOthers`, `TestBlockedNotificationHookHoldsNoWriteOfItsObject`, `TestBlockedMechanismHoldsNoWrite`, `TestOutboxReadThatDoesNotReturn`, `TestOutboxRecordingThatDoesNotReturn`, `TestOutboxServesTheClientsInTurn`, `TestAuthorizerBlockingHoldsItsRequest`. `notification/webhook`: `TestSenderBlockedMetricsHoldNoWorker`, `TestSenderBlockedLoggerHoldsNoWorker`, `TestSenderBlockedDoneHoldsItsShare`, `TestSenderOwnerHasItsShareOfTheWorkers`, `TestSenderOwnerShareGrowsWithTheWorkers`, `TestSenderHTTPClientThatDoesNotReturnIsAbandoned`, `TestSenderCloseAbandonsACallback`. `notification/mqtt`: `TestPublisherObserverDoesNotHoldPublishing`, `TestPublishDoesNotWaitForAnotherPublishesCallback`, `TestSubscriberReaderKeepsReadingWhileNotifyBlocks`. `notification/websocket`: `TestReaderKeepsReadingWhileNotifyBlocks`. `client`: `TestTokenRequestHoldsNoOtherCall`. `auth`: `TestJWTClockHoldsOneValidation`, `TestIssuerClockHoldsOneValidation`. `discovery`: `TestBlockedLoggerDoesNotStopAnswers`. `e2e`: `TestBlockedSenderLogHoldsNoOtherVEN`, `TestBlockedVTNLogHoldsNoOtherVENWithOutbox`, `TestBlockedPublisherMetricsHoldNoOtherVEN`, `TestWebSocketSubscriberStuckNotifyKeepsConnection`. `webhook.Handler.Notify` runs on the goroutine of its own request, which is all it holds |
| C2 A callback calls the API that called it | No deadlock; the documented result | `TestStoreThatWritesThroughTheVTN`, `TestNotificationHookCallsTheVTN` (`server`), `TestOnDroppedCallsPublish`, `TestNotifyCallsMethods` (`notification/mqtt`), `TestWebSocketSubscriberNotifyCallsMethods` (`e2e`); `Close` is C4 |
| C3 A callback calls another part of the module | No lock taken out of order: the module calls the application's code with no lock of its own held (L9) | `TestNotificationHookCallsTheVTN` (`server`: a metrics hook makes a request to the VTN, which stores and notifies over a WebSocket); `TestSenderAnswerRunsNothingOnTheSenderGoroutine` (`server`: the done function the VTN gives its sender only posts the answer to the outbox's goroutine); the `e2e` suite runs the VTN with the webhook sender, the MQTT publisher and the subscribers, under `-race` |
| C4 A callback calls `Close` | No wait for itself; `Close` completes as documented | the tests of L10, and `TestCloseAndFlushFromACall` (`internal/lane`) |
| C5 Every place is taken | New work fails within its bound, or is dropped and counted; another owner keeps its share | `server`: `TestConflictingWriteWaitsWithinItsContext`, `TestWriteWaitBoundsTheWaitForAnObject`, `TestAtMostSixteenWritesWaitForAnObject`, `TestWebhooksAreHandedOverWithTheirOwner`, `TestOutboxBoundsWhatOneClientRecords`, `TestHandOffsWaitingAreBounded` (the oldest dropped, counted and announced), `TestHandOffsWaitingAreFullInAll`, `TestBlockedMechanismHoldsNoWrite`, `TestOutboxServesTheClientsInTurn`. `notification/webhook`: `TestSenderOwnerHasItsShareOfTheWorkers`, `TestSenderOwnerShareGrowsWithTheWorkers`, `TestSenderOwnerHasItsShareOfTheQueue`, `TestSenderFullQueueMakesRoomForAnotherOwner`, `TestSenderFullQueueWithoutALargerBacklog`, `TestSenderBlockedDoneHoldsItsShare`, `TestOneHostDoesNotFillTheQueueOfAnother`. `notification/mqtt`: `TestSubscriberQueueOverflowCounted`, `TestPublisherObservationsBounded`. `notification/websocket`: `TestQueueOverflowCounted`. `client`: `TestTokenRequestHoldsNoOtherCall` (one token request at a time; no call waits for it past its own context). `discovery`: `TestBlockedLoggerDoesNotStopAnswers` (entries past 64 dropped and counted). `internal/lane`: `TestBoundAndRequiredCalls` |
| C6 Timeouts repeat | Goroutines, queues and reservations stay bounded, also across reconnects | `TestSubscriberGoroutinesBoundedAcrossReconnects` (`notification/mqtt`: six reconnects while `Notify` blocks), `TestSenderHTTPClientThatDoesNotReturnIsAbandoned` (`notification/webhook`), `TestOutboxAbandonsASlowClock`, `TestBlockedMechanismHoldsNoWrite`, `TestOutboxReadThatDoesNotReturn`, `TestOutboxRecordingThatDoesNotReturn` (`server`: a call given up on costs one goroutine; no other of its kind is made until it returns), `TestOrderAndIdle` (`internal/lane`: its goroutine ends when nothing is left); the packages with a leak check (above) end with no goroutine of theirs left. `websocket.Subscriber` has no test across reconnects of its own |
| C7 A result comes after its deadline | It is discarded and allows nothing; a change that may have happened is reported as uncertain | `TestUncertainWriteKeepsItsObjectReserved`, `TestUncertainWriteThatFails` (`server`: 504 with "the write may still take effect", counted), `TestNotificationDecisionsAreBounded`, `TestNotificationReadsAreBounded`, `TestNotificationClockIsBounded`, `TestAuthorizerLateDecision` (`server`), `TestHandlerAuthorizeFailures` (`notification/webhook`), `TestSenderHTTPClientThatDoesNotReturnIsAbandoned` (`notification/webhook`: the attempt fails), `TestCancelledRequestAndLateAnswer` (`internal/mqtt`), `TestLateAcksAreCounted` (`notification/mqtt`). A token that arrives after every caller gave up is kept for the next call (`TestTokenRequestHoldsNoOtherCall`, `client`) |
| C8 An observer blocks or fails | What was stored stays so and readable; the outcome and the order of notifications do not change | `TestNotificationsFollowTheOrderOfWrites`, `TestSenderAnswerRunsNothingOnTheSenderGoroutine`, `TestBlockedNotificationHookHoldsNoWriteOfItsObject` (`server`), `TestSenderBlockedMetricsHoldNoWorker`, `TestSenderBlockedLoggerHoldsNoWorker`, `TestSenderCloseAbandonsACallback` (`notification/webhook`), `TestPublisherObserverDoesNotHoldPublishing`, `TestPublisherBlockedLoggerDoesNotHoldPublishing`, `TestSubscriberBlockedLoggerDoesNotHoldReceiving` (`notification/mqtt`), `TestBlockedLoggerDoesNotStopAnswers` (`discovery`), the three `TestBlocked...` tests of `e2e` |
| C9 A store commits and then fails or does not answer | The uncertainty is reported; later writes of the object wait until it is settled; no late write overwrites a newer one | `TestUncertainWriteKeepsItsObjectReserved`, `TestUncertainWriteThatFails`, `TestConditionalStoreFencesUpdates` (`server`); `storagetest.Run` checks `UpdateIf` of a store that has it |
| C10 A callback panics or calls `runtime.Goexit` | No lock is left held; nothing is lost but that call | the tests of [Application code that does not return normally](#application-code-that-does-not-return-normally), and `TestSenderHTTPClientThatPanics` (`notification/webhook`), `TestSubscriberNotifyFailureKeepsConnection` (`notification/mqtt`: the connection is kept), `TestDialThatDoesNotReturnNormally`, `TestOnReceived` (`notification/websocket`), `TestTokenRequestTransportPanics` (`client`), `TestNotificationDecisionThatGoexits`, `TestDescribingAReportThatDoesNotReturnNormally`, `TestRequestNotAnswered` (`server`), `TestCallsThatDoNotReturn`, `TestGoexitLastCall` (`internal/lane`) |
| C11 Shutdown while a callback is abandoned | `Close` or `Shutdown` returns within its bound and counts what it left; only that callback's goroutine remains, and once it returns nothing of the component does | `TestSenderCloseAbandonsACallback`, `TestSenderCloseAbandonsADoneFunction`, `TestSenderCloseWaitsForItsOwnWork` (`notification/webhook`), `TestPublisherCloseAbandonsACallback`, `TestSubscriberCloseIsBoundedWhileNotifyBlocks`, `TestSubscriberShutdownReturnsWhenItsContextEnds` (`notification/mqtt`), `TestCloseIsBoundedWhileNotifyBlocks` (`notification/websocket`), `TestCloseIsBoundedWhileTheOutboxIsStuck`, `TestShutdownEndsTheStoreCallsOfTheOutbox`, `TestShutdownHandsOverWhatWaits`, `TestShutdownLetsTheOutboxTakeUpTheAnswers`, `TestShutdownDiscardsTheHandOffsWaiting`, `TestShutdownIsBoundedWhileAHandOffRuns`, `TestShutdownWhileAWebSocketEnds` (`server`), `TestBlockedLoggerDoesNotStopAnswers` (`discovery`), `TestClose` (`internal/lane`). n/a for `client.VEN` and `client.BL`, which have no `Close`: a token request that no call waits for any longer ends within 30 seconds |
| C12 No callback is configured | A request costs no more allocations than before | `TestServeHTTPAllocationBudgetUnset` (`server`: a read with nothing optional configured, at the allocations of v0.9.1). The senders, publishers and subscribers hand nothing over without a `Metrics` or a `Logger`. A write of the VTN runs its store calls on a goroutine of its own whether or not anything is configured, which no budget holds |

## Application code that does not return normally

A callback, a metrics hook, a `Notify`, a logger's handler or another part of the application that the module calls on a goroutine of its own, and that does not return normally, is logged with its stack and the module goes on (see [OBSERVABILITY.md](OBSERVABILITY.md#callbacks-that-do-not-return-normally)). There is a test per place it is called from, with `internal/guard/guardtest`: a function that ends this way and a log handler that records the entries, or ends its own calls the same way. `TestCallbacksThatDoNotReturnNormally` and the tests whose names end in `ThatDoNotReturnNormally` are those tests.

`runtime.Goexit` is not seen by `recover`, so it has tests of its own: those whose names end in `ThatGoexit` or `ThatDoNotReturn` (`server`, `auth`, `notification/...`, `internal/mqtt`) make each callback, decision point and transport call it, and check that the component goes on (a worker or a loop starts again, a slot or a lock is given back, `Close` returns) and that a decision that ended this way refused.

## Store writes

What a VTN promises about the application's `storage.Store`, by row of the callback-isolation matrix (`server/reserve_test.go`, `server/bounds_test.go`): C1, a store write that blocks holds only what it reserved: writes of other objects, of the same kind and of others, and reads are served meanwhile (`TestStoreWriteHoldsOnlyItsObject`); C2, a store that writes through the VTN while it stores is served (`TestStoreThatWritesThroughTheVTN`); C5, a write that needs a held reservation (the object, the ven of a resource, the quota of a client) waits for at most `Config.WriteWait` and within its context, and is then answered 503, while another client's create goes on (`TestConflictingWriteWaitsWithinItsContext`, `TestWriteWaitBoundsTheWaitForAnObject`); at most 16 writes wait for one object, and one more is answered 503 at once (`TestAtMostSixteenWritesWaitForAnObject`); C7 and C9, a write whose store calls have not returned within `Config.StoreTimeout` is answered 504 and counted as uncertain, keeps its object reserved until the store returns, and is notified then if the store succeeded, before the writes of the object that came after it (`TestUncertainWriteKeepsItsObjectReserved`), and not at all if it failed (`TestUncertainWriteThatFails`); on a `storage.Conditional` store an update of an object written in between is refused with 409, and after a write whose outcome the VTN did not learn the next update reads the object again (`TestConditionalStoreFencesUpdates`). `storagetest.Run` checks `UpdateIf` of a store that has it (`Conditional`). The notifications of an object are handed over in the order of its writes (`TestNotificationsFollowTheOrderOfWrites`).

## Decision points

`server/authorize_test.go` holds the `Authorizer`: `TestAuthorizerRefuseAllSweep` refuses every operation of the VTN and checks that each was asked about once, answered with a 403 Problem, and stored, verified, notified and published nothing; `TestAuthorizerSweepAllows` allows each and checks the VTN serves it as without an Authorizer; `TestAuthorizationRequest` checks what it is asked with; `TestAuthorizerRefusals` maps every sentinel to its status; `TestAuthorizerPanicAndGoexit` and `TestAuthorizerLateDecision` refuse a decision that fails or comes after `Close` or the client's departure; `TestCrossVENAccess` checks that one VEN cannot read, change or delete what another made, and is answered as if it did not exist. `TestHandlerAuthorize` and `TestHandlerAuthorizeFailures` (`notification/webhook`) do the same for the receiving side.

## What is logged

`TestHandlerLogger` (`notification/webhook`) sends `webhook.Handler` each request it refuses or fails on and checks the one entry each gets (level, message, `reason`, `status`, a `method` cut and quoted), and that no entry holds the bearer token, a wrong token that was sent, the body, the path or the query. `TestHandlerWithoutLoggerIsSilent` checks that without a `Logger` nothing reaches `slog.Default`, the standard logger or the server's `ErrorLog`, and `TestQuoted` the cut at 256 bytes on a character boundary.

## Allocation budgets

What a decoder allocates for a length a peer declares, before the peer has sent what it declared, is bounded and tested: `TestReadPacketAllocationBudget` (`internal/mqtt`) and `TestReadAllocationBudget` (`internal/ws`) declare the largest length that is taken, which costs at most that length, and lengths past it, which are refused before anything is allocated for them. `TestNotificationAllocationBudget` (`internal/wire/codecs`) bounds what decoding a notification allocates per byte of it, for the shapes that cost the most for their size; its budgets are about one and a half times what Go 1.26 and 1.27 take, the releases CI tests with. The size of a notification is bounded by its transport; see the limits in [API.md](API.md#limits). `TestServeHTTPAllocationBudgetUnset` (`server`) holds a request to a VTN with nothing optional configured to what v0.9.1 allocated (`server/budget_test.go`, per Go release), so that an unset `Authorizer`, `OnRequestDone` or `OnAuthorization` costs nothing; it is skipped under `-race` and `-short`. The three decoder tests measure with one processor and keep the smallest of several runs, so that what other goroutines allocate meanwhile is not counted.

What a peer cannot declare but can make expensive is bounded too: `TestParseBoundsNames` (`discovery`) holds what the names of one DNS packet that point back at each other cost, and `TestFoundIsBounded` what `Browse` keeps of the answers; the refusal subtests of `TestOfEventDuration` (`timeline`) hold an event that would repeat into too many rows to an error before its repetitions are laid out, under 8 MiB.

## Waiting in tests

A test waits for what it needs to have happened: a channel, a metrics callback, an entry in a log, the packets a fake network has sent, with an upper bound in case it never happens. Where the waiting is on timers, the test runs in a bubble of `testing/synctest`, as `TestRateLimiter` does. A sleep remains only where a test shows that nothing more happens.

## Fuzz regressions

`make fuzz` runs every target that `go test -list '^Fuzz'` finds in a package (15 at the time of writing): a new target needs no change to the Makefile. A failing input is written to `testdata/fuzz/<target>/` of the package. Commit it with the fix: `go test` replays it from then on. The seeds
`transcript-*` of `FuzzCodec` are the recorded bodies
(`scripts/transcripts-fuzz-seeds.py`).

## When CI runs

| Event | Workflow | What runs |
|---|---|---|
| Pull request | `pr.yml` | `docs.yml` (docsync, otfabric-policy) always; `ci.yml`, `interop.yml` unless every changed file is documentation; then `OT Fabric Required Checks` |
| Push to a branch | none | nothing; dispatch `ci.yml`, `interop.yml` to test a branch without a pull request |
| Push to `main` | `docs.yml` | the light checks; the merged commit was tested as the pull request's merge commit |
| Schedule | `interop.yml`, `nightly.yml` | the scheduled runs, on `main` |
| Release | `release.yml` | the release workflow tests the release commit again |

Documentation means an added or modified `*.md` file outside `.github/`, `testdata/` and `vendor/`, other than `AGENTS.md` and `CLAUDE.md`. A deleted or renamed document, or any other file, runs everything. `OT Fabric Required Checks` fails unless every job that applies succeeded; its summary lists them.
