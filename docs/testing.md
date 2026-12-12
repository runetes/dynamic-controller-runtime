# Test coverage of runtime controller changes

The library's promise is that controllers and their watches are created,
changed and deleted while the manager runs, and that every informer they need
runs exactly as long as something uses it. This page maps that promise, broken
into checkable items, to the tests that assert it. A test is listed only when
its body asserts the item; a row with a gap names the iteration of issue #18
that closes it:

- **L9b** functional envtest suite against a running manager;
- **L9c** informer assertions through the cache's informer registry;
- **L9d** concurrency suite under `-race`.

A row is done when its gap column is empty.

## Controllers on a running manager

The functional suite of `pkg/builder/runtime_envtest_test.go` runs two
controllers on one running manager, each kind (ConfigMap, Secret,
ServiceAccount) reconciled under names no other step uses. A check that a
reconciler did not receive an event is ordered, never left to a bare sleep:
while the reconciler still holds the watch, by a sentinel created later through
that same watch and reconciled by it (one listener delivers in order; one
worker on a FIFO queue reconciles in order); once it gave the watch up
(`Unwatch`, `StopController`, `RemoveController`), by its cache registration
being gone as soon as the call returns (the test counts the cache's live
watches; a failed `Release` still counts) and, for an informer nobody else
uses, by `ActiveInformers()` no longer listing it. Its reconciler's call count
then stays flat while other controllers reconcile the objects created
afterwards, the positive control; for the ServiceAccounts only the stopped
controller watched, a short-lived `sa-witness` controller is that control.
Each test ends with a call-count check on the reconciler that must have
stayed silent, so a stray delivery that came after the ordered checks still
fails it.

| Item | Covered by | Gap |
| --- | --- | --- |
| Create: a controller added to a running manager starts and reconciles | `pkg/builder:TestControllersBuiltOnARunningManagerReconcileObjectsCreatedAfterwards` (`For`/`Owns`/`Watches` built on a running manager, objects created afterwards); `pkg/manager:TestAControllerIsStartedStoppedAndRestartedUnderTheSameName` (the replacement created after `RemoveController` reconciles an existing ConfigMap); `pkg/manager:TestARunnableAddedToARunningManagerStarts` (fake runnable, starts only) | |
| Update: a `Watch` added to a live controller delivers | `pkg/builder:TestALiveControllerGainsAndLosesAWatchesAndAnOwnsWatch` (controller run by a manager, `Watch` on the controller `Build` returned); `pkg/controller:TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking` (envtest, controller run alone); `pkg/controller:TestAWatchAddedToARunningControllerStartsAndReconciles` (fake source) | |
| Update: a `Watch` removed from a live controller stops delivering | `pkg/builder:TestALiveControllerGainsAndLosesAWatchesAndAnOwnsWatch` (in a manager: the watch's cache registration is gone once `Unwatch` returns, while the other controller keeps the shared Secret informer delivering); `pkg/controller:TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking` (envtest, outside a manager); `pkg/controller:TestUnwatchEndsTheContextOfThatSourceOnly`, `pkg/controller:TestUnwatchStopsAStoppableSource` (fake sources) | |
| Update: an `Owns` watch (`source.Kind` + `handler.EnqueueRequestForOwner`) added to a live controller enqueues the owner | `pkg/builder:TestALiveControllerGainsAndLosesAWatchesAndAnOwnsWatch` (a ServiceAccount controlled by a ConfigMap enqueues the ConfigMap's name, not its own, ordered by a later ServiceAccount through the same watch) | |
| Update: an `Owns` watch removed from a live controller stops enqueueing the owner | `pkg/builder:TestALiveControllerGainsAndLosesAWatchesAndAnOwnsWatch` (the watch's cache registration is gone once `Unwatch` returns, so a ServiceAccount created afterwards never reaches it) | |
| Delete by `StopController`: the controller stops, receives no event, restarts by name | `pkg/builder:TestStoppedAndRemovedControllersReceiveNoEventWhileTheOtherKeepsReconciling` (once `StopController` returns, its ConfigMap and Secret watches are gone from the informers two other controllers keep, its own ServiceAccount informer is stopped, and its reconciler gets no call while the others reconcile new objects; it re-lists after `StartController`); `pkg/manager:TestAControllerIsStartedStoppedAndRestartedUnderTheSameName`, `pkg/builder:TestForAndOwnsReconcileTheOwnerOfAChangedObjectAndRestartByName` (envtest); `pkg/manager:TestStopControllerStopsItAndStartControllerStartsItAgainUnderTheSameName` (fake runnable) | |
| Delete by `RemoveController`: the controller stops and its name is free | `pkg/builder:TestStoppedAndRemovedControllersReceiveNoEventWhileTheOtherKeepsReconciling` (the same watch and informer checks once `RemoveController` returns; a new controller built under the freed name reconciles); `pkg/manager:TestNamesAreUniquePerManagerUntilRemoved` (fake runnable); `pkg/manager:TestAControllerIsStartedStoppedAndRestartedUnderTheSameName` (envtest, name reused) | |
| A removed controller receives no event | `pkg/builder:TestStoppedAndRemovedControllersReceiveNoEventWhileTheOtherKeepsReconciling` (no watch left in the cache and no reconciler call while the other controllers reconcile new Secrets and ConfigMaps, before and after a new controller takes its name) | |
| Events reach the right reconciler after each change | `pkg/builder:TestControllersBuiltOnARunningManagerReconcileObjectsCreatedAfterwards`, `pkg/builder:TestALiveControllerGainsAndLosesAWatchesAndAnOwnsWatch`, `pkg/builder:TestStoppedAndRemovedControllersReceiveNoEventWhileTheOtherKeepsReconciling` (two controllers on one manager, each change followed by events checked against both reconcilers); `pkg/controller:TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking` (two watches of one controller, tagged); `pkg/builder:TestForAndOwnsReconcileTheOwnerOfAChangedObjectAndRestartByName` (static watch sets, across stop and restart) | |

## Informers per GVK

`pkg/builder/informers_envtest_test.go` reads the manager's cache through
`Cache.Informers()`: each check asserts the exact set of running informers,
each one synced and held by the expected number of watches, and that
`ActiveInformers()` agrees. Kinds are distinct (ConfigMap, Secret,
ServiceAccount, Service), so a count names the watch it comes from. A
controller starts asynchronously, so its informers are awaited; `Watch` on a
running controller returns once synced, and `Unwatch`, `StopController` and
`RemoveController` return once their watches are released and an informer
left without one has stopped, so those are checked as soon as the call
returns.

| Item | Covered by | Gap |
| --- | --- | --- |
| The `For` GVK has a running informer once the controller started | `pkg/builder:TestEachForOwnsAndWatchesKindHasASyncedInformerOnceTheControllerStarted` (`builder.For`, one watch, synced); `pkg/manager:TestAControllerIsStartedStoppedAndRestartedUnderTheSameName` (`ActiveInformers` after `StartController`, `source.KindGVK`) | |
| Each `Owns` GVK has a running informer once started | `pkg/builder:TestEachForOwnsAndWatchesKindHasASyncedInformerOnceTheControllerStarted` (an `Owns` Secret next to a `For` ConfigMap) | |
| Each `Watches` GVK has a running informer once started | `pkg/builder:TestEachForOwnsAndWatchesKindHasASyncedInformerOnceTheControllerStarted` (two `Watches`, ServiceAccount and Service, one informer and one watch each) | |
| An `Owns` or `Watches` added to a live controller on a GVK nobody watches yet starts that GVK's informer | `pkg/builder:TestWatchesAddedToALiveControllerStartTheirInformersAndRemovingOneStopsOnlyItsOwn` (an `Owns`-style ServiceAccount watch, then Secret and Service watches, each informer listed and synced once `Watch` returns) | |
| Removing the last runtime-added watch of a GVK stops its informer while the controller keeps running | `pkg/builder:TestWatchesAddedToALiveControllerStartTheirInformersAndRemovingOneStopsOnlyItsOwn` (each `Unwatch` drops its informer at once; the controller then reconciles new ConfigMaps and owned ServiceAccounts) | |
| Each of those informers is synced once its watch started | the three `pkg/builder` tests above (`InformerInfo.Synced`); `pkg/cache:TestInformersReportEachRunningInformersWatchCountAndSyncState`, `pkg/cache:TestInformersReportAnInformerThatHasNotListedYetAsNotSynced` (fake client: synced after `Acquire`, not synced while the list blocks) | |
| An informer stops when its last user goes | `pkg/builder:TestWatchesAddedToALiveControllerStartTheirInformersAndRemovingOneStopsOnlyItsOwn` (with four GVKs, removing the Secret watch stops the Secret informer only, then the others one by one); `pkg/builder:TestEachForOwnsAndWatchesKindHasASyncedInformerOnceTheControllerStarted` (`StopController` stops all four); `pkg/cache:TestReleasingTheLastWatchStopsAndRemovesTheInformer` (informer `IsStopped`, registry empty); `pkg/manager:TestAControllerIsStartedStoppedAndRestartedUnderTheSameName` (`StopController`, `RemoveController`); `pkg/manager:TestGracefulShutdownLetsTheInFlightReconcileFinishWithinTheTimeout` (manager stop) | |
| A GVK shared by two users keeps its informer until both are gone | `pkg/builder:TestAKindSharedByTwoControllersKeepsItsInformerUntilBothAreGone` (two controllers on Secrets: after `StopController` and after `RemoveController` of one, the informer stays with one watch and delivers to the other; removing the second stops it); `pkg/cache:TestReleasingOneWatchKeepsTheSharedInformerDeliveringToTheOther` (two registrations); `pkg/controller:TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking` (two watches of one controller) | |

A watch can carry a label selector (`cache.WithLabelSelector`,
`source.WithLabelSelector`, `builder.WithLabelSelector`); informers are keyed by
resource and selector:

| Item | Covered by | Gap |
| --- | --- | --- |
| Two selectors on one resource run two informers; equal selectors share one; no selector is an informer of its own; each stops with its last watch; `Informers()` reports the selector | `pkg/cache:TestTwoSelectorsOnOneResourceRunTwoInformersEachStoppedWithItsLastWatch`, `pkg/cache:TestAnEmptyOrNilSelectorIsNoSelector` (fake client) | |
| The API server applies the selector: an object outside it produces no event, and each informer stops with its last watch (`ActiveInformers` empty after) | `pkg/cache:TestTheSelectorIsAppliedByTheAPIServerAndEachInformerStopsWithItsLastWatch` (envtest) | |
| A Kind source passes its selector to `Acquire`; only Kind sources take one | `pkg/source:TestAKindWithALabelSelectorPassesItToTheCacheAndOneWithoutDoesNot`, `pkg/source:TestAKindSourceNamesItsLabelSelector`, `pkg/source:TestOnlyAKindSourceTakesALabelSelector` (the options are opaque to the fake cache: the cache tests check what they do) | |
| `For` and `Watches` options end up as one informer per selector on a running manager, each controller reconciling only its objects | `pkg/builder:TestControllersWatchingOneKindUnderDifferentLabelSelectorsRunOneInformerEachAndSeeOnlyTheirObjects` (envtest; `Owns` shares the option type and `blder.kind` path) | `Owns` has no test of its own |

A handler that replaces another on a running informer can skip the initial
list of what the previous one already received (`cache.SkipDeliveredTo`):

| Item | Covered by | Gap |
| --- | --- | --- |
| With the option: no add for existing objects, one add for an object created after | `pkg/cache:TestAHandlerSkippingWhatAPreviousOneReceivedGetsNoAddForExistingObjectsButOneForNewOnes` (envtest) | |
| Without the option: the full list | `pkg/cache:TestAHandlerWithoutTheSkipOptionGetsTheFullListOfARunningInformer` (envtest) | |
| A previous handler of an informer that restarted skips nothing | `pkg/cache:TestSkippingAPreviousHandlerOfAnInformerThatRestartedGetsTheFullList` (envtest) | |
| An object changed since the previous handler got it, or deleted and recreated, is delivered | `pkg/cache:TestAReplayedObjectChangedSinceThePreviousHandlerReceivedItIsDelivered`, `pkg/cache:TestASkippedKeyIsSpentByItsFirstEventSoARecreatedObjectIsDelivered`, `pkg/cache:TestTheTrackerRecordsWhatItsHandlerReceivedForAReplacement` (no cluster) | |
| An object the previous handler is still handling when the replacement registers is skipped, not delivered twice | `pkg/cache:TestASnapshotTakenWhileTheHandlerStillRunsHoldsTheObjectItIsHandling` (the tracker records before it calls the handler; no cluster) | |

## Replacing a controller

`Manager.ReplaceController` (`pkg/manager/replace_envtest_test.go`, envtest on a
running manager) swaps a running controller for a new one of the same name. The
old and new controllers tag what they reconcile, so each item below reads off
which of them handled which object. The ConfigMaps the cluster ships
(`kube-root-ca.crt`) are reconciled too, so the tests let the old controller
settle first and assert only on their own objects.

| Item | Covered by | Gap |
| --- | --- | --- |
| Changed parameters (the reconciler's tag) are observed, and the old controller reconciles nothing afterwards | `pkg/manager:TestAReplacementWithChangedParametersReconcilesEveryExistingObjectOnceByDefault` | |
| `WithReconcileAll(true)` (the default) reconciles every existing object once | `pkg/manager:TestAReplacementWithChangedParametersReconcilesEveryExistingObjectOnceByDefault` | |
| `WithReconcileAll(false)` reconciles no existing object until it changes | `pkg/manager:TestReplacingWithoutReconcileAllReconcilesNoExistingObjectUntilItChanges` (an object created afterwards is reconciled) | |
| No event is lost by the swap. The guarantee is eventual consistency: an event of the overlap window may be reconciled by the old controller with the old parameters, so tests assert "old or new at least once, and the new one after the swap settles", never "exactly once by the new one" | the rows below | |
| An object created between `Prepare` and the old controller's stop is reconciled by old and/or new, and by the new one once settled, with and without reconcile-all | `pkg/manager:TestAnObjectCreatedBetweenPrepareAndTheStopOfTheOldControllerIsNeverLost` (created in `OnReplacePrepared`, after the replacement's own watch queued it) | |
| An object created once the old controller is told to stop is reconciled by the new controller | `pkg/manager:TestAnObjectCreatedWhileTheOldControllerStopsIsReconciledByTheReplacement` (`OnStopControllerWaits`) | |
| Requests the old queue held but never processed are carried over, the one in flight is not reconciled again | `pkg/manager:TestRequestsTheOldControllerQueuedButDidNotReconcileAreCarriedToTheReplacement` | |
| Requests in retry backoff (error), waiting for `RequeueAfter` or `Requeue` are carried over, with and without reconcile-all (the old controller's backoff is an hour, so only the carry-over can reconcile them) | `pkg/manager:TestRequestsInBackoffOrWaitingForARequeueAreCarriedToTheReplacement` | |
| A reconcile in flight when the swap starts finishes in the old controller, and its error, `RequeueAfter` or `Requeue` is carried to the new one | `pkg/manager:TestAReconcileInFlightWhenTheSwapStartsAndThatRetriesIsCarriedToTheReplacement` | |
| Objects created, updated and deleted at a steady pace while the controller is replaced twice are seen in their final state, with and without reconcile-all: every survivor's last `resourceVersion` and every deletion was reconciled by some controller (old or new), and a fresh update of each survivor then reaches the last controller | `pkg/manager:TestEveryObjectCreatedUpdatedAndDeletedWhileControllersAreReplacedIsSeenInItsFinalState` (`replace_stream_envtest_test.go`; the reconciler reads the object from the API server and records the last version it saw; it is slow, so the old queue holds a backlog, and each swap is preceded by a deletion left queued: without the carry-over of the old queue's requests the test fails with and without reconcile-all) | |
| A replace that fails to build leaves the old controller running and the name taken | `pkg/manager:TestAReplacementThatFailsToBuildLeavesTheOldControllerRunning` (a watch that cannot sync), `pkg/manager:TestReplaceControllerRefusesAReplacementThatIsNotTheNamedController` (wrong name, unknown name, not a `NamedRunnable`) | |
| A GVK shared by old and new never drops to zero watches | `pkg/manager:TestAReplacementKeepsSharedInformersRunningAndStopsAndStartsTheOthers` (`Cache.Informers()` between preparing the replacement and stopping the old one: two watches) | |
| A GVK only the old controller watched is stopped, one only the new one watches is started and delivered in full | same test (Secret informer gone, Namespace informer running, `default` reconciled with reconcile-all off) | |
| `Builder.Replace` builds like `Build`, fails without a controller of that name, and a failed one leaves the old controller registered | `pkg/builder:TestReplaceFailsWithoutAControllerOfThatNameAndAddsNone`, `TestAReplaceThatFailsToBuildLeavesTheOldControllerRegistered`, `TestReplaceTakesTheNameOfNamedAndTheValidationOfBuild` (no cluster) | |
| Swaps interleaved with `StopController`, `StartController`, `RemoveController` and `Add` of the same and of other names: 150 back-to-back swaps with fake runnables, one runnable of the name runs at a time, a stopped one stays stopped through a swap, a removed name is free, other names are not restarted | `pkg/manager:TestBackToBackSwapsInterleavedWithStopStartRemoveAndAddKeepOneRunnablePerName` (`replace_battle_test.go`, no cluster) | |
| The manager shuts down mid-swap (after `Prepare`, or once the old runnable is told to stop): the replacement never runs, `Abort` is called once per `Prepare`, `Start` returns no error, no goroutine is left | `pkg/manager:TestAShutdownInTheMiddleOfASwapDiscardsTheReplacement` (no cluster) | |
| A manager that needs leader election and is not elected (before or after `Start`): 100+ swaps return nil and start and prepare nothing | `pkg/manager:TestSwapsOfARunnableOfAManagerThatIsNotElectedStartAndPrepareNothing` (no cluster, a lease that never answers) | |
| A replacement whose `Prepare` fails leaves the old runnable running and the name taken, 100 times, and the runnable is not left marked as swapping (it can still be stopped, started and replaced) | `pkg/manager:TestAReplacementThatFailsToPrepareLeavesTheOldRunnableRunningAndTheNameTaken` (no cluster) | |
| 120 back-to-back swaps of one name, alternating reconcile-all and the kinds watched (each pair shares one kind): after each swap `Cache.Informers()` lists exactly the new controller's kinds, one watch each; a kind shared by old and new never drops below one synced watch (polled all along); every object created was reconciled by some controller, the last one reconciles a later object and no earlier one does; `RemoveController` returns the informers to the baseline and `NoLeak` passes | `pkg/manager:TestHundredsOfBackToBackSwapsKeepTheSharedInformerRunningAndEndOnTheLastController` (`replace_battle_envtest_test.go`) | |
| Swaps interleaved with `StopController`, `StartController`, stop then start, `RemoveController`, `Add` of the same name and `Add` of another name, in both windows (replacement prepared, old controller told to stop): a stop leaves the replacement installed and stopped (started by `StartController`), a start leaves it running once, a remove fails the swap and frees the name, an `Add` of the same name is refused, one of another name is unaffected; the informers are those of the controllers left, none after removal | `pkg/manager:TestEveryCallInterleavedWithASwapLeavesOneControllerPerNameAndNoInformerBehind` (envtest) | |
| The manager shuts down mid-swap of real controllers: the replacement never runs, what it prepared and what the old controller held are released (`Cache.Informers()` empty), `Start` returns no error, no goroutine is left | `pkg/manager:TestAShutdownInTheMiddleOfASwapOfRealControllersReleasesEveryInformer` (envtest, both windows) | |
| Not elected yet, with a real lease held by another manager: 100+ swaps, a stop, a start and one more swap start no informer and reconcile nothing; once elected only the last replacement runs | `pkg/manager:TestSwapsOfAControllerOfAManagerThatIsNotElectedYetStartNothingUntilItIs` (envtest) | |
| Replacements that fail (two half-built ones whose shared informer is acquired then released, 100 refused ones) leave the old controller reconciling, the informer count unchanged and the name taken; a later swap works | `pkg/manager:TestReplacementsThatFailLeaveTheOldControllerReconcilingAndTheNameTaken` (envtest) | |
| Replacing controllers while events flow and other goroutines start, stop and remove others, with no leaked goroutine or informer | `pkg/builder:TestControllersReplacedConcurrentlyWhileEventsFlowAndOthersChurnLeaveNoInformerNorGoroutine` (envtest: `Replace` on a steady name and on three churned names, with and without reconcile-all, while others build, stop, start, remove and watch and writers change objects; `Join`, `NoLeak`, no informer left, last replacement still reconciles, removed controllers silent) | |
| `Manager.AddOrReplace` of a free name behaves as `Add` (started, name taken, nothing prepared), of an existing name as `ReplaceController` (prepared against the old runnable, old one stopped before the new one runs, name never free), before `Start` too; a failed `Prepare` leaves the old one running | `pkg/manager:TestAddOrReplaceOfAFreeNameAddsAndStartsTheRunnable`, `TestAddOrReplaceOfAnExistingNameReplacesTheRunnableAsReplaceControllerDoes`, `TestAddOrReplaceBeforeStartAddsThenReplacesInPlace`, `TestAddOrReplaceWhosePrepareFailsLeavesTheOldRunnableRunning` (no cluster) | |
| `AddOrReplace` refuses what is not a named runnable, an empty name, a stopping manager, and `WithReconcileAll(false)` on a runnable that is not a `Successor` (whether the name exists or not), and registers nothing | `pkg/manager:TestAddOrReplaceRefusesARunnableThatIsNotNamedAndAddsNothing`, `TestAddOrReplaceWithReconcileAllFalseRefusesARunnableThatIsNotASuccessor`, `TestAddOrReplaceOnAStoppingManagerFails` (no cluster) | |
| `AddOrReplace` on a live manager with real controllers: a free name starts and reconciles the existing objects, the same name swaps (the old controller reconciles nothing afterwards, informers are the new controller's), reconcile-all off skips what the old one received, `RemoveController` returns `Cache.Informers()` to the baseline | `pkg/manager:TestAddOrReplaceStartsAControllerOfAFreeNameThenSwapsItForAnotherOfTheSameName` (envtest) | |
| `Builder.AddOrReplace` builds like `Build`, adds a free name, replaces an existing one, and a failed one changes nothing | `pkg/builder:TestAddOrReplaceAddsWhenNoControllerHasTheNameAndReplacesWhenOneDoes`, `TestAddOrReplaceTakesTheValidationOfBuildAndAFailedOneChangesNothing` (no cluster) | |
| An `AddOrReplace` (or `Add`) of a name `RemoveController` just freed waits for the removed run to return before it starts its runnable: two runnables of a name never overlap | `pkg/manager:TestAddOrReplaceDuringARemoveStartsItsRunnableOnlyOnceTheRemovedOneReturned` (a runnable slow to stop, no cluster) | |

## Concurrency

`pkg/builder/concurrency_envtest_test.go` churns one running manager for
three seconds: twelve goroutines build controllers under five shared names
(`For` one of ConfigMap, Secret, ServiceAccount, with or without an `Owns` and
a `Watches`), add and remove `source.Kind` watches on the controllers built so
far, and `StopController`, `StartController` and `RemoveController` those
names, while four goroutines create, patch and delete objects of the three
kinds. The only errors accepted are the ones the collisions cause: a name
already taken or not held, an object already there or gone. The test logs how
many calls of each kind succeeded and fails if one kind never did, or if one of
the three kinds never had an informer during the churn. The unit tests of
`pkg/controller` and `pkg/manager` run the same calls on fake sources and
runnables in about a second, and fail if a kind of call (creating or adding,
and each by-name call) never succeeded.

`internal/concurrencytest` holds what they share: `Join` waits for the
goroutines at most a deadline far below `-timeout` (60 seconds) and fails with
every goroutine's stack, so a deadlock reports where it is stuck and
`t.Cleanup` still stops the API server; `NoLeak` checks with `goleak`, for up
to ten seconds, that every goroutine started since a baseline has returned.
The envtest test takes its baseline after a warm-up controller opened the
HTTP/2 connections to the API server, which the transport pools across tests;
it ignores nothing else.

The stress run is
`go test -race -count=5 -cpu 1,2,4 -shuffle=on -timeout 5m -run 'Concurrent|Churned|Replaced' ./pkg/builder/ ./pkg/controller/ ./pkg/manager/ ./pkg/cache/`
(about 100 seconds); CI runs each test once in `make test`.

The replace tests (`pkg/manager` `replace_*`, `pkg/controller`, `pkg/cache`)
last about 55 minutes under `-count=5 -cpu 1,2,4`, since `-timeout` covers every
repetition: run them with `-timeout 100m` or one test at a time. On 2026-12-06
this run was clean, with no flake and no race.

| Item | Covered by | Gap |
| --- | --- | --- |
| Eight goroutines replace one name six times each while objects are created: no replacement fails, the name is never free (`Add` of it is always refused), the ConfigMap informer always has one or two synced watches, one watch is left, every object is reconciled by some controller, and objects created once the swaps settled reach exactly one controller, the same for all, one of the replacements; with and without reconcile-all, `Join` and `NoLeak` | `pkg/manager:TestControllersReplacedConcurrentlyUnderTheSameNameSerialiseAndLeaveOneWinner` (`replace_concurrent_envtest_test.go`) | |
| Twelve goroutines call `AddOrReplace` on one hot name and on three others (25 calls each) while three others `RemoveController` them: with no remover no call fails (never "already exists" nor "no controller named"), with removers a call only fails with "was removed or the manager stopped while it was replaced"; afterwards one more call per name leaves exactly one runnable running and the name taken, `RemoveController` stops it and frees the name; `Join`, `NoLeak` (the mutations that drop either retry of `AddOrReplace`, or Add's wait for a removed run, fail it) | `pkg/manager:TestAddOrReplaceCalledConcurrentlyOnTheSameAndOnDifferentNamesNeverFailsOnTheRace` (no cluster) | |
| `Builder.AddOrReplace` on four shared names by eight goroutines (half on one name, random kinds, reconcile-all on and off) while two remove them and three write the watched objects: only a lost race with a remove fails, every name then takes a last call whose controller reconciles an object created now, `RemoveController` of every name returns `Cache.Informers()` to the baseline, `Join`, `NoLeak` | `pkg/builder:TestControllersAddedOrReplacedConcurrentlyWhileEventsFlowAndOthersRemoveThemLeaveNoInformerNorGoroutine` (envtest) | |
| Concurrent create/update/delete of controllers and watches under `-race` while objects churn | `pkg/builder:TestControllersAndWatchesChurnedConcurrentlyWhileObjectsChangeLeaveNoInformerNorGoroutine` (envtest, above); `pkg/controller:TestConcurrentWatchUnwatchStopStartAndRemoveOfControllersLeaveNoSourceRunning` (controllers on a manager, fake sources: no source runs once its `Unwatch` returned or starts again afterwards, none starts twice at once); `pkg/controller:TestConcurrentWatchAndUnwatchOnAControllerRestartedMeanwhileLeaveNoSourceRunning` (one controller restarted by two racing `Start` loops); `pkg/manager:TestConcurrentAddStopStartAndRemoveByNameNeverOverlapARunnableAndLeaveNoneRunning` (no runnable's `Start` overlaps its previous one); `pkg/cache:TestConcurrentAcquireAndReleaseLeaveNoInformer` (cache alone) | |
| No leaked informer afterwards | the envtest test (`Cache.Informers()` empty once every name is removed); the `pkg/controller` tests (no source still running); `pkg/cache:TestConcurrentAcquireAndReleaseLeaveNoInformer` (registry empty) | |
| No leaked goroutine afterwards | the envtest, `pkg/controller` and `pkg/manager` tests above (`concurrencytest.NoLeak`) | |
| No deadlock within `-timeout` | the same tests (`concurrencytest.Join`, 60 seconds); the stress run above | |
| The manager still works after the churn | the envtest test: a controller built afterwards reconciles a new ConfigMap, and no removed controller's reconciler is called again | |

## Informer inspection API

`cache.Cache.ActiveInformers()` lists, sorted, the GroupVersionResources whose
informer runs, and `cache.Cache.Informers()` describes each of them as an
`InformerInfo`: its `GVR`, the number of `Watches` holding it (counting an
`Acquire` still waiting for the initial list) and whether it has `Synced`.
Both read one consistent snapshot under the cache's lock, are safe for
concurrent use, and `manager.GetCache()` reaches them. `docs/migration.md`
lists both as additions controller-runtime does not have.
