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
afterwards, the positive control.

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

| Item | Covered by | Gap |
| --- | --- | --- |
| The `For` GVK has a running informer once the controller started | `pkg/manager:TestAControllerIsStartedStoppedAndRestartedUnderTheSameName` (`ActiveInformers` after `StartController`, watch made with `source.KindGVK`, not `builder.For`) | L9c: through `builder.For` |
| Each `Owns` GVK has a running informer once started | none (the builder test owns the `For` kind and never reads the registry) | L9c, with an `Owns` GVK distinct from `For` |
| Each `Watches` GVK has a running informer once started | none at builder level | L9c |
| An `Owns` or `Watches` added to a live controller on a GVK nobody watches yet starts that GVK's informer | none: the only runtime-added watch (`pkg/controller:TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking`) reuses the ConfigMap GVR another watch already holds | L9c |
| Removing the last runtime-added watch of a GVK stops its informer while the controller keeps running | none: the tests that empty the registry stop the whole controller or manager | L9c |
| Each of those informers is synced once its watch started | `pkg/cache:TestAcquireSharesOneInformerPerGVR` (`Registration.HasSynced`, fake client); the registry exposes no sync state | L9c, through the inspection API below |
| An informer stops when its last user goes | `pkg/cache:TestReleasingTheLastWatchStopsAndRemovesTheInformer` (informer `IsStopped`, registry empty); `pkg/controller:TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking` (controller stop empties the registry); `pkg/manager:TestAControllerIsStartedStoppedAndRestartedUnderTheSameName` (`StopController`, `RemoveController`); `pkg/manager:TestGracefulShutdownLetsTheInFlightReconcileFinishWithinTheTimeout` (manager stop) | L9c: with several GVKs, removing one `Owns`/`Watches` stops that GVK's informer only |
| A GVK shared by two users keeps its informer until both are gone | `pkg/cache:TestReleasingOneWatchKeepsTheSharedInformerDeliveringToTheOther` (two registrations); `pkg/controller:TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking` (two watches of one controller) | L9c: two controllers sharing a GVK, one stopped or removed, with the watch count checked |

## Concurrency

| Item | Covered by | Gap |
| --- | --- | --- |
| Concurrent create/update/delete of controllers and watches under `-race` while objects churn | `pkg/cache:TestConcurrentAcquireAndReleaseLeaveNoInformer` (8 goroutines acquiring and releasing two GVRs on a fake client, no controllers, no object churn) | L9d |
| No leaked informer afterwards | the same test (registry empty) | L9d: after the controller-level run |
| No leaked goroutine afterwards | none: no goleak and no goroutine count anywhere | L9d |
| No deadlock within `-timeout` | none beyond `go test`'s default timeout | L9d: an explicit `-timeout` run, `go test -race -count=5 -cpu 1,2,4 -shuffle=on -timeout 5m` |

## Informer inspection API

`cache.Cache.ActiveInformers()` lists, sorted, the GroupVersionResources whose
informer runs, and `manager.GetCache()` reaches it. It carries neither the
number of watches holding each informer nor whether the informer has synced:
`Registration.HasSynced` is per watch and the `pkg/cache` tests read the
informer through unexported fields. L9c adds a test-visible inspection that
returns, per active GVR, its watch count and its sync state, and lists it in
`docs/migration.md` as an addition controller-runtime does not have.
