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

| Item | Covered by | Gap |
| --- | --- | --- |
| Create: a controller added to a running manager starts and reconciles | `pkg/manager:TestAControllerIsStartedStoppedAndRestartedUnderTheSameName` (the replacement created after `RemoveController` reconciles an existing ConfigMap); `pkg/manager:TestARunnableAddedToARunningManagerStarts` (fake runnable, starts only) | L9b: a controller built with `builder` (`For`/`Owns`/`Watches`) on a running manager, reconciling objects created after it |
| Update: a `Watch` added to a live controller delivers | `pkg/controller:TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking` (envtest, controller run alone, not in a manager); `pkg/controller:TestAWatchAddedToARunningControllerStartsAndReconciles` (fake source) | L9b: the same on a controller run by a manager |
| Update: a `Watch` removed from a live controller stops delivering | `pkg/controller:TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking` (envtest, outside a manager); `pkg/controller:TestUnwatchEndsTheContextOfThatSourceOnly`, `pkg/controller:TestUnwatchStopsAStoppableSource` (fake sources) | L9b: the same on a controller run by a manager |
| Update: an `Owns` watch (`source.Kind` + `handler.EnqueueRequestForOwner`) added to a live controller enqueues the owner | none (`pkg/builder:TestForAndOwnsReconcileTheOwnerOfAChangedObjectAndRestartByName` covers `Owns` set at build time only; `pkg/handler` tests cover the owner mapping without a controller) | L9b |
| Update: an `Owns` watch removed from a live controller stops enqueueing the owner | none | L9b |
| Delete by `StopController`: the controller stops, receives no event, restarts by name | `pkg/manager:TestAControllerIsStartedStoppedAndRestartedUnderTheSameName`, `pkg/builder:TestForAndOwnsReconcileTheOwnerOfAChangedObjectAndRestartByName` (envtest); `pkg/manager:TestStopControllerStopsItAndStartControllerStartsItAgainUnderTheSameName` (fake runnable) | |
| Delete by `RemoveController`: the controller stops and its name is free | `pkg/manager:TestNamesAreUniquePerManagerUntilRemoved` (fake runnable); `pkg/manager:TestAControllerIsStartedStoppedAndRestartedUnderTheSameName` (envtest, name reused) | |
| A removed controller receives no event | none: no test watches the removed reconciler after `RemoveController` | L9b |
| Events reach the right reconciler after each change | `pkg/controller:TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking` (two watches of one controller, tagged); `pkg/builder:TestForAndOwnsReconcileTheOwnerOfAChangedObjectAndRestartByName` (two controllers, static watch sets, across stop and restart) | L9b: two controllers on one manager, one of them gaining and losing `Watches`/`Owns`, each change followed by an event checked against both reconcilers |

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
