# Migrating from controller-runtime

Reference: `sigs.k8s.io/controller-runtime` v0.25.3. Migrating is mostly an
import-path change, from `sigs.k8s.io/controller-runtime/pkg/<name>` to
`github.com/runetes/dynamic-controller-runtime/pkg/<name>`. This page lists every
other difference and why. A later iteration adds the ported example that keeps
this page honest.

## builder

- `ControllerManagedBy`, `TypedControllerManagedBy`, `For`, `Owns`, `Watches`,
  `WatchesMetadata`, `WatchesRawSource`, `WithEventFilter`, `WithOptions`,
  `WithLogConstructor`, `Named`, `Complete` and `Build` keep upstream's names, and
  `WithPredicates`, `OnlyMetadata` and `MatchEveryOwner` its options. `For` adds no
  predicate, as upstream.
- `For`, `Owns`, `Watches` and `WatchesMetadata` take `any`: a `client.Object`, whose
  kind is read from its `TypeMeta` when set and otherwise looked up in the manager's
  scheme, or a `schema.GroupVersionKind` for a kind with no Go type
  (`For(gvk)`). Anything else fails `Build`. Upstream takes a `client.Object` and
  always asks the scheme. A `*metav1.PartialObjectMetadata` or unstructured object
  must set its kind.
- Every watch is metadata-only, so `OnlyMetadata` changes nothing and
  `WatchesMetadata` is `Watches`. Handlers and predicates see
  `*metav1.PartialObjectMetadata`.
- `Owns` enqueues the `For` object's owner through
  `handler.EnqueueRequestForOwnerGVK` (`OnlyControllerOwner` unless
  `MatchEveryOwner`), so it needs no Go type for either kind.
- `Build` creates the controller, adds every watch, then adds it to the manager;
  upstream adds it to the manager first. A failed `Build` (an unresolvable kind,
  a name already taken) leaves no controller behind and the name free. The
  controller can be stopped and restarted by its name (by default the lowercase
  `For` kind) with `Manager.StopController`/`StartController`.
- The manager has no global controller options (`GetControllerOptions`), so
  `GroupKindConcurrency` and the global `CacheSyncTimeout` do not apply; set them
  through `WithOptions`. Names are checked per manager, without
  `SkipNameValidation`. `WithLogConstructor` takes `func(*request) klog.Logger`,
  which is `logr.Logger`.

## manager

- `Manager` keeps `Add`, `Elected`, `Start`, `GetConfig`, `GetHTTPClient`,
  `GetScheme`, `GetCache`, `GetRESTMapper` and `GetLogger`. It has no
  `GetClient`, `GetAPIReader`, `GetFieldIndexer` or event recorders (the library
  ships no client), no metrics, health, pprof or webhook servers
  (`AddMetricsServerExtraHandler`, `AddHealthzCheck`, `AddReadyzCheck`,
  `GetWebhookServer`), and no `GetControllerOptions` or `GetConverterRegistry`.
  Run those on a controller-runtime manager and `Add` this manager to it.
- `StartController`, `StopController` and `RemoveController(name string) error`
  are additions. `StopController` ends the named controller's context and
  returns once its `Start` has (its informers are released); `StartController`
  starts it again; `RemoveController` stops it and frees the name. Upstream never
  stops a single controller. An error the controller's `Start` returns on such a
  stop goes to the caller, not to the manager, which keeps running; once the
  manager's shutdown is stopping the controller, `StopController` waits for it
  and returns `nil`, the error going to `Start`. Never call
  `StopController` or `RemoveController` from that controller's own `Reconcile`:
  stopping waits for the reconcile to return. `StartController` during a
  `StopController` waits for it, and fails once the manager stops.
- Runnables run under a context that does not end with `Start`'s: when it ends,
  the manager cancels the runnables without leader election first, waits for
  them, then cancels and waits for the leader ones, as upstream's runnable
  groups do.
- A `Runnable` that also has `Name() string` (`NamedRunnable`, which every
  controller is) is addressable by name. Names are unique per manager, not
  process-wide, so a removed controller's name can be used again.
- `NeedLeaderElection() bool` is an addition: the manager is a `Runnable` and a
  `LeaderElectionRunnable`, so `crmgr.Add(mgr)` on a controller-runtime manager
  compiles without either importing the other. It returns `true` unless this
  manager runs its own leader election.
- `Options` keeps `Scheme` (default client-go's `scheme.Scheme`),
  `MapperProvider`, `HTTPClient`, `Cache` (this library's `cache.Options`),
  `NewCache` (a plain func type), `Logger` (`klog.Logger`, which is
  `logr.Logger`), the leader election options with upstream's names and defaults
  (`LeaderElection`, `LeaderElectionResourceLock`, `LeaderElectionNamespace`,
  `LeaderElectionID`, `LeaderElectionConfig`, `LeaderElectionReleaseOnCancel`,
  `LeaderElectionLabels`, `LeaderElectionResourceLockInterface`, `LeaseDuration`,
  `RenewDeadline`, `RetryPeriod`) and `GracefulShutdownTimeout`. Absent:
  `Metrics`, `HealthProbeBindAddress`, `ReadinessEndpointName`,
  `LivenessEndpointName`, `PprofBindAddress`, `WebhookServer`, `BaseContext`,
  `EventBroadcaster` and `Controller` (global controller options). Leader
  election records no events.
- There are no runnable groups for caches, webhooks or HTTP servers: the cache
  has no `Start` (informers start with their first watch), so shutdown stops the
  runnables that do not need leader election, then those that do, then leader
  election. No warmup runnables.

## controller

- `New(name, mgr, options)` and `NewTyped` add the controller to the manager as
  upstream does, but the name only has to be unique within that manager.
- A controller can start again once `Start` returned, with every source still
  watched and a fresh queue: that is how `Manager.StartController` restarts it.
  `Start` while running fails ("already running"); upstream fails on any second
  `Start`. A `Watch` on a controller that is not running is held for its next
  `Start`, where upstream fails after `Start` returned. Every source must accept
  `Start` again once the context of its previous `Start` ended (Kind and Func
  sources do).
- `Name() string` is an addition, used by the manager.

- `Controller.Watch(src)` returns `(WatchHandle, error)` instead of `error`:
  `err := c.Watch(src)` becomes `_, err := c.Watch(src)`. Keep the handle to
  remove the watch later.
- `Controller.Unwatch(WatchHandle) error` is an addition. It ends the context the
  source started with and calls `Stop` on a `source.StoppableSource`, returning once
  the watch is released; requests already queued are still reconciled. Upstream
  never removes a watch. Never call it from an event handler, map function or
  predicate of the source whose informer it would stop: stopping the informer
  waits for that handler. Calling it from `Reconcile` is safe. A handle returned
  by another controller is an error.
- `Watch` on a running controller returns once a `SyncingSource` has synced (or
  with its error, after `CacheSyncTimeout`), where upstream returns as soon as the
  source started.
- When its context ends, `Start` stops every watch, releasing their informers,
  before waiting for the workers. Upstream leaves its sources' event handlers on
  the shared informers.
- `Options` has no `SkipNameValidation` (no global name set), `UsePriorityQueue`
  (no priority queue; the default `RateLimiter` is
  `workqueue.DefaultTypedControllerRateLimiter`, upstream's non-priority-queue
  default) or `EnableWarmup`. `Logger` and `LogConstructor` use `klog.Logger`,
  which is `logr.Logger`, so values pass unchanged. A recovered panic does not
  call `utilruntime.PanicHandlers`.
- No Prometheus metrics yet: the `controller_runtime_reconcile_*` and
  `workqueue_*` series are not exported. `GetLogger` returns the klog logger.

## source

- `Kind(cache, obj, handler, predicates...)` keeps upstream's signature, but reads
  the kind from `obj`'s `TypeMeta` and maps it to a resource through
  `cache.RESTMapper()`, retrying every 10 seconds until it resolves (a CRD installed
  later). Events carry `*metav1.PartialObjectMetadata`, so the object type must be
  an interface such as `client.Object`, or `*metav1.PartialObjectMetadata`:
  `source.Kind[client.Object](c, obj, &handler.EnqueueRequestForObject{})`.
  A typed object such as `*corev1.Pod` makes `Start` fail.
- `KindGVK(cache, gvk, handler, predicates...)` and
  `KindGVR(cache, gvr, handler, predicates...)` are additions for a kind known only
  by its GroupVersionKind or GroupVersionResource.
- `StoppableSource` (`Stop() error`) is an addition; every Kind source implements
  it. `Stop` releases that source's watch on the shared informer.
- A Kind source releases its watch when the context given to `Start` ends, and
  can then `Start` again (a restarted controller reuses it); `Start` while it
  runs fails. Upstream's Kind starts once.
- `Func`/`TypedFunc` are as upstream. `Channel`, `Informer` and `WithPredicates`/
  `WithBufferSize` are absent.

## cache

The package keeps upstream's name and `New(cfg *rest.Config, opts Options) (Cache, error)`
signature, but its `Cache` is a different interface: it hands out watches rather
than reading objects.

- `Cache` holds metadata-only informers, one per GroupVersionResource across all
  namespaces. Handlers receive `*metav1.PartialObjectMetadata`. Upstream's
  `client.Reader` methods (`Get`, `List`), `GetInformer`, `GetInformerForKind`,
  `RemoveInformer`, `IndexField`, `Start` and `WaitForCacheSync` are absent: the
  library ships no client, and an informer belongs to the watches holding it rather
  than to the cache.
- `Acquire(ctx, gvr, handler)` and `Release(reg)` are additions. Acquire starts
  the GVR's informer on first use and returns once the handler has the initial
  list. Release removes that watch's handler and stops the informer when no watch is
  left. Upstream never stops an informer that a source uses, and its
  `RemoveInformer` stops one regardless of who uses it.
- `ActiveInformers()` (named after crossplane's informer-tracking cache) lists the
  running informers.
- `RESTMapper()` is an addition: the mapper Kind sources resolve a
  GroupVersionKind with (upstream resolves inside `GetInformer`).
- `Options` holds only `HTTPClient`, `SyncPeriod` (default 10 hours, as
  upstream) and `Mapper` (default: a discovery mapper that rediscovers on a miss,
  as upstream's dynamic mapper does). There is no `Scheme`, `DefaultNamespaces`, `ByObject`,
  label or field selector, transform or `DefaultUnsafeDisableDeepCopy`: informers
  are keyed by GVR, watch every namespace and hold metadata only.

## client

- `client.Object` is the only thing in `pkg/client`: an interface embedding
  `metav1.Object` and `runtime.Object`, as upstream's. The library ships no client
  (its informers hold metadata only, and reconcilers read full objects through any
  client), so `client.Client`, `client.IgnoreNotFound` and the rest are not here.
  Upstream's `client.Object` is a distinct named type: a function typed
  `func(crclient.Object) bool` does not convert to `func(client.Object) bool`, so
  change the import in predicate and map functions too.

## reconcile

- `Result.Priority` is absent: there is no priority queue.
- `ObjectReconciler` and `AsReconciler` are absent: they need a `client.Client` to
  fetch the object. Read the object inside `Reconcile`.

## event

- No difference. Events built by the library's metadata informers carry a
  `*metav1.PartialObjectMetadata` as their object.

## predicate

- No difference.

## handler

- `EnqueueRequestForOwner(scheme, mapper, ownerType, opts...)` reads the owner kind
  from `ownerType`'s `TypeMeta` when it is set, and only otherwise from `scheme`,
  which may then be `nil`. Upstream always asks the scheme. Pass an
  `*unstructured.Unstructured` or a `*metav1.PartialObjectMetadata` with its GVK set
  for an owner that has no Go type. A typed owner with a `TypeMeta` that disagrees
  with the scheme now follows the `TypeMeta`.
- `EnqueueRequestForOwnerGVK(mapper, gvk, opts...)` and
  `TypedEnqueueRequestForOwnerGVK` are additions: the owner handler for a kind known
  only by its `schema.GroupVersionKind`.
- No priority queue, so `LowPriority`, `WithLowPriorityWhenUnchanged` and the
  low-priority handling of initial-list and resync events are absent; every handler
  calls `Add` on the queue.
- Errors are logged through klog's global logger (`klog.Background()`), names
  `eventhandler/<handler>` and `predicate/eventFilters`, instead of
  controller-runtime's `log.Log`. Install a logr sink with `klog.SetLogger`.
