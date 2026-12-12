# Migrating from controller-runtime

Reference: `sigs.k8s.io/controller-runtime` v0.25.3. Migrating is mostly an
import-path change, from `sigs.k8s.io/controller-runtime/pkg/<name>` to
`github.com/runetes/dynamic-controller-runtime/pkg/<name>`. This page lists every
other difference and why. [The ported example](#ported-example-examplesbuiltins)
shows them on controller-runtime's ReplicaSet example, line by line, and a test
keeps that list equal to the port's actual diff.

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
- `WithLabelSelector(sel labels.Selector)` is an addition, accepted by `For`, `Owns`
  and `Watches`: the API server applies the selector on the watch's list and watch,
  so other objects cost no traffic (a predicate still receives them all). Watches
  on one resource with equal selectors share an informer; another selector runs
  another informer (see `cache`). Controller-runtime sets selectors cache-wide
  (`cache.Options.ByObject`), not per watch.
- Every watch is metadata-only, so `OnlyMetadata` changes nothing and
  `WatchesMetadata` is `Watches`. Handlers and predicates see
  `*metav1.PartialObjectMetadata`.
- `Owns` enqueues the owner of the `For` kind of each owned object through
  `handler.EnqueueRequestForOwnerGVK` (`OnlyControllerOwner` unless
  `MatchEveryOwner`), so it needs no Go type for either kind.
- `Build` creates the controller, adds every watch, then adds it to the manager;
  upstream adds it to the manager first. A failed `Build` (an unresolvable kind,
  a name already taken) leaves no controller behind and the name free. The
  controller can be stopped and restarted by its name (by default the lowercase
  `For` kind) with `Manager.StopController`/`StartController`.
- `Replace(r reconcile.TypedReconciler[request], opts ...manager.ReplaceOption) error`
  is an addition, an alternative to `Complete`/`Build` with the same `For`,
  `Owns`, `Watches`, `Named` and `WithOptions`: it builds the controller and
  swaps it for the running one of the same name with `Manager.ReplaceController`
  (see there), so the name is never free. It fails when no controller has that
  name, and a failed `Replace` (a build error included) leaves the old controller
  running. Never call it from the replaced controller's own `Reconcile`.
- `AddOrReplace(r reconcile.TypedReconciler[request], opts ...manager.ReplaceOption) error`
  is an addition, shaped like `Replace` and for code that does not know whether
  its controller exists (a reconciler of custom resources, say): it builds the
  controller and registers it with `Manager.AddOrReplace`, which replaces the
  controller of that name as `Replace` does, or adds it as `Build` does when
  there is none. It never fails because another call added or removed the name
  in between; a failed one (a build error included) changes nothing. Never call
  it from the replaced controller's own `Reconcile`.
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
- `ReplaceController(name string, r Runnable, opts ...ReplaceOption) error` and
  `WithReconcileAll(bool)` are additions, for changing a controller's
  parameters. `r` is a `NamedRunnable` of the same name (a controller from
  `controller.NewUnmanaged`, not added to the manager); the name is never free
  in between. The replacement's watches start first, next to the old
  controller's on the same informers, so a shared informer never stops; then the
  old controller stops and the replacement starts, with the requests the old one
  had queued or was waiting to retry. An error preparing the replacement leaves
  the old controller running. `WithReconcileAll` is `true` by default, as a
  fresh start or `RemoveController` plus `Add` today: the replacement reconciles
  every existing object. With `false` it skips the objects the old controller
  already received (at their current version); objects of a resource the old
  controller did not watch are reconciled, and so are those created or changed
  since. Replacing a stopped controller installs `r` stopped, to start from its
  full list with `StartController`. A `StopController` or `RemoveController`
  racing with a replace wins. Never call `ReplaceController` from the replaced
  controller's own `Reconcile`: stopping waits for the reconcile to return.
  `manager.Successor` (`Prepare`, `Abort`) is the interface a replacement
  implements to take over this way; a `NamedRunnable` that does not simply
  replaces the old one after it stopped, and cannot use `WithReconcileAll(false)`.
- `AddOrReplace(r Runnable, opts ...ReplaceOption) error` is an addition, so is
  a new method of the `Manager` interface: a type that implements `Manager`
  (a fake, a wrapper) must add it, and may delegate to `ReplaceController` and
  `Add`. `r` is a `NamedRunnable`. When a controller of its name exists the call
  is `ReplaceController(name, r, opts...)`, with the same options and
  guarantees (the name is never free, eventual consistency: an event of the
  overlap may still go to the old controller); otherwise it is `Add`. Calls
  racing on one name never fail with "already exists" or "no controller named":
  one adds, the others replace in turn. A `RemoveController` racing with it
  either comes first, and `r` is registered, or comes second and the call
  fails with "was removed or the manager stopped while it was replaced"; the
  name is never left half registered. `WithReconcileAll(false)` needs a
  `Successor`, and `AddOrReplace` refuses a runnable that is not one even when
  the name is free, so the result does not depend on who registered first.
  Also, `Add` of a name that `RemoveController` just freed now waits for the
  removed run to return, so two runnables of one name never run together.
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
  source started. A controller stopped before a source synced is no error, for
  `Start` (and so `StopController`) as for `Watch`, which then holds the source
  for the next `Start`; upstream's `Start` may return the cancelled sync's error.
- When its context ends, `Start` stops every watch, releasing their informers,
  before waiting for the workers. Upstream leaves its sources' event handlers on
  the shared informers.
- `Options` has no `SkipNameValidation` (no global name set), `UsePriorityQueue`
  (no priority queue; the default `RateLimiter` is
  `workqueue.DefaultTypedControllerRateLimiter`, upstream's non-priority-queue
  default) or `EnableWarmup`. `Logger` and `LogConstructor` use `klog.Logger`,
  which is `logr.Logger`, so values pass unchanged. A recovered panic does not
  call `utilruntime.PanicHandlers`.
- Controllers export upstream's reconcile and workqueue series to
  `metrics.Registry` (see [metrics](#metrics)). `GetLogger` returns the klog
  logger.

## metrics

- `metrics.Registry` (a `RegistererGatherer`) and the `workqueue` key constants
  keep upstream's names. Every controller updates upstream's series with
  upstream's names, labels and buckets: `controller_runtime_reconcile_total`
  (`controller`, `result`), `controller_runtime_reconcile_errors_total`,
  `controller_runtime_terminal_reconcile_errors_total`,
  `controller_runtime_reconcile_panics_total`,
  `controller_runtime_reconcile_timeouts_total`,
  `controller_runtime_reconcile_time_seconds`,
  `controller_runtime_max_concurrent_reconciles` and
  `controller_runtime_active_workers` (`controller`), and the client-go
  workqueue series `workqueue_depth` (`name`, `controller`, `priority`),
  `workqueue_adds_total`, `workqueue_queue_duration_seconds`,
  `workqueue_work_duration_seconds`, `workqueue_unfinished_work_seconds`,
  `workqueue_longest_running_processor_seconds` and `workqueue_retries_total`
  (`name`, `controller`).
- There is no metrics server (`metricsserver`, `Options.Metrics`,
  `AddMetricsServerExtraHandler`): serve the registry yourself, with
  `promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{})`, or next to a
  controller-runtime manager's registry with
  `prometheus.Gatherers{crmetrics.Registry, metrics.Registry}`.
- The registry holds no process or Go runtime collectors (upstream registers
  both), so it merges with another registry that has them without duplicate
  series. Register `collectors.NewGoCollector()` and
  `collectors.NewProcessCollector(...)` on it when you serve it alone. The
  client-go and leader election adapters (`rest_client_*`,
  `leader_election_master_status`) are absent.
- The series are registered once per process, so a controller restarted or
  created again under a name already used keeps counting into the same series.
  Names are unique per manager only: two managers running a controller of the
  same name share its series.
- `workqueue_depth`'s `priority` label is always empty: there is no priority
  queue.
- client-go keeps the first workqueue metrics provider a process sets. A
  program that also imports controller-runtime gets every workqueue's series in
  whichever registry initialises first; the `controller_runtime_*` series of
  each library stay in its own registry.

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
- `WithLabelSelector(src, sel)` is an addition for the sources above: called
  before `Start`, it makes the source watch only the objects `sel` matches,
  applied by the API server (`cache.WithLabelSelector`), and returns `src`; it
  fails for a source that is not a Kind one. Upstream's sources take predicates
  only, which filter after the informer has listed and watched everything.
  Variadic `predicates` leave no room for an option on the constructors, hence a
  function rather than a parameter.
- `StoppableSource` (`Stop() error`) is an addition; every Kind source implements
  it. `Stop` releases that source's watch on the shared informer.
- `ReplacingSource` (`StartReplacing(ctx, queue, prev)`) is an addition, which
  `ReplaceController` uses: a Kind source started with the sources of the
  controller it replaces skips, on a resource they watched, the objects they
  already delivered (`cache.SkipDeliveredTo`).
- A Kind source releases its watch when the context given to `Start` ends, and
  can then `Start` again (a restarted controller reuses it); `Start` while it
  runs fails. Upstream's Kind starts once.
- `Func`/`TypedFunc` are as upstream. `Channel`, `Informer` and `WithPredicates`/
  `WithBufferSize` are absent.

## cache

The package keeps upstream's name and `New(cfg *rest.Config, opts Options) (Cache, error)`
signature, but its `Cache` is a different interface: it hands out watches rather
than reading objects.

- `Cache` holds metadata-only informers, one per GroupVersionResource and label
  selector across all namespaces. Handlers receive `*metav1.PartialObjectMetadata`. Upstream's
  `client.Reader` methods (`Get`, `List`), `GetInformer`, `GetInformerForKind`,
  `RemoveInformer`, `IndexField`, `Start` and `WaitForCacheSync` are absent: the
  library ships no client, and an informer belongs to the watches holding it rather
  than to the cache.
- `Acquire(ctx, gvr, handler)` and `Release(reg)` are additions. Acquire starts
  the GVR's informer on first use and returns once the handler has the initial
  list. Release removes that watch's handler and stops the informer when no watch is
  left. Upstream never stops an informer that a source uses, and its
  `RemoveInformer` stops one regardless of who uses it.
- `Acquire` takes `cache.SkipDeliveredTo(prev)` as an option: on an informer that
  keeps running, the new handler's initial list leaves out each object `prev`
  (an earlier registration of the same informer) already received at the same
  resource version. It is what a controller that replaces another uses to not
  re-reconcile everything; an object created or changed since, or `prev` on a
  restarted informer, is delivered as usual.
- `Acquire` takes `cache.WithLabelSelector(sel)` as an option: the informer lists
  and watches with that label selector, applied by the API server. Informers are
  keyed by resource and selector (its string form): equal selectors share one
  informer, another selector on the same resource runs another, each
  reference-counted and stopped with its last watch. Without the option an
  informer selects everything, as before. Upstream sets selectors for the whole
  cache (`Options.ByObject`).
- `ActiveInformers()` (named after crossplane's informer-tracking cache) lists the
  running informers, one entry per informer: a resource watched under two
  selectors appears twice.
- `Informers()` is an addition: one `InformerInfo{GVR, Selector, Watches, Synced}`
  per running informer, sorted by resource then selector, giving the label
  selector (empty for none), the number of watches holding it and whether it has
  listed once, so tests and operators can check that an informer starts, is
  shared and stops with its last watch.
- `RESTMapper()` is an addition: the mapper Kind sources resolve a
  GroupVersionKind with (upstream resolves inside `GetInformer`).
- `Options` holds only `HTTPClient`, `SyncPeriod` (default 10 hours, as
  upstream) and `Mapper` (default: a discovery mapper that rediscovers on a miss,
  as upstream's dynamic mapper does). There is no `Scheme`, `DefaultNamespaces`, `ByObject`,
  field selector, cache-wide label selector, transform or
  `DefaultUnsafeDisableDeepCopy`: informers are keyed by GVR and label selector
  (per `Acquire`), watch every namespace and hold metadata only.

## client

- `client.Object` is the only thing in `pkg/client`: an interface embedding
  `metav1.Object` and `runtime.Object`, as upstream's. The library ships no client
  (its informers hold metadata only, and reconcilers read full objects through any
  client), so `client.Client`, `client.IgnoreNotFound` and the rest are not here.
  Upstream's `client.Object` is a distinct named type: a function typed
  `func(crclient.Object) bool` does not convert to `func(client.Object) bool`, so
  change the import in predicate and map functions too.

## client/config

- `GetConfig`, `GetConfigWithContext`, `GetConfigOrDie`, `RegisterFlags` and
  `KubeconfigFlagName` are upstream's, with its precedence (`--kubeconfig`, then
  `$KUBECONFIG`, then the in-cluster config, then `~/.kube/config`) and its
  `QPS = -1` when the loaded config sets none. As upstream, `init` registers
  `--kubeconfig` on `flag.CommandLine` unless a flag of that name exists.
- A program that also imports controller-runtime's `config` gets one
  `--kubeconfig` flag: the package whose `init` runs second reads the flag's
  value at that time (empty) and so ignores `--kubeconfig`. Call that package's
  `RegisterFlags(flag.CommandLine)` again after `flag.Parse` to give both the
  value.
- Errors are logged through this library's `log.Log`, under the names
  `dynamic-controller-runtime/client/config` (upstream: `controller-runtime/...`
  through its own `log.Log`). Without a `log.SetLogger`, `GetConfigOrDie` exits 1
  silently, as upstream.

## log

- `Log`, `SetLogger`, `FromContext`, `IntoContext` and `NullLogSink` are
  upstream's: `Log` hands out promises until the first `SetLogger` fulfils them,
  later calls change nothing, and after 30 seconds without one it prints a
  warning (prefixed `[dynamic-controller-runtime]`) and discards. `log/zap` and
  `KubeAPIWarningLogger` are absent: use `github.com/go-logr/zapr` for zap.
- `Log` is not controller-runtime's `log.Log`: a program using both libraries
  calls both `SetLogger`. The library's controllers, handlers and manager log
  through klog (`klog.Background()` and the `Logger` options), not `Log`; only
  `pkg/client/config` uses `Log`. `FromContext(ctx)` in a `Reconcile` returns
  the controller's logger, which the controller stores with `klog.NewContext`,
  the same logr context key.

## manager/signals

- `SetupSignalHandler` is upstream's: the returned context ends on the first
  SIGINT or SIGTERM (SIGINT only on Windows), a second one exits the process
  with code 1, and a second call panics. Its once-only guard is its own: calling
  controller-runtime's `SetupSignalHandler` as well does not panic, but then
  either package's second-signal exit applies.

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

## Ported example: examples/builtins

`examples/builtins` is controller-runtime v0.25.3's `examples/builtins` ReplicaSet
example (`main.go`, `controller.go`) ported to this library; the unmodified
originals are in `examples/builtins/testdata/upstream`. It labels every ReplicaSet
`hello=world` and watches the Pods a ReplicaSet controls. Its envtest test runs
`main` against an API server and waits for the label. The webhook files of the
upstream example are not ported, as there is no webhook server.

Besides its imports and its file header (a copyright line and the comment naming
the upstream file), the port changes exactly the lines below (indentation and
blank lines aside). `TestThePortDiffersFromUpstreamOnlyAsTheGuideSays`, run by
`make test` in CI, fails when a fence below misses a changed line or lists one the
port no longer changes, and prints the fence it expects.

The library has no `ctrl` root package and no `log/zap` package. Upstream's
`ctrl.Log` and `ctrl.SetLogger` are `log.Log` and `log.SetLogger`, so the port
imports `pkg/log` under the name `ctrl`; `pkg/client/config`,
`pkg/manager/signals` and, in `controller.go`, `pkg/log` keep upstream's names,
so `config.GetConfigOrDie()`, `signals.SetupSignalHandler()` and
`log.FromContext(ctx)` stay as upstream wrote them. `pkg/builder` is imported
directly.

### main.go

Logging: without zap, klog's `Background()` logger, which writes to stderr,
is the sink. Pass a `zapr.NewLogger(...)` (`github.com/go-logr/zapr`), or any
other `logr.Logger`, to keep zap.

```diff main.go
-ctrl.SetLogger(zap.New())
+ctrl.SetLogger(klog.Background())
```

The builder: `ctrl.NewControllerManagedBy` is `builder.ControllerManagedBy`,
which is what the `ctrl` alias points to upstream.

```diff main.go
-err = ctrl.
-NewControllerManagedBy(mgr).
+err = builder.
+ControllerManagedBy(mgr).
```

The sources: events carry `*metav1.PartialObjectMetadata`, so a Kind source
cannot be typed on `*appsv1.ReplicaSet` or `*corev1.Pod`, and `source.Kind`
reads the kind from the object's `TypeMeta`, which `&appsv1.ReplicaSet{}` leaves
empty. `source.KindGVK` names the kind instead, and the untyped
`handler.EnqueueRequestForObject` and `handler.EnqueueRequestForOwner` take the
place of the `Typed...[*appsv1.ReplicaSet]` and `[*corev1.Pod]` handlers. The owner
handler keeps its arguments: the manager's default scheme (client-go's) resolves
`&appsv1.ReplicaSet{}`.

```diff main.go
-WatchesRawSource(source.Kind(mgr.GetCache(), &appsv1.ReplicaSet{},
-&handler.TypedEnqueueRequestForObject[*appsv1.ReplicaSet]{})).
-WatchesRawSource(source.Kind(mgr.GetCache(), &corev1.Pod{},
-handler.TypedEnqueueRequestForOwner[*corev1.Pod](mgr.GetScheme(), mgr.GetRESTMapper(), &appsv1.ReplicaSet{}, handler.OnlyControllerOwner()))).
+WatchesRawSource(source.KindGVK(mgr.GetCache(), appsv1.SchemeGroupVersion.WithKind("ReplicaSet"),
+&handler.EnqueueRequestForObject{})).
+WatchesRawSource(source.KindGVK(mgr.GetCache(), corev1.SchemeGroupVersion.WithKind("Pod"),
+handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(), &appsv1.ReplicaSet{}, handler.OnlyControllerOwner()))).
```

The client: the manager has no `GetClient`, so the reconciler gets a client-go
typed clientset built from the manager's config. It reads from the API server,
not from a cache (see `controller.go` below).

```diff main.go
-Complete(&reconcileReplicaSet{client: mgr.GetClient()})
+Complete(&reconcileReplicaSet{client: kubernetes.NewForConfigOrDie(mgr.GetConfig())})
```

The webhooks: the library has no webhook server, so the Pod webhooks are gone
with the files that defined `podAnnotator` and `podValidator`. Run them on a
controller-runtime manager if you need them.

```diff main.go
-if err := ctrl.NewWebhookManagedBy(mgr, &corev1.Pod{}).
-WithDefaulter(&podAnnotator{}).
-WithValidator(&podValidator{}).
-Complete(); err != nil {
-entryLog.Error(err, "unable to create webhook", "webhook", "Pod")
-os.Exit(1)
-}
```

### controller.go

The client: `client.Client` becomes client-go's `kubernetes.Interface`, so `Get`
and `Update` go through the typed ReplicaSets client and return the object
rather than filling one in. The read hits the API server: the library's cache
holds metadata only and has no reader.

```diff controller.go
-client client.Client
+client kubernetes.Interface
-// Fetch the ReplicaSet from the cache
-rs := &appsv1.ReplicaSet{}
-err := r.client.Get(ctx, request.NamespacedName, rs)
+// Fetch the ReplicaSet from the APIServer
+rs, err := r.client.AppsV1().ReplicaSets(request.Namespace).Get(ctx, request.Name, metav1.GetOptions{})
-err = r.client.Update(ctx, rs)
+_, err = r.client.AppsV1().ReplicaSets(rs.Namespace).Update(ctx, rs, metav1.UpdateOptions{})
```
