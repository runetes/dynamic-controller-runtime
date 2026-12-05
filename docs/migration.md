# Migrating from controller-runtime

Reference: `sigs.k8s.io/controller-runtime` v0.25.3. Migrating is mostly an
import-path change, from `sigs.k8s.io/controller-runtime/pkg/<name>` to
`github.com/runetes/dynamic-controller-runtime/pkg/<name>`. This page lists every
other difference and why. Later iterations add `builder` and `manager`, and the
ported example that keeps this page honest.

## controller

- `Controller.Watch(src)` returns `(WatchHandle, error)` instead of `error`:
  `err := c.Watch(src)` becomes `_, err := c.Watch(src)`. Keep the handle to
  remove the watch later.
- `Controller.Unwatch(WatchHandle) error` is an addition. It ends the context the
  source started with and calls `Stop` on a `source.StoppableSource`, returning once
  the watch is released; requests already queued are still reconciled. Upstream
  never removes a watch. Never call it from an event handler, map function or
  predicate of the source whose informer it would stop: stopping the informer
  waits for that handler. Calling it from `Reconcile` is safe.
- `Watch` on a running controller returns once a `SyncingSource` has synced (or
  with its error, after `CacheSyncTimeout`), where upstream returns as soon as the
  source started. `Watch` after `Start` returned fails.
- When its context ends, `Start` stops every watch, releasing their informers,
  before waiting for the workers. Upstream leaves its sources' event handlers on
  the shared informers.
- Only `NewUnmanaged` and `NewTypedUnmanaged` exist so far; `New(name, mgr, opts)`
  comes with the manager. There is no global name check: names are unique per
  manager, so a stopped controller can be recreated under its name.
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
- A Kind source releases its watch when the context given to `Start` ends.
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
