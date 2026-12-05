# Migrating from controller-runtime

Reference: `sigs.k8s.io/controller-runtime` v0.25.3. Migrating is mostly an
import-path change, from `sigs.k8s.io/controller-runtime/pkg/<name>` to
`github.com/runetes/dynamic-controller-runtime/pkg/<name>`. This page lists every
other difference and why. Later iterations add `source`, `controller`, `builder`,
`manager` and `cache`, and the ported example that keeps this page honest.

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
