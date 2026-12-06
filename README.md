# dynamic-controller-runtime

controller-runtime's API with controllers and watches started and stopped at runtime.

Module `github.com/runetes/dynamic-controller-runtime`, Apache-2.0 (see `LICENSE`
and `NOTICE`). It does not depend on `sigs.k8s.io/controller-runtime`.

## Packages

`pkg/reconcile`, `pkg/event`, `pkg/predicate` and `pkg/handler` mirror their
controller-runtime namesakes over `pkg/client.Object`, so they work on
`*unstructured.Unstructured` and `*metav1.PartialObjectMetadata` objects.
`handler.EnqueueRequestForOwnerGVK` enqueues owners known only by their GVK.
`pkg/cache` holds reference-counted metadata informers, `pkg/source` and
`pkg/controller` add and remove watches on a running controller, and
`pkg/manager` runs controllers with Lease leader election and starts, stops and
restarts each one by name (`StartController`, `StopController`,
`RemoveController`). `pkg/builder` builds such a controller with
`ControllerManagedBy(mgr).For(...).Owns(...).Complete(r)`, `For` and `Owns`
taking an object or a `schema.GroupVersionKind`. `pkg/client/config`, `pkg/log`
and `pkg/manager/signals` are controller-runtime's `GetConfigOrDie`, `Log`/
`SetLogger`/`FromContext` and `SetupSignalHandler`. Every difference from controller-runtime is listed in `docs/migration.md`.

`examples/builtins` is controller-runtime's ReplicaSet example ported to this
library; `docs/migration.md` lists each line the port changes beyond its imports,
and a test fails when that list and the port disagree.

## Development

```sh
make test        # gofmt check, go vet, go test -race ./... against envtest
make check-deps  # fails if controller-runtime enters the dependency graph
```

`make test` installs `setup-envtest` and the etcd and kube-apiserver binaries
under `bin/` on first run.
