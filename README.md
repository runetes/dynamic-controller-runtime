# dynamic-controller-runtime

controller-runtime's API with controllers and watches started and stopped at runtime.

Module `github.com/runetes/dynamic-controller-runtime`, Apache-2.0 (see `LICENSE`
and `NOTICE`). It does not depend on `sigs.k8s.io/controller-runtime`.

## Status

Experimental, with no tagged release: any commit on `main` may change or remove
any API. See the [maturity levels](https://runetes.dev/#maturity). Depend on a
commit:

```sh
go get github.com/runetes/dynamic-controller-runtime@main
```

## Usage

Set up a manager and a builder as in controller-runtime, then change the running
set by controller name. `examples/builtins/main.go` is a complete program (a
controller-runtime example with its import paths and a few lines changed).

```go
mgr, err := manager.New(config.GetConfigOrDie(), manager.Options{})
// ... builder.ControllerManagedBy(mgr).Named("foo").For(...).Complete(r)
go mgr.Start(signals.SetupSignalHandler())

mgr.StopController("foo")   // watches and informers no other controller uses go away
mgr.StartController("foo")  // starts it again under the same name
mgr.RemoveController("foo") // stops it and frees the name
```

Replacing a running controller (`Manager.AddOrReplace`, `ReplaceController`,
`Builder.Replace`, `Builder.AddOrReplace`) and every other difference from
controller-runtime are in [`docs/migration.md`](docs/migration.md). The tests,
including the race and informer-lifecycle suites, are described in
[`docs/testing.md`](docs/testing.md).

## Packages

`pkg/reconcile`, `pkg/event`, `pkg/predicate` and `pkg/handler` mirror their
controller-runtime namesakes over `pkg/client.Object`, so they work on
`*unstructured.Unstructured` and `*metav1.PartialObjectMetadata` objects.
`handler.EnqueueRequestForOwnerGVK` enqueues owners known only by their GVK.
`pkg/cache` holds reference-counted metadata informers, one per resource and
label selector (`builder.WithLabelSelector` restricts a watch at the API
server), `pkg/source` and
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
