# dynamic-controller-runtime

A Go library with controller-runtime's API whose controllers and watches start
and stop at runtime (kro-style reference-counted metadata informers).

## Constraints

- **Never import `sigs.k8s.io/controller-runtime`**, not even in tests or as a
  `go.mod` requirement. `make check-deps` fails on it in `go list -deps -test ./...`
  or in `go.mod`/`go.sum` (the module graph, without the network a
  `go list -m all` needs), and on a failing `go list`; CI runs it. Tools such as `setup-envtest` are installed
  as binaries with `go install ...@<version>` (see `Makefile`), never added to `go.mod`.
- Package names and signatures mirror controller-runtime (`reconcile`, `handler`,
  `predicate`, `event`, `source`, `controller`, `builder`, `manager`, `cache`), so
  migrating is an import-path change. Every difference goes in `docs/migration.md`.
  `examples/builtins` ports controller-runtime v0.25.3's ReplicaSet example (originals
  in its `testdata/upstream`); `docs/migration.md` lists each non-import, non-header line the port
  changes in `diff main.go`/`diff controller.go` fences, and
  `TestThePortDiffersFromUpstreamOnlyAsTheGuideSays` (`internal/portdiff`) fails when
  they disagree. A library change that changes the port updates those fences.
- Informers are metadata-only, one per GVR and label selector, reference-counted;
  the library ships no client.
  `pkg/cache`: `Acquire` adds a handler (starting the informer of its GVR and
  `WithLabelSelector`, applied by the API server), `Release`
  removes it and stops the informer with its last watch; `ActiveInformers` lists
  the running ones (a GVR once per selector), for tests that check nothing leaks;
  `Informers` adds each one's selector, watch count and sync state; `RESTMapper`
  maps GVKs. `source.WithLabelSelector` and `builder.WithLabelSelector` carry the
  selector from a Kind source and from `For`/`Owns`/`Watches`.
- `pkg/source`: `Kind`/`KindGVK`/`KindGVR` acquire a watch from the cache and are
  `StoppableSource`s (`Stop` releases it). `pkg/controller`: `Watch` returns a
  `WatchHandle`, `Unwatch` stops that source; `Start` stops every watch, then
  drains the workers; it keeps its watches, so a controller (and a Kind source)
  starts again once its `Start` returned. `pkg/manager`: a `NamedRunnable`
  (`controller.New` adds one) is started, stopped and restarted by name; names
  are unique per manager; runnables that need leader election start once
  `Elected()` closes; `Start` stops non-leader runnables, then leader ones,
  within `GracefulShutdownTimeout`. `pkg/builder`: `For`/`Owns`/`Watches` take a
  `client.Object` or a `schema.GroupVersionKind` and watch through `source.TypedKind`
  on metadata objects; `Build` adds the controller to the manager last, so a
  failed `Build` leaves the name free. `pkg/metrics.Registry` holds
  controller-runtime's `controller_runtime_*` and `workqueue_*` series, registered
  once per process (restarts reuse them); there is no metrics server.
  `pkg/client/config` (`GetConfigOrDie`), `pkg/log` (`Log`, `SetLogger`,
  `FromContext`) and `pkg/manager/signals` (`SetupSignalHandler`) are upstream's
  code; only `pkg/client/config` logs through `pkg/log`, the rest through klog.
  A test of code that calls `SetupSignalHandler` (once per process, exits on a
  second signal) runs it in a child process, as `examples/builtins` does. Never call `Unwatch`/`Stop`/`Release` from an event handler
  of the informer it may stop: stopping waits for that handler.
- Code adapted from controller-runtime, kro or crossplane (all Apache-2.0) keeps a
  header comment naming the upstream file and version, and `NOTICE` lists it.
- Go 1.27, k8s.io v0.37.

## Build and test

- `make test`: gofmt check, `go vet`, `go test -race ./...` with
  `KUBEBUILDER_ASSETS` set to the envtest binaries (`make envtest` installs them
  under `bin/`). A plain `go test ./...` fails envtest tests instead of skipping them.
- `make verify`: the fast offline checks (gofmt, `go vet`, `check-deps`, `go build`),
  no envtest binaries or network; run before stopping.
- `make check-deps`: the controller-runtime guard above.
- `internal/testenv.Start(t)` runs etcd and kube-apiserver for one test and
  returns a `*rest.Config` with admin rights.
- `docs/testing.md` maps runtime controller create/update/delete, per-GVK informer
  start/stop and concurrency to the tests asserting them; a test that closes a gap
  updates its row.
- Concurrency tests wait through `internal/concurrencytest.Join` (a deadline that
  dumps every goroutine) and end with `NoLeak` (goleak against a baseline); their
  stress command is in `docs/testing.md`.
- Flaky tests: `go test -race -count=N -cpu 1,2,4 -shuffle=on -timeout 5m -run <name> ./<pkg>`,
  never a CPU-burning loop.
- CI: `.github/workflows/ci.yml`, on `push` to `main` and on `pull_request`.
