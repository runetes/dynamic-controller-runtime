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
- Informers are metadata-only, one per GVR, reference-counted; the library ships no client.
  `pkg/cache`: `Acquire` adds a handler (starting the GVR's informer), `Release`
  removes it and stops the informer with its last watch; `ActiveInformers` lists
  the running ones, for tests that check nothing leaks.
- Code adapted from controller-runtime, kro or crossplane (all Apache-2.0) keeps a
  header comment naming the upstream file and version, and `NOTICE` lists it.
- Go 1.27, k8s.io v0.37.

## Build and test

- `make test`: gofmt check, `go vet`, `go test -race ./...` with
  `KUBEBUILDER_ASSETS` set to the envtest binaries (`make envtest` installs them
  under `bin/`). A plain `go test ./...` fails envtest tests instead of skipping them.
- `make check-deps`: the controller-runtime guard above.
- `internal/testenv.Start(t)` runs etcd and kube-apiserver for one test and
  returns a `*rest.Config` with admin rights.
- Flaky tests: `go test -race -count=N -cpu 1,2,4 -shuffle=on -timeout 5m -run <name> ./<pkg>`,
  never a CPU-burning loop.
- CI: `.github/workflows/ci.yml`, on `push` to `main` and on `pull_request`.
