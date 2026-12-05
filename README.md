# dynamic-controller-runtime

controller-runtime's API with controllers and watches started and stopped at runtime.

Module `github.com/runetes/dynamic-controller-runtime`, Apache-2.0 (see `LICENSE`
and `NOTICE`). It does not depend on `sigs.k8s.io/controller-runtime`.

## Development

```sh
make test        # gofmt check, go vet, go test -race ./... against envtest
make check-deps  # fails if controller-runtime enters the dependency graph
```

`make test` installs `setup-envtest` and the etcd and kube-apiserver binaries
under `bin/` on first run.
