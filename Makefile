# setup-envtest is installed as a binary; it never enters go.mod, so the
# module's dependency graph stays free of controller-runtime.
SETUP_ENVTEST_VERSION ?= v0.25.3
ENVTEST_K8S_VERSION ?= 1.37.0
FORBIDDEN_DEP := sigs.k8s.io/controller-runtime

LOCALBIN ?= $(CURDIR)/bin
SETUP_ENVTEST := $(LOCALBIN)/setup-envtest-$(SETUP_ENVTEST_VERSION)
GOTEST_FLAGS ?=

.PHONY: test verify fmt-check vet check-deps envtest

# The fast offline checks: no envtest binaries and no network. `make test` adds
# the race-enabled suite against etcd and kube-apiserver.
verify: fmt-check vet check-deps
	go build ./...

# The assets path is captured first so that a failing setup-envtest stops here
# instead of running the tests with an empty KUBEBUILDER_ASSETS.
test: fmt-check vet envtest
	@assets="$$($(SETUP_ENVTEST) use -i -p path --bin-dir $(LOCALBIN) $(ENVTEST_K8S_VERSION))" || { echo "setup-envtest failed"; exit 1; }; \
	if [ -z "$$assets" ]; then echo "setup-envtest printed no assets path"; exit 1; fi; \
	echo "KUBEBUILDER_ASSETS=$$assets go test -race $(GOTEST_FLAGS) ./..."; \
	KUBEBUILDER_ASSETS="$$assets" go test -race $(GOTEST_FLAGS) ./...

fmt-check:
	@files="$$(gofmt -l .)" || { echo "gofmt failed"; exit 1; }; \
	if [ -n "$$files" ]; then echo "not gofmt'd:"; echo "$$files"; exit 1; fi

vet:
	go vet ./...

# Fails when controller-runtime is imported by any package or test, or appears
# in go.mod or go.sum, which list every module of the pruned module graph (no
# network, unlike `go list -m all`). A failing or empty `go list` fails too, so
# the guard never passes without having checked anything.
check-deps:
	@pkgs="$$(go list -deps -test ./...)" || { echo "go list failed"; exit 1; }; \
	if [ -z "$$pkgs" ]; then echo "go list returned no packages"; exit 1; fi; \
	if printf '%s\n' "$$pkgs" | grep -F '$(FORBIDDEN_DEP)'; then echo "$(FORBIDDEN_DEP) is in the package graph"; exit 1; fi
	@if grep -F '$(FORBIDDEN_DEP)' go.mod go.sum; then echo "$(FORBIDDEN_DEP) is in the module graph"; exit 1; fi
	@echo "no $(FORBIDDEN_DEP) in the package or module graph"

envtest: $(SETUP_ENVTEST)
	$(SETUP_ENVTEST) use -p path --bin-dir $(LOCALBIN) $(ENVTEST_K8S_VERSION)

$(SETUP_ENVTEST):
	mkdir -p $(LOCALBIN)
	GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-runtime/tools/setup-envtest@$(SETUP_ENVTEST_VERSION)
	mv $(LOCALBIN)/setup-envtest $@
