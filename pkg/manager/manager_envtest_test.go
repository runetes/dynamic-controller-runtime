// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/runetes/dynamic-controller-runtime/internal/testenv"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

var (
	configMaps   = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	namespaces   = schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	configMapGVK = schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
)

// quietPeriod is how long a test watches for a reconcile that must not come.
const quietPeriod = time.Second

type cluster struct {
	cfg    *rest.Config
	client dynamic.Interface
}

func startCluster(t *testing.T) cluster {
	t.Helper()
	cfg := testenv.Start(t)
	return cluster{cfg: cfg, client: dynamic.NewForConfigOrDie(cfg)}
}

func (c cluster) create(t *testing.T, gvr schema.GroupVersionResource, namespace, name string) {
	t.Helper()
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       map[string]string{"configmaps": "ConfigMap", "namespaces": "Namespace", "secrets": "Secret"}[gvr.Resource],
		"metadata":   map[string]any{"name": name, "namespace": namespace},
	}}
	_, err := c.client.Resource(gvr).Namespace(namespace).Create(t.Context(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
}

func (c cluster) createConfigMap(t *testing.T, name string) {
	t.Helper()
	c.create(t, configMaps, metav1.NamespaceDefault, name)
}

func cm(name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: metav1.NamespaceDefault, Name: name}}
}

// reconciles records reconciled requests; its wait methods run on the test
// goroutine only.
type reconciles struct{ ch chan reconcile.Request }

func newReconciles() *reconciles { return &reconciles{ch: make(chan reconcile.Request, 100)} }

func (r *reconciles) Reconcile(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
	r.ch <- req
	return reconcile.Result{}, nil
}

// waitFor fails t unless want is reconciled within waitTimeout; other
// requests are skipped.
func (r *reconciles) waitFor(t *testing.T, want reconcile.Request) {
	t.Helper()
	deadline := time.After(waitTimeout)
	for {
		select {
		case got := <-r.ch:
			if got == want {
				return
			}
		case <-deadline:
			t.Fatalf("no reconcile of %v within %s", want, waitTimeout)
		}
	}
}

// assertNoneWithin fails t if a reconcile comes within d: of unwanted when
// given, of anything otherwise.
func (r *reconciles) assertNoneWithin(t *testing.T, d time.Duration, unwanted ...reconcile.Request) {
	t.Helper()
	deadline := time.After(d)
	for {
		select {
		case got := <-r.ch:
			if len(unwanted) == 0 || slices.Contains(unwanted, got) {
				t.Errorf("unexpected reconcile of %v", got)
			}
		case <-deadline:
			return
		}
	}
}

// watchConfigMaps creates a controller named name in m reconciling every
// ConfigMap.
func watchConfigMaps(t *testing.T, m manager.Manager, name string, r reconcile.Reconciler) {
	t.Helper()
	c, err := controller.New(name, m, controller.Options{Reconciler: r})
	require.NoError(t, err)
	_, err = c.Watch(source.KindGVK(m.GetCache(), configMapGVK, &handler.EnqueueRequestForObject{}))
	require.NoError(t, err)
}

func TestAControllerIsStartedStoppedAndRestartedUnderTheSameName(t *testing.T) {
	k8s := startCluster(t)
	m, err := manager.New(k8s.cfg, manager.Options{})
	require.NoError(t, err)
	r := newReconciles()
	watchConfigMaps(t, m, "configmaps", r)
	start(t, m)

	k8s.createConfigMap(t, "while-started")
	r.waitFor(t, cm("while-started"))

	require.NoError(t, m.StopController("configmaps"))
	assert.Empty(t, m.GetCache().ActiveInformers(), "a stopped controller releases its informers")
	k8s.createConfigMap(t, "while-stopped")
	r.assertNoneWithin(t, quietPeriod, cm("while-stopped"))

	require.NoError(t, m.StartController("configmaps"))
	r.waitFor(t, cm("while-stopped"))
	assert.Equal(t, []schema.GroupVersionResource{configMaps}, m.GetCache().ActiveInformers())

	require.NoError(t, m.RemoveController("configmaps"))
	assert.Empty(t, m.GetCache().ActiveInformers())
	replacement := newReconciles()
	watchConfigMaps(t, m, "configmaps", replacement)
	replacement.waitFor(t, cm("while-stopped"))
}

func TestASecondManagerReconcilesNothingUntilTheFirstReleasesItsLease(t *testing.T) {
	k8s := startCluster(t)
	k8s.create(t, namespaces, "", "leader-election")
	leaderManager := func(r reconcile.Reconciler) manager.Manager {
		lease, renew, retry := 2*time.Second, 1500*time.Millisecond, 200*time.Millisecond
		m, err := manager.New(k8s.cfg, manager.Options{
			LeaderElection:                true,
			LeaderElectionID:              "test-lock",
			LeaderElectionNamespace:       "leader-election",
			LeaderElectionReleaseOnCancel: true,
			LeaseDuration:                 &lease, RenewDeadline: &renew, RetryPeriod: &retry,
		})
		require.NoError(t, err)
		watchConfigMaps(t, m, "configmaps", r)
		return m
	}
	firstReconciles, secondReconciles := newReconciles(), newReconciles()
	first, second := leaderManager(firstReconciles), leaderManager(secondReconciles)
	stopFirst := start(t, first)
	select {
	case <-first.Elected():
	case <-time.After(waitTimeout):
		t.Fatal("the first manager was never elected")
	}
	start(t, second)

	k8s.createConfigMap(t, "first-leads")
	firstReconciles.waitFor(t, cm("first-leads"))
	secondReconciles.assertNoneWithin(t, 3*time.Second)
	select {
	case <-second.Elected():
		t.Fatal("the second manager was elected while the first held the lease")
	default:
	}

	require.NoError(t, stopFirst())
	secondReconciles.waitFor(t, cm("first-leads"))
}

// slowReconciler signals when a reconcile begins, then takes duration to
// finish regardless of its context.
type slowReconciler struct {
	duration time.Duration
	began    chan struct{}
	finished atomic.Bool
}

func (r *slowReconciler) Reconcile(context.Context, reconcile.Request) (reconcile.Result, error) {
	select {
	case r.began <- struct{}{}:
	default:
	}
	time.Sleep(r.duration)
	r.finished.Store(true)
	return reconcile.Result{}, nil
}

func TestGracefulShutdownLetsTheInFlightReconcileFinishWithinTheTimeout(t *testing.T) {
	k8s := startCluster(t)
	grace := 5 * time.Second
	m, err := manager.New(k8s.cfg, manager.Options{GracefulShutdownTimeout: &grace})
	require.NoError(t, err)
	r := &slowReconciler{duration: 500 * time.Millisecond, began: make(chan struct{}, 1)}
	watchConfigMaps(t, m, "configmaps", r)
	stop := start(t, m)
	k8s.createConfigMap(t, "in-flight")
	select {
	case <-r.began:
	case <-time.After(waitTimeout):
		t.Fatal("no reconcile began")
	}

	begin := time.Now()
	err = stop()

	require.NoError(t, err)
	assert.True(t, r.finished.Load(), "Start returns after the in-flight reconcile finished")
	assert.Less(t, time.Since(begin), grace)
	assert.Empty(t, m.GetCache().ActiveInformers(), "a stopped manager releases every informer")
}

func TestGracefulShutdownGivesUpOnAReconcileThatOutlivesTheTimeout(t *testing.T) {
	k8s := startCluster(t)
	grace := 300 * time.Millisecond
	m, err := manager.New(k8s.cfg, manager.Options{GracefulShutdownTimeout: &grace})
	require.NoError(t, err)
	r := &slowReconciler{duration: 3 * time.Second, began: make(chan struct{}, 1)}
	watchConfigMaps(t, m, "configmaps", r)
	stop := start(t, m)
	k8s.createConfigMap(t, "stuck")
	select {
	case <-r.began:
	case <-time.After(waitTimeout):
		t.Fatal("no reconcile began")
	}

	begin := time.Now()
	err = stop()

	require.True(t, errors.Is(err, context.DeadlineExceeded), "got %v", err)
	assert.Less(t, time.Since(begin), 2*time.Second)
	assert.False(t, r.finished.Load())
}
