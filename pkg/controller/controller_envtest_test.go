// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package controller_test

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/runetes/dynamic-controller-runtime/internal/testenv"
	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

var (
	configMaps   = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	configMapGVK = schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
)

// quietPeriod is how long a removed watch is watched for a late reconcile,
// after a later sentinel has already been reconciled through the kept watch.
const quietPeriod = 500 * time.Millisecond

// taggedBy enqueues each object under the namespace tag, so a reconcile
// names the watch that caused it.
func taggedBy(tag string) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: tag, Name: o.GetName()}}}
	})
}

// reconciles records every reconciled request. Its methods run on the test
// goroutine only; seen keeps every request read off the channel, so a wait
// for one request never hides another.
type reconciles struct {
	ch   chan reconcile.Request
	seen []reconcile.Request
}

func newReconciles() *reconciles { return &reconciles{ch: make(chan reconcile.Request, 100)} }

func (r *reconciles) Reconcile(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
	r.ch <- req
	return reconcile.Result{}, nil
}

// waitFor fails t unless every one of wants is reconciled within
// waitTimeout, in any order.
func (r *reconciles) waitFor(t *testing.T, wants ...reconcile.Request) {
	t.Helper()
	missing := map[reconcile.Request]bool{}
	for _, w := range wants {
		missing[w] = true
	}
	deadline := time.After(waitTimeout)
	for len(missing) > 0 {
		select {
		case got := <-r.ch:
			r.seen = append(r.seen, got)
			delete(missing, got)
		case <-deadline:
			t.Fatalf("no reconcile of %v within %s", slices.Collect(maps.Keys(missing)), waitTimeout)
		}
	}
}

// assertNoneWithin waits d, then fails t if one of unwanted was ever
// reconciled, including while an earlier waitFor was reading.
func (r *reconciles) assertNoneWithin(t *testing.T, d time.Duration, unwanted ...reconcile.Request) {
	t.Helper()
	deadline := time.After(d)
	for waiting := true; waiting; {
		select {
		case got := <-r.ch:
			r.seen = append(r.seen, got)
		case <-deadline:
			waiting = false
		}
	}
	for _, u := range unwanted {
		if slices.Contains(r.seen, u) {
			t.Errorf("reconciled %v after its watch was removed", u)
		}
	}
}

func tagged(tag, name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: tag, Name: name}}
}

type cluster struct {
	cache  cache.Cache
	client dynamic.Interface
}

func startCluster(t *testing.T) cluster {
	t.Helper()
	cfg := testenv.Start(t)
	c, err := cache.New(cfg, cache.Options{})
	require.NoError(t, err)
	return cluster{cache: c, client: dynamic.NewForConfigOrDie(cfg)}
}

func (c cluster) createConfigMap(t *testing.T, name string) {
	t.Helper()
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": name, "namespace": metav1.NamespaceDefault},
	}}
	_, err := c.client.Resource(configMaps).Namespace(metav1.NamespaceDefault).Create(t.Context(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
}

func TestAWatchAddedToARunningControllerAndRemovedStopsReconcilingWhileTheOtherKeepsWorking(t *testing.T) {
	k8s := startCluster(t)
	r := newReconciles()
	c := newController(t, controller.Options{Reconciler: r})
	_, err := c.Watch(source.KindGVK(k8s.cache, configMapGVK, taggedBy("kept")))
	require.NoError(t, err)
	stop := run(t, c)

	removed, err := c.Watch(source.KindGVR(k8s.cache, configMaps, taggedBy("removed")))
	require.NoError(t, err)
	k8s.createConfigMap(t, "before-unwatch")
	r.waitFor(t, tagged("removed", "before-unwatch"), tagged("kept", "before-unwatch"))

	require.NoError(t, c.Unwatch(removed))
	assert.Equal(t, []schema.GroupVersionResource{configMaps}, k8s.cache.ActiveInformers(),
		"the kept watch still holds the shared informer")
	k8s.createConfigMap(t, "after-unwatch")
	k8s.createConfigMap(t, "sentinel")

	r.waitFor(t, tagged("kept", "after-unwatch"), tagged("kept", "sentinel"))
	r.assertNoneWithin(t, quietPeriod, tagged("removed", "after-unwatch"), tagged("removed", "sentinel"))

	require.NoError(t, stop())
	assert.Empty(t, k8s.cache.ActiveInformers(), "a stopped controller releases its watches")
}
