// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package builder_test

// Informers per GVK on a running manager (docs/testing.md, "Informers per
// GVK"), read through the cache's Informers: each kind a controller watches
// has one running, synced informer held by as many watches as use it.
// Starting a controller is asynchronous, so its informers are awaited; a
// Watch on a running controller returns once synced, and Unwatch,
// StopController and RemoveController return once the watches they release
// are gone and any informer left without a watch stopped, so those are
// checked as soon as the call returns.

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/runetes/dynamic-controller-runtime/pkg/builder"
	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

// assertInformers fails t unless c runs exactly one synced informer per kind
// of want, held by want's number of watches, and ActiveInformers agrees.
func assertInformers(t assert.TestingT, c cache.Cache, want watches) {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	expected := make([]cache.InformerInfo, 0, len(want))
	gvrs := make([]schema.GroupVersionResource, 0, len(want))
	for gvk, n := range want {
		expected = append(expected, cache.InformerInfo{GVR: resourceOf[gvk], Watches: n, Synced: true})
		gvrs = append(gvrs, resourceOf[gvk])
	}
	assert.ElementsMatch(t, expected, c.Informers(), "informers")
	assert.ElementsMatch(t, gvrs, c.ActiveInformers(), "active informers")
}

// awaitInformers fails t unless c reaches the informers assertInformers
// checks within waitTimeout.
func awaitInformers(t *testing.T, c cache.Cache, want watches) {
	t.Helper()
	assert.EventuallyWithT(t, func(collect *assert.CollectT) { assertInformers(collect, c, want) }, waitTimeout, 10*time.Millisecond)
}

func TestEachForOwnsAndWatchesKindHasASyncedInformerOnceTheControllerStarted(t *testing.T) {
	m, _, _ := startedManager(t)
	require.NoError(t, builder.ControllerManagedBy(m).Named("a").
		For(configMapGVK).
		Owns(secretGVK).
		Watches(serviceAccountGVK, &handler.EnqueueRequestForObject{}).
		Watches(serviceGVK, &handler.EnqueueRequestForObject{}).
		Complete(newDeliveries().reconciler("a")))

	awaitInformers(t, m.GetCache(), watches{configMapGVK: 1, secretGVK: 1, serviceAccountGVK: 1, serviceGVK: 1})

	require.NoError(t, m.StopController("a"))
	assertInformers(t, m.GetCache(), watches{})
}

func TestWatchesAddedToALiveControllerStartTheirInformersAndRemovingOneStopsOnlyItsOwn(t *testing.T) {
	m, cluster, _ := startedManager(t)
	d := newDeliveries()
	a, err := builder.ControllerManagedBy(m).Named("a").
		For(configMapGVK).
		Build(d.reconciler("a"))
	require.NoError(t, err)
	awaitInformers(t, m.GetCache(), watches{configMapGVK: 1})

	owned, err := a.Watch(source.Kind(m.GetCache(), metadataOf(serviceAccountGVK),
		handler.EnqueueRequestForOwner(m.GetScheme(), m.GetRESTMapper(), &corev1.ConfigMap{}, handler.OnlyControllerOwner())))
	require.NoError(t, err)
	assertInformers(t, m.GetCache(), watches{configMapGVK: 1, serviceAccountGVK: 1})
	secrets, err := a.Watch(source.Kind(m.GetCache(), metadataOf(secretGVK), &handler.EnqueueRequestForObject{}))
	require.NoError(t, err)
	services, err := a.Watch(source.Kind(m.GetCache(), metadataOf(serviceGVK), &handler.EnqueueRequestForObject{}))
	require.NoError(t, err)
	assertInformers(t, m.GetCache(), watches{configMapGVK: 1, serviceAccountGVK: 1, secretGVK: 1, serviceGVK: 1})

	require.NoError(t, a.Unwatch(secrets))
	assertInformers(t, m.GetCache(), watches{configMapGVK: 1, serviceAccountGVK: 1, serviceGVK: 1})
	cluster.createOwned(t, "sa-1", "owner-1")
	cluster.create(t, configMapGVK, "cm-1")
	d.await(t, to("a", "owner-1"), to("a", "cm-1")) // the controller and its other watches keep running

	require.NoError(t, a.Unwatch(owned))
	assertInformers(t, m.GetCache(), watches{configMapGVK: 1, serviceGVK: 1})
	require.NoError(t, a.Unwatch(services))
	assertInformers(t, m.GetCache(), watches{configMapGVK: 1})
	cluster.create(t, configMapGVK, "cm-2")
	d.await(t, to("a", "cm-2"))
}

func TestAKindSharedByTwoControllersKeepsItsInformerUntilBothAreGone(t *testing.T) {
	m, cluster, _ := startedManager(t)
	d := newDeliveries()
	require.NoError(t, builder.ControllerManagedBy(m).Named("a").
		WithOptions(oneWorker).
		For(configMapGVK).
		Watches(secretGVK, &handler.EnqueueRequestForObject{}).
		Complete(d.reconciler("a")))
	require.NoError(t, builder.ControllerManagedBy(m).Named("b").
		For(secretGVK).
		Complete(d.reconciler("b")))
	awaitInformers(t, m.GetCache(), watches{configMapGVK: 1, secretGVK: 2})

	require.NoError(t, m.StopController("a"))
	assertInformers(t, m.GetCache(), watches{secretGVK: 1})
	cluster.create(t, secretGVK, "secret-1")
	d.await(t, to("b", "secret-1")) // b's watch still delivers

	require.NoError(t, m.StartController("a"))
	awaitInformers(t, m.GetCache(), watches{configMapGVK: 1, secretGVK: 2})
	d.await(t, to("a", "secret-1")) // the initial list of a's restarted watch

	require.NoError(t, m.RemoveController("a"))
	assertInformers(t, m.GetCache(), watches{secretGVK: 1})
	cluster.create(t, secretGVK, "secret-2")
	d.await(t, to("b", "secret-2"))

	require.NoError(t, m.RemoveController("b"))
	assertInformers(t, m.GetCache(), watches{})
}
