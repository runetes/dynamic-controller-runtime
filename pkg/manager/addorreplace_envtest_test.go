// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

// AddOrReplace on a live manager (docs/testing.md, "Replacing a controller"):
// the same name starts as an Add and then swaps as a ReplaceController, with
// real controllers watching a real API server. As in the other replace tests an
// event of the overlap window may go to the controller being replaced, so what
// is asserted is what settles.

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/runetes/dynamic-controller-runtime/internal/concurrencytest"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
)

func TestAddOrReplaceStartsAControllerOfAFreeNameThenSwapsItForAnotherOfTheSameName(t *testing.T) {
	k8s, m, stop, baseline := warmedUp(t, manager.Options{})
	out := make(chan tagged, 1000)
	k8s.createConfigMap(t, "before")

	// Free name: an Add, the controller reconciles the existing object.
	first := unmanaged(t, m, "swapped", controller.Options{Reconciler: taggedReconciler("first", out)}, configMapGVK)
	require.NoError(t, m.AddOrReplace(first))
	waitForTagged(t, out, "first", cm("before"))
	assert.ErrorContains(t, m.Add(first), "already exists", "the name is taken")
	require.Eventually(t, func() bool { return len(informerInfos(m)) == 1 }, waitTimeout, 20*time.Millisecond)
	collect(out, quietPeriod)

	// Existing name: a ReplaceController, with its guarantees.
	second := unmanaged(t, m, "swapped", controller.Options{Reconciler: taggedReconciler("second", out)}, configMapGVK, secretGVK)
	require.NoError(t, m.AddOrReplace(second))
	waitForTagged(t, out, "second", cm("before"))
	k8s.createConfigMap(t, "after")
	waitForTagged(t, out, "second", cm("after"))
	collect(out, quietPeriod)
	k8s.createConfigMap(t, "settled")
	waitForTagged(t, out, "second", cm("settled"))
	got := collect(out, quietPeriod)
	assert.Zero(t, count(got, "first", cm("settled")), "the old controller reconciles nothing once replaced")
	assert.Equal(t, sortedInfos(info(configMaps, 1), info(secrets, 1)), informerInfos(m), "the replacement watches both, once each")

	// Not reconciling everything again: the replacement skips what the old
	// one received.
	third := unmanaged(t, m, "swapped", controller.Options{Reconciler: taggedReconciler("third", out)}, configMapGVK)
	require.NoError(t, m.AddOrReplace(third, manager.WithReconcileAll(false)))
	k8s.createConfigMap(t, "last")
	waitForTagged(t, out, "third", cm("last"))
	got = collect(out, quietPeriod)
	assert.Zero(t, count(got, "third", cm("before")), "WithReconcileAll(false) skips the objects the old controller received")

	require.NoError(t, m.RemoveController("swapped"))
	assert.Empty(t, m.GetCache().Informers(), "the informers return to the baseline")
	require.NoError(t, stop())
	concurrencytest.NoLeak(t, baseline)
}
