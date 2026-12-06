// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package builder_test

// Builder.AddOrReplace on a running manager (docs/testing.md, "Concurrency"):
// goroutines register controllers under shared names through AddOrReplace
// while others remove them and others write the objects they watch. No call
// fails on the race between adding and replacing; a call that lost to a
// RemoveController says so. Run with -race.

import (
	"context"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/runetes/dynamic-controller-runtime/internal/concurrencytest"
	"github.com/runetes/dynamic-controller-runtime/pkg/builder"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
)

// addOrReplaceController registers, under name, a controller watching a random
// set of kinds. Only a lost race with RemoveController may fail.
func addOrReplaceController(t *testing.T, m manager.Manager, name string, counts *reconcileCounts, rnd *rand.Rand, done *atomic.Int32, lost *atomic.Int32) {
	b := builder.ControllerManagedBy(m).Named(name).For(churnedKinds[rnd.IntN(len(churnedKinds))])
	if rnd.IntN(2) == 0 {
		b = b.Owns(serviceAccountGVK)
	}
	if rnd.IntN(2) == 0 {
		b = b.Watches(secretGVK, &handler.EnqueueRequestForObject{})
	}
	err := b.AddOrReplace(counts.reconciler(name), manager.WithReconcileAll(rnd.IntN(2) == 0))
	switch {
	case err == nil:
		done.Add(1)
	case strings.Contains(err.Error(), "was removed or the manager stopped while it was replaced"):
		lost.Add(1)
	default:
		assert.NoError(t, err, "AddOrReplace %s", name)
	}
}

func TestControllersAddedOrReplacedConcurrentlyWhileEventsFlowAndOthersRemoveThemLeaveNoInformerNorGoroutine(t *testing.T) {
	m, _, _ := startedManager(t)
	c := m.GetCache()
	unthrottled := rest.CopyConfig(m.GetConfig())
	unthrottled.QPS = -1
	cluster := objects{client: dynamic.NewForConfigOrDie(unthrottled)}
	counts := &reconcileCounts{counts: map[string]int{}}
	// As in the churn test: open the pooled connections before the baseline.
	cluster.create(t, configMapGVK, "warm-up")
	require.NoError(t, builder.ControllerManagedBy(m).Named("warm-up").For(configMapGVK).Complete(counts.reconciler("warm-up")))
	awaitInformers(t, c, watches{configMapGVK: 1})
	require.NoError(t, m.RemoveController("warm-up"))
	baseline := concurrencytest.Baseline()
	require.Empty(t, c.Informers())

	// Nothing registers these names first: whichever AddOrReplace comes
	// first adds, the others replace.
	names := []string{"aor-a", "aor-b", "aor-c", "aor-d"}
	var registered, lost atomic.Int32
	ctx, cancel := context.WithTimeout(t.Context(), churnFor)
	defer cancel()
	var wg sync.WaitGroup
	for g := range 3 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 30))
			for ctx.Err() == nil {
				churnObject(t, cluster, rnd, &churnOps{})
				pause(rnd)
			}
		})
	}
	for g := range 8 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 31))
			for ctx.Err() == nil {
				name := names[rnd.IntN(len(names))]
				if g%2 == 0 {
					name = names[0] // half of the callers fight for one name
				}
				addOrReplaceController(t, m, name, counts, rnd, &registered, &lost)
				pause(rnd)
			}
		})
	}
	for g := range 2 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 32))
			for ctx.Err() == nil {
				err := m.RemoveController(names[rnd.IntN(len(names))])
				assert.True(t, err == nil || isUnknownName(err), "RemoveController: %v", err)
				pause(rnd)
				pause(rnd)
			}
		})
	}
	concurrencytest.Join(t, &wg, churnDeadline)
	t.Logf("AddOrReplace succeeded %d times, %d lost to a RemoveController", registered.Load(), lost.Load())
	assert.Positive(t, registered.Load(), "no AddOrReplace succeeded")

	// With the removers gone every name takes a last call and reconciles
	// what is created now.
	for _, name := range names {
		before := counts.snapshot()[name]
		require.NoError(t, builder.ControllerManagedBy(m).Named(name).WithOptions(oneWorker).For(configMapGVK).
			AddOrReplace(counts.reconciler(name)), name)
		cluster.create(t, configMapGVK, "after-"+name)
		assert.EventuallyWithT(t, func(collect *assert.CollectT) {
			assert.Greater(collect, counts.snapshot()[name], before, "the last controller of %s reconciled nothing", name)
		}, waitTimeout, 10*time.Millisecond)
		assert.ErrorContains(t, builder.ControllerManagedBy(m).Named(name).For(configMapGVK).Complete(noop{}), "already exists", "the name is taken")
	}

	for _, name := range names {
		require.NoError(t, m.RemoveController(name), name)
	}
	assert.Empty(t, c.Informers(), "informers left once every controller is removed")
	concurrencytest.NoLeak(t, baseline)
}
