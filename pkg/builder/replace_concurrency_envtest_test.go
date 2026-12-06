// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package builder_test

// Replacing controllers on a running manager (docs/testing.md, "Concurrency"):
// goroutines replace controllers through Builder.Replace while others build,
// stop, start and remove the same names and others write the objects they
// watch. Run with -race.

import (
	"context"
	"fmt"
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
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
)

// isLostReplace reports the errors of a Replace that raced with a
// RemoveController or never had a controller to replace.
func isLostReplace(err error) bool {
	return err != nil && (isUnknownName(err) || strings.Contains(err.Error(), "was removed or the manager stopped"))
}

// replaceController replaces the controller name with one watching a random
// set of kinds, reconciling every existing object again or not.
func replaceController(t *testing.T, m manager.Manager, name string, counts *reconcileCounts, rnd *rand.Rand, replaced *atomic.Int32) {
	b := builder.ControllerManagedBy(m).Named(name).For(churnedKinds[rnd.IntN(len(churnedKinds))])
	if rnd.IntN(2) == 0 {
		b = b.Owns(serviceAccountGVK)
	}
	if rnd.IntN(2) == 0 {
		b = b.Watches(secretGVK, &handler.EnqueueRequestForObject{})
	}
	err := b.Replace(counts.reconciler(name), manager.WithReconcileAll(rnd.IntN(2) == 0))
	if isLostReplace(err) {
		return
	}
	if assert.NoError(t, err, "Replace %s", name) {
		replaced.Add(1)
	}
}

func TestControllersReplacedConcurrentlyWhileEventsFlowAndOthersChurnLeaveNoInformerNorGoroutine(t *testing.T) {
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

	// The shared names are built, stopped, started, removed and replaced by
	// every goroutine; steady is only ever replaced, so that most replaces
	// find a running controller.
	const steady = "steady"
	names := []string{"churn-a", "churn-b", "churn-c"}
	require.NoError(t, builder.ControllerManagedBy(m).Named(steady).For(configMapGVK).Complete(counts.reconciler(steady)))
	built := &builtControllers{handles: map[controller.Controller][]controller.WatchHandle{}}
	ops := &churnOps{}
	var replacesOfSteady, replacesOfShared atomic.Int32
	ctx, cancel := context.WithTimeout(t.Context(), churnFor)
	defer cancel()
	var wg sync.WaitGroup
	for g := range 3 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 20))
			for ctx.Err() == nil {
				churnObject(t, cluster, rnd, ops)
				pause(rnd)
			}
		})
	}
	for g := range 3 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 21))
			for ctx.Err() == nil {
				replaceController(t, m, steady, counts, rnd, &replacesOfSteady)
				pause(rnd)
			}
		})
	}
	for g := range 4 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 22))
			for ctx.Err() == nil {
				replaceController(t, m, names[rnd.IntN(len(names))], counts, rnd, &replacesOfShared)
				pause(rnd)
			}
		})
	}
	for g := range 6 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 23))
			for ctx.Err() == nil {
				churnController(t, m, names[rnd.IntN(len(names))], built, counts, rnd, ops)
				pause(rnd)
			}
		})
	}
	concurrencytest.Join(t, &wg, churnDeadline)
	t.Logf("churn: %s, replaces of %s=%d, of shared names=%d", ops, steady, replacesOfSteady.Load(), replacesOfShared.Load())
	assert.Positive(t, replacesOfSteady.Load(), "no replace of the steady controller succeeded")
	assert.Positive(t, replacesOfShared.Load(), "no replace of a churned name succeeded")
	assert.Positive(t, counts.snapshot()[steady], "the steady controller and its replacements reconciled nothing")

	// The steady controller still works after its replacements: the last one
	// reconciles an object created now, whatever kinds it watches.
	before := counts.snapshot()[steady]
	require.NoError(t, builder.ControllerManagedBy(m).Named(steady).WithOptions(oneWorker).For(configMapGVK).
		Replace(counts.reconciler(steady), manager.WithReconcileAll(false)))
	cluster.create(t, configMapGVK, fmt.Sprintf("after-%d", time.Now().UnixNano()))
	assert.EventuallyWithT(t, func(collect *assert.CollectT) {
		assert.Greater(collect, counts.snapshot()[steady], before, "the last replacement reconciled nothing")
	}, waitTimeout, 10*time.Millisecond)

	for _, name := range append(names, steady) {
		if err := m.RemoveController(name); !isUnknownName(err) {
			require.NoError(t, err, "RemoveController %s", name)
		}
	}
	assert.Empty(t, c.Informers(), "informers left once every controller is removed")
	concurrencytest.NoLeak(t, baseline)
	gone := counts.snapshot()
	time.Sleep(quietPeriod / 4)
	cluster.create(t, configMapGVK, "after-removal")
	time.Sleep(quietPeriod / 4)
	assert.Equal(t, gone, counts.snapshot(), "removed controllers reconciled after their removal")
}
