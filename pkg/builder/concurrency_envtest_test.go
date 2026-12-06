// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package builder_test

// Concurrency on a running manager (docs/testing.md, "Concurrency"): many
// goroutines build controllers, add and remove watches on them, and stop,
// start and remove them by name, while others create, update and delete the
// objects they watch. Run with -race. The churn lasts churnFor; churnDeadline
// bounds it with the calls still in flight, far below the -timeout of a
// stress run, and a deadlock fails with every goroutine's stack.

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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/runetes/dynamic-controller-runtime/internal/concurrencytest"
	"github.com/runetes/dynamic-controller-runtime/pkg/builder"
	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

const (
	churnFor      = 3 * time.Second
	churnDeadline = 60 * time.Second
)

// churnedKinds are the kinds the churn watches and writes.
var churnedKinds = []schema.GroupVersionKind{configMapGVK, secretGVK, serviceAccountGVK}

// reconcileCounts counts the reconciles of the controllers built under each
// name, across the controllers that name had.
type reconcileCounts struct {
	mu     sync.Mutex
	counts map[string]int
}

func (c *reconcileCounts) reconciler(name string) reconcile.Reconciler {
	return reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.counts[name]++
		return reconcile.Result{}, nil
	})
}

func (c *reconcileCounts) snapshot() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int, len(c.counts))
	for k, v := range c.counts {
		out[k] = v
	}
	return out
}

// builtControllers are the controllers the churn built, with the handles of
// the watches it added to them.
type builtControllers struct {
	mu      sync.Mutex
	ctrls   []controller.Controller
	handles map[controller.Controller][]controller.WatchHandle
}

func (b *builtControllers) add(c controller.Controller) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ctrls = append(b.ctrls, c)
}

func (b *builtControllers) pick(rnd *rand.Rand) controller.Controller {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.ctrls) == 0 {
		return nil
	}
	return b.ctrls[rnd.IntN(len(b.ctrls))]
}

func (b *builtControllers) watched(c controller.Controller, h controller.WatchHandle) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handles[c] = append(b.handles[c], h)
}

func (b *builtControllers) takeHandle(c controller.Controller, rnd *rand.Rand) (controller.WatchHandle, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	hs := b.handles[c]
	if len(hs) == 0 {
		return controller.WatchHandle{}, false
	}
	i := rnd.IntN(len(hs))
	h := hs[i]
	b.handles[c] = append(hs[:i], hs[i+1:]...)
	return h, true
}

// churnOps counts the calls of the churn that succeeded, so that the test
// shows the churn did each kind of change.
type churnOps struct {
	builds, watches, unwatches, stops, starts, removes, writes atomic.Int32
}

func (o *churnOps) String() string {
	return fmt.Sprintf("builds=%d watches=%d unwatches=%d stops=%d starts=%d removes=%d writes=%d",
		o.builds.Load(), o.watches.Load(), o.unwatches.Load(), o.stops.Load(), o.starts.Load(), o.removes.Load(), o.writes.Load())
}

// seenInformers records every resource the cache had an informer for while
// the churn ran, so that the test shows each churned kind was watched.
type seenInformers struct {
	mu   sync.Mutex
	gvrs map[schema.GroupVersionResource]bool
}

func (s *seenInformers) record(c cache.Cache) {
	infos := c.Informers()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, info := range infos {
		s.gvrs[info.GVR] = true
	}
}

func (s *seenInformers) saw(gvr schema.GroupVersionResource) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gvrs[gvr]
}

// isUnknownName reports the error of a by-name call on a name the manager
// does not hold: never built, or removed by another goroutine.
func isUnknownName(err error) bool {
	return err != nil && strings.Contains(err.Error(), "no controller named")
}

// pause lets the asynchronous starts of controllers and informers interleave
// with the next call.
func pause(rnd *rand.Rand) { time.Sleep(time.Duration(rnd.IntN(3000)) * time.Microsecond) }

// churnObject creates, updates or deletes one object of a small pool of names
// per kind, so that the writers collide. The only errors accepted are those
// collisions: the object already exists on create, or is gone on patch and
// delete. A merge patch without a resourceVersion and a delete without
// preconditions never conflict.
func churnObject(t *testing.T, cluster objects, rnd *rand.Rand, ops *churnOps) {
	gvk := churnedKinds[rnd.IntN(len(churnedKinds))]
	name := fmt.Sprintf("churn-%d", rnd.IntN(6))
	res := cluster.client.Resource(resourceOf[gvk]).Namespace(metav1.NamespaceDefault)
	var (
		err       error
		collision func(error) bool
	)
	switch rnd.IntN(3) {
	case 0:
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(gvk)
		obj.SetName(name)
		_, err = res.Create(t.Context(), obj, metav1.CreateOptions{})
		collision = apierrors.IsAlreadyExists
	case 1:
		patch := fmt.Sprintf(`{"metadata":{"labels":{"churn":"%d"}}}`, rnd.IntN(1000))
		_, err = res.Patch(t.Context(), name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
		collision = apierrors.IsNotFound
	case 2:
		err = res.Delete(t.Context(), name, metav1.DeleteOptions{})
		collision = apierrors.IsNotFound
	}
	switch {
	case err == nil:
		ops.writes.Add(1)
	case collision(err):
	default:
		assert.NoError(t, err, "write %s %s", gvk.Kind, name)
	}
}

// churnController makes one change to the controllers of m: build one under
// name, add or remove a watch on one built so far, or stop, start or remove
// name.
func churnController(t *testing.T, m manager.Manager, name string, built *builtControllers, counts *reconcileCounts, rnd *rand.Rand, ops *churnOps) {
	switch rnd.IntN(6) {
	case 0:
		b := builder.ControllerManagedBy(m).Named(name).For(churnedKinds[rnd.IntN(len(churnedKinds))])
		if rnd.IntN(2) == 0 {
			b = b.Owns(serviceAccountGVK)
		}
		if rnd.IntN(2) == 0 {
			b = b.Watches(secretGVK, &handler.EnqueueRequestForObject{})
		}
		ctrl, err := b.Build(counts.reconciler(name))
		if err != nil {
			assert.ErrorContains(t, err, "already exists")
			return
		}
		built.add(ctrl)
		ops.builds.Add(1)
	case 1:
		if ctrl := built.pick(rnd); ctrl != nil {
			gvk := churnedKinds[rnd.IntN(len(churnedKinds))]
			h, err := ctrl.Watch(source.Kind(m.GetCache(), metadataOf(gvk), &handler.EnqueueRequestForObject{}))
			if assert.NoError(t, err, "Watch %s", gvk.Kind) {
				built.watched(ctrl, h)
				ops.watches.Add(1)
			}
		}
	case 2:
		if ctrl := built.pick(rnd); ctrl != nil {
			if h, ok := built.takeHandle(ctrl, rnd); ok && assert.NoError(t, ctrl.Unwatch(h), "Unwatch") {
				ops.unwatches.Add(1)
			}
		}
	case 3:
		if err := m.StopController(name); !isUnknownName(err) && assert.NoError(t, err, "StopController %s", name) {
			ops.stops.Add(1)
		}
	case 4:
		if err := m.StartController(name); !isUnknownName(err) && assert.NoError(t, err, "StartController %s", name) {
			ops.starts.Add(1)
		}
	case 5:
		if err := m.RemoveController(name); !isUnknownName(err) && assert.NoError(t, err, "RemoveController %s", name) {
			ops.removes.Add(1)
		}
	}
}

func TestControllersAndWatchesChurnedConcurrentlyWhileObjectsChangeLeaveNoInformerNorGoroutine(t *testing.T) {
	m, _, _ := startedManager(t)
	c := m.GetCache()
	// The writers' client is not throttled: at client-go's default 5 QPS the
	// writes, not the controllers, would set the pace of the churn.
	unthrottled := rest.CopyConfig(m.GetConfig())
	unthrottled.QPS = -1
	cluster := objects{client: dynamic.NewForConfigOrDie(unthrottled)}
	counts := &reconcileCounts{counts: map[string]int{}}
	// The HTTP/2 connections to the API server are pooled by their transport
	// and outlive the requests and watches that opened them; open them before
	// the baseline, so that only the goroutines the churn starts are checked.
	cluster.create(t, configMapGVK, "warm-up")
	require.NoError(t, builder.ControllerManagedBy(m).Named("warm-up").For(configMapGVK).Complete(counts.reconciler("warm-up")))
	awaitInformers(t, c, watches{configMapGVK: 1})
	require.NoError(t, m.RemoveController("warm-up"))
	baseline := concurrencytest.Baseline()

	names := []string{"churn-a", "churn-b", "churn-c", "churn-d", "churn-e"}
	built := &builtControllers{handles: map[controller.Controller][]controller.WatchHandle{}}
	ops := &churnOps{}
	seen := &seenInformers{gvrs: map[schema.GroupVersionResource]bool{}}
	ctx, cancel := context.WithTimeout(t.Context(), churnFor)
	defer cancel()
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 10))
			for ctx.Err() == nil {
				churnObject(t, cluster, rnd, ops)
				pause(rnd)
			}
		})
	}
	for g := range 12 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 11))
			for ctx.Err() == nil {
				churnController(t, m, names[rnd.IntN(len(names))], built, counts, rnd, ops)
				seen.record(c)
				pause(rnd)
			}
		})
	}
	concurrencytest.Join(t, &wg, churnDeadline)
	t.Logf("churn: %s", ops)

	for _, name := range names {
		if err := m.RemoveController(name); !isUnknownName(err) {
			require.NoError(t, err, "RemoveController %s", name)
		}
	}
	assert.Empty(t, c.Informers(), "informers left once every controller is removed")
	concurrencytest.NoLeak(t, baseline)
	// Every controller so far is removed, the warm-up one included.
	removed := counts.snapshot()
	for _, n := range []int32{ops.builds.Load(), ops.watches.Load(), ops.unwatches.Load(), ops.stops.Load(), ops.starts.Load(), ops.removes.Load(), ops.writes.Load()} {
		assert.Positive(t, n, "a kind of change never happened: %s", ops)
	}
	for _, gvk := range churnedKinds {
		assert.True(t, seen.saw(resourceOf[gvk]), "the churn never had an informer for %s", gvk.Kind)
	}
	churned := 0
	for _, name := range names {
		churned += removed[name]
	}
	assert.Positive(t, churned, "no churned controller reconciled anything")

	// A controller built after the churn still reconciles, and none of the
	// removed ones is called again.
	require.NoError(t, builder.ControllerManagedBy(m).Named("probe").WithOptions(oneWorker).For(configMapGVK).Complete(counts.reconciler("probe")))
	awaitInformers(t, c, watches{configMapGVK: 1})
	cluster.create(t, configMapGVK, "probe-object")
	assert.EventuallyWithT(t, func(collect *assert.CollectT) {
		assert.Positive(collect, counts.snapshot()["probe"], "the probe reconciled nothing")
	}, waitTimeout, 10*time.Millisecond)
	after := counts.snapshot()
	delete(after, "probe")
	assert.Equal(t, removed, after, "removed controllers reconciled after their removal")
}
