// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package source_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/event"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/predicate"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

var (
	configMapGVK = schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
	configMaps   = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
)

// fakeCache records the watches a source acquires and releases. Acquire
// returns at once: the fake has no informer, so every handler is synced.
type fakeCache struct {
	mapper meta.RESTMapper

	mu       sync.Mutex
	handlers map[*cache.Registration]toolscache.ResourceEventHandler
	acquired []schema.GroupVersionResource
	// optionCounts is the number of options of each Acquire; the options are
	// opaque, so the cache's own tests check what they do.
	optionCounts []int
	released     int
	// block, when set, makes Acquire wait for ctx to end, as a cache does
	// for a resource the API server does not serve.
	block bool
}

func newFakeCache() *fakeCache {
	mapper := meta.NewDefaultRESTMapper(nil)
	mapper.Add(configMapGVK, meta.RESTScopeNamespace)
	return &fakeCache{mapper: mapper, handlers: map[*cache.Registration]toolscache.ResourceEventHandler{}}
}

func (c *fakeCache) Acquire(ctx context.Context, gvr schema.GroupVersionResource, h toolscache.ResourceEventHandler, opts ...cache.AcquireOption) (*cache.Registration, error) {
	if c.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	reg := &cache.Registration{}
	c.handlers[reg] = h
	c.acquired = append(c.acquired, gvr)
	c.optionCounts = append(c.optionCounts, len(opts))
	return reg, nil
}

func (c *fakeCache) Release(reg *cache.Registration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.handlers[reg]; ok {
		delete(c.handlers, reg)
		c.released++
	}
	return nil
}

func (c *fakeCache) ActiveInformers() []schema.GroupVersionResource { return nil }

func (c *fakeCache) Informers() []cache.InformerInfo { return nil }

func (c *fakeCache) RESTMapper() meta.RESTMapper { return c.mapper }

// add delivers obj to every handler currently registered.
func (c *fakeCache) add(obj any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, h := range c.handlers {
		h.OnAdd(obj, false)
	}
}

func (c *fakeCache) watching() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.handlers)
}

func configMap(name string) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name},
	}
}

func newQueue(t *testing.T) workqueue.TypedRateLimitingInterface[reconcile.Request] {
	t.Helper()
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	t.Cleanup(q.ShutDown)
	return q
}

func request(name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: name}}
}

// startSynced starts src and waits for it to sync, failing t on error.
func startSynced(t *testing.T, src source.SyncingSource, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	t.Helper()
	require.NoError(t, src.Start(t.Context(), q))
	require.NoError(t, src.WaitForSync(t.Context()))
}

func TestKindGVRAcquiresTheResourceAndEnqueuesItsEvents(t *testing.T) {
	c := newFakeCache()
	q := newQueue(t)
	src := source.KindGVR(c, configMaps, &handler.EnqueueRequestForObject{})

	startSynced(t, src, q)
	c.add(configMap("one"))

	assert.Equal(t, []schema.GroupVersionResource{configMaps}, c.acquired)
	got, _ := q.Get()
	assert.Equal(t, request("one"), got)
}

func TestAKindWithALabelSelectorPassesItToTheCacheAndOneWithoutDoesNot(t *testing.T) {
	sel, err := labels.Parse("color=red")
	require.NoError(t, err)
	selected := func(src source.SyncingSource) source.SyncingSource {
		got, err := source.WithLabelSelector(src, sel)
		require.NoError(t, err)
		return got
	}
	c := newFakeCache()
	q := newQueue(t)

	startSynced(t, selected(source.KindGVR(c, configMaps, &handler.EnqueueRequestForObject{})), q)
	startSynced(t, selected(source.KindGVK(c, configMapGVK, &handler.EnqueueRequestForObject{})), q)
	startSynced(t, source.KindGVR(c, configMaps, &handler.EnqueueRequestForObject{}), q)
	empty, err := source.WithLabelSelector(source.KindGVR(c, configMaps, &handler.EnqueueRequestForObject{}), labels.Everything())
	require.NoError(t, err)
	startSynced(t, empty, q)

	assert.Equal(t, []int{1, 1, 0, 0}, c.optionCounts, "the selector is an option of Acquire, an empty one is none")
}

func TestAKindSourceNamesItsLabelSelector(t *testing.T) {
	sel, err := labels.Parse("color=red")
	require.NoError(t, err)
	src, err := source.WithLabelSelector(source.KindGVR(newFakeCache(), configMaps, &handler.EnqueueRequestForObject{}), sel)
	require.NoError(t, err)

	assert.Contains(t, src.(fmt.Stringer).String(), "color=red")
}

func TestOnlyAKindSourceTakesALabelSelector(t *testing.T) {
	_, err := source.WithLabelSelector(source.Func(func(context.Context, workqueue.TypedRateLimitingInterface[reconcile.Request]) error { return nil }), labels.Everything())

	assert.Error(t, err)
}

func TestKindResolvesTheObjectGVKThroughTheCacheMapper(t *testing.T) {
	c := newFakeCache()
	src := source.Kind[client.Object](c, configMap(""), &handler.EnqueueRequestForObject{})

	startSynced(t, src, newQueue(t))

	assert.Equal(t, []schema.GroupVersionResource{configMaps}, c.acquired)
}

func TestKindGVKResolvesThroughTheCacheMapper(t *testing.T) {
	c := newFakeCache()
	src := source.KindGVK(c, configMapGVK, &handler.EnqueueRequestForObject{})

	startSynced(t, src, newQueue(t))

	assert.Equal(t, []schema.GroupVersionResource{configMaps}, c.acquired)
}

func TestKindOfPartialObjectMetadataHandsTypedEventsToItsHandler(t *testing.T) {
	c := newFakeCache()
	q := newQueue(t)
	h := &handler.TypedEnqueueRequestForObject[*metav1.PartialObjectMetadata]{}
	src := source.Kind(c, configMap(""), h)

	startSynced(t, src, q)
	c.add(configMap("typed"))

	got, _ := q.Get()
	assert.Equal(t, request("typed"), got)
}

func TestKindRejectsAnObjectTypeMetadataEventsCannotFill(t *testing.T) {
	pod := &corev1.Pod{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}}
	src := source.Kind(newFakeCache(), pod, &handler.TypedEnqueueRequestForObject[*corev1.Pod]{})

	err := src.Start(t.Context(), newQueue(t))

	require.ErrorContains(t, err, "*v1.PartialObjectMetadata")
}

func TestKindRejectsAnObjectWithoutKind(t *testing.T) {
	src := source.Kind[client.Object](newFakeCache(), &metav1.PartialObjectMetadata{}, &handler.EnqueueRequestForObject{})

	err := src.Start(t.Context(), newQueue(t))

	require.ErrorContains(t, err, "GroupVersionKind")
}

func TestKindAppliesItsPredicatesBeforeTheHandler(t *testing.T) {
	c := newFakeCache()
	q := newQueue(t)
	onlyKept := predicate.NewPredicateFuncs(func(o client.Object) bool { return o.GetName() == "kept" })
	src := source.KindGVR(c, configMaps, &handler.EnqueueRequestForObject{}, onlyKept)

	startSynced(t, src, q)
	c.add(configMap("dropped"))
	c.add(configMap("kept"))

	assert.Equal(t, 1, q.Len())
	got, _ := q.Get()
	assert.Equal(t, request("kept"), got)
}

func TestKindDeliversATombstoneAsADeleteWithUnknownState(t *testing.T) {
	c := newFakeCache()
	var got event.DeleteEvent
	h := handler.Funcs{DeleteFunc: func(_ context.Context, e event.DeleteEvent, _ workqueue.TypedRateLimitingInterface[reconcile.Request]) {
		got = e
	}}
	src := source.KindGVR(c, configMaps, h)
	startSynced(t, src, newQueue(t))

	c.mu.Lock()
	for _, eh := range c.handlers {
		eh.OnDelete(toolscache.DeletedFinalStateUnknown{Key: "default/gone", Obj: configMap("gone")})
	}
	c.mu.Unlock()

	assert.True(t, got.DeleteStateUnknown)
	assert.Equal(t, "gone", got.Object.GetName())
}

func TestStopReleasesTheWatchAndStopsDelivering(t *testing.T) {
	c := newFakeCache()
	q := newQueue(t)
	src := source.KindGVR(c, configMaps, &handler.EnqueueRequestForObject{})
	startSynced(t, src, q)

	require.NoError(t, src.(source.StoppableSource).Stop())
	c.add(configMap("after-stop"))

	assert.Equal(t, 1, c.released)
	assert.Equal(t, 0, q.Len())
	require.NoError(t, src.(source.StoppableSource).Stop(), "a second Stop is a no-op")
}

func TestTheStartContextEndingReleasesTheWatch(t *testing.T) {
	c := newFakeCache()
	ctx, cancel := context.WithCancel(t.Context())
	src := source.KindGVR(c, configMaps, &handler.EnqueueRequestForObject{})
	require.NoError(t, src.Start(ctx, newQueue(t)))
	require.NoError(t, src.WaitForSync(t.Context()))

	cancel()

	require.Eventually(t, func() bool { return c.watching() == 0 }, 5*time.Second, 10*time.Millisecond)
}

func TestStopBeforeStartIsANoOp(t *testing.T) {
	src := source.KindGVR(newFakeCache(), configMaps, &handler.EnqueueRequestForObject{})

	require.NoError(t, src.(source.StoppableSource).Stop())
}

func TestStartTwiceWhileRunningFails(t *testing.T) {
	src := source.KindGVR(newFakeCache(), configMaps, &handler.EnqueueRequestForObject{})
	q := newQueue(t)
	require.NoError(t, src.Start(t.Context(), q))

	require.ErrorContains(t, src.Start(t.Context(), q), "already running")
}

func TestAStoppedKindStartsAgainAndDeliversAgain(t *testing.T) {
	c := newFakeCache()
	q := newQueue(t)
	src := source.KindGVR(c, configMaps, &handler.EnqueueRequestForObject{})
	startSynced(t, src, q)
	require.NoError(t, src.(source.StoppableSource).Stop())

	startSynced(t, src, q)
	c.add(configMap("restarted"))

	assert.Equal(t, 1, c.watching())
	got, _ := q.Get()
	assert.Equal(t, request("restarted"), got)
}

func TestWaitForSyncReportsATimeoutAndGivesUp(t *testing.T) {
	c := newFakeCache()
	c.block = true
	src := source.KindGVR(c, configMaps, &handler.EnqueueRequestForObject{})
	require.NoError(t, src.Start(t.Context(), newQueue(t)))

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := src.WaitForSync(ctx)

	require.ErrorContains(t, err, "timed out waiting for cache to be synced")
	require.NoError(t, src.(source.StoppableSource).Stop(), "Stop returns once the abandoned start has ended")
}

func TestFuncSourceRunsWithTheGivenQueue(t *testing.T) {
	q := newQueue(t)
	src := source.Func(func(_ context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
		q.Add(request("from-func"))
		return nil
	})

	require.NoError(t, src.Start(t.Context(), q))

	got, _ := q.Get()
	assert.Equal(t, request("from-func"), got)
}

func TestFuncSourceReturnsItsError(t *testing.T) {
	boom := errors.New("boom")
	src := source.Func(func(context.Context, workqueue.TypedRateLimitingInterface[reconcile.Request]) error { return boom })

	require.ErrorIs(t, src.Start(t.Context(), newQueue(t)), boom)
}
