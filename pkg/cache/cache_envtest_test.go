// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package cache

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/runetes/dynamic-controller-runtime/internal/testenv"
)

const eventTimeout = 10 * time.Second

// recorder is an event handler that reports the name of every added object.
type recorder struct{ added chan string }

func newRecorder() *recorder { return &recorder{added: make(chan string, 100)} }

func (r *recorder) handler() toolscache.ResourceEventHandler {
	return toolscache.ResourceEventHandlerFuncs{AddFunc: func(obj any) {
		if m, err := meta.Accessor(obj); err == nil {
			r.added <- m.GetName()
		}
	}}
}

// waitFor fails t unless name is added within eventTimeout; other names are skipped.
func (r *recorder) waitFor(t *testing.T, name string) {
	t.Helper()
	deadline := time.After(eventTimeout)
	for {
		select {
		case got := <-r.added:
			if got == name {
				return
			}
		case <-deadline:
			t.Fatalf("no add event for %q within %s", name, eventTimeout)
		}
	}
}

// quietPeriod is how long a released handler is watched for a late event,
// after a later sentinel event has already reached the kept handler.
const quietPeriod = 500 * time.Millisecond

// assertNotAddedWithin fails t if an add event for one of names reaches r
// within d; events for other names, created before the release, are skipped.
// It blocks for d, so a delivery lagging behind the kept handler's is caught
// instead of racing a non-blocking read.
func (r *recorder) assertNotAddedWithin(t *testing.T, d time.Duration, names ...string) {
	t.Helper()
	deadline := time.After(d)
	for {
		select {
		case got := <-r.added:
			if slices.Contains(names, got) {
				t.Errorf("released handler still received an add event for %q", got)
			}
		case <-deadline:
			return
		}
	}
}

type cluster struct {
	cache  *informerCache
	client dynamic.Interface
}

func startCluster(t *testing.T) cluster {
	t.Helper()
	cfg := testenv.Start(t)
	c, err := New(cfg, Options{})
	require.NoError(t, err)
	return cluster{cache: c.(*informerCache), client: dynamic.NewForConfigOrDie(cfg)}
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

func (c cluster) createLabelledConfigMap(t *testing.T, name, color string) {
	t.Helper()
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name": name, "namespace": metav1.NamespaceDefault,
			"labels": map[string]any{"color": color},
		},
	}}
	_, err := c.client.Resource(configMaps).Namespace(metav1.NamespaceDefault).Create(t.Context(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
}

func TestTheSelectorIsAppliedByTheAPIServerAndEachInformerStopsWithItsLastWatch(t *testing.T) {
	c := startCluster(t)
	c.createLabelledConfigMap(t, "red-before", "red")
	c.createLabelledConfigMap(t, "blue-before", "blue")
	red, blue := newRecorder(), newRecorder()
	redReg, err := c.cache.Acquire(t.Context(), configMaps, red.handler(), WithLabelSelector(mustSelector(t, "color=red")))
	require.NoError(t, err)
	blueReg, err := c.cache.Acquire(t.Context(), configMaps, blue.handler(), WithLabelSelector(mustSelector(t, "color=blue")))
	require.NoError(t, err)
	require.NotSame(t, redReg.shared, blueReg.shared)
	assert.Len(t, c.cache.ActiveInformers(), 2)

	c.createLabelledConfigMap(t, "red-after", "red")
	c.createLabelledConfigMap(t, "green-after", "green")
	c.createLabelledConfigMap(t, "blue-after", "blue")

	// Events reach a handler in order, so the last name seen ends each wait.
	assert.Equal(t, []string{"red-before", "red-after"},
		red.addedUntil(t, "red-after", "red-before", "blue-before", "green-after", "red-after", "blue-after"))
	assert.Equal(t, []string{"blue-before", "blue-after"},
		blue.addedUntil(t, "blue-after", "red-before", "blue-before", "green-after", "red-after", "blue-after"))
	red.assertNotAddedWithin(t, quietPeriod, "blue-before", "blue-after", "green-after")
	blue.assertNotAddedWithin(t, quietPeriod, "red-before", "red-after", "green-after")

	require.NoError(t, c.cache.Release(redReg))
	assert.True(t, redReg.shared.informer.IsStopped())
	assert.Equal(t, []InformerInfo{{GVR: configMaps, Selector: "color=blue", Watches: 1, Synced: true}}, c.cache.Informers())
	require.NoError(t, c.cache.Release(blueReg))
	assert.Empty(t, c.cache.ActiveInformers())
}

func TestReleasingOneWatchKeepsTheSharedInformerDeliveringToTheOther(t *testing.T) {
	c := startCluster(t)
	released, kept := newRecorder(), newRecorder()
	releasedReg, err := c.cache.Acquire(t.Context(), configMaps, released.handler())
	require.NoError(t, err)
	keptReg, err := c.cache.Acquire(t.Context(), configMaps, kept.handler())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.cache.Release(keptReg) })
	require.Same(t, releasedReg.shared, keptReg.shared, "both watches share one informer")

	c.createConfigMap(t, "before-release")
	released.waitFor(t, "before-release")
	kept.waitFor(t, "before-release")

	require.NoError(t, c.cache.Release(releasedReg))
	c.createConfigMap(t, "after-release")
	c.createConfigMap(t, "sentinel")

	kept.waitFor(t, "after-release")
	// The informer distributes events in order, so once the kept handler has
	// the sentinel, "after-release" was distributed to every listener still
	// registered; the released one must stay silent.
	kept.waitFor(t, "sentinel")
	released.assertNotAddedWithin(t, quietPeriod, "after-release", "sentinel")
	assert.Equal(t, []schema.GroupVersionResource{configMaps}, c.cache.ActiveInformers())
	assert.False(t, keptReg.shared.informer.IsStopped())
}

// addedUntil returns the names added before and including name, leaving out
// the ConfigMaps the API server creates itself: only mine are kept.
func (r *recorder) addedUntil(t *testing.T, name string, mine ...string) []string {
	t.Helper()
	var got []string
	deadline := time.After(eventTimeout)
	for {
		select {
		case n := <-r.added:
			if slices.Contains(mine, n) {
				got = append(got, n)
			}
			if n == name {
				return got
			}
		case <-deadline:
			t.Fatalf("no add event for %q within %s, got %v", name, eventTimeout, got)
		}
	}
}

func TestAHandlerSkippingWhatAPreviousOneReceivedGetsNoAddForExistingObjectsButOneForNewOnes(t *testing.T) {
	c := startCluster(t)
	c.createConfigMap(t, "existing")
	previous := newRecorder()
	prevReg, err := c.cache.Acquire(t.Context(), configMaps, previous.handler())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.cache.Release(prevReg) })
	previous.waitFor(t, "existing")

	next := newRecorder()
	nextReg, err := c.cache.Acquire(t.Context(), configMaps, next.handler(), SkipDeliveredTo(prevReg))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.cache.Release(nextReg) })
	require.Same(t, prevReg.shared, nextReg.shared, "the informer kept running")

	c.createConfigMap(t, "created-after")
	// Events reach a handler in order: the replay, if any, precedes this one.
	assert.Equal(t, []string{"created-after"}, next.addedUntil(t, "created-after", "existing", "created-after"))
}

func TestAHandlerWithoutTheSkipOptionGetsTheFullListOfARunningInformer(t *testing.T) {
	c := startCluster(t)
	c.createConfigMap(t, "existing")
	previous := newRecorder()
	prevReg, err := c.cache.Acquire(t.Context(), configMaps, previous.handler())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.cache.Release(prevReg) })
	previous.waitFor(t, "existing")

	next := newRecorder()
	nextReg, err := c.cache.Acquire(t.Context(), configMaps, next.handler())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.cache.Release(nextReg) })

	c.createConfigMap(t, "created-after")
	assert.Equal(t, []string{"existing", "created-after"}, next.addedUntil(t, "created-after", "existing", "created-after"))
}

func TestSkippingAPreviousHandlerOfAnInformerThatRestartedGetsTheFullList(t *testing.T) {
	c := startCluster(t)
	c.createConfigMap(t, "existing")
	prevReg, err := c.cache.Acquire(t.Context(), configMaps, newRecorder().handler())
	require.NoError(t, err)
	require.NoError(t, c.cache.Release(prevReg), "the informer stops with its last watch")

	next := newRecorder()
	nextReg, err := c.cache.Acquire(t.Context(), configMaps, next.handler(), SkipDeliveredTo(prevReg))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.cache.Release(nextReg) })

	c.createConfigMap(t, "created-after")
	assert.Equal(t, []string{"existing", "created-after"}, next.addedUntil(t, "created-after", "existing", "created-after"))
}

func TestReleasingTheLastWatchStopsAndRemovesTheInformer(t *testing.T) {
	c := startCluster(t)
	first, err := c.cache.Acquire(t.Context(), configMaps, newRecorder().handler())
	require.NoError(t, err)
	second, err := c.cache.Acquire(t.Context(), configMaps, newRecorder().handler())
	require.NoError(t, err)
	informer := first.shared.informer

	require.NoError(t, c.cache.Release(first))
	assert.False(t, informer.IsStopped(), "the second watch still holds the informer")

	require.NoError(t, c.cache.Release(second))
	assert.True(t, informer.IsStopped(), "Release of the last watch returns once the informer stopped")
	assert.Empty(t, c.cache.ActiveInformers())

	// A later Acquire starts a fresh informer, which delivers events again.
	again := newRecorder()
	reg, err := c.cache.Acquire(t.Context(), configMaps, again.handler())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.cache.Release(reg) })
	assert.NotSame(t, informer, reg.shared.informer)
	c.createConfigMap(t, "after-restart")
	again.waitFor(t, "after-restart")
}
