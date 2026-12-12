// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package cache

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	metadatafake "k8s.io/client-go/metadata/fake"
	k8stesting "k8s.io/client-go/testing"
	toolscache "k8s.io/client-go/tools/cache"
)

var (
	configMaps = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	secrets    = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}
)

func fakeCache(t *testing.T) (*informerCache, *metadatafake.FakeMetadataClient) {
	t.Helper()
	client := metadatafake.NewSimpleMetadataClient(metadatafake.NewTestScheme())
	return newInformerCache(client, 0), client
}

func noopHandler() toolscache.ResourceEventHandler { return toolscache.ResourceEventHandlerFuncs{} }

func TestAcquireSharesOneInformerPerGVR(t *testing.T) {
	c, _ := fakeCache(t)

	first, err := c.Acquire(t.Context(), configMaps, noopHandler())
	require.NoError(t, err)
	second, err := c.Acquire(t.Context(), configMaps, noopHandler())
	require.NoError(t, err)
	other, err := c.Acquire(t.Context(), secrets, noopHandler())
	require.NoError(t, err)

	assert.Same(t, c.informers[informerKey{gvr: configMaps}].informer, first.shared.informer)
	assert.Same(t, first.shared, second.shared)
	assert.ElementsMatch(t, []schema.GroupVersionResource{configMaps, secrets}, c.ActiveInformers())
	for _, r := range []*Registration{first, second, other} {
		assert.True(t, r.HasSynced())
		require.NoError(t, c.Release(r))
	}
	assert.Empty(t, c.ActiveInformers())
}

func TestInformersReportEachRunningInformersWatchCountAndSyncState(t *testing.T) {
	c, _ := fakeCache(t)
	first, err := c.Acquire(t.Context(), configMaps, noopHandler())
	require.NoError(t, err)
	second, err := c.Acquire(t.Context(), configMaps, noopHandler())
	require.NoError(t, err)
	other, err := c.Acquire(t.Context(), secrets, noopHandler())
	require.NoError(t, err)

	assert.Equal(t, []InformerInfo{
		{GVR: configMaps, Watches: 2, Synced: true},
		{GVR: secrets, Watches: 1, Synced: true},
	}, c.Informers())

	require.NoError(t, c.Release(first))
	assert.Equal(t, []InformerInfo{
		{GVR: configMaps, Watches: 1, Synced: true},
		{GVR: secrets, Watches: 1, Synced: true},
	}, c.Informers(), "once one of two watches is released")

	require.NoError(t, c.Release(other))
	assert.Equal(t, []InformerInfo{{GVR: configMaps, Watches: 1, Synced: true}}, c.Informers(), "once the last secrets watch is released")
	require.NoError(t, c.Release(second))
	assert.Empty(t, c.Informers())
}

func TestInformersReportAnInformerThatHasNotListedYetAsNotSynced(t *testing.T) {
	c, client := fakeCache(t)
	unblock := make(chan struct{})
	t.Cleanup(func() { close(unblock) })
	client.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		<-unblock
		return true, &metav1.PartialObjectMetadataList{}, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	acquired := make(chan error, 1)
	go func() {
		_, err := c.Acquire(ctx, configMaps, noopHandler())
		acquired <- err
	}()

	assert.EventuallyWithT(t, func(collect *assert.CollectT) {
		assert.Equal(collect, []InformerInfo{{GVR: configMaps, Watches: 1, Synced: false}}, c.Informers())
	}, 5*time.Second, 10*time.Millisecond)
	cancel()
	assert.ErrorIs(t, <-acquired, context.Canceled)
	assert.Empty(t, c.Informers())
}

func TestReleaseTwiceIsANoOp(t *testing.T) {
	c, _ := fakeCache(t)
	kept, err := c.Acquire(t.Context(), configMaps, noopHandler())
	require.NoError(t, err)
	released, err := c.Acquire(t.Context(), configMaps, noopHandler())
	require.NoError(t, err)

	require.NoError(t, c.Release(released))
	require.NoError(t, c.Release(released))

	assert.Equal(t, []schema.GroupVersionResource{configMaps}, c.ActiveInformers(), "the second Release must not drop the other handle's reference")
	require.NoError(t, c.Release(kept))
	assert.Empty(t, c.ActiveInformers())
}

func TestReleaseRejectsARegistrationOfAnotherCache(t *testing.T) {
	c, _ := fakeCache(t)
	other, _ := fakeCache(t)
	r, err := other.Acquire(t.Context(), configMaps, noopHandler())
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Release(r) })

	assert.Error(t, c.Release(r))
	assert.Error(t, c.Release(nil))
}

func TestAcquireReleasesItsHandleWhenTheContextEndsBeforeTheInformerSyncs(t *testing.T) {
	c, client := fakeCache(t)
	unblock := make(chan struct{})
	t.Cleanup(func() { close(unblock) })
	client.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		<-unblock
		return true, &metav1.PartialObjectMetadataList{}, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	_, err := c.Acquire(ctx, configMaps, noopHandler())

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Empty(t, c.ActiveInformers())
}

// Run with -race: concurrent Acquire and Release on shared GVRs must leave
// no informer behind once every handle is released.
func TestConcurrentAcquireAndReleaseLeaveNoInformer(t *testing.T) {
	c, _ := fakeCache(t)
	var wg sync.WaitGroup
	for i := range 8 {
		gvr := []schema.GroupVersionResource{configMaps, secrets}[i%2]
		wg.Go(func() {
			for range 10 {
				r, err := c.Acquire(t.Context(), gvr, noopHandler())
				if !assert.NoError(t, err) {
					return
				}
				_ = c.ActiveInformers()
				for _, info := range c.Informers() {
					assert.Positive(t, info.Watches, "%s is listed with no watch", info.GVR)
				}
				assert.NoError(t, c.Release(r))
			}
		})
	}
	wg.Wait()

	assert.Empty(t, c.ActiveInformers())
	assert.Empty(t, c.Informers())
}
