// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package cache

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func mustSelector(t *testing.T, s string) labels.Selector {
	t.Helper()
	sel, err := labels.Parse(s)
	require.NoError(t, err)
	return sel
}

func TestTwoSelectorsOnOneResourceRunTwoInformersEachStoppedWithItsLastWatch(t *testing.T) {
	c, _ := fakeCache(t)
	red := WithLabelSelector(mustSelector(t, "color=red"))
	blue := WithLabelSelector(mustSelector(t, "color=blue"))

	redOne, err := c.Acquire(t.Context(), configMaps, noopHandler(), red)
	require.NoError(t, err)
	redTwo, err := c.Acquire(t.Context(), configMaps, noopHandler(), WithLabelSelector(mustSelector(t, "color=red")))
	require.NoError(t, err)
	blueOne, err := c.Acquire(t.Context(), configMaps, noopHandler(), blue)
	require.NoError(t, err)
	everything, err := c.Acquire(t.Context(), configMaps, noopHandler())
	require.NoError(t, err)

	assert.Same(t, redOne.shared, redTwo.shared, "the same selector shares an informer")
	assert.NotSame(t, redOne.shared, blueOne.shared)
	assert.NotSame(t, redOne.shared, everything.shared, "no selector is an informer of its own")
	assert.Equal(t, "color=red", redOne.Selector())
	assert.Empty(t, everything.Selector())
	assert.Equal(t, []InformerInfo{
		{GVR: configMaps, Selector: "", Watches: 1, Synced: true},
		{GVR: configMaps, Selector: "color=blue", Watches: 1, Synced: true},
		{GVR: configMaps, Selector: "color=red", Watches: 2, Synced: true},
	}, c.Informers())
	assert.Equal(t, []schema.GroupVersionResource{configMaps, configMaps, configMaps}, c.ActiveInformers(),
		"one entry per running informer")

	require.NoError(t, c.Release(redOne))
	assert.Len(t, c.Informers(), 3, "the second red watch still holds its informer")
	require.NoError(t, c.Release(redTwo))
	assert.Equal(t, []InformerInfo{
		{GVR: configMaps, Selector: "", Watches: 1, Synced: true},
		{GVR: configMaps, Selector: "color=blue", Watches: 1, Synced: true},
	}, c.Informers())
	require.NoError(t, c.Release(blueOne))
	require.NoError(t, c.Release(everything))
	assert.Empty(t, c.ActiveInformers())
}

func TestAnEmptyOrNilSelectorIsNoSelector(t *testing.T) {
	c, _ := fakeCache(t)
	plain, err := c.Acquire(t.Context(), configMaps, noopHandler())
	require.NoError(t, err)
	empty, err := c.Acquire(t.Context(), configMaps, noopHandler(), WithLabelSelector(labels.Everything()))
	require.NoError(t, err)
	nilSel, err := c.Acquire(t.Context(), configMaps, noopHandler(), WithLabelSelector(nil))
	require.NoError(t, err)

	assert.Same(t, plain.shared, empty.shared)
	assert.Same(t, plain.shared, nilSel.shared)
	assert.Len(t, c.Informers(), 1)
}
