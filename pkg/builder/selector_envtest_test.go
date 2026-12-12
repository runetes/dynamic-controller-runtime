// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package builder_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/dynamic"

	"github.com/runetes/dynamic-controller-runtime/pkg/builder"
	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

func selector(t *testing.T, s string) labels.Selector {
	t.Helper()
	sel, err := labels.Parse(s)
	require.NoError(t, err)
	return sel
}

// drain returns the requests reconciled within d.
func (r *reconciles) drain(d time.Duration) []reconcile.Request {
	var got []reconcile.Request
	deadline := time.After(d)
	for {
		select {
		case req := <-r.ch:
			got = append(got, req)
		case <-deadline:
			return got
		}
	}
}

// createColoured creates the ConfigMap name in the default namespace with the
// label color=colour.
func createColoured(t *testing.T, c dynamic.ResourceInterface, name, colour string) {
	t.Helper()
	obj := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap"}}
	obj.SetName(name)
	obj.SetLabels(map[string]string{"color": colour})
	_, err := c.Create(t.Context(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
}

func TestControllersWatchingOneKindUnderDifferentLabelSelectorsRunOneInformerEachAndSeeOnlyTheirObjects(t *testing.T) {
	m, cluster, _ := startedManager(t)
	configMapsIn := cluster.client.Resource(configMaps).Namespace(metav1.NamespaceDefault)
	red, blue := newReconciles(), newReconciles()
	require.NoError(t, builder.ControllerManagedBy(m).Named("red").
		For(configMapGVK, builder.WithLabelSelector(selector(t, "color=red"))).
		Complete(red))
	require.NoError(t, builder.ControllerManagedBy(m).Named("blue").
		Watches(configMapGVK, &handler.EnqueueRequestForObject{}, builder.WithLabelSelector(selector(t, "color=blue"))).
		Complete(blue))
	selectors := func() []string {
		var got []string
		for _, info := range m.GetCache().Informers() {
			got = append(got, info.Selector)
		}
		return got
	}
	assert.Eventually(t, func() bool {
		return len(m.GetCache().Informers()) == 2 && m.GetCache().Informers()[0].Synced && m.GetCache().Informers()[1].Synced
	}, waitTimeout, 10*time.Millisecond)
	assert.Equal(t, []string{"color=blue", "color=red"}, selectors())

	createColoured(t, configMapsIn, "red-one", "red")
	createColoured(t, configMapsIn, "green-one", "green")
	createColoured(t, configMapsIn, "blue-one", "blue")

	// Every object is created by now, so a few seconds hold every reconcile
	// of the objects each controller selects, and any of another colour.
	const settle = 3 * time.Second
	assert.Equal(t, []reconcile.Request{cm("red-one")}, red.drain(settle), "the red controller reconciles the red object only")
	assert.Equal(t, []reconcile.Request{cm("blue-one")}, blue.drain(settle), "the blue controller reconciles the blue object only")

	require.NoError(t, m.StopController("red"))
	assert.Equal(t, []cache.InformerInfo{{GVR: configMaps, Selector: "color=blue", Watches: 1, Synced: true}}, m.GetCache().Informers())
	require.NoError(t, m.StopController("blue"))
	assert.Empty(t, m.GetCache().ActiveInformers())
}
