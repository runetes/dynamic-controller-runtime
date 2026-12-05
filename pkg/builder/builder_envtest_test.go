// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package builder_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/runetes/dynamic-controller-runtime/internal/testenv"
	"github.com/runetes/dynamic-controller-runtime/pkg/builder"
	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/predicate"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

const (
	waitTimeout = 10 * time.Second
	// quietPeriod is how long a test watches for a reconcile that must not come.
	quietPeriod = time.Second
)

var configMaps = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

type configMapClient struct{ dynamic.ResourceInterface }

// create creates the ConfigMap name in the default namespace, owned by the
// given owner references, and returns its UID.
func (c configMapClient) create(t *testing.T, name string, owners ...metav1.OwnerReference) types.UID {
	t.Helper()
	obj := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap"}}
	obj.SetName(name)
	obj.SetOwnerReferences(owners)
	created, err := c.Create(t.Context(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
	return created.GetUID()
}

// touch changes a label of the ConfigMap name, so that its watchers get an
// update.
func (c configMapClient) touch(t *testing.T, name string) {
	t.Helper()
	patch := fmt.Sprintf(`{"metadata":{"labels":{"touched":"%d"}}}`, time.Now().UnixNano())
	_, err := c.Patch(t.Context(), name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	require.NoError(t, err)
}

func ownerRef(name string, uid types.UID, controller bool) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: name, UID: uid, Controller: &controller}
}

func cm(name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: metav1.NamespaceDefault, Name: name}}
}

// reconciles records reconciled requests; its wait methods run on the test
// goroutine only.
type reconciles struct{ ch chan reconcile.Request }

func newReconciles() *reconciles { return &reconciles{ch: make(chan reconcile.Request, 100)} }

func (r *reconciles) Reconcile(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
	r.ch <- req
	return reconcile.Result{}, nil
}

// waitFor fails t unless want is reconciled within waitTimeout; other
// requests are skipped.
func (r *reconciles) waitFor(t *testing.T, want reconcile.Request) {
	t.Helper()
	deadline := time.After(waitTimeout)
	for {
		select {
		case got := <-r.ch:
			if got == want {
				return
			}
		case <-deadline:
			t.Fatalf("no reconcile of %v within %s", want, waitTimeout)
		}
	}
}

// assertNoneWithin fails t if unwanted is reconciled within d; other requests
// are skipped.
func (r *reconciles) assertNoneWithin(t *testing.T, d time.Duration, unwanted reconcile.Request) {
	t.Helper()
	deadline := time.After(d)
	for {
		select {
		case got := <-r.ch:
			if got == unwanted {
				t.Errorf("unexpected reconcile of %v", got)
			}
		case <-deadline:
			return
		}
	}
}

// start runs m until the test ends.
func start(t *testing.T, m manager.Manager) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(waitTimeout):
			t.Error(errors.New("Start did not return after its context ended"))
		}
	})
}

func TestForAndOwnsReconcileTheOwnerOfAChangedObjectAndRestartByName(t *testing.T) {
	cfg := testenv.Start(t)
	configMapsIn := configMapClient{dynamic.NewForConfigOrDie(cfg).Resource(configMaps).Namespace(metav1.NamespaceDefault)}
	ownerUID := configMapsIn.create(t, "owner")
	configMapsIn.create(t, "owned", ownerRef("owner", ownerUID, true))
	configMapsIn.create(t, "shared", ownerRef("owner", ownerUID, false))
	m, err := manager.New(cfg, manager.Options{})
	require.NoError(t, err)
	r, everyOwner := newReconciles(), newReconciles()
	require.NoError(t, builder.ControllerManagedBy(m).
		For(configMapGVK).
		Owns(configMapObject()).
		Complete(r))
	require.NoError(t, builder.ControllerManagedBy(m).Named("every-owner").
		For(configMapGVK, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool { return o.GetName() != "owner" }))).
		Owns(configMapGVK, builder.MatchEveryOwner).
		Complete(everyOwner))
	start(t, m)
	r.waitFor(t, cm("owner"))
	everyOwner.waitFor(t, cm("owner"))
	r.assertNoneWithin(t, quietPeriod, reconcile.Request{}) // let the initial list settle

	configMapsIn.touch(t, "owned")
	r.waitFor(t, cm("owner"))
	everyOwner.waitFor(t, cm("owner"))
	everyOwner.assertNoneWithin(t, quietPeriod, reconcile.Request{}) // drop what the initial list left

	configMapsIn.touch(t, "shared")
	everyOwner.waitFor(t, cm("owner"))
	r.assertNoneWithin(t, quietPeriod, cm("owner")) // Owns follows the controller reference only

	require.NoError(t, m.StopController("configmap"))
	configMapsIn.touch(t, "owned")
	r.assertNoneWithin(t, quietPeriod, cm("owner"))

	require.NoError(t, m.StartController("configmap"))
	r.waitFor(t, cm("owner"))
	r.assertNoneWithin(t, quietPeriod, reconcile.Request{})
	configMapsIn.touch(t, "owned")
	r.waitFor(t, cm("owner"))
}
