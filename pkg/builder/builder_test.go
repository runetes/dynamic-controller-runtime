// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package builder_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"

	"github.com/runetes/dynamic-controller-runtime/pkg/builder"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

var configMapGVK = schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}

// newManager returns a manager that is never started: Build only registers
// the controller, so no API server is needed.
func newManager(t *testing.T) manager.Manager {
	t.Helper()
	m, err := manager.New(&rest.Config{Host: "https://127.0.0.1:1"}, manager.Options{})
	require.NoError(t, err)
	return m
}

type noop struct{}

func (noop) Reconcile(context.Context, reconcile.Request) (reconcile.Result, error) {
	return reconcile.Result{}, nil
}

// assertRegistered fails t unless m has a controller under name.
func assertRegistered(t *testing.T, m manager.Manager, name string) {
	t.Helper()
	assert.NoError(t, m.StopController(name), "no controller named %q", name)
}

// assertNotRegistered fails t if m has a controller under name.
func assertNotRegistered(t *testing.T, m manager.Manager, name string) {
	t.Helper()
	assert.ErrorContains(t, m.StopController(name), "no controller named")
}

func configMapObject() *metav1.PartialObjectMetadata {
	o := &metav1.PartialObjectMetadata{}
	o.SetGroupVersionKind(configMapGVK)
	return o
}

func TestTheControllerIsNamedAfterTheLowercaseForKind(t *testing.T) {
	for what, forObject := range map[string]any{
		"a GVK":                        configMapGVK,
		"an object with its TypeMeta":  configMapObject(),
		"a typed object of the scheme": &corev1.ConfigMap{},
	} {
		t.Run(what, func(t *testing.T) {
			m := newManager(t)

			require.NoError(t, builder.ControllerManagedBy(m).For(forObject).Complete(noop{}))

			assertRegistered(t, m, "configmap")
		})
	}
}

func TestNamedOverridesTheDefaultName(t *testing.T) {
	m := newManager(t)

	c, err := builder.ControllerManagedBy(m).Named("mine").For(configMapGVK).Build(noop{})

	require.NoError(t, err)
	require.NotNil(t, c)
	assertRegistered(t, m, "mine")
	assertNotRegistered(t, m, "configmap")
}

func TestAFailedBuildLeavesNoControllerBehind(t *testing.T) {
	m := newManager(t)

	err := builder.ControllerManagedBy(m).Named("mine").For(configMapGVK).
		Watches(&metav1.PartialObjectMetadata{}, &handler.EnqueueRequestForObject{}).Complete(noop{})

	require.ErrorContains(t, err, "no kind")
	assertNotRegistered(t, m, "mine")
}

func TestBuildFails(t *testing.T) {
	failures := map[string]struct {
		build func(*builder.Builder) error
		want  string
	}{
		"without For or Named": {
			func(b *builder.Builder) error {
				return b.WatchesRawSource(source.Func(startNothing)).Complete(noop{})
			}, "one of For() or Named() must be called"},
		"when For is called twice": {
			func(b *builder.Builder) error { return b.For(configMapGVK).For(configMapGVK).Complete(noop{}) },
			"For(...) should only be called once"},
		"on Owns without For": {
			func(b *builder.Builder) error { return b.Named("x").Owns(configMapGVK).Complete(noop{}) },
			"Owns() can only be used together with For()"},
		"without watches": {
			func(b *builder.Builder) error { return b.Named("x").Complete(noop{}) },
			"there are no watches configured"},
		"on a For that is neither an object nor a GVK": {
			func(b *builder.Builder) error { return b.For("configmaps").Complete(noop{}) },
			"neither a client.Object nor a schema.GroupVersionKind"},
		"on a GVK without kind": {
			func(b *builder.Builder) error { return b.For(schema.GroupVersionKind{Version: "v1"}).Complete(noop{}) },
			"no kind"},
		"on a typed object the scheme does not know": {
			func(b *builder.Builder) error { return b.For(&unknownKind{}).Complete(noop{}) },
			"unknownKind"},
		"on a nil reconciler": {
			func(b *builder.Builder) error { return b.For(configMapGVK).Complete(nil) },
			"must provide a non-nil Reconciler"},
		"on a reconciler in both WithOptions and Complete": {
			func(b *builder.Builder) error {
				return b.For(configMapGVK).WithOptions(controller.Options{Reconciler: noop{}}).Complete(noop{})
			}, "reconciler was set via WithOptions() and via Build() or Complete()"},
	}
	for what, f := range failures {
		t.Run(what, func(t *testing.T) {
			require.ErrorContains(t, f.build(builder.ControllerManagedBy(newManager(t))), f.want)
		})
	}
}

func startNothing(context.Context, workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	return nil
}

// unknownKind is a typed object no scheme registers.
type unknownKind struct{ corev1.ConfigMap }

func TestTypedBuilderForNeedsReconcileRequest(t *testing.T) {
	m := newManager(t)

	err := builder.TypedControllerManagedBy[string](m).For(configMapGVK).Complete(
		reconcile.TypedFunc[string](func(context.Context, string) (reconcile.Result, error) { return reconcile.Result{}, nil }))

	require.ErrorContains(t, err, "can only be used with reconcile.Request")
}

func TestTypedBuilderTakesRawSourcesOfItsRequestType(t *testing.T) {
	m := newManager(t)

	err := builder.TypedControllerManagedBy[string](m).Named("strings").
		WatchesRawSource(source.TypedFunc[string](func(context.Context, workqueue.TypedRateLimitingInterface[string]) error { return nil })).
		Complete(reconcile.TypedFunc[string](func(context.Context, string) (reconcile.Result, error) { return reconcile.Result{}, nil }))

	require.NoError(t, err)
	assertRegistered(t, m, "strings")
}

func TestReplaceFailsWithoutAControllerOfThatNameAndAddsNone(t *testing.T) {
	m := newManager(t)

	err := builder.ControllerManagedBy(m).For(configMapGVK).Replace(noop{})

	require.ErrorContains(t, err, "no controller named")
	assertNotRegistered(t, m, "configmap")
}

func TestAReplaceThatFailsToBuildLeavesTheOldControllerRegistered(t *testing.T) {
	m := newManager(t)
	require.NoError(t, builder.ControllerManagedBy(m).For(configMapGVK).Complete(noop{}))

	err := builder.ControllerManagedBy(m).For(configMapGVK).Owns("configmaps").Replace(noop{})

	require.ErrorContains(t, err, "neither a client.Object nor a schema.GroupVersionKind")
	assertRegistered(t, m, "configmap")
}

func TestReplaceTakesTheNameOfNamedAndTheValidationOfBuild(t *testing.T) {
	m := newManager(t)
	require.NoError(t, builder.ControllerManagedBy(m).Named("mine").For(configMapGVK).Complete(noop{}))

	assert.ErrorContains(t, builder.ControllerManagedBy(m).Named("mine").Replace(noop{}), "there are no watches configured")
	assert.ErrorContains(t, builder.ControllerManagedBy(m).Named("mine").For(configMapGVK).Replace(nil), "non-nil Reconciler")
	assert.NoError(t, builder.ControllerManagedBy(m).Named("mine").For(secretGVK).Replace(noop{}))
	assertRegistered(t, m, "mine")
}

func TestAddOrReplaceAddsWhenNoControllerHasTheNameAndReplacesWhenOneDoes(t *testing.T) {
	m := newManager(t)

	require.NoError(t, builder.ControllerManagedBy(m).For(configMapGVK).AddOrReplace(noop{}))
	assertRegistered(t, m, "configmap")

	require.NoError(t, builder.ControllerManagedBy(m).For(configMapGVK).AddOrReplace(noop{}), "a second call replaces")
	require.NoError(t, builder.ControllerManagedBy(m).For(secretGVK).Named("configmap").AddOrReplace(noop{}, manager.WithReconcileAll(false)))
	assertRegistered(t, m, "configmap")
	assertNotRegistered(t, m, "secret")
}

func TestAddOrReplaceTakesTheValidationOfBuildAndAFailedOneChangesNothing(t *testing.T) {
	m := newManager(t)

	assert.ErrorContains(t, builder.ControllerManagedBy(m).Named("mine").AddOrReplace(noop{}), "there are no watches configured")
	assert.ErrorContains(t, builder.ControllerManagedBy(m).Named("mine").For(configMapGVK).AddOrReplace(nil), "non-nil Reconciler")
	assertNotRegistered(t, m, "mine")

	require.NoError(t, builder.ControllerManagedBy(m).For(configMapGVK).Complete(noop{}))
	err := builder.ControllerManagedBy(m).For(configMapGVK).Owns("configmaps").AddOrReplace(noop{})
	require.ErrorContains(t, err, "neither a client.Object nor a schema.GroupVersionKind")
	assertRegistered(t, m, "configmap")
}

func TestTheNameStaysUniquePerManager(t *testing.T) {
	m := newManager(t)
	require.NoError(t, builder.ControllerManagedBy(m).For(configMapGVK).Complete(noop{}))

	c, err := builder.ControllerManagedBy(m).For(configMapGVK).Build(noop{})

	require.ErrorContains(t, err, "already exists")
	assert.Nil(t, c)
}
