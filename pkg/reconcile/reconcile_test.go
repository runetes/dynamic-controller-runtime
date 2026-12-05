// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package reconcile_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/types"

	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

func TestFuncReconcilesThroughTheFunction(t *testing.T) {
	want := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "a"}}
	var got reconcile.Request
	var r reconcile.Reconciler = reconcile.Func(func(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
		got = req
		return reconcile.Result{RequeueAfter: time.Second}, nil
	})

	res, err := r.Reconcile(context.Background(), want)

	assert.NoError(t, err)
	assert.Equal(t, reconcile.Result{RequeueAfter: time.Second}, res)
	assert.Equal(t, want, got)
}

func TestTypedFuncTakesAnyComparableRequest(t *testing.T) {
	var r reconcile.TypedReconciler[string] = reconcile.TypedFunc[string](func(_ context.Context, key string) (reconcile.Result, error) {
		return reconcile.Result{}, errors.New(key)
	})

	_, err := r.Reconcile(context.Background(), "key")

	assert.EqualError(t, err, "key")
}

func TestResultIsZero(t *testing.T) {
	var nilResult *reconcile.Result
	assert.True(t, nilResult.IsZero())
	assert.True(t, (&reconcile.Result{}).IsZero())
	assert.False(t, (&reconcile.Result{RequeueAfter: time.Second}).IsZero())
	assert.False(t, (&reconcile.Result{Requeue: true}).IsZero())
}

func TestTerminalErrorIsRecognisedThroughWrapping(t *testing.T) {
	cause := errors.New("bad spec")
	err := fmt.Errorf("reconciling: %w", reconcile.TerminalError(cause))

	assert.ErrorIs(t, err, reconcile.TerminalError(nil), "any terminal error matches the sentinel form")
	assert.ErrorIs(t, err, cause)
	assert.EqualError(t, err, "reconciling: terminal error: bad spec")
	assert.NotErrorIs(t, cause, reconcile.TerminalError(nil))
}

func TestTerminalErrorWithoutCause(t *testing.T) {
	err := reconcile.TerminalError(nil)

	assert.EqualError(t, err, "nil terminal error")
	assert.Nil(t, errors.Unwrap(err))
}
