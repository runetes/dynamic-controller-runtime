// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

// A swap loses no event (docs/testing.md, "Replacing a controller"). The
// guarantee is eventual consistency: an event of the overlap window may be
// reconciled by the old controller, with the old parameters, so the tests
// assert "reconciled by the old or the new controller at least once, and by
// the new one once the swap settled", never "exactly once by the new one".

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/util/workqueue"

	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

func TestAnObjectCreatedBetweenPrepareAndTheStopOfTheOldControllerIsNeverLost(t *testing.T) {
	for _, reconcileAll := range []bool{true, false} {
		t.Run("reconcileAll="+map[bool]string{true: "true", false: "false"}[reconcileAll], func(t *testing.T) {
			k8s, m, out := runningWithOldController(t, "before")
			queued := make(chan reconcile.Request, 100)
			replacement := unmanaged(t, m, "swapped", controller.Options{
				Reconciler: taggedReconciler("new", out),
				NewQueue: func(name string, limiter workqueue.TypedRateLimiter[reconcile.Request]) workqueue.TypedRateLimitingInterface[reconcile.Request] {
					return newAddSignalQueue(name, limiter, queued)
				},
			}, configMapGVK)
			// The replacement is prepared, the old controller still runs with
			// its old parameters: the object may reach either.
			manager.OnReplacePrepared(t, func(string) {
				k8s.createConfigMap(t, "during")
				deadline := time.After(waitTimeout)
				for {
					select {
					case req := <-queued:
						if req == cm("during") {
							return
						}
					case <-deadline:
						t.Error("the replacement never queued the object created during the swap")
						return
					}
				}
			})

			require.NoError(t, m.ReplaceController("swapped", replacement, manager.WithReconcileAll(reconcileAll)))

			got := collect(out, 2*quietPeriod)
			assert.Positive(t, count(got, "old", cm("during"))+count(got, "new", cm("during")), "reconciled by neither: %v", got)
			assert.Positive(t, count(got, "new", cm("during")), "the new controller must reconcile it once the swap settled: %v", got)
			if reconcileAll {
				assert.Positive(t, count(got, "new", cm("before")), "got %v", got)
			} else {
				assert.Zero(t, count(got, "new", cm("before")), "got %v", got)
			}
		})
	}
}

// carriedOverFixture runs a manager whose "swapped" controller reconciles
// every ConfigMap as tag "old" and answers each with outcome. It blocks
// "inflight" on gate after signalling began (both nil when unused).
func carriedOverFixture(t *testing.T, outcome func(reconcile.Request) (reconcile.Result, error), gate <-chan struct{}, began chan<- struct{}) (cluster, manager.Manager, chan tagged) {
	t.Helper()
	k8s := startCluster(t)
	m, err := manager.New(k8s.cfg, manager.Options{})
	require.NoError(t, err)
	out := make(chan tagged, 1000)
	old, err := controller.New("swapped", m, controller.Options{
		// An hour of backoff: only a carry-over reconciles the request again.
		RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](time.Hour, time.Hour),
		Reconciler: reconcile.Func(func(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
			if req == cm("inflight") {
				began <- struct{}{}
				<-gate
			}
			out <- tagged{tag: "old", req: req}
			return outcome(req)
		}),
	})
	require.NoError(t, err)
	_, err = old.Watch(source.KindGVK(m.GetCache(), configMapGVK, &handler.EnqueueRequestForObject{}))
	require.NoError(t, err)
	start(t, m)
	collect(out, quietPeriod) // the cluster's own ConfigMaps settle
	return k8s, m, out
}

func TestRequestsInBackoffOrWaitingForARequeueAreCarriedToTheReplacement(t *testing.T) {
	for _, reconcileAll := range []bool{true, false} {
		t.Run("reconcileAll="+map[bool]string{true: "true", false: "false"}[reconcileAll], func(t *testing.T) {
			k8s, m, out := carriedOverFixture(t, func(req reconcile.Request) (reconcile.Result, error) {
				switch req {
				case cm("failing"):
					return reconcile.Result{}, errors.New("not yet")
				case cm("requeued"):
					return reconcile.Result{RequeueAfter: time.Hour}, nil
				case cm("requeued-now"):
					return reconcile.Result{Requeue: true}, nil
				}
				return reconcile.Result{}, nil
			}, nil, nil)
			k8s.createConfigMap(t, "failing")
			k8s.createConfigMap(t, "requeued")
			k8s.createConfigMap(t, "requeued-now")
			for _, n := range []string{"failing", "requeued", "requeued-now"} {
				waitForTagged(t, out, "old", cm(n))
			}
			collect(out, quietPeriod)

			require.NoError(t, m.ReplaceController("swapped",
				unmanaged(t, m, "swapped", controller.Options{Reconciler: taggedReconciler("new", out)}, configMapGVK),
				manager.WithReconcileAll(reconcileAll)))

			got := collect(out, 2*quietPeriod)
			for _, n := range []string{"failing", "requeued", "requeued-now"} {
				assert.Positive(t, count(got, "new", cm(n)), "%s was waiting for a retry and is lost: %v", n, got)
			}
		})
	}
}

func TestAReconcileInFlightWhenTheSwapStartsAndThatRetriesIsCarriedToTheReplacement(t *testing.T) {
	outcomes := map[string]reconcile.Result{
		"error":        {},
		"requeueAfter": {RequeueAfter: time.Hour},
		"requeue":      {Requeue: true},
	}
	for name, result := range outcomes {
		t.Run(name, func(t *testing.T) {
			gate, began := make(chan struct{}), make(chan struct{}, 1)
			k8s, m, out := carriedOverFixture(t, func(req reconcile.Request) (reconcile.Result, error) {
				if req != cm("inflight") {
					return reconcile.Result{}, nil
				}
				if name == "error" {
					return reconcile.Result{}, errors.New("not yet")
				}
				return result, nil
			}, gate, began)
			k8s.createConfigMap(t, "inflight")
			<-began
			// Release the reconcile once the old controller was told to stop.
			manager.OnStopControllerWaits(t, func(string) { close(gate) })

			require.NoError(t, m.ReplaceController("swapped",
				unmanaged(t, m, "swapped", controller.Options{Reconciler: taggedReconciler("new", out)}, configMapGVK),
				manager.WithReconcileAll(false)))

			got := collect(out, 2*quietPeriod)
			assert.Equal(t, 1, count(got, "old", cm("inflight")), "the old controller finished its reconcile: %v", got)
			assert.Positive(t, count(got, "new", cm("inflight")), "it asked to be reconciled again and the new controller never did: %v", got)
		})
	}
}
