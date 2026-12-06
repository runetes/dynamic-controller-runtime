// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

// ReplaceController on a live manager (docs/testing.md, "Replacing a
// controller").

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"

	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

var (
	secretGVK    = schema.GroupVersionKind{Version: "v1", Kind: "Secret"}
	namespaceGVK = schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}
	secrets      = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}
)

// tagged is a reconcile and the tag of the reconciler that handled it.
type tagged struct {
	tag string
	req reconcile.Request
}

// taggedReconciler reports each request it reconciles under its tag: the
// tag stands for the parameters of a controller.
func taggedReconciler(tag string, out chan<- tagged) reconcile.Reconciler {
	return reconcile.Func(func(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
		out <- tagged{tag: tag, req: req}
		return reconcile.Result{}, nil
	})
}

// addSignalQueue is a queue that reports each item added to it.
type addSignalQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	added chan reconcile.Request
}

func (q *addSignalQueue) Add(req reconcile.Request) {
	select {
	case q.added <- req:
	default:
	}
	q.TypedRateLimitingInterface.Add(req)
}

func newAddSignalQueue(name string, limiter workqueue.TypedRateLimiter[reconcile.Request], added chan reconcile.Request) workqueue.TypedRateLimitingInterface[reconcile.Request] {
	return &addSignalQueue{
		TypedRateLimitingInterface: workqueue.NewTypedRateLimitingQueueWithConfig(limiter, workqueue.TypedRateLimitingQueueConfig[reconcile.Request]{Name: name}),
		added:                      added,
	}
}

// unmanaged builds a controller, not added to m, watching gvks.
func unmanaged(t *testing.T, m manager.Manager, name string, opts controller.Options, gvks ...schema.GroupVersionKind) controller.Controller {
	t.Helper()
	c, err := controller.NewUnmanaged(name, opts)
	require.NoError(t, err)
	for _, gvk := range gvks {
		_, err = c.Watch(source.KindGVK(m.GetCache(), gvk, &handler.EnqueueRequestForObject{}))
		require.NoError(t, err)
	}
	return c
}

// collect returns the reconciles that arrive within d.
func collect(ch <-chan tagged, d time.Duration) []tagged {
	var got []tagged
	deadline := time.After(d)
	for {
		select {
		case r := <-ch:
			got = append(got, r)
		case <-deadline:
			return got
		}
	}
}

// waitForTagged fails t unless a reconcile of req under tag arrives.
func waitForTagged(t *testing.T, ch <-chan tagged, tag string, req reconcile.Request) {
	t.Helper()
	deadline := time.After(waitTimeout)
	for {
		select {
		case r := <-ch:
			if r == (tagged{tag: tag, req: req}) {
				return
			}
		case <-deadline:
			t.Fatalf("no reconcile of %v by %s within %s", req, tag, waitTimeout)
		}
	}
}

// count tells how many of got are of tag and req.
func count(got []tagged, tag string, req reconcile.Request) int {
	n := 0
	for _, r := range got {
		if r == (tagged{tag: tag, req: req}) {
			n++
		}
	}
	return n
}

// withTag lists the requests of got reconciled under tag.
func withTag(got []tagged, tag string) []reconcile.Request {
	var reqs []reconcile.Request
	for _, r := range got {
		if r.tag == tag {
			reqs = append(reqs, r.req)
		}
	}
	return reqs
}

// runningWithOldController starts a manager whose controller "swapped"
// reconciles every ConfigMap as tag "old", after the ConfigMaps names exist
// and the controller reconciled each.
func runningWithOldController(t *testing.T, names ...string) (cluster, manager.Manager, chan tagged) {
	t.Helper()
	k8s := startCluster(t)
	m, err := manager.New(k8s.cfg, manager.Options{})
	require.NoError(t, err)
	out := make(chan tagged, 1000)
	for _, n := range names {
		k8s.createConfigMap(t, n)
	}
	old, err := controller.New("swapped", m, controller.Options{Reconciler: taggedReconciler("old", out)})
	require.NoError(t, err)
	_, err = old.Watch(source.KindGVK(m.GetCache(), configMapGVK, &handler.EnqueueRequestForObject{}))
	require.NoError(t, err)
	start(t, m)
	missing := map[reconcile.Request]bool{}
	for _, n := range names {
		missing[cm(n)] = true
	}
	for deadline := time.After(waitTimeout); len(missing) > 0; {
		select {
		case r := <-out:
			delete(missing, r.req)
		case <-deadline:
			t.Fatalf("the old controller did not reconcile %v within %s", missing, waitTimeout)
		}
	}
	// The cluster's own ConfigMaps (kube-root-ca.crt) are reconciled too: let
	// the old controller settle.
	collect(out, quietPeriod)
	return k8s, m, out
}

func TestAReplacementWithChangedParametersReconcilesEveryExistingObjectOnceByDefault(t *testing.T) {
	k8s, m, out := runningWithOldController(t, "a", "b")

	err := m.ReplaceController("swapped", unmanaged(t, m, "swapped", controller.Options{Reconciler: taggedReconciler("new", out)}, configMapGVK))
	require.NoError(t, err)

	got := collect(out, 2*quietPeriod)
	assert.Equal(t, 1, count(got, "new", cm("a")), "got %v", got)
	assert.Equal(t, 1, count(got, "new", cm("b")), "got %v", got)
	assert.Empty(t, withTag(got, "old"), "the old controller stopped")
	k8s.createConfigMap(t, "after")
	waitForTagged(t, out, "new", cm("after"))
	assert.Equal(t, []schema.GroupVersionResource{configMaps}, m.GetCache().ActiveInformers())
}

func TestReplacingWithoutReconcileAllReconcilesNoExistingObjectUntilItChanges(t *testing.T) {
	k8s, m, out := runningWithOldController(t, "a", "b")

	err := m.ReplaceController("swapped",
		unmanaged(t, m, "swapped", controller.Options{Reconciler: taggedReconciler("new", out)}, configMapGVK),
		manager.WithReconcileAll(false))
	require.NoError(t, err)

	assert.Empty(t, collect(out, 2*quietPeriod), "nothing changed, so nothing is reconciled")
	k8s.createConfigMap(t, "created-after")
	waitForTagged(t, out, "new", cm("created-after"))
	assert.Empty(t, collect(out, quietPeriod), "only the new object")
}

func TestAnObjectCreatedWhileTheOldControllerStopsIsReconciledByTheReplacement(t *testing.T) {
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
			// The replacement is prepared and the old controller is being stopped:
			// create the object now, and wait for the replacement's own watch to
			// have queued it.
			manager.OnStopControllerWaits(t, func(string) {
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
			// Eventual consistency: the old controller may still have reconciled
			// it, the new one must have too.
			assert.Positive(t, count(got, "new", cm("during")), "got %v", got)
			if reconcileAll {
				assert.Positive(t, count(got, "new", cm("before")), "got %v", got)
			} else {
				assert.Zero(t, count(got, "new", cm("before")), "got %v", got)
			}
		})
	}
}

func TestRequestsTheOldControllerQueuedButDidNotReconcileAreCarriedToTheReplacement(t *testing.T) {
	k8s := startCluster(t)
	m, err := manager.New(k8s.cfg, manager.Options{})
	require.NoError(t, err)
	out := make(chan tagged, 1000)
	began, gate := make(chan struct{}, 1), make(chan struct{})
	queued := make(chan reconcile.Request, 100)
	blocking := reconcile.Func(func(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
		if req == cm("busy") {
			began <- struct{}{}
			<-gate
		}
		out <- tagged{tag: "old", req: req}
		return reconcile.Result{}, nil
	})
	old, err := controller.New("swapped", m, controller.Options{
		Reconciler: blocking,
		NewQueue: func(name string, limiter workqueue.TypedRateLimiter[reconcile.Request]) workqueue.TypedRateLimitingInterface[reconcile.Request] {
			return newAddSignalQueue(name, limiter, queued)
		},
	})
	require.NoError(t, err)
	_, err = old.Watch(source.KindGVK(m.GetCache(), configMapGVK, &handler.EnqueueRequestForObject{}))
	require.NoError(t, err)
	start(t, m)
	collect(out, quietPeriod) // the cluster's own ConfigMaps settle
	k8s.createConfigMap(t, "busy")
	<-began // the only worker is now stuck on "busy"
	k8s.createConfigMap(t, "queued-1")
	k8s.createConfigMap(t, "queued-2")
	for pending := 2; pending > 0; {
		if req := <-queued; req == cm("queued-1") || req == cm("queued-2") {
			pending--
		}
	}
	// Let the busy reconcile finish once the old controller was told to stop.
	manager.OnStopControllerWaits(t, func(string) { close(gate) })

	err = m.ReplaceController("swapped",
		unmanaged(t, m, "swapped", controller.Options{Reconciler: taggedReconciler("new", out)}, configMapGVK),
		manager.WithReconcileAll(false))

	require.NoError(t, err)
	got := collect(out, 2*quietPeriod)
	assert.ElementsMatch(t, []reconcile.Request{cm("busy")}, withTag(got, "old"))
	assert.ElementsMatch(t, []reconcile.Request{cm("queued-1"), cm("queued-2")}, withTag(got, "new"),
		"the new controller reconciles what the old one queued, and not the object it was reconciling")
}

func TestAReplacementKeepsSharedInformersRunningAndStopsAndStartsTheOthers(t *testing.T) {
	k8s := startCluster(t)
	m, err := manager.New(k8s.cfg, manager.Options{})
	require.NoError(t, err)
	out := make(chan tagged, 1000)
	k8s.createConfigMap(t, "existing")
	old, err := controller.New("swapped", m, controller.Options{Reconciler: taggedReconciler("old", out)})
	require.NoError(t, err)
	for _, gvk := range []schema.GroupVersionKind{configMapGVK, secretGVK} {
		_, err = old.Watch(source.KindGVK(m.GetCache(), gvk, &handler.EnqueueRequestForObject{}))
		require.NoError(t, err)
	}
	start(t, m)
	waitForTagged(t, out, "old", cm("existing"))
	assert.Equal(t, []cache.InformerInfo{{GVR: configMaps, Watches: 1, Synced: true}, {GVR: secrets, Watches: 1, Synced: true}},
		m.GetCache().Informers())

	var during []cache.InformerInfo
	manager.OnReplacePrepared(t, func(string) { during = m.GetCache().Informers() })
	err = m.ReplaceController("swapped",
		unmanaged(t, m, "swapped", controller.Options{Reconciler: taggedReconciler("new", out)}, configMapGVK, namespaceGVK),
		manager.WithReconcileAll(false))
	require.NoError(t, err)

	assert.Equal(t, []cache.InformerInfo{
		{GVR: configMaps, Watches: 2, Synced: true},
		{GVR: namespaces, Watches: 1, Synced: true},
		{GVR: secrets, Watches: 1, Synced: true},
	}, during, "the shared informer is held by both controllers while the swap runs, so it never stops")
	assert.Equal(t, []cache.InformerInfo{{GVR: configMaps, Watches: 1, Synced: true}, {GVR: namespaces, Watches: 1, Synced: true}},
		m.GetCache().Informers(), "the Secret informer, only the old controller's, is gone; the Namespace one, only the new one's, runs")
	got := collect(out, 2*quietPeriod)
	assert.Equal(t, 1, count(got, "new", reconcile.Request{NamespacedName: types.NamespacedName{Name: metav1.NamespaceDefault}}), "a resource the old controller did not watch is delivered in full: got %v", got)
	assert.Zero(t, count(got, "new", cm("existing")), "got %v", got)
}

func TestAReplacementThatFailsToBuildLeavesTheOldControllerRunning(t *testing.T) {
	k8s, m, out := runningWithOldController(t, "a")
	missing := schema.GroupVersionKind{Group: "missing.example.com", Version: "v1", Kind: "Missing"}
	broken := unmanaged(t, m, "swapped", controller.Options{
		Reconciler:       taggedReconciler("new", out),
		CacheSyncTimeout: time.Second,
	}, configMapGVK)
	// A watch added to the controller before it is prepared fails to sync.
	_, err := broken.Watch(source.KindGVK(m.GetCache(), missing, &handler.EnqueueRequestForObject{}))
	require.NoError(t, err)

	err = m.ReplaceController("swapped", broken)

	require.Error(t, err)
	assert.Equal(t, []schema.GroupVersionResource{configMaps}, m.GetCache().ActiveInformers(), "what the failed replacement started is released")
	k8s.createConfigMap(t, "still-old")
	waitForTagged(t, out, "old", cm("still-old"))
	assert.Zero(t, count(collect(out, quietPeriod), "new", cm("still-old")))
	require.NoError(t, m.RemoveController("swapped"), "the name is still the old controller's")
}

func TestReplaceControllerRefusesAReplacementThatIsNotTheNamedController(t *testing.T) {
	_, m, out := runningWithOldController(t, "a")
	other := unmanaged(t, m, "other", controller.Options{Reconciler: taggedReconciler("new", out)}, configMapGVK)

	assert.Error(t, m.ReplaceController("swapped", other), "another name")
	assert.Error(t, m.ReplaceController("unknown", unmanaged(t, m, "unknown", controller.Options{Reconciler: taggedReconciler("new", out)}, configMapGVK)), "no such controller")
	assert.Error(t, m.ReplaceController("swapped", manager.RunnableFunc(func(context.Context) error { return nil })), "not a NamedRunnable")
	assert.Equal(t, []schema.GroupVersionResource{configMaps}, m.GetCache().ActiveInformers())
}
