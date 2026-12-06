// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package builder_test

// Functional suite of controllers created, changed and deleted on a running
// manager (docs/testing.md, "Controllers on a running manager"). Every object
// a step creates has a name no other step uses, and each kind is reconciled
// under its own name, so a delivery names both the reconciler and the event
// that reached it.
//
// A check that reconciler R did not receive event X is ordered in one of two
// ways, never by a bare sleep:
//   - R still holds the watch X went through: a sentinel created after X
//     through that same watch is awaited on R. One watch is one informer
//     listener, which delivers in order, and R runs one worker
//     (MaxConcurrentReconciles 1) on a FIFO queue, so R reconciled X, if it
//     ever would, before the sentinel.
//   - R gave the watch up (Unwatch, StopController, RemoveController): its
//     cache registration is shown gone as soon as the call returns, and an
//     informer nobody else uses is shown stopped. Release removes the
//     listener before it returns, so an object created afterwards is never
//     distributed to it; R's call count staying flat while other controllers
//     reconcile those objects is the positive control.

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/runetes/dynamic-controller-runtime/internal/testenv"
	"github.com/runetes/dynamic-controller-runtime/pkg/builder"
	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

var (
	secretGVK         = schema.GroupVersionKind{Version: "v1", Kind: "Secret"}
	serviceAccountGVK = schema.GroupVersionKind{Version: "v1", Kind: "ServiceAccount"}
	serviceGVK        = schema.GroupVersionKind{Version: "v1", Kind: "Service"} // watched, never created
	resourceOf        = map[schema.GroupVersionKind]schema.GroupVersionResource{
		configMapGVK:      configMaps,
		secretGVK:         {Version: "v1", Resource: "secrets"},
		serviceAccountGVK: {Version: "v1", Resource: "serviceaccounts"},
		serviceGVK:        {Version: "v1", Resource: "services"},
	}
	// oneWorker makes a controller's reconciles follow its queue's FIFO order.
	oneWorker = controller.Options{MaxConcurrentReconciles: 1}
)

func metadataOf(gvk schema.GroupVersionKind) client.Object {
	o := &metav1.PartialObjectMetadata{}
	o.SetGroupVersionKind(gvk)
	return o
}

// objects creates objects in the default namespace of a test cluster.
type objects struct{ client dynamic.Interface }

// create creates the object name of kind gvk, owned by owners.
func (o objects) create(t *testing.T, gvk schema.GroupVersionKind, name string, owners ...metav1.OwnerReference) {
	t.Helper()
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	obj.SetName(name)
	obj.SetOwnerReferences(owners)
	_, err := o.client.Resource(resourceOf[gvk]).Namespace(metav1.NamespaceDefault).Create(t.Context(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
}

// createOwned creates a ServiceAccount name whose controller is the
// ConfigMap owner. The owner need not exist: envtest runs no garbage
// collector.
func (o objects) createOwned(t *testing.T, name, owner string) {
	t.Helper()
	o.create(t, serviceAccountGVK, name, ownerRef(owner, uuid.NewUUID(), true))
}

// delivery is a request reconciled by the reconciler named to.
type delivery struct {
	to  string
	req reconcile.Request
}

func to(reconciler, name string) delivery {
	return delivery{to: reconciler, req: cm(name)}
}

// deliveries records what every reconciler of a test reconciled; its methods
// other than reconciler run on the test goroutine only.
type deliveries struct {
	ch    chan delivery
	seen  map[delivery]bool
	calls map[string]int // reconcile calls per reconciler, duplicates included
}

func newDeliveries() *deliveries {
	return &deliveries{ch: make(chan delivery, 1000), seen: map[delivery]bool{}, calls: map[string]int{}}
}

func (d *deliveries) record(got delivery) {
	d.seen[got] = true
	d.calls[got.to]++
}

// drain records every delivery already sent.
func (d *deliveries) drain() {
	for {
		select {
		case got := <-d.ch:
			d.record(got)
		default:
			return
		}
	}
}

// callsTo returns how many times the reconciler named to was called so far.
func (d *deliveries) callsTo(to string) int {
	d.drain()
	return d.calls[to]
}

// reconciler returns a reconciler recording its requests under name.
func (d *deliveries) reconciler(name string) reconcile.Reconciler {
	return reconcile.Func(func(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
		d.ch <- delivery{to: name, req: req}
		return reconcile.Result{}, nil
	})
}

// await fails t unless every one of want is delivered within waitTimeout.
func (d *deliveries) await(t *testing.T, want ...delivery) {
	t.Helper()
	deadline := time.After(waitTimeout)
	for _, w := range want {
		for !d.seen[w] {
			select {
			case got := <-d.ch:
				d.record(got)
			case <-deadline:
				t.Fatalf("%s did not reconcile %s within %s", w.to, w.req.Name, waitTimeout)
			}
		}
	}
}

// assertNone fails t if any of unwanted was delivered so far. Call it once
// the check is ordered, as the file comment says.
func (d *deliveries) assertNone(t *testing.T, unwanted ...delivery) {
	t.Helper()
	d.drain()
	for _, u := range unwanted {
		if d.seen[u] {
			t.Errorf("%s reconciled %s", u.to, u.req.Name)
		}
	}
}

// registrations is the manager's cache, counting the watches acquired from it
// and not released; a watch whose Release failed still counts.
type registrations struct {
	cache.Cache
	mu   sync.Mutex
	live map[*cache.Registration]bool
}

func (r *registrations) Acquire(ctx context.Context, gvr schema.GroupVersionResource, h toolscache.ResourceEventHandler, opts ...cache.AcquireOption) (*cache.Registration, error) {
	reg, err := r.Cache.Acquire(ctx, gvr, h, opts...)
	if err == nil {
		r.mu.Lock()
		r.live[reg] = true
		r.mu.Unlock()
	}
	return reg, err
}

func (r *registrations) Release(reg *cache.Registration) error {
	err := r.Cache.Release(reg)
	if err == nil {
		r.mu.Lock()
		delete(r.live, reg)
		r.mu.Unlock()
	}
	return err
}

// watches is the number of live watches per kind.
type watches map[schema.GroupVersionKind]int

// assertWatches fails t unless the cache holds exactly want watches of each
// kind the tests use, and runs the informers of the kinds with one or more
// watches only.
func (r *registrations) assertWatches(t assert.TestingT, want watches) {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	var active []schema.GroupVersionResource
	for gvk, gvr := range resourceOf {
		assert.Equal(t, want[gvk], r.count(gvk), "watches of %s", gvk.Kind)
		if want[gvk] > 0 {
			active = append(active, gvr)
		}
	}
	assert.ElementsMatch(t, active, r.ActiveInformers(), "active informers")
}

// count returns the number of live watches of gvk.
func (r *registrations) count(gvk schema.GroupVersionKind) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for reg := range r.live {
		if reg.GVR() == resourceOf[gvk] {
			n++
		}
	}
	return n
}

// startedManager returns a manager running until the test ends, with no
// controller, a client of its cluster, and the watches of its cache.
func startedManager(t *testing.T) (manager.Manager, objects, *registrations) {
	t.Helper()
	cfg := testenv.Start(t)
	regs := &registrations{live: map[*cache.Registration]bool{}}
	m, err := manager.New(cfg, manager.Options{NewCache: func(cfg *rest.Config, opts cache.Options) (cache.Cache, error) {
		c, err := cache.New(cfg, opts)
		regs.Cache = c
		return regs, err
	}})
	require.NoError(t, err)
	start(t, m)
	return m, objects{client: dynamic.NewForConfigOrDie(cfg)}, regs
}

func TestControllersBuiltOnARunningManagerReconcileObjectsCreatedAfterwards(t *testing.T) {
	m, cluster, _ := startedManager(t)
	d := newDeliveries()
	require.NoError(t, builder.ControllerManagedBy(m).Named("a").
		WithOptions(oneWorker).
		For(configMapGVK).
		Owns(serviceAccountGVK).
		Watches(secretGVK, &handler.EnqueueRequestForObject{}).
		Complete(d.reconciler("a")))
	require.NoError(t, builder.ControllerManagedBy(m).Named("b").
		WithOptions(oneWorker).
		For(secretGVK).
		Complete(d.reconciler("b")))

	cluster.create(t, configMapGVK, "cm-1")
	d.await(t, to("a", "cm-1"))

	cluster.create(t, secretGVK, "secret-1")
	d.await(t, to("a", "secret-1"), to("b", "secret-1"))

	cluster.createOwned(t, "sa-1", "owner-1")
	cluster.createOwned(t, "sa-2", "owner-2") // sentinel through a's Owns watch
	d.await(t, to("a", "owner-1"), to("a", "owner-2"))
	d.assertNone(t, to("a", "sa-1")) // Owns enqueues the owner, not the object

	// b watches Secrets only: a sentinel through its watch, created after
	// every ConfigMap and ServiceAccount, finds it called for Secrets alone.
	cluster.create(t, secretGVK, "secret-2")
	d.await(t, to("b", "secret-2"), to("a", "secret-2"))
	d.assertNone(t, to("b", "cm-1"), to("b", "sa-1"), to("b", "sa-2"), to("b", "owner-1"), to("b", "owner-2"))
	assert.Equal(t, 2, d.callsTo("b"), "calls to b, one per Secret")
}

func TestALiveControllerGainsAndLosesAWatchesAndAnOwnsWatch(t *testing.T) {
	m, cluster, regs := startedManager(t)
	d := newDeliveries()
	a, err := builder.ControllerManagedBy(m).Named("a").
		WithOptions(oneWorker).
		For(configMapGVK).
		Build(d.reconciler("a"))
	require.NoError(t, err)
	_, err = builder.ControllerManagedBy(m).Named("b").
		WithOptions(oneWorker).
		For(secretGVK).
		Watches(serviceAccountGVK, &handler.EnqueueRequestForObject{}).
		Build(d.reconciler("b"))
	require.NoError(t, err)
	cluster.create(t, secretGVK, "secret-0")
	cluster.create(t, configMapGVK, "cm-0")
	d.await(t, to("b", "secret-0"), to("a", "cm-0"))
	require.Equal(t, 1, regs.count(secretGVK))

	secrets, err := a.Watch(source.Kind(m.GetCache(), metadataOf(secretGVK), &handler.EnqueueRequestForObject{}))
	require.NoError(t, err)
	require.Equal(t, 2, regs.count(secretGVK))
	cluster.create(t, secretGVK, "secret-1")
	d.await(t, to("a", "secret-1"), to("b", "secret-1"))

	owned, err := a.Watch(source.Kind(m.GetCache(), metadataOf(serviceAccountGVK),
		handler.EnqueueRequestForOwner(m.GetScheme(), m.GetRESTMapper(), &corev1.ConfigMap{}, handler.OnlyControllerOwner())))
	require.NoError(t, err)
	require.Equal(t, 2, regs.count(serviceAccountGVK))
	cluster.createOwned(t, "sa-1", "owner-1")
	cluster.createOwned(t, "sa-1b", "owner-1b") // sentinel through a's Owns watch and b's Watches
	d.await(t, to("a", "owner-1"), to("b", "sa-1"), to("a", "owner-1b"), to("b", "sa-1b"))
	d.assertNone(t, to("a", "sa-1"), to("b", "owner-1"))

	// Unwatch returns once a's Secret listener is gone from the informer b
	// still holds, so secret-2, created afterwards, never reaches it.
	require.NoError(t, a.Unwatch(secrets))
	assert.Equal(t, 1, regs.count(secretGVK), "a's Secret watch is still registered")
	// Every event a's watches delivered so far is reconciled: one worker on a
	// FIFO queue reached owner-1b last.
	callsToA := d.callsTo("a")
	cluster.create(t, secretGVK, "secret-2")
	cluster.create(t, configMapGVK, "cm-2")
	d.await(t, to("b", "secret-2"), to("a", "cm-2"))
	d.assertNone(t, to("a", "secret-2"))

	require.NoError(t, a.Unwatch(owned))
	assert.Equal(t, 1, regs.count(serviceAccountGVK), "a's Owns watch is still registered")
	cluster.createOwned(t, "sa-2", "owner-2")
	cluster.create(t, configMapGVK, "cm-3")
	d.await(t, to("b", "sa-2"), to("a", "cm-3"))
	d.assertNone(t, to("a", "owner-2"))
	assert.Equal(t, callsToA+2, d.callsTo("a"), "calls to a since its Secret watch went: cm-2 and cm-3 only")
}

func TestStoppedAndRemovedControllersReceiveNoEventWhileTheOtherKeepsReconciling(t *testing.T) {
	m, cluster, regs := startedManager(t)
	d := newDeliveries()
	// a shares its ConfigMap informer with witness and its Secret informer
	// with b; its ServiceAccount informer is its own.
	require.NoError(t, builder.ControllerManagedBy(m).Named("a").
		For(configMapGVK).
		Watches(secretGVK, &handler.EnqueueRequestForObject{}).
		Watches(serviceAccountGVK, &handler.EnqueueRequestForObject{}).
		Complete(d.reconciler("a")))
	require.NoError(t, builder.ControllerManagedBy(m).Named("b").
		For(secretGVK).
		Complete(d.reconciler("b")))
	require.NoError(t, builder.ControllerManagedBy(m).Named("witness").
		For(configMapGVK).
		Complete(d.reconciler("witness")))
	withA := watches{configMapGVK: 2, secretGVK: 2, serviceAccountGVK: 1}
	withoutA := watches{configMapGVK: 1, secretGVK: 1}
	// serviceAccountReached is the positive control for the ServiceAccount
	// name nobody but a watches: a short-lived controller reconciles it, and
	// the ServiceAccount informer stops again once that controller is gone.
	serviceAccountReached := func(name string) {
		t.Helper()
		require.NoError(t, builder.ControllerManagedBy(m).Named("sa-witness").
			For(serviceAccountGVK).
			Complete(d.reconciler("sa-witness")))
		d.await(t, to("sa-witness", name))
		require.NoError(t, m.RemoveController("sa-witness"))
		regs.assertWatches(t, withoutA)
	}
	cluster.create(t, secretGVK, "secret-1")
	cluster.create(t, configMapGVK, "cm-1")
	cluster.create(t, serviceAccountGVK, "sa-1")
	d.await(t, to("a", "secret-1"), to("b", "secret-1"), to("a", "cm-1"), to("witness", "cm-1"), to("a", "sa-1"))
	// A watch is counted once Acquire returned, which may follow its first event.
	assert.EventuallyWithT(t, func(c *assert.CollectT) { regs.assertWatches(c, withA) }, waitTimeout, 10*time.Millisecond)

	// StopController returns once a's watches are released: its handlers left
	// the shared informers and its own informer stopped, so the objects
	// created afterwards cannot reach it while b and witness reconcile them.
	require.NoError(t, m.StopController("a"))
	regs.assertWatches(t, withoutA)
	callsToA := d.callsTo("a")
	cluster.create(t, secretGVK, "secret-2")
	cluster.create(t, configMapGVK, "cm-2")
	cluster.create(t, serviceAccountGVK, "sa-2")
	d.await(t, to("b", "secret-2"), to("witness", "cm-2"))
	serviceAccountReached("sa-2")
	assert.Equal(t, callsToA, d.callsTo("a"), "calls to the stopped a")

	require.NoError(t, m.StartController("a"))
	d.await(t, to("a", "cm-2"), to("a", "secret-2"), to("a", "sa-2")) // the initial list
	assert.EventuallyWithT(t, func(c *assert.CollectT) { regs.assertWatches(c, withA) }, waitTimeout, 10*time.Millisecond)
	cluster.create(t, secretGVK, "secret-4")
	d.await(t, to("a", "secret-4"), to("b", "secret-4"))

	require.NoError(t, m.RemoveController("a"))
	regs.assertWatches(t, withoutA)
	callsToA = d.callsTo("a")
	cluster.create(t, secretGVK, "secret-5")
	cluster.create(t, configMapGVK, "cm-5")
	cluster.create(t, serviceAccountGVK, "sa-5")
	d.await(t, to("b", "secret-5"), to("witness", "cm-5"))
	serviceAccountReached("sa-5")
	assert.Equal(t, callsToA, d.callsTo("a"), "calls to the removed a")

	// The freed name holds a new controller; the removed one stays silent.
	require.NoError(t, builder.ControllerManagedBy(m).Named("a").
		For(serviceAccountGVK).
		Complete(d.reconciler("a2")))
	cluster.create(t, serviceAccountGVK, "sa-7")
	cluster.create(t, secretGVK, "secret-7")
	cluster.create(t, configMapGVK, "cm-7")
	d.await(t, to("a2", "sa-7"), to("b", "secret-7"), to("witness", "cm-7"))
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		regs.assertWatches(c, watches{configMapGVK: 1, secretGVK: 1, serviceAccountGVK: 1})
	}, waitTimeout, 10*time.Millisecond)
	assert.Equal(t, callsToA, d.callsTo("a"), "calls to the removed a once a2 took its name")
}
