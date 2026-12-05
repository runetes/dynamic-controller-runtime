// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package handler_test

import (
	"context"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"

	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/event"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

func newQueue(t *testing.T) workqueue.TypedRateLimitingInterface[reconcile.Request] {
	t.Helper()
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	t.Cleanup(q.ShutDown)
	return q
}

// drain returns the queued requests sorted by namespace and name; the queue
// de-duplicates, so a request listed once was added at least once.
func drain(q workqueue.TypedRateLimitingInterface[reconcile.Request]) []reconcile.Request {
	var reqs []reconcile.Request
	for q.Len() > 0 {
		req, _ := q.Get()
		q.Done(req)
		reqs = append(reqs, req)
	}
	sort.Slice(reqs, func(i, j int) bool { return reqs[i].String() < reqs[j].String() })
	return reqs
}

func request(namespace, name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: name}}
}

func named(namespace, name string) *metav1.PartialObjectMetadata {
	obj := &metav1.PartialObjectMetadata{}
	obj.SetNamespace(namespace)
	obj.SetName(name)
	return obj
}

func TestEnqueueRequestForObjectEnqueuesTheEventObject(t *testing.T) {
	h := &handler.EnqueueRequestForObject{}
	q := newQueue(t)
	ctx := context.Background()

	h.Create(ctx, event.CreateEvent{Object: unstructuredItem()}, q)
	h.Update(ctx, event.UpdateEvent{ObjectOld: named("ns", "old"), ObjectNew: named("ns", "new")}, q)
	h.Delete(ctx, event.DeleteEvent{Object: named("ns", "deleted")}, q)
	h.Generic(ctx, event.GenericEvent{Object: named("", "cluster-scoped")}, q)

	assert.Equal(t, []reconcile.Request{
		request("", "cluster-scoped"),
		request("ns", "deleted"),
		request("ns", "item"),
		request("ns", "new"),
	}, drain(q))
}

func TestEnqueueRequestForObjectUpdateFallsBackToTheOldObject(t *testing.T) {
	h := &handler.EnqueueRequestForObject{}
	q := newQueue(t)

	h.Update(context.Background(), event.UpdateEvent{ObjectOld: named("ns", "old")}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "old")}, drain(q))
}

func TestEnqueueRequestForObjectIgnoresEventsWithoutObject(t *testing.T) {
	h := &handler.EnqueueRequestForObject{}
	q := newQueue(t)
	ctx := context.Background()
	var nilMetadata *metav1.PartialObjectMetadata

	h.Create(ctx, event.CreateEvent{Object: nilMetadata}, q)
	h.Update(ctx, event.UpdateEvent{}, q)
	h.Delete(ctx, event.DeleteEvent{}, q)
	h.Generic(ctx, event.GenericEvent{}, q)

	assert.Empty(t, drain(q))
}

func TestEnqueueRequestsFromMapFuncEnqueuesOldAndNewMappingsOnce(t *testing.T) {
	toParent := func(_ context.Context, o client.Object) []reconcile.Request {
		return []reconcile.Request{request(o.GetNamespace(), "parent"), request(o.GetNamespace(), o.GetName())}
	}
	h := handler.EnqueueRequestsFromMapFunc(toParent)
	q := newQueue(t)

	h.Update(context.Background(), event.UpdateEvent{ObjectOld: named("ns", "a"), ObjectNew: named("ns", "b")}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "a"), request("ns", "b"), request("ns", "parent")}, drain(q))
}

func TestEnqueueRequestsFromMapFuncMapsEveryEventKind(t *testing.T) {
	h := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		return []reconcile.Request{request("mapped", o.GetName())}
	})
	q := newQueue(t)
	ctx := context.Background()

	h.Create(ctx, event.CreateEvent{Object: named("ns", "created")}, q)
	h.Delete(ctx, event.DeleteEvent{Object: named("ns", "deleted")}, q)
	h.Generic(ctx, event.GenericEvent{Object: named("ns", "generic")}, q)

	assert.Equal(t, []reconcile.Request{
		request("mapped", "created"),
		request("mapped", "deleted"),
		request("mapped", "generic"),
	}, drain(q))
}

func TestFuncsCallsOnlyTheFunctionsThatAreSet(t *testing.T) {
	var called []string
	h := handler.Funcs{
		CreateFunc: func(context.Context, event.CreateEvent, workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			called = append(called, "create")
		},
		GenericFunc: func(context.Context, event.GenericEvent, workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			called = append(called, "generic")
		},
	}
	q := newQueue(t)
	ctx := context.Background()

	h.Create(ctx, event.CreateEvent{Object: named("ns", "a")}, q)
	h.Update(ctx, event.UpdateEvent{ObjectOld: named("ns", "a"), ObjectNew: named("ns", "a")}, q)
	h.Delete(ctx, event.DeleteEvent{Object: named("ns", "a")}, q)
	h.Generic(ctx, event.GenericEvent{Object: named("ns", "a")}, q)

	assert.Equal(t, []string{"create", "generic"}, called)
}
