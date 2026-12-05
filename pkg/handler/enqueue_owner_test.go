// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package handler_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/event"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

var (
	anySetGVK  = schema.GroupVersionKind{Group: "runetes.io", Version: "v1alpha1", Kind: "AnySet"}
	clusterGVK = schema.GroupVersionKind{Group: "runetes.io", Version: "v1alpha1", Kind: "ClusterSet"}
	itemGVK    = schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "Item"}
)

func testMapper() meta.RESTMapper {
	m := meta.NewDefaultRESTMapper(nil)
	m.Add(anySetGVK, meta.RESTScopeNamespace)
	m.Add(clusterGVK, meta.RESTScopeRoot)
	m.Add(appsv1.SchemeGroupVersion.WithKind("ReplicaSet"), meta.RESTScopeNamespace)
	return m
}

func ownerRef(gvk schema.GroupVersionKind, name string, controller bool) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: gvk.GroupVersion().String(),
		Kind:       gvk.Kind,
		Name:       name,
		UID:        types.UID("uid-" + name),
		Controller: &controller,
	}
}

func metadataItem(refs ...metav1.OwnerReference) *metav1.PartialObjectMetadata {
	obj := &metav1.PartialObjectMetadata{}
	obj.SetGroupVersionKind(itemGVK)
	obj.SetNamespace("ns")
	obj.SetName("item")
	obj.SetOwnerReferences(refs)
	return obj
}

func unstructuredItem(refs ...metav1.OwnerReference) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(itemGVK)
	obj.SetNamespace("ns")
	obj.SetName("item")
	obj.SetOwnerReferences(refs)
	return obj
}

// controlledAndSharedOwners: "set-a" controls the item, "set-b" only owns it,
// and an owner of another group kind is ignored.
func controlledAndSharedOwners() []metav1.OwnerReference {
	return []metav1.OwnerReference{
		ownerRef(anySetGVK, "set-a", true),
		ownerRef(anySetGVK, "set-b", false),
		ownerRef(itemGVK, "other", false),
	}
}

func TestEnqueueRequestForOwnerGVKOnlyControllerOwnerOfMetadataObject(t *testing.T) {
	h := handler.EnqueueRequestForOwnerGVK(testMapper(), anySetGVK, handler.OnlyControllerOwner())
	q := newQueue(t)

	h.Create(context.Background(), event.CreateEvent{Object: metadataItem(controlledAndSharedOwners()...)}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "set-a")}, drain(q))
}

func TestEnqueueRequestForOwnerGVKOnlyControllerOwnerOfUnstructuredObject(t *testing.T) {
	h := handler.EnqueueRequestForOwnerGVK(testMapper(), anySetGVK, handler.OnlyControllerOwner())
	q := newQueue(t)

	h.Create(context.Background(), event.CreateEvent{Object: unstructuredItem(controlledAndSharedOwners()...)}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "set-a")}, drain(q))
}

func TestEnqueueRequestForOwnerGVKEnqueuesEveryOwnerOfTheKind(t *testing.T) {
	h := handler.EnqueueRequestForOwnerGVK(testMapper(), anySetGVK)
	q := newQueue(t)

	h.Delete(context.Background(), event.DeleteEvent{Object: metadataItem(controlledAndSharedOwners()...)}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "set-a"), request("ns", "set-b")}, drain(q))
}

func TestEnqueueRequestForOwnerGVKMatchesOnGroupKindNotVersion(t *testing.T) {
	m := meta.NewDefaultRESTMapper(nil)
	olderVersion := anySetGVK
	olderVersion.Version = "v1alpha0"
	m.Add(olderVersion, meta.RESTScopeNamespace)
	h := handler.EnqueueRequestForOwnerGVK(m, anySetGVK)
	q := newQueue(t)

	h.Generic(context.Background(), event.GenericEvent{Object: metadataItem(ownerRef(olderVersion, "set-a", true))}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "set-a")}, drain(q))
}

func TestEnqueueRequestForOwnerGVKLeavesNamespaceEmptyForClusterScopedOwner(t *testing.T) {
	h := handler.EnqueueRequestForOwnerGVK(testMapper(), clusterGVK)
	q := newQueue(t)

	h.Create(context.Background(), event.CreateEvent{Object: metadataItem(ownerRef(clusterGVK, "cluster-a", true))}, q)

	assert.Equal(t, []reconcile.Request{request("", "cluster-a")}, drain(q))
}

func TestEnqueueRequestForOwnerGVKEnqueuesOwnersOfOldAndNewObjectOnce(t *testing.T) {
	h := handler.EnqueueRequestForOwnerGVK(testMapper(), anySetGVK)
	q := newQueue(t)
	old := metadataItem(ownerRef(anySetGVK, "set-a", true))
	updated := metadataItem(ownerRef(anySetGVK, "set-a", true), ownerRef(anySetGVK, "set-b", false))

	h.Update(context.Background(), event.UpdateEvent{ObjectOld: old, ObjectNew: updated}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "set-a"), request("ns", "set-b")}, drain(q))
}

func TestEnqueueRequestForOwnerGVKSkipsOwnerKindMissingFromMapper(t *testing.T) {
	unmapped := schema.GroupVersionKind{Group: "unknown.io", Version: "v1", Kind: "Unknown"}
	h := handler.EnqueueRequestForOwnerGVK(testMapper(), unmapped)
	q := newQueue(t)

	h.Create(context.Background(), event.CreateEvent{Object: metadataItem(ownerRef(unmapped, "u", true))}, q)

	assert.Empty(t, drain(q))
}

func TestEnqueueRequestForOwnerGVKIgnoresNilObject(t *testing.T) {
	h := handler.EnqueueRequestForOwnerGVK(testMapper(), anySetGVK)
	q := newQueue(t)

	h.Create(context.Background(), event.CreateEvent{}, q)
	h.Update(context.Background(), event.UpdateEvent{ObjectNew: metadataItem(ownerRef(anySetGVK, "set-a", true))}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "set-a")}, drain(q))
}

func TestEnqueueRequestForOwnerGVKPanicsOnEmptyKind(t *testing.T) {
	assert.Panics(t, func() { handler.EnqueueRequestForOwnerGVK(testMapper(), schema.GroupVersionKind{}) })
}

func TestEnqueueRequestForOwnerReadsTheGVKOfAnUnstructuredOwnerType(t *testing.T) {
	owner := &unstructured.Unstructured{}
	owner.SetGroupVersionKind(anySetGVK)
	h := handler.EnqueueRequestForOwner(nil, testMapper(), owner, handler.OnlyControllerOwner())
	q := newQueue(t)

	h.Create(context.Background(), event.CreateEvent{Object: metadataItem(controlledAndSharedOwners()...)}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "set-a")}, drain(q))
}

func TestEnqueueRequestForOwnerReadsTheGVKOfAMetadataOwnerType(t *testing.T) {
	owner := &metav1.PartialObjectMetadata{}
	owner.SetGroupVersionKind(anySetGVK)
	h := handler.EnqueueRequestForOwner(nil, testMapper(), owner)
	q := newQueue(t)

	h.Create(context.Background(), event.CreateEvent{Object: unstructuredItem(controlledAndSharedOwners()...)}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "set-a"), request("ns", "set-b")}, drain(q))
}

func TestEnqueueRequestForOwnerOnlyControllerOwnerOfUnstructuredObject(t *testing.T) {
	owner := &unstructured.Unstructured{}
	owner.SetGroupVersionKind(anySetGVK)
	h := handler.EnqueueRequestForOwner(nil, testMapper(), owner, handler.OnlyControllerOwner())
	q := newQueue(t)

	h.Create(context.Background(), event.CreateEvent{Object: unstructuredItem(controlledAndSharedOwners()...)}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "set-a")}, drain(q))
}

func TestEnqueueRequestForOwnerResolvesATypedOwnerThroughTheScheme(t *testing.T) {
	scheme := runtime.NewScheme()
	assert.NoError(t, appsv1.AddToScheme(scheme))
	rsGVK := appsv1.SchemeGroupVersion.WithKind("ReplicaSet")
	h := handler.EnqueueRequestForOwner(scheme, testMapper(), &appsv1.ReplicaSet{}, handler.OnlyControllerOwner())
	q := newQueue(t)

	h.Create(context.Background(), event.CreateEvent{Object: metadataItem(ownerRef(rsGVK, "rs", true))}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "rs")}, drain(q))
}

func TestEnqueueRequestForOwnerPanicsWhenTheOwnerTypeHasNoKind(t *testing.T) {
	assert.Panics(t, func() { handler.EnqueueRequestForOwner(nil, testMapper(), &appsv1.ReplicaSet{}) },
		"no TypeMeta and no scheme")
	assert.Panics(t, func() { handler.EnqueueRequestForOwner(runtime.NewScheme(), testMapper(), &appsv1.ReplicaSet{}) },
		"type not registered in the scheme")
}

func TestTypedEnqueueRequestForOwnerGVKOverMetadataObjects(t *testing.T) {
	var h handler.TypedEventHandler[*metav1.PartialObjectMetadata, reconcile.Request] = handler.TypedEnqueueRequestForOwnerGVK[*metav1.PartialObjectMetadata](testMapper(), anySetGVK, handler.OnlyControllerOwner())
	q := newQueue(t)

	h.Create(context.Background(), event.TypedCreateEvent[*metav1.PartialObjectMetadata]{Object: metadataItem(controlledAndSharedOwners()...)}, q)

	assert.Equal(t, []reconcile.Request{request("ns", "set-a")}, drain(q))
}

var _ handler.EventHandler = handler.TypedEnqueueRequestForOwner[client.Object](nil, testMapper(), metadataItem())
