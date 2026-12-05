/*
Copyright 2018 The Kubernetes Authors.
Copyright 2026 The runetes authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Adapted from sigs.k8s.io/controller-runtime@v0.25.3 pkg/handler/enqueue_owner.go.
// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.

package handler

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"

	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/event"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

var _ EventHandler = &enqueueRequestForOwner[client.Object]{}

// OwnerOption modifies an EnqueueRequestForOwner EventHandler.
type OwnerOption func(e enqueueRequestForOwnerInterface)

// EnqueueRequestForOwner enqueues Requests for the Owners of an object.  E.g. the object that created
// the object that was the source of the Event.
//
// The owner kind is read from ownerType's TypeMeta when it is set, as on an *unstructured.Unstructured or a
// *metav1.PartialObjectMetadata, and otherwise looked up in scheme, which may then be nil. Only the group and
// kind are compared with owner references; mapper tells whether the owner is namespaced. It panics when the
// owner kind cannot be resolved.
//
// If a ReplicaSet creates Pods, users may reconcile the ReplicaSet in response to Pod Events using:
//
// - a source watching Pods.
//
// - a handler.EnqueueRequestForOwner EventHandler with an OwnerType of ReplicaSet and OnlyControllerOwner set to true.
func EnqueueRequestForOwner(scheme *runtime.Scheme, mapper meta.RESTMapper, ownerType client.Object, opts ...OwnerOption) EventHandler {
	return TypedEnqueueRequestForOwner[client.Object](scheme, mapper, ownerType, opts...)
}

// TypedEnqueueRequestForOwner enqueues Requests for the Owners of an object. See EnqueueRequestForOwner.
func TypedEnqueueRequestForOwner[object client.Object](scheme *runtime.Scheme, mapper meta.RESTMapper, ownerType client.Object, opts ...OwnerOption) TypedEventHandler[object, reconcile.Request] {
	groupKind, err := ownerTypeGroupKind(scheme, ownerType)
	if err != nil {
		panic(err)
	}
	return newEnqueueRequestForOwner[object](mapper, groupKind, opts)
}

// EnqueueRequestForOwnerGVK enqueues Requests for the Owners of an object whose kind is ownerGVK, for owners
// with no Go type: only the group and kind are compared with owner references, mapper tells whether the
// owner is namespaced. It panics when ownerGVK has no kind.
//
// It is EnqueueRequestForOwner(nil, mapper, owner, opts...) for an owner carrying ownerGVK, without the object.
func EnqueueRequestForOwnerGVK(mapper meta.RESTMapper, ownerGVK schema.GroupVersionKind, opts ...OwnerOption) EventHandler {
	return TypedEnqueueRequestForOwnerGVK[client.Object](mapper, ownerGVK, opts...)
}

// TypedEnqueueRequestForOwnerGVK enqueues Requests for the Owners of kind ownerGVK. See EnqueueRequestForOwnerGVK.
func TypedEnqueueRequestForOwnerGVK[object client.Object](mapper meta.RESTMapper, ownerGVK schema.GroupVersionKind, opts ...OwnerOption) TypedEventHandler[object, reconcile.Request] {
	if ownerGVK.Kind == "" {
		panic(fmt.Errorf("owner GroupVersionKind %q has no kind", ownerGVK))
	}
	return newEnqueueRequestForOwner[object](mapper, ownerGVK.GroupKind(), opts)
}

// OnlyControllerOwner if provided will only look at the first OwnerReference with Controller: true.
func OnlyControllerOwner() OwnerOption {
	return func(e enqueueRequestForOwnerInterface) {
		e.setIsController(true)
	}
}

type enqueueRequestForOwnerInterface interface {
	setIsController(bool)
}

type enqueueRequestForOwner[object client.Object] struct {
	// isController if set will only look at the first OwnerReference with Controller: true.
	isController bool

	// groupKind is the Group and Kind of the owner to look for in OwnerReferences.
	groupKind schema.GroupKind

	// mapper maps GroupVersionKinds to Resources
	mapper meta.RESTMapper
}

func newEnqueueRequestForOwner[object client.Object](mapper meta.RESTMapper, groupKind schema.GroupKind, opts []OwnerOption) *enqueueRequestForOwner[object] {
	e := &enqueueRequestForOwner[object]{groupKind: groupKind, mapper: mapper}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

func (e *enqueueRequestForOwner[object]) setIsController(isController bool) {
	e.isController = isController
}

// Create implements EventHandler.
func (e *enqueueRequestForOwner[object]) Create(_ context.Context, evt event.TypedCreateEvent[object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	e.enqueueOwners(q, evt.Object)
}

// Update implements EventHandler.
func (e *enqueueRequestForOwner[object]) Update(_ context.Context, evt event.TypedUpdateEvent[object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	e.enqueueOwners(q, evt.ObjectOld, evt.ObjectNew)
}

// Delete implements EventHandler.
func (e *enqueueRequestForOwner[object]) Delete(_ context.Context, evt event.TypedDeleteEvent[object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	e.enqueueOwners(q, evt.Object)
}

// Generic implements EventHandler.
func (e *enqueueRequestForOwner[object]) Generic(_ context.Context, evt event.TypedGenericEvent[object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	e.enqueueOwners(q, evt.Object)
}

// enqueueOwners adds one request per matching owner of objs, each owner once.
func (e *enqueueRequestForOwner[object]) enqueueOwners(q workqueue.TypedRateLimitingInterface[reconcile.Request], objs ...object) {
	reqs := map[reconcile.Request]empty{}
	for _, obj := range objs {
		e.getOwnerReconcileRequest(obj, reqs)
	}
	for req := range reqs {
		q.Add(req)
	}
}

// ownerTypeGroupKind returns the group and kind of ownerType: its TypeMeta when set, otherwise its single kind
// in scheme.
func ownerTypeGroupKind(scheme *runtime.Scheme, ownerType client.Object) (schema.GroupKind, error) {
	if isNil(ownerType) {
		return schema.GroupKind{}, fmt.Errorf("owner type is nil")
	}
	if gvk := ownerType.GetObjectKind().GroupVersionKind(); gvk.Kind != "" {
		return gvk.GroupKind(), nil
	}
	if scheme == nil {
		return schema.GroupKind{}, fmt.Errorf("owner type %T has no kind set and no scheme was given to look it up", ownerType)
	}
	kinds, _, err := scheme.ObjectKinds(ownerType)
	if err != nil {
		return schema.GroupKind{}, fmt.Errorf("owner type %T: %w", ownerType, err)
	}
	// Expect only 1 kind.  If there is more than one kind this is probably an edge case such as ListOptions.
	if len(kinds) != 1 {
		return schema.GroupKind{}, fmt.Errorf("expected exactly 1 kind for OwnerType %T, but found %s kinds", ownerType, kinds)
	}
	return kinds[0].GroupKind(), nil
}

// getOwnerReconcileRequest looks at object and builds a map of reconcile.Request to reconcile
// owners of object that match e.groupKind.
func (e *enqueueRequestForOwner[object]) getOwnerReconcileRequest(obj object, result map[reconcile.Request]empty) {
	if isNil(obj) {
		return
	}
	// Iterate through the OwnerReferences looking for a match on Group and Kind against what was requested
	// by the user
	for _, ref := range e.getOwnersReferences(obj) {
		// Parse the Group out of the OwnerReference to compare it to the requested owner Group
		refGV, err := schema.ParseGroupVersion(ref.APIVersion)
		if err != nil {
			log("enqueueRequestForOwner").Error(err, "Could not parse OwnerReference APIVersion", "api version", ref.APIVersion)
			return
		}

		// If the OwnerReference Group and Kind match the requested owner, create a Request for the object
		// referred to by the OwnerReference: the Name from the OwnerReference and the Namespace from the
		// object in the event.
		if ref.Kind == e.groupKind.Kind && refGV.Group == e.groupKind.Group {
			request := reconcile.Request{NamespacedName: types.NamespacedName{
				Name: ref.Name,
			}}

			// if owner is not namespaced then we should not set the namespace
			mapping, err := e.mapper.RESTMapping(e.groupKind, refGV.Version)
			if err != nil {
				log("enqueueRequestForOwner").Error(err, "Could not retrieve rest mapping", "kind", e.groupKind)
				return
			}
			if mapping.Scope.Name() != meta.RESTScopeNameRoot {
				request.Namespace = obj.GetNamespace()
			}

			result[request] = empty{}
		}
	}
}

// getOwnersReferences returns the OwnerReferences for an object as specified by the enqueueRequestForOwner
// - if IsController is true: only take the Controller OwnerReference (if found)
// - if IsController is false: take all OwnerReferences.
func (e *enqueueRequestForOwner[object]) getOwnersReferences(obj metav1.Object) []metav1.OwnerReference {
	// If not filtered as Controller only, then use all the OwnerReferences
	if !e.isController {
		return obj.GetOwnerReferences()
	}
	// If filtered to a Controller, only take the Controller OwnerReference
	if ownerRef := metav1.GetControllerOf(obj); ownerRef != nil {
		return []metav1.OwnerReference{*ownerRef}
	}
	// No Controller OwnerReference found
	return nil
}
