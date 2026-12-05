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

// Adapted from sigs.k8s.io/controller-runtime@v0.25.3 pkg/handler/enqueue.go.
// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.

package handler

import (
	"context"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"

	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/event"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

var _ EventHandler = &EnqueueRequestForObject{}

// EnqueueRequestForObject enqueues a Request containing the Name and Namespace of the object that is the source of the Event.
// (e.g. the created / deleted / updated objects Name and Namespace). handler.EnqueueRequestForObject is used by almost all
// Controllers that have associated Resources (e.g. CRDs) to reconcile the associated Resource.
type EnqueueRequestForObject = TypedEnqueueRequestForObject[client.Object]

// TypedEnqueueRequestForObject enqueues a Request containing the Name and Namespace of the object that is the source
// of the Event. See EnqueueRequestForObject.
type TypedEnqueueRequestForObject[object client.Object] struct{}

func requestFor(obj client.Object) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{
		Name:      obj.GetName(),
		Namespace: obj.GetNamespace(),
	}}
}

// Create implements EventHandler.
func (e *TypedEnqueueRequestForObject[T]) Create(_ context.Context, evt event.TypedCreateEvent[T], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if isNil(evt.Object) {
		log("EnqueueRequestForObject").Error(nil, "CreateEvent received with no metadata", "event", evt)
		return
	}
	q.Add(requestFor(evt.Object))
}

// Update implements EventHandler.
func (e *TypedEnqueueRequestForObject[T]) Update(_ context.Context, evt event.TypedUpdateEvent[T], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	switch {
	case !isNil(evt.ObjectNew):
		q.Add(requestFor(evt.ObjectNew))
	case !isNil(evt.ObjectOld):
		q.Add(requestFor(evt.ObjectOld))
	default:
		log("EnqueueRequestForObject").Error(nil, "UpdateEvent received with no metadata", "event", evt)
	}
}

// Delete implements EventHandler.
func (e *TypedEnqueueRequestForObject[T]) Delete(_ context.Context, evt event.TypedDeleteEvent[T], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if isNil(evt.Object) {
		log("EnqueueRequestForObject").Error(nil, "DeleteEvent received with no metadata", "event", evt)
		return
	}
	q.Add(requestFor(evt.Object))
}

// Generic implements EventHandler.
func (e *TypedEnqueueRequestForObject[T]) Generic(_ context.Context, evt event.TypedGenericEvent[T], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if isNil(evt.Object) {
		log("EnqueueRequestForObject").Error(nil, "GenericEvent received with no metadata", "event", evt)
		return
	}
	q.Add(requestFor(evt.Object))
}
