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

// Adapted from controller-runtime v0.25.3 pkg/internal/source/event_handler.go.

package source

import (
	"context"
	"fmt"

	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/event"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/predicate"
)

var _ toolscache.ResourceEventHandler = &eventHandler[client.Object, any]{}

func newEventHandler[object any, request comparable](
	ctx context.Context,
	queue workqueue.TypedRateLimitingInterface[request],
	handler handler.TypedEventHandler[object, request],
	predicates []predicate.TypedPredicate[object]) *eventHandler[object, request] {
	return &eventHandler[object, request]{
		ctx:        ctx,
		handler:    handler,
		queue:      queue,
		predicates: predicates,
	}
}

// eventHandler adapts a handler.EventHandler to a toolscache.ResourceEventHandler.
type eventHandler[object any, request comparable] struct {
	// ctx is the context of the source that created the event handler,
	// passed on to each handler call.
	ctx context.Context

	handler    handler.TypedEventHandler[object, request]
	queue      workqueue.TypedRateLimitingInterface[request]
	predicates []predicate.TypedPredicate[object]
}

func eventLog() klog.Logger {
	return klog.Background().WithName("source").WithName("EventHandler")
}

// OnAdd creates a CreateEvent and calls Create on the handler.
func (e *eventHandler[object, request]) OnAdd(obj any, isInInitialList bool) {
	c := event.TypedCreateEvent[object]{
		IsInInitialList: isInInitialList,
	}

	if o, ok := obj.(object); ok {
		c.Object = o
	} else {
		eventLog().Error(nil, "OnAdd missing Object",
			"object", obj, "type", fmt.Sprintf("%T", obj))
		return
	}

	for _, p := range e.predicates {
		if !p.Create(c) {
			return
		}
	}

	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	e.handler.Create(ctx, c, e.queue)
}

// OnUpdate creates an UpdateEvent and calls Update on the handler.
func (e *eventHandler[object, request]) OnUpdate(oldObj, newObj any) {
	u := event.TypedUpdateEvent[object]{}

	if o, ok := oldObj.(object); ok {
		u.ObjectOld = o
	} else {
		eventLog().Error(nil, "OnUpdate missing ObjectOld",
			"object", oldObj, "type", fmt.Sprintf("%T", oldObj))
		return
	}

	if o, ok := newObj.(object); ok {
		u.ObjectNew = o
	} else {
		eventLog().Error(nil, "OnUpdate missing ObjectNew",
			"object", newObj, "type", fmt.Sprintf("%T", newObj))
		return
	}

	for _, p := range e.predicates {
		if !p.Update(u) {
			return
		}
	}

	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	e.handler.Update(ctx, u, e.queue)
}

// OnDelete creates a DeleteEvent and calls Delete on the handler. A tombstone
// (toolscache.DeletedFinalStateUnknown) is unwrapped and flagged as
// DeleteStateUnknown.
func (e *eventHandler[object, request]) OnDelete(obj any) {
	d := event.TypedDeleteEvent[object]{}

	if _, ok := obj.(client.Object); !ok {
		tombstone, ok := obj.(toolscache.DeletedFinalStateUnknown)
		if !ok {
			eventLog().Error(nil, "Error decoding objects.  Expected cache.DeletedFinalStateUnknown",
				"type", fmt.Sprintf("%T", obj),
				"object", obj)
			return
		}
		d.DeleteStateUnknown = true
		obj = tombstone.Obj
	}

	if o, ok := obj.(object); ok {
		d.Object = o
	} else {
		eventLog().Error(nil, "OnDelete missing Object",
			"object", obj, "type", fmt.Sprintf("%T", obj))
		return
	}

	for _, p := range e.predicates {
		if !p.Delete(d) {
			return
		}
	}

	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	e.handler.Delete(ctx, d, e.queue)
}
