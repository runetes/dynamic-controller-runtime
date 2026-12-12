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

// Adapted from controller-runtime v0.25.3 pkg/source/source.go and
// pkg/internal/source/kind.go; stopping a source follows crossplane v2.5.0
// internal/engine/source.go (StoppableSource).

// Package source provides event streams to hook up to Controllers with
// Controller.Watch. Events are used with handler.EventHandlers to enqueue
// reconcile.Requests.
//
// Kind, KindGVK and KindGVR watch a resource through the metadata informers of
// pkg/cache; every Kind source is also a StoppableSource, whose Stop releases
// its own watch while other watches on the same informer keep running.
package source

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/predicate"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

// resolveInterval is how often a Kind source retries mapping its
// GroupVersionKind, as controller-runtime retries getting an informer.
const resolveInterval = 10 * time.Second

// Source is a source of events (e.g. Create, Update, Delete operations on
// Kubernetes Objects, Webhook callbacks, etc) which should be processed by
// event.EventHandlers to enqueue reconcile.Requests.
//
// Use Kind, KindGVK or KindGVR for events originating in the cluster.
//
// Users may build their own Source implementations.
type Source = TypedSource[reconcile.Request]

// TypedSource is a generic source of events (e.g. Create, Update, Delete
// operations on Kubernetes Objects, Webhook callbacks, etc) which should be
// processed by event.EventHandlers to enqueue a request.
type TypedSource[request comparable] interface {
	// Start is internal and should be called only by the Controller to start
	// the source. Start must be non-blocking. The source stops delivering
	// when ctx ends.
	Start(context.Context, workqueue.TypedRateLimitingInterface[request]) error
}

// SyncingSource is a source that needs syncing prior to being usable. The
// controller will call its WaitForSync prior to starting workers.
type SyncingSource = TypedSyncingSource[reconcile.Request]

// TypedSyncingSource is a source that needs syncing prior to being usable.
// The controller will call its WaitForSync prior to starting workers.
type TypedSyncingSource[request comparable] interface {
	TypedSource[request]
	WaitForSync(ctx context.Context) error
}

// StoppableSource is a source the controller can stop on its own, before the
// context given to Start ends. Controller.Unwatch calls Stop.
type StoppableSource interface {
	// Stop stops delivering events and returns once the source has released
	// what it holds. Stop before Start, or a second Stop, does nothing.
	Stop() error
}

// ReplacingSource is a source that can start while the sources of the controller
// it replaces still run, and then skip what they already delivered. Kind sources
// are ReplacingSources.
type ReplacingSource = TypedReplacingSource[reconcile.Request]

// TypedReplacingSource is a TypedSource that can take over from other sources.
type TypedReplacingSource[request comparable] interface {
	TypedSource[request]
	// StartReplacing is Start for a source whose controller replaces another:
	// prev are the running sources of the replaced controller. A Kind source
	// then skips the initial-list add of each object that a prev Kind source on
	// the same resource already delivered at the same resource version
	// (cache.SkipDeliveredTo); objects the previous controller did not see, and
	// resources it did not watch, are delivered in full.
	StartReplacing(ctx context.Context, queue workqueue.TypedRateLimitingInterface[request], prev []TypedSource[request]) error
}

// Kind creates a SyncingSource that watches the resource of obj's
// GroupVersionKind, read from obj's TypeMeta and mapped to a resource through
// cache.RESTMapper(). Events carry *metav1.PartialObjectMetadata, so object
// must be an interface such as client.Object, or *metav1.PartialObjectMetadata;
// Start fails otherwise. The source is also a StoppableSource.
func Kind[object client.Object](
	cache cache.Cache,
	obj object,
	handler handler.TypedEventHandler[object, reconcile.Request],
	predicates ...predicate.TypedPredicate[object],
) SyncingSource {
	return TypedKind(cache, obj, handler, predicates...)
}

// TypedKind creates a TypedSyncingSource for obj's kind; see Kind.
func TypedKind[object client.Object, request comparable](
	cache cache.Cache,
	obj object,
	handler handler.TypedEventHandler[object, request],
	predicates ...predicate.TypedPredicate[object],
) TypedSyncingSource[request] {
	k := &kind[object, request]{cache: cache, handler: handler, predicates: predicates}
	if !isNil(obj) {
		k.gvk = obj.GetObjectKind().GroupVersionKind()
	}
	return k
}

// KindGVK creates a SyncingSource that watches the resource of gvk, mapped
// through cache.RESTMapper(). The source is also a StoppableSource.
func KindGVK(
	cache cache.Cache,
	gvk schema.GroupVersionKind,
	handler handler.EventHandler,
	predicates ...predicate.Predicate,
) SyncingSource {
	return &kind[client.Object, reconcile.Request]{cache: cache, gvk: gvk, handler: handler, predicates: predicates}
}

// KindGVR creates a SyncingSource that watches gvr directly, without a
// mapper. The source is also a StoppableSource.
func KindGVR(
	cache cache.Cache,
	gvr schema.GroupVersionResource,
	handler handler.EventHandler,
	predicates ...predicate.Predicate,
) SyncingSource {
	return &kind[client.Object, reconcile.Request]{cache: cache, gvr: gvr, handler: handler, predicates: predicates}
}

// WithLabelSelector restricts a Kind, KindGVK, KindGVR or TypedKind source to
// the objects sel matches: the API server applies it on the informer's list and
// watch (cache.WithLabelSelector), so other objects cost no traffic. It is an
// addition: upstream's sources take predicates only, and a predicate would
// still list and watch every object. Call it before Start; it returns src, and
// an error for a source that is not one of those. A nil or empty selector
// changes nothing.
func WithLabelSelector[S any](src S, sel labels.Selector) (S, error) {
	selectable, ok := any(src).(interface{ setLabelSelector(labels.Selector) })
	if !ok {
		return src, fmt.Errorf("%T does not take a label selector: only Kind sources do", src)
	}
	selectable.setLabelSelector(sel)
	return src, nil
}

// kind watches one resource through the cache. Exactly one of gvk and gvr is
// set.
type kind[object client.Object, request comparable] struct {
	cache      cache.Cache
	gvk        schema.GroupVersionKind
	gvr        schema.GroupVersionResource
	handler    handler.TypedEventHandler[object, request]
	predicates []predicate.TypedPredicate[object]
	// selector is the label selector of the watch, empty for none; guarded by mu.
	selector labels.Selector

	mu sync.Mutex
	// current is the latest run, nil before the first Start.
	current *kindRun
}

// kindRun is one Start of a kind source, from Start until its watch is
// released.
type kindRun struct {
	cancel context.CancelFunc
	// startedErr receives the error that ended the start, or is closed once
	// the handler has the initial list.
	startedErr chan error
	// done is closed once the watch is released, or once a failed start ended.
	done       chan struct{}
	releaseErr error // written before done is closed
	// prev are the sources this run replaces, nil for a plain Start.
	prev []any
	// reg is the cache registration while the run holds one; guarded by the
	// source's mu.
	reg *cache.Registration
}

var (
	_ SyncingSource     = &kind[client.Object, reconcile.Request]{}
	_ StoppableSource   = &kind[client.Object, reconcile.Request]{}
	_ ReplacingSource   = &kind[client.Object, reconcile.Request]{}
	_ registrationOwner = &kind[client.Object, reconcile.Request]{}
)

// registrationOwner is a source that may hold a cache registration.
type registrationOwner interface {
	registration() *cache.Registration
}

// registration is the cache registration of the running watch, nil when there
// is none.
func (k *kind[object, request]) registration() *cache.Registration {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.current == nil {
		return nil
	}
	return k.current.reg
}

func (k *kind[object, request]) validate() error {
	if isNil(k.cache) {
		return errors.New("must create Kind with a non-nil cache")
	}
	if isNil(k.handler) {
		return errors.New("must create Kind with non-nil handler")
	}
	if k.gvr.Empty() && k.gvk.Empty() {
		return errors.New("must create Kind with an object whose TypeMeta sets its GroupVersionKind, a GroupVersionKind or a GroupVersionResource")
	}
	if _, ok := any(&metav1.PartialObjectMetadata{}).(object); !ok {
		return fmt.Errorf("must create Kind with an object type that holds the *v1.PartialObjectMetadata the metadata informers deliver, such as client.Object, not %s",
			reflect.TypeFor[object]())
	}
	return nil
}

// Start acquires the watch in the background; WaitForSync reports when the
// handler has the initial list. The watch is released when ctx ends or on Stop.
// Once released, the source can start again, so a restarted controller reuses
// it.
func (k *kind[object, request]) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[request]) error {
	return k.start(ctx, queue, nil)
}

// StartReplacing implements ReplacingSource.
func (k *kind[object, request]) StartReplacing(ctx context.Context, queue workqueue.TypedRateLimitingInterface[request], prev []TypedSource[request]) error {
	owners := make([]any, len(prev))
	for i, p := range prev {
		owners[i] = p
	}
	return k.start(ctx, queue, owners)
}

func (k *kind[object, request]) start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[request], prev []any) error {
	if err := k.validate(); err != nil {
		return err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.current != nil && !closed(k.current.done) {
		return fmt.Errorf("%s is already running", k.describeLocked())
	}
	run := &kindRun{
		startedErr: make(chan error, 1), // buffered so that the goroutine never blocks on a WaitForSync nobody calls
		done:       make(chan struct{}),
		prev:       prev,
	}
	ctx, run.cancel = context.WithCancel(ctx)
	k.current = run
	go k.run(ctx, run, queue)
	return nil
}

func (k *kind[object, request]) run(ctx context.Context, run *kindRun, queue workqueue.TypedRateLimitingInterface[request]) {
	defer close(run.done)
	gvr, err := k.resource(ctx)
	if err != nil {
		run.startedErr <- err
		return
	}
	var opts []cache.AcquireOption
	selector := k.labelSelector()
	if selector != nil {
		opts = append(opts, cache.WithLabelSelector(selector))
	}
	if prev := previousRegistration(run.prev, gvr, selector); prev != nil {
		opts = append(opts, cache.SkipDeliveredTo(prev))
	}
	reg, err := k.cache.Acquire(ctx, gvr, newEventHandler(ctx, queue, k.handler, k.predicates), opts...)
	if err != nil {
		run.startedErr <- fmt.Errorf("%s: %w", k, err)
		return
	}
	k.mu.Lock()
	run.reg = reg
	k.mu.Unlock()
	close(run.startedErr)
	<-ctx.Done()
	run.releaseErr = k.cache.Release(reg)
}

func (k *kind[object, request]) setLabelSelector(sel labels.Selector) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.selector = sel
}

// labelSelector is the selector set by WithLabelSelector, nil when it selects
// everything.
func (k *kind[object, request]) labelSelector() labels.Selector {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.selector == nil || k.selector.Empty() {
		return nil
	}
	return k.selector
}

// previousRegistration is the registration of the first of prev that watches
// gvr under selector, nil when none does: another selector is another informer,
// whose delivered objects say nothing about this one's.
func previousRegistration(prev []any, gvr schema.GroupVersionResource, selector labels.Selector) *cache.Registration {
	want := ""
	if selector != nil {
		want = selector.String()
	}
	for _, p := range prev {
		if o, ok := p.(registrationOwner); ok {
			if reg := o.registration(); reg != nil && reg.GVR() == gvr && reg.Selector() == want {
				return reg
			}
		}
	}
	return nil
}

// resource maps the source's kind to a resource, retrying until ctx ends: a
// CRD may be installed after the source starts.
func (k *kind[object, request]) resource(ctx context.Context) (schema.GroupVersionResource, error) {
	if !k.gvr.Empty() {
		return k.gvr, nil
	}
	var (
		gvr     schema.GroupVersionResource
		lastErr error
	)
	err := wait.PollUntilContextCancel(ctx, resolveInterval, true, func(context.Context) (bool, error) {
		mapper := k.cache.RESTMapper()
		mapping, err := mapper.RESTMapping(k.gvk.GroupKind(), k.gvk.Version)
		if err != nil {
			lastErr = err
			klog.Background().WithName("source").WithName("Kind").Error(err,
				"if kind is a CRD, it should be installed before calling Start", "kind", k.gvk)
			if r, ok := mapper.(meta.ResettableRESTMapper); ok {
				r.Reset()
			}
			return false, nil
		}
		gvr = mapping.Resource
		return true, nil
	})
	if err != nil {
		return gvr, fmt.Errorf("map %s to a resource: %w", k.gvk, errors.Join(err, lastErr))
	}
	return gvr, nil
}

// WaitForSync returns once the handler has the initial list, or the start
// error. When ctx ends first, it stops the start and returns nil if ctx was
// cancelled, a timeout error otherwise.
func (k *kind[object, request]) WaitForSync(ctx context.Context) error {
	k.mu.Lock()
	run := k.current
	k.mu.Unlock()
	if run == nil {
		return fmt.Errorf("%s: WaitForSync called before Start", k)
	}
	select {
	case err := <-run.startedErr:
		return err
	case <-ctx.Done():
		run.cancel()
		if errors.Is(ctx.Err(), context.Canceled) {
			return nil
		}
		return fmt.Errorf("timed out waiting for cache to be synced for %s", k)
	}
}

// Stop releases the watch and returns once it is released. Never call it from
// the source's own event handler while it holds the informer's last watch:
// stopping the informer waits for that handler to return.
func (k *kind[object, request]) Stop() error {
	k.mu.Lock()
	run := k.current
	k.mu.Unlock()
	if run == nil {
		return nil
	}
	run.cancel()
	<-run.done
	return run.releaseErr
}

func (k *kind[object, request]) String() string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.describeLocked()
}

// describeLocked is String for a caller holding k.mu.
func (k *kind[object, request]) describeLocked() string {
	what := k.gvk.String()
	if !k.gvr.Empty() {
		what = k.gvr.String()
	}
	if k.selector != nil && !k.selector.Empty() {
		return fmt.Sprintf("kind source: %s (%s)", what, k.selector)
	}
	return fmt.Sprintf("kind source: %s", what)
}

var _ Source = Func(nil)

// Func is a function that implements Source.
type Func = TypedFunc[reconcile.Request]

// TypedFunc is a function that implements TypedSource.
type TypedFunc[request comparable] func(context.Context, workqueue.TypedRateLimitingInterface[request]) error

// Start implements Source.
func (f TypedFunc[request]) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[request]) error {
	return f(ctx, queue)
}

func (f TypedFunc[request]) String() string {
	return fmt.Sprintf("func source: %p", f)
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func isNil(arg any) bool {
	if v := reflect.ValueOf(arg); !v.IsValid() || ((v.Kind() == reflect.Pointer ||
		v.Kind() == reflect.Interface ||
		v.Kind() == reflect.Slice ||
		v.Kind() == reflect.Map ||
		v.Kind() == reflect.Chan ||
		v.Kind() == reflect.Func) && v.IsNil()) {
		return true
	}
	return false
}
