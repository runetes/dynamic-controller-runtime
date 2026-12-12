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

// Adapted from sigs.k8s.io/controller-runtime@v0.25.3 pkg/builder/controller.go
// and pkg/client/apiutil/apimachinery.go (GVKForObject).
// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.

// Package builder wraps other controller-runtime libraries and exposes simple
// patterns for building common Controllers.
//
// For, Owns and Watches take an object whose kind is read from its TypeMeta
// or looked up in the manager's scheme, or a schema.GroupVersionKind for a
// kind with no Go type. Every watch is metadata-only.
package builder

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/klog/v2"

	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/predicate"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

// Builder builds a Controller.
type Builder = TypedBuilder[reconcile.Request]

// TypedBuilder builds a Controller. The request is the request type
// that is passed to the workqueue and then to the Reconciler.
// The workqueue de-duplicates identical requests.
type TypedBuilder[request comparable] struct {
	forInput         ForInput
	ownsInput        []OwnsInput
	rawSources       []source.TypedSource[request]
	watchesInput     []WatchesInput[request]
	mgr              manager.Manager
	globalPredicates []predicate.Predicate
	ctrl             controller.TypedController[request]
	ctrlOptions      controller.TypedOptions[request]
	name             string
}

// ControllerManagedBy returns a new controller builder that will be started by the provided Manager.
func ControllerManagedBy(m manager.Manager) *Builder {
	return TypedControllerManagedBy[reconcile.Request](m)
}

// TypedControllerManagedBy returns a new typed controller builder that will be started by the provided Manager.
func TypedControllerManagedBy[request comparable](m manager.Manager) *TypedBuilder[request] {
	return &TypedBuilder[request]{mgr: m}
}

// ForInput represents the information set by the For method.
type ForInput struct {
	object     any
	predicates []predicate.Predicate
	selector   labels.Selector
	err        error
}

// For defines the type of Object being *reconciled*, and configures the ControllerManagedBy to respond to create / delete /
// update events by *reconciling the object*. object is a client.Object, whose kind is read from its TypeMeta or
// looked up in the manager's scheme, or a schema.GroupVersionKind.
//
// This is the equivalent of calling
// Watches(object, &handler.EnqueueRequestForObject{}). No predicate is added by default.
func (blder *TypedBuilder[request]) For(object any, opts ...ForOption) *TypedBuilder[request] {
	if blder.forInput.object != nil {
		blder.forInput.err = fmt.Errorf("For(...) should only be called once, could not assign multiple objects for reconciliation")
		return blder
	}
	input := ForInput{object: object}
	for _, opt := range opts {
		opt.ApplyToFor(&input)
	}

	blder.forInput = input
	return blder
}

// OwnsInput represents the information set by Owns method.
type OwnsInput struct {
	matchEveryOwner bool
	object          any
	predicates      []predicate.Predicate
	selector        labels.Selector
}

// Owns defines types of Objects being *generated* by the ControllerManagedBy, and configures the ControllerManagedBy to respond to
// create / delete / update events by *reconciling the owner object*. object is a client.Object or a
// schema.GroupVersionKind, as in For.
//
// The default behavior reconciles only the first controller-type OwnerReference of the given type.
// Use Owns(object, builder.MatchEveryOwner) to reconcile all owners.
//
// By default, this is the equivalent of calling
// Watches(object, handler.EnqueueRequestForOwnerGVK(mapper, forGVK, handler.OnlyControllerOwner())).
func (blder *TypedBuilder[request]) Owns(object any, opts ...OwnsOption) *TypedBuilder[request] {
	input := OwnsInput{object: object}
	for _, opt := range opts {
		opt.ApplyToOwns(&input)
	}

	blder.ownsInput = append(blder.ownsInput, input)
	return blder
}

type untypedWatchesInput interface {
	setPredicates([]predicate.Predicate)
	setLabelSelector(labels.Selector)
}

// WatchesInput represents the information set by Watches method.
type WatchesInput[request comparable] struct {
	obj        any
	handler    handler.TypedEventHandler[client.Object, request]
	predicates []predicate.Predicate
	selector   labels.Selector
}

func (w *WatchesInput[request]) setLabelSelector(sel labels.Selector) {
	w.selector = sel
}

func (w *WatchesInput[request]) setPredicates(predicates []predicate.Predicate) {
	w.predicates = predicates
}

// Watches defines the type of Object to watch, and configures the ControllerManagedBy to respond to create / delete /
// update events by *reconciling the object* with the given EventHandler. object is a client.Object or a
// schema.GroupVersionKind, as in For.
//
// This is the equivalent of calling
// WatchesRawSource(source.TypedKind(cache, object, eventHandler, predicates...)).
func (blder *TypedBuilder[request]) Watches(
	object any,
	eventHandler handler.TypedEventHandler[client.Object, request],
	opts ...WatchesOption,
) *TypedBuilder[request] {
	input := WatchesInput[request]{
		obj:     object,
		handler: eventHandler,
	}
	for _, opt := range opts {
		opt.ApplyToWatches(&input)
	}

	blder.watchesInput = append(blder.watchesInput, input)

	return blder
}

// WatchesMetadata is the same as Watches: every watch of this library is
// metadata-only.
func (blder *TypedBuilder[request]) WatchesMetadata(
	object any,
	eventHandler handler.TypedEventHandler[client.Object, request],
	opts ...WatchesOption,
) *TypedBuilder[request] {
	return blder.Watches(object, eventHandler, opts...)
}

// WatchesRawSource exposes the lower-level ControllerManagedBy Watches functions through the builder.
//
// WatchesRawSource does not respect predicates configured through WithEventFilter.
//
// WatchesRawSource makes it possible to use typed handlers and predicates with `source.Kind` as well as custom source implementations.
func (blder *TypedBuilder[request]) WatchesRawSource(src source.TypedSource[request]) *TypedBuilder[request] {
	blder.rawSources = append(blder.rawSources, src)

	return blder
}

// WithEventFilter sets the event filters, to filter which create/update/delete/generic events eventually
// trigger reconciliations. For example, filtering on whether the resource version has changed.
// Given predicate is added for all watched objects and thus must be able to deal with the type
// of all watched objects.
//
// Defaults to the empty list.
func (blder *TypedBuilder[request]) WithEventFilter(p predicate.Predicate) *TypedBuilder[request] {
	blder.globalPredicates = append(blder.globalPredicates, p)
	return blder
}

// WithOptions overrides the controller options used in doController. Defaults to empty.
func (blder *TypedBuilder[request]) WithOptions(options controller.TypedOptions[request]) *TypedBuilder[request] {
	blder.ctrlOptions = options
	return blder
}

// WithLogConstructor overrides the controller options's LogConstructor.
func (blder *TypedBuilder[request]) WithLogConstructor(logConstructor func(*request) klog.Logger) *TypedBuilder[request] {
	blder.ctrlOptions.LogConstructor = logConstructor
	return blder
}

// Named sets the name of the controller to the given name: the manager starts
// and stops the controller under it (Manager.StartController, StopController).
//
// By default, controllers are named using the lowercase version of their kind.
//
// The name must be unique within the manager.
func (blder *TypedBuilder[request]) Named(name string) *TypedBuilder[request] {
	blder.name = name
	return blder
}

// Complete builds the Application Controller.
func (blder *TypedBuilder[request]) Complete(r reconcile.TypedReconciler[request]) error {
	_, err := blder.Build(r)
	return err
}

// Build builds the Application Controller and returns the Controller it
// created. The controller is added to the manager once every watch is in
// place, so a failed Build leaves no controller behind and its name free.
func (blder *TypedBuilder[request]) Build(r reconcile.TypedReconciler[request]) (controller.TypedController[request], error) {
	if err := blder.prepare(r); err != nil {
		return nil, err
	}
	if err := blder.mgr.Add(blder.ctrl); err != nil {
		return nil, err
	}
	return blder.ctrl, nil
}

// Replace builds the controller like Build, as an alternative to Complete and
// Build, and swaps it for the running controller of the same name
// (Manager.ReplaceController): the name is never free in between, and the
// old controller keeps running when Replace fails. The name is that of Named
// or the lowercase kind of For, and a controller of that name must exist.
// opts are the manager's ReplaceOptions, such as manager.WithReconcileAll.
//
// Never call Replace from the Reconcile of the controller it replaces:
// stopping that controller waits for the reconcile to return.
func (blder *TypedBuilder[request]) Replace(r reconcile.TypedReconciler[request], opts ...manager.ReplaceOption) error {
	if err := blder.prepare(r); err != nil {
		return err
	}
	named, ok := blder.ctrl.(manager.NamedRunnable)
	if !ok {
		return fmt.Errorf("%T is not a manager.NamedRunnable", blder.ctrl)
	}
	return blder.mgr.ReplaceController(named.Name(), named, opts...)
}

// AddOrReplace builds the controller like Build, as an alternative to Complete
// and Build, and registers it with Manager.AddOrReplace: it swaps the running
// controller of the same name as Replace does, or adds it, as Build does, when
// no controller has that name. Calls racing on one name never fail on it, and
// a failed AddOrReplace (a build error included) leaves the old controller
// registered. The name is that of Named or the lowercase kind of For; opts are
// the manager's ReplaceOptions, such as manager.WithReconcileAll, which need a
// controller that can skip what its predecessor received (every one from this
// package).
//
// Never call AddOrReplace from the Reconcile of the controller it replaces:
// stopping that controller waits for the reconcile to return.
func (blder *TypedBuilder[request]) AddOrReplace(r reconcile.TypedReconciler[request], opts ...manager.ReplaceOption) error {
	if err := blder.prepare(r); err != nil {
		return err
	}
	return blder.mgr.AddOrReplace(blder.ctrl, opts...)
}

// prepare builds blder.ctrl with every watch set, not yet known to the manager.
func (blder *TypedBuilder[request]) prepare(r reconcile.TypedReconciler[request]) error {
	if isNil(r) {
		return fmt.Errorf("must provide a non-nil Reconciler")
	}
	if blder.mgr == nil {
		return fmt.Errorf("must provide a non-nil Manager")
	}
	if blder.forInput.err != nil {
		return blder.forInput.err
	}

	srcs, err := blder.doWatch()
	if err != nil {
		return err
	}

	if err := blder.doController(r); err != nil {
		return err
	}
	for _, src := range srcs {
		if _, err := blder.ctrl.Watch(src); err != nil {
			return err
		}
	}
	return nil
}

// doWatch returns the sources of every For, Owns, Watches and
// WatchesRawSource, or the first error in them.
func (blder *TypedBuilder[request]) doWatch() ([]source.TypedSource[request], error) {
	var srcs []source.TypedSource[request]

	// Reconcile type
	var forGVK schema.GroupVersionKind
	if blder.forInput.object != nil {
		var err error
		if forGVK, err = blder.gvkFor(blder.forInput.object); err != nil {
			return nil, err
		}
		hdler, err := requestHandler[request](&handler.EnqueueRequestForObject{})
		if err != nil {
			return nil, err
		}
		src, err := blder.kind(forGVK, hdler, blder.forInput.predicates, blder.forInput.selector)
		if err != nil {
			return nil, err
		}
		srcs = append(srcs, src)
	}

	// Watches the managed types
	if len(blder.ownsInput) > 0 && blder.forInput.object == nil {
		return nil, errors.New("Owns() can only be used together with For()")
	}
	for _, own := range blder.ownsInput {
		gvk, err := blder.gvkFor(own.object)
		if err != nil {
			return nil, err
		}
		opts := []handler.OwnerOption{}
		if !own.matchEveryOwner {
			opts = append(opts, handler.OnlyControllerOwner())
		}
		hdler, err := requestHandler[request](handler.EnqueueRequestForOwnerGVK(blder.mgr.GetRESTMapper(), forGVK, opts...))
		if err != nil {
			return nil, err
		}
		src, err := blder.kind(gvk, hdler, own.predicates, own.selector)
		if err != nil {
			return nil, err
		}
		srcs = append(srcs, src)
	}

	// Do the watch requests
	if len(blder.watchesInput) == 0 && blder.forInput.object == nil && len(blder.rawSources) == 0 {
		return nil, errors.New("there are no watches configured, controller will never get triggered. Use For(), Owns(), Watches() or WatchesRawSource() to set them up")
	}
	for _, w := range blder.watchesInput {
		gvk, err := blder.gvkFor(w.obj)
		if err != nil {
			return nil, err
		}
		if isNil(w.handler) {
			return nil, fmt.Errorf("Watches(%s) must have a non-nil handler", gvk)
		}
		src, err := blder.kind(gvk, w.handler, w.predicates, w.selector)
		if err != nil {
			return nil, err
		}
		srcs = append(srcs, src)
	}
	for _, src := range blder.rawSources {
		if isNil(src) {
			return nil, errors.New("WatchesRawSource() must have a non-nil source")
		}
	}
	return append(srcs, blder.rawSources...), nil
}

// kind returns the metadata-only source of gvk with the global predicates
// followed by predicates, restricted to selector when it is not nil.
func (blder *TypedBuilder[request]) kind(gvk schema.GroupVersionKind, hdler handler.TypedEventHandler[client.Object, request], predicates []predicate.Predicate, selector labels.Selector) (source.TypedSource[request], error) {
	allPredicates := append([]predicate.Predicate(nil), blder.globalPredicates...)
	allPredicates = append(allPredicates, predicates...)
	obj := &metav1.PartialObjectMetadata{}
	obj.SetGroupVersionKind(gvk)
	src := source.TypedKind[client.Object, request](blder.mgr.GetCache(), obj, hdler, allPredicates...)
	return source.WithLabelSelector[source.TypedSource[request]](src, selector)
}

// requestHandler returns h, which enqueues reconcile.Requests, as a handler of
// the builder's request type: For and Owns only work with reconcile.Request.
func requestHandler[request comparable](h handler.EventHandler) (handler.TypedEventHandler[client.Object, request], error) {
	typed, ok := any(h).(handler.TypedEventHandler[client.Object, request])
	if !ok {
		return nil, fmt.Errorf("For() and Owns() can only be used with reconcile.Request, got %T", *new(request))
	}
	return typed, nil
}

// gvkFor returns the kind of object, a schema.GroupVersionKind or a
// client.Object.
func (blder *TypedBuilder[request]) gvkFor(object any) (schema.GroupVersionKind, error) {
	switch o := object.(type) {
	case schema.GroupVersionKind:
		if o.Kind == "" {
			return o, fmt.Errorf("GroupVersionKind %q has no kind", o)
		}
		return o, nil
	case client.Object:
		if isNil(o) {
			return schema.GroupVersionKind{}, fmt.Errorf("%T is nil", o)
		}
		return gvkForObject(o, blder.mgr.GetScheme())
	default:
		return schema.GroupVersionKind{}, fmt.Errorf("%T is neither a client.Object nor a schema.GroupVersionKind", object)
	}
}

// gvkForObject returns the kind in obj's TypeMeta when set, otherwise its
// single kind in scheme. A metadata or unstructured object must set its kind.
func gvkForObject(obj client.Object, scheme *runtime.Scheme) (schema.GroupVersionKind, error) {
	if gvk := obj.GetObjectKind().GroupVersionKind(); gvk.Kind != "" {
		return gvk, nil
	}
	switch obj.(type) {
	case *metav1.PartialObjectMetadata, runtime.Unstructured:
		return schema.GroupVersionKind{}, fmt.Errorf("%T has no kind set in its TypeMeta", obj)
	}
	kinds, _, err := scheme.ObjectKinds(obj)
	if err != nil {
		return schema.GroupVersionKind{}, err
	}
	if len(kinds) != 1 {
		return schema.GroupVersionKind{}, fmt.Errorf("%T matches several kinds of the scheme: %v; set its TypeMeta or pass a GroupVersionKind", obj, kinds)
	}
	return kinds[0], nil
}

func (blder *TypedBuilder[request]) getControllerName(gvk schema.GroupVersionKind, hasGVK bool) (string, error) {
	if blder.name != "" {
		return blder.name, nil
	}
	if !hasGVK {
		return "", errors.New("one of For() or Named() must be called")
	}
	return strings.ToLower(gvk.Kind), nil
}

// doController builds the controller, not yet added to the manager.
func (blder *TypedBuilder[request]) doController(r reconcile.TypedReconciler[request]) error {
	ctrlOptions := blder.ctrlOptions
	if !isNil(ctrlOptions.Reconciler) {
		return errors.New("reconciler was set via WithOptions() and via Build() or Complete()")
	}
	ctrlOptions.Reconciler = r

	// Retrieve the GVK from the object we're reconciling
	// to pre-populate logger information, and to optionally generate a default name.
	var gvk schema.GroupVersionKind
	hasGVK := blder.forInput.object != nil
	if hasGVK {
		var err error
		if gvk, err = blder.gvkFor(blder.forInput.object); err != nil {
			return err
		}
	}

	controllerName, err := blder.getControllerName(gvk, hasGVK)
	if err != nil {
		return err
	}

	if ctrlOptions.Logger.GetSink() == nil {
		ctrlOptions.Logger = blder.mgr.GetLogger()
	}
	// Setup the logger.
	if ctrlOptions.LogConstructor == nil {
		log := ctrlOptions.Logger.WithValues(
			"controller", controllerName,
		)
		if hasGVK {
			log = log.WithValues(
				"controllerGroup", gvk.Group,
				"controllerKind", gvk.Kind,
			)
		}

		ctrlOptions.LogConstructor = func(in *request) klog.Logger {
			log := log

			if req, ok := any(in).(*reconcile.Request); ok && req != nil {
				if hasGVK {
					log = log.WithValues(gvk.Kind, klog.KRef(req.Namespace, req.Name))
				}
				log = log.WithValues(
					"namespace", req.Namespace, "name", req.Name,
				)
			}
			return log
		}
	}

	blder.ctrl, err = controller.NewTypedUnmanaged(controllerName, ctrlOptions)
	return err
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
