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

// Adapted from controller-runtime v0.25.3 pkg/controller/controller.go and
// pkg/internal/controller/controller.go; removing a watch from a running
// controller follows crossplane v2.5.0 internal/engine (StoppableSource).

// Package controller provides types and functions for building Controllers.
// Controllers implement Kubernetes APIs.
//
// Unlike controller-runtime's, a controller's watches can be removed while it
// runs: Watch returns a WatchHandle, and Unwatch stops that one source.
package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

// errReconciliationTimeout is the cause of a reconcile context that hit
// Options.ReconciliationTimeout.
var errReconciliationTimeout = errors.New("reconciliation timeout")

// Options are the arguments for creating a new Controller.
type Options = TypedOptions[reconcile.Request]

// TypedOptions are the arguments for creating a new Controller.
type TypedOptions[request comparable] struct {
	// MaxConcurrentReconciles is the maximum number of concurrent
	// reconciliations that can be run. Defaults to 1. The workqueue never hands
	// the same item to two workers at once.
	MaxConcurrentReconciles int

	// CacheSyncTimeout refers to the time limit set to wait for syncing a
	// source, at Start and in a Watch on a running controller. Defaults to 2
	// minutes if not set.
	CacheSyncTimeout time.Duration

	// RecoverPanic indicates whether the panic caused by reconcile should be
	// recovered, as an error. Defaults to true.
	RecoverPanic *bool

	// NeedLeaderElection indicates whether the controller needs to use leader
	// election. Defaults to true.
	NeedLeaderElection *bool

	// Reconciler reconciles an object.
	Reconciler reconcile.TypedReconciler[request]

	// RateLimiter is used to limit how frequently requests may be queued.
	// Defaults to workqueue.DefaultTypedControllerRateLimiter, which has both
	// overall and per-item rate limiting.
	RateLimiter workqueue.TypedRateLimiter[request]

	// NewQueue constructs the queue for this controller once the controller is
	// ready to start. It gets the controller name and the RateLimiter option
	// (defaulted if necessary). Defaults to NewTypedRateLimitingQueueWithConfig.
	NewQueue func(controllerName string, rateLimiter workqueue.TypedRateLimiter[request]) workqueue.TypedRateLimitingInterface[request]

	// Logger will be used to build a default LogConstructor if unset.
	// Defaults to klog.Background(). klog.Logger is logr.Logger.
	Logger klog.Logger

	// LogConstructor is used to construct a logger used for this controller
	// and passed to each reconciliation via the context field. It must handle
	// a nil request.
	LogConstructor func(request *request) klog.Logger

	// ReconciliationTimeout is used as the timeout passed to the context of
	// each Reconcile call. By default, there is no timeout.
	ReconciliationTimeout time.Duration
}

// Controller implements an API. A Controller manages a work queue fed
// reconcile.Requests from source.Sources. Work is performed through the
// reconcile.Reconciler for each enqueued item.
type Controller = TypedController[reconcile.Request]

// TypedController implements an API.
type TypedController[request comparable] interface {
	// Reconciler is called to reconcile an object by Namespace/Name.
	reconcile.TypedReconciler[request]

	// Watch watches the provided Source and returns the handle Unwatch takes.
	// Before Start the source is held until Start. On a running controller
	// the source starts at once, and Watch returns once a SyncingSource has
	// synced, or with its error (and nothing left watching).
	Watch(src source.TypedSource[request]) (WatchHandle, error)

	// Unwatch stops the watch h: it ends the context its source was started
	// with and calls Stop on a source.StoppableSource, returning once that
	// Stop has. Requests the source already queued are still reconciled. A
	// handle that is not (or no longer) watched is a no-op.
	//
	// Never call Unwatch from an event handler or predicate of a source
	// whose informer it would stop: stopping the informer waits for that
	// handler to return. Calling it from Reconcile is safe.
	Unwatch(h WatchHandle) error

	// Start starts the controller. Start blocks until the context is closed
	// or a source fails to start. Once the context is closed it stops every
	// watch, waits for in-flight reconciles to finish and returns. A
	// controller starts once.
	Start(ctx context.Context) error

	// GetLogger returns this controller logger prefilled with basic information.
	GetLogger() klog.Logger
}

// WatchHandle identifies one Watch of one controller. The zero value
// identifies no watch.
type WatchHandle struct{ id uint64 }

// NewUnmanaged returns a new controller without adding it to a manager. The
// caller is responsible for starting the returned controller.
func NewUnmanaged(name string, options Options) (Controller, error) {
	return NewTypedUnmanaged(name, options)
}

// NewTypedUnmanaged returns a new typed controller without adding it to a manager.
func NewTypedUnmanaged[request comparable](name string, options TypedOptions[request]) (TypedController[request], error) {
	if isNil(options.Reconciler) {
		return nil, errors.New("must specify Reconciler")
	}
	if len(name) == 0 {
		return nil, errors.New("must specify Name for Controller")
	}

	if options.LogConstructor == nil {
		log := options.Logger
		if log.GetSink() == nil {
			log = klog.Background()
		}
		log = log.WithValues("controller", name)
		options.LogConstructor = func(in *request) klog.Logger {
			log := log
			if req, ok := any(in).(*reconcile.Request); ok && req != nil {
				log = log.WithValues(
					"object", klog.KRef(req.Namespace, req.Name),
					"namespace", req.Namespace, "name", req.Name,
				)
			}
			return log
		}
	}
	if options.MaxConcurrentReconciles <= 0 {
		options.MaxConcurrentReconciles = 1
	}
	if options.CacheSyncTimeout == 0 {
		options.CacheSyncTimeout = 2 * time.Minute
	}
	if options.RateLimiter == nil {
		options.RateLimiter = workqueue.DefaultTypedControllerRateLimiter[request]()
	}
	if options.NewQueue == nil {
		options.NewQueue = func(controllerName string, rateLimiter workqueue.TypedRateLimiter[request]) workqueue.TypedRateLimitingInterface[request] {
			return workqueue.NewTypedRateLimitingQueueWithConfig(rateLimiter, workqueue.TypedRateLimitingQueueConfig[request]{
				Name: controllerName,
			})
		}
	}

	return &typedController[request]{
		name:                    name,
		do:                      options.Reconciler,
		rateLimiter:             options.RateLimiter,
		newQueue:                options.NewQueue,
		maxConcurrentReconciles: options.MaxConcurrentReconciles,
		cacheSyncTimeout:        options.CacheSyncTimeout,
		logConstructor:          options.LogConstructor,
		recoverPanic:            options.RecoverPanic,
		leaderElected:           options.NeedLeaderElection,
		reconciliationTimeout:   options.ReconciliationTimeout,
		watches:                 map[uint64]*watch[request]{},
	}, nil
}

type typedController[request comparable] struct {
	name                    string
	do                      reconcile.TypedReconciler[request]
	rateLimiter             workqueue.TypedRateLimiter[request]
	newQueue                func(string, workqueue.TypedRateLimiter[request]) workqueue.TypedRateLimitingInterface[request]
	maxConcurrentReconciles int
	cacheSyncTimeout        time.Duration
	logConstructor          func(*request) klog.Logger
	recoverPanic            *bool
	leaderElected           *bool
	reconciliationTimeout   time.Duration

	mu      sync.Mutex
	started bool
	stopped bool
	// ctx is the context of the running controller, parent of every watch's.
	ctx     context.Context
	queue   workqueue.TypedRateLimitingInterface[request]
	lastID  uint64
	watches map[uint64]*watch[request]
}

// watch is one source of the controller.
type watch[request comparable] struct {
	src source.TypedSource[request]
	// cancel ends the context the source starts with; written under the
	// controller's mu before the source starts, nil while the controller has
	// not started.
	cancel context.CancelFunc

	mu      sync.Mutex // serialises starting and stopping src
	started bool
	stopped bool
}

// Reconcile implements reconcile.Reconciler.
func (c *typedController[request]) Reconcile(ctx context.Context, req request) (_ reconcile.Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			if c.recoverPanic == nil || *c.recoverPanic {
				err = fmt.Errorf("panic: %v [recovered]", r)
				return
			}
			klog.FromContext(ctx).Info(fmt.Sprintf("Observed a panic in reconciler: %v", r))
			panic(r)
		}
	}()

	if c.reconciliationTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, c.reconciliationTimeout, errReconciliationTimeout)
		defer cancel()
	}
	return c.do.Reconcile(ctx, req)
}

// Watch implements controller.Controller.
func (c *typedController[request]) Watch(src source.TypedSource[request]) (WatchHandle, error) {
	if isNil(src) {
		return WatchHandle{}, errors.New("must specify a non-nil source")
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return WatchHandle{}, fmt.Errorf("controller %s is stopped", c.name)
	}
	c.lastID++
	h := WatchHandle{id: c.lastID}
	w := &watch[request]{src: src}
	c.watches[h.id] = w
	if !c.started {
		c.mu.Unlock()
		return h, nil
	}
	ctx := c.watchContextLocked(w)
	c.mu.Unlock()

	if err := c.startWatch(ctx, w); err != nil {
		c.mu.Lock()
		delete(c.watches, h.id)
		c.mu.Unlock()
		return WatchHandle{}, errors.Join(err, w.stop())
	}
	return h, nil
}

// Unwatch implements controller.Controller.
func (c *typedController[request]) Unwatch(h WatchHandle) error {
	c.mu.Lock()
	w, ok := c.watches[h.id]
	delete(c.watches, h.id)
	c.mu.Unlock()
	if !ok {
		return nil
	}
	return w.stop()
}

// NeedLeaderElection implements the manager.LeaderElectionRunnable interface.
func (c *typedController[request]) NeedLeaderElection() bool {
	if c.leaderElected == nil {
		return true
	}
	return *c.leaderElected
}

// GetLogger returns this controller's logger.
func (c *typedController[request]) GetLogger() klog.Logger {
	return c.logConstructor(nil)
}

// Start implements controller.Controller.
func (c *typedController[request]) Start(ctx context.Context) error {
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return errors.New("controller was started more than once. This is likely to be caused by being added to a manager multiple times")
	}
	c.started = true
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c.ctx = ctx
	c.queue = c.newQueue(c.name, c.rateLimiter)
	pending := make(map[*watch[request]]context.Context, len(c.watches))
	for _, w := range c.watches {
		pending[w] = c.watchContextLocked(w)
	}
	c.mu.Unlock()

	go func() {
		<-ctx.Done()
		c.queue.ShutDown()
	}()

	// Launch the sources before the workers, so that the first reconciles see
	// every source synced.
	if err := c.startWatches(pending); err != nil {
		cancel()
		return errors.Join(err, c.stopWatches())
	}

	log := c.logConstructor(nil)
	log.Info("Starting workers", "worker count", c.maxConcurrentReconciles)
	var workers sync.WaitGroup
	for range c.maxConcurrentReconciles {
		workers.Go(func() {
			for c.processNextWorkItem(ctx) {
			}
		})
	}

	<-ctx.Done()
	log.Info("Shutdown signal received, stopping watches and waiting for all workers to finish")
	if err := c.stopWatches(); err != nil {
		log.Error(err, "Could not stop every watch")
	}
	workers.Wait()
	log.Info("All workers finished")
	return nil
}

// watchContextLocked returns the context w starts with, and records how to
// end it. c.mu must be held.
func (c *typedController[request]) watchContextLocked(w *watch[request]) context.Context {
	ctx, cancel := context.WithCancel(c.ctx)
	w.cancel = cancel
	return ctx
}

func (c *typedController[request]) startWatches(pending map[*watch[request]]context.Context) error {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for w, ctx := range pending {
		wg.Go(func() {
			if err := c.startWatch(ctx, w); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// startWatch starts w's source with ctx and waits for a SyncingSource to sync.
// A source stopped before it started is not started.
func (c *typedController[request]) startWatch(ctx context.Context, w *watch[request]) error {
	log := c.logConstructor(nil).WithValues("source", sourceName(w.src))
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return nil
	}
	log.Info("Starting EventSource")
	err := w.src.Start(ctx, c.queue)
	w.started = err == nil
	w.mu.Unlock()
	if err != nil {
		return err
	}

	syncing, ok := w.src.(source.TypedSyncingSource[request])
	if !ok {
		return nil
	}
	syncCtx, cancel := context.WithTimeout(ctx, c.cacheSyncTimeout)
	defer cancel()
	if err := syncing.WaitForSync(syncCtx); err != nil {
		err = fmt.Errorf("failed to wait for %s caches to sync %s: %w", c.name, sourceName(w.src), err)
		log.Error(err, "Could not wait for Cache to sync")
		return err
	}
	return nil
}

// stopWatches stops every watch, at once, and forbids new ones.
func (c *typedController[request]) stopWatches() error {
	c.mu.Lock()
	c.stopped = true
	ws := slices.Collect(maps.Values(c.watches))
	clear(c.watches)
	c.mu.Unlock()

	errs := make([]error, len(ws))
	var wg sync.WaitGroup
	for i, w := range ws {
		wg.Go(func() { errs[i] = w.stop() })
	}
	wg.Wait()
	return errors.Join(errs...)
}

// stop ends the source's context and, for a started StoppableSource, returns
// once its Stop has. A second stop does nothing.
func (w *watch[request]) stop() error {
	if w.cancel != nil {
		w.cancel()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return nil
	}
	w.stopped = true
	if s, ok := w.src.(source.StoppableSource); ok && w.started {
		return s.Stop()
	}
	return nil
}

// processNextWorkItem reads a single work item off the workqueue and
// processes it. It returns false once the queue is shut down and drained.
func (c *typedController[request]) processNextWorkItem(ctx context.Context) bool {
	req, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	defer c.queue.Done(req)
	c.reconcileHandler(ctx, req)
	return true
}

func (c *typedController[request]) reconcileHandler(ctx context.Context, req request) {
	log := c.logConstructor(&req)
	reconcileID := uuid.NewUUID()
	log = log.WithValues("reconcileID", reconcileID)
	ctx = klog.NewContext(ctx, log)
	ctx = addReconcileID(ctx, reconcileID)

	log.V(5).Info("Reconciling")
	result, err := c.Reconcile(ctx, req)
	switch {
	case err != nil:
		if !errors.Is(err, reconcile.TerminalError(nil)) {
			c.queue.AddRateLimited(req)
		}
		if result.RequeueAfter > 0 || result.Requeue {
			log.Info("Warning: Reconciler returned both a result with either RequeueAfter or Requeue set and a non-nil error. RequeueAfter and Requeue will always be ignored if the error is non-nil.")
		}
		log.Error(err, "Reconciler error")
	case result.RequeueAfter > 0:
		log.V(5).Info(fmt.Sprintf("Reconcile done, requeueing after %s", result.RequeueAfter))
		c.queue.Forget(req)
		c.queue.AddAfter(req, result.RequeueAfter)
	case result.Requeue:
		log.V(5).Info("Reconcile done, requeueing")
		c.queue.AddRateLimited(req)
	default:
		log.V(5).Info("Reconcile successful")
		c.queue.Forget(req)
	}
}

// ReconcileIDFromContext gets the reconcileID from the current context.
func ReconcileIDFromContext(ctx context.Context) types.UID {
	r, ok := ctx.Value(reconcileIDKey{}).(types.UID)
	if !ok {
		return ""
	}
	return r
}

// reconcileIDKey is a context.Context Value key holding a types.UID.
type reconcileIDKey struct{}

func addReconcileID(ctx context.Context, reconcileID types.UID) context.Context {
	return context.WithValue(ctx, reconcileIDKey{}, reconcileID)
}

func sourceName(src any) string {
	if s, ok := src.(fmt.Stringer); ok {
		return s.String()
	}
	return fmt.Sprintf("%T", src)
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
