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
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	ctrlmetrics "github.com/runetes/dynamic-controller-runtime/pkg/internal/controller/metrics"
	// Sets client-go's workqueue metrics provider, as upstream's controller
	// package does through its priority queue.
	_ "github.com/runetes/dynamic-controller-runtime/pkg/internal/metrics"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

var (
	_ manager.NamedRunnable = &typedController[reconcile.Request]{}
	_ manager.Successor     = &typedController[reconcile.Request]{}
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
	// On a controller that is not running the source is held until the next
	// Start. On a running controller the source starts at once, and Watch
	// returns once a SyncingSource has synced, or with its error (and
	// nothing left watching). A controller that stops before the source
	// synced is no error: the source is held until the next Start.
	Watch(src source.TypedSource[request]) (WatchHandle, error)

	// Unwatch stops the watch h: it ends the context its source was started
	// with and calls Stop on a source.StoppableSource, returning once that
	// Stop has, and the source is not started again. Requests the source
	// already queued are still reconciled. A handle that is not (or no
	// longer) watched is a no-op; a handle of another controller is an error.
	//
	// Never call Unwatch from an event handler or predicate of a source
	// whose informer it would stop: stopping the informer waits for that
	// handler to return. Calling it from Reconcile is safe.
	Unwatch(h WatchHandle) error

	// Start starts the controller. Start blocks until the context is closed
	// or a source fails to start; a source still syncing when the context
	// closes has not failed. Once the context is closed it stops every
	// watch, waits for in-flight reconciles to finish and returns. Once
	// Start returned, the controller can start again: it starts every source
	// still watched again, with a new queue, so each source must support
	// being started again after the context of its last Start ended (Kind
	// and Func sources do). Start while running is an error.
	Start(ctx context.Context) error

	// GetLogger returns this controller logger prefilled with basic information.
	GetLogger() klog.Logger
}

// WatchHandle identifies one Watch of one controller. The zero value
// identifies no watch.
type WatchHandle struct {
	id uint64
	// owner is the controller that returned the handle.
	owner any
}

// New returns a new Controller added to the Manager, which starts it (once
// elected, unless Options.NeedLeaderElection is false) and starts and stops it
// by name (Manager.StartController, StopController, RemoveController). The
// name must be unique within mgr.
func New(name string, mgr manager.Manager, options Options) (Controller, error) {
	return NewTyped(name, mgr, options)
}

// NewTyped returns a new typed controller registered with the Manager; see New.
func NewTyped[request comparable](name string, mgr manager.Manager, options TypedOptions[request]) (TypedController[request], error) {
	if options.Logger.GetSink() == nil {
		options.Logger = mgr.GetLogger()
	}
	c, err := NewTypedUnmanaged(name, options)
	if err != nil {
		return nil, err
	}
	if err := mgr.Add(c); err != nil {
		return nil, err
	}
	return c, nil
}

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
		retrying:                map[request]struct{}{},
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

	mu sync.Mutex
	// running is true from Start until it returns.
	running bool
	// live is true while Start runs and has not begun stopping: a new watch
	// starts at once.
	live bool
	// ctx is the context of the running controller, parent of every watch's;
	// queue is the queue of that run.
	ctx   context.Context
	queue workqueue.TypedRateLimitingInterface[request]
	// gen numbers the runs: Start increments it.
	gen     uint64
	lastID  uint64
	watches map[uint64]*watch[request]

	// prepared is true from Prepare until Start or Abort: the watches run under
	// prepCancel's context, queue is the queue the next Start uses, and prev is
	// the controller being replaced.
	prepared   bool
	prepCancel context.CancelFunc
	prev       *typedController[request]

	// handoff is set by the Prepare of the controller replacing this one: once
	// this controller's context ended, its workers hand the requests still
	// queued to handedOver instead of reconciling them with the old parameters.
	// retrying holds the requests awaiting a delayed requeue, which a queue
	// that shuts down drops. Both are guarded by handMu.
	handoff    atomic.Bool
	handMu     sync.Mutex
	handedOver []request
	retrying   map[request]struct{}
}

// watch is one source of the controller.
type watch[request comparable] struct {
	src source.TypedSource[request]
	// cancel ends the context the source starts with; written under the
	// controller's mu before the source starts, nil while the controller has
	// not started.
	cancel context.CancelFunc

	mu sync.Mutex // serialises starting and stopping src
	// gen, started and stopped describe the run of the controller the watch
	// belongs to; Start resets them under the controller's mu. A start for
	// another run is dropped.
	gen     uint64
	started bool
	stopped bool
}

// Reconcile implements reconcile.Reconciler.
func (c *typedController[request]) Reconcile(ctx context.Context, req request) (_ reconcile.Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			ctrlmetrics.ReconcilePanics.WithLabelValues(c.name).Inc()
			if c.recoverPanic == nil || *c.recoverPanic {
				err = fmt.Errorf("panic: %v [recovered]", r)
				return
			}
			klog.FromContext(ctx).Info(fmt.Sprintf("Observed a panic in reconciler: %v", r))
			panic(r)
		}
	}()

	var timeoutCause error
	if c.reconciliationTimeout > 0 {
		timeoutCause = errReconciliationTimeout
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, c.reconciliationTimeout, timeoutCause)
		defer cancel()
	}

	res, err := c.do.Reconcile(ctx, req)

	// Counted only when this wrapper's deadline ended the context, not its
	// parent's cancellation.
	if timeoutCause != nil && ctx.Err() == context.DeadlineExceeded && errors.Is(context.Cause(ctx), timeoutCause) {
		ctrlmetrics.ReconcileTimeouts.WithLabelValues(c.name).Inc()
	}
	return res, err
}

// Watch implements controller.Controller.
func (c *typedController[request]) Watch(src source.TypedSource[request]) (WatchHandle, error) {
	if isNil(src) {
		return WatchHandle{}, errors.New("must specify a non-nil source")
	}
	c.mu.Lock()
	c.lastID++
	h := WatchHandle{id: c.lastID, owner: c}
	w := &watch[request]{src: src, gen: c.gen}
	gen := c.gen
	c.watches[h.id] = w
	if !c.live {
		c.mu.Unlock()
		return h, nil
	}
	ctx := c.watchContextLocked(w)
	queue := c.queue
	c.mu.Unlock()

	if err := c.startWatch(ctx, w, queue, gen, nil); err != nil {
		c.mu.Lock()
		delete(c.watches, h.id)
		c.mu.Unlock()
		return WatchHandle{}, errors.Join(err, w.stop())
	}
	return h, nil
}

// Unwatch implements controller.Controller.
func (c *typedController[request]) Unwatch(h WatchHandle) error {
	if h == (WatchHandle{}) {
		return nil
	}
	if h.owner != any(c) {
		return fmt.Errorf("controller %s: the watch handle belongs to another controller", c.name)
	}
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

// Name implements manager.NamedRunnable: the manager starts and stops the
// controller under this name.
func (c *typedController[request]) Name() string { return c.name }

// GetLogger returns this controller's logger.
func (c *typedController[request]) GetLogger() klog.Logger {
	return c.logConstructor(nil)
}

// Start implements controller.Controller.
func (c *typedController[request]) Start(ctx context.Context) error {
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return fmt.Errorf("controller %s is already running. This is likely to be caused by being added to a manager multiple times", c.name)
	}
	c.running, c.live = true, true
	defer func() {
		c.mu.Lock()
		c.running = false
		c.mu.Unlock()
	}()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c.ctx = ctx
	c.initMetrics()
	var (
		queue   workqueue.TypedRateLimitingInterface[request]
		gen     uint64
		pending map[*watch[request]]context.Context
		carried []request
	)
	if c.prepared {
		// Prepare started the watches, under a context of their own that ends
		// with the manager; stopWatches ends them when this Start does.
		c.prepared = false
		defer c.prepCancel()
		queue, gen = c.queue, c.gen
		carried = c.prev.takeHandoff()
		c.prev = nil
	} else {
		queue = c.newQueue(c.name, c.rateLimiter)
		c.queue = queue
		c.gen++
		gen = c.gen
		c.handMu.Lock()
		c.handedOver, c.retrying = nil, map[request]struct{}{}
		c.handMu.Unlock()
		pending = c.pendingLocked(gen)
	}
	c.mu.Unlock()

	go func() {
		<-ctx.Done()
		queue.ShutDown()
	}()

	// Launch the sources before the workers, so that the first reconciles see
	// every source synced.
	if err := c.startWatches(pending, queue, gen, nil); err != nil {
		cancel()
		return errors.Join(err, c.stopWatches())
	}
	for _, req := range carried {
		queue.Add(req)
	}

	log := c.logConstructor(nil)
	log.Info("Starting workers", "worker count", c.maxConcurrentReconciles)
	var workers sync.WaitGroup
	for range c.maxConcurrentReconciles {
		workers.Go(func() {
			for c.processNextWorkItem(ctx, queue) {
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
	c.handMu.Lock()
	if c.handoff.Load() {
		for req := range c.retrying {
			c.handedOver = append(c.handedOver, req)
		}
	}
	c.handMu.Unlock()
	return nil
}

// pendingLocked readies every watch for run gen and returns the context each
// starts with. c.mu must be held.
func (c *typedController[request]) pendingLocked(gen uint64) map[*watch[request]]context.Context {
	pending := make(map[*watch[request]]context.Context, len(c.watches))
	for _, w := range c.watches {
		w.mu.Lock()
		w.gen, w.started, w.stopped = gen, false, false
		w.mu.Unlock()
		pending[w] = c.watchContextLocked(w)
	}
	return pending
}

// Prepare implements manager.Successor: it starts every watch, with its own
// queue, while prev (a controller of the same request type) still runs, so that
// an informer both use never stops. With ReconcileAll false the Kind sources
// skip what prev's already delivered. The next Start only starts the workers,
// after queueing what prev held back.
func (c *typedController[request]) Prepare(ctx context.Context, prev manager.Runnable, opts manager.ReplaceOptions) error {
	p, ok := prev.(*typedController[request])
	if !ok {
		return fmt.Errorf("controller %s cannot replace a %T: only a controller with the same request type", c.name, prev)
	}
	if p == c {
		return fmt.Errorf("controller %s cannot replace itself", c.name)
	}
	ctx, cancel := context.WithCancel(ctx)
	c.mu.Lock()
	if c.running || c.prepared {
		c.mu.Unlock()
		cancel()
		return fmt.Errorf("controller %s is already running or prepared to replace another", c.name)
	}
	c.ctx = ctx
	queue := c.newQueue(c.name, c.rateLimiter)
	c.queue = queue
	c.gen++
	gen := c.gen
	c.prepared, c.live, c.prev, c.prepCancel = true, true, p, cancel
	pending := c.pendingLocked(gen)
	c.mu.Unlock()

	p.handoff.Store(true)
	var previous []source.TypedSource[request]
	if !opts.ReconcileAll {
		previous = p.sources()
	}
	if err := c.startWatches(pending, queue, gen, previous); err != nil {
		return errors.Join(err, c.Abort())
	}
	return nil
}

// Abort implements manager.Successor.
func (c *typedController[request]) Abort() error {
	c.mu.Lock()
	if !c.prepared {
		c.mu.Unlock()
		return nil
	}
	c.prepared = false
	prev, cancel, queue := c.prev, c.prepCancel, c.queue
	c.prev = nil
	c.mu.Unlock()

	prev.handoff.Store(false)
	err := c.stopWatches()
	cancel()
	queue.ShutDown()
	return err
}

// sources lists the sources of the controller's watches.
func (c *typedController[request]) sources() []source.TypedSource[request] {
	c.mu.Lock()
	defer c.mu.Unlock()
	srcs := make([]source.TypedSource[request], 0, len(c.watches))
	for _, w := range c.watches {
		srcs = append(srcs, w.src)
	}
	return srcs
}

// takeHandoff returns the requests this controller held back for its
// replacement, once its Start returned, and ends the handoff.
func (c *typedController[request]) takeHandoff() []request {
	c.handoff.Store(false)
	c.handMu.Lock()
	defer c.handMu.Unlock()
	reqs := c.handedOver
	c.handedOver = nil
	return reqs
}

// markRetrying records req as waiting for a delayed requeue.
func (c *typedController[request]) markRetrying(req request) {
	c.handMu.Lock()
	c.retrying[req] = struct{}{}
	c.handMu.Unlock()
}

// watchContextLocked returns the context w starts with, and records how to
// end it. c.mu must be held.
func (c *typedController[request]) watchContextLocked(w *watch[request]) context.Context {
	ctx, cancel := context.WithCancel(c.ctx)
	w.cancel = cancel
	return ctx
}

func (c *typedController[request]) startWatches(pending map[*watch[request]]context.Context, queue workqueue.TypedRateLimitingInterface[request], gen uint64, prev []source.TypedSource[request]) error {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for w, ctx := range pending {
		wg.Go(func() {
			if err := c.startWatch(ctx, w, queue, gen, prev); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// startWatch starts w's source with ctx for run gen and waits for a
// SyncingSource to sync. A source stopped before it started, or already handed
// to a later run (a Watch that raced a restart), is not started. A sync that
// fails once ctx ended is no error: the controller is stopping. With prev, a
// ReplacingSource starts as the replacement of those sources.
func (c *typedController[request]) startWatch(ctx context.Context, w *watch[request], queue workqueue.TypedRateLimitingInterface[request], gen uint64, prev []source.TypedSource[request]) error {
	log := c.logConstructor(nil).WithValues("source", sourceName(w.src))
	w.mu.Lock()
	if w.stopped || w.gen != gen {
		w.mu.Unlock()
		return nil
	}
	log.Info("Starting EventSource")
	var err error
	if replacing, ok := w.src.(source.TypedReplacingSource[request]); ok && prev != nil {
		err = replacing.StartReplacing(ctx, queue, prev)
	} else {
		err = w.src.Start(ctx, queue)
	}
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
		if ctx.Err() != nil {
			// The controller stopped while the source synced: the stop
			// ended the sync, nothing failed, and the watch is kept for
			// the next Start.
			return nil
		}
		err = fmt.Errorf("failed to wait for %s caches to sync %s: %w", c.name, sourceName(w.src), err)
		log.Error(err, "Could not wait for Cache to sync")
		return err
	}
	return nil
}

// stopWatches stops every watch, at once, and holds new ones until the next
// Start. The watches are kept, so the next Start starts them again.
func (c *typedController[request]) stopWatches() error {
	c.mu.Lock()
	c.live = false
	ws := slices.Collect(maps.Values(c.watches))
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
func (c *typedController[request]) processNextWorkItem(ctx context.Context, queue workqueue.TypedRateLimitingInterface[request]) bool {
	req, shutdown := queue.Get()
	if shutdown {
		return false
	}
	defer queue.Done(req)

	c.handMu.Lock()
	delete(c.retrying, req)
	if ctx.Err() != nil && c.handoff.Load() {
		// The controller is being replaced: the replacement reconciles it.
		c.handedOver = append(c.handedOver, req)
		c.handMu.Unlock()
		queue.Forget(req)
		return true
	}
	c.handMu.Unlock()

	ctrlmetrics.ActiveWorkers.WithLabelValues(c.name).Add(1)
	defer ctrlmetrics.ActiveWorkers.WithLabelValues(c.name).Add(-1)

	c.reconcileHandler(ctx, queue, req)
	return true
}

// Values of controller_runtime_reconcile_total's result label.
const (
	labelError        = "error"
	labelRequeueAfter = "requeue_after"
	labelRequeue      = "requeue"
	labelSuccess      = "success"
)

// initMetrics creates every series of the controller, so that they read 0
// rather than being absent before the first reconcile. A restart keeps the
// counts and resets the gauges.
func (c *typedController[request]) initMetrics() {
	for _, result := range []string{labelError, labelRequeueAfter, labelRequeue, labelSuccess} {
		ctrlmetrics.ReconcileTotal.WithLabelValues(c.name, result).Add(0)
	}
	ctrlmetrics.ReconcileErrors.WithLabelValues(c.name).Add(0)
	ctrlmetrics.TerminalReconcileErrors.WithLabelValues(c.name).Add(0)
	ctrlmetrics.ReconcilePanics.WithLabelValues(c.name).Add(0)
	ctrlmetrics.ReconcileTimeouts.WithLabelValues(c.name).Add(0)
	ctrlmetrics.WorkerCount.WithLabelValues(c.name).Set(float64(c.maxConcurrentReconciles))
	ctrlmetrics.ActiveWorkers.WithLabelValues(c.name).Set(0)
}

func (c *typedController[request]) reconcileHandler(ctx context.Context, queue workqueue.TypedRateLimitingInterface[request], req request) {
	reconcileStartTS := time.Now()
	defer func() {
		ctrlmetrics.ReconcileTime.WithLabelValues(c.name).Observe(time.Since(reconcileStartTS).Seconds())
	}()

	log := c.logConstructor(&req)
	reconcileID := uuid.NewUUID()
	log = log.WithValues("reconcileID", reconcileID)
	ctx = klog.NewContext(ctx, log)
	ctx = addReconcileID(ctx, reconcileID)

	log.V(5).Info("Reconciling")
	result, err := c.Reconcile(ctx, req)
	switch {
	case err != nil:
		if errors.Is(err, reconcile.TerminalError(nil)) {
			ctrlmetrics.TerminalReconcileErrors.WithLabelValues(c.name).Inc()
		} else {
			c.markRetrying(req)
			queue.AddRateLimited(req)
		}
		ctrlmetrics.ReconcileErrors.WithLabelValues(c.name).Inc()
		ctrlmetrics.ReconcileTotal.WithLabelValues(c.name, labelError).Inc()
		if result.RequeueAfter > 0 || result.Requeue {
			log.Info("Warning: Reconciler returned both a result with either RequeueAfter or Requeue set and a non-nil error. RequeueAfter and Requeue will always be ignored if the error is non-nil.")
		}
		log.Error(err, "Reconciler error")
	case result.RequeueAfter > 0:
		log.V(5).Info(fmt.Sprintf("Reconcile done, requeueing after %s", result.RequeueAfter))
		queue.Forget(req)
		c.markRetrying(req)
		queue.AddAfter(req, result.RequeueAfter)
		ctrlmetrics.ReconcileTotal.WithLabelValues(c.name, labelRequeueAfter).Inc()
	case result.Requeue:
		log.V(5).Info("Reconcile done, requeueing")
		c.markRetrying(req)
		queue.AddRateLimited(req)
		ctrlmetrics.ReconcileTotal.WithLabelValues(c.name, labelRequeue).Inc()
	default:
		log.V(5).Info("Reconcile successful")
		queue.Forget(req)
		ctrlmetrics.ReconcileTotal.WithLabelValues(c.name, labelSuccess).Inc()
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
