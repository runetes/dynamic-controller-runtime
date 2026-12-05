// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package controller_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

const waitTimeout = 10 * time.Second

func request(name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: name}}
}

// enqueue is a source that adds reqs to the queue when it starts.
func enqueue(reqs ...reconcile.Request) source.Source {
	return source.Func(func(_ context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
		for _, r := range reqs {
			q.Add(r)
		}
		return nil
	})
}

// recordingLimiter is a rate limiter with a fixed delay that records what the
// controller asks of it.
type recordingLimiter struct {
	delay time.Duration

	mu     sync.Mutex
	when   int
	forget int
}

func (l *recordingLimiter) When(reconcile.Request) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.when++
	return l.delay
}

func (l *recordingLimiter) Forget(reconcile.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.forget++
}

func (l *recordingLimiter) NumRequeues(reconcile.Request) int { return 0 }

func (l *recordingLimiter) counts() (when, forget int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.when, l.forget
}

// calls records each Reconcile call in order and hands back the result the
// test scripted for that call; calls past the script succeed.
type calls struct {
	script []func() (reconcile.Result, error)

	mu    sync.Mutex
	at    []time.Time
	seen  chan reconcile.Request
	count atomic.Int32
}

func script(steps ...func() (reconcile.Result, error)) *calls {
	return &calls{script: steps, seen: make(chan reconcile.Request, 100)}
}

func (c *calls) Reconcile(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
	n := int(c.count.Add(1)) - 1
	c.mu.Lock()
	c.at = append(c.at, time.Now())
	c.mu.Unlock()
	defer func() { c.seen <- req }()
	if n < len(c.script) {
		return c.script[n]()
	}
	return reconcile.Result{}, nil
}

// waitCalls fails t unless the reconciler is called n times within waitTimeout.
func (c *calls) waitCalls(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(waitTimeout)
	for range n {
		select {
		case <-c.seen:
		case <-deadline:
			t.Fatalf("reconciled %d times within %s, want %d", c.count.Load(), waitTimeout, n)
		}
	}
}

// assertNoMoreCalls fails t if the reconciler is called again within d.
func (c *calls) assertNoMoreCalls(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case req := <-c.seen:
		t.Errorf("unexpected reconcile of %v", req)
	case <-time.After(d):
	}
}

func fails() (reconcile.Result, error) { return reconcile.Result{}, errors.New("transient") }

func newController(t *testing.T, opts controller.Options) controller.Controller {
	t.Helper()
	c, err := controller.NewUnmanaged("test", opts)
	require.NoError(t, err)
	return c
}

// run starts c until the test ends, returns once c has started its sources,
// and returns a stop function that cancels Start's context and returns
// Start's result.
func run(t *testing.T, c controller.Controller) (stop func() error) {
	t.Helper()
	marker := newCtxSource()
	_, err := c.Watch(marker)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Start(ctx) }()
	marker.started(t)
	var once sync.Once
	stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case err = <-done:
			case <-time.After(waitTimeout):
				err = errors.New("Start did not return after its context ended")
			}
		})
		return err
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

func TestNewUnmanagedRequiresAReconcilerAndAName(t *testing.T) {
	_, err := controller.NewUnmanaged("test", controller.Options{})
	require.ErrorContains(t, err, "Reconciler")

	_, err = controller.NewUnmanaged("", controller.Options{Reconciler: script()})
	require.ErrorContains(t, err, "Name")
}

func TestNewReturnsNoControllerWhenTheManagerRefusesIt(t *testing.T) {
	m, err := manager.New(&rest.Config{Host: "https://127.0.0.1:1"}, manager.Options{})
	require.NoError(t, err)
	_, err = controller.New("taken", m, controller.Options{Reconciler: script()})
	require.NoError(t, err)

	c, err := controller.New("taken", m, controller.Options{Reconciler: script()})

	require.ErrorContains(t, err, "already exists")
	assert.Nil(t, c)
}

func TestAnErrorIsRequeuedThroughTheRateLimiterUntilItSucceeds(t *testing.T) {
	r := script(fails, fails)
	limiter := &recordingLimiter{delay: time.Millisecond}
	c := newController(t, controller.Options{Reconciler: r, RateLimiter: limiter})
	_, err := c.Watch(enqueue(request("flaky")))
	require.NoError(t, err)

	stop := run(t, c)
	r.waitCalls(t, 3)
	r.assertNoMoreCalls(t, 100*time.Millisecond)
	require.NoError(t, stop(), "stopping waits for the worker to finish handling the result")

	when, forget := limiter.counts()
	assert.Equal(t, 2, when, "one backoff per error")
	assert.Equal(t, 1, forget, "success forgets the backoff")
}

func TestATerminalErrorIsNotRequeued(t *testing.T) {
	r := script(func() (reconcile.Result, error) {
		return reconcile.Result{}, reconcile.TerminalError(errors.New("bad spec"))
	})
	limiter := &recordingLimiter{delay: time.Millisecond}
	c := newController(t, controller.Options{Reconciler: r, RateLimiter: limiter})
	_, err := c.Watch(enqueue(request("broken")))
	require.NoError(t, err)

	run(t, c)
	r.waitCalls(t, 1)
	r.assertNoMoreCalls(t, 100*time.Millisecond)

	when, _ := limiter.counts()
	assert.Zero(t, when)
}

func TestRequeueAfterReconcilesAgainOnceTheDelayElapsed(t *testing.T) {
	const after = 200 * time.Millisecond
	r := script(func() (reconcile.Result, error) { return reconcile.Result{RequeueAfter: after}, nil })
	limiter := &recordingLimiter{}
	c := newController(t, controller.Options{Reconciler: r, RateLimiter: limiter})
	_, err := c.Watch(enqueue(request("periodic")))
	require.NoError(t, err)

	stop := run(t, c)
	r.waitCalls(t, 2)
	require.NoError(t, stop(), "stopping waits for the worker to finish handling the result")

	r.mu.Lock()
	elapsed := r.at[1].Sub(r.at[0])
	r.mu.Unlock()
	assert.GreaterOrEqual(t, elapsed, after)
	when, forget := limiter.counts()
	assert.Zero(t, when, "RequeueAfter bypasses the rate limiter")
	assert.Equal(t, 2, forget, "RequeueAfter and the final success both forget")
}

func TestRequeueGoesThroughTheRateLimiter(t *testing.T) {
	r := script(func() (reconcile.Result, error) { return reconcile.Result{Requeue: true}, nil })
	limiter := &recordingLimiter{delay: time.Millisecond}
	c := newController(t, controller.Options{Reconciler: r, RateLimiter: limiter})
	_, err := c.Watch(enqueue(request("again")))
	require.NoError(t, err)

	run(t, c)
	r.waitCalls(t, 2)

	when, _ := limiter.counts()
	assert.Equal(t, 1, when)
}

func TestAPanicIsRecoveredAndRequeuedAsAnError(t *testing.T) {
	r := script(func() (reconcile.Result, error) { panic("boom") })
	c := newController(t, controller.Options{Reconciler: r, RateLimiter: &recordingLimiter{delay: time.Millisecond}})
	_, err := c.Watch(enqueue(request("panicky")))
	require.NoError(t, err)

	run(t, c)

	r.waitCalls(t, 2)
}

func TestMaxConcurrentReconcilesRunsThatManyReconcilesAtOnce(t *testing.T) {
	const workers = 3
	var inFlight sync.WaitGroup
	inFlight.Add(workers)
	allIn := make(chan struct{})
	go func() { inFlight.Wait(); close(allIn) }()
	reached := make(chan struct{}, workers)
	r := reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
		inFlight.Done()
		reached <- struct{}{}
		<-allIn // returns only once every worker is inside Reconcile
		return reconcile.Result{}, nil
	})
	c := newController(t, controller.Options{Reconciler: r, MaxConcurrentReconciles: workers})
	_, err := c.Watch(enqueue(request("a"), request("b"), request("c")))
	require.NoError(t, err)

	run(t, c)

	select {
	case <-allIn:
	case <-time.After(waitTimeout):
		t.Fatalf("only %d of %d reconciles ran at once", len(reached), workers)
	}
}

func TestStartReturnsOnlyOnceTheInFlightReconcileFinished(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var finished atomic.Bool
	r := reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
		close(entered)
		<-release
		finished.Store(true)
		return reconcile.Result{}, nil
	})
	c := newController(t, controller.Options{Reconciler: r})
	_, err := c.Watch(enqueue(request("slow")))
	require.NoError(t, err)
	stop := run(t, c)
	<-entered

	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	select {
	case <-stopped:
		t.Fatal("Start returned while a reconcile was in flight")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)

	require.NoError(t, <-stopped)
	assert.True(t, finished.Load())
}

// ctxSource records the context its Start receives.
type ctxSource struct{ ctx chan context.Context }

func newCtxSource() *ctxSource { return &ctxSource{ctx: make(chan context.Context, 1)} }

func (s *ctxSource) Start(ctx context.Context, _ workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	s.ctx <- ctx
	return nil
}

func (s *ctxSource) started(t *testing.T) context.Context {
	t.Helper()
	select {
	case ctx := <-s.ctx:
		return ctx
	case <-time.After(waitTimeout):
		t.Fatal("source never started")
		return nil
	}
}

func TestAWatchAddedToARunningControllerStartsAndReconciles(t *testing.T) {
	r := script()
	c := newController(t, controller.Options{Reconciler: r})
	run(t, c)

	_, err := c.Watch(enqueue(request("late")))
	require.NoError(t, err)

	r.waitCalls(t, 1)
}

func TestUnwatchEndsTheContextOfThatSourceOnly(t *testing.T) {
	c := newController(t, controller.Options{Reconciler: script()})
	removed, kept := newCtxSource(), newCtxSource()
	removedHandle, err := c.Watch(removed)
	require.NoError(t, err)
	_, err = c.Watch(kept)
	require.NoError(t, err)
	run(t, c)
	removedCtx, keptCtx := removed.started(t), kept.started(t)

	require.NoError(t, c.Unwatch(removedHandle))

	assert.Error(t, removedCtx.Err())
	assert.NoError(t, keptCtx.Err())
	require.NoError(t, c.Unwatch(removedHandle), "a second Unwatch is a no-op")
}

func TestUnwatchBeforeStartNeverStartsTheSource(t *testing.T) {
	c := newController(t, controller.Options{Reconciler: script()})
	src := newCtxSource()
	h, err := c.Watch(src)
	require.NoError(t, err)

	require.NoError(t, c.Unwatch(h))
	run(t, c)

	select {
	case <-src.ctx:
		t.Error("an unwatched source was started")
	case <-time.After(100 * time.Millisecond):
	}
}

// stoppable is a source that records Stop calls.
type stoppable struct {
	ctxSource
	stops atomic.Int32
}

func (s *stoppable) Stop() error {
	s.stops.Add(1)
	return nil
}

func TestUnwatchStopsAStoppableSource(t *testing.T) {
	c := newController(t, controller.Options{Reconciler: script()})
	src := &stoppable{ctxSource: *newCtxSource()}
	h, err := c.Watch(src)
	require.NoError(t, err)
	run(t, c)
	src.started(t)

	require.NoError(t, c.Unwatch(h))

	assert.Equal(t, int32(1), src.stops.Load())
}

func TestStartStopsEveryWatchBeforeReturning(t *testing.T) {
	c := newController(t, controller.Options{Reconciler: script()})
	src := &stoppable{ctxSource: *newCtxSource()}
	_, err := c.Watch(src)
	require.NoError(t, err)
	stop := run(t, c)
	src.started(t)

	require.NoError(t, stop())

	assert.Equal(t, int32(1), src.stops.Load())
}

func TestStartFailsWhenASourceFailsToStart(t *testing.T) {
	boom := errors.New("boom")
	c := newController(t, controller.Options{Reconciler: script()})
	_, err := c.Watch(source.Func(func(context.Context, workqueue.TypedRateLimitingInterface[reconcile.Request]) error { return boom }))
	require.NoError(t, err)

	require.ErrorIs(t, c.Start(t.Context()), boom)
}

// unsynced is a SyncingSource that syncs only when told to; until then its
// WaitForSync fails with context.Canceled once the context the source
// started with ends, as source.Kind's does when the Acquire it waits for is
// cancelled.
type unsynced struct {
	ctxSource
	synced chan struct{}
	mu     sync.Mutex
	ctx    context.Context
}

func newUnsynced() *unsynced {
	return &unsynced{ctxSource: *newCtxSource(), synced: make(chan struct{})}
}

func (s *unsynced) Start(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	s.mu.Lock()
	s.ctx = ctx
	s.mu.Unlock()
	return s.ctxSource.Start(ctx, q)
}

func (s *unsynced) WaitForSync(context.Context) error {
	s.mu.Lock()
	ctx := s.ctx
	s.mu.Unlock()
	select {
	case <-s.synced:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for the informer to sync: %w", ctx.Err())
	}
}

func TestAControllerStoppedWhileItsSourcesSyncReturnsNoError(t *testing.T) {
	c := newController(t, controller.Options{Reconciler: script()})
	src := newUnsynced()
	_, err := c.Watch(src)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Start(ctx) }()
	src.started(t)

	cancel()

	select {
	case err := <-done:
		require.NoError(t, err, "a stop is not a failure to start")
	case <-time.After(waitTimeout):
		t.Fatal("Start did not return after its context ended")
	}
}

func TestAWatchSyncingWhenTheControllerStopsIsKeptForTheNextStart(t *testing.T) {
	c := newController(t, controller.Options{Reconciler: script()})
	stop := run(t, c)
	src := newUnsynced()
	watched := make(chan error, 1)
	go func() {
		_, err := c.Watch(src)
		watched <- err
	}()
	src.started(t)

	require.NoError(t, stop())

	select {
	case err := <-watched:
		require.NoError(t, err, "a stop is not a failure to watch")
	case <-time.After(waitTimeout):
		t.Fatal("Watch did not return after the controller stopped")
	}
	close(src.synced)
	run(t, c)
	src.started(t)
}

func TestWatchReturnsTheErrorOfASourceAddedWhileRunning(t *testing.T) {
	boom := errors.New("boom")
	c := newController(t, controller.Options{Reconciler: script()})
	run(t, c)

	_, err := c.Watch(source.Func(func(context.Context, workqueue.TypedRateLimitingInterface[reconcile.Request]) error { return boom }))

	require.ErrorIs(t, err, boom)
}

func TestStartWhileRunningFails(t *testing.T) {
	c := newController(t, controller.Options{Reconciler: script()})
	run(t, c)

	require.ErrorContains(t, c.Start(t.Context()), "already running")
}

func TestAStoppedControllerStartsAgainWithItsWatchesAndTheOnesAddedMeanwhile(t *testing.T) {
	r := script()
	c := newController(t, controller.Options{Reconciler: r})
	_, err := c.Watch(enqueue(request("kept")))
	require.NoError(t, err)
	unwatched, err := c.Watch(enqueue(request("unwatched")))
	require.NoError(t, err)
	stop := run(t, c)
	r.waitCalls(t, 2)
	require.NoError(t, stop())

	require.NoError(t, c.Unwatch(unwatched))
	_, err = c.Watch(enqueue(request("added-while-stopped")))
	require.NoError(t, err)
	run(t, c)

	got := map[reconcile.Request]bool{}
	for range 2 {
		select {
		case req := <-r.seen:
			got[req] = true
		case <-time.After(waitTimeout):
			t.Fatalf("restarted controller reconciled %v only", got)
		}
	}
	assert.Equal(t, map[reconcile.Request]bool{request("kept"): true, request("added-while-stopped"): true}, got)
	r.assertNoMoreCalls(t, 100*time.Millisecond)
}

// runCounter is a restartable source that records the context of each Start.
type runCounter struct {
	mu     sync.Mutex
	starts []context.Context
}

func (s *runCounter) Start(ctx context.Context, _ workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.starts = append(s.starts, ctx)
	return nil
}

func (s *runCounter) started() []context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.starts)
}

// logGate blocks the first controller-wide LogConstructor call (nil request)
// after arm until release: the controller makes one in Watch between choosing
// the run and starting the source, which holds a Watch in that window.
type logGate struct {
	armed    atomic.Bool
	entered  chan struct{}
	released chan struct{}
}

func newLogGate() *logGate {
	return &logGate{entered: make(chan struct{}), released: make(chan struct{})}
}

func (g *logGate) constructor(req *reconcile.Request) klog.Logger {
	if req == nil && g.armed.CompareAndSwap(true, false) {
		close(g.entered)
		<-g.released
	}
	return klog.Background()
}

func TestAWatchCaughtByARestartStartsOnlyInTheNewRun(t *testing.T) {
	gate := newLogGate()
	r := script()
	c := newController(t, controller.Options{Reconciler: r, LogConstructor: gate.constructor})
	_, err := c.Watch(enqueue(request("workers-started")))
	require.NoError(t, err)
	src := &runCounter{}
	stopFirst := run(t, c)
	r.waitCalls(t, 1) // Start made its last controller-wide log call
	gate.armed.Store(true)
	watched := make(chan error, 1)
	go func() { _, err := c.Watch(src); watched <- err }()
	<-gate.entered // Watch chose the first run and has not started src yet

	require.NoError(t, stopFirst())
	run(t, c) // the second run starts src, still watched
	require.Eventually(t, func() bool { return len(src.started()) == 1 }, waitTimeout, time.Millisecond)
	close(gate.released)
	require.NoError(t, <-watched)

	starts := src.started()
	require.Len(t, starts, 1, "the stale Watch must not start the source again")
	assert.NoError(t, starts[0].Err(), "the source runs with the live run's context")
}

func TestUnwatchOfAnotherControllersHandleFailsAndKeepsItsOwnWatch(t *testing.T) {
	a := newController(t, controller.Options{Reconciler: script()})
	b := newController(t, controller.Options{Reconciler: script()})
	fromA, err := a.Watch(newCtxSource())
	require.NoError(t, err)
	bSource := newCtxSource()
	_, err = b.Watch(bSource)
	require.NoError(t, err)
	run(t, b)
	bCtx := bSource.started(t)

	require.ErrorContains(t, b.Unwatch(fromA), "another controller")

	assert.NoError(t, bCtx.Err(), "b's own watch with the same sequence number keeps running")
}

func TestReconcileIDIsSetInTheReconcileContext(t *testing.T) {
	ids := make(chan types.UID, 1)
	r := reconcile.Func(func(ctx context.Context, _ reconcile.Request) (reconcile.Result, error) {
		ids <- controller.ReconcileIDFromContext(ctx)
		return reconcile.Result{}, nil
	})
	c := newController(t, controller.Options{Reconciler: r})
	_, err := c.Watch(enqueue(request("with-id")))
	require.NoError(t, err)
	run(t, c)

	select {
	case id := <-ids:
		assert.NotEmpty(t, id)
	case <-time.After(waitTimeout):
		t.Fatal("no reconcile")
	}
}

func TestReconciliationTimeoutBoundsTheReconcileContext(t *testing.T) {
	deadlines := make(chan bool, 1)
	r := reconcile.Func(func(ctx context.Context, _ reconcile.Request) (reconcile.Result, error) {
		_, ok := ctx.Deadline()
		deadlines <- ok
		return reconcile.Result{}, nil
	})
	c := newController(t, controller.Options{Reconciler: r, ReconciliationTimeout: time.Minute})
	_, err := c.Watch(enqueue(request("bounded")))
	require.NoError(t, err)
	run(t, c)

	select {
	case ok := <-deadlines:
		assert.True(t, ok)
	case <-time.After(waitTimeout):
		t.Fatal("no reconcile")
	}
}
