// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package controller_test

// Concurrency without an API server (docs/testing.md, "Concurrency"): many
// goroutines watch, unwatch, stop, start and remove controllers at once.
// Run with -race.

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"

	"github.com/runetes/dynamic-controller-runtime/internal/concurrencytest"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

// churnDeadline bounds each churn; far below the 5m -timeout of a stress run.
const churnDeadline = 60 * time.Second

// sourceRuns counts, across the churnSources of a test, the runs that have
// not ended, the starts of a source whose previous run had not ended, and
// the starts of a source after its Unwatch returned.
type sourceRuns struct {
	running        atomic.Int32
	overlaps       atomic.Int32
	afterUnwatched atomic.Int32
	sources        atomic.Int64
}

// newSource returns a churnSource counted in r.
func (r *sourceRuns) newSource() *churnSource {
	return &churnSource{name: fmt.Sprintf("s%d", r.sources.Add(1)), runs: r}
}

// churnSource is a StoppableSource that enqueues its name when it starts and
// runs until its context ends; Stop returns once that run has ended, as
// source.Kind's does.
type churnSource struct {
	name string
	runs *sourceRuns

	mu        sync.Mutex
	done      chan struct{} // of the latest run
	unwatched bool
}

func (s *churnSource) Start(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runningLocked() {
		s.runs.overlaps.Add(1)
	}
	if s.unwatched {
		s.runs.afterUnwatched.Add(1)
	}
	done := make(chan struct{})
	s.done = done
	s.runs.running.Add(1)
	go func() {
		<-ctx.Done()
		s.runs.running.Add(-1)
		close(done)
	}()
	q.Add(request(s.name))
	return nil
}

func (s *churnSource) Stop() error {
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()
	if done != nil {
		<-done
	}
	return nil
}

func (s *churnSource) runningLocked() bool {
	if s.done == nil {
		return false
	}
	select {
	case <-s.done:
		return false
	default:
		return true
	}
}

// watchOf is a watch the churn added: its handle and its source.
type watchOf struct {
	h   controller.WatchHandle
	src *churnSource
}

// unwatch calls Unwatch on w and fails t unless w's source no longer runs
// once it returned; the source then counts any later start.
func (w watchOf) unwatch(t *testing.T, c controller.Controller) {
	if !assert.NoError(t, c.Unwatch(w.h), "Unwatch") {
		return
	}
	w.src.mu.Lock()
	defer w.src.mu.Unlock()
	w.src.unwatched = true
	assert.False(t, w.src.runningLocked(), "%s still runs once Unwatch returned", w.src.name)
}

// liveControllers are the controllers a churn built and the watches it
// added to them, so that goroutines pick them at random.
type liveControllers struct {
	mu      sync.Mutex
	ctrls   []controller.Controller
	watches map[controller.Controller][]watchOf
}

func newLiveControllers(ctrls ...controller.Controller) *liveControllers {
	return &liveControllers{ctrls: ctrls, watches: map[controller.Controller][]watchOf{}}
}

func (l *liveControllers) add(c controller.Controller) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ctrls = append(l.ctrls, c)
}

func (l *liveControllers) pick(rnd *rand.Rand) controller.Controller {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.ctrls) == 0 {
		return nil
	}
	return l.ctrls[rnd.IntN(len(l.ctrls))]
}

// watch adds a new churnSource to c and records it.
func (l *liveControllers) watch(t *testing.T, c controller.Controller, runs *sourceRuns) {
	src := runs.newSource()
	h, err := c.Watch(src)
	if !assert.NoError(t, err, "Watch") {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.watches[c] = append(l.watches[c], watchOf{h: h, src: src})
}

// unwatchOne unwatches one recorded watch of c, if it has one.
func (l *liveControllers) unwatchOne(t *testing.T, c controller.Controller, rnd *rand.Rand) {
	l.mu.Lock()
	ws := l.watches[c]
	if len(ws) == 0 {
		l.mu.Unlock()
		return
	}
	i := rnd.IntN(len(ws))
	w := ws[i]
	l.watches[c] = append(ws[:i], ws[i+1:]...)
	l.mu.Unlock()
	w.unwatch(t, c)
}

// isUnknownName reports the error of a by-name call on a name the manager
// does not hold (never added, or removed by another goroutine).
func isUnknownName(err error) bool {
	return err != nil && strings.Contains(err.Error(), "no controller named")
}

// pause lets the asynchronous starts of controllers, sources and workers
// interleave with the next call; without it a churn on one CPU can end
// before any worker ran.
func pause(rnd *rand.Rand) { time.Sleep(time.Duration(rnd.IntN(1000)) * time.Microsecond) }

func noopReconciler(reconciles *atomic.Int64) reconcile.Reconciler {
	return reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
		reconciles.Add(1)
		return reconcile.Result{}, nil
	})
}

func TestConcurrentWatchUnwatchStopStartAndRemoveOfControllersLeaveNoSourceRunning(t *testing.T) {
	baseline := concurrencytest.Baseline()
	// No API server: the sources are fakes, and without leader election
	// nothing in the manager contacts one.
	m, err := manager.New(&rest.Config{Host: "https://127.0.0.1:1"}, manager.Options{})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- m.Start(ctx) }()
	var (
		stopOnce sync.Once
		stopErr  error
	)
	// stopManager stops m once and returns Start's result; t.Cleanup also
	// calls it, so a test that fails early leaves no goroutine to the next.
	stopManager := func() error {
		stopOnce.Do(func() {
			cancel()
			select {
			case stopErr = <-stopped:
			case <-time.After(waitTimeout):
				stopErr = errors.New("the manager did not stop")
			}
		})
		return stopErr
	}
	t.Cleanup(func() { _ = stopManager() })

	runs := &sourceRuns{}
	var reconciles atomic.Int64
	names := []string{"c0", "c1", "c2", "c3"}
	live := newLiveControllers()
	// The successful calls of each kind, so that the test shows the churn
	// made every call.
	var news, stops, starts, removes atomic.Int32

	var wg sync.WaitGroup
	for g := range 12 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 0))
			for range 60 {
				pause(rnd)
				name := names[rnd.IntN(len(names))]
				switch rnd.IntN(6) {
				case 0:
					c, err := controller.New(name, m, controller.Options{Reconciler: noopReconciler(&reconciles), NeedLeaderElection: new(false)})
					if err != nil {
						assert.ErrorContains(t, err, "already exists")
						continue
					}
					news.Add(1)
					live.add(c)
				case 1:
					if c := live.pick(rnd); c != nil {
						live.watch(t, c, runs)
					}
				case 2:
					if c := live.pick(rnd); c != nil {
						live.unwatchOne(t, c, rnd)
					}
				case 3:
					if err := m.StopController(name); !isUnknownName(err) && assert.NoError(t, err, "StopController") {
						stops.Add(1)
					}
				case 4:
					if err := m.StartController(name); !isUnknownName(err) && assert.NoError(t, err, "StartController") {
						starts.Add(1)
					}
				case 5:
					if err := m.RemoveController(name); !isUnknownName(err) && assert.NoError(t, err, "RemoveController") {
						removes.Add(1)
					}
				}
			}
		})
	}
	concurrencytest.Join(t, &wg, churnDeadline)
	for call, n := range map[string]int32{"controller.New": news.Load(), "StopController": stops.Load(), "StartController": starts.Load(), "RemoveController": removes.Load()} {
		assert.Positive(t, n, "%s never succeeded", call)
	}

	for _, name := range names {
		if err := m.RemoveController(name); !isUnknownName(err) {
			require.NoError(t, err, "RemoveController %s", name)
		}
	}
	assert.Zero(t, runs.running.Load(), "sources still running once every controller is removed")
	assert.Zero(t, runs.overlaps.Load(), "sources started again while running")
	assert.Zero(t, runs.afterUnwatched.Load(), "sources started after their Unwatch returned")
	require.NoError(t, stopManager())
	assert.Positive(t, reconciles.Load(), "the churn reconciled nothing")
	concurrencytest.NoLeak(t, baseline)
}

func TestConcurrentWatchAndUnwatchOnAControllerRestartedMeanwhileLeaveNoSourceRunning(t *testing.T) {
	baseline := concurrencytest.Baseline()
	runs := &sourceRuns{}
	var reconciles atomic.Int64
	c := newController(t, controller.Options{Reconciler: noopReconciler(&reconciles), MaxConcurrentReconciles: 2})
	live := newLiveControllers(c)

	var wg sync.WaitGroup
	for g := range 2 { // two runners, so that Start also races Start
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 1))
			for range 20 {
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan error, 1)
				go func() { done <- c.Start(ctx) }()
				time.Sleep(time.Duration(rnd.IntN(2000)) * time.Microsecond)
				cancel()
				if err := <-done; err != nil {
					assert.ErrorContains(t, err, "already running")
				}
			}
		})
	}
	for g := range 8 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 2))
			for range 80 {
				pause(rnd)
				if rnd.IntN(2) == 0 {
					live.watch(t, c, runs)
				} else {
					live.unwatchOne(t, c, rnd)
				}
			}
		})
	}
	concurrencytest.Join(t, &wg, churnDeadline)

	assert.Zero(t, runs.running.Load(), "sources still running once the controller stopped")
	assert.Zero(t, runs.overlaps.Load(), "sources started again while running")
	assert.Zero(t, runs.afterUnwatched.Load(), "sources started after their Unwatch returned")
	assert.Positive(t, reconciles.Load(), "the churn reconciled nothing")
	for _, w := range live.watches[c] {
		w.unwatch(t, c)
	}
	concurrencytest.NoLeak(t, baseline)
}
