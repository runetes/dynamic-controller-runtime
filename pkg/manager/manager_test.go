// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
)

const waitTimeout = 10 * time.Second

// unreachable is a config for managers whose tests never reach an API server:
// nothing in New or Start contacts it without leader election.
var unreachable = &rest.Config{Host: "https://127.0.0.1:1"}

func newManager(t *testing.T, opts manager.Options) manager.Manager {
	t.Helper()
	m, err := manager.New(unreachable, opts)
	require.NoError(t, err)
	return m
}

// fakeRunnable records each Start and runs until its context ends.
type fakeRunnable struct {
	name    string
	leader  bool
	starts  chan context.Context
	stopped chan struct{}
	running atomic.Int32
}

func newRunnable(name string, needLeaderElection bool) *fakeRunnable {
	return &fakeRunnable{
		name: name, leader: needLeaderElection,
		starts: make(chan context.Context, 10), stopped: make(chan struct{}, 10),
	}
}

func (r *fakeRunnable) Name() string             { return r.name }
func (r *fakeRunnable) NeedLeaderElection() bool { return r.leader }

func (r *fakeRunnable) Start(ctx context.Context) error {
	if r.running.Add(1) != 1 {
		return errors.New("started while running")
	}
	r.starts <- ctx
	<-ctx.Done()
	r.running.Add(-1)
	r.stopped <- struct{}{}
	return nil
}

func (r *fakeRunnable) waitStarted(t *testing.T) context.Context {
	t.Helper()
	select {
	case ctx := <-r.starts:
		return ctx
	case <-time.After(waitTimeout):
		t.Fatalf("%s never started", r.name)
		return nil
	}
}

func (r *fakeRunnable) assertNotStartedWithin(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case <-r.starts:
		t.Errorf("%s started", r.name)
	case <-time.After(d):
	}
}

// start runs m until the test ends and returns a stop function that cancels
// Start's context and returns Start's result.
func start(t *testing.T, m manager.Manager) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Start(ctx) }()
	var (
		stopped bool
		err     error
	)
	stop = func() error {
		if stopped {
			return err
		}
		stopped = true
		cancel()
		select {
		case err = <-done:
		case <-time.After(waitTimeout):
			err = errors.New("Start did not return after its context ended")
		}
		return err
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

func TestWithoutLeaderElectionTheManagerIsElectedAndStartsEveryRunnable(t *testing.T) {
	m := newManager(t, manager.Options{})
	leader, other := newRunnable("leader", true), newRunnable("other", false)
	require.NoError(t, m.Add(leader))
	require.NoError(t, m.Add(other))

	start(t, m)

	leader.waitStarted(t)
	other.waitStarted(t)
	select {
	case <-m.Elected():
	case <-time.After(waitTimeout):
		t.Fatal("Elected never closed")
	}
}

func TestARunnableAddedToARunningManagerStarts(t *testing.T) {
	m := newManager(t, manager.Options{})
	start(t, m)
	late := newRunnable("late", true)

	require.NoError(t, m.Add(late))

	late.waitStarted(t)
}

func TestStopControllerStopsItAndStartControllerStartsItAgainUnderTheSameName(t *testing.T) {
	m := newManager(t, manager.Options{})
	r := newRunnable("named", true)
	require.NoError(t, m.Add(r))
	start(t, m)
	first := r.waitStarted(t)

	require.NoError(t, m.StopController("named"))
	assert.Error(t, first.Err(), "StopController ends the controller's context")
	assert.Equal(t, int32(0), r.running.Load(), "StopController returns once Start has")
	r.assertNotStartedWithin(t, 100*time.Millisecond)

	require.NoError(t, m.StartController("named"))
	second := r.waitStarted(t)
	assert.NoError(t, second.Err())
	require.NoError(t, m.StartController("named"), "starting a running controller is a no-op")
	r.assertNotStartedWithin(t, 100*time.Millisecond)
}

func TestAControllerStoppedBeforeTheManagerStartsWaitsForStartController(t *testing.T) {
	m := newManager(t, manager.Options{})
	r := newRunnable("paused", true)
	require.NoError(t, m.Add(r))
	require.NoError(t, m.StopController("paused"))

	start(t, m)
	r.assertNotStartedWithin(t, 100*time.Millisecond)
	require.NoError(t, m.StartController("paused"))

	r.waitStarted(t)
}

func TestNamesAreUniquePerManagerUntilRemoved(t *testing.T) {
	m := newManager(t, manager.Options{})
	r := newRunnable("unique", true)
	require.NoError(t, m.Add(r))
	start(t, m)
	r.waitStarted(t)

	require.ErrorContains(t, m.Add(newRunnable("unique", true)), "already exists")
	require.NoError(t, newManager(t, manager.Options{}).Add(newRunnable("unique", true)), "names are per manager")

	require.NoError(t, m.RemoveController("unique"))
	assert.Equal(t, int32(0), r.running.Load(), "RemoveController stops the controller")
	replacement := newRunnable("unique", true)
	require.NoError(t, m.Add(replacement))
	replacement.waitStarted(t)
}

func TestControllerCallsOnAnUnknownNameFail(t *testing.T) {
	m := newManager(t, manager.Options{})

	assert.ErrorContains(t, m.StartController("missing"), `"missing"`)
	assert.ErrorContains(t, m.StopController("missing"), `"missing"`)
	assert.ErrorContains(t, m.RemoveController("missing"), `"missing"`)
}

// funcRunnable is a named runnable whose Start is fn.
type funcRunnable struct {
	name   string
	leader bool
	fn     func(context.Context) error
}

func (r *funcRunnable) Name() string                    { return r.name }
func (r *funcRunnable) NeedLeaderElection() bool        { return r.leader }
func (r *funcRunnable) Start(ctx context.Context) error { return r.fn(ctx) }

func TestStartStopsTheRunnablesWithoutLeaderElectionBeforeTheLeaderOnes(t *testing.T) {
	m := newManager(t, manager.Options{})
	events := make(chan string, 2)
	started := make(chan struct{}, 2)
	require.NoError(t, m.Add(&funcRunnable{name: "other", fn: func(ctx context.Context) error {
		started <- struct{}{}
		<-ctx.Done()
		time.Sleep(100 * time.Millisecond)
		events <- "other stopped"
		return nil
	}}))
	require.NoError(t, m.Add(&funcRunnable{name: "leader", leader: true, fn: func(ctx context.Context) error {
		started <- struct{}{}
		<-ctx.Done()
		events <- "leader cancelled"
		return nil
	}}))
	stop := start(t, m)
	<-started
	<-started

	require.NoError(t, stop())

	assert.Equal(t, "other stopped", <-events)
	assert.Equal(t, "leader cancelled", <-events)
}

func TestAnErrorOfADeliberatelyStoppedControllerGoesToItsCallerAndTheManagerRuns(t *testing.T) {
	m := newManager(t, manager.Options{})
	releaseFailed := errors.New("release failed")
	started := make(chan struct{}, 2)
	failingStop := func(ctx context.Context) error {
		started <- struct{}{}
		<-ctx.Done()
		return releaseFailed
	}
	require.NoError(t, m.Add(&funcRunnable{name: "stopped", leader: true, fn: failingStop}))
	require.NoError(t, m.Add(&funcRunnable{name: "removed", leader: true, fn: failingStop}))
	bystander := newRunnable("bystander", true)
	require.NoError(t, m.Add(bystander))
	stop := start(t, m)
	<-started
	<-started
	bystanderCtx := bystander.waitStarted(t)

	require.ErrorIs(t, m.StopController("stopped"), releaseFailed)
	require.ErrorIs(t, m.RemoveController("removed"), releaseFailed)

	time.Sleep(100 * time.Millisecond)
	assert.NoError(t, bystanderCtx.Err(), "the manager keeps running")
	require.NoError(t, stop())
}

func TestAStopControllerAfterShutdownBeganLeavesTheErrorToStart(t *testing.T) {
	m := newManager(t, manager.Options{})
	releaseFailed := errors.New("release failed")
	started, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	stopWaits := make(chan struct{})
	manager.OnStopControllerWaits(t, func(string) { close(stopWaits) })
	require.NoError(t, m.Add(&funcRunnable{name: "failing", leader: true, fn: func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		close(cancelled)
		<-release
		return releaseFailed
	}}))
	stop := start(t, m)
	<-started
	managerErr := make(chan error, 1)
	go func() { managerErr <- stop() }()
	<-cancelled
	controllerErr := make(chan error, 1)
	go func() { controllerErr <- m.StopController("failing") }()
	<-stopWaits // StopController waits for the run shutdown already ends

	close(release)

	assert.NoError(t, <-controllerErr, "shutdown, not StopController, ended the run")
	assert.ErrorIs(t, <-managerErr, releaseFailed)
}

func TestStartControllerGivesUpWaitingForThePreviousRunWhenTheManagerStops(t *testing.T) {
	grace := 100 * time.Millisecond
	m := newManager(t, manager.Options{GracefulShutdownTimeout: &grace})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	started, cancelled := make(chan struct{}), make(chan struct{})
	require.NoError(t, m.Add(&funcRunnable{name: "slow", leader: true, fn: func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		close(cancelled)
		<-release
		return nil
	}}))
	stop := start(t, m)
	<-started
	go func() { _ = m.StopController("slow") }()
	<-cancelled
	restarted := make(chan error, 1)
	go func() { restarted <- m.StartController("slow") }()

	_ = stop()

	select {
	case err := <-restarted:
		require.ErrorContains(t, err, "stopping")
	case <-time.After(waitTimeout):
		t.Fatal("StartController still waits after the manager stopped")
	}
}

func TestARunnableErrorEndsStartWithIt(t *testing.T) {
	boom := errors.New("boom")
	m := newManager(t, manager.Options{})
	require.NoError(t, m.Add(manager.RunnableFunc(func(context.Context) error { return boom })))

	require.ErrorIs(t, m.Start(t.Context()), boom)
}

func TestStartReturnsAfterTheGracePeriodWhenARunnableIgnoresItsContext(t *testing.T) {
	grace := 200 * time.Millisecond
	m := newManager(t, manager.Options{GracefulShutdownTimeout: &grace})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	started := make(chan struct{})
	require.NoError(t, m.Add(manager.RunnableFunc(func(context.Context) error {
		close(started)
		<-release
		return nil
	})))
	stop := start(t, m)
	<-started

	begin := time.Now()
	err := stop()

	require.ErrorContains(t, err, "grace period")
	assert.Less(t, time.Since(begin), waitTimeout/2)
}

func TestTheManagerNeedsLeaderElectionUnlessItRunsItsOwn(t *testing.T) {
	assert.True(t, newManager(t, manager.Options{}).NeedLeaderElection())
	assert.False(t, newManager(t, manager.Options{
		LeaderElection: true, LeaderElectionID: "id", LeaderElectionNamespace: "default",
	}).NeedLeaderElection())
}

// controllerRuntimeRunnable and controllerRuntimeLeaderElectionRunnable copy
// controller-runtime's manager.Runnable and manager.LeaderElectionRunnable, so
// the assertion below proves a controller-runtime manager can Add this one.
type controllerRuntimeRunnable interface {
	Start(context.Context) error
}

type controllerRuntimeLeaderElectionRunnable interface {
	NeedLeaderElection() bool
}

var (
	_ controllerRuntimeRunnable               = manager.Manager(nil)
	_ controllerRuntimeLeaderElectionRunnable = manager.Manager(nil)
)
