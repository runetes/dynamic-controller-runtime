// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

// ReplaceController against the other calls of a manager and its lifecycle
// (docs/testing.md, "Replacing a controller"), with fake runnables and no
// cluster: what is observed is which Start runs and which Prepare or Abort
// was called, never an event, so the eventual-consistency window of a swap
// does not enter here.

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/runetes/dynamic-controller-runtime/internal/concurrencytest"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
)

// swapRunnable is a manager.Successor that runs until its context ends, and
// counts what the manager asked of it.
type swapRunnable struct {
	name       string
	leader     bool
	prepareErr error
	// active counts the Starts of every runnable of this name that have not
	// returned: a swap that overlaps two of them fails the second Start.
	active                   *atomic.Int32
	prepares, aborts, starts atomic.Int32
	started                  chan struct{}
}

func newSwap(name string, active *atomic.Int32) *swapRunnable {
	return &swapRunnable{name: name, leader: true, active: active, started: make(chan struct{}, 1000)}
}

func (r *swapRunnable) Name() string             { return r.name }
func (r *swapRunnable) NeedLeaderElection() bool { return r.leader }

func (r *swapRunnable) Start(ctx context.Context) error {
	if r.active.Add(1) != 1 {
		r.active.Add(-1)
		return errStartedWhileRunning
	}
	r.starts.Add(1)
	r.started <- struct{}{}
	<-ctx.Done()
	r.active.Add(-1)
	return nil
}

func (r *swapRunnable) Prepare(context.Context, manager.Runnable, manager.ReplaceOptions) error {
	r.prepares.Add(1)
	return r.prepareErr
}

func (r *swapRunnable) Abort() error {
	r.aborts.Add(1)
	return nil
}

func (r *swapRunnable) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-r.started:
	case <-time.After(waitTimeout):
		t.Fatalf("%s never started", r.name)
	}
}

func (r *swapRunnable) assertNeverStarted(t *testing.T) {
	t.Helper()
	assert.Zero(t, r.starts.Load(), "the replacement of %s started", r.name)
}

func TestAReplacementThatFailsToPrepareLeavesTheOldRunnableRunningAndTheNameTaken(t *testing.T) {
	baseline := concurrencytest.Baseline()
	m := newManager(t, manager.Options{})
	var active atomic.Int32
	old := newSwap("swapped", &active)
	require.NoError(t, m.Add(old))
	stop := start(t, m)
	old.waitStarted(t)

	for i := range 100 {
		broken := newSwap("swapped", &active)
		broken.prepareErr = fmt.Errorf("cannot build %d", i)

		err := m.ReplaceController("swapped", broken)

		require.ErrorContains(t, err, fmt.Sprintf("cannot build %d", i))
		assert.Equal(t, int32(1), active.Load(), "the old runnable keeps running (swap %d)", i)
		assert.Equal(t, int32(1), old.starts.Load(), "and is not restarted (swap %d)", i)
		assert.ErrorContains(t, m.Add(newSwap("swapped", &active)), "already exists", "the name is never free (swap %d)", i)
		broken.assertNeverStarted(t)
		assert.Zero(t, broken.aborts.Load(), "a Prepare that failed started nothing to abort")
	}

	// The failed swaps did not leave the runnable marked as swapping: it
	// can still be stopped and started, and replaced.
	require.NoError(t, m.StopController("swapped"))
	require.NoError(t, m.StartController("swapped"))
	old.waitStarted(t)
	good := newSwap("swapped", &active)
	require.NoError(t, m.ReplaceController("swapped", good))
	good.waitStarted(t)
	assert.Equal(t, int32(1), active.Load())

	require.NoError(t, stop())
	concurrencytest.NoLeak(t, baseline)
}

// The manager shuts down in the middle of a swap: after the replacement was
// prepared, or once the old runnable was told to stop. The replacement must be
// discarded, and neither runnable may be left running.
func TestAShutdownInTheMiddleOfASwapDiscardsTheReplacement(t *testing.T) {
	windows := map[string]func(testing.TB, func(string)){
		"after the replacement was prepared":     manager.OnReplacePrepared,
		"once the old runnable was told to stop": manager.OnStopControllerWaits,
	}
	for name, install := range windows {
		t.Run(name, func(t *testing.T) {
			baseline := concurrencytest.Baseline()
			m := newManager(t, manager.Options{})
			var active atomic.Int32
			old := newSwap("swapped", &active)
			require.NoError(t, m.Add(old))
			next := newSwap("swapped", &active)
			stop := start(t, m)
			old.waitStarted(t)
			var stopErr error
			shutDown := func(string) { stopErr = stop() }
			install(t, shutDown)

			err := m.ReplaceController("swapped", next)

			require.ErrorContains(t, err, "removed or the manager stopped")
			assert.NoError(t, stopErr, "the manager's Start")
			next.assertNeverStarted(t)
			assert.Equal(t, next.prepares.Load(), next.aborts.Load(), "what Prepare started was aborted")
			assert.Zero(t, active.Load(), "nothing runs after the manager returned")
			assert.ErrorContains(t, m.ReplaceController("swapped", newSwap("swapped", &active)), "manager is stopping")
			concurrencytest.NoLeak(t, baseline)
		})
	}
}

func TestSwapsOfARunnableOfAManagerThatIsNotElectedStartAndPrepareNothing(t *testing.T) {
	// A server that never answers: the manager is started and never elected.
	m := newManager(t, manager.Options{
		LeaderElection: true, LeaderElectionID: "never", LeaderElectionNamespace: "kube-system",
	})
	baseline := concurrencytest.Baseline()
	var active atomic.Int32
	old := newSwap("swapped", &active)
	require.NoError(t, m.Add(old))

	// Before Start, and then once Start runs without being elected.
	var last *swapRunnable
	swapMany := func(phase string) {
		for i := range 100 {
			last = newSwap("swapped", &active)
			require.NoError(t, m.ReplaceController("swapped", last), "%s, swap %d", phase, i)
			assert.Zero(t, last.prepares.Load(), "nothing runs, so there is nothing to prepare from")
		}
	}
	swapMany("before Start")
	stop := start(t, m)
	swapMany("not elected")
	require.NoError(t, m.StopController("swapped"))
	require.NoError(t, m.StartController("swapped"))
	swapMany("not elected, stopped and started")

	select {
	case <-m.Elected():
		t.Fatal("the manager was elected")
	default:
	}
	assert.Zero(t, old.starts.Load(), "the old runnable never ran")
	assert.Zero(t, last.starts.Load(), "the last replacement waits for the election")
	assert.Zero(t, active.Load())
	require.NoError(t, stop())
	assert.Zero(t, last.starts.Load(), "and never ran")
	concurrencytest.NoLeak(t, baseline)
}

// A hundred and fifty back-to-back swaps of one name, interleaved with the
// calls that stop, start, remove and add runnables of that name and of
// others: one runnable of the name runs at a time, the others are left
// alone.
func TestBackToBackSwapsInterleavedWithStopStartRemoveAndAddKeepOneRunnablePerName(t *testing.T) {
	baseline := concurrencytest.Baseline()
	m := newManager(t, manager.Options{})
	var active atomic.Int32
	current := newSwap("swapped", &active)
	require.NoError(t, m.Add(current))
	stop := start(t, m)
	current.waitStarted(t)
	paused := false
	var others []*swapRunnable

	for i := range 150 {
		next := newSwap("swapped", &active)
		require.NoError(t, m.ReplaceController("swapped", next), "swap %d", i)
		current = next
		if paused {
			assert.Zero(t, active.Load(), "a stopped controller stays stopped through a swap (swap %d)", i)
			assert.Zero(t, current.starts.Load(), "swap %d", i)
		} else {
			current.waitStarted(t)
			assert.Equal(t, int32(1), active.Load(), "one runnable of the name runs (swap %d)", i)
		}

		switch {
		case i%7 == 3:
			require.NoError(t, m.StopController("swapped"))
			paused = true
			assert.Zero(t, active.Load(), "swap %d", i)
		case i%7 == 5 && paused:
			require.NoError(t, m.StartController("swapped"))
			current.waitStarted(t)
			paused = false
		case i%11 == 9:
			require.NoError(t, m.RemoveController("swapped"))
			assert.Zero(t, active.Load(), "swap %d", i)
			current = newSwap("swapped", &active)
			require.NoError(t, m.Add(current), "the name is free after RemoveController, swap %d", i)
			current.waitStarted(t)
			paused = false
		case i%5 == 0:
			other := newSwap(fmt.Sprintf("other-%d", i), new(atomic.Int32))
			require.NoError(t, m.Add(other))
			other.waitStarted(t)
			others = append(others, other)
		}
		for _, o := range others {
			assert.Equal(t, int32(1), o.starts.Load(), "%s is not restarted by the swaps of another name (swap %d)", o.name, i)
			assert.Equal(t, int32(1), o.active.Load(), "%s keeps running (swap %d)", o.name, i)
		}
	}

	require.NoError(t, stop())
	assert.Zero(t, active.Load(), "nothing runs after the manager returned")
	for _, o := range others {
		assert.Zero(t, o.active.Load(), o.name)
	}
	concurrencytest.NoLeak(t, baseline)
	assert.NotEmpty(t, others)
}
