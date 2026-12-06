// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

// Manager.AddOrReplace (docs/testing.md, "Replacing a controller"), with fake
// runnables and no cluster: what is observed is which Start runs, which
// Prepare or Abort was called and which name is taken, never an event.

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/runetes/dynamic-controller-runtime/internal/concurrencytest"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
)

func TestAddOrReplaceOfAFreeNameAddsAndStartsTheRunnable(t *testing.T) {
	baseline := concurrencytest.Baseline()
	m := newManager(t, manager.Options{})
	stop := start(t, m)
	var active atomic.Int32
	r := newSwap("fresh", &active)

	require.NoError(t, m.AddOrReplace(r))

	r.waitStarted(t)
	assert.Zero(t, r.prepares.Load(), "nothing ran under that name: nothing to prepare against")
	assert.ErrorContains(t, m.Add(newSwap("fresh", &active)), "already exists", "the name is taken")
	require.NoError(t, m.RemoveController("fresh"))
	require.NoError(t, stop())
	concurrencytest.NoLeak(t, baseline)
}

func TestAddOrReplaceOfAnExistingNameReplacesTheRunnableAsReplaceControllerDoes(t *testing.T) {
	baseline := concurrencytest.Baseline()
	m := newManager(t, manager.Options{})
	var active atomic.Int32
	old := newSwap("swapped", &active)
	require.NoError(t, m.Add(old))
	stop := start(t, m)
	old.waitStarted(t)
	next := newSwap("swapped", &active)

	require.NoError(t, m.AddOrReplace(next, manager.WithReconcileAll(false)))

	next.waitStarted(t)
	assert.Equal(t, int32(1), next.prepares.Load(), "prepared against the running old runnable")
	assert.Equal(t, int32(1), old.starts.Load(), "the old runnable is not started again")
	assert.Equal(t, int32(1), active.Load(), "the old one stopped before the new one ran")
	assert.ErrorContains(t, m.Add(newSwap("swapped", &active)), "already exists", "the name was never free")
	require.NoError(t, stop())
	concurrencytest.NoLeak(t, baseline)
}

func TestAddOrReplaceBeforeStartAddsThenReplacesInPlace(t *testing.T) {
	m := newManager(t, manager.Options{})
	var active atomic.Int32
	first, second := newSwap("early", &active), newSwap("early", &active)

	require.NoError(t, m.AddOrReplace(first))
	require.NoError(t, m.AddOrReplace(second))
	start(t, m)

	second.waitStarted(t)
	first.assertNeverStarted(t)
}

func TestAddOrReplaceRefusesARunnableThatIsNotNamedAndAddsNothing(t *testing.T) {
	m := newManager(t, manager.Options{})
	start(t, m)
	var ran atomic.Bool
	anonymous := manager.RunnableFunc(func(ctx context.Context) error { ran.Store(true); <-ctx.Done(); return nil })

	assert.ErrorContains(t, m.AddOrReplace(anonymous), "NamedRunnable")
	assert.ErrorContains(t, m.AddOrReplace(nil), "NamedRunnable")
	assert.ErrorContains(t, m.AddOrReplace(newSwap("", new(atomic.Int32))), "name", "an empty name is no name")
	time.Sleep(50 * time.Millisecond)
	assert.False(t, ran.Load(), "a refused runnable is not started")
}

// A runnable that is not a Successor cannot skip what the old controller
// received: the free name refuses it as the existing one does, so the answer
// does not depend on who else registered a name.
func TestAddOrReplaceWithReconcileAllFalseRefusesARunnableThatIsNotASuccessor(t *testing.T) {
	m := newManager(t, manager.Options{})
	var active atomic.Int32
	old := newSwap("swapped", &active)
	require.NoError(t, m.Add(old))
	stop := start(t, m)
	old.waitStarted(t)

	plain := newRunnable("swapped", true)
	err := m.AddOrReplace(plain, manager.WithReconcileAll(false))
	require.ErrorContains(t, err, "not a manager.Successor", "existing name")
	freePlain := newRunnable("free", true)
	err = m.AddOrReplace(freePlain, manager.WithReconcileAll(false))
	require.ErrorContains(t, err, "not a manager.Successor", "free name")

	assert.Equal(t, int32(1), active.Load(), "the old runnable keeps running")
	assert.Equal(t, int32(1), old.starts.Load())
	plain.assertNotStartedWithin(t, 50*time.Millisecond)
	assert.ErrorContains(t, m.StartController("free"), "no controller named", "the refused runnable was not added")

	// By default a plain NamedRunnable replaces the old one after it stopped.
	require.NoError(t, m.AddOrReplace(plain))
	plain.waitStarted(t)
	require.NoError(t, stop())
}

func TestAddOrReplaceOnAStoppingManagerFails(t *testing.T) {
	m := newManager(t, manager.Options{})
	stop := start(t, m)
	require.NoError(t, stop())

	assert.ErrorContains(t, m.AddOrReplace(newSwap("late", new(atomic.Int32))), "stopping")
}

// A failed replacement leaves the old runnable running, as ReplaceController
// does.
func TestAddOrReplaceWhosePrepareFailsLeavesTheOldRunnableRunning(t *testing.T) {
	m := newManager(t, manager.Options{})
	var active atomic.Int32
	old := newSwap("swapped", &active)
	require.NoError(t, m.Add(old))
	start(t, m)
	old.waitStarted(t)
	broken := newSwap("swapped", &active)
	broken.prepareErr = fmt.Errorf("cannot build")

	require.ErrorContains(t, m.AddOrReplace(broken), "cannot build")

	assert.Equal(t, int32(1), active.Load())
	broken.assertNeverStarted(t)
}

// slowToStop returns from Start only once release is closed, after its
// context ended and stopping was closed.
type slowToStop struct {
	*swapRunnable
	release  chan struct{}
	stopping chan struct{}
}

func (r *slowToStop) Start(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		close(r.stopping)
	}()
	err := r.swapRunnable.Start(ctx)
	<-r.release
	return err
}

// RemoveController frees the name before the removed run has returned: an
// AddOrReplace (or Add) of that name in the window must not start its
// runnable next to the one that is still stopping.
func TestAddOrReplaceDuringARemoveStartsItsRunnableOnlyOnceTheRemovedOneReturned(t *testing.T) {
	m := newManager(t, manager.Options{})
	var active atomic.Int32
	slow := &slowToStop{swapRunnable: newSwap("swapped", &active), release: make(chan struct{}), stopping: make(chan struct{})}
	require.NoError(t, m.Add(slow))
	stop := start(t, m)
	slow.waitStarted(t)
	removed := make(chan error, 1)
	go func() { removed <- m.RemoveController("swapped") }()
	<-slow.stopping

	next := newSwap("swapped", &active)
	added := make(chan error, 1)
	go func() { added <- m.AddOrReplace(next) }()
	select {
	case err := <-added:
		t.Fatalf("AddOrReplace returned %v while the removed runnable still stops", err)
	case <-time.After(50 * time.Millisecond):
	}
	next.assertNeverStarted(t)

	close(slow.release)
	require.NoError(t, <-removed)
	require.NoError(t, <-added)
	next.waitStarted(t)
	assert.Equal(t, int32(1), active.Load())
	require.NoError(t, stop())
}

// isLostToRemove reports the error of a replace that a RemoveController won:
// the remove is the only thing that may make AddOrReplace fail.
func isLostToRemove(err error) bool {
	return err != nil && strings.Contains(err.Error(), "was removed or the manager stopped while it was replaced")
}

// Many goroutines AddOrReplace the same and different names while others
// remove them. Without a remove none may fail, whichever one adds and
// whichever ones replace; with removes, a call either leaves its runnable
// registered or says clearly that the remove won. The runnables never overlap.
func TestAddOrReplaceCalledConcurrentlyOnTheSameAndOnDifferentNamesNeverFailsOnTheRace(t *testing.T) {
	for _, removers := range []int{0, 3} {
		t.Run(fmt.Sprintf("removers=%d", removers), func(t *testing.T) {
			baseline := concurrencytest.Baseline()
			m := newManager(t, manager.Options{})
			stop := start(t, m)
			names := []string{"a", "b", "c", "d"}
			actives := map[string]*atomic.Int32{}
			for _, n := range names {
				actives[n] = new(atomic.Int32)
			}

			var wg sync.WaitGroup
			var adders sync.WaitGroup
			done := make(chan struct{})
			var lost, added atomic.Int32
			for g := range 12 {
				adders.Go(func() {
					for i := range 25 {
						name := names[(g+i)%len(names)]
						if g%3 == 0 {
							name = "a" // most goroutines fight for one name
						}
						err := m.AddOrReplace(newSwap(name, actives[name]))
						switch {
						case err == nil:
							added.Add(1)
						case removers > 0 && isLostToRemove(err):
							lost.Add(1)
						default:
							t.Errorf("AddOrReplace %s: %v", name, err)
						}
					}
				})
			}
			for range removers {
				wg.Go(func() {
					for i := 0; ; i++ {
						select {
						case <-done:
							return
						case <-time.After(time.Millisecond):
						}
						err := m.RemoveController(names[i%len(names)])
						assert.True(t, err == nil || strings.Contains(err.Error(), "no controller named"), "RemoveController: %v", err)
					}
				})
			}
			concurrencytest.Join(t, &adders, time.Minute)
			close(done)
			concurrencytest.Join(t, &wg, time.Minute)
			t.Logf("succeeded=%d, lost to a remove=%d", added.Load(), lost.Load())
			assert.Positive(t, added.Load())

			// One more call per name leaves it registered and running.
			for _, n := range names {
				r := newSwap(n, actives[n])
				require.NoError(t, m.AddOrReplace(r), n)
				assert.ErrorContains(t, m.Add(newSwap(n, actives[n])), "already exists", n)
				r.waitStarted(t)
				assert.Equal(t, int32(1), actives[n].Load(), "one runnable runs under %s", n)
			}
			for _, n := range names {
				require.NoError(t, m.RemoveController(n))
				assert.Zero(t, actives[n].Load(), "%s stopped", n)
				assert.ErrorContains(t, m.StartController(n), "no controller named", "the name is free again")
			}
			require.NoError(t, stop())
			concurrencytest.NoLeak(t, baseline)
		})
	}
}
