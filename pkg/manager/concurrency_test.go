// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

// Concurrency of the by-name controller calls (docs/testing.md,
// "Concurrency"). Run with -race.

import (
	"context"
	"errors"
	"math/rand/v2"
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

// errStartedWhileRunning is returned by a runnable the manager started while
// its previous Start had not returned.
var errStartedWhileRunning = errors.New("started while running")

// exclusiveRunnable runs until its context ends and fails a Start that
// overlaps its previous one; running counts the Starts of every runnable of
// a test that have not returned.
func exclusiveRunnable(name string, running *atomic.Int32) *funcRunnable {
	var active atomic.Int32
	return &funcRunnable{name: name, leader: true, fn: func(ctx context.Context) error {
		if active.Add(1) != 1 {
			active.Add(-1)
			return errStartedWhileRunning
		}
		running.Add(1)
		<-ctx.Done()
		running.Add(-1)
		active.Add(-1)
		return nil
	}}
}

func TestConcurrentAddStopStartAndRemoveByNameNeverOverlapARunnableAndLeaveNoneRunning(t *testing.T) {
	baseline := concurrencytest.Baseline()
	m := newManager(t, manager.Options{})
	stop := start(t, m)
	var running atomic.Int32
	names := []string{"r0", "r1", "r2", "r3"}
	unknown := func(err error) bool { return err != nil && strings.Contains(err.Error(), "no controller named") }
	// The successful calls of each kind, so that the test shows the churn
	// made every call.
	var adds, stops, starts, removes atomic.Int32

	var wg sync.WaitGroup
	for g := range 12 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(g), 3))
			for range 100 {
				// Lets the runnables started asynchronously interleave with
				// the next call.
				time.Sleep(time.Duration(rnd.IntN(500)) * time.Microsecond)
				name := names[rnd.IntN(len(names))]
				switch rnd.IntN(4) {
				case 0:
					if err := m.Add(exclusiveRunnable(name, &running)); err != nil {
						assert.ErrorContains(t, err, "already exists")
					} else {
						adds.Add(1)
					}
				case 1:
					if err := m.StopController(name); !unknown(err) && assert.NoError(t, err, "StopController") {
						stops.Add(1)
					}
				case 2:
					if err := m.StartController(name); !unknown(err) && assert.NoError(t, err, "StartController") {
						starts.Add(1)
					}
				case 3:
					if err := m.RemoveController(name); !unknown(err) && assert.NoError(t, err, "RemoveController") {
						removes.Add(1)
					}
				}
			}
		})
	}
	concurrencytest.Join(t, &wg, time.Minute)
	for call, n := range map[string]int32{"Add": adds.Load(), "StopController": stops.Load(), "StartController": starts.Load(), "RemoveController": removes.Load()} {
		assert.Positive(t, n, "%s never succeeded", call)
	}

	for _, name := range names {
		if err := m.RemoveController(name); !unknown(err) {
			require.NoError(t, err, "RemoveController %s", name)
		}
	}
	assert.Zero(t, running.Load(), "runnables still running once every name is removed")
	require.NoError(t, stop())
	concurrencytest.NoLeak(t, baseline)
}
