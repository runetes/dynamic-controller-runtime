// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

// Concurrent ReplaceController calls on one name (docs/testing.md, "Replacing
// a controller"): they serialise, so the name is never free, no call fails, and
// one replacement ends up running. As in the other replace tests an event of
// an overlap window may go to a controller about to be replaced, so the test
// asserts what was reconciled by some controller, and by exactly one, the
// winner, only once the swaps settled.

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/runetes/dynamic-controller-runtime/internal/concurrencytest"
	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

// reconcilers lists, sorted, the controllers that reconciled req.
func (l *ledger) reconcilers(req reconcile.Request) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var tags []string
	for tag := range l.seen[req] {
		tags = append(tags, tag)
	}
	slices.Sort(tags)
	return tags
}

func TestControllersReplacedConcurrentlyUnderTheSameNameSerialiseAndLeaveOneWinner(t *testing.T) {
	for _, reconcileAll := range []bool{true, false} {
		t.Run(fmt.Sprintf("reconcileAll=%t", reconcileAll), func(t *testing.T) {
			k8s, m, stop, baseline := warmedUp(t, manager.Options{})
			led := newLedger()
			watchConfigMaps(t, m, "swapped", led.reconciler("initial"))
			// The first controller runs before anything replaces it: a swap
			// prepared while its informer still lists would see it unsynced.
			require.Eventually(t, func() bool { return slices.Equal(informerInfos(m), []cache.InformerInfo{info(configMaps, 1)}) },
				waitTimeout, 20*time.Millisecond, "the first controller never synced")

			const swappers, swapsEach = 8, 6
			var wg sync.WaitGroup
			var swapped atomic.Int32
			done := make(chan struct{})

			// The name is never free, and the shared informer never drops to
			// zero watches nor holds more than the old and the new one of a
			// swap, while the replacements queue behind each other.
			wg.Go(func() {
				for {
					select {
					case <-done:
						return
					case <-time.After(2 * time.Millisecond):
					}
					assert.ErrorContains(t, m.Add(newSwap("swapped", new(atomic.Int32))), "already exists", "the name was free")
					for _, in := range m.GetCache().Informers() {
						if in.GVR != configMaps {
							t.Errorf("unexpected informer %+v", in)
						} else if !in.Synced || in.Watches < 1 || in.Watches > 2 {
							t.Errorf("the ConfigMap informer is %+v, want synced with one or two watches", in)
						}
					}
				}
			})
			// Events flow while the swaps run.
			var created atomic.Int32
			wg.Go(func() {
				for i := 0; ; i++ {
					select {
					case <-done:
						return
					case <-time.After(5 * time.Millisecond):
					}
					k8s.createConfigMap(t, fmt.Sprintf("flow-%03d", i))
					created.Add(1)
				}
			})

			var swappersWG sync.WaitGroup
			for g := range swappers {
				swappersWG.Go(func() {
					for i := range swapsEach {
						tag := fmt.Sprintf("swap-%d-%d", g, i)
						err := m.ReplaceController("swapped", replacement(t, m, led, tag, configMapGVK),
							manager.WithReconcileAll(reconcileAll))
						if assert.NoError(t, err, tag) {
							swapped.Add(1)
						}
					}
				})
			}
			concurrencytest.Join(t, &swappersWG, time.Minute)
			close(done)
			concurrencytest.Join(t, &wg, time.Minute)
			require.Equal(t, int32(swappers*swapsEach), swapped.Load(), "every replacement succeeded")

			// One controller is left, with one watch.
			assert.Equal(t, []cache.InformerInfo{info(configMaps, 1)}, m.GetCache().Informers())

			// Every event was reconciled by some controller (eventual
			// consistency: the one then running, not necessarily the last).
			for i := range int(created.Load()) {
				req := cm(fmt.Sprintf("flow-%03d", i))
				require.Eventually(t, func() bool { return led.reconciledBySome(req) }, waitTimeout, 20*time.Millisecond, "%v was lost", req)
			}

			// The swaps settled: objects created now reach a single controller,
			// the same for all, one of the replacements.
			var winner string
			for i := range 3 {
				name := fmt.Sprintf("settled-%d", i)
				k8s.createConfigMap(t, name)
				require.Eventually(t, func() bool { return len(led.reconcilers(cm(name))) > 0 }, waitTimeout, 20*time.Millisecond)
				time.Sleep(quietPeriod / 4)
				tags := led.reconcilers(cm(name))
				require.Len(t, tags, 1, "an object created after the swaps settled reached %v", tags)
				if winner == "" {
					winner = tags[0]
				}
				assert.Equal(t, winner, tags[0], "one winner")
			}
			assert.True(t, strings.HasPrefix(winner, "swap-"), "the winner %q is a replacement", winner)

			require.NoError(t, m.RemoveController("swapped"))
			assert.Empty(t, m.GetCache().Informers(), "the informers return to the baseline")
			require.NoError(t, stop())
			concurrencytest.NoLeak(t, baseline)
		})
	}
}
