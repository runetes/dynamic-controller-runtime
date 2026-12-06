// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

// ReplaceController battle-tested on a live manager (docs/testing.md,
// "Replacing a controller"): many swaps in a row, swaps interleaved with the
// other calls of the manager, a shutdown or a missing election in the middle of
// one, replacements that fail. Each test ends with every informer released
// and no goroutine left (Cache.Informers, concurrencytest.NoLeak).
//
// As in the other replace tests, an event of the overlap window may go to the
// old controller: reconciles are asserted as "by some controller", and by the
// last one only once the swaps settled.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/runetes/dynamic-controller-runtime/internal/concurrencytest"
	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

// resourceOf maps a kind the tests watch to its resource.
var resourceOf = map[schema.GroupVersionKind]schema.GroupVersionResource{
	configMapGVK: configMaps, secretGVK: secrets, namespaceGVK: namespaces,
}

// ledger records which controller (tag) reconciled which request.
type ledger struct {
	mu   sync.Mutex
	seen map[reconcile.Request]map[string]int
}

func newLedger() *ledger { return &ledger{seen: map[reconcile.Request]map[string]int{}} }

func (l *ledger) reconciler(tag string) reconcile.Reconciler {
	return reconcile.Func(func(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.seen[req] == nil {
			l.seen[req] = map[string]int{}
		}
		l.seen[req][tag]++
		return reconcile.Result{}, nil
	})
}

// count is how many times the controller tag reconciled req.
func (l *ledger) count(tag string, req reconcile.Request) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.seen[req][tag]
}

// tags lists, sorted, the controllers that reconciled anything.
func (l *ledger) tags() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	set := map[string]bool{}
	for _, byTag := range l.seen {
		for tag := range byTag {
			set[tag] = true
		}
	}
	tags := make([]string, 0, len(set))
	for tag := range set {
		tags = append(tags, tag)
	}
	slices.Sort(tags)
	return tags
}

// reconciledBySome tells whether some controller reconciled req.
func (l *ledger) reconciledBySome(req reconcile.Request) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.seen[req]) > 0
}

// warmedUp starts a cluster and a manager, and runs one controller on it, so
// that the connections the API client pools exist before the goroutine
// baseline is taken. It returns with no controller and no informer.
func warmedUp(t *testing.T, opts manager.Options) (cluster, manager.Manager, func() error, goleak.Option) {
	t.Helper()
	k8s := startCluster(t)
	m, err := manager.New(k8s.cfg, opts)
	require.NoError(t, err)
	stop := start(t, m)
	watchConfigMaps(t, m, "warm-up", newLedger().reconciler("warm-up"))
	require.Eventually(t, func() bool { return slices.Equal(informerInfos(m), []cache.InformerInfo{info(configMaps, 1)}) },
		waitTimeout, 20*time.Millisecond, "the warm-up controller never synced")
	require.NoError(t, m.RemoveController("warm-up"))
	require.Empty(t, m.GetCache().Informers())
	return k8s, m, stop, concurrencytest.Baseline()
}

func informerInfos(m manager.Manager) []cache.InformerInfo { return m.GetCache().Informers() }

func info(gvr schema.GroupVersionResource, watches int) cache.InformerInfo {
	return cache.InformerInfo{GVR: gvr, Watches: watches, Synced: true}
}

// sortedInfos orders infos as Cache.Informers does.
func sortedInfos(infos ...cache.InformerInfo) []cache.InformerInfo {
	slices.SortFunc(infos, func(a, b cache.InformerInfo) int { return strings.Compare(a.GVR.String(), b.GVR.String()) })
	return infos
}

// replacement builds the controller "swapped", not added to m, that watches
// gvks and reconciles under tag.
func replacement(t *testing.T, m manager.Manager, led *ledger, tag string, gvks ...schema.GroupVersionKind) controller.Controller {
	t.Helper()
	return unmanaged(t, m, "swapped", controller.Options{Reconciler: led.reconciler(tag), CacheSyncTimeout: 5 * time.Second}, gvks...)
}

func TestHundredsOfBackToBackSwapsKeepTheSharedInformerRunningAndEndOnTheLastController(t *testing.T) {
	k8s, m, stop, baseline := warmedUp(t, manager.Options{})
	led := newLedger()
	watchConfigMaps(t, m, "swapped", led.reconciler("swap-0"))
	// Each set shares a kind with the one before it, and the pairs differ in
	// the kinds only one of the two watches.
	sets := [][]schema.GroupVersionKind{
		{configMapGVK, secretGVK}, {secretGVK, namespaceGVK}, {namespaceGVK, configMapGVK}, {configMapGVK},
	}
	previous := []schema.GroupVersionKind{configMapGVK}

	// The shared informers are checked all along: each is held, synced, by
	// at least one watch from before the swap to after it.
	var mu sync.Mutex
	var shared []schema.GroupVersionResource
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(2 * time.Millisecond):
			}
			mu.Lock()
			held := map[schema.GroupVersionResource]cache.InformerInfo{}
			for _, in := range m.GetCache().Informers() {
				held[in.GVR] = in
			}
			for _, gvr := range shared {
				if in := held[gvr]; in.Watches < 1 || !in.Synced {
					t.Errorf("the informer of %s, kept by old and new, dropped to %+v", gvr.Resource, in)
				}
			}
			mu.Unlock()
		}
	})

	const swaps = 120
	for i := 1; i <= swaps; i++ {
		k8s.createConfigMap(t, fmt.Sprintf("obj-%03d", i))
		next := sets[i%len(sets)]
		mu.Lock()
		shared = shared[:0]
		for _, gvk := range next {
			if slices.Contains(previous, gvk) {
				shared = append(shared, resourceOf[gvk])
			}
		}
		mu.Unlock()

		require.NoError(t, m.ReplaceController("swapped", replacement(t, m, led, fmt.Sprintf("swap-%d", i), next...),
			manager.WithReconcileAll(i%2 == 0)), "swap %d", i)

		var want []cache.InformerInfo
		for _, gvk := range next {
			want = append(want, info(resourceOf[gvk], 1))
		}
		require.Equal(t, sortedInfos(want...), m.GetCache().Informers(),
			"swap %d: the kinds only the old controller watched are stopped, the new ones started, the shared ones held once", i)
		previous = next
	}
	close(done)
	concurrencytest.Join(t, &wg, time.Minute)

	// Every object was reconciled by some controller, the settled one
	// reconciles what changes, and no earlier one does.
	for i := 1; i <= swaps; i++ {
		req := cm(fmt.Sprintf("obj-%03d", i))
		require.Eventually(t, func() bool { return led.reconciledBySome(req) }, waitTimeout, 20*time.Millisecond, "%v was lost", req)
	}
	k8s.createConfigMap(t, "last")
	require.Eventually(t, func() bool { return led.count("swap-120", cm("last")) > 0 }, waitTimeout, 20*time.Millisecond)
	time.Sleep(quietPeriod)
	for i := range swaps {
		assert.Zero(t, led.count(fmt.Sprintf("swap-%d", i), cm("last")), "swap-%d reconciled an object created after the swaps settled", i)
	}

	require.NoError(t, m.RemoveController("swapped"))
	assert.Empty(t, m.GetCache().Informers(), "the informers return to the baseline")
	require.NoError(t, stop())
	concurrencytest.NoLeak(t, baseline)
}

// interleaving is a call another goroutine makes while a swap is under way.
type interleaving struct {
	name string
	call func(t *testing.T, m manager.Manager, led *ledger, name string) error
	// wantErr is what the call returns, empty for none.
	wantErr string
	// outcome is what the swap leaves: "runs" (the replacement runs), "stopped"
	// (it is installed, stopped) or "removed" (the swap failed, the name is free).
	outcome string
}

func TestEveryCallInterleavedWithASwapLeavesOneControllerPerNameAndNoInformerBehind(t *testing.T) {
	interleavings := []interleaving{
		{"StopController", func(_ *testing.T, m manager.Manager, _ *ledger, n string) error { return m.StopController(n) }, "", "stopped"},
		{"StartController", func(_ *testing.T, m manager.Manager, _ *ledger, n string) error { return m.StartController(n) }, "", "runs"},
		{"StopController then StartController", func(_ *testing.T, m manager.Manager, _ *ledger, n string) error {
			if err := m.StopController(n); err != nil {
				return err
			}
			return m.StartController(n)
		}, "", "runs"},
		{"RemoveController", func(_ *testing.T, m manager.Manager, _ *ledger, n string) error { return m.RemoveController(n) }, "", "removed"},
		{"Add of the same name", func(t *testing.T, m manager.Manager, led *ledger, n string) error {
			c, err := controller.NewUnmanaged(n, controller.Options{Reconciler: led.reconciler(n + "/dup")})
			require.NoError(t, err)
			return m.Add(c)
		}, "already exists", "runs"},
		{"Add of another name", func(t *testing.T, m manager.Manager, led *ledger, n string) error {
			watchConfigMaps(t, m, n+"-other", led.reconciler(n+"/other"))
			return nil
		}, "", "runs"},
	}
	windows := []struct {
		name    string
		install func(testing.TB, func(string))
	}{
		{"once the replacement is prepared", manager.OnReplacePrepared},
		{"once the old controller is told to stop", manager.OnStopControllerWaits},
	}
	k8s, m, stop, baseline := warmedUp(t, manager.Options{})
	k8s.createConfigMap(t, "seed")
	led := newLedger()

	for w, window := range windows {
		for i, call := range interleavings {
			t.Run(window.name+"/"+call.name, func(t *testing.T) {
				name := fmt.Sprintf("swapped-%d-%d", w, i)
				watchConfigMaps(t, m, name, led.reconciler(name+"/old"))
				require.Eventually(t, func() bool { return led.count(name+"/old", cm("seed")) > 0 }, waitTimeout, 20*time.Millisecond)

				var callErr error
				var called bool
				window.install(t, func(string) {
					// StopController and RemoveController call the hook of
					// the second window themselves.
					if called {
						return
					}
					called = true
					callErr = call.call(t, m, led, name)
				})
				next, err := controller.NewUnmanaged(name, controller.Options{Reconciler: led.reconciler(name + "/new"), CacheSyncTimeout: 5 * time.Second})
				require.NoError(t, err)
				_, err = next.Watch(source.KindGVK(m.GetCache(), configMapGVK, &handler.EnqueueRequestForObject{}))
				require.NoError(t, err)

				err = m.ReplaceController(name, next)

				if call.wantErr == "" {
					assert.NoError(t, callErr)
				} else {
					assert.ErrorContains(t, callErr, call.wantErr)
				}
				others := 0
				if call.name == "Add of another name" {
					others = 1
				}
				switch call.outcome {
				case "runs":
					require.NoError(t, err)
					require.Eventually(t, func() bool { return led.count(name+"/new", cm("seed")) > 0 }, waitTimeout, 20*time.Millisecond)
					assert.Equal(t, []cache.InformerInfo{info(configMaps, 1+others)}, m.GetCache().Informers(), "only the new controller holds the informer")
				case "stopped":
					require.NoError(t, err)
					assert.Equal(t, 0, len(m.GetCache().Informers()), "the prepared watches are released")
					time.Sleep(quietPeriod / 2)
					assert.Zero(t, led.count(name+"/new", cm("seed")), "a stopped controller stays stopped through the swap")
					require.NoError(t, m.StartController(name))
					require.Eventually(t, func() bool { return led.count(name+"/new", cm("seed")) > 0 }, waitTimeout, 20*time.Millisecond)
					assert.Equal(t, []cache.InformerInfo{info(configMaps, 1)}, m.GetCache().Informers())
				case "removed":
					require.ErrorContains(t, err, "removed or the manager stopped")
					assert.Empty(t, m.GetCache().Informers(), "the prepared watches are released with the old controller's")
					watchConfigMaps(t, m, name, led.reconciler(name+"/again"))
					require.Eventually(t, func() bool { return led.count(name+"/again", cm("seed")) > 0 }, waitTimeout, 20*time.Millisecond, "the name is free")
					assert.Zero(t, led.count(name+"/new", cm("seed")))
				}

				if others > 0 {
					require.NoError(t, m.RemoveController(name+"-other"))
				}
				require.NoError(t, m.RemoveController(name))
				assert.Empty(t, m.GetCache().Informers(), "the informers return to the baseline")
			})
		}
	}
	require.NoError(t, stop())
	concurrencytest.NoLeak(t, baseline)
}

func TestAShutdownInTheMiddleOfASwapOfRealControllersReleasesEveryInformer(t *testing.T) {
	windows := map[string]func(testing.TB, func(string)){
		"once the replacement is prepared":        manager.OnReplacePrepared,
		"once the old controller is told to stop": manager.OnStopControllerWaits,
	}
	for name, install := range windows {
		t.Run(name, func(t *testing.T) {
			k8s, m, stop, baseline := warmedUp(t, manager.Options{})
			k8s.createConfigMap(t, "seed")
			led := newLedger()
			watchConfigMaps(t, m, "swapped", led.reconciler("old"))
			require.Eventually(t, func() bool { return led.count("old", cm("seed")) > 0 }, waitTimeout, 20*time.Millisecond)
			var stopErr error
			install(t, func(string) { stopErr = stop() })

			err := m.ReplaceController("swapped", replacement(t, m, led, "new", configMapGVK, namespaceGVK))

			require.ErrorContains(t, err, "removed or the manager stopped")
			assert.NoError(t, stopErr)
			assert.Empty(t, m.GetCache().Informers(), "what the replacement prepared and what the old controller held are released")
			assert.Zero(t, led.count("new", cm("seed")), "the replacement never ran")
			concurrencytest.NoLeak(t, baseline)
		})
	}
}

func TestSwapsOfAControllerOfAManagerThatIsNotElectedYetStartNothingUntilItIs(t *testing.T) {
	k8s := startCluster(t)
	k8s.create(t, namespaces, "", "leader-election")
	leaderManager := func() manager.Manager {
		lease, renew, retry := 2*time.Second, 1500*time.Millisecond, 200*time.Millisecond
		m, err := manager.New(k8s.cfg, manager.Options{
			LeaderElection:                true,
			LeaderElectionID:              "swap-lock",
			LeaderElectionNamespace:       "leader-election",
			LeaderElectionReleaseOnCancel: true,
			LeaseDuration:                 &lease, RenewDeadline: &renew, RetryPeriod: &retry,
		})
		require.NoError(t, err)
		return m
	}
	first, second := leaderManager(), leaderManager()
	led := newLedger()
	watchConfigMaps(t, second, "swapped", led.reconciler("old"))
	stopFirst := start(t, first)
	select {
	case <-first.Elected():
	case <-time.After(waitTimeout):
		t.Fatal("the first manager was never elected")
	}
	stopSecond := start(t, second)
	k8s.createConfigMap(t, "seed")
	time.Sleep(3 * time.Second)
	baseline := concurrencytest.Baseline()
	require.Empty(t, led.tags(), "the second manager is not elected: nothing reconciles")

	const swaps = 100
	for i := 1; i <= swaps; i++ {
		require.NoError(t, second.ReplaceController("swapped", replacement(t, second, led, fmt.Sprintf("new-%d", i), configMapGVK),
			manager.WithReconcileAll(i%2 == 0)), "swap %d", i)
	}
	require.NoError(t, second.StopController("swapped"))
	require.NoError(t, second.ReplaceController("swapped", replacement(t, second, led, "new-stopped", configMapGVK)))
	require.NoError(t, second.StartController("swapped"))
	require.NoError(t, second.ReplaceController("swapped", replacement(t, second, led, "new-last", configMapGVK)))
	time.Sleep(quietPeriod)
	assert.Empty(t, second.GetCache().Informers(), "no swap started an informer")
	assert.Empty(t, led.tags(), "no replacement ran before the election")

	require.NoError(t, stopFirst())
	select {
	case <-second.Elected():
	case <-time.After(waitTimeout):
		t.Fatal("the second manager was never elected")
	}
	require.Eventually(t, func() bool { return led.count("new-last", cm("seed")) > 0 }, waitTimeout, 20*time.Millisecond)
	time.Sleep(quietPeriod)
	assert.Equal(t, []string{"new-last"}, led.tags(), "only the last replacement ever ran")
	assert.Equal(t, []cache.InformerInfo{info(configMaps, 1)}, second.GetCache().Informers())

	require.NoError(t, second.RemoveController("swapped"))
	assert.Empty(t, second.GetCache().Informers())
	require.NoError(t, stopSecond())
	concurrencytest.NoLeak(t, baseline)
}

func TestReplacementsThatFailLeaveTheOldControllerReconcilingAndTheNameTaken(t *testing.T) {
	k8s, m, stop, baseline := warmedUp(t, manager.Options{})
	k8s.createConfigMap(t, "seed")
	led := newLedger()
	old, err := controller.New("swapped", m, controller.Options{Reconciler: led.reconciler("old")})
	require.NoError(t, err)
	_, err = old.Watch(source.KindGVK(m.GetCache(), configMapGVK, &handler.EnqueueRequestForObject{}))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return led.count("old", cm("seed")) > 0 }, waitTimeout, 20*time.Millisecond)
	onlyConfigMaps := []cache.InformerInfo{info(configMaps, 1)}
	stillOld := func(what string, i int) {
		t.Helper()
		assert.Equal(t, onlyConfigMaps, m.GetCache().Informers(), "%s %d: what the failed replacement acquired is released", what, i)
		assert.ErrorContains(t, m.Add(replacement(t, m, led, "dup", configMapGVK)), "already exists", "%s %d: the name is never free", what, i)
	}

	// The shared informer of the half-built replacement is acquired, then
	// released again; its other watch never syncs.
	missing := schema.GroupVersionKind{Group: "missing.example.com", Version: "v1", Kind: "Missing"}
	for i := range 2 {
		broken := unmanaged(t, m, "swapped", controller.Options{Reconciler: led.reconciler("new"), CacheSyncTimeout: time.Second}, configMapGVK)
		_, err := broken.Watch(source.KindGVK(m.GetCache(), missing, &handler.EnqueueRequestForObject{}))
		require.NoError(t, err)
		require.Error(t, m.ReplaceController("swapped", broken))
		stillOld("half-built replacement", i)
	}
	// A replacement that is refused before it acquires anything.
	for i := range 100 {
		require.ErrorContains(t, m.ReplaceController("swapped", old), "cannot replace itself")
		stillOld("refused replacement", i)
	}
	k8s.createConfigMap(t, "after-failures")
	require.Eventually(t, func() bool { return led.count("old", cm("after-failures")) > 0 }, waitTimeout, 20*time.Millisecond, "the old controller still reconciles")
	assert.Equal(t, []string{"old"}, led.tags(), "no failed replacement reconciled anything")

	require.NoError(t, m.ReplaceController("swapped", replacement(t, m, led, "good", configMapGVK)), "a replacement can still follow the failures")
	k8s.createConfigMap(t, "after-swap")
	require.Eventually(t, func() bool { return led.count("good", cm("after-swap")) > 0 }, waitTimeout, 20*time.Millisecond)

	require.NoError(t, m.RemoveController("swapped"))
	assert.Empty(t, m.GetCache().Informers())
	require.NoError(t, stop())
	concurrencytest.NoLeak(t, baseline)
}
