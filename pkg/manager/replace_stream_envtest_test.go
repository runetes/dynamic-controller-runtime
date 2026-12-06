// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package manager_test

// A steady stream of creates, updates and deletes across swaps loses no
// event (docs/testing.md, "Replacing a controller"). As in
// replace_nolost_envtest_test.go the guarantee is eventual consistency: the
// old or the new controller may reconcile an event of the overlap window, so
// the tests assert that the final state of every object was reconciled by
// some controller and that the new one sees what changes after the swaps.

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/runetes/dynamic-controller-runtime/internal/concurrencytest"
	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

// deleted stands for the resourceVersion of an object that no longer exists.
const deleted = "<deleted>"

// seen is what a controller last observed of an object.
type seen struct{ tag, version string }

// lastSeen is a reconciler that reads each object from the API server, so
// that what it records is the state at the time of its reconcile, and keeps
// the last observation of every object whichever controller made it.
type lastSeen struct {
	cluster cluster
	// delay slows every reconcile down, so that the controller's queue holds
	// a backlog when it is replaced: what only that queue knows (a deletion
	// the replacement never replays) is lost unless the swap carries it over.
	delay time.Duration
	mu    sync.Mutex
	last  map[string]seen
}

func newLastSeen(c cluster, delay time.Duration) *lastSeen {
	return &lastSeen{cluster: c, delay: delay, last: map[string]seen{}}
}

// reconciler returns a reconciler recording its observations under tag.
func (l *lastSeen) reconciler(tag string) reconcile.Reconciler {
	return reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		time.Sleep(l.delay)
		version := deleted
		obj, err := l.cluster.client.Resource(configMaps).Namespace(req.Namespace).Get(ctx, req.Name, metav1.GetOptions{})
		switch {
		case err == nil:
			version = obj.GetResourceVersion()
		case !apierrors.IsNotFound(err):
			return reconcile.Result{}, err
		}
		l.mu.Lock()
		l.last[req.Name] = seen{tag: tag, version: version}
		l.mu.Unlock()
		return reconcile.Result{}, nil
	})
}

func (l *lastSeen) of(name string) seen {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last[name]
}

// stream creates, updates and deletes ConfigMaps at a steady pace, and
// remembers the resourceVersion each survivor ended with.
type stream struct {
	cluster cluster
	names   []string
	mu      sync.Mutex
	final   map[string]string // name -> last resourceVersion written; deleted: deleted
}

func (s *stream) record(name, version string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.final[name] = version
}

func (s *stream) expected() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.final))
	for k, v := range s.final {
		out[k] = v
	}
	return out
}

// touch changes name with a merge patch, which never conflicts.
func (s *stream) touch(ctx context.Context, name string, round int) error {
	patch := fmt.Sprintf(`{"data":{"round":"%d"}}`, round)
	obj, err := s.cluster.client.Resource(configMaps).Namespace(metav1.NamespaceDefault).
		Patch(ctx, name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	if err != nil {
		return err
	}
	s.record(name, obj.GetResourceVersion())
	return nil
}

// run creates every name, then updates the survivors round after round and
// deletes one name per round, until swapped is closed and every deletion was
// made, for at least minRounds rounds.
func (s *stream) run(ctx context.Context, swapped <-chan struct{}, pace time.Duration, minRounds int) error {
	for _, n := range s.names {
		obj := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata":   map[string]any{"name": n, "namespace": metav1.NamespaceDefault},
		}}
		created, err := s.cluster.client.Resource(configMaps).Namespace(metav1.NamespaceDefault).
			Create(ctx, obj, metav1.CreateOptions{})
		if err != nil {
			return err
		}
		s.record(n, created.GetResourceVersion())
		time.Sleep(pace)
	}
	var doomed []string // every third name is deleted, one per round
	for i, n := range s.names {
		if i%3 == 0 {
			doomed = append(doomed, n)
		}
	}
	gone := map[string]bool{}
	for round := 1; ; round++ {
		for _, n := range s.names {
			if gone[n] {
				continue
			}
			if err := s.touch(ctx, n, round); err != nil {
				return err
			}
			time.Sleep(pace)
		}
		if len(doomed) > 0 {
			n := doomed[0]
			doomed = doomed[1:]
			if err := s.cluster.client.Resource(configMaps).Namespace(metav1.NamespaceDefault).Delete(ctx, n, metav1.DeleteOptions{}); err != nil {
				return err
			}
			gone[n] = true
			s.record(n, deleted)
			time.Sleep(pace)
		}
		select {
		case <-swapped:
			if len(doomed) == 0 && round >= minRounds {
				return nil
			}
		default:
		}
	}
}

func TestEveryObjectCreatedUpdatedAndDeletedWhileControllersAreReplacedIsSeenInItsFinalState(t *testing.T) {
	for _, reconcileAll := range []bool{true, false} {
		t.Run(fmt.Sprintf("reconcileAll=%t", reconcileAll), func(t *testing.T) {
			k8s := startCluster(t)
			m, err := manager.New(k8s.cfg, manager.Options{})
			require.NoError(t, err)
			observed := newLastSeen(k8s, 40*time.Millisecond)
			old, err := controller.New("swapped", m, controller.Options{Reconciler: observed.reconciler("old")})
			require.NoError(t, err)
			_, err = old.Watch(source.KindGVK(m.GetCache(), configMapGVK, &handler.EnqueueRequestForObject{}))
			require.NoError(t, err)
			start(t, m)

			s := &stream{cluster: k8s, final: map[string]string{}}
			for i := range 9 {
				s.names = append(s.names, fmt.Sprintf("stream-%02d", i))
			}
			swapped := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				assert.NoError(t, s.run(t.Context(), swapped, 10*time.Millisecond, 3))
			}()

			// Swap while the stream flows, twice, the second time after the
			// first replacement has served.
			// Each swap is preceded by a deletion, which the slow reconciler
			// leaves queued behind the stream's updates when the swap starts:
			// the replacement does not replay a deleted object, so only the
			// requests the swap carries over reach it.
			victims := []string{"victim-1", "victim-2"}
			for _, v := range victims {
				k8s.createConfigMap(t, v)
				s.record(v, "created")
			}
			for i, tag := range []string{"new1", "new2"} {
				time.Sleep(200 * time.Millisecond)
				require.NoError(t, k8s.client.Resource(configMaps).Namespace(metav1.NamespaceDefault).
					Delete(t.Context(), victims[i], metav1.DeleteOptions{}))
				s.record(victims[i], deleted)
				require.NoError(t, m.ReplaceController("swapped",
					unmanaged(t, m, "swapped", controller.Options{Reconciler: observed.reconciler(tag)}, configMapGVK),
					manager.WithReconcileAll(reconcileAll)))
			}
			close(swapped)
			concurrencytest.Join(t, &wg, time.Minute)

			// Whoever reconciled it, each object's last observation is its
			// final state, and each deletion was observed.
			want := s.expected()
			require.Eventually(t, func() bool {
				for name, version := range want {
					if observed.of(name).version != version {
						return false
					}
				}
				return true
			}, waitTimeout, 50*time.Millisecond, "final states not all seen: want %v, last seen %v", want, observed.last)
			deletions := 0
			for _, version := range want {
				if version == deleted {
					deletions++
				}
			}
			assert.Equal(t, len(s.names)/3+len(victims), deletions, "the stream deletes every third object, and each swap one more")

			// The swaps settled: a fresh update of each survivor reaches the
			// last controller.
			fresh := &stream{cluster: k8s, final: map[string]string{}}
			for name, version := range want {
				if version == deleted {
					continue
				}
				require.NoError(t, fresh.touch(t.Context(), name, 1000))
			}
			require.Eventually(t, func() bool {
				for name, version := range fresh.expected() {
					if got := observed.of(name); got.tag != "new2" || got.version != version {
						return false
					}
				}
				return true
			}, waitTimeout, 50*time.Millisecond, "a survivor's fresh update never reached the last controller: want %v", fresh.expected())
		})
	}
}
