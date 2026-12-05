package controller_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/runetes/dynamic-controller-runtime/pkg/controller"
	"github.com/runetes/dynamic-controller-runtime/pkg/metrics"
	"github.com/runetes/dynamic-controller-runtime/pkg/reconcile"
)

// labels is the label set of one series.
type labels map[string]string

// value reads the series name{want} from metrics.Registry: a counter or
// gauge's value, a histogram's sample count. ok is false when the registry
// has no such series.
func value(t *testing.T, name string, want labels) (v float64, ok bool) {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			if !hasLabels(m, want) {
				continue
			}
			switch {
			case m.Counter != nil:
				return m.GetCounter().GetValue(), true
			case m.Gauge != nil:
				return m.GetGauge().GetValue(), true
			case m.Histogram != nil:
				return float64(m.GetHistogram().GetSampleCount()), true
			}
		}
	}
	return 0, false
}

func hasLabels(m *dto.Metric, want labels) bool {
	got := labels{}
	for _, l := range m.GetLabel() {
		got[l.GetName()] = l.GetValue()
	}
	if len(got) != len(want) {
		return false
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}

// eventually fails t unless name{want} reaches v within waitTimeout.
func eventually(t *testing.T, name string, want labels, v float64) {
	t.Helper()
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		got, ok := value(t, name, want)
		assert.True(c, ok, "no series %s%v", name, want)
		assert.Equal(c, v, got, "%s%v", name, want)
	}, waitTimeout, 10*time.Millisecond)
}

var runs atomic.Int64

// uniqueName returns a controller name no other test run uses, so that the
// series of the process-wide registry count this run only, even under -count.
func uniqueName(t *testing.T) string {
	return fmt.Sprintf("%s-%d", t.Name(), runs.Add(1))
}

func newNamedController(t *testing.T, name string, r reconcile.Reconciler, opts controller.Options) controller.Controller {
	t.Helper()
	opts.Reconciler = r
	c, err := controller.NewUnmanaged(name, opts)
	require.NoError(t, err)
	return c
}

func TestAReconcileIsCountedInTheRegistryUnderControllerRuntimesNames(t *testing.T) {
	name := uniqueName(t)
	r := script()
	c := newNamedController(t, name, r, controller.Options{MaxConcurrentReconciles: 3})
	_, err := c.Watch(enqueue(request("once")))
	require.NoError(t, err)

	run(t, c)
	r.waitCalls(t, 1)

	ctrl := labels{"controller": name}
	eventually(t, "controller_runtime_reconcile_total", labels{"controller": name, "result": "success"}, 1)
	eventually(t, "controller_runtime_reconcile_time_seconds", ctrl, 1)
	eventually(t, "controller_runtime_active_workers", ctrl, 0)
	for _, result := range []string{"error", "requeue", "requeue_after"} {
		eventually(t, "controller_runtime_reconcile_total", labels{"controller": name, "result": result}, 0)
	}
	for _, zero := range []string{
		"controller_runtime_reconcile_errors_total",
		"controller_runtime_terminal_reconcile_errors_total",
		"controller_runtime_reconcile_panics_total",
		"controller_runtime_reconcile_timeouts_total",
	} {
		eventually(t, zero, ctrl, 0)
	}
	eventually(t, "controller_runtime_max_concurrent_reconciles", ctrl, 3)

	queue := labels{"name": name, "controller": name}
	eventually(t, "workqueue_adds_total", queue, 1)
	eventually(t, "workqueue_queue_duration_seconds", queue, 1)
	eventually(t, "workqueue_work_duration_seconds", queue, 1)
	eventually(t, "workqueue_retries_total", queue, 0)
	eventually(t, "workqueue_depth", labels{"name": name, "controller": name, "priority": ""}, 0)
}

func TestErrorsAndTerminalErrorsAreCountedAsErrors(t *testing.T) {
	name := uniqueName(t)
	r := script(fails, func() (reconcile.Result, error) {
		return reconcile.Result{}, reconcile.TerminalError(errors.New("final"))
	})
	c := newNamedController(t, name, r, controller.Options{RateLimiter: &recordingLimiter{delay: time.Millisecond}})
	_, err := c.Watch(enqueue(request("failing")))
	require.NoError(t, err)

	run(t, c)
	r.waitCalls(t, 2)

	eventually(t, "controller_runtime_reconcile_errors_total", labels{"controller": name}, 2)
	eventually(t, "controller_runtime_terminal_reconcile_errors_total", labels{"controller": name}, 1)
	eventually(t, "controller_runtime_reconcile_total", labels{"controller": name, "result": "error"}, 2)
	eventually(t, "workqueue_retries_total", labels{"name": name, "controller": name}, 1)
}

func TestARecoveredPanicIsCountedAsAPanicAndAnError(t *testing.T) {
	name := uniqueName(t)
	r := script(func() (reconcile.Result, error) { panic("boom") })
	c := newNamedController(t, name, r, controller.Options{RateLimiter: &recordingLimiter{delay: time.Millisecond}})
	_, err := c.Watch(enqueue(request("panicky")))
	require.NoError(t, err)

	run(t, c)
	r.waitCalls(t, 2)

	eventually(t, "controller_runtime_reconcile_panics_total", labels{"controller": name}, 1)
	eventually(t, "controller_runtime_reconcile_errors_total", labels{"controller": name}, 1)
}

func TestRequeuesAreCountedByResult(t *testing.T) {
	name := uniqueName(t)
	r := script(
		func() (reconcile.Result, error) { return reconcile.Result{RequeueAfter: time.Millisecond}, nil },
		func() (reconcile.Result, error) { return reconcile.Result{Requeue: true}, nil },
	)
	c := newNamedController(t, name, r, controller.Options{RateLimiter: &recordingLimiter{delay: time.Millisecond}})
	_, err := c.Watch(enqueue(request("again")))
	require.NoError(t, err)

	run(t, c)
	r.waitCalls(t, 3)

	for result, n := range map[string]float64{"requeue_after": 1, "requeue": 1, "success": 1} {
		eventually(t, "controller_runtime_reconcile_total", labels{"controller": name, "result": result}, n)
	}
}

func TestAReconcileThatHitsReconciliationTimeoutIsCounted(t *testing.T) {
	name := uniqueName(t)
	r := reconcile.Func(func(ctx context.Context, _ reconcile.Request) (reconcile.Result, error) {
		<-ctx.Done()
		return reconcile.Result{}, reconcile.TerminalError(ctx.Err())
	})
	c := newNamedController(t, name, r, controller.Options{ReconciliationTimeout: time.Millisecond})
	_, err := c.Watch(enqueue(request("slow")))
	require.NoError(t, err)

	run(t, c)

	eventually(t, "controller_runtime_reconcile_timeouts_total", labels{"controller": name}, 1)
}

// The series are registered once per process: a controller restarted, or
// created again under a name already used, neither panics on a duplicate
// registration nor resets the counts.
func TestAControllerRestartedOrRecreatedUnderTheSameNameKeepsCounting(t *testing.T) {
	name := uniqueName(t)
	r := script()
	c := newNamedController(t, name, r, controller.Options{})
	_, err := c.Watch(enqueue(request("first")))
	require.NoError(t, err)
	stop := run(t, c)
	r.waitCalls(t, 1)
	require.NoError(t, stop())

	stop = run(t, c) // the held source enqueues again
	r.waitCalls(t, 1)
	require.NoError(t, stop())

	again := newNamedController(t, name, r, controller.Options{})
	_, err = again.Watch(enqueue(request("second")))
	require.NoError(t, err)
	run(t, again)
	r.waitCalls(t, 1)

	eventually(t, "controller_runtime_reconcile_total", labels{"controller": name, "result": "success"}, 3)
	eventually(t, "workqueue_adds_total", labels{"name": name, "controller": name}, 3)
}
