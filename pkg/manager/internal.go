/*
Copyright 2018 The Kubernetes Authors.
Copyright 2026 The runetes authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Adapted from controller-runtime v0.25.3 pkg/manager/internal.go and
// pkg/manager/runnable_group.go; starting and stopping a controller by name
// is an addition.

package manager

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"

	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
)

// testHookStopControllerWaits, when set by a test, is called once
// StopController or RemoveController has chosen the run to wait for, before
// waiting.
var testHookStopControllerWaits func(name string)

// testHookReplacePrepared, when set by a test, is called once ReplaceController
// prepared the replacement, before it stops the old controller.
var testHookReplacePrepared func(name string)

type controllerManager struct {
	config     *rest.Config
	httpClient *http.Client
	scheme     *runtime.Scheme
	cache      cache.Cache
	logger     klog.Logger

	// resourceLock is nil without leader election.
	resourceLock                  resourcelock.Interface
	leaderElectionID              string
	leaderElectionReleaseOnCancel bool
	leaseDuration                 time.Duration
	renewDeadline                 time.Duration
	retryPeriod                   time.Duration

	// errChan receives the first error of a runnable or of leader election.
	errChan chan error

	mu sync.Mutex
	// gracefulShutdownTimeout is zeroed when the leader lock is lost.
	gracefulShutdownTimeout time.Duration
	started                 bool
	stopping                bool
	// stopped is closed when the manager begins stopping.
	stopped chan struct{}
	// internalCtx is the parent of every runnable's context, set by Start. It
	// does not end with Start's context, so that shutdown stops the runnables
	// group by group.
	internalCtx    context.Context
	internalCancel context.CancelFunc
	isElected      bool
	elected        chan struct{}
	runnables      []*runnable
	named          map[string]*runnable
	// removing holds, per name, the run a RemoveController still waits for,
	// so that Add does not start a runnable of that name before it returned.
	removing map[string]*run
}

// runnable is one Runnable of the manager.
type runnable struct {
	// r is replaced by ReplaceController; guarded by cm.mu.
	r                  Runnable
	name               string // empty for a runnable that is not a NamedRunnable
	needLeaderElection bool
	// paused is set by StopController and cleared by StartController.
	paused bool
	// current is the latest Start, nil before the first.
	current *run
	// swap holds one token while a ReplaceController of this name runs, so that
	// two replaces serialise.
	swap chan struct{}
	// swapping is true while a ReplaceController stops r: nothing else starts
	// the runnable, the replace does.
	swapping bool
}

// run is one Start of a runnable.
type run struct {
	cancel context.CancelFunc
	// done is closed when Start returned.
	done chan struct{}
	// stopRequested is set, under the manager's mu, when StopController,
	// RemoveController or the manager's shutdown ends the run: its error then
	// goes to whoever stopped it instead of ending the manager.
	stopRequested bool
	// byShutdown is set when the manager's shutdown requested the stop first:
	// the run's error then goes to Start, not to a later StopController.
	byShutdown bool
	// err is Start's error on a requested stop, written before done closes.
	err error
}

// running reports whether e has a Start that has not returned. cm.mu must be
// held.
func (e *runnable) running() bool {
	return e.current != nil && !isClosed(e.current.done)
}

// requestStopLocked ends e's running Start, if any, and returns it. cm.mu must
// be held.
func (e *runnable) requestStopLocked() *run {
	if !e.running() {
		return nil
	}
	e.current.stopRequested = true
	e.current.cancel()
	return e.current
}

// wait waits for r to return and gives its error, named after the runnable.
func (r *run) wait(name string) error {
	<-r.done
	if r.err != nil && name != "" {
		return fmt.Errorf("controller %s: %w", name, r.err)
	}
	return r.err
}

// Add implements Manager.
func (cm *controllerManager) Add(r Runnable) error {
	if r == nil {
		return errors.New("must specify a non-nil Runnable")
	}
	e := &runnable{r: r, needLeaderElection: true, swap: make(chan struct{}, 1)}
	if le, ok := r.(LeaderElectionRunnable); ok {
		e.needLeaderElection = le.NeedLeaderElection()
	}
	if n, ok := r.(NamedRunnable); ok {
		e.name = n.Name()
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.stopping {
		return errors.New("manager is stopping, cannot add a runnable")
	}
	if e.name != "" {
		// A RemoveController frees the name at once but its run may still be
		// stopping: the runnable of the same name starts once it has.
		for removing := cm.removing[e.name]; removing != nil && !isClosed(removing.done); removing = cm.removing[e.name] {
			cm.mu.Unlock()
			select {
			case <-removing.done:
			case <-cm.stopped:
			}
			cm.mu.Lock()
			if cm.stopping {
				return errors.New("manager is stopping, cannot add a runnable")
			}
		}
		if _, ok := cm.named[e.name]; ok {
			return fmt.Errorf("controller with name %q %w in this manager; controller names must be unique per manager", e.name, errNameTaken)
		}
		cm.named[e.name] = e
	}
	cm.runnables = append(cm.runnables, e)
	cm.startLocked(e)
	return nil
}

// startableLocked reports whether e may run now: the manager runs and is not
// stopping, e is not paused, and the manager is elected when e needs it.
// cm.mu must be held.
func (cm *controllerManager) startableLocked(e *runnable) bool {
	if !cm.started || cm.stopping || e.paused {
		return false
	}
	return !e.needLeaderElection || cm.isElected
}

// startLocked starts e if the manager runs, e is not paused or running, and
// the manager is elected when e needs it. cm.mu must be held. A runnable
// whose previous Start has not returned is not started.
func (cm *controllerManager) startLocked(e *runnable) {
	if e.swapping || !cm.startableLocked(e) || e.running() {
		return
	}
	ctx, cancel := context.WithCancel(cm.internalCtx)
	r := &run{cancel: cancel, done: make(chan struct{})}
	e.current = r
	runner := e.r
	go func() {
		defer close(r.done)
		err := runner.Start(ctx)
		cm.mu.Lock()
		requested := r.stopRequested
		if requested {
			r.err = err
		}
		cm.mu.Unlock()
		if err != nil && !requested {
			if e.name != "" {
				err = fmt.Errorf("controller %s: %w", e.name, err)
			}
			cm.reportError(err)
		}
	}()
}

// reportError hands the first error to Start; later ones are logged.
func (cm *controllerManager) reportError(err error) {
	select {
	case cm.errChan <- err:
	default:
		cm.logger.Error(err, "error received after the first one")
	}
}

// StartController implements Manager.
func (cm *controllerManager) StartController(name string) error {
	for {
		cm.mu.Lock()
		e, ok := cm.named[name]
		if !ok {
			cm.mu.Unlock()
			return fmt.Errorf("no controller named %q in this manager", name)
		}
		if cm.stopping {
			cm.mu.Unlock()
			return errors.New("manager is stopping, cannot start a controller")
		}
		e.paused = false
		if e.running() && e.current.stopRequested {
			// A StopController is still waiting for the previous run.
			done := e.current.done
			cm.mu.Unlock()
			select {
			case <-done:
			case <-cm.stopped:
			}
			continue
		}
		cm.startLocked(e)
		cm.mu.Unlock()
		return nil
	}
}

// StopController implements Manager.
func (cm *controllerManager) StopController(name string) error {
	return cm.stopController(name, false)
}

// RemoveController implements Manager.
func (cm *controllerManager) RemoveController(name string) error {
	return cm.stopController(name, true)
}

func (cm *controllerManager) stopController(name string, remove bool) error {
	cm.mu.Lock()
	e, ok := cm.named[name]
	if !ok {
		cm.mu.Unlock()
		return fmt.Errorf("no controller named %q in this manager", name)
	}
	e.paused = true
	r := e.requestStopLocked()
	if r == nil && e.running() {
		r = e.current // another StopController is already stopping it
	}
	if remove {
		delete(cm.named, name)
		if r != nil {
			cm.removing[name] = r
		}
		cm.runnables = slices.DeleteFunc(cm.runnables, func(o *runnable) bool { return o == e })
	}
	byShutdown := r != nil && r.byShutdown
	cm.mu.Unlock()

	if r == nil {
		return nil
	}
	if testHookStopControllerWaits != nil {
		testHookStopControllerWaits(name)
	}
	err := r.wait(name)
	if remove {
		cm.mu.Lock()
		if cm.removing[name] == r {
			delete(cm.removing, name)
		}
		cm.mu.Unlock()
	}
	if byShutdown {
		return nil
	}
	return err
}

// Start implements Manager.
func (cm *controllerManager) Start(ctx context.Context) (err error) {
	cm.mu.Lock()
	if cm.started {
		cm.mu.Unlock()
		return errors.New("manager already started")
	}
	var elector *leaderelection.LeaderElector
	if cm.resourceLock != nil {
		if elector, err = cm.newLeaderElector(); err != nil {
			cm.mu.Unlock()
			return fmt.Errorf("failed during initialization leader election process: %w", err)
		}
	}
	cm.started = true
	cm.internalCtx, cm.internalCancel = context.WithCancel(context.WithoutCancel(ctx))
	defer cm.internalCancel()
	for _, e := range cm.runnables {
		cm.startLocked(e)
	}
	cm.mu.Unlock()

	// Leader election outlives ctx until the runnables stopped, so that the
	// lease is released only once nothing reconciles any more.
	leaderCtx, leaderCancel := context.WithCancel(klog.NewContext(context.WithoutCancel(ctx), cm.logger.WithName("leaderelection")))
	defer leaderCancel()
	leaderStopped := make(chan struct{})
	if elector != nil {
		go func() {
			defer close(leaderStopped)
			elector.Run(leaderCtx)
		}()
	} else {
		cm.becomeLeader()
		close(leaderStopped)
	}

	select {
	case <-ctx.Done():
	case err = <-cm.errChan:
	}
	stopErr := cm.stop()
	leaderCancel()
	<-leaderStopped
	return errors.Join(err, stopErr)
}

func (cm *controllerManager) newLeaderElector() (*leaderelection.LeaderElector, error) {
	return leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:          cm.resourceLock,
		LeaseDuration: cm.leaseDuration,
		RenewDeadline: cm.renewDeadline,
		RetryPeriod:   cm.retryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) { cm.becomeLeader() },
			OnStoppedLeading: func() {
				cm.mu.Lock()
				defer cm.mu.Unlock()
				if cm.stopping {
					return
				}
				// Skip the graceful shutdown when the lock was lost without
				// intending to: another manager may already reconcile.
				cm.gracefulShutdownTimeout = 0
				cm.reportError(errors.New("leader election lost"))
			},
		},
		ReleaseOnCancel: cm.leaderElectionReleaseOnCancel,
		Name:            cm.leaderElectionID,
	})
}

// becomeLeader closes Elected and starts the runnables that need leader
// election.
func (cm *controllerManager) becomeLeader() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.stopping || cm.isElected {
		return
	}
	cm.isElected = true
	close(cm.elected)
	for _, e := range cm.runnables {
		cm.startLocked(e)
	}
}

// stop stops the runnables that do not need leader election, then those that
// do, as controller-runtime does, within the graceful shutdown timeout.
func (cm *controllerManager) stop() error {
	cm.mu.Lock()
	cm.stopping = true
	close(cm.stopped)
	timeout := cm.gracefulShutdownTimeout
	var others, leaders []stopping
	for _, e := range cm.runnables {
		if !e.running() {
			continue
		}
		// A run StopController already ends reports to that caller.
		s := stopping{name: e.name, run: e.current, reports: !e.current.stopRequested}
		e.current.byShutdown = s.reports
		e.current.stopRequested = true
		if e.needLeaderElection {
			leaders = append(leaders, s)
		} else {
			others = append(others, s)
		}
	}
	cm.mu.Unlock()

	finished := make(chan error, 1)
	go func() {
		cm.logger.Info("Stopping and waiting for non leader election runnables")
		err := stopAll(others)
		cm.logger.Info("Stopping and waiting for leader election runnables")
		finished <- errors.Join(err, stopAll(leaders))
	}()
	defer cm.internalCancel()

	if timeout < 0 {
		return <-finished
	}
	select {
	case err := <-finished:
		cm.logger.Info("Wait completed, proceeding to shutdown the manager")
		return err
	case <-time.After(timeout):
		if timeout > 0 {
			return fmt.Errorf("failed waiting for all runnables to end within grace period of %s: %w", timeout, context.DeadlineExceeded)
		}
		return nil
	}
}

// stopping is a running runnable the shutdown stops.
type stopping struct {
	name string
	run  *run
	// reports is false when StopController already returns the run's error.
	reports bool
}

// stopAll ends every run of group, then waits for them, and returns the
// errors of those it reports.
func stopAll(group []stopping) error {
	for _, s := range group {
		s.run.cancel()
	}
	var errs []error
	for _, s := range group {
		if err := s.run.wait(s.name); err != nil && s.reports {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Elected implements Manager.
func (cm *controllerManager) Elected() <-chan struct{} { return cm.elected }

// NeedLeaderElection implements Manager.
func (cm *controllerManager) NeedLeaderElection() bool { return cm.resourceLock == nil }

// GetConfig implements Manager.
func (cm *controllerManager) GetConfig() *rest.Config { return cm.config }

// GetHTTPClient implements Manager.
func (cm *controllerManager) GetHTTPClient() *http.Client { return cm.httpClient }

// GetScheme implements Manager.
func (cm *controllerManager) GetScheme() *runtime.Scheme { return cm.scheme }

// GetCache implements Manager.
func (cm *controllerManager) GetCache() cache.Cache { return cm.cache }

// GetRESTMapper implements Manager.
func (cm *controllerManager) GetRESTMapper() meta.RESTMapper { return cm.cache.RESTMapper() }

// GetLogger implements Manager.
func (cm *controllerManager) GetLogger() klog.Logger { return cm.logger }

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
