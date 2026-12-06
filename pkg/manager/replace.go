/*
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

package manager

import (
	"context"
	"errors"
	"fmt"
)

var (
	// errNoController is wrapped by the errors of a call that needs a
	// controller of a name that is not (or no longer) registered.
	errNoController = errors.New("no controller named")
	// errNameTaken is wrapped by Add's error for a name that is registered.
	errNameTaken = errors.New("already exists")
)

// replacement validates what ReplaceController and AddOrReplace take.
func replacement(name string, r Runnable, opts []ReplaceOption) (ReplaceOptions, Successor, error) {
	o := ReplaceOptions{ReconcileAll: true}
	for _, opt := range opts {
		opt(&o)
	}
	next, ok := r.(NamedRunnable)
	if !ok {
		return o, nil, errors.New("the replacement must be a non-nil NamedRunnable")
	}
	if next.Name() != name {
		return o, nil, fmt.Errorf("the replacement is named %q, not %q", next.Name(), name)
	}
	successor, isSuccessor := r.(Successor)
	if !o.ReconcileAll && !isSuccessor {
		return o, nil, fmt.Errorf("cannot skip the objects the old controller received: %T is not a manager.Successor", r)
	}
	return o, successor, nil
}

// AddOrReplace implements Manager. A call racing with others on one name
// retries: a name that was free and is taken by the time Add looks, or taken
// and removed by the time the replace looks, is the other side's progress, so
// the loop ends once this call's turn comes, and the call never fails on it.
func (cm *controllerManager) AddOrReplace(r Runnable, opts ...ReplaceOption) error {
	named, ok := r.(NamedRunnable)
	if !ok {
		return errors.New("AddOrReplace needs a non-nil NamedRunnable")
	}
	name := named.Name()
	if name == "" {
		return errors.New("AddOrReplace needs a runnable with a name")
	}
	if _, _, err := replacement(name, r, opts); err != nil {
		return err
	}
	for {
		cm.mu.Lock()
		_, exists := cm.named[name]
		cm.mu.Unlock()
		var err error
		if exists {
			err = cm.ReplaceController(name, r, opts...)
			if errors.Is(err, errNoController) {
				continue // removed since: this call adds it
			}
			return err
		}
		if err = cm.Add(r); errors.Is(err, errNameTaken) {
			continue // added since: this call replaces it
		}
		return err
	}
}

// ReplaceController implements Manager.
//
// The steps, in order: prepare the replacement while the old controller runs
// (its sources acquire informer handlers next to the old ones), stop the old
// controller and wait for its Start, then start the replacement. A
// StopController or RemoveController that races with it wins: the replacement
// is then installed stopped, or discarded with an error.
func (cm *controllerManager) ReplaceController(name string, r Runnable, opts ...ReplaceOption) error {
	o, successor, err := replacement(name, r, opts)
	if err != nil {
		return err
	}
	isSuccessor := successor != nil

	cm.mu.Lock()
	e, ok := cm.named[name]
	cm.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w %q in this manager", errNoController, name)
	}
	select {
	case e.swap <- struct{}{}:
		defer func() { <-e.swap }()
	case <-cm.stopped:
		return errors.New("manager is stopping, cannot replace a controller")
	}

	prepared, prev, ctx, err := cm.beginReplace(e, name, isSuccessor)
	if err != nil {
		return err
	}
	if prepared {
		if err := successor.Prepare(ctx, prev, o); err != nil {
			cm.endReplace(e)
			return fmt.Errorf("prepare the replacement of controller %s: %w", name, err)
		}
	}
	// abort undoes the preparation when the swap does not happen.
	abort := func() error {
		if !prepared {
			return nil
		}
		return successor.Abort()
	}

	if testHookReplacePrepared != nil {
		testHookReplacePrepared(name)
	}
	old, byShutdown, err := cm.stopForReplace(e, name)
	if err != nil {
		return errors.Join(err, abort())
	}
	var stopErr error
	if old != nil {
		stopErr = old.wait(name)
		if byShutdown {
			stopErr = nil
		}
	}

	cm.mu.Lock()
	e.swapping = false
	if cm.stopping || cm.named[name] != e {
		cm.mu.Unlock()
		return errors.Join(fmt.Errorf("controller %q was removed or the manager stopped while it was replaced", name), stopErr, abort())
	}
	e.r = r
	e.needLeaderElection = true
	if le, ok := r.(LeaderElectionRunnable); ok {
		e.needLeaderElection = le.NeedLeaderElection()
	}
	startable := cm.startableLocked(e)
	if startable {
		cm.startLocked(e)
	}
	cm.mu.Unlock()
	if !startable {
		// Stopped meanwhile, or waiting for the election: r starts later from
		// its full initial list.
		return errors.Join(stopErr, abort())
	}
	return stopErr
}

// beginReplace checks that e can be replaced by r, marks it as swapping so that
// nothing else starts it, and says whether the replacement must be prepared:
// only when the old runnable runs.
func (cm *controllerManager) beginReplace(e *runnable, name string, isSuccessor bool) (prepare bool, prev Runnable, ctx context.Context, err error) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.stopping {
		return false, nil, nil, errors.New("manager is stopping, cannot replace a controller")
	}
	if cm.named[name] != e {
		return false, nil, nil, fmt.Errorf("%w %q in this manager", errNoController, name)
	}
	e.swapping = true
	if !isSuccessor || !e.running() {
		return false, nil, nil, nil
	}
	return true, e.r, cm.internalCtx, nil
}

// endReplace lets e start again after a replace that changed nothing.
func (cm *controllerManager) endReplace(e *runnable) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	e.swapping = false
}

// stopForReplace ends e's running Start, if any, and returns it to wait for.
// The runnable is not paused: its replacement starts in its place.
func (cm *controllerManager) stopForReplace(e *runnable, name string) (old *run, byShutdown bool, err error) {
	cm.mu.Lock()
	if cm.stopping || cm.named[name] != e {
		e.swapping = false
		cm.mu.Unlock()
		return nil, false, fmt.Errorf("controller %q was removed or the manager stopped while it was replaced", name)
	}
	old = e.requestStopLocked()
	if old == nil && e.running() {
		old = e.current // a StopController is already stopping it
	}
	byShutdown = old != nil && old.byShutdown
	cm.mu.Unlock()
	if old != nil && testHookStopControllerWaits != nil {
		testHookStopControllerWaits(name)
	}
	return old, byShutdown, nil
}
