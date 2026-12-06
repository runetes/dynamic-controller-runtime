package manager

import "testing"

// OnReplacePrepared calls f each time ReplaceController has prepared the
// replacement and not yet stopped the old controller, until t ends.
func OnReplacePrepared(t testing.TB, f func(name string)) {
	testHookReplacePrepared = f
	t.Cleanup(func() { testHookReplacePrepared = nil })
}

// OnStopControllerWaits calls f each time StopController or RemoveController
// has chosen the run it waits for, until t ends. Set it before the manager
// starts.
func OnStopControllerWaits(t testing.TB, f func(name string)) {
	testHookStopControllerWaits = f
	t.Cleanup(func() { testHookStopControllerWaits = nil })
}
