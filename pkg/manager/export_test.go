package manager

import "testing"

// OnStopControllerWaits calls f each time StopController or RemoveController
// has chosen the run it waits for, until t ends. Set it before the manager
// starts.
func OnStopControllerWaits(t testing.TB, f func(name string)) {
	testHookStopControllerWaits = f
	t.Cleanup(func() { testHookStopControllerWaits = nil })
}
