// Package concurrencytest holds what the concurrency tests share
// (docs/testing.md, "Concurrency"): a bounded wait that dumps every goroutine
// instead of hanging until go test's -timeout, and a goroutine leak check.
package concurrencytest

import (
	"bytes"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// leakWait bounds how long goroutines that are already ending (an informer's
// listeners, a shut-down queue's loops) may take to return.
const leakWait = 10 * time.Second

// Join waits for wg and fails t, with the stack of every goroutine, when that
// takes longer than d: a deadlocked test then reports where it is stuck well
// before go test's -timeout kills the binary, so t.Cleanup still stops the
// test's API server.
func Join(t testing.TB, wg *sync.WaitGroup, d time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
		var stacks bytes.Buffer
		_ = pprof.Lookup("goroutine").WriteTo(&stacks, 2)
		t.Fatalf("goroutines did not finish within %s; every goroutine:\n%s", d, stacks.String())
	}
}

// Baseline records the goroutines running now; NoLeak ignores them.
func Baseline() goleak.Option { return goleak.IgnoreCurrent() }

// NoLeak fails t unless every goroutine started since baseline has returned
// within leakWait.
func NoLeak(t testing.TB, baseline goleak.Option) {
	t.Helper()
	deadline := time.Now().Add(leakWait)
	for {
		err := goleak.Find(baseline)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("goroutines leaked: %v", err)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}
