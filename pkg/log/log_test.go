// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package log

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
)

// lines records what a funcr logger writes, one string per call.
type lines struct {
	mu  sync.Mutex
	all []string
}

func (l *lines) logger() logr.Logger {
	return funcr.New(func(prefix, args string) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.all = append(l.all, strings.TrimSpace(prefix+" "+args))
	}, funcr.Options{})
}

func (l *lines) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.all...)
}

func TestALoggerDerivedBeforeFulfillDropsItsLinesThenWritesWithItsNamesAndValues(t *testing.T) {
	root := newDelegatingLogSink(NullLogSink{})
	derived := logr.New(root).WithName("a").WithValues("k", "v").WithName("b")
	derived.Info("dropped")

	out := &lines{}
	root.Fulfill(out.logger().GetSink())
	derived.Info("kept", "x", 1)

	assert.Equal(t, []string{`a/b "level"=0 "msg"="kept" "k"="v" "x"=1`}, out.get())
}

func TestALoggerDerivedAfterFulfillWritesToTheSink(t *testing.T) {
	root := newDelegatingLogSink(NullLogSink{})
	out := &lines{}
	root.Fulfill(out.logger().GetSink())

	logr.New(root).WithName("late").Error(nil, "failed")

	assert.Equal(t, []string{`late "msg"="failed" "error"=null`}, out.get())
}

func TestOnlyTheFirstFulfillTakesEffect(t *testing.T) {
	root := newDelegatingLogSink(NullLogSink{})
	first, second := &lines{}, &lines{}
	root.Fulfill(first.logger().GetSink())
	root.Fulfill(second.logger().GetSink())

	logr.New(root).Info("hello")

	assert.Len(t, first.get(), 1)
	assert.Empty(t, second.get())
}

func TestFromContextReturnsTheLoggerIntoContextStoredWithTheGivenValues(t *testing.T) {
	out := &lines{}
	ctx := IntoContext(context.Background(), out.logger().WithName("ctx"))

	FromContext(ctx, "request", "a").Info("reconciling")

	assert.Equal(t, []string{`ctx "level"=0 "msg"="reconciling" "request"="a"`}, out.get())
}

var (
	setLoggerOnce sync.Once
	// SetLogger is process-wide and takes effect once; the sink installed by
	// the first run of a test still records under -count=N.
	processLines = &lines{}
)

// setProcessLogger calls SetLogger once per process and returns the lines
// recorded from now on.
func setProcessLogger() func() []string {
	setLoggerOnce.Do(func() { SetLogger(processLines.logger()) })
	before := len(processLines.get())
	return func() []string { return processLines.get()[before:] }
}

func TestSetLoggerFulfillsLog(t *testing.T) {
	recorded := setProcessLogger()

	Log.WithName("entrypoint").Info("starting")

	assert.Equal(t, []string{`entrypoint "level"=0 "msg"="starting"`}, recorded())
	assert.True(t, logFullfilled.Load())
}

func TestFromContextFallsBackToLog(t *testing.T) {
	recorded := setProcessLogger()

	FromContext(context.Background(), "k", "v").Info("no logger in context")

	assert.Equal(t, []string{`"level"=0 "msg"="no logger in context" "k"="v"`}, recorded())
}
