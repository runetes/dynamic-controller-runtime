// Signals are sent to a child process, the test binary re-run as a helper:
// SetupSignalHandler is once per process and a second signal exits it.

//go:build unix

// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package signals_test

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/runetes/dynamic-controller-runtime/pkg/manager/signals"
)

const (
	helperEnv   = "DRT_SIGNALS_HELPER"
	waitTimeout = 30 * time.Second
)

func TestMain(m *testing.M) {
	if mode := os.Getenv(helperEnv); mode != "" {
		runHelper(mode)
		return
	}
	os.Exit(m.Run())
}

// runHelper reports on stdout, one line each: "ready" once the handler is
// set up, "cancelled" once its context ends. It then waits for the second
// signal to exit it, and exits 0 if none comes. Mode "twice" calls
// SetupSignalHandler a second time and reports the panic instead.
func runHelper(mode string) {
	ctx := signals.SetupSignalHandler()
	if mode == "twice" {
		defer func() { fmt.Println("panicked:", recover() != nil); os.Exit(0) }()
		signals.SetupSignalHandler()
		return
	}
	fmt.Println("ready")
	<-ctx.Done()
	fmt.Println("cancelled")
	time.Sleep(waitTimeout)
	os.Exit(0)
}

// helper is a running helper process.
type helper struct {
	cmd   *exec.Cmd
	lines chan string
}

func startHelper(t *testing.T, mode string) *helper {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), helperEnv+"="+mode)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	h := &helper{cmd: cmd, lines: make(chan string, 4)}
	go readLines(stdout, h.lines)
	return h
}

func readLines(r io.Reader, lines chan<- string) {
	defer close(lines)
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		lines <- strings.TrimSpace(scanner.Text())
	}
}

func (h *helper) expect(t *testing.T, line string) {
	t.Helper()
	select {
	case got := <-h.lines:
		require.Equal(t, line, got)
	case <-time.After(waitTimeout):
		require.FailNow(t, "helper did not print "+line)
	}
}

func (h *helper) signal(t *testing.T, sig os.Signal) {
	t.Helper()
	require.NoError(t, h.cmd.Process.Signal(sig))
}

// exitCode waits for the helper to exit and returns its code.
func (h *helper) exitCode(t *testing.T) int {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- h.cmd.Wait() }()
	select {
	case err := <-done:
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return exit.ExitCode()
		}
		require.NoError(t, err)
		return 0
	case <-time.After(waitTimeout):
		require.FailNow(t, "helper did not exit")
		return -1
	}
}

func TestTheFirstSignalCancelsTheContextAndTheSecondExits(t *testing.T) {
	for _, sigs := range [][2]syscall.Signal{{syscall.SIGINT, syscall.SIGTERM}, {syscall.SIGTERM, syscall.SIGINT}} {
		t.Run(fmt.Sprintf("%v then %v", sigs[0], sigs[1]), func(t *testing.T) {
			h := startHelper(t, "wait")
			h.expect(t, "ready")

			h.signal(t, sigs[0])
			h.expect(t, "cancelled")
			h.signal(t, sigs[1])

			assert.Equal(t, 1, h.exitCode(t))
		})
	}
}

func TestSetupSignalHandlerPanicsWhenCalledTwice(t *testing.T) {
	h := startHelper(t, "twice")

	h.expect(t, "panicked: true")
}
