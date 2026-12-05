package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/runetes/dynamic-controller-runtime/internal/portdiff"
)

const guidePath = "../../docs/migration.md"

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(b)
}

// The guide lists, in its "diff <file>" fences, exactly the lines the port
// changes beyond imports; a failure prints the fence the guide should hold.
func TestThePortDiffersFromUpstreamOnlyAsTheGuideSays(t *testing.T) {
	listed := portdiff.Listed(read(t, guidePath))
	for _, file := range []string{"main.go", "controller.go"} {
		t.Run(file, func(t *testing.T) {
			actual := portdiff.Diff(read(t, filepath.Join("testdata", "upstream", file)), read(t, file))

			unlisted, stale := portdiff.Compare(actual, listed[file])

			require.Empty(t, unlisted, "changes missing from %s; the port's changes are:\n%s", guidePath, portdiff.Format(file, actual))
			require.Empty(t, stale, "%s lists changes the port does not make; the port's changes are:\n%s", guidePath, portdiff.Format(file, actual))
		})
	}
}
