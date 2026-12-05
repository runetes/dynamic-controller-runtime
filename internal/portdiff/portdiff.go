// Package portdiff compares a ported Go file with its upstream original and
// with the changes a migration guide lists, so that the guide cannot drift
// from the port.
//
// The file header (the comments before the package clause, where a port
// names its upstream file and adds its copyright line), import declarations,
// blank lines and indentation are not changes: migrating is expected to
// change import paths, and gofmt owns the layout. Every other
// line the port removes or adds must appear in a fenced block of the guide
// whose info string is "diff <file name>", as "-<line>" or "+<line>".
package portdiff

import (
	"bufio"
	"fmt"
	"slices"
	"strings"
)

// Change is one line the port removed from ('-') or added to ('+') the
// upstream file, without its indentation.
type Change struct {
	Op   byte
	Line string
}

// String returns the change as a line of a diff fence.
func (c Change) String() string { return string(c.Op) + c.Line }

// Diff returns the changes turning upstream into port, removed lines before
// added ones within each run of changes.
func Diff(upstream, port string) []Change {
	a, b := code(upstream), code(port)
	// lcs[i][j] is the length of the longest common subsequence of a[i:] and b[j:].
	lcs := make([][]int, len(a)+1)
	for i := range lcs {
		lcs[i] = make([]int, len(b)+1)
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else {
				lcs[i][j] = max(lcs[i+1][j], lcs[i][j+1])
			}
		}
	}
	var out, removed, added []Change
	flush := func() {
		out = append(append(out, removed...), added...)
		removed, added = nil, nil
	}
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case i < len(a) && j < len(b) && a[i] == b[j]:
			flush()
			i, j = i+1, j+1
		case j == len(b) || (i < len(a) && lcs[i+1][j] >= lcs[i][j+1]):
			removed = append(removed, Change{Op: '-', Line: a[i]})
			i++
		default:
			added = append(added, Change{Op: '+', Line: b[j]})
			j++
		}
	}
	flush()
	return out
}

// code returns src's lines after its header and outside import declarations,
// trimmed, without the blank ones.
func code(src string) []string {
	var lines []string
	inHeader, inHeaderBlock, inImports := true, false, false
	for _, line := range strings.Split(src, "\n") {
		line = strings.TrimSpace(line)
		if inHeader {
			inHeader, inHeaderBlock = header(line, inHeaderBlock)
			if inHeader {
				continue
			}
		}
		switch {
		case inImports:
			inImports = line != ")"
		case line == "import (":
			inImports = true
		case strings.HasPrefix(line, "import "):
		case line != "":
			lines = append(lines, line)
		}
	}
	return lines
}

// header reports whether the trimmed line belongs to the file header (blank
// lines and comments before the first other line, normally the package
// clause), and whether a block comment is still open after it.
func header(line string, inBlock bool) (inHeader, stillInBlock bool) {
	switch {
	case inBlock:
		return true, !strings.Contains(line, "*/")
	case strings.HasPrefix(line, "/*"):
		return true, !strings.Contains(line[2:], "*/")
	case line == "", strings.HasPrefix(line, "//"):
		return true, false
	}
	return false, false
}

// Listed returns, per file name, the changes listed in guide's "diff <file>"
// fences, in order. Context lines (starting with a space) are skipped.
func Listed(guide string) map[string][]Change {
	listed := map[string][]Change{}
	file := ""
	inFence := false
	scanner := bufio.NewScanner(strings.NewReader(guide))
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "```") {
			inFence = !inFence
			file = ""
			if fields := strings.Fields(strings.TrimPrefix(line, "```")); inFence && len(fields) == 2 && fields[0] == "diff" {
				file = fields[1]
			}
			continue
		}
		if file == "" || line == "" || (line[0] != '-' && line[0] != '+') {
			continue
		}
		listed[file] = append(listed[file], Change{Op: line[0], Line: strings.TrimSpace(line[1:])})
	}
	return listed
}

// Compare returns the actual changes the guide does not list, and the listed
// ones that are not actual changes (any more). A line changed twice must be
// listed twice.
func Compare(actual, listed []Change) (unlisted, stale []Change) {
	stale = slices.Clone(listed)
	for _, c := range actual {
		if i := slices.Index(stale, c); i >= 0 {
			stale = slices.Delete(stale, i, i+1)
		} else {
			unlisted = append(unlisted, c)
		}
	}
	return unlisted, stale
}

// Format returns changes as the fence the guide lists them in.
func Format(file string, changes []Change) string {
	var b strings.Builder
	fmt.Fprintf(&b, "```diff %s\n", file)
	for _, c := range changes {
		b.WriteString(c.String() + "\n")
	}
	b.WriteString("```\n")
	return b.String()
}
