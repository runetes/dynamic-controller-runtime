// Package portdiff compares a ported Go file with its upstream original and
// with the changes a migration guide lists, so that the guide cannot drift
// from the port.
//
// The file header (the leading copyright comments and the comment where a
// port names its upstream file, "Ported from ..." or "Adapted from ..."; a
// package doc comment or a //go:build line is code), import declarations,
// blank lines and indentation are not changes: migrating is expected to
// change import paths, and gofmt owns the layout. Every other
// line the port removes or adds must appear in a fenced block of the guide
// whose info string is "diff <file name>", as "-<line>" or "+<line>".
package portdiff

import (
	"bufio"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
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
	all := strings.Split(src, "\n")
	for i := range all {
		all[i] = strings.TrimSpace(all[i])
	}
	var lines []string
	inImports := false
	for _, line := range all[headerEnd(all):] {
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

// headerEnd returns the index of the first trimmed line after the file
// header, decided line by line: blank lines; a block comment whose text is a
// copyright notice (a license block, skipped whole); a // copyright notice
// line; and an attribution, a // sentence starting "Ported from" or "Adapted
// from" (see sentenceEnd). The first other line, such as a package doc
// comment or a //go:build line, ends the header and is code.
func headerEnd(lines []string) int {
	i := 0
	for i < len(lines) {
		line := lines[i]
		switch {
		case line == "":
			i++
		case strings.HasPrefix(line, "/*") && isCopyrightNotice(blockText(lines, i)):
			i = blockEnd(lines, i)
		case strings.HasPrefix(line, "//") && isCopyrightNotice(lineText(line)):
			i++
		case strings.HasPrefix(line, "//") && isAttribution(lineText(line)):
			i = sentenceEnd(lines, i)
		default:
			return i
		}
	}
	return i
}

// lineText returns the text of a // comment line.
func lineText(line string) string { return strings.TrimSpace(strings.TrimPrefix(line, "//")) }

func isAttribution(text string) bool {
	return strings.HasPrefix(text, "Ported from") || strings.HasPrefix(text, "Adapted from")
}

// copyrightNotice matches "Copyright 2018 ...", "Copyright (c) 2018 ..." and
// "Copyright © 2018 ...", so that a comment merely starting with the word,
// such as a package doc, is code.
var copyrightNotice = regexp.MustCompile(`^Copyright\s+(\([cC]\)\s*|©\s*)?\d{4}`)

func isCopyrightNotice(text string) bool { return copyrightNotice.MatchString(text) }

// blockText returns the first text of the block comment opening at lines[i]:
// after "/*" on that line, or else on the next line.
func blockText(lines []string, i int) string {
	if text := strings.TrimSpace(lines[i][2:]); text != "" || i+1 == len(lines) {
		return text
	}
	return lines[i+1]
}

// blockEnd returns the index after the line closing the block comment that
// opens at lines[i].
func blockEnd(lines []string, i int) int {
	if strings.Contains(lines[i][2:], "*/") {
		return i + 1
	}
	for j := i + 1; j < len(lines); j++ {
		if strings.Contains(lines[j], "*/") {
			return j + 1
		}
	}
	return len(lines)
}

// sentenceEnd returns the index after the attribution starting at lines[i]:
// after its first line ending in a period, where every line after the first
// continues the sentence (a // comment whose text does not start with an
// upper-case letter, nor a //go: style directive). An attribution with no
// such period is its first line alone, so that the lines after it are code
// rather than silently skipped.
func sentenceEnd(lines []string, i int) int {
	for j := i; j < len(lines) && (j == i || continuesSentence(lines[j])); j++ {
		if strings.HasSuffix(lines[j], ".") {
			return j + 1
		}
	}
	return i + 1
}

// continuesSentence reports whether line is a // comment that can continue
// the sentence of the line before it.
func continuesSentence(line string) bool {
	if !strings.HasPrefix(line, "// ") {
		return false
	}
	first, _ := utf8.DecodeRuneInString(lineText(line))
	return !unicode.IsUpper(first)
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
