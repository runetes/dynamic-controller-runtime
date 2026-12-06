package portdiff_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/runetes/dynamic-controller-runtime/internal/portdiff"
)

func changes(lines ...string) []portdiff.Change {
	out := make([]portdiff.Change, 0, len(lines))
	for _, l := range lines {
		out = append(out, portdiff.Change{Op: l[0], Line: l[1:]})
	}
	return out
}

func TestDiffIgnoresImportDeclarations(t *testing.T) {
	upstream := "package main\n\nimport (\n\t\"sigs.k8s.io/controller-runtime/pkg/log\"\n)\n\nimport \"os\"\n\nfunc main() { log.Info() }\n"
	port := "package main\n\nimport (\n\tlog \"k8s.io/klog/v2\"\n\t\"fmt\"\n)\n\nfunc main() { log.Info() }\n"

	assert.Empty(t, portdiff.Diff(upstream, port))
}

func TestDiffIgnoresTheCopyrightAndAttributionHeader(t *testing.T) {
	upstream := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\npackage main\n\n// kept\nfunc main() {}\n"
	port := "/*\nCopyright 2018 The Kubernetes Authors.\nCopyright 2026 The runetes authors.\n*/\n\n// Ported from upstream.\n\npackage main\n\n// changed\nfunc main() {}\n"

	assert.Equal(t, changes("-// kept", "+// changed"), portdiff.Diff(upstream, port))
}

func TestDiffIgnoresALineCommentCopyrightAndAnAdaptedFromAttribution(t *testing.T) {
	upstream := "// Copyright 2018 The Kubernetes Authors.\n\npackage main\n"
	port := "// Copyright 2018 The Kubernetes Authors.\n// Copyright 2026 The runetes authors.\n\n// Adapted from upstream main.go\n// and controller.go.\n\npackage main\n"

	assert.Empty(t, portdiff.Diff(upstream, port))
}

func TestDiffReportsAChangedPackageDocComment(t *testing.T) {
	upstream := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n// Package main runs\n// the example.\npackage main\n"
	port := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n// Ported from upstream.\n\n// Package main runs\n// the port.\npackage main\n"

	assert.Equal(t, changes("-// the example.", "+// the port."), portdiff.Diff(upstream, port))
}

func TestDiffReportsAPackageDocDirectlyAfterACopyrightLine(t *testing.T) {
	upstream := "// Copyright 2018 The Kubernetes Authors.\n// Package main runs\n// the example.\npackage main\n"
	port := "// Copyright 2018 The Kubernetes Authors.\n// Package main runs\n// the port.\npackage main\n"

	assert.Equal(t, changes("-// the example.", "+// the port."), portdiff.Diff(upstream, port))
}

func TestDiffReportsAPackageDocDirectlyAfterTheAttribution(t *testing.T) {
	upstream := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n// Package main runs the example.\npackage main\n"
	port := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n// Ported from upstream\n// main.go.\n// Package main runs the port.\npackage main\n"

	assert.Equal(t, changes("-// Package main runs the example.", "+// Package main runs the port."), portdiff.Diff(upstream, port))
}

func TestDiffReportsAPackageDocAfterAnAttributionWithNoFinalPeriod(t *testing.T) {
	upstream := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n// Package main runs the example.\npackage main\n"
	port := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n// Ported from upstream main.go\n// Package main runs the port.\npackage main\n"

	assert.Equal(t, changes("-// Package main runs the example.", "+// Package main runs the port."), portdiff.Diff(upstream, port))
}

func TestDiffReportsTheLinesAfterTheFirstOfAnAttributionWithNoPeriod(t *testing.T) {
	upstream := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\npackage main\n"
	port := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n// Ported from upstream main.go\n// with every line changed\n\npackage main\n"

	assert.Equal(t, changes("+// with every line changed"), portdiff.Diff(upstream, port))
}

func TestDiffReportsAChangedPackageDocWhoseFirstLineStartsWithCopyright(t *testing.T) {
	upstream := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n// Copyright notices are printed by\n// this command.\npackage main\n"
	port := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n// Copyright notices are written by\n// this command.\npackage main\n"

	assert.Equal(t, changes("-// Copyright notices are printed by", "+// Copyright notices are written by"), portdiff.Diff(upstream, port))
}

func TestDiffIgnoresCopyrightLinesWithASymbol(t *testing.T) {
	upstream := "// Copyright (c) 2018 The Kubernetes Authors.\n\npackage main\n"
	port := "// Copyright © 2018 The Kubernetes Authors.\n// Copyright 2026 The runetes authors.\n\npackage main\n"

	assert.Empty(t, portdiff.Diff(upstream, port))
}

func TestDiffReportsAPackageDocThatMentionsCopyright(t *testing.T) {
	upstream := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\npackage main\n"
	port := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n// Package main prints a\n// Copyright notice.\npackage main\n"

	assert.Equal(t, changes("+// Package main prints a", "+// Copyright notice."), portdiff.Diff(upstream, port))
}

func TestDiffReportsABlockPackageDocThatMentionsCopyright(t *testing.T) {
	upstream := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\npackage main\n"
	port := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n/*\nPackage main prints the\nCopyright notice.\n*/\npackage main\n"

	assert.Equal(t, changes("+/*", "+Package main prints the", "+Copyright notice.", "+*/"), portdiff.Diff(upstream, port))
}

func TestDiffReportsAnAddedBuildConstraint(t *testing.T) {
	upstream := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\npackage main\n"
	port := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n//go:build unix\n\npackage main\n"

	assert.Equal(t, changes("+//go:build unix"), portdiff.Diff(upstream, port))
}

func TestDiffReportsABlockCommentThatIsNoCopyright(t *testing.T) {
	upstream := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\npackage main\n"
	port := "/*\nCopyright 2018 The Kubernetes Authors.\n*/\n\n/*\nPackage main runs the port.\n*/\npackage main\n"

	assert.Equal(t, changes("+/*", "+Package main runs the port.", "+*/"), portdiff.Diff(upstream, port))
}

func TestDiffIgnoresBlankLinesAndIndentation(t *testing.T) {
	assert.Empty(t, portdiff.Diff("a\n\n\tb\n", "a\n    b\n\n\n"))
}

func TestDiffListsRemovedThenAddedLinesTrimmed(t *testing.T) {
	upstream := "keep\n\told one\nkeep too\ngone\n"
	port := "keep\n\tnew one\nkeep too\nadded\n"

	assert.Equal(t, changes("-old one", "+new one", "-gone", "+added"), portdiff.Diff(upstream, port))
}

func TestListedReadsTheDiffFencesOfEachFile(t *testing.T) {
	guide := "# Guide\n\n- a list item, not a change\n\n" +
		"```diff main.go\n-\told\n+\tnew\n context\n```\n\n" +
		"```go\n-not a diff\n```\n\n" +
		"```diff controller.go\n+added\n```\n\n" +
		"```diff main.go\n-second block\n```\n"

	assert.Equal(t, map[string][]portdiff.Change{
		"main.go":       changes("-old", "+new", "-second block"),
		"controller.go": changes("+added"),
	}, portdiff.Listed(guide))
}

func TestCompareReportsUnlistedAndStaleChanges(t *testing.T) {
	actual := changes("-old", "+new", "+unlisted")
	listed := changes("+new", "-old", "-stale")

	unlisted, stale := portdiff.Compare(actual, listed)

	assert.Equal(t, changes("+unlisted"), unlisted)
	assert.Equal(t, changes("-stale"), stale)
}

func TestCompareCountsALineChangedTwice(t *testing.T) {
	unlisted, stale := portdiff.Compare(changes("+}", "+}"), changes("+}"))

	assert.Equal(t, changes("+}"), unlisted)
	assert.Empty(t, stale)
}

func TestFormatPrintsTheFenceToPasteIntoTheGuide(t *testing.T) {
	assert.Equal(t, "```diff main.go\n-old\n+new\n```\n", portdiff.Format("main.go", changes("-old", "+new")))
}
