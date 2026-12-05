/*
Copyright 2018 The Kubernetes Authors.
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

// Ported from controller-runtime v0.25.3 examples/builtins/main.go and
// examples/builtins/controller.go; the unmodified originals are in
// testdata/upstream. The webhook files of that example are not ported: the
// library has no webhook server.

// Command builtins is controller-runtime's ReplicaSet example on
// dynamic-controller-runtime: it labels every ReplicaSet hello=world and
// reconciles a ReplicaSet again when a Pod it controls changes.
//
// Every line that differs from upstream beyond its imports is listed, with
// the reason, in docs/migration.md; TestThePortDiffersFromUpstreamOnlyAsTheGuideSays
// fails when they disagree.
package main
