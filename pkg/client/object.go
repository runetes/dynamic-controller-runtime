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

// Adapted from sigs.k8s.io/controller-runtime@v0.25.3 pkg/client/object.go.
// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.

// Package client holds the Object interface the event, predicate and handler
// packages are written against. It is not a client: the library ships none, and
// reconcilers read objects through any client they like.
package client

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// Object is a Kubernetes object: identifiable (metav1.Object) and serializable
// (runtime.Object). Typed API objects, *unstructured.Unstructured and
// *metav1.PartialObjectMetadata, the shape the library's metadata informers
// deliver, all implement it.
type Object interface {
	metav1.Object
	runtime.Object
}
