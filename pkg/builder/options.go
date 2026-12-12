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

// Adapted from sigs.k8s.io/controller-runtime@v0.25.3 pkg/builder/options.go.
// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.

package builder

import (
	"k8s.io/apimachinery/pkg/labels"

	"github.com/runetes/dynamic-controller-runtime/pkg/predicate"
)

// ForOption is some configuration that modifies options for a For request.
type ForOption interface {
	// ApplyToFor applies this configuration to the given for input.
	ApplyToFor(*ForInput)
}

// OwnsOption is some configuration that modifies options for an owns request.
type OwnsOption interface {
	// ApplyToOwns applies this configuration to the given owns input.
	ApplyToOwns(*OwnsInput)
}

// WatchesOption is some configuration that modifies options for a watches request.
type WatchesOption interface {
	// ApplyToWatches applies this configuration to the given watches options.
	ApplyToWatches(untypedWatchesInput)
}

// WithPredicates sets the given predicates list.
func WithPredicates(predicates ...predicate.Predicate) Predicates {
	return Predicates{
		predicates: predicates,
	}
}

// Predicates filters events before enqueuing the keys.
type Predicates struct {
	predicates []predicate.Predicate
}

// ApplyToFor applies this configuration to the given ForInput options.
func (w Predicates) ApplyToFor(opts *ForInput) {
	opts.predicates = w.predicates
}

// ApplyToOwns applies this configuration to the given OwnsInput options.
func (w Predicates) ApplyToOwns(opts *OwnsInput) {
	opts.predicates = w.predicates
}

// ApplyToWatches applies this configuration to the given WatchesInput options.
func (w Predicates) ApplyToWatches(opts untypedWatchesInput) {
	opts.setPredicates(w.predicates)
}

var (
	_ ForOption     = &Predicates{}
	_ OwnsOption    = &Predicates{}
	_ WatchesOption = &Predicates{}
)

// WithLabelSelector restricts the watch to the objects sel matches. The API
// server applies it on the informer's list and watch, so other objects cost no
// traffic, which a predicate cannot do. Watches with equal selectors on one
// resource share an informer, other selectors run their own. It is an
// addition: controller-runtime has no equivalent. A nil or empty selector
// selects everything.
func WithLabelSelector(sel labels.Selector) LabelSelector {
	return LabelSelector{selector: sel}
}

// LabelSelector is the option WithLabelSelector returns.
type LabelSelector struct {
	selector labels.Selector
}

// ApplyToFor applies this configuration to the given ForInput options.
func (s LabelSelector) ApplyToFor(opts *ForInput) {
	opts.selector = s.selector
}

// ApplyToOwns applies this configuration to the given OwnsInput options.
func (s LabelSelector) ApplyToOwns(opts *OwnsInput) {
	opts.selector = s.selector
}

// ApplyToWatches applies this configuration to the given WatchesInput options.
func (s LabelSelector) ApplyToWatches(opts untypedWatchesInput) {
	opts.setLabelSelector(s.selector)
}

var (
	_ ForOption     = LabelSelector{}
	_ OwnsOption    = LabelSelector{}
	_ WatchesOption = LabelSelector{}
)

// projectAs is the type of OnlyMetadata.
type projectAs struct{}

// ApplyToFor implements ForOption; it changes nothing.
func (projectAs) ApplyToFor(*ForInput) {}

// ApplyToOwns implements OwnsOption; it changes nothing.
func (projectAs) ApplyToOwns(*OwnsInput) {}

// ApplyToWatches implements WatchesOption; it changes nothing.
func (projectAs) ApplyToWatches(untypedWatchesInput) {}

var (
	// OnlyMetadata is kept so that code written for controller-runtime
	// compiles: every watch of this library is metadata-only, so it changes
	// nothing. Events carry *metav1.PartialObjectMetadata; reconcilers read
	// full objects through their own client.
	OnlyMetadata = projectAs{}

	_ ForOption     = OnlyMetadata
	_ OwnsOption    = OnlyMetadata
	_ WatchesOption = OnlyMetadata
)

// MatchEveryOwner determines whether the watch should be filtered based on
// controller ownership. As in, when the OwnerReference.Controller field is set.
//
// If passed as an option,
// the handler receives notification for every owner of the object with the given type.
// If unset (default), the handler receives notification only for the first
// OwnerReference with `Controller: true`.
var MatchEveryOwner = &matchEveryOwner{}

type matchEveryOwner struct{}

// ApplyToOwns applies this configuration to the given OwnsInput options.
func (o matchEveryOwner) ApplyToOwns(opts *OwnsInput) {
	opts.matchEveryOwner = true
}
