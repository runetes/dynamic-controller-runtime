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

// Adapted from controller-runtime v0.25.3 pkg/metrics/registry.go and
// pkg/metrics/doc.go.

// Package metrics contains controller related metrics utilities.
//
// Registry holds the controller_runtime_reconcile_* and workqueue_* series
// under controller-runtime's names and labels. The library runs no HTTP
// server: serve the registry yourself, for example with
// promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}), or merge it
// with another one through prometheus.Gatherers.
package metrics

import "github.com/prometheus/client_golang/prometheus"

// RegistererGatherer combines both parts of the API of a Prometheus
// registry, both the Registerer and the Gatherer interfaces.
type RegistererGatherer interface {
	prometheus.Registerer
	prometheus.Gatherer
}

// Registry is a prometheus registry for storing metrics within the
// dynamic-controller-runtime. Its series are registered when the controller
// package is initialised, so replacing it does not move them.
var Registry RegistererGatherer = prometheus.NewRegistry()
