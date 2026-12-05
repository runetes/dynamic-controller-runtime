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

// Ported from controller-runtime v0.25.3 examples/builtins/main.go
// (unmodified in testdata/upstream/main.go); docs/migration.md lists every
// changed line.

package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	_ "k8s.io/client-go/plugin/pkg/client/auth/gcp"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"

	"github.com/runetes/dynamic-controller-runtime/pkg/builder"
	"github.com/runetes/dynamic-controller-runtime/pkg/handler"
	"github.com/runetes/dynamic-controller-runtime/pkg/manager"
	"github.com/runetes/dynamic-controller-runtime/pkg/source"
)

func main() {
	entryLog := klog.Background().WithName("entrypoint")

	// Setup a Manager
	entryLog.Info("setting up manager")
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(clientcmd.NewDefaultClientConfigLoadingRules(), nil).ClientConfig()
	if err != nil {
		entryLog.Error(err, "unable to load the kubeconfig")
		os.Exit(1)
	}
	mgr, err := manager.New(config, manager.Options{})
	if err != nil {
		entryLog.Error(err, "unable to set up overall controller manager")
		os.Exit(1)
	}

	// Setup a new controller to reconcile ReplicaSets
	entryLog.Info("Setting up controller")

	err = builder.
		ControllerManagedBy(mgr).
		Named("foo-controller").
		WatchesRawSource(source.KindGVK(mgr.GetCache(), appsv1.SchemeGroupVersion.WithKind("ReplicaSet"),
			&handler.EnqueueRequestForObject{})).
		WatchesRawSource(source.KindGVK(mgr.GetCache(), corev1.SchemeGroupVersion.WithKind("Pod"),
			handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(), &appsv1.ReplicaSet{}, handler.OnlyControllerOwner()))).
		Complete(&reconcileReplicaSet{client: kubernetes.NewForConfigOrDie(mgr.GetConfig())})
	if err != nil {
		entryLog.Error(err, "could not create controller")
		os.Exit(1)
	}

	entryLog.Info("starting manager")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := mgr.Start(ctx); err != nil {
		entryLog.Error(err, "unable to run manager")
		os.Exit(1)
	}
}
