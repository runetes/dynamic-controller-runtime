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

// Adapted from controller-runtime v0.25.3 pkg/leaderelection/leader_election.go.

package manager

import (
	"errors"
	"fmt"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/util/uuid"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

const inClusterNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// newResourceLock creates the lock leader election holds, a Lease by default,
// identified by the host name and a random suffix. It records no events.
func newResourceLock(config *rest.Config, options Options) (resourcelock.Interface, error) {
	lockType := options.LeaderElectionResourceLock
	if lockType == "" {
		lockType = resourcelock.LeasesResourceLock
	}
	if options.LeaderElectionID == "" {
		return nil, errors.New("LeaderElectionID must be configured")
	}
	namespace := options.LeaderElectionNamespace
	if namespace == "" {
		var err error
		if namespace, err = inClusterNamespace(); err != nil {
			return nil, fmt.Errorf("unable to find leader election namespace: %w", err)
		}
	}

	id, err := os.Hostname()
	if err != nil {
		return nil, err
	}
	id = id + "_" + string(uuid.NewUUID())

	config = rest.AddUserAgent(config, "leader-election")
	if *options.RenewDeadline != 0 {
		config.Timeout = max(*options.RenewDeadline/2, time.Second)
	}
	coreClient, err := corev1client.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	coordinationClient, err := coordinationv1client.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	return resourcelock.NewWithLabels(lockType, namespace, options.LeaderElectionID,
		coreClient, coordinationClient, resourcelock.ResourceLockConfig{Identity: id},
		options.LeaderElectionLabels)
}

func inClusterNamespace() (string, error) {
	namespace, err := os.ReadFile(inClusterNamespacePath)
	if errors.Is(err, os.ErrNotExist) {
		return "", errors.New("not running in-cluster, please specify LeaderElectionNamespace")
	}
	if err != nil {
		return "", fmt.Errorf("error reading namespace file: %w", err)
	}
	return string(namespace), nil
}
