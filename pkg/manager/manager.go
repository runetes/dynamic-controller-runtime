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

// Adapted from controller-runtime v0.25.3 pkg/manager/manager.go,
// pkg/manager/internal.go, pkg/cluster/cluster.go and
// pkg/leaderelection/leader_election.go.

// Package manager is required to create Controllers and provides shared
// dependencies such as the cache. A Manager starts and stops what it runs:
// every Runnable at Start, and a named one (a controller) on its own with
// StartController and StopController.
package manager

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"

	"github.com/runetes/dynamic-controller-runtime/pkg/cache"
)

const (
	defaultLeaseDuration          = 15 * time.Second
	defaultRenewDeadline          = 10 * time.Second
	defaultRetryPeriod            = 2 * time.Second
	defaultGracefulShutdownPeriod = 30 * time.Second
)

// Manager initializes shared dependencies such as the cache, and provides them
// to Runnables. A Manager is required to create Controllers.
//
// A Manager is itself a Runnable and a LeaderElectionRunnable, with the same
// method sets as controller-runtime's, so a controller-runtime manager can Add
// it without either package importing the other.
type Manager interface {
	// Add will cause the Runnable to be started when Start is called, or at
	// once on a running manager. A Runnable implementing NamedRunnable is a
	// controller the manager starts and stops by name; names are unique per
	// manager. A Runnable needs leader election unless it implements
	// LeaderElectionRunnable and returns false.
	Add(Runnable) error

	// Elected is closed when this manager is elected leader of a group of
	// managers, either because it won a leader election or because no leader
	// election was configured.
	Elected() <-chan struct{}

	// Start starts all registered Runnables and blocks until the context is
	// cancelled or a Runnable returns an error. It then stops every Runnable,
	// waiting at most GracefulShutdownTimeout, and returns. A manager starts
	// once.
	//
	// If LeaderElection is used, the binary must be exited immediately after
	// this returns, otherwise components that need leader election might
	// continue to run after the leader lock was lost.
	Start(ctx context.Context) error

	// NeedLeaderElection reports whether this manager, added to another
	// manager, must run only on that manager's leader: true unless this
	// manager runs its own leader election.
	NeedLeaderElection() bool

	// StartController starts the named controller again after StopController,
	// once the manager runs (and is elected, for a controller that needs
	// leader election). A running controller is left alone. While a
	// StopController still waits for the previous run, StartController waits
	// too, and fails once the manager stops.
	StartController(name string) error

	// StopController ends the context of the named controller and returns
	// once its Start has returned, with Start's error: a deliberate stop never
	// ends the manager. Once the manager's shutdown is stopping the
	// controller, StopController waits for it and returns nil: the error goes
	// to Manager.Start. The name stays taken: StartController starts the
	// same controller again. Never call it from the controller's own
	// Reconcile: stopping waits for that reconcile to return.
	StopController(name string) error

	// RemoveController stops the named controller, as StopController, and
	// forgets it, so its name can be used again.
	RemoveController(name string) error

	// GetConfig returns an initialized Config.
	GetConfig() *rest.Config

	// GetHTTPClient returns the HTTP client the cache talks to the API server
	// with.
	GetHTTPClient() *http.Client

	// GetScheme returns the scheme used to resolve Go types to
	// GroupVersionKinds.
	GetScheme() *runtime.Scheme

	// GetCache returns the cache whose metadata informers sources watch.
	GetCache() cache.Cache

	// GetRESTMapper returns the RESTMapper of the cache.
	GetRESTMapper() meta.RESTMapper

	// GetLogger returns this manager's logger.
	GetLogger() klog.Logger
}

// Options are the arguments for creating a new Manager.
type Options struct {
	// Scheme is the scheme used to resolve Go types to GroupVersionKinds.
	// Defaults to the kubernetes/client-go scheme.Scheme.
	Scheme *runtime.Scheme

	// MapperProvider provides the rest mapper used to map kinds to
	// resources. Defaults to the cache's discovery mapper, unless
	// Cache.Mapper is set.
	MapperProvider func(c *rest.Config, httpClient *http.Client) (meta.RESTMapper, error)

	// HTTPClient is the http client the default cache uses. Defaults to
	// rest.HTTPClientFor(config).
	HTTPClient *http.Client

	// Cache holds the options of the cache NewCache builds.
	Cache cache.Options

	// NewCache builds the cache. Defaults to cache.New.
	NewCache func(config *rest.Config, opts cache.Options) (cache.Cache, error)

	// Logger is the logger that should be used by this manager. Defaults to
	// klog.Background().
	Logger klog.Logger

	// LeaderElection determines whether or not to use leader election when
	// starting the manager.
	LeaderElection bool

	// LeaderElectionResourceLock determines which resource lock to use for
	// leader election, defaults to "leases".
	LeaderElectionResourceLock string

	// LeaderElectionNamespace determines the namespace in which the leader
	// election resource will be created. Defaults to the pod's namespace when
	// running in a cluster.
	LeaderElectionNamespace string

	// LeaderElectionID determines the name of the resource that leader
	// election will use for holding the leader lock.
	LeaderElectionID string

	// LeaderElectionConfig can be specified to override the default
	// configuration that is used to build the leader election client.
	LeaderElectionConfig *rest.Config

	// LeaderElectionReleaseOnCancel defines if the leader should step down
	// voluntarily when the Manager ends. This requires the binary to
	// immediately end when the Manager is stopped, otherwise this setting is
	// unsafe. Setting this significantly speeds up voluntary leader
	// transitions as the new leader doesn't have to wait LeaseDuration time
	// first.
	LeaderElectionReleaseOnCancel bool

	// LeaderElectionLabels adds labels to the leader election resource.
	LeaderElectionLabels map[string]string

	// LeaderElectionResourceLockInterface allows to provide a custom
	// resourcelock.Interface. If set, LeaderElectionID,
	// LeaderElectionNamespace, LeaderElectionResourceLock and
	// LeaderElectionLabels are ignored.
	LeaderElectionResourceLockInterface resourcelock.Interface

	// LeaseDuration is the duration that non-leader candidates will wait to
	// force acquire leadership. This is measured against time of last
	// observed ack. Default is 15 seconds.
	LeaseDuration *time.Duration

	// RenewDeadline is the duration that the acting controlplane will retry
	// refreshing leadership before giving up. Default is 10 seconds.
	RenewDeadline *time.Duration

	// RetryPeriod is the duration the LeaderElector clients should wait
	// between tries of actions. Default is 2 seconds.
	RetryPeriod *time.Duration

	// GracefulShutdownTimeout is the duration given to runnables to stop
	// before the manager actually returns on stop. Defaults to 30 seconds.
	// To disable graceful shutdown, set to time.Duration(0). To use graceful
	// shutdown without timeout, set to a negative duration, e.g.
	// time.Duration(-1). The graceful shutdown is skipped for safety reasons
	// in case the leader election lease is lost.
	GracefulShutdownTimeout *time.Duration
}

// Runnable allows a component to be started. It's very important that Start
// blocks until it's done running.
type Runnable interface {
	// Start starts running the component. The component will stop running
	// when the context is closed. Start blocks until the context is closed or
	// an error occurs.
	Start(context.Context) error
}

// RunnableFunc implements Runnable using a function. It's very important that
// the given function block until it's done running.
type RunnableFunc func(context.Context) error

// Start implements Runnable.
func (r RunnableFunc) Start(ctx context.Context) error {
	return r(ctx)
}

// LeaderElectionRunnable knows if a Runnable needs to be run in the leader
// election mode.
type LeaderElectionRunnable interface {
	// NeedLeaderElection returns true if the Runnable needs to be run in the
	// leader election mode, e.g. controllers need to be run in leader
	// election mode, while webhook server doesn't.
	NeedLeaderElection() bool
}

// NamedRunnable is a Runnable the manager starts and stops by name, such as a
// controller. Its Start must accept being called again once it returned, for
// StartController to restart it.
type NamedRunnable interface {
	Runnable
	Name() string
}

// New returns a new Manager for creating Controllers.
func New(config *rest.Config, options Options) (Manager, error) {
	if config == nil {
		return nil, errors.New("must specify Config")
	}
	options = setOptionsDefaults(options)

	httpClient := options.HTTPClient
	if httpClient == nil {
		var err error
		if httpClient, err = rest.HTTPClientFor(config); err != nil {
			return nil, fmt.Errorf("failed to create HTTP client: %w", err)
		}
	}
	cacheOpts := options.Cache
	if cacheOpts.HTTPClient == nil {
		cacheOpts.HTTPClient = httpClient
	}
	if cacheOpts.Mapper == nil && options.MapperProvider != nil {
		mapper, err := options.MapperProvider(config, httpClient)
		if err != nil {
			return nil, fmt.Errorf("failed to get API Group-Resources: %w", err)
		}
		cacheOpts.Mapper = mapper
	}
	c, err := options.NewCache(config, cacheOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to create cache: %w", err)
	}

	var lock resourcelock.Interface
	if options.LeaderElection {
		if lock = options.LeaderElectionResourceLockInterface; lock == nil {
			leaderConfig := options.LeaderElectionConfig
			if leaderConfig == nil {
				leaderConfig = config
			}
			if lock, err = newResourceLock(rest.CopyConfig(leaderConfig), options); err != nil {
				return nil, err
			}
		}
	}

	return &controllerManager{
		config:                        config,
		httpClient:                    httpClient,
		scheme:                        options.Scheme,
		cache:                         c,
		logger:                        options.Logger,
		resourceLock:                  lock,
		leaderElectionID:              options.LeaderElectionID,
		leaderElectionReleaseOnCancel: options.LeaderElectionReleaseOnCancel,
		leaseDuration:                 *options.LeaseDuration,
		renewDeadline:                 *options.RenewDeadline,
		retryPeriod:                   *options.RetryPeriod,
		gracefulShutdownTimeout:       *options.GracefulShutdownTimeout,
		elected:                       make(chan struct{}),
		stopped:                       make(chan struct{}),
		errChan:                       make(chan error, 1),
		named:                         map[string]*runnable{},
	}, nil
}

func setOptionsDefaults(options Options) Options {
	if options.Scheme == nil {
		options.Scheme = clientgoscheme.Scheme
	}
	if options.NewCache == nil {
		options.NewCache = cache.New
	}
	if options.Logger.GetSink() == nil {
		options.Logger = klog.Background()
	}
	if options.LeaseDuration == nil {
		options.LeaseDuration = new(defaultLeaseDuration)
	}
	if options.RenewDeadline == nil {
		options.RenewDeadline = new(defaultRenewDeadline)
	}
	if options.RetryPeriod == nil {
		options.RetryPeriod = new(defaultRetryPeriod)
	}
	if options.GracefulShutdownTimeout == nil {
		options.GracefulShutdownTimeout = new(defaultGracefulShutdownPeriod)
	}
	return options
}
