// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.

// Package cache runs one metadata-only informer per GroupVersionResource,
// shared by every watch on that resource and stopped when the last one is
// released.
//
// The reference counting follows kro v0.10.0 pkg/watch/manager.go
// (EnsureWatch/ReleaseWatch), and removing a watch's own event handler from the
// shared informer follows crossplane v2.5.0 internal/engine/source.go
// (StoppableSource.Stop); both Apache-2.0, see NOTICE.
package cache

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	toolscache "k8s.io/client-go/tools/cache"
)

// defaultSyncPeriod is controller-runtime's default resync period.
const defaultSyncPeriod = 10 * time.Hour

// Options configures the informers New creates.
type Options struct {
	// HTTPClient is the client the metadata client uses; nil builds one from
	// the rest.Config.
	HTTPClient *http.Client
	// SyncPeriod is how often every informer redelivers each object as an
	// update; nil means 10 hours, as in controller-runtime.
	SyncPeriod *time.Duration
	// Mapper maps a GroupVersionKind to the resource its informer lists; nil
	// builds one from API discovery, which rediscovers on a kind it does not
	// know, so a CRD installed later resolves.
	Mapper meta.RESTMapper
}

// Cache hands out watches on metadata-only informers, one informer per
// GroupVersionResource across all namespaces. Objects delivered to handlers are
// *metav1.PartialObjectMetadata (or a toolscache.DeletedFinalStateUnknown
// wrapping one on delete). Safe for concurrent use.
type Cache interface {
	// Acquire adds handler to the informer for gvr, starting that informer if
	// no watch holds it, and returns once handler has received the initial
	// list. When ctx ends first it releases the watch and returns ctx's error;
	// a resource the API server does not serve therefore blocks until ctx ends.
	//
	// SkipDeliveredTo makes handler skip the initial-list add of each object
	// that a previous registration on the same running informer already received.
	Acquire(ctx context.Context, gvr schema.GroupVersionResource, handler toolscache.ResourceEventHandler, opts ...AcquireOption) (*Registration, error)
	// Release removes reg's handler from its informer and, when reg was the
	// last watch on it, stops the informer and returns once it has stopped.
	// Releasing reg again is a no-op. Never call it from a handler of the
	// informer it releases: stopping waits for that handler to return.
	Release(reg *Registration) error
	// ActiveInformers lists the resources whose informer is running, one entry
	// per informer: a resource watched under two label selectors appears twice.
	ActiveInformers() []schema.GroupVersionResource
	// Informers describes each running informer, sorted by resource, then
	// selector.
	Informers() []InformerInfo
	// RESTMapper is the mapper sources use to turn a GroupVersionKind into
	// the GroupVersionResource they acquire.
	RESTMapper() meta.RESTMapper
}

// InformerInfo describes one running informer at the time Cache.Informers
// was called.
type InformerInfo struct {
	// GVR is the resource the informer lists and watches.
	GVR schema.GroupVersionResource
	// Selector is the label selector the API server applies to the informer,
	// empty when it selects everything.
	Selector string
	// Watches is the number of registrations holding the informer, counting
	// those whose Acquire still waits for the initial list.
	Watches int
	// Synced reports whether the informer has completed its initial list.
	Synced bool
}

// AcquireOption tunes one Acquire.
type AcquireOption func(*acquireOptions)

type acquireOptions struct {
	skipDeliveredTo *Registration
	labelSelector   string
}

// WithLabelSelector restricts the watch to the objects sel matches, applied by
// the API server on the informer's list and watch, so other objects cost no
// traffic. Informers are keyed by resource and selector: watches with equal
// selectors (compared by their string form) share one informer, and another
// selector on the same resource runs another one, each stopped with its last
// watch. A nil or empty selector selects everything, as no option does.
func WithLabelSelector(sel labels.Selector) AcquireOption {
	return func(o *acquireOptions) {
		if sel != nil {
			o.labelSelector = sel.String()
		}
	}
}

// SkipDeliveredTo makes the new handler skip the initial-list add of every
// object prev already received at the same resource version, so a handler
// that replaces prev does not see again what prev handled. It applies only
// when prev is on the informer that is running now, and only to the replay
// of the informer's current objects: an object created or changed afterwards,
// or one prev had not received yet, is delivered as usual. A nil prev, one
// on another informer (the informer stopped and restarted meanwhile) or one
// on another resource skips nothing, so the handler gets the full list.
// prev may already be released.
func SkipDeliveredTo(prev *Registration) AcquireOption {
	return func(o *acquireOptions) { o.skipDeliveredTo = prev }
}

// Registration is one watch: an event handler added to a shared informer.
type Registration struct {
	gvr      schema.GroupVersionResource
	selector string
	owner    *informerCache
	shared   *sharedInformer
	handler  toolscache.ResourceEventHandlerRegistration
	released bool // guarded by owner.mu
	tracker  *deliveryTracker
}

// deliveryTracker records, per object key, the resource version of the last
// add or update its handler received, and what a replacement handler must
// skip.
type deliveryTracker struct {
	inner toolscache.ResourceEventHandler

	mu        sync.Mutex
	delivered map[string]string // object key -> resource version
	skip      map[string]string // initial-list adds to swallow once, by key
}

func newDeliveryTracker(inner toolscache.ResourceEventHandler, skip map[string]string) *deliveryTracker {
	return &deliveryTracker{inner: inner, delivered: make(map[string]string), skip: skip}
}

func (t *deliveryTracker) snapshot() map[string]string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[string]string, len(t.delivered))
	for k, v := range t.delivered {
		out[k] = v
	}
	return out
}

func objectKeyAndVersion(obj any) (key, version string) {
	key, err := toolscache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		return "", ""
	}
	if m, err := meta.Accessor(obj); err == nil {
		version = m.GetResourceVersion()
	}
	return key, version
}

// swallow reports whether this add is an initial-list replay of an object the
// previous handler already received; the skip entry is spent either way.
func (t *deliveryTracker) swallow(key, version string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	seen, ok := t.skip[key]
	if !ok {
		return false
	}
	delete(t.skip, key)
	return seen == version
}

func (t *deliveryTracker) forget(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.skip, key)
}

func (t *deliveryTracker) record(key, version string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.delivered[key] = version
}

func (t *deliveryTracker) OnAdd(obj any, isInInitialList bool) {
	key, version := objectKeyAndVersion(obj)
	if isInInitialList && t.swallow(key, version) {
		// Counts as delivered: the previous handler had it.
		t.record(key, version)
		return
	}
	// Recorded before the handler runs, so that a snapshot taken while it still
	// handles the object already holds it: a replacement registered then must
	// not get the object again in its replay.
	t.forget(key)
	t.record(key, version)
	t.inner.OnAdd(obj, isInInitialList)
}

func (t *deliveryTracker) OnUpdate(oldObj, newObj any) {
	key, version := objectKeyAndVersion(newObj)
	t.forget(key)
	t.record(key, version)
	t.inner.OnUpdate(oldObj, newObj)
}

func (t *deliveryTracker) OnDelete(obj any) {
	key, _ := objectKeyAndVersion(obj)
	t.forget(key)
	t.inner.OnDelete(obj)
	t.mu.Lock()
	delete(t.delivered, key)
	t.mu.Unlock()
}

// GVR is the resource this watch observes.
func (r *Registration) GVR() schema.GroupVersionResource { return r.gvr }

// Selector is the label selector of this watch, empty when it selects everything.
func (r *Registration) Selector() string { return r.selector }

// HasSynced reports whether the handler has received the informer's initial list.
func (r *Registration) HasSynced() bool { return r.handler.HasSynced() }

// informerKey identifies an informer: a resource under one label selector.
type informerKey struct {
	gvr      schema.GroupVersionResource
	selector string
}

// sharedInformer is the informer of one informerKey and the watches holding it.
type sharedInformer struct {
	informer toolscache.SharedIndexInformer
	cancel   context.CancelFunc
	stopped  chan struct{} // closed when the informer's Run returns
	watches  map[*Registration]struct{}
}

// New returns a Cache whose informers read metadata through cfg.
func New(cfg *rest.Config, opts Options) (Cache, error) {
	var (
		client metadata.Interface
		err    error
	)
	if opts.HTTPClient != nil {
		client, err = metadata.NewForConfigAndClient(cfg, opts.HTTPClient)
	} else {
		client, err = metadata.NewForConfig(cfg)
	}
	if err != nil {
		return nil, fmt.Errorf("metadata client: %w", err)
	}
	resync := defaultSyncPeriod
	if opts.SyncPeriod != nil {
		resync = *opts.SyncPeriod
	}
	mapper := opts.Mapper
	if mapper == nil {
		var dc *discovery.DiscoveryClient
		if opts.HTTPClient != nil {
			dc, err = discovery.NewDiscoveryClientForConfigAndClient(cfg, opts.HTTPClient)
		} else {
			dc, err = discovery.NewDiscoveryClientForConfig(cfg)
		}
		if err != nil {
			return nil, fmt.Errorf("discovery client: %w", err)
		}
		mapper = restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(dc))
	}
	c := newInformerCache(client, resync)
	c.mapper = mapper
	return c, nil
}

type informerCache struct {
	client metadata.Interface
	mapper meta.RESTMapper
	resync time.Duration

	mu        sync.Mutex
	informers map[informerKey]*sharedInformer
}

func newInformerCache(client metadata.Interface, resync time.Duration) *informerCache {
	return &informerCache{
		client:    client,
		resync:    resync,
		informers: make(map[informerKey]*sharedInformer),
	}
}

func (c *informerCache) Acquire(ctx context.Context, gvr schema.GroupVersionResource, handler toolscache.ResourceEventHandler, opts ...AcquireOption) (*Registration, error) {
	var o acquireOptions
	for _, opt := range opts {
		opt(&o)
	}
	reg, err := c.register(informerKey{gvr: gvr, selector: o.labelSelector}, handler, o.skipDeliveredTo)
	if err != nil {
		return nil, err
	}
	if !toolscache.WaitForCacheSync(ctx.Done(), reg.HasSynced) {
		return nil, errors.Join(fmt.Errorf("wait for the %s informer to sync: %w", gvr, context.Cause(ctx)), c.Release(reg))
	}
	return reg, nil
}

// register adds handler under the lock, so that no Release can stop the
// informer between its lookup and the handler joining it.
func (c *informerCache) register(key informerKey, handler toolscache.ResourceEventHandler, prev *Registration) (*Registration, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	gvr := key.gvr
	shared, ok := c.informers[key]
	if !ok {
		shared = c.start(key)
	}
	// The snapshot is taken before the handler joins, so every replayed add
	// it covers is in it.
	var skip map[string]string
	if ok && prev != nil && prev.owner == c && prev.shared == shared {
		skip = prev.tracker.snapshot()
	}
	tracker := newDeliveryTracker(handler, skip)
	handle, err := shared.informer.AddEventHandler(tracker)
	if err != nil {
		if !ok {
			c.stopLocked(key, shared)
		}
		return nil, fmt.Errorf("add an event handler to the %s informer: %w", gvr, err)
	}
	reg := &Registration{gvr: gvr, selector: key.selector, owner: c, shared: shared, handler: handle, tracker: tracker}
	shared.watches[reg] = struct{}{}
	return reg, nil
}

func (c *informerCache) start(key informerKey) *sharedInformer {
	var tweak metadatainformer.TweakListOptionsFunc
	if key.selector != "" {
		tweak = func(o *metav1.ListOptions) { o.LabelSelector = key.selector }
	}
	informer := metadatainformer.NewFilteredMetadataInformer(c.client, key.gvr, metav1.NamespaceAll, c.resync,
		toolscache.Indexers{toolscache.NamespaceIndex: toolscache.MetaNamespaceIndexFunc}, tweak).Informer()
	ctx, cancel := context.WithCancel(context.Background())
	shared := &sharedInformer{
		informer: informer,
		cancel:   cancel,
		stopped:  make(chan struct{}),
		watches:  make(map[*Registration]struct{}),
	}
	go func() {
		defer close(shared.stopped)
		informer.RunWithContext(ctx)
	}()
	c.informers[key] = shared
	return shared
}

// stopLocked forgets shared and cancels it; the caller waits on
// shared.stopped after unlocking.
func (c *informerCache) stopLocked(key informerKey, shared *sharedInformer) {
	delete(c.informers, key)
	shared.cancel()
}

func (c *informerCache) Release(reg *Registration) error {
	if reg == nil || reg.owner != c {
		return errors.New("release a registration this cache did not acquire")
	}
	c.mu.Lock()
	if reg.released {
		c.mu.Unlock()
		return nil
	}
	reg.released = true
	shared := reg.shared
	delete(shared.watches, reg)
	err := shared.informer.RemoveEventHandler(reg.handler)
	last := len(shared.watches) == 0
	if last {
		c.stopLocked(informerKey{gvr: reg.gvr, selector: reg.selector}, shared)
	}
	c.mu.Unlock()

	if last {
		<-shared.stopped
	}
	if err != nil {
		return fmt.Errorf("remove the event handler from the %s informer: %w", reg.gvr, err)
	}
	return nil
}

func (c *informerCache) RESTMapper() meta.RESTMapper { return c.mapper }

func (c *informerCache) ActiveInformers() []schema.GroupVersionResource {
	c.mu.Lock()
	defer c.mu.Unlock()
	gvrs := make([]schema.GroupVersionResource, 0, len(c.informers))
	for key := range c.informers {
		gvrs = append(gvrs, key.gvr)
	}
	slices.SortFunc(gvrs, compareGVR)
	return gvrs
}

func (c *informerCache) Informers() []InformerInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	infos := make([]InformerInfo, 0, len(c.informers))
	for key, shared := range c.informers {
		infos = append(infos, InformerInfo{GVR: key.gvr, Selector: key.selector, Watches: len(shared.watches), Synced: shared.informer.HasSynced()})
	}
	slices.SortFunc(infos, func(a, b InformerInfo) int {
		return cmp.Or(compareGVR(a.GVR, b.GVR), strings.Compare(a.Selector, b.Selector))
	})
	return infos
}

func compareGVR(a, b schema.GroupVersionResource) int {
	return strings.Compare(a.String(), b.String())
}
