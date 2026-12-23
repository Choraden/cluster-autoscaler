/*
Copyright The Kubernetes Authors.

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

package observer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/util/sets"
	klog "k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
)

// Option configures a ClusterObserver.
type Option func(*ClusterObserver)

// WithAsyncNodeGroupStateChecker sets the checker used to distinguish
// asynchronously created upcoming node groups from running node groups.
func WithAsyncNodeGroupStateChecker(checker asyncnodegroups.AsyncNodeGroupStateChecker) Option {
	return func(o *ClusterObserver) {
		o.asyncChecker = checker
	}
}

// ObserveOption configures a single Observe call.
type ObserveOption func(*observeOptions)

type observeOptions struct {
	invalidateGroupIDs []string
}

// WithInvalidateCacheForGroups invalidates cached node instances for the given
// running node group IDs before fetching instances in Observe.
func WithInvalidateCacheForGroups(groupIDs ...string) ObserveOption {
	return func(opts *observeOptions) {
		opts.invalidateGroupIDs = append(opts.invalidateGroupIDs, groupIDs...)
	}
}

// ClusterObserver produces immutable Observation snapshots of cloud provider state.
// Every call produces a fresh Observation with a monotonically increasing Sequence
// number, and all cloud provider RPCs run without holding any lock.
type ClusterObserver struct {
	cloudProvider  cloudprovider.CloudProvider
	asyncChecker   asyncnodegroups.AsyncNodeGroupStateChecker
	instancesCache *utils.CloudProviderNodeInstancesCache

	seq atomic.Uint64

	lifecycleMu sync.Mutex
	started     bool
	stopped     bool
	interrupt   chan struct{}
}

// New creates a new ClusterObserver for the given cloudProvider and options.
func New(cloudProvider cloudprovider.CloudProvider, opts ...Option) *ClusterObserver {
	o := &ClusterObserver{
		cloudProvider:  cloudProvider,
		asyncChecker:   asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker(),
		instancesCache: utils.NewCloudProviderNodeInstancesCache(cloudProvider),
		interrupt:      make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	return o
}

// Start starts background refresh of the cloud provider node instances cache.
// Calling Start multiple times or after Stop is a no-op.
func (o *ClusterObserver) Start() {
	o.lifecycleMu.Lock()
	defer o.lifecycleMu.Unlock()
	if o.started || o.stopped {
		return
	}
	o.started = true
	o.instancesCache.Start(o.interrupt)
}

// Stop stops background refresh of the cloud provider node instances cache.
// Calling Stop multiple times or before Start is safe.
func (o *ClusterObserver) Stop() {
	o.lifecycleMu.Lock()
	defer o.lifecycleMu.Unlock()
	if o.stopped {
		return
	}
	o.stopped = true
	close(o.interrupt)
}

// RefreshNodeInstancesCache refreshes the cloud provider node instances cache.
func (o *ClusterObserver) RefreshNodeInstancesCache(ctx context.Context) {
	o.instancesCache.Refresh(ctx)
}

// InvalidateNodeInstancesCacheEntry removes a node group from the cloud provider
// node instances cache.
func (o *ClusterObserver) InvalidateNodeInstancesCacheEntry(ctx context.Context, nodeGroup cloudprovider.NodeGroup) {
	o.instancesCache.InvalidateCacheEntry(ctx, nodeGroup)
}

// RefreshTargetSizes fetches node group membership and target sizes from the cloud provider
// without holding any lock and returns a fresh immutable Observation.
// If TargetSize() fails for a node group, that group is omitted from TargetSizes so healthy
// groups can still be autoscaled, and the joined errors are returned alongside the Observation.
// AutoprovisionedNodeGroupIDs and Instances are not collected and remain nil.
func (o *ClusterObserver) RefreshTargetSizes(ctx context.Context) (*Observation, error) {
	seq := o.seq.Add(1)
	runningNodeGroups, upcomingNodeGroupIDs, targetSizes, errs := o.collectNodeGroupsAndTargetSizes(ctx)
	return &Observation{
		Sequence:             seq,
		RunningNodeGroups:    runningNodeGroups,
		UpcomingNodeGroupIDs: upcomingNodeGroupIDs,
		TargetSizes:          targetSizes,
	}, errors.Join(errs...)
}

// Observe fetches node group membership, target sizes, autoprovisioned status, and
// cloud provider node instances without holding any lock and returns a fresh immutable Observation.
// If some calls fail, all successfully collected data is still populated on the returned Observation
// alongside the joined errors.
func (o *ClusterObserver) Observe(ctx context.Context, opts ...ObserveOption) (*Observation, error) {
	seq := o.seq.Add(1)
	var cfg observeOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	runningNodeGroups, upcomingNodeGroupIDs, targetSizes, errs := o.collectNodeGroupsAndTargetSizes(ctx)

	autoprovisionedNodeGroupIDs := sets.New[string]()
	for _, ng := range runningNodeGroups {
		if ng.Autoprovisioned(ctx) {
			autoprovisionedNodeGroupIDs.Insert(ng.Id())
		}
	}

	if len(cfg.invalidateGroupIDs) > 0 {
		invalidateSet := sets.New(cfg.invalidateGroupIDs...)
		for _, ng := range runningNodeGroups {
			if invalidateSet.Has(ng.Id()) {
				o.instancesCache.InvalidateCacheEntry(ctx, ng)
			}
		}
	}

	var instances map[string][]cloudprovider.Instance
	rawInstances, err := o.instancesCache.GetCloudProviderNodeInstancesForGroups(ctx, runningNodeGroups)
	if err != nil {
		errs = append(errs, fmt.Errorf("cloud provider node instances: %w", err))
	} else {
		instances = cloneInstances(rawInstances)
	}

	return &Observation{
		Sequence:                    seq,
		RunningNodeGroups:           runningNodeGroups,
		UpcomingNodeGroupIDs:        upcomingNodeGroupIDs,
		TargetSizes:                 targetSizes,
		AutoprovisionedNodeGroupIDs: autoprovisionedNodeGroupIDs,
		Instances:                   instances,
	}, errors.Join(errs...)
}

func (o *ClusterObserver) collectNodeGroupsAndTargetSizes(ctx context.Context) ([]cloudprovider.NodeGroup, sets.Set[string], map[string]int, []error) {
	logger := klog.FromContext(ctx)
	all := o.cloudProvider.NodeGroups(ctx)
	runningNodeGroups := make([]cloudprovider.NodeGroup, 0, len(all))
	upcomingNodeGroupIDs := sets.New[string]()
	targetSizes := make(map[string]int, len(all))
	var errs []error

	for _, ng := range all {
		id := ng.Id()
		if o.asyncChecker.IsUpcoming(ng) {
			upcomingNodeGroupIDs.Insert(id)
		} else {
			runningNodeGroups = append(runningNodeGroups, ng)
		}

		size, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Info("Failed to get target size for node group", "nodeGroup", id, "err", err)
			errs = append(errs, fmt.Errorf("node group %s: %w", id, err))
			continue
		}
		targetSizes[id] = size
	}

	return runningNodeGroups, upcomingNodeGroupIDs, targetSizes, errs
}

func cloneInstances(src map[string][]cloudprovider.Instance) map[string][]cloudprovider.Instance {
	dst := make(map[string][]cloudprovider.Instance, len(src))
	for ngID, insts := range src {
		if insts == nil {
			dst[ngID] = nil
			continue
		}
		copied := make([]cloudprovider.Instance, len(insts))
		for i, inst := range insts {
			if inst.Status != nil {
				statusCopy := *inst.Status
				if inst.Status.ErrorInfo != nil {
					errInfoCopy := *inst.Status.ErrorInfo
					statusCopy.ErrorInfo = &errInfoCopy
				}
				inst.Status = &statusCopy
			}
			copied[i] = inst
		}
		dst[ngID] = copied
	}
	return dst
}
