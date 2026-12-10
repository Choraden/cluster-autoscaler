/*
Copyright 2016 The Kubernetes Authors.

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

package clusterstate

import (
	"context"
	"fmt"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/api"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/health"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleup"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleupfailures"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/sizecheck"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/upcoming"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/observers/nodegroupchange"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupconfig"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"

	apiv1 "k8s.io/api/core/v1"

	klog "k8s.io/klog/v2"
)

const (
	// MaxNodeStartupTime is the maximum time from the moment the node is registered to the time the node is ready.
	MaxNodeStartupTime = observer.MaxNodeStartupTime
)

// ScaleUpRequest contains information about the requested node group scale up.
type ScaleUpRequest = scaleup.ScaleUpRequest

// ScaleDownRequest contains information about the requested node deletion.
//
// Deprecated: ScaleDownRequest is no longer used by ClusterStateRegistry and
// will be removed in a future release.
type ScaleDownRequest struct {
	// NodeName is the name of the node to be deleted.
	NodeName string
	// NodeGroup is the node group of the deleted node.
	NodeGroup cloudprovider.NodeGroup
	// Time is the time when the node deletion was requested.
	Time time.Time
	// ExpectedDeleteTime is the time when the node is expected to be deleted.
	ExpectedDeleteTime time.Time
}

// ClusterStateRegistryConfig contains configuration information for ClusterStateRegistry.
type ClusterStateRegistryConfig = health.Config

// IncorrectNodeGroupSize contains information about how much the current size of the node group
// differs from the expected size. Prolonged, stable mismatch is an indication of quota
// or startup issues.
type IncorrectNodeGroupSize = sizecheck.IncorrectNodeGroupSize

// UnregisteredNode contains information about nodes that are present on the cluster provider side
// but failed to register in Kubernetes.
type UnregisteredNode = observer.UnregisteredNode

// TemplateNodeInfoRegistry is an interface for getting template node infos.
type TemplateNodeInfoRegistry = health.TemplateNodeInfoRegistry

// NodeInstancesCache caches cloud provider node instances per node group.
type NodeInstancesCache = observer.NodeInstancesCache

var _ NodeInstancesCache = (*utils.CloudProviderNodeInstancesCache)(nil)

// ClusterStateRegistry is a thin lock-free facade over the cluster state subcomponents.
type ClusterStateRegistry struct {
	observer                 *observer.ClusterObserver
	scaleUpTracker           *scaleup.Tracker
	healthEvaluator          *health.Evaluator
	upcomingInjector         *upcoming.Injector
	statusReporter           *status.Reporter
	sizeChecker              *sizecheck.Checker
	logRecorder              *utils.LogEventRecorder
	nodeGroupConfigProcessor nodegroupconfig.NodeGroupConfigProcessor

	// scaleUpFailures contains information about scale-up failures for each node group. It should be
	// cleared periodically to avoid unnecessary accumulation.
	scaleUpFailures *scaleupfailures.Registry

	// scaleStateNotifier has a dual role for ClusterStateRegistry:
	// 1. Consumer: consumes events from CSR and broadcasts them to other registered observers (e.g., metrics).
	// 2. Publisher: CSR registers as an observer of scaleStateNotifier to receive events from other producers (e.g., failed scale up events from scale up execution).
	scaleStateNotifier *nodegroupchange.NodeGroupChangeObserversList
}

// NodeGroupScalingSafety contains information about the safety of the node group to scale up/down.
type NodeGroupScalingSafety = health.NodeGroupScalingSafety

type options struct {
	config                     ClusterStateRegistryConfig
	asyncNodeGroupStateChecker asyncnodegroups.AsyncNodeGroupStateChecker
	scaleUpFailures            *scaleupfailures.Registry
	scaleStateNotifier         *nodegroupchange.NodeGroupChangeObserversList
	nodeInstancesCache         NodeInstancesCache
}

// Option is a function that configures the options struct.
type Option func(*options)

// WithConfig sets the config for the ClusterStateRegistry.
func WithConfig(config ClusterStateRegistryConfig) Option {
	return func(o *options) {
		o.config = config
	}
}

// WithAsyncNodeGroupStateChecker sets the async node group state checker for the ClusterStateRegistry.
func WithAsyncNodeGroupStateChecker(checker asyncnodegroups.AsyncNodeGroupStateChecker) Option {
	return func(o *options) {
		o.asyncNodeGroupStateChecker = checker
	}
}

// WithScaleStateNotifier sets the scale state notifier for the ClusterStateRegistry.
func WithScaleStateNotifier(notifier *nodegroupchange.NodeGroupChangeObserversList) Option {
	return func(o *options) {
		o.scaleStateNotifier = notifier
	}
}

// WithScaleUpFailuresRegistry sets the scale up failures registry for the ClusterStateRegistry.
func WithScaleUpFailuresRegistry(r *scaleupfailures.Registry) Option {
	return func(o *options) {
		o.scaleUpFailures = r
	}
}

// WithNodeInstancesCache sets the node instances cache for the ClusterStateRegistry.
// Passing a nil cache falls back to the default CloudProviderNodeInstancesCache.
func WithNodeInstancesCache(cache NodeInstancesCache) Option {
	return func(o *options) {
		if cache != nil {
			o.nodeInstancesCache = cache
		}
	}
}

// NewClusterStateRegistry creates new ClusterStateRegistry.
func NewClusterStateRegistry(cloudProvider cloudprovider.CloudProvider, logRecorder *utils.LogEventRecorder, backoff backoff.Backoff, nodeGroupConfigProcessor nodegroupconfig.NodeGroupConfigProcessor, templateNodeInfoRegistry TemplateNodeInfoRegistry, opts ...Option) *ClusterStateRegistry {
	registryOpts := options{
		config:                     ClusterStateRegistryConfig{},
		asyncNodeGroupStateChecker: asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker(),
		scaleUpFailures:            scaleupfailures.NewRegistry(),
		scaleStateNotifier:         nodegroupchange.NewNodeGroupChangeObserversList(),
	}

	// Apply the provided options.
	for _, opt := range opts {
		opt(&registryOpts)
	}

	obsOpts := []observer.Option{
		observer.WithAsyncNodeGroupStateChecker(registryOpts.asyncNodeGroupStateChecker),
		observer.WithNodeInstancesCache(registryOpts.nodeInstancesCache),
	}
	clusterObserver := observer.New(observer.Config{
		CloudProvider: cloudProvider,
		TimeoutConfig: nodeGroupConfigProcessor,
	}, obsOpts...)

	sizeChecker := sizecheck.New(sizecheck.Config{
		ProvisionTimeGetter: nodeGroupConfigProcessor,
	})

	trackerCfg := scaleup.Config{
		ProvisionTimeGetter: nodeGroupConfigProcessor,
	}
	trackerOpts := []scaleup.Option{
		scaleup.WithAsyncNodeGroupStateChecker(registryOpts.asyncNodeGroupStateChecker),
	}
	if logRecorder != nil {
		trackerOpts = append(trackerOpts, scaleup.WithLogRecorder(logRecorder))
	}
	scaleUpTracker := scaleup.NewTracker(trackerCfg, trackerOpts...)

	healthEvaluator := health.NewEvaluator(health.EvaluatorConfig{
		Config:                   registryOpts.config,
		ScaleUpTracker:           scaleUpTracker,
		Backoff:                  backoff,
		TemplateNodeInfoRegistry: templateNodeInfoRegistry,
	})

	upcomingInjector := upcoming.NewInjector(upcoming.Config{
		CloudProvider:   cloudProvider,
		ScaleUpTracker:  scaleUpTracker,
		HealthEvaluator: healthEvaluator,
	}, upcoming.WithAsyncNodeGroupStateChecker(registryOpts.asyncNodeGroupStateChecker))

	statusReporter := status.NewReporter(status.Config{
		CloudProvider:   cloudProvider,
		ScaleUpTracker:  scaleUpTracker,
		HealthEvaluator: healthEvaluator,
	})

	return &ClusterStateRegistry{
		observer:                 clusterObserver,
		scaleUpTracker:           scaleUpTracker,
		healthEvaluator:          healthEvaluator,
		upcomingInjector:         upcomingInjector,
		statusReporter:           statusReporter,
		sizeChecker:              sizeChecker,
		logRecorder:              logRecorder,
		scaleUpFailures:          registryOpts.scaleUpFailures,
		nodeGroupConfigProcessor: nodeGroupConfigProcessor,
		scaleStateNotifier:       registryOpts.scaleStateNotifier,
	}
}

// NewNotifiedClusterStateRegistry creates a new ClusterStateRegistry and registers it with scaleStateNotifier.
// This registers the newly created ClusterStateRegistry as new NodeGroupChangeObserver to scaleStateNotifier,
// enabling it to receive notifications about scale-up events (e.g., failed scale-ups).
func NewNotifiedClusterStateRegistry(cloudProvider cloudprovider.CloudProvider, logRecorder *utils.LogEventRecorder, backoff backoff.Backoff, nodeGroupConfigProcessor nodegroupconfig.NodeGroupConfigProcessor, templateNodeInfoRegistry TemplateNodeInfoRegistry, opts ...Option) *ClusterStateRegistry {
	csr := NewClusterStateRegistry(cloudProvider, logRecorder, backoff, nodeGroupConfigProcessor, templateNodeInfoRegistry, opts...)
	csr.scaleStateNotifier.Register(csr)
	return csr
}

// Start starts components running in background.
func (csr *ClusterStateRegistry) Start() {
	csr.observer.Start()
}

// Stop stops components running in background.
func (csr *ClusterStateRegistry) Stop() {
	csr.observer.Stop()
}

// Observer returns the underlying ClusterObserver.
func (csr *ClusterStateRegistry) Observer() *observer.ClusterObserver {
	return csr.observer
}

// ScaleUpTracker returns the underlying scaleup.Tracker.
func (csr *ClusterStateRegistry) ScaleUpTracker() *scaleup.Tracker {
	return csr.scaleUpTracker
}

// SizeChecker returns the underlying sizecheck.Checker.
func (csr *ClusterStateRegistry) SizeChecker() *sizecheck.Checker {
	return csr.sizeChecker
}

// HealthEvaluator returns the underlying health.Evaluator.
func (csr *ClusterStateRegistry) HealthEvaluator() *health.Evaluator {
	return csr.healthEvaluator
}

// UpcomingInjector returns the underlying upcoming.Injector.
func (csr *ClusterStateRegistry) UpcomingInjector() *upcoming.Injector {
	return csr.upcomingInjector
}

// StatusReporter returns the underlying status.Reporter.
func (csr *ClusterStateRegistry) StatusReporter() *status.Reporter {
	return csr.statusReporter
}

func (csr *ClusterStateRegistry) latestObservation() *observer.Observation {
	if csr.observer == nil {
		return nil
	}
	return csr.observer.Latest()
}

// RegisterScaleUp registers scale-up for give node group
func (csr *ClusterStateRegistry) RegisterScaleUp(ctx context.Context, nodeGroup cloudprovider.NodeGroup, delta int, currentTime time.Time) {
	csr.scaleUpTracker.RegisterScaleUp(ctx, nodeGroup, delta, currentTime)
}

// MaxNodeProvisionTime returns MaxNodeProvisionTime value that should be used for the given NodeGroup.
//
// Deprecated: Use NodeGroupConfigProcessor.GetMaxNodeProvisionTime directly.
func (csr *ClusterStateRegistry) MaxNodeProvisionTime(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (time.Duration, error) {
	return csr.nodeGroupConfigProcessor.GetMaxNodeProvisionTime(ctx, nodeGroup)
}

// NodeGroupScaleUpTime returns the start time of the most recent scale-up request for the given node group.
// NOTE: Don't remove. This is used by providers who import CA as a framework/library.
func (csr *ClusterStateRegistry) NodeGroupScaleUpTime(nodeGroup cloudprovider.NodeGroup) (time.Time, error) {
	return csr.scaleUpTracker.ScaleUpTime(nodeGroup)
}

// RegisterScaleDown is a no-op retained to satisfy nodegroupchange.NodeGroupChangeObserver.
// ClusterStateRegistry does not track individual scale-down requests.
func (csr *ClusterStateRegistry) RegisterScaleDown(_ cloudprovider.NodeGroup, _ string, _ time.Time, _ time.Time) {
}

// RegisterFailedScaleUp should be called after getting error from cloudprovider
// when trying to scale-up node group. It will mark this group as not safe to autoscale
// for some time.
func (csr *ClusterStateRegistry) RegisterFailedScaleUp(ctx context.Context, nodeGroup cloudprovider.NodeGroup, delta int, errorInfo cloudprovider.InstanceErrorInfo, currentTime time.Time) {
	csr.healthEvaluator.BackoffNodeGroup(ctx, nodeGroup, errorInfo, currentTime)
}

// RegisterRemovedUnregisteredNodes should be called after removing nodes that failed to register within
// maxNodeProvisionTime. Their removal is treated as a timed out scale-up: the removed nodes no longer count towards
// the active scale-up request, and the node group is backed off. Otherwise, the decreased target size could make the
// scale-up request look fulfilled before it times out (e.g. when registered nodes outnumber the target size during a
// zonal outage), so the node group would never be backed off and pending pods would never fail over to other node
// groups.
func (csr *ClusterStateRegistry) RegisterRemovedUnregisteredNodes(ctx context.Context, nodeGroup cloudprovider.NodeGroup, removed int, currentTime time.Time) {
	csr.RegisterScaleUp(ctx, nodeGroup, -removed, currentTime)
	// Usually a scale-up times out shortly before its nodes are removed. Don't back off the node group again then.
	if backoffStatus := csr.BackoffStatusForNodeGroup(ctx, nodeGroup, currentTime); backoffStatus.IsBackedOff && backoffStatus.ErrorInfo.ErrorCode == string(metrics.Timeout) {
		return
	}
	csr.logRecorder.Eventf(apiv1.EventTypeWarning, "ScaleUpTimedOut",
		"%d nodes added to group %s failed to register within max node provision time", removed, nodeGroup.Id())
	csr.scaleStateNotifier.RegisterFailedScaleUp(ctx, nodeGroup, removed, cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OtherErrorClass,
		ErrorCode:    string(metrics.Timeout),
		ErrorMessage: fmt.Sprintf("%d nodes of node group %v failed to register within max node provision time", removed, nodeGroup.Id()),
	}, currentTime)
}

// RegisterFailedScaleDown records failed scale-down for a nodegroup.
// We don't need to implement this function for cluster state registry
func (csr *ClusterStateRegistry) RegisterFailedScaleDown(_ cloudprovider.NodeGroup, _ string, _ time.Time) {
}

// UpdateNodes updates the state of the nodes in the ClusterStateRegistry and recalculates the stats
func (csr *ClusterStateRegistry) UpdateNodes(ctx context.Context, nodes []*apiv1.Node, currentTime time.Time) error {
	scalingUpIDs := csr.scaleUpTracker.ScalingUpNodeGroups(ctx, csr.latestObservation())

	obs, err := csr.observer.Observe(ctx, nodes, currentTime, observer.WithInvalidateCacheForGroups(scalingUpIDs.UnsortedList()...))
	if err != nil {
		return err
	}

	csr.statusReporter.EmitMetrics(obs)

	csr.healthEvaluator.RemoveStaleBackoffData(currentTime)
	reconcileRes := csr.scaleUpTracker.Reconcile(ctx, obs, currentTime)
	csr.scaleUpTracker.ExecuteReverts(ctx, reconcileRes)

	csr.sizeChecker.Update(ctx, obs, currentTime)

	// Notify observers outside any component lock, because observers may take their own locks.
	for _, f := range reconcileRes.FailedScaleUps {
		csr.scaleStateNotifier.RegisterFailedScaleUp(ctx, f.NodeGroup, f.Delta, f.ErrorInfo, currentTime)
	}
	return nil
}

// Recalculate recalculates cluster state after scale-ups or scale-downs.
func (csr *ClusterStateRegistry) Recalculate(ctx context.Context) {
	logger := klog.FromContext(ctx)
	if _, err := csr.observer.RefreshTargetSizes(ctx); err != nil {
		logger.Info("Failed to get target sizes, when trying to recalculate cluster state", "err", err)
	}
}

// IsClusterHealthy returns true if the cluster health is within the acceptable limits
func (csr *ClusterStateRegistry) IsClusterHealthy() bool {
	return csr.healthEvaluator.IsClusterHealthy(csr.latestObservation())
}

// IsNodeGroupHealthy returns true if the node group health is within the acceptable limits
func (csr *ClusterStateRegistry) IsNodeGroupHealthy(ctx context.Context, nodeGroupName string) bool {
	return csr.healthEvaluator.IsNodeGroupHealthy(ctx, csr.latestObservation(), nodeGroupName)
}

// BackoffStatusForNodeGroup queries the backoff status of the node group
func (csr *ClusterStateRegistry) BackoffStatusForNodeGroup(ctx context.Context, nodeGroup cloudprovider.NodeGroup, now time.Time) backoff.Status {
	return csr.healthEvaluator.BackoffStatus(ctx, nodeGroup, now)
}

// NodeGroupScaleUpSafety returns information about node group safety to be scaled up now.
func (csr *ClusterStateRegistry) NodeGroupScaleUpSafety(ctx context.Context, nodeGroup cloudprovider.NodeGroup, now time.Time) NodeGroupScalingSafety {
	return csr.healthEvaluator.NodeGroupScaleUpSafety(ctx, csr.latestObservation(), nodeGroup, now)
}

// IsNodeGroupRegistered returns true if the node group is registered in cluster state.
func (csr *ClusterStateRegistry) IsNodeGroupRegistered(nodeGroupName string) bool {
	return csr.healthEvaluator.IsNodeGroupRegistered(csr.latestObservation(), nodeGroupName)
}

// IsNodeGroupAtTargetSize returns true if the number of nodes provisioned in the group is equal to the target number of nodes.
func (csr *ClusterStateRegistry) IsNodeGroupAtTargetSize(nodeGroupName string) bool {
	upcoming, ok := csr.latestObservation().UpcomingNodeCount(nodeGroupName)
	return ok && upcoming == 0
}

// IsNodeGroupScalingUp returns true if the node group is currently scaling up.
func (csr *ClusterStateRegistry) IsNodeGroupScalingUp(ctx context.Context, nodeGroupName string) bool {
	return csr.scaleUpTracker.IsScalingUp(ctx, csr.latestObservation(), nodeGroupName)
}

// HasNodeGroupStartedScaleUp returns true if the node group has started scale up regardless
// of whether there are any upcoming nodes. This is useful in the case when the node group's
// size reverts back to its previous size before the next UpdatesCall and we want to know
// if a scale up for node group has started.
func (csr *ClusterStateRegistry) HasNodeGroupStartedScaleUp(nodeGroupName string) bool {
	return csr.scaleUpTracker.HasStarted(nodeGroupName)
}

// Readiness contains readiness information about a group of nodes.
type Readiness = observer.Readiness

// GetUnregisteredNodes returns a list of all unregistered nodes.
func (csr *ClusterStateRegistry) GetUnregisteredNodes() []UnregisteredNode {
	return csr.latestObservation().UnregisteredNodesList()
}

// UpdateScaleDownCandidates updates scale down candidates
func (csr *ClusterStateRegistry) UpdateScaleDownCandidates(ctx context.Context, nodes []*scaledown.UnneededNode, now time.Time) {
	csr.statusReporter.UpdateScaleDownCandidates(ctx, nodes, now)
}

// GetStatus returns ClusterAutoscalerStatus with the current cluster autoscaler status.
func (csr *ClusterStateRegistry) GetStatus(ctx context.Context, now time.Time) *api.ClusterAutoscalerStatus {
	return csr.statusReporter.BuildStatus(ctx, csr.latestObservation(), now)
}

// GetClusterReadiness returns current readiness stats of cluster
func (csr *ClusterStateRegistry) GetClusterReadiness() Readiness {
	obs := csr.latestObservation()
	if obs == nil {
		return Readiness{}
	}
	return obs.TotalReadiness
}

// GetIncorrectNodeGroupSize gets IncorrectNodeGroupSizeInformation for the given node group.
func (csr *ClusterStateRegistry) GetIncorrectNodeGroupSize(nodeGroupName string) *IncorrectNodeGroupSize {
	if csr.sizeChecker == nil {
		return nil
	}
	return csr.sizeChecker.Get(nodeGroupName)
}

// GetUpcomingNodes returns how many new nodes will be added shortly to the node groups or should become ready soon.
// The function may overestimate the number of nodes. The second return value contains the names of upcoming nodes
// that are already registered in the cluster.
func (csr *ClusterStateRegistry) GetUpcomingNodes(ctx context.Context) (upcomingCounts map[string]int, registeredNodeNames map[string][]string) {
	return csr.upcomingInjector.UpcomingNodes(ctx, csr.latestObservation(), time.Now())
}

// GetAutoscaledNodesCount calculates and returns the actual and the target number of nodes
// belonging to autoscaled node groups in the cluster.
func (csr *ClusterStateRegistry) GetAutoscaledNodesCount() (currentSize, targetSize int) {
	return csr.latestObservation().AutoscaledNodesCount()
}

// GetCreatedNodesWithErrors returns a map from node group id to list of nodes which reported a create error.
func (csr *ClusterStateRegistry) GetCreatedNodesWithErrors() map[string][]*apiv1.Node {
	return csr.latestObservation().CreatedNodesWithErrors()
}

// RefreshCloudProviderNodeInstancesCache refreshes cloud provider node instances cache.
func (csr *ClusterStateRegistry) RefreshCloudProviderNodeInstancesCache() {
	csr.observer.RefreshInstancesCache(context.TODO())
}

// InvalidateNodeInstancesCacheEntry removes a node group from the cloud provider node instances cache.
func (csr *ClusterStateRegistry) InvalidateNodeInstancesCacheEntry(ctx context.Context, nodeGroup cloudprovider.NodeGroup) {
	csr.observer.InvalidateInstancesCacheEntry(ctx, nodeGroup)
}

// FakeNode creates a fake node with Name field populated and FakeNodeReasonAnnotation added
func FakeNode(instance cloudprovider.Instance, reason string) *apiv1.Node {
	return observer.FakeNode(instance, reason)
}

// GetScaleUpFailures returns the scale-up failures map.
func (csr *ClusterStateRegistry) GetScaleUpFailures() map[string][]scaleupfailures.Record {
	return csr.scaleUpFailures.Get()
}

// GetPerNodeGroupReadiness returns the perNodeGroupReadiness map.
func (csr *ClusterStateRegistry) GetPerNodeGroupReadiness() map[string]Readiness {
	obs := csr.latestObservation()
	if obs == nil {
		return map[string]Readiness{}
	}
	return obs.PerNodeGroupReadiness
}
