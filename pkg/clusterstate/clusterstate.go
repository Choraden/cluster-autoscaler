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
	"sync"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/api"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/health"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleup"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleupfailures"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/sizecheck"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/observers/nodegroupchange"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupconfig"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	klog "k8s.io/klog/v2"
)

const (
	// MaxNodeStartupTime is the maximum time from the moment the node is registered to the time the node is ready.
	MaxNodeStartupTime = observer.MaxNodeStartupTime
	// maxErrorMessageSize is the maximum size of error messages displayed in config map as the max size of configmap is 1MB.
	maxErrorMessageSize = 500
	// messageTrancated is displayed at the end of a trancated message.
	messageTrancated = "<truncated>"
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

// ClusterStateRegistry is a structure to keep track the current state of the cluster.
type ClusterStateRegistry struct {
	sync.Mutex
	observer                   *observer.ClusterObserver
	scaleUpTracker             *scaleup.Tracker
	healthEvaluator            *health.Evaluator
	cloudProvider              cloudprovider.CloudProvider
	sizeChecker                *sizecheck.Checker
	candidatesForScaleDown     map[string][]string
	lastStatus                 *api.ClusterAutoscalerStatus
	lastScaleDownUpdateTime    time.Time
	logRecorder                *utils.LogEventRecorder
	nodeGroupConfigProcessor   nodegroupconfig.NodeGroupConfigProcessor
	asyncNodeGroupStateChecker asyncnodegroups.AsyncNodeGroupStateChecker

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

	return &ClusterStateRegistry{
		observer:                   clusterObserver,
		scaleUpTracker:             scaleUpTracker,
		healthEvaluator:            healthEvaluator,
		cloudProvider:              cloudProvider,
		sizeChecker:                sizeChecker,
		candidatesForScaleDown:     make(map[string][]string),
		lastStatus:                 utils.EmptyClusterAutoscalerStatus(),
		logRecorder:                logRecorder,
		scaleUpFailures:            registryOpts.scaleUpFailures,
		nodeGroupConfigProcessor:   nodeGroupConfigProcessor,
		asyncNodeGroupStateChecker: registryOpts.asyncNodeGroupStateChecker,
		scaleStateNotifier:         registryOpts.scaleStateNotifier,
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
// TODO(BigDarkClown): remove this method entirely, it is a redundant wrapper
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

	metrics.UpdateNodeGroupsCount(obs.AutoscaledNodeGroupsCount, obs.AutoprovisionedNodeGroupsCount)
	metrics.UpdateNodeGroupTargetSize(obs.AllTargetSizes())

	csr.healthEvaluator.RemoveStaleBackoffData(currentTime)
	reconcileRes := csr.scaleUpTracker.Reconcile(ctx, obs, currentTime)
	csr.scaleUpTracker.ExecuteReverts(ctx, reconcileRes)

	csr.sizeChecker.Update(ctx, obs, currentTime)

	// Notify outside the ClusterStateRegistry lock, because observers may take their own locks.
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
	logger := klog.FromContext(ctx)
	result := make(map[string][]string)
	for _, node := range nodes {
		group, err := csr.cloudProvider.NodeGroupForNode(ctx, node.Node)
		if err != nil {
			logger.Info("Failed to get node group for node", "nodeName", node.Node.Name, "err", err)
			continue
		}
		if group == nil {
			continue
		}
		result[group.Id()] = append(result[group.Id()], node.Node.Name)
	}
	csr.candidatesForScaleDown = result
	csr.lastScaleDownUpdateTime = now
}

// GetStatus returns ClusterAutoscalerStatus with the current cluster autoscaler status.
func (csr *ClusterStateRegistry) GetStatus(ctx context.Context, now time.Time) *api.ClusterAutoscalerStatus {
	obs := csr.latestObservation()
	result := &api.ClusterAutoscalerStatus{
		AutoscalerStatus: api.ClusterAutoscalerRunning,
		NodeGroups:       make([]api.NodeGroupStatus, 0),
	}
	nodeGroupsLastStatus := make(map[string]api.NodeGroupStatus)
	for _, nodeGroup := range csr.lastStatus.NodeGroups {
		nodeGroupsLastStatus[nodeGroup.Name] = nodeGroup
	}
	for _, nodeGroup := range csr.getRunningNodeGroups(ctx) {
		nodeGroupStatus := api.NodeGroupStatus{
			Name: nodeGroup.Id(),
		}
		var readiness Readiness
		var targetSize int
		if obs != nil {
			readiness = obs.PerNodeGroupReadiness[nodeGroup.Id()]
			targetSize = obs.TargetSizes[nodeGroup.Id()]
		}

		nodeGroupLastStatus := nodeGroupsLastStatus[nodeGroup.Id()]

		// Health.
		nodeGroupStatus.Health = buildHealthStatusNodeGroup(
			csr.healthEvaluator.IsNodeGroupHealthy(ctx, obs, nodeGroup.Id()), readiness, targetSize, nodeGroup.MinSize(ctx), nodeGroup.MaxSize(ctx), nodeGroupLastStatus.Health)

		// Scale up.
		nodeGroupStatus.ScaleUp = csr.buildScaleUpStatusNodeGroup(ctx, obs, nodeGroup,
			readiness, now, nodeGroupLastStatus.ScaleUp)

		// Scale down.
		nodeGroupStatus.ScaleDown = buildScaleDownStatusNodeGroup(
			csr.candidatesForScaleDown[nodeGroup.Id()], csr.lastScaleDownUpdateTime, nodeGroupLastStatus.ScaleDown)

		result.NodeGroups = append(result.NodeGroups, nodeGroupStatus)
	}
	var totalReadiness Readiness
	if obs != nil {
		totalReadiness = obs.TotalReadiness
	}
	result.ClusterWide.Health =
		buildHealthStatusClusterwide(csr.healthEvaluator.IsClusterHealthy(obs), totalReadiness, csr.lastStatus.ClusterWide.Health)
	result.ClusterWide.ScaleUp =
		buildScaleUpStatusClusterwide(result.NodeGroups, totalReadiness, csr.lastStatus.ClusterWide.ScaleUp)
	result.ClusterWide.ScaleDown =
		buildScaleDownStatusClusterwide(csr.candidatesForScaleDown, csr.lastScaleDownUpdateTime, csr.lastStatus.ClusterWide.ScaleDown)

	csr.lastStatus = result
	return result
}

// GetClusterReadiness returns current readiness stats of cluster
func (csr *ClusterStateRegistry) GetClusterReadiness() Readiness {
	obs := csr.latestObservation()
	if obs == nil {
		return Readiness{}
	}
	return obs.TotalReadiness
}

func buildNodeCount(readiness Readiness) api.NodeCount {
	return api.NodeCount{
		Registered: api.RegisteredNodeCount{
			Total:        len(readiness.Registered),
			Ready:        len(readiness.Ready),
			NotStarted:   len(readiness.NotStarted),
			Suspended:    len(readiness.Suspended),
			BeingDeleted: len(readiness.Deleted),
			Unready: api.RegisteredUnreadyNodeCount{
				Total:           len(readiness.Unready),
				ResourceUnready: len(readiness.ResourceUnready),
			},
		},
		LongUnregistered: len(readiness.LongUnregistered),
		Unregistered:     len(readiness.Unregistered),
	}
}

func buildHealthStatusNodeGroup(isHealthy bool, readiness Readiness, targetSize, minSize, maxSize int, lastStatus api.NodeGroupHealthCondition) api.NodeGroupHealthCondition {
	condition := api.NodeGroupHealthCondition{
		NodeCounts:          buildNodeCount(readiness),
		CloudProviderTarget: targetSize,
		MinSize:             minSize,
		MaxSize:             maxSize,
		LastProbeTime:       metav1.Time{Time: readiness.Time},
	}
	if isHealthy {
		condition.Status = api.ClusterAutoscalerHealthy
	} else {
		condition.Status = api.ClusterAutoscalerUnhealthy
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

func (csr *ClusterStateRegistry) buildScaleUpStatusNodeGroup(ctx context.Context, obs *observer.Observation, nodeGroup cloudprovider.NodeGroup, readiness Readiness, now time.Time, lastStatus api.NodeGroupScaleUpCondition) api.NodeGroupScaleUpCondition {
	isScaleUpInProgress := csr.scaleUpTracker.IsScalingUp(ctx, obs, nodeGroup.Id())
	scaleUpSafety := csr.healthEvaluator.NodeGroupScaleUpSafety(ctx, obs, nodeGroup, now)
	condition := api.NodeGroupScaleUpCondition{
		LastProbeTime: metav1.Time{Time: readiness.Time},
	}
	if isScaleUpInProgress {
		condition.Status = api.ClusterAutoscalerInProgress
	} else if !scaleUpSafety.Healthy {
		condition.Status = api.ClusterAutoscalerUnhealthy
	} else if !scaleUpSafety.SafeToScale {
		condition.Status = api.ClusterAutoscalerBackoff
		condition.BackoffInfo = api.BackoffInfo{
			ErrorCode:    scaleUpSafety.BackoffStatus.ErrorInfo.ErrorCode,
			ErrorMessage: truncateIfExceedMaxLength(scaleUpSafety.BackoffStatus.ErrorInfo.ErrorMessage, maxErrorMessageSize),
		}
	} else {
		condition.Status = api.ClusterAutoscalerNoActivity
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

func buildScaleDownStatusNodeGroup(candidates []string, lastProbed time.Time, lastStatus api.ScaleDownCondition) api.ScaleDownCondition {
	condition := api.ScaleDownCondition{
		Candidates:    len(candidates),
		LastProbeTime: metav1.Time{Time: lastProbed},
	}
	if len(candidates) > 0 {
		condition.Status = api.ClusterAutoscalerCandidatesPresent
	} else {
		condition.Status = api.ClusterAutoscalerNoCandidates
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

func buildHealthStatusClusterwide(isHealthy bool, readiness Readiness, lastStatus api.ClusterHealthCondition) api.ClusterHealthCondition {
	condition := api.ClusterHealthCondition{
		NodeCounts:    buildNodeCount(readiness),
		LastProbeTime: metav1.Time{Time: readiness.Time},
	}
	if isHealthy {
		condition.Status = api.ClusterAutoscalerHealthy
	} else {
		condition.Status = api.ClusterAutoscalerUnhealthy
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

func buildScaleUpStatusClusterwide(nodeGroupsStatuses []api.NodeGroupStatus, readiness Readiness, lastStatus api.ClusterScaleUpCondition) api.ClusterScaleUpCondition {
	isScaleUpInProgress := false
	for _, nodeGroupStatus := range nodeGroupsStatuses {
		if nodeGroupStatus.ScaleUp.Status == api.ClusterAutoscalerInProgress {
			isScaleUpInProgress = true
			break
		}
	}
	condition := api.ClusterScaleUpCondition{
		LastProbeTime: metav1.Time{Time: readiness.Time},
	}
	if isScaleUpInProgress {
		condition.Status = api.ClusterAutoscalerInProgress
	} else {
		condition.Status = api.ClusterAutoscalerNoActivity
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

func buildScaleDownStatusClusterwide(candidates map[string][]string, lastProbed time.Time, lastStatus api.ScaleDownCondition) api.ScaleDownCondition {
	totalCandidates := 0
	for _, val := range candidates {
		totalCandidates += len(val)
	}
	condition := api.ScaleDownCondition{
		Candidates:    totalCandidates,
		LastProbeTime: metav1.Time{Time: lastProbed},
	}
	if totalCandidates > 0 {
		condition.Status = api.ClusterAutoscalerCandidatesPresent
	} else {
		condition.Status = api.ClusterAutoscalerNoCandidates
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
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
	logger := klog.FromContext(ctx)
	csr.Lock()
	defer csr.Unlock()

	obs := csr.latestObservation()
	upcomingCounts = map[string]int{}
	registeredNodeNames = map[string][]string{}
	for _, nodeGroup := range csr.cloudProvider.NodeGroups(ctx) {
		id := nodeGroup.Id()
		if csr.asyncNodeGroupStateChecker.IsUpcoming(nodeGroup) {
			size, err := nodeGroup.TargetSize(ctx)
			if size >= 0 || err != nil {
				upcomingCounts[id] = size
			}
			continue
		}
		var readiness Readiness
		var targetSize int
		if obs != nil {
			readiness = obs.PerNodeGroupReadiness[id]
			targetSize = obs.TargetSizes[id]
		}
		newNodes := observer.CalculateUpcomingNodes(readiness, targetSize)
		if newNodes <= 0 {
			// Negative value is unlikely but theoretically possible.
			continue
		}
		// Upcoming nodes are split into two categories:
		//  - backed: nodes that are known to exist, i.e. registered with k8s but not started yet (NotStarted), or
		//    instances that came up on the cloud provider side without errors but haven't registered yet (Unregistered).
		//  - unbacked: the remaining delta between the target size and the existing nodes, not backed by any instance.
		// Backed nodes are always counted as upcoming. They are real nodes that are expected to become ready soon, and
		// they need to be counted regardless of in-memory state (scale-up requests and backoff are lost on restart).
		// Otherwise, a CA restart during node startup would trigger a duplicate scale-up, and expose NotStarted nodes
		// to scale-down.
		backedNodes := min(len(readiness.NotStarted)+len(readiness.Unregistered), newNodes)
		upcoming := backedNodes
		// Don't count the unbacked delta for node groups that have no active scale-up request (the request was removed
		// after instance creation failure or timeout) or are backed off. Otherwise, fake upcoming nodes injected into
		// the cluster snapshot will make unschedulable pods appear schedulable, preventing ScaleUp from ever being
		// called and considering alternative node groups.
		if unbackedNodes := newNodes - backedNodes; unbackedNodes > 0 {
			if !csr.scaleUpTracker.HasStarted(id) {
				logger.V(4).Info("Skipping unbacked upcoming nodes for node group: no active scale-up request", "nodeCount", unbackedNodes, "backedNodeCount", backedNodes, "nodeGroupId", id)
			} else if backoffStatus := csr.BackoffStatusForNodeGroup(ctx, nodeGroup, time.Now()); backoffStatus.IsBackedOff {
				logger.V(4).Info("Skipping unbacked upcoming nodes for backed-off node group", "nodeCount", unbackedNodes, "backedNodeCount", backedNodes, "nodeGroupId", id, "errorMessage", backoffStatus.ErrorInfo.ErrorMessage)
			} else {
				upcoming = newNodes
			}
		}
		if upcoming <= 0 {
			continue
		}
		upcomingCounts[id] = upcoming
		// newNodes should include instances that have registered with k8s but aren't ready yet, instances that came up on the cloud provider side
		// but haven't registered with k8s yet, and instances that haven't even come up on the cloud provider side yet (but are reflected in the target
		// size). The first category is categorized as NotStarted in readiness, the other two aren't registered with k8s, so they shouldn't be
		// included.
		registeredNodeNames[id] = readiness.NotStarted
	}
	return upcomingCounts, registeredNodeNames
}

// getRunningNodeGroups returns running node groups, filters out upcoming ones.
func (csr *ClusterStateRegistry) getRunningNodeGroups(ctx context.Context) []cloudprovider.NodeGroup {
	nodeGroups := csr.cloudProvider.NodeGroups(ctx)
	result := make([]cloudprovider.NodeGroup, 0, len(nodeGroups))
	for _, nodeGroup := range nodeGroups {
		if !csr.asyncNodeGroupStateChecker.IsUpcoming(nodeGroup) {
			result = append(result, nodeGroup)
		}
	}
	return result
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

func truncateIfExceedMaxLength(s string, maxLength int) string {
	if len(s) <= maxLength {
		return s
	}
	untrancatedLen := maxLength - len(messageTrancated)
	if untrancatedLen < 0 {
		return s[:maxLength]
	}
	return s[:untrancatedLen] + messageTrancated
}
