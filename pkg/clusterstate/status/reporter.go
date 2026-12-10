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

package status

import (
	"context"
	"sync"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/api"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/health"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleup"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	klog "k8s.io/klog/v2"
)

const (
	// maxErrorMessageSize is the maximum size of error messages displayed in config map as the max size of configmap is 1MB.
	maxErrorMessageSize = 500
	// messageTruncated is displayed at the end of a truncated message.
	messageTruncated = "<truncated>"
)

// Config holds dependencies for constructing a Reporter.
type Config struct {
	CloudProvider   cloudprovider.CloudProvider
	ScaleUpTracker  *scaleup.Tracker
	HealthEvaluator *health.Evaluator
}

// Reporter builds ClusterAutoscalerStatus snapshots, tracks scale-down candidates,
// and emits cluster state Prometheus metrics.
type Reporter struct {
	cloudProvider   cloudprovider.CloudProvider
	scaleUpTracker  *scaleup.Tracker
	healthEvaluator *health.Evaluator

	// mu guards ONLY the in-memory status history and scale-down candidates below.
	// Cloud provider RPCs and calls into other components must never happen under mu.
	mu                      sync.Mutex
	lastClusterWide         api.ClusterWideStatus
	lastNodeGroups          map[string]api.NodeGroupStatus
	hasLastStatus           bool
	candidatesForScaleDown  map[string][]string
	lastScaleDownUpdateTime time.Time
}

// NewReporter creates a new Reporter with the given configuration.
func NewReporter(cfg Config) *Reporter {
	return &Reporter{
		cloudProvider:          cfg.CloudProvider,
		scaleUpTracker:         cfg.ScaleUpTracker,
		healthEvaluator:        cfg.HealthEvaluator,
		lastNodeGroups:         make(map[string]api.NodeGroupStatus),
		candidatesForScaleDown: make(map[string][]string),
	}
}

// UpdateScaleDownCandidates updates the tracked scale-down candidates grouped by node group ID.
// Cloud provider NodeGroupForNode lookups run completely unlocked.
func (r *Reporter) UpdateScaleDownCandidates(ctx context.Context, nodes []*scaledown.UnneededNode, now time.Time) {
	logger := klog.FromContext(ctx)
	result := make(map[string][]string)
	if r.cloudProvider != nil {
		for _, node := range nodes {
			if node == nil || node.Node == nil {
				continue
			}
			group, err := r.cloudProvider.NodeGroupForNode(ctx, node.Node)
			if err != nil {
				logger.Info("Failed to get node group for node", "nodeName", node.Node.Name, "err", err)
				continue
			}
			if group == nil {
				continue
			}
			result[group.Id()] = append(result[group.Id()], node.Node.Name)
		}
	}

	r.mu.Lock()
	r.candidatesForScaleDown = result
	r.lastScaleDownUpdateTime = now
	r.mu.Unlock()
}

type precomputedNodeGroup struct {
	id            string
	readiness     observer.Readiness
	targetSize    int
	minSize       int
	maxSize       int
	isHealthy     bool
	isScalingUp   bool
	scaleUpSafety health.NodeGroupScalingSafety
}

// BuildStatus builds a ClusterAutoscalerStatus snapshot from obs and the latest tracked scale-down candidates.
// All cloud provider calls and queries to HealthEvaluator and ScaleUpTracker execute outside the internal lock.
// Returned slices are never retained internally, so callers (e.g., WriteStatusConfigMap) may safely sort or mutate
// the returned status without racing against subsequent BuildStatus calls.
func (r *Reporter) BuildStatus(ctx context.Context, obs *observer.Observation, now time.Time) *api.ClusterAutoscalerStatus {
	clusterHealthy := true
	if r.healthEvaluator != nil {
		clusterHealthy = r.healthEvaluator.IsClusterHealthy(obs)
	}

	var totalReadiness observer.Readiness
	var precomputed []precomputedNodeGroup
	if obs != nil {
		totalReadiness = obs.TotalReadiness
		precomputed = make([]precomputedNodeGroup, 0, len(obs.RunningNodeGroups))
		for _, ng := range obs.RunningNodeGroups {
			if ng == nil {
				continue
			}
			id := ng.Id()
			isHealthy := true
			scaleUpSafety := health.NodeGroupScalingSafety{
				Healthy:     true,
				SafeToScale: true,
			}
			if r.healthEvaluator != nil {
				scaleUpSafety = r.healthEvaluator.NodeGroupScaleUpSafety(ctx, obs, ng, now)
				isHealthy = scaleUpSafety.Healthy
			}
			var isScalingUp bool
			if r.scaleUpTracker != nil {
				isScalingUp = r.scaleUpTracker.IsScalingUp(ctx, obs, id)
			}
			precomputed = append(precomputed, precomputedNodeGroup{
				id:            id,
				readiness:     obs.PerNodeGroupReadiness[id],
				targetSize:    obs.TargetSizes[id],
				minSize:       ng.MinSize(ctx),
				maxSize:       ng.MaxSize(ctx),
				isHealthy:     isHealthy,
				isScalingUp:   isScalingUp,
				scaleUpSafety: scaleUpSafety,
			})
		}
	}

	result := &api.ClusterAutoscalerStatus{
		AutoscalerStatus: api.ClusterAutoscalerRunning,
		NodeGroups:       make([]api.NodeGroupStatus, 0, len(precomputed)),
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	var lastClusterWide api.ClusterWideStatus
	if r.hasLastStatus {
		lastClusterWide = r.lastClusterWide
	}

	nextNodeGroups := make(map[string]api.NodeGroupStatus, len(precomputed))
	for _, ng := range precomputed {
		var lastNG api.NodeGroupStatus
		if r.hasLastStatus {
			lastNG = r.lastNodeGroups[ng.id]
		}

		ngStatus := api.NodeGroupStatus{
			Name: ng.id,
			Health: buildHealthStatusNodeGroup(
				ng.isHealthy, ng.readiness, ng.targetSize, ng.minSize, ng.maxSize, lastNG.Health,
			),
			ScaleUp: buildScaleUpStatusNodeGroup(
				ng.isScalingUp, ng.scaleUpSafety, ng.readiness, lastNG.ScaleUp,
			),
			ScaleDown: buildScaleDownStatusNodeGroup(
				r.candidatesForScaleDown[ng.id], r.lastScaleDownUpdateTime, lastNG.ScaleDown,
			),
		}
		result.NodeGroups = append(result.NodeGroups, ngStatus)
		nextNodeGroups[ng.id] = ngStatus
	}

	result.ClusterWide.Health = buildHealthStatusClusterwide(clusterHealthy, totalReadiness, lastClusterWide.Health)
	result.ClusterWide.ScaleUp = buildScaleUpStatusClusterwide(result.NodeGroups, totalReadiness, lastClusterWide.ScaleUp)
	result.ClusterWide.ScaleDown = buildScaleDownStatusClusterwide(r.candidatesForScaleDown, r.lastScaleDownUpdateTime, lastClusterWide.ScaleDown)

	r.lastClusterWide = result.ClusterWide
	r.lastNodeGroups = nextNodeGroups
	r.hasLastStatus = true

	return result
}

// EmitMetrics updates cluster-state Prometheus metrics from obs.
// If obs is nil, EmitMetrics is a no-op.
func (r *Reporter) EmitMetrics(obs *observer.Observation) {
	if obs == nil {
		return
	}
	metrics.UpdateNodeGroupsCount(obs.AutoscaledNodeGroupsCount, obs.AutoprovisionedNodeGroupsCount)
	metrics.UpdateNodeGroupTargetSize(obs.AllTargetSizes())

	clusterHealthy := true
	if r.healthEvaluator != nil {
		clusterHealthy = r.healthEvaluator.IsClusterHealthy(obs)
	}
	metrics.UpdateClusterSafeToAutoscale(clusterHealthy)

	readiness := obs.TotalReadiness
	metrics.UpdateNodesCount(
		len(readiness.Ready),
		len(readiness.Unready),
		len(readiness.NotStarted),
		len(readiness.Suspended),
		len(readiness.LongUnregistered),
		len(readiness.Unregistered),
	)

	for nodeGroupID, ngReadiness := range obs.PerNodeGroupReadiness {
		metrics.UpdateNodesCountPerNodeGroup(
			len(ngReadiness.Ready),
			len(ngReadiness.Unready),
			len(ngReadiness.NotStarted),
			len(ngReadiness.Suspended),
			len(ngReadiness.LongUnregistered),
			len(ngReadiness.Unregistered),
			nodeGroupID,
		)
	}
}

func buildNodeCount(readiness observer.Readiness) api.NodeCount {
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

func buildHealthStatusNodeGroup(isHealthy bool, readiness observer.Readiness, targetSize, minSize, maxSize int, lastStatus api.NodeGroupHealthCondition) api.NodeGroupHealthCondition {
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

func buildScaleUpStatusNodeGroup(isScaleUpInProgress bool, scaleUpSafety health.NodeGroupScalingSafety, readiness observer.Readiness, lastStatus api.NodeGroupScaleUpCondition) api.NodeGroupScaleUpCondition {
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

func buildHealthStatusClusterwide(isHealthy bool, readiness observer.Readiness, lastStatus api.ClusterHealthCondition) api.ClusterHealthCondition {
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

func buildScaleUpStatusClusterwide(nodeGroupsStatuses []api.NodeGroupStatus, readiness observer.Readiness, lastStatus api.ClusterScaleUpCondition) api.ClusterScaleUpCondition {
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

func truncateIfExceedMaxLength(s string, maxLength int) string {
	if len(s) <= maxLength {
		return s
	}
	untruncatedLen := maxLength - len(messageTruncated)
	if untruncatedLen < 0 {
		return s[:maxLength]
	}
	return s[:untruncatedLen] + messageTruncated
}
