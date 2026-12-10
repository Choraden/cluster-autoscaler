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

package health

import (
	"context"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleup"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"

	klog "k8s.io/klog/v2"
)

// Config contains cluster and node group health thresholds.
type Config struct {
	// Maximum percentage of unready nodes in total, if the number of unready nodes is higher than OkTotalUnreadyCount.
	MaxTotalUnreadyPercentage float64
	// Minimum number of nodes that must be unready for MaxTotalUnreadyPercentage to apply.
	// This is to ensure that in very small clusters (e.g. 2 nodes) a single node's failure doesn't disable autoscaling.
	OkTotalUnreadyCount int
}

// NodeGroupScalingSafety contains information about the safety of the node group to scale up/down.
type NodeGroupScalingSafety struct {
	SafeToScale   bool
	Healthy       bool
	BackoffStatus backoff.Status
}

// TemplateNodeInfoRegistry is an interface for getting template node infos.
type TemplateNodeInfoRegistry interface {
	GetNodeInfo(id string) (*framework.NodeInfo, bool)
}

// EvaluatorConfig holds dependencies and configuration for constructing an Evaluator.
type EvaluatorConfig struct {
	Config                   Config
	ScaleUpTracker           *scaleup.Tracker
	Backoff                  backoff.Backoff
	TemplateNodeInfoRegistry TemplateNodeInfoRegistry
}

// Evaluator evaluates cluster and node group health and manages node group scale-up backoff.
// Evaluator is stateless and lock-free: all queries operate on immutable Observation snapshots
// and thread-safe collaborators.
type Evaluator struct {
	config                   Config
	scaleUpTracker           *scaleup.Tracker
	backoff                  backoff.Backoff
	templateNodeInfoRegistry TemplateNodeInfoRegistry
}

// NewEvaluator creates a new Evaluator with the given configuration.
func NewEvaluator(cfg EvaluatorConfig) *Evaluator {
	return &Evaluator{
		config:                   cfg.Config,
		scaleUpTracker:           cfg.ScaleUpTracker,
		backoff:                  cfg.Backoff,
		templateNodeInfoRegistry: cfg.TemplateNodeInfoRegistry,
	}
}

// acceptableRange computes the acceptable node count bounds for nodeGroupID on demand
// from obs and active scale-up requests.
func (e *Evaluator) acceptableRange(obs *observer.Observation, nodeGroupID string) (minNodes, currentTarget int, found bool) {
	if obs == nil || obs.UnknownTargetSizes[nodeGroupID] {
		return 0, 0, false
	}

	targetSize, hasTarget := obs.TargetSizes[nodeGroupID]
	activeIncrease := 0
	hasRequest := false
	if e.scaleUpTracker != nil {
		activeIncrease = e.scaleUpTracker.ActiveIncrease(nodeGroupID)
		hasRequest = activeIncrease > 0
	}
	if !hasTarget && !hasRequest {
		return 0, 0, false
	}
	if !hasTarget {
		return -activeIncrease, 0, true
	}

	readiness := obs.PerNodeGroupReadiness[nodeGroupID]
	return targetSize - len(readiness.LongUnregistered) - activeIncrease, targetSize, true
}

// IsClusterHealthy returns true if the cluster health in obs is within the acceptable limits.
func (e *Evaluator) IsClusterHealthy(obs *observer.Observation) bool {
	if obs == nil {
		return true
	}

	totalUnready := len(obs.TotalReadiness.Unready)
	if totalUnready > e.config.OkTotalUnreadyCount &&
		float64(totalUnready) > e.config.MaxTotalUnreadyPercentage/100.0*float64(obs.TotalNodes) {
		return false
	}

	return true
}

// IsNodeGroupHealthy returns true if the node group health in obs is within the acceptable limits.
func (e *Evaluator) IsNodeGroupHealthy(ctx context.Context, obs *observer.Observation, nodeGroupID string) bool {
	logger := klog.FromContext(ctx)
	minNodes, currentTarget, found := e.acceptableRange(obs, nodeGroupID)
	if !found {
		logger.V(5).Info("Failed to find acceptable ranges", "nodeGroupName", nodeGroupID)
		return false
	}

	readiness, found := obs.PerNodeGroupReadiness[nodeGroupID]
	if !found {
		// No nodes but target == 0 or just scaling up.
		if currentTarget == 0 || (minNodes == 0 && currentTarget > 0) {
			return true
		}
		logger.V(5).Info("Failed to find readiness information", "nodeGroupName", nodeGroupID)
		return false
	}

	unjustifiedUnready := max(0, minNodes-len(readiness.Ready)-len(readiness.Suspended))
	if unjustifiedUnready > e.config.OkTotalUnreadyCount &&
		float64(unjustifiedUnready) > e.config.MaxTotalUnreadyPercentage/100.0*
			float64(len(readiness.Ready)+len(readiness.Unready)+len(readiness.NotStarted)+len(readiness.Suspended)) {
		return false
	}

	return true
}

// IsNodeGroupRegistered returns true if the node group is registered in obs (has a known target size
// or an active scale-up request with non-unknown target size).
func (e *Evaluator) IsNodeGroupRegistered(obs *observer.Observation, nodeGroupID string) bool {
	_, _, found := e.acceptableRange(obs, nodeGroupID)
	return found
}

// BackoffStatus queries the backoff status of the node group at now.
func (e *Evaluator) BackoffStatus(ctx context.Context, nodeGroup cloudprovider.NodeGroup, now time.Time) backoff.Status {
	if nodeGroup == nil || e.backoff == nil || e.templateNodeInfoRegistry == nil {
		return backoff.Status{IsBackedOff: false}
	}
	logger := klog.FromContext(ctx)
	nodeGroupInfo, found := e.templateNodeInfoRegistry.GetNodeInfo(nodeGroup.Id())
	if !found {
		logger.Error(nil, "Cannot get backoff status for node group: failed to get template node info", "nodeGroupId", nodeGroup.Id())
		return backoff.Status{IsBackedOff: false}
	}
	return e.backoff.BackoffStatus(nodeGroup, nodeGroupInfo, now)
}

// NodeGroupScaleUpSafety returns information about whether the node group is safe to scale up at now.
func (e *Evaluator) NodeGroupScaleUpSafety(ctx context.Context, obs *observer.Observation, nodeGroup cloudprovider.NodeGroup, now time.Time) NodeGroupScalingSafety {
	if nodeGroup == nil {
		return NodeGroupScalingSafety{}
	}
	isHealthy := e.IsNodeGroupHealthy(ctx, obs, nodeGroup.Id())
	backoffStatus := e.BackoffStatus(ctx, nodeGroup, now)
	return NodeGroupScalingSafety{
		SafeToScale:   isHealthy && !backoffStatus.IsBackedOff,
		Healthy:       isHealthy,
		BackoffStatus: backoffStatus,
	}
}

// BackoffNodeGroup disables scale-up for the given node group based on errorInfo at currentTime.
func (e *Evaluator) BackoffNodeGroup(ctx context.Context, nodeGroup cloudprovider.NodeGroup, errorInfo cloudprovider.InstanceErrorInfo, currentTime time.Time) {
	if nodeGroup == nil || e.backoff == nil || e.templateNodeInfoRegistry == nil {
		return
	}
	logger := klog.FromContext(ctx)
	nodeGroupInfo, found := e.templateNodeInfoRegistry.GetNodeInfo(nodeGroup.Id())
	if !found {
		logger.Error(nil, "Cannot backoff node group: failed to get template node info", "nodeGroupId", nodeGroup.Id())
		return
	}
	backoffUntil := e.backoff.Backoff(nodeGroup, nodeGroupInfo, errorInfo, currentTime)
	logger.Info("Disabling scale-up for node group", "nodeGroupId", nodeGroup.Id(), "backoffUntil", backoffUntil, "errorClass", errorInfo.ErrorClass, "errorCode", errorInfo.ErrorCode)
}

// RemoveStaleBackoffData removes stale backoff entries at currentTime.
func (e *Evaluator) RemoveStaleBackoffData(currentTime time.Time) {
	if e.backoff == nil {
		return
	}
	e.backoff.RemoveStaleBackoffData(currentTime)
}
