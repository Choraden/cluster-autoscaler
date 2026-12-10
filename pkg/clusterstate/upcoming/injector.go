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

package upcoming

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/health"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleup"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/annotations"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	klog "k8s.io/klog/v2"
)

// Config holds dependencies for constructing an Injector.
type Config struct {
	CloudProvider              cloudprovider.CloudProvider
	ScaleUpTracker             *scaleup.Tracker
	HealthEvaluator            *health.Evaluator
	AsyncNodeGroupStateChecker asyncnodegroups.AsyncNodeGroupStateChecker
}

// Option configures optional dependencies of Injector.
type Option func(*Config)

// WithAsyncNodeGroupStateChecker sets the checker used to distinguish
// asynchronously-creating (upcoming) node groups from running node groups.
// Passing nil keeps the configured or default no-op checker.
func WithAsyncNodeGroupStateChecker(checker asyncnodegroups.AsyncNodeGroupStateChecker) Option {
	return func(c *Config) {
		if checker != nil {
			c.AsyncNodeGroupStateChecker = checker
		}
	}
}

// InjectRequest holds parameters for Injector.Inject.
type InjectRequest struct {
	// Observation is the current immutable cluster state snapshot.
	Observation *observer.Observation
	// AllNodes is the slice of all registered nodes in the cluster.
	AllNodes []*apiv1.Node
	// TemplateNodeInfos maps node group ID to its sanitized template NodeInfo.
	TemplateNodeInfos map[string]*framework.NodeInfo
	// Now is the current timestamp used for backoff status evaluation.
	Now time.Time
}

// InjectResult holds the outputs of Injector.Inject.
type InjectResult struct {
	// InjectedNodes contains the placeholder nodes added to ClusterSnapshot.
	InjectedNodes []*apiv1.Node
	// FilteredAllNodes contains AllNodes with registered NotStarted upcoming nodes removed.
	FilteredAllNodes []*apiv1.Node
	// RemovedNotStarted contains the names of registered NotStarted upcoming nodes removed
	// from FilteredAllNodes and ClusterSnapshot.
	RemovedNotStarted []string
}

// SalvoInjectRequest holds parameters for Injector.InjectSalvo.
type SalvoInjectRequest struct {
	// SalvoIndex is the 0-based index of the current salvo iteration.
	SalvoIndex int
	// Counts maps node group ID to the number of newly scaled-up nodes to inject in this salvo.
	Counts map[string]int
	// HandledPods are the pods that triggered the latest scale-up and must be scheduled onto
	// the newly injected salvo placeholder nodes.
	HandledPods []*apiv1.Pod
	// TemplateNodeInfos maps node group ID to its sanitized template NodeInfo.
	TemplateNodeInfos map[string]*framework.NodeInfo
	// NodeGroupsByID optionally maps node group ID to NodeGroup to avoid cloud provider RPCs.
	// If nil, falls back to CloudProvider.NodeGroups(ctx).
	NodeGroupsByID map[string]cloudprovider.NodeGroup
}

// Injector calculates upcoming nodes and injects placeholder NodeInfos into ClusterSnapshot.
// All main-loop methods (UpcomingNodes, Inject, InjectSalvo) are lock-free and perform zero
// cloud provider RPCs when supplied with an Observation snapshot (or NodeGroupsByID for salvo).
type Injector struct {
	cloudProvider   cloudprovider.CloudProvider
	scaleUpTracker  *scaleup.Tracker
	healthEvaluator *health.Evaluator
	asyncChecker    asyncnodegroups.AsyncNodeGroupStateChecker
}

// NewInjector creates a new Injector with the given configuration and options.
func NewInjector(cfg Config, opts ...Option) *Injector {
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.AsyncNodeGroupStateChecker == nil {
		cfg.AsyncNodeGroupStateChecker = asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker()
	}
	return &Injector{
		cloudProvider:   cfg.CloudProvider,
		scaleUpTracker:  cfg.ScaleUpTracker,
		healthEvaluator: cfg.HealthEvaluator,
		asyncChecker:    cfg.AsyncNodeGroupStateChecker,
	}
}

// UpcomingNodes returns how many new nodes will be added shortly to the node groups or should
// become ready soon. The function may overestimate the number of nodes. The second return value
// contains the names of upcoming nodes that are already registered in the cluster (NotStarted).
//
// When obs is non-nil, UpcomingNodes performs zero cloud provider RPCs. When obs is nil, it
// falls back to querying CloudProvider.NodeGroups and TargetSize for async upcoming node groups.
func (u *Injector) UpcomingNodes(ctx context.Context, obs *observer.Observation, now time.Time) (upcomingCounts map[string]int, registeredNodeNames map[string][]string) {
	logger := klog.FromContext(ctx)
	upcomingCounts = map[string]int{}
	registeredNodeNames = map[string][]string{}

	if obs == nil {
		if u.cloudProvider == nil {
			return upcomingCounts, registeredNodeNames
		}
		for _, nodeGroup := range u.cloudProvider.NodeGroups(ctx) {
			if u.asyncChecker.IsUpcoming(nodeGroup) {
				size, err := nodeGroup.TargetSize(ctx)
				if size >= 0 || err != nil {
					upcomingCounts[nodeGroup.Id()] = size
				}
			}
		}
		return upcomingCounts, registeredNodeNames
	}

	for id, size := range obs.UpcomingNodeGroupTargets {
		if size >= 0 {
			upcomingCounts[id] = size
		}
	}

	for _, nodeGroup := range obs.RunningNodeGroups {
		if nodeGroup == nil {
			continue
		}
		id := nodeGroup.Id()
		targetSize, ok := obs.TargetSizes[id]
		if !ok {
			continue
		}
		readiness := obs.PerNodeGroupReadiness[id]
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
			if u.scaleUpTracker == nil || !u.scaleUpTracker.HasStarted(id) {
				logger.V(4).Info("Skipping unbacked upcoming nodes for node group: no active scale-up request", "nodeCount", unbackedNodes, "backedNodeCount", backedNodes, "nodeGroupId", id)
			} else if u.healthEvaluator != nil {
				if backoffStatus := u.healthEvaluator.BackoffStatus(ctx, nodeGroup, now); backoffStatus.IsBackedOff {
					logger.V(4).Info("Skipping unbacked upcoming nodes for backed-off node group", "nodeCount", unbackedNodes, "backedNodeCount", backedNodes, "nodeGroupId", id, "errorMessage", backoffStatus.ErrorInfo.ErrorMessage)
				} else {
					upcoming = newNodes
				}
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
		registeredNodeNames[id] = slices.Clone(readiness.NotStarted)
	}

	return upcomingCounts, registeredNodeNames
}

// Inject calculates upcoming nodes, injects sanitized placeholder NodeInfos into snapshot,
// and removes registered NotStarted nodes from both req.AllNodes and snapshot.
func (u *Injector) Inject(ctx context.Context, snapshot clustersnapshot.ClusterSnapshot, req InjectRequest) (InjectResult, error) {
	if snapshot == nil {
		return InjectResult{}, fmt.Errorf("cluster snapshot is nil")
	}
	logger := klog.FromContext(ctx)

	upcomingCounts, registeredUpcoming := u.UpcomingNodes(ctx, req.Observation, req.Now)
	nodeGroups := nodeGroupsFromObservation(req.Observation)
	upcomingNodes, err := u.addUpcomingNodesToSnapshot(ctx, snapshot, upcomingCounts, req.TemplateNodeInfos, nodeGroups, "upcoming-%d")
	if err != nil {
		logger.Error(err, "Failed adding upcoming nodes to cluster snapshot")
		return InjectResult{}, err
	}
	logger.V(4).Info("Upcoming nodes", "nodesCount", len(upcomingNodes))

	var allRegisteredUpcoming []string
	for _, ngRegisteredUpcoming := range registeredUpcoming {
		allRegisteredUpcoming = append(allRegisteredUpcoming, ngRegisteredUpcoming...)
	}
	filteredAllNodes := subtractNodesByName(req.AllNodes, allRegisteredUpcoming)

	// Remove the registered NotStarted nodes from the snapshot as well so that the state is consistent.
	for _, notStartedNodeName := range allRegisteredUpcoming {
		if err := snapshot.RemoveNodeInfo(ctx, notStartedNodeName); err != nil {
			logger.Error(err, "Failed to remove NotStarted node from cluster snapshot", "notStartedNode", notStartedNodeName)

			// ErrNodeNotFound shouldn't happen (so it needs to be logged above if it does), but what we care about here is that the
			// node is not in the snapshot - so we don't have to error out in that case.
			if !errors.Is(err, clustersnapshot.ErrNodeNotFound) {
				return InjectResult{}, err
			}
		}
	}

	return InjectResult{
		InjectedNodes:     upcomingNodes,
		FilteredAllNodes:  filteredAllNodes,
		RemovedNotStarted: allRegisteredUpcoming,
	}, nil
}

// InjectSalvo updates snapshot with placeholder nodes created in the latest scale-up salvo iteration
// and schedules req.HandledPods exclusively onto those newly injected placeholder nodes.
func (u *Injector) InjectSalvo(ctx context.Context, snapshot clustersnapshot.ClusterSnapshot, req SalvoInjectRequest) ([]*apiv1.Node, error) {
	if snapshot == nil {
		return nil, fmt.Errorf("cluster snapshot is nil")
	}
	logger := klog.FromContext(ctx)

	for ngID, count := range req.Counts {
		if count <= 0 {
			return nil, fmt.Errorf("scale up salvo %d contains node group %q with non-positive number of nodes to inject: %d", req.SalvoIndex, ngID, count)
		}
		if tmpl, ok := req.TemplateNodeInfos[ngID]; !ok || tmpl == nil {
			return nil, fmt.Errorf("failed to find template node info for node group %q", ngID)
		}
	}

	suffixFmt := fmt.Sprintf("%%d-salvo-%d", req.SalvoIndex)
	newNodes, err := u.addUpcomingNodesToSnapshot(ctx, snapshot, req.Counts, req.TemplateNodeInfos, req.NodeGroupsByID, suffixFmt)
	if err != nil {
		return nil, fmt.Errorf("failed to get upcoming node infos for salvo %d: %w", req.SalvoIndex, err)
	}

	injectedNodeNames := sets.New[string]()
	for _, n := range newNodes {
		injectedNodeNames.Insert(n.Name)
	}

	for _, pod := range req.HandledPods {
		nodeName, schedErr := snapshot.SchedulePodOnAnyNodeMatching(pod, clustersnapshot.SchedulingOptions{
			IsNodeAcceptable: func(nodeInfo *framework.NodeInfo) bool {
				return injectedNodeNames.Has(nodeInfo.Node().Name)
			},
		})
		if schedErr != nil {
			nodeGroupIDs := make([]string, 0, len(req.Counts))
			for ngID := range req.Counts {
				nodeGroupIDs = append(nodeGroupIDs, ngID)
			}
			slices.Sort(nodeGroupIDs)
			return nil, fmt.Errorf("failed cluster snapshot update: couldn't schedule triggering pod %s on any of the nodes from scaled up node group(s) %v: %v", pod.Name, nodeGroupIDs, schedErr)
		}
		logger.V(5).Info("Updated cluster snapshot: scheduled pod on node", "pod", klog.KObj(pod), "nodeName", nodeName)
	}

	return newNodes, nil
}

func (u *Injector) addUpcomingNodesToSnapshot(
	ctx context.Context,
	snapshot clustersnapshot.ClusterSnapshot,
	upcomingCounts map[string]int,
	templateNodeInfos map[string]*framework.NodeInfo,
	nodeGroups map[string]cloudprovider.NodeGroup,
	suffixFmt string,
) ([]*apiv1.Node, error) {
	logger := klog.FromContext(ctx)
	upcomingNodeInfosPerNg, err := buildUpcomingNodeInfos(ctx, upcomingCounts, templateNodeInfos, suffixFmt)
	if err != nil {
		return nil, err
	}
	if len(upcomingNodeInfosPerNg) == 0 {
		return nil, nil
	}

	if nodeGroups == nil {
		nodeGroups = u.nodeGroupsByID(ctx)
	}

	upcomingNodeGroups := make(map[string]int)
	upcomingNodesFromUpcomingNodeGroups := 0
	var newNodes []*apiv1.Node

	for nodeGroupName, upcomingNodeInfos := range upcomingNodeInfosPerNg {
		nodeGroup := nodeGroups[nodeGroupName]
		if nodeGroup == nil {
			return nil, fmt.Errorf("failed to find node group: %s", nodeGroupName)
		}
		for i, upcomingNodeInfo := range upcomingNodeInfos {
			if err := snapshot.AddNodeInfo(upcomingNodeInfo); err != nil {
				return nil, fmt.Errorf("failed to add upcoming %d/%d node %q from node group %q to cluster snapshot: %w", i+1, len(upcomingNodeInfos), upcomingNodeInfo.Node().Name, nodeGroupName, err)
			}
			newNodes = append(newNodes, upcomingNodeInfo.Node())
		}
		if u.asyncChecker.IsUpcoming(nodeGroup) {
			upcomingNodesFromUpcomingNodeGroups += len(upcomingNodeInfos)
			upcomingNodeGroups[nodeGroup.Id()] += len(upcomingNodeInfos)
		}
	}
	if len(upcomingNodeGroups) > 0 {
		logger.Info("Injecting upcoming node groups upcoming nodes", "nodeGroupsCount", len(upcomingNodeGroups), "nodes", upcomingNodesFromUpcomingNodeGroups, "nodeGroups", upcomingNodeGroups)
	}
	return newNodes, nil
}

func (u *Injector) nodeGroupsByID(ctx context.Context) map[string]cloudprovider.NodeGroup {
	nodeGroups := make(map[string]cloudprovider.NodeGroup)
	if u.cloudProvider == nil {
		return nodeGroups
	}
	for _, nodeGroup := range u.cloudProvider.NodeGroups(ctx) {
		if nodeGroup != nil {
			nodeGroups[nodeGroup.Id()] = nodeGroup
		}
	}
	return nodeGroups
}

func nodeGroupsFromObservation(obs *observer.Observation) map[string]cloudprovider.NodeGroup {
	if obs == nil {
		return nil
	}
	if obs.NodeGroupsByID != nil {
		return obs.NodeGroupsByID
	}
	nodeGroups := make(map[string]cloudprovider.NodeGroup, len(obs.AllNodeGroups)+len(obs.RunningNodeGroups))
	for _, ng := range obs.AllNodeGroups {
		if ng != nil {
			nodeGroups[ng.Id()] = ng
		}
	}
	for _, ng := range obs.RunningNodeGroups {
		if ng != nil {
			nodeGroups[ng.Id()] = ng
		}
	}
	return nodeGroups
}

func buildUpcomingNodeInfos(ctx context.Context, upcomingCounts map[string]int, nodeInfos map[string]*framework.NodeInfo, suffixFmt string) (map[string][]*framework.NodeInfo, error) {
	logger := klog.FromContext(ctx)
	upcomingNodes := make(map[string][]*framework.NodeInfo)
	for nodeGroup, numberOfNodes := range upcomingCounts {
		nodeTemplate, found := nodeInfos[nodeGroup]
		if !found || nodeTemplate == nil {
			logger.Info("Couldn't find template for node group", "nodeGroupId", nodeGroup)
			continue
		}

		var nodes []*framework.NodeInfo
		for i := 0; i < numberOfNodes; i++ {
			// Ensure new nodes have different names because nodeName
			// will be used as a map key. Also deep copy pods (daemonsets &
			// any pods added by cloud provider on template).
			freshNodeInfo, err := simulator.SanitizedNodeInfo(ctx, nodeTemplate, fmt.Sprintf(suffixFmt, i))
			if err != nil {
				return nil, err
			}
			if freshNodeInfo.Node().Annotations == nil {
				freshNodeInfo.Node().Annotations = make(map[string]string)
			}
			freshNodeInfo.Node().Annotations[annotations.NodeUpcomingAnnotation] = "true"

			nodes = append(nodes, freshNodeInfo)
		}
		upcomingNodes[nodeGroup] = nodes
	}
	return upcomingNodes, nil
}

func subtractNodesByName(nodes []*apiv1.Node, namesToRemove []string) []*apiv1.Node {
	var filtered []*apiv1.Node
	removeSet := sets.New(namesToRemove...)
	for _, n := range nodes {
		if removeSet.Has(n.Name) {
			continue
		}
		filtered = append(filtered, n)
	}
	return filtered
}
