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

// Package observer provides types and helpers for read-only observation of
// Kubernetes and cloud provider cluster state.
package observer

import (
	"slices"
	"time"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
)

const (
	// MaxNodeStartupTime is the maximum time from the moment the node is registered to the time the node is ready.
	MaxNodeStartupTime = 15 * time.Minute
)

// Readiness contains readiness information about a group of nodes.
type Readiness struct {
	// Names of ready nodes.
	Ready []string
	// Names of unready nodes that broke down after they started.
	Unready []string
	// Names of nodes that are being currently deleted. They exist in K8S but
	// are not included in NodeGroup.TargetSize().
	Deleted []string
	// Names of nodes that are not yet fully started.
	NotStarted []string
	// Names of suspended nodes, identified by node condition "Suspended=True".
	Suspended []string
	// Names of all registered nodes in the group (ready/unready/deleted/etc).
	Registered []string
	// Names of nodes that failed to register within a reasonable limit.
	LongUnregistered []string
	// Names of nodes that haven't yet registered.
	Unregistered []string
	// Time when the readiness was measured.
	Time time.Time
	// Names of nodes that are Unready due to missing resources.
	// This field is only used for exposing information externally and
	// doesn't influence CA behavior.
	ResourceUnready []string
}

// Clone returns a copy of Readiness with all slice fields cloned so callers can
// safely mutate the returned slices.
func (r Readiness) Clone() Readiness {
	r.Ready = slices.Clone(r.Ready)
	r.Unready = slices.Clone(r.Unready)
	r.Deleted = slices.Clone(r.Deleted)
	r.NotStarted = slices.Clone(r.NotStarted)
	r.Suspended = slices.Clone(r.Suspended)
	r.Registered = slices.Clone(r.Registered)
	r.LongUnregistered = slices.Clone(r.LongUnregistered)
	r.Unregistered = slices.Clone(r.Unregistered)
	r.ResourceUnready = slices.Clone(r.ResourceUnready)
	return r
}

// UnregisteredNode contains information about nodes that are present on the cluster provider side
// but failed to register in Kubernetes.
type UnregisteredNode struct {
	// Node is a dummy node with Name, ProviderID, and FakeNodeReasonAnnotation populated.
	Node *apiv1.Node
	// UnregisteredSince is the time when the node was first spotted.
	UnregisteredSince time.Time
}

// Observation is an immutable snapshot of cloud provider state captured by ClusterObserver.
// Each call produces a fresh Observation with a strictly increasing Sequence number
// containing all data collected during that call.
// Callers must treat all maps, slices, and pointed-to objects inside Observation as read-only.
type Observation struct {
	// Sequence is a monotonically increasing counter assigned at the start of the
	// observation call (starting at 1). Consumers can compare Sequence values to
	// order observations and detect out-of-order results.
	Sequence uint64
	// RunningNodeGroups contains non-upcoming node groups returned by the cloud provider,
	// including groups whose TargetSize call failed.
	RunningNodeGroups []cloudprovider.NodeGroup
	// UpcomingNodeGroupIDs contains IDs of async upcoming node groups returned by the
	// cloud provider, including groups whose TargetSize call failed.
	UpcomingNodeGroupIDs sets.Set[string]
	// TargetSizes maps all observed node group IDs (running and upcoming) to their target size.
	// Node groups whose TargetSize call failed are omitted.
	TargetSizes map[string]int
	// AutoprovisionedNodeGroupIDs contains IDs of running node groups for which
	// Autoprovisioned(ctx) returned true. Nil when not collected (e.g. RefreshTargetSizes).
	AutoprovisionedNodeGroupIDs sets.Set[string]
	// Instances maps running node group ID to a deep copy of its cloud provider instances.
	// Nil when not collected (e.g. RefreshTargetSizes) or when fetching instances failed.
	Instances map[string][]cloudprovider.Instance
}

// FakeNode creates a fake node with Name and ProviderID populated and FakeNodeReasonAnnotation added.
func FakeNode(instance cloudprovider.Instance, reason string) *apiv1.Node {
	return &apiv1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: instance.Id,
			Annotations: map[string]string{
				cloudprovider.FakeNodeReasonAnnotation: reason,
			},
		},
		Spec: apiv1.NodeSpec{
			ProviderID: instance.Id,
		},
	}
}
