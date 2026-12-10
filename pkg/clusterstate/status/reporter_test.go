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
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-base/metrics/legacyregistry"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/api"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/health"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleup"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

type stubProvisionTimeGetter struct {
	d time.Duration
}

func (s stubProvisionTimeGetter) GetMaxNodeProvisionTime(_ context.Context, _ cloudprovider.NodeGroup) (time.Duration, error) {
	return s.d, nil
}

type stubTemplateRegistry struct {
	nodeInfos map[string]*framework.NodeInfo
}

func (s *stubTemplateRegistry) GetNodeInfo(id string) (*framework.NodeInfo, bool) {
	ni, ok := s.nodeInfos[id]
	return ni, ok
}

func newTestBackoff() backoff.Backoff {
	return backoff.NewIdBasedExponentialBackoff(
		5*time.Minute,
		30*time.Minute,
		3*time.Hour,
	)
}

func newTestComponents(t *testing.T, provider cloudprovider.CloudProvider, healthCfg health.Config, tmplIDs ...string) (*scaleup.Tracker, *health.Evaluator, *Reporter) {
	t.Helper()
	tracker := scaleup.NewTracker(scaleup.Config{
		ProvisionTimeGetter: stubProvisionTimeGetter{d: 15 * time.Minute},
	})
	tmpls := make(map[string]*framework.NodeInfo, len(tmplIDs))
	for _, id := range tmplIDs {
		tmpls[id] = framework.NewTestNodeInfo(test.BuildTestNode(id+"-tmpl", 1000, 1000))
	}
	evaluator := health.NewEvaluator(health.EvaluatorConfig{
		Config:                   healthCfg,
		ScaleUpTracker:           tracker,
		Backoff:                  newTestBackoff(),
		TemplateNodeInfoRegistry: &stubTemplateRegistry{nodeInfos: tmpls},
	})
	reporter := NewReporter(Config{
		CloudProvider:   provider,
		ScaleUpTracker:  tracker,
		HealthEvaluator: evaluator,
	})
	return tracker, evaluator, reporter
}

func TestTruncateIfExceedMaxSize(t *testing.T) {
	testCases := []struct {
		name        string
		message     string
		maxSize     int
		wantMessage string
	}{
		{
			name:        "Message doesn't exceed maxSize",
			message:     "Some message",
			maxSize:     len("Some message"),
			wantMessage: "Some message",
		},
		{
			name:        "Message exceeds maxSize",
			message:     "Some long message",
			maxSize:     len("Some long message") - 1,
			wantMessage: "Some <truncated>",
		},
		{
			name:        "Message doesn't exceed maxSize and maxSize is smaller than truncatedMessageSuffix length",
			message:     "msg",
			maxSize:     len("msg"),
			wantMessage: "msg",
		},
		{
			name:        "Message exceeds maxSize and maxSize is smaller than truncatedMessageSuffix length",
			message:     "msg",
			maxSize:     2,
			wantMessage: "ms",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := truncateIfExceedMaxLength(tc.message, tc.maxSize)
			assert.Equal(t, tc.wantMessage, got)
		})
	}
}

func TestBuildStatus_NilObservation(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	_, _, reporter := newTestComponents(t, provider, health.Config{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	})

	now := time.Now().Truncate(time.Second)
	status := reporter.BuildStatus(context.Background(), nil, now)

	require.NotNil(t, status)
	assert.Equal(t, api.ClusterAutoscalerRunning, status.AutoscalerStatus)
	assert.Empty(t, status.NodeGroups)
	assert.Equal(t, api.ClusterAutoscalerHealthy, status.ClusterWide.Health.Status)
	assert.Equal(t, api.NodeCount{}, status.ClusterWide.Health.NodeCounts)
	assert.Equal(t, status.ClusterWide.Health.LastProbeTime, status.ClusterWide.Health.LastTransitionTime)
	assert.Equal(t, api.ClusterAutoscalerNoActivity, status.ClusterWide.ScaleUp.Status)
	assert.Equal(t, status.ClusterWide.ScaleUp.LastProbeTime, status.ClusterWide.ScaleUp.LastTransitionTime)
	assert.Equal(t, api.ClusterAutoscalerNoCandidates, status.ClusterWide.ScaleDown.Status)
	assert.Equal(t, 0, status.ClusterWide.ScaleDown.Candidates)
	assert.Equal(t, status.ClusterWide.ScaleDown.LastProbeTime, status.ClusterWide.ScaleDown.LastTransitionTime)
}

func TestBuildStatus_NilHealthEvaluator(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 2)

	reporter := NewReporter(Config{CloudProvider: provider})
	obs := &observer.Observation{
		Time:              now,
		RunningNodeGroups: []cloudprovider.NodeGroup{provider.GetNodeGroup("ng1")},
		TargetSizes:       map[string]int{"ng1": 2},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng1": {Time: now},
		},
		TotalReadiness: observer.Readiness{Time: now},
	}

	status := reporter.BuildStatus(context.Background(), obs, now)
	assert.Equal(t, api.ClusterAutoscalerHealthy, status.ClusterWide.Health.Status)
	require.Len(t, status.NodeGroups, 1)
	assert.Equal(t, api.ClusterAutoscalerHealthy, status.NodeGroups[0].Health.Status)
	assert.Equal(t, api.ClusterAutoscalerNoActivity, status.NodeGroups[0].ScaleUp.Status)
}

func TestBuildStatus_NodeCountsAndBounds(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 2, 20, 10)
	provider.AddNodeGroup("ng-no-target", 1, 5, 0)

	_, _, reporter := newTestComponents(t, provider, health.Config{
		MaxTotalUnreadyPercentage: 50,
		OkTotalUnreadyCount:       5,
	}, "ng1", "ng-no-target")

	ng1Readiness := observer.Readiness{
		Registered:       []string{"r1", "r2", "u1", "u2", "ns1", "s1", "d1"},
		Ready:            []string{"r1", "r2"},
		Unready:          []string{"u1", "u2"},
		ResourceUnready:  []string{"u2"},
		NotStarted:       []string{"ns1"},
		Suspended:        []string{"s1"},
		Deleted:          []string{"d1"},
		LongUnregistered: []string{"lu1"},
		Unregistered:     []string{"un1", "un2"},
		Time:             now,
	}
	obs := &observer.Observation{
		Time:       now,
		TotalNodes: 7,
		RunningNodeGroups: []cloudprovider.NodeGroup{
			provider.GetNodeGroup("ng1"),
			provider.GetNodeGroup("ng-no-target"),
		},
		TargetSizes: map[string]int{
			"ng1": 10,
			// ng-no-target intentionally omitted to verify 0 target size fallback.
		},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng1": ng1Readiness,
		},
		TotalReadiness: ng1Readiness,
	}

	status := reporter.BuildStatus(context.Background(), obs, now)
	require.Len(t, status.NodeGroups, 2)

	expectedCounts := api.NodeCount{
		Registered: api.RegisteredNodeCount{
			Total:        7,
			Ready:        2,
			NotStarted:   1,
			Suspended:    1,
			BeingDeleted: 1,
			Unready: api.RegisteredUnreadyNodeCount{
				Total:           2,
				ResourceUnready: 1,
			},
		},
		LongUnregistered: 1,
		Unregistered:     2,
	}

	ng1Status := status.NodeGroups[0]
	assert.Equal(t, "ng1", ng1Status.Name)
	assert.Equal(t, expectedCounts, ng1Status.Health.NodeCounts)
	assert.Equal(t, 10, ng1Status.Health.CloudProviderTarget)
	assert.Equal(t, 2, ng1Status.Health.MinSize)
	assert.Equal(t, 20, ng1Status.Health.MaxSize)
	assert.Equal(t, metav1.Time{Time: now}, ng1Status.Health.LastProbeTime)
	assert.Equal(t, metav1.Time{Time: now}, ng1Status.Health.LastTransitionTime)

	ng2Status := status.NodeGroups[1]
	assert.Equal(t, "ng-no-target", ng2Status.Name)
	assert.Equal(t, 0, ng2Status.Health.CloudProviderTarget)
	assert.Equal(t, 1, ng2Status.Health.MinSize)
	assert.Equal(t, 5, ng2Status.Health.MaxSize)

	assert.Equal(t, expectedCounts, status.ClusterWide.Health.NodeCounts)
}

func TestBuildStatus_HealthClusterAndNodeGroups(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng-healthy", 1, 10, 2)
	provider.AddNodeGroup("ng-unhealthy", 1, 10, 5)

	_, _, reporter := newTestComponents(t, provider, health.Config{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}, "ng-healthy", "ng-unhealthy")

	obs := &observer.Observation{
		Time:       now,
		TotalNodes: 4,
		RunningNodeGroups: []cloudprovider.NodeGroup{
			provider.GetNodeGroup("ng-healthy"),
			provider.GetNodeGroup("ng-unhealthy"),
		},
		TargetSizes: map[string]int{
			"ng-healthy":   2,
			"ng-unhealthy": 5,
		},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng-healthy": {
				Registered: []string{"h1", "h2"},
				Ready:      []string{"h1", "h2"},
				Time:       now,
			},
			"ng-unhealthy": {
				Registered: []string{"u1", "u2"},
				Unready:    []string{"u1", "u2"},
				Time:       now,
			},
		},
		TotalReadiness: observer.Readiness{
			Registered: []string{"h1", "h2", "u1", "u2"},
			Ready:      []string{"h1", "h2"},
			Unready:    []string{"u1", "u2"},
			Time:       now,
		},
	}

	status := reporter.BuildStatus(context.Background(), obs, now)
	assert.Equal(t, api.ClusterAutoscalerUnhealthy, status.ClusterWide.Health.Status)
	require.Len(t, status.NodeGroups, 2)
	assert.Equal(t, api.ClusterAutoscalerHealthy, status.NodeGroups[0].Health.Status)
	assert.Equal(t, api.ClusterAutoscalerUnhealthy, status.NodeGroups[1].Health.Status)
}

func TestBuildStatus_ScaleUpPrecedenceAndBackoffTruncation(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng-inprogress", 1, 10, 5)
	provider.AddNodeGroup("ng-inprogress-unhealthy", 1, 10, 10)
	provider.AddNodeGroup("ng-unhealthy-backedoff", 1, 10, 5)
	provider.AddNodeGroup("ng-backoff", 1, 10, 2)
	provider.AddNodeGroup("ng-noactivity", 1, 10, 2)

	tracker, evaluator, reporter := newTestComponents(t, provider, health.Config{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}, "ng-inprogress", "ng-inprogress-unhealthy", "ng-unhealthy-backedoff", "ng-backoff", "ng-noactivity")

	// ng-inprogress: active scale-up AND backed off -> InProgress must take highest precedence.
	tracker.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng-inprogress"), 4, now)
	evaluator.BackoffNodeGroup(context.Background(), provider.GetNodeGroup("ng-inprogress"), cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "QUOTA",
		ErrorMessage: "should not appear because InProgress wins",
	}, now)

	// ng-inprogress-unhealthy: active scale-up AND unhealthy -> InProgress must take precedence over Unhealthy.
	tracker.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng-inprogress-unhealthy"), 2, now)

	// ng-unhealthy-backedoff: not scaling up, unhealthy, AND backed off -> Unhealthy must take precedence over Backoff.
	evaluator.BackoffNodeGroup(context.Background(), provider.GetNodeGroup("ng-unhealthy-backedoff"), cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "STOCKOUT",
		ErrorMessage: "should not appear because Unhealthy wins",
	}, now)

	// ng-backoff: healthy, not scaling up, backed off with >500-char message -> Backoff with truncated message.
	longErrMsg := strings.Repeat("x", maxErrorMessageSize+120)
	evaluator.BackoffNodeGroup(context.Background(), provider.GetNodeGroup("ng-backoff"), cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "ZONE_RESOURCE_POOL_EXHAUSTED",
		ErrorMessage: longErrMsg,
	}, now)

	obs := &observer.Observation{
		Time:       now,
		TotalNodes: 10,
		RunningNodeGroups: []cloudprovider.NodeGroup{
			provider.GetNodeGroup("ng-inprogress"),
			provider.GetNodeGroup("ng-inprogress-unhealthy"),
			provider.GetNodeGroup("ng-unhealthy-backedoff"),
			provider.GetNodeGroup("ng-backoff"),
			provider.GetNodeGroup("ng-noactivity"),
		},
		TargetSizes: map[string]int{
			"ng-inprogress":           5,
			"ng-inprogress-unhealthy": 10,
			"ng-unhealthy-backedoff":  5,
			"ng-backoff":              2,
			"ng-noactivity":           2,
		},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng-inprogress": {
				Registered: []string{"p1"},
				Ready:      []string{"p1"},
				Time:       now,
			},
			"ng-inprogress-unhealthy": {
				Registered: []string{"iu1", "iu2", "iu3", "iu4"},
				Ready:      []string{"iu1"},
				Unready:    []string{"iu2", "iu3", "iu4"},
				Time:       now,
			},
			"ng-unhealthy-backedoff": {
				Registered: []string{"u1"},
				Ready:      []string{"u1"},
				Time:       now,
			},
			"ng-backoff": {
				Registered: []string{"b1", "b2"},
				Ready:      []string{"b1", "b2"},
				Time:       now,
			},
			"ng-noactivity": {
				Registered: []string{"n1", "n2"},
				Ready:      []string{"n1", "n2"},
				Time:       now,
			},
		},
		TotalReadiness: observer.Readiness{
			Registered: []string{"p1", "iu1", "iu2", "iu3", "iu4", "u1", "b1", "b2", "n1", "n2"},
			Ready:      []string{"p1", "iu1", "u1", "b1", "b2", "n1", "n2"},
			Unready:    []string{"iu2", "iu3", "iu4"},
			Time:       now,
		},
	}

	status := reporter.BuildStatus(context.Background(), obs, now)
	assert.Equal(t, api.ClusterAutoscalerInProgress, status.ClusterWide.ScaleUp.Status)

	byName := make(map[string]api.NodeGroupStatus, len(status.NodeGroups))
	for _, ng := range status.NodeGroups {
		byName[ng.Name] = ng
	}

	assert.Equal(t, api.ClusterAutoscalerInProgress, byName["ng-inprogress"].ScaleUp.Status)
	assert.Empty(t, byName["ng-inprogress"].ScaleUp.BackoffInfo)

	assert.Equal(t, api.ClusterAutoscalerUnhealthy, byName["ng-inprogress-unhealthy"].Health.Status)
	assert.Equal(t, api.ClusterAutoscalerInProgress, byName["ng-inprogress-unhealthy"].ScaleUp.Status)
	assert.Empty(t, byName["ng-inprogress-unhealthy"].ScaleUp.BackoffInfo)

	assert.Equal(t, api.ClusterAutoscalerUnhealthy, byName["ng-unhealthy-backedoff"].ScaleUp.Status)
	assert.Empty(t, byName["ng-unhealthy-backedoff"].ScaleUp.BackoffInfo)

	assert.Equal(t, api.ClusterAutoscalerBackoff, byName["ng-backoff"].ScaleUp.Status)
	assert.Equal(t, "ZONE_RESOURCE_POOL_EXHAUSTED", byName["ng-backoff"].ScaleUp.BackoffInfo.ErrorCode)
	assert.Len(t, byName["ng-backoff"].ScaleUp.BackoffInfo.ErrorMessage, maxErrorMessageSize)
	assert.True(t, strings.HasSuffix(byName["ng-backoff"].ScaleUp.BackoffInfo.ErrorMessage, messageTruncated))
	assert.Equal(t, strings.Repeat("x", maxErrorMessageSize-len(messageTruncated))+messageTruncated, byName["ng-backoff"].ScaleUp.BackoffInfo.ErrorMessage)

	assert.Equal(t, api.ClusterAutoscalerNoActivity, byName["ng-noactivity"].ScaleUp.Status)
	assert.Empty(t, byName["ng-noactivity"].ScaleUp.BackoffInfo)

	// When no node group is scaling up, cluster-wide ScaleUp must be NoActivity.
	obsNoScaleUp := &observer.Observation{
		Time:       now.Add(time.Minute),
		TotalNodes: 4,
		RunningNodeGroups: []cloudprovider.NodeGroup{
			provider.GetNodeGroup("ng-backoff"),
			provider.GetNodeGroup("ng-noactivity"),
		},
		TargetSizes: map[string]int{
			"ng-backoff":    2,
			"ng-noactivity": 2,
		},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng-backoff":    {Registered: []string{"b1", "b2"}, Ready: []string{"b1", "b2"}, Time: now.Add(time.Minute)},
			"ng-noactivity": {Registered: []string{"n1", "n2"}, Ready: []string{"n1", "n2"}, Time: now.Add(time.Minute)},
		},
		TotalReadiness: observer.Readiness{
			Registered: []string{"b1", "b2", "n1", "n2"},
			Ready:      []string{"b1", "b2", "n1", "n2"},
			Time:       now.Add(time.Minute),
		},
	}
	status2 := reporter.BuildStatus(context.Background(), obsNoScaleUp, now.Add(time.Minute))
	assert.Equal(t, api.ClusterAutoscalerNoActivity, status2.ClusterWide.ScaleUp.Status)
}

type errLookupCloudProvider struct {
	cloudprovider.CloudProvider
	errNodeName string
	errToReturn error
}

func (p *errLookupCloudProvider) NodeGroupForNode(ctx context.Context, node *apiv1.Node) (cloudprovider.NodeGroup, error) {
	if node != nil && node.Name == p.errNodeName {
		return nil, p.errToReturn
	}
	return p.CloudProvider.NodeGroupForNode(ctx, node)
}

func TestUpdateScaleDownCandidates(t *testing.T) {
	t1 := time.Now().Truncate(time.Second)
	t2 := t1.Add(2 * time.Minute)

	baseProvider := testprovider.NewTestCloudProviderBuilder().Build()
	baseProvider.AddNodeGroup("ng1", 1, 10, 2)
	baseProvider.AddNodeGroup("ng2", 1, 10, 2)

	n1 := test.BuildTestNode("ng1-1", 1000, 1000)
	n2 := test.BuildTestNode("ng1-2", 1000, 1000)
	n3 := test.BuildTestNode("ng2-1", 1000, 1000)
	unmanaged := test.BuildTestNode("unmanaged-1", 1000, 1000)
	errNode := test.BuildTestNode("err-node", 1000, 1000)

	baseProvider.AddNode("ng1", n1)
	baseProvider.AddNode("ng1", n2)
	baseProvider.AddNode("ng2", n3)
	// unmanaged is not added to any node group -> NodeGroupForNode returns (nil, nil).

	provider := &errLookupCloudProvider{
		CloudProvider: baseProvider,
		errNodeName:   errNode.Name,
		errToReturn:   errors.New("lookup failure"),
	}

	_, _, reporter := newTestComponents(t, provider, health.Config{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	})

	reporter.UpdateScaleDownCandidates(context.Background(), []*scaledown.UnneededNode{
		nil,
		{Node: nil},
		{Node: n1},
		{Node: n2},
		{Node: unmanaged},
		{Node: errNode},
	}, t1)

	obs := &observer.Observation{
		Time:       t1,
		TotalNodes: 3,
		RunningNodeGroups: []cloudprovider.NodeGroup{
			baseProvider.GetNodeGroup("ng1"),
			baseProvider.GetNodeGroup("ng2"),
		},
		TargetSizes: map[string]int{"ng1": 2, "ng2": 2},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng1": {Registered: []string{"ng1-1", "ng1-2"}, Ready: []string{"ng1-1", "ng1-2"}, Time: t1},
			"ng2": {Registered: []string{"ng2-1"}, Ready: []string{"ng2-1"}, Time: t1},
		},
		TotalReadiness: observer.Readiness{Registered: []string{"ng1-1", "ng1-2", "ng2-1"}, Ready: []string{"ng1-1", "ng1-2", "ng2-1"}, Time: t1},
	}

	status := reporter.BuildStatus(context.Background(), obs, t1)
	assert.Equal(t, api.ClusterAutoscalerCandidatesPresent, status.ClusterWide.ScaleDown.Status)
	assert.Equal(t, 2, status.ClusterWide.ScaleDown.Candidates)
	assert.Equal(t, metav1.Time{Time: t1}, status.ClusterWide.ScaleDown.LastProbeTime)
	assert.Equal(t, metav1.Time{Time: t1}, status.ClusterWide.ScaleDown.LastTransitionTime)

	require.Len(t, status.NodeGroups, 2)
	assert.Equal(t, api.ClusterAutoscalerCandidatesPresent, status.NodeGroups[0].ScaleDown.Status)
	assert.Equal(t, 2, status.NodeGroups[0].ScaleDown.Candidates)
	assert.Equal(t, api.ClusterAutoscalerNoCandidates, status.NodeGroups[1].ScaleDown.Status)
	assert.Equal(t, 0, status.NodeGroups[1].ScaleDown.Candidates)

	// Clear candidates -> transitions back to NoCandidates.
	reporter.UpdateScaleDownCandidates(context.Background(), nil, t2)
	status2 := reporter.BuildStatus(context.Background(), obs, t2)
	assert.Equal(t, api.ClusterAutoscalerNoCandidates, status2.ClusterWide.ScaleDown.Status)
	assert.Equal(t, 0, status2.ClusterWide.ScaleDown.Candidates)
	assert.Equal(t, metav1.Time{Time: t2}, status2.ClusterWide.ScaleDown.LastProbeTime)
	assert.Equal(t, metav1.Time{Time: t2}, status2.ClusterWide.ScaleDown.LastTransitionTime)

	// Nil CloudProvider does not panic and records empty candidates.
	nilCPReporter := NewReporter(Config{})
	nilCPReporter.UpdateScaleDownCandidates(context.Background(), []*scaledown.UnneededNode{{Node: n1}}, t2)
	nilCPStatus := nilCPReporter.BuildStatus(context.Background(), nil, t2)
	assert.Equal(t, api.ClusterAutoscalerNoCandidates, nilCPStatus.ClusterWide.ScaleDown.Status)
	assert.Equal(t, metav1.Time{Time: t2}, nilCPStatus.ClusterWide.ScaleDown.LastProbeTime)
}

func TestBuildStatus_LastTransitionTimeAndNodeGroupLifecycle(t *testing.T) {
	t1 := time.Now().Truncate(time.Second)
	t2 := t1.Add(1 * time.Minute)
	t3 := t1.Add(2 * time.Minute)
	t4 := t1.Add(3 * time.Minute)
	t5 := t1.Add(4 * time.Minute)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 2)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	n1 := test.BuildTestNode("ng1-1", 1000, 1000)
	provider.AddNode("ng1", n1)

	tracker, _, reporter := newTestComponents(t, provider, health.Config{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}, "ng1", "ng2")

	makeObs := func(ts time.Time, includeNG2 bool, clusterUnhealthy bool) *observer.Observation {
		ngs := []cloudprovider.NodeGroup{provider.GetNodeGroup("ng1")}
		targets := map[string]int{"ng1": 2}
		perNG := map[string]observer.Readiness{
			"ng1": {Registered: []string{"ng1-1", "ng1-2"}, Ready: []string{"ng1-1", "ng1-2"}, Time: ts},
		}
		if includeNG2 {
			ngs = append(ngs, provider.GetNodeGroup("ng2"))
			targets["ng2"] = 1
			perNG["ng2"] = observer.Readiness{Registered: []string{"ng2-1"}, Ready: []string{"ng2-1"}, Time: ts}
		}
		total := observer.Readiness{
			Registered: []string{"ng1-1", "ng1-2", "ng2-1"},
			Ready:      []string{"ng1-1", "ng1-2", "ng2-1"},
			Time:       ts,
		}
		if clusterUnhealthy {
			total.Ready = nil
			total.Unready = []string{"ng1-1", "ng1-2", "ng2-1"}
		}
		return &observer.Observation{
			Time:                  ts,
			TotalNodes:            3,
			RunningNodeGroups:     ngs,
			TargetSizes:           targets,
			PerNodeGroupReadiness: perNG,
			TotalReadiness:        total,
		}
	}

	// 1. First call at t1: all LastTransitionTime == LastProbeTime.
	reporter.UpdateScaleDownCandidates(context.Background(), nil, t1)
	s1 := reporter.BuildStatus(context.Background(), makeObs(t1, true, false), t1)
	assert.Equal(t, metav1.Time{Time: t1}, s1.ClusterWide.Health.LastProbeTime)
	assert.Equal(t, metav1.Time{Time: t1}, s1.ClusterWide.Health.LastTransitionTime)
	assert.Equal(t, metav1.Time{Time: t1}, s1.ClusterWide.ScaleUp.LastTransitionTime)
	assert.Equal(t, metav1.Time{Time: t1}, s1.ClusterWide.ScaleDown.LastTransitionTime)
	require.Len(t, s1.NodeGroups, 2)
	assert.Equal(t, metav1.Time{Time: t1}, s1.NodeGroups[0].Health.LastTransitionTime)
	assert.Equal(t, metav1.Time{Time: t1}, s1.NodeGroups[1].Health.LastTransitionTime)

	// 2. Second call at t2 with identical states: LastProbeTime advances to t2, LastTransitionTime stays t1.
	reporter.UpdateScaleDownCandidates(context.Background(), nil, t2)
	s2 := reporter.BuildStatus(context.Background(), makeObs(t2, true, false), t2)
	assert.Equal(t, metav1.Time{Time: t2}, s2.ClusterWide.Health.LastProbeTime)
	assert.Equal(t, metav1.Time{Time: t1}, s2.ClusterWide.Health.LastTransitionTime)
	assert.Equal(t, metav1.Time{Time: t2}, s2.ClusterWide.ScaleUp.LastProbeTime)
	assert.Equal(t, metav1.Time{Time: t1}, s2.ClusterWide.ScaleUp.LastTransitionTime)
	assert.Equal(t, metav1.Time{Time: t2}, s2.ClusterWide.ScaleDown.LastProbeTime)
	assert.Equal(t, metav1.Time{Time: t1}, s2.ClusterWide.ScaleDown.LastTransitionTime)
	require.Len(t, s2.NodeGroups, 2)
	assert.Equal(t, metav1.Time{Time: t1}, s2.NodeGroups[0].Health.LastTransitionTime)
	assert.Equal(t, metav1.Time{Time: t1}, s2.NodeGroups[1].Health.LastTransitionTime)

	// 3. Third call at t3: cluster becomes unhealthy, ng1 starts scaling up, scale-down candidate added.
	//    ng2 remains unchanged and must keep t1.
	tracker.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 2, t3)
	reporter.UpdateScaleDownCandidates(context.Background(), []*scaledown.UnneededNode{{Node: n1}}, t3)
	obs3 := makeObs(t3, true, true)
	obs3.TargetSizes["ng1"] = 4 // upcoming nodes exist so ng1 is scaling up
	s3 := reporter.BuildStatus(context.Background(), obs3, t3)

	assert.Equal(t, api.ClusterAutoscalerUnhealthy, s3.ClusterWide.Health.Status)
	assert.Equal(t, metav1.Time{Time: t3}, s3.ClusterWide.Health.LastTransitionTime)
	assert.Equal(t, api.ClusterAutoscalerInProgress, s3.ClusterWide.ScaleUp.Status)
	assert.Equal(t, metav1.Time{Time: t3}, s3.ClusterWide.ScaleUp.LastTransitionTime)
	assert.Equal(t, api.ClusterAutoscalerCandidatesPresent, s3.ClusterWide.ScaleDown.Status)
	assert.Equal(t, metav1.Time{Time: t3}, s3.ClusterWide.ScaleDown.LastTransitionTime)

	require.Len(t, s3.NodeGroups, 2)
	assert.Equal(t, api.ClusterAutoscalerHealthy, s3.NodeGroups[0].Health.Status)
	assert.Equal(t, metav1.Time{Time: t1}, s3.NodeGroups[0].Health.LastTransitionTime)
	assert.Equal(t, api.ClusterAutoscalerInProgress, s3.NodeGroups[0].ScaleUp.Status)
	assert.Equal(t, metav1.Time{Time: t3}, s3.NodeGroups[0].ScaleUp.LastTransitionTime)
	assert.Equal(t, api.ClusterAutoscalerCandidatesPresent, s3.NodeGroups[0].ScaleDown.Status)
	assert.Equal(t, metav1.Time{Time: t3}, s3.NodeGroups[0].ScaleDown.LastTransitionTime)

	assert.Equal(t, metav1.Time{Time: t1}, s3.NodeGroups[1].Health.LastTransitionTime)
	assert.Equal(t, metav1.Time{Time: t1}, s3.NodeGroups[1].ScaleUp.LastTransitionTime)
	assert.Equal(t, metav1.Time{Time: t1}, s3.NodeGroups[1].ScaleDown.LastTransitionTime)

	// 4. Fourth call at t4: ng2 removed.
	s4 := reporter.BuildStatus(context.Background(), makeObs(t4, false, false), t4)
	require.Len(t, s4.NodeGroups, 1)
	assert.Equal(t, "ng1", s4.NodeGroups[0].Name)

	// 5. Fifth call at t5: ng2 reappears -> its LastTransitionTime resets to t5, while ng1 health still preserves t1.
	s5 := reporter.BuildStatus(context.Background(), makeObs(t5, true, false), t5)
	require.Len(t, s5.NodeGroups, 2)
	assert.Equal(t, metav1.Time{Time: t1}, s5.NodeGroups[0].Health.LastTransitionTime)
	assert.Equal(t, metav1.Time{Time: t5}, s5.NodeGroups[1].Health.LastTransitionTime)
	assert.Equal(t, metav1.Time{Time: t5}, s5.NodeGroups[1].ScaleUp.LastTransitionTime)
}

var registerMetricsOnce sync.Once

func gatherMetricValue(t *testing.T, name string, labels map[string]string) (float64, bool) {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, mf := range families {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if matchLabels(m.GetLabel(), labels) {
				if m.GetGauge() != nil {
					return m.GetGauge().GetValue(), true
				}
			}
		}
	}
	return 0, false
}

func matchLabels(got []*dto.LabelPair, want map[string]string) bool {
	if len(want) == 0 {
		return true
	}
	gotMap := make(map[string]string, len(got))
	for _, lp := range got {
		gotMap[lp.GetName()] = lp.GetValue()
	}
	for k, v := range want {
		if gotMap[k] != v {
			return false
		}
	}
	return true
}

func TestEmitMetrics(t *testing.T) {
	registerMetricsOnce.Do(func() {
		metrics.RegisterAll(true)
	})

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	_, _, reporter := newTestComponents(t, provider, health.Config{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	})

	// Nil observation must be a safe no-op.
	assert.NotPanics(t, func() {
		reporter.EmitMetrics(nil)
	})

	now := time.Now().Truncate(time.Second)
	obs := &observer.Observation{
		Time:                           now,
		TotalNodes:                     30,
		AutoscaledNodeGroupsCount:      3,
		AutoprovisionedNodeGroupsCount: 2,
		TargetSizes: map[string]int{
			"metrics-ng-running": 4,
		},
		UpcomingNodeGroupTargets: map[string]int{
			"metrics-ng-upcoming": 6,
		},
		TotalReadiness: observer.Readiness{
			Ready:            []string{"r1"},
			Unready:          []string{"u1", "u2"},
			NotStarted:       []string{"ns1", "ns2", "ns3"},
			Suspended:        []string{"s1", "s2", "s3", "s4"},
			LongUnregistered: []string{"lu1", "lu2", "lu3", "lu4", "lu5"},
			Unregistered:     []string{"un1", "un2", "un3", "un4", "un5", "un6"},
		},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"metrics-ng-running": {
				Ready:            []string{"r1", "r2", "r3", "r4", "r5", "r6"},
				Unready:          []string{"u1", "u2", "u3", "u4", "u5"},
				NotStarted:       []string{"ns1", "ns2", "ns3", "ns4"},
				Suspended:        []string{"s1", "s2", "s3"},
				LongUnregistered: []string{"lu1", "lu2"},
				Unregistered:     []string{"un1"},
			},
		},
	}

	reporter.EmitMetrics(obs)

	val, ok := gatherMetricValue(t, "cluster_autoscaler_node_groups_count", map[string]string{"node_group_type": "autoscaled"})
	require.True(t, ok)
	assert.Equal(t, float64(3), val)

	val, ok = gatherMetricValue(t, "cluster_autoscaler_node_groups_count", map[string]string{"node_group_type": "autoprovisioned"})
	require.True(t, ok)
	assert.Equal(t, float64(2), val)

	val, ok = gatherMetricValue(t, "cluster_autoscaler_node_group_target_count", map[string]string{"node_group": "metrics-ng-running"})
	require.True(t, ok)
	assert.Equal(t, float64(4), val)

	val, ok = gatherMetricValue(t, "cluster_autoscaler_node_group_target_count", map[string]string{"node_group": "metrics-ng-upcoming"})
	require.True(t, ok)
	assert.Equal(t, float64(6), val)

	val, ok = gatherMetricValue(t, "cluster_autoscaler_cluster_safe_to_autoscale", nil)
	require.True(t, ok)
	assert.Equal(t, float64(1), val)

	for state, want := range map[string]float64{
		"ready":            1,
		"unready":          2,
		"notStarted":       3,
		"suspended":        4,
		"longUnregistered": 5,
		"unregistered":     6,
	} {
		val, ok = gatherMetricValue(t, "cluster_autoscaler_nodes_count", map[string]string{"state": state})
		require.True(t, ok, "missing metric for state %s", state)
		assert.Equal(t, want, val, "unexpected cluster_autoscaler_nodes_count for state %s", state)
	}

	for state, want := range map[string]float64{
		"ready":            6,
		"unready":          5,
		"notStarted":       4,
		"suspended":        3,
		"longUnregistered": 2,
		"unregistered":     1,
	} {
		val, ok = gatherMetricValue(t, "cluster_autoscaler_nodes_count_per_node_group", map[string]string{"state": state, "node_group": "metrics-ng-running"})
		require.True(t, ok, "missing per-node-group metric for state %s", state)
		assert.Equal(t, want, val, "unexpected per-node-group count for state %s", state)
	}

	// Verify unhealthy cluster emits 0 for cluster_safe_to_autoscale.
	unhealthyObs := &observer.Observation{
		Time:       now,
		TotalNodes: 4,
		TotalReadiness: observer.Readiness{
			Ready:   []string{"r1"},
			Unready: []string{"u1", "u2", "u3"},
		},
	}
	reporter.EmitMetrics(unhealthyObs)
	val, ok = gatherMetricValue(t, "cluster_autoscaler_cluster_safe_to_autoscale", nil)
	require.True(t, ok)
	assert.Equal(t, float64(0), val)
}

type reentrantNodeGroup struct {
	cloudprovider.NodeGroup
	onMinSize func(ctx context.Context)
}

func (g *reentrantNodeGroup) MinSize(ctx context.Context) int {
	if g.onMinSize != nil {
		g.onMinSize(ctx)
	}
	return g.NodeGroup.MinSize(ctx)
}

type reentrantCloudProvider struct {
	cloudprovider.CloudProvider
	onNodeGroupForNode func(ctx context.Context)
}

func (p *reentrantCloudProvider) NodeGroupForNode(ctx context.Context, node *apiv1.Node) (cloudprovider.NodeGroup, error) {
	if p.onNodeGroupForNode != nil {
		p.onNodeGroupForNode(ctx)
	}
	return p.CloudProvider.NodeGroupForNode(ctx, node)
}

func TestReporter_ReentrancyNoDeadlock(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	baseProvider := testprovider.NewTestCloudProviderBuilder().Build()
	baseProvider.AddNodeGroup("ng1", 1, 10, 1)
	n1 := test.BuildTestNode("ng1-1", 1000, 1000)
	baseProvider.AddNode("ng1", n1)

	var reporter *Reporter
	var reenteredFromMinSize atomic.Bool
	var reenteredFromLookup atomic.Bool

	cp := &reentrantCloudProvider{
		CloudProvider: baseProvider,
		onNodeGroupForNode: func(ctx context.Context) {
			if reenteredFromLookup.CompareAndSwap(false, true) {
				// Re-entering BuildStatus from inside NodeGroupForNode must never deadlock.
				_ = reporter.BuildStatus(ctx, nil, now)
			}
		},
	}
	ng := &reentrantNodeGroup{
		NodeGroup: baseProvider.GetNodeGroup("ng1"),
		onMinSize: func(ctx context.Context) {
			if reenteredFromMinSize.CompareAndSwap(false, true) {
				// Re-entering BuildStatus from inside MinSize must never deadlock.
				_ = reporter.BuildStatus(ctx, nil, now)
			}
		},
	}

	_, _, reporter = newTestComponents(t, cp, health.Config{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}, "ng1")

	obs := &observer.Observation{
		Time:              now,
		TotalNodes:        1,
		RunningNodeGroups: []cloudprovider.NodeGroup{ng},
		TargetSizes:       map[string]int{"ng1": 1},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng1": {Registered: []string{"ng1-1"}, Ready: []string{"ng1-1"}, Time: now},
		},
		TotalReadiness: observer.Readiness{Registered: []string{"ng1-1"}, Ready: []string{"ng1-1"}, Time: now},
	}

	reporter.UpdateScaleDownCandidates(context.Background(), []*scaledown.UnneededNode{{Node: n1}}, now)
	assert.True(t, reenteredFromLookup.Load())

	status := reporter.BuildStatus(context.Background(), obs, now)
	assert.True(t, reenteredFromMinSize.Load())
	require.Len(t, status.NodeGroups, 1)
	assert.Equal(t, api.ClusterAutoscalerCandidatesPresent, status.NodeGroups[0].ScaleDown.Status)
}

func TestReporter_ConcurrentAccessAndNoSliceAliasingRace(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng-a", 1, 10, 2)
	provider.AddNodeGroup("ng-b", 1, 10, 2)
	provider.AddNodeGroup("ng-c", 1, 10, 2)
	nA := test.BuildTestNode("ng-a-1", 1000, 1000)
	nB := test.BuildTestNode("ng-b-1", 1000, 1000)
	provider.AddNode("ng-a", nA)
	provider.AddNode("ng-b", nB)

	_, _, reporter := newTestComponents(t, provider, health.Config{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}, "ng-a", "ng-b", "ng-c")

	obs := &observer.Observation{
		Time:       now,
		TotalNodes: 6,
		RunningNodeGroups: []cloudprovider.NodeGroup{
			provider.GetNodeGroup("ng-c"),
			provider.GetNodeGroup("ng-a"),
			provider.GetNodeGroup("ng-b"),
		},
		TargetSizes: map[string]int{"ng-a": 2, "ng-b": 2, "ng-c": 2},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng-a": {Registered: []string{"ng-a-1", "ng-a-2"}, Ready: []string{"ng-a-1", "ng-a-2"}, Time: now},
			"ng-b": {Registered: []string{"ng-b-1", "ng-b-2"}, Ready: []string{"ng-b-1", "ng-b-2"}, Time: now},
			"ng-c": {Registered: []string{"ng-c-1", "ng-c-2"}, Ready: []string{"ng-c-1", "ng-c-2"}, Time: now},
		},
		TotalReadiness: observer.Readiness{
			Registered: []string{"ng-a-1", "ng-a-2", "ng-b-1", "ng-b-2", "ng-c-1", "ng-c-2"},
			Ready:      []string{"ng-a-1", "ng-a-2", "ng-b-1", "ng-b-2", "ng-c-1", "ng-c-2"},
			Time:       now,
		},
	}

	const iterations = 100
	var wg sync.WaitGroup

	// Concurrent BuildStatus callers sorting and mutating returned NodeGroups in place
	// (simulating WriteStatusConfigMap -> marshalAndTruncateStatus).
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				st := reporter.BuildStatus(context.Background(), obs, now.Add(time.Duration(i)*time.Second))
				slices.SortStableFunc(st.NodeGroups, func(a, b api.NodeGroupStatus) int {
					if id%2 == 0 {
						return strings.Compare(a.Name, b.Name)
					}
					return strings.Compare(b.Name, a.Name)
				})
				for j := range st.NodeGroups {
					st.NodeGroups[j].Name = "mutated"
					st.NodeGroups[j].Health.Status = api.ClusterAutoscalerUnhealthy
				}
				st.ClusterWide.Health.Status = api.ClusterAutoscalerUnhealthy
			}
		}(g)
	}

	// Concurrent UpdateScaleDownCandidates callers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			var candidates []*scaledown.UnneededNode
			if i%2 == 0 {
				candidates = []*scaledown.UnneededNode{{Node: nA}, {Node: nB}}
			}
			reporter.UpdateScaleDownCandidates(context.Background(), candidates, now.Add(time.Duration(i)*time.Second))
		}
	}()

	// Concurrent EmitMetrics callers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			reporter.EmitMetrics(obs)
		}
	}()

	wg.Wait()
}
