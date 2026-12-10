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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleup"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

type stubProvisionTimeGetter struct {
	d time.Duration
}

func (s stubProvisionTimeGetter) GetMaxNodeProvisionTime(_ context.Context, _ cloudprovider.NodeGroup) (time.Duration, error) {
	return s.d, nil
}

type stubTemplateNodeInfoRegistry struct {
	nodeInfos map[string]*framework.NodeInfo
}

func (s *stubTemplateNodeInfoRegistry) GetNodeInfo(id string) (*framework.NodeInfo, bool) {
	ni, ok := s.nodeInfos[id]
	return ni, ok
}

func newTestBackoff() backoff.Backoff {
	return backoff.NewIdBasedExponentialBackoff(
		5*time.Minute,  // InitialNodeGroupBackoffDuration
		30*time.Minute, // MaxNodeGroupBackoffDuration
		3*time.Hour,    // NodeGroupBackoffResetTimeout
	)
}

func TestAcceptableRange(t *testing.T) {
	type rangeExpectation struct {
		minNodes      int
		currentTarget int
		found         bool
	}

	testCases := []struct {
		name               string
		obsNil             bool
		targetSizes        map[string]int
		unknownTargetSizes map[string]bool
		readiness          map[string]observer.Readiness
		scaleUpIncreases   map[string]int
		nilTracker         bool
		want               map[string]rangeExpectation
	}{
		{
			name:   "Nil observation",
			obsNil: true,
			want: map[string]rangeExpectation{
				"ng1": {found: false},
			},
		},
		{
			name: "No scale-ups",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Ready: make([]string, 10)},
				"ng2": {Ready: make([]string, 20)},
			},
			want: map[string]rangeExpectation{
				"ng1": {minNodes: 10, currentTarget: 10, found: true},
				"ng2": {minNodes: 20, currentTarget: 20, found: true},
				"ng3": {found: false},
			},
		},
		{
			name: "Ongoing scale-ups",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Ready: make([]string, 10)},
				"ng2": {Ready: make([]string, 20)},
			},
			scaleUpIncreases: map[string]int{
				"ng1": 3,
				"ng2": 5,
			},
			want: map[string]rangeExpectation{
				"ng1": {minNodes: 7, currentTarget: 10, found: true},
				"ng2": {minNodes: 15, currentTarget: 20, found: true},
			},
		},
		{
			name: "Some short unregistered nodes",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Ready: make([]string, 8), Unregistered: make([]string, 2)},
				"ng2": {Ready: make([]string, 17), Unregistered: make([]string, 3)},
			},
			want: map[string]rangeExpectation{
				"ng1": {minNodes: 10, currentTarget: 10, found: true},
				"ng2": {minNodes: 20, currentTarget: 20, found: true},
			},
		},
		{
			name: "Some long unregistered nodes",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Ready: make([]string, 8), LongUnregistered: make([]string, 2)},
				"ng2": {Ready: make([]string, 17), LongUnregistered: make([]string, 3)},
			},
			want: map[string]rangeExpectation{
				"ng1": {minNodes: 8, currentTarget: 10, found: true},
				"ng2": {minNodes: 17, currentTarget: 20, found: true},
			},
		},
		{
			name: "Everything together",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Ready: make([]string, 8), Unregistered: make([]string, 1), LongUnregistered: make([]string, 2)},
				"ng2": {Ready: make([]string, 17), Unregistered: make([]string, 3), LongUnregistered: make([]string, 4)},
			},
			scaleUpIncreases: map[string]int{
				"ng1": 3,
				"ng2": 5,
			},
			want: map[string]rangeExpectation{
				"ng1": {minNodes: 5, currentTarget: 10, found: true},
				"ng2": {minNodes: 11, currentTarget: 20, found: true},
			},
		},
		{
			name: "Unknown target size ignored even with active scale-up",
			targetSizes: map[string]int{
				"ng1": 5,
			},
			unknownTargetSizes: map[string]bool{
				"ng2": true,
			},
			scaleUpIncreases: map[string]int{
				"ng2": 2,
			},
			want: map[string]rangeExpectation{
				"ng1": {minNodes: 5, currentTarget: 5, found: true},
				"ng2": {found: false},
			},
		},
		{
			name:        "Scale-up request without target size entry and not unknown",
			targetSizes: map[string]int{},
			scaleUpIncreases: map[string]int{
				"ng-upcoming": 3,
			},
			want: map[string]rangeExpectation{
				"ng-upcoming": {minNodes: -3, currentTarget: 0, found: true},
			},
		},
		{
			name:       "Nil scale-up tracker",
			nilTracker: true,
			targetSizes: map[string]int{
				"ng1": 4,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Ready: make([]string, 3), LongUnregistered: make([]string, 1)},
			},
			want: map[string]rangeExpectation{
				"ng1": {minNodes: 3, currentTarget: 4, found: true},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			for ngID, target := range tc.targetSizes {
				provider.AddNodeGroup(ngID, 0, 1000, target)
			}
			for ngID := range tc.scaleUpIncreases {
				if provider.GetNodeGroup(ngID) == nil {
					provider.AddNodeGroup(ngID, 0, 1000, 0)
				}
			}

			var tracker *scaleup.Tracker
			if !tc.nilTracker {
				tracker = scaleup.NewTracker(scaleup.Config{
					ProvisionTimeGetter: stubProvisionTimeGetter{d: 15 * time.Minute},
				})
				for ngID, inc := range tc.scaleUpIncreases {
					tracker.RegisterScaleUp(context.Background(), provider.GetNodeGroup(ngID), inc, time.Now())
				}
			}

			eval := NewEvaluator(EvaluatorConfig{
				ScaleUpTracker: tracker,
			})

			var obs *observer.Observation
			if !tc.obsNil {
				obs = &observer.Observation{
					TargetSizes:           tc.targetSizes,
					UnknownTargetSizes:    tc.unknownTargetSizes,
					PerNodeGroupReadiness: tc.readiness,
				}
			}

			for ngID, want := range tc.want {
				minNodes, currentTarget, found := eval.acceptableRange(obs, ngID)
				assert.Equal(t, want.found, found, "nodeGroup=%s found", ngID)
				assert.Equal(t, want.minNodes, minNodes, "nodeGroup=%s minNodes", ngID)
				assert.Equal(t, want.currentTarget, currentTarget, "nodeGroup=%s currentTarget", ngID)
			}
		})
	}
}

func TestIsClusterHealthy(t *testing.T) {
	testCases := []struct {
		name   string
		cfg    Config
		obs    *observer.Observation
		expect bool
	}{
		{
			name:   "Nil observation is healthy",
			cfg:    Config{MaxTotalUnreadyPercentage: 10, OkTotalUnreadyCount: 1},
			obs:    nil,
			expect: true,
		},
		{
			name: "Unready count within OkTotalUnreadyCount even if percentage exceeded",
			cfg:  Config{MaxTotalUnreadyPercentage: 10, OkTotalUnreadyCount: 1},
			obs: &observer.Observation{
				TotalNodes: 2,
				TotalReadiness: observer.Readiness{
					Ready:   []string{"n1"},
					Unready: []string{"n2"},
				},
			},
			expect: true,
		},
		{
			name: "Unready count exceeds OkTotalUnreadyCount and percentage",
			cfg:  Config{MaxTotalUnreadyPercentage: 10, OkTotalUnreadyCount: 1},
			obs: &observer.Observation{
				TotalNodes: 2,
				TotalReadiness: observer.Readiness{
					Unready: []string{"n1", "n2"},
				},
			},
			expect: false,
		},
		{
			name: "Unready count exceeds OkTotalUnreadyCount but equals percentage threshold",
			cfg:  Config{MaxTotalUnreadyPercentage: 20, OkTotalUnreadyCount: 1},
			obs: &observer.Observation{
				TotalNodes: 10,
				TotalReadiness: observer.Readiness{
					Ready:   make([]string, 8),
					Unready: make([]string, 2),
				},
			},
			expect: true,
		},
		{
			name: "Unready count exceeds OkTotalUnreadyCount and slightly exceeds percentage threshold",
			cfg:  Config{MaxTotalUnreadyPercentage: 20, OkTotalUnreadyCount: 1},
			obs: &observer.Observation{
				TotalNodes: 10,
				TotalReadiness: observer.Readiness{
					Ready:   make([]string, 7),
					Unready: make([]string, 3),
				},
			},
			expect: false,
		},
		{
			name: "Denominator uses TotalNodes including deleted nodes",
			cfg:  Config{MaxTotalUnreadyPercentage: 25, OkTotalUnreadyCount: 1},
			obs: &observer.Observation{
				TotalNodes: 8, // 2 unready / 8 total == 25%, not strictly greater
				TotalReadiness: observer.Readiness{
					Ready:   make([]string, 2),
					Unready: make([]string, 2),
					Deleted: make([]string, 4),
				},
			},
			expect: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			eval := NewEvaluator(EvaluatorConfig{Config: tc.cfg})
			assert.Equal(t, tc.expect, eval.IsClusterHealthy(tc.obs))
		})
	}
}

func TestIsNodeGroupHealthy(t *testing.T) {
	defaultCfg := Config{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}

	testCases := []struct {
		name            string
		cfg             Config
		obs             *observer.Observation
		scaleUpIncrease int
		nodeGroupID     string
		wantHealthy     bool
	}{
		{
			name:        "Nil observation is unhealthy",
			cfg:         defaultCfg,
			obs:         nil,
			nodeGroupID: "ng1",
			wantHealthy: false,
		},
		{
			name: "Unknown node group is unhealthy",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes: map[string]int{"ng2": 1},
			},
			nodeGroupID: "ng1",
			wantHealthy: false,
		},
		{
			name: "Unknown target size is unhealthy even with scale-up request",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				UnknownTargetSizes: map[string]bool{"ng1": true},
			},
			scaleUpIncrease: 2,
			nodeGroupID:     "ng1",
			wantHealthy:     false,
		},
		{
			name: "Empty group with target 0 and no readiness entry is healthy",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes:           map[string]int{"ng1": 0},
				PerNodeGroupReadiness: map[string]observer.Readiness{},
			},
			nodeGroupID: "ng1",
			wantHealthy: true,
		},
		{
			name: "Empty group scaling up from 0 (minNodes == 0, target > 0) is healthy",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes:           map[string]int{"ng1": 3},
				PerNodeGroupReadiness: map[string]observer.Readiness{},
			},
			scaleUpIncrease: 3,
			nodeGroupID:     "ng1",
			wantHealthy:     true,
		},
		{
			name: "Empty group with target > 0 and no scale-up is unhealthy",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes:           map[string]int{"ng1": 3},
				PerNodeGroupReadiness: map[string]observer.Readiness{},
			},
			nodeGroupID: "ng1",
			wantHealthy: false,
		},
		{
			name: "Empty group with minNodes < 0 and target > 0 is unhealthy (legacy parity)",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes:           map[string]int{"ng1": 2},
				PerNodeGroupReadiness: map[string]observer.Readiness{},
			},
			scaleUpIncrease: 3,
			nodeGroupID:     "ng1",
			wantHealthy:     false,
		},
		{
			name: "Active scale-up on group absent from TargetSizes (currentTarget == 0) is healthy",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes:           map[string]int{},
				PerNodeGroupReadiness: map[string]observer.Readiness{},
			},
			scaleUpIncrease: 3,
			nodeGroupID:     "ng-upcoming",
			wantHealthy:     true,
		},
		{
			name: "Missing nodes exceeding OkTotalUnreadyCount and percentage is unhealthy",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes: map[string]int{"ng1": 5},
				PerNodeGroupReadiness: map[string]observer.Readiness{
					"ng1": {Ready: []string{"n1"}},
				},
			},
			nodeGroupID: "ng1",
			wantHealthy: false,
		},
		{
			name: "Missing nodes excused by active scale-up is healthy",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes: map[string]int{"ng1": 5},
				PerNodeGroupReadiness: map[string]observer.Readiness{
					"ng1": {Ready: []string{"n1"}},
				},
			},
			scaleUpIncrease: 4,
			nodeGroupID:     "ng1",
			wantHealthy:     true,
		},
		{
			name: "Missing nodes excused by LongUnregistered is healthy",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes: map[string]int{"ng1": 5},
				PerNodeGroupReadiness: map[string]observer.Readiness{
					"ng1": {
						Ready:            []string{"n1"},
						LongUnregistered: []string{"u1", "u2", "u3", "u4"},
					},
				},
			},
			nodeGroupID: "ng1",
			wantHealthy: true,
		},
		{
			name: "Short unregistered nodes do not reduce minNodes",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes: map[string]int{"ng1": 5},
				PerNodeGroupReadiness: map[string]observer.Readiness{
					"ng1": {
						Ready:        []string{"n1"},
						Unregistered: []string{"u1", "u2", "u3", "u4"},
					},
				},
			},
			nodeGroupID: "ng1",
			wantHealthy: false,
		},
		{
			name: "Suspended nodes count alongside Ready nodes",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes: map[string]int{"ng1": 4},
				PerNodeGroupReadiness: map[string]observer.Readiness{
					"ng1": {
						Ready:     []string{"n1", "n2"},
						Suspended: []string{"s1", "s2"},
					},
				},
			},
			nodeGroupID: "ng1",
			wantHealthy: true,
		},
		{
			name: "Unjustified unready within OkTotalUnreadyCount is healthy",
			cfg:  defaultCfg,
			obs: &observer.Observation{
				TargetSizes: map[string]int{"ng1": 2},
				PerNodeGroupReadiness: map[string]observer.Readiness{
					"ng1": {
						Ready:   []string{"n1"},
						Unready: []string{"n2"},
					},
				},
			},
			nodeGroupID: "ng1",
			wantHealthy: true,
		},
		{
			name: "Unjustified unready within MaxTotalUnreadyPercentage is healthy",
			cfg:  Config{MaxTotalUnreadyPercentage: 20, OkTotalUnreadyCount: 1},
			obs: &observer.Observation{
				TargetSizes: map[string]int{"ng1": 10},
				PerNodeGroupReadiness: map[string]observer.Readiness{
					"ng1": {
						Ready:      make([]string, 8),
						NotStarted: make([]string, 2), // denominator is 10; 2 <= 20% of 10
					},
				},
			},
			nodeGroupID: "ng1",
			wantHealthy: true,
		},
		{
			name: "Deleted nodes are not counted in node group percentage denominator",
			cfg:  Config{MaxTotalUnreadyPercentage: 25, OkTotalUnreadyCount: 1},
			obs: &observer.Observation{
				TargetSizes: map[string]int{"ng1": 4},
				PerNodeGroupReadiness: map[string]observer.Readiness{
					"ng1": {
						Ready:   []string{"n1", "n2"},
						Unready: []string{"n3", "n4"},
						Deleted: []string{"d1", "d2", "d3", "d4"}, // ignored in denominator: 2 / 4 = 50% > 25%
					},
				},
			},
			nodeGroupID: "ng1",
			wantHealthy: false,
		},
		{
			name: "Ready exceeds minNodes clamps unjustifiedUnready to 0",
			cfg:  Config{MaxTotalUnreadyPercentage: 0, OkTotalUnreadyCount: 0},
			obs: &observer.Observation{
				TargetSizes: map[string]int{"ng1": 2},
				PerNodeGroupReadiness: map[string]observer.Readiness{
					"ng1": {
						Ready: []string{"n1", "n2", "n3"},
					},
				},
			},
			nodeGroupID: "ng1",
			wantHealthy: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var tracker *scaleup.Tracker
			if tc.scaleUpIncrease > 0 {
				provider := testprovider.NewTestCloudProviderBuilder().Build()
				provider.AddNodeGroup(tc.nodeGroupID, 0, 100, 0)
				tracker = scaleup.NewTracker(scaleup.Config{
					ProvisionTimeGetter: stubProvisionTimeGetter{d: 15 * time.Minute},
				})
				tracker.RegisterScaleUp(context.Background(), provider.GetNodeGroup(tc.nodeGroupID), tc.scaleUpIncrease, time.Now())
			}

			eval := NewEvaluator(EvaluatorConfig{
				Config:         tc.cfg,
				ScaleUpTracker: tracker,
			})
			assert.Equal(t, tc.wantHealthy, eval.IsNodeGroupHealthy(context.Background(), tc.obs, tc.nodeGroupID))
		})
	}
}

func TestIsNodeGroupRegistered(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng-scaling", 0, 10, 0)
	provider.AddNodeGroup("ng-unknown", 0, 10, 0)

	tracker := scaleup.NewTracker(scaleup.Config{
		ProvisionTimeGetter: stubProvisionTimeGetter{d: 15 * time.Minute},
	})
	tracker.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng-scaling"), 2, time.Now())
	tracker.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng-unknown"), 2, time.Now())

	eval := NewEvaluator(EvaluatorConfig{ScaleUpTracker: tracker})

	assert.False(t, eval.IsNodeGroupRegistered(nil, "ng-registered"))

	obs := &observer.Observation{
		TargetSizes:        map[string]int{"ng-registered": 1},
		UnknownTargetSizes: map[string]bool{"ng-unknown": true},
	}
	assert.True(t, eval.IsNodeGroupRegistered(obs, "ng-registered"))
	assert.True(t, eval.IsNodeGroupRegistered(obs, "ng-scaling"))
	assert.False(t, eval.IsNodeGroupRegistered(obs, "ng-unknown"))
	assert.False(t, eval.IsNodeGroupRegistered(obs, "ng-absent"))
}

func TestBackoffAndScaleUpSafety(t *testing.T) {
	ctx := context.Background()
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 2)
	provider.AddNodeGroup("ng-no-template", 0, 10, 2)
	ng1 := provider.GetNodeGroup("ng1")
	ngNoTemplate := provider.GetNodeGroup("ng-no-template")

	node := BuildTestNode("ng1-1", 1000, 1000)
	registry := &stubTemplateNodeInfoRegistry{
		nodeInfos: map[string]*framework.NodeInfo{
			"ng1": framework.NewNodeInfo(node, nil),
		},
	}

	healthyObs := &observer.Observation{
		TargetSizes: map[string]int{"ng1": 2, "ng-no-template": 2},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng1":            {Ready: []string{"n1", "n2"}},
			"ng-no-template": {Ready: []string{"n3", "n4"}},
		},
	}
	unhealthyObs := &observer.Observation{
		TargetSizes: map[string]int{"ng1": 5},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng1": {Ready: []string{"n1"}},
		},
	}

	errInfo := cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "QUOTA_EXCEEDED",
		ErrorMessage: "out of quota",
	}

	eval := NewEvaluator(EvaluatorConfig{
		Config: Config{
			MaxTotalUnreadyPercentage: 10,
			OkTotalUnreadyCount:       1,
		},
		Backoff:                  newTestBackoff(),
		TemplateNodeInfoRegistry: registry,
	})

	// Healthy and not backed off.
	assert.Equal(t, backoff.Status{IsBackedOff: false}, eval.BackoffStatus(ctx, ng1, now))
	assert.Equal(t, NodeGroupScalingSafety{
		SafeToScale:   true,
		Healthy:       true,
		BackoffStatus: backoff.Status{IsBackedOff: false},
	}, eval.NodeGroupScaleUpSafety(ctx, healthyObs, ng1, now))

	// Unhealthy and not backed off.
	assert.Equal(t, NodeGroupScalingSafety{
		SafeToScale:   false,
		Healthy:       false,
		BackoffStatus: backoff.Status{IsBackedOff: false},
	}, eval.NodeGroupScaleUpSafety(ctx, unhealthyObs, ng1, now))

	// Missing template node info: BackoffNodeGroup is a no-op and BackoffStatus returns not backed off.
	eval.BackoffNodeGroup(ctx, ngNoTemplate, errInfo, now)
	assert.Equal(t, backoff.Status{IsBackedOff: false}, eval.BackoffStatus(ctx, ngNoTemplate, now))
	assert.Equal(t, NodeGroupScalingSafety{
		SafeToScale:   true,
		Healthy:       true,
		BackoffStatus: backoff.Status{IsBackedOff: false},
	}, eval.NodeGroupScaleUpSafety(ctx, healthyObs, ngNoTemplate, now))

	// Back off ng1.
	eval.BackoffNodeGroup(ctx, ng1, errInfo, now)
	wantBackoff := backoff.Status{IsBackedOff: true, ErrorInfo: errInfo}
	assert.Equal(t, wantBackoff, eval.BackoffStatus(ctx, ng1, now))
	assert.Equal(t, NodeGroupScalingSafety{
		SafeToScale:   false,
		Healthy:       true,
		BackoffStatus: wantBackoff,
	}, eval.NodeGroupScaleUpSafety(ctx, healthyObs, ng1, now))

	// Both unhealthy and backed off.
	assert.Equal(t, NodeGroupScalingSafety{
		SafeToScale:   false,
		Healthy:       false,
		BackoffStatus: wantBackoff,
	}, eval.NodeGroupScaleUpSafety(ctx, unhealthyObs, ng1, now))

	// Backoff expires after initial backoff duration (5m).
	afterFirstBackoff := now.Add(5*time.Minute + time.Second)
	assert.Equal(t, backoff.Status{IsBackedOff: false}, eval.BackoffStatus(ctx, ng1, afterFirstBackoff))
	assert.Equal(t, NodeGroupScalingSafety{
		SafeToScale:   true,
		Healthy:       true,
		BackoffStatus: backoff.Status{IsBackedOff: false},
	}, eval.NodeGroupScaleUpSafety(ctx, healthyObs, ng1, afterFirstBackoff))

	// RemoveStaleBackoffData after reset timeout (3h) resets exponential backoff back to 5m.
	afterReset := now.Add(3*time.Hour + time.Minute)
	eval.RemoveStaleBackoffData(afterReset)
	eval.BackoffNodeGroup(ctx, ng1, errInfo, afterReset)
	assert.True(t, eval.BackoffStatus(ctx, ng1, afterReset.Add(4*time.Minute)).IsBackedOff)
	assert.False(t, eval.BackoffStatus(ctx, ng1, afterReset.Add(5*time.Minute+time.Second)).IsBackedOff)
}

func TestEvaluatorNilGuards(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 1)
	ng1 := provider.GetNodeGroup("ng1")

	obs := &observer.Observation{
		TargetSizes: map[string]int{"ng1": 1},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng1": {Ready: []string{"n1"}},
		},
	}

	// Nil backoff and nil templateNodeInfoRegistry must never panic.
	eval := NewEvaluator(EvaluatorConfig{})
	eval.BackoffNodeGroup(ctx, ng1, cloudprovider.InstanceErrorInfo{}, now)
	eval.BackoffNodeGroup(ctx, nil, cloudprovider.InstanceErrorInfo{}, now)
	eval.RemoveStaleBackoffData(now)
	assert.Equal(t, backoff.Status{IsBackedOff: false}, eval.BackoffStatus(ctx, ng1, now))
	assert.Equal(t, backoff.Status{IsBackedOff: false}, eval.BackoffStatus(ctx, nil, now))
	assert.Equal(t, NodeGroupScalingSafety{}, eval.NodeGroupScaleUpSafety(ctx, obs, nil, now))
	assert.Equal(t, NodeGroupScalingSafety{SafeToScale: true, Healthy: true}, eval.NodeGroupScaleUpSafety(ctx, obs, ng1, now))

	// Non-nil backoff with nil templateNodeInfoRegistry.
	evalNoReg := NewEvaluator(EvaluatorConfig{Backoff: newTestBackoff()})
	evalNoReg.BackoffNodeGroup(ctx, ng1, cloudprovider.InstanceErrorInfo{}, now)
	assert.Equal(t, backoff.Status{IsBackedOff: false}, evalNoReg.BackoffStatus(ctx, ng1, now))
}

func TestEvaluatorConcurrentAccess(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 100, 5)
	ng1 := provider.GetNodeGroup("ng1")

	tracker := scaleup.NewTracker(scaleup.Config{
		ProvisionTimeGetter: stubProvisionTimeGetter{d: 15 * time.Minute},
	})
	node := BuildTestNode("ng1-1", 1000, 1000)
	registry := &stubTemplateNodeInfoRegistry{
		nodeInfos: map[string]*framework.NodeInfo{
			"ng1": framework.NewNodeInfo(node, nil),
		},
	}

	eval := NewEvaluator(EvaluatorConfig{
		Config: Config{
			MaxTotalUnreadyPercentage: 10,
			OkTotalUnreadyCount:       1,
		},
		ScaleUpTracker:           tracker,
		Backoff:                  newTestBackoff(),
		TemplateNodeInfoRegistry: registry,
	})

	obs := &observer.Observation{
		TotalNodes:  5,
		TargetSizes: map[string]int{"ng1": 5},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng1": {Ready: []string{"n1", "n2", "n3"}},
		},
		TotalReadiness: observer.Readiness{
			Ready:   []string{"n1", "n2", "n3"},
			Unready: []string{"n4"},
		},
	}

	errInfo := cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OtherErrorClass,
		ErrorCode:    "TIMEOUT",
		ErrorMessage: "timed out",
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				ts := baseTime.Add(time.Duration(j) * time.Second)
				_ = eval.IsClusterHealthy(obs)
				_ = eval.IsNodeGroupHealthy(ctx, obs, "ng1")
				_ = eval.IsNodeGroupRegistered(obs, "ng1")
				_ = eval.BackoffStatus(ctx, ng1, ts)
				_ = eval.NodeGroupScaleUpSafety(ctx, obs, ng1, ts)
				if id%2 == 0 {
					tracker.RegisterScaleUp(ctx, ng1, 1, ts)
					tracker.RegisterScaleUp(ctx, ng1, -1, ts)
				} else {
					eval.BackoffNodeGroup(ctx, ng1, errInfo, ts)
					eval.RemoveStaleBackoffData(ts.Add(4 * time.Hour))
				}
			}
		}(i)
	}
	wg.Wait()
}
