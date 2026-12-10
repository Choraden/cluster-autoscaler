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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/health"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleup"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupconfig"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/store"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/annotations"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

type mapTemplateRegistry struct {
	nodeInfos map[string]*framework.NodeInfo
}

func (m *mapTemplateRegistry) GetNodeInfo(id string) (*framework.NodeInfo, bool) {
	ni, ok := m.nodeInfos[id]
	return ni, ok
}

type countingCloudProvider struct {
	cloudprovider.CloudProvider
	nodeGroupsCalls atomic.Int64
}

func (c *countingCloudProvider) NodeGroups(ctx context.Context) []cloudprovider.NodeGroup {
	c.nodeGroupsCalls.Add(1)
	return c.CloudProvider.NodeGroups(ctx)
}

type errRemoveSnapshot struct {
	clustersnapshot.ClusterSnapshot
	removeErr map[string]error
}

func (s *errRemoveSnapshot) RemoveNodeInfo(ctx context.Context, nodeName string) error {
	if err, ok := s.removeErr[nodeName]; ok {
		return err
	}
	return s.ClusterSnapshot.RemoveNodeInfo(ctx, nodeName)
}

func newTestBackoff() backoff.Backoff {
	return backoff.NewIdBasedExponentialBackoff(5*time.Minute, 30*time.Minute, 3*time.Hour)
}

func newTestConfigProcessor() nodegroupconfig.NodeGroupConfigProcessor {
	return nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{
		MaxNodeProvisionTime: 15 * time.Minute,
		MaxNodeStartupTime:   15 * time.Minute,
	})
}

func TestUpcomingNodes_BackedVsUnbacked(t *testing.T) {
	const ngID = "ng1"

	testCases := []struct {
		name                string
		targetSize          int
		omitTargetSize      bool
		readyNodes          int
		notStartedNodes     int
		unregisteredNodes   int
		scaleUpRequestDelta int
		backedOff           bool
		wantUpcoming        int
		wantRegistered      []string
	}{
		{
			name:            "CA restart during node startup: NotStarted node without scale-up request is upcoming",
			targetSize:      1,
			notStartedNodes: 1,
			wantUpcoming:    1,
			wantRegistered:  []string{"ng1-not-started-0"},
		},
		{
			name:              "CA restart during VM provisioning: Unregistered instance without scale-up request is upcoming",
			targetSize:        1,
			unregisteredNodes: 1,
			wantUpcoming:      1,
		},
		{
			name:              "CA restart: backed nodes counted, unbacked delta skipped without scale-up request",
			targetSize:        5,
			readyNodes:        1,
			notStartedNodes:   1,
			unregisteredNodes: 1,
			wantUpcoming:      2,
			wantRegistered:    []string{"ng1-not-started-0"},
		},
		{
			name:       "unbacked delta without scale-up request is skipped",
			targetSize: 3,
			readyNodes: 1,
		},
		{
			name:                "unbacked delta with active scale-up request is counted",
			targetSize:          3,
			readyNodes:          1,
			scaleUpRequestDelta: 2,
			wantUpcoming:        2,
		},
		{
			name:                "backed nodes and unbacked delta with active scale-up request are all counted",
			targetSize:          5,
			readyNodes:          1,
			notStartedNodes:     1,
			unregisteredNodes:   1,
			scaleUpRequestDelta: 4,
			wantUpcoming:        4,
			wantRegistered:      []string{"ng1-not-started-0"},
		},
		{
			name:                "backed-off group: unbacked delta skipped even with active scale-up request",
			targetSize:          3,
			readyNodes:          1,
			scaleUpRequestDelta: 2,
			backedOff:           true,
		},
		{
			name:                "backed-off group: backed nodes counted, unbacked delta skipped",
			targetSize:          5,
			readyNodes:          1,
			notStartedNodes:     1,
			unregisteredNodes:   1,
			scaleUpRequestDelta: 4,
			backedOff:           true,
			wantUpcoming:        2,
			wantRegistered:      []string{"ng1-not-started-0"},
		},
		{
			name:                "unknown target size is skipped",
			omitTargetSize:      true,
			notStartedNodes:     1,
			scaleUpRequestDelta: 2,
		},
		{
			name:       "ready nodes exceed target size (negative upcoming) is skipped",
			targetSize: 1,
			readyNodes: 3,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now()

			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup(ngID, 0, 10, tc.targetSize)
			ng := provider.GetNodeGroup(ngID)

			var readyNames, notStartedNames, unregisteredNames []string
			for i := 0; i < tc.readyNodes; i++ {
				readyNames = append(readyNames, fmt.Sprintf("%s-ready-%d", ngID, i))
			}
			for i := 0; i < tc.notStartedNodes; i++ {
				notStartedNames = append(notStartedNames, fmt.Sprintf("%s-not-started-%d", ngID, i))
			}
			for i := 0; i < tc.unregisteredNodes; i++ {
				unregisteredNames = append(unregisteredNames, fmt.Sprintf("%s-unregistered-%d", ngID, i))
			}

			obs := &observer.Observation{
				Time:              now,
				RunningNodeGroups: []cloudprovider.NodeGroup{ng},
				AllNodeGroups:     []cloudprovider.NodeGroup{ng},
				NodeGroupsByID:    map[string]cloudprovider.NodeGroup{ngID: ng},
				TargetSizes:       map[string]int{},
				PerNodeGroupReadiness: map[string]observer.Readiness{
					ngID: {
						Ready:        readyNames,
						NotStarted:   notStartedNames,
						Unregistered: unregisteredNames,
						Time:         now,
					},
				},
			}
			if !tc.omitTargetSize {
				obs.TargetSizes[ngID] = tc.targetSize
			} else {
				obs.UnknownTargetSizes = map[string]bool{ngID: true}
			}

			tracker := scaleup.NewTracker(scaleup.Config{ProvisionTimeGetter: newTestConfigProcessor()})
			if tc.scaleUpRequestDelta > 0 {
				tracker.RegisterScaleUp(ctx, ng, tc.scaleUpRequestDelta, now)
			}

			templateReg := &mapTemplateRegistry{
				nodeInfos: map[string]*framework.NodeInfo{
					ngID: framework.NewTestNodeInfo(test.BuildTestNode("ng1-tmpl", 1000, 1000)),
				},
			}
			evaluator := health.NewEvaluator(health.EvaluatorConfig{
				ScaleUpTracker:           tracker,
				Backoff:                  newTestBackoff(),
				TemplateNodeInfoRegistry: templateReg,
			})
			if tc.backedOff {
				evaluator.BackoffNodeGroup(ctx, ng, cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
					ErrorCode:    "STOCKOUT",
					ErrorMessage: "zone is out of resources",
				}, now)
			}

			countingCP := &countingCloudProvider{CloudProvider: provider}
			injector := NewInjector(Config{
				CloudProvider:   countingCP,
				ScaleUpTracker:  tracker,
				HealthEvaluator: evaluator,
			})

			upcomingCounts, registeredNames := injector.UpcomingNodes(ctx, obs, now)

			// Zero cloud provider RPCs when Observation is non-nil.
			assert.Equal(t, int64(0), countingCP.nodeGroupsCalls.Load())

			if tc.wantUpcoming == 0 {
				assert.NotContains(t, upcomingCounts, ngID)
				assert.NotContains(t, registeredNames, ngID)
				return
			}

			assert.Equal(t, tc.wantUpcoming, upcomingCounts[ngID])
			assert.ElementsMatch(t, tc.wantRegistered, registeredNames[ngID])

			// Verify returned registeredNames slice is cloned and does not alias Observation.
			if len(registeredNames[ngID]) > 0 {
				orig := obs.PerNodeGroupReadiness[ngID].NotStarted[0]
				registeredNames[ngID][0] = "mutated"
				assert.Equal(t, orig, obs.PerNodeGroupReadiness[ngID].NotStarted[0])
			}
		})
	}
}

func TestUpcomingNodes_AsyncUpcomingNodeGroups(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	t.Run("with non-nil observation uses UpcomingNodeGroupTargets with zero cloud RPCs", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddUpcomingNodeGroup("async-1", 0, 10, 3)
		provider.AddUpcomingNodeGroup("async-zero", 0, 10, 0)
		countingCP := &countingCloudProvider{CloudProvider: provider}

		injector := NewInjector(Config{
			CloudProvider: countingCP,
		}, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"async-1": true, "async-zero": true},
		}))

		obs := &observer.Observation{
			Time: now,
			UpcomingNodeGroupTargets: map[string]int{
				"async-1":    3,
				"async-zero": 0,
				"async-neg":  -1,
			},
		}

		counts, registered := injector.UpcomingNodes(ctx, obs, now)
		assert.Equal(t, int64(0), countingCP.nodeGroupsCalls.Load())
		assert.Equal(t, map[string]int{"async-1": 3, "async-zero": 0}, counts)
		assert.Empty(t, registered)
	})

	t.Run("with nil observation falls back to CloudProvider for async upcoming groups only", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddUpcomingNodeGroup("async-1", 0, 10, 2)
		provider.AddNodeGroup("running-1", 0, 10, 4)
		countingCP := &countingCloudProvider{CloudProvider: provider}

		injector := NewInjector(Config{
			CloudProvider: countingCP,
		}, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"async-1": true},
		}))

		counts, registered := injector.UpcomingNodes(ctx, nil, now)
		assert.Equal(t, int64(1), countingCP.nodeGroupsCalls.Load())
		assert.Equal(t, map[string]int{"async-1": 2}, counts)
		assert.Empty(t, registered)
	})
}

func TestInject(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	t.Run("injects placeholders with DRA, CSI, and DaemonSet pods and removes NotStarted nodes", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 3)
		provider.AddNodeGroup("ng-missing-tmpl", 0, 10, 2)
		provider.AddUpcomingNodeGroup("async-ng", 0, 10, 1)

		ng1 := provider.GetNodeGroup("ng1")
		ngMissing := provider.GetNodeGroup("ng-missing-tmpl")
		ngAsync := provider.GetNodeGroup("async-ng")

		readyNode := test.BuildTestNode("ng1-ready-0", 1000, 1000)
		test.SetNodeReadyState(readyNode, true, now.Add(-time.Hour))
		notStartedNode := test.BuildTestNode("ng1-not-started-0", 1000, 1000)
		test.SetNodeReadyState(notStartedNode, false, now.Add(-time.Minute))

		// Build rich template with DRA LocalResourceSlices, CSINode, and a DaemonSet pod.
		tmplNodeName := "ng1-template"
		tmplNode := test.BuildTestNode(tmplNodeName, 2000, 4000)
		test.SetNodeReadyState(tmplNode, true, now)
		dsPod := test.BuildTestPod("ds-agent", 100, 100, test.WithNodeName(tmplNodeName))
		dsPod.UID = "ds-pod-uid"
		slices := []*resourceapi.ResourceSlice{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "ng1-slice", UID: "slice-uid-1"},
				Spec: resourceapi.ResourceSliceSpec{
					Driver:   "gpu.example.com",
					NodeName: &tmplNodeName,
					Pool: resourceapi.ResourcePool{
						Name:               "ng1-pool",
						ResourceSliceCount: 1,
					},
				},
			},
		}
		tmplNodeInfo := framework.NewNodeInfo(tmplNode, slices, framework.NewPodInfo(dsPod, nil))
		tmplNodeInfo.SetCSINode(&storagev1.CSINode{
			ObjectMeta: metav1.ObjectMeta{Name: tmplNodeName, UID: "csi-uid-1"},
			Spec: storagev1.CSINodeSpec{
				Drivers: []storagev1.CSINodeDriver{{Name: "pd.csi.storage.gke.io", NodeID: tmplNodeName}},
			},
		})

		asyncTmplNode := test.BuildTestNode("async-template", 1000, 1000)
		test.SetNodeReadyState(asyncTmplNode, true, now)
		asyncTmplInfo := framework.NewTestNodeInfo(asyncTmplNode)

		obs := &observer.Observation{
			Time:              now,
			RunningNodeGroups: []cloudprovider.NodeGroup{ng1, ngMissing},
			AllNodeGroups:     []cloudprovider.NodeGroup{ng1, ngMissing, ngAsync},
			NodeGroupsByID: map[string]cloudprovider.NodeGroup{
				"ng1":             ng1,
				"ng-missing-tmpl": ngMissing,
				"async-ng":        ngAsync,
			},
			TargetSizes: map[string]int{
				"ng1":             3,
				"ng-missing-tmpl": 2,
			},
			UpcomingNodeGroupTargets: map[string]int{
				"async-ng": 1,
			},
			PerNodeGroupReadiness: map[string]observer.Readiness{
				"ng1": {
					Ready:      []string{readyNode.Name},
					NotStarted: []string{notStartedNode.Name},
					Time:       now,
				},
			},
		}

		tracker := scaleup.NewTracker(scaleup.Config{ProvisionTimeGetter: newTestConfigProcessor()})
		tracker.RegisterScaleUp(ctx, ng1, 2, now)
		tracker.RegisterScaleUp(ctx, ngMissing, 2, now)

		countingCP := &countingCloudProvider{CloudProvider: provider}
		injector := NewInjector(Config{
			CloudProvider:  countingCP,
			ScaleUpTracker: tracker,
		}, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"async-ng": true},
		}))

		snapshot := testsnapshot.NewCustomTestSnapshotOrDie(t, store.NewDeltaSnapshotStore())
		clustersnapshot.InitializeClusterSnapshotOrDie(t, snapshot, []*apiv1.Node{readyNode, notStartedNode}, nil)

		res, err := injector.Inject(ctx, snapshot, InjectRequest{
			Observation: obs,
			AllNodes:    []*apiv1.Node{readyNode, notStartedNode},
			TemplateNodeInfos: map[string]*framework.NodeInfo{
				"ng1":      tmplNodeInfo,
				"async-ng": asyncTmplInfo,
				// "ng-missing-tmpl" intentionally omitted -> should log & skip.
			},
			Now: now,
		})
		require.NoError(t, err)

		// Zero cloud provider RPCs when Observation is provided.
		assert.Equal(t, int64(0), countingCP.nodeGroupsCalls.Load())

		// 2 upcoming for ng1 + 1 for async-ng = 3 injected nodes.
		require.Len(t, res.InjectedNodes, 3)
		injectedNames := make(map[string]*apiv1.Node, len(res.InjectedNodes))
		for _, n := range res.InjectedNodes {
			assert.Equal(t, "true", n.Annotations[annotations.NodeUpcomingAnnotation])
			injectedNames[n.Name] = n
		}
		assert.Contains(t, injectedNames, "ng1-template-upcoming-0")
		assert.Contains(t, injectedNames, "ng1-template-upcoming-1")
		assert.Contains(t, injectedNames, "async-template-upcoming-0")

		// Verify sanitized DRA LocalResourceSlices, CSINode, and DaemonSet pods in snapshot.
		for _, placeholderName := range []string{"ng1-template-upcoming-0", "ng1-template-upcoming-1"} {
			ni, getErr := snapshot.GetNodeInfo(placeholderName)
			require.NoError(t, getErr)
			require.Len(t, ni.LocalResourceSlices, 1)
			assert.NotEqual(t, "ng1-slice", ni.LocalResourceSlices[0].Name)
			require.NotNil(t, ni.LocalResourceSlices[0].Spec.NodeName)
			assert.Equal(t, placeholderName, *ni.LocalResourceSlices[0].Spec.NodeName)

			require.NotNil(t, ni.CSINode)
			assert.Equal(t, placeholderName, ni.CSINode.Name)
			assert.NotEqual(t, tmplNodeInfo.CSINode.UID, ni.CSINode.UID)

			require.Len(t, ni.Pods(), 1)
			assert.Equal(t, placeholderName, ni.Pods()[0].Spec.NodeName)
			assert.NotEqual(t, dsPod.Name, ni.Pods()[0].Name)
		}

		// NotStarted node removed from FilteredAllNodes and from ClusterSnapshot.
		assert.Equal(t, []string{notStartedNode.Name}, res.RemovedNotStarted)
		require.Len(t, res.FilteredAllNodes, 1)
		assert.Equal(t, readyNode.Name, res.FilteredAllNodes[0].Name)

		_, err = snapshot.GetNodeInfo(notStartedNode.Name)
		assert.ErrorIs(t, err, clustersnapshot.ErrNodeNotFound)
		_, err = snapshot.GetNodeInfo(readyNode.Name)
		assert.NoError(t, err)
	})

	t.Run("tolerates ErrNodeNotFound when removing NotStarted node from snapshot", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)
		ng1 := provider.GetNodeGroup("ng1")

		notStartedNode := test.BuildTestNode("ng1-not-started-0", 1000, 1000)
		tmplNode := test.BuildTestNode("ng1-tmpl", 1000, 1000)

		obs := &observer.Observation{
			Time:              now,
			RunningNodeGroups: []cloudprovider.NodeGroup{ng1},
			NodeGroupsByID:    map[string]cloudprovider.NodeGroup{"ng1": ng1},
			TargetSizes:       map[string]int{"ng1": 1},
			PerNodeGroupReadiness: map[string]observer.Readiness{
				"ng1": {NotStarted: []string{notStartedNode.Name}, Time: now},
			},
		}

		injector := NewInjector(Config{CloudProvider: provider})
		snapshot := testsnapshot.NewTestSnapshotOrDie(t)
		// Snapshot intentionally does NOT contain notStartedNode.

		res, err := injector.Inject(ctx, snapshot, InjectRequest{
			Observation:       obs,
			AllNodes:          []*apiv1.Node{notStartedNode},
			TemplateNodeInfos: map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(tmplNode)},
			Now:               now,
		})
		require.NoError(t, err)
		assert.Len(t, res.InjectedNodes, 1)
		assert.Empty(t, res.FilteredAllNodes)
		assert.Equal(t, []string{notStartedNode.Name}, res.RemovedNotStarted)
	})

	t.Run("propagates non-ErrNodeNotFound error from RemoveNodeInfo", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)
		ng1 := provider.GetNodeGroup("ng1")

		notStartedNode := test.BuildTestNode("ng1-not-started-0", 1000, 1000)
		tmplNode := test.BuildTestNode("ng1-tmpl", 1000, 1000)

		obs := &observer.Observation{
			Time:              now,
			RunningNodeGroups: []cloudprovider.NodeGroup{ng1},
			NodeGroupsByID:    map[string]cloudprovider.NodeGroup{"ng1": ng1},
			TargetSizes:       map[string]int{"ng1": 1},
			PerNodeGroupReadiness: map[string]observer.Readiness{
				"ng1": {NotStarted: []string{notStartedNode.Name}, Time: now},
			},
		}

		boom := errors.New("unexpected snapshot removal failure")
		snapshot := &errRemoveSnapshot{
			ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t),
			removeErr:       map[string]error{notStartedNode.Name: boom},
		}

		injector := NewInjector(Config{CloudProvider: provider})
		_, err := injector.Inject(ctx, snapshot, InjectRequest{
			Observation:       obs,
			AllNodes:          []*apiv1.Node{notStartedNode},
			TemplateNodeInfos: map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(tmplNode)},
			Now:               now,
		})
		assert.ErrorIs(t, err, boom)
	})

	t.Run("returns error when snapshot is nil", func(t *testing.T) {
		injector := NewInjector(Config{})
		_, err := injector.Inject(ctx, nil, InjectRequest{})
		assert.Error(t, err)
	})
}

func TestInjectSalvo(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	t.Run("injects salvo placeholders and schedules HandledPods ONLY onto newly injected nodes", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 2)
		ng1 := provider.GetNodeGroup("ng1")
		countingCP := &countingCloudProvider{CloudProvider: provider}

		// Pre-existing empty huge node and an earlier salvo-0 node in snapshot.
		preExisting := test.BuildTestNode("existing-huge", 10000, 10000)
		test.SetNodeReadyState(preExisting, true, now)

		tmplNode := test.BuildTestNode("ng1-tmpl", 1000, 1000)
		test.SetNodeReadyState(tmplNode, true, now)
		templates := map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(tmplNode)}
		nodeGroupsByID := map[string]cloudprovider.NodeGroup{"ng1": ng1}

		snapshot := testsnapshot.NewCustomTestSnapshotOrDie(t, store.NewDeltaSnapshotStore())
		clustersnapshot.InitializeClusterSnapshotOrDie(t, snapshot, []*apiv1.Node{preExisting}, nil)

		injector := NewInjector(Config{CloudProvider: countingCP})

		// Salvo 0 injects 1 node with no handled pods (leaves it empty in snapshot).
		salvo0Nodes, err := injector.InjectSalvo(ctx, snapshot, SalvoInjectRequest{
			SalvoIndex:        0,
			Counts:            map[string]int{"ng1": 1},
			TemplateNodeInfos: templates,
			NodeGroupsByID:    nodeGroupsByID,
		})
		require.NoError(t, err)
		require.Len(t, salvo0Nodes, 1)
		assert.Equal(t, "ng1-tmpl-0-salvo-0", salvo0Nodes[0].Name)
		assert.Equal(t, "true", salvo0Nodes[0].Annotations[annotations.NodeUpcomingAnnotation])

		// Salvo 1 injects 1 node and schedules p1; p1 MUST land on salvo-1 node, not existing-huge or salvo-0.
		p1 := test.BuildTestPod("p1", 500, 500)
		salvo1Nodes, err := injector.InjectSalvo(ctx, snapshot, SalvoInjectRequest{
			SalvoIndex:        1,
			Counts:            map[string]int{"ng1": 1},
			HandledPods:       []*apiv1.Pod{p1},
			TemplateNodeInfos: templates,
			NodeGroupsByID:    nodeGroupsByID,
		})
		require.NoError(t, err)
		require.Len(t, salvo1Nodes, 1)
		assert.Equal(t, "ng1-tmpl-0-salvo-1", salvo1Nodes[0].Name)

		// Zero cloud provider RPCs when NodeGroupsByID is supplied.
		assert.Equal(t, int64(0), countingCP.nodeGroupsCalls.Load())

		// Verify p1 was scheduled ONLY onto the salvo-1 node.
		existingInfo, err := snapshot.GetNodeInfo(preExisting.Name)
		require.NoError(t, err)
		assert.Empty(t, existingInfo.Pods())

		salvo0Info, err := snapshot.GetNodeInfo(salvo0Nodes[0].Name)
		require.NoError(t, err)
		assert.Empty(t, salvo0Info.Pods())

		salvo1Info, err := snapshot.GetNodeInfo(salvo1Nodes[0].Name)
		require.NoError(t, err)
		require.Len(t, salvo1Info.Pods(), 1)
		assert.Equal(t, "p1", salvo1Info.Pods()[0].Name)
	})

	t.Run("falls back to CloudProvider when NodeGroupsByID is nil", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)
		countingCP := &countingCloudProvider{CloudProvider: provider}

		tmplNode := test.BuildTestNode("ng1-tmpl", 1000, 1000)
		test.SetNodeReadyState(tmplNode, true, now)

		snapshot := testsnapshot.NewTestSnapshotOrDie(t)
		injector := NewInjector(Config{CloudProvider: countingCP})

		nodes, err := injector.InjectSalvo(ctx, snapshot, SalvoInjectRequest{
			SalvoIndex:        0,
			Counts:            map[string]int{"ng1": 1},
			TemplateNodeInfos: map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(tmplNode)},
		})
		require.NoError(t, err)
		assert.Len(t, nodes, 1)
		assert.Equal(t, int64(1), countingCP.nodeGroupsCalls.Load())
	})

	t.Run("returns error on missing template", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)

		snapshot := testsnapshot.NewTestSnapshotOrDie(t)
		injector := NewInjector(Config{CloudProvider: provider})

		_, err := injector.InjectSalvo(ctx, snapshot, SalvoInjectRequest{
			SalvoIndex:        0,
			Counts:            map[string]int{"ng1": 1},
			TemplateNodeInfos: map[string]*framework.NodeInfo{},
			NodeGroupsByID:    map[string]cloudprovider.NodeGroup{"ng1": provider.GetNodeGroup("ng1")},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to find template node info")
	})

	t.Run("returns error on non-positive count", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)
		tmplNode := test.BuildTestNode("ng1-tmpl", 1000, 1000)

		snapshot := testsnapshot.NewTestSnapshotOrDie(t)
		injector := NewInjector(Config{CloudProvider: provider})

		for _, badCount := range []int{0, -2} {
			_, err := injector.InjectSalvo(ctx, snapshot, SalvoInjectRequest{
				SalvoIndex:        2,
				Counts:            map[string]int{"ng1": badCount},
				TemplateNodeInfos: map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(tmplNode)},
				NodeGroupsByID:    map[string]cloudprovider.NodeGroup{"ng1": provider.GetNodeGroup("ng1")},
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "non-positive number of nodes")
		}
	})

	t.Run("returns error when handled pod cannot fit on newly injected salvo nodes even if pre-existing node has room", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)

		preExisting := test.BuildTestNode("existing-huge", 10000, 10000)
		test.SetNodeReadyState(preExisting, true, now)

		smallTmpl := test.BuildTestNode("ng1-small", 500, 500)
		test.SetNodeReadyState(smallTmpl, true, now)

		hugePod := test.BuildTestPod("huge-pod", 2000, 2000)

		snapshot := testsnapshot.NewTestSnapshotOrDie(t)
		clustersnapshot.InitializeClusterSnapshotOrDie(t, snapshot, []*apiv1.Node{preExisting}, nil)

		injector := NewInjector(Config{CloudProvider: provider})
		_, err := injector.InjectSalvo(ctx, snapshot, SalvoInjectRequest{
			SalvoIndex:        0,
			Counts:            map[string]int{"ng1": 1},
			HandledPods:       []*apiv1.Pod{hugePod},
			TemplateNodeInfos: map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(smallTmpl)},
			NodeGroupsByID:    map[string]cloudprovider.NodeGroup{"ng1": provider.GetNodeGroup("ng1")},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "couldn't schedule triggering pod")
	})

	t.Run("returns error when snapshot is nil", func(t *testing.T) {
		injector := NewInjector(Config{})
		_, err := injector.InjectSalvo(ctx, nil, SalvoInjectRequest{})
		assert.Error(t, err)
	})
}

func TestUpcomingNodes_ConcurrentRace(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 4)
	ng1 := provider.GetNodeGroup("ng1")

	readyNode := test.BuildTestNode("ng1-ready-0", 1000, 1000)
	readyNode.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
	test.SetNodeReadyState(readyNode, true, now.Add(-time.Hour))
	provider.AddNode("ng1", readyNode)

	notStartedNode := test.BuildTestNode("ng1-not-started-0", 1000, 1000)
	notStartedNode.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
	test.SetNodeReadyState(notStartedNode, false, now.Add(-time.Minute))
	provider.AddNode("ng1", notStartedNode)

	cfgProc := newTestConfigProcessor()
	clusterObserver := observer.New(observer.Config{
		CloudProvider: provider,
		TimeoutConfig: cfgProc,
	})
	tracker := scaleup.NewTracker(scaleup.Config{ProvisionTimeGetter: cfgProc})
	templateReg := &mapTemplateRegistry{
		nodeInfos: map[string]*framework.NodeInfo{
			"ng1": framework.NewTestNodeInfo(test.BuildTestNode("ng1-tmpl", 1000, 1000)),
		},
	}
	evaluator := health.NewEvaluator(health.EvaluatorConfig{
		ScaleUpTracker:           tracker,
		Backoff:                  newTestBackoff(),
		TemplateNodeInfoRegistry: templateReg,
	})
	injector := NewInjector(Config{
		CloudProvider:   provider,
		ScaleUpTracker:  tracker,
		HealthEvaluator: evaluator,
	})

	nodes := []*apiv1.Node{readyNode, notStartedNode}
	_, err := clusterObserver.Observe(ctx, nodes, now)
	require.NoError(t, err)

	const iterations = 100
	var wg sync.WaitGroup
	wg.Add(4)

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			counts, registered := injector.UpcomingNodes(ctx, clusterObserver.Latest(), now.Add(time.Duration(i)*time.Second))
			assert.GreaterOrEqual(t, counts["ng1"], 1)
			assert.Equal(t, []string{notStartedNode.Name}, registered["ng1"])
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			if i%2 == 0 {
				tracker.RegisterScaleUp(ctx, ng1, 2, now.Add(time.Duration(i)*time.Second))
			} else {
				tracker.RegisterScaleUp(ctx, ng1, -2, now.Add(time.Duration(i)*time.Second))
			}
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			_, obsErr := clusterObserver.Observe(ctx, nodes, now.Add(time.Duration(i)*time.Second))
			assert.NoError(t, obsErr)
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			ts := now.Add(time.Duration(i) * time.Second)
			if i%5 == 0 {
				evaluator.BackoffNodeGroup(ctx, ng1, cloudprovider.InstanceErrorInfo{
					ErrorClass: cloudprovider.OutOfResourcesErrorClass,
					ErrorCode:  "STOCKOUT",
				}, ts)
			}
			evaluator.RemoveStaleBackoffData(ts)
		}
	}()

	wg.Wait()
}
