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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type stubTimeoutConfig struct {
	defaultProvision time.Duration
	defaultStartup   time.Duration
	provisionByNG    map[string]time.Duration
	provisionErrByNG map[string]error
	startupByNG      map[string]time.Duration
	startupErrByNG   map[string]error
}

func (s *stubTimeoutConfig) GetMaxNodeProvisionTime(_ context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	if err, ok := s.provisionErrByNG[ng.Id()]; ok {
		return 0, err
	}
	if d, ok := s.provisionByNG[ng.Id()]; ok {
		return d, nil
	}
	return s.defaultProvision, nil
}

func (s *stubTimeoutConfig) GetMaxNodeStartupTime(_ context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	if err, ok := s.startupErrByNG[ng.Id()]; ok {
		return 0, err
	}
	if d, ok := s.startupByNG[ng.Id()]; ok {
		return d, nil
	}
	return s.defaultStartup, nil
}

type stubInstancesCache struct {
	mu               sync.Mutex
	instances        map[string][]cloudprovider.Instance
	getErr           error
	getCalls         int
	invalidatedNGIDs []string
	refreshCalls     int
	startCalls       int
	startInterrupt   chan struct{}
}

func (s *stubInstancesCache) GetCloudProviderNodeInstances(_ context.Context) (map[string][]cloudprovider.Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCalls++
	if s.getErr != nil {
		return nil, s.getErr
	}
	return s.instances, nil
}

func (s *stubInstancesCache) InvalidateCacheEntry(_ context.Context, ng cloudprovider.NodeGroup) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.invalidatedNGIDs = append(s.invalidatedNGIDs, ng.Id())
}

func (s *stubInstancesCache) Refresh(_ context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refreshCalls++
}

func (s *stubInstancesCache) Start(interrupt chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startCalls++
	s.startInterrupt = interrupt
}

func TestNilObservationMethods(t *testing.T) {
	var obs *Observation

	upcoming, ok := obs.UpcomingNodeCount("ng1")
	assert.False(t, ok)
	assert.Equal(t, 0, upcoming)

	cur, target := obs.AutoscaledNodesCount()
	assert.Equal(t, 0, cur)
	assert.Equal(t, 0, target)

	unreg := obs.UnregisteredNodesList()
	assert.NotNil(t, unreg)
	assert.Empty(t, unreg)

	errs := obs.CreatedNodesWithErrors()
	assert.NotNil(t, errs)
	assert.Empty(t, errs)

	allTargets := obs.AllTargetSizes()
	assert.NotNil(t, allTargets)
	assert.Empty(t, allTargets)
}

func TestObservationQueryMethods(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	errInfo := &cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "QUOTA",
		ErrorMessage: "quota exceeded",
	}

	obs := &Observation{
		Time: now,
		TargetSizes: map[string]int{
			"ng1": 5,
			"ng2": 2,
			"ng3": 3, // No readiness entry yet.
		},
		UpcomingNodeGroupTargets: map[string]int{
			"async-ng": 4,
		},
		PerNodeGroupReadiness: map[string]Readiness{
			"ng1": {
				Registered:       []string{"n1", "n2", "n3"},
				Ready:            []string{"n1"},
				NotStarted:       []string{"n2"},
				Suspended:        []string{"n3"},
				LongUnregistered: []string{"u-long"},
			},
			"ng2": {
				Registered: []string{"m1", "m2", "m3"},
				Ready:      []string{"m1", "m2"},
				Unready:    []string{"m3"},
			},
		},
		UnregisteredNodes: map[string]UnregisteredNode{
			"u1": {Node: FakeNode(cloudprovider.Instance{Id: "u1"}, cloudprovider.FakeNodeUnregistered), UnregisteredSince: now},
			"u2": {Node: FakeNode(cloudprovider.Instance{Id: "u2"}, cloudprovider.FakeNodeUnregistered), UnregisteredSince: now.Add(-time.Minute)},
		},
		Instances: map[string][]cloudprovider.Instance{
			"ng1": {
				{Id: "i-nil", Status: nil},
				{Id: "i-ok", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
				{Id: "i-err", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating, ErrorInfo: errInfo}},
				{Id: "i-run-err", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning, ErrorInfo: errInfo}},
				{Id: "i-del-err", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting, ErrorInfo: errInfo}},
			},
		},
	}

	// ng1: target 5 - (1 ready + 0 unready + 1 suspended + 1 longUnregistered) = 2
	u, ok := obs.UpcomingNodeCount("ng1")
	assert.True(t, ok)
	assert.Equal(t, 2, u)

	// ng2: target 2 - (2 ready + 1 unready) = -1 (preserves signed negative result)
	u, ok = obs.UpcomingNodeCount("ng2")
	assert.True(t, ok)
	assert.Equal(t, -1, u)

	// ng3: no readiness entry -> returns targetSize
	u, ok = obs.UpcomingNodeCount("ng3")
	assert.True(t, ok)
	assert.Equal(t, 3, u)

	// unknown / async group -> not in TargetSizes
	u, ok = obs.UpcomingNodeCount("async-ng")
	assert.False(t, ok)
	assert.Equal(t, 0, u)

	// AutoscaledNodesCount: current = (3-1) + (3-0) = 5; target = 5 + 2 + 3 = 10 (excludes async-ng)
	cur, target := obs.AutoscaledNodesCount()
	assert.Equal(t, 5, cur)
	assert.Equal(t, 10, target)

	// UnregisteredNodesList
	unregList := obs.UnregisteredNodesList()
	assert.Len(t, unregList, 2)

	// CreatedNodesWithErrors
	createdErrs := obs.CreatedNodesWithErrors()
	require.Len(t, createdErrs, 1)
	require.Len(t, createdErrs["ng1"], 1)
	assert.Equal(t, "i-err", createdErrs["ng1"][0].Name)
	assert.Equal(t, cloudprovider.FakeNodeCreateError, createdErrs["ng1"][0].Annotations[cloudprovider.FakeNodeReasonAnnotation])

	// AllTargetSizes merges TargetSizes + UpcomingNodeGroupTargets into a fresh map
	allTargets := obs.AllTargetSizes()
	assert.Equal(t, map[string]int{
		"ng1":      5,
		"ng2":      2,
		"ng3":      3,
		"async-ng": 4,
	}, allTargets)
	allTargets["mutated"] = 999
	assert.NotContains(t, obs.TargetSizes, "mutated")
	assert.NotContains(t, obs.UpcomingNodeGroupTargets, "mutated")
}

func TestObserveDoesNotCallMinMaxOrExist(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	mockNG := &mockprovider.NodeGroup{}
	mockNG.On("Id").Return("mock-ng")
	mockNG.On("Autoprovisioned").Return(false)
	mockNG.On("TargetSize").Return(2, nil)
	mockNG.On("Nodes").Return([]cloudprovider.Instance{}, nil)
	// Deliberately do NOT mock MinSize, MaxSize, or Exist: testify mock panics if any is called.
	provider.InsertNodeGroup(mockNG)

	obs := New(Config{
		CloudProvider: provider,
		TimeoutConfig: &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime},
	})

	snap, err := obs.Observe(ctx, nil, now)
	require.NoError(t, err)
	assert.Equal(t, 2, snap.TargetSizes["mock-ng"])
	assert.Equal(t, 1, snap.AutoscaledNodeGroupsCount)
	assert.Equal(t, 0, snap.AutoprovisionedNodeGroupsCount)

	// RefreshTargetSizes must also never call MinSize, MaxSize, Exist, or Autoprovisioned.
	refreshed, err := obs.RefreshTargetSizes(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, refreshed.TargetSizes["mock-ng"])
	mockNG.AssertNumberOfCalls(t, "Autoprovisioned", 1)
}

func TestObserveAsyncUpcomingAndAutoprovisionedCounts(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("running-std", 0, 10, 3)
	provider.AddAutoprovisionedNodeGroup("running-nap", 0, 10, 2, "nap-type")
	provider.AddUpcomingNodeGroup("async-upcoming", 0, 10, 4)

	cache := &stubInstancesCache{instances: map[string][]cloudprovider.Instance{}}
	o := New(
		Config{
			CloudProvider: provider,
			TimeoutConfig: &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime},
		},
		WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"async-upcoming": true},
		}),
		WithNodeInstancesCache(cache),
	)

	snap, err := o.Observe(ctx, nil, now, WithInvalidateCacheForGroups("running-std", "async-upcoming", "nonexistent"))
	require.NoError(t, err)

	assert.Len(t, snap.AllNodeGroups, 3)
	assert.Len(t, snap.RunningNodeGroups, 2)
	assert.Len(t, snap.NodeGroupsByID, 3)
	assert.Equal(t, 1, snap.AutoscaledNodeGroupsCount)
	assert.Equal(t, 1, snap.AutoprovisionedNodeGroupsCount)
	assert.Equal(t, map[string]int{"running-std": 3, "running-nap": 2}, snap.TargetSizes)
	assert.Equal(t, map[string]int{"async-upcoming": 4}, snap.UpcomingNodeGroupTargets)
	assert.Equal(t, map[string]int{"running-std": 3, "running-nap": 2, "async-upcoming": 4}, snap.AllTargetSizes())
	assert.Empty(t, snap.UnknownTargetSizes)

	// Only running node groups in the invalidation set should be invalidated.
	assert.Equal(t, []string{"running-std"}, cache.invalidatedNGIDs)
}

func TestObservePartialAndTotalTargetSizeFailure(t *testing.T) {
	ctx := t.Context()
	t1 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)

	newFailingNG := func(id string) *mockprovider.NodeGroup {
		ng := &mockprovider.NodeGroup{}
		ng.On("Id").Return(id)
		ng.On("Autoprovisioned").Return(false)
		ng.On("TargetSize", mock.Anything).Return(0, fmt.Errorf("api failure on %s", id))
		ng.On("Nodes", mock.Anything).Return([]cloudprovider.Instance{}, nil)
		return ng
	}

	t.Run("partial failure continues and marks unknown running group", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("healthy", 1, 10, 5)
		provider.InsertNodeGroup(newFailingNG("broken"))

		o := New(Config{
			CloudProvider: provider,
			TimeoutConfig: &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime},
		})
		snap, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"healthy": 5}, snap.TargetSizes)
		assert.Equal(t, map[string]bool{"broken": true}, snap.UnknownTargetSizes)
		assert.Same(t, snap, o.Latest())
	})

	t.Run("running group fails but async upcoming succeeds does not abort", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.InsertNodeGroup(newFailingNG("broken-running"))
		provider.AddUpcomingNodeGroup("async-ok", 0, 10, 2)

		o := New(
			Config{
				CloudProvider: provider,
				TimeoutConfig: &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime},
			},
			WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
				IsUpcomingNodeGroup: map[string]bool{"async-ok": true},
			}),
		)
		snap, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)
		assert.Empty(t, snap.TargetSizes)
		assert.Equal(t, map[string]bool{"broken-running": true}, snap.UnknownTargetSizes)
		assert.Equal(t, map[string]int{"async-ok": 2}, snap.UpcomingNodeGroupTargets)
	})

	t.Run("total failure aborts without modifying latest or history", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ok", 1, 10, 1)
		unregNode := BuildTestNode("ok-unreg", 1000, 1000)
		provider.AddNode("ok", unregNode)

		o := New(Config{
			CloudProvider: provider,
			TimeoutConfig: &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime},
		})
		first, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)
		require.Same(t, first, o.Latest())

		// Replace provider node groups with only a failing group.
		failProvider := testprovider.NewTestCloudProviderBuilder().Build()
		failProvider.InsertNodeGroup(newFailingNG("broken-only"))
		o.cloudProvider = failProvider

		snap, err := o.Observe(ctx, nil, t2)
		assert.ErrorContains(t, err, "broken-only")
		assert.Nil(t, snap)
		// Latest and history must remain untouched.
		assert.Same(t, first, o.Latest())
		assert.Contains(t, o.unregisteredFirstSeen, "ok-unreg")
		assert.Equal(t, t1, o.unregisteredFirstSeen["ok-unreg"].UnregisteredSince)
	})

	t.Run("zero node groups succeeds", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		o := New(Config{
			CloudProvider: provider,
			TimeoutConfig: &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime},
		})
		snap, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)
		require.NotNil(t, snap)
		assert.Empty(t, snap.TargetSizes)
	})

	t.Run("instances cache error aborts without modifying latest or history", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 1, 10, 1)
		cache := &stubInstancesCache{
			instances: map[string][]cloudprovider.Instance{
				"ng1": {{Id: "inst-1"}},
			},
		}
		o := New(
			Config{
				CloudProvider: provider,
				TimeoutConfig: &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime},
			},
			WithNodeInstancesCache(cache),
		)
		first, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)

		cache.getErr = errors.New("cache backend unavailable")
		snap, err := o.Observe(ctx, nil, t2)
		assert.ErrorContains(t, err, "cache backend unavailable")
		assert.Nil(t, snap)
		assert.Same(t, first, o.Latest())
	})
}

func TestObserveHasInstanceFallback(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	taintedNode := BuildTestNode("tainted-node", 1000, 1000)
	SetNodeReadyState(taintedNode, true, now.Add(-time.Minute))
	taintedNode.Spec.Taints = []apiv1.Taint{{Key: taints.ToBeDeletedTaint, Effect: apiv1.TaintEffectNoSchedule}}

	untaintedNode := BuildTestNode("untainted-node", 1000, 1000)
	SetNodeReadyState(untaintedNode, true, now.Add(-time.Minute))

	for _, tc := range []struct {
		name        string
		hasInstance func(string) (bool, error)
		wantDeleted []string
	}{
		{
			name:        "ErrNotImplemented falls back to ToBeDeletedTaint",
			hasInstance: func(string) (bool, error) { return false, cloudprovider.ErrNotImplemented },
			wantDeleted: []string{"tainted-node"},
		},
		{
			name:        "transient error falls back to ToBeDeletedTaint",
			hasInstance: func(string) (bool, error) { return false, errors.New("throttled") },
			wantDeleted: []string{"tainted-node"},
		},
		{
			name: "explicit false marks node deleted regardless of taint",
			hasInstance: func(name string) (bool, error) {
				return name != "untainted-node", nil
			},
			wantDeleted: []string{"untainted-node"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().WithHasInstance(tc.hasInstance).Build()
			provider.AddNodeGroup("ng1", 0, 10, 2)
			provider.AddNode("ng1", taintedNode)
			provider.AddNode("ng1", untaintedNode)

			o := New(Config{
				CloudProvider: provider,
				TimeoutConfig: &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime},
			})
			snap, err := o.Observe(ctx, []*apiv1.Node{taintedNode, untaintedNode}, now)
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.wantDeleted, snap.TotalReadiness.Deleted)
			assert.Len(t, snap.DeletedNodes, len(tc.wantDeleted))
			for _, name := range tc.wantDeleted {
				_, ok := snap.DeletedNodes[name]
				assert.True(t, ok)
			}
		})
	}
}

func TestObserveHistoryImmutabilityAndTimeouts(t *testing.T) {
	ctx := t.Context()
	t1 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Minute)
	t3 := t1.Add(20 * time.Minute)

	n1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(n1, false, t1.Add(-time.Minute))
	n1.CreationTimestamp = metav1.Time{Time: t1.Add(-20 * time.Minute)}

	n2 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(n2, false, t1.Add(-time.Minute))
	n2.CreationTimestamp = metav1.Time{Time: t1.Add(-20 * time.Minute)}

	u1 := BuildTestNode("ng1-unreg-1", 1000, 1000)
	SetNodeReadyState(u1, true, t3)
	u2 := BuildTestNode("ng1-unreg-2", 1000, 1000)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 3)
	provider.AddNodeGroup("ng2", 0, 10, 1)
	provider.AddNode("ng1", n1)
	provider.AddNode("ng1", u1)
	provider.AddNode("ng2", n2)

	cache := &stubInstancesCache{
		instances: map[string][]cloudprovider.Instance{
			"ng1": {{Id: "ng1-1"}, {Id: "ng1-unreg-1"}},
			"ng2": {{Id: "ng2-1"}},
		},
	}
	timeouts := &stubTimeoutConfig{
		defaultProvision: 10 * time.Minute,
		defaultStartup:   MaxNodeStartupTime,
		startupByNG:      map[string]time.Duration{"ng1": 30 * time.Minute},
		startupErrByNG:   map[string]error{"ng2": errors.New("options error")},
		provisionByNG:    map[string]time.Duration{"ng1": 10 * time.Minute},
	}

	o := New(Config{CloudProvider: provider, TimeoutConfig: timeouts}, WithNodeInstancesCache(cache))

	// First observation at t1.
	obs1, err := o.Observe(ctx, []*apiv1.Node{n1, n2}, t1)
	require.NoError(t, err)
	assert.Nil(t, obs1.PreviousInstances)
	assert.Nil(t, obs1.PreviousPerNodeGroupReadiness)
	assert.Equal(t, []string{"ng1-1"}, obs1.PerNodeGroupReadiness["ng1"].NotStarted)
	assert.Equal(t, []string{"ng2-1"}, obs1.PerNodeGroupReadiness["ng2"].Unready)
	assert.Equal(t, 30*time.Minute, obs1.MaxNodeStartupTimes["ng1"])
	assert.True(t, obs1.UnknownMaxNodeStartupTime["ng2"])
	assert.Equal(t, 10*time.Minute, obs1.MaxNodeProvisionTimes["ng1"])
	require.Contains(t, obs1.UnregisteredNodes, "ng1-unreg-1")
	assert.Equal(t, t1, obs1.UnregisteredNodes["ng1-unreg-1"].UnregisteredSince)

	// Mutate cache's map in place before second observation to prove obs1.Instances is isolated.
	provider.AddNode("ng1", u2)
	cache.instances["ng1"] = append(cache.instances["ng1"], cloudprovider.Instance{Id: "ng1-unreg-2"})

	// Second observation at t2: ng1-unreg-1 preserves t1, ng1-unreg-2 gets t2.
	obs2, err := o.Observe(ctx, []*apiv1.Node{n1, n2}, t2)
	require.NoError(t, err)
	assert.Len(t, obs1.Instances["ng1"], 2, "obs1.Instances must not be mutated after publication")
	assert.Equal(t, obs1.Instances, obs2.PreviousInstances)
	assert.Equal(t, obs1.PerNodeGroupReadiness, obs2.PreviousPerNodeGroupReadiness)
	assert.Equal(t, t1, obs2.UnregisteredNodes["ng1-unreg-1"].UnregisteredSince)
	assert.Equal(t, t2, obs2.UnregisteredNodes["ng1-unreg-2"].UnregisteredSince)
	assert.Len(t, obs1.UnregisteredNodes, 1, "obs1.UnregisteredNodes must remain distinct from later observations")

	// Third observation at t3: u1 registers, u2 becomes LongUnregistered (>10m since t2).
	obs3, err := o.Observe(ctx, []*apiv1.Node{n1, n2, u1}, t3)
	require.NoError(t, err)
	assert.NotContains(t, obs3.UnregisteredNodes, "ng1-unreg-1")
	assert.Contains(t, obs3.UnregisteredNodes, "ng1-unreg-2")
	assert.Equal(t, []string{"ng1-unreg-2"}, obs3.PerNodeGroupReadiness["ng1"].LongUnregistered)
	assert.Equal(t, obs2.PerNodeGroupReadiness, obs3.PreviousPerNodeGroupReadiness)
	assert.Len(t, obs2.UnregisteredNodes, 2, "obs2.UnregisteredNodes must remain unchanged")
}

func TestRefreshTargetSizes(t *testing.T) {
	ctx := t.Context()
	t1 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 2)
	n1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(n1, true, t1.Add(-time.Minute))
	provider.AddNode("ng1", n1)

	o := New(Config{
		CloudProvider: provider,
		TimeoutConfig: &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime},
	})

	// Before any Observe: RefreshTargetSizes works cleanly.
	assert.Nil(t, o.Latest())
	initial, err := o.RefreshTargetSizes(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"ng1": 2}, initial.TargetSizes)
	assert.NotNil(t, initial.PerNodeGroupReadiness)
	assert.Same(t, initial, o.Latest())

	// Observe populates readiness and metadata.
	obs1, err := o.Observe(ctx, []*apiv1.Node{n1}, t1)
	require.NoError(t, err)
	assert.Equal(t, 2, obs1.TargetSizes["ng1"])
	assert.Equal(t, 1, obs1.TotalNodes)
	assert.Equal(t, []string{"ng1-1"}, obs1.PerNodeGroupReadiness["ng1"].Ready)

	// Change target size and add a failing node group, then RefreshTargetSizes.
	provider.GetNodeGroup("ng1").(*testprovider.TestNodeGroup).SetTargetSize(5)
	broken := &mockprovider.NodeGroup{}
	broken.On("Id").Return("broken")
	broken.On("TargetSize", mock.Anything).Return(0, errors.New("boom"))
	provider.InsertNodeGroup(broken)

	obs2, err := o.RefreshTargetSizes(ctx)
	assert.ErrorContains(t, err, "broken")
	require.NotNil(t, obs2)
	assert.Same(t, obs2, o.Latest())

	// Updated target sizes & unknown target sizes.
	assert.Equal(t, map[string]int{"ng1": 5}, obs2.TargetSizes)
	assert.Equal(t, map[string]bool{"broken": true}, obs2.UnknownTargetSizes)
	// Preserved fields from obs1.
	assert.Equal(t, t1, obs2.Time)
	assert.Equal(t, 1, obs2.TotalNodes)
	assert.Equal(t, obs1.PerNodeGroupReadiness, obs2.PerNodeGroupReadiness)
	assert.Equal(t, obs1.TotalReadiness, obs2.TotalReadiness)
	assert.Equal(t, obs1.AutoscaledNodeGroupsCount, obs2.AutoscaledNodeGroupsCount)
	// Previous snapshot obs1 was NOT mutated.
	assert.Equal(t, map[string]int{"ng1": 2}, obs1.TargetSizes)
	assert.Empty(t, obs1.UnknownTargetSizes)
}

func TestLifecycleAndNilOptionFallbacks(t *testing.T) {
	ctx := t.Context()
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 1)

	defaultObs := New(
		Config{CloudProvider: provider},
		WithNodeInstancesCache(nil),
		WithAsyncNodeGroupStateChecker(nil),
	)
	assert.IsType(t, &utils.CloudProviderNodeInstancesCache{}, defaultObs.instancesCache)
	// Observe with nil TimeoutConfig must not panic.
	n1 := BuildTestNode("ng1-1", 1000, 1000)
	provider.AddNode("ng1", n1)
	snap, err := defaultObs.Observe(ctx, []*apiv1.Node{n1}, time.Now())
	require.NoError(t, err)
	assert.True(t, snap.UnknownMaxNodeStartupTime["ng1"])

	stub := &stubInstancesCache{instances: map[string][]cloudprovider.Instance{}}
	o := New(Config{CloudProvider: provider}, WithNodeInstancesCache(stub))
	o.Start()
	assert.Equal(t, 1, stub.startCalls)
	require.NotNil(t, stub.startInterrupt)

	o.RefreshInstancesCache(ctx)
	assert.Equal(t, 1, stub.refreshCalls)

	o.InvalidateInstancesCacheEntry(ctx, provider.GetNodeGroup("ng1"))
	assert.Equal(t, []string{"ng1"}, stub.invalidatedNGIDs)

	// Idempotent and concurrency-safe Stop.
	assert.NotPanics(t, func() {
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				o.Stop()
			}()
		}
		wg.Wait()
	})
	select {
	case <-stub.startInterrupt:
	default:
		t.Fatal("expected interrupt channel to be closed after Stop")
	}
}

type reentrantNodeGroup struct {
	*testprovider.TestNodeGroup
	observer *ClusterObserver
	calls    int
	mu       sync.Mutex
}

func (ng *reentrantNodeGroup) Nodes(ctx context.Context) ([]cloudprovider.Instance, error) {
	// Re-entrantly invoke Latest() from inside NodeGroup.Nodes() to prove zero locks are held across RPCs.
	_ = ng.observer.Latest()
	ng.mu.Lock()
	ng.calls++
	ng.mu.Unlock()
	return ng.TestNodeGroup.Nodes(ctx)
}

func TestObserveConcurrencyAndReentrancy(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	n1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(n1, true, now.Add(-time.Minute))
	u1 := BuildTestNode("ng1-2", 1000, 1000)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	reNG := &reentrantNodeGroup{
		TestNodeGroup: provider.BuildNodeGroup("ng1", 0, 10, 2, true, false, "", nil),
	}
	provider.InsertNodeGroup(reNG)
	provider.AddNode("ng1", n1)
	provider.AddNode("ng1", u1)

	o := New(Config{
		CloudProvider: provider,
		TimeoutConfig: &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime},
	})
	reNG.observer = o

	// Prime initial observation and verify re-entrant NodeGroup.Nodes() succeeds without deadlock.
	done := make(chan error, 1)
	go func() {
		_, err := o.Observe(ctx, []*apiv1.Node{n1}, now)
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Observe deadlocked on re-entrant Latest() call from NodeGroup.Nodes()")
	}
	assert.GreaterOrEqual(t, reNG.calls, 1)

	// Hammer Observe, RefreshTargetSizes, and Latest concurrently under -race.
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := range 25 {
				snap, err := o.Observe(ctx, []*apiv1.Node{n1}, now.Add(time.Duration(idx*100+j)*time.Second), WithInvalidateCacheForGroups("ng1"))
				assert.NoError(t, err)
				if snap != nil {
					_, _ = snap.AutoscaledNodesCount()
					_, _ = snap.UpcomingNodeCount("ng1")
					_ = snap.UnregisteredNodesList()
					_ = snap.CreatedNodesWithErrors()
					_ = snap.AllTargetSizes()
				}
			}
		}(i)
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				snap, err := o.RefreshTargetSizes(ctx)
				assert.NoError(t, err)
				if snap != nil {
					_ = snap.AllTargetSizes()
				}
			}
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				snap := o.Latest()
				if snap != nil {
					_, _ = snap.AutoscaledNodesCount()
					_, _ = snap.UpcomingNodeCount("ng1")
					_ = snap.UnregisteredNodesList()
					_ = snap.CreatedNodesWithErrors()
					_ = snap.AllTargetSizes()
					for range snap.UnregisteredNodes {
					}
					for range snap.PerNodeGroupReadiness {
					}
					for range snap.Instances {
					}
				}
			}
		}()
	}
	wg.Wait()
}
