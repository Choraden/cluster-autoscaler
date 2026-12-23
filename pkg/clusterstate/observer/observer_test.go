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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func mockTargetSizeNodeGroup(id string, targetSize int, targetSizeErr error) *mockprovider.NodeGroup {
	ng := &mockprovider.NodeGroup{}
	ng.On("Id").Return(id)
	ng.On("TargetSize").Return(targetSize, targetSizeErr)
	return ng
}

func mockFullNodeGroup(id string, targetSize int, targetSizeErr error, autoprovisioned bool, instances []cloudprovider.Instance, nodesErr error) *mockprovider.NodeGroup {
	ng := mockTargetSizeNodeGroup(id, targetSize, targetSizeErr)
	ng.On("Autoprovisioned").Return(autoprovisioned)
	ng.On("Nodes").Return(instances, nodesErr)
	return ng
}

func nodeGroupIDs(ngs []cloudprovider.NodeGroup) sets.Set[string] {
	ids := sets.New[string]()
	for _, ng := range ngs {
		ids.Insert(ng.Id())
	}
	return ids
}

type hookCloudProvider struct {
	cloudprovider.CloudProvider
	onNodeGroups func(ctx context.Context) []cloudprovider.NodeGroup
}

func (p *hookCloudProvider) NodeGroups(ctx context.Context) []cloudprovider.NodeGroup {
	if p.onNodeGroups != nil {
		return p.onNodeGroups(ctx)
	}
	return p.CloudProvider.NodeGroups(ctx)
}

func TestObserve(t *testing.T) {
	ctx := t.Context()

	t.Run("partitions running and upcoming groups and populates all observation fields", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("running-ng", 0, 10, 3)
		provider.AddAutoprovisionedNodeGroup("auto-ng", 0, 10, 1, "n1-standard-2")
		provider.AddNode("running-ng", BuildTestNode("r-1", 1000, 1000))
		provider.AddNode("running-ng", BuildTestNode("r-2", 1000, 1000))
		provider.AddNode("auto-ng", BuildTestNode("a-1", 1000, 1000))

		// upcoming-ng only stubs Id and TargetSize; calling Autoprovisioned or Nodes fails the test.
		upcomingNG := mockTargetSizeNodeGroup("upcoming-ng", 2, nil)
		provider.InsertNodeGroup(upcomingNG)

		o := New(provider, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"upcoming-ng": true},
		}))

		obs, err := o.Observe(ctx)
		require.NoError(t, err)
		require.NotNil(t, obs)
		assert.Equal(t, uint64(1), obs.Sequence)
		assert.Equal(t, sets.New("running-ng", "auto-ng"), nodeGroupIDs(obs.RunningNodeGroups))
		assert.Equal(t, sets.New("upcoming-ng"), obs.UpcomingNodeGroupIDs)
		assert.Equal(t, map[string]int{
			"running-ng":  3,
			"auto-ng":     1,
			"upcoming-ng": 2,
		}, obs.TargetSizes)
		assert.Equal(t, sets.New("auto-ng"), obs.AutoprovisionedNodeGroupIDs)
		assert.Len(t, obs.Instances, 2)
		assert.Len(t, obs.Instances["running-ng"], 2)
		assert.Len(t, obs.Instances["auto-ng"], 1)
		assert.NotContains(t, obs.Instances, "upcoming-ng")
		upcomingNG.AssertNotCalled(t, "Autoprovisioned")
		upcomingNG.AssertNotCalled(t, "Nodes")
	})

	t.Run("empty cloud provider returns empty non-nil collections", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()

		o := New(provider)
		obs, err := o.Observe(ctx)
		require.NoError(t, err)
		require.NotNil(t, obs)
		assert.Equal(t, uint64(1), obs.Sequence)
		assert.Empty(t, obs.RunningNodeGroups)
		assert.NotNil(t, obs.UpcomingNodeGroupIDs)
		assert.Empty(t, obs.UpcomingNodeGroupIDs)
		assert.NotNil(t, obs.TargetSizes)
		assert.Empty(t, obs.TargetSizes)
		assert.NotNil(t, obs.AutoprovisionedNodeGroupIDs)
		assert.Empty(t, obs.AutoprovisionedNodeGroupIDs)
		assert.NotNil(t, obs.Instances)
		assert.Empty(t, obs.Instances)
	})

	t.Run("WithInvalidateCacheForGroups refetches only invalidated group while others stay cached", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)
		provider.AddNodeGroup("ng2", 0, 10, 1)
		provider.AddNode("ng1", BuildTestNode("ng1-1", 1000, 1000))
		provider.AddNode("ng2", BuildTestNode("ng2-1", 1000, 1000))

		o := New(provider)
		first, err := o.Observe(ctx)
		require.NoError(t, err)
		assert.Len(t, first.Instances["ng1"], 1)
		assert.Len(t, first.Instances["ng2"], 1)

		// Add nodes to both groups, but only invalidate ng1.
		provider.AddNode("ng1", BuildTestNode("ng1-2", 1000, 1000))
		provider.AddNode("ng2", BuildTestNode("ng2-2", 1000, 1000))

		second, err := o.Observe(ctx, nil, WithInvalidateCacheForGroups("ng1", "unknown-ng"))
		require.NoError(t, err)
		assert.Equal(t, uint64(2), second.Sequence)
		assert.Len(t, second.Instances["ng1"], 2)
		assert.Len(t, second.Instances["ng2"], 1)
	})

	t.Run("deep-copies Instances, Status, and ErrorInfo to isolate cached data from caller mutations", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.InsertNodeGroup(mockFullNodeGroup("ng1", 2, nil, false, []cloudprovider.Instance{
			{
				Id: "inst-err",
				Status: &cloudprovider.InstanceStatus{
					State: cloudprovider.InstanceCreating,
					ErrorInfo: &cloudprovider.InstanceErrorInfo{
						ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
						ErrorCode:    "STOCKOUT",
						ErrorMessage: "no capacity",
					},
				},
			},
			{
				Id:     "inst-no-status",
				Status: nil,
			},
		}, nil))
		provider.InsertNodeGroup(mockFullNodeGroup("ng-nil", 0, nil, false, nil, nil))

		o := New(provider)
		obs1, err := o.Observe(ctx)
		require.NoError(t, err)
		require.Len(t, obs1.Instances["ng1"], 2)

		// Mutate returned map, slice element, Status, and ErrorInfo.
		obs1.Instances["ng1"][0].Id = "mutated"
		obs1.Instances["ng1"][0].Status.State = cloudprovider.InstanceDeleting
		obs1.Instances["ng1"][0].Status.ErrorInfo.ErrorCode = "MUTATED"
		obs1.Instances["ng1"][0].Status.ErrorInfo.ErrorMessage = "mutated"
		delete(obs1.Instances, "ng1")

		obs2, err := o.Observe(ctx)
		require.NoError(t, err)
		require.Len(t, obs2.Instances["ng1"], 2)
		assert.Equal(t, "inst-err", obs2.Instances["ng1"][0].Id)
		require.NotNil(t, obs2.Instances["ng1"][0].Status)
		assert.Equal(t, cloudprovider.InstanceCreating, obs2.Instances["ng1"][0].Status.State)
		require.NotNil(t, obs2.Instances["ng1"][0].Status.ErrorInfo)
		assert.Equal(t, "STOCKOUT", obs2.Instances["ng1"][0].Status.ErrorInfo.ErrorCode)
		assert.Equal(t, "no capacity", obs2.Instances["ng1"][0].Status.ErrorInfo.ErrorMessage)
		assert.Nil(t, obs2.Instances["ng1"][1].Status)
		val, exists := obs2.Instances["ng-nil"]
		assert.True(t, exists)
		assert.Nil(t, val)
	})

	t.Run("partial TargetSize failure still populates healthy target sizes, autoprovisioned, and instances", func(t *testing.T) {
		errTarget := errors.New("could not find vmss: broken-target")

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddAutoprovisionedNodeGroup("healthy", 1, 10, 5, "n1-standard-2")
		provider.AddNode("healthy", BuildTestNode("h-1", 1000, 1000))
		provider.InsertNodeGroup(mockFullNodeGroup("broken-target", 0, errTarget, false, []cloudprovider.Instance{
			{Id: "bt-1"},
		}, nil))

		o := New(provider)
		obs, err := o.Observe(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, errTarget)
		assert.ErrorContains(t, err, "node group broken-target")
		require.NotNil(t, obs)
		assert.Equal(t, uint64(1), obs.Sequence)
		assert.Equal(t, sets.New("healthy", "broken-target"), nodeGroupIDs(obs.RunningNodeGroups))
		assert.Equal(t, map[string]int{"healthy": 5}, obs.TargetSizes)
		assert.Equal(t, sets.New("healthy"), obs.AutoprovisionedNodeGroupIDs)
		assert.Len(t, obs.Instances["healthy"], 1)
		assert.Len(t, obs.Instances["broken-target"], 1)
	})

	t.Run("instances fetch failure sets Instances to nil and preserves all other fields", func(t *testing.T) {
		errNodes := errors.New("cloud API timeout")

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddAutoprovisionedNodeGroup("healthy", 0, 10, 3, "n1-standard-2")
		provider.AddNode("healthy", BuildTestNode("h-1", 1000, 1000))
		provider.InsertNodeGroup(mockFullNodeGroup("broken-nodes", 2, nil, false, nil, errNodes))
		provider.InsertNodeGroup(mockTargetSizeNodeGroup("upcoming", 1, nil))

		o := New(provider, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"upcoming": true},
		}))

		obs, err := o.Observe(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, errNodes)
		assert.ErrorContains(t, err, "cloud provider node instances")
		require.NotNil(t, obs)
		assert.Equal(t, uint64(1), obs.Sequence)
		assert.Nil(t, obs.Instances)
		assert.Equal(t, sets.New("healthy", "broken-nodes"), nodeGroupIDs(obs.RunningNodeGroups))
		assert.Equal(t, sets.New("upcoming"), obs.UpcomingNodeGroupIDs)
		assert.Equal(t, map[string]int{
			"healthy":      3,
			"broken-nodes": 2,
			"upcoming":     1,
		}, obs.TargetSizes)
		assert.Equal(t, sets.New("healthy"), obs.AutoprovisionedNodeGroupIDs)
	})

	t.Run("combined partial TargetSize failure and instances fetch failure joins both errors", func(t *testing.T) {
		errTarget := errors.New("target size failed")
		errNodes := errors.New("nodes failed")

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddAutoprovisionedNodeGroup("healthy", 0, 10, 3, "n1-standard-2")
		provider.AddNode("healthy", BuildTestNode("h-1", 1000, 1000))
		provider.InsertNodeGroup(mockFullNodeGroup("broken-target", 0, errTarget, false, []cloudprovider.Instance{{Id: "bt-1"}}, nil))
		provider.InsertNodeGroup(mockFullNodeGroup("broken-nodes", 2, nil, false, nil, errNodes))

		o := New(provider)
		obs, err := o.Observe(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, errTarget)
		assert.ErrorIs(t, err, errNodes)
		require.NotNil(t, obs)
		assert.Equal(t, uint64(1), obs.Sequence)
		assert.Nil(t, obs.Instances)
		assert.Equal(t, sets.New("healthy", "broken-target", "broken-nodes"), nodeGroupIDs(obs.RunningNodeGroups))
		assert.Equal(t, map[string]int{
			"healthy":      3,
			"broken-nodes": 2,
		}, obs.TargetSizes)
		assert.Equal(t, sets.New("healthy"), obs.AutoprovisionedNodeGroupIDs)
	})
}

func TestRefreshTargetSizes(t *testing.T) {
	ctx := t.Context()

	t.Run("separates running and upcoming groups without calling Autoprovisioned or Nodes", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		runningNG := mockTargetSizeNodeGroup("running-ng", 3, nil)
		upcomingNG := mockTargetSizeNodeGroup("upcoming-ng", 2, nil)
		provider.InsertNodeGroup(runningNG)
		provider.InsertNodeGroup(upcomingNG)

		optionApplied := false
		o := New(provider, nil, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"upcoming-ng": true},
		}), func(*ClusterObserver) {
			optionApplied = true
		})
		assert.True(t, optionApplied)

		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.NotNil(t, obs)
		assert.Equal(t, uint64(1), obs.Sequence)
		require.Len(t, obs.RunningNodeGroups, 1)
		assert.Equal(t, "running-ng", obs.RunningNodeGroups[0].Id())
		assert.Equal(t, sets.New("upcoming-ng"), obs.UpcomingNodeGroupIDs)
		assert.Equal(t, map[string]int{"running-ng": 3, "upcoming-ng": 2}, obs.TargetSizes)
		assert.Nil(t, obs.AutoprovisionedNodeGroupIDs)
		assert.Nil(t, obs.Instances)

		runningNG.AssertNotCalled(t, "Autoprovisioned")
		runningNG.AssertNotCalled(t, "Nodes")
		upcomingNG.AssertNotCalled(t, "Autoprovisioned")
		upcomingNG.AssertNotCalled(t, "Nodes")
	})

	t.Run("empty provider returns Sequence > 0 and empty non-nil maps and sets", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.NotNil(t, obs)
		assert.Equal(t, uint64(1), obs.Sequence)
		assert.Empty(t, obs.RunningNodeGroups)
		assert.NotNil(t, obs.UpcomingNodeGroupIDs)
		assert.Empty(t, obs.UpcomingNodeGroupIDs)
		assert.NotNil(t, obs.TargetSizes)
		assert.Empty(t, obs.TargetSizes)
		assert.Nil(t, obs.AutoprovisionedNodeGroupIDs)
		assert.Nil(t, obs.Instances)
	})

	t.Run("partial TargetSize failure returns partial snapshot and joined errors", func(t *testing.T) {
		err1 := errors.New("could not find vmss: broken-1")
		err2 := errors.New("rate limit exceeded")

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("healthy", 1, 10, 5)
		provider.InsertNodeGroup(mockTargetSizeNodeGroup("broken-1", 0, err1))
		provider.InsertNodeGroup(mockTargetSizeNodeGroup("broken-2", 0, err2))

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, err1)
		assert.ErrorIs(t, err, err2)
		assert.ErrorContains(t, err, "node group broken-1")
		assert.ErrorContains(t, err, "node group broken-2")
		require.NotNil(t, obs)
		assert.Equal(t, uint64(1), obs.Sequence)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.TargetSizes)
		assert.Len(t, obs.RunningNodeGroups, 3)
		assert.Nil(t, obs.AutoprovisionedNodeGroupIDs)
		assert.Nil(t, obs.Instances)
	})

	t.Run("total TargetSize failure still returns fresh Observation with incremented Sequence", func(t *testing.T) {
		errBroken := errors.New("could not find vmss: broken")

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.InsertNodeGroup(mockTargetSizeNodeGroup("broken", 0, errBroken))

		o := New(provider)
		obs1, err := o.RefreshTargetSizes(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, errBroken)
		assert.ErrorContains(t, err, "node group broken")
		require.NotNil(t, obs1)
		assert.Equal(t, uint64(1), obs1.Sequence)
		assert.NotNil(t, obs1.TargetSizes)
		assert.Empty(t, obs1.TargetSizes)
		assert.Nil(t, obs1.AutoprovisionedNodeGroupIDs)
		assert.Nil(t, obs1.Instances)

		obs2, err := o.RefreshTargetSizes(ctx)
		require.Error(t, err)
		require.NotNil(t, obs2)
		assert.NotSame(t, obs1, obs2)
		assert.Equal(t, uint64(2), obs2.Sequence)
		assert.NotNil(t, obs2.TargetSizes)
		assert.Empty(t, obs2.TargetSizes)
	})
}

func TestMonotonicSequence(t *testing.T) {
	ctx := t.Context()

	t.Run("sequential interleaved Observe and RefreshTargetSizes increment Sequence monotonically", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 2)

		o := New(provider)

		obs1, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		obs2, err := o.Observe(ctx)
		require.NoError(t, err)
		obs3, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		obs4, err := o.Observe(ctx)
		require.NoError(t, err)

		assert.Equal(t, uint64(1), obs1.Sequence)
		assert.Equal(t, uint64(2), obs2.Sequence)
		assert.Equal(t, uint64(3), obs3.Sequence)
		assert.Equal(t, uint64(4), obs4.Sequence)
	})

	t.Run("concurrent out-of-order completion preserves start-order Sequence and returns independent observations", func(t *testing.T) {
		base := testprovider.NewTestCloudProviderBuilder().Build()
		ngCall1 := mockTargetSizeNodeGroup("ng1", 1, nil)
		ngCall2 := mockTargetSizeNodeGroup("ng1", 5, nil)

		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
		defer release()
		var callCount atomic.Int32
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroups: func(context.Context) []cloudprovider.NodeGroup {
				if callCount.Add(1) == 1 {
					close(firstEntered)
					<-releaseFirst
					return []cloudprovider.NodeGroup{ngCall1}
				}
				return []cloudprovider.NodeGroup{ngCall2}
			},
		}

		o := New(provider)
		var firstObs *Observation
		var firstErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			firstObs, firstErr = o.RefreshTargetSizes(ctx)
		}()

		<-firstEntered
		secondObs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.NotNil(t, secondObs)
		assert.Equal(t, uint64(2), secondObs.Sequence)
		assert.Equal(t, map[string]int{"ng1": 5}, secondObs.TargetSizes)

		release()
		<-done
		require.NoError(t, firstErr)
		require.NotNil(t, firstObs)
		assert.NotSame(t, secondObs, firstObs)
		assert.Equal(t, uint64(1), firstObs.Sequence)
		assert.Equal(t, map[string]int{"ng1": 1}, firstObs.TargetSizes)
		assert.Equal(t, map[string]int{"ng1": 5}, secondObs.TargetSizes)
	})
}

func TestLifecycleAndCacheDelegation(t *testing.T) {
	ctx := t.Context()

	t.Run("stop before start prevents background refresh", func(t *testing.T) {
		var refreshes atomic.Int32
		base := testprovider.NewTestCloudProviderBuilder().Build()
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroups: func(ctx context.Context) []cloudprovider.NodeGroup {
				refreshes.Add(1)
				return base.NodeGroups(ctx)
			},
		}

		o := New(provider)
		o.Stop()
		o.Start()
		o.Stop()
		time.Sleep(20 * time.Millisecond)
		assert.Equal(t, int32(0), refreshes.Load())
	})

	t.Run("idempotent Start starts background refresh once and idempotent Stop terminates cleanly", func(t *testing.T) {
		var refreshes atomic.Int32
		refreshed := make(chan struct{}, 1)
		base := testprovider.NewTestCloudProviderBuilder().Build()
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroups: func(ctx context.Context) []cloudprovider.NodeGroup {
				refreshes.Add(1)
				select {
				case refreshed <- struct{}{}:
				default:
				}
				return base.NodeGroups(ctx)
			},
		}

		o := New(provider)
		defer o.Stop()
		o.Start()
		o.Start()
		<-refreshed
		time.Sleep(20 * time.Millisecond)
		assert.Equal(t, int32(1), refreshes.Load())
		o.Stop()
		o.Stop()
	})

	t.Run("truly concurrent interleaved Start and Stop are race-free", func(t *testing.T) {
		base := testprovider.NewTestCloudProviderBuilder().Build()
		o := New(base)

		ready := make(chan struct{})
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-ready
				o.Start()
			}()
			go func() {
				defer wg.Done()
				<-ready
				o.Stop()
			}()
		}
		close(ready)
		wg.Wait()
	})

	t.Run("RefreshNodeInstancesCache and InvalidateNodeInstancesCacheEntry are visible via Observe", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)
		provider.AddNodeGroup("ng2", 0, 10, 1)
		provider.AddNode("ng1", BuildTestNode("ng1-1", 1000, 1000))
		provider.AddNode("ng2", BuildTestNode("ng2-1", 1000, 1000))

		o := New(provider)
		o.RefreshNodeInstancesCache(ctx)

		// Add nodes to both groups; cache still holds the refreshed snapshot.
		provider.AddNode("ng1", BuildTestNode("ng1-2", 1000, 1000))
		provider.AddNode("ng2", BuildTestNode("ng2-2", 1000, 1000))

		cachedObs, err := o.Observe(ctx)
		require.NoError(t, err)
		assert.Len(t, cachedObs.Instances["ng1"], 1)
		assert.Len(t, cachedObs.Instances["ng2"], 1)

		// Invalidating only ng1 refetches ng1 while keeping ng2 cached.
		o.InvalidateNodeInstancesCacheEntry(ctx, provider.GetNodeGroup("ng1"))
		afterInvalidate, err := o.Observe(ctx)
		require.NoError(t, err)
		assert.Len(t, afterInvalidate.Instances["ng1"], 2)
		assert.Len(t, afterInvalidate.Instances["ng2"], 1)

		// Refreshing the entire cache updates ng2 as well.
		o.RefreshNodeInstancesCache(ctx)
		afterRefresh, err := o.Observe(ctx)
		require.NoError(t, err)
		assert.Len(t, afterRefresh.Instances["ng1"], 2)
		assert.Len(t, afterRefresh.Instances["ng2"], 2)
	})
}
