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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/sets"

	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
)

func TestRefreshTargetSizes(t *testing.T) {
	ctx := t.Context()

	t.Run("separates running and async upcoming node groups", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("running-ng", 0, 10, 3)
		provider.AddUpcomingNodeGroup("upcoming-ng", 0, 10, 2)

		o := New(provider, nil, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"upcoming-ng": true},
		}))
		assert.Equal(t, uint64(0), o.Generation())

		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		assert.Equal(t, uint64(1), obs.Generation)
		assert.Equal(t, uint64(1), o.Generation())
		require.Len(t, obs.RunningNodeGroups, 1)
		assert.Equal(t, "running-ng", obs.RunningNodeGroups[0].Id())
		assert.Equal(t, sets.New("upcoming-ng"), obs.UpcomingNodeGroupIDs)
		assert.Equal(t, map[string]int{"running-ng": 3}, obs.RunningTargetSizes)
		assert.Equal(t, map[string]int{"running-ng": 3, "upcoming-ng": 2}, obs.TargetSizes)

		obs2, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		assert.Equal(t, uint64(2), obs2.Generation)
		assert.Equal(t, uint64(2), o.Generation())
	})

	t.Run("upcoming TargetSize failure keeps ID in UpcomingNodeGroupIDs and omits target size", func(t *testing.T) {
		failingUpcoming := &mockprovider.NodeGroup{}
		failingUpcoming.On("Id").Return("broken-upcoming")
		failingUpcoming.On("TargetSize", mock.Anything).Return(0, errors.New("upcoming boom"))

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("healthy", 0, 10, 5)
		provider.InsertNodeGroup(failingUpcoming)

		o := New(provider, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"broken-upcoming": true},
		}))

		obs, err := o.RefreshTargetSizes(ctx)
		require.ErrorContains(t, err, "node group broken-upcoming")
		require.NotNil(t, obs)
		require.Len(t, obs.RunningNodeGroups, 1)
		assert.Equal(t, "healthy", obs.RunningNodeGroups[0].Id())
		assert.Equal(t, sets.New("broken-upcoming"), obs.UpcomingNodeGroupIDs)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.RunningTargetSizes)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.TargetSizes)
	})

	t.Run("partial TargetSize failure returns partial snapshot and joined error", func(t *testing.T) {
		failingNG := &mockprovider.NodeGroup{}
		failingNG.On("Id").Return("broken")
		failingNG.On("TargetSize", mock.Anything).Return(0, errors.New("target size boom"))

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("healthy", 0, 10, 5)
		provider.InsertNodeGroup(failingNG)

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.ErrorContains(t, err, "node group broken")
		require.NotNil(t, obs)
		runningIDs := make([]string, 0, len(obs.RunningNodeGroups))
		for _, ng := range obs.RunningNodeGroups {
			runningIDs = append(runningIDs, ng.Id())
		}
		assert.ElementsMatch(t, []string{"healthy", "broken"}, runningIDs)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.RunningTargetSizes)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.TargetSizes)
	})

	t.Run("total TargetSize failure returns empty target sizes and joined error", func(t *testing.T) {
		failingNG := &mockprovider.NodeGroup{}
		failingNG.On("Id").Return("broken")
		failingNG.On("TargetSize", mock.Anything).Return(0, errors.New("target size boom"))

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.InsertNodeGroup(failingNG)

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.ErrorContains(t, err, "node group broken")
		require.NotNil(t, obs)
		require.Len(t, obs.RunningNodeGroups, 1)
		assert.Equal(t, "broken", obs.RunningNodeGroups[0].Id())
		assert.Empty(t, obs.RunningTargetSizes)
		assert.Empty(t, obs.TargetSizes)
	})
}
