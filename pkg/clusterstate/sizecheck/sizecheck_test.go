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

package sizecheck

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
)

type stubProvisionTimeGetter struct {
	defaultDuration time.Duration
	byNG            map[string]time.Duration
	errByNG         map[string]error
	onCall          func(ng cloudprovider.NodeGroup)
}

func (s *stubProvisionTimeGetter) GetMaxNodeProvisionTime(_ context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	if s.onCall != nil {
		s.onCall(ng)
	}
	if err, ok := s.errByNG[ng.Id()]; ok {
		return 0, err
	}
	if d, ok := s.byNG[ng.Id()]; ok {
		return d, nil
	}
	return s.defaultDuration, nil
}

type stubNodeGroup struct {
	cloudprovider.NodeGroup
	id string

	mu                  sync.Mutex
	getOptionsFn        func(ctx context.Context, defaults config.NodeGroupAutoscalingOptions) (*config.NodeGroupAutoscalingOptions, error)
	decreaseTargetFn    func(ctx context.Context, delta int) error
	receivedDefaults    []config.NodeGroupAutoscalingOptions
	decreaseTargetCalls []int
	getOptionsCalls     int
}

func (s *stubNodeGroup) Id() string {
	return s.id
}

func (s *stubNodeGroup) GetOptions(ctx context.Context, defaults config.NodeGroupAutoscalingOptions) (*config.NodeGroupAutoscalingOptions, error) {
	s.mu.Lock()
	s.getOptionsCalls++
	s.receivedDefaults = append(s.receivedDefaults, defaults)
	fn := s.getOptionsFn
	s.mu.Unlock()

	if fn != nil {
		return fn(ctx, defaults)
	}
	return nil, cloudprovider.ErrNotImplemented
}

func (s *stubNodeGroup) DecreaseTargetSize(ctx context.Context, delta int) error {
	s.mu.Lock()
	s.decreaseTargetCalls = append(s.decreaseTargetCalls, delta)
	fn := s.decreaseTargetFn
	s.mu.Unlock()

	if fn != nil {
		return fn(ctx, delta)
	}
	return nil
}

func (s *stubNodeGroup) decreaseCalls() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int, len(s.decreaseTargetCalls))
	copy(out, s.decreaseTargetCalls)
	return out
}

func TestUpdateIncorrectNodeGroupSizes(t *testing.T) {
	timeNow := time.Now()
	testCases := []struct {
		name string

		targetSizes    map[string]int
		readiness      map[string]observer.Readiness
		incorrectSizes map[string]IncorrectNodeGroupSize

		wantIncorrectSizes map[string]IncorrectNodeGroupSize
	}{
		{
			name: "node groups with correct sizes",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 10)},
				"ng2": {Registered: make([]string, 20)},
			},
			incorrectSizes:     map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{},
		},
		{
			name: "node groups with correct sizes after not being correct sized",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 10)},
				"ng2": {Registered: make([]string, 20)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 8, ExpectedSize: 10, FirstObserved: timeNow.Add(-time.Hour)},
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow.Add(-time.Minute)},
			},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{},
		},
		{
			name: "node groups below the target size",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 8)},
				"ng2": {Registered: make([]string, 15)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 8, ExpectedSize: 10, FirstObserved: timeNow},
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
		{
			name: "node groups above the target size",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 12)},
				"ng2": {Registered: make([]string, 25)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 12, ExpectedSize: 10, FirstObserved: timeNow},
				"ng2": {CurrentSize: 25, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
		{
			name: "node groups below the target size with changed delta",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 8)},
				"ng2": {Registered: make([]string, 15)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 7, ExpectedSize: 10, FirstObserved: timeNow.Add(-time.Hour)},
				"ng2": {CurrentSize: 14, ExpectedSize: 20, FirstObserved: timeNow.Add(-time.Minute)},
			},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 8, ExpectedSize: 10, FirstObserved: timeNow},
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
		{
			name: "node groups below the target size with the same delta",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 8)},
				"ng2": {Registered: make([]string, 15)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 8, ExpectedSize: 10, FirstObserved: timeNow.Add(-time.Hour)},
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow.Add(-time.Minute)},
			},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 8, ExpectedSize: 10, FirstObserved: timeNow.Add(-time.Hour)},
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow.Add(-time.Minute)},
			},
		},
		{
			name: "node groups below the target size with short unregistered nodes",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 8), Unregistered: make([]string, 2)},
				"ng2": {Registered: make([]string, 15), Unregistered: make([]string, 3)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
		{
			name: "node groups below the target size with long unregistered nodes",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 8), LongUnregistered: make([]string, 2)},
				"ng2": {Registered: make([]string, 15), LongUnregistered: make([]string, 3)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
		{
			name: "node groups below the target size with various unregistered nodes",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 8), Unregistered: make([]string, 1), LongUnregistered: make([]string, 1)},
				"ng2": {Registered: make([]string, 15), Unregistered: make([]string, 2), LongUnregistered: make([]string, 2)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			checker := New(Config{})
			checker.incorrectSizes = tc.incorrectSizes

			obs := &observer.Observation{
				TargetSizes:           tc.targetSizes,
				PerNodeGroupReadiness: tc.readiness,
			}

			checker.Update(context.Background(), obs, timeNow)
			assert.Equal(t, tc.wantIncorrectSizes, checker.incorrectSizes)
		})
	}
}

func TestUpdateEdgeCases(t *testing.T) {
	ctx := context.Background()
	now := time.Now()

	t.Run("nil observation clears tracked incorrect sizes", func(t *testing.T) {
		checker := New(Config{})
		checker.Update(ctx, &observer.Observation{
			TargetSizes:           map[string]int{"ng1": 5},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 1)}},
		}, now)
		require.NotNil(t, checker.Get("ng1"))

		checker.Update(ctx, nil, now.Add(time.Minute))
		assert.Nil(t, checker.Get("ng1"))
	})

	t.Run("missing readiness entry is skipped regardless of target size", func(t *testing.T) {
		checker := New(Config{})
		checker.Update(ctx, &observer.Observation{
			TargetSizes: map[string]int{
				"ng-zero":    0,
				"ng-nonzero": 3,
			},
			PerNodeGroupReadiness: map[string]observer.Readiness{},
		}, now)
		assert.Nil(t, checker.Get("ng-zero"))
		assert.Nil(t, checker.Get("ng-nonzero"))
	})

	t.Run("changed ExpectedSize resets FirstObserved even if CurrentSize is unchanged", func(t *testing.T) {
		checker := New(Config{})
		t1 := now.Add(-10 * time.Minute)
		t2 := now
		checker.Update(ctx, &observer.Observation{
			TargetSizes:           map[string]int{"ng1": 5},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 2)}},
		}, t1)
		got1 := checker.Get("ng1")
		require.NotNil(t, got1)
		assert.Equal(t, t1, got1.FirstObserved)

		checker.Update(ctx, &observer.Observation{
			TargetSizes:           map[string]int{"ng1": 6},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 2)}},
		}, t2)
		got2 := checker.Get("ng1")
		require.NotNil(t, got2)
		assert.Equal(t, 6, got2.ExpectedSize)
		assert.Equal(t, 2, got2.CurrentSize)
		assert.Equal(t, t2, got2.FirstObserved)
	})

	t.Run("Get returns a copy isolated from internal state", func(t *testing.T) {
		checker := New(Config{})
		checker.Update(ctx, &observer.Observation{
			TargetSizes:           map[string]int{"ng1": 5},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 2)}},
		}, now)

		got := checker.Get("ng1")
		require.NotNil(t, got)
		got.ExpectedSize = 999
		got.CurrentSize = 888

		again := checker.Get("ng1")
		require.NotNil(t, again)
		assert.Equal(t, 5, again.ExpectedSize)
		assert.Equal(t, 2, again.CurrentSize)
	})
}

func TestFixSizes(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	provisionTimeout := 15 * time.Minute

	t.Run("nil observation is a no-op", func(t *testing.T) {
		checker := New(Config{ProvisionTimeGetter: &stubProvisionTimeGetter{defaultDuration: provisionTimeout}})
		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: nil,
			CurrentTime: baseTime,
		})
		assert.NoError(t, err)
		assert.False(t, fixed)
	})

	t.Run("no incorrect sizes performs zero RPCs", func(t *testing.T) {
		getterCalls := 0
		ng := &stubNodeGroup{id: "ng1"}
		checker := New(Config{
			ProvisionTimeGetter: &stubProvisionTimeGetter{
				defaultDuration: provisionTimeout,
				onCall:          func(cloudprovider.NodeGroup) { getterCalls++ },
			},
		})
		obs := &observer.Observation{
			AllNodeGroups:         []cloudprovider.NodeGroup{ng},
			TargetSizes:           map[string]int{"ng1": 3},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 3)}},
		}
		checker.Update(ctx, obs, baseTime)

		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(time.Hour),
		})
		assert.NoError(t, err)
		assert.False(t, fixed)
		assert.Equal(t, 0, getterCalls)
		assert.Empty(t, ng.decreaseCalls())
	})

	t.Run("drift shorter than or equal to maxNodeProvisionTime is not fixed", func(t *testing.T) {
		ng := &stubNodeGroup{id: "ng1"}
		checker := New(Config{
			ProvisionTimeGetter: &stubProvisionTimeGetter{defaultDuration: provisionTimeout},
		})
		obs := &observer.Observation{
			AllNodeGroups:         []cloudprovider.NodeGroup{ng},
			TargetSizes:           map[string]int{"ng1": 5},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 2)}},
		}
		checker.Update(ctx, obs, baseTime)

		// Strictly shorter than provisionTimeout.
		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(provisionTimeout - time.Second),
		})
		assert.NoError(t, err)
		assert.False(t, fixed)
		assert.Empty(t, ng.decreaseCalls())

		// Exact boundary (FirstObserved + maxNodeProvisionTime == CurrentTime) is not strictly before.
		fixed, err = checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(provisionTimeout),
		})
		assert.NoError(t, err)
		assert.False(t, fixed)
		assert.Empty(t, ng.decreaseCalls())
	})

	t.Run("drift older than maxNodeProvisionTime with delta < 0 decreases target size", func(t *testing.T) {
		ng := &stubNodeGroup{id: "ng1"}
		checker := New(Config{
			ProvisionTimeGetter: &stubProvisionTimeGetter{defaultDuration: provisionTimeout},
		})
		obs := &observer.Observation{
			AllNodeGroups:         []cloudprovider.NodeGroup{ng},
			TargetSizes:           map[string]int{"ng1": 5},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 2)}},
		}
		checker.Update(ctx, obs, baseTime)

		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(provisionTimeout + time.Second),
		})
		assert.NoError(t, err)
		assert.True(t, fixed)
		assert.Equal(t, []int{-3}, ng.decreaseCalls())
	})

	t.Run("drift older than maxNodeProvisionTime with delta > 0 does not decrease target size", func(t *testing.T) {
		ng := &stubNodeGroup{id: "ng1"}
		checker := New(Config{
			ProvisionTimeGetter: &stubProvisionTimeGetter{defaultDuration: provisionTimeout},
		})
		obs := &observer.Observation{
			AllNodeGroups:         []cloudprovider.NodeGroup{ng},
			TargetSizes:           map[string]int{"ng1": 3},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 5)}},
		}
		checker.Update(ctx, obs, baseTime)

		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(provisionTimeout + time.Minute),
		})
		assert.NoError(t, err)
		assert.False(t, fixed)
		assert.Empty(t, ng.decreaseCalls())
	})

	t.Run("ZeroOrMaxNodeScaling skips fixing and forwards NodeGroupDefaults", func(t *testing.T) {
		defaults := config.NodeGroupAutoscalingOptions{
			ZeroOrMaxNodeScaling: true,
			MaxNodeProvisionTime: 20 * time.Minute,
		}
		ng := &stubNodeGroup{
			id: "ng1",
			getOptionsFn: func(_ context.Context, d config.NodeGroupAutoscalingOptions) (*config.NodeGroupAutoscalingOptions, error) {
				return &config.NodeGroupAutoscalingOptions{ZeroOrMaxNodeScaling: d.ZeroOrMaxNodeScaling}, nil
			},
		}
		checker := New(Config{
			ProvisionTimeGetter: &stubProvisionTimeGetter{defaultDuration: provisionTimeout},
		})
		obs := &observer.Observation{
			AllNodeGroups:         []cloudprovider.NodeGroup{ng},
			TargetSizes:           map[string]int{"ng1": 5},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 1)}},
		}
		checker.Update(ctx, obs, baseTime)

		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation:       obs,
			CurrentTime:       baseTime.Add(time.Hour),
			NodeGroupDefaults: defaults,
		})
		assert.NoError(t, err)
		assert.False(t, fixed)
		assert.Empty(t, ng.decreaseCalls())
		require.Len(t, ng.receivedDefaults, 1)
		assert.Equal(t, defaults, ng.receivedDefaults[0])
	})

	t.Run("GetOptions ErrNotImplemented (direct and wrapped) is tolerated", func(t *testing.T) {
		ng1 := &stubNodeGroup{
			id: "ng1",
			getOptionsFn: func(_ context.Context, _ config.NodeGroupAutoscalingOptions) (*config.NodeGroupAutoscalingOptions, error) {
				return nil, cloudprovider.ErrNotImplemented
			},
		}
		ng2 := &stubNodeGroup{
			id: "ng2",
			getOptionsFn: func(_ context.Context, _ config.NodeGroupAutoscalingOptions) (*config.NodeGroupAutoscalingOptions, error) {
				return nil, fmt.Errorf("wrapped: %w", cloudprovider.ErrNotImplemented)
			},
		}
		checker := New(Config{
			ProvisionTimeGetter: &stubProvisionTimeGetter{defaultDuration: provisionTimeout},
		})
		obs := &observer.Observation{
			AllNodeGroups: []cloudprovider.NodeGroup{ng1, ng2},
			TargetSizes:   map[string]int{"ng1": 4, "ng2": 6},
			PerNodeGroupReadiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 2)},
				"ng2": {Registered: make([]string, 1)},
			},
		}
		checker.Update(ctx, obs, baseTime)

		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(time.Hour),
		})
		assert.NoError(t, err)
		assert.True(t, fixed)
		assert.Equal(t, []int{-2}, ng1.decreaseCalls())
		assert.Equal(t, []int{-5}, ng2.decreaseCalls())
	})

	t.Run("GetOptions real error returns error and preserves partial fixed flag", func(t *testing.T) {
		wantErr := errors.New("options backend failed")
		ng1 := &stubNodeGroup{id: "ng1"}
		ng2 := &stubNodeGroup{
			id: "ng2",
			getOptionsFn: func(_ context.Context, _ config.NodeGroupAutoscalingOptions) (*config.NodeGroupAutoscalingOptions, error) {
				return nil, wantErr
			},
		}
		checker := New(Config{
			ProvisionTimeGetter: &stubProvisionTimeGetter{defaultDuration: provisionTimeout},
		})
		obs := &observer.Observation{
			AllNodeGroups: []cloudprovider.NodeGroup{ng1, ng2},
			TargetSizes:   map[string]int{"ng1": 5, "ng2": 5},
			PerNodeGroupReadiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 3)},
				"ng2": {Registered: make([]string, 2)},
			},
		}
		checker.Update(ctx, obs, baseTime)

		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(time.Hour),
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, wantErr)
		assert.True(t, fixed)
		assert.Equal(t, []int{-2}, ng1.decreaseCalls())
		assert.Empty(t, ng2.decreaseCalls())
	})

	t.Run("GetMaxNodeProvisionTime error returns error and preserves partial fixed flag", func(t *testing.T) {
		wantErr := errors.New("config lookup failed")
		ng1 := &stubNodeGroup{id: "ng1"}
		ng2 := &stubNodeGroup{id: "ng2"}
		checker := New(Config{
			ProvisionTimeGetter: &stubProvisionTimeGetter{
				defaultDuration: provisionTimeout,
				errByNG:         map[string]error{"ng2": wantErr},
			},
		})
		obs := &observer.Observation{
			AllNodeGroups: []cloudprovider.NodeGroup{ng1, ng2},
			TargetSizes:   map[string]int{"ng1": 4, "ng2": 4},
			PerNodeGroupReadiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 1)},
				"ng2": {Registered: make([]string, 1)},
			},
		}
		checker.Update(ctx, obs, baseTime)

		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(time.Hour),
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, wantErr)
		assert.True(t, fixed)
		assert.Equal(t, []int{-3}, ng1.decreaseCalls())
		assert.Empty(t, ng2.decreaseCalls())
	})

	t.Run("nil ProvisionTimeGetter returns error without panicking", func(t *testing.T) {
		ng := &stubNodeGroup{id: "ng1"}
		checker := New(Config{})
		obs := &observer.Observation{
			AllNodeGroups:         []cloudprovider.NodeGroup{ng},
			TargetSizes:           map[string]int{"ng1": 5},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 1)}},
		}
		checker.Update(ctx, obs, baseTime)

		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(time.Hour),
		})
		require.Error(t, err)
		assert.False(t, fixed)
	})

	t.Run("DecreaseTargetSize failure returns partial fixed == true and error", func(t *testing.T) {
		wantErr := errors.New("cloud API quota error")
		ng1 := &stubNodeGroup{id: "ng1"}
		ng2 := &stubNodeGroup{
			id: "ng2",
			decreaseTargetFn: func(_ context.Context, _ int) error {
				return wantErr
			},
		}
		ng3 := &stubNodeGroup{id: "ng3"}
		checker := New(Config{
			ProvisionTimeGetter: &stubProvisionTimeGetter{defaultDuration: provisionTimeout},
		})
		obs := &observer.Observation{
			AllNodeGroups: []cloudprovider.NodeGroup{ng1, ng2, ng3},
			TargetSizes:   map[string]int{"ng1": 5, "ng2": 6, "ng3": 7},
			PerNodeGroupReadiness: map[string]observer.Readiness{
				"ng1": {Registered: make([]string, 2)},
				"ng2": {Registered: make([]string, 1)},
				"ng3": {Registered: make([]string, 1)},
			},
		}
		checker.Update(ctx, obs, baseTime)

		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(time.Hour),
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, wantErr)
		assert.True(t, fixed)
		assert.Equal(t, []int{-3}, ng1.decreaseCalls())
		assert.Equal(t, []int{-5}, ng2.decreaseCalls())
		assert.Empty(t, ng3.decreaseCalls())
	})

	t.Run("falls back to RunningNodeGroups when AllNodeGroups is empty", func(t *testing.T) {
		ng := &stubNodeGroup{id: "ng1"}
		checker := New(Config{
			ProvisionTimeGetter: &stubProvisionTimeGetter{defaultDuration: provisionTimeout},
		})
		obs := &observer.Observation{
			RunningNodeGroups:     []cloudprovider.NodeGroup{ng},
			TargetSizes:           map[string]int{"ng1": 5},
			PerNodeGroupReadiness: map[string]observer.Readiness{"ng1": {Registered: make([]string, 3)}},
		}
		checker.Update(ctx, obs, baseTime)

		fixed, err := checker.FixSizes(ctx, FixSizesRequest{
			Observation: obs,
			CurrentTime: baseTime.Add(time.Hour),
		})
		assert.NoError(t, err)
		assert.True(t, fixed)
		assert.Equal(t, []int{-2}, ng.decreaseCalls())
	})
}

func TestConcurrencyAndReentrancy(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	provisionTimeout := 5 * time.Minute

	var checker *Checker
	ng := &stubNodeGroup{id: "ng1"}
	obs := &observer.Observation{
		AllNodeGroups: []cloudprovider.NodeGroup{ng},
		TargetSizes:   map[string]int{"ng1": 5},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng1": {Registered: make([]string, 2)},
		},
	}

	ng.getOptionsFn = func(_ context.Context, _ config.NodeGroupAutoscalingOptions) (*config.NodeGroupAutoscalingOptions, error) {
		// Re-entrant read during cloud RPC must never deadlock.
		_ = checker.Get(ng.Id())
		return nil, cloudprovider.ErrNotImplemented
	}
	ng.decreaseTargetFn = func(callCtx context.Context, _ int) error {
		// Re-entrant read and write during DecreaseTargetSize prove no lock is held across RPCs.
		_ = checker.Get(ng.Id())
		checker.Update(callCtx, obs, baseTime)
		return nil
	}

	getter := &stubProvisionTimeGetter{
		defaultDuration: provisionTimeout,
		onCall: func(g cloudprovider.NodeGroup) {
			_ = checker.Get(g.Id())
		},
	}
	checker = New(Config{ProvisionTimeGetter: getter})
	checker.Update(ctx, obs, baseTime)

	const workers = 4
	const iterations = 50
	var wg sync.WaitGroup

	// Concurrent Update goroutines.
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				if j%10 == 0 {
					checker.Update(ctx, nil, baseTime.Add(time.Duration(j)*time.Second))
				} else {
					checker.Update(ctx, obs, baseTime)
				}
			}
		}(i)
	}

	// Concurrent Get goroutines.
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				if got := checker.Get("ng1"); got != nil {
					_ = got.ExpectedSize - got.CurrentSize
				}
			}
		}()
	}

	// Concurrent FixSizes goroutines (with re-entrant Get + Update inside DecreaseTargetSize).
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				_, err := checker.FixSizes(ctx, FixSizesRequest{
					Observation: obs,
					CurrentTime: baseTime.Add(time.Hour),
				})
				assert.NoError(t, err)
			}
		}()
	}

	wg.Wait()
}
