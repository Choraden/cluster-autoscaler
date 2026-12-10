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

package scaleup

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

type stubProvisionTimeGetter struct {
	mu       sync.Mutex
	duration time.Duration
	err      error
	calls    int
	onCall   func(ctx context.Context, ng cloudprovider.NodeGroup)
}

func (s *stubProvisionTimeGetter) GetMaxNodeProvisionTime(ctx context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	s.mu.Lock()
	s.calls++
	d := s.duration
	err := s.err
	onCall := s.onCall
	s.mu.Unlock()
	if onCall != nil {
		onCall(ctx, ng)
	}
	return d, err
}

func (s *stubProvisionTimeGetter) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type recordedEvent struct {
	eventType string
	reason    string
	message   string
}

type recordingEventRecorder struct {
	mu     sync.Mutex
	events []recordedEvent
	log    *[]string
}

func (r *recordingEventRecorder) Eventf(eventtype, reason, message string, args ...interface{}) {
	msg := fmt.Sprintf(message, args...)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, recordedEvent{
		eventType: eventtype,
		reason:    reason,
		message:   msg,
	})
	if r.log != nil {
		*r.log = append(*r.log, fmt.Sprintf("event:%s:%s:%s", eventtype, reason, msg))
	}
}

type callbackNodeGroup struct {
	*testprovider.TestNodeGroup
	onDecreaseTargetSize func(ctx context.Context, delta int) error
	onNodes              func(ctx context.Context) ([]cloudprovider.Instance, error)
}

func (ng *callbackNodeGroup) DecreaseTargetSize(ctx context.Context, delta int) error {
	if ng.onDecreaseTargetSize != nil {
		return ng.onDecreaseTargetSize(ctx, delta)
	}
	return ng.TestNodeGroup.DecreaseTargetSize(ctx, delta)
}

func (ng *callbackNodeGroup) Nodes(ctx context.Context) ([]cloudprovider.Instance, error) {
	if ng.onNodes != nil {
		return ng.onNodes(ctx)
	}
	return ng.TestNodeGroup.Nodes(ctx)
}

func newTestNodeGroup(id string, target int) *callbackNodeGroup {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	return &callbackNodeGroup{
		TestNodeGroup: provider.BuildNodeGroup(id, 0, 100, target, true, false, "", nil),
	}
}

func TestRegisterScaleUp(t *testing.T) {
	ctx := t.Context()
	now := time.Now().Truncate(time.Second)
	later := now.Add(time.Minute)
	provisionTime := 10 * time.Second

	getter := &stubProvisionTimeGetter{duration: provisionTime}
	tracker := NewTracker(Config{ProvisionTimeGetter: getter})
	ng1 := newTestNodeGroup("ng1", 5)

	// Nil node group is a safe no-op.
	tracker.RegisterScaleUp(ctx, nil, 5, now)
	assert.Equal(t, 0, getter.callCount())
	assert.False(t, tracker.HasStarted("ng1"))

	// Register positive delta creates request.
	tracker.RegisterScaleUp(ctx, ng1, 100, now)
	require.True(t, tracker.HasStarted("ng1"))
	assert.Equal(t, 100, tracker.ActiveIncrease("ng1"))
	assert.Equal(t, map[string]int{"ng1": 100}, tracker.ActiveIncreases())
	req := tracker.requests["ng1"]
	require.NotNil(t, req)
	assert.Equal(t, now, req.Time)
	assert.Equal(t, now.Add(provisionTime), req.ExpectedAddTime)
	assert.Equal(t, now.Add(-provisionTime), req.IgnoreUnregisteredBefore)

	// Mutating snapshot from ActiveIncreases must not affect tracker state.
	snap := tracker.ActiveIncreases()
	snap["ng1"] = 999
	snap["ng2"] = 42
	assert.Equal(t, 100, tracker.ActiveIncrease("ng1"))
	assert.Equal(t, 0, tracker.ActiveIncrease("ng2"))

	// Negative delta shrinks Increase without modifying Time, ExpectedAddTime, or IgnoreUnregisteredBefore.
	tracker.RegisterScaleUp(ctx, ng1, -20, later)
	assert.Equal(t, 80, tracker.ActiveIncrease("ng1"))
	assert.Equal(t, now, tracker.requests["ng1"].Time)
	assert.Equal(t, now.Add(provisionTime), tracker.requests["ng1"].ExpectedAddTime)
	assert.Equal(t, now.Add(-provisionTime), tracker.requests["ng1"].IgnoreUnregisteredBefore)

	// Positive delta extends Increase and shifts Time/ExpectedAddTime, keeping IgnoreUnregisteredBefore immutable.
	tracker.RegisterScaleUp(ctx, ng1, 30, later)
	assert.Equal(t, 110, tracker.ActiveIncrease("ng1"))
	assert.Equal(t, later, tracker.requests["ng1"].Time)
	assert.Equal(t, later.Add(provisionTime), tracker.requests["ng1"].ExpectedAddTime)
	assert.Equal(t, now.Add(-provisionTime), tracker.requests["ng1"].IgnoreUnregisteredBefore)

	// Negative delta reducing Increase to <= 0 deletes request.
	tracker.RegisterScaleUp(ctx, ng1, -110, later)
	assert.False(t, tracker.HasStarted("ng1"))
	assert.Equal(t, 0, tracker.ActiveIncrease("ng1"))
	assert.Empty(t, tracker.ActiveIncreases())

	// Negative delta on absent request is a no-op.
	tracker.RegisterScaleUp(ctx, ng1, -5, later)
	assert.False(t, tracker.HasStarted("ng1"))

	// Zero delta on absent request is a no-op.
	tracker.RegisterScaleUp(ctx, ng1, 0, later)
	assert.False(t, tracker.HasStarted("ng1"))

	// Error from ProvisionTimeGetter prevents creation/update.
	getter.err = errors.New("options failed")
	tracker.RegisterScaleUp(ctx, ng1, 5, now)
	assert.False(t, tracker.HasStarted("ng1"))

	// Nil ProvisionTimeGetter is handled gracefully.
	nilGetterTracker := NewTracker(Config{})
	nilGetterTracker.RegisterScaleUp(ctx, ng1, 5, now)
	assert.False(t, nilGetterTracker.HasStarted("ng1"))
}

func TestScaleUpTime(t *testing.T) {
	ctx := t.Context()
	now := time.Now().Truncate(time.Second)
	getter := &stubProvisionTimeGetter{duration: 15 * time.Minute}
	tracker := NewTracker(Config{ProvisionTimeGetter: getter})
	ng1 := newTestNodeGroup("ng1", 1)

	_, err := tracker.ScaleUpTime(nil)
	assert.ErrorContains(t, err, "failed to find scaleUpRequest for node group: unexpected node group passed")

	_, err = tracker.ScaleUpTime(ng1)
	assert.ErrorContains(t, err, "failed to find scaleUpRequest for node group: ng1")

	tracker.RegisterScaleUp(ctx, ng1, 2, now)
	got, err := tracker.ScaleUpTime(ng1)
	require.NoError(t, err)
	assert.Equal(t, now, got)

	// Negative delta preserves Time.
	tracker.RegisterScaleUp(ctx, ng1, -1, now.Add(time.Minute))
	got, err = tracker.ScaleUpTime(ng1)
	require.NoError(t, err)
	assert.Equal(t, now, got)

	// Positive delta shifts Time.
	extended := now.Add(2 * time.Minute)
	tracker.RegisterScaleUp(ctx, ng1, 1, extended)
	got, err = tracker.ScaleUpTime(ng1)
	require.NoError(t, err)
	assert.Equal(t, extended, got)
}

func TestIsScalingUpAndScalingUpNodeGroups(t *testing.T) {
	ctx := t.Context()
	now := time.Now().Truncate(time.Second)
	provisionTime := 15 * time.Minute

	asyncChecker := &asyncnodegroups.MockAsyncNodeGroupStateChecker{
		IsUpcomingNodeGroup: map[string]bool{
			"ng-async": true,
		},
	}
	tracker := NewTracker(
		Config{ProvisionTimeGetter: &stubProvisionTimeGetter{duration: provisionTime}},
		WithAsyncNodeGroupStateChecker(asyncChecker),
		nil, // nil option should be ignored safely
		WithAsyncNodeGroupStateChecker(nil),
		WithLogRecorder(nil),
	)

	ngActive := newTestNodeGroup("ng-active", 3)
	ngFulfilled := newTestNodeGroup("ng-fulfilled", 2)
	ngUnknown := newTestNodeGroup("ng-unknown", 1)
	ngLongUnregRecent := newTestNodeGroup("ng-long-recent", 2)
	ngLongUnregOld := newTestNodeGroup("ng-long-old", 2)
	ngLongUnregAboveTarget := newTestNodeGroup("ng-long-above", 2)
	ngAsync := newTestNodeGroup("ng-async", 2)

	for _, ng := range []*callbackNodeGroup{ngActive, ngFulfilled, ngUnknown, ngLongUnregRecent, ngLongUnregOld, ngLongUnregAboveTarget, ngAsync} {
		tracker.RegisterScaleUp(ctx, ng, 1, now)
	}

	// Nil observation returns false / empty.
	assert.False(t, tracker.IsScalingUp(ctx, nil, "ng-active"))
	assert.True(t, tracker.ScalingUpNodeGroups(ctx, nil).Equal(sets.New[string]()))

	obs := &observer.Observation{
		TargetSizes: map[string]int{
			"ng-active":      3,
			"ng-fulfilled":   2,
			"ng-long-recent": 2,
			"ng-long-old":    2,
			"ng-long-above":  2,
			"ng-async":       2,
		},
		UnknownTargetSizes: map[string]bool{
			"ng-unknown": true,
		},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng-active":      {Ready: []string{"a1"}},
			"ng-fulfilled":   {Ready: []string{"f1", "f2"}},
			"ng-long-recent": {Ready: []string{"r1"}, LongUnregistered: []string{"r-unreg"}},
			"ng-long-old":    {Ready: []string{"o1"}, LongUnregistered: []string{"o-unreg"}},
			// Ready(2) + LongUnregistered(1) = 3 > Target(2), so upcoming = -1; adding 1 matching LongUnregistered gives 0.
			"ng-long-above": {Ready: []string{"ab1", "ab2"}, LongUnregistered: []string{"ab-unreg"}},
		},
		UnregisteredNodes: map[string]observer.UnregisteredNode{
			"r-unreg":  {UnregisteredSince: now.Add(-15 * time.Minute)},             // exact boundary (not before) -> counts
			"o-unreg":  {UnregisteredSince: now.Add(-15*time.Minute - time.Second)}, // before IgnoreUnregisteredBefore -> ignored
			"ab-unreg": {UnregisteredSince: now},                                    // belongs to request, but ready already satisfies target
		},
	}

	assert.False(t, tracker.IsScalingUp(ctx, obs, "ng-missing"))
	assert.True(t, tracker.IsScalingUp(ctx, obs, "ng-active"))
	assert.False(t, tracker.IsScalingUp(ctx, obs, "ng-fulfilled"))
	assert.True(t, tracker.IsScalingUp(ctx, obs, "ng-unknown"))
	assert.True(t, tracker.IsScalingUp(ctx, obs, "ng-long-recent"))
	assert.False(t, tracker.IsScalingUp(ctx, obs, "ng-long-old"))
	assert.False(t, tracker.IsScalingUp(ctx, obs, "ng-long-above"))
	assert.True(t, tracker.IsScalingUp(ctx, obs, "ng-async"))

	// ScalingUpNodeGroups excludes async upcoming node groups.
	gotSet := tracker.ScalingUpNodeGroups(ctx, obs)
	assert.Equal(t, sets.New("ng-active", "ng-unknown", "ng-long-recent"), gotSet)
}

func TestReconcileCompletionsAndTimeouts(t *testing.T) {
	ctx := t.Context()
	now := time.Now().Truncate(time.Second)
	provisionTime := 2 * time.Minute

	asyncChecker := &asyncnodegroups.MockAsyncNodeGroupStateChecker{
		IsUpcomingNodeGroup: map[string]bool{
			"ng-async": true,
		},
	}
	getter := &stubProvisionTimeGetter{duration: provisionTime}
	tracker := NewTracker(
		Config{ProvisionTimeGetter: getter},
		WithAsyncNodeGroupStateChecker(asyncChecker),
	)

	ngDone := newTestNodeGroup("ng-done", 2)
	ngAtDeadline := newTestNodeGroup("ng-at-deadline", 2)
	ngTimedOutPartial := newTestNodeGroup("ng-timeout-partial", 5)
	ngUnknownTimedOut := newTestNodeGroup("ng-unknown-timeout", 1)
	ngAsync := newTestNodeGroup("ng-async", 2)

	tracker.RegisterScaleUp(ctx, ngDone, 1, now.Add(-3*time.Minute))
	tracker.RegisterScaleUp(ctx, ngAtDeadline, 1, now.Add(-2*time.Minute))      // ExpectedAddTime == now (not strictly before)
	tracker.RegisterScaleUp(ctx, ngTimedOutPartial, 4, now.Add(-3*time.Minute)) // Requested 4, only 2 arrived
	tracker.RegisterScaleUp(ctx, ngUnknownTimedOut, 2, now.Add(-3*time.Minute))
	tracker.RegisterScaleUp(ctx, ngAsync, 2, now.Add(-10*time.Minute))

	callsBeforeReconcile := getter.callCount()

	// Nil observation must be a no-op and preserve all requests.
	nilRes := tracker.Reconcile(ctx, nil, now)
	assert.Empty(t, nilRes.FailedScaleUps)
	assert.Empty(t, nilRes.Timeouts)
	assert.Empty(t, nilRes.InstanceErrorEvents)
	assert.True(t, tracker.HasStarted("ng-done"))

	obs := &observer.Observation{
		TargetSizes: map[string]int{
			"ng-done":            2,
			"ng-at-deadline":     2,
			"ng-timeout-partial": 5,
		},
		UnknownTargetSizes: map[string]bool{
			"ng-unknown-timeout": true,
		},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng-done":            {Ready: []string{"d1", "d2"}},
			"ng-at-deadline":     {Ready: []string{"ad1"}},
			"ng-timeout-partial": {Ready: []string{"tp1", "tp2"}}, // 2 ready out of target 5; revert must still use full Increase=4
		},
	}

	res := tracker.Reconcile(ctx, obs, now)

	// Reconcile must perform zero ProvisionTimeGetter RPCs.
	assert.Equal(t, callsBeforeReconcile, getter.callCount())

	// Completed and timed-out requests are removed; at-deadline and async requests remain.
	assert.False(t, tracker.HasStarted("ng-done"))
	assert.True(t, tracker.HasStarted("ng-at-deadline"))
	assert.False(t, tracker.HasStarted("ng-timeout-partial"))
	assert.False(t, tracker.HasStarted("ng-unknown-timeout"))
	assert.True(t, tracker.HasStarted("ng-async"))

	require.Len(t, res.FailedScaleUps, 2)
	require.Len(t, res.Timeouts, 2)
	assert.Empty(t, res.InstanceErrorEvents)

	failedByNG := map[string]FailedScaleUp{}
	for _, f := range res.FailedScaleUps {
		failedByNG[f.NodeGroup.Id()] = f
	}
	assert.Equal(t, FailedScaleUp{
		NodeGroup: ngTimedOutPartial,
		Delta:     4,
		ErrorInfo: cloudprovider.InstanceErrorInfo{
			ErrorClass:   cloudprovider.OtherErrorClass,
			ErrorCode:    string(metrics.Timeout),
			ErrorMessage: "Scale-up timed out for node group ng-timeout-partial after 3m0s",
		},
	}, failedByNG["ng-timeout-partial"])
	assert.Equal(t, FailedScaleUp{
		NodeGroup: ngUnknownTimedOut,
		Delta:     2,
		ErrorInfo: cloudprovider.InstanceErrorInfo{
			ErrorClass:   cloudprovider.OtherErrorClass,
			ErrorCode:    string(metrics.Timeout),
			ErrorMessage: "Scale-up timed out for node group ng-unknown-timeout after 3m0s",
		},
	}, failedByNG["ng-unknown-timeout"])

	timeoutsByNG := map[string]TimedOutScaleUp{}
	for _, to := range res.Timeouts {
		require.NotNil(t, to.Revert)
		timeoutsByNG[to.Revert.NodeGroup.Id()] = to
	}
	assert.Equal(t, TimedOutScaleUp{
		Event: ReconcileEvent{
			Reason:  "ScaleUpTimedOut",
			Message: "Nodes added to group ng-timeout-partial failed to register within 3m0s",
		},
		Revert: &TargetSizeRevert{
			NodeGroup: ngTimedOutPartial,
			Delta:     4, // Full original request increase, not targetSize - ready.
			Duration:  3 * time.Minute,
		},
	}, timeoutsByNG["ng-timeout-partial"])
	assert.Equal(t, TimedOutScaleUp{
		Event: ReconcileEvent{
			Reason:  "ScaleUpTimedOut",
			Message: "Nodes added to group ng-unknown-timeout failed to register within 3m0s",
		},
		Revert: &TargetSizeRevert{
			NodeGroup: ngUnknownTimedOut,
			Delta:     2,
			Duration:  3 * time.Minute,
		},
	}, timeoutsByNG["ng-unknown-timeout"])
}

func TestReconcileInstanceCreationErrors(t *testing.T) {
	t.Run("unseen errors shrink request and previously seen errors are ignored", func(t *testing.T) {
		ctx := t.Context()
		now := time.Now().Truncate(time.Second)
		getter := &stubProvisionTimeGetter{duration: 10 * time.Minute}
		tracker := NewTracker(Config{ProvisionTimeGetter: getter})

		ng1 := newTestNodeGroup("ng1", 4)
		ngNoReq := newTestNodeGroup("ng-no-req", 2)
		tracker.RegisterScaleUp(ctx, ng1, 3, now)
		callsBeforeReconcile := getter.callCount()

		obs := &observer.Observation{
			RunningNodeGroups: []cloudprovider.NodeGroup{ng1, ngNoReq},
			TargetSizes: map[string]int{
				"ng1":       4,
				"ng-no-req": 2,
			},
			PerNodeGroupReadiness: map[string]observer.Readiness{
				"ng1": {Ready: []string{"n0"}},
			},
			PreviousInstances: map[string][]cloudprovider.Instance{
				"ng1": {
					{
						Id: "seen-err",
						Status: &cloudprovider.InstanceStatus{
							State: cloudprovider.InstanceCreating,
							ErrorInfo: &cloudprovider.InstanceErrorInfo{
								ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
								ErrorCode:    "STOCKOUT",
								ErrorMessage: "out of stock",
							},
						},
					},
				},
			},
			Instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{
						Id: "seen-err",
						Status: &cloudprovider.InstanceStatus{
							State: cloudprovider.InstanceCreating,
							ErrorInfo: &cloudprovider.InstanceErrorInfo{
								ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
								ErrorCode:    "STOCKOUT",
								ErrorMessage: "out of stock",
							},
						},
					},
					{
						Id: "new-err-1",
						Status: &cloudprovider.InstanceStatus{
							State: cloudprovider.InstanceCreating,
							ErrorInfo: &cloudprovider.InstanceErrorInfo{
								ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
								ErrorCode:    "STOCKOUT",
								ErrorMessage: "out of stock",
							},
						},
					},
					{
						Id: "new-err-2",
						Status: &cloudprovider.InstanceStatus{
							State: cloudprovider.InstanceCreating,
							ErrorInfo: &cloudprovider.InstanceErrorInfo{
								ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
								ErrorCode:    "STOCKOUT",
								ErrorMessage: "out of stock",
							},
						},
					},
					{
						Id: "running-ignored",
						Status: &cloudprovider.InstanceStatus{
							State: cloudprovider.InstanceRunning,
							ErrorInfo: &cloudprovider.InstanceErrorInfo{
								ErrorClass:   cloudprovider.OtherErrorClass,
								ErrorCode:    "IGNORED",
								ErrorMessage: "ignored",
							},
						},
					},
				},
				"ng-no-req": {
					{
						Id: "untracked-err",
						Status: &cloudprovider.InstanceStatus{
							State: cloudprovider.InstanceCreating,
							ErrorInfo: &cloudprovider.InstanceErrorInfo{
								ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
								ErrorCode:    "STOCKOUT",
								ErrorMessage: "no active request",
							},
						},
					},
				},
			},
		}

		res := tracker.Reconcile(ctx, obs, now)

		// Reconcile must not call ProvisionTimeGetter even when shrinking requests.
		assert.Equal(t, callsBeforeReconcile, getter.callCount())

		// 3 - 2 unseen errors = 1 remaining increase.
		assert.True(t, tracker.HasStarted("ng1"))
		assert.Equal(t, 1, tracker.ActiveIncrease("ng1"))
		assert.Empty(t, res.Timeouts)
		require.Len(t, res.FailedScaleUps, 1)
		assert.Equal(t, FailedScaleUp{
			NodeGroup: ng1,
			Delta:     2,
			ErrorInfo: cloudprovider.InstanceErrorInfo{
				ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
				ErrorCode:    "STOCKOUT",
				ErrorMessage: "out of stock",
			},
		}, res.FailedScaleUps[0])
		require.Len(t, res.InstanceErrorEvents, 1)
		assert.Equal(t, ReconcileEvent{
			Reason:  "ScaleUpFailed",
			Message: "Failed adding 2 nodes to group ng1 due to OutOfResource.STOCKOUT; source errors: out of stock",
		}, res.InstanceErrorEvents[0])
	})

	t.Run("timed-out request in phase 1 does not double-report instance errors in phase 2", func(t *testing.T) {
		ctx := t.Context()
		now := time.Now().Truncate(time.Second)
		tracker := NewTracker(Config{ProvisionTimeGetter: &stubProvisionTimeGetter{duration: time.Minute}})

		ng1 := newTestNodeGroup("ng1", 2)
		tracker.RegisterScaleUp(ctx, ng1, 1, now.Add(-2*time.Minute))

		obs := &observer.Observation{
			RunningNodeGroups: []cloudprovider.NodeGroup{ng1},
			TargetSizes:       map[string]int{"ng1": 2},
			Instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{
						Id: "err-1",
						Status: &cloudprovider.InstanceStatus{
							State: cloudprovider.InstanceCreating,
							ErrorInfo: &cloudprovider.InstanceErrorInfo{
								ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
								ErrorCode:    "STOCKOUT",
								ErrorMessage: "stockout",
							},
						},
					},
				},
			},
		}

		res := tracker.Reconcile(ctx, obs, now)
		assert.False(t, tracker.HasStarted("ng1"))
		assert.Len(t, res.Timeouts, 1)
		assert.Empty(t, res.InstanceErrorEvents)
		require.Len(t, res.FailedScaleUps, 1)
		assert.Equal(t, string(metrics.Timeout), res.FailedScaleUps[0].ErrorInfo.ErrorCode)
	})

	t.Run("re-checks isScalingUp on every errorCode iteration", func(t *testing.T) {
		ctx := t.Context()
		now := time.Now().Truncate(time.Second)
		tracker := NewTracker(Config{ProvisionTimeGetter: &stubProvisionTimeGetter{duration: 10 * time.Minute}})

		ng1 := newTestNodeGroup("ng1", 3)
		// Increase is 1, while there are two distinct error codes with 1 unseen instance each.
		// Processing the first error code deletes the request, so the second error code must see !isScalingUpLocked and be skipped.
		tracker.RegisterScaleUp(ctx, ng1, 1, now)

		obs := &observer.Observation{
			RunningNodeGroups: []cloudprovider.NodeGroup{ng1},
			TargetSizes:       map[string]int{"ng1": 3},
			Instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{
						Id: "err-a",
						Status: &cloudprovider.InstanceStatus{
							State: cloudprovider.InstanceCreating,
							ErrorInfo: &cloudprovider.InstanceErrorInfo{
								ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
								ErrorCode:    "QUOTA",
								ErrorMessage: "quota exceeded",
							},
						},
					},
					{
						Id: "err-b",
						Status: &cloudprovider.InstanceStatus{
							State: cloudprovider.InstanceCreating,
							ErrorInfo: &cloudprovider.InstanceErrorInfo{
								ErrorClass:   cloudprovider.OtherErrorClass,
								ErrorCode:    "INTERNAL",
								ErrorMessage: "internal error",
							},
						},
					},
				},
			},
		}

		res := tracker.Reconcile(ctx, obs, now)
		assert.False(t, tracker.HasStarted("ng1"))
		assert.Len(t, res.FailedScaleUps, 1)
		assert.Len(t, res.InstanceErrorEvents, 1)

		// Now with Increase == 3, both error codes should be processed, leaving Increase == 1.
		tracker.RegisterScaleUp(ctx, ng1, 3, now)
		res = tracker.Reconcile(ctx, obs, now)
		assert.True(t, tracker.HasStarted("ng1"))
		assert.Equal(t, 1, tracker.ActiveIncrease("ng1"))
		assert.Len(t, res.FailedScaleUps, 2)
		assert.Len(t, res.InstanceErrorEvents, 2)
	})
}

func TestExecuteRevertsOrderingAndFormatting(t *testing.T) {
	ctx := t.Context()
	var timeline []string
	recorder := &recordingEventRecorder{log: &timeline}

	ngFailRevert := newTestNodeGroup("ng-fail-revert", 5)
	ngFailRevert.onDecreaseTargetSize = func(_ context.Context, delta int) error {
		timeline = append(timeline, fmt.Sprintf("decrease:ng-fail-revert:%d", delta))
		return errors.New("cloud API error")
	}

	ngOKRevert := newTestNodeGroup("ng-ok-revert", 3)
	ngOKRevert.onDecreaseTargetSize = func(_ context.Context, delta int) error {
		timeline = append(timeline, fmt.Sprintf("decrease:ng-ok-revert:%d", delta))
		return nil
	}

	tracker := NewTracker(Config{}, WithLogRecorder(recorder))
	res := ReconcileResult{
		Timeouts: []TimedOutScaleUp{
			{
				Event: ReconcileEvent{
					Reason:  "ScaleUpTimedOut",
					Message: "Nodes added to group ng-fail-revert failed to register within 3m0s",
				},
				Revert: &TargetSizeRevert{
					NodeGroup: ngFailRevert,
					Delta:     4,
					Duration:  3 * time.Minute,
				},
			},
			{
				Event: ReconcileEvent{
					Reason:  "ScaleUpTimedOut",
					Message: "Nodes added to group ng-ok-revert failed to register within 2m0s",
				},
				Revert: &TargetSizeRevert{
					NodeGroup: ngOKRevert,
					Delta:     2,
					Duration:  2 * time.Minute,
				},
			},
		},
		InstanceErrorEvents: []ReconcileEvent{
			{
				Reason:  "ScaleUpFailed",
				Message: "Failed adding 1 nodes to group ng-other due to Other.ERR; source errors: 100% quota used",
			},
		},
	}

	tracker.ExecuteReverts(ctx, res)

	expectedTimeline := []string{
		"event:Warning:ScaleUpTimedOut:Nodes added to group ng-fail-revert failed to register within 3m0s",
		"decrease:ng-fail-revert:-4",
		"event:Warning:FailedToRevertScaleUp:Failed to decrease target size for group ng-fail-revert after scale-up timeout: cloud API error",
		"event:Warning:ScaleUpTimedOut:Nodes added to group ng-ok-revert failed to register within 2m0s",
		"decrease:ng-ok-revert:-2",
		"event:Warning:ScaleUpFailed:Failed adding 1 nodes to group ng-other due to Other.ERR; source errors: 100% quota used",
	}
	assert.Equal(t, expectedTimeline, timeline)

	// Verify nil LogRecorder executes DecreaseTargetSize without panicking.
	nilRecorderTracker := NewTracker(Config{})
	var called int
	ngNilRec := newTestNodeGroup("ng-nil-rec", 2)
	ngNilRec.onDecreaseTargetSize = func(_ context.Context, delta int) error {
		called++
		assert.Equal(t, -2, delta)
		return errors.New("revert failed")
	}
	assert.NotPanics(t, func() {
		nilRecorderTracker.ExecuteReverts(ctx, ReconcileResult{
			Timeouts: []TimedOutScaleUp{
				{
					Event:  ReconcileEvent{Reason: "ScaleUpTimedOut", Message: "timed out"},
					Revert: &TargetSizeRevert{NodeGroup: ngNilRec, Delta: 2},
				},
			},
			InstanceErrorEvents: []ReconcileEvent{
				{Reason: "ScaleUpFailed", Message: "failed"},
			},
		})
	})
	assert.Equal(t, 1, called)
}

func TestRegisterScaleUpResolvesProvisionTimeUnlocked(t *testing.T) {
	ctx := t.Context()
	now := time.Now().Truncate(time.Second)

	var tracker *Tracker
	var callbackCalls atomic.Int32
	getter := &stubProvisionTimeGetter{
		duration: 5 * time.Minute,
		onCall: func(ctx context.Context, ng cloudprovider.NodeGroup) {
			callbackCalls.Add(1)
			// Re-entrantly invoke read methods on Tracker; would deadlock if mu.Lock() were held.
			_ = tracker.HasStarted(ng.Id())
			_, _ = tracker.ScaleUpTime(ng)
			_ = tracker.ActiveIncrease(ng.Id())
			_ = tracker.IsScalingUp(ctx, nil, ng.Id())
			_ = tracker.ScalingUpNodeGroups(ctx, nil)
		},
	}
	tracker = NewTracker(Config{ProvisionTimeGetter: getter})
	ng := newTestNodeGroup("ng1", 2)

	done := make(chan struct{})
	go func() {
		defer close(done)
		tracker.RegisterScaleUp(ctx, ng, 2, now)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RegisterScaleUp deadlocked while calling ProvisionTimeGetter")
	}

	assert.Equal(t, int32(1), callbackCalls.Load())
	assert.True(t, tracker.HasStarted("ng1"))
	assert.Equal(t, 2, tracker.ActiveIncrease("ng1"))
}

func TestExecuteRevertsDecreaseTargetSizeReentrant(t *testing.T) {
	ctx := t.Context()
	now := time.Now().Truncate(time.Second)

	getter := &stubProvisionTimeGetter{duration: time.Minute}
	recorder := &recordingEventRecorder{}
	tracker := NewTracker(Config{ProvisionTimeGetter: getter}, WithLogRecorder(recorder))

	var decreaseCalls atomic.Int32
	ng := newTestNodeGroup("ng1", 3)
	ng.onDecreaseTargetSize = func(ctx context.Context, delta int) error {
		decreaseCalls.Add(1)
		assert.Equal(t, -2, delta)
		// Re-entrantly call both read and write Tracker methods inside DecreaseTargetSize.
		assert.False(t, tracker.HasStarted("ng1"))
		_, err := tracker.ScaleUpTime(ng)
		assert.Error(t, err)
		assert.Equal(t, 0, tracker.ActiveIncrease("ng1"))
		// Verify even mutating calls (taking mu.Lock) do not deadlock.
		tracker.RegisterScaleUp(ctx, newTestNodeGroup("ng-reentrant", 1), 1, now)
		return nil
	}

	tracker.RegisterScaleUp(ctx, ng, 2, now.Add(-2*time.Minute))
	obs := &observer.Observation{
		TargetSizes: map[string]int{"ng1": 3},
	}
	res := tracker.Reconcile(ctx, obs, now)
	require.Len(t, res.Timeouts, 1)

	done := make(chan struct{})
	go func() {
		defer close(done)
		tracker.ExecuteReverts(ctx, res)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ExecuteReverts deadlocked when DecreaseTargetSize called back into Tracker")
	}

	assert.Equal(t, int32(1), decreaseCalls.Load())
	assert.True(t, tracker.HasStarted("ng-reentrant"))
}

func TestConcurrentScaleUpTimeFromNodesCallback(t *testing.T) {
	ctx := t.Context()
	now := time.Now().Truncate(time.Second)

	getter := &stubProvisionTimeGetter{duration: time.Minute}
	recorder := &recordingEventRecorder{}
	tracker := NewTracker(Config{ProvisionTimeGetter: getter}, WithLogRecorder(recorder))

	var nodesCalls atomic.Int32
	ng := newTestNodeGroup("ng1", 3)
	ng.onNodes = func(_ context.Context) ([]cloudprovider.Instance, error) {
		nodesCalls.Add(1)
		// Simulates a cloud provider whose NodeGroup.Nodes() queries ScaleUpTime.
		_, _ = tracker.ScaleUpTime(ng)
		return []cloudprovider.Instance{}, nil
	}

	obs := &observer.Observation{
		RunningNodeGroups: []cloudprovider.NodeGroup{ng},
		TargetSizes:       map[string]int{"ng1": 3},
		PerNodeGroupReadiness: map[string]observer.Readiness{
			"ng1": {Ready: []string{"n1"}},
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		const iterations = 100

		// Goroutines simulating NodeGroup.Nodes() calling ScaleUpTime concurrently.
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range iterations {
					_, err := ng.Nodes(ctx)
					assert.NoError(t, err)
					_ = tracker.HasStarted("ng1")
					_ = tracker.ActiveIncrease("ng1")
					_ = tracker.ActiveIncreases()
					_ = tracker.IsScalingUp(ctx, obs, "ng1")
					_ = tracker.ScalingUpNodeGroups(ctx, obs)
				}
			}()
		}

		// Goroutine registering and shrinking scale-up requests.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range iterations {
				ts := now.Add(time.Duration(i) * time.Second)
				tracker.RegisterScaleUp(ctx, ng, 2, ts)
				tracker.RegisterScaleUp(ctx, ng, -1, ts)
			}
		}()

		// Goroutine reconciling and executing reverts concurrently.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range iterations {
				ts := now.Add(time.Duration(i)*time.Second + 2*time.Minute)
				res := tracker.Reconcile(ctx, obs, ts)
				tracker.ExecuteReverts(ctx, res)
			}
		}()

		wg.Wait()
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("concurrent ScaleUpTime / RegisterScaleUp / Reconcile deadlocked")
	}

	assert.Equal(t, int32(400), nodesCalls.Load())
}

func TestBuildInstanceToErrorCodeMappings(t *testing.T) {
	codeOOR := errorCode{code: "QUOTA", class: cloudprovider.OutOfResourcesErrorClass}
	codeOther := errorCode{code: "INTERNAL", class: cloudprovider.OtherErrorClass}

	assert.Equal(t, "OutOfResource.QUOTA", codeOOR.String())
	assert.Equal(t, "Other.INTERNAL", codeOther.String())

	instances := []cloudprovider.Instance{
		{Id: "nil-status", Status: nil},
		{Id: "creating-no-err", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
		{
			Id: "running-with-err",
			Status: &cloudprovider.InstanceStatus{
				State:     cloudprovider.InstanceRunning,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{ErrorClass: cloudprovider.OutOfResourcesErrorClass, ErrorCode: "QUOTA", ErrorMessage: "ignored"},
			},
		},
		{
			Id: "deleting-with-err",
			Status: &cloudprovider.InstanceStatus{
				State:     cloudprovider.InstanceDeleting,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{ErrorClass: cloudprovider.OutOfResourcesErrorClass, ErrorCode: "QUOTA", ErrorMessage: "ignored"},
			},
		},
		{
			Id: "creating-oor-1",
			Status: &cloudprovider.InstanceStatus{
				State:     cloudprovider.InstanceCreating,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{ErrorClass: cloudprovider.OutOfResourcesErrorClass, ErrorCode: "QUOTA", ErrorMessage: "cpu quota exceeded"},
			},
		},
		{
			Id: "creating-oor-2-dup-msg",
			Status: &cloudprovider.InstanceStatus{
				State:     cloudprovider.InstanceCreating,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{ErrorClass: cloudprovider.OutOfResourcesErrorClass, ErrorCode: "QUOTA", ErrorMessage: "cpu quota exceeded"},
			},
		},
		{
			Id: "creating-oor-3-new-msg",
			Status: &cloudprovider.InstanceStatus{
				State:     cloudprovider.InstanceCreating,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{ErrorClass: cloudprovider.OutOfResourcesErrorClass, ErrorCode: "QUOTA", ErrorMessage: "gpu quota exceeded"},
			},
		},
		{
			Id: "creating-other-1",
			Status: &cloudprovider.InstanceStatus{
				State:     cloudprovider.InstanceCreating,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{ErrorClass: cloudprovider.OtherErrorClass, ErrorCode: "INTERNAL", ErrorMessage: "backend error"},
			},
		},
	}

	instanceToCode, uniqueMsgs, codeToInstances := buildInstanceToErrorCodeMappings(instances)

	assert.Equal(t, map[string]errorCode{
		"creating-oor-1":         codeOOR,
		"creating-oor-2-dup-msg": codeOOR,
		"creating-oor-3-new-msg": codeOOR,
		"creating-other-1":       codeOther,
	}, instanceToCode)

	require.Len(t, uniqueMsgs, 2)
	assert.ElementsMatch(t, []string{"cpu quota exceeded", "gpu quota exceeded"}, uniqueMsgs[codeOOR])
	assert.ElementsMatch(t, []string{"backend error"}, uniqueMsgs[codeOther])

	require.Len(t, codeToInstances, 2)
	instanceIDs := func(list []cloudprovider.Instance) []string {
		ids := make([]string, 0, len(list))
		for _, inst := range list {
			ids = append(ids, inst.Id)
		}
		return ids
	}
	assert.ElementsMatch(t, []string{"creating-oor-1", "creating-oor-2-dup-msg", "creating-oor-3-new-msg"}, instanceIDs(codeToInstances[codeOOR]))
	assert.ElementsMatch(t, []string{"creating-other-1"}, instanceIDs(codeToInstances[codeOther]))

	emptyInstToCode, emptyMsgs, emptyCodeToInst := buildInstanceToErrorCodeMappings(nil)
	assert.Empty(t, emptyInstToCode)
	assert.Empty(t, emptyMsgs)
	assert.Empty(t, emptyCodeToInst)
}

func TestBuildErrorMessageEventString(t *testing.T) {
	testCases := []struct {
		name     string
		messages []string
		want     string
	}{
		{
			name:     "empty",
			messages: nil,
			want:     "",
		},
		{
			name:     "single message",
			messages: []string{"err1"},
			want:     "err1",
		},
		{
			name:     "exactly three messages has no ellipsis",
			messages: []string{"err1", "err2", "err3"},
			want:     "err1, err2, err3",
		},
		{
			name:     "more than three messages appends ellipsis",
			messages: []string{"err1", "err2", "err3", "err4"},
			want:     "err1, err2, err3, err4, ...",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, buildErrorMessageEventString(tc.messages))
		})
	}
}

// Verify compile-time interface compliance for EventRecorder with apiv1 event types.
var _ EventRecorder = (*recordingEventRecorder)(nil)
var _ = apiv1.EventTypeWarning
