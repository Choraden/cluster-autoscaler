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
	"fmt"
	"sync"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	klog "k8s.io/klog/v2"
)

// ScaleUpRequest contains information about the requested node group scale up.
type ScaleUpRequest struct {
	// NodeGroup is the node group to be scaled up.
	NodeGroup cloudprovider.NodeGroup
	// Time is the time when the request was submitted.
	Time time.Time
	// IgnoreUnregisteredBefore is set when the request is first submitted. Nodes first seen before it had already
	// exceeded the max node provision time by then, so they don't belong to the request. Unlike Time, it doesn't
	// change when the request is extended.
	IgnoreUnregisteredBefore time.Time
	// ExpectedAddTime is the time at which the request should be fulfilled.
	ExpectedAddTime time.Time
	// Increase is how much the node group is increased.
	Increase int
}

// FailedScaleUp describes a scale-up failure detected during reconciliation
// (either a provisioning timeout or a cloud provider instance creation error).
type FailedScaleUp struct {
	NodeGroup cloudprovider.NodeGroup
	Delta     int
	ErrorInfo cloudprovider.InstanceErrorInfo
}

// TargetSizeRevert describes a target-size decrease to execute for a timed-out scale-up request.
type TargetSizeRevert struct {
	NodeGroup cloudprovider.NodeGroup
	Delta     int
	Duration  time.Duration
}

// ReconcileEvent represents a Kubernetes warning event to be emitted during ExecuteReverts.
type ReconcileEvent struct {
	Reason  string
	Message string
}

// TimedOutScaleUp pairs a timeout warning event with an optional target-size revert action so
// ExecuteReverts preserves exact legacy per-timeout ordering (ScaleUpTimedOut -> DecreaseTargetSize ->
// FailedToRevertScaleUp on error).
type TimedOutScaleUp struct {
	Event  ReconcileEvent
	Revert *TargetSizeRevert
}

// ReconcileResult holds side effects produced by Tracker.Reconcile to be executed outside locks.
type ReconcileResult struct {
	FailedScaleUps      []FailedScaleUp
	Timeouts            []TimedOutScaleUp
	InstanceErrorEvents []ReconcileEvent
}

// ProvisionTimeGetter retrieves the maximum node provisioning time for a node group.
type ProvisionTimeGetter interface {
	GetMaxNodeProvisionTime(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (time.Duration, error)
}

// EventRecorder records Kubernetes events for scale-up timeouts, reverts, and instance creation failures.
type EventRecorder interface {
	Eventf(eventtype, reason, message string, args ...interface{})
}

// Config holds dependencies for constructing a Tracker.
type Config struct {
	ProvisionTimeGetter        ProvisionTimeGetter
	AsyncNodeGroupStateChecker asyncnodegroups.AsyncNodeGroupStateChecker
	LogRecorder                EventRecorder
}

// Option configures optional dependencies of Tracker.
type Option func(*Config)

// WithAsyncNodeGroupStateChecker sets the checker used to identify asynchronously-creating
// (upcoming) node groups. Passing nil keeps the configured or default no-op checker.
func WithAsyncNodeGroupStateChecker(checker asyncnodegroups.AsyncNodeGroupStateChecker) Option {
	return func(c *Config) {
		if checker != nil {
			c.AsyncNodeGroupStateChecker = checker
		}
	}
}

// WithLogRecorder sets the event recorder used to emit scale-up warning events.
// Passing nil is a no-op.
func WithLogRecorder(recorder EventRecorder) Option {
	return func(c *Config) {
		if recorder != nil {
			c.LogRecorder = recorder
		}
	}
}

// Tracker owns the in-flight scale-up request lifecycle: registering/extending/shrinking requests,
// reconciling completions, timeouts, and instance creation errors against immutable Observation snapshots,
// and executing target-size reverts and warning events completely unlocked.
type Tracker struct {
	provisionTimeGetter ProvisionTimeGetter
	asyncChecker        asyncnodegroups.AsyncNodeGroupStateChecker
	logRecorder         EventRecorder

	mu       sync.RWMutex
	requests map[string]*ScaleUpRequest
}

// NewTracker creates a new Tracker with the given configuration and options.
func NewTracker(cfg Config, opts ...Option) *Tracker {
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.AsyncNodeGroupStateChecker == nil {
		cfg.AsyncNodeGroupStateChecker = asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker()
	}
	return &Tracker{
		provisionTimeGetter: cfg.ProvisionTimeGetter,
		asyncChecker:        cfg.AsyncNodeGroupStateChecker,
		logRecorder:         cfg.LogRecorder,
		requests:            make(map[string]*ScaleUpRequest),
	}
}

// RegisterScaleUp records, extends, or shrinks an in-flight scale-up request for nodeGroup.
// GetMaxNodeProvisionTime is resolved before acquiring the internal mutex so cloud/config calls
// never execute under lock.
func (t *Tracker) RegisterScaleUp(ctx context.Context, nodeGroup cloudprovider.NodeGroup, delta int, currentTime time.Time) {
	if nodeGroup == nil {
		return
	}
	logger := klog.FromContext(ctx)
	if t.provisionTimeGetter == nil {
		logger.Info("Couldn't update scale up request: provisionTimeGetter is nil", "nodeGroupId", nodeGroup.Id())
		return
	}
	maxNodeProvisionTime, err := t.provisionTimeGetter.GetMaxNodeProvisionTime(ctx, nodeGroup)
	if err != nil {
		logger.Info("Couldn't update scale up request: failed to get maxNodeProvisionTime for node group", "nodeGroupId", nodeGroup.Id(), "err", err)
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	t.registerOrUpdateLocked(nodeGroup, delta, currentTime, maxNodeProvisionTime)
}

func (t *Tracker) registerOrUpdateLocked(nodeGroup cloudprovider.NodeGroup, delta int, currentTime time.Time, maxNodeProvisionTime time.Duration) {
	ngID := nodeGroup.Id()
	scaleUpRequest, found := t.requests[ngID]
	if !found && delta > 0 {
		t.requests[ngID] = &ScaleUpRequest{
			NodeGroup:                nodeGroup,
			Increase:                 delta,
			Time:                     currentTime,
			ExpectedAddTime:          currentTime.Add(maxNodeProvisionTime),
			IgnoreUnregisteredBefore: currentTime.Add(-maxNodeProvisionTime),
		}
		return
	}

	if !found {
		// delta <= 0
		return
	}

	// update the old request
	if scaleUpRequest.Increase+delta <= 0 {
		// increase <= 0 means that there is no scale-up intent really
		delete(t.requests, ngID)
		return
	}

	scaleUpRequest.Increase += delta
	if delta > 0 {
		// if we are actually adding new nodes shift Time and ExpectedAddTime
		scaleUpRequest.Time = currentTime
		scaleUpRequest.ExpectedAddTime = currentTime.Add(maxNodeProvisionTime)
	}
}

// ScaleUpTime returns the start time of the most recent scale-up request for the given node group.
// It only acquires an internal read lock and is safe to call concurrently, including from inside
// cloud provider callbacks such as NodeGroup.Nodes().
func (t *Tracker) ScaleUpTime(nodeGroup cloudprovider.NodeGroup) (time.Time, error) {
	if nodeGroup == nil {
		return time.Time{}, fmt.Errorf("failed to find scaleUpRequest for node group: unexpected node group passed")
	}
	ngID := nodeGroup.Id()
	t.mu.RLock()
	scaleUpRequest, found := t.requests[ngID]
	if !found {
		t.mu.RUnlock()
		return time.Time{}, fmt.Errorf("failed to find scaleUpRequest for node group: %s", ngID)
	}
	scaleUpTime := scaleUpRequest.Time
	t.mu.RUnlock()
	return scaleUpTime, nil
}

// HasStarted returns true if the node group has an active scale-up request regardless of
// whether there are currently any upcoming nodes.
func (t *Tracker) HasStarted(nodeGroupID string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, found := t.requests[nodeGroupID]
	return found
}

// ActiveIncrease returns the recorded scale-up increase for the given node group,
// or 0 if no scale-up request is active.
func (t *Tracker) ActiveIncrease(nodeGroupID string) int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	req, found := t.requests[nodeGroupID]
	if !found {
		return 0
	}
	return req.Increase
}

// ActiveIncreases returns a snapshot map of node group ID to recorded scale-up increase
// for all currently active scale-up requests.
func (t *Tracker) ActiveIncreases() map[string]int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	result := make(map[string]int, len(t.requests))
	for ngID, req := range t.requests {
		result[ngID] = req.Increase
	}
	return result
}

// IsScalingUp returns true if the node group has an active scale-up request with pending capacity
// in the given observation.
func (t *Tracker) IsScalingUp(ctx context.Context, obs *observer.Observation, nodeGroupID string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.isScalingUpLocked(ctx, obs, nodeGroupID)
}

func (t *Tracker) isScalingUpLocked(_ context.Context, obs *observer.Observation, nodeGroupID string) bool {
	req, found := t.requests[nodeGroupID]
	if !found {
		return false
	}
	return hasPendingCapacity(obs, nodeGroupID, req.IgnoreUnregisteredBefore)
}

// ScalingUpNodeGroups returns the set of running (non-upcoming) node group IDs that currently have
// an active scale-up request with pending capacity in the given observation.
func (t *Tracker) ScalingUpNodeGroups(ctx context.Context, obs *observer.Observation) sets.Set[string] {
	t.mu.RLock()
	defer t.mu.RUnlock()
	result := sets.New[string]()
	for ngID, req := range t.requests {
		if req.NodeGroup != nil && t.asyncChecker.IsUpcoming(req.NodeGroup) {
			continue
		}
		if hasPendingCapacity(obs, ngID, req.IgnoreUnregisteredBefore) {
			result.Insert(ngID)
		}
	}
	return result
}

// Reconcile advances in-flight scale-up requests against obs at currentTime in two phases:
//  1. Completions and timeouts (removing completed or expired requests and recording revert actions).
//  2. Cloud provider instance creation errors (shrinking/removing active requests for newly seen errors).
//
// Reconcile performs zero cloud provider RPCs and zero observer callbacks; callers must pass the
// returned ReconcileResult to ExecuteReverts outside any locks and notify observers of FailedScaleUps.
func (t *Tracker) Reconcile(ctx context.Context, obs *observer.Observation, currentTime time.Time) ReconcileResult {
	if obs == nil {
		return ReconcileResult{}
	}

	logger := klog.FromContext(ctx)
	var result ReconcileResult

	t.mu.Lock()
	defer t.mu.Unlock()

	// Phase 1: Process completions and timeouts.
	for nodeGroupName, scaleUpRequest := range t.requests {
		if scaleUpRequest.NodeGroup != nil && t.asyncChecker.IsUpcoming(scaleUpRequest.NodeGroup) {
			continue
		}
		if !hasPendingCapacity(obs, nodeGroupName, scaleUpRequest.IgnoreUnregisteredBefore) {
			// Scale-up finished successfully; remove request.
			delete(t.requests, nodeGroupName)
			logger.V(4).Info("Scale up in group finished successfully", "nodeGroupName", nodeGroupName, "duration", currentTime.Sub(scaleUpRequest.Time))
			continue
		}

		if scaleUpRequest.ExpectedAddTime.Before(currentTime) {
			duration := currentTime.Sub(scaleUpRequest.Time)
			logger.Info("Scale-up timed out for node group after", "nodeGroupName", nodeGroupName, "duration", duration)

			ngID := nodeGroupName
			if scaleUpRequest.NodeGroup != nil {
				ngID = scaleUpRequest.NodeGroup.Id()
			}
			event := ReconcileEvent{
				Reason:  "ScaleUpTimedOut",
				Message: fmt.Sprintf("Nodes added to group %s failed to register within %v", ngID, duration),
			}
			result.FailedScaleUps = append(result.FailedScaleUps, FailedScaleUp{
				NodeGroup: scaleUpRequest.NodeGroup,
				Delta:     scaleUpRequest.Increase,
				ErrorInfo: cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OtherErrorClass,
					ErrorCode:    string(metrics.Timeout),
					ErrorMessage: fmt.Sprintf("Scale-up timed out for node group %v after %v", nodeGroupName, duration),
				},
			})

			var revert *TargetSizeRevert
			if scaleUpRequest.Increase > 0 && scaleUpRequest.NodeGroup != nil {
				revert = &TargetSizeRevert{
					NodeGroup: scaleUpRequest.NodeGroup,
					Delta:     scaleUpRequest.Increase,
					Duration:  duration,
				}
			}
			result.Timeouts = append(result.Timeouts, TimedOutScaleUp{
				Event:  event,
				Revert: revert,
			})

			delete(t.requests, nodeGroupName)
		}
	}

	// Phase 2: Process cloud provider instance creation errors.
	for _, nodeGroup := range obs.RunningNodeGroups {
		if nodeGroup == nil {
			continue
		}
		ngID := nodeGroup.Id()
		t.reconcileInstanceCreationErrorsLocked(
			ctx,
			obs,
			nodeGroup,
			obs.Instances[ngID],
			obs.PreviousInstances[ngID],
			currentTime,
			&result,
		)
	}

	return result
}

func (t *Tracker) reconcileInstanceCreationErrorsLocked(
	ctx context.Context,
	obs *observer.Observation,
	nodeGroup cloudprovider.NodeGroup,
	currentInstances []cloudprovider.Instance,
	previousInstances []cloudprovider.Instance,
	currentTime time.Time,
	result *ReconcileResult,
) {
	logger := klog.FromContext(ctx)
	ngID := nodeGroup.Id()
	_, currentUniqueErrorMessagesForErrorCode, currentErrorCodeToInstance := buildInstanceToErrorCodeMappings(currentInstances)
	previousInstanceToErrorCode, _, _ := buildInstanceToErrorCodeMappings(previousInstances)

	for code, instances := range currentErrorCodeToInstance {
		if len(instances) > 0 {
			logger.V(4).Info("Found instances with errorCode in nodeGroup", "instancesCount", len(instances), "errorCode", code, "nodeGroupId", ngID)
		}
	}

	// If node group is scaling up and there are new node-create requests which cannot be satisfied because of
	// creation errors, we record the event, shrink the scale-up request, and return a FailedScaleUp entry.
	for code, instances := range currentErrorCodeToInstance {
		unseenInstanceIDs := make([]string, 0)
		for _, instance := range instances {
			if _, seen := previousInstanceToErrorCode[instance.Id]; !seen {
				unseenInstanceIDs = append(unseenInstanceIDs, instance.Id)
			}
		}
		logger.V(1).Info("Failed adding nodes to group", "instancesCount", len(instances), "previouslyUnseenInstancesCount", len(unseenInstanceIDs), "nodeGroupId", ngID, "errorCode", code, "errorMessages", currentUniqueErrorMessagesForErrorCode[code])
		if len(unseenInstanceIDs) > 0 && t.isScalingUpLocked(ctx, obs, ngID) {
			errMsg := buildErrorMessageEventString(currentUniqueErrorMessagesForErrorCode[code])
			result.InstanceErrorEvents = append(result.InstanceErrorEvents, ReconcileEvent{
				Reason:  "ScaleUpFailed",
				Message: fmt.Sprintf("Failed adding %v nodes to group %v due to %v; source errors: %v", len(unseenInstanceIDs), ngID, code, errMsg),
			})
			// Decrease the scale-up request by the number of newly failed instances (pure in-memory, no RPCs).
			t.registerOrUpdateLocked(nodeGroup, -len(unseenInstanceIDs), currentTime, 0)
			result.FailedScaleUps = append(result.FailedScaleUps, FailedScaleUp{
				NodeGroup: nodeGroup,
				Delta:     len(unseenInstanceIDs),
				ErrorInfo: cloudprovider.InstanceErrorInfo{
					ErrorClass:   code.class,
					ErrorCode:    code.code,
					ErrorMessage: errMsg,
				},
			})
		}
	}
}

// ExecuteReverts emits Kubernetes warning events and executes target-size decreases recorded in res.
// It runs completely unlocked so cloud provider RPCs (such as NodeGroup.DecreaseTargetSize) can
// safely call back into Tracker methods without deadlocking.
func (t *Tracker) ExecuteReverts(ctx context.Context, res ReconcileResult) {
	logger := klog.FromContext(ctx)

	// 1. Process timeouts first, preserving exact legacy per-timeout ordering:
	//    ScaleUpTimedOut -> DecreaseTargetSize -> FailedToRevertScaleUp (on error).
	for _, timeout := range res.Timeouts {
		if t.logRecorder != nil && timeout.Event.Reason != "" {
			t.logRecorder.Eventf(apiv1.EventTypeWarning, timeout.Event.Reason, "%s", timeout.Event.Message)
		}
		if timeout.Revert != nil && timeout.Revert.Delta > 0 && timeout.Revert.NodeGroup != nil {
			ngID := timeout.Revert.NodeGroup.Id()
			logger.Info("Reverting timed-out scale-up for node group by decreasing target size", "nodeGroupName", ngID, "increase", timeout.Revert.Delta)
			if err := timeout.Revert.NodeGroup.DecreaseTargetSize(ctx, -timeout.Revert.Delta); err != nil {
				logger.Info("Failed to revert timed-out scale-up for node group", "nodeGroupName", ngID, "err", err)
				if t.logRecorder != nil {
					t.logRecorder.Eventf(apiv1.EventTypeWarning, "FailedToRevertScaleUp",
						"Failed to decrease target size for group %s after scale-up timeout: %v",
						ngID, err)
				}
			}
		}
	}

	// 2. Emit instance creation error events second.
	for _, ev := range res.InstanceErrorEvents {
		if t.logRecorder != nil && ev.Reason != "" {
			t.logRecorder.Eventf(apiv1.EventTypeWarning, ev.Reason, "%s", ev.Message)
		}
	}
}

func hasPendingCapacity(obs *observer.Observation, nodeGroupID string, ignoreUnregisteredBefore time.Time) bool {
	if obs == nil {
		return false
	}
	upcoming, ok := obs.UpcomingNodeCount(nodeGroupID)
	if !ok {
		// An unknown target size doesn't mean that the scale-up has finished. Keep waiting for it, until it times out.
		return obs.UnknownTargetSizes[nodeGroupID]
	}
	// Long-unregistered nodes aren't upcoming, but the ones added by this request haven't fulfilled it.
	// Preserve signed upcoming (do not clamp to 0 before adding matching LongUnregistered nodes).
	for _, name := range obs.PerNodeGroupReadiness[nodeGroupID].LongUnregistered {
		if !obs.UnregisteredNodes[name].UnregisteredSince.Before(ignoreUnregisteredBefore) {
			upcoming++
		}
	}
	return upcoming > 0
}
