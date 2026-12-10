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
	"maps"
	"sync"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"

	klog "k8s.io/klog/v2"
)

// IncorrectNodeGroupSize contains information about how much the current size of the node group
// differs from the expected size. Prolonged, stable mismatch is an indication of quota
// or startup issues.
type IncorrectNodeGroupSize struct {
	// ExpectedSize is the size of the node group measured on the cloud provider side.
	ExpectedSize int
	// CurrentSize is the size of the node group measured on the kubernetes side.
	CurrentSize int
	// FirstObserved is the time when the given difference occurred.
	FirstObserved time.Time
}

// ProvisionTimeGetter retrieves the maximum node provisioning time for a node group.
type ProvisionTimeGetter interface {
	GetMaxNodeProvisionTime(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (time.Duration, error)
}

// Config holds dependencies for constructing a Checker.
type Config struct {
	ProvisionTimeGetter ProvisionTimeGetter
}

// FixSizesRequest contains parameters for Checker.FixSizes.
type FixSizesRequest struct {
	Observation       *observer.Observation
	CurrentTime       time.Time
	NodeGroupDefaults config.NodeGroupAutoscalingOptions
}

// Checker tracks node groups whose registered node count diverges from their cloud provider
// target size and decreases target size when a shortfall persists past the provisioning timeout.
type Checker struct {
	provisionTimeGetter ProvisionTimeGetter

	mu             sync.RWMutex
	incorrectSizes map[string]IncorrectNodeGroupSize
}

// New creates a new Checker with the given configuration.
func New(cfg Config) *Checker {
	return &Checker{
		provisionTimeGetter: cfg.ProvisionTimeGetter,
		incorrectSizes:      make(map[string]IncorrectNodeGroupSize),
	}
}

// Update recomputes the set of node groups with incorrect sizes from the given Observation.
// It preserves FirstObserved for any node group whose CurrentSize and ExpectedSize match the
// previous observation. Passing a nil Observation clears all tracked incorrect sizes.
func (c *Checker) Update(ctx context.Context, obs *observer.Observation, currentTime time.Time) {
	logger := klog.FromContext(ctx)
	if obs == nil {
		c.mu.Lock()
		c.incorrectSizes = make(map[string]IncorrectNodeGroupSize)
		c.mu.Unlock()
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	result := make(map[string]IncorrectNodeGroupSize)
	for ngID, targetSize := range obs.TargetSizes {
		readiness, found := obs.PerNodeGroupReadiness[ngID]
		if !found {
			if targetSize != 0 {
				logger.V(4).Info("Readiness for node group not found", "nodeGroupId", ngID)
			}
			continue
		}
		unregistered := len(readiness.Unregistered) + len(readiness.LongUnregistered)
		if len(readiness.Registered) > targetSize ||
			len(readiness.Registered) < targetSize-unregistered {
			incorrect := IncorrectNodeGroupSize{
				CurrentSize:   len(readiness.Registered),
				ExpectedSize:  targetSize,
				FirstObserved: currentTime,
			}
			if existing, ok := c.incorrectSizes[ngID]; ok &&
				incorrect.CurrentSize == existing.CurrentSize &&
				incorrect.ExpectedSize == existing.ExpectedSize {
				incorrect = existing
			}
			result[ngID] = incorrect
		}
	}
	c.incorrectSizes = result
}

// Get returns a copy of the IncorrectNodeGroupSize information for the given node group,
// or nil if the node group does not currently have an incorrect size.
func (c *Checker) Get(nodeGroupID string) *IncorrectNodeGroupSize {
	c.mu.RLock()
	defer c.mu.RUnlock()
	result, found := c.incorrectSizes[nodeGroupID]
	if !found {
		return nil
	}
	return &result
}

// FixSizes decreases the target size of node groups whose size shortfall has persisted
// longer than their maximum node provision time. It returns true if at least one node
// group's target size was decreased. All cloud provider RPCs execute without holding
// any internal lock.
func (c *Checker) FixSizes(ctx context.Context, req FixSizesRequest) (bool, error) {
	if req.Observation == nil {
		return false, nil
	}

	c.mu.RLock()
	if len(c.incorrectSizes) == 0 {
		c.mu.RUnlock()
		return false, nil
	}
	snapshot := maps.Clone(c.incorrectSizes)
	c.mu.RUnlock()

	logger := klog.FromContext(ctx)
	nodeGroups := req.Observation.AllNodeGroups
	if len(nodeGroups) == 0 {
		nodeGroups = req.Observation.RunningNodeGroups
	}

	fixed := false
	for _, nodeGroup := range nodeGroups {
		if nodeGroup == nil {
			continue
		}
		incorrectSize, found := snapshot[nodeGroup.Id()]
		if !found {
			continue
		}
		if c.provisionTimeGetter == nil {
			return fixed, fmt.Errorf("failed to retrieve maxNodeProvisionTime for nodeGroup %s: provisionTimeGetter is nil", nodeGroup.Id())
		}
		maxNodeProvisionTime, err := c.provisionTimeGetter.GetMaxNodeProvisionTime(ctx, nodeGroup)
		if err != nil {
			return fixed, fmt.Errorf("failed to retrieve maxNodeProvisionTime for nodeGroup %s: %w", nodeGroup.Id(), err)
		}
		if incorrectSize.FirstObserved.Add(maxNodeProvisionTime).Before(req.CurrentTime) {
			opts, err := nodeGroup.GetOptions(ctx, req.NodeGroupDefaults)
			if err != nil && !errors.Is(err, cloudprovider.ErrNotImplemented) {
				return fixed, fmt.Errorf("failed to get options for nodeGroup %s: %w", nodeGroup.Id(), err)
			}
			if opts != nil && opts.ZeroOrMaxNodeScaling {
				logger.Info("Skipping fixing node group size for ZeroOrMaxNodeScaling node group", "nodeGroupId", nodeGroup.Id())
				continue
			}
			delta := incorrectSize.CurrentSize - incorrectSize.ExpectedSize
			if delta < 0 {
				logger.Info("Decreasing size", "nodeGroupId", nodeGroup.Id(), "targetSize", incorrectSize.ExpectedSize, "size", incorrectSize.CurrentSize, "delta", delta)
				if err := nodeGroup.DecreaseTargetSize(ctx, delta); err != nil {
					return fixed, fmt.Errorf("failed to decrease %s: %w", nodeGroup.Id(), err)
				}
				fixed = true
			}
		}
	}
	return fixed, nil
}
