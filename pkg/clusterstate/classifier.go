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

package clusterstate

import (
	"fmt"
	"strings"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

const (
	// suspendedNodeCondition is the node condition type for suspended nodes.
	suspendedNodeCondition = "Suspended"
)

type registeredNodeInput struct {
	Node               *apiv1.Node
	NodeGroupID        string
	Readiness          kube_util.NodeReadiness
	MaxNodeStartupTime time.Duration
	IsDeleted          bool
}

type unregisteredNodeInput struct {
	Node                 UnregisteredNode
	NodeGroupID          string
	MaxNodeProvisionTime time.Duration
}

func isSuspendedNode(node *apiv1.Node) bool {
	for _, condition := range node.Status.Conditions {
		if condition.Type == suspendedNodeCondition {
			return condition.Status == apiv1.ConditionTrue
		}
	}
	return false
}

func classifyNodes(registered []registeredNodeInput, unregistered []unregisteredNodeInput, currentTime time.Time) (perNodeGroup map[string]Readiness, total Readiness) {
	perNodeGroup = make(map[string]Readiness)
	total = Readiness{Time: currentTime}

	update := func(current Readiness, in registeredNodeInput) Readiness {
		node := in.Node
		current.Registered = append(current.Registered, node.Name)
		if in.IsDeleted {
			current.Deleted = append(current.Deleted, node.Name)
		} else if isSuspendedNode(node) {
			current.Suspended = append(current.Suspended, node.Name)
		} else if in.Readiness.Ready {
			current.Ready = append(current.Ready, node.Name)
		} else if node.CreationTimestamp.Time.Add(in.MaxNodeStartupTime).After(currentTime) {
			current.NotStarted = append(current.NotStarted, node.Name)
		} else {
			current.Unready = append(current.Unready, node.Name)
			if in.Readiness.Reason == kube_util.ResourceUnready {
				current.ResourceUnready = append(current.ResourceUnready, node.Name)
			}
		}
		return current
	}

	for _, in := range registered {
		if in.NodeGroupID != "" {
			perNodeGroup[in.NodeGroupID] = update(perNodeGroup[in.NodeGroupID], in)
		}
		total = update(total, in)
	}

	for _, in := range unregistered {
		if in.Node.UnregisteredSince.Add(in.MaxNodeProvisionTime).Before(currentTime) {
			if in.NodeGroupID != "" {
				perNgCopy := perNodeGroup[in.NodeGroupID]
				perNgCopy.LongUnregistered = append(perNgCopy.LongUnregistered, in.Node.Node.Name)
				perNodeGroup[in.NodeGroupID] = perNgCopy
			}
			total.LongUnregistered = append(total.LongUnregistered, in.Node.Node.Name)
		} else {
			if in.NodeGroupID != "" {
				perNgCopy := perNodeGroup[in.NodeGroupID]
				perNgCopy.Unregistered = append(perNgCopy.Unregistered, in.Node.Node.Name)
				perNodeGroup[in.NodeGroupID] = perNgCopy
			}
			total.Unregistered = append(total.Unregistered, in.Node.Node.Name)
		}
	}

	for ngID, ngReadiness := range perNodeGroup {
		ngReadiness.Time = currentTime
		perNodeGroup[ngID] = ngReadiness
	}

	return perNodeGroup, total
}

// findNotRegisteredNodes calculates which of the existing cloud provider nodes are not yet registered in Kubernetes.
// As we are expecting for those instances to be Ready soon (O(~minutes)), to speed up the scaling process,
// we are injecting temporary, fake nodes to continue scaling based on in-memory cluster state.
func findNotRegisteredNodes(allNodes []*apiv1.Node, instances map[string][]cloudprovider.Instance, currentTime time.Time) []UnregisteredNode {
	registered := sets.New[string]()
	for _, node := range allNodes {
		registered.Insert(node.Spec.ProviderID)
	}
	notRegistered := make([]UnregisteredNode, 0)
	for _, ngInstances := range instances {
		for _, instance := range ngInstances {
			if !registered.Has(instance.Id) && expectedToRegister(instance) {
				notRegistered = append(notRegistered, UnregisteredNode{
					Node:              FakeNode(instance, cloudprovider.FakeNodeUnregistered),
					UnregisteredSince: currentTime,
				})
			}
		}
	}
	return notRegistered
}

func expectedToRegister(instance cloudprovider.Instance) bool {
	return instance.Status == nil || (instance.Status.State != cloudprovider.InstanceDeleting && instance.Status.ErrorInfo == nil)
}

func buildErrorMessageEventString(uniqErrorMessages []string) string {
	var sb strings.Builder
	maxErrors := 3
	for i, errorMessage := range uniqErrorMessages {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(errorMessage)
	}
	if len(uniqErrorMessages) > maxErrors {
		sb.WriteString(", ...")
	}
	return sb.String()
}

type errorCode struct {
	code  string
	class cloudprovider.InstanceErrorClass
}

func (c errorCode) String() string {
	return fmt.Sprintf("%v.%v", c.class, c.code)
}

func buildInstanceToErrorCodeMappings(instances []cloudprovider.Instance) (instanceToErrorCode map[string]errorCode, uniqueErrorMessagesForErrorCode map[errorCode][]string, errorCodeToInstance map[errorCode][]cloudprovider.Instance) {
	instanceToErrorCode = make(map[string]errorCode)
	uniqueErrorMessagesForErrorCode = make(map[errorCode][]string)
	errorCodeToInstance = make(map[errorCode][]cloudprovider.Instance)

	uniqErrorMessagesForErrorCodeTmp := make(map[errorCode]map[string]bool)
	for _, instance := range instances {
		if instance.Status != nil && instance.Status.State == cloudprovider.InstanceCreating && instance.Status.ErrorInfo != nil {
			errorInfo := instance.Status.ErrorInfo
			code := errorCode{errorInfo.ErrorCode, errorInfo.ErrorClass}

			if _, found := uniqErrorMessagesForErrorCodeTmp[code]; !found {
				uniqErrorMessagesForErrorCodeTmp[code] = make(map[string]bool)
			}
			instanceToErrorCode[instance.Id] = code
			uniqErrorMessagesForErrorCodeTmp[code][errorInfo.ErrorMessage] = true
			errorCodeToInstance[code] = append(errorCodeToInstance[code], instance)
		}
	}

	for code, uniqueErrorMessages := range uniqErrorMessagesForErrorCodeTmp {
		for errorMessage := range uniqueErrorMessages {
			uniqueErrorMessagesForErrorCode[code] = append(uniqueErrorMessagesForErrorCode[code], errorMessage)
		}
	}

	return
}
