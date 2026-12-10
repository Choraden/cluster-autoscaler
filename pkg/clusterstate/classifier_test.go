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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func makeClassifierTestNode(name, providerID string, creationTime time.Time, suspended bool) *apiv1.Node {
	n := &apiv1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			CreationTimestamp: metav1.Time{Time: creationTime},
		},
		Spec: apiv1.NodeSpec{
			ProviderID: providerID,
		},
	}
	if suspended {
		n.Status.Conditions = append(n.Status.Conditions, apiv1.NodeCondition{
			Type:   apiv1.NodeConditionType(suspendedNodeCondition),
			Status: apiv1.ConditionTrue,
		})
	}
	return n
}

func TestIsSuspendedNodeConditions(t *testing.T) {
	testCases := []struct {
		name       string
		conditions []apiv1.NodeCondition
		want       bool
	}{
		{
			name: "Suspended=True",
			conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeConditionType(suspendedNodeCondition), Status: apiv1.ConditionTrue},
			},
			want: true,
		},
		{
			name: "Suspended=False",
			conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeConditionType(suspendedNodeCondition), Status: apiv1.ConditionFalse},
			},
			want: false,
		},
		{
			name: "Suspended=Unknown",
			conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeConditionType(suspendedNodeCondition), Status: apiv1.ConditionUnknown},
			},
			want: false,
		},
		{
			name: "unrelated Ready=True condition",
			conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeReady, Status: apiv1.ConditionTrue},
			},
			want: false,
		},
		{
			name:       "no conditions",
			conditions: nil,
			want:       false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			node := &apiv1.Node{Status: apiv1.NodeStatus{Conditions: tc.conditions}}
			assert.Equal(t, tc.want, isSuspendedNode(node))
		})
	}
}

func TestClassifyNodesRegistered(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	startup := 15 * time.Minute

	testCases := []struct {
		name         string
		registered   []registeredNodeInput
		wantPerNG    map[string]Readiness
		wantTotal    Readiness
		wantAbsentNG []string
	}{
		{
			name:         "empty inputs",
			registered:   nil,
			wantPerNG:    map[string]Readiness{},
			wantTotal:    Readiness{Time: now},
			wantAbsentNG: []string{"ng1", ""},
		},
		{
			name: "all registered node states and precedence",
			registered: []registeredNodeInput{
				{
					// Deleted takes precedence over Suspended and Ready.
					Node:               makeClassifierTestNode("deleted-node", "p1", now.Add(-1*time.Minute), true),
					NodeGroupID:        "ng1",
					Readiness:          kube_util.NodeReadiness{Ready: true},
					MaxNodeStartupTime: startup,
					IsDeleted:          true,
				},
				{
					// Suspended takes precedence over Ready and NotStarted.
					Node:               makeClassifierTestNode("suspended-node", "p2", now.Add(-1*time.Minute), true),
					NodeGroupID:        "ng1",
					Readiness:          kube_util.NodeReadiness{Ready: true},
					MaxNodeStartupTime: startup,
					IsDeleted:          false,
				},
				{
					// Ready takes precedence over NotStarted.
					Node:               makeClassifierTestNode("ready-node", "p3", now.Add(-1*time.Minute), false),
					NodeGroupID:        "ng1",
					Readiness:          kube_util.NodeReadiness{Ready: true},
					MaxNodeStartupTime: startup,
				},
				{
					// NotStarted: created within startup window; ResourceUnready reason should NOT be recorded.
					Node:               makeClassifierTestNode("not-started-node", "p4", now.Add(-startup+time.Nanosecond), false),
					NodeGroupID:        "ng1",
					Readiness:          kube_util.NodeReadiness{Ready: false, Reason: kube_util.ResourceUnready},
					MaxNodeStartupTime: startup,
				},
				{
					// Exact boundary: CreationTimestamp + maxNodeStartupTime == currentTime -> Unready (not After).
					Node:               makeClassifierTestNode("boundary-unready-node", "p5", now.Add(-startup), false),
					NodeGroupID:        "ng1",
					Readiness:          kube_util.NodeReadiness{Ready: false},
					MaxNodeStartupTime: startup,
				},
				{
					// Unready due to missing resources -> in both Unready and ResourceUnready.
					Node:               makeClassifierTestNode("resource-unready-node", "p6", now.Add(-20*time.Minute), false),
					NodeGroupID:        "ng1",
					Readiness:          kube_util.NodeReadiness{Ready: false, Reason: kube_util.ResourceUnready},
					MaxNodeStartupTime: startup,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Registered:      []string{"deleted-node", "suspended-node", "ready-node", "not-started-node", "boundary-unready-node", "resource-unready-node"},
					Deleted:         []string{"deleted-node"},
					Suspended:       []string{"suspended-node"},
					Ready:           []string{"ready-node"},
					NotStarted:      []string{"not-started-node"},
					Unready:         []string{"boundary-unready-node", "resource-unready-node"},
					ResourceUnready: []string{"resource-unready-node"},
					Time:            now,
				},
			},
			wantTotal: Readiness{
				Registered:      []string{"deleted-node", "suspended-node", "ready-node", "not-started-node", "boundary-unready-node", "resource-unready-node"},
				Deleted:         []string{"deleted-node"},
				Suspended:       []string{"suspended-node"},
				Ready:           []string{"ready-node"},
				NotStarted:      []string{"not-started-node"},
				Unready:         []string{"boundary-unready-node", "resource-unready-node"},
				ResourceUnready: []string{"resource-unready-node"},
				Time:            now,
			},
		},
		{
			name: "unmanaged node counted in total only",
			registered: []registeredNodeInput{
				{
					Node:               makeClassifierTestNode("managed-ready", "p1", now.Add(-20*time.Minute), false),
					NodeGroupID:        "ng1",
					Readiness:          kube_util.NodeReadiness{Ready: true},
					MaxNodeStartupTime: startup,
				},
				{
					Node:               makeClassifierTestNode("unmanaged-unready", "p2", now.Add(-20*time.Minute), false),
					NodeGroupID:        "",
					Readiness:          kube_util.NodeReadiness{Ready: false},
					MaxNodeStartupTime: startup,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Registered: []string{"managed-ready"},
					Ready:      []string{"managed-ready"},
					Time:       now,
				},
			},
			wantTotal: Readiness{
				Registered: []string{"managed-ready", "unmanaged-unready"},
				Ready:      []string{"managed-ready"},
				Unready:    []string{"unmanaged-unready"},
				Time:       now,
			},
			wantAbsentNG: []string{"", "ng2"},
		},
		{
			name: "per-node startup time respected independently",
			registered: []registeredNodeInput{
				{
					Node:               makeClassifierTestNode("ng1-long-startup", "p1", now.Add(-20*time.Minute), false),
					NodeGroupID:        "ng1",
					Readiness:          kube_util.NodeReadiness{Ready: false},
					MaxNodeStartupTime: 30 * time.Minute,
				},
				{
					Node:               makeClassifierTestNode("ng2-short-startup", "p2", now.Add(-20*time.Minute), false),
					NodeGroupID:        "ng2",
					Readiness:          kube_util.NodeReadiness{Ready: false},
					MaxNodeStartupTime: 10 * time.Minute,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Registered: []string{"ng1-long-startup"},
					NotStarted: []string{"ng1-long-startup"},
					Time:       now,
				},
				"ng2": {
					Registered: []string{"ng2-short-startup"},
					Unready:    []string{"ng2-short-startup"},
					Time:       now,
				},
			},
			wantTotal: Readiness{
				Registered: []string{"ng1-long-startup", "ng2-short-startup"},
				NotStarted: []string{"ng1-long-startup"},
				Unready:    []string{"ng2-short-startup"},
				Time:       now,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			gotPerNG, gotTotal := classifyNodes(tc.registered, nil, now)
			assert.Equal(t, tc.wantPerNG, gotPerNG)
			assert.Equal(t, tc.wantTotal, gotTotal)
			for _, absent := range tc.wantAbsentNG {
				_, exists := gotPerNG[absent]
				assert.False(t, exists, "expected node group %q to be absent from perNodeGroup", absent)
			}
		})
	}
}

func TestClassifyNodesUnregistered(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	provision := 10 * time.Minute

	makeUnregistered := func(name string, since time.Time) UnregisteredNode {
		return UnregisteredNode{
			Node:              FakeNode(cloudprovider.Instance{Id: name}, cloudprovider.FakeNodeUnregistered),
			UnregisteredSince: since,
		}
	}

	testCases := []struct {
		name         string
		registered   []registeredNodeInput
		unregistered []unregisteredNodeInput
		wantPerNG    map[string]Readiness
		wantTotal    Readiness
		wantAbsentNG []string
	}{
		{
			name: "unregistered vs long unregistered including exact boundary",
			unregistered: []unregisteredNodeInput{
				{
					// Recently unregistered -> Unregistered.
					Node:                 makeUnregistered("recent-unreg", now.Add(-5*time.Minute)),
					NodeGroupID:          "ng1",
					MaxNodeProvisionTime: provision,
				},
				{
					// Exact boundary: UnregisteredSince + maxNodeProvisionTime == currentTime -> Unregistered (not Before).
					Node:                 makeUnregistered("boundary-unreg", now.Add(-provision)),
					NodeGroupID:          "ng1",
					MaxNodeProvisionTime: provision,
				},
				{
					// 1ns past boundary -> LongUnregistered.
					Node:                 makeUnregistered("long-unreg", now.Add(-provision-time.Nanosecond)),
					NodeGroupID:          "ng1",
					MaxNodeProvisionTime: provision,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Unregistered:     []string{"recent-unreg", "boundary-unreg"},
					LongUnregistered: []string{"long-unreg"},
					Time:             now,
				},
			},
			wantTotal: Readiness{
				Unregistered:     []string{"recent-unreg", "boundary-unreg"},
				LongUnregistered: []string{"long-unreg"},
				Time:             now,
			},
			wantAbsentNG: []string{"ng-empty", ""},
		},
		{
			name: "combined registered and unregistered across node groups",
			registered: []registeredNodeInput{
				{
					Node:               makeClassifierTestNode("ng1-ready", "ng1-ready", now.Add(-time.Hour), false),
					NodeGroupID:        "ng1",
					Readiness:          kube_util.NodeReadiness{Ready: true},
					MaxNodeStartupTime: MaxNodeStartupTime,
				},
			},
			unregistered: []unregisteredNodeInput{
				{
					Node:                 makeUnregistered("ng1-unreg", now.Add(-time.Minute)),
					NodeGroupID:          "ng1",
					MaxNodeProvisionTime: provision,
				},
				{
					Node:                 makeUnregistered("ng2-long-unreg", now.Add(-20*time.Minute)),
					NodeGroupID:          "ng2",
					MaxNodeProvisionTime: provision,
				},
				{
					// Empty NodeGroupID is counted in total only, not added to perNodeGroup.
					Node:                 makeUnregistered("unmanaged-unreg", now.Add(-time.Minute)),
					NodeGroupID:          "",
					MaxNodeProvisionTime: provision,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Registered:   []string{"ng1-ready"},
					Ready:        []string{"ng1-ready"},
					Unregistered: []string{"ng1-unreg"},
					Time:         now,
				},
				"ng2": {
					LongUnregistered: []string{"ng2-long-unreg"},
					Time:             now,
				},
			},
			wantTotal: Readiness{
				Registered:       []string{"ng1-ready"},
				Ready:            []string{"ng1-ready"},
				Unregistered:     []string{"ng1-unreg", "unmanaged-unreg"},
				LongUnregistered: []string{"ng2-long-unreg"},
				Time:             now,
			},
			wantAbsentNG: []string{"ng3", ""},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			gotPerNG, gotTotal := classifyNodes(tc.registered, tc.unregistered, now)
			assert.Equal(t, tc.wantPerNG, gotPerNG)
			assert.Equal(t, tc.wantTotal, gotTotal)
			for _, absent := range tc.wantAbsentNG {
				_, exists := gotPerNG[absent]
				assert.False(t, exists, "expected node group %q to be absent from perNodeGroup", absent)
			}
		})
	}
}

func TestExpectedToRegister(t *testing.T) {
	errInfo := &cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "QUOTA_EXCEEDED",
		ErrorMessage: "quota exceeded",
	}

	testCases := []struct {
		name     string
		instance cloudprovider.Instance
		want     bool
	}{
		{
			name:     "nil status",
			instance: cloudprovider.Instance{Id: "i-nil", Status: nil},
			want:     true,
		},
		{
			name: "running without error",
			instance: cloudprovider.Instance{
				Id:     "i-running",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning},
			},
			want: true,
		},
		{
			name: "running with error",
			instance: cloudprovider.Instance{
				Id:     "i-running-err",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning, ErrorInfo: errInfo},
			},
			want: false,
		},
		{
			name: "creating without error",
			instance: cloudprovider.Instance{
				Id:     "i-creating",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating},
			},
			want: true,
		},
		{
			name: "creating with error",
			instance: cloudprovider.Instance{
				Id:     "i-creating-err",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating, ErrorInfo: errInfo},
			},
			want: false,
		},
		{
			name: "deleting without error",
			instance: cloudprovider.Instance{
				Id:     "i-deleting",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting},
			},
			want: false,
		},
		{
			name: "deleting with error",
			instance: cloudprovider.Instance{
				Id:     "i-deleting-err",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting, ErrorInfo: errInfo},
			},
			want: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, expectedToRegister(tc.instance))
		})
	}
}

func TestFindNotRegisteredNodes(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	errInfo := &cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "NO_STOCK",
		ErrorMessage: "out of stock",
	}

	testCases := []struct {
		name      string
		allNodes  []*apiv1.Node
		instances map[string][]cloudprovider.Instance
		wantIDs   []string
	}{
		{
			name:      "empty inputs",
			allNodes:  nil,
			instances: nil,
			wantIDs:   []string{},
		},
		{
			name: "matched by ProviderID only; Name-only mismatch remains unregistered",
			allNodes: []*apiv1.Node{
				makeClassifierTestNode("node-a", "provider://inst-1", now, false),
				makeClassifierTestNode("provider://inst-2", "provider://different", now, false),
			},
			instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{Id: "provider://inst-1", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "provider://inst-2", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
				},
			},
			wantIDs: []string{"provider://inst-2"},
		},
		{
			name: "filters by expectedToRegister across statuses",
			allNodes: []*apiv1.Node{
				makeClassifierTestNode("registered", "inst-registered", now, false),
			},
			instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{Id: "inst-registered", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "inst-nil-status", Status: nil},
					{Id: "inst-running", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "inst-creating-ok", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
					{Id: "inst-creating-err", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating, ErrorInfo: errInfo}},
					{Id: "inst-deleting", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting}},
				},
			},
			wantIDs: []string{"inst-nil-status", "inst-running", "inst-creating-ok"},
		},
		{
			name: "aggregates unregistered instances across multiple node groups",
			allNodes: []*apiv1.Node{
				makeClassifierTestNode("ng1-reg", "ng1-inst-1", now, false),
				makeClassifierTestNode("ng2-reg", "ng2-inst-1", now, false),
			},
			instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{Id: "ng1-inst-1", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "ng1-inst-2", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
				},
				"ng2": {
					{Id: "ng2-inst-1", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "ng2-inst-2", Status: nil},
					{Id: "ng2-inst-3", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting}},
				},
			},
			wantIDs: []string{"ng1-inst-2", "ng2-inst-2"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := findNotRegisteredNodes(tc.allNodes, tc.instances, now)
			require.NotNil(t, got)
			gotIDs := make([]string, 0, len(got))
			for _, u := range got {
				assert.Equal(t, now, u.UnregisteredSince)
				require.NotNil(t, u.Node)
				assert.Equal(t, u.Node.Name, u.Node.Spec.ProviderID)
				assert.Equal(t, cloudprovider.FakeNodeUnregistered, u.Node.Annotations[cloudprovider.FakeNodeReasonAnnotation])
				gotIDs = append(gotIDs, u.Node.Name)
			}
			assert.ElementsMatch(t, tc.wantIDs, gotIDs)
		})
	}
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
