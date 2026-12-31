package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/concrnt/concrnt"
	"github.com/concrnt/concrnt/client"
	"github.com/concrnt/concrnt/policy"
)

// A disallowed api must be rejected before any resolution or network I/O:
// with a nil client, reaching the client would panic.
func TestConcrntCallAllowlist(t *testing.T) {

	s := &PolicyService{client: nil}

	_, err := s.ConcrntCall(context.Background(), "con1alice", "net.concrnt.core.commit", map[string]string{})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not allowed")
}

// CIP-12 §5.3: a virtual parent (distribution destination) forms its own
// layer inserted immediately before the layer that declares it — the
// declaring resource stays last — instead of being merged into an ancestor
// layer. An unreachable parent yields an errored evaluation set in that slot.
func TestResolvePolicyStackVirtualParentPlacement(t *testing.T) {
	s := NewPolicyService(policy.Policy{}, GlobalParameters{}, client.New("example.com"))

	unreachable := ":::not-a-uri"
	stack := []concrnt.Policy{
		{Source: "cckv://con1owner/root"},
		{Source: "cckv://con1owner/root/child", VirtualParents: &[]string{unreachable}},
	}

	result, err := s.resolvePolicyStack(context.Background(), stack)
	assert.NoError(t, err)
	// [root, virtual parent (errored), declaring resource]
	if assert.Len(t, result, 3) {
		assert.Len(t, result[0], 0)
		if assert.Len(t, result[1], 1) {
			assert.True(t, result[1][0].Errored)
		}
		assert.Len(t, result[2], 0)
	}
}

// CIP-12 §5.2: an entry's relative key is resolved against the resource the
// policy is attached to, and stays known when the referenced policy can't be
// resolved, so the entry's defaults apply to exactly that scope.
func TestResolvePolicyStackEntryKey(t *testing.T) {
	s := NewPolicyService(policy.Policy{}, GlobalParameters{}, client.New("example.com"))

	unreachable := ":::not-a-url"
	defaults := map[string]string{"record:read": "ng"}
	stack := []concrnt.Policy{
		{
			Source: "cckv://con1owner/timeline",
			Entries: []concrnt.PolicyEntry{
				{URL: &unreachable, Key: ".", Defaults: &defaults},
				{URL: &unreachable, Key: "./*"},
				{URL: &unreachable, Key: "*"},
				{URL: &unreachable},
				{URL: &unreachable, Key: "cckv://con1owner/elsewhere/*"},
			},
		},
	}

	result, err := s.resolvePolicyStack(context.Background(), stack)
	assert.NoError(t, err)
	if assert.Len(t, result, 1) && assert.Len(t, result[0], 5) {
		keys := []string{}
		for _, set := range result[0] {
			assert.True(t, set.Errored)
			keys = append(keys, set.Key)
		}
		assert.Equal(t, []string{
			"cckv://con1owner/timeline",
			"cckv://con1owner/timeline/*",
			"cckv://con1owner/timeline*",
			"cckv://con1owner/timeline*",
			"cckv://con1owner/elsewhere/*",
		}, keys)
		assert.Equal(t, map[string]policy.Conclusion{"record:read": policy.NG}, result[0][0].Policy.Defaults)
	}
}
