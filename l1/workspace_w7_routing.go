package l1

import (
	"strings"

	"github.com/Derek-X-Wang/wefty/contract"
)

// planWorkspaceExecRoutingTags prepares the routing tags for a prospective
// W7 exec submission. workspaceBackedInputs must be true only when the caller
// has established that every input lives in the ledger or a fixed Workspace
// version and that the exec uses a Workspace. Plain exec and exec with any
// node-local input (including required logins or environment files) must
// supply the resolved pinnedNodeID. An explicit Node selection also supplies
// pinnedNodeID, even when the inputs would permit Movable work.
//
// This is only a routing calculation. Before using it, a future submission
// path must check the Workspace owner's authority and existing exec capture
// ownership, and enforce the credential-file refusal rule. Its inputs are
// facts from that path, not fields to accept from a workload. The existing
// L1 claim path still decides admission, capabilities and availability.
func planWorkspaceExecRoutingTags(requestedTags []string, pinnedNodeID string, workspaceBackedInputs bool) ([]string, error) {
	if !workspaceBackedInputs && pinnedNodeID == "" {
		return nil, protocolError(contract.ErrorInvalidRequest, "Pinned exec requires a resolved Node ID")
	}

	tags := NormalizeTags(requestedTags)
	if pinnedNodeID != "" {
		pinnedTag := contract.StableNodeTagPrefix + pinnedNodeID
		// Match L1's automatic Node admission: the resolved stable ID must
		// already be canonical, so case folding cannot change its identity.
		if !validTag(pinnedTag) {
			return nil, protocolError(contract.ErrorInvalidRequest, "Pinned exec has an invalid Node ID")
		}
		tags = NormalizeTags(append(tags, pinnedTag))
	}

	nodeTags := 0
	for _, tag := range tags {
		if !validTag(tag) {
			return nil, protocolError(contract.ErrorInvalidRequest, "invalid exec routing tag")
		}
		if strings.HasPrefix(tag, contract.StableNodeTagPrefix) {
			if tag == contract.StableNodeTagPrefix {
				return nil, protocolError(contract.ErrorInvalidRequest, "exec stable-node routing tag requires a Node ID")
			}
			nodeTags++
		}
	}
	if nodeTags > 1 {
		return nil, protocolError(contract.ErrorInvalidRequest, "exec routing tags select conflicting Nodes")
	}
	return tags, nil
}
