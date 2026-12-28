package l1

import (
	"slices"
	"testing"

	"github.com/Derek-X-Wang/wefty/contract"
)

func TestWorkspaceW7ExecRouting(t *testing.T) {
	const nodeA = contract.StableNodeTagPrefix + "node-a"
	const nodeB = contract.StableNodeTagPrefix + "node-b"
	// Only synthetic authoritative routing tags. Nodes A and B share a tag;
	// C demonstrates that Movable routing does not relax requested tags.
	nodes := [][]string{{nodeA, "linux"}, {nodeB, "linux"}, {contract.StableNodeTagPrefix + "node-c"}}
	for _, test := range []struct {
		name       string
		requested  []string
		pinned     string
		workspace  bool
		wantTags   []string
		wantMatch  []bool
		wantRefuse bool
	}{
		{name: "Workspace inputs", requested: []string{" Linux ", "linux"}, workspace: true, wantTags: []string{"linux"}, wantMatch: []bool{true, true, false}},
		{name: "Workspace without selectors", workspace: true, wantMatch: []bool{true, true, true}},
		{name: "plain exec", requested: []string{"linux"}, pinned: "node-a", wantTags: []string{"linux", nodeA}, wantMatch: []bool{true, false, false}},
		{name: "Workspace with node-local input", pinned: "node-b", wantTags: []string{nodeB}, wantMatch: []bool{false, true, false}},
		{name: "Workspace with explicit Node selection", requested: []string{"linux", nodeA}, pinned: "node-a", workspace: true, wantTags: []string{"linux", nodeA}, wantMatch: []bool{true, false, false}},
		{name: "Workspace with explicit stable tag", requested: []string{nodeB}, workspace: true, wantTags: []string{nodeB}, wantMatch: []bool{false, true, false}},
		{name: "missing Pinned Node", requested: []string{nodeA}, wantRefuse: true},
		{name: "conflicting explicit Node", requested: []string{nodeB}, pinned: "node-a", workspace: true, wantRefuse: true},
		{name: "conflicting stable tags", requested: []string{nodeA, nodeB}, workspace: true, wantRefuse: true},
		{name: "incomplete stable tag", requested: []string{contract.StableNodeTagPrefix}, workspace: true, wantRefuse: true},
		{name: "noncanonical resolved Node", pinned: "Node-A", wantRefuse: true},
		{name: "invalid selector", requested: []string{"bad tag"}, workspace: true, wantRefuse: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			original := slices.Clone(test.requested)
			tags, err := planWorkspaceExecRoutingTags(test.requested, test.pinned, test.workspace)
			if !slices.Equal(test.requested, original) {
				t.Fatal("routing plan changed the requested tags")
			}
			if test.wantRefuse {
				if err == nil || errorCode(err) != contract.ErrorInvalidRequest || tags != nil {
					t.Fatalf("want invalid_request and no routing tags, got %v, %v", tags, err)
				}
				return
			}
			if err != nil || !slices.Equal(tags, test.wantTags) {
				t.Fatalf("routing tags = %v, %v; want %v", tags, err, test.wantTags)
			}
			for i, node := range nodes {
				if got := TagsMatch(tags, node); got != test.wantMatch[i] {
					t.Fatalf("TagsMatch(%v, %v) = %t, want %t", tags, node, got, test.wantMatch[i])
				}
			}
		})
	}
}
