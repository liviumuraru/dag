package engine

import (
	"fmt"
	"sort"

	"github.com/liviumuraru/dag/internal/model"
)

// TopoSort runs Kahn's algorithm in O(V+E). Returns topological order or ValidationError if a cycle exists.
func TopoSort(nodes map[string]*model.Node, edges []model.Edge) ([]string, error) {
	inDegree := make(map[string]int, len(nodes))
	adj := make(map[string][]string, len(nodes))
	for id := range nodes {
		inDegree[id] = 0
	}
	// Deduplicate directed pairs for Kahn's in-degree counting
	seenPair := make(map[[2]string]bool, len(edges))
	for _, e := range edges {
		if e.FromNode == e.ToNode {
			return nil, model.NewValidationError("cycle detected: self-loop on node %q", e.FromNode)
		}
		pair := [2]string{e.FromNode, e.ToNode}
		if seenPair[pair] {
			continue
		}
		seenPair[pair] = true
		adj[e.FromNode] = append(adj[e.FromNode], e.ToNode)
		inDegree[e.ToNode]++
	}

	// Deterministic tie-breaking via sorted queue
	var queue []string
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}
	sort.Strings(queue)

	order := make([]string, 0, len(nodes))
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		order = append(order, u)

		neighbors := adj[u]
		sort.Strings(neighbors)
		for _, v := range neighbors {
			inDegree[v]--
			if inDegree[v] == 0 {
				queue = append(queue, v)
				sort.Strings(queue)
			}
		}
	}

	if len(order) != len(nodes) {
		var cycleNodes []string
		for id, deg := range inDegree {
			if deg > 0 {
				cycleNodes = append(cycleNodes, id)
			}
		}
		sort.Strings(cycleNodes)
		return nil, model.NewValidationError("cycle detected involving nodes: %v", cycleNodes)
	}
	return order, nil
}

// ValidateEdges verifies node existence and DATA edge contract type compatibility.
func ValidateEdges(nodes map[string]*model.Node, edges []model.Edge) error {
	for _, e := range edges {
		from, ok := nodes[e.FromNode]
		if !ok {
			return model.NewValidationError("edge references unknown from_node %q", e.FromNode)
		}
		to, ok := nodes[e.ToNode]
		if !ok {
			return model.NewValidationError("edge references unknown to_node %q", e.ToNode)
		}
		if e.EdgeKind == model.EdgeKindData {
			if e.FromArtifact == "" || e.ToInput == "" {
				return model.NewValidationError("DATA edge %s -> %s requires from_artifact and to_input", e.FromNode, e.ToNode)
			}
			outSpec, ok := from.Contract.OutputByName(e.FromArtifact)
			if !ok {
				return model.NewValidationError("DATA edge %s -> %s: source node %q does not declare output %q",
					e.FromNode, e.ToNode, e.FromNode, e.FromArtifact)
			}
			inSpec, ok := to.Contract.InputByName(e.ToInput)
			if !ok {
				return model.NewValidationError("DATA edge %s -> %s: target node %q does not declare input %q",
					e.FromNode, e.ToNode, e.ToNode, e.ToInput)
			}
			if outSpec.Type != "" && inSpec.Type != "" && outSpec.Type != inSpec.Type {
				return model.NewValidationError("contract type mismatch on %s.%s (%s) -> %s.%s (%s)",
					e.FromNode, e.FromArtifact, outSpec.Type, e.ToNode, e.ToInput, inSpec.Type)
			}
		}
	}
	return nil
}

// Reachability computes transitive reachability: reach[u][v] == true iff u ->* v (u != v).
func Reachability(topoOrder []string, edges []model.Edge) map[string]map[string]bool {
	adj := make(map[string][]string)
	for _, e := range edges {
		adj[e.FromNode] = append(adj[e.FromNode], e.ToNode)
	}
	reach := make(map[string]map[string]bool, len(topoOrder))
	for _, id := range topoOrder {
		reach[id] = make(map[string]bool)
	}
	// Process in reverse topological order
	for i := len(topoOrder) - 1; i >= 0; i-- {
		u := topoOrder[i]
		for _, v := range adj[u] {
			reach[u][v] = true
			for w := range reach[v] {
				reach[u][w] = true
			}
		}
	}
	return reach
}

// CheckWriteScopeOverlaps detects pairs of concurrently runnable code(worktree) nodes with overlapping write_scope globs.
func CheckWriteScopeOverlaps(nodes map[string]*model.Node, topoOrder []string, edges []model.Edge, strict bool) ([]string, error) {
	reach := Reachability(topoOrder, edges)

	var codeIDs []string
	for _, id := range topoOrder {
		n := nodes[id]
		if n.Kind == model.NodeKindCode &&
			n.Contract.CodeWorkspace != nil &&
			n.Contract.CodeWorkspace.Mode == "worktree" &&
			len(n.Contract.CodeWorkspace.WriteScope) > 0 &&
			n.State != model.StateCancelled {
			codeIDs = append(codeIDs, id)
		}
	}

	var warnings []string
	for i := 0; i < len(codeIDs); i++ {
		for j := i + 1; j < len(codeIDs); j++ {
			a, b := codeIDs[i], codeIDs[j]
			// If ordered (a ->* b or b ->* a), they cannot run concurrently.
			if reach[a][b] || reach[b][a] {
				continue
			}
			overlap, pa, pb := model.GlobScopesOverlap(
				nodes[a].Contract.CodeWorkspace.WriteScope,
				nodes[b].Contract.CodeWorkspace.WriteScope,
			)
			if overlap {
				msg := fmt.Sprintf("concurrent code nodes %q and %q have overlapping write_scope (%q vs %q)", a, b, pa, pb)
				warnings = append(warnings, msg)
			}
		}
	}

	if strict && len(warnings) > 0 {
		return warnings, model.NewValidationError("write_scope overlap in strict_scopes mode: %s", warnings[0])
	}
	return warnings, nil
}

// CheckMergeConvexity verifies that collapsing targetIDs into one node will not create a cycle:
// rejects if any external node X satisfies A ->* X ->* B for A, B in targetIDs.
func CheckMergeConvexity(nodes map[string]*model.Node, edges []model.Edge, targetIDs []string) error {
	topo, err := TopoSort(nodes, edges)
	if err != nil {
		return err
	}
	reach := Reachability(topo, edges)
	inSet := make(map[string]bool, len(targetIDs))
	for _, id := range targetIDs {
		inSet[id] = true
	}
	for _, a := range targetIDs {
		for x := range reach[a] {
			if inSet[x] {
				continue
			}
			for _, b := range targetIDs {
				if reach[x][b] {
					return model.NewValidationError(
						"MERGE_NODES violates convexity: external node %q lies on path %q ->* %q ->* %q",
						x, a, x, b,
					)
				}
			}
		}
	}
	return nil
}

// RecomputeCriticalPaths updates CriticalPathWeight on every node via reverse topological DP
// and returns the ordered node IDs along the maximum critical path.
func RecomputeCriticalPaths(nodes map[string]*model.Node, topoOrder []string, edges []model.Edge) []string {
	adj := make(map[string][]string)
	for _, e := range edges {
		adj[e.FromNode] = append(adj[e.FromNode], e.ToNode)
	}

	nextOnPath := make(map[string]string, len(topoOrder))
	for i := len(topoOrder) - 1; i >= 0; i-- {
		u := topoOrder[i]
		n := nodes[u]
		est := n.Contract.Execution.EstWeight
		if est <= 0 {
			est = 1.0
		}
		bestChildWeight := 0.0
		bestChild := ""
		children := adj[u]
		sort.Strings(children)
		for _, v := range children {
			w := nodes[v].CriticalPathWeight
			if w > bestChildWeight {
				bestChildWeight = w
				bestChild = v
			}
		}
		n.CriticalPathWeight = est + bestChildWeight
		if bestChild != "" {
			nextOnPath[u] = bestChild
		}
	}

	// Find root node with maximum critical path weight
	bestStart := ""
	bestWeight := -1.0
	for _, id := range topoOrder {
		if nodes[id].CriticalPathWeight > bestWeight {
			bestWeight = nodes[id].CriticalPathWeight
			bestStart = id
		}
	}
	var path []string
	for cur := bestStart; cur != ""; cur = nextOnPath[cur] {
		path = append(path, cur)
	}
	return path
}

// DownstreamBFS returns all transitive descendants of startIDs (excluding startIDs unless reachable via another start).
func DownstreamBFS(startIDs []string, edges []model.Edge) []string {
	adj := make(map[string][]string)
	for _, e := range edges {
		adj[e.FromNode] = append(adj[e.FromNode], e.ToNode)
	}
	visited := make(map[string]bool)
	queue := make([]string, 0, len(startIDs))
	for _, s := range startIDs {
		for _, nxt := range adj[s] {
			if !visited[nxt] {
				visited[nxt] = true
				queue = append(queue, nxt)
			}
		}
	}
	var res []string
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		res = append(res, u)
		for _, v := range adj[u] {
			if !visited[v] {
				visited[v] = true
				queue = append(queue, v)
			}
		}
	}
	sort.Strings(res)
	return res
}
