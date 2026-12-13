package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
)

// EventListener receives committed events in sequence order.
type EventListener func(ev model.Event)

// Engine coordinates transactional graph state, OCC mutations, STALE/early-cutoff propagation,
// and automatic execution of built-in barrier nodes (merge and gate).
type Engine struct {
	Store     store.Store
	BlobStore *artifacts.Store
	GitWS     *gitws.Manager
	Verifier  *verify.Runner
	DataDir   string

	mu        sync.RWMutex
	listeners []EventListener
}

func New(st store.Store, blobs *artifacts.Store, gws *gitws.Manager, ver *verify.Runner, dataDir string) *Engine {
	return &Engine{
		Store:     st,
		BlobStore: blobs,
		GitWS:     gws,
		Verifier:  ver,
		DataDir:   dataDir,
	}
}

// Subscribe registers a callback invoked after events commit.
func (e *Engine) Subscribe(fn EventListener) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.listeners = append(e.listeners, fn)
}

// EmitEvents dispatches committed events to all registered listeners.
func (e *Engine) EmitEvents(events []model.Event) {
	if len(events) == 0 {
		return
	}
	e.mu.RLock()
	listeners := append([]EventListener(nil), e.listeners...)
	e.mu.RUnlock()
	for _, ev := range events {
		for _, fn := range listeners {
			fn(ev)
		}
	}
}

// CreateGraph creates a new empty graph in the store.
func (e *Engine) CreateGraph(ctx context.Context, graphID, title, repoRoot, baseCommit string, budgetUSD *float64) (*model.Graph, error) {
	if strings.TrimSpace(graphID) == "" {
		return nil, model.NewValidationError("graph_id is required")
	}
	if title == "" {
		title = graphID
	}
	if repoRoot != "" && baseCommit == "" && e.GitWS != nil {
		if info, err := e.GitWS.ResolveRepo(ctx, repoRoot); err == nil {
			repoRoot = info.RepoRoot
			baseCommit = info.BaseCommit
		}
	}
	now := time.Now().Unix()
	g := model.Graph{
		GraphID:    graphID,
		Title:      title,
		RepoRoot:   repoRoot,
		BaseCommit: baseCommit,
		Version:    1,
		BudgetUSD:  budgetUSD,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	var emitted []model.Event
	err := e.Store.WithTx(ctx, func(tx store.Tx) error {
		if err := tx.CreateGraph(ctx, g); err != nil {
			return err
		}
		ev, err := appendEvent(ctx, tx, g.GraphID, g.Version, "GraphCreated", "orchestrator", map[string]any{
			"title":       g.Title,
			"repo_root":   g.RepoRoot,
			"base_commit": g.BaseCommit,
		})
		if err != nil {
			return err
		}
		emitted = append(emitted, ev)
		if err := captureGraphVersionTx(ctx, tx, g.GraphID, "orchestrator", "Graph created"); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	e.EmitEvents(emitted)
	return &g, nil
}

// buildSnapshotTx builds the full consistent GraphSnapshot inside an active read or write transaction.
func buildSnapshotTx(ctx context.Context, tx store.ReadTx, graphID string) (*model.GraphSnapshot, error) {
	g, err := tx.GetGraph(ctx, graphID)
	if err != nil {
		return nil, err
	}
	nodes, err := tx.ListNodes(ctx, graphID)
	if err != nil {
		return nil, err
	}
	edges, err := tx.ListEdges(ctx, graphID)
	if err != nil {
		return nil, err
	}
	leases, err := tx.ListActiveLeases(ctx, graphID)
	if err != nil {
		return nil, err
	}
	arts, err := tx.ListArtifacts(ctx, graphID)
	if err != nil {
		return nil, err
	}
	outputs, err := tx.ListGraphOutputs(ctx, graphID)
	if err != nil {
		return nil, err
	}
	workers, err := tx.ListWorkers(ctx)
	if err != nil {
		return nil, err
	}
	lastSeq, err := tx.GetLatestEventSeq(ctx, graphID)
	if err != nil {
		return nil, err
	}

	nodeMap := make(map[string]*model.Node, len(nodes))
	for i := range nodes {
		nodeMap[nodes[i].NodeID] = &nodes[i]
	}
	var cp []string
	if topo, err := TopoSort(nodeMap, edges); err == nil {
		cp = RecomputeCriticalPaths(nodeMap, topo, edges)
	}

	// Compute Utilization & Shadow Cost Summary
	now := time.Now().Unix()
	util := &model.UtilizationSummary{
		ActiveLeases:      len(leases),
		TotalComputeSec:   g.ComputeSec,
		TotalInputTokens:  g.InputTokens,
		TotalOutputTokens: g.OutputTokens,
		ActualSpentUSD:    g.SpentUSD,
		ShadowSpentUSD:    g.ShadowSpentUSD,
		AttemptsByTier:    make(map[string]int),
		ShadowUSDByTier:   make(map[string]float64),
	}
	for _, n := range nodes {
		util.TotalAttempts += n.Attempt
		if n.State == model.StateDone {
			util.CompletedAttempts++
		}
		tierKey := string(n.EffectiveMinTier)
		if tierKey == "" {
			tierKey = string(model.TierFast)
		}
		if n.Attempt > 0 {
			util.AttemptsByTier[tierKey] += n.Attempt
		}
		if n.ShadowSpentUSD > 0 {
			util.ShadowUSDByTier[tierKey] += n.ShadowSpentUSD
		}
	}
	for _, l := range leases {
		if l.ClaimedAt > 0 && now > l.ClaimedAt {
			util.TotalComputeSec += now - l.ClaimedAt
		}
	}
	if evs, err := tx.ListEventsAfter(ctx, graphID, 0); err == nil {
		for _, ev := range evs {
			switch ev.EventType {
			case "ZeroTokenMergeSucceeded":
				util.ZeroTokenMerges++
			case "EarlyCutoffHit":
				util.EarlyCutoffHits++
			}
		}
	}
	switch {
	case util.ActualSpentUSD > 0 && util.ShadowSpentUSD > util.ActualSpentUSD+1e-9:
		util.BillingMode = "hybrid"
	case util.ActualSpentUSD > 0:
		util.BillingMode = "api"
	default:
		util.BillingMode = "subscription"
	}

	return &model.GraphSnapshot{
		Graph:        *g,
		Nodes:        nodes,
		Edges:        edges,
		ActiveLeases: leases,
		Artifacts:    arts,
		Outputs:      outputs,
		Workers:      workers,
		LastSeq:      lastSeq,
		CriticalPath: cp,
		Utilization:  util,
	}, nil
}

// captureGraphVersionTx builds the full consistent model.GraphSnapshot inside the active transaction
// and persists it into graph_versions for the graph's current version.
func captureGraphVersionTx(ctx context.Context, tx store.Tx, graphID, actorID, summary string) error {
	snap, err := buildSnapshotTx(ctx, tx, graphID)
	if err != nil {
		return err
	}
	now := time.Now().Unix()
	rec := model.GraphVersionRecord{
		GraphVersionSummary: model.GraphVersionSummary{
			GraphID:   graphID,
			Version:   snap.Graph.Version,
			Title:     snap.Graph.Title,
			ActorID:   actorID,
			Summary:   summary,
			NodeCount: len(snap.Nodes),
			EdgeCount: len(snap.Edges),
			CreatedAt: now,
		},
		Snapshot: *snap,
	}
	return tx.SaveGraphVersion(ctx, rec)
}

// refreshCurrentVersionTx refreshes or backfills the stored snapshot for the graph's current version
// prior to bumping to vN+1, preserving original metadata (actor, summary, created_at) if already stored
// while updating the snapshot with all runtime state accumulated during vN.
func refreshCurrentVersionTx(ctx context.Context, tx store.Tx, graphID, fallbackActor, fallbackSummary string) error {
	snap, err := buildSnapshotTx(ctx, tx, graphID)
	if err != nil {
		return err
	}
	actor := fallbackActor
	summary := fallbackSummary
	createdAt := snap.Graph.UpdatedAt
	if createdAt == 0 {
		createdAt = snap.Graph.CreatedAt
	}
	if createdAt == 0 {
		createdAt = time.Now().Unix()
	}

	existing, err := tx.GetGraphVersion(ctx, graphID, snap.Graph.Version)
	if err == nil && existing != nil {
		if existing.ActorID != "" {
			actor = existing.ActorID
		}
		if existing.Summary != "" {
			summary = existing.Summary
		}
		if existing.CreatedAt != 0 {
			createdAt = existing.CreatedAt
		}
	} else {
		var nf *model.NotFoundError
		if !errors.As(err, &nf) {
			return err
		}
	}

	rec := model.GraphVersionRecord{
		GraphVersionSummary: model.GraphVersionSummary{
			GraphID:   graphID,
			Version:   snap.Graph.Version,
			Title:     snap.Graph.Title,
			ActorID:   actor,
			Summary:   summary,
			NodeCount: len(snap.Nodes),
			EdgeCount: len(snap.Edges),
			CreatedAt: createdAt,
		},
		Snapshot: *snap,
	}
	return tx.SaveGraphVersion(ctx, rec)
}

// summarizeMutationOps formats a concise human-readable summary derived from mutation operations.
func summarizeMutationOps(ops []model.MutationOp) string {
	if len(ops) == 0 {
		return "Graph mutated"
	}
	parts := make([]string, 0, min(len(ops), 3))
	for i, op := range ops {
		if i >= 3 {
			break
		}
		switch op.Op {
		case model.OpAddNode:
			id := op.NodeID
			if op.Contract != nil && op.Contract.ID != "" {
				id = op.Contract.ID
			}
			parts = append(parts, fmt.Sprintf("%s: %s", op.Op, id))
		case model.OpEditContract:
			id := op.NodeID
			if id == "" && op.Contract != nil {
				id = op.Contract.ID
			}
			parts = append(parts, fmt.Sprintf("%s: %s", op.Op, id))
		case model.OpAddEdge, model.OpRemoveEdge:
			if op.Edge != nil {
				parts = append(parts, fmt.Sprintf("%s: %s->%s", op.Op, op.Edge.From, op.Edge.To))
			} else {
				parts = append(parts, string(op.Op))
			}
		case model.OpMergeNodes:
			parts = append(parts, fmt.Sprintf("%s: %s", op.Op, strings.Join(op.TargetIDs, ",")))
		case model.OpPauseSubgraph, model.OpResumeSubgraph:
			target := op.NodeID
			if op.All || target == "" {
				target = "all"
			}
			parts = append(parts, fmt.Sprintf("%s: %s", op.Op, target))
		case model.OpEditGraph:
			if strings.TrimSpace(op.Title) != "" {
				parts = append(parts, fmt.Sprintf("%s: %s", op.Op, strings.TrimSpace(op.Title)))
			} else {
				parts = append(parts, string(op.Op))
			}
		default:
			if op.NodeID != "" {
				parts = append(parts, fmt.Sprintf("%s: %s", op.Op, op.NodeID))
			} else {
				parts = append(parts, string(op.Op))
			}
		}
	}
	summary := strings.Join(parts, "; ")
	if len(ops) > 3 {
		summary += fmt.Sprintf(" (+%d more)", len(ops)-3)
	}
	return summary
}

// GetSnapshot returns the full consistent snapshot of a graph.
func (e *Engine) GetSnapshot(ctx context.Context, graphID string) (*model.GraphSnapshot, error) {
	var snap *model.GraphSnapshot
	err := e.Store.WithRead(ctx, func(tx store.ReadTx) error {
		var err error
		snap, err = buildSnapshotTx(ctx, tx, graphID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return snap, nil
}

// ListGraphVersions lists persisted graph versions ordered newest-first, with legacy backfill
// if the current live version has not yet been recorded in graph_versions.
func (e *Engine) ListGraphVersions(ctx context.Context, graphID string) ([]model.GraphVersionSummary, error) {
	var out []model.GraphVersionSummary
	err := e.Store.WithRead(ctx, func(tx store.ReadTx) error {
		g, err := tx.GetGraph(ctx, graphID)
		if err != nil {
			return err
		}
		versions, err := tx.ListGraphVersions(ctx, graphID)
		if err != nil {
			return err
		}
		hasCurrent := false
		for i := range versions {
			versions[i].IsCurrent = versions[i].Version == g.Version
			if versions[i].IsCurrent {
				hasCurrent = true
			}
		}
		if !hasCurrent {
			nodes, err := tx.ListNodes(ctx, graphID)
			if err != nil {
				return err
			}
			edges, err := tx.ListEdges(ctx, graphID)
			if err != nil {
				return err
			}
			createdAt := g.UpdatedAt
			if createdAt == 0 {
				createdAt = g.CreatedAt
			}
			versions = append(versions, model.GraphVersionSummary{
				GraphID:   g.GraphID,
				Version:   g.Version,
				Title:     g.Title,
				ActorID:   "system",
				Summary:   "Current live state",
				NodeCount: len(nodes),
				EdgeCount: len(edges),
				CreatedAt: createdAt,
				IsCurrent: true,
			})
		}
		sort.Slice(versions, func(i, j int) bool {
			return versions[i].Version > versions[j].Version
		})
		out = versions
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// GetVersionSnapshot returns the live snapshot if version matches the graph's current version,
// or the immutable historical snapshot stored in graph_versions otherwise.
func (e *Engine) GetVersionSnapshot(ctx context.Context, graphID string, version int64) (*model.GraphSnapshot, error) {
	if version <= 0 {
		return nil, model.NewValidationError("version must be a positive integer")
	}
	var snap *model.GraphSnapshot
	err := e.Store.WithRead(ctx, func(tx store.ReadTx) error {
		g, err := tx.GetGraph(ctx, graphID)
		if err != nil {
			return err
		}
		if version == g.Version {
			s, err := buildSnapshotTx(ctx, tx, graphID)
			if err != nil {
				return err
			}
			snap = s
			return nil
		}
		rec, err := tx.GetGraphVersion(ctx, graphID, version)
		if err != nil {
			return err
		}
		cp := rec.Snapshot
		snap = &cp
		return nil
	})
	if err != nil {
		return nil, err
	}
	return snap, nil
}

// RestoreGraphVersion atomically restores a graph to a historical version snapshot as a new vN+1 version.
func (e *Engine) RestoreGraphVersion(ctx context.Context, graphID string, targetVersion int64, actorID string, expectedVersion int64, onActive model.OnActivePolicy) (*model.MutateResult, error) {
	if actorID == "" {
		actorID = "orchestrator"
	}
	if onActive == "" {
		onActive = model.OnActivePreempt
	}
	switch onActive {
	case model.OnActivePreempt, model.OnActiveDrainThenReconcile, model.OnActiveReject:
	default:
		return nil, model.NewValidationError("invalid on_active policy %q", onActive)
	}
	if targetVersion <= 0 {
		return nil, model.NewValidationError("target version must be a positive integer")
	}

	var result model.MutateResult
	var emitted []model.Event

	err := e.Store.WithTx(ctx, func(tx store.Tx) error {
		g, err := tx.GetGraph(ctx, graphID)
		if err != nil {
			return err
		}

		// 1. Strict OCC check
		if g.Version != expectedVersion {
			missing, _ := tx.ListEventsAfter(ctx, graphID, 0)
			var delta []model.Event
			for _, ev := range missing {
				if ev.GraphVersion > expectedVersion {
					delta = append(delta, ev)
				}
			}
			return &model.ConflictError{
				Code:           "OCC_CONFLICT",
				Message:        fmt.Sprintf("version mismatch: expected %d, current %d", expectedVersion, g.Version),
				CurrentVersion: g.Version,
				MissingEvents:  delta,
			}
		}

		// 2. Load target version snapshot
		if targetVersion == g.Version {
			return model.NewValidationError("graph %q is already at version %d", graphID, targetVersion)
		}
		targetRec, err := tx.GetGraphVersion(ctx, graphID, targetVersion)
		if err != nil {
			return err
		}
		targetSnap := targetRec.Snapshot

		// 3. Refresh/capture current vN snapshot before restoring so current runtime state is never lost
		if err := refreshCurrentVersionTx(ctx, tx, graphID, actorID, "Pre-restore snapshot"); err != nil {
			return err
		}

		// 4. Reconcile any active leases on currently active nodes using onActive
		curNodeList, err := tx.ListNodes(ctx, graphID)
		if err != nil {
			return err
		}
		curEdgeList, err := tx.ListEdges(ctx, graphID)
		if err != nil {
			return err
		}
		activeLeases, err := tx.ListActiveLeases(ctx, graphID)
		if err != nil {
			return err
		}

		curNodes := make(map[string]*model.Node, len(curNodeList))
		minFencingToken := make(map[string]int64, len(curNodeList))
		for i := range curNodeList {
			cp := curNodeList[i]
			curNodes[cp.NodeID] = &cp
			minFencingToken[cp.NodeID] = cp.FencingToken
		}
		leasesByNode := make(map[string][]*model.Lease)
		for i := range activeLeases {
			l := activeLeases[i]
			leasesByNode[l.NodeID] = append(leasesByNode[l.NodeID], &l)
			if l.FencingToken > minFencingToken[l.NodeID] {
				minFencingToken[l.NodeID] = l.FencingToken
			}
		}

		targetNodeIDs := make(map[string]bool, len(targetSnap.Nodes))
		for _, tn := range targetSnap.Nodes {
			targetNodeIDs[tn.NodeID] = true
		}

		activeNodeSet := make(map[string]bool)
		for id, cn := range curNodes {
			if cn.State.IsActive() {
				activeNodeSet[id] = true
			}
		}
		for id := range leasesByNode {
			activeNodeSet[id] = true
		}

		modifiedLeases := make(map[string]*model.Lease)
		preemptedSet := make(map[string]bool)
		drainingNodes := make(map[string]*model.Node)
		pendingEvents := make([]struct {
			eventType string
			payload   any
		}, 0)

		revokeNodeLeases := func(nodeID string) {
			nextToken := minFencingToken[nodeID] + 1
			minFencingToken[nodeID] = nextToken
			preemptedSet[nodeID] = true
			for _, l := range leasesByNode[nodeID] {
				if l.Status == model.LeaseStatusActive {
					l.Status = model.LeaseStatusRevoked
					modifiedLeases[l.LeaseID] = l
					pendingEvents = append(pendingEvents, struct {
						eventType string
						payload   any
					}{
						eventType: "LeaseRevoked",
						payload: map[string]any{
							"lease_id":      l.LeaseID,
							"node_id":       nodeID,
							"worker_id":     l.WorkerID,
							"fencing_token": l.FencingToken,
							"new_token":     nextToken,
						},
					})
				}
			}
		}

		for _, nodeID := range sortedKeys(activeNodeSet) {
			cn := curNodes[nodeID]
			switch onActive {
			case model.OnActiveReject:
				stateStr := "ACTIVE"
				if cn != nil {
					stateStr = string(cn.State)
				}
				return &model.ConflictError{
					Code:           "NODE_ACTIVE",
					Message:        fmt.Sprintf("node %q is currently %s", nodeID, stateStr),
					CurrentVersion: g.Version,
				}
			case model.OnActiveDrainThenReconcile:
				if targetNodeIDs[nodeID] && cn != nil && cn.State.IsActive() && len(leasesByNode[nodeID]) > 0 {
					drainingNodes[nodeID] = cn
				} else if len(leasesByNode[nodeID]) > 0 {
					// Never leave a dangling active lease on a removed or non-active node
					revokeNodeLeases(nodeID)
				}
			case model.OnActivePreempt:
				revokeNodeLeases(nodeID)
			}
		}

		// 5. Build restored nodes & edges from target snapshot, preserving monotonic fencing tokens
		// and ensuring restored nodes never retain stale active leases/states.
		now := time.Now().Unix()
		restoredNodes := make(map[string]*model.Node, len(targetSnap.Nodes))
		for _, sn := range targetSnap.Nodes {
			n := sn
			n.GraphID = graphID
			n.Contract.Normalize()
			if n.SpecHash == "" {
				n.SpecHash = model.SpecHash(n.Contract)
			}
			if n.EffectiveMinTier == "" {
				n.EffectiveMinTier = n.Contract.Execution.MinTier
			}
			n.Draining = false

			if minTok, ok := minFencingToken[n.NodeID]; ok && n.FencingToken < minTok {
				n.FencingToken = minTok
			}

			if dn, isDraining := drainingNodes[n.NodeID]; isDraining {
				n.State = dn.State
				n.Draining = true
				if dn.FencingToken > n.FencingToken {
					n.FencingToken = dn.FencingToken
				}
				if dn.Attempt > n.Attempt {
					n.Attempt = dn.Attempt
				}
			} else if n.State.IsActive() {
				// Restored node was LEASED/RUNNING/VERIFYING in target snapshot with no live lease:
				// safely transition to READY (then parent check below will turn to BLOCKED if upstreams aren't DONE).
				n.State = model.StateReady
				n.ReadySince = now
			}

			restoredNodes[n.NodeID] = &n
		}

		restoredEdges := make([]model.Edge, 0, len(targetSnap.Edges))
		restoredEdgeSet := make(map[model.Edge]bool, len(targetSnap.Edges))
		for _, ed := range targetSnap.Edges {
			ed.GraphID = graphID
			if !restoredEdgeSet[ed] {
				restoredEdgeSet[ed] = true
				restoredEdges = append(restoredEdges, ed)
			}
		}

		if err := ValidateEdges(restoredNodes, restoredEdges); err != nil {
			return err
		}
		topo, err := TopoSort(restoredNodes, restoredEdges)
		if err != nil {
			return err
		}

		parentsOf := make(map[string][]string)
		for _, ed := range restoredEdges {
			parentsOf[ed.ToNode] = append(parentsOf[ed.ToNode], ed.FromNode)
		}
		for _, id := range topo {
			n := restoredNodes[id]
			if n.State == model.StateCancelled || n.State.IsActive() || n.State == model.StateAwaitingHuman || n.State == model.StateDone {
				continue
			}
			allDone := true
			for _, pID := range parentsOf[id] {
				pn := restoredNodes[pID]
				if pn == nil || pn.State != model.StateDone {
					allDone = false
					break
				}
			}
			switch n.State {
			case model.StateDraft, model.StateBlocked:
				if allDone {
					n.State = model.StateReady
					if n.ReadySince == 0 {
						n.ReadySince = now
					}
				} else {
					n.State = model.StateBlocked
				}
			case model.StateReady:
				if !allDone {
					n.State = model.StateBlocked
				} else if n.ReadySince == 0 {
					n.ReadySince = now
				}
			}
		}

		RecomputeCriticalPaths(restoredNodes, topo, restoredEdges)

		// Update editable graph metadata from target snapshot while preserving cumulative spend/utilization counters
		g.Title = targetSnap.Graph.Title
		if targetSnap.Graph.BudgetUSD != nil {
			b := *targetSnap.Graph.BudgetUSD
			g.BudgetUSD = &b
		} else {
			g.BudgetUSD = nil
		}
		g.Paused = targetSnap.Graph.Paused
		g.Version++
		g.UpdatedAt = now
		if err := tx.UpdateGraph(ctx, *g); err != nil {
			return err
		}

		// Persist revoked leases
		for _, l := range modifiedLeases {
			if err := tx.UpdateLease(ctx, *l); err != nil {
				return err
			}
		}

		// Delete nodes not present in restored snapshot
		for id := range curNodes {
			if _, keep := restoredNodes[id]; !keep {
				if err := tx.DeleteNodeEdges(ctx, graphID, id); err != nil {
					return err
				}
				if err := tx.DeleteNode(ctx, graphID, id); err != nil {
					return err
				}
			}
		}

		// Sync edges cleanly
		for _, oldEd := range curEdgeList {
			if !restoredEdgeSet[oldEd] {
				if err := tx.DeleteEdge(ctx, oldEd); err != nil {
					return err
				}
			}
		}
		for _, ed := range restoredEdges {
			if err := tx.UpsertEdge(ctx, ed); err != nil {
				return err
			}
		}

		// Upsert restored nodes
		for _, id := range topo {
			if err := tx.UpsertNode(ctx, *restoredNodes[id]); err != nil {
				return err
			}
		}

		// Emit queued LeaseRevoked events
		for _, pe := range pendingEvents {
			ev, err := appendEvent(ctx, tx, graphID, g.Version, pe.eventType, actorID, pe.payload)
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
		}

		// 6. Append GraphVersionRestored event
		evRestored, err := appendEvent(ctx, tx, graphID, g.Version, "GraphVersionRestored", actorID, map[string]any{
			"restored_from_version": targetVersion,
			"new_version":           g.Version,
		})
		if err != nil {
			return err
		}
		emitted = append(emitted, evRestored)

		// Emit NodeReady for any restored nodes newly ready
		for _, id := range topo {
			n := restoredNodes[id]
			prev, existed := curNodes[id]
			if n.State == model.StateReady && (!existed || prev.State != model.StateReady) {
				ev, err := appendEvent(ctx, tx, graphID, g.Version, "NodeReady", actorID, map[string]any{
					"node_id": id,
					"kind":    n.Kind,
					"tier":    n.EffectiveMinTier,
				})
				if err != nil {
					return err
				}
				emitted = append(emitted, ev)
			}
		}

		// 7. Capture the newly created g.Version snapshot
		if err := captureGraphVersionTx(ctx, tx, graphID, actorID, fmt.Sprintf("Restored from v%d", targetVersion)); err != nil {
			return err
		}

		result = model.MutateResult{
			GraphID:        graphID,
			NewVersion:     g.Version,
			EventsEmitted:  len(emitted),
			PreemptedNodes: sortedKeys(preemptedSet),
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	e.EmitEvents(emitted)
	_ = e.ReconcileGraph(ctx, graphID)
	return &result, nil
}

// ApplyPlan creates or populates a graph from a declarative PlanSpec.
func (e *Engine) ApplyPlan(ctx context.Context, graphID, repoRoot, actorID string, plan model.PlanSpec) (*model.MutateResult, error) {
	if strings.TrimSpace(graphID) == "" {
		return nil, model.NewValidationError("graph_id is required")
	}
	if actorID == "" {
		actorID = "orchestrator"
	}

	var baseCommit string
	if repoRoot != "" && e.GitWS != nil {
		if info, err := e.GitWS.ResolveRepo(ctx, repoRoot); err == nil {
			repoRoot = info.RepoRoot
			baseCommit = info.BaseCommit
		}
	}

	// Build candidate nodes and edges
	nodes := make(map[string]*model.Node, len(plan.Nodes))
	for _, c := range plan.Nodes {
		c.Normalize()
		if err := c.Validate(); err != nil {
			return nil, err
		}
		if _, dup := nodes[c.ID]; dup {
			return nil, model.NewValidationError("duplicate node id %q in plan", c.ID)
		}
		nodes[c.ID] = &model.Node{
			GraphID:          graphID,
			NodeID:           c.ID,
			Kind:             c.Kind,
			State:            model.StateDraft,
			Priority:         c.Priority,
			Contract:         c,
			SpecHash:         model.SpecHash(c),
			EffectiveMinTier: c.Execution.MinTier,
		}
	}

	edgeSet := make(map[model.Edge]bool)
	var edges []model.Edge
	addEdge := func(ed model.Edge) {
		if !edgeSet[ed] {
			edgeSet[ed] = true
			edges = append(edges, ed)
		}
	}

	// Synthesize DATA edges from inline contract.inputs[].from_node declarations
	for _, n := range nodes {
		for _, in := range n.Contract.Inputs {
			if in.FromNode != "" {
				fromArt := in.Artifact
				if fromArt == "" {
					fromArt = in.Name
				}
				addEdge(model.Edge{
					GraphID:      graphID,
					FromNode:     in.FromNode,
					ToNode:       n.NodeID,
					EdgeKind:     model.EdgeKindData,
					FromArtifact: fromArt,
					ToInput:      in.Name,
				})
			}
		}
	}

	// Add explicit edges from plan.Edges
	for _, es := range plan.Edges {
		kind := es.Kind
		if kind == "" {
			if es.FromArtifact != "" || es.ToInput != "" {
				kind = model.EdgeKindData
			} else {
				kind = model.EdgeKindOrder
			}
		}
		addEdge(model.Edge{
			GraphID:      graphID,
			FromNode:     es.From,
			ToNode:       es.To,
			EdgeKind:     kind,
			FromArtifact: es.FromArtifact,
			ToInput:      es.ToInput,
		})
	}

	if err := ValidateEdges(nodes, edges); err != nil {
		return nil, err
	}
	topo, err := TopoSort(nodes, edges)
	if err != nil {
		return nil, err
	}
	warnings, err := CheckWriteScopeOverlaps(nodes, topo, edges, plan.StrictScopes)
	if err != nil {
		return nil, err
	}
	RecomputeCriticalPaths(nodes, topo, edges)

	// Transition DRAFT nodes to READY (no parents) or BLOCKED (has parents)
	hasParents := make(map[string]bool)
	for _, ed := range edges {
		hasParents[ed.ToNode] = true
	}
	now := time.Now().Unix()
	for _, n := range nodes {
		if hasParents[n.NodeID] {
			n.State = model.StateBlocked
		} else {
			n.State = model.StateReady
			n.ReadySince = now
		}
	}

	var result model.MutateResult
	var emitted []model.Event

	err = e.Store.WithTx(ctx, func(tx store.Tx) error {
		g, gErr := tx.GetGraph(ctx, graphID)
		var notFound *model.NotFoundError
		if errors.As(gErr, &notFound) {
			title := plan.Title
			if title == "" {
				title = graphID
			}
			newG := model.Graph{
				GraphID:    graphID,
				Title:      title,
				RepoRoot:   repoRoot,
				BaseCommit: baseCommit,
				Version:    1,
				BudgetUSD:  plan.BudgetUSD,
				CreatedAt:  now,
				UpdatedAt:  now,
			}
			if err := tx.CreateGraph(ctx, newG); err != nil {
				return err
			}
			g = &newG
			ev, err := appendEvent(ctx, tx, graphID, g.Version, "GraphCreated", actorID, map[string]any{
				"title": g.Title, "repo_root": g.RepoRoot, "base_commit": g.BaseCommit,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
		} else if gErr != nil {
			return gErr
		} else {
			if err := refreshCurrentVersionTx(ctx, tx, graphID, actorID, "Pre-plan snapshot"); err != nil {
				return err
			}
			g.Version++
			if plan.Title != "" {
				g.Title = plan.Title
			}
			if plan.BudgetUSD != nil {
				g.BudgetUSD = plan.BudgetUSD
			}
			if repoRoot != "" && g.RepoRoot == "" {
				g.RepoRoot = repoRoot
				g.BaseCommit = baseCommit
			}
			g.UpdatedAt = now
			if err := tx.UpdateGraph(ctx, *g); err != nil {
				return err
			}
		}

		for _, id := range topo {
			n := nodes[id]
			if err := tx.UpsertNode(ctx, *n); err != nil {
				return err
			}
		}
		for _, ed := range edges {
			if err := tx.UpsertEdge(ctx, ed); err != nil {
				return err
			}
		}

		ev, err := appendEvent(ctx, tx, graphID, g.Version, "PlanApplied", actorID, map[string]any{
			"node_count": len(nodes),
			"edge_count": len(edges),
			"warnings":   warnings,
		})
		if err != nil {
			return err
		}
		emitted = append(emitted, ev)

		for _, id := range topo {
			if nodes[id].State == model.StateReady {
				evR, err := appendEvent(ctx, tx, graphID, g.Version, "NodeReady", actorID, map[string]any{
					"node_id": id,
					"kind":    nodes[id].Kind,
					"tier":    nodes[id].EffectiveMinTier,
				})
				if err != nil {
					return err
				}
				emitted = append(emitted, evR)
			}
		}

		if err := captureGraphVersionTx(ctx, tx, graphID, actorID, "Plan applied"); err != nil {
			return err
		}

		result = model.MutateResult{
			GraphID:       graphID,
			NewVersion:    g.Version,
			EventsEmitted: len(emitted),
			Warnings:      warnings,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	e.EmitEvents(emitted)
	_ = e.ReconcileGraph(ctx, graphID)
	return &result, nil
}

// Mutate applies a batch of mutation operations inside a single BEGIN IMMEDIATE transaction with OCC.
func (e *Engine) Mutate(ctx context.Context, graphID, actorID string, req model.MutateRequest) (*model.MutateResult, error) {
	if actorID == "" {
		actorID = "orchestrator"
	}
	if req.OnActive == "" {
		req.OnActive = model.OnActivePreempt
	}
	if len(req.Operations) == 0 {
		return nil, model.NewValidationError("mutate requires at least one operation")
	}

	var result model.MutateResult
	var emitted []model.Event

	err := e.Store.WithTx(ctx, func(tx store.Tx) error {
		g, err := tx.GetGraph(ctx, graphID)
		if err != nil {
			return err
		}
		// 1. OCC Check
		if g.Version != req.ExpectedVersion {
			missing, _ := tx.ListEventsAfter(ctx, graphID, 0)
			// Filter to events with GraphVersion > ExpectedVersion
			var delta []model.Event
			for _, ev := range missing {
				if ev.GraphVersion > req.ExpectedVersion {
					delta = append(delta, ev)
				}
			}
			return &model.ConflictError{
				Code:           "OCC_CONFLICT",
				Message:        fmt.Sprintf("version mismatch: expected %d, current %d", req.ExpectedVersion, g.Version),
				CurrentVersion: g.Version,
				MissingEvents:  delta,
			}
		}

		// Capture/refresh vN snapshot before applying mutation operations so runtime progress during vN is preserved
		if err := refreshCurrentVersionTx(ctx, tx, graphID, actorID, "Pre-mutation snapshot"); err != nil {
			return err
		}

		nodeList, err := tx.ListNodes(ctx, graphID)
		if err != nil {
			return err
		}
		edgeList, err := tx.ListEdges(ctx, graphID)
		if err != nil {
			return err
		}
		activeLeases, err := tx.ListActiveLeases(ctx, graphID)
		if err != nil {
			return err
		}

		nodes := make(map[string]*model.Node, len(nodeList))
		origNodes := make(map[string]model.Node, len(nodeList))
		for i := range nodeList {
			cp := nodeList[i]
			nodes[cp.NodeID] = &cp
			origNodes[cp.NodeID] = nodeList[i]
		}
		edges := append([]model.Edge(nil), edgeList...)
		leasesByNode := make(map[string][]*model.Lease)
		for i := range activeLeases {
			l := activeLeases[i]
			leasesByNode[l.NodeID] = append(leasesByNode[l.NodeID], &l)
		}

		deletedNodes := make(map[string]bool)
		staledSet := make(map[string]bool)
		preemptedSet := make(map[string]bool)
		modifiedLeases := make(map[string]*model.Lease)
		invalidateSeeds := make(map[string]bool)
		directSpecChanged := make(map[string]bool)
		pendingEvents := make([]struct {
			eventType string
			payload   any
		}, 0)

		now := time.Now().Unix()

		reconcileActive := func(nodeID string, policy model.OnActivePolicy) error {
			n, ok := nodes[nodeID]
			if !ok || !n.State.IsActive() {
				return nil
			}
			switch policy {
			case model.OnActiveReject:
				return &model.ConflictError{
					Code:           "NODE_ACTIVE",
					Message:        fmt.Sprintf("node %q is currently %s", nodeID, n.State),
					CurrentVersion: g.Version,
				}
			case model.OnActiveDrainThenReconcile:
				n.Draining = true
				return nil
			case model.OnActivePreempt:
				n.FencingToken++
				preemptedSet[nodeID] = true
				for _, l := range leasesByNode[nodeID] {
					if l.Status == model.LeaseStatusActive {
						l.Status = model.LeaseStatusRevoked
						modifiedLeases[l.LeaseID] = l
						pendingEvents = append(pendingEvents, struct {
							eventType string
							payload   any
						}{
							eventType: "LeaseRevoked",
							payload: map[string]any{
								"lease_id":      l.LeaseID,
								"node_id":       nodeID,
								"worker_id":     l.WorkerID,
								"fencing_token": l.FencingToken,
								"new_token":     n.FencingToken,
							},
						})
					}
				}
				return nil
			default:
				return model.NewValidationError("invalid on_active policy %q", policy)
			}
		}

		addUniqueEdge := func(ed model.Edge) {
			for _, existing := range edges {
				if existing == ed {
					return
				}
			}
			edges = append(edges, ed)
		}

		// 2. Apply Operations to Candidate Graph
		for _, op := range req.Operations {
			switch op.Op {
			case model.OpAddNode:
				if op.Contract == nil {
					return model.NewValidationError("ADD_NODE requires contract")
				}
				c := *op.Contract
				c.Normalize()
				if err := c.Validate(); err != nil {
					return err
				}
				if _, exists := nodes[c.ID]; exists {
					return model.NewValidationError("node %q already exists", c.ID)
				}
				n := &model.Node{
					GraphID:          graphID,
					NodeID:           c.ID,
					Kind:             c.Kind,
					State:            model.StateDraft,
					Priority:         c.Priority,
					Contract:         c,
					SpecHash:         model.SpecHash(c),
					EffectiveMinTier: c.Execution.MinTier,
				}
				nodes[c.ID] = n
				delete(deletedNodes, c.ID)
				for _, in := range c.Inputs {
					if in.FromNode != "" {
						fromArt := in.Artifact
						if fromArt == "" {
							fromArt = in.Name
						}
						addUniqueEdge(model.Edge{
							GraphID:      graphID,
							FromNode:     in.FromNode,
							ToNode:       c.ID,
							EdgeKind:     model.EdgeKindData,
							FromArtifact: fromArt,
							ToInput:      in.Name,
						})
					}
				}
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"NodeAdded", map[string]any{"node_id": c.ID, "kind": c.Kind}})

			case model.OpRemoveNode:
				n, ok := nodes[op.NodeID]
				if !ok {
					return model.NewValidationError("REMOVE_NODE: node %q not found", op.NodeID)
				}
				if err := reconcileActive(n.NodeID, req.OnActive); err != nil {
					return err
				}
				// Collect downstream nodes before removing edges
				for _, ed := range edges {
					if ed.FromNode == op.NodeID {
						invalidateSeeds[ed.ToNode] = true
					}
				}
				delete(nodes, op.NodeID)
				deletedNodes[op.NodeID] = true
				kept := edges[:0]
				for _, ed := range edges {
					if ed.FromNode != op.NodeID && ed.ToNode != op.NodeID {
						kept = append(kept, ed)
					}
				}
				edges = kept
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"NodeRemoved", map[string]any{"node_id": op.NodeID}})

			case model.OpEditContract:
				if op.Contract == nil {
					return model.NewValidationError("EDIT_CONTRACT requires contract")
				}
				id := op.NodeID
				if id == "" {
					id = op.Contract.ID
				}
				n, ok := nodes[id]
				if !ok {
					return model.NewValidationError("EDIT_CONTRACT: node %q not found", id)
				}
				c := *op.Contract
				if c.ID == "" {
					c.ID = id
				}
				c.Normalize()
				if err := c.Validate(); err != nil {
					return err
				}
				newSpecHash := model.SpecHash(c)
				specChanged := newSpecHash != n.SpecHash
				if specChanged {
					if err := reconcileActive(id, req.OnActive); err != nil {
						return err
					}
				}
				oldMinTier := n.Contract.Execution.MinTier
				n.Kind = c.Kind
				n.Priority = c.Priority
				n.Contract = c
				n.SpecHash = newSpecHash
				if op.TargetTier != "" {
					if !op.TargetTier.Valid() {
						return model.NewValidationError("invalid target_tier %q", op.TargetTier)
					}
					n.EffectiveMinTier = op.TargetTier
				} else if c.Execution.MinTier != oldMinTier {
					n.EffectiveMinTier = c.Execution.MinTier
				} else if c.Execution.MinTier.Rank() > n.EffectiveMinTier.Rank() {
					n.EffectiveMinTier = c.Execution.MinTier
				}
				// Synchronize incoming DATA edges declared via contract.inputs[].from_node
				keptEdges := make([]model.Edge, 0, len(edges))
				for _, ed := range edges {
					if ed.ToNode == id && ed.EdgeKind == model.EdgeKindData {
						// Keep only if still declared or not replaced by inline from_node
						inSpec, exists := c.InputByName(ed.ToInput)
						if !exists {
							continue
						}
						if inSpec.FromNode != "" {
							expectedArt := inSpec.Artifact
							if expectedArt == "" {
								expectedArt = inSpec.Name
							}
							if ed.FromNode != inSpec.FromNode || ed.FromArtifact != expectedArt {
								continue
							}
						}
					}
					keptEdges = append(keptEdges, ed)
				}
				edges = keptEdges
				for _, in := range c.Inputs {
					if in.FromNode != "" {
						fromArt := in.Artifact
						if fromArt == "" {
							fromArt = in.Name
						}
						addUniqueEdge(model.Edge{
							GraphID:      graphID,
							FromNode:     in.FromNode,
							ToNode:       id,
							EdgeKind:     model.EdgeKindData,
							FromArtifact: fromArt,
							ToInput:      in.Name,
						})
					}
				}
				if specChanged {
					directSpecChanged[id] = true
					invalidateSeeds[id] = true
				}
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"NodeContractEdited", map[string]any{"node_id": id, "spec_hash": newSpecHash, "spec_changed": specChanged}})

			case model.OpAddEdge:
				if op.Edge == nil {
					return model.NewValidationError("ADD_EDGE requires edge")
				}
				kind := op.Edge.Kind
				if kind == "" {
					if op.Edge.FromArtifact != "" || op.Edge.ToInput != "" {
						kind = model.EdgeKindData
					} else {
						kind = model.EdgeKindOrder
					}
				}
				ed := model.Edge{
					GraphID:      graphID,
					FromNode:     op.Edge.From,
					ToNode:       op.Edge.To,
					EdgeKind:     kind,
					FromArtifact: op.Edge.FromArtifact,
					ToInput:      op.Edge.ToInput,
				}
				addUniqueEdge(ed)
				invalidateSeeds[ed.ToNode] = true
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"EdgeAdded", ed})

			case model.OpRemoveEdge:
				if op.Edge == nil {
					return model.NewValidationError("REMOVE_EDGE requires edge")
				}
				kept := edges[:0]
				removed := false
				for _, ed := range edges {
					match := ed.FromNode == op.Edge.From && ed.ToNode == op.Edge.To &&
						(op.Edge.Kind == "" || ed.EdgeKind == op.Edge.Kind) &&
						(op.Edge.FromArtifact == "" || ed.FromArtifact == op.Edge.FromArtifact) &&
						(op.Edge.ToInput == "" || ed.ToInput == op.Edge.ToInput)
					if match {
						removed = true
						invalidateSeeds[ed.ToNode] = true
						continue
					}
					kept = append(kept, ed)
				}
				edges = kept
				if !removed {
					return model.NewValidationError("REMOVE_EDGE: matching edge %s -> %s not found", op.Edge.From, op.Edge.To)
				}
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"EdgeRemoved", op.Edge})

			case model.OpSplitNode:
				target, ok := nodes[op.NodeID]
				if !ok {
					return model.NewValidationError("SPLIT_NODE: target node %q not found", op.NodeID)
				}
				if len(op.SubNodes) == 0 {
					return model.NewValidationError("SPLIT_NODE requires sub_nodes")
				}
				// Capture partial worktree diff before preempting if RUNNING/LEASED
				var capturedHints []model.HintArtifact
				if target.State.IsActive() && e.GitWS != nil && e.BlobStore != nil {
					for _, l := range leasesByNode[op.NodeID] {
						if l.Status == model.LeaseStatusActive && l.WorktreePath != "" {
							if diff, dErr := e.GitWS.CaptureDirtyDiff(ctx, l.WorktreePath, l.BaseCommit); dErr == nil && strings.TrimSpace(diff) != "" {
								if hash, uri, size, pErr := e.BlobStore.PutBytes([]byte(diff)); pErr == nil {
									art := model.Artifact{
										ArtifactID:   hash,
										GraphID:      graphID,
										NodeID:       op.NodeID,
										Attempt:      target.Attempt,
										Name:         "split_hint_diff",
										ArtifactType: model.ArtifactTypeGitPatch,
										StorageURI:   uri,
										Meta:         map[string]any{"size": size, "source": "split_node"},
										CreatedAt:    now,
									}
									_ = tx.UpsertArtifact(ctx, art)
									capturedHints = append(capturedHints, model.HintArtifact{
										Name:       "partial_worktree_diff",
										ArtifactID: hash,
										Type:       model.ArtifactTypeGitPatch,
										Note:       fmt.Sprintf("Captured partial diff from %s attempt %d prior to split", op.NodeID, target.Attempt),
									})
								}
							}
						}
					}
				}
				if err := reconcileActive(op.NodeID, req.OnActive); err != nil {
					return err
				}

				// Identify internal edges & entry/exit sub-nodes
				subIDs := make(map[string]bool, len(op.SubNodes))
				for _, sc := range op.SubNodes {
					if sc.ID == "" {
						return model.NewValidationError("SPLIT_NODE sub_node missing id")
					}
					if _, exists := nodes[sc.ID]; exists && sc.ID != op.NodeID {
						return model.NewValidationError("SPLIT_NODE sub_node id %q collides with existing node", sc.ID)
					}
					subIDs[sc.ID] = true
				}

				hasInternalIn := make(map[string]bool)
				hasInternalOut := make(map[string]bool)
				var internalEdges []model.Edge
				for _, es := range op.InternalEdges {
					kind := es.Kind
					if kind == "" {
						if es.FromArtifact != "" || es.ToInput != "" {
							kind = model.EdgeKindData
						} else {
							kind = model.EdgeKindOrder
						}
					}
					internalEdges = append(internalEdges, model.Edge{
						GraphID:      graphID,
						FromNode:     es.From,
						ToNode:       es.To,
						EdgeKind:     kind,
						FromArtifact: es.FromArtifact,
						ToInput:      es.ToInput,
					})
					hasInternalIn[es.To] = true
					hasInternalOut[es.From] = true
				}
				// Also consider inline inputs between sub-nodes
				for _, sc := range op.SubNodes {
					for _, in := range sc.Inputs {
						if subIDs[in.FromNode] {
							hasInternalIn[sc.ID] = true
							hasInternalOut[in.FromNode] = true
							fromArt := in.Artifact
							if fromArt == "" {
								fromArt = in.Name
							}
							internalEdges = append(internalEdges, model.Edge{
								GraphID:      graphID,
								FromNode:     in.FromNode,
								ToNode:       sc.ID,
								EdgeKind:     model.EdgeKindData,
								FromArtifact: fromArt,
								ToInput:      in.Name,
							})
						}
					}
				}

				var entrySubIDs, exitSubIDs []string
				for _, sc := range op.SubNodes {
					if !hasInternalIn[sc.ID] {
						entrySubIDs = append(entrySubIDs, sc.ID)
					}
					if !hasInternalOut[sc.ID] {
						exitSubIDs = append(exitSubIDs, sc.ID)
					}
				}
				if len(entrySubIDs) == 0 {
					entrySubIDs = []string{op.SubNodes[0].ID}
				}
				if len(exitSubIDs) == 0 {
					exitSubIDs = []string{op.SubNodes[len(op.SubNodes)-1].ID}
				}
				entrySet := make(map[string]bool)
				for _, id := range entrySubIDs {
					entrySet[id] = true
				}

				// Remove target node and insert sub-nodes
				delete(nodes, op.NodeID)
				deletedNodes[op.NodeID] = true

				for _, sc := range op.SubNodes {
					sc.Normalize()
					if entrySet[sc.ID] && len(capturedHints) > 0 {
						sc.HintArtifacts = append(sc.HintArtifacts, capturedHints...)
					}
					if err := sc.Validate(); err != nil {
						return err
					}
					nodes[sc.ID] = &model.Node{
						GraphID:          graphID,
						NodeID:           sc.ID,
						Kind:             sc.Kind,
						State:            model.StateDraft,
						Priority:         sc.Priority,
						Contract:         sc,
						SpecHash:         model.SpecHash(sc),
						EffectiveMinTier: sc.Execution.MinTier,
					}
					delete(deletedNodes, sc.ID)
				}

				// Rewire incoming & outgoing edges
				var newEdges []model.Edge
				for _, ed := range edges {
					if ed.ToNode == op.NodeID {
						mapped, ok := op.InMap[ed.ToInput]
						if !ok {
							mapped, ok = op.InMap[ed.FromNode]
						}
						if ok {
							dstNode, dstInput := splitTargetSpec(mapped, ed.ToInput)
							newEdges = append(newEdges, model.Edge{
								GraphID:      graphID,
								FromNode:     ed.FromNode,
								ToNode:       dstNode,
								EdgeKind:     ed.EdgeKind,
								FromArtifact: ed.FromArtifact,
								ToInput:      dstInput,
							})
						} else if ed.EdgeKind == model.EdgeKindOrder {
							for _, entryID := range entrySubIDs {
								newEdges = append(newEdges, model.Edge{
									GraphID:  graphID,
									FromNode: ed.FromNode,
									ToNode:   entryID,
									EdgeKind: model.EdgeKindOrder,
								})
							}
						} else {
							// Default DATA incoming to first entry sub-node that declares the input
							wired := false
							for _, entryID := range entrySubIDs {
								if _, has := nodes[entryID].Contract.InputByName(ed.ToInput); has {
									newEdges = append(newEdges, model.Edge{
										GraphID:      graphID,
										FromNode:     ed.FromNode,
										ToNode:       entryID,
										EdgeKind:     ed.EdgeKind,
										FromArtifact: ed.FromArtifact,
										ToInput:      ed.ToInput,
									})
									wired = true
									break
								}
							}
							if !wired {
								return model.NewValidationError("SPLIT_NODE: incoming DATA edge %s -> %s.%s has no mapping in in_map", ed.FromNode, op.NodeID, ed.ToInput)
							}
						}
						continue
					}
					if ed.FromNode == op.NodeID {
						invalidateSeeds[ed.ToNode] = true
						mapped, ok := op.OutMap[ed.FromArtifact]
						if !ok {
							mapped, ok = op.OutMap[ed.ToNode]
						}
						if ok {
							srcNode, srcArt := splitTargetSpec(mapped, ed.FromArtifact)
							newEdges = append(newEdges, model.Edge{
								GraphID:      graphID,
								FromNode:     srcNode,
								ToNode:       ed.ToNode,
								EdgeKind:     ed.EdgeKind,
								FromArtifact: srcArt,
								ToInput:      ed.ToInput,
							})
							// Update downstream contract input reference if present
							if dn, exists := nodes[ed.ToNode]; exists {
								for i := range dn.Contract.Inputs {
									if dn.Contract.Inputs[i].Name == ed.ToInput {
										dn.Contract.Inputs[i].FromNode = srcNode
										dn.Contract.Inputs[i].Artifact = srcArt
									}
								}
							}
						} else if ed.EdgeKind == model.EdgeKindOrder {
							for _, exitID := range exitSubIDs {
								newEdges = append(newEdges, model.Edge{
									GraphID:  graphID,
									FromNode: exitID,
									ToNode:   ed.ToNode,
									EdgeKind: model.EdgeKindOrder,
								})
							}
						} else {
							wired := false
							for _, exitID := range exitSubIDs {
								if _, has := nodes[exitID].Contract.OutputByName(ed.FromArtifact); has {
									newEdges = append(newEdges, model.Edge{
										GraphID:      graphID,
										FromNode:     exitID,
										ToNode:       ed.ToNode,
										EdgeKind:     ed.EdgeKind,
										FromArtifact: ed.FromArtifact,
										ToInput:      ed.ToInput,
									})
									wired = true
									break
								}
							}
							if !wired {
								return model.NewValidationError("SPLIT_NODE: outgoing DATA edge %s.%s -> %s has no mapping in out_map", op.NodeID, ed.FromArtifact, ed.ToNode)
							}
						}
						continue
					}
					newEdges = append(newEdges, ed)
				}
				edges = newEdges
				for _, ie := range internalEdges {
					addUniqueEdge(ie)
				}
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"NodeSplit", map[string]any{
					"target_id":     op.NodeID,
					"sub_nodes":     subIDs,
					"hints_capture": len(capturedHints),
				}})

			case model.OpMergeNodes:
				if len(op.TargetIDs) < 2 || op.MergedNode == nil {
					return model.NewValidationError("MERGE_NODES requires >=2 target_ids and merged_node")
				}
				targetSet := make(map[string]bool, len(op.TargetIDs))
				for _, tid := range op.TargetIDs {
					if _, ok := nodes[tid]; !ok {
						return model.NewValidationError("MERGE_NODES: target node %q not found", tid)
					}
					targetSet[tid] = true
				}
				// Convexity check before modifying graph
				if err := CheckMergeConvexity(nodes, edges, op.TargetIDs); err != nil {
					return err
				}
				for _, tid := range op.TargetIDs {
					if err := reconcileActive(tid, req.OnActive); err != nil {
						return err
					}
				}
				mc := *op.MergedNode
				mc.Normalize()
				if err := mc.Validate(); err != nil {
					return err
				}
				if _, exists := nodes[mc.ID]; exists && !targetSet[mc.ID] {
					return model.NewValidationError("MERGE_NODES: merged_node id %q collides with existing node", mc.ID)
				}

				for _, tid := range op.TargetIDs {
					delete(nodes, tid)
					deletedNodes[tid] = true
				}
				nodes[mc.ID] = &model.Node{
					GraphID:          graphID,
					NodeID:           mc.ID,
					Kind:             mc.Kind,
					State:            model.StateDraft,
					Priority:         mc.Priority,
					Contract:         mc,
					SpecHash:         model.SpecHash(mc),
					EffectiveMinTier: mc.Execution.MinTier,
				}
				delete(deletedNodes, mc.ID)

				var newEdges []model.Edge
				seen := make(map[model.Edge]bool)
				for _, ed := range edges {
					fromIn := targetSet[ed.FromNode]
					toIn := targetSet[ed.ToNode]
					if fromIn && toIn {
						// Internal edge between merged targets is collapsed
						continue
					}
					if fromIn {
						ed.FromNode = mc.ID
						invalidateSeeds[ed.ToNode] = true
					}
					if toIn {
						ed.ToNode = mc.ID
					}
					if !seen[ed] {
						seen[ed] = true
						newEdges = append(newEdges, ed)
					}
				}
				edges = newEdges
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"NodesMerged", map[string]any{"target_ids": op.TargetIDs, "merged_id": mc.ID}})

			case model.OpPauseSubgraph:
				if op.All || op.NodeID == "" || op.NodeID == "all" {
					g.Paused = true
					pendingEvents = append(pendingEvents, struct {
						eventType string
						payload   any
					}{"GraphPaused", map[string]any{"paused": true}})
				} else {
					n, ok := nodes[op.NodeID]
					if !ok {
						return model.NewValidationError("PAUSE_SUBGRAPH: node %q not found", op.NodeID)
					}
					n.Paused = true
					for _, d := range DownstreamBFS([]string{op.NodeID}, edges) {
						if dn, ok := nodes[d]; ok {
							dn.Paused = true
						}
					}
					pendingEvents = append(pendingEvents, struct {
						eventType string
						payload   any
					}{"SubgraphPaused", map[string]any{"node_id": op.NodeID}})
				}

			case model.OpResumeSubgraph:
				if op.All || op.NodeID == "" || op.NodeID == "all" {
					g.Paused = false
					pendingEvents = append(pendingEvents, struct {
						eventType string
						payload   any
					}{"GraphResumed", map[string]any{"paused": false}})
				} else {
					n, ok := nodes[op.NodeID]
					if !ok {
						return model.NewValidationError("RESUME_SUBGRAPH: node %q not found", op.NodeID)
					}
					n.Paused = false
					for _, d := range DownstreamBFS([]string{op.NodeID}, edges) {
						if dn, ok := nodes[d]; ok {
							dn.Paused = false
						}
					}
					pendingEvents = append(pendingEvents, struct {
						eventType string
						payload   any
					}{"SubgraphResumed", map[string]any{"node_id": op.NodeID}})
				}

			case model.OpForceInvalidate:
				n, ok := nodes[op.NodeID]
				if !ok {
					return model.NewValidationError("FORCE_INVALIDATE: node %q not found", op.NodeID)
				}
				if err := reconcileActive(op.NodeID, req.OnActive); err != nil {
					return err
				}
				n.LastVerifiedInHash = ""
				n.LastError = nil
				directSpecChanged[op.NodeID] = true
				invalidateSeeds[op.NodeID] = true
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"NodeForceInvalidated", map[string]any{"node_id": op.NodeID, "reason": op.Reason}})

			case model.OpEscalateTier:
				n, ok := nodes[op.NodeID]
				if !ok {
					return model.NewValidationError("ESCALATE_TIER: node %q not found", op.NodeID)
				}
				nextTier := op.TargetTier
				if nextTier == "" {
					nextTier = n.EffectiveMinTier.Escalate()
				}
				if !nextTier.Valid() {
					return model.NewValidationError("invalid target_tier %q", nextTier)
				}
				n.EffectiveMinTier = nextTier
				if n.State == model.StateFailed || n.State == model.StateNeedsReplan {
					n.State = model.StateReady
					n.ReadySince = now
				}
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"NodeTierEscalated", map[string]any{"node_id": op.NodeID, "effective_min_tier": nextTier}})

			case model.OpApproveGate:
				n, ok := nodes[op.NodeID]
				if !ok {
					return model.NewValidationError("APPROVE_GATE: node %q not found", op.NodeID)
				}
				if n.State != model.StateAwaitingHuman {
					return model.NewValidationError("APPROVE_GATE: node %q is in state %s (expected AWAITING_HUMAN)", op.NodeID, n.State)
				}
				n.State = model.StateDone
				n.LastError = nil
				if digest, dErr := ComputeInputDigestTx(ctx, tx, n, edges); dErr == nil {
					n.LastVerifiedInHash = digest
				}
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"HumanGateApproved", map[string]any{"node_id": op.NodeID, "actor_id": actorID}})

			case model.OpRejectGate:
				n, ok := nodes[op.NodeID]
				if !ok {
					return model.NewValidationError("REJECT_GATE: node %q not found", op.NodeID)
				}
				if n.State != model.StateAwaitingHuman {
					return model.NewValidationError("REJECT_GATE: node %q is in state %s (expected AWAITING_HUMAN)", op.NodeID, n.State)
				}
				n.State = model.StateReady
				n.ReadySince = now
				n.LastError = &model.FailureReport{
					Class:     model.FailureGateFailed,
					Reason:    "human_gate_rejected",
					Detail:    op.Reason,
					Timestamp: now,
				}
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"HumanGateRejected", map[string]any{"node_id": op.NodeID, "reason": op.Reason}})

			case model.OpCancelNode:
				n, ok := nodes[op.NodeID]
				if !ok {
					return model.NewValidationError("CANCEL_NODE: node %q not found", op.NodeID)
				}
				if err := reconcileActive(op.NodeID, model.OnActivePreempt); err != nil {
					return err
				}
				n.State = model.StateCancelled
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"NodeCancelled", map[string]any{"node_id": op.NodeID}})

			case model.OpEditGraph:
				if strings.TrimSpace(op.Title) != "" {
					g.Title = strings.TrimSpace(op.Title)
				}
				if op.ClearBudget {
					g.BudgetUSD = nil
				} else if op.BudgetUSD != nil {
					if *op.BudgetUSD < 0 {
						return model.NewValidationError("budget_usd must be >= 0")
					}
					v := *op.BudgetUSD
					g.BudgetUSD = &v
				}
				pendingEvents = append(pendingEvents, struct {
					eventType string
					payload   any
				}{"GraphUpdated", map[string]any{"title": g.Title, "budget_usd": g.BudgetUSD}})

			default:
				return model.NewValidationError("unknown mutation op %q", op.Op)
			}
		}

		// 3. Pre-Commit Validators
		if err := ValidateEdges(nodes, edges); err != nil {
			return err
		}
		topo, err := TopoSort(nodes, edges)
		if err != nil {
			return err
		}
		warnings, err := CheckWriteScopeOverlaps(nodes, topo, edges, req.StrictScopes)
		if err != nil {
			return err
		}

		// 4. STALE Downstream Propagation & State Re-evaluation
		if len(invalidateSeeds) > 0 {
			seeds := make([]string, 0, len(invalidateSeeds))
			for id := range invalidateSeeds {
				seeds = append(seeds, id)
			}
			// Mark directly changed/invalidated nodes if not draining
			for id := range directSpecChanged {
				n := nodes[id]
				if n == nil || n.Draining {
					continue
				}
				if n.State == model.StateDone || n.State == model.StateVerifying || n.State == model.StateAwaitingHuman ||
					n.State == model.StateLeased || n.State == model.StateRunning || n.State == model.StateFailed || n.State == model.StateNeedsReplan {
					n.State = model.StateStale
					staledSet[id] = true
				}
			}
			// BFS downstream from all seeds
			descendants := DownstreamBFS(seeds, edges)
			for _, dID := range descendants {
				dn, ok := nodes[dID]
				if !ok {
					continue
				}
				if dn.State.IsActive() {
					if err := reconcileActive(dID, req.OnActive); err != nil {
						return err
					}
					if dn.Draining {
						continue
					}
					dn.State = model.StateStale
					staledSet[dID] = true
				} else if dn.State == model.StateDone || dn.State == model.StateAwaitingHuman || dn.State == model.StateReady {
					dn.State = model.StateStale
					staledSet[dID] = true
				}
			}
		}

		// Re-evaluate DRAFT/BLOCKED/STALE states based on upstream completion
		parentsOf := make(map[string][]string)
		for _, ed := range edges {
			parentsOf[ed.ToNode] = append(parentsOf[ed.ToNode], ed.FromNode)
		}
		for _, id := range topo {
			n := nodes[id]
			if n.State == model.StateCancelled || n.State.IsActive() || n.State == model.StateAwaitingHuman || n.State == model.StateDone {
				continue
			}
			allDone := true
			for _, pID := range parentsOf[id] {
				pn := nodes[pID]
				if pn == nil || pn.State != model.StateDone {
					allDone = false
					break
				}
			}
			switch n.State {
			case model.StateDraft, model.StateBlocked:
				if allDone {
					n.State = model.StateReady
					if n.ReadySince == 0 {
						n.ReadySince = now
					}
				} else {
					n.State = model.StateBlocked
				}
			case model.StateReady:
				if !allDone {
					n.State = model.StateBlocked
				}
			case model.StateStale:
				if directSpecChanged[id] && allDone {
					// Directly edited/invalidated node with satisfied upstreams is immediately READY to re-run
					n.State = model.StateReady
					n.ReadySince = now
				}
			}
		}

		// 5. Recompute Critical Path Weights
		RecomputeCriticalPaths(nodes, topo, edges)

		// 6. Persist Changes, Bump Version, Append Events
		g.Version++
		g.UpdatedAt = now
		if err := tx.UpdateGraph(ctx, *g); err != nil {
			return err
		}

		for id := range deletedNodes {
			if err := tx.DeleteNodeEdges(ctx, graphID, id); err != nil {
				return err
			}
			if err := tx.DeleteNode(ctx, graphID, id); err != nil {
				return err
			}
		}
		// Sync edges cleanly: remove old edges not in new set, upsert new edges
		newEdgeMap := make(map[model.Edge]bool, len(edges))
		for _, ed := range edges {
			newEdgeMap[ed] = true
		}
		for _, oldEd := range edgeList {
			if !newEdgeMap[oldEd] {
				if err := tx.DeleteEdge(ctx, oldEd); err != nil {
					return err
				}
			}
		}
		for _, ed := range edges {
			if err := tx.UpsertEdge(ctx, ed); err != nil {
				return err
			}
		}
		for _, id := range topo {
			if err := tx.UpsertNode(ctx, *nodes[id]); err != nil {
				return err
			}
		}
		for _, l := range modifiedLeases {
			if err := tx.UpdateLease(ctx, *l); err != nil {
				return err
			}
		}

		for _, pe := range pendingEvents {
			ev, err := appendEvent(ctx, tx, graphID, g.Version, pe.eventType, actorID, pe.payload)
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
		}

		staledList := sortedKeys(staledSet)
		for _, sid := range staledList {
			ev, err := appendEvent(ctx, tx, graphID, g.Version, "NodeStaled", actorID, map[string]any{
				"node_id": sid,
				"state":   nodes[sid].State,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
		}

		// Emit NodeReady for any nodes newly transitioned to READY
		for _, id := range topo {
			n := nodes[id]
			prev, existed := origNodes[id]
			if n.State == model.StateReady && (!existed || prev.State != model.StateReady) {
				ev, err := appendEvent(ctx, tx, graphID, g.Version, "NodeReady", actorID, map[string]any{
					"node_id": id,
					"kind":    n.Kind,
					"tier":    n.EffectiveMinTier,
				})
				if err != nil {
					return err
				}
				emitted = append(emitted, ev)
			}
		}

		if err := captureGraphVersionTx(ctx, tx, graphID, actorID, summarizeMutationOps(req.Operations)); err != nil {
			return err
		}

		result = model.MutateResult{
			GraphID:        graphID,
			NewVersion:     g.Version,
			EventsEmitted:  len(emitted),
			Warnings:       warnings,
			StaledNodes:    staledList,
			PreemptedNodes: sortedKeys(preemptedSet),
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	e.EmitEvents(emitted)
	_ = e.ReconcileGraph(ctx, graphID)
	return &result, nil
}

// ReconcileGraph advances all graph nodes that can transition automatically without a worker:
// 1. Unlocks BLOCKED -> READY when all parents are DONE.
// 2. Checks STALE nodes whose parents are DONE for Early Cutoff (STALE -> DONE) and Fast Re-Verification.
// 3. Auto-executes READY `kind: merge` nodes (zero-token merge-tree + tests, falling back to READY on failure).
// 4. Auto-executes READY `kind: gate` nodes (deterministic checks -> AWAITING_HUMAN or DONE).
func (e *Engine) ReconcileGraph(ctx context.Context, graphID string) error {
	for iter := 0; iter < 64; iter++ {
		progressed, err := e.reconcilePass(ctx, graphID)
		if err != nil {
			return err
		}
		if !progressed {
			return nil
		}
	}
	return nil
}

func (e *Engine) reconcilePass(ctx context.Context, graphID string) (bool, error) {
	// Step A: Fast transactional pass for BLOCKED -> READY and Early Cutoff STALE -> DONE
	var emitted []model.Event
	var staleReverifyCandidate *model.Node
	var mergeCandidate *model.Node
	var gateCandidate *model.Node
	var graphObj model.Graph
	var allEdges []model.Edge
	var allNodes map[string]*model.Node

	progressed := false

	err := e.Store.WithTx(ctx, func(tx store.Tx) error {
		g, err := tx.GetGraph(ctx, graphID)
		if err != nil {
			return err
		}
		graphObj = *g
		nodeList, err := tx.ListNodes(ctx, graphID)
		if err != nil {
			return err
		}
		edgeList, err := tx.ListEdges(ctx, graphID)
		if err != nil {
			return err
		}
		allEdges = edgeList

		nodes := make(map[string]*model.Node, len(nodeList))
		for i := range nodeList {
			cp := nodeList[i]
			nodes[cp.NodeID] = &cp
		}
		allNodes = nodes

		topo, err := TopoSort(nodes, edgeList)
		if err != nil {
			return err
		}
		parentsOf := make(map[string][]string)
		for _, ed := range edgeList {
			parentsOf[ed.ToNode] = append(parentsOf[ed.ToNode], ed.FromNode)
		}

		now := time.Now().Unix()

		for _, id := range topo {
			n := nodes[id]
			if n.Paused || g.Paused {
				continue
			}
			allParentsDone := true
			for _, pid := range parentsOf[id] {
				if pn, ok := nodes[pid]; !ok || pn.State != model.StateDone {
					allParentsDone = false
					break
				}
			}
			if !allParentsDone {
				continue
			}

			switch n.State {
			case model.StateBlocked, model.StateDraft:
				n.State = model.StateReady
				n.ReadySince = now
				if err := tx.UpsertNode(ctx, *n); err != nil {
					return err
				}
				ev, err := appendEvent(ctx, tx, graphID, g.Version, "NodeReady", "engine", map[string]any{
					"node_id": n.NodeID, "kind": n.Kind, "tier": n.EffectiveMinTier,
				})
				if err != nil {
					return err
				}
				emitted = append(emitted, ev)
				progressed = true

			case model.StateStale:
				digest, err := ComputeInputDigestTx(ctx, tx, n, edgeList)
				if err != nil {
					return err
				}
				// Early Cutoff: 0 tokens spent!
				if n.LastVerifiedInHash != "" && digest == n.LastVerifiedInHash {
					n.State = model.StateDone
					if err := tx.UpsertNode(ctx, *n); err != nil {
						return err
					}
					ev, err := appendEvent(ctx, tx, graphID, g.Version, "EarlyCutoffHit", "engine", map[string]any{
						"node_id":      n.NodeID,
						"input_digest": digest,
					})
					if err != nil {
						return err
					}
					emitted = append(emitted, ev)
					progressed = true
					continue
				}
				// Fast re-verification candidate (run outside DB lock if eligible)
				if n.Contract.Execution.ReverifyBeforeRerun && n.LastVerifiedInHash != "" &&
					(n.Contract.Verification.Semantic == nil || !n.Contract.Verification.Semantic.ForceOnStale) {
					if staleReverifyCandidate == nil {
						cp := *n
						staleReverifyCandidate = &cp
					}
					continue
				}
				// Otherwise transition STALE -> READY
				n.State = model.StateReady
				n.ReadySince = now
				if err := tx.UpsertNode(ctx, *n); err != nil {
					return err
				}
				ev, err := appendEvent(ctx, tx, graphID, g.Version, "NodeReady", "engine", map[string]any{
					"node_id": n.NodeID, "from": "STALE", "tier": n.EffectiveMinTier,
				})
				if err != nil {
					return err
				}
				emitted = append(emitted, ev)
				progressed = true

			case model.StateReady:
				if n.Kind == model.NodeKindMerge && n.LastError == nil && mergeCandidate == nil {
					cp := *n
					mergeCandidate = &cp
				} else if n.Kind == model.NodeKindGate && gateCandidate == nil {
					cp := *n
					gateCandidate = &cp
				}
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	e.EmitEvents(emitted)
	if progressed {
		return true, nil
	}

	// Step B: Execute outside-transaction fast re-verification for a STALE node
	if staleReverifyCandidate != nil {
		if err := e.runFastReverify(ctx, graphObj, staleReverifyCandidate, allEdges); err != nil {
			return false, err
		}
		return true, nil
	}

	// Step C: Execute zero-token merge fast-path for a READY `kind: merge` node
	if mergeCandidate != nil {
		if err := e.runZeroTokenMerge(ctx, graphObj, mergeCandidate, allNodes, allEdges); err != nil {
			return false, err
		}
		return true, nil
	}

	// Step D: Execute READY `kind: gate` barrier node
	if gateCandidate != nil {
		if err := e.runGateBarrier(ctx, graphObj, gateCandidate, allEdges); err != nil {
			return false, err
		}
		return true, nil
	}

	return false, nil
}

// runFastReverify implements Section 3.2 step 3 (reverify_before_rerun: true).
func (e *Engine) runFastReverify(ctx context.Context, g model.Graph, n *model.Node, edges []model.Edge) error {
	var priorArts map[string]model.Artifact
	var parentCommits []string
	var newDigest string

	err := e.Store.WithRead(ctx, func(tx store.ReadTx) error {
		d, err := ComputeInputDigestTx(ctx, tx, n, edges)
		if err != nil {
			return err
		}
		newDigest = d
		list, err := tx.ListNodeArtifacts(ctx, g.GraphID, n.NodeID)
		if err != nil {
			return err
		}
		priorArts = make(map[string]model.Artifact)
		for _, a := range list {
			if _, exists := priorArts[a.Name]; !exists {
				priorArts[a.Name] = a
			}
		}
		parentCommits, err = CollectParentCommitsTx(ctx, tx, g.GraphID, n.NodeID, edges)
		return err
	})
	if err != nil {
		return err
	}

	workDir := ""
	var tempWT string
	var changedFiles []string
	var reverifyCommit *gitws.CommitResult
	var reverifyFailureDiff string
	applyClean := true

	// For code nodes, test-apply prior commit onto the new upstream base via in-memory git merge-tree
	if n.Kind == model.NodeKindCode && g.RepoRoot != "" && e.GitWS != nil {
		var prevGitArt *model.Artifact
		for _, a := range priorArts {
			if a.ArtifactType == model.ArtifactTypeGitTree {
				cp := a
				prevGitArt = &cp
				break
			}
		}
		if prevGitArt != nil && prevGitArt.GitCommitSHA() != "" && prevGitArt.GitBaseSHA() != "" {
			baseRes, err := e.GitWS.ComputeBaseCommit(ctx, g.RepoRoot, g.GraphID, n.NodeID, g.BaseCommit, parentCommits)
			if err != nil || !baseRes.Clean {
				applyClean = false
				if baseRes != nil {
					reverifyFailureDiff = baseRes.ConflictOutput
				}
			} else {
				applyRes, err := e.GitWS.TestApplyChanges(ctx, g.RepoRoot, prevGitArt.GitBaseSHA(), prevGitArt.GitCommitSHA(), baseRes.CommitSHA)
				if err != nil || !applyRes.Clean {
					applyClean = false
					if applyRes != nil {
						reverifyFailureDiff = applyRes.ConflictOutput
					}
				} else {
					wt, err := e.GitWS.CreateTempWorktree(ctx, g.RepoRoot, e.DataDir, fmt.Sprintf("reverify-%s-%s", g.GraphID, n.NodeID), applyRes.CommitSHA)
					if err != nil {
						applyClean = false
						reverifyFailureDiff = err.Error()
					} else {
						tempWT = wt
						workDir = wt
						defer e.GitWS.RemoveWorktree(ctx, g.RepoRoot, tempWT)
						pinned, err := e.GitWS.PinCommit(ctx, g.RepoRoot, g.GraphID, n.NodeID, n.Attempt+1, baseRes.CommitSHA, applyRes.CommitSHA)
						if err == nil {
							reverifyCommit = pinned
							changedFiles = pinned.ChangedFiles
						}
					}
				}
			}
		}
	}

	var gateRes verify.RunResult
	if applyClean {
		gateRes = e.Verifier.Run(ctx, verify.RunInput{
			Contract:     n.Contract,
			WorkDir:      workDir,
			ChangedFiles: changedFiles,
			Artifacts:    priorArts,
			BlobStore:    e.BlobStore,
		})
	}

	now := time.Now().Unix()
	var emitted []model.Event
	err = e.Store.WithTx(ctx, func(tx store.Tx) error {
		cur, err := tx.GetNode(ctx, g.GraphID, n.NodeID)
		if err != nil {
			return err
		}
		if cur.State != model.StateStale {
			return nil
		}
		if applyClean && gateRes.Passed {
			cur.State = model.StateDone
			cur.LastVerifiedInHash = newDigest
			cur.LastError = nil
			if reverifyCommit != nil {
				cur.Attempt++
				for _, outSpec := range cur.Contract.Outputs {
					if outSpec.Type == model.ArtifactTypeGitTree {
						_ = tx.UpsertArtifact(ctx, model.Artifact{
							ArtifactID:   reverifyCommit.TreeSHA,
							GraphID:      g.GraphID,
							NodeID:       cur.NodeID,
							Attempt:      cur.Attempt,
							Name:         outSpec.Name,
							ArtifactType: model.ArtifactTypeGitTree,
							StorageURI:   "git://" + reverifyCommit.RefName,
							Meta: map[string]any{
								"commit_sha":    reverifyCommit.CommitSHA,
								"tree_sha":      reverifyCommit.TreeSHA,
								"base_sha":      reverifyCommit.BaseSHA,
								"changed_files": reverifyCommit.ChangedFiles,
							},
							CreatedAt: now,
						})
					}
				}
			}
			if err := tx.UpsertNode(ctx, *cur); err != nil {
				return err
			}
			ev, err := appendEvent(ctx, tx, g.GraphID, g.Version, "FastReverifyPassed", "engine", map[string]any{
				"node_id": cur.NodeID, "input_digest": newDigest,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
		} else {
			cur.State = model.StateReady
			cur.ReadySince = now
			cur.LastError = &model.FailureReport{
				Class:               model.FailureGateFailed,
				Reason:              "fast_reverify_failed",
				GateResults:         gateRes.Results,
				ReverifyFailureDiff: reverifyFailureDiff,
				Timestamp:           now,
			}
			if err := tx.UpsertNode(ctx, *cur); err != nil {
				return err
			}
			ev, err := appendEvent(ctx, tx, g.GraphID, g.Version, "NodeReady", "engine", map[string]any{
				"node_id": cur.NodeID, "from": "STALE_REVERIFY_FAILED",
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
		}
		return nil
	})
	e.EmitEvents(emitted)
	return err
}

// runZeroTokenMerge implements Section 4 step 4: in-memory git merge-tree + deterministic gates with 0 LLM tokens,
// falling back to READY for a coding agent only on conflict or test failure.
func (e *Engine) runZeroTokenMerge(ctx context.Context, g model.Graph, n *model.Node, _ map[string]*model.Node, edges []model.Edge) error {
	if g.RepoRoot == "" || e.GitWS == nil {
		// Non-git merge node: simply verify deterministic gates or leave READY
		return e.runGateBarrier(ctx, g, n, edges)
	}

	var parentCommits []string
	var inputDigest string
	err := e.Store.WithRead(ctx, func(tx store.ReadTx) error {
		var err error
		parentCommits, err = CollectParentCommitsTx(ctx, tx, g.GraphID, n.NodeID, edges)
		if err != nil {
			return err
		}
		inputDigest, err = ComputeInputDigestTx(ctx, tx, n, edges)
		return err
	})
	if err != nil {
		return err
	}

	mergeRes, err := e.GitWS.ComputeBaseCommit(ctx, g.RepoRoot, g.GraphID, n.NodeID, g.BaseCommit, parentCommits)
	if err != nil {
		return err
	}

	now := time.Now().Unix()
	var emitted []model.Event

	if !mergeRes.Clean {
		// Conflict fallback: keep READY with LastError + MergeConflictDetected so an agent can claim it in a conflict worktree
		err := e.Store.WithTx(ctx, func(tx store.Tx) error {
			cur, err := tx.GetNode(ctx, g.GraphID, n.NodeID)
			if err != nil {
				return err
			}
			if cur.State != model.StateReady {
				return nil
			}
			cur.LastError = &model.FailureReport{
				Class:         model.FailureGateFailed,
				Reason:        "merge_conflict",
				Detail:        mergeRes.ConflictOutput,
				ConflictFiles: mergeRes.ConflictFiles,
				Timestamp:     now,
			}
			if err := tx.UpsertNode(ctx, *cur); err != nil {
				return err
			}
			ev, err := appendEvent(ctx, tx, g.GraphID, g.Version, "MergeConflictDetected", "engine", map[string]any{
				"node_id":        cur.NodeID,
				"conflict_files": mergeRes.ConflictFiles,
				"fallback":       "agent_worktree",
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
			return nil
		})
		e.EmitEvents(emitted)
		return err
	}

	// Clean in-memory merge! Run deterministic gates in a temporary worktree
	tempWT, err := e.GitWS.CreateTempWorktree(ctx, g.RepoRoot, e.DataDir, fmt.Sprintf("merge-%s-%s", g.GraphID, n.NodeID), mergeRes.CommitSHA)
	if err != nil {
		return err
	}
	defer e.GitWS.RemoveWorktree(ctx, g.RepoRoot, tempWT)

	pinned, err := e.GitWS.PinCommit(ctx, g.RepoRoot, g.GraphID, n.NodeID, n.Attempt+1, g.BaseCommit, mergeRes.CommitSHA)
	if err != nil {
		return err
	}

	// Build candidate output artifacts for verification
	arts := make(map[string]model.Artifact)
	outName := "merged_tree"
	for _, outSpec := range n.Contract.Outputs {
		if outSpec.Type == model.ArtifactTypeGitTree {
			outName = outSpec.Name
			break
		}
	}
	gitArt := model.Artifact{
		ArtifactID:   pinned.TreeSHA,
		GraphID:      g.GraphID,
		NodeID:       n.NodeID,
		Attempt:      n.Attempt + 1,
		Name:         outName,
		ArtifactType: model.ArtifactTypeGitTree,
		StorageURI:   "git://" + pinned.RefName,
		Meta: map[string]any{
			"commit_sha":    pinned.CommitSHA,
			"tree_sha":      pinned.TreeSHA,
			"base_sha":      pinned.BaseSHA,
			"changed_files": pinned.ChangedFiles,
			"zero_token":    true,
		},
		CreatedAt: now,
	}
	arts[outName] = gitArt

	gateRes := e.Verifier.Run(ctx, verify.RunInput{
		Contract:     n.Contract,
		WorkDir:      tempWT,
		ChangedFiles: pinned.ChangedFiles,
		Artifacts:    arts,
		BlobStore:    e.BlobStore,
	})

	if !gateRes.Passed {
		// Integration tests failed -> fallback to agent lease in worktree
		err := e.Store.WithTx(ctx, func(tx store.Tx) error {
			cur, err := tx.GetNode(ctx, g.GraphID, n.NodeID)
			if err != nil {
				return err
			}
			if cur.State != model.StateReady {
				return nil
			}
			cur.LastError = &model.FailureReport{
				Class:       model.FailureGateFailed,
				Reason:      "merge_gate_failed",
				GateResults: gateRes.Results,
				Timestamp:   now,
			}
			if err := tx.UpsertNode(ctx, *cur); err != nil {
				return err
			}
			ev, err := appendEvent(ctx, tx, g.GraphID, g.Version, "MergeFastPathFailed", "engine", map[string]any{
				"node_id": cur.NodeID, "gate_results": gateRes.Results,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
			return nil
		})
		e.EmitEvents(emitted)
		return err
	}

	// Clean and green -> update refs/heads/dag-out/<graph> and complete with 0 LLM tokens!
	outRef, _ := e.GitWS.UpdateOutputRef(ctx, g.RepoRoot, g.GraphID, pinned.CommitSHA)

	err = e.Store.WithTx(ctx, func(tx store.Tx) error {
		cur, err := tx.GetNode(ctx, g.GraphID, n.NodeID)
		if err != nil {
			return err
		}
		if cur.State != model.StateReady {
			return nil
		}
		cur.Attempt++
		cur.LastError = nil
		if err := tx.UpsertArtifact(ctx, gitArt); err != nil {
			return err
		}
		if cur.Contract.Verification.HumanGate != nil && cur.Contract.Verification.HumanGate.Required {
			cur.State = model.StateAwaitingHuman
		} else {
			cur.State = model.StateDone
			cur.LastVerifiedInHash = inputDigest
		}
		if err := tx.UpsertNode(ctx, *cur); err != nil {
			return err
		}
		ev, err := appendEvent(ctx, tx, g.GraphID, g.Version, "ZeroTokenMergeSucceeded", "engine", map[string]any{
			"node_id":    cur.NodeID,
			"commit_sha": pinned.CommitSHA,
			"tree_sha":   pinned.TreeSHA,
			"output_ref": outRef,
			"state":      cur.State,
		})
		if err != nil {
			return err
		}
		emitted = append(emitted, ev)
		return nil
	})
	e.EmitEvents(emitted)
	return err
}

// runGateBarrier auto-executes READY `kind: gate` nodes (deterministic checks -> AWAITING_HUMAN or DONE).
func (e *Engine) runGateBarrier(ctx context.Context, g model.Graph, n *model.Node, edges []model.Edge) error {
	var inputDigest string
	var parentCommits []string
	err := e.Store.WithRead(ctx, func(tx store.ReadTx) error {
		var err error
		inputDigest, err = ComputeInputDigestTx(ctx, tx, n, edges)
		if err != nil {
			return err
		}
		parentCommits, err = CollectParentCommitsTx(ctx, tx, g.GraphID, n.NodeID, edges)
		return err
	})
	if err != nil {
		return err
	}

	workDir := g.RepoRoot
	if g.RepoRoot != "" && len(parentCommits) > 0 && e.GitWS != nil {
		if baseRes, err := e.GitWS.ComputeBaseCommit(ctx, g.RepoRoot, g.GraphID, n.NodeID, g.BaseCommit, parentCommits); err == nil && baseRes.Clean {
			if tempWT, err := e.GitWS.CreateTempWorktree(ctx, g.RepoRoot, e.DataDir, fmt.Sprintf("gate-%s-%s", g.GraphID, n.NodeID), baseRes.CommitSHA); err == nil {
				workDir = tempWT
				defer e.GitWS.RemoveWorktree(ctx, g.RepoRoot, tempWT)
			}
		}
	}

	gateRes := verify.RunResult{Passed: true}
	if len(n.Contract.Verification.Deterministic) > 0 {
		gateRes = e.Verifier.Run(ctx, verify.RunInput{
			Contract:  n.Contract,
			WorkDir:   workDir,
			BlobStore: e.BlobStore,
		})
	}

	now := time.Now().Unix()
	var emitted []model.Event
	err = e.Store.WithTx(ctx, func(tx store.Tx) error {
		cur, err := tx.GetNode(ctx, g.GraphID, n.NodeID)
		if err != nil {
			return err
		}
		if cur.State != model.StateReady {
			return nil
		}
		if !gateRes.Passed {
			cur.State = model.StateNeedsReplan
			cur.LastError = &model.FailureReport{
				Class:       model.FailureGateFailed,
				Reason:      "gate_barrier_failed",
				GateResults: gateRes.Results,
				Timestamp:   now,
			}
			if err := tx.UpsertNode(ctx, *cur); err != nil {
				return err
			}
			ev, err := appendEvent(ctx, tx, g.GraphID, g.Version, "GateFailed", "engine", map[string]any{
				"node_id": cur.NodeID, "gate_results": gateRes.Results,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
			return nil
		}

		if cur.Contract.Verification.HumanGate != nil && cur.Contract.Verification.HumanGate.Required {
			cur.State = model.StateAwaitingHuman
		} else {
			cur.State = model.StateDone
			cur.LastVerifiedInHash = inputDigest
		}
		if err := tx.UpsertNode(ctx, *cur); err != nil {
			return err
		}
		evType := "GatePassed"
		if cur.State == model.StateAwaitingHuman {
			evType = "NodeAwaitingHuman"
		}
		ev, err := appendEvent(ctx, tx, g.GraphID, g.Version, evType, "engine", map[string]any{
			"node_id": cur.NodeID, "state": cur.State,
		})
		if err != nil {
			return err
		}
		emitted = append(emitted, ev)
		return nil
	})
	e.EmitEvents(emitted)
	return err
}

// ComputeInputDigestTx computes InputDigest(N) = sha256(N.spec_hash + sorted (to_input, latest artifact hash)).
func ComputeInputDigestTx(ctx context.Context, tx store.ReadTx, n *model.Node, edges []model.Edge) (string, error) {
	var pairs []model.InputDigestPair
	for _, ed := range edges {
		if ed.ToNode == n.NodeID && ed.EdgeKind == model.EdgeKindData {
			art, err := tx.GetLatestArtifact(ctx, n.GraphID, ed.FromNode, ed.FromArtifact)
			if err != nil {
				return "", err
			}
			hash := ""
			if art != nil {
				hash = art.ArtifactID
			}
			pairs = append(pairs, model.InputDigestPair{
				ToInput:      ed.ToInput,
				ArtifactHash: hash,
			})
		}
	}
	return model.ComputeInputDigest(n.SpecHash, pairs), nil
}

// CollectParentCommitsTx collects commit SHAs from incoming git_tree artifacts (or parent nodes' latest git_tree).
func CollectParentCommitsTx(ctx context.Context, tx store.ReadTx, graphID, nodeID string, edges []model.Edge) ([]string, error) {
	var commits []string
	seen := make(map[string]bool)
	for _, ed := range edges {
		if ed.ToNode != nodeID {
			continue
		}
		if ed.EdgeKind == model.EdgeKindData {
			art, err := tx.GetLatestArtifact(ctx, graphID, ed.FromNode, ed.FromArtifact)
			if err != nil {
				return nil, err
			}
			if art != nil && art.ArtifactType == model.ArtifactTypeGitTree {
				if sha := art.GitCommitSHA(); sha != "" && !seen[sha] {
					seen[sha] = true
					commits = append(commits, sha)
				}
			}
		} else if ed.EdgeKind == model.EdgeKindOrder {
			// Also check if an ORDER parent produced a git_tree artifact
			arts, err := tx.ListNodeArtifacts(ctx, graphID, ed.FromNode)
			if err != nil {
				return nil, err
			}
			for _, a := range arts {
				if a.ArtifactType == model.ArtifactTypeGitTree {
					if sha := a.GitCommitSHA(); sha != "" && !seen[sha] {
						seen[sha] = true
						commits = append(commits, sha)
					}
					break
				}
			}
		}
	}
	return commits, nil
}

// PropagateStaleFromNodeTx marks DONE/VERIFYING/AWAITING_HUMAN descendants of nodeID as STALE when a node emits a new output hash.
func PropagateStaleFromNodeTx(ctx context.Context, tx store.Tx, g *model.Graph, nodeID, actorID string) ([]model.Event, error) {
	nodeList, err := tx.ListNodes(ctx, g.GraphID)
	if err != nil {
		return nil, err
	}
	edges, err := tx.ListEdges(ctx, g.GraphID)
	if err != nil {
		return nil, err
	}
	nodes := make(map[string]*model.Node, len(nodeList))
	for i := range nodeList {
		cp := nodeList[i]
		nodes[cp.NodeID] = &cp
	}

	var emitted []model.Event
	descendants := DownstreamBFS([]string{nodeID}, edges)
	for _, dID := range descendants {
		dn, ok := nodes[dID]
		if !ok {
			continue
		}
		if dn.State == model.StateDone || dn.State == model.StateVerifying || dn.State == model.StateAwaitingHuman {
			dn.State = model.StateStale
			if err := tx.UpsertNode(ctx, *dn); err != nil {
				return nil, err
			}
			ev, err := appendEvent(ctx, tx, g.GraphID, g.Version, "NodeStaled", actorID, map[string]any{
				"node_id": dID,
				"cause":   nodeID,
			})
			if err != nil {
				return nil, err
			}
			emitted = append(emitted, ev)
		}
	}
	return emitted, nil
}

func appendEvent(ctx context.Context, tx store.Tx, graphID string, version int64, eventType, actorID string, payload any) (model.Event, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return model.Event{}, err
	}
	ev := model.Event{
		GraphID:      graphID,
		GraphVersion: version,
		EventType:    eventType,
		ActorID:      actorID,
		Payload:      b,
		CreatedAt:    time.Now().Unix(),
	}
	seq, err := tx.AppendEvent(ctx, ev)
	if err != nil {
		return model.Event{}, err
	}
	ev.Seq = seq
	return ev, nil
}

func splitTargetSpec(spec, fallbackPort string) (nodeID, port string) {
	if idx := strings.IndexByte(spec, ':'); idx >= 0 {
		return spec[:idx], spec[idx+1:]
	}
	return spec, fallbackPort
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ListNodeOutputs returns all attached agent outputs for a node ordered newest-first.
func (e *Engine) ListNodeOutputs(ctx context.Context, graphID, nodeID string) ([]model.NodeOutput, error) {
	var out []model.NodeOutput
	err := e.Store.WithRead(ctx, func(tx store.ReadTx) error {
		if _, err := tx.GetNode(ctx, graphID, nodeID); err != nil {
			return err
		}
		var err error
		out, err = tx.ListNodeOutputs(ctx, graphID, nodeID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// AttachNodeOutput stores or links a full agent output / transcript to a node attempt.
// Attached outputs are strictly isolated for human/operator inspection and never forwarded downstream.
func (e *Engine) AttachNodeOutput(ctx context.Context, graphID, nodeID string, attempt int, role model.LeaseRole, workerID, summary string, data []byte, artifactHash string) (*model.NodeOutput, error) {
	if role == "" {
		role = model.LeaseRoleExecutor
	}
	if role != model.LeaseRoleExecutor && role != model.LeaseRoleVerifier {
		return nil, model.NewValidationError("invalid output role %q", role)
	}

	var hash string
	var byteSize int64
	if artifactHash != "" {
		raw, err := e.BlobStore.GetBytes(artifactHash)
		if err != nil {
			return nil, model.NewValidationError("invalid agent output artifact_hash %q: %v", artifactHash, err)
		}
		hash = artifactHash
		byteSize = int64(len(raw))
		if summary == "" {
			summary = SummarizeAgentOutput(string(raw))
		}
	} else {
		var err error
		hash, _, byteSize, err = e.BlobStore.PutBytes(data)
		if err != nil {
			return nil, fmt.Errorf("store node output blob: %w", err)
		}
		if summary == "" {
			summary = SummarizeAgentOutput(string(data))
		}
	}

	now := time.Now().Unix()
	var saved model.NodeOutput
	var emitted []model.Event

	err := e.Store.WithTx(ctx, func(tx store.Tx) error {
		g, err := tx.GetGraph(ctx, graphID)
		if err != nil {
			return err
		}
		n, err := tx.GetNode(ctx, graphID, nodeID)
		if err != nil {
			return err
		}
		att := attempt
		if att <= 0 {
			att = n.Attempt
		}
		saved = model.NodeOutput{
			GraphID:    graphID,
			NodeID:     nodeID,
			Attempt:    att,
			Role:       role,
			WorkerID:   workerID,
			ArtifactID: hash,
			ByteSize:   byteSize,
			Summary:    summary,
			CreatedAt:  now,
		}
		if err := tx.UpsertNodeOutput(ctx, saved); err != nil {
			return err
		}
		// Re-read to capture stable output_id on upsert
		if list, err := tx.ListNodeOutputs(ctx, graphID, nodeID); err == nil {
			for _, item := range list {
				if item.Attempt == saved.Attempt && item.Role == saved.Role {
					saved = item
					break
				}
			}
		}
		actor := workerID
		if actor == "" {
			actor = "operator"
		}
		ev, err := appendEvent(ctx, tx, g.GraphID, g.Version, "NodeOutputAttached", actor, map[string]any{
			"node_id":     nodeID,
			"attempt":     saved.Attempt,
			"role":        saved.Role,
			"worker_id":   saved.WorkerID,
			"artifact_id": saved.ArtifactID,
			"byte_size":   saved.ByteSize,
		})
		if err != nil {
			return err
		}
		emitted = append(emitted, ev)
		return nil
	})
	if err != nil {
		return nil, err
	}
	e.EmitEvents(emitted)
	return &saved, nil
}

// AppendNodeLogOutput appends a streaming log chunk to the current attempt's content-addressed node_output blob.
func (e *Engine) AppendNodeLogOutput(ctx context.Context, graphID, nodeID, leaseID, stream, text string, ts int64) (*model.NodeOutput, error) {
	if text == "" {
		return nil, nil
	}
	if ts == 0 {
		ts = time.Now().Unix()
	}

	var attempt int
	role := model.LeaseRoleExecutor
	var workerID string
	var existingHash string
	var existingSummary string

	err := e.Store.WithRead(ctx, func(tx store.ReadTx) error {
		n, err := tx.GetNode(ctx, graphID, nodeID)
		if err != nil {
			return err
		}
		attempt = n.Attempt
		if leaseID != "" {
			if l, err := tx.GetLease(ctx, leaseID); err == nil && l != nil {
				role = l.Role
				workerID = l.WorkerID
			}
		} else {
			if leases, err := tx.ListNodeLeases(ctx, graphID, nodeID); err == nil {
				for _, l := range leases {
					if l.Status == model.LeaseStatusActive {
						role = l.Role
						workerID = l.WorkerID
						break
					}
				}
			}
		}
		if outs, err := tx.ListNodeOutputs(ctx, graphID, nodeID); err == nil {
			for _, o := range outs {
				if o.Attempt == attempt && o.Role == role {
					existingHash = o.ArtifactID
					existingSummary = o.Summary
					if workerID == "" {
						workerID = o.WorkerID
					}
					break
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var buf strings.Builder
	if existingHash != "" {
		if prevBytes, err := e.BlobStore.GetBytes(existingHash); err == nil && len(prevBytes) > 0 {
			buf.Write(prevBytes)
			if prevBytes[len(prevBytes)-1] != '\n' {
				buf.WriteByte('\n')
			}
		}
	}
	if stream != "" {
		buf.WriteString("[")
		buf.WriteString(stream)
		buf.WriteString("] ")
	}
	buf.WriteString(text)
	if !strings.HasSuffix(text, "\n") {
		buf.WriteByte('\n')
	}

	combined := []byte(buf.String())
	hash, _, byteSize, err := e.BlobStore.PutBytes(combined)
	if err != nil {
		return nil, fmt.Errorf("store streamed log blob: %w", err)
	}
	summary := existingSummary
	if summary == "" {
		summary = SummarizeAgentOutput(string(combined))
	}

	var saved model.NodeOutput
	err = e.Store.WithTx(ctx, func(tx store.Tx) error {
		saved = model.NodeOutput{
			GraphID:    graphID,
			NodeID:     nodeID,
			Attempt:    attempt,
			Role:       role,
			WorkerID:   workerID,
			ArtifactID: hash,
			ByteSize:   byteSize,
			Summary:    summary,
			CreatedAt:  ts,
		}
		if err := tx.UpsertNodeOutput(ctx, saved); err != nil {
			return err
		}
		if list, err := tx.ListNodeOutputs(ctx, graphID, nodeID); err == nil {
			for _, item := range list {
				if item.Attempt == saved.Attempt && item.Role == saved.Role {
					saved = item
					break
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &saved, nil
}

// SummarizeAgentOutput produces a concise single-line summary from an agent transcript.
func SummarizeAgentOutput(text string) string {
	for _, line := range strings.Split(text, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		runes := []rune(trimmed)
		if len(runes) > 160 {
			return string(runes[:157]) + "..."
		}
		return trimmed
	}
	return ""
}
