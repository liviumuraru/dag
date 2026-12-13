package engine_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
)

func newTestEnv(t *testing.T) (*engine.Engine, *router.Router, string) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(dir, "dag.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	blobs, err := artifacts.NewStore(dir)
	if err != nil {
		t.Fatalf("open blobs: %v", err)
	}
	eng := engine.New(st, blobs, gitws.NewManager(), verify.NewRunner(), dir)
	rtr := router.New(eng)
	return eng, rtr, dir
}

func TestCycleRejectionProperty(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for trial := 0; trial < 30; trial++ {
		n := 5 + rng.Intn(8)
		nodes := make(map[string]*model.Node, n)
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("n%d", i)
			nodes[id] = &model.Node{NodeID: id}
		}
		var edges []model.Edge
		// Build a valid forward DAG (i -> j for i < j)
		for i := 0; i < n; i++ {
			for j := i + 1; j < n; j++ {
				if rng.Float64() < 0.35 {
					edges = append(edges, model.Edge{
						FromNode: fmt.Sprintf("n%d", i),
						ToNode:   fmt.Sprintf("n%d", j),
						EdgeKind: model.EdgeKindOrder,
					})
				}
			}
		}
		// Ensure chain 0 -> 1 -> ... -> n-1 so adding any back-edge creates a guaranteed cycle
		for i := 0; i < n-1; i++ {
			edges = append(edges, model.Edge{
				FromNode: fmt.Sprintf("n%d", i),
				ToNode:   fmt.Sprintf("n%d", i+1),
				EdgeKind: model.EdgeKindOrder,
			})
		}

		if _, err := engine.TopoSort(nodes, edges); err != nil {
			t.Fatalf("trial %d: expected acyclic DAG to sort cleanly, got: %v", trial, err)
		}

		// Inject a random back-edge (hi -> lo)
		lo := rng.Intn(n - 1)
		hi := lo + 1 + rng.Intn(n-1-lo)
		cyclic := append(edges, model.Edge{
			FromNode: fmt.Sprintf("n%d", hi),
			ToNode:   fmt.Sprintf("n%d", lo),
			EdgeKind: model.EdgeKindOrder,
		})
		if _, err := engine.TopoSort(nodes, cyclic); err == nil {
			t.Fatalf("trial %d: expected cycle n%d -> n%d to be rejected", trial, hi, lo)
		}
	}
}

func TestOCCConflictAndMissingEvents(t *testing.T) {
	ctx := context.Background()
	eng, _, _ := newTestEnv(t)

	plan := model.PlanSpec{
		Title: "OCC Test",
		Nodes: []model.Contract{
			{ID: "a", Kind: model.NodeKindGeneric, Goal: "step a"},
		},
	}
	res, err := eng.ApplyPlan(ctx, "g-occ", "", "orchestrator", plan)
	if err != nil {
		t.Fatalf("apply plan: %v", err)
	}
	if res.NewVersion != 1 {
		t.Fatalf("expected version 1, got %d", res.NewVersion)
	}

	// Mutate at version 1 -> succeeds, bumps to version 2
	m1, err := eng.Mutate(ctx, "g-occ", "human:ui", model.MutateRequest{
		ExpectedVersion: 1,
		Operations: []model.MutationOp{
			{Op: model.OpAddNode, Contract: &model.Contract{ID: "b", Kind: model.NodeKindGeneric, Goal: "step b"}},
		},
	})
	if err != nil {
		t.Fatalf("mutate v1: %v", err)
	}
	if m1.NewVersion != 2 {
		t.Fatalf("expected version 2, got %d", m1.NewVersion)
	}

	// Stale mutation at version 1 -> MUST fail with ConflictError containing current_version=2 and missing_events
	_, err = eng.Mutate(ctx, "g-occ", "orchestrator", model.MutateRequest{
		ExpectedVersion: 1,
		Operations: []model.MutationOp{
			{Op: model.OpAddNode, Contract: &model.Contract{ID: "c", Kind: model.NodeKindGeneric, Goal: "step c"}},
		},
	})
	var cErr *model.ConflictError
	if !errors.As(err, &cErr) {
		t.Fatalf("expected ConflictError, got %v", err)
	}
	if cErr.CurrentVersion != 2 || len(cErr.MissingEvents) == 0 {
		t.Fatalf("expected current_version=2 and missing_events, got version=%d events=%d", cErr.CurrentVersion, len(cErr.MissingEvents))
	}
}

func TestFencingTokenRejectionOnPreemptAndExpiry(t *testing.T) {
	ctx := context.Background()
	eng, rtr, _ := newTestEnv(t)

	plan := model.PlanSpec{
		Title: "Fencing Test",
		Nodes: []model.Contract{
			{
				ID:   "a",
				Kind: model.NodeKindGeneric,
				Goal: "produce data",
				Outputs: []model.OutputSpec{
					{Name: "out", Type: model.ArtifactTypeText},
				},
			},
		},
	}
	if _, err := eng.ApplyPlan(ctx, "g-fence", "", "orchestrator", plan); err != nil {
		t.Fatalf("apply plan: %v", err)
	}

	// Worker 1 claims node a
	claim1, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID:  "g-fence",
		WorkerID: "w1",
		Tier:     model.TierFast,
	})
	if err != nil {
		t.Fatalf("claim1: %v", err)
	}

	// Live mutation preempts running node a
	snap, _ := eng.GetSnapshot(ctx, "g-fence")
	mRes, err := eng.Mutate(ctx, "g-fence", "human:ui", model.MutateRequest{
		ExpectedVersion: snap.Graph.Version,
		OnActive:        model.OnActivePreempt,
		Operations: []model.MutationOp{
			{
				Op:     model.OpEditContract,
				NodeID: "a",
				Contract: &model.Contract{
					ID:   "a",
					Kind: model.NodeKindGeneric,
					Goal: "updated goal",
					Outputs: []model.OutputSpec{
						{Name: "out", Type: model.ArtifactTypeText},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("preempt mutate: %v", err)
	}
	if len(mRes.PreemptedNodes) != 1 || mRes.PreemptedNodes[0] != "a" {
		t.Fatalf("expected node a preempted, got %v", mRes.PreemptedNodes)
	}

	// Zombie worker 1 tries to heartbeat -> MUST fail with LeaseRevokedError
	if _, err := rtr.Heartbeat(ctx, claim1.Lease.LeaseID, claim1.Lease.FencingToken, 60); err == nil {
		t.Fatalf("expected heartbeat to fail after preemption")
	} else {
		var rev *model.LeaseRevokedError
		if !errors.As(err, &rev) {
			t.Fatalf("expected LeaseRevokedError, got %T: %v", err, err)
		}
	}

	// Zombie worker 1 tries to submit -> MUST fail with LeaseRevokedError
	_, err = rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:      claim1.Lease.LeaseID,
		FencingToken: claim1.Lease.FencingToken,
		Artifacts:    []router.SubmitArtifactSpec{{Name: "out", Type: model.ArtifactTypeText, Text: "stale"}},
	})
	var rev *model.LeaseRevokedError
	if !errors.As(err, &rev) {
		t.Fatalf("expected LeaseRevokedError on stale submit, got %T: %v", err, err)
	}
}

func TestStalePropagationAndEarlyCutoff(t *testing.T) {
	ctx := context.Background()
	eng, rtr, _ := newTestEnv(t)

	plan := model.PlanSpec{
		Title: "Early Cutoff Test",
		Nodes: []model.Contract{
			{
				ID:   "upstream",
				Kind: model.NodeKindGeneric,
				Goal: "emit stable output",
				Outputs: []model.OutputSpec{
					{Name: "spec", Type: model.ArtifactTypeText},
				},
			},
			{
				ID:   "downstream",
				Kind: model.NodeKindGeneric,
				Goal: "consume spec",
				Inputs: []model.InputSpec{
					{Name: "spec", FromNode: "upstream", Artifact: "spec", Type: model.ArtifactTypeText},
				},
				Outputs: []model.OutputSpec{
					{Name: "result", Type: model.ArtifactTypeText},
				},
			},
		},
	}
	if _, err := eng.ApplyPlan(ctx, "g-cutoff", "", "orchestrator", plan); err != nil {
		t.Fatalf("apply plan: %v", err)
	}

	// Run upstream -> emit "v1"
	c1, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-cutoff", WorkerID: "w1", Tier: model.TierFast})
	if err != nil {
		t.Fatalf("claim upstream: %v", err)
	}
	if _, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:      c1.Lease.LeaseID,
		FencingToken: c1.Lease.FencingToken,
		Artifacts:    []router.SubmitArtifactSpec{{Name: "spec", Type: model.ArtifactTypeText, Text: "stable-content"}},
	}); err != nil {
		t.Fatalf("submit upstream: %v", err)
	}

	// Run downstream -> emit "done-v1"
	c2, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-cutoff", WorkerID: "w1", Tier: model.TierFast})
	if err != nil || c2.NodeID != "downstream" {
		t.Fatalf("claim downstream: %v (node=%v)", err, c2)
	}
	if _, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:      c2.Lease.LeaseID,
		FencingToken: c2.Lease.FencingToken,
		Artifacts:    []router.SubmitArtifactSpec{{Name: "result", Type: model.ArtifactTypeText, Text: "downstream-out"}},
	}); err != nil {
		t.Fatalf("submit downstream: %v", err)
	}

	// Now edit upstream contract -> upstream becomes READY, downstream ripples to STALE
	snap, _ := eng.GetSnapshot(ctx, "g-cutoff")
	mRes, err := eng.Mutate(ctx, "g-cutoff", "human:ui", model.MutateRequest{
		ExpectedVersion: snap.Graph.Version,
		Operations: []model.MutationOp{
			{
				Op:     model.OpEditContract,
				NodeID: "upstream",
				Contract: &model.Contract{
					ID:   "upstream",
					Kind: model.NodeKindGeneric,
					Goal: "emit stable output (edited wording)",
					Outputs: []model.OutputSpec{
						{Name: "spec", Type: model.ArtifactTypeText},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("edit upstream: %v", err)
	}
	if len(mRes.StaledNodes) < 1 {
		t.Fatalf("expected downstream to be staled, got %v", mRes.StaledNodes)
	}

	snapAfterEdit, _ := eng.GetSnapshot(ctx, "g-cutoff")
	nodeByID := map[string]model.Node{}
	for _, n := range snapAfterEdit.Nodes {
		nodeByID[n.NodeID] = n
	}
	if nodeByID["downstream"].State != model.StateStale {
		t.Fatalf("expected downstream STALE, got %s", nodeByID["downstream"].State)
	}

	// Re-run upstream emitting the EXACT SAME content ("stable-content") -> Early Cutoff MUST flip downstream STALE -> DONE with 0 reruns!
	c3, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-cutoff", WorkerID: "w1", Tier: model.TierFast})
	if err != nil || c3.NodeID != "upstream" {
		t.Fatalf("reclaim upstream: %v", err)
	}
	if _, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:      c3.Lease.LeaseID,
		FencingToken: c3.Lease.FencingToken,
		Artifacts:    []router.SubmitArtifactSpec{{Name: "spec", Type: model.ArtifactTypeText, Text: "stable-content"}},
	}); err != nil {
		t.Fatalf("resubmit upstream: %v", err)
	}

	snapFinal, _ := eng.GetSnapshot(ctx, "g-cutoff")
	for _, n := range snapFinal.Nodes {
		nodeByID[n.NodeID] = n
	}
	if nodeByID["downstream"].State != model.StateDone {
		t.Fatalf("expected Early Cutoff to flip downstream STALE -> DONE, got %s", nodeByID["downstream"].State)
	}
	if nodeByID["downstream"].Attempt != 1 {
		t.Fatalf("expected downstream attempt count to stay 1 (0 tokens spent), got %d", nodeByID["downstream"].Attempt)
	}
}

func TestSplitAndMergeConvexity(t *testing.T) {
	ctx := context.Background()
	eng, _, _ := newTestEnv(t)

	// A -> X -> B: merging {A, B} without X violates convexity!
	plan := model.PlanSpec{
		Title: "Convexity Test",
		Nodes: []model.Contract{
			{ID: "A", Kind: model.NodeKindGeneric, Goal: "A"},
			{ID: "X", Kind: model.NodeKindGeneric, Goal: "X"},
			{ID: "B", Kind: model.NodeKindGeneric, Goal: "B"},
		},
		Edges: []model.EdgeSpec{
			{From: "A", To: "X", Kind: model.EdgeKindOrder},
			{From: "X", To: "B", Kind: model.EdgeKindOrder},
		},
	}
	if _, err := eng.ApplyPlan(ctx, "g-conv", "", "orchestrator", plan); err != nil {
		t.Fatalf("apply plan: %v", err)
	}
	snap, _ := eng.GetSnapshot(ctx, "g-conv")

	_, err := eng.Mutate(ctx, "g-conv", "orchestrator", model.MutateRequest{
		ExpectedVersion: snap.Graph.Version,
		Operations: []model.MutationOp{
			{
				Op:         model.OpMergeNodes,
				TargetIDs:  []string{"A", "B"},
				MergedNode: &model.Contract{ID: "AB", Kind: model.NodeKindGeneric, Goal: "merged"},
			},
		},
	})
	var vErr *model.ValidationError
	if !errors.As(err, &vErr) {
		t.Fatalf("expected convexity ValidationError, got %v", err)
	}

	// Split X into X1 -> X2
	_, err = eng.Mutate(ctx, "g-conv", "orchestrator", model.MutateRequest{
		ExpectedVersion: snap.Graph.Version,
		Operations: []model.MutationOp{
			{
				Op:     model.OpSplitNode,
				NodeID: "X",
				SubNodes: []model.Contract{
					{ID: "X1", Kind: model.NodeKindGeneric, Goal: "first half"},
					{ID: "X2", Kind: model.NodeKindGeneric, Goal: "second half"},
				},
				InternalEdges: []model.EdgeSpec{
					{From: "X1", To: "X2", Kind: model.EdgeKindOrder},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("split X failed: %v", err)
	}
	snap2, _ := eng.GetSnapshot(ctx, "g-conv")
	if len(snap2.Nodes) != 4 {
		t.Fatalf("expected 4 nodes after split (A, X1, X2, B), got %d", len(snap2.Nodes))
	}
}

func TestEditGraphAndTierSelection(t *testing.T) {
	ctx := context.Background()
	eng, _, _ := newTestEnv(t)

	plan := model.PlanSpec{
		Title: "Initial Title",
		Nodes: []model.Contract{
			{
				ID:        "n1",
				Kind:      model.NodeKindGeneric,
				Goal:      "do work",
				Execution: model.ExecutionSpec{MinTier: model.TierFrontier},
			},
		},
	}
	if _, err := eng.ApplyPlan(ctx, "g-edit", "", "orchestrator", plan); err != nil {
		t.Fatal(err)
	}
	snap, _ := eng.GetSnapshot(ctx, "g-edit")
	budget := 4.5
	if _, err := eng.Mutate(ctx, "g-edit", "human:ui", model.MutateRequest{
		ExpectedVersion: snap.Graph.Version,
		Operations: []model.MutationOp{
			{Op: model.OpEditGraph, Title: "Renamed Plan", BudgetUSD: &budget},
			{
				Op:         model.OpEditContract,
				NodeID:     "n1",
				TargetTier: model.TierFast,
				Contract: &model.Contract{
					ID:        "n1",
					Kind:      model.NodeKindGeneric,
					Goal:      "do work faster",
					Execution: model.ExecutionSpec{MinTier: model.TierFast},
				},
			},
		},
	}); err != nil {
		t.Fatalf("mutate edit graph & tier: %v", err)
	}

	snap2, _ := eng.GetSnapshot(ctx, "g-edit")
	if snap2.Graph.Title != "Renamed Plan" || snap2.Graph.BudgetUSD == nil || *snap2.Graph.BudgetUSD != 4.5 {
		t.Fatalf("expected updated title & budget, got %+v", snap2.Graph)
	}
	if snap2.Nodes[0].EffectiveMinTier != model.TierFast {
		t.Fatalf("expected effective_min_tier lowered to fast, got %s", snap2.Nodes[0].EffectiveMinTier)
	}
}

func TestVersionCaptureAndPreMutationRuntimePreservation(t *testing.T) {
	ctx := context.Background()
	eng, rtr, _ := newTestEnv(t)

	// 1. CreateGraph -> saves v1 ("Graph created")
	if _, err := eng.CreateGraph(ctx, "g-ver", "Initial Empty", "", "", nil); err != nil {
		t.Fatalf("CreateGraph: %v", err)
	}
	versions, err := eng.ListGraphVersions(ctx, "g-ver")
	if err != nil {
		t.Fatalf("ListGraphVersions after create: %v", err)
	}
	if len(versions) != 1 || versions[0].Version != 1 || !versions[0].IsCurrent || versions[0].Summary != "Graph created" {
		t.Fatalf("unexpected v1 summary after create: %+v", versions)
	}

	// 2. ApplyPlan on existing graph -> refreshes v1, saves v2 ("Plan applied")
	plan := model.PlanSpec{
		Title: "Versioned Plan",
		Nodes: []model.Contract{
			{
				ID:      "n1",
				Kind:    model.NodeKindGeneric,
				Goal:    "produce alpha",
				Outputs: []model.OutputSpec{{Name: "alpha", Type: model.ArtifactTypeText}},
			},
			{
				ID:   "n2",
				Kind: model.NodeKindGeneric,
				Goal: "consume alpha",
				Inputs: []model.InputSpec{
					{Name: "alpha", FromNode: "n1", Artifact: "alpha", Type: model.ArtifactTypeText},
				},
			},
		},
	}
	resPlan, err := eng.ApplyPlan(ctx, "g-ver", "", "orchestrator", plan)
	if err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}
	if resPlan.NewVersion != 2 {
		t.Fatalf("expected version 2 after ApplyPlan on existing graph, got %d", resPlan.NewVersion)
	}

	// 3. Accumulate runtime progress during v2: claim and complete n1
	claim1, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-ver", WorkerID: "w1", Tier: model.TierFast})
	if err != nil || claim1.NodeID != "n1" {
		t.Fatalf("claim n1: %v (resp=%+v)", err, claim1)
	}
	if _, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:      claim1.Lease.LeaseID,
		FencingToken: claim1.Lease.FencingToken,
		Artifacts:    []router.SubmitArtifactSpec{{Name: "alpha", Type: model.ArtifactTypeText, Text: "alpha-v2"}},
		CostUSD:      0.12,
	}); err != nil {
		t.Fatalf("submit n1: %v", err)
	}

	// 4. Mutate v2 -> v3: add n3 and edit n1 contract
	resMut, err := eng.Mutate(ctx, "g-ver", "human:ui", model.MutateRequest{
		ExpectedVersion: 2,
		Operations: []model.MutationOp{
			{
				Op:     model.OpEditContract,
				NodeID: "n1",
				Contract: &model.Contract{
					ID:      "n1",
					Kind:    model.NodeKindGeneric,
					Goal:    "produce alpha v3",
					Outputs: []model.OutputSpec{{Name: "alpha", Type: model.ArtifactTypeText}},
				},
			},
			{
				Op:       model.OpAddNode,
				Contract: &model.Contract{ID: "n3", Kind: model.NodeKindGeneric, Goal: "extra node"},
			},
		},
	})
	if err != nil {
		t.Fatalf("Mutate v2->v3: %v", err)
	}
	if resMut.NewVersion != 3 {
		t.Fatalf("expected version 3 after mutate, got %d", resMut.NewVersion)
	}

	// Verify ListGraphVersions returns v3 (current), v2, v1
	versions, err = eng.ListGraphVersions(ctx, "g-ver")
	if err != nil {
		t.Fatalf("ListGraphVersions: %v", err)
	}
	if len(versions) != 3 {
		t.Fatalf("expected 3 versions, got %d: %+v", len(versions), versions)
	}
	if versions[0].Version != 3 || !versions[0].IsCurrent || versions[0].NodeCount != 3 {
		t.Fatalf("unexpected v3 metadata: %+v", versions[0])
	}
	if !strings.Contains(versions[0].Summary, "EDIT_CONTRACT: n1") || !strings.Contains(versions[0].Summary, "ADD_NODE: n3") {
		t.Fatalf("expected mutation summary to describe ops, got %q", versions[0].Summary)
	}
	if versions[1].Version != 2 || versions[1].IsCurrent || versions[1].Summary != "Plan applied" || versions[1].NodeCount != 2 {
		t.Fatalf("unexpected v2 metadata: %+v", versions[1])
	}
	if versions[2].Version != 1 || versions[2].IsCurrent || versions[2].Summary != "Graph created" || versions[2].NodeCount != 0 {
		t.Fatalf("unexpected v1 metadata: %+v", versions[2])
	}

	// Verify historical v1 snapshot
	snap1, err := eng.GetVersionSnapshot(ctx, "g-ver", 1)
	if err != nil {
		t.Fatalf("GetVersionSnapshot(1): %v", err)
	}
	if snap1.Graph.Version != 1 || len(snap1.Nodes) != 0 || snap1.Graph.Title != "Initial Empty" {
		t.Fatalf("unexpected v1 snapshot: %+v", snap1)
	}

	// Verify historical v2 snapshot preserved pre-mutation runtime progress (n1 DONE, attempt=1, artifact present)
	snap2, err := eng.GetVersionSnapshot(ctx, "g-ver", 2)
	if err != nil {
		t.Fatalf("GetVersionSnapshot(2): %v", err)
	}
	if snap2.Graph.Version != 2 || len(snap2.Nodes) != 2 || len(snap2.Artifacts) == 0 {
		t.Fatalf("unexpected v2 snapshot: ver=%d nodes=%d arts=%d", snap2.Graph.Version, len(snap2.Nodes), len(snap2.Artifacts))
	}
	v2Nodes := make(map[string]model.Node)
	for _, n := range snap2.Nodes {
		v2Nodes[n.NodeID] = n
	}
	if v2Nodes["n1"].State != model.StateDone || v2Nodes["n1"].Attempt != 1 {
		t.Fatalf("expected v2 snapshot to preserve n1 DONE attempt=1, got state=%s attempt=%d", v2Nodes["n1"].State, v2Nodes["n1"].Attempt)
	}
	if v2Nodes["n2"].State != model.StateReady {
		t.Fatalf("expected v2 snapshot to preserve n2 READY, got state=%s", v2Nodes["n2"].State)
	}

	// Verify live v3 snapshot reflects subsequent live execution during v3
	claim3, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-ver", NodeID: "n3", WorkerID: "w2", Tier: model.TierFast})
	if err != nil {
		t.Fatalf("claim n3: %v", err)
	}
	snap3, err := eng.GetVersionSnapshot(ctx, "g-ver", 3)
	if err != nil {
		t.Fatalf("GetVersionSnapshot(3): %v", err)
	}
	if len(snap3.ActiveLeases) != 1 || snap3.ActiveLeases[0].LeaseID != claim3.Lease.LeaseID {
		t.Fatalf("expected GetVersionSnapshot(current) to return live active leases, got %+v", snap3.ActiveLeases)
	}

	// Invalid / missing versions
	if _, err := eng.GetVersionSnapshot(ctx, "g-ver", 0); err == nil {
		t.Fatalf("expected validation error for version 0")
	} else {
		var vErr *model.ValidationError
		if !errors.As(err, &vErr) {
			t.Fatalf("expected ValidationError for version 0, got %T: %v", err, err)
		}
	}
	if _, err := eng.GetVersionSnapshot(ctx, "g-ver", 99); err == nil {
		t.Fatalf("expected not found error for version 99")
	} else {
		var nf *model.NotFoundError
		if !errors.As(err, &nf) {
			t.Fatalf("expected NotFoundError for version 99, got %T: %v", err, err)
		}
	}
}

func TestListAndGetVersionLegacyBackfillFallback(t *testing.T) {
	ctx := context.Background()
	eng, _, _ := newTestEnv(t)

	// Simulate a pre-existing legacy graph inserted directly into SQLite with zero rows in graph_versions
	now := time.Now().Unix()
	err := eng.Store.WithTx(ctx, func(tx store.Tx) error {
		if err := tx.CreateGraph(ctx, model.Graph{
			GraphID:   "g-legacy",
			Title:     "Legacy Graph",
			Version:   2,
			CreatedAt: now - 100,
			UpdatedAt: now - 10,
		}); err != nil {
			return err
		}
		c1 := model.Contract{ID: "legacy-a", Kind: model.NodeKindGeneric, Goal: "a"}
		c1.Normalize()
		c2 := model.Contract{ID: "legacy-b", Kind: model.NodeKindGeneric, Goal: "b"}
		c2.Normalize()
		if err := tx.UpsertNode(ctx, model.Node{
			GraphID: "g-legacy", NodeID: "legacy-a", Kind: c1.Kind, State: model.StateReady,
			Contract: c1, SpecHash: model.SpecHash(c1), EffectiveMinTier: c1.Execution.MinTier,
		}); err != nil {
			return err
		}
		if err := tx.UpsertNode(ctx, model.Node{
			GraphID: "g-legacy", NodeID: "legacy-b", Kind: c2.Kind, State: model.StateBlocked,
			Contract: c2, SpecHash: model.SpecHash(c2), EffectiveMinTier: c2.Execution.MinTier,
		}); err != nil {
			return err
		}
		return tx.UpsertEdge(ctx, model.Edge{
			GraphID: "g-legacy", FromNode: "legacy-a", ToNode: "legacy-b", EdgeKind: model.EdgeKindOrder,
		})
	})
	if err != nil {
		t.Fatalf("seed legacy graph: %v", err)
	}

	// ListGraphVersions must synthesize current v2 from live state
	versions, err := eng.ListGraphVersions(ctx, "g-legacy")
	if err != nil {
		t.Fatalf("ListGraphVersions legacy: %v", err)
	}
	if len(versions) != 1 || versions[0].Version != 2 || !versions[0].IsCurrent || versions[0].NodeCount != 2 || versions[0].EdgeCount != 1 {
		t.Fatalf("unexpected legacy version backfill summary: %+v", versions)
	}

	// GetVersionSnapshot(2) must return live snapshot
	snap, err := eng.GetVersionSnapshot(ctx, "g-legacy", 2)
	if err != nil {
		t.Fatalf("GetVersionSnapshot legacy current: %v", err)
	}
	if snap.Graph.Title != "Legacy Graph" || len(snap.Nodes) != 2 || len(snap.Edges) != 1 {
		t.Fatalf("unexpected legacy snapshot: %+v", snap)
	}

	// GetVersionSnapshot(1) must return NotFoundError since v1 was never stored
	if _, err := eng.GetVersionSnapshot(ctx, "g-legacy", 1); err == nil {
		t.Fatalf("expected NotFoundError for unstored legacy v1")
	} else {
		var nf *model.NotFoundError
		if !errors.As(err, &nf) {
			t.Fatalf("expected NotFoundError, got %T: %v", err, err)
		}
	}

	// Mutating the legacy graph v2 -> v3 should backfill v2 into graph_versions and capture v3
	if _, err := eng.Mutate(ctx, "g-legacy", "operator", model.MutateRequest{
		ExpectedVersion: 2,
		Operations:      []model.MutationOp{{Op: model.OpEditGraph, Title: "Upgraded Legacy"}},
	}); err != nil {
		t.Fatalf("mutate legacy graph: %v", err)
	}
	versions, err = eng.ListGraphVersions(ctx, "g-legacy")
	if err != nil {
		t.Fatalf("ListGraphVersions after legacy mutate: %v", err)
	}
	if len(versions) != 2 || versions[0].Version != 3 || !versions[0].IsCurrent || versions[1].Version != 2 || versions[1].IsCurrent {
		t.Fatalf("expected [v3(current), v2] after mutating legacy graph, got %+v", versions)
	}
}

func TestRestoreGraphVersionOCCActiveLeasesAndImmutability(t *testing.T) {
	ctx := context.Background()
	eng, rtr, _ := newTestEnv(t)

	budget1 := 10.0
	plan := model.PlanSpec{
		Title:     "Release v1",
		BudgetUSD: &budget1,
		Nodes: []model.Contract{
			{
				ID:      "a",
				Kind:    model.NodeKindGeneric,
				Goal:    "step a",
				Outputs: []model.OutputSpec{{Name: "out", Type: model.ArtifactTypeText}},
			},
			{
				ID:   "b",
				Kind: model.NodeKindGeneric,
				Goal: "step b",
				Inputs: []model.InputSpec{
					{Name: "out", FromNode: "a", Artifact: "out", Type: model.ArtifactTypeText},
				},
			},
		},
	}
	if _, err := eng.ApplyPlan(ctx, "g-restore", "", "orchestrator", plan); err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}

	// During v1: complete a, and start running b so v1 captures b as RUNNING
	claimA, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-restore", WorkerID: "w1", Tier: model.TierFast})
	if err != nil || claimA.NodeID != "a" {
		t.Fatalf("claim a: %v", err)
	}
	if _, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:      claimA.Lease.LeaseID,
		FencingToken: claimA.Lease.FencingToken,
		Artifacts:    []router.SubmitArtifactSpec{{Name: "out", Type: model.ArtifactTypeText, Text: "ok"}},
		CostUSD:      0.50,
	}); err != nil {
		t.Fatalf("submit a: %v", err)
	}
	claimBv1, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-restore", WorkerID: "w1", Tier: model.TierFast})
	if err != nil || claimBv1.NodeID != "b" {
		t.Fatalf("claim b in v1: %v", err)
	}

	// Mutate v1 -> v2: rename graph, add node c, edit b (preempts claimBv1)
	budget2 := 25.0
	if _, err := eng.Mutate(ctx, "g-restore", "orchestrator", model.MutateRequest{
		ExpectedVersion: 1,
		OnActive:        model.OnActivePreempt,
		Operations: []model.MutationOp{
			{Op: model.OpEditGraph, Title: "Release v2", BudgetUSD: &budget2},
			{Op: model.OpAddNode, Contract: &model.Contract{ID: "c", Kind: model.NodeKindGeneric, Goal: "step c"}},
			{
				Op:     model.OpEditContract,
				NodeID: "b",
				Contract: &model.Contract{
					ID:   "b",
					Kind: model.NodeKindGeneric,
					Goal: "step b v2",
					Inputs: []model.InputSpec{
						{Name: "out", FromNode: "a", Artifact: "out", Type: model.ArtifactTypeText},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("Mutate v1->v2: %v", err)
	}

	// During v2: claim both b and c so active leases exist when restoring v1
	claimBv2, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-restore", NodeID: "b", WorkerID: "w2", Tier: model.TierFast})
	if err != nil {
		t.Fatalf("claim b in v2: %v", err)
	}
	claimCv2, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-restore", NodeID: "c", WorkerID: "w3", Tier: model.TierFast})
	if err != nil {
		t.Fatalf("claim c in v2: %v", err)
	}

	// 1. Strict OCC check: wrong expectedVersion (1 instead of 2) -> OCC_CONFLICT with missing_events
	_, err = eng.RestoreGraphVersion(ctx, "g-restore", 1, "human:ops", 1, model.OnActivePreempt)
	var cErr *model.ConflictError
	if !errors.As(err, &cErr) || cErr.Code != "OCC_CONFLICT" || cErr.CurrentVersion != 2 || len(cErr.MissingEvents) == 0 {
		t.Fatalf("expected OCC_CONFLICT with current_version=2 & missing_events, got %v (%+v)", err, cErr)
	}

	// 2. Active lease REJECT policy -> NODE_ACTIVE ConflictError
	_, err = eng.RestoreGraphVersion(ctx, "g-restore", 1, "human:ops", 2, model.OnActiveReject)
	cErr = nil
	if !errors.As(err, &cErr) || cErr.Code != "NODE_ACTIVE" || cErr.CurrentVersion != 2 {
		t.Fatalf("expected NODE_ACTIVE ConflictError on REJECT, got %v (%+v)", err, cErr)
	}

	// 3. Restore v1 with PREEMPT -> creates v3, preempts b & c, increments fencing tokens, leaves 0 active leases
	restoreRes, err := eng.RestoreGraphVersion(ctx, "g-restore", 1, "human:ops", 2, model.OnActivePreempt)
	if err != nil {
		t.Fatalf("RestoreGraphVersion v1: %v", err)
	}
	if restoreRes.NewVersion != 3 {
		t.Fatalf("expected restored version 3, got %d", restoreRes.NewVersion)
	}
	if len(restoreRes.PreemptedNodes) != 2 || restoreRes.PreemptedNodes[0] != "b" || restoreRes.PreemptedNodes[1] != "c" {
		t.Fatalf("expected preempted nodes [b c], got %v", restoreRes.PreemptedNodes)
	}

	// Both revoked leases MUST be marked REVOKED in the store and rejected on heartbeat & submit
	if err := eng.Store.WithRead(ctx, func(tx store.ReadTx) error {
		for _, l := range []model.Lease{claimBv2.Lease, claimCv2.Lease} {
			stored, err := tx.GetLease(ctx, l.LeaseID)
			if err != nil {
				return err
			}
			if stored.Status != model.LeaseStatusRevoked {
				t.Fatalf("expected lease %s (%s) to have status REVOKED, got %s", l.LeaseID, l.NodeID, stored.Status)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("verify revoked leases in store: %v", err)
	}

	// Zombie lease on restored node b MUST fail with LeaseRevokedError (fencing token incremented)
	if _, err := rtr.Heartbeat(ctx, claimBv2.Lease.LeaseID, claimBv2.Lease.FencingToken, 60); err == nil {
		t.Fatalf("expected zombie heartbeat for b to fail")
	} else {
		var rev *model.LeaseRevokedError
		if !errors.As(err, &rev) {
			t.Fatalf("expected LeaseRevokedError for b heartbeat, got %T: %v", err, err)
		}
	}
	if _, err := rtr.Submit(ctx, router.SubmitRequest{LeaseID: claimBv2.Lease.LeaseID, FencingToken: claimBv2.Lease.FencingToken}); err == nil {
		t.Fatalf("expected zombie submit for b to fail")
	} else {
		var rev *model.LeaseRevokedError
		if !errors.As(err, &rev) {
			t.Fatalf("expected LeaseRevokedError for b submit, got %T: %v", err, err)
		}
	}
	// Zombie lease on removed node c MUST also be rejected on heartbeat and submit
	if _, err := rtr.Heartbeat(ctx, claimCv2.Lease.LeaseID, claimCv2.Lease.FencingToken, 60); err == nil {
		t.Fatalf("expected zombie heartbeat for removed node c to fail")
	}
	if _, err := rtr.Submit(ctx, router.SubmitRequest{LeaseID: claimCv2.Lease.LeaseID, FencingToken: claimCv2.Lease.FencingToken}); err == nil {
		t.Fatalf("expected zombie submit for removed node c to fail")
	}

	// Verify restored v3 live state
	snap3, err := eng.GetSnapshot(ctx, "g-restore")
	if err != nil {
		t.Fatalf("GetSnapshot v3: %v", err)
	}
	if snap3.Graph.Version != 3 || snap3.Graph.Title != "Release v1" {
		t.Fatalf("expected v3 with restored title Release v1, got %+v", snap3.Graph)
	}
	if snap3.Graph.BudgetUSD == nil || *snap3.Graph.BudgetUSD != 10.0 {
		t.Fatalf("expected restored budget 10.0, got %v", snap3.Graph.BudgetUSD)
	}
	if snap3.Graph.SpentUSD < 0.50 {
		t.Fatalf("expected cumulative SpentUSD preserved (>=0.50), got %f", snap3.Graph.SpentUSD)
	}
	if len(snap3.ActiveLeases) != 0 {
		t.Fatalf("expected 0 active leases after PREEMPT restore, got %+v", snap3.ActiveLeases)
	}
	if len(snap3.Nodes) != 2 {
		t.Fatalf("expected 2 nodes [a, b] after restoring v1, got %d", len(snap3.Nodes))
	}
	v3Nodes := map[string]model.Node{}
	for _, n := range snap3.Nodes {
		v3Nodes[n.NodeID] = n
	}
	if v3Nodes["a"].State != model.StateDone {
		t.Fatalf("expected restored node a to remain DONE, got %s", v3Nodes["a"].State)
	}
	// Even though b was RUNNING in v1 snapshot, restored b MUST NOT retain stale active state!
	if v3Nodes["b"].State != model.StateReady {
		t.Fatalf("expected restored node b (was RUNNING in v1) to safely transition to READY, got %s", v3Nodes["b"].State)
	}
	if v3Nodes["b"].FencingToken <= claimBv2.Lease.FencingToken {
		t.Fatalf("expected restored node b fencing token (%d) > preempted token (%d)", v3Nodes["b"].FencingToken, claimBv2.Lease.FencingToken)
	}
	if v3Nodes["b"].Contract.Goal != "step b" {
		t.Fatalf("expected restored b contract goal 'step b', got %q", v3Nodes["b"].Contract.Goal)
	}

	// Verify immutability of v1, v2, v3
	versions, err := eng.ListGraphVersions(ctx, "g-restore")
	if err != nil {
		t.Fatalf("ListGraphVersions: %v", err)
	}
	if len(versions) != 3 || versions[0].Version != 3 || versions[0].Summary != "Restored from v1" || versions[0].ActorID != "human:ops" {
		t.Fatalf("unexpected versions list after restore: %+v", versions)
	}
	hist1, err := eng.GetVersionSnapshot(ctx, "g-restore", 1)
	if err != nil {
		t.Fatalf("GetVersionSnapshot(1): %v", err)
	}
	if hist1.Graph.Title != "Release v1" || len(hist1.Nodes) != 2 {
		t.Fatalf("v1 snapshot mutated unexpectedly: %+v", hist1)
	}
	hist2, err := eng.GetVersionSnapshot(ctx, "g-restore", 2)
	if err != nil {
		t.Fatalf("GetVersionSnapshot(2): %v", err)
	}
	if hist2.Graph.Title != "Release v2" || len(hist2.Nodes) != 3 {
		t.Fatalf("v2 snapshot mutated unexpectedly: %+v", hist2)
	}

	// Restoring already-current version returns ValidationError; missing version returns NotFoundError
	if _, err := eng.RestoreGraphVersion(ctx, "g-restore", 3, "human:ops", 3, model.OnActivePreempt); err == nil {
		t.Fatalf("expected error restoring current version")
	} else {
		var vErr *model.ValidationError
		if !errors.As(err, &vErr) {
			t.Fatalf("expected ValidationError restoring current version, got %T: %v", err, err)
		}
	}
	if _, err := eng.RestoreGraphVersion(ctx, "g-restore", 99, "human:ops", 3, model.OnActivePreempt); err == nil {
		t.Fatalf("expected NotFoundError restoring missing version")
	} else {
		var nf *model.NotFoundError
		if !errors.As(err, &nf) {
			t.Fatalf("expected NotFoundError restoring missing version, got %T: %v", err, err)
		}
	}
}

func TestRestoreGraphVersionDrainPolicy(t *testing.T) {
	ctx := context.Background()
	eng, rtr, _ := newTestEnv(t)

	plan := model.PlanSpec{
		Title: "Drain v1",
		Nodes: []model.Contract{
			{ID: "keep", Kind: model.NodeKindGeneric, Goal: "keep running"},
		},
	}
	if _, err := eng.ApplyPlan(ctx, "g-drain", "", "orchestrator", plan); err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}

	// Mutate v1 -> v2 adding a second node "drop"
	if _, err := eng.Mutate(ctx, "g-drain", "orchestrator", model.MutateRequest{
		ExpectedVersion: 1,
		Operations:      []model.MutationOp{{Op: model.OpAddNode, Contract: &model.Contract{ID: "drop", Kind: model.NodeKindGeneric, Goal: "will be dropped"}}},
	}); err != nil {
		t.Fatalf("Mutate v1->v2: %v", err)
	}

	// Claim both keep and drop
	claimKeep, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-drain", NodeID: "keep", WorkerID: "w1", Tier: model.TierFast})
	if err != nil {
		t.Fatalf("claim keep: %v", err)
	}
	claimDrop, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-drain", NodeID: "drop", WorkerID: "w2", Tier: model.TierFast})
	if err != nil {
		t.Fatalf("claim drop: %v", err)
	}

	// Restore v1 with DRAIN_THEN_RECONCILE:
	// - "keep" exists in v1 -> marked Draining=true, lease stays active
	// - "drop" does NOT exist in v1 -> lease MUST be revoked so no dangling active lease remains
	res, err := eng.RestoreGraphVersion(ctx, "g-drain", 1, "human:ops", 2, model.OnActiveDrainThenReconcile)
	if err != nil {
		t.Fatalf("RestoreGraphVersion DRAIN: %v", err)
	}
	if res.NewVersion != 3 {
		t.Fatalf("expected v3, got %d", res.NewVersion)
	}
	if len(res.PreemptedNodes) != 1 || res.PreemptedNodes[0] != "drop" {
		t.Fatalf("expected removed active node 'drop' to be preempted, got %v", res.PreemptedNodes)
	}

	snap3, err := eng.GetSnapshot(ctx, "g-drain")
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if len(snap3.Nodes) != 1 || snap3.Nodes[0].NodeID != "keep" || !snap3.Nodes[0].Draining || snap3.Nodes[0].State != model.StateRunning {
		t.Fatalf("expected node keep to be RUNNING & Draining=true, got %+v", snap3.Nodes)
	}
	if len(snap3.ActiveLeases) != 1 || snap3.ActiveLeases[0].LeaseID != claimKeep.Lease.LeaseID {
		t.Fatalf("expected only keep lease active, got %+v", snap3.ActiveLeases)
	}

	// Dropped lease must be revoked
	if _, err := rtr.Heartbeat(ctx, claimDrop.Lease.LeaseID, claimDrop.Lease.FencingToken, 60); err == nil {
		t.Fatalf("expected dropped lease heartbeat to fail")
	}

	// Draining lease on keep can still submit cleanly!
	if _, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:      claimKeep.Lease.LeaseID,
		FencingToken: claimKeep.Lease.FencingToken,
	}); err != nil {
		t.Fatalf("expected draining keep lease to submit cleanly, got %v", err)
	}
}
