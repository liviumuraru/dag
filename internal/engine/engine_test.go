package engine_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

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
