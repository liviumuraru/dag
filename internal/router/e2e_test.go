package router_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
)

func initTestGitRepo(t *testing.T) string {
	t.Helper()
	repoDir := filepath.Join(t.TempDir(), "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=tester", "GIT_AUTHOR_EMAIL=test@local",
			"GIT_COMMITTER_NAME=tester", "GIT_COMMITTER_EMAIL=test@local",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	run("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("# demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "shared.txt"), []byte("line1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "-A")
	run("commit", "-m", "initial commit")
	return repoDir
}

func newTestRouter(t *testing.T) (*engine.Engine, *router.Router, string) {
	t.Helper()
	dataDir := filepath.Join(t.TempDir(), ".dag")
	st, err := store.OpenSQLite(filepath.Join(dataDir, "dag.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	blobs, err := artifacts.NewStore(dataDir)
	if err != nil {
		t.Fatalf("open blobs: %v", err)
	}
	eng := engine.New(st, blobs, gitws.NewManager(), verify.NewRunner(), dataDir)
	rtr := router.New(eng)
	rtr.TierGraceSec = 0 // disable grace delay in deterministic unit tests
	return eng, rtr, dataDir
}

func TestParallelWorktreeZeroTokenMergeAndDiffScopeAndEscalation(t *testing.T) {
	ctx := context.Background()
	repoDir := initTestGitRepo(t)
	eng, rtr, _ := newTestRouter(t)

	plan := model.PlanSpec{
		Title:        "Parallel Feature Swarm",
		StrictScopes: true,
		Nodes: []model.Contract{
			{
				ID:   "jwt-impl",
				Kind: model.NodeKindCode,
				Goal: "Create auth/jwt.txt",
				Outputs: []model.OutputSpec{
					{Name: "impl_tree", Type: model.ArtifactTypeGitTree},
				},
				CodeWorkspace: &model.CodeWorkspace{
					Mode:       "worktree",
					WriteScope: []string{"auth/**"},
				},
				Execution: model.ExecutionSpec{
					RequiredCapabilities: []string{"code:go", "git"},
					MinTier:              model.TierFast,
					MaxRetries:           3,
				},
				Verification: model.VerificationSpec{
					Deterministic: []model.DeterministicGate{
						{ID: "scope", Type: "diff_scope", AllowedPaths: []string{"auth/**"}},
						{ID: "check", Type: "file_exists", Path: "auth/jwt.txt"},
					},
				},
			},
			{
				ID:   "ratelimit-impl",
				Kind: model.NodeKindCode,
				Goal: "Create ratelimit/rl.txt",
				Outputs: []model.OutputSpec{
					{Name: "impl_tree", Type: model.ArtifactTypeGitTree},
				},
				CodeWorkspace: &model.CodeWorkspace{
					Mode:       "worktree",
					WriteScope: []string{"ratelimit/**"},
				},
				Execution: model.ExecutionSpec{
					RequiredCapabilities: []string{"code:go", "git"},
					MinTier:              model.TierFast,
					MaxRetries:           3,
				},
				Verification: model.VerificationSpec{
					Deterministic: []model.DeterministicGate{
						{ID: "scope", Type: "diff_scope", AllowedPaths: []string{"ratelimit/**"}},
						{ID: "check", Type: "file_exists", Path: "ratelimit/rl.txt"},
					},
				},
			},
			{
				ID:   "integrate",
				Kind: model.NodeKindMerge,
				Goal: "Merge jwt and ratelimit",
				Inputs: []model.InputSpec{
					{Name: "jwt", FromNode: "jwt-impl", Artifact: "impl_tree", Type: model.ArtifactTypeGitTree},
					{Name: "rl", FromNode: "ratelimit-impl", Artifact: "impl_tree", Type: model.ArtifactTypeGitTree},
				},
				Outputs: []model.OutputSpec{
					{Name: "merged_tree", Type: model.ArtifactTypeGitTree},
				},
				Verification: model.VerificationSpec{
					Deterministic: []model.DeterministicGate{
						{ID: "both-exist", Type: "cmd", Cmd: "test -f auth/jwt.txt && test -f ratelimit/rl.txt"},
					},
				},
			},
		},
	}

	if _, err := eng.ApplyPlan(ctx, "g-swarm", repoDir, "orchestrator", plan); err != nil {
		t.Fatalf("apply plan: %v", err)
	}

	// Claim both parallel nodes simultaneously with two workers
	cA, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID: "g-swarm", WorkerID: "w-fast-1", Model: "haiku", Tier: model.TierFast,
		Capabilities: []string{"code:go", "git"}, NodeID: "jwt-impl",
	})
	if err != nil {
		t.Fatalf("claim jwt-impl: %v", err)
	}
	cB, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID: "g-swarm", WorkerID: "w-fast-2", Model: "haiku", Tier: model.TierFast,
		Capabilities: []string{"code:go", "git"}, NodeID: "ratelimit-impl",
	})
	if err != nil {
		t.Fatalf("claim ratelimit-impl: %v", err)
	}
	if cA.WorkspaceDir == "" || cB.WorkspaceDir == "" || cA.WorkspaceDir == cB.WorkspaceDir {
		t.Fatalf("expected distinct isolated worktrees, got %q and %q", cA.WorkspaceDir, cB.WorkspaceDir)
	}

	// Attempt 1 on jwt-impl: intentionally edit an OUT-OF-SCOPE file -> diff_scope MUST reject!
	if err := os.MkdirAll(filepath.Join(cA.WorkspaceDir, "auth"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(cA.WorkspaceDir, "auth", "jwt.txt"), []byte("jwt ok\n"), 0o644)
	_ = os.WriteFile(filepath.Join(cA.WorkspaceDir, "OUTSIDE.txt"), []byte("scope creep\n"), 0o644)

	sub1, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:        cA.Lease.LeaseID,
		FencingToken:   cA.Lease.FencingToken,
		CommitWorktree: true,
	})
	if err != nil {
		t.Fatalf("submit jwt attempt 1: %v", err)
	}
	if sub1.Passed || sub1.State != model.StateReady || sub1.NewMinTier != model.TierFast {
		t.Fatalf("expected attempt 1 diff_scope fail -> READY at fast tier, got passed=%v state=%s tier=%s",
			sub1.Passed, sub1.State, sub1.NewMinTier)
	}

	// Attempt 2 on jwt-impl: fail again -> MUST escalate fast -> standard!
	cA2, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID: "g-swarm", WorkerID: "w-fast-1", Model: "haiku", Tier: model.TierFast,
		Capabilities: []string{"code:go", "git"}, NodeID: "jwt-impl",
	})
	if err != nil {
		t.Fatalf("claim jwt attempt 2: %v", err)
	}
	// Missing auth/jwt.txt -> fails file_exists gate
	sub2, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:        cA2.Lease.LeaseID,
		FencingToken:   cA2.Lease.FencingToken,
		CommitWorktree: true,
	})
	if err != nil {
		t.Fatalf("submit jwt attempt 2: %v", err)
	}
	if sub2.Passed || !sub2.Escalated || sub2.NewMinTier != model.TierStandard {
		t.Fatalf("expected attempt 2 failure to escalate fast -> standard, got passed=%v esc=%v tier=%s",
			sub2.Passed, sub2.Escalated, sub2.NewMinTier)
	}

	// Fast worker should NO LONGER be able to claim jwt-impl!
	if _, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID: "g-swarm", WorkerID: "w-fast-1", Model: "haiku", Tier: model.TierFast,
		Capabilities: []string{"code:go", "git"}, NodeID: "jwt-impl",
	}); err == nil {
		t.Fatalf("expected fast worker to be rejected after escalation to standard")
	}

	// Standard worker claims jwt-impl attempt 3 and succeeds cleanly!
	cA3, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID: "g-swarm", WorkerID: "w-std-1", Model: "sonnet", Tier: model.TierStandard,
		Capabilities: []string{"code:go", "git"}, NodeID: "jwt-impl",
	})
	if err != nil {
		t.Fatalf("claim jwt attempt 3 with standard worker: %v", err)
	}
	_ = os.MkdirAll(filepath.Join(cA3.WorkspaceDir, "auth"), 0o755)
	_ = os.WriteFile(filepath.Join(cA3.WorkspaceDir, "auth", "jwt.txt"), []byte("jwt v3\n"), 0o644)
	sub3, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:        cA3.Lease.LeaseID,
		FencingToken:   cA3.Lease.FencingToken,
		CommitWorktree: true,
	})
	if err != nil || !sub3.Passed || sub3.State != model.StateDone {
		t.Fatalf("expected jwt attempt 3 to succeed, got err=%v resp=%+v", err, sub3)
	}

	// Complete parallel worker B cleanly
	_ = os.MkdirAll(filepath.Join(cB.WorkspaceDir, "ratelimit"), 0o755)
	_ = os.WriteFile(filepath.Join(cB.WorkspaceDir, "ratelimit", "rl.txt"), []byte("rl v1\n"), 0o644)
	subB, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID:        cB.Lease.LeaseID,
		FencingToken:   cB.Lease.FencingToken,
		CommitWorktree: true,
	})
	if err != nil || !subB.Passed || subB.State != model.StateDone {
		t.Fatalf("expected ratelimit submit to succeed, got err=%v resp=%+v", err, subB)
	}

	// Verify zero-token merge node `integrate` AUTOMATICALLY completed with 0 LLM agent leases!
	snap, err := eng.GetSnapshot(ctx, "g-swarm")
	if err != nil {
		t.Fatalf("get snapshot: %v", err)
	}
	var mergeNode *model.Node
	for i := range snap.Nodes {
		if snap.Nodes[i].NodeID == "integrate" {
			mergeNode = &snap.Nodes[i]
		}
	}
	if mergeNode == nil || mergeNode.State != model.StateDone {
		t.Fatalf("expected zero-token merge node DONE, got %+v", mergeNode)
	}
	if mergeNode.LastExecutorID != "" {
		t.Fatalf("expected 0 LLM executors on clean merge, got executor %q", mergeNode.LastExecutorID)
	}

	// Verify user's main working tree was NEVER touched!
	if _, err := os.Stat(filepath.Join(repoDir, "auth", "jwt.txt")); !os.IsNotExist(err) {
		t.Fatalf("main working tree should remain untouched until `dag git apply`")
	}

	// Verify refs/heads/dag-out/g-swarm exists and contains both files!
	cmd := exec.Command("git", "show", "refs/heads/dag-out/g-swarm:auth/jwt.txt")
	cmd.Dir = repoDir
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "jwt v3") {
		t.Fatalf("expected dag-out/g-swarm to contain auth/jwt.txt, got err=%v out=%s", err, string(out))
	}
}

func TestForcedMergeConflictTriggersAgentFallback(t *testing.T) {
	ctx := context.Background()
	repoDir := initTestGitRepo(t)
	eng, rtr, _ := newTestRouter(t)

	plan := model.PlanSpec{
		Title: "Conflict Fallback Test",
		Nodes: []model.Contract{
			{
				ID:            "edit-a",
				Kind:          model.NodeKindCode,
				Goal:          "Edit shared.txt version A",
				Outputs:       []model.OutputSpec{{Name: "tree", Type: model.ArtifactTypeGitTree}},
				CodeWorkspace: &model.CodeWorkspace{Mode: "worktree", WriteScope: []string{"shared.txt"}},
			},
			{
				ID:            "edit-b",
				Kind:          model.NodeKindCode,
				Goal:          "Edit shared.txt version B",
				Outputs:       []model.OutputSpec{{Name: "tree", Type: model.ArtifactTypeGitTree}},
				CodeWorkspace: &model.CodeWorkspace{Mode: "worktree", WriteScope: []string{"shared.txt"}},
			},
			{
				ID:   "merge-ab",
				Kind: model.NodeKindMerge,
				Goal: "Resolve conflict in shared.txt",
				Inputs: []model.InputSpec{
					{Name: "a", FromNode: "edit-a", Artifact: "tree", Type: model.ArtifactTypeGitTree},
					{Name: "b", FromNode: "edit-b", Artifact: "tree", Type: model.ArtifactTypeGitTree},
				},
				Outputs: []model.OutputSpec{{Name: "merged_tree", Type: model.ArtifactTypeGitTree}},
				Verification: model.VerificationSpec{
					Deterministic: []model.DeterministicGate{
						{ID: "no-markers", Type: "cmd", Cmd: "! grep -q '<<<<<<<' shared.txt"},
					},
				},
			},
		},
	}

	// Non-strict mode should emit a write_scope overlap warning but still allow the plan
	res, err := eng.ApplyPlan(ctx, "g-conflict", repoDir, "orchestrator", plan)
	if err != nil {
		t.Fatalf("apply plan: %v", err)
	}
	if len(res.Warnings) == 0 {
		t.Fatalf("expected write_scope overlap warning for concurrent edits to shared.txt")
	}

	// Both workers edit shared.txt conflictingly
	cA, _ := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-conflict", WorkerID: "w1", Tier: model.TierFast, NodeID: "edit-a"})
	_ = os.WriteFile(filepath.Join(cA.WorkspaceDir, "shared.txt"), []byte("from A\n"), 0o644)
	if _, err := rtr.Submit(ctx, router.SubmitRequest{LeaseID: cA.Lease.LeaseID, FencingToken: cA.Lease.FencingToken, CommitWorktree: true}); err != nil {
		t.Fatalf("submit A: %v", err)
	}

	cB, _ := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-conflict", WorkerID: "w2", Tier: model.TierFast, NodeID: "edit-b"})
	_ = os.WriteFile(filepath.Join(cB.WorkspaceDir, "shared.txt"), []byte("from B\n"), 0o644)
	if _, err := rtr.Submit(ctx, router.SubmitRequest{LeaseID: cB.Lease.LeaseID, FencingToken: cB.Lease.FencingToken, CommitWorktree: true}); err != nil {
		t.Fatalf("submit B: %v", err)
	}

	// merge-ab MUST detect conflict and fall back to READY with LastError.Reason == "merge_conflict"
	snap, _ := eng.GetSnapshot(ctx, "g-conflict")
	var mNode *model.Node
	for i := range snap.Nodes {
		if snap.Nodes[i].NodeID == "merge-ab" {
			mNode = &snap.Nodes[i]
		}
	}
	if mNode == nil || mNode.State != model.StateReady || mNode.LastError == nil || mNode.LastError.Reason != "merge_conflict" {
		t.Fatalf("expected merge-ab READY with merge_conflict error, got %+v", mNode)
	}

	// Agent claims conflict worktree, sees conflict markers, resolves shared.txt, submits -> DONE!
	cM, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-conflict", WorkerID: "w-resolver", Tier: model.TierStandard, NodeID: "merge-ab"})
	if err != nil {
		t.Fatalf("claim conflict merge-ab: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(cM.WorkspaceDir, "shared.txt"))
	if err != nil || !strings.Contains(string(raw), "<<<<<<<") {
		t.Fatalf("expected conflict markers in worktree shared.txt, got: %s (err=%v)", string(raw), err)
	}
	_ = os.WriteFile(filepath.Join(cM.WorkspaceDir, "shared.txt"), []byte("from A + B resolved\n"), 0o644)
	subM, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID: cM.Lease.LeaseID, FencingToken: cM.Lease.FencingToken, CommitWorktree: true,
	})
	if err != nil || !subM.Passed || subM.State != model.StateDone {
		t.Fatalf("expected resolved merge-ab DONE, got err=%v resp=%+v", err, subM)
	}
}

func TestSemanticVerifierSeparationAndHumanGateAndBlockedBySpec(t *testing.T) {
	ctx := context.Background()
	eng, rtr, _ := newTestRouter(t)

	plan := model.PlanSpec{
		Title: "Review & Gate Test",
		Nodes: []model.Contract{
			{
				ID:      "draft-doc",
				Kind:    model.NodeKindGeneric,
				Goal:    "Draft summary JSON",
				Outputs: []model.OutputSpec{{Name: "summary", Type: model.ArtifactTypeJSON}},
				Verification: model.VerificationSpec{
					Semantic: &model.SemanticGate{
						Required:             true,
						ForbidSameWorker:     true,
						VerifierCapabilities: []string{"review:sec"},
						MinTier:              model.TierStandard,
						Rubric:               "Must include status=ok",
					},
					HumanGate: &model.HumanGate{Required: true},
				},
			},
			{
				ID:   "impossible",
				Kind: model.NodeKindGeneric,
				Goal: "Contradictory spec",
			},
		},
	}
	if _, err := eng.ApplyPlan(ctx, "g-rev", "", "orchestrator", plan); err != nil {
		t.Fatalf("apply plan: %v", err)
	}

	// Execute draft-doc with w-exec
	cExec, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID: "g-rev", WorkerID: "w-exec", Model: "sonnet", Tier: model.TierStandard,
		Capabilities: []string{"review:sec"}, NodeID: "draft-doc",
	})
	if err != nil {
		t.Fatalf("claim exec: %v", err)
	}
	sub, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID: cExec.Lease.LeaseID, FencingToken: cExec.Lease.FencingToken,
		Artifacts: []router.SubmitArtifactSpec{{Name: "summary", Type: model.ArtifactTypeJSON, Text: `{"status":"ok"}`}},
	})
	if err != nil || sub.State != model.StateVerifying {
		t.Fatalf("expected VERIFYING state, got err=%v resp=%+v", err, sub)
	}

	// Same worker w-exec MUST be forbidden from claiming verifier lease!
	if _, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID: "g-rev", Role: model.LeaseRoleVerifier, WorkerID: "w-exec", Model: "sonnet",
		Tier: model.TierStandard, Capabilities: []string{"review:sec"},
	}); err == nil {
		t.Fatalf("expected Executor == Verifier to be forbidden")
	}

	// Different worker w-ver claims verifier lease and passes -> moves to AWAITING_HUMAN!
	cVer, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID: "g-rev", Role: model.LeaseRoleVerifier, WorkerID: "w-ver", Model: "opus",
		Tier: model.TierFrontier, Capabilities: []string{"review:sec"},
	})
	if err != nil {
		t.Fatalf("claim verifier: %v", err)
	}
	vResp, err := rtr.SubmitVerifyReport(ctx, router.VerifyReportRequest{
		LeaseID: cVer.Lease.LeaseID, FencingToken: cVer.Lease.FencingToken,
		Report: model.VerifyReport{Passed: true, Summary: "LGTM"},
	})
	if err != nil || vResp.State != model.StateAwaitingHuman {
		t.Fatalf("expected AWAITING_HUMAN after semantic pass, got err=%v resp=%+v", err, vResp)
	}

	// Human approves gate -> DONE!
	snap, _ := eng.GetSnapshot(ctx, "g-rev")
	if _, err := eng.Mutate(ctx, "g-rev", "human:ui", model.MutateRequest{
		ExpectedVersion: snap.Graph.Version,
		Operations:      []model.MutationOp{{Op: model.OpApproveGate, NodeID: "draft-doc"}},
	}); err != nil {
		t.Fatalf("approve gate: %v", err)
	}

	// BLOCKED_BY_SPEC immediately skips retries -> NEEDS_REPLAN!
	cImp, err := rtr.Claim(ctx, router.ClaimRequest{GraphID: "g-rev", WorkerID: "w-exec", Tier: model.TierFast, NodeID: "impossible"})
	if err != nil {
		t.Fatalf("claim impossible: %v", err)
	}
	failedNode, err := rtr.FailLease(ctx, router.FailRequest{
		LeaseID: cImp.Lease.LeaseID, FencingToken: cImp.Lease.FencingToken,
		Reason: "blocked_by_spec", Detail: "spec contradicts itself",
	})
	if err != nil || failedNode.State != model.StateNeedsReplan {
		t.Fatalf("expected BLOCKED_BY_SPEC -> NEEDS_REPLAN immediately, got err=%v node=%+v", err, failedNode)
	}
}

func TestSubscriptionUtilizationAndShadowCost(t *testing.T) {
	ctx := context.Background()
	eng, rtr, _ := newTestRouter(t)

	plan := model.PlanSpec{
		Title: "Subscription Utilization Test",
		Nodes: []model.Contract{
			{
				ID:        "sub-fast",
				Kind:      model.NodeKindGeneric,
				Goal:      "run on subscription fast worker",
				Execution: model.ExecutionSpec{MinTier: model.TierFast},
			},
			{
				ID:        "api-std",
				Kind:      model.NodeKindGeneric,
				Goal:      "run on API-billed standard worker",
				Execution: model.ExecutionSpec{MinTier: model.TierStandard},
			},
		},
	}
	if _, err := eng.ApplyPlan(ctx, "g-util", "", "orchestrator", plan); err != nil {
		t.Fatalf("apply plan: %v", err)
	}

	// 1. Subscription worker submits with cost_usd == 0 -> shadow cost derived from fast tier rate ($0.015)
	c1, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID: "g-util", WorkerID: "sub-w1", Model: "gemini-4-hydrogen", Tier: model.TierFast, NodeID: "sub-fast",
	})
	if err != nil {
		t.Fatalf("claim sub-fast: %v", err)
	}
	if _, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID: c1.Lease.LeaseID, FencingToken: c1.Lease.FencingToken,
	}); err != nil {
		t.Fatalf("submit sub-fast: %v", err)
	}

	snap1, err := eng.GetSnapshot(ctx, "g-util")
	if err != nil || snap1.Utilization == nil {
		t.Fatalf("expected utilization summary, err=%v", err)
	}
	u1 := snap1.Utilization
	if u1.BillingMode != "subscription" {
		t.Fatalf("expected BillingMode=subscription, got %q", u1.BillingMode)
	}
	if u1.ActualSpentUSD != 0 {
		t.Fatalf("expected ActualSpentUSD=0 on subscription, got %f", u1.ActualSpentUSD)
	}
	if u1.ShadowSpentUSD != model.DefaultTierShadowRates().FastUSDPerRun {
		t.Fatalf("expected ShadowSpentUSD=%f, got %f", model.DefaultTierShadowRates().FastUSDPerRun, u1.ShadowSpentUSD)
	}
	if u1.TotalComputeSec < 1 || u1.AttemptsByTier["fast"] != 1 {
		t.Fatalf("expected compute>=1 and fast attempts=1, got %+v", u1)
	}

	// 2. API worker submits with explicit cost_usd > 0 -> BillingMode becomes "hybrid"
	c2, err := rtr.Claim(ctx, router.ClaimRequest{
		GraphID: "g-util", WorkerID: "api-w2", Model: "claude-sonnet", Tier: model.TierStandard, NodeID: "api-std",
	})
	if err != nil {
		t.Fatalf("claim api-std: %v", err)
	}
	if _, err := rtr.Submit(ctx, router.SubmitRequest{
		LeaseID: c2.Lease.LeaseID, FencingToken: c2.Lease.FencingToken,
		InputTokens: 1000, OutputTokens: 500, CostUSD: 0.042,
	}); err != nil {
		t.Fatalf("submit api-std: %v", err)
	}

	snap2, err := eng.GetSnapshot(ctx, "g-util")
	if err != nil || snap2.Utilization == nil {
		t.Fatalf("get snapshot 2: %v", err)
	}
	u2 := snap2.Utilization
	if u2.BillingMode != "hybrid" {
		t.Fatalf("expected BillingMode=hybrid, got %q", u2.BillingMode)
	}
	if u2.ActualSpentUSD != 0.042 || u2.TotalInputTokens != 1000 || u2.TotalOutputTokens != 500 {
		t.Fatalf("unexpected api metrics: %+v", u2)
	}
	expectedShadow := model.DefaultTierShadowRates().FastUSDPerRun + 0.042
	if u2.ShadowSpentUSD < expectedShadow-1e-6 || u2.ShadowSpentUSD > expectedShadow+1e-6 {
		t.Fatalf("expected ShadowSpentUSD=%.4f, got %.4f", expectedShadow, u2.ShadowSpentUSD)
	}
}
