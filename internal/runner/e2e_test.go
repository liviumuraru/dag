package runner

import (
	"bytes"
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/client"
	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
	"github.com/liviumuraru/dag/internal/server"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
)

func setSandboxGitEnv(t *testing.T) {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", "/dev/null")
	t.Setenv("GIT_CONFIG_SYSTEM", "/dev/null")
	t.Setenv("GIT_AUTHOR_NAME", "dag-test")
	t.Setenv("GIT_AUTHOR_EMAIL", "dag-test@example.com")
	t.Setenv("GIT_COMMITTER_NAME", "dag-test")
	t.Setenv("GIT_COMMITTER_EMAIL", "dag-test@example.com")
}

func runGitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_SYSTEM=/dev/null",
		"GIT_AUTHOR_NAME=dag-test",
		"GIT_AUTHOR_EMAIL=dag-test@example.com",
		"GIT_COMMITTER_NAME=dag-test",
		"GIT_COMMITTER_EMAIL=dag-test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	setSandboxGitEnv(t)
	repoDir := t.TempDir()
	runGitCmd(t, repoDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("# test repo\n"), 0o644); err != nil {
		t.Fatalf("write README: %v", err)
	}
	runGitCmd(t, repoDir, "add", "README.md")
	runGitCmd(t, repoDir, "commit", "-m", "initial commit")
	return repoDir
}

func newE2EStack(t *testing.T, repoDir string) (*engine.Engine, *router.Router, func()) {
	t.Helper()
	dataDir := filepath.Join(repoDir, ".dag")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatalf("mkdir .dag: %v", err)
	}
	st, err := store.OpenSQLite(filepath.Join(dataDir, "dag.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	blobs, err := artifacts.NewStore(dataDir)
	if err != nil {
		_ = st.Close()
		t.Fatalf("artifacts.NewStore: %v", err)
	}
	eng := engine.New(st, blobs, gitws.NewManager(), verify.NewRunner(), dataDir)
	rtr := router.New(eng)
	cleanup := func() {
		_ = st.Close()
	}
	return eng, rtr, cleanup
}

// buildE2EPlan constructs a multi-node DAG:
//   - code-a (code, write_scope: pkg/a.txt, outputs: code git_tree + meta_a json, gate: diff_scope)
//   - code-b (code, write_scope: pkg/b.txt, outputs: code git_tree, gate: diff_scope)
//   - merge-ab (zero-token merge of code-a + code-b)
//   - summarize (generic, consumes meta_a json + control after merge-ab, outputs summary json with json_schema gate + semantic verifier)
func buildE2EPlan() model.PlanSpec {
	return model.PlanSpec{
		Title:        "E2E Turnkey Runner Graph",
		StrictScopes: true,
		Nodes: []model.Contract{
			{
				ID:    "code-a",
				Title: "Create pkg/a.txt and meta_a",
				Kind:  model.NodeKindCode,
				Goal:  "Create pkg/a.txt and emit meta_a json output.",
				Outputs: []model.OutputSpec{
					{Name: "code", Type: model.ArtifactTypeGitTree},
					{Name: "meta_a", Type: model.ArtifactTypeJSON},
				},
				CodeWorkspace: &model.CodeWorkspace{
					Mode:       "worktree",
					WriteScope: []string{"pkg/a.txt"},
				},
				Execution: model.ExecutionSpec{
					MinTier:    model.TierFast,
					MaxRetries: 2,
					TimeoutSec: 30,
				},
				Verification: model.VerificationSpec{
					Deterministic: []model.DeterministicGate{
						{ID: "scope-a", Type: "diff_scope"},
					},
				},
			},
			{
				ID:    "code-b",
				Title: "Create pkg/b.txt",
				Kind:  model.NodeKindCode,
				Goal:  "Create pkg/b.txt cleanly inside write_scope.",
				Outputs: []model.OutputSpec{
					{Name: "code", Type: model.ArtifactTypeGitTree},
				},
				CodeWorkspace: &model.CodeWorkspace{
					Mode:       "worktree",
					WriteScope: []string{"pkg/b.txt"},
				},
				Execution: model.ExecutionSpec{
					MinTier:    model.TierFast,
					MaxRetries: 2,
					TimeoutSec: 30,
				},
				Verification: model.VerificationSpec{
					Deterministic: []model.DeterministicGate{
						{ID: "scope-b", Type: "diff_scope"},
					},
				},
			},
			{
				ID:    "merge-ab",
				Title: "Merge code-a and code-b",
				Kind:  model.NodeKindMerge,
				Goal:  "Merge parallel code branches.",
				Inputs: []model.InputSpec{
					{Name: "a", FromNode: "code-a", Artifact: "code", Type: model.ArtifactTypeGitTree},
					{Name: "b", FromNode: "code-b", Artifact: "code", Type: model.ArtifactTypeGitTree},
				},
				Outputs: []model.OutputSpec{
					{Name: "merged", Type: model.ArtifactTypeGitTree},
				},
			},
			{
				ID:    "summarize",
				Title: "Summarize merged inputs with semantic verification",
				Kind:  model.NodeKindGeneric,
				Goal:  "Read meta_a input artifact and emit summary json output.",
				Inputs: []model.InputSpec{
					{Name: "meta_a", FromNode: "code-a", Artifact: "meta_a", Type: model.ArtifactTypeJSON},
				},
				Outputs: []model.OutputSpec{
					{
						Name: "summary",
						Type: model.ArtifactTypeJSON,
						JSONSchema: map[string]any{
							"type":     "object",
							"required": []any{"source", "status"},
						},
					},
				},
				Execution: model.ExecutionSpec{
					MinTier:    model.TierStandard,
					MaxRetries: 2,
					TimeoutSec: 30,
				},
				Verification: model.VerificationSpec{
					Deterministic: []model.DeterministicGate{
						{ID: "schema-summary", Type: "json_schema", TargetOutput: "summary"},
					},
					Semantic: &model.SemanticGate{
						Required: true,
						MinTier:  model.TierStandard,
						Rubric:   "Confirm summary JSON records source=code-a and status=ok.",
					},
				},
			},
		},
		Edges: []model.EdgeSpec{
			{From: "code-a", To: "merge-ab", Kind: model.EdgeKindData, FromArtifact: "code", ToInput: "a"},
			{From: "code-b", To: "merge-ab", Kind: model.EdgeKindData, FromArtifact: "code", ToInput: "b"},
			{From: "merge-ab", To: "summarize", Kind: model.EdgeKindOrder},
			{From: "code-a", To: "summarize", Kind: model.EdgeKindData, FromArtifact: "meta_a", ToInput: "meta_a"},
		},
	}
}

// writeE2EExecScript writes a POSIX shell script that acts as both executor and verifier
// for the E2E graph, streaming progress logs and emitting usage JSON metrics.
func writeE2EExecScript(t *testing.T) string {
	t.Helper()
	scriptPath := filepath.Join(t.TempDir(), "e2e-agent.sh")
	script := strings.ReplaceAll(`#!/bin/sh
set -eu

PROMPT="$(cat)"

if [ "${DAG_ROLE:-}" = "verifier" ]; then
  echo "[verifier] inspecting candidate outputs (read_only=${DAG_READ_ONLY:-})"
  printf '%s\n' '{"final_text":"{\"passed\":true,\"summary\":\"verified summary matches meta_a\",\"findings\":[]}","input_tokens":80,"output_tokens":20,"cost_usd":0.005}'
  exit 0
fi

NODE_ID="$(printf '%s\n' "$PROMPT" | sed -n 's/^- \*\*Node ID:\*\* <BT>\([^<BT>]*\)<BT>$/\1/p' | head -n 1)"
echo "[executor:${NODE_ID}] starting in ${DAG_WORK_DIR:-}"

case "$NODE_ID" in
  code-a)
    mkdir -p pkg
    printf 'from code-a\n' > pkg/a.txt
    OUT_META="$(printf '%s\n' "$PROMPT" | sed -n 's/^- <BT>meta_a<BT> .* write to <BT>\([^<BT>]*\)<BT>$/\1/p' | head -n 1)"
    if [ -n "$OUT_META" ]; then
      printf '{"source":"code-a","file":"pkg/a.txt"}\n' > "$OUT_META"
    fi
    echo "[executor:code-a] wrote pkg/a.txt and meta_a"
    printf '{"final_text":"code-a complete","input_tokens":120,"output_tokens":40,"cost_usd":0.012}\n'
    ;;
  code-b)
    mkdir -p pkg
    printf 'from code-b\n' > pkg/b.txt
    echo "[executor:code-b] wrote pkg/b.txt"
    printf '{"final_text":"code-b complete","input_tokens":110,"output_tokens":35,"cost_usd":0.011}\n'
    ;;
  summarize)
    IN_META="$(printf '%s\n' "$PROMPT" | sed -n 's/^- <BT>meta_a<BT> (<BT>json<BT>): <BT>\([^<BT>]*\)<BT>$/\1/p' | head -n 1)"
    OUT_SUM="$(printf '%s\n' "$PROMPT" | sed -n 's/^- <BT>summary<BT> .* write to <BT>\([^<BT>]*\)<BT>$/\1/p' | head -n 1)"
    if [ ! -f "$IN_META" ]; then
      echo "missing hydrated input meta_a at $IN_META" >&2
      exit 1
    fi
    if ! grep -q '"source":"code-a"' "$IN_META"; then
      echo "unexpected meta_a content" >&2
      exit 1
    fi
    printf '{"source":"code-a","status":"ok"}\n' > "$OUT_SUM"
    echo "[executor:summarize] hydrated meta_a and wrote summary"
    printf '{"final_text":"summarize complete","input_tokens":150,"output_tokens":50,"cost_usd":0.015}\n'
    ;;
  *)
    echo "unknown node id: $NODE_ID" >&2
    exit 1
    ;;
esac
`, "<BT>", "`")
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write e2e script: %v", err)
	}
	return scriptPath
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func runFullDAGScenario(t *testing.T, useHTTP bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	repoDir := initTempGitRepo(t)
	eng, rtr, cleanup := newE2EStack(t, repoDir)
	defer cleanup()
	rtr.StartReaper(ctx, 2*time.Second)

	var api API
	if useHTTP {
		srv := server.New(eng, rtr, "", false)
		ts := httptest.NewServer(srv.Handler())
		defer ts.Close()
		api = NewClientAPI(client.New(ts.URL, ""))
	} else {
		api = NewLocalAPI(eng, rtr)
	}

	graphID := "e2e-inproc"
	if useHTTP {
		graphID = "e2e-http"
	}

	plan := buildE2EPlan()
	if _, err := api.ApplyPlan(ctx, graphID, repoDir, "e2e-test", plan); err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}

	scriptPath := writeE2EExecScript(t)
	var logBuf syncBuffer
	pool, err := NewPool(api, PoolConfig{
		GraphID:         graphID,
		RepoRoot:        repoDir,
		Concurrency:     3,
		RuntimeOverride: "exec",
		ModelOverride:   "exec-model-v1",
		VerifierRuntime: "exec",
		VerifierModel:   "verifier-model-v1",
		CmdTemplate:     scriptPath,
		ApplyOnSuccess:  true,
		PollInterval:    5 * time.Second,
		TierConfig:      config.DefaultConfig(),
		BackendFactory:  NewBackend,
		Prompter:        NewDefaultPrompter(),
		LogWriter:       &logBuf,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}

	summary, err := pool.Run(ctx)
	if err != nil {
		t.Fatalf("Pool.Run failed: %v\nlogs:\n%s", err, logBuf.String())
	}
	if summary.Status != PoolStatusDone {
		t.Fatalf("expected status DONE, got %s (failed=%v, blocked=%v)", summary.Status, summary.FailedNodes, summary.BlockedNodes)
	}
	if summary.DoneNodes != 4 || summary.TotalNodes != 4 {
		t.Fatalf("expected 4/4 done nodes, got %d/%d", summary.DoneNodes, summary.TotalNodes)
	}
	if summary.AppliedBranch == "" {
		t.Fatalf("expected AppliedBranch to be set when ApplyOnSuccess=true")
	}

	snap, err := api.GetGraph(ctx, graphID)
	if err != nil {
		t.Fatalf("GetGraph: %v", err)
	}
	if snap.Utilization == nil {
		t.Fatalf("expected Utilization summary")
	}
	if snap.Utilization.ZeroTokenMerges < 1 {
		t.Fatalf("expected at least 1 zero-token merge, got %d", snap.Utilization.ZeroTokenMerges)
	}
	if snap.Graph.SpentUSD <= 0 {
		t.Fatalf("expected positive SpentUSD from exec usage metrics, got %f", snap.Graph.SpentUSD)
	}
	if snap.Utilization.TotalInputTokens <= 0 || snap.Utilization.TotalOutputTokens <= 0 {
		t.Fatalf("expected positive token counts, got in=%d out=%d",
			snap.Utilization.TotalInputTokens, snap.Utilization.TotalOutputTokens)
	}

	// Verify node_outputs (live logs + final agent outputs) were persisted for executor and verifier.
	for _, nodeID := range []string{"code-a", "code-b", "summarize"} {
		outs, err := eng.ListNodeOutputs(ctx, graphID, nodeID)
		if err != nil {
			t.Fatalf("ListNodeOutputs(%s): %v", nodeID, err)
		}
		if len(outs) == 0 {
			t.Fatalf("expected persisted node_outputs for %s, got none", nodeID)
		}
		var sawExec, sawVerifier bool
		for _, o := range outs {
			raw, err := eng.BlobStore.GetBytes(o.ArtifactID)
			if err != nil {
				t.Fatalf("read output blob for %s: %v", nodeID, err)
			}
			if len(raw) == 0 {
				t.Fatalf("expected non-empty output blob for %s", nodeID)
			}
			if o.Role == model.LeaseRoleExecutor {
				sawExec = true
			}
			if o.Role == model.LeaseRoleVerifier {
				sawVerifier = true
			}
		}
		if !sawExec {
			t.Fatalf("expected executor node_output for %s", nodeID)
		}
		if nodeID == "summarize" && !sawVerifier {
			t.Fatalf("expected verifier node_output for summarize")
		}
	}

	// Verify the merged git output branch contains both pkg/a.txt and pkg/b.txt with zero staging pollution.
	treeFiles := runGitCmd(t, repoDir, "ls-tree", "-r", "--name-only", summary.AppliedBranch)
	if !strings.Contains(treeFiles, "pkg/a.txt") || !strings.Contains(treeFiles, "pkg/b.txt") {
		t.Fatalf("expected pkg/a.txt and pkg/b.txt in %s, got:\n%s", summary.AppliedBranch, treeFiles)
	}
	if strings.Contains(treeFiles, "dag-runner-staging") || strings.Contains(treeFiles, ".blocked_by_spec") {
		t.Fatalf("unexpected staging pollution in %s:\n%s", summary.AppliedBranch, treeFiles)
	}
}

func TestE2E_FullDAG_InProcess(t *testing.T) {
	runFullDAGScenario(t, false)
}

func TestE2E_FullDAG_HTTPDaemon(t *testing.T) {
	runFullDAGScenario(t, true)
}

func TestE2E_MidFlightLeaseRevocationPreempt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	repoDir := initTempGitRepo(t)
	eng, rtr, cleanup := newE2EStack(t, repoDir)
	defer cleanup()

	api := NewLocalAPI(eng, rtr)
	const graphID = "e2e-preempt"
	if _, err := api.ApplyPlan(ctx, graphID, repoDir, "e2e-test", model.PlanSpec{
		Title: "Preempt Test",
		Nodes: []model.Contract{
			{
				ID:   "slow-node",
				Kind: model.NodeKindGeneric,
				Goal: "initial goal v1",
				Execution: model.ExecutionSpec{
					MinTier:    model.TierStandard,
					MaxRetries: 2,
					TimeoutSec: 30,
				},
			},
		},
	}); err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}

	markerFile := filepath.Join(t.TempDir(), "started.marker")
	cmdTemplate := fmt.Sprintf("touch %q && exec sleep 30", markerFile)

	w, err := NewWorker(api, WorkerConfig{
		GraphID:        graphID,
		WorkerID:       "w-preempt",
		Role:           model.LeaseRoleExecutor,
		Tier:           model.TierStandard,
		Runtime:        "exec",
		Model:          "exec-model",
		Wait:           2 * time.Second,
		Once:           true,
		CmdTemplate:    cmdTemplate,
		BackendFactory: NewBackend,
		Prompter:       NewDefaultPrompter(),
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	w.heartbeatInterval = 100 * time.Millisecond

	doneCh := make(chan error, 1)
	start := time.Now()
	go func() {
		_, runErr := w.RunOnce(ctx)
		doneCh <- runErr
	}()

	// Wait until the exec subprocess has actually started.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(markerFile); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for exec subprocess to start")
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Preempt the active lease via live graph mutation.
	res, err := eng.Mutate(ctx, graphID, "orchestrator", model.MutateRequest{
		ExpectedVersion: 1,
		OnActive:        model.OnActivePreempt,
		Operations: []model.MutationOp{
			{
				Op:     model.OpEditContract,
				NodeID: "slow-node",
				Contract: &model.Contract{
					ID:   "slow-node",
					Kind: model.NodeKindGeneric,
					Goal: "updated goal v2",
					Execution: model.ExecutionSpec{
						MinTier:    model.TierStandard,
						MaxRetries: 2,
						TimeoutSec: 30,
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("Mutate PREEMPT: %v", err)
	}
	if len(res.PreemptedNodes) != 1 || res.PreemptedNodes[0] != "slow-node" {
		t.Fatalf("expected slow-node to be preempted, got %v", res.PreemptedNodes)
	}

	select {
	case runErr := <-doneCh:
		if runErr != nil {
			t.Fatalf("expected nil error on mid-flight preemption, got: %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("worker did not terminate promptly after lease preemption")
	}

	elapsed := time.Since(start)
	if elapsed > 10*time.Second {
		t.Fatalf("expected prompt termination well before 30s sleep, took %v", elapsed)
	}

	// Verify the node was NOT submitted as DONE by the preempted worker.
	snap, err := eng.GetSnapshot(ctx, graphID)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	var slowNode *model.Node
	for i := range snap.Nodes {
		if snap.Nodes[i].NodeID == "slow-node" {
			slowNode = &snap.Nodes[i]
			break
		}
	}
	if slowNode == nil {
		t.Fatalf("slow-node not found in snapshot")
	}
	if slowNode.State != model.StateReady {
		t.Fatalf("expected preempted node to return to READY, got %s", slowNode.State)
	}
}
