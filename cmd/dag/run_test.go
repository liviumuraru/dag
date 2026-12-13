package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/runner"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
)

func initCLITempGitRepo(t *testing.T) (repoDir, dataDir string) {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", "/dev/null")
	t.Setenv("GIT_CONFIG_SYSTEM", "/dev/null")
	t.Setenv("GIT_AUTHOR_NAME", "dag-cli-test")
	t.Setenv("GIT_AUTHOR_EMAIL", "dag-cli-test@example.com")
	t.Setenv("GIT_COMMITTER_NAME", "dag-cli-test")
	t.Setenv("GIT_COMMITTER_EMAIL", "dag-cli-test@example.com")

	repoDir = t.TempDir()
	runGit := func(args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("# cli test\n"), 0o644); err != nil {
		t.Fatalf("write README: %v", err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "initial")

	dataDir = filepath.Join(repoDir, ".dag")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatalf("mkdir .dag: %v", err)
	}
	return repoDir, dataDir
}

func TestCLIRunAndRunWorkerFlagValidation(t *testing.T) {
	gf := &globalFlags{DataDir: filepath.Join(t.TempDir(), ".dag")}

	// 1. dag run with neither plan.yaml nor --graph
	cmd := cmdRun(gf)
	cmd.SetArgs([]string{})
	err := cmd.Execute()
	var vErr *model.ValidationError
	if !errors.As(err, &vErr) {
		t.Fatalf("expected ValidationError for missing plan/graph, got %v", err)
	}

	// 2. dag run with --concurrency 0
	cmd = cmdRun(gf)
	cmd.SetArgs([]string{"--graph", "g1", "--concurrency", "0"})
	err = cmd.Execute()
	if !errors.As(err, &vErr) {
		t.Fatalf("expected ValidationError for --concurrency 0, got %v", err)
	}

	// 3. dag run-worker with invalid --role
	wCmd := cmdRunWorker(gf)
	wCmd.SetArgs([]string{"--role", "invalid-role"})
	err = wCmd.Execute()
	if !errors.As(err, &vErr) {
		t.Fatalf("expected ValidationError for invalid --role, got %v", err)
	}

	// 4. dag run-worker with invalid --tier
	wCmd = cmdRunWorker(gf)
	wCmd.SetArgs([]string{"--tier", "ultra"})
	err = wCmd.Execute()
	if !errors.As(err, &vErr) {
		t.Fatalf("expected ValidationError for invalid --tier, got %v", err)
	}
}

func TestCLIRun_InProcessAndServe(t *testing.T) {
	repoDir, dataDir := initCLITempGitRepo(t)

	planYAML := `title: CLI Run Test
strict_scopes: true
nodes:
  - id: step-code
    title: Write hello.txt
    kind: code
    goal: Create hello.txt inside worktree
    outputs:
      - name: code
        type: git_tree
    code_workspace:
      mode: worktree
      write_scope:
        - hello.txt
    execution:
      min_tier: fast
      max_retries: 2
      timeout_sec: 30
    verification:
      deterministic:
        - id: scope
          type: diff_scope
  - id: step-gen
    title: Emit result json
    kind: generic
    goal: Write result json
    outputs:
      - name: result
        type: json
    execution:
      min_tier: standard
      max_retries: 2
      timeout_sec: 30
edges:
  - from: step-code
    to: step-gen
    kind: ORDER
`
	planPath := filepath.Join(t.TempDir(), "cli-plan.yaml")
	if err := os.WriteFile(planPath, []byte(planYAML), 0o644); err != nil {
		t.Fatalf("write plan: %v", err)
	}

	scriptPath := filepath.Join(t.TempDir(), "cli-agent.sh")
	script := strings.ReplaceAll(`#!/bin/sh
set -eu
PROMPT="$(cat)"
NODE_ID="$(printf '%s\n' "$PROMPT" | sed -n 's/^- \*\*Node ID:\*\* <BT>\([^<BT>]*\)<BT>$/\1/p' | head -n 1)"
case "$NODE_ID" in
  step-code)
    printf 'hello from cli\n' > hello.txt
    printf '{"final_text":"step-code ok","input_tokens":50,"output_tokens":15,"cost_usd":0.002}\n'
    ;;
  step-gen)
    OUT_RES="$(printf '%s\n' "$PROMPT" | sed -n 's/^- <BT>result<BT> .* write to <BT>\([^<BT>]*\)<BT>$/\1/p' | head -n 1)"
    printf '{"ok":true}\n' > "$OUT_RES"
    printf '{"final_text":"step-gen ok","input_tokens":40,"output_tokens":10,"cost_usd":0.001}\n'
    ;;
  *)
    echo "unexpected node: $NODE_ID" >&2
    exit 1
    ;;
esac
`, "<BT>", "`")
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}

	gf := &globalFlags{DataDir: dataDir, JSON: true}

	// 1. In-process mode (without --serve)
	out, err := captureStdout(t, func() error {
		cmd := cmdRun(gf)
		cmd.SetArgs([]string{
			planPath,
			"--graph", "cli-inproc",
			"--repo", repoDir,
			"-j", "2",
			"--runtime", "exec",
			"--cmd", scriptPath,
			"--timeout", "30s",
		})
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("dag run (in-process) failed: %v\nstdout: %s", err, out)
	}
	var sumInProc runner.PoolSummary
	if err := json.Unmarshal([]byte(out), &sumInProc); err != nil {
		t.Fatalf("unmarshal in-process summary: %v\n%s", err, out)
	}
	if sumInProc.Status != runner.PoolStatusDone || sumInProc.DoneNodes != 2 || sumInProc.TotalNodes != 2 {
		t.Fatalf("unexpected in-process summary: %+v", sumInProc)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "daemon.json")); !os.IsNotExist(err) {
		t.Fatalf("expected no daemon.json in pure in-process mode")
	}

	// 2. Ephemeral server mode (with --serve --port 0)
	out, err = captureStdout(t, func() error {
		cmd := cmdRun(gf)
		cmd.SetArgs([]string{
			planPath,
			"--graph", "cli-serve",
			"--repo", repoDir,
			"-j", "2",
			"--runtime", "exec",
			"--cmd", scriptPath,
			"--serve",
			"--port", "0",
			"--timeout", "30s",
		})
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("dag run --serve failed: %v\nstdout: %s", err, out)
	}
	var sumServe runner.PoolSummary
	if err := json.Unmarshal([]byte(out), &sumServe); err != nil {
		t.Fatalf("unmarshal --serve summary: %v\n%s", err, out)
	}
	if sumServe.Status != runner.PoolStatusDone || sumServe.DoneNodes != 2 || sumServe.TotalNodes != 2 {
		t.Fatalf("unexpected --serve summary: %+v", sumServe)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "daemon.json")); !os.IsNotExist(err) {
		t.Fatalf("expected ephemeral daemon.json to be cleaned up after dag run --serve")
	}
}

func TestCLIRunWorker_Once(t *testing.T) {
	ctx := context.Background()
	_, dataDir := initCLITempGitRepo(t)

	// Seed a single-node generic graph directly in SQLite.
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
	if _, err := eng.ApplyPlan(ctx, "g-worker-cli", "", "orchestrator", model.PlanSpec{
		Title: "Single Worker CLI Test",
		Nodes: []model.Contract{
			{
				ID:   "only-node",
				Kind: model.NodeKindGeneric,
				Goal: "Emit output text",
				Execution: model.ExecutionSpec{
					MinTier:    model.TierFast,
					MaxRetries: 2,
					TimeoutSec: 20,
				},
			},
		},
	}); err != nil {
		_ = st.Close()
		t.Fatalf("ApplyPlan: %v", err)
	}
	_ = st.Close()

	gf := &globalFlags{DataDir: dataDir}
	wCmd := cmdRunWorker(gf)
	wCmd.SetArgs([]string{
		"--graph", "g-worker-cli",
		"--role", "executor",
		"--tier", "fast",
		"--runtime", "exec",
		"--cmd", `printf '{"final_text":"worker done","input_tokens":10,"output_tokens":5,"cost_usd":0.001}\n'`,
		"--once",
		"--wait", "5s",
	})
	if err := wCmd.Execute(); err != nil {
		t.Fatalf("dag run-worker --once failed: %v", err)
	}

	// Verify node transitioned to DONE.
	st2, err := store.OpenSQLite(filepath.Join(dataDir, "dag.db"))
	if err != nil {
		t.Fatalf("reopen sqlite: %v", err)
	}
	defer st2.Close()
	blobs2, err := artifacts.NewStore(dataDir)
	if err != nil {
		t.Fatalf("artifacts.NewStore: %v", err)
	}
	eng2 := engine.New(st2, blobs2, gitws.NewManager(), verify.NewRunner(), dataDir)
	snap, err := eng2.GetSnapshot(ctx, "g-worker-cli")
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if len(snap.Nodes) != 1 || snap.Nodes[0].State != model.StateDone {
		t.Fatalf("expected only-node to be DONE, got %+v", snap.Nodes)
	}
	outs, err := eng2.ListNodeOutputs(ctx, "g-worker-cli", "only-node")
	if err != nil || len(outs) == 0 {
		t.Fatalf("expected node_outputs for only-node, err=%v len=%d", err, len(outs))
	}
	raw, err := blobs2.GetBytes(outs[0].ArtifactID)
	if err != nil || !strings.Contains(string(raw), "worker done") {
		t.Fatalf("expected worker done in output blob, err=%v raw=%q", err, string(raw))
	}
}
