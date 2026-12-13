package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
)

func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	orig := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stdout = w
	runErr := fn()
	_ = w.Close()
	os.Stdout = orig
	var buf bytes.Buffer
	_, _ = io.Copy(&buf, r)
	_ = r.Close()
	return buf.String(), runErr
}

func TestCLIVersionsStatusInspectAndRestore(t *testing.T) {
	ctx := context.Background()
	dataDir := filepath.Join(t.TempDir(), ".dag")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}

	st, err := store.OpenSQLite(filepath.Join(dataDir, "dag.db"))
	if err != nil {
		t.Fatal(err)
	}
	blobs, err := artifacts.NewStore(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(st, blobs, gitws.NewManager(), verify.NewRunner(), dataDir)

	if _, err := eng.ApplyPlan(ctx, "g-cli", "", "orchestrator", model.PlanSpec{
		Title: "CLI v1",
		Nodes: []model.Contract{
			{ID: "a", Kind: model.NodeKindGeneric, Goal: "goal a v1"},
		},
	}); err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}
	if _, err := eng.Mutate(ctx, "g-cli", "cli", model.MutateRequest{
		ExpectedVersion: 1,
		Operations: []model.MutationOp{
			{Op: model.OpEditGraph, Title: "CLI v2"},
			{Op: model.OpAddNode, Contract: &model.Contract{ID: "b", Kind: model.NodeKindGeneric, Goal: "goal b v2"}},
		},
	}); err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	_ = st.Close()

	gf := &globalFlags{DataDir: dataDir, JSON: true}

	// 1. `dag status --graph g-cli --version 1 --json`
	out, err := captureStdout(t, func() error {
		cmd := cmdStatus(gf)
		cmd.SetArgs([]string{"--graph", "g-cli", "--version", "1"})
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("status --version 1: %v", err)
	}
	var snap1 model.GraphSnapshot
	if err := json.Unmarshal([]byte(out), &snap1); err != nil {
		t.Fatalf("unmarshal status output: %v\n%s", err, out)
	}
	if snap1.Graph.Version != 1 || snap1.Graph.Title != "CLI v1" || len(snap1.Nodes) != 1 {
		t.Fatalf("unexpected status --version 1 snapshot: %+v", snap1)
	}

	// 2. `dag inspect a --graph g-cli --version 1 --json`
	out, err = captureStdout(t, func() error {
		cmd := cmdInspect(gf)
		cmd.SetArgs([]string{"a", "--graph", "g-cli", "--version", "1"})
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("inspect --version 1: %v", err)
	}
	var insp struct {
		GraphVersion int64      `json:"graph_version"`
		Node         model.Node `json:"node"`
	}
	if err := json.Unmarshal([]byte(out), &insp); err != nil {
		t.Fatalf("unmarshal inspect output: %v\n%s", err, out)
	}
	if insp.GraphVersion != 1 || insp.Node.NodeID != "a" {
		t.Fatalf("unexpected inspect --version 1 output: %+v", insp)
	}

	// 3. `dag versions --graph g-cli --json`
	out, err = captureStdout(t, func() error {
		cmd := cmdVersions(gf)
		cmd.SetArgs([]string{"--graph", "g-cli"})
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("versions list: %v", err)
	}
	var vList struct {
		GraphID        string                      `json:"graph_id"`
		CurrentVersion int64                       `json:"current_version"`
		Versions       []model.GraphVersionSummary `json:"versions"`
	}
	if err := json.Unmarshal([]byte(out), &vList); err != nil {
		t.Fatalf("unmarshal versions output: %v\n%s", err, out)
	}
	if vList.CurrentVersion != 2 || len(vList.Versions) != 2 {
		t.Fatalf("unexpected versions list: %+v", vList)
	}

	// 4. `dag versions restore 1 --graph g-cli --expected-version 2 --on-active PREEMPT --json`
	out, err = captureStdout(t, func() error {
		cmd := cmdVersions(gf)
		cmd.SetArgs([]string{"restore", "1", "--graph", "g-cli", "--expected-version", "2", "--on-active", "PREEMPT"})
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("versions restore 1: %v", err)
	}
	var mRes model.MutateResult
	if err := json.Unmarshal([]byte(out), &mRes); err != nil {
		t.Fatalf("unmarshal restore output: %v\n%s", err, out)
	}
	if mRes.NewVersion != 3 {
		t.Fatalf("expected restored version 3, got %d", mRes.NewVersion)
	}
}
