package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/mcp"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
)

func TestMCPStdioClaimAndCompleteNode(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(dir, "dag.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	blobs, _ := artifacts.NewStore(dir)
	eng := engine.New(st, blobs, gitws.NewManager(), verify.NewRunner(), dir)
	rtr := router.New(eng)

	_, err = eng.ApplyPlan(ctx, "g-mcp", "", "orchestrator", model.PlanSpec{
		Title: "MCP Test",
		Nodes: []model.Contract{{
			ID:      "task-1",
			Kind:    model.NodeKindGeneric,
			Goal:    "Answer via MCP",
			Outputs: []model.OutputSpec{{Name: "answer", Type: model.ArtifactTypeText}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	srv := mcp.NewServer(&mcp.Backend{Engine: eng, Router: rtr})

	// Step 1: initialize + tools/list + dag_claim
	in1 := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"dag_claim","arguments":{"graph_id":"g-mcp","worker_id":"mcp-agent","tier":"standard"}}}`,
	}, "\n") + "\n"

	var out1 bytes.Buffer
	if err := srv.ServeStdio(ctx, strings.NewReader(in1), &out1); err != nil {
		t.Fatalf("ServeStdio 1: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out1.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 JSON-RPC responses, got %d:\n%s", len(lines), out1.String())
	}

	// Extract lease_id and fencing_token from response #3
	var rpc3 struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[2]), &rpc3); err != nil {
		t.Fatalf("unmarshal claim response: %v", err)
	}
	if rpc3.Result.IsError || len(rpc3.Result.Content) == 0 {
		t.Fatalf("expected successful dag_claim, got %s", lines[2])
	}
	var claimResp router.ClaimResponse
	if err := json.Unmarshal([]byte(rpc3.Result.Content[0].Text), &claimResp); err != nil {
		t.Fatalf("unmarshal claim payload: %v", err)
	}

	// Step 2: dag_submit via MCP
	submitReq, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "dag_submit",
			"arguments": map[string]any{
				"lease_id":      claimResp.Lease.LeaseID,
				"fencing_token": claimResp.Lease.FencingToken,
				"artifacts": []map[string]any{
					{"name": "answer", "type": "text", "text": "completed via MCP!"},
				},
			},
		},
	})
	var out2 bytes.Buffer
	if err := srv.ServeStdio(ctx, bytes.NewReader(append(submitReq, '\n')), &out2); err != nil {
		t.Fatalf("ServeStdio 2: %v", err)
	}

	snap, _ := eng.GetSnapshot(ctx, "g-mcp")
	if snap.Nodes[0].State != model.StateDone {
		t.Fatalf("expected task-1 DONE after MCP submit, got %s", snap.Nodes[0].State)
	}
}
