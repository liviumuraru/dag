package mcp_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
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
	"github.com/liviumuraru/dag/internal/mcp"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
	"github.com/liviumuraru/dag/internal/server"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
)

// inProcessTransport invokes an http.Handler directly without binding TCP sockets.
type inProcessTransport struct {
	handler http.Handler
}

func (rt *inProcessTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	// Clone body safely for handler consumption.
	var body io.Reader
	if req.Body != nil {
		raw, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(raw)
	}
	clone := httptest.NewRequest(req.Method, req.URL.String(), body).WithContext(req.Context())
	clone.Header = req.Header.Clone()
	rt.handler.ServeHTTP(rec, clone)
	return rec.Result(), nil
}

type testEnv struct {
	dir string
	eng *engine.Engine
	rtr *router.Router
	srv *mcp.Server
}

func newTestEnv(t *testing.T, useClient bool) *testEnv {
	t.Helper()
	dir := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(dir, "dag.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	blobs, err := artifacts.NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(st, blobs, gitws.NewManager(), verify.NewRunner(), dir)
	rtr := router.New(eng)

	var backend *mcp.Backend
	if useClient {
		apiSrv := server.New(eng, rtr, "", false)
		c := client.New("http://dag.local", "")
		c.HTTP = &http.Client{Transport: &inProcessTransport{handler: apiSrv.Handler()}}
		backend = &mcp.Backend{Client: c}
	} else {
		backend = &mcp.Backend{Engine: eng, Router: rtr, DataDir: dir}
	}
	return &testEnv{
		dir: dir,
		eng: eng,
		rtr: rtr,
		srv: mcp.NewServer(backend),
	}
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func callRPC(t *testing.T, srv *mcp.Server, method string, params any) rpcEnvelope {
	t.Helper()
	reqBytes, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), bytes.NewReader(append(reqBytes, '\n')), &out); err != nil {
		t.Fatalf("ServeStdio(%s): %v", method, err)
	}
	var env rpcEnvelope
	if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &env); err != nil {
		t.Fatalf("unmarshal rpc response (%s): %v\nraw: %s", method, err, out.String())
	}
	return env
}

func callTool(t *testing.T, srv *mcp.Server, name string, args map[string]any) (string, bool) {
	t.Helper()
	env := callRPC(t, srv, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if env.Error != nil {
		t.Fatalf("unexpected RPC error calling tool %s: code=%d msg=%s", name, env.Error.Code, env.Error.Message)
	}
	var res struct {
		IsError bool `json:"isError"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(env.Result, &res); err != nil {
		t.Fatalf("unmarshal tool result %s: %v", name, err)
	}
	if len(res.Content) == 0 {
		t.Fatalf("empty content for tool %s", name)
	}
	return res.Content[0].Text, res.IsError
}

func TestMCPStdioClaimAndCompleteNode(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, false)

	_, err := env.eng.ApplyPlan(ctx, "g-mcp", "", "orchestrator", model.PlanSpec{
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

	// Step 1: initialize (protocol negotiation) + tools/list + dag_claim
	in1 := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"dag_claim","arguments":{"graph_id":"g-mcp","worker_id":"mcp-agent","tier":"standard"}}}`,
	}, "\n") + "\n"

	var out1 bytes.Buffer
	if err := env.srv.ServeStdio(ctx, strings.NewReader(in1), &out1); err != nil {
		t.Fatalf("ServeStdio 1: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out1.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 JSON-RPC responses, got %d:\n%s", len(lines), out1.String())
	}

	// Verify negotiated protocolVersion & capabilities (tools + resources)
	var initResp struct {
		Result struct {
			ProtocolVersion string `json:"protocolVersion"`
			Capabilities    struct {
				Tools     map[string]any `json:"tools"`
				Resources struct {
					Subscribe   bool `json:"subscribe"`
					ListChanged bool `json:"listChanged"`
				} `json:"resources"`
			} `json:"capabilities"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &initResp); err != nil {
		t.Fatalf("unmarshal initialize: %v", err)
	}
	if initResp.Result.ProtocolVersion != "2024-11-05" {
		t.Fatalf("expected negotiated protocolVersion 2024-11-05, got %q", initResp.Result.ProtocolVersion)
	}
	if initResp.Result.Capabilities.Tools == nil {
		t.Fatalf("expected tools capability in initialize")
	}

	// Default protocolVersion should be 2025-03-26
	initDef := callRPC(t, env.srv, "initialize", map[string]any{})
	var initDefRes struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	_ = json.Unmarshal(initDef.Result, &initDefRes)
	if initDefRes.ProtocolVersion != "2025-03-26" {
		t.Fatalf("expected default protocolVersion 2025-03-26, got %q", initDefRes.ProtocolVersion)
	}

	// Verify all 20 tools are advertised in tools/list
	var listResp struct {
		Result struct {
			Tools []struct {
				Name        string         `json:"name"`
				InputSchema map[string]any `json:"inputSchema"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &listResp); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	toolSet := make(map[string]bool)
	for _, tl := range listResp.Result.Tools {
		toolSet[tl.Name] = true
		if tl.InputSchema == nil {
			t.Fatalf("tool %q missing inputSchema", tl.Name)
		}
	}
	expectedTools := []string{
		"dag_status", "dag_inspect", "dag_claim", "dag_heartbeat", "dag_get_artifact",
		"dag_submit", "dag_verify_report", "dag_mutate", "dag_fail",
		"dag_plan_apply", "dag_split", "dag_invalidate", "dag_pause", "dag_resume",
		"dag_approve", "dag_reject", "dag_git_apply", "dag_outputs", "dag_versions", "dag_config",
	}
	for _, name := range expectedTools {
		if !toolSet[name] {
			t.Fatalf("missing tool %q in tools/list", name)
		}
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

	// Step 2: dag_submit via MCP with agent_output & agent_output_summary
	submitText, isErr := callTool(t, env.srv, "dag_submit", map[string]any{
		"lease_id":             claimResp.Lease.LeaseID,
		"fencing_token":        claimResp.Lease.FencingToken,
		"agent_output":         "Full private executor transcript for task-1",
		"agent_output_summary": "Executor finished task-1",
		"artifacts": []map[string]any{
			{"name": "answer", "type": "text", "text": "completed via MCP!"},
		},
	})
	if isErr {
		t.Fatalf("dag_submit failed: %s", submitText)
	}

	snap, _ := env.eng.GetSnapshot(ctx, "g-mcp")
	if snap.Nodes[0].State != model.StateDone {
		t.Fatalf("expected task-1 DONE after MCP submit, got %s", snap.Nodes[0].State)
	}
	outputs, err := env.eng.ListNodeOutputs(ctx, "g-mcp", "task-1")
	if err != nil || len(outputs) != 1 || outputs[0].Summary != "Executor finished task-1" {
		t.Fatalf("expected 1 attached agent output with summary, got err=%v outputs=%+v", err, outputs)
	}
}

func TestMCPOrchestratorToolsAndOCC(t *testing.T) {
	for _, tc := range []struct {
		name      string
		useClient bool
	}{
		{name: "engine_mode", useClient: false},
		{name: "client_mode", useClient: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runOrchestratorToolSuite(t, tc.useClient)
		})
	}
}

func runOrchestratorToolSuite(t *testing.T, useClient bool) {
	t.Helper()
	env := newTestEnv(t, useClient)

	// 1. dag_plan_apply via YAML string
	yamlPlan := `
title: Full Parity Graph
nodes:
  - id: n1
    kind: generic
    goal: Produce seed artifact
    outputs:
      - name: seed
        type: text
    verification:
      semantic:
        required: true
        forbid_same_worker: true
        rubric: Must produce seed
  - id: n2
    kind: generic
    goal: Consume seed
    inputs:
      - name: seed_in
        from_node: n1
        artifact: seed
        type: text
    outputs:
      - name: out2
        type: text
  - id: gate1
    kind: gate
    goal: Human review gate
    verification:
      human_gate:
        required: true
        prompt: Approve release?
edges:
  - from: n1
    to: n2
    kind: DATA
    from_artifact: seed
    to_input: seed_in
  - from: n1
    to: gate1
    kind: ORDER
`
	applyTxt, isErr := callTool(t, env.srv, "dag_plan_apply", map[string]any{
		"graph_id": "g1",
		"plan":     yamlPlan,
		"actor_id": "orch-test",
	})
	if isErr {
		t.Fatalf("dag_plan_apply YAML failed: %s", applyTxt)
	}
	var applyRes model.MutateResult
	if err := json.Unmarshal([]byte(applyTxt), &applyRes); err != nil {
		t.Fatalf("unmarshal apply result: %v", err)
	}
	ver := applyRes.NewVersion

	// Also verify dag_plan_apply accepts JSON object plan
	objTxt, isErr := callTool(t, env.srv, "dag_plan_apply", map[string]any{
		"graph_id": "g-obj",
		"plan": map[string]any{
			"title": "Object Plan",
			"nodes": []map[string]any{{
				"id":   "only",
				"kind": "generic",
				"goal": "Do object plan work",
			}},
		},
	})
	if isErr {
		t.Fatalf("dag_plan_apply JSON object failed: %s", objTxt)
	}

	// 2. dag_status list all graphs (omitting graph_id)
	listTxt, isErr := callTool(t, env.srv, "dag_status", map[string]any{})
	if isErr {
		t.Fatalf("dag_status list failed: %s", listTxt)
	}
	var listGraphsRes struct {
		Graphs []model.Graph `json:"graphs"`
	}
	if err := json.Unmarshal([]byte(listTxt), &listGraphsRes); err != nil || len(listGraphsRes.Graphs) < 2 {
		t.Fatalf("expected >=2 graphs from dag_status, got err=%v txt=%s", err, listTxt)
	}

	// 3. Complete n1 via executor + semantic verifier (with agent_output) and verify isolation on n2 claim
	claim1Txt, isErr := callTool(t, env.srv, "dag_claim", map[string]any{
		"graph_id":  "g1",
		"node_id":   "n1",
		"worker_id": "exec-1",
		"tier":      "standard",
	})
	if isErr {
		t.Fatalf("claim n1 failed: %s", claim1Txt)
	}
	var c1 router.ClaimResponse
	_ = json.Unmarshal([]byte(claim1Txt), &c1)

	sub1Txt, isErr := callTool(t, env.srv, "dag_submit", map[string]any{
		"lease_id":             c1.Lease.LeaseID,
		"fencing_token":        c1.Lease.FencingToken,
		"agent_output":         "SECRET_UPSTREAM_TRANSCRIPT_DO_NOT_LEAK",
		"agent_output_summary": "n1 exec summary",
		"artifacts": []map[string]any{
			{"name": "seed", "type": "text", "text": "seed-value"},
		},
	})
	if isErr {
		t.Fatalf("submit n1 failed: %s", sub1Txt)
	}

	// Semantic verifier claims n1 and submits report with agent_output
	vClaimTxt, isErr := callTool(t, env.srv, "dag_claim", map[string]any{
		"graph_id":  "g1",
		"node_id":   "n1",
		"role":      "verifier",
		"worker_id": "ver-1",
		"tier":      "standard",
	})
	if isErr {
		t.Fatalf("verifier claim n1 failed: %s", vClaimTxt)
	}
	var vc1 router.ClaimResponse
	_ = json.Unmarshal([]byte(vClaimTxt), &vc1)

	vSubTxt, isErr := callTool(t, env.srv, "dag_verify_report", map[string]any{
		"lease_id":             vc1.Lease.LeaseID,
		"fencing_token":        vc1.Lease.FencingToken,
		"agent_output":         "Verifier private review notes",
		"agent_output_summary": "n1 verified ok",
		"report": map[string]any{
			"passed":  true,
			"summary": "looks good",
		},
	})
	if isErr {
		t.Fatalf("dag_verify_report failed: %s", vSubTxt)
	}

	// CRITICAL ISOLATION INVARIANT: claim n2 and ensure upstream node_outputs are NEVER leaked!
	claim2Txt, isErr := callTool(t, env.srv, "dag_claim", map[string]any{
		"graph_id":  "g1",
		"node_id":   "n2",
		"worker_id": "exec-2",
		"tier":      "standard",
	})
	if isErr {
		t.Fatalf("claim n2 failed: %s", claim2Txt)
	}
	if strings.Contains(claim2Txt, "SECRET_UPSTREAM_TRANSCRIPT_DO_NOT_LEAK") ||
		strings.Contains(claim2Txt, "node_outputs") ||
		strings.Contains(claim2Txt, "Verifier private review notes") {
		t.Fatalf("ISOLATION VIOLATION: dag_claim leaked upstream node_outputs:\n%s", claim2Txt)
	}
	var c2 router.ClaimResponse
	_ = json.Unmarshal([]byte(claim2Txt), &c2)
	// Fail n2 cleanly or leave it? Let's complete n2 so graph mutations have predictable states.
	_, isErr = callTool(t, env.srv, "dag_submit", map[string]any{
		"lease_id":      c2.Lease.LeaseID,
		"fencing_token": c2.Lease.FencingToken,
		"artifacts":     []map[string]any{{"name": "out2", "type": "text", "text": "done-n2"}},
	})
	if isErr {
		t.Fatalf("submit n2 failed")
	}

	// 4. dag_outputs: attach, list, get (latest & filtered) + dag_inspect with include_outputs
	attTxt, isErr := callTool(t, env.srv, "dag_outputs", map[string]any{
		"graph_id":  "g1",
		"node_id":   "n2",
		"action":    "attach",
		"attempt":   1,
		"role":      "executor",
		"worker_id": "exec-2",
		"summary":   "manual audit note",
		"text":      "Detailed audit output for n2",
	})
	if isErr {
		t.Fatalf("dag_outputs attach failed: %s", attTxt)
	}

	outListTxt, isErr := callTool(t, env.srv, "dag_outputs", map[string]any{
		"graph_id": "g1",
		"node_id":  "n1",
		"action":   "list",
	})
	if isErr {
		t.Fatalf("dag_outputs list failed: %s", outListTxt)
	}
	var outList struct {
		Outputs []model.NodeOutput `json:"outputs"`
	}
	if err := json.Unmarshal([]byte(outListTxt), &outList); err != nil || len(outList.Outputs) < 2 {
		t.Fatalf("expected >=2 outputs on n1 (executor + verifier), got err=%v txt=%s", err, outListTxt)
	}

	outGetTxt, isErr := callTool(t, env.srv, "dag_outputs", map[string]any{
		"graph_id": "g1",
		"node_id":  "n2",
		"action":   "get",
		"role":     "executor",
	})
	if isErr || !strings.Contains(outGetTxt, "Detailed audit output for n2") {
		t.Fatalf("dag_outputs get failed: isErr=%v txt=%s", isErr, outGetTxt)
	}

	inspTxt, isErr := callTool(t, env.srv, "dag_inspect", map[string]any{
		"graph_id":        "g1",
		"node_id":         "n2",
		"include_outputs": true,
	})
	if isErr || !strings.Contains(inspTxt, "manual audit note") {
		t.Fatalf("dag_inspect include_outputs failed: isErr=%v txt=%s", isErr, inspTxt)
	}

	// 5. OCC enforcement on dag_pause / dag_resume
	stalePause, isErr := callTool(t, env.srv, "dag_pause", map[string]any{
		"graph_id":         "g1",
		"expected_version": ver + 99,
		"all":              true,
	})
	if !isErr || !strings.Contains(stalePause, "OCC_CONFLICT") {
		t.Fatalf("expected OCC_CONFLICT on stale dag_pause, got isErr=%v txt=%s", isErr, stalePause)
	}
	// Missing expected_version must also fail (never silently bypass OCC)
	_, isErr = callTool(t, env.srv, "dag_pause", map[string]any{
		"graph_id": "g1",
		"all":      true,
	})
	if !isErr {
		t.Fatalf("expected error when expected_version is omitted on dag_pause")
	}

	pauseTxt, isErr := callTool(t, env.srv, "dag_pause", map[string]any{
		"graph_id":         "g1",
		"expected_version": ver,
		"all":              true,
	})
	if isErr {
		t.Fatalf("dag_pause failed: %s", pauseTxt)
	}
	var mRes model.MutateResult
	_ = json.Unmarshal([]byte(pauseTxt), &mRes)
	ver = mRes.NewVersion

	// Stale dag_resume fails OCC, valid dag_resume succeeds
	_, isErr = callTool(t, env.srv, "dag_resume", map[string]any{
		"graph_id":         "g1",
		"expected_version": ver - 1,
		"all":              true,
	})
	if !isErr {
		t.Fatalf("expected OCC failure on stale dag_resume")
	}
	resTxt, isErr := callTool(t, env.srv, "dag_resume", map[string]any{
		"graph_id":         "g1",
		"expected_version": ver,
		"all":              true,
	})
	if isErr {
		t.Fatalf("dag_resume failed: %s", resTxt)
	}
	_ = json.Unmarshal([]byte(resTxt), &mRes)
	ver = mRes.NewVersion

	// 6. dag_approve & dag_reject on gate1 (gate1 should now be AWAITING_HUMAN since n1 is DONE)
	_, isErr = callTool(t, env.srv, "dag_approve", map[string]any{
		"graph_id":         "g1",
		"node_id":          "gate1",
		"expected_version": ver - 1,
	})
	if !isErr {
		t.Fatalf("expected OCC failure on stale dag_approve")
	}
	// Reject gate1 first with valid version
	rejTxt, isErr := callTool(t, env.srv, "dag_reject", map[string]any{
		"graph_id":         "g1",
		"node_id":          "gate1",
		"expected_version": ver,
		"reason":           "needs second pass",
	})
	if isErr {
		t.Fatalf("dag_reject failed: %s", rejTxt)
	}
	_ = json.Unmarshal([]byte(rejTxt), &mRes)
	ver = mRes.NewVersion

	// Add a second human gate to test dag_approve
	addGateTxt, isErr := callTool(t, env.srv, "dag_mutate", map[string]any{
		"graph_id":         "g1",
		"expected_version": ver,
		"operations": []map[string]any{{
			"op": "ADD_NODE",
			"contract": map[string]any{
				"id":   "gate2",
				"kind": "gate",
				"goal": "Second approval gate",
				"verification": map[string]any{
					"human_gate": map[string]any{"required": true, "prompt": "Ship it?"},
				},
			},
		}},
	})
	if isErr {
		t.Fatalf("add gate2 failed: %s", addGateTxt)
	}
	_ = json.Unmarshal([]byte(addGateTxt), &mRes)
	ver = mRes.NewVersion

	appTxt, isErr := callTool(t, env.srv, "dag_approve", map[string]any{
		"graph_id":         "g1",
		"node_id":          "gate2",
		"expected_version": ver,
	})
	if isErr {
		t.Fatalf("dag_approve failed: %s", appTxt)
	}
	_ = json.Unmarshal([]byte(appTxt), &mRes)
	ver = mRes.NewVersion

	// 7. dag_invalidate (stale fails OCC, valid succeeds)
	_, isErr = callTool(t, env.srv, "dag_invalidate", map[string]any{
		"graph_id":         "g1",
		"node_id":          "n2",
		"expected_version": ver - 1,
		"reason":           "stale check",
	})
	if !isErr {
		t.Fatalf("expected OCC failure on stale dag_invalidate")
	}
	invTxt, isErr := callTool(t, env.srv, "dag_invalidate", map[string]any{
		"graph_id":         "g1",
		"node_id":          "n2",
		"expected_version": ver,
		"reason":           "rerun n2",
	})
	if isErr {
		t.Fatalf("dag_invalidate failed: %s", invTxt)
	}
	_ = json.Unmarshal([]byte(invTxt), &mRes)
	ver = mRes.NewVersion

	// 8. dag_split on n2 (stale fails OCC, valid splits into n2a -> n2b)
	_, isErr = callTool(t, env.srv, "dag_split", map[string]any{
		"graph_id":         "g1",
		"node_id":          "n2",
		"expected_version": ver - 1,
		"sub_nodes": []map[string]any{
			{"id": "n2a", "kind": "generic", "goal": "part a"},
		},
	})
	if !isErr {
		t.Fatalf("expected OCC failure on stale dag_split")
	}
	splitTxt, isErr := callTool(t, env.srv, "dag_split", map[string]any{
		"graph_id":         "g1",
		"node_id":          "n2",
		"expected_version": ver,
		"sub_nodes": []map[string]any{
			{
				"id":   "n2a",
				"kind": "generic",
				"goal": "part a",
				"inputs": []map[string]any{
					{"name": "seed_in", "from_node": "n1", "artifact": "seed", "type": "text"},
				},
				"outputs": []map[string]any{
					{"name": "mid", "type": "text"},
				},
			},
			{
				"id":   "n2b",
				"kind": "generic",
				"goal": "part b",
				"inputs": []map[string]any{
					{"name": "mid_in", "from_node": "n2a", "artifact": "mid", "type": "text"},
				},
				"outputs": []map[string]any{
					{"name": "out2", "type": "text"},
				},
			},
		},
		"internal_edges": []map[string]any{
			{"from": "n2a", "to": "n2b", "kind": "DATA", "from_artifact": "mid", "to_input": "mid_in"},
		},
		"in_map":  map[string]string{"seed_in": "n2a:seed_in"},
		"out_map": map[string]string{"out2": "n2b:out2"},
	})
	if isErr {
		t.Fatalf("dag_split failed: %s", splitTxt)
	}
	_ = json.Unmarshal([]byte(splitTxt), &mRes)
	ver = mRes.NewVersion

	// 9. dag_versions: list, get historical snapshot, dag_status version, dag_inspect version, restore with OCC
	vListTxt, isErr := callTool(t, env.srv, "dag_versions", map[string]any{
		"graph_id": "g1",
		"action":   "list",
	})
	if isErr {
		t.Fatalf("dag_versions list failed: %s", vListTxt)
	}
	var vList struct {
		CurrentVersion int64                       `json:"current_version"`
		Versions       []model.GraphVersionSummary `json:"versions"`
	}
	if err := json.Unmarshal([]byte(vListTxt), &vList); err != nil || len(vList.Versions) < 2 || vList.CurrentVersion != ver {
		t.Fatalf("unexpected dag_versions list: err=%v current=%d want=%d len=%d", err, vList.CurrentVersion, ver, len(vList.Versions))
	}

	vGetTxt, isErr := callTool(t, env.srv, "dag_versions", map[string]any{
		"graph_id": "g1",
		"action":   "get",
		"version":  1,
	})
	if isErr || !strings.Contains(vGetTxt, `"node_id": "n2"`) {
		t.Fatalf("dag_versions get v1 failed: isErr=%v txt=%s", isErr, vGetTxt)
	}

	// Historical dag_status & dag_inspect
	histStatusTxt, isErr := callTool(t, env.srv, "dag_status", map[string]any{
		"graph_id": "g1",
		"version":  1,
	})
	if isErr || !strings.Contains(histStatusTxt, `"node_id": "n2"`) {
		t.Fatalf("dag_status version=1 failed: isErr=%v", isErr)
	}
	histInspTxt, isErr := callTool(t, env.srv, "dag_inspect", map[string]any{
		"graph_id": "g1",
		"node_id":  "n2",
		"version":  1,
	})
	if isErr || !strings.Contains(histInspTxt, `"node_id": "n2"`) {
		t.Fatalf("dag_inspect version=1 failed: isErr=%v txt=%s", isErr, histInspTxt)
	}

	// Restore v1: stale expected_version MUST fail OCC
	staleRest, isErr := callTool(t, env.srv, "dag_versions", map[string]any{
		"graph_id":         "g1",
		"action":           "restore",
		"version":          1,
		"expected_version": ver - 1,
	})
	if !isErr || !strings.Contains(staleRest, "OCC_CONFLICT") {
		t.Fatalf("expected OCC_CONFLICT on stale dag_versions restore, got isErr=%v txt=%s", isErr, staleRest)
	}
	restTxt, isErr := callTool(t, env.srv, "dag_versions", map[string]any{
		"graph_id":         "g1",
		"action":           "restore",
		"version":          1,
		"expected_version": ver,
	})
	if isErr {
		t.Fatalf("dag_versions restore failed: %s", restTxt)
	}
	_ = json.Unmarshal([]byte(restTxt), &mRes)
	if mRes.NewVersion != ver+1 {
		t.Fatalf("expected restored version %d, got %d", ver+1, mRes.NewVersion)
	}

	// 10. dag_config: get default serve_port=7474, set serve_port + tier_agents, verify persisted
	cfgGetTxt, isErr := callTool(t, env.srv, "dag_config", map[string]any{"action": "get"})
	if isErr {
		t.Fatalf("dag_config get failed: %s", cfgGetTxt)
	}
	var cfg config.Config
	if err := json.Unmarshal([]byte(cfgGetTxt), &cfg); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}
	if cfg.ServePort != config.DefaultServePort {
		t.Fatalf("expected default serve_port %d, got %d", config.DefaultServePort, cfg.ServePort)
	}

	cfgSetTxt, isErr := callTool(t, env.srv, "dag_config", map[string]any{
		"action":     "set",
		"serve_port": 8484,
		"tier_agents": map[string]any{
			"standard": map[string]any{
				"runtime":            "agy",
				"model":              "custom-model",
				"shadow_usd_per_run": 0.12,
			},
		},
	})
	if isErr {
		t.Fatalf("dag_config set failed: %s", cfgSetTxt)
	}
	var updatedCfg config.Config
	_ = json.Unmarshal([]byte(cfgSetTxt), &updatedCfg)
	if updatedCfg.ServePort != 8484 {
		t.Fatalf("expected updated serve_port 8484, got %d", updatedCfg.ServePort)
	}
	if updatedCfg.TierAgents["standard"].Model != "custom-model" || updatedCfg.TierAgents["standard"].ShadowUSDPerRun != 0.12 {
		t.Fatalf("expected updated tier_agents, got %+v", updatedCfg.TierAgents["standard"])
	}
	// Verify invalid serve_port rejected
	_, isErr = callTool(t, env.srv, "dag_config", map[string]any{
		"action":     "set",
		"serve_port": 70000,
	})
	if !isErr {
		t.Fatalf("expected error for out-of-range serve_port")
	}

	// 11. dag_git_apply against a temporary git repo with a dag-out/<graph> branch
	repoDir := initTempGitRepo(t)
	runGit(t, repoDir, "checkout", "-b", "dag-out/g-git")
	if err := os.WriteFile(filepath.Join(repoDir, "applied.txt"), []byte("hello from dag-out\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repoDir, "add", "applied.txt")
	runGit(t, repoDir, "commit", "-m", "dag output commit")
	runGit(t, repoDir, "checkout", "main")

	_, isErr = callTool(t, env.srv, "dag_plan_apply", map[string]any{
		"graph_id":  "g-git",
		"repo_root": repoDir,
		"plan": map[string]any{
			"title": "Git Apply Test",
			"nodes": []map[string]any{{"id": "c1", "kind": "generic", "goal": "noop"}},
		},
	})
	if isErr {
		t.Fatalf("dag_plan_apply g-git failed")
	}
	gitApplyTxt, isErr := callTool(t, env.srv, "dag_git_apply", map[string]any{
		"graph_id": "g-git",
	})
	if isErr {
		t.Fatalf("dag_git_apply failed: %s", gitApplyTxt)
	}
	appliedBytes, err := os.ReadFile(filepath.Join(repoDir, "applied.txt"))
	if err != nil || strings.TrimSpace(string(appliedBytes)) != "hello from dag-out" {
		t.Fatalf("expected applied.txt on main after dag_git_apply, got err=%v content=%q", err, string(appliedBytes))
	}
}

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	runGit(t, dir, "init", "-b", "main")
	runGit(t, dir, "config", "user.email", "test@example.com")
	runGit(t, dir, "config", "user.name", "DAG Test")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "add", "README.md")
	runGit(t, dir, "commit", "-m", "initial")
	return dir
}

func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
}

func TestMCPResourcesReadOnly(t *testing.T) {
	for _, tc := range []struct {
		name      string
		useClient bool
	}{
		{name: "engine_mode", useClient: false},
		{name: "client_mode", useClient: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runResourcesSuite(t, tc.useClient)
		})
	}
}

func runResourcesSuite(t *testing.T, useClient bool) {
	t.Helper()
	ctx := context.Background()
	env := newTestEnv(t, useClient)

	_, err := env.eng.ApplyPlan(ctx, "g-res", "", "orchestrator", model.PlanSpec{
		Title: "Resource Graph",
		Nodes: []model.Contract{{
			ID:      "r1",
			Kind:    model.NodeKindGeneric,
			Goal:    "Produce resource artifact",
			Outputs: []model.OutputSpec{{Name: "doc", Type: model.ArtifactTypeText}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Mutate to create version 2 so we can read historical v1
	_, err = env.eng.Mutate(ctx, "g-res", "orchestrator", model.MutateRequest{
		ExpectedVersion: 1,
		Operations: []model.MutationOp{{
			Op:    model.OpEditGraph,
			Title: "Resource Graph v2",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Put both a UTF-8 text artifact and a binary artifact
	textHash, _, _, err := env.eng.BlobStore.PutBytes([]byte("hello resource world"))
	if err != nil {
		t.Fatal(err)
	}
	binPayload := []byte{0x00, 0xff, 0x10, 0x89, 0x50, 0x4e, 0x47}
	binHash, _, _, err := env.eng.BlobStore.PutBytes(binPayload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.eng.AttachNodeOutput(ctx, "g-res", "r1", 1, model.LeaseRoleExecutor, "w1", "r1 summary", []byte("r1 transcript"), ""); err != nil {
		t.Fatal(err)
	}

	// 1. resources/templates/list
	tmplEnv := callRPC(t, env.srv, "resources/templates/list", map[string]any{})
	if tmplEnv.Error != nil {
		t.Fatalf("resources/templates/list error: %+v", tmplEnv.Error)
	}
	var tmplRes struct {
		ResourceTemplates []struct {
			URITemplate string `json:"uriTemplate"`
		} `json:"resourceTemplates"`
	}
	_ = json.Unmarshal(tmplEnv.Result, &tmplRes)
	tmplSet := make(map[string]bool)
	for _, rt := range tmplRes.ResourceTemplates {
		tmplSet[rt.URITemplate] = true
	}
	for _, want := range []string{
		"dag://graphs",
		"dag://graphs/{graph_id}",
		"dag://graphs/{graph_id}/versions",
		"dag://graphs/{graph_id}/versions/{version}",
		"dag://graphs/{graph_id}/nodes/{node_id}",
		"dag://artifacts/{hash}",
	} {
		if !tmplSet[want] {
			t.Fatalf("missing resource template %q", want)
		}
	}

	// 2. resources/list
	listEnv := callRPC(t, env.srv, "resources/list", map[string]any{})
	if listEnv.Error != nil {
		t.Fatalf("resources/list error: %+v", listEnv.Error)
	}
	var listRes struct {
		Resources []struct {
			URI string `json:"uri"`
		} `json:"resources"`
	}
	_ = json.Unmarshal(listEnv.Result, &listRes)
	uriSet := make(map[string]bool)
	for _, r := range listRes.Resources {
		uriSet[r.URI] = true
	}
	for _, want := range []string{"dag://graphs", "dag://graphs/g-res", "dag://graphs/g-res/nodes/r1"} {
		if !uriSet[want] {
			t.Fatalf("missing concrete resource URI %q in resources/list", want)
		}
	}

	// 3. resources/read valid URIs
	readURI := func(uri string) (string, string, string) {
		e := callRPC(t, env.srv, "resources/read", map[string]any{"uri": uri})
		if e.Error != nil {
			t.Fatalf("resources/read(%q) unexpected error: %+v", uri, e.Error)
		}
		var rr struct {
			Contents []struct {
				URI      string `json:"uri"`
				MimeType string `json:"mimeType"`
				Text     string `json:"text"`
				Blob     string `json:"blob"`
			} `json:"contents"`
		}
		if err := json.Unmarshal(e.Result, &rr); err != nil || len(rr.Contents) != 1 {
			t.Fatalf("resources/read(%q) invalid contents: err=%v raw=%s", uri, err, string(e.Result))
		}
		return rr.Contents[0].MimeType, rr.Contents[0].Text, rr.Contents[0].Blob
	}

	mt, txt, _ := readURI("dag://graphs")
	if mt != "application/json" || !strings.Contains(txt, "g-res") {
		t.Fatalf("dag://graphs unexpected: mt=%s txt=%s", mt, txt)
	}

	mt, txt, _ = readURI("dag://graphs/g-res")
	if mt != "application/json" || !strings.Contains(txt, "Resource Graph v2") {
		t.Fatalf("dag://graphs/g-res unexpected: mt=%s txt=%s", mt, txt)
	}

	mt, txt, _ = readURI("dag://graphs/g-res/versions")
	if mt != "application/json" || !strings.Contains(txt, `"version": 2`) {
		t.Fatalf("dag://graphs/g-res/versions unexpected: mt=%s txt=%s", mt, txt)
	}

	mt, txt, _ = readURI("dag://graphs/g-res/versions/1")
	if mt != "application/json" || !strings.Contains(txt, "Resource Graph") {
		t.Fatalf("dag://graphs/g-res/versions/1 unexpected: mt=%s txt=%s", mt, txt)
	}

	mt, txt, _ = readURI("dag://graphs/g-res/nodes/r1")
	if mt != "application/json" || !strings.Contains(txt, "r1 summary") {
		t.Fatalf("dag://graphs/g-res/nodes/r1 unexpected: mt=%s txt=%s", mt, txt)
	}

	mt, txt, _ = readURI("dag://artifacts/" + textHash)
	if mt != "text/plain" || txt != "hello resource world" {
		t.Fatalf("dag://artifacts text unexpected: mt=%s txt=%q", mt, txt)
	}

	mt, _, blob := readURI("dag://artifacts/" + binHash)
	decoded, err := base64.StdEncoding.DecodeString(blob)
	if mt != "application/octet-stream" || err != nil || !bytes.Equal(decoded, binPayload) {
		t.Fatalf("dag://artifacts binary unexpected: mt=%s err=%v", mt, err)
	}

	// 4. Invalid / missing URIs must return structured JSON-RPC errors (-32602 or -32002)
	invalidURIs := []struct {
		uri      string
		wantCode int
	}{
		{"", -32602},
		{"http://example.com/graphs", -32602},
		{"dag://", -32602},
		{"dag://unknown/path", -32602},
		{"dag://graphs/../etc/passwd", -32602},
		{"dag://graphs/g-res/versions/notanumber", -32602},
		{"dag://graphs/g-res/versions/0", -32602},
		{"dag://graphs/does-not-exist", -32002},
		{"dag://graphs/g-res/nodes/does-not-exist", -32002},
		{"dag://graphs/g-res/versions/999", -32002},
		{"dag://artifacts/00000000000000000000000000000000", -32002},
	}
	for _, tc := range invalidURIs {
		e := callRPC(t, env.srv, "resources/read", map[string]any{"uri": tc.uri})
		if e.Error == nil {
			t.Fatalf("expected JSON-RPC error for URI %q, got success: %s", tc.uri, string(e.Result))
		}
		if e.Error.Code != tc.wantCode {
			t.Fatalf("URI %q: expected JSON-RPC code %d, got %d (%s)", tc.uri, tc.wantCode, e.Error.Code, e.Error.Message)
		}
	}

	// Verify read-only invariant: graph version remains 2
	snap, err := env.eng.GetSnapshot(ctx, "g-res")
	if err != nil || snap.Graph.Version != 2 {
		t.Fatalf("expected graph version unchanged at 2, got err=%v ver=%d", err, snap.Graph.Version)
	}
}

// streamingResponseWriter is a thread-safe http.ResponseWriter + http.Flusher for testing SSE without TCP sockets.
type streamingResponseWriter struct {
	mu      sync.Mutex
	header  http.Header
	code    int
	buf     bytes.Buffer
	flushed chan struct{}
}

func newStreamingResponseWriter() *streamingResponseWriter {
	return &streamingResponseWriter{
		header:  make(http.Header),
		flushed: make(chan struct{}, 64),
	}
}

func (w *streamingResponseWriter) Header() http.Header {
	return w.header
}

func (w *streamingResponseWriter) WriteHeader(code int) {
	w.mu.Lock()
	if w.code == 0 {
		w.code = code
	}
	w.mu.Unlock()
}

func (w *streamingResponseWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	if w.code == 0 {
		w.code = http.StatusOK
	}
	n, err := w.buf.Write(p)
	w.mu.Unlock()
	return n, err
}

func (w *streamingResponseWriter) Flush() {
	select {
	case w.flushed <- struct{}{}:
	default:
	}
}

func (w *streamingResponseWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func (w *streamingResponseWriter) StatusCode() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.code
}

func TestMCPStreamableHTTPAndSSE(t *testing.T) {
	env := newTestEnv(t, false)
	h := env.srv.Handler()

	// 1. POST initialize -> 200 OK JSON + Mcp-Session-Id header
	initReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`))
	initReq.Header.Set("Content-Type", "application/json")
	initReq.Header.Set("Accept", "application/json, text/event-stream")
	initRec := httptest.NewRecorder()
	h.ServeHTTP(initRec, initReq)

	if initRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on initialize, got %d: %s", initRec.Code, initRec.Body.String())
	}
	if !strings.HasPrefix(initRec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("expected application/json when client accepts both JSON and SSE, got %q", initRec.Header().Get("Content-Type"))
	}
	sessionID := initRec.Header().Get("Mcp-Session-Id")
	if sessionID == "" {
		t.Fatalf("expected non-empty Mcp-Session-Id header on initialize")
	}

	// 2. POST notification (no id) -> 202 Accepted with empty body
	notifReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","method":"notifications/initialized"}`))
	notifReq.Header.Set("Mcp-Session-Id", sessionID)
	notifRec := httptest.NewRecorder()
	h.ServeHTTP(notifRec, notifReq)
	if notifRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted on notification, got %d", notifRec.Code)
	}
	if notifRec.Body.Len() != 0 {
		t.Fatalf("expected empty body on 202 Accepted, got %q", notifRec.Body.String())
	}

	// 3. POST with Accept: text/event-stream -> SSE frame
	ssePostReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"ping"}`))
	ssePostReq.Header.Set("Mcp-Session-Id", sessionID)
	ssePostReq.Header.Set("Accept", "text/event-stream")
	ssePostRec := httptest.NewRecorder()
	h.ServeHTTP(ssePostRec, ssePostReq)
	if ssePostRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on SSE POST, got %d", ssePostRec.Code)
	}
	if !strings.HasPrefix(ssePostRec.Header().Get("Content-Type"), "text/event-stream") {
		t.Fatalf("expected text/event-stream on SSE POST, got %q", ssePostRec.Header().Get("Content-Type"))
	}
	if !strings.Contains(ssePostRec.Body.String(), "event: message\ndata: ") || !strings.Contains(ssePostRec.Body.String(), `"id":2`) {
		t.Fatalf("unexpected SSE POST frame:\n%s", ssePostRec.Body.String())
	}

	// 4. POST JSON-RPC batch (mixed request + notification)
	batchBody := `[{"jsonrpc":"2.0","id":10,"method":"ping"},{"jsonrpc":"2.0","method":"notifications/initialized"},{"jsonrpc":"2.0","id":11,"method":"resources/templates/list"}]`
	batchReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(batchBody))
	batchReq.Header.Set("Mcp-Session-Id", sessionID)
	batchRec := httptest.NewRecorder()
	h.ServeHTTP(batchRec, batchReq)
	if batchRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on batch POST, got %d: %s", batchRec.Code, batchRec.Body.String())
	}
	var batchResp []rpcEnvelope
	if err := json.Unmarshal(batchRec.Body.Bytes(), &batchResp); err != nil || len(batchResp) != 2 {
		t.Fatalf("expected 2 batch responses (excluding notification), got err=%v body=%s", err, batchRec.Body.String())
	}

	// 5. GET SSE stream receives NotifyEvent and closes cleanly on DELETE session teardown
	getCtx, getCancel := context.WithCancel(context.Background())
	defer getCancel()
	getReq := httptest.NewRequest(http.MethodGet, "/mcp", nil).WithContext(getCtx)
	getReq.Header.Set("Mcp-Session-Id", sessionID)
	getReq.Header.Set("Accept", "text/event-stream")
	streamW := newStreamingResponseWriter()

	getDone := make(chan struct{})
	go func() {
		defer close(getDone)
		h.ServeHTTP(streamW, getReq)
	}()

	// Wait for initial header flush so subscriber is registered
	select {
	case <-streamW.flushed:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for GET SSE initial flush")
	}

	// Push an event via NotifyEvent
	env.srv.NotifyEvent(model.Event{
		Seq:          42,
		GraphID:      "g-sse",
		GraphVersion: 3,
		EventType:    "NodeCompleted",
		ActorID:      "worker-1",
		Payload:      json.RawMessage(`{"node_id":"n1"}`),
		CreatedAt:    time.Now().Unix(),
	})

	// Wait for event flush
	select {
	case <-streamW.flushed:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for NotifyEvent SSE frame")
	}

	body := streamW.String()
	if !strings.Contains(body, "event: message\ndata: ") ||
		!strings.Contains(body, `"method":"notifications/dag/event"`) ||
		!strings.Contains(body, `"event_type":"NodeCompleted"`) {
		t.Fatalf("expected notifications/dag/event SSE frame, got:\n%s", body)
	}

	// 6. DELETE session -> 204 No Content and terminates active GET SSE stream cleanly
	delReq := httptest.NewRequest(http.MethodDelete, "/mcp", nil)
	delReq.Header.Set("Mcp-Session-Id", sessionID)
	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNoContent {
		t.Fatalf("expected 204 No Content on DELETE, got %d", delRec.Code)
	}

	select {
	case <-getDone:
	case <-time.After(2 * time.Second):
		t.Fatal("GET SSE stream did not exit cleanly after DELETE session teardown")
	}

	// Subsequent POST/GET/DELETE with terminated session ID must return 404
	afterPost := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":99,"method":"ping"}`))
	afterPost.Header.Set("Mcp-Session-Id", sessionID)
	afterPostRec := httptest.NewRecorder()
	h.ServeHTTP(afterPostRec, afterPost)
	if afterPostRec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for terminated session POST, got %d", afterPostRec.Code)
	}

	afterGet := httptest.NewRequest(http.MethodGet, "/mcp", nil)
	afterGet.Header.Set("Mcp-Session-Id", sessionID)
	afterGetRec := httptest.NewRecorder()
	h.ServeHTTP(afterGetRec, afterGet)
	if afterGetRec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for terminated session GET, got %d", afterGetRec.Code)
	}

	// 7. Concurrent POST / GET / DELETE / NotifyEvent race test
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			sid := rec.Header().Get("Mcp-Session-Id")
			if sid == "" {
				return
			}

			sctx, scancel := context.WithCancel(context.Background())
			sw := newStreamingResponseWriter()
			gReq := httptest.NewRequest(http.MethodGet, "/mcp", nil).WithContext(sctx)
			gReq.Header.Set("Mcp-Session-Id", sid)

			done := make(chan struct{})
			go func() {
				defer close(done)
				h.ServeHTTP(sw, gReq)
			}()

			// Broadcast events concurrently
			for j := 0; j < 5; j++ {
				env.srv.NotifyEvent(model.Event{
					Seq:       int64(idx*10 + j),
					GraphID:   fmt.Sprintf("g-%d", idx),
					EventType: "Ping",
				})
			}

			// Half close via context cancel, half close via DELETE
			if idx%2 == 0 {
				scancel()
				<-done
				dReq := httptest.NewRequest(http.MethodDelete, "/mcp", nil)
				dReq.Header.Set("Mcp-Session-Id", sid)
				h.ServeHTTP(httptest.NewRecorder(), dReq)
			} else {
				dReq := httptest.NewRequest(http.MethodDelete, "/mcp", nil)
				dReq.Header.Set("Mcp-Session-Id", sid)
				h.ServeHTTP(httptest.NewRecorder(), dReq)
				<-done
				scancel()
			}
		}(i)
	}
	wg.Wait()
}
