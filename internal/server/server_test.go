package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/client"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
	"github.com/liviumuraru/dag/internal/server"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
	"github.com/liviumuraru/dag/ui"
)

func TestHTTPAndWebSocketLiveMutationStream(t *testing.T) {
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
	srv := server.New(eng, rtr, "", true)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	c := client.New(ts.URL, "")
	ctx := context.Background()

	// 1. Apply plan via HTTP
	plan := model.PlanSpec{
		Title: "WS Live Stream Test",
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
	if _, err := c.ApplyPlan(ctx, "g-ws", "", "orchestrator", plan); err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}

	// 2. Connect WebSocket with after_seq=0 -> MUST receive snapshot frame
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/v1/graphs/g-ws/stream?after_seq=0"
	wsConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer wsConn.Close()

	var initFrame server.WSFrame
	_ = wsConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if err := wsConn.ReadJSON(&initFrame); err != nil {
		t.Fatalf("read initial ws snapshot: %v", err)
	}
	if initFrame.Type != "snapshot" || initFrame.Snapshot == nil || len(initFrame.Snapshot.Nodes) != 2 {
		t.Fatalf("expected snapshot with 2 nodes, got %+v", initFrame)
	}

	// 3. Claim n1, submit it, then mutate n1 -> verify WS receives ordered live event frames (including NodeStaled / LeaseRevoked)
	claim1, err := c.Claim(ctx, router.ClaimRequest{GraphID: "g-ws", WorkerID: "w1", Tier: model.TierFast}, 0)
	if err != nil {
		t.Fatalf("claim n1: %v", err)
	}
	if _, err := c.Submit(ctx, router.SubmitRequest{
		LeaseID: claim1.Lease.LeaseID, FencingToken: claim1.Lease.FencingToken,
		Artifacts: []router.SubmitArtifactSpec{{Name: "alpha", Type: model.ArtifactTypeText, Text: "hello"}},
	}); err != nil {
		t.Fatalf("submit n1: %v", err)
	}

	// Claim n2 so it is RUNNING when we edit n1 -> MUST preempt n2!
	claim2, err := c.Claim(ctx, router.ClaimRequest{GraphID: "g-ws", WorkerID: "w2", Tier: model.TierFast}, 2*time.Second)
	if err != nil || claim2.NodeID != "n2" {
		t.Fatalf("claim n2: %v (resp=%+v)", err, claim2)
	}

	snap, _ := c.GetGraph(ctx, "g-ws")
	mRes, err := c.Mutate(ctx, "g-ws", "human:ui", model.MutateRequest{
		ExpectedVersion: snap.Graph.Version,
		OnActive:        model.OnActivePreempt,
		Operations: []model.MutationOp{{
			Op:     model.OpEditContract,
			NodeID: "n1",
			Contract: &model.Contract{
				ID:      "n1",
				Kind:    model.NodeKindGeneric,
				Goal:    "produce alpha v2",
				Outputs: []model.OutputSpec{{Name: "alpha", Type: model.ArtifactTypeText}},
			},
		}},
	})
	if err != nil {
		t.Fatalf("live mutate n1: %v", err)
	}
	if len(mRes.PreemptedNodes) != 1 || mRes.PreemptedNodes[0] != "n2" {
		t.Fatalf("expected running n2 to be preempted, got %v", mRes.PreemptedNodes)
	}

	// Drain WS frames and verify we saw LeaseRevoked & NodeStaled
	sawLeaseRevoked := false
	sawNodeStaled := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !(sawLeaseRevoked && sawNodeStaled) {
		_ = wsConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		var f server.WSFrame
		if err := wsConn.ReadJSON(&f); err != nil {
			break
		}
		if f.Type == "event" && f.Event != nil {
			if f.Event.EventType == "LeaseRevoked" {
				sawLeaseRevoked = true
			}
			if f.Event.EventType == "NodeStaled" {
				sawNodeStaled = true
			}
		}
	}
	if !sawLeaseRevoked || !sawNodeStaled {
		t.Fatalf("expected WS delta stream to emit LeaseRevoked=%v and NodeStaled=%v", sawLeaseRevoked, sawNodeStaled)
	}

	// 4. Verify embedded Angular SPA is served at / when dist/browser has been built
	if browserFS, err := ui.BrowserFS(); err == nil {
		if _, statErr := fs.Stat(browserFS, "index.html"); statErr == nil {
			resp, err := ts.Client().Get(ts.URL + "/")
			if err != nil {
				t.Fatalf("GET /: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatalf("expected HTTP 200 for embedded UI, got %d", resp.StatusCode)
			}
			bodyBytes, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("read body: %v", err)
			}
			html := string(bodyBytes)
			if !strings.Contains(html, "<app-root>") || !strings.Contains(html, "main-") {
				t.Fatalf("expected compiled Angular production index.html, got:\n%s", html)
			}
		}
	}
}

func TestVersionHTTPAPIEndpointsAndClient(t *testing.T) {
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
	srv := server.New(eng, rtr, "", false)

	ctx := context.Background()

	// Seed v1 via ApplyPlan and v2 via Mutate directly on Engine so we can also test handler via httptest.NewRecorder
	plan := model.PlanSpec{
		Title: "HTTP Version v1",
		Nodes: []model.Contract{
			{ID: "a", Kind: model.NodeKindGeneric, Goal: "step a"},
		},
	}
	if _, err := eng.ApplyPlan(ctx, "g-http-ver", "", "orchestrator", plan); err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}
	if _, err := eng.Mutate(ctx, "g-http-ver", "human:editor", model.MutateRequest{
		ExpectedVersion: 1,
		Operations: []model.MutationOp{
			{Op: model.OpEditGraph, Title: "HTTP Version v2"},
			{Op: model.OpAddNode, Contract: &model.Contract{ID: "b", Kind: model.NodeKindGeneric, Goal: "step b"}},
		},
	}); err != nil {
		t.Fatalf("Mutate v1->v2: %v", err)
	}

	handler := srv.Handler()
	doReq := func(method, target string, body any, headers map[string]string) *httptest.ResponseRecorder {
		var rBody io.Reader
		if body != nil {
			raw, _ := json.Marshal(body)
			rBody = bytes.NewReader(raw)
		}
		req := httptest.NewRequest(method, target, rBody)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. GET /v1/graphs/{id}/versions -> 200 {"graph_id", "current_version", "versions"}
	rec := doReq(http.MethodGet, "/v1/graphs/g-http-ver/versions", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /versions: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var listResp struct {
		GraphID        string                      `json:"graph_id"`
		CurrentVersion int64                       `json:"current_version"`
		Versions       []model.GraphVersionSummary `json:"versions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode /versions: %v", err)
	}
	if listResp.GraphID != "g-http-ver" || listResp.CurrentVersion != 2 || len(listResp.Versions) != 2 {
		t.Fatalf("unexpected /versions payload: %+v", listResp)
	}
	if listResp.Versions[0].Version != 2 || !listResp.Versions[0].IsCurrent || listResp.Versions[1].Version != 1 || listResp.Versions[1].IsCurrent {
		t.Fatalf("unexpected version ordering/flags: %+v", listResp.Versions)
	}

	// 2. GET /v1/graphs/{id}/versions/1 -> 200 historical v1 snapshot
	rec = doReq(http.MethodGet, "/v1/graphs/g-http-ver/versions/1", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /versions/1: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var snap1 model.GraphSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap1); err != nil {
		t.Fatalf("decode /versions/1: %v", err)
	}
	if snap1.Graph.Version != 1 || snap1.Graph.Title != "HTTP Version v1" || len(snap1.Nodes) != 1 {
		t.Fatalf("unexpected v1 snapshot: %+v", snap1)
	}

	// 3. GET /v1/graphs/{id}/versions/{invalid|missing} -> 400 / 404
	if rec := doReq(http.MethodGet, "/v1/graphs/g-http-ver/versions/0", nil, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for version 0, got %d", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/v1/graphs/g-http-ver/versions/notanumber", nil, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid version, got %d", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/v1/graphs/g-http-ver/versions/99", nil, nil); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing version 99, got %d", rec.Code)
	}

	// 4. Optional query param GET /v1/graphs/{id}?version=1
	rec = doReq(http.MethodGet, "/v1/graphs/g-http-ver?version=1", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET ?version=1: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var qSnap model.GraphSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &qSnap); err != nil {
		t.Fatalf("decode ?version=1: %v", err)
	}
	if qSnap.Graph.Version != 1 || len(qSnap.Nodes) != 1 {
		t.Fatalf("unexpected ?version=1 snapshot: %+v", qSnap)
	}
	if rec := doReq(http.MethodGet, "/v1/graphs/g-http-ver?version=bad", nil, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for ?version=bad, got %d", rec.Code)
	}

	// 5. POST /v1/graphs/{id}/versions/1/restore with stale expected_version -> 409 OCC_CONFLICT
	rec = doReq(http.MethodPost, "/v1/graphs/g-http-ver/versions/1/restore", model.RestoreVersionRequest{
		ExpectedVersion: 1,
		OnActive:        model.OnActivePreempt,
	}, map[string]string{"X-Dag-Actor": "human:reviewer"})
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on OCC conflict restore, got %d: %s", rec.Code, rec.Body.String())
	}

	// 6. POST /v1/graphs/{id}/versions/1/restore with valid expected_version -> 200 MutateResult (v3)
	rec = doReq(http.MethodPost, "/v1/graphs/g-http-ver/versions/1/restore", model.RestoreVersionRequest{
		ExpectedVersion: 2,
		OnActive:        model.OnActivePreempt,
	}, map[string]string{"X-Dag-Actor": "human:reviewer"})
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on restore v1, got %d: %s", rec.Code, rec.Body.String())
	}
	var res model.MutateResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode restore result: %v", err)
	}
	if res.NewVersion != 3 {
		t.Fatalf("expected new_version 3, got %d", res.NewVersion)
	}

	// 7. Verify Go HTTP Client methods against Handler via RoundTripper (no socket required)
	c := client.New("http://dag.local", "")
	c.HTTP = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		return rr.Result(), nil
	})}

	cVersions, err := c.ListGraphVersions(ctx, "g-http-ver")
	if err != nil {
		t.Fatalf("client.ListGraphVersions: %v", err)
	}
	if len(cVersions) != 3 || cVersions[0].Version != 3 || !cVersions[0].IsCurrent || cVersions[0].ActorID != "human:reviewer" {
		t.Fatalf("unexpected client versions: %+v", cVersions)
	}

	cSnap2, err := c.GetGraphVersion(ctx, "g-http-ver", 2)
	if err != nil {
		t.Fatalf("client.GetGraphVersion(2): %v", err)
	}
	if cSnap2.Graph.Version != 2 || cSnap2.Graph.Title != "HTTP Version v2" || len(cSnap2.Nodes) != 2 {
		t.Fatalf("unexpected client v2 snapshot: %+v", cSnap2)
	}

	// Restore v2 via client -> creates v4
	cRestoreRes, err := c.RestoreGraphVersion(ctx, "g-http-ver", 2, "client:tester", 3, model.OnActivePreempt)
	if err != nil {
		t.Fatalf("client.RestoreGraphVersion(2): %v", err)
	}
	if cRestoreRes.NewVersion != 4 {
		t.Fatalf("expected v4 from client restore, got %d", cRestoreRes.NewVersion)
	}

	// OCC mismatch via client decodes to *model.ConflictError
	_, err = c.RestoreGraphVersion(ctx, "g-http-ver", 1, "client:tester", 3, model.OnActivePreempt)
	var cErr *model.ConflictError
	if !errors.As(err, &cErr) || cErr.Code != "OCC_CONFLICT" || cErr.CurrentVersion != 4 {
		t.Fatalf("expected client OCC ConflictError with current_version=4, got %v", err)
	}
}

type roundTripFunc func(req *http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// streamingResponseWriter is a thread-safe http.ResponseWriter + http.Flusher
// for testing live SSE streams against Server.Handler() without binding TCP sockets.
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

type mcpRPCEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func newTestServer(t *testing.T, authToken string) (*server.Server, *engine.Engine) {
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
	srv := server.New(eng, rtr, authToken, false)
	return srv, eng
}

func postMCPRPC(t *testing.T, handler http.Handler, target string, headers map[string]string, id any, method string, params any) (*httptest.ResponseRecorder, mcpRPCEnvelope) {
	t.Helper()
	payload := map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
	}
	if id != nil {
		payload["id"] = id
	}
	if params != nil {
		payload["params"] = params
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	var env mcpRPCEnvelope
	if rec.Body.Len() > 0 && strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
		_ = json.Unmarshal(rec.Body.Bytes(), &env)
	}
	return rec, env
}

func decodeMCPToolText(t *testing.T, env mcpRPCEnvelope) (string, bool) {
	t.Helper()
	if env.Error != nil {
		t.Fatalf("unexpected JSON-RPC error: code=%d msg=%s", env.Error.Code, env.Error.Message)
	}
	var res struct {
		IsError bool `json:"isError"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(env.Result, &res); err != nil {
		t.Fatalf("unmarshal tool result: %v (raw=%s)", err, string(env.Result))
	}
	if len(res.Content) == 0 {
		t.Fatalf("empty tool result content")
	}
	return res.Content[0].Text, res.IsError
}

func TestMCPStreamableHTTPAndSSEEndToEnd(t *testing.T) {
	srv, _ := newTestServer(t, "")
	if srv.MCP == nil {
		t.Fatal("expected srv.MCP to be initialized")
	}
	handler := srv.Handler()

	// 1. OPTIONS /mcp CORS preflight
	optReq := httptest.NewRequest(http.MethodOptions, "/mcp", nil)
	optRec := httptest.NewRecorder()
	handler.ServeHTTP(optRec, optReq)
	if optRec.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS /mcp: expected 204, got %d", optRec.Code)
	}
	allowHeaders := optRec.Header().Get("Access-Control-Allow-Headers")
	for _, want := range []string{"Content-Type", "Authorization", "X-Dag-Actor", "Mcp-Session-Id", "Accept"} {
		if !strings.Contains(allowHeaders, want) {
			t.Fatalf("Access-Control-Allow-Headers %q missing %q", allowHeaders, want)
		}
	}
	if expose := optRec.Header().Get("Access-Control-Expose-Headers"); !strings.Contains(expose, "Mcp-Session-Id") {
		t.Fatalf("expected Access-Control-Expose-Headers to contain Mcp-Session-Id, got %q", expose)
	}

	// 2. POST /mcp initialize -> returns Mcp-Session-Id + tools/resources capabilities
	initRec, initEnv := postMCPRPC(t, handler, "/mcp", nil, 1, "initialize", map[string]any{
		"protocolVersion": "2025-03-26",
	})
	if initRec.Code != http.StatusOK {
		t.Fatalf("POST /mcp initialize: expected 200, got %d: %s", initRec.Code, initRec.Body.String())
	}
	if initEnv.Error != nil {
		t.Fatalf("initialize RPC error: %+v", initEnv.Error)
	}
	sessionID := initRec.Header().Get("Mcp-Session-Id")
	if sessionID == "" {
		t.Fatal("expected non-empty Mcp-Session-Id header from initialize")
	}
	if expose := initRec.Header().Get("Access-Control-Expose-Headers"); !strings.Contains(expose, "Mcp-Session-Id") {
		t.Fatalf("expected Access-Control-Expose-Headers on initialize response, got %q", expose)
	}
	var initResult struct {
		ProtocolVersion string `json:"protocolVersion"`
		Capabilities    struct {
			Tools     map[string]any `json:"tools"`
			Resources map[string]any `json:"resources"`
		} `json:"capabilities"`
	}
	if err := json.Unmarshal(initEnv.Result, &initResult); err != nil {
		t.Fatalf("unmarshal initialize result: %v", err)
	}
	if initResult.ProtocolVersion != "2025-03-26" {
		t.Fatalf("expected protocolVersion 2025-03-26, got %q", initResult.ProtocolVersion)
	}
	if initResult.Capabilities.Tools == nil || initResult.Capabilities.Resources == nil {
		t.Fatalf("expected both tools and resources capabilities, got %+v", initResult.Capabilities)
	}

	sessHeaders := map[string]string{"Mcp-Session-Id": sessionID}

	// 3. POST /mcp notification -> 202 Accepted
	notifRec, _ := postMCPRPC(t, handler, "/mcp", sessHeaders, nil, "notifications/initialized", nil)
	if notifRec.Code != http.StatusAccepted {
		t.Fatalf("notifications/initialized: expected 202, got %d", notifRec.Code)
	}

	// 4. POST /mcp tools/list
	listRec, listEnv := postMCPRPC(t, handler, "/mcp", sessHeaders, 2, "tools/list", map[string]any{})
	if listRec.Code != http.StatusOK || listEnv.Error != nil {
		t.Fatalf("tools/list failed: code=%d err=%+v body=%s", listRec.Code, listEnv.Error, listRec.Body.String())
	}
	var listRes struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(listEnv.Result, &listRes); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	toolNames := make(map[string]bool)
	for _, tl := range listRes.Tools {
		toolNames[tl.Name] = true
	}
	for _, want := range []string{"dag_plan_apply", "dag_status", "dag_versions", "dag_mutate"} {
		if !toolNames[want] {
			t.Fatalf("tools/list missing expected tool %q", want)
		}
	}

	// 5. POST /mcp tools/call -> dag_plan_apply
	planRec, planEnv := postMCPRPC(t, handler, "/mcp", sessHeaders, 3, "tools/call", map[string]any{
		"name": "dag_plan_apply",
		"arguments": map[string]any{
			"graph_id": "g-mcp-e2e",
			"actor_id": "mcp-client",
			"plan": model.PlanSpec{
				Title: "MCP HTTP E2E Graph",
				Nodes: []model.Contract{
					{ID: "n1", Kind: model.NodeKindGeneric, Goal: "step one"},
					{ID: "n2", Kind: model.NodeKindGeneric, Goal: "step two"},
				},
			},
		},
	})
	if planRec.Code != http.StatusOK {
		t.Fatalf("dag_plan_apply: expected 200, got %d: %s", planRec.Code, planRec.Body.String())
	}
	planText, isErr := decodeMCPToolText(t, planEnv)
	if isErr {
		t.Fatalf("dag_plan_apply returned tool error: %s", planText)
	}
	var planRes model.MutateResult
	if err := json.Unmarshal([]byte(planText), &planRes); err != nil || planRes.NewVersion != 1 {
		t.Fatalf("unexpected dag_plan_apply result: err=%v res=%+v raw=%s", err, planRes, planText)
	}

	// 6. POST /mcp tools/call -> dag_status
	statusRec, statusEnv := postMCPRPC(t, handler, "/mcp", sessHeaders, 4, "tools/call", map[string]any{
		"name":      "dag_status",
		"arguments": map[string]any{"graph_id": "g-mcp-e2e"},
	})
	if statusRec.Code != http.StatusOK {
		t.Fatalf("dag_status: expected 200, got %d: %s", statusRec.Code, statusRec.Body.String())
	}
	statusText, isErr := decodeMCPToolText(t, statusEnv)
	if isErr {
		t.Fatalf("dag_status returned tool error: %s", statusText)
	}
	var statusSnap model.GraphSnapshot
	if err := json.Unmarshal([]byte(statusText), &statusSnap); err != nil {
		t.Fatalf("decode dag_status snapshot: %v", err)
	}
	if statusSnap.Graph.GraphID != "g-mcp-e2e" || statusSnap.Graph.Version != 1 || len(statusSnap.Nodes) != 2 {
		t.Fatalf("unexpected dag_status snapshot: %+v", statusSnap)
	}

	// 7. POST /mcp tools/call -> dag_versions
	verRec, verEnv := postMCPRPC(t, handler, "/mcp", sessHeaders, 5, "tools/call", map[string]any{
		"name":      "dag_versions",
		"arguments": map[string]any{"graph_id": "g-mcp-e2e", "action": "list"},
	})
	if verRec.Code != http.StatusOK {
		t.Fatalf("dag_versions: expected 200, got %d: %s", verRec.Code, verRec.Body.String())
	}
	verText, isErr := decodeMCPToolText(t, verEnv)
	if isErr {
		t.Fatalf("dag_versions returned tool error: %s", verText)
	}
	var verRes struct {
		GraphID        string                      `json:"graph_id"`
		CurrentVersion int64                       `json:"current_version"`
		Versions       []model.GraphVersionSummary `json:"versions"`
	}
	if err := json.Unmarshal([]byte(verText), &verRes); err != nil {
		t.Fatalf("decode dag_versions: %v", err)
	}
	if verRes.GraphID != "g-mcp-e2e" || verRes.CurrentVersion != 1 || len(verRes.Versions) != 1 || !verRes.Versions[0].IsCurrent {
		t.Fatalf("unexpected dag_versions payload: %+v", verRes)
	}

	// 8. POST /mcp resources/read -> dag://graphs/g-mcp-e2e
	readRec, readEnv := postMCPRPC(t, handler, "/mcp", sessHeaders, 6, "resources/read", map[string]any{
		"uri": "dag://graphs/g-mcp-e2e",
	})
	if readRec.Code != http.StatusOK || readEnv.Error != nil {
		t.Fatalf("resources/read failed: code=%d err=%+v body=%s", readRec.Code, readEnv.Error, readRec.Body.String())
	}
	var readRes struct {
		Contents []struct {
			URI      string `json:"uri"`
			MimeType string `json:"mimeType"`
			Text     string `json:"text"`
		} `json:"contents"`
	}
	if err := json.Unmarshal(readEnv.Result, &readRes); err != nil || len(readRes.Contents) != 1 {
		t.Fatalf("invalid resources/read payload: err=%v raw=%s", err, string(readEnv.Result))
	}
	if readRes.Contents[0].URI != "dag://graphs/g-mcp-e2e" || readRes.Contents[0].MimeType != "application/json" {
		t.Fatalf("unexpected resource metadata: %+v", readRes.Contents[0])
	}
	var resSnap model.GraphSnapshot
	if err := json.Unmarshal([]byte(readRes.Contents[0].Text), &resSnap); err != nil {
		t.Fatalf("decode resource snapshot: %v", err)
	}
	if resSnap.Graph.Title != "MCP HTTP E2E Graph" || len(resSnap.Nodes) != 2 {
		t.Fatalf("unexpected resource snapshot: %+v", resSnap)
	}

	// 9. GET /mcp SSE stream receives live notification when graph mutates
	sseCtx, sseCancel := context.WithCancel(context.Background())
	defer sseCancel()
	sseReq := httptest.NewRequest(http.MethodGet, "/mcp", nil).WithContext(sseCtx)
	sseReq.Header.Set("Mcp-Session-Id", sessionID)
	sseReq.Header.Set("Accept", "text/event-stream")
	streamW := newStreamingResponseWriter()

	sseDone := make(chan struct{})
	go func() {
		defer close(sseDone)
		handler.ServeHTTP(streamW, sseReq)
	}()

	// Wait for initial SSE headers flush so subscriber is registered
	select {
	case <-streamW.flushed:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for GET /mcp initial SSE flush")
	}
	if streamW.StatusCode() != http.StatusOK {
		t.Fatalf("GET /mcp: expected 200, got %d", streamW.StatusCode())
	}
	if ct := streamW.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("GET /mcp: expected text/event-stream, got %q", ct)
	}

	// Mutate graph via MCP tool dag_mutate (v1 -> v2) -> engine publishes events -> NotifyEvent pushes SSE frames
	mutRec, mutEnv := postMCPRPC(t, handler, "/mcp", sessHeaders, 7, "tools/call", map[string]any{
		"name": "dag_mutate",
		"arguments": map[string]any{
			"graph_id":         "g-mcp-e2e",
			"expected_version": 1,
			"operations": []model.MutationOp{
				{Op: model.OpEditGraph, Title: "MCP HTTP E2E Graph v2"},
				{Op: model.OpAddNode, Contract: &model.Contract{ID: "n3", Kind: model.NodeKindGeneric, Goal: "step three"}},
			},
		},
	})
	if mutRec.Code != http.StatusOK {
		t.Fatalf("dag_mutate: expected 200, got %d: %s", mutRec.Code, mutRec.Body.String())
	}
	mutText, isErr := decodeMCPToolText(t, mutEnv)
	if isErr {
		t.Fatalf("dag_mutate returned tool error: %s", mutText)
	}

	// Wait until the SSE stream delivers a live notifications/dag/event frame for g-mcp-e2e
	deadline := time.After(2 * time.Second)
	for {
		body := streamW.String()
		if strings.Contains(body, "event: message\ndata: ") &&
			strings.Contains(body, `"method":"notifications/dag/event"`) &&
			strings.Contains(body, `"graph_id":"g-mcp-e2e"`) &&
			strings.Contains(body, `"graph_version":2`) {
			break
		}
		select {
		case <-streamW.flushed:
		case <-deadline:
			t.Fatalf("timed out waiting for live SSE mutation notification; got:\n%s", streamW.String())
		}
	}

	// Confirm dag_versions now lists versions 2 and 1
	ver2Rec, ver2Env := postMCPRPC(t, handler, "/mcp", sessHeaders, 8, "tools/call", map[string]any{
		"name":      "dag_versions",
		"arguments": map[string]any{"graph_id": "g-mcp-e2e", "action": "list"},
	})
	if ver2Rec.Code != http.StatusOK {
		t.Fatalf("dag_versions after mutate: expected 200, got %d", ver2Rec.Code)
	}
	ver2Text, isErr := decodeMCPToolText(t, ver2Env)
	if isErr || !strings.Contains(ver2Text, `"current_version": 2`) {
		t.Fatalf("expected current_version 2 in dag_versions, isErr=%v body=%s", isErr, ver2Text)
	}

	// 10. DELETE /mcp terminates session and closes active GET /mcp SSE stream
	delReq := httptest.NewRequest(http.MethodDelete, "/mcp", nil)
	delReq.Header.Set("Mcp-Session-Id", sessionID)
	delRec := httptest.NewRecorder()
	handler.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNoContent {
		t.Fatalf("DELETE /mcp: expected 204, got %d: %s", delRec.Code, delRec.Body.String())
	}

	select {
	case <-sseDone:
	case <-time.After(2 * time.Second):
		t.Fatal("GET /mcp SSE stream did not exit after DELETE /mcp session teardown")
	}

	// Subsequent requests with terminated session ID must return 404
	afterPostRec, _ := postMCPRPC(t, handler, "/mcp", sessHeaders, 9, "ping", nil)
	if afterPostRec.Code != http.StatusNotFound {
		t.Fatalf("POST /mcp after DELETE: expected 404, got %d: %s", afterPostRec.Code, afterPostRec.Body.String())
	}
	afterGetReq := httptest.NewRequest(http.MethodGet, "/mcp", nil)
	afterGetReq.Header.Set("Mcp-Session-Id", sessionID)
	afterGetRec := httptest.NewRecorder()
	handler.ServeHTTP(afterGetRec, afterGetReq)
	if afterGetRec.Code != http.StatusNotFound {
		t.Fatalf("GET /mcp after DELETE: expected 404, got %d: %s", afterGetRec.Code, afterGetRec.Body.String())
	}
}

func TestMCPAuthTokenEnforcement(t *testing.T) {
	const secret = "mcp-secret-token-42"
	srv, eng := newTestServer(t, secret)
	handler := srv.Handler()

	// 1. OPTIONS /mcp and GET /healthz must bypass bearer auth
	optRec := httptest.NewRecorder()
	handler.ServeHTTP(optRec, httptest.NewRequest(http.MethodOptions, "/mcp", nil))
	if optRec.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS /mcp without token: expected 204, got %d", optRec.Code)
	}
	healthRec := httptest.NewRecorder()
	handler.ServeHTTP(healthRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if healthRec.Code != http.StatusOK {
		t.Fatalf("GET /healthz without token: expected 200, got %d", healthRec.Code)
	}

	// 2. Unauthenticated POST / GET / DELETE to /mcp must return 401
	unauthPostRec, _ := postMCPRPC(t, handler, "/mcp", nil, 1, "initialize", map[string]any{})
	if unauthPostRec.Code != http.StatusUnauthorized {
		t.Fatalf("POST /mcp without token: expected 401, got %d: %s", unauthPostRec.Code, unauthPostRec.Body.String())
	}

	wrongTokenRec, _ := postMCPRPC(t, handler, "/mcp", map[string]string{
		"Authorization": "Bearer wrong-token",
	}, 1, "initialize", map[string]any{})
	if wrongTokenRec.Code != http.StatusUnauthorized {
		t.Fatalf("POST /mcp with wrong bearer token: expected 401, got %d: %s", wrongTokenRec.Code, wrongTokenRec.Body.String())
	}

	unauthGetRec := httptest.NewRecorder()
	handler.ServeHTTP(unauthGetRec, httptest.NewRequest(http.MethodGet, "/mcp", nil))
	if unauthGetRec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /mcp without token: expected 401, got %d", unauthGetRec.Code)
	}

	unauthDelRec := httptest.NewRecorder()
	handler.ServeHTTP(unauthDelRec, httptest.NewRequest(http.MethodDelete, "/mcp", nil))
	if unauthDelRec.Code != http.StatusUnauthorized {
		t.Fatalf("DELETE /mcp without token: expected 401, got %d", unauthDelRec.Code)
	}

	// 3. Valid Authorization: Bearer <token> succeeds on POST /mcp
	authHeaders := map[string]string{"Authorization": "Bearer " + secret}
	initRec, initEnv := postMCPRPC(t, handler, "/mcp", authHeaders, 1, "initialize", map[string]any{})
	if initRec.Code != http.StatusOK || initEnv.Error != nil {
		t.Fatalf("POST /mcp initialize with Bearer token: expected 200, got %d err=%+v body=%s", initRec.Code, initEnv.Error, initRec.Body.String())
	}
	sessionID := initRec.Header().Get("Mcp-Session-Id")
	if sessionID == "" {
		t.Fatal("expected Mcp-Session-Id with valid Bearer token")
	}

	// 4. Valid ?token=<token> query parameter succeeds on POST /mcp
	qPostRec, qPostEnv := postMCPRPC(t, handler, "/mcp?token="+secret, map[string]string{
		"Mcp-Session-Id": sessionID,
	}, 2, "ping", nil)
	if qPostRec.Code != http.StatusOK || qPostEnv.Error != nil {
		t.Fatalf("POST /mcp?token=...: expected 200, got %d err=%+v body=%s", qPostRec.Code, qPostEnv.Error, qPostRec.Body.String())
	}

	// 5. Valid ?token=<token> succeeds on GET /mcp SSE stream and receives live mutation events
	sseCtx, sseCancel := context.WithCancel(context.Background())
	defer sseCancel()
	sseReq := httptest.NewRequest(http.MethodGet, "/mcp?token="+secret, nil).WithContext(sseCtx)
	sseReq.Header.Set("Mcp-Session-Id", sessionID)
	sseReq.Header.Set("Accept", "text/event-stream")
	streamW := newStreamingResponseWriter()

	sseDone := make(chan struct{})
	go func() {
		defer close(sseDone)
		handler.ServeHTTP(streamW, sseReq)
	}()

	select {
	case <-streamW.flushed:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for authenticated GET /mcp SSE initial flush")
	}
	if streamW.StatusCode() != http.StatusOK {
		t.Fatalf("authenticated GET /mcp: expected 200, got %d", streamW.StatusCode())
	}

	// Trigger graph creation via engine and confirm SSE frame is delivered
	if _, err := eng.ApplyPlan(context.Background(), "g-auth-sse", "", "tester", model.PlanSpec{
		Title: "Auth SSE Graph",
		Nodes: []model.Contract{{ID: "a1", Kind: model.NodeKindGeneric, Goal: "test"}},
	}); err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}

	deadline := time.After(2 * time.Second)
	for {
		if strings.Contains(streamW.String(), `"graph_id":"g-auth-sse"`) {
			break
		}
		select {
		case <-streamW.flushed:
		case <-deadline:
			t.Fatalf("timed out waiting for authenticated SSE event; got:\n%s", streamW.String())
		}
	}

	// 6. Valid Authorization: Bearer <token> succeeds on DELETE /mcp and closes SSE stream
	delReq := httptest.NewRequest(http.MethodDelete, "/mcp", nil)
	delReq.Header.Set("Authorization", "Bearer "+secret)
	delReq.Header.Set("Mcp-Session-Id", sessionID)
	delRec := httptest.NewRecorder()
	handler.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNoContent {
		t.Fatalf("DELETE /mcp with Bearer token: expected 204, got %d: %s", delRec.Code, delRec.Body.String())
	}
	select {
	case <-sseDone:
	case <-time.After(2 * time.Second):
		t.Fatal("authenticated GET /mcp SSE stream did not exit after DELETE")
	}
}
