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
