package server_test

import (
	"context"
	"io"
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

	// 4. Verify embedded Angular SPA is served at /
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
