package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/liviumuraru/dag/internal/model"
	_ "modernc.org/sqlite"
)

func TestSQLiteUtilizationFieldsCRUD(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "dag.db")
	st, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite failed: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	rates := model.DefaultTierShadowRates()
	if rates.FastUSDPerRun != 0.015 || rates.StandardUSDPerRun != 0.060 || rates.FrontierUSDPerRun != 0.250 {
		t.Fatalf("unexpected default tier shadow rates: %+v", rates)
	}

	g := model.Graph{
		GraphID:        "g-util",
		Title:          "Utilization Test",
		Version:        1,
		SpentUSD:       1.25,
		ShadowSpentUSD: 0.325,
		ComputeSec:     420,
		InputTokens:    12000,
		OutputTokens:   3400,
		CreatedAt:      1000,
		UpdatedAt:      1000,
	}

	node := model.Node{
		GraphID:          "g-util",
		NodeID:           "n1",
		Kind:             model.NodeKindCode,
		State:            model.StateDone,
		Contract:         model.Contract{ID: "n1", Title: "Node 1", Kind: model.NodeKindCode, Goal: "test"},
		SpecHash:         "abc123",
		Attempt:          2,
		FencingToken:     2,
		EffectiveMinTier: model.TierStandard,
		SpentUSD:         0.5,
		ShadowSpentUSD:   0.12,
		ComputeSec:       95,
		InputTokens:      5000,
		OutputTokens:     1500,
	}

	if err := st.WithTx(ctx, func(tx Tx) error {
		if err := tx.CreateGraph(ctx, g); err != nil {
			return err
		}
		return tx.UpsertNode(ctx, node)
	}); err != nil {
		t.Fatalf("CreateGraph/UpsertNode failed: %v", err)
	}

	// Verify GetGraph, ListGraphs, GetNode, ListNodes
	if err := st.WithRead(ctx, func(tx ReadTx) error {
		gotG, err := tx.GetGraph(ctx, "g-util")
		if err != nil {
			return err
		}
		if gotG.ShadowSpentUSD != 0.325 || gotG.ComputeSec != 420 || gotG.InputTokens != 12000 || gotG.OutputTokens != 3400 {
			t.Fatalf("GetGraph mismatch: %+v", gotG)
		}

		graphs, err := tx.ListGraphs(ctx)
		if err != nil {
			return err
		}
		if len(graphs) != 1 || graphs[0].ShadowSpentUSD != 0.325 || graphs[0].ComputeSec != 420 || graphs[0].InputTokens != 12000 || graphs[0].OutputTokens != 3400 {
			t.Fatalf("ListGraphs mismatch: %+v", graphs)
		}

		gotN, err := tx.GetNode(ctx, "g-util", "n1")
		if err != nil {
			return err
		}
		if gotN.ShadowSpentUSD != 0.12 || gotN.ComputeSec != 95 || gotN.InputTokens != 5000 || gotN.OutputTokens != 1500 {
			t.Fatalf("GetNode mismatch: %+v", gotN)
		}

		nodes, err := tx.ListNodes(ctx, "g-util")
		if err != nil {
			return err
		}
		if len(nodes) != 1 || nodes[0].ShadowSpentUSD != 0.12 || nodes[0].ComputeSec != 95 || nodes[0].InputTokens != 5000 || nodes[0].OutputTokens != 1500 {
			t.Fatalf("ListNodes mismatch: %+v", nodes)
		}
		return nil
	}); err != nil {
		t.Fatalf("read verification failed: %v", err)
	}

	// Verify UpdateGraph and UpsertNode conflict update
	g.ShadowSpentUSD = 0.575
	g.ComputeSec = 600
	g.InputTokens = 20000
	g.OutputTokens = 5500
	g.UpdatedAt = 2000

	node.ShadowSpentUSD = 0.37
	node.ComputeSec = 180
	node.InputTokens = 9000
	node.OutputTokens = 2500

	if err := st.WithTx(ctx, func(tx Tx) error {
		if err := tx.UpdateGraph(ctx, g); err != nil {
			return err
		}
		return tx.UpsertNode(ctx, node)
	}); err != nil {
		t.Fatalf("UpdateGraph/UpsertNode update failed: %v", err)
	}

	if err := st.WithRead(ctx, func(tx ReadTx) error {
		gotG, err := tx.GetGraph(ctx, "g-util")
		if err != nil {
			return err
		}
		if gotG.ShadowSpentUSD != 0.575 || gotG.ComputeSec != 600 || gotG.InputTokens != 20000 || gotG.OutputTokens != 5500 {
			t.Fatalf("updated GetGraph mismatch: %+v", gotG)
		}
		gotN, err := tx.GetNode(ctx, "g-util", "n1")
		if err != nil {
			return err
		}
		if gotN.ShadowSpentUSD != 0.37 || gotN.ComputeSec != 180 || gotN.InputTokens != 9000 || gotN.OutputTokens != 2500 {
			t.Fatalf("updated GetNode mismatch: %+v", gotN)
		}
		return nil
	}); err != nil {
		t.Fatalf("updated read verification failed: %v", err)
	}

	// Verify GraphSnapshot JSON marshaling with UtilizationSummary
	snap := model.GraphSnapshot{
		Graph: g,
		Utilization: &model.UtilizationSummary{
			TotalAttempts:     3,
			CompletedAttempts: 2,
			ActiveLeases:      1,
			TotalComputeSec:   600,
			TotalInputTokens:  20000,
			TotalOutputTokens: 5500,
			ActualSpentUSD:    1.25,
			ShadowSpentUSD:    0.575,
			ZeroTokenMerges:   1,
			EarlyCutoffHits:   2,
			AttemptsByTier:    map[string]int{"standard": 2, "frontier": 1},
			ShadowUSDByTier:   map[string]float64{"standard": 0.12, "frontier": 0.25},
			BillingMode:       "subscription",
		},
	}
	b, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	var decoded model.GraphSnapshot
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if decoded.Utilization == nil || decoded.Utilization.BillingMode != "subscription" || decoded.Utilization.ShadowSpentUSD != 0.575 {
		t.Fatalf("snapshot utilization roundtrip mismatch: %+v", decoded.Utilization)
	}
}

func TestOpenSQLiteIdempotentColumnMigration(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")

	// Create a legacy database missing the 4 utilization columns on graphs and nodes.
	rawDB, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath))
	if err != nil {
		t.Fatalf("open raw legacy db: %v", err)
	}
	legacySchema := `
CREATE TABLE graphs (
    graph_id       TEXT PRIMARY KEY,
    title          TEXT NOT NULL,
    repo_root      TEXT NOT NULL DEFAULT '',
    base_commit    TEXT NOT NULL DEFAULT '',
    version        INTEGER NOT NULL DEFAULT 1,
    paused         INTEGER NOT NULL DEFAULT 0,
    budget_usd     REAL,
    spent_usd      REAL NOT NULL DEFAULT 0,
    created_at     INTEGER NOT NULL,
    updated_at     INTEGER NOT NULL
);
CREATE TABLE nodes (
    graph_id               TEXT NOT NULL,
    node_id                TEXT NOT NULL,
    kind                   TEXT NOT NULL,
    state                  TEXT NOT NULL,
    paused                 INTEGER NOT NULL DEFAULT 0,
    priority               INTEGER NOT NULL DEFAULT 0,
    critical_path_weight   REAL NOT NULL DEFAULT 1.0,
    contract_json          TEXT NOT NULL,
    spec_hash              TEXT NOT NULL,
    last_verified_in_hash  TEXT NOT NULL DEFAULT '',
    attempt                INTEGER NOT NULL DEFAULT 0,
    fencing_token          INTEGER NOT NULL DEFAULT 0,
    effective_min_tier     TEXT NOT NULL DEFAULT 'fast',
    last_executor_id       TEXT NOT NULL DEFAULT '',
    last_executor_model    TEXT NOT NULL DEFAULT '',
    last_error_json        TEXT NOT NULL DEFAULT '',
    ready_since            INTEGER NOT NULL DEFAULT 0,
    spent_usd              REAL NOT NULL DEFAULT 0,
    draining               INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (graph_id, node_id)
);
INSERT INTO graphs (graph_id, title, version, spent_usd, created_at, updated_at)
VALUES ('legacy-g', 'Legacy Graph', 1, 0.25, 100, 100);
INSERT INTO nodes (graph_id, node_id, kind, state, contract_json, spec_hash)
VALUES ('legacy-g', 'legacy-n', 'code', 'DONE', '{"id":"legacy-n","kind":"code","goal":"old"}', 'hash1');
`
	if _, err := rawDB.Exec(legacySchema); err != nil {
		rawDB.Close()
		t.Fatalf("seed legacy db: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close raw legacy db: %v", err)
	}

	// Open with OpenSQLite twice to ensure migration succeeds and is idempotent.
	for i := 0; i < 2; i++ {
		st, err := OpenSQLite(dbPath)
		if err != nil {
			t.Fatalf("OpenSQLite run %d failed: %v", i+1, err)
		}
		ctx := context.Background()
		if err := st.WithRead(ctx, func(tx ReadTx) error {
			g, err := tx.GetGraph(ctx, "legacy-g")
			if err != nil {
				return err
			}
			if g.SpentUSD != 0.25 || g.ShadowSpentUSD != 0 || g.ComputeSec != 0 || g.InputTokens != 0 || g.OutputTokens != 0 {
				t.Fatalf("unexpected migrated graph defaults: %+v", g)
			}
			n, err := tx.GetNode(ctx, "legacy-g", "legacy-n")
			if err != nil {
				return err
			}
			if n.ShadowSpentUSD != 0 || n.ComputeSec != 0 || n.InputTokens != 0 || n.OutputTokens != 0 {
				t.Fatalf("unexpected migrated node defaults: %+v", n)
			}
			return nil
		}); err != nil {
			st.Close()
			t.Fatalf("read migrated db run %d failed: %v", i+1, err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("close migrated db run %d: %v", i+1, err)
		}
	}
}

func TestSQLiteNodeOutputsCRUD(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "outputs.db")
	st, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite failed: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	g := model.Graph{
		GraphID:   "g-out",
		Title:     "Outputs Test",
		Version:   1,
		CreatedAt: 1000,
		UpdatedAt: 1000,
	}
	if err := st.WithTx(ctx, func(tx Tx) error {
		if err := tx.CreateGraph(ctx, g); err != nil {
			return err
		}
		// Insert attempt 1 executor, attempt 1 verifier, attempt 2 executor, and another node's output
		outputs := []model.NodeOutput{
			{
				GraphID:    "g-out",
				NodeID:     "n1",
				Attempt:    1,
				Role:       model.LeaseRoleExecutor,
				WorkerID:   "w-exec-1",
				ArtifactID: "sha256-a1-exec",
				ByteSize:   120,
				Summary:    "attempt 1 initial run",
				CreatedAt:  1010,
			},
			{
				GraphID:    "g-out",
				NodeID:     "n1",
				Attempt:    1,
				Role:       model.LeaseRoleVerifier,
				WorkerID:   "w-ver-1",
				ArtifactID: "sha256-a1-ver",
				ByteSize:   80,
				Summary:    "verifier review",
				CreatedAt:  1020,
			},
			{
				GraphID:    "g-out",
				NodeID:     "n1",
				Attempt:    2,
				Role:       model.LeaseRoleExecutor,
				WorkerID:   "w-exec-2",
				ArtifactID: "sha256-a2-exec",
				ByteSize:   256,
				Summary:    "attempt 2 final run",
				CreatedAt:  1030,
			},
			{
				GraphID:    "g-out",
				NodeID:     "n2",
				Attempt:    1,
				Role:       model.LeaseRoleExecutor,
				WorkerID:   "w-exec-2",
				ArtifactID: "sha256-n2-a1",
				ByteSize:   64,
				Summary:    "n2 run",
				CreatedAt:  1040,
			},
		}
		for _, o := range outputs {
			if err := tx.UpsertNodeOutput(ctx, o); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed node outputs failed: %v", err)
	}

	// Verify ListNodeOutputs ordering (attempt DESC, created_at DESC)
	if err := st.WithRead(ctx, func(tx ReadTx) error {
		n1Outs, err := tx.ListNodeOutputs(ctx, "g-out", "n1")
		if err != nil {
			return err
		}
		if len(n1Outs) != 3 {
			t.Fatalf("expected 3 outputs for n1, got %d", len(n1Outs))
		}
		if n1Outs[0].Attempt != 2 || n1Outs[0].Role != model.LeaseRoleExecutor || n1Outs[0].ArtifactID != "sha256-a2-exec" {
			t.Fatalf("unexpected first n1 output: %+v", n1Outs[0])
		}
		if n1Outs[1].Attempt != 1 || n1Outs[1].Role != model.LeaseRoleVerifier || n1Outs[1].ArtifactID != "sha256-a1-ver" {
			t.Fatalf("unexpected second n1 output: %+v", n1Outs[1])
		}
		if n1Outs[2].Attempt != 1 || n1Outs[2].Role != model.LeaseRoleExecutor || n1Outs[2].ArtifactID != "sha256-a1-exec" {
			t.Fatalf("unexpected third n1 output: %+v", n1Outs[2])
		}
		if n1Outs[0].OutputID == "" {
			t.Fatalf("expected generated OutputID")
		}

		allOuts, err := tx.ListGraphOutputs(ctx, "g-out")
		if err != nil {
			return err
		}
		if len(allOuts) != 4 {
			t.Fatalf("expected 4 total graph outputs, got %d", len(allOuts))
		}
		return nil
	}); err != nil {
		t.Fatalf("list node outputs failed: %v", err)
	}

	// Verify UpsertNodeOutput conflict update on (graph_id, node_id, attempt, role)
	if err := st.WithTx(ctx, func(tx Tx) error {
		return tx.UpsertNodeOutput(ctx, model.NodeOutput{
			GraphID:    "g-out",
			NodeID:     "n1",
			Attempt:    2,
			Role:       model.LeaseRoleExecutor,
			WorkerID:   "w-exec-2",
			ArtifactID: "sha256-a2-exec-updated",
			ByteSize:   512,
			Summary:    "attempt 2 updated transcript",
			CreatedAt:  1050,
		})
	}); err != nil {
		t.Fatalf("upsert update failed: %v", err)
	}

	var latest model.NodeOutput
	if err := st.WithRead(ctx, func(tx ReadTx) error {
		n1Outs, err := tx.ListNodeOutputs(ctx, "g-out", "n1")
		if err != nil {
			return err
		}
		if len(n1Outs) != 3 {
			t.Fatalf("expected 3 outputs after upsert update, got %d", len(n1Outs))
		}
		latest = n1Outs[0]
		if latest.ArtifactID != "sha256-a2-exec-updated" || latest.ByteSize != 512 || latest.Summary != "attempt 2 updated transcript" {
			t.Fatalf("unexpected updated output: %+v", latest)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify upsert update failed: %v", err)
	}

	// Verify GraphSnapshot JSON roundtrip with Outputs
	snap := model.GraphSnapshot{
		Graph:   g,
		Outputs: []model.NodeOutput{latest},
	}
	b, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal snapshot with outputs: %v", err)
	}
	var decoded model.GraphSnapshot
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal snapshot with outputs: %v", err)
	}
	if len(decoded.Outputs) != 1 || decoded.Outputs[0].ArtifactID != "sha256-a2-exec-updated" {
		t.Fatalf("snapshot outputs roundtrip mismatch: %+v", decoded.Outputs)
	}
}

func TestSQLiteGraphVersionsCRUDAndCascade(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "versions.db")
	st, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite failed: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	budget := 10.0
	g1 := model.Graph{
		GraphID: "g-ver", Title: "Versioned Graph v1", RepoRoot: "/tmp/repo",
		BaseCommit: "abc123", Version: 1, BudgetUSD: &budget, CreatedAt: 1000, UpdatedAt: 1000,
	}
	gOther := model.Graph{GraphID: "g-other", Title: "Other Graph", Version: 1, CreatedAt: 1000, UpdatedAt: 1000}

	if err := st.WithTx(ctx, func(tx Tx) error {
		if err := tx.CreateGraph(ctx, g1); err != nil {
			return err
		}
		return tx.CreateGraph(ctx, gOther)
	}); err != nil {
		t.Fatalf("seed graphs failed: %v", err)
	}

	// Empty list before saving any versions.
	if err := st.WithRead(ctx, func(tx ReadTx) error {
		vers, err := tx.ListGraphVersions(ctx, "g-ver")
		if err != nil {
			return err
		}
		if vers == nil || len(vers) != 0 {
			t.Fatalf("expected non-nil empty version list, got %#v", vers)
		}
		return nil
	}); err != nil {
		t.Fatalf("list empty versions failed: %v", err)
	}

	v1Snap := model.GraphSnapshot{
		Graph: g1,
		Nodes: []model.Node{{
			GraphID: "g-ver", NodeID: "n1", Kind: model.NodeKindCode, State: model.StateReady, Priority: 10,
			Contract:         model.Contract{ID: "n1", Title: "Node 1", Kind: model.NodeKindCode, Goal: "initial goal"},
			SpecHash:         "spec-v1",
			EffectiveMinTier: model.TierStandard,
		}},
		Edges: []model.Edge{},
		ActiveLeases: []model.Lease{{
			LeaseID: "lease-1", GraphID: "g-ver", NodeID: "n1", Role: model.LeaseRoleExecutor,
			WorkerID: "w1", FencingToken: 1, ClaimedAt: 1001, HeartbeatAt: 1002, ExpiresAt: 1062, Status: model.LeaseStatusActive,
		}},
		Artifacts: []model.Artifact{{
			RecordID: "rec-1", ArtifactID: "sha256-art1", GraphID: "g-ver", NodeID: "n1", Attempt: 1,
			Name: "impl_tree", ArtifactType: model.ArtifactTypeGitTree, StorageURI: "git://abc",
			Meta: map[string]any{"commit_sha": "deadbeef"}, CreatedAt: 1005,
		}},
		Outputs: []model.NodeOutput{{
			OutputID: "out-1", GraphID: "g-ver", NodeID: "n1", Attempt: 1, Role: model.LeaseRoleExecutor,
			WorkerID: "w1", ArtifactID: "sha256-out1", ByteSize: 42, Summary: "ok", CreatedAt: 1006,
		}},
		Workers: []model.Worker{{
			WorkerID: "w1", Runtime: "agy", Model: "gemini", Tier: model.TierStandard,
			Capabilities: []string{"code:go", "git"}, MaxConc: 1, LastSeenAt: 1002,
		}},
		LastSeq:      5,
		CriticalPath: []string{"n1"},
		Utilization:  &model.UtilizationSummary{TotalAttempts: 1, ActiveLeases: 1, BillingMode: "subscription"},
	}
	v1Rec := model.GraphVersionRecord{
		GraphVersionSummary: model.GraphVersionSummary{
			GraphID: "g-ver", Version: 1, Title: "Versioned Graph v1", ActorID: "planner",
			Summary: "initial plan", NodeCount: 1, EdgeCount: 0, CreatedAt: 1000,
		},
		Snapshot: v1Snap,
	}

	if err := st.WithTx(ctx, func(tx Tx) error {
		if err := tx.SaveGraphVersion(ctx, v1Rec); err != nil {
			return err
		}
		return tx.SaveGraphVersion(ctx, model.GraphVersionRecord{
			GraphVersionSummary: model.GraphVersionSummary{GraphID: "g-other", Version: 1, Title: "Other Graph", CreatedAt: 1000},
			Snapshot:            model.GraphSnapshot{Graph: gOther},
		})
	}); err != nil {
		t.Fatalf("SaveGraphVersion v1 failed: %v", err)
	}

	// Upsert v1 (pre-mutation refresh) and insert v3, v2 out of order; bump graph to v3.
	v1SnapUpdated := v1Snap
	v1SnapUpdated.LastSeq = 9
	v1SnapUpdated.Nodes = append([]model.Node(nil), v1Snap.Nodes...)
	v1SnapUpdated.Nodes[0].State = model.StateDone
	v1RecUpdated := v1Rec
	v1RecUpdated.Summary = "pre-mutation refreshed v1"
	v1RecUpdated.ActorID = "orchestrator"
	v1RecUpdated.CreatedAt = 1050
	v1RecUpdated.Snapshot = v1SnapUpdated

	g3 := g1
	g3.Version = 3
	g3.Title = "Versioned Graph v3"
	g3.UpdatedAt = 3000

	v2Rec := model.GraphVersionRecord{
		GraphVersionSummary: model.GraphVersionSummary{
			GraphID: "g-ver", Version: 2, Title: "Versioned Graph v2", ActorID: "operator",
			Summary: "added n2", NodeCount: 2, EdgeCount: 1, CreatedAt: 2000,
		},
		Snapshot: model.GraphSnapshot{
			Graph: model.Graph{GraphID: "g-ver", Title: "Versioned Graph v2", Version: 2, CreatedAt: 1000, UpdatedAt: 2000},
			Edges: []model.Edge{{GraphID: "g-ver", FromNode: "n1", ToNode: "n2", EdgeKind: model.EdgeKindData}},
		},
	}
	v3Rec := model.GraphVersionRecord{
		GraphVersionSummary: model.GraphVersionSummary{
			GraphID: "g-ver", Version: 3, Title: "Versioned Graph v3", ActorID: "operator",
			Summary: "added n3", NodeCount: 3, EdgeCount: 2, CreatedAt: 3000,
		},
		Snapshot: model.GraphSnapshot{Graph: g3},
	}

	if err := st.WithTx(ctx, func(tx Tx) error {
		if err := tx.SaveGraphVersion(ctx, v1RecUpdated); err != nil {
			return err
		}
		if err := tx.SaveGraphVersion(ctx, v3Rec); err != nil {
			return err
		}
		if err := tx.SaveGraphVersion(ctx, v2Rec); err != nil {
			return err
		}
		return tx.UpdateGraph(ctx, g3)
	}); err != nil {
		t.Fatalf("SaveGraphVersion upsert & multi-version save failed: %v", err)
	}

	if err := st.WithRead(ctx, func(tx ReadTx) error {
		list, err := tx.ListGraphVersions(ctx, "g-ver")
		if err != nil {
			return err
		}
		if len(list) != 3 {
			t.Fatalf("expected 3 versions for g-ver, got %d", len(list))
		}
		if list[0].Version != 3 || !list[0].IsCurrent || list[0].NodeCount != 3 || list[0].EdgeCount != 2 {
			t.Fatalf("unexpected v3 summary: %+v", list[0])
		}
		if list[1].Version != 2 || list[1].IsCurrent || list[1].Summary != "added n2" {
			t.Fatalf("unexpected v2 summary: %+v", list[1])
		}
		if list[2].Version != 1 || list[2].IsCurrent || list[2].Summary != "pre-mutation refreshed v1" || list[2].ActorID != "orchestrator" || list[2].CreatedAt != 1050 {
			t.Fatalf("unexpected upserted v1 summary: %+v", list[2])
		}

		gotV1, err := tx.GetGraphVersion(ctx, "g-ver", 1)
		if err != nil {
			return err
		}
		if gotV1.IsCurrent {
			t.Fatalf("expected v1 IsCurrent=false when graph is at v3")
		}
		if !reflect.DeepEqual(gotV1.Snapshot, v1SnapUpdated) {
			t.Fatalf("v1 snapshot roundtrip mismatch:\ngot:  %+v\nwant: %+v", gotV1.Snapshot, v1SnapUpdated)
		}

		gotV3, err := tx.GetGraphVersion(ctx, "g-ver", 3)
		if err != nil {
			return err
		}
		if !gotV3.IsCurrent {
			t.Fatalf("expected v3 IsCurrent=true when graph is at v3")
		}

		var notFound *model.NotFoundError
		if _, err := tx.GetGraphVersion(ctx, "g-ver", 99); !errors.As(err, &notFound) {
			t.Fatalf("expected *model.NotFoundError for missing version, got %T: %v", err, err)
		}
		if _, err := tx.GetGraphVersion(ctx, "g-missing", 1); !errors.As(err, &notFound) {
			t.Fatalf("expected *model.NotFoundError for missing graph, got %T: %v", err, err)
		}
		return nil
	}); err != nil {
		t.Fatalf("read graph versions failed: %v", err)
	}

	// Verify flat JSON serialization of GraphVersionRecord and RestoreVersionRequest.
	recJSON, err := json.Marshal(v1RecUpdated)
	if err != nil {
		t.Fatalf("marshal GraphVersionRecord: %v", err)
	}
	var raw map[string]any
	if err := json.Unmarshal(recJSON, &raw); err != nil {
		t.Fatalf("unmarshal GraphVersionRecord map: %v", err)
	}
	for _, key := range []string{"graph_id", "version", "title", "actor_id", "summary", "node_count", "edge_count", "created_at", "snapshot"} {
		if _, ok := raw[key]; !ok {
			t.Fatalf("expected top-level JSON key %q in GraphVersionRecord", key)
		}
	}
	var decodedRec model.GraphVersionRecord
	if err := json.Unmarshal(recJSON, &decodedRec); err != nil {
		t.Fatalf("unmarshal GraphVersionRecord: %v", err)
	}
	if !reflect.DeepEqual(decodedRec, v1RecUpdated) {
		t.Fatalf("GraphVersionRecord JSON roundtrip mismatch")
	}

	restoreReq := model.RestoreVersionRequest{ExpectedVersion: 3, OnActive: model.OnActivePreempt}
	reqBytes, err := json.Marshal(restoreReq)
	if err != nil {
		t.Fatalf("marshal RestoreVersionRequest: %v", err)
	}
	var decodedReq model.RestoreVersionRequest
	if err := json.Unmarshal(reqBytes, &decodedReq); err != nil {
		t.Fatalf("unmarshal RestoreVersionRequest: %v", err)
	}
	if decodedReq != restoreReq {
		t.Fatalf("RestoreVersionRequest JSON roundtrip mismatch: got %+v, want %+v", decodedReq, restoreReq)
	}

	// Verify ON DELETE CASCADE removes graph_versions when parent graph is deleted.
	if _, err := st.writer.ExecContext(ctx, `DELETE FROM graphs WHERE graph_id=?`, "g-ver"); err != nil {
		t.Fatalf("delete graph g-ver failed: %v", err)
	}
	if err := st.WithRead(ctx, func(tx ReadTx) error {
		vers, err := tx.ListGraphVersions(ctx, "g-ver")
		if err != nil {
			return err
		}
		if len(vers) != 0 {
			t.Fatalf("expected 0 versions for g-ver after cascade delete, got %d", len(vers))
		}
		otherVers, err := tx.ListGraphVersions(ctx, "g-other")
		if err != nil {
			return err
		}
		if len(otherVers) != 1 {
			t.Fatalf("expected g-other to retain 1 version, got %d", len(otherVers))
		}
		return nil
	}); err != nil {
		t.Fatalf("verify cascade delete failed: %v", err)
	}
}
