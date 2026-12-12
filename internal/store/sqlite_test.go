package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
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
