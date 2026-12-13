package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/google/uuid"
	"github.com/liviumuraru/dag/internal/model"
	_ "modernc.org/sqlite"
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS events (
    seq            INTEGER PRIMARY KEY AUTOINCREMENT,
    graph_id       TEXT NOT NULL,
    graph_version  INTEGER NOT NULL,
    event_type     TEXT NOT NULL,
    actor_id       TEXT NOT NULL,
    payload_json   TEXT NOT NULL,
    created_at     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_graph_seq ON events(graph_id, seq);

CREATE TABLE IF NOT EXISTS graphs (
    graph_id         TEXT PRIMARY KEY,
    title            TEXT NOT NULL,
    repo_root        TEXT NOT NULL DEFAULT '',
    base_commit      TEXT NOT NULL DEFAULT '',
    version          INTEGER NOT NULL DEFAULT 1,
    paused           INTEGER NOT NULL DEFAULT 0,
    budget_usd       REAL,
    spent_usd        REAL NOT NULL DEFAULT 0,
    shadow_spent_usd REAL NOT NULL DEFAULT 0,
    compute_sec      INTEGER NOT NULL DEFAULT 0,
    input_tokens     INTEGER NOT NULL DEFAULT 0,
    output_tokens    INTEGER NOT NULL DEFAULT 0,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS nodes (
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
    shadow_spent_usd       REAL NOT NULL DEFAULT 0,
    compute_sec            INTEGER NOT NULL DEFAULT 0,
    input_tokens           INTEGER NOT NULL DEFAULT 0,
    output_tokens          INTEGER NOT NULL DEFAULT 0,
    draining               INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (graph_id, node_id),
    FOREIGN KEY (graph_id) REFERENCES graphs(graph_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS edges (
    graph_id       TEXT NOT NULL,
    from_node      TEXT NOT NULL,
    to_node        TEXT NOT NULL,
    edge_kind      TEXT NOT NULL,
    from_artifact  TEXT NOT NULL DEFAULT '',
    to_input       TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (graph_id, from_node, to_node, edge_kind, from_artifact, to_input),
    FOREIGN KEY (graph_id) REFERENCES graphs(graph_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_edges_graph ON edges(graph_id);

CREATE TABLE IF NOT EXISTS leases (
    lease_id       TEXT PRIMARY KEY,
    graph_id       TEXT NOT NULL,
    node_id        TEXT NOT NULL,
    role           TEXT NOT NULL,
    worker_id      TEXT NOT NULL,
    fencing_token  INTEGER NOT NULL,
    worktree_path  TEXT NOT NULL DEFAULT '',
    branch_name    TEXT NOT NULL DEFAULT '',
    base_commit    TEXT NOT NULL DEFAULT '',
    claimed_at     INTEGER NOT NULL,
    heartbeat_at   INTEGER NOT NULL,
    expires_at     INTEGER NOT NULL,
    status         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_leases_graph_status ON leases(graph_id, status);
CREATE INDEX IF NOT EXISTS idx_leases_node ON leases(graph_id, node_id, status);
CREATE INDEX IF NOT EXISTS idx_leases_expires ON leases(status, expires_at);

CREATE TABLE IF NOT EXISTS artifacts (
    record_id      TEXT PRIMARY KEY,
    artifact_id    TEXT NOT NULL,
    graph_id       TEXT NOT NULL,
    node_id        TEXT NOT NULL,
    attempt        INTEGER NOT NULL,
    name           TEXT NOT NULL,
    artifact_type  TEXT NOT NULL,
    storage_uri    TEXT NOT NULL,
    meta_json      TEXT NOT NULL,
    created_at     INTEGER NOT NULL,
    UNIQUE(graph_id, node_id, attempt, name)
);
CREATE INDEX IF NOT EXISTS idx_artifacts_hash ON artifacts(artifact_id);
CREATE INDEX IF NOT EXISTS idx_artifacts_graph_node ON artifacts(graph_id, node_id, name, attempt DESC);

CREATE TABLE IF NOT EXISTS workers (
    worker_id      TEXT PRIMARY KEY,
    runtime        TEXT NOT NULL,
    model          TEXT NOT NULL,
    tier           TEXT NOT NULL,
    caps_json      TEXT NOT NULL,
    cost_in_mtok   REAL NOT NULL DEFAULT 0,
    cost_out_mtok  REAL NOT NULL DEFAULT 0,
    max_conc       INTEGER NOT NULL DEFAULT 1,
    last_seen_at   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS node_outputs (
    output_id      TEXT PRIMARY KEY,
    graph_id       TEXT NOT NULL,
    node_id        TEXT NOT NULL,
    attempt        INTEGER NOT NULL,
    role           TEXT NOT NULL,
    worker_id      TEXT NOT NULL DEFAULT '',
    artifact_id    TEXT NOT NULL,
    byte_size      INTEGER NOT NULL DEFAULT 0,
    summary        TEXT NOT NULL DEFAULT '',
    created_at     INTEGER NOT NULL,
    UNIQUE(graph_id, node_id, attempt, role)
);
CREATE INDEX IF NOT EXISTS idx_node_outputs_graph_node ON node_outputs(graph_id, node_id, attempt DESC, created_at DESC);

CREATE TABLE IF NOT EXISTS graph_versions (
    graph_id      TEXT NOT NULL,
    version       INTEGER NOT NULL,
    title         TEXT NOT NULL DEFAULT '',
    actor_id      TEXT NOT NULL DEFAULT '',
    summary       TEXT NOT NULL DEFAULT '',
    node_count    INTEGER NOT NULL DEFAULT 0,
    edge_count    INTEGER NOT NULL DEFAULT 0,
    snapshot_json TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    PRIMARY KEY (graph_id, version),
    FOREIGN KEY (graph_id) REFERENCES graphs(graph_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_graph_versions_graph ON graph_versions(graph_id, version DESC);
`

// SQLiteStore implements Store using dual connection pools (1 writer + N readers) in WAL mode.
type SQLiteStore struct {
	writer *sql.DB
	reader *sql.DB
	dbPath string
}

// OpenSQLite initializes or opens a WAL-mode SQLite store at dbPath.
func OpenSQLite(dbPath string) (*SQLiteStore, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("create sqlite parent dir: %w", err)
	}

	dsn := fmt.Sprintf(
		"file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)",
		filepath.ToSlash(dbPath),
	)

	writer, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite writer: %w", err)
	}
	writer.SetMaxOpenConns(1)
	writer.SetMaxIdleConns(1)

	if _, err := writer.Exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;"); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("configure sqlite pragmas: %w", err)
	}
	if _, err := writer.Exec(schemaSQL); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("migrate sqlite schema: %w", err)
	}
	if err := migrateSQLiteColumns(writer); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("migrate sqlite columns: %w", err)
	}

	reader, err := sql.Open("sqlite", dsn)
	if err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("open sqlite reader: %w", err)
	}
	maxReaders := max(4, runtime.NumCPU())
	reader.SetMaxOpenConns(maxReaders)
	reader.SetMaxIdleConns(maxReaders)

	return &SQLiteStore{
		writer: writer,
		reader: reader,
		dbPath: dbPath,
	}, nil
}

type columnMigration struct {
	table      string
	column     string
	definition string
}

var utilizationColumnMigrations = []columnMigration{
	{table: "graphs", column: "shadow_spent_usd", definition: "REAL NOT NULL DEFAULT 0"},
	{table: "graphs", column: "compute_sec", definition: "INTEGER NOT NULL DEFAULT 0"},
	{table: "graphs", column: "input_tokens", definition: "INTEGER NOT NULL DEFAULT 0"},
	{table: "graphs", column: "output_tokens", definition: "INTEGER NOT NULL DEFAULT 0"},
	{table: "nodes", column: "shadow_spent_usd", definition: "REAL NOT NULL DEFAULT 0"},
	{table: "nodes", column: "compute_sec", definition: "INTEGER NOT NULL DEFAULT 0"},
	{table: "nodes", column: "input_tokens", definition: "INTEGER NOT NULL DEFAULT 0"},
	{table: "nodes", column: "output_tokens", definition: "INTEGER NOT NULL DEFAULT 0"},
}

// migrateSQLiteColumns idempotently adds newer columns to pre-existing SQLite databases.
func migrateSQLiteColumns(db *sql.DB) error {
	tableCols := make(map[string]map[string]bool)
	for _, m := range utilizationColumnMigrations {
		cols, ok := tableCols[m.table]
		if !ok {
			var err error
			cols, err = listTableColumns(db, m.table)
			if err != nil {
				return err
			}
			tableCols[m.table] = cols
		}
		if cols[m.column] {
			continue
		}
		stmt := fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", m.table, m.column, m.definition)
		if _, err := db.Exec(stmt); err != nil {
			return fmt.Errorf("alter %s add column %s: %w", m.table, m.column, err)
		}
		cols[m.column] = true
	}
	return nil
}

func listTableColumns(db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return nil, fmt.Errorf("pragma table_info(%s): %w", table, err)
	}
	defer rows.Close()

	cols := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull int
		var dfltValue sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); err != nil {
			return nil, fmt.Errorf("scan table_info(%s): %w", table, err)
		}
		cols[name] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate table_info(%s): %w", table, err)
	}
	return cols, nil
}

func (s *SQLiteStore) Close() error {
	var errs []error
	if s.reader != nil {
		if err := s.reader.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if s.writer != nil {
		if err := s.writer.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// WithTx executes fn inside a single BEGIN IMMEDIATE write transaction.
func (s *SQLiteStore) WithTx(ctx context.Context, fn func(Tx) error) error {
	conn, err := s.writer.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return fmt.Errorf("begin immediate: %w", err)
	}

	tx := &sqliteTx{q: conn}
	if err := fn(tx); err != nil {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// WithRead executes fn against the concurrent reader pool inside a read snapshot transaction.
func (s *SQLiteStore) WithRead(ctx context.Context, fn func(ReadTx) error) error {
	sqlTx, err := s.reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer sqlTx.Rollback()
	return fn(&sqliteTx{q: sqlTx})
}

type sqlQuerier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type sqliteTx struct {
	q sqlQuerier
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (t *sqliteTx) CreateGraph(ctx context.Context, g model.Graph) error {
	_, err := t.q.ExecContext(ctx, `
		INSERT INTO graphs (
			graph_id, title, repo_root, base_commit, version, paused, budget_usd,
			spent_usd, shadow_spent_usd, compute_sec, input_tokens, output_tokens,
			created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		g.GraphID, g.Title, g.RepoRoot, g.BaseCommit, g.Version, boolToInt(g.Paused), g.BudgetUSD,
		g.SpentUSD, g.ShadowSpentUSD, g.ComputeSec, g.InputTokens, g.OutputTokens,
		g.CreatedAt, g.UpdatedAt,
	)
	return err
}

func (t *sqliteTx) UpdateGraph(ctx context.Context, g model.Graph) error {
	_, err := t.q.ExecContext(ctx, `
		UPDATE graphs SET title=?, repo_root=?, base_commit=?, version=?, paused=?, budget_usd=?,
			spent_usd=?, shadow_spent_usd=?, compute_sec=?, input_tokens=?, output_tokens=?, updated_at=?
		WHERE graph_id=?`,
		g.Title, g.RepoRoot, g.BaseCommit, g.Version, boolToInt(g.Paused), g.BudgetUSD,
		g.SpentUSD, g.ShadowSpentUSD, g.ComputeSec, g.InputTokens, g.OutputTokens, g.UpdatedAt, g.GraphID,
	)
	return err
}

func (t *sqliteTx) GetGraph(ctx context.Context, graphID string) (*model.Graph, error) {
	row := t.q.QueryRowContext(ctx, `
		SELECT graph_id, title, repo_root, base_commit, version, paused, budget_usd,
			   spent_usd, shadow_spent_usd, compute_sec, input_tokens, output_tokens,
			   created_at, updated_at
		FROM graphs WHERE graph_id=?`, graphID)
	g, err := scanGraph(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &model.NotFoundError{Message: fmt.Sprintf("graph %q not found", graphID)}
	}
	if err != nil {
		return nil, err
	}
	return &g, nil
}

func (t *sqliteTx) ListGraphs(ctx context.Context) ([]model.Graph, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT graph_id, title, repo_root, base_commit, version, paused, budget_usd,
			   spent_usd, shadow_spent_usd, compute_sec, input_tokens, output_tokens,
			   created_at, updated_at
		FROM graphs ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Graph, 0)
	for rows.Next() {
		g, err := scanGraph(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

type scanner interface {
	Scan(dest ...any) error
}

func scanGraph(s scanner) (model.Graph, error) {
	var g model.Graph
	var paused int
	var budget sql.NullFloat64
	err := s.Scan(
		&g.GraphID, &g.Title, &g.RepoRoot, &g.BaseCommit, &g.Version, &paused, &budget,
		&g.SpentUSD, &g.ShadowSpentUSD, &g.ComputeSec, &g.InputTokens, &g.OutputTokens,
		&g.CreatedAt, &g.UpdatedAt,
	)
	if err != nil {
		return g, err
	}
	g.Paused = paused != 0
	if budget.Valid {
		v := budget.Float64
		g.BudgetUSD = &v
	}
	return g, nil
}

func (t *sqliteTx) SaveGraphVersion(ctx context.Context, rec model.GraphVersionRecord) error {
	snapshotBytes, err := json.Marshal(rec.Snapshot)
	if err != nil {
		return fmt.Errorf("marshal graph version snapshot: %w", err)
	}
	_, err = t.q.ExecContext(ctx, `
		INSERT INTO graph_versions (
			graph_id, version, title, actor_id, summary,
			node_count, edge_count, snapshot_json, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(graph_id, version) DO UPDATE SET
			title=excluded.title,
			actor_id=excluded.actor_id,
			summary=excluded.summary,
			node_count=excluded.node_count,
			edge_count=excluded.edge_count,
			snapshot_json=excluded.snapshot_json,
			created_at=excluded.created_at`,
		rec.GraphID, rec.Version, rec.Title, rec.ActorID, rec.Summary,
		rec.NodeCount, rec.EdgeCount, string(snapshotBytes), rec.CreatedAt,
	)
	return err
}

func (t *sqliteTx) ListGraphVersions(ctx context.Context, graphID string) ([]model.GraphVersionSummary, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT gv.graph_id, gv.version, gv.title, gv.actor_id, gv.summary,
			   gv.node_count, gv.edge_count, gv.created_at,
			   CASE WHEN g.version IS NOT NULL AND gv.version = g.version THEN 1 ELSE 0 END AS is_current
		FROM graph_versions gv
		LEFT JOIN graphs g ON g.graph_id = gv.graph_id
		WHERE gv.graph_id=?
		ORDER BY gv.version DESC`, graphID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.GraphVersionSummary, 0)
	for rows.Next() {
		var s model.GraphVersionSummary
		var isCurrent int
		if err := rows.Scan(
			&s.GraphID, &s.Version, &s.Title, &s.ActorID, &s.Summary,
			&s.NodeCount, &s.EdgeCount, &s.CreatedAt, &isCurrent,
		); err != nil {
			return nil, err
		}
		s.IsCurrent = isCurrent != 0
		out = append(out, s)
	}
	return out, rows.Err()
}

func (t *sqliteTx) GetGraphVersion(ctx context.Context, graphID string, version int64) (*model.GraphVersionRecord, error) {
	row := t.q.QueryRowContext(ctx, `
		SELECT gv.graph_id, gv.version, gv.title, gv.actor_id, gv.summary,
			   gv.node_count, gv.edge_count, gv.created_at,
			   CASE WHEN g.version IS NOT NULL AND gv.version = g.version THEN 1 ELSE 0 END AS is_current,
			   gv.snapshot_json
		FROM graph_versions gv
		LEFT JOIN graphs g ON g.graph_id = gv.graph_id
		WHERE gv.graph_id=? AND gv.version=?`, graphID, version)
	var rec model.GraphVersionRecord
	var isCurrent int
	var snapshotJSON string
	err := row.Scan(
		&rec.GraphID, &rec.Version, &rec.Title, &rec.ActorID, &rec.Summary,
		&rec.NodeCount, &rec.EdgeCount, &rec.CreatedAt, &isCurrent, &snapshotJSON,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &model.NotFoundError{Message: fmt.Sprintf("graph %q version %d not found", graphID, version)}
	}
	if err != nil {
		return nil, err
	}
	rec.IsCurrent = isCurrent != 0
	if err := json.Unmarshal([]byte(snapshotJSON), &rec.Snapshot); err != nil {
		return nil, fmt.Errorf("unmarshal snapshot for graph %s version %d: %w", graphID, version, err)
	}
	return &rec, nil
}

func (t *sqliteTx) UpsertNode(ctx context.Context, n model.Node) error {
	contractBytes, err := json.Marshal(n.Contract)
	if err != nil {
		return err
	}
	var errJSON string
	if n.LastError != nil {
		eb, err := json.Marshal(n.LastError)
		if err != nil {
			return err
		}
		errJSON = string(eb)
	}
	_, err = t.q.ExecContext(ctx, `
		INSERT INTO nodes (
			graph_id, node_id, kind, state, paused, priority, critical_path_weight,
			contract_json, spec_hash, last_verified_in_hash, attempt, fencing_token,
			effective_min_tier, last_executor_id, last_executor_model, last_error_json,
			ready_since, spent_usd, shadow_spent_usd, compute_sec, input_tokens, output_tokens, draining
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(graph_id, node_id) DO UPDATE SET
			kind=excluded.kind,
			state=excluded.state,
			paused=excluded.paused,
			priority=excluded.priority,
			critical_path_weight=excluded.critical_path_weight,
			contract_json=excluded.contract_json,
			spec_hash=excluded.spec_hash,
			last_verified_in_hash=excluded.last_verified_in_hash,
			attempt=excluded.attempt,
			fencing_token=excluded.fencing_token,
			effective_min_tier=excluded.effective_min_tier,
			last_executor_id=excluded.last_executor_id,
			last_executor_model=excluded.last_executor_model,
			last_error_json=excluded.last_error_json,
			ready_since=excluded.ready_since,
			spent_usd=excluded.spent_usd,
			shadow_spent_usd=excluded.shadow_spent_usd,
			compute_sec=excluded.compute_sec,
			input_tokens=excluded.input_tokens,
			output_tokens=excluded.output_tokens,
			draining=excluded.draining`,
		n.GraphID, n.NodeID, string(n.Kind), string(n.State), boolToInt(n.Paused), n.Priority,
		n.CriticalPathWeight, string(contractBytes), n.SpecHash, n.LastVerifiedInHash, n.Attempt,
		n.FencingToken, string(n.EffectiveMinTier), n.LastExecutorID, n.LastExecutorModel, errJSON,
		n.ReadySince, n.SpentUSD, n.ShadowSpentUSD, n.ComputeSec, n.InputTokens, n.OutputTokens, boolToInt(n.Draining),
	)
	return err
}

func (t *sqliteTx) DeleteNode(ctx context.Context, graphID, nodeID string) error {
	_, err := t.q.ExecContext(ctx, `DELETE FROM nodes WHERE graph_id=? AND node_id=?`, graphID, nodeID)
	return err
}

func (t *sqliteTx) GetNode(ctx context.Context, graphID, nodeID string) (*model.Node, error) {
	row := t.q.QueryRowContext(ctx, `
		SELECT graph_id, node_id, kind, state, paused, priority, critical_path_weight,
			   contract_json, spec_hash, last_verified_in_hash, attempt, fencing_token,
			   effective_min_tier, last_executor_id, last_executor_model, last_error_json,
			   ready_since, spent_usd, shadow_spent_usd, compute_sec, input_tokens, output_tokens, draining
		FROM nodes WHERE graph_id=? AND node_id=?`, graphID, nodeID)
	n, err := scanNode(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &model.NotFoundError{Message: fmt.Sprintf("node %q not found in graph %q", nodeID, graphID)}
	}
	if err != nil {
		return nil, err
	}
	return &n, nil
}

func (t *sqliteTx) ListNodes(ctx context.Context, graphID string) ([]model.Node, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT graph_id, node_id, kind, state, paused, priority, critical_path_weight,
			   contract_json, spec_hash, last_verified_in_hash, attempt, fencing_token,
			   effective_min_tier, last_executor_id, last_executor_model, last_error_json,
			   ready_since, spent_usd, shadow_spent_usd, compute_sec, input_tokens, output_tokens, draining
		FROM nodes WHERE graph_id=? ORDER BY node_id ASC`, graphID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Node, 0)
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func scanNode(s scanner) (model.Node, error) {
	var n model.Node
	var kind, state, tier, contractJSON, errJSON string
	var paused, draining int
	err := s.Scan(
		&n.GraphID, &n.NodeID, &kind, &state, &paused, &n.Priority, &n.CriticalPathWeight,
		&contractJSON, &n.SpecHash, &n.LastVerifiedInHash, &n.Attempt, &n.FencingToken,
		&tier, &n.LastExecutorID, &n.LastExecutorModel, &errJSON,
		&n.ReadySince, &n.SpentUSD, &n.ShadowSpentUSD, &n.ComputeSec, &n.InputTokens, &n.OutputTokens, &draining,
	)
	if err != nil {
		return n, err
	}
	n.Kind = model.NodeKind(kind)
	n.State = model.NodeState(state)
	n.Paused = paused != 0
	n.Draining = draining != 0
	n.EffectiveMinTier = model.Tier(tier)
	if err := json.Unmarshal([]byte(contractJSON), &n.Contract); err != nil {
		return n, fmt.Errorf("unmarshal contract for node %s: %w", n.NodeID, err)
	}
	if errJSON != "" {
		var fr model.FailureReport
		if err := json.Unmarshal([]byte(errJSON), &fr); err != nil {
			return n, fmt.Errorf("unmarshal last_error for node %s: %w", n.NodeID, err)
		}
		n.LastError = &fr
	}
	return n, nil
}

func (t *sqliteTx) UpsertEdge(ctx context.Context, e model.Edge) error {
	_, err := t.q.ExecContext(ctx, `
		INSERT OR IGNORE INTO edges (graph_id, from_node, to_node, edge_kind, from_artifact, to_input)
		VALUES (?, ?, ?, ?, ?, ?)`,
		e.GraphID, e.FromNode, e.ToNode, string(e.EdgeKind), e.FromArtifact, e.ToInput,
	)
	return err
}

func (t *sqliteTx) DeleteEdge(ctx context.Context, e model.Edge) error {
	_, err := t.q.ExecContext(ctx, `
		DELETE FROM edges
		WHERE graph_id=? AND from_node=? AND to_node=? AND edge_kind=? AND from_artifact=? AND to_input=?`,
		e.GraphID, e.FromNode, e.ToNode, string(e.EdgeKind), e.FromArtifact, e.ToInput,
	)
	return err
}

func (t *sqliteTx) DeleteNodeEdges(ctx context.Context, graphID, nodeID string) error {
	_, err := t.q.ExecContext(ctx, `
		DELETE FROM edges WHERE graph_id=? AND (from_node=? OR to_node=?)`,
		graphID, nodeID, nodeID,
	)
	return err
}

func (t *sqliteTx) ListEdges(ctx context.Context, graphID string) ([]model.Edge, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT graph_id, from_node, to_node, edge_kind, from_artifact, to_input
		FROM edges WHERE graph_id=? ORDER BY from_node, to_node, edge_kind, from_artifact, to_input`, graphID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Edge, 0)
	for rows.Next() {
		var e model.Edge
		var kind string
		if err := rows.Scan(&e.GraphID, &e.FromNode, &e.ToNode, &kind, &e.FromArtifact, &e.ToInput); err != nil {
			return nil, err
		}
		e.EdgeKind = model.EdgeKind(kind)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (t *sqliteTx) CreateLease(ctx context.Context, l model.Lease) error {
	_, err := t.q.ExecContext(ctx, `
		INSERT INTO leases (lease_id, graph_id, node_id, role, worker_id, fencing_token, worktree_path, branch_name, base_commit, claimed_at, heartbeat_at, expires_at, status)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		l.LeaseID, l.GraphID, l.NodeID, string(l.Role), l.WorkerID, l.FencingToken,
		l.WorktreePath, l.BranchName, l.BaseCommit, l.ClaimedAt, l.HeartbeatAt, l.ExpiresAt, string(l.Status),
	)
	return err
}

func (t *sqliteTx) UpdateLease(ctx context.Context, l model.Lease) error {
	_, err := t.q.ExecContext(ctx, `
		UPDATE leases SET heartbeat_at=?, expires_at=?, status=?, worktree_path=?, branch_name=?, base_commit=?
		WHERE lease_id=?`,
		l.HeartbeatAt, l.ExpiresAt, string(l.Status), l.WorktreePath, l.BranchName, l.BaseCommit, l.LeaseID,
	)
	return err
}

func (t *sqliteTx) GetLease(ctx context.Context, leaseID string) (*model.Lease, error) {
	row := t.q.QueryRowContext(ctx, `
		SELECT lease_id, graph_id, node_id, role, worker_id, fencing_token, worktree_path, branch_name, base_commit, claimed_at, heartbeat_at, expires_at, status
		FROM leases WHERE lease_id=?`, leaseID)
	l, err := scanLease(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &model.NotFoundError{Message: fmt.Sprintf("lease %q not found", leaseID)}
	}
	if err != nil {
		return nil, err
	}
	return &l, nil
}

func (t *sqliteTx) ListActiveLeases(ctx context.Context, graphID string) ([]model.Lease, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT lease_id, graph_id, node_id, role, worker_id, fencing_token, worktree_path, branch_name, base_commit, claimed_at, heartbeat_at, expires_at, status
		FROM leases WHERE graph_id=? AND status='ACTIVE' ORDER BY claimed_at ASC`, graphID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanLeases(rows)
}

func (t *sqliteTx) ListNodeLeases(ctx context.Context, graphID, nodeID string) ([]model.Lease, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT lease_id, graph_id, node_id, role, worker_id, fencing_token, worktree_path, branch_name, base_commit, claimed_at, heartbeat_at, expires_at, status
		FROM leases WHERE graph_id=? AND node_id=? ORDER BY claimed_at DESC`, graphID, nodeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanLeases(rows)
}

func (t *sqliteTx) ListExpiredLeases(ctx context.Context, nowUnix int64) ([]model.Lease, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT lease_id, graph_id, node_id, role, worker_id, fencing_token, worktree_path, branch_name, base_commit, claimed_at, heartbeat_at, expires_at, status
		FROM leases WHERE status='ACTIVE' AND expires_at <= ? ORDER BY expires_at ASC`, nowUnix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanLeases(rows)
}

func scanLease(s scanner) (model.Lease, error) {
	var l model.Lease
	var role, status string
	err := s.Scan(
		&l.LeaseID, &l.GraphID, &l.NodeID, &role, &l.WorkerID, &l.FencingToken,
		&l.WorktreePath, &l.BranchName, &l.BaseCommit, &l.ClaimedAt, &l.HeartbeatAt, &l.ExpiresAt, &status,
	)
	if err != nil {
		return l, err
	}
	l.Role = model.LeaseRole(role)
	l.Status = model.LeaseStatus(status)
	return l, nil
}

func scanLeases(rows *sql.Rows) ([]model.Lease, error) {
	out := make([]model.Lease, 0)
	for rows.Next() {
		l, err := scanLease(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

func (t *sqliteTx) UpsertArtifact(ctx context.Context, a model.Artifact) error {
	if a.RecordID == "" {
		a.RecordID = uuid.NewString()
	}
	metaBytes := []byte("{}")
	if a.Meta != nil {
		var err error
		metaBytes, err = json.Marshal(a.Meta)
		if err != nil {
			return err
		}
	}
	_, err := t.q.ExecContext(ctx, `
		INSERT INTO artifacts (record_id, artifact_id, graph_id, node_id, attempt, name, artifact_type, storage_uri, meta_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(graph_id, node_id, attempt, name) DO UPDATE SET
			artifact_id=excluded.artifact_id,
			artifact_type=excluded.artifact_type,
			storage_uri=excluded.storage_uri,
			meta_json=excluded.meta_json,
			created_at=excluded.created_at`,
		a.RecordID, a.ArtifactID, a.GraphID, a.NodeID, a.Attempt, a.Name, string(a.ArtifactType), a.StorageURI, string(metaBytes), a.CreatedAt,
	)
	return err
}

func (t *sqliteTx) GetArtifactByHash(ctx context.Context, hash string) (*model.Artifact, error) {
	row := t.q.QueryRowContext(ctx, `
		SELECT record_id, artifact_id, graph_id, node_id, attempt, name, artifact_type, storage_uri, meta_json, created_at
		FROM artifacts WHERE artifact_id=? ORDER BY created_at DESC LIMIT 1`, hash)
	a, err := scanArtifact(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &model.NotFoundError{Message: fmt.Sprintf("artifact %q not found", hash)}
	}
	if err != nil {
		return nil, err
	}
	return &a, nil
}

func (t *sqliteTx) GetLatestArtifact(ctx context.Context, graphID, nodeID, name string) (*model.Artifact, error) {
	row := t.q.QueryRowContext(ctx, `
		SELECT record_id, artifact_id, graph_id, node_id, attempt, name, artifact_type, storage_uri, meta_json, created_at
		FROM artifacts WHERE graph_id=? AND node_id=? AND name=? ORDER BY attempt DESC, created_at DESC LIMIT 1`,
		graphID, nodeID, name)
	a, err := scanArtifact(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &a, nil
}

func (t *sqliteTx) ListArtifacts(ctx context.Context, graphID string) ([]model.Artifact, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT record_id, artifact_id, graph_id, node_id, attempt, name, artifact_type, storage_uri, meta_json, created_at
		FROM artifacts WHERE graph_id=? ORDER BY created_at DESC`, graphID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanArtifacts(rows)
}

func (t *sqliteTx) ListNodeArtifacts(ctx context.Context, graphID, nodeID string) ([]model.Artifact, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT record_id, artifact_id, graph_id, node_id, attempt, name, artifact_type, storage_uri, meta_json, created_at
		FROM artifacts WHERE graph_id=? AND node_id=? ORDER BY attempt DESC, created_at DESC`, graphID, nodeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanArtifacts(rows)
}

func scanArtifact(s scanner) (model.Artifact, error) {
	var a model.Artifact
	var aType, metaJSON string
	err := s.Scan(&a.RecordID, &a.ArtifactID, &a.GraphID, &a.NodeID, &a.Attempt, &a.Name, &aType, &a.StorageURI, &metaJSON, &a.CreatedAt)
	if err != nil {
		return a, err
	}
	a.ArtifactType = model.ArtifactType(aType)
	if metaJSON != "" {
		_ = json.Unmarshal([]byte(metaJSON), &a.Meta)
	}
	return a, nil
}

func scanArtifacts(rows *sql.Rows) ([]model.Artifact, error) {
	out := make([]model.Artifact, 0)
	for rows.Next() {
		a, err := scanArtifact(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (t *sqliteTx) UpsertNodeOutput(ctx context.Context, o model.NodeOutput) error {
	if o.OutputID == "" {
		o.OutputID = uuid.NewString()
	}
	if o.Role == "" {
		o.Role = model.LeaseRoleExecutor
	}
	_, err := t.q.ExecContext(ctx, `
		INSERT INTO node_outputs (output_id, graph_id, node_id, attempt, role, worker_id, artifact_id, byte_size, summary, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(graph_id, node_id, attempt, role) DO UPDATE SET
			worker_id=excluded.worker_id,
			artifact_id=excluded.artifact_id,
			byte_size=excluded.byte_size,
			summary=excluded.summary,
			created_at=excluded.created_at`,
		o.OutputID, o.GraphID, o.NodeID, o.Attempt, string(o.Role), o.WorkerID, o.ArtifactID, o.ByteSize, o.Summary, o.CreatedAt,
	)
	return err
}

func (t *sqliteTx) ListNodeOutputs(ctx context.Context, graphID, nodeID string) ([]model.NodeOutput, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT output_id, graph_id, node_id, attempt, role, worker_id, artifact_id, byte_size, summary, created_at
		FROM node_outputs WHERE graph_id=? AND node_id=? ORDER BY attempt DESC, created_at DESC`, graphID, nodeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanNodeOutputs(rows)
}

func (t *sqliteTx) ListGraphOutputs(ctx context.Context, graphID string) ([]model.NodeOutput, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT output_id, graph_id, node_id, attempt, role, worker_id, artifact_id, byte_size, summary, created_at
		FROM node_outputs WHERE graph_id=? ORDER BY attempt DESC, created_at DESC`, graphID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanNodeOutputs(rows)
}

func scanNodeOutput(s scanner) (model.NodeOutput, error) {
	var o model.NodeOutput
	var role string
	err := s.Scan(
		&o.OutputID, &o.GraphID, &o.NodeID, &o.Attempt, &role,
		&o.WorkerID, &o.ArtifactID, &o.ByteSize, &o.Summary, &o.CreatedAt,
	)
	if err != nil {
		return o, err
	}
	o.Role = model.LeaseRole(role)
	return o, nil
}

func scanNodeOutputs(rows *sql.Rows) ([]model.NodeOutput, error) {
	out := make([]model.NodeOutput, 0)
	for rows.Next() {
		o, err := scanNodeOutput(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

func (t *sqliteTx) UpsertWorker(ctx context.Context, w model.Worker) error {
	capsJSON, err := json.Marshal(w.Capabilities)
	if err != nil {
		return err
	}
	_, err = t.q.ExecContext(ctx, `
		INSERT INTO workers (worker_id, runtime, model, tier, caps_json, cost_in_mtok, cost_out_mtok, max_conc, last_seen_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(worker_id) DO UPDATE SET
			runtime=excluded.runtime,
			model=excluded.model,
			tier=excluded.tier,
			caps_json=excluded.caps_json,
			cost_in_mtok=excluded.cost_in_mtok,
			cost_out_mtok=excluded.cost_out_mtok,
			max_conc=excluded.max_conc,
			last_seen_at=excluded.last_seen_at`,
		w.WorkerID, w.Runtime, w.Model, string(w.Tier), string(capsJSON), w.CostInMTok, w.CostOutMTok, w.MaxConc, w.LastSeenAt,
	)
	return err
}

func (t *sqliteTx) GetWorker(ctx context.Context, workerID string) (*model.Worker, error) {
	row := t.q.QueryRowContext(ctx, `
		SELECT worker_id, runtime, model, tier, caps_json, cost_in_mtok, cost_out_mtok, max_conc, last_seen_at
		FROM workers WHERE worker_id=?`, workerID)
	w, err := scanWorker(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &model.NotFoundError{Message: fmt.Sprintf("worker %q not found", workerID)}
	}
	if err != nil {
		return nil, err
	}
	return &w, nil
}

func (t *sqliteTx) ListWorkers(ctx context.Context) ([]model.Worker, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT worker_id, runtime, model, tier, caps_json, cost_in_mtok, cost_out_mtok, max_conc, last_seen_at
		FROM workers ORDER BY last_seen_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Worker, 0)
	for rows.Next() {
		w, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func scanWorker(s scanner) (model.Worker, error) {
	var w model.Worker
	var tier, capsJSON string
	err := s.Scan(&w.WorkerID, &w.Runtime, &w.Model, &tier, &capsJSON, &w.CostInMTok, &w.CostOutMTok, &w.MaxConc, &w.LastSeenAt)
	if err != nil {
		return w, err
	}
	w.Tier = model.Tier(tier)
	_ = json.Unmarshal([]byte(capsJSON), &w.Capabilities)
	return w, nil
}

func (t *sqliteTx) AppendEvent(ctx context.Context, ev model.Event) (int64, error) {
	payload := string(ev.Payload)
	if payload == "" {
		payload = "{}"
	}
	res, err := t.q.ExecContext(ctx, `
		INSERT INTO events (graph_id, graph_version, event_type, actor_id, payload_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		ev.GraphID, ev.GraphVersion, ev.EventType, ev.ActorID, payload, ev.CreatedAt,
	)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func (t *sqliteTx) ListEventsAfter(ctx context.Context, graphID string, afterSeq int64) ([]model.Event, error) {
	rows, err := t.q.QueryContext(ctx, `
		SELECT seq, graph_id, graph_version, event_type, actor_id, payload_json, created_at
		FROM events WHERE graph_id=? AND seq > ? ORDER BY seq ASC`, graphID, afterSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Event, 0)
	for rows.Next() {
		var ev model.Event
		var payload string
		if err := rows.Scan(&ev.Seq, &ev.GraphID, &ev.GraphVersion, &ev.EventType, &ev.ActorID, &payload, &ev.CreatedAt); err != nil {
			return nil, err
		}
		ev.Payload = json.RawMessage(payload)
		out = append(out, ev)
	}
	return out, rows.Err()
}

func (t *sqliteTx) GetLatestEventSeq(ctx context.Context, graphID string) (int64, error) {
	var seq sql.NullInt64
	err := t.q.QueryRowContext(ctx, `SELECT MAX(seq) FROM events WHERE graph_id=?`, graphID).Scan(&seq)
	if err != nil {
		return 0, err
	}
	if !seq.Valid {
		return 0, nil
	}
	return seq.Int64, nil
}
