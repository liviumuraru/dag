# DAG Swarm Orchestrator — Technical MVP Specification

> **Working Name:** `dag` (single static Go binary + embedded live UI + agent skills + thin TS/Python SDKs)
> **Core Thesis:** A runtime-agnostic, local-first coordination fabric combining **Bazel-style contracts & dirty-propagation**, **git worktree isolation**, **heterogeneous capability/cost-tier routing**, and **real-time visual graph surgery** for autonomous agent swarms.

---

## 1. System Architecture

`dag` ships as a **single zero-CGO Go binary** (`modernc.org/sqlite` + `//go:embed ui/dist/browser`) with zero external infrastructure. Any heterogeneous agent—CLI coding agents (Claude Code, Codex, Gemini/Antigravity), thin TS/Python SDK workers, or MCP-only clients—coordinates through the same local daemon while an operator or orchestrator agent visualizes and mutates the graph live.

```text
+-----------------------------------------------------------------------+
|  Heterogeneous Swarm & Control Plane                                  |
|  [Live Web UI (Angular)]     [Orchestrator Skill]  [CLI Worker Skill] |
|  [SDK Workers (TS/Py)]       [Verifier Skill]      [MCP Agents]       |
+-----------------------+---------------------------+-------------------+
                        | HTTP REST + WebSocket     | CLI --json / stdio
+-----------------------v---------------------------v-------------------+
|  dag serve (Single Static Go Binary)                                  |
|  +-----------------------+  +--------------------+  +--------------+  |
|  | Mutation & Validation |  | Capability Router  |  | Verification |  |
|  | OCC, Cycle, Schema,   |  | Leases, Heartbeats |  | Cmd, Schema, |  |
|  | STALE + Early Cutoff  |  | Critical Path, Esc |  | DiffScope    |  |
|  +-----------+-----------+  +---------+----------+  +------+-------+  |
|              |                        |                    |          |
|  +-----------v------------------------v--------------------v-------+  |
|  | SQLite (WAL): Event Log + Transactional Projections             |  |
|  | Content-Addressed Artifact Store (.dag/artifacts/sha256/...)    |  |
|  | Git Worktree Manager (.dag/worktrees/ + in-memory merge-tree)   |  |
|  +-----------------------------------------------------------------+  |
+-----------------------------------------------------------------------+
```

### MVP Non-Goals
* Multi-host Raft clustering / distributed consensus (local-first daemon on SQLite; remote workers can connect over HTTP later).
* Multi-tenant billing/auth (localhost by default; optional single shared bearer token when binding beyond loopback).
* Automated zero-shot "perfect" decomposition (optimized instead for interface-first decomposition via `dag-orchestrator` + cheap live splitting/rewiring when reality diverges).

---

## 2. Core Data Model, Contracts & Event Store

### 2.1 Event-Sourced Store & SQLite Schema (WAL Mode)
All persistence sits behind an `internal/store.Store` transactional interface using standard SQL, enabling a clean drop-in PostgreSQL backend (`--db postgres://...`) later without changing engine, router, UI, CLI, or skills.

For the local-first MVP default, SQLite runs in WAL mode with **dual connection pools** on the same database file (`MaxOpenConns(1)` writer pool + `MaxOpenConns(N)` reader pool) and `PRAGMA journal_mode=WAL; busy_timeout=5000; synchronous=NORMAL; foreign_keys=ON;`. Every state change appends an immutable event to `events` and updates materialized projections **inside the same transaction**—giving atomic optimistic concurrency control (`expected_version`), deterministic replay, and exact WebSocket delta streaming (`seq > last_seq`).

```sql
-- Append-only source of truth
CREATE TABLE events (
    seq            INTEGER PRIMARY KEY AUTOINCREMENT,
    graph_id       TEXT NOT NULL,
    graph_version  INTEGER NOT NULL,
    event_type     TEXT NOT NULL, -- GraphCreated, NodeMutated, LeaseClaimed, ArtifactStored, NodeStaled, ...
    actor_id       TEXT NOT NULL, -- worker_id, "human:ui", "orchestrator"
    payload_json   TEXT NOT NULL,
    created_at     INTEGER NOT NULL
);
CREATE INDEX idx_events_graph_seq ON events(graph_id, seq);

CREATE TABLE graphs (
    graph_id       TEXT PRIMARY KEY,
    title          TEXT NOT NULL,
    repo_root      TEXT,          -- optional git repository root
    base_commit    TEXT,          -- pinned HEAD SHA at init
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
    kind                   TEXT NOT NULL, -- generic | code | merge | gate
    state                  TEXT NOT NULL, -- DRAFT|BLOCKED|READY|LEASED|RUNNING|VERIFYING|AWAITING_HUMAN|DONE|FAILED|STALE|CANCELLED|NEEDS_REPLAN
    paused                 INTEGER NOT NULL DEFAULT 0,
    priority               INTEGER NOT NULL DEFAULT 0,
    critical_path_weight   REAL NOT NULL DEFAULT 1.0,
    contract_json          TEXT NOT NULL,
    spec_hash              TEXT NOT NULL, -- sha256(canonical contract)
    last_verified_in_hash  TEXT,          -- sha256(spec_hash + sorted upstream artifact hashes)
    attempt                INTEGER NOT NULL DEFAULT 0,
    fencing_token          INTEGER NOT NULL DEFAULT 0,
    effective_min_tier     TEXT NOT NULL DEFAULT 'fast', -- fast | standard | frontier
    last_executor_id       TEXT,
    last_executor_model    TEXT,
    last_error_json        TEXT,
    PRIMARY KEY (graph_id, node_id)
);

CREATE TABLE edges (
    graph_id       TEXT NOT NULL,
    from_node      TEXT NOT NULL,
    to_node        TEXT NOT NULL,
    edge_kind      TEXT NOT NULL, -- DATA | ORDER
    from_artifact  TEXT,          -- output key on from_node (required for DATA)
    to_input       TEXT,          -- input key on to_node (required for DATA)
    PRIMARY KEY (graph_id, from_node, to_node, edge_kind, COALESCE(from_artifact,''), COALESCE(to_input,''))
);

CREATE TABLE leases (
    lease_id       TEXT PRIMARY KEY,
    graph_id       TEXT NOT NULL,
    node_id        TEXT NOT NULL,
    role           TEXT NOT NULL, -- executor | verifier
    worker_id      TEXT NOT NULL,
    fencing_token  INTEGER NOT NULL,
    worktree_path  TEXT,
    branch_name    TEXT,
    claimed_at     INTEGER NOT NULL,
    heartbeat_at   INTEGER NOT NULL,
    expires_at     INTEGER NOT NULL,
    status         TEXT NOT NULL  -- ACTIVE | RELEASED | REVOKED | EXPIRED | COMPLETED
);

CREATE TABLE artifacts (
    artifact_id    TEXT PRIMARY KEY, -- sha256 content hash
    graph_id       TEXT NOT NULL,
    node_id        TEXT NOT NULL,
    attempt        INTEGER NOT NULL,
    name           TEXT NOT NULL,    -- contract output key
    artifact_type  TEXT NOT NULL,    -- file | json | text | git_tree | git_patch
    storage_uri    TEXT NOT NULL,    -- file://.dag/artifacts/sha256/ab/... or git://refs/dag/...
    meta_json      TEXT NOT NULL,    -- size, commit_sha, tree_sha, changed_files, schema_valid
    created_at     INTEGER NOT NULL
);

CREATE TABLE workers (
    worker_id      TEXT PRIMARY KEY,
    runtime        TEXT NOT NULL,    -- claude-code | codex | gemini | sdk | human
    model          TEXT NOT NULL,
    tier           TEXT NOT NULL,    -- fast | standard | frontier
    caps_json      TEXT NOT NULL,    -- ["code:go", "git", "review:security"]
    cost_in_mtok   REAL NOT NULL DEFAULT 0,
    cost_out_mtok  REAL NOT NULL DEFAULT 0,
    max_conc       INTEGER NOT NULL DEFAULT 1,
    last_seen_at   INTEGER NOT NULL
);
```

### 2.2 Task Contract (Definition of Done)
Workers receive **only** their node contract, declared input artifacts, and (on retry) the previous failing gate report—never raw upstream chat transcripts.

```yaml
id: implement-jwt-middleware
title: "Implement JWT verification middleware"
kind: code # generic | code | merge | gate
priority: 10
goal: "Implement RS256 JWT HTTP middleware matching the upstream AuthConfig interface."

inputs:
  - name: auth_spec
    from_node: define-auth-interface
    artifact: interface_tree
    type: git_tree
  - name: threat_notes
    from_node: security-design
    artifact: threats
    type: json
    required: false

outputs:
  - name: impl_tree
    type: git_tree
    required: true
  - name: summary
    type: json
    json_schema:
      type: object
      required: [exported_symbols, edge_cases_tested]

code_workspace:
  mode: worktree # read_only | worktree
  write_scope: ["internal/auth/**", "internal/middleware/jwt*.go"]

execution:
  required_capabilities: ["code:go", "git"]
  min_tier: standard
  max_retries: 3
  timeout_sec: 600
  budget_usd: 1.50
  reverify_before_rerun: true # fast-path when STALE

verification:
  deterministic:
    - id: scope-check
      type: diff_scope
      allowed_paths: ["internal/auth/**", "internal/middleware/jwt*.go"]
    - id: go-test
      type: cmd
      cmd: "go test -race ./internal/auth/... ./internal/middleware/..."
      timeout_sec: 120
    - id: summary-schema
      type: json_schema
      target_output: summary
  semantic:
    required: true
    forbid_same_worker: true
    prefer_different_model: true
    verifier_capabilities: ["review:go", "review:security"]
    min_tier: standard
    rubric: |
      1. Rejects alg=none and mismatched key algorithms.
      2. Enforces exp/nbf clock skew <= 30s.
      3. No secret material logged on auth failure.
  human_gate:
    required: false
```

### 2.3 Fencing-Token Invariant & Node Lifecycle State Machine

```text
DRAFT ──▶ BLOCKED ──▶ READY ──▶ LEASED ──▶ RUNNING ──▶ VERIFYING ──▶ DONE
                        ▲  ▲       │          │            │   │       │
          (retry/esc) ──┘  └───────┴──────────┘            │   │       ▼
                         (lease expired / preempted)       │   │     STALE
                                                           │   │    /  |  \
                                      AWAITING_HUMAN ◀─────┘   ▼   ▼   ▼   ▼
                                        (approve/reject)    FAILED DONE READY BLOCKED
                                                              │
                                                              ▼
                                                        NEEDS_REPLAN
```

* **Fencing-Token Invariant:** Every `heartbeat`, `submit`, and `artifact upload` MUST present `(lease_id, fencing_token)`. Any expiry or live preemption increments `nodes.fencing_token` immediately, so late or zombie workers are guaranteed `409 LeaseRevoked` and can never corrupt graph state.
* `READY`, `BLOCKED`, and `RUNNING` nodes can also transition to `CANCELLED` (with active leases revoked).

---

## 3. Deep Dive 1: Live Graph Mutation & Invalidation Semantics

### 3.1 Atomic OCC Mutation Pipeline
All graph mutations go through `POST /v1/graphs/{id}/mutate` with:
`{ expected_version, operations[], on_active: "PREEMPT" | "DRAIN_THEN_RECONCILE" | "REJECT" }`.

Inside a single `BEGIN IMMEDIATE` SQLite transaction:
1. **OCC Check:** Verify `graphs.version == expected_version` (else `409 Conflict` with `{ current_version, missing_events }`).
2. **Apply Operations to Candidate Graph:**
   * `ADD_NODE`, `REMOVE_NODE`, `EDIT_CONTRACT`, `ADD_EDGE`, `REMOVE_EDGE`
   * `SPLIT_NODE(target_id, sub_nodes[], internal_edges[], in_map, out_map)` — atomically replaces one node with a subgraph and rewires incoming/outgoing edges. If `target_id` was `RUNNING`, captures any partial worktree diff / draft artifacts as `hint_artifacts` on the new entry nodes so prior work isn't wasted.
   * `MERGE_NODES(target_ids[], merged_node)` — validates **convexity** (rejects if any external node `X` satisfies `A ->* X ->* B` for `A, B ∈ target_ids`, which would create a cycle).
   * `PAUSE_SUBGRAPH` / `RESUME_SUBGRAPH`, `FORCE_INVALIDATE`, `ESCALATE_TIER`, `APPROVE_GATE` / `REJECT_GATE`.
3. **Pre-Commit Validators:**
   * **Cycle detection:** Kahn's algorithm in $O(V+E)$.
   * **Contract compatibility:** Every `DATA` edge verifies `from_node.outputs[from_artifact].type == to_node.inputs[to_input].type`.
   * **Write-scope overlap check:** Computes partial-order reachability between `code` nodes (`mode: worktree`); flags any two **concurrently runnable** nodes with overlapping `write_scope` globs (warning by default, error in `strict_scopes` mode).
4. **Reconcile Active Nodes (`LEASED` / `RUNNING` / `VERIFYING`):**
   * `PREEMPT`: Marks lease `REVOKED`, increments `fencing_token`, broadcasts `LeaseRevoked` over WS (workers abort via `AbortSignal` / exit code `5`).
   * `DRAIN_THEN_RECONCILE`: Lets active attempt finish as a snapshot, then reconciles against the new `InputDigest`.
   * `REJECT`: Aborts transaction with `409 NodeActive`.
5. **Recompute Critical Path Weights:** Reverse topological DP: `cp[u] = est_weight[u] + max(cp[v] for u -> v)`.
6. **Commit & Stream:** Bump `graphs.version`, append events, commit, push WebSocket deltas.

### 3.2 Bazel/Salsa-Style `STALE` Propagation & Early Cutoff
Every node has a deterministic content digest:
```text
InputDigest(N) = sha256(
    N.spec_hash,
    sorted( (edge.to_input, LatestArtifactHash(edge.from_node, edge.from_artifact))
            for edge in IncomingDataEdges(N) )
)
```
When an upstream node `U` is mutated or produces a new output artifact hash:
1. **Downstream Invalidation:** BFS from `U` marks transitive `DONE` / `VERIFYING` / `AWAITING_HUMAN` descendants `STALE`. Active descendants follow `on_active` (defaulting to `PREEMPT` only if a consumed `DATA` input actually changed).
2. **Early Cutoff (0 tokens spent):** If `U` re-runs and emits the **exact same artifact hash** for the output consumed by `D`, then when `D`'s upstreams return to `DONE`, `InputDigest(D) == D.last_verified_in_hash` → `D` flips `STALE -> DONE` instantly and cascades the check downstream.
3. **Fast Re-Verification Before Re-Run:** If `InputDigest(D)` changed, `reverify_before_rerun: true`, and `D` has prior verified artifacts:
   * The harness test-applies `D`'s prior outputs (for `code` nodes, in-memory `git merge-tree` onto the new upstream commit) and runs `D`'s deterministic verification gates first.
   * If all deterministic gates pass (and no semantic re-review is forced), `D` updates `last_verified_in_hash` and transitions `STALE -> DONE` with **0 LLM calls**.
   * Otherwise, `D` transitions `STALE -> READY` with `previous_artifacts` + `reverify_failure_diff` attached so the worker patches incrementally.

---

## 4. Deep Dive 2: Git Isolation for Parallel Coding Agents

Parallel coding agents corrupt each other when sharing a checkout. `dag` isolates every coding attempt at the Git object level and **never touches the user's main working tree** until explicitly applied.

```text
base_commit (pinned HEAD)
   │
   ▼
Node A: auth-interface (worktree: .dag/worktrees/A-a1, ref: refs/dag/g1/A/a1)
   ├──▶ Node B: jwt-middleware (scope: internal/auth/**, branch off A)
   └──▶ Node C: rate-limiter   (scope: internal/ratelimit/**, branch off A)
           │               │
           └───────┬───────┘
                   ▼
        Node M (kind: merge): integrate-security
        1. In-memory git merge-tree(B, C)
        2. Clean? Run full test gate (0 LLM tokens!)
        3. Conflict or test failure? Lease to agent in worktree
                   │
                   ▼
        Verified Ref: refs/heads/dag-out/g1 (apply via `dag git apply`)
```

1. **Per-Attempt Ephemeral Worktrees:**
   * On lease claim of a `code` node (`mode: worktree`), `dag serve` provisions `.dag/worktrees/<graph>-<node>-a<attempt>/` on branch `dag/<graph>/<node>/a<attempt>` and returns `workspace_dir` in the lease payload.
   * On `dag submit --commit-worktree`, the daemon pins the commit to `refs/dag/<graph>/<node>/a<attempt>` (GC-safe), records a `git_tree` artifact (`{ commit_sha, tree_sha, base_sha, changed_files }`), and removes the worktree once verified (retaining failed worktrees for inspection until GC/retry).
2. **Multi-Parent Base Resolution (0, 1, or N Upstream `git_tree` Inputs):**
   * **0 parents:** Branch from `graphs.base_commit`.
   * **1 parent:** Branch directly from that upstream node's verified `commit_sha`.
   * **N > 1 parents:** Run in-memory `git merge-tree --write-tree` (Git ≥ 2.38, zero working-tree mutation) iteratively across parent commits:
     * **Clean merge:** Create a synthetic merge commit via `git commit-tree` and check out the worktree at that commit.
     * **Conflict:** Block leasing before spending any tokens and emit `MergeConflictDetected` (routing to a conflict-resolution node or `NEEDS_REPLAN`).
3. **Hard Write-Scope Enforcement:**
   * Built-in `diff_scope` deterministic gate checks `git diff --name-only <base_sha>..<submitted_sha>` against `code_workspace.write_scope`, rejecting scope-creeping edits automatically.
4. **Zero-Token Merge Barrier (`kind: merge`):**
   * Fan-out coding branches converge into a `kind: merge` node.
   * **Fast path:** Daemon runs `git merge-tree --write-tree` across all parent commits + runs the full integration test suite gate in a temp worktree. If clean and green → `DONE` with **0 LLM tokens**.
   * **Conflict/Test-Failure fallback:** Only if `merge-tree` conflicts or integration tests fail does the node become `READY` for a coding agent inside a worktree pre-loaded with conflict markers / failing logs and parent contracts.
   * Final output stays on a pinned ref (`refs/heads/dag-out/<graph>`) until the user runs `dag git apply` or merges manually.

---

## 5. Deep Dive 3: Heterogeneous Capability Routing & Escalation

### 5.1 Hybrid Pull/Push Dispatch
Ephemeral CLI agents (`dag claim --wait 30s`) and long-lived SDK/MCP workers (listening for WS `NodeReady` hints) both claim through the **same atomic `/v1/leases/claim` matcher**, preventing double-claims.

### 5.2 Matching & Scoring Formula
**Hard Filters:**
1. `N.paused == false` and `G.paused == false`
2. `N.required_capabilities ⊆ W.capabilities`
3. `tier_rank(W.tier) >= tier_rank(N.effective_min_tier)` (`fast=1, standard=2, frontier=3`)
4. Remaining node/graph budget > 0
5. **Executor ≠ Verifier:** When claiming a semantic `VERIFYING` gate with `forbid_same_worker: true`, require `W.worker_id != N.last_executor_id`. If `prefer_different_model: true` and a different eligible model was seen within 60s, apply a short `10s` grace window to prefer cross-model review.

**Ranking Score:**
```text
score(W, N) =
    0.45 * norm_critical_path(N)                  # Keep bottleneck chain moving
  + 0.20 * norm_priority(N)                       # Explicit orchestrator priority
  + 0.20 * tier_fit(W.tier, N.effective_min_tier) # 1.0 exact, 0.5 one over, 0.1 two over
  + 0.10 * affinity(W, N)                         # Warm domain/upstream worker bonus
  + 0.05 * norm_wait_age(N)                       # Anti-starvation
```
* **Anti-Waste Tier Guard:** If an expensive worker (`frontier`) requests work while an idle lower-tier worker capable of running a `fast` node was seen within the last 30s, that node holds for `tier_grace_ms` (default 5s) before letting the `frontier` worker claim it.

### 5.3 Three-Class Failure & Escalation Policy

| Failure Class | Trigger | Automated Action |
| :--- | :--- | :--- |
| **`INFRA_OR_TIMEOUT`** | Lease TTL expired (missed heartbeat), HTTP 429, tool crash | Return to `READY` at **same tier** with backoff; prefer different worker. Does **not** burn escalation budget. |
| **`GATE_FAILED`** | Deterministic gate non-zero exit, schema invalid, `diff_scope` fail, or critic rejection | Attach structured `FailureReport` (gate ID, stderr tail, rubric findings). **Attempt 1:** retry same tier with feedback. **Attempt 2:** escalate `effective_min_tier` (`fast → standard → frontier`) + prefer different model family. **Attempt ≥ `max_retries`:** `NEEDS_REPLAN`. |
| **`BLOCKED_BY_SPEC`** | Worker runs `dag fail --reason blocked_by_spec --detail "..."` | Skip all retries → immediately transition to `NEEDS_REPLAN` for orchestrator surgery. |

---

## 6. Interfaces: CLI, API, MCP, Skills & SDKs

### 6.1 CLI Surface (`dag`) — JSON-First with Semantic Exit Codes
Exit codes: `0` OK, `2` contract/validation error, `3` OCC version conflict, `4` no matching work, `5` lease revoked.

```bash
# Lifecycle & Daemon
dag init [--repo .]
dag serve [--addr 127.0.0.1:7474] [--ui]
dag mcp                                         # stdio MCP bridge to local daemon

# Orchestrator commands
dag plan apply graph.yaml --graph g1 --json
dag status --graph g1 --json
dag inspect <node-id> --graph g1 --json
dag mutate --graph g1 --expected-version 12 --file ops.json --on-active PREEMPT
dag split <node-id> --file subdag.yaml --expected-version 12
dag invalidate <node-id> --expected-version 12
dag pause <node-id|all> / dag resume <node-id|all>
dag approve <node-id> / dag reject <node-id> --reason "..."
dag git apply --graph g1 [--branch dag-out/g1]

# Worker & Verifier commands
dag claim --graph g1 --role executor|verifier --caps code:go,git --tier standard --model claude-sonnet --wait 30s --json
dag heartbeat --lease <id> --token <fencing_token>
dag artifact get <artifact-id> [--out ./path]
dag submit --lease <id> --token <fencing_token> --artifact summary=./summary.json [--commit-worktree]
dag verify-report --lease <id> --token <fencing_token> --pass|--fail --report ./rubric.json
dag fail --lease <id> --token <fencing_token> --reason blocked_by_spec --detail "..."
```

### 6.2 HTTP + WebSocket API (`dag serve`)
* `POST /v1/graphs`, `GET /v1/graphs/{id}`, `POST /v1/graphs/{id}/plan`
* `POST /v1/graphs/{id}/mutate` (atomic OCC mutations)
* `POST /v1/workers/register`, `GET /v1/workers`
* `POST /v1/leases/claim`, `POST /v1/leases/{id}/heartbeat`, `POST /v1/leases/{id}/submit`, `POST /v1/leases/{id}/fail`
* `GET /v1/artifacts/{hash}`, `POST /v1/artifacts`
* `POST /v1/nodes/{id}/verify-report`, `POST /v1/nodes/{id}/human-gate`
* `WS /v1/graphs/{id}/stream?after_seq=<n>` — pushes full snapshot if `after_seq=0`, then ordered `Event` frames + live log chunks.

### 6.3 Agent Skills (`skills/`)
Primary first-class targets are **Antigravity (`agy`)** and **Claude Code (`claude`)**, with ready-to-install skill packaging and usage docs for both (while remaining standard `SKILL.md` bundles compatible with Codex, Cursor, etc.):

1. **`skills/dag-orchestrator/SKILL.md`**: Interface-first decomposition (create interface/schema nodes before fan-out), enforce disjoint `write_scope` globs on parallel `code` nodes, require ≥1 deterministic gate per node, watch `NEEDS_REPLAN` / `MergeConflictDetected`, and use `dag split` / `dag mutate` / `dag invalidate`.
2. **`skills/dag-worker/SKILL.md`**: Strict loop (`dag claim` → fetch *only* declared input artifacts + `last_error_json` → work inside `workspace_dir` → heartbeat → pre-check → `dag submit`). Never modify out-of-scope files; call `dag fail --reason blocked_by_spec` immediately if the contract is contradictory.
3. **`skills/dag-verifier/SKILL.md`**: Claim `role=verifier`, inspect artifacts/diffs strictly against `verification.semantic.rubric`, never edit code, emit structured pass/fail with exact file/line or field citations via `dag verify-report`.

### 6.4 Thin SDKs (`sdk/ts`, `sdk/py`) & `dag mcp`
Both SDKs wrap the REST+WS API with a `runWorker({ capabilities, tier, model, handler })` helper that manages background heartbeating (`TTL/3`) and triggers `AbortSignal` / `asyncio.Event` on `409 LeaseRevoked`. `dag mcp` exposes `dag_status`, `dag_claim`, `dag_get_artifact`, `dag_submit`, `dag_mutate`, and `dag_fail` over stdio for agents without shell access.

---

## 7. Live Visualizer & Control Plane (Embedded UI)

Built in `ui/` (Angular standalone components + Signals + TypeScript + `ngx-vflow` + Angular Material + Tailwind CSS + `elkjs`) and embedded into `dag serve` via `//go:embed ui/dist/browser/*`:
* **Live DAG Canvas:** Synced over `WS /v1/graphs/{id}/stream?after_seq=<n>` (full snapshot + incremental event deltas). Shows state colors, bold **critical path**, active worker/model/tier pill, attempt count, elapsed timer, and amber/hatched `STALE` ripple highlighting.
* **Inspector Drawer:** Inline YAML/form Contract Editor (saves via OCC `/mutate`), Artifact & Git Diff viewer, Deterministic Gate logs & Semantic Critic findings.
* **Live Surgery Toolbar:** Pause/Resume (graph or node), Split Node modal, Add/Delete Edge, Force Invalidate (`STALE`), Escalate Tier, Approve/Reject Human Gate.
* **Swarm Bar:** Connected workers, capabilities, tier, heartbeat freshness, and running cost/token burn.

---

## 8. Repository Layout & Phased MVP Roadmap

```text
dag/                          # go.mod: github.com/liviumuraru/dag (binary: dag)
├── cmd/dag/                  # Cobra CLI (init, serve, mcp, plan, claim, mutate, ...)
├── internal/
│   ├── model/                # Graph, Node, Edge, Contract, Event types + canonical hashing
│   ├── store/                # Store interface (Postgres-ready) + dual-pool SQLite WAL implementation
│   ├── engine/               # State machine, Kahn cycle check, OCC mutator, STALE & early cutoff
│   ├── gitws/                # Worktrees, git merge-tree multi-parent base, diff_scope gate
│   ├── verify/               # Deterministic runner (cmd, json_schema, file_exists, diff_scope)
│   ├── router/               # Worker registry, lease manager, critical-path scorer, escalator
│   ├── server/               # HTTP REST + WS hub + //go:embed UI handler
│   └── mcp/                  # Stdio MCP server forwarding to local daemon
├── ui/                       # Angular (Signals + ngx-vflow + Material + Tailwind + ELK) live visualizer
├── skills/                   # dag-orchestrator, dag-worker, dag-verifier SKILL.md bundles (agy & claude)
├── sdk/{ts,py}/              # Thin TypeScript & Python worker/client libraries
└── examples/                 # Parallel feature-swarm & generic research-pipeline DAGs
```

### Build Phases & Acceptance Gates

| Phase | Scope | Verification Gate (Definition of Done) |
| :--- | :--- | :--- |
| **Phase 1: Kernel, Contracts & CLI** | `model`, `store` (`Store` interface + dual-pool SQLite WAL), `engine` (OCC mutations, cycle/schema check, `STALE` propagation + early cutoff), `verify`, artifact store, core CLI. | Go unit + property tests proving cycle rejection, OCC `409`, fencing-token rejection of stale submits, and early-cutoff skipping downstream re-runs when output hash is unchanged. |
| **Phase 2: Git Isolation, Daemon, Routing & Skills** | `gitws` (worktrees, `git merge-tree` multi-parent base + zero-token merge fast-path, `diff_scope`), `router` (leases, heartbeats, critical-path + tier-fit scoring, 3-class escalation), `dag serve` REST+WS, and the 3 `SKILL.md` bundles (`agy` & `claude`). | E2E test with 2 parallel agents editing disjoint files in worktrees → zero-token merge node passes → forced conflict triggers agent merge fallback → `diff_scope` rejects out-of-scope edit → failed gate escalates `fast → standard`. |
| **Phase 3: Live Visual Control Plane** | Embedded Angular (Signals + `ngx-vflow` + Material + Tailwind + ELK) UI synced over WS with inspector drawer and live mutation controls. | Live run where editing a `DONE` upstream node in the browser ripples `STALE` downstream in real time, preempts a `RUNNING` node, and splits a stuck node mid-flight with zero daemon restart. |
| **Phase 4: Thin SDKs, MCP Bridge & Benchmark** | `sdk/ts`, `sdk/py` (with `AbortSignal` lease-revocation), `dag mcp`, and a reproducible swarm benchmark comparing cost, latency, and pass rate of a heterogeneous `dag` swarm vs an unstructured multi-agent run. | TS + Python workers running alongside a CLI coding agent in one shared graph; MCP client claims and completes a node; benchmark script outputs reproducible cost/latency/pass-rate table. |

---

## 9. Confirmed Decisions
1. **Binary & Go Module:** Binary name `dag`, Go module path `github.com/liviumuraru/dag`.
2. **Repository & Toolchain Root:** `E:\git\dag` (toolchain & caches installed under `E:\tools\`).
3. **Persistence:** `internal/store.Store` interface with dual-pool SQLite WAL default (Postgres-ready via `--db postgres://...` later).
4. **UI Stack:** Angular (standalone components + Signals) + `ngx-vflow` + Angular Material + Tailwind CSS + `elkjs`.
5. **Primary Agent Targets:** Antigravity (`agy`) and Claude Code (`claude`), with `SKILL.md` packaging and installation docs for both.
