# `dag` — TODO & Roadmap

## Completed (Initial MVP + Live Swarm Iteration)
- [x] Core Go kernel, SQLite WAL dual-pool store (`internal/store.Store` Postgres-ready interface), content-addressed artifact store, and deterministic gate runner (`diff_scope`, `cmd`, `json_schema`, `file_exists`)
- [x] Git worktree isolation, in-memory `git merge-tree --write-tree` multi-parent base resolution, zero-token `kind: merge` fast-path, and conflict-preloaded fallback worktrees
- [x] Heterogeneous capability & cost-tier router, fencing-token invariant, 3-class failure escalation, `Executor ≠ Verifier` cross-model review, and lease reaper
- [x] Embedded Angular 19 live control plane (`ngx-vflow`, Signals, Material, Tailwind, ELK) with structured Form/YAML contract editor, drag-to-connect edges, Add/Split/Merge modals, tooltips, and `?` Legend
- [x] Stable node selection (no layout reset on node click + preserved dragged positions) & drag-resizable Inspector side-panel
- [x] Subscription-based utilization & shadow cost tracking (`ComputeSec`, `ShadowSpentUSD`, `UtilizationSummary`, `BillingMode`: `subscription` / `api` / `hybrid`, `--shadow-fast`/`--shadow-standard`/`--shadow-frontier`)
- [x] Interactive per-tier model prompts in `dag init` + `dag config` (`show`, `set`, `edit`, `reset`) persisted in `.dag/config.json` + `GET/PUT /v1/config`
- [x] Embedded `dag-orchestrator`, `dag-worker`, `dag-verifier` skills (`agy` & `claude`), thin TypeScript & Python SDKs, stdio MCP bridge (`dag mcp`), and reproducible swarm benchmark

---

## Up Next (Active Queue)

- [x] **Save and attach a node's full agent output / transcript to the node**
  - Capture the worker/verifier agent's full output (stdout/stderr stream, final assistant response, and/or execution transcript) per attempt and store it as a content-addressed blob linked to `(graph_id, node_id, attempt, role)` (e.g., `node_outputs` table or dedicated `agent_output` artifact kind).
  - Support both streaming attachment during execution (`POST /v1/graphs/{id}/nodes/{nodeId}/logs` persisted to store/blob) and submit-time attachment (`dag submit --output-log <file>` / `--agent-output <file>` and `dag verify-report --agent-output <file>`).
  - Display the full attached agent output in a dedicated **Agent Output** tab in the UI Inspector Drawer (searchable, attempt switcher, copy/download) and via `dag inspect <node-id> --output`.
  - **Strict isolation invariant:** Attached agent outputs are for **human/operator observability and audit only**—never automatically forwarded to downstream worker leases (downstream workers continue receiving *only* declared contract input artifacts).

- [ ] **MCP for `dag`**
  - Expand the existing stdio MCP bridge (`dag mcp`) to full orchestrator/worker parity (`dag_plan_apply`, `dag_split`, `dag_invalidate`, `dag_pause`/`dag_resume`, `dag_approve`/`dag_reject`, `dag_git_apply`, `dag_outputs`, `dag_versions`, `dag_config`), expose read-only MCP resources (`dag://graphs/{id}`, nodes, artifacts), support Streamable HTTP/SSE transport in `dag serve`, and auto-configure MCP server entries during `dag init` for `agy` / Claude / IDE clients.

- [ ] **Typed contracts at every boundary**
  - Enforce strict, explicit typed contracts across every boundary in the system: plan validation, `DATA` edge input/output schema matching (not just coarse `ArtifactType`, including JSON Schema compatibility / required field checks), artifact submit/upload validation, HTTP REST / WebSocket / MCP / SDK request & response contracts, and shared schema generation between Go (`internal/model`), Angular (`ui/src/app/models.ts`), and TS/Python SDKs.

- [ ] **Each edge should show input/output data transferred**
  - Enhance `DATA` edges on the Angular `ngx-vflow` canvas to display the actual data transferred along each edge (artifact name, `artifact_type`, short content hash, payload size or Git diff file count) and make edges clickable to inspect the exact transferred artifact payload or diff directly in a drawer/popover.

- [ ] **Isolate side-effect nodes to separate pure read/compute nodes from mutation nodes**
  - Add an explicit effect classification on node contracts (`pure` read/compute vs. `local_mutation` vs. `external_side_effect`) so pure nodes can be freely parallelized, retried, cached, and skipped via Early Cutoff, while side-effecting nodes (deployments, API/PR writes, DB migrations, external webhooks) require explicit idempotency keys, non-speculative execution, and optional policy/human gates before firing.

- [ ] **Per-node least-privilege principle**
  - Enforce minimal per-node permissions on every leased attempt: explicit `read_scope` alongside `write_scope`, read-only worktrees for pure/verifier nodes, scoped tool/command allowlists, contract-declared secret/env-var injection (no ambient host secrets), and per-node network egress controls (`none | allowlist | full`).

- [ ] **Versioning (Binary, CLI, API/Plan Schema & Releases)**
  - Stamp the `dag` binary at build time via `-ldflags` (`version`, `git commit`, `build date`, `dirty` state) and expose it via `dag version` / `dag --version`, `GET /healthz`, and the UI footer so operators can immediately verify whether the installed binary and running daemon match `main` or a release tag.
  - Add explicit schema versioning for `graph.yaml` plans, `.dag/config.json`, SQLite migrations, and `/v1` API compatibility checks, plus SemVer git tagging and automated release builds.

- [ ] **Specify `dag serve` start port**
  - Add a first-class `--port` / `-p` flag on `dag serve` (in addition to `--addr`), allow persisting a default start port in `.dag/config.json` (`dag config`), and support a configurable port range / auto-increment fallback when the requested start port is already in use while recording the bound address in `.dag/daemon.json`.

- [ ] **UI Tier-Agent Configuration Panel**
  - Wire a "Tier Defaults" modal/tab in the Angular UI directly to `GET /v1/config` and `PUT /v1/config` so operators can switch default models (`fast`, `standard`, `frontier`, e.g., `gemini-4-hydrogen`, `gemini-4-neon`, `claude-sonnet`) and shadow cost rates from the browser without dropping to the CLI.

- [ ] **Live WebSocket Sync for Direct-SQLite CLI Mutations**
  - When a local CLI worker falls back to direct SQLite WAL writes while `dag serve` is running, add a lightweight SQLite event-sequence watcher (or file mtime poll every ~500ms) inside `dag serve` so WebSocket UI clients receive live updates automatically even without HTTP requests.

- [ ] **Headless CLI Usage Wrapper (`dag run-worker`)**
  - Provide an optional built-in runner helper that wraps `agy` / `claude -p --output-format json` / `codex`, automatically heartbeats on `TTL/3`, captures full agent output/logs, parses real token/USD usage when available, and submits cleanly.

---

## Future Roadmap
- [ ] **PostgreSQL Backend (`--db postgres://...`)** implementing `internal/store.Store` for multi-host / team swarms.
- [ ] **Multi-Worker Concurrency & Worktree GC Command (`dag gc`)** to prune old failed worktrees and unreferenced artifact blobs.
- [ ] **Visual Live Event Timeline & Replay Scrubber** powered by the append-only `events` log (`seq 1..N`).
