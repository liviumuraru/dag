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

- [x] **MCP for `dag`**
  - Expand the existing stdio MCP bridge (`dag mcp`) to full orchestrator/worker parity (`dag_plan_apply`, `dag_split`, `dag_invalidate`, `dag_pause`/`dag_resume`, `dag_approve`/`dag_reject`, `dag_git_apply`, `dag_outputs`, `dag_versions`, `dag_config`), expose read-only MCP resources (`dag://graphs/{id}`, nodes, artifacts), support Streamable HTTP/SSE transport in `dag serve`, and auto-configure MCP server entries during `dag init` for `agy` / Claude / IDE clients.

- [ ] **First-class worktree environment hooks (`workspace.setup` / shared symlinks)**
  - Add declarative `code_workspace.symlinks` (e.g. `ui/node_modules`, `.venv`, `.env`) and `code_workspace.setup_cmd` support in `internal/gitws` so ephemeral Git worktrees automatically link/bootstrap untracked dependencies and clean them up before `diff_scope` & commit—eliminating fragile shell symlink hacks inside node gate commands.

- [ ] **Real-LLM end-to-end benchmark & honest README positioning**
  - Replace the simulated `--mode mock` / analytical baseline "92.4% cost reduction" claim in `README.md` with a real executed multi-module benchmark comparing a single frontier agent vs. a `dag` swarm on real LLMs—measuring pass rate, merge-conflict rate, human intervention count, wall-clock time, and actual token/API cost (including orchestrator & cold-start overhead).

- [ ] **Adversarial critique of subscription-based usage tracking**
  - Stress-test and audit the current subscription utilization & shadow-cost model (`ComputeSec`, `ShadowSpentUSD`, `BillingMode`, per-tier flat shadow rates) against real-world failure modes: flat-rate inaccuracy across tiny vs. huge context windows, uncounted/failed/reaped attempts, token-budget vs. wall-clock drift, hybrid billing edge cases, and whether shadow USD misleads operators compared to native subscription quota/rate-limit signals.

- [ ] **Better visualisation and editing for the agent goal/instructions in the UI**
  - Replace the cramped `h-16` plain textarea for node `goal` / instructions in the Inspector drawer and modals with a rich, resizable / expandable editor (fullscreen modal or auto-expanding pane, Markdown preview toggle, structured section formatting, copy button, and clean readable display in both live and historical read-only views).

- [ ] **Nodes should be resizable in the UI, on both axes**
  - Allow operators to resize individual DAG node cards on the `ngx-vflow` canvas horizontally and vertically (drag handles on edges/corner with sensible min/max bounds), persisting custom per-node dimensions across live WebSocket updates and layout refreshes so dense node titles, goals, or badges remain readable without clipping.

- [ ] **Select with search for model tiers and graph select**
  - Replace the plain native `<select>` dropdowns for the top-bar Graph Switcher and model tier selectors (node cards, Inspector, modals) with a compact dark-themed searchable combobox/select supporting keyboard navigation, instant fuzzy filtering by graph ID/title or tier/model name, and clean truncation/tooltips.

- [ ] **Live agent output in the UI as it executes**
  - Stream real-time worker/verifier stdout, tool calls, and assistant progress chunks live into the Inspector **Agent Output** tab while a node is `RUNNING`/`VERIFYING` (auto-follow toggle, live streaming indicator badge, incremental append via WebSocket `log` frames + fallback polling/reconnect catch-up, and wire `dag-worker`/`dag-verifier` and runner wrappers to emit live chunks to `POST /v1/graphs/{id}/nodes/{nodeId}/logs` as they work).

- [ ] **Update examples**
  - Refresh `examples/` (`feature-swarm`, `research-pipeline`, and add new examples) to showcase latest `dag` capabilities: MCP tools/resources (`dag mcp` & Streamable HTTP `/mcp`), dataset version history & restore, attached agent outputs, subscription utilization/tier config (`dag config`), and realistic multi-language/worktree gates.

- [ ] **Update Angular and dependencies**
  - Upgrade Angular (`@angular/*`, `@angular/material`, `@angular/cli`, `ngx-vflow`, TypeScript, Tailwind CSS, and Go module dependencies in `go.mod`) to the latest stable versions, fix any breaking API/theming changes, and verify full Go tests, `tsc --noEmit`, `ng build`, and embedded UI rendering.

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

- [x] **Specify `dag serve` start port**
  - Add a first-class `--port` / `-p` flag on `dag serve` (in addition to `--addr`), allow persisting a default start port in `.dag/config.json` (`dag config`), and support a configurable port range / auto-increment fallback when the requested start port is already in use while recording the bound address in `.dag/daemon.json`.

- [ ] **UI Tier-Agent Configuration Panel**
  - Wire a "Tier Defaults" modal/tab in the Angular UI directly to `GET /v1/config` and `PUT /v1/config` so operators can switch default models (`fast`, `standard`, `frontier`, e.g., `gemini-4-hydrogen`, `gemini-4-neon`, `claude-sonnet`) and shadow cost rates from the browser without dropping to the CLI.

- [ ] **Live WebSocket Sync for Direct-SQLite CLI Mutations**
  - When a local CLI worker falls back to direct SQLite WAL writes while `dag serve` is running, add a lightweight SQLite event-sequence watcher (or file mtime poll every ~500ms) inside `dag serve` so WebSocket UI clients receive live updates automatically even without HTTP requests.

- [x] **Turnkey DAG Execution & Headless CLI Runner (`dag run` / `dag run-worker`)**
  - Provide a built-in runner (`dag run <graph.yaml>` to apply and execute a DAG with a local worker pool until completion, plus `dag run-worker` for individual workers) wrapping `agy` / `claude -p --output-format json` / `codex`: automatically heartbeats in Go on `TTL/3` (zero LLM heartbeating), streams live stdout/stderr to `POST /v1/graphs/{id}/nodes/{nodeId}/logs`, captures full agent output/transcripts, parses real token/USD usage when available, and submits cleanly.

---

## Future Roadmap
- [ ] **PostgreSQL Backend (`--db postgres://...`)** implementing `internal/store.Store` for multi-host / team swarms.
- [ ] **Multi-Worker Concurrency & Worktree GC Command (`dag gc`)** to prune old failed worktrees and unreferenced artifact blobs.
- [ ] **Visual Live Event Timeline & Replay Scrubber** powered by the append-only `events` log (`seq 1..N`).
