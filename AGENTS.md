# `dag` — LLM & Agent Workspace Context

`dag` is a local-first, runtime-agnostic **Directed-Acyclic-Graph Swarm Orchestrator** shipped as a single static Go binary (`./dag`) with an embedded Angular 19 live control plane, SQLite WAL state store, Git worktree isolation, stdio & HTTP/SSE MCP server, and TypeScript/Python SDKs.

## Repository Layout

- `cmd/dag/` — Cobra CLI entrypoint (`main.go`, `init.go`, `config.go`); connects to running `dag serve` (`--port`/`-p`, default `7474`) via `.dag/daemon.json` or falls back to direct SQLite WAL access; `dag init --mcp` auto-configures MCP client integration.
- `internal/model/` — Core domain types (`Graph`, `Contract`, `Node`, `Edge`, `Lease`, `Artifact`, `NodeOutput`, `Worker`, `Event`, `GraphSnapshot`, `MutateRequest`, semantic error types) and canonical `SpecHash` / `InputDigest` hashing (`hash.go`).
- `internal/store/` — Postgres-ready `Store` / `ReadTx` / `Tx` interface (`store.go`) and dual-pool SQLite WAL implementation (`sqlite.go`: 1 writer + N readers).
- `internal/engine/` — Transactional graph execution engine (`engine.go`, `graph_ops.go`): `ApplyPlan`, OCC `Mutate`, topological sort, convexity-checked `MERGE_NODES`, `SPLIT_NODE`, `STALE` invalidation, Early Cutoff, critical path weights, and zero-token `merge`/`gate` execution.
- `internal/router/` — Capability & tier (`fast` / `standard` / `frontier`) lease router, fencing-token verification, 3-class failure escalation (`INFRA_OR_TIMEOUT`, `GATE_FAILED`, `BLOCKED_BY_SPEC`), `Executor ≠ Verifier` cross-model review, subscription shadow-cost tracking, and lease reaper.
- `internal/server/` — HTTP REST API (`/v1/...`), Streamable HTTP/SSE MCP endpoint (`/mcp`), WebSocket delta/log broadcaster (`hub.go`), and embedded Angular SPA handler (`server.go`).
- `internal/client/` — Go HTTP client with `.dag/daemon.json` auto-discovery.
- `internal/gitws/` — Git worktree lifecycle (`git worktree`), in-memory `git merge-tree --write-tree`, diff capture, and `dag-out/<graph>` output ref application.
- `internal/verify/` — Deterministic gate runner (`diff_scope`, `cmd`, `json_schema`, `file_exists`).
- `internal/artifacts/` — Content-addressed SHA-256 blob store (`.dag/artifacts/`).
- `internal/config/` — `.dag/config.json` per-tier model defaults, shadow cost rates, and `serve_port` (default `7474`).
- `internal/mcp/` — JSON-RPC 2.0 MCP server serving both stdio (`dag mcp`) and Streamable HTTP/SSE (`Handler()` mounted at `/mcp` in `dag serve`), exposing full orchestrator/worker tools and read-only `dag://` resources.
- `ui/` — Angular 19 standalone app (`ngx-vflow`, Angular Signals, Angular Material, Tailwind CSS, ELK layout). Compiled into `ui/dist/browser/` and embedded into Go via `ui/embed.go`.
- `sdk/ts/`, `sdk/py/` — Thin TypeScript & Python worker SDKs.
- `skills/` — Embedded `dag-orchestrator`, `dag-worker`, and `dag-verifier` skill definitions installed by `dag init`.
- `benchmark/` — Reproducible multi-agent benchmark (`run_benchmark.py`).

## Build, Test & Verification Commands

```bash
# Full build (Angular production bundle + single static Go binary)
make build

# Go tests (always use -race)
go test -race ./...

# Angular UI typecheck & production build
npx --prefix ui tsc -p ui/tsconfig.app.json --noEmit
npm --prefix ui run build

# SDK tests & benchmark
node --test sdk/ts/tests/sdk.test.ts
python3 -m unittest sdk/py/tests/test_sdk.py
python3 benchmark/run_benchmark.py
```

### Important Build & Worktree Gotchas
- **Embedded UI binary:** Changes under `ui/src/**` are **not** live in `dag serve` until you run `make build` (which runs `ng build` into `ui/dist/browser` and recompiles `./dag`).
- **Keep `ui/dist/browser/.gitkeep`:** `ui/dist/browser/*` is gitignored except `.gitkeep` (required for `go:embed` on fresh clones). If `ng build` removes `.gitkeep`, restore it (`touch ui/dist/browser/.gitkeep`).
- **UI typecheck inside ephemeral Git worktrees:** Worktrees do not contain gitignored `ui/node_modules`. Temporarily symlink it and clean up afterward so `diff_scope` stays clean:
  ```bash
  ln -sfn /Users/liviumuraru/personal/workspace/dag/ui/node_modules ui/node_modules && ./ui/node_modules/.bin/tsc -p ui/tsconfig.app.json --noEmit; rc=$?; rm -f ui/node_modules; exit $rc
  ```
- **Binary on PATH:** `~/.local/bin/dag` symlinks to `./dag` in this repo root.
- **Daemon & MCP endpoints:** `dag serve` listens on `serve_port` from `.dag/config.json` (default `7474`, overridable via `--port` / `-p`) and mounts `/v1/...`, WebSocket, UI, and `/mcp` (Streamable HTTP/SSE); `dag mcp` runs over stdio, and `dag init --mcp` auto-configures MCP clients.

## Core Architectural Invariants (Do Not Break)

1. **All persistence goes through `internal/store.Store`:** Keep `Store` / `ReadTx` / `Tx` SQLite-agnostic (Postgres-ready). Every state mutation must update projections and append `events` inside a single `WithTx` (`BEGIN IMMEDIATE`) transaction.
2. **OCC & Fencing Tokens:** Graph mutations must enforce `expected_version == graph.version` (returning `*model.ConflictError` / HTTP `409` / CLI exit `3`). Lease heartbeats/submissions must verify active lease + matching `fencing_token` (returning `*model.LeaseRevokedError` / HTTP `409` / CLI exit `5`).
3. **Strict Agent Output Isolation:** `node_outputs` (attached agent logs/transcripts) are strictly for human/operator inspection (`Agent Output` UI tab, `dag inspect --output`). **Never** inject upstream `node_outputs` into downstream worker `ClaimResponse` (`InputArtifacts`, `PreviousArtifacts`, or `HintArtifacts`).
4. **Main Checkout Isolation:** Worker execution happens strictly in `.dag/worktrees/`; never mutate the user's main branch until `dag git apply`. Keep `.dag/` runtime state untracked.
5. **CLI Exit Codes:** `0` = OK, `2` = validation/contract error, `3` = OCC conflict, `4` = no matching work, `5` = lease revoked.
6. **Angular UI Conventions:**
   - Standalone components + Angular Signals (`signal`, `computed`, `effect`) — keep `ui/src/app/models.ts` in lockstep with `internal/model/types.go`.
   - **Stable node selection:** Never read `selectedNodeId()` inside the canvas layout `effect()` in `ui/src/app/app.component.ts` so WebSocket updates never reset layout or drop the selected node.
   - **Dark theme + Angular Material:** `ui/angular.json` loads Material's light `azure-blue.css` prebuilt theme; place dark-mode Material token overrides in `ui/src/styles.css` so text/icons remain high-contrast on `bg-slate-900`/`bg-slate-950`.
7. **MCP Parity Invariant:** Whenever any CLI command, engine operation, REST endpoint (`/v1/...`), config setting, or graph/node/version/output capability is added, changed, or removed in `dag`, you MUST update the MCP server (`internal/mcp/**` — tool schemas/handlers, `dag://` resources, and Streamable HTTP/SSE `Handler()`), `internal/client` if needed, and `internal/mcp/mcp_test.go` in the same change so `dag mcp` (stdio) and `/mcp` (Streamable HTTP/SSE) never drift behind the CLI or REST API.

## Working With `dag` on This Repo

- Active roadmap items live in `TODO.md`; architecture details live in `PLAN.md`.
- When planning or executing multi-step features via `dag`, use the installed skills (`dag-orchestrator`, `dag-worker`, `dag-verifier`), enforce `strict_scopes: true` with disjoint `write_scope` globs, and converge parallel coding branches into a `kind: merge` node.

## Session Work Queue (`./tmp/`)

Maintain a persistent per-session task/work queue file under `./tmp/` throughout every agent session:

1. **Per-Session File:** On the first task of a session, create `./tmp/` if needed and initialize a unique queue file for that session (e.g., `./tmp/queue-<session-id>.md` or `./tmp/queue-<YYYYMMDD-HHMMSS>-<short-id>.md`). Do **not** overwrite or reuse another session's queue file. (`./tmp/` is gitignored and must never be committed.)
2. **Continuous Maintenance:** Update the session queue file whenever any task is **added**, **started** (`[-]`), **completed** (`[x]`), **blocked** (`[!]`), or **removed**. Keep it accurate for the entire session.
3. **Show After Add / Remove:** Immediately after adding or removing any task in the queue file, display the updated queue contents (and file path) to the user in your reply so both human and agent stay aligned on what is queued, active, and done.
4. **Recommended Format:**
   ```markdown
   # Session Work Queue (<session-id>)

   - [-] Currently active task
   - [ ] Queued task 1
   - [ ] Queued task 2
   - [x] Completed task
   ```
