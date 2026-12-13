# Contributing to `dag`

Thank you for your interest in contributing to **`dag`**! This guide covers local setup, coding invariants, and the Pull Request rules enforced on `main`.

---

## 1. Finding Something to Work On

- Check [TODO.md](TODO.md) for the active roadmap and open issues on GitHub.
- For **small bug fixes, docs, or tests**, feel free to open a PR directly.
- For **new features, schema changes, or architectural changes**, please open an issue or discussion first so we can align on contracts and scope before you invest time coding.

---

## 2. Development Setup

### Prerequisites
- **Go** matching [go.mod](go.mod)
- **Git** `>= 2.38` (required for in-memory `git merge-tree --write-tree` tests)
- **Node.js** `22+` and `npm` (for the embedded Angular 19 UI and TypeScript SDK)
- **Python** `3.12+` (for Python SDK tests and benchmark)

### Common Commands

```bash
# Install UI dependencies (first time)
npm --prefix ui ci

# Build the embedded Angular UI + single static Go binary
make build

# Run Go static checks and race-enabled tests
go vet ./...
go test -race ./...

# Typecheck and build Angular UI
./ui/node_modules/.bin/tsc -p ui/tsconfig.app.json --noEmit
npm --prefix ui run build

# Run TypeScript & Python SDK tests (requires ./dag binary built)
node --test sdk/ts/tests/sdk.test.ts
python3 -m unittest sdk/py/tests/test_sdk.py
```

> **Note:** Changes under `ui/src/**` are embedded into the Go binary via `ui/embed.go`. Run `make build` before manually testing `dag serve` with UI changes. Keep `ui/dist/browser/.gitkeep` intact and never commit compiled `ui/dist/browser/*` assets or the `./dag` binary.

---

## 3. Pull Request Rules & Review Policy

`main` is protected by GitHub repository rulesets:

1. **Pull Requests Only:** Direct pushes, force-pushes, and branch deletions on `main` are blocked. External contributors should **fork** the repository, push a topic branch (e.g., `feat/<topic>` or `fix/<topic>`) to their fork, and open a Pull Request targeting `main`. Collaborators may push topic branches directly and open PRs targeting `main`.
2. **Required CI Checks (All Must Pass):**
   - **`Go Test & Build`** — `go vet ./...`, `go test -race ./...`, and `CGO_ENABLED=0 go build ./cmd/dag`
   - **`UI Typecheck & Build`** — `tsc -p ui/tsconfig.app.json --noEmit` and `npm --prefix ui run build`
   - **`SDK Tests`** — TypeScript (`node --test`) and Python (`unittest`) SDK suites
3. **Review & Approval:**
   - At least **1 approving review** is required before merging.
   - Pushing new commits dismisses stale approvals.
   - All review comment threads must be resolved before merge.
4. **Merge Method & Cleanup:**
   - Merge commits and squash merges are supported; head branches are deleted automatically upon merge.
5. **Clean PR Hygiene:**
   - Keep PRs focused on a single concern.
   - Include a clear description of **what changed**, **why**, and **how it was verified** (include screenshots/recordings for UI changes).
   - Never commit runtime or generated files (`.dag/`, `/dag`, `/tmp/`, `ui/node_modules/`, `ui/dist/browser/*` except `.gitkeep`).

### Commit Message Style
Use short, descriptive, conventional commit subjects:
- `feat(mcp): add dag_versions resource template`
- `fix(ui): keep node selection stable across WS refreshes`
- `docs: clarify dag init --mcp options`
- `test(engine): cover OCC conflict on version restore`
- `ci: cache Go module downloads`

---

## 4. Architectural Invariants (PR Checklist)

Before opening a PR, verify that your changes uphold these core invariants (also documented in [AGENTS.md](AGENTS.md)):

- [ ] **Store Abstraction (`internal/store`):** All state persistence goes through `store.Store` / `ReadTx` / `Tx` (keep it Postgres-ready). State transitions must update projections and append `events` inside a single `WithTx` transaction.
- [ ] **OCC & Fencing Tokens:** Mutating graph operations enforce `expected_version == graph.version` (`*model.ConflictError` / HTTP `409` / CLI exit `3`). Lease operations verify active lease + `fencing_token` (`*model.LeaseRevokedError` / HTTP `409` / CLI exit `5`).
- [ ] **MCP Parity:** Any addition, modification, or removal of a CLI command, engine operation, REST endpoint (`/v1/...`), or config field **must also update** `internal/mcp/` (tool schemas/handlers, `dag://` resources, Streamable HTTP/SSE `Handler()`), `internal/client/` if needed, and `internal/mcp/mcp_test.go` in the same PR.
- [ ] **Strict Agent Output Isolation:** Attached `node_outputs` (agent logs/transcripts) are for human/operator observability only—never inject upstream `node_outputs` into downstream worker `ClaimResponse` payloads.
- [ ] **UI & Model Lockstep:** Keep `ui/src/app/models.ts` aligned with `internal/model/types.go`, avoid reading `selectedNodeId()` inside the canvas layout `effect()` in `app.component.ts`, and place dark-theme Angular Material overrides in `ui/src/styles.css`.
- [ ] **Tests Included:** New behavior and bug fixes include targeted unit/integration tests that pass under `go test -race ./...`.

---

## 5. AI-Assisted Contributions

AI-assisted contributions—including dogfooding `dag` itself—are welcome, provided that:
- Your agent follows [AGENTS.md](AGENTS.md) (symlinked as `CLAUDE.md` and `GEMINI.md` for Claude Code and Gemini/Antigravity).
- You personally review every line of the diff, run all tests locally, and understand the changes you submit.

---

## 6. Security & Licensing

- **Security issues:** Please do **not** open public issues for security vulnerabilities. Report them privately via GitHub Security Advisories on this repository.
- **License:** By contributing to `dag`, you agree that your contributions will be licensed under the [MIT License](LICENSE).
