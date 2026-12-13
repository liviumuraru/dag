# `dag` — Directed-Acyclic-Graph Swarm Orchestrator

## What?

`dag` is a **local-first, runtime-agnostic coordination fabric for autonomous coding and research agent swarms**, packaged as a **single static binary** with an **embedded live UI control plane**.

Instead of letting multiple AI agents overwrite each other in a shared working directory or pass bloated chat transcripts back and forth, `dag` coordinates heterogeneous agents (Antigravity `agy`, Claude Code `claude`, Codex, MCP clients, or custom scripts) around four core mechanisms:

1. **Contract-Driven DAGs & Isolated Git Worktrees:** Every coding task gets an explicit Definition of Done (typed inputs/outputs, `write_scope` globs, deterministic test/schema gates) and executes inside its own ephemeral Git worktree (`.dag/worktrees/`). Your main checkout is **never touched** until you explicitly run `dag git apply`.
2. **Zero-Token Merge Barriers:** Parallel coding branches converge into `kind: merge` nodes where `dag` runs an in-memory `git merge-tree --write-tree` + full integration test suite with **0 LLM tokens**, falling back to an agent worktree pre-loaded with conflict markers only if there is an actual conflict or test failure.
3. **Bazel-Style `STALE` Invalidation & Early Cutoff:** Every node is hashed by its contract + upstream artifact hashes (`InputDigest`). When you edit an upstream node live, downstream nodes ripple to `STALE`—and if the upstream re-run produces the exact same output hash, downstream nodes flip `STALE → DONE` instantly with **0 tokens spent**.
4. **Heterogeneous Capability & Cost-Tier Routing + Live Visual Surgery:** Route routine tasks to `fast` models, complex code to `standard`, and hard debugging/reviews to `frontier`—with automatic escalation on gate failure, enforced `Executor ≠ Verifier` cross-model reviews, fencing tokens that reject zombie submissions, and real-time graph editing (`Edit`, `Split`, `Merge`, `Pause`, `Approve`) in the browser without restarting the daemon.

---

## How to Use (Agentic Workflow)

### 1. Build & Put `dag` on Your `PATH`
```bash
# Build the embedded Angular UI + single static Go binary
make build

# Symlink onto PATH so agents and subshells can invoke `dag` directly
ln -sf "$(pwd)/dag" ~/.local/bin/dag
```

### 2. Initialize Your Project & Start the Control Plane
Inside any repository you want an agent swarm to work on:

```bash
cd /path/to/your/repo

# Creates .dag/ (SQLite WAL DB, artifact store, worktrees), adds .dag/ to .gitignore,
# and installs the 3 embedded skills into .agents/skills/ (agy) & .claude/skills/ (claude)
dag init

# Start the local HTTP/WebSocket daemon + live browser control plane
dag serve --addr 127.0.0.1:7474 --ui

# Optional: customize per-run shadow USD estimates for subscription workers
dag serve --addr 127.0.0.1:7474 --ui \
  --shadow-fast 0.015 --shadow-standard 0.060 --shadow-frontier 0.250
```

*(Tip: use `dag init --skills global` if you also want the skills installed globally to `~/.gemini/config/skills/` and `~/.claude/skills/`.)*

Open **[http://127.0.0.1:7474](http://127.0.0.1:7474)** in your browser.

### 3. Run Turnkey Headless Execution (`dag run` / `dag run-worker`)
For fully automated execution without manually juggling worker terminals, use `dag`'s built-in headless CLI runner wrapping `agy`, `claude`, `codex`, or any custom `--cmd` (`exec` backend):

```bash
# Apply and run a DAG to completion purely in-process (no `dag serve` needed;
# automatically attaches to a running daemon if `.dag/daemon.json` is present)
dag run plan.yaml -j 4

# Same, but also spin up an ephemeral live UI + WebSocket server during the run
dag run plan.yaml -j 4 --serve

# Resume an existing graph with explicit runtime/model overrides & cross-model verifier
dag run --graph g1 --runtime claude --verifier-runtime agy --verifier-model gemini-4-neon

# Or run an individual headless worker loop (automatic TTL/3 Go heartbeating,
# live log streaming to node_outputs, token/USD parsing, and clean submission)
dag run-worker --graph g1 --tier standard --role executor --wait 30s
```

The runner reads default `(runtime, model)` mappings per tier (`fast`, `standard`, `frontier`) from `.dag/config.json` (`dag config show`), stages non-git artifacts outside the worktree so `diff_scope` stays clean, auto-approves edits inside isolated worktrees (`--sandbox` to restrict; verifiers always run read-only), and kills subprocess trees immediately if a lease is revoked.

### 4. Or Launch Interactive Agent Sessions Manually

1. **Orchestrator Agent (1 session — `agy` or `claude`):**
   Prompt it to decompose your feature into a contract-driven DAG:
   > *"Use the `dag-orchestrator` skill. Break down \<feature description\> into an interface-first DAG plan with disjoint `write_scope` globs, deterministic test gates, and a final `merge` node. Apply it to graph `g1`."*

   The graph appears immediately in the browser UI. You can review and adjust node tiers, capabilities, scopes, gates, or edges directly in the UI before or during execution.

2. **Parallel Worker Agents (2–N sessions — mix any runtimes/models/tiers):**
   Open separate agent terminals (for example, a fast/cheap model for routine modules and a stronger standard model for core logic/escalations):
   > *"Use the `dag-worker` skill. Loop on graph `g1` claiming tasks with `--caps code:go,git --tier fast --model haiku --wait 30s` until no work remains."*
   > *"Use the `dag-worker` skill. Loop on graph `g1` claiming tasks with `--caps code:go,git --tier standard --model claude-sonnet --wait 30s` until no work remains."*

3. **Optional Independent Verifier Agent (Different Model):**
   For nodes with `verification.semantic.required: true`:
   > *"Use the `dag-verifier` skill. Loop on graph `g1` claiming `--role verifier --caps review:go,review:security --tier standard` and grade diffs strictly against the rubric."*

4. **Supervise & Mutate Live in the Browser UI (`http://127.0.0.1:7474`):**
   - Click any node to open it in the **resizable Inspector** panel (drag its left edge to widen diffs or contract YAML; node selection remains **stable** across live WebSocket graph updates) to edit its contract via the **Form** (or **YAML**) editor, inspect artifacts and colored **Git diffs**, or review failing test/critic reports.
   - Drag between node handles to add edges, click **Split Node** to break a stuck task mid-flight (preserving its partial worktree diff as a hint), **Merge** nodes, **Force STALE**, **Pause**, or **Approve / Reject** `AWAITING_HUMAN` gates.

5. **Apply the Verified Output Branch:**
   Once the terminal node reaches `DONE`, verified code sits cleanly on `refs/heads/dag-out/g1` (your main checkout is untouched). Click **Git Apply** in the UI toolbar or run:
   ```bash
   git log -p HEAD..dag-out/g1   # inspect first
   dag git apply --graph g1      # fast-forward / merge into your current branch
   ```

---

## Performance & Cost Improvement Claim

`benchmark/run_benchmark.py` runs a reproducible 5-node coding feature swarm across two phases:
- **Phase 1:** `define-interface` → 3 parallel code modules (`mod-auth`, `mod-ratelimit`, `mod-metrics`, where `mod-auth` intentionally fails its first `fast` attempt on a deterministic test and escalates to `standard`) → `integrate-merge`.
- **Phase 2:** A cosmetic wording edit to `define-interface` whose re-run emits the identical file content (identical Git `tree_sha`).

### Measured Results (`python3 benchmark/run_benchmark.py`)

| System | LLM Calls | Total Cost (USD) | Sim Latency (s) | Pass Rate | Zero-Token Merges | Early Cutoff Hits |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| Unstructured Multi-Agent Baseline *(all-frontier)* | 11 | $2.6400 | 2.750s | 66.7% | 0 | 0 |
| **Heterogeneous `dag` Swarm (TS + Py + MCP)** | **6** | **$0.2010** | **0.580s** | **100.0%** | **1** | **4** |

- **Headline Result:** **92.4% cost reduction**, **4.74× simulated latency speedup**, and **100% pass rate** (`$0.2010` vs `$2.6400`).

### Transparent Breakdown (What Was Real vs. Modeled)
- **Actually Executed (Real):** The `dag` row runs against a live `dag serve` daemon, real Git repo worktrees, concurrent TypeScript SDK + Python SDK + stdio MCP workers, deterministic `diff_scope`/`cmd` gates, a real in-memory `git merge-tree` zero-token merge, and real Bazel-style Early Cutoff on a live `EDIT_CONTRACT` mutation.
- **Simulated (Zero API Cost):** Default `--mode mock` does not call external LLM APIs. Per-call costs/latencies use fixed tier profiles (`fast: $0.012`, `standard: $0.055`, `frontier: $0.240`), and the baseline is an analytical model of a flat all-`frontier` swarm with 1 shared-checkout collision retry, 1 LLM merge call, and blind downstream re-runs on upstream edits.
- **Where the Savings Come From:**
  1. **Structural Call Reduction (11 → 6 calls, −45.5%):** Purely from `dag`'s engine—1 call saved by zero-token `merge-tree` and 4 downstream re-runs eliminated by Early Cutoff.
  2. **Tier Routing (~47% additional savings vs. all-`frontier`):** Routing routine modules to `fast` and reserving `standard`/`frontier` for complex or escalated steps. *(Even compared against an all-`standard` baseline at `11 × $0.055 = $0.605`, `dag`'s `$0.201` is still a **66.8% reduction**.)*
- **Run with Real Local Agents:**
  ```bash
  python3 benchmark/run_benchmark.py --mode real --agent-cmd 'claude -p "{prompt}"'
  ```

---

## UI Abbreviations, Badges & Node Statuses

### Node Card Badges & Symbols

| Badge / Symbol | Meaning |
| :--- | :--- |
| **`CP 6.5`** *(gold badge + outline)* | **Critical Path weight** — node lies on the longest bottleneck chain in the DAG (sum of estimated weights to completion). Prioritized by the router so bottlenecks stay moving. |
| **`a0` / `a1` / `a2`** | **Attempt count** — number of executor attempts run (`a0` = not yet attempted, `a1` = first try, `a2` = retry #1, etc.). |
| **`fast` / `standard` / `frontier`** | **Effective minimum model tier** required to claim the node. Automatically escalates `fast → standard → frontier` on repeated gate failures. |
| **`code` / `generic` / `merge` / `gate`** | **Node kind:**<br>• `code` — isolated Git worktree with `write_scope` enforcement.<br>• `generic` — non-code task (research, JSON, writing).<br>• `merge` — zero-token `git merge-tree` + tests (falls back to agent worktree only on conflict/failure).<br>• `gate` — deterministic check and/or human approval checkpoint (no worker lease). |
| **`⏸`** | Node (or its subgraph) is **paused** and skipped by workers. |
| **`model · 00:14`** | Active worker model + live lease elapsed timer (`MM:SS`). Dimmed after completion to show last executor model. |

### Node Statuses (`state`)

| Status | Visual | Meaning |
| :--- | :--- | :--- |
| **`DRAFT`** | Gray | Newly created before dependency evaluation. |
| **`BLOCKED`** | Slate | Waiting for one or more upstream parents to reach `DONE`. |
| **`READY`** | Indigo | All dependencies `DONE`; eligible for worker lease claim. |
| **`LEASED`** | Sky blue | Claimed by a worker with a fencing token, starting up. |
| **`RUNNING`** | Sky blue *(glow)* | Actively executing in a worker. |
| **`VERIFYING`** | Violet | Deterministic checks passed; awaiting independent semantic verifier (`Executor ≠ Verifier`). |
| **`AWAITING_HUMAN`** | Amber | Automated checks passed; awaiting human **Approve** / **Reject** in Inspector. |
| **`DONE`** | Emerald | Completed and verified. |
| **`STALE`** | Amber *(hatched stripes)* | Upstream changed; checks **Early Cutoff** (0 tokens if hashes match) or fast re-verify before re-running. |
| **`FAILED`** | Rose | Attempt failed execution or verification. |
| **`NEEDS_REPLAN`** | Rose | Hit `max_retries`, worker reported `blocked_by_spec`, or unresolvable merge conflict—needs surgery (`Edit`, `Split`, or `Escalate`). |
| **`CANCELLED`** | Slate | Manually cancelled; active leases revoked. |

### Edges & Control Plane Terms
- **`artifact → input`** *(blue arrow)*: **`DATA` edge** — passes a content-addressed output artifact from parent to child (included in `InputDigest` for Early Cutoff).
- **`ORDER`** *(gray arrow)*: Ordering dependency only (no artifact passed).
- **`v12`**: Graph **version** used for Optimistic Concurrency Control (OCC) so concurrent mutations never overwrite each other.
- **`LIVE WS` / `seq #42`**: Real-time WebSocket delta stream status and latest immutable event-log sequence number.
- **`on_active`** (`PREEMPT` / `DRAIN_THEN_RECONCILE` / `REJECT`): Controls how live edits affect currently `RUNNING` nodes (`PREEMPT` immediately revokes active leases via fencing token; `DRAIN_THEN_RECONCILE` lets active attempts finish then checks digests; `REJECT` aborts the edit with HTTP `409`).
- **Resizable Inspector & Stable Node Selection**: Drag the Inspector's left border to resize the panel while reviewing diffs or YAML; the selected node stays pinned in the Inspector across real-time WebSocket refreshes.

### Subscription Utilization & Shadow Cost Tracking
Subscription-backed agents (such as Antigravity or Claude Pro/Max) do not report per-call API dollar invoices. Instead of displaying a misleading `$0.00` burn, `dag` automatically tracks per-graph and per-node **utilization** (attempt counts, wall-clock compute time, zero-token merges, early-cutoff hits) alongside tier-weighted **shadow USD** estimates:

- **`BillingMode`** (`utilization.billing_mode` on graph snapshots):
  - **`subscription`**: Default when no worker reports explicit API spend. The top-bar **Burn** indicator switches cleanly to **`Sub · N runs · <time> · ~$X.XXXX est`**, showing runs, cumulative compute time, and equivalent shadow USD.
  - **`api`**: Active when all metered runs report actual pay-per-token spend (`--cost-usd` / `--input-tokens` / `--output-tokens` on `dag submit`).
  - **`hybrid`**: Active when a graph mixes subscription workers and pay-per-token API workers, surfacing both actual API spend and subscription shadow estimates.
- **Configurable Tier Shadow Rates (`dag serve`)**: Override the default per-attempt equivalent USD rates when starting the daemon:
  - `--shadow-fast` *(default `0.015`)* — shadow USD per `fast`-tier attempt
  - `--shadow-standard` *(default `0.060`)* — shadow USD per `standard`-tier attempt
  - `--shadow-frontier` *(default `0.250`)* — shadow USD per `frontier`-tier attempt

---

## Development & Verification

```bash
make build                                # Build Angular UI + single static Go binary
go test -race ./...                       # Run Go unit, property, git worktree, HTTP/WS & MCP tests
node --test sdk/ts/tests/sdk.test.ts      # Run TypeScript SDK tests (AbortSignal lease revocation)
python3 -m unittest sdk/py/tests/test_sdk.py  # Run Python SDK tests (asyncio.Event lease revocation)
python3 benchmark/run_benchmark.py        # Run reproducible heterogeneous swarm benchmark
```

## UI
TODO: better docs here, update image
<img width="1726" height="842" alt="image" src="https://github.com/user-attachments/assets/04b99102-8f32-4a3d-ac7f-9be4255585ce" />

