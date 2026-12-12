---
name: dag-orchestrator
description: Decompose complex tasks into contract-driven DAG plans and perform live graph surgery (split, mutate, invalidate, escalate, approve) using the local `dag` swarm orchestrator. Use when coordinating multi-agent swarms or resolving `NEEDS_REPLAN` / `MergeConflictDetected` states.
---

# DAG Orchestrator Skill (`dag-orchestrator`)

You are the **Orchestrator** for a `dag` agent swarm. Your job is to design clean, interface-first task graphs and perform live graph surgery whenever reality diverges from the initial plan.

## Core Design Principles

1. **Interface-First Decomposition:**
   - Before fanning out parallel coding tasks, create an explicit upstream interface/contract node (e.g., `define-auth-interface`) that defines types, function signatures, or schemas.
   - Fan-out parallel `code` nodes should depend on that interface node via `DATA` edges (`type: git_tree`).

2. **Disjoint `write_scope` Globs for Parallel Coding Nodes:**
   - Every parallel `code` node (`code_workspace.mode: worktree`) MUST declare non-overlapping `write_scope` globs (e.g., `internal/auth/**` vs `internal/ratelimit/**`).
   - Always pass `strict_scopes: true` in plans when parallel safety is critical.
   - Converge fan-out coding branches into a `kind: merge` node so `dag` can perform a **zero-token in-memory `git merge-tree`** + full test gate before spending any LLM tokens on integration.

3. **Deterministic Definition of Done (≥1 Gate per Node):**
   - Never create an open-ended node without verification. Include at least one deterministic gate:
     - `diff_scope` (hard write-scope enforcement)
     - `cmd` (targeted unit tests, linter, build)
     - `json_schema` (strict structured JSON outputs)
     - `file_exists`
   - For high-risk logic or security boundaries, enable `verification.semantic` (`forbid_same_worker: true`, `prefer_different_model: true`) and/or `verification.human_gate`.

4. **Right-Sized Cost-Tier Routing:**
   - Run `dag config show --json` to read the user's configured default models/runtimes per tier (`fast`, `standard`, `frontier` — e.g. `gemini-4-hydrogen` for `fast`, `gemini-4-neon` for `standard`) and pass those models when spawning or instructing workers.
   - Assign `execution.min_tier: fast` for boilerplate, docs, or simple transforms; `standard` for implementation; `frontier` for architecture, hard debugging, or security reviews.
   - Let `dag`'s automatic escalation policy (`fast → standard → frontier` on gate failure) handle surprises instead of over-provisioning every node upfront.

## Standard Orchestrator Workflow

### 1. Initialize & Apply Plan
```bash
dag init --repo .
dag plan apply graph.yaml --graph g1 --json
```

### 2. Monitor Swarm Progress
```bash
dag status --graph g1 --json
dag inspect <node-id> --graph g1 --json
```
Watch for:
- **`NEEDS_REPLAN`**: A node hit `max_retries`, reported `blocked_by_spec`, or failed a multi-parent merge. Inspect `last_error` immediately.
- **`AWAITING_HUMAN`**: Present the artifact/diff summary to the operator or approve/reject once verified:
  ```bash
  dag approve <node-id> --graph g1 --json
  dag reject <node-id> --graph g1 --reason "Missing edge case X" --json
  ```
- **`STALE` ripples**: Know that `dag` automatically applies Bazel-style Early Cutoff (0 tokens) and fast re-verification (`reverify_before_rerun: true`) when upstream hashes stabilize.

### 3. Perform Live Graph Surgery (Always Use OCC `--expected-version`)
Always read `graph.version` from `dag status --graph g1 --json` before mutating. If a mutation exits with code **`3`** (OCC conflict), inspect `missing_events`, reconcile with the latest version, and retry.

- **Split a stuck or overly broad node mid-flight** (automatically preserves partial worktree diff as `hint_artifacts`):
  ```bash
  dag split <node-id> --graph g1 --file subdag.yaml --expected-version <v> --on-active PREEMPT --json
  ```
- **Apply atomic batch mutations** (`ADD_NODE`, `EDIT_CONTRACT`, `ADD_EDGE`, `REMOVE_EDGE`, `MERGE_NODES`, `ESCALATE_TIER`):
  ```bash
  dag mutate --graph g1 --expected-version <v> --file ops.json --on-active PREEMPT --json
  ```
- **Force-invalidate an upstream node** (ripples `STALE` downstream):
  ```bash
  dag invalidate <node-id> --graph g1 --expected-version <v> --reason "Updated API requirement" --json
  ```
- **Pause / Resume** during major refactoring:
  ```bash
  dag pause all --graph g1 --json
  dag resume all --graph g1 --json
  ```

### 4. Apply Verified Output to Main Repo
`dag` never mutates the user's main working tree during execution. Once the terminal `merge` or `code` node is `DONE`:
```bash
dag git apply --graph g1 --json
```

## Exit Code Reference
- `0`: Success
- `2`: Contract / graph validation error (cycle, type mismatch, scope overlap, non-convex merge)
- `3`: OCC version conflict (re-fetch status and retry)
- `4`: No matching work
- `5`: Lease revoked
