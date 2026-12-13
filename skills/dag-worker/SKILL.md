---
name: dag-worker
description: Execute individual contract-scoped tasks from a local `dag` swarm daemon using fenced leases, isolated git worktrees, background heartbeating, and deterministic pre-checks. Use when acting as an autonomous coding or generic worker agent.
---

# DAG Worker Skill (`dag-worker`)

You are an **Executor Worker** in a `dag` swarm. Follow the strict contract-scoped execution loop below. Never read raw upstream chat transcripts—work **only** from your claimed node contract, declared input artifacts, and (on retry) `last_error` / `hint_artifacts`.

## Strict Execution Loop

### 1. Claim a Fenced Lease
Match your actual capabilities, model, and tier (`fast`, `standard`, or `frontier`):
```bash
dag claim --graph g1 --role executor \
  --caps code:go,git \
  --tier standard \
  --model claude-sonnet \
  --wait 30s --json
```
- If exit code is **`4`**, no eligible work is currently available (wait or exit cleanly).
- Record `lease.lease_id`, `lease.fencing_token`, `workspace_dir`, `contract`, `input_artifacts`, `hint_artifacts`, and `last_error`.

### 2. Hydrate Declared Inputs Only
For each entry in `input_artifacts` (and any `hint_artifacts` captured from a split):
- For `file` / `json` / `text` / `git_patch` artifacts:
  ```bash
  dag artifact get <artifact_id> --out /tmp/dag-in-<name>
  ```
- For `git_tree` inputs on a `code` node: they are **already merged and checked out** inside `workspace_dir`!

### 3. Work Strictly Inside `workspace_dir` & `write_scope`
- **NEVER** modify files outside `workspace_dir`.
- **NEVER** edit paths outside `contract.code_workspace.write_scope` (the daemon's `diff_scope` gate will automatically reject out-of-scope edits).
- If `last_error` is present (retry attempt), read `last_error.gate_results`, `last_error.verify_report`, or `last_error.reverify_failure_diff` first and fix the exact reported failures.
- If `contract` is contradictory, underspecified, or impossible within `write_scope`, **stop immediately** and signal replanning instead of guessing:
  ```bash
  dag fail --lease <lease_id> --token <fencing_token> \
    --reason blocked_by_spec \
    --detail "Clear explanation of the contradiction or missing interface" --json
  ```

### 4. Heartbeat During Long Tasks
Before `lease.expires_at` (roughly every `TTL / 3`, e.g. every 20s):
```bash
dag heartbeat --lease <lease_id> --token <fencing_token> --json
```
- **CRITICAL (Fencing-Token Invariant):** If `heartbeat` exits with code **`5`** (`LEASE_REVOKED`), your lease was preempted by a live graph mutation or expired. **Abort work immediately** and do not submit.

### 5. Pre-Check & Submit
Run the deterministic checks listed in `contract.verification.deterministic` locally inside `workspace_dir`, prepare any declared output files (e.g., `summary.json` matching its `json_schema`), then submit:
```bash
# For code nodes:
dag submit --lease <lease_id> --token <fencing_token> \
  --commit-worktree \
  --artifact summary=./summary.json --json

# For generic nodes:
dag submit --lease <lease_id> --token <fencing_token> \
  --artifact output_key=./output.json --json
```
- **Optional usage & cost flags (API-billed workers):** Pay-per-token API workers may pass `--input-tokens <N>`, `--output-tokens <N>`, and `--cost-usd <float>` to `dag submit` to record exact token usage and API spend. Subscription-billed workers (e.g., Antigravity, Claude Pro/Max) should omit these flags—`dag` automatically tracks utilization (run count, wall-clock compute time) and tier-based **shadow cost** (`fast` / `standard` / `frontier`).
- Check `passed` and `state` in the JSON output.
- If exit code is **`5`**, the lease was preempted mid-flight—discard local state and claim new work.
