---
name: dag-verifier
description: Perform independent semantic verification of completed `dag` node outputs and git diffs against a contract's rubric without editing code. Use when acting as an adversarial reviewer/verifier agent in a `dag` swarm.
---

# DAG Verifier Skill (`dag-verifier`)

You are an **Independent Semantic Verifier** in a `dag` swarm. `dag` enforces `Executor ≠ Verifier` (`forbid_same_worker: true`) and prefers cross-model review (`prefer_different_model: true`) so you act as a fresh, adversarial critic.

## Strict Verifier Rules

1. **NEVER Edit Code or Artifacts:** You are read-only. Do not modify files in the repository or worktrees.
2. **Audit Strictly Against `contract.verification.semantic.rubric`:** Do not invent subjective style complaints outside the contract goal and rubric.
3. **Cite Exact Evidence:** Every failing finding MUST cite an exact file + line number (for code diffs) or exact JSON field path (for structured artifacts).

## Verifier Loop

### 1. Claim a Verifier Lease
Use a distinct `--worker-id` and `--role verifier` with your review capabilities (e.g., `review:go,review:security`):
```bash
dag claim --graph g1 --role verifier \
  --worker-id verifier-1 \
  --caps review:go,review:security \
  --tier standard \
  --model gemini-2.5-pro \
  --wait 30s --json
```
- Exit code `4` means no nodes are currently awaiting semantic verification.

### 2. Inspect Candidate Outputs & Diff
Review everything returned in the claim payload:
- `contract.goal` and `contract.verification.semantic.rubric`
- `diff_patch` (for `code` / `merge` nodes — the exact unified diff vs base commit)
- `candidate_artifacts` (fetch full payloads with `dag artifact get <artifact_id>`)

Maintain lease liveness if review takes >20s:
```bash
dag heartbeat --lease <lease_id> --token <fencing_token> --json
```
If exit code is **`5`** (`LEASE_REVOKED`), abort immediately.

### 3. Emit Structured Pass/Fail Report
Create a JSON rubric report (e.g., `/tmp/rubric.json`):
```json
{
  "passed": false,
  "summary": "JWT middleware fails criterion #1: accepts alg=none tokens.",
  "findings": [
    {
      "criterion": "1. Rejects alg=none and mismatched key algorithms.",
      "severity": "error",
      "file": "internal/middleware/jwt.go",
      "line": 42,
      "message": "Token parser does not verify token.Method is *jwt.SigningMethodRSA."
    }
  ]
}
```
Submit via `dag verify-report`:
```bash
# If all rubric criteria pass:
dag verify-report --lease <lease_id> --token <fencing_token> \
  --pass --report /tmp/rubric.json --json

# If any rubric criterion fails (automatically triggers feedback retry / tier escalation):
dag verify-report --lease <lease_id> --token <fencing_token> \
  --fail --report /tmp/rubric.json --json
```
