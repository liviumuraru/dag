# Reproducible Swarm Benchmark (`benchmark/`)

Compares a heterogeneous `dag` swarm (running a real `dag serve` daemon with concurrent TypeScript SDK, Python SDK, and stdio MCP workers) against an unstructured single-tier multi-agent baseline on a parallel feature-swarm DAG with:
- Parallel git worktree isolation & hard `diff_scope` enforcement
- Fast-tier retry + escalation to standard tier on gate failure
- Zero-token in-memory `git merge-tree` + test suite barrier
- Upstream cosmetic edit verifying Bazel-style Early Cutoff (0 downstream reruns)

## Run

```bash
# Default deterministic mock harness (zero API cost, CI-reproducible)
python3 benchmark/run_benchmark.py

# Machine-readable JSON report
python3 benchmark/run_benchmark.py --json

# Pluggable real local CLI agent mode
python3 benchmark/run_benchmark.py --mode real --agent-cmd 'claude -p "{prompt}"'
```
