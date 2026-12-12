# `dag` Agent Skills (`skills/`)

First-class skill bundles for **Antigravity (`agy`)** and **Claude Code (`claude`)**, also compatible with Codex, Cursor, and any `SKILL.md`-aware agent runtime:

| Skill | Role | Purpose |
| :--- | :--- | :--- |
| [`dag-orchestrator`](dag-orchestrator/SKILL.md) | Orchestrator | Interface-first decomposition, disjoint `write_scope` planning, live OCC surgery (`split`, `mutate`, `invalidate`, `approve`) |
| [`dag-worker`](dag-worker/SKILL.md) | Executor | Strict fenced-lease loop (`claim → hydrate → work → heartbeat → submit`), `blocked_by_spec` fast-fail |
| [`dag-verifier`](dag-verifier/SKILL.md) | Semantic Critic | Read-only cross-model/cross-worker rubric verification with file/line citations (`verify-report`) |

## Quick Install

Run the installer script for your target agent runtime(s):

```bash
# Install globally for both Antigravity (agy) and Claude Code (claude)
./skills/install.sh all

# Or target a specific location:
./skills/install.sh agy                 # global: ~/.gemini/config/skills/
./skills/install.sh claude              # global: ~/.claude/skills/
./skills/install.sh workspace /my/repo  # project-local: /my/repo/.agents/skills/
```

## Manual Installation

### Antigravity (`agy`)
- **Global (all projects):** `~/.gemini/config/skills/`
  ```bash
  mkdir -p ~/.gemini/config/skills
  cp -R skills/dag-orchestrator skills/dag-worker skills/dag-verifier ~/.gemini/config/skills/
  ```
- **Workspace (project-specific):** `.agents/skills/` at your repo root.

*(Note: `~/.gemini/antigravity-cli/` stores internal CLI app data and built-in skills mounted by name—user-discovered global skills live under `~/.gemini/config/skills/`.)*

### Claude Code (`claude`)
Copy or symlink the three folders into `~/.claude/skills/` (or project `.claude/skills/`):
```bash
mkdir -p ~/.claude/skills
cp -R skills/dag-orchestrator skills/dag-worker skills/dag-verifier ~/.claude/skills/
```

### MCP-Only Clients
For clients without shell access, register `dag mcp` as a stdio MCP server:
```json
{
  "mcpServers": {
    "dag": {
      "command": "dag",
      "args": ["mcp"]
    }
  }
}
```
