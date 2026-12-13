#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET="${1:-all}"
WORKSPACE_DIR="${2:-.}"
SKILLS=(dag-orchestrator dag-worker dag-verifier)

install_to() {
  local dest="$1"
  mkdir -p "$dest"
  for s in "${SKILLS[@]}"; do
    rm -rf "${dest}/${s}"
    cp -R "${SCRIPT_DIR}/${s}" "${dest}/${s}"
    echo "Installed ${s} -> ${dest}/${s}"
  done
}

case "$TARGET" in
  agy)
    install_to "${HOME}/.gemini/config/skills"
    ;;
  claude)
    install_to "${HOME}/.claude/skills"
    ;;
  workspace)
    install_to "${WORKSPACE_DIR}/.agents/skills"
    ;;
  all)
    install_to "${HOME}/.gemini/config/skills"
    install_to "${HOME}/.claude/skills"
    ;;
  *)
    echo "Usage: $0 [agy|claude|workspace [dir]|all]" >&2
    exit 1
    ;;
esac
