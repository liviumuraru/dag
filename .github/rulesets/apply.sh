#!/usr/bin/env bash
set -euo pipefail

# Idempotently apply open-source GitHub repository rulesets and hygiene settings.
# Usage:
#   ./.github/rulesets/apply.sh [owner/repo]
# Note: On GitHub Free, the repository must be public before rulesets can be created.

REPO="${1:-$(gh repo view --json nameWithOwner -q .nameWithOwner)}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "Applying repository hygiene settings on ${REPO}..."
gh api --method PATCH "repos/${REPO}" \
  -F allow_merge_commit=true \
  -F allow_squash_merge=true \
  -F allow_rebase_merge=false \
  -F delete_branch_on_merge=true \
  --silent

apply_ruleset() {
  local file="$1"
  local name
  name="$(jq -r '.name' "$file")"

  local existing_id
  existing_id="$(gh api "repos/${REPO}/rulesets" --jq ".[] | select(.name == \"${name}\") | .id" | head -n 1 || true)"

  if [[ -n "${existing_id}" ]]; then
    echo "Updating existing ruleset '${name}' (id=${existing_id})..."
    gh api --method PUT "repos/${REPO}/rulesets/${existing_id}" --input "$file" --jq '{id, name, target, enforcement}'
  else
    echo "Creating ruleset '${name}'..."
    gh api --method POST "repos/${REPO}/rulesets" --input "$file" --jq '{id, name, target, enforcement}'
  fi
}

apply_ruleset "${SCRIPT_DIR}/main-protection.json"
apply_ruleset "${SCRIPT_DIR}/release-tags.json"

echo "Done! Rulesets active on ${REPO}."
