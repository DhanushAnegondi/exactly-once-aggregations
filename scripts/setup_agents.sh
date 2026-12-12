#!/usr/bin/env bash
# Install the skills and agents this project uses. .gitignore keeps them out of the repo; provenance: .claude/SOURCES.md
set -euo pipefail
cd "$(dirname "$0")/.."
UNISHARE=${UNISHARE:-../Unishare_asc}
[ -d "$UNISHARE" ] || git clone -q https://github.com/DhanushAnegondi/Unishare_asc "$UNISHARE"
export DISABLE_TELEMETRY=1

# Unishare packs: core, de, design (skills, role agents)
mkdir -p .claude/skills
for pack in core de design; do
  cp -r "$UNISHARE/$pack/skills/." .claude/skills/
  mkdir -p ".claude/agents/uni-$pack" && cp -r "$UNISHARE/$pack/agents/." ".claude/agents/uni-$pack/"
done

# pstack straight from upstream (cursor/plugins), skills + agents + the harness docs its adapters link to
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
git clone -q --depth 1 --filter=blob:none --sparse https://github.com/cursor/plugins "$tmp/plugins"
git -C "$tmp/plugins" sparse-checkout set pstack
cp -r "$tmp/plugins/pstack/skills/." .claude/skills/
mkdir -p .claude/agents/uni-pstack && cp -r "$tmp/plugins/pstack/agents/." .claude/agents/uni-pstack/
[ -d "$tmp/plugins/pstack/docs" ] && mkdir -p .claude/docs && cp -r "$tmp/plugins/pstack/docs/." .claude/docs/pstack-harness/
git -C "$tmp/plugins" rev-parse HEAD > .claude/.pstack-commit

# Upstream skill repos (copied, not linked)
for repo in DietrichGebert/ponytail caru-ini/stack-diagram cathrynlavery/diagram-design vercel-labs/agent-browser NVIDIA/auto-ontology; do
  npx -y skills add "$repo" --skill '*' -a claude-code --copy -y
done
npx -y skills add mattpocock/skills -a claude-code --copy -y --skill diagnosing-bugs --skill codebase-design \
  --skill domain-modeling --skill research --skill improve-codebase-architecture --skill grill-with-docs

# agent-browser CLI + Chrome for Testing (dataset research, screenshots)
(cd tools/browser && npm install --save-dev agent-browser@latest && npx agent-browser install)
