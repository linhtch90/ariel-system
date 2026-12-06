#!/usr/bin/env bash
set -euo pipefail

# Validates all AI customization files (links, YAML frontmatter, hooks) and optionally runs ArielArchitectureGovernanceTest
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
RUN_GRADLE=false

if [[ "${1:-}" == "--with-gradle" ]]; then
    RUN_GRADLE=true
fi

python3 - "${REPO_ROOT}" <<'PY'
import glob
import json
import os
import re
import sys

repo = sys.argv[1]
errors = []

def parse_frontmatter(path):
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    if not text.startswith("---\n"):
        return None
    end = text.find("\n---\n", 4)
    if end == -1:
        return None
    block = text[4:end]
    keys = {}
    for line in block.splitlines():
        m = re.match(r"^([A-Za-z0-9_]+)\s*:\s*(.*)$", line)
        if m:
            keys[m.group(1)] = m.group(2).strip()
    return keys

# 1. Check .agents/rules/*.md frontmatter
valid_triggers = {"always_on", "model_decision", "glob", "manual"}
for rule_file in sorted(glob.glob(os.path.join(repo, ".agents/rules/*.md"))):
    fm = parse_frontmatter(rule_file)
    if not fm or fm.get("trigger") not in valid_triggers:
        errors.append(f"Rule missing valid YAML frontmatter 'trigger' ({valid_triggers}): {rule_file}")

# 2. Check .agents/skills/*/SKILL.md frontmatter
for skill_file in sorted(glob.glob(os.path.join(repo, ".agents/skills/*/SKILL.md"))):
    fm = parse_frontmatter(skill_file)
    if not fm or "name" not in fm or "description" not in fm:
        errors.append(f"Skill missing 'name' or 'description' frontmatter: {skill_file}")

# 3. Check .agents/agents/*.md frontmatter
for agent_file in sorted(glob.glob(os.path.join(repo, ".agents/agents/*.md"))):
    fm = parse_frontmatter(agent_file)
    for req in ("name", "description", "enable_write_tools"):
        if not fm or req not in fm:
            errors.append(f"Subagent missing '{req}' frontmatter: {agent_file}")

# 4. Check .agents/hooks.json if present
hooks_json = os.path.join(repo, ".agents/hooks.json")
if os.path.exists(hooks_json):
    try:
        with open(hooks_json, encoding="utf-8") as fh:
            hooks_cfg = json.load(fh)
        if not isinstance(hooks_cfg, dict):
            errors.append(".agents/hooks.json root must be a JSON object")
    except Exception as exc:
        errors.append(f"Invalid JSON in .agents/hooks.json: {exc}")

# 5. Check relative Markdown links across all AI customization files
md_candidates = [
    os.path.join(repo, "AGENTS.md"),
    os.path.join(repo, "CLAUDE.md"),
    os.path.join(repo, ".github/copilot-instructions.md"),
    os.path.join(repo, "services/AGENTS.md"),
    os.path.join(repo, "tests/AGENTS.md"),
] + sorted(glob.glob(os.path.join(repo, ".agents/**/*.md"), recursive=True))

md_files = [f for f in md_candidates if os.path.exists(f)]
link_count = 0
for md in md_files:
    base = os.path.dirname(md)
    with open(md, encoding="utf-8") as fh:
        content = fh.read()
    # Strip fenced code blocks before scanning links
    stripped = re.sub(r"```.*?```", "", content, flags=re.DOTALL)
    for m in re.finditer(r"\[([^\]]+)\]\(([^)]+)\)", stripped):
        target = m.group(2).split("#")[0].strip()
        if not target or target.startswith(("http://", "https://", "mailto:", "file://", "conversation://")):
            continue
        resolved = os.path.normpath(os.path.join(base, target))
        link_count += 1
        if not os.path.exists(resolved):
            errors.append(f"Broken relative link in {os.path.relpath(md, repo)}: '{target}' -> {resolved}")

if errors:
    print("AI Customization Audit FAILED:", file=sys.stderr)
    for e in errors:
        print(f"  - {e}", file=sys.stderr)
    sys.exit(1)

print(f"==> AI Customization Audit PASSED: {len(md_files)} markdown files, {link_count} relative links verified, 0 errors.")
PY

if [[ "${RUN_GRADLE}" == "true" ]]; then
    echo "==> Executing Java 25 Architectural Governance Suite..."
    (cd "${REPO_ROOT}" && ./gradlew :tests:ariel-load-and-chaos-tests:test --tests "*ArielArchitectureGovernanceTest" --no-daemon)
fi
