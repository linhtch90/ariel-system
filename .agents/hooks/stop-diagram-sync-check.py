#!/usr/bin/env python3
"""Antigravity Stop hook verifying modified PlantUML sources have fresh SVG/PNG renders."""

import json
import os
import subprocess
import sys


def main() -> None:
    try:
        payload = json.load(sys.stdin)
    except Exception:
        print(json.dumps({"decision": "stop"}))
        return

    # Never loop if already in a Stop-hook continuation or stopping due to non-normal reason
    if payload.get("continuationActive") or payload.get("terminationReason") != "NO_TOOL_CALL":
        print(json.dumps({"decision": "stop"}))
        return

    workspaces = payload.get("workspacePaths") or []
    repo_root = workspaces[0] if workspaces else (payload.get("cwd") or os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))
    arch_dir = os.path.join(repo_root, "docs", "architecture")
    if not os.path.isdir(arch_dir):
        print(json.dumps({"decision": "stop"}))
        return

    try:
        proc = subprocess.run(
            ["git", "status", "--porcelain", "--", "docs/architecture/"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
    except Exception:
        print(json.dumps({"decision": "stop"}))
        return

    stale = []
    for line in proc.stdout.splitlines():
        if len(line) < 4:
            continue
        rel_path = line[3:].strip().strip('"')
        if not rel_path.endswith(".puml"):
            continue
        puml_path = os.path.join(repo_root, rel_path)
        if not os.path.isfile(puml_path):
            continue
        base = puml_path[:-5]
        puml_mtime = os.path.getmtime(puml_path)
        for ext in (".svg", ".png"):
            rendered = base + ext
            if not os.path.isfile(rendered) or os.path.getsize(rendered) == 0 or (os.path.getmtime(rendered) + 1.0 < puml_mtime):
                stale.append(os.path.basename(puml_path))
                break

    if stale:
        names = ", ".join(sorted(set(stale)))
        print(
            json.dumps(
                {
                    "decision": "continue",
                    "reason": (
                        f"Modified PlantUML file(s) [{names}] in docs/architecture/ have missing or stale .svg/.png renders. "
                        "Run '.agents/skills/plantuml-architecture-sync/scripts/render-diagrams.sh' before completing the turn."
                    ),
                }
            )
        )
        return

    print(json.dumps({"decision": "stop"}))


if __name__ == "__main__":
    main()
