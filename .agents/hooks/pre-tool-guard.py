#!/usr/bin/env python3
"""Antigravity PreToolUse guard for Project Ariel shell commands."""

import json
import re
import sys


def main() -> None:
    try:
        payload = json.load(sys.stdin)
    except Exception:
        print(json.dumps({"decision": "allow"}))
        return

    tool_call = payload.get("toolCall") or {}
    if tool_call.get("name") != "run_command":
        print(json.dumps({"decision": "allow"}))
        return

    args = tool_call.get("args") or {}
    cmd = str(args.get("CommandLine") or "")

    # 1. Guard against removed JDK 24/25 ZGC flag (-XX:+ZGenerational)
    if "-XX:+ZGenerational" in cmd or "-XX:-ZGenerational" in cmd:
        print(
            json.dumps(
                {
                    "decision": "deny",
                    "reason": (
                        "JDK 25 enables Generational ZGC by default via '-XX:+UseZGC'; "
                        "the legacy '-XX:+ZGenerational' flag was removed in JDK 24/25 and causes JVM startup failure."
                    ),
                }
            )
        )
        return

    # 2. Guard direct plantuml invocations (excluding helper script calls)
    if re.search(r"(^|[;&|\s])plantuml\s", cmd):
        if "-tsvg" in cmd and "-tpng" in cmd and not re.search(r"plantuml.*(&&|;).*plantuml", cmd):
            print(
                json.dumps(
                    {
                        "decision": "deny",
                        "reason": (
                            "Passing both '-tsvg' and '-tpng' in a single plantuml invocation only outputs the last format. "
                            "Run '.agents/skills/plantuml-architecture-sync/scripts/render-diagrams.sh' or invoke plantuml separately."
                        ),
                    }
                )
            )
            return
        if "docs/architecture" in cmd and "PLANTUML_LIMIT_SIZE" not in cmd:
            print(
                json.dumps(
                    {
                        "decision": "deny",
                        "reason": (
                            "Rendering docs/architecture/*.puml requires '-DPLANTUML_LIMIT_SIZE=8192' to prevent canvas clipping. "
                            "Use '.agents/skills/plantuml-architecture-sync/scripts/render-diagrams.sh'."
                        ),
                    }
                )
            )
            return

    print(json.dumps({"decision": "allow"}))


if __name__ == "__main__":
    main()
