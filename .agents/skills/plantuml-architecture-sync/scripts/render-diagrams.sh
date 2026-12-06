#!/usr/bin/env bash
set -euo pipefail

# Deterministic PlantUML Linter & Dual-Format Renderer (SVG + PNG) for Project Ariel
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
ARCH_DIR="${REPO_ROOT}/docs/architecture"
LINT_ONLY=false

if [[ "${1:-}" == "--lint-only" ]]; then
    LINT_ONLY=true
fi

shopt -s nullglob
PUML_FILES=("${ARCH_DIR}"/*.puml)
if [[ ${#PUML_FILES[@]} -eq 0 ]]; then
    echo "ERROR: No .puml files found in ${ARCH_DIR}" >&2
    exit 1
fi

echo "==> Checking PlantUML compatibility rules across ${#PUML_FILES[@]} diagram(s)..."
for puml in "${PUML_FILES[@]}"; do
    if grep -Eq '^[[:space:]]*!theme[[:space:]]+' "${puml}"; then
        echo "ERROR: '${puml}' contains '!theme' directive (unsupported in PlantUML 1.2020.02). Use explicit skinparam blocks." >&2
        exit 1
    fi
    if grep -Fq '`' "${puml}"; then
        echo "ERROR: '${puml}' contains raw Markdown backticks (\`). Use \"\"...\"\" for monospace formatting in PlantUML." >&2
        exit 1
    fi
done
echo "    Syntax lint passed (zero !theme directives, zero raw backticks)."

if [[ "${LINT_ONLY}" == "true" ]]; then
    for puml in "${PUML_FILES[@]}"; do
        base="${puml%.puml}"
        if [[ ! -s "${base}.svg" || ! -s "${base}.png" ]]; then
            echo "ERROR: Missing rendered .svg or .png artifact for ${puml}" >&2
            exit 1
        fi
    done
    echo "    Artifact presence check passed (.svg and .png exist for all .puml files)."
    exit 0
fi

if ! command -v plantuml >/dev/null 2>&1; then
    echo "ERROR: 'plantuml' binary is not installed on PATH." >&2
    exit 1
fi

echo "==> Pass 1/2: Rendering SVG artifacts (-DPLANTUML_LIMIT_SIZE=8192 -tsvg)..."
plantuml -DPLANTUML_LIMIT_SIZE=8192 -tsvg "${PUML_FILES[@]}"

echo "==> Pass 2/2: Rendering PNG artifacts (-DPLANTUML_LIMIT_SIZE=8192 -tpng)..."
plantuml -DPLANTUML_LIMIT_SIZE=8192 -tpng "${PUML_FILES[@]}"

for puml in "${PUML_FILES[@]}"; do
    base="${puml%.puml}"
    if [[ ! -s "${base}.svg" || ! -s "${base}.png" ]]; then
        echo "ERROR: Expected non-empty '${base}.svg' and '${base}.png' after render." >&2
        exit 1
    fi
done

echo "==> Successfully rendered and verified SVG + PNG diagrams in ${ARCH_DIR}."
