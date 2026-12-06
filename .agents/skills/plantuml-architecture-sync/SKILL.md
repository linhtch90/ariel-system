---
name: plantuml-architecture-sync
description: >-
  Use this skill when creating, updating, or rendering PlantUML (.puml)
  system design and sequence diagrams in docs/architecture/.
---

# Skill: Synchronize and Render PlantUML Architecture Diagrams

All system design diagrams live in `docs/architecture/` as version-controlled `.puml` files alongside their rendered `.svg` and `.png` outputs.

## Diagram Inventory
1. [`docs/architecture/system-architecture.puml`](../../../docs/architecture/system-architecture.puml) — 6-tier cloud-native architecture across all 7 microservices (`:8080`–`:8086`), Two-Tier Near-Cache (`NearCacheInvalidationSubscriber`), `SKIP LOCKED` Outbox, ClickHouse `MergeTree`, ScyllaDB `UNLOGGED BATCH`, Spring Batch 6, and AppCDS/HPA/KEDA.
2. [`docs/architecture/data-flow-sequence.puml`](../../../docs/architecture/data-flow-sequence.puml) — 3-phase sequence covering (Phase 1) `<15ms P99` synchronous Fast Path, (Phase 2) `SKIP LOCKED` Outbox relay + `Gatherers.windowFixed(100)` parallel polyglot sinks, and (Phase 3) Spring Batch 6 Keyset Seek & EOD settlement.
3. [`docs/architecture/scaling-resilience-topology.puml`](../../../docs/architecture/scaling-resilience-topology.puml) — 4-layer zero-repetition scaling (HPA vs KEDA + CronJob), Micrometer-bound Resilience4j pipeline (`ArielResilienceProperties`), and Multi-AZ HA topology.

## Verified PlantUML Layout & Syntax Rules (Zero Arrow Crossings)
1. **PlantUML `1.2020.02` Compatibility**:
   - Do NOT use `!theme` directives (unsupported in `1.2020.02`); use explicit `skinparam` blocks at the top of the file.
   - Use `""...""` for monospace code formatting inside labels instead of Markdown backticks (backticks render literally in PlantUML).
   - In sequence diagrams, use `par ... else ... end` (not `and`) for parallel fragments.
2. **Preventing Crossing Arrows & Repetition**:
   - Use `top to bottom direction` with `skinparam nodesep 45..50` and `skinparam ranksep 55..60`.
   - Order sibling components left-to-right within each tier to match the left-to-right order of their callers/targets in the adjacent tier (e.g., place `L1Cache` above `RiskSvc`, `L2Cache` above `IngestionSvc`, and `ClickHouse` on the right below `QuerySvc`) so vertical arrows never form an "X".
   - Avoid repeating identical component boxes across AZs; group by architectural layer and explain **Role / Why / Features / Tech** inside each component.
3. **Automated Lint & Dual-Format Render Script (Recommended)**:
   Run the bundled helper script [render-diagrams.sh](./scripts/render-diagrams.sh) (enforces zero `!theme` / zero raw backticks, runs separate `-tsvg` and `-tpng` passes with `-DPLANTUML_LIMIT_SIZE=8192`, and verifies output files; pass `--lint-only` for fast CI/syntax checks):
   ```bash
   .agents/skills/plantuml-architecture-sync/scripts/render-diagrams.sh
   ```
   *(Equivalent manual commands if needed: `plantuml -DPLANTUML_LIMIT_SIZE=8192 -tsvg docs/architecture/*.puml` followed by `plantuml -DPLANTUML_LIMIT_SIZE=8192 -tpng docs/architecture/*.puml`.)*
4. **Visual Inspection**:
   After rendering, read the `.png` files (`read_file`) to visually verify there are no crossed lines, raw backticks, overlapping labels, or clipped borders.
