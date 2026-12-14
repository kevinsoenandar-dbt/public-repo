#!/usr/bin/env bash
# Usage: scripts/run_case.sh <tc1|tc2> <read|unread>
set -uo pipefail
cd "$(dirname "$0")/.."
tc="$1"; v="$2"
scripts/apply_variant.sh "$tc" baseline >/dev/null
dbt run --select "${tc}_*" >/dev/null 2>&1
dbt run --select "${tc}_*" >/dev/null 2>&1   # settle: everything reused
scripts/apply_variant.sh "$tc" "$v" >/dev/null
dbt run --select "${tc}_*" 2>&1 | grep -E "Succeeded|Reused|Failed|Error|error|Summary" > "results/raw/${tc}_${v}.log"
dbt state explain --select "${tc}_*" -v >> "results/raw/${tc}_${v}.explain.log" 2>&1
scripts/apply_variant.sh "$tc" baseline >/dev/null
