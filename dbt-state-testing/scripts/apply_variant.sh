#!/usr/bin/env bash
# Usage: scripts/apply_variant.sh <tc1|tc2|tc3> <baseline|read|unread>
set -euo pipefail
cd "$(dirname "$0")/.."
tc="$1"; variant="$2"
cp "variants/${tc}_${variant}.sql" "models/base/${tc}_base.sql"
echo "Applied ${tc} ${variant} to models/base/${tc}_base.sql"
