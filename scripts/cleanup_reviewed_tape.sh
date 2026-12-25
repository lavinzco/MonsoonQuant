#!/usr/bin/env bash
# Deletes a completed daily compressed market-data tape AFTER daily review succeeds.
# Usage:
#   ./scripts/cleanup_reviewed_tape.sh                      # deletes yesterday (UTC)
#   ./scripts/cleanup_reviewed_tape.sh 2026-12-24           # deletes specific UTC date
#   ./scripts/cleanup_reviewed_tape.sh 2026-12-24 data/md/multi_md
set -euo pipefail

TARGET_DATE="${1:-$(date -u -d 'yesterday' +%Y-%m-%d)}"
TAPE_PREFIX="${2:-data/md/multi_md}"
TODAY_UTC="$(date -u +%Y-%m-%d)"

if [[ "$TARGET_DATE" == "$TODAY_UTC" ]]; then
  echo "Refusing to delete today's active tape ($TODAY_UTC)." >&2
  exit 1
fi

TARGET_FILE="${TAPE_PREFIX}_${TARGET_DATE}.jsonl.gz"
if [[ -f "$TARGET_FILE" ]]; then
  rm -f -- "$TARGET_FILE"
  echo "Deleted reviewed tape: $TARGET_FILE"
else
  echo "No tape file found for $TARGET_DATE at $TARGET_FILE"
fi
