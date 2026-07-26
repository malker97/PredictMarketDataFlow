#!/usr/bin/env bash
set -euo pipefail

script=$(dirname "$0")/collect-deployment-evidence.sh
good='{
  "outcome": {
    "asset_id": "asset-1",
    "verdict": "EXACT",
    "content_comparison": "EXACT",
    "source_errors": [],
    "hashes": {"rest_reported_calculated_match": true},
    "view_sync_state": "Synced"
  },
  "rest_book_trusted": true,
  "view_snapshot_trusted": true
}'

printf '%s\n' "$good" | "$script" --validate-comparison asset-1
if printf '%s\n' "$good" | "$script" --validate-comparison wrong-asset; then
    echo "comparison gate accepted a response for the wrong asset" >&2
    exit 1
fi

bad=$(jq '.outcome.content_comparison = "MISMATCH"' <<<"$good")
if printf '%s\n' "$bad" | "$script" --validate-comparison asset-1; then
    echo "comparison gate accepted a content mismatch" >&2
    exit 1
fi
