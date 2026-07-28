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

"$script" --validate-run-id 123000-42 42 123000
"$script" --validate-run-id 183000-42 42 123000
for invalid in \
    '122999-42 42 123000' \
    '183001-42 42 123000' \
    '123000-41 42 123000' \
    'not-a-run 42 123000'; do
    read -r run_id pid started_at_ms <<<"$invalid"
    if "$script" --validate-run-id "$run_id" "$pid" "$started_at_ms"; then
        echo "validator run identity gate accepted: $invalid" >&2
        exit 1
    fi
done

grep -F 'validator_pid_before=$(systemctl show "$validator_unit" -p MainPID --value)' \
    "$script" >/dev/null
grep -F '"$output/validation.jsonl" --run-id "$validator_run_id"' "$script" >/dev/null
grep -F 'InvocationID --value) == "$validator_invocation_before"' "$script" >/dev/null
grep -F 'ActiveState --value) == active' "$script" >/dev/null
