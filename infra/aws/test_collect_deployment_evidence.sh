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

for field in verdict content_comparison source_errors; do
    for mutation in \
        "del(.outcome.$field)" \
        ".outcome.$field = null" \
        ".outcome.$field = false" \
        ".outcome.$field = {}" \
        ".outcome.$field = 0" \
        ".outcome.$field = \"UNKNOWN\""; do
        if jq "$mutation" <<<"$good" | "$script" --validate-comparison asset-1; then
            echo "comparison gate accepted invalid field: $mutation" >&2
            exit 1
        fi
    done
done
for verdict in EXACT REFERENCE_STALE VIEW_STALE RACE_INCONCLUSIVE; do
    for content in EXACT REFERENCE_STALE NOT_COMPARABLE; do
        jq --arg verdict "$verdict" --arg content "$content" \
            '.outcome.verdict = $verdict | .outcome.content_comparison = $content' \
            <<<"$good" | "$script" --validate-comparison asset-1
    done
done
if jq '.outcome.source_errors = ["transport failure"]' <<<"$good" \
    | "$script" --validate-comparison asset-1; then
    echo "comparison gate accepted a source error" >&2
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

profile_scratch=$(mktemp -d)
trap 'rm -rf "$profile_scratch"' EXIT
cat >"$profile_scratch/aws.expected" <<'EOF'
profile=aws
validator_unit=pm-validator@crypto-hourly.service
validation_file=/var/lib/pm-validator-crypto-hourly/validation.jsonl
dashboard_origin=http://127.0.0.1:8765
EOF
cat >"$profile_scratch/vm.expected" <<'EOF'
profile=vm
validator_unit=pm-soak-validator.service
validation_file=/home/zhengmao/soak/validation.jsonl
dashboard_origin=http://192.168.50.110:8080
EOF
cmp "$profile_scratch/aws.expected" <("$script" --show-profile aws)
cmp "$profile_scratch/vm.expected" <("$script" --show-profile vm)
if "$script" --show-profile arbitrary >/dev/null 2>&1; then
    echo "evidence collector accepted an arbitrary profile" >&2
    exit 1
fi

vm_start=2026-07-28T22:24:39Z
vm_run=1785277479785-284698
vm_hash=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
vm_invocation=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
vm_process_start='Tue 2026-07-28 22:24:30 UTC'
vm_proof=$(jq -n \
    --arg start "$vm_start" \
    --arg run "$vm_run" \
    --arg hash "$vm_hash" '{
        schema_version: 1,
        unit: "pm-marketdata@crypto-hourly.service",
        soak_start: $start,
        validator_run_id: $run,
        release: "/home/zhengmao/releases/polymarket-test",
        release_manifest_path: "/home/zhengmao/releases/polymarket-test/MANIFEST.txt",
        release_binary_path: "/home/zhengmao/releases/polymarket-test/bin/pm-marketdata",
        release_manifest_sha256: $hash,
        release_binary_sha256: $hash,
        binary_sha256: $hash,
        main_pid: 42,
        invocation_id: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        n_restarts: 0,
        active_enter_timestamp: "Tue 2026-07-28 22:24:30 UTC",
        active_enter_monotonic: 123456
    }')
printf '%s\n' "$vm_proof" | "$script" --validate-vm-proof "$vm_run" "$vm_start"
printf '%s\n' "$vm_proof" | "$script" --validate-vm-runtime \
    42 "$vm_invocation" 0 "$vm_process_start" 123456 "$vm_hash" "$vm_hash"
for invalid_vm_proof in \
    "$(jq '.validator_run_id = "1785277479785-1"' <<<"$vm_proof")" \
    "$(jq '.release = "/opt/polymarket/current"' <<<"$vm_proof")" \
    "$(jq '.release = "/home/zhengmao/releases/polymarket-test/../../escape"' <<<"$vm_proof")" \
    "$(jq '.release_manifest_path = "/tmp/MANIFEST.txt"' <<<"$vm_proof")" \
    "$(jq '.binary_sha256 = "not-a-hash"' <<<"$vm_proof")"; do
    if printf '%s\n' "$invalid_vm_proof" \
        | "$script" --validate-vm-proof "$vm_run" "$vm_start"; then
        echo "VM continuity proof gate accepted invalid metadata" >&2
        exit 1
    fi
done
if printf '%s\n' "$vm_proof" | "$script" --validate-vm-runtime \
    43 "$vm_invocation" 0 "$vm_process_start" 123456 "$vm_hash" "$vm_hash"; then
    echo "VM runtime proof gate accepted the wrong marketdata PID" >&2
    exit 1
fi
if printf '%s\n' "$vm_proof" | "$script" --validate-vm-runtime \
    42 "$vm_invocation" 0 "$vm_process_start" 123456 \
    bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb "$vm_hash"; then
    echo "VM runtime proof gate accepted the wrong live binary hash" >&2
    exit 1
fi

grep -F 'validator_pid_before=$(systemctl show "$validator_unit" -p MainPID --value)' \
    "$script" >/dev/null
grep -F '"$output/validation.jsonl" --run-id "$validator_run_id"' "$script" >/dev/null
grep -F 'InvocationID --value) == "$validator_invocation_before"' "$script" >/dev/null
grep -F 'ActiveState --value) == active' "$script" >/dev/null
grep -F 'cp "$validation_file" "$output/validation.jsonl"' "$script" >/dev/null
grep -F 'vm_proof_matches "$validator_run_id" "${vm_start_lines[0]}"' "$script" >/dev/null
grep -F '[[ ${#vm_run_lines[@]} -eq 1 && ${vm_run_lines[0]} == "$validator_run_id" ]]' \
    "$script" >/dev/null
grep -F '[[ ! -e $vm_breach_file ]]' "$script" >/dev/null
grep -F '"$dashboard_origin/api/v1/health"' "$script" >/dev/null

# Use the installed clock provider and propagate status failures without installing one.
source "$script"
clock_case_dir=$(mktemp -d)
trap 'rm -rf "$clock_case_dir"' EXIT
mkdir -p "$clock_case_dir/bin" "$clock_case_dir/chrony" "$clock_case_dir/systemd" "$clock_case_dir/failure"
cat >"$clock_case_dir/bin/chronyc" <<'MOCK'
#!/bin/sh
printf 'chrony %s\n' "$*"
MOCK
chmod +x "$clock_case_dir/bin/chronyc"
(PATH="$clock_case_dir/bin"; capture_clock_status "$clock_case_dir/chrony")
[[ $(cat "$clock_case_dir/chrony/clock-source.txt") == chrony ]]
[[ -s "$clock_case_dir/chrony/chrony-tracking.txt" && -s "$clock_case_dir/chrony/chrony-sources.txt" ]]
rm "$clock_case_dir/bin/chronyc"
cat >"$clock_case_dir/bin/timedatectl" <<'MOCK'
#!/bin/sh
printf 'System clock synchronized: yes\n'
MOCK
chmod +x "$clock_case_dir/bin/timedatectl"
(PATH="$clock_case_dir/bin"; capture_clock_status "$clock_case_dir/systemd")
[[ $(cat "$clock_case_dir/systemd/clock-source.txt") == systemd-timedated ]]
[[ -s "$clock_case_dir/systemd/timedatectl-status.txt" && ! -e "$clock_case_dir/systemd/chrony-tracking.txt" ]]
printf '#!/bin/sh\nexit 7\n' >"$clock_case_dir/bin/timedatectl"
if (PATH="$clock_case_dir/bin"; capture_clock_status "$clock_case_dir/failure"); then
    echo 'clock evidence capture swallowed a provider failure' >&2
    exit 1
fi
