#!/bin/bash
# Sourced before any input read, lock acquisition or output write.
TEST_MODE=${SOAK_TEST_MODE-0}
case "$TEST_MODE" in 0|1) ;; *) printf 'invalid SOAK_TEST_MODE\n' >&2; exit 2 ;; esac
case "${SOAK_PROFILE-vm}" in
    vm)
        SOAK_RUN_ROOT=/home/zhengmao/soak
        VALIDATOR_UNIT=pm-soak-validator.service
        DASHBOARD_HEALTH_URL=http://192.168.50.110:8080/api/v1/health
        ;;
    aws)
        # StateDirectory's /var/lib alias is a symlink: the raw witness requires
        # the real backing path, including when run outside the validator unit.
        SOAK_RUN_ROOT=/data/polymarket/validator-aws
        VALIDATOR_UNIT=pm-validator@crypto-hourly.service
        DASHBOARD_HEALTH_URL=http://127.0.0.1:8765/api/v1/health
        ;;
    *) printf 'SOAK_PROFILE must be vm or aws\n' >&2; exit 2 ;;
esac
if [ "$TEST_MODE" = 0 ]; then
    for name in $(env | sed -n 's/^\(SOAK_[A-Za-z0-9_]*\)=.*/\1/p'); do
        case "$name" in
            SOAK_PROFILE|SOAK_TEST_MODE|SOAK_RELEASE_ID) ;;
            *) printf 'test-only or unknown soak override rejected: %s\n' "$name" >&2; exit 2 ;;
        esac
    done
fi
case "$#:${1:-}" in
    0:) ;;
    1:--print-profile)
        printf 'profile=%s\nroot=%s\nvalidator_unit=%s\nhealth_url=%s\n' \
            "${SOAK_PROFILE-vm}" "$SOAK_RUN_ROOT" "$VALIDATOR_UNIT" "$DASHBOARD_HEALTH_URL"
        exit 0
        ;;
    *) printf 'only --print-profile is supported; select vm/aws with SOAK_PROFILE\n' >&2; exit 2 ;;
esac

soak_check_test_paths() {
    python3 - "${SOAK_TEST_ROOT:-}" "$@" <<'PY'
import os
import sys

root = os.path.realpath(sys.argv[1])
if not sys.argv[1] or not os.path.isdir(root):
    raise SystemExit("SOAK_TEST_ROOT must be an existing isolated directory")
for live in ("/home/zhengmao/soak", "/data/polymarket/validator-vm",
             "/data/polymarket/validator-aws", "/var/lib/pm-validator-crypto-hourly",
             "/var/lib/private/pm-validator-crypto-hourly"):
    live = os.path.realpath(live)
    if os.path.commonpath([root, live]) in {root, live}:
        raise SystemExit("SOAK_TEST_ROOT overlaps a production root")
for raw in sys.argv[2:]:
    if not raw or os.path.commonpath([root, os.path.realpath(raw)]) != root:
        raise SystemExit("test paths must stay inside an isolated SOAK_TEST_ROOT")
PY
}
