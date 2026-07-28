#!/usr/bin/env bash
set -euo pipefail

: "${STATUS_DIR:=/run/polymarket-maintenance}"
: "${REBOOT_REQUIRED_FILE:=/run/reboot-required}"
: "${REBOOT_PACKAGES_FILE:=/run/reboot-required.pkgs}"

write_status() {
    local checked_at reboot_required packages temporary

    checked_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    reboot_required=false
    packages=
    if [[ -f $REBOOT_REQUIRED_FILE ]]; then
        reboot_required=true
        if [[ -f $REBOOT_PACKAGES_FILE ]]; then
            packages=$(tr '\n' ' ' <"$REBOOT_PACKAGES_FILE" | sed -E 's/[[:space:]]+/ /g; s/^ //; s/ $//')
        fi
    fi

    install -d -m 0755 "$STATUS_DIR"
    temporary=$(mktemp "$STATUS_DIR/status.XXXXXX")
    trap 'rm -f "$temporary"' RETURN
    {
        printf 'schema_version=1\n'
        printf 'checked_at=%s\n' "$checked_at"
        printf 'reboot_required=%s\n' "$reboot_required"
        printf 'reboot_required_packages=%s\n' "$packages"
    } >"$temporary"
    chmod 0644 "$temporary"
    mv -f "$temporary" "$STATUS_DIR/status"
    trap - RETURN

    printf 'event=polymarket_maintenance_status checked_at=%s reboot_required=%s reboot_required_packages=%q\n' \
        "$checked_at" "$reboot_required" "$packages"
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    write_status
fi
