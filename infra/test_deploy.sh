#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
fixture="$scratch/repo with spaces"
mkdir -p "$fixture/infra/systemd" "$scratch/bin"
cp "$repo_root"/infra/deploy*.sh "$fixture/infra/"
cp "$repo_root"/infra/systemd/pm-{marketdata@.service,marketdata.env.example,dashboard.service,dashboard.env.example,reference-audit.sysusers.conf,reference-evidence.tmpfiles.conf} "$fixture/infra/systemd/"
export DEPLOY_TEST_LOG="$scratch/commands.log"
export DEPLOY_TEST_REMOTE="$scratch/remote"
export DEPLOY_TEST_REAL_INSTALL
DEPLOY_TEST_REAL_INSTALL=$(command -v install)

cat >"$scratch/bin/fake-command" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
command_name=${0##*/}
printf '%s %s\n' "$command_name" "$*" >>"$DEPLOY_TEST_LOG"
case "$command_name" in
  uname)
    case "$1" in -s) printf '%s\n' "$DEPLOY_TEST_OS" ;; -m) printf '%s\n' "$DEPLOY_TEST_ARCH" ;; *) exit 2 ;; esac
    ;;
  rustc) printf 'rustc fixture\nhost: %s\n' "$DEPLOY_TEST_RUST_HOST" ;;
  cargo)
    [[ "$DEPLOY_TEST_BUILD_FAIL" == 0 ]] || exit 1
    target=""; target_dir=""; package=""
    while [[ "$#" -gt 0 ]]; do
      case "$1" in
        --target) target=$2; shift 2 ;;
        --target-dir) target_dir=$2; shift 2 ;;
        -p) package=$2; shift 2 ;;
        *) shift ;;
      esac
    done
    [[ -n "$target" && -n "$target_dir" && -n "$package" ]]
    artifact="$target_dir/$target/release/$package"
    mkdir -p "${artifact%/*}"
    case "$DEPLOY_TEST_ELF" in
      mach-o) printf '\317\372\355\376not-linux' >"$artifact" ;;
      truncated) printf '\177ELF' >"$artifact" ;;
      *)
        if [[ "$DEPLOY_TEST_ELF" == elf32 ]]; then class='\001'; else class='\002'; fi
        if [[ "$DEPLOY_TEST_ELF" == bad-type ]]; then kind='\001'; else kind='\003'; fi
        printf '\177ELF%b\001\001\000\000\000\000\000\000\000\000\000%b\000' "$class" "$kind" >"$artifact"
        if [[ "$DEPLOY_TEST_ARCH" == aarch64 ]]; then machine='\267'; else machine='\076'; fi
        if [[ "$DEPLOY_TEST_ELF" == wrong-arch ]]; then machine='\050'; fi
        printf '%b\000' "$machine" >>"$artifact"
        ;;
    esac
    chmod 0755 "$artifact"
    ;;
  ssh)
    remote_command=${!#}
    if [[ "$remote_command" == 'uname -s; uname -m' ]]; then
      [[ "$DEPLOY_TEST_SSH_FAIL" == 0 ]] || exit 255
      printf '%s\n%s\n' "$DEPLOY_TEST_TARGET_OS" "$DEPLOY_TEST_TARGET_ARCH"
    else
      (cd "$DEPLOY_TEST_REMOTE" && bash -c "$remote_command")
    fi
    ;;
  rsync)
    source_file=${@: -2:1}
    destination=${!#}
    cp "$source_file" "$DEPLOY_TEST_REMOTE/${destination#*:}"
    ;;
  sudo) "$@" ;;
  install)
    mapped=()
    for argument in "$@"; do
      case "$argument" in /*) mapped+=("$DEPLOY_TEST_REMOTE$argument") ;; *) mapped+=("$argument") ;; esac
    done
    "$DEPLOY_TEST_REAL_INSTALL" "${mapped[@]}"
    ;;
  systemd-sysusers)
    [[ "$DEPLOY_TEST_SYSUSERS_FAIL" == 0 ]] || exit 1
    [[ "$*" == /etc/sysusers.d/pm-reference-audit.conf ]] || exit 1
    grep -Fx 'g pm-reference-audit - -' "$DEPLOY_TEST_REMOTE$1" >/dev/null || exit 1
    touch "$DEPLOY_TEST_REMOTE/audit-group-created"
    ;;
  systemd-tmpfiles)
    [[ "$DEPLOY_TEST_TMPFILES_FAIL" == 0 ]] || exit 1
    [[ "$*" == '--create /etc/tmpfiles.d/pm-reference-evidence.conf' ]] || exit 1
    [[ -f "$DEPLOY_TEST_REMOTE/audit-group-created" ]] || exit 1
    grep -Fx 'd /var/lib/pm-reference-evidence 2770 root pm-reference-audit -' "$DEPLOY_TEST_REMOTE$2" >/dev/null || exit 1
    mkdir -p "$DEPLOY_TEST_REMOTE/var/lib/pm-reference-evidence"
    chmod 2770 "$DEPLOY_TEST_REMOTE/var/lib/pm-reference-evidence"
    ;;
  systemctl) [[ "$1" == daemon-reload || ( "$1" == restart && "$2" == pm-marketdata@crypto-hourly.service ) ]] ;;
  *) exit 2 ;;
esac
SH
chmod +x "$scratch/bin/fake-command"
for command_name in uname rustc cargo ssh rsync sudo install systemd-sysusers systemd-tmpfiles systemctl; do
  ln -s fake-command "$scratch/bin/$command_name"
done
export PATH="$scratch/bin:$PATH"

fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
reset_fixture() {
  export DEPLOY_TEST_OS=Linux DEPLOY_TEST_ARCH=x86_64
  export DEPLOY_TEST_RUST_HOST=x86_64-unknown-linux-gnu
  export DEPLOY_TEST_TARGET_OS=Linux DEPLOY_TEST_TARGET_ARCH=x86_64
  export DEPLOY_TEST_ELF=valid DEPLOY_TEST_SSH_FAIL=0 DEPLOY_TEST_BUILD_FAIL=0
  export DEPLOY_TEST_SYSUSERS_FAIL=0 DEPLOY_TEST_TMPFILES_FAIL=0
  : >"$DEPLOY_TEST_LOG"
  rm -rf "$DEPLOY_TEST_REMOTE" "$fixture/target"
  mkdir -p "$DEPLOY_TEST_REMOTE/etc/systemd/system" "$DEPLOY_TEST_REMOTE/usr/local/bin"
}
expect_failure() {
  if "$fixture/infra/$entrypoint" --host fixture.invalid "$@" >"$scratch/output" 2>&1; then
    fail "$entrypoint unexpectedly succeeded"
  fi
  if grep -Eq 'Deployment complete|Dashboard installed' "$scratch/output"; then
    fail "failure was reported as a successful deployment"
  fi
}
assert_no_upload() {
  if grep -Eq '^rsync |^ssh .*install -d|^sudo |^install |^systemd-|^systemctl ' "$DEPLOY_TEST_LOG"; then
    fail "rejected preflight performed a staging/upload/install action"
  fi
}
assert_local_only() {
  if grep -Ev '^uname ' "$DEPLOY_TEST_LOG" >/dev/null; then
    fail "local rejection/dry-run invoked a tool beyond uname"
  fi
}

for entrypoint in deploy.sh deploy-dashboard.sh; do
  for option in live dry-run; do
    reset_fixture
    DEPLOY_TEST_OS=Darwin
    DEPLOY_TEST_ARCH=arm64
    if [[ "$option" == dry-run ]]; then expect_failure --dry-run; else expect_failure; fi
    grep -F 'local Darwin/arm64 deployment is unsupported' "$scratch/output" >/dev/null
    assert_local_only
  done

  reset_fixture
  "$fixture/infra/$entrypoint" --host fixture.invalid --dry-run >"$scratch/output"
  assert_local_only
  grep -F 'Rust host, target platform and ELF are not yet validated' "$scratch/output" >/dev/null
  grep -F 'Dry run only.' "$scratch/output" >/dev/null
  if grep -Eq 'Deployment complete|Dashboard installed' "$scratch/output"; then fail "dry-run claimed installation"; fi

  for rejection in architecture rust-host ssh target-os target-arch cargo mach-o elf32 bad-type wrong-arch truncated; do
    reset_fixture
    case "$rejection" in
      architecture) DEPLOY_TEST_ARCH=riscv64 ;;
      rust-host) DEPLOY_TEST_RUST_HOST=aarch64-apple-darwin ;;
      ssh) DEPLOY_TEST_SSH_FAIL=1 ;;
      target-os) DEPLOY_TEST_TARGET_OS=Darwin ;;
      target-arch) DEPLOY_TEST_TARGET_ARCH=aarch64 ;;
      cargo) DEPLOY_TEST_BUILD_FAIL=1 ;;
      *) DEPLOY_TEST_ELF=$rejection ;;
    esac
    expect_failure
    assert_no_upload
    case "$rejection" in
      architecture|rust-host|ssh|target-os|target-arch)
        if grep -q '^cargo ' "$DEPLOY_TEST_LOG"; then fail "platform failure built a binary"; fi
        ;;
    esac
  done

  for architecture in x86_64 aarch64; do
    reset_fixture
    DEPLOY_TEST_ARCH=$architecture
    DEPLOY_TEST_TARGET_ARCH=$architecture
    DEPLOY_TEST_RUST_HOST="$architecture-unknown-linux-gnu"
    # An explicit native --target must override a cross-target environment/config default.
    CARGO_BUILD_TARGET=wrong-cross-target "$fixture/infra/$entrypoint" --host fixture.invalid >"$scratch/output"
    grep -F -- "--target $DEPLOY_TEST_RUST_HOST --target-dir $fixture/target" "$DEPLOY_TEST_LOG" >/dev/null
    grep -F "/target/$DEPLOY_TEST_RUST_HOST/release/" "$DEPLOY_TEST_LOG" >/dev/null
    if grep -Eq '^systemctl (start|enable|restart)' "$DEPLOY_TEST_LOG"; then fail "install-only changed service state"; fi
    if [[ "$entrypoint" == deploy.sh ]]; then
      [[ -d "$DEPLOY_TEST_REMOTE/var/lib/pm-reference-evidence" ]] || fail "missing evidence root"
      grep -E '^systemd-|^install -m 0755|^systemctl ' "$DEPLOY_TEST_LOG" >"$scratch/order"
      cat >"$scratch/expected" <<'EOF'
systemd-sysusers /etc/sysusers.d/pm-reference-audit.conf
systemd-tmpfiles --create /etc/tmpfiles.d/pm-reference-evidence.conf
install -m 0755 .cache/pm-marketdata-deploy/pm-marketdata /usr/local/bin/pm-marketdata
systemctl daemon-reload
EOF
      cmp "$scratch/expected" "$scratch/order" || fail "evidence initialization/install order changed"
    else
      if grep -q '^systemd-' "$DEPLOY_TEST_LOG"; then fail "dashboard installed unrelated evidence configuration"; fi
    fi
  done

  # A failed rebuild must not fall through to a previously valid native ELF.
  reset_fixture
  "$fixture/infra/$entrypoint" --host fixture.invalid >"$scratch/output"
  : >"$DEPLOY_TEST_LOG"
  DEPLOY_TEST_BUILD_FAIL=1
  expect_failure
  assert_no_upload
done

entrypoint=deploy.sh
for failure in sysusers tmpfiles; do
  reset_fixture
  if [[ "$failure" == sysusers ]]; then DEPLOY_TEST_SYSUSERS_FAIL=1; else DEPLOY_TEST_TMPFILES_FAIL=1; fi
  expect_failure
  [[ ! -e "$DEPLOY_TEST_REMOTE/usr/local/bin/pm-marketdata" ]] || fail "failed evidence setup replaced binary"
  if grep -q '^systemctl ' "$DEPLOY_TEST_LOG"; then fail "failed evidence setup reached daemon-reload/restart"; fi
done
reset_fixture
"$fixture/infra/deploy.sh" --host fixture.invalid --restart --source crypto-hourly >"$scratch/output"
[[ $(grep -c '^systemctl restart pm-marketdata@crypto-hourly.service$' "$DEPLOY_TEST_LOG") -eq 1 ]] || fail "explicit restart missing/duplicated"
[[ $(tail -1 "$DEPLOY_TEST_LOG") == 'systemctl restart pm-marketdata@crypto-hourly.service' ]] || fail "restart occurred before install finished"

reset_fixture
expect_failure --restart
assert_local_only
printf 'PASS: native deployment preflight, dry-run, ELF rejection and install ordering\n'
