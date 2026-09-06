#!/usr/bin/env bash
# Shared by the two install-only entrypoints; callers set repo_root, ssh_host and dry_run.

print_command() {
  printf '+'
  printf ' %q' "$@"
  printf '\n'
}

run() {
  if [[ "${dry_run}" == "1" ]]; then
    print_command "$@"
  else
    "$@"
  fi
}

run_in_repo() {
  if [[ "${dry_run}" == "1" ]]; then
    printf '+ cd %q &&' "${repo_root}"
    printf ' %q' "$@"
    printf '\n'
  else
    (cd "${repo_root}" && "$@")
  fi
}

verify_native_elf() {
  local artifact=$1 architecture=$2 header machine
  if [[ ! -f "$artifact" || ! -x "$artifact" || -L "$artifact" ]]; then
    printf 'error: native build did not produce a regular executable: %s\n' "$artifact" >&2
    return 1
  fi
  header=$(od -An -v -tx1 -N20 <"$artifact" | tr -d '[:space:]')
  case "$architecture" in
    x86_64) machine=3e00 ;;
    aarch64) machine=b700 ;;
    *) printf 'error: unsupported ELF architecture: %s\n' "$architecture" >&2; return 1 ;;
  esac
  if [[ ${#header} -ne 40 || ${header:0:14} != 7f454c46020101 ||
        ( ${header:32:4} != 0200 && ${header:32:4} != 0300 ) ||
        ${header:36:4} != "$machine" ]]; then
    printf 'error: expected a Linux ELF64 little-endian executable for %s: %s\n' "$architecture" "$artifact" >&2
    return 1
  fi
}

prepare_native_binary() {
  local package=$1 operating_system architecture compiler target_platform native_target
  operating_system=$(uname -s)
  architecture=$(uname -m)
  if [[ "$operating_system" != Linux ]]; then
    printf 'error: local %s/%s deployment is unsupported; use the existing remote Linux native-build workflow (docs/tasks/T3.5c-dashboard-priority-refresh-deploy.md). Nothing was built or uploaded.\n' "$operating_system" "$architecture" >&2
    return 1
  fi
  case "$architecture" in
    x86_64|aarch64) ;;
    *) printf 'error: unsupported Linux architecture: %s\n' "$architecture" >&2; return 1 ;;
  esac

  if [[ "$dry_run" == 1 ]]; then
    # Even rustc may invoke a rustup shim that downloads a missing toolchain.
    native_target='<native-linux-rustc-host>'
    printf 'Dry run: local Linux/%s; Rust host, target platform and ELF are not yet validated.\n' "$architecture"
    print_command rustc -vV
    print_command ssh -- "$ssh_host" 'uname -s; uname -m'
  else
    compiler=$(rustc -vV)
    native_target=$(printf '%s\n' "$compiler" | sed -n 's/^host: //p')
    case "$native_target" in
      "$architecture"-*-linux-gnu|"$architecture"-*-linux-musl) ;;
      *) printf 'error: Rust host %s is not native Linux/%s\n' "$native_target" "$architecture" >&2; return 1 ;;
    esac
    if ! target_platform=$(ssh -- "$ssh_host" 'uname -s; uname -m'); then
      printf 'error: target platform preflight failed; nothing was built or uploaded\n' >&2
      return 1
    fi
    if [[ "$target_platform" != "Linux"$'\n'"$architecture" ]]; then
      printf 'error: target must be Linux/%s; uname returned %q. Nothing was built or uploaded.\n' "$architecture" "$target_platform" >&2
      return 1
    fi
  fi

  binary="${repo_root}/target/${native_target}/release/${package}"
  run_in_repo cargo build --release --offline --target "$native_target" --target-dir "${repo_root}/target" -p "$package"
  if [[ "$dry_run" == 1 ]]; then
    printf '+ verify ELF64 executable for %s before uploading %q\n' "$architecture" "$binary"
  else
    verify_native_elf "$binary" "$architecture"
  fi
}
