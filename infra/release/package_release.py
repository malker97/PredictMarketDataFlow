#!/usr/bin/env python3
"""Export an exact local Git commit, build four native Linux binaries, and package a release.

Never uploads, installs, starts services, or edits host configs. Cargo runs offline
with one build job in a fresh source export; the external target cache is reusable.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import tempfile

NAMES = ("pm-marketdata", "pm-validator", "pm-dashboard", "pm-recording-retention")


def require(value, message):
    if not value:
        raise RuntimeError(message)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def sync_tree(root):
    for path in root.rglob('*'):
        if path.is_file():
            with path.open('rb') as stream:
                os.fsync(stream.fileno())
    for directory, _, _ in os.walk(root, topdown=False):
        sync_directory(directory)


def verify_elf(path, architecture):
    require(path.is_file() and not path.is_symlink() and os.access(path, os.X_OK), f"not a regular executable: {path}")
    with path.open("rb") as stream:
        header = stream.read(20)
    machine = {"x86_64": b"\x3e\x00", "aarch64": b"\xb7\x00"}.get(architecture)
    require(machine is not None and len(header) == 20 and header[:7] == b"\x7fELF\x02\x01\x01"
            and header[16:18] in (b"\x02\x00", b"\x03\x00") and header[18:20] == machine,
            f"not a Linux ELF64 executable for {architecture}: {path}")


def write_manifest(root):
    files = sorted(path for path in root.rglob("*") if path.is_file())
    require(not any(path.is_symlink() for path in root.rglob("*")), "release must contain no symlinks")
    require(not any(path.name in ("MANIFEST.txt", "MANIFEST.sha256") for path in files), "release already has a manifest")
    text = "".join(f"{digest(path)}  {path.relative_to(root)}\n" for path in files)
    for name in ("MANIFEST.txt", "MANIFEST.sha256"):
        with (root / name).open("x") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())


def source_inventory(source):
    result = {}
    for path in sorted(source.rglob("*")):
        require(not path.is_symlink(), "source export contains symlink: " + str(path))
        if path.is_file():
            result[str(path.relative_to(source))] = (digest(path), path.stat().st_mode & 0o777)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repo", type=Path)
    parser.add_argument("commit")
    parser.add_argument("output", type=Path)
    parser.add_argument("--target-dir", type=Path, required=True)
    args = parser.parse_args()
    require(platform.system() == "Linux", "build and package on the native Linux host")
    architecture = platform.machine()
    require(architecture in ("x86_64", "aarch64"), "unsupported Linux architecture")
    require(re.fullmatch("[0-9a-f]{40}", args.commit), "commit must be a full Git object ID")
    compiler = subprocess.check_output(["rustc", "-vV"], text=True).strip()
    hosts = re.findall(r"^host: (.+)$", compiler, re.MULTILINE)
    require(len(hosts) == 1 and re.fullmatch(re.escape(architecture) + r"-[a-zA-Z0-9_]+-linux-(?:gnu|musl)", hosts[0]),
            "Rust host must match the native Linux architecture")
    native_target = hosts[0]
    repo = args.repo.resolve(strict=True)
    git = lambda *values: subprocess.check_output(["git", "-C", str(repo), *values], text=True).strip()
    require(git("rev-parse", args.commit + "^{commit}") == args.commit, "commit does not resolve exactly")
    tree = git("rev-parse", args.commit + "^{tree}")
    require(not args.output.exists(), "output already exists; never replace an existing release")
    require(not args.output.resolve().is_relative_to(repo), "release must be outside the repository")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    target = args.target_dir.resolve()
    require(not target.is_relative_to(args.output.resolve()), "build cache must be outside the release")
    with tempfile.TemporaryDirectory(prefix="pm-release-", dir=args.output.parent) as scratch:
        scratch = Path(scratch)
        source = scratch / "source"
        source.mkdir()
        archive = scratch / "SOURCE.tar"
        with archive.open("xb") as stream:
            subprocess.run(["git", "-C", str(repo), "archive", "--format=tar", args.commit], stdout=stream, check=True)
        subprocess.run(["tar", "-xf", str(archive), "-C", str(source)], check=True)
        before = source_inventory(source)
        subprocess.run(["cargo", "build", "--release", "--locked", "--offline", "-j", "1",
                        "--target", native_target, "--target-dir", str(target), "-p", "pm-marketdata", "-p", "pm-validator", "-p", "pm-dashboard"],
                       cwd=source, check=True)
        require(source_inventory(source) == before, "source export changed during build")
        artifacts = target / native_target / "release"
        for name in NAMES:
            verify_elf(artifacts / name, architecture)
        bundle = scratch / 'bundle'
        bundle.mkdir()
        shutil.copytree(source / "infra", bundle / "infra")
        (bundle / "bin").mkdir()
        for name in NAMES:
            shutil.copy2(artifacts / name, bundle / "bin" / name)
        shutil.copy2(archive, bundle / "SOURCE.tar")
        metadata = {"schema_version": 1, "source_commit": args.commit, "source_tree": tree,
                    "source_archive_sha256": digest(archive), "cargo_lock_sha256": digest(source / "Cargo.lock"),
                    "architecture": architecture,
                    "rustc": compiler, "cargo_target": native_target}
        (bundle / "SOURCE.json").write_text(json.dumps(metadata, indent=2) + "\n")
        write_manifest(bundle)
        sync_tree(bundle)
        require(not os.path.lexists(args.output), 'output appeared during build; never replace it')
        os.rename(bundle, args.output)
        sync_directory(args.output.parent)
        print(json.dumps({"release": str(args.output.resolve()), **metadata}))


if __name__ == "__main__":
    main()
