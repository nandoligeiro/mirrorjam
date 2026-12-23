#!/usr/bin/env python3
"""Collect local image evidence; not a signed attestation or complete SBOM."""
import hashlib
import json
import pathlib
import subprocess
import sys
import tempfile
import tomllib


def run(*args):
    return subprocess.check_output(args, text=True).strip()


def digest(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


arch, image, destination = sys.argv[1:]
assert arch in {"amd64", "arm64"}
info = json.loads(run("docker", "image", "inspect", image))[0]
assert info["Architecture"] == arch and info["Os"] == "linux"
assert info["Config"]["User"] == "10001:10001"
packages = tomllib.loads(pathlib.Path("Cargo.lock").read_text())["package"]
# Read the actual runtime's Debian status records without requiring a shell
# or dpkg executable inside the application image.
container = run("docker", "create", image)
try:
    with tempfile.TemporaryDirectory() as temporary:
        status_dir = pathlib.Path(temporary) / "status.d"
        run("docker", "cp", container + ":/var/lib/dpkg/status.d", str(status_dir))
        installed = []
        for path in sorted(status_dir.iterdir()):
            if not path.is_file() or path.name.endswith(".md5sums"):
                continue
            fields = {}
            for line in path.read_text().splitlines():
                if line and not line[0].isspace() and ": " in line:
                    name, value = line.split(": ", 1)
                    fields[name] = value
            assert all(key in fields for key in ("Package", "Version", "Architecture")), path.name
            installed.append({
                "name": fields["Package"], "version": fields["Version"],
                "architecture": fields["Architecture"],
            })
finally:
    run("docker", "rm", container)
assert {"libc6", "libssl3t64", "zlib1g", "ca-certificates"} <= {p["name"] for p in installed}
assert "perl-base" not in {p["name"] for p in installed}
assert packages and installed
evidence = {
    "schema": "mirrorjam.local-build-inventory.v1",
    "source_commit": run("git", "rev-parse", "HEAD"),
    "platform": "linux/" + arch,
    "local_image_id": info["Id"],
    "rootfs_layers": info["RootFS"]["Layers"],
    "cargo_lock_sha256": digest("Cargo.lock"),
    "dockerfile_sha256": digest("Dockerfile"),
    "toolchain_sha256": digest("rust-toolchain.toml"),
    "cargo_lock_inventory": packages,
    "installed_debian_packages": installed,
    "limitations": [
        "Cargo lock inventory includes build and inactive platform dependencies",
        "Native compiled components may be absent from installed package inventory",
        "Local image ID is not a published OCI manifest digest",
        "Unsigned evidence; not vulnerability analysis or complete SBOM",
    ],
}
path = pathlib.Path(destination)
path.parent.mkdir(parents=True, exist_ok=True)
path.write_text(json.dumps(evidence, sort_keys=True, indent=2) + "\n")
print("LOCAL_BUILD_EVIDENCE", arch, info["Id"], digest(path))
