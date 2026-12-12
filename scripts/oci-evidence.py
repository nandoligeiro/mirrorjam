#!/usr/bin/env python3
"""Collect local image evidence; not a signed attestation or complete SBOM."""
import hashlib
import json
import pathlib
import subprocess
import sys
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
os_packages = run(
    "docker", "run", "--rm", "--network", "none", "--read-only",
    "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
    "--entrypoint", "dpkg-query", image, "-W",
    "-f=${Package}\t${Version}\t${Architecture}\n",
)
installed = [
    dict(zip(("name", "version", "architecture"), line.split("\t"), strict=True))
    for line in os_packages.splitlines()
]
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
