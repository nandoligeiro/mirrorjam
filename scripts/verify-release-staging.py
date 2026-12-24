#!/usr/bin/env python3
"""Validate staging from a trusted successful main workflow, before registry writes."""
import argparse
import hashlib
import json
import pathlib
import re
import subprocess
import tempfile

from release_materials import verify as verify_materials
from release_image import archive_config_digest


def require(condition, reason):
    if not condition:
        raise SystemExit(reason)


def verify_checksums(directory, expected):
    entries = {}
    for line in (directory / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ", 1)
        require(name in expected and name not in entries, "unexpected checksum entry")
        require(re.fullmatch(r"[a-f0-9]{64}", digest), "invalid checksum")
        entries[name] = digest
    require(entries.keys() == expected, "incomplete checksums")
    for name, expected_digest in entries.items():
        with (directory / name).open("rb") as stream:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        require(actual == expected_digest, "checksum mismatch: " + name)


def verify_loaded_image(directory, arch, inventory, image_id, same_daemon=False):
    # Verify against the checksummed original archive, not a store-dependent ID.
    expected_config = archive_config_digest(directory / "image.tar.gz", arch, inventory)
    subprocess.run(["docker", "load", "-i", str(directory / "image.tar.gz")], check=True)
    # The source-native round trip can use the runner default. On a different
    # daemon require explicit platform selection, including foreign architectures.
    selection = [] if same_daemon else ["--platform", "linux/" + arch]
    info = json.loads(subprocess.check_output(["docker", "image", "inspect", *selection, "mirrorjam:smoke"]))[0]
    # The native runner additionally proves its own local-ID round trip. Do not
    # impose that comparison when promoting between different image stores.
    if same_daemon:
        require(info["Id"] == image_id, "same-daemon loaded image mismatch")
    require(info["Architecture"] == arch and info["Os"] == "linux", "loaded platform mismatch")
    require(info["Config"]["User"] == "10001:10001", "unexpected runtime user")
    require(info["RootFS"]["Layers"] == inventory["rootfs_layers"], "layer mismatch")
    with tempfile.TemporaryDirectory(prefix="mirrorjam-staged-") as temp:
        exported = pathlib.Path(temp) / "image.tar"
        subprocess.run(["docker", "image", "save", *selection, "--output", str(exported), "mirrorjam:smoke"], check=True)
        loaded_config = archive_config_digest(exported, arch, inventory)
    require(loaded_config == expected_config, "loaded config content mismatch")
    return expected_config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory')
    parser.add_argument('commit')
    parser.add_argument('arch')
    parser.add_argument('--round-trip-only', action='store_true', help='CI integrity check, never release authorization')
    parser.add_argument('--same-daemon', action='store_true', help='also require the native source Docker ID')
    args = parser.parse_args()
    directory, commit, arch = args.directory, args.commit, args.arch
    directory = pathlib.Path(directory)
    require(re.fullmatch(r"[a-f0-9]{40}", commit), "invalid source SHA")
    require(arch in {"amd64", "arm64"}, "invalid architecture")
    verify_checksums(directory, {
        "image.tar.gz", "image-id.txt", "source-sha.txt",
        "architecture.txt", "evidence/SHA256SUMS",
    })
    evidence = directory / "evidence"
    verify_checksums(evidence, {"inventory.json", "image.spdx.json", "vulnerabilities.json"})
    require((directory / "source-sha.txt").read_text().strip() == commit, "source mismatch")
    require((directory / "architecture.txt").read_text().strip() == arch, "architecture mismatch")
    image_id = (directory / "image-id.txt").read_text().strip()
    require(re.fullmatch(r"sha256:[a-f0-9]{64}", image_id), "invalid image identity")
    inventory = json.loads((evidence / "inventory.json").read_text())
    require(inventory["source_commit"] == commit, "inventory source mismatch")
    require(inventory["platform"] == "linux/" + arch, "inventory platform mismatch")
    require(inventory["local_image_id"] == image_id, "inventory image mismatch")
    try:
        verify_materials(inventory)
    except (ValueError, OSError) as exc:
        raise SystemExit(str(exc)) from exc
    sbom = json.loads((evidence / "image.spdx.json").read_text())
    require(sbom["spdxVersion"].startswith("SPDX-") and sbom["packages"], "invalid SBOM")
    scan = json.loads((evidence / "vulnerabilities.json").read_text())
    require(isinstance(scan["matches"], list), "invalid scan")
    for match in scan["matches"]:
        severity = match["vulnerability"]["severity"].lower()
        require(severity in {"negligible", "low", "medium", "high", "critical", "unknown"}, "invalid severity")
        require(severity != "critical", "critical finding")
        if severity in {"unknown", "high"}:
            print("RELEASE_BLOCKER", match["vulnerability"]["id"], severity)
            require(args.round_trip_only, "unresolved high or unknown finding")
    try:
        config_digest = verify_loaded_image(directory, arch, inventory, image_id, args.same_daemon)
    except (ValueError, OSError, KeyError, TypeError) as exc:
        raise SystemExit(str(exc)) from exc
    print("ROUND_TRIP_VERIFIED" if args.round_trip_only else "STAGING_VERIFIED",
          commit, arch, config_digest, "SOURCE_LOCAL_ID", image_id)



if __name__ == "__main__":
    main()
