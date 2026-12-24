#!/usr/bin/env python3
"""Portable identity checks for verified Docker save artifacts.

Local Docker IDs identify different object types depending on the storage backend.
The content hash of the platform configuration is stable across those backends.
"""
import hashlib
import json
import re
import tarfile


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def archive_config_digest(archive, arch, inventory):
    """Hash the actual config bytes, not Docker's store-dependent image ID.

    Docker save emits manifest.json with a Config path (legacy or OCI blob).
    Select only a single platform archive; no filesystem extraction occurs.
    """
    with tarfile.open(archive, "r:*") as tar:
        members = {}
        for member in tar:
            require(member.name not in members, "duplicate archive member")
            members[member.name] = member

        def read_json_bytes(name):
            member = members.get(name)
            require(member is not None and member.isfile() and 0 < member.size <= 4 * 1024 * 1024,
                    "invalid archive metadata member: " + name)
            with tar.extractfile(member) as stream:
                return stream.read()

        manifest = json.loads(read_json_bytes("manifest.json"))
        require(isinstance(manifest, list) and len(manifest) == 1, "expected single saved platform")
        config_path = manifest[0]["Config"]
        match = re.fullmatch(r"(?:blobs/sha256/([0-9a-f]{64})|([0-9a-f]{64})\.json)", config_path)
        require(match is not None, "unexpected archive config path")
        raw = read_json_bytes(config_path)
        config_digest = digest(raw)
        require(config_digest == "sha256:" + (match.group(1) or match.group(2)),
                "archive config content digest mismatch")
        config = json.loads(raw)
        require(config["architecture"] == arch and config["os"] == "linux", "archive platform mismatch")
        require(config["config"]["User"] == "10001:10001", "archive runtime user mismatch")
        require(config["rootfs"]["diff_ids"] == inventory["rootfs_layers"], "archive layer mismatch")
        return config_digest


