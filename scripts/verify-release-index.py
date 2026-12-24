#!/usr/bin/env python3
"""Offline verification of platform manifests against tested config content digests.

Inputs must come from independently verified release staging and raw manifest
responses retrieved by digest. This verifies identity and index structure, not
registry blob availability, signatures, provenance or release authorization.
The --*-image-id flags require config digests, not Docker containerd manifest/index IDs.
"""
import argparse
import hashlib
import json
import pathlib
import re

INDEX_TYPES = {
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
}
MANIFEST_TYPES = {
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
}
CONFIG_TYPES = {
    "application/vnd.oci.image.config.v1+json",
    "application/vnd.docker.container.image.v1+json",
}
LAYER_TYPES = {
    "application/vnd.oci.image.layer.v1.tar",
    "application/vnd.oci.image.layer.v1.tar+gzip",
    "application/vnd.oci.image.layer.v1.tar+zstd",
    "application/vnd.docker.image.rootfs.diff.tar.gzip",
}
ARCHITECTURES = {"amd64", "arm64"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def checked_descriptor(descriptor, media_types):
    require(descriptor["mediaType"] in media_types, "unexpected descriptor media type")
    require(re.fullmatch(r"sha256:[a-f0-9]{64}", descriptor["digest"]), "invalid descriptor digest")
    require(type(descriptor["size"]) is int and descriptor["size"] > 0, "invalid descriptor size")
    require(not descriptor.get("urls") and not descriptor.get("data"), "external or embedded blob not allowed")


def verify(index_raw, manifests, tested_ids):
    require(set(manifests) == ARCHITECTURES and set(tested_ids) == ARCHITECTURES,
            "exactly amd64 and arm64 required")
    index = json.loads(index_raw)
    require(index["schemaVersion"] == 2 and index["mediaType"] in INDEX_TYPES, "invalid index")
    require(not index.get("subject") and not index.get("artifactType"), "unexpected artifact index")
    require(len(index["manifests"]) == 2, "exactly two platform descriptors required")
    seen = {}
    for descriptor in index["manifests"]:
        checked_descriptor(descriptor, MANIFEST_TYPES)
        platform = descriptor["platform"]
        arch = platform["architecture"]
        require(platform["os"] == "linux" and arch in ARCHITECTURES and arch not in seen,
                "unexpected or duplicate platform")
        require(platform.get("variant", "") in ({"", "v8"} if arch == "arm64" else {""}),
                "unsupported platform variant")
        require(not platform.get("os.version") and not platform.get("os.features")
                and not platform.get("features"), "unsupported platform constraints")
        raw = manifests[arch]
        require(descriptor["size"] == len(raw) and descriptor["digest"] == digest(raw),
                "platform manifest bytes do not match index")
        manifest = json.loads(raw)
        require(manifest["schemaVersion"] == 2 and manifest["mediaType"] == descriptor["mediaType"],
                "invalid platform manifest")
        require(not manifest.get("subject") and not manifest.get("artifactType"), "unexpected artifact manifest")
        config = manifest["config"]
        checked_descriptor(config, CONFIG_TYPES)
        require(config["digest"] == tested_ids[arch], "config digest differs from tested image ID")
        require(isinstance(manifest["layers"], list) and manifest["layers"], "missing layers")
        for layer in manifest["layers"]:
            checked_descriptor(layer, LAYER_TYPES)
        seen[arch] = descriptor["digest"]
    require(set(seen) == ARCHITECTURES and len(set(seen.values())) == 2, "invalid platform set")
    return {"index_digest": digest(index_raw), "platform_manifests": seen, "tested_image_ids": tested_ids}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("index", type=pathlib.Path)
    for arch in sorted(ARCHITECTURES):
        parser.add_argument("--" + arch + "-manifest", required=True, type=pathlib.Path)
        parser.add_argument("--" + arch + "-image-id", required=True,
                            help="SHA-256 of the tested platform config bytes, not the local store ID")
    args = parser.parse_args()
    try:
        result = verify(
            args.index.read_bytes(),
            {arch: getattr(args, arch + "_manifest").read_bytes() for arch in ARCHITECTURES},
            {arch: getattr(args, arch + "_image_id") for arch in ARCHITECTURES},
        )
    except (ValueError, KeyError, TypeError, OSError) as exc:
        parser.exit(1, "manifest identity check failed: " + str(exc) + "\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
