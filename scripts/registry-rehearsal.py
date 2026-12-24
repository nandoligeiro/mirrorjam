#!/usr/bin/env python3
"""Promote verified test archives ONLY to a disposable loopback registry.

This routine intentionally uses the CI round-trip gate, never release authorization.
It cannot accept a remote registry, credentials, or a production tag.
"""
import argparse
import hashlib
import json
import pathlib
import re
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request

HOST = "127.0.0.1:5000"
REPOSITORY = "mirrorjam/rehearsal"
IMAGE = HOST + "/" + REPOSITORY
ARCHITECTURES = ("amd64", "arm64")
OCI_INDEX = "application/vnd.oci.image.index.v1+json"
DOCKER_INDEX = "application/vnd.docker.distribution.manifest.list.v2+json"
DOCKER_MANIFEST = "application/vnd.docker.distribution.manifest.v2+json"
OCI_MANIFEST = "application/vnd.oci.image.manifest.v1+json"
ACCEPT = ", ".join((OCI_INDEX, DOCKER_INDEX, OCI_MANIFEST, DOCKER_MANIFEST))


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("registry redirect rejected")


HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def run(*args):
    subprocess.run(args, check=True, timeout=180)


def request(path, method="GET", body=None, media_type=None):
    require(path.startswith("/v2/") and not path.startswith("//"), "invalid local registry path")
    headers = {"Accept": ACCEPT}
    if media_type:
        headers["Content-Type"] = media_type
    req = urllib.request.Request("http://" + HOST + path, data=body, headers=headers, method=method)
    with HTTP.open(req, timeout=20) as response:
        raw = response.read(4 * 1024 * 1024 + 1)
        require(len(raw) <= 4 * 1024 * 1024, "oversized registry response")
        return raw, response.headers


def manifest_path(reference):
    require(re.fullmatch(r"(?:rehearsal-(?:amd64|arm64)|candidate|sha256:[0-9a-f]{64})", reference),
            "unexpected rehearsal reference")
    return "/v2/" + REPOSITORY + "/manifests/" + reference


def get_manifest(reference):
    raw, headers = request(manifest_path(reference))
    actual = digest(raw)
    require(headers.get("Docker-Content-Digest") == actual, "registry digest mismatch")
    if reference.startswith("sha256:"):
        require(reference == actual, "unexpected immutable manifest")
    document = json.loads(raw)
    require(headers.get_content_type() == document["mediaType"], "registry media type mismatch")
    return raw, document


def put_index(raw):
    document = json.loads(raw)
    _, headers = request(manifest_path("candidate"), "PUT", raw, document["mediaType"])
    require(headers.get("Docker-Content-Digest") == digest(raw), "PUT digest mismatch")
    readback, _ = get_manifest("candidate")
    require(readback == raw, "tag readback mismatch")
    immutable, _ = get_manifest(digest(raw))
    require(immutable == raw, "immutable readback mismatch")


def encode_index(descriptors):
    require(len(descriptors) == 2, "two platform manifests required")
    media = DOCKER_INDEX if all(d["mediaType"] == DOCKER_MANIFEST for d in descriptors) else OCI_INDEX
    return json.dumps({"schemaVersion": 2, "mediaType": media, "manifests": descriptors},
                      sort_keys=True, separators=(",", ":")).encode()


def verify_blobs(document):
    for descriptor in [document["config"], *document["layers"]]:
        ref = descriptor["digest"]
        require(re.fullmatch(r"sha256:[0-9a-f]{64}", ref), "invalid blob digest")
        _, headers = request("/v2/" + REPOSITORY + "/blobs/" + ref, "HEAD")
        require(headers.get("Docker-Content-Digest") == ref, "blob digest mismatch")
        require(int(headers["Content-Length"]) == descriptor["size"], "blob size mismatch")


def push_platform(arch):
    require(arch in ARCHITECTURES, "unsupported rehearsal platform")
    tag = "rehearsal-" + arch
    run("docker", "tag", "mirrorjam:smoke", IMAGE + ":" + tag)
    # Containerd-backed Docker may otherwise push an index even for one platform.
    # This local-only rehearsal deliberately pushes the tested platform manifest.
    run("docker", "push", "--platform", "linux/" + arch, IMAGE + ":" + tag)
    return tag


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


def compare_pulled(reference, expected_config, arch, inventory):
    info = json.loads(subprocess.check_output(
        ["docker", "image", "inspect", "--platform", "linux/" + arch, reference], timeout=30
    ))[0]
    require(info["Architecture"] == arch and info["Os"] == "linux", "pulled platform mismatch")
    require(info["Config"]["User"] == "10001:10001", "pulled runtime user mismatch")
    require(info["RootFS"]["Layers"] == inventory["rootfs_layers"], "pulled layer mismatch")
    # With the containerd store, inspect.Id can be a manifest/index identity.
    # Re-export the selected pulled platform and independently hash its config.
    # Give docker save a conventional tagged reference (the pull remains digest-pinned).
    export_tag = "mirrorjam:rehearsal-pulled-" + arch
    run("docker", "tag", reference, export_tag)
    try:
        with tempfile.TemporaryDirectory(prefix="mirrorjam-pulled-") as directory:
            archive = pathlib.Path(directory) / "image.tar"
            run("docker", "image", "save", "--platform", "linux/" + arch, "--output", str(archive), export_tag)
            actual_config = archive_config_digest(archive, arch, inventory)
    finally:
        run("docker", "image", "rm", export_tag)
    require(actual_config == expected_config, "pulled config differs from tested config")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("staging", type=pathlib.Path)
    parser.add_argument("source_sha")
    parser.add_argument("evidence", type=pathlib.Path)
    args = parser.parse_args()
    require(re.fullmatch(r"[0-9a-f]{40}", args.source_sha), "invalid source SHA")
    args.evidence.mkdir(parents=True, exist_ok=True)
    for attempt in range(20):
        try:
            request("/v2/")
            break
        except (OSError, urllib.error.URLError):
            if attempt == 19:
                raise
            time.sleep(1)

    run("docker", "version")
    descriptors, inventories, expected_configs, local_ids = [], {}, {}, {}
    verifier = pathlib.Path(__file__).with_name("verify-release-staging.py")
    for arch in ARCHITECTURES:
        stage = args.staging / arch
        run(sys.executable, str(verifier), str(stage), args.source_sha, arch, "--round-trip-only")
        local_ids[arch] = (stage / "image-id.txt").read_text().strip()
        inventories[arch] = json.loads((stage / "evidence/inventory.json").read_text())
        expected_configs[arch] = archive_config_digest(stage / "image.tar.gz", arch, inventories[arch])
        print("TESTED_CONFIG", arch, expected_configs[arch], "LOCAL_ID", local_ids[arch], flush=True)
        tag = push_platform(arch)
        raw, document = get_manifest(tag)
        require(document["mediaType"] in {OCI_MANIFEST, DOCKER_MANIFEST}, "not a platform manifest")
        require(document["config"]["digest"] == expected_configs[arch],
                f"pushed config mismatch: expected {expected_configs[arch]}, got {document['config']['digest']}")
        immutable, _ = get_manifest(digest(raw))
        require(immutable == raw, "platform manifest digest readback mismatch")
        verify_blobs(document)
        (args.evidence / (arch + ".json")).write_bytes(raw)
        descriptors.append({"mediaType": document["mediaType"], "size": len(raw),
                            "digest": digest(raw), "platform": {"os": "linux", "architecture": arch}})
        run("docker", "image", "rm", "mirrorjam:smoke", IMAGE + ":" + tag)

    index = encode_index(descriptors)
    (args.evidence / "index.json").write_bytes(index)
    verify_index = pathlib.Path(__file__).with_name("verify-release-index.py")
    command = [sys.executable, str(verify_index), str(args.evidence / "index.json")]
    for arch in ARCHITECTURES:
        command.extend(["--" + arch + "-manifest", str(args.evidence / (arch + ".json")),
                        "--" + arch + "-image-id", expected_configs[arch]])
    run(*command)
    put_index(index)
    # Pull by the immutable index digest with explicit native platform selection.
    reference = IMAGE + "@" + digest(index)
    for arch in ARCHITECTURES:
        run("docker", "pull", "--platform", "linux/" + arch, reference)
        compare_pulled(reference, expected_configs[arch], arch, inventories[arch])
        run("docker", "image", "rm", reference)

    # Pointer rollback rehearsal: same tested images, different descriptor order
    # and therefore different index digest. Not a rollback between app versions.
    alternative = encode_index(list(reversed(descriptors)))
    require(digest(index) != digest(alternative), "rollback fixture not distinct")
    put_index(alternative)
    put_index(index)
    require(get_manifest(digest(alternative))[0] == alternative, "old immutable index lost")
    evidence = {"source_sha": args.source_sha, "index_digest": digest(index),
                "alternative_index_digest": digest(alternative), "tested_ids": expected_configs,
                "tested_config_digests": expected_configs, "local_image_ids": local_ids,
                "status": "LOCAL_REHEARSAL_ONLY", "rollback_scope": "index pointer only"}
    (args.evidence / "rehearsal.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print("LOCAL_REHEARSAL_VERIFIED", digest(index))


if __name__ == "__main__":
    main()
