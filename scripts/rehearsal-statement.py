#!/usr/bin/env python3
"""Generate a digest-bound, non-release in-toto statement from H9 evidence.

This is an evidence statement, NOT SLSA provenance or a production authorization.
No registry requests, credentials or signing keys are used by this generator.
"""
import argparse
import hashlib
import json
import pathlib
import re
import runpy

from release_image import archive_config_digest

HERE = pathlib.Path(__file__).resolve().parent
ARCHES = ("amd64", "arm64")
verify_index = runpy.run_path(str(HERE / "verify-release-index.py"))["verify"]
verify_checksums = runpy.run_path(str(HERE / "verify-release-staging.py"))["verify_checksums"]
STAGE_FILES = {"image.tar.gz", "image-id.txt", "source-sha.txt", "architecture.txt", "evidence/SHA256SUMS"}
EVIDENCE_FILES = {"inventory.json", "image.spdx.json", "vulnerabilities.json"}
SCOPE = "LOCAL_REHEARSAL_ONLY"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def file_sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def build_statement(staging, registry, source_sha, run_id):
    require(re.fullmatch(r"[0-9a-f]{40}", source_sha), "invalid source SHA")
    require(re.fullmatch(r"[1-9][0-9]*", run_id), "invalid workflow run ID")
    report = json.loads((registry / "rehearsal.json").read_bytes())
    require(report["source_sha"] == source_sha and report["status"] == SCOPE, "rehearsal identity mismatch")
    require(report["rollback_scope"] == "index pointer only", "unexpected rehearsal scope")
    index_raw = (registry / "index.json").read_bytes()
    index_digest = "sha256:" + sha(index_raw)
    require(report["index_digest"] == index_digest, "index digest mismatch")
    manifests, configs, platforms = {}, {}, {}
    for arch in ARCHES:
        stage = staging / arch
        evidence = stage / "evidence"
        verify_checksums(stage, STAGE_FILES)
        verify_checksums(evidence, EVIDENCE_FILES)
        require((stage / "source-sha.txt").read_text().strip() == source_sha, "stage source mismatch")
        require((stage / "architecture.txt").read_text().strip() == arch, "stage architecture mismatch")
        inventory = json.loads((evidence / "inventory.json").read_bytes())
        require(inventory["source_commit"] == source_sha and inventory["platform"] == "linux/" + arch,
                "inventory source or platform mismatch")
        require(inventory["local_image_id"] == (stage / "image-id.txt").read_text().strip(), "inventory ID mismatch")
        configs[arch] = archive_config_digest(stage / "image.tar.gz", arch, inventory)
        manifests[arch] = (registry / (arch + ".json")).read_bytes()
        scan = json.loads((evidence / "vulnerabilities.json").read_bytes())
        require(isinstance(scan["matches"], list), "invalid scan matches")
        counts = {s: 0 for s in ("negligible", "low", "medium", "high", "critical", "unknown")}
        blockers = []
        for match in scan["matches"]:
            vulnerability = match["vulnerability"]
            severity = vulnerability["severity"].lower()
            require(severity in counts, "invalid severity")
            require(isinstance(vulnerability["id"], str) and bool(vulnerability["id"]), "invalid vulnerability ID")
            counts[severity] += 1
            if severity in {"high", "critical", "unknown"}:
                blockers.append(vulnerability["id"])
        require(counts["critical"] == 0, "critical findings prevent rehearsal")
        platforms[arch] = {
            "manifest_sha256": sha(manifests[arch]),
            "config_digest": configs[arch],
            "staged_archive_sha256": file_sha(stage / "image.tar.gz"),
            "inventory_sha256": file_sha(evidence / "inventory.json"),
            "sbom_sha256": file_sha(evidence / "image.spdx.json"),
            "scan_sha256": file_sha(evidence / "vulnerabilities.json"),
            "vulnerability_counts": counts,
            "blocking_vulnerability_ids": sorted(set(blockers)),
        }
    require(report["tested_config_digests"] == configs, "rehearsal config identity mismatch")
    verify_index(index_raw, manifests, configs)
    statement = {
        "_type": "https://in-toto.io/Statement/v1",
        "subject": [{"name": "mirrorjam/rehearsal/index", "digest": {"sha256": sha(index_raw)}}],
        "predicateType": "https://github.com/nandoligeiro/mirrorjam/blob/main/specs/002-kafka-production-hardening/h10-signed-evidence.md#predicate-v1",
        "predicate": {
            "source_sha": source_sha,
            "workflow_run_id": run_id,
            "scope": SCOPE,
            "release_authorized": False,
            "rehearsal_sha256": file_sha(registry / "rehearsal.json"),
            "platforms": platforms,
            "limitations": ["ephemeral rehearsal signer", "no production signing identity",
                            "not SLSA provenance", "no transparency log or trusted timestamp",
                            "index pointer rollback only"],
        },
    }
    return (json.dumps(statement, sort_keys=True, separators=(",", ":")) + "\n").encode()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("staging", type=pathlib.Path)
    parser.add_argument("registry", type=pathlib.Path)
    parser.add_argument("source_sha")
    parser.add_argument("run_id")
    parser.add_argument("output", type=pathlib.Path)
    args = parser.parse_args()
    try:
        raw = build_statement(args.staging, args.registry, args.source_sha, args.run_id)
        # Do not overwrite or follow a pre-existing path.
        with args.output.open("xb") as stream:
            stream.write(raw)
    except (ValueError, KeyError, TypeError, OSError) as exc:
        parser.exit(1, "statement verification failed: " + str(exc) + "\n")
    print("LOCAL_STATEMENT_VERIFIED", sha(raw))


if __name__ == "__main__":
    main()
