#!/usr/bin/env python3
"""Exercise real archive/manifest hashing and fail-closed statement inputs."""
import importlib.util
import io
import json
import pathlib
import tarfile
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("statement", pathlib.Path(__file__).with_name("rehearsal-statement.py"))
s = importlib.util.module_from_spec(spec)
spec.loader.exec_module(s)

SOURCE = "a" * 40
RUN = "12345"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
INDEX = "application/vnd.oci.image.index.v1+json"


def write_json(path, obj):
    raw = json.dumps(obj, sort_keys=True).encode()
    path.write_bytes(raw)
    return raw


def sums(directory, names):
    (directory / "SHA256SUMS").write_text("".join(
        f"{s.file_sha(directory / name)}  {name}\n" for name in sorted(names)
    ))


class StatementTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = pathlib.Path(temp.name)
        self.staging, self.registry = root / "staging", root / "registry"
        self.registry.mkdir()
        descriptors, configs = [], {}
        for arch in s.ARCHES:
            stage = self.staging / arch
            evidence = stage / "evidence"
            evidence.mkdir(parents=True)
            layers = ["sha256:" + ("b" if arch == "amd64" else "c") * 64]
            local_id = "sha256:" + "d" * 64
            config = json.dumps({"architecture": arch, "os": "linux", "config": {"User": "10001:10001"},
                                 "rootfs": {"diff_ids": layers}}).encode()
            name = "blobs/sha256/" + s.sha(config)
            configs[arch] = "sha256:" + s.sha(config)
            with tarfile.open(stage / "image.tar.gz", "w:gz") as tar:
                for member, raw in (("manifest.json", json.dumps([{"Config": name}]).encode()), (name, config)):
                    info = tarfile.TarInfo(member)
                    info.size = len(raw)
                    tar.addfile(info, io.BytesIO(raw))
            (stage / "image-id.txt").write_text(local_id + "\n")
            (stage / "source-sha.txt").write_text(SOURCE + "\n")
            (stage / "architecture.txt").write_text(arch + "\n")
            write_json(evidence / "inventory.json", {"source_commit": SOURCE, "platform": "linux/" + arch,
                       "local_image_id": local_id, "rootfs_layers": layers})
            write_json(evidence / "image.spdx.json", {"spdxVersion": "SPDX-2.3", "packages": [{"name": "test"}]})
            write_json(evidence / "vulnerabilities.json", {"matches": [
                {"vulnerability": {"id": "CVE-test", "severity": "High"}}
            ]})
            sums(evidence, s.EVIDENCE_FILES)
            sums(stage, s.STAGE_FILES)
            raw = write_json(self.registry / (arch + ".json"), {"schemaVersion": 2, "mediaType": MANIFEST,
                    "config": {"mediaType": "application/vnd.oci.image.config.v1+json",
                               "digest": configs[arch], "size": len(config)},
                    "layers": [{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                                "digest": layers[0], "size": 123}]})
            descriptors.append({"mediaType": MANIFEST, "digest": "sha256:" + s.sha(raw), "size": len(raw),
                                "platform": {"os": "linux", "architecture": arch}})
        raw = write_json(self.registry / "index.json", {"schemaVersion": 2, "mediaType": INDEX, "manifests": descriptors})
        self.index_sha = s.sha(raw)
        write_json(self.registry / "rehearsal.json", {"source_sha": SOURCE, "status": s.SCOPE,
                   "index_digest": "sha256:" + self.index_sha, "tested_config_digests": configs,
                   "rollback_scope": "index pointer only"})

    def build(self):
        return s.build_statement(self.staging, self.registry, SOURCE, RUN)

    def test_binds_exact_index_and_blockers_without_authorizing_release(self):
        raw = self.build()
        self.assertEqual(raw, self.build())
        statement = json.loads(raw)
        self.assertEqual(statement["subject"][0]["digest"]["sha256"], self.index_sha)
        p = statement["predicate"]
        self.assertFalse(p["release_authorized"])
        self.assertEqual(p["scope"], s.SCOPE)
        self.assertEqual(p["workflow_run_id"], RUN)
        for arch in s.ARCHES:
            self.assertEqual(p["platforms"][arch]["vulnerability_counts"]["high"], 1)
            self.assertEqual(p["platforms"][arch]["blocking_vulnerability_ids"], ["CVE-test"])
            self.assertEqual(p["platforms"][arch]["staged_archive_sha256"],
                             s.file_sha(self.staging / arch / "image.tar.gz"))

    def test_modified_manifest_rejected(self):
        path = self.registry / "amd64.json"
        path.write_bytes(path.read_bytes() + b" ")
        with self.assertRaises(ValueError):
            self.build()

    def test_modified_scan_rejected_even_if_valid_json(self):
        path = self.staging / "arm64" / "evidence" / "vulnerabilities.json"
        write_json(path, {"matches": []})
        with self.assertRaises(SystemExit):
            self.build()

    def test_critical_even_with_new_checksums_rejected(self):
        stage = self.staging / "amd64"
        write_json(stage / "evidence" / "vulnerabilities.json",
                   {"matches": [{"vulnerability": {"id": "CVE-test", "severity": "Critical"}}]})
        sums(stage / "evidence", s.EVIDENCE_FILES)
        sums(stage, s.STAGE_FILES)
        with self.assertRaisesRegex(ValueError, "critical"):
            self.build()

    def test_rehearsal_identity_cannot_be_relabelled(self):
        with self.assertRaisesRegex(ValueError, "identity"):
            s.build_statement(self.staging, self.registry, "f" * 40, RUN)
        report = self.registry / "rehearsal.json"
        data = json.loads(report.read_bytes())
        data["status"] = "RELEASE_AUTHORIZED"
        write_json(report, data)
        with self.assertRaisesRegex(ValueError, "identity"):
            self.build()


if __name__ == "__main__":
    unittest.main()
