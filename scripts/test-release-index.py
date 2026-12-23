#!/usr/bin/env python3
"""Offline identity checks; fixtures do not represent a real registry push."""
import importlib.util
import json
import pathlib
import unittest

spec = importlib.util.spec_from_file_location("verifier", pathlib.Path(__file__).with_name("verify-release-index.py"))
v = importlib.util.module_from_spec(spec)
spec.loader.exec_module(v)


def encode(obj):
    return json.dumps(obj, separators=(",", ":")).encode()


class IdentityTests(unittest.TestCase):
    def setUp(self):
        self.ids = {"amd64": "sha256:" + "a" * 64, "arm64": "sha256:" + "b" * 64}
        self.manifests = {}
        self.index = {"schemaVersion": 2, "mediaType": "application/vnd.oci.image.index.v1+json", "manifests": []}
        for arch, image_id in self.ids.items():
            manifest = {"schemaVersion": 2, "mediaType": "application/vnd.oci.image.manifest.v1+json",
                        "config": {"mediaType": "application/vnd.oci.image.config.v1+json", "size": 123, "digest": image_id},
                        "layers": [{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "size": 456,
                                    "digest": "sha256:" + "c" * 64}]}
            raw = self.manifests[arch] = encode(manifest)
            self.index["manifests"].append({"mediaType": manifest["mediaType"], "digest": v.digest(raw),
                                            "size": len(raw), "platform": {"os": "linux", "architecture": arch}})

    def verify(self):
        return v.verify(encode(self.index), self.manifests, self.ids)

    def test_exact_match(self):
        self.assertEqual(self.verify()["index_digest"], v.digest(encode(self.index)))

    def test_tampered_bytes(self):
        self.manifests["amd64"] += b" "
        with self.assertRaises(ValueError):
            self.verify()

    def test_wrong_tested_id(self):
        self.ids["amd64"] = self.ids["arm64"]
        with self.assertRaises(ValueError):
            self.verify()

    def test_duplicate_platform(self):
        self.index["manifests"][1]["platform"]["architecture"] = "amd64"
        with self.assertRaises(ValueError):
            self.verify()

    def test_extra_descriptor(self):
        self.index["manifests"].append(self.index["manifests"][0])
        with self.assertRaises(ValueError):
            self.verify()

    def test_external_descriptor(self):
        self.index["manifests"][0]["urls"] = ["https://invalid.example/manifest"]
        with self.assertRaises(ValueError):
            self.verify()

    def test_wrong_descriptor_size(self):
        self.index["manifests"][0]["size"] += 1
        with self.assertRaises(ValueError):
            self.verify()

    def test_unexpected_platform_variant(self):
        self.index["manifests"][1]["platform"]["variant"] = "v7"
        with self.assertRaises(ValueError):
            self.verify()


if __name__ == "__main__":
    unittest.main()
