#!/usr/bin/env python3
"""Offline registry rehearsal guards; the real registry runs in OCI smoke."""
import importlib.util
import json
import pathlib
import unittest

spec = importlib.util.spec_from_file_location(
    "registry_rehearsal", pathlib.Path(__file__).with_name("registry-rehearsal.py")
)
r = importlib.util.module_from_spec(spec)
spec.loader.exec_module(r)


class RehearsalTests(unittest.TestCase):
    def test_only_local_registry(self):
        self.assertEqual(r.IMAGE, "127.0.0.1:5000/mirrorjam/rehearsal")
        for ref in ("latest", "ghcr.io/example/test", "../latest", "candidate?x=1"):
            with self.assertRaises(ValueError):
                r.manifest_path(ref)
        with self.assertRaises(ValueError):
            r.request("https://example.invalid/v2/")

    def test_index_uses_two_manifest_descriptors(self):
        descriptors = [
            {"mediaType": r.DOCKER_MANIFEST, "digest": "sha256:" + "a" * 64,
             "size": 123, "platform": {"os": "linux", "architecture": "amd64"}},
            {"mediaType": r.DOCKER_MANIFEST, "digest": "sha256:" + "b" * 64,
             "size": 456, "platform": {"os": "linux", "architecture": "arm64"}},
        ]
        first = r.encode_index(descriptors)
        self.assertEqual(json.loads(first)["mediaType"], r.DOCKER_INDEX)
        self.assertEqual(json.loads(first)["manifests"], descriptors)
        self.assertNotEqual(r.digest(first), r.digest(r.encode_index(list(reversed(descriptors)))))
        with self.assertRaises(ValueError):
            r.encode_index(descriptors[:1])


if __name__ == "__main__":
    unittest.main()
