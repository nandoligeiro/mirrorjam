#!/usr/bin/env python3
"""Offline registry rehearsal guards; the real registry runs in OCI smoke."""
import importlib.util
import json
import pathlib
import unittest
from unittest.mock import call, patch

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

    def test_push_is_single_platform_and_loopback_only(self):
        for arch in r.ARCHITECTURES:
            with self.subTest(arch=arch), patch.object(r, "run") as run:
                self.assertEqual(r.push_platform(arch), "rehearsal-" + arch)
                reference = r.IMAGE + ":rehearsal-" + arch
                self.assertEqual(run.call_args_list, [
                    call("docker", "tag", "mirrorjam:smoke", reference),
                    call("docker", "push", "--platform", "linux/" + arch, reference),
                ])
        with patch.object(r, "run") as run, self.assertRaises(ValueError):
            r.push_platform("s390x")
        run.assert_not_called()

    def test_index_pull_inspects_explicit_platform_and_checks_identity(self):
        reference = r.IMAGE + "@sha256:" + "a" * 64
        image_id = "sha256:" + "b" * 64
        inventory = {"rootfs_layers": ["sha256:" + "c" * 64]}
        for arch in r.ARCHITECTURES:
            info = {"Id": image_id, "Architecture": arch, "Os": "linux",
                    "Config": {"User": "10001:10001"},
                    "RootFS": {"Layers": inventory["rootfs_layers"]}}
            with self.subTest(arch=arch), patch.object(
                r.subprocess, "check_output", return_value=json.dumps([info]).encode()
            ) as inspect:
                r.compare_pulled(reference, image_id, arch, inventory)
                inspect.assert_called_once_with(
                    ["docker", "image", "inspect", "--platform", "linux/" + arch, reference],
                    timeout=30,
                )
                with self.assertRaisesRegex(ValueError, "pulled config differs"):
                    r.compare_pulled(reference, "sha256:" + "d" * 64, arch, inventory)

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
