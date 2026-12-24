#!/usr/bin/env python3
"""Offline registry rehearsal guards; the real registry runs in OCI smoke."""
import importlib.util
import io
import json
import pathlib
import tarfile
import tempfile
import unittest
from unittest.mock import call, patch

spec = importlib.util.spec_from_file_location(
    "registry_rehearsal", pathlib.Path(__file__).with_name("registry-rehearsal.py")
)
r = importlib.util.module_from_spec(spec)
spec.loader.exec_module(r)

staging_spec = importlib.util.spec_from_file_location(
    "verify_release_staging", pathlib.Path(__file__).with_name("verify-release-staging.py")
)
staging = importlib.util.module_from_spec(staging_spec)
staging_spec.loader.exec_module(staging)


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

    def make_archive(self, path, arch, inventory, *, legacy=False, bad_digest=False, duplicate=False):
        config = json.dumps({"architecture": arch, "os": "linux",
                             "config": {"User": "10001:10001"},
                             "rootfs": {"diff_ids": inventory["rootfs_layers"]}}).encode()
        expected = r.digest(config)
        key = "0" * 64 if bad_digest else expected.split(":", 1)[1]
        name = key + ".json" if legacy else "blobs/sha256/" + key
        manifest = [{"Config": name, "RepoTags": ["mirrorjam:smoke"], "Layers": []}]
        if duplicate:
            manifest.append(manifest[0])
        with tarfile.open(path, "w:gz") as archive:
            for member, raw in (("manifest.json", json.dumps(manifest).encode()), (name, config)):
                info = tarfile.TarInfo(member)
                info.size = len(raw)
                archive.addfile(info, io.BytesIO(raw))
        return expected

    def test_archive_config_hash_not_local_index_id(self):
        inventory = {"rootfs_layers": ["sha256:" + "c" * 64]}
        with tempfile.TemporaryDirectory() as directory:
            archive = pathlib.Path(directory) / "image.tar.gz"
            for arch in r.ARCHITECTURES:
                for legacy in (False, True):
                    with self.subTest(arch=arch, legacy=legacy):
                        config = self.make_archive(archive, arch, inventory, legacy=legacy)
                        self.assertEqual(r.archive_config_digest(archive, arch, inventory), config)
            with self.assertRaisesRegex(ValueError, "archive platform mismatch"):
                r.archive_config_digest(archive, "amd64", inventory)
            with self.assertRaisesRegex(ValueError, "archive layer mismatch"):
                r.archive_config_digest(archive, "arm64", {"rootfs_layers": []})
            self.make_archive(archive, "amd64", inventory, bad_digest=True)
            with self.assertRaisesRegex(ValueError, "content digest mismatch"):
                r.archive_config_digest(archive, "amd64", inventory)
            self.make_archive(archive, "amd64", inventory, duplicate=True)
            with self.assertRaisesRegex(ValueError, "single saved platform"):
                r.archive_config_digest(archive, "amd64", inventory)

    def test_index_pull_reexports_platform_and_checks_config_identity(self):
        reference = r.IMAGE + "@sha256:" + "a" * 64
        inventory = {"rootfs_layers": ["sha256:" + "c" * 64]}
        for arch in r.ARCHITECTURES:
            info = {"Id": "sha256:" + "a" * 64, "Architecture": arch, "Os": "linux",
                    "Config": {"User": "10001:10001"},
                    "RootFS": {"Layers": inventory["rootfs_layers"]}}
            with self.subTest(arch=arch), tempfile.TemporaryDirectory() as directory:
                fixture = pathlib.Path(directory) / "fixture.tar.gz"
                config = self.make_archive(fixture, arch, inventory)

                def save(*args):
                    export_tag = "mirrorjam:rehearsal-pulled-" + arch
                    if args in (("docker", "tag", reference, export_tag), ("docker", "image", "rm", export_tag)):
                        return
                    self.assertEqual(args[:5], ("docker", "image", "save", "--platform", "linux/" + arch))
                    self.assertEqual(args[5], "--output")
                    self.assertEqual(args[7], export_tag)
                    pathlib.Path(args[6]).write_bytes(fixture.read_bytes())

                with patch.object(r.subprocess, "check_output", return_value=json.dumps([info]).encode()) as inspect, patch.object(r, "run", side_effect=save):
                    r.compare_pulled(reference, config, arch, inventory)
                    inspect.assert_called_once_with(
                        ["docker", "image", "inspect", "--platform", "linux/" + arch, reference],
                        timeout=30,
                    )
                    with self.assertRaisesRegex(ValueError, "pulled config differs"):
                        r.compare_pulled(reference, "sha256:" + "d" * 64, arch, inventory)

    def test_staging_cross_daemon_checks_config_not_local_id(self):
        inventory = {"rootfs_layers": ["sha256:" + "c" * 64]}
        arch = "arm64"
        source_id = "sha256:" + "a" * 64
        info = {"Id": "sha256:" + "b" * 64, "Architecture": arch, "Os": "linux",
                "Config": {"User": "10001:10001"}, "RootFS": {"Layers": inventory["rootfs_layers"]}}
        with tempfile.TemporaryDirectory() as directory:
            stage = pathlib.Path(directory)
            fixture = stage / "image.tar.gz"
            config = self.make_archive(fixture, arch, inventory)

            def docker(args, check):
                self.assertTrue(check)
                if args[1] == "load":
                    self.assertEqual(args[3], str(fixture))
                else:
                    self.assertEqual(args[:3], ["docker", "image", "save"])
                    if "--platform" in args:
                        self.assertEqual(args[4], "linux/" + arch)
                    pathlib.Path(args[args.index("--output") + 1]).write_bytes(fixture.read_bytes())

            with patch.object(staging.subprocess, "run", side_effect=docker), patch.object(
                staging.subprocess, "check_output", return_value=json.dumps([info]).encode()
            ):
                self.assertEqual(staging.verify_loaded_image(stage, arch, inventory, source_id), config)
                with self.assertRaisesRegex(SystemExit, "same-daemon loaded image mismatch"):
                    staging.verify_loaded_image(stage, arch, inventory, source_id, same_daemon=True)
                self.assertEqual(staging.verify_loaded_image(stage, arch, inventory, info["Id"], same_daemon=True), config)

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
