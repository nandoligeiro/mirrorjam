#!/usr/bin/env python3
"""Offline build material validation; no registry access or signature claim."""
import pathlib
import tempfile
import unittest

from release_materials import base_materials, collect, verify

BUILD = "rust:1.89.0-bookworm@sha256:" + "a" * 64
RUNTIME = "gcr.io/distroless/cc-debian13:nonroot@sha256:" + "b" * 64
DOCKERFILE = f"FROM {BUILD} AS build\nRUN true\nFROM {RUNTIME}\n"


class MaterialTests(unittest.TestCase):
    def test_two_literal_pins(self):
        self.assertEqual(
            base_materials(DOCKERFILE),
            [{"stage": "build", "reference": BUILD},
             {"stage": "runtime", "reference": RUNTIME}],
        )

    def test_floating_tag_rejected(self):
        with self.assertRaises(ValueError):
            base_materials(DOCKERFILE.replace(BUILD, "rust:1.89.0-bookworm"))

    def test_arg_based_reference_rejected(self):
        with self.assertRaises(ValueError):
            base_materials(DOCKERFILE.replace(RUNTIME, "${RUNTIME}"))

    def test_additional_stage_rejected(self):
        with self.assertRaises(ValueError):
            base_materials(DOCKERFILE + f"FROM {BUILD} AS extra\n")

    def test_wrong_digest_rejected(self):
        with self.assertRaises(ValueError):
            base_materials(DOCKERFILE.replace("a" * 64, "z" * 64))

    def test_inventories_must_match_checkout(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "Dockerfile").write_text(DOCKERFILE)
            (root / "Cargo.lock").write_text("lock")
            (root / "rust-toolchain.toml").write_text("toolchain")
            evidence = collect(root)
            verify(evidence, root)
            (root / "Cargo.lock").write_text("modified lock")
            with self.assertRaisesRegex(ValueError, "cargo_lock_sha256"):
                verify(evidence, root)
            (root / "Cargo.lock").write_text("lock")
            evidence["base_materials"][0]["reference"] = RUNTIME
            with self.assertRaisesRegex(ValueError, "base_materials"):
                verify(evidence, root)


if __name__ == "__main__":
    unittest.main()
