"""Fail-closed validation of the Dockerfile and checked-out build materials."""
import hashlib
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parents[1]
FILES = {
    "dockerfile_sha256": "Dockerfile",
    "cargo_lock_sha256": "Cargo.lock",
    "toolchain_sha256": "rust-toolchain.toml",
}
PINNED_FROM = re.compile(
    r"FROM\s+([a-zA-Z0-9./:_-]+@sha256:[0-9a-f]{64})(?:\s+AS\s+([a-zA-Z0-9_-]+))?",
    re.IGNORECASE,
)


def base_materials(dockerfile):
    """Support only the two literal FROM instructions used by MirrorJam."""
    materials = []
    for raw in dockerfile.splitlines():
        line = raw.strip()
        if not re.match(r"^FROM(?:\s|$)", line, re.IGNORECASE):
            continue
        match = PINNED_FROM.fullmatch(line)
        if match is None or not re.fullmatch(r"[0-9a-f]{64}", match[1].split("@sha256:")[-1]):
            raise ValueError("base image must use a literal sha256 digest")
        materials.append({"stage": match[2] or "runtime", "reference": match[1]})
    if [material["stage"] for material in materials] != ["build", "runtime"]:
        raise ValueError("expected exactly one build and one runtime base")
    if materials[0]["reference"] == materials[1]["reference"]:
        raise ValueError("build and runtime base must be distinct")
    return materials


def collect(root=ROOT):
    result = {
        key: hashlib.sha256((root / filename).read_bytes()).hexdigest()
        for key, filename in FILES.items()
    }
    result["base_materials"] = base_materials((root / "Dockerfile").read_text())
    return result


def verify(inventory, root=ROOT):
    expected = collect(root)
    for key, value in expected.items():
        if inventory.get(key) != value:
            raise ValueError("build material mismatch: " + key)
