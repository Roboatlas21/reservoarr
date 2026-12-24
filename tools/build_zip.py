#!/usr/bin/env python3
"""Build the side-by-side Dispatcharr ZIP from the six public package files."""
import hashlib
import json
import os
import tempfile
import time
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PLUGIN = "reservoarr_failover"

# Never walk a plugin directory. Local credentials, logs and backups must stay out.
FILES = {
    "plugin.py": "plugin/plugin.py",
    "plugin.json": "plugin/plugin.json",
    "reservoarr.py": "reservoarr.py",
    "logo.png": "plugin/logo.png",
    "LICENSE": "LICENSE",
    "README.md": "docs/FAILOVER.md",
}


def build(root: Path, output: Path, epoch: int) -> str:
    timestamp = time.gmtime(epoch)[:6]
    with tempfile.TemporaryDirectory(dir=output.parent) as directory:
        candidate = Path(directory) / output.name
        write_zip(root, candidate, timestamp)
        digest = hashlib.sha256(candidate.read_bytes()).hexdigest()
        candidate.replace(output)
    return digest


def write_zip(root: Path, candidate: Path, timestamp: tuple[int, ...]) -> None:
    with zipfile.ZipFile(candidate, "w") as archive:
        for name, source in FILES.items():
            path = root / source
            if path.resolve() != path or not path.is_file():
                raise ValueError(f"Expected a regular source file at {source}")
            entry = zipfile.ZipInfo(f"{PLUGIN}/{name}", timestamp)
            entry.create_system = 3
            entry.external_attr = 0o100644 << 16
            archive.writestr(entry, path.read_bytes(), compress_type=zipfile.ZIP_DEFLATED)


if __name__ == "__main__":
    version = json.loads((ROOT / "plugin/plugin.json").read_text(encoding="utf-8"))["version"]
    # The tag workflow expects its original filename. Dispatcharr identifies
    # the plugin by the folder inside the archive in both cases.
    filename = f"{PLUGIN}-{version}.zip"
    if "VERSION" in os.environ:
        filename = f"reservoarr-{os.environ['VERSION']}.zip"
    # Default to the ZIP epoch when building outside the release workflow.
    epoch = int(os.environ.get("SOURCE_DATE_EPOCH", "315532800"))
    print(build(ROOT, Path(filename), epoch))
