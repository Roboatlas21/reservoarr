"""Exercise the ZIP entry point with a private file next to the public inputs."""
import json
import os
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
CONTENTS = {
    "plugin.py": "plugin/plugin.py",
    "plugin.json": "plugin/plugin.json",
    "logo.png": "plugin/logo.png",
    "reservoarr.py": "reservoarr.py",
    "README.md": "docs/FAILOVER.md",
    "LICENSE": "LICENSE",
}


@pytest.fixture
def checkout(tmp_path):
    for source in [*CONTENTS.values(), "tools/build_zip.py"]:
        (tmp_path / source).parent.mkdir(exist_ok=True, parents=True)
        shutil.copyfile(ROOT / source, tmp_path / source)
    (tmp_path / "plugin/dispatcharr.key").write_text("dummy-local-value")
    return tmp_path


@pytest.fixture
def env():
    return {k: v for k, v in os.environ.items() if k not in {"VERSION", "SOURCE_DATE_EPOCH"}}


def test_only_public_inputs_in_separate_package(checkout, env):
    cmd = [sys.executable, "tools/build_zip.py"]
    subprocess.run(cmd, cwd=checkout, env=env, check=True)
    meta = json.loads((checkout / "plugin/plugin.json").read_text())
    assert meta["name"] == "Reservoarr Failover"
    package = checkout / f"reservoarr_failover-{meta['version']}.zip"
    initial = package.read_bytes()
    with zipfile.ZipFile(package) as archive:
        assert sorted(archive.namelist()) == sorted(f"reservoarr_failover/{name}" for name in CONTENTS)
        for name, source in CONTENTS.items():
            member = archive.read(f"reservoarr_failover/{name}")
            assert member == (checkout / source).read_bytes()
            assert b"dummy-local-value" not in member
    (checkout / "plugin/dispatcharr.key").write_text("changed-local-value")
    subprocess.run(cmd, cwd=checkout, env=env, check=True)
    assert package.read_bytes() == initial


def test_refuse_link_to_private_file(checkout, env):
    version = json.loads((checkout / "plugin/plugin.json").read_text())["version"]
    package = checkout / f"reservoarr_failover-{version}.zip"
    package.write_bytes(b"previous build")
    logo = checkout / "plugin/logo.png"
    logo.unlink()
    logo.symlink_to("dispatcharr.key")
    result = subprocess.run([sys.executable, "tools/build_zip.py"], cwd=checkout, env=env,
                            capture_output=True, text=True, check=False)
    assert result.returncode != 0
    assert "Expected a regular source file" in result.stderr
    assert "dummy-local-value" not in result.stderr
    assert package.read_bytes() == b"previous build"
