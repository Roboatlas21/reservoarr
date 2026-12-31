"""The Dispatcharr plugin (plugin/plugin.py) on storage that refuses things.

Loads the real plugin.py with its Django import stubbed. `box` is one
install: /data/reservoarr_failover is a folder under tmp_path, and a test sets up what is
in it and what is refused before calling box.load(), which is what Dispatcharr
does (Plugin()). An exception there is "This plugin has no configurable
settings" for the user.
"""
from __future__ import annotations

import contextlib
import errno
import importlib.util
import os
import resource
import shlex
import sys
import types
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SCRIPT = (REPO_ROOT / "reservoarr.py").read_bytes()
OLD = b"#!/usr/bin/env python3\n# an older reservoarr\n"

# Root is not held back by directory and file modes.
not_root = pytest.mark.skipif(os.geteuid() == 0, reason="file modes don't apply to root")


class FakeProfile:
    """StreamProfile with just enough of a table behind it."""
    rows: list

    def __init__(self, **kw):
        self.locked = False
        self.__dict__.update(kw)

    def save(self):
        if self not in self.rows:
            self.rows.append(self)
        self.id = self.rows.index(self) + 1


class Box:
    def __init__(self, plugin_cls, profiles, monkeypatch):
        self.cls = plugin_cls
        self.profiles = profiles
        self.dir = Path(plugin_cls.dst_dir)
        self.script = Path(plugin_cls.dst_script)
        self.stamp = self.dir / ".installed_version"
        self._monkeypatch = monkeypatch

    def load(self):
        return self.cls()

    def old_install(self, version="6.9.0", *, script_mode=0o755, dir_mode=0o755):
        self.dir.mkdir()
        self.script.write_bytes(OLD)
        if version is not None:
            self.stamp.write_text(version + "\n")
        self.script.chmod(script_mode)
        self.dir.chmod(dir_mode)

    def refuse(self, *names):
        """os.chmod / os.utime / os.replace answer EPERM, as for a file owned by
        someone else or on a ZFS dataset with aclmode=restricted."""
        def refused(path, *a, **k):
            raise PermissionError(errno.EPERM, "Operation not permitted", str(path))
        for name in names:
            self._monkeypatch.setattr(os, name, refused)

    def run_as_another_user(self):
        """What the plugin sees as its own user; the files stay the test user's."""
        uid, gid = os.getuid() + 1, os.getgid() + 2
        self._monkeypatch.setattr(os, "getuid", lambda: uid)
        self._monkeypatch.setattr(os, "getgid", lambda: gid)
        return uid, gid

    @property
    def leftovers(self):
        return sorted(p.name for p in self.dir.iterdir() if p not in (self.script, self.stamp))

    def assert_current(self, plugin):
        assert self.script.read_bytes() == SCRIPT
        assert os.access(self.script, os.X_OK)
        assert self.stamp.read_text().strip() == plugin.version
        assert self.leftovers == []
        assert [f["id"] for f in plugin.fields][0] == "profile_name"

    def assert_still_old(self):
        assert self.script.read_bytes() == OLD
        assert self.leftovers == []
        assert self.stamp.read_text().strip() == "6.9.0"


@pytest.fixture
def box(tmp_path, monkeypatch):
    profiles = []

    class Query:
        @staticmethod
        def filter(name__iexact):
            hits = [p for p in profiles if p.name.lower() == name__iexact.lower()]
            return types.SimpleNamespace(first=lambda: hits[0] if hits else None)

    stubs = {
        "core": {},
        "core.models": {
            "StreamProfile": type("StreamProfile", (FakeProfile,), {"rows": profiles, "objects": Query})},
    }
    for name, attrs in stubs.items():
        module = types.ModuleType(name)
        module.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, module)

    spec = importlib.util.spec_from_file_location("resv_plugin", REPO_ROOT / "plugin" / "plugin.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    cls = mod.Plugin
    cls.src_script = REPO_ROOT / "reservoarr.py"      # only the zip has it next to plugin.py
    assert cls.dst_dir == "/data/reservoarr_failover"
    cls.dst_dir = str(tmp_path / "reservoarr_failover")
    cls.dst_script = cls.dst_dir + "/reservoarr.py"

    box = Box(cls, profiles, monkeypatch)
    yield box
    if box.dir.is_dir():
        monkeypatch.undo()                            # a refused chmod, for one
        box.dir.chmod(0o755)


@contextlib.contextmanager
def no_exec_bit():
    """New files come out as 0644 whatever mode is asked for."""
    before = os.umask(0o133)
    try:
        yield
    finally:
        os.umask(before)


@contextlib.contextmanager
def disk_full_after(size):
    """Every file stops growing at `size` bytes: a write that fails halfway
    (EFBIG where a full disk says ENOSPC)."""
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    resource.setrlimit(resource.RLIMIT_FSIZE, (size, hard))
    try:
        yield
    finally:
        resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))


def problem(plugin):
    """The text of the error shown first on the plugin page."""
    field = plugin.fields[0]
    assert field["type"] == "info"
    assert "could not be installed" in field["label"]
    assert [f["id"] for f in plugin.fields[1:]][0] == "profile_name"
    assert {a["id"] for a in plugin.actions} == {"generate_profile", "reinstall"}
    return field["description"]


def run(plugin, action, **settings):
    return plugin.run(action, {}, {"settings": settings})


# ---- installing -----------------------------------------------------------

def test_first_install(box):
    box.assert_current(box.load())


def test_script_that_belongs_to_someone_else_but_is_writable(box):
    box.old_install()
    box.refuse("utime", "chmod")
    box.assert_current(box.load())


def test_storage_that_refuses_chmod_to_the_owner(box):
    box.refuse("chmod")
    box.assert_current(box.load())


@not_root
def test_folder_not_writable_and_nothing_installed(box):
    box.dir.mkdir(mode=0o555)
    plugin = box.load()
    assert "Permission denied" in problem(plugin)
    assert list(box.dir.iterdir()) == []


@not_root
def test_upgrade_in_a_folder_that_is_not_writable(box):
    box.old_install(dir_mode=0o555)
    box.assert_current(box.load())


@not_root
def test_upgrade_in_a_folder_that_is_not_writable_with_chmod_refused(box):
    box.old_install(dir_mode=0o555)
    box.refuse("utime", "chmod")
    box.assert_current(box.load())


@not_root
def test_upgrade_with_nothing_writable_keeps_the_old_script(box):
    box.old_install(script_mode=0o555, dir_mode=0o555)
    assert "Permission denied" in problem(box.load())
    box.assert_still_old()


def test_writable_script_in_a_read_only_folder(box, monkeypatch):
    """The folder is mounted read-only, the script is a writable bind mount in it."""
    real_open = os.open

    def read_only(path, flags, *a, **k):
        if flags & os.O_CREAT and not os.path.exists(path):
            raise OSError(errno.EROFS, os.strerror(errno.EROFS), path)
        return real_open(path, flags, *a, **k)
    box.old_install()
    monkeypatch.setattr(os, "open", read_only)
    box.assert_current(box.load())


@pytest.mark.parametrize("code", [errno.EPERM, errno.EBUSY, errno.EXDEV])
def test_script_that_cannot_be_replaced_is_written_in_place(box, monkeypatch, code):
    """EBUSY: reservoarr.py is itself a bind mount. EPERM: a sticky folder and
    someone else's script. EXDEV: a union filesystem."""
    def refused(src, dst):
        raise OSError(code, os.strerror(code), src, None, dst)
    box.old_install()
    monkeypatch.setattr(os, "replace", refused)
    box.assert_current(box.load())


def test_copy_that_fails_halfway_keeps_the_old_script(box, monkeypatch):
    """Nor is it tried in place then, which would empty the old one first."""
    def in_place(self, code):
        raise AssertionError("wrote over the old script")
    monkeypatch.setattr(box.cls, "_overwrite_script", in_place, raising=False)
    box.old_install()
    with disk_full_after(len(SCRIPT) // 2):
        plugin = box.load()
    assert os.strerror(errno.EFBIG) in problem(plugin)
    box.assert_still_old()


@not_root
def test_copy_in_place_that_fails_halfway_puts_the_old_script_back(box):
    box.old_install(dir_mode=0o555)
    with disk_full_after(len(SCRIPT) // 2):
        plugin = box.load()
    assert os.strerror(errno.EFBIG) in problem(plugin)
    box.assert_still_old()


@not_root
def test_script_that_cannot_run_never_replaces_one_that_can(box):
    box.old_install(script_mode=0o555)
    box.refuse("chmod")
    with no_exec_bit():
        plugin = box.load()
    assert "can't be made executable" in problem(plugin)
    box.assert_still_old()


def test_old_script_keeps_its_exec_bit_where_new_files_get_none(box):
    box.old_install()
    box.refuse("chmod")
    with no_exec_bit():
        plugin = box.load()
    box.assert_current(plugin)


def test_first_install_where_nothing_can_be_executable(box):
    box.dir.mkdir()
    box.refuse("chmod")
    with no_exec_bit():
        plugin = box.load()
    assert "can't be made executable" in problem(plugin)
    assert list(box.dir.iterdir()) == []


@not_root
def test_script_written_in_place_is_made_executable(box):
    box.old_install(script_mode=0o644, dir_mode=0o555)
    box.assert_current(box.load())


@not_root
def test_stamp_that_cannot_be_written(box):
    """The script is installed, so there is nothing to report."""
    box.old_install()
    box.stamp.chmod(0o444)
    plugin = box.load()
    assert box.script.read_bytes() == SCRIPT
    assert plugin.fields[0]["id"] == "profile_name"


@not_root
def test_current_script_is_not_rewritten_in_place_on_every_load(box):
    box.old_install(dir_mode=0o555)
    box.stamp.chmod(0o444)
    box.load()
    os.utime(box.script, (1, 1))
    box.load()
    assert box.script.read_bytes() == SCRIPT
    assert box.script.stat().st_mtime == 1


def test_umask_that_hides_the_script_from_others(box):
    before = os.umask(0o077)
    try:
        box.assert_current(box.load())
    finally:
        os.umask(before)
    assert box.script.stat().st_mode & 0o777 == 0o755


def test_workers_installing_at_once(box):
    box.old_install()
    plugins = [object.__new__(box.cls) for _ in range(8)]
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda p: [p._install() for _ in range(20)], plugins))
    box.assert_current(box.load())


def test_a_programming_error_is_not_hidden(box, monkeypatch):
    def broken(self):
        raise TypeError("bug")
    monkeypatch.setattr(box.cls, "_install", broken)
    with pytest.raises(TypeError):
        box.load()


# ---- the version gate -----------------------------------------------------

@pytest.mark.parametrize("stamp, reinstalls", [
    (None, True), ("garbage", True), ("6.9.0", True), ("same", False), ("99.0.0", False),
])
def test_version_gate(box, stamp, reinstalls):
    box.old_install(box.cls.version if stamp == "same" else stamp)
    box.load()
    assert (box.script.read_bytes() == SCRIPT) is reinstalls


@pytest.mark.parametrize("script_exists", [True, False])
def test_stamp_that_is_not_text(box, script_exists):
    box.old_install()
    box.stamp.write_bytes(b"\xff\xfe6.9.0")
    if not script_exists:
        box.script.unlink()
    box.assert_current(box.load())


# ---- the actions ----------------------------------------------------------

def test_failover_profile_is_explicit_and_keeps_key_out_of_command(box):
    plugin = box.load()
    with pytest.raises(RuntimeError, match="private API key file"):
        run(plugin, "generate_profile", automatic_failover=True)
    assert not box.profiles
    key = box.dir / "dispatcharr.key"
    key.write_text("test-value")
    key.chmod(0o644)
    with pytest.raises(RuntimeError, match="private API key file"):
        run(plugin, "generate_profile", automatic_failover=True)
    assert not box.profiles
    key.chmod(0o600)
    assert run(plugin, "generate_profile", automatic_failover=True)["status"] == "ok"
    profile = box.profiles[0]
    assert profile.command == "/usr/bin/env"
    assert "test-value" not in profile.parameters
    expected = [
        "RESV_TARGET_S=60", "RESV_DRY_EXIT_S=12", "RESV_AUDIO_CODEC=aac",
        "RESV_AUDIO_FILL_GAPS=1", "RESV_LOG_DIR=/data/reservoarr_failover/logs",
        str(box.script), "{streamUrl}", "{userAgent}",
    ]
    assert shlex.split(profile.parameters) == [
        "RESV_FAILOVER=1", "RESV_CHANNEL_ID={channelId}",
        "RESV_API_KEY_FILE=/data/reservoarr_failover/dispatcharr.key", "RESV_RESERVE_WAIT_S=0",
        "RESV_SILENCE_S=20", "RESV_BLACK_S=10", "RESV_FROZEN_S=20", "RESV_QUIET_DB=55",
        "RESV_PROMOTE_HEIGHT=540", "RESV_PROMOTE_S=30", "RESV_PROMOTE_REFILLS=4", "RESV_PROMOTE_GAP_S=8",
        "RESV_PROMOTE_RESERVE_S=10", "RESV_PROMOTE_RECOVERY_MS=2000", "RESV_PROMOTE_DEFICIT_MS=500", "RESV_PROMOTE_TREND_MS=300",
        "RESV_PROMOTE_DECLINES=4",
        "RESV_PROMOTE_STABLE_DEFICIT_MS=1500", "RESV_PROMOTE_STABLE_RESERVE_S=15",
        "RESV_PROMOTE_STABLE_FLOOR_S=10", "RESV_PROMOTE_STABLE_WINDOW_S=60",
        "RESV_PROMOTE_STABLE_RECENT_MS=250", "RESV_PROMOTE_STABLE_TREND_MS=10",
        "RESV_PROMOTE_STABLE_MIN_S=30", "RESV_PROMOTE_STABLE_MAX_S=60",
        "RESV_PROMOTE_SHADOW_S=600", "RESV_PROMOTE_SHADOW_MIN_MS=10", "RESV_PROMOTE_SHADOW_MAX_MS=50",
        "RESV_PROMOTE_SHADOW_FACTOR=4",
        "RESV_PROMOTE_SHADOW_CATCHUP_S=30", "RESV_PROMOTE_SHADOW_GAIN_MS=250", "RESV_PROMOTE_SHADOW_PEAKS=4",
        "RESV_STARTUP_WINDOW_S=10", "RESV_STARTUP_RECOVERY_S=3", "RESV_STARTUP_ADAPTIVE_S=20",
        "RESV_STARTUP_IDLE_MS=1500", "RESV_STARTUP_RATE_PCT=50",
        "RESV_STARTUP_WEAK_MS=3500", "RESV_STARTUP_WEAK_RESERVE_MS=250", "RESV_STARTUP_WEAK_LOSS_MS=750",
        "RESV_STARTUP_WEAK_GAIN_MS=100", "RESV_STARTUP_WEAK_POLLS=2", "RESV_HANDOFF_PTS_MS=2000",
        "RESV_HANDOFF_WAIT_MS=250", "RESV_HANDOFF_REORDER_MS=100",
        "RESV_DRAIN_STEP_MS=120", "RESV_DRAIN_RESERVE_S=10", "RESV_RECOVERY_SHADOW_S=4",
        "RESV_RECOVERY_SHADOW_FLOOR_S=10", *expected,
    ]
    assert run(plugin, "generate_profile", automatic_failover=False)["status"] == "ok"
    assert box.profiles == [profile]
    assert profile.command == "/usr/bin/env"
    assert shlex.split(profile.parameters) == expected


@pytest.mark.parametrize("audio", [True, False])
@pytest.mark.parametrize("video", [True, False])
def test_audio_and_video_switches_are_independent(box, audio, video):
    plugin = box.load()
    fields = {f["id"]: f for f in plugin.fields}
    for name in ("detect_silence", "detect_video"):
        assert fields[name]["type"] == "boolean" and fields[name]["default"] is True
    key = box.dir / "dispatcharr.key"
    key.write_text("test-value")
    key.chmod(0o600)
    run(plugin, "generate_profile", automatic_failover=True, detect_silence=audio, detect_video=video,
        silence_s=30, black_s=7, frozen_s=15)
    args = shlex.split(box.profiles[0].parameters)
    assert f"RESV_SILENCE_S={30 if audio else 0}" in args
    assert f"RESV_BLACK_S={7 if video else 0}" in args
    assert f"RESV_FROZEN_S={15 if video else 0}" in args
    assert "RESV_PROMOTE_HEIGHT=540" in args
    with pytest.raises(RuntimeError, match="switches"):
        run(plugin, "generate_profile", automatic_failover=True, detect_video="false")
    with pytest.raises(RuntimeError, match="positive black or frozen"):
        run(plugin, "generate_profile", automatic_failover=True, detect_video=True, black_s=0, frozen_s=0)
    assert args == shlex.split(box.profiles[0].parameters)


def test_promotion_limits_allow_zero(box):
    plugin = box.load()
    fields = {f["id"]: f for f in plugin.fields}
    assert fields["promote_deficit_ms"]["default"] == 500
    assert fields["promote_trend_ms"]["default"] == 300
    key = box.dir / "dispatcharr.key"
    key.write_text("test-value")
    key.chmod(0o600)
    run(plugin, "generate_profile", automatic_failover=True, promote_deficit_ms=0, promote_trend_ms=0,
        promote_reserve_s=0, startup_adaptive_s=0, promote_stable_deficit_ms=0, promote_shadow_s=0, promote_shadow_catchup_s=0)
    args = shlex.split(box.profiles[0].parameters)
    assert "RESV_PROMOTE_STABLE_DEFICIT_MS=0" in args
    assert "RESV_PROMOTE_SHADOW_S=0" in args and "RESV_PROMOTE_SHADOW_CATCHUP_S=0" in args
    assert "RESV_PROMOTE_RESERVE_S=0" in args and "RESV_STARTUP_ADAPTIVE_S=0" in args
    assert "RESV_PROMOTE_DEFICIT_MS=0" in args and "RESV_PROMOTE_TREND_MS=0" in args


def test_content_profile_settings(box):
    plugin = box.load()
    key = box.dir / "dispatcharr.key"
    key.write_text("test-value")
    key.chmod(0o600)
    settings = dict(silence_s=31, black_s="0", frozen_s=35, quiet_db=67, promote_height=720, promote_s=45,
                    promote_refills=7, promote_gap_s=9, promote_recovery_ms="800", promote_deficit_ms=250,
                    promote_trend_ms="225", promote_declines=3, promote_reserve_s=12,
                    promote_stable_deficit_ms=775, promote_stable_reserve_s=18, promote_stable_floor_s="9",
                    promote_stable_window_s=75, promote_stable_recent_ms=200, promote_stable_trend_ms=12,
                    promote_stable_min_s=34, promote_stable_max_s=52,
                    promote_shadow_s="900", promote_shadow_min_ms=8, promote_shadow_max_ms=60, promote_shadow_factor=3,
                    promote_shadow_catchup_s="45", promote_shadow_gain_ms=350, promote_shadow_peaks=6,
                    startup_window_s="15", startup_recovery_s=2, startup_adaptive_s=25,
                    startup_idle_ms="1100", startup_rate_pct=65,
                    startup_weak_ms="4200", startup_weak_loss_ms=850, startup_weak_reserve_ms=180,
                    startup_weak_gain_ms=125, startup_weak_polls=3, handoff_pts_ms=1800, handoff_wait_ms=200, handoff_reorder_ms=85,
                    drain_step_ms="180", drain_reserve_s=11, recovery_shadow_s=5, recovery_shadow_floor_s=12)
    assert settings.keys() <= {f["id"] for f in plugin.fields if f["type"] == "number"}
    run(plugin, "generate_profile", automatic_failover=True, **settings)
    old = box.profiles[0].parameters
    for field, value in settings.items():
        assert f"RESV_{field.upper()}={value} " in old
    for field, value in (("silence_s", 0), ("black_s", None), ("black_s", -1), ("quiet_db", False),
                         ("promote_height", "540 RESV_TARGET_S=1"), ("frozen_s", 2.5), ("promote_s", 4),
                         ("promote_refills", 0), ("promote_gap_s", 31), ("promote_recovery_ms", 3001),
                         ("promote_deficit_ms", -1), ("promote_deficit_ms", 3001), ("promote_declines", False),
                         ("promote_trend_ms", -1), ("promote_trend_ms", 30001), ("promote_trend_ms", 0.5),
                         ("promote_reserve_s", -1), ("promote_reserve_s", 121),
                         ("promote_stable_deficit_ms", 3001), ("promote_stable_trend_ms", -1),
                         ("promote_stable_window_s", 0), ("promote_stable_recent_ms", .5),
                         ("promote_stable_min_s", False), ("promote_stable_max_s", 601),
                         ("promote_stable_reserve_s", 0), ("promote_stable_floor_s", 121),
                         ("promote_shadow_s", 1801), ("promote_shadow_s", -1),
                         ("promote_shadow_min_ms", -1), ("promote_shadow_max_ms", 30001),
                         ("promote_shadow_factor", True), ("promote_shadow_factor", 21),
                         ("promote_shadow_catchup_s", -1), ("promote_shadow_catchup_s", 601),
                         ("promote_shadow_gain_ms", 0), ("promote_shadow_gain_ms", 30001),
                         ("promote_shadow_peaks", False), ("promote_shadow_peaks", 61),
                         ("startup_adaptive_s", 31), ("startup_adaptive_s", -1),
                         ("startup_idle_ms", 99), ("startup_idle_ms", 3001),
                         ("startup_rate_pct", 0), ("startup_rate_pct", 101),
                         ("startup_weak_ms", 10001), ("startup_weak_loss_ms", 99),
                         ("startup_weak_reserve_ms", 1001), ("startup_weak_gain_ms", 9),
                         ("startup_weak_polls", 1), ("handoff_reorder_ms", 251), ("handoff_pts_ms", -1), ("handoff_wait_ms", 501),
                         ("drain_step_ms", -1), ("drain_step_ms", 2001), ("drain_reserve_s", 0), ("drain_reserve_s", 31),
                         ("recovery_shadow_s", 9), ("recovery_shadow_s", -1), ("recovery_shadow_floor_s", 0),
                         ("recovery_shadow_floor_s", 61), ("startup_window_s", 31), ("startup_recovery_s", 5), ("startup_recovery_s", -1)):
        with pytest.raises(RuntimeError, match="whole number"):
            run(plugin, "generate_profile", automatic_failover=True, **{field: value})
        assert box.profiles[0].parameters == old
    for setting in ({"handoff_pts_ms": 249}, {"startup_weak_ms": 1999}):
        with pytest.raises(RuntimeError, match="at least"):
            run(plugin, "generate_profile", automatic_failover=True, **setting)
        assert box.profiles[0].parameters == old
    with pytest.raises(RuntimeError, match="minimum loss"):
        run(plugin, "generate_profile", automatic_failover=True, promote_shadow_min_ms=61, promote_shadow_max_ms=60)
    with pytest.raises(RuntimeError, match="at least 5"):
        run(plugin, "generate_profile", automatic_failover=True, promote_shadow_s=4)
    assert box.profiles[0].parameters == old
    with pytest.raises(RuntimeError, match="Minimum time"):
        run(plugin, "generate_profile", automatic_failover=True, promote_stable_min_s=61, promote_stable_max_s=60)
    assert box.profiles[0].parameters == old
    with pytest.raises(RuntimeError, match="refill tolerance"):
        run(plugin, "generate_profile", automatic_failover=True, promote_recovery_ms=100, promote_deficit_ms=200)
    assert box.profiles[0].parameters == old


@pytest.mark.parametrize("window, recovery", [(0, 3), (10, 0), (30, 4)])
def test_startup_protection_settings_preserve_tune_wait(box, window, recovery):
    plugin = box.load()
    key = box.dir / "dispatcharr.key"
    key.write_text("test-value")
    key.chmod(0o600)
    fields = {f["id"]: f for f in plugin.fields}
    assert fields["startup_window_s"]["default"] == 10
    assert fields["startup_recovery_s"]["default"] == 3
    run(plugin, "generate_profile", automatic_failover=True, startup_window_s=window, startup_recovery_s=recovery)
    profile, = box.profiles
    args = shlex.split(profile.parameters)
    assert "RESV_RESERVE_WAIT_S=0" in args
    assert f"RESV_STARTUP_WINDOW_S={window}" in args
    assert f"RESV_STARTUP_RECOVERY_S={recovery}" in args


@pytest.mark.parametrize("failover", [True, False])
def test_buffer_target_default_and_regeneration(box, failover):
    plugin = box.load()
    field, = (f for f in plugin.fields if f["id"] == "target_s")
    assert field["type"] == "number" and field["default"] == 60
    key = box.dir / "dispatcharr.key"
    key.write_text("test-value")
    key.chmod(0o600)
    settings = dict(automatic_failover=failover, reserve_wait_s="1.5")
    run(plugin, "generate_profile", **settings)
    profile, = box.profiles
    default = profile.parameters
    assert default.count("RESV_TARGET_S=") == 1 and "RESV_TARGET_S=60 " in default
    for value in [30, "45", 90.0, 60]:
        result = run(plugin, "generate_profile", target_s=value, **settings)
        assert profile.parameters == default.replace("RESV_TARGET_S=60 ", f"RESV_TARGET_S={int(value)} ")
        assert f"Buffer target is {int(value)}s" in result["message"]
        assert box.profiles == [profile]


@pytest.mark.parametrize("value", [None, True, False, "", 0, -1, 1.5, "NaN", "inf", "60s",
                                  "30 RESV_FLOOR=0.5", [], {}])
def test_invalid_buffer_target_preserves_existing_profile(box, value):
    plugin = box.load()
    run(plugin, "generate_profile", target_s=30)
    profile, = box.profiles
    original = profile.parameters
    with pytest.raises(RuntimeError, match="Buffer target"):
        run(plugin, "generate_profile", target_s=value)
    assert profile.parameters == original


def test_extra_startup_wait_regenerates_only_the_requested_option(box):
    plugin = box.load()
    field, = (f for f in plugin.fields if f["id"] == "reserve_wait_s")
    assert field["type"] == "select" and field["default"] == "0"
    values = [o["value"] for o in field["options"]]
    assert values == ["0", "0.5", "1", "1.5", "2"]
    key = box.dir / "dispatcharr.key"
    key.write_text("test-value")
    key.chmod(0o600)
    run(plugin, "generate_profile", automatic_failover=True)
    profile, = box.profiles
    default = profile.parameters
    assert "RESV_RESERVE_WAIT_S=0 " in default
    for value in [*values, 0, 1.5, 2.0, 0.0]:
        result = run(plugin, "generate_profile", automatic_failover=True, reserve_wait_s=value)
        expected = f"RESV_RESERVE_WAIT_S={float(value):g} "
        assert profile.parameters == default.replace("RESV_RESERVE_WAIT_S=0 ", expected)
        assert box.profiles == [profile]
        if float(value) == 0:
            assert "startup wait is off" in result["message"]
    run(plugin, "generate_profile", automatic_failover=False, reserve_wait_s="1")
    assert "RESV_RESERVE_WAIT_S=" not in profile.parameters


@pytest.mark.parametrize("value", [None, False, "", "0 RESV_TARGET_S=1", "x", "-1", 0.3, 2.1, [], {}])
def test_invalid_startup_wait_preserves_existing_profile(box, value):
    plugin = box.load()
    run(plugin, "generate_profile")
    profile, = box.profiles
    original = profile.parameters
    with pytest.raises(RuntimeError, match="Extra startup wait"):
        run(plugin, "generate_profile", automatic_failover=True, reserve_wait_s=value)
    assert profile.parameters == original


@pytest.mark.parametrize("command,parameters", [
    ("/data/reservoarr/reservoarr.py", "{streamUrl} {userAgent}"),
    ("/usr/bin/env", "RESV_TARGET_S=30 /data/reservoarr/reservoarr.py {streamUrl} {userAgent}"),
])
def test_never_regenerate_over_stock_profile(box, command, parameters):
    plugin = box.load()
    stock = FakeProfile(name="reservoarr", command=command, parameters=parameters)
    box.profiles.append(stock)
    with pytest.raises(RuntimeError, match="different installation"):
        run(plugin, "generate_profile", profile_name="Reservoarr")
    run(plugin, "generate_profile")
    assert (stock.command, stock.parameters) == (command, parameters)
    assert [p.name for p in box.profiles] == ["reservoarr", "Reservoarr Failover"]


def test_regenerate_quoted_profile_and_reject_malformed_parameters(box):
    plugin = box.load()
    run(plugin, "generate_profile")
    profile = box.profiles[0]
    profile.parameters = f'"{box.script}" {{streamUrl}} {{userAgent}}'
    assert run(plugin, "generate_profile")["status"] == "ok"
    profile.parameters = '"unclosed'
    with pytest.raises(RuntimeError, match="quoting"):
        run(plugin, "generate_profile")
    assert profile.parameters == '"unclosed'


def test_generate_and_reinstall_when_all_is_well(box):
    plugin = box.load()
    result = run(plugin, "generate_profile")
    assert result["status"] == "ok"
    assert "could not be installed" not in result["message"]
    assert [(p.name, p.command) for p in box.profiles] == [("Reservoarr Failover", "/usr/bin/env")]
    assert "RESV_FAILOVER=" not in box.profiles[0].parameters
    assert str(box.script) in box.profiles[0].parameters
    box.script.write_bytes(OLD)
    assert run(plugin, "reinstall")["status"] == "ok"
    box.assert_current(plugin)


@not_root
def test_actions_with_nothing_installed(box):
    box.dir.mkdir(mode=0o555)
    plugin = box.load()
    for action in ("generate_profile", "reinstall"):
        with pytest.raises(RuntimeError) as e:
            run(plugin, action)
        assert "Permission denied" in str(e.value)
        assert "Then reload the plugin." in str(e.value)
    assert box.profiles == []


@not_root
def test_actions_with_an_older_script_in_place(box):
    box.old_install(script_mode=0o555, dir_mode=0o555)
    plugin = box.load()
    result = run(plugin, "generate_profile")
    assert result["status"] == "ok"
    assert "6.9.0" in result["message"]
    assert f"{plugin.version} could not be installed" in result["message"]
    assert len(box.profiles) == 1
    with pytest.raises(RuntimeError, match="Permission denied"):
        run(plugin, "reinstall")


@not_root
def test_generate_works_once_the_permissions_are_fixed(box):
    box.dir.mkdir(mode=0o555)
    plugin = box.load()
    box.dir.chmod(0o755)
    assert run(plugin, "generate_profile")["status"] == "ok"
    assert box.script.read_bytes() == SCRIPT


def test_script_without_exec_bit_gets_it_back(box):
    """A profile that points at it would fail on every channel."""
    plugin = box.load()
    box.script.chmod(0o644)
    assert run(plugin, "generate_profile")["status"] == "ok"
    assert os.access(box.script, os.X_OK)


def test_every_error_is_raised(box):
    """Dispatcharr 0.25.0 shows a returned error as a green notification."""
    plugin = box.load()
    with pytest.raises(RuntimeError, match="Profile name must be"):
        run(plugin, "generate_profile", profile_name="no/slashes")
    with pytest.raises(RuntimeError, match="Unknown action"):
        run(plugin, "nope")
    run(plugin, "generate_profile")
    box.profiles[0].locked = True
    with pytest.raises(RuntimeError, match="locked"):
        run(plugin, "generate_profile")


# ---- the advice -----------------------------------------------------------

@not_root
def test_advice_when_the_folder_belongs_to_someone_else(box, caplog):
    box.dir.mkdir(mode=0o555)
    st = box.dir.stat()
    uid, gid = box.run_as_another_user()
    text = problem(box.load())
    assert "[Errno 13] Permission denied" in text
    assert f"runs as {uid}:{gid}" in text
    assert f"{box.dir} belongs to {st.st_uid}:{st.st_gid}" in text
    assert f"'docker exec -u root <container> chown -R {uid}:{gid} {box.dir}'" in text
    assert "ACL" in text                              # chown is not the only way out
    assert "Then reload the plugin." in text
    assert "no channel can use reservoarr" in text
    assert [r.levelname for r in caplog.records if text in r.getMessage()] == ["ERROR"]


@not_root
def test_advice_when_only_the_script_belongs_to_someone_else(box, monkeypatch):
    box.old_install(script_mode=0o555, dir_mode=0o555)
    real_stat = os.stat

    def roots_script(path, *a, **k):
        st = real_stat(path, *a, **k)
        return os.stat_result(st[:4] + (0, 0) + st[6:]) if path == str(box.script) else st
    monkeypatch.setattr(os, "stat", roots_script)
    text = problem(box.load())
    assert f"{box.script} belongs to 0:0" in text
    assert f"chown -R {os.getuid()}:{os.getgid()} {box.dir}'" in text


@not_root
def test_advice_when_it_is_already_ours(box):
    box.old_install(script_mode=0o555, dir_mode=0o555)
    text = problem(box.load())
    assert "[Errno 13] Permission denied" in text
    assert "docker exec" not in text
    assert "ACL" in text
    assert f"allow user {os.getuid()} to modify and execute files in {box.dir}" in text
    assert "Then reload the plugin." in text
    assert "keep running on the installed version, 6.9.0" in text


@not_root
def test_advice_when_the_folder_cannot_be_created(box, tmp_path):
    uid, gid = box.run_as_another_user()
    tmp_path.chmod(0o555)
    try:
        text = problem(box.load())
    finally:
        tmp_path.chmod(0o755)
    assert f"'docker exec -u root <container> install -d -o {uid} -g {gid} {box.dir}'" in text
    assert "chown" not in text
    assert "Then reload the plugin." in text


def test_advice_on_other_errors_is_the_error(box):
    with disk_full_after(len(SCRIPT) // 2):
        text = problem(box.load())
    assert os.strerror(errno.EFBIG) in text
    assert "docker exec" not in text
    assert "ACL" not in text
    assert "Then reload the plugin." in text


@not_root
def test_advice_when_the_packaged_script_is_unreadable(box, tmp_path):
    """A PermissionError, but not about /data/reservoarr."""
    box.cls.src_script = tmp_path / "packaged.py"
    box.cls.src_script.write_bytes(SCRIPT)
    box.cls.src_script.chmod(0)
    text = problem(box.load())
    assert "packaged.py" in text
    assert "docker exec" not in text
    assert "ACL" not in text


@not_root
def test_advice_without_a_known_installed_version(box):
    box.old_install(None, script_mode=0o555, dir_mode=0o555)
    assert "keep running on the installed version." in problem(box.load())
