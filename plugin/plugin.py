"""reservoarr Dispatcharr plugin.

Installs `reservoarr.py` into /data/reservoarr_failover/ on first load (and on upgrades),
then exposes a "Generate Stream Profile" action that creates a StreamProfile
row pointing at it. The script itself is stdlib-only Python and reads tuning
from environment variables. Automatic failover is a separate opt-in profile
setting. Container environment variables do not reach the script
(Dispatcharr starts its workers through `su -`); they go in a stream profile
with command `/usr/bin/env`.
See https://github.com/Roboatlas21/reservoarr/blob/feat/dispatcharr-automatic-failover/docs/TUNABLES.md.

If the script can't be installed the plugin still loads: an exception from
Plugin() leaves the user with "This plugin has no configurable settings" and the
reason only in the container log. What is wrong and how to fix it goes first on
the plugin page instead.
"""
from __future__ import annotations

import contextlib
import errno
import logging
import os
import re
import secrets
import shlex
import stat
from pathlib import Path

from core.models import StreamProfile

logger = logging.getLogger(__name__)


class Plugin:
    name = "Reservoarr Failover"
    version = "6.25.0"
    description = "Roboatlas21 fork. Automatic failover with one active feed per channel, a configurable buffer target, 12s dry exit, stereo AAC and audio gap filling."
    author = "brko7"
    help_url = "https://github.com/Roboatlas21/reservoarr/blob/feat/dispatcharr-automatic-failover/docs/FAILOVER.md"

    dst_dir = "/data/reservoarr_failover"
    dst_script = dst_dir + "/reservoarr.py"

    plugin_dir = Path(__file__).resolve().parent
    src_script = plugin_dir / "reservoarr.py"
    target_default = 60
    reserve_wait_default = "0"
    failover_options = (
        ("silence_s", "Silence alone (seconds)", 20, range(1, 601),
         "Only used with audio detection on and video detection off. Choose 1 to 600 seconds."),
        ("black_s", "Black picture (seconds)", 10, range(601),
         "Seconds of black keyframes. Also requires silence when audio detection is on. Zero disables this check."),
        ("frozen_s", "Frozen picture (seconds)", 20, range(601),
         "Seconds of still keyframes. Also requires silence when audio detection is on. Zero disables this check."),
        ("quiet_db", "Silence threshold (dB below full scale)", 55, range(1, 101),
         "55 means audio peaks at or below -55 dBFS count as silence. Higher numbers require quieter audio."),
        ("promote_height", "Minimum height for promotion (pixels)", 540, range(4321),
         "Lower or unknown resolutions can play as backups. Zero disables the height requirement."),
        ("promote_s", "Promotion observation (seconds)", 30, range(5, 601),
         "Watch a replacement for 5 to 600 seconds before saving its priority. Playback continues during this time."),
        ("promote_refills", "Minimum refills for promotion", 4, range(1, 61),
         "Require 1 to 60 separate recoveries. Steady feeds count at most once per second."),
        ("promote_gap_s", "Maximum gap between recoveries (seconds)", 8, range(1, 31),
         "Restart if the video or transport clock stops advancing for longer than this. Choose 1 to 30 seconds."),
        ("promote_reserve_s", "Reserve to preserve promotion observation (seconds)", 10, range(121),
         "When a refill is late, preserve history if both clocks advance and this much video remains. "
         "Choose 1 to 120 seconds. Zero always restarts observation on a late refill."),
        ("promote_recovery_ms", "Refill tolerance (milliseconds)", 2000, range(3001),
         "Count a refill when the feed is this close to its best delivery level. Choose 0 to 3000 ms."),
        ("promote_deficit_ms", "Maximum deficit at promotion (milliseconds)", 500, range(3001),
         "Normal promotion limit. The stable reserve exception below can allow a larger deficit."),
        ("promote_trend_ms", "Maximum reserve drop per 30 seconds (milliseconds)", 300, range(30001),
         "Fit a trend to usable reserve peaks over the promotion observation window. "
         "Choose 0 to 30000 ms. Zero requires a flat or growing reserve."),
        ("promote_declines", "Consecutive falling peaks blocking promotion", 4, range(1, 31),
         "Hold promotion after 1 to 30 successively lower refill peaks."),
        ("promote_stable_deficit_ms", "Stable reserve deficit limit (milliseconds)", 1500, range(0, 3001),
         "Allow a larger deficit after two stable refills. Capped at the refill tolerance. Zero or a value at or below the normal limit disables the exception."),
        ("promote_stable_reserve_s", "Stable refill reserve (seconds)", 15, range(1, 121),
         "Require at least this much usable video at both qualifying refills."),
        ("promote_stable_floor_s", "Minimum recent reserve (seconds)", 10, range(1, 121),
         "Every input sample in the recent window must have at least this much usable video."),
        ("promote_stable_window_s", "Recent delivery window (seconds)", 60, range(1, 601),
         "Use this much history for the recent reserve minimum and the recent delivery peak."),
        ("promote_stable_recent_ms", "Maximum deficit from recent peak (milliseconds)", 250, range(0, 3001),
         "At both refills, compare delivery with its best level in the recent window. Zero requires reaching that peak."),
        ("promote_stable_trend_ms", "Stable reserve loss per 30 seconds (milliseconds)", 10, range(0, 30001),
         "Use this stricter limit on estimated reserve loss for the exception. The normal trend limit also applies."),
        ("promote_stable_min_s", "Minimum time between stable refills (seconds)", 30, range(1, 601),
         "Start counting only after the promotion observation period has passed."),
        ("promote_stable_max_s", "Maximum time between stable refills (seconds)", 60, range(1, 601),
         "Discard older evidence. The next eligible refill can start a new pair."),
        ("promote_shadow_s", "Log-only reserve history (seconds)", 600, range(1801),
         "Compare a second reserve trend at promotion without changing source order or wait time. "
         "Keep up to 1800 seconds of completed peaks. Zero turns off the comparison."),
        ("promote_shadow_min_ms", "Log-only minimum loss allowance (ms per 30 seconds)", 10, range(30001),
         "Lower bound on the allowance for variation in burst timing. Applies only to the comparison."),
        ("promote_shadow_max_ms", "Log-only maximum loss allowance (ms per 30 seconds)", 50, range(30001),
         "Cap both the allowance for burst timing and the estimated loss at qualifying refills in the comparison."),
        ("promote_shadow_factor", "Log-only burst tolerance multiplier", 4, range(21),
         "Multiply the estimated slope error by this number, from 0 to 20. Zero uses the minimum allowance."),
        ("promote_shadow_catchup_s", "Log-only recovery delay (seconds)", 30, range(601),
         "Wait this long after the first eligible refill before checking for a complete recovery. "
         "Zero disables the recovery exception. This never delays actual promotion."),
        ("promote_shadow_gain_ms", "Log-only reserve recovery (milliseconds)", 250, range(1, 30001),
         "Minimum gain between the previous two minutes and the latest two minutes. Both minutes must hold or improve."),
        ("promote_shadow_peaks", "Log-only recovery peaks per minute", 4, range(1, 61),
         "Require this many completed input peaks in each of the last five minutes at both readings. "
         "Recovery needs at least 300 seconds of log-only history."),
        ("startup_window_s", "Initial startup protection window (seconds)", 10, range(31),
         "Allow a slow first burst to recover during the first 0 to 30 seconds of a tune. "
         "Only a slowdown deferred in this window can get extra time. Zero disables startup protection."),
        ("startup_recovery_s", "Startup recovery allowance (seconds)", 3, range(5),
         "Allow 0 to 4 seconds once for a confirmed slowdown while video is playing. "
         "This adds no tune delay. Zero disables startup protection."),
        ("startup_adaptive_s", "Adaptive startup limit from tune (seconds)", 20, range(31),
         "Require recent catch-up or usable reserve growth, moving media and active output. "
         "Absolute limit from the start of the tune, up to 30 seconds. Zero disables the extension."),
        ("startup_idle_ms", "Maximum output or media idle time during extension (milliseconds)", 1500, range(100, 3001),
         "End the extension after this much time without output or advancing media. Choose 100 to 3000 ms."),
        ("startup_rate_pct", "Minimum media rate during extension (percent)", 50, range(1, 101),
         "Require video and transport clocks to advance at 1 to 100 percent of real time over roughly three seconds."),
        ("startup_weak_ms", "Weak startup observation (milliseconds)", 3500, range(0, 10001),
         "Count sustained slow delivery during connection. Zero disables this early switch. Use 2,000 to 10,000 ms when enabled."),
        ("startup_weak_reserve_ms", "Maximum usable reserve for a weak start (milliseconds)", 250, range(0, 1001),
         "Keep normal startup protection if usable reserve exceeds this level."),
        ("startup_weak_loss_ms", "Minimum increase in startup shortfall (milliseconds)", 750, range(100, 5001),
         "Require this much additional delivery shortfall across the observation period."),
        ("startup_weak_gain_ms", "Startup catch-up that resets the observation (milliseconds)", 100, range(10, 1001),
         "Restart the weak-start observation if the feed catches up by this much."),
        ("startup_weak_polls", "Minimum slow polls while connecting", 2, range(2, 11),
         "Require matching provider shortfalls while Dispatcharr is connecting. Switching still requires an active viewer and confirmation."),
        ("handoff_pts_ms", "Maximum video timestamp skew at handoff (milliseconds)", 2000, range(0, 30001),
         "Limit the gap between presentation and decode timestamps on a replacement keyframe. Zero disables both clock alignment and keyframe repair. Use at least 250 ms when enabled."),
        ("handoff_wait_ms", "Handoff timestamp confirmation limit (milliseconds)", 250, range(25, 501),
         "Only a suspect replacement keyframe can wait for two following frames. Pass it through unchanged if confirmation takes too long."),
        ("handoff_reorder_ms", "Maximum picture reordering at cutover (milliseconds)", 100, range(0, 251),
         "Finish pictures scheduled before a reference frame within the existing switch deadline. Zero disables this check."),
        ("drain_step_ms", "Persistent drain per ten seconds (milliseconds)", 120, range(2001),
         "Require both delivery and peak reserve to lose at least this much on three consecutive comparisons. Zero disables this check."),
        ("drain_reserve_s", "Persistent drain reserve threshold (seconds)", 10, range(1, 31),
         "Consider a sustained drain at or below this reserve. Allow extra time for a slow measured handoff."),
        ("recovery_shadow_s", "Log-only recovery window (seconds)", 4, range(9),
         "Record whether the current reserve could cover this wait at a confirmed switch. Never delays playback or switching. Zero disables logging."),
        ("recovery_shadow_floor_s", "Log-only reserve after waiting (seconds)", 10, range(1, 61),
         "Protect at least this much reserve when evaluating a possible wait. A slow handoff raises the required reserve. "
         "Save and run Generate Stream Profile to apply these settings."),
    )
    reserve_wait_options = {"0": "Off (0 seconds)", "0.5": "0.5 seconds", "1": "1 second",
                            "1.5": "1.5 seconds", "2": "2 seconds"}

    @staticmethod
    def _parse_version(s):
        if not s:
            return None
        try:
            return tuple(int(x) for x in s.strip().lstrip("v").split("."))
        except (ValueError, AttributeError):
            return None

    def __init__(self):
        install_problem = self._ensure_installed()
        if install_problem:
            logger.error("reservoarr.py %s could not be installed. %s", self.version, install_problem)

        self.fields = [
            {
                "id": "profile_name",
                "label": "Profile Name *",
                "type": "string",
                "default": "Reservoarr Failover",
                "description": "Name shown in Dispatcharr's Stream Profile picker.",
            },
            {
                "id": "set_as_default",
                "label": "Set as default Stream Profile",
                "type": "boolean",
                "default": False,
                "description": "Make this the instance-wide default after creation. "
                               "Leave off to set it manually per-channel.",
            },
            {
                "id": "automatic_failover",
                "label": "Automatic stream failover (experimental)",
                "type": "boolean",
                "default": False,
                "description": "Detect slow provider feeds while buffered video plays, use Dispatcharr's "
                               "analysis as a fallback and put a verified backup first for the next tune. "
                               "Requires a private Dispatcharr admin API key file at "
                               "/data/reservoarr_failover/dispatcharr.key. See docs/FAILOVER.md.",
            },
            {
                "id": "target_s",
                "label": "Buffer target (seconds)",
                "type": "number",
                "default": self.target_default,
                "description": "Enter a positive whole number of seconds to keep in reserve when the provider "
                               "sends enough video. A larger reserve can increase live delay and memory use. "
                               "Playback starts without waiting for the target. Save and run Generate Stream Profile.",
            },
            {
                "id": "reserve_wait_s",
                "label": "Extra startup wait (seconds)",
                "type": "select",
                "default": self.reserve_wait_default,
                "options": [{"value": value, "label": label}
                            for value, label in self.reserve_wait_options.items()],
                "description": "With automatic failover enabled, allow this much extra time to build the "
                               "reserve on a fresh tune. Off keeps the normal prefill and your buffer target. "
                               "Run Generate Stream Profile to apply changes.",
            },
            {
                "id": "detect_silence",
                "label": "Detect silent audio",
                "type": "boolean",
                "default": True,
                "description": "Check incoming audio. With both switches on, silence must overlap a black or frozen "
                               "picture. With only audio on, prolonged silence triggers failover.",
            },
            {
                "id": "detect_video",
                "label": "Detect black or frozen pictures",
                "type": "boolean",
                "default": True,
                "description": "Decode incoming keyframes. Turn off to save CPU. With only video on, black or "
                               "frozen pictures trigger failover even when audio is playing.",
            },
            *[{"id": key, "label": label, "type": "number", "default": default, "description": description}
              for key, label, default, _, description in self.failover_options],
            {
                "id": "next_steps",
                "label": "After you click Generate",
                "type": "info",
                "description": "1) A Stream Profile named 'Reservoarr Failover' appears in Settings → "
                               "Stream Profiles. 2) If you ticked 'Set as default' "
                               "above, every channel uses it automatically; otherwise assign "
                               "it per-channel under Channels → Edit. 3) Tune a channel in "
                               "your client and check /data/reservoarr_failover/logs/delaybuf.log for "
                               "the initial fill and current reserve. The amount of video available "
                               "depends on how quickly the provider delivers it. "
                               "Full walkthrough + troubleshooting at the GitHub link below.",
            },
            {
                "id": "tuning_note",
                "label": "Tuning",
                "type": "info",
                "description": "This build uses a 12s dry exit and stereo AAC with gap filling. "
                               "To tune a channel, copy the generated command and all parameters "
                               "to a separate profile. Change only the values you need. For example, "
                               "add RESV_AUDIO_LANG=fra before the script path. "
                               "Variables set on the Dispatcharr container are NOT seen by the "
                               "script. Generate Stream Profile resets any profile of its name, so don't "
                               "edit that one. Full reference at the GitHub link.",
            },
        ]

        if install_problem:
            self.fields.insert(0, {
                "id": "install_problem",
                "label": f"Problem: reservoarr.py {self.version} could not be installed",
                "type": "info",
                "description": install_problem,
            })

        self.actions = [
            {
                "id": "generate_profile",
                "label": "Generate Stream Profile",
                "button_label": "Generate Stream Profile",
                "button_color": "green",
                "description": "Create the Reservoarr Failover Stream Profile (or update it if it exists).",
                "confirm": {
                    "required": True,
                    "title": "Create Reservoarr Failover Stream Profile?",
                    "message": "Refresh Dispatcharr in your browser after this completes for "
                               "the new profile to appear in the picker.",
                },
            },
            {
                "id": "reinstall",
                "label": "Reinstall script",
                "button_label": "Reinstall reservoarr.py",
                "button_color": "blue",
                "description": "Re-copy reservoarr.py into /data/reservoarr_failover/ (useful after a "
                               "plugin update if the install step was skipped).",
            },
        ]

    def _read_installed_version(self):
        """Read the version stamped by the most recent _install() into
        <dst_dir>/.installed_version. None if missing or unparseable — the
        upgrade gate in _ensure_installed() treats that as "unknown: reinstall".
        (_install() is an idempotent copy, so reinstalling is always safe.
        Treating unknown as "no upgrade" wedged the auto-update path forever
        whenever the sentinel write had failed while the script existed —
        the sentinel write is suppress(OSError)-wrapped in _install().)"""
        sentinel = Path(self.dst_dir) / ".installed_version"
        try:
            return self._parse_version(sentinel.read_text().strip())
        except (OSError, UnicodeDecodeError):
            return None

    def _ensure_installed(self):
        """Install the script if it is missing, not executable or older than this
        plugin. Returns None, or what went wrong and how to fix it. Only OSError:
        a bug in here should still be loud."""
        try:
            packaged = self._parse_version(self.version)
            local = self._read_installed_version()
            if not self._script_usable() or (packaged is not None and (local is None or packaged > local)):
                self._install()
        except OSError as e:
            return self._install_advice(e)
        return None

    def _script_usable(self):
        return os.path.isfile(self.dst_script) and os.access(self.dst_script, os.X_OK)

    def _install(self):
        """Put the packaged script at dst_script, executable. Never depends on
        chmod: Linux allows it to the owner only, and some storage (ZFS with
        aclmode=restricted, network shares) to nobody."""
        code = Path(self.src_script).read_bytes()
        os.makedirs(self.dst_dir, exist_ok=True)
        try:
            self._swap_script(code)
        except OSError as e:
            # The folder allows no new file, the script can't be replaced (EBUSY: it
            # is a bind mount), or new files can't be executable here. The script
            # that is there may still be writable. Not for a full disk: writing in
            # place empties the old script first.
            if (e.errno not in (errno.EACCES, errno.EPERM, errno.EBUSY, errno.EROFS, errno.EXDEV)
                    or not os.access(self.dst_script, os.W_OK)):
                raise
            self._overwrite_script(code)
        with contextlib.suppress(OSError):
            (Path(self.dst_dir) / ".installed_version").write_text(self.version + "\n")

    def _swap_script(self, code):
        """Write a new file next to the script and rename it over. A channel that
        starts meanwhile gets the old script or the new one, and a copy that fails
        halfway costs nothing. The name is random because every Dispatcharr worker
        loads the plugin, possibly at the same time."""
        tmp = f"{self.dst_script}.{secrets.token_hex(4)}.tmp"
        try:
            # Created as 0755, so that it normally needs no chmod. Readable by every
            # user on purpose, see _make_executable().
            with open(tmp, "xb", opener=lambda path, flags: os.open(path, flags, 0o755)) as f:
                f.write(code)
            self._make_executable(tmp)
            os.replace(tmp, self.dst_script)
        finally:
            with contextlib.suppress(OSError):
                os.unlink(tmp)

    def _overwrite_script(self, code):
        script = Path(self.dst_script)
        old = script.read_bytes()
        if old != code:     # where the stamp can't be written this runs on every load
            try:
                script.write_bytes(code)
            except OSError:
                with contextlib.suppress(OSError):
                    script.write_bytes(old)
                raise
        self._make_executable(self.dst_script)

    @staticmethod
    def _make_executable(path):
        # Readable and executable by every user on purpose, writable only by the
        # owner. The script is public code with no secrets in it, and after a PUID
        # change the new user must still be able to run it, or every channel stops.
        with contextlib.suppress(OSError):
            os.chmod(path, 0o755)
        if not os.access(path, os.X_OK):
            raise PermissionError(errno.EACCES, "The file can't be made executable", path)

    def _install_advice(self, e):
        """What to tell the user about a failed install. One paragraph of plain
        text: the plugin page shows neither line breaks nor links."""
        uid, gid = os.getuid(), os.getgid()
        storage = (f"(a ZFS/TrueNAS ACL, a network share, a noexec mount): allow user {uid} to modify "
                   f"and execute files in {self.dst_dir} there. ")
        text = f"Copying reservoarr.py to {self.dst_dir} failed: {type(e).__name__}: {e}. "
        if not isinstance(e, PermissionError) or e.filename == str(self.src_script):
            text += "Fix that. "
        elif not os.path.isdir(self.dst_dir):
            text += (f"Dispatcharr runs as {uid}:{gid} and can't create {self.dst_dir}. Create it for that user, with "
                     f"the name of your Dispatcharr container: 'docker exec -u root <container> install -d -o {uid} -g {gid} {self.dst_dir}'. "
                     f"If that fails too, the storage itself refuses it {storage}")
        elif owner := self._other_owner():
            text += (f"Dispatcharr runs as {uid}:{gid}, but {owner}. Change that, with "
                     f"the name of your Dispatcharr container: 'docker exec -u root <container> chown -R {uid}:{gid} {self.dst_dir}'. "
                     f"If that fails or doesn't help, the storage itself refuses it {storage}")
        else:
            text += (f"{self.dst_dir} already belongs to the user Dispatcharr runs as ({uid}:{gid}), so "
                     f"the file permissions or the storage refuse it {storage}")
        text += "Then reload the plugin. "
        if self._script_usable():
            local = self._read_installed_version()
            version = ", " + ".".join(map(str, local)) if local else ""
            return text + f"Until then channels keep running on the installed version{version}."
        return text + "Until then no channel can use reservoarr."

    def _other_owner(self):
        """Says who owns the folder or the script, if either is not ours."""
        for path in (self.dst_dir, self.dst_script):
            with contextlib.suppress(OSError):
                st = os.stat(path)
                if st.st_uid != os.getuid():
                    return f"{path} belongs to {st.st_uid}:{st.st_gid}"
        return None

    @staticmethod
    def _valid_profile_name(name):
        return bool(name) and bool(re.match(r"^[\w .\-]{1,64}$", name))

    @staticmethod
    def _whole_number(value):
        # Older settings may store numbers as strings. Never copy raw input
        # into the generated command, including booleans or nonfinite floats.
        try:
            number = float(value)
        except (ValueError, TypeError, OverflowError):
            return None
        return int(number) if not isinstance(value, bool) and number.is_integer() else None

    def _failover_settings(self, settings):
        wait = settings.get("reserve_wait_s", self.reserve_wait_default)
        if type(wait) in (int, float):
            wait = next((v for v in self.reserve_wait_options if float(v) == wait), None)
        if not isinstance(wait, str) or wait not in self.reserve_wait_options:
            raise ValueError("Choose an Extra startup wait from Off to 2 seconds, then generate again.")
        audio = settings.get("detect_silence", True)
        video = settings.get("detect_video", True)
        if not isinstance(audio, bool) or not isinstance(video, bool):
            raise ValueError("Select the audio and video switches, then generate again.")

        thresholds = {}
        for field, label, default, allowed, _ in self.failover_options:
            value = self._whole_number(settings.get(field, default))
            if value not in allowed:
                raise ValueError(f"{label} requires a whole number ({allowed.start} to {allowed.stop - 1}).")
            if (field == "silence_s" and not audio) or (field in ("black_s", "frozen_s") and not video):
                value = 0
            thresholds[field] = value
        if thresholds["promote_deficit_ms"] > thresholds["promote_recovery_ms"]:
            raise ValueError("Maximum deficit cannot exceed the refill tolerance.")
        if thresholds["promote_stable_min_s"] > thresholds["promote_stable_max_s"]:
            raise ValueError("Minimum time between stable refills cannot exceed the maximum time.")
        if thresholds["promote_shadow_min_ms"] > thresholds["promote_shadow_max_ms"]:
            raise ValueError("Log-only minimum loss allowance cannot exceed the maximum allowance.")
        if 0 < thresholds["promote_shadow_s"] < 5:
            raise ValueError("Log-only reserve history requires at least 5 seconds or zero to disable it.")
        if 0 < thresholds["startup_weak_ms"] < 2000:
            raise ValueError("Weak startup observation requires at least 2000 ms or zero to disable it.")
        if 0 < thresholds["handoff_pts_ms"] < 250:
            raise ValueError("Handoff timestamp skew requires at least 250 ms or zero to disable repair.")
        if video and not (thresholds["black_s"] or thresholds["frozen_s"]):
            raise ValueError("Choose a positive black or frozen duration, or turn video detection off.")
        key = Path(self.dst_dir) / "dispatcharr.key"
        try:
            info = key.stat()
            usable = stat.S_ISREG(info.st_mode) and not info.st_mode & 0o077 and os.access(key, os.R_OK) and info.st_size
        except OSError:
            usable = False
        if not usable:
            raise ValueError(f"Automatic failover needs a readable, private API key file at {key} (mode 600).")
        return wait, thresholds

    def _parameters(self, target, wait, thresholds):
        args = []
        if wait is not None:
            args.extend(("RESV_FAILOVER=1", "RESV_CHANNEL_ID={channelId}",
                         "RESV_API_KEY_FILE=/data/reservoarr_failover/dispatcharr.key", f"RESV_RESERVE_WAIT_S={wait}"))
            args.extend(f"RESV_{key.upper()}={value}" for key, value in thresholds.items())
        args.extend((f"RESV_TARGET_S={target}", "RESV_DRY_EXIT_S=12", "RESV_AUDIO_CODEC=aac",
                     "RESV_AUDIO_FILL_GAPS=1", "RESV_LOG_DIR=/data/reservoarr_failover/logs",
                     shlex.quote(self.dst_script), "{streamUrl}", "{userAgent}"))
        return " ".join(args)

    def _existing_profile(self, name):
        existing = StreamProfile.objects.filter(name__iexact=name).first()
        if existing and existing.command != self.dst_script:
            try:
                parameters = shlex.split(existing.parameters or "")
            except ValueError as exc:
                raise ValueError("Check the quoting in the existing profile parameters.") from exc
            if existing.command != "/usr/bin/env" or self.dst_script not in parameters:
                raise ValueError("Choose another name. This profile belongs to a different installation.")
        if existing and existing.locked:
            raise ValueError(f"Profile '{name}' exists and is locked — pick a different name.")
        return existing

    def _generate_profile(self, settings):
        name = (settings.get("profile_name") or self.name).strip()
        if not self._valid_profile_name(name):
            return {"status": "error",
                    "message": "Profile name must be 1-64 chars, letters/digits/space/.-_ only."}
        target = self._whole_number(settings.get("target_s", self.target_default))
        if target is None or target <= 0:
            return {"status": "error", "message": "Buffer target must be a positive whole number of seconds."}
        install_problem = self._ensure_installed()
        if install_problem and not self._script_usable():
            return {"status": "error", "message": install_problem}

        wait, thresholds = None, {}
        try:
            existing = self._existing_profile(name)
            if settings.get("automatic_failover") is True:
                wait, thresholds = self._failover_settings(settings)
        except ValueError as exc:
            return {"status": "error", "message": str(exc)}

        profile = existing or StreamProfile(name=name)
        profile.command = "/usr/bin/env"
        profile.parameters = self._parameters(target, wait, thresholds)
        profile.is_active = True
        profile.locked = False
        profile.save()
        verb = "Updated" if existing else "Created"
        msg = f"{verb} '{name}' profile (command={profile.command}). Buffer target is {target}s"
        if wait is not None:
            msg += f". Extra startup wait is {self.reserve_wait_options[wait].lower()}"

        if settings.get("set_as_default"):
            try:
                from core.models import CoreSettings
                CoreSettings._update_group(
                    "stream_settings", "Stream Settings",
                    {"default_stream_profile": profile.id},
                )
                msg += "; set as default Stream Profile"
            except Exception as e:
                msg += f"; (could not set as default: {type(e).__name__}: {e})"

        msg += ". Refresh Dispatcharr in your browser to see the change."
        if install_problem:
            msg += f" But reservoarr.py {self.version} could not be installed. {install_problem}"
        return {"status": "ok", "message": msg}

    def _reinstall(self):
        try:
            self._install()
        except OSError as e:
            return {"status": "error", "message": self._install_advice(e)}
        return {"status": "ok",
                "message": f"Reinstalled reservoarr.py at {self.dst_script}. If this page shows an "
                           "install problem, reload the plugin to clear it."}

    def run(self, action: str, params: dict, context: dict):
        if action == "generate_profile":
            result = self._generate_profile(context.get("settings") or {})
        elif action == "reinstall":
            result = self._reinstall()
        else:
            result = {"status": "error", "message": f"Unknown action: {action}"}
        if result["status"] == "error":
            # Dispatcharr 0.25.0 shows a returned error as a green notification, an
            # exception as a red one. RuntimeError because newer versions pass it
            # through Celery as JSON, where an OSError loses its path.
            raise RuntimeError(result["message"])
        return result
