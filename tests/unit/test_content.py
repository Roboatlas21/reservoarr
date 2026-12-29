"""Content-aware failover, independent of the provider and API."""
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def up(resv, stream, monkeypatch):
    resv.BLACK_S, resv.FROZEN_S, resv.PROMOTE_HEIGHT, resv.SILENCE_S = 10, 20, 540, 20
    u = resv.SwitchingUpstream("local", "ua", stream.reservoir, stream.parser, stream.stop)
    u.rotation = SimpleNamespace(current=1, external=False, failed=[2], detached=threading.Event(), confirmed=Mock())
    u.response = Mock()
    u.promotion_hold = None
    monkeypatch.setattr(resv, "abort_read", Mock())
    return u


@pytest.mark.parametrize(("avg", "bright", "difference", "peak", "expected"), [
    (16, 16, 0, -80, "black"), (130, 220, 0.04, -80, "frozen"),
    (16, 16, 0, -20, None), (130, 220, 0, -21, None), (130, 220, 8, -90, None),
    (130, 220, 0, None, None),
])
def test_aligned_keyframes_and_silence(resv, up, avg, bright, difference, peak, expected):
    s = resv.ContentState()
    hit = None
    for tick in range(97):
        if peak is not None:
            hit = s.audio(tick / 4, peak)
        if tick % 8 == 0:
            hit = hit or s.video(tick / 4, 1080, avg, bright, difference)
        if hit:
            break
    assert hit == ((expected, 0, 10 if expected == "black" else 20) if expected else None)


def test_resets_and_custom_thresholds(resv, up):
    resv.BLACK_S, resv.QUIET_DB = 4, 65
    s = resv.ContentState()
    for tick in range(48):
        assert not s.audio(tick / 4, -60 if tick in (12, 26, 38) else -80)
        assert not s.video(tick / 4, 720, 16, 16, 0)
    assert not s.audio(35, -90)
    assert not s.video(35, 720, 16, 16, 0)
    for tick in range(1, 17):
        assert not s.audio(35 + tick / 4, -90)
    assert s.video(39, 720, 16, 16, 0) == ("black", 35, 4)
    resv.BLACK_S = 0
    assert not s.video(40, 720, 16, 16, 0)


@pytest.mark.parametrize("silence,video", [(True, False), (False, True), (True, True), (False, False)])
def test_unused_decoders_are_off(resv, up, silence, video):
    if not silence:
        resv.SILENCE_S = 0
    if not video:
        resv.BLACK_S = resv.FROZEN_S = 0
    cmd = resv.content_cmd()
    assert ("-vf" in cmd) == video
    assert ("-af" in cmd) == silence
    if not video and not silence:
        assert "copy" in cmd and "-frames:v" in cmd


def test_no_continuous_monitor_when_both_checks_off(resv, up, monkeypatch):
    resv.BLACK_S = resv.FROZEN_S = resv.SILENCE_S = 0
    up.rotation.failed = []
    observer = Mock()
    monkeypatch.setattr(resv, "ContentMonitor", observer)
    up.response.read1.side_effect = [b"\x47" * 1880, b""]
    up.drain(up.response)
    observer.assert_not_called()


@pytest.mark.parametrize("height", [None, 360, 432, 539, 540, 720, 1080])
def test_promotion_floor_preserves_playback(resv, up, height):
    monitor = resv.ContentMonitor(Mock())
    up.monitor = monitor
    monitor.start = Mock()
    if height:
        monitor.state.video(0, height, 120, 230, 4)
    up.candidate = Mock()
    up.candidate.healthy.return_value = True
    up.pass_on(b"x" * 188)
    assert up.reservoir.bytes == 188
    assert up.rotation.confirmed.call_count == int(bool(height and height >= 540))
    assert not up.force.is_set()


def test_promotion_stays_blocked_on_bad_stale_or_missing_analysis(resv, up):
    up.monitor = m = resv.ContentMonitor(Mock())
    s = m.state
    s.video(0, 720, 16, 16, 0)
    assert not up.promotion_allowed()
    s.video(2, 720, 100, 200, 20)
    assert up.promotion_allowed()
    assert s.promotion_block(time.monotonic() + 11) == "stale-picture"
    s.video(4, 720, 100, 200, 0)
    assert not up.promotion_allowed()
    s.video(6, 720, 100, 200, 1)
    assert up.promotion_allowed()
    m.close()
    assert not up.promotion_allowed()
    resv.PROMOTE_HEIGHT = resv.BLACK_S = resv.FROZEN_S = resv.SILENCE_S = 0
    assert up.promotion_allowed()


def test_stale_callback_cannot_abort_replacement(resv, up):
    old = up.response
    up.response = Mock()
    up.bad_content(old, "black", 2, 10)
    assert not up.force.is_set()
    up.bad_content(up.response, "black", 2, 10)
    assert up.force.is_set()
    resv.abort_read.assert_called_once_with(up.response)


def test_promotion_uses_fresh_input_and_excludes_bad_tail(up):
    up.parser.cum_pcr = 30
    up.cushion = (10, 0, 1)
    assert up.promotion_reserve() is None
    up.released_s = 20
    up.parser.cum_pcr += 6
    assert up.promotion_reserve() == 16
    up.reservoir.put(b"goodbad")
    up.reservoir.reject_tail(4, 5)
    assert up.promotion_reserve() == 11
    up.released_s = 33
    assert up.promotion_reserve() == 0


def test_skip_only_rejected_interval(stream):
    r = stream.reservoir
    r.put(b"goodbad")
    r.reject_tail(4, 5)
    r.put(b"backup")
    assert r.rejected_seconds() == 5
    assert r.take(0) == (b"good", 4)
    assert r.take(0) == (b"backup", 13)
    assert r.bytes == r.rejected_seconds() == 0
    r.put(b"bad")
    r.reject_tail(10, 8)
    assert r.bytes == 0
    r.put(b"ok")
    assert r.take(0) == (b"ok", 18)


def test_trim_completes_picture_and_signals_counter_change(resv, stream):
    r = stream.reservoir
    packet = bytes((0x47, 1, 0, 0x12)) + bytes(184)
    start = bytes((0x47, 0x41, 0, 0x13)) + bytes(184)
    audio = bytes((0x47, 0x41, 1, 0x10)) + bytes(184)
    r.put(2 * packet + start)
    r.reject_tail(188, 3, 256)
    assert r.take(0)[0] == packet * 2
    new = resv.signal_content_cut(start + audio, 256, 257)
    assert new[:6] == bytes((0x47, 1, 0, 0x22, 183, 0x80))
    assert new[188:194] == bytes((0x47, 1, 1, 0x2f, 183, 0x80))
    r.put(new)
    assert r.take(0)[0] == new
    assert new[376:] == start + audio
