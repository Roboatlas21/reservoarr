"""Content-aware failover, independent of the provider and API."""
import hashlib
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def up(resv, stream, monkeypatch):
    resv.BLACK_S, resv.FROZEN_S, resv.PROMOTE_HEIGHT = 10, 20, 540
    u = resv.SwitchingUpstream("local", "ua", stream.reservoir, stream.parser, stream.stop)
    u.rotation = SimpleNamespace(current=1, external=False, failed=[2], detached=threading.Event(), confirmed=Mock())
    u.response = Mock()
    u.promotion_hold = None
    monkeypatch.setattr(resv, "abort_read", Mock())
    return u


@pytest.mark.parametrize("kib", [8, 32, 128])
def test_clip_prefix_rejected_before_playback(resv, up, kib):
    data = (b"\x47\x1f\xff\x10" + b"\xff" * 184) * 735
    resv.CLIP_KIB = kib
    for size in [1, kib]:
        resv.PLACEHOLDER[size] = hashlib.sha256(data[:size*1024]).hexdigest()
    up.response.read1.side_effect = [data[:9], data[9:1700], data[1700:8800], data[8800:], b""]
    with pytest.raises(ValueError, match="known placeholder"):
        up.drain(up.response)
    assert up.reservoir.in_total == 0
    up.rotation.confirmed.assert_not_called()


def test_clip_first_kib_is_only_a_hint(resv):
    check = resv.ClipCheck(32)
    normal = b"x" * 35000
    resv.PLACEHOLDER[1] = hashlib.sha256(normal[:1024]).hexdigest()
    assert not check.feed(normal[:1700])
    assert check.feed(normal[1700:]) == normal
    assert check.feed(b"more") == b"more"
    assert resv.ClipCheck(32).feed(b"z" * 1100) == b"z" * 1100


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
    assert not s.promotable(time.monotonic() + 11)
    s.video(4, 720, 100, 200, 0)
    assert not up.promotion_allowed()
    s.video(6, 720, 100, 200, 1)
    assert up.promotion_allowed()
    m.close()
    assert not up.promotion_allowed()
    resv.PROMOTE_HEIGHT = resv.BLACK_S = resv.FROZEN_S = 0
    assert up.promotion_allowed()


def test_stale_callback_cannot_abort_replacement(resv, up):
    old = up.response
    up.response = Mock()
    up.bad_content(old, "black", 2, 10)
    assert not up.force.is_set()
    up.bad_content(up.response, "black", 2, 10)
    assert up.force.is_set()
    resv.abort_read.assert_called_once_with(up.response)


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
