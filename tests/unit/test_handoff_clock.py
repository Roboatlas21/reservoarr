"""Native 90 kHz timestamps at real mixed-rate handoff boundaries."""

import os
import socket
import threading
import time
from pathlib import Path

import pytest


def stamp(ticks, prefix):
    # Encode the three marker bits separately from the production repair.
    bits = f"{ticks % (1 << 33):033b}"
    value = f"{prefix:04b}{bits[:3]}1{bits[3:18]}1{bits[18:]}1"
    return int(value, 2).to_bytes(5, "big")


def picture(pts, dts, rap=False, pid=256, stream=0xe0):
    ts = bytes([0x47, 0x40 | pid >> 8, pid & 255, 0x30, 1, 64 if rap else 0])
    header = b"\0\0\1" + bytes([stream, 0, 0, 0x80, 0xc0, 10])
    return (ts + header + stamp(pts, 3) + stamp(dts, 1)).ljust(188, b"\xff")


@pytest.mark.parametrize("base,skew", [
    (1144416837, 1018044637),   # Sportsnet East
    (1150463126, -386493852),   # TSN1
    ((1 << 33) - 1000, 250000),
])
@pytest.mark.parametrize("split", [0, 1, 17, 187])
def test_one_stale_keyframe_pts_across_pipe_reads(resv, base, skew, split):
    clock = resv.HandoffClock()
    window = (42, 10)
    previous = picture(base - 1530, base - 1530)
    bad = picture(base + skew, base, True)
    audio = picture(base, base, True, 257, 0xc0)
    first = picture(base + 6006, base + 3003)
    second = picture(base + 9009, base + 6006)
    pending = bytearray(previous + bad[:split])
    clock.inspect(pending, 0, None, 0)
    assert clock.candidate is None
    del pending[:188]
    pending.extend(bad[split:] + audio + first)
    clock.inspect(pending, 0, window, 1)
    assert 0 < clock.timeout(1.01) <= .25
    assert pending == bad + audio + first
    pending.extend(second)
    clock.inspect(pending, 188 * 3, window, 1.02)
    assert pending == picture(base + 3003, base, True) + audio + first + second
    assert clock.candidate is None
    assert "handoff_pts stream=42 reason=repaired" in Path(resv.LOG_FILE).read_text()
    # Only one change is allowed per acceptance.
    later = bytearray(picture(base + skew, base + 9009, True))
    clock.inspect(later, 0, window, 2)
    assert clock.candidate is None


@pytest.mark.parametrize("case", [
    "initial", "expired", "normal_reorder", "non_key", "different_pid", "large_step", "audio",
    "custom_limit", "bad_marker", "broken_header", "no_previous", "bad_dts", "negative_step",
    "reordered_followers", "wrong_prediction", "time_limit", "size_limit",
])
def test_never_guess_or_hold_ordinary_video(resv, case, monkeypatch):
    clock = resv.HandoffClock()
    previous = picture(1500, 1500) if case != "no_previous" else b""
    base = 25000 if case == "large_step" else 3000
    if case == "wrong_prediction":
        previous = picture(7500, 1500)
    if case == "custom_limit":
        monkeypatch.setattr(resv, "HANDOFF_PTS_MS", 8000)
    key = bytearray(picture(base + (4500 if case == "normal_reorder" else 360000), base,
                            case != "non_key", 333 if case == "different_pid" else 256,
                            0xc0 if case == "audio" else 0xe0))
    if case == "bad_marker":
        key[17] &= 0xfe
    if case == "broken_header":
        key[8] = 0xff
    window = None if case == "initial" else (7, 1 if case == "expired" else 10)
    data = bytearray(previous + key)
    original = bytes(data)
    clock.inspect(data, 0, window, 2)
    if case == "time_limit":
        assert clock.candidate
        clock.timeout(2.251)
    elif case == "size_limit":
        tail = bytes(1024 * 1024)
        data.extend(tail)
        clock.inspect(data, len(original), window, 2.1)
        original += tail
    elif case in ("bad_dts", "negative_step", "reordered_followers", "wrong_prediction"):
        dts = {"bad_dts": 24000, "negative_step": 1500}.get(case, 6000)
        tail = picture(dts + 3000, dts) + picture(9000 if case == "reordered_followers" else 12000, 9000)
        data.extend(tail)
        clock.inspect(data, len(original), window, 2.02)
        original += tail
    assert clock.candidate is None
    assert data == original


@pytest.mark.parametrize("mode", ["confirmed", "timeout", "eof", "disabled", "initial"])
def test_handoff_relay_never_strands_a_packet(resv, stream, monkeypatch, mode):
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    reader, writer = os.pipe()
    if mode == "disabled":
        monkeypatch.setattr(resv, "HANDOFF_PTS_MS", 0)
    monkeypatch.setattr(resv, "HANDOFF_WAIT_MS", 40 if mode == "timeout" else 500)
    rotation = resv.Rotation(None, {"started_at": 1, "buffer_index": 0, "stream_id": 1})
    relay = threading.Thread(target=resv.relay_bridges, args=(socket.socket(), left, reader, stream, rotation), daemon=True)
    previous = picture(1500, 1500)
    suspect = picture(1000000, 3000, True)
    with left, right, os.fdopen(writer, "wb", buffering=0) as feed:
        right.settimeout(2)
        relay.start()
        try:
            feed.write(previous)
            assert right.recv(188) == previous
            if mode != "initial":
                rotation.pts_window = (2, time.monotonic() + 5)
            feed.write(suspect[:27])
            feed.write(suspect[27:])
            if mode == "confirmed":
                rest = picture(9000, 6000) + picture(12000, 9000)
                feed.write(rest)
                assert right.recv(1024) == picture(6000, 3000, True) + rest
            else:
                if mode == "eof":
                    feed.close()
                assert right.recv(188) == suspect
                if mode == "timeout":
                    assert "reason=timeout" in Path(resv.LOG_FILE).read_text()
                if mode in ("initial", "disabled"):
                    assert not Path(resv.LOG_FILE).exists() or "handoff_pts" not in Path(resv.LOG_FILE).read_text()
        finally:
            feed.close()
            relay.join(timeout=2)
    assert not relay.is_alive()


@pytest.mark.parametrize("separate", [False, True])
@pytest.mark.parametrize("base", [80803440, (1 << 33) - 2500])
def test_planned_sportsnet_cut_keeps_the_last_two_b_pictures(resv, stream, separate, base):
    up = resv.SwitchingUpstream("a", "agent", stream.reservoir, stream.parser, stream.stop)
    up.rotation = resv.Rotation(None, {"started_at": 1, "buffer_index": 0, "stream_id": 1})
    up.rotation.last_write = 1
    up.response = object()
    up.parser.video.pid = 256
    up.parser.synced = True
    # The P picture must be decoded first but displays after both B pictures.
    ref = picture(base + 4500, base)
    b1 = picture(base + 1530, base + 1530)
    b2 = picture(base + 2970, base + 2970)
    following = picture(base + 9000, base + 4500)
    up.ingest(ref)
    up.analysis_cut = up.response
    if separate:
        up.pass_on(b1)
        assert not up.force.is_set()
        up.pass_on(b2)
        assert not up.force.is_set()
        up.pass_on(following)
    else:
        up.pass_on(b1 + b2 + following)
    assert up.force.is_set() and up.clean_cut
    assert b"".join(up.reservoir.chunks) == ref + b1 + b2
    assert "clean_boundary=1 reordered=2" in Path(resv.LOG_FILE).read_text()


@pytest.mark.parametrize("limit", [0, 10])
def test_reorder_limit_does_not_follow_a_clock_reset(resv, monkeypatch, limit):
    monkeypatch.setattr(resv, "HANDOFF_REORDER_MS", limit)
    assert resv.latest_picture(7500, 4500) == 4500
    assert resv.latest_picture(7500, 7200) == (7500 if limit else 7200)
