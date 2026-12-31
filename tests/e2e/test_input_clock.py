"""Keep buffered pictures, audio and the program clock aligned across two real FFmpeg cuts."""
import io
from itertools import pairwise
import runpy
import subprocess
from types import SimpleNamespace

import pytest

from .harness import RESERVOIR


@pytest.mark.e2e
def test_buffered_clock_crossing_with_rate_change(resv, monkeypatch):
    # The middle input begins below FFmpeg's first clock minus 60 s,
    # crosses it inside the GOP, then gives way to a near-zero source.
    def feed(rate, seconds, offset):
        return subprocess.check_output([
            resv.FFMPEG_BIN, "-v", "error", "-f", "lavfi", "-i", f"testsrc2=s=96x64:r={rate}",
            "-f", "lavfi", "-i", "sine=sample_rate=48000", "-t", str(seconds),
            "-c:v", "libx264", "-threads:v", "1", "-preset", "ultrafast", "-bf", "2",
            "-x264-params", "scenecut=0:b-adapt=0:b-pyramid=none", "-c:a", "aac",
            "-muxdelay", "0", "-output_ts_offset", str(offset), "-f", "mpegts", "pipe:1",
        ])

    def pictures(data):
        return subprocess.check_output([
            resv.FFMPEG_BIN, "-v", "error", "-xerror", "-threads", "1", "-i", "pipe:0",
            "-map", "0:v:0", "-fps_mode", "passthrough", "-threads", "1", "-f", "rawvideo", "pipe:1",
        ], input=data, timeout=20)

    first = feed(60, 2, 13780)
    backups = [feed(30, 7, 13716), feed(60, 2, 1)]
    rot = resv.Rotation(None, {"started_at": 0, "buffer_index": 0, "stream_id": 1})
    stream = resv.Stream("a", "agent", rotation=rot)
    up = stream.upstream
    up.pass_on(first)
    for rot.current, data in enumerate(backups, 2):
        stream.parser.on_reconnect()
        up.probe = resv.TsParser()
        up.pending = bytearray()
        for pos in range(0, len(data), 188 * 13):
            up.pass_on(data[pos:pos + 188 * 13])
        assert up.probe is None
    stream.reservoir.close()
    assert len(up.input_clock.marks) == 2
    # Accelerate only the pacing sleep. All three feeds are already queued.
    monkeypatch.setattr(resv.Pacer, "pace", lambda *_: None)
    sink = io.BytesIO()
    stream.pump(SimpleNamespace(stdin=sink), None)
    assert not up.input_clock.marks
    monkeypatch.setenv("RESV_FAILOVER", "1")
    monkeypatch.setenv("RESV_AUDIO_CODEC", "aac")
    monkeypatch.setenv("RESV_AUDIO_FILL_GAPS", "1")
    cmd = runpy.run_path(str(RESERVOIR))["FFMPEG_CMD"]
    remux = subprocess.run(cmd, input=sink.getvalue(), capture_output=True, timeout=20, check=True)
    for message in (b"invalid timestamps", b"out of order", b"timestamp discontinuity", b"non-monoton"):
        assert message not in remux.stderr.lower(), remux.stderr
    assert pictures(remux.stdout) == b"".join(pictures(f) for f in (first, *backups))
    clocks = [resv.pes_clocks(remux.stdout, i, audio=True) for i in range(0, len(remux.stdout), 188)]
    for pid in (256, 257):
        ticks = [c[2] for c in clocks if c and c[0] == pid]
        assert len(ticks) > 100
        assert all(0 < resv.ts_delta(b, a) < 9000 for a, b in pairwise(ticks))
