"""Exercise keyframe-only decoding on generated MPEG-TS, offline."""
import shutil
import subprocess
import threading
import time
from types import SimpleNamespace

import pytest

pytestmark = [pytest.mark.e2e, pytest.mark.skipif(not shutil.which("ffmpeg"), reason="needs FFmpeg")]


@pytest.mark.parametrize(("source", "audio", "mode", "fault"), [
    ("color=black", "anullsrc", "both", "black"),
    ("color=blue", "anullsrc", "both", "frozen"),
    ("color=blue", "sine", "both", None),
    ("testsrc2", "anullsrc", "both", None),
    ("color=black", "sine", "video", "black"),
    ("color=blue", "sine", "video", "frozen"),
    ("testsrc2", "anullsrc", "audio", "silent"),
    ("color=black", "sine", "audio", None),
    ("testsrc2", "anullsrc", "off", None),
])
def test_keyframe_failover(resv, stream, source, audio, mode, fault):
    resv.BLACK_S, resv.FROZEN_S, resv.PROMOTE_HEIGHT, resv.SILENCE_S = 3, 4, 540, 5
    if mode in ("audio", "off"):
        resv.BLACK_S = resv.FROZEN_S = 0
    if mode in ("video", "off"):
        resv.SILENCE_S = 0
    data = subprocess.check_output([
        "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i",
        source + (":" if "=" in source else "=") + "size=640x360:rate=12",
        "-f", "lavfi", "-i", audio, "-t", "9", "-c:v", "libx264", "-g", "12",
        "-threads", "1", "-preset", "ultrafast", "-c:a", "aac", "-muxrate", "1600k",
        "-f", "mpegts", "pipe:1",
    ], timeout=30)
    r = stream.reservoir
    up = resv.SwitchingUpstream("local", "ua", r, stream.parser, stream.stop)
    up.rotation = SimpleNamespace(current=2, failed=[1], detached=threading.Event(), external=False, last_write=time.monotonic())
    r.put(b"prior" * 188)
    stream.parser.fed = r.in_total
    seen = []

    class Feed:
        offset = 0

        def read(self, n):
            if self.offset < len(data):
                self.offset += n
                return data[self.offset - n:self.offset]
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline and not up.force.wait(0.01):
                s = up.monitor.state
                if mode in ("off", "audio") and s.source_height and (
                        (mode == "off" and up.monitor.done.is_set()) or (s.audio_end and s.audio_end > 6)):
                    seen.append((s.source_height, up.promotion_allowed()))
                    resv.PROMOTE_HEIGHT = 360
                    assert up.promotion_allowed()
                    break
                if s.video_time and s.video_time > 6 and s.audio_end and s.audio_end > 6:
                    seen.append((s.picture[0], up.promotion_allowed()))
                    break
            return b""

        def close(self):
            pass

    feed = up.response = Feed()
    up.drain(feed)
    assert up.force.is_set() == bool(fault)
    if fault:
        assert up.content_cut is not None and up.content_cut < 0.5
        r.put(b"backup")
        assert r.take(0)[0] == b"prior" * 188
        assert r.take(0)[0] == b"backup"
    else:
        assert seen == [(360, False)]
        assert r.in_total > len(data) * 0.95
