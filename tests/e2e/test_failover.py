"""Replace the input process via a loopback Dispatcharr API double.

One real fetcher and FFmpeg process. The provider either closes the first
stream or keeps trickling while Dispatcharr still reports healthy playback.
The controller never calls a switch. Overlapping requests count separately.
"""
import http.server
import io
import json
import os
import select
import socket
import subprocess
import sys
import threading
import time
import uuid
from types import SimpleNamespace

import pytest

from .harness import RESERVOIR


@pytest.mark.e2e
def test_ffmpeg_follows_new_track_pids(tmp_path, synth_ts, resv):
    """A persistent remux must carry both feeds even when their PIDs differ."""
    feeds = []
    for pid in (256, 512):
        feeds.append(subprocess.check_output([
            resv.FFMPEG_BIN, "-loglevel", "error", "-i", str(synth_ts), "-t", "5",
            "-map", "0:v", "-map", "0:a", "-c", "copy", "-mpegts_start_pid", str(pid),
            "-f", "mpegts", "pipe:1",
        ]))
    env = dict(os.environ, RESV_FAILOVER="1", RESV_AUDIO_CODEC="aac", RESV_AUDIO_FILL_GAPS="1")
    cmd = [sys.executable, "-c",
           "import runpy,subprocess,sys; subprocess.run(runpy.run_path(sys.argv[1])['FFMPEG_CMD'], check=True)",
           str(RESERVOIR)]
    output = tmp_path / "joined.ts"
    output.write_bytes(subprocess.check_output(cmd, input=b"".join(feeds), env=env))
    probe = subprocess.check_output([
        os.getenv("FFPROBE_BIN", "ffprobe"), "-v", "error", "-count_packets",
        "-show_entries", "stream=codec_type,nb_read_packets", "-of", "json", str(output),
    ])
    tracks = {s["codec_type"]: int(s["nb_read_packets"]) for s in json.loads(probe)["streams"]}
    assert tracks["video"] == 250
    # Count non-silent samples to distinguish actual audio from gap filling.
    audio = subprocess.check_output([
        resv.FFMPEG_BIN, "-loglevel", "error", "-i", str(output), "-vn", "-ac", "1",
        "-ar", "48000", "-f", "s16le", "pipe:1",
    ])
    assert sum(abs(x) > 100 for x in memoryview(audio).cast("h")) > 350000


@pytest.mark.e2e
@pytest.mark.skipif(not hasattr(socket, "SO_PEERCRED"), reason="Linux local peer credentials")
@pytest.mark.parametrize(("modern", "stop_during_open", "trickle"), [
    pytest.param(False, False, False, id="legacy"),
    pytest.param(True, False, False, id="flush-on-switch"),
    pytest.param(False, True, False, id="legacy-stop"),
    pytest.param(True, True, False, id="flush-on-switch-stop"),
    pytest.param(True, False, True, id="upstream-shortfall-with-full-client-buffer"),
])
def test_automatic_failover(tmp_path, synth_ts, resv, stop_during_open, modern, trickle):
    key = tmp_path / "key"
    key.write_text("loopback-test")
    key.chmod(0o600)
    channel = str(uuid.uuid4())
    # Exercise the default observation period with six-second batches.
    # Keep coverage of a shorter configured window on smooth responses.
    burst = modern and not stop_during_open and not trickle
    window = 30 if burst else 12
    backup = synth_ts.read_bytes()[:188 * 80000]
    media = backup[:188 * 32000]
    done = threading.Event()
    stopping = threading.Event()
    opening = threading.Event()
    changed = threading.Event()
    primary_ready = threading.Event()
    guard = threading.Lock()
    calls, saved, bridges, readers = [], [], [], []
    active = peak = 0
    selected = 1
    chunk = 188 * 1361
    published = 0
    log = tmp_path / "delaybuf.log"

    def drain(proc, path):
        # Dispatcharr reads from the pipe until it kills the command, then
        # closes its reader even if the independent worker is still alive.
        with proc.stdout as pipe, path.open("wb", buffering=0) as out:
            while proc.poll() is None:
                if select.select([pipe], [], [], 0.05)[0]:
                    data = os.read(pipe.fileno(), 8192)
                    if not data:
                        break
                    out.write(data)

    def start(source):
        path = tmp_path / str(source)
        cmd = [sys.executable, str(RESERVOIR), f"{url}/{source}.ts", "test-agent"]
        if modern:
            path.touch()
            with (tmp_path / f"{source}.stderr").open("wb") as err:
                proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=err, env=env)
            bridges.append(proc)
            readers.append(threading.Thread(target=drain, args=(proc, path), daemon=True))
            readers[-1].start()
        else:
            with path.open("wb") as out:
                bridges.append(subprocess.Popen(cmd, stdout=out, env=env))

    def stop_channel():
        # Keep the status API available until the worker confirms the stop.
        stopping.set()
        primary_ready.set()
        for proc in bridges:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5)
        for thread in readers:
            thread.join(timeout=2)
        deadline = time.monotonic() + 4
        while log.exists() and "stream wrapper exit" not in log.read_text() and time.monotonic() < deadline:
            time.sleep(0.05)

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, **data):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(data).encode())

        def do_GET(self):
            nonlocal active, peak
            if self.path in ("/1.ts", "/2.ts"):
                assert "X-API-Key" not in self.headers
                with guard:
                    active += 1
                    peak = max(active, peak)
                    calls.append(self.path)
                try:
                    if self.path == "/2.ts" and stop_during_open:
                        opening.set()
                        done.wait(12)  # keep urlopen blocked until after the channel stops
                        self.send_response(200)
                        self.end_headers()
                        return
                    self.send_response(200)
                    self.end_headers()
                    if trickle and self.path == "/1.ts":
                        # Give FFmpeg eighteen seconds of media, then keep the
                        # socket live with ~12% of the required delivery rate.
                        front = 188 * 28700
                        self.wfile.write(media[:front])
                        for pos in range(front, len(media), 188 * 40):
                            if select.select([self.connection], [], [], 0.2)[0] or done.is_set():
                                return
                            self.wfile.write(media[pos:pos + 188 * 40])
                        return
                    if self.path == "/1.ts":
                        self.wfile.write(media)
                        primary_ready.wait(12)
                    else:
                        # A usable start alone must never change priorities.
                        # Continue at real time, either steadily or in batches.
                        front = 188 * 9600
                        self.wfile.write(backup[:front])
                        batch = front if burst else 188 * 320
                        deadline = time.monotonic()
                        for pos in range(front, len(backup), batch):
                            deadline += 6 if burst else 0.20
                            if done.wait(max(0, deadline - time.monotonic())):
                                return
                            self.wfile.write(backup[pos:pos + batch])
                        done.wait(8)
                finally:
                    with guard:
                        active -= 1
                return
            assert self.headers.get("X-API-Key") == "loopback-test"
            if self.path == "/api/core/version/":
                self.reply(version="0.35.1" if modern else "0.31.0")
            elif self.path.startswith("/api/channels/channels/"):
                self.reply(uuid=channel, streams=[
                    dict(id=i, m3u_account=1, url=f"{url}/{i}.ts") for i in (1, 2)])
            elif self.path == f"/api/channels/streams/{selected}/":
                self.reply(id=selected, m3u_account=1)
            elif self.path == f"/api/m3u/accounts/1/profiles/{server.server_port}/":
                self.reply(id=server.server_port, account={"id": 1}, is_active=True, max_streams=1)
            else:
                assert self.path == "/proxy/ts/status/" + channel
                self.reply(stream_id=selected, url=f"{url}/{selected}.ts", buffer_index=published,
                           started_at=1, state="active", cushion_remaining=4.0,
                           client_count=0 if stopping.is_set() else 1,
                           m3u_profile_id=server.server_port)

        def do_POST(self):
            nonlocal selected, published
            assert self.path == "/proxy/ts/change_stream/" + channel
            assert self.headers.get("X-API-Key") == "loopback-test"
            assert json.loads(self.rfile.read(int(self.headers["Content-Length"]))) == {"stream_id": 2}
            bridges[0].terminate()
            bridges[0].wait(timeout=5)
            if modern:
                readers[0].join(timeout=2)
                assert not readers[0].is_alive()
            size = (tmp_path / "1").stat().st_size
            published = (size + (chunk - 1 if modern else 0)) // chunk
            selected = 2
            if modern and not stop_during_open:
                # The new bridge arrives within five seconds, after the
                # ordinary three-second API deadline has passed.
                time.sleep(3.25)
            start(2)
            self.reply(stream_id=2)

        def do_PATCH(self):
            assert self.path == f"/api/channels/channels/{server.server_port}/"
            assert self.headers.get("X-API-Key") == "loopback-test"
            saved.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.reply()
            changed.set()

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        url = f"http://127.0.0.1:{server.server_port}"
        target = "60" if modern else "30"
        env = dict(os.environ, RESV_FAILOVER="1", RESV_CHANNEL_ID=str(server.server_port),
                   RESV_API_PORT=str(server.server_port), RESV_API_KEY_FILE=str(key),
                   RESV_LOG_DIR=str(tmp_path), RESV_TARGET_S=target, RESV_DRY_EXIT_S="12")
        if not burst:
            env["RESV_PROMOTE_S"] = str(window)
        if modern and not stop_during_open:
            env.update(RESV_STREAM_INFO="1", RESV_FFMPEG_STATS="1", RESV_START_AT_KEYFRAME="1")
        threading.Thread(target=server.serve_forever, daemon=True).start()
        contender = resv.ProfileGuard()
        try:
            start(1)
            deadline = time.monotonic() + 10
            while (tmp_path / "1").stat().st_size < chunk and time.monotonic() < deadline:
                time.sleep(0.05)
            if modern and not stop_during_open:
                first_stats = tmp_path / "1.stderr"
                while b"speed=" not in first_stats.read_bytes() and time.monotonic() < deadline:
                    time.sleep(0.05)
            primary_ready.set()
            if stop_during_open:
                assert opening.wait(12), log.read_text()
                assert not saved
                stop_channel()
                assert "stream wrapper exit" in log.read_text()
                # The bridge and FFmpeg are gone, but the provider still
                # has the pending request. A new worker must wait for it.
                time.sleep(0.1)
                with pytest.raises(resv.ProfileUnavailable):
                    contender.claim(server.server_port, 1)
            else:
                deadline = time.monotonic() + 18
                while "provisional stream 2" not in log.read_text() and time.monotonic() < deadline:
                    time.sleep(0.05)
                assert "provisional stream 2" in log.read_text()
                assert not changed.wait(window - 2), "promoted before the sustained delivery check"
                assert changed.wait(11), log.read_text()
                assert "promotion delivery-ready stream=2" in log.read_text()
                assert saved == [{"streams": [2, 1]}]
                if trickle:
                    message = next(line for line in log.read_text().splitlines() if "upstream shortfall" in line)
                    assert float(message.split("local reserve ")[1].rstrip("s")) > 4
                    assert "Dispatcharr reports buffering" not in log.read_text()
                    assert "upstream EOF" not in log.read_text()
                deadline = time.monotonic() + 3
                while not (tmp_path / "2").stat().st_size and time.monotonic() < deadline:
                    time.sleep(0.05)
                assert (tmp_path / "2").stat().st_size > 0
                if modern:
                    for source in (1, 2):
                        output = tmp_path / f"{source}.stderr"
                        deadline = time.monotonic() + 3
                        while b"speed=" not in output.read_bytes() and time.monotonic() < deadline:
                            time.sleep(0.05)
                        stderr = output.read_bytes()
                        assert (b"Input #0" in stderr) == (source == 1)
                        assert (b"Video:" in stderr) == (source == 1)
                        assert b"frame=" in stderr and b"speed=" in stderr
            assert calls == ["/1.ts", "/2.ts"] and peak == 1
            assert published > 0 and len(bridges) == 2
            assert log.read_text().count("prefill done") == 1
            trace = log.read_text()
            assert f"target={target}s extra_wait=0s" in trace and "requesting stream 1 -> 2" in trace
            if stop_during_open:
                assert "usable video stream=2" not in trace
            else:
                assert "usable video stream=2" in trace and "recovery=" in trace
            assert "dispatch=active client_count=1" in trace
            if modern and not stop_during_open:
                assert "Dispatcharr pipe resumed after" in trace
            assert "loopback-test" not in trace
        finally:
            contender.close()
            stop_channel()
            done.set()
            server.shutdown()
        assert "stream wrapper exit" in log.read_text()
        try:
            deadline = time.monotonic() + 2
            while True:
                try:
                    contender.claim(server.server_port, 1)
                    break
                except resv.ProfileUnavailable:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.05)
        finally:
            contender.close()


@pytest.mark.e2e
def test_abrupt_handoff_decodes_only_complete_matching_pictures(resv, synth_ts):
    """Compare every decoded picture, including silent corruption without a warning."""
    def pictures(ts):
        raw = subprocess.check_output([
            resv.FFMPEG_BIN, "-v", "error", "-xerror", "-i", "pipe:0", "-an",
            "-fps_mode", "passthrough", "-enc_time_base:v", "1:90000", "-f", "framemd5", "pipe:1",
        ], input=ts)
        return [line.split(b",")[-1] for line in raw.splitlines() if not line.startswith(b"#")]

    with synth_ts.open("rb") as source:
        data = source.read(188 * 20000)
    starts = [i for i in range(0, len(data), 188) if resv.video_start(data, i, 256)]
    expected = pictures(data[:starts[250]])
    rotation = SimpleNamespace(current=1, last_write=1, failed=[], recovery_started=None)
    up = resv.Stream("http://offline", "ua", rotation=rotation).upstream
    # The primary disappears partway through picture 81, even mid TS packet.
    with io.BytesIO(data[:starts[81] + 188 * 4 + 23]) as response:
        up.response = response
        up.drain(response)
    up.parser.on_reconnect()
    up.probe, up.pending = resv.TsParser(), bytearray()
    rotation.current = 2
    # The incoming feed opens mid-GOP. The first valid random access is 150.
    with io.BytesIO(data[starts[137]:starts[232] + 188 * 4]) as response:
        up.response = response
        up.drain(response)
    assert up.probe is None
    up.reservoir.close()
    chunks = []
    while True:
        chunk, _ = up.reservoir.take(0)
        if chunk is None:
            break
        chunks.append(chunk)
    output = subprocess.check_output(resv.FFMPEG_CMD, input=b"".join(chunks))
    assert pictures(output) == expected[:81] + expected[150:232]
