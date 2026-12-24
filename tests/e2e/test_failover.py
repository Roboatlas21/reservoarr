"""Replace the input process via a loopback Dispatcharr API double.

One real fetcher and FFmpeg process. The first HTTP media request is closed
by the simulated provider, not by the controller. The controller never polls
or calls a switch. A second stream request is counted even if it overlaps.
"""
import http.server
import json
import os
import socket
import subprocess
import sys
import threading
import time
import uuid

import pytest

from .harness import RESERVOIR


@pytest.mark.e2e
@pytest.mark.skipif(not hasattr(socket, "SO_PEERCRED"), reason="Linux local peer credentials")
def test_automatic_failover(tmp_path, synth_ts):
    key = tmp_path / "key"
    key.write_text("loopback-test")
    key.chmod(0o600)
    channel = str(uuid.uuid4())
    media = synth_ts.read_bytes()[:188 * 32000]
    done = threading.Event()
    changed = threading.Event()
    primary_ready = threading.Event()
    guard = threading.Lock()
    calls, saved, bridges = [], [], []
    active = peak = 0
    selected = 1
    chunk = 188 * 1361
    published = 0

    def start(source):
        with (tmp_path / str(source)).open("wb") as out:
            bridges.append(subprocess.Popen(
                [sys.executable, str(RESERVOIR), f"{url}/{source}.ts", "test-agent"],
                stdout=out, env=env))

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
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(media)
                    if self.path == "/1.ts":
                        primary_ready.wait(12)
                    else:
                        done.wait(20)
                finally:
                    with guard:
                        active -= 1
                return
            assert self.headers.get("X-API-Key") == "loopback-test"
            if self.path.startswith("/api/channels/channels/"):
                self.reply(uuid=channel, streams=[
                    dict(id=i, m3u_account=1, url=f"{url}/{i}.ts") for i in (1, 2)])
            else:
                assert self.path == "/proxy/ts/status/" + channel
                self.reply(stream_id=selected, url=f"{url}/{selected}.ts", buffer_index=published,
                           started_at=1, state="active", client_count=1)

        def do_POST(self):
            nonlocal selected, published
            assert self.path == "/proxy/ts/change_stream/" + channel
            assert self.headers.get("X-API-Key") == "loopback-test"
            assert json.loads(self.rfile.read(int(self.headers["Content-Length"]))) == {"stream_id": 2}
            bridges[0].terminate()
            bridges[0].wait(timeout=5)
            published = (tmp_path / "1").stat().st_size // chunk
            selected = 2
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
        env = dict(os.environ, RESV_FAILOVER="1", RESV_CHANNEL_ID=str(server.server_port),
                   RESV_API_PORT=str(server.server_port), RESV_API_KEY_FILE=str(key),
                   RESV_LOG_DIR=str(tmp_path), RESV_TARGET_S="30", RESV_DRY_EXIT_S="12")
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            start(1)
            deadline = time.monotonic() + 10
            while (tmp_path / "1").stat().st_size < chunk and time.monotonic() < deadline:
                time.sleep(0.05)
            primary_ready.set()
            assert changed.wait(12), (tmp_path / "delaybuf.log").read_text()
            assert saved == [{"streams": [2, 1]}]
            assert calls == ["/1.ts", "/2.ts"] and peak == 1
            assert published > 0 and len(bridges) == 2
            deadline = time.monotonic() + 3
            while not (tmp_path / "2").stat().st_size and time.monotonic() < deadline:
                time.sleep(0.05)
            assert (tmp_path / "2").stat().st_size > 0
            assert (tmp_path / "delaybuf.log").read_text().count("prefill done") == 1
        finally:
            primary_ready.set()
            for proc in bridges:
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(timeout=5)
            done.set()
            server.shutdown()
