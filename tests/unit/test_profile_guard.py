"""The profile limit is independent of Dispatcharr's connection counter."""
import os
import select
import socket
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux abstract Unix sockets")


@pytest.fixture
def guards(resv):
    holders = [resv.ProfileGuard() for _ in range(4)]
    try:
        yield holders
    finally:
        for guard in holders:
            guard.close()


@pytest.fixture
def profile():
    return os.getpid() * 100  # separate socket names under pytest-xdist


def test_separate_profiles_and_repeated_failover(resv, guards, profile):
    one, two, other, _ = guards
    one.claim(profile, 1)
    two.claim(profile + 1, 1)
    held = one.sock
    one.claim(profile, 1)
    assert one.sock is held
    for pid in (profile, profile + 1):
        with pytest.raises(resv.ProfileUnavailable):
            other.claim(pid, 1)
    one.close()
    other.claim(profile, 1)
    with pytest.raises(resv.ProfileUnavailable):
        one.claim(profile + 1, 1)


def test_handoff_to_new_profile_releases_old_slot(resv, guards, profile):
    moving, other, _third, _fourth = guards
    moving.claim(profile, 1)
    moving.claim(profile + 1, 1)
    other.claim(profile, 1)
    with pytest.raises(resv.ProfileUnavailable):
        other.claim(profile + 1, 1)


def test_multiple_slots_and_explicit_unlimited(resv, guards, profile):
    one, two, extra, unlimited = guards
    one.claim(profile, 2)
    two.claim(profile, 2)
    with pytest.raises(resv.ProfileUnavailable):
        extra.claim(profile, 2)
    one.close()
    extra.claim(profile, 2)
    unlimited.claim(profile + 1, 0)
    assert unlimited.sock is None


def test_atomic_admission(guards, resv, profile):
    gate = threading.Barrier(len(guards))

    def compete(guard):
        gate.wait(timeout=5)
        try:
            guard.claim(profile, 1)
        except resv.ProfileUnavailable:
            return False
        return True

    with ThreadPoolExecutor(max_workers=len(guards)) as pool:
        assert sum(pool.map(compete, guards)) == 1


def test_worker_crash_frees_slot(resv, guards):
    code = """
import os
import time
import reservoarr

guard = reservoarr.ProfileGuard()
guard.claim(os.getpid() * 100, 1)
print("ready", flush=True)
time.sleep(15)
"""
    with subprocess.Popen([sys.executable, "-c", code, "http://offline/test"],
                          cwd=Path(resv.__file__).parent, stdout=subprocess.PIPE) as child:
        profile = child.pid * 100
        try:
            assert select.select([child.stdout], [], [], 5)[0]
            assert child.stdout.readline() == b"ready\n"
            with pytest.raises(resv.ProfileUnavailable):
                guards[0].claim(profile, 1)
        finally:
            child.kill()
            child.wait(timeout=5)
    guards[0].claim(profile, 1)


@pytest.mark.parametrize("invalid", [
    {"is_active": False}, {"id": 42}, {"account": {"id": 9}}, {"max_streams": -1},
    {"max_streams": None}, {"max_streams": False}, {"max_streams": "1"},
])
def test_invalid_capacity_is_never_unlimited(resv, invalid):
    api = object.__new__(resv.Dispatcharr)
    data = dict(id=5, account={"id": 4}, is_active=True, max_streams=1)
    data.update(invalid)
    api.request = Mock(side_effect=[{"id": 7, "m3u_account": 4}, data])
    with pytest.raises(ValueError):
        api.profile_limit(7, 5)


@pytest.mark.parametrize("change", [
    {"m3u_profile_id": 42}, {"stream_id": 99}, {"started_at": 2},
    {"url": "http://other"}, {"client_count": 0}, {"client_count": -1},
    {"client_count": "0"}, {"state": "stopping"},
])
def test_stale_assignment_is_refused_before_media(resv, guards, profile, change):
    state = dict(started_at=1, buffer_index=0, stream_id=7, m3u_profile_id=profile,
                 url="http://test", client_count=1)
    api = Mock()
    api.status.side_effect = [state, {**state, **change}]
    api.profile_limit.return_value = 1
    with pytest.raises(resv.ProfileUnavailable):
        guards[0].admit(resv.Rotation(api, state), state["url"])


def test_first_client_registers_after_input_starts(resv, guards, profile):
    state = dict(started_at=1, buffer_index=0, stream_id=7, m3u_profile_id=profile,
                 url="http://test", client_count=0, state="connecting")
    api = Mock()
    api.status.side_effect = [state, state, dict(state, client_count=1)]
    api.profile_limit.return_value = 1
    guards[0].admit(resv.Rotation(api, state), state["url"])
    assert api.status.call_count == 3


@pytest.mark.parametrize("unavailable", ["busy", "unknown", "socket_error"])
def test_refusal_does_not_fetch_rotate_or_reorder(resv, stream, guards, profile, monkeypatch, unavailable):
    state = dict(started_at=1, buffer_index=0, stream_id=7, m3u_profile_id=profile,
                 url="http://offline", client_count=1)
    api = Mock()
    api.status.return_value = state
    api.profile_limit.return_value = 1
    if unavailable == "busy":
        guards[0].claim(profile, 1)
    elif unavailable == "unknown":
        api.profile_limit.side_effect = TimeoutError
    else:
        monkeypatch.setattr(socket, "socket", Mock(side_effect=OSError))
    fetch = Mock()
    monkeypatch.setattr(resv.urllib.request, "urlopen", fetch)
    up = resv.SwitchingUpstream(state["url"], "agent", stream.reservoir, stream.parser, stream.stop)
    up.rotation = resv.Rotation(api, state)
    up.run()
    assert stream.reservoir.eof
    fetch.assert_not_called()
    api.switch.assert_not_called()
    api.save.assert_not_called()
    assert up.guard.sock is None


@pytest.mark.parametrize("finish", ["stop", "eof", "error"])
def test_response_closes_before_freeing_slot(resv, stream, guards, profile, monkeypatch, finish):
    url = "http://offline"
    state = dict(started_at=1, buffer_index=0, stream_id=7, m3u_profile_id=profile,
                 url=url, client_count=1)
    api = Mock()
    api.status.return_value = state
    api.profile_limit.return_value = 1
    up = resv.SwitchingUpstream(url, "agent", stream.reservoir, stream.parser, stream.stop)
    up.rotation = resv.Rotation(api, state)
    observed = []

    def busy():
        try:
            guards[1].claim(profile, 1)
        except resv.ProfileUnavailable:
            return True
        return False

    def read(size):
        stream.stop.set()
        if finish == "error":
            raise OSError("interrupted read")
        return b""

    def open_response(*args, **kwargs):
        observed.append(("open", busy()))
        return SimpleNamespace(geturl=lambda: url, read=read, close=lambda: observed.append(("close", busy())))

    monkeypatch.setattr(resv.urllib.request, "urlopen", open_response)
    if finish == "stop":
        up.drain = lambda response: stream.stop.set()
    up.run()
    assert observed == [("open", True), ("close", True)]
    assert not busy()
