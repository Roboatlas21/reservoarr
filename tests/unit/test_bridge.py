"""Linux input bridges, with real message boundaries and socket backpressure."""
import os
import socket
import threading
import time
from contextlib import ExitStack
from unittest.mock import Mock

import pytest

pytestmark = pytest.mark.skipif(not hasattr(socket, "SO_PEERCRED"), reason="Linux input bridges")
HELLO = b'["feed", "agent"]'


@pytest.fixture
def bridges():
    with ExitStack() as stack:
        def endpoint():
            return stack.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET))

        listener = endpoint()
        listener.bind("")  # Linux assigns a unique abstract address.
        listener.listen(10)

        def connect(message=HELLO):
            peer = endpoint()
            peer.settimeout(4)
            peer.connect(listener.getsockname())
            if message is not None:
                peer.sendall(message)
            return peer

        yield listener, connect


@pytest.fixture
def rotation(resv):
    api = Mock()
    state = {"started_at": 10, "buffer_index": 0, "stream_id": 1, "client_count": 1, "url": "feed"}
    rotation = resv.Rotation(api, state)
    rotation.expected = 2
    api.status.return_value = dict(state, stream_id=2)
    return rotation


def test_rejected_and_idle_peers_do_not_block_startup(resv, bridges, monkeypatch):
    listener, connect = bridges
    check = resv.check_peer
    connect()
    first = True

    def verify(link):
        nonlocal first
        if first:
            first = False
            raise PermissionError
        check(link)

    monkeypatch.setattr(resv, "check_peer", verify)
    connect(None)
    connect(b"bad json")
    connect(b'{"url": 1, "ua": 2}')
    connect(b'["wrong", null]')
    connect().close()
    good = connect()
    link, url, ua = resv.accept_bridge(listener)
    with link:
        assert (url, ua) == ("feed", "agent")
        link.send(b"ok")
        assert good.recv(10) == b"ok"


def test_silent_peer_cannot_extend_deadline(resv, bridges):
    listener, connect = bridges
    connect(b"bad")
    idle = connect(None)
    start = time.monotonic()
    assert resv.accept_bridge(listener, 0.2) is None
    assert 0.15 <= time.monotonic() - start < 1
    assert idle.recv(1) == b""


def test_silent_peers_leave_room_for_a_valid_bridge(resv, bridges):
    listener, connect = bridges
    idle = [connect(None) for _ in range(9)]
    good = connect()
    link, _, _ = resv.accept_bridge(listener, 1)
    with link:
        link.send(b"ok")
        assert good.recv(10) == b"ok"
        assert all(peer.recv(1) == b"" for peer in idle)


@pytest.mark.parametrize("reason", ["gone", "no viewers", "new session"])
def test_idle_replacement_still_checks_for_channel_stop(resv, bridges, stream, rotation, reason):
    listener, connect = bridges
    connect(None)
    if reason == "gone":
        rotation.api.status.side_effect = resv.ApiFailure(404)
    elif reason == "new session":
        rotation.api.status.return_value["started_at"] += 1
    else:
        rotation.api.status.return_value["client_count"] = 0
    start = time.monotonic()
    resv.relay_bridges(listener, None, os.open(os.devnull, os.O_RDONLY), stream, rotation)
    assert time.monotonic() - start < 1
    rotation.api.status.assert_called_once()
    assert stream.stop.is_set()


@pytest.mark.parametrize("mode", ["startup", "replacement", "stop"])
def test_full_output_queue(resv, bridges, stream, rotation, tmp_path, mode):
    listener, connect = bridges
    peer = connect()
    link, _, _ = resv.accept_bridge(listener)
    link.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8192)

    # More than the socket can hold. Each 188-byte packet has its own number.
    payload = b"".join(i.to_bytes(4) * 47 for i in range(8192))
    source = tmp_path / "packets.ts"
    source.write_bytes(payload)
    reader = os.open(source, os.O_RDONLY)
    relay = threading.Thread(target=resv.relay_bridges, args=(listener, link, reader, stream, rotation), daemon=True)
    relay.start()
    try:
        assert peer.recv(65536, socket.MSG_PEEK)
        if mode == "stop":
            stream.shutdown()
            relay.join(timeout=1)
            assert not relay.is_alive()
            return
        if mode == "replacement":
            # Publish one complete chunk, then replace a backed-up input.
            # The new input needs both the unpublished tail and unsent bytes.
            chunk = 188 * 1361
            first = bytearray()
            while len(first) < chunk:
                part = peer.recv(65536)
                assert part
                first.extend(part)
            assert first == payload[:len(first)]
            rotation.api.status.return_value["buffer_index"] = 1
            peer.close()
            connect(b"bad")
            connect(None)
            peer = connect()
            assert peer.recv(65536, socket.MSG_PEEK)
            assert rotation.replacement == (2, "feed", "agent")
            payload = payload[chunk:]
        assert not stream.stop.wait(2.4)
        received = bytearray()
        while chunk := peer.recv(65536):
            received.extend(chunk)
        assert received == payload
    finally:
        stream.shutdown()
        relay.join(timeout=1)
