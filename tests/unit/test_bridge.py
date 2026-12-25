"""Linux input bridges, with real message boundaries and socket backpressure."""
import os
import select
import socket
import threading
import time
from contextlib import ExitStack
from unittest.mock import Mock

import pytest

pytestmark = pytest.mark.skipif(not hasattr(socket, "SO_PEERCRED"), reason="Linux input bridges")
HELLO = b'["feed", "agent"]'


@pytest.mark.parametrize(("version", "flushes"), [
    ("0.31.0", False), ("v0.32.1", False), ("0.33.0", True), ("0.35.1", True), ("1.0.0", True),
])
def test_switch_semantics(resv, version, flushes):
    api = object.__new__(resv.Dispatcharr)
    api.request = Mock(return_value={"version": version})
    assert api.flushes_packets() is flushes
    api.request.assert_called_once_with("GET", "/api/core/version/")
    api.request.return_value = {"version": "unknown"}
    with pytest.raises(ValueError):
        api.flushes_packets()


def ts(pid, cc, byte=0x55):
    return bytes((0x47, 0x40 | (pid >> 8), pid & 255, 0x10 | cc)) + bytes([byte]) * 184


def test_switch_preserves_all_payload_and_counters(resv):
    video, audio = ts(256, 0), ts(257, 4)
    pcr = b"\x47\x41\x02\x30\x07\x10" + bytes(182)
    data = bytearray(video + audio + ts(256, 1) + ts(8191, 0) + pcr)
    seen = set()
    resv.protect_switch(data, seen)
    # No payload in either new packet. Counter 0 wraps back to 15.
    mark = b"\xb7\x80" + b"\xff" * 182
    assert data == (b"\x47\x01\x00\x2f" + mark + video +
                    b"\x47\x01\x01\x23" + mark + audio + ts(256, 1) + ts(8191, 0) + pcr)
    before = bytes(data)
    resv.protect_switch(data, seen)  # retry an interrupted write
    assert bytes(data) == before
    assert seen == {256, 257, 258}


@pytest.mark.parametrize("read_size", [0, 1, 187, 188, 189, 188 * 16])
def test_switch_after_partial_read(resv, read_size):
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    reader, writer = os.pipe()
    with left, right, os.fdopen(writer, "wb") as output, ExitStack() as stack:
        socket.send_fds(right, [b"P"], [output.fileno()])
        pipe = resv.RelayPipe(left, False)
        stack.callback(pipe.close)
        assert right.recv(10) == b"P"
        assert not os.get_inheritable(pipe.fd)
        data = bytearray(b"".join(ts(256, i, i) for i in range(16)))
        with os.fdopen(reader, "rb", buffering=0) as stream:
            # Exercise cache eviction. Only the final unread bytes matter.
            for _ in range(100):
                assert pipe.send(data) == len(data)
                assert stream.read(len(data)) == data
            assert pipe.send(data) == len(data)
            assert stream.read(read_size) == data[:read_size]
        assert pipe.unread() == data[read_size // 188 * 188:]
        assert pipe.unread(reconnect=True)[pipe.prefix:] == data[read_size:]


def test_repeated_reconnect_keeps_exact_partial_packet(resv):
    packet = bytearray(ts(256, 0))
    pending = packet
    prefix = 0
    with ExitStack() as stack:
        for count in (7, 0, 93, 88):
            left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
            stack.enter_context(left)
            stack.enter_context(right)
            reader, writer = os.pipe()
            with os.fdopen(writer, "wb") as output:
                socket.send_fds(right, [b"P"], [output.fileno()])
            pipe = resv.RelayPipe(left, False)
            stack.callback(pipe.close)
            assert right.recv(10) == b"P"
            pipe.prefix = prefix
            with os.fdopen(reader, "rb", buffering=0) as stream:
                assert pipe.send(pending) == 188
                assert stream.read(count) == packet[prefix:prefix + count]
            pending = pipe.unread(reconnect=True)
            prefix += count
            assert pipe.prefix == prefix % 188
        assert not pending


def test_pipe_validation(resv):
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    reader, writer = os.pipe()
    with left, right, os.fdopen(writer, "wb") as out, os.fdopen(reader, "rb") as inp, ExitStack() as stack:
        socket.send_fds(right, [b"P"], [inp.fileno()])
        with pytest.raises(ValueError, match="write-only"):
            resv.RelayPipe(left, True)
        socket.send_fds(right, [b"P"], [out.fileno()])
        pipe = resv.RelayPipe(left, True)
        stack.callback(pipe.close)
        with pytest.raises(ValueError, match="reader"):
            pipe.unread()
        data = bytearray(ts(256, 9))
        assert pipe.send(data) == 376
        assert os.read(reader, 376)[188:] == ts(256, 9)
        # A large video PES can delay the first audio packet past 256 KiB.
        for _ in range(100):
            video = bytearray(ts(256, 10) * 16)
            assert pipe.send(video) == len(video)
            assert os.read(reader, len(video)) == video
        audio = bytearray(ts(257, 1))
        assert pipe.send(audio) == 376
        assert os.read(reader, 376)[188:] == ts(257, 1)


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


def test_retry_only_before_first_bridge_message(resv, monkeypatch):
    monkeypatch.setenv("RESV_CHANNEL_ID", "123")
    start = Mock(side_effect=[ConnectionRefusedError(), b"", b"Dhello\n"])
    monkeypatch.setattr(resv, "start_bridge", start)
    with pytest.raises(OSError):
        resv.run_dispatcharr_input()
    assert start.call_count == 3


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


def test_stream_info_replay_only_on_same_source(resv):
    diagnostics = resv.BridgeDiagnostics()
    diagnostics.send("Input #0\n", header=True)
    same = Mock()
    diagnostics.attach(same)
    same.send.assert_called_once_with(b"DInput #0\n", socket.MSG_DONTWAIT)
    changed = Mock()
    diagnostics.attach(changed, same_source=False)
    diagnostics.send("Input #0\n", header=True)
    changed.send.assert_not_called()


def test_switch_with_backlogged_pipe(resv, bridges, stream, rotation, tmp_path):
    """A killed input leaves both unread pipe data and unsent worker data."""
    listener, connect = bridges
    rotation.flushes_packets = True
    stream.diagnostics = resv.BridgeDiagnostics()
    rotation.api.status.return_value["buffer_index"] = 1  # a very short published block
    source = tmp_path / "feed.ts"
    data = b"".join(ts(256, i % 16, i % 251) for i in range(8192))
    source.write_bytes(data)

    def transfer(peer):
        assert peer.recv(10) == b"P"
        r, w = os.pipe()
        with os.fdopen(w, "wb") as writer:
            socket.send_fds(peer, [b"P"], [writer.fileno()])
        return os.fdopen(r, "rb", buffering=0)

    peer = connect()
    link, _, _ = resv.accept_bridge(listener)
    reader = os.open(source, os.O_RDONLY)
    relay = threading.Thread(target=resv.relay_bridges, args=(listener, link, reader, stream, rotation), daemon=True)
    relay.start()
    try:
        with transfer(peer) as pipe:
            assert select_ready(pipe)
            stream.diagnostics.send("Input #0\n", header=True)
            assert peer.recv(100) == b"DInput #0\n"
            # Only seven whole packets are published. Drop the partial eighth.
            assert pipe.read(188 * 7 + 91) == data[:188 * 7 + 91]
        peer.close()
        output = bytearray()
        replacement = connect()
        with transfer(replacement) as pipe:
            assert rotation.attached.wait(2)
            stream.diagnostics.send("Input #0\n", header=True)
            stream.diagnostics.send("frame=1 speed=1x\n")
            assert replacement.recv(100) == b"Dframe=1 speed=1x\n"
            while select_ready(pipe):
                piece = pipe.read(8192)
                if not piece:
                    break
                output.extend(piece)
        assert output[:6] == b"\x47\x01\x00\x26\xb7\x80"
        assert output[188:] == data[188 * 7:]
    finally:
        stream.shutdown()
        relay.join(timeout=2)
    assert not relay.is_alive()


def select_ready(pipe):
    return bool(select.select([pipe], [], [], 2)[0])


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
