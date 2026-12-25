"""Opt-in failover policy. No credentials, provider or Dispatcharr needed."""
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def case(resv):
    api = Mock()
    state = {"started_at": 10, "buffer_index": 0, "stream_id": 1, "client_count": 1, "state": "active"}
    api.status.return_value = state
    api.sources.return_value = ([1, 2, 3], {1: "a", 2: "b", 3: "c"})
    rotation = resv.Rotation(api, state)
    stop = threading.Event()
    stop.wait = Mock(return_value=False)
    upstream = SimpleNamespace(url="a", ua="agent", stop=stop)

    def switch(target):
        assert rotation.expected == target
        state["stream_id"] = target
        rotation.replacement = target, f"resolved-{target}", "selected-agent"
        rotation.attached.set()

    api.switch.side_effect = switch
    return rotation, upstream, api, state


@pytest.mark.parametrize(("tried", "expected"), [(1, [2, 3, 1]), (2, [3, 1, 2])])
def test_only_confirmed_backup_changes_priority(case, tried, expected):
    rotation, upstream, api, state = case
    for _ in range(tried):
        assert rotation.advance(upstream)
        assert upstream.url == f"resolved-{state['stream_id']}"
        assert upstream.ua == "selected-agent"
        api.save.assert_not_called()
    rotation.confirmed()
    rotation.confirmed()
    api.save.assert_called_once_with(expected)
    assert rotation.failed == []


def test_exhausted_candidates_do_not_persist_a_failure(case):
    rotation, upstream, api, _ = case
    assert rotation.advance(upstream)
    assert rotation.advance(upstream)
    assert not rotation.advance(upstream)
    assert not rotation.failed
    rotation.confirmed()
    api.save.assert_not_called()
    assert not upstream.stop.is_set()


@pytest.mark.parametrize("eligible", [{1: "a"}, {1: "a", 2: "a"}, {}])
def test_no_distinct_candidate_retries_same_source(case, eligible):
    rotation, upstream, api, _ = case
    api.sources.return_value = ([1, 2], eligible)
    assert not rotation.advance(upstream)
    assert upstream.url == "a"
    api.switch.assert_not_called()
    api.save.assert_not_called()


@pytest.mark.parametrize("has_backup", [True, False])
def test_metadata_only_switch_skips_resolved_duplicate(case, has_backup):
    rotation, upstream, api, state = case
    switch = api.switch.side_effect
    if not has_backup:
        api.sources.return_value = ([1, 2], {1: "a", 2: "b"})

    def metadata_only(target):
        if target == 2:
            state.update(stream_id=2, url=upstream.url)
        else:
            switch(target)

    api.switch.side_effect = metadata_only
    assert rotation.advance(upstream) == has_backup
    assert not upstream.stop.is_set()
    assert rotation.current == (3 if has_backup else 2)
    rotation.confirmed()
    if has_backup:
        api.save.assert_called_once_with([3, 1, 2])
    else:
        api.save.assert_not_called()


def test_duplicate_of_failed_url_moves_behind_working_feed(case):
    rotation, upstream, api, _ = case
    api.sources.return_value = ([1, 2, 3], {1: "a", 2: "a", 3: "c"})
    assert rotation.advance(upstream)
    api.switch.assert_called_once_with(3)
    rotation.confirmed()
    api.save.assert_called_once_with([3, 1, 2])


def test_manual_switch_during_drain_wait(case):
    rotation, upstream, api, state = case

    def manual(delay):
        assert delay == 0.35
        assert rotation.expected is None
        state["stream_id"] = 3
        rotation.external = True
        rotation.replacement = 3, "manual", "agent"
        rotation.attached.set()

    upstream.stop.wait.side_effect = manual
    assert rotation.advance(upstream)
    assert rotation.external
    upstream.stop.wait.side_effect = None
    assert rotation.advance(upstream)
    assert upstream.url == "manual"
    assert not rotation.failed
    api.switch.assert_called_once_with(2)


@pytest.mark.parametrize("code", [404, 502])
def test_busy_profile_is_skipped_without_demotion(case, resv, code):
    rotation, upstream, api, _ = case
    switch = api.switch.side_effect

    def reject_b(target):
        if target == 2:
            raise resv.ApiFailure(code)
        switch(target)

    api.switch.side_effect = reject_b
    assert rotation.advance(upstream)
    assert upstream.url == "resolved-3"
    rotation.confirmed()
    api.save.assert_called_once_with([2, 3, 1])


@pytest.mark.parametrize("change", ["edit", "new_tune", "manual", "detached"])
def test_stale_confirmation_cannot_mutate_channel(case, change):
    rotation, upstream, api, state = case
    assert rotation.advance(upstream)
    if change == "edit":
        api.sources.return_value = ([1, 3, 2, 4], {})
    elif change == "new_tune":
        state["started_at"] += 1
    elif change == "manual":
        state["stream_id"] = 3
    else:
        rotation.detached.set()
    rotation.confirmed()
    api.save.assert_not_called()


@pytest.mark.parametrize("when", ["before", "sources", "status"])
def test_manual_source_change_is_not_a_failure(case, when):
    rotation, upstream, api, state = case

    def manual():
        rotation.external = True
        rotation.replacement = 3, "manual", "agent"
        rotation.attached.set()
        state["stream_id"] = 3
        return state if when == "status" else api.sources.return_value

    if when == "before":
        manual()
    else:
        getattr(api, when).side_effect = manual
    assert rotation.advance(upstream)
    assert not upstream.stop.is_set()
    assert upstream.url == "manual"
    assert rotation.needs_probe
    rotation.confirmed()
    api.switch.assert_not_called()
    api.save.assert_not_called()


@pytest.mark.parametrize("change", [{"client_count": 0}, {"state": "stopping"}, {"started_at": 11}, {"stream_id": 2}])
def test_shutdown_or_changed_owner_cancels_switch(case, change):
    rotation, upstream, api, state = case
    state.update(change)
    assert not rotation.advance(upstream)
    assert upstream.stop.is_set()
    api.switch.assert_not_called()


def test_manual_switch_during_admission_keeps_fetcher(resv, stream, case, monkeypatch):
    rotation, _, api, state = case
    up = resv.SwitchingUpstream("http://offline", "ua", stream.reservoir, stream.parser, stream.stop)
    up.rotation = rotation
    calls = []

    def admit(*args):
        calls.append(up.url)
        if len(calls) == 1:
            state["stream_id"] = 2
            rotation.external = True
            rotation.replacement = 2, "http://replacement", "ua"
            rotation.attached.set()
            raise resv.AssignmentChanged("changed")
        raise resv.ProfileUnavailable("full")

    monkeypatch.setattr(resv.ProfileGuard, "admit", admit)
    monkeypatch.setattr(up.stop, "wait", Mock(return_value=False))
    up.run()
    assert calls == ["http://offline", "http://replacement"]
    api.switch.assert_not_called()
    api.save.assert_not_called()


def test_lost_switch_reply_never_reopens_old_url(case):
    rotation, upstream, api, _ = case
    api.switch.side_effect = TimeoutError
    assert not rotation.advance(upstream)
    assert upstream.stop.is_set()
    api.save.assert_not_called()


def test_stop_during_single_source_retry(case):
    rotation, upstream, api, state = case
    api.sources.return_value = ([1], {1: "a"})
    state["client_count"] = 0
    assert not rotation.advance(upstream)
    assert upstream.stop.is_set()
    api.switch.assert_not_called()


def test_keep_playing_when_order_write_fails(case):
    rotation, upstream, api, _ = case
    assert rotation.advance(upstream)
    api.save.side_effect = TimeoutError
    rotation.confirmed()
    assert not upstream.stop.is_set() and not rotation.failed


def test_no_double_replay_across_two_switches(resv):
    tail = resv.OutputTail()
    chunk = b"x" * (188 * 1361)
    suffix = b"y" * 188
    tail.record(chunk + suffix)
    assert tail.rewind({"buffer_index": 6}, 5) == suffix
    tail.record(suffix + chunk[188:])
    assert tail.rewind({"buffer_index": 7}, 5) == b""


@pytest.mark.parametrize("state", [
    {"buffer_index": 4}, {"buffer_index": 6},
    {"buffer_index": 5, "buffer_stats": {"recent_chunk_sizes": [188]}},
])
def test_reject_unknown_chunk_boundaries(resv, state):
    tail = resv.OutputTail()
    tail.record(bytes(188))
    with pytest.raises(ValueError):
        tail.rewind(state, 5)


def test_reject_shared_key_file(resv, tmp_path, monkeypatch):
    key = tmp_path / "dispatcharr.key"
    key.write_text("lab")
    key.chmod(0o644)
    monkeypatch.setenv("RESV_API_KEY_FILE", str(key))
    with pytest.raises(PermissionError):
        resv.Dispatcharr("1")


def test_unusable_replacement_never_enters_reservoir(resv, stream):
    up = resv.SwitchingUpstream("http://offline", "ua", stream.reservoir, stream.parser, stream.stop)
    up.probe = resv.TsParser()
    up.rotation = Mock()
    up.pending = bytearray()
    up.pass_on((b"\x47\x1f\xff\x10" + b"\xff" * 184) * 500)
    assert stream.reservoir.in_total == 0
    up.rotation.confirmed.assert_not_called()


@pytest.mark.parametrize("service,video,audio,positions,tags", [
    (2, 512, 513, (0, 1), (1, 2)), (2, 256, 513, (0, 1), (1, 2)), (2, 512, 257, (0, 1), (1, 2)),
    (1, 512, 513, (1, 0), (1, 2)), (1, 512, 513, (0, 1), (3, 4)),
])
def test_reject_unmapped_backup_before_promotion(resv, stream, service, video, audio, positions, tags):
    up = resv.SwitchingUpstream("http://offline", "ua", stream.reservoir, stream.parser, stream.stop)
    up.rotation = Mock()
    up.pending = bytearray()
    up.parser.service_id = 1
    up.parser.track_positions = (0, 1)
    up.parser.component_tags = (1, 2)
    up.parser.video.pid, up.parser.audio.pid = 256, 257
    up.probe = resv.TsParser()
    up.probe.service_id = service
    up.probe.track_positions = positions
    up.probe.component_tags = tags
    up.probe.video.pid, up.probe.audio.pid = video, audio
    up.probe.first_rap = 0
    up.probe.cum_pcr = 1
    with pytest.raises(ValueError, match="incompatible service or track mapping"):
        up.pass_on(bytes(188))
    assert not stream.reservoir.in_total
    up.rotation.confirmed.assert_not_called()


@pytest.mark.parametrize("suffix", [b"M3U", b"M3U\nhttp://example.invalid/segment.ts\n"])
def test_split_playlist_never_reaches_buffer(resv, stream, suffix):
    up = resv.SwitchingUpstream("http://offline", "ua", stream.reservoir, stream.parser, stream.stop)
    up.rotation = Mock()
    response = Mock()
    response.read1.side_effect = [b"#EXT", suffix, b""]
    up.drain(response)
    assert up.arrived_total == stream.reservoir.in_total == 0


def test_incremental_reads_keep_packet_alignment(resv, stream):
    up = resv.SwitchingUpstream("http://offline", "ua", stream.reservoir, stream.parser, stream.stop)
    up.rotation = Mock()
    data = (b"\x47\x1f\xff\x10" + b"\xff" * 184) * 5
    response = Mock()
    response.read1.side_effect = [data[:7], data[7:602], data[602:], b""]
    up.drain(response)
    response.read.assert_not_called()
    assert up.parsed_total == stream.reservoir.in_total == len(data)
    assert b"".join(stream.reservoir.chunks) == data


def test_low_reserve_uses_silence_and_media_time(resv, stream):
    up = resv.SwitchingUpstream("http://offline", "ua", stream.reservoir, stream.parser, stream.stop)
    up.opened = 10
    up.last_arrival = 20
    up.cushion = (2, 0)
    assert not up.stalled(30.52)
    assert up.stalled(32)
    up.reservoir.put(bytes(188))
    assert not up.stalled(32)  # More media arrived while the output was blocked.
    assert up.stalled(45)  # The hard timeout still applies.
    up.cushion = (2, 188)
    assert up.stalled(32)
    up.cushion = (13, 188)
    assert not up.stalled(32)
    assert up.stalled(45)
    up.opened = 50  # elapsed time on the old source cannot trigger the new one
    assert not up.stalled(51)
    up.probe = resv.TsParser()
    up.last_arrival = 57
    assert up.stalled(58)  # bytes without a usable video start


def test_validation_deadline_survives_disabled_stall_watchdog(resv, stream, monkeypatch):
    monkeypatch.setattr(resv, "STALL_S", 0)
    up = resv.SwitchingUpstream("http://offline", "ua", stream.reservoir, stream.parser, stream.stop)
    up.opened = up.last_arrival = 10
    up.cushion = (0, 0)
    assert not up.stalled(60)
    up.probe = resv.TsParser()
    assert up.stalled(18)


def test_reader_waiting_for_space_is_not_a_stall(resv, stream, monkeypatch):
    up = resv.SwitchingUpstream("http://offline", "ua", stream.reservoir, stream.parser, stream.stop)
    up.opened = 10
    up.last_arrival = 10
    up.processing = True
    monkeypatch.setattr(resv, "MAX_BYTES", 188)
    up.reservoir.put(bytes(188))
    assert not up.stalled(40)
    up.reservoir.take(timeout=0)
    assert not up.reservoir.full
    assert not up.stalled(40)
    up.last_arrival = 40
    up.processing = False
    assert not up.stalled(41)
    assert up.stalled(65)


def test_dry_exit_allows_bounded_silent_feed_switch(resv, stream, case, monkeypatch):
    rotation, _, api, _ = case
    up = resv.SwitchingUpstream("http://offline", "ua", stream.reservoir, stream.parser, stream.stop)
    stream.upstream = up
    up.rotation = rotation
    up.opened = up.last_arrival = 10
    stream.reservoir.last_ingest = 10
    up.cushion = (0, 0)
    up.response = Mock()
    stream.parser.cum_pcr = 10
    monkeypatch.setattr(resv, "DRY_EXIT_S", 12)
    monkeypatch.setattr(resv.time, "monotonic", lambda: 22)
    assert up.stalled(22)
    assert stream.dry_exit_due() is None
    up.force.set()
    up.response = None
    assert stream.dry_exit_due() is None
    monkeypatch.setattr(up.stop, "wait", Mock(return_value=False))
    assert rotation.advance(up)
    up.force.clear()
    monkeypatch.setattr(resv.time, "monotonic", lambda: 26)
    assert stream.dry_exit_due() is None
    monkeypatch.setattr(resv.time, "monotonic", lambda: 60)
    up.last_arrival = 59  # Rejected bytes never entered the reservoir.
    assert stream.dry_exit_due() is None
    assert rotation.advance(up)
    monkeypatch.setattr(resv.time, "monotonic", lambda: 63)
    assert stream.dry_exit_due() == 53
    rotation.failed.clear()
    api.sources.return_value = ([2], {2: up.url})
    assert not rotation.advance(up)
    monkeypatch.setattr(resv.time, "monotonic", lambda: 26)
    assert stream.dry_exit_due() == 16
