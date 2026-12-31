"""Opt-in failover policy. No credentials, provider or Dispatcharr needed."""
import threading
from collections import deque
from pathlib import Path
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
def test_winner_precedes_busy_profile_and_failed_feed_is_last(case, resv, code):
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
    api.save.assert_called_once_with([3, 2, 1])


@pytest.mark.parametrize("change", ["edit", "new_tune", "manual", "detached", "no_clients", "external"])
def test_stale_confirmation_cannot_mutate_channel(case, change):
    rotation, upstream, api, state = case
    assert rotation.advance(upstream)
    if change == "edit":
        api.sources.return_value = ([1, 3, 2, 4], {})
    elif change == "new_tune":
        state["started_at"] += 1
    elif change == "manual":
        state["stream_id"] = 3
    elif change == "no_clients":
        state["client_count"] = 0
    elif change == "external":
        rotation.external = True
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


@pytest.mark.parametrize("stage", ["sources", "status", "buffering", "server", "write", "lost-reply"])
def test_promotion_rechecks_after_temporary_failure(case, resv, stage, monkeypatch):
    rotation, upstream, api, state = case
    assert rotation.advance(upstream)
    now = 40.0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)
    if stage == "buffering":
        state["state"] = "buffering"
    elif stage == "server":
        api.status.side_effect = resv.ApiFailure(503)
    elif stage in ("write", "lost-reply"):
        api.save.side_effect = TimeoutError
    else:
        getattr(api, stage).side_effect = TimeoutError
    rotation.confirmed()
    assert not upstream.stop.is_set()
    assert rotation.failed == [1]
    # Don't hammer the API for each packet. A timed-out PATCH may have landed.
    state["state"] = "active"
    api.sources.side_effect = api.status.side_effect = api.save.side_effect = None
    if stage == "lost-reply":
        api.sources.return_value = ([2, 3, 1], {})
    api.reset_mock()
    for _ in range(20):
        rotation.confirmed()
    api.sources.assert_not_called()
    now += 5
    rotation.confirmed()
    rotation.confirmed()
    assert not rotation.failed
    api.sources.assert_called_once()
    if stage == "lost-reply":
        api.save.assert_not_called()
    else:
        api.save.assert_called_once_with([2, 3, 1])


@pytest.mark.parametrize("change", ["order", "session", "manual", "viewers", "detached", "channel", "denied"])
def test_promotion_cancels_stale_retry(case, resv, change, monkeypatch):
    rotation, upstream, api, state = case
    assert rotation.advance(upstream)
    now = 40.0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)
    state["state"] = "buffering"
    rotation.confirmed()
    assert rotation.failed == [1]
    state["state"] = "active"
    if change == "order":
        api.sources.return_value = ([1, 3, 2], {})
    elif change == "session":
        state["started_at"] += 1
    elif change == "manual":
        rotation.external = True
    elif change == "viewers":
        state["client_count"] = 0
    elif change == "detached":
        rotation.detached.set()
    elif change == "channel":
        state["stream_id"] = 3
    else:
        api.sources.side_effect = resv.ApiFailure(403)
    now += 5
    rotation.confirmed()
    assert not rotation.failed
    api.save.assert_not_called()


@pytest.mark.parametrize("during", ["sources", "status", "trickle"])
def test_new_media_during_final_lookup(resv, trickle, monkeypatch, during):
    up, api, state = trickle
    state.update(state="active", cushion_remaining=4)
    now = 0.0
    up.parser.cum_pcr = 30
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)

    def tick(dt):
        nonlocal now
        now += dt
        up.cushion = (up.parser.cum_pcr - now, up.reservoir.in_total, now)
        return up.force.is_set() or now > 14

    def lookup(*, timeout):
        nonlocal now
        now += 0.15
        up.parser.cum_pcr += 0.02 if during == "trickle" else now
        up.reservoir.put(bytes(188 * 16))
        # Pacer sampled the refill before the API returned. No pending bytes.
        up.cushion = (up.parser.cum_pcr - now, up.reservoir.in_total, now)
        return api.sources.return_value if during == "sources" else state

    up.stop.wait = Mock(side_effect=tick)
    if during == "sources":
        api.sources.side_effect = lookup
    else:
        api.status.side_effect = lambda **kw: state if api.status.call_count == 1 else lookup(**kw)
    up.watch_analysis()
    assert api.sources.called
    assert up.force.is_set() == (during == "trickle")
    assert resv.abort_read.called == (during == "trickle")
    if during != "trickle":
        assert "decision=cancel" in Path(resv.LOG_FILE).read_text()


@pytest.mark.parametrize("fault", [False, True])
def test_deferred_promotion_still_requires_healthy_media(resv, case, monkeypatch, fault):
    rotation, upstream, api, state = case
    assert rotation.advance(upstream)
    stream = resv.Stream(upstream.url, upstream.ua, rotation=rotation)
    up = stream.upstream
    assert isinstance(up, resv.SwitchingUpstream)
    up.response = Mock()
    up.ingest = Mock()  # supply parsed clock samples directly
    now = 0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)
    up.parser.video.last = 0
    up.candidate = resv.BackupHealth(now, up.parser)
    state["state"] = "buffering"

    def supply(t):
        nonlocal now
        now = t
        up.parser.cum_pcr = now
        up.parser.video.last = now * 90000
        up.released_s = now - 5
        up.pass_on(bytes(188))

    for t in (6, 12, 18, 24, 30):
        supply(t)
    assert up.candidate and rotation.failed == [1]
    api.save.assert_not_called()
    state["state"] = "active"
    if fault:
        up.parser.cc_errors += 1
    supply(31)
    api.save.assert_not_called()
    supply(36)
    if fault:
        api.save.assert_not_called()
        for t in (42, 48, 54, 60):
            supply(t)
        api.save.assert_not_called()
        supply(61)
    assert up.candidate is None and not rotation.failed
    api.save.assert_called_once_with([2, 3, 1])


@pytest.mark.parametrize("block", [None, "no-viewer", "buffering", "content", "changed-order"])
def test_stable_exception_saves_only_after_rechecking_session(resv, case, monkeypatch, block):
    rotation, upstream, api, state = case
    assert rotation.advance(upstream)
    up = resv.Stream(upstream.url, upstream.ua, rotation=rotation).upstream
    up.response = Mock()
    up.ingest = Mock()
    up.promotion_allowed = Mock(return_value=True)
    resv.PROMOTE_S = 300
    now = 0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)
    up.parser.video.last = 0
    up.candidate = resv.BackupHealth(now, up.parser, rotation.current)

    def supply(t):
        nonlocal now
        now = t
        media = t + (1.2 if t == 120 else 0)
        up.parser.cum_pcr = media
        up.parser.video.last = round(media * 90000)
        up.released_s = media - 20
        up.pass_on(bytes(188))

    for t in range(6, 330, 6):
        supply(t)
    assert up.candidate.stable_times[0] == 300
    api.save.assert_not_called()
    if block == "no-viewer":
        state["client_count"] = 0
    elif block == "buffering":
        state["state"] = "buffering"
    elif block == "content":
        up.promotion_allowed.return_value = False
    elif block == "changed-order":
        api.sources.return_value = ([3, 2, 1], {1: "a", 2: "b", 3: "c"})
    supply(330)
    if block:
        api.save.assert_not_called()
    else:
        api.save.assert_called_once_with([2, 3, 1])
        assert up.candidate is None


@pytest.mark.parametrize("defer", [False, True])
def test_shadow_hold_follows_recovery_without_new_priority_requests(case, resv, monkeypatch, defer):
    rotation, upstream, api, state = case
    assert rotation.advance(upstream)
    up = resv.Stream(upstream.url, upstream.ua, rotation=rotation).upstream
    up.response = Mock()
    up.ingest = Mock()
    up.promotion_allowed = Mock(return_value=True)
    up.parser.video.last = 0
    up.candidate = resv.BackupHealth(0, up.parser, rotation.current)
    logs = []
    monkeypatch.setattr(resv, "log", lambda m, **kw: logs.append(m))
    now = 0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)

    def supply(t, reserve):
        nonlocal now
        now = t
        up.parser.cum_pcr = t
        up.parser.video.last = t * 90000
        up.released_s = t - reserve
        up.pass_on(bytes(188))

    if defer:
        state["state"] = "buffering"
    for t in range(6, 31, 6):
        supply(t, 20 - t * .005)
    assert any("would=hold" in m for m in logs)
    if defer:
        assert up.candidate is not None and up.trend_followup is None
        api.save.assert_not_called()
        state["state"] = "active"
        supply(36, 19.82)
    api.save.assert_called_once_with([2, 3, 1])
    assert up.candidate is None and up.trend_followup is not None
    api.reset_mock()
    up.promotion_allowed.return_value = False
    for t in range(now + 6, 85, 6):
        supply(t, 22)
    assert up.trend_followup is not None
    up.promotion_allowed.return_value = True
    supply(90, 22)
    assert up.trend_followup is None
    assert any("would=promote" in m and "extra_wait=60.00s" in m for m in logs)
    assert not api.mock_calls
    assert not up.stop.is_set() and not up.force.is_set()


def test_shadow_followup_explains_recovered_reserve_while_delivery_is_behind(case, resv, monkeypatch):
    rotation, upstream, api, _ = case
    assert rotation.advance(upstream)
    up = resv.Stream(upstream.url, upstream.ua, rotation=rotation).upstream
    up.response = Mock()
    up.promotion_allowed = Mock(return_value=True)
    up.parser.video.last = 0
    up.candidate = resv.BackupHealth(0, up.parser, rotation.current)
    logs = []
    monkeypatch.setattr(resv, "log", lambda m, **kw: logs.append(m))
    for now in range(6, 61, 6):
        media = now if now <= 30 else now - 1.8
        up.parser.cum_pcr = media
        up.parser.video.last = round(media * 90000)
        up.released_s = media - (20 - now * .005 if now <= 30 else 21)
        up.check_promotion(now)
    api.save.assert_called_once_with([2, 3, 1])
    assert up.candidate is None and up.trend_followup is not None
    wait, = [msg for msg in logs if "shadow would=wait" in msg]
    assert "reason=delivery-deficit" in wait and "loss_ms_30s=" in wait
    assert "reserve_drop_ms_30s=0.0" in wait and "stream=2" in wait
    assert not any("promotion held" in msg and "reason=delivery-deficit" in msg for msg in logs)
    # At 66s the last on-time peak at 30s has left the 30s observation window.
    up.parser.cum_pcr = 64.2
    up.parser.video.last = round(64.2 * 90000)
    up.released_s = 64.2 - 21
    up.check_promotion(66)
    assert up.trend_followup is None and "would=promote" in logs[-1]
    api.save.assert_called_once_with([2, 3, 1])


def test_shadow_rebuild_after_bursts_never_writes_twice(case, resv, monkeypatch):
    rotation, upstream, api, _ = case
    assert rotation.advance(upstream)
    resv.PROMOTE_S = 300
    up = resv.Stream(upstream.url, upstream.ua, rotation=rotation).upstream
    up.response = Mock()
    up.promotion_allowed = Mock(return_value=True)
    up.parser.video.last = 0
    up.candidate = resv.BackupHealth(0, up.parser, rotation.current)
    logs = []
    monkeypatch.setattr(resv, "log", lambda m, **kw: logs.append(m))

    def refill(now, reserve):
        up.parser.cum_pcr = now + reserve
        up.parser.video.last = round(up.parser.cum_pcr * 90000)
        up.released_s = now
        up.check_promotion(now)

    # The spike keeps delivery behind until 366s. The troughs recover
    # earlier than the highs, so the selected refills still look worse.
    for now in range(6, 60, 6):
        refill(now, 20)
    refill(60, 22)
    for now in range(66, 246, 6):
        refill(now, 17.75 if now % 12 else 20.875)
    for now in range(246, 366, 6):
        refill(now, 19.5 if now % 12 else 20.125)
    api.save.assert_not_called()
    for now in range(366, 396, 6):
        refill(now, 20.5)
        api.save.assert_called_once_with([2, 3, 1])
        assert up.candidate is None and up.trend_followup is not None
    assert any("would=hold reason=refill-trend" in m and "recovery=first" in m for m in logs)

    refill(396, 20.875)
    assert up.trend_followup is None
    assert "would=promote reason=reserve-rebuilt" in logs[-1] and "extra_wait=30.00s" in logs[-1]
    assert "deficit_ms=0.0" in logs[-1] and "first_reserve=20.50s" in logs[-1]
    api.save.assert_called_once_with([2, 3, 1])


def test_promotion_backoff_resets_on_new_source(case, resv, monkeypatch):
    rotation, upstream, api, state = case
    assert rotation.advance(upstream)
    state["state"] = "buffering"
    now = 10.0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)
    api.reset_mock()
    for calls, delay in enumerate((5, 10, 20, 30, 30), 1):
        rotation.confirmed()
        now += delay - 0.01
        rotation.confirmed()
        assert api.status.call_count == calls
        if calls < 5:
            now += 0.01
    api.save.assert_not_called()
    state["state"] = "active"
    assert rotation.advance(upstream)
    rotation.confirmed()
    api.save.assert_called_once_with([3, 1, 2])


def test_failed_probe_is_repeated_on_retry(resv, case, monkeypatch):
    rotation, upstream, api, _ = case
    assert rotation.advance(upstream)
    up = resv.Stream(upstream.url, upstream.ua, rotation=rotation).upstream
    up.guard = Mock()
    monkeypatch.setattr(resv.urllib.request, "urlopen", Mock(return_value=SimpleNamespace()))
    up.open_source(None)
    probe = up.probe
    assert probe is not None
    up.pass_on(bytes(188))
    assert up.pending
    up.open_source(None)
    assert up.probe is not None and up.probe is not probe and not up.pending
    assert not up.reservoir.bytes
    api.save.assert_not_called()


def test_keep_playing_when_order_write_fails(case):
    rotation, upstream, api, _ = case
    assert rotation.advance(upstream)
    api.save.side_effect = ValueError("invalid order")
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


@pytest.fixture
def trickle(resv, stream, case, monkeypatch):
    rotation, _, api, state = case
    up = resv.SwitchingUpstream("a", "agent", stream.reservoir, stream.parser, stream.stop)
    up.rotation = rotation
    up.response = Mock()
    up.opened = 10
    up.last_arrival = 29.8
    up.cushion = (0.0, 0)
    state.update(url="a", state="buffering", cushion_remaining=0.0)
    monkeypatch.setattr(resv, "abort_read", Mock())
    return up, api, state


@pytest.fixture
def startup(resv, trickle, monkeypatch):
    up, api, state = trickle
    state.update(state="active", cushion_remaining=3.0)
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(resv.time, "monotonic", lambda: clock.now)
    monkeypatch.setattr(resv.urllib.request, "urlopen", Mock(return_value=up.response))
    up.guard = Mock()
    up.parser.video.last = 0
    up.parser.cum_pcr = 2.1
    up.rotation.last_write = 0.0
    up.last_arrival = 0.0

    def watch(step=None, *, until=12, prefill=0):
        up.response = up.open_source(None)
        clock.now = prefill

        def tick(dt):
            if up.force.is_set() or clock.now >= until:
                return True
            clock.now += dt
            if step:
                step(clock.now)
            return False

        up.stop.wait = Mock(side_effect=tick)
        up.watch_analysis()
        api.save.assert_not_called()
        return Path(resv.LOG_FILE).read_text()

    return up, state, clock, watch


def test_startup_cold_burst_recovers_without_rotation(resv, startup):
    up, _, _, watch = startup
    assert (resv.STARTUP_WINDOW_S, resv.STARTUP_RECOVERY_S) == (10, 3)
    up.rotation.last_write = 3.17

    def refill(now):
        if now >= 7:
            up.parser.cum_pcr = 2.1 + 8 * (now - 6.8)
            up.rotation.last_write = now

    trace = watch(refill, prefill=3)
    assert trace.count("reason=defer ") == 1
    # The burst cancels the cut, but no usable reserve was measured in this trace.
    assert "reason=recovery_elapsed" in trace and "decision=startup_defer" in trace
    assert "decision=switch" not in trace
    resv.abort_read.assert_not_called()
    assert up.startup is None


@pytest.mark.parametrize(("window", "grace", "prefill", "expected", "reason"), [
    (10, 3, 0, 4.5, "recovery_elapsed"),
    (10, 1, 0, 2.5, "recovery_elapsed"),
    (4, 3, 2, 4, "window_elapsed"),
    (2, 3, 2, 3.5, "window_elapsed"),
    (10, 0, 0, 1.5, None),
    (0, 3, 0, 1.5, None),
])
def test_startup_deadline_never_slides(resv, startup, monkeypatch, window, grace, prefill, expected, reason):
    up, _, clock, watch = startup
    monkeypatch.setattr(resv, "STARTUP_WINDOW_S", window)
    monkeypatch.setattr(resv, "STARTUP_RECOVERY_S", grace)

    def trickling(now):
        up.last_arrival = up.rotation.last_write = now

    trace = watch(trickling, prefill=prefill)
    assert clock.now == expected
    assert "decision=switch" in trace
    if reason:
        assert f"reason={reason}" in trace
    else:
        assert "failover: startup " not in trace
    resv.abort_read.assert_called_once_with(up.response)


@pytest.mark.parametrize("recovering", [True, False])
def test_tsn1_late_burst_while_video_keeps_playing(resv, startup, recovering):
    up, _, _, watch = startup
    # PCR progression from the TSN1 slowdown, then slow playback until
    # the delayed burst. Video times model the same moving clock.
    observed = [3.22, 3.52, 3.72, 3.82, 4, 4.32, 5.02, 5.72, 6.22, 6.72, 7.02,
                7.42, 7.72, 8, 8.22, 8.62, 9.22, 9.92, 10.22, 10.42, 10.72, 11.22]

    def tick(now):
        idx = round((now - 2) * 2)
        pcr = observed[idx] if idx < len(observed) else 11.22 + (now - 12.5) * .75
        if recovering and now >= 8:
            # Periodic catch-up rather than a sustained 0.75x with zero reserve.
            pcr += .55 * (1 + int((now - 8) / 2))
        if now >= 18.5:
            pcr += 24
            up.cushion = (18, 0, now)
            if up.startup:
                up.startup.measure(SimpleNamespace(released_s=12, cush=18), 0)
        up.parser.cum_pcr = pcr
        up.parser.video.last = round(90000 * pcr)
        up.rotation.last_write = now - .05

    trace = watch(tick, prefill=1.5, until=19)
    assert trace.count("reason=adaptive ") == 1
    assert "media_rate=" in trace and "adaptive_cap=20s" in trace
    if recovering:
        assert "reason=reserve_ready" in trace
        assert "decision=switch" not in trace and up.startup is None
        resv.abort_read.assert_not_called()
    else:
        assert "reason=no_catchup" in trace and "decision=switch" in trace
        resv.abort_read.assert_called_once_with(up.response)


@pytest.mark.parametrize(("fault", "expected", "reason"), [
    ("deadline", 12, "adaptive_elapsed"),
    ("buffering", 7, "buffering"),
    ("no_output", 7.5, "output_idle"),
    ("no_video", 7, "media_slow"),  # the periodic check ends the extension before switch confirmation
    ("stuck_video", 7.5, "media_slow"),
    ("stuck_pcr", 7.5, "media_slow"),
    ("disabled", 6, "recovery_elapsed"),
    ("too_slow", 6, "recovery_elapsed"),
])
def test_adaptive_startup_is_bounded_and_requires_progress(resv, startup, fault, expected, reason):
    up, state, clock, watch = startup
    resv.STARTUP_ADAPTIVE_S = 0 if fault == "disabled" else 12
    resv.STARTUP_IDLE_MS = 1000
    resv.STARTUP_RATE_PCT = 80 if fault == "too_slow" else 50

    def tick(now):
        if fault != "no_output" or now < 7:
            up.rotation.last_write = now
        if fault != "stuck_pcr" or now < 7:
            # Real partial refills keep the extension eligible while these
            # independent clock, output and deadline safeguards are exercised.
            bursts = (5, 7.5, 10) if fault == "deadline" else (5,)
            up.parser.cum_pcr = 2 + now * .7 + .3 * sum(now >= t for t in bursts)
        if fault != "stuck_video" or now < 7:
            up.parser.video.last = round(now * .7 * 90000)
        if now >= 7:
            if fault == "buffering":
                state.update(state="buffering", cushion_remaining=0)
            if fault == "no_video":
                up.parser.video.last = None

    trace = watch(tick, until=15)
    assert ("reason=adaptive " in trace) == (expected > 6)
    assert f"reason={reason}" in trace and "decision=switch" in trace
    assert clock.now == pytest.approx(expected)
    resv.abort_read.assert_called_once_with(up.response)


def test_startup_media_rate_wrap_and_reordered_video(resv, parser):
    protection = resv.StartupProtection()
    parser.video.last = (1 << 33) - 45000
    assert protection.media_rate(0, parser) == 0
    parser.cum_pcr += 1
    parser.video.last = 45000
    assert protection.media_rate(1, parser) == pytest.approx(1)
    parser.video.last = (1 << 33) - 90000
    parser.cum_pcr += 1
    assert protection.media_rate(2, parser) == 0
    assert protection.progress == 1


def test_startup_uses_last_output_for_timeout_even_when_input_continues(resv, startup):
    up, _, clock, watch = startup
    up.rotation.last_write = 0.12
    up.parser.video.pid = 123
    trace = watch(lambda now: setattr(up, "last_arrival", now))
    assert "reason=output_idle" in trace
    assert clock.now == pytest.approx(4.62)  # includes half a second to finish a packet
    resv.abort_read.assert_called_once_with(up.response)


@pytest.mark.parametrize("problem", ["no_video", "no_output", "buffering", "empty_downstream"])
def test_startup_bypasses_deferral_on_confirmed_trouble(resv, startup, problem):
    up, state, clock, watch = startup
    if problem == "no_video":
        up.parser.video.last = None
    elif problem == "no_output":
        up.rotation.last_write = None
    else:
        state.update(state="buffering", cushion_remaining=0)
        if problem == "empty_downstream":
            up.parser.cum_pcr = 0
    trace = watch()
    assert "reason=defer" not in trace
    assert clock.now == (1 if problem == "empty_downstream" else 1.5)
    resv.abort_read.assert_called_once_with(up.response)


def test_startup_new_buffering_report_ends_grace_immediately(resv, startup):
    up, state, clock, watch = startup

    def buffering(now):
        if now >= 2:
            state.update(state="buffering", cushion_remaining=0)

    trace = watch(buffering)
    assert "reason=defer" in trace and "reason=buffering" in trace
    assert clock.now == 2
    resv.abort_read.assert_called_once_with(up.response)


def test_startup_latches_usable_reserve_between_polls(resv, startup):
    up, _, clock, watch = startup

    def peak(now):
        if now == 0.5:
            level = SimpleNamespace(released_s=2, cush=7.99)
            up.startup.measure(level, 0)
            assert not up.startup.filled  # three seconds still promised to the player
            level.cush = 8
            up.startup.measure(level, 0)
            level.cush = 0
            up.startup.measure(level, 0)

    trace = watch(peak)
    assert "reason=reserve_ready" in trace and "reason=defer" not in trace
    assert clock.now == 1.5
    resv.abort_read.assert_called_once_with(up.response)


@pytest.mark.parametrize(("loss", "cushion", "released", "recovered"), [
    (0.10, 0.50, 5, True),       # inclusive cutoffs
    (0.11, 0.50, 5, False),
    (0.00, 0.49, 5, False),
    (0.00, 0.00, 5, False),      # caught up, nothing banked
    (0.00, 2.49, 3, False),      # two seconds still promised to the player
    (0.09, 2.50, 3, True),
    (0.00, 4.00, None, False),   # no usable clock
    (0.80, 0.00, 5, False),
    (1.00, 1.00, 5, False),      # loss stopped growing
])
def test_startup_recovery_requires_usable_media_and_low_loss(startup, loss, cushion, released, recovered):
    up, _, _, watch = startup

    def tick(now):
        if now == 2:
            up.parser.cum_pcr += 1.5 - loss
            up.cushion = (cushion, 0, now)
            up.startup.measure(SimpleNamespace(released_s=released, cush=cushion), 0)

    trace = watch(tick, until=2)
    assert ("reason=recovered" in trace) == recovered
    assert (up.startup is None) == recovered
    assert "decision=switch" not in trace
    if recovered:
        assert "usable=0.50s" in trace
    else:
        assert up.startup.deferred == 1.5


@pytest.mark.parametrize(("after_dip", "expected"), [
    ([.68, .58, .31, .501, .80], 8.01),  # matches the logged East samples
    ([.61, .75, 1.01, 1.21, 1.60], 8.01),
    ([.61, .75, .22, 0, 0], None),       # another slowdown, then a real refill
])
def test_startup_east_empty_dip_preserves_only_original_deadline(resv, startup, after_dip, expected):
    up, _, clock, watch = startup
    # Reconstruct a first deferral at 5.01 s and an improvement at 5.51 s.
    # The first feed has no usable reserve at either point.
    losses = iter([0, .2, .55, .9, .8, *after_dip])

    def tick(now):
        loss = next(losses, 0)
        up.parser.cum_pcr = now - 2.61 - loss
        up.rotation.last_write = now - .43
        if now >= 7.5 and loss == 0:
            up.parser.cum_pcr += 2
            up.cushion = (1.0, 0, now)
            if up.startup:
                up.startup.measure(SimpleNamespace(released_s=5, cush=1.0), 0)

    trace = watch(tick, prefill=3.01, until=8.1)
    assert trace.count("reason=defer ") == 1
    assert "reason=defer age=5.01s" in trace
    assert "decision=cancel" in trace
    if expected is None:
        assert trace.count("decision=startup_defer") >= 2
        assert "reason=recovered age=7.51s" in trace
        resv.abort_read.assert_not_called()
    else:
        assert "reason=recovery_elapsed age=8.01s held=3.00s" in trace
        assert "reason=recovered" not in trace
        assert clock.now == pytest.approx(expected)
        resv.abort_read.assert_called_once_with(up.response)


def test_startup_recovery_cannot_buy_a_second_allowance(resv, startup):
    up, _, clock, watch = startup

    def full_recovery(now):
        if now == 2:
            up.parser.cum_pcr += 4
            up.cushion = (1.1, 0, now)
            up.startup.measure(SimpleNamespace(released_s=5, cush=1.1), 0)

    trace = watch(full_recovery)
    assert trace.count("reason=defer ") == 1 and "reason=recovered" in trace
    assert clock.now == 3
    resv.abort_read.assert_called_once_with(up.response)


@pytest.mark.parametrize("failed_open", [True, False])
def test_startup_never_rearms_on_a_second_attempt(resv, startup, failed_open):
    up, _, _, _ = startup
    if failed_open:
        resv.urllib.request.urlopen.side_effect = OSError
        with pytest.raises(OSError):
            up.open_source(None)
        resv.urllib.request.urlopen.side_effect = None
    else:
        up.open_source(None)
        assert up.startup is not None
    up.open_source(None)
    assert up.startup is None


@pytest.mark.parametrize("change", ["burst", "viewer", "alternative", "status_unavailable"])
def test_startup_rechecks_before_releasing_a_deferred_cut(resv, startup, change):
    up, state, clock, watch = startup
    api = up.rotation.api

    def status(**kwargs):
        if clock.now >= 2.5:
            if change == "burst":
                up.parser.cum_pcr += 5
            elif change == "viewer":
                state["client_count"] = 0
            elif change == "status_unavailable":
                raise OSError
        return state

    def advance(now):
        up.rotation.last_write = now
        if now >= 2.5 and change == "alternative":
            api.sources.return_value = ([1], {1: "a"})

    api.status.side_effect = status
    trace = watch(advance, until=6)
    assert "reason=defer" in trace
    assert "decision=switch" not in trace
    resv.abort_read.assert_not_called()


def test_startup_keeps_independent_stall_watchdog(resv, startup):
    up, _, clock, _ = startup
    up.open_source(None)
    clock.now = resv.FAILOVER_MIN_S
    assert up.startup is not None and up.stalled(clock.now)


def test_no_extra_startup_wait_by_default(resv, stream, trickle):
    up, _, _ = trickle
    stream.upstream = up
    up.stop.wait = Mock()
    assert resv.RESERVE_WAIT_S == 0
    stream.build_reserve()
    up.stop.wait.assert_not_called()


@pytest.mark.parametrize(("front", "rate", "expected"), [
    (20, 1.0, 1.5), (0, 0, 1.5), (35, 1.0, 0), (34, 2, 0.5),
])
def test_initial_reserve_is_bounded_and_accounts_for_headstart(resv, stream, trickle, monkeypatch,
                                                             front, rate, expected):
    up, api, _ = trickle
    stream.upstream = up
    now = 0.0
    monkeypatch.setattr(resv, "RESERVE_WAIT_S", 1.5)
    stream.parser.cum_pcr = front
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)

    def tick(dt):
        nonlocal now
        now += dt
        stream.parser.cum_pcr = front + rate * now
        return False

    up.stop.wait = Mock(side_effect=tick)
    stream.build_reserve()
    assert expected - 0.001 <= now <= expected + 0.051 and now <= 1.5
    assert up.reservoir.waited == 0
    api.status.assert_not_called()


@pytest.mark.parametrize("reason", ["stop", "full", "changed", "manual", "detached"])
def test_initial_fill_never_holds_a_stopped_or_replaced_source(resv, stream, trickle, reason, monkeypatch):
    monkeypatch.setattr(resv, "RESERVE_WAIT_S", 1.5)
    up, _, _ = trickle
    stream.upstream = up
    if reason == "stop":
        up.stop.set()
    elif reason == "full":
        up.reservoir.bytes = 2**32
    elif reason == "changed":
        up.force.set()
    elif reason == "manual":
        up.rotation.external = True
    else:
        up.rotation.detached.set()
    up.stop.wait = Mock()
    stream.build_reserve()
    up.stop.wait.assert_not_called()


def test_measured_handoff_increases_time_left_to_switch(resv, trickle):
    up, _, _ = trickle
    up.cushion = (10.5, 0)
    up.rotation.recovery_s = 3
    assert not up.ready_for_switch(up.response, 4)
    up.rotation.recovery_s = 9
    assert up.ready_for_switch(up.response, 4)
    assert resv.loss_threshold(30, 9) == 12
    assert resv.loss_threshold(2, 9) < 1


@pytest.mark.parametrize("fault", ["trickle", "burst", "no_video", "cc_error", "stall", "clock"])
def test_provisional_backup_must_keep_delivering(resv, parser, fault):
    parser.video.last = 0
    check = resv.BackupHealth(0, parser)
    for n in range(1, 66):
        if fault == "stall" and 5 < n < 23:
            continue
        parser.cum_pcr = (0.1 if fault == "trickle" else 0.5) * n
        if fault == "burst":
            parser.cum_pcr = 30
        if fault == "clock":
            parser.cum_pcr = 0
        if fault != "no_video":
            parser.video.last = int(parser.cum_pcr * 90000)
        if fault == "cc_error" and n == 20:
            parser.cc_errors += 1
        assert not check.healthy(n / 2, parser, 20)


def test_backup_health_allows_normal_bursts_and_timestamp_wrap(resv, parser):
    parser.video.last = (1 << 33) - 90000
    check = resv.BackupHealth(0, parser)
    for n in range(3, 31, 3):
        parser.video.last = (n - 1) * 90000
        parser.cum_pcr = float(n)
        assert check.healthy(n, parser, 20) == (n == 30)


def test_dont_rotate_to_a_failed_source_during_probation(trickle):
    up, api, state = trickle
    up.rotation.failed = [2]
    api.sources.return_value = ([1, 2, 3], {1: "a", 2: "b", 3: "b"})
    assert not up.switch_signal(up.response, confirm=True, shortfall=5)
    api.switch.assert_not_called()


@pytest.mark.parametrize(("reserve", "rate", "budget"), [
    (30, 0.2, 4.0), (30, 0, 4.0), (16, 0.2, 4.0), (6, 0.2, 4.0), (16, 0.6, None),
])
def test_input_shortfall_switches_before_client_drain(resv, trickle, monkeypatch, reserve, rate, budget):
    up, api, state = trickle
    state.update(state="active", cushion_remaining=budget)
    now = 0.0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)

    def tick(dt):
        nonlocal now
        now += dt
        up.parser.cum_pcr = reserve + now * rate
        up.cushion = (max(0, reserve - now * (1 - rate)), 0)
        return up.force.is_set() or now >= 40

    up.stop.wait = Mock(side_effect=tick)
    up.watch_analysis()
    assert up.force.is_set()
    assert up.cushion[0] >= {30: 15, 16: 6.5, 6: 1}[reserve]
    resv.abort_read.assert_called_once_with(up.response)
    api.save.assert_not_called()
    trace = Path(resv.LOG_FILE).read_text()
    assert "decision=candidate" in trace and "decision=switch" in trace
    assert "dispatch=active" in trace
    if budget:
        assert f"cushion_remaining={budget}" in trace


@pytest.mark.parametrize("rate", [.85, .90, .95, .98])
def test_steady_drain_switches_after_the_minute_loss_plateaus(resv, startup, rate):
    up, _, clock, watch = startup

    def tick(now):
        up.parser.cum_pcr = 20 + now * rate
        up.cushion = (20 - now * (1 - rate), 0, now)
        up.rotation.last_write = now
        up.parser.video.last = int(up.parser.cum_pcr * 90000)

    logs = watch(tick, until=12 / (1 - rate))
    assert 9.7 <= up.cushion[0] <= 10 and clock.now > 60
    assert "persistent drain stream=1" in logs and "slow_drain=1" in logs
    assert "would_wait=0" in logs
    resv.abort_read.assert_called_once_with(up.response)


@pytest.mark.parametrize("pattern", ["disabled", "healthy", "flat-bank", "flat-input", "new", "full",
                                  "stale", "large", "short", "refill", "custom"])
def test_persistent_drain_needs_independent_evidence(resv, trickle, monkeypatch, pattern):
    up, _, _ = trickle
    if pattern in ("disabled", "custom"):
        monkeypatch.setattr(resv, "DRAIN_STEP_MS", 0 if pattern == "disabled" else 350)
    history = deque()
    for i in range(101):
        t = i * (.3 if pattern == "short" else .5)
        if i == 70 and pattern == "new":
            up.response = Mock()
        up.reservoir.bytes = 2**32 if i == 70 and pattern == "full" else 500
        up.rotation.last_write = 0 if pattern == "stale" else t
        loss = .02 * t
        if pattern == "healthy":
            loss = t % 6
        if pattern == "refill" and i == 100:
            loss = 0
        reserve = (20 if pattern == "large" else 9) - (0 if pattern == "flat-bank" else loss)
        up.cushion = (reserve, 0, t)
        up.parser.cum_pcr = 30 + t - (0 if pattern == "flat-input" else loss)
        up.input_shortfall(up.response, history, t)
        if pattern == "healthy":
            assert up.drain_trend is None
    assert up.drain_trend is None


@pytest.mark.parametrize("veto", ["disabled", "no-viewer", "no-backup", "refill", "manual", "realtime"])
def test_drain_rechecks_delivery_and_dispatcharr(resv, trickle, startup, monkeypatch, veto):
    up, state, clock, watch = startup
    _, api, _ = trickle
    if veto == "disabled":
        monkeypatch.setattr(resv, "DRAIN_STEP_MS", 0)
    if veto == "no-viewer":
        state["client_count"] = 0
    if veto == "no-backup":
        api.sources.return_value = ([1], {1: "a"})

    def status(**kwargs):
        if api.sources.called and veto == "refill":
            up.parser.cum_pcr = 20 + clock.now
            up.cushion = (20, 0, clock.now)
        if api.sources.called and veto == "manual":
            up.rotation.external = True
        return state

    api.status.side_effect = status

    def tick(now):
        loss = min(now, 100) / 10 if veto == "realtime" else now / 10
        up.parser.cum_pcr = 20 + now - loss
        up.parser.video.last = int(up.parser.cum_pcr * 90000)
        up.rotation.last_write = now
        up.cushion = (20 - loss, 0, now)

    logs = watch(tick, until=105)
    if veto in ("refill", "manual", "no-backup"):
        assert api.sources.called
    assert "decision=switch" not in logs
    resv.abort_read.assert_not_called()


@pytest.mark.parametrize(("window", "floor", "recovery", "expected"), [
    (4, 10, None, 1), (4, 15, None, 0), (4, 10, 12, 0), (0, 10, None, None),
])
def test_recovery_shadow_never_waits_or_reorders(resv, startup, monkeypatch, window, floor, recovery, expected):
    up, _, clock, watch = startup
    monkeypatch.setattr(resv, "RECOVERY_SHADOW_S", window)
    monkeypatch.setattr(resv, "RECOVERY_SHADOW_FLOOR_S", floor)
    up.rotation.recovery_s = recovery

    def tick(now):
        up.parser.cum_pcr = 30 + now / 2
        up.parser.video.last = int(up.parser.cum_pcr * 90000)
        up.rotation.last_write = now
        up.cushion = (30 - now / 2, 0, now)

    logs = watch(tick, until=29)
    assert clock.now == 25 and "decision=switch" in logs
    resv.abort_read.assert_called_once_with(up.response)
    if expected is None:
        assert "recovery shadow" not in logs
    else:
        assert f"recovery shadow stream=1 would_wait={expected}" in logs
    up.rotation.api.switch.assert_not_called()


def test_tiny_reserve_switches_while_video_remains(resv, trickle, monkeypatch):
    up, api, state = trickle
    state.update(state="active", cushion_remaining=2.7, clients=[dict(bytes_sent=242, ip_address="private")])
    now = 0.0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)
    up.rotation.last_write = 0.5

    def tick(dt):
        nonlocal now
        now += dt
        up.parser.cum_pcr = 10
        up.cushion = (max(0, 2.5 - now), 0)
        up.reservoir.waited = max(0, now - 2.5)
        return up.force.is_set() or now > 6

    up.stop.wait = Mock(side_effect=tick)
    up.watch_analysis()
    lines = Path(resv.LOG_FILE).read_text().splitlines()
    assert any("reserve=1.50s loss=0.50s threshold=0.50s" in s and "decision=candidate" in s for s in lines)
    decision, = (s for s in lines if "decision=switch" in s)
    assert "reserve=1.00s" in decision and "input_wait=0.00s" in decision
    assert "pipe_idle=1.00s" in decision and "client_bytes=242" in decision
    assert "cushion_remaining=2.7" in decision and "private" not in decision
    assert api.status.call_count == 3
    assert api.sources.call_count == 1


def test_trace_stays_quiet_at_realtime_and_uses_no_extra_requests(resv, trickle, monkeypatch):
    up, api, _ = trickle
    up.reservoir.bytes = 500
    now = 0.0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)

    def tick(dt):
        nonlocal now
        now += dt
        up.parser.cum_pcr = 16 + now
        up.cushion = (16, 0)
        return now > 64

    up.stop.wait = Mock(side_effect=tick)
    up.watch_analysis()
    lines = Path(resv.LOG_FILE).read_text().splitlines()
    assert len(lines) <= 11
    assert "elapsed=15.00s media_in=15.00s reserve=16.00s loss=0.00s" in lines[-1]
    api.status.assert_not_called()
    api.sources.assert_not_called()


def test_dispatch_snapshot_omits_private_and_unexpected_fields(resv):
    state = {"url": "private", "state": "secret", "user_agent": "secret", "stream_name": "secret",
             "clients": [dict(bytes_sent=12, ip_address="private"), dict(bytes_sent=23, user_id=71)],
             "client_count": 2, "buffer_index": 17, "cushion_remaining": "private"}
    assert resv.dispatch_snapshot(state) == "dispatch=unknown client_count=2 buffer_index=17 client_bytes=35"
    state["clients"] = [None]
    assert "client_bytes" not in resv.dispatch_snapshot(state)


def test_moderate_slowdown_recovers_with_time_to_spare(resv, trickle, monkeypatch):
    # In the lab this source front-loaded 18.5 s, slowed to 20% of real
    # time for 7 s and caught up. Its reserve never fell below 7 s.
    up, api, state = trickle
    state.update(state="active", cushion_remaining=4.0)
    now = 0.0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)

    def tick(dt):
        nonlocal now
        now += dt
        deficit = now * 0.8 if now <= 7 else 0
        up.parser.cum_pcr = 18.5 + now - deficit
        up.cushion = (13.5 - deficit, 0)
        return now >= 12

    up.stop.wait = Mock(side_effect=tick)
    up.watch_analysis()
    assert not up.force.is_set()
    api.sources.assert_not_called()


def test_small_read_between_pacer_samples_is_fresh_only_briefly(trickle, resv, monkeypatch):
    up, _, _ = trickle
    up.cushion = (5, 0, 42)
    up.reservoir.put(bytes(188 * 40))
    monkeypatch.setattr(resv.time, "monotonic", lambda: 42.04)
    assert up.ready_for_switch(up.response, 6)
    monkeypatch.setattr(resv.time, "monotonic", lambda: 42.15)
    assert not up.ready_for_switch(up.response, 6)
    up.cushion = (5, 0, 42.15)
    up.reservoir.put(bytes(resv.PACE_SLICE))
    assert not up.ready_for_switch(up.response, 6)


def test_bursts_and_fresh_connections_clear_shortfall(trickle):
    up, api, _ = trickle
    history = deque()
    up.cushion = (8, 0)
    for step in range(60):
        # An ordinary three-second delivery cadence alternates silence and bursts.
        up.parser.cum_pcr = 10 + 3 * (step // 6)
        loss = up.input_shortfall(up.response, history, step / 2)
        assert 0 <= loss < 3
    assert up.input_shortfall(up.response, history, 30.5) > 3
    up.response = Mock()
    assert up.input_shortfall(up.response, history, 31) == 0
    up.reservoir.bytes = 2**32
    assert up.input_shortfall(up.response, history, 32) == 0
    assert not history
    api.switch.assert_not_called()


def test_provider_catches_up_during_confirmation(resv, trickle, monkeypatch):
    up, api, state = trickle
    state.update(state="active", cushion_remaining=4.0)
    up.cushion = (6, 0)
    up.parser.cum_pcr = 15
    now = 0.0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)

    def tick(dt):
        nonlocal now
        now += dt
        if api.status.called:
            up.parser.cum_pcr = 15 + now
        up.cushion = (6 + up.parser.cum_pcr - 15 - now, 0)
        return now > 6

    up.stop.wait = Mock(side_effect=tick)
    up.watch_analysis()
    api.status.assert_called_once()
    assert not up.force.is_set()
    resv.abort_read.assert_not_called()


def test_analysis_handles_trickle_before_native_timeout(resv, trickle):
    # Two TSN1 stalls with a depleted reservoir. Buffering persisted beyond
    # five seconds while reads continued too frequently for the silence test.
    up, api, state = trickle
    assert not up.stalled(30)
    up.stop.wait = Mock(side_effect=[False, False, True])
    up.watch_analysis()
    assert up.force.is_set()
    resv.abort_read.assert_called_once_with(up.response)
    assert api.status.call_count == 2
    api.switch.assert_not_called()  # only the fetcher owns the next connection
    api.save.assert_not_called()
    up.stop.wait = Mock(return_value=False)
    assert up.rotation.advance(up)
    api.save.assert_not_called()
    state.update(state="active", cushion_remaining=4)
    up.rotation.confirmed()
    api.save.assert_called_once_with([2, 3, 1])


def test_trickle_finishes_the_old_video_packet_before_switch(trickle):
    up, _, _ = trickle
    up.parser.video.pid = 256
    up.analysis_cut = up.response
    video = b"\x47\x01\x00\x10" + bytes(184)
    audio_start = b"\x47\x41\x01\x10" + bytes(184)
    video_start = b"\x47\x41\x00\x10" + bytes(184)
    up.pass_on(video + audio_start)
    assert not up.force.is_set()
    up.pass_on(video + video_start + video)
    assert up.force.is_set()
    assert b"".join(up.reservoir.chunks) == video + audio_start + video


def test_analysis_cut_never_follows_a_replacement(resv, trickle):
    up, _, _ = trickle
    up.parser.video.pid = 256

    def wait(_):
        if up.analysis_cut is not None:
            assert up.analysis_cut is up.response
            up.response = Mock()
        return up.stop.wait.call_count > 3

    up.stop.wait = Mock(side_effect=wait)
    up.watch_analysis()
    assert up.analysis_cut is None
    assert not up.force.is_set()
    resv.abort_read.assert_not_called()


@pytest.mark.parametrize("change", [
    {"state": "active"}, {"state": "connecting"}, {"cushion_remaining": 0.1},
    {"cushion_remaining": False}, {"cushion_remaining": None}, {"cushion_remaining": "0"},
    {"client_count": 0}, {"stream_id": 2}, {"started_at": 11}, {"url": "changed"},
])
def test_analysis_requires_two_matching_empty_reports(resv, trickle, change):
    up, api, state = trickle
    api.status.side_effect = [state.copy(), {**state, **change}]
    up.stop.wait = Mock(side_effect=[False, False, True])
    up.watch_analysis()
    assert not up.force.is_set()
    resv.abort_read.assert_not_called()


@pytest.mark.parametrize("reason", ["refill", "pending_read", "full", "probe", "handoff", "stopped", "busy"])
def test_analysis_leaves_healthy_or_changing_input_alone(trickle, reason):
    up, api, _ = trickle
    if reason == "refill":
        up.cushion = (11, 0)
    elif reason == "pending_read":
        up.reservoir.put(bytes(188))
    elif reason == "full":
        up.reservoir.bytes = 2**32
    elif reason == "probe":
        up.probe = Mock()
    elif reason == "handoff":
        up.rotation.detached.set()
    elif reason == "stopped":
        up.stop.set()
    else:
        up.processing = True
    assert not up.switch_signal(up.response, confirm=False)
    api.status.assert_not_called()


@pytest.mark.parametrize("event", ["error", "slow", "new_response", "manual", "refill", "no_backup", "missing"])
def test_bad_or_outdated_analysis_never_aborts_input(trickle, event, resv, monkeypatch):
    up, api, state = trickle
    now = 30.0
    monkeypatch.setattr(resv.time, "monotonic", lambda: now)

    def lookup(*, timeout):
        nonlocal now
        assert timeout < 1 and not up.lock.locked()
        if event == "error":
            raise TimeoutError
        if event == "slow":
            now += 2
        if event == "new_response":
            up.response = Mock()
        if event == "manual":
            up.rotation.external = True
        if event == "refill":
            up.cushion = (12, 0)
        if event == "missing":
            state.pop("cushion_remaining")
        return state

    if event == "no_backup":
        api.sources.return_value = ([1, 2], {1: "a", 2: "a"})
    api.status.side_effect = lookup
    assert not up.switch_signal(up.response, confirm=True)
    assert not up.force.is_set()
    api.switch.assert_not_called()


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


@pytest.mark.parametrize("rate", [.59, .71])
def test_no_adaptive_extension_for_a_continuously_starving_tune(resv, startup, rate):
    up, _, clock, watch = startup

    def tick(now):
        up.rotation.last_write = now
        up.parser.cum_pcr = 2 + now * rate
        up.parser.video.last = round(now * rate * 90000)

    trace = watch(tick)
    assert "reason=no_catchup" in trace and "reason=adaptive " not in trace
    assert "held=3.00s" in trace and "improving=0" in trace
    assert "decision=switch" in trace
    assert trace.count("startup_age=") == int(clock.now * 2) - 1
    resv.abort_read.assert_called_once_with(up.response)


def test_startup_switches_while_previously_banked_media_remains(resv, startup):
    up, _, clock, watch = startup

    def tick(now):
        up.rotation.last_write = now
        up.parser.cum_pcr = 8 + .3 * now
        up.parser.video.last = round(now * .3 * 90000)
        up.released_s = 5 + now
        up.cushion = (4 - .7 * now, 0, now)
        up.startup.measure(SimpleNamespace(released_s=up.released_s, cush=up.cushion[0]), 0)

    trace = watch(tick)
    assert "reason=reserve_draining" in trace and "reason=defer" not in trace
    assert up.cushion[0] >= 2 and clock.now <= 2.5
    resv.abort_read.assert_called_once_with(up.response)


def test_shortfall_ignores_unreleased_head_start(resv, startup):
    up, _, _, _ = startup
    up.open_source(None)
    up.startup.measure(SimpleNamespace(released_s=1, cush=5), 0)
    up.released_s = 5
    up.cushion = (5, 0)
    assert up.switch_threshold(5) == .5
    assert up.ready_for_switch(up.response, .6)
    up.startup = None
    assert not up.ready_for_switch(up.response, .6)


def test_no_frame_wait_on_initial_output_then_protect_a_split_picture(trickle):
    up, _, _ = trickle
    up.parser.video.pid = 256
    video = b"\x47\x41\x00\x10" + bytes(184)
    more = b"\x47\x01\x00\x11" + bytes(184)
    up.ingest(video)
    assert up.reservoir.take(0)[0] == video
    up.rotation.last_write = 1
    up.ingest(more + video)
    up.ingest(more)
    assert up.reservoir.take(0)[0] == more
    assert up.reservoir.take(0)[0] == b""
    up.ingest(video)
    assert up.reservoir.take(0)[0] == video + more
    up.analysis_cut = up.response
    up.pass_on(video)
    assert up.force.is_set() and up.clean_cut
    assert up.reservoir.take(0)[0] == video


@pytest.mark.parametrize("playing", [True, False])
@pytest.mark.parametrize("exception", [True, False])
def test_closed_source_keeps_all_but_the_unconfirmed_video_pes(trickle, playing, exception):
    up, _, _ = trickle
    up.parser.video.pid = 256
    up.rotation.last_write = 1 if playing else None
    video = b"\x47\x41\x00\x10" + bytes(184)
    more = b"\x47\x01\x00\x11" + bytes(184)
    good = video + more * 3
    up.response.read1.side_effect = [good + video + more, more + more[:120], OSError() if exception else b""]
    if exception:
        with pytest.raises(OSError):
            up.drain(up.response)
    else:
        up.drain(up.response)
    assert up.picture is None
    up.reservoir.put(b"backup")
    assert up.reservoir.take(0)[0] == good
    assert up.reservoir.take(0)[0] == b"backup"


def test_probe_drops_dependent_pictures_and_split_audio_without_waiting(resv, trickle):
    up, _, _ = trickle
    video = b"\x47\x41\x00\x10" + bytes(184)
    audio = b"\x47\x41\x01\x13" + bytes(184)
    fragment = b"\x47\x01\x01\x12" + bytes(184)
    pat = b"\x47\x40\x00\x10" + bytes(184)
    pmt = b"\x47\x50\x00\x10" + bytes(184)
    up.parser.video.pid, up.parser.audio.pid = 256, 257
    up.probe = resv.TsParser()
    up.probe.video.pid, up.probe.audio.pid = 256, 257
    up.probe.pmt_pid, up.probe.tables = 4096, {0: pat, 4096: pmt}
    up.probe.first_rap = 188
    up.probe.cum_pcr = .5
    up.pending = bytearray(b"x" * 188)
    up.pass_on(video + fragment)
    assert up.probe is None
    up.pass_on(fragment + audio)
    expected = resv.discontinuity_packet(256, 0x10) + pat + pmt + video
    assert b"".join(up.reservoir.chunks) == expected + resv.discontinuity_packet(257, 0x13) + audio


def test_sustained_trickle_after_initial_burst_keeps_recovery_time(resv, startup):
    up, _, clock, watch = startup

    def tick(now):
        up.rotation.last_write = now
        up.parser.cum_pcr = 10.7 + now * .71
        up.parser.video.last = round(up.parser.cum_pcr * 90000)
        up.cushion = (5.7 - now * .29, 0, now)
        if up.startup:
            up.startup.measure(SimpleNamespace(released_s=6, cush=up.cushion[0]), 0)

    trace = watch(tick)
    assert "reason=reserve_ready" in trace
    assert any("decision=switch" in line and "trickling=1" in line for line in trace.splitlines())
    assert up.cushion[0] > 4.5 and clock.now <= 3.5
    resv.abort_read.assert_called_once_with(up.response)


@pytest.mark.parametrize("pattern", ["pause", "flat", "new", "burst", "ample", "short"])
def test_early_trickle_requires_continuous_slow_input_and_falling_reserve(trickle, pattern):
    up, _, _ = trickle
    history = deque()
    for i in range(6):
        if pattern == "new" and i == 4:
            up.response = Mock()
        t = i * (.1 if pattern == "short" else .5)
        up.parser.cum_pcr = 10 + (0 if pattern == "pause" else .6 * t)
        if pattern == "burst" and i == 5:
            up.parser.cum_pcr += 2
        up.cushion = ((8 if pattern == "ample" else 5.8) - (0 if pattern == "flat" else .4 * t), 0, t)
        up.input_shortfall(up.response, history, t)
    assert not up.trickling


def test_sportsnet_one_weak_start_counts_actual_connection_polls(resv, startup):
    up, state, clock, watch = startup
    losses = [0, 0, .01, .22, .43, .65, .76, .87, .98, 1.13]

    def tick(now):
        state["state"] = "connecting" if now < 7.5 else "active"
        loss = losses[min(int(2 * (now - 3.5)), 9)]
        up.rotation.last_write = now
        up.parser.cum_pcr = now - loss
        up.parser.video.last = round(up.parser.cum_pcr * 90000)

    trace = watch(tick, prefill=3)
    assert clock.now == 8
    assert "reason=weak_start" in trace and "connecting_polls=3" in trace
    assert "loss_growth_ms=1120" in trace and "reason=defer" not in trace
    resv.abort_read.assert_called_once_with(up.response)


@pytest.mark.parametrize("mode", [
    "normal_tune", "one_connecting_poll", "inactive", "missing_backup", "wrong_session",
    "disabled", "lower_loss", "longer_window", "higher_loss_limit", "more_polls",
    "no_video_progress", "no_transport_progress", "recent_catchup", "usable_reserve",
])
def test_weak_start_needs_verified_sustained_loss(resv, startup, mode, monkeypatch):
    up, state, _, watch = startup
    if mode == "missing_backup":
        up.rotation.api.sources.return_value = ([1, 2], {1: "a", 2: "a"})
    for option, key, value in [("disabled", "STARTUP_WEAK_MS", 0), ("longer_window", "STARTUP_WEAK_MS", 6000),
                               ("higher_loss_limit", "STARTUP_WEAK_LOSS_MS", 2000),
                               ("more_polls", "STARTUP_WEAK_POLLS", 9)]:
        if mode == option:
            monkeypatch.setattr(resv, key, value)

    def tick(now):
        active = {"normal_tune": 0, "one_connecting_poll": 3, "inactive": 10}.get(mode, 4)
        state["state"] = "connecting" if now < active else "active"
        state["started_at"] = 9 if mode == "wrong_session" and now < active else 10
        up.rotation.last_write = now
        rate = {"lower_loss": .82, "no_transport_progress": 0}.get(mode, .71)
        gain = .35 if mode == "recent_catchup" and now >= 3.5 else 0
        up.parser.cum_pcr = 2 + now * rate + gain
        if mode != "no_video_progress":
            up.parser.video.last = round(up.parser.cum_pcr * 90000)
        if mode == "usable_reserve" and now == 3:
            up.cushion = (.3, 0, now)
            up.startup.measure(SimpleNamespace(released_s=6, cush=.3), 0)
        elif mode == "usable_reserve":
            up.cushion = (0, 0, now)
            up.startup.measure(SimpleNamespace(released_s=6, cush=0), 0)

    trace = watch(tick, until=5)
    assert "reason=weak_start" not in trace and "decision=switch" not in trace
    resv.abort_read.assert_not_called()


def test_tsn1_late_refill_keeps_normal_grace_without_slow_connection(resv, startup):
    up, state, _, watch = startup

    def tick(now):
        state["state"] = "active" if now >= 3 else "connecting"
        up.rotation.last_write = now
        up.parser.cum_pcr = 1 + now * .71
        if now >= 7:
            up.parser.cum_pcr += 20
            up.cushion = (19, 0, now)
            if up.startup:
                up.startup.measure(SimpleNamespace(released_s=5, cush=19), 0)
        up.parser.video.last = round(90000 * up.parser.cum_pcr)

    trace = watch(tick, prefill=1.5, until=8)
    assert "reason=defer" in trace and "reason=reserve_ready" in trace
    assert "reason=weak_start" not in trace and "decision=switch" not in trace
    resv.abort_read.assert_not_called()
