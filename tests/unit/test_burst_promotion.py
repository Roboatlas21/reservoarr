"""Backup promotion requires both sustained delivery and a stable reserve."""

import pytest


@pytest.fixture
def check(resv, parser):
    parser.video.last = 0
    return resv.BackupHealth(0, parser, 123)


def send(check, parser, now, media=None, video=None, reserve=20):
    parser.cum_pcr = now if media is None else media
    parser.video.last = round((parser.cum_pcr if video is None else video) * 90000)
    return check.healthy(now, parser, reserve)


@pytest.mark.parametrize("cadence", [0.25, 1, 2, 4, 5, 6, 7.5, 8])
def test_normal_delivery_and_burst_gaps(check, parser, cadence):
    for i in range(1, 125):
        now = cadence * i
        if send(check, parser, now):
            assert 30 <= now < 30 + cadence
            assert check.refills >= 4
            assert len(check.peaks) <= 32
            return
    pytest.fail("healthy delivery never qualified")


def test_fragmented_bursts_count_one_recovered_peak_each(check, parser):
    for n in range(1, 6):
        # Large initial delivery and then six seconds of media in 100 reads.
        for part in range(1, 101):
            assert not send(check, parser, n * 6 - .4 + part * .004, 18 + (n - 1) * 6 + part * .06) or n == 5
        assert check.refills == n
        assert check.declines == 0
    assert send(check, parser, 36, 54)


def test_slowly_falling_peaks_block_even_within_final_tolerance(check, parser):
    for i in range(1, 6):
        assert not send(check, parser, 6 * i, 5.95 * i)
    assert check.declines == 5
    assert check.deficit == pytest.approx(.25)
    assert send(check, parser, 36, 36)
    assert check.declines == 0


@pytest.mark.parametrize("rate", [0.2, 0.85, 0.96, 0.99, 0.999])
def test_big_startup_burst_cannot_mask_under_delivery(check, parser, rate):
    assert not send(check, parser, 0.1, 25)
    for n in range(1, 121):
        assert not send(check, parser, n + .1, 25 + rate * n)


def test_incomplete_refill_is_held_until_caught_up(check, parser):
    for now in range(6, 30, 6):
        assert not send(check, parser, now)
    assert not send(check, parser, 30, 29.499)
    assert send(check, parser, 30.1, 29.6)


@pytest.mark.parametrize("offset", [0, 1])
@pytest.mark.parametrize("bursts", [(5.8, 6.01), (5.85, 6.02)])
def test_alternating_partial_recoveries_cannot_hide_drain(resv, check, parser, offset, bursts):
    # Each pair of bursts loses 190 or 130 ms. A small gain on every other
    # refill clears the consecutive-decline count and used to allow a save.
    assert not send(check, parser, .125, 25, reserve=24.875)
    media = 25
    exposed = False
    for n in range(25):
        size = bursts[(n + offset) % 2]
        for part in range(1, 65):
            now = .125 + (n + 1) * 6 - (64 - part) * .1 / 64
            pcr = media + part * size / 64
            assert not send(check, parser, now, pcr, reserve=pcr - now)
            if now >= 30.125 and check.deficit <= .5:
                assert check.declines < resv.PROMOTE_DECLINES
                assert check.reserve_drop_ms() > 300
                exposed = True
        media += size
    assert exposed and check.start == 0
    assert len(check.reserves) <= 6


@pytest.mark.parametrize("limit, loss, allowed", [
    (300, 300, True), (300, 301, False), (400, 301, True), (0, 0, True), (0, 1, False), (0, -500, True),
])
@pytest.mark.parametrize("window", [12, 30, 60])
def test_reserve_loss_normalized_per_30_seconds(resv, check, parser, limit, loss, allowed, window):
    resv.PROMOTE_S = window
    resv.PROMOTE_TREND_MS = limit
    for now in range(2, window + 1, 2):
        ready = send(check, parser, now, reserve=12 - now * loss / 30000)
        assert ready == (now == window and allowed)
    assert check.deficit == 0
    assert check.reserve_drop_ms() == pytest.approx(max(0, loss))


def test_initial_fill_must_not_mask_a_shrinking_reserve(check, parser):
    # Reproduce the misleading low first sample before the pacer settles.
    assert not send(check, parser, .748, 24, reserve=18.978)
    assert not check.reserves
    for now, peak in ((6.271, 19.68), (12.266, 19.72), (18.258, 19.539), (24.257, 19.52), (30.2, 19.373)):
        assert not send(check, parser, now, now + 23, reserve=peak)
    assert check.deficit < .5 and check.declines == 0
    assert check.reserve_drop_ms() > 300


def test_one_peak_per_refill_despite_packet_splits(check, parser):
    for now in range(6, 31, 6):
        assert not send(check, parser, now - .2, now - 1, reserve=17)
        assert send(check, parser, now, reserve=20) == (now == 30)
    assert list(check.reserves) == [(t, 20) for t in range(6, 31, 6)]


def test_trend_uses_intermediate_peaks_then_recovers(resv, check, parser, monkeypatch):
    logs = []
    monkeypatch.setattr(resv, "log", lambda msg, **kwargs: logs.append(msg))
    # Equal endpoints would hide the loss. Later steady refills replace it.
    for now, peak in zip((6, 12, 18, 24, 30), (15, 16, 15, 14, 15), strict=True):
        assert not send(check, parser, now, reserve=peak)
    assert check.reserve_drop_ms() == pytest.approx(1000)
    assert any("reason=reserve-trend" in m and "reserve_peaks=5" in m for m in logs)
    for now in range(36, 73, 6):
        ready = send(check, parser, now, reserve=15)
    assert ready and check.reserve_drop_ms() == 0
    assert check.reserves[0][0] == 48


def test_require_measured_reserve_and_history(check, parser):
    for now in range(6, 30, 6):
        assert not send(check, parser, now, reserve=None)
    assert not send(check, parser, 30)
    assert check.reserve_drop_ms() is None
    assert send(check, parser, 36)
    assert not send(check, parser, 42, reserve=None)


def test_one_early_peak_ages_out_after_normal_replenishment(check, parser):
    assert not send(check, parser, 1, 21)
    for now in range(3, 32, 2):
        assert not send(check, parser, now, now + 18.5)
    assert send(check, parser, 33, 51.5)


def test_late_recovery_restarts_even_if_caught_up(check, parser):
    for now in (6, 12, 18, 24):
        assert not send(check, parser, now)
    assert not send(check, parser, 32.001)
    assert check.start == 32.001 and check.refills == 0
    for now in (38, 44, 50, 56, 62):
        assert not send(check, parser, now)
    assert send(check, parser, 68)


@pytest.mark.parametrize("deficit", [3.3085, 4.8583])
def test_tsn1_late_refill_preserves_observation_without_waiving_checks(resv, check, parser, monkeypatch, deficit):
    logs = []
    monkeypatch.setattr(resv, "log", lambda msg, **kw: logs.append(msg))
    resv.PROMOTE_S = 300
    for t in range(6, 295, 6):
        assert not send(check, parser, t, reserve=23)
    count = check.refills
    for t in (299, 303, 304):
        assert not send(check, parser, t, t - deficit, reserve=20)
    assert check.start == 0 and check.refills == count and check.recovered == 294
    assert check.gap_held
    assert not send(check, parser, 305, 304.4, reserve=22.4)
    assert not check.gap_held
    assert send(check, parser, 305.1, 305.1, reserve=23)
    assert sum("reason=reserve-protected" in m for m in logs) == 1
    assert sum("reason=refill-recovered" in m for m in logs) == 1
    assert any("reserve=20.00s reserve_floor=10s" in m and "media_gap=" in m for m in logs)


@pytest.mark.parametrize(("floor", "reserve", "kept"), [
    (10, 10, True), (10, 9.999, False), (25, 20, False), (0, 60, False), (10, None, False),
])
def test_configurable_reserve_floor_on_late_refill(resv, check, parser, floor, reserve, kept):
    resv.PROMOTE_RESERVE_S = floor
    for t in (6, 12, 18, 24):
        assert not send(check, parser, t)
    assert not send(check, parser, 30, 26)
    assert not send(check, parser, 33, 29, reserve=reserve)
    assert (check.start == 0) == kept
    assert check.gap_held == kept


@pytest.mark.parametrize("fault", ["loss", "pcr", "video", "drain", "missing"])
def test_reserve_never_excuses_a_fault_during_a_late_refill(check, parser, fault):
    for t in (6, 12, 18, 24):
        assert not send(check, parser, t)
    assert not send(check, parser, 29, 26)
    assert not send(check, parser, 33, 30)
    assert check.gap_held
    if fault == "loss":
        parser.cc_errors += 1
        assert not send(check, parser, 34)
    elif fault == "missing":
        assert not send(check, parser, 34, reserve=None)
    elif fault == "drain":
        assert not send(check, parser, 34, reserve=8)
    else:
        for now in range(34, 43):
            assert not send(check, parser, now, 30 if fault == "pcr" else now, 30 if fault == "video" else now)
    assert check.start >= 34 and not check.reserves and not check.gap_held


def test_late_refill_with_shrinking_reserve_cannot_promote(check, parser):
    for t in (6, 12, 18, 24):
        assert not send(check, parser, t, reserve=30 - .1 * t)
    assert not send(check, parser, 30, 27, reserve=25)
    assert not send(check, parser, 33, 30, reserve=25)
    assert not send(check, parser, 34, 34, reserve=26)
    assert check.start == 0 and check.deficit == 0 and check.reserve_drop_ms() > 300


def test_clock_progress_alone_is_not_recovery(check, parser):
    for n in range(1, 9):
        assert not send(check, parser, n, n * .1)
    assert check.recovered == 2
    assert not send(check, parser, 10.01)
    assert check.refills == 0


@pytest.mark.parametrize("fault", ["cc_errors", "sync_losses", "pcr_back", "pcr_rejects", "pcr_disc",
                                   "missing_pts", "video_drift", "video_stall"])
def test_faults_restart_observation(check, parser, fault):
    for now in (6, 12, 18, 24):
        assert not send(check, parser, now)
    if fault == "missing_pts":
        parser.video.last = None
        assert not check.healthy(30, parser, 20)
    elif fault == "video_drift":
        assert not send(check, parser, 30, video=28)
    elif fault == "video_stall":
        assert not send(check, parser, 30, video=24)
        assert not send(check, parser, 33, video=24)
    else:
        setattr(parser, fault, 1)
        assert not send(check, parser, 30)
    assert check.refills == 0 and check.start >= 30 and not check.reserves


def test_custom_window_count_gap_and_tolerances(resv, check, parser):
    resv.PROMOTE_S, resv.PROMOTE_GAP_S, resv.PROMOTE_REFILLS = 10, 10, 3
    resv.PROMOTE_RECOVERY_MS, resv.PROMOTE_DEFICIT_MS, resv.PROMOTE_DECLINES = 600, 100, 2
    assert not send(check, parser, 9)
    assert not send(check, parser, 15)
    assert not send(check, parser, 20, 19.3)
    assert check.refills == 2
    assert not send(check, parser, 20.1, 19.7)
    assert check.refills == 3
    assert send(check, parser, 20.2, 20.16)
    assert not send(check, parser, 24, 23.92)
    assert check.declines == 2
    assert send(check, parser, 24.1, 24.1)


def test_ready_message_is_not_repeated_until_observation_restarts(resv, check, parser, monkeypatch):
    logs = []
    monkeypatch.setattr(resv, "log", lambda msg, **kwargs: logs.append(msg))
    for t in range(1, 91):
        if t == 60:
            parser.cc_errors += 1
        assert send(check, parser, t) == (30 <= t < 60 or t == 90)
    assert sum("delivery-ready" in message for message in logs) == 2


def test_logs_include_decisions_and_limit_repetition(resv, check, parser, monkeypatch):
    logs = []
    monkeypatch.setattr(resv, "log", lambda msg, **kwargs: logs.append(msg))
    for n in range(1, 301):
        send(check, parser, n / 10)
    parser.cc_errors += 1
    assert not send(check, parser, 31)
    assert len(logs) <= 5
    assert all("stream=123" in m and "refills=" in m and "deficit=" in m and "declines=" in m for m in logs)
    assert "reserve_drop_ms_30s=unknown" in logs[0]
    assert "reserve_drop_ms_30s=0.0 trend_limit_ms=300" in logs[-2]
    assert "reason=observation" in logs[0]
    assert "delivery-ready" in logs[-2]
    assert "reset" in logs[-1] and "reason=cc-error" in logs[-1]


def warm_stable(resv, check, parser, *, deficit=1.2, loss=0, reserve=20, peak_at=120):
    """An early burst sets a peak that stays in the 300s window."""
    resv.PROMOTE_S = 300
    for t in range(6, 300, 6):
        assert not send(check, parser, t, t + (deficit if t == peak_at else 0),
                        reserve=reserve - t * loss / 30000)
    assert not check.stable_times


def test_two_stable_refills_after_observation(resv, check, parser, monkeypatch):
    logs = []
    monkeypatch.setattr(resv, "log", lambda m, **kw: logs.append(m))
    warm_stable(resv, check, parser, deficit=1.5, reserve=15)
    for t in (300, 300.1, 301, 307, 312, 318, 324, 329.99):
        assert not send(check, parser, t, reserve=15)
    assert check.stable_times[0] == 300
    assert send(check, parser, 330, reserve=15)
    assert send(check, parser, 331, reserve=15)
    assert sum("reason=stable-first" in m for m in logs) == 1
    assert sum("reason=stable-refills" in m for m in logs) == 1
    assert any("reason=stable-wait" in m for m in logs)
    assert any("stable_first_age=30.00s" in m and "recent_deficit_ms=0.0" in m for m in logs)


@pytest.mark.parametrize(("setting", "value", "deficit", "expected"), [
    ("PROMOTE_STABLE_DEFICIT_MS", 0, 1.1, False),
    ("PROMOTE_STABLE_DEFICIT_MS", 500, .501, False),
    ("PROMOTE_STABLE_DEFICIT_MS", 1250, 1.25, True),
    ("PROMOTE_STABLE_DEFICIT_MS", 1500, 1.501, False),
    ("PROMOTE_STABLE_RESERVE_S", 21, 1.2, False),
    ("PROMOTE_STABLE_FLOOR_S", 21, 1.2, False),
    ("PROMOTE_STABLE_WINDOW_S", 360, 1.2, False),
    ("PROMOTE_RECOVERY_MS", 1000, 1.2, False),
])
def test_stable_limits(resv, check, parser, setting, value, deficit, expected):
    setattr(resv, setting, value)
    warm_stable(resv, check, parser, deficit=deficit)
    for t in range(300, 330, 6):
        assert not send(check, parser, t)
    assert send(check, parser, 330) == expected


@pytest.mark.parametrize(("drop", "limit", "allow"), [(10, 10, True), (11, 10, False), (20, 25, True), (1, 0, False)])
def test_stable_trend_limit(resv, check, parser, drop, limit, allow):
    resv.PROMOTE_STABLE_TREND_MS = limit
    warm_stable(resv, check, parser, loss=drop)
    for t in range(300, 331, 6):
        ok = send(check, parser, t, reserve=20 - t * drop / 30000)
        assert ok == (t == 330 and allow)
    assert check.reserve_drop_ms() == pytest.approx(drop)


@pytest.mark.parametrize(("recent", "limit", "allow"), [(.25, 250, True), (.251, 250, False), (.2, 180, False)])
def test_stable_requires_fresh_peak_at_both_checks(resv, check, parser, recent, limit, allow):
    resv.PROMOTE_STABLE_RECENT_MS = limit
    warm_stable(resv, check, parser)
    for t in range(300, 330, 6):
        assert not send(check, parser, t, t + (recent if t == 318 else 0))
    assert send(check, parser, 330) == allow
    assert check.recent_deficit == pytest.approx(recent)


def test_recent_delivery_window_includes_its_boundary(resv, check, parser):
    warm_stable(resv, check, parser, peak_at=240)
    assert not send(check, parser, 300)
    assert not check.stable_times
    assert not send(check, parser, 300.01)
    assert list(check.stable_times) == [300.01]


@pytest.mark.parametrize(("low", "allow"), [(10, True), (9.999, False), (None, False)])
def test_incomplete_read_can_veto_stable_reserve(resv, check, parser, low, allow):
    warm_stable(resv, check, parser)
    assert not send(check, parser, 300)
    # A low partial burst is not a qualifying refill or reserve peak.
    assert not send(check, parser, 304, 301, reserve=low)
    for t in range(306, 330, 6):
        assert not send(check, parser, t)
    assert send(check, parser, 330) == allow
    assert check.reserve_drop_ms() == 0


@pytest.mark.parametrize(("gap", "allow"), [(12, True), (12.01, False)])
def test_stable_expiry_and_custom_spacing(resv, check, parser, monkeypatch, gap, allow):
    logs = []
    monkeypatch.setattr(resv, "log", lambda m, **kw: logs.append(m))
    resv.PROMOTE_STABLE_MIN_S = 10
    resv.PROMOTE_STABLE_MAX_S = 12
    warm_stable(resv, check, parser)
    assert not send(check, parser, 300)
    assert not send(check, parser, 306, 305.5)
    assert send(check, parser, 300 + gap) == allow
    assert any("reason=stable-expired" in m for m in logs) == (not allow)


def test_overlapping_candidates_survive_first_expiry(resv, check, parser):
    resv.PROMOTE_STABLE_MIN_S = 8
    resv.PROMOTE_STABLE_MAX_S = 10
    warm_stable(resv, check, parser)
    for t in (300, 305, 311):
        assert not send(check, parser, t)
    assert check.stable_times[0] == 305
    assert send(check, parser, 313)


def test_normal_path_can_win_while_waiting_for_pair(resv, check, parser):
    warm_stable(resv, check, parser)
    assert not send(check, parser, 300)
    assert send(check, parser, 301, 301.7, reserve=12)


def test_observation_fault_drops_all_pair_evidence(resv, check, parser):
    warm_stable(resv, check, parser)
    assert not send(check, parser, 300)
    assert check.stable_times and check.recent_peaks
    parser.cc_errors += 1
    assert not send(check, parser, 302)
    assert not check.stable_times and not check.recent_peaks
    assert check.start == 302


@pytest.mark.parametrize("veto", [300, 330])
def test_content_must_pass_on_both_stable_refills(resv, check, parser, veto):
    warm_stable(resv, check, parser)
    for t in range(300, 331, 6):
        parser.cum_pcr = t
        parser.video.last = t * 90000
        assert not check.healthy(t, parser, 20, content_ok=lambda t=t: t != veto)
    assert 300 not in check.stable_times


def test_shadow_coalesces_completed_input_including_weak_bursts(check, parser):
    send(check, parser, .5, 10, reserve=35)  # Startup fill.
    send(check, parser, 2, 11, reserve=14)
    send(check, parser, 2.7, 12, reserve=17)
    send(check, parser, 2.9, 12.1, reserve=16)
    send(check, parser, 6, 12.2, reserve=13)  # Too far behind to count as a refill.
    send(check, parser, 9, 19, reserve=12)
    assert list(check.trend.peaks) == [(2.7, 17), (6, 13)]
    assert (6, 13) not in check.reserves
    assert check.trend.estimate() is None
    send(check, parser, 12, 22, reserve=22)
    assert check.trend.peaks[-1] == (9, 12)
    assert check.trend.estimate() is not None
    parser.cc_errors += 1
    assert not send(check, parser, 13, 23)
    assert not check.trend.peaks and check.trend.pending is None


def test_shadow_expiry_and_missing_reserve(resv):
    resv.PROMOTE_SHADOW_S = 10
    trend = resv.ReserveTrend()
    for t in range(1, 100):
        trend.sample(t, 10 + t * .01)
    assert len(trend.peaks) == 9
    assert trend.estimate() == pytest.approx((-300, 0), abs=1e-7)
    trend.sample(109, None)
    assert not trend.peaks and trend.estimate() is None
    trend.sample(110, 12)
    assert not trend.peaks


@pytest.mark.parametrize(("loss", "expected"), [(-20, True), (0, True), (10, True), (11, False), (45, False), (55, False)])
def test_shadow_never_changes_ordinary_eligibility(resv, check, parser, monkeypatch, loss, expected):
    logs = []
    monkeypatch.setattr(resv, "log", lambda m, **kw: logs.append(m))
    resv.PROMOTE_S = 300
    for t in range(6, 301, 6):
        assert send(check, parser, t, reserve=20 - t * loss / 30000) == (t == 300)
    assert check.shadow_ready(300) == expected
    assert "promotion shadow stream=123 route=caught-up" in logs[-1]
    assert ("would=promote" if expected else "would=hold") in logs[-1]
    assert "limit_ms=10.00" in logs[-1] and "peaks=49" in logs[-1] and "span=288.00s" in logs[-1]
    if loss == 55:
        assert "reason=refill-trend" in logs[-1]
    elif not expected:
        assert "reason=input-trend" in logs[-1]
    assert check.shadow_ready(300.1) == expected
    assert sum("promotion shadow " in m for m in logs) == 1


@pytest.mark.parametrize(("factor", "cap", "expected"), [(0, 50, False), (4, 50, True), (4, 20, False)])
def test_shadow_burst_variation_and_cap(resv, check, parser, factor, cap, expected):
    resv.PROMOTE_SHADOW_FACTOR = factor
    resv.PROMOTE_SHADOW_MAX_MS = cap
    for t in range(6, 31, 6):
        ok = send(check, parser, t)
    assert ok
    # Zero covariance with the alternating residuals. The underlying loss is 25 ms per 30 s.
    check.trend.peaks.clear()
    for i, jitter in enumerate([.1, -.1, -.1, .1]):
        check.trend.peaks.append((6 * i, 20 - .005 * i + jitter))
    loss, error = check.trend.estimate()
    assert loss == pytest.approx(25)
    assert error == pytest.approx(30_000 * (.04 / (2 * 180)) ** .5)
    assert check.shadow_ready(30) == expected


def test_shadow_also_checks_stable_refills(resv, check, parser, monkeypatch):
    logs = []
    monkeypatch.setattr(resv, "log", lambda m, **kw: logs.append(m))
    warm_stable(resv, check, parser, loss=8)
    for t in range(300, 331, 6):
        ok = send(check, parser, t, reserve=20 - t * 8 / 30000)
    assert ok
    resv.PROMOTE_SHADOW_MIN_MS = 5
    assert not check.shadow_ready(330)
    assert "route=stable-refills would=hold" in logs[-1]
    assert "loss_ms_30s=8.00" in logs[-1] and "limit_ms=5.00" in logs[-1]


def test_shadow_off_or_insufficient_history(resv, parser, monkeypatch):
    logs = []
    monkeypatch.setattr(resv, "log", lambda m, **kw: logs.append(m))
    resv.PROMOTE_S = 6
    resv.PROMOTE_REFILLS = 2
    for window in (0, 600):
        resv.PROMOTE_SHADOW_S = window
        parser.video.last = parser.cum_pcr = 0
        check = resv.BackupHealth(0, parser)
        assert not send(check, parser, 3)
        assert send(check, parser, 6)
        assert check.shadow_ready(6) == (window == 0)
        if not window:
            assert check.trend is None
            assert not any("promotion shadow" in m for m in logs)
        else:
            assert "would=hold reason=history" in logs[-1]


def recovery_peaks(check, now, levels=(20, 20, 20, 20.25, 20.25)):
    # Four completed peaks per minute, oldest minute first.
    check.trend.peaks.clear()
    check.trend.fit = None
    for i, reserve in enumerate(levels):
        for offset in (5, 20, 35, 50):
            check.trend.peaks.append((now - 300 + i * 60 + offset, reserve))


@pytest.fixture
def rebuild(check):
    check.reserves.extend([(50, 21), (290, 20)])
    check.reserve = 20
    check.deficit = .25
    recovery_peaks(check, 300)
    return check


@pytest.mark.parametrize(("delay", "gain", "count", "accepted"), [
    (30, 250, 4, True), (0, 250, 4, False), (31, 250, 4, False),
    (30, 251, 4, False), (30, 250, 5, False),
])
def test_rebuild_thresholds(resv, rebuild, delay, gain, count, accepted):
    resv.PROMOTE_SHADOW_CATCHUP_S = delay
    resv.PROMOTE_SHADOW_GAIN_MS = gain
    resv.PROMOTE_SHADOW_PEAKS = count
    assert not rebuild.shadow_ready(300)
    recovery_peaks(rebuild, 330)
    rebuild.deficit = 0
    assert rebuild.shadow_ready(330) == accepted


@pytest.mark.parametrize(("reserve", "deficit", "last_low"), [
    (19.99, 0, 0), (20, .001, 0), (20, .6, 0), (20, 0, 270),
])
def test_rebuild_requires_caught_up_and_full_reserve(rebuild, reserve, deficit, last_low):
    assert not rebuild.shadow_ready(300)
    recovery_peaks(rebuild, 330)
    rebuild.reserve, rebuild.deficit, rebuild.last_low = reserve, deficit, last_low
    assert not rebuild.shadow_ready(330)


@pytest.mark.parametrize("cause", ["stable-refills", "low", "sparse", "short", "reset"])
def test_rebuild_cannot_replace_first_reading(resv, rebuild, parser, cause):
    if cause == "stable-refills":
        rebuild.deficit = .6
    elif cause == "low":
        rebuild.reserve = 14.99
    elif cause == "sparse":
        rebuild.trend.peaks.popleft()
    elif cause == "short":
        resv.PROMOTE_SHADOW_S = 299
    assert not rebuild.shadow_ready(300)
    if cause == "reset":
        rebuild.reset(301, parser)
        rebuild.reserves.extend([(500, 21), (600, 20)])
    resv.PROMOTE_SHADOW_S = 600
    rebuild.reserve, rebuild.deficit = 20, 0
    for now in (610, 640):
        recovery_peaks(rebuild, now)
        assert not rebuild.shadow_ready(now)
        assert rebuild.catchup_reserve is None


@pytest.mark.parametrize("reserve", [None, 9.99])
def test_rebuild_tracks_floor_even_without_stable_refills(resv, check, parser, reserve):
    resv.PROMOTE_STABLE_DEFICIT_MS = 0
    send(check, parser, 6, reserve=reserve)
    assert check.last_low == 6


def test_rebuild_ignores_pending_burst_and_expired_peak(rebuild):
    assert not rebuild.shadow_ready(300)
    rebuild.deficit = 0
    recovery_peaks(rebuild, 330, (20, 20, 20, 21, 19.99))
    rebuild.trend.pending = (330, 22)
    loss, gain, weaker = rebuild.trend.recovery_window(330)
    assert loss < 0 and gain > 250 and weaker == pytest.approx(-10)
    assert not rebuild.shadow_ready(330)
    rebuild.trend.peaks.popleft()
    rebuild.trend.peaks.appendleft((30, 20))
    assert rebuild.trend.recovery_window(330) is None


def test_rebuild_keeps_both_trend_checks(rebuild):
    assert not rebuild.shadow_ready(300)
    rebuild.deficit = 0
    recovery_peaks(rebuild, 330, (20.5, 20, 20, 20.25, 20.25))
    loss, gain, weaker = rebuild.trend.recovery_window(330)
    assert 0 < loss < 50 and gain == weaker == 250
    assert not rebuild.shadow_ready(330)
    recovery_peaks(rebuild, 330)
    rebuild.trend.peaks.appendleft((10, 25))
    assert rebuild.trend.estimate()[0] > 50
    assert not rebuild.shadow_ready(330)
