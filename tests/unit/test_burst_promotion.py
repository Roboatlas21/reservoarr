"""Promotion observes actual delivery independently of playback and failover."""

import pytest


@pytest.fixture
def check(resv, parser):
    parser.video.last = 0
    return resv.BackupHealth(0, parser, 123)


def send(check, parser, now, media=None, video=None):
    parser.cum_pcr = now if media is None else media
    parser.video.last = round((parser.cum_pcr if video is None else video) * 90000)
    return check.healthy(now, parser)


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
    assert not send(check, parser, 30, 29.699)
    assert send(check, parser, 30.1, 29.8)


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
        assert not check.healthy(30, parser)
    elif fault == "video_drift":
        assert not send(check, parser, 30, video=28)
    elif fault == "video_stall":
        assert not send(check, parser, 30, video=24)
        assert not send(check, parser, 33, video=24)
    else:
        setattr(parser, fault, 1)
        assert not send(check, parser, 30)
    assert check.refills == 0 and check.start >= 30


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
    assert "reason=observation" in logs[0]
    assert "delivery-ready" in logs[-2]
    assert "reset" in logs[-1] and "reason=cc-error" in logs[-1]
