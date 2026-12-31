#!/usr/bin/env python3
"""Delay-buffer stream profile entrypoint for Dispatcharr.

The IPTorrents CDN delivers live TS in ~10s bursts with occasional 10-20s
gaps; Plex Live TV tolerates only a few seconds of input starvation. This
wrapper drains the CDN socket eagerly into a RAM reservoir and releases it
to ffmpeg at the stream's content rate, so playback runs ~30s behind live
and gaps shorter than the cushion are invisible to Plex.

Pacing is done HERE, not with ffmpeg -re: the provider's streams carry
occasional corrupt packets with garbage DTS values, and -re sleeps on them
(observed 25s output freeze with a full reservoir). Release is executed as
sleeps in Python, paced on the content time each slice carries: the parser's
PCR clock, which drops a garbage sample instead of sleeping on it, and lets
one that gets through add about a quarter of a second to the time its bytes
take at the content rate, the bytes-per-PCR-second measured on ingest. Pacing
on bytes alone fed a VBR channel below realtime whenever it ran denser than
its 90s average (6.6.0). v5 paced against the measured *arrival* rate, which squandered
the CDN's per-connection front-load burst (released at 5-7 Mbps chasing the
inflated arrival rate) and could never rebuild a cushion at steady state
(arrival averages exactly realtime; the 0.97 floor was cancelled by a gap
exclusion bias in the rate window). Pacing at the PCR-derived content rate
banks the front-load surplus by construction - on every connect, including
the reconnect after a corrupt-loop flush.

Invoked by Dispatcharr as: reservoarr.py {streamUrl} {userAgent}
stdout -> Dispatcharr relay pipe (must carry ONLY the TS stream)
stderr -> Dispatcharr's transcode logger (INFO only for lines containing
          stream/input/output/video/audio; everything else lands at DEBUG)
stats  -> /data/scripts/logs/delaybuf.log

Dispatcharr stops the channel with SIGKILL, to the whole process group since
0.32.0 and to this pid alone before, where the broken pipes make ffmpeg exit on
its own. Nothing here runs at a stop, so whatever a log has to show is written
while the stream plays. On SIGTERM we reap ffmpeg and write the closing lines.

Layout: a Stream owns one tune. Its Upstream (fetcher thread) cuts each
connection into whole TS packets (PacketAligner), passes them through the
optional ReplaySkip gate into the Reservoir and the TsParser; Stream.pump()
takes them out through the Pacer into ffmpeg's stdin. The stall watchdog,
the corrupt-loop watcher on ffmpeg's stderr and the #5 CorruptionDetector
ask the Upstream to reconnect. An outage that outlasts the reservoir ends the
process, once per URL per half hour, so Dispatcharr acts on it. Settings are module constants read from
the environment at import.
"""
import contextlib
import errno
import fcntl
import hashlib
import http.client
import json
import math
import os
import queue
import re
import select
import signal
import socket
import stat
import struct
import subprocess
import sys
import termios
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from itertools import pairwise
from typing import NamedTuple

if len(sys.argv) < 2 or not sys.argv[1].strip():
    sys.stderr.write("[delaybuf] usage: reservoarr.py <streamUrl> [userAgent]\n")
    sys.exit(2)
URL = sys.argv[1]
UA = sys.argv[2] if len(sys.argv) > 2 and sys.argv[2].strip() else "Mozilla/5.0"

SETTING_WARNINGS = []                                                 # logged by main(): the log isn't set up yet


def env_num(name, default, kind=float, low=0, above=False, allow_inf=False):
    """A numeric RESV_* setting, or its default when the value is unusable.
    Read straight, `RESV_TARGET_S=30s` stopped every tune at import, `0` divided
    by zero at the first release and `nan` released the stream at line speed.
    Now such a value is logged and the default used, as RESV_FLOOR does.
    Unset or empty is the default, silently."""
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        value = kind(raw)
        if (not math.isnan(value) and (allow_inf or not math.isinf(value))   # OverflowError: an int too big for these
                and (value > low if above else value >= low)):
            return value
    except (ValueError, OverflowError):
        pass
    what = "a whole number" if kind is int else "a number" if allow_inf else "a finite number"
    SETTING_WARNINGS.append(f"{name}={raw!r} is not {what} {'above' if above else 'of at least'} {low}; "
                            f"using the default, {default}")
    return default


CHUNK = 188 * 512                                                     # TS-aligned ~94KB reads
PACE_SLICE = 188 * 64                                                 # ~12KB write slices for smooth pacing
PREFILL_BYTES = env_num("RESV_PREFILL_BYTES", 1536 * 1024, int)
PREFILL_MAX_S = env_num("RESV_PREFILL_MAX_S", 3.0)                    # sniff only: Plex tuner bails ~15s
MAX_BYTES = env_num("RESV_MAX_BYTES", 256 * 1024 * 1024, int, low=1)  # reservoir hard cap
HEADSTART_S = env_num("RESV_HEADSTART_S", 5.0)                        # content-seconds released unpaced at start
TARGET_S = env_num("RESV_TARGET_S", 30.0, above=True)                 # reservoir level to hold
GRACE_S = env_num("RESV_GRACE_S", 45.0, allow_inf=True)               # floor 1.0 this long, then FLOOR (see release_factor)
# Lowest release rate, as a multiple of the content rate, once GRACE_S is over.
# Under 1.0 the reservoir banks content by feeding the player below realtime,
# and every banked second comes out of the player's own buffer: a client with
# a small live buffer (Channels, TiviMate) stutters until the cushion reaches
# TARGET_S. The fixed 0.97 before 6.5.0 did that on every tune whose front-load
# fell short of the target (discussion #46). Worth it only where the client
# buffers deeply but the tuner dies on input silence (Plex), on a CDN whose
# catch-up bursts do not rebuild the cushion. A decimal in (0, 1]; else 1.0.
FLOOR_REQUESTED = os.getenv("RESV_FLOOR", "").strip()
FLOOR_OK = re.fullmatch(r"0?\.\d+|1(\.0*)?", FLOOR_REQUESTED, re.ASCII) is not None and float(FLOOR_REQUESTED) > 0
FLOOR = float(FLOOR_REQUESTED) if FLOOR_OK else 1.0
RATE_WINDOW_S = 120.0                                                 # arrival-rate fallback window
RATE_FLOOR = 125_000                                                  # 1 Mbps floor (bytes/s)
STATS_EVERY_S = 15.0
# Most a PCR step may claim over the byte-rate time of its bytes, or over the
# channel's usual PCR step where that is longer: about what one garbage PCR can
# cost. There is no bound the other way. 6.6.0 to 6.10.0 also held the
# step to 1/4..4x the byte-rate time, and a keyframe many times its share of the
# bitrate was charged more than it plays for: 1-5% under realtime, for good.
PCR_STEP_OVER_S = 0.25
# The clock follows the PCR to another PID once the PID it is on has sent no
# PCR it could take for PCR_SILENT_STEPS of its own recent PCR steps while the
# other PID ran a clock (steps of at most PCR_RUN_STEP_MAX_S): at least
# PCR_SILENT_NAMED_MIN_S for the PID the PMT names, PCR_SILENT_MIN_S for any
# other. Locked to the first carrier for good, a clock whose PCR moved stopped,
# and the release went on at a stale byte rate with the cushion reading 0.
# The silence counts only where the bytes since the clock's last step, at the
# byte rate, cover PCR_SILENT_BYTE_SHARE of it: a mux that sends seconds of one
# PID's packets and then the next PID's (PCRs on both) is no silence, and moving
# on it double-counted content and released at ~0.6x realtime. Only for the first
# PCR_SILENT_BYTE_MAX_S of it: a run of one PID ends, a move lasts, and the byte
# rate does not change while the clock waits, so a move to a feed at under a
# quarter of the bitrate (a failover to an SD backup) was never followed.
PCR_SILENT_STEPS = 3
PCR_SILENT_MIN_S = 2.0
PCR_SILENT_NAMED_MIN_S = 0.5
PCR_RUN_STEP_MAX_S = 1.0
PCR_SILENT_BYTE_SHARE = 0.25
PCR_SILENT_BYTE_MAX_S = 10.0
# Time the release fell behind its pace (a dry reservoir, a write that blocked)
# is owed to the player. Up to OWED_LINE_S goes out as fast as data comes in.
# Past that, all of it used to be written off, so a dry spell's seconds were lost to
# the player for good and the provider's catch-up burst refilled the cushion
# instead: Dispatcharr's ingest buffer detection then drains its Buffer Budget
# and switches streams (discussion #46). Now that time is paid back at
# PAYBACK_FACTOR, only out of the cushion above PAYBACK_MIN_CUSHION_S, at most
# PAYBACK_MAX_S of it, and what is still owed PAYBACK_EXPIRE_S after the last
# spell is dropped: by then the player has rebuffered and Dispatcharr has acted.
# A payback moves seconds from the cushion to the player; it makes none. On a
# feed whose gaps need all of its cushion, the next gap then runs the reservoir
# dry again: a re-fall. 6.10.0 to 6.12.1 dropped the whole debt at a re-fall,
# the new spell too, for the rest of the tune, even where the feed calmed down a
# minute later (discussion #46: a Buffer Budget at 3.4s for good with the cushion
# at 4-12s). Now a re-fall while paying back, with the release starved (waiting
# on an empty reservoir), holds the debt: it is paid back only out of the
# cushion the last SPARE_WINDOW_S did not need (the lowest it went, less what was
# paid back since; off the PCR clock, over a whole window) above SPARE_MARGIN_S,
# or two reads' worth on a slow channel, and what is still held HELD_EXPIRE_S
# after the last spell is dropped. Paid back as before, it ran the reservoir dry
# at each gap, booked as a new spell every time.
# Falling behind with data waiting while paying back is a write that blocked: a
# downstream that takes no more than realtime. That debt is dropped, as before;
# held, it was booked again every few seconds.
OWED_LINE_S = 2.0
PAYBACK_FACTOR = 1.5
PAYBACK_MIN_CUSHION_S = 3.0
PAYBACK_MAX_S = 15.0
PAYBACK_EXPIRE_S = 120.0
SPARE_WINDOW_S = 120.0
SPARE_MARGIN_S = 1.0
HELD_EXPIRE_S = 600.0
# Ingest-side TS-corruption detector (#5): a sustained CC/sync error rate while
# data still flows = wedged/corrupt upstream, detectable ~30s before the ffmpeg
# stderr loop trigger. Log-only ("would-fire") until a 2nd real episode confirms
# the threshold; set RESV_TS_RECONNECT=1 to arm the forced reconnect.
TS_RECONNECT = os.getenv("RESV_TS_RECONNECT", "0") == "1"
CC_ERR_PER_WIN = env_num("RESV_CC_ERR_PER_WIN", 3, int, low=1)        # CC errors per stats window = flagged
SYNC_ERR_PER_WIN = env_num("RESV_SYNC_ERR_PER_WIN", 2, int, low=1)    # sync losses per stats window = flagged
TS_SUSTAIN_WINS = env_num("RESV_TS_SUSTAIN_WINS", 2, int, low=1)      # consecutive flagged windows before acting
STALL_S = env_num("RESV_STALL_S", 25.0)                               # no-ingest watchdog (#4); >CDN burst-gap, <urlopen 30s; 0=off
FAILOVER = os.getenv("RESV_FAILOVER") == "1"
FAILOVER_MIN_S = env_num("RESV_FAILOVER_MIN_S", 12.0, above=True)
FAILOVER_RESERVE_S = env_num("RESV_FAILOVER_RESERVE_S", 10.0, above=True)
FAILOVER_OPEN_S = env_num("RESV_FAILOVER_OPEN_S", 8.0, above=True)
DRAIN_STEP_MS = min(2000, env_num("RESV_DRAIN_STEP_MS", 120, int))
DRAIN_RESERVE_S = min(30, env_num("RESV_DRAIN_RESERVE_S", 10, int, low=1))
RECOVERY_SHADOW_S = min(8, env_num("RESV_RECOVERY_SHADOW_S", 4, int))
RECOVERY_SHADOW_FLOOR_S = min(60, env_num("RESV_RECOVERY_SHADOW_FLOOR_S", 10, int, low=1))
SWITCH_TIMEOUT_S = 16             # Dispatcharr may wait 15s for the channel owner
ATTACH_TIMEOUT_S = 5
MANUAL_ATTACH_S = 1.5
ADMISSION_WAIT_S = 1              # each of slot claim and first viewer registration
STATUS_TIMEOUT_S = 0.5            # local API checks on the media and watcher paths
RESERVE_WAIT_S = min(2.0, env_num("RESV_RESERVE_WAIT_S", 0.0))        # extra wait after normal prefill
PROMOTE_S = env_num("RESV_PROMOTE_S", 30.0, above=True)
PROMOTE_REFILLS = env_num("RESV_PROMOTE_REFILLS", 4, int, low=1)
PROMOTE_GAP_S = env_num("RESV_PROMOTE_GAP_S", 8.0, above=True)
PROMOTE_RESERVE_S = min(120, env_num("RESV_PROMOTE_RESERVE_S", 10, int))
PROMOTE_RECOVERY_MS = env_num("RESV_PROMOTE_RECOVERY_MS", 2000, int)
PROMOTE_DEFICIT_MS = min(PROMOTE_RECOVERY_MS, env_num("RESV_PROMOTE_DEFICIT_MS", 500, int))
PROMOTE_TREND_MS = env_num("RESV_PROMOTE_TREND_MS", 300, int)
PROMOTE_DECLINES = env_num("RESV_PROMOTE_DECLINES", 4, int, low=1)
PROMOTE_STABLE_DEFICIT_MS = min(PROMOTE_RECOVERY_MS, 3000, env_num("RESV_PROMOTE_STABLE_DEFICIT_MS", 1500, int))
PROMOTE_STABLE_RESERVE_S = min(120, env_num("RESV_PROMOTE_STABLE_RESERVE_S", 15, int, low=1))
PROMOTE_STABLE_FLOOR_S = min(120, env_num("RESV_PROMOTE_STABLE_FLOOR_S", 10, int, low=1))
PROMOTE_STABLE_WINDOW_S = min(600, env_num("RESV_PROMOTE_STABLE_WINDOW_S", 60, int, low=1))
PROMOTE_STABLE_RECENT_MS = min(3000, env_num("RESV_PROMOTE_STABLE_RECENT_MS", 250, int))
PROMOTE_STABLE_TREND_MS = min(30000, env_num("RESV_PROMOTE_STABLE_TREND_MS", 10, int))
PROMOTE_STABLE_MIN_S = min(600, env_num("RESV_PROMOTE_STABLE_MIN_S", 30, int, low=1))
PROMOTE_STABLE_MAX_S = min(600, env_num("RESV_PROMOTE_STABLE_MAX_S", 60, int, low=1))
PROMOTE_SHADOW_S = min(1800, env_num("RESV_PROMOTE_SHADOW_S", 600, int))
PROMOTE_SHADOW_MAX_MS = min(30000, env_num("RESV_PROMOTE_SHADOW_MAX_MS", 50, int))
PROMOTE_SHADOW_MIN_MS = min(PROMOTE_SHADOW_MAX_MS, env_num("RESV_PROMOTE_SHADOW_MIN_MS", 10, int))
PROMOTE_SHADOW_FACTOR = min(20, env_num("RESV_PROMOTE_SHADOW_FACTOR", 4, int))
PROMOTE_SHADOW_CATCHUP_S = min(600, env_num("RESV_PROMOTE_SHADOW_CATCHUP_S", 30, int))
PROMOTE_SHADOW_GAIN_MS = min(30000, env_num("RESV_PROMOTE_SHADOW_GAIN_MS", 250, int, low=1))
PROMOTE_SHADOW_PEAKS = min(60, env_num("RESV_PROMOTE_SHADOW_PEAKS", 4, int, low=1))
STARTUP_WINDOW_S = min(30, env_num("RESV_STARTUP_WINDOW_S", 10, int))
STARTUP_RECOVERY_S = min(4, env_num("RESV_STARTUP_RECOVERY_S", 3, int))
STARTUP_ADAPTIVE_S = min(30, env_num("RESV_STARTUP_ADAPTIVE_S", 20, int))
STARTUP_IDLE_MS = min(3000, env_num("RESV_STARTUP_IDLE_MS", 1500, int, low=100))
STARTUP_RATE_PCT = min(100, env_num("RESV_STARTUP_RATE_PCT", 50, int, low=1))
STARTUP_WEAK_MS = min(10000, env_num("RESV_STARTUP_WEAK_MS", 3500, int))
STARTUP_WEAK_RESERVE_MS = min(1000, env_num("RESV_STARTUP_WEAK_RESERVE_MS", 250, int))
STARTUP_WEAK_LOSS_MS = min(5000, env_num("RESV_STARTUP_WEAK_LOSS_MS", 750, int, low=100))
STARTUP_WEAK_GAIN_MS = min(1000, env_num("RESV_STARTUP_WEAK_GAIN_MS", 100, int, low=10))
STARTUP_WEAK_POLLS = min(10, env_num("RESV_STARTUP_WEAK_POLLS", 2, int, low=2))
HANDOFF_PTS_MS = min(30000, env_num("RESV_HANDOFF_PTS_MS", 2000, int))
HANDOFF_REORDER_MS = min(250, env_num("RESV_HANDOFF_REORDER_MS", 100, int))
HANDOFF_WAIT_MS = min(500, env_num("RESV_HANDOFF_WAIT_MS", 250, int, low=25))
if 0 < STARTUP_WEAK_MS < 2000:
    STARTUP_WEAK_MS = 2000
if 0 < HANDOFF_PTS_MS < 250:
    HANDOFF_PTS_MS = 250
# The failover plugin supplies the defaults. Existing hand-written profiles
# keep their previous behaviour until they explicitly enable each check.
SILENCE_S = env_num("RESV_SILENCE_S", 0, int)
BLACK_S = env_num("RESV_BLACK_S", 0, int)
FROZEN_S = env_num("RESV_FROZEN_S", 0, int)
QUIET_DB = env_num("RESV_QUIET_DB", 55, int)
PROMOTE_HEIGHT = env_num("RESV_PROMOTE_HEIGHT", 0, int)
GIVEUP_TRIES = env_num("RESV_GIVEUP_TRIES", 0, int)                   # exit after N no-data upstream tries so Dispatcharr fails over; 0=retry forever
DRY_EXIT_S = env_num("RESV_DRY_EXIT_S", 5.0)                          # reservoir empty and no byte for this long: exit so Dispatcharr acts; 0=off
DRY_EXIT_EVERY_S = 1860.0                                             # at most one such exit per URL; over Dispatcharr's 1800s retry window
DRY_SPELL_MIN_S = 0.5                                                 # shortest empty spell the stats line's dry= counts
REJECT_MP4 = os.getenv("RESV_REJECT_MP4", "0") == "1"
# RESV_START_AT_KEYFRAME=1: ffmpeg's input starts at the first video packet with
# random_access_indicator, behind the last PAT and PMT, instead of wherever the
# prefill ends (#32). Started mid-GOP, ffmpeg's 500KB probe has no SPS on a long
# GOP: it writes the video with no size, and a downstream remux keeps the audio only.
START_AT_KEYFRAME = os.getenv("RESV_START_AT_KEYFRAME", "0") == "1"
KEYFRAME_WAIT_S = 6.0                                                 # from the tune, under Dispatcharr's 8s startup timeout
AUDIO_ARGS = {
    "ac3": ["-c:a", "ac3", "-b:a", "192k", "-ac", "2"],
    "aac": ["-c:a", "aac", "-b:a", "192k", "-ac", "2", "-ar", "48000"],
}
AUDIO_CODEC_REQUESTED = os.getenv("RESV_AUDIO_CODEC", "ac3").strip().lower()
AUDIO_CODEC = AUDIO_CODEC_REQUESTED if AUDIO_CODEC_REQUESTED in AUDIO_ARGS else "ac3"
AUDIO_FILL_GAPS = os.getenv("RESV_AUDIO_FILL_GAPS", "0") == "1"
# RESV_DUMP_EXTRA=1: put the SPS/PPS ffmpeg's probe found ahead of every keyframe, as
# releases before 6.11.0 did. Off by default: they land ahead of the access unit
# delimiter, which must come first in a frame, and iMPlayer drops frames on that
# (discussion #46). The source's own SPS/PPS are in the copied video, and ffmpeg's
# mpegts muxer adds the probed ones, in the right place, to an H.264 IDR without any.
DUMP_EXTRA = os.getenv("RESV_DUMP_EXTRA", "0") == "1"
REPLAY_SKIP = os.getenv("RESV_REPLAY_SKIP", "0") == "1"
REPLAY_MAX_S = env_num("RESV_REPLAY_MAX_S", 60.0, above=True)
REPLAY_HOLD_BYTES = 1024 * 1024
REPLAY_MIN_CUSHION_S = 3.0
REPLAY_STEP_MAX_S = 10.0
TS_WRAP_S = (1 << 33) / 90000.0                                       # PCR base wraps every ~26.5h
VIDEO_STREAM_TYPES = frozenset({0x01, 0x02, 0x10, 0x1B, 0x24, 0x42, 0xEA})
AUDIO_STREAM_TYPES = frozenset({0x03, 0x04, 0x0F, 0x11, 0x81, 0x87})
AUDIO_DESCRIPTOR_TAGS = frozenset({0x6A, 0x7A, 0x7C})
# A provider answers for a channel that is down, or over the connection limit,
# with a short clip on repeat. It is a valid TS at a steady rate, so nothing here
# called it an outage; its seams read as corruption instead (CC errors, a PCR
# jump back, the same `Packet corrupt` dts every time). What gives it away: the
# bytes from the first PCR on are the same at every restart. The PCR alone does
# not: an encoder started for each connection begins at the same one every time.
# A live edge can resend its newest segments to a quick reconnect, hence the span.
CLIP_SAMPLE_BYTES = 188 * 174                                         # ~32KB from a restart's first PCR packet
CLIP_TIMES = 3                                                        # the same sample this many times...
CLIP_SPAN_S = 40.0                                                    # ...over at least this long
CLIP_GAP_S = 120.0                                                    # ...each this soon after the last: a channel that loops an episode is no clip
CLIP_KEEP = 64                                                        # restarts remembered
STREAM_HOLE_S = 0.5
TRACK_MISSING_AFTER_S = 5.0
PSI_MAX_BYTES = 1024
PES_HEAD_BYTES = 19

FFMPEG_BIN = os.getenv("RESV_FFMPEG_BIN", "/usr/local/bin/ffmpeg")    # Dispatcharr AIO container default
# With Advanced Stream Analysis off, Dispatcharr can use FFmpeg's progress
# line for buffering detection. With it on, Dispatcharr measures transport
# timestamps directly, even when FFmpeg's progress line is suppressed.
FFMPEG_STATS = os.getenv("RESV_FFMPEG_STATS", "0") == "1"
# RESV_STREAM_INFO=1: Dispatcharr takes a stream's resolution, codecs, fps and audio
# layout from the description ffmpeg prints at info level, and saves them at the line
# that starts with `Output #`, so it gets that block without our prefix
# (pass_stream_info). `level` tags every line with its level, which tells the info
# lines from the warnings the rest of this file is about. The leading + keeps
# ffmpeg's folding of repeated messages; without it a corruption storm logs each one.
STREAM_INFO = os.getenv("RESV_STREAM_INFO", "0") == "1"
LEVEL_TAG_RE = re.compile(r"((?:\[[^]]* @ [0-9a-fx]+\] )*)\[(info|warning|error|fatal|panic)\](?: |$)")
# A track ffmpeg's probe knows nothing about yet reads `Video: h264, none` or
# `Audio: aac, 0 channels`, and Dispatcharr would save that over good values.
PROBED_TRACK_RE = re.compile(r"Stream #(?:[^:]|:(?! ))*: (?:Video: [^,]+, (?!none\b).*\b\d{3,5}x\d{3,5}\b"
                             r"|Audio: .*\b[1-9]\d* Hz, (?!0 channels))")
# Three lowercase letters (ISO 639-2) or nothing: ffmpeg's mpegts muxer writes
# any other value as no tag at all, and "FRA" is stored as typed.
AUDIO_LANG = os.getenv("RESV_AUDIO_LANG", "").strip().lower()
AUDIO_LANG_OK = re.fullmatch(r"[a-z]{3}", AUDIO_LANG) is not None
# No `-fflags +nobuffer`: it costs the whole first GOP of video. The demuxer
# hands packets on before it has the video's parameter sets, so ffmpeg emits
# audio from the first sample and video only from the next IDR. On a channel
# with an 8.3s GOP the muxed output opened with 7.75s of audio and no picture,
# and every default probe window downstream expired first - ffprobe reported
# width=0, players showed a blank frame with sound. Dropping the flag put the
# same input back to a 0.05s seam. The reservoir already absorbs the latency
# this was meant to save.
# ffmpeg's muxer holds back the packets of one stream until it has those of the
# others, for up to max_interleave_delta: 10s unless set. A channel whose audio
# stopped or had a hole held its video that long: the output went quiet for the
# length of the hole, up to 10s, and where the audio did not come back the
# picture ran 10s late for the rest of the tune; only aholes showed anything
# (ffmpeg kept reading). 10s is also as far as the MPEG-TS buffer model lets
# H.264, HEVC and AAC run apart in the stream, so 2s is a trade-off, not a
# limit from the standard: a source that sends its video more than 2s ahead of
# its audio now gets the excess as audio arriving late against the output's
# PCR. Never 0: that holds the video for as long as the audio is missing.
MUX_INTERLEAVE_US = "2000000"

FFMPEG_CMD = [
    FFMPEG_BIN, "-hide_banner", "-loglevel", "+level+info" if STREAM_INFO else "warning",
    *(["-stats"] if FFMPEG_STATS else ["-nostats"] if STREAM_INFO else []),   # at info the progress line is on by default
    "-analyzeduration", "1000000", "-probesize", "500000",
    # Keep the input mappings when a replacement changes elementary PIDs.
    *(["-merge_pmt_versions", "1"] if FAILOVER else []),
    "-i", "pipe:0",
    "-map", "0:v", "-map", "0:a:0",
    "-c:v", "copy",
    *(["-bsf:v", "dump_extra=freq=keyframe"] if DUMP_EXTRA else []),
    *AUDIO_ARGS[AUDIO_CODEC],
    *(["-af", "aresample=async=1"] if AUDIO_FILL_GAPS else []),
    *(["-metadata:s:a:0", f"language={AUDIO_LANG}"] if AUDIO_LANG_OK else []),
    "-f", "mpegts", "-muxdelay", "0", "-muxpreload", "0", "-max_interleave_delta", MUX_INTERLEAVE_US, "pipe:1",
]
# Log-only: decode a copy of the released video in a second ffmpeg and log a
# would-fire line when decoded pictures keep coming out damaged while the TS
# layer is clean (no CC/sync errors, full rate), which none of the TS-side
# detectors can see. Off by default: it costs one video decode per channel.
DECODE_MONITOR = os.getenv("RESV_DECODE_MONITOR", "0") == "1"
# Warning-level lines: the H.264 slice decoder's per-MB error, and the per-frame
# corrupt flag (H.264, MPEG-2). error_resilience's "concealing N DC ..." is
# info-level, so it never reaches this analyzer. The HEVC decoder sets no such
# flag: it says it skipped a NAL unit it could not decode, or names the value it
# choked on. It says less than H.264's: flipped bits often decode without a word.
# The NALU header line comes from the NAL splitter H.264 and HEVC share.
DECODE_ERROR_RE = re.compile(r"corrupt decoded frame|error while decoding MB"
                             r"|Skipping invalid undecodable NALU|Failed to parse header of NALU"
                             r"|cu_qp_delta -?\d+ is outside|CABAC_MAX_BIN")
DECODE_GRACE_S = 20.0                                                 # tune-in: first GOP decodes from mid-stream
DECODE_BURST_GAP_S = 2.0                                              # error lines closer than this are one burst
DECODE_BURST_MAX_S = 10.0                                             # ...up to this long: errors that never stop open a new one
DECODE_WINDOW_S = 60.0
DECODE_BURSTS = 3
DECODE_DROP_QUIET_S = 5.0                                             # a dropped copy chunk breaks the analyzer's own decode
DECODE_QUEUE_CHUNKS = 2048                                            # of PACE_SLICE, ~25MB: the default 5s head start, unpaced, up to ~39 Mbps
DECODE_BEHIND_MAX_S = 10.0                                            # ...and no chunk is queued behind one older than this
DECODE_NICE = 10                                                      # the analyzer yields the CPU to ffmpeg and the pacer
DECODE_CMD = [
    FFMPEG_BIN, "-hide_banner", "-nostats", "-loglevel", "repeat+warning",   # repeat: no "Last message repeated N times"
    "-threads", "1", "-f", "mpegts", "-i", "pipe:0", "-map", "0:v:0", "-f", "null", "-",
]
TS_CHANNEL = re.sub(r"[^A-Za-z0-9_-]", "", os.getenv("RESV_TS_CHANNEL", ""))[:64]
TS_WALLCLOCK = os.getenv("RESV_TS_WALLCLOCK", "1") != "0"             # without a channel: start the output on the wall clock
TS_SEAM_S = 1.0
TS_SAVE_EVERY_S = 2.0
TS_MAX_LEAD_S = 30.0
RELAY_DRAIN_S = 2.0

# All interval math (pacing debt, watchdogs, debounces, rate windows) uses
# time.monotonic(): time.time() is the wall clock, and a backward NTP step of
# T seconds turned into a single time.sleep(T) inside the pacing loop - long
# enough and the cushion drains while we sleep, starving the player. Wall
# clock remains only in log-line timestamps, the output timestamp origin
# (output_ts_offset(), the RESV_TS_CHANNEL timeline) and the marker of
# claim_dry_exit(), which has to outlive this process.

# Last path segment, for log tagging. Strip any query string and cap length so
# a future provider URL shape can't leak an embedded key into the logs.
STREAM_ID = URL.split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1][:48] or "stream"
LOG_DIR = os.getenv("RESV_LOG_DIR", "/data/scripts/logs")              # Dispatcharr AIO container default
try:
    os.makedirs(LOG_DIR, exist_ok=True)
except OSError:
    pass                                                              # unwritable: log() already drops file writes, stderr still works
LOG_FILE = os.path.join(LOG_DIR, "delaybuf.log")
LOG_ROTATE_BYTES = 10 * 1024 * 1024
_log_writes = 0


def _maybe_rotate():
    """Rotate delaybuf.log past LOG_ROTATE_BYTES, keeping one .1. Called at
    startup AND every 512th log() line: rotation used to run only at process
    start, so a single long-lived tune (24/7 channel) grew the file unboundedly
    until the next channel start. Cross-process safe: log() reopens per line,
    and a concurrent rotator losing the os.replace race just raises ENOENT
    here (swallowed)."""
    try:
        if os.path.getsize(LOG_FILE) > LOG_ROTATE_BYTES:
            os.replace(LOG_FILE, LOG_FILE + ".1")
    except OSError:
        pass


_maybe_rotate()


def log(msg, stderr=True, file=True):
    global _log_writes
    if file:
        _log_writes += 1
        if _log_writes % 512 == 0:                                    # ~2h at stats cadence; ~5min under
            _maybe_rotate()                                           # an ffmpeg-stderr storm
        line = f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} [{STREAM_ID}] {msg}"
        try:
            with open(LOG_FILE, "a") as f:
                f.write(line + "\n")
        except OSError:
            pass
    if stderr:
        write_stderr(f"[delaybuf] {msg}\n")


def write_stderr(text):
    """Write to stderr, Dispatcharr's pipe. Once it has closed that pipe, a
    write raised BrokenPipeError in whatever thread was logging. The fetcher or
    the ffmpeg stderr watcher died of it while the process went on, and with the
    watcher gone nobody read ffmpeg's stderr: ffmpeg blocked once 64KB of it
    piled up, and the stream froze."""
    try:
        sys.stderr.write(text)
        sys.stderr.flush()
    except (OSError, ValueError):
        pass


def write_all(f, data):
    """Write all of data to an unbuffered pipe. A raw write may take only part
    of it (a signal during a blocked write), and the rest would be lost, with
    every later write off the 188-byte grid (invariant #10)."""
    view = memoryview(data)
    while view:
        view = view[f.write(view):]


def ffmpeg_cmd(ts_offset=None):
    if ts_offset is None:
        return FFMPEG_CMD
    return [*FFMPEG_CMD[:-1], "-output_ts_offset", f"{ts_offset:.6f}", FFMPEG_CMD[-1]]


def output_ts_offset(timeline, now):
    """The -output_ts_offset for this process, or None for none. A restart
    with the client still connected used to send PTS back to zero, by however
    long the previous process ran. On the wall clock the next process starts
    where real time has got to, so an outage moves the timestamps forward; a
    switch with no gap can still step back by what the old process's output
    ran ahead of the wall clock. RESV_TS_CHANNEL removes that step too."""
    if timeline:
        return timeline.offset
    return now % TS_WRAP_S if TS_WALLCLOCK else None


def claim_dry_exit(url, now):
    """May this process exit on a dry reservoir? Dispatcharr counts each exit as
    a failure, and three on one channel with no other stream to try end it,
    disconnecting the viewers. Only a stream switch or 1800s without a failure
    clears the count, and a blip short enough to be back within its 8s startup
    clock does neither: three 8s blips ended a one-stream channel where they had
    been three freezes. So one exit per URL per DRY_EXIT_EVERY_S, kept in a marker
    file because the next exit is by another process; later outages ride it out
    and Dispatcharr's health monitor still acts on them. Returns None when
    granted, else the seconds since the last exit. A marker that cannot be
    written cannot keep the limit, so it refuses (float inf). The name is a hash:
    provider URLs carry credentials."""
    path = os.path.join(LOG_DIR, f"dryexit-{hashlib.sha256(url.encode()).hexdigest()[:16]}")
    try:
        age = now - os.path.getmtime(path)
    except OSError:
        age = None
    if age is not None and 0 <= age < DRY_EXIT_EVERY_S:
        return age
    try:
        with open(path, "w"):
            pass
        os.utime(path, (now, now))
    except OSError:
        return float("inf")
    return None


def timeline_path():
    return os.path.join(LOG_DIR, f"pts-{TS_CHANNEL}.json")


def timeline_projection(path, now):
    try:
        with open(path) as f:
            state = json.load(f)
        end, wall = float(state["end"]), float(state["wall"])
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        return None
    if not (math.isfinite(end) and math.isfinite(wall)):
        return None
    projected = end + max(now - wall, 0.0)
    return projected if projected - now < TS_WRAP_S / 2 else None


def ts_delta(a, b):
    """Signed tick distance across the 33-bit MPEG timestamp wrap."""
    return ((a - b + (1 << 32)) & ((1 << 33) - 1)) - (1 << 32)


def latest_picture(previous, pts):
    # B pictures can follow their reference in decode order, but precede
    # it on screen. Never carry the high point across a clock jump.
    if previous is not None and 0 < ts_delta(previous, pts) <= HANDOFF_REORDER_MS * 90:
        return previous
    return pts


def pes_pts(buf_, i):
    if not buf_[i + 1] & 0x40 or not buf_[i + 3] & 0x10:
        return None
    p = i + 4
    if buf_[i + 3] & 0x20:
        p += 1 + buf_[i + 4]
    if p + 14 > i + 188 or buf_[p:p + 3] != b"\x00\x00\x01" or not buf_[p + 7] & 0x80:
        return None
    b = buf_[p + 9:p + 14]
    return ((b[0] >> 1) & 0x07) << 30 | b[1] << 22 | (b[2] >> 1) << 15 | b[3] << 7 | b[4] >> 1


class Timeline:
    def __init__(self, path, now):
        self.path = path
        projected = timeline_projection(path, now)
        self.origin = now if projected is None else max(now, projected + TS_SEAM_S)
        self.offset = self.origin % TS_WRAP_S
        self.started = time.monotonic()
        self.high = None
        self.rejected = 0
        self.saved_at = float("-inf")

    def observe(self, pts, now=None):
        expected = self.origin + ((time.monotonic() if now is None else now) - self.started)
        base = self.origin - self.offset + pts / 90000.0
        seconds = base + round((expected - base) / TS_WRAP_S) * TS_WRAP_S
        if seconds > expected + TS_MAX_LEAD_S:
            self.rejected += 1
            return
        if self.high is None or seconds > self.high:
            self.high = seconds

    def end(self):
        return self.high

    def save(self, now):
        self.saved_at = time.monotonic()
        end = self.end()
        if end is None:
            return
        try:
            with open(f"{self.path}.lock", "a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                projected = timeline_projection(self.path, now)
                if projected is not None and projected > end:
                    return
                tmp = f"{self.path}.{os.getpid()}"
                with open(tmp, "w") as f:
                    json.dump({"end": end, "wall": now}, f)
                os.replace(tmp, self.path)
        except OSError:
            pass


def stdout_relay(ff, timeline, out=None):
    out = out or sys.stdout.buffer
    carry = b""
    try:
        while True:
            chunk = os.read(ff.stdout.fileno(), CHUNK)
            if not chunk:
                break
            out.write(chunk)
            out.flush()
            data = carry + chunk
            i = data.find(0x47)
            while 0 <= i and i + 188 <= len(data):
                if data[i] != 0x47:
                    i = data.find(0x47, i + 1)
                    continue
                pts = pes_pts(data, i)
                if pts is not None:
                    timeline.observe(pts)
                i += 188
            carry = data[i:] if 0 <= i else b""
    except (BrokenPipeError, OSError, ValueError):
        pass
    finally:
        try:
            ff.stdout.close()
        except Exception:
            pass


def ts_sync(buf_, start):
    n = len(buf_)
    i = buf_.find(0x47, start)
    while 0 <= i:
        if i + 376 >= n:
            return -1                                                 # not enough data to confirm; carry
        if buf_[i + 188] == 0x47 and buf_[i + 376] == 0x47:
            return i
        i = buf_.find(0x47, i + 1)
    return -1


def pcr_seconds(buf_, i):
    base = (buf_[i + 6] << 25 | buf_[i + 7] << 17 | buf_[i + 8] << 9
            | buf_[i + 9] << 1 | buf_[i + 10] >> 7)
    ext = (buf_[i + 10] & 0x01) << 8 | buf_[i + 11]
    return (base * 300 + ext) / 27_000_000.0


def pes_time(buf_, i):
    return ((buf_[i] >> 1 & 0x7) << 30 | buf_[i + 1] << 22 | (buf_[i + 2] >> 1) << 15
            | buf_[i + 3] << 7 | buf_[i + 4] >> 1)


def opens_with_sps(buf_, start, end, stream_type):
    """Whether the PES payload of a random-access packet carries a sequence
    parameter set: H.264 NAL 7, HEVC 32-34 (VPS/SPS/PPS lead an IRAP). Some
    providers set random_access_indicator on packets with no IDR in them (#32);
    released from one, ffmpeg's probe still finds no SPS. Other codecs: the flag alone."""
    if stream_type not in (0x1B, 0x24):
        return True
    if buf_[start:start + 3] == b"\x00\x00\x01" and end - start >= 9:
        start += 9 + buf_[start + 8]                                  # past the PES header
    i = buf_.find(b"\x00\x00\x01", start, end - 3)
    while i >= 0:
        b = buf_[i + 3]
        if (b & 0x1F == 7) if stream_type == 0x1B else (32 <= b >> 1 & 0x3F <= 34):
            return True
        i = buf_.find(b"\x00\x00\x01", i + 3, end - 3)
    return False


def carries_audio(stream_type, buf_, start, end):
    if stream_type in AUDIO_STREAM_TYPES:
        return True
    if stream_type != 0x06:
        return False
    while start + 2 <= end:
        if buf_[start] in AUDIO_DESCRIPTOR_TAGS:
            return True
        start += 2 + buf_[start + 1]
    return False


def component_tag(section, start, end):
    """DVB stream_identifier_descriptor, used by FFmpeg before PMT position."""
    while start + 2 <= end:
        length = section[start + 1]
        if start + 2 + length > end:
            break
        if section[start] == 0x52 and length:
            return section[start + 2]
        start += 2 + length
    return None


class TrackHoles:
    def __init__(self):
        self.pid = None
        self.last = None
        self.span = 0.0
        self.holes = 0.0
        self.seen = False
        self.pending_disc = False
        self.head = None

    def adopt(self, pid):
        if pid != self.pid:
            self.pid = pid
            self.last = None
            self.head = None

    def observe(self, t):
        skip, self.pending_disc = self.pending_disc, False
        self.seen = True
        last, self.last = self.last, t
        if last is None or skip:
            return
        delta = ((t - last) % (1 << 33)) / 90000.0
        if delta >= 10.0:
            return
        self.span += delta
        if delta > STREAM_HOLE_S:
            self.holes += delta

    def take(self):
        span, holes, seen = self.span, self.holes, self.seen
        self.span = self.holes = 0.0
        self.seen = False
        return (round(100 * holes / span) if span > 0 else 0), seen, span


def packet_pcr(buf_, i):
    if not buf_[i + 3] & 0x20:
        return None
    aflen = buf_[i + 4]
    if aflen < 7 or not buf_[i + 5] & 0x10:
        return None
    pid = (buf_[i + 1] & 0x1F) << 8 | buf_[i + 2]
    return pid, pcr_seconds(buf_, i), bool(buf_[i + 5] & 0x80)


class TsParser:
    """Observes the ingest byte stream at TS-packet level. Two jobs:

    1. PCR clock: bytes-per-PCR-second is the content's true byte rate.
       Garbage PCRs (the CDN corruption family that freezes -re) are
       rejected by a plausibility window on the wrap-aware delta; a wedged
       chain re-anchors after a run of rejects. Two clocks run on it, and
       each mark holds both at a stream offset. cum_pcr, the accepted steps
       as they are, gives the cushion in real seconds of media instead of a
       byte estimate. pace_s is what the release is paced on: the same steps,
       each bounded (PCR_STEP_OVER_S), plus the stretches cum_pcr leaves out
       because no PCR step covers them, at the byte rate.
    2. Continuity counters per PID: telemetry only in v6 (counted, logged,
       never acted on) - evidence first, actions later.

    Deque append/popleft are thread-safe; the fetcher feeds, the pacer
    reads. Stats counters are plain ints (GIL-atomic reads, drift is fine).
    Marks are keyed on the stream offset of the end of the packet carrying
    the PCR, counted in `fed`, the bytes fed so far: every piece the fetcher
    puts in the reservoir is fed here once, so `fed` tracks the reservoir's
    in_total and the pacer's released-byte count lines up with the marks.
    """

    def __init__(self):
        self.fed = 0
        self.base = 0                                                 # stream offset of the buffer being parsed
        self.cc_errors = 0
        self.sync_losses = 0
        self.pcr_rejects = 0
        self.pcr_disc = 0
        self.pcr_back = 0                                             # backward PCR jumps (CDN overlap-replay signal)
        self.cum_pcr = 0.0
        self.pace_s = 0.0                                             # the pacing clock at pace_at, the last PCR it took in
        self.pace_at = 0
        self.held_rate = None                                         # content rate from before a step that was cut, for the next mark
        self.rate_marks = deque()                                     # (fed, cum_pcr), ~90s content span
        self.cush_marks = deque()                                     # (fed, cum_pcr, pace_s or None), popped as released
        self.pmt_pid = None
        self.service_id = None
        self.track_positions = (None, None)
        self.component_tags = (None, None)
        self.program = None                                           # our program_number, where programs share the PMT PID
        self.pmt_pcr_pid = None                                       # PCR_PID the PMT names, None for none (0x1FFF)
        self.first_rap = None                                         # stream offset of the first video random-access packet
        self.tables = {}                                              # pid -> packets of the last whole PAT/PMT before first_rap
        self.table_pkts = {}                                          # pid -> packets of the PAT/PMT section being assembled
        self.video_type = None                                        # PMT stream_type of the video PID
        self.video = TrackHoles()
        self.audio = TrackHoles()
        self.holes_lock = threading.Lock()
        self.restarts = {}                                            # sample digest -> (first seen, last seen, times), latest last
        self.clip = False                                             # the upstream was found to repeat a clip
        self.on_reconnect()

    def on_reconnect(self):
        """New HTTP connection: new CC phase, PCR chain re-anchors without
        advancing cum_pcr (the seam counts as 0s of content - slightly
        underestimates cushion, never overestimates). Marks are kept so the
        cushion stays measurable across plain EOF reconnects."""
        self.carry = b""
        self.synced = False
        self.cc = {}                                                  # pid -> (last_cc, dup_seen)
        self.pcr_pid = None
        self.last_pcr = None
        self.reject_run = 0
        self.others = {}                                              # pid -> (last PCR, seconds run, count) since pcr_pid's last
        self.own_steps = deque(maxlen=8)                              # the clock's last accepted steps, on this PID
        self.video.last = self.audio.last = None
        self.latest_pts = None
        self.video_tail = None  # absolute start and clock of the last video PES on this response
        self.video.head = self.audio.head = None
        self.psi = {}
        self.sample = None                                            # packets since a restart, until CLIP_SAMPLE_BYTES
        self.rewound = False                                          # the last PCR was already behind last_pcr

    def feed(self, data):
        self.base = self.fed - len(self.carry)                       # stream offset of buf_[0]
        self.fed += len(data)
        buf_ = self.carry + data if self.carry else data
        n = len(buf_)
        i = 0 if self.synced else self._sync(buf_, 0)
        while 0 <= i and i + 188 <= n:
            if buf_[i] != 0x47:
                self.sync_losses += 1
                self.synced = False
                i = self._sync(buf_, i + 1)
                continue
            self._packet(buf_, i)
            i += 188
        self.carry = buf_[i:] if i >= 0 else buf_[-376:]

    def _sync(self, buf_, start):
        """Find a 0x47 confirmed by two more at 188-byte stride."""
        i = ts_sync(buf_, start)
        if i >= 0:
            self.synced = True
        return i

    def _packet(self, buf_, i):
        b3 = buf_[i + 3]
        pid = (buf_[i + 1] & 0x1F) << 8 | buf_[i + 2]
        if pid == 0x1FFF:                                             # null packets: CC undefined by spec
            return
        afc = b3 >> 4 & 0x3
        disc = False
        if afc & 0x2:                                                 # adaptation field present
            aflen = buf_[i + 4]
            if aflen >= 1 and buf_[i + 5] & 0x80:
                disc = True                                           # discontinuity_indicator: CC jump legal
            if aflen >= 7 and buf_[i + 5] & 0x10:                     # PCR_flag
                self._pcr(buf_, i, pid, disc)
        if self.sample is not None:
            self.sample += buf_[i:i + 188]
            if len(self.sample) >= CLIP_SAMPLE_BYTES:
                self._restarted(hashlib.sha256(self.sample).digest(), time.monotonic())
                self.sample = None
        if disc and pid in (self.pcr_pid, self.video.pid, self.audio.pid):
            self.video.pending_disc = self.audio.pending_disc = True
        if afc & 0x1:
            start = i + 4 + (1 + buf_[i + 4] if afc & 0x2 else 0)
            end = i + 188
            pusi = buf_[i + 1] & 0x40
            if start < end:
                if pid == 0 or pid == self.pmt_pid:
                    if self.first_rap is None:                        # keep every packet of the section, not just its first
                        pkts = [] if pusi else self.table_pkts.get(pid, [])
                        self.table_pkts[pid] = pkts + [bytes(buf_[i:i + 188])]
                    if self._psi(buf_, start, end, pid, pusi) and self.first_rap is None:
                        self.tables[pid] = b"".join(self.table_pkts.pop(pid, []))
                elif pid == self.video.pid and (pusi or self.video.head is not None):
                    if (self.first_rap is None and pusi and afc & 0x2 and buf_[i + 4] and buf_[i + 5] & 0x40
                            and opens_with_sps(buf_, start, end, self.video_type)):
                        self.first_rap = self.base + i
                    if pusi:
                        self.video_tail = (self.base + i, self.cum_pcr)
                    self._pes(buf_, start, end, self.video, pusi)
                elif pid == self.audio.pid and (pusi or self.audio.head is not None):
                    self._pes(buf_, start, end, self.audio, pusi)
        if afc & 0x1:                                                 # CC increments only on payload packets
            cc = b3 & 0x0F
            prev = self.cc.get(pid)
            if prev is None or disc:
                self.cc[pid] = (cc, False)
            else:
                last, dup = prev
                if cc == (last + 1) & 0xF:
                    self.cc[pid] = (cc, False)
                elif cc == last and not dup:
                    self.cc[pid] = (cc, True)                         # one duplicate packet is legal
                else:
                    self.cc_errors += 1
                    self.cc[pid] = (cc, False)

    def _pcr(self, buf_, i, pid, disc):
        pcr = pcr_seconds(buf_, i)
        if self.pcr_pid is None:
            self.pcr_pid = pid                                        # lock onto the first PCR carrier
        elif pid != self.pcr_pid and not self._moved_to(pid, pcr, i):
            return                                                    # one clock only
        if self.last_pcr is None:
            self.last_pcr = pcr
            self._watch_restart()
            self._mark(i)
            return
        if pcr == self.last_pcr:                                      # duplicate packet (legal): not garbage
            return
        raw = pcr - self.last_pcr                                     # signed: small negatives = real rewind
        if disc:
            if -TS_WRAP_S / 2 < raw < -0.5:
                self._watch_restart()                                 # a loop that flags its own seam
            self.pcr_disc += 1
            self.last_pcr = pcr                                       # legal jump: re-anchor, no cum advance
            self.others.clear()
            self._mark(i)
            return
        rewound, self.rewound = self.rewound, -TS_WRAP_S / 2 < raw < -0.5   # large negatives = wrap aliasing (ignore)
        # Once per jump: every PCR up to the re-anchor is behind last_pcr too,
        # and each used to be counted and logged, 26 for one jump.
        if self.rewound and not rewound:
            self.pcr_back += 1
            self._watch_restart()
            log(f"pcr backward jump: {raw:.1f}s "
                f"(last={self.last_pcr:.1f} cur={pcr:.1f})", stderr=False)
        delta = (pcr - self.last_pcr) % TS_WRAP_S
        if 0.0 < delta < 10.0:
            self.reject_run = 0
            self.cum_pcr += delta
            self.last_pcr = pcr
            self.own_steps.append(delta)
            if self.others:
                self.others.clear()                                   # the clock's PID is alive; rejects don't say so
            self._mark(i, delta)
            self.rate_marks.append((self.pace_at, self.cum_pcr))
            rm = self.rate_marks
            while len(rm) > 2 and self.cum_pcr - rm[0][1] > 90.0:
                rm.popleft()
        else:
            self.pcr_rejects += 1
            self.reject_run += 1
            if self.reject_run > 25:                                  # chain wedged on an accepted garbage
                self.last_pcr = pcr                                   # sample: re-anchor on the live values
                self.reject_run = 0
                self._mark(i)

    def _watch_restart(self):
        """The stream starts here, or starts over: sample it, from this packet on."""
        if not self.clip:
            self.sample = bytearray()

    def _restarted(self, digest, now):
        """One restart's sample. Log-only, once per tune: the upstream repeats itself."""
        first, last, times = self.restarts.pop(digest, (now, now, 0))
        if now - last > CLIP_GAP_S:
            first, times = now, 0
        times += 1
        self.restarts[digest] = (first, now, times)
        if len(self.restarts) > CLIP_KEEP:
            del self.restarts[next(iter(self.restarts))]
        if times >= CLIP_TIMES and now - first >= CLIP_SPAN_S:
            self.clip = True
            log(f"upstream is repeating itself: the same video from the same start, {times} times in {now - first:.0f}s. "
                f"Likely a provider notice on a loop (channel offline, too many connections), "
                f"or an edge stuck on old content")

    def _moved_to(self, pid, pcr, i):
        """A PCR on another PID than the clock's: whether the clock moves there.
        Only once the clock's PID has sent no PCR the chain took, while this one
        ran a clock (steps of at most PCR_RUN_STEP_MAX_S), for PCR_SILENT_STEPS
        of the clock's own recent steps: at least PCR_SILENT_NAMED_MIN_S if the
        PMT names this PID, PCR_SILENT_MIN_S if not; and only if the bytes since
        then bear that silence out (PCR_SILENT_BYTE_SHARE), for up to
        PCR_SILENT_BYTE_MAX_S of it. That follows a move
        the PMT announces, one it doesn't, and leaves a clock PID that only
        sends garbage. A PID whose PCRs keep coming at its usual spacing keeps
        the clock whatever the PMT says (taking the PMT's word at once ran the
        release fast where a sparse PCR it named and a dense one elsewhere took
        turns), and a stray PCR, a jump, or PCRs alongside the clock's own move
        nothing. The new chain starts as one after a reconnect: no content
        counted for the seam, its bytes at the byte rate."""
        last, ran, count = self.others.get(pid, (pcr, 0.0, 0))
        step = (pcr - last) % TS_WRAP_S
        if step > PCR_RUN_STEP_MAX_S:
            ran, count = 0.0, 0                                       # not a running clock: start over
        else:
            ran += step
        self.others[pid] = (pcr, ran, count + 1)
        named = pid == self.pmt_pcr_pid
        floor = PCR_SILENT_NAMED_MIN_S if named else PCR_SILENT_MIN_S
        if count < PCR_SILENT_STEPS or ran < max(floor, PCR_SILENT_STEPS * max(self.own_steps, default=0.0)):
            return False
        rate = self.byte_rate()
        if (rate and self.rate_marks and ran < PCR_SILENT_BYTE_MAX_S
                and (self.base + i + 188 - self.rate_marks[-1][0]) / rate < PCR_SILENT_BYTE_SHARE * ran):
            return False                                              # one PID's run of packets, not silence
        why = f"no PCR on {self.pcr_pid:#x} for {ran:.1f}s" + (", the PMT names it" if named else "")
        log(f"pcr clock: moving from PID {self.pcr_pid:#x} to {pid:#x} ({why})", stderr=False)
        self.pcr_pid = pid
        self.last_pcr = None
        self.reject_run = 0
        self.others.clear()
        self.own_steps.clear()
        return True

    def _mark(self, i, delta=None):
        """Advance the pacing clock to the PCR packet at i and put a mark there.
        `delta` is the PCR step since the last accepted one, None where the
        chain broke (a new connection, a discontinuity flag, a re-anchor): the
        bytes since the last mark then count at the byte rate."""
        # Keyed on the end of this packet, not of the chunk it came in: a chunk
        # is 94KB, 0.75s of a 1 Mbps channel, and the pacer reads its position
        # off these marks (6.6.0).
        at = self.base + i + 188
        rate = self.held_rate or self.content_rate()
        self.held_rate = None
        if rate:
            step = byte_s = (at - self.pace_at) / rate
            if delta is not None:
                rm = self.rate_marks
                usual = (rm[-1][1] - rm[0][1]) / (len(rm) - 1)        # or light stretches of a channel with sparse PCRs are cut
                step = min(delta, max(byte_s, usual) + PCR_STEP_OVER_S)
                if step < delta:
                    # Likely garbage, and the content rate takes it in whole:
                    # early in a tune that halves it, and the rejects up to the
                    # re-anchor would be charged twice their time.
                    self.held_rate = rate
            self.pace_s += step
        self.pace_at = at
        if self.cum_pcr:                                              # unmeasurable before the first accepted step
            # No pacing position before the content rate is known: there is
            # nothing to price a break with, and a PCR that never settles would
            # have every byte between its breaks count as 0s.
            self.cush_marks.append((at, self.cum_pcr, self.pace_s if rate else None))

    def _psi(self, buf_, start, end, pid, pusi):
        if pusi:
            begin = start + 1 + buf_[start]
            if begin >= end:
                self.psi.pop(pid, None)
                return
            section = bytearray(buf_[begin:end])
        elif pid in self.psi:
            section = self.psi[pid] + buf_[start:end]
        else:
            return
        if len(section) >= 3:
            total = 3 + ((section[1] & 0x0F) << 8 | section[2])
            if total > PSI_MAX_BYTES:
                self.psi.pop(pid, None)
                return
            if len(section) >= total:
                self.psi.pop(pid, None)
                if total < 8 or not section[5] & 0x01:
                    return
                if pid == 0:
                    self._pat(bytes(section[:total]))
                elif not self._pmt(bytes(section[:total])):
                    return                                            # not our program's: not a table to keep
                return True
        self.psi[pid] = section

    def _pat(self, section):
        if section[0] != 0x00:
            return
        programs = [(section[j] << 8 | section[j + 1], (section[j + 2] & 0x1F) << 8 | section[j + 3])
                    for j in range(8, len(section) - 7, 4) if section[j] << 8 | section[j + 1]]
        if programs:
            program, pmt_pid = programs[0]
            self.service_id = program
            if pmt_pid != self.pmt_pid:
                self.psi.pop(self.pmt_pid, None)
                self.pmt_pid = pmt_pid
            # Programs that share one PMT PID have to be told apart by the number
            # in each section. Only then: a PMT may carry another number than its
            # PAT entry, and ffmpeg plays it.
            self.program = program if any(p == pmt_pid for _, p in programs[1:]) else None

    def _pmt(self, section):
        """Our program's PMT: True when it was one."""
        stop = len(section) - 4
        if section[0] != 0x02 or stop < 12:
            return False
        if self.program is not None and section[3] << 8 | section[4] != self.program:
            return False                                              # another program's PMT on the same PID
        pcr_pid = (section[8] & 0x1F) << 8 | section[9]
        self.pmt_pcr_pid = None if pcr_pid == 0x1FFF else pcr_pid    # 0x1FFF: the program carries no PCR
        j = 12 + ((section[10] & 0x0F) << 8 | section[11])
        video = audio = None
        video_pos = audio_pos = None
        video_tag = audio_tag = None
        position = 0
        while j + 5 <= stop:
            pid = (section[j + 1] & 0x1F) << 8 | section[j + 2]
            info = (section[j + 3] & 0x0F) << 8 | section[j + 4]
            if video is None and section[j] in VIDEO_STREAM_TYPES:
                video = pid
                video_pos = position
                video_tag = component_tag(section, j + 5, min(j + 5 + info, stop))
                self.video_type = section[j]
            elif audio is None and carries_audio(section[j], section, j + 5, min(j + 5 + info, stop)):
                audio = pid
                audio_pos = position
                audio_tag = component_tag(section, j + 5, min(j + 5 + info, stop))
            position += 1
            j += 5 + info
        with self.holes_lock:
            self.track_positions = video_pos, audio_pos
            self.component_tags = video_tag, audio_tag
            self.video.adopt(video)
            self.audio.adopt(audio)
        return True

    def _pes(self, buf_, start, end, track, pusi):
        if pusi:
            head = bytes(buf_[start:min(end, start + PES_HEAD_BYTES)])
        else:
            head = track.head + bytes(buf_[start:min(end, start + PES_HEAD_BYTES - len(track.head))])
        track.head = None
        if len(head) < 9:
            track.head = head
            return
        if head[:3] != b"\x00\x00\x01":
            return
        flags = head[7] & 0xC0
        need = 19 if flags == 0xC0 else 14 if flags & 0x80 else 0
        if not need:
            return
        if len(head) < need:
            track.head = head
            return
        t = pes_time(head, 14 if flags == 0xC0 else 9)
        if track is self.video and HANDOFF_REORDER_MS:
            pts = pes_time(head, 9) if flags == 0xC0 else t
            self.latest_pts = latest_picture(None if track.pending_disc else self.latest_pts, pts)
        with self.holes_lock:
            track.observe(t)

    def take_holes_pct(self):
        with self.holes_lock:
            video, video_seen, video_span = self.video.take()
            audio, audio_seen, audio_span = self.audio.take()
            video_pid, audio_pid = self.video.pid, self.audio.pid
        if video_span >= TRACK_MISSING_AFTER_S and audio_pid is not None and not audio_seen:
            audio = 100
        if audio_span >= TRACK_MISSING_AFTER_S and video_pid is not None and not video_seen:
            video = 100
        return video, audio

    def byte_rate(self):
        """Mux bytes per second of content time, or None before PCR lock."""
        rm = self.rate_marks
        if len(rm) < 2:
            return None
        (o0, p0), (o1, p1) = rm[0], rm[-1]
        if p1 - p0 < 1.5:                                             # startup: even a short span beats the
            return None                                               # burst-inflated arrival rate
        return (o1 - o0) / (p1 - p0)

    def content_rate(self):
        """byte_rate() as a pacing reference: never under RATE_FLOOR."""
        rate = self.byte_rate()
        return None if rate is None else max(rate, RATE_FLOOR)

    def chunk_s(self):
        """Seconds one upstream read takes at this channel's bitrate: r.read(CHUNK)
        returns only once it has the whole CHUNK, so a slow channel arrives in
        lumps this far apart however healthy it is. RATE_FLOOR is not a floor on
        the channel here, only the guess before PCR lock."""
        return CHUNK / (self.byte_rate() or RATE_FLOOR)

    def positions(self, released_total):
        """Where the release is on both clocks, off one read of the marks.
        Content: cum_pcr at the last mark at or before released_total, or None
        if unmeasurable (pre-PCR-lock, or right after a reconnect seam).
        Pacing: pace_s interpolated by bytes between the marks around it, or
        None before the content rate is known and with no mark past it yet,
        at the end of a near-empty reservoir."""
        cm = self.cush_marks
        while len(cm) >= 2 and cm[1][0] <= released_total:
            cm.popleft()
        if not cm or cm[0][0] > released_total:
            return None, None
        o0, released_s, p0 = cm[0]
        if p0 is None or len(cm) < 2:
            return released_s, None
        o1, _, p1 = cm[1]
        if o1 <= released_total:                                      # the fetcher put it there since the loop above
            return released_s, None
        return released_s, p0 + (p1 - p0) * (released_total - o0) / (o1 - o0)

    def released_pcr(self, released_total):
        return self.positions(released_total)[0]

    def cushion_s(self, released_total):
        """Seconds of media in the reservoir, or None if unmeasurable."""
        released = self.released_pcr(released_total)
        return None if released is None else self.cum_pcr - released


def video_start(data, offset, pid):
    """First payload packet of a new video PES on this PID."""
    return (data[offset] == 0x47 and data[offset + 1] & 0x40 and data[offset + 3] & 0x10
            and ((data[offset + 1] & 31) << 8 | data[offset + 2]) == pid)


def discontinuity_packet(pid, flags):
    """Adaptation-only marker with the previous continuity counter, no lost payload."""
    return bytes((0x47, pid >> 8, pid & 255, 0x20 | ((flags - 1) & 15), 183, 0x80)) + b"\xff" * 182


class Reservoir:
    """The RAM buffer between the fetcher (put) and the pacer (take). Every
    field moves under `cond`; `in_total - bytes` is the released-or-flushed
    byte count the parser's cushion marks are compared against."""

    def __init__(self, stop):
        self.stop = stop
        self.cond = threading.Condition()
        self.chunks = deque()
        self.rejected = deque()                                       # bad tails behind still-playable data
        self.bytes = 0
        self.in_total = 0
        self.last_ingest = None
        self.eof = False                                              # the fetcher has ended; nothing more will arrive
        self.in_marks = deque()                                       # (monotonic ts, in_total) samples
        self.dry_since = None                                         # when the release emptied it, None while it holds data
        self.dry_counted_to = 0.0                                     # empty time up to here has been reported
        self.dry_spells = []                                          # (spell length, part not reported yet) since take_dry()
        self.waited = 0.0                                             # seconds take() waited on it empty (pump thread)

    @property
    def full(self):
        return self.bytes >= MAX_BYTES

    def put(self, piece):
        with self.cond:
            while self.bytes >= MAX_BYTES and not self.stop.is_set():
                self.cond.wait(1)
            if self.dry_since is not None:
                now = time.monotonic()
                if now - self.dry_since >= DRY_SPELL_MIN_S:
                    self.dry_spells.append((now - self.dry_since, now - max(self.dry_since, self.dry_counted_to)))
                self.dry_since = None
            self.chunks.append(piece)
            self.bytes += len(piece)
            self.in_total += len(piece)
            self.last_ingest = time.monotonic()
            # Small HTTP chunks can arrive thousands of times per second.
            # Keep a baseline every 100 ms and use the exact latest byte count.
            if not self.in_marks or self.last_ingest - self.in_marks[-1][0] >= 0.1:
                self.in_marks.append((self.last_ingest, self.in_total))
            self.cond.notify_all()

    def take(self, timeout):
        """Pop up to PACE_SLICE bytes, returning the released-byte total
        snapshotted under the same lock (in_total and bytes both move under
        cond, so reading them together avoids a torn read). Returns (None, 0)
        on stop or once the fetcher has ended and the reservoir is drained,
        and (b"", released) when nothing arrived within `timeout`: the caller
        keeps its telemetry going while the reservoir is dry. The time it
        waits is added to `waited`: the release starved, where an empty
        reservoir alone may only be between two reads."""
        with self.cond:
            if not self.chunks and not self.eof and not self.stop.is_set():
                start = time.monotonic()
                self.cond.wait(timeout)
                self.waited += time.monotonic() - start
            if self.stop.is_set() or (not self.chunks and self.eof):
                return None, 0
            while self.rejected and self.in_total - self.bytes >= self.rejected[0][0]:
                _, end, _ = self.rejected.popleft()
                self.skip_to(end)
            if not self.chunks:
                if self.dry_since is None:
                    self.dry_since = time.monotonic()
                return b"", self.in_total - self.bytes
            d = self.chunks.popleft()
            size = PACE_SLICE
            if self.rejected:
                size = min(size, self.rejected[0][0] - (self.in_total - self.bytes))
            if len(d) > size:
                self.chunks.appendleft(d[size:])
                d = d[:size]
            self.bytes -= len(d)
            if not self.chunks:
                self.dry_since = time.monotonic()
            self.cond.notify_all()
            return d, self.in_total - self.bytes

    def reject_tail(self, offset, seconds, video_pid=None, source_start=0):
        """Skip only this response's bad suffix when playout reaches it.
        Leave absolute parser offsets intact across the handoff."""
        with self.cond:
            # PCR often sits inside a picture. Complete that picture up to
            # the next video PES start, even if the release has passed the
            # estimated cut. Do not retain anything from an all-bad input.
            cursor = self.in_total - self.bytes
            if video_pid is not None and max(offset, cursor) > source_start:
                offset = self.video_boundary(max(offset, cursor), video_pid)
            if offset <= self.in_total - self.bytes:
                self.skip_to(self.in_total)
                self.rejected.clear()
            elif offset < self.in_total:
                self.rejected.append((offset, self.in_total, seconds))
            self.cond.notify_all()

    def video_boundary(self, offset, pid):
        pos = self.in_total - self.bytes
        for chunk in self.chunks:
            if pos + len(chunk) > offset:
                for i in range(max(0, offset - pos), len(chunk) - 187, 188):
                    if pos + i - offset > 2 * 1024 * 1024:
                        return offset
                    if video_start(chunk, i, pid):
                        return pos + i
            pos += len(chunk)
        return offset

    def rejected_seconds(self):
        with self.cond:
            return sum(seconds for _, _, seconds in self.rejected)

    def skip_to(self, offset):
        """Drop what is left before stream offset `offset`; it counts as
        released. Takes the offset, not a count, so it holds after a take or
        a flush too: what has left the reservoir is not dropped again."""
        with self.cond:
            n = offset - (self.in_total - self.bytes)
            while n > 0 and self.chunks:
                d = self.chunks.popleft()
                if len(d) > n:
                    self.chunks.appendleft(d[n:])
                    d = d[:n]
                self.bytes -= len(d)
                n -= len(d)
            self.cond.notify_all()

    def flush(self):
        with self.cond:
            if self.chunks:
                self.dry_since = time.monotonic()
            self.chunks.clear()
            self.rejected.clear()
            self.bytes = 0
            self.cond.notify_all()

    def close(self):
        """The fetcher has ended: wake the prefill and the pacer."""
        with self.cond:
            self.eof = True
            self.cond.notify_all()

    def wake(self):
        with self.cond:
            self.cond.notify_all()

    def wait_prefill(self, min_bytes, max_s):
        t0 = time.monotonic()
        with self.cond:
            while (self.bytes < min_bytes and not self.eof
                   and time.monotonic() - t0 < max_s and not self.stop.is_set()):
                self.cond.wait(0.5)

    def take_dry(self, min_spell):
        """Seconds it sat empty since the last call, in spells of at least
        min_spell. A spell still open counts up to now and goes on from there."""
        now = time.monotonic()
        with self.cond:
            total = sum(part for spell, part in self.dry_spells if spell >= min_spell)
            self.dry_spells.clear()
            if self.dry_since is not None and now - self.dry_since >= min_spell:
                total += now - max(self.dry_since, self.dry_counted_to)
                self.dry_counted_to = now
        return total

    def in_rate(self):
        """Rolling arrival byte rate (fallback when PCR is unavailable). The
        window ends at *now*, not the last arrival - ending at the last arrival
        excluded in-progress gaps and overstated the rate by ~4% on a bursty
        feed, which cancelled the 0.97 release floor (v5 cushion bug)."""
        marks = self.in_marks
        now = time.monotonic()
        while len(marks) > 2 and now - marks[0][0] > RATE_WINDOW_S:
            marks.popleft()
        if len(marks) < 2:
            return RATE_FLOOR
        (t0, b0) = marks[0]
        b1 = self.in_total
        if now - t0 < 5:
            return RATE_FLOOR
        return max((b1 - b0) / (now - t0), RATE_FLOOR)


class ReplaySkip:
    """RESV_REPLAY_SKIP: after a plain reconnect the edge often resends seconds
    that were already ingested. Holds the new connection's bytes until its PCR
    passes the last PCR taken before the seam, drops what came before that
    point, and passes everything through untouched whenever the seam can't be
    placed."""

    def __init__(self, parser, reservoir):
        self.parser = parser
        self.reservoir = reservoir
        self.seam = None
        self.held = bytearray()
        self.scan = self.first = self.prev = None
        self.advanced_at = 0

    def arm(self, allowed=True):
        self.held = bytearray()
        self.scan = self.first = self.prev = None
        self.advanced_at = 0
        p = self.parser
        ready = allowed and REPLAY_SKIP and p.pcr_pid is not None and p.last_pcr is not None
        self.seam = (p.pcr_pid, p.last_pcr) if ready else None

    def _release(self, reason):
        out, self.held = self.held, bytearray()
        self.seam = None
        if reason:
            log(f"replay after reconnect: {reason}; passing through", stderr=False)
        return out

    def release_held(self):
        if self.seam is None or not self.held:
            return b""
        return self._release("connection ended before the seam")

    def running_low(self):
        crate = self.parser.content_rate()
        return crate is not None and self.reservoir.bytes < crate * REPLAY_MIN_CUSHION_S

    def feed(self, data):
        if self.seam is None:
            return data
        held = self.held
        held.extend(data)
        if self.reservoir.bytes + len(held) > MAX_BYTES:
            return self._release("replay does not fit in the reservoir")
        if self.running_low():
            return self._release("reservoir running low")
        if self.scan is None:
            start = ts_sync(held, 0)
            if start < 0:
                return self._release("no TS sync within the hold limit") if len(held) > REPLAY_HOLD_BYTES else b""
            self.scan = self.advanced_at = start
        pid_seam, seam = self.seam
        i = self.scan
        while i + 188 <= len(held):
            if i - self.advanced_at > REPLAY_HOLD_BYTES:
                return self._release("no PCR within the hold limit" if self.first is None
                                     else "PCR not advancing through the replay")
            if held[i] != 0x47:
                return self._release("lost TS sync")
            found = packet_pcr(held, i)
            if found and found[0] == pid_seam:
                _, pcr, disc = found
                if disc:
                    return self._release("discontinuity flag")
                ahead = (pcr - seam) % TS_WRAP_S
                past_seam = 0 < ahead < TS_WRAP_S / 2
                if self.first is None:
                    if past_seam:
                        return self._release("")
                    behind = (seam - pcr) % TS_WRAP_S
                    if behind > REPLAY_MAX_S:
                        return self._release(f"{behind:.0f}s back is beyond RESV_REPLAY_MAX_S")
                    self.first = self.prev = pcr
                    self.advanced_at = i
                else:
                    step = (pcr - self.prev) % TS_WRAP_S
                    if step > REPLAY_STEP_MAX_S:
                        return self._release("PCR not advancing through the replay")
                    if step > 0:
                        self.prev = pcr
                        self.advanced_at = i
                    if past_seam:
                        skipped = (seam - self.first) % TS_WRAP_S
                        log(f"replay after reconnect: skipped {skipped:.1f}s "
                            f"({i / 1e6:.1f}MB) already delivered", stderr=False)
                        del held[:i]
                        self.held = bytearray()
                        self.seam = None
                        return held
            i += 188
        self.scan = i
        return b""


class PacketAligner:
    """Cuts one upstream connection into whole TS packets, so everything in
    the reservoir starts on a packet boundary. align_to_188() on the write side
    counts bytes; that keeps writes aligned only while every byte before them
    was. A connection that started mid-packet, or ended mid-packet (an EOF
    lands wherever the edge stopped), shifted every later write by the
    leftover, for the rest of the tune. Within a connection the bytes are
    contiguous, so after the first sync only the unfinished last packet is
    carried; garbage inside the stream is passed on for the parser to count,
    as before. A connection with no TS sync in its first CHUNK is not a TS at
    all: it passes through, so ffmpeg fails on it as it always did instead of
    the stream going quiet. So does a short answer that never showed a sync
    (an error text, a fragment of under three packets). Either is padded with
    0xFF to the next packet boundary when its connection ends, so whatever
    follows starts back on the grid; ffmpeg skips filler as it skips the junk
    before it."""

    def __init__(self):
        self.carry = b""
        self.state = "seeking"                                        # -> "aligned", or "raw" when there is no TS to align
        self.lead = 0                                                 # bytes dropped before the first packet
        self.passed = 0                                               # bytes passed on unaligned (raw mode)

    def feed(self, data):
        buf_ = self.carry + data if self.carry else data
        self.carry = b""
        if self.state == "raw":
            self.passed += len(buf_)
            return buf_
        start = 0
        if self.state == "seeking":
            start = ts_sync(buf_, 0)
            if start < 0:
                if len(buf_) < CHUNK:
                    self.carry = buf_
                    return b""
                self.state = "raw"
                self.passed = len(buf_)
                log(f"upstream connection: no TS sync in its first {len(buf_) // 1024}KB; passing it on unaligned")
                return buf_
            self.state = "aligned"
            self.lead = start
        end = start + (len(buf_) - start) // 188 * 188
        self.carry = buf_[end:]
        return buf_[start:end]

    def finish(self):
        """The connection is over. Returns (rest, dropped): bytes still to pass
        on (what an unaligned connection left, padded to the packet grid), and
        the unfinished last packet of an aligned stream, which can never
        complete and is dropped."""
        carry, self.carry = self.carry, b""
        if self.state == "aligned":
            return b"", len(carry)
        pad = -(self.passed + len(carry)) % 188
        return carry + b"\xff" * pad, 0


def abort_read(response):
    """Unblock an r.read() stuck in the fetcher thread on a silent socket.
    response.close() cannot: the buffered reader holds its lock for the whole
    blocked read, and close() waits for that lock, i.e. for the socket timeout.
    shutdown() acts on the socket itself and the read returns at once. Called
    through socket.socket so an SSL socket's TLS state is not touched from this
    thread. The read ends at once: an EOF over HTTP, an OSError over TLS; the
    fetcher takes either as the reconnect it asked for."""
    if response is None:
        return
    sock = getattr(getattr(getattr(response, "fp", None), "raw", None), "_sock", None)
    if sock is not None:
        try:
            socket.socket.shutdown(sock, socket.SHUT_RDWR)
            return
        except OSError:
            pass
    try:
        response.close()
    except Exception:
        pass


def edge_of(url):
    """host[:port] of the URL the edge answered from, without any
    user:password@ that the provider URL may carry."""
    return urllib.parse.urlsplit(url).netloc.rpartition("@")[2]


BACKOFF_RESET_BYTES = 1024 * 1024                                      # a connection resets the reconnect backoff after this
BACKOFF_RESET_S = 10.0                                                 # many bytes or this long, not on its first chunk


def is_mp4(head):
    return head[:1] != b"\x47" and head[4:8] == b"ftyp"


NON_TS_SIGNATURES = (
    (b"#EXTM3U", "an HLS playlist"),
    (b"<!doctype", "an HTML page"),
    (b"<html", "an HTML page"),
    (b"<?xml", "an XML document"),
)


def non_ts_kind(head):
    """What a connection's first chunk is when it can never be a live TS, or
    None. Matched on content, not Content-Type (CDNs label live TS as
    video/mp4) and not on 'first byte != 0x47' (a TS may start mid-packet;
    ts_sync resyncs). MP4 is opt-in via RESV_REJECT_MP4; the rest are always
    rejected: ffmpeg's mpegts demuxer cannot play them, and the small body used
    to look like data, which reset the backoff and kept RESV_GIVEUP_TRIES from
    firing."""
    if REJECT_MP4 and is_mp4(head):
        return "an MP4 file"
    if head[:1] == b"\x47":
        return None
    start = head[:16].lstrip(b"\xef\xbb\xbf \t\r\n").lower()
    for sig, kind in NON_TS_SIGNATURES:
        if start.startswith(sig.lower()):
            return kind
    return None


class Upstream:
    """The fetcher thread, which drains the CDN socket eagerly into the
    reservoir, and everything that asks it to reconnect: the corrupt-loop
    watcher on ffmpeg's stderr, the #5 detector and the stall watchdog (#4)."""

    rotation = None
    input_clock = None
    cushion = None
    released_s = None
    startup = None

    def __init__(self, url, ua, reservoir, parser, stop):
        self.url = url
        self.ua = ua
        self.reservoir = reservoir
        self.parser = parser
        self.stop = stop
        self.replay = ReplaySkip(parser, reservoir)
        self.lock = threading.Lock()                                  # guards the request fields below
        self.force = threading.Event()                                # a reconnect has been requested
        self.flush_pending = False                                    # sticky flush request: set by a flush caller, cleared by the fetcher after it flushes
        # Debounce anchors are -inf, not 0.0: monotonic time can be under 90s
        # shortly after host boot, and 0.0 would rate-limit the first forced
        # reconnect then.
        self.last_forced_flush = float("-inf")                        # corrupt-loop / #5 debounce (flush=True)
        self.last_forced_stall = float("-inf")                        # stall watchdog #4 debounce (flush=False)
        self.response = None                                          # live urllib response (for a forced abort)
        self.corrupt_seen = deque()                                   # (monotonic ts, dts) from ffmpeg stderr
        self.arrived_total = 0                                        # bytes off the wire, held replay and dropped partials included
        self.parsed_total = 0
        self.last_arrival = None                                      # monotonic time of the last of them
        self.processing = False                                      # read completed, still handing data to the reservoir
        self.max_gap = 0.0                                            # longest wait between reads since take_max_gap()
        self.reconnects = 0
        self.backoff = 1

    def request_reconnect(self, reason, flush=True):
        """Forced reconnect shared by the corrupt-loop / #5 detectors (flush=True —
        buffer is poisoned) and the stall watchdog (#4, flush=False — buffer is good).
        Debounced PER CLASS (<=1 per 90s each) so a benign stall can never rate-limit
        away a corrupt flush; the flush request is sticky and is never downgraded by a
        concurrent no-flush. Returns True if it fired, False if rate-limited."""
        now = time.monotonic()
        with self.lock:
            if flush:
                if now - self.last_forced_flush <= 90:
                    return False
                self.last_forced_flush = now
                self.flush_pending = True                             # sticky; the fetcher clears it after flushing
            else:
                if now - self.last_forced_stall <= 90:
                    return False
                self.last_forced_stall = now                          # leave flush_pending alone (never downgrade a flush)
            self.force.set()
            # Taken under the lock with the request: once force is set, the next
            # connection the fetcher publishes is the answer to this request, and
            # aborting it would cut the fresh connection instead of the stale one.
            live = self.response
        log(reason)
        abort_read(live)
        return True

    def take_request(self):
        """Fetcher side: consume a pending reconnect request. Returns None when
        there is none, True when the reservoir must be flushed, else False."""
        with self.lock:
            if not self.force.is_set():
                return None
            flush, self.flush_pending = self.flush_pending, False
            self.force.clear()
        return flush

    @property
    def flush_requested(self):
        with self.lock:
            return self.flush_pending

    def register_corrupt(self, dts, stream=0):
        """CDN edges sometimes wedge a single long-lived connection into serving
        the same corrupt packet in a loop, while fresh connections are clean
        (verified live 2026-06-12). Same dts on the same stream reported 3x =>
        reconnect + flush. The stream counts since 6.12.0: video and audio
        timestamps meet every 0.32s at 25fps and 48kHz, so ordinary loss on both
        reported one dts twice, and a third mapped stream could make it three."""
        now = time.monotonic()
        seen = self.corrupt_seen
        seen.append((now, (stream, dts)))
        while seen and now - seen[0][0] > 120:
            seen.popleft()
        same = sum(1 for _, d in seen if d == (stream, dts))
        if same >= 3:
            self.request_reconnect(
                f"corrupt-loop detected in stream (dts={dts} x{same}) - forcing upstream reconnect + buffer flush")

    def stall_watchdog(self):
        """No ingest progress for STALL_S while running => silently wedged upstream
        (socket open, no data, not EOF). urlopen's own timeout is 30s, by which point
        the cushion has drained; this trips sooner and reconnects WITHOUT flushing, to
        grab a fresh front-load while the good buffer keeps draining. STALL_S sits
        above the CDN's normal burst-gap so a normal gap never trips it. A full
        reservoir is not a stall: put() stops reading on purpose then, so the clock
        restarts while it is full."""
        last_in = -1
        last_adv = time.monotonic()
        while not self.stop.wait(2):
            cur = self.arrived_total
            if cur != last_in or self.reservoir.full:
                last_in = cur
                last_adv = time.monotonic()
            elif (time.monotonic() - last_adv > STALL_S and not self.force.is_set()
                    and self.request_reconnect(
                        f"upstream stalled (no data {time.monotonic() - last_adv:.0f}s) - reconnecting, buffer kept",
                        flush=False)):
                last_adv = time.monotonic()

    def take_max_gap(self):
        """The longest wait between arrivals since the last call, the one still
        going included. Reconnects fall inside a gap, a full reservoir does not:
        put() stops the reading on purpose then."""
        gap, self.max_gap = self.max_gap, 0.0
        last = self.last_arrival
        return gap if last is None or self.reservoir.full else max(gap, time.monotonic() - last)

    def ingest(self, d):
        for start in range(0, len(d), CHUNK):
            piece = bytes(d[start:start + CHUNK])
            self.reservoir.put(piece)
            self.parser.feed(piece)                                   # observe outside the reservoir lock
            self.parsed_total = self.reservoir.in_total

    def run(self):
        first = True
        previous_source = None
        tries_without_data = 0
        while not self.stop.is_set():
            flushed = False
            if self.rotation and self.rotation.external and not self.rotation.advance(self):
                break  # input command disappeared during retry backoff
            try:
                if self.take_request():
                    self.reservoir.flush()
                    # The replay held from the connection being dropped goes
                    # with it. Reset only at the next connect, it came back into
                    # the emptied reservoir when that connect failed.
                    self.replay.arm(allowed=False)
                    flushed = True
                    log("flushed reservoir after corrupt-loop reconnect")
                req = urllib.request.Request(self.url, headers={"User-Agent": self.ua})
                r = self.open_source(req) if self.rotation else urllib.request.urlopen(req, timeout=30)
                with self.lock:
                    self.response = r
                # Equal PCRs on different feeds do not imply repeated video.
                # Only a successful open starts a new source's clock.
                source = self.rotation.current if self.rotation else None
                self.replay.arm(allowed=not flushed and source == previous_source)
                self.parser.on_reconnect()
                previous_source = source
                log(f"upstream connected edge={edge_of(r.geturl())}")
                if not first:
                    self.reconnects += 1
                first = False
                try:
                    self.drain(r)
                finally:
                    # The fetcher owns the response. Always close before rotation,
                    # even if the aligner's last pass raised.
                    with contextlib.suppress(Exception):
                        r.close()
            except AssignmentChanged as exc:
                # The relay can still be waiting for the manual replacement.
                if self.rotation.resume_manual(self):
                    continue
                log(f"failover: {exc}, refusing upstream connection")
                break
            except ProfileUnavailable as exc:
                # An admission failure says nothing about source quality. Do
                # not rotate, reorder, or retry an unverified provider URL.
                log(f"failover: {exc}, refusing upstream connection")
                break
            except Exception as e:
                log(f"upstream error {type(e).__name__}: {e}; retry in {self.retry_wait()}s")
            if self.stop.is_set():
                break
            held = b"" if self.flush_requested else self.replay.release_held()
            if held:
                self.ingest(held)
            if self.arrived_total == 0:
                tries_without_data += 1
                if GIVEUP_TRIES and tries_without_data >= GIVEUP_TRIES:
                    log(f"giving up: no data after {tries_without_data} upstream attempts "
                        f"(RESV_GIVEUP_TRIES={GIVEUP_TRIES}); exiting so Dispatcharr can try the next stream")
                    break
            if self.rotation and not self.flush_requested:
                # drain() closed the old response, including on a forced stall.
                # A replacement command is not evidence of media arriving.
                if self.rotation.advance(self):
                    continue
                if self.stop.is_set():
                    break
            if self.force.is_set():
                continue                                             # intentional reconnect: flush + reconnect now, no backoff
            if self.rotation:
                self.stop.wait(self.retry_wait())
            else:
                time.sleep(self.retry_wait())
            self.backoff = min(self.backoff * 2, 8)
        self.reservoir.close()

    def retry_wait(self):
        """Seconds to the next attempt. With the reservoir empty and the exit on a
        dry reservoir still ahead, once a second: at 1s, 2s, 4s the provider could
        be back for 2s when the process gives up on it, with nothing but the
        backoff in the way."""
        last = self.last_arrival
        if (last is not None and not self.reservoir.bytes
                and time.monotonic() - last < DRY_EXIT_S):
            return 1
        return self.backoff

    def drain(self, r):
        """Read one connection until EOF, an error, stop or a reconnect request.
        Only whole TS packets go on to the reservoir (see PacketAligner)."""
        aligner = PacketAligner()
        checked = False
        prefix = b""
        conn_bytes = 0
        conn_t0 = time.monotonic()
        read = getattr(r, "read1", r.read) if self.rotation else r.read
        try:
            while not self.stop.is_set() and not self.force.is_set():
                try:
                    d = read(CHUNK)
                except Exception:
                    if self.force.is_set():
                        break                                        # our own abort unblocked the read; not an error
                    raise                                            # genuine read error -> backoff path in run()
                if not d and not prefix:
                    if not self.force.is_set():                      # an aborted read ends as an EOF too
                        log("upstream EOF")
                    break
                if not checked and self.rotation:
                    # Check the combined prefix, including a short body at EOF.
                    if d and len(prefix) + len(d) < 16:
                        prefix += d
                        continue
                    d, prefix = prefix + d, b""
                if not checked:
                    checked = True
                    kind = non_ts_kind(d)
                    if kind:
                        hint = (" (reservoarr needs a raw MPEG-TS URL, see README)"
                                if kind == "an HLS playlist" else "")
                        log(f"upstream sent {kind}, not a live TS; counted as an attempt without data{hint}")
                        return
                conn_bytes += len(d)
                if len(d) >= CHUNK or conn_bytes >= BACKOFF_RESET_BYTES or time.monotonic() - conn_t0 >= BACKOFF_RESET_S:
                    self.backoff = 1                                  # reset only once a connection has carried real
                    #                                                   data: an empty or tiny answer must keep
                    #                                                   backing off, not hammer the provider at 1/s
                now = time.monotonic()
                if self.last_arrival is not None:
                    self.max_gap = max(self.max_gap, now - self.last_arrival)
                self.last_arrival = now
                self.arrived_total += len(d)
                self.processing = True
                try:
                    self.pass_on(aligner.feed(d))
                finally:
                    self.last_arrival = time.monotonic()              # a put() blocked on a full reservoir is not a gap
                    self.processing = False
        finally:
            with self.lock:
                self.response = None
            rest, tail = aligner.finish()
            if not self.stop.is_set():
                self.pass_on(rest)
                if aligner.lead or tail:
                    log(f"upstream connection ended: dropped {aligner.lead}B before its first TS packet "
                        f"and {tail}B of an unfinished last packet", stderr=False)

    def pass_on(self, d):
        if d:
            d = self.replay.feed(d)
        if d:
            self.ingest(d)


class BridgeDiagnostics:
    """Send optional FFmpeg diagnostics without blocking the media reader."""

    def __init__(self):
        self.link = None
        self.header = None
        self.initial_source = True
        self.lock = threading.Lock()

    def attach(self, link, *, same_source=True):
        with self.lock:
            self.link = link
            if not same_source:
                # FFmpeg probes only once. Even a late header describes the
                # initial input, never the replacement's provider stream.
                self.initial_source = False
                self.header = None
            if self.header:
                self._send(self.header)

    def send(self, text, *, header=False):
        with self.lock:
            if header:
                if not self.initial_source:
                    return
                self.header = text
            self._send(text)

    def _send(self, text):
        if self.link is None:
            return
        # TS packets begin with 0x47. Keep control messages below the
        # bridge's receive limit and drop diagnostics under backpressure.
        message = b"D" + text.encode("utf-8", "replace")
        if len(message) <= 65536:
            with contextlib.suppress(OSError):
                self.link.send(message, socket.MSG_DONTWAIT)


def pass_stream_info(header, line, diagnostics=None):
    """RESV_STREAM_INFO: one info line of ffmpeg's. Collects the input's
    description in `header` and writes it to stderr, without our prefix, at the
    `Output #` line that ends it (ffmpeg prints one per process). Without a
    video size nothing is written, so what Dispatcharr saved from an earlier
    tune stays. Every other info line is dropped. One write: our other threads
    log to stderr too."""
    if line.startswith("Output #"):
        if any(": Video: " in track for track in header):
            for out in (*header, line):
                log(f"ffmpeg: {out}", stderr=False)
            text = "\n".join((*header, line)) + "\n"
            if diagnostics is None:
                write_stderr(text)
            else:
                diagnostics.send(text, header=True)
        else:
            log("stream info not passed on: ffmpeg found no video size at the start of this tune")
    elif line.startswith("Input #") or PROBED_TRACK_RE.match(line):
        header.append(line)


def stderr_watcher(ff, on_corrupt, diagnostics=None):
    """Relay ffmpeg stderr (Dispatcharr's logger reads ours) and hand the dts
    and stream of every `Packet corrupt` line to on_corrupt (the corrupt-loop
    detector)."""
    pat = re.compile(rb"Packet corrupt \(stream = (\d+), dts = (\d+)\)")
    header = []                                                       # pass_stream_info()'s

    def relay(raw):
        line = raw.decode("utf-8", "replace").rstrip()
        # Untagged lines (the second line of a warning, `Last message repeated`,
        # a crash message from outside ffmpeg's logger) go on as they are.
        tag = LEVEL_TAG_RE.match(line) if STREAM_INFO else None
        if tag:
            line = tag[1] + line[tag.end():]
            # ffmpeg prints a last progress line even with -nostats
            if tag[2] == "info" and not (FFMPEG_STATS and line.startswith("frame=")):
                pass_stream_info(header, line.strip(), diagnostics)
                line = ""                                             # not for the log; the corrupt check below still runs
        if line:
            # The progress line is for Dispatcharr's watchdog, not for the
            # journal: at two lines a second it would rotate delaybuf.log
            # away from under the cushion telemetry it exists to keep.
            if diagnostics is not None and FFMPEG_STATS and line.startswith("frame="):
                diagnostics.send(line + "\n")
            else:
                log(f"ffmpeg: {line}", file=not line.startswith("frame="))
        m = pat.search(raw)
        if m:
            on_corrupt(int(m.group(2)), int(m.group(1)))

    pending = b""
    while True:
        # os.read on the fd returns whatever is already in the pipe, raw or
        # buffered. Not read1(): ff is spawned bufsize=0, so stderr is a FileIO,
        # which has no read1. Dispatcharr's stats watchdog needs this real-time.
        chunk = os.read(ff.stderr.fileno(), 4096)
        if not chunk:
            break
        pending += chunk
        # ffmpeg terminates its progress line with \r, so readline() used to hold
        # every one of them until an unrelated \n arrived. Splitting on both is a
        # no-op while RESV_FFMPEG_STATS is off: nothing else ends in \r.
        while True:
            breaks = [i for i in (pending.find(b"\n"), pending.find(b"\r")) if i != -1]
            if not breaks:
                break
            idx = min(breaks)
            raw, pending = pending[:idx], pending[idx + 1:]
            relay(raw)
    # readline() handed back the last line even without a terminator; a crash
    # message on the way out arrives exactly that way.
    if pending:
        relay(pending)


def align_to_188(tail, chunk):
    """TS-packet-aligned write helper. r.read() and the deque produce arbitrary-
    length byte runs, but ffmpeg's mpegts demuxer assumes each write to its stdin
    starts at a 188-byte packet boundary. Mid-packet writes cause spurious
    `timestamp discontinuity` detections plus AAC `channel element X.Y is not
    allocated` errors as half-frames hit the decoder, which present to the viewer
    as audio/video desync drifting worse over a session.

    Discovered 2026-06-16 evening: a live session produced 100+ disc lines per
    minute that disappeared when ffmpeg consumed the same captured upstream as a
    regular file (offline reads naturally land 188-aligned). Fix: only ever pass
    188-multiples downstream; carry the unaligned tail to the next call.

    Counting bytes keeps writes aligned only if every byte before them was on a
    packet boundary; PacketAligner makes that hold at each connection seam
    (6.4.0). This stays as the write-side guard.

    Returns (aligned_bytes, new_tail). Both bytes objects, possibly empty.
    """
    buf_ = tail + chunk if tail else chunk
    n = (len(buf_) // 188) * 188
    return buf_[:n], buf_[n:]


def release_factor(cushion_s, since_release_s):
    """Release rate as a multiple of the content rate: hold the cushion near
    TARGET_S. Floor FLOOR, 1.0 by default: the player is never fed below
    realtime, and the cushion comes from front-load and burst surplus. A
    FLOOR under 1.0 still holds 1.0 for the first GRACE_S - the player owns
    only the small headstart then, and a sub-realtime feed could drain it
    before the bank settles. Ceiling 1.15: bleeding a big cushion faster IS
    the v5 bug. The Pacer's dry-spell payback goes past it, but only by the
    seconds the player lost and only from the cushion above 3s."""
    floor = 1.0 if since_release_s < GRACE_S else FLOOR
    level_err = (cushion_s - TARGET_S) / TARGET_S
    return min(max(1.0 + 0.3 * level_err, floor), 1.15)


class Level(NamedTuple):
    crate: float | None                                               # PCR content rate, None before lock
    rate: float                                                       # pacing reference: crate, else arrival rate
    cush_pcr: float | None                                            # cushion off the PCR clock, None if unmeasurable
    cush: float                                                       # cushion in seconds (PCR, else a byte estimate)
    released_s: float | None = None                                   # content position of the release, None if unmeasurable
    pace_s: float | None = None                                       # the same on the pacing clock, None with no mark past it


class Pacer:
    """Paces the release on the content time it carries (never ffmpeg -re:
    invariant #1). Each slice is charged how far it moves the release on the
    parser's pacing clock, read between the PCR marks on either side of it, so
    a keyframe's bytes go out in the time the keyframe plays for, however many
    they are. A garbage PCR the parser let through costs a quarter of a second
    or so (PCR_STEP_OVER_S). With no mark past the release yet, a slice is
    charged its byte-rate time, and the next position corrects that. Bytes
    alone will not do: the content rate is a 90s average, and a VBR channel ran
    under realtime whenever it was denser than that, down to ~40% of realtime
    when a drop in bitrate ended.

    Time the release falls behind its pace, while the reservoir is dry or a
    write blocks, is owed to the player: see OWED_LINE_S, PAYBACK_*, SPARE_*
    and HELD_EXPIRE_S."""

    def __init__(self, parser, reservoir, start_s=0.0):
        self.parser = parser
        self.reservoir = reservoir
        self.start_s = start_s                                        # content position the release starts at
        self.release_start = time.monotonic()                         # set once; intentionally NOT reset on
        #                                                               reconnect (no per-seam headstart re-dump)
        self.headstart_bytes = 0                                      # byte backstop before PCR lock
        self.debt = 0.0                                               # seconds of sleep owed; under 0, behind the pace
        self.last = None                                              # the previous slice; None before the first
        self.owed = 0.0                                               # seconds behind, once past OWED_LINE_S: paid back slower
        self.owed_at = 0.0                                            # when the last of it fell behind
        self.paid = 0.0                                               # of it paid back since then
        self.paid_total = 0.0                                         # all ever paid back
        self.held = False                                             # re-fell: paid back only out of spare()
        self.lows = deque()                                           # [second, lowest cushion + paid_total in it]
        self.waited_seen = 0.0                                        # reservoir.waited at the last slice
        self.starved = 0.0                                            # of this fall behind, seconds waiting for data
        self.mark = None                                              # pacing-clock position charged up to, None = unanchored
        self.released_total = 0                                       # bytes out of the reservoir at the last measure()
        self.released_s = None                                        # content position at the last measure()
        self.sent_s = 0.0                                             # content released, off the PCR clock
        self.drift_from = None                                        # (monotonic ts, sent_s) at the end of the head start

    def measure(self, released_total):
        crate = self.parser.content_rate()
        rate = crate if crate is not None else self.reservoir.in_rate()
        released_s, pace_s = self.parser.positions(released_total)
        cush_pcr = None if released_s is None else self.parser.cum_pcr - released_s
        if cush_pcr is not None and self.reservoir.rejected:
            cush_pcr = max(0.0, cush_pcr - self.reservoir.rejected_seconds())
        cush = cush_pcr if cush_pcr is not None else self.reservoir.bytes / rate
        # More left than one slice since the last call: a flush. The content
        # it skipped was never released, so it is not charged.
        if released_total - self.released_total > PACE_SLICE:
            self.mark = None
        elif self.released_s is not None:
            self.sent_s += released_s - self.released_s
        self.released_total = released_total
        self.released_s = released_s
        return Level(crate, rate, cush_pcr, cush, released_s, pace_s)

    def pace(self, n, level):
        """Sleep off what releasing n more bytes costs: the content time they
        carry, at the release factor."""
        now = time.monotonic()
        waited = self.reservoir.waited
        wait, self.waited_seen = waited - self.waited_seen, waited     # on an empty reservoir since the last slice
        # Head start: HEADSTART_S seconds of *content* go out unpaced so
        # Plex gets its startup buffer fast; everything else of the CDN's
        # per-connection front-load burst stays banked in the reservoir.
        released_s = level.released_s
        headstart = (now - self.release_start < 15
                     and (released_s - self.start_s < HEADSTART_S if released_s is not None
                          else self.headstart_bytes < 2560 * 1024))
        if headstart or released_s is None or self.drift_from is None:
            self.drift_from = (now, self.sent_s)
        if headstart:
            self.headstart_bytes += n
            self.last = now                                           # the head start is no pause to pay back
            return
        if self.last is None:
            self.last = now                                           # nothing before the first slice is owed
        self.track_spare(now, level.cush_pcr, wait > 0.0)
        expire = HELD_EXPIRE_S if self.held else PAYBACK_EXPIRE_S
        if self.owed and now - self.owed_at > expire:
            why = ("the cushion never had that much to spare" if self.held
                   else f"not enough cushion above {PAYBACK_MIN_CUSHION_S:g}s to pay it from")
            log(f"payback: dropped {self.owed:.1f}s still owed {expire:.0f}s after the release fell behind; {why}",
                stderr=False)
            self.owed = 0.0
            self.held = False
        factor = release_factor(level.cush, now - self.release_start)
        if self.owed:                                                 # no floor under 1.0 while the player is owed
            can_pay = level.cush > PAYBACK_MIN_CUSHION_S and (
                not self.held or self.spare(now) > max(SPARE_MARGIN_S, 2 * self.parser.chunk_s()))
            factor = max(factor, PAYBACK_FACTOR if can_pay else 1.0)
        charge = n / level.rate                                       # content seconds this slice carries
        if level.pace_s is not None:
            if self.mark is not None:
                charge = level.pace_s - self.mark                     # under 0 after byte-rate charges that were too high
            self.mark = level.pace_s
        elif self.mark is not None:
            self.mark += charge
        # Content released at the factor takes 1/factor of its time: the rest
        # is what the player gets back. A correction gives nothing back.
        paid = min(max(charge, 0.0) * (1.0 - 1.0 / factor), self.owed) if factor > 1.0 and self.owed else 0.0
        step = charge / factor - (now - self.last)                    # under 0: the release fell behind by that
        self.debt += step
        self.last = now
        if step < 0.0:
            # The part of it spent waiting for data. Waits that only keep up
            # with the content (a feed at realtime and no cushion) are none.
            self.starved += min(wait, -step)
        if self.debt < -OWED_LINE_S:
            # Too far behind to send at line speed: the reservoir was dry, or a
            # write blocked. This slice went out late: it paid nothing back.
            # Counted as paid, it made a spell that ended in a burst read as a
            # fall behind while paying back.
            self.fell_behind(now)
            return
        if paid:
            self.owed -= paid
            self.paid += paid
            self.paid_total += paid
            if self.owed <= 0.0:
                self.owed = 0.0
                self.held = False
        if self.debt >= 0.0:
            self.starved = 0.0                                        # on its pace: a fall behind starts here
        if self.debt > 0.005:
            # The debt stays: the next call takes the whole sleep off it, so an
            # oversleep is paid back. Zeroing it here lost every oversleep -
            # ~0.23ms per 12ms slice on Linux, 2% under the target rate on an
            # 8 Mbps channel, which a small player buffer runs dry on.
            time.sleep(self.debt)

    def fell_behind(self, now):
        """Book the release's fall behind its pace, more than OWED_LINE_S, as
        owed to the player; it used to be written off. Falling behind again
        while paying back with data waiting is a write that blocked: the debt
        is dropped. Starved, the payback took cushion the feed needed: the
        debt is held."""
        behind = -self.debt
        self.debt = 0.0
        starved = self.starved >= behind / 2
        self.starved = 0.0
        paying = self.owed > 0.0 and self.paid > 0.0
        if paying and not starved:
            log(f"payback: dropped {self.owed + behind:.1f}s; the release fell {behind:.1f}s behind again while "
                f"paying back, with data waiting (a write blocked)", stderr=False)
            self.owed = 0.0
            self.held = False
        else:
            self.owed = min(self.owed + behind, PAYBACK_MAX_S)
            self.owed_at = now
            if paying and not self.held:
                self.held = True
                log(f"payback: release {behind:.1f}s behind again while paying back, reservoir dry; "
                    f"{self.owed:.1f}s owed, held: paid back only out of cushion the last "
                    f"{SPARE_WINDOW_S:.0f}s did not need", stderr=False)
            else:
                how = (f"held: paid back only out of cushion the last {SPARE_WINDOW_S:.0f}s did not need"
                       if self.held else
                       f"paid back at {PAYBACK_FACTOR:g}x from the cushion above {PAYBACK_MIN_CUSHION_S:g}s")
                log(f"payback: release {behind:.1f}s behind its pace (reservoir dry or a write blocked); "
                    f"{self.owed:.1f}s owed, {how}", stderr=False)
        self.paid = 0.0

    def track_spare(self, now, cush_pcr, waited):
        """Keep the lowest cushion of each second for SPARE_WINDOW_S, plus what
        had been paid back by then: less what has been paid back since, it is
        how low the cushion would have gone had that been paid at the start.
        Only off the PCR clock: a byte estimate is no cushion to pay from, and
        without the PCR there is no telling how low it went, so the window
        starts over. A slice that `waited` on an empty reservoir had no cushion
        before it, however much arrived: a dry spell, or a flush that emptied
        the reservoir at once, counts as a low of 0 at its end."""
        if cush_pcr is None:
            self.lows.clear()
            return
        low = self.paid_total + (0.0 if waited else cush_pcr)
        if self.lows and now - self.lows[-1][0] < 1.0:
            self.lows[-1][1] = min(self.lows[-1][1], low)
        else:
            self.lows.append([now, low])
            while now - self.lows[0][0] > SPARE_WINDOW_S:
                self.lows.popleft()

    def spare(self, now):
        """Seconds of cushion the last SPARE_WINDOW_S did not need: the lowest
        it went, less what has been paid back since. Nothing until it has seen
        a whole window."""
        if not self.lows or now - self.lows[0][0] < SPARE_WINDOW_S - 1.0:
            return 0.0
        return min(low for _, low in self.lows) - self.paid_total

    def behind(self):
        """Seconds the release is behind its pace: still owed, plus what goes
        out as fast as data comes in. A dry spell still going is not counted
        until the release resumes."""
        return self.owed + max(-self.debt, 0.0)

    def drift(self):
        """Content released since the head start minus the time that took: how
        far the player's lead has moved. Off the PCR clock and the wall clock,
        not off what was charged: the pacer that ran 1% slow from 6.6.0 to
        6.10.0 was on time by its own books."""
        if self.drift_from is None:
            return 0.0
        since, sent_s = self.drift_from
        return self.sent_s - sent_s - (time.monotonic() - since)


class CorruptionDetector:
    """#5 ingest-side corruption detector: sustained CC/sync errors while bytes
    still flow => wedged/corrupt upstream (fires ~30s before the ffmpeg-stderr
    loop trigger). NOT pcrrej (recoverable). Fed once per stats window with the
    parser's cumulative counters."""

    def __init__(self):
        self.prev = (0, 0, 0)                                         # (cc_errors, sync_losses, in_total) last window
        self.bad_wins = 0

    def window(self, cc_errors, sync_losses, in_total):
        """Returns a detail string when the rule trips this window, else None."""
        dcc = cc_errors - self.prev[0]
        dsy = sync_losses - self.prev[1]
        ingest_adv = in_total - self.prev[2]
        self.prev = (cc_errors, sync_losses, in_total)
        if ingest_adv > 0 and (dcc >= CC_ERR_PER_WIN or dsy >= SYNC_ERR_PER_WIN):
            self.bad_wins += 1
        else:
            self.bad_wins = 0
        if self.bad_wins < TS_SUSTAIN_WINS:
            return None
        detail = f"+{dcc} ccerr/+{dsy} sync this window x{self.bad_wins} windows"
        self.bad_wins = 0
        return detail


class DecodeMonitor:
    """RESV_DECODE_MONITOR, log-only: a second ffmpeg decodes a copy of the
    released video and its error lines are counted in bursts. A provider can
    send a TS that is clean at the packet layer (no CC or sync errors, full
    rate) while the picture inside is damaged; only a decoder sees that.
    The copy never holds up the stream: feed() drops a chunk when the queue is
    full or the analyzer DECODE_BEHIND_MAX_S behind, which keeps its lines near
    the stats they are read against at any bitrate, and the analyzer's errors right after it reaches the hole are not
    counted. An analyzer that exits on its own is logged and the copy stops
    for the rest of the tune."""

    def __init__(self, now=None, context=None):
        now = time.monotonic() if now is None else now
        self.quiet_until = now + DECODE_GRACE_S
        self.context = context                                        # () -> "reconnects=N ccerr=N ...", for the would-fire line
        self.last_error = None
        self.burst_start = None
        self.bursts = deque()
        self.errors = 0
        self.fired = 0
        self.dropped = 0
        self.gap = False                                              # a chunk was dropped since the last one queued
        self.win_errors = 0                                           # raw error lines since the last stats line
        self.win_dropped = 0                                          # chunks dropped since then; feed() and report() share a thread
        self.win_lock = threading.Lock()
        self.q = queue.Queue(maxsize=DECODE_QUEUE_CHUNKS)
        self.proc = None
        self.reader = None
        self.dead = threading.Event()                                 # analyzer gone or closing: stop copying
        self.closing = False
        self.last_lines = deque(maxlen=3)                             # for the exit line: ffmpeg says why before it goes

    def observe(self, line, now):
        """One analyzer stderr line. Returns a detail string when DECODE_BURSTS
        bursts landed within DECODE_WINDOW_S, else None."""
        if not DECODE_ERROR_RE.search(line):
            return None
        with self.win_lock:
            self.win_errors += 1
        if now < self.quiet_until:
            return None
        self.errors += 1
        # A picture that stays broken prints errors without a pause, so a burst
        # also ends after DECODE_BURST_MAX_S: minutes of damage are several
        # bursts, not one that never closes.
        new_burst = (self.last_error is None or now - self.last_error > DECODE_BURST_GAP_S
                     or now - self.burst_start >= DECODE_BURST_MAX_S)
        self.last_error = now
        if not new_burst:
            return None
        self.burst_start = now
        self.bursts.append(now)
        while self.bursts and now - self.bursts[0] > DECODE_WINDOW_S:
            self.bursts.popleft()
        if len(self.bursts) < DECODE_BURSTS:
            return None
        detail = f"{len(self.bursts)} bursts in {now - self.bursts[0]:.0f}s; last: {line.strip()[:120]}"
        self.bursts.clear()
        self.fired += 1
        return detail

    def take_window(self):
        """(error lines, chunks dropped) since the last call."""
        with self.win_lock:
            errors, self.win_errors = self.win_errors, 0
        dropped, self.win_dropped = self.win_dropped, 0
        return errors, dropped

    def start(self):
        try:
            self.proc = subprocess.Popen(DECODE_CMD, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                                         stderr=subprocess.PIPE, bufsize=0)
        except OSError as e:
            log(f"decode monitor: analyzer did not start ({e}); off for this tune")
            return False
        try:
            # After the spawn rather than in a preexec_fn: the analyzer has no
            # input yet, so its decoder threads, which inherit the niceness of
            # the thread that starts them, do not exist either.
            nice = min(19, os.getpriority(os.PRIO_PROCESS, 0) + DECODE_NICE)
            os.setpriority(os.PRIO_PROCESS, self.proc.pid, nice)
        except OSError:
            pass
        threading.Thread(target=self._writer, daemon=True).start()
        self.reader = threading.Thread(target=self._reader, daemon=True)
        self.reader.start()
        log("decode monitor on (log-only)", stderr=False)
        return True

    def feed(self, data):
        if self.dead.is_set():
            return
        now = time.monotonic()
        try:
            behind = now - self.q.queue[0][2]                         # only _writer removes: at worst it just took this one
        except IndexError:
            behind = 0.0
        try:
            if behind > DECODE_BEHIND_MAX_S:
                raise queue.Full
            self.q.put_nowait((data, self.gap, now))
            self.gap = False
        except queue.Full:
            self.dropped += 1
            self.win_dropped += 1
            self.gap = True

    def _writer(self):
        try:
            while not self.dead.is_set():
                item = self.q.get()
                if item is None:
                    break
                data, after_gap, _ = item
                if after_gap:
                    # The analyzer reaches the hole only now, up to a full queue
                    # after the drop: its errors from here are the drop's.
                    self.quiet_until = max(self.quiet_until, time.monotonic() + DECODE_DROP_QUIET_S)
                write_all(self.proc.stdin, data)
        except (OSError, ValueError):
            self.dead.set()
        try:
            self.proc.stdin.close()
        except OSError:
            pass

    def _reader(self):
        fd = self.proc.stderr.fileno()
        pending = b""
        while True:
            try:
                chunk = os.read(fd, 4096)
            except OSError:
                break
            if not chunk:
                break
            *lines, pending = (pending + chunk).split(b"\n")
            pending = pending[-4096:]
            for raw in lines:
                self._line(raw.decode("utf-8", "replace"))
        self._line(pending.decode("utf-8", "replace"))
        self.dead.set()
        if self.closing:
            return
        try:
            rc = self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            rc = None
        if not self.closing:
            last = f"; last: {' | '.join(line[:120] for line in self.last_lines)}" if self.last_lines else ""
            log(f"decode monitor: analyzer exited on its own (rc={rc}{last}); off for this tune", stderr=False)

    def _line(self, line):
        line = line.strip()
        if not line:
            return
        self.last_lines.append(line)
        if self.closing:
            return                                                    # the decoder flushing a frame cut short by close()
        detail = self.observe(line, time.monotonic())
        if detail:
            ctx = f"; {self.context()}" if self.context else ""
            log(f"would-fire: decoded picture corruption ({detail}{ctx}); "
                f"RESV_DECODE_MONITOR is log-only", stderr=False)

    def close(self):
        if self.proc is None:
            return
        self.closing = True
        self.dead.set()
        try:
            self.q.put_nowait(None)
        except queue.Full:
            pass
        try:
            self.proc.terminate()
            self.proc.wait(timeout=5)
        except Exception:
            try:
                self.proc.kill()
            except Exception:
                pass
        if self.reader:
            self.reader.join(timeout=1)
        log(f"decode monitor: errors={self.errors} would-fire={self.fired} dropped={self.dropped}",
            stderr=False)


def announce_audio_codec():
    if AUDIO_CODEC_REQUESTED and AUDIO_CODEC != AUDIO_CODEC_REQUESTED:
        log(f"RESV_AUDIO_CODEC={AUDIO_CODEC_REQUESTED!r} is not one of {', '.join(AUDIO_ARGS)}; "
            f"encoding audio as {AUDIO_CODEC}")


class Stream:
    """One tune: Upstream fills the Reservoir, pump() releases it to ffmpeg
    through the Pacer, and the watchers on both ends run beside it."""

    def __init__(self, url, ua, *, rotation=None):
        self.stop = threading.Event()
        self.parser = TsParser()
        self.reservoir = Reservoir(self.stop)
        upstream = SwitchingUpstream if rotation is not None else Upstream
        self.upstream = upstream(url, ua, self.reservoir, self.parser, self.stop)
        self.upstream.rotation = rotation
        if rotation is not None and HANDOFF_PTS_MS:
            self.upstream.input_clock = InputClock()
        self.detector = CorruptionDetector()
        self.diagnostics = None
        self.decode = None                                            # DecodeMonitor when RESV_DECODE_MONITOR=1
        self.start_s = 0.0                                            # content position of the first release

    def shutdown(self):
        self.stop.set()
        self.reservoir.wake()

    def dry_exit_due(self):
        """Seconds without a byte if it is time to give the channel back to
        Dispatcharr, else None. Called with the reservoir empty and data already
        delivered. Dispatcharr only sees an outage through its health monitor,
        20-25s of dead air and then the same URL first; on exit it acts at once.
        A process that has delivered nothing never gets here: it stays to wait
        for its first byte, which is what lets a channel with no backups recover.
        Junk that no PCR ever came out of does not count as delivered either."""
        if DRY_EXIT_S <= 0 or self.parser.cum_pcr <= 0 or self.upstream.last_arrival is None:
            return None
        now = time.monotonic()
        last = self.reservoir.last_ingest if self.upstream.rotation else self.upstream.last_arrival
        if last is None:
            return None
        silent = now - last
        if silent < max(DRY_EXIT_S, 2 * self.parser.chunk_s()):
            return None
        if self.upstream.rotation and self.upstream.recovering(now):
            return None
        return silent

    def watch_ffmpeg(self, ff):
        """Relay ffmpeg's stderr until it closes, i.e. until ffmpeg is gone. If
        nothing asked it to go (OOM kill, crash), end the stream: with the
        reservoir empty nothing writes to its stdin, so the dead pipe went
        unnoticed and the channel sat on dead air instead of ending, which is
        what lets Dispatcharr retry or fail over."""
        stderr_watcher(ff, self.upstream.register_corrupt, self.diagnostics)
        if self.stop.is_set():
            return
        try:
            rc = ff.wait(timeout=5)
        except subprocess.TimeoutExpired:
            return
        if self.stop.is_set():
            return
        log(f"ffmpeg exited on its own (rc={rc}); shutting down")
        self.shutdown()

    def start_at_keyframe(self, t0):
        """RESV_START_AT_KEYFRAME: wait for the first video random-access packet
        (KEYFRAME_WAIT_S from the tune at most), drop the reservoir up to it, and
        return the PAT and PMT packets to write ahead of it, so ffmpeg opens on
        the tables and an SPS. b"" if none came: release from the start."""
        p, res = self.parser, self.reservoir
        while (p.first_rap is None and not res.eof and not self.stop.is_set()
               and time.monotonic() - t0 < KEYFRAME_WAIT_S):
            time.sleep(0.05)
        if self.stop.is_set():
            return b""
        if p.first_rap is None:
            log(f"no video keyframe {time.monotonic() - t0:.1f}s into the tune; releasing from the start")
            return b""
        res.skip_to(p.first_rap)
        # The head start counts from here, not from the first byte fetched:
        # what was dropped never reached ffmpeg.
        self.start_s = p.released_pcr(p.first_rap) or 0.0
        log(f"starting at the first video keyframe: dropped {p.first_rap / 1e6:.2f}MB ahead of it, "
            f"{time.monotonic() - t0:.1f}s into the tune")
        return b"".join(p.tables[pid] for pid in (0, p.pmt_pid) if pid in p.tables)

    def build_reserve(self):
        """Fill once, before playback. Never pause an existing viewer to refill."""
        up = self.upstream
        source = up.response
        if not RESERVE_WAIT_S or source is None:
            return
        # The initial unpaced release belongs to Dispatcharr, not the reserve.
        goal = TARGET_S + HEADSTART_S
        started = time.monotonic()
        deadline = started + RESERVE_WAIT_S
        while not self.stop.is_set():
            now = time.monotonic()
            media = self.parser.cum_pcr
            if (source is not up.response or up.force.is_set() or up.rotation.detached.is_set()
                    or up.rotation.external or self.reservoir.eof):
                reason = "source_changed"
                break
            if media - self.start_s >= goal:
                reason = "target"
                break
            if self.reservoir.full or now >= deadline:
                reason = "limit"
                break
            self.stop.wait(min(0.05, deadline - now))
        else:
            return
        log(f"failover: initial fill {reason} extra={now - started:.2f}s media={media - self.start_s:.2f}s "
            f"after_headstart={max(0, media - self.start_s - HEADSTART_S):.2f}s target={TARGET_S:g}s",
            stderr=False)

    def run(self):
        self.fetcher = threading.Thread(target=self.upstream.run, daemon=True)
        self.fetcher.start()

        t0 = time.monotonic()
        self.reservoir.wait_prefill(PREFILL_BYTES, PREFILL_MAX_S)
        if self.reservoir.eof and not self.reservoir.bytes:
            log(f"no data before the fetcher gave up ({time.monotonic() - t0:.1f}s); exiting without ffmpeg")
            return
        head = self.start_at_keyframe(t0) if START_AT_KEYFRAME else b""
        if self.upstream.rotation:
            self.build_reserve()
            if self.stop.is_set():
                return
        log(f"prefill done: {self.reservoir.bytes / 1e6:.1f}MB in {time.monotonic() - t0:.1f}s, "
            f"releasing stream to ffmpeg")

        timeline = Timeline(timeline_path(), time.time()) if TS_CHANNEL else None
        offset = output_ts_offset(timeline, time.time())
        ff = subprocess.Popen(ffmpeg_cmd(offset), stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE if timeline else None, stderr=subprocess.PIPE, bufsize=0)
        threading.Thread(target=self.watch_ffmpeg, args=(ff,), daemon=True).start()
        relay = None
        if timeline:
            log(f"ts timeline: channel {TS_CHANNEL} starts at {timeline.origin:.3f}s "
                f"(output offset {timeline.offset:.3f}s)")
            relay = threading.Thread(target=stdout_relay, args=(ff, timeline), daemon=True)
            relay.start()
        elif offset is not None:
            log(f"output timestamps start on the wall clock (offset {offset:.3f}s)")
        if STALL_S > 0 or self.upstream.rotation:
            threading.Thread(target=self.upstream.stall_watchdog, daemon=True).start()
        if DECODE_MONITOR:
            # Reconnect seams and flushes break the decode too: the would-fire
            # line carries the counts that tell them from provider damage.
            monitor = DecodeMonitor(context=lambda: f"reconnects={self.upstream.reconnects} "
                                    f"ccerr={self.parser.cc_errors} sync={self.parser.sync_losses}")
            if monitor.start():
                self.decode = monitor

        def on_term(signum, frame):
            self.shutdown()
            try:
                ff.stdin.close()
            except Exception:
                pass
            try:
                ff.terminate()
            except Exception:
                pass
        signal.signal(signal.SIGTERM, on_term)
        signal.signal(signal.SIGINT, on_term)

        try:
            self.pump(ff, timeline, head)
        except (BrokenPipeError, OSError) as e:
            log(f"stream consumer gone ({type(e).__name__}); shutting down")
        except ValueError:
            # on_term (signal handler, runs in this thread) closes ff.stdin - the
            # close is deliberate: it unblocks a write wedged on a full pipe. But
            # if the signal lands between take() and the write, the write
            # hits a *closed* file object and raises ValueError, not OSError.
            # Expected only during shutdown; anything else is a real bug.
            if not self.stop.is_set():
                raise
            log("shutdown during write (ff.stdin closed by signal handler)")
        finally:
            self.shutdown()
            try:
                ff.stdin.close()
            except Exception:
                pass
            try:
                ff.terminate()
                ff.wait(timeout=5)
            except Exception:
                try:
                    ff.kill()
                except Exception:
                    pass
            if relay:
                relay.join(timeout=RELAY_DRAIN_S)
            if self.decode:
                self.decode.close()
            if timeline:
                timeline.save(time.time())
                if timeline.rejected:
                    log(f"ts timeline: ignored {timeline.rejected} output PTS more than "
                        f"{TS_MAX_LEAD_S:.0f}s ahead of the wall clock")
            log(f"stream wrapper exit (ffmpeg rc={ff.returncode})")

    def pump(self, ff, timeline, head=b""):
        """Release the reservoir to ffmpeg's stdin at the content rate, and log
        the telemetry line every STATS_EVERY_S - also while the reservoir is
        dry, when the cushion it reports is the one thing worth knowing. Returns
        once the fetcher has ended, or once the upstream has been down too long
        with nothing left to release (dry_exit_due)."""
        pacer = Pacer(self.parser, self.reservoir, self.start_s)
        if head:
            write_all(ff.stdin, head)                                 # PAT and PMT ahead of the keyframe
            if self.decode:
                self.decode.feed(head)
        delivered = False
        told_staying = False
        out_since_stats = 0
        last_stats = time.monotonic()
        tail = b""                                                    # see align_to_188(): ffmpeg expects 188-aligned writes
        while not self.stop.is_set():
            d, released_total = self.reservoir.take(timeout=0.5)
            if d is None:
                break
            # Record the input position before measuring. A blocked output can
            # leave this estimate behind while the fetcher keeps filling the buffer.
            received = self.upstream.parsed_total
            level = pacer.measure(released_total)
            startup = self.upstream.startup
            if startup is not None:
                startup.measure(level, self.start_s)
            # Publish the playback position. The fetcher can receive a whole
            # burst before the next cushion measurement on this thread.
            self.upstream.released_s = (None if level.released_s is None else
                                        max(level.released_s, self.start_s + HEADSTART_S))
            self.upstream.cushion = (level.cush, received, time.monotonic())
            if d:
                pacer.pace(len(d), level)
                aligned, tail = align_to_188(tail, d)
                if aligned:
                    if self.upstream.input_clock is not None:
                        aligned = self.upstream.input_clock.apply(aligned, released_total - len(tail) - len(aligned))
                    write_all(ff.stdin, aligned)
                    if self.decode:
                        self.decode.feed(aligned)
                    out_since_stats += len(aligned)
                    delivered = True
                told_staying = False
            elif delivered:
                silent = self.dry_exit_due()
                if silent is not None:
                    refused = claim_dry_exit(self.upstream.url, time.time())
                    if refused is None:
                        log(f"upstream down and reservoir dry (no data {silent:.0f}s); "
                            f"exiting so Dispatcharr can reconnect or fail over")
                        break
                    if not told_staying:
                        told_staying = True
                        since = "marker not writable" if refused == float("inf") else f"last exit {refused:.0f}s ago"
                        log(f"upstream down and reservoir dry (no data {silent:.0f}s); "
                            f"staying, at most one exit per stream URL every {DRY_EXIT_EVERY_S / 60:.0f} min ({since})")
            now = time.monotonic()
            if timeline and now - timeline.saved_at >= TS_SAVE_EVERY_S:
                timeline.save(time.time())
            if now - last_stats >= STATS_EVERY_S:
                self.report(level, out_since_stats / (now - last_stats), pacer.behind(), pacer.drift())
                out_since_stats = 0
                last_stats = now

    def report(self, level, orate, behind, drift):
        p, res = self.parser, self.reservoir
        src = "pcr" if level.cush_pcr is not None else "byte"
        vholes, aholes = p.take_holes_pct()
        log(f"cushion={level.cush:.0f}s({src}) buf={res.bytes / 1e6:.1f}MB "
            f"out={orate * 8 / 1e6:.2f}Mbps in={res.in_rate() * 8 / 1e6:.2f}Mbps "
            f"crate={(level.crate or 0) * 8 / 1e6:.2f}Mbps in_total={res.in_total / 1e6:.0f}MB "
            f"reconnects={self.upstream.reconnects} ccerr={p.cc_errors} "
            f"pcrrej={p.pcr_rejects} disc={p.pcr_disc} sync={p.sync_losses} "
            f"pcr_back={p.pcr_back} vholes={vholes}% aholes={aholes}% "
            f"dry={res.take_dry(max(DRY_SPELL_MIN_S, 2 * p.chunk_s())):.1f}s "
            f"maxgap={self.upstream.take_max_gap():.1f}s owed={behind:.1f}s "
            f"drift={round(drift, 1) + 0.0:+.1f}s",                   # + 0.0: no "-0.0"
            stderr=False)
        if self.decode:
            # Drops too, and here: the closing line is lost to Dispatcharr's
            # SIGKILL, and a hole makes the analyzer print errors of its own.
            errors, dropped = self.decode.take_window()
            if errors or dropped:
                log(f"decode monitor: {errors} decoder error lines, {dropped} chunks dropped this window",
                    stderr=False)
        detail = self.detector.window(p.cc_errors, p.sync_losses, res.in_total)
        if detail:
            if TS_RECONNECT:
                self.upstream.request_reconnect(
                    f"TS corruption detected ({detail}) - forcing upstream reconnect + buffer flush")
            else:
                log(f"would-fire: TS corruption detected ({detail}); "
                    f"RESV_TS_RECONNECT=0 (log-only)", stderr=False)


class Dispatcharr:
    """Only local API calls. No redirects, proxy settings, URLs or keys in logs."""

    def __init__(self, channel):
        self.path = f"/api/channels/channels/{channel}/"
        self.port = int(os.getenv("RESV_API_PORT", "5656"))
        key_file = os.getenv("RESV_API_KEY_FILE", "/data/reservoarr/dispatcharr.key")
        with open(key_file, encoding="utf8") as file:
            meta = os.fstat(file.fileno())
            if not stat.S_ISREG(meta.st_mode) or meta.st_mode & 0o077:
                raise PermissionError("API key file must be private")
            self.key = file.read(4096).strip()
        if not self.key or not self.key.isascii() or any(c.isspace() for c in self.key):
            raise ValueError("invalid API key file")
        channel_data = self.request("GET", self.path)
        if not re.fullmatch("[0-9a-fA-F-]{36}", channel_data["uuid"]):
            raise ValueError("invalid channel UUID")
        self.uuid = channel_data["uuid"]

    def request(self, method, path, data=None, *, timeout=3):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try:
            conn.request(method, path, json.dumps(data) if data is not None else None,
                         {"X-API-Key": self.key, "Content-Type": "application/json"})
            response = conn.getresponse()
            if response.status != 200:
                raise ApiFailure(response.status)
            return json.loads(response.read(4 * 1024 * 1024))
        finally:
            conn.close()

    def status(self, *, timeout=3):
        return self.request("GET", f"/proxy/ts/status/{self.uuid}", timeout=timeout)

    def flushes_packets(self):
        # 0.33 introduced mark_discontinuity(). Earlier releases discarded
        # the short block on change_stream, so they still need OutputTail.
        version = self.request("GET", "/api/core/version/")["version"]
        match = re.match(r"^v?(\d+)\.(\d+)\.", version)
        if not match:
            raise ValueError("unknown Dispatcharr version")
        return tuple(map(int, match.groups())) >= (0, 33)

    def profile_limit(self, source, profile):
        # Ask for the configured cap, never the potentially stale usage count.
        if type(source) is not int or source <= 0 or type(profile) is not int or profile <= 0:
            raise ValueError("missing stream or provider profile")
        stream = self.request("GET", f"/api/channels/streams/{source}/")
        account = stream["m3u_account"]
        if stream.get("id") != source or type(account) is not int or account <= 0:
            raise ValueError("unknown provider account")
        data = self.request("GET", f"/api/m3u/accounts/{account}/profiles/{profile}/")
        limit = data["max_streams"]
        if (data.get("id") != profile or data["account"]["id"] != account
                or data.get("is_active") is not True or type(limit) is not int or limit < 0):
            raise ValueError("unverified provider profile")
        return limit

    def sources(self, *, timeout=3):
        data = self.request("GET", self.path + "?include_streams=true", timeout=timeout)
        entries = data["streams"]
        order = [s["id"] for s in entries]
        if data["uuid"] != self.uuid or len(set(order)) != len(order) or not all(type(i) is int for i in order):
            raise ValueError("invalid stream list")
        eligible = {s["id"]: s["url"] for s in entries if not s.get("is_stale") and s.get("m3u_account")
                    and str(s.get("url", "")).startswith(("http://", "https://"))}
        return order, eligible

    def switch(self, target):
        self.request("POST", f"/proxy/ts/change_stream/{self.uuid}", {"stream_id": target}, timeout=SWITCH_TIMEOUT_S)

    def save(self, order):
        self.request("PATCH", self.path, {"streams": order})


class ApiFailure(Exception):
    pass


def dispatch_snapshot(state):
    """Only aggregate, allowlisted fields from an existing status lookup."""
    phase = state.get("state")
    if phase not in ("active", "connecting", "buffering", "initializing", "stopping", "stopped", "error"):
        phase = "unknown"
    fields = [f"dispatch={phase}"]
    for name in ("client_count", "cushion_remaining", "buffer_index"):
        value = state.get(name)
        if type(value) in (float, int):
            fields.append(f"{name}={value}")
    clients = state.get("clients")
    if (isinstance(clients, list) and clients
            and all(isinstance(c, dict) and type(c.get("bytes_sent")) is int for c in clients)):
        fields.append(f"client_bytes={sum(c['bytes_sent'] for c in clients)}")
    return " ".join(fields)


class Rotation:
    """One failed chain at a time. Only the fetcher writes the saved order."""

    def __init__(self, api, initial, *, flushes_packets=False):
        self.api = api
        self.flushes_packets = flushes_packets
        self.started = initial["started_at"]
        self.current = initial["stream_id"]
        self.origin = initial["buffer_index"]
        self.order = []
        self.failed = []
        self.expected = self.replacement = None
        self.external = False
        self.handoff_lock = threading.Lock()
        self.pts_window = None
        self.recovery_started = None
        self.recovery_s = None
        self.needs_probe = False
        self.promotion_due = self.promotion_delay = 0
        self.last_write = None
        self.attached = threading.Event()
        self.detached = threading.Event()

    def active_session(self, state):
        return (state.get("started_at") == self.started
                and state.get("state") not in ("stopped", "stopping", "error", "offline"))

    def matches(self, state, source):
        return self.active_session(state) and state.get("stream_id") == source

    def has_viewers(self):
        try:
            state = self.api.status()
        except ApiFailure as exc:
            if exc.args[0] == 404:
                return False
            raise
        return bool(state.get("client_count")) and self.active_session(state)

    def resume_manual(self, upstream):
        deadline = time.monotonic() + MANUAL_ATTACH_S
        while not self.external and not upstream.stop.is_set():
            if time.monotonic() >= deadline:
                return False
            upstream.stop.wait(0.05)
        return self.external and not upstream.stop.is_set() and self.advance(upstream)

    def advance(self, upstream):
        """After EOF, read failure or stall. A rejected candidate never counts as failed."""
        self.promotion_due = self.promotion_delay = 0
        if self.recovery_started is None:
            self.recovery_started = time.monotonic()
        try:
            if not self.external and self._advance(upstream):
                return True
            if self.external:
                # A manual handoff can arrive during either API lookup.
                self.failed.clear()
                return self._resume(upstream)
            return False
        except Exception as exc:
            log(f"failover: API unavailable ({type(exc).__name__})")
            # A lost POST reply may have committed. Never blindly open the old URL.
            self.failed.clear()
            if self.expected is not None or self.detached.is_set():
                upstream.stop.set()
            return False
        finally:
            self.expected = None

    def _advance(self, upstream):
        order, eligible = self.api.sources()
        if self.external:
            return False
        if self.failed and order != self.order:
            self.failed.clear()  # operator edits win
            self._check_active(upstream)
            return False
        self.order = order
        if self.current not in order:
            self.failed.clear()
            upstream.stop.set()
            return False
        self.failed.append(self.current)
        seen = {eligible.get(i) for i in self.failed}
        for target in order:
            if target not in eligible or target in self.failed:
                continue
            if eligible[target] in seen:
                self.failed.append(target)
                continue
            if not self._check_active(upstream):
                return False
            with self.handoff_lock:
                if self.external:
                    return False
                self.attached.clear()
                self.replacement = None
                self.expected = target
            log(f"failover: requesting stream {self.current} -> {target}", stderr=False)
            try:
                self.api.switch(target)
            except ApiFailure as exc:
                if exc.args[0] not in (404, 502) or self.detached.is_set():
                    raise
                if not self.matches(self.api.status(), self.current):
                    upstream.stop.set()
                    return False
                self.expected = None
                continue  # unavailable profile, no slot, or rejected switch
            # Dispatcharr can acknowledge a metadata-only switch after
            # provider URL rewriting. No replacement command is launched.
            if not self.attached.is_set() and not self.detached.is_set():
                state = self.api.status()
                with self.handoff_lock:
                    if (self.matches(state, target) and state.get("url") == upstream.url
                            and state.get("client_count") and not upstream.stop.is_set()
                            and not self.detached.is_set() and not self.attached.is_set()):
                        self.current = target
                        self.expected = None
                        seen.add(eligible[target])
                        self.failed.append(target)
                        continue
            return self._resume(upstream)
        self.failed.clear()  # no backup or all failed, keep the saved order
        self._check_active(upstream)
        return False

    def _check_active(self, upstream):
        state = self.api.status()
        with self.handoff_lock:
            if self.external:
                return False
            if (upstream.stop.is_set() or self.detached.is_set() or not state.get("client_count")
                    or not self.matches(state, self.current)):
                upstream.stop.set()
                return False
        return True

    def _resume(self, upstream):
        attached = self.attached.wait(ATTACH_TIMEOUT_S)
        with self.handoff_lock:
            if not attached or not self.replacement or upstream.stop.is_set():
                upstream.stop.set()
                return False
            target, url, ua = self.replacement
            if target != self.current or url != upstream.url:
                self.needs_probe = True
            self.current, upstream.url, upstream.ua = target, url, ua
            self.expected = None
            self.external = False
        log(f"failover: selected stream {self.current}, retaining buffered media")
        # Allow a just-closed TCP connection to drain. The provider can
        # still reject the next open, in which case retries remain serial.
        upstream.stop.wait(0.35)
        return True

    def confirmed(self):
        """Return False only while a healthy candidate needs another attempt."""
        if not self.failed:
            return True
        if time.monotonic() < self.promotion_due:
            return False
        try:
            retry = self._save_priority()
        except Exception as exc:
            retry = type(exc).__name__
            transient = isinstance(exc, (OSError, http.client.HTTPException))
            if isinstance(exc, ApiFailure):
                code = exc.args[0]
                transient = code in (408, 429) or 500 <= code < 600
                retry = f"http-{code}"
            if not transient:
                log(f"failover: priority update failed ({retry}), keeping playback")
                retry = None
        if retry:
            # Keep observing packets in the meantime. Never retry a PATCH
            # blindly: a lost reply can mean the first write succeeded.
            self.promotion_delay = min(30, self.promotion_delay * 2 or 5)
            self.promotion_due = time.monotonic() + self.promotion_delay
            log(f"failover: promotion deferred stream={self.current} reason={retry} "
                f"retry_after={self.promotion_delay}s", stderr=False)
            return False
        self.failed.clear()
        return True

    def _save_priority(self):
        """Re-read order and session on every attempt, including after a lost reply."""
        order, _ = self.api.sources(timeout=STATUS_TIMEOUT_S)
        # A busy profile may have been skipped. Keep it ahead of failed
        # sources, but make the verified winner first on the next tune.
        new = [self.current] + [s for s in self.order if s != self.current and s not in self.failed] + self.failed
        if order == new:
            log(f"failover: stream {self.current} already first, priorities verified", stderr=False)
            return None
        if order != self.order or self.current not in order:
            log("failover: channel edited during switch, leaving priorities alone")
            return None
        state = self.api.status(timeout=STATUS_TIMEOUT_S)
        if (not self.matches(state, self.current) or not state.get("client_count")
                or self.detached.is_set() or self.external):
            log(f"failover: promotion skipped stream={self.current} reason=session-changed-or-inactive",
                stderr=False)
            return None
        if state.get("state") in ("buffering", "connecting", "initializing"):
            return state["state"]
        if state.get("state") == "active":
            self.api.save(new)
            log(f"failover: promoted stream {self.current}, moved failed streams {self.failed} to the end "
                f"({dispatch_snapshot(state)})")
        return None


class ProfileUnavailable(Exception):
    """Stop this input without treating an admission failure as bad video."""


class AssignmentChanged(ProfileUnavailable):
    """A manual handoff may have invalidated the previous assignment."""


class ProfileGuard:
    """One Linux abstract socket per occupied M3U profile slot.

    bind() is the atomic claim across channel workers. No Redis counter,
    PID registry, stale file or expiry timer. A crash releases the socket.
    """

    def __init__(self):
        self.sock = None
        self.profile = self.slot = None

    def close(self):
        if self.sock is not None:
            self.sock.close()
            self.sock = self.profile = self.slot = None

    def claim(self, profile, limit):
        if self.sock is not None and self.profile == profile and self.slot < limit:
            return  # keep our slot across retries and same-profile failover
        self.close()  # the old HTTP response is already closed
        if limit == 0:
            return  # Dispatcharr explicitly configured unlimited streams
        for slot in range(limit):
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            try:
                sock.bind(f"\0reservoarr-m3u-{profile}-{slot}")
            except OSError as exc:
                sock.close()
                if exc.errno != errno.EADDRINUSE:
                    raise
                continue
            self.sock, self.profile, self.slot = sock, profile, slot
            return
        raise ProfileUnavailable(f"provider profile {profile} is at its local limit ({limit})")

    def admit(self, rotation, url):
        try:
            state = rotation.api.status()
            if not rotation.matches(state, rotation.current) or state.get("url") != url:
                raise AssignmentChanged("stale channel assignment")
            profile = state["m3u_profile_id"]
            limit = rotation.api.profile_limit(rotation.current, profile)
            # A stop can free Dispatcharr's counter just before the old
            # worker finishes closing. Wait locally, without probing media.
            deadline = time.monotonic() + ADMISSION_WAIT_S
            while True:
                try:
                    self.claim(profile, limit)
                    break
                except ProfileUnavailable:
                    if rotation.detached.wait(0.05):
                        raise AssignmentChanged("input detached during admission") from None
                    if time.monotonic() >= deadline:
                        raise
            # The slot belongs to the provider profile, not to a channel,
            # input profile or a stream. Verify the assignment is still ours.
            # Dispatcharr starts the manager thread before registering the
            # first client. Only wait for an initial, still-connecting tune.
            deadline = time.monotonic() + ADMISSION_WAIT_S
            while True:
                latest = rotation.api.status()
                viewers = latest.get("client_count")
                if (type(viewers) is not int or viewers != 0 or state.get("client_count") != 0
                        or latest.get("state") not in ("connecting", "initializing")
                        or not rotation.matches(latest, rotation.current) or latest.get("url") != url
                        or latest.get("m3u_profile_id") != profile or time.monotonic() >= deadline
                        or rotation.detached.wait(0.05)):
                    break
            if (not rotation.matches(latest, rotation.current) or latest.get("url") != url
                    or latest.get("m3u_profile_id") != profile or type(viewers) is not int or viewers <= 0):
                raise AssignmentChanged("channel stopped or changed during admission")
        except ProfileUnavailable:
            raise
        except Exception as exc:
            raise ProfileUnavailable(f"cannot verify provider capacity ({type(exc).__name__})") from exc


def handoff_budget(measured):
    # In a new tune allow six seconds for the old response to close, the
    # bridge to be replaced and usable media to arrive. Leave extra time
    # for sampling, confirmation and a final video packet.
    return (6.0 if measured is None else min(12.0, max(2.0, measured))) + 1.5


def loss_threshold(reserve, measured=None):
    budget = handoff_budget(measured)
    if FAILOVER_RESERVE_S and reserve <= budget + 0.5:
        # Normal bursts can be several seconds apart. With little left,
        # never require three missing seconds out of a two-second reserve.
        minimum = max(0.5, min(3.0, reserve / 3))
        return min(FAILOVER_MIN_S, max(minimum, reserve - budget + 3.0))
    if reserve <= FAILOVER_RESERVE_S:
        return min(FAILOVER_MIN_S, max(3.0, reserve))
    return FAILOVER_MIN_S


def persistent_drain(history, now):
    """Compare best delivery and highest reserve in four complete ten-second periods.

    A constant 0.98x input loses 200 ms every ten seconds even after the
    one-minute shortfall stops increasing. Measure loss before window expiry.
    """
    if not DRAIN_STEP_MS or not history or now - history[0][1] < 40:
        return None
    debt = [math.inf] * 4
    peak = [-math.inf] * 4
    _, _, lag, reserve = history[-1]
    recent = None
    for _, t, loss, bank in reversed(history):
        age = now - t
        if age >= 40:
            break
        i = int(age // 10)
        debt[i] = min(debt[i], loss)
        peak[i] = max(peak[i], bank)
        if recent is None and age >= 5:
            recent = lag - loss, bank - reserve
    step = DRAIN_STEP_MS / 1000
    if recent is None or min(recent) < step / 2:
        return None
    if any(debt[i] - debt[i + 1] < step or peak[i + 1] - peak[i] < step for i in range(3)):
        return None
    return debt[0] - debt[3], peak[3] - peak[0]


class ReserveTrend:
    """Log-only comparison using completed input peaks, even below the refill threshold."""

    def __init__(self):
        self.peaks = deque()
        self.group = -math.inf
        self.pending = self.fit = None

    def sample(self, now, reserve):
        while self.peaks and now - self.peaks[0][0] >= PROMOTE_SHADOW_S:
            self.peaks.popleft()
            self.fit = None
        if reserve is None:
            return
        if now - self.group >= 1:
            if self.pending and now - self.pending[0] < PROMOTE_SHADOW_S:
                self.peaks.append(self.pending)
                self.fit = None
            self.group = now
            self.pending = now, reserve
        elif reserve > self.pending[1]:
            self.pending = now, reserve

    def estimate(self):
        # The partial burst can still grow. Refit only when the completed set changes.
        if len(self.peaks) < 3:
            return None
        if self.fit is None:
            self.fit = self.regression(self.peaks)
        return self.fit

    @staticmethod
    def regression(peaks):
        n = len(peaks)
        x = sum(t for t, _ in peaks) / n
        y = sum(r for _, r in peaks) / n
        xx = sum((t - x) ** 2 for t, _ in peaks)
        slope = sum((t - x) * (r - y) for t, r in peaks) / xx
        residual = sum((r - y - slope * (t - x)) ** 2 for t, r in peaks)
        error = 30000 * math.sqrt(residual / ((n - 2) * xx))
        return -30000 * slope, error

    def recovery_window(self, now):
        """Weight each minute equally. Exclude the pending group and the 300s boundary."""
        recent = []
        counts, sums = [0] * 5, [0.0] * 5
        for t, reserve in reversed(self.peaks):
            minute = int((now - t) // 60)
            if minute >= 5:
                break
            counts[minute] += 1
            sums[minute] += reserve
            recent.append((t, reserve))
        if min(counts) < PROMOTE_SHADOW_PEAKS:
            return None
        a, b, c, d, _ = (total / n for total, n in zip(sums, counts, strict=True))
        loss, _ = self.regression(recent)
        return loss, 500 * ((a - c) + (b - d)), 1000 * min(a - c, b - d)


class BackupHealth:
    """Observe one replacement response. Only the fetcher updates this."""

    def __init__(self, now, parser, stream_id=None):
        self.stream_id = stream_id
        self.shadow_only = False
        self.shadow_since = self.shadow_result = None
        self.last_shadow = -math.inf
        self.last_report = self.last_reset = -math.inf
        self.reset(now, parser)

    @staticmethod
    def errors(parser):
        return (parser.sync_losses, parser.cc_errors, parser.pcr_back, parser.pcr_rejects, parser.pcr_disc)

    def reset(self, now, parser):
        self.trend = ReserveTrend() if PROMOTE_SHADOW_S else None
        self.catchup_reserve = None
        self.ready_reported = set()
        self.start = self.recovered = self.group = self.progress = now
        self.gap_held = False
        self.reserve = None
        self.recent_peaks = deque()
        self.recent_deficit = 0.0
        self.last_low = -math.inf
        self.stable_times = deque()
        self.pts = self.last_pts = parser.video.last
        self.pcr = self.last_pcr = parser.cum_pcr
        self.counters = self.errors(parser)
        self.peaks = deque([(now, 0.0)])
        self.reserves = deque()
        self.peak = self.prev_peak = self.deficit = self.refill_gap = 0.0
        self.refills = self.declines = self.prev_declines = 0

    def reserve_drop_ms(self):
        """Least-squares loss per 30 seconds, independent of the observation window."""
        if len(self.reserves) < 2:
            return None
        mean = sum(t for t, _ in self.reserves) / len(self.reserves)
        variance = sum((t - mean) ** 2 for t, _ in self.reserves)
        # Center both axes so a flat reserve has exactly zero loss even
        # when timestamps are large and the configured tolerance is zero.
        base = self.reserves[0][1]
        slope = sum((t - mean) * (s - base) for t, s in self.reserves) / variance
        return max(0.0, -30000 * slope)

    def shadow_recovery(self, now, normal, long_ok):
        """Only the first eligible reading can anchor a later log-only recovery."""
        if not PROMOTE_SHADOW_CATCHUP_S or PROMOTE_SHADOW_S < 300 or now - self.start < 300:
            return False, "disabled" if not PROMOTE_SHADOW_CATCHUP_S else "history"
        if not normal or self.reserve < PROMOTE_STABLE_RESERVE_S or now - self.last_low <= 60:
            return False, "route-or-reserve"
        if self.shadow_since is None:
            if self.trend.recovery_window(now) is None:
                return False, "coverage"
            self.catchup_reserve = self.reserve
            return False, "first"
        if self.catchup_reserve is None:
            return False, "no-anchor"
        if not long_ok:
            return False, "input-trend"
        if now - self.shadow_since < PROMOTE_SHADOW_CATCHUP_S:
            return False, "spacing"
        if self.deficit > 0 or self.reserve < self.catchup_reserve:
            return False, "not-caught-up"
        window = self.trend.recovery_window(now)
        if window is None:
            return False, "coverage"
        loss, gain, weaker = window
        ok = loss <= 1e-6 and weaker >= -1e-6 and gain >= PROMOTE_SHADOW_GAIN_MS - 1e-6
        return ok, (f"{'passed' if ok else 'insufficient'} loss_5m_ms_30s={loss:.2f} "
                    f"gain_ms={gain:.2f} weaker_gain_ms={weaker:.2f} "
                    f"first_reserve={self.catchup_reserve:.2f}s")

    def shadow_ready(self, now):
        """Called only at real eligibility. Never authorize or delay a priority write."""
        if self.trend is None:
            return True
        fit = self.trend.estimate()
        drop = self.reserve_drop_ms()
        detail = "loss_ms_30s=unknown"
        reason = "history"
        if fit is not None:
            loss, error = fit
            limit = min(PROMOTE_SHADOW_MAX_MS, max(PROMOTE_SHADOW_MIN_MS, PROMOTE_SHADOW_FACTOR * error))
            detail = f"loss_ms_30s={loss:.2f} error_ms={error:.2f} limit_ms={limit:.2f}"
            if drop > PROMOTE_SHADOW_MAX_MS + 1e-6:
                reason = "refill-trend"
            else:
                reason = "input-trend" if loss > limit + 1e-6 else "within-limit"
        normal = self.deficit <= PROMOTE_DEFICIT_MS / 1000 + 1e-6
        if fit is not None and (reason == "refill-trend" or
                                (reason == "input-trend" and self.shadow_since is None)):
            recovered, evidence = self.shadow_recovery(now, normal, loss <= limit + 1e-6)
            detail += f" recovery={evidence}"
            if recovered:
                reason = "reserve-rebuilt"
        ready = reason in ("within-limit", "reserve-rebuilt")
        route = "caught-up" if normal else "stable-refills"
        if self.shadow_since is None:
            self.shadow_since = now
        if self.shadow_result != (route, ready) or now - self.last_shadow >= 30:
            peaks = self.trend.peaks
            span = peaks[-1][0] - peaks[0][0] if peaks else 0
            log(f"failover: promotion shadow stream={self.stream_id} route={route} "
                f"would={'promote' if ready else 'hold'} reason={reason} "
                f"age={now - self.start:.2f}s extra_wait={now - self.shadow_since:.2f}s "
                f"peaks={len(peaks)} span={span:.2f}s reserve={self.reserve:.2f}s "
                f"deficit_ms={self.deficit * 1000:.1f} refill_loss_ms_30s={drop:.2f} {detail}", stderr=False)
            self.shadow_result = route, ready
            self.last_shadow = now
        return ready

    def report(self, now, action, reason):
        if self.shadow_only:
            # After a hypothetical hold the reserve may recover while another
            # delivery check still fails. Explain that gap without suggesting
            # the live promotion was blocked or requesting another write.
            if action not in ("held", "reset") or now - self.last_shadow < 30:
                return
            fit = self.trend.estimate()
            loss = "unknown" if fit is None else f"{fit[0]:.2f}"
            action = (f"shadow would=wait gate={action} extra_wait={now - self.shadow_since:.2f}s "
                      f"loss_ms_30s={loss}")
            self.shadow_result = None
            self.last_shadow = now
        drop = self.reserve_drop_ms()
        trend = "unknown" if drop is None else f"{drop:.1f}"
        reserve = "unknown" if self.reserve is None else f"{self.reserve:.2f}s"
        first_age = f"{now - self.stable_times[0]:.2f}s" if self.stable_times else "none"
        log(f"failover: promotion {action} stream={self.stream_id} reason={reason} "
            f"age={now - self.start:.2f}s refills={self.refills}/{PROMOTE_REFILLS} "
            f"gap={now - self.recovered:.2f}s last_refill_gap={self.refill_gap:.2f}s deficit={self.deficit:.3f}s "
            f"reserve={reserve} reserve_floor={PROMOTE_RESERVE_S}s media_gap={now - self.progress:.2f}s "
            f"declines={self.declines}/{PROMOTE_DECLINES} reserve_peaks={len(self.reserves)} "
            f"reserve_drop_ms_30s={trend} trend_limit_ms={PROMOTE_TREND_MS} "
            f"recent_deficit_ms={self.recent_deficit * 1000:.1f} stable_first_age={first_age} "
            f"stable_limit_ms={PROMOTE_STABLE_DEFICIT_MS} stable_trend_ms={PROMOTE_STABLE_TREND_MS}", stderr=False)

    def restart(self, now, parser, reason):
        if now - self.last_reset >= 2:
            self.report(now, "reset", reason)
            self.last_reset = now
        self.reset(now, parser)
        return False

    def refill(self, now, lead, reserve):
        # Coalesce packet reads into one peak per second at most. For a
        # continuous feed this counts sustained delivery. For batched input
        # the first, partially recovered packet is rarely the true peak.
        gap = now - self.recovered
        self.recovered = now
        new_group = now - self.group >= 1
        # Unlike the delivery high-water mark, the trend needs every
        # refill, including lower peaks. The initial fill precedes paced
        # playback and can make a draining source look like it is gaining.
        if reserve is not None and (new_group or self.refills):
            if new_group or not self.reserves or self.reserves[-1][0] < self.group:
                self.reserves.append((now, reserve))
            elif reserve > self.reserves[-1][1]:
                self.reserves[-1] = (now, reserve)
        if new_group:
            self.refill_gap = gap
            self.prev_peak, self.prev_declines = self.peak, self.declines
            self.group, self.peak = now, lead
            self.refills += 1
        elif lead <= self.peak:
            return
        else:
            self.peak = lead
        # Keep only potential maxima, one per group. An unusually early
        # burst ages out after a full observation window of later evidence.
        while self.peaks and self.peaks[-1][1] <= self.peak:
            self.peaks.pop()
        self.peaks.append((now, self.peak))
        if self.refills:
            self.declines = self.prev_declines + 1 if self.peak < self.prev_peak - 1e-6 else 0

    def track_recent(self, now, lead, reserve):
        # Include every input read, even when it cannot count as a refill.
        # A monotone queue retains the best lead in the last window.
        peaks = self.recent_peaks
        while peaks and now - peaks[0][0] > PROMOTE_STABLE_WINDOW_S:
            peaks.popleft()
        while peaks and peaks[-1][1] <= lead:
            peaks.pop()
        peaks.append((now, lead))
        self.recent_deficit = peaks[0][1] - lead
        if self.stable_times and now - self.stable_times[0] > PROMOTE_STABLE_MAX_S:
            while self.stable_times and now - self.stable_times[0] > PROMOTE_STABLE_MAX_S:
                self.stable_times.popleft()
            if not self.stable_times:
                self.report(now, "held", "stable-expired")

    def stable_hold(self, now, drop, content_ok):
        # Only called for a real refill that passed the shared delivery checks.
        if now - self.start < PROMOTE_STABLE_WINDOW_S:
            return "stable-history"
        if self.reserve < PROMOTE_STABLE_RESERVE_S:
            return "stable-reserve"
        if now - self.last_low <= PROMOTE_STABLE_WINDOW_S:
            return "stable-floor"
        if self.recent_deficit > PROMOTE_STABLE_RECENT_MS / 1000 + 1e-6:
            return "stable-recent"
        if drop > PROMOTE_STABLE_TREND_MS + 1e-6:
            return "stable-trend"
        if content_ok is not None and not content_ok():
            self.stable_times.clear()
            return "stable-content"
        # Preserve overlapping pairs. If the oldest sample expires, a later
        # qualifying refill may still be in range. Never move the first one.
        if self.stable_times and now - self.stable_times[0] >= PROMOTE_STABLE_MIN_S:
            return None
        self.stable_times.append(now)
        if len(self.stable_times) == 1:
            self.report(now, "held", "stable-first")
            self.last_report = now
        return "stable-wait"

    def healthy(self, now, parser, reserve, *, content_ok=None):
        pcr, pts = parser.cum_pcr, parser.video.last
        elapsed = now - self.start
        advanced = pcr - self.pcr
        # A startup surplus raises the high-water mark. It cannot pay for
        # later underdelivery. Compare against the peak, never the trough
        # just before a provider releases its next batch.
        lead = advanced - elapsed
        while len(self.peaks) > 1 and now - self.peaks[0][0] > PROMOTE_S:
            self.peaks.popleft()
        # Count a boundary refill only once in a window of regular bursts.
        while self.reserves and now - self.reserves[0][0] >= PROMOTE_S:
            self.reserves.popleft()
        self.reserve = reserve
        self.deficit = max(0.0, self.peaks[0][1] - lead)
        # The shadow floor applies even with the stable-refill path disabled.
        if reserve is None or reserve < PROMOTE_STABLE_FLOOR_S:
            self.last_low = now
        if self.trend is not None and elapsed >= 1:
            self.trend.sample(now, reserve)
        if PROMOTE_STABLE_DEFICIT_MS > PROMOTE_DEFICIT_MS:
            self.track_recent(now, lead, reserve)
        counters = self.errors(parser)
        if counters != self.counters:
            names = ("sync-loss", "cc-error", "pcr-back", "pcr-reject", "pcr-discontinuity")
            reason = next(name for name, old, new in zip(names, self.counters, counters, strict=True) if old != new)
            return self.restart(now, parser, reason)
        if pts is None or self.pts is None:
            return self.restart(now, parser, "missing-video-pts")
        # Test the previous progress time BEFORE accepting a catch-up packet.
        # A full reservoir cannot excuse a stopped video or transport clock.
        if now - self.progress > PROMOTE_GAP_S:
            return self.restart(now, parser, "media-gap")
        if now - self.recovered > PROMOTE_GAP_S:
            if (not PROMOTE_RESERVE_S or reserve is None or reserve < PROMOTE_RESERVE_S
                    or self.refills < PROMOTE_REFILLS or len(self.reserves) < 2):
                return self.restart(now, parser, "recovery-gap")
            # Keep the evidence, including any downward trend. This is not
            # a refill. All saving checks below still apply on recovery.
            if not self.gap_held:
                self.report(now, "held", "reserve-protected")
                self.gap_held = True
        # Ignore duplicate samples and reordered pictures. A stalled clock
        # cannot refresh the gap timer, even with packets still arriving.
        if pcr <= self.last_pcr or not 0 < (pts - self.last_pts) % (1 << 33) < (1 << 32):
            return False
        self.last_pcr, self.last_pts = pcr, pts
        video = ((pts - self.pts) % (1 << 33)) / 90000
        if abs(video - advanced) > 1:
            return self.restart(now, parser, "video-clock-drift")
        self.progress = now
        if self.deficit <= PROMOTE_RECOVERY_MS / 1000 + 1e-6:
            if self.gap_held:
                self.report(now, "resumed", "refill-recovered")
                self.gap_held = False
            self.refill(now, lead, reserve)

        normal = self.deficit <= PROMOTE_DEFICIT_MS / 1000 + 1e-6
        if not normal and self.deficit > min(PROMOTE_STABLE_DEFICIT_MS, PROMOTE_RECOVERY_MS) / 1000 + 1e-6:
            reason = "delivery-deficit"
        elif self.declines >= PROMOTE_DECLINES:
            reason = "falling-peaks"
        elif elapsed < PROMOTE_S:
            reason = "observation"
        elif self.refills < PROMOTE_REFILLS:
            reason = "too-few-refills"
        elif advanced < elapsed * 0.95 or video < elapsed * 0.90:
            reason = "media-rate"
        elif reserve is None or (drop := self.reserve_drop_ms()) is None:
            reason = "reserve-history"
        elif drop > PROMOTE_TREND_MS + 1e-6:
            reason = "reserve-trend"
        else:
            reason = None if normal else self.stable_hold(now, drop, content_ok)
        if reason is None:
            # A failed priority write can leave the same candidate under observation.
            route = "caught-up" if normal else "stable-refills"
            if route not in self.ready_reported:
                self.report(now, "delivery-ready", route)
                self.ready_reported.add(route)
            return True
        if now - self.last_report >= 10:
            self.report(now, "held", reason)
            self.last_report = now
        return False


class AnalysisTrace:
    """Report the same samples used by the watcher, without polling the API again."""

    def __init__(self, upstream):
        self.upstream = upstream
        self.last = time.monotonic()
        self.media = upstream.parser.cum_pcr
        self.waited = upstream.reservoir.waited
        self.detailed_until = self.last + 3.0
        self.source = upstream.rotation.current
        self.low = False
        self.phase = None

    def record(self, sampled_at, loss, decision):
        up = self.upstream
        rot = up.rotation
        # A lookup can take appreciable time. Timestamp the current levels
        # after the lookup and keep the age of the original loss observation.
        now = time.monotonic()
        sample = up.cushion
        startup = up.startup
        if sample is None:
            if startup is not None:
                log(f"failover: sample stream={rot.current} phase=prefill startup_age={now - startup.started:.2f}s "
                    f"decision={decision} {up.analysis_check}", stderr=False)
            return
        reserve = sample[0]
        low = reserve <= max(FAILOVER_RESERVE_S, handoff_budget(rot.recovery_s) + 0.5)
        if up.response is None or rot.detached.is_set() or up.force.is_set():
            phase = "handoff"
        elif up.probe is not None:
            phase = "probe"
        elif up.reservoir.full:
            phase = "full"
        elif not up.reservoir.bytes:
            phase = "empty"
        else:
            phase = "low" if low else "playing"
        # Log the first seconds of drain and recovery at the watcher cadence.
        # Bound the volume on a feed that runs near empty indefinitely.
        changed = self.phase != phase
        if (rot.current != self.source or (changed and phase in ("handoff", "probe"))
                or (low and not self.low and self.phase is not None)):
            self.detailed_until = now + 12.0
        self.source, self.phase, self.low = rot.current, phase, low
        dt = now - self.last
        if (decision == "hold" and now > self.detailed_until and dt < STATS_EVERY_S
                and not (changed and dt >= 1.0) and not (loss >= 3 and dt >= 2.0)):
            return
        media, waited = up.parser.cum_pcr, up.reservoir.waited
        last = rot.last_write
        age = "n/a" if last is None else f"{max(0, now - last):.2f}s"
        pending = up.reservoir.in_total - sample[1]
        detail = (f" startup_age={now - startup.started:.2f}s usable={startup.usable:.2f}s"
                  if startup is not None else "")
        log(f"failover: sample stream={rot.current} phase={phase} elapsed={dt:.2f}s "
            f"media_in={media - self.media:.2f}s reserve={reserve:.2f}s loss={loss:.2f}s "
            f"threshold={up.switch_threshold(reserve):.2f}s "
            f"budget={handoff_budget(rot.recovery_s):.2f}s input_wait={waited - self.waited:.2f}s "
            f"pipe_idle={age} pending_bytes={pending} processing={int(up.processing)} "
            f"check_ms={(now - sampled_at) * 1000:.0f} decision={decision} {up.analysis_check}{detail} "
            f"trickling={int(up.trickling)} slow_drain={int(up.drain_trend is not None)}", stderr=False)
        self.last, self.media, self.waited = now, media, waited


def video_checks():
    return bool(BLACK_S or FROZEN_S)


class ContentState:
    """One response, one FFmpeg media clock. Wall time only guards stale results."""

    def __init__(self):
        self.reset()

    def reset(self):
        self.dark = self.still = self.quiet = None
        self.audio_end = self.video_time = None
        self.picture = self.source_height = self.audio_seen = None

    def audio(self, pts, peak):
        if self.audio_end is None or abs(pts - self.audio_end) > 0.05:
            self.quiet = None
        self.audio_end = pts + 0.25
        self.audio_seen = time.monotonic()
        if peak > -QUIET_DB:
            self.quiet = None
        elif self.quiet is None:
            self.quiet = pts
        return self.check()

    def video(self, pts, height, avg, brightest, difference):
        previous = self.video_time
        if previous is None or not 0 < pts - previous <= 10 or self.picture[0] != height:
            self.dark = self.still = None
            previous = None
        self.video_time = pts
        if avg <= 19 and brightest <= 32:                             # limited range luma, black = 16
            self.still = None
            if self.dark is None:
                self.dark = pts
        else:
            self.dark = None
            if previous is None or difference > 0.25:
                self.still = None
            elif self.still is None:
                self.still = previous
        self.picture = (height, time.monotonic(), self.dark is not None, self.still is not None)
        return self.check()

    def check(self):
        if SILENCE_S and self.quiet is None:
            return None
        if not video_checks():
            if SILENCE_S and self.audio_end - self.quiet >= SILENCE_S:
                return "silent", self.quiet, self.audio_end - self.quiet
            return None
        if self.video_time is None:
            return None
        # In combined mode require overlap for the entire picture threshold.
        # The separate audio-only duration does not override either picture limit.
        end = min(self.audio_end, self.video_time) if SILENCE_S else self.video_time
        for kind, since, limit in (("black", self.dark, BLACK_S), ("frozen", self.still, FROZEN_S)):
            if limit and since is not None:
                start = max(since, self.quiet) if SILENCE_S else since
                if end - start >= limit:
                    return kind, start, end - start
        return None

    def promotion_block(self, now):
        if not video_checks():
            if (self.source_height or 0) < PROMOTE_HEIGHT:
                return "height"
            if SILENCE_S and (self.audio_seen is None or now - self.audio_seen > 5 or self.quiet is not None):
                return "silent-or-stale-audio"
            return None
        picture = self.picture
        if picture is None:
            return "missing-picture"
        height, seen, dark, still = picture
        if height < PROMOTE_HEIGHT:
            return "height"
        if now - seen > 10:
            return "stale-picture"
        if BLACK_S and dark:
            return "black"
        if FROZEN_S and still:
            return "frozen"
        return None


def content_cmd():
    # Only map the enabled tracks. Height-only probation reads the header
    # once and stops. Audio-only operation avoids ongoing video decoding.
    cmd = [
        FFMPEG_BIN, "-nostdin", "-hide_banner", "-nostats", "-loglevel", "info",
        "-filter_threads", "1", "-threads", "1", "-skip_frame", "nokey",
        "-probesize", "400000", "-analyzeduration", "500000", "-protocol_whitelist", "pipe",
        "-f", "mpegts", "-i", "pipe:0",
    ]
    if video_checks():
        cmd += ["-map", "0:v:0", "-vf",
                "showinfo@src=checksum=0,scale=64:36:flags=area:out_range=tv,format=yuv420p,"
                "signalstats,metadata@pic=mode=print", "-fps_mode", "passthrough"]
    if SILENCE_S:
        cmd += ["-map", "0:a:0?" if video_checks() else "0:a:0", "-af",
                "aresample=8000,asetnsamples=n=2000,astats=metadata=1:reset=1:"
                "measure_perchannel=none:measure_overall=Peak_level,"
                "ametadata@vol=print:key=lavfi.astats.Overall.Peak_level"]
    elif not video_checks():
        cmd += ["-map", "0:v:0", "-c:v", "copy", "-frames:v", "1"]
    return cmd + ["-f", "null", "-"]


class ContentMonitor:
    """Read a bounded copy of input in the background, with no provider socket."""

    def __init__(self, alarm):
        self.alarm = alarm
        self.state = ContentState()
        self.height = self.vpts = self.apts = None
        self.stats = {}
        self.done = threading.Event()
        self.q = queue.Queue(maxsize=4096)
        self.queued = 0
        self.proc = None

    def start(self):
        try:
            self.proc = subprocess.Popen(content_cmd(), stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                                         stderr=subprocess.PIPE)
        except OSError:
            self.disable()
            return
        threading.Thread(target=self.write, daemon=True).start()
        threading.Thread(target=self.read, daemon=True).start()

    def disable(self):
        if not self.done.is_set():
            log("content: analyzer unavailable, continuing playback without promotion")
        self.close()

    def close(self):
        self.done.set()
        if self.proc is not None and self.proc.poll() is None:
            with contextlib.suppress(OSError):
                self.proc.kill()
        with contextlib.suppress(queue.Full):
            self.q.put_nowait(None)

    def offer(self, data):
        if self.done.is_set():
            return
        try:
            if self.queued + len(data) > 32 * 1024 * 1024:
                raise queue.Full
            self.queued += len(data)
            self.q.put_nowait(data)
        except queue.Full:
            # Do not splice disconnected samples into a continuous quiet period.
            self.disable()

    def write(self):
        try:
            with self.proc.stdin as pipe:
                while not self.done.is_set():
                    block = self.q.get()
                    if block is None:
                        break
                    self.queued -= len(block)
                    pipe.write(block)
        except (OSError, ValueError):
            self.disable()

    def read(self):
        try:
            with self.proc.stderr as lines:
                for raw in lines:
                    if self.done.is_set():
                        break
                    result = self.parse(raw.decode("ascii", errors="ignore"))
                    if result:
                        self.done.set()  # expected shutdown after a positive match
                        self.alarm(*result)
                        break
        except (OSError, ValueError, IndexError):
            pass
        finally:
            self.disable()
            self.proc.wait()

    def parse(self, line):
        if not video_checks() and line.lstrip().startswith("Stream #0:") and ": Video:" in line:
            match = re.search(r", \d{2,5}x(\d{2,5})(?:[ ,]|$)", line)
            if match and self.state.source_height is None:
                self.state.source_height = int(match[1])
                if not SILENCE_S:
                    self.close()
        if line.startswith("[showinfo@src "):
            match = re.search(r" s:\d+x(\d+) .*iskey:1", line)
            if match:
                self.height = int(match[1])
        elif line.startswith("[ametadata@vol "):
            if "pts_time:" in line:
                self.apts = float(line.split("pts_time:", 1)[1].split()[0])
            elif "lavfi.astats.Overall.Peak_level=" in line and self.apts is not None:
                pts, self.apts = self.apts, None
                return self.state.audio(pts, float(line.rsplit("=", 1)[1]))
        elif line.startswith("[metadata@pic "):
            if "pts_time:" in line:
                self.vpts = float(line.split("pts_time:", 1)[1].split()[0])
                self.stats = {}
            elif "lavfi.signalstats." in line and self.vpts is not None:
                key, _, value = line.split("lavfi.signalstats.", 1)[1].partition("=")
                if key in ("YAVG", "YMAX", "YDIF"):
                    self.stats[key] = float(value)
                    if len(self.stats) == 3 and self.height:
                        pts, self.vpts = self.vpts, None
                        return self.state.video(pts, self.height, self.stats["YAVG"],
                                                self.stats["YMAX"], self.stats["YDIF"])
        return None


def signal_content_cut(data, video_pid, audio_pid):
    """Signal a new continuity counter after removing part of the old feed.
    Adaptation-only packets preserve every byte of the incoming PES."""
    pending = {video_pid, audio_pid} - {None}
    markers = bytearray()
    for i in range(0, len(data) - 187, 188):
        if not pending:
            break
        pid = ((data[i+1] & 31) << 8) | data[i+2]
        if data[i] == 0x47 and pid in pending and data[i+3] & 0x10:
            markers.extend(discontinuity_packet(pid, data[i+3]))
            pending.remove(pid)
    return bytes(markers) + data


class StartupSample(NamedTuple):
    when: float
    loss: float
    pcr: float
    pts: int
    response: object
    connecting: bool = False


class StartupProtection:
    """One opportunity for the original source to catch up while playback continues."""

    def __init__(self):
        self.started = time.monotonic()
        self.deferred = None
        self.usable = 0.0
        self.filled = False
        self.extended = False
        self.samples = deque()
        self.runway = deque()
        self.weak = deque()
        self.last_gain = -math.inf
        self.progress = -math.inf

    def media_rate(self, now, parser):
        # Check both clocks. A socket trickle, repeated timestamps or
        # FFmpeg writing queued audio alone cannot earn extra time.
        pts = parser.video.last
        if pts is None:
            self.samples.clear()
            return 0.0
        pcr = parser.cum_pcr
        if self.samples:
            _, old_pcr, old_pts = self.samples[-1]
            if pcr > old_pcr and 0 < (pts - old_pts) % (1 << 33) < (1 << 32):
                self.progress = now
        self.samples.append((now, pcr, pts))
        while len(self.samples) > 1 and now - self.samples[1][0] >= 3:
            self.samples.popleft()
        t, base, first = self.samples[0]
        video = (pts - first) % (1 << 33)
        if now - t < 1 or video >= 1 << 32:
            return 0.0
        return max(0.0, min(pcr - base, video / 90000) / (now - t))

    def measure(self, level, start_s):
        # Latch even a short peak between polls. The unpaced head start
        # is already promised to the player, so it cannot count as reserve.
        if level.released_s is None:
            self.usable = 0.0
            return
        remaining = max(0.0, HEADSTART_S - (level.released_s - start_s))
        self.usable = max(0.0, level.cush - remaining)
        if self.usable >= 5.0:
            self.filled = True

    def next_poll(self, last_write):
        if self.deferred is None:
            return 0.5
        if self.extended:
            deadline = min(self.started + STARTUP_ADAPTIVE_S, last_write + STARTUP_IDLE_MS / 1000)
        else:
            deadline = min(self.started + STARTUP_WINDOW_S, self.deferred + STARTUP_RECOVERY_S,
                           last_write + 4.0)
        return max(0.05, min(0.5, deadline - time.monotonic()))

    def track_weak_start(self, up, now, loss, usable):
        # Only the normal polls contribute evidence. A synchronous status
        # recheck cannot count as another interval of provider progress.
        if not STARTUP_WEAK_MS:
            return
        rows = self.weak
        if (usable * 1000 > STARTUP_WEAK_RESERVE_MS or up.parser.video.last is None
                or up.response is None or up.cushion is None or up.reservoir.full
                or up.probe is not None or up.processing):
            rows.clear()
            return
        if rows and (now - rows[-1].when > 0.85 or up.response is not rows[-1].response
                     or loss + STARTUP_WEAK_GAIN_MS / 1000 <= max(r.loss for r in rows) + 1e-6):
            rows.clear()
        rows.append(StartupSample(now, loss, up.parser.cum_pcr, up.parser.video.last, up.response))
        while len(rows) > 1 and now - rows[1].when >= STARTUP_WEAK_MS / 1000:
            rows.popleft()

    def weak_start(self, now, loss, usable):
        rows = self.weak
        if (not rows or usable * 1000 > STARTUP_WEAK_RESERVE_MS or now - rows[-1].when >= 0.85
                or rows[-1].when - rows[0].when < STARTUP_WEAK_MS / 1000
                or loss - rows[0].loss + 1e-6 < STARTUP_WEAK_LOSS_MS / 1000
                or loss + STARTUP_WEAK_GAIN_MS / 1000 <= max(r.loss for r in rows) + 1e-6
                or sum(r.connecting for r in rows) < STARTUP_WEAK_POLLS):
            return False
        # A single front-load followed by a quiet socket is not a trickle.
        return sum(b.pcr > a.pcr and ts_delta(b.pts, a.pts) > 0
                   for a, b in pairwise(rows)) >= 3

    def observe(self, up, loss, *, confirmed=False):
        """End permanently on the first limit, even between switch decisions."""
        now = time.monotonic()
        age = now - self.started
        reserve = up.cushion[0] if up.cushion else 0.0
        last = up.rotation.last_write
        idle = None if last is None else max(0.0, now - last)
        held = 0 if self.deferred is None else now - self.deferred
        # A flat or improving sample cancels the pending cut in watch_analysis.
        # Keep the original deadline until the feed has actually rebuilt reserve.
        usable = max(0.0, min(reserve, self.usable))
        recovered = self.deferred is not None and usable >= 0.5 and loss <= 0.1 + 1e-6
        # A clock advancing at half speed can still run the player dry.
        # Compare with the recent high-water loss and low-water usable reserve.
        # A catch-up burst can occur partway through the observation window.
        while self.runway and now - self.runway[0][0] > 3.0:
            self.runway.popleft()
        if not confirmed:
            self.runway.append((now, loss, usable))
            self.track_weak_start(up, now, loss, usable)
        # A real refill earns at most one observation window. Re-reading
        # the same clocks during confirmation cannot renew it.
        if not confirmed and len(self.runway) > 1 and self.deferred is not None:
            _, previous_loss, previous_bank = self.runway[-2]
            if any(t >= self.deferred and ((loss < previous_loss and debt - loss >= 0.1 - 1e-6)
                                           or (usable > previous_bank and usable - bank >= 0.1 - 1e-6))
                   for t, debt, bank in self.runway):
                self.last_gain = now
        improving = now - self.last_gain < 3.0
        draining = (confirmed and usable < handoff_budget(up.rotation.recovery_s)
                    and any(now - t >= 0.9 and bank - usable >= 0.5 and loss - debt >= 0.5
                            for t, debt, bank in self.runway))
        rate = self.media_rate(now, up.parser)
        expired = age >= STARTUP_WINDOW_S or (self.deferred is not None and held >= STARTUP_RECOVERY_S)
        if self.filled:
            reason = "reserve_ready"
        elif confirmed and not up.dispatch_active:
            reason = "buffering"
        elif confirmed and (up.parser.video.last is None or idle is None):
            reason = "no_video_output"
        elif idle is not None and idle >= 4.0:
            reason = "output_idle"
        elif recovered:
            reason = "recovered"
        elif draining:
            # Do not spend a banked reserve on grace once a growing
            # shortfall has passed both status and alternative checks.
            reason = "reserve_draining"
        elif confirmed and self.weak_start(now, loss, usable):
            reason = "weak_start"
        elif expired:
            # Only extend an existing deferral. Neither an improvement nor
            # another confirmation moves the absolute cap from the first open.
            reason = "window_elapsed" if age >= STARTUP_WINDOW_S else "recovery_elapsed"
            if self.deferred is not None and age < STARTUP_ADAPTIVE_S:
                idle_limit = STARTUP_IDLE_MS / 1000
                if idle is None or idle >= idle_limit:
                    if self.extended:
                        reason = "output_idle"
                elif now - self.progress >= idle_limit or rate * 100 + 1e-6 < STARTUP_RATE_PCT:
                    if self.extended:
                        reason = "media_slow"
                elif not improving:
                    reason = "no_catchup"
                elif self.extended:
                    return True
                else:
                    self.extended = True
                    reason = "adaptive"
            elif self.extended:
                reason = "adaptive_elapsed"
        elif not confirmed:
            return False
        else:
            if self.deferred is not None:
                return True
            self.deferred = now
            self.runway.append((now, loss, usable))
            reason = "defer"
        if reason not in ("defer", "adaptive"):
            up.startup = None
        pipe = "n/a" if idle is None else f"{idle:.2f}s"
        log(f"failover: startup stream={up.rotation.current} reason={reason} "
            f"age={age:.2f}s held={held:.2f}s reserve={reserve:.2f}s usable={usable:.2f}s "
            f"loss={loss:.2f}s pipe_idle={pipe} media_rate={rate:.2f}x improving={int(improving)} "
            f"weak_ms={round((now - self.weak[0].when) * 1000) if self.weak else 0} "
            f"loss_growth_ms={round((loss - self.weak[0].loss) * 1000) if self.weak else 0} "
            f"connecting_polls={sum(r.connecting for r in self.weak)} "
            f"adaptive_cap={STARTUP_ADAPTIVE_S}s idle_limit={STARTUP_IDLE_MS}ms min_rate={STARTUP_RATE_PCT}%",
            stderr=False)
        return reason in ("defer", "adaptive")


class SwitchingUpstream(Upstream):
    """The only media reader. Keep unverified replacement bytes out of the reservoir."""

    probe = None
    analysis_cut = None
    candidate = None
    trend_followup = None
    monitor = None
    content_cut = None
    promotion_hold = None
    picture = None
    picture_started = 0.0
    clean_cut = False
    reordered = 0
    audio_start = None
    trickling = False
    drain_trend = None
    dispatch_active = False
    initial_open = True

    def drain(self, r):
        # Never compare different sources, including retries of the same URL.
        self.content_cut = None
        self.picture = self.audio_start = None
        self.clean_cut = False
        self.reordered = 0
        self.promotion_hold = None
        base, clock = self.reservoir.in_total, self.parser.cum_pcr
        if video_checks() or SILENCE_S or (PROMOTE_HEIGHT and self.rotation.failed):
            self.monitor = ContentMonitor(lambda *args: self.bad_content(r, *args))
        try:
            super().drain(r)
        finally:
            if self.monitor is not None:
                self.monitor.close()
                self.monitor = None
            if self.content_cut is not None:
                # FFmpeg reports media time relative to this input. Use a
                # small margin for A/V skew. Never cut an earlier response.
                target = clock + max(0, self.content_cut - 0.5)
                cut, cut_clock = base, clock
                for offset, pcr, _ in self.parser.cush_marks.copy():
                    if pcr > target:
                        break
                    if offset >= base:
                        cut, cut_clock = offset, pcr
                self.reservoir.reject_tail(cut, self.parser.cum_pcr - cut_clock, self.parser.video.pid, base)
            elif not self.stop.is_set() and not self.clean_cut:
                self.drop_unfinished(base)
            self.picture = None

    def drop_unfinished(self, base):
        # Once playing we retain the open PES outside the reservoir. A cold
        # front-load can already be queued before the first write. Trim that
        # suffix only if the pacer hasn't started releasing it.
        dropped = len(self.picture) if self.picture else 0
        tail = self.parser.video_tail
        res = self.reservoir
        if not dropped and tail and tail[0] >= base:
            offset, clock = tail
            with res.cond:
                if res.in_total - res.bytes <= offset < res.in_total and res.in_total - offset <= 2 * 1024 * 1024:
                    dropped = res.in_total - offset
                    res.reject_tail(offset, self.parser.cum_pcr - clock)
        log(f"failover: outgoing stream={self.rotation.current} unconfirmed_tail_bytes={dropped}", stderr=False)

    def bad_content(self, live, kind, start, duration):
        with self.lock:
            if (self.response is not live or self.force.is_set() or self.stop.is_set()
                    or self.rotation.detached.is_set() or self.rotation.external):
                return
            self.content_cut = start
            self.force.set()
        fault = kind + " and silent" if SILENCE_S and video_checks() else kind
        log(f"failover: stream {self.rotation.current} {fault} for {duration:.2f}s, skipping bad tail")
        abort_read(live)

    def promotion_reserve(self):
        released = self.released_s
        if released is None:
            return None
        seconds = self.parser.cum_pcr - released
        if self.reservoir.rejected:
            seconds -= self.reservoir.rejected_seconds()
        return max(0.0, seconds)

    def promotion_allowed(self):
        header_only = not (video_checks() or SILENCE_S)
        if header_only and not PROMOTE_HEIGHT:
            return True
        monitor = self.monitor
        reason = "analysis-unavailable"
        if monitor is not None and (header_only or not monitor.done.is_set()):
            reason = monitor.state.promotion_block(time.monotonic())
            if reason is None:
                return True
        picture = monitor.state.picture if monitor is not None else None
        header = monitor.state.source_height if monitor is not None else None
        height = picture[0] if picture else (header or "unknown")
        if self.trend_followup is None and self.promotion_hold != (height, reason):
            log(f"failover: holding promotion of {self.rotation.current}, reason={reason} "
                f"height={height} minimum={PROMOTE_HEIGHT}", stderr=False)
            self.promotion_hold = (height, reason)
        return False

    def recovering(self, now):
        """Give a silent feed's first handoff time to finish, once per gap."""
        start = self.rotation.recovery_started
        # A dry pump can wake just before the watchdog's next 250 ms tick.
        if start is None and self.response is not None and self.stalled(now):
            return True
        if start is None:
            return self.force.is_set()
        # Allow the switch, attachment, admission, opening and validation.
        # Rejected reads and subsequent retries cannot extend this deadline.
        limit = SWITCH_TIMEOUT_S + ATTACH_TIMEOUT_S + 2 * ADMISSION_WAIT_S + 2 * FAILOVER_OPEN_S + 1
        return now - start < limit and (self.force.is_set() or bool(self.rotation.failed))

    def run(self):
        # The single fetcher owns the lease. A disposable bridge must never
        # release it while the previous provider response is still open.
        self.guard = ProfileGuard()
        try:
            super().run()
        finally:
            self.guard.close()

    def open_source(self, request):
        # Include connection and prefill time. A failed open, retry or
        # replacement never receives another startup allowance.
        self.startup = StartupProtection() if self.initial_open and STARTUP_WINDOW_S and STARTUP_RECOVERY_S else None
        self.initial_open = False
        self.candidate = self.trend_followup = None
        self.guard.admit(self.rotation, self.url)
        if self.stop.is_set() or self.rotation.detached.is_set() or self.rotation.external:
            raise AssignmentChanged("input command disconnected")
        # If every candidate failed, keep validating the last one on retry.
        self.probe = TsParser() if self.rotation.needs_probe else None
        self.pending = bytearray()
        try:
            response = urllib.request.urlopen(request, timeout=FAILOVER_OPEN_S)
        except urllib.error.HTTPError as exc:
            exc.close()
            raise
        # The short connect deadline must not turn normal CDN burst gaps into EOF.
        sock = getattr(getattr(getattr(response, "fp", None), "raw", None), "_sock", None)
        if sock is not None:
            sock.settimeout(30)
        self.opened = time.monotonic()
        return response

    def pass_on(self, data):
        if not data:
            return
        if self.analysis_cut is not None and self.analysis_cut is self.response:
            # A trickling source can still finish its last video PES. Switching
            # mid-picture produced decoder errors on the old feed's last frame.
            pid = self.parser.video.pid
            peak = self.parser.latest_pts
            if self.picture and (last := pes_pts(self.picture, 0)) is not None:
                peak = latest_picture(peak, last)
            for i in range(0, len(data) - 187, 188):
                if video_start(data, i, pid):
                    # Keep reordered pictures due before the outgoing reference.
                    # The existing half-second abort deadline still applies.
                    pts = pes_pts(data, i)
                    if peak is not None and pts is not None and 0 < ts_delta(peak, pts) <= HANDOFF_REORDER_MS * 90:
                        self.reordered += 1
                        continue
                    self.force.set()
                    self.clean_cut = True
                    log(f"failover: outgoing stream={self.rotation.current} clean_boundary=1 "
                        f"reordered={self.reordered} reorder_limit_ms={HANDOFF_REORDER_MS}", stderr=False)
                    if i:
                        super().pass_on(data[:i])
                    elif self.picture:
                        self.ingest(b"")
                    return
        if self.probe is not None:
            self.pending.extend(data)
            self.probe.feed(data)
            if self.probe.first_rap is None or self.probe.cum_pcr < 0.4:
                if len(self.pending) >= 8 * 1024 * 1024:
                    raise ValueError("backup has no usable video start")
                return
            # FFmpeg can match a changed PID by position in the same PMT.
            # A changed program or a reordered track can defeat that mapping.
            changed_pids = (self.parser.video.pid != self.probe.video.pid
                            or self.parser.audio.pid != self.probe.audio.pid)
            changed_service = (self.parser.service_id is not None and self.probe.service_id is not None
                               and self.parser.service_id != self.probe.service_id)
            changed_layout = (self.parser.track_positions != self.probe.track_positions
                              or self.parser.component_tags != self.probe.component_tags)
            if changed_pids and (changed_service or changed_layout):
                if not self.rotation.failed:
                    # A manual selection needs a fresh remux, not a demotion.
                    self.stop.set()
                raise ValueError("backup has incompatible service or track mapping")
            now = time.monotonic()
            started = self.rotation.recovery_started
            if started is not None and self.rotation.failed:
                # React immediately to a slow handoff, ease down after faster ones.
                self.rotation.recovery_s = max(now - started, (self.rotation.recovery_s or 0) * 0.8)
            elapsed = f" recovery={now - started:.2f}s" if started is not None else ""
            probe = self.probe
            log(f"failover: usable video stream={self.rotation.current} probe_pcr={probe.cum_pcr:.2f}s"
                f"{elapsed} skipped_prefix_bytes={probe.first_rap}", stderr=False)
            # We already waited for this random-access point. Keep its whole
            # PAT/PMT, but never decode the preceding GOP against old references.
            head = b"".join(probe.tables[pid] for pid in (0, probe.pmt_pid) if pid in probe.tables)
            if self.input_clock is not None:
                first = pes_clocks(self.pending, probe.first_rap)
                self.input_clock.mark(self.reservoir.in_total, self.rotation.current, first)
            data = head + self.pending[probe.first_rap:]
            self.audio_start = probe.audio.pid
            self.pending = bytearray()
        else:
            probe = None
        if self.audio_start is not None:
            # The video cut can land inside an audio PES, even across reads.
            # Keep the video moving while waiting for the first whole audio unit.
            keep = bytearray()
            for i in range(0, len(data), 188):
                if ((data[i + 1] & 31) << 8 | data[i + 2]) != self.audio_start:
                    keep.extend(data[i:i + 188])
                elif data[i + 1] & 0x40 and data[i + 3] & 0x10:
                    keep.extend(discontinuity_packet(self.audio_start, data[i + 3]))
                    keep.extend(data[i:])
                    self.audio_start = None
                    break
            data = bytes(keep)
        if probe is not None:
            data = signal_content_cut(data, probe.video.pid, None)
            # Old pictures may still be paced out of the reserve. Arm before
            # publishing the new keyframe, once per accepted replacement.
            reserve = self.cushion[0] if self.cushion else 0.0
            self.rotation.pts_window = (self.rotation.current, now + reserve + 5.0)
        if self.monitor is not None and self.response is not None:
            if self.monitor.proc is None and not self.monitor.done.is_set():
                self.monitor.start()
            self.monitor.offer(data)
        super().pass_on(data)
        if probe is not None:
            self.probe = None
            self.rotation.needs_probe = False
            if self.rotation.failed:
                self.candidate = BackupHealth(time.monotonic(), self.parser, self.rotation.current)
                log(f"failover: provisional stream {self.rotation.current}, checking {PROMOTE_S:g}s of delivery "
                    f"refills={PROMOTE_REFILLS} max_gap={PROMOTE_GAP_S:g}s reserve_floor={PROMOTE_RESERVE_S}s "
                    f"recovery={PROMOTE_RECOVERY_MS}ms "
                    f"max_deficit={PROMOTE_DEFICIT_MS}ms trend_limit_ms={PROMOTE_TREND_MS} "
                    f"max_declines={PROMOTE_DECLINES} stable_limit_ms={PROMOTE_STABLE_DEFICIT_MS} "
                    f"stable_reserve={PROMOTE_STABLE_RESERVE_S}s stable_floor={PROMOTE_STABLE_FLOOR_S}s "
                    f"stable_window={PROMOTE_STABLE_WINDOW_S}s stable_recent_ms={PROMOTE_STABLE_RECENT_MS} "
                    f"stable_trend_ms={PROMOTE_STABLE_TREND_MS} "
                    f"stable_spacing={PROMOTE_STABLE_MIN_S}-{PROMOTE_STABLE_MAX_S}s "
                    f"shadow_window={PROMOTE_SHADOW_S}s shadow_range_ms={PROMOTE_SHADOW_MIN_MS}-{PROMOTE_SHADOW_MAX_MS} "
                    f"shadow_factor={PROMOTE_SHADOW_FACTOR} shadow_catchup={PROMOTE_SHADOW_CATCHUP_S}s "
                    f"shadow_gain_ms={PROMOTE_SHADOW_GAIN_MS} shadow_peaks_per_minute={PROMOTE_SHADOW_PEAKS}",
                    stderr=False)
        elif self.candidate is not None or self.trend_followup is not None:
            self.check_promotion(time.monotonic())

    def check_promotion(self, now):
        check = self.candidate or self.trend_followup
        if (self.response is None or self.force.is_set() or self.stop.is_set()
                or not check.healthy(now, self.parser, self.promotion_reserve(), content_ok=self.promotion_allowed)
                or not self.promotion_allowed() or self.force.is_set()):
            return
        ready = check.shadow_ready(now)
        if self.trend_followup is not None:
            # Only measure the extra wait. Never retry an already resolved write.
            if ready:
                self.trend_followup = None
        elif self.rotation.confirmed():
            self.candidate = None
            if not ready:
                check.shadow_only = True
                self.trend_followup = check

    def ingest(self, data):
        # A complete TS packet can still contain only part of a picture.
        # After first output keep the final open video PES until the next
        # start proves the boundary. Never wait for more data on disconnect.
        pid = self.probe.video.pid if self.probe is not None else self.parser.video.pid
        start = None
        if pid is not None and not self.clean_cut and self.rotation.last_write is not None:
            start = next((i for i in range(len(data) - 188, -1, -188) if video_start(data, i, pid)), None)
        if self.picture is not None:
            if start is None and not self.clean_cut:
                self.picture.extend(data)
                if len(self.picture) <= 2 * 1024 * 1024 and time.monotonic() - self.picture_started < 1:
                    return
                # Missing starts must not stall a malformed or changed PID.
                data = b""
            super().ingest(self.picture)
            self.picture = None
        if start is not None:
            self.picture = bytearray(data[start:])
            self.picture_started = time.monotonic()
            data = data[:start]
        if data:
            super().ingest(data)
        self.rotation.recovery_started = None

    def stalled(self, now):
        # A take() can free space before the fetcher wakes and updates its
        # arrival time. Wait until the entire read has been handed off.
        if self.processing or self.reservoir.full:
            return False
        gap = now - max(self.last_arrival or self.opened, self.opened)
        sample = self.cushion
        low = (sample is not None and sample[0] <= FAILOVER_RESERVE_S
               and sample[1] == self.reservoir.in_total)
        return ((self.probe is not None and now - self.opened >= FAILOVER_OPEN_S)
                or (STALL_S > 0 and (gap >= STALL_S or (gap >= FAILOVER_MIN_S and low))))

    def input_shortfall(self, live, history, now):
        """Measure missing *media seconds* before the client can see a gap.

        PCR advances with content, even on variable bitrate feeds. A front
        load cannot pay for a future outage. Catch-up bursts cancel debt.
        Keep at most a minute so old dips cannot trigger a later switch.
        """
        self.trickling = False
        self.drain_trend = None
        if (live is None or live is not self.response or self.probe is not None
                or self.reservoir.full or self.cushion is None or self.parser.cum_pcr <= 0):
            history.clear()
            return 0.0
        if history and (history[-1][0] is not live or now - history[-1][1] > 2):
            history.clear()
        while history and now - history[0][1] > 60:
            history.popleft()
        # Wall time minus the provider clock rises when the input slows.
        lag = now - self.parser.cum_pcr
        reserve = self.cushion[0]
        if 0 < reserve <= self.recovery_floor():
            # A quiet interval between normal bursts is not a trickle.
            # Require advancing input across three polls, worsening debt
            # and a real drop in banked media. Recheck after API lookups.
            end, last = now, lag
            steps = 0
            for _, t, debt, bank in reversed(history):
                if now - t > 3 or last < debt - 0.01:
                    break
                if end - t < 0.25:
                    continue
                if end - t - (last - debt) <= 0.01:
                    break
                steps += 1
                if steps >= 3 and now - t >= 1.45 and lag - debt >= 0.5 and bank - reserve >= 0.5:
                    self.trickling = True
                    break
                end, last = t, debt
        history.append((live, now, lag, reserve))
        last = self.rotation.last_write
        if 0 < reserve <= self.drain_limit() and last is not None and now - last < 1:
            self.drain_trend = persistent_drain(history, now)
        return lag - min(mark for _, _, mark, _ in history)

    def drain_limit(self):
        return max(DRAIN_RESERVE_S, handoff_budget(self.rotation.recovery_s) + 1)

    def recovery_shadow(self, history, now, loss):
        """Record eligibility only. The current feed closes on the normal schedule."""
        if not RECOVERY_SHADOW_S or not history:
            return
        reserve = history[-1][3]
        floor = max(RECOVERY_SHADOW_FLOOR_S, handoff_budget(self.rotation.recovery_s) + 1)
        last = self.rotation.last_write
        progress = any(now - t <= 2 and t - lag < history[-1][1] - history[-1][2] - .01
                       for _, t, lag, _ in reversed(history))
        eligible = (self.dispatch_active and now - history[0][1] >= 20 and loss >= FAILOVER_MIN_S
                    and reserve >= floor + RECOVERY_SHADOW_S and last is not None and now - last < .5
                    and progress)
        log(f"failover: recovery shadow stream={self.rotation.current} would_wait={int(eligible)} "
            f"reserve={reserve:.2f}s floor={floor:.2f}s window={RECOVERY_SHADOW_S}s "
            f"loss={loss:.2f}s media_progress={int(progress)} action=switch", stderr=False)

    def recovery_floor(self):
        # Time to get usable video, excluding the 1.5 s for confirmation.
        return min(FAILOVER_RESERVE_S, handoff_budget(self.rotation.recovery_s) - 1.5)

    def switch_threshold(self, reserve):
        startup = self.startup
        if startup is not None and self.released_s is not None and not startup.filled:
            reserve = min(reserve, startup.usable)
        if self.trickling and reserve <= self.recovery_floor():
            return min(0.5, FAILOVER_MIN_S)
        if self.drain_trend is not None and reserve <= self.drain_limit():
            return min(3 * DRAIN_STEP_MS / 1000, loss_threshold(reserve, self.rotation.recovery_s))
        return loss_threshold(reserve, self.rotation.recovery_s)

    def ready_for_switch(self, live, shortfall=0.0):
        # Check before and after the API call. A replacement, a refilled
        # reservoir or a blocked writer invalidates the old observation.
        sample = self.cushion
        if sample is None:
            return False
        pending = self.reservoir.in_total - sample[1]
        # A slow provider is still writing. A poll can repeatedly coincide
        # with the next small read before the pacer measures it. Accept up to
        # one pacing slice for 100 ms, only on the provider clock path.
        if pending and (not shortfall or not 0 < pending <= PACE_SLICE
                        or time.monotonic() - sample[2] > 0.1):
            return False
        return (live is not None and self.response is live
                and not self.stop.is_set() and not self.force.is_set()
                and not self.rotation.detached.is_set() and not self.rotation.external
                and self.probe is None and not self.processing and not self.reservoir.full
                and (shortfall >= self.switch_threshold(sample[0])
                     or (shortfall == 0 and sample[0] <= min(2.0, FAILOVER_RESERVE_S))))

    def switch_signal(self, live, *, confirm, shortfall=0.0):
        """Verify the viewer and source. Healthy downstream is expected on an early switch."""
        self.analysis_check = "check=local"
        if not self.ready_for_switch(live, shortfall):
            return False
        rot = self.rotation
        source = rot.current
        started = time.monotonic()
        try:
            if confirm:
                # Never cut a trickling feed when we already know there is
                # no distinct backup. The fetcher rechecks order on switch.
                order, eligible = rot.api.sources(timeout=STATUS_TIMEOUT_S)
                excluded = {eligible.get(i) for i in [source, *rot.failed]}
                if source not in order or not any(url not in excluded for url in eligible.values()):
                    self.analysis_check = "check=no_alternative"
                    return False
            state = rot.api.status(timeout=STATUS_TIMEOUT_S)
            self.dispatch_active = state.get("state") == "active"
            self.analysis_check = "check=status " + dispatch_snapshot(state)
            left = state.get("cushion_remaining")
            empty = type(left) in (int, float) and left == 0 and state.get("state") == "buffering"
            valid = (rot.matches(state, source) and state.get("url") == self.url
                     and state.get("client_count", 0) > 0 and time.monotonic() - started < 1.0
                     and self.ready_for_switch(live, shortfall))
            startup = self.startup
            if (valid and shortfall > 0 and state.get("state") == "connecting"
                    and startup is not None and startup.weak):
                startup.weak[-1] = startup.weak[-1]._replace(connecting=True)
            return valid and (shortfall > 0 or empty) and state.get("state") in ("active", "buffering")
        except (ApiFailure, OSError, http.client.HTTPException, ValueError, TypeError, KeyError, AttributeError):
            # Optional telemetry. Missing or stale observations never trigger
            # a switch or interfere with the independent silence watchdog.
            self.analysis_check = "check=api_unavailable"
            return False

    def watch_analysis(self):
        # Watch the provider locally. Dispatcharr sees only our paced output,
        # so its own empty-buffer report is a fallback for unmeasurable gaps.
        history = deque()
        trace = AnalysisTrace(self)
        previous = None
        poll = 0.5
        while not self.stop.wait(poll):
            poll = 0.5
            live = self.response
            now = time.monotonic()
            loss = self.input_shortfall(live, history, now)
            startup = self.startup
            if startup is not None:
                trace.detailed_until = max(trace.detailed_until, startup.started + max(STARTUP_WINDOW_S, STARTUP_ADAPTIVE_S))
                startup.observe(self, loss)
            early = loss > 0 and self.ready_for_switch(live, loss)
            shortfall = loss if early else 0.0
            prior, previous = previous, None
            confirm = prior is not None and prior[0] is live and prior[1] == early
            # Only act if the source is still losing ground. A burst that
            # catches up or a feed back at real time cancels confirmation.
            if confirm and early and not self.loss_confirmed(prior, loss, history):
                self.analysis_check = "check=loss_not_growing"
                trace.record(now, loss, "cancel")
                continue
            if not self.switch_signal(live, confirm=confirm, shortfall=shortfall):
                trace.record(now, loss, "hold")
                continue
            if not confirm:
                trace.record(now, loss, "candidate")
                previous = (live, early, loss, self.drain_trend, history[-1] if history else None)
                continue
            # The API calls can span a whole refill, including a fresh pacer
            # sample. Recompute the debt locally, even if pending bytes are zero.
            with self.lock:
                if early:
                    shortfall = loss = self.input_shortfall(live, history, time.monotonic())
                recovered = early and not self.loss_confirmed(prior, loss, history)
                switch = not recovered and self.ready_for_switch(live, shortfall)
                startup = self.startup
                defer = switch and startup is not None and startup.observe(self, loss, confirmed=True)
                if switch and not defer:
                    self.analysis_cut = live
            if defer:
                previous = (live, early, loss, self.drain_trend, history[-1] if history else None)
                poll = startup.next_poll(self.rotation.last_write)
                trace.record(now, loss, "startup_defer")
                continue
            if not switch:
                self.analysis_check = "check=loss_recovered" if recovered else "check=state_changed"
                trace.record(now, loss, "cancel")
                continue
            trace.record(now, loss, "switch")
            if early:
                if self.drain_trend is not None:
                    fall, drop = self.drain_trend
                    log(f"failover: persistent drain stream={self.rotation.current} loss_growth={fall:.3f}s "
                        f"reserve_drop={drop:.3f}s step_ms={DRAIN_STEP_MS} limit={self.drain_limit():.2f}s",
                        stderr=False)
                self.recovery_shadow(history, time.monotonic(), loss)
                log(f"failover: upstream shortfall {loss:.1f}s, local reserve {self.cushion[0]:.1f}s")
            else:
                log("failover: Dispatcharr reports buffering with zero client buffer and low local reserve")
            # Give the reader half a second to stop on a packet boundary.
            # A silent socket must still yield well before a 5s native timeout.
            if self.parser.video.pid is not None:
                self.stop.wait(0.5)
            with self.lock:
                self.analysis_cut = None
                if self.response is not live or self.force.is_set() or self.stop.is_set():
                    continue
                self.force.set()
            abort_read(live)

    def loss_confirmed(self, prior, loss, history):
        if loss > prior[2] + .01:
            return True
        # A moving minimum can flatten the reported shortfall. Only allow
        # this exception on two matching drain observations, including
        # the fresh sample after the Dispatcharr checks. A refill vetoes it.
        if prior[3] is None or self.drain_trend is None or not history:
            return False
        _, _, lag, reserve = history[-1]
        return lag > prior[4][2] + .001 and reserve <= prior[4][3] + .01

    def stall_watchdog(self):
        if STALL_S > 0:
            threading.Thread(target=self.watch_analysis, daemon=True).start()
        while not self.stop.wait(0.25):
            with self.lock:
                live = self.response
                if live is None or self.force.is_set():
                    continue
                now = time.monotonic()
                if not self.stalled(now):
                    continue
                self.force.set()
            log("failover: upstream stalled or failed video validation, keeping reserve")
            abort_read(live)


class OutputTail:
    """Legacy Dispatcharr discards unfinished fixed-size blocks on a switch."""

    def __init__(self):
        self.sent = 0
        self.cache = bytearray()

    def record(self, data):
        self.sent += len(data)
        self.cache.extend(data)
        if len(self.cache) > 2**21:
            del self.cache[:-2**20]

    def rewind(self, state, origin):
        # Dispatcharr publishes whole TS chunks. Its optional recent-chunk
        # samples are absent on builds with a binary Redis decoding error.
        size = 188 * 1361
        sizes = state.get("buffer_stats", {}).get("recent_chunk_sizes", [])
        if sizes and set(sizes) != {size}:
            raise ValueError("unsupported Dispatcharr chunk size")
        count = state["buffer_index"] - origin
        missing = self.sent - count * size
        if count < 0 or not 0 <= missing <= len(self.cache) or missing % 188:
            raise ValueError("unconfirmed output offset")
        tail = self.cache[-missing:] if missing else b""
        self.sent -= missing
        self.cache.clear()
        return tail


def protect_switch(pending, seen):
    """Give Dispatcharr room for the discontinuity flag without losing payload.

    It stamps the first packet of each PID in the first block. On payload-only
    packets that costs two real bytes. Precede those with an adaptation-only
    packet instead. It has no payload, so uses the previous continuity counter.
    Mutate the queue itself so a pipe retry cannot lose or duplicate a marker.
    """
    offset = 0
    while offset + 188 <= min(len(pending), 188 * 16):
        if pending[offset] != 0x47:
            raise ValueError("unaligned TS after switch")
        pid = ((pending[offset + 1] & 31) << 8) | pending[offset + 2]
        if pid != 0x1fff and pid not in seen:
            seen.add(pid)
            flags = pending[offset + 3]
            if flags & 0x30 == 0x10:
                pending[offset:offset] = discontinuity_packet(pid, flags)
                offset += 188
        offset += 188


class RelayPipe:
    """On Dispatcharr 0.33+ every complete packet read survives a URL switch.

    Write directly to the input command's anonymous stdout pipe. The control
    socket still reports its death. Keeping the writer lets us ask Linux for
    the exact unread tail after the old reader closes, even after SIGKILL.
    No intermediate socket queue, Redis access, or estimate from chunk counts.
    """

    def __init__(self, link, switching):
        self.cache = bytearray()
        self.sent = 0
        self.prefix = 0
        self.seen = set() if switching else None
        link.send(b"P")
        if not select.select([link], [], [], 2)[0]:
            raise TimeoutError("missing input pipe")
        msg, fds, flags, _ = socket.recv_fds(link, 1, 1)
        try:
            if msg != b"P" or len(fds) != 1 or flags & (socket.MSG_CTRUNC | socket.MSG_TRUNC):
                raise ValueError("invalid input pipe exchange")
            fd = fds[0]
            os.set_inheritable(fd, False)
            if not stat.S_ISFIFO(os.fstat(fd).st_mode) or fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE != os.O_WRONLY:
                raise ValueError("expected a write-only pipe")
            self.capacity = fcntl.fcntl(fd, fcntl.F_GETPIPE_SZ)
            os.set_blocking(fd, False)
            self.fd = fds.pop()
        finally:
            for fd in fds:
                os.close(fd)

    def close(self):
        os.close(self.fd)

    def send(self, pending):
        if self.seen is not None:
            protect_switch(pending, self.seen)
        # Linux PIPE_BUF is 4096. This write is atomic or returns EAGAIN.
        size = min(16, len(pending) // 188) * 188
        sent = os.write(self.fd, pending[self.prefix:size])
        if sent != size - self.prefix:
            raise OSError("incomplete pipe write")
        self.prefix = 0
        self.cache.extend(pending[:size])
        self.sent += size
        # Dispatcharr's block size is configurable. Track each PID once
        # for the life of this bridge so a late track keeps its payload.
        if len(self.cache) > self.capacity + 65536:
            del self.cache[:-self.capacity - 187]
        return size

    def unread(self, *, reconnect=False):
        poll = select.poll()
        poll.register(self.fd, 0)
        if not any(mask & select.POLLERR for _, mask in poll.poll(250)):
            raise ValueError("old input pipe still has a reader")
        queued, = struct.unpack("i", fcntl.ioctl(self.fd, termios.FIONREAD, bytes(4)))
        # Keep pending packet-aligned. A URL change discards the partial
        # packet, but a reconnect retains its prefix in Dispatcharr.
        missing = ((queued + 187) // 188) * 188
        if queued < 0 or missing > len(self.cache):
            raise ValueError("unconfirmed pipe offset")
        if not reconnect:
            self.prefix = 0
        elif self.sent:
            self.prefix = missing - queued
        return self.cache[-missing:] if missing else b""


def check_peer(link):
    # Abstract Unix sockets have no file permissions. Check both endpoints.
    _, uid, _ = struct.unpack("3i", link.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    if uid != os.geteuid():
        raise PermissionError("unexpected local peer")


def queue_bridge(listener, waiting):
    try:
        link, _ = listener.accept()
    except (BlockingIOError, ConnectionAbortedError):
        return
    try:
        check_peer(link)
        link.setblocking(False)
    except OSError:
        link.close()
        return
    # Bound the number of silent peers without locking out a new command.
    if len(waiting) >= 8:
        oldest = next(iter(waiting))
        del waiting[oldest]
        oldest.close()
    waiting[link] = time.monotonic() + 2


def bridge_hello(link):
    data = link.recv(65537)
    # The bridge sends exactly one message, then only receives media.
    # A readable socket here already closed or sent an extra message.
    if not data or len(data) > 65536 or select.select([link], [], [], 0)[0]:
        raise ValueError("invalid bridge exchange")
    hello = json.loads(data)
    if not (isinstance(hello, list) and len(hello) == 2
            and all(isinstance(value, str) for value in hello) and hello[0]):
        raise ValueError("invalid bridge greeting")
    return hello


def accept_bridge(listener, timeout=ATTACH_TIMEOUT_S, *, active=None):
    """Wait for one valid local bridge within the original attach window."""
    listener.setblocking(False)
    start = time.monotonic()
    deadline = start + timeout
    check_at = start + 0.2 if active is not None else deadline
    waiting = {}
    try:
        while (now := time.monotonic()) < deadline:
            if active is not None and now >= check_at:
                if not active():
                    return None
                check_at = time.monotonic() + 0.2
                continue
            # An idle peer must not monopolize a shorter manual switch window.
            wake = min(deadline, check_at, *waiting.values())
            ready = select.select([*waiting, listener], [], [], max(0, wake - now))[0]
            now = time.monotonic()
            if now >= deadline:
                return None
            for link, expires in list(waiting.items()):
                if now >= expires:
                    del waiting[link]
                    link.close()
                    continue
                if link not in ready:
                    continue
                try:
                    url, ua = bridge_hello(link)
                except BlockingIOError:
                    continue
                except (OSError, ValueError, RecursionError):
                    del waiting[link]
                    link.close()
                    continue
                del waiting[link]
                return link, url, ua
            if listener in ready:
                queue_bridge(listener, waiting)
        return None
    finally:
        for link in waiting:
            link.close()


def wait_for_replacement(listener, stream, rotation):
    """Detach once. A manual handoff must release the old input immediately."""
    with rotation.handoff_lock:
        rotation.detached.set()
        manual = rotation.expected is None
        if manual:
            rotation.attached.clear()
            rotation.replacement = None
            rotation.external = True
    if manual:
        # Release immediately on stop, including while the pipe
        # is idle. A manual replacement can reuse this session.
        with stream.upstream.lock:
            stream.upstream.force.set()
            live = stream.upstream.response
        abort_read(live)
    # Dispatcharr can stop during a switch, before launching
    # the replacement command. Don't tie up the old slot for
    # the entire attach timeout when the session is gone.
    timeout = MANUAL_ATTACH_S if manual else ATTACH_TIMEOUT_S
    return accept_bridge(listener, timeout, active=lambda: not stream.stop.is_set() and rotation.has_viewers())


def restore_output(link, pipe, history, state, origin, reconnect):
    """Recover unpublished packets before waking the fetcher."""
    if pipe is None:
        if reconnect:
            raise ValueError("unknown retained offset on legacy reconnect")
        return None, history.rewind(state, origin)
    tail = pipe.unread(reconnect=reconnect)
    # Leave the old descriptor owned by the caller if setup raises.
    replacement = RelayPipe(link, not reconnect)
    replacement.prefix = pipe.prefix
    if reconnect:
        replacement.seen = pipe.seen
    pipe.close()
    return replacement, tail


def stop_channel(listener, stream, rotation):
    """Either the relay or the worker can initiate shutdown."""
    listener.close()
    stream.shutdown()
    rotation.attached.set()
    abort_read(stream.upstream.response)


def pes_clocks(data, i, *, audio=False):
    """Read an intact MPEG-2 PES timestamp header contained in one TS packet."""
    h = data[i + 3]
    if data[i] != 0x47 or data[i + 1] & 0xc0 != 0x40 or h & 0xd0 != 0x10:
        return None
    extra = data[i + 4] + 1 if h & 32 else 0
    p = i + 4 + extra
    if (p + 14 > i + 188 or data[p:p+3] != b"\0\0\1"
            or not (data[p+3] >> 4 == 14 or audio and (data[p+3] == 0xbd or data[p+3] >> 5 == 6))
            or data[p+6] & 0xc0 != 0x80 or p + 9 + data[p+8] > i + 188):
        return None
    both = data[p+7] & 0xc0 == 0xc0
    if not data[p+7] & 128 or data[p+8] < (10 if both else 5):
        return None
    offset = p + 9
    for j, prefix in ((offset, 3), (offset + 5, 1)) if both else ((offset, 2),):
        if data[j] >> 4 != prefix or not data[j] & data[j+2] & data[j+4] & 1:
            return None
    pts = pes_time(data, offset)
    dts = pes_time(data, offset + 5) if both else pts
    rap = extra > 1 and data[i+5] & 0x40
    return (data[i+1] & 31) << 8 | data[i+2], pts, dts, offset, rap


def put_time(data, pos, ticks):
    """Replace the 33 clock bits, preserving PTS/DTS flags and marker bits."""
    data[pos:pos+5] = bytes((data[pos] & 0xf1 | ((ticks >> 29) & 14), (ticks >> 22) & 255,
                             1 | ((ticks >> 14) & 254), (ticks >> 7) & 255, 1 | ((ticks << 1) & 254)))


class InputClock:
    """Join accepted feeds on the remuxer's clock. Never change parser or reservoir time."""

    def __init__(self):
        self.marks = deque()
        self.offset = 0
        self.last = self.peak = self.step = None

    def mark(self, position, stream, first):
        # Fetcher publishes before put(). Only the pump consumes these marks.
        # Each put belongs to one response, so take() cannot straddle a cut.
        self.marks.append((position, stream, first))

    def join(self, first):
        if first is None or not first[4] or self.step is None:
            return "no_anchor"
        _, pts, dts, _, _ = first
        skew = ts_delta(pts, dts)
        lead = ts_delta(self.peak, self.last[1])
        if not 0 <= skew <= 22500 or not 0 <= lead <= 22500:
            return "ambiguous"
        # Advance by one outgoing decode interval. Keep the incoming random
        # access picture later than every displayed picture, including B frames.
        target = self.last[1] + self.step
        if self.step + skew <= lead:
            target += lead - skew
        self.offset = ts_delta(target, dts)
        return "aligned" if self.offset else "continuous"

    def apply(self, data, position):
        while self.marks and self.marks[0][0] <= position:
            at, stream, first = self.marks.popleft()
            self.offset = 0
            # A bad response may have been discarded in its entirety. Only
            # use a marker if the corresponding first bytes actually survived.
            if at != position or self.marks and self.marks[0][0] == position:
                continue
            reason = self.join(first)
            self.last = self.peak = self.step = None
            log(f"failover: input_clock stream={stream} reason={reason} offset_ticks={self.offset}", stderr=False)

        shift = self.offset
        if shift:
            data = bytearray(data)
        for i in range(0, len(data) - 187, 188):
            if (shift and data[i] == 0x47 and not data[i+1] & 0x80 and data[i+3] & 0xe0 == 0x20
                    and 7 <= data[i+4] <= 183 and data[i+5] & 16):
                # Shift only PCR_base, preserving the 27 MHz extension.
                base = int.from_bytes(data[i+6:i+11], "big") >> 7
                value = ((base + shift) & ((1 << 33) - 1)) << 7
                data[i+6:i+11] = (value | (data[i+10] & 127)).to_bytes(5, "big")
            if not data[i+1] & 0x40:
                continue
            clocks = pes_clocks(data, i, audio=bool(shift))
            if clocks is None:
                if self.last and video_start(data, i, self.last[0]):
                    self.last = self.peak = self.step = None
                continue
            pid, pts, dts, pos, _ = clocks
            if shift:
                put_time(data, pos, pts + shift)
                if data[pos-2] & 64:
                    put_time(data, pos+5, dts + shift)
            if data[pos-6] >> 4 == 14:  # video stream_id
                step = ts_delta(dts + shift, self.last[1]) if self.last and self.last[0] == pid else 0
                self.step = step if 450 <= step <= 9000 else None
                self.last = (pid, dts + shift)
                self.peak = latest_picture(self.peak if self.step else None, pts + shift)
        return data


class HandoffClock:
    """Repair one stale PTS on a replacement keyframe. Normal packets never wait."""

    def __init__(self):
        self.previous = self.used = self.candidate = None
        self.deadline = 0.0

    def finish(self, reason, new=None):
        if self.candidate is None:
            return
        stream, _, _, skew, _ = self.candidate
        detail = f" new_offset_ticks={new}" if new is not None else ""
        log(f"failover: handoff_pts stream={stream} reason={reason} skew_ticks={skew} "
            f"limit_ms={HANDOFF_PTS_MS} wait_limit_ms={HANDOFF_WAIT_MS}{detail}", stderr=False)
        self.candidate = None

    def timeout(self, now):
        if self.candidate is not None:
            if now < self.deadline:
                return self.deadline - now
            self.finish("timeout")
        return 0.25

    def inspect(self, pending, start, window, now):
        # The relay owns pending. While a suspect header is pending, no bytes
        # move from its front, even if the header straddled two pipe reads.
        self.timeout(now)
        for i in range(start, len(pending) - 187, 188):
            if not pending[i + 1] & 0x40:
                continue
            clocks = pes_clocks(pending, i)
            if clocks is None:
                continue
            pid, pts, dts, offset, rap = clocks
            last, self.previous = self.previous, (pid, pts, dts)
            skew = ts_delta(pts, dts)
            continuous = last and pid == last[0] and 0 < ts_delta(dts, last[2]) < 9000
            if self.candidate is None:
                if (not rap or window is None or window is self.used or now > window[1]
                        or abs(skew) <= HANDOFF_PTS_MS * 90):
                    continue
                self.used = window
                if not continuous or not 0 <= ts_delta(last[1], last[2]) <= 9000:
                    log(f"failover: handoff_pts stream={window[0]} reason=no_anchor skew_ticks={skew}", stderr=False)
                    continue
                self.candidate = window[0], offset, dts, skew, last[1]
                self.deadline = now + HANDOFF_WAIT_MS / 1000
                self.next_skew = None
            elif not continuous or not 0 <= skew <= 9000:
                self.finish("discontinuity")
            elif self.next_skew is None:
                self.next_skew = skew
            else:
                # Do not flatten ordinary B-frame reordering or copy the new
                # source's clock origin. Only replace the five PTS bytes.
                _, pos, base, _, prior_pts = self.candidate
                value = (base + self.next_skew) % (1 << 33)
                if abs(self.next_skew - skew) > 3 or not 0 < ts_delta(value, prior_pts) < 9000:
                    self.finish("ambiguous")
                    continue
                put_time(pending, pos, value)
                self.finish("repaired", self.next_skew)
        if len(pending) >= 1024 * 1024:
            self.finish("size_limit")


def relay_bridges(listener, link, reader, stream, rotation):
    """Preserve the writer across source changes in this tune only."""
    pending = bytearray()
    clock = HandoffClock() if HANDOFF_PTS_MS else None
    history = OutputTail()
    pipe = None
    try:
        if rotation.flushes_packets and link is not None:
            pipe = RelayPipe(link, False)
        if stream.diagnostics is not None:
            stream.diagnostics.attach(link)
        while not stream.stop.is_set():
            if link is None:
                replacement = wait_for_replacement(listener, stream, rotation)
                if replacement is None:
                    return
                link, url, ua = replacement
                state = rotation.api.status()
                target = rotation.expected or state.get("stream_id")
                if not target or not rotation.matches(state, target) or state["url"] != url:
                    raise ValueError("unexpected source or new session")
                reconnect = url == stream.upstream.url
                pipe, tail = restore_output(link, pipe, history, state, rotation.origin, reconnect)
                pending[:0] = tail
                if stream.diagnostics is not None:
                    stream.diagnostics.attach(link, same_source=reconnect and target == rotation.current)
                log(f"failover: bridge replaced, replaying {len(tail)} unpublished bytes "
                    f"({dispatch_snapshot(state)})")
                rotation.replacement = target, url, ua
                rotation.detached.clear()
                rotation.attached.set()
            # Pause the pipe when the bridge is full. Keep watching for
            # disconnects and shutdown without timing out a slow consumer.
            timeout = clock.timeout(time.monotonic()) if clock else 0.25
            sending = len(pending) >= 188 and not (clock and clock.candidate)
            output = pipe.fd if pipe is not None else link
            ready, writable, _ = select.select([link] if sending else [link, reader],
                                               [output] if sending else [], [], timeout)
            if link in ready:
                if clock:
                    clock.finish("bridge_changed")
                link.close()
                link = None
                continue
            if reader in ready:
                piece = os.read(reader, 188 * 64)
                if not piece:
                    if clock and clock.candidate:
                        clock.finish("end_of_input")
                        continue
                    break
                start = len(pending) // 188 * 188
                pending.extend(piece)
                if clock:
                    clock.inspect(pending, start, rotation.pts_window, time.monotonic())
            if output in writable:
                try:
                    if pipe is not None:
                        sent = pipe.send(pending)
                    else:
                        packet = pending[:min(188 * 16, len(pending) // 188 * 188)]
                        sent = link.send(packet)
                        if sent != len(packet):  # SOCK_SEQPACKET messages are atomic.
                            raise OSError("incomplete bridge packet")
                        history.record(packet)
                except BlockingIOError:
                    continue
                except (BrokenPipeError, ConnectionResetError):
                    link.close()
                    link = None
                    continue
                now = time.monotonic()
                last, rotation.last_write = rotation.last_write, now
                if last is not None and now - last >= 1.0:
                    log(f"failover: Dispatcharr pipe resumed after {now - last:.2f}s without a write "
                        f"stream={rotation.current}", stderr=False)
                del pending[:sent]
    except Exception as exc:
        log(f"failover: stopped unsafe handoff ({type(exc).__name__})")
    finally:
        stop_channel(listener, stream, rotation)
        if pipe is not None:
            pipe.close()
        if link is not None:
            link.close()
        os.close(reader)


def serve_channel(listener, channel):
    bridge = accept_bridge(listener)
    if bridge is None:
        log("failover: timed out waiting for input command")
        return
    link, url, ua = bridge
    api = Dispatcharr(channel)
    initial = api.status()
    if not initial.get("stream_id") or initial.get("url") != url or float(initial["started_at"]) <= 0:
        raise ValueError("cannot identify Dispatcharr session")
    rotation = Rotation(api, initial, flushes_packets=api.flushes_packets())
    stream = Stream(url, ua, rotation=rotation)
    if STREAM_INFO or FFMPEG_STATS:
        stream.diagnostics = BridgeDiagnostics()
    reader, writer = os.pipe()
    os.dup2(writer, 1)
    os.close(writer)
    log(f"failover: worker {os.getpid()} serving channel {channel} stream={rotation.current} "
        f"target={TARGET_S:g}s extra_wait={RESERVE_WAIT_S:g}s floor={FLOOR:g}x headstart={HEADSTART_S:g}s "
        f"loss_limit={FAILOVER_MIN_S:g}s low_reserve={FAILOVER_RESERVE_S:g}s "
        f"drain_step_ms={DRAIN_STEP_MS} drain_reserve={DRAIN_RESERVE_S}s "
        f"recovery_shadow={RECOVERY_SHADOW_S}s shadow_floor={RECOVERY_SHADOW_FLOOR_S}s "
        f"startup_window={STARTUP_WINDOW_S}s startup_recovery={STARTUP_RECOVERY_S}s "
        f"weak_ms={STARTUP_WEAK_MS} weak_reserve_ms={STARTUP_WEAK_RESERVE_MS} "
        f"weak_loss_ms={STARTUP_WEAK_LOSS_MS} weak_gain_ms={STARTUP_WEAK_GAIN_MS} "
        f"weak_polls={STARTUP_WEAK_POLLS} handoff_pts_ms={HANDOFF_PTS_MS} handoff_wait_ms={HANDOFF_WAIT_MS}")
    threading.Thread(target=relay_bridges, args=(listener, link, reader, stream, rotation), daemon=True).start()
    try:
        stream.run()
    finally:
        stop_channel(listener, stream, rotation)
        # urlopen can still be waiting for headers, with no response for
        # abort_read to close. Keep the slot until the fetcher closes that
        # request or the opening timeout expires. The bridge can exit now.
        stream.fetcher.join(timeout=FAILOVER_OPEN_S + 0.5)


def run_dispatcharr_input():
    """Linux only. Atomic bind elects one independent worker per channel."""
    channel = os.getenv("RESV_CHANNEL_ID", "")
    if not re.fullmatch(r"[1-9][0-9]{0,17}", channel) or not hasattr(socket, "SO_PEERCRED"):
        log("failover requires Linux and RESV_CHANNEL_ID={channelId}")
        return
    fd = os.environ.pop("_RESV_LISTENER", None)
    if fd is not None:
        with socket.socket(fileno=int(fd)) as listener:
            try:
                serve_channel(listener, channel)
            except Exception as exc:
                log(f"failover: worker error ({type(exc).__name__}), check local API access and key file")
        return
    address = f"\0reservoarr-{os.geteuid()}-{channel}"
    # An old worker may close its listener between bind and connect. Only
    # retry before the first control message or media packet was received.
    deadline = time.monotonic() + 0.5
    while True:
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as link:
            try:
                data = start_bridge(link, address, channel)
                if not data and time.monotonic() < deadline:
                    time.sleep(0.05)
                    continue
            except (ConnectionRefusedError, ConnectionResetError, BrokenPipeError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)
                continue
            while data:
                if data == b"P":
                    socket.send_fds(link, [b"P"], [sys.stdout.fileno()])
                elif data.startswith(b"D"):
                    write_stderr(data[1:].decode("utf-8", "replace"))
                else:
                    write_all(sys.stdout.buffer, data)
                    sys.stdout.buffer.flush()
                data = link.recv(65536)
            return


def start_bridge(link, address, channel):
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener:
        try:
            listener.bind(address)
        except OSError as exc:
            if exc.errno != errno.EADDRINUSE:
                raise
        else:
            listener.listen(1)
            # Keep no reference to Dispatcharr's pipes in the persistent worker.
            fd = listener.fileno()
            subprocess.Popen([sys.executable, os.path.abspath(__file__), f"channel-{channel}"],
                             stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             env=dict(os.environ, _RESV_LISTENER=str(fd)), pass_fds=(fd,), start_new_session=True)
    link.connect(address)
    check_peer(link)
    link.sendall(json.dumps([URL, UA]).encode())
    return link.recv(65536)


def main():
    for warning in SETTING_WARNINGS:
        log(warning)
    if AUDIO_LANG and not AUDIO_LANG_OK:
        log(f"RESV_AUDIO_LANG={AUDIO_LANG!r} is not a 3-letter code (e.g. fra); ignored")
    if FLOOR_REQUESTED and not FLOOR_OK:
        log(f"RESV_FLOOR={FLOOR_REQUESTED!r} is not a decimal above 0 and at most 1 (e.g. 0.97); "
            f"releasing the stream at no less than realtime (1.0)")
    announce_audio_codec()
    if FAILOVER:
        run_dispatcharr_input()
    else:
        Stream(URL, UA).run()


if __name__ == "__main__":
    main()
