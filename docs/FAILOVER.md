# Automatic failover for Dispatcharr

This experimental input profile keeps a reservoir across stream changes on the same live channel. It is off by default. Enabling it allows the worker to **change that channel's saved stream order** through Dispatcharr's admin API. No plugin database, cooldown or failure history is used.

## Setup

Use a Linux Dispatcharr installation with a local API, the `{channelId}` input placeholder, and raw MPEG-TS streams. Try a separate test profile first. Every candidate must be usable by the same input profile. Prefer feeds carrying the same program, codecs and audio layout.

1. Import the separate Reservoarr Failover ZIP. The packaged profile sets the private key path to `/data/reservoarr_failover/dispatcharr.key`. This development branch keeps the upstream version number. If a script of the same version is already installed, use **Reinstall script** with the package built from this branch.
2. Store a dedicated Dispatcharr administrator API key as a single line in `/data/reservoarr_failover/dispatcharr.key`. Make the file readable only by the runtime user (mode 600). The worker sends it to the local Dispatcharr HTTP port through the X-API-Key header. Keep it out of profile parameters and logs.
3. Choose a profile name and enable **Automatic stream failover (experimental)**. Review **Buffer target (seconds)** and **Extra startup wait (seconds)**, save the settings and click **Generate Stream Profile**. Assign the profile to the test channel. Generating a profile replaces previous parameters on a profile of the same name.
4. Check that the channel has ordered, non-stale provider streams. Configure credentials and concurrent connection limits in Dispatcharr. Multiple logins can be used for different channels. The worker never opens a second feed in the background.

**Buffer target (seconds)** defaults to 60 and accepts positive whole seconds. It sets `RESV_TARGET_S` with or without automatic failover. The worker takes in video as fast as the provider supplies it, up to the memory limit. Above the target it gradually sends the surplus on to Dispatcharr. Holding more video can increase live delay and RAM use.

**Extra startup wait (seconds)** offers Off (default), 0.5, 1, 1.5 and 2 seconds. Off sets `RESV_RESERVE_WAIT_S=0` and keeps the normal prefill without waiting for the target. The option has no effect with automatic failover disabled.

After changing any setting, save and generate the profile again. The change takes effect on the next fresh channel session. An existing manual profile keeps its previous behavior until these options are supplied.

## Picture checks and promotion

Two switches control the analysis cost when automatic failover is enabled. Both default to on. Save your changes and run **Generate Stream Profile**. The new settings apply on the next fresh tune.

| Detect silent audio | Detect black or frozen pictures | When the worker switches |
| --- | --- | --- |
| On | On | Silence overlaps a black or frozen picture for the full picture threshold. |
| On | Off | Sustained silence alone triggers a switch. Video decoding stops after the input probe. |
| Off | On | A black or frozen picture can trigger a switch even with audible commentary. |
| Off | Off | Only the existing stream delivery rules trigger a switch. A backup gets a brief header check if a minimum height is set. |

| Plugin setting | Default | Profile variable | Effect |
| --- | ---: | --- | --- |
| Silence alone (seconds) | 20 | `RESV_SILENCE_S` | 1 to 600 seconds in audio-only mode. With both switches on, the picture thresholds determine the required overlap. |
| Black picture (seconds) | 10 | `RESV_BLACK_S` | 1 to 600 seconds of black keyframes. Zero disables this check. |
| Frozen picture (seconds) | 20 | `RESV_FROZEN_S` | 1 to 600 seconds of unchanged nonblack keyframes. Zero disables this check. |
| Silence threshold (dB below full scale) | 55 | `RESV_QUIET_DB` | 55 means the measured audio peaks must stay at or below −55 dBFS. |
| Minimum height for promotion (pixels) | 540 | `RESV_PROMOTE_HEIGHT` | Require a measured video height of at least this many pixels before saving the order. Maximum 4320. |
| Promotion observation (seconds) | 30 | `RESV_PROMOTE_S` | Minimum observation and rolling peak history, 5 to 600 seconds. |
| Minimum refills for promotion | 4 | `RESV_PROMOTE_REFILLS` | 1 to 60 distinct recoveries. Count at most one per second. |
| Maximum gap between recoveries (seconds) | 8 | `RESV_PROMOTE_GAP_S` | Clock progress must resume within this gap (1 to 30 seconds). See the late refill rule below. |
| Reserve to preserve promotion observation (seconds) | 10 | `RESV_PROMOTE_RESERVE_S` | Keep evidence during a late refill with at least this much playable reserve. Choose 1 to 120 seconds. Zero restores the strict gap rule. |
| Refill tolerance (milliseconds) | 2000 | `RESV_PROMOTE_RECOVERY_MS` | How close to the best recent delivery level a refill must come to count. Choose 0 to 3000 ms. |
| Maximum deficit at promotion (milliseconds) | 500 | `RESV_PROMOTE_DEFICIT_MS` | The normal delivery limit, from zero to the refill tolerance. See the two-refill exception below. |
| Maximum reserve drop per 30 seconds (milliseconds) | 300 | `RESV_PROMOTE_TREND_MS` | Allow 0 to 30000 ms of estimated loss per 30 seconds. Zero requires a stable or growing reserve. |
| Consecutive falling peaks blocking promotion | 4 | `RESV_PROMOTE_DECLINES` | Block promotion after 1 to 30 successive drops in refill peaks until a peak holds steady or rises. |
| Stable reserve deficit limit (milliseconds) | 1500 | `RESV_PROMOTE_STABLE_DEFICIT_MS` | 0 to 3000. Allow a larger deficit after two stable refills. Capped at the refill tolerance. Zero or a value at or below the normal limit disables the exception. |
| Stable refill reserve (seconds) | 15 | `RESV_PROMOTE_STABLE_RESERVE_S` | 1 to 120. Require at least this much usable video at both qualifying refills. |
| Minimum recent reserve (seconds) | 10 | `RESV_PROMOTE_STABLE_FLOOR_S` | 1 to 120. Every input sample in the recent window must have at least this much usable video. |
| Recent delivery window (seconds) | 60 | `RESV_PROMOTE_STABLE_WINDOW_S` | 1 to 600. Use this much history for the recent reserve minimum and the recent delivery peak. |
| Maximum deficit from recent peak (milliseconds) | 250 | `RESV_PROMOTE_STABLE_RECENT_MS` | 0 to 3000. At both refills, compare delivery with its best level in the recent window. Zero requires reaching that peak. |
| Stable reserve loss per 30 seconds (milliseconds) | 10 | `RESV_PROMOTE_STABLE_TREND_MS` | 0 to 30000. Use this stricter limit on estimated reserve loss for the exception. The normal trend limit also applies. |
| Minimum time between stable refills (seconds) | 30 | `RESV_PROMOTE_STABLE_MIN_S` | 1 to 600. Start counting only after the promotion observation period has passed. |
| Maximum time between stable refills (seconds) | 60 | `RESV_PROMOTE_STABLE_MAX_S` | 1 to 600. Discard older evidence. The next eligible refill can start a new pair. |
| Log-only reserve history (seconds) | 600 | `RESV_PROMOTE_SHADOW_S` | Keep the last 5 to 1800 seconds of input peaks. Zero disables the comparison. |
| Log-only minimum loss allowance (ms per 30 seconds) | 10 | `RESV_PROMOTE_SHADOW_MIN_MS` | Lower bound for timing variation, from zero to the maximum allowance. |
| Log-only maximum loss allowance (ms per 30 seconds) | 50 | `RESV_PROMOTE_SHADOW_MAX_MS` | Cap both the allowance for timing variation and the loss at qualifying refills, from 0 to 30000 ms. |
| Log-only burst tolerance multiplier | 4 | `RESV_PROMOTE_SHADOW_FACTOR` | Multiply the slope error by 0 to 20. Zero uses the minimum allowance. |
| Log-only recovery delay (seconds) | 30 | `RESV_PROMOTE_SHADOW_CATCHUP_S` | Wait 1 to 600 seconds after the first eligible reading. Zero disables only the recovery exception. |
| Log-only reserve recovery (milliseconds) | 250 | `RESV_PROMOTE_SHADOW_GAIN_MS` | Require a gain of 1 to 30000 ms between two consecutive two-minute averages. |
| Log-only recovery peaks per minute | 4 | `RESV_PROMOTE_SHADOW_PEAKS` | Require 1 to 60 completed peaks in each of the last five minutes at both readings. |
| Initial startup protection window (seconds) | 10 | `RESV_STARTUP_WINDOW_S` | First 0 to 30 seconds of a fresh tune. Protection ends early at five seconds of usable reserve. |
| Startup recovery allowance (seconds) | 3 | `RESV_STARTUP_RECOVERY_S` | Allow 0 to 4 seconds for the first confirmed slowdown to recover within the window. Zero in either initial field disables protection. |
| Adaptive startup limit from tune (seconds) | 20 | `RESV_STARTUP_ADAPTIVE_S` | Absolute end of an extension, measured from the first connection attempt. Choose 0 to 30 seconds. Zero disables extensions. |
| Maximum output or media idle time during extension (milliseconds) | 1500 | `RESV_STARTUP_IDLE_MS` | End the extension if output or media progress goes quiet this long. Choose 100 to 3000 ms. |
| Minimum media rate during extension (percent) | 50 | `RESV_STARTUP_RATE_PCT` | Minimum speed of **both** clocks over approximately three seconds. Choose 1 to 100 percent of real time. |
| Weak startup observation (milliseconds) | 3500 | `RESV_STARTUP_WEAK_MS` | Count sustained slow delivery during connection. Zero disables this early switch. Use 2,000 to 10,000 ms when enabled. |
| Maximum usable reserve for a weak start (milliseconds) | 250 | `RESV_STARTUP_WEAK_RESERVE_MS` | Keep normal startup protection if usable reserve exceeds this level. Range 0 to 1000. |
| Minimum increase in startup shortfall (milliseconds) | 750 | `RESV_STARTUP_WEAK_LOSS_MS` | Require this much additional delivery shortfall across the observation period. Range 100 to 5000. |
| Startup catch-up that resets the observation (milliseconds) | 100 | `RESV_STARTUP_WEAK_GAIN_MS` | Restart the weak-start observation if the feed catches up by this much. Range 10 to 1000. |
| Minimum slow polls while connecting | 2 | `RESV_STARTUP_WEAK_POLLS` | Require matching provider shortfalls while Dispatcharr is connecting. Switching still requires an active viewer and confirmation. Range 2 to 10. |
| Maximum video timestamp skew at handoff (milliseconds) | 2000 | `RESV_HANDOFF_PTS_MS` | Check the gap between presentation and decode timestamps on a replacement keyframe. Zero disables both clock alignment and keyframe repair. Choose 250 to 30,000 ms when enabled. |
| Handoff timestamp confirmation limit (milliseconds) | 250 | `RESV_HANDOFF_WAIT_MS` | Only a suspect replacement keyframe can wait for two following frames. Pass it through unchanged if confirmation takes too long. Range 25 to 500. |
| Persistent drain per ten seconds (milliseconds) | 120 | `RESV_DRAIN_STEP_MS` | Minimum loss on each of three consecutive comparisons. Range 0 to 2000. Zero disables the extra trigger. |
| Persistent drain reserve threshold (seconds) | 10 | `RESV_DRAIN_RESERVE_S` | Consider the drain when the reserve reaches this level or the handoff budget plus one second, whichever is higher. Range 1 to 30. |
| Log-only recovery window (seconds) | 4 | `RESV_RECOVERY_SHADOW_S` | Evaluate a possible wait at a confirmed switch. Zero disables logging. Range 0 to 8. |
| Log-only reserve after waiting (seconds) | 10 | `RESV_RECOVERY_SHADOW_FLOOR_S` | Reserve to protect in addition to the proposed wait. Range 1 to 60. |
| Maximum picture reordering at cutover (milliseconds) | 100 | `RESV_HANDOFF_REORDER_MS` | Finish pictures scheduled before a reference frame within the existing switch deadline. Zero disables this check. Range 0 to 250. |

Turning a switch off writes zero for its duration variables in the generated command. The plugin retains the configured values for the next time you turn it on. Set minimum height to zero to remove the promotion floor.

One background FFmpeg process reads a bounded copy of the incoming packets. It decodes keyframes, checks brightness and movement at 64×36 and compares those timestamps with quarter-second audio peaks. No second provider connection is opened. The checks use media time, so a burst can reveal a problem before the player reaches it. Missing audio evidence does not count as silence. On a match the worker requests the next source and skips the estimated bad part still in the reservoir. Already released video can still reach the player.

The checks sample pictures. A change between keyframes can be missed, long keyframe intervals can delay detection and a deliberately still, silent broadcast can trigger a switch. Slow or unavailable analysis leaves playback running and prevents unverified promotion. A low-resolution backup can keep playing. The worker leaves the saved order alone until a healthy, eligible replacement is confirmed.

For custom settings, the equivalent manual profile uses command `/usr/bin/env`. The following example uses a 60-second target, a 12-second dry exit, AAC and audio gap filling.

```text
RESV_FAILOVER=1 RESV_CHANNEL_ID={channelId} RESV_API_KEY_FILE=/data/reservoarr_failover/dispatcharr.key RESV_RESERVE_WAIT_S=0 RESV_SILENCE_S=20 RESV_BLACK_S=10 RESV_FROZEN_S=20 RESV_QUIET_DB=55 RESV_PROMOTE_HEIGHT=540 RESV_PROMOTE_S=30 RESV_PROMOTE_REFILLS=4 RESV_PROMOTE_GAP_S=8 RESV_PROMOTE_RESERVE_S=10 RESV_PROMOTE_RECOVERY_MS=2000 RESV_PROMOTE_DEFICIT_MS=500 RESV_PROMOTE_TREND_MS=300 RESV_PROMOTE_DECLINES=4 RESV_PROMOTE_STABLE_DEFICIT_MS=1500 RESV_PROMOTE_STABLE_RESERVE_S=15 RESV_PROMOTE_STABLE_FLOOR_S=10 RESV_PROMOTE_STABLE_WINDOW_S=60 RESV_PROMOTE_STABLE_RECENT_MS=250 RESV_PROMOTE_STABLE_TREND_MS=10 RESV_PROMOTE_STABLE_MIN_S=30 RESV_PROMOTE_STABLE_MAX_S=60 RESV_STARTUP_WINDOW_S=10 RESV_STARTUP_RECOVERY_S=3 RESV_STARTUP_ADAPTIVE_S=20 RESV_STARTUP_IDLE_MS=1500 RESV_STARTUP_RATE_PCT=50 RESV_STARTUP_WEAK_MS=3500 RESV_STARTUP_WEAK_RESERVE_MS=250 RESV_STARTUP_WEAK_LOSS_MS=750 RESV_STARTUP_WEAK_GAIN_MS=100 RESV_STARTUP_WEAK_POLLS=2 RESV_HANDOFF_PTS_MS=2000 RESV_HANDOFF_WAIT_MS=250 RESV_HANDOFF_REORDER_MS=100 RESV_TARGET_S=60 RESV_DRY_EXIT_S=12 RESV_AUDIO_CODEC=aac RESV_AUDIO_FILL_GAPS=1 RESV_LOG_DIR=/data/reservoarr_failover/logs /data/reservoarr_failover/reservoarr.py {streamUrl} {userAgent}
```

| Profile option | Default | Meaning |
| --- | --- | --- |
| `RESV_FAILOVER` | 0 | Set to 1 to use this mode |
| `RESV_CHANNEL_ID` | unset | Dispatcharr's numeric channel placeholder |
| `RESV_API_PORT` | 5656 | HTTP port on 127.0.0.1 inside the same container |
| `RESV_API_KEY_FILE` | /data/reservoarr/dispatcharr.key | Private file containing the key |
| `RESV_TARGET_S` | 60 in generated profiles, 30 in standalone runs | Seconds of reserve the worker tries to keep |
| `RESV_FAILOVER_MIN_S` | 12 | Missing seconds of incoming media that trigger a switch even with ample video in reserve. Also used by the low-reserve silence check. |
| `RESV_FAILOVER_RESERVE_S` | 10 | Start comparing the growing shortfall with the remaining reserve. A slow measured handoff can raise the point at which the worker intervenes. |
| `RESV_RESERVE_WAIT_S` | 0 | Extra time allowed for the initial reserve, capped at two seconds. Set to zero for no extra wait. |
| `RESV_FAILOVER_OPEN_S` | 8 | HTTP opening timeout and a separate deadline for a usable replacement video start |
| `RESV_STALL_S` | 25 | Hard silence threshold. Zero disables the stall checks. Backup validation still runs. |

If the initial local API lookup fails, the worker ends without opening an untracked feed. Check access, profile placeholders and the log. To revert, select the ordinary input profile. Any stream order already saved stays in Dispatcharr and can be edited there.

## Provider connection limits

Automatic failover includes a second check of each Dispatcharr M3U provider profile's **Max Streams** setting. Give each distinct provider login its own profile and set its actual limit. With two logins set to one stream each, Dispatcharr can assign two different channels at once. Viewers sharing the same channel also share its provider stream. An explicit limit of zero means unlimited.

Before opening a feed, the worker checks the assigned profile with the local API, claims one of its slots and verifies the channel is still active with the same session, stream, URL and profile. Linux grants each slot to one worker at a time using an abstract Unix socket. The worker keeps its slot across retries and switches on that profile. It closes the previous feed before changing profiles. The slot is freed on exit, including a crash.

Stopping a channel while a backup is opening can leave a request waiting for response headers. The worker holds the slot while it finishes closing that request, bounded by the opening timeout plus half a second for cleanup. A new tune can wait up to one second for a busy slot. If the profile stays full or the worker cannot verify the assignment, it refuses that attempt. Dispatcharr handles retries and chooses the login. A rejected attempt does not demote the feed.

The guard only covers workers using this mode in the same Linux network namespace (normally one container). Separate profiles using the same credentials, other containers and clients bypassing this mode can still exceed a login's real limit.

## Switching while the reserve plays

Automatic failover watches the provider before the video reaches the player. No extra profile option is required. Keep Dispatcharr's own buffering timeout enabled as a fallback.

By default playback begins after the usual prefill. With an extra wait selected, the worker uses that time to collect the target plus the initial five-second head start. It releases sooner if the target is reached, the buffer fills or the source changes. This is a one-time wait on a fresh tune. During playback it banks any surplus the provider sends, including bursts on replacement feeds. There is no extra pause on a handoff. At normal playback speed a feed delivering exactly one media second per second cannot grow a short reserve without a surplus.

The worker checks the incoming MPEG-TS program clock (PCR) every half second. If ten real seconds pass and only two seconds of video arrive, the provider has fallen eight seconds behind. A catch-up burst reduces the shortfall. The worker keeps up to a minute of measurements for the current connection and drops them when the connection changes or the reservoir is full.

With the default settings, the worker checks for a replacement under any of these conditions.

- The provider has fallen at least 12 seconds behind. Starting with 30 seconds of actual reserve leaves about 18 seconds for a switch before confirmation and connection delays.
- At most 10 seconds remain and the shortfall equals or exceeds the remaining reserve, with a three-second minimum outside the handoff budget.
- The reserve is within half a second of the handoff budget or below it. Here the threshold falls with the reserve, down to half a second in an emergency. For example, with two seconds remaining and a six-second handoff estimate, about 0.67 seconds of growing loss can start confirmation.

The worker initially budgets six seconds for a handoff and 1.5 seconds for observation and cutover. It measures recovery from the start of rotation until usable replacement video arrives. It learns slower handoffs immediately. After faster handoffs the estimate falls by up to 20% at a time. The worker bounds the estimate to 2–12 seconds before adding the observation allowance. Measurements last for this tune only.

When the remaining reserve falls within the estimated recovery time (initially six seconds), a sustained trickle can trigger confirmation sooner. The program clock must advance across at least three polls covering about 1.5 to 3 seconds. The deficit must grow by at least half a second while the reserve falls by at least half a second. This also applies after startup protection ends. A silent interval between bursts cannot satisfy this rule. Look for `trickling=1` in the sample log.

Ordinarily the shortfall must still be growing on a second observation. The worker checks the viewer, session, source and availability of a distinct alternative through the local API. It measures the shortfall again after those lookups. A catch-up burst can cancel a pending switch. A healthy client buffer is expected. The old feed gets up to half a second to finish a video packet before the connection closes. Buffered video continues playing while the normal fetcher opens and verifies the backup.

#### Persistent drain

A source running at 98% of real time loses 1.2 seconds every minute. Once the oldest samples expire, the rolling shortfall can stay constant even as the reserve continues to shrink. The worker compares four consecutive ten-second windows from the same response. Both the best delivery level and the peak reserve must fall by at least 120 ms on each comparison. Both must also lose at least half that amount over the latest five seconds. The additional check requires recent output, a positive low reserve and a shortfall of at least three steps unless the normal threshold is already lower.

When the rolling loss flattens, both checks must still show a drain, with fresh loss against wall time and no reserve rebound. The worker checks again after the API calls. Look for `slow_drain=1` on samples and `persistent drain` at the switch. This uses the existing observation history and does not delay startup.

#### Log-only recovery check

At a confirmed shortfall the worker records `recovery shadow`. A value of `would_wait=1` means the feed had at least 20 seconds of history, active output in the last half second, recent media progress, the full shortfall threshold and room for the proposed wait. The protected reserve is the larger of the configured floor and the handoff budget plus one second. With default settings and no prior measurement this requires 14 seconds. The switch still happens immediately. The log records eligibility only. It cannot establish whether the old feed would have recovered after its connection closed.

### Video timing at a handoff

A backup can be ahead of or behind the primary broadcast. The worker preserves that content, including any repeat or skip. A planned cut can finish pictures due before the last reference frame within the existing half-second deadline. The default reordering limit is 100 ms. A disconnect cannot supply missing pictures.

The worker marks the replacement's first byte in the reserve. When playback reaches that byte, it uses the outgoing video cadence and the incoming random-access frame to align the clocks before FFmpeg reads the replacement. One fixed offset moves audio and video timestamps and the program clock together. The adjustment preserves picture reordering and the 33-bit clock rollover. It adds no waiting and leaves the original timing available to the reserve and promotion checks.

Look for `input_clock` in the log. The offset is in 90 kHz ticks. A missing or ambiguous timing reference leaves the replacement unchanged for FFmpeg to handle. Set the handoff timestamp limit to zero to disable both stages.

When the replacement passes validation, the worker checks the outgoing video while the old reserve plays out and for five seconds more. An isolated keyframe can retain the old source’s presentation timestamp (PTS) even though its decode timestamp (DTS) has moved to the new clock. Only a random-access frame with more than two seconds of absolute skew qualifies by default. The worker checks the previous video timestamp, forward DTS steps and the next two pictures on the same video track. If both agree on the presentation offset and the result follows the previous picture, the worker replaces the five PTS bytes. It leaves audio and compressed pictures intact.

The check adds no prefill. Only suspect output can wait, for up to 250 ms by default or about 1 MiB of data. Ambiguous timing, an interrupted bridge or a timeout releases the original bytes. Look for `handoff_pts` and `reason=repaired` or the reason the worker passed the header through. `skew_ticks` is signed and measured at 90 kHz. `reordered` counts pictures retained at a planned cut.

### First burst on a new tune

A provider can send enough video to start playback, pause briefly, then send a larger batch. For the first 10 seconds, including connection and prefill, the worker can defer one confirmed slowdown for up to three seconds. Playback continues throughout. This is independent of **Extra startup wait**. Once the reserve has reached five seconds beyond the unpaced head start, protection ends for this tune.

The worker requires video timestamps, output to Dispatcharr and an active session. If the shortfall stops growing, the worker cancels the pending switch. A brief improvement can leave the reserve empty. After deferring a switch, the worker marks the feed recovered only when at least 0.5 seconds of usable video remain and the shortfall is at most 0.1 seconds. Video still due to the player for the initial head start does not count toward this reserve.

The shortfall threshold uses the usable reserve once the playback clock is known. If the worker confirms a growing deficit with less than the handoff budget left, it checks the last three seconds for a drain. A drop of at least half a second of usable reserve together with at least half a second more loss over 0.9 seconds or longer ends protection immediately. An empty start normally retains its recovery opportunity.

There is one exception for slow connections. By default, the worker needs at least two matching slow polls while Dispatcharr is connecting. Over at least 3.5 seconds of continuous samples, usable reserve must stay at or below 250 ms, loss must grow by at least 750 ms and both media clocks must advance together on at least three intervals. A 100 ms catch-up, a reserve refill above the limit or a gap in observations clears that evidence. The worker can skip the remaining allowance only after confirming growing loss, a matching active viewer and a distinct alternative. It never switches on a connecting report alone. A prompt tune with a late burst keeps the usual allowance.

Look for `reason=weak_start` followed by `decision=switch`. The log records the observation duration (`weak_ms`), change in delivery deficit (`loss_growth_ms`) and qualifying connection samples (`connecting_polls`). Setting the observation to zero disables only this exception.

At the end of the initial allowance or window, an existing deferral can continue until 20 seconds from the start of this tune. The worker needs a recent decrease in shortfall or increase in usable reserve of at least 0.1 seconds since the deferral. It compares samples over three seconds and the most recent improvement must be less than three seconds old. Both the video timestamps and transport clock must still be advancing at least half as fast as real time. The worker needs at least a second of samples. It checks for recent output and clock progress every poll. If either stops for 1.5 seconds, or the measured rate falls below the limit, the extension ends. The initial allowance retains its four-second output idle safeguard. A deadline only ends protection. Switching still requires a confirmed, growing shortfall or a downstream buffering warning.

For example, if a slowdown is confirmed five seconds into a tune, the usual three seconds expire at eight seconds. A feed that continues catching up can get until the 20-second mark. A source delivering 70 percent of real time with rising loss and an empty reserve loses protection at eight seconds. No delay is added to prefill. Repeated fluctuations cannot extend the deadline. This may keep a slow but active feed playing longer before a switch. Local API delays can affect timing.

A buffering report bypasses the allowance. Disconnects, bad content and the independent stall watchdog keep their usual handling. Retries and backup feeds get no new window. Set the initial window or recovery allowance to zero to disable protection, then save and run **Generate Stream Profile**.

## Fallbacks

If the provider clock is unavailable, silence and connection checks still apply. Dispatcharr measures the paced output downstream of the reservoir. When at most two seconds remain locally, two consecutive reports of `state=buffering` and `cushion_remaining=0` can also trigger a switch. Missing reports leave the upstream checks in place.

Dispatcharr retains its own timeout. Slow local requests, startup failures or a failing worker can still let Dispatcharr switch first. The worker leaves external switches alone to preserve manual choices. The target cannot guarantee that the provider delivered that much video or that a backup will open in time.

In `delaybuf.log`, look for `upstream shortfall` and the reserve at the decision. `Dispatcharr reports buffering` identifies a downstream trigger. A subsequent `promoted stream` confirms that Dispatcharr accepted the new order.

## Reading the failover log

The worker line records the initial stream, reserve target, pacing floor, head start and thresholds. At the defaults playback starts after a short prefill. The worker releases about five seconds of video promptly, then feeds the player at least one second of video per second. If the initial burst leaves 16 seconds in reserve and the provider keeps up exactly, the reserve stays near 16 seconds. Reaching the 60-second target would require another 44 seconds of surplus video.

`failover: sample` records the decisions from the existing half-second watcher. It logs more frequently at startup, when the reserve runs low and during a handoff. Steady feeds normally get one sample every 15 seconds. The log uses the same local API checks as the switcher.

- `failover: startup` records the stream, tune age, time held, reserve, shortfall and output idle time. `reason=defer` starts the allowance and `decision=startup_defer` marks each deferred decision. `usable` excludes any video still owed to the initial head start. `recovered` means the reserve and shortfall both met the recovery criteria. `reserve_ready` means the feed built five seconds of usable reserve. `reason=adaptive` records extension entry. `improving` indicates recent catch-up. `reserve_draining` ends protection when the reserve is being consumed and `no_catchup` ends an extension or declines to start it. The worker logs each poll during startup, including holds and cancellations. `media_rate`, `adaptive_cap`, `idle_limit` and `min_rate` show the measured speed and settings. `adaptive_elapsed`, `media_slow`, `window_elapsed`, `recovery_elapsed`, `buffering`, `no_video_output` and `output_idle` explain exits. Look for a subsequent `decision=switch` to confirm a cutover request.
- Compare `media_in` (incoming program clock advance) with `elapsed` (wall time). Both cover the period since the last sample line. The clock can be unavailable during startup and source changes.
- Compare `reserve`, `budget`, `loss` and `threshold`. The deficit resets on a new connection. `candidate` needs another observation before `switch`. `hold` can include a local guard or an unsuccessful status check.
- `usable video` records a compatible start and measured recovery time. `provisional stream` marks the start of the delivery check. Only `promoted stream` confirms the new saved order.
- `input_wait` counts time the release thread waited for data. `pending_bytes` counts input since the last reserve estimate, `processing` flags a read still being handed off, and `check_ms` measures elapsed time since sampling loss, including any API checks.
- `pipe_idle` measures time since the last successful write toward Dispatcharr. Gaps of at least one second log their duration when writes resume. These include bridge replacement and backpressure.
- When available, `dispatch`, `cushion_remaining`, `buffer_index` and `client_bytes` are Dispatcharr's state, estimated downstream cushion, published chunk index and aggregate bytes sent to current clients. A client change can reset the byte count. These measurements cannot establish what a player displayed.

## What happens on failure

The input command attaches to a single worker for that channel through a local Unix socket. Only the worker fetches media. It owns the reservoir and FFmpeg process. When a feed closes or a read fails, it releases the old response before asking Dispatcharr for an alternative. A silent feed can also trigger a switch when the watchdog conditions above are met. Filling the reservoir to its memory limit is intentional backpressure.

After the first output the fetcher keeps the last open video PES (packetized elementary stream unit) until it sees the next video start. A planned switch can finish this unit. On a broken connection the worker discards the unconfirmed tail. It can also trim a queued startup tail that has yet to reach the pacer. The guard releases data if starts disappear for a second of continued reads or the held tail exceeds 2 MiB. Already released bytes cannot be withdrawn. A PES boundary is a practical picture boundary for these feeds, although some encoders split pictures differently.

The backup probe already locates a video random access point. The worker now sends its program tables and video from that point, skips partial audio until the next audio start, and marks the continuity change for FFmpeg. It opens no additional connection and adds no startup wait. Look for `clean_boundary=1` or `unconfirmed_tail_bytes` on the outgoing source and `skipped_prefix_bytes` on the replacement.

The worker reads the ordered list through the channels API and requests a switch by stream ID through `/proxy/ts/change_stream/{uuid}`. Dispatcharr resolves credentials, checks profile capacity and replaces the input command. The worker checks the new command against the active channel, session, URL and stream ID. A fresh tune must never inherit buffered data from an earlier viewer.

The worker reads `/api/core/version/` at startup. Dispatcharr 0.33 and later publish all complete transport packets when changing sources, including a short final block. The input command passes the write end of its stdout pipe to the worker over the local socket. When Dispatcharr closes the old reader, the worker checks the bytes left in that pipe and replays the unread tail. On a URL change it replays the incomplete 188-byte packet from the start. On a same-URL reconnect it skips the prefix retained by Dispatcharr. Older versions cannot report that offset, so the worker ends the handoff and lets Dispatcharr retry. This uses Linux pipe accounting and requires no database access.

Dispatcharr also marks the first packet of each track after a source change. If that packet is full, the worker first sends a separate MPEG-TS adaptation-only packet on the same track. It carries the discontinuity flag and leaves the original video, audio and program data intact. A packet with an existing adaptation field can carry the flag itself.

The worker waits up to five seconds for the input command at startup or automatic failover and 1.5 seconds on a manual switch. Rejected or silent local connections do not restart that clock. The two-second limit for the opening message ends once the command connects successfully. If Dispatcharr temporarily stops reading, the worker pauses output and keeps checking for a disconnect or channel stop.

A backup must supply a video random-access point recognized by the TS parser and at least 0.4 seconds of moving PCR. Until then its first bytes are held back, up to 8 MiB. This is a transport-level check. It cannot prove the player can decode the feed or that it carries the intended program.

Usable bytes enter playback immediately. The promotion controls only affect saving the new source order. After changing a setting, save and run **Generate Stream Profile**. By default, qualification takes at least 30 seconds and four refills. A source sending six seconds of video every six seconds can qualify. A single large initial burst followed by a trickle cannot.

The worker subtracts elapsed time from incoming media time (PCR). The deficit measures how far that result has fallen below its best level in the observation window. A refill within two seconds of the peak keeps observation alive, and normal promotion requires a deficit of 500 ms or less. Packet reads within a second count together, with the best reading used for that refill. Four successively lower peaks hold promotion. A steady feed can count once per second. The worker also requires PCR to advance at least 95% as fast as real time and video timestamps at least 90%.

The worker also measures how much playable video remains after each refill. It uses the latest incoming PCR and the playback position, excluding rejected content and video already promised for startup. The initial fill can precede paced playback, so the trend starts with the first distinct refill. The worker keeps the highest reserve in each refill group. Sampling peaks avoids treating the normal drain between six-second batches as a problem.

A straight line fitted to those peaks over the observation window estimates how fast the reserve is shrinking. At least two measured peaks and a current measurement are required. The default allows up to 300 ms of estimated loss per 30 seconds, even when you change the observation window. For example, with a 400 ms delivery deficit and an estimated loss of 450 ms per 30 seconds, playback continues and the backup stays provisional. The worker checks again as new peaks arrive. This is an estimate from a rolling window. Short observations and irregular bursts can make it noisy.

If both clocks keep advancing but delivery goes more than eight seconds without a qualifying refill, the worker checks the usable reserve. It preserves observation with at least ten seconds in reserve, the required refill count and at least two recent reserve peaks. It keeps the original high-water mark, observation time and decline history. A late refill earns no extra credit. The backup still needs to catch up, pass the deficit and reserve trend checks and meet all other conditions before saving.

Look for `reserve-protected` when the worker keeps a late source provisional and `refill-recovered` when the next refill qualifies. A late source without enough reserve or history restarts observation with `recovery-gap`. Failure of either clock to advance for longer than the gap gives `media-gap`, even with a full buffer. Logs include reserve, floor, time since joint clock progress and time since the last refill. Continuity errors, sync loss, PCR anomalies and video clock drift still restart observation. A failed provisional source joins the failed list. The worker verifies the picture and configured height, then checks the active session, viewer and unchanged order before writing.

### Two stable refills

A temporary early burst can leave a healthy backup more than 500 ms behind its best delivery for several minutes. Normal promotion remains available on every refill. To allow a larger deficit, the worker requires **two qualifying refills 30 to 60 seconds apart**, both after the configured observation period. Each must satisfy all of the following conditions.

- Delivery is within 1,500 ms of its best level over the observation period and within 250 ms of its best level over the last 60 seconds. The recent peak includes every read, including partial bursts.
- At least 15 seconds of usable video remain. The last 60 seconds of input samples must include no missing reserve measurement and no reserve below 10 seconds. The whole recent window must have elapsed.
- The estimated loss of usable reserve is at most 10 ms per 30 seconds across the observation period. The normal trend limit also applies.
- The usual transport, video, refill count, consecutive decline, resolution and content checks pass. A fault that resets observation clears the pair. A content veto on a qualifying stable refill clears the pending evidence.

For a 300-second observation, the earliest such decision is 330 seconds. Until then the backup can qualify normally at 500 ms. A recent window shorter than the observation period makes it possible to ignore an early spike when checking recent delivery. The plugin's stock observation is 30 seconds. With a recent window as long as or longer than the observation, the 250 ms check generally precludes the exception.

Only saved priority is affected. Playback, startup and switching continue during observation. Set **Stable reserve deficit limit** to zero to disable the exception. The worker caps it at the refill tolerance. The minimum time between refills must not exceed the maximum. Save changes and run **Generate Stream Profile**.

The provisional stream log lists the configured limits. Look for `reason=stable-first` and `stable-wait` while evidence accumulates. `stable-expired` means no prior refill is still within the allowed interval. `stable-history`, `stable-reserve`, `stable-floor`, `stable-recent`, `stable-trend` and `stable-content` explain specific holds. The delivery-ready reason is `stable-refills` for this path or `caught-up` for normal delivery. The worker still verifies the active viewer and source order before saving. Only `promoted stream` confirms a saved priority change.

Look for `promotion held`, `promotion reset` and `promotion delivery-ready` in the worker log. These include the stream ID, reason, elapsed observation time, refill count, gap, deficit and consecutive declines. For a trend hold, look for `reason=reserve-trend`, the number of measured peaks (`reserve_peaks`), the estimated loss (`reserve_drop_ms_30s`) and the configured limit (`trend_limit_ms`). A growing reserve reports zero loss. `reserve-history` means a measurement or a second peak is missing. A hold during a normal gap can clear as more packets arrive. A reset starts a new observation period. `holding promotion` gives the content or height reason if delivery passes but the media check fails.

If the same tune is buffering or a local API request fails temporarily, `promotion deferred` gives the reason and minimum delay until the next attempt. The worker waits 5, 10, 20 and then 30 seconds between attempts. It keeps monitoring delivery and content throughout. A new attempt requires a healthy packet, an active viewer on the same source and session, and the original source order. A manual change cancels the pending update. After a lost reply the worker checks whether the requested order is already in place before writing. `promoted stream` records a successful write and `priorities verified` records an order already in place.

When `RESV_REPLAY_SKIP=1`, a manual or automatic change of stream ID starts a new clock. The worker keeps the start of the replacement even if its timestamps overlap the old feed. A later reconnect to that same stream can skip video already received from it.

| Initial order | Event | Saved order |
| --- | --- | --- |
| A, B, C | A fails, B passes the sustained delivery check | B, C, A |
| A, B, C | A fails, B starts but stalls during the check, C passes | C, A, B |
| A, B, C | A fails, B supplies no usable video, C works | C, A, B |
| A, B, C | A fails, B has no capacity, C works | C, B, A |
| A, B, C | No replacement works, or a manual switch occurs | Unchanged |
| A only | Feed fails | Retry A |

After a successful automatic switch, the worker places the verified replacement first. Other unfailed sources retain their relative order. Failed sources move to the back in the order tried. The worker checks for edits and a current viewer before writing. Dispatcharr's own retry and shutdown behavior still applies when the reservoir runs out.

### Log-only reserve trend

A feed losing 40 ms every 30 seconds can still be within 500 ms of its best delivery after five minutes. The worker compares the existing decision with a stricter rule on both promotion paths. The result appears in `delaybuf.log` as `promotion shadow`. The comparison cannot change playback, switch feeds, delay a priority write or request another one.

The worker ignores the first second of startup and takes the highest usable reserve in each one-second group of input reads, including weak refills. It excludes the unfinished group and keeps up to ten minutes by default. It uses whatever history is available when the backup qualifies. There is no extra observation deadline. A reset discards old peaks.

- `would=hold reason=history` means fewer than three completed peaks were available.
- `would=hold reason=refill-trend` means the existing estimate at qualifying refills exceeded the comparison maximum.
- `would=hold reason=input-trend` means the estimate across all completed peaks exceeded the allowance for burst variation.
- `would=wait` identifies a delivery check still blocking the comparison after a hypothetical hold. For example, a recovered reserve can still be too far behind a recent delivery peak.
- `would=promote` means the extra checks passed. Only `promoted stream` confirms an actual priority change.

`loss_ms_30s` gives the estimated loss in milliseconds per 30 seconds. Negative values mean the reserve grew. The allowance (`limit_ms`) is the slope's estimated standard error (`error_ms`) times the multiplier, bounded by the configured minimum and maximum. This is an empirical allowance for noisy bursts. The existing limits, including the stricter rule for two stable refills, still apply independently.

If the current decision completes while the comparison would hold, the worker continues observing that response. A later `would=promote` reports the elapsed time from the first eligible reading in `extra_wait`. Repeated decisions on the same path are logged at most once every 30 seconds. Another response starts with fresh evidence. If the feed closes first, the log cannot tell how long recovery would have taken.

#### When a bursty feed catches up

A stream can refill higher during its weaker bursts while its strongest refills still suggest a decline. The worker logs `would=promote reason=reserve-rebuilt` when it can confirm recovery. This exception applies only to the comparison's refill limit. The longer trend across all completed peaks must still pass.

- The first eligible reading and a later one must both qualify on the normal delivery path, at least 30 seconds apart by default. Each needs five minutes of peak history and at least four completed peaks in every minute. A reset invalidates the first reading.
- Both readings require the configured stable reserve (15 seconds by default). In the minute before each reading, the reserve must always be known and stay at or above the configured floor (10 seconds by default).
- At the later reading, delivery must be fully caught up with zero deficit. The reserve must equal or exceed `first_reserve` and the five-minute trend must be flat or growing (`loss_5m_ms_30s` at or below zero).
- The worker averages completed peaks in each minute, then compares the latest two minutes with the preceding two. The average improvement (`gain_ms`) must reach 250 ms by default. Neither minute can be lower than its counterpart two minutes earlier (`weaker_gain_ms` at or above zero).

A log entry with `recovery=first` records the starting point. `recovery=coverage` means at least one minute lacked enough peaks. A history setting below 300 seconds prevents this exception. The comparison still reports ordinary trend results when enabled.

## Limits and validation

- Switching leaves a brief gap between provider connections. A remote provider may still count a closed session for longer.
- Run the input command directly with Dispatcharr's stdout pipe. A further wrapper that consumes or buffers that pipe would invalidate the unread-byte measurement. The worker stops the handoff if it cannot verify the pipe or the remaining length. Older Dispatcharr versions use the original fixed 255,868-byte block calculation and reject incompatible reported block sizes.
- The API has no atomic operation combining switch, session check and reorder. A stop or edit that races a request already in flight can still win or be overwritten. In an isolated simultaneous stop/switch test, Dispatcharr briefly reinitialized a stopped channel and its slot count went negative. The local guard enforces the configured limit independently of that count. It never edits Dispatcharr's Redis accounting.
- A buffer target is not guaranteed available playback. A long outage, short initial burst, different encoding, program delay or missing keyframe can still cause a pause or a visible transition. The worker writes diagnostics to the log file. With `RESV_STREAM_INFO=1` it sends the initial FFmpeg input description only to commands for the original source before a switch. With `RESV_FFMPEG_STATS=1` it forwards progress lines. Both options default to off. The worker can drop diagnostics if the reader falls behind.
- Run `pytest tests/unit/test_failover.py tests/unit/test_bridge.py tests/unit/test_profile_guard.py tests/unit/test_plugin.py` for policy, local connection and slot tests. After building the synthetic fixtures, run `pytest tests/e2e/test_failover.py` for process replacement with both API behaviours. Isolated testing on Dispatcharr 0.35.1 used Advanced Stream Analysis, numbered H.264/AAC feeds and a single one-stream login. Earlier tests also exercised two separate one-stream profiles. No live subscription, Jellyfin or TiviMate was involved.
