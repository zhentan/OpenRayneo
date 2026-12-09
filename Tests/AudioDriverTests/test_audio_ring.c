// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

#include "../../Drivers/OpenRayneoAudio/OpenRayneoAudioRing.h"

#include <assert.h>
#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>

static _Atomic uint64_t gTestRing[kOpenRayneoRingFrames];

static float expectedSampleForFrame(int64_t frame) {
    int32_t mod = (int32_t)(frame % 997);
    return (float)(mod - 498) / 512.0f;
}

static void testEmptyAndNegativeFrames(void) {
    openRayneoRingClear(gTestRing);
    assert(openRayneoRingReadFrame(gTestRing, -1024) == 0.0f);
    assert(openRayneoRingReadFrame(gTestRing, -1) == 0.0f);
    for (int64_t f = 0; f < kOpenRayneoRingFrames * 2; f += 257) {
        assert(openRayneoRingReadFrame(gTestRing, f) == 0.0f);
    }
    openRayneoRingWriteFrame(gTestRing, -5, 0.75f);
    assert(openRayneoRingReadFrame(gTestRing, -5) == 0.0f);
}

static void testWraparoundAndStaleSilence(void) {
    openRayneoRingClear(gTestRing);

    // Write first full ring [0, 65536).
    for (int64_t f = 0; f < kOpenRayneoRingFrames; f++) {
        openRayneoRingWriteFrame(gTestRing, f, expectedSampleForFrame(f));
    }
    for (int64_t f = 0; f < kOpenRayneoRingFrames; f++) {
        assert(openRayneoRingReadFrame(gTestRing, f) == expectedSampleForFrame(f));
        // Next generation [65536, 131072) has NOT been written yet -> must return silence 0.0f!
        assert(openRayneoRingReadFrame(gTestRing, f + kOpenRayneoRingFrames) == 0.0f);
    }

    // Overwrite half of generation 1 [65536, 98304).
    for (int64_t f = kOpenRayneoRingFrames; f < kOpenRayneoRingFrames + 32768; f++) {
        openRayneoRingWriteFrame(gTestRing, f, expectedSampleForFrame(f));
    }
    for (int64_t f = 0; f < 32768; f++) {
        // Generation 0 slot was overwritten by generation 1 -> old frame reads 0.0f, new frame reads exact value.
        assert(openRayneoRingReadFrame(gTestRing, f) == 0.0f);
        assert(openRayneoRingReadFrame(gTestRing, f + kOpenRayneoRingFrames) == expectedSampleForFrame(f + kOpenRayneoRingFrames));
    }
    for (int64_t f = 32768; f < kOpenRayneoRingFrames; f++) {
        // Second half still holds generation 0; generation 1 is still unwritten -> silence!
        assert(openRayneoRingReadFrame(gTestRing, f) == expectedSampleForFrame(f));
        assert(openRayneoRingReadFrame(gTestRing, f + kOpenRayneoRingFrames) == 0.0f);
    }

    // Clearing immediately silences all frames.
    openRayneoRingClear(gTestRing);
    assert(openRayneoRingReadFrame(gTestRing, kOpenRayneoRingFrames) == 0.0f);
    assert(openRayneoRingReadFrame(gTestRing, 40000) == 0.0f);
}

static void verifyTimebaseInvariants(OpenRayneoTimebase tb, uint64_t ticksPerSecond) {
    const uint64_t epoch = 1000000ULL;

    // 72 hours exact frame count = 72 * 3600 * 48000 = 12,441,600,000 frames.
    uint64_t seventyTwoHoursTicks = 72ULL * 3600ULL * ticksPerSecond;
    uint64_t frames = openRayneoTicksToFrames(seventyTwoHoursTicks, tb);
    assert(frames == 72ULL * 3600ULL * 48000ULL);
    uint64_t backTicks = openRayneoFramesToTicks(frames, tb);
    assert(backTicks == seventyTwoHoursTicks);

    // Sink starts at t = 0.25s; Input starts over 1 hour later at t = 3723.6s.
    uint64_t sinkStart = epoch + ticksPerSecond / 4ULL;
    uint64_t inputStart = epoch + 3723ULL * ticksPerSecond + (ticksPerSecond * 3ULL) / 5ULL;
    uint64_t sinkBase = openRayneoAlignBaseFrame(epoch, sinkStart, tb);
    uint64_t inputBase = openRayneoAlignBaseFrame(epoch, inputStart, tb);
    assert(sinkBase % kOpenRayneoClockPeriod == 0ULL);
    assert(inputBase % kOpenRayneoClockPeriod == 0ULL);
    assert(inputBase > sinkBase);

    // Probe 500 timestamps after both devices are running:
    // Both must produce the EXACT same hostTicks boundary AND global frame!
    for (uint64_t step = 0; step < 500; step++) {
        uint64_t now = inputStart + step * (ticksPerSecond / 37ULL) + step * 13ULL;
        double sinkSample = 0.0;
        uint64_t sinkHost = 0ULL;
        double inputSample = 0.0;
        uint64_t inputHost = 0ULL;
        openRayneoComputeZeroTimestamp(epoch, now, sinkBase, tb, &sinkSample, &sinkHost);
        openRayneoComputeZeroTimestamp(epoch, now, inputBase, tb, &inputSample, &inputHost);

        // Zero-timestamp host ticks must match identically and never lie in the future.
        assert(sinkHost == inputHost);
        assert(sinkHost <= now);

        uint64_t sinkGlobalBoundary = sinkBase + (uint64_t)openRayneoRoundSampleTime(sinkSample);
        uint64_t inputGlobalBoundary = inputBase + (uint64_t)openRayneoRoundSampleTime(inputSample);
        assert(sinkGlobalBoundary == inputGlobalBoundary);

        uint64_t nextBoundaryHost = epoch + openRayneoFramesToTicks(sinkGlobalBoundary + kOpenRayneoClockPeriod, tb);
        assert(now < nextBoundaryHost);
    }
}

typedef struct {
    _Atomic int64_t latestFrame;
    _Atomic bool done;
} StressState;

static void *writerThreadMain(void *arg) {
    StressState *state = (StressState *)arg;
    for (int64_t f = 0; f < 400000; f++) {
        openRayneoRingWriteFrame(gTestRing, f, expectedSampleForFrame(f));
        if ((f & 63) == 0) {
            atomic_store_explicit(&state->latestFrame, f, memory_order_release);
        }
    }
    atomic_store_explicit(&state->done, true, memory_order_release);
    return NULL;
}

static void *readerThreadMain(void *arg) {
    StressState *state = (StressState *)arg;
    while (!atomic_load_explicit(&state->done, memory_order_acquire)) {
        int64_t head = atomic_load_explicit(&state->latestFrame, memory_order_acquire);
        int64_t target = head - kOpenRayneoLoopbackFrames;
        if (target >= 0) {
            float value = openRayneoRingReadFrame(gTestRing, target);
            assert(isfinite(value));
            // Either exact match or 0.0f if writer lapped the full 65536-frame ring while reader was preempted.
            assert(value == 0.0f || value == expectedSampleForFrame(target));
        }
    }
    return NULL;
}

static void testConcurrentReadWrite(void) {
    openRayneoRingClear(gTestRing);
    StressState state;
    atomic_init(&state.latestFrame, 0);
    atomic_init(&state.done, false);

    pthread_t writer;
    pthread_t readers[2];
    assert(pthread_create(&writer, NULL, writerThreadMain, &state) == 0);
    for (int i = 0; i < 2; i++) {
        assert(pthread_create(&readers[i], NULL, readerThreadMain, &state) == 0);
    }
    assert(pthread_join(writer, NULL) == 0);
    for (int i = 0; i < 2; i++) {
        assert(pthread_join(readers[i], NULL) == 0);
    }
}

static void testCounterStartStopTransitions(void) {
    OpenRayneoClientCounter c;
    openrayneo_counter_init(&c, 50ULL);
    assert(c.driverEpoch == 50ULL);
    assert(c.runningClients == 0ULL && c.zeroCrossings == 0ULL && c.stateSeq == 0ULL && c.intervalStartTicks == 0ULL);

    // 0 -> 1 stamps intervalStartTicks
    openrayneo_counter_start_io(&c, 95ULL);
    assert(c.runningClients == 1ULL && c.zeroCrossings == 0ULL && c.intervalStartTicks == 95ULL && c.stateSeq == 1ULL);

    // 1 -> 2 preserves intervalStartTicks
    openrayneo_counter_start_io(&c, 102ULL);
    assert(c.runningClients == 2ULL && c.zeroCrossings == 0ULL && c.intervalStartTicks == 95ULL && c.stateSeq == 2ULL);

    // 2 -> 1 does NOT increment zeroCrossings
    openrayneo_counter_stop_io(&c);
    assert(c.runningClients == 1ULL && c.zeroCrossings == 0ULL && c.stateSeq == 3ULL);

    // 1 -> 0 increments zeroCrossings
    openrayneo_counter_stop_io(&c);
    assert(c.runningClients == 0ULL && c.zeroCrossings == 1ULL && c.stateSeq == 4ULL);

    // Unmatched 0 -> 0 stop does NOT increment zeroCrossings, still increments stateSeq
    openrayneo_counter_stop_io(&c);
    assert(c.runningClients == 0ULL && c.zeroCrossings == 1ULL && c.stateSeq == 5ULL);

    // Next 0 -> 1 stamps fresh intervalStartTicks
    openrayneo_counter_start_io(&c, 110ULL);
    assert(c.runningClients == 1ULL && c.zeroCrossings == 1ULL && c.intervalStartTicks == 110ULL && c.stateSeq == 6ULL);
}

static void testV4DismissalIntervalAndRestartCases(void) {
    bool suppress = false;
    uint64_t supEpoch = 0ULL;
    uint64_t supZC = 0ULL;

    // Interval started at t=95 <= dismissal t=100 -> suppressed bound to (epoch=50, zc=2)
    OpenRayneoClientCounter beforeDismiss = {
        .runningClients = 1ULL, .zeroCrossings = 2ULL,
        .driverEpoch = 50ULL, .intervalStartTicks = 95ULL, .stateSeq = 7ULL
    };
    assert(openrayneo_counter_settle_pending_v4(beforeDismiss, 100ULL, &suppress, &supEpoch, &supZC));
    assert(suppress && supEpoch == 50ULL && supZC == 2ULL);
    assert(openrayneo_counter_is_suppressed(1ULL, 50ULL, 2ULL, true, supEpoch, supZC));
    // Clears on runningClients == 0, higher zeroCrossings, or different driverEpoch
    assert(!openrayneo_counter_is_suppressed(0ULL, 50ULL, 2ULL, true, supEpoch, supZC));
    assert(!openrayneo_counter_is_suppressed(1ULL, 50ULL, 3ULL, true, supEpoch, supZC));
    assert(!openrayneo_counter_is_suppressed(1ULL, 200ULL, 0ULL, true, supEpoch, supZC));

    // Interval started at t=110 > dismissal t=100 -> NOT suppressed (eligible immediately)
    OpenRayneoClientCounter afterDismiss = {
        .runningClients = 1ULL, .zeroCrossings = 3ULL,
        .driverEpoch = 50ULL, .intervalStartTicks = 110ULL, .stateSeq = 9ULL
    };
    assert(!openrayneo_counter_settle_pending_v4(afterDismiss, 100ULL, &suppress, &supEpoch, &supZC));
    assert(!suppress);

    // coreaudiod restart BEFORE dismissal (epoch=80 <= 100), interval started at t=95 <= 100 -> suppressed
    OpenRayneoClientCounter restartBeforePre = {
        .runningClients = 1ULL, .zeroCrossings = 0ULL,
        .driverEpoch = 80ULL, .intervalStartTicks = 95ULL, .stateSeq = 1ULL
    };
    assert(openrayneo_counter_settle_pending_v4(restartBeforePre, 100ULL, &suppress, &supEpoch, &supZC));
    assert(suppress && supEpoch == 80ULL && supZC == 0ULL);

    // coreaudiod restart BEFORE dismissal (epoch=80 <= 100), interval started at t=110 > 100 -> NOT suppressed
    OpenRayneoClientCounter restartBeforePost = {
        .runningClients = 1ULL, .zeroCrossings = 0ULL,
        .driverEpoch = 80ULL, .intervalStartTicks = 110ULL, .stateSeq = 1ULL
    };
    assert(!openrayneo_counter_settle_pending_v4(restartBeforePost, 100ULL, &suppress, &supEpoch, &supZC));
    assert(!suppress);

    // coreaudiod restart AFTER dismissal (epoch=105 > 100) -> NOT suppressed even if active
    OpenRayneoClientCounter restartAfter = {
        .runningClients = 1ULL, .zeroCrossings = 0ULL,
        .driverEpoch = 105ULL, .intervalStartTicks = 106ULL, .stateSeq = 1ULL
    };
    assert(!openrayneo_counter_settle_pending_v4(restartAfter, 100ULL, &suppress, &supEpoch, &supZC));
    assert(!suppress);
}

static void testV4MonotonicMergeOrdering(void) {
    OpenRayneoClientCounter e2 = {
        .runningClients = 1ULL, .zeroCrossings = 0ULL,
        .driverEpoch = 200ULL, .intervalStartTicks = 210ULL, .stateSeq = 2ULL
    };
    // Out-of-order E1 arriving AFTER E2 must be rejected even with higher stateSeq
    OpenRayneoClientCounter e1 = {
        .runningClients = 0ULL, .zeroCrossings = 50ULL,
        .driverEpoch = 100ULL, .intervalStartTicks = 95ULL, .stateSeq = 999ULL
    };
    assert(!openrayneo_counter_merge_is_newer(1ULL, 1ULL, true, e2, e1));

    // Same epoch, older stateSeq must be rejected
    OpenRayneoClientCounter e2OldSeq = e2;
    e2OldSeq.stateSeq = 1ULL;
    assert(!openrayneo_counter_merge_is_newer(1ULL, 1ULL, true, e2, e2OldSeq));

    // Same epoch, equal or newer stateSeq accepted
    assert(openrayneo_counter_merge_is_newer(1ULL, 1ULL, true, e2, e2));
    OpenRayneoClientCounter e2Next = e2;
    e2Next.stateSeq = 3ULL;
    assert(openrayneo_counter_merge_is_newer(1ULL, 1ULL, true, e2, e2Next));

    // Higher epoch accepted even if stateSeq reset to 0
    OpenRayneoClientCounter e3 = {
        .runningClients = 0ULL, .zeroCrossings = 0ULL,
        .driverEpoch = 300ULL, .intervalStartTicks = 0ULL, .stateSeq = 0ULL
    };
    assert(openrayneo_counter_merge_is_newer(1ULL, 1ULL, true, e2, e3));

    // Mismatched bindingGen rejected
    assert(!openrayneo_counter_merge_is_newer(2ULL, 1ULL, true, e2, e3));
    assert(!openrayneo_counter_merge_is_newer(2ULL, 1ULL, false, e2, e3));
}

static void testLegacyV3ReadStartTicksAndDelayedReaders(void) {
    // Scenario 1: pre-stop t=90 zero arriving at t=106 AFTER t=105 v0.3.0 settlement dropped by readStartTicks
    OpenRayneoLegacyState st;
    memset(&st, 0, sizeof(st));
    st.bindingGen = 1ULL;
    st.epoch = 1ULL;

    // Initial active read at t=80
    assert(openrayneo_legacy_apply_sample(&st, 1ULL, 80ULL, true, false, 0ULL));
    assert(st.runningClients == 1ULL && st.zeroCrossings == 0ULL);

    // Dismissal at t=100 installs pending dismissal
    st.hasPendingDismissal = true;
    st.pendingDismissalID = 42ULL;
    st.pendingDismissalTicks = 100ULL;

    // Non-settling listener read at t=101 must NOT clear pendingDismissal
    assert(openrayneo_legacy_apply_sample(&st, 1ULL, 101ULL, true, false, 0ULL));
    assert(st.hasPendingDismissal);

    // Settling read at t=105 observes running=true -> settles and suppresses
    assert(openrayneo_legacy_apply_sample(&st, 1ULL, 105ULL, true, true, 42ULL));
    assert(!st.hasPendingDismissal);
    assert(st.hasSuppression && st.suppressedEpoch == 1ULL && st.suppressedZeroCrossings == 0ULL);
    assert(st.lastAppliedReadStartTicks == 105ULL);

    // Delayed pre-stop read started at t=90 (observing zero) arrives at t=106 -> MUST be dropped!
    assert(!openrayneo_legacy_apply_sample(&st, 1ULL, 90ULL, false, false, 0ULL));
    assert(st.runningClients == 1ULL && st.zeroCrossings == 0ULL && st.hasSuppression);

    // Scenario 2: delayed pre-stop reader (running=true, t=90) arriving after HTTP stop settles running=false at t=105
    OpenRayneoLegacyState st2;
    memset(&st2, 0, sizeof(st2));
    st2.bindingGen = 3ULL;
    st2.epoch = 3ULL;
    assert(openrayneo_legacy_apply_sample(&st2, 3ULL, 80ULL, true, false, 0ULL));
    st2.hasPendingDismissal = true;
    st2.pendingDismissalID = 77ULL;
    st2.pendingDismissalTicks = 100ULL;
    assert(openrayneo_legacy_apply_sample(&st2, 3ULL, 105ULL, false, true, 77ULL));
    assert(!st2.hasPendingDismissal && !st2.hasSuppression && st2.runningClients == 0ULL && st2.zeroCrossings == 1ULL);
    // Delayed pre-stop reader started at t=90 observing running=true arrives later -> dropped, no false auto-start!
    assert(!openrayneo_legacy_apply_sample(&st2, 3ULL, 90ULL, true, false, 0ULL));
    assert(st2.runningClients == 0ULL);
}

static void testWatchdogRebindAcrossV4ToV3(void) {
    OpenRayneoDemandMonitorState m;
    memset(&m, 0, sizeof(m));
    m.bindingGen = 1ULL;
    m.isV4 = true;

    // Active v0.4 snapshot at t=95
    OpenRayneoClientCounter live = {
        .runningClients = 1ULL, .zeroCrossings = 0ULL,
        .driverEpoch = 50ULL, .intervalStartTicks = 95ULL, .stateSeq = 1ULL
    };
    assert(openrayneo_monitor_apply_v4(&m, 1ULL, live, false, 0ULL));

    // Dismissal at t=100 installs pending dismissal id=9
    openrayneo_monitor_install_pending(&m, 9ULL, 100ULL);
    assert(m.hasPendingDismissal && m.pendingDismissalID == 9ULL);

    // Stale watchdog for wrong pending ID or bindingGen is ignored
    assert(!openrayneo_monitor_watchdog_rebind(&m, 8ULL, 1ULL, false));
    assert(!openrayneo_monitor_watchdog_rebind(&m, 9ULL, 2ULL, false));

    // Hung v0.4 getter triggers 3s watchdog -> rebind onto bindingGen=2 in v0.3 legacy mode, preserving pending id=9
    assert(openrayneo_monitor_watchdog_rebind(&m, 9ULL, 1ULL, false));
    assert(m.bindingGen == 2ULL && !m.isV4 && m.hasPendingDismissal && m.pendingDismissalID == 9ULL);
    assert(m.consecutiveHungRetries == 1u && !m.degraded);

    // Late unblocked v0.4 read from old bindingGen=1 is rejected
    assert(!openrayneo_monitor_apply_v4(&m, 1ULL, live, true, 9ULL));
    assert(m.hasPendingDismissal);

    // Reissued settling read on bindingGen=2 (v0.3) settles pending id=9 cleanly and resets hung retry counter
    assert(openrayneo_monitor_apply_legacy(&m, 2ULL, 4000ULL, true, true, 9ULL));
    assert(!m.hasPendingDismissal && m.hasSuppression && m.consecutiveHungRetries == 0u);

    // Hung retry cap: max 4 consecutive hung rebinds before degraded
    openrayneo_monitor_install_pending(&m, 10ULL, 5000ULL);
    for (uint32_t i = 0; i < (uint32_t)kOpenRayneoMaxHungRebindRetries; i++) {
        assert(openrayneo_monitor_watchdog_rebind(&m, 10ULL, m.bindingGen, false));
    }
    assert(!m.degraded && m.consecutiveHungRetries == (uint32_t)kOpenRayneoMaxHungRebindRetries);
    assert(!openrayneo_monitor_watchdog_rebind(&m, 10ULL, m.bindingGen, false));
    assert(m.degraded);
}

int main(void) {
    assert(openRayneoRoundSampleTime(0.0) == 0);
    assert(openRayneoRoundSampleTime(511.999999999) == 512);
    assert(openRayneoRoundSampleTime(1024.0000001) == 1024);

    testEmptyAndNegativeFrames();
    testWraparoundAndStaleSilence();

    // Apple Silicon Mach timebase: 24 MHz counter -> 125 / 3 ns per tick.
    OpenRayneoTimebase appleSilicon = { .numer = 125u, .denom = 3u, .sampleRate = 48000u };
    verifyTimebaseInvariants(appleSilicon, 24000000ULL);

    // Intel Mach timebase: 1 GHz nanoseconds -> 1 / 1 ns per tick.
    OpenRayneoTimebase intel = { .numer = 1u, .denom = 1u, .sampleRate = 48000u };
    verifyTimebaseInvariants(intel, 1000000000ULL);

    testConcurrentReadWrite();
    testCounterStartStopTransitions();
    testV4DismissalIntervalAndRestartCases();
    testV4MonotonicMergeOrdering();
    testLegacyV3ReadStartTicksAndDelayedReaders();
    testWatchdogRebindAcrossV4ToV3();
    printf("All OpenRayneoAudioRing tests passed.\n");
    return 0;
}
