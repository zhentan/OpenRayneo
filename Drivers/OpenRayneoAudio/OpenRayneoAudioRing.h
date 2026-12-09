// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

#ifndef OPENRAYNEO_AUDIO_RING_H
#define OPENRAYNEO_AUDIO_RING_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

enum {
    kOpenRayneoRingFrames = 65536,
    kOpenRayneoClockPeriod = 16384,
    kOpenRayneoLoopbackFrames = 1024,
    kOpenRayneoSampleRate = 48000
};

__extension__ typedef unsigned __int128 openrayneo_u128;

typedef struct {
    uint32_t numer;
    uint32_t denom;
    uint32_t sampleRate;
} OpenRayneoTimebase;

static inline void openRayneoRingClear(_Atomic uint64_t *slots) {
    for (uint32_t i = 0; i < kOpenRayneoRingFrames; i++) {
        atomic_store_explicit(&slots[i], 0ULL, memory_order_relaxed);
    }
    atomic_thread_fence(memory_order_release);
}

static inline uint32_t openRayneoRingFrameTag(int64_t globalFrame) {
    if (globalFrame < 0) {
        return 0u;
    }
    uint32_t tag = (uint32_t)((uint64_t)globalFrame >> 16) + 1u;
    return tag == 0u ? 1u : tag;
}

static inline void openRayneoRingWriteFrame(_Atomic uint64_t *slots, int64_t globalFrame, float sample) {
    if (globalFrame < 0) {
        return;
    }
    uint32_t index = (uint32_t)((uint64_t)globalFrame & (kOpenRayneoRingFrames - 1u));
    uint32_t tag = openRayneoRingFrameTag(globalFrame);
    uint32_t bits = 0u;
    memcpy(&bits, &sample, sizeof(bits));
    uint64_t packed = ((uint64_t)tag << 32) | (uint64_t)bits;
    atomic_store_explicit(&slots[index], packed, memory_order_release);
}

static inline float openRayneoRingReadFrame(_Atomic uint64_t *slots, int64_t globalFrame) {
    if (globalFrame < 0) {
        return 0.0f;
    }
    uint32_t index = (uint32_t)((uint64_t)globalFrame & (kOpenRayneoRingFrames - 1u));
    uint32_t expectedTag = openRayneoRingFrameTag(globalFrame);
    uint64_t packed = atomic_load_explicit(&slots[index], memory_order_acquire);
    if ((uint32_t)(packed >> 32) != expectedTag) {
        return 0.0f;
    }
    uint32_t bits = (uint32_t)(packed & 0xFFFFFFFFu);
    float sample = 0.0f;
    memcpy(&sample, &bits, sizeof(sample));
    return sample;
}

static inline int64_t openRayneoRoundSampleTime(double sampleTime) {
    return sampleTime >= 0.0 ? (int64_t)(sampleTime + 0.5) : (int64_t)(sampleTime - 0.5);
}

static inline uint64_t openRayneoTicksToFrames(uint64_t elapsedTicks, OpenRayneoTimebase tb) {
    if (tb.numer == 0u || tb.denom == 0u || tb.sampleRate == 0u) {
        return 0ULL;
    }
    openrayneo_u128 numerator = (openrayneo_u128)elapsedTicks * (openrayneo_u128)tb.numer * (openrayneo_u128)tb.sampleRate;
    openrayneo_u128 denominator = (openrayneo_u128)tb.denom * (openrayneo_u128)1000000000ULL;
    return (uint64_t)(numerator / denominator);
}

static inline uint64_t openRayneoFramesToTicks(uint64_t frames, OpenRayneoTimebase tb) {
    if (tb.numer == 0u || tb.denom == 0u || tb.sampleRate == 0u || frames == 0ULL) {
        return 0ULL;
    }
    openrayneo_u128 numerator = (openrayneo_u128)frames * (openrayneo_u128)tb.denom * (openrayneo_u128)1000000000ULL;
    openrayneo_u128 denominator = (openrayneo_u128)tb.numer * (openrayneo_u128)tb.sampleRate;
    return (uint64_t)((numerator + denominator - 1u) / denominator);
}

static inline uint64_t openRayneoAlignBaseFrame(uint64_t epochTicks, uint64_t nowTicks, OpenRayneoTimebase tb) {
    uint64_t elapsed = nowTicks >= epochTicks ? (nowTicks - epochTicks) : 0ULL;
    uint64_t nowFrames = openRayneoTicksToFrames(elapsed, tb);
    return (nowFrames / (uint64_t)kOpenRayneoClockPeriod) * (uint64_t)kOpenRayneoClockPeriod;
}

static inline void openRayneoComputeZeroTimestamp(
    uint64_t epochTicks,
    uint64_t nowTicks,
    uint64_t baseFrame,
    OpenRayneoTimebase tb,
    double *outSampleTime,
    uint64_t *outHostTicks
) {
    uint64_t elapsed = nowTicks >= epochTicks ? (nowTicks - epochTicks) : 0ULL;
    uint64_t nowFrames = openRayneoTicksToFrames(elapsed, tb);
    uint64_t periods = nowFrames >= baseFrame
        ? (nowFrames - baseFrame) / (uint64_t)kOpenRayneoClockPeriod
        : 0ULL;
    uint64_t boundaryFrame = baseFrame + periods * (uint64_t)kOpenRayneoClockPeriod;
    *outSampleTime = (double)(periods * (uint64_t)kOpenRayneoClockPeriod);
    *outHostTicks = epochTicks + openRayneoFramesToTicks(boundaryFrame, tb);
}

enum {
    kOpenRayneoMaxHungRebindRetries = 4
};

typedef struct {
    uint64_t runningClients;
    uint64_t zeroCrossings;
    uint64_t driverEpoch;
    uint64_t intervalStartTicks;
    uint64_t stateSeq;
} OpenRayneoClientCounter;

typedef struct {
    uint64_t bindingGen;
    uint64_t epoch;
    uint64_t lastAppliedReadStartTicks;
    uint64_t runningClients;
    uint64_t zeroCrossings;
    bool hasSuppression;
    uint64_t suppressedEpoch;
    uint64_t suppressedZeroCrossings;
    bool hasPendingDismissal;
    uint64_t pendingDismissalID;
    uint64_t pendingDismissalTicks;
} OpenRayneoLegacyState;

typedef struct {
    uint64_t bindingGen;
    bool isV4;
    bool hasV4Snapshot;
    OpenRayneoClientCounter v4;
    OpenRayneoLegacyState legacy;
    bool hasSuppression;
    uint64_t suppressedEpoch;
    uint64_t suppressedZeroCrossings;
    bool hasPendingDismissal;
    uint64_t pendingDismissalID;
    uint64_t pendingDismissalTicks;
    uint32_t consecutiveHungRetries;
    bool degraded;
} OpenRayneoDemandMonitorState;

static inline void openrayneo_counter_init(OpenRayneoClientCounter *c, uint64_t driverEpoch) {
    c->runningClients = 0ULL;
    c->zeroCrossings = 0ULL;
    c->driverEpoch = driverEpoch ? driverEpoch : 1ULL;
    c->intervalStartTicks = 0ULL;
    c->stateSeq = 0ULL;
}

static inline void openrayneo_counter_start_io(OpenRayneoClientCounter *c, uint64_t nowTicks) {
    if (c->runningClients == 0ULL) {
        c->intervalStartTicks = nowTicks;
    }
    c->runningClients += 1ULL;
    c->stateSeq += 1ULL;
}

static inline void openrayneo_counter_stop_io(OpenRayneoClientCounter *c) {
    if (c->runningClients > 0ULL) {
        c->runningClients -= 1ULL;
        if (c->runningClients == 0ULL) {
            c->zeroCrossings += 1ULL;
        }
    }
    c->stateSeq += 1ULL;
}

static inline bool openrayneo_counter_merge_is_newer(
    uint64_t currentBindingGen,
    uint64_t incomingBindingGen,
    bool hasCurrent,
    OpenRayneoClientCounter current,
    OpenRayneoClientCounter incoming
) {
    if (incomingBindingGen != currentBindingGen) {
        return false;
    }
    if (!hasCurrent) {
        return true;
    }
    if (incoming.driverEpoch > current.driverEpoch) {
        return true;
    }
    return incoming.driverEpoch == current.driverEpoch && incoming.stateSeq >= current.stateSeq;
}

static inline bool openrayneo_counter_is_suppressed(
    uint64_t runningClients,
    uint64_t epoch,
    uint64_t zeroCrossings,
    bool hasSuppression,
    uint64_t suppressedEpoch,
    uint64_t suppressedZeroCrossings
) {
    if (!hasSuppression) {
        return false;
    }
    if (runningClients == 0ULL || epoch != suppressedEpoch || zeroCrossings > suppressedZeroCrossings) {
        return false;
    }
    return true;
}

static inline bool openrayneo_counter_settle_pending_v4(
    OpenRayneoClientCounter live,
    uint64_t dismissalTicks,
    bool *outSuppress,
    uint64_t *outSuppressedEpoch,
    uint64_t *outSuppressedZeroCrossings
) {
    bool suppress = live.runningClients > 0ULL
        && live.driverEpoch <= dismissalTicks
        && live.intervalStartTicks <= dismissalTicks;
    if (outSuppress) {
        *outSuppress = suppress;
    }
    if (suppress) {
        if (outSuppressedEpoch) {
            *outSuppressedEpoch = live.driverEpoch;
        }
        if (outSuppressedZeroCrossings) {
            *outSuppressedZeroCrossings = live.zeroCrossings;
        }
    }
    return suppress;
}

static inline bool openrayneo_legacy_apply_sample(
    OpenRayneoLegacyState *state,
    uint64_t sampleBindingGen,
    uint64_t readStartTicks,
    bool isRunning,
    bool isSettling,
    uint64_t settlingID
) {
    if (!state || sampleBindingGen != state->bindingGen) {
        return false;
    }
    if (readStartTicks < state->lastAppliedReadStartTicks) {
        return false;
    }
    bool settlesCurrent = isSettling
        && state->hasPendingDismissal
        && state->pendingDismissalID == settlingID
        && readStartTicks >= state->pendingDismissalTicks;
    state->lastAppliedReadStartTicks = readStartTicks;
    uint64_t prevRunning = state->runningClients;
    uint64_t nextRunning = isRunning ? 1ULL : 0ULL;
    if (prevRunning > 0ULL && nextRunning == 0ULL) {
        state->zeroCrossings += 1ULL;
    }
    state->runningClients = nextRunning;
    if (settlesCurrent) {
        state->hasPendingDismissal = false;
        if (nextRunning > 0ULL) {
            state->hasSuppression = true;
            state->suppressedEpoch = state->epoch;
            state->suppressedZeroCrossings = state->zeroCrossings;
        } else {
            state->hasSuppression = false;
        }
    } else if (state->hasSuppression) {
        if (!openrayneo_counter_is_suppressed(
                state->runningClients, state->epoch, state->zeroCrossings,
                state->hasSuppression, state->suppressedEpoch, state->suppressedZeroCrossings)) {
            state->hasSuppression = false;
        }
    }
    return true;
}

static inline void openrayneo_monitor_install_pending(
    OpenRayneoDemandMonitorState *m,
    uint64_t pendingID,
    uint64_t dismissalTicks
) {
    m->hasPendingDismissal = true;
    m->pendingDismissalID = pendingID;
    m->pendingDismissalTicks = dismissalTicks;
    m->legacy.hasPendingDismissal = true;
    m->legacy.pendingDismissalID = pendingID;
    m->legacy.pendingDismissalTicks = dismissalTicks;
}

static inline bool openrayneo_monitor_watchdog_rebind(
    OpenRayneoDemandMonitorState *m,
    uint64_t expectedPendingID,
    uint64_t expectedBindingGen,
    bool nextIsV4
) {
    if (!m->hasPendingDismissal || m->pendingDismissalID != expectedPendingID || m->bindingGen != expectedBindingGen) {
        return false;
    }
    if (m->consecutiveHungRetries >= (uint32_t)kOpenRayneoMaxHungRebindRetries) {
        m->degraded = true;
        return false;
    }
    m->consecutiveHungRetries += 1u;
    m->bindingGen += 1ULL;
    m->isV4 = nextIsV4;
    m->hasV4Snapshot = false;
    m->legacy.bindingGen = m->bindingGen;
    m->legacy.epoch = m->bindingGen;
    m->legacy.lastAppliedReadStartTicks = 0ULL;
    m->legacy.runningClients = 0ULL;
    m->legacy.zeroCrossings = 0ULL;
    m->legacy.hasSuppression = false;
    m->legacy.hasPendingDismissal = m->hasPendingDismissal;
    m->legacy.pendingDismissalID = m->pendingDismissalID;
    m->legacy.pendingDismissalTicks = m->pendingDismissalTicks;
    return true;
}

static inline bool openrayneo_monitor_apply_v4(
    OpenRayneoDemandMonitorState *m,
    uint64_t sampleBindingGen,
    OpenRayneoClientCounter incoming,
    bool isSettling,
    uint64_t settlingID
) {
    if (!m || !m->isV4) {
        return false;
    }
    if (!openrayneo_counter_merge_is_newer(m->bindingGen, sampleBindingGen, m->hasV4Snapshot, m->v4, incoming)) {
        return false;
    }
    m->v4 = incoming;
    m->hasV4Snapshot = true;
    m->consecutiveHungRetries = 0u;
    if (isSettling && m->hasPendingDismissal && m->pendingDismissalID == settlingID) {
        m->hasPendingDismissal = false;
        m->legacy.hasPendingDismissal = false;
        bool suppress = false;
        uint64_t supEpoch = 0ULL;
        uint64_t supZC = 0ULL;
        openrayneo_counter_settle_pending_v4(incoming, m->pendingDismissalTicks, &suppress, &supEpoch, &supZC);
        m->hasSuppression = suppress;
        m->suppressedEpoch = supEpoch;
        m->suppressedZeroCrossings = supZC;
    } else if (m->hasSuppression) {
        if (!openrayneo_counter_is_suppressed(
                incoming.runningClients, incoming.driverEpoch, incoming.zeroCrossings,
                m->hasSuppression, m->suppressedEpoch, m->suppressedZeroCrossings)) {
            m->hasSuppression = false;
        }
    }
    return true;
}

static inline bool openrayneo_monitor_apply_legacy(
    OpenRayneoDemandMonitorState *m,
    uint64_t sampleBindingGen,
    uint64_t readStartTicks,
    bool isRunning,
    bool isSettling,
    uint64_t settlingID
) {
    if (!m || m->isV4) {
        return false;
    }
    if (!openrayneo_legacy_apply_sample(&m->legacy, sampleBindingGen, readStartTicks, isRunning, isSettling, settlingID)) {
        return false;
    }
    m->consecutiveHungRetries = 0u;
    m->hasPendingDismissal = m->legacy.hasPendingDismissal;
    m->hasSuppression = m->legacy.hasSuppression;
    m->suppressedEpoch = m->legacy.suppressedEpoch;
    m->suppressedZeroCrossings = m->legacy.suppressedZeroCrossings;
    return true;
}

#endif // OPENRAYNEO_AUDIO_RING_H
