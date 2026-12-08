#pragma once

#include <cstdint>

namespace DB
{

/// Estimates of eligible and matched probe rows. A hit counts once regardless of join output fanout.
struct FingerprintProbeCounts
{
    uint64_t rows = 0;
    uint64_t eligible = 0;
    uint64_t hits = 0;

    void add(const FingerprintProbeCounts & other)
    {
        rows += other.rows;
        eligible += other.eligible;
        hits += other.hits;
    }
};

/// A probe stream keeps this history across blocks of one table. Its current input and
/// continuations have exclusive access, even if a different worker resumes them.
struct FingerprintProbeHistory
{
    FingerprintProbeCounts pending;
    uint64_t blocks = 0;
    uint64_t completed_rows = 0;
    uint64_t sample_seed = 0;
    uint64_t monitored_short_rows = 0;
    bool last_monitor_used_ordinary = false;
};

}
