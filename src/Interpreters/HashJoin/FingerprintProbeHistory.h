#pragma once

#include <array>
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

    /// A sparse sample of ordered pairs of adjacent probe keys from successive short blocks, private to this probe stream.
    std::array<uint16_t, 128> short_block_tags{};
    uint8_t short_block_tag_count = 0;
    bool short_block_pairs_recur = false;
    void observeShortBlockPair(uint64_t first, uint64_t second);
};

}
