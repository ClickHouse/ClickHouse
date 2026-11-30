#pragma once

#include <cstddef>
#include <cstdint>

namespace DB
{

/// Estimate the saving over ordinary lookup after paying for sampling and preparing the index.
/// Sampled key presence is row-weighted and independent of duplicate output fanout.
struct AutoFingerprintPolicy
{
    static constexpr size_t initial_sample_rows = 4096;
    static constexpr size_t monitor_sample_rows = 128;
    /// Construction is already paid for. Leave headroom above the entry hit rate when deciding whether to stop.
    static constexpr size_t monitor_disable_hits = 20;
    /// Spread the sample over at least eight times its length to observe short key cycles.
    static constexpr size_t min_monitor_rows_for_reuse = 8 * monitor_sample_rows;

    /// At least one eighth of the sampled eligible lookups repeat a key seen in this sample.
    static bool hasFrequentKeyReuse(size_t distinct, size_t eligible)
    {
        return distinct * 8 <= eligible * 7;
    }

    enum class Reason : uint8_t
    {
        Selected,
        ShortProbe,
        SmallSample,
        HighMatchRate,
        InsufficientSaving,
    };

    static Reason select(
        uint64_t probe_budget, size_t build_keys, size_t capacity, size_t sample_rows, size_t sample_hits, size_t source_rows)
    {
        const double probes = static_cast<double>(probe_budget);
        if (probes < 16.0 * static_cast<double>(build_keys) || probes < 4.0 * static_cast<double>(capacity))
            return Reason::ShortProbe;
        if (source_rows < initial_sample_rows || sample_rows == 0)
            return Reason::SmallSample;

        /// Add eight possible hits as a conservative score, not an IID confidence interval over the future stream.
        const double hit_rate = static_cast<double>(sample_hits + 8) / static_cast<double>(sample_rows + 8);
        if (hit_rate > 0.10)
            return Reason::HighMatchRate;

        /// Relative work units: miss saving 1, hit penalty 8, preparation 2 per allocated slot.
        /// Require another 10% of probe work after charging the sample itself.
        const double saving = probes * (1.0 - 9.0 * hit_rate)
            - 2.0 * static_cast<double>(capacity) - 2.0 * static_cast<double>(sample_rows);
        if (saving < 0.1 * probes)
            return Reason::InsufficientSaving;
        return Reason::Selected;
    }
};

}
