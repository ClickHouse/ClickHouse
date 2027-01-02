#pragma once

#include <Interpreters/AdaptiveAggregation/MultiPassTopK/MultiPassTopKImpl.h>
#include <Core/Block.h>
#include <Interpreters/HashTablesStatistics.h>

#include <atomic>

/// What the runs of a query of a multi-pass top-K aggregation keep for its next runs.

namespace DB::MultiPassTopKImpl
{

/// After a decline, this many runs use the ordinary aggregation before the query tries again.
constexpr Int32 runs_without_pilot_after_decline = 15;

/// A decision kept with the aggregation statistics. The row bounds and aggregates are never
/// reused. Each run must prove its own result even if the input changed.
struct TopKMemo
{
    enum class Mode : uint8_t
    {
        /// A decline or an expensive fallback favors the ordinary aggregation for the next runs.
        Original,
        /// Start with the keys kept in the candidate cache and prove them against the current input.
        Candidates,
        /// The bounding mode ran, and its restricted passes aggregated few rows: the next runs start with its sketch.
        Bounding,
    };

    TopKMemo(UInt64 key_, Mode mode_) : key(key_), mode(mode_) {}

    /// The same aggregation can serve several limits and ranks. Only reuse a decision for its own top.
    const UInt64 key;
    const Mode mode;

    /// Only a decision to use the ordinary aggregation expires because those runs collect no new
    /// evidence. Other modes check the candidate proof or the share of rows aggregated on every run.
    std::atomic<Int32> runs_without_pilot = runs_without_pilot_after_decline;
};

/// The starting decision and the keys of this run. A missing or evicted set of keys needs a fresh decision.
class TopKRunMemo
{
public:
    explicit TopKRunMemo(const MultiPassTopKTemplate & templ);

    [[nodiscard]] std::optional<TopKMemo::Mode> startMode() const { return start; }
    [[nodiscard]] bool startedFromMemo() const { return start.has_value(); }
    [[nodiscard]] bool startedFromLearned() const { return candidates.learned; }
    [[nodiscard]] bool cachesCandidates() const { return caches_candidates; }
    [[nodiscard]] const Block & candidateKeys() const { return *candidates.keys; }

    void keepOriginal() const { keep(TopKMemo::Mode::Original); }
    void keepCandidates(const Block & keys, bool learned) const;
    void keepBounding() const { keep(TopKMemo::Mode::Bounding); }

private:
    void keep(TopKMemo::Mode mode) const;

    const StatsCollectingParams aggregation_stats;
    const StatsCollectingParams candidate_stats;
    const bool caches_candidates;
    std::optional<TopKMemo::Mode> start;
    TopKCandidateEntry candidates{};
};

using TopKRunMemoPtr = std::shared_ptr<TopKRunMemo>;

}
