#pragma once

#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/JoinUtils.h>
#include <base/types.h>
#include <Core/Joins.h>

#include <atomic>
#include <memory>
#include <optional>
#include <unordered_map>
#include <vector>

namespace DB
{

enum class LeftMatchedSource
{
    ReplicationOffsets,
    DefaultRowMarkers,
    OutputFilter,
    OutputFilterComplement,
    /// The probes count the left rows whose key they found, see `AddedColumns::found_left_rows`.
    FoundKeys,
    Unsupported,
};

enum class RightMatchedSource
{
    NonJoinedComplement,
    RefsFlags,
    /// RIGHT SEMI outputs each matched right row once, from the probe, see `countOutputRightRows`.
    ProbeOutput,
    Unsupported,
};

constexpr LeftMatchedSource leftMatchedSource(JoinKind kind, JoinStrictness strictness)
{
    if (strictness == JoinStrictness::All && isLeftOrFull(kind))
        return LeftMatchedSource::DefaultRowMarkers;

    /// RightAny, Any and Asof emit at most one row per left row, and a default row for a left row without a match,
    /// so the default rows count the left rows without a match just like for ALL
    if ((strictness == JoinStrictness::RightAny || strictness == JoinStrictness::Any || strictness == JoinStrictness::Asof)
        && isLeftOrFull(kind))
        return LeftMatchedSource::DefaultRowMarkers;

    if (strictness == JoinStrictness::All)
        return LeftMatchedSource::ReplicationOffsets;

    if (kind == JoinKind::Left && strictness == JoinStrictness::Anti)
        return LeftMatchedSource::OutputFilterComplement;

    if (kind == JoinKind::Left && strictness == JoinStrictness::Semi)
        return LeftMatchedSource::OutputFilter;

    if (kind == JoinKind::Inner && (strictness == JoinStrictness::RightAny || strictness == JoinStrictness::Asof))
        return LeftMatchedSource::OutputFilter;

    if (kind == JoinKind::Right && strictness == JoinStrictness::RightAny)
        return LeftMatchedSource::OutputFilter;

    /// The output does not show which left rows found their key: INNER ANY gives a right row to the first left row that
    /// claims it, RIGHT ANY and RIGHT SEMI give each right row to one left row, RIGHT ANTI outputs no left row.
    if ((kind == JoinKind::Inner && strictness == JoinStrictness::Any)
        || (kind == JoinKind::Right
            && (strictness == JoinStrictness::Any || strictness == JoinStrictness::Semi || strictness == JoinStrictness::Anti)))
        return LeftMatchedSource::FoundKeys;

    return LeftMatchedSource::Unsupported;
}

constexpr RightMatchedSource rightMatchedSource(JoinKind kind, JoinStrictness strictness)
{
    if (JoinCommon::hasNonJoinedBlocks(kind, strictness))
        return RightMatchedSource::NonJoinedComplement;

    if (isInnerOrLeft(kind) && strictness == JoinStrictness::All)
        return RightMatchedSource::RefsFlags;

    if (kind == JoinKind::Right && strictness == JoinStrictness::Semi)
        return RightMatchedSource::ProbeOutput;

    return RightMatchedSource::Unsupported;
}

/// Per-block/per-row flags of right-table rows that found a match, maintained ONLY for
/// EXPLAIN ANALYZE statistics. It is intentionally separate from `JoinStuff::JoinUsedFlags`
/// (which the join maintains for RIGHT/FULL non-joined output): mixing a profiling concern into
/// that correctness-critical structure would violate single-responsibility. This owns just the
/// small subset of functionality the statistics need.
class MatchedRightFlags
{
public:
    /// Allocate flags (all false) for a stored right block. Called once per block after build.
    void allocate(UInt32 block_no, size_t rows)
    {
        per_row_flags[block_no] = std::vector<std::atomic_bool>(rows);
    }

    /// Mark a single right row as matched (idempotent, thread-safe).
    void setMatched(UInt32 block_no, size_t row_num)
    {
        auto it = per_row_flags.find(block_no);
        chassert(it != per_row_flags.end());

        auto & flag = it->second[row_num];
        if (!flag.load(std::memory_order_relaxed))
            flag.store(true, std::memory_order_relaxed);
    }

    /// Number of distinct right rows marked as matched.
    [[nodiscard]] size_t countMatched() const
    {
        size_t result = 0;
        for (const auto & [_, flags] : per_row_flags)
            for (const auto & flag : flags)
                result += flag.load(std::memory_order_relaxed);
        return result;
    }

private:
    /// Keyed by RowRef::block_no
    std::unordered_map<UInt32, std::vector<std::atomic_bool>> per_row_flags;
};

class MatchedRowsStats
{
public:

    MatchedRowsStats(JoinKind, JoinStrictness, JoinAnalyzeMode);

    void collectProbeBlock(UInt64 probed_block_size, std::optional<UInt64> matched_left);
    /// The right rows a probe block output, for `RightMatchedSource::ProbeOutput`.
    void collectProbeOutputRight(std::optional<UInt64> output_right);

    void markRightMatched(UInt64 ref_word);

    void collectNonJoined(UInt64 non_joined_rows);
    /// Called once by each of the `num_streams` non-joined streams of the join, when it is exhausted
    void finishNonJoinedStream(size_t num_streams);

    void prepareRightFlagsIfNeeded(const HashJoin::StoredBlocksList & stored_blocks);
    void prepareRightFlags(const HashJoin::StoredBlocksList & stored_blocks);
    bool hasRightFlags() const { return right_rows_flags != nullptr; }

    UInt64 getInputLeft() const { return left_rows_total.load(std::memory_order_relaxed); }
    std::optional<UInt64> getMatchedLeft() const;
    std::optional<UInt64> getMatchedRight(UInt64 right_rows_total) const;

private:

    std::unique_ptr<MatchedRightFlags> right_rows_flags;
    std::atomic<UInt64> left_rows_total = 0;
    std::atomic<UInt64> left_rows_matched = 0;
    std::atomic<bool> left_matched_available = true;
    std::atomic<UInt64> non_joined_right_rows = 0;
    std::atomic<size_t> finished_non_joined_streams = 0;
    std::atomic<bool> non_joined_finished = false;
    std::atomic<UInt64> probe_output_right_rows = 0;
    std::atomic<bool> probe_output_right_available = true;

    JoinKind join_kind;
    JoinStrictness join_strictness;
    JoinAnalyzeMode analyze_mode;
};

template <JoinKind KIND, JoinStrictness STRICTNESS, typename AddedColumns>
static std::optional<UInt64> countMatchedLeftRows(const AddedColumns & added_columns, size_t probed_rows)
{
    constexpr auto source = leftMatchedSource(KIND, STRICTNESS);

    if constexpr (source == LeftMatchedSource::ReplicationOffsets)
    {
        const auto & offsets = added_columns.offsets_to_replicate;
        UInt64 matched = 0;
        for (size_t i = 0; i < probed_rows; ++i)
            matched += offsets[i] > offsets[static_cast<ssize_t>(i) - 1];
        return matched;
    }
    else if constexpr (source == LeftMatchedSource::DefaultRowMarkers)
    {
        if (added_columns.additional_filter_expression)
            return added_columns.matched_left_rows;

        /// The probes count the rows that got the default row, see `AddedColumns::missed_left_rows`.
        return probed_rows - added_columns.missed_left_rows;
    }
    else if constexpr (source == LeftMatchedSource::OutputFilter)
    {
        chassert(added_columns.need_filter);
        return countBytesInFilter(added_columns.filter);
    }
    else if constexpr (source == LeftMatchedSource::OutputFilterComplement)
    {
        chassert(added_columns.need_filter);
        return probed_rows - countBytesInFilter(added_columns.filter);
    }
    else if constexpr (source == LeftMatchedSource::FoundKeys)
    {
        /// With an additional filter a row matches by the filter too, and that probe does not count the rows
        if (added_columns.additional_filter_expression)
            return std::nullopt;
        return added_columns.found_left_rows;
    }
    else
    {
        return std::nullopt;
    }
}

/// The right rows the probe output for the left rows it processed, for `RightMatchedSource::ProbeOutput`. RIGHT SEMI
/// replicates each left row once per right row it claimed, so the last replication offset counts them.
template <JoinKind KIND, JoinStrictness STRICTNESS, typename AddedColumns>
static std::optional<UInt64> countOutputRightRows(const AddedColumns & added_columns, size_t probed_rows)
{
    static_assert(rightMatchedSource(KIND, STRICTNESS) == RightMatchedSource::ProbeOutput);

    /// With an additional filter the probe does not claim the right rows it outputs
    if (added_columns.additional_filter_expression)
        return std::nullopt;
    if (probed_rows == 0)
        return 0;
    return added_columns.offsets_to_replicate[probed_rows - 1];
}

template <typename AddedColumns>
static void markRightMatchedFromRowRefs(MatchedRowsStats & stats, const AddedColumns & added_columns)
{
    UInt64 prev = 0;
    for (const UInt64 ref_word : added_columns.lazy_output.getRowRefs())
    {
        if (ref_word == 0 || ref_word == prev)
            continue;

        stats.markRightMatched(ref_word);
        prev = ref_word;
    }
}
}
