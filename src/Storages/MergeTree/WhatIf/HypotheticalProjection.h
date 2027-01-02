#pragma once

#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/ProjectionsDescription.h>

#include <optional>
#include <unordered_map>

namespace DB
{

/// a projection for `EXPLAIN WHATIF` that exists only as in-memory parts
/// the projection optimization weighs it like a real projection but never reads it
struct HypotheticalProjection
{
    explicit HypotheticalProjection(ProjectionDescription projection_) : projection(std::move(projection_)) {}

    ProjectionDescription projection;
    /// parent part name -> in-memory projection part
    std::unordered_map<String, MergeTreeDataPartPtr> parts;

    struct Outcome
    {
        /// empty until the optimizer analyzes the projection
        std::optional<UInt64> marks;
        UInt64 rows = 0;
        /// the marks of the base table that the optimizer compared `marks` with
        UInt64 parent_marks = 0;
        /// the optimizer weighs a mark of the projection as this many marks of the base table,
        /// less than one for a projection with a smaller `index_granularity`, see `ProjectionCandidate::sum_cost`
        double projection_mark_weight = 1;
        /// the cost of the read in marks of the base table that the optimizer compared with `parent_marks`,
        /// see `ProjectionCandidate::sum_cost`
        double cost = 0;
        bool chosen = false;
        /// the optimizer weighed the projection for this query
        bool weighed = false;
        /// chosen only because a forcing setting cancels a rejection
        bool forced = false;
        /// the projection order serves the ORDER BY of the query
        bool serves_order = false;
        /// an aggregate projection wins a tie of the costs with the base table, see `aggregateProjectionWinsTie`
        bool aggregation_wins_tie = false;
        /// the query has no filter and no ORDER BY that a projection can serve
        bool nothing_to_serve = false;
        /// the optimizer rejects every projection for this query, whatever the parts
        bool rejected_for_query = false;
        String reason;
        /// parent part name -> granules read from its projection part
        std::unordered_map<String, MarkRanges> ranges;
        /// parent part name -> the cost of `ranges` in marks of the base table, see `ProjectionCandidate::sum_cost`
        std::unordered_map<String, double> part_costs;
        /// the read of the base table that the optimizer weighs the projection against
        RangesInDataParts parent_read;
        /// set when the read of the base table deferred skip indexes that the optimizer can apply before the comparison
        struct DeferredSkipIndexes
        {
            /// the optimizer applies them for a projection with a larger cost in marks than this,
            /// fractional as the cost of a projection with a smaller `index_granularity`, see `ProjectionCandidate::sum_cost`
            double above = 0;
            /// the marks of the base table without them and with them
            UInt64 marks_before = 0;
            UInt64 marks_after = 0;
        };
        std::optional<DeferredSkipIndexes> deferred_skip_indexes;
    };
    Outcome outcome;

    [[nodiscard]] MergeTreeDataPartPtr findPart(const String & parent_part_name) const
    {
        auto it = parts.find(parent_part_name);
        return it == parts.end() ? nullptr : it->second;
    }
};

using HypotheticalProjectionPtr = std::shared_ptr<HypotheticalProjection>;

}
