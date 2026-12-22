#pragma once

#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>
#include <memory>

namespace DB
{

/// The predicates of a query with lazy FINAL, in the order in which the read applies them.
struct LazyFinalFilter
{
    /// One DAG for each stage (row policy, `PREWHERE`, `WHERE`). A stage adds the `UInt8` column
    /// `LazyFinalSharedState::filter_column_name` with the value 0 or 1, and keeps its inputs.
    /// The inputs are storage columns and the columns that the earlier stages calculate.
    /// A stage is calculated only for the rows that pass all earlier stages, as in the read with these predicates.
    VectorWithMemoryTracking<ActionsDAG> stages;

    /// The storage columns that the stages need.
    Names storage_columns;
};

/// Shared state between LazyFinalKeyAnalysisTransform and LazyReadReplacingFinalSource.
/// The transform builds the ReadFromMergeTree step (with IN-set filter and index analysis)
/// and stores it here. The source retrieves and uses it to build the internal pipeline.
struct LazyFinalSharedState
{
    /// The pre-built ReadFromMergeTree step with index analysis applied.
    /// Written by LazyFinalKeyAnalysisTransform::work(), read by LazyReadReplacingFinalSource::work().
    std::unique_ptr<ReadFromMergeTree> reading_step;

    /// The predicates of the query: the row policy, `PREWHERE` and `WHERE`. The read of the sorting key calculates
    /// them for its rows, the aggregation keeps the value of the newest row of each key, and the rows that
    /// do not pass are dropped before the other columns are read lazily.
    /// Null if the predicates cannot be calculated this way. Set at plan time, before any processor runs.
    std::shared_ptr<const LazyFinalFilter> filter;

    static constexpr auto filter_column_name = "__lazy_final_filter";
};

using LazyFinalSharedStatePtr = std::shared_ptr<LazyFinalSharedState>;

}
