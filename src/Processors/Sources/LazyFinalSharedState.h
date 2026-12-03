#pragma once

#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <memory>

namespace DB
{

/// Shared state between LazyFinalKeyAnalysisTransform and LazyReadReplacingFinalSource.
/// The transform builds the ReadFromMergeTree step (with IN-set filter and index analysis)
/// and stores it here. The source retrieves and uses it to build the internal pipeline.
struct LazyFinalSharedState
{
    /// The pre-built ReadFromMergeTree step with index analysis applied.
    /// Written by LazyFinalKeyAnalysisTransform::work(), read by LazyReadReplacingFinalSource::work().
    std::unique_ptr<ReadFromMergeTree> reading_step;

    /// The conjunction of the row policy, `PREWHERE` and `WHERE` predicates of the query.
    /// Its inputs are storage columns and it adds one `UInt8` column, `filter_column_name`, with the value 0 or 1.
    /// The read of the sorting key calculates it for every row, the aggregation keeps the value of
    /// the newest row of each key, and the rows that do not pass are dropped before the other
    /// columns are read lazily. Null if the predicates cannot be calculated this way.
    /// Set at plan time, before any processor runs.
    std::shared_ptr<const ActionsDAG> filter_dag;

    static constexpr auto filter_column_name = "__lazy_final_filter";
};

using LazyFinalSharedStatePtr = std::shared_ptr<LazyFinalSharedState>;

}
