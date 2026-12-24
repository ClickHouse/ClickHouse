#pragma once

#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/SelectQueryInfo.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

class PartPrewhereRewriter;

/// The virtual columns of text indexes that are not filled from the index in some part are computed by the predicates that
/// they replaced in the query (`IndexReadTask::Column::predicate`), as if the part was read without the direct read.

/// The predicates of `Exact` columns among `columns` that `index_read_tasks` have, by column name. All of them if `columns` is null.
UnorderedMapWithMemoryTracking<String, std::shared_ptr<const ActionsDAG>>
getTextIndexPredicates(const IndexReadTasks & index_read_tasks, const NameSet * columns = nullptr);

/// The `Exact` columns that have to be computed by their predicates in the part, as far as it is known before reading it:
/// the index is not readable in the part, or the granule from the index analysis does not answer the query.
NameSet getTextIndexColumnsToCompute(
    const IndexReadTasks & index_read_tasks,
    const IMergeTreeDataPartInfoForReader & part_info,
    const IndexGranulesMap & index_granules,
    double hint_max_selectivity);

/// `index_read_tasks` without `columns`.
IndexReadTasks removeColumnsFromIndexReadTasks(const IndexReadTasks & index_read_tasks, const NameSet & columns);

/// Computes `columns` by their predicates in the PREWHERE. The conjuncts that use them read table columns now, so they are
/// moved behind the conjuncts that `MergeTreeWhereOptimizer` puts before them (`PrewhereInfo::condition_ranks_without_text_index`).
void replaceTextIndexColumnsByPredicates(
    PartPrewhereRewriter & rewriter,
    const IndexReadTasks & index_read_tasks,
    const NameSet & columns,
    const PrewhereInfo::ConditionRanks & condition_ranks);

}
