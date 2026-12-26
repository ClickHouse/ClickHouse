#pragma once

#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/SelectQueryInfo.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

class PartPrewhereRewriter;

/// When it is known before reading a part that the index does not fill a virtual column of a text index there, the column is
/// computed by the predicate that it replaced in the query, as if the part was read without the direct read from the index.

/// The predicates of `Exact` columns among `columns` that `index_read_tasks` have, by column name. All of them if `columns` is null.
UnorderedMapWithMemoryTracking<String, std::shared_ptr<const ActionsDAG>>
getTextIndexPredicates(const IndexReadTasks & index_read_tasks, const NameOrderedSet * columns = nullptr);

/// The `Exact` columns that have to be computed by their predicates in the part: the index is not readable in the part,
/// or the granule from the index analysis does not answer the query. Without a granule the reader finds it out itself.
NameOrderedSet getTextIndexColumnsToCompute(
    const IndexReadTasks & index_read_tasks,
    const IMergeTreeDataPartInfoForReader & part_info,
    const IndexGranulesMap & index_granules,
    double hint_max_selectivity);

/// `index_read_tasks` without `columns`.
IndexReadTasks removeColumnsFromIndexReadTasks(const IndexReadTasks & index_read_tasks, const NameOrderedSet & columns);

/// Computes `columns` by their predicates in the PREWHERE. The conjuncts that use them read table columns now, so they are
/// moved behind the conjuncts that `MergeTreeWhereOptimizer` puts before them (`PrewhereInfo::condition_ranks_without_text_index`).
void replaceTextIndexColumnsByPredicates(
    PartPrewhereRewriter & rewriter,
    const IndexReadTasks & index_read_tasks,
    const NameOrderedSet & columns,
    const PrewhereInfo::ConditionRanks & condition_ranks);

}
