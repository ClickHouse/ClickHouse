#pragma once

#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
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

/// The columns whose predicates can throw, see `IndexReadTask::Column::predicate_can_throw`.
NameSet getTextIndexColumnsWithThrowingPredicates(const IndexReadTasks & index_read_tasks);

/// Computes `columns` by their predicates in the PREWHERE. `index_read_tasks` are those of the query.
/// The conjuncts that use these columns read table columns now, so they are moved behind the next conjuncts that read less.
/// `column_sizes` are the sizes of the table columns that the rewritten PREWHERE reads.
void replaceTextIndexColumnsByPredicates(
    PartPrewhereRewriter & rewriter,
    const IndexReadTasks & index_read_tasks,
    const NameOrderedSet & columns,
    const IStorage::ColumnSizeByName & column_sizes);

}
