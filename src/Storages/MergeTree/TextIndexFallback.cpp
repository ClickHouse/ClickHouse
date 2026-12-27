#include <Storages/MergeTree/TextIndexFallback.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeSplitPrewhereIntoReadSteps.h>
#include <Storages/MergeTree/PartPrewhere.h>
#include <Storages/MergeTree/TextIndexAnalyzer.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>

namespace DB
{

UnorderedMapWithMemoryTracking<String, std::shared_ptr<const ActionsDAG>>
getTextIndexPredicates(const IndexReadTasks & index_read_tasks, const NameOrderedSet * columns)
{
    UnorderedMapWithMemoryTracking<String, std::shared_ptr<const ActionsDAG>> predicates;
    for (const auto & [_, index_task] : index_read_tasks)
        for (const auto & column : index_task.columns)
            if (column.predicate && (!columns || columns->contains(column.name)))
                predicates.emplace(column.name, column.predicate);
    return predicates;
}

NameOrderedSet getTextIndexColumnsToCompute(
    const IndexReadTasks & index_read_tasks,
    const IMergeTreeDataPartInfoForReader & part_info,
    const IndexGranulesMap & index_granules,
    double hint_max_selectivity)
{
    NameOrderedSet result;
    for (const auto & [index_name, index_task] : index_read_tasks)
    {
        const bool can_read_index = canReadTextIndexInPart(*index_task.index.index, part_info);
        const MergeTreeIndexGranuleText * granule = nullptr;
        if (auto it = index_granules.find(index_name); it != index_granules.end())
            granule = typeid_cast<const MergeTreeIndexGranuleText *>(it->second.get());

        for (const auto & column : index_task.columns)
        {
            if (!column.predicate)
                continue;

            if (!can_read_index
                || (granule
                    && granule->getAnalyzer().getColumnSource(*column.search_query, part_info.getRowCount(), hint_max_selectivity)
                        == TextIndexColumnSource::Predicate))
                result.insert(column.name);
        }
    }
    return result;
}

IndexReadTasks removeColumnsFromIndexReadTasks(const IndexReadTasks & index_read_tasks, const NameOrderedSet & columns)
{
    IndexReadTasks result = index_read_tasks;
    for (auto & [_, index_task] : result)
        std::erase_if(index_task.columns, [&](const auto & column) { return columns.contains(column.name); });
    std::erase_if(result, [](const auto & task) { return task.second.columns.empty(); });
    return result;
}

/// Whether a condition over columns filled from the index, which are cheap to read, can run before all other conditions.
/// The others may guard it if it computes something from these columns, e.g. `intDiv(1, hasToken(s, 'a')) > 0`.
static bool canRunFirst(const ActionsDAG::Node * condition)
{
    condition = condition->getWithoutAlias();

    /// The rewrite casts a column to the type of its predicate, e.g. to `Nullable(UInt8)`. It does not throw, but `CAST` does not tell that.
    if (condition->type == ActionsDAG::ActionType::FUNCTION && condition->function_base && condition->function_base->getName() == "_CAST"
        && removeLowCardinalityAndNullable(condition->result_type)->equals(*condition->children.front()->result_type))
        condition = condition->children.front();

    return canRunOnOtherRows(condition);
}

void replaceTextIndexColumnsByPredicates(
    PartPrewhereRewriter & rewriter, const IndexReadTasks & index_read_tasks, const NameOrderedSet & columns)
{
    chassert(!index_read_tasks.empty());
    auto & conjuncts = rewriter.getConjuncts();

    /// From 1, the lower the earlier.
    UnorderedMapWithMemoryTracking<String, size_t> condition_ranks;
    for (const auto & name : index_read_tasks.begin()->second.conditions_order)
        condition_ranks.emplace(name, condition_ranks.size() + 1);

    NameSet index_columns;
    for (const auto & [_, index_task] : index_read_tasks)
        for (const auto & column : index_task.columns)
            if (!columns.contains(column.name))
                index_columns.insert(column.name);

    struct ConjunctInfo
    {
        const ActionsDAG::Node * node;
        bool is_computed;
        /// Not set if the order of the conjunct must not be changed, then it stays in place and is not overtaken.
        std::optional<size_t> rank;
    };

    VectorWithMemoryTracking<ConjunctInfo> infos;
    infos.reserve(conjuncts.size());
    for (const auto * conjunct : conjuncts)
    {
        NameSet inputs;
        visitReachableNodes({conjunct}, [&](const ActionsDAG::Node * node)
        {
            if (node->type == ActionsDAG::ActionType::INPUT)
                inputs.insert(node->result_name);
            return VisitResult::Continue;
        });

        ConjunctInfo info{conjunct, std::ranges::any_of(inputs, [&](const auto & name) { return columns.contains(name); }), std::nullopt};
        /// A conjunct that is still filled from the index is the cheapest one. It can be a hint, which the filter did not have
        /// before the rewrite.
        if (!inputs.empty() && std::ranges::all_of(inputs, [&](const auto & name) { return index_columns.contains(name); })
            && canRunFirst(conjunct))
            info.rank = 0;
        else if (auto it = condition_ranks.find(conjunct->result_name); it != condition_ranks.end())
            info.rank = it->second;
        infos.push_back(info);
    }

    /// Starts from the last conjunct, so that a conjunct is moved over those which are already in place.
    for (size_t end = infos.size(); end > 0; --end)
        if (infos[end - 1].is_computed && infos[end - 1].rank)
            for (size_t next = end; next < infos.size() && infos[next].rank && *infos[next].rank < *infos[next - 1].rank; ++next)
                std::swap(infos[next - 1], infos[next]);

    for (size_t i = 0; i < infos.size(); ++i)
        conjuncts[i] = infos[i].node;

    for (const auto & [name, predicate] : getTextIndexPredicates(index_read_tasks, &columns))
        rewriter.replaceInput(name, *predicate);

    /// The rewrite of the query keeps the name of a predicate by an alias of the virtual column, which now has the
    /// predicate itself below. The filters pushed down to the readers are found only in functions, not in aliases of them.
    for (const auto *& conjunct : conjuncts)
        if (const auto * node = conjunct->getWithoutAlias();
            node->result_name == conjunct->result_name && node->result_type->equals(*conjunct->result_type))
            conjunct = node;
}

}
