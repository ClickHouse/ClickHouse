#include <Storages/MergeTree/TextIndexFallback.h>

#include <Interpreters/ActionsDAGTraversal.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/PartPrewhere.h>
#include <Storages/MergeTree/TextIndexAnalyzer.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>

namespace DB
{

UnorderedMapWithMemoryTracking<String, std::shared_ptr<const ActionsDAG>>
getTextIndexPredicates(const IndexReadTasks & index_read_tasks, const NameSet * columns)
{
    UnorderedMapWithMemoryTracking<String, std::shared_ptr<const ActionsDAG>> predicates;
    for (const auto & [_, index_task] : index_read_tasks)
        for (const auto & column : index_task.columns)
            if (column.predicate && (!columns || columns->contains(column.name)))
                predicates.emplace(column.name, column.predicate);
    return predicates;
}

NameSet getTextIndexColumnsToCompute(
    const IndexReadTasks & index_read_tasks,
    const IMergeTreeDataPartInfoForReader & part_info,
    const IndexGranulesMap & index_granules,
    double hint_max_selectivity)
{
    NameSet result;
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

IndexReadTasks removeColumnsFromIndexReadTasks(const IndexReadTasks & index_read_tasks, const NameSet & columns)
{
    IndexReadTasks result = index_read_tasks;
    for (auto & [_, index_task] : result)
        std::erase_if(index_task.columns, [&](const auto & column) { return columns.contains(column.name); });
    std::erase_if(result, [](const auto & task) { return task.second.columns.empty(); });
    return result;
}

void replaceTextIndexColumnsByPredicates(
    PartPrewhereRewriter & rewriter,
    const IndexReadTasks & index_read_tasks,
    const NameSet & columns,
    const PrewhereInfo::ConditionRanks & condition_ranks)
{
    auto & conjuncts = rewriter.getConjuncts();

    NameSet index_columns;
    for (const auto & [_, index_task] : index_read_tasks)
        for (const auto & column : index_task.columns)
            if (!columns.contains(column.name))
                index_columns.insert(column.name);

    struct ConjunctInfo
    {
        const ActionsDAG::Node * node;
        bool is_computed;
        /// Not set if the optimizer did not order the conjunct, then it stays in place and is not overtaken.
        std::optional<size_t> rank;
    };

    VectorWithMemoryTracking<ConjunctInfo> infos;
    infos.reserve(conjuncts.size());
    for (const auto * conjunct : conjuncts)
    {
        auto reads_only = [&](auto && is_allowed)
        {
            return allReachableNodes({conjunct}, [&](const ActionsDAG::Node * node)
            {
                return node->type != ActionsDAG::ActionType::INPUT || is_allowed(node->result_name);
            });
        };

        ConjunctInfo info{conjunct, !reads_only([&](const String & name) { return !columns.contains(name); }), std::nullopt};
        if (auto it = condition_ranks.find(conjunct->result_name); it != condition_ranks.end())
        {
            /// A conjunct that is still filled from the index is the cheapest one.
            const bool is_filled_from_index = reads_only([&](const String & name) { return index_columns.contains(name); });
            info.rank = is_filled_from_index ? 0 : it->second;
        }
        infos.push_back(info);
    }

    for (size_t i = infos.size(); i-- > 0;)
        if (infos[i].is_computed && infos[i].rank)
            for (size_t pos = i; pos + 1 < infos.size() && infos[pos + 1].rank && *infos[pos + 1].rank < *infos[pos].rank; ++pos)
                std::swap(infos[pos], infos[pos + 1]);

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
