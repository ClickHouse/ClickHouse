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

NameSet getTextIndexColumnsWithThrowingPredicates(const IndexReadTasks & index_read_tasks)
{
    NameSet result;
    for (const auto & [_, index_task] : index_read_tasks)
        for (const auto & column : index_task.columns)
            if (column.predicate_can_throw)
                result.insert(column.name);
    return result;
}

/// Whether the conjunct of the query's PREWHERE may run before the conjuncts written in front of it.
static bool canRunBeforePrecedingConjuncts(
    const ActionsDAG::Node * conjunct, const NameSet & conjunct_inputs, const NameSet & columns_with_throwing_predicates)
{
    /// The reader of the index can compute such a column by its predicate too.
    if (std::ranges::any_of(conjunct_inputs, [&](const auto & name) { return columns_with_throwing_predicates.contains(name); }))
        return false;

    conjunct = conjunct->getWithoutAlias();

    /// The rewrite casts a column to the type of its predicate, e.g. to `Nullable(UInt8)`. It does not throw, but `CAST` does not tell that.
    if (conjunct->type == ActionsDAG::ActionType::FUNCTION && conjunct->function_base && conjunct->function_base->getName() == "_CAST"
        && removeLowCardinalityAndNullable(conjunct->result_type)->equals(*conjunct->children.front()->result_type))
        conjunct = conjunct->children.front();

    return canRunOnOtherRows(conjunct);
}

static NameSet getInputs(const ActionsDAG::Node * conjunct)
{
    NameSet inputs;
    visitReachableNodes({conjunct}, [&](const ActionsDAG::Node * node)
    {
        if (node->type == ActionsDAG::ActionType::INPUT)
            inputs.insert(node->result_name);
        return VisitResult::Continue;
    });
    return inputs;
}

void replaceTextIndexColumnsByPredicates(
    PartPrewhereRewriter & rewriter,
    const IndexReadTasks & index_read_tasks,
    const NameOrderedSet & columns,
    const IStorage::ColumnSizeByName & column_sizes)
{
    struct ConjunctInfo
    {
        const ActionsDAG::Node * node = nullptr;
        bool is_computed = false;
        bool can_run_before_preceding = false;
        /// The compressed size of the table columns that the conjunct reads. Columns filled from the index are not among them.
        size_t bytes_to_read = 0;
    };

    auto & conjuncts = rewriter.getConjuncts();
    const auto columns_with_throwing_predicates = getTextIndexColumnsWithThrowingPredicates(index_read_tasks);

    VectorWithMemoryTracking<ConjunctInfo> infos(conjuncts.size());
    for (size_t i = 0; i < conjuncts.size(); ++i)
    {
        const auto inputs = getInputs(conjuncts[i]);
        infos[i].is_computed = std::ranges::any_of(inputs, [&](const auto & name) { return columns.contains(name); });
        infos[i].can_run_before_preceding = canRunBeforePrecedingConjuncts(conjuncts[i], inputs, columns_with_throwing_predicates);
    }

    for (const auto & [name, predicate] : getTextIndexPredicates(index_read_tasks, &columns))
        rewriter.replaceInput(name, *predicate);

    for (size_t i = 0; i < conjuncts.size(); ++i)
    {
        infos[i].node = conjuncts[i];
        for (const auto & name : getInputs(conjuncts[i]))
            if (auto it = column_sizes.find(name); it != column_sizes.end())
                infos[i].bytes_to_read += it->second.data_compressed;
    }

    /// The other conjuncts keep their order. The computed ones are only moved back, so no condition that guards them stays behind them.
    if (std::ranges::none_of(index_read_tasks, [](const auto & task) { return task.second.keep_order_of_conditions; }))
    {
        /// Starts from the last conjunct, so that a conjunct is moved over those which are already in place.
        for (size_t end = infos.size(); end > 0; --end)
            if (infos[end - 1].is_computed)
                for (size_t next = end; next < infos.size() && infos[next].can_run_before_preceding
                     && infos[next].bytes_to_read < infos[next - 1].bytes_to_read; ++next)
                    std::swap(infos[next - 1], infos[next]);
    }

    for (size_t i = 0; i < infos.size(); ++i)
    {
        conjuncts[i] = infos[i].node;

        /// The rewrite of the query keeps the name of a predicate by an alias of the virtual column, which now has the
        /// predicate itself below. The filters pushed down to the readers are found only in functions, not in aliases of them.
        if (const auto * node = conjuncts[i]->getWithoutAlias();
            node->result_name == conjuncts[i]->result_name && node->result_type->equals(*conjuncts[i]->result_type))
            conjuncts[i] = node;
    }
}

}
