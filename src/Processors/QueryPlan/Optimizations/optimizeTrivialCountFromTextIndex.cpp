#include <IO/Operators.h>
#include <Common/SetWithMemoryTracking.h>
#include <IO/WriteBufferFromString.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromTextIndexCount.h>

#include <Storages/getEffectiveRowPolicyFilter.h>
#include <AggregateFunctions/AggregateFunctionCount.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ITokenizer.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/IPostingListCodec.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/TextIndexUtils.h>

#include <algorithm>
#include <iterator>
#include <set>

/// Trivial count from the text index: answers `SELECT count() FROM t WHERE <text predicate>` from the index instead of reading data.
/// The pass only rewrites the plan; the index is read at execution time by `ReadFromTextIndexCount`.

namespace DB
{
namespace Setting
{
    extern const SettingsBool serialize_query_plan;
    extern const SettingsInt64 max_partitions_to_read;
    extern const SettingsTextIndexPostingListApplyMode text_index_posting_list_apply_mode;
}
namespace MergeTreeSetting
{
    extern const MergeTreeSettingsInt64 max_partitions_to_read;
    extern const MergeTreeSettingsUInt64 max_concurrent_queries;
}
}

namespace DB::QueryPlanOptimizations
{

namespace
{

/// Returns the output column of a bare argument-less count(), or nothing for anything else.
std::optional<String> matchBareCount(const AggregatingStep & aggregating)
{
    /// The rewrite merges count() states the same way aggregate projections do.
    if (!aggregating.canUseProjection())
        return {};

    const auto & description = aggregating.getDescription();
    if (!description.keys.empty() || description.aggregates.size() != 1)
        return {};

    /// Also set for constant `GROUP BY` keys; the count source would emit a `0` row instead of no row.
    if (aggregating.getSettings().empty_result_for_aggregation_by_empty_set)
        return {};

    const AggregateDescription desc = aggregating.getAggregateDescriptions().front();

    /// count(col) counts non-nulls of a column; only argument-less count() qualifies.
    if (!desc.argument_names.empty())
        return {};

    if (!typeid_cast<const AggregateFunctionCount *>(desc.function.get()))
        return {};

    return desc.column_name;
}

using Predicate = ReadFromTextIndexCount::Predicate;

/// A predicate over text-index virtual columns, before the columns are resolved to their search queries.
struct ColumnPredicate
{
    Predicate::Type type = Predicate::Type::Query;
    String column;
    VectorWithMemoryTracking<ColumnPredicate> children;
};

/// Builds the predicate over text-index virtual columns that a DAG node computes. Fails if any branch is not index-answerable.
bool collectTextIndexPredicate(const ActionsDAG::Node * node, ColumnPredicate & out)
{
    switch (node->type)
    {
        case ActionsDAG::ActionType::ALIAS:
            return collectTextIndexPredicate(node->children.front(), out);

        case ActionsDAG::ActionType::INPUT:
            if (isTextIndexVirtualColumn(node->result_name))
            {
                out.column = node->result_name;
                return true;
            }
            return false;

        case ActionsDAG::ActionType::FUNCTION:
        {
            if (!node->function_base)
                return false;

            const auto & name = node->function_base->getName();

            if (name == "and" || name == "or" || name == "not")
            {
                out.type = name == "and" ? Predicate::Type::And : (name == "or" ? Predicate::Type::Or : Predicate::Type::Not);
                out.children.resize(node->children.size());
                for (size_t i = 0; i < node->children.size(); ++i)
                    if (!collectTextIndexPredicate(node->children[i], out.children[i]))
                        return false;
                return true;
            }

            /// Transparent wrappers that do not change which rows pass.
            if ((name == "_CAST" || name == "CAST") && !node->children.empty())
                return collectTextIndexPredicate(node->children.front(), out);

            return false;
        }

        default:
            return false;
    }
}

struct MatchedSubtree
{
    ReadFromMergeTree * reading = nullptr;
    QueryPlan::Node * read_node = nullptr;
    /// Conjunction of the text-index predicates gating the read (from FilterSteps and PREWHERE).
    ColumnPredicate predicate{.type = Predicate::Type::And, .column = {}, .children = {}};
};

/// Matches Aggregating -> (Expression|Filter)* -> ReadFromMergeTree and collects its text-predicate columns.
std::optional<MatchedSubtree> matchSubtree(QueryPlan::Node & aggregating_node)
{
    MatchedSubtree matched;

    QueryPlan::Node * current = &aggregating_node;
    while (true)
    {
        if (current->children.size() != 1)
            return {};

        QueryPlan::Node * child = current->children.front();
        IQueryPlanStep * step = child->step.get();

        if (auto * reading = typeid_cast<ReadFromMergeTree *>(step))
        {
            matched.reading = reading;
            matched.read_node = child;
            break;
        }

        if (auto * filter = typeid_cast<FilterStep *>(step))
        {
            const ActionsDAG & dag = filter->getExpression();
            const auto * filter_node = &dag.findInOutputs(filter->getFilterColumnName());
            if (!collectTextIndexPredicate(filter_node, matched.predicate.children.emplace_back()))
                return {};
        }
        else if (!typeid_cast<ExpressionStep *>(step))
            return {};

        current = child;
    }

    /// The text predicate often lives in PREWHERE after PREWHERE optimization.
    if (const auto & prewhere = matched.reading->getPrewhereInfo())
    {
        const auto * prewhere_node = &prewhere->prewhere_actions.findInOutputs(prewhere->prewhere_column_name);
        if (!collectTextIndexPredicate(prewhere_node, matched.predicate.children.emplace_back()))
            return {};
    }

    /// Without a text-index predicate this is a plain count already handled by trivial/minmax count.
    if (matched.predicate.children.empty())
        return {};

    if (matched.predicate.children.size() == 1)
    {
        ColumnPredicate single = std::move(matched.predicate.children.front());
        matched.predicate = std::move(single);
    }

    return matched;
}

/// Guards only proceed when the part-wide cardinalities equal the true row count.
bool guardsHold(const ReadFromMergeTree & reading)
{
    auto context = reading.getContext();

    /// Each parallel replica would independently sum all parts -> N-times overcount.
    if (reading.isParallelReadingFromReplicas())
        return false;

    if (reading.getDistributedReadBucketCount() > 0)
        return false;

    /// `ReadFromTextIndexCount` is not serializable; skip when the plan may be serialized and shipped.
    if (context->getSettingsRef()[Setting::serialize_query_plan])
        return false;

    /// The rewrite bypasses the reader's `checkLimits`, so mirror its decision here: bail on `max_concurrent_queries`
    /// (it needs an execution-lifetime holder we cannot keep) and when the read exceeds `max_partitions_to_read`
    /// (the reader would then throw `TOO_MANY_PARTITIONS`); an under-limit read still uses the optimization.
    {
        const auto & data_settings = *reading.getDataSettings();

        if (data_settings[MergeTreeSetting::max_concurrent_queries] > 0)
            return false;

        const Int64 max_partitions_to_read = context->getSettingsRef()[Setting::max_partitions_to_read].changed
            ? context->getSettingsRef()[Setting::max_partitions_to_read]
            : data_settings[MergeTreeSetting::max_partitions_to_read];

        if (max_partitions_to_read > 0)
        {
            SetWithMemoryTracking<String> partitions;
            for (const auto & part_with_ranges : reading.getParts())
            {
                partitions.insert(part_with_ranges.data_part->info.getPartitionId());
                if (partitions.size() > static_cast<size_t>(max_partitions_to_read))
                    return false;
            }
        }
    }

    /// A transaction may see Outdated parts that the cardinalities do not reflect.
    if (context->getCurrentTransaction())
        return false;

    if (reading.isQueryWithFinal() || reading.isQueryWithSampling())
        return false;

    if (reading.getParts().empty())
        return false;

    auto analysis = reading.getAnalyzedResult();
    if (!analysis || analysis->total_marks_pk != analysis->selected_marks_pk)
        return false;

    const auto & indexes = reading.getIndexes();
    if (!indexes)
        return false;

    for (const auto & useful : indexes->skip_indexes.useful_indices)
        if (!useful.index->isTextIndex())
            return false;

    /// The effective row policy may belong to a wrapper such as `Alias`.
    if (reading.getRowLevelFilter())
        return false;

    /// Row policy filters rows the cardinality ignores; without a database name it can't be resolved, so fail closed.
    if (!reading.getStorageID().hasDatabase() || getEffectiveRowPolicyFilter(reading.getMergeTreeData(), context))
        return false;

    /// A pending DROP COLUMN (a metadata mutation) makes the reader return defaults, so the cardinalities are stale.
    /// Parts with a lightweight-delete mask are read as rows below; a mask in patch parts is covered by `hasPatchParts`.
    if (const auto & mutations = reading.getMutationsSnapshot();
        mutations
        && (mutations->hasDataMutations() || mutations->hasMetadataMutations() || mutations->hasPatchParts()))
        return false;

    if (reading.getStorageMetadata()->hasUniqueKey())
        return false;

    return true;
}

using ResolvedQuery = ReadFromTextIndexCount::ResolvedQuery;

/// Recovers the exact-mode text search queries of the predicate columns from the index read tasks; all of them must belong to one index.
bool resolvePredicate(const ReadFromMergeTree & reading, const ColumnPredicate & column_predicate, ResolvedQuery & resolved, Predicate & predicate)
{
    predicate.type = column_predicate.type;

    if (column_predicate.type != Predicate::Type::Query)
    {
        predicate.children.resize(column_predicate.children.size());
        for (size_t i = 0; i < column_predicate.children.size(); ++i)
            if (!resolvePredicate(reading, column_predicate.children[i], resolved, predicate.children[i]))
                return false;
        return true;
    }

    for (const auto & [index_name, task] : reading.getIndexReadTasks())
    {
        /// Only the task that produced this virtual column can resolve it.
        auto task_column_it = std::ranges::find(task.columns, column_predicate.column, &IndexReadTask::Column::name);
        if (task_column_it == task.columns.end() || !task.index.condition_template)
            continue;

        if (resolved.condition)
        {
            /// The queries are counted together from the posting lists of one index.
            if (resolved.index.index != task.index.index)
                return false;
        }
        else
        {
            auto condition = std::dynamic_pointer_cast<MergeTreeIndexConditionText>(task.index.condition_template->generateUnsubstituted());
            if (!condition)
                continue;

            resolved.index = task.index;
            resolved.condition = std::move(condition);
        }

        auto query = task_column_it->search_query;

        /// Hint mode keeps the original predicate, so only Exact is answerable from the index alone.
        if (query->getDirectReadMode() != TextIndexDirectReadMode::Exact)
            return false;

        /// Pattern/LIKE needs a posting scan. An exact phrase is matched from the positions in the index.
        if (!query->getPatterns().empty())
            return false;

        if (query->getTokens().empty())
            return false;

        predicate.query = std::move(query);
        return true;
    }

    return false;
}

bool hasPredicateType(const Predicate & predicate, Predicate::Type type)
{
    return predicate.type == type
        || std::ranges::any_of(predicate.children, [&](const Predicate & child) { return hasPredicateType(child, type); });
}

/// True if any query leaf of the predicate tree is an exact phrase.
bool hasPhraseQuery(const Predicate & predicate)
{
    return (predicate.type == Predicate::Type::Query && predicate.query->getSearchMode() == TextSearchMode::Phrase)
        || std::ranges::any_of(predicate.children, [&](const Predicate & child) { return hasPhraseQuery(child); });
}

std::optional<ResolvedQuery> recoverSearchQuery(const ReadFromMergeTree & reading, const ColumnPredicate & column_predicate)
{
    ResolvedQuery resolved;
    if (!resolvePredicate(reading, column_predicate, resolved, resolved.predicate))
        return {};

    /// `not` counts the rows outside the postings, but a text search function is not true on a NULL value.
    const bool has_not = hasPredicateType(resolved.predicate, Predicate::Type::Not);
    if (has_not && std::ranges::any_of(resolved.index.index->index.data_types, [](const DataTypePtr & type) { return canContainNull(*type); }))
        return {};

    /// In the `All` global mode, the analysis of a part fails all queries once one fails, which is right only for a conjunction.
    if ((has_not || hasPredicateType(resolved.predicate, Predicate::Type::Or)) && resolved.condition->getGlobalSearchMode() != TextSearchMode::Any)
        return {};

    /// A phrase is matched from the positions of one query, so it cannot be a leaf of a predicate tree.
    if (resolved.predicate.type != Predicate::Type::Query && hasPhraseQuery(resolved.predicate))
        return {};

    /// Without lazy cursors over compressed postings, a predicate tree would read every posting list whole.
    if (resolved.predicate.type != Predicate::Type::Query)
    {
        const auto * text_index = typeid_cast<const MergeTreeIndexText *>(resolved.index.index.get());
        const auto * codec = text_index ? text_index->getPostingListCodec() : nullptr;
        if (resolved.condition->getContext()->getSettingsRef()[Setting::text_index_posting_list_apply_mode] != TextIndexPostingListApplyMode::Lazy
            || !codec || codec->getType() == IPostingListCodec::Type::None)
            return {};
    }

    return resolved;
}

/// E.g. `token = "alpha"`, `tokens = ["alpha", "zeta"]` or `token = "alpha" AND NOT (token = "beta" OR token = "zeta")`.
void formatPredicate(WriteBuffer & out, const Predicate & predicate, const ITokenizer & tokenizer)
{
    if (predicate.type == Predicate::Type::Query)
    {
        if (predicate.query->getSearchMode() == TextSearchMode::Phrase)
        {
            const auto & phrase_tokens = predicate.query->getPhraseTokens();
            out << "phrase = [";
            for (size_t i = 0; i < phrase_tokens.size(); ++i)
                out << (i == 0 ? "" : ", ") << tokenizer.formatTokenForLogs(phrase_tokens[i]);
            out << "]";
            return;
        }

        const auto & query_tokens = predicate.query->getTokens();

        if (query_tokens.size() == 1)
        {
            out << "token = " << tokenizer.formatTokenForLogs(query_tokens.front());
        }
        else
        {
            out << "tokens = [";
            for (size_t i = 0; i < query_tokens.size(); ++i)
                out << (i == 0 ? "" : ", ") << tokenizer.formatTokenForLogs(query_tokens[i]);
            out << "]";
        }
        return;
    }

    for (size_t i = 0; i < predicate.children.size(); ++i)
    {
        if (predicate.type == Predicate::Type::Not)
            out << "NOT ";
        else if (i > 0)
            out << (predicate.type == Predicate::Type::And ? " AND " : " OR ");

        const auto & child = predicate.children[i];
        const bool parenthesize = child.type == Predicate::Type::And || child.type == Predicate::Type::Or;

        if (parenthesize)
            out << "(";
        formatPredicate(out, child, tokenizer);
        if (parenthesize)
            out << ")";
    }
}

/// E.g. "Trivial count from text index (idx, token = "alpha")" or "... (idx, tokens = ["alpha", "zeta"])"
/// or "... (idx, phrase = ["alpha", "zeta"])".
String makeStepDescription(const ResolvedQuery & resolved)
{
    WriteBufferFromOwnString description;
    description << "Trivial count from text index (" << resolved.index.index->index.name << ", ";
    formatPredicate(description, resolved.predicate, *resolved.condition->getTokenizer());
    description << ")";

    return description.str();
}

}

bool optimizeTrivialCountFromTextIndex(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings)
{
    auto component_guard = Coordination::setCurrentComponent("optimizeTrivialCountFromTextIndex");

    /// `ReadFromTextIndexCount` is not serializable, so it must not end up in a distributed plan fragment.
    /// `applyParallelReplicas` runs first and builds such fragments around the `ReadFromMergeTree` we would
    /// replace, so bail and let the reader be distributed across replicas as before.
    if (settings.make_distributed_plan || settings.enable_parallel_replicas)
        return false;

    /// The plan for automatic parallel replicas has no index analysis of its reads, so analyzing here would run it
    /// over the filter `processAndOptimizeTextIndexFunctions` already rewrote. There is nothing to gain either:
    /// when the single-node plan made this replacement, automatic parallel replicas does not consider the query.
    if (settings.find_single_node_read)
        return false;

    auto * aggregating = typeid_cast<AggregatingStep *>(node.step.get());
    if (!aggregating)
        return false;

    auto count_column = matchBareCount(*aggregating);
    if (!count_column)
        return false;

    auto matched = matchSubtree(node);
    if (!matched)
        return false;

    if (!matched->reading->getAnalyzedResult())
        matched->reading->setAnalyzedResult(matched->reading->selectRangesToRead());

    auto logger = getLogger("optimizeTrivialCountFromTextIndex");

    if (!guardsHold(*matched->reading))
    {
        LOG_DEBUG(logger, "Cannot apply the optimization: correctness guards do not hold");
        return false;
    }

    auto search_query = recoverSearchQuery(*matched->reading, matched->predicate);
    if (!search_query)
    {
        LOG_DEBUG(logger, "Cannot apply the optimization: cannot recover the text search query");
        return false;
    }

    /// Split the parts by index materialization (checksum lookups if materialized)
    const auto & text_index = *search_query->index.index;
    auto is_materialized_part = [&](const RangesInDataPart & part_with_ranges)
    {
        /// The index still holds the rows a lightweight delete masked, so such a part is read like an unindexed one.
        if (part_with_ranges.data_part->hasLightweightDelete())
            return false;
        return !!text_index.getDeserializedFormat(*part_with_ranges.data_part, text_index.getFileName());
    };

    const auto & all_parts = matched->reading->getParts();
    const size_t num_materialized_parts = std::ranges::count_if(all_parts, is_materialized_part);

    if (num_materialized_parts == 0)
    {
        LOG_DEBUG(logger, "Cannot apply the optimization because no part has the text index materialized without a lightweight delete");
        return false;
    }
    LOG_DEBUG(logger, "Applying the optimization: {} parts counted from the index, {} read as rows",
        num_materialized_parts, all_parts.size() - num_materialized_parts);

    const bool is_fully_materialized = num_materialized_parts == all_parts.size();

    RangesInDataParts indexed_parts;
    if (is_fully_materialized)
    {
        indexed_parts = all_parts;
    }
    else
    {
        /// Partially materialized index: count the indexed parts from the index and keep reading
        /// the rows of the unindexed parts, the same way aggregate projections handle parent parts.
        /// Partition the cloned analysis in place, so the parts are copied once and split by moves.
        auto analysis = std::make_shared<ReadFromMergeTree::AnalysisResult>(*matched->reading->getAnalyzedResult());
        auto & analysis_parts = analysis->parts_with_ranges;
        auto first_indexed = std::stable_partition(
            analysis_parts.begin(), analysis_parts.end(),
            [&](const RangesInDataPart & part_with_ranges) { return !is_materialized_part(part_with_ranges); });

        indexed_parts.reserve(num_materialized_parts);
        std::move(first_indexed, analysis_parts.end(), std::back_inserter(indexed_parts));
        analysis_parts.erase(first_indexed, analysis_parts.end());

        for (const auto & part_with_ranges : indexed_parts)
        {
            analysis->selected_parts -= 1;
            analysis->selected_marks -= part_with_ranges.getMarksCount();
            analysis->selected_rows -= part_with_ranges.getRowsCount();
            analysis->selected_ranges -= part_with_ranges.ranges.size();
        }
        matched->reading->setAnalyzedResult(std::move(analysis));
    }

    String description = makeStepDescription(*search_query);

    if (!matched->reading->getQueryInfo().is_internal && matched->reading->getContext()->hasQueryContext())
        matched->reading->getContext()->getQueryContext()->addUsedDataSkippingIndex(
            matched->reading->getMergeTreeData().getStorageID(), search_query->index.index->index.name);

    auto & source_node = nodes.emplace_back();
    source_node.step = std::make_unique<ReadFromTextIndexCount>(
        std::move(indexed_parts),
        std::move(*search_query),
        matched->reading->getReaderSettings(),
        *count_column,
        matched->reading->getNumStreams());
    source_node.step->setStepDescription(description, settings.max_step_description_length);

    if (is_fully_materialized)
    {
        aggregating->requestOnlyMergeForAggregateProjection(source_node.step->getOutputHeader());
        node.children.front() = &source_node;
    }
    else
    {
        node.step = aggregating->convertToAggregatingProjection(source_node.step->getOutputHeader());
        node.children.push_back(&source_node);
    }

    return true;
}

}
