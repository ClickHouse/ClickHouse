#include <DataTypes/IDataType.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Columns/ColumnConst.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/assert_cast.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Processors/QueryPlan/Optimizations/projectionsCommon.h>
#include <Storages/MergeTree/WhatIf/HypotheticalProjection.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/FieldToDataType.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/FunctionsLogical.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Storages/StorageReplicatedMergeTree.h>

#include <algorithm>
#include <cmath>
#include <functional>

namespace DB
{
namespace Setting
{
    extern const SettingsBool apply_deleted_mask;
    extern const SettingsBool apply_mutations_on_fly;
    extern const SettingsBool apply_patch_parts;
    extern const SettingsBool force_index_by_date;
    extern const SettingsBool force_primary_key;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 select_sequential_consistency;
    extern const SettingsBool parallel_replicas_support_projection;
    extern const SettingsUInt64 max_projection_rows_to_use_projection_index;
    extern const SettingsUInt64 min_table_rows_to_use_projection_index;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER;
}

namespace QueryPlanOptimizations
{

std::expected<void, std::string> canUseProjectionForReadingStep(ReadFromMergeTree * reading)
{
    /// TODO(unique-key): support projections, `_minmax_count_projection` included.
    if (reading->getStorageMetadata()->hasUniqueKey())
        return std::unexpected("the table has a UNIQUE KEY");

    if (reading->getAnalyzedResult() && reading->getAnalyzedResult()->readFromProjection())
        return std::unexpected("the read is already served by a projection");

    /// A distributed read (make_distributed_plan) was already turned into a sharded read by an
    /// earlier optimization pass. A projection match would replace this single read with a Union of
    /// the surviving-parts read and the projection read, and only one branch carries the sharded
    /// flag -> the branches expose different shard lists and makeDistributedPlan asserts on the
    /// mismatch. Keep the read whole; the projection optimization is a no-op for distributed reads.
    if (reading->getDistributedReadBucketCount() > 0)
        return std::unexpected("the read is part of a distributed plan");

    if (reading->isQueryWithFinal())
        return std::unexpected("the query uses FINAL");

    if (reading->isQueryWithSampling())
        return std::unexpected("the query uses SAMPLE");

    if (reading->readsInOrder())
        return std::unexpected("the read is in order of the sorting key");

    const auto & query_settings = reading->getContext()->getSettingsRef();

    if (reading->isParallelReadingEnabled())
    {
        /// The replicas leave what a projection answers without reading to the initiator's local plan.
        bool support_projection = ClusterProxy::canUseLocalPlanForParallelReplicas(reading->getContext())
            && query_settings[Setting::parallel_replicas_support_projection];

        if (!support_projection)
            return std::unexpected("parallel replicas are enabled without projection support");
    }

    auto mutations_snapshot = reading->getMutationsSnapshot();

    /// Don't use projections if have mutations to apply
    /// because we need to apply them on original data.
    if (mutations_snapshot->hasDataMutations() || mutations_snapshot->hasPatchParts())
        return std::unexpected("the table has unmaterialized mutations or patch parts");

    /// A projection part rebuilt by a lightweight delete does not store the deleted rows.
    if (!query_settings[Setting::apply_deleted_mask] && mutations_snapshot->hasLightweightDeletedMask())
        return std::unexpected("setting apply_deleted_mask is disabled and the table has lightweight-deleted rows");

    return {};
}

bool projectionBeatsParent(size_t projection_marks, size_t parent_marks, bool wins_tie)
{
    return projection_marks < parent_marks || (projection_marks == parent_marks && (parent_marks == 0 || wins_tie));
}

void rejectProjections(
    UnorderedMapWithMemoryTracking<String, String> & reject_reasons,
    const VectorWithMemoryTracking<const ProjectionDescription *> & projections,
    const VectorWithMemoryTracking<const ProjectionDescription *> & kept,
    const String & reason)
{
    for (const auto * projection : projections)
        if (!std::ranges::contains(kept, projection))
            reject_reasons.try_emplace(projection->name, reason);
}

void filterProjectionCandidates(VectorWithMemoryTracking<const ProjectionDescription *> & projections, const String & preferred_name)
{
    auto is_preferred = [&](const auto * projection) { return projection->name == preferred_name; };
    if (std::ranges::none_of(projections, is_preferred))
        return;

    std::erase_if(projections, std::not_fn(is_preferred));
}

PartitionIdToMaxBlockPtr getMaxAddedBlocks(ReadFromMergeTree * reading)
{
    ContextPtr context = reading->getContext();

    if (context->getSettingsRef()[Setting::select_sequential_consistency])
    {
        if (const auto * replicated = dynamic_cast<const StorageReplicatedMergeTree *>(&reading->getMergeTreeData()))
            return std::make_shared<PartitionIdToMaxBlock>(replicated->getMaxAddedBlocks());
    }

    return {};
}

bool isConstantOfLiteral(const ActionsDAG::Node & node, const Field & literal)
{
    if (node.type != ActionsDAG::ActionType::COLUMN || !node.column)
        return false;
    const auto * const_col = typeid_cast<const ColumnConst *>(node.column.get());
    if (!const_col)
        return false;

    /// The same value of another type is another argument: `a + 1.0` is not `a + 1`.
    /// `IDataType::equals` does not tell `Bool` from `UInt8`, the names do.
    const auto literal_type = applyVisitor(FieldToDataType<LeastSupertypeOnError::Variant>(), literal);
    if (literal_type->getName() != node.result_type->getName())
        return false;
    /// Nor does the name tell a `UInt64` literal that fits `Int64` from a `UInt64` cast:
    /// `if(c, a, 5607475129431807682)` is `Int64` only for the literal.
    if (isUInt64ThatCanBeInt64(literal_type) != isUInt64ThatCanBeInt64(node.result_type))
        return false;

    const Field value = const_col->getField();
    /// `-0.` equals `0.`, but `divide` tells them apart.
    if (value.getType() == Field::Types::Float64 && literal.getType() == Field::Types::Float64
        && std::signbit(value.safeGet<Float64>()) != std::signbit(literal.safeGet<Float64>()))
        return false;

    return accurateEquals(value, literal);
}

bool hasTypesOfContext(const ActionsDAG::Node & node, const ContextPtr & context)
{
    if (node.type == ActionsDAG::ActionType::ALIAS)
        return hasTypesOfContext(*node.children.front(), context);
    if (node.type != ActionsDAG::ActionType::FUNCTION)
        return true;
    if (!node.function_base)
        return false;

    for (const auto * child : node.children)
        if (!hasTypesOfContext(*child, context))
            return false;

    try
    {
        auto resolver = FunctionFactory::instance().tryGet(node.function_base->getName(), context);
        return resolver && resolver->build(getFunctionArgumentColumns(node))->getResultType()->equals(*node.result_type);
    }
    catch (const Exception &)
    {
        /// the settings of `context` can forbid what the query that resolved `node` allows, e.g. a `CAST` to `Time`
        return false;
    }
}

void QueryDAG::appendExpression(const ActionsDAG & expression)
{
    auto cloned = expression.clone();

    if (dag)
        dag->mergeInplace(std::move(cloned));
    else
        dag = std::move(cloned);
}

void QueryDAG::appendDescription(const IQueryPlanStep & step)
{
    const auto step_description = step.getStepDescription();
    if (step_description.empty())
        return;
    description = description.empty() ? String(step_description) : fmt::format("({} + {})", step_description, description);
}

static const ActionsDAG::Node * findInOutputs(ActionsDAG & dag, const std::string & name, bool remove)
{
    auto & outputs = dag.getOutputs();
    for (auto it = outputs.begin(); it != outputs.end(); ++it)
    {
        if ((*it)->result_name == name)
        {
            const auto * node = *it;

            /// We allow to use Null as a filter.
            /// In this case, result is empty. Ignore optimizations.
            if (node->result_type->onlyNull())
                return nullptr;

            if (!node->result_type->canBeUsedInBooleanContext())
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER,
                    "Illegal type {} of column {} for filter. Must be native integer or float type",
                    node->result_type->getName(), name);

            if (remove)
            {
                outputs.erase(it);
            }
            /// When the filter column survives (`remove == false`), it must be left alone:
            /// its `result_name` may also denote a downstream-used data column (e.g.
            /// `WHERE c GROUP BY c`), and replacing the output with a const-1 placeholder
            /// would corrupt that column for every consumer of `query.dag`.
            return node;
        }
    }

    return nullptr;
}

bool QueryDAG::buildImpl(QueryPlan::Node & node, ActionsDAG::NodeRawConstPtrs & filter_nodes)
{
    IQueryPlanStep * step = node.step.get();
    if (auto * reading = typeid_cast<ReadFromMergeTree *>(step))
    {
        if (const auto & row_level_filter = reading->getRowLevelFilter())
        {
            appendExpression(row_level_filter->actions);
            if (const auto * filter_expression = findInOutputs(*dag, row_level_filter->column_name, row_level_filter->do_remove_column))
                filter_nodes.push_back(filter_expression);
            else
                return false;
        }
        if (const auto & prewhere_info = reading->getPrewhereInfo())
        {
            appendExpression(prewhere_info->prewhere_actions);
            if (const auto * filter_expression
                = findInOutputs(*dag, prewhere_info->prewhere_column_name, prewhere_info->remove_prewhere_column))
                filter_nodes.push_back(filter_expression);
            else
                return false;
        }
        return true;
    }

    if (node.children.size() != 1)
        return false;

    if (!buildImpl(*node.children.front(), filter_nodes))
        return false;

    if (auto * expression = typeid_cast<ExpressionStep *>(step))
    {
        const auto & actions = expression->getExpression();
        if (actions.hasArrayJoin())
            return false;

        appendExpression(actions);
        appendDescription(*expression);
        return true;
    }

    if (auto * filter = typeid_cast<FilterStep *>(step))
    {
        const auto & actions = filter->getExpression();
        if (actions.hasArrayJoin())
            return false;

        appendExpression(actions);
        appendDescription(*filter);

        /// The projection read applies the filter in PREWHERE, so a stateful function below it would see fewer rows.
        if (hasRowDependentFunctions(*dag))
            return false;

        const auto * filter_expression = findInOutputs(*dag, filter->getFilterColumnName(), filter->removesFilterColumn());
        if (!filter_expression)
            return false;

        filter_nodes.push_back(filter_expression);
        optimize_constant_columns_after_filter = FilterStep::combineOptimizeConstantColumnsAfterFilter(
            optimize_constant_columns_after_filter, filter->getOptimizeConstantColumnsAfterFilter());
        return true;
    }

    return false;
}

bool QueryDAG::build(QueryPlan::Node & node)
{
    ActionsDAG::NodeRawConstPtrs filter_nodes;
    if (!buildImpl(node, filter_nodes))
        return false;

    if (!filter_nodes.empty())
    {
        filter_node = filter_nodes.back();

        if (filter_nodes.size() > 1)
        {
            /// Add a conjunction of all the filters.

            FunctionOverloadResolverPtr func_builder_and =
                std::make_unique<FunctionToOverloadResolverAdaptor>(
                    std::make_shared<FunctionAnd>());

            filter_node = &dag->addFunction(func_builder_and, std::move(filter_nodes), {});
        }
        else
        {
            /// Add an alias node around existing filter node.
            ///
            /// This simplifies downstream handling: regardless of whether the filter node is newly constructed
            /// or comes from the original query, we consistently wrap it so that it can be removed uniformly.
            ///
            /// We only remove nodes we added explicitly. Since original filter nodes may be reused elsewhere,
            /// we avoid altering them directly.
            ///
            /// The alias name is prefixed with an underscore to minimize collision risk, as such names
            /// are uncommon and not guaranteed to work in user queries.
            filter_node = &dag->addAlias(*filter_node, "_projection_filter");
        }

        auto & outputs = dag->getOutputs();
        outputs.insert(outputs.begin(), filter_node);
    }

    /// Remove materialize() and identity() wrappers from the combined DAG.
    /// This must happen after all expressions are merged and filter nodes are added
    /// back to outputs, because:
    /// 1. Removing wrappers before merging would change output column names (e.g.,
    ///    "materialize(name)" → "name"), causing subsequent merges to fail when they
    ///    try to match input names to the modified output names.
    /// 2. removeTrivialWrappers calls removeUnusedActions, which can invalidate raw
    ///    pointers (like filter_nodes) to nodes that are no longer reachable from outputs.
    if (dag)
        dag->removeTrivialWrappers();

    return true;
}

static size_t filterParts(ReadFromMergeTree::AnalysisResult & reading_select_result, auto && keep_part)
{
    size_t filtered_parts = 0;
    auto & parts_with_ranges = reading_select_result.parts_with_ranges;
    auto out = parts_with_ranges.begin();

    for (auto it = parts_with_ranges.begin(); it != parts_with_ranges.end(); ++it)
    {
        const auto & part = *it;
        if (keep_part(part))
        {
            if (out != it)
                *out = std::move(*it);
            ++out;
        }
        else
        {
            reading_select_result.selected_parts -= 1;
            reading_select_result.selected_marks -= part.getMarksCount();
            reading_select_result.selected_rows -= part.getRowsCount();
            reading_select_result.selected_ranges -= part.ranges.size();
            ++filtered_parts;
        }
    }

    parts_with_ranges.erase(out, parts_with_ranges.end());
    return filtered_parts;
}

static size_t filterPartsByProjection(
    ReadFromMergeTree::AnalysisResult & reading_select_result, const UnorderedSetWithMemoryTracking<const IMergeTreeDataPart *> & valid_parts)
{
    return filterParts(reading_select_result, [&](const auto & part) { return valid_parts.contains(part.data_part.get()); });
}

/// The previous index's totals are the next index's denominators. Splitting a read between a
/// projection and its parent is not filtering. Start a new baseline, just as before the first index.
static void startIndexBaseline(ReadFromMergeTree::AnalysisResult & read)
{
    auto & stats = read.index_stats;
    if (stats.empty() || (stats.back().num_parts_after == read.selected_parts && stats.back().num_granules_after == read.selected_marks))
        return;

    stats.push_back(ReadFromMergeTree::IndexStat{
        .type = ReadFromMergeTree::IndexType::None,
        .num_parts_after = read.selected_parts,
        .num_granules_after = read.selected_marks,
    });
}

static void copyProjectionCounts(ReadFromMergeTree::ProjectionStat & stat, const auto & source)
{
    stat.selected_parts = source.selected_parts;
    stat.selected_marks = source.selected_marks;
    stat.selected_rows = source.selected_rows;
    stat.selected_ranges = source.selected_ranges;
}

void refreshProjectionCandidate(ProjectionCandidate & candidate, const ParentPartsByPtr & parent_parts, UseProjectionsResult & result)
{
    auto & projection = *candidate.merge_tree_projection_select_result_ptr;
    if (projection.parts_with_ranges.size() + candidate.parent_parts.size() != parent_parts.size())
    {
        /// This analysis is also passed to `readFromParts`. Updating only the cost would still read
        /// the projection parts of parents eliminated by a later projection.
        if (filterParts(projection, [&](const auto & part) { return parent_parts.contains(part.parent_part.get()); }))
        {
            copyProjectionCounts(*candidate.stat, projection);
            if (projection.parts_with_ranges.empty() && !candidate.stat->filtered_parts)
            {
                /// Even under `prefer_optimize_projection`, an empty branch must not count as using this projection.
                candidate.stat->description = "all parts with this projection were removed by other filters";
                result.projection_reject_reasons.try_emplace(candidate.projection->name, candidate.stat->description);
                candidate.stat = nullptr;
                return;
            }
            startIndexBaseline(projection);
        }
    }

    candidate.sum_marks = projection.selected_marks;
    candidate.parent_rows = 0;
    for (const auto * part : candidate.parent_parts)
    {
        if (auto it = parent_parts.find(part); it != parent_parts.end())
        {
            candidate.sum_marks += it->second->getMarksCount();
            candidate.parent_rows += it->second->getRowsCount();
        }
    }
}

static constexpr auto part_filter_description = "Projection has been analyzed and is used for part-level filtering";
static constexpr auto row_filter_description = "Projection has been analyzed and will be applied during reading";

static void recordFilteringProjection(ReadFromMergeTree & reading, UseProjectionsResult & result, const String & name)
{
    if (!result.used_filtering_projections.insert(name).second)
        return;

    const auto & context = reading.getContext();
    if (!reading.getQueryInfo().is_internal && context->hasQueryContext())
    {
        context->getQueryContext()->addQueryAccessInfo(Context::QualifiedProjectionName
        {
            .storage_id = reading.getMergeTreeData().getStorageID(),
            .projection_name = name,
        });
    }
}

static void appendProjectionIndex(
    ReadFromMergeTree::AnalysisResult & parent, const ReadFromMergeTree::ProjectionStat & stat, const char * description)
{
    parent.index_stats.push_back(ReadFromMergeTree::IndexStat{
        .type = ReadFromMergeTree::IndexType::Projection,
        .name = stat.name,
        .description = description,
        .condition = stat.condition,
        .num_parts_after = parent.selected_parts,
        .num_granules_after = parent.selected_marks,
        .search_algorithm = stat.search_algorithm,
    });
}

static ReadFromMergeTree::ProjectionStat & addProjectionStat(
    ReadFromMergeTree & reading,
    UseProjectionsResult & result,
    ReadFromMergeTree::AnalysisResult & parent,
    const String & name,
    const ReadFromMergeTree::AnalysisResult & projection,
    size_t filtered_parts)
{
    auto & stat = parent.projection_stats.emplace_back();
    stat.name = name;
    for (const auto & index : projection.index_stats)
    {
        if (index.type == ReadFromMergeTree::IndexType::PrimaryKey)
        {
            stat.condition = index.condition;
            stat.search_algorithm = index.search_algorithm;
        }
    }
    copyProjectionCounts(stat, projection);
    stat.filtered_parts = filtered_parts;

    /// Whole parts are gone for good, even if this candidate does not win the read.
    /// Keep the counts from this point in the analysis. A later row filter cannot change them.
    if (filtered_parts)
    {
        recordFilteringProjection(reading, result, name);
        appendProjectionIndex(parent, stat, part_filter_description);
    }
    return stat;
}

void finalizeProjectionFilters(ReadFromMergeTree & reading, UseProjectionsResult & result)
{
    auto & desc = reading.getProjectionIndexReadDescription();
    if (desc.read_infos.empty())
        return;

    /// On a second visit even a one-mark part can have a filter installed by the first visit.
    /// Keep exactly the ranges assigned to parts the parent still reads.
    auto & parent = *reading.getAnalyzedResult();
    ProjectionIndexReadRangesByIndex retained;
    retained.reserve(std::min(parent.parts_with_ranges.size(), desc.read_ranges.size()));
    UnorderedMapWithMemoryTracking<String, ReadFromMergeTree::ProjectionStat> counts;
    for (const auto & part : parent.parts_with_ranges)
    {
        auto ranges = desc.read_ranges.extract(part.part_index_in_query);
        if (!ranges)
            continue;

        for (const auto & range : ranges.mapped())
        {
            auto & count = counts[range.data_part->name];
            ++count.selected_parts;
            count.selected_marks += range.getMarksCount();
            count.selected_rows += range.getRowsCount();
            count.selected_ranges += range.ranges.size();
        }
        retained.insert(std::move(ranges));
    }
    desc.read_ranges = std::move(retained);

    startIndexBaseline(parent);
    for (const auto & info : desc.read_infos)
    {
        const auto & name = info.projection->name;
        auto it = counts.find(name);
        const bool active = it != counts.end();
        if (active)
            recordFilteringProjection(reading, result, name);

        auto stat = std::ranges::find(parent.projection_stats, name, &ReadFromMergeTree::ProjectionStat::name);
        if (stat == parent.projection_stats.end())
            continue;
        if (!active)
        {
            stat->description = stat->filtered_parts ? part_filter_description
                : "Projection has been analyzed, but it does not filter the final read";
            continue;
        }

        stat->description = row_filter_description;
        copyProjectionCounts(*stat, it->second);
        if (!stat->filtered_parts)
            appendProjectionIndex(parent, *stat, row_filter_description);
        else
        {
            for (auto & index : parent.index_stats)
                if (index.type == ReadFromMergeTree::IndexType::Projection && index.name == name)
                    index.description = row_filter_description;
        }
    }

    std::erase_if(desc.read_infos, [&](const auto & info) { return !counts.contains(info.projection->name); });
}

void splitProjectionRead(
    ReadFromMergeTree::AnalysisResult & parent, const ProjectionCandidate & candidate, const QueryPlanStepPtr & replacement)
{
    filterPartsByProjection(parent, candidate.parent_parts);
    if (!parent.parts_with_ranges.empty())
    {
        if (!parent.index_stats.empty() && parent.index_stats.back().type == ReadFromMergeTree::IndexType::Projection)
            startIndexBaseline(parent);
        return;
    }

    auto * reading = typeid_cast<ReadFromMergeTree *>(replacement.get());
    if (!reading)
        return;

    /// A replaced parent never executes its row filters. Only part pruning is recorded at this point.
    /// Its counters do not belong to the replacement read's index sequence.
    for (const auto & index : parent.index_stats)
    {
        if (index.type != ReadFromMergeTree::IndexType::Projection || index.name == candidate.projection->name)
            continue;

        auto surviving = reading->getOrCreateAnalyzedResult();
        surviving->part_level_projection_index_stats.push_back(index);
        for (const auto & stat : parent.projection_stats)
        {
            if (stat.name == index.name && stat.filtered_parts)
            {
                surviving->projection_stats.push_back(stat);
                break;
            }
        }
    }
}

/// The projection's column set is re-derived from its query at every table load, so it can drift
/// from what an existing projection part stores (e.g. an ALIAS column selected by the projection
/// was re-pointed by ALTER, changing the materialized source column or the aggregate-state column
/// name). Reading a column the projection part lacks would fill defaults and return wrong data.
/// For each required column there are four cases:
///   (1) the projection part stores the column:
///       usable, keep checking.
///   (2) the column is virtual:
///       usable, it is synthesized by the reading step and never stored.
///   (3) the projection part lacks it, and either the parent part still stores it or it is not a
///       parent TABLE column at all (a drifted alias-derived or aggregate-state column):
///       drift, read from the parent instead.
///   (4) the projection part lacks it, the parent part lacks it too, and it is a parent TABLE column:
///       legitimate, the column was added after the part was written, so the default fill is correct
///       and identical on either read path (see 04412).
static bool projectionPartHasRequiredColumns(
    const IMergeTreeDataPart & projection_part,
    const IMergeTreeDataPart & parent_part,
    const ProjectionDescription & projection,
    const StorageMetadataPtr & parent_metadata,
    const Names & required_column_names)
{
    const auto & parent_table_columns = parent_metadata->getColumns();

    /// The primary index of the part is read with the key of the projection, so the part must have the columns of that key.
    if (!std::ranges::all_of(projection.metadata->getColumnsRequiredForPrimaryKey(), [&](const auto & name) { return projection_part.tryGetColumn(name).has_value(); }))
        return false;

    /// A read that needs no column still reads one column of the part, so the projection must have that column now.
    if (required_column_names.empty())
        return std::ranges::all_of(
            projection_part.getColumns(), [&](const auto & column) { return projection.metadata->getColumns().has(column.name); });

    for (const auto & name : required_column_names)
    {
        /// (1) Stored by the projection part.
        if (projection_part.tryGetColumnForTable(name, parent_table_columns))
            continue;

        /// (2) Virtual column, provided by the reading step.
        if (projection.metadata->virtuals.has(name))
            continue;

        /// (3) Drift: the parent part still stores the column, or it is not a stored table column,
        /// so the projection part is stale for it and must not be read.
        if (parent_part.tryGetColumnForTable(name, parent_table_columns)
            || !parent_table_columns.hasColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name))
            return false;

        /// (4) Legitimate late-added table column, missing from both parts; the default fill matches.
    }

    return true;
}

/// Pending metadata mutations (`RENAME COLUMN` / `DROP COLUMN`) are applied at read time by the
/// `AlterConversions` of the parent part only; a projection part is read without them. So until such a
/// mutation rewrites the part, its projection part may still carry a column the metadata no longer has
/// under that name: after `DROP COLUMN c, ADD COLUMN c` the projection would return the old values of
/// `c` instead of the new column's default. Such a part is read from the parent part instead.
/// Only the mutations touching a column the projection holds or the read needs (for `RENAME COLUMN`,
/// both the old and the new name) matter: a pending drop of an unrelated column keeps the projection usable.
static bool partHasPendingMetadataMutationsOnColumns(
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const MergeTreeData::DataPartPtr & part,
    const ProjectionDescription & projection,
    const Names & required_column_names)
{
    if (!mutations_snapshot->hasMetadataMutations())
        return false;

    auto is_affected = [&](const String & name)
    {
        if (name.empty())
            return false;
        return std::find(projection.required_columns.begin(), projection.required_columns.end(), name) != projection.required_columns.end()
            || projection.sample_block.has(name)
            || std::find(required_column_names.begin(), required_column_names.end(), name) != required_column_names.end();
    };

    /// Only the mutations newer than the part apply to it: the snapshot may also hold finished ones.
    for (const auto & command : mutations_snapshot->getOnFlyMutationCommandsForPart(part))
    {
        if (!AlterConversions::isSupportedMetadataMutation(command.type))
            continue;

        if (is_affected(command.column_name) || is_affected(command.rename_to))
            return true;
    }

    return false;
}

/// Projection candidate analysis is an optional optimization: when the filter does not constrain
/// a projection's primary key, the candidate is rejected, not the query. The `force_primary_key`
/// and `force_index_by_date` guardrails apply to the main table read, which is analyzed with the
/// original context, so disable them for the analysis of projection parts. Otherwise a query
/// whose filter uses the main table's primary key fails with `INDEX_NOT_USED` as soon as the
/// table has an unrelated projection. The guardrail is enforced on the chosen plan instead: a
/// candidate whose key is unused is not eligible to serve the read (see the `pk_condition_useful`
/// checks below).
static ContextPtr getContextForProjectionAnalysis(const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::force_primary_key] && !settings[Setting::force_index_by_date])
        return context;

    auto projection_context = Context::createCopy(context);
    projection_context->setSetting("force_primary_key", false);
    projection_context->setSetting("force_index_by_date", false);
    return projection_context;
}

bool analyzeProjectionCandidate(
    ReadFromMergeTree & reading,
    UseProjectionsResult & result,
    ProjectionCandidate & candidate,
    const MergeTreeDataSelectExecutor & reader,
    MergeTreeData::MutationsSnapshotPtr empty_mutations_snapshot,
    const Names & required_column_names,
    ReadFromMergeTree::AnalysisResult & parent_reading_select_result,
    const SelectQueryInfo & projection_query_info,
    const ContextPtr & context,
    const HypotheticalProjection * hypothetical_projection,
    const Names & lazily_read_column_names)
{
    const auto & parent_metadata = reading.getStorageMetadata();
    const auto & parent_mutations_snapshot = reading.getMutationsSnapshot();

    /// The columns a projection part has to have to serve its part: the ones of the read, and the ones a lazy read reads
    /// from it. A part can lack a column its projection has now, e.g. after an `ALIAS` the projection selects changed.
    Names part_column_names = required_column_names;
    part_column_names.insert(part_column_names.end(), lazily_read_column_names.begin(), lazily_read_column_names.end());

    RangesInDataParts projection_parts;
    size_t parent_parts_sum_marks = 0;
    for (const auto & part_with_ranges : parent_reading_select_result.parts_with_ranges)
    {
        const auto & created_projections = part_with_ranges.data_part->getProjectionParts();
        auto it = created_projections.find(candidate.projection->name);
        MergeTreeDataPartPtr projection_part = it != created_projections.end() && !it->second->is_broken ? it->second : nullptr;
        if (!projection_part && hypothetical_projection && candidate.projection == &hypothetical_projection->projection)
            projection_part = hypothetical_projection->findPart(part_with_ranges.data_part->name);
        /// A projection part returns every matching row of its part, so it cannot replace a read cut by exact counting.
        if (projection_part
            && !(parent_reading_select_result.exact_ranges_excluded && !part_with_ranges.exact_ranges.empty())
            && projectionPartHasRequiredColumns(
                *projection_part, *part_with_ranges.data_part, *candidate.projection, parent_metadata, part_column_names)
            && !partHasPendingMetadataMutationsOnColumns(
                parent_mutations_snapshot, part_with_ranges.data_part, *candidate.projection, part_column_names))
        {
            projection_parts.push_back(RangesInDataPart(
                projection_part,
                part_with_ranges.data_part,
                part_with_ranges.part_index_in_query,
                part_with_ranges.part_starting_offset_in_query));
        }
        else
        {
            candidate.parent_parts.emplace(part_with_ranges.data_part.get());
            parent_parts_sum_marks += part_with_ranges.getMarksCount();
            candidate.parent_rows += part_with_ranges.getRowsCount();
        }
    }

    if (projection_parts.empty())
        return false;

    ReadFromMergeTree::AnalysisResultPtr projection_result_ptr = reader.estimateNumMarksToRead(
        std::move(projection_parts),
        empty_mutations_snapshot,
        required_column_names,
        candidate.projection->metadata,
        projection_query_info,
        reading.getTopKFilterInfo(),
        getContextForProjectionAnalysis(context),
        context->getSettingsRef()[Setting::max_threads],
        /*max_block_numbers_to_read=*/nullptr,
        /// The candidate's marks are reused by the projection read, so it must not consult the cache
        /// when the analyzed read has it disabled for correctness (`disableQueryConditionCache`).
        reading.isQueryConditionCacheAllowed(),
        reading.isTopKPrewhereQueryConditionCacheAllowed());

    /// If projection analysis exceeded limits, skip this candidate
    if (!projection_result_ptr->isUsable())
        return false;

    UnorderedSetWithMemoryTracking<const IMergeTreeDataPart *> valid_parts = candidate.parent_parts;
    for (auto & part : projection_result_ptr->parts_with_ranges)
        valid_parts.emplace(part.data_part->getParentPart());

    /// Remove ranges whose data parts are fully filtered by projection.
    const size_t filtered_parts = filterPartsByProjection(parent_reading_select_result, valid_parts);
    /// `force_primary_key` rules out the projection read, but any whole-part pruning still applies.
    const bool key_unused_under_force_primary_key
        = context->getSettingsRef()[Setting::force_primary_key] && !projection_result_ptr->pk_condition_useful;
    if (key_unused_under_force_primary_key && !filtered_parts)
        return false;

    auto & stat = addProjectionStat(
        reading, result, parent_reading_select_result, candidate.projection->name, *projection_result_ptr, filtered_parts);

    if (key_unused_under_force_primary_key)
    {
        stat.description = part_filter_description;
        return false;
    }
    candidate.stat = &stat;

    candidate.merge_tree_projection_select_result_ptr = std::move(projection_result_ptr);
    candidate.sum_marks = candidate.merge_tree_projection_select_result_ptr->selected_marks + parent_parts_sum_marks;

    return true;
}

void recordHypotheticalOutcome(
    HypotheticalProjection & hypothetical, const UseProjectionsResult & result, const ProjectionCandidate * candidate, bool chosen)
{
    auto & outcome = hypothetical.outcome;
    if (auto it = result.projection_reject_reasons.find(hypothetical.projection.name); it != result.projection_reject_reasons.end())
        outcome.reason = it->second;
    if (candidate && candidate->stat)
    {
        outcome.marks = candidate->sum_marks;
        outcome.rows = candidate->stat->selected_rows + candidate->parent_rows;
        outcome.chosen = chosen;
        if (!candidate->stat->description.empty())
            outcome.reason = candidate->stat->description;
        if (candidate->merge_tree_projection_select_result_ptr)
            for (const auto & part : candidate->merge_tree_projection_select_result_ptr->parts_with_ranges)
                outcome.ranges[part.parent_part->name] = part.ranges;
    }
    outcome.forced = outcome.forced && outcome.chosen;
}

void filterPartsAndCollectProjectionCandidates(
    ReadFromMergeTree & reading,
    UseProjectionsResult & result,
    const ProjectionDescription & projection,
    const MergeTreeDataSelectExecutor & reader,
    MergeTreeData::MutationsSnapshotPtr empty_mutations_snapshot,
    ReadFromMergeTree::AnalysisResult & parent_reading_select_result,
    const SelectQueryInfo & projection_query_info,
    const ActionsDAG::Node * filter_node,
    const ContextPtr & context)
{
    RangesInDataParts projection_parts;
    UnorderedSetWithMemoryTracking<const IMergeTreeDataPart *> valid_parts;

    /// A later pass sees a subset of the same parent parts. Keep the installed filter even
    /// if its remaining projection parts would no longer make the cut in isolation.
    auto & desc = reading.getProjectionIndexReadDescription();
    if (std::ranges::any_of(desc.read_infos, [&](const auto & info) { return info.projection == &projection; }))
        return;

    /// Route a drifted projection part (see projectionPartHasRequiredColumns) to a parent read rather
    /// than evaluating the filter over it, which would prune the wrong parent rows. Only the filter
    /// inputs the projection provides matter; the index-based mark estimate below is safe on its own.
    /// Defensive: such a part cannot currently reach here (a projection sort/INDEX column may not be an
    /// ALIAS, the only known drift source).
    const auto parent_metadata = reading.getStorageMetadata();
    Names filter_required_columns;
    if (projection_query_info.filter_actions_dag)
    {
        for (const auto & name : projection_query_info.filter_actions_dag->getRequiredColumnsNames())
        {
            if (projection.sample_block.has(name))
                filter_required_columns.push_back(name);
        }
    }

    for (const auto & part_with_ranges : parent_reading_select_result.parts_with_ranges)
    {
        const auto & created_projections = part_with_ranges.data_part->getProjectionParts();
        auto it = created_projections.find(projection.name);
        if (it != created_projections.end() && !it->second->is_broken
            && projectionPartHasRequiredColumns(
                *it->second, *part_with_ranges.data_part, projection, parent_metadata, filter_required_columns)
            && !partHasPendingMetadataMutationsOnColumns(
                reading.getMutationsSnapshot(), part_with_ranges.data_part, projection, filter_required_columns))
        {
            RangesInDataPart projection_part(
                it->second,
                part_with_ranges.data_part,
                part_with_ranges.part_index_in_query,
                part_with_ranges.part_starting_offset_in_query);

            projection_part.parent_ranges.reserve(part_with_ranges.ranges.size());
            for (const auto & range : part_with_ranges.ranges)
            {
                size_t begin = part_with_ranges.data_part->index_granularity->getMarkStartingRow(range.begin);
                size_t end = part_with_ranges.data_part->index_granularity->getMarkStartingRow(range.end);
                projection_part.parent_ranges.emplace_back(begin, end);
                projection_part.parent_ranges.total_rows += end - begin;
            }
            projection_part.parent_ranges.max_part_offset = part_with_ranges.data_part->rows_count - 1;
            projection_parts.push_back(std::move(projection_part));
        }
        else
        {
            valid_parts.emplace(part_with_ranges.data_part.get());
        }
    }

    if (projection_parts.empty())
        return;

    auto projection_marks_to_read = projection_parts.getMarksCountAllParts();

    size_t max_projection_rows_to_use_projection_index = context->getSettingsRef()[Setting::max_projection_rows_to_use_projection_index];
    size_t min_table_rows_to_use_projection_index = context->getSettingsRef()[Setting::min_table_rows_to_use_projection_index];

    /// Otherwise the analysis below only decides which parent parts have no matching rows.
    const bool may_use_projection_index = projection.sample_block.has("_parent_part_offset")
        && max_projection_rows_to_use_projection_index > 0
        && std::any_of(
            projection_parts.begin(),
            projection_parts.end(),
            [&](const auto & part) { return part.parent_ranges.total_rows >= min_table_rows_to_use_projection_index; });

    /// Always request `_parent_part_offset` for projection analysis, even if the column does not exist. This does not
    /// affect the analysis itself. Later code will not use it as an index if the column is missing.
    static Names required_column_names = {"_parent_part_offset"};
    auto projection_result_ptr = reader.estimateNumMarksToRead(
        std::move(projection_parts),
        empty_mutations_snapshot,
        required_column_names,
        projection.metadata,
        projection_query_info,
        reading.getTopKFilterInfo(),
        getContextForProjectionAnalysis(context),
        context->getSettingsRef()[Setting::max_threads],
        /*max_block_numbers_to_read=*/nullptr,
        /// The result filters the parts of the actual read, so keep the read's own cache gate.
        reading.isQueryConditionCacheAllowed(),
        reading.isTopKPrewhereQueryConditionCacheAllowed(),
        /*stop_at_first_match=*/ !may_use_projection_index);

    /// Projection has no filtering effect, skip it
    if (projection_result_ptr->selected_marks == projection_marks_to_read)
        return;

    /// Under `force_primary_key`, read the projection index only when its own key did the filtering.
    /// Marks can also be dropped without the key (through the query condition cache), which would
    /// otherwise let a full-scan projection read in. Part-level pruning below stays: it only removes
    /// parent parts whose ranges are proven empty and reads nothing from the projection.
    bool projection_index_allowed
        = !context->getSettingsRef()[Setting::force_primary_key] || projection_result_ptr->pk_condition_useful;

    bool in_use = false;
    for (auto & part : projection_result_ptr->parts_with_ranges)
    {
        valid_parts.emplace(part.data_part->getParentPart());
        if (projection_index_allowed && projection.sample_block.has("_parent_part_offset")
            && part.getRowsCount() <= max_projection_rows_to_use_projection_index
            && part.parent_ranges.total_rows >= min_table_rows_to_use_projection_index)
        {
            desc.read_ranges[part.part_index_in_query].push_back(std::move(part));
            in_use = true;
        }
    }

    /// Remove ranges whose data parts are fully filtered by projection.
    size_t filtered_parts = filterPartsByProjection(parent_reading_select_result, valid_parts);

    if (in_use)
    {
        NameSet available_inputs;
        available_inputs.reserve(projection.sample_block.columns());
        for (const auto & column : projection.sample_block)
            available_inputs.emplace(column.name);

        auto prewhere_info = std::make_shared<PrewhereInfo>();
        prewhere_info->prewhere_actions
            = projection_query_info.filter_actions_dag->restrictFilterDAGToInputs(filter_node, available_inputs);
        prewhere_info->need_filter = true;
        prewhere_info->prewhere_column_name = prewhere_info->prewhere_actions.getOutputs().front()->result_name;
        prewhere_info->remove_prewhere_column = true;

        const ActionsDAG::Node * parent_part_offset_node = nullptr;
        for (const auto * input : prewhere_info->prewhere_actions.getInputs())
        {
            if (input->result_name == "_parent_part_offset")
            {
                parent_part_offset_node = input;
                break;
            }
        }

        if (parent_part_offset_node == nullptr)
            parent_part_offset_node = &prewhere_info->prewhere_actions.addInput("_parent_part_offset", make_intrusive<DataTypeUInt64>());

        prewhere_info->prewhere_actions.getOutputs().emplace_back(parent_part_offset_node);
        desc.read_infos.emplace_back(&projection, std::move(prewhere_info));
    }

    if (in_use || filtered_parts > 0)
    {
        auto & stat = addProjectionStat(reading, result, parent_reading_select_result, projection.name, *projection_result_ptr, filtered_parts);
        if (filtered_parts)
            stat.description = part_filter_description;
    }
}

void fallbackToLocalProjectionReading(const QueryPlanStepPtr & projection_reading)
{
    /// When parallel replicas is enabled, if the result may contains both the projection stream and the parent part stream.
    /// -------------------------------------------------------------------------------------------
    ///                                                 AggregatingProjection
    ///  ReadFromMergeTree  ---is replaced by--->           ReadFromMergeTree (part)
    ///                                                     ReadFromMergeTree (projection)
    /// -------------------------------------------------------------------------------------------
    /// The coordinator does not support reading from two streams at the moment, so read projections are performed directly on the initial replica.
    auto * reading_from_projection = typeid_cast<ReadFromMergeTree *>(projection_reading.get());
    if (reading_from_projection && reading_from_projection->isParallelReadingEnabled())
        reading_from_projection->clearParallelReadingExtension();
}

}
}
