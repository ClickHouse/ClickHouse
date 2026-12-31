#include <Storages/MergeTree/StorageFromMergeTreeProjection.h>

#include <Access/Common/AccessFlags.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Analyzer/Utils.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnSet.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Interpreters/Context.h>
#include <Interpreters/PreparedSets.h>
#include <Planner/PlannerContext.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/Sources/NullSource.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/ProjectionsDescription.h>
#include <Storages/SelectQueryInfo.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
}

namespace
{

bool usesSetFromSubquery(const ActionsDAG & actions);

bool usesSetFromSubquery(const IColumn & column)
{
    if (const auto * constant = typeid_cast<const ColumnConst *>(&column))
        return usesSetFromSubquery(constant->getDataColumn());
    if (const auto * column_set = typeid_cast<const ColumnSet *>(&column))
        return typeid_cast<const FutureSetFromSubquery *>(column_set->getData().get()) != nullptr;
    if (const auto * function = typeid_cast<const ColumnFunction *>(&column))
    {
        if (const auto * expression = typeid_cast<const FunctionExpression *>(function->getFunction().get());
            expression && usesSetFromSubquery(expression->getAcionsDAG()))
            return true;
        for (const auto & captured : function->getCapturedColumns())
            if (captured.column && usesSetFromSubquery(*captured.column))
                return true;
    }
    return false;
}

/// Also inside lambdas: their sets are captured columns, and their bodies are DAGs of their own.
bool usesSetFromSubquery(const ActionsDAG & actions)
{
    for (const auto & node : actions.getNodes())
    {
        if (node.column && usesSetFromSubquery(*node.column))
            return true;
        if (const auto * capture = typeid_cast<const FunctionCapture *>(node.function_base.get());
            capture && usesSetFromSubquery(capture->getAcionsDAG()))
            return true;
    }
    return false;
}

}

StorageFromMergeTreeProjection::StorageFromMergeTreeProjection(
    StorageID storage_id_, StoragePtr parent_storage_, StorageMetadataPtr parent_metadata_, ProjectionDescriptionRawPtr projection_)
    : IStorage(std::move(storage_id_))
    , parent_storage(std::move(parent_storage_))
    /// NOLINT(storage-cast): the table function resolves the source table before building this.
    , merge_tree(dynamic_cast<const MergeTreeData &>(*parent_storage))
    , parent_metadata(std::move(parent_metadata_))
    , projection(projection_)
{
    setInMemoryMetadata(*projection->metadata);
}

void StorageFromMergeTreeProjection::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    context->checkAccess(AccessType::SELECT, parent_storage->getStorageID());

    const auto parent_storage_id = parent_storage->getStorageID();
    auto row_policy_filter = getRowPolicyFilterForStorage(*parent_storage, context);

    const bool has_row_policy = row_policy_filter && !row_policy_filter->isAlwaysTrue();

    Names read_column_names = column_names;
    if (has_row_policy)
    {
        /// aggregate projections fold many parent rows into one state, so a per-row policy can't be applied
        if (projection->type != ProjectionDescription::Type::Normal)
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Cannot read from projection `{}` of table {} under a row policy: it is not a normal "
                "projection, so the policy cannot be enforced before aggregation",
                projection->name, parent_storage_id.getNameForLogs());

        /// the policy is on the parent table; enforce it here or the projection leaks hidden rows
        if (!query_info.planner_context || !query_info.table_expression)
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Cannot enforce the row policy of table {} on projection `{}` without the analyzer",
                parent_storage_id.getNameForLogs(), projection->name);

        for (const auto & policy : row_policy_filter->policies)
            if (context->hasQueryContext())
                context->getQueryContext()->addUsedRowPolicy(policy->getFullName().toString());

        ContextPtr row_policy_context;
        if (rowPolicyMayReadTables(row_policy_filter->expression, parent_metadata->getColumns()))
            row_policy_context = query_info.planner_context->getRowPolicyContext();
        auto policy_context
            = row_policy_context ? row_policy_context : makeContextForRowPolicyFilter(query_info.planner_context->getQueryContext());
        query_plan.addInterpreterContext(policy_context);

        FilterDAGInfo filter_info;
        try
        {
            /// resolve against the projection's own columns; anything it can't provide throws below
            /// a row policy is a stored definition: read table names in it as written
            auto filter_query_tree = buildFilterQueryTree(
                row_policy_filter->expression->clone(),
                query_info.table_expression,
                policy_context,
                query_info.planner_context->isViewSourceInSubqueries(),
                /*check_access_rights=*/ false,
                /*allow_compound_table_identifier_qualification=*/ false);
            filter_info = buildFilterInfo(
                std::move(filter_query_tree), query_info.table_expression, query_info.planner_context, {}, row_policy_context);

            /// the step that builds the sets of the query is already planned, so a set from a subquery would not be built
            if (usesSetFromSubquery(filter_info.actions))
                throw Exception(ErrorCodes::ACCESS_DENIED,
                    "Cannot read from projection `{}` of table {} because its row policy has a subquery, which is not "
                    "evaluated for this read, so it cannot be enforced",
                    projection->name, parent_storage_id.getNameForLogs());
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::UNKNOWN_IDENTIFIER && e.code() != ErrorCodes::NO_SUCH_COLUMN_IN_TABLE)
                throw;
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Cannot read from projection `{}` of table {} because its row policy references a column "
                "the projection does not store, so it cannot be enforced",
                projection->name, parent_storage_id.getNameForLogs());
        }

        /// pull in the policy's columns; reject virtuals the projection reorders (position-relative) or
        /// only exposes under a projection name absent on the parent (`_parent_part_offset`)
        static const NameSet not_row_preserving{
            "_part_offset", "_part_index", "_part_granule_offset", "_block_offset", "_block_number", "_parent_part_offset"};
        for (const auto & name : filter_info.actions.getRequiredColumnsNames())
        {
            if (not_row_preserving.contains(name))
                throw Exception(ErrorCodes::ACCESS_DENIED,
                    "Cannot read from projection `{}` of table {} because its row policy uses virtual column "
                    "`{}`, whose value the projection does not preserve, so it cannot be enforced",
                    projection->name, parent_storage_id.getNameForLogs(), name);
            if (std::find(read_column_names.begin(), read_column_names.end(), name) == read_column_names.end())
                read_column_names.push_back(name);
        }

        /// don't clobber a filter the planner already set for a policy on the table function (`_table_function.*`)
        if (query_info.row_level_filter)
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Cannot read from projection `{}` of table {}: a row policy already applies to the table "
                "function itself and cannot be combined with the parent table's row policy",
                projection->name, parent_storage_id.getNameForLogs());

        /// row-level filter runs before any user PREWHERE (a post-read filter would let PREWHERE see hidden rows)
        query_info.row_level_filter = std::make_shared<FilterDAGInfo>(std::move(filter_info));

        /// planner left trivial-LIMIT on (it checks this tf's storage id, which has no policy); n rows then filter could yield < n
        query_info.trivial_limit = 0;
    }

    /// A UNIQUE KEY parent rejects projection reads in the MergeTreeDataSelectExecutor
    /// constructor below (the universal projection-read chokepoint), since reading a
    /// projection part bypasses the parent's delete-bitmap filter.

    const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*storage_snapshot->data);
    const auto & parts = snapshot_data.parts;

    /// on-the-fly data mutations and patch parts are applied to the parent read but not to the projection
    /// (mutations_snapshot is cleared below), so under a policy the projection could show stale hidden rows
    if (has_row_policy
        && (snapshot_data.mutations_snapshot->hasDataMutations() || snapshot_data.mutations_snapshot->hasPatchParts()))
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot read from projection `{}` of table {} under a row policy while it has unmaterialized "
            "mutations, since the projection may show stale values the policy would hide",
            projection->name, parent_storage_id.getNameForLogs());

    RangesInDataParts projection_parts;
    for (const auto & part : *parts)
    {
        const auto & created_projections = part.data_part->getProjectionParts();
        auto it = created_projections.find(projection->name);
        if (it != created_projections.end())
        {
            /// likewise for pending alter and metadata mutations (e.g. `MODIFY COLUMN`, `DROP COLUMN`, `RENAME COLUMN`),
            /// which the parent read applies on the fly via `AlterConversions` but the projection read does not.
            /// The snapshot counters also include already finished mutations, so check the commands for this part.
            if (has_row_policy && !snapshot_data.mutations_snapshot->getOnFlyMutationCommandsForPart(part.data_part).empty())
                throw Exception(ErrorCodes::ACCESS_DENIED,
                    "Cannot read from projection `{}` of table {} under a row policy while part {} has unmaterialized "
                    "mutations, since the projection may show stale values the policy would hide",
                    projection->name, parent_storage_id.getNameForLogs(), part.data_part->name);

            projection_parts.push_back(
                RangesInDataPart(it->second, part.data_part, part.part_index_in_query, part.part_starting_offset_in_query));
        }
    }

    auto step = MergeTreeDataSelectExecutor(merge_tree, projection)
                    .readFromParts(
                        std::make_shared<RangesInDataParts>(projection_parts),
                        snapshot_data.mutations_snapshot->cloneEmpty(),
                        read_column_names,
                        storage_snapshot,
                        query_info,
                        context,
                        max_block_size,
                        num_streams);

    if (step)
    {
        query_plan.addStep(std::move(step));
    }
    else
    {
        auto read_nothing = ReadNothingStep::create(std::make_shared<const Block>(projection->sample_block));
        read_nothing->setStepDescription("Read from NullSource (Projection)");
        query_plan.addStep(std::move(read_nothing));
    }
}

StorageSnapshotPtr
StorageFromMergeTreeProjection::getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const
{
    /// The parent's snapshot is shared by every read of the parent table in the query, so it must carry the parent's metadata.
    auto parent_storage_snapshot = merge_tree.getStorageSnapshot(parent_metadata, query_context);
    const auto & parent_snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*parent_storage_snapshot->data);

    auto data = std::make_unique<MergeTreeData::SnapshotData>();
    data->storage = parent_snapshot_data.storage;
    data->parts = parent_snapshot_data.parts;
    data->mutations_snapshot = parent_snapshot_data.mutations_snapshot;

    return std::make_shared<StorageSnapshot>(*this, metadata_snapshot, std::move(data));
}

}
