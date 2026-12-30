#include <unordered_set>
#include <Analyzer/Passes/DisableParallelReplicasPass.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/createUniqueAliasesIfNecessary.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Planner/CollectSets.h>
#include <Planner/CollectTableExpressionData.h>
#include <Planner/Planner.h>
#include <Planner/PlannerContext.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/StorageDummy.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageMergeTreeAnalyzeIndexes.h>
#include <Storages/StorageProxy.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Parsers/ASTSelectQuery.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/System/getQueriedColumnsMaskAndHeader.h>
#include <Access/Common/AccessFlags.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/ISource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Interpreters/Context.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
}

///
/// MergeTreeAnalyzeIndexSource
///
class MergeTreeAnalyzeIndexSource final : public ISource, WithContext
{
public:
    MergeTreeAnalyzeIndexSource(
        SharedHeader header_,
        std::vector<UInt8> columns_mask_,
        const StoragePtr & storage_,
        const SelectQueryInfo & query_info_,
        size_t num_streams_,
        MergeTreeData::DataPartsVector data_parts_,
        MergeTreeSettingsPtr table_settings_,
        const ASTPtr & predicate_,
        const OptionalVectorSearchParameters & vector_search_parameters_,
        ContextPtr context_)
        : ISource(header_)
        , WithContext(context_)
        , header(std::move(header_))
        , columns_mask(std::move(columns_mask_))
        , storage(storage_)
        , query_info(query_info_)
        , num_streams(num_streams_)
        , predicate(predicate_)
        , vector_search_parameters(vector_search_parameters_)
        , data_parts(std::move(data_parts_))
        , table_settings(std::move(table_settings_))
    {
    }

    String getName() const override { return "MergeTreeAnalyzeIndexes"; }

protected:
    Chunk generate() override
    {
        if (std::exchange(analyzed, true))
            return {};

        if (data_parts.empty())
            return {};

        auto component_guard = Coordination::setCurrentComponent("MergeTreeAnalyzeIndexSource::generate");

        auto ranges = getIndexAnalysis();
        MutableColumns res_columns = header->cloneEmptyColumns();

        std::unordered_set<std::string> processed_parts;

        for (const auto & ranges_in_part : ranges)
        {
            size_t src_index = 0;
            size_t res_index = 0;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(ranges_in_part.data_part->name);
                ++res_index;
            }
            ++src_index;

            /// ranges
            if (columns_mask[src_index])
            {
                Array field;
                for (const auto & range : ranges_in_part.ranges)
                    field.push_back(Tuple{range.begin, range.end});
                res_columns[res_index]->insert(std::move(field));
                ++res_index;
            }
            ++src_index;

            processed_parts.insert(ranges_in_part.data_part->name);
        }

        /// Add existing parts, but filtered out into the result.
        for (const auto & part : data_parts)
        {
            if (processed_parts.contains(part->name))
                continue;

            size_t src_index = 0;
            size_t res_index = 0;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(part->name);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insertDefault();
                ++res_index;
            }
            ++src_index;
        }

        size_t rows = res_columns.front()->size();
        return Chunk(std::move(res_columns), rows);
    }

    RangesInDataParts getIndexAnalysis()
    {
        const auto & context = getContext();

        auto reader_settings = MergeTreeReaderSettings::createForQuery(context, *table_settings, query_info);

        const auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
        const auto * merge_tree_data = castStorage<MergeTreeData>(storage, DeferredTable::Load).get();
        if (!merge_tree_data)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Storage MergeTreeAnalyzeIndexes expected MergeTree table, got: {}", storage->getName());

        std::optional<ActionsDAG> filter_dag;
        if (predicate)
        {
            auto execution_context = Context::createCopy(context);
            execution_context->setSetting("enable_parallel_blocks_marshalling", false);

            auto expression = buildQueryTree(predicate, execution_context);

            auto dummy_storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, metadata_snapshot->getColumns());
            auto fake_table_expression = std::make_shared<TableNode>(dummy_storage, execution_context);

            QueryAnalyzer analyzer(false);
            analyzer.resolveConstantExpression(expression, fake_table_expression, execution_context);

            /// addQueryTreePasses does not run on this tree, so this pass has to be invoked
            /// here: a correlated subquery must not be read with parallel replicas.
            DisableParallelReplicasPass{}.run(expression, execution_context);

            GlobalPlannerContextPtr global_planner_context = std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
            auto planner_context = std::make_shared<PlannerContext>(execution_context, global_planner_context, SelectQueryOptions{});

            collectSourceColumns(expression, planner_context, /*keep_alias_columns=*/ false);
            collectSets(expression, *planner_context);

            ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
            auto [actions, correlated_subtrees] = buildActionsDAGFromExpressionNode(
                expression,
                /*input_columns=*/ {},
                planner_context,
                empty_correlated_columns_set);
            correlated_subtrees.assertEmpty("in constant expression without query context");

            auto subquery_options = SelectQueryOptions{}.subquery();
            subquery_options.forceMaterializeCTE();
            subquery_options.ignore_limits = false;
            for (auto & subquery : planner_context->getPreparedSets().getSubqueries())
            {
                auto query_tree = subquery->detachQueryTree();
                createUniqueAliasesIfNecessary(query_tree, execution_context);
                /// The `Planner` mutates the options it is given (see `Planner::markDistributedPlanContext`),
                /// so each subquery gets its own copy and cannot affect the planning of its siblings.
                SelectQueryOptions current_subquery_options = subquery_options;
                Planner subquery_planner(
                    query_tree,
                    current_subquery_options,
                    std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{}));
                subquery_planner.buildQueryPlanIfNeeded();

                auto subquery_plan = std::move(subquery_planner).extractQueryPlan();
                subquery->setQueryPlan(std::make_unique<QueryPlan>(std::move(subquery_plan)));
            }

            filter_dag.emplace(std::move(actions));
        }

        const auto & parts_ranges = RangesInDataParts{data_parts};

        const StorageSnapshotPtr storage_snapshot = storage->getStorageSnapshot(metadata_snapshot, context);
        const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*storage_snapshot->data);

        /// the filter can mix conditions before and after a merge of FINAL, so only the initiator derives bounds of chains
        auto index_context = Context::createCopy(context);
        index_context->setSetting("optimize_and_compare_chain", false);

        std::optional<ReadFromMergeTree::Indexes> indexes;
        ReadFromMergeTree::buildIndexes(
            indexes,
            filter_dag ? &filter_dag.value() : nullptr,
            *merge_tree_data,
            parts_ranges,
            vector_search_parameters,
            /*top_k_filter_info=*/ std::nullopt,
            index_context,
            query_info,
            metadata_snapshot);

        /// TODO: we may also want to support query condition cache here as well

        ReadFromMergeTree::AnalysisResult analysis_result;
        indexes->use_skip_indexes_on_data_read = false; /// for static skip index analysis
        indexes->use_skip_indexes_if_final_exact_mode = false; /// not supported in distributed index analysis
        MergeTreeDataSelectExecutor::IndexAnalysisContext filter_context
        {
            .data = *merge_tree_data,
            .metadata_snapshot = metadata_snapshot,
            .mutations_snapshot = snapshot_data.mutations_snapshot,
            .query_info = query_info,
            .context = context,
            .indexes = *indexes,
            .index_read_tasks = {},
            .top_k_filter_info = std::nullopt,
            .reader_settings = reader_settings,
            .log = getLogger("MergeTreeAnalyzeIndexSource"),
            .num_streams = num_streams,
            .find_exact_ranges = false,
            .is_parallel_reading_from_replicas = false,
            .has_projections = false,
            .check_row_limits = true,
            .result = analysis_result,
        };
        return MergeTreeDataSelectExecutor::filterPartsByPrimaryKeyAndSkipIndexes(filter_context, parts_ranges, analysis_result.index_stats);
    }

private:
    SharedHeader header;
    std::vector<UInt8> columns_mask;
    const StoragePtr storage;
    SelectQueryInfo query_info;
    size_t num_streams;
    ASTPtr predicate;
    OptionalVectorSearchParameters vector_search_parameters;
    MergeTreeData::DataPartsVector data_parts;
    MergeTreeSettingsPtr table_settings;

    bool analyzed = false;
};

///
/// ReadFromMergeTreeAnalyzeIndex
///
class ReadFromMergeTreeAnalyzeIndexes : public SourceStepWithFilter
{
public:
    [[nodiscard]] std::string getName() const override { return "ReadFromMergeTreeAnalyzeIndexes"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    ReadFromMergeTreeAnalyzeIndexes(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        size_t num_streams_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader sample_block,
        std::vector<UInt8> columns_mask_,
        std::shared_ptr<StorageMergeTreeAnalyzeIndexes> storage_)
        : SourceStepWithFilter(
            std::move(sample_block),
            column_names_,
            query_info_,
            storage_snapshot_,
            context_)
        , columns_mask(std::move(columns_mask_))
        , storage(std::move(storage_))
        , num_streams(num_streams_)
        , log(&Poco::Logger::get("StorageMergeTreeAnalyzeIndexes"))
    {
    }

private:
    std::vector<UInt8> columns_mask;
    std::shared_ptr<StorageMergeTreeAnalyzeIndexes> storage;
    const size_t num_streams;
    Poco::Logger * log;
};

void ReadFromMergeTreeAnalyzeIndexes::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    LOG_DEBUG(log, "Analyzing index from {} parts of table {}",
        storage->data_parts.size(),
        storage->source_table->getStorageID().getNameForLogs());

    pipeline.init(Pipe(std::make_shared<MergeTreeAnalyzeIndexSource>(
        getOutputHeader(),
        columns_mask,
        storage->source_table,
        getQueryInfo(),
        num_streams,
        storage->data_parts,
        storage->table_settings,
        storage->predicate,
        storage->vector_search_parameters,
        context)));
}


///
/// StorageMergeTreeAnalyzeIndex
///
StorageMergeTreeAnalyzeIndexes::StorageMergeTreeAnalyzeIndexes(
    const StorageID & table_id_,
    const StoragePtr & source_table_,
    const ColumnsDescription & columns,
    std::vector<String> parts_,
    const ASTPtr & predicate_,
    const OptionalVectorSearchParameters & vector_search_parameters_)
    : StorageWithCommonVirtualColumns(table_id_)
    , source_table(resolveStorageProxyLoading(source_table_))
    , predicate(predicate_)
    , vector_search_parameters(vector_search_parameters_)
{
    const auto * merge_tree_data = castStorage<MergeTreeData>(source_table, DeferredTable::Load).get();
    if (!merge_tree_data)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Storage MergeTreeAnalyzeIndexes expected MergeTree table, got: {}", source_table->getName());

    data_parts = merge_tree_data->getDataPartsVectorForInternalUsage();
    std::erase_if(data_parts, [](const MergeTreeData::DataPartPtr & part) { return part->isEmpty(); });
    if (!parts_.empty())
    {
        std::unordered_set<String> parts_set(std::make_move_iterator(parts_.begin()), std::make_move_iterator(parts_.end()));
        std::erase_if(data_parts, [&](const MergeTreeData::DataPartPtr & part) { return !parts_set.contains(part->name); });
    }

    table_settings = merge_tree_data->getSettings();

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageMergeTreeAnalyzeIndexes::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

void StorageMergeTreeAnalyzeIndexes::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum,
    size_t /*max_block_size*/,
    size_t num_streams)
{
    context->checkAccess(AccessType::SELECT, source_table->getStorageID());

    /// The indexes are analyzed for all the rows of the table, and a row policy cannot be applied to granules.
    /// The ranges that are left for a predicate tell whether the table has rows that match it,
    /// so a user could find out about the rows that a row policy hides, one predicate after another.
    if (getEffectiveRowPolicyFilter(*source_table, context))
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot read from `mergeTreeAnalyzeIndexes` because a row policy is applied on table {}. "
            "Analyzing the indexes could violate the row policy",
            source_table->getStorageID().getNameForLogs());

    auto sample = storage_snapshot->metadata->getSampleBlock();
    auto [columns_mask, header] = getQueriedColumnsMaskAndHeader(sample, column_names);
    auto this_ptr = std::static_pointer_cast<StorageMergeTreeAnalyzeIndexes>(shared_from_this());

    auto reading = std::make_unique<ReadFromMergeTreeAnalyzeIndexes>(
        column_names,
        query_info,
        num_streams,
        storage_snapshot,
        std::move(context),
        std::make_shared<Block>(header),
        std::move(columns_mask),
        std::move(this_ptr));

    query_plan.addStep(std::move(reading));
}


}
