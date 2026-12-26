#include <Storages/StorageMergeTreePartsCluster.h>

#include <Client/ConnectionPoolWithFailover.h>
#include <Common/Stopwatch.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Interpreters/TranslateQualifiedNamesVisitor.h>
#include <Interpreters/getTableExpressions.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/FieldFromAST.h>
#include <Parsers/isDiskFunction.h>
#include <Parsers/parseQuery.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sources/RemoteSource.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageProxy.h>
#include <Storages/removeGroupingFunctionSpecializations.h>

#include <cstring>


namespace DB
{

namespace Setting
{
    extern const SettingsBool async_query_sending_for_remote;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsUInt64 max_ast_elements;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsBool skip_unavailable_shards;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 index_granularity;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr auto cluster_function_name = "mergeTreePartsCluster";

/// The share of one node: indexes of the parts in the analysis result, with the mark ranges to read from them.
struct NodeShare
{
    std::vector<std::pair<size_t, MarkRanges>> parts;
    size_t marks = 0;
};

/// Divides the mark ranges between at most `max_nodes` nodes, so that every node reads the same number of marks.
/// The parts are taken in order, so a node gets a run of whole parts and at most two parts that it shares with
/// its neighbours: every part a node reads costs it the requests for the metadata of the part.
std::vector<NodeShare> divideBetweenNodes(const RangesInDataParts & parts, size_t max_nodes)
{
    size_t total_marks = 0;
    for (const auto & part : parts)
        total_marks += part.ranges.getNumberOfMarks();

    /// A node with no marks is not asked, except for the first one: an empty read has to return what the
    /// query returns for an empty table (the state of an aggregation without keys).
    const size_t nodes = std::max<size_t>(1, std::min(max_nodes, total_marks));
    const size_t marks_per_node = (total_marks + nodes - 1) / nodes;

    std::vector<NodeShare> shares(nodes);
    size_t node = 0;
    for (size_t part_index = 0; part_index < parts.size(); ++part_index)
    {
        for (const auto & range : parts[part_index].ranges)
        {
            size_t begin = range.begin;
            while (begin < range.end)
            {
                if (shares[node].marks >= marks_per_node && node + 1 < nodes)
                    ++node;

                auto & share = shares[node];
                const size_t marks_left = node + 1 < nodes ? marks_per_node - share.marks : range.end - begin;
                const size_t marks = std::min(range.end - begin, marks_left);

                if (share.parts.empty() || share.parts.back().first != part_index)
                    share.parts.emplace_back(part_index, MarkRanges{});
                share.parts.back().second.emplace_back(begin, begin + marks);

                share.marks += marks;
                begin += marks;
            }
        }
    }

    return shares;
}

/// The `disk` argument of `mergeTreeParts` for the nodes. For a table that is defined with `SETTINGS disk = disk(...)`
/// it is that description, which the nodes create their disk from in every query. For a table that is defined with the
/// name of a disk, `SETTINGS disk = 'name'`, it is `disk('name')`: the nodes have a disk with this name in their
/// configuration and use it as it is.
ASTPtr getDiskFunctionOfTable(const StorageMetadataPtr & metadata, const StorageID & table_id)
{
    if (const auto settings_changes = metadata->getSettingsChanges())
    {
        if (const auto * set_query = settings_changes->as<ASTSetQuery>())
        {
            if (const Field * value = set_query->changes.tryGet("disk"))
            {
                CustomType custom;
                if (value->tryGet<CustomType>(custom) && 0 == strcmp(custom.getTypeName(), "AST"))
                {
                    auto ast = dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast;
                    if (isDiskFunction(ast))
                        return ast;
                }

                String disk_name;
                if (value->tryGet<String>(disk_name) && !disk_name.empty())
                    return makeASTFunction("disk", make_intrusive<ASTLiteral>(disk_name));
            }
        }
    }

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Table function `{}` requires a table that is defined with `SETTINGS disk = disk(...)` or `SETTINGS disk = 'name'`, "
        "because the nodes of the cluster create the disk from this description or use their disk with this name, and "
        "table {} is not",
        cluster_function_name, table_id.getNameForLogs());
}

/// Replaces `mergeTreePartsCluster(...)` in the query with the given table function.
bool replaceClusterFunction(const ASTPtr & ast, const ASTPtr & replacement)
{
    if (auto * table_expression = ast->as<ASTTableExpression>())
    {
        const auto * function = table_expression->table_function ? table_expression->table_function->as<ASTFunction>() : nullptr;
        if (function && function->name == cluster_function_name)
        {
            auto new_function = replacement->clone();
            new_function->setAlias(function->tryGetAlias());
            for (auto & child : table_expression->children)
                if (child == table_expression->table_function)
                    child = new_function;
            table_expression->table_function = new_function;
            return true;
        }
    }

    for (const auto & child : ast->children)
        if (replaceClusterFunction(child, replacement))
            return true;

    return false;
}

class ReadFromMergeTreePartsCluster final : public SourceStepWithFilter
{
public:
    ReadFromMergeTreePartsCluster(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader sample_block,
        StoragePtr source_table_,
        ASTPtr query_to_send_,
        QueryProcessingStage::Enum processed_stage_,
        ClusterPtr cluster_,
        String cluster_name_,
        size_t num_streams_,
        LoggerPtr log_)
        : SourceStepWithFilter(std::move(sample_block), column_names_, query_info_, storage_snapshot_, context_)
        , source_table(std::move(source_table_))
        , query_to_send(std::move(query_to_send_))
        , processed_stage(processed_stage_)
        , cluster(std::move(cluster_))
        , cluster_name(std::move(cluster_name_))
        , num_streams(num_streams_)
        , log(log_)
    {
    }

    [[nodiscard]] std::string getName() const override { return "ReadFromMergeTreePartsCluster"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

private:
    /// The parts and the mark ranges of the table that the query has to read, after the analysis of the indexes.
    [[nodiscard]] RangesInDataParts selectRangesToRead(const MergeTreeData & data, const StorageMetadataPtr & metadata) const;

    StoragePtr source_table;
    ASTPtr query_to_send;
    QueryProcessingStage::Enum processed_stage;
    ClusterPtr cluster;
    String cluster_name;
    size_t num_streams;
    LoggerPtr log;
};

RangesInDataParts ReadFromMergeTreePartsCluster::selectRangesToRead(const MergeTreeData & data, const StorageMetadataPtr & metadata) const
{
    const auto source_snapshot = source_table->getStorageSnapshot(metadata, context);
    const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*source_snapshot->data);

    RangesInDataParts parts;
    for (const auto & part : *snapshot_data.parts)
        if (!part.data_part->isEmpty())
            parts.push_back(part);

    /// The initiator stops at the mergeable state, so there is no `Filter` step above this one: the filter
    /// of the query is the one that the planner has collected for the analysis.
    const ActionsDAG * filter = filter_actions_dag ? filter_actions_dag.get() : query_info.filter_actions_dag.get();

    const auto table_settings = data.getSettings();
    const auto reader_settings = MergeTreeReaderSettings::createForQuery(context, *table_settings, query_info);

    std::optional<ReadFromMergeTree::Indexes> indexes;
    ReadFromMergeTree::buildIndexes(
        indexes,
        filter,
        data,
        parts,
        /*vector_search_parameters=*/ std::nullopt,
        /*top_k_filter_info=*/ std::nullopt,
        context,
        query_info,
        metadata);

    /// The nodes read what they are told to read: the skip indexes can only be applied here.
    indexes->use_skip_indexes_on_data_read = false;
    indexes->use_skip_indexes_if_final_exact_mode = false;

    ReadFromMergeTree::AnalysisResult analysis_result;
    MergeTreeDataSelectExecutor::IndexAnalysisContext analysis_context
    {
        .metadata_snapshot = metadata,
        .mutations_snapshot = snapshot_data.mutations_snapshot,
        .query_info = query_info,
        .context = context,
        .indexes = *indexes,
        .index_read_tasks = {},
        .top_k_filter_info = std::nullopt,
        .reader_settings = reader_settings,
        .log = log,
        .num_streams = num_streams,
        .find_exact_ranges = false,
        .is_parallel_reading_from_replicas = false,
        .has_projections = false,
        .check_row_limits = false,
        .result = analysis_result,
    };

    return MergeTreeDataSelectExecutor::filterPartsByPrimaryKeyAndSkipIndexes(analysis_context, parts, analysis_result.index_stats);
}

void ReadFromMergeTreePartsCluster::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    const auto data = castStorage<MergeTreeData>(source_table, DeferredTable::Load);
    if (!data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function `{}` expects a MergeTree table", cluster_function_name);

    const auto metadata = source_table->getInMemoryMetadataPtr(context, false);

    Stopwatch analysis_watch;
    const auto parts = selectRangesToRead(*data, metadata);
    const auto analysis_microseconds = analysis_watch.elapsedMicroseconds();

    const auto & shards = cluster->getShardsInfo();
    const auto shares = divideBetweenNodes(parts, shards.size());

    /// What is the same for every node.
    const auto table_settings = data->getSettings();
    const String structure = metadata->getColumns().getAllPhysical().toNamesAndTypesDescription();
    const String disk = getDiskFunctionOfTable(metadata, source_table->getStorageID())->formatWithSecretsOneLine();
    const String settings_of_table = fmt::format(
        "table_settings(index_granularity_bytes = {}, index_granularity = {}, share_nested_offsets = {}, format_version = {})",
        (*table_settings)[MergeTreeSetting::index_granularity_bytes].value,
        (*table_settings)[MergeTreeSetting::index_granularity].value,
        static_cast<UInt64>((*table_settings)[MergeTreeSetting::share_nested_offsets].value),
        data->format_version.toUnderType());

    /// The settings of the queries to the nodes.
    Settings new_settings{context->getSettingsRef()};
    ClusterProxy::stripInitiatorOnlySettings(new_settings);
    /// A node that is skipped would take its share of the table with it, without an error.
    new_settings[Setting::skip_unavailable_shards] = false;
    /// The list of the parts is in the text of the query, and it is as long as the table has parts.
    new_settings[Setting::max_query_size] = 0;
    new_settings[Setting::max_ast_elements] = std::max<UInt64>(new_settings[Setting::max_ast_elements], 100'000'000);
    new_settings[Setting::max_expanded_ast_elements] = std::max<UInt64>(new_settings[Setting::max_expanded_ast_elements], 100'000'000);

    auto new_context = Context::createCopy(context);
    new_context->setSettings(new_settings);
    new_context->increaseDistributedDepth();

    const Scalars & scalars = context->hasQueryContext() ? context->getQueryContext()->getScalars() : Scalars{};
    const bool add_agg_info = processed_stage == QueryProcessingStage::WithMergeableState;

    Pipes pipes;
    size_t total_marks = 0;
    size_t total_query_bytes = 0;
    size_t max_query_bytes = 0;
    size_t max_parts_of_node = 0;

    Stopwatch queries_watch;
    for (size_t node = 0; node < shares.size(); ++node)
    {
        const auto & share = shares[node];
        total_marks += share.marks;
        max_parts_of_node = std::max(max_parts_of_node, share.parts.size());

        WriteBufferFromOwnString function;
        function << "mergeTreeParts(structure(" << quoteString(structure) << "), parts(";
        bool first = true;
        for (const auto & [part_index, ranges] : share.parts)
        {
            const auto & part = parts[part_index].data_part;
            if (!std::exchange(first, false))
                function << ", ";
            function << part->getType().toString() << "(path = " << quoteString(part->getDataPartStorage().getRelativePath())
                << ", marks_count = " << part->getMarksCount() << ", ranges = [";
            for (size_t i = 0; i < ranges.size(); ++i)
                function << (i ? ", " : "") << "(" << ranges[i].begin << ", " << ranges[i].end << ")";
            function << "], has_lightweight_delete = " << static_cast<UInt64>(part->hasLightweightDelete()) << ")";
        }
        function << "), " << disk << ", " << settings_of_table << ")";

        ParserFunction parser(/*allow_function_parameters_=*/ false, /*is_table_function_=*/ true);
        auto function_ast = parseQuery(
            parser, function.str(), "the mergeTreeParts table function of a node", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

        auto query = query_to_send->clone();
        if (!replaceClusterFunction(query, function_ast))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function `{}` is not found in the query to send", cluster_function_name);

        const String query_text = query->formatWithSecretsOneLine();
        total_query_bytes += query_text.size();
        max_query_bytes = std::max(max_query_bytes, query_text.size());

        const auto & shard_info = shards[node];
        auto remote_query_executor = std::make_shared<RemoteQueryExecutor>(
            shard_info.pool,
            query_text,
            getOutputHeader(),
            new_context,
            /*throttler=*/ nullptr,
            scalars,
            Tables(),
            processed_stage);

        remote_query_executor->setLogger(log);
        remote_query_executor->setShardScope({cluster_name, shard_info.shard_num});

        Pipe pipe{std::make_shared<RemoteSource>(
            remote_query_executor,
            add_agg_info,
            new_settings[Setting::async_socket_for_remote],
            new_settings[Setting::async_query_sending_for_remote])};
        pipe.addSimpleTransform([&](const SharedHeader & header) { return std::make_shared<UnmarshallBlocksTransform>(header); });
        pipes.emplace_back(std::move(pipe));
    }

    LOG_INFO(
        log,
        "Reading {} marks of {} parts of table {} on {} of {} nodes of cluster {}: the analysis of the indexes took {} ms, "
        "the queries for the nodes took {} ms to make, {} bytes in total, {} bytes the longest, at most {} parts for a node",
        total_marks, parts.size(), source_table->getStorageID().getNameForLogs(), shares.size(), shards.size(), cluster_name,
        analysis_microseconds / 1000, queries_watch.elapsedMilliseconds(), total_query_bytes, max_query_bytes, max_parts_of_node);

    auto pipe = Pipe::unitePipes(std::move(pipes));
    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}

}

StorageMergeTreePartsCluster::StorageMergeTreePartsCluster(
    const String & cluster_name_,
    const StorageID & table_id_,
    StoragePtr source_table_,
    const ColumnsDescription & columns_)
    : IStorageCluster(cluster_name_, table_id_, getLogger("StorageMergeTreePartsCluster"))
    , source_table(std::move(source_table_))
    , log(getLogger("StorageMergeTreePartsCluster"))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    setInMemoryMetadata(storage_metadata);
}

RemoteQueryExecutor::Extension StorageMergeTreePartsCluster::getTaskIteratorExtension(
    const ActionsDAG::Node *, const ActionsDAG *, const ContextPtr &, ClusterPtr, StorageMetadataPtr) const
{
    return {};
}

void StorageMergeTreePartsCluster::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage,
    size_t /*max_block_size*/,
    size_t num_streams)
{
    storage_snapshot->check(column_names);

    auto cluster = getCluster(context);

    /// The same preparation of the query as in `IStorageCluster::read`: the nodes analyze the query again.
    auto query_tree_to_send = query_info.query_tree->clone();
    removeGroupingFunctionSpecializations(query_tree_to_send);
    ASTPtr query_to_send = queryNodeToDistributedSelectQuery(query_tree_to_send);

    auto sample_block = InterpreterSelectQueryAnalyzer::getSampleBlock(
        query_to_send,
        context,
        SelectQueryOptions(processed_stage).positionalArgumentsAlreadyResolved().allowCompoundTableIdentifierQualification(false));

    RestoreQualifiedNamesVisitor::Data data;
    data.distributed_table = DatabaseAndTableWithAlias(*getTableExpression(query_info.query->as<ASTSelectQuery &>(), 0));
    data.remote_table.database = context->getCurrentDatabase();
    data.remote_table.table = getName();
    RestoreQualifiedNamesVisitor(data).visit(query_to_send);
    AddDefaultDatabaseVisitor visitor(
        context, context->getCurrentDatabase(), /* only_replace_current_database_function_= */ false, /* only_replace_in_join_= */ true);
    visitor.visit(query_to_send);

    ClusterProxy::stripInitiatorOnlySettingsFromQuery(query_to_send);

    query_plan.addStep(std::make_unique<ReadFromMergeTreePartsCluster>(
        column_names,
        query_info,
        storage_snapshot,
        context,
        sample_block,
        source_table,
        std::move(query_to_send),
        processed_stage,
        std::move(cluster),
        getClusterName(),
        num_streams,
        log));
}

}
