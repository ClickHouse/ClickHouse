#include <Interpreters/Context_fwd.h>

#include <Common/HTTPHeaderFilter.h>
#include <Common/StringUtils.h>
#include <Common/parseRemoteDescription.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <IO/parseURI.h>

#include <Interpreters/ClusterFunctionReadTask.h>
#include <Interpreters/parseColumnsListForTableFunction.h>

#include <QueryPipeline/RemoteQueryExecutor.h>

#include <Storages/IStorage.h>
#include <Storages/StorageURL.h>
#include <Storages/StorageURLCluster.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/extractTableFunctionFromSelectQuery.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTExpressionList.h>
#include <Storages/HivePartitioningUtils.h>

#include <TableFunctions/TableFunctionURLCluster.h>

#include <memory>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsBool enable_url_encoding;
    extern const SettingsUInt64 glob_expansion_max_elements;
    extern const SettingsBool use_hive_partitioning;
}

StorageURLCluster::StorageURLCluster(
    const ContextPtr & context,
    const String & cluster_name_,
    const String & uri_,
    const String & format_,
    const String & compression_method,
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const StorageURL::Configuration & configuration_)
    : IStorageCluster(cluster_name_, table_id_, getLogger("StorageURLCluster (" + table_id_.getFullTableName() + ")"))
    , uri(uri_), format_name(format_), body_literal(configuration_.body.literal)
{
    /// A subquery `body(...)` is executed at request time, so every worker would re-execute it
    /// locally and could send a different payload (and receive a response of a different schema)
    /// than the one this constructor infers from below. The callers reject or avoid this case
    /// before any schema-inference request is sent (`TableFunctionURLCluster` throws,
    /// `TableFunctionURL` falls back to a non-clustered read); this check only guards
    /// against new callers taking a clustered read with a subquery body.
    if (configuration_.body.query)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "A clustered read from `url` does not support a subquery in the 'body' argument: "
            "every shard would re-execute the subquery locally, so the request body and the response "
            "schema could differ between the shards and the initiator. "
            "Use a constant string in 'body' instead.");

    const auto glob_caller = tableFunctionURLClusterCaller();
    auto headers = configuration_.headers;
    context->getRemoteHostFilter().checkURL(parseURI(uri));
    context->getHTTPHeaderFilter().checkHeaders(headers);

    StorageInMemoryMetadata storage_metadata;

    if (columns_.empty())
    {
        ColumnsDescription columns;
        if (format_name == "auto")
            std::tie(columns, format_name) = StorageURL::getTableStructureAndFormatFromData(
                uri, chooseCompressionMethod(parseURI(uri).getPath(), compression_method), headers, configuration_.body, std::nullopt, context, glob_caller, /*check_redirect_access=*/ true);
        else
            columns = StorageURL::getTableStructureFromData(
                format_,
                uri,
                chooseCompressionMethod(parseURI(uri).getPath(), compression_method),
                headers,
                configuration_.body,
                std::nullopt,
                context,
                glob_caller,
                /*check_redirect_access=*/ true);

        storage_metadata.setColumns(columns);
    }
    else
    {
        if (format_name == "auto")
            format_name = StorageURL::getTableStructureAndFormatFromData(
                           uri,
                           chooseCompressionMethod(parseURI(uri).getPath(), compression_method),
                           headers,
                           configuration_.body,
                           std::nullopt,
                           context,
                           glob_caller,
                           /*check_redirect_access=*/ true,
                           /*structure_is_required=*/false)
                           .second;

        storage_metadata.setColumns(columns_);
    }

    auto & storage_columns = storage_metadata.columns;

    const auto sample_path = getSampleURI(uri, context, glob_caller);
    /// Not grabbing the file_columns because it is not necessary to do it here.
    std::tie(hive_partition_columns_to_read_from_file_path, std::ignore) = HivePartitioningUtils::setupHivePartitioningForFileURLLikeStorage(
        storage_columns,
        sample_path,
        columns_.empty(),
        std::nullopt,
        context);

    auto virtual_columns_desc = VirtualColumnUtils::getVirtualsForFileLikeStorage(
        storage_metadata.columns, context, /* format_settings */std::nullopt, PartitionStrategyFactory::StrategyType::NONE, sample_path);
    if (!storage_metadata.getColumns().has("_headers"))
    {
        virtual_columns_desc.addEphemeral(
            "_headers",
            make_intrusive<DataTypeMap>(
                make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()),
                make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>())),
            "",
            VirtualsMaterializationPlace::Reader);
    }

    if (isEventStreamExpected(/* format_settings */ std::nullopt, context))
        event_stream_columns = VirtualColumnUtils::addEventStreamVirtuals(virtual_columns_desc, storage_metadata.columns);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setVirtuals(virtual_columns_desc);
    setInMemoryMetadata(storage_metadata);
}

void StorageURLCluster::updateQueryToSendIfNeeded(
    ASTPtr & query,
    const StorageSnapshotPtr & storage_snapshot,
    const ContextPtr & context,
    const String & target_cluster_name,
    bool add_structure_and_format)
{
    auto * table_function = extractTableFunctionFromSelectQuery(query);
    if (!table_function)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected SELECT query from table function urlCluster, got '{}'", query->formatForErrorMessage());

    auto * expression_list = table_function->arguments->as<ASTExpressionList>();
    if (!expression_list || expression_list->children.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected SELECT query from table function urlCluster, got '{}'", query->formatForErrorMessage());

    if (add_structure_and_format)
        TableFunctionURLCluster::updateStructureAndFormatArgumentsIfNeeded(
            table_function,
            getStructureToSend(storage_snapshot->metadata->getColumns(), context->getInsertionTableColumnsDescription().get()),
            format_name,
            context
        );

    /// When a non-cluster table function (`url`) was auto-converted to cluster mode
    /// by the `parallel_replicas_for_cluster_engines` setting, rename it to the Cluster variant
    /// (`urlCluster`) and prepend the cluster name argument. This ensures that on the shard,
    /// `TableFunctionURLCluster` is used, which correctly handles `distributed_processing`.
    ASTs & args = expression_list->children;
    if (!endsWith(table_function->name, "Cluster"))
    {
        args.insert(args.begin(), make_intrusive<ASTLiteral>(target_cluster_name));
        table_function->name += "Cluster";
    }
    else
    {
        /// The function is already `urlCluster`, so it carries a cluster name the user wrote. Replace it with
        /// the cluster whose nodes will actually run the query - the two differ when the destination drives
        /// the fan-out, and those nodes reject a name their own `remote_servers` does not define even though
        /// they take their share of the work from the initiator rather than dispatching by it.
        if (!target_cluster_name.empty())
            args.front() = make_intrusive<ASTLiteral>(target_cluster_name);
    }

    /// Send the body the initiator evaluated rather than the expression: a non-constant-folded expression such as
    /// `hostName()` would be evaluated by every worker on its own, so the workers would send different bodies.
    if (body_literal)
    {
        for (auto & arg : args)
        {
            auto * function = arg->as<ASTFunction>();
            if (function && function->name == "body")
            {
                auto * body_args = function->arguments->as<ASTExpressionList>();
                if (!body_args)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected the arguments of `body` to be an expression list");
                body_args->children = {make_intrusive<ASTLiteral>(*body_literal)};
            }
        }
    }
}

RemoteQueryExecutor::Extension StorageURLCluster::getTaskIteratorExtension(
    const ActionsDAG::Node * predicate, const ActionsDAG * /* filter */, const ContextPtr & context, ClusterPtr, StorageMetadataPtr metadata) const
{
    checkWriteAccessIfErrorsAreRecorded(context);
    const size_t max_addresses = context->getSettingsRef()[Setting::glob_expansion_max_elements];
    const bool with_globs = urlWithGlobs(uri);
    checkReadAccessForURLGlob(uri, context, tableFunctionURLClusterCaller());
    const auto virtual_columns = metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader)
                                     .getNamesAndTypesList()
                                     .eraseNames(event_stream_columns);
    auto iterator = std::make_shared<StorageURLSource::DisclosedGlobIterator>(
        uri, with_globs, max_addresses, predicate, virtual_columns, hive_partition_columns_to_read_from_file_path, context, tableFunctionURLClusterCaller());

    /// The worker receives one task at a time and expands its failover options (`|`).
    /// The limit is on the addresses of both stages together, as for `url`, so the
    /// iterator counts the options of every task as it generates it, before the `_path` / `_file` filter:
    /// `{1,2}{1|2}` is four addresses, not two tasks of two addresses each.
    auto next_callback = [iter = std::move(iterator), context](size_t, const std::atomic_bool &) mutable -> ClusterFunctionReadTaskResponsePtr
    {
        auto url = iter->next();
        if (url.empty())
            return std::make_shared<ClusterFunctionReadTaskResponse>();

        /// The workers check the credentials under their own configuration, which can differ from this one.
        const auto & settings = context->getSettingsRef();
        for (const auto & option : parseRemoteDescription(url, 0, url.size(), '|', settings[Setting::glob_expansion_max_elements]))
        {
            Poco::Net::HTTPBasicCredentials credentials;
            setCredentialsFromURL(credentials, parseURI(option, settings[Setting::enable_url_encoding]), context->getHTTPHeaderFilter());
        }

        return std::make_shared<ClusterFunctionReadTaskResponse>(std::move(url));
    };
    auto callback = std::make_shared<TaskIterator>(std::move(next_callback));
    return RemoteQueryExecutor::Extension{.task_iterator = std::move(callback)};
}

}
