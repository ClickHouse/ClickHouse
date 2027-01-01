#include <Storages/ObjectStorage/StorageObjectStorage.h>

#include <algorithm>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>
#include <Common/parseGlobs.h>
#include <base/scope_guard.h>
#include <Core/LogsLevel.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Formats/ReadSchemaUtils.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/RenameColumnVisitor.h>
#include <Storages/AlterCommands.h>

#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Interpreters/SetSerialization.h>
#include <IO/ReadBufferFromString.h>
#include <Common/Base64.h>
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/Executors/PullingPipelineExecutor.h>

#include <Storages/Cache/SchemaCache.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/NumberedFileName.h>
#include <Storages/ObjectStorage/ReadBufferIterator.h>
#include <Storages/ObjectStorage/StorageObjectStorageCluster.h>
#include <Storages/ObjectStorage/StorageObjectStorageSink.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeRefreshCursorStore.h>
#include <Storages/ObjectStorage/DataLakes/IDataLakeMetadata.h>
#include <Parsers/StorageID.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/DataLake/Common.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/HivePartitioningUtils.h>
#include <Storages/ObjectStorage/StorageObjectStorageSettings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool optimize_count_from_files;
    extern const SettingsString cluster_table_function_pushed_down_filter;
    extern const SettingsBool throw_on_hive_partitioning_resolution_failure;
    extern const SettingsBool use_hive_partitioning;
    extern const SettingsInt64 delta_lake_snapshot_start_version;
    extern const SettingsInt64 delta_lake_snapshot_end_version;
    extern const SettingsUInt64 max_streams_for_files_processing_in_cluster_functions;
    extern const SettingsBool iceberg_delete_data_on_drop;
    extern const SettingsString cluster_for_parallel_replicas;
    extern const SettingsBool parallel_replicas_for_object_storage_tables;
    extern const SettingsNonZeroUInt64 max_parallel_replicas;
}

namespace ErrorCodes
{
    extern const int DATABASE_ACCESS_DENIED;
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_DATA;
    extern const int BAD_ARGUMENTS;
    extern const int ACCESS_DENIED;
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int CANNOT_DETECT_FORMAT;
}

namespace FailPoints
{
    extern const char datalake_simulate_missing_table_state[];
}

namespace
{

/// Whether listing the path failed because the reader refuses the path itself - a malformed or an
/// unbounded glob, or a glob whose regexp RE2 cannot compile - rather than because of the endpoint.
/// Such a path fails the same way whenever the table is read.
bool isPathRefusedByReader(int code)
{
    return code == ErrorCodes::BAD_ARGUMENTS || code == ErrorCodes::CANNOT_COMPILE_REGEXP;
}

}

String StorageObjectStorage::getPathSample(ContextPtr context)
{
    const auto path = configuration->getRawPath();

    /// When use_hive_partitioning is enabled, we need a real file path even in distributed mode
    /// (not a path from the distributed task queue), so force distributed_processing to false.
    bool local_distributed_processing = distributed_processing;
    if (context->getSettingsRef()[Setting::use_hive_partitioning])
        local_distributed_processing = false;

    /// An archive entry is exposed as `<archive path>::<path in archive>` (see `ObjectInfoInArchive::getPath`),
    /// so the sample path can be synthesized the same way as for a plain object as long as the member name is
    /// known. A glob in the member name requires opening the archive to enumerate its entries, but the sample
    /// path is needed only to infer hive partitioning, and `parseHivePartitioningKeysAndValues` looks only at
    /// the directory part of the path - which is fully contained in the outer archive path. So a globbed member
    /// name is simply omitted from the sample instead of disabling the fast path.
    const bool is_archive = configuration->isArchive();
    const bool member_name_is_known = !is_archive || !configuration->isPathInArchiveWithGlobs();
    const String archive_suffix = member_name_is_known && is_archive ? "::" + configuration->getPathInArchive() : "";

    /// For non-glob paths, return directly without any S3 API calls.
    /// Besides saving a request, this keeps hive partition inference working for an explicitly
    /// specified key that does not exist (or is filtered out before reading): the path string
    /// itself carries the partition columns, so it must not depend on the object being present.
    if (!path.hasGlobs() && !local_distributed_processing)
        return path.path + archive_suffix;

    /// For pure brace-expansion globs like {a,b,c}.tsv (no wildcards * or ? involved),
    /// we can expand the glob locally and return the first path without making any S3 API calls.
    /// This avoids a redundant HeadObject request that would otherwise be issued by
    /// creating a file iterator just to get a sample path string.
    if (containsOnlyEnumGlobs(path.path))
    {
        /// Mirror the split in `StorageObjectStorageSource::createFileIterator`: a pattern with
        /// exactly one brace group is materialized there by `expandSelectionGlob`, so the sample
        /// path has to obey the same limits. Otherwise analysis would infer hive partitioning -
        /// and, for a table definition, persist it - from a path that the reader always refuses to
        /// enumerate. Every other shape is matched by the reader as a regexp, where the product is
        /// never built, so taking each group's first alternative is enough.
        if (configuration->getType() != ObjectStorageType::Web && hasExactlyOneBracketsExpansion(path.path))
        {
            auto expanded = expandSelectionGlob(path.path);
            if (!expanded.empty())
                return expanded.front() + archive_suffix;
        }
        /// A regexp is more permissive than a selector glob: a doubled brace like `{{a,b}}` is a
        /// literal brace around an enum for it, and a comma outside a group is literal text. It is
        /// also stricter: an empty alternative is literal text for it, and RE2 refuses an alternation
        /// too large to compile. Such a path is listed instead, the same way the reader lists it, so
        /// the sample path is never one the reader would not read.
        else if (auto first = tryExpandSelectionGlobFirstMatchedByRegexp(path.path))
            return *first + archive_suffix;
    }

    if (!local_distributed_processing)
    {
        if (auto sample = tryGetHivePartitioningSamplePathOfFileNameGlobs(*configuration))
            return *sample;
    }

    auto query_settings = configuration->getQuerySettings(context);
    /// We don't want to throw an exception if there are no files with specified path.
    query_settings.throw_on_zero_files_match = false;
    query_settings.ignore_non_existent_file = true;
    /// Force serial listing here: this sample path drives hive-partitioning detection, and the parallel
    /// iterator returns keys in scheduler (non-deterministic) order, so parallel listing would make the
    /// detected partitioning depend on listing timing. `s3_list_object_parallelism` must stay a pure
    /// performance knob, so keep the sample path deterministic (S3's lexicographic order).
    query_settings.list_object_parallelism = 1;

    auto file_iterator = StorageObjectStorageSource::createFileIterator(
        configuration,
        query_settings,
        object_storage,
        nullptr, // storage_metadata
        local_distributed_processing,
        context,
        {}, // predicate
        {},
        {}, // virtual_columns
        {}, // hive_columns
        nullptr, // read_keys
        {} // file_progress_callback
    );
    /// This iterator is used only to get a sample path for hive partitioning,
    /// not for actual data reading, so do not emit ProfileEvents.
    file_iterator->setEmitProfileEvents(false);

    if (auto file = file_iterator->next(0))
        return file->getPath();
    return "";
}

StorageObjectStorage::StorageObjectStorage(
    StorageObjectStorageConfigurationPtr configuration_,
    ObjectStoragePtr object_storage_,
    ContextPtr context,
    const StorageID & table_id_,
    const ColumnsDescription & columns_in_table_or_function_definition,
    const ConstraintsDescription & constraints_,
    const String & comment,
    std::optional<FormatSettings> format_settings_,
    LoadingStrictnessLevel mode,
    std::shared_ptr<DataLake::ICatalog> catalog_,
    bool if_not_exists_,
    bool is_datalake_query,
    bool distributed_processing_,
    ASTPtr partition_by_,
    ASTPtr order_by_,
    bool is_table_function_,
    bool lazy_init)
    : IStorage(table_id_)
    , configuration(configuration_)
    , object_storage(object_storage_)
    , format_settings(std::move(format_settings_))
    , distributed_processing(distributed_processing_)
    , is_table_function(is_table_function_)
    , log(getLogger(fmt::format("Storage{}({})", configuration->getEngineName(), table_id_.getFullTableName())))
    , catalog(catalog_)
    , storage_id(table_id_)
    , background_operations_assignee(*this, table_id_, BackgroundJobsAssignee::Type::DataProcessing, Context::getGlobalContextInstance())
{
    configuration->initPartitionStrategy(partition_by_, columns_in_table_or_function_definition, context);

    if (configuration->isDataLakeConfiguration() && !is_table_function)
    {
        data_lake_partition_by = partition_by_ ? partition_by_->clone() : nullptr;
        data_lake_order_by = order_by_ ? order_by_->clone() : nullptr;
    }

    /// Validate the configuration (RemoteHostFilter / HTTPHeaderFilter / format) before any remote access.
    configuration->check(context);

    /// A columnless CREATE in a catalog database must still reach `create(...)` for engines that can attach
    /// and register an existing table (its schema read from storage); others keep requiring explicit columns.
    const bool columnless_catalog_create = columns_in_table_or_function_definition.empty() && catalog
        && configuration->supportsCreateFromExistingTableInCatalog();
    const bool creating_new_storage = !is_table_function && !is_datalake_query && mode == LoadingStrictnessLevel::CREATE
        && (!columns_in_table_or_function_definition.empty() || columnless_catalog_create);

    const bool is_stored_definition = configuration->is_replayed_definition || configuration->arguments_from_stored_definition;
    /// The `hive` strategy builds its paths from the format, so there is no path to detect the format from.
    format_unresolved = configuration->partition_strategy_type == PartitionStrategyFactory::StrategyType::HIVE && configuration->format == "auto";
    if (format_unresolved)
        LOG_WARNING(log, "The table uses the `hive` partition strategy and its format is `auto`: its reads and writes need an explicit format");
    const bool need_resolve_columns_or_format
        = columns_in_table_or_function_definition.empty() || (configuration->format == "auto" && !format_unresolved);
    const bool need_resolve_sample_path = context->getSettingsRef()[Setting::use_hive_partitioning]
        && !configuration->partition_strategy
        && !configuration->isDataLakeConfiguration();
    const bool catalog_manages_created_location
        = catalog_ && catalog_->managesTableLocation() && mode == LoadingStrictnessLevel::CREATE;
    const bool is_attach = expectsExistingState(mode);
    const bool do_lazy_init = (lazy_init || catalog_manages_created_location || is_attach)
        && !need_resolve_columns_or_format && !need_resolve_sample_path;
    LOG_DEBUG(
        log, "StorageObjectStorage: lazy_init={}, need_resolve_columns_or_format={}, "
        "need_resolve_sample_path={}, is_table_function={}, is_datalake_query={}, columns_in_table_or_function_definition={}",
        lazy_init, need_resolve_columns_or_format, need_resolve_sample_path, is_table_function,
        is_datalake_query, columns_in_table_or_function_definition.toString(true));

    bool is_delta_lake_cdf = context->getSettingsRef()[Setting::delta_lake_snapshot_start_version] != -1
            || context->getSettingsRef()[Setting::delta_lake_snapshot_end_version] != -1;

    if (!is_table_function && is_delta_lake_cdf)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Delta lake CDF is allowed only for deltaLake table function");
    }

    if (creating_new_storage)
    {
        LOG_DEBUG(log, "Creating new storage{}", columns_in_table_or_function_definition.empty() ? "" : " with specified columns");
        configuration->create(
            object_storage, context, columns_in_table_or_function_definition, partition_by_, order_by_, if_not_exists_, catalog, storage_id);
    }

    bool updated_configuration = false;
    try
    {
        if (!do_lazy_init)
        {
            if (is_table_function)
                configuration->lazyInitializeIfNeeded(object_storage, context);
            else
                configuration->update(object_storage, context);
            updated_configuration = true;
        }
    }
    catch (...)
    {
        // If we don't have format or schema yet, we can't ignore failed configuration update,
        // because relevant configuration is crucial for format and schema inference
        if (mode == LoadingStrictnessLevel::CREATE || need_resolve_columns_or_format)
        {
            throw;
        }
        // A credential-restriction denial raised while rebuilding the client for the current session must not be
        // swallowed: otherwise a restricted session would fall through to a client that an earlier opt-in session
        // left credentialed in the shared object storage. Fail closed and propagate the denial instead.
        if (getCurrentExceptionCode() == ErrorCodes::ACCESS_DENIED)
        {
            throw;
        }
        tryLogCurrentException(log, /*start of message = */ "", LogsLevel::warning);
    }

    std::string sample_path;

    ColumnsDescription columns{columns_in_table_or_function_definition};

    if (configuration->getRawPath().hasSchemaHashWildcard())
    {
        if (configuration->isDataLakeConfiguration())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The _schema_hash placeholder is not supported for DataLake engines");

        if (configuration->partition_strategy_type == PartitionStrategyFactory::StrategyType::HIVE)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The _schema_hash placeholder is not supported with hive partition strategy");

        if (columns.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot use _schema_hash placeholder without explicitly specifying columns");

        configuration->setSchemaHash(StorageObjectStorageConfiguration::computeSchemaHash(columns));
    }

    if (need_resolve_columns_or_format)
    {
        try
        {
            resolveSchemaAndFormat(columns, configuration->format, object_storage, configuration, format_settings, sample_path, context);
        }
        catch (const Poco::Exception &)
        {
            /// A stored definition loads with the format unresolved: its reads and writes detect it again, see `checkHeadersAndFormat`.
            /// The HTTP requests of a wildcard `URL` table throw a `Poco::Exception`, not an `Exception`.
            if (!configuration->may_keep_format_unresolved || configuration->format != "auto" || columns_in_table_or_function_definition.empty())
                throw;
            tryLogCurrentException(log, "Cannot detect the format, it stays unresolved", LogsLevel::warning);
            format_unresolved = true;
            validateSupportedColumns(columns, *configuration);
        }
    }
    else
        validateSupportedColumns(columns, *configuration);

    /// Resolving the sample path requires listing the object storage. Defer it to the first use
    /// of the table, so that CREATE, ATTACH and server startup do not depend on the endpoint.
    hive_partitioning_sample_path_deferred = !is_table_function && need_resolve_sample_path && !need_resolve_columns_or_format;

    if (updated_configuration && sample_path.empty() && need_resolve_sample_path
        && !hive_partitioning_sample_path_deferred && !configuration->partition_strategy && !format_unresolved)
    {
        try
        {
            sample_path = getPathSample(context);
        }
        catch (...)
        {
            /// A stored definition still loads: its first use lists again, see `resolveHivePartitioningSamplePathIfDeferred`.
            if (is_stored_definition)
            {
                tryLogCurrentException(log, "Failed to list object storage, hive partitioning is resolved on first use", LogsLevel::warning);
                hive_partitioning_sample_path_deferred = true;
            }
            else
            {
                /// A path the reader refuses - a malformed or an unbounded glob, or one whose regexp
                /// cannot be compiled - fails the same way whenever the table is read, so it is reported
                /// here as well instead of being downgraded to a listing failure that only leaves the
                /// hive columns unresolved.
                if (isPathRefusedByReader(getCurrentExceptionCode()))
                    throw;

                LOG_WARNING(
                    log,
                    "Failed to list object storage, cannot use hive partitioning. "
                    "Error: {}",
                    getCurrentExceptionMessage(true));
            }
        }
    }

    auto [hive_partition_columns, file_columns] = HivePartitioningUtils::setupHivePartitioningForObjectStorage(
        columns,
        configuration,
        sample_path,
        columns_in_table_or_function_definition.empty(),
        format_settings,
        context);

    // Assert file contains at least one column. The assertion only takes place if we were able to deduce the schema. The storage might be empty.
    if (!columns.empty() && file_columns.empty())
    {
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "File without physical columns is not supported. Please try it with `use_hive_partitioning=0` and or `partition_strategy=wildcard`. File {}",
            sample_path);
    }

    hive_partitioning_columns.set(std::make_unique<const HivePartitioningColumns>(
        HivePartitioningColumns{std::move(hive_partition_columns), std::move(file_columns)}));

    bool format_supports_prewhere
        = !format_unresolved && FormatFactory::instance().checkIfFormatSupportsPrewhere(configuration->format, context, format_settings);

    /// TODO: Known problems with datalake prewhere:
    ///  * If the iceberg table went through schema evolution, columns read from file may need to
    ///    be renamed or typecast before applying prewhere. There's already a mechanism for
    ///    telling parquet reader to rename columns: ColumnMapper. And parquet reader already
    ///    automatically does type casts to requested types. But weirdly the iceberg reader uses
    ///    those mechanism to request the *old* name and type of the column, then has additional
    ///    code to do the renaming and casting as a separate step outside parquet reader.
    ///    We should probably change this and delete that additional code?
    ///  * Delta Lake can have "partition columns", which are columns with constant value specified
    ///    in the metadata, not present in parquet file. Like hive partitioning, but in metadata
    ///    files instead of path. Currently these columns are added to the block outside parquet
    ///    reader. If they appear in prewhere expression, parquet reader gets a "no column in block"
    ///    error. Unlike hive partitioning, we can't (?) just return these columns from
    ///    supportedPrewhereColumns() because at the time of the call the delta lake metadata hasn't
    ///    been read yet. So we should probably pass these columns to the parquet reader instead of
    ///    adding them outside.
    ///  * There's a bug in StorageObjectStorageSource::createReader: it makes a copy of
    ///    FormatFilterInfo, but for some reason unsets prewhere_info and row_level_filter_info.
    ///    There's probably no reason for this, and it should just copy those fields like the others.
    ///  * If the table contains files in different formats, with only some of them supporting
    ///    prewhere, things break.
    supports_prewhere = configuration->supportsPrewhere() && format_supports_prewhere;
    supports_tuple_elements = format_supports_prewhere;

    StorageInMemoryMetadata metadata;
    metadata.setColumns(columns);
    if (!do_lazy_init && is_table_function && configuration->isDataLakeConfiguration())
    {
        /// For datalake table functions, always pin the current snapshot version so that
        /// query execution uses the same snapshot as query analysis (logical-race fix).
        /// Additionally reload columns from the snapshot when the per-format setting is enabled.
        /// This is done eagerly because select queries for table functions may bypass
        /// updateExternalDynamicMetadataIfExists.
        configuration->lazyInitializeIfNeeded(object_storage, context);
        if (auto state = configuration->getTableStateSnapshot(context))
        {
            metadata.setDataLakeTableState(*state);

            /// Reload schema state if needed.
            /// Schema reload for consistency can be disabled, because
            /// 1. user can want to define a table with only
            ///    a subset of columns from remote delta table
            /// 2. user want to override some data types
            ///    (for example, LawCardinality<String> instead of just String)
            if (configuration->shouldReloadSchemaForConsistency(context))
            {
                if (auto metadata_snapshot = configuration->buildStorageMetadataFromState(*state, context))
                    metadata = *metadata_snapshot;
            }
        }
    }

    metadata.setConstraints(constraints_);
    metadata.setComment(comment);
    if (configuration->partition_strategy)
        metadata.partition_key = configuration->partition_strategy->getPartitionKeyDescription();

    metadata.setVirtuals(createVirtualColumns(metadata.columns, sample_path, context));

    setInMemoryMetadata(metadata);
}

VirtualColumnsDescription StorageObjectStorage::createVirtualColumns(
    ColumnsDescription & columns, const std::string & sample_path, const ContextPtr & context) const
{
    auto virtual_columns_desc = VirtualColumnUtils::getVirtualsForFileLikeStorage(
        columns,
        context,
        format_settings,
        configuration->partition_strategy_type,
        sample_path);

    if (configuration->getType() == ObjectStorageType::Web && !columns.has("_headers"))
    {
        virtual_columns_desc.addEphemeral(
            "_headers",
            make_intrusive<DataTypeMap>(
                make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()),
                make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>())),
            "",
            VirtualsMaterializationPlace::Reader);
    }

    return virtual_columns_desc;
}

String StorageObjectStorage::getName() const
{
    return configuration->getEngineName();
}

bool StorageObjectStorage::prefersLargeBlocks() const
{
    if (format_unresolved)
        return false;
    return FormatFactory::instance().checkIfOutputFormatPrefersLargeBlocks(configuration->format);
}

bool StorageObjectStorage::parallelizeOutputAfterReading(ContextPtr context) const
{
    /// The files of a data lake snapshot can have other formats than the one new files are written in.
    if (configuration->isDataLakeConfiguration())
        return FormatFactory::instance().checkParallelizeOutputAfterReadingForAnyFormat(context, format_settings);
    return FormatFactory::instance().checkParallelizeOutputAfterReading(configuration->format, context, format_settings);
}

size_t StorageObjectStorage::getMaxReadStreams(size_t num_streams, ContextPtr)
{
    /// The key count of a globbed, archive, data lake or distributed read is unknown until the
    /// storage is listed, which is too expensive at planning time, so report the request as is.
    if (distributed_processing || configuration->isArchive() || configuration->supportsFileIterator()
        || configuration->getPathForRead().hasGlobs())
        return num_streams;

    /// A static list of keys: the read creates at most one source per key.
    return std::min(num_streams, std::max(1uz, configuration->getPathsCount()));
}

bool StorageObjectStorage::supportsSubsetOfColumns(const ContextPtr & context) const
{
    if (format_unresolved)
        return false;
    return FormatFactory::instance().checkIfFormatSupportsSubsetOfColumns(configuration->format, context, format_settings);
}

bool StorageObjectStorage::supportsPrewhere() const
{
    return supports_prewhere;
}

bool StorageObjectStorage::canMoveConditionsToPrewhere() const
{
    return supports_prewhere;
}

std::optional<NameSet> StorageObjectStorage::supportedPrewhereColumns() const
{
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    return metadata_snapshot->getColumnsWithoutDefaultExpressions(
        /*exclude=*/ hive_partitioning_columns.get()->hive_partition_columns_to_read_from_file_path);
}

IStorage::ColumnSizeByName StorageObjectStorage::getColumnSizes() const
{
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    return metadata_snapshot->getFakeColumnSizes();
}

bool StorageObjectStorage::supportsDelete() const
{
    /// Defense in depth. `InterpreterDeleteQuery::execute` now calls
    /// `updateExternalDynamicMetadataIfExists` before `supportsDelete`, so this lazy-init
    /// is no longer the path preventing `assertInitialized` for the `DELETE FROM` shape.
    /// Kept to mirror `supportsParallelInsert` below and to protect any other caller that
    /// reaches `supportsDelete` with `current_metadata == nullptr`.
    if (configuration->isDataLakeConfiguration())
        configuration->lazyInitializeIfNeeded(object_storage, CurrentThread::tryGetQueryContext());
    return configuration->supportsDelete();
}

bool StorageObjectStorage::supportsTruncate() const
{
    if (!configuration->isDataLakeConfiguration())
        return true;

    return configuration->supportsTruncate();
}

bool StorageObjectStorage::supportsParallelInsert() const
{
    /// Defense in depth. `InsertDependenciesBuilder` refreshes every dependency before calling this method,
    /// so a data lake table reached through a materialized view is normally initialized already. Keep the
    /// lazy initialization to protect any other caller that reaches this method without the metadata hook.
    if (configuration->isDataLakeConfiguration())
        configuration->lazyInitializeIfNeeded(object_storage, CurrentThread::tryGetQueryContext());
    return configuration->supportsParallelInsert();
}

std::shared_ptr<IDataLakeMetadata> StorageObjectStorage::getExternalMetadata(ContextPtr query_context)
{
    if (!configuration->isDataLakeConfiguration())
    return nullptr;

configuration->update(object_storage, query_context);

    return configuration->getExternalMetadata();
}

bool StorageObjectStorage::isTransactionalRefreshTarget()
{
    /// Only Iceberg, and only on a compare-and-swap catalog (REST, or no catalog / `if-none-match`); Glue's overwrite commit is excluded and keeps the Keeper cursor.
    if (!isIcebergStorage())
        return false;
    if (catalog && !catalog->isTransactional())
        return false;
    return true;
}

CursorTreeNodePtr StorageObjectStorage::loadRefreshCursor(ContextPtr query_context)
{
    auto metadata = getExternalMetadata(query_context);
    if (!metadata)
        return nullptr;
    auto stored = metadata->getRefreshCursor(query_context);
    if (!stored || stored->empty())
        return nullptr;
    return refreshCursorFromStorage(*stored);
}

void StorageObjectStorage::resolveHivePartitioningSamplePathIfDeferred(const ContextPtr & query_context)
{
    if (!hive_partitioning_sample_path_deferred)
        return;

    /// Not held while listing: a waiter could not be cancelled.
    {
        std::lock_guard lock(hive_partitioning_resolution_mutex);
        if (hive_partitioning_sample_path_resolved)
            return;
    }

    /// Listing the storage happens on behalf of the triggering query, so it must use its context.
    /// Rebuilding the client with any other one would ignore that session's credential restriction.
    auto access_context = Context::createCopy(query_context);
    access_context->setSetting("use_hive_partitioning", true);

    /// The resulting column types are shared by every session, so infer them from the server
    /// settings instead of the ones of whichever query happens to resolve the table first.
    auto inference_context = Context::createCopy(Context::getGlobalContextInstance());
    inference_context->setSetting("use_hive_partitioning", true);

    std::string sample_path;
    bool checking_headers = false;
    try
    {
        configuration->update(object_storage, access_context);

        /// After `update`, which can replace the client with one built from the current endpoint settings.
        checking_headers = true;
        configuration->checkHeaders(access_context, *object_storage);
        checking_headers = false;

        sample_path = getPathSample(access_context);
    }
    catch (...)
    {
        /// A forbidden header refuses the query: it is not an endpoint failure.
        if (checking_headers)
            throw;

        /// A query running without hive partitioning may silently return different results.
        if (query_context->getSettingsRef()[Setting::throw_on_hive_partitioning_resolution_failure])
            throw;

        /// A path the reader refuses is not an endpoint failure: reading the table fails the same
        /// way, so the refusal is reported here rather than retried by every next query.
        if (isPathRefusedByReader(getCurrentExceptionCode()))
            throw;

        /// An endpoint failure degrades only the triggering query and is retried by the next one.
        LOG_WARNING(
            log,
            "Failed to list object storage, cannot use hive partitioning. "
            "Error: {}",
            getCurrentExceptionMessage(true));
        return;
    }

    /// An empty listing is not a resolution: the prefix may simply not have data yet (e.g. the
    /// table was created before the first file landed). Caching it would permanently disable hive
    /// partitioning for this storage instance: once files appear, schema-declared partition
    /// columns would silently read file defaults instead of the path values, and filters on them
    /// would drop all rows. Stay unresolved, like endpoint failures, so the next query retries.
    if (sample_path.empty())
    {
        LOG_TRACE(log, "An empty listing, hive partitioning resolution stays deferred until files appear");
        return;
    }

    std::lock_guard lock(hive_partitioning_resolution_mutex);
    if (hive_partitioning_sample_path_resolved)
        return;

    auto current_metadata = getInMemoryMetadataPtr(query_context, false);
    auto new_metadata = *current_metadata;

    /// Errors thrown below stay unresolved on purpose, so they are reported until they go away.
    auto [new_hive_partition_columns, new_file_columns] = HivePartitioningUtils::setupHivePartitioningForObjectStorage(
        new_metadata.columns,
        configuration,
        sample_path,
        /* inferred_schema */ false,
        format_settings,
        inference_context);

    if (!new_metadata.columns.empty() && new_file_columns.empty())
    {
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "File without physical columns is not supported. Please try it with `use_hive_partitioning=0` and or `partition_strategy=wildcard`. File {}",
            sample_path);
    }

    hive_partitioning_columns.set(std::make_unique<const HivePartitioningColumns>(
        HivePartitioningColumns{std::move(new_hive_partition_columns), std::move(new_file_columns)}));

    new_metadata.setVirtuals(createVirtualColumns(new_metadata.columns, sample_path, inference_context));
    setInMemoryMetadata(new_metadata);

    hive_partitioning_sample_path_resolved = true;
}

void StorageObjectStorage::checkHiveFormat() const
{
    if (format_unresolved && configuration->partition_strategy_type == PartitionStrategyFactory::StrategyType::HIVE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Table {0} uses the `hive` partition strategy, which needs an explicit format, but its format is `auto`. "
            "Set `format` in its named collection and run DETACH TABLE {0} and ATTACH TABLE {0}, or create the table again with a format",
            getStorageID().getFullTableName());
}

void StorageObjectStorage::checkHeadersAndFormat(const ContextPtr & context) const
{
    configuration->checkHeaders(context, *object_storage);
    if (!format_unresolved)
        return;

    checkHiveFormat();

    /// Throws the reason if the format still cannot be detected.
    std::string sample_path;
    resolveFormatFromData(object_storage, configuration, format_settings, sample_path, context);
    throw Exception(
        ErrorCodes::CANNOT_DETECT_FORMAT,
        "The format of table {0} was not detected when the table was loaded. "
        "It can be detected now: run DETACH TABLE {0} and ATTACH TABLE {0}",
        getStorageID().getFullTableName());
}

void StorageObjectStorage::updateExternalDynamicMetadataIfExists(ContextPtr query_context)
{
    if (!configuration->isDataLakeConfiguration())
    {
        /// Called before query analysis, so the hive virtual columns are visible to the triggering query.
        resolveHivePartitioningSamplePathIfDeferred(query_context);
        return;
    }

    /// Always force an update to pick up the latest snapshot version.
    /// Using if_not_updated_before=true would leave latest_snapshot_version
    /// stale from the first query and silently omit new files.
    configuration->update(object_storage, query_context);

    auto state = configuration->getTableStateSnapshot(query_context);
    if (!state)
        return;

    auto current_metadata = getInMemoryMetadataPtr(query_context, false);
    auto new_metadata = *current_metadata;
    /// Always pin the current snapshot version to prevent logical races between query
    /// analysis (which picks the schema) and query execution (which iterates files).
    new_metadata.setDataLakeTableState(*state);

    /// Optionally also refresh the columns (and other schema-derived fields such as the
    /// Iceberg sort key) when the per-format reload setting is enabled.
    if (configuration->shouldReloadSchemaForConsistency(query_context))
    {
        if (auto metadata_snapshot = configuration->buildStorageMetadataFromState(*state, query_context))
            new_metadata = *metadata_snapshot;
    }

    auto metadata_with_virtuals = new_metadata.withVirtuals(VirtualColumnUtils::getVirtualsForFileLikeStorage(
        new_metadata.columns,
        query_context,
        format_settings,
        configuration->partition_strategy_type));

    std::lock_guard lock(settings_changes_mutex);
    auto latest_metadata = getInMemoryMetadataPtr(query_context, false);
    metadata_with_virtuals.settings_changes = latest_metadata->settings_changes;
    setInMemoryMetadata(metadata_with_virtuals);
}


std::optional<UInt64> StorageObjectStorage::totalRows(ContextPtr query_context) const
{
    return totalRowsInSnapshot(nullptr, query_context);
}

std::optional<UInt64> StorageObjectStorage::totalRowsInSnapshot(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const
{
    if (!configuration->supportsTotalRows(query_context, object_storage->getType()))
        return std::nullopt;

    /// Trivial count optimization can be applied only on initiator replica.
    /// (distributed_processing=true on non-initiator replicas).
    /// This is needed only for old analyzer.
    if (distributed_processing)
        return std::nullopt;

    if (query_context->totalsWithoutStorageAccess())
        return std::nullopt;

    std::optional<DataLakeTableStateSnapshot> state;
    if (storage_snapshot && storage_snapshot->metadata)
        state = storage_snapshot->metadata->datalake_table_state;

    if (is_table_function || state)
        configuration->lazyInitializeIfNeeded(object_storage, query_context);
    else
        configuration->update(object_storage, query_context);

    return configuration->totalRows(query_context, state);
}

std::optional<MinMaxCountStatistics>
StorageObjectStorage::getMinMaxCountStatistics(
    const MinMaxCountColumns & columns, const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const
{
    if (!configuration->isDataLakeConfiguration() || distributed_processing)
        return std::nullopt;

    std::optional<DataLakeTableStateSnapshot> state;
    if (storage_snapshot && storage_snapshot->metadata)
        state = storage_snapshot->metadata->datalake_table_state;

    if (is_table_function || state)
        configuration->lazyInitializeIfNeeded(object_storage, query_context);
    else
        configuration->update(object_storage, query_context);

    return configuration->getMinMaxCountStatistics(columns, query_context, state);
}

std::optional<UInt64> StorageObjectStorage::totalBytes(ContextPtr query_context) const
{
    if (!configuration->supportsTotalBytes(query_context, object_storage->getType()))
        return std::nullopt;

    if (distributed_processing)
        return std::nullopt;

    if (query_context->totalsWithoutStorageAccess())
        return std::nullopt;

    is_table_function ? configuration->lazyInitializeIfNeeded(object_storage, query_context) : configuration->update(object_storage, query_context);
    return configuration->totalBytes(query_context);
}

StoragePtr StorageObjectStorage::getStorageForParallelReplicasRead(const StorageSnapshotPtr & storage_snapshot, const ContextPtr & context) const
{
    if (!has_cluster_variant || is_table_function || distributed_processing)
        return nullptr;

    /// The table's own `read` reports why its format is unresolved.
    if (format_unresolved)
        return nullptr;

    if (context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY)
        return nullptr;

    const auto & settings = context->getSettingsRef();
    if (!context->canReplaceClusterEngineWithClusterVariant() || !settings[Setting::parallel_replicas_for_object_storage_tables])
        return nullptr;

    /// `ReadFromCluster` uses every replica when `max_parallel_replicas` is 1, so such a query reads the table itself.
    if (settings[Setting::max_parallel_replicas] <= 1)
        return nullptr;

    /// A materialized view reads the inserted block, not the table.
    if (context->getViewSource())
        return nullptr;

    /// The replicas do not run the query as the current user when it is not the initial one (e.g. the
    /// definer of a `SQL SECURITY DEFINER` view body), so such a query reads the table itself.
    if (context->getUserName() != context->getClientInfo().initial_user)
        return nullptr;

    /// A row policy is not applied to a remote read.
    if (getEffectiveRowPolicyFilter(*this, context))
        return nullptr;

    /// Server-internal tables are different on every server.
    if (getStorageID().database_name == DatabaseCatalog::SYSTEM_DATABASE)
        return nullptr;

    if (configuration->partition_strategy && configuration->partition_strategy_type != PartitionStrategyFactory::StrategyType::HIVE)
        return nullptr;

    if (settings[Setting::delta_lake_snapshot_start_version] != -1 || settings[Setting::delta_lake_snapshot_end_version] != -1)
        return nullptr;

    auto storage = std::make_shared<StorageObjectStorageCluster>(
        settings[Setting::cluster_for_parallel_replicas].value,
        configuration,
        object_storage,
        getStorageID(),
        storage_snapshot->metadata,
        hive_partitioning_columns.get()->hive_partition_columns_to_read_from_file_path,
        format_settings,
        catalog,
        shared_from_this());
    storage->startup();
    return storage;
}

bool StorageObjectStorage::isReadOnReplicaForInitiator(const ContextPtr & context, const SelectQueryInfo & query_info) const
{
    if (!has_cluster_variant)
        return false;

    const auto & client_info = context->getClientInfo();
    if (client_info.query_kind != ClientInfo::QueryKind::SECONDARY_QUERY || !client_info.collaborate_with_initiator)
        return false;

    const auto * query_node = query_info.query_tree ? query_info.query_tree->as<QueryNode>() : nullptr;
    if (!query_info.is_secondary_query_root || !query_node)
        return false;

    const auto * table_expression = query_node->getJoinTreeNode().get();
    while (const auto * array_join_node = table_expression->as<ArrayJoinNode>())
        table_expression = array_join_node->getTableExpressionNode().get();

    const auto * table_node = table_expression->as<TableNode>();
    return table_node && resolveStorageProxy(table_node->getStorage()).get() == this;
}

void StorageObjectStorage::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot_,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    /// Some paths bypass updateExternalDynamicMetadataIfExists and reach read with the resolution pending.
    resolveHivePartitioningSamplePathIfDeferred(local_context);

    auto storage_snapshot = storage_snapshot_;

    /// Test-only: emulate a snapshot that reached the read step without the pinned
    /// datalake_table_state (the concurrent-commit race this PR fixes), so the
    /// regression test reproduces deterministically.
    fiu_do_on(FailPoints::datalake_simulate_missing_table_state,
    {
        if (configuration->isDataLakeConfiguration() && storage_snapshot->metadata
            && storage_snapshot->metadata->datalake_table_state.has_value())
        {
            auto stripped = std::make_shared<StorageInMemoryMetadata>(*storage_snapshot->metadata);
            stripped->datalake_table_state.reset();
            storage_snapshot = std::make_shared<StorageSnapshot>(*this, std::move(stripped));
        }
    });

    /// The state can be pinned on another storage object of the same table (a `DataLakeCatalog` builds one per lookup),
    /// so the configuration of this one may not be initialized yet.
    if (configuration->isDataLakeConfiguration() && storage_snapshot->metadata
        && storage_snapshot->metadata->datalake_table_state.has_value())
        configuration->lazyInitializeIfNeeded(object_storage, local_context);

    /// The read pipeline needs a single, internally consistent metadata snapshot: the requested
    /// columns (prepareReadingFromFormat below), the field-id mapping used to list/read files, and
    /// the read-in-order sorting key must all come from the SAME data lake snapshot. Normally
    /// updateExternalDynamicMetadataIfExists pins datalake_table_state during analysis, but a
    /// concurrent commit (TOCTOU between setInMemoryMetadata and getInMemoryMetadataPtr) can leave
    /// it unset here. Pin one coherent snapshot now, before prepareReadingFromFormat, so every
    /// consumer observes the same state. Mirrors updateExternalDynamicMetadataIfExists.
    if (configuration->isDataLakeConfiguration() && storage_snapshot->metadata
        && !storage_snapshot->metadata->datalake_table_state.has_value())
    {
        /// Initialize underlying datalake metadata if it has not been yet.
        /// Cluster table function workers and other paths that bypass the analyzer
        /// reach `read` without having had `update`/`updateExternalDynamicMetadataIfExists`
        /// called, so `getTableStateSnapshot` would otherwise hit an "uninitialized" assertion.
        if (is_table_function)
            configuration->lazyInitializeIfNeeded(object_storage, local_context);
        else
            configuration->update(object_storage, local_context);

        if (auto state = configuration->getTableStateSnapshot(local_context))
        {
            StorageInMemoryMetadata pinned = *storage_snapshot->metadata;
            pinned.setDataLakeTableState(*state);

            /// Reload columns and sorting key from the same state so they cannot diverge.
            if (configuration->shouldReloadSchemaForConsistency(local_context))
            {
                if (auto rebuilt = configuration->buildStorageMetadataFromState(*state, local_context))
                    pinned = rebuilt->withVirtuals(VirtualColumnUtils::getVirtualsForFileLikeStorage(
                        rebuilt->columns, local_context, format_settings, configuration->partition_strategy_type));
            }

            storage_snapshot = std::make_shared<StorageSnapshot>(
                *this, std::make_shared<StorageInMemoryMetadata>(std::move(pinned)));
        }
    }

    const bool read_tasks_from_initiator = distributed_processing || isReadOnReplicaForInitiator(local_context, query_info);

    if (read_tasks_from_initiator && local_context->getSettingsRef()[Setting::max_streams_for_files_processing_in_cluster_functions])
        num_streams = clampClusterFunctionNumStreams(
            local_context->getSettingsRef()[Setting::max_streams_for_files_processing_in_cluster_functions]);

    /// For data lake we did update in getExternalDynamicMetadata.
    if (!is_table_function && !configuration->isDataLakeConfiguration())
    {
        configuration->update(object_storage, local_context);
    }

    /// After `update`, which can replace the client with one built from the current endpoint settings.
    checkHeadersAndFormat(local_context);

    if (configuration->partition_strategy && configuration->partition_strategy_type != PartitionStrategyFactory::StrategyType::HIVE)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Reading from a partitioned {} storage is not implemented yet",
                        getName());
    }

    const auto & settings = local_context->getSettingsRef();
    /// The change data feed of a Delta Lake table (`delta_lake_snapshot_start_version`) is read like a snapshot:
    /// `IDataLakeMetadata::iterate` returns the data files with the changes.
    if (configuration->isDataLakeConfiguration()
        && settings[Setting::delta_lake_snapshot_start_version] == -1
        && settings[Setting::delta_lake_snapshot_end_version] != -1)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot use delta_lake_snapshot_end_version without delta_lake_snapshot_start_version");
    }

    const auto hive_columns = hive_partitioning_columns.get();
    auto read_from_format_info = configuration->prepareReadingFromFormat(
        object_storage,
        column_names,
        storage_snapshot,
        supportsSubsetOfColumns(local_context),
        supports_tuple_elements,
        local_context,
        PrepareReadingFromFormatHiveParams{ hive_columns->file_columns, hive_columns->hive_partition_columns_to_read_from_file_path.getNameToTypeMap() });


    if (query_info.prewhere_info)
        read_from_format_info = updateFormatPrewhereInfo(read_from_format_info, query_info.prewhere_info);

    const bool need_only_count = (query_info.optimize_trivial_count
                                  || (read_from_format_info.requested_columns.empty()
                                      && !read_from_format_info.prewhere_info))
        && settings[Setting::optimize_count_from_files]
        && !query_info.row_level_filter
        && !VirtualColumnUtils::hasRowDependentVirtualColumns(read_from_format_info.requested_virtual_columns);

    auto modified_format_settings{format_settings};
    if (!modified_format_settings.has_value())
        modified_format_settings.emplace(getFormatSettings(local_context));

    configuration->modifyFormatSettings(modified_format_settings.value(), *local_context);

    auto read_step = std::make_unique<ReadFromObjectStorageStep>(
        storage_id,
        object_storage,
        configuration,
        column_names,
        storage_snapshot->metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader).getNamesAndTypesList(),
        query_info,
        storage_snapshot,
        modified_format_settings,
        read_tasks_from_initiator,
        read_from_format_info,
        need_only_count,
        local_context,
        max_block_size,
        num_streams);
    read_step->setParallelizeOutputAfterReading(parallelizeOutputAfterReading(local_context));

    query_plan.addStep(std::move(read_step));

    if (read_tasks_from_initiator)
        addFilterPushedDownByInitiator(query_plan, local_context);
}

void StorageObjectStorage::addFilterPushedDownByInitiator(QueryPlan & query_plan, const ContextPtr & local_context)
{
    const String & serialized = local_context->getSettingsRef()[Setting::cluster_table_function_pushed_down_filter].value;
    if (serialized.empty())
        return;

    const String decoded = base64Decode(serialized);
    ReadBufferFromString in(decoded);
    DeserializedSetsRegistry registry;
    auto filter = ActionsDAG::deserialize(in, ActionsDAGSerializationVersion(0), registry, local_context);
    QueryPlan::deserializeAndMakeSets(registry, in, local_context);

    const auto header = query_plan.getCurrentHeader();
    std::unordered_map<String, const ActionsDAG::Node *> inputs;
    for (const auto * input : filter.getInputs())
    {
        const auto * column = header->findByName(input->result_name);
        if (!column || !column->type->equals(*input->result_type))
            return;
        inputs.emplace(input->result_name, input);
    }

    const auto * filter_node = filter.getOutputs().at(0);
    const String filter_column_name = filter_node->result_name;
    const bool filter_is_read_column = filter_node->type == ActionsDAG::ActionType::INPUT;

    ActionsDAG::NodeRawConstPtrs outputs{filter_node};
    for (const auto & column : header->getColumnsWithTypeAndName())
    {
        auto it = inputs.find(column.name);
        const auto * node = it != inputs.end() ? it->second : &filter.addInput(column.name, column.type);
        if (node != filter_node)
            outputs.push_back(node);
    }
    filter.getOutputs() = std::move(outputs);

    auto filter_step = std::make_unique<FilterStep>(header, std::move(filter), filter_column_name, !filter_is_read_column);
    filter_step->setStepDescription("Filter pushed down by the initiator");
    query_plan.addStep(std::move(filter_step));
}

SinkToStoragePtr StorageObjectStorage::write(
    const ASTPtr &,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr local_context,
    bool /* async_insert */)
{
    /// For data lake we did update in getExternalDynamicMetadata.
    if (!is_table_function && !configuration->isDataLakeConfiguration())
    {
        configuration->update(object_storage, local_context);
    }

    checkHeadersAndFormat(local_context);

    return createSink(
        configuration, object_storage, storage_id, format_settings, catalog, metadata_snapshot, local_context,
        getPartitionedWriteAccessCheck());
}

StorageWriteSessionPtr StorageObjectStorage::beginWrite(
    const ASTPtr & query,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr local_context,
    bool async_insert)
{
    if (auto session = createWriteSession(configuration, object_storage, storage_id, format_settings, catalog, metadata_snapshot, local_context))
        return session;
    return IStorage::beginWrite(query, metadata_snapshot, local_context, async_insert);
}

static void checkWriteIsPossible(const StorageObjectStorageConfiguration & configuration)
{
    if (configuration.isArchive())
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Table reads from an archive. Write into archive is not supported");
    }

    if (configuration.getRawPath().hasGlobsIgnorePlaceholders())
    {
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Table is in readonly mode because of globs in path");
    }

    if (!configuration.supportsWrites())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Writes are not supported for engine");
}

StorageWriteSessionPtr StorageObjectStorage::createWriteSession(
    const StorageObjectStorageConfigurationPtr & configuration,
    const ObjectStoragePtr & object_storage,
    const StorageID & storage_id,
    const std::optional<FormatSettings> & format_settings,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & local_context)
{
    if (!configuration->isDataLakeConfiguration())
        return nullptr;

    checkWriteIsPossible(*configuration);
    const auto sample_block = std::make_shared<const Block>(metadata_snapshot->getSampleBlock());
    return configuration->beginWrite(sample_block, metadata_snapshot, storage_id, object_storage, format_settings, local_context, catalog);
}

SinkToStoragePtr StorageObjectStorage::createSink(
    const StorageObjectStorageConfigurationPtr & configuration,
    const ObjectStoragePtr & object_storage,
    const StorageID & storage_id,
    const std::optional<FormatSettings> & format_settings,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & local_context,
    const PartitionedWriteAccessCheck & write_access_check)
{
    const auto sample_block = std::make_shared<const Block>(metadata_snapshot->getSampleBlock());
    const auto & settings = configuration->getQuerySettings(local_context);

    const auto raw_path = configuration->getRawPath();

    checkWriteIsPossible(*configuration);

    if (configuration->isDataLakeConfiguration() && configuration->supportsWrites())
        return configuration->write(sample_block, metadata_snapshot, storage_id, object_storage, format_settings, local_context, catalog);

    /// Not a data lake, just raw object storage

    if (configuration->partition_strategy)
    {
        return std::make_shared<PartitionedStorageObjectStorageSink>(
            object_storage, configuration, format_settings, sample_block, local_context, write_access_check);
    }

    auto paths = configuration->getPaths();

    /// Every key this insert writes - the one it starts with, and every generated one - is reserved until the
    /// insert is over, so that a concurrent insert into the same table picks a different one: a key is published
    /// for the readers only after its object has been committed, and until then the object storage does not have
    /// it either, so nothing else would tell the two inserts apart and one of them would overwrite the data of the other.
    ///
    /// This is done before a truncating insert deletes anything: it fails when a concurrent insert is writing the
    /// same starting key, see `checkAndGetNewFileOnInsertIfNeeded`. A truncating insert keeps the starting key, so
    /// the cleanup below does not change it.
    auto reservations = std::make_shared<WrittenPathReservations>(configuration);

    /// The truncating inserts are coordinated on the raw key of the table, whatever key they start writing: a truncating
    /// insert that is not split starts from the last key that is not a part of a split tail, while one that is split
    /// starts from the raw key. If they reserved only their starting keys, both could run at the same time - the split one
    /// would step over the key the other one is writing in its cleanup, and the table would end up with the objects of
    /// both rewrites rather than of one of them.
    ///
    /// The raw key is the first path of the table, which no insert ever changes. It is reserved before the starting key
    /// is selected, and the selection is made from the paths of the table read after the reservation: otherwise a
    /// concurrent truncating insert could rewrite the table and finish between the selection and the reservation, and
    /// this insert would then write a key that the other one has already removed, publishing it again next to the
    /// objects of the other rewrite.
    const String raw_key = paths.front().path;
    if (settings.truncate_on_insert)
    {
        if (!reservations->tryReserveStartingPath(raw_key))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Object in bucket {} with key {} is being written by a concurrent insert into the table, "
                "and the table cannot be overwritten with {}_truncate_on_insert until that insert is over",
                configuration->getNamespace(), raw_key, configuration->getTypeName());
        paths = configuration->getPaths();
    }

    /// The key this insert starts with. With `*_create_new_file_on_insert`, the insert steps aside from an existing
    /// object into a new key - which is registered in the table only after the object has been written and committed,
    /// see below.
    String first_key = raw_key;
    /// When the data is split by size, the objects after the first one are named as `data.1.parquet`, `data.2.parquet`, ...
    /// The numbering is derived from the key of the table: the next objects are `data.tsv` -> `data.1.tsv`, ...,
    /// and an insert that had to step aside from an existing object into a numbered key continues the numbering from there.
    const NumberedFileNames numbered_keys = getNumberedFileNames(first_key);

    /// A truncating insert that is not split overwrites the last key of the table, as it always did before the splitting
    /// by size existed - the keys that the inserts with `*_create_new_file_on_insert` alone have stepped aside into are kept
    /// along with their objects. The keys written by a previous split insert do not count: they are deleted below.
    /// A truncating insert that is split claims the whole numbered sequence, and so starts from the key of the table.
    /// The split tail is read after the paths: a key that a concurrent split insert publishes in between is then
    /// either absent from the paths, or present in the split tail, and never taken for a key that is not split.
    if (settings.truncate_on_insert && !settings.split_on_write_by_size_bytes)
    {
        const Strings split_tail = configuration->getSplitTailPaths();
        for (auto it = paths.rbegin(); it != paths.rend(); ++it)
        {
            if (std::ranges::find(split_tail, it->path) == split_tail.end())
            {
                first_key = it->path;
                break;
            }
        }
    }
    /// Every key of the table after the first one is a numbered key, so an insert with `*_create_new_file_on_insert`
    /// starts probing from the number of the keys the table knows, as it always did: every probe is a request to the
    /// object storage, and starting from 1 would make the N-th insert probe all the keys of the previous inserts again.
    /// A truncating insert overwrites the numbered keys from the beginning, see below.
    size_t sequence_number = settings.create_new_file_on_insert && !settings.truncate_on_insert ? paths.size() : 1;

    /// The written key can differ from the typed URI that the source access check covered, e.g. after `{_schema_hash}`
    /// is expanded, so it is checked before it is probed or written.
    if (write_access_check)
        write_access_check(local_context, configuration->getURIForAccessCheck(first_key));

    /// A key renamed by `*_create_new_file_on_insert` or generated for the data split by size can be outside the grant,
    /// e.g. `data.1.tsv` for `data.tsv`. The check is captured by value: it is called by the sink for every next object.
    std::function<void(const String &)> check_key;
    if (write_access_check)
        check_key = [write_access_check, local_context, configuration](const String & key)
        {
            write_access_check(local_context, configuration->getURIForAccessCheck(key));
        };

    if (auto new_key = checkAndGetNewFileOnInsertIfNeeded(
            *object_storage, *configuration, settings, first_key, numbered_keys, sequence_number, *reservations, check_key))
        first_key = *new_key;

    /// The new objects are registered in the configuration, so that they are visible for reading from the same table.
    StorageObjectStorageSink::GetNextPathCallback get_next_path;
    StorageObjectStorageSink::PublishPathCallback publish_path;
    if (settings.split_on_write_by_size_bytes)
    {
        get_next_path = [storage = object_storage, config = configuration, settings, numbered_keys, sequence_number, reservations, check_key]() mutable -> String
        {
            return getNextKeyForSplittingBySize(*storage, *config, settings, numbered_keys, sequence_number, *reservations, check_key);
        };
    }

    /// A new key - the first one of the insert when it had to step aside from an existing object, or any next
    /// one of an insert split by size - becomes visible for the readers of this table only after the object
    /// has been committed: a `SELECT` running concurrently with the insert never plans a key whose object is
    /// still being written, or was never created at all because the insert failed. The registration is a
    /// single atomic step on the shared list, so that a `SELECT` that snapshots it concurrently sees either
    /// the list without this key or the list with it, and never a copy of a vector that is being
    /// reallocated under it.
    ///
    /// The reservations are captured here as well, so that they outlive the sink: the sink calls the callback
    /// only for a key that is not published yet, but the starting key of a plain insert is reserved as well,
    /// and it has to stay reserved until the insert is over even though nothing is ever published for it.
    ///
    /// The starting key of a plain insert is in the list of the paths whether its object exists or not, so the list
    /// does not tell the next insert that it is taken. Once its object is committed, it is kept as committed in the
    /// configuration instead, before the reservation is released, so that the next insert with
    /// `*_create_new_file_on_insert` steps aside from it even if the object storage does not report it yet.
    ///
    /// A new key whose registration fails (e.g. on an allocation) is removed together with its committed object:
    /// otherwise a glob pattern over the prefix would read it, and the next truncating insert would not delete it,
    /// as it deletes only the keys the table knows. The key is still reserved by this insert while it is removed.
    publish_path = [config = configuration, storage = object_storage, reservations, raw_key,
                    written_by_split = settings.split_on_write_by_size_bytes != 0](const String & new_key)
    {
        if (new_key == raw_key)
        {
            config->commitPathWrittenByInsert(new_key);
            return;
        }

        try
        {
            config->appendPath({new_key}, written_by_split);
        }
        catch (...)
        {
            try
            {
                storage->removeObjectIfExists(StoredObject(new_key));
                LOG_INFO(getLogger("StorageObjectStorage"), "Removed the object {} that a failed insert has not managed to register", new_key);
            }
            catch (...)
            {
                tryLogCurrentException(getLogger("StorageObjectStorage"),
                    fmt::format("Cannot remove the object {} that a failed insert has not managed to register", new_key));
            }
            throw;
        }
    };

    auto sink = std::make_shared<StorageObjectStorageSink>(
        first_key,
        object_storage,
        format_settings,
        sample_block,
        local_context,
        configuration->format,
        configuration->compression_method,
        /* format_filter_info = */ nullptr,
        settings.split_on_write_by_size_bytes,
        std::move(get_next_path),
        std::move(publish_path),
        /* path_is_published = */ false,
        /// A cancelled rewrite of the starting key in HDFS or in ADLS Gen2 (OneLake) deletes the file the previous insert has committed, and the
        /// key must not stay taken: the next insert would refuse to write it, or step aside from it, leaving the table
        /// without its base file. It is still reserved by this insert while the cancelled write cleans up.
        [config = configuration](const String & removed_key) { config->forgetPathCommittedByInsert(removed_key); },
        /// Another writer can take the same key between the probe above and the end of the upload.
        /* fail_if_exists = */ settings.create_new_file_on_insert && !settings.truncate_on_insert);

    /// A truncating insert overwrites the table: it starts from the key chosen above, the split objects
    /// of the previous split inserts are forgotten, and the numbering starts over, overwriting them one by one.
    /// It does not matter whether the current insert is split by size: a rewrite with
    /// `*_split_on_write_by_size_bytes` turned back to 0 has to drop the numbered tail of the previous
    /// split insert as well, otherwise both this table and the readers of a wildcard path over the same
    /// prefix keep seeing the stale rows.
    ///
    /// The cleanup is done only after the sink has started writing the first object of this insert, so that
    /// an insert that cannot even start it fails without deleting a part of the old data. Starting an object
    /// does not replace the old one in S3 or Azure - that happens only when the object is committed - so a failed
    /// cleanup leaves the first object intact as well. HDFS is different: opening the first file for a rewrite
    /// truncates it immediately, exactly as for any insert with `hdfs_truncate_on_insert`, so there a failed cleanup
    /// loses the base file - the same as an insert that fails in the middle of writing the data.
    /// Running the cleanup first would not help: a failure to open the file would then lose the tail instead.
    ///
    /// If the cleanup fails, the sink is cancelled before it is destroyed: an uncancelled HDFS buffer would
    /// finalize the starting file on destruction, leaving an empty file that a glob reads, and that a plain insert
    /// would refuse as an existing one. A cancelled HDFS write deletes the file instead, and a cancelled S3 or Azure
    /// upload leaves the previous object. The sink keeps the reservations of its keys alive while it cleans up.
    if (settings.truncate_on_insert)
    {
        try
        {
            /// The same logger the storage uses; the sink is created from a static context.
            const auto log = getLogger(fmt::format("Storage{}({})", configuration->getEngineName(), storage_id.getFullTableName()));

            /// The cleanup set is taken from the live list of the paths, after the starting key has been reserved
            /// above, and not from the snapshot taken at the beginning: a concurrent insert into the same table can
            /// complete and publish its keys between that snapshot and the reservation, and this insert overwrites
            /// the table, so it has to delete them as well. The inserts that have not completed yet still hold the
            /// reservations of their keys, and the cleanup steps over them, see `removeStaleSplitObjects`.
            const auto live_paths = configuration->getPaths();

            /// A truncating insert split by size claims the whole numbered sequence, and so deletes every key
            /// after the first one. An insert that is not split deletes only the keys written by a previous split
            /// insert: the keys that an insert stepped aside into with `*_create_new_file_on_insert` alone are kept,
            /// as before the splitting by size existed.
            std::vector<String> stale_keys;
            if (settings.split_on_write_by_size_bytes)
            {
                stale_keys.reserve(live_paths.size() - 1);
                for (auto it = live_paths.begin() + 1; it != live_paths.end(); ++it)
                    stale_keys.push_back(it->path);
            }
            else
            {
                stale_keys = configuration->getSplitTailPaths();
            }

            if (!stale_keys.empty())
            {
                /// These objects were written by this table, and are deleted whatever their keys are - unless
                /// a concurrent insert is still writing them, see `removeStaleSplitObjects`.

                /// A key is dropped from the list of the paths only after the object is gone, so that a failure to
                /// remove one leaves the table reading exactly the objects that are still there: neither the whole
                /// tail when nothing could be removed, nor a key whose object the cleanup has already deleted.
                removeStaleSplitObjects(
                    *object_storage,
                    *configuration,
                    stale_keys,
                    [&](const String & removed_key) { configuration->retirePath(removed_key); },
                    log);
            }
            else if (settings.split_on_write_by_size_bytes && live_paths.size() == 1)
            {
                /// The table has no numbered tail of its own to delete - it either never had one, or lost it
                /// on a reload. Only a truncating insert that is split by size claims the numbered sequence.
                removeStaleSplitObjectsByNumber(
                    *object_storage,
                    *configuration,
                    getNumberedFileNames(live_paths.front().path),
                    settings.create_new_file_on_insert,
                    log,
                    check_key);
            }
        }
        catch (...)
        {
            sink->cancel();
            throw;
        }
    }

    return sink;
}

void StorageObjectStorage::checkOptimizeModifiers(const ASTPtr & partition, bool deduplicate, bool cleanup, const String & engine_name)
{
    if (partition)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Partition cannot be specified when optimizing table of type {}", engine_name);

    if (deduplicate)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DEDUPLICATE cannot be specified when optimizing table of type {}", engine_name);

    if (cleanup)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CLEANUP cannot be specified when optimizing table of type {}", engine_name);
}

bool StorageObjectStorage::optimize(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & metadata_snapshot,
    const ASTPtr & partition,
    bool /*final*/,
    bool deduplicate,
    const Names & /* deduplicate_by_columns */,
    bool cleanup,
    ContextPtr context)
{
    checkOptimizeModifiers(partition, deduplicate, cleanup, getName());
    checkSessionMayUseServerIdentity(*object_storage, context);
    return configuration->optimize(object_storage, metadata_snapshot, context, format_settings, catalog);
}

void StorageObjectStorage::truncate(
    const ASTPtr & /* query */,
    const StorageMetadataPtr & /* metadata_snapshot */,
    ContextPtr local_context,
    TableExclusiveLockHolder & /* table_holder */)
{
    const auto path = configuration->getRawPath();

    if (configuration->isArchive())
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Table '{}' reads from an archive and cannot be truncated",
                        getStorageID().getNameForLogs());
    }

    if (configuration->isDataLakeConfiguration())
    {
        if (!configuration->supportsTruncate())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Truncate is not supported for this data lake engine");

        getExternalMetadata(local_context)->truncate(local_context, catalog, getStorageID());
        return;
    }

    if (path.hasGlobsIgnorePlaceholders())
    {
        throw Exception(
            ErrorCodes::DATABASE_ACCESS_DENIED,
            "Can't truncate table '{}' in readonly mode because of globs in path",
            getStorageID().getNameForLogs());
    }

    if (path.hasPartitionWildcard())
    {
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Truncate is not supported for partitioned table '{}'",
            getStorageID().getNameForLogs());
    }

    checkHiveFormat();

    /// The credentials of the client follow the session that truncates, as for `write`.
    if (!is_table_function)
        configuration->update(object_storage, local_context);

    auto paths = configuration->getPaths();

    /// The keys after the first one were written by the inserts into this table - with `*_create_new_file_on_insert`
    /// or by splitting the data by size. They are deleted before the first key, and the first key is deleted last:
    /// the first key is the table itself, and it stays in the list of the paths whatever happens, so its object
    /// has to remain readable until everything else is gone - otherwise a removal that fails part-way through
    /// the tail would leave the table planning reads of an object that does not exist anymore, and every
    /// following `SELECT` would fail with `FILE_DOESNT_EXIST` until an insert recreates the object.
    ///
    /// The table forgets each of the tail keys as soon as its object is gone. The removal can succeed only
    /// partially - the object storages report which objects they did delete - so the keys are retired from
    /// the reported set even when the removal throws, exactly like the truncating insert retires the keys
    /// one by one.
    if (paths.size() > 1)
    {
        StoredObjects tail_objects;
        tail_objects.reserve(paths.size() - 1);
        for (auto it = paths.begin() + 1; it != paths.end(); ++it)
            tail_objects.emplace_back(it->path);

        StoredObjects successful_objects;
        SCOPE_EXIT({
            for (const auto & object : successful_objects)
            {
                /// Logged here rather than left to the object storage: not every one of them logs the objects it deletes.
                LOG_INFO(log, "Removed the object {} written by a previous insert into the truncated table", object.remote_path);
                configuration->retirePath(object.remote_path);
            }
        });

        object_storage->removeObjectsIfExist(tail_objects, &successful_objects);
    }

    object_storage->removeObjectIfExists(StoredObject(paths.front().path));
    configuration->forgetPathCommittedByInsert(paths.front().path);
    LOG_INFO(log, "Removed the object {} of the truncated table", paths.front().path);

    /// The table only ever deletes the numbered keys it remembers, and it remembers only the ones written since
    /// it was loaded: the engine keeps no metadata about the objects it has written, and a `DETACH` / `ATTACH` or
    /// a server restart rebuilds the list of the paths from the single configured key. A numbered object left over
    /// from an earlier split insert is therefore not attributable to this table anymore, and `TRUNCATE TABLE`
    /// leaves it where it is rather than deleting an object that may as well belong to someone else. That is not
    /// worth an error - the truncated table does not read those objects either - but it is worth a warning, so
    /// that the leftovers that a glob pattern over the bucket still sees do not come as a surprise.
    ///
    /// Unlike the `File` engine, which scans the directory for every numbered name, only the first numbered key is
    /// probed: listing differs between the backends (a prefix in S3 and Azure, a directory in HDFS) and can be
    /// expensive for a large prefix. A forgotten tail that does not start from the first number - the one written
    /// with `*_create_new_file_on_insert` stepping over the keys taken by someone else - is left without a warning.
    ///
    /// The probe is made only when `*_split_on_write_by_size_bytes` is enabled for the query: a key that the table
    /// is not configured with may be unreadable for its credentials (S3 answers `403` for a missing key without
    /// `s3:ListBucket`, and a policy may cover the exact key only), and a plain `TRUNCATE TABLE` of a table that never
    /// used splitting must not need more permissions than reading and deleting its own object.
    if (paths.size() == 1 && configuration->getQuerySettings(local_context).split_on_write_by_size_bytes)
    {
        const auto numbered_keys = getNumberedFileNames(paths.front().path);
        const String forgotten_key = numbered_keys.getName(1);
        if (object_storage->exists(StoredObject(forgotten_key)))
            LOG_WARNING(
                log,
                "The truncated table {} has left the object {} in place: it was written by an insert split by size "
                "before the table was reloaded, and the table no longer attributes it to itself. "
                "Remove it manually if it is not needed.",
                getStorageID().getNameForLogs(),
                forgotten_key);
    }
}

void StorageObjectStorage::checkTableCanBeDropped(ContextPtr query_context) const
{
    /// Dropping a data lake may delete its data with the client it holds: in the query, or later in the background with
    /// the global settings.
    if (configuration->isDataLakeConfiguration()
        && (query_context->getSettingsRef()[Setting::iceberg_delete_data_on_drop]
            || query_context->getGlobalContext()->getSettingsRef()[Setting::iceberg_delete_data_on_drop]))
        checkSessionMayUseServerIdentity(*object_storage, query_context);
}

void StorageObjectStorage::drop()
{
    dropTable(configuration, catalog, storage_id);
}

void StorageObjectStorage::dropTable(
    const StorageObjectStorageConfigurationPtr & configuration,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const StorageID & storage_id)
{
    /// A table of an `Atomic` database is dropped by a background thread, which has no query context.
    /// A table of a `DataLakeCatalog` database is dropped inside the query, so the query settings apply.
    auto query_context = CurrentThread::tryGetQueryContext();
    auto drop_context = query_context ? query_context : Context::getGlobalContextInstance();
    if (catalog)
    {
        const auto [namespace_name, table_name] = DataLake::parseTableName(storage_id.getTableName());
        catalog->dropTable(namespace_name, table_name, drop_context->getSettingsRef()[Setting::iceberg_delete_data_on_drop]);
        /// The data of a catalog table is left to the catalog: other tables of the catalog may share its location.
        return;
    }
    configuration->drop(drop_context);
}

std::unique_ptr<ReadBufferIterator> StorageObjectStorage::createReadBufferIterator(
    const ObjectStoragePtr & object_storage,
    const StorageObjectStorageConfigurationPtr & configuration,
    const std::optional<FormatSettings> & format_settings,
    ObjectInfos & read_keys,
    const ContextPtr & context)
{
    /// Force serial listing during schema/format inference: the parallel iterator returns keys in
    /// scheduler (non-deterministic) order, and inference reads the first listed file(s), so parallel
    /// listing could otherwise make the inferred format/schema depend on listing timing.
    /// `s3_list_object_parallelism` must stay a pure performance knob.
    auto query_settings = configuration->getQuerySettings(context);
    query_settings.list_object_parallelism = 1;

    auto file_iterator = StorageObjectStorageSource::createFileIterator(
        configuration,
        query_settings,
        object_storage,
        nullptr, /* storage_metadata */
        false, /* distributed_processing */
        context,
        {}, /* predicate*/
        {},
        {}, /* virtual_columns */
        {}, /* hive_columns */
        &read_keys);

    return std::make_unique<ReadBufferIterator>(
        object_storage, configuration, file_iterator,
        format_settings, getSchemaCache(context, configuration->getTypeName()), read_keys, context);
}

ColumnsDescription StorageObjectStorage::resolveSchemaFromData(
    const ObjectStoragePtr & object_storage,
    const StorageObjectStorageConfigurationPtr & configuration,
    const std::optional<FormatSettings> & format_settings,
    std::string & sample_path,
    const ContextPtr & context)
{
    ObjectInfos read_keys;
    auto iterator = createReadBufferIterator(object_storage, configuration, format_settings, read_keys, context);
    auto schema = readSchemaFromFormat(configuration->format, format_settings, *iterator, context);
    sample_path = iterator->getLastFilePath();
    return schema;
}

std::string StorageObjectStorage::resolveFormatFromData(
    const ObjectStoragePtr & object_storage,
    const StorageObjectStorageConfigurationPtr & configuration,
    const std::optional<FormatSettings> & format_settings,
    std::string & sample_path,
    const ContextPtr & context)
{
    ObjectInfos read_keys;
    auto iterator = createReadBufferIterator(object_storage, configuration, format_settings, read_keys, context);
    auto format_and_schema = detectFormatAndReadSchema(format_settings, *iterator, context, /*structure_is_required=*/false).second;
    sample_path = iterator->getLastFilePath();
    return format_and_schema;
}

std::pair<ColumnsDescription, std::string> StorageObjectStorage::resolveSchemaAndFormatFromData(
    const ObjectStoragePtr & object_storage,
    const StorageObjectStorageConfigurationPtr & configuration,
    const std::optional<FormatSettings> & format_settings,
    std::string & sample_path,
    const ContextPtr & context)
{
    ObjectInfos read_keys;
    auto iterator = createReadBufferIterator(object_storage, configuration, format_settings, read_keys, context);
    auto [columns, format] = detectFormatAndReadSchema(format_settings, *iterator, context);
    sample_path = iterator->getLastFilePath();
    configuration->format = format;
    return std::pair(columns, format);
}

namespace
{
bool hasPartitionStrategyArgument(const ASTs & args)
{
    for (const auto & arg : args)
    {
        const auto * function = arg->as<ASTFunction>();
        if (!function || function->name != "equals" || !function->arguments)
            continue;

        const auto & children = function->arguments->children;
        if (children.size() == 2 && children[0]->getColumnName() == "partition_strategy")
            return true;
    }

    return false;
}
}

void StorageObjectStorage::addInferredEngineArgsToCreateQuery(ASTs & args, const ContextPtr & context) const
{
    configuration->addStructureAndFormatToArgsIfNeeded(args, "", configuration->format, context, /*with_structure=*/false);

    /// On `ATTACH`, `RESTORE` or replicated-DDL replay the strategy was derived from the stored definition, and
    /// every later load derives it the same way, so the definition is kept as it is (`RESTORE` compares it
    /// with the one in the backup).
    if (configuration->is_create_query
        && configuration->partition_strategy_was_inferred
        && configuration->partition_strategy_type == PartitionStrategyFactory::StrategyType::NONE
        && !configuration->getRawPath().hasGlobsIgnorePlaceholders()
        && !hasPartitionStrategyArgument(args))
    {
        /// An implicit strategy `none` on a non-globbed path (a `CREATE` under
        /// `file_like_engine_default_partition_strategy = 'wildcard'`) is not recoverable from
        /// the definition on reload: `initPartitionStrategy` resolves such a path to `hive` when
        /// loading from metadata if `hive` can take the key. It must therefore be persisted as an explicit
        /// `partition_strategy = 'none'` engine argument, which only the S3 and Azure parsers
        /// accept. For any other backend, refuse the definition instead of creating a table
        /// that silently switches to the `hive` strategy after a server restart.
        const auto storage_type = configuration->getType();
        if (storage_type != ObjectStorageType::S3 && storage_type != ObjectStorageType::Azure)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "`PARTITION BY` without an explicit `partition_strategy` resolves to 'none' under "
                "`file_like_engine_default_partition_strategy = 'wildcard'`, and this engine can not persist "
                "`partition_strategy = 'none'` in the table metadata, so the table would change to the 'hive' "
                "strategy after a server restart. Set `file_like_engine_default_partition_strategy = 'hive'` "
                "or remove `PARTITION BY`");

        ASTs partition_strategy_args{
            make_intrusive<ASTIdentifier>("partition_strategy"),
            make_intrusive<ASTLiteral>("none")};
        args.push_back(makeASTOperator("equals", std::move(partition_strategy_args)));
    }
}

SchemaCache & StorageObjectStorage::getSchemaCache(const ContextPtr & context, const std::string & storage_engine_name)
{
    if (storage_engine_name == "s3")
    {
        static SchemaCache schema_cache(
            context->getConfigRefSlow().getUInt(
                "schema_inference_cache_max_elements_for_s3",
                DEFAULT_SCHEMA_CACHE_ELEMENTS));
        return schema_cache;
    }
    if (storage_engine_name == "gcs")
    {
        static SchemaCache schema_cache(
            context->getConfigRefSlow().getUInt(
                "schema_inference_cache_max_elements_for_gcs",
                DEFAULT_SCHEMA_CACHE_ELEMENTS));
        return schema_cache;
    }
    if (storage_engine_name == "hdfs")
    {
        static SchemaCache schema_cache(
            context->getConfigRefSlow().getUInt("schema_inference_cache_max_elements_for_hdfs", DEFAULT_SCHEMA_CACHE_ELEMENTS));
        return schema_cache;
    }
    if (storage_engine_name == "sftp")
    {
        static SchemaCache schema_cache(
            context->getConfigRefSlow().getUInt("schema_inference_cache_max_elements_for_sftp", DEFAULT_SCHEMA_CACHE_ELEMENTS));
        return schema_cache;
    }
    if (storage_engine_name == "azure")
    {
        static SchemaCache schema_cache(
            context->getConfigRefSlow().getUInt("schema_inference_cache_max_elements_for_azure", DEFAULT_SCHEMA_CACHE_ELEMENTS));
        return schema_cache;
    }
    if (storage_engine_name == "local")
    {
        static SchemaCache schema_cache(
            context->getConfigRefSlow().getUInt("schema_inference_cache_max_elements_for_local", DEFAULT_SCHEMA_CACHE_ELEMENTS));
        return schema_cache;
    }
    if (storage_engine_name == "web")
    {
        static SchemaCache schema_cache(
            context->getConfigRefSlow().getUInt("schema_inference_cache_max_elements_for_url", DEFAULT_SCHEMA_CACHE_ELEMENTS));
        return schema_cache;
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported storage type: {}", storage_engine_name);
}

void StorageObjectStorage::mutate(const MutationCommands & commands, ContextPtr context_)
{
    checkSessionMayUseServerIdentity(*object_storage, context_);

    /// For datalake tables (e.g. Iceberg), refresh external metadata so that the
    /// storage snapshot contains the `datalake_table_state`. Without this the mutation
    /// pipeline will hit a `LOGICAL_ERROR` exception in `iterate` when building the read side.
    /// Normally `updateExternalDynamicMetadataIfExists` is called by the
    /// analyzer/interpreter for `SELECT` and `INSERT` queries, but `InterpreterAlterQuery`
    /// does not call it before invoking `mutate`.
    updateExternalDynamicMetadataIfExists(context_);
    auto metadata_snapshot = getInMemoryMetadataPtr(context_, false);
    auto storage = getStorageID();
    configuration->mutate(commands, context_, shared_from_this(), storage, metadata_snapshot, catalog, format_settings);
}

void StorageObjectStorage::checkMutationIsPossible(const MutationCommands & commands, const Settings & /* settings */) const
{
    configuration->checkMutationIsPossible(object_storage, CurrentThread::tryGetQueryContext(), commands);
}

Pipe StorageObjectStorage::executeCommand(const String & command_name, const ASTPtr & args, ContextPtr context)
{
    checkSessionMayUseServerIdentity(*object_storage, context);
    auto metadata = getExternalMetadata(context);
    if (!metadata)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "EXECUTE command '{}' is not supported by this storage", command_name);
    return metadata->executeCommand(command_name, args, object_storage, configuration, catalog, context, storage_id);
}

void StorageObjectStorage::alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & /*alter_lock_holder*/, DDLGuardPtr & /*ddl_guard*/)
{
    /// These entrypoints reuse the client without refreshing it for the session, so check its policy first.
    checkSessionMayUseServerIdentity(*object_storage, context);

    /// Do not interleave with the hive partitioning resolution, which also updates the metadata.
    std::lock_guard lock(hive_partitioning_resolution_mutex);

    auto metadata_snapshot = getInMemoryMetadataPtr(context, false);
    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    params.apply(new_metadata, context);

    /// The stored definition of a data lake table gets its `PARTITION BY` and `ORDER BY` with the renamed columns.
    /// As `AlterCommand::apply` does, a rename that changes what a name inside a lambda refers to is refused, but not by
    /// a query that runs again a DDL that its initiator has committed.
    const bool is_secondary_replay = isSecondaryDDLReplay(context);
    auto rename_columns = [&](const ASTPtr & ast) -> ASTPtr
    {
        if (!ast)
            return nullptr;
        auto renamed = ast->clone();
        for (const auto & command : params)
        {
            if (command.type != AlterCommand::RENAME_COLUMN)
                continue;
            RenameColumnData rename_data{command.column_name, command.rename_to, /*rename_subcolumns=*/true, &new_metadata.columns};
            if (is_secondary_replay)
                RenameColumnVisitor(rename_data).visit(renamed);
            else
                renameColumnInStoredExpression(renamed, rename_data);
        }
        return renamed;
    };
    ASTPtr new_data_lake_partition_by = rename_columns(data_lake_partition_by);
    ASTPtr new_data_lake_order_by = rename_columns(data_lake_order_by);
    StorageInMemoryMetadata metadata_to_store = new_metadata;
    if (new_data_lake_partition_by && !metadata_to_store.isPartitionKeyDefined())
        metadata_to_store.partition_key = KeyDescription::getKeyFromAST(
            new_data_lake_partition_by, metadata_to_store.columns, metadata_to_store.virtuals, context);
    if (new_data_lake_order_by && !metadata_to_store.isSortingKeyDefined())
        metadata_to_store.sorting_key = KeyDescription::getKeyFromAST(
            new_data_lake_order_by, metadata_to_store.columns, metadata_to_store.virtuals, context);

    /// Check that the resulting metadata does not exceed max_query_size before mutating external state.
    checkMetadataDoesNotExceedMaxQuerySize(storage_id, metadata_to_store, context);

    if (params.isSettingsAlter())
    {
        alterSettings(new_metadata, context);
        return;
    }

    configuration->alter(object_storage, params, context, getStorageID(), catalog);

    if (catalog)
        return;

    DatabaseCatalog::instance()
        .getDatabase(storage_id.database_name)
        ->alterTable(context, storage_id, metadata_to_store, /*validate_new_create_query=*/true);
    data_lake_partition_by = new_data_lake_partition_by;
    data_lake_order_by = new_data_lake_order_by;
    setInMemoryMetadata(new_metadata);
}
void StorageObjectStorage::alterSettings(const StorageInMemoryMetadata & new_metadata, ContextPtr context)
{
    auto new_settings = std::make_shared<DataLakeStorageSettings>();
    new_settings->loadFromQuery(new_metadata.getSettingsChanges()->as<ASTSetQuery &>());

    /// The metadata object of the table is created again with the new settings. It takes the global context rather
    /// than the context of the query, so that the settings of the session which runs the `ALTER` do not stick to it.
    const auto global_context = Context::getGlobalContextInstance();

    /// The background jobs of the table (the compaction of an Iceberg table) belong to its metadata object and take
    /// the settings from it, so they are stopped before it is replaced and started again if the table has them with
    /// the new settings. This is how switching `allow_iceberg_compaction` stops or starts the compaction.
    if (configuration->isBackgroundExecutable())
    {
        configuration->finishAllBackgroundJobs();
        background_operations_assignee.finish();
    }
    auto start_background_jobs = [&]
    {
        if (configuration->isBackgroundExecutable())
            background_operations_assignee.start();
    };

    try
    {
        auto previous_settings = configuration->getDataLakeSettings();
        configuration->setDataLakeSettings(global_context, std::move(new_settings));
        try
        {
            DatabaseCatalog::instance()
                .getDatabase(storage_id.database_name)
                ->alterTable(context, storage_id, new_metadata, /*validate_new_create_query=*/true);
        }
        catch (...)
        {
            /// The definition of the table is not changed, so the table keeps the previous settings.
            configuration->setDataLakeSettings(global_context, std::move(previous_settings));
            throw;
        }
        std::lock_guard lock(settings_changes_mutex);
        auto latest_metadata_snapshot = getInMemoryMetadataPtr(context, false);
        auto latest_metadata = *latest_metadata_snapshot;
        latest_metadata.settings_changes = new_metadata.settings_changes;
        setInMemoryMetadata(latest_metadata);
    }
    catch (...)
    {
        start_background_jobs();
        throw;
    }
    start_background_jobs();
}

Pipe StorageObjectStorage::alterPartition(
    const StorageMetadataPtr & /*metadata_snapshot*/, const PartitionCommands & commands, ContextPtr context)
{
    checkSessionMayUseServerIdentity(*object_storage, context);
    return configuration->alterPartition(object_storage, commands, std::move(context), catalog, getStorageID());
}


void StorageObjectStorage::checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const
{
    checkSessionMayUseServerIdentity(*object_storage, context);
    if (catalog && std::ranges::any_of(commands, [](const AlterCommand & command) { return command.isSettingsAlter(); }))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "MODIFY SETTING and RESET SETTING are not supported for tables of a data lake catalog");

    configuration->checkAlterIsPossible(object_storage, context, commands);
}

void StorageObjectStorage::startup()
{
    if (configuration->isBackgroundExecutable())
        background_operations_assignee.start();
}

void StorageObjectStorage::shutdown(bool)
{
    if (configuration->isBackgroundExecutable())
    {
        configuration->finishAllBackgroundJobs();
        background_operations_assignee.finish();
    }
}

bool StorageObjectStorage::scheduleDataProcessingJob(BackgroundJobsAssignee & assignee)
{
    return configuration->scheduleDataProcessingJob(assignee, *this);
}

void StorageObjectStorage::checkAlterPartitionIsPossible(
    const PartitionCommands & commands,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    const Settings & /*settings*/,
    ContextPtr context) const
{
    configuration->checkAlterPartitionIsPossible(object_storage, context, commands);
}

}
