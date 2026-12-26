#include <Storages/ObjectStorage/DataLakes/Iceberg/MaterializeStatisticsExecutor.h>

#if USE_AVRO

#include <Core/Settings.h>
#include <Databases/DataLake/Common.h>
#include <Databases/DataLake/ICatalog.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Formats/Impl/Puffin/PuffinThetaSketch.h>
#include <Processors/ISink.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MutationCommands.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergIterator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
extern const int ABORTED;
extern const int BAD_ARGUMENTS;
extern const int ICEBERG_COMMIT_STATE_UNKNOWN;
extern const int ILLEGAL_STATISTICS;
extern const int LIMIT_EXCEEDED;
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
extern const int NO_SUCH_COLUMN_IN_TABLE;
extern const int SUPPORT_IS_DISABLED;
extern const int TIMEOUT_EXCEEDED;
}

namespace Setting
{
extern const SettingsInt64 iceberg_snapshot_id;
extern const SettingsInt64 iceberg_timestamp_ms;
extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
extern const SettingsNonZeroUInt64 max_block_size;
extern const SettingsMaxThreads max_threads;
}

namespace DataLakeStorageSetting
{
extern const DataLakeStorageSettingsString iceberg_metadata_file_path;
extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
}

namespace Iceberg
{

namespace
{

/// Sketches the chunks of one stream of the scan.
class ColumnSketchesSink final : public ISink
{
public:
    ColumnSketchesSink(SharedHeader header, IcebergColumnSketches & sketches_)
        : ISink(std::move(header))
        , sketches(sketches_)
    {
    }

    String getName() const override { return "ColumnSketchesSink"; }

protected:
    void consume(Chunk chunk) override { sketches.update(chunk.getColumns()); }

private:
    IcebergColumnSketches & sketches;
};

}

MaterializeStatisticsExecutor::MaterializeStatisticsExecutor(
    const MutationCommand & command_,
    const IcebergMetadata & metadata_,
    const StorageObjectStorage & storage_,
    ContextPtr context_,
    ObjectStoragePtr object_storage_,
    const PersistentTableComponents & components_,
    const DataLakeStorageSettings & data_lake_settings_,
    String write_format_,
    const std::optional<FormatSettings> & format_settings_,
    std::shared_ptr<DataLake::ICatalog> catalog_)
    : command(command_)
    , metadata(metadata_)
    , storage(storage_)
    , context(std::move(context_))
    , object_storage(std::move(object_storage_))
    , components(components_)
    , data_lake_settings(data_lake_settings_)
    , write_format(std::move(write_format_))
    , format_settings(format_settings_)
    , catalog(std::move(catalog_))
    , log(getLogger("IcebergMaterializeStatistics"))
{
}

void MaterializeStatisticsExecutor::checkSupported() const
{
    if (!USE_DATASKETCHES)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "MATERIALIZE STATISTICS of Iceberg tables requires a build with DataSketches");
    /// TODO: send the statistics file to a catalog that commits the metadata itself as a `set-statistics` update.
    if (catalog && (!catalog->supportsMetadataUpdates() || catalog->isTransactional()))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "MATERIALIZE STATISTICS is not supported for Iceberg tables in a catalog of type {}",
            catalog->getCatalogType());
    /// A catalog database fills `iceberg_metadata_file_path` itself, so only a table without a catalog can have it set by the user.
    if (!catalog && data_lake_settings[DataLakeStorageSetting::iceberg_metadata_file_path].changed)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "MATERIALIZE STATISTICS does not support the iceberg_metadata_file_path setting");
    const auto & settings = context->getSettingsRef();
    if (settings[Setting::iceberg_snapshot_id].changed || settings[Setting::iceberg_timestamp_ms].changed)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "MATERIALIZE STATISTICS does not support iceberg_snapshot_id or iceberg_timestamp_ms settings");
}

MaterializeStatisticsExecutor::SnapshotState MaterializeStatisticsExecutor::fetchSnapshotState() const
{
    /// Resolves the latest metadata as `tryCommit` does, not through a version hint that can lag behind.
    const auto latest_metadata = getLatestMetadataFileAndVersionWithCatalog(
        object_storage,
        catalog,
        storage.getStorageID().getTableName(),
        components.table_path,
        data_lake_settings,
        components.metadata_cache,
        context,
        log.get(),
        components.table_uuid,
        components.metadata_compression_method);
    auto [data_snapshot, table_state] = metadata.getRelevantState(context, latest_metadata);
    return SnapshotState{
        .data_snapshot = std::move(data_snapshot),
        .table_state = std::make_shared<TableStateSnapshot>(table_state),
        .metadata_object = getMetadataJSONObject(
            latest_metadata.path,
            object_storage,
            components.metadata_cache,
            context,
            log,
            latest_metadata.compression_method,
            components.table_uuid),
        .storage_metadata = metadata.buildStorageMetadataFromState(DataLakeTableStateSnapshot{table_state}, context),
        .schema_fields = components.schema_processor->getIcebergTableSchemaById(table_state.schema_id)->getArray(f_fields),
    };
}

MaterializeStatisticsExecutor::SketchedColumns MaterializeStatisticsExecutor::resolveColumns(const SnapshotState & state) const
{
    const auto & columns = state.storage_metadata->getColumns();
    auto candidates = command.statistics_columns.empty() ? columns.getAllPhysical() : NamesAndTypesList{};
    for (const auto & name : command.statistics_columns)
    {
        const auto column = columns.tryGetPhysical(name);
        if (!column)
            throw Exception(
                ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "There is no column {} in table {}", name, storage.getStorageID().getNameForLogs());
        if (!PuffinColumnThetaSketch::isSupportedType(column->type))
            throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Statistics of column {} of type {} are not supported", name, column->type->getName());
        if (!candidates.contains(name))
            candidates.push_back(*column);
    }
    SketchedColumns result;
    for (const auto & [name, type] : candidates)
    {
        if (const auto field_id = IcebergColumnSketches::sketchedFieldId(name, type, state.schema_fields))
        {
            result.names.push_back(name);
            result.field_ids.push_back(*field_id);
        }
    }
    return result;
}

/// The nearest ancestor of the snapshot, itself included, whose sketches of `field_ids` are exact for the current schema and
/// after which every snapshot is an `append` or a `replace` with a higher sequence number.
std::optional<MaterializeStatisticsExecutor::Base>
MaterializeStatisticsExecutor::findBase(const SnapshotState & state, const std::vector<Int32> & field_ids) const
{
    const auto & metadata_object = state.metadata_object;
    /// Format version 1 has no sequence numbers to tell the files added after the base.
    if (metadata_object->getValue<Int32>(f_format_version) < 2)
        return {};
    auto current = findSnapshot(metadata_object, state.data_snapshot->snapshot_id);
    if (!current)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No snapshot {} in the metadata it was read from", state.data_snapshot->snapshot_id);
    Int64 min_later_sequence_number = std::numeric_limits<Int64>::max();
    /// Bounded by the number of snapshots: malformed metadata can make the parent chain a cycle.
    for (size_t steps = metadata_object->getArray(f_snapshots)->size(); current && steps > 0; --steps)
    {
        /// The files of a legacy `manifests` list get the sequence number 0.
        if (current->optValue<String>(f_manifest_list, "").empty())
            return {};
        const Int64 snapshot_id = current->getValue<Int64>(f_metadata_snapshot_id);
        /// A snapshot written before an upgrade to format version 2 has the sequence number 0.
        const Int64 sequence_number = current->optValue<Int64>(f_metadata_sequence_number, 0);
        const SnapshotStatisticsNdv statistics(metadata_object, current, components.path_resolver, object_storage, context);
        if (statistics.hasExactSketches(field_ids))
        {
            /// Snapshots kept from before an upgrade to format version 2 share sequence number 0, which the file filter cannot split.
            if (min_later_sequence_number <= sequence_number)
                return {};
            auto sketches = statistics.readExactSketches(field_ids);
            if (sketches.size() != field_ids.size())
                return {};
            return Base{.snapshot_id = snapshot_id, .sequence_number = sequence_number, .sketches = std::move(sketches)};
        }
        /// `delete` and `overwrite` remove rows that the base's sketches count, an unknown operation may.
        const auto summary = current->getObject(f_summary);
        const auto operation = summary ? summary->optValue<String>(f_operation, "") : "";
        if (operation != f_append && operation != f_replace)
            return {};
        min_later_sequence_number = std::min(min_later_sequence_number, sequence_number);
        current = current->has(f_parent_snapshot_id) && !current->isNull(f_parent_snapshot_id)
            ? findSnapshot(metadata_object, current->getValue<Int64>(f_parent_snapshot_id))
            : nullptr;
    }
    return {};
}

std::shared_ptr<IcebergIterator>
MaterializeStatisticsExecutor::createIterator(const SnapshotState & state, std::optional<Int64> added_after_sequence_number) const
{
    /// Not `IcebergMetadata::iterate`: it can return a shared prepared iterator and takes no sequence-number bound.
    return std::make_shared<IcebergIterator>(
        object_storage,
        context,
        /*filter_dag_=*/ nullptr,
        /*callback_=*/ nullptr,
        state.table_state,
        state.data_snapshot,
        components,
        added_after_sequence_number);
}

Pipes MaterializeStatisticsExecutor::createSources(
    const SnapshotState & state, const Names & column_names, const std::shared_ptr<IcebergIterator> & iterator, size_t num_streams) const
{
    const auto configuration = storage.getObjectStorageConfiguration();
    const auto storage_snapshot = std::make_shared<StorageSnapshot>(storage, state.storage_metadata);
    const auto info = configuration->prepareReadingFromFormat(
        object_storage, column_names, storage_snapshot, storage.supportsSubsetOfColumns(context), /*supports_tuple_elements=*/ false,
        context, {});
    auto read_format_settings = format_settings ? *format_settings : getFormatSettings(context);
    configuration->modifyFormatSettings(read_format_settings, *context);

    const auto & settings = context->getSettingsRef();
    auto parser_shared_resources = std::make_shared<FormatParserSharedResources>(settings, num_streams);
    /// As `ReadFromObjectStorageStep`: the column mapper reads the columns by field id.
    auto format_filter_info = std::make_shared<FormatFilterInfo>(
        /*filter_actions_dag_=*/ nullptr,
        context,
        configuration->getColumnMapperForCurrentSchema(state.storage_metadata, context),
        /*row_level_filter_=*/ nullptr,
        /*prewhere_info_=*/ nullptr);
    format_filter_info->current_schema_column_mapper = configuration->getCurrentSchemaColumnMapperForFilters(state.storage_metadata, context);

    Pipes pipes;
    for (size_t i = 0; i < num_streams; ++i)
        pipes.emplace_back(std::make_shared<StorageObjectStorageSource>(
            storage.getStorageID(),
            "MaterializeStatistics",
            object_storage,
            configuration,
            storage_snapshot,
            info,
            read_format_settings,
            context,
            settings[Setting::max_block_size],
            iterator,
            parser_shared_resources,
            format_filter_info,
            /*need_only_count_=*/ false));
    return pipes;
}

/// Reads through the query read pipeline, so deletes, schema evolution and `initial-default` apply as in any read.
VectorWithMemoryTracking<IcebergColumnSketches::Finished> MaterializeStatisticsExecutor::scan(
    const SnapshotState & state, const Names & column_names, std::optional<Int64> added_after_sequence_number) const
{
    const auto iterator = createIterator(state, added_after_sequence_number);
    const size_t num_streams = std::clamp<size_t>(iterator->estimatedKeysCount(), 1, context->getSettingsRef()[Setting::max_threads]);
    QueryPipelineBuilder builder;
    builder.init(Pipe::unitePipes(createSources(state, column_names, iterator, num_streams)));

    /// One `IcebergColumnSketches` per stream, unioned at the end, as the sinks of an `INSERT` do. Declared before the pipeline
    /// that uses them.
    VectorWithMemoryTracking<std::unique_ptr<IcebergColumnSketches>> stream_sketches;
    builder.setSinks(
        [&](const SharedHeader & header, Pipe::StreamType) -> ProcessorPtr
        {
            const auto & sketches = stream_sketches.emplace_back(std::make_unique<IcebergColumnSketches>(*header, state.schema_fields));
            return std::make_shared<ColumnSketchesSink>(header, *sketches);
        });
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(builder));
    pipeline.setNumThreads(num_streams);
    pipeline.setProcessListElement(context->getProcessListElement());
    CompletedPipelineExecutor executor(pipeline);
    executor.execute();
    /// A scan stopped early by `max_execution_time` with `timeout_overflow_mode = 'break'` throws nothing; its sketches
    /// must not be published.
    if (const auto status = pipeline.getProcessListElement(); status && !status->checkTimeLimit())
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "MATERIALIZE STATISTICS: the scan ran out of time before it finished");

    VectorWithMemoryTracking<IcebergColumnSketches::Finished> result;
    for (const auto & sketches : stream_sketches)
    {
        result.push_back(sketches->finish());
        /// `IcebergColumnSketches` logs the error it stopped on.
        if (!result.back())
            throw Exception(ErrorCodes::ABORTED, "MATERIALIZE STATISTICS: cannot sketch the columns, see the server log");
    }
    return result;
}

bool MaterializeStatisticsExecutor::tryCommit(
    const SnapshotState & state, const std::vector<Int32> & field_ids, const SketchByFieldId & sketches, Int64 base_snapshot_id)
{
    const Int64 snapshot_id = state.data_snapshot->snapshot_id;
    const auto & resolver = components.path_resolver;
    auto [last_version, metadata_path, compression_method, base_catalog_metadata_location] = getLatestMetadataFileAndVersionWithCatalog(
        object_storage,
        catalog,
        storage.getStorageID().getTableName(),
        components.table_path,
        data_lake_settings,
        components.metadata_cache,
        context,
        log.get(),
        components.table_uuid,
        components.metadata_compression_method);
    auto metadata_object = deepCopy(getMetadataJSONObject(
        metadata_path, object_storage, components.metadata_cache, context, log, compression_method, components.table_uuid));

    FileNamesGenerator generator(resolver.getTableLocation(), /*use_uuid_in_metadata=*/ catalog != nullptr, compression_method, write_format);
    generator.setVersion(last_version + 1);
    const auto statistics_path = generator.generateStatisticsFileName(snapshot_id);
    bool committed = false;
    bool commit_state_unknown = false;
    SCOPE_EXIT({
        if (committed || commit_state_unknown)
            return;
        try
        {
            object_storage->removeObjectIfExists(StoredObject(resolver.resolve(statistics_path)));
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Best-effort cleanup failed for {}", statistics_path.serialize()));
        }
    });

    try
    {
        const auto snapshot = findSnapshot(metadata_object, snapshot_id);
        if (!snapshot)
            throw Exception(ErrorCodes::ABORTED, "MATERIALIZE STATISTICS: snapshot {} was expired during the run", snapshot_id);
        for (const auto & [field_id, sketch] : sketches)
            if (!hasCurrentType(metadata_object, field_id, state.table_state->schema_id))
                throw Exception(ErrorCodes::ABORTED, "MATERIALIZE STATISTICS: field {} was changed during the run", field_id);
        SnapshotStatisticsNdv(metadata_object, snapshot, resolver, object_storage, context)
            .write(sketches, statistics_path, base_snapshot_id, field_ids);

        const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch());
        metadata_object->set(f_last_updated_ms, now.count());
        auto metadata_info = generator.generateMetadataPathWithInfo();
        appendToMetadataLog(
            metadata_object,
            metadata_info.path.serialize(),
            now.count(),
            context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]);
        /// A lost response is reported as a conflict, so the written metadata may reference the statistics file.
        commit_state_unknown = true;
        committed = writeMetadataFileAndVersionHint(
            resolver,
            metadata_info,
            stringifyJSON(metadata_object, 4),
            generator.generateVersionHint(),
            object_storage,
            context,
            data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint]);
        if (committed && catalog)
        {
            const auto & [namespace_name, table_name] = DataLake::parseTableName(storage.getStorageID().getTableName());
            committed = catalog->updateMetadata(
                namespace_name, table_name, resolver.resolveForCatalog(metadata_info.path), base_catalog_metadata_location, nullptr,
                metadata_object);
            if (!committed)
            {
                removeRejectedMetadataFile(resolver, metadata_info, object_storage);
                /// Safe: the metadata file that referenced the statistics file is removed.
                commit_state_unknown = false;
            }
        }
    }
    catch (const Exception & e)
    {
        /// Keep the statistics file if the catalog may already reference it.
        if (e.code() == ErrorCodes::ICEBERG_COMMIT_STATE_UNKNOWN)
            commit_state_unknown = true;
        throw;
    }
    if (committed)
    {
        components.invalidateMetadataCache();
        if (const auto current_snapshot_id = metadata_object->optValue<Int64>(f_current_snapshot_id, -1); current_snapshot_id != snapshot_id)
            LOG_WARNING(
                log,
                "MATERIALIZE STATISTICS: the statistics belong to snapshot {}, but another commit made {} the current snapshot during "
                "the run. Run the command again to cover it",
                snapshot_id,
                current_snapshot_id);
    }
    return committed;
}

void MaterializeStatisticsExecutor::run()
{
    checkSupported();
    const auto state = fetchSnapshotState();
    const auto columns = resolveColumns(state);
    if (columns.names.empty() || !state.data_snapshot)
    {
        LOG_DEBUG(log, "MATERIALIZE STATISTICS: no snapshot or no column of a supported type, nothing to do");
        return;
    }
    const Int64 snapshot_id = state.data_snapshot->snapshot_id;

    /// The exact-schema id and the type checks name schemas by `current-schema-id` in `schemas`, which legacy v1 metadata may lack.
    if (!state.metadata_object->has(f_schemas) || !state.metadata_object->has(f_current_schema_id))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "MATERIALIZE STATISTICS is not supported for Iceberg v1 metadata without the 'schemas' and 'current-schema-id' fields");
    const auto base = findBase(state, columns.field_ids);
    if (base && base->snapshot_id == snapshot_id)
    {
        LOG_DEBUG(log, "MATERIALIZE STATISTICS: snapshot {} already has exact statistics of {}", snapshot_id, fmt::join(columns.names, ", "));
        return;
    }

    auto all_sketches = scan(state, columns.names, base ? std::optional(base->sequence_number) : std::nullopt);
    if (base)
        all_sketches.push_back(base->sketches);
    const auto sketches = unionSketchesByField(all_sketches);
    chassert(sketches);
    SketchByFieldId exact_sketches;
    for (const auto & [field_id, bytes] : *sketches)
        exact_sketches.emplace(field_id, unionThetaSketches({bytes}));

    for (int attempt = 0; attempt < MAX_TRANSACTION_RETRIES; ++attempt)
    {
        if (!tryCommit(state, columns.field_ids, exact_sketches, base ? base->snapshot_id : -1))
        {
            LOG_DEBUG(log, "MATERIALIZE STATISTICS: commit conflict, retrying");
            continue;
        }
        LOG_DEBUG(
            log,
            "MATERIALIZE STATISTICS of {} for snapshot {}: {} mode{}",
            fmt::join(columns.names, ", "),
            snapshot_id,
            base ? "incremental" : "full",
            base ? fmt::format(" from snapshot {}", base->snapshot_id) : "");
        return;
    }

    throw Exception(ErrorCodes::LIMIT_EXCEEDED, "MATERIALIZE STATISTICS: too many unsuccessful retries");
}

}
}

#endif
