#include <Analyzer/FunctionNode.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <Columns/IColumn_fwd.h>
#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <Core/Range.h>
#include <Core/Settings.h>
#include <Core/TypeId.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <Databases/DataLake/Common.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeRefreshCursorStore.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Formats/FormatFactory.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/DateTimeTransforms.h>
#include <Functions/FunctionDateOrDateTimeToSomething.h>
#include <Functions/FunctionFactory.h>
#include <Functions/identity.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/sortBlock.h>
#include <Processors/Formats/Impl/AvroRowInputFormat.h>
#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#include <Processors/Transforms/SortingTransform.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/AvroSchema.h>
#include <Processors/Formats/Impl/ORC/Writer.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestMerge.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestsByPartition.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/Utils.h>
#include <base/Decimal.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>
#include <base/sleep.h>
#include <base/types.h>
#include <boost/algorithm/string/case_conv.hpp>
#include <sys/stat.h>
#include <Poco/Dynamic/Var.h>
#include <Poco/JSON/Array.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/PODArray_fwd.h>
#include <Common/isValidUTF8.h>
#include <Common/quoteString.h>
#include <Common/randomSeed.h>
#include <Common/thread_local_rng.h>
#include <cmath>
#include <cstdint>
#include <memory>
#include <optional>
#include <random>
#include <sstream>

#if USE_AVRO

#include <Compiler.hh>
#include <DataFile.hh>
#include <Encoder.hh>
#include <Generic.hh>
#include <GenericDatum.hh>
#include <Schema.hh>
#include <Specific.hh>
#include <Stream.hh>
#include <Types.hh>
#include <ValidSchema.hh>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Poco/String.h>

namespace DB
{

using namespace Iceberg;

namespace Setting
{
    extern const SettingsUInt64 output_format_compression_level;
    extern const SettingsUInt64 output_format_compression_zstd_window_log;
    extern const SettingsBool write_full_path_in_iceberg_metadata;
    extern const SettingsUInt64 iceberg_insert_max_rows_in_data_file;
    extern const SettingsBool iceberg_insert_single_manifest_for_all_partitions;
    extern const SettingsUInt64 iceberg_insert_max_bytes_in_data_file;
    extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
    extern const SettingsUInt64 iceberg_insert_max_data_files_in_upload;
    extern const SettingsUInt64 iceberg_insert_max_sort_buffer_bytes;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 iceberg_insert_commit_retry_initial_backoff_ms;
    extern const SettingsUInt64 iceberg_insert_commit_retry_max_backoff_ms;
}

namespace DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsString iceberg_metadata_file_path;
    extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int DATALAKE_DATABASE_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
    extern const int INCORRECT_DATA;
    extern const int QUERY_WAS_CANCELLED;
}

namespace FailPoints
{
    extern const char iceberg_writes_cleanup[];
    extern const char iceberg_writes_pause_before_commit[];
    extern const char iceberg_writes_lose_metadata_commit_response[];
    extern const char iceberg_writes_lose_metadata_commit_request[];
}

static constexpr auto MAX_TRANSACTION_RETRIES = 100;

// NOLINTBEGIN(clang-analyzer-core.uninitialized.UndefReturn)
// Clang analyzer wrongly thinks the avro GenericDatum value can be uninitialized.

String removeEscapedSlashes(const String & json_str)
{
    size_t pos = json_str.find("\\/");
    if (pos == String::npos)
        return json_str;

    String result;
    result.reserve(json_str.size());

    size_t start = 0;
    while (pos != String::npos)
    {
        result.append(json_str, start, pos - start);
        result.push_back('/');

        start = pos + 2;
        pos = json_str.find("\\/", start);
    }
    result.append(json_str, start, String::npos);

    return result;
}

String stringifyJSON(const Poco::Dynamic::Var & json, unsigned indent)
{
    std::ostringstream oss; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    Poco::JSON::Stringifier::stringify(json, oss, indent);
    return removeEscapedSlashes(oss.str());
}



/// The schema with id `schema_id` among the schemas of `metadata`; null if there is none.
static Poco::JSON::Object::Ptr getSchemaById(const Poco::JSON::Object::Ptr & metadata, Int64 schema_id)
{
    auto schemas = metadata->getArray(Iceberg::f_schemas);
    for (size_t i = 0; i < schemas->size(); ++i)
    {
        auto schema = schemas->getObject(static_cast<UInt32>(i));
        if (schema->getValue<Int64>(Iceberg::f_schema_id) == schema_id)
            return schema;
    }
    return nullptr;
}

/// Throws if the column `path` of type `type`, or one of its nested fields, denotes another field in `current_field_ids` than in
/// `planned_field_ids`, as a name does after a column is renamed and another one is added under its name. A name absent from the
/// current schema is left to `validateIcebergFieldIds`, which rejects it when the data file is written. The paths are the ones
/// `validateIcebergFieldIds` checks.
static void checkFieldIdsKept(
    const DataTypePtr & type, const String & path, const ColumnNameToFieldId & planned_field_ids, const ColumnNameToFieldId & current_field_ids)
{
    switch (type->getTypeId())
    {
        case TypeIndex::Nullable:
            checkFieldIdsKept(assert_cast<const DataTypeNullable &>(*type).getNestedType(), path, planned_field_ids, current_field_ids);
            return;
        case TypeIndex::LowCardinality:
            checkFieldIdsKept(assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType(), path, planned_field_ids, current_field_ids);
            return;
        default:
            break;
    }

    const auto current = current_field_ids.find(path);
    if (current == current_field_ids.end())
        return;
    const auto planned = planned_field_ids.find(path);
    if (planned == planned_field_ids.end() || planned->second != current->second)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Metadata changed during write operation, try again: column '{}' of the insert denotes another field of the table "
            "than when the insert was planned",
            path);

    switch (type->getTypeId())
    {
        case TypeIndex::Tuple:
        {
            const auto & tuple = assert_cast<const DataTypeTuple &>(*type);
            for (size_t i = 0; i < tuple.getElements().size(); ++i)
                checkFieldIdsKept(tuple.getElement(i), path + "." + tuple.getNameByPosition(i + 1), planned_field_ids, current_field_ids);
            break;
        }
        case TypeIndex::Array:
            checkFieldIdsKept(assert_cast<const DataTypeArray &>(*type).getNestedType(), path + ".element", planned_field_ids, current_field_ids);
            break;
        case TypeIndex::Map:
        {
            const auto & map = assert_cast<const DataTypeMap &>(*type);
            checkFieldIdsKept(map.getKeyType(), path + ".key", planned_field_ids, current_field_ids);
            checkFieldIdsKept(map.getValueType(), path + ".value", planned_field_ids, current_field_ids);
            break;
        }
        default:
            break;
    }
}

Poco::JSON::Object::Ptr getCurrentSchema(const Poco::JSON::Object::Ptr & metadata)
{
    Int32 current_schema_id = metadata->getValue<Int32>(Iceberg::f_current_schema_id);
    auto schemas = metadata->getArray(Iceberg::f_schemas);
    for (size_t i = 0; i < schemas->size(); ++i)
    {
        auto schema = schemas->getObject(static_cast<UInt32>(i));
        if (schema->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
            return schema;
    }
    throw Exception(
        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
        "Not found schema with current-schema-id {} in the schemas list",
        current_schema_id);
}






/// Adds the entries of the data files that `writer` has written into the partition `partition_value`.
static void addInsertedFileEntries(
    Iceberg::Manifest & manifest, const Row & partition_value, const MultipleFileWriter & writer, std::optional<Int32> sort_order_id)
{
    const auto & files = writer.getDataFiles();
    const auto & row_counts = writer.getDataFileRowCounts();
    const auto & byte_counts = writer.getDataFileByteCounts();
    const auto & statistics = writer.getPerFileStatistics();
    if (row_counts.size() != files.size() || byte_counts.size() != files.size() || statistics.size() != files.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Iceberg writer reports {} data files but {} row counts, {} byte counts and {} statistics",
            files.size(),
            row_counts.size(),
            byte_counts.size(),
            statistics.size());

    for (size_t i = 0; i < files.size(); ++i)
        manifest.addEntry(Iceberg::ManifestEntry{
            .path = files[i],
            .record_count = row_counts[i],
            .file_size_in_bytes = byte_counts[i],
            .partition_value = partition_value,
            .sort_order_id = sort_order_id,
            .statistics = statistics[i].get()});
}

/// Drops the key columns `sortBlockByKeyDescription` appended after the first `num_columns`.
static Columns withoutSortColumns(Columns columns, size_t num_columns)
{
    columns.resize(num_columns);
    return columns;
}

/// ClickHouse orders floats and UUIDs differently from Iceberg, truncates `binary` by characters, not bytes, and
/// truncates `int` in 64 bits, where Iceberg wraps around in 32.
static bool isOrderedAsInIceberg(const String & transform, const String & type)
{
    if (transform == "icebergBucket" || transform == "icebergYear" || transform == "icebergMonth" || transform == "icebergDay"
        || transform == "icebergHour")
        return true;
    if (transform != "identity" && transform != "icebergTruncate")
        return false;
    if (type == Iceberg::f_binary || type == Iceberg::f_int)
        return transform == "identity";
    return type == Iceberg::f_boolean || type == Iceberg::f_long || type == Iceberg::f_bigint
        || type == Iceberg::f_date || type == Iceberg::f_time || type.starts_with("timestamp") || type == Iceberg::f_string
        || type.starts_with("decimal(") || type.starts_with("fixed[");
}

static bool canTagSortOrder(const Poco::JSON::Object::Ptr & metadata, const Poco::JSON::Object::Ptr & schema)
{
    const auto types = IcebergSchemaProcessor::collectIcebergPrimitiveTypesById(schema->getArray(Iceberg::f_fields));
    auto sort_fields = Iceberg::getDefaultSortOrderFields(metadata);
    for (UInt32 i = 0; i < sort_fields->size(); ++i)
    {
        auto field = sort_fields->getObject(i);
        auto transform = Iceberg::parseTransformAndArgument(field->getValue<String>(Iceberg::f_transform));
        auto type = types.find(field->getValue<Int64>(Iceberg::f_source_id));
        if (!transform || type == types.end() || !isOrderedAsInIceberg(transform->transform_name, type->second))
            return false;
    }
    return true;
}

IcebergStorageSink::IcebergStorageSink(
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr configuration_,
    const std::optional<FormatSettings> & format_settings_,
    SharedHeader sample_block_,
    ContextPtr context_,
    std::shared_ptr<DataLake::ICatalog> catalog_,
    const Iceberg::PersistentTableComponents & persistent_table_components_,
    const StorageID & table_id_,
    std::optional<Int32> planned_schema_id_)
    : SinkToStorage(sample_block_)
    , sample_block(sample_block_)
    , data_file_uploads(object_storage_->supportParallelWrite()
        ? context_->getSettingsRef()[Setting::iceberg_insert_max_data_files_in_upload] : 0)
    , object_storage(object_storage_)
    , planned_schema_id(planned_schema_id_)
    , context(context_)
    , format_settings(format_settings_)
    , catalog(catalog_)
    , table_id(table_id_)
    , persistent_table_components(persistent_table_components_)
    , data_lake_settings(configuration_->getDataLakeSettings())
    , write_format(configuration_->format)
{
}

void IcebergStorageSink::readLatestMetadata()
{
    /// The first read, on the first chunk, sets up how the data files are written. A later one, after a commit lost
    /// to a concurrent commit, makes the newly committed metadata the base of the next attempt.
    const bool is_retry = !metadata.isNull();

    /// Resolve the latest version, not through the pointer: a pointer can name a version behind the newest committed
    /// one, and with no pointer a mixed-scheme listing must fail closed rather than let a commit build on a file the
    /// table never committed. The same holds for a table created with `iceberg_metadata_file_path` (e.g. for time-travel
    /// reads): a commit advances past the newest committed version, not past the specified one, otherwise the retries
    /// would keep regenerating the same target version and fail.
    auto [last_version, metadata_path, compression_method, catalog_metadata_location] = getLatestMetadataFileAndVersionWithCatalog(
        object_storage,
        catalog,
        table_id.getTableName(),
        persistent_table_components.table_path,
        *data_lake_settings,
        persistent_table_components.metadata_cache,
        context,
        log.get(),
        persistent_table_components.table_uuid,
        persistent_table_components.metadata_compression_method,
        /* ignore_metadata_pointer_overrides */ true);
    base_catalog_metadata_location = std::move(catalog_metadata_location);

    if (is_retry)
        LOG_DEBUG(log, "Rereading metadata file {} with version {}", metadata_path, last_version);

    metadata = deepCopy(getMetadataJSONObject(
        metadata_path,
        object_storage,
        persistent_table_components.metadata_cache,
        context,
        log,
        compression_method,
        persistent_table_components.table_uuid));
    metadata_compression_method = compression_method;

    if (!is_retry)
        filename_generator = FileNamesGenerator(
            persistent_table_components.path_resolver.getTableLocation(),
            /* use_uuid_in_metadata */ catalog != nullptr, metadata_compression_method, write_format);
    filename_generator.setBaseMetadataFile(last_version, metadata_path);

    /// A change of the schema between the attempts conflicts with this insert.
    const auto schema_id = metadata->getValue<Int64>(Iceberg::f_current_schema_id);
    if (is_retry)
    {
        if (schema_id != current_schema_id)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Metadata changed during write operation, try again");
        /// The schema, the partition spec and the sort order stay as on the first read. The data files and the manifests are already written with them.
        return;
    }
    current_schema_id = schema_id;
    current_schema = getCurrentSchema(metadata);

    /// The data files are written with the current schema, which the committed snapshot records: a reader takes
    /// the names of the columns in a file from the schema of its snapshot. The columns of the insert were matched
    /// by name in the schema it was planned with, so each name must still denote the same field. Otherwise the data
    /// of a column renamed while another one was added under its name would be written to the new field.
    if (planned_schema_id && *planned_schema_id != current_schema_id)
    {
        const auto planned_schema = getSchemaById(metadata, *planned_schema_id);
        if (!planned_schema)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Metadata changed during write operation, try again: the table metadata has no schema with id {} any more, "
                "which the insert was planned with",
                *planned_schema_id);

        const auto planned_mapper = Iceberg::createColumnMapperFromFields(planned_schema->getArray(Iceberg::f_fields));
        const auto current_mapper = Iceberg::createColumnMapperFromFields(current_schema->getArray(Iceberg::f_fields));
        for (const auto & column : *sample_block)
            checkFieldIdsKept(
                column.type, column.name, planned_mapper->getStorageColumnEncoding(), current_mapper->getStorageColumnEncoding());
    }

    if (metadata->has(Iceberg::f_properties))
    {
        auto properties = metadata->getObject(Iceberg::f_properties);
        if (properties && properties->has("write.data.path"))
            filename_generator.setDataLocation(properties->getValue<String>("write.data.path"));
    }

    partition_spec_id = metadata->getValue<Int64>(Iceberg::f_default_spec_id);
    auto partitions_specs = metadata->getArray(Iceberg::f_partition_specs);

    sort_description = Iceberg::getSortingKeyDescriptionFromMetadata(metadata, sample_block->getNamesAndTypesList(), context, &sort_order_description);
    /// Files sorted by a key ClickHouse orders differently from Iceberg are sorted but not tagged.
    if (!sort_description.column_names.empty() && canTagSortOrder(metadata, current_schema))
        data_file_sort_order_id = metadata->getValue<Int32>(Iceberg::f_default_sort_order_id);

    Block extended_block_for_sorting = *sample_block;
    if (!sort_description.column_names.empty())
        sortBlockByKeyDescription(extended_block_for_sorting, sort_description, sort_order_description, context);
    header_with_sort_columns = std::make_shared<const Block>(std::move(extended_block_for_sorting));

    for (size_t i = 0; i < partitions_specs->size(); ++i)
    {
        auto current_partition_spec = partitions_specs->getObject(static_cast<UInt32>(i));
        if (current_partition_spec->getValue<Int64>(Iceberg::f_spec_id) == partition_spec_id)
        {
            partititon_spec = current_partition_spec;
            if (current_partition_spec->getArray(Iceberg::f_fields)->size() > 0)
                partitioner = ChunkPartitioner(current_partition_spec->getArray(Iceberg::f_fields), current_schema->getArray(Iceberg::f_fields), context, header_with_sort_columns);
            break;
        }
    }

    if (shouldWriteIcebergTableStatisticsNdv(context, catalog))
        column_sketches.emplace(*sample_block, current_schema->getArray(Iceberg::f_fields));
}

IcebergStorageSink::~IcebergStorageSink()
{
    cancelBuffers();
    /// Covers every way an insert can stop without committing, including cancellation, which skips `onException`.
    if (!committed && !commit_outcome_unknown)
        removeDataFilesAndManifests();
}

void IcebergStorageSink::consume(Chunk & chunk)
{
    /// A parallel insert creates `max_insert_threads` sinks and many of them receive no data. Such a sink
    /// commits nothing, so it does not read the latest metadata either, which lists the metadata directory.
    if (isCancelled() || !chunk.hasRows())
        return;

    if (!metadata)
        readLatestMetadata();

    total_rows += chunk.getNumRows();
    if (column_sketches)
        column_sketches->update(chunk.getColumns());

    /// The partitions and the bounds must describe the stored values.
    if (Poco::toUpper(write_format) == "ORC")
        ORC::replaceTimestampsStoredAsEpoch(chunk);

    size_t start_columns_size = chunk.getNumColumns();
    if (!sort_description.column_names.empty())
    {
        ColumnsWithTypeAndName columns;
        for (size_t i = 0; i < chunk.getNumColumns(); ++i)
        {
            columns.push_back(ColumnWithTypeAndName(chunk.getColumns()[i], sample_block->getDataTypes()[i], sample_block->getNames()[i]));
        }
        auto block = Block(columns);
        sortBlockByKeyDescription(block, sort_description, sort_order_description, context);

        auto new_chunk = Chunk(block.getColumns(), block.rows());
        new_chunk.setChunkInfos(chunk.getChunkInfos());
        chunk = std::move(new_chunk);
    }

    std::vector<std::pair<ChunkPartitioner::PartitionKey, Chunk>> partition_result;
    if (partitioner)
        partition_result = partitioner->partitionChunk(chunk);
    else
        partition_result.push_back({{}, chunk.clone()});

    const UInt64 max_rows_in_data_file = context->getSettingsRef()[Setting::iceberg_insert_max_rows_in_data_file];
    const UInt64 max_sort_buffer_bytes = context->getSettingsRef()[Setting::iceberg_insert_max_sort_buffer_bytes];
    for (auto & [partition_key, part_chunk] : partition_result)
    {
        if (!sort_order_description.empty())
        {
            if (!part_chunk.hasRows())
                continue;
            auto & pending_file = sorted_pending_file_per_partition_key[partition_key];
            /// Uncompressed, sort-key columns included: bounds memory only.
            const size_t chunk_bytes = part_chunk.bytes();
            if (pending_file.rows && pending_file.rows + part_chunk.getNumRows() > max_rows_in_data_file)
                writePendingFile(partition_key, pending_file);
            /// Over the cap: write the largest pending file of any partition, which frees the most memory per file.
            while (max_sort_buffer_bytes && pending_bytes && pending_bytes + chunk_bytes > max_sort_buffer_bytes)
            {
                auto largest = std::max_element(
                    sorted_pending_file_per_partition_key.begin(), sorted_pending_file_per_partition_key.end(),
                    [](const auto & lhs, const auto & rhs) { return lhs.second.bytes < rhs.second.bytes; });
                writePendingFile(largest->first, largest->second);
            }
            pending_file.rows += part_chunk.getNumRows();
            pending_file.bytes += chunk_bytes;
            pending_bytes += chunk_bytes;
            pending_file.sorted_chunks.push_back(std::move(part_chunk));
            continue;
        }

        getWriter(partition_key).consume(part_chunk);
    }

    auto new_chunk = Chunk(withoutSortColumns(chunk.getColumns(), start_columns_size), chunk.getNumRows());
    new_chunk.setChunkInfos(chunk.getChunkInfos());
    chunk = std::move(new_chunk);
}

MultipleFileWriter & IcebergStorageSink::getWriter(const ChunkPartitioner::PartitionKey & partition_key)
{
    auto it = writer_per_partition_key.find(partition_key);
    if (it != writer_per_partition_key.end())
        return it->second;

    auto writer = MultipleFileWriter(
        context->getSettingsRef()[Setting::iceberg_insert_max_rows_in_data_file],
        context->getSettingsRef()[Setting::iceberg_insert_max_bytes_in_data_file],
        current_schema->getArray(Iceberg::f_fields),
        filename_generator,
        data_file_uploads,
        persistent_table_components.path_resolver,
        object_storage,
        context,
        format_settings,
        write_format,
        sample_block);
    return writer_per_partition_key.emplace(partition_key, std::move(writer)).first->second;
}

void IcebergStorageSink::writePendingFile(const ChunkPartitioner::PartitionKey & partition_key, SortedPendingFile & pending_file)
{
    /// A pending file becomes one data file; only the byte limit splits it, into sorted pieces.
    auto & writer = getWriter(partition_key);
    writer.startNewFile();
    auto write = [&](Chunk sorted)
    {
        const size_t num_rows = sorted.getNumRows();
        writer.consume(Chunk(withoutSortColumns(sorted.detachColumns(), sample_block->columns()), num_rows));
    };
    /// A single chunk is already sorted; merging would re-split it at `max_block_size` and the writer would cut the pieces at the row limit.
    if (pending_file.sorted_chunks.size() == 1)
        write(std::move(pending_file.sorted_chunks.front()));
    else
    {
        MergeSorter merger(
            header_with_sort_columns, std::move(pending_file.sorted_chunks), sort_order_description, context->getSettingsRef()[Setting::max_block_size], /*limit_=*/0);
        while (Chunk merged = merger.read())
            write(std::move(merged));
    }
    pending_bytes -= pending_file.bytes;
    pending_file = {};
}

void IcebergStorageSink::onFinish()
{
    if (isCancelled())
    {
        cancelBuffers();
        return;
    }

    for (auto & [partition_key, pending_file] : sorted_pending_file_per_partition_key)
        if (pending_file.rows)
            writePendingFile(partition_key, pending_file);
    finalizeBuffers();
    releaseBuffers();
}

void IcebergStorageSink::onException(std::exception_ptr /* exception */)
{
    cancelBuffers();
}

void IcebergStorageSink::finalizeBuffers()
{
    for (auto & [partition_key, writer] : writer_per_partition_key)
    {
        writer.finalize();
        total_chunks_size += writer.getResultBytes();
    }

    data_file_uploads.finalize();

    if (writer_per_partition_key.empty())
        return;

    snapshot_id = MetadataGenerator(metadata, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]).generateSnapshotId();

    const auto & settings = context->getSettingsRef();
    const UInt64 max_backoff_ms = settings[Setting::iceberg_insert_commit_retry_max_backoff_ms];
    UInt64 backoff_ms = std::min<UInt64>(settings[Setting::iceberg_insert_commit_retry_initial_backoff_ms], max_backoff_ms);

    for (size_t attempt = 0; attempt < MAX_TRANSACTION_RETRIES; ++attempt)
    {
        if (attempt > 0)
        {
            /// The writers that lost the same race would otherwise look up the new base and commit at the same moment
            /// again, and only one of them would win again. The delay is taken before the lookup, so that the base
            /// the next attempt commits on is as recent as possible.
            UInt64 delay_ms = 0;
            if (backoff_ms > 0)
            {
                delay_ms = std::uniform_int_distribution<UInt64>(0, backoff_ms)(thread_local_rng);
                backoff_ms = backoff_ms > max_backoff_ms / 2 ? max_backoff_ms : backoff_ms * 2;
            }
            waitBeforeCommitRetry(delay_ms);

            readLatestMetadata();
        }

        if (initializeMetadata())
        {
            return;
        }
    }

    /// The last conflict kept the files for a retry that will not happen.
    removeDataFilesAndManifests();
    throw Exception(ErrorCodes::DATALAKE_DATABASE_ERROR, "Write into iceberg was not successful");
}

void IcebergStorageSink::waitBeforeCommitRetry(UInt64 delay_ms)
{
    /// The delay is waited in slices, so that `KILL QUERY` and `max_execution_time` interrupt a long one.
    static constexpr UInt64 max_slice_ms = 100;
    auto process_list_element = context->getProcessListElement();
    while (true)
    {
        if (isCancelled())
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Insert into Iceberg was cancelled while waiting to retry the commit");
        if (process_list_element)
            process_list_element->checkTimeLimit();

        if (delay_ms == 0)
            return;

        const UInt64 slice_ms = std::min(delay_ms, max_slice_ms);
        sleepForMilliseconds(slice_ms);
        delay_ms -= slice_ms;
    }
}

void IcebergStorageSink::releaseBuffers()
{
    for (auto & [_, writer] : writer_per_partition_key)
    {
        writer.release();
    }
}

void IcebergStorageSink::cancelBuffers()
{
    for (auto & [_, writer] : writer_per_partition_key)
    {
        writer.cancel();
    }
    data_file_uploads.cancel();
}

void IcebergStorageSink::removeDataFilesAndManifests()
{
    for (const auto & [_, writer] : writer_per_partition_key)
    {
        try
        {
            writer.clearAllDataFiles();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Best-effort cleanup of data files failed");
        }
    }

    for (const auto & manifest_filename_in_storage : manifest_entries_in_storage)
    {
        try
        {
            object_storage->removeObjectIfExists(StoredObject(manifest_filename_in_storage));
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Best-effort cleanup failed for {}", manifest_filename_in_storage));
        }
    }

    if (statistics_file_path)
    {
        try
        {
            object_storage->removeObjectIfExists(StoredObject(*statistics_file_path));
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Best-effort cleanup failed for {}", *statistics_file_path));
        }
    }
}

Iceberg::Manifest & IcebergStorageSink::createManifest()
{
    return written_manifests.emplace_back(
        filename_generator.generateManifestEntryName(),
        Iceberg::FileContentType::DATA,
        Iceberg::ManifestPartitioning{
            .spec_id = partition_spec_id,
            .spec = partititon_spec,
            .columns = partitioner ? partitioner->getColumns() : std::vector<String>{},
            .types = partitioner ? partitioner->getResultTypes() : DataTypes{}},
        write_format,
        sample_block,
        /*with_partition_summary=*/ partitioner.has_value());
}

void IcebergStorageSink::writeManifest(Iceberg::Manifest & manifest, const Poco::JSON::Object::Ptr & snapshot)
{
    const auto & resolver = persistent_table_components.path_resolver;
    manifest_entries_in_storage.push_back(resolver.resolve(manifest.getPath()));
    manifest.writeToObjectStorage(object_storage, resolver, metadata, snapshot, context->getWriteSettings());
}

void IcebergStorageSink::removeManifests()
{
    for (const auto & manifest : written_manifests)
    {
        const auto storage_path = persistent_table_components.path_resolver.resolve(manifest.getPath());
        try
        {
            object_storage->removeObjectIfExists(StoredObject(storage_path));
            std::erase(manifest_entries_in_storage, storage_path);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Best-effort cleanup failed for {}", storage_path));
        }
    }
    written_manifests.clear();
    replaced_parent_manifests.clear();
    manifests_depend_on_parent = false;
}

bool IcebergStorageSink::initializeMetadata()
{
    const auto & resolver = persistent_table_components.path_resolver;
    auto metadata_info = filename_generator.generateMetadataPathWithInfo();
    auto hint_path = filename_generator.generateVersionHint();

    Int64 parent_snapshot = -1;
    if (metadata->has(Iceberg::f_current_snapshot_id) && !metadata->isNull(Iceberg::f_current_snapshot_id))
        parent_snapshot = metadata->getValue<Int64>(Iceberg::f_current_snapshot_id);

    Int64 total_data_files = 0;
    for (const auto & [_, writer] : writer_per_partition_key)
        total_data_files += static_cast<Int64>(writer.getDataFiles().size());

    /// Incremental refreshable-MV write: the streaming source filled the cursor on the query context;
    /// embed it (as stored) so it commits atomically with these data files. Absent for plain inserts.
    std::optional<String> refresh_cursor;
    if (auto streaming_cursor = context->getStreamingCursor())
        refresh_cursor = refreshCursorToStorage(streaming_cursor->tree);

    auto [new_snapshot, manifest_list_path] = MetadataGenerator(metadata, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]).generateNextMetadata(
        filename_generator,
        metadata_info.path,
        parent_snapshot,
        total_data_files,
        total_rows,
        total_chunks_size,
        /* num_partitions */ static_cast<Int64>(writer_per_partition_key.size()),
        /* added_delete_files */ 0,
        /* num_deleted_rows */ 0,
        snapshot_id,
        /* user_defined_timestamp */ std::nullopt,
        MetadataGenerator::SnapshotOperation::Append,
        refresh_cursor);
    auto storage_manifest_list_name = resolver.resolve(manifest_list_path);

    auto prepareRetryAfterMetadataConflict = [&]
    {
        auto best_effort_remove = [&](const String & path)
        {
            try
            {
                object_storage->removeObjectIfExists(StoredObject(path));
                std::erase(manifest_entries_in_storage, path);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Best-effort cleanup failed for {}", path));
            }
        };

        /// A commit conflict keeps the data files and manifests for the next attempt, but removes its manifest list and statistics,
        /// and the manifests too if they were merged with the manifests of the parent snapshot.
        /// The caller reads the latest metadata with `readLatestMetadata` before the next attempt.
        best_effort_remove(storage_manifest_list_name);
        if (statistics_file_path)
            best_effort_remove(*statistics_file_path);
        if (manifests_depend_on_parent)
            removeManifests();
    };

    try
    {
        /// On a retry the manifests are reused and only the manifest list is written, unless they were merged with the
        /// manifests of the parent snapshot.
        if (written_manifests.empty())
        {
            const auto merge_settings = Iceberg::getManifestMergeSettings(metadata, context->getSettingsRef());
            manifests_depend_on_parent = merge_settings.has_value();
            ManifestFileCacheKeys parent_manifests;
            if (merge_settings && parent_snapshot != -1)
            {
                std::optional<IcebergPathFromMetadata> parent_manifest_list;
                auto snapshots = metadata->getArray(Iceberg::f_snapshots);
                for (size_t i = 0; i < snapshots->size(); ++i)
                {
                    auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
                    if (snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == parent_snapshot)
                        parent_manifest_list = IcebergPathFromMetadata::deserialize(snapshot->getValue<String>(Iceberg::f_manifest_list));
                }
                if (!parent_manifest_list)
                    throw Exception(
                        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Iceberg metadata has no snapshot with the current snapshot id {}", parent_snapshot);
                parent_manifests = getManifestList(object_storage, persistent_table_components, context, *parent_manifest_list, log);
            }
            const Iceberg::ManifestsByPartition parent_manifests_by_partition(
                parent_manifests, static_cast<Int32>(partition_spec_id), partitioner ? partitioner->getResultTypes() : DataTypes{});

            /// Either one manifest for every partition the insert touched, or one manifest per partition.
            if (context->getSettingsRef()[Setting::iceberg_insert_single_manifest_for_all_partitions])
            {
                auto & manifest = createManifest();
                for (const auto & [partition_key, writer] : writer_per_partition_key)
                    addInsertedFileEntries(manifest, partition_key, writer, data_file_sort_order_id);
                writeManifest(manifest, new_snapshot);
            }
            else
            {
                for (const auto & [partition_key, writer] : writer_per_partition_key)
                {
                    auto & manifest = createManifest();
                    addInsertedFileEntries(manifest, partition_key, writer, data_file_sort_order_id);
                    if (merge_settings)
                    {
                        auto merged = Iceberg::selectManifestsToMerge(
                            *merge_settings,
                            parent_manifests_by_partition.get(partition_key),
                            partition_key,
                            static_cast<Int32>(current_schema_id),
                            write_format,
                            persistent_table_components,
                            object_storage,
                            context);
                        replaced_parent_manifests.insert(
                            replaced_parent_manifests.end(), merged.manifest_paths.begin(), merged.manifest_paths.end());
                        for (auto & entry : merged.entries)
                            manifest.addEntry(std::move(entry));
                    }
                    writeManifest(manifest, new_snapshot);
                }
            }
        }
        {
            /// Each manifest keeps its partition spec, because after a conflict the default spec may differ from the one the
            /// manifests were written with.
            Iceberg::Snapshot snapshot(metadata, new_snapshot, manifest_list_path);
            for (const auto & manifest : written_manifests)
                snapshot.addManifest(manifest);
            snapshot.carryOverParentManifests();
            snapshot.replaceParentManifests(replaced_parent_manifests);
            manifest_entries_in_storage.push_back(storage_manifest_list_name);
            snapshot.writeManifestListToObjectStorage(object_storage, resolver, context);
        }

        if (column_sketches)
            statistics_file_path = writeIcebergTableStatisticsNdv(
                &*column_sketches, /*union_with_parent=*/ true, metadata, new_snapshot, filename_generator, resolver, object_storage,
                context);

        {
            fiu_do_on(FailPoints::iceberg_writes_cleanup,
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failpoint for cleanup enabled");
            });
            FailPointInjection::pauseFailPoint(FailPoints::iceberg_writes_pause_before_commit);

            const auto read_latest_metadata = [&]
            {
                const auto latest = getLatestMetadataFileAndVersionWithCatalog(
                    object_storage,
                    catalog,
                    table_id.getTableName(),
                    persistent_table_components.table_path,
                    *data_lake_settings,
                    persistent_table_components.metadata_cache,
                    context,
                    log.get(),
                    persistent_table_components.table_uuid,
                    persistent_table_components.metadata_compression_method,
                    /* ignore_metadata_pointer_overrides */ true);
                return getMetadataJSONObject(latest.path, object_storage, nullptr, context, log, latest.compression_method, std::nullopt);
            };

            if (!commitMetadataFile(
                    resolver,
                    metadata_info,
                    hint_path,
                    metadata,
                    new_snapshot,
                    base_catalog_metadata_location,
                    catalog,
                    table_id,
                    /* create_version_hint */ (*data_lake_settings)[DataLakeStorageSetting::iceberg_use_version_hint],
                    read_latest_metadata,
                    {.lose_request = FailPoints::iceberg_writes_lose_metadata_commit_request,
                     .lose_response = FailPoints::iceberg_writes_lose_metadata_commit_response},
                    "insert",
                    commit_outcome_unknown,
                    object_storage,
                    context,
                    log))
            {
                prepareRetryAfterMetadataConflict();
                return false;
            }
            committed = true;
        }

        /// Invalidate the cache so the next reader gets the latest version, which a concurrent catalog update may have changed.
        persistent_table_components.invalidateMetadataCache();
    }
    catch (...)
    {
        /// The snapshot that references the files is published, or may be.
        if (!committed && !commit_outcome_unknown)
            removeDataFilesAndManifests();
        throw;
    }
    return true;
}

}

// NOLINTEND(clang-analyzer-core.uninitialized.UndefReturn)
#endif
