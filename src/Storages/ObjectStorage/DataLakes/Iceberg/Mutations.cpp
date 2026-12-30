#include <Formats/ColumnNameMaps.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DataLake/Common.h>
#include <Databases/DataLake/ICatalog.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Formats/FormatFactory.h>
#include <IO/CompressionMethod.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTAlterQuery.h>
#include <Planner/Utils.h>
#include <Processors/Chunk.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/AlterCommands.h>
#include <Storages/MutationCommands.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/DeletionVectorWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDataObjectInfo.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStatisticsNdv.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PartitionSpecResolver.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Mutations.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteTransform.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Storages/VirtualColumnUtils.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <base/scope_guard.h>
#include <deque>
#include <limits>
#include <map>
#include <unordered_set>

#include <roaring/roaring64map.hh>

namespace DB::Setting
{
extern const SettingsNonZeroUInt64 max_block_size;
}

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int LOGICAL_ERROR;
extern const int LIMIT_EXCEEDED;
extern const int ICEBERG_SPECIFICATION_VIOLATION;
extern const int NOT_IMPLEMENTED;
extern const int ICEBERG_COMMIT_STATE_UNKNOWN;
}

namespace DB::Setting
{
extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
}

namespace DB::DataLakeStorageSetting
{
extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
extern const DataLakeStorageSettingsString iceberg_metadata_file_path;
}

namespace DB::FailPoints
{
extern const char iceberg_writes_cleanup[];
extern const char iceberg_mutation_lose_metadata_commit_request[];
extern const char iceberg_mutation_lose_metadata_commit_response[];
}

namespace DB::Iceberg
{

#if USE_AVRO

static constexpr const char * block_datafile_path = "_iceberg_metadata_file_path";
static constexpr const char * block_row_number = "_row_number";
static constexpr auto MAX_TRANSACTION_RETRIES = 100;

struct DeleteFileWriteResult
{
    /// Metadata path (e.g. "wasb://container@account/table/data/uuid-deletes.parquet")
    Iceberg::IcebergPathFromMetadata path;
    Int64 total_rows{};
    Int64 total_bytes{};
};

using DataFileWriteResultByPartitionKey = std::unordered_map<ChunkPartitioner::PartitionKey, DeleteFileWriteResult, ChunkPartitioner::PartitionKeyHasher>;
using DataFileStatisticsByPartitionKey = std::unordered_map<ChunkPartitioner::PartitionKey, DataFileStatistics, ChunkPartitioner::PartitionKeyHasher>;

/// `statistics[i]` are the statistics of `files[i]`.
struct PartitionFiles
{
    std::vector<DeleteFileWriteResult> files;
    std::vector<DataFileStatistics> statistics;
};

struct DataFileWriteResultWithStats
{
    std::unordered_map<ChunkPartitioner::PartitionKey, PartitionFiles, ChunkPartitioner::PartitionKeyHasher> files_by_partition;
};

using DeletedPositionsByDataFile = std::map<String, roaring::Roaring64Map>;
using DeletedPositionsByPartition = std::unordered_map<ChunkPartitioner::PartitionKey, DeletedPositionsByDataFile, ChunkPartitioner::PartitionKeyHasher>;

/// By data file path: the partition tuple index and the recorded value of each `truncate` field of a `long` column.
using RecordedTruncateValues = UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<std::pair<size_t, Field>>>;

static Block getPositionDeleteFileSampleBlock()
{
    ColumnsWithTypeAndName delete_file_columns_desc;
    delete_file_columns_desc.push_back(
        ColumnWithTypeAndName(make_intrusive<DataTypeString>(), IcebergPositionDeleteTransform::data_file_path_column_name));
    delete_file_columns_desc.push_back(
        ColumnWithTypeAndName(make_intrusive<DataTypeInt64>(), IcebergPositionDeleteTransform::positions_column_name));

    return Block(delete_file_columns_desc);
}

static Block getNonVirtualColumns(const Block & block, bool remove_low_cardinality = false)
{
    auto virtual_columns_desc = VirtualColumnUtils::getVirtualNamesForFileLikeStorage();
    std::unordered_set<String> virtual_columns;
    for (const auto & column_desc : virtual_columns_desc)
        virtual_columns.insert(column_desc);
    ColumnsWithTypeAndName columns;
    for (size_t i = 0; i < block.getNames().size(); ++i)
    {
        if (virtual_columns.contains(block.getNames()[i]))
            continue;
        auto col_type = block.getDataTypes()[i];
        auto col_data = block.getColumns()[i];
        if (remove_low_cardinality)
        {
            col_type = removeLowCardinality(col_type);
            col_data = col_data->convertToFullColumnIfLowCardinality();
        }
        columns.push_back(ColumnWithTypeAndName(col_data, col_type, block.getNames()[i]));
    }
    return Block(columns);
}

static std::vector<std::pair<ChunkPartitioner::PartitionKey, Chunk>>
getPartitionedChunks(const Chunk & chunk, std::optional<ChunkPartitioner> & chunk_partitioner)
{
    if (chunk_partitioner.has_value())
        return chunk_partitioner->partitionChunk(chunk);
    auto unpartitioned_result = std::vector<std::pair<ChunkPartitioner::PartitionKey, Chunk>>{};
    unpartitioned_result.emplace_back(ChunkPartitioner::PartitionKey{}, chunk.clone());
    return unpartitioned_result;
}

/// Writes the position delete file of one data file, with positions in increasing order as the specification requires.
/// Returns the pre-finalized write buffer, which the caller finalizes.
static std::unique_ptr<WriteBuffer> writePositionDeleteFile(
    const String & data_file_path,
    const roaring::Roaring64Map & positions,
    ContextPtr context,
    ObjectStoragePtr object_storage,
    const String & write_format,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & path_resolver,
    const std::optional<FormatSettings> & format_settings,
    PartitionFiles & partition_files)
{
    /// Registered before the object is created, so that a failed mutation removes it.
    auto & result = partition_files.files.emplace_back(DeleteFileWriteResult{.path = generator.generatePositionDeleteFile()});
    auto & statistics = partition_files.statistics.emplace_back(IcebergPositionDeleteTransform::getSchemaFields());

    auto write_buffer = object_storage->writeObject(
        StoredObject(path_resolver.resolve(result.path)),
        WriteMode::Rewrite,
        std::nullopt,
        DBMS_DEFAULT_BUFFER_SIZE,
        context->getWriteSettings());

    auto delete_file_sample_block = getPositionDeleteFileSampleBlock();
    ColumnMapperPtr column_mapper = std::make_shared<ColumnMapper>();
    ColumnNameToFieldId field_ids;
    field_ids[IcebergPositionDeleteTransform::positions_column_name] = IcebergPositionDeleteTransform::positions_column_field_id;
    field_ids[IcebergPositionDeleteTransform::data_file_path_column_name] = IcebergPositionDeleteTransform::data_file_path_column_field_id;
    column_mapper->setStorageColumnEncoding(std::move(field_ids));
    /// `file_path` is Iceberg `string`, so mark it: without this the string-path-aware
    /// writer would emit it as `binary` and produce spec-incompatible delete files.
    column_mapper->setIcebergStringPaths({String(IcebergPositionDeleteTransform::data_file_path_column_name)});
    FormatFilterInfoPtr format_filter_info = std::make_shared<FormatFilterInfo>(nullptr, context, column_mapper, nullptr, nullptr);
    auto output_format = FormatFactory::instance().getOutputFormat(
        write_format, *write_buffer, delete_file_sample_block, context, format_settings, format_filter_info);

    const size_t max_block_size = context->getSettingsRef()[Setting::max_block_size];
    const auto & file_path_column_description = delete_file_sample_block.getByPosition(0);
    const auto & position_column_description = delete_file_sample_block.getByPosition(1);

    const UInt64 num_positions = positions.cardinality();
    UInt64 written_positions = 0;
    ColumnPtr full_block_file_path_column;
    auto it = positions.begin();
    const auto end = positions.end();
    while (it != end)
    {
        /// The read pipeline, which checks for a killed query or a timeout, has finished.
        CurrentThread::checkIfNotCancelled();

        auto position_column = ColumnInt64::create();
        auto & position_data = position_column->getData();
        position_data.reserve(std::min<UInt64>(max_block_size, num_positions - written_positions));
        for (; it != end && position_data.size() < max_block_size; ++it)
            position_data.push_back(static_cast<Int64>(*it));

        const size_t rows = position_data.size();
        written_positions += rows;
        ColumnPtr position_column_ptr = std::move(position_column);

        /// `data_file_path` comes from `_iceberg_metadata_file_path`, already in the metadata path format.
        /// The statistics of a constant column are computed without scanning it.
        ColumnPtr file_path_column = file_path_column_description.type->createColumnConst(rows, data_file_path);
        statistics.update(Chunk(Columns{file_path_column, position_column_ptr}, rows));

        if (rows == max_block_size && full_block_file_path_column)
            file_path_column = full_block_file_path_column;
        else
        {
            file_path_column = file_path_column->convertToFullColumnIfConst();
            if (rows == max_block_size)
                full_block_file_path_column = file_path_column;
        }

        output_format->write(Block({
            ColumnWithTypeAndName(file_path_column, file_path_column_description.type, file_path_column_description.name),
            ColumnWithTypeAndName(position_column_ptr, position_column_description.type, position_column_description.name)}));
        result.total_rows += rows;
    }

    output_format->flush();
    output_format->finalize();
    statistics.addColumnSizesOnDisk(output_format->getColumnSizesOnDisk(), delete_file_sample_block);
    /// Take the size before `preFinalize`, after which a small file's buffer may report 0.
    result.total_bytes = write_buffer->count();
    write_buffer->preFinalize();
    return write_buffer;
}

struct PendingDeleteFileUpload
{
    PartitionFiles * partition_files;
    size_t file_index;
    std::unique_ptr<WriteBuffer> write_buffer;
};

static void finishDeleteFileUpload(
    PendingDeleteFileUpload & upload, ObjectStoragePtr object_storage, const Iceberg::IcebergPathResolver & path_resolver)
{
    upload.write_buffer->finalize();
    auto & result = upload.partition_files->files[upload.file_index];
    if (result.total_bytes == 0)
        result.total_bytes = object_storage->getObjectMetadata(path_resolver.resolve(result.path), /*with_tags=*/ false).size_bytes;
    upload.write_buffer.reset();
}

using PartitionWriteBuffers = std::unordered_map<ChunkPartitioner::PartitionKey, std::unique_ptr<WriteBuffer>, ChunkPartitioner::PartitionKeyHasher>;
using PartitionOutputFormats = std::unordered_map<ChunkPartitioner::PartitionKey, OutputFormatPtr, ChunkPartitioner::PartitionKeyHasher>;

static void cancelAndRemoveFiles(
    PartitionOutputFormats & writers,
    PartitionWriteBuffers & buffers,
    const DataFileWriteResultByPartitionKey & files,
    const ObjectStoragePtr & object_storage,
    const Iceberg::IcebergPathResolver & path_resolver)
{
    for (auto & [_, writer] : writers)
        if (writer)
            writer->cancel();
    for (auto & [_, buffer] : buffers)
        if (buffer)
            buffer->cancel();
    for (const auto & [_, file] : files)
    {
        try
        {
            object_storage->removeObjectIfExists(StoredObject(path_resolver.resolve(file.path)));
        }
        catch (...)
        {
            tryLogCurrentException("IcebergMutations", "Cannot remove a file of a failed mutation");
        }
    }
}

static constexpr const char * row_id_column = "_row_id";
static constexpr const char * last_updated_sequence_number_column = "_last_updated_sequence_number";

static Poco::JSON::Object::Ptr addRowLineageFields(const Poco::JSON::Object::Ptr & schema)
{
    auto result = deepCopy(schema);
    auto fields = result->getArray(Iceberg::f_fields);
    for (const auto & [field_id, name] : {std::pair{Iceberg::row_id_field_id, row_id_column},
                                          std::pair{Iceberg::last_updated_sequence_number_field_id, last_updated_sequence_number_column}})
    {
        Poco::JSON::Object::Ptr field = new Poco::JSON::Object;
        field->set(Iceberg::f_id, field_id);
        field->set(Iceberg::f_name, name);
        field->set(Iceberg::f_required, false);
        field->set(Iceberg::f_type, "long");
        fields->add(field);
    }
    return result;
}

static void addRowLineageColumns(Block & data_block, const Block & source_block)
{
    const auto lineage_type = makeNullable(make_intrusive<DataTypeInt64>());
    const auto & source_row_ids = source_block.getByName(row_id_column).column;
    auto row_ids = lineage_type->createColumn();
    row_ids->reserve(source_row_ids->size());
    for (size_t row = 0; row < source_row_ids->size(); ++row)
    {
        if (source_row_ids->isNullAt(row))
            row_ids->insertDefault();
        else
            row_ids->insert(static_cast<Int64>(source_row_ids->getUInt(row)));
    }
    data_block.insert(ColumnWithTypeAndName(std::move(row_ids), lineage_type, row_id_column));

    data_block.insert(ColumnWithTypeAndName(
        lineage_type->createColumnConstWithDefaultValue(source_row_ids->size())->convertToFullColumnIfConst(),
        lineage_type,
        last_updated_sequence_number_column));
}

static SharedHeader addRowLineageColumns(const SharedHeader & sample_block)
{
    Block result = *sample_block;
    result.insert(ColumnWithTypeAndName(makeNullable(make_intrusive<DataTypeInt64>()), row_id_column));
    result.insert(ColumnWithTypeAndName(makeNullable(make_intrusive<DataTypeInt64>()), last_updated_sequence_number_column));
    return std::make_shared<const Block>(std::move(result));
}

static void addMatchedRowPositions(const Block & block, std::map<String, roaring::Roaring64Map> & positions_by_data_file)
{
    if (block.rows() == 0)
        return;

    const auto data_files = block.getByName(block_datafile_path).column->convertToFullColumnIfLowCardinality();
    auto positions = block.getByName(block_row_number).column;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(positions.get()))
    {
        auto null_map = nullable->tryGetNullMapData();
        if (null_map && std::ranges::any_of(*null_map, [](UInt8 is_null) { return is_null != 0; }))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected null _row_number");
        positions = nullable->getNestedColumnPtr();
    }

    for (size_t row = 0; row < block.rows(); ++row)
    {
        const auto data_file = data_files->getDataAt(row);
        if (data_file.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected empty _iceberg_metadata_file_path");
        positions_by_data_file[String(data_file)].add(positions->get64(row));
    }
}

static void collectDeletedPositions(
    const ChunkPartitioner::PartitionKey & partition_key,
    const Chunk & partition_chunk,
    size_t col_data_filename_index,
    size_t col_position_index,
    const RecordedTruncateValues & recorded_truncate_values,
    DeletedPositionsByPartition & deleted_positions,
    PaddedPODArray<UInt64> & positions_buffer)
{
    /// The virtual column `_iceberg_metadata_file_path` may arrive as LowCardinality(String).
    const IColumn & file_paths = *partition_chunk.getColumns()[col_data_filename_index];
    ColumnPtr row_numbers = partition_chunk.getColumns()[col_position_index];
    if (const ColumnNullable * nullable = typeid_cast<const ColumnNullable *>(row_numbers.get()))
    {
        auto null_map = nullable->tryGetNullMapData();
        if (null_map && std::any_of(null_map->begin(), null_map->end(), [](UInt8 x) { return x != 0; }))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected null _row_number");
        row_numbers = nullable->getNestedColumnPtr();
    }

    /// Row numbers are non-negative.
    const size_t num_rows = partition_chunk.getNumRows();
    const UInt64 * positions = nullptr;
    if (const auto * row_numbers_int64 = typeid_cast<const ColumnInt64 *>(row_numbers.get()))
    {
        positions = reinterpret_cast<const UInt64 *>(row_numbers_int64->getData().data());
    }
    else
    {
        positions_buffer.resize(num_rows);
        for (size_t row = 0; row < num_rows; ++row)
            positions_buffer[row] = row_numbers->get64(row);
        positions = positions_buffer.data();
    }

    /// The rows of one data file come in runs.
    const auto * low_cardinality_file_paths = typeid_cast<const ColumnLowCardinality *>(&file_paths);
    size_t run_begin = 0;
    while (run_begin < num_rows)
    {
        size_t run_end = run_begin + 1;
        if (isColumnConst(file_paths))
        {
            run_end = num_rows;
        }
        else if (low_cardinality_file_paths)
        {
            const IColumn & indexes = low_cardinality_file_paths->getIndexes();
            const UInt64 index = indexes.getUInt(run_begin);
            while (run_end < num_rows && indexes.getUInt(run_end) == index)
                ++run_end;
        }
        else
        {
            const std::string_view path = file_paths.getDataAt(run_begin);
            while (run_end < num_rows && file_paths.getDataAt(run_end) == path)
                ++run_end;
        }

        String data_file_path(file_paths.getDataAt(run_begin));
        auto delete_partition_key = partition_key;
        if (auto it = recorded_truncate_values.find(data_file_path); it != recorded_truncate_values.end())
            for (const auto & [index, value] : it->second)
            {
                chassert(index < delete_partition_key.size());
                delete_partition_key[index] = value;
            }
        deleted_positions[delete_partition_key][data_file_path].addMany(run_end - run_begin, positions + run_begin);
        run_begin = run_end;
    }
}

struct UpdatedDataFiles
{
    DataFileWriteResultWithStats data_files;
    /// Null without statistics.
    std::unique_ptr<IcebergColumnSketches> sketches;
    std::map<String, roaring::Roaring64Map> replaced_positions;
};

/// With `deleted_positions`, also collects the positions of the replaced rows for position delete files.
static UpdatedDataFiles writeUpdatedDataFiles(
    const MutationCommands & commands,
    ContextPtr context,
    StorageMetadataPtr metadata,
    StoragePtr storage_ptr,
    ObjectStoragePtr object_storage,
    const String & write_format,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & path_resolver,
    const std::optional<FormatSettings> & format_settings,
    std::optional<ChunkPartitioner> & chunk_partitioner,
    Poco::JSON::Object::Ptr data_schema,
    bool write_statistics,
    bool preserve_row_lineage,
    DeletedPositionsByPartition * deleted_positions,
    const RecordedTruncateValues & recorded_truncate_values)
{
    DataFileWriteResultByPartitionKey update_data_result;
    DataFileStatisticsByPartitionKey update_data_statistics;
    PartitionWriteBuffers update_data_write_buffers;
    PartitionOutputFormats update_data_writers;
    std::unique_ptr<IcebergColumnSketches> updated_rows_sketches;
    std::map<String, roaring::Roaring64Map> replaced_positions;
    PaddedPODArray<UInt64> positions_buffer;

    bool written = false;
    SCOPE_EXIT({
        if (!written)
            cancelAndRemoveFiles(update_data_writers, update_data_write_buffers, update_data_result, object_storage, path_resolver);
    });

    MutationsInterpreter::Settings settings(true);
    settings.return_all_columns = true;
    settings.return_mutated_rows = true;

    auto interpreter = std::make_unique<MutationsInterpreter>(storage_ptr, metadata, commands, context, settings);
    auto pipeline = QueryPipelineBuilder::getPipeline(interpreter->execute());
    PullingPipelineExecutor executor(pipeline);

    auto header = interpreter->getUpdatedHeader();
    auto update_sample_block = getNonVirtualColumns(header, /*remove_low_cardinality=*/ true);
    if (write_statistics)
        updated_rows_sketches = std::make_unique<IcebergColumnSketches>(update_sample_block, data_schema->getArray(Iceberg::f_fields));
    if (preserve_row_lineage)
    {
        data_schema = addRowLineageFields(data_schema);
        addRowLineageColumns(update_sample_block, header);
    }

    Block block;
    while (executor.pull(block))
    {
        if (block.rows() == 0)
            continue;

        addMatchedRowPositions(block, replaced_positions);

        /// Strip virtual columns and unwrap LowCardinality to ensure the
        /// block types are compatible with the Avro serializer schema.
        auto data_block = getNonVirtualColumns(block, /*remove_low_cardinality=*/ true);
        if (updated_rows_sketches)
            updated_rows_sketches->update(data_block.getColumns());
        if (preserve_row_lineage)
            addRowLineageColumns(data_block, block);
        const size_t num_data_columns = data_block.columns();
        Columns chunk_columns = data_block.getColumns();
        if (deleted_positions)
        {
            chunk_columns.push_back(block.getByName(block_datafile_path).column);
            chunk_columns.push_back(block.getByName(block_row_number).column);
        }
        Chunk chunk(std::move(chunk_columns), data_block.rows());
        auto partition_result = getPartitionedChunks(chunk, chunk_partitioner);

        for (const auto & [partition_key, partition_chunk] : partition_result)
        {
            const auto & partition_columns = partition_chunk.getColumns();
            Columns data_columns(partition_columns.begin(), partition_columns.begin() + num_data_columns);

            /// Drive the write and stats from this partition's rows only; the full `chunk`
            /// spans every partition and would duplicate rows into each per-partition file.
            auto partition_block = data_block.cloneWithColumns(data_columns);

            if (!update_data_statistics.contains(partition_key))
                update_data_statistics.emplace(partition_key, DataFileStatistics(data_schema->getArray(Iceberg::f_fields)));

            auto it = update_data_writers.find(partition_key);
            if (it == update_data_writers.end())
            {
                auto data_file_path = generator.generateDataFileName();
                update_data_result[partition_key].path = data_file_path;
                auto data_write_buffer = object_storage->writeObject(
                    StoredObject(path_resolver.resolve(data_file_path)),
                    WriteMode::Rewrite,
                    std::nullopt,
                    DBMS_DEFAULT_BUFFER_SIZE,
                    context->getWriteSettings());

                ColumnMapperPtr data_column_mapper = createColumnMapper(data_schema);
                FormatFilterInfoPtr data_format_filter_info = std::make_shared<FormatFilterInfo>(nullptr, context, data_column_mapper, nullptr, nullptr);
                auto data_output_format = FormatFactory::instance().getOutputFormat(
                    write_format, *data_write_buffer, partition_block, context, format_settings, data_format_filter_info);

                update_data_write_buffers[partition_key] = std::move(data_write_buffer);
                it = update_data_writers.emplace(partition_key, std::move(data_output_format)).first;
            }

            update_data_result[partition_key].total_rows += partition_block.rows();
            it->second->write(partition_block);
            update_data_statistics.at(partition_key).update(Chunk(data_columns, partition_block.rows()));

            if (deleted_positions)
                collectDeletedPositions(
                    partition_key, partition_chunk, num_data_columns, num_data_columns + 1, recorded_truncate_values,
                    *deleted_positions, positions_buffer);
        }
    }

    for (const auto & [partition_key, _] : update_data_result)
    {
        update_data_writers[partition_key]->flush();
        update_data_writers[partition_key]->finalize();
        update_data_statistics.at(partition_key).addColumnSizesOnDisk(
            update_data_writers[partition_key]->getColumnSizesOnDisk(), update_sample_block);
        update_data_write_buffers[partition_key]->finalize();
        {
            auto update_bytes = update_data_write_buffers[partition_key]->count();
            if (update_bytes == 0)
                update_bytes = object_storage->getObjectMetadata(
                    path_resolver.resolve(update_data_result[partition_key].path), /*with_tags=*/ false).size_bytes;
            update_data_result[partition_key].total_bytes = update_bytes;
        }
        update_data_writers[partition_key].reset();
        update_data_write_buffers[partition_key].reset();
    }

    /// An UPDATE writes one data file per partition.
    UpdatedDataFiles result;
    for (auto & [partition_key, data_file] : update_data_result)
    {
        auto & partition_files = result.data_files.files_by_partition[partition_key];
        partition_files.files.push_back(data_file);
        partition_files.statistics.push_back(std::move(update_data_statistics.at(partition_key)));
    }
    result.sketches = std::move(updated_rows_sketches);
    result.replaced_positions = std::move(replaced_positions);
    written = true;
    return result;
}

static void removeWrittenFiles(
    const DataFileWriteResultWithStats & files, const ObjectStoragePtr & object_storage, const Iceberg::IcebergPathResolver & path_resolver)
{
    for (const auto & [_, partition_files] : files.files_by_partition)
        for (const auto & file : partition_files.files)
        {
            try
            {
                object_storage->removeObjectIfExists(StoredObject(path_resolver.resolve(file.path)));
            }
            catch (...)
            {
                tryLogCurrentException("IcebergMutations", "Cannot remove a file of a failed mutation");
            }
        }
}

/// No snapshot references these files until the caller commits them, so remove them if writing fails.
static DataFileWriteResultWithStats uploadPositionDeleteFiles(
    const DeletedPositionsByPartition & deleted_positions,
    ContextPtr context,
    ObjectStoragePtr object_storage,
    const String & write_format,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & path_resolver,
    const std::optional<FormatSettings> & format_settings)
{
    DataFileWriteResultWithStats delete_files;
    bool written = false;
    SCOPE_EXIT({
        if (!written)
            removeWrittenFiles(delete_files, object_storage, path_resolver);
    });

    static constexpr size_t max_pending_uploads = 16;
    std::deque<PendingDeleteFileUpload> pending_uploads;
    try
    {
        for (const auto & [partition_key, positions_by_data_file] : deleted_positions)
        {
            auto & partition_files = delete_files.files_by_partition[partition_key];
            for (const auto & [data_file_path, positions] : positions_by_data_file)
            {
                if (pending_uploads.size() == max_pending_uploads)
                {
                    finishDeleteFileUpload(pending_uploads.front(), object_storage, path_resolver);
                    pending_uploads.pop_front();
                }
                auto write_buffer = writePositionDeleteFile(
                    data_file_path, positions, context, object_storage, write_format, generator, path_resolver, format_settings, partition_files);
                pending_uploads.push_back({&partition_files, partition_files.files.size() - 1, std::move(write_buffer)});
            }
        }
        for (auto & upload : pending_uploads)
            finishDeleteFileUpload(upload, object_storage, path_resolver);
        CurrentThread::checkIfNotCancelled();
    }
    catch (...)
    {
        for (auto & upload : pending_uploads)
            if (upload.write_buffer)
                upload.write_buffer->cancel();
        throw;
    }

    written = true;
    return delete_files;
}

static std::optional<DataFileWriteResultWithStats> writePositionDeleteFiles(
    const MutationCommands & commands,
    ContextPtr context,
    StorageMetadataPtr metadata,
    StoragePtr storage_ptr,
    ObjectStoragePtr object_storage,
    const String & write_format,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & path_resolver,
    const std::optional<FormatSettings> & format_settings,
    std::optional<ChunkPartitioner> & chunk_partitioner,
    const RecordedTruncateValues & recorded_truncate_values)
{
    chassert(commands.size() == 1);

    MutationsInterpreter::Settings settings(true);
    settings.return_all_columns = true;
    settings.return_mutated_rows = true;

    auto delete_commands = commands;
    delete_commands[0].type = MutationCommand::DELETE;

    /// The deleted positions are sorted before they are written, so this read needs no order.
    auto interpreter = std::make_unique<MutationsInterpreter>(storage_ptr, metadata, delete_commands, context, settings);
    auto pipeline = QueryPipelineBuilder::getPipeline(interpreter->execute());
    PullingPipelineExecutor executor(pipeline);

    auto header = interpreter->getUpdatedHeader();

    /// The deleted rows arrive in any order of data files and positions.
    DeletedPositionsByPartition deleted_positions;
    PaddedPODArray<UInt64> positions_buffer;

    Block block;
    bool has_any_rows = false;
    while (executor.pull(block))
    {
        if (block.rows() == 0)
            continue;

        has_any_rows = true;
        Chunk chunk(block.getColumns(), block.rows());
        auto partition_result = getPartitionedChunks(chunk, chunk_partitioner);

        size_t col_data_filename_index = block.getPositionByName(block_datafile_path);
        size_t col_position_index = block.getPositionByName(block_row_number);

        for (const auto & [partition_key, partition_chunk] : partition_result)
            collectDeletedPositions(
                partition_key, partition_chunk, col_data_filename_index, col_position_index, recorded_truncate_values,
                deleted_positions, positions_buffer);
    }

    if (!has_any_rows)
        return std::nullopt;

    return uploadPositionDeleteFiles(deleted_positions, context, object_storage, write_format, generator, path_resolver, format_settings);
}

static std::map<String, roaring::Roaring64Map> collectMatchedRowPositions(
    const MutationCommands & commands,
    ContextPtr context,
    StorageMetadataPtr metadata,
    StoragePtr storage_ptr)
{
    chassert(commands.size() == 1 && commands[0].type == MutationCommand::DELETE);
    MutationsInterpreter::Settings settings(true);
    settings.return_all_columns = true;
    settings.return_mutated_rows = true;

    MutationsInterpreter interpreter(storage_ptr, metadata, commands, context, settings);
    auto pipeline = QueryPipelineBuilder::getPipeline(interpreter.execute());
    PullingPipelineExecutor executor(pipeline);

    std::map<String, roaring::Roaring64Map> positions_by_data_file;
    Block block;
    while (executor.pull(block))
        addMatchedRowPositions(block, positions_by_data_file);
    return positions_by_data_file;
}

static std::optional<IcebergPathFromMetadata> getCurrentManifestListPath(const Poco::JSON::Object::Ptr & metadata)
{
    if (!metadata->has(f_current_snapshot_id) || metadata->isNull(f_current_snapshot_id))
        return std::nullopt;
    const Int64 current_snapshot_id = metadata->getValue<Int64>(f_current_snapshot_id);
    if (current_snapshot_id < 0 || !metadata->has(f_snapshots))
        return std::nullopt;

    auto snapshots = metadata->getArray(f_snapshots);
    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
        if (snapshot->has(f_metadata_snapshot_id) && snapshot->getValue<Int64>(f_metadata_snapshot_id) == current_snapshot_id)
            return IcebergPathFromMetadata::deserialize(getManifestListPathForWrite(snapshot));
    }
    return std::nullopt;
}

struct MatchedDataFile
{
    ProcessedManifestFileEntryPtr entry;
    Int32 partition_spec_id = 0;
    IcebergDataObjectInfoPtr previous_deletes;
};

struct DeletionVectorPlan
{
    std::map<String, MatchedDataFile> matched_files;
    std::vector<ProcessedManifestFileEntryPtr> replaced_deletion_vectors;
    /// Position delete files of a single matched data file, left from format-version 2. The new deletion vector holds
    /// their rows, so they leave the snapshot. The ones with rows of several data files stay: readers ignore them for
    /// a data file with a deletion vector.
    std::vector<ProcessedManifestFileEntryPtr> replaced_position_delete_files;
    std::vector<ManifestFileCacheKey> manifests_to_rewrite;
    std::unordered_set<String> manifests_to_carry_forward;
};

struct DeletionVectors
{
    DeletionVectorPlan plan;
    WrittenDeletionVectorsFile file;
};

static DeletionVectorPlan planDeletionVectors(
    const std::map<String, roaring::Roaring64Map> & positions_by_data_file,
    Poco::JSON::Object::Ptr metadata,
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr context,
    Int32 current_schema_id,
    LoggerPtr log)
{
    const auto manifest_list_path = getCurrentManifestListPath(metadata);
    if (!manifest_list_path)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Iceberg mutation matched rows of a table without a current snapshot");

    DeletionVectorPlan plan;
    std::vector<ProcessedManifestFileEntryPtr> position_deletes;
    std::unordered_map<const ProcessedManifestFileEntry *, size_t> manifest_of_position_delete;
    std::unordered_set<size_t> manifests_without_live_files;

    const auto manifest_list = getManifestList(object_storage, persistent_table_components, context, *manifest_list_path, log);
    for (size_t manifest_index = 0; manifest_index < manifest_list.size(); ++manifest_index)
    {
        const auto & manifest = manifest_list[manifest_index];
        auto files_handle = getManifestFileEntriesHandle(
            object_storage, persistent_table_components, context, log, manifest, current_schema_id,
            metadata->getValue<Int32>(f_format_version), tryGetPartitionSpecs(metadata));

        for (const auto & data_file : files_handle.getFilesWithoutDeleted(FileContentType::DATA))
        {
            const String path = data_file->parsed_entry->file_path_key.serialize();
            if (positions_by_data_file.contains(path))
                plan.matched_files.emplace(path, MatchedDataFile{.entry = data_file, .partition_spec_id = manifest.partition_spec_id, .previous_deletes = nullptr});
        }
        const auto & live_position_deletes = files_handle.getFilesWithoutDeleted(FileContentType::POSITION_DELETE);
        for (const auto & position_delete : live_position_deletes)
        {
            manifest_of_position_delete.emplace(position_delete.get(), manifest_index);
            position_deletes.push_back(position_delete);
        }
        if (manifest.content_type == ManifestFileContentType::DELETE && live_position_deletes.empty()
            && files_handle.getFilesWithoutDeleted(FileContentType::EQUALITY_DELETE).empty())
            manifests_without_live_files.insert(manifest_index);
    }
    std::sort(position_deletes.begin(), position_deletes.end());
    const auto & path_resolver = persistent_table_components.path_resolver;
    const auto position_deletes_by_data_file = groupPositionDeletesByDataFile(position_deletes, path_resolver);
    /// The keys of the bounds of `position_deletes_by_data_file.other`, in its order.
    std::vector<std::pair<PositionDeleteMatchKey, PositionDeleteMatchKey>> bound_keys;
    bound_keys.reserve(position_deletes_by_data_file.other.size());
    for (const auto & position_delete : position_deletes_by_data_file.other)
    {
        const auto & lower = position_delete->parsed_entry->lower_reference_data_file_path;
        const auto & upper = position_delete->parsed_entry->upper_reference_data_file_path;
        bound_keys.emplace_back(
            lower ? path_resolver.positionDeleteMatchKey(*lower) : PositionDeleteMatchKey{},
            upper ? path_resolver.positionDeleteMatchKey(*upper) : PositionDeleteMatchKey{});
    }

    std::unordered_set<size_t> manifests_to_rewrite;
    for (const auto & [path, _] : positions_by_data_file)
    {
        const auto matched_file_it = plan.matched_files.find(path);
        if (matched_file_it == plan.matched_files.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Iceberg mutation matched rows of data file {}, which is not in the current snapshot", path);
        auto & matched_file = matched_file_it->second;
        const auto & data_file_path = matched_file.entry->parsed_entry->file_path_key;

        const auto data_file_key = path_resolver.positionDeleteMatchKey(data_file_path);

        auto object_info = std::make_shared<IcebergDataObjectInfo>(
            matched_file.entry, path_resolver.resolve(data_file_path), current_schema_id,
            PartitionColumnValues{});
        auto add_position_delete = [&](const ProcessedManifestFileEntryPtr & position_delete, PositionDeleteScope scope)
        {
            const auto & delete_entry = *position_delete->parsed_entry;
            const auto resolved_delete_path = path_resolver.resolve(delete_entry.file_path_key);
            if (delete_entry.isDeletionVector())
            {
                /// The `referenced_data_file` of a deletion vector may spell the data file path differently.
                const auto & referenced = delete_entry.referenced_data_file_path;
                if (referenced != data_file_path
                    && !(referenced && data_file_key.identity && path_resolver.tryStorageIdentity(*referenced) == data_file_key.identity))
                    return;
                object_info->addDeletionVector(position_delete, resolved_delete_path);
                plan.replaced_deletion_vectors.push_back(position_delete);
                manifests_to_rewrite.insert(manifest_of_position_delete.at(position_delete.get()));
            }
            else
            {
                object_info->addPositionDeleteFile(position_delete, resolved_delete_path, scope == PositionDeleteScope::ThisFile);
                const auto & lower = delete_entry.lower_reference_data_file_path;
                if (lower.has_value() && lower == delete_entry.upper_reference_data_file_path)
                {
                    plan.replaced_position_delete_files.push_back(position_delete);
                    manifests_to_rewrite.insert(manifest_of_position_delete.at(position_delete.get()));
                }
            }
        };

        /// Both bounds name this data file, possibly spelled otherwise, so no bounds check is needed.
        const auto & single_data_file = position_deletes_by_data_file.single_data_file;
        if (auto it = data_file_key.identity ? single_data_file.find(*data_file_key.identity) : single_data_file.end();
            it != single_data_file.end())
        {
            for (const auto & position_delete : defineDeletesSpan(matched_file.entry, it->second, /* is_equality_delete */ false, log))
                add_position_delete(position_delete, PositionDeleteScope::ThisFile);
        }
        const auto & other = position_deletes_by_data_file.other;
        for (const auto & position_delete : defineDeletesSpan(matched_file.entry, other, /* is_equality_delete */ false, log))
        {
            const auto & [lower_key, upper_key] = bound_keys[static_cast<size_t>(&position_delete - other.data())];
            const auto scope = path_resolver.matchPositionDeleteBounds(
                position_delete->parsed_entry->lower_reference_data_file_path, lower_key,
                position_delete->parsed_entry->upper_reference_data_file_path, upper_key,
                data_file_path, data_file_key);
            if (scope != PositionDeleteScope::None)
                add_position_delete(position_delete, scope);
        }

        if (object_info->info.hasPositionDeletes())
            matched_file.previous_deletes = std::move(object_info);
    }

    for (size_t manifest_index = 0; manifest_index < manifest_list.size(); ++manifest_index)
    {
        if (manifests_to_rewrite.contains(manifest_index))
            plan.manifests_to_rewrite.push_back(manifest_list[manifest_index]);
        else if (!manifests_without_live_files.contains(manifest_index))
            plan.manifests_to_carry_forward.insert(manifest_list[manifest_index].manifest_file_path.serialize());
    }
    return plan;
}

static Int64 sumRecordCounts(const std::vector<ProcessedManifestFileEntryPtr> & entries)
{
    Int64 result = 0;
    for (const auto & entry : entries)
        result += entry->parsed_entry->record_count;
    return result;
}

/// The size a delete file contributes to the `total-files-size` of a snapshot: the blob of a deletion vector,
/// which may share its Puffin file with other vectors, and the whole file of a position delete file.
static Int64 sumContentSizes(const std::vector<ProcessedManifestFileEntryPtr> & entries)
{
    Int64 result = 0;
    for (const auto & entry : entries)
    {
        const auto & parsed_entry = *entry->parsed_entry;
        if (parsed_entry.isDeletionVector())
        {
            if (!parsed_entry.content_size_in_bytes)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Iceberg deletion vector in {} has no `content_size_in_bytes`",
                    parsed_entry.file_path_key.serialize());
            result += *parsed_entry.content_size_in_bytes;
        }
        else
            result += parsed_entry.file_size_in_bytes;
    }
    return result;
}

static void addPreviousDeletes(
    const DeletionVectorPlan & plan,
    std::map<String, roaring::Roaring64Map> & positions_by_data_file,
    ObjectStoragePtr object_storage,
    const IcebergPathResolver & path_resolver,
    const std::optional<FormatSettings> & format_settings,
    ContextPtr context)
{
    for (const auto & [path, matched_file] : plan.matched_files)
        if (matched_file.previous_deletes)
            positions_by_data_file.at(path)
                |= readDeletedPositions(matched_file.previous_deletes, object_storage, path_resolver, format_settings, context);
}

static void writeDeletionVectorManifests(
    const DeletionVectors & deletion_vectors,
    Poco::JSON::Object::Ptr metadata,
    Poco::JSON::Object::Ptr new_snapshot,
    SharedHeader sample_block,
    FileNamesGenerator & filename_generator,
    const Iceberg::IcebergPathResolver & path_resolver,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    Strings & written_manifests,
    Iceberg::Snapshot & snapshot)
{
    const auto & plan = deletion_vectors.plan;
    std::map<std::pair<Int32, Int32>, std::vector<String>> data_files_by_spec;
    for (const auto & [path, matched_file] : plan.matched_files)
        data_files_by_spec[{matched_file.partition_spec_id, matched_file.entry->resolved_schema_id}].push_back(path);

    PartitionSpecResolver partition_spec_resolver(metadata, persistent_table_components.schema_processor, context);
    for (const auto & [spec_and_schema, paths] : data_files_by_spec)
    {
        const auto & [spec_id, schema_id] = spec_and_schema;
        const auto & resolved_spec = partition_spec_resolver.resolve(spec_id, schema_id);

        Iceberg::Manifest manifest(
            filename_generator.generateManifestEntryName(),
            Iceberg::FileContentType::POSITION_DELETE,
            Iceberg::ManifestPartitioning{
                .spec_id = spec_id,
                .spec = resolved_spec.spec,
                .columns = resolved_spec.partition_columns,
                .types = resolved_spec.partition_types},
            "puffin",
            sample_block,
            /*with_partition_summary=*/ !resolved_spec.partition_types.empty());
        manifest.setSchema(persistent_table_components.schema_processor->getIcebergTableSchemaById(schema_id));

        for (const auto & path : paths)
        {
            const auto & vector = deletion_vectors.file.vectors.at(path);
            manifest.addEntry(Iceberg::ManifestEntry{
                .path = deletion_vectors.file.path,
                .record_count = vector.cardinality,
                .file_size_in_bytes = static_cast<UInt64>(deletion_vectors.file.size_in_bytes),
                .partition_value = plan.matched_files.at(path).entry->normalized_partition_key_value,
                .deletion_vector = vector.location});
        }

        written_manifests.push_back(path_resolver.resolve(manifest.getPath()));
        manifest.writeToObjectStorage(object_storage, path_resolver, metadata, new_snapshot, context->getWriteSettings());
        snapshot.addManifest(manifest);
    }

    std::unordered_set<String> data_files_with_replaced_vectors;
    for (const auto & replaced : plan.replaced_deletion_vectors)
        data_files_with_replaced_vectors.insert(replaced->parsed_entry->referenced_data_file_path->serialize());
    std::unordered_set<String> replaced_position_delete_files;
    for (const auto & replaced : plan.replaced_position_delete_files)
        replaced_position_delete_files.insert(replaced->parsed_entry->file_path_key.serialize());

    const Int64 new_snapshot_id = new_snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
    Int64 removed_files = 0;
    Int64 removed_rows = 0;
    for (const auto & manifest : plan.manifests_to_rewrite)
    {
        auto rewritten = rewriteDeleteManifest(
            manifest, data_files_with_replaced_vectors, replaced_position_delete_files, new_snapshot_id, filename_generator, path_resolver,
            object_storage, context);
        written_manifests.push_back(path_resolver.resolve(rewritten.manifest_list_entry.path));
        removed_files += rewritten.removed_files;
        removed_rows += rewritten.removed_rows;
        snapshot.addDeleteManifest(std::move(rewritten.manifest_list_entry));
    }

    const Int64 replaced_files = static_cast<Int64>(plan.replaced_deletion_vectors.size() + plan.replaced_position_delete_files.size());
    const Int64 replaced_rows = sumRecordCounts(plan.replaced_deletion_vectors) + sumRecordCounts(plan.replaced_position_delete_files);
    if (removed_files != replaced_files || removed_rows != replaced_rows)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Rewritten Iceberg delete manifests remove {} delete files with {} rows, but {} with {} rows are replaced",
            removed_files,
            removed_rows,
            replaced_files,
            replaced_rows);
}

static bool writeMetadataFiles(
    const DataFileWriteResultWithStats & delete_files,
    const DataFileWriteResultWithStats & data_files,
    IcebergColumnSketches * updated_rows_sketches,
    bool write_statistics,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    FileNamesGenerator & filename_generator,
    const Iceberg::IcebergPathResolver & path_resolver,
    const DataLakeStorageSettings & data_lake_settings,
    String write_format,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & table_id,
    Poco::JSON::Object::Ptr metadata,
    const String & base_catalog_metadata_location,
    Poco::JSON::Object::Ptr partititon_spec,
    Int32 partition_spec_id,
    std::optional<ChunkPartitioner> & chunk_partitioner,
    SharedHeader data_sample_block,
    const DeletionVectors * deletion_vectors,
    const PersistentTableComponents & persistent_table_components)
{
    auto delete_sample_block = std::make_shared<const Block>(getPositionDeleteFileSampleBlock());

    auto metadata_info = filename_generator.generateMetadataPathWithInfo();
    Int64 parent_snapshot = -1;
    if (metadata->has(Iceberg::f_current_snapshot_id) && !metadata->isNull(Iceberg::f_current_snapshot_id))
        parent_snapshot = metadata->getValue<Int64>(Iceberg::f_current_snapshot_id);

    auto sum_files = [](const DataFileWriteResultWithStats & set) -> std::tuple<Int64, Int64, Int64>
    {
        Int64 rows = 0;
        Int64 bytes = 0;
        Int64 files = 0;
        for (const auto & [_, partition_files] : set.files_by_partition)
        {
            for (const auto & f : partition_files.files)
            {
                rows += f.total_rows;
                bytes += f.total_bytes;
                ++files;
            }
        }
        return {rows, bytes, files};
    };

    auto [delete_rows, delete_bytes, delete_files_count] = sum_files(delete_files);
    auto [data_rows, data_bytes, data_files_count] = sum_files(data_files);

    std::unordered_set<ChunkPartitioner::PartitionKey, ChunkPartitioner::PartitionKeyHasher> touched_partitions;
    for (const auto & [partition_key, _] : delete_files.files_by_partition)
        touched_partitions.insert(partition_key);
    for (const auto & [partition_key, _] : data_files.files_by_partition)
        touched_partitions.insert(partition_key);
    Int64 num_partitions = static_cast<Int64>(touched_partitions.size());

    SnapshotRemovals removals;
    if (deletion_vectors)
    {
        std::set<std::pair<Int32, Row>> partitions_with_deletes;
        for (const auto & [_, matched_file] : deletion_vectors->plan.matched_files)
            partitions_with_deletes.emplace(matched_file.partition_spec_id, matched_file.entry->normalized_partition_key_value);
        num_partitions = std::max(num_partitions, static_cast<Int64>(partitions_with_deletes.size()));

        delete_files_count = static_cast<Int64>(deletion_vectors->file.vectors.size());
        /// As in the Iceberg reference implementation, a deletion vector counts with the size of its blob,
        /// not of the Puffin file: all the vectors of this mutation share that one file.
        delete_bytes = 0;
        delete_rows = 0;
        for (const auto & [_, vector] : deletion_vectors->file.vectors)
        {
            delete_bytes += vector.location.content_size_in_bytes;
            delete_rows += static_cast<Int64>(vector.cardinality);
        }

        const auto & plan = deletion_vectors->plan;
        removals.position_delete_files = static_cast<Int64>(plan.replaced_deletion_vectors.size() + plan.replaced_position_delete_files.size());
        removals.position_deletes = sumRecordCounts(plan.replaced_deletion_vectors) + sumRecordCounts(plan.replaced_position_delete_files);
        removals.files_size = sumContentSizes(plan.replaced_deletion_vectors) + sumContentSizes(plan.replaced_position_delete_files);
    }

    auto result = MetadataGenerator(metadata, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]).generateNextMetadata(
        filename_generator,
        metadata_info.path,
        parent_snapshot,
        /* added_files */ data_files_count,
        /* added_records */ data_rows,
        /* added_files_size */ delete_bytes + data_bytes,
        /* num_partitions */ num_partitions,
        /* added_delete_files */ delete_files_count,
        /* num_deleted_rows */ delete_rows,
        /* user_defined_snapshot_id */ std::nullopt,
        /* user_defined_timestamp */ std::nullopt,
        MetadataGenerator::SnapshotOperation::Append,
        /* refresh_cursor */ std::nullopt,
        removals);
    auto new_snapshot = result.snapshot;
    auto storage_manifest_list_name = path_resolver.resolve(result.manifest_list_path);

    auto manifest_entries_in_storage = std::make_shared<Strings>();
    Iceberg::Snapshot snapshot(metadata, new_snapshot, result.manifest_list_path);

    auto hint_path = filename_generator.generateVersionHint();
    const bool use_version_hint = data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint];
    std::optional<String> statistics_file_path;
    bool commit_outcome_unknown = false;

    auto cleanup = [object_storage, &delete_files, &data_files, deletion_vectors, &path_resolver, manifest_entries_in_storage,
                    storage_manifest_list_name, &statistics_file_path]()
    {
        try
        {
            for (const auto * set : {&delete_files, &data_files})
                for (const auto & [_, partition_files] : set->files_by_partition)
                    for (const auto & data_file : partition_files.files)
                        object_storage->removeObjectIfExists(StoredObject(path_resolver.resolve(data_file.path)));
            if (deletion_vectors)
                object_storage->removeObjectIfExists(StoredObject(path_resolver.resolve(deletion_vectors->file.path)));

            for (const auto & manifest_filename_in_storage : *manifest_entries_in_storage)
                object_storage->removeObjectIfExists(StoredObject(manifest_filename_in_storage));

            object_storage->removeObjectIfExists(StoredObject(storage_manifest_list_name));
            if (statistics_file_path)
                object_storage->removeObjectIfExists(StoredObject(*statistics_file_path));
        }
        catch (...)
        {
            LOG_DEBUG(getLogger("IcebergMutations"), "Iceberg cleanup failed");
        }
    };

    auto write_manifest_entries = [&](const DataFileWriteResultWithStats & set, Iceberg::FileContentType content_type, SharedHeader sample_block)
    {
        /// One manifest per partition, with an entry and the statistics of each of its files.
        for (const auto & [partition_key, partition_files] : set.files_by_partition)
        {
            Iceberg::Manifest manifest(
                filename_generator.generateManifestEntryName(),
                content_type,
                Iceberg::ManifestPartitioning{
                    .spec_id = partition_spec_id,
                    .spec = partititon_spec,
                    .columns = chunk_partitioner ? chunk_partitioner->getPartitionFieldNames() : std::vector<String>{},
                    .types = chunk_partitioner ? chunk_partitioner->getResultTypes() : DataTypes{}},
                write_format,
                sample_block,
                /*with_partition_summary=*/ chunk_partitioner.has_value());
            for (size_t i = 0; i < partition_files.files.size(); ++i)
            {
                const auto & data_file = partition_files.files[i];
                manifest.addEntry(Iceberg::ManifestEntry{
                    .path = data_file.path,
                    .record_count = static_cast<UInt64>(data_file.total_rows),
                    .file_size_in_bytes = static_cast<UInt64>(data_file.total_bytes),
                    .partition_value = partition_key,
                    .statistics = &partition_files.statistics[i]});
            }

            manifest_entries_in_storage->push_back(path_resolver.resolve(manifest.getPath()));
            try
            {
                manifest.writeToObjectStorage(object_storage, path_resolver, metadata, new_snapshot, context->getWriteSettings());
            }
            catch (...)
            {
                cleanup();
                throw;
            }
            snapshot.addManifest(manifest);
        }
    };

    try
    {
        write_manifest_entries(delete_files, Iceberg::FileContentType::POSITION_DELETE, delete_sample_block);
        write_manifest_entries(data_files, Iceberg::FileContentType::DATA, data_sample_block);

        if (deletion_vectors)
            writeDeletionVectorManifests(
                *deletion_vectors, metadata, new_snapshot, data_sample_block, filename_generator, path_resolver,
                persistent_table_components, object_storage, context, *manifest_entries_in_storage, snapshot);

        if (deletion_vectors)
            snapshot.carryOverParentManifests(deletion_vectors->plan.manifests_to_carry_forward);
        else
            snapshot.carryOverParentManifests();
        snapshot.writeManifestListToObjectStorage(object_storage, path_resolver, context);

        /// An UPDATE adds the new versions of the updated rows, a DELETE keeps the parent's sketches.
        if (write_statistics)
            statistics_file_path = writeIcebergTableStatisticsNdv(
                updated_rows_sketches, /*union_with_parent=*/ true, metadata, new_snapshot, filename_generator, path_resolver,
                object_storage, context);

        fiu_do_on(FailPoints::iceberg_writes_cleanup,
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failpoint for cleanup enabled");
        });

        const auto read_latest_metadata = [&]
        {
            const auto latest = getLatestMetadataFileAndVersionWithCatalog(
                object_storage,
                catalog,
                table_id.getTableName(),
                persistent_table_components.table_path,
                data_lake_settings,
                persistent_table_components.metadata_cache,
                context,
                getLogger("IcebergMutations").get(),
                persistent_table_components.table_uuid,
                persistent_table_components.metadata_compression_method,
                /* ignore_metadata_pointer_overrides */ true);
            return getMetadataJSONObject(
                latest.path, object_storage, nullptr, context, getLogger("IcebergMutations"), std::nullopt);
        };

        if (!commitMetadataFile(
                path_resolver,
                metadata_info,
                hint_path,
                metadata,
                new_snapshot,
                base_catalog_metadata_location,
                catalog,
                table_id,
                use_version_hint,
                read_latest_metadata,
                {.lose_request = FailPoints::iceberg_mutation_lose_metadata_commit_request,
                 .lose_response = FailPoints::iceberg_mutation_lose_metadata_commit_response},
                "mutation",
                commit_outcome_unknown,
                object_storage,
                context,
                getLogger("IcebergMutations")))
        {
            cleanup();
            return false;
        }
    }
    catch (const Exception & e)
    {
        /// The snapshot may already reference these files even though the commit was not confirmed.
        if (e.code() != ErrorCodes::ICEBERG_COMMIT_STATE_UNKNOWN)
            cleanup();
        throw;
    }
    catch (...)
    {
        if (!commit_outcome_unknown)
            cleanup();
        throw;
    }
    return true;
}

void validateMutationWriteFormat(const String & write_format)
{
    /// Fast early-reject for tables whose configured `write_format` is not Parquet.
    /// The deeper per-data-file check runs inside the `mutate` retry loop below
    /// and also handles mixed-format tables where `write_format` is Parquet but
    /// existing data files are not. See issue #102508.
    if (Poco::toLower(write_format) != "parquet")
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Iceberg DELETE and UPDATE are only supported for tables with Parquet data file format, but got {}",
            write_format);
}

namespace
{
/// Validates that the current snapshot can be mutated by ClickHouse. Iceberg
/// permits mixed-format tables, but ClickHouse mutations find the deleted rows by
/// their positions in Parquet data files. A format-version 2 snapshot must not contain
/// deletion vectors, which the position delete files written for it cannot replace. Called inside
/// the `mutate` retry loop so validation is bound to the exact metadata version
/// that will be written, closing the TOCTOU gap where a concurrent writer commits
/// incompatible files after a pre-check. See issue #102508 and the PR #105893 review.
/// Also collects the `truncate` values that position deletes take from their data files.
void validateSnapshotForMutation(
    Poco::JSON::Object::Ptr metadata,
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr context,
    LoggerPtr log,
    Int32 current_schema_id,
    bool allow_deletion_vectors,
    const Poco::JSON::Object::Ptr & partition_spec,
    RecordedTruncateValues & recorded_truncate_values,
    Int64 default_spec_id)
{
    if (!metadata->has(f_current_snapshot_id) || metadata->isNull(f_current_snapshot_id))
        return;
    Int64 current_snapshot_id = metadata->getValue<Int64>(f_current_snapshot_id);
    if (current_snapshot_id < 0)
        return;
    if (!metadata->has(f_snapshots))
        return;

    auto snapshots = metadata->getArray(f_snapshots);
    Poco::JSON::Object::Ptr current_snapshot;
    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        auto snapshot_obj = snapshots->getObject(static_cast<UInt32>(i));
        if (snapshot_obj->has(f_metadata_snapshot_id)
            && snapshot_obj->getValue<Int64>(f_metadata_snapshot_id) == current_snapshot_id)
        {
            current_snapshot = snapshot_obj;
            break;
        }
    }
    if (!current_snapshot || !current_snapshot->has(f_manifest_list))
        return;

    const auto spec_fields = partition_spec && partition_spec->has(f_fields) ? partition_spec->getArray(f_fields) : nullptr;
    auto is_current_spec_field = [&](const PartitionSpecsEntry & field)
    {
        if (!spec_fields || static_cast<size_t>(field.tuple_index) >= spec_fields->size())
            return false;
        const auto spec_field = spec_fields->getObject(static_cast<UInt32>(field.tuple_index));
        return spec_field->getValue<Int32>(f_source_id) == field.source_id
            && Poco::toLower(spec_field->getValue<String>(f_partition_transform)) == Poco::toLower(field.transform_name);
    };

    auto manifest_list_path = IcebergPathFromMetadata::deserialize(current_snapshot->getValue<String>(f_manifest_list));
    auto manifest_list_entries = getManifestList(object_storage, persistent_table_components, context, manifest_list_path, log);
    for (const auto & manifest_list_entry : manifest_list_entries)
    {
        auto files_handle = getManifestFileEntriesHandle(
            object_storage,
            persistent_table_components,
            context,
            log,
            manifest_list_entry,
            current_schema_id,
            metadata->getValue<Int32>(f_format_version),
            tryGetPartitionSpecs(metadata));
        const auto & data_files = files_handle.getFilesWithoutDeleted(FileContentType::DATA);

        /// Position deletes carry the default spec id, and readers apply them only to data files of the
        /// same spec id, even when another spec id has an identical layout. Deletion vectors are written
        /// under the spec id of their data file, so they are not affected.
        if (!allow_deletion_vectors && manifest_list_entry.partition_spec_id != default_spec_id && !data_files.empty())
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Cannot mutate an Iceberg table whose data was written under a partition spec other "
                "than the current default-spec-id {}: partition-spec evolution is not supported for mutations",
                default_spec_id);

        for (const auto & file_entry : data_files)
        {
            const String & file_format = file_entry->parsed_entry->file_format;
            if (Poco::toLower(file_format) != "parquet")
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Iceberg DELETE and UPDATE require all data files in the current snapshot to be Parquet, "
                    "but data file `{}` has format `{}`",
                    file_entry->parsed_entry->file_path_key.serialize(),
                    file_format);

            const auto & partition_value = file_entry->normalized_partition_key_value;
            for (const auto & partition_field : *file_entry->common_partition_specification)
            {
                const auto transform = parseTransformAndArgument(partition_field.transform_name);
                if (!transform || transform->transform_name != "icebergTruncate" || !transform->argument
                    || partition_field.tuple_index < 0 || static_cast<size_t>(partition_field.tuple_index) >= partition_value.size())
                    continue;

                const auto source = persistent_table_components.schema_processor->tryGetFieldCharacteristics(
                    current_schema_id, partition_field.source_id);
                if (!source)
                    continue;
                const WhichDataType source_type(removeNullable(source->type));
                if (!source_type.isInt32() && !source_type.isInt64())
                    continue;

                const auto & value = partition_value[partition_field.tuple_index];
                if (value.getType() != Field::Types::Int64)
                    continue;

                const Int64 recorded_value = value.safeGet<Int64>();
                if (source_type.isInt32()
                    && (recorded_value < std::numeric_limits<Int32>::min() || recorded_value > std::numeric_limits<Int32>::max()))
                    throw Exception(
                        ErrorCodes::NOT_IMPLEMENTED,
                        "Iceberg DELETE and UPDATE are not supported for this table: data file `{}` has `{}` partition value {}, "
                        "which does not fit the Iceberg `int` type (written by an older ClickHouse version). "
                        "Copy the rows into a new table to mutate them",
                        file_entry->parsed_entry->file_path_key.serialize(),
                        partition_field.partition_name,
                        recorded_value);

                /// The data file may predate an `int` -> `long` promotion, and Iceberg truncates an `int` in 32-bit arithmetic,
                /// so a `long` truncation of its rows may give another value.
                if (source_type.isInt64() && is_current_spec_field(partition_field))
                    recorded_truncate_values[file_entry->parsed_entry->file_path_key.serialize()].emplace_back(
                        partition_field.tuple_index, value);
            }
        }

        for (const auto & file_entry : files_handle.getFilesWithoutDeleted(FileContentType::POSITION_DELETE))
        {
            if (!allow_deletion_vectors && file_entry->parsed_entry->isDeletionVector())
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Iceberg DELETE and UPDATE are not supported for snapshots containing deletion vectors");
        }
    }
}
}

/// The partition source column that the UPDATE assigns, if any: such an UPDATE may move a row to another partition.
static std::optional<String> getAssignedPartitionColumn(const MutationCommand & command, const std::optional<ChunkPartitioner> & chunk_partitioner)
{
    if (!chunk_partitioner)
        return std::nullopt;

    const auto column_to_update = getColumnToUpdateExpression(*command.ast());
    for (const auto & column : chunk_partitioner->getColumns())
    {
        if (column_to_update.contains(column))
            return column;
    }
    return std::nullopt;
}

/// Both passes of such an UPDATE evaluate the condition, so it must select the same rows twice.
static void checkConditionOfTwoPassUpdate(
    const MutationCommand & command, const String & partition_column, StoragePtr storage_ptr, StorageMetadataPtr metadata, ContextPtr context)
{
    auto alter = command.ast();
    ASTPtr predicate(alter->predicate);
    if (astContainsSubquery(predicate))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Iceberg ALTER UPDATE of partition column {} does not support a condition that reads a table or a subquery",
            backQuote(partition_column));

    /// Resolved, because the determinism of some functions depends on their arguments (`arrayReduce` on its aggregate).
    auto condition = buildQueryTree(predicate->clone(), context);
    auto table_node = std::make_shared<TableNode>(storage_ptr, TableLockHolder{}, storage_ptr->getStorageSnapshot(metadata, context));
    QueryAnalyzer(/*only_analyze=*/ true).resolve(condition, table_node, context);
    if (containsNonDeterministicFunction(condition))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Iceberg ALTER UPDATE of partition column {} does not support a non-deterministic condition",
            backQuote(partition_column));
}

void mutate(
    const MutationCommands & commands,
    ContextPtr context,
    StoragePtr storage_ptr,
    StorageMetadataPtr storage_metadata,
    const StorageID & storage_id,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_table_components,
    const String & write_format,
    const std::optional<FormatSettings> & format_settings,
    std::shared_ptr<DataLake::ICatalog> catalog)
{
    validateMutationWriteFormat(write_format);

    auto common_path = persistent_table_components.table_path;
    if (!common_path.starts_with('/'))
        common_path = "/" + common_path;

    int max_retries = MAX_TRANSACTION_RETRIES;
    for (--max_retries; max_retries > 0; --max_retries)
    {
        auto log = getLogger("IcebergMutations");

        auto [last_version, metadata_path, compression_method, base_catalog_metadata_location] = getLatestMetadataFileAndVersionWithCatalog(
            object_storage,
            catalog,
            storage_id.getTableName(),
            persistent_table_components.table_path,
            data_lake_settings,
            persistent_table_components.metadata_cache,
            context,
            log.get(),
            persistent_table_components.table_uuid,
            persistent_table_components.metadata_compression_method);

        FileNamesGenerator filename_generator(
            persistent_table_components.path_resolver.getTableLocation(),
            /* use_uuid_in_metadata */ catalog != nullptr,
            CompressionMethod::None,
            write_format);
        filename_generator.setVersion(last_version + 1);
        filename_generator.setCompressionMethod(compression_method);

        auto metadata = deepCopy(getMetadataJSONObject(metadata_path, object_storage, persistent_table_components.metadata_cache, context, log, persistent_table_components.table_uuid));
        const bool write_statistics
            = shouldWriteIcebergTableStatisticsNdv(context, catalog) && canWriteIcebergTableStatisticsNdvOnCurrentSnapshot(metadata);

        const auto format_version = metadata->getValue<Int32>(f_format_version);
        if (format_version < 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mutations are supported only for Iceberg format-version 2 and later");
        persistent_table_components.schema_processor->registerMetadata(metadata);
        auto partition_spec_id = metadata->getValue<Int64>(Iceberg::f_default_spec_id);
        auto partitions_specs = metadata->getArray(Iceberg::f_partition_specs);
        Poco::JSON::Object::Ptr partititon_spec;
        for (size_t i = 0; i < partitions_specs->size(); ++i)
        {
            auto current_partition_spec = partitions_specs->getObject(static_cast<UInt32>(i));
            if (current_partition_spec->getValue<Int64>(Iceberg::f_spec_id) == partition_spec_id)
            {
                partititon_spec = current_partition_spec;
                break;
            }
        }

        auto current_schema_id = metadata->getValue<Int64>(Iceberg::f_current_schema_id);
        Poco::JSON::Object::Ptr current_schema;
        auto schemas = metadata->getArray(Iceberg::f_schemas);
        for (size_t i = 0; i < schemas->size(); ++i)
        {
            if (schemas->getObject(static_cast<UInt32>(i))->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
            {
                current_schema = schemas->getObject(static_cast<UInt32>(i));
            }
        }

        /// Reject a malformed table for every mutation kind before dereferencing current_schema.
        if (!current_schema)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg table metadata has no schema matching current-schema-id {}",
                current_schema_id);

        /// partititon_spec is dereferenced below for every mutation kind (UPDATE and DELETE).
        if (!partititon_spec)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg table metadata has no partition spec matching default-spec-id {}",
                partition_spec_id);

        /// The validation resolves source types in this schema, which a concurrent commit may have just added.
        persistent_table_components.schema_processor->addIcebergTableSchema(current_schema);

        /// Validate against the freshly-fetched snapshot. Bound to this exact
        /// metadata version, so a concurrent writer that commits non-Parquet
        /// data files between iterations is caught by the next retry.
        RecordedTruncateValues recorded_truncate_values;
        validateSnapshotForMutation(
            metadata,
            object_storage,
            persistent_table_components,
            context,
            log,
            static_cast<Int32>(current_schema_id),
            /* allow_deletion_vectors */ format_version >= 3,
            partititon_spec,
            recorded_truncate_values,
            partition_spec_id);

        TableStateSnapshot current_iceberg_snapshot;
        current_iceberg_snapshot.metadata_file_path = metadata_path;
        current_iceberg_snapshot.metadata_version = last_version;
        current_iceberg_snapshot.schema_id = static_cast<Int32>(current_schema_id);
        if (metadata->has(Iceberg::f_current_snapshot_id) && !metadata->isNull(Iceberg::f_current_snapshot_id))
        {
            Int64 snapshot_id_val = metadata->getValue<Int64>(Iceberg::f_current_snapshot_id);
            if (snapshot_id_val >= 0)
                current_iceberg_snapshot.snapshot_id = snapshot_id_val;
        }
        auto fresh_storage_metadata = std::make_shared<StorageInMemoryMetadata>(*storage_metadata);
        fresh_storage_metadata->setDataLakeTableState(DataLakeTableStateSnapshot{current_iceberg_snapshot});

        const auto sample_block = std::make_shared<const Block>(fresh_storage_metadata->getSampleBlock());

        /// UPDATE writes data files through the positional INSERT-sink mapping, and both UPDATE and
        /// DELETE build ChunkPartitioner from the current schema against this (possibly stale) header,
        /// so guard every mutation against stale-schema drift.
        validateInputSchemaMatchesCurrentIcebergSchema(
            persistent_table_components.schema_processor,
            current_schema,
            static_cast<Int32>(current_schema_id),
            sample_block->getNamesAndTypesList(),
            /*allow_missing_fields=*/false);

        std::optional<ChunkPartitioner> chunk_partitioner;
        if (partititon_spec->has(Iceberg::f_fields) && partititon_spec->getArray(Iceberg::f_fields)->size() > 0)
            chunk_partitioner = ChunkPartitioner(partititon_spec->getArray(Iceberg::f_fields), current_schema->getArray(Iceberg::f_fields), context, sample_block);

        if (format_version >= 3)
        {
            std::map<String, roaring::Roaring64Map> positions_by_data_file;
            UpdatedDataFiles updated_data_files;
            if (commands[0].type == MutationCommand::UPDATE)
            {
                updated_data_files = writeUpdatedDataFiles(
                    commands, context, fresh_storage_metadata, storage_ptr, object_storage, write_format, filename_generator,
                    persistent_table_components.path_resolver, format_settings, chunk_partitioner, current_schema, write_statistics,
                    /* preserve_row_lineage */ true, /* deleted_positions */ nullptr, recorded_truncate_values);
                positions_by_data_file = std::move(updated_data_files.replaced_positions);
            }
            else
            {
                positions_by_data_file = collectMatchedRowPositions(commands, context, fresh_storage_metadata, storage_ptr);
            }
            if (positions_by_data_file.empty())
                break;

            DeletionVectors deletion_vectors;
            try
            {
                deletion_vectors.plan = planDeletionVectors(
                    positions_by_data_file, metadata, object_storage, persistent_table_components, context,
                    static_cast<Int32>(current_schema_id), log);
                addPreviousDeletes(
                    deletion_vectors.plan, positions_by_data_file, object_storage, persistent_table_components.path_resolver,
                    format_settings, context);
                deletion_vectors.file = writeDeletionVectorsFile(
                    positions_by_data_file, filename_generator, persistent_table_components.path_resolver, object_storage, context);
            }
            catch (...)
            {
                removeWrittenFiles(updated_data_files.data_files, object_storage, persistent_table_components.path_resolver);
                throw;
            }

            if (!writeMetadataFiles(
                    /* delete_files */ {},
                    updated_data_files.data_files,
                    updated_data_files.sketches.get(),
                    write_statistics,
                    object_storage,
                    context,
                    filename_generator,
                    persistent_table_components.path_resolver,
                    data_lake_settings,
                    write_format,
                    catalog,
                    storage_id,
                    metadata,
                    base_catalog_metadata_location,
                    partititon_spec,
                    static_cast<Int32>(partition_spec_id),
                    chunk_partitioner,
                    addRowLineageColumns(sample_block),
                    &deletion_vectors,
                    persistent_table_components))
                continue;
            break;
        }

        const bool is_update = commands[0].type == MutationCommand::UPDATE;
        const auto assigned_partition_column = is_update ? getAssignedPartitionColumn(commands[0], chunk_partitioner) : std::nullopt;

        std::optional<DataFileWriteResultWithStats> delete_files;
        UpdatedDataFiles updated_data_files;
        if (is_update && !assigned_partition_column)
        {
            /// One pass, so the position deletes are exactly the rows it rewrites.
            DeletedPositionsByPartition deleted_positions;
            updated_data_files = writeUpdatedDataFiles(
                commands, context, fresh_storage_metadata, storage_ptr, object_storage, write_format, filename_generator,
                persistent_table_components.path_resolver, format_settings, chunk_partitioner, current_schema, write_statistics,
                /* preserve_row_lineage */ false, &deleted_positions, recorded_truncate_values);
            if (deleted_positions.empty())
                break;

            try
            {
                delete_files = uploadPositionDeleteFiles(
                    deleted_positions, context, object_storage, write_format, filename_generator,
                    persistent_table_components.path_resolver, format_settings);
            }
            catch (...)
            {
                removeWrittenFiles(updated_data_files.data_files, object_storage, persistent_table_components.path_resolver);
                throw;
            }
        }
        else
        {
            if (assigned_partition_column)
                checkConditionOfTwoPassUpdate(commands[0], *assigned_partition_column, storage_ptr, fresh_storage_metadata, context);

            delete_files = writePositionDeleteFiles(
                commands,
                context,
                fresh_storage_metadata,
                storage_ptr,
                object_storage,
                write_format,
                filename_generator,
                persistent_table_components.path_resolver,
                format_settings,
                chunk_partitioner,
                recorded_truncate_values);
            if (!delete_files)
                break;

            if (is_update)
            {
                try
                {
                    updated_data_files = writeUpdatedDataFiles(
                        commands, context, fresh_storage_metadata, storage_ptr, object_storage, write_format, filename_generator,
                        persistent_table_components.path_resolver, format_settings, chunk_partitioner, current_schema, write_statistics,
                        /* preserve_row_lineage */ false, /* deleted_positions */ nullptr, recorded_truncate_values);
                }
                catch (...)
                {
                    removeWrittenFiles(*delete_files, object_storage, persistent_table_components.path_resolver);
                    throw;
                }
            }
        }

        if (!writeMetadataFiles(
                *delete_files,
                updated_data_files.data_files,
                updated_data_files.sketches.get(),
                write_statistics,
                object_storage,
                context,
                filename_generator,
                persistent_table_components.path_resolver,
                data_lake_settings,
                write_format,
                catalog,
                storage_id,
                metadata,
                base_catalog_metadata_location,
                partititon_spec,
                static_cast<Int32>(partition_spec_id),
                chunk_partitioner,
                sample_block,
                /* deletion_vectors */ nullptr,
                persistent_table_components))
            continue;
        break;
    }

    /// The lookup at the start of each attempt may have cached the metadata version preceding the mutation.
    /// Invalidate it so that the next read sees the committed snapshot even with `iceberg_metadata_staleness_ms`.
    persistent_table_components.invalidateMetadataCache();

    if (max_retries == 0)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Too many unsuccessed retries to create iceberg snapshot");
}

/// Iceberg (`TableMetadata.Builder.build`) requires each source column of the default partition spec and of the default
/// sort order to be in `schema`; a `void` partition field, which format version 1 keeps for a removed field, needs none.
static std::optional<String> findFieldWithoutSourceColumn(const Poco::JSON::Object::Ptr & metadata, const Poco::JSON::Object::Ptr & schema)
{
    const auto columns = IcebergSchemaProcessor::collectIcebergPrimitiveTypesById(schema->getArray(Iceberg::f_fields));
    auto find_missing_source_id = [&](const Poco::JSON::Object::Ptr & field) -> std::optional<Int64>
    {
        if (field->has(Iceberg::f_source_id) && !columns.contains(field->getValue<Int64>(Iceberg::f_source_id)))
            return field->getValue<Int64>(Iceberg::f_source_id);
        if (const auto source_ids = field->getArray(Iceberg::f_source_ids))
            for (UInt32 i = 0; i < source_ids->size(); ++i)
                if (!columns.contains(source_ids->getElement<Int64>(i)))
                    return source_ids->getElement<Int64>(i);
        return std::nullopt;
    };

    if (metadata->has(Iceberg::f_partition_specs) && metadata->has(Iceberg::f_default_spec_id))
    {
        const auto default_spec_id = metadata->getValue<Int64>(Iceberg::f_default_spec_id);
        const auto specs = metadata->getArray(Iceberg::f_partition_specs);
        for (UInt32 i = 0; i < specs->size(); ++i)
        {
            const auto spec = specs->getObject(i);
            if (spec->getValue<Int64>(Iceberg::f_spec_id) != default_spec_id)
                continue;
            const auto fields = spec->getArray(Iceberg::f_fields);
            for (UInt32 j = 0; j < fields->size(); ++j)
            {
                const auto field = fields->getObject(j);
                if (Poco::toLower(field->getValue<String>(Iceberg::f_transform)) == "void")
                    continue;
                if (auto id = find_missing_source_id(field))
                    return fmt::format(
                        "the partition field '{}' of the default partition spec has no source column with field id {}",
                        field->getValue<String>(Iceberg::f_name), *id);
            }
        }
    }

    if (metadata->has(Iceberg::f_sort_orders) && metadata->has(Iceberg::f_default_sort_order_id))
        if (const auto fields = getDefaultSortOrderFields(metadata))
            for (UInt32 i = 0; i < fields->size(); ++i)
                if (auto id = find_missing_source_id(fields->getObject(i)))
                    return fmt::format("the default sort order has no source column with field id {}", *id);

    return std::nullopt;
}

void alter(
    const AlterCommands & params,
    ContextPtr context,
    const StorageID & storage_id,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_table_components,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog)
{
    if (params.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Params with size 1 is not supported");

    size_t i = 0;
    bool succeeded = false;
    while (i < MAX_TRANSACTION_RETRIES)
    {
        auto log = getLogger("IcebergMutations");
        auto [last_version, metadata_path, compression_method, base_catalog_metadata_location] = getLatestMetadataFileAndVersionWithCatalog(
            object_storage,
            catalog,
            storage_id.getTableName(),
            persistent_table_components.table_path,
            data_lake_settings,
            persistent_table_components.metadata_cache,
            context,
            log.get(),
            persistent_table_components.table_uuid,
            persistent_table_components.metadata_compression_method);

        FileNamesGenerator filename_generator(
            persistent_table_components.path_resolver.getTableLocation(),
            /* use_uuid_in_metadata */ catalog != nullptr,
            CompressionMethod::None,
            write_format);
        filename_generator.setVersion(last_version + 1);
        filename_generator.setCompressionMethod(compression_method);

        auto metadata = deepCopy(getMetadataJSONObject(metadata_path, object_storage, persistent_table_components.metadata_cache, context, log, persistent_table_components.table_uuid));

        /// `ignore` comes from ClickHouse's copy of the schema, which may lag other writers, so the latest one must agree.
        const auto & command = params[0];
        if (command.ignore)
        {
            const auto fields = getCurrentSchema(metadata)->getArray(Iceberg::f_fields);
            bool column_exists = false;
            for (UInt32 field_index = 0; field_index < fields->size() && !column_exists; ++field_index)
                column_exists = fields->getObject(field_index)->getValue<String>(Iceberg::f_name) == command.column_name;
            if (command.if_not_exists ? column_exists : !column_exists)
                return;
        }
        if (command.type == AlterCommand::Type::ADD_COLUMN && !command.data_type)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Data type have to be specified for column {} to add", backQuote(command.column_name));

        const auto previous_schema_id = metadata->getValue<Int32>(Iceberg::f_current_schema_id);

        auto metadata_json_generator = MetadataGenerator(metadata, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]);

        switch (params[0].type)
        {
            case AlterCommand::Type::ADD_COLUMN:
                metadata_json_generator.generateAddColumnMetadata(params[0].column_name, params[0].data_type);
                break;
            case AlterCommand::Type::DROP_COLUMN:
                if (params[0].clear)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Clear column is not supported for iceberg. Please use UPDATE instead");
                metadata_json_generator.generateDropColumnMetadata(params[0].column_name);
                break;
            case AlterCommand::Type::MODIFY_COLUMN:
                metadata_json_generator.generateModifyColumnMetadata(params[0].column_name, params[0].data_type);
                break;
            case AlterCommand::Type::RENAME_COLUMN:
                metadata_json_generator.generateRenameColumnMetadata(params[0].column_name, params[0].rename_to);
                break;
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown type of alter {}", params[0].type);
        }
        setFormatVersion1SchemaAndPartitionSpec(metadata);

        const auto new_schema_id = metadata->getValue<Int32>(Iceberg::f_current_schema_id);
        Poco::JSON::Object::Ptr new_schema;
        auto schemas = metadata->getArray(Iceberg::f_schemas);
        for (UInt32 schema_index = 0; schema_index < schemas->size(); ++schema_index)
        {
            if (schemas->getObject(schema_index)->getValue<Int32>(Iceberg::f_schema_id) == new_schema_id)
            {
                new_schema = schemas->getObject(schema_index);
                break;
            }
        }
        if (new_schema)
        {
            auto violation = IcebergSchemaProcessor::findSchemaViolation(*new_schema, /*is_table_schema=*/ true);
            if (!violation)
                violation = findFieldWithoutSourceColumn(metadata, new_schema);
            if (violation)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot alter the Iceberg table, its new schema would be invalid: {}", *violation);
        }

        auto metadata_info = filename_generator.generateMetadataPathWithInfo();
        const Int64 commit_timestamp = std::max<Int64>(
            metadata->getValue<Int64>(Iceberg::f_last_updated_ms),
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
        metadata->set(Iceberg::f_last_updated_ms, commit_timestamp);
        appendToMetadataLog(
            metadata,
            metadata_info.path.serialize(),
            commit_timestamp,
            context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]);

        std::string json_representation = stringifyJSON(metadata, 4);

        auto hint_path = filename_generator.generateVersionHint();

        const bool catalog_writes_metadata_file = catalog && catalog->isTransactional();
        if (!catalog_writes_metadata_file)
        {
            if (!writeMetadataFileAndVersionHint(
                    persistent_table_components.path_resolver,
                    metadata_info,
                    json_representation,
                    hint_path,
                    object_storage,
                    context,
                    data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint]))
            {
                ++i;
                continue;
            }
        }

        if (catalog)
        {
            auto catalog_filename = persistent_table_components.path_resolver.resolveForCatalog(metadata_info.path);
            const auto & [namespace_name, table_name] = DataLake::parseTableName(storage_id.getTableName());
            if (!catalog->updateSchema(namespace_name, table_name, catalog_filename, base_catalog_metadata_location, new_schema, previous_schema_id))
            {
                if (!catalog_writes_metadata_file)
                    removeRejectedMetadataFile(persistent_table_components.path_resolver, metadata_info, object_storage);
                ++i;
                continue;
            }
        }

        succeeded = true;
        break;
    }

    if (!succeeded)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Too many unsuccessed retries to alter iceberg table");

    /// Invalidate the metadata files cache so that subsequent operations on this table see the
    /// schema we just wrote. See `PersistentTableComponents::invalidateMetadataCache` for the
    /// rationale.
    persistent_table_components.invalidateMetadataCache();
}

#endif

}
