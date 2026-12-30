#include <Storages/ObjectStorage/DataLakes/Iceberg/MultipleFileWriter.h>

#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <IO/WriteBufferFromFileBase.h>


namespace DB
{

#if USE_AVRO

static std::vector<Int64> fieldIdsOfWrittenColumns(const ColumnMapper & mapper, const Block & written_block)
{
    const auto & field_id_by_name = mapper.getStorageColumnEncoding();
    std::vector<Int64> field_ids;
    field_ids.reserve(written_block.columns());
    for (const auto & column : written_block)
    {
        validateIcebergFieldIds(column.type, column.name, field_id_by_name);
        field_ids.push_back(field_id_by_name.find(column.name)->second);
    }
    return field_ids;
}

DataFileUploads::DataFileUploads(size_t max_files_in_upload_)
    : max_files_in_upload(max_files_in_upload_)
{
}

void DataFileUploads::add(std::unique_ptr<WriteBufferFromFileBase> && buffer)
{
    buffers.push_back(std::move(buffer));
    finalizeUntilAtMost(max_files_in_upload);
}

void DataFileUploads::finalize()
{
    finalizeUntilAtMost(0);
}

void DataFileUploads::cancel() noexcept
{
    for (auto & buffer : buffers)
        buffer->cancel();
    buffers.clear();
}

void DataFileUploads::finalizeUntilAtMost(size_t max_files)
{
    while (buffers.size() > max_files)
    {
        auto buffer = std::move(buffers.front());
        buffers.pop_front();
        buffer->finalize();
    }
}

MultipleFileWriter::MultipleFileWriter(
    UInt64 max_data_file_num_rows_,
    UInt64 max_data_file_num_bytes_,
    Poco::JSON::Array::Ptr schema_,
    FileNamesGenerator & filename_generator_,
    DataFileUploads & data_file_uploads_,
    std::shared_ptr<const Iceberg::IcebergPathResolver> path_resolver_,
    ObjectStoragePtr object_storage_,
    ContextPtr context_,
    const std::optional<FormatSettings> & format_settings_,
    const String & write_format_,
    SharedHeader sample_block_)
    : max_data_file_num_rows(max_data_file_num_rows_)
    , max_data_file_num_bytes(max_data_file_num_bytes_)
    , column_mapper(Iceberg::createColumnMapperFromFields(schema_))
    , required_field_ids(DataFileStatistics::getRequiredFieldIds(schema_))
    , filename_generator(filename_generator_)
    , data_file_uploads(data_file_uploads_)
    , path_resolver(std::move(path_resolver_))
    , object_storage(object_storage_)
    , context(context_)
    , format_settings(format_settings_)
    , write_format(std::move(write_format_))
    , sample_block(std::move(sample_block_))
{
}

void MultipleFileWriter::startNewFile()
{
    if (buffer)
        finalize();

    current_file_stats = std::make_shared<DataFileStatistics>(fieldIdsOfWrittenColumns(*column_mapper, *sample_block), required_field_ids);
    current_file_num_rows = 0;
    auto metadata_path = filename_generator.generateDataFileName();
    auto storage_path = path_resolver->resolve(metadata_path);

    data_file_names.push_back(metadata_path);
    buffer = object_storage->writeObject(
        StoredObject(storage_path), WriteMode::Rewrite, std::nullopt, DBMS_DEFAULT_BUFFER_SIZE, context->getWriteSettings());

    if (format_settings)
    {
        format_settings->parquet.write_page_index = true;
        format_settings->parquet.bloom_filter_push_down = true;
        format_settings->parquet.filter_push_down = true;
    }

    /// The Parquet writer writes a row group to the file only when the row group is complete, so the size of the file,
    /// which `consume` compares with the limit, does not grow until then. A row group bigger than the limit would make
    /// a file never cut: with the default `output_format_parquet_row_group_size_bytes` (512 MiB before compression),
    /// the limit would be ignored for all smaller files.
    FormatSettings file_format_settings = format_settings ? *format_settings : getFormatSettings(context);
    file_format_settings.parquet.row_group_bytes = std::min(file_format_settings.parquet.row_group_bytes, max_data_file_num_bytes);
    Iceberg::useUTCForORCTimestamps(file_format_settings);

    /// The ORC String/FixedString logical-type handling lives in ORCBlockOutputFormat, keyed on
    /// the column mapper, so it covers the compaction/mutation rewrite paths too.
    FormatFilterInfoPtr format_filter_info = std::make_shared<FormatFilterInfo>(nullptr, context, column_mapper, nullptr, nullptr);
    /// Not `getOutputFormatParallelIfPossible`: `ParallelFormattingOutputFormat` writes to `buffer` from its own thread,
    /// and `consume` reads `buffer->count()` to cut the file. The Iceberg data file formats are not formatted
    /// in parallel anyway: the Parquet writer encodes row groups in parallel itself and writes them on the calling thread.
    output_format = FormatFactory::instance().getOutputFormat(
        write_format, *buffer, *sample_block, context, file_format_settings, format_filter_info);
}

void MultipleFileWriter::consume(const Chunk & chunk)
{
    /// The size limit is compared against the bytes written to the current file so far, that is, the compressed size,
    /// the same measure as `file_size_in_bytes` in the manifest, which the compaction uses to select its input files.
    /// Comparing it against the uncompressed size makes the files smaller than the target by the compression ratio,
    /// and the output of the compaction is selected by the compaction again. The file can exceed the limit
    /// by what the output format has not written yet, an incomplete Parquet row group.
    ///
    /// The Parquet row groups that are being encoded in background threads are written to the file later. If they can
    /// make the file reach the limit, wait for them, otherwise where the file is cut depends on how fast the encoding goes.
    /// Their size is estimated by their memory and the compression ratio of the row groups already written to this file,
    /// or of the previous file before the first one is written. Estimating by the memory alone would wait for every row
    /// group whose memory reaches the limit, and `startNewFile` makes a row group of the size of the limit at most, so data
    /// that compresses well would be encoded one row group at a time. The estimate is not an upper bound: the row groups
    /// in flight can take more than the written ones did, e.g. when the data turns less compressible, and in the first
    /// file a column can encode bigger than its memory, e.g. with a dictionary of many distinct values. Then the file can
    /// still exceed the limit, by at most the row groups in flight. Always waiting would be exact, but would leave one
    /// row group in flight, encoded in parallel only across its columns.
    if (output_format
        && buffer->count() + output_format->getPendingDataBytes(previous_file_size_to_memory_ratio) >= max_data_file_num_bytes)
        output_format->writePendingData();

    if (!current_file_num_rows || *current_file_num_rows >= max_data_file_num_rows || buffer->count() >= max_data_file_num_bytes)
    {
        startNewFile();
    }
    output_format->write(sample_block->cloneWithColumns(chunk.getColumns()));
    output_format->flush();
    *current_file_num_rows += chunk.getNumRows();
    current_file_chunk_bytes += chunk.allocatedBytes();
    current_file_stats->update(chunk);
}

void MultipleFileWriter::finalize()
{
    output_format->flush();
    output_format->finalize();

    auto column_sizes_on_disk = output_format->getColumnSizesOnDisk();
    if (current_file_stats)
    {
        current_file_stats->addColumnSizesOnDisk(column_sizes_on_disk, *sample_block);
        current_file_stats->setSplitOffsets(output_format->getRowGroupOffsets());
    }

    /// A finished format can still hold resources: a Parquet one keeps its idle encoder threads.
    output_format.reset();

    /// Read before `preFinalize`: the S3 and Azure buffers move their unflushed tail out of `count` there.
    UInt64 file_bytes = buffer->count();
    total_bytes += file_bytes;

    if (current_file_chunk_bytes)
        previous_file_size_to_memory_ratio = static_cast<double>(file_bytes) / static_cast<double>(current_file_chunk_bytes);
    current_file_chunk_bytes = 0;

    if (current_file_stats)
        completed_file_stats.push_back(std::move(current_file_stats));
    data_file_byte_counts.push_back(file_bytes);
    data_file_row_counts.push_back(current_file_num_rows.value_or(0));

    buffer->preFinalize();
    data_file_uploads.add(std::move(buffer));
}

void MultipleFileWriter::release()
{
    output_format.reset();
    buffer.reset();
}

void MultipleFileWriter::cancel()
{
    cancelled = true;
    if (output_format)
        output_format->cancel();
    if (buffer)
        buffer->cancel();
}

void MultipleFileWriter::clearAllDataFiles() const
{
    for (const auto & metadata_path : data_file_names)
        object_storage->removeObjectIfExists(StoredObject(path_resolver->resolve(metadata_path)));
}

UInt64 MultipleFileWriter::getResultBytes() const
{
    return total_bytes;
}

#endif

}
