#include <algorithm>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Compression/CompressedReadBufferFromFile.h>
#include <Compression/CompressionFactory.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <Interpreters/Context.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MarkCache.h>
#include <Storages/MergeTree/MergeTreeDataPartWriterWide.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/ParallelSyncFiles.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/CurrentThread.h>
#include <Common/Logger.h>
#include <Common/SipHash.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/MemoryTracker.h>
#include <Common/FailPoint.h>
#include <IO/NullWriteBuffer.h>

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForSerializationSpills;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_FILE_NAME;
    extern const int FAULT_INJECTED;
    extern const int BAD_ARGUMENTS;
}

namespace FailPoints
{
    extern const char wide_part_writer_fail_in_add_streams[];
}

namespace
{
    constexpr auto DATA_FILE_EXTENSION = ".bin";
}

namespace
{

/// Every stream of a wide part preallocates two buffers of `max_compress_block_size`: the file buffer and
/// the compressor's block buffer. With one stream per column that is already `2 * max_compress_block_size`
/// per column reserved before a single byte is written, and every concurrent merge reserves it again. On a
/// large server that is noise; on a small one it is a large share of `max_server_memory_usage` and can be
/// what makes an `INSERT` fail with `MEMORY_LIMIT_EXCEEDED`. In that case write through adaptive buffers
/// instead: they start at `adaptive_write_buffer_initial_size` and double up to `max_compress_block_size`,
/// so only the streams that really write that much end up paying for it.
bool writeBuffersWouldTakeSignificantMemory(size_t num_streams, size_t max_compress_block_size, const MergeTreeWriterSettings & settings)
{
    const double ratio = static_cast<double>(settings.max_memory_ratio_to_activate_adaptive_write_buffer);
    if (ratio <= 0)
        return false;

    const Int64 memory_limit = total_memory_tracker.getHardLimit();
    if (memory_limit <= 0)
        return false;

    /// What this writer reserves: two buffers per stream.
    const double preallocated = static_cast<double>(num_streams) * 2 * static_cast<double>(max_compress_block_size);
    return preallocated >= static_cast<double>(memory_limit) * ratio;
}

/// Get granules for block using index_granularity
Granules getGranulesToWrite(const MergeTreeIndexGranularity & index_granularity, size_t block_rows, size_t current_mark, size_t rows_written_in_last_mark)
{
    if (current_mark >= index_granularity.getMarksCount())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Request to get granules from mark {} but index granularity size is {}",
                        current_mark, index_granularity.getMarksCount());

    Granules result;
    size_t current_row = 0;

    /// When our last mark is not finished yet and we have to write rows into it
    if (rows_written_in_last_mark > 0)
    {
        size_t rows_left_in_last_mark = index_granularity.getMarkRows(current_mark) - rows_written_in_last_mark;
        size_t rows_left_in_block = block_rows - current_row;
        result.emplace_back(Granule{
            .start_row = current_row,
            .rows_to_write = std::min(rows_left_in_block, rows_left_in_last_mark),
            .mark_number = current_mark,
            .mark_on_start = false, /// Don't mark this granule because we have already marked it
            .is_complete = (rows_left_in_block >= rows_left_in_last_mark),
        });
        current_row += result.back().rows_to_write;
        ++current_mark;
    }

    /// Calculating normal granules for block
    while (current_row < block_rows)
    {
        size_t expected_rows_in_mark = index_granularity.getMarkRows(current_mark);
        size_t rows_left_in_block  = block_rows - current_row;
        /// If we have less rows in block than expected in granularity
        /// save incomplete granule
        result.emplace_back(Granule{
            .start_row = current_row,
            .rows_to_write = std::min(rows_left_in_block, expected_rows_in_mark),
            .mark_number = current_mark,
            .mark_on_start = true,
            .is_complete = (rows_left_in_block >= expected_rows_in_mark),
        });
        current_row += result.back().rows_to_write;
        ++current_mark;
    }

    return result;
}

/// `rows_to_read` is an untrusted per-mark granularity and may be arbitrarily large, so read in
/// bounded batches rather than letting deserializeBinaryBulk resize the column to it up front.
ColumnPtr readColumnForValidation(const ISerialization & serialization, const IDataType & type, ReadBuffer & istr, size_t rows_to_read)
{
    static constexpr size_t max_rows_per_batch = 1ULL << 20;

    auto column = type.createColumn();
    size_t rows_left = rows_to_read;
    while (rows_left > 0 && !istr.eof())
    {
        size_t batch = std::min(rows_left, max_rows_per_batch);
        size_t size_before = column->size();
        serialization.deserializeBinaryBulk(*column, istr, batch, 0.0);
        rows_left -= batch;
        if (column->size() - size_before < batch) /// reached EOF mid-batch
            break;
    }
    return column;
}

}

MergeTreeDataPartWriterWide::MergeTreeDataPartWriterWide(
    const String & data_part_name_,
    const String & logger_name_,
    const SerializationByName & serializations_,
    MutableDataPartStoragePtr data_part_storage_,
    const MergeTreeIndexGranularityInfo & index_granularity_info_,
    const MergeTreeSettingsPtr & storage_settings_,
    const NamesAndTypesList & columns_list_,
    const StorageMetadataPtr & metadata_snapshot_,
    const std::vector<MergeTreeIndexPtr> & indices_to_recalc_,
    const String & marks_file_extension_,
    const CompressionCodecPtr & default_codec_,
    const MergeTreeWriterSettings & settings_,
    MergeTreeIndexGranularityPtr index_granularity_,
    WrittenOffsetSubstreams * written_offset_substreams_)
    : MergeTreeDataPartWriterOnDisk(
            data_part_name_, logger_name_, serializations_,
            data_part_storage_, index_granularity_info_, storage_settings_,
            columns_list_, metadata_snapshot_,
            indices_to_recalc_, marks_file_extension_,
            default_codec_, settings_, std::move(index_granularity_),
            written_offset_substreams_)
    , get_temporary_data_scope([this](const TemporaryDataScopeRequest & request) { return getTemporaryDataScope(request); })
{
    if (settings.save_marks_in_cache)
    {
        auto columns_vec = getColumnsToPrewarmMarks(*storage_settings, columns_list);
        columns_to_load_marks = NameSet(columns_vec.begin(), columns_vec.end());
    }
}

ISerialization::EnumerateStreamsSettings MergeTreeDataPartWriterWide::getEnumerateSettings(const MergeTreeWriterSettings & settings_)
{
    ISerialization::EnumerateStreamsSettings enumerate_settings;
    enumerate_settings.object_serialization_version = settings_.object_serialization_version;
    enumerate_settings.object_shared_data_serialization_version = settings_.object_shared_data_serialization_version;
    enumerate_settings.object_shared_data_buckets = settings_.object_shared_data_buckets;
    enumerate_settings.object_shared_data_target_chunk_rows = settings_.object_shared_data_target_chunk_rows;
    enumerate_settings.object_typed_shared_data_serialization_version = settings_.object_typed_shared_data_serialization_version;
    enumerate_settings.max_buckets_in_map = settings_.max_buckets_in_map;
    enumerate_settings.map_buckets_strategy = settings_.map_buckets_strategy;
    enumerate_settings.map_buckets_coefficient = settings_.map_buckets_coefficient;
    enumerate_settings.map_buckets_min_avg_size = settings_.map_buckets_min_avg_size;
    enumerate_settings.data_part_type = MergeTreeDataPartType::Wide;
    return enumerate_settings;
}

void MergeTreeDataPartWriterWide::initStreamsAndSubstreamsIfNeeded()
{
    initColumnsSubstreamsIfNeeded();
    initStreamsToOpenCount();
    initStreamsIfNeeded();

    chassert(column_streams.size() == *streams_to_open_in_part);
}

void MergeTreeDataPartWriterWide::initStreamsToOpenCount()
{
    if (streams_to_open_in_part)
        return;

    NameSet stream_names;
    for (size_t column_position = 0; column_position != columns_list.size(); ++column_position)
    {
        for (const auto & full_stream_name : columns_substreams.getColumnSubstreams(column_position))
        {
            String stream_name = replaceFileNameToHashIfNeeded(full_stream_name, *storage_settings, data_part_storage.get());
            /// Skip offset streams that has been written before (not using this object)
            if (written_offset_substreams && written_offset_substreams->contains(stream_name))
                continue;
            stream_names.insert(std::move(stream_name));
        }
    }

    streams_to_open_in_part = stream_names.size();
}

void MergeTreeDataPartWriterWide::addStreams(const NameAndTypePair & name_and_type)
{
    auto & resolved_streams = resolved_streams_by_column[name_and_type.name];

    const auto add_resolved_stream = [&](
        const String & full_stream_name, MergeTreeWriterStream * stream, const bool is_offsets, const UInt64 min_compress_block_size)
    {
        const ResolvedStream resolved_stream{.stream = stream, .is_offsets = is_offsets, .min_compress_block_size = min_compress_block_size};
        resolved_streams.push_back(resolved_stream);
        resolved_streams_by_full_name.emplace(full_stream_name, resolved_stream);
    };

    /// The column-level block sizes of a `Quantized` column are for its vectors; its other streams use the table-level ones.
    const auto * custom_serialization = name_and_type.type->getCustomSerialization();
    const bool is_quantized = custom_serialization && typeidEquals(typeid(*custom_serialization), typeid(SerializationQuantizedVector));

    const auto column_desc = metadata_snapshot->columns.tryGetColumnDescription(GetColumnsOptions(GetColumnsOptions::AllPhysical), name_and_type.getNameInStorage());

    UInt64 column_max_compress_block_size = 0;
    if (column_desc)
        if (const auto * value = column_desc->settings.tryGet("max_compress_block_size"))
            column_max_compress_block_size = value->safeGet<UInt64>();
    if (!column_max_compress_block_size)
        column_max_compress_block_size = settings.max_compress_block_size;
    /// Clamp to prevent absurd memory allocations from fuzzed or misconfigured column settings.
    column_max_compress_block_size = std::min<UInt64>(column_max_compress_block_size, MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE);
    const UInt64 table_max_compress_block_size = std::min<UInt64>(settings.max_compress_block_size, MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE);

    NameSet column_stream_names;
    auto & stream_names = getColumnStreamNames(name_and_type);

    ISerialization::StreamCallback callback = [&](const auto & substream_path)
    {
        chassert(!substream_path.empty());

        /// Don't create streams for ephemeral subcolumns that don't store any real data.
        if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
            return;

        auto full_stream_name = ISerialization::getFileNameForStream(name_and_type, substream_path, ISerialization::StreamFileNameSettings(*storage_settings));

        /// Types that are known only from the data, like the variants of `Dynamic`, are not checked for collisions
        /// at `CREATE`, and two streams of one column with the same file name would be written into one file.
        if (!column_stream_names.insert(full_stream_name).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Column '{} {}' has two streams with collision in file name {}",
                name_and_type.name, name_and_type.type->getName(), full_stream_name);

        String stream_name = replaceFileNameToHashIfNeeded(full_stream_name, *storage_settings, data_part_storage.get());

        if (const auto it = stream_name_to_full_name.find(stream_name);
            it != stream_name_to_full_name.end() && it->second != full_stream_name)
        {
            throw Exception(ErrorCodes::INCORRECT_FILE_NAME,
                "Stream with name {} already created (full stream name: {}). Current full stream name: {}."
                " It is a collision between a filename for one column and a hash of filename for another column or a bug",
                stream_name, it->second, full_stream_name);
        }

        const bool is_offsets = substream_path.back().type == ISerialization::Substream::ArraySizes;
        if (substream_path.back().type == ISerialization::Substream::StringLayout)
            stream_names.has_adaptive_strings = true;
        const bool use_column_block_sizes = !is_quantized || ISerialization::getArrayLevel(substream_path) > 0;
        const UInt64 min_compress_block_size
            = use_column_block_sizes ? getEffectiveMinCompressBlockSize(name_and_type) : settings.min_compress_block_size;

        /// Shared offsets for Nested type.
        if (const auto it = column_streams.find(stream_name); it != column_streams.end())
        {
            add_resolved_stream(full_stream_name, it->second.get(), is_offsets, min_compress_block_size);
            return;
        }

        /// Don't write offsets more than one time for Nested type in case elements of nested had been written separately, i.e. via Vertical merge.
        if (written_offset_substreams && is_offsets && written_offset_substreams->contains(stream_name))
        {
            written_before_full_names.insert(full_stream_name);
            return;
        }

        auto compression_codec = getSubstreamCodec(name_and_type, substream_path);

        if (!marks_compression_codec)
            marks_compression_codec = CompressionCodecFactory::instance().get(settings.marks_compression_codec);

        UInt64 max_compress_block_size = use_column_block_sizes ? column_max_compress_block_size : table_max_compress_block_size;

        /// A write buffer is allocated per stream below, and a single column can own thousands of
        /// streams (a Map with many buckets, a deeply nested Array or Tuple), so the threshold is
        /// compared against streams rather than columns.
        chassert(streams_to_open_in_part.has_value());
        WriteSettings query_write_settings = settings.query_write_settings;
        query_write_settings.use_adaptive_write_buffer =
            (settings.min_columns_to_activate_adaptive_write_buffer && *streams_to_open_in_part >= settings.min_columns_to_activate_adaptive_write_buffer)
            || (settings.use_adaptive_write_buffer_for_dynamic_subcolumns && ISerialization::isDynamicSubcolumn(substream_path, substream_path.size()))
            || writeBuffersWouldTakeSignificantMemory(*streams_to_open_in_part, max_compress_block_size, settings);
        query_write_settings.adaptive_write_buffer_initial_size = settings.adaptive_write_buffer_initial_size;

        /// Otherwise bytes of a single value will be split across two blocks and won't compress well.
        if (const auto & type = substream_path.back().data.type)
        {
            max_compress_block_size = roundCompressBlockSizeToWholeValues(max_compress_block_size, *type);
            query_write_settings.adaptive_write_buffer_initial_size
                = roundCompressBlockSizeToWholeValues(query_write_settings.adaptive_write_buffer_initial_size, *type);
        }

        fiu_do_on(FailPoints::wide_part_writer_fail_in_add_streams,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in Wide part writer addStreams");
        });

        if (settings.stream_base_manifest && claim_column_stream_bases)
            settings.stream_base_manifest->registerStreamBase(
                stream_name, {StreamBaseManifest::Kind::Column, name_and_type.name});

        const auto [stream_it, inserted] = column_streams.emplace(stream_name, std::make_unique<MergeTreeWriterStream>(
            stream_name,
            data_part_storage,
            stream_name,
            DATA_FILE_EXTENSION,
            stream_name,
            marks_file_extension,
            compression_codec,
            max_compress_block_size,
            marks_compression_codec,
            settings.marks_compress_block_size,
            query_write_settings));
        chassert(inserted);
        add_resolved_stream(full_stream_name, stream_it->second.get(), is_offsets, min_compress_block_size);

        if (columns_to_load_marks.contains(name_and_type.name))
            cached_marks.emplace(stream_name, std::make_unique<MarksInCompressedFile::PlainArray>());

        stream_name_to_full_name.emplace(stream_name, full_stream_name);
    };

    auto serialization = getSerialization(name_and_type.name);
    auto data = ISerialization::SubstreamData(serialization).withType(name_and_type.type).withColumn(block_sample.getByName(name_and_type.name).column);
    auto enumerate_settings = getEnumerateSettings(settings);
    serialization->enumerateStreams(enumerate_settings, callback, data);
}

MergeTreeDataPartWriterWide::ColumnStreamNames & MergeTreeDataPartWriterWide::getColumnStreamNames(const NameAndTypePair & column) const
{
    const auto [it, inserted] = stream_names_by_column.try_emplace(column.name);
    if (inserted)
    {
        it->second.column_name = &it->first;
        it->second.settings = ISerialization::StreamFileNameSettings(*storage_settings);
        it->second.prefix = ISerialization::getStreamFileNamePrefix(column.getNameInStorage(), it->second.settings);
    }
    return it->second;
}

const MergeTreeDataPartWriterWide::ResolvedStream * MergeTreeDataPartWriterWide::resolveStream(
    ColumnStreamNames & stream_names,
    const ISerialization::SubstreamPath & substream_path) const
{
    const bool is_regular = substream_path.size() == 1 && substream_path[0].type == ISerialization::Substream::Regular;
    if (is_regular && stream_names.regular_stream)
        return stream_names.regular_stream;

    auto & full_stream_name = full_stream_name_buffer;
    ISerialization::getFileNameForStream(stream_names.prefix, substream_path, stream_names.settings, full_stream_name);

    if (const auto it = resolved_streams_by_full_name.find(full_stream_name); it != resolved_streams_by_full_name.end())
    {
        if (is_regular)
            stream_names.regular_stream = &it->second;
        return &it->second;
    }

    if (written_before_full_names.contains(full_stream_name))
        return nullptr;

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Stream {} not found", full_stream_name);
}

const MergeTreeDataPartWriterWide::ResolvedStreams & MergeTreeDataPartWriterWide::getResolvedStreams(const String & column_name) const
{
    const auto it = resolved_streams_by_column.find(column_name);
    if (it == resolved_streams_by_column.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Streams of column {} are not initialized", column_name);

    return it->second;
}

ISerialization::OutputStreamGetter MergeTreeDataPartWriterWide::createStreamGetter(const NameAndTypePair & column,
    const WrittenOffsetSubstreams & offset_substreams) const
{
    return createStreamGetter(getColumnStreamNames(column), offset_substreams);
}

ISerialization::OutputStreamGetter MergeTreeDataPartWriterWide::createStreamGetter(ColumnStreamNames & stream_names,
    const WrittenOffsetSubstreams & offset_substreams) const
{
    return [&stream_names, &offset_substreams, this] (const ISerialization::SubstreamPath & substream_path) -> WriteBuffer *
    {
        /// Skip ephemeral subcolumns that don't store any real data.
        if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
            return nullptr;

        const auto * resolved_stream = resolveStream(stream_names, substream_path);
        if (!resolved_stream)
            return nullptr;

        /// Don't write offsets more than one time for Nested type.
        if (resolved_stream->is_offsets && offset_substreams.contains(resolved_stream->stream->escaped_column_name))
            return nullptr;

        return &resolved_stream->stream->compressed_hashing;
    };
}


void MergeTreeDataPartWriterWide::shiftCurrentMark(const Granules & granules_written)
{
    auto last_granule = granules_written.back();
    /// If we didn't finished last granule than we will continue to write it from new block
    if (!last_granule.is_complete)
    {
        if (settings.can_use_adaptive_granularity && settings.blocks_are_granules_size)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Incomplete granules are not allowed while blocks are granules size. "
                "Mark number {} (rows {}), rows written in last mark {}, rows to write in last mark from block {} (from row {}), "
                "total marks currently {}", last_granule.mark_number, index_granularity->getMarkRows(last_granule.mark_number),
                rows_written_in_last_mark, last_granule.rows_to_write, last_granule.start_row, index_granularity->getMarksCount());

        /// Shift forward except last granule
        setCurrentMark(getCurrentMark() + granules_written.size() - 1);
        bool still_in_the_same_granule = granules_written.size() == 1;
        /// We wrote whole block in the same granule, but didn't finished it.
        /// So add written rows to rows written in last_mark
        if (still_in_the_same_granule)
            rows_written_in_last_mark += last_granule.rows_to_write;
        else
            rows_written_in_last_mark = last_granule.rows_to_write;
    }
    else
    {
        setCurrentMark(getCurrentMark() + granules_written.size());
        rows_written_in_last_mark = 0;
    }
}

namespace
{

/// Every row holds the default of its type, so any permutation of the rows gives the same column.
/// For Nullable, the values under the NULLs must be defaults too.
bool isColumnOfTypeDefaults(const IColumn & column)
{
    if (column.isConst() || column.isSparse())
        return false;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
        return nullable->hasOnlyTypeDefaults() && isColumnOfTypeDefaults(nullable->getNestedColumn());
    if (typeid_cast<const ColumnLowCardinality *>(&column) || typeid_cast<const ColumnString *>(&column) || column.isFixedAndContiguous())
        return column.hasOnlyTypeDefaults();
    return false;
}

}

void MergeTreeDataPartWriterWide::write(const Block & block, const IColumnPermutation * permutation, Block * permuted_columns_cache)
{
    Block block_to_write = block;

    /// For some columns the set of streams may depend on the actual column data.
    /// For example: dynamic structure and statistics for JSON, Dynamic and Map (with adaptive number of buckets).
    /// We must ensure that all blocks will be written in the same set of streams, so we have to make some
    /// preparations to achieve it.
    prepareBlockForWriting(block_to_write);

    initStreamsAndSubstreamsIfNeeded();

    /// Fill index granularity for this block
    /// if it's unknown (in case of insert data or horizontal merge,
    /// but not in case of vertical part of vertical merge)
    if (compute_granularity)
    {
        size_t index_granularity_for_block = 0;
        if (auto constant_granularity = index_granularity->getConstantGranularity())
            index_granularity_for_block = *constant_granularity;
        else
            index_granularity_for_block = computeIndexGranularity(block_to_write);

        if (rows_written_in_last_mark > 0)
        {
            size_t rows_left_in_last_mark = index_granularity->getMarkRows(getCurrentMark()) - rows_written_in_last_mark;
            /// Previous granularity was much bigger than our new block's
            /// granularity let's adjust it, because we want add new
            /// heavy-weight blocks into small old granule.
            if (rows_left_in_last_mark > index_granularity_for_block)
            {
                /// We have already written more rows than granularity of our block.
                /// adjust last mark rows and flush to disk.
                if (rows_written_in_last_mark >= index_granularity_for_block)
                {
                    adjustLastMarkIfNeedAndFlushToDisk(rows_written_in_last_mark);
                }
                /// We still can write some rows from new block into previous granule. So the granule size will be block granularity size.
                else
                {
                    adjustLastMarkIfNeedAndFlushToDisk(index_granularity_for_block);
                }
            }
        }

        fillIndexGranularity(index_granularity_for_block, block_to_write.rows());
    }

    auto granules_to_write = getGranulesToWrite(*index_granularity, block_to_write.rows(), getCurrentMark(), rows_written_in_last_mark);

    WrittenOffsetSubstreams offset_substreams = written_offset_substreams ? *written_offset_substreams : WrittenOffsetSubstreams{};

    Block primary_key_block;
    if (settings.rewrite_primary_key)
        primary_key_block = getIndexBlockAndPermute(block, metadata_snapshot->getPrimaryKeyColumns(), permutation, permuted_columns_cache);

    Block skip_indexes_block = getIndexBlockAndPermute(block, getSkipIndicesColumns(), permutation, permuted_columns_cache);

    auto it = columns_list.begin();
    for (size_t i = 0; i < columns_list.size(); ++i, ++it)
    {
        auto & column = block_to_write.getByName(it->name);

        const auto kind_stack = getSerialization(it->name)->getKindStack();
        if (!ISerialization::hasKind(kind_stack, ISerialization::Kind::SPARSE))
            column.column = recursiveRemoveSparse(column.column);

        const bool sparse = kind_stack.back() == ISerialization::Kind::SPARSE;
        const bool only_type_defaults = (permutation || sparse) && isColumnOfTypeDefaults(*column.column);
        if (only_type_defaults && sparse)
        {
            /// Sparse serialization writes no value for this column: do not search every granule for one.
            auto all_defaults = ColumnSparse::create(column.column->cloneEmpty());
            all_defaults->insertManyDefaults(column.column->size());
            column.column = std::move(all_defaults);
        }

        if (permutation)
        {
            if (primary_key_block.has(it->name))
            {
                const auto & primary_column = *primary_key_block.getByName(it->name).column;
                writeColumn(*it, primary_column, offset_substreams, granules_to_write);
            }
            else if (skip_indexes_block.has(it->name))
            {
                const auto & index_column = *skip_indexes_block.getByName(it->name).column;
                writeColumn(*it, index_column, offset_substreams, granules_to_write);
            }
            else if (only_type_defaults)
            {
                writeColumn(*it, *column.column, offset_substreams, granules_to_write);
            }
            else
            {
                /// We rearrange the columns that are not included in the primary key here; Then the result is released - to save RAM.
                /// The permuted columns cache is populated above only with PK and skip-index columns
                /// (via `getIndexBlockAndPermute`), so by construction it cannot contain this column,
                /// and there is no point looking it up here.
                ColumnPtr permuted_column = column.column->permute(*permutation, 0);
                writeColumn(*it, *permuted_column, offset_substreams, granules_to_write);
            }
        }
        else
        {
            writeColumn(*it, *column.column, offset_substreams, granules_to_write);
        }
    }

    if (settings.rewrite_primary_key)
        calculateAndSerializePrimaryIndex(primary_key_block, granules_to_write);

    calculateAndSerializeSkipIndices(skip_indexes_block, granules_to_write);

    shiftCurrentMark(granules_to_write);
}

void MergeTreeDataPartWriterWide::writeSingleMark(const NameAndTypePair & name_and_type,
    const WrittenOffsetSubstreams & offset_substreams,
    size_t number_of_rows)
{
    StreamsWithMarks marks = getCurrentMarksForColumn(name_and_type, offset_substreams);
    for (const auto & mark : marks)
        flushMarkToFile(mark, number_of_rows);
}

void MergeTreeDataPartWriterWide::flushGranuleMarks(const StreamsWithMarks & marks, size_t mark_number)
{
    for (const auto & mark : marks)
    {
        size_t first = mark_number;
        if (!deferred_marks.empty())
        {
            if (auto it = deferred_marks.find(mark.stream); it != deferred_marks.end())
            {
                chassert(it->second <= mark_number);
                first -= it->second;
                deferred_marks.erase(it);
            }
        }

        for (size_t i = first; i <= mark_number; ++i)
            flushMarkToFile(mark, index_granularity->getMarkRows(i));
    }
}

void MergeTreeDataPartWriterWide::flushMarkToFile(const StreamAndMark & stream_with_mark, size_t rows_in_mark)
{
    auto & stream = *stream_with_mark.stream;
    WriteBuffer & marks_out = stream.compress_marks ? stream.marks_compressed_hashing : stream.marks_hashing;

    writeBinaryLittleEndian(stream_with_mark.mark.offset_in_compressed_file, marks_out);
    writeBinaryLittleEndian(stream_with_mark.mark.offset_in_decompressed_block, marks_out);

    if (settings.can_use_adaptive_granularity)
        writeBinaryLittleEndian(rows_in_mark, marks_out);

    if (auto it = cached_marks.find(stream.escaped_column_name); it != cached_marks.end())
        it->second->push_back(stream_with_mark.mark);
}

StreamsWithMarks MergeTreeDataPartWriterWide::getCurrentMarksForColumn(const NameAndTypePair & name_and_type,
    const WrittenOffsetSubstreams & offset_substreams)
{
    return getCurrentMarksForColumn(getResolvedStreams(name_and_type.name), offset_substreams);
}

MarkInCompressedFile MergeTreeDataPartWriterWide::ResolvedStream::currentMark() const
{
    /// Start the mark in the next block if this one already has enough data.
    if (stream->compressed_hashing.offset() >= min_compress_block_size)
        stream->compressed_hashing.next();

    return {stream->plain_hashing.count(), stream->compressed_hashing.offset()};
}

StreamsWithMarks MergeTreeDataPartWriterWide::getCurrentMarksForColumn(const ResolvedStreams & resolved_streams,
    const WrittenOffsetSubstreams & offset_substreams)
{
    StreamsWithMarks result;
    result.reserve(resolved_streams.size());

    for (const auto & resolved_stream : resolved_streams)
    {
        /// Don't write offsets more than one time for Nested type.
        if (resolved_stream.is_offsets && offset_substreams.contains(resolved_stream.stream->escaped_column_name))
            continue;

        result.push_back({resolved_stream.stream, resolved_stream.currentMark()});
    }

    return result;
}

void MergeTreeDataPartWriterWide::writeSingleGranule(
    const ISerialization & serialization,
    const ResolvedStreams & resolved_streams,
    const IColumn & column,
    const WrittenOffsetSubstreams & offset_substreams,
    ISerialization::SerializeBinaryBulkStatePtr & serialization_state,
    ISerialization::SerializeBinaryBulkSettings & serialize_settings,
    const Granule & granule)
{
    serialize_settings.granule_is_complete = granule.is_complete;
    serialization.serializeBinaryBulkWithMultipleStreams(column, granule.start_row, granule.rows_to_write, serialize_settings, serialization_state);

    /// So that instead of the marks pointing to the end of the compressed block, there were marks pointing to the beginning of the next one.
    for (const auto & resolved_stream : resolved_streams)
    {
        /// Don't write offsets more than one time for Nested type.
        if (resolved_stream.is_offsets && offset_substreams.contains(resolved_stream.stream->escaped_column_name))
            continue;

        resolved_stream.stream->compressed_hashing.nextIfAtEnd();
    }
}

ISerialization::SerializeBinaryBulkSettings MergeTreeDataPartWriterWide::getSerializationSettings() const
{
    ISerialization::SerializeBinaryBulkSettings serialize_settings;
    serialize_settings.data_part_type = MergeTreeDataPartType::Wide;
    serialize_settings.use_compact_variant_discriminators_serialization = settings.use_compact_variant_discriminators_serialization;
    serialize_settings.dynamic_serialization_version = settings.dynamic_serialization_version;
    serialize_settings.object_serialization_version = settings.object_serialization_version;
    serialize_settings.object_shared_data_serialization_version = settings.object_shared_data_serialization_version;
    serialize_settings.object_shared_data_buckets = settings.object_shared_data_buckets;
    serialize_settings.object_shared_data_target_chunk_rows = settings.object_shared_data_target_chunk_rows;
    serialize_settings.object_shared_data_max_paths_in_statistics = settings.object_shared_data_max_paths_in_statistics;
    serialize_settings.object_typed_shared_data_serialization_version = settings.object_typed_shared_data_serialization_version;
    serialize_settings.serialization_spill_max_bytes_to_buffer = settings.serialization_spill_max_bytes_to_buffer;
    serialize_settings.serialization_spill_buffered_bytes = serialization_spill_buffered_bytes;
    serialize_settings.serialization_spill_max_temporary_data_size = settings.serialization_spill_max_temporary_data_size;
    serialize_settings.serialization_spill_to_part_disk_only = settings.serialization_spill_to_part_disk_only;
    serialize_settings.serialization_spill_error_mode = settings.serialization_spill_error_mode;
    /// For the typed shared data nested in values, which is laid out like in Compact parts.
    serialize_settings.max_shared_typed_paths_to_store_separately_in_compact_parts
        = settings.max_shared_typed_paths_to_store_separately_in_compact_parts;
    serialize_settings.max_buckets_in_map = settings.max_buckets_in_map;
    serialize_settings.map_buckets_strategy = settings.map_buckets_strategy;
    serialize_settings.map_buckets_coefficient = settings.map_buckets_coefficient;
    serialize_settings.map_buckets_min_avg_size = settings.map_buckets_min_avg_size;
    serialize_settings.low_cardinality_max_dictionary_size = settings.low_cardinality_max_dictionary_size;
    serialize_settings.low_cardinality_use_single_dictionary_for_part = settings.low_cardinality_use_single_dictionary_for_part;
    serialize_settings.write_statistics = ISerialization::SerializeBinaryBulkSettings::StatisticsMode::SUFFIX;
    serialize_settings.min_compress_block_size = settings.min_compress_block_size;
    serialize_settings.get_temporary_data_scope = get_temporary_data_scope;
    return serialize_settings;
}

TemporaryDataOnDiskScopePtr MergeTreeDataPartWriterWide::getTemporaryDataScope(const TemporaryDataScopeRequest & request)
{
    auto [it, inserted] = temporary_data_scopes.try_emplace({request.placement, request.tag});
    auto & tagged = it->second;
    if (!inserted)
    {
        if (tagged.max_size != request.max_size || tagged.allowed_backends != request.allowed_backends
            || tagged.bytes_compressed != request.bytes_compressed || tagged.bytes_uncompressed != request.bytes_uncompressed)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The scope of temporary data with tag {} is requested with different limits", request.tag);
        if (auto scope = tagged.scope.lock())
            return scope;
    }

    auto scope = createTemporaryDataScope(request);
    tagged = {
        .scope = scope,
        .max_size = request.max_size,
        .allowed_backends = request.allowed_backends,
        .bytes_compressed = request.bytes_compressed,
        .bytes_uncompressed = request.bytes_uncompressed};
    return scope;
}

TemporaryDataOnDiskScopePtr MergeTreeDataPartWriterWide::createTemporaryDataScope(const TemporaryDataScopeRequest & request) const
{
    TemporaryDataMetrics metrics;
    metrics.current_metric = CurrentMetrics::TemporaryFilesForSerializationSpills;
    metrics.bytes_compressed = request.bytes_compressed;
    metrics.bytes_uncompressed = request.bytes_uncompressed;

    if (request.placement == TemporaryDataPlacement::PartDisk)
    {
        if (!settings.create_part_disk_temporary_data_scope)
            return nullptr;

        TemporaryDataOnDiskSettings scope_settings;
        scope_settings.max_size_on_disk = request.max_size;
        scope_settings.metrics = metrics;
        return settings.create_part_disk_temporary_data_scope(scope_settings);
    }

    if (!settings.temporary_data_scope
        || !request.allowed_backends.test(static_cast<size_t>(settings.temporary_data_scope->getBackend())))
        return nullptr;

    /// Built with the constructor, not `childScope`, which would copy the parent's limit.
    auto scope_settings = settings.temporary_data_scope->getSettings();
    scope_settings.max_size_on_disk = request.max_size;
    scope_settings.metrics = metrics;
    return std::make_shared<TemporaryDataOnDiskScope>(settings.temporary_data_scope, std::move(scope_settings));
}

ISerialization::SerializeBinaryBulkSettings MergeTreeDataPartWriterWide::getSerializationSettingsForColumn(
    const NameAndTypePair & name_and_type, const WrittenOffsetSubstreams & offset_substreams)
{
    auto & stream_names = getColumnStreamNames(name_and_type);
    if (!stream_names.min_compress_block_size)
        stream_names.min_compress_block_size = getEffectiveMinCompressBlockSize(name_and_type);

    auto serialize_settings = getSerializationSettings();
    serialize_settings.getter = createStreamGetter(stream_names, offset_substreams);
    serialize_settings.min_compress_block_size = *stream_names.min_compress_block_size;

    using MarkAction = ISerialization::SerializeBinaryBulkSettings::MarkAction;
    serialize_settings.adjust_mark = [this, &stream_names](const ISerialization::SubstreamPath & path, MarkAction action)
    {
        const auto * resolved = resolveStream(stream_names, path);
        chassert(resolved);
        auto & marks = last_non_written_marks.at(*stream_names.column_name);
        auto it = std::ranges::find(marks, resolved->stream, &StreamAndMark::stream);
        chassert(it != marks.end());
        if (action == MarkAction::Defer)
        {
            ++deferred_marks[resolved->stream];
            marks.erase(it);
        }
        else
            it->mark = resolved->currentMark();
    };
    serialize_settings.stream_mark_getter = [this, &stream_names](const ISerialization::SubstreamPath & substream_path) -> MarkInCompressedFile
    {
        const auto * resolved_stream = resolveStream(stream_names, substream_path);
        if (!resolved_stream)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Mark requested for an offsets stream of column {} written before this writer", *stream_names.column_name);

        return {resolved_stream->stream->plain_hashing.count(), resolved_stream->stream->compressed_hashing.offset()};
    };
    return serialize_settings;
}

void MergeTreeDataPartWriterWide::completeGranuleWithoutRows(bool final)
{
    const WrittenOffsetSubstreams dummy_substreams;
    const WrittenOffsetSubstreams & offset_substreams = written_offset_substreams ? *written_offset_substreams : dummy_substreams;
    Granule granule{.start_row = 0, .rows_to_write = 0, .mark_number = getCurrentMark(), .mark_on_start = false, .is_complete = true};

    for (const auto & name_and_type : columns_list)
    {
        /// Other serializers already finish their last granule in their suffix. Only the string
        /// writer may still need to change the pending mark before the suffix runs.
        if (final && !getColumnStreamNames(name_and_type).has_adaptive_strings)
            continue;
        const auto & column = *block_sample.getByName(name_and_type.name).column;
        granule.start_row = column.size();
        auto serialize_settings = getSerializationSettingsForColumn(name_and_type, offset_substreams);
        writeSingleGranule(
            *getSerialization(name_and_type.name), getResolvedStreams(name_and_type.name),
            column, offset_substreams, serialization_states.at(name_and_type.name), serialize_settings, granule);
    }
}

/// Column must not be empty. (column.size() !== 0)
void MergeTreeDataPartWriterWide::writeColumn(
    const NameAndTypePair & name_and_type,
    const IColumn & column,
    WrittenOffsetSubstreams & offset_substreams,
    const Granules & granules)
{
    if (granules.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty granules for column {}, current mark {}",
                        backQuoteIfNeed(name_and_type.name), getCurrentMark());

    const auto & [name, type] = name_and_type;
    auto [it, inserted] = serialization_states.emplace(name, nullptr);
    auto serialization = getSerialization(name_and_type.name);

    if (inserted)
    {
        auto serialize_settings = getSerializationSettings();
        serialize_settings.getter = createStreamGetter(name_and_type, offset_substreams);
        /// Use the sample column (from block_sample) for the state prefix because
        /// serializeBinaryBulkStatePrefix only reads column structure and statistics
        /// (not actual row data) to determine things like the number of Map buckets.
        /// block_sample always has statistics consistent with what was used in
        /// enumerateStreams (via addStreams), so using it here guarantees that the
        /// bucket count written to the prefix matches the streams that were created.
        serialization->serializeBinaryBulkStatePrefix(*block_sample.getByName(name).column, serialize_settings, it->second);
    }

    auto serialize_settings = getSerializationSettingsForColumn(name_and_type, offset_substreams);

    const auto & resolved_streams = getResolvedStreams(name);

    /// Some vector codecs (e.g., SZ3) used for compressing arrays like Array<Float> require the array
    /// dimension to be set before compression starts (for 1D arrays it's simply the length). The dimension
    /// is a property of the whole column, so compute it once here rather than rescanning the entire column
    /// on every granule below - the per-granule scan would make SZ3 writes O(rows * granules) in the
    /// insert/merge hot path. This must run before serializing any granule, because serialization may
    /// already fill a compressed buffer and trigger compression.
    for (const auto & resolved_stream : resolved_streams)
    {
        if (resolved_stream.is_offsets && offset_substreams.contains(resolved_stream.stream->escaped_column_name))
            continue;

        setVectorDimensionsIfNeeded(resolved_stream.stream->compressor.getCodec(), &column);
    }

    for (const auto & granule : granules)
    {
        CurrentThread::checkIfNotCancelled();

        data_written = true;

        if (granule.mark_on_start)
        {
            if (last_non_written_marks.contains(name))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "We have to add new mark for column, but already have non written mark. "
                                "Current mark {}, total marks {}, offset {}",
                                getCurrentMark(), index_granularity->getMarksCount(), rows_written_in_last_mark);
            last_non_written_marks[name] = getCurrentMarksForColumn(resolved_streams, offset_substreams);
        }

        writeSingleGranule(
            *serialization,
            resolved_streams,
            column,
            offset_substreams,
            it->second,
            serialize_settings,
            granule
        );

        if (granule.is_complete)
        {
            auto marks_it = last_non_written_marks.find(name);
            if (marks_it == last_non_written_marks.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "No mark was saved for incomplete granule for column {}", backQuoteIfNeed(name));

            flushGranuleMarks(marks_it->second, granule.mark_number);
            last_non_written_marks.erase(marks_it);
        }
    }

    for (const auto & resolved_stream : resolved_streams)
    {
        if (resolved_stream.is_offsets)
            offset_substreams.insert(resolved_stream.stream->escaped_column_name);
    }
}


void MergeTreeDataPartWriterWide::validateColumnOfFixedSize(const NameAndTypePair & name_type)
{
    const auto & [name, type] = name_type;
    const auto & serialization = getSerialization(name_type.name);

    if (!type->isValueRepresentedByNumber() || type->haveSubtypes() || serialization->getKindStack() != ISerialization::KindStack{ISerialization::Kind::DEFAULT})
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot validate column of non fixed type {}", type->getName());

    String stream_name = replaceFileNameToHashIfNeeded(escapeForFileName(name), *storage_settings, data_part_storage.get());
    String mrk_path = stream_name + marks_file_extension;
    String bin_path = stream_name + DATA_FILE_EXTENSION;

    /// Some columns may be removed because of ttl. Skip them.
    if (!getDataPartStorage().existsFile(mrk_path))
        return;

    auto mrk_file_in = getDataPartStorage().readFile(mrk_path, {}, std::nullopt);
    std::unique_ptr<ReadBuffer> mrk_in;
    if (index_granularity_info.mark_type.compressed)
        mrk_in = std::make_unique<CompressedReadBufferFromFile>(std::move(mrk_file_in));
    else
        mrk_in = std::move(mrk_file_in);

    DB::CompressedReadBufferFromFile bin_in(getDataPartStorage().readFile(bin_path, {}, std::nullopt), /* allow_different_codecs */ true);
    bool must_be_last = false;
    UInt64 offset_in_compressed_file = 0;
    UInt64 offset_in_decompressed_block = 0;
    UInt64 index_granularity_rows = index_granularity_info.fixed_index_granularity;

    size_t mark_num = 0;

    for (mark_num = 0; !mrk_in->eof(); ++mark_num)
    {
        if (mark_num > index_granularity->getMarksCount())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Incorrect number of marks in memory {}, on disk (at least) {}",
                            index_granularity->getMarksCount(), mark_num + 1);

        readBinaryLittleEndian(offset_in_compressed_file, *mrk_in);
        readBinaryLittleEndian(offset_in_decompressed_block, *mrk_in);
        if (settings.can_use_adaptive_granularity)
            readBinaryLittleEndian(index_granularity_rows, *mrk_in);
        else
            /// Non-adaptive mark files do not store per-mark row counts. The writer uses the
            /// in-memory `index_granularity` to determine how many rows belong to each mark,
            /// and `MergeTreeIndexGranularityConstant` allows the last data mark to have fewer
            /// rows than `fixed_index_granularity` (e.g. after `fixFromRowsCount` adjusts it
            /// during part loading). Read back the per-mark row count from the in-memory
            /// granularity rather than blindly assuming `fixed_index_granularity`, otherwise
            /// the comparison below would falsely fail for parts whose last mark is incomplete
            /// (issue #98585).
            index_granularity_rows = index_granularity->getMarkRows(mark_num);

        if (must_be_last)
        {
            if (index_granularity_rows != 0)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "We ran out of binary data but still have non empty mark #{} with rows number {}",
                                mark_num, index_granularity_rows);

            if (!mrk_in->eof())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Mark #{} must be last, but we still have some to read", mark_num);

            break;
        }

        if (index_granularity_rows == 0)
        {
            auto column = readColumnForValidation(*serialization, *type, bin_in, 1000000000);

            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Still have {} rows in bin stream, last mark #{}"
                            " index granularity size {}, last rows {}",
                            column->size(), mark_num, index_granularity->getMarksCount(), index_granularity_rows);
        }

        if (index_granularity_rows != index_granularity->getMarkRows(mark_num))
        {
            throw Exception(
                            ErrorCodes::LOGICAL_ERROR,
                            "Incorrect mark rows for part {} for mark #{}"
                            " (compressed offset {}, decompressed offset {}), in-memory {}, on disk {}, total marks {}",
                            getDataPartStorage().getFullPath(),
                            mark_num, offset_in_compressed_file, offset_in_decompressed_block,
                            index_granularity->getMarkRows(mark_num), index_granularity_rows,
                            index_granularity->getMarksCount());
        }

        auto column = readColumnForValidation(*serialization, *type, bin_in, index_granularity_rows);

        if (bin_in.eof())
        {
            must_be_last = true;
        }

        /// Now they must be equal
        if (column->size() != index_granularity_rows)
        {

            if (must_be_last)
            {
                /// The only possible mark after bin.eof() is final mark. When we
                /// cannot use adaptive granularity we cannot have last mark.
                /// So finish validation.
                if (!settings.can_use_adaptive_granularity)
                    break;

                /// If we don't compute granularity then we are not responsible
                /// for last mark (for example we mutating some column from part
                /// with fixed granularity where last mark is not adjusted)
                if (!compute_granularity)
                    continue;
            }

            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Incorrect mark rows for mark #{} (compressed offset {}, decompressed offset {}), "
                "actually in bin file {}, in mrk file {}, total marks {}",
                mark_num, offset_in_compressed_file, offset_in_decompressed_block, column->size(),
                index_granularity->getMarkRows(mark_num), index_granularity->getMarksCount());
        }
    }

    if (!mrk_in->eof())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Still have something in marks stream, last mark #{}"
                        " index granularity size {}, last rows {}",
                        mark_num, index_granularity->getMarksCount(), index_granularity_rows);
    if (!bin_in.eof())
    {
        auto column = readColumnForValidation(*serialization, *type, bin_in, 1000000000);

        throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Still have {} rows in bin stream, last mark #{}"
                            " index granularity size {}, last rows {}",
                            column->size(), mark_num, index_granularity->getMarksCount(), index_granularity_rows);
    }
}

void MergeTreeDataPartWriterWide::finalizeIndexGranularity()
{
    /// If no data was written, streams and columns substreams will be uninitialized, but we need them.
    claim_column_stream_bases = streams_initialized;
    initStreamsAndSubstreamsIfNeeded();
    if (rows_written_in_last_mark > 0)
    {
        if (settings.can_use_adaptive_granularity && settings.blocks_are_granules_size)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Incomplete granule is not allowed while blocks are granules size even for last granule. "
                            "Mark number {} (rows {}), rows written for last mark {}, total marks {}",
                            getCurrentMark(), index_granularity->getMarkRows(getCurrentMark()),
                            rows_written_in_last_mark, index_granularity->getMarksCount());

        adjustLastMarkIfNeedAndFlushToDisk(rows_written_in_last_mark, /*final=*/true);
    }

    /// Trailing empty granules have no next header. Take the payload position before the
    /// suffix writes the last dictionary, just like the marks of the granules that use it.
    for (const auto & [stream, count] : deferred_marks)
    {
        const StreamAndMark mark{stream, stream->getCurrentMark()};
        const size_t end = index_granularity->getMarksCountWithoutFinal();
        chassert(count <= end);
        for (size_t i = end - count; i < end; ++i)
            flushMarkToFile(mark, index_granularity->getMarkRows(i));
    }

    WrittenOffsetSubstreams dummy_offset_substreams;
    WrittenOffsetSubstreams & offset_substreams = written_offset_substreams ? *written_offset_substreams : dummy_offset_substreams;
    bool write_final_mark = (with_final_mark && data_written);
    {
        auto it = columns_list.begin();
        for (size_t i = 0; i < columns_list.size(); ++i, ++it)
        {
            if (!serialization_states.empty())
            {
                /// A suffix may write buffered data and take marks, so it needs the same settings as the data calls.
                auto serialize_settings = getSerializationSettingsForColumn(*it, offset_substreams);
                getSerialization(it->name)->serializeBinaryBulkStateSuffix(serialize_settings, serialization_states[it->name]);
            }

            if (write_final_mark)
                writeFinalMark(*it, offset_substreams);
        }
    }
}

void MergeTreeDataPartWriterWide::fillDataChecksums(MergeTreeDataPartChecksums & checksums, NameSet & checksums_to_remove)
{
    for (auto & [stream_name, stream] : column_streams)
    {
        /// Remove checksums for old stream name if file was
        /// renamed due to replacing the name to the hash of name.
        const auto & full_stream_name = stream_name_to_full_name.at(stream_name);
        if (stream_name != full_stream_name)
        {
            checksums_to_remove.insert(full_stream_name + stream->data_file_extension);
            checksums_to_remove.insert(full_stream_name + stream->marks_file_extension);
        }

        stream->preFinalize();
        stream->addToChecksums(checksums, true);
    }
}

void MergeTreeDataPartWriterWide::finishDataSerialization(bool sync)
{
    for (auto & stream : column_streams)
        stream.second->finalize();

    if (sync)
    {
        std::vector<const MergeTreeWriterStream *> streams_to_sync;
        streams_to_sync.reserve(column_streams.size());
        for (const auto & stream : column_streams)
            streams_to_sync.push_back(stream.second.get());
        parallelSyncFiles(streams_to_sync);
    }

    resolved_streams_by_column.clear();
    stream_names_by_column.clear();
    resolved_streams_by_full_name.clear();
    written_before_full_names.clear();
    column_streams.clear();
    serialization_states.clear();

#ifndef NDEBUG
    /// Heavy weight validation of written data. Checks that we are able to read
    /// data according to marks. Otherwise throws LOGICAL_ERROR (equal to abort in debug mode)
    for (const auto & column : columns_list)
    {
        if (column.type->isValueRepresentedByNumber()
            && !column.type->haveSubtypes()
            && getSerialization(column.name)->getKindStack() == ISerialization::KindStack{ISerialization::Kind::DEFAULT})
        {
            validateColumnOfFixedSize(column);
        }
    }
#endif

}

void MergeTreeDataPartWriterWide::fillChecksums(MergeTreeDataPartChecksums & checksums, NameSet & checksums_to_remove)
{
    // If we don't have anything to write, skip finalization.
    if (!columns_list.empty())
        fillDataChecksums(checksums, checksums_to_remove);

    if (settings.rewrite_primary_key)
        fillPrimaryIndexChecksums(checksums);

    fillSkipIndicesChecksums(checksums);
}

void MergeTreeDataPartWriterWide::finish(bool sync)
{
    // If we don't have anything to write, skip finalization.
    if (!columns_list.empty())
        finishDataSerialization(sync);

    if (settings.rewrite_primary_key)
        finishPrimaryIndexSerialization(sync);

    finishSkipIndicesSerialization(sync);
}

void MergeTreeDataPartWriterWide::cancel() noexcept
{
    for (auto & stream : column_streams)
        if (stream.second)
            stream.second->cancel();

    resolved_streams_by_column.clear();
    stream_names_by_column.clear();
    resolved_streams_by_full_name.clear();
    written_before_full_names.clear();
    column_streams.clear();
    serialization_states.clear();

    Base::cancel();
}

void MergeTreeDataPartWriterWide::writeFinalMark(const NameAndTypePair & name_and_type,
    WrittenOffsetSubstreams & offset_substreams)
{
    writeSingleMark(name_and_type, offset_substreams, 0);

    /// Memorize information about offsets
    for (const auto & resolved_stream : getResolvedStreams(name_and_type.name))
    {
        if (resolved_stream.is_offsets)
            offset_substreams.insert(resolved_stream.stream->escaped_column_name);
    }
}

void MergeTreeDataPartWriterWide::fillIndexGranularity(size_t index_granularity_for_block, size_t rows_in_block)
{
    if (getCurrentMark() < index_granularity->getMarksCount() && getCurrentMark() != index_granularity->getMarksCount() - 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to add marks, while current mark {}, but total marks {}",
                        getCurrentMark(), index_granularity->getMarksCount());

    size_t index_offset = 0;
    if (rows_written_in_last_mark != 0)
        index_offset = index_granularity->getLastMarkRows() - rows_written_in_last_mark;

    fillIndexGranularityForWidePart(*index_granularity, index_offset, index_granularity_for_block, rows_in_block);
}


void MergeTreeDataPartWriterWide::adjustLastMarkIfNeedAndFlushToDisk(size_t new_rows_in_last_mark, bool final)
{
    /// We don't want to split already written granules to smaller
    if (rows_written_in_last_mark > new_rows_in_last_mark)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Tryin to make mark #{} smaller ({} rows) then it already has {}",
                        getCurrentMark(), new_rows_in_last_mark, rows_written_in_last_mark);

    /// We can adjust marks only if we computed granularity for blocks.
    /// Otherwise we cannot change granularity because it will differ from
    /// other columns
    if (compute_granularity && settings.can_use_adaptive_granularity)
    {
        if (getCurrentMark() != index_granularity->getMarksCount() - 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Non last mark {} (with {} rows) having rows offset {}, total marks {}",
                            getCurrentMark(), index_granularity->getMarkRows(getCurrentMark()),
                            rows_written_in_last_mark, index_granularity->getMarksCount());

        index_granularity->adjustLastMark(new_rows_in_last_mark);
    }

    /// Last mark should be filled, otherwise it's a bug
    if (last_non_written_marks.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No saved marks for last mark {} having rows offset {}, total marks {}",
                        getCurrentMark(), rows_written_in_last_mark, index_granularity->getMarksCount());

    if (rows_written_in_last_mark == new_rows_in_last_mark)
    {
        /// A buffered granule can close the previous dictionary. Resolve its payload marks before
        /// writing any marks to disk, including for the final partial granule.
        completeGranuleWithoutRows(final);
        for (const auto & [name, marks] : last_non_written_marks)
            flushGranuleMarks(marks, getCurrentMark());

        last_non_written_marks.clear();

        if (compute_granularity && settings.can_use_adaptive_granularity)
        {
            /// Also we add mark to each skip index because all of them
            /// already accumulated all rows from current adjusting mark
            for (size_t i = 0; i < skip_indices.size(); ++i)
                ++skip_index_accumulated_marks[i];

            /// This mark completed, go further
            setCurrentMark(getCurrentMark() + 1);
            /// Without offset
            rows_written_in_last_mark = 0;
        }
    }
}

}
