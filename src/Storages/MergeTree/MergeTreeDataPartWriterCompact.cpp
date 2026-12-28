#include <Columns/ColumnAggregateFunction.h>
#include <Compression/CompressionFactory.h>
#include <Storages/MergeTree/MergeTreeDataPartWriterCompact.h>
#include <Storages/MergeTree/MergeTreeDataPartCompact.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ParallelSyncFiles.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Formats/MarkInCompressedFile.h>
#include <IO/NullWriteBuffer.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/SipHash.h>

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool compress_per_column_in_compact_parts;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int FAULT_INJECTED;
    extern const int BAD_ARGUMENTS;
}

namespace FailPoints
{
    extern const char compact_part_writer_fail_in_add_streams[];
}

MergeTreeDataPartWriterCompact::MergeTreeDataPartWriterCompact(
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
    MergeTreeIndexGranularityPtr index_granularity_)
    : MergeTreeDataPartWriterOnDisk(
        data_part_name_, logger_name_, serializations_,
        data_part_storage_, index_granularity_info_, storage_settings_,
        columns_list_, metadata_snapshot_,
        indices_to_recalc_, marks_file_extension_,
        default_codec_, settings_, std::move(index_granularity_),
        static_cast<WrittenOffsetSubstreams *>(nullptr))
    , plain_file(getDataPartStorage().writeFile(
            MergeTreeDataPartCompact::DATA_FILE_NAME_WITH_EXTENSION,
            settings.max_compress_block_size,
            settings_.query_write_settings))
    , plain_hashing(*plain_file)
{
    marks_file = getDataPartStorage().writeFile(
            MergeTreeDataPartCompact::DATA_FILE_NAME + marks_file_extension_,
            4096,
            settings_.query_write_settings);

    marks_file_hashing = std::make_unique<HashingWriteBuffer>(*marks_file);

    if (index_granularity_info.mark_type.compressed)
    {
        marks_compressor = std::make_unique<CompressedWriteBuffer>(
            *marks_file_hashing,
             CompressionCodecFactory::instance().get(settings_.marks_compression_codec),
            settings_.marks_compress_block_size);

        marks_source_hashing = std::make_unique<HashingWriteBuffer>(*marks_compressor);
    }

    if (settings.save_marks_in_cache)
        cached_marks[MergeTreeDataPartCompact::DATA_FILE_NAME] = std::make_unique<MarksInCompressedFile::PlainArray>();
}

void MergeTreeDataPartWriterCompact::addStreams(const NameAndTypePair & name_and_type)
{
    NameSet column_stream_names;

    ISerialization::StreamCallback callback = [&](const auto & substream_path)
    {
        chassert(!substream_path.empty());
        String stream_name = ISerialization::getFileNameForStream(name_and_type, substream_path, ISerialization::StreamFileNameSettings(*storage_settings));

        /// Types that are known only from the data, like the variants of `Dynamic`, are not checked for collisions
        /// at `CREATE`, and two streams of one column with the same name would share marks in `data.bin`.
        /// Ephemeral subcolumns store no data, so they cannot collide.
        if (!ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()) && !column_stream_names.insert(stream_name).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Column '{} {}' has two streams with collision in file name {}",
                name_and_type.name, name_and_type.type->getName(), stream_name);

        /// Shared offsets for Nested type.
        if (compressed_streams.contains(stream_name))
            return;

        auto compression_codec = getSubstreamCodec(name_and_type, substream_path);

        UInt64 codec_id = compression_codec->getHash();
        /// Codecs that need the vector dimension upfront (e.g. SZ3) keep per-stream state in the codec
        /// object, so they must not be shared between streams. Make the key unique per stream so that
        /// every such stream gets its own codec instance, while still being tracked for finalize/cancel.
        if (compression_codec->needsVectorDimensionUpfront())
        {
            SipHash codec_hash;
            codec_hash.update(codec_id);
            codec_hash.update(stream_name.data(), stream_name.size());
            codec_id = codec_hash.get64();
        }
        /// Exception safety: if `make_shared` throws, the map is not modified, avoiding null entries in `cancel`.
        auto it = streams_by_codec.find(codec_id);
        if (it == streams_by_codec.end())
        {
            fiu_do_on(FailPoints::compact_part_writer_fail_in_add_streams,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in Compact part writer addStreams");
            });
            it = streams_by_codec.emplace(codec_id, std::make_shared<CompressedStream>(plain_hashing, compression_codec)).first;
        }

        compressed_streams.emplace(stream_name, it->second);
    };

    ISerialization::EnumerateStreamsSettings enumerate_settings;
    enumerate_settings.use_specialized_prefixes_and_suffixes_substreams = true;
    enumerate_settings.object_serialization_version = settings.object_serialization_version;
    enumerate_settings.object_shared_data_serialization_version = settings.object_shared_data_serialization_version;
    enumerate_settings.object_shared_data_buckets = settings.object_shared_data_buckets;
    enumerate_settings.object_shared_data_target_chunk_rows = settings.object_shared_data_target_chunk_rows;
    enumerate_settings.max_buckets_in_map = settings.max_buckets_in_map;
    enumerate_settings.map_buckets_strategy = settings.map_buckets_strategy;
    enumerate_settings.map_buckets_coefficient = settings.map_buckets_coefficient;
    enumerate_settings.map_buckets_min_avg_size = settings.map_buckets_min_avg_size;
    enumerate_settings.max_shared_typed_paths_to_store_separately_in_compact_parts
        = settings.max_shared_typed_paths_to_store_separately_in_compact_parts;
    enumerate_settings.data_part_type = MergeTreeDataPartType::Compact;
    auto serialization = getSerialization(name_and_type.name);
    auto substream_data = ISerialization::SubstreamData(serialization).withType(name_and_type.type).withColumn(block_sample.getByName(name_and_type.name).column);
    serialization->enumerateStreams(enumerate_settings, callback, substream_data);
}

namespace
{

/// Get granules for block using index_granularity
Granules getGranulesToWrite(const MergeTreeIndexGranularity & index_granularity, size_t block_rows, size_t current_mark, bool last_block)
{
    if (current_mark >= index_granularity.getMarksCount())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Request to get granules from mark {} but index granularity size is {}",
                        current_mark, index_granularity.getMarksCount());

    Granules result;
    size_t current_row = 0;
    while (current_row < block_rows)
    {
        size_t expected_rows_in_mark = index_granularity.getMarkRows(current_mark);
        size_t rows_left_in_block = block_rows - current_row;
        if (rows_left_in_block < expected_rows_in_mark && !last_block)
        {
            /// Invariant: we always have equal amount of rows for block in compact parts because we accumulate them in buffer.
            /// The only exclusion is the last block, when we cannot accumulate more rows.
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Required to write {} rows, but only {} rows was written for the non last granule",
                            expected_rows_in_mark, rows_left_in_block);
        }

        result.emplace_back(Granule{
            .start_row = current_row,
            .rows_to_write = std::min(rows_left_in_block, expected_rows_in_mark),
            .mark_number = current_mark,
            .mark_on_start = true,
            .is_complete = (rows_left_in_block >= expected_rows_in_mark)
        });
        current_row += result.back().rows_to_write;
        ++current_mark;
    }

    return result;
}

/// Write single granule of one column (rows between 2 marks)
void writeColumnSingleGranule(
    const ColumnWithTypeAndName & column,
    const ColumnWithTypeAndName & sample_column,
    const SerializationPtr & serialization,
    ISerialization::OutputStreamGetter stream_getter,
    ISerialization::StreamMarkGetter stream_mark_getter,
    size_t from_row,
    size_t number_of_rows,
    bool is_first_granule,
    ISerialization::SerializeBinaryBulkSettings && serialize_settings)
{
    ISerialization::SerializeBinaryBulkStatePtr state;

    serialize_settings.getter = std::move(stream_getter);
    serialize_settings.stream_mark_getter = std::move(stream_mark_getter);
    /// Write object and dynamic statistics only in first granule, it is used
    /// only during merges and we always get it from the first granule.
    if (!is_first_granule)
        serialize_settings.write_statistics = ISerialization::SerializeBinaryBulkSettings::StatisticsMode::PREFIX_EMPTY;
    serialize_settings.use_specialized_prefixes_and_suffixes_substreams = true;
    serialize_settings.data_part_type = MergeTreeDataPartType::Compact;

    /// Use the sample column (from block_sample) for the state prefix because
    /// serializeBinaryBulkStatePrefix only reads column structure and statistics
    /// (not actual row data) to determine things like the number of Map buckets.
    /// block_sample always has statistics consistent with what was used in
    /// enumerateStreams (via addStreams), so using it here guarantees that the
    /// bucket count written to the prefix matches the streams that were created.
    serialization->serializeBinaryBulkStatePrefix(*sample_column.column, serialize_settings, state);
    serialization->serializeBinaryBulkWithMultipleStreams(*column.column, from_row, number_of_rows, serialize_settings, state);
    serialization->serializeBinaryBulkStateSuffix(serialize_settings, state);
}

}

ISerialization::SerializeBinaryBulkSettings MergeTreeDataPartWriterCompact::getSerializationSettings() const
{
    ISerialization::SerializeBinaryBulkSettings serialize_settings;

    serialize_settings.position_independent_encoding = true;
    serialize_settings.low_cardinality_max_dictionary_size = 0;
    serialize_settings.use_compact_variant_discriminators_serialization = settings.use_compact_variant_discriminators_serialization;
    serialize_settings.dynamic_serialization_version = settings.dynamic_serialization_version;
    serialize_settings.object_serialization_version = settings.object_serialization_version;
    serialize_settings.object_shared_data_serialization_version = settings.object_shared_data_serialization_version;
    serialize_settings.object_shared_data_buckets = settings.object_shared_data_buckets;
    serialize_settings.object_shared_data_target_chunk_rows = settings.object_shared_data_target_chunk_rows;
    serialize_settings.object_shared_data_max_paths_in_statistics = settings.object_shared_data_max_paths_in_statistics;
    serialize_settings.object_typed_shared_data_serialization_version = settings.object_typed_shared_data_serialization_version;
    serialize_settings.max_shared_typed_paths_to_store_separately_in_compact_parts
        = settings.max_shared_typed_paths_to_store_separately_in_compact_parts;
    serialize_settings.max_buckets_in_map = settings.max_buckets_in_map;
    serialize_settings.map_buckets_strategy = settings.map_buckets_strategy;
    serialize_settings.map_buckets_coefficient = settings.map_buckets_coefficient;
    serialize_settings.map_buckets_min_avg_size = settings.map_buckets_min_avg_size;
    serialize_settings.write_statistics = ISerialization::SerializeBinaryBulkSettings::StatisticsMode::PREFIX;
    serialize_settings.use_specialized_prefixes_and_suffixes_substreams = true;
    serialize_settings.data_part_type = MergeTreeDataPartType::Compact;
    /// One complete granule per call.
    serialize_settings.granule_is_complete = true;

    return serialize_settings;
}

void MergeTreeDataPartWriterCompact::write(const Block & block, const IColumnPermutation * permutation, Block * /*permuted_columns_cache*/)
{
    /// The permuted columns cache is intentionally ignored in the Compact writer:
    /// `permuteBlockIfNeeded` below permutes the whole block once, and the subsequent
    /// `getIndexBlockAndPermute` calls in `writeDataBlockPrimaryIndexAndSkipIndices`
    /// pass `permutation = nullptr` (they only re-pick columns by name from the
    /// already-permuted block). So the cache would only ever be written to, never
    /// read from — pure overhead.
    Block result_block = block;

    /// For some columns the set of streams may depend on the actual column data.
    /// For example: dynamic structure and statistics for JSON, Dynamic and Map (with adaptive number of buckets).
    /// We must ensure that all blocks will be written in the same set of streams, so we have to make some
    /// preparations to achieve it.
    prepareBlockForWriting(result_block);

    initStreamsIfNeeded();
    initColumnsSubstreamsIfNeeded();

    /// Fill index granularity for this block
    /// if it's unknown (in case of insert data or horizontal merge,
    /// but not in case of vertical merge)
    /// Unlike `Block::bytes`, this includes the states of `AggregateFunction` columns, which can be big.
    size_t block_bytes = getBlockSizeForGranularity(result_block);

    if (compute_granularity)
    {
        size_t index_granularity_for_block = computeIndexGranularity(result_block.rows(), block_bytes);
        chassert(index_granularity_for_block >= 1);
        fillIndexGranularity(index_granularity_for_block, result_block.rows());
    }

    result_block = permuteBlockIfNeeded(result_block, permutation, nullptr);

    if (header.empty())
        header = result_block.cloneEmpty();

    /// Rows are accumulated in the buffer until they form a stripe (see `writeDataBlock`), or at least one granule
    /// when the limits of a stripe are reached. Only a whole number of granules is written (see `shouldWriteStripe`),
    /// so the beginning of an incomplete granule stays in the buffer until the next blocks complete it, and the
    /// incomplete granule of the very last block is written by `finalizeIndexGranularity`.
    Block flushed_block;
    size_t flushed_bytes = 0;
    if (columns_buffer.size() == 0 && shouldWriteStripe(result_block.rows(), block_bytes))
    {
        flushed_block = std::move(result_block);
        flushed_bytes = block_bytes;
    }
    else
    {
        columns_buffer.add(result_block.getColumns(), block_bytes);
        if (shouldWriteStripe(columns_buffer.size(), columns_buffer.bytes()))
        {
            flushed_bytes = columns_buffer.bytes();
            flushed_block = header.cloneWithColumns(columns_buffer.releaseColumns());
        }
    }

    if (!flushed_block.empty())
    {
        auto granules_to_write = getGranulesToWrite(*index_granularity, flushed_block.rows(), getCurrentMark(), /* last_block = */ false);
        writeDataBlockPrimaryIndexAndSkipIndices(flushed_block, flushed_bytes, granules_to_write);
        setCurrentMark(getCurrentMark() + granules_to_write.size());
    }
}

void MergeTreeDataPartWriterCompact::writeDataBlockPrimaryIndexAndSkipIndices(const Block & block, size_t block_bytes, const Granules & granules_to_write)
{
    writeDataBlock(block, block_bytes, granules_to_write);

    /// `block` here is already fully permuted by `permuteBlockIfNeeded` in `write`,
    /// so we pass `permutation = nullptr` and no cache — only Wide writer benefits
    /// from the permuted columns cache (see comment in `MergeTreeDataPartWriterCompact::write`).
    if (settings.rewrite_primary_key)
    {
        Block primary_key_block = getIndexBlockAndPermute(block, metadata_snapshot->getPrimaryKeyColumns(), nullptr);
        calculateAndSerializePrimaryIndex(primary_key_block, granules_to_write);
    }

    Block skip_indices_block = getIndexBlockAndPermute(block, getSkipIndicesColumns(), nullptr);
    calculateAndSerializeSkipIndices(skip_indices_block, granules_to_write);
}

std::vector<size_t> MergeTreeDataPartWriterCompact::getGranulesBytes(
    const Block & block, size_t block_bytes, const Granules & granules, size_t max_granules_per_stripe) const
{
    std::vector<size_t> granules_bytes(granules.size(), 0);

    /// A subset of the granules is never bigger than the whole block, so if the block fits into a stripe, or there is
    /// only one granule per stripe, the sizes of the granules do not matter.
    if (granules.size() < 2 || max_granules_per_stripe < 2 || block_bytes <= settings.compact_parts_max_bytes_to_buffer)
        return granules_bytes;

    /// The size of the block is split between the granules in proportion to the sizes of their rows. An average size
    /// of a row of the block would underestimate a few granules of big rows followed by many small rows, and the stripe
    /// with these granules could exceed `compact_parts_max_bytes_to_buffer`. The total stays `block_bytes`, which,
    /// unlike `IColumn::byteSizeAt`, includes the states of `AggregateFunction` columns.
    ///
    /// `ColumnAggregateFunction::byteSizeAt` is the same for every row regardless of the size of its state, so a
    /// granule of a column with `AggregateFunction` states (at any depth) is weighed by the serialized size of its
    /// own states, the same way as `getBlockSizeForGranularity` counts the whole block.
    std::vector<size_t> weights(granules.size(), 0);
    size_t total_weight = 0;
    for (const auto & column : block)
    {
        if (!column.column)
            continue;

        const IColumn & col = *column.column;
        bool has_aggregate_states = false;
        auto check_aggregate_states = [&](const IColumn & subcolumn)
        {
            if (typeid_cast<const ColumnAggregateFunction *>(&subcolumn))
                has_aggregate_states = true;
        };
        check_aggregate_states(col);
        col.forEachSubcolumnRecursively(check_aggregate_states);

        bool fixed_size = !has_aggregate_states && col.valuesHaveFixedSize();
        size_t value_size = fixed_size ? col.sizeOfValueIfFixed() : 0;
        for (size_t i = 0; i < granules.size(); ++i)
        {
            const auto & granule = granules[i];
            size_t weight = 0;
            if (has_aggregate_states)
            {
                Block granule_block({ColumnWithTypeAndName(col.cut(granule.start_row, granule.rows_to_write), column.type, column.name)});
                weight = getBlockSizeForGranularity(granule_block);
            }
            else if (fixed_size)
            {
                weight = granule.rows_to_write * value_size;
            }
            else
            {
                for (size_t row = granule.start_row; row < granule.start_row + granule.rows_to_write; ++row)
                    weight += col.byteSizeAt(row);
            }
            weights[i] += weight;
            total_weight += weight;
        }
    }

    if (total_weight == 0)
        return granules_bytes;

    for (size_t i = 0; i < granules.size(); ++i)
        granules_bytes[i] = static_cast<size_t>(
            static_cast<long double>(block_bytes) * static_cast<long double>(weights[i]) / static_cast<long double>(total_weight));

    return granules_bytes;
}

void MergeTreeDataPartWriterCompact::writeDataBlock(const Block & block, size_t block_bytes, const Granules & granules)
{
    /// The block is written in stripes of at most `compact_parts_max_granules_to_buffer` granules and about
    /// `compact_parts_max_bytes_to_buffer` bytes (a block accumulated in the buffer fits into one stripe, but a big
    /// block that is written directly may need several). When all columns of a granule must share a compressed
    /// block, the columns of a granule have to be adjacent, so every granule is written as a separate stripe.
    size_t max_granules_per_stripe = settings.compress_per_column_in_compact_parts ? settings.compact_parts_max_granules_to_buffer : 1;
    std::vector<size_t> granules_bytes = getGranulesBytes(block, block_bytes, granules, max_granules_per_stripe);

    size_t begin = 0;
    while (begin < granules.size())
    {
        size_t end = begin + 1;
        size_t stripe_bytes = granules_bytes[begin];
        while (end < granules.size() && end - begin < max_granules_per_stripe
            && stripe_bytes + granules_bytes[end] <= settings.compact_parts_max_bytes_to_buffer)
        {
            stripe_bytes += granules_bytes[end];
            ++end;
        }

        /// The vector dimensions of the columns are discovered once per block, in its first stripe.
        writeStripe(block, Granules(granules.begin() + begin, granules.begin() + end), /* set_vector_dimensions = */ begin == 0);
        begin = end;
    }
}

void MergeTreeDataPartWriterCompact::writeStripe(const Block & block, const Granules & granules, bool set_vector_dimensions)
{
    WriteBuffer & marks_out = marks_source_hashing ? *marks_source_hashing : *marks_file_hashing;

    /// Inside a stripe the columns are written one after another: all granules of the first column, then all
    /// granules of the second column, and so on. So the data of a column is contiguous inside the stripe, and reading
    /// a subset of columns needs fewer and larger ranges of the file.
    /// Every granule of every column still starts a new compressed block (a mark points to the beginning of a block).
    ///
    /// Marks are stored granule by granule, so they are collected here and written after the stripe.
    const bool with_substreams = index_granularity_info.mark_type.with_substreams;
    const size_t num_marks_per_granule = with_substreams ? columns_substreams.getTotalSubstreams() : columns_list.size();
    std::vector<MarkInCompressedFile> marks(granules.size() * num_marks_per_granule);

    const bool is_first_stripe = !data_written;

    /// Tricky part, because we share compressed streams between different columns substreams.
    /// Compressed streams write data to the single file, but with different compression codecs.
    /// So we flush each stream (using next()) before using new one, because otherwise we will override
    /// data in result file.
    CompressedStreamPtr prev_stream;

    auto name_and_type = columns_list.begin();
    for (size_t i = 0; i < columns_list.size(); ++i, ++name_and_type)
    {
        for (size_t granule_index = 0; granule_index < granules.size(); ++granule_index)
        {
            CurrentThread::checkIfNotCancelled();

            const auto & granule = granules[granule_index];

            /// Position of the next mark of this granule to fill: marks of a column's substreams
            /// go in the order in which the serialization requests the streams.
            size_t mark_position = granule_index * num_marks_per_granule
                + (with_substreams ? columns_substreams.getFirstSubstreamPosition(i) : i);

            bool is_first_substream = true;
            const UInt64 min_compress_block_size = getEffectiveMinCompressBlockSize(*name_and_type);
            auto stream_getter = [&, this](const ISerialization::SubstreamPath & substream_path) -> WriteBuffer *
            {
                String stream_name = ISerialization::getFileNameForStream(*name_and_type, substream_path, ISerialization::StreamFileNameSettings(*storage_settings));

                auto stream_it = compressed_streams.find(stream_name);
                if (stream_it == compressed_streams.end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Stream {} for column {} not found", stream_name, name_and_type->name);

                auto & result_stream = stream_it->second;

                /// Some vector codecs (e.g., SZ3) used for compressing arrays like Array<Float>
                /// require specifying the array dimensions before compression starts.
                /// For 1D arrays, it's simply the length. The dimension is a property of the whole column
                /// and `setAndCheckVectorDimension` accumulates it monotonically, so it only needs to be
                /// computed once per block: rescanning the full column on every granule or stripe would make SZ3
                /// writes O(rows * granules) in the insert/merge hot path. Do it while writing the first
                /// granule of the first stripe of the block, before its data is compressed.
                if (set_vector_dimensions && granule_index == 0)
                {
                    auto compression_codec = result_stream->compressed_buf.getCodec();
                    setVectorDimensionsIfNeeded(compression_codec, block.getColumnOrSubcolumnByName(name_and_type->name).column.get());
                }

                /// Write one compressed block per column in granule for more optimal reading.
                if (prev_stream && prev_stream != result_stream)
                {
                    /// Offset should be 0, because compressed block is written for every granule.
                    chassert(result_stream->hashing_buf.offset() == 0);
                    prev_stream->hashing_buf.next();
                }
                else if (prev_stream && settings.compress_per_substream_in_compact_parts && index_granularity_info.mark_type.with_substreams
                    && settings.compress_per_column_in_compact_parts
                    && prev_stream->hashing_buf.offset() >= min_compress_block_size)
                {
                    /// Cut a new block at a substream boundary only once it's worth closing: a subcolumn read
                    /// then doesn't decompress the column's other substreams, while small substreams keep
                    /// sharing a block.
                    prev_stream->hashing_buf.next();
                }

                /// We have 2 types of marks in Compact part. With or without substreams.
                /// In format without substreams we write single mark per column (here once on the first requested substream).
                /// In format with substreams we write a mark for each column substream.
                if (is_first_substream || with_substreams)
                {
                    marks[mark_position] = MarkInCompressedFile{plain_hashing.count(), result_stream->hashing_buf.offset()};
                    ++mark_position;
                    is_first_substream = false;
                }

                prev_stream = result_stream;

                return &result_stream->hashing_buf;
            };

            auto stream_mark_getter = [&](const ISerialization::SubstreamPath & substream_path) -> MarkInCompressedFile
            {
                String stream_name = ISerialization::getFileNameForStream(*name_and_type, substream_path, ISerialization::StreamFileNameSettings(*storage_settings));
                return {plain_hashing.count(), compressed_streams[stream_name]->hashing_buf.offset()};
            };

            auto serialize_settings = getSerializationSettings();
            serialize_settings.min_compress_block_size = min_compress_block_size;
            writeColumnSingleGranule(
                block.getByName(name_and_type->name), block_sample.getByName(name_and_type->name),
                getSerialization(name_and_type->name),
                stream_getter, stream_mark_getter, granule.start_row, granule.rows_to_write,
                /* is_first_granule = */ is_first_stripe && granule_index == 0, std::move(serialize_settings));

            if (settings.compress_per_column_in_compact_parts)
            {
                prev_stream->hashing_buf.next();
                prev_stream = nullptr;
            }
        }
    }

    if (!settings.compress_per_column_in_compact_parts && prev_stream)
        prev_stream->hashing_buf.next();

    for (size_t granule_index = 0; granule_index < granules.size(); ++granule_index)
    {
        for (size_t i = 0; i < num_marks_per_granule; ++i)
        {
            const auto & mark = marks[granule_index * num_marks_per_granule + i];
            writeBinaryLittleEndian(mark.offset_in_compressed_file, marks_out);
            writeBinaryLittleEndian(mark.offset_in_decompressed_block, marks_out);

            if (!cached_marks.empty())
                cached_marks.begin()->second->push_back(mark);
        }

        writeBinaryLittleEndian(granules[granule_index].rows_to_write, marks_out);
    }

    data_written = true;
}

MergeTreeDataPartWriterCompact::CompleteGranules MergeTreeDataPartWriterCompact::getCompleteGranules(size_t rows) const
{
    CompleteGranules result;
    for (size_t mark = getCurrentMark(); mark < index_granularity->getMarksCount(); ++mark)
    {
        size_t rows_in_mark = index_granularity->getMarkRows(mark);
        if (rows - result.rows < rows_in_mark)
            break;

        result.rows += rows_in_mark;
        ++result.num_granules;
    }

    return result;
}

bool MergeTreeDataPartWriterCompact::shouldWriteStripe(size_t rows, size_t bytes) const
{
    auto complete_granules = getCompleteGranules(rows);
    if (complete_granules.num_granules == 0)
        return false;

    /// The rows are written with `getGranulesToWrite(last_block = false)`, which requires every granule to be
    /// complete, so the beginning of the next granule has to wait in the buffer until the granule is complete.
    if (complete_granules.rows != rows)
        return false;

    /// All columns of a granule must share a compressed block, so they have to be adjacent: one granule per stripe.
    if (!settings.compress_per_column_in_compact_parts)
        return true;

    return complete_granules.num_granules >= settings.compact_parts_max_granules_to_buffer
        || bytes >= settings.compact_parts_max_bytes_to_buffer;
}

void MergeTreeDataPartWriterCompact::finalizeIndexGranularity()
{
    /// If no data was written, streams and columns substreams will be uninitialized, but we need them.
    initStreamsIfNeeded();
    initColumnsSubstreamsIfNeeded();

    if (columns_buffer.size() != 0)
    {
        size_t block_bytes = columns_buffer.bytes();
        auto block = header.cloneWithColumns(columns_buffer.releaseColumns());
        auto granules_to_write = getGranulesToWrite(*index_granularity, block.rows(), getCurrentMark(), /*last_block=*/ true);
        if (!granules_to_write.back().is_complete)
        {
            /// Correct last mark as it should contain exact amount of rows.
            index_granularity->adjustLastMark(granules_to_write.back().rows_to_write);
        }
        writeDataBlockPrimaryIndexAndSkipIndices(block, block_bytes, granules_to_write);
    }

#ifndef NDEBUG
    /// Offsets should be 0, because compressed block is written for every granule.
    for (const auto & [_, stream] : streams_by_codec)
        chassert(stream->hashing_buf.offset() == 0);
#endif

    WriteBuffer & marks_out = marks_source_hashing ? *marks_source_hashing : *marks_file_hashing;

    if (with_final_mark && data_written)
    {
        MarkInCompressedFile mark{plain_hashing.count(), 0};
        size_t num_marks = index_granularity_info.mark_type.with_substreams ? columns_substreams.getTotalSubstreams() : columns_list.size();
        for (size_t i = 0; i < num_marks; ++i)
        {
            writeBinaryLittleEndian(mark.offset_in_compressed_file, marks_out);
            writeBinaryLittleEndian(mark.offset_in_decompressed_block, marks_out);

            if (!cached_marks.empty())
                cached_marks.begin()->second->push_back(mark);
        }

        writeBinaryLittleEndian(static_cast<UInt64>(0), marks_out);
    }
}

void MergeTreeDataPartWriterCompact::fillDataChecksums(MergeTreeDataPartChecksums & checksums)
{
    for (const auto & [_, stream] : streams_by_codec)
    {
        stream->hashing_buf.finalize();
        stream->compressed_buf.finalize();
    }

    plain_hashing.finalize();

    plain_file->next();

    if (marks_source_hashing)
        marks_source_hashing->finalize();
    if (marks_compressor)
        marks_compressor->finalize();

    marks_file_hashing->finalize();

    addToChecksums(checksums);

    plain_file->preFinalize();
    marks_file->preFinalize();
}

void MergeTreeDataPartWriterCompact::finishDataSerialization(bool sync)
{
    if (sync)
        parallelSyncFiles({plain_file.get(), marks_file.get()});

    plain_file->finalize();
    marks_file->finalize();

    /// Release the data (`data.bin`) and marks (`data.cmrk*`) file descriptors now that everything
    /// has been flushed and synced. Otherwise the writer keeps these handles open until it is
    /// destroyed, which happens only after the part's temporary directory has been renamed to its
    /// final name. Renaming a directory that still has open file descriptors inside fails on
    /// filesystems backed by Windows (WSL, CIFS/SMB, Docker Desktop bind mounts).
    /// See https://github.com/ClickHouse/ClickHouse/issues/56288.
    ///
    /// Only plain_file and marks_file own the file descriptors. The wrapper buffers
    /// (plain_hashing, streams_by_codec, marks_*_hashing, marks_compressor) were already finalized in
    /// fillDataChecksums, and a finalized WriteBuffer never touches its underlying buffer on
    /// destruction, so releasing the file streams here is safe even though the wrappers outlive them.
    plain_file = nullptr;
    marks_file = nullptr;
}

void MergeTreeDataPartWriterCompact::fillIndexGranularity(size_t index_granularity_for_block, size_t rows_in_block)
{
    /// The buffer may hold several complete granules (they are waiting for the stripe to be complete) and a part of
    /// the next one. Skip the complete granules to find how many rows are missing in the incomplete one.
    size_t rows_in_buffer = columns_buffer.size();
    size_t mark = getCurrentMark();
    while (mark < index_granularity->getMarksCount() && rows_in_buffer >= index_granularity->getMarkRows(mark))
    {
        rows_in_buffer -= index_granularity->getMarkRows(mark);
        ++mark;
    }

    size_t index_offset = 0;
    if (mark < index_granularity->getMarksCount())
        index_offset = index_granularity->getMarkRows(mark) - rows_in_buffer;

    fillIndexGranularityForCompactPart(*index_granularity, index_offset, index_granularity_for_block, rows_in_block);
}

void MergeTreeDataPartWriterCompact::addToChecksums(MergeTreeDataPartChecksums & checksums)
{
    String data_file_name = MergeTreeDataPartCompact::DATA_FILE_NAME_WITH_EXTENSION;
    String marks_file_name = MergeTreeDataPartCompact::DATA_FILE_NAME +  marks_file_extension;

    size_t uncompressed_size = 0;
    CityHash_v1_0_2::uint128 uncompressed_hash{0, 0};

    for (const auto & [_, stream] : streams_by_codec)
    {
        uncompressed_size += stream->hashing_buf.count();
        auto stream_hash = stream->hashing_buf.getHash();
        transformEndianness<std::endian::little>(stream_hash);
        uncompressed_hash = CityHash_v1_0_2::CityHash128WithSeed(
            reinterpret_cast<const char *>(&stream_hash), sizeof(stream_hash), uncompressed_hash);
    }

    checksums.files[data_file_name].is_compressed = true;
    checksums.files[data_file_name].uncompressed_size = uncompressed_size;
    checksums.files[data_file_name].uncompressed_hash = uncompressed_hash;
    checksums.files[data_file_name].file_size = plain_hashing.count();
    checksums.files[data_file_name].file_hash = plain_hashing.getHash();

    if (marks_compressor)
    {
        checksums.files[marks_file_name].is_compressed = true;
        checksums.files[marks_file_name].uncompressed_size = marks_source_hashing->count();
        checksums.files[marks_file_name].uncompressed_hash = marks_source_hashing->getHash();
    }

    checksums.files[marks_file_name].file_size = marks_file_hashing->count();
    checksums.files[marks_file_name].file_hash = marks_file_hashing->getHash();
}

void MergeTreeDataPartWriterCompact::ColumnsBuffer::add(Columns && columns, size_t bytes)
{
    if (accumulated_columns.empty())
    {
        accumulated_columns = std::move(columns);
    }
    else
    {
        for (size_t i = 0; i < columns.size(); ++i)
        {
            /// A no-op if the buffer owns the column exclusively, a copy if it is still shared with the caller.
            auto column = IColumn::mutate(std::move(accumulated_columns[i]));
            /// Fix dynamic structure so it won't changed after insertion of new rows.
            column->fixDynamicStructure();
            column->insertRangeFrom(*columns[i], 0, columns[i]->size());
            accumulated_columns[i] = std::move(column);
        }
    }

    accumulated_bytes += bytes;
}

Columns MergeTreeDataPartWriterCompact::ColumnsBuffer::releaseColumns()
{
    Columns res = std::move(accumulated_columns);
    accumulated_columns.clear();
    accumulated_bytes = 0;
    return res;
}

size_t MergeTreeDataPartWriterCompact::ColumnsBuffer::size() const
{
    if (accumulated_columns.empty())
        return 0;
    return accumulated_columns.at(0)->size();
}

void MergeTreeDataPartWriterCompact::fillChecksums(MergeTreeDataPartChecksums & checksums, NameSet & /*checksums_to_remove*/)
{
    // If we don't have anything to write, skip finalization.
    if (!columns_list.empty())
        fillDataChecksums(checksums);

    if (settings.rewrite_primary_key)
        fillPrimaryIndexChecksums(checksums);

    fillSkipIndicesChecksums(checksums);
}

void MergeTreeDataPartWriterCompact::finish(bool sync)
{
    /// If we don't have anything to write, skip finalization.
    if (!columns_list.empty())
        finishDataSerialization(sync);

    if (settings.rewrite_primary_key)
        finishPrimaryIndexSerialization(sync);

    finishSkipIndicesSerialization(sync);
}

void MergeTreeDataPartWriterCompact::cancel() noexcept
{
    for (const auto & [_, stream] : streams_by_codec)
    {
        stream->hashing_buf.cancel();
        stream->compressed_buf.cancel();
    }

    plain_hashing.cancel();

    /// plain_file and marks_file may already be released: finishDataSerialization resets them as
    /// soon as the data is flushed and synced, before the part is committed. cancel() can still run
    /// afterwards (e.g. MergeTreeTemporaryPart::cancel from the sink destructor when a quorum INSERT
    /// finishes the part but the subsequent quorum wait throws), so guard against the null streams.
    /// The wrapper buffers above were finalized, so their cancel() is a no-op and never touches the
    /// underlying file. This mirrors the null guards in MergeTreeDataPartWriterOnDisk::cancel.
    if (plain_file)
        plain_file->cancel();

    if (marks_source_hashing)
        marks_source_hashing->cancel();

    if (marks_compressor)
        marks_compressor->cancel();

    marks_file_hashing->cancel();

    if (marks_file)
        marks_file->cancel();

    Base::cancel();
}


}
