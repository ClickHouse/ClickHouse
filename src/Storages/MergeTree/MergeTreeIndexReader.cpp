#include <Storages/MergeTree/MergeTreeIndexReader.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityInfo.h>
#include <Storages/MergeTree/MergeTreeIndicesSerialization.h>
#include <Storages/MergeTree/VectorSimilarityIndexCache.h>
#include <Storages/MergeTree/SkippingIndexCache.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// Mirrors IMergeTreeDataPart::getFileSizeOrZeroResolved: the on-disk name (original or hashed)
/// comes from checksums, and a stream with no checksums entry is sized via the storage.
size_t getIndexStreamFileSize(
    const IMergeTreeDataPartInfoForReader & data_part_info,
    const String & stream_name,
    const String & extension)
{
    if (auto actual = IMergeTreeDataPart::getStreamNameOrHash(stream_name, extension, data_part_info.getChecksums()))
        return data_part_info.getFileSizeOrZero(*actual + extension);

    const auto & part_storage = *data_part_info.getDataPartStorage();
    const String file_name = stream_name + extension;
    return part_storage.existsFile(file_name) ? part_storage.getFileSize(file_name) : 0;
}

/// An index with a single mark (e.g. a text index, which is built for the whole part, or a vector
/// similarity index with a large granularity) is read to the end of its file without loading its marks.
static std::unique_ptr<MergeTreeReaderStream> makeIndexReaderStream(
    const String & stream_name,
    const String & extension,
    const MergeTreeDataPartInfoForReaderPtr & data_part_info,
    size_t marks_count,
    const MarkRanges & all_mark_ranges,
    MarkCache * mark_cache,
    UncompressedCache * uncompressed_cache,
    const MergeTreeReaderSettings & settings,
    bool interruptible_marks_read)
{
    auto file_size = getIndexStreamFileSize(*data_part_info, stream_name, extension);

    if (marks_count == 1)
    {
        /// The file is opened by its first read: a granule answering from its caches reads none of its substreams.
        return std::make_unique<MergeTreeReaderStreamSingleColumnWholePart>(
            data_part_info->getDataPartStorage(),
            stream_name,
            extension,
            marks_count,
            /// The reader's own ranges repeat the single mark once per selected data range.
            MarkRanges{{0, marks_count}},
            settings,
            uncompressed_cache,
            file_size,
            /*marks_loader=*/ nullptr,
            ReadBufferFromFileBase::ProfileCallback{},
            CLOCK_MONOTONIC_COARSE);
    }

    auto context = data_part_info->getContext();
    auto * load_marks_threadpool = settings.load_marks_asynchronously ? &context->getLoadMarksThreadpool() : nullptr;

    /// Kept on this copy so the opt-in never reaches the index data stream below.
    auto marks_read_settings = settings.read_settings;
    marks_read_settings.remote_fs_settings.interruptible_reads = interruptible_marks_read;

    const auto & index_granularity_info = data_part_info->getIndexGranularityInfo();
    auto marks_loader = std::make_shared<MergeTreeMarksLoader>(
        data_part_info,
        mark_cache,
        index_granularity_info.getMarksFilePath(stream_name),
        marks_count,
        index_granularity_info,
        settings.save_marks_in_cache,
        marks_read_settings,
        load_marks_threadpool,
        /*num_columns_in_mark=*/ 1,
        settings.use_streaming_marks_compression);

    marks_loader->startAsyncLoad();

    auto stream = std::make_unique<MergeTreeReaderStreamSingleColumn>(
        data_part_info->getDataPartStorage(),
        stream_name,
        extension,
        marks_count,
        all_mark_ranges,
        settings,
        uncompressed_cache,
        file_size,
        std::move(marks_loader),
        ReadBufferFromFileBase::ProfileCallback{},
        CLOCK_MONOTONIC_COARSE);

    stream->adjustRightMark(getLastMark(all_mark_ranges));
    stream->seekToStart();
    return stream;
}

MergeTreeIndexReader::MergeTreeIndexReader(
    MergeTreeIndexPtr index_,
    MergeTreeDataPartInfoForReaderPtr data_part_info_,
    size_t marks_count_,
    const MarkRanges & all_mark_ranges_,
    MarkCache * mark_cache_,
    UncompressedCache * uncompressed_cache_,
    VectorSimilarityIndexCache * vector_similarity_index_cache_,
    SkippingIndexCache * skipping_index_cache_,
    MergeTreeReaderSettings settings_,
    bool interruptible_marks_read_)
    : index(index_)
    , data_part_info(std::move(data_part_info_))
    , marks_count(marks_count_)
    , all_mark_ranges(all_mark_ranges_)
    , mark_cache(mark_cache_)
    , uncompressed_cache(uncompressed_cache_)
    , vector_similarity_index_cache(vector_similarity_index_cache_)
    , skipping_index_cache(skipping_index_cache_)
    , settings(std::move(settings_))
    , interruptible_marks_read(interruptible_marks_read_)
    , is_vector_similarity_index(index->isVectorSimilarityIndex())
{
    /// Projection parts are never Active, so they are not cached.
    auto concrete_part = data_part_info->getDataPart();
    if (concrete_part && concrete_part->getState() == MergeTreeDataPartState::Active)
        cache_key_prefix = concrete_part->getPathForCacheKey();

    /// Decided once here: switching to the uncached path later would deserialize into a granule shared with the cache.
    if (cache_key_prefix.empty() || !index->supportsGranuleCache() || (skipping_index_cache && skipping_index_cache->maxSizeInBytes() == 0))
        skipping_index_cache = nullptr;
    else
        skipping_index_cache_key
            = {cache_key_prefix,
               data_part_info->getChecksums().getTotalChecksumUInt128(),
               index->getFileName(),
               SkippingIndexCache::hashIndexDefinition(index->index),
               0};
}

MergeTreeIndexReader::~MergeTreeIndexReader() = default;

void MergeTreeIndexReader::initStreamIfNeeded()
{
    if (!streams.empty())
        return;

    const auto & checksums = data_part_info->getChecksums();
    auto index_format = index->getDeserializedFormat(*data_part_info, index->getFileName());
    auto index_name = index->getFileName();

    /// Blocks of granules are loaded into the cache as a whole, so the stream must cover whole blocks.
    MarkRanges widened_mark_ranges;
    if (skipping_index_cache)
    {
        for (const auto & range : all_mark_ranges)
        {
            /// A real check, not an assert: an empty range would underflow `range.end - 1` below.
            if (range.begin >= range.end)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid mark range [{}, {}) for index {}", range.begin, range.end, index->getFileName());
            auto begin = SkippingIndexCache::blockRange(range.begin / SkippingIndexCache::GRANULES_PER_ENTRY, marks_count).begin;
            auto end = SkippingIndexCache::blockRange((range.end - 1) / SkippingIndexCache::GRANULES_PER_ENTRY, marks_count).end;
            if (!widened_mark_ranges.empty() && widened_mark_ranges.back().end >= begin)
                widened_mark_ranges.back().end = std::max(widened_mark_ranges.back().end, end);
            else
                widened_mark_ranges.emplace_back(begin, end);
        }
    }
    const MarkRanges & stream_mark_ranges = skipping_index_cache ? widened_mark_ranges : all_mark_ranges;

    /// The text index opens its dictionary, postings and positions streams itself during the analysis.
    auto substream_it = std::ranges::find(index_format.substreams, MergeTreeIndexSubstream::Type::Regular, &MergeTreeIndexSubstream::type);
    if (substream_it == index_format.substreams.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Index {} has no regular substream", index_name);

    auto full_stream_name = index_name + substream_it->suffix;
    auto stream_name_opt = DB::IMergeTreeDataPart::getStreamNameOrHash(full_stream_name, substream_it->extension, checksums);

    /// If the stream doesn't exist (neither original nor hashed name), use the full name and
    /// let the first read of its file report the missing path.
    auto stream_name = stream_name_opt.value_or(full_stream_name);

    auto stream = makeIndexReaderStream(
        stream_name,
        substream_it->extension,
        data_part_info,
        marks_count,
        stream_mark_ranges,
        mark_cache,
        uncompressed_cache,
        settings,
        interruptible_marks_read);

    streams[substream_it->type] = stream.get();
    stream_holders.emplace_back(std::move(stream));

    version = index_format.version;
}

void MergeTreeIndexReader::loadGranule(
    MergeTreeIndexGranulePtr & res,
    size_t mark,
    const IMergeTreeIndexCondition * condition,
    const MarkRanges * readable_ranges,
    const IndexReadTask * index_read_task)
{
    initStreamIfNeeded();

    if (stream_mark != mark)
    {
        for (const auto & stream : stream_holders)
            stream->seekToMark(mark);
    }

    if (!res)
        res = index->createIndexGranule();

    MergeTreeIndexDeserializationState state
    {
        .version = version,
        .condition = condition,
        .part_info = *data_part_info,
        .index = *index,
        .readable_ranges = readable_ranges,
        .text_index_read_postings = true,
        .index_read_task = index_read_task,
        .reader_settings = settings,
    };

    /// The position of the stream is unknown if deserialization throws.
    stream_mark = -1;
    res->deserializeBinaryWithMultipleStreams(streams, state);
    stream_mark = mark + 1;
}

MergeTreeIndexGranules MergeTreeIndexReader::loadBlockOfGranules(size_t block_number)
{
    auto block = SkippingIndexCache::blockRange(block_number, marks_count);

    MergeTreeIndexGranules granules;
    granules.reserve(block.end - block.begin);
    for (size_t mark = block.begin; mark < block.end; ++mark)
    {
        MergeTreeIndexGranulePtr granule;
        loadGranule(granule, mark, /*condition=*/ nullptr, /*readable_ranges=*/ nullptr, /*index_read_task=*/ nullptr);
        granules.push_back(std::move(granule));
    }
    return granules;
}

void MergeTreeIndexReader::read(
    size_t mark,
    const IMergeTreeIndexCondition * condition,
    MergeTreeIndexGranulePtr & granule,
    const MarkRanges * readable_ranges,
    const IndexReadTask * index_read_task)
{
    if (skipping_index_cache)
    {
        /// One cache lookup per block of granules. The granules are shared with other readers, so they must never be modified.
        size_t block_number = mark / SkippingIndexCache::GRANULES_PER_ENTRY;
        if (!current_block || skipping_index_cache_key.block_number != block_number)
        {
            auto key = skipping_index_cache_key;
            key.block_number = block_number;
            current_block = skipping_index_cache->getOrSet(key, [this, block_number] { return loadBlockOfGranules(block_number); });
            skipping_index_cache_key.block_number = block_number;
        }

        /// A real check, not an assert: this indexes into an object shared with other queries through the cache,
        /// so an out-of-range mark must not turn into an out-of-bounds read.
        if (mark % SkippingIndexCache::GRANULES_PER_ENTRY >= current_block->granules.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Mark {} is outside the cached block {} of index {} ({} granules, {} marks in part)",
                mark, block_number, index->getFileName(), current_block->granules.size(), marks_count);
        granule = current_block->granules[mark % SkippingIndexCache::GRANULES_PER_ENTRY];
        return;
    }

    /// Not all skip indexes are created equal. Vector similarity indexes typically have a high index granularity (e.g. GRANULARITY
    /// 1000000), and as a result they tend to be very large (hundreds of megabytes). Besides IO, repeated de-serialization consumes lots of
    /// CPU cycles as the on-disk and the in-memory format differ. We therefore keep the deserialized vector similarity granules in a cache.
    ///
    /// The same cannot be done per granule for other skip indexes. Because their GRANULARITY is small (e.g. 1), the sheer number of skip
    /// index granules would create too much lock contention in the cache (this was learned the hard way). Instead, indexes which support it
    /// are cached in blocks of granules by the skipping index cache above.
    ///
    /// `cache_key_prefix` is empty for parts which are not Active (e.g. Outdated after a mutation): they are removed soon, so they are
    /// not cached.
    if (is_vector_similarity_index)
    {
        if (!cache_key_prefix.empty())
        {
            VectorSimilarityIndexCacheKey key{cache_key_prefix, index->getFileName(), mark};
            granule = vector_similarity_index_cache->getOrSet(
                key, [&](auto & res) { loadGranule(res, mark, condition, readable_ranges, index_read_task); });
        }
        else
        {
            /// The part is inactive but the caller reuses `granule` across marks. It may still point to the object owned by the cache
            /// (when the part was still active). Load into a new granule instead of overwriting the cached one.
            granule = nullptr;
            loadGranule(granule, mark, condition, readable_ranges, index_read_task);
        }
    }
    else
    {
        loadGranule(granule, mark, condition, readable_ranges, index_read_task);
    }
}

void MergeTreeIndexReader::read(size_t mark, size_t current_granule_num, MergeTreeIndexBulkGranulesPtr & granules)
{
    if (granules == nullptr)
        granules = index->createIndexBulkGranules();

    initStreamIfNeeded();
    if (streams.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Bulk filtering is not supported for indexes with multiple streams. Have {} streams for index {}", streams.size(), index->getFileName());

    auto * stream = streams.at(MergeTreeIndexSubstream::Type::Regular);
    if (stream_mark != mark)
        stream->seekToMark(mark);

    granules->deserializeBinary(current_granule_num, *stream->getDataBuffer(), version);
    stream_mark = mark + 1;
}

size_t MergeTreeIndexReader::readRange(size_t mark_begin, size_t max_granules, size_t first_granule_num, IMergeTreeIndexBulkGranules & granules)
{
    chassert(max_granules > 0);

    initStreamIfNeeded();
    if (streams.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Bulk range read is not supported for indexes with multiple streams. Have {} streams for index {}", streams.size(), index->getFileName());

    auto * stream = streams.at(MergeTreeIndexSubstream::Type::Regular);
    if (stream_mark != mark_begin)
        stream->seekToMark(mark_begin);

    const size_t granules_read = granules.deserializeBinaryBulk(first_granule_num, max_granules, *stream->getDataBuffer(), version);
    if (granules_read == 0 || granules_read > max_granules)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Bulk range read of index {} returned {} granules, expected from 1 to {} granules starting from mark {}", index->getFileName(), granules_read, max_granules, mark_begin);

    stream_mark = mark_begin + granules_read;
    return granules_read;
}

void MergeTreeIndexReader::adjustRightMark(size_t right_mark)
{
    /// With the skipping index cache, the stream is created by the first cache miss, which can come after the tasks that
    /// extended the reader: the stream must cover their marks too.
    if (stream_holders.empty())
    {
        const size_t last_mark = getLastMark(all_mark_ranges);
        if (right_mark > last_mark)
            all_mark_ranges.emplace_back(last_mark, right_mark);
        return;
    }

    /// Blocks of granules are loaded into the cache as a whole, so the stream must cover whole blocks (see `initStreamIfNeeded`).
    if (skipping_index_cache && right_mark > 0)
        right_mark = SkippingIndexCache::blockRange((right_mark - 1) / SkippingIndexCache::GRANULES_PER_ENTRY, marks_count).end;

    for (const auto & stream : stream_holders)
        stream->adjustRightMark(right_mark);
}

}
