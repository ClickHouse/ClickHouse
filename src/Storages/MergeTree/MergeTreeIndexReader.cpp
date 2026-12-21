#include <Storages/MergeTree/MergeTreeIndexReader.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/thread_local_rng.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityInfo.h>
#include <Storages/MergeTree/MergeTreeIndicesSerialization.h>
#include <Storages/MergeTree/VectorSimilarityIndexCache.h>

#include <limits>

namespace ProfileEvents
{
    extern const Event LoadedSecondaryIndexFiles;
    extern const Event LoadedSecondaryIndexGranules;
    extern const Event LoadedSecondaryIndexMicroseconds;
}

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
    MergeTreeReaderSettings settings,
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
            std::move(settings),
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
        std::move(settings),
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
    MergeTreeReaderSettings settings_,
    bool interruptible_marks_read_)
    : index(index_)
    , data_part_info(std::move(data_part_info_))
    , marks_count(marks_count_)
    , all_mark_ranges(all_mark_ranges_)
    , mark_cache(mark_cache_)
    , uncompressed_cache(uncompressed_cache_)
    , vector_similarity_index_cache(vector_similarity_index_cache_)
    , settings(std::move(settings_))
    , interruptible_marks_read(interruptible_marks_read_)
    , is_vector_similarity_index(index->isVectorSimilarityIndex())
{
    if (settings.skip_index_read_time_sample_rate > 1)
        sample_threshold = std::numeric_limits<UInt64>::max() / settings.skip_index_read_time_sample_rate;
}

MergeTreeIndexReader::~MergeTreeIndexReader()
{
    if (!granules_read)
        return;
    ProfileEvents::increment(ProfileEvents::LoadedSecondaryIndexGranules, granules_read);
    if (const UInt64 rate = settings.skip_index_read_time_sample_rate)
    {
        const double nanoseconds = static_cast<double>(first_granule_nanoseconds) + static_cast<double>(sampled_nanoseconds) * static_cast<double>(rate);
        ProfileEvents::increment(ProfileEvents::LoadedSecondaryIndexMicroseconds, static_cast<UInt64>(nanoseconds / 1000));
    }
}

namespace
{

/// xorshift64, one state per thread, so a reader needs no seed of its own. Seeded at random on first use: a fixed seed
/// would time the same granules in every run.
thread_local UInt64 skip_index_sample_state = 0;

}

bool MergeTreeIndexReader::isTimedGranule() const
{
    if (!settings.skip_index_read_time_sample_rate)
        return false;
    if (granules_read == 0 || settings.skip_index_read_time_sample_rate == 1)
        return true;
    UInt64 & state = skip_index_sample_state;
    if (state == 0) [[unlikely]]
        state = thread_local_rng() | 1;
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    return state < sample_threshold;
}

void MergeTreeIndexReader::addReadTime(UInt64 nanoseconds)
{
    if (granules_read == 0)
        first_granule_nanoseconds = nanoseconds;
    else
        sampled_nanoseconds += nanoseconds;
}

void MergeTreeIndexReader::initStreamIfNeeded()
{
    if (!streams.empty())
        return;

    const auto & checksums = data_part_info->getChecksums();
    auto index_format = index->getDeserializedFormat(*data_part_info, index->getFileName());
    auto index_name = index->getFileName();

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
        all_mark_ranges,
        mark_cache,
        uncompressed_cache,
        settings,
        interruptible_marks_read);

    streams[substream_it->type] = stream.get();
    stream_holders.emplace_back(std::move(stream));
    ProfileEvents::increment(ProfileEvents::LoadedSecondaryIndexFiles);

    version = index_format.version;
}

void MergeTreeIndexReader::read(
    size_t mark,
    const IMergeTreeIndexCondition * condition,
    MergeTreeIndexGranulePtr & granule,
    const MarkRanges * readable_ranges,
    const IndexReadTask * index_read_task)
{
    auto load_func = [this, mark, condition, readable_ranges, index_read_task](auto & res) ALWAYS_INLINE
    {
        const bool timed = isTimedGranule();
        const UInt64 start = timed ? clock_gettime_ns() : 0;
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

        res->deserializeBinaryWithMultipleStreams(streams, state);
        stream_mark = mark + 1;
        if (timed)
            addReadTime(clock_gettime_ns() - start);
        ++granules_read;
    };

    /// Not all skip indexes are created equal. Vector similarity indexes typically have a high index granularity (e.g. GRANULARITY
    /// 1000000), and as a result they tend to be very large (hundreds of megabytes). Besides IO, repeated de-serialization consumes lots of
    /// CPU cycles as the on-disk and the in-memory format differ. We therefore keep the deserialized vector similarity granules in a cache.
    /// The same cannot be done for other skip indexes. Because their GRANULARITY is small (e.g. 1), the sheer number of skip index granules
    /// would create too much lock contention in the cache (this was learned the hard way).
    ///
    /// Don't populate the cache for parts which are not Active (e.g. Outdated after a mutation).
    /// Such parts will be removed soon and caching them is wasteful.
    /// Also note that the cache key must use `getPathForCacheKey` (not `getFullPath`) to match the key used during eviction in
    /// `IMergeTreeDataPart::removeFromVectorIndexCache` and `MergeTreeData::clearVectorSimilarityIndexCache`.
    /// The cache key needs the part itself; without one the granule is loaded directly.
    if (is_vector_similarity_index)
    {
        auto concrete_part = data_part_info->getDataPart();
        if (concrete_part && concrete_part->getState() == MergeTreeDataPartState::Active)
        {
            VectorSimilarityIndexCacheKey key{concrete_part->getPathForCacheKey(), index->getFileName(), mark};
            granule = vector_similarity_index_cache->getOrSet(key, load_func);
        }
        else
        {
            /// The part is inactive but the caller reuses `granule` across marks. It may still point to the object owned by the cache
            /// (when the part was still active). Load into a new granule instead of overwriting the cached one.
            granule = nullptr;
            load_func(granule);
        }
    }
    else
    {
        load_func(granule);
    }
}

void MergeTreeIndexReader::read(size_t mark, size_t current_granule_num, MergeTreeIndexBulkGranulesPtr & granules)
{
    if (granules == nullptr)
        granules = index->createIndexBulkGranules();

    const bool timed = isTimedGranule();
    const UInt64 start = timed ? clock_gettime_ns() : 0;
    initStreamIfNeeded();
    if (streams.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Bulk filtering is not supported for indexes with multiple streams. Have {} streams for index {}", streams.size(), index->getFileName());

    auto * stream = streams.at(MergeTreeIndexSubstream::Type::Regular);
    if (stream_mark != mark)
        stream->seekToMark(mark);

    granules->deserializeBinary(current_granule_num, *stream->getDataBuffer(), version);
    stream_mark = mark + 1;
    if (timed)
        addReadTime(clock_gettime_ns() - start);
    ++granules_read;
}

void MergeTreeIndexReader::adjustRightMark(size_t right_mark)
{
    for (const auto & stream : stream_holders)
        stream->adjustRightMark(right_mark);
}

}
