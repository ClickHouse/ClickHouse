#include <base/pathToString.h>
#include <base/scope_guard.h>
#include <Compression/CompressedReadBufferFromFile.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromFileView.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadPipeline.h>
#include <Interpreters/Context.h>
#include <Interpreters/parseIdentifiersOrStringLiteralsWithSettings.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeMarksBlocksFile.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/Hex.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/setThreadName.h>
#include <base/sleep.h>

#include <chrono>
#include <thread>
#include <utility>

namespace ProfileEvents
{
    extern const Event WaitMarksLoadMicroseconds;
    extern const Event BackgroundLoadingMarksTasks;
    extern const Event LoadingMarksTasksCanceled;
    extern const Event MarksTasksFromCache;
    extern const Event LoadedMarksFiles;
    extern const Event LoadedMarksCount;
    extern const Event LoadedMarksMemoryBytes;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsString columns_to_prewarm_mark_cache;
}

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int ASYNC_LOAD_CANCELED;
}

namespace FailPoints
{
    extern const char marks_loader_hold_task_until_canceled[];
    extern const char merge_tree_marks_load_sync_sleep[];
}

MergeTreeMarksFileReader::MergeTreeMarksFileReader(
    MergeTreeDataPartInfoForReaderPtr data_part_reader_, const String & mrk_path_, const ReadSettings & read_settings_)
    : data_part_reader(std::move(data_part_reader_))
    , mrk_path(mrk_path_)
    , read_settings(read_settings_)
{
}

namespace
{
    /// A read of marks that are loaded on demand is not smaller than this, so that the marks of a range of a typical
    /// task, and of the tasks after it, are read at once: a request to a remote storage costs more than these bytes.
    /// It is smaller if a seek is said to cost less (`remote_read_min_bytes_for_seek`).
    /// Two ranges of a marks file with less than the cost of a seek between them are read by one read.
    constexpr size_t default_min_marks_read_size = 256 * 1024;

    size_t getMinMarksReadSize(const ReadSettings & read_settings)
    {
        return std::min(default_min_marks_read_size, read_settings.remote_fs_settings.min_bytes_for_seek);
    }
}

void MergeTreeMarksFileReader::loadMissingMarks(const MarksInCompressedFile & marks, size_t begin, size_t end) const
{
    size_t min_read_size = getMinMarksReadSize(read_settings);
    size_t min_bytes_for_seek = read_settings.remote_fs_settings.min_bytes_for_seek;

    /// It is more than one read if blocks in the middle are loaded already and take more than a seek costs:
    /// then they are not read once more, see `MarksInCompressedFile::getMissingFileRange`.
    while (auto range = marks.getMissingFileRange(begin, end, min_read_size, min_bytes_for_seek))
        readFileRange(marks, *range);
}

void MergeTreeMarksFileReader::loadMissingMarks(
    const MarksInCompressedFile & marks, const MarkRanges & ranges, size_t num_columns_in_mark) const
{
    size_t num_rows = marks.getNumberOfMarks() / num_columns_in_mark;
    size_t min_read_size = getMinMarksReadSize(read_settings);
    size_t min_bytes_for_seek = read_settings.remote_fs_settings.min_bytes_for_seek;

    VectorWithMemoryTracking<MarksInCompressedFile::FileRange> file_ranges;

    /// Usually it is one pass. There are more if blocks in the middle of what a range of rows needs are loaded
    /// already and take more than a seek costs: then the range of the file ends before them, and the next pass
    /// gets what is after them, see `MarksInCompressedFile::getMissingFileRange`.
    while (true)
    {
        file_ranges.clear();
        for (const auto & range : ranges)
        {
            /// A read of a range of rows also looks at the marks of the row after it, to find where the range ends.
            size_t begin = std::min(range.begin, num_rows);
            size_t end = std::min(range.end + 1, num_rows);
            if (auto file_range = marks.getMissingFileRange(
                    begin * num_columns_in_mark, end * num_columns_in_mark, min_read_size, min_bytes_for_seek))
                file_ranges.push_back(*file_range);
        }

        if (file_ranges.empty())
            return;

        std::sort(file_ranges.begin(), file_ranges.end(), [](const auto & lhs, const auto & rhs) { return lhs.begin < rhs.begin; });

        /// Every range consists of whole blocks, and so do two ranges with everything between them.
        auto current = file_ranges.front();
        for (size_t i = 1; i < file_ranges.size(); ++i)
        {
            const auto & next = file_ranges[i];
            if (next.begin <= current.end || next.begin - current.end < min_bytes_for_seek)
            {
                current.end = std::max(current.end, next.end);
            }
            else
            {
                readFileRange(marks, current);
                current = next;
            }
        }
        readFileRange(marks, current);
    }
}

bool MergeTreeMarksFileReader::hasMissingMarks(
    const MarksInCompressedFile & marks, const MarkRanges & ranges, size_t num_columns_in_mark) const
{
    size_t num_rows = marks.getNumberOfMarks() / num_columns_in_mark;
    for (const auto & range : ranges)
    {
        size_t begin = std::min(range.begin, num_rows);
        size_t end = std::min(range.end + 1, num_rows);
        if (marks.getMissingFileRange(begin * num_columns_in_mark, end * num_columns_in_mark))
            return true;
    }
    return false;
}

void MergeTreeMarksFileReader::readFileRange(const MarksInCompressedFile & marks, MarksInCompressedFile::FileRange missing_range) const
{
    Stopwatch watch(CLOCK_MONOTONIC);

    /// Another thread can be reading the same blocks now: then this one waits for it instead of reading them too.
    auto claimed_range = marks.claimFileRange(missing_range);
    if (!claimed_range)
    {
        ProfileEvents::increment(ProfileEvents::WaitMarksLoadMicroseconds, watch.elapsedMicroseconds());
        return;
    }
    auto range = *claimed_range;
    SCOPE_EXIT({ marks.releaseFileRange(range); });

    /// Memory for marks must not be accounted as memory usage for query, because they are stored in shared cache.
    ServerOwnedMemoryScope temporarily_disable_memory_tracker;

    auto data_part_storage = data_part_reader->getDataPartStorage();
    size_t size = range.end - range.begin;
    auto path_for_errors = fmt::format(
        "{} [{}, {})", pathToGenericString(fs::path(data_part_storage->getFullPath()) / mrk_path), range.begin, range.end);

    ReadPipeline pipeline;
    data_part_storage->prepareRead(mrk_path, read_settings.adjustBufferSize(size), size, pipeline);
    pipeline.boundEncryptionHeaderRead();
    ReadBufferFromFileView view(pipeline.build(), path_for_errors, range.begin, range.end, /*bound_cache_reads=*/ true);

    PODArray<char, 4096, JemallocCacheAllocator> content(size);
    view.readStrict(content.data(), size);

    size_t memory_before = marks.approximateMemoryUsage();
    size_t num_loaded_marks = marks.addFileRange(range, std::move(content));
    size_t memory_after = marks.approximateMemoryUsage();

    ProfileEvents::increment(ProfileEvents::LoadedMarksCount, num_loaded_marks);
    if (memory_after > memory_before)
        ProfileEvents::increment(ProfileEvents::LoadedMarksMemoryBytes, memory_after - memory_before);
    ProfileEvents::increment(ProfileEvents::WaitMarksLoadMicroseconds, watch.elapsedMicroseconds());
}

MergeTreeMarksGetter::MergeTreeMarksGetter(
    MarkCache::MappedPtr marks_, size_t num_columns_in_mark_, MarkCache * mark_cache_, MarkCache::Key cache_key_,
    MergeTreeMarksFileReaderPtr file_reader_)
    : marks(std::move(marks_))
    , num_columns_in_mark(num_columns_in_mark_)
    , mark_cache(mark_cache_)
    , cache_key(cache_key_)
    , file_reader(std::move(file_reader_))
    , decoded_on_demand(marks && marks->isDecodedOnDemand())
    , loaded_on_demand(marks && marks->isLoadedOnDemand())
{
    if (!marks)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Null marks passed to MergeTreeMarksGetter");

    if (loaded_on_demand && !file_reader)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Marks that are loaded on demand are passed to MergeTreeMarksGetter without a reader of their file");

    if (num_columns_in_mark == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of columns in mark is zero");

    if (marks->getNumberOfMarks() % num_columns_in_mark != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Number of marks {} is not divisible by number of columns in mark {}",
            marks->getNumberOfMarks(), num_columns_in_mark);

    /// An update that another getter of these marks failed to make.
    if (decoded_on_demand && marks->takeCacheUpdate())
        updateCache();
}

MarkInCompressedFile MergeTreeMarksGetter::getMark(size_t row_index, size_t column_index) const
{
    if (column_index >= num_columns_in_mark)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Column index {} is out of range [0, {})", column_index, num_columns_in_mark);

    size_t idx = row_index * num_columns_in_mark + column_index;

    MarkInCompressedFile mark{};
    try
    {
        if (loaded_on_demand)
            file_reader->loadMissingMarks(*marks, idx, idx + 1);

        mark = marks->get(idx);
    }
    catch (...)
    {
        updateCacheAfterFailure();
        throw;
    }

    /// Getting the mark has decoded a block of a compressed marks file, or has loaded a block of a marks file.
    if (decoded_on_demand && marks->takeCacheUpdate()) [[unlikely]]
        updateCache();

    return mark;
}

void MergeTreeMarksGetter::loadMarksOfRanges(const MarkRanges & ranges) const
{
    if (!loaded_on_demand)
        return;

    try
    {
        file_reader->loadMissingMarks(*marks, ranges, num_columns_in_mark);
    }
    catch (...)
    {
        updateCacheAfterFailure();
        throw;
    }

    if (marks->takeCacheUpdate())
        updateCache();
}

void MergeTreeMarksGetter::updateCache() const
{
    if (!mark_cache)
        return;

    try
    {
        /// Both do nothing if the cache does not hold these marks, for example, if it has evicted them.
        if (auto packed_marks = marks->getPacked())
            mark_cache->replaceIfMatches(cache_key, marks, packed_marks);
        else
            mark_cache->updateIfMatches(cache_key, [&](const MarkCache::MappedPtr & resident) { return resident == marks; });
    }
    catch (...)
    {
        /// Let another call make the update.
        marks->requestCacheUpdate();
        throw;
    }
}

void MergeTreeMarksGetter::updateCacheAfterFailure() const noexcept
{
    try
    {
        if (decoded_on_demand && marks->takeCacheUpdate())
            updateCache();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

MergeTreeMarksLoader::MergeTreeMarksLoader(
    MergeTreeDataPartInfoForReaderPtr data_part_reader_,
    MarkCache * mark_cache_,
    const String & mrk_path_,
    size_t marks_count_,
    const MergeTreeIndexGranularityInfo & index_granularity_info_,
    bool save_marks_in_cache_,
    const ReadSettings & read_settings_,
    ThreadPool * load_marks_threadpool_,
    size_t num_columns_in_mark_,
    bool use_streaming_compression_,
    bool decode_all_marks_,
    std::optional<MergeTreeMarksSlice> slice_)
    : data_part_reader(data_part_reader_)
    , mark_cache(mark_cache_)
    , mrk_path(mrk_path_)
    , marks_count(marks_count_)
    , index_granularity_info(index_granularity_info_)
    , save_marks_in_cache(save_marks_in_cache_)
    , read_settings(read_settings_)
    , num_columns_in_mark(num_columns_in_mark_)
    , use_streaming_compression(use_streaming_compression_)
    , decode_all_marks(decode_all_marks_)
    , slice(slice_)
    , load_marks_threadpool(load_marks_threadpool_)
{
}

void MergeTreeMarksLoader::startAsyncLoad()
{
    if (load_marks_threadpool)
        future = loadMarksAsync();
}

void MergeTreeMarksLoader::startAsyncLoad(const MarkRanges & ranges)
{
    if (load_marks_threadpool)
    {
        ranges_to_load_asynchronously = std::make_shared<const MarkRanges>(ranges);
        future = loadMarksAsync();
    }
}

void MergeTreeMarksLoader::startAsyncLoadOfRanges(const MarkRanges & ranges)
{
    if (!load_marks_threadpool)
        return;

    MarkCache::MappedPtr loaded_marks;
    {
        std::lock_guard lock(load_mutex);
        loaded_marks = marks;
    }

    /// Marks that are not loaded yet are loaded with the ranges of `startAsyncLoad`, or when they are asked for.
    if (!loaded_marks || !loaded_marks->isLoadedOnDemand())
        return;

    MergeTreeMarksFileReader reader(data_part_reader, mrk_path, read_settings);
    if (!reader.hasMissingMarks(*loaded_marks, ranges, num_columns_in_mark))
        return;

    std::lock_guard lock(load_mutex);

    /// The jobs that are over are not needed anymore: their exceptions, if any, are for the reader that asks
    /// for the marks, which reads them itself then.
    std::erase_if(range_futures, [](const std::future<void> & range_future)
    {
        return range_future.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
    });

    /// The destructor waits for the job, so the job can use this loader. The place for the future of the job is
    /// allocated before the job is scheduled: nothing may throw between the scheduling and the `push_back`.
    range_futures.reserve(range_futures.size() + 1);
    range_futures.push_back(scheduleFromThreadPoolUnsafe<void>(
        [this, loaded_marks, reader_of_job = std::move(reader), ranges]
        {
            auto component_guard = Coordination::setCurrentComponent("MergeTreeMarksLoader::startAsyncLoadOfRanges");
            ProfileEvents::increment(ProfileEvents::BackgroundLoadingMarksTasks);
            try
            {
                reader_of_job.loadMissingMarks(*loaded_marks, ranges, num_columns_in_mark);
            }
            catch (...)
            {
                updateCacheAfterFailure(loaded_marks);
                throw;
            }
            updateCache(loaded_marks);
        },
        *load_marks_threadpool,
        ThreadName::LOAD_MARKS));
}

void MergeTreeMarksLoader::updateCache(const MarkCache::MappedPtr & loaded_marks) const
{
    if (!mark_cache || !loaded_marks->takeCacheUpdate())
        return;

    try
    {
        /// Both do nothing if the cache does not hold these marks, for example, if it has evicted them.
        auto key = getCacheKey();
        if (auto packed_marks = loaded_marks->getPacked())
            mark_cache->replaceIfMatches(key, loaded_marks, packed_marks);
        else
            mark_cache->updateIfMatches(key, [&](const MarkCache::MappedPtr & resident) { return resident == loaded_marks; });
    }
    catch (...)
    {
        /// Let another call make the update.
        loaded_marks->requestCacheUpdate();
        throw;
    }
}

void MergeTreeMarksLoader::updateCacheAfterFailure(const MarkCache::MappedPtr & loaded_marks) const noexcept
{
    try
    {
        updateCache(loaded_marks);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

MergeTreeMarksLoader::~MergeTreeMarksLoader()
{
    if (future.valid())
    {
        is_canceled = true;
        future.wait();
    }

    for (auto & range_future : range_futures)
        range_future.wait();
}

MergeTreeMarksGetterPtr MergeTreeMarksLoader::loadMarks()
{
    OpenTelemetry::SpanHolder span("MergeTreeMarksLoader::loadMarks");

    auto component_guard = Coordination::setCurrentComponent("MergeTreeMarksLoader::loadMarks");

    std::lock_guard lock(load_mutex);

    if (marks)
        return makeGetter();

    Stopwatch watch(CLOCK_MONOTONIC);

    if (future.valid())
    {
        marks = future.get();
        future = {};
    }
    else
    {
        marks = loadMarksSync();
    }

    watch.stop();
    ProfileEvents::increment(ProfileEvents::WaitMarksLoadMicroseconds, watch.elapsedMicroseconds());
    return makeGetter();
}

MergeTreeMarksFileReaderPtr MergeTreeMarksLoader::getFileReader()
{
    if (!file_reader)
        file_reader = std::make_shared<MergeTreeMarksFileReader>(data_part_reader, mrk_path, read_settings);
    return file_reader;
}

MergeTreeMarksGetterPtr MergeTreeMarksLoader::makeGetter()
{
    auto reader = marks->isLoadedOnDemand() ? getFileReader() : nullptr;

    /// The marks can be in the cache also if this loader does not save marks there: it takes them from the cache if they are there.
    if (mark_cache && marks->isDecodedOnDemand())
        return std::make_unique<MergeTreeMarksGetter>(marks, num_columns_in_mark, mark_cache, getCacheKey(), std::move(reader));
    return std::make_unique<MergeTreeMarksGetter>(marks, num_columns_in_mark, nullptr, MarkCache::Key{}, std::move(reader));
}


MergeTreeMarksLoader::OpenedMarks MergeTreeMarksLoader::openMarksReader()
{
    LOG_TEST(getLogger("MergeTreeMarksLoader"), "Loading marks from path {}", mrk_path);

    auto data_part_storage = data_part_reader->getDataPartStorage();

    if (slice)
    {
        size_t slice_size = slice->end - slice->begin;
        size_t mark_size = num_columns_in_mark * sizeof(MarkInCompressedFile);
        auto path_for_errors = fmt::format("{} [{}, {})", pathToGenericString(fs::path(data_part_storage->getFullPath()) / mrk_path), slice->begin, slice->end);

        ReadPipeline pipeline;
        data_part_storage->prepareRead(mrk_path, read_settings.adjustBufferSize(slice_size), slice_size, pipeline);
        pipeline.boundEncryptionHeaderRead();
        auto view = std::make_unique<ReadBufferFromFileView>(
            pipeline.build(), path_for_errors, slice->begin, slice->end, /*bound_cache_reads=*/ true);
        auto reader = std::make_unique<CompressedReadBufferFromFile>(std::move(view));
        return {
            .reader = std::move(reader), .adaptive = false, .mark_size = mark_size, .path_for_errors = std::move(path_for_errors),
            .retained_marks = nullptr};
    }

    size_t file_size = data_part_storage->getFileSize(mrk_path);
    size_t mark_size = index_granularity_info.getMarkSizeInBytes(num_columns_in_mark);
    size_t expected_uncompressed_size = mark_size * marks_count;
    size_t total_marks = marks_count * num_columns_in_mark;
    auto full_mark_path = pathToGenericString(fs::path(data_part_storage->getFullPath()) / mrk_path);

    if (file_size == 0)
        throw Exception(
            ErrorCodes::CORRUPTED_DATA, "Empty marks file '{}': {}, must be: {}", full_mark_path, file_size, expected_uncompressed_size);

    if (!index_granularity_info.mark_type.compressed && expected_uncompressed_size != file_size)
        throw Exception(
            ErrorCodes::CORRUPTED_DATA, "Bad size of marks file '{}': {}, must be: {}", full_mark_path, file_size, expected_uncompressed_size);

    /// A compressed marks file can be kept in memory as it is, with its blocks decoded on demand, see `MarksInCompressedFile`.
    /// It stays in memory until it would take more than the bit-packed marks, which take about 3 bytes per mark
    /// for integer columns and 5 bytes per mark for string columns. A compressed file larger than that
    /// (for example, with the `NONE` or `LZ4` codecs) would be decoded as a whole by the first read,
    /// so decode and bit-pack all its marks while reading it, without keeping it in memory.
    /// The same if the caller wants all the marks to be ready.
    static constexpr size_t max_retained_compressed_bytes_per_mark = 4;
    bool retain_compressed_file = !decode_all_marks
        && index_granularity_info.mark_type.compressed
        && file_size <= total_marks * max_retained_compressed_bytes_per_mark;

    /// A compressed file does not tell where its blocks are, so it is read as a whole, unless the part has the sizes
    /// of its blocks (see `MergeTreeMarksBlocksFile`): then it is loaded on demand, and only the ranges of the file
    /// that are read are kept in memory. The sizes of the blocks are a read of their own, so it is worth it only
    /// for a file that is larger than what a seek costs (`remote_read_min_bytes_for_seek`): a smaller file is
    /// as cheap to read as a whole.
    if (retain_compressed_file && file_size > read_settings.remote_fs_settings.min_bytes_for_seek)
    {
        if (auto block_sizes = MergeTreeMarksBlocksFile::tryReadBlockSizes(
                *data_part_storage, data_part_reader->getChecksums(), mrk_path, read_settings))
        {
            auto res = MarksInCompressedFile::createForCompressedFile(
                *block_sizes, marks_count, num_columns_in_mark, index_granularity_info.mark_type.adaptive, full_mark_path);
            ProfileEvents::increment(ProfileEvents::LoadedMarksFiles);
            ProfileEvents::increment(ProfileEvents::LoadedMarksMemoryBytes, res->approximateMemoryUsage());
            return {
                .reader = nullptr, .adaptive = index_granularity_info.mark_type.adaptive, .mark_size = mark_size,
                .path_for_errors = std::move(full_mark_path), .retained_marks = std::move(res)};
        }
    }

    auto buffer = data_part_storage->readFile(mrk_path, read_settings.adjustBufferSize(file_size), file_size);
    if (retain_compressed_file)
    {
        PODArray<char, 4096, JemallocCacheAllocator> content(file_size);
        buffer->readStrict(content.data(), file_size);
        if (!buffer->eof())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Too many bytes in marks file {}", full_mark_path);

        auto res = MarksInCompressedFile::createFromCompressedFile(
            std::move(content), marks_count, num_columns_in_mark, index_granularity_info.mark_type.adaptive, full_mark_path);
        ProfileEvents::increment(ProfileEvents::LoadedMarksFiles);
        ProfileEvents::increment(ProfileEvents::LoadedMarksCount, total_marks);
        ProfileEvents::increment(ProfileEvents::LoadedMarksMemoryBytes, res->approximateMemoryUsage());
        return {
            .reader = nullptr, .adaptive = index_granularity_info.mark_type.adaptive, .mark_size = mark_size,
            .path_for_errors = std::move(full_mark_path), .retained_marks = std::move(res)};
    }

    std::unique_ptr<ReadBuffer> reader;
    if (!index_granularity_info.mark_type.compressed)
        reader = std::move(buffer);
    else
        reader = std::make_unique<CompressedReadBufferFromFile>(std::move(buffer));

    return {
        .reader = std::move(reader), .adaptive = index_granularity_info.mark_type.adaptive, .mark_size = mark_size,
        .path_for_errors = std::move(full_mark_path), .retained_marks = nullptr};
}

MarkCache::MappedPtr MergeTreeMarksLoader::loadMarksImpl()
{
    /// Memory for marks must not be accounted as memory usage for query, because they are stored in shared cache.
    ServerOwnedMemoryScope temporarily_disable_memory_tracker;

    /// A part with zero granules has nothing to load: return early without opening the file.
    if (marks_count == 0)
    {
        auto res = MarksInCompressedFile::create(PODArray<MarkInCompressedFile>{});
        ProfileEvents::increment(ProfileEvents::LoadedMarksFiles);
        return res;
    }

    size_t total_marks = marks_count * num_columns_in_mark;

    auto marks_source = openMarksReader();
    if (marks_source.retained_marks)
        return marks_source.retained_marks;
    auto & reader = *marks_source.reader;

    /// When streaming, compress marks block-by-block via Builder to avoid
    /// materializing the full plain marks array (can be hundreds of MiB
    /// for compact parts with many substreams).
    /// When not streaming, read all marks into a plain array first,
    /// then compress (the constructor also uses Builder internally).
    std::optional<MarksInCompressedFile::Builder> builder;
    PODArray<MarkInCompressedFile> plain_marks;

    if (use_streaming_compression)
        builder.emplace(total_marks);
    else
        plain_marks.resize(total_marks);

    auto byteSwapMarksIfNeeded = [](MarkInCompressedFile * marks_data, size_t count)
    {
        if constexpr (std::endian::native == std::endian::big)
        {
            for (size_t i = 0; i < count; ++i)
            {
                marks_data[i].offset_in_compressed_file = std::byteswap(marks_data[i].offset_in_compressed_file);
                marks_data[i].offset_in_decompressed_block = std::byteswap(marks_data[i].offset_in_decompressed_block);
            }
        }
    };

    if (!marks_source.adaptive)
    {
        size_t expected_uncompressed_size = total_marks * sizeof(MarkInCompressedFile);

        if (use_streaming_compression)
        {
            PODArray<MarkInCompressedFile> read_buf(MarksInCompressedFile::MARKS_PER_BLOCK);
            size_t marks_read = 0;
            while (marks_read < total_marks)
            {
                size_t count = std::min(MarksInCompressedFile::MARKS_PER_BLOCK, total_marks - marks_read);
                reader.readStrict(reinterpret_cast<char *>(read_buf.data()), count * sizeof(MarkInCompressedFile));
                byteSwapMarksIfNeeded(read_buf.data(), count);
                builder->addMarks(read_buf.data(), count);
                marks_read += count;
            }
        }
        else
        {
            reader.readStrict(reinterpret_cast<char *>(plain_marks.data()), expected_uncompressed_size);
            byteSwapMarksIfNeeded(plain_marks.data(), total_marks);
        }

        if (!reader.eof())
            throw Exception(
                ErrorCodes::CANNOT_READ_ALL_DATA,
                "Cannot read all marks from file {}, is eof: {}, buffer size: {}, expected size: {}",
                marks_source.path_for_errors,
                reader.eof(),
                reader.buffer().size(),
                expected_uncompressed_size);
    }
    else
    {
        size_t expected_uncompressed_size = marks_source.mark_size * marks_count;

        /// Adaptive marks: each granule has num_columns_in_mark marks + a granularity value.
        /// When streaming, read each granule's marks into a small buffer and feed to Builder.
        /// Builder handles internal MARKS_PER_BLOCK buffering.
        PODArray<MarkInCompressedFile> granule_buf;
        if (use_streaming_compression)
            granule_buf.resize(num_columns_in_mark);

        for (size_t granule = 0; granule < marks_count; ++granule)
        {
            if (reader.eof())
                throw Exception(
                    ErrorCodes::CANNOT_READ_ALL_DATA,
                    "Cannot read all marks from file {}, marks expected {} (bytes size {}), marks read {} (bytes size {})",
                    marks_source.path_for_errors, marks_count, expected_uncompressed_size, granule, reader.count());

            size_t granularity = 0;
            auto * dest = use_streaming_compression
                ? granule_buf.data()
                : plain_marks.data() + granule * num_columns_in_mark;
            reader.readStrict(reinterpret_cast<char *>(dest), num_columns_in_mark * sizeof(MarkInCompressedFile));
            readBinaryLittleEndian(granularity, reader);

            if (use_streaming_compression)
            {
                byteSwapMarksIfNeeded(granule_buf.data(), num_columns_in_mark);
                builder->addMarks(granule_buf.data(), num_columns_in_mark);
            }
        }

        if (!use_streaming_compression)
            byteSwapMarksIfNeeded(plain_marks.data(), total_marks);

        if (!reader.eof())
            throw Exception(
                ErrorCodes::CANNOT_READ_ALL_DATA,
                "Too many marks in file {}, marks expected {} (bytes size {})",
                marks_source.path_for_errors, marks_count, expected_uncompressed_size);
    }

    auto res = use_streaming_compression
        ? builder->finish()
        : MarksInCompressedFile::create(plain_marks);

    ProfileEvents::increment(ProfileEvents::LoadedMarksFiles);
    ProfileEvents::increment(ProfileEvents::LoadedMarksCount, total_marks);
    ProfileEvents::increment(ProfileEvents::LoadedMarksMemoryBytes, res->approximateMemoryUsage());

    return res;
}

/// The directory a part occupies may differ from its name (`<name>.proj`); the key names the part.
MarkCache::Key MergeTreeMarksLoader::getCacheKey() const
{
    auto data_part_storage = data_part_reader->getDataPartStorage();
    auto path = fs::path(data_part_storage->getFullRootPath()) / data_part_reader->getPartName() / mrk_path;
    auto key = data_part_storage->getDiskName() + ":" + path.string();
    if (slice)
    {
        /// Slices of one file differ by their begin. The file's hash keeps a slice of a removed part from serving a
        /// later part at the same path, whose slices may lie elsewhere in a different file.
        const auto & checksums = data_part_reader->getChecksums();
        auto it = checksums.files.find(mrk_path);
        if (it == checksums.files.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The file {} of a marks slice is not in the checksums of the part", mrk_path);
        key += "#" + getHexUIntLowercase(it->second.file_hash) + "#" + std::to_string(slice->begin);
    }
    return MarkCache::hash(key);
}

MarkCache::MappedPtr MergeTreeMarksLoader::loadMarksSync()
{
    fiu_do_on(FailPoints::merge_tree_marks_load_sync_sleep, { sleepForMilliseconds(100); });

    MarkCache::MappedPtr loaded_marks;

    auto data_part_storage = data_part_reader->getDataPartStorage();

    if (mark_cache)
    {
        auto key = getCacheKey();

        if (save_marks_in_cache)
        {
            /// The part cannot compute a slice's key from its files, so it is told the key to remove the entry with it.
            if (slice)
                data_part_reader->registerMarkCacheKey(key);
            auto callback = [this] { return loadMarksImpl(); };
            loaded_marks = mark_cache->getOrSet(key, callback);
        }
        else
        {
            loaded_marks = mark_cache->getWithoutMetrics(key);
            if (!loaded_marks)
                loaded_marks = loadMarksImpl();
        }

        if (decode_all_marks && loaded_marks && loaded_marks->isDecodedOnDemand())
        {
            /// The marks were in the cache: a query has loaded them from a compressed file and has not read all of them,
            /// or it has loaded them on demand, and then the rest of the file is read here.
            std::shared_ptr<MarksInCompressedFile> packed_marks;
            try
            {
                if (loaded_marks->isLoadedOnDemand())
                    MergeTreeMarksFileReader(data_part_reader, mrk_path, read_settings)
                        .loadMissingMarks(*loaded_marks, 0, loaded_marks->getNumberOfMarks());
                packed_marks = loaded_marks->decodeAll();
            }
            catch (...)
            {
                updateCacheAfterFailure(loaded_marks);
                throw;
            }
            /// It does nothing if the cache does not hold these marks anymore, for example, if it has evicted them
            /// or if a reader of the marks has replaced them already.
            mark_cache->replaceIfMatches(key, loaded_marks, packed_marks);
            loaded_marks = std::move(packed_marks);
        }
    }
    else
    {
        loaded_marks = loadMarksImpl();
    }

    if (!loaded_marks)
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Failed to load marks: {}", (fs::path(data_part_storage->getFullPath()) / mrk_path).string());
    }

    return loaded_marks;
}

std::future<MarkCache::MappedPtr> MergeTreeMarksLoader::loadMarksAsync()
{
    /// Avoid queueing jobs into thread pool if marks are in cache
    if (mark_cache)
    {
        auto key = getCacheKey();
        /// Marks that are loaded on demand can be in the cache without the marks that this reader needs:
        /// then the job reads them.
        MarkCache::MappedPtr loaded_marks = mark_cache->getForAsyncLoading(key);
        if (loaded_marks && !(ranges_to_load_asynchronously && loaded_marks->isLoadedOnDemand()))
        {
            /// As in loadMarksSync, so that every part a slice is read for removes its entry.
            if (slice)
                data_part_reader->registerMarkCacheKey(key);
            ProfileEvents::increment(ProfileEvents::MarksTasksFromCache);
            auto promise = std::promise<MarkCache::MappedPtr>();
            promise.set_value(std::move(loaded_marks));
            return promise.get_future();
        }
    }

    return scheduleFromThreadPoolUnsafe<MarkCache::MappedPtr>(
        [this]() -> MarkCache::MappedPtr
        {
            auto component_guard = Coordination::setCurrentComponent("MergeTreeMarksLoader::loadMarksAsync");

            /// Test-only: hold the task until the loader is destroyed, so a test can make the destructor win
            /// the race against the thread pool deterministically. The wait is bounded so that a query which
            /// does need these marks (and blocks in `loadMarks` on the future) cannot hang forever if the
            /// fail point is left enabled by mistake.
            fiu_do_on(FailPoints::marks_loader_hold_task_until_canceled,
            {
                for (size_t i = 0; i < 600 && !is_canceled; ++i)
                    std::this_thread::sleep_for(std::chrono::milliseconds(100));
            });

            if (is_canceled)
            {
                ProfileEvents::increment(ProfileEvents::LoadingMarksTasksCanceled);
                /// `is_canceled` is set only by the destructor, which then waits for this task and drops the
                /// future without reading it, so nothing ever observes this exception - it only stops the task
                /// from doing work that has become useless. Keep it out of `system.errors`, where it would look
                /// like a failure: since `load_marks_asynchronously` is enabled by default, this happens on any
                /// server whenever a reader is dropped before its marks are needed. `LoadingMarksTasksCanceled`
                /// above is the counter for this event.
                Exception::SuppressErrorCodesScope suppress_error_codes;
                throw Exception(ErrorCodes::ASYNC_LOAD_CANCELED, "Background task for loading marks was canceled");
            }

            ProfileEvents::increment(ProfileEvents::BackgroundLoadingMarksTasks);
            auto loaded_marks = loadMarksSync();
            if (ranges_to_load_asynchronously && loaded_marks->isLoadedOnDemand())
            {
                try
                {
                    MergeTreeMarksFileReader(data_part_reader, mrk_path, read_settings)
                        .loadMissingMarks(*loaded_marks, *ranges_to_load_asynchronously, num_columns_in_mark);
                }
                catch (...)
                {
                    updateCacheAfterFailure(loaded_marks);
                    throw;
                }
                /// The marks are in the cache already, without what is loaded here, and the reader of this
                /// loader may never ask for a mark.
                updateCache(loaded_marks);
            }
            return loaded_marks;
        },
        *load_marks_threadpool,
        ThreadName::LOAD_MARKS);
}

void addMarksToCache(const IMergeTreeDataPart & part, const PlainMarksByName & cached_marks, MarkCache * mark_cache)
{
    ServerOwnedMemoryScope temporarily_disable_memory_tracker;

    for (const auto & [stream_name, marks] : cached_marks)
    {
        auto mark_path = part.index_granularity_info.getMarksFilePath(stream_name);
        auto key = MarkCache::hash(part.getDataPartStorage().getDiskName() + ":" + (fs::path(part.getRelativePathOfActivePart()) / mark_path).string());
        mark_cache->set(key, MarksInCompressedFile::create(*marks));
    }
}

Names getColumnsToPrewarmMarks(const MergeTreeSettings & settings, const NamesAndTypesList & columns_list)
{
    auto columns_str = settings[MergeTreeSetting::columns_to_prewarm_mark_cache].toString();
    if (columns_str.empty())
        return columns_list.getNames();

    return parseIdentifiersOrStringLiterals(columns_str, Context::getGlobalContextInstance()->getSettingsRef());
}

}
