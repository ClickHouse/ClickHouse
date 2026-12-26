#include <base/pathToString.h>
#include <Compression/CompressedReadBufferFromFile.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromFileView.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadPipeline.h>
#include <Interpreters/Context.h>
#include <Interpreters/parseIdentifiersOrStringLiteralsWithSettings.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/Hex.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/ThreadPool.h>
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
    extern const int NO_FILE_IN_DATA_PART;
}

namespace FailPoints
{
    extern const char marks_loader_hold_task_until_canceled[];
    extern const char merge_tree_marks_load_sync_sleep[];
}

MergeTreeMarksGetter::MergeTreeMarksGetter(
    MarkCache::MappedPtr marks_, size_t num_columns_in_mark_, MarkCache * mark_cache_, MarkCache::Key cache_key_)
    : marks(std::move(marks_))
    , num_columns_in_mark(num_columns_in_mark_)
    , mark_cache(mark_cache_)
    , cache_key(cache_key_)
    , decoded_on_demand(marks && marks->isDecodedOnDemand())
{
    if (!marks)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Null marks passed to MergeTreeMarksGetter");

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

    auto mark = marks->get(row_index * num_columns_in_mark + column_index);

    /// Getting the mark has decoded a block of a compressed marks file.
    if (decoded_on_demand && marks->takeCacheUpdate()) [[unlikely]]
        updateCache();

    return mark;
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

MergeTreeMarksLoader::~MergeTreeMarksLoader()
{
    if (future.valid())
    {
        is_canceled = true;
        future.wait();
    }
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

MergeTreeMarksGetterPtr MergeTreeMarksLoader::makeGetter() const
{
    /// The marks can be in the cache also if this loader does not save marks there: it takes them from the cache if they are there.
    if (mark_cache && marks->isDecodedOnDemand())
        return std::make_unique<MergeTreeMarksGetter>(marks, num_columns_in_mark, mark_cache, getCacheKey());
    return std::make_unique<MergeTreeMarksGetter>(marks, num_columns_in_mark);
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

    auto throw_if_marks_file_missing = [&]
    {
        throwIfMarksFileMissing(
            *data_part_storage,
            data_part_reader->getChecksums(),
            data_part_reader->getPartName(),
            mrk_path);
    };

    size_t file_size = 0;
    try
    {
        file_size = data_part_storage->getFileSize(mrk_path);
    }
    catch (...)
    {
        throw_if_marks_file_missing();
        throw;
    }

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

    std::unique_ptr<ReadBufferFromFileBase> buffer;
    try
    {
        buffer = data_part_storage->readFile(mrk_path, read_settings.adjustBufferSize(file_size), file_size);
    }
    catch (...)
    {
        throw_if_marks_file_missing();
        throw;
    }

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
            /// The marks were in the cache: a query has loaded them from a compressed file and has not read all of them.
            auto packed_marks = loaded_marks->decodeAll();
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
        if (MarkCache::MappedPtr loaded_marks = mark_cache->getForAsyncLoading(key))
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
            return loadMarksSync();
        },
        *load_marks_threadpool,
        ThreadName::LOAD_MARKS);
}

void throwIfMarksFileMissing(
    const IDataPartStorage & data_part_storage,
    const MergeTreeDataPartChecksums & checksums,
    const String & part_name,
    const String & mrk_path)
{
    if (data_part_storage.existsFile(mrk_path))
        return;

    /// No listing of the part's columns or files: the message can reach a user who may see only some of the columns.
    throw Exception(
        ErrorCodes::NO_FILE_IN_DATA_PART,
        "Marks file '{}' does not exist on disk in part '{}' at '{}'. The file is {} in the part's checksums.",
        mrk_path,
        part_name,
        data_part_storage.getFullPath(),
        checksums.files.contains(mrk_path) ? "listed" : "NOT listed");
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
