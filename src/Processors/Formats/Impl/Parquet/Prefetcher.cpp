#include <Processors/Formats/Impl/Parquet/Prefetcher.h>

#include <Formats/FormatParserSharedResources.h>
#include <IO/copyData.h>
#include <IO/MemoryReadWriteBuffer.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromFileDescriptor.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WithFileSize.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>

#include <optional>
#include <shared_mutex>
#include <utility>
#include <base/arithmeticOverflow.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace ProfileEvents
{
    extern const Event ParquetFetchWaitTimeMicroseconds;
    extern const Event ParquetPrefetcherReadRandomRead;
    extern const Event ParquetPrefetcherReadSeekAndRead;
    extern const Event ParquetPrefetcherReadEntireFile;
    extern const Event ParquetPrefetcherReadBytes;
    extern const Event ParquetPrefetcherUsedBytes;
    extern const Event ParquetPrefetcherAdaptiveGapReads;
    extern const Event S3GetObject;
    extern const Event ReadBufferFromS3InitMicroseconds;
    extern const Event ReadBufferFromS3Microseconds;
    extern const Event ReadBufferFromS3Bytes;
}

namespace DB::Parquet
{

/// Whether `to - from >= gap`, without wrapping around for large `gap` (it comes from unrestricted settings).
static bool gapAtLeast(size_t from, size_t to, size_t gap)
{
    return to >= from && to - from >= gap;
}

static constexpr size_t min_adaptive_gap = 64 << 10;
static constexpr size_t min_footer_read_size = 128 << 10;

/// The whole file, read from an input that is not seekable, in chunks of growing size (as `ArrowIPC::InMemoryFile`).
/// One growing array would be copied every time it grows, and `PODArray` rounds its capacity up to a power of two,
/// so the file took 3 to 6 times its size in memory. Here nothing is copied, and only the last chunk has unused space.
class Prefetcher::InMemoryFile : public MemoryWriteBuffer
{
public:
    InMemoryFile()
        : MemoryWriteBuffer(/*max_total_size_=*/ 0, /*initial_chunk_size_=*/ 64 << 10, /*growth_rate_=*/ 2.0, /*max_chunk_size_=*/ 16 << 20)
    {
    }

    /// Call once the whole file is written.
    void indexChunks()
    {
        for (auto it = chunk_list.begin(); it != chunk_list.end(); ++it)
        {
            size_t size = it == chunk_tail ? position() - it->begin() : it->size();
            chunks.push_back({.data = it->begin(), .offset = total_size});
            total_size += size;
        }
    }

    size_t size() const { return total_size; }

    /// Copies [offset, offset + n) of the file, which may span several chunks.
    void readAt(char * to, size_t n, size_t offset) const
    {
        /// The last chunk that starts at or before `offset`.
        auto chunk = std::upper_bound(chunks.begin(), chunks.end(), offset, [](size_t pos, const Chunk & c) { return pos < c.offset; }) - 1;
        while (n > 0)
        {
            size_t chunk_end = chunk + 1 == chunks.end() ? total_size : (chunk + 1)->offset;
            size_t count = std::min(n, chunk_end - offset);
            memcpy(to, chunk->data + (offset - chunk->offset), count);
            to += count;
            offset += count;
            n -= count;
            ++chunk;
        }
    }

private:
    struct Chunk
    {
        const char * data;
        /// Position of the chunk's first byte in the file.
        size_t offset;
    };

    VectorWithMemoryTracking<Chunk> chunks;
    size_t total_size = 0;
};

Prefetcher::Prefetcher() = default;

void Prefetcher::init(
    ReadBuffer * reader_,
    const ReadOptions & options,
    FormatParserSharedResourcesPtr parser_shared_resources_,
    const std::atomic<int> * is_cancelled,
    RemoteReadCostModel * remote_read_cost_model_)
{
    min_bytes_for_seek = options.min_bytes_for_seek;
    min_bytes_for_page_read = min_bytes_for_seek;
    cache_min_bytes_for_seek = std::min(options.format.parquet.filesystem_cache_min_bytes_for_seek, min_bytes_for_seek);
    cache_min_bytes_for_page_read = std::min(options.format.parquet.filesystem_cache_min_column_chunk_bytes_for_page_read, min_bytes_for_seek);
    bytes_per_read_task = options.bytes_per_read_task;
    parser_shared_resources = parser_shared_resources_;
    determineReadModeAndFileSize(reader_, options, is_cancelled);
    if (read_mode == ReadMode::EntireFileIsInMemory)
    {
        /// A read from memory costs the same however small, so use the thresholds for local files. Those for remote files
        /// (e.g. a compressed file in S3) would copy much more of the file into read buffers.
        min_bytes_for_seek = std::min(min_bytes_for_seek, options.format.parquet.local_read_min_bytes_for_seek);
        min_bytes_for_page_read = min_bytes_for_seek;
        bytes_per_read_task = std::min(bytes_per_read_task / 4, min_bytes_for_seek) * 4;
    }
    /// A page cache miss fetches whole cells, so the time of a read does not describe the requested bytes.
    const bool adapt_gap = options.is_remote_fs && options.format.parquet.adaptive_remote_min_bytes_for_seek && remote_read_cost_model_
        && read_mode == ReadMode::RandomRead && !is_local_file && !readsThroughPageCache();
    remote_read_cost_model = adapt_gap ? remote_read_cost_model_ : nullptr;
    range_sets.resize(1);
}

void Prefetcher::shutdownTasks()
{
    shutdown->shutdown();
}

Prefetcher::~Prefetcher()
{
    shutdownTasks();

    /// Assert that all PrefetchHandle-s were destroyed.
    chassert(std::all_of(requests.begin(), requests.end(), [](const RequestState & req)
    {
        return req.state.load(std::memory_order_relaxed) == RequestState::State::Cancelled;
    }));
}

bool Prefetcher::supportsRandomAccess(ReadBuffer & reader_, const ReadOptions & options)
{
    /// `input_format_allow_seeks`. When seeks are disallowed we read the whole file sequentially
    /// instead of fetching the footer and the needed column ranges.
    if (!options.format.seekable_read || !isBufferWithFileSize(reader_))
        return false;
    auto * seekable = dynamic_cast<SeekableReadBuffer *>(&reader_);
    return seekable && (seekable->supportsReadAt() || seekable->checkIfActuallySeekable());
}

void Prefetcher::determineReadModeAndFileSize(ReadBuffer * reader_, const ReadOptions & options, const std::atomic<int> * is_cancelled)
{
    if (supportsRandomAccess(*reader_, options))
    {
        reader = dynamic_cast<SeekableReadBuffer *>(reader_);
        read_mode = reader->supportsReadAt() ? ReadMode::RandomRead : ReadMode::SeekAndRead;
        if (read_mode == ReadMode::RandomRead)
            fd_reader = dynamic_cast<const ReadBufferFromFileDescriptor *>(reader);
        file_size = getFileSizeFromReadBuffer(*reader);
        if (auto * file_buf = dynamic_cast<ReadBufferFromFileBase *>(reader))
        {
            size_t view_offset = 0;
            is_local_file = file_buf->isRegularLocalFile(&view_offset);
        }
    }

    if (!reader)
    {
        /// Avoid loading the whole file if it's clearly not a parquet file.
        constexpr std::string_view expected_prefix = "PAR1";
        if (!reader_->eof() && reader_->available() >= expected_prefix.size() &&
            memcmp(reader_->position(), expected_prefix.data(), expected_prefix.size()) != 0)
        {
            throw Exception(ErrorCodes::INCORRECT_DATA, "Not a Parquet file (wrong magic bytes at the start)");
        }

        /// A local until it's finalized: if reading throws, it's destroyed during stack unwinding.
        auto file = std::make_unique<InMemoryFile>();
        if (is_cancelled)
            copyData(*reader_, *file, *is_cancelled);
        else
            copyData(*reader_, *file);
        file->finalize();
        file->indexChunks();

        read_mode = ReadMode::EntireFileIsInMemory;
        file_size = file->size();
        entire_file = std::move(file);
        ProfileEvents::increment(ProfileEvents::ParquetPrefetcherReadBytes, file_size);
    }
}

bool Prefetcher::readsInBackground() const
{
    return read_mode == ReadMode::RandomRead && parser_shared_resources && !parser_shared_resources->io_runner.isDisabled();
}

bool Prefetcher::readsThroughPageCache() const
{
    return read_mode == ReadMode::RandomRead && reader->readsThroughPageCache();
}

bool Prefetcher::isRangeCachedLocally(size_t offset, size_t size) const
{
    return read_mode == ReadMode::RandomRead && reader->isRangeCachedLocally(offset, size);
}

void Prefetcher::readSync(char * to, size_t n, size_t offset)
{
    readImpl(to, n, offset, /*read_ahead=*/ false);
    ProfileEvents::increment(ProfileEvents::ParquetPrefetcherUsedBytes, n);
}

void Prefetcher::readImpl(char * to, size_t n, size_t offset, bool read_ahead)
{
    if (offset > file_size || n > file_size - offset)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "File read out of bounds: offset {}, length {}, file size {}", offset, n, file_size);

    /// A read that sent exactly one S3 request on this thread is a sample of that request's time to first byte, bytes and duration.
    const bool measure = remote_read_cost_model && CurrentThread::isInitialized();
    UInt64 requests_before = 0;
    UInt64 first_byte_us_before = 0;
    UInt64 s3_us_before = 0;
    UInt64 s3_bytes_before = 0;
    if (measure)
    {
        const auto & counters = CurrentThread::getProfileEvents();
        requests_before = counters[ProfileEvents::S3GetObject];
        first_byte_us_before = counters[ProfileEvents::ReadBufferFromS3InitMicroseconds];
        s3_us_before = counters[ProfileEvents::ReadBufferFromS3Microseconds];
        s3_bytes_before = counters[ProfileEvents::ReadBufferFromS3Bytes];
    }

    size_t nread = 0;
    switch (read_mode)
    {
        case ReadMode::RandomRead:
            if (fd_reader)
                fd_reader->adviseWillNeedIfNotCached(offset, n);
            nread = reader->readBigAt(to, n, offset, /*progress_callback*/ nullptr);
            ProfileEvents::increment(ProfileEvents::ParquetPrefetcherReadRandomRead);
            ProfileEvents::increment(ProfileEvents::ParquetPrefetcherReadBytes, nread);
            break;
        case ReadMode::SeekAndRead:
        {
            std::lock_guard lock(read_mutex);
            // Seeking to a position above a previous setReadUntilPosition() confuses some of the
            // ReadBuffer implementations.
            reader->setReadUntilEnd();
            reader->seek(offset, SEEK_SET);
            reader->setReadUntilPosition(offset + n);
            /// Return only this task's bytes, but let the executor keep adjacent projected data
            /// in its window for later tasks. Leave gaps between projected ranges unread.
            size_t fetch_end = offset + n;
            if (read_ahead && n != 0)
                fetch_end = std::max(fetch_end, read_ahead_ranges.intervalEndAhead(fetch_end - 1, 0).value_or(fetch_end));
            ByteRangeSet ranges;
            ranges.add({offset, fetch_end - offset});
            reader->setRequestMap(std::move(ranges));
            nread = reader->readBig(to, n);
            ProfileEvents::increment(ProfileEvents::ParquetPrefetcherReadSeekAndRead);
            ProfileEvents::increment(ProfileEvents::ParquetPrefetcherReadBytes, nread);
            break;
        }
        case ReadMode::EntireFileIsInMemory:
            /// The whole file was counted in `ParquetPrefetcherReadBytes` when loaded into memory.
            entire_file->readAt(to, n, offset);
            nread = n;
            ProfileEvents::increment(ProfileEvents::ParquetPrefetcherReadEntireFile);
            break;
    }
    if (nread != n)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected eof: offset {}, length {}, bytes read {}, expected file size {}", offset, n, nread, file_size);

    if (measure)
    {
        const auto & counters = CurrentThread::getProfileEvents();
        const UInt64 first_byte_us = counters[ProfileEvents::ReadBufferFromS3InitMicroseconds] - first_byte_us_before;
        const UInt64 s3_us = counters[ProfileEvents::ReadBufferFromS3Microseconds] - s3_us_before;
        const UInt64 s3_bytes = counters[ProfileEvents::ReadBufferFromS3Bytes] - s3_bytes_before;
        if (counters[ProfileEvents::S3GetObject] - requests_before == 1 && first_byte_us > 0)
            remote_read_cost_model->addRead(s3_bytes, static_cast<double>(s3_us) / 1e6, static_cast<double>(first_byte_us) / 1e6);
    }
}

PrefetchHandle Prefetcher::registerRange(size_t offset, size_t length, bool likely_to_be_used, bool read_ahead, bool is_page_index)
{
    chassert(!ranges_finalized.load(std::memory_order_relaxed));
    if (offset > file_size || length > file_size - offset)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Range out of bounds: offset {}, length {}, file size {}", offset, length, file_size);
    RequestState & req = requests.emplace_back();
    req.length = length;
    req.read_ahead = read_ahead;
    req.allow_incidental_read.store(likely_to_be_used || length < min_bytes_for_seek, std::memory_order_relaxed);
    req.is_page_index = is_page_index;
    /// Created before the push_back so that the request is cancelled if it throws.
    PrefetchHandle handle(&req);
    range_sets[0].ranges.push_back(RangeState {.request = &req, .start = offset, .end = offset + length});
    return handle;
}

void Prefetcher::keepTail(size_t offset, PaddedPODArray<char> && data)
{
    chassert(!ranges_finalized.load(std::memory_order_relaxed));
    if (read_mode == ReadMode::EntireFileIsInMemory || offset > file_size || data.size() > file_size - offset)
        return;
    tail_offset = offset;
    tail = std::move(data);
}

void Prefetcher::finalizeRanges()
{
    bool already_finalized = ranges_finalized.exchange(true);  /// NOLINT(clang-analyzer-deadcode.DeadStores)
    chassert(!already_finalized);
    auto & ranges = range_sets[0].ranges;
    std::sort(ranges.begin(), ranges.end(), [](const RangeState & a, const RangeState & b)
        {
            return a.start < b.start;
        });
    for (size_t i = 0; i < ranges.size(); ++i)
    {
        RequestState * req = ranges[i].request;
        const auto s = req->state.load(std::memory_order_relaxed);
        if (s == RequestState::State::HasRange)
        {
            req->range_idx = i;
            if (read_mode == ReadMode::SeekAndRead && req->read_ahead)
                read_ahead_ranges.add({ranges[i].start, ranges[i].length()});
        }
        else
            chassert(s == RequestState::State::Cancelled);
    }
    /// Gaps shorter than a seek, e.g. the column chunk metadata between the data of two row groups, would end the read ahead
    /// at every row group. Read them, as the tasks would if they coalesced these ranges.
    if (min_bytes_for_seek > 0)
        read_ahead_ranges = read_ahead_ranges.mergeGapsUpTo(min_bytes_for_seek - 1);

    /// The ranges inside the tail get one done task that owns it, so a read that reaches them stops there.
    if (!tail.empty())
    {
        const size_t tail_end = tail_offset + tail.size();
        auto served_from_tail = [&](const RangeState & range)
        {
            return range.end <= tail_end && range.request->state.load(std::memory_order_relaxed) == RequestState::State::HasRange;
        };
        auto first = std::partition_point(
            ranges.begin(), ranges.end(), [&](const RangeState & range) { return range.start < tail_offset; });
        size_t covered = 0;
        size_t served = 0;
        for (auto it = first; it != ranges.end(); ++it)
        {
            if (served_from_tail(*it))
            {
                covered += it->length();
                ++served;
            }
        }
        if (served > 0)
        {
            Task & task = tasks.emplace_back();
            task.offset = tail_offset;
            task.length = tail.size();
            task.buf = std::move(tail);
            task.memory_amplification = covered == 0 ? 1. : static_cast<double>(task.length) / static_cast<double>(covered);
            task.refcount.store(served);
            task.state.store(Task::State::Done);
            for (auto it = first; it != ranges.end(); ++it)
            {
                if (!served_from_tail(*it))
                    continue;
                RequestState * req = it->request;
                req->task = &task;
                req->task_offset = it->start - task.offset;
                req->state.store(RequestState::State::HasTask, std::memory_order_relaxed);
            }
        }
        tail = {};
    }

    /// If everything the reads cover with the cache seek threshold is in a local cache, the cache thresholds replace the file's.
    if ((cache_min_bytes_for_seek < min_bytes_for_seek || cache_min_bytes_for_page_read < min_bytes_for_page_read)
        && read_mode == ReadMode::RandomRead)
    {
        bool all_cached = true;
        std::optional<std::pair<size_t, size_t>> run;
        for (const RangeState & range : ranges)
        {
            if (range.request->state.load(std::memory_order_relaxed) != RequestState::State::HasRange)
                continue;
            if (run && !gapAtLeast(run->second, range.start, cache_min_bytes_for_seek))
            {
                run->second = std::max(run->second, range.end);
                continue;
            }
            if (run && !reader->isRangeCachedLocally(run->first, run->second - run->first))
            {
                all_cached = false;
                break;
            }
            run.emplace(range.start, range.end);
        }
        if (all_cached && run && reader->isRangeCachedLocally(run->first, run->second - run->first))
        {
            min_bytes_for_seek = cache_min_bytes_for_seek;
            min_bytes_for_page_read = cache_min_bytes_for_page_read;
        }
    }
}

void Prefetcher::startPrefetch(const VectorWithMemoryTracking<PrefetchHandle *> & requests_to_start, MemoryUsageDiff * diff, bool page_indexes_only)
{
    chassert(ranges_finalized.load(std::memory_order_relaxed));

    /// Allow the requested ranges can be coalesced with each other even if they're longer than
    /// min_bytes_for_seek.
    for (const PrefetchHandle * handle : requests_to_start)
        if (*handle)
            handle->request->allow_incidental_read.store(true, std::memory_order_relaxed);

    for (PrefetchHandle * handle : requests_to_start)
    {
        if (!*handle)
            continue;
        RequestState * req = handle->request;
        chassert(req);
        pickRangesAndCreateTaskIfNotExists(req, *handle, /*splitting=*/ false, 0, 0, page_indexes_only, std::unique_lock(mutex));
        chassert(req->state.load(std::memory_order_relaxed) == RequestState::State::HasTask);
        const Task * task = req->task;

        if (!handle->memory)
        {
            size_t memory_usage = static_cast<size_t>(static_cast<double>(req->length) * task->memory_amplification);
            handle->memory = MemoryUsageToken(memory_usage, diff);
        }
    }
}

std::optional<size_t> Prefetcher::startPrefetchWithinLimit(
    const VectorWithMemoryTracking<PrefetchHandle *> & requests_to_start, MemoryUsageDiff * diff, size_t max_memory,
    VectorWithMemoryTracking<size_t> * created_task_first_handle)
{
    chassert(ranges_finalized.load(std::memory_order_relaxed));
    if (created_task_first_handle)
        created_task_first_handle->clear();

    UnorderedSetWithMemoryTracking<const RequestState *> requests_set;
    VectorWithMemoryTracking<PrefetchHandle *> handles;
    for (PrefetchHandle * handle : requests_to_start)
        if (*handle && !handle->memory && requests_set.insert(handle->request).second)
            handles.push_back(handle);

    VectorWithMemoryTracking<Task *> new_tasks;
    size_t charged = 0;
    {
        std::unique_lock lock(mutex);

        /// A new task spans a run of these ranges with gaps below min_bytes_for_seek, plus its buffer's padding.
        size_t bound = 0;
        VectorWithMemoryTracking<std::pair<size_t, size_t>> ranges_to_read;
        for (const PrefetchHandle * handle : handles)
        {
            const RequestState * req = handle->request;
            if (req->state.load(std::memory_order_acquire) == RequestState::State::HasTask)
            {
                bound += static_cast<size_t>(static_cast<double>(req->length) * req->task->memory_amplification);
            }
            else
            {
                const RangeState & range = range_sets.at(req->range_set_idx).ranges.at(req->range_idx);
                ranges_to_read.emplace_back(range.start, range.end);
                bound += PaddedPODArray<char>::pad_left + PaddedPODArray<char>::pad_right;
            }
        }
        std::sort(ranges_to_read.begin(), ranges_to_read.end());
        for (size_t i = 0; i < ranges_to_read.size();)
        {
            auto [start, end] = ranges_to_read[i];
            for (++i; i < ranges_to_read.size() && !gapAtLeast(end, ranges_to_read[i].first, min_bytes_for_seek); ++i)
                end = std::max(end, ranges_to_read[i].second);
            bound += end - start;
        }
        if (bound > max_memory)
            return std::nullopt;

        for (const PrefetchHandle * handle : handles)
            if (Task * task = pickRangesAndCreateTaskLocked(handle->request, /*splitting=*/ false, 0, 0, &requests_set))
                new_tasks.push_back(task);

        for (PrefetchHandle * handle : handles)
        {
            const RequestState * req = handle->request;
            chassert(req->state.load(std::memory_order_relaxed) == RequestState::State::HasTask);
            size_t memory_usage = static_cast<size_t>(static_cast<double>(req->length) * req->task->memory_amplification);
            handle->memory = MemoryUsageToken(memory_usage, diff);
            charged += memory_usage;
        }

        if (created_task_first_handle)
        {
            UnorderedSetWithMemoryTracking<const Task *> not_seen(new_tasks.begin(), new_tasks.end());
            for (size_t pos = 0; pos < requests_to_start.size() && !not_seen.empty(); ++pos)
            {
                const PrefetchHandle * handle = requests_to_start[pos];
                if (*handle && not_seen.erase(handle->request->task))
                    created_task_first_handle->push_back(pos);
            }
            chassert(not_seen.empty());
        }
    }

    for (Task * task : new_tasks)
        scheduleTask(task);
    return charged;
}

bool Prefetcher::hasIncidentalRangesNear(const VectorWithMemoryTracking<std::pair<size_t, size_t>> & own_ranges)
{
    chassert(ranges_finalized.load(std::memory_order_relaxed));
    auto own = own_ranges;
    std::sort(own.begin(), own.end());
    /// The largest end of `own[0..i]`, which may overlap.
    VectorWithMemoryTracking<size_t> max_end(own.size());
    for (size_t i = 0; i < own.size(); ++i)
        max_end[i] = std::max(own[i].second, i ? max_end[i - 1] : 0);

    std::lock_guard lock(mutex);
    for (const RangeState & range : range_sets.at(0).ranges)
    {
        if (range.request->state.load(std::memory_order_relaxed) != RequestState::State::HasRange
            || !range.request->allow_incidental_read.load(std::memory_order_relaxed))
            continue;
        /// The own ranges before `next` start at or before the range, the others after it.
        size_t next = std::upper_bound(own.begin(), own.end(), range.start,
            [](size_t offset, const std::pair<size_t, size_t> & own_range) { return offset < own_range.first; }) - own.begin();
        bool is_own = next > 0 && range.end <= max_end[next - 1];
        bool is_near = (next > 0 && range.start < max_end[next - 1] + min_bytes_for_seek)
            || (next < own.size() && own[next].first < range.end + min_bytes_for_seek);
        if (is_near && !is_own)
            return true;
    }
    return false;
}

bool Prefetcher::extendsAdjacentRanges(const AdjacentRanges & run, const AdjacentRanges & next) const
{
    return next.first_range_idx == run.last_range_idx + 1 && (next.begin <= run.end || next.begin - run.end < min_bytes_for_seek);
}

bool Prefetcher::readsSeparately(const VectorWithMemoryTracking<PrefetchHandle *> & handles)
{
    chassert(ranges_finalized.load(std::memory_order_relaxed));

    UnorderedSetWithMemoryTracking<const RequestState *> own;
    for (const PrefetchHandle * handle : handles)
        if (*handle)
            own.insert(handle->request);

    UnorderedSetWithMemoryTracking<const RequestState *> covered;
    covered.reserve(own.size());

    std::lock_guard lock(mutex);
    bool any_unread = false;
    for (const PrefetchHandle * handle : handles)
    {
        if (!*handle)
            continue;
        const RequestState * req = handle->request;
        if (covered.contains(req) || req->state.load(std::memory_order_acquire) != RequestState::State::HasRange)
            continue;
        any_unread = true;
        /// Must pick the same ranges, in the same order, as startPrefetch.
        auto picked = pickRangesLocked(req, /*splitting=*/ false, 0, 0, &own, /*allow_incidental=*/ true, /*page_indexes_only=*/ false);
        const auto & ranges = range_sets.at(req->range_set_idx).ranges;
        for (size_t idx = picked.start_idx; idx < picked.end_idx; ++idx)
        {
            const RequestState * range_req = ranges[idx].request;
            if (own.contains(range_req))
                covered.insert(range_req);
            else if (range_req->state.load(std::memory_order_relaxed) == RequestState::State::HasRange)
                return false;
        }
    }
    return any_unread;
}

std::optional<Prefetcher::AdjacentRanges> Prefetcher::getAdjacentRanges(const VectorWithMemoryTracking<PrefetchHandle *> & handles)
{
    chassert(ranges_finalized.load(std::memory_order_relaxed));

    VectorWithMemoryTracking<size_t> range_indices;
    range_indices.reserve(handles.size());

    std::lock_guard lock(mutex);
    const auto & ranges = range_sets.at(0).ranges;
    for (const PrefetchHandle * handle : handles)
    {
        if (!*handle)
            continue;
        const RequestState * req = handle->request;
        if (req->range_set_idx != 0 || req->range_idx >= ranges.size() || ranges[req->range_idx].request != req)
            return std::nullopt;
        range_indices.push_back(req->range_idx);
    }
    if (range_indices.empty())
        return std::nullopt;

    std::sort(range_indices.begin(), range_indices.end());
    range_indices.erase(std::unique(range_indices.begin(), range_indices.end()), range_indices.end());

    const RangeState & first = ranges[range_indices.front()];
    AdjacentRanges res{.first_range_idx = range_indices.front(), .last_range_idx = range_indices.back(), .begin = first.start, .end = first.end};
    for (size_t i = 1; i < range_indices.size(); ++i)
    {
        const RangeState & range = ranges[range_indices[i]];
        if (range_indices[i] != range_indices[i - 1] + 1 || (range.start > res.end && range.start - res.end >= min_bytes_for_seek))
            return std::nullopt;
        res.end = std::max(res.end, range.end);
    }
    return res;
}

VectorWithMemoryTracking<PrefetchHandle> Prefetcher::splitRange(
    PrefetchHandle request, const VectorWithMemoryTracking<std::pair</*global_offset*/ size_t, /*length*/ size_t>> & subranges, bool likely_to_be_used)
{
    chassert(ranges_finalized.load(std::memory_order_relaxed));
    chassert(std::is_sorted(subranges.begin(), subranges.end()));
    chassert(!subranges.empty());
    chassert(!request.memory); // prefetch not requested

    RequestState * parent_req = request.request;
    VectorWithMemoryTracking<PrefetchHandle> out_handles;

    {
        std::unique_lock lock(mutex);

        /// Allocate RequestState-s.
        out_handles.reserve(subranges.size());
        for (size_t i = 0; i < subranges.size(); ++i)
            out_handles.push_back(PrefetchHandle(&requests.emplace_back()));

        if (parent_req->state.load(std::memory_order_relaxed) == RequestState::State::HasRange)
        {
            auto & ranges = range_sets[parent_req->range_set_idx].ranges;
            const auto & range = ranges.at(parent_req->range_idx);

            size_t subrange_start = UINT64_MAX;
            size_t subrange_end = 0;
            for (const auto & [start, length] : subranges)
            {
                /// `start > range.end` has to be checked separately: `range.end - start` would
                /// underflow and let a subrange past the end of the range through.
                if (start < range.start || start > range.end || length > range.end - start)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Subrange out of bounds: [{}, {}) not in [{}, {})", start, start + length, range.start, range.end);
                subrange_start = std::min(subrange_start, start);
                subrange_end = std::max(subrange_end, start + length);
            }

            /// The range is in `read_ahead_ranges` as a whole. If pages were pruned from it, reading ahead from a subrange would fetch
            /// them, so the subranges read ahead only if they cover the range up to gaps shorter than a seek.
            bool read_ahead = parent_req->read_ahead && !gapAtLeast(range.start, subrange_start, min_bytes_for_seek)
                && !gapAtLeast(subrange_end, range.end, min_bytes_for_seek);
            for (size_t i = 1; read_ahead && i < subranges.size(); ++i)
                read_ahead = !gapAtLeast(subranges[i - 1].first + subranges[i - 1].second, subranges[i].first, min_bytes_for_seek);

            /// If the request is already short, don't split it, and try to coalesce with other ranges.
            if (range.length() < min_bytes_for_page_read)
            {
                parent_req->read_ahead = read_ahead;
                pickRangesAndCreateTaskIfNotExists(parent_req, request, /*splitting=*/ true, subrange_start, subrange_end, /*page_indexes_only=*/ false, std::move(lock));
            }
            else
            {
                /// Normal case: actually split the range.
                ///
                /// We put the split ranges into a new universe instead of inserting into the middle
                /// of the existing RangeSet. This allows us to use a sorted array instead of a slow
                /// tree (e.g. std::map), but introduces a limitation: ranges produced by a split can only
                /// be coalesced among each other, not with other ranges (non-split ranges or ranges from
                /// other splits). (I just guessed that this would be a better tradeoff, didn't benchmark it.)
                size_t new_range_set_idx = range_sets.size();
                auto & new_ranges = range_sets.emplace_back().ranges;
                new_ranges.reserve(subranges.size());
                for (size_t i = 0; i < subranges.size(); ++i)
                {
                    const auto [start, length] = subranges[i];
                    RequestState * req = out_handles[i].request;
                    req->state.store(RequestState::State::HasRange, std::memory_order_relaxed);
                    req->allow_incidental_read.store(likely_to_be_used || length < min_bytes_for_seek);
                    req->range_set_idx = new_range_set_idx;
                    req->range_idx = i;
                    req->length = length;
                    req->read_ahead = read_ahead;

                    RangeState & r = new_ranges.emplace_back();
                    r.start = start;
                    r.end = start + length;
                    r.request = req;
                }

                request.reset(/*diff=*/ nullptr);
                return out_handles;
            }
        }
    } // unlock mutex

    chassert(parent_req->state.load(std::memory_order_relaxed) == RequestState::State::HasTask);
    Task * task = parent_req->task;

    /// The parent range was already coalesced into a task, so the check above was skipped. Validate
    /// against the task instead, before touching refcount or RequestState-s: `task_offset` below is
    /// otherwise unchecked and getRangeData would hand out a span outside the task's buffer.
    size_t task_end = task->offset + task->length;
    for (const auto & [start, length] : subranges)
        if (start < task->offset || start > task_end || length > task_end - start)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Subrange out of bounds: [{}, {}) not in read task [{}, {})", start, start + length, task->offset, task_end);

    task->refcount.fetch_add(subranges.size());

    for (size_t i = 0; i < subranges.size(); ++i)
    {
        RequestState * req = out_handles[i].request;
        req->state.store(RequestState::State::HasTask, std::memory_order_relaxed);
        req->task = task;
        req->length = subranges[i].second;
        req->task_offset = subranges[i].first - task->offset;
    }

    request.reset(/*diff=*/ nullptr);
    return out_handles;
}

void Prefetcher::pickRangesAndCreateTaskIfNotExists(RequestState * initial_req, const PrefetchHandle &, bool splitting, size_t start_offset, size_t end_offset, bool page_indexes_only, std::unique_lock<std::mutex> lock)
{
    chassert(lock.owns_lock());
    Task * task = pickRangesAndCreateTaskLocked(initial_req, splitting, start_offset, end_offset, /*coalesce_only=*/ nullptr, page_indexes_only);
    lock.unlock();
    if (task)
        scheduleTask(task);
}

size_t Prefetcher::adaptiveGap() const
{
    size_t gap = remote_read_cost_model ? remote_read_cost_model->breakEvenGap() : 0;
    if (gap == 0)
        return 0;
    gap = std::max(gap, min_adaptive_gap);
    return gap < min_bytes_for_seek ? gap : 0;
}

size_t Prefetcher::remoteFooterReadSize(size_t default_size) const
{
    const size_t gap = adaptiveGap();
    if (gap == 0)
        return default_size;
    return std::min(default_size, std::max(gap, min_footer_read_size));
}

Prefetcher::PickedRanges Prefetcher::pickRangesLocked(
    const RequestState * initial_req, bool splitting, size_t start_offset, size_t end_offset,
    const UnorderedSetWithMemoryTracking<const RequestState *> * coalesce_set, bool allow_incidental, bool page_indexes_only) const
{
    const size_t adaptive_gap = adaptiveGap();
    const size_t max_gap = adaptive_gap ? adaptive_gap : min_bytes_for_seek;
    auto may_coalesce = [coalesce_set, allow_incidental, page_indexes_only](const RequestState * req)
    {
        if (coalesce_set && coalesce_set->contains(req))
            return true;
        if (!allow_incidental)
            return false;
        if (page_indexes_only)
            return req->is_page_index;
        return req->allow_incidental_read.load(std::memory_order_relaxed);
    };
    size_t range_set_idx = initial_req->range_set_idx;
    size_t range_idx = initial_req->range_idx;
    const auto & ranges = range_sets.at(range_set_idx).ranges;
    chassert(ranges.at(range_idx).request == initial_req);
    if (!splitting)
    {
        start_offset = ranges[range_idx].start;
        end_offset = ranges[range_idx].end;
    }

    /// Try to extend the task's range in both directions to cover more request ranges, as long
    /// as gaps between them are shorter than max_gap.

    size_t start_idx = range_idx;
    size_t end_idx = range_idx + 1;
    size_t total_length_of_covered_ranges = end_offset - start_offset;

    /// Go left.
    size_t initial_offset = start_offset;
    for (size_t idx = range_idx; idx > 0; --idx)
    {
        const RangeState & r = ranges[idx - 1];
        if (gapAtLeast(r.end, start_offset, max_gap) || // short gap
            gapAtLeast(r.start, initial_offset, bytes_per_read_task) || // task not too big
            !may_coalesce(r.request)) // range wants to be coalesced
            break;

        const auto s = r.request->state.load(std::memory_order_relaxed);
        if (s == RequestState::State::HasRange)
        {
            /// Include this range in the task.
            start_idx = idx - 1;
            total_length_of_covered_ranges += r.length();
            start_offset = std::min(start_offset, r.start);
            /// A range found to the left may extend past the current end (e.g. when ranges
            /// share the same start offset but have different lengths, and the sort placed
            /// the longer range first). We must extend end_offset to cover it.
            end_offset = std::max(end_offset, r.end);
        }
        else if (s != RequestState::State::Cancelled)
        {
            /// Range already has a task. No need to scan further, the other task already did that.
            chassert(s == RequestState::State::HasTask);
            break;
        }
        else
        {
            /// Keep going past a cancelled range, but don't update start_idx/start_offset until we
            /// hit a non-cancelled range.
        }
    }

    /// Go right.
    initial_offset = end_offset;
    for (size_t idx = range_idx + 1; idx < ranges.size(); ++idx)
    {
        /// `end_idx` only advances past accepted ranges, so it would stay on a cancelled one.
        const RangeState & r = ranges[idx];
        if (gapAtLeast(end_offset, r.start, max_gap) ||
            gapAtLeast(initial_offset, r.end, bytes_per_read_task) ||
            !may_coalesce(r.request))
            break;

        const auto s = r.request->state.load(std::memory_order_relaxed);
        if (s == RequestState::State::HasRange)
        {
            end_idx = idx + 1;
            total_length_of_covered_ranges += r.length();
            end_offset = std::max(end_offset, r.end);
            /// (This currently doesn't do anything because ranges are sorted by `start`, but why not.)
            start_offset = std::min(start_offset, r.start);
        }
        else if (s != RequestState::State::Cancelled)
        {
            chassert(s == RequestState::State::HasTask);
            break;
        }
    }

    return PickedRanges{.start_idx = start_idx, .end_idx = end_idx, .start_offset = start_offset, .end_offset = end_offset,
        .total_length_of_covered_ranges = total_length_of_covered_ranges, .adaptive_gap = adaptive_gap};
}

Prefetcher::Task * Prefetcher::pickRangesAndCreateTaskLocked(RequestState * initial_req, bool splitting, size_t start_offset, size_t end_offset, const UnorderedSetWithMemoryTracking<const RequestState *> * coalesce_only, bool page_indexes_only)
{
    /// Re-check state after locking mutex.
    switch (initial_req->state.load(std::memory_order_acquire))
    {
        case RequestState::State::Cancelled: // impossible, we hold a PrefetchHandle
            chassert(false);
            break;
        case RequestState::State::HasRange:
            break;
        case RequestState::State::HasTask:
            /// Another thread created a task while we were locking the mutex.
            return nullptr;
    }
    auto picked = pickRangesLocked(initial_req, splitting, start_offset, end_offset, coalesce_only, /*allow_incidental=*/ coalesce_only == nullptr, page_indexes_only);
    const auto & ranges = range_sets.at(initial_req->range_set_idx).ranges;

    /// Create task.
    Task & task = tasks.emplace_back();
    task.offset = picked.start_offset;
    task.length = picked.end_offset - task.offset;
    task.read_ahead = initial_req->read_ahead;
    /// All covered ranges can be empty, e.g. column chunks with zero length in a malformed file. Then
    /// the ratio would be NaN or infinity, which is UB to convert to size_t in `startPrefetch`. The
    /// memory usage of such requests is their length, i.e. zero.
    if (picked.total_length_of_covered_ranges == 0)
        task.memory_amplification = 1.;
    else
        task.memory_amplification = 1. * static_cast<double>(task.length) / static_cast<double>(picked.total_length_of_covered_ranges);
    size_t initial_refcount = picked.end_idx - picked.start_idx + 1;
    task.refcount.store(initial_refcount);

    size_t actual_refcount = 0;
    for (size_t idx = picked.start_idx; idx < picked.end_idx; ++idx)
    {
        const RangeState & range = ranges[idx];
        RequestState * req = range.request;
        /// A cancelled request may have had a task, which `PrefetchHandle::reset` reads without the mutex.
        if (req->state.load(std::memory_order_relaxed) == RequestState::State::Cancelled)
            continue;
        req->task = &task;
        /// `task.offset` is the minimum over the ranges in state `HasRange`; a cancelled range in
        /// this span took no part in that minimum and can start before the task. Its `task_offset`
        /// is never read - the compare-exchange below fails for it - so keep the value and drop the
        /// wraparound.
        req->task_offset = common::subIgnoreOverflow(range.start, task.offset);

        RequestState::State s = RequestState::State::HasRange;
        if (req->state.compare_exchange_strong(s, RequestState::State::HasTask))
            actual_refcount += 1;
        else
            chassert(s == RequestState::State::Cancelled);
    }

    chassert(actual_refcount > 0);
    decreaseTaskRefcount(&task, initial_refcount - actual_refcount);
    if (picked.adaptive_gap)
        ProfileEvents::increment(ProfileEvents::ParquetPrefetcherAdaptiveGapReads);

    return &task;
}

void Prefetcher::decreaseTaskRefcount(Task * task, size_t amount)
{
    size_t c = task->refcount.fetch_sub(amount, std::memory_order_acq_rel);
    chassert(c >= amount);
    if (c != amount)
        return;

    if (task->state.exchange(Task::State::Deallocated) != Task::State::Running)
    {
        task->buf = {};
        task->cached_region.reset();
    }
}

void Prefetcher::scheduleTask(Task * task)
{
    if (parser_shared_resources && !parser_shared_resources->io_runner.isDisabled())
        parser_shared_resources->io_runner([this, task, _shutdown = shutdown]
            {
                std::shared_lock shutdown_lock(*_shutdown, std::try_to_lock);
                if (!shutdown_lock.owns_lock())
                    return;
                runTask(task);
            });
}

std::span<const char> Prefetcher::getRangeData(const PrefetchHandle & request)
{
    RequestState * req = request.request;
    chassert(req->state == RequestState::State::HasTask);
    Task * task = req->task;
    Task::State s = task->state.load(std::memory_order_acquire);
    if (s == Task::State::Scheduled || s == Task::State::Running)
    {
        Stopwatch wait_time;

        if (s == Task::State::Scheduled)
        {
            s = runTask(task);
            chassert(s != Task::State::Scheduled);
        }

        if (s == Task::State::Running) // (not `else`, the runTask above may return Running)
        {
            task->completion.wait();
            s = task->state.load();
        }

        ProfileEvents::increment(ProfileEvents::ParquetFetchWaitTimeMicroseconds, wait_time.elapsedMicroseconds());
    }
    if (s == Task::State::Exception)
        rethrowException(task);
    chassert(s == Task::State::Done);

    /// Both `buf` and `cached_region` below cover at least [task->offset, task->offset + task->length).
    /// Checked instead of asserted: handing out a span past the end would be a segfault in release builds.
    if (req->task_offset > task->length || req->length > task->length - req->task_offset)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Prefetched range [{}, {}) is outside its read task [{}, {})",
            task->offset + req->task_offset, task->offset + req->task_offset + req->length, task->offset, task->offset + task->length);

    /// The same range can be requested many times (e.g. once per page), count it once.
    if (!req->data_used.load(std::memory_order_relaxed) && !req->data_used.exchange(true, std::memory_order_relaxed))
        ProfileEvents::increment(ProfileEvents::ParquetPrefetcherUsedBytes, req->length);

    if (task->cached_region.has_value())
    {
        /// Zero-copy path: serve data directly from cache cells.
        size_t req_file_offset = task->offset + req->task_offset;

        const auto & r = task->cached_region.value();
        chassert(r.file_offset <= req_file_offset);
        chassert(r.file_offset + r.size >= req_file_offset + req->length);

        size_t offset_in_region = req_file_offset - r.file_offset;

        return std::span(r.data + offset_in_region, req->length);
    }

    chassert(req->task_offset + req->length <= task->buf.size());
    return std::span(task->buf.data() + req->task_offset, req->length);
}

Prefetcher::Task::State Prefetcher::runTask(Task * task)
{
    auto s = Task::State::Scheduled;
    if (!task->state.compare_exchange_strong(s, Task::State::Running))
        return s;
    auto final_state = Task::State::Done;
    try
    {
        /// When the reader supports zero-copy cached reads, get retained cache cells
        /// instead of allocating a buffer and copying data into it.
        if (read_mode == ReadMode::RandomRead && reader->supportsReadAtRetainCells() && task->length > 0)
        {
            auto cached_regions = reader->readBigAtRetainCells(task->length, task->offset);
            chassert(!cached_regions.empty());

            if (cached_regions.size() == 1)
            {
                /// We got lucky and the Task's range is all in one cache cell. Zero-copy it.
                auto & cr = cached_regions[0];
                task->cached_region = Task::CachedReadRegion{
                    .handle = std::move(cr.handle),
                    .data = cr.data,
                    .size = cr.size,
                    .file_offset = cr.file_offset,
                };
            }
            else
            {
                /// If the data spans multiple cache blocks, pre-assemble it into task->buf now
                /// (on the single-threaded producer side) to avoid a data race in getRangeData,
                /// where multiple consumer threads could try to lazily populate task->buf concurrently.
                if (cached_regions.size() > 1)
                {
                    task->buf.resize_exact(task->length);
                    size_t copied = 0;
                    for (const auto & region : cached_regions)
                    {
                        memcpy(task->buf.data() + copied, region.data, region.size);
                        copied += region.size;
                    }
                    chassert(copied == task->length);
                }
            }

            ProfileEvents::increment(ProfileEvents::ParquetPrefetcherReadRandomRead);
            ProfileEvents::increment(ProfileEvents::ParquetPrefetcherReadBytes, task->length);
        }
        else
        {
            task->buf.resize_exact(task->length);
            readImpl(task->buf.data(), task->length, task->offset, task->read_ahead);
        }
    }
    catch (...)
    {
        final_state = Task::State::Exception;
        std::lock_guard lock(exception_mutex);
        task->exception = std::current_exception();
    }

    s = Task::State::Running;
    if (task->state.compare_exchange_strong(s, final_state))
    {
        s = final_state;
    }
    else
    {
        chassert(s == Task::State::Deallocated);
        task->buf = {};
        task->cached_region.reset();
    }

    task->completion.notify();

    return s;
}

void Prefetcher::rethrowException(Task * task)
{
    std::lock_guard lock(exception_mutex);
    /// Each waiter gets a private copy so callers can safely mutate it (addMessage())
    std::rethrow_exception(copyMutableException(task->exception));
}

PrefetchHandle::PrefetchHandle(RequestState * request_) : request(request_) {}

PrefetchHandle::PrefetchHandle(PrefetchHandle && rhs) noexcept
{
    *this = std::move(rhs);
}

PrefetchHandle & PrefetchHandle::operator=(PrefetchHandle && rhs) noexcept
{
    // Shouldn't assign to nonempty handles because deallocation wouldn't be recorded in MemoryUsageDiff.
    chassert(!memory);

    reset(nullptr);
    request = std::exchange(rhs.request, nullptr);
    return *this;
}

PrefetchHandle::~PrefetchHandle()
{
    reset(nullptr);
}

void PrefetchHandle::reset(MemoryUsageDiff * diff)
{
    if (!request)
        return;

    if (diff)
        memory.reset(diff);

    if (request->state.exchange(RequestState::State::Cancelled) == RequestState::State::HasTask)
        Prefetcher::decreaseTaskRefcount(request->task, 1);

    request = nullptr;
}

}
