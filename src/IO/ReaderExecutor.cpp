#include <IO/ReaderExecutor.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ByteRangeSet.h>
#include <Interpreters/Cache/EncryptionHeaderCache.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryPressureMonitor.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <functional>
#include <limits>

namespace ProfileEvents
{
    extern const Event ReaderExecutorSourceRequests;
    extern const Event ReaderExecutorBytesFromSource;
    extern const Event ReaderExecutorBytesOutsideRequestMap;
    extern const Event ReaderExecutorDeliveredBytes;
    extern const Event ReaderExecutorCacheGetRequests;
    extern const Event ReaderExecutorCachePopulateRequests;
    extern const Event ReaderExecutorIncompleteConnections;
    extern const Event ReaderExecutorWorkMicroseconds;
    extern const Event ReaderExecutorDecryptMicroseconds;
    extern const Event ReaderExecutorModeledCostMicroseconds;
    extern const Event ReaderExecutorLongConnectionOpened;
    extern const Event ReaderExecutorLongConnectionHits;
    extern const Event ReaderExecutorLongConnectionFallbacks;
    extern const Event ReaderExecutorLongConnectionBytes;
    extern const Event ReaderExecutorConcurrentDownloadWaits;
    extern const Event ReaderExecutorConcurrentDownloadWaitTimeouts;
    extern const Event ReaderExecutorConcurrentDownloadWaitMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric ReaderExecutorActive;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// A table of another extent does not compile, so a new level cannot leave a zero divisor behind.
using PressureReduction = std::array<size_t, static_cast<size_t>(MemoryPressureLevel::Count)>;

/// A window is what one `readNextWindow` serves; a block is the unit it is read and stored in - one
/// `ChainedBuffers` node; the look-ahead is the range the `ReadPlan` resolves, and so pins.
constexpr auto WINDOW_REDUCTION = std::to_array<size_t>({1, 4, 16, 64});
constexpr auto BLOCK_REDUCTION = std::to_array<size_t>({1, 2, 2, 8});
constexpr auto PLAN_LOOK_AHEAD_REDUCTION = std::to_array<size_t>({1, 2, 8, 32});

size_t sizeAtPressure(MemoryPressureLevel pressure, size_t base, const PressureReduction & reduction)
{
    const size_t reduced = base / reduction[static_cast<size_t>(pressure)];
    return std::min(std::max(reduced, MIN_READER_EXECUTOR_SIZE), base);
}

}

/// Read `chunk` bytes into `dest` with no intermediate copy when the buffer honors an external
/// buffer; buffers with a fixed internal buffer (async, mmap, O_DIRECT) fall back to `read`. A
/// return below `chunk` means EOF.
static size_t readIntoBlock(ReadBuffer & buf, char * dest, size_t chunk)
{
    if (!buf.supportsExternalBufferMode())
        return buf.read(dest, chunk);

    size_t total = 0;
    while (total < chunk)
    {
        buf.set(dest + total, chunk - total);
        if (!buf.next())
            break;
        const size_t got = buf.available();
        if (got == 0)
            break;
        buf.position() = buf.buffer().end();
        total += got;
    }
    return total;
}

void ReaderExecutor::Stats::add(Counter c, UInt64 value)
{
    values[c] += value;
    /// Each counter emits its ProfileEvent; cost-model counters also add the modeled-cost weight.
    switch (c)
    {
        case SourceRequests:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorSourceRequests, value);
            ProfileEvents::increment(ProfileEvents::ReaderExecutorModeledCostMicroseconds, 30000 * value);
            break;
        case BytesFromSource:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorBytesFromSource, value);
            ProfileEvents::increment(ProfileEvents::ReaderExecutorModeledCostMicroseconds, 20000ULL * value / (1024 * 1024));
            break;
        case BytesOutsideRequestMap:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorBytesOutsideRequestMap, value);
            break;
        case DeliveredBytes:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorDeliveredBytes, value);
            break;
        case IncompleteConnections:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorIncompleteConnections, value);
            ProfileEvents::increment(ProfileEvents::ReaderExecutorModeledCostMicroseconds, 5000 * value);
            break;
        case CacheGetRequests:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorCacheGetRequests, value);
            ProfileEvents::increment(ProfileEvents::ReaderExecutorModeledCostMicroseconds, 50 * value);
            break;
        case CachePopulateRequests:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorCachePopulateRequests, value);
            ProfileEvents::increment(ProfileEvents::ReaderExecutorModeledCostMicroseconds, 100 * value);
            break;
        case WorkMicroseconds:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorWorkMicroseconds, value);
            break;
        case DecryptMicroseconds:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorDecryptMicroseconds, value);
            break;
        case LongConnectionOpened:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorLongConnectionOpened, value);
            break;
        case LongConnectionHits:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorLongConnectionHits, value);
            break;
        case LongConnectionFallbacks:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorLongConnectionFallbacks, value);
            break;
        case LongConnectionBytes:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorLongConnectionBytes, value);
            break;
        case ConcurrentDownloadWaits:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorConcurrentDownloadWaits, value);
            break;
        case ConcurrentDownloadWaitTimeouts:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorConcurrentDownloadWaitTimeouts, value);
            break;
        case ConcurrentDownloadWaitMicroseconds:
            ProfileEvents::increment(ProfileEvents::ReaderExecutorConcurrentDownloadWaitMicroseconds, value);
            break;
        case NumCounters:
            break;
    }
}

ReaderExecutor::ReaderExecutor(
    std::shared_ptr<IFileBasedSourceReader> source_,
    const StoredObjects & objects,
    Options options)
    : source(std::move(source_))
    , window_size(options.window_size)
    , block_size(options.block_size)
    , fetch_tracker(ReadContinuityTracker::Options{.bridgeable_gap = options.min_bytes_for_seek})
    , long_connection_limit(std::move(options.long_connection_limit))
    , encryption_header_cache(std::move(options.encryption_header_cache))
    , cache_chain(std::move(options.cache_chain))
    , min_bytes_for_seek(options.min_bytes_for_seek)
    , max_tail_for_drain(options.max_tail_for_drain)
    , plan_look_ahead(options.plan_look_ahead)
    , active_metric(CurrentMetrics::ReaderExecutorActive)
{
    /// `getReadSettings` enforces it; `sampleWindowSizes` keeps it at every pressure level.
    chassert(plan_look_ahead >= 2 * window_size);
    offset_map.build(objects);
    log_file_path = objects.empty() ? "" : objects.front().remote_path;
    LOG_DEBUG(log, "Created: source={}, objects={}, total_size={}, block_size={}, long_connections={}",
        source ? source->name() : "none", objects.size(), offset_map.totalSize(), block_size,
        long_connection_limit != nullptr);
}

ReaderExecutor::ReaderExecutor(
    std::shared_ptr<IFileBasedSourceReader> source_,
    const StoredObjects & objects)
    : ReaderExecutor(std::move(source_), objects, Options{})
{
}

ReaderExecutor::~ReaderExecutor()
{
    /// `dropLongConnection` is best-effort and non-throwing, but guard anyway so nothing escapes
    /// the destructor.
    try
    {
        /// No window is in flight here, so sample the level for the drain buffer.
        dropLongConnection(sampleWindowSizes());
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to release a held source connection on destruction");
    }

    LOG_DEBUG(log,
        "Destroyed: file={} src_reqs={} from_source={} outside_map={} requested={} work_us={}",
        log_file_path, stats.get(Stats::SourceRequests), stats.get(Stats::BytesFromSource),
        stats.get(Stats::BytesOutsideRequestMap), stats.get(Stats::DeliveredBytes), stats.get(Stats::WorkMicroseconds));
}

size_t ReaderExecutor::LongConnection::readInto(char * dst, size_t want)
{
    if (want == 0)
        return 0;
    const size_t got = readIntoBlock(*buffer, dst, want);
    current_position += got;
    return got;
}

size_t ReaderExecutor::LongConnection::skipForward(size_t gap, size_t block_bytes)
{
    /// Discard through a scratch block: the bytes cross the wire but a fresh source request is
    /// saved. Short only at EOF.
    if (gap == 0)
        return 0;
    const size_t scratch_size = std::min(gap, block_bytes);
    auto scratch = std::make_shared<OwnedChainedBuffer>(scratch_size);
    size_t skipped = 0;
    while (skipped < gap)
    {
        const size_t got = readIntoBlock(*buffer, scratch->data(), std::min(gap - skipped, scratch_size));
        if (got == 0)
            break;
        skipped += got;
    }
    current_position += skipped;
    return skipped;
}

ReaderExecutor::LongConnection::DrainResult
ReaderExecutor::LongConnection::drainTail(size_t max_tail, size_t block_bytes, LoggerPtr logger) noexcept
{
    if (current_position >= read_until)
        return {};
    const size_t tail = read_until - current_position;
    if (tail > max_tail)
        return {};
    /// The drained tail only returns the connection to the keep-alive pool, so a read error here
    /// must not abort the query: swallow it and report the failure via `DrainResult::failed`.
    try
    {
        return {.bytes = skipForward(tail, block_bytes), .failed = false};
    }
    catch (...)
    {
        tryLogCurrentException(logger, "Failed to drain a held source connection; releasing it as incomplete");
        return {.bytes = 0, .failed = true};
    }
}

size_t ReaderExecutor::clampReach(size_t predicted_end, size_t phys_pos) const
{
    /// Bound the run-anchored predicted end (physical) to `[phys_pos, physical file end]`;
    /// with an unknown total size there is no end to clamp to.
    size_t end = std::max(predicted_end, phys_pos);
    if (!offset_map.hasUnknownSize())
        end = std::min(end, offset_map.totalSize());
    return end;
}

size_t ReaderExecutor::requestRunEnd(size_t block_bytes) const
{
    const size_t file_end = offset_map.hasUnknownSize() ? std::numeric_limits<size_t>::max() : offset_map.totalSize();
    if (!request_runs)
        return file_end;
    const std::optional<size_t> run_end = request_runs->intervalEndAhead(position, min_bytes_for_seek);
    /// Outside the map, serve one block at a time.
    const size_t end = run_end ? toPhysical(*run_end) : toPhysical(position) + block_bytes;
    return std::min(end, file_end);
}

size_t ReaderExecutor::longConnectionReach(size_t block_bytes) const
{
    if (request_map)
        return requestRunEnd(block_bytes);
    return clampReach(fetch_tracker.predictedEnd(), toPhysical(position));
}

bool ReaderExecutor::shouldOpenLongConnection(size_t reach, size_t window_bytes) const
{
    if (long_conn || !long_connection_limit)
        return false;
    /// Open a long connection when the reach runs past this window (physical coords).
    /// `window_bytes` is the pressure-adjusted window actually being served, so a shrunken window
    /// admits the shorter runs that now outlive it instead of falling back to one-shot reads.
    return reach > toPhysical(position) + window_bytes;
}

bool ReaderExecutor::tryOpenLongConnection(
    const StoredObject & object, size_t object_offset, size_t file_base, size_t want, size_t reach)
{
    auto slot = long_connection_limit->tryAcquire(long_connection_limit);
    if (!slot)
    {
        stats.add(Stats::LongConnectionFallbacks);
        return false;
    }

    /// Bound the held GET to the reach, clamped to the object.
    const size_t forward = std::max(want, reach > file_base ? reach - file_base : 0);
    size_t read_until_obj = object_offset + forward;
    if (!offset_map.hasUnknownSize())
        read_until_obj = std::min<size_t>(read_until_obj, object.bytes_size);

    auto buffer = source->open(object);
    if (buffer->supportsRightBoundedReads())
        buffer->setReadUntilPosition(read_until_obj);
    if (object_offset > 0)
        buffer->seek(static_cast<off_t>(object_offset), SEEK_SET);

    long_conn.emplace(LongConnection{
        .buffer = std::move(buffer),
        .object_path = object.remote_path,
        .object_start = file_base - object_offset,
        .opened_at = object_offset,
        .current_position = object_offset,
        .read_until = read_until_obj,
        .slot = std::move(slot),
    });
    stats.add(Stats::SourceRequests);
    stats.add(Stats::LongConnectionOpened);
    return true;
}

size_t ReaderExecutor::readOneShot(const StoredObject & object, size_t object_offset, size_t want, char * dst)
{
    auto buffer = source->open(object);
    /// Bound the request to the window (set before the seek so it applies to the GET).
    if (buffer->supportsRightBoundedReads())
        buffer->setReadUntilPosition(object_offset + want);
    if (object_offset > 0)
        buffer->seek(static_cast<off_t>(object_offset), SEEK_SET);
    stats.add(Stats::SourceRequests);
    return readIntoBlock(*buffer, dst, want);
}

ChainedBuffers ReaderExecutor::readObjectSlice(const StoredObject & object, size_t object_offset, size_t want, size_t file_base, BlockAndWindowSizes sizes)
{
    ChainedBuffers chain;
    size_t got_total = 0;
    auto fill = [&](size_t limit, auto && read_chunk)
    {
        while (got_total < limit)
        {
            const size_t chunk = std::min(sizes.block_bytes, limit - got_total);
            auto block = std::make_shared<OwnedChainedBuffer>(chunk);
            const size_t n = read_chunk(block->data(), chunk);
            if (n > 0)
            {
                chain.append(ChainedBufferNode{std::move(block), 0, n, file_base + got_total});
                got_total += n;
            }
            if (n < chunk)
                break;
        }
    };
    auto from_long_conn = [&](char * dst, size_t n)
    {
        const size_t read_bytes = long_conn->readInto(dst, n);
        stats.add(Stats::LongConnectionBytes, read_bytes);
        return read_bytes;
    };

    bool continue_past_bound = false;
    if (long_conn && long_conn->servesObject(object.remote_path)
        && long_conn->canServeAt(object_offset, min_bytes_for_seek))
    {
        stats.add(Stats::LongConnectionHits);
        if (object_offset > long_conn->current_position)
        {
            const size_t gap = object_offset - long_conn->current_position;
            const size_t skipped = long_conn->skipForward(gap, sizes.block_bytes);
            countBytesFromSource(file_base - gap, skipped);
            stats.add(Stats::LongConnectionBytes, skipped);
        }
        const size_t serve = std::min(want, long_conn->read_until - object_offset);
        fill(serve, from_long_conn);
        if (long_conn->atBound())
            long_conn.reset();
        /// The GET ended at its bound before the slice did: read the rest below with a new request. A fetch into a
        /// filesystem cache miss segment starts at its committed front, so the served byte can be past the bound.
        continue_past_bound = got_total == serve && serve < want;
    }
    else
    {
        if (long_conn)
            dropLongConnection(sizes);
        const size_t reach = longConnectionReach(sizes.block_bytes);
        if (shouldOpenLongConnection(reach, sizes.window_bytes)
            && tryOpenLongConnection(object, object_offset, file_base, want, reach))
        {
            fill(want, from_long_conn);
            if (long_conn && long_conn->atBound())
                long_conn.reset();
        }
        else
        {
            auto buffer = source->open(object);
            if (buffer->supportsRightBoundedReads())
                buffer->setReadUntilPosition(object_offset + want);
            if (object_offset > 0)
                buffer->seek(static_cast<off_t>(object_offset), SEEK_SET);
            stats.add(Stats::SourceRequests);
            fill(want, [&](char * dst, size_t n) { return readIntoBlock(*buffer, dst, n); });
        }
    }

    countBytesFromSource(file_base, got_total);
    fetch_tracker.recordReadRange(file_base, got_total);
    /// The held GET is gone, so this opens a new one, which covers the whole rest, or reads it one-shot.
    if (continue_past_bound)
        chain.append(readObjectSlice(object, object_offset + got_total, want - got_total, file_base + got_total, sizes));
    return chain;
}

void ReaderExecutor::countBytesFromSource(size_t file_offset, size_t size)
{
    stats.add(Stats::BytesFromSource, size);
    if (!request_map || size == 0)
        return;
    /// The map is logical: the encryption header is never in it.
    const size_t end = file_offset + size;
    size_t in_map = 0;
    if (end > data_start_offset)
    {
        const size_t begin = toLogical(std::max(file_offset, data_start_offset));
        in_map = request_map->intersect(ByteRange{begin, toLogical(end) - begin}).totalBytes();
    }
    stats.add(Stats::BytesOutsideRequestMap, size - in_map);
}

ChainedBuffers ReaderExecutor::readSource(size_t file_offset, size_t want, BlockAndWindowSizes sizes)
{
    ChainedBuffers chain;
    size_t file_pos = file_offset;
    for (const auto & object_range : offset_map.map(ByteRange{file_offset, want}))
    {
        ChainedBuffers piece = readObjectSlice(
            object_range.object, object_range.object_offset, object_range.size, file_pos, sizes);
        const size_t got = piece.range().size;
        chain.append(std::move(piece));
        file_pos += got;
        /// A short read leaves a hole; stop and let the caller advance and re-call.
        if (got < object_range.size)
            break;
    }
    return chain;
}

void ReaderExecutor::ensureResolved(size_t pos, size_t look_ahead, size_t request_run_end)
{
    /// Re-anchor on a discontinuity (first read, seek, backward jump, or past the resolved end),
    /// else drop the consumed prefix. A forward seek inside the range keeps the resolved cells.
    if (!read_plan.contains(pos))
        read_plan.reset(pos);
    else
        read_plan.dropBefore(pos);

    const size_t reach = std::min(pos + look_ahead, request_run_end);

    /// Give the pins back now - the window shrinks too, so draining a `Normal` range takes many reads.
    read_plan.dropAfter(reach);

    /// Refill lazily: grow only once less than half the look-ahead remains ahead of the cursor, and
    /// then resolve up to the full length. Batches the per-window top-ups into fewer, larger resolves.
    if (read_plan.end() - pos > look_ahead / 2)
        return;

    size_t target = reach;
    if (!offset_map.hasUnknownSize())
        target = std::min(target, offset_map.totalSize());

    /// Grow forward one object-piece per step: `resolve` is per-object, so cap each call at the object
    /// boundary. Cheap residency probes, not reads.
    while (read_plan.end() < target)
    {
        const size_t lo = read_plan.end();
        const auto pieces = offset_map.map(ByteRange{lo, target - lo});
        if (pieces.empty())
            break;
        const auto & piece = pieces.front();
        const size_t hi = lo + piece.size;

        /// The plan resolves every layer itself (all tiers asked, matched by CacheTier).
        stats.add(Stats::CacheGetRequests, cache_chain.size());
        read_plan.extend(hi, cache_chain, piece.object, piece.object_offset, ByteRange{lo, piece.size});
    }
}

ChainedBuffers ReaderExecutor::readThroughCaches(
    size_t pos, size_t max_serve, size_t max_fetch, size_t request_run_end, BlockAndWindowSizes sizes)
{
    /// Serve one block from `pos`, capped by the window and by the run's contiguous extent.
    auto serve_len = [&](size_t end) { return std::min({sizes.block_bytes, max_serve, end - pos}); };

    /// Catch the plan up to `pos` and grow the look-ahead; then it decides the run.
    ensureResolved(pos, sizes.plan_bytes, request_run_end);

    const ReadPlan::PlanRun run = read_plan.runAt(pos, max_fetch);
    ChainedBuffers out;
    if (const auto * m = std::get_if<ReadPlan::ServeFromMemory>(&run))
        out = m->memory->slice(ByteRange{pos, serve_len(m->range.end())});
    else if (const auto * rd = std::get_if<ReadPlan::ServeFromReader>(&run))
        out = rd->reader->read(ByteRange{pos, serve_len(rd->range.end())});
    else if (const auto * wr = std::get_if<ReadPlan::ServeFromWriter>(&run))
        out = wr->writer->read(ByteRange{pos, serve_len(wr->range.end())});
    else if (const auto * f = std::get_if<ReadPlan::Fetch>(&run))
        out = fetchFillServe(pos, extendFetchThroughMissSegment(f->range, pos + sizes.window_bytes), max_serve, sizes);
    /// std::monostate: offset outside the resolved range -> serve nothing.

    /// Eagerly drop what we served, freeing its pins and memory hold now (`out` owns its bytes).
    if (!out.empty())
        read_plan.dropBefore(pos + out.totalBytes());
    return out;
}

ByteRange ReaderExecutor::extendFetchThroughMissSegment(ByteRange fetch, size_t limit) const
{
    const size_t end = fetch.end();
    if (!request_map || end >= limit)
        return fetch;
    const std::optional<size_t> segment_end = read_plan.missSegmentEndFor(end);
    if (!segment_end)
        return fetch;
    const size_t until = std::min(*segment_end, limit);
    const ByteRangeSet later = request_map->intersect(ByteRange{toLogical(end), until - end});
    if (later.empty())
        return fetch;
    return ByteRange{fetch.offset, toPhysical(later.ranges().back().end()) - fetch.offset};
}

ChainedBuffers ReaderExecutor::fetchFillServe(size_t pos, ByteRange fetch_range, size_t max_serve, BlockAndWindowSizes sizes)
{
    auto serve_len = [&](size_t end) { return std::min({sizes.block_bytes, max_serve, end - pos}); };

    /// `fetch_range` is the whole source-read extent `runAt` decided; read it once, fill the tiers it
    /// spans, serve one block from `pos`.
    if (fetch_range.size == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "ReaderExecutor: the read plan sized an empty fetch at {} for {}; a fetch must cover at least the byte it serves",
            pos, getFileName());

    const auto writers = read_plan.writersFor(fetch_range);

    /// One pass over the writers (fastest-first) resolving the head inline: serve `pos` from a committed
    /// prefix; else if a concurrent downloader leads it, wait once and serve from cache if it lands; else
    /// take the download role to fill below. A missed wait just falls through to the source read.
    struct Claimed { CacheWriter * writer; size_t tier; CacheWriter::FillRole role; };
    VectorWithMemoryTracking<Claimed> claimed;
    for (const auto & [writer, tier] : writers)
    {
        const bool covers_head = writer->range().offset <= pos && pos < writer->range().end();
        CacheWriter::FillRole role = writer->takeFillRole();
        if (covers_head && pos < writer->committed())   /// committed prefix `[range.offset, committed)` covers `pos`
            return writer->read(ByteRange{pos, serve_len(writer->committed())});
        if (covers_head && !role)
        {
            const ByteRange want{pos, serve_len(fetch_range.end())};
            stats.add(Stats::ConcurrentDownloadWaits);
            ChainedBuffers waited;
            {
                StatTimer wait_timer(stats, Stats::ConcurrentDownloadWaitMicroseconds);
                waited = writer->waitAndRead(want);
            }
            /// Short of the request clamped to this writer's segment means the wait timed out - the
            /// request itself may legitimately reach past the segment end.
            const size_t want_here = std::min(want.end(), writer->range().end()) - want.offset;
            if (waited.totalBytes() < want_here)
                stats.add(Stats::ConcurrentDownloadWaitTimeouts);
            if (!waited.empty())
                return waited;
        }
        claimed.push_back({writer, tier, std::move(role)});
    }

    /// One source read of the whole extent. (With two populating layers a slower tier may already hold
    /// part of a widened whole-segment cell; we re-read it rather than splice - correctness over fewest
    /// source bytes on that non-production path.)
    ChainedBuffers fetched = readSource(fetch_range.offset, fetch_range.size, sizes);
    const size_t fetched_end = fetched.empty() ? fetch_range.offset : fetched.range().end();

    /// Deepest tier first: completing, failing or evicting a segment destroys the remote reader kept in it, and that
    /// reader releases the segments of the deeper caches that it holds, together with the roles this thread has on them.
    std::ranges::stable_sort(claimed, std::greater{}, &Claimed::tier);

    /// Fill the tiers we hold, and record what each cache ACCEPTED via `committed()` - `write` can reject
    /// bytes (no disk space, reservation failure, a whole-segment cell not fully covered), so the rest is
    /// what we must keep in memory.
    ByteRangeSet cached;
    for (auto & c : claimed)
    {
        /// Only a held role authorizes a write; a tier led by a concurrent downloader is filled there.
        if (c.role)
        {
            const size_t lo = std::max(c.writer->range().offset, fetch_range.offset);
            const size_t hi = std::min(c.writer->range().end(), fetched_end);
            if (lo < hi)
            {
                const ByteRange write_range{lo, hi - lo};
                if (fetched.covers(write_range))
                {
                    stats.add(Stats::CachePopulateRequests);
                    c.writer->write(fetched.slice(write_range), c.role);
                }
            }
        }
        /// Committed now (by our write, or by a concurrent downloader): servable from the tier, not held.
        const size_t committed = c.writer->committed();
        if (committed > c.writer->range().offset)
            cached.add(ByteRange{c.writer->range().offset, committed - c.writer->range().offset});
        c.role.reset();
    }

    /// Serve one block; hand the un-served bytes no tier accepted to the memory hold. A cold read whose
    /// writes all land holds nothing.
    const size_t serve_bytes = serve_len(fetched_end);
    const ByteRange unserved{pos + serve_bytes, fetched_end - pos - serve_bytes};
    ChainedBuffers rejected;
    for (const auto & r : cached.subtract(unserved))   /// the un-served bytes minus what a tier accepted
        rejected.append(fetched.slice(r));
    if (!rejected.empty())
        read_plan.hold(std::move(rejected));

    return fetched.slice(ByteRange{pos, serve_bytes});
}

ReaderExecutor::BlockAndWindowSizes ReaderExecutor::sampleWindowSizes() const
{
    const MemoryPressureLevel pressure = CurrentThread::getMemoryPressureMonitor().currentLevel();
    const size_t window = sizeAtPressure(pressure, window_size, WINDOW_REDUCTION);
    const size_t block = std::min(sizeAtPressure(pressure, block_size, BLOCK_REDUCTION), window);
    /// At least twice the window at every level: the lazy refill in `ensureResolved` then keeps a whole window
    /// resolved ahead, so the plan never cuts a fetch.
    const size_t plan = std::max(sizeAtPressure(pressure, plan_look_ahead, PLAN_LOOK_AHEAD_REDUCTION), 2 * window);
    return {.window_bytes = window, .block_bytes = block, .plan_bytes = plan};
}

void ReaderExecutor::dropLongConnection(BlockAndWindowSizes sizes)
{
    if (!long_conn)
        return;
    /// Drain a small remaining tail so the connection completes and returns to the pool
    /// (best-effort; `drainTail` never throws).
    bool ended_at_eof = false;
    bool drain_failed = false;
    if (!long_conn->atBound())
    {
        const size_t drain_from = long_conn->object_start + long_conn->current_position;
        const auto drain = long_conn->drainTail(max_tail_for_drain, sizes.block_bytes, log);
        if (drain.bytes)
        {
            countBytesFromSource(drain_from, drain.bytes);
            stats.add(Stats::LongConnectionBytes, drain.bytes);
        }
        drain_failed = drain.failed;
        ended_at_eof = !drain_failed && drain.bytes > 0 && !long_conn->atBound();
    }
    /// A connection abandoned mid-response is not pool-reusable; one that never transferred is
    /// excluded; a failed drain leaves it in an unknown state, so it counts as incomplete.
    if (drain_failed || (long_conn->consumedAnyBytes() && !long_conn->isComplete(ended_at_eof)))
        stats.add(Stats::IncompleteConnections);
    long_conn.reset();
}

size_t ReaderExecutor::totalSize() const
{
    const size_t physical = offset_map.totalSize();
    /// An empty source has no header; a non-empty one always has the full header, so `physical` is
    /// either 0 or >= data_start_offset.
    if (physical == 0)
        return 0;
    return toLogical(physical);
}

void ReaderExecutor::addDecryptionLayer(
    [[maybe_unused]] String path,
    [[maybe_unused]] KeyFinderFunc key_finder)
{
#if USE_SSL
    decryptor.addLayer(std::move(path), std::move(key_finder));
    data_start_offset = decryptor.headerBytes();
    LOG_DEBUG(log, "Added decryption layer, data_start_offset={}", data_start_offset);
#endif
}

void ReaderExecutor::initDecryption()
{
#if USE_SSL
    if (decryptor.initialized() || decryptor.empty())
        return;

    const size_t total_source_size = offset_map.totalSize();

    /// An empty underlying source has no encryption header; skip (subsequent reads return 0 bytes,
    /// like an empty file on an unencrypted disk).
    if (total_source_size == 0)
    {
        LOG_DEBUG(log, "initDecryption: source is empty, skipping");
        return;
    }

    /// Source exists but is smaller than the header(s) — corrupted.
    if (total_source_size < data_start_offset)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Encrypted source has {} bytes, less than header size {}",
            total_source_size, data_start_offset);

    /// The headers sit at the front of the first object; identify it (its `remote_path` is the
    /// stable cache key for disk files).
    const auto head = offset_map.map(ByteRange{0, 1});
    if (head.empty())
        return;
    const StoredObject & object = head.front().object;

    /// Cache hit: parse the cached header bytes and skip the source read. The size check guards
    /// against a stale entry from a differently-layered file at the same path.
    if (encryption_header_cache)
    {
        if (auto cached = encryption_header_cache->read(object.remote_path);
            cached && cached->size() == data_start_offset)
        {
            auto cached_block = std::make_shared<OwnedChainedBuffer>(data_start_offset);
            std::memcpy(cached_block->data(), cached->data(), data_start_offset);
            ChainedBuffers header_chain;
            header_chain.append(ChainedBufferNode{std::move(cached_block), 0, data_start_offset, 0});
            decryptor.parseHeaders(header_chain);
            return;
        }
    }

    LOG_DEBUG(log, "initDecryption: reading headers ({} bytes)", data_start_offset);

    /// Miss: read the headers from the source (one-shot; no long connection).
    auto block = std::make_shared<OwnedChainedBuffer>(data_start_offset);
    const size_t got = readOneShot(object, /*object_offset=*/0, data_start_offset, block->data());

    /// Under a size-unknown source a short read means EOF rather than an error: 0 bytes is an empty
    /// object (as the size-known empty branch above), while a partial read is corruption.
    if (offset_map.hasUnknownSize() && got == 0)
    {
        LOG_DEBUG(log, "initDecryption: unknown-size source returned 0 bytes (empty object), skipping");
        return;
    }
    if (got != data_start_offset)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Encrypted source returned {} header bytes, expected {} (corrupted/truncated)",
            got, data_start_offset);

    ChainedBuffers header_chain;
    header_chain.append(ChainedBufferNode{block, 0, got, 0});
    decryptor.parseHeaders(header_chain);

    if (encryption_header_cache)
        encryption_header_cache->write(object.remote_path, String(block->data(), got));
#endif
}

void ReaderExecutor::decryptInPlaceIfNeeded(
    [[maybe_unused]] char * data, [[maybe_unused]] size_t size, [[maybe_unused]] size_t logical_offset)
{
#if USE_SSL
    if (decryptor.empty() || size == 0)
        return;
    StatTimer decrypt_scope(stats, Stats::DecryptMicroseconds);
    decryptor.decrypt(data, size, logical_offset);
#endif
}

ChainedBuffers ReaderExecutor::readNextWindow()
{
    StatTimer work_timer(stats, Stats::WorkMicroseconds);

    if (atEnd())
        return {};

    const size_t position_physical = toPhysical(position);

    /// Sample the pressure level once per window; `Normal` keeps the base sizes.
    const BlockAndWindowSizes sizes = sampleWindowSizes();

    /// The window and the demand bound the fetch; `read_until` bounds only the serve, at most one block.
    const size_t request_run_end = requestRunEnd(sizes.block_bytes);
    const size_t max_fetch = std::min(sizes.window_bytes, request_run_end - position_physical);
    size_t max_serve = max_fetch;
    chassert(!read_until || *read_until >= position);
    if (read_until && *read_until - position < max_serve)
        max_serve = *read_until - position;
    if (max_serve == 0)
    {
        reached_eof = true;
        return {};
    }

    ChainedBuffers chain = readThroughCaches(position_physical, max_serve, max_fetch, request_run_end, sizes);

    const size_t got = chain.empty() ? 0 : chain.range().size;
    if (got == 0)
    {
        reached_eof = true;
        long_conn.reset();
        /// Nothing read below a known-size source's end = truncation.
        if (!offset_map.hasUnknownSize() && position < totalSize())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                "ReaderExecutor: source ended at {} of {} bytes for {}",
                position, totalSize(), getFileName());
        return {};
    }
    stats.add(Stats::DeliveredBytes, got);

    chain = decryptWindow(std::move(chain));
    position += got;
    return chain;
}

ChainedBuffers ReaderExecutor::decryptWindow(ChainedBuffers && cipher)
{
    if (!needsDecryption() || cipher.empty())
        return std::move(cipher);

    /// Rebase physical->logical: source reads range the `data_start_offset` encryption header,
    /// the plaintext the caller and decryptor see starts at 0.
    cipher.shift(-static_cast<ssize_t>(data_start_offset));

    /// Nodes may alias shared cache buffers, so decrypt into fresh copies, not through them.
    StatTimer decrypt_timer(stats, Stats::DecryptMicroseconds);
    ChainedBuffers plain;
    for (const auto & node : cipher.getNodes())
    {
        auto block = std::make_shared<OwnedChainedBuffer>(node.size);
        std::memcpy(block->data(), node.data(), node.size);
        decryptInPlaceIfNeeded(block->data(), node.size, node.range().offset);
        plain.append(ChainedBufferNode{std::move(block), 0, node.size, node.range().offset});
    }
    return plain;
}

void ReaderExecutor::seek(size_t new_position)
{
    LOG_TRACE(log, "seek: {} -> {}", position, new_position);
    /// Feed the estimator; a held connection that can't continue is dropped lazily by the next
    /// `readNextWindow`.
    fetch_tracker.recordSeek(toPhysical(new_position));
    position = new_position;
    reached_eof = false;
    /// The plan's memory hold is offset-keyed, so it stays correct; `ensureResolved` on the next read
    /// frees or resets it (a discontinuity `reset`s the plan, a forward move `dropBefore`s it).
}

void ReaderExecutor::setReadBounds(size_t left, size_t right)
{
    if (left >= right)
        return;
    /// The cache tiers see the physical file, past the encryption header.
    const std::pair<size_t, size_t> physical{toPhysical(left), toPhysical(right)};
    for (const auto & cache : cache_chain)
        cache->setReadBounds(physical);
}

void ReaderExecutor::setRequestMap(ByteRangeSet ranges)
{
    request_map = std::move(ranges);
    request_runs = request_map->mergeGapsUpTo(min_bytes_for_seek);
    if (request_map->empty())
    {
        LOG_TEST(log, "Request map of {}: nothing", log_file_path);
        return;
    }
    LOG_TEST(log, "Request map of {}: {} bytes in {}", log_file_path, request_map->totalBytes(), request_map->describe());
}

}
