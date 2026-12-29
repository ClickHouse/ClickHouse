#include <Common/VectorWithMemoryTracking.h>
#include <IO/CachedInMemoryReadBufferFromFile.h>
#include <base/arithmeticOverflow.h>
#include <base/scope_guard.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>

namespace ProfileEvents
{
    extern const Event PageCacheReadBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNEXPECTED_END_OF_FILE;
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
    extern const int LOGICAL_ERROR;
    extern const int INVALID_SETTING_VALUE;
}

namespace
{

/// The file offsets are rounded to the multiples of the block size (and to the lookahead groups of blocks)
/// in many places. Bounding the block size keeps all of these computations far from wrapping around.
constexpr size_t MAX_PAGE_CACHE_BLOCK_SIZE = 1ULL << 40;

}

CachedInMemoryReadBufferFromFile::CachedInMemoryReadBufferFromFile(
    PageCacheFile cache_file_, PageCachePtr cache_, std::unique_ptr<ReadBufferFromFileBase> in_, const PageCacheSettings & settings_)
    : ReadBufferFromFileBase(0, nullptr, 0, in_->getFileSize())
    , cache_file(std::move(cache_file_))
    , cache_key_base_hash(cache_file.baseHash())
    , cache(cache_)
    , settings(settings_)
    , in(std::move(in_)), read_until_position(file_size.value())
    , inner_read_until_position(read_until_position)
{
    if (settings.block_size == 0 || settings.block_size > MAX_PAGE_CACHE_BLOCK_SIZE)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "Invalid value {} for `page_cache_block_size`: must be between 1 and {}", settings.block_size, MAX_PAGE_CACHE_BLOCK_SIZE);

    /// The working buffer is a page cache cell, an exact-size allocation: nothing past its end is readable.
    clearBufferPadding();
}

bool CachedInMemoryReadBufferFromFile::innerSupportsReadAt() const
{
    std::call_once(inner_supports_read_at_init, [this]()
    {
        inner_supports_read_at = in->supportsReadAt();
    });
    return inner_supports_read_at;
}

String CachedInMemoryReadBufferFromFile::getFileName() const
{
    return cache_file.path;
}

String CachedInMemoryReadBufferFromFile::getInfoForLog()
{
    return "CachedInMemoryReadBufferFromFile(" + in->getInfoForLog() + ")";
}

bool CachedInMemoryReadBufferFromFile::isSeekCheap()
{
    /// Seek is cheap in the sense that seek()+nextImpl() is never much slower than ignore()+nextImpl()
    /// (which is what the caller cares about).
    return true;
}

off_t CachedInMemoryReadBufferFromFile::seek(off_t off, int whence)
{
    if (whence != SEEK_SET)
        throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET mode is allowed.");

    size_t offset = static_cast<size_t>(off);
    if (offset > file_size.value())
        throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Seek position is out of bounds. Offset: {}", off);

    if (offset >= file_offset_of_buffer_end - working_buffer.size() && offset <= file_offset_of_buffer_end)
    {
        pos = working_buffer.end() - (file_offset_of_buffer_end - offset);
        chassert(getPosition() == off);
        return off;
    }

    resetWorkingBuffer();

    file_offset_of_buffer_end = offset;
    chunk.reset();

    chassert(getPosition() == off);
    return off;
}

off_t CachedInMemoryReadBufferFromFile::getPosition()
{
    return file_offset_of_buffer_end - available();
}

size_t CachedInMemoryReadBufferFromFile::getFileOffsetOfBufferEnd() const
{
    return file_offset_of_buffer_end;
}

void CachedInMemoryReadBufferFromFile::setReadUntilPosition(size_t position)
{
    read_until_position = std::min(position, file_size.value());
    if (position < static_cast<size_t>(getPosition()))
    {
        resetWorkingBuffer();
        chunk.reset();
    }
    else if (position < file_offset_of_buffer_end)
    {
        size_t diff = file_offset_of_buffer_end - position;
        working_buffer.resize(working_buffer.size() - diff);
        file_offset_of_buffer_end -= diff;
    }
}

void CachedInMemoryReadBufferFromFile::setReadUntilEnd()
{
    setReadUntilPosition(file_size.value());
}

std::optional<Field> CachedInMemoryReadBufferFromFile::getMetadata(const String & name) const
{
    if (auto * provider = dynamic_cast<IReadBufferMetadataProvider *>(in.get()))
        return provider->getMetadata(name);
    return std::nullopt;
}

bool CachedInMemoryReadBufferFromFile::nextImpl()
{
    chassert(read_until_position <= file_size.value());
    if (file_offset_of_buffer_end >= read_until_position)
        return false;

    size_t block_size = settings.block_size;

    if (chunk != nullptr)
    {
        chassert(chunk->range.hash(cache_key_base_hash) == cache_range.hash(cache_key_base_hash));
        if (file_offset_of_buffer_end < cache_range.offset || file_offset_of_buffer_end >= cache_range.offset + block_size)
            chunk.reset();
    }

    if (chunk == nullptr)
    {
        cache_range.offset = file_offset_of_buffer_end / block_size * block_size;
        cache_range.size = std::min(block_size, file_size.value() - cache_range.offset);

        chunk = cache->getOrSet(cache_file, cache_range, settings.read_if_exists_otherwise_bypass, settings.random_eviction_for_tests, [&](auto cell)
        {
            Buffer prev_in_buffer = in->internalBuffer();
            SCOPE_EXIT({ in->set(prev_in_buffer.begin(), prev_in_buffer.size()); });

            size_t pos = 0;
            while (pos < cache_range.size)
            {
                char * piece_start = cell->data() + pos;
                size_t piece_size = cache_range.size - pos;
                in->set(piece_start, piece_size);
                if (pos == 0)
                {
                    /// Do in->setReadUntilPosition if needed.
                    /// If the next few blocks are likely cache misses, include them too, to reduce
                    /// the number of requests (usually `in` makes a new HTTP request after each
                    /// nontrivial seek or setReadUntilPosition call).
                    /// Use aligned groups of blocks (rather than sliding window) to work better
                    /// with distributed cache.
                    /// A huge `page_cache_lookahead_blocks` saturates to the whole file instead of wrapping around.
                    size_t lookahead_bytes = 0;
                    if (common::mulOverflow(block_size, std::max<size_t>(1, settings.lookahead_blocks), lookahead_bytes))
                        lookahead_bytes = std::numeric_limits<size_t>::max();
                    const size_t lookahead_group_start = cache_range.offset - cache_range.offset % lookahead_bytes;
                    const size_t lookahead_group_end = lookahead_bytes > file_size.value() - lookahead_group_start
                        ? file_size.value()
                        : lookahead_group_start + lookahead_bytes;
                    size_t lookahead_block_end = std::min({
                        file_size.value(),
                        lookahead_group_end,
                        (read_until_position + block_size - 1) / block_size * block_size});

                    if (inner_read_until_position < cache_range.offset + cache_range.size ||
                        inner_read_until_position > lookahead_block_end)
                    {
                        PageCacheByteRange probe = cache_range;
                        do
                        {
                            probe.offset += probe.size;
                            probe.size = std::min(block_size, file_size.value() - probe.offset);
                            chassert(probe.offset <= lookahead_block_end);
                        }
                        while (probe.offset < lookahead_block_end
                            && !cache->contains(
                                probe.hash(cache_key_base_hash),
                                settings.random_eviction_for_tests));
                        inner_read_until_position = probe.offset;
                        in->setReadUntilPosition(inner_read_until_position);
                    }

                    in->seek(cache_range.offset, SEEK_SET);
                }
                else
                    chassert(!in->available());

                if (in->eof())
                    throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE, "File {} ended after {} bytes, but we expected {}",
                        getFileName(), cache_range.offset + pos, file_size.value());

                chassert(in->position() >= piece_start && in->buffer().end() <= piece_start + piece_size);
                chassert(in->getPosition() == static_cast<off_t>(cache_range.offset + pos));

                size_t n = in->available();
                chassert(n);
                if (in->position() != piece_start)
                    memmove(piece_start, in->position(), n);
                in->position() += n;
                pos += n;
            }

            return cell;
        });
    }

    nextimpl_working_buffer_offset = file_offset_of_buffer_end - cache_range.offset;
    working_buffer = Buffer(
        chunk->data(),
        chunk->data() + std::min(chunk->size(), read_until_position - cache_range.offset));
    pos = working_buffer.begin() + nextimpl_working_buffer_offset;

    if (!internal_buffer.empty())
    {
        /// We were given an external buffer to read into. We currently don't allow this as it would
        /// require unnecessary memcpy.
        throw Exception(ErrorCodes::LOGICAL_ERROR, "CachedInMemoryReadBufferFromFile doesn't support using external buffer");
    }

    size_t size = available();
    file_offset_of_buffer_end += size;
    ProfileEvents::increment(ProfileEvents::PageCacheReadBytes, size);

    return true;
}

VectorWithMemoryTracking<PageCache::MappedPtr> CachedInMemoryReadBufferFromFile::populateBlockRange(size_t offset, size_t n, const std::function<bool(PageCache::MappedPtr &)> & block_callback) const
{
    if (n == 0 || offset >= file_size.value())
        return {};

    size_t block_size = settings.block_size;
    /// Compute end_offset without overflow: clamp n so that offset + n <= file_size.
    size_t end_offset = offset + std::min(n, file_size.value() - offset);

    size_t first_block_start = offset / block_size * block_size;
    size_t num_blocks = (end_offset - first_block_start + block_size - 1) / block_size;

    bool detached_if_missing = settings.read_if_exists_otherwise_bypass;
    bool inject_eviction = settings.random_eviction_for_tests;

    /// Phase 1: probe cache for all blocks, record hits.
    VectorWithMemoryTracking<PageCache::MappedPtr> cells(num_blocks);
    PageCacheByteRange block_range;
    for (size_t i = 0; i < num_blocks; ++i)
    {
        block_range.offset = first_block_start + i * block_size;
        block_range.size = std::min(block_size, file_size.value() - block_range.offset);
        cells[i] = cache->get(block_range.hash(cache_key_base_hash), inject_eviction);
    }

    /// Phase 2: fill missing blocks, coalescing consecutive misses into single reads.
    ///
    /// On object storage, each `in->readBigAt` is a separate HTTP request, so reading one
    /// block at a time turns a cold scan into one request per block (~15k for a 14 GB file
    /// at 1 MiB blocks). Coalescing consecutive misses into a single request amortizes that
    /// overhead.
    ///
    /// The coalesced read uses a temporary buffer, capped at `page_cache_max_coalesced_bytes` to
    /// bound transient memory under parallel cold reads. A run longer than the cap is split.
    /// Single-block misses bypass the buffer and read directly into the cache cell.
    const size_t max_blocks_per_fetch = std::max<size_t>(1, settings.max_coalesced_bytes / block_size);

    size_t i = 0;
    while (i < num_blocks)
    {
        if (cells[i])
        {
            if (block_callback && block_callback(cells[i]))
                return cells;
            ++i;
            continue;
        }

        const size_t miss_begin = i;
        while (i < num_blocks && !cells[i] && (i - miss_begin) < max_blocks_per_fetch)
            ++i;
        const size_t miss_end = i;

        if (miss_end - miss_begin == 1)
        {
            /// Single-block miss: read directly into the cache cell (no temp buffer).
            block_range.offset = first_block_start + miss_begin * block_size;
            block_range.size = std::min(block_size, file_size.value() - block_range.offset);
            UInt128 key_hash = block_range.hash(cache_key_base_hash);

            cells[miss_begin] = cache->getOrSet(
                cache_file, block_range, detached_if_missing, inject_eviction,
                [&](const auto & c)
                {
                    size_t bytes_read = in->readBigAt(c->data(), block_range.size, block_range.offset, nullptr);
                    if (bytes_read < block_range.size)
                        throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE, "File {} ended after {} bytes, but we expected {}",
                            cache_file.path, block_range.offset + bytes_read, file_size.value());
                },
                key_hash);
        }
        else
        {
            /// Multi-block miss: fetch the whole run with one `readBigAt`, then distribute into cells.
            const size_t range_start = first_block_start + miss_begin * block_size;
            const size_t range_end = std::min(first_block_start + miss_end * block_size, file_size.value());
            const size_t range_size = range_end - range_start;

            PODArray<char> buf(range_size);
            size_t bytes_read = in->readBigAt(buf.data(), range_size, range_start, nullptr);
            if (bytes_read < range_size)
                throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE, "File {} ended after {} bytes, but we expected {}",
                    cache_file.path, range_start + bytes_read, file_size.value());

            for (size_t j = miss_begin; j < miss_end; ++j)
            {
                block_range.offset = first_block_start + j * block_size;
                block_range.size = std::min(block_size, file_size.value() - block_range.offset);
                const size_t buf_offset = block_range.offset - range_start;
                UInt128 key_hash = block_range.hash(cache_key_base_hash);

                cells[j] = cache->getOrSet(
                    cache_file, block_range, detached_if_missing, inject_eviction,
                    [&](const auto & c)
                    {
                        memcpy(c->data(), buf.data() + buf_offset, block_range.size);
                    },
                    key_hash);
            }
        }

        for (size_t j = miss_begin; j < miss_end; ++j)
        {
            if (block_callback && block_callback(cells[j]))
                return cells;
        }
    }

    return cells;
}

size_t CachedInMemoryReadBufferFromFile::readBigAt(char * to, size_t n, size_t offset, const std::function<bool(size_t m)> & progress_callback) const
{
    if (n == 0 || offset >= file_size.value())
        return 0;

    size_t end_offset = offset + std::min(n, file_size.value() - offset);

    size_t bytes_copied = 0;
    auto cells = populateBlockRange(
        offset, n,
        [&](PageCache::MappedPtr & cell)
        {
            size_t block_start = cell->range.offset;
            size_t block_data_size = cell->range.size;
            size_t offset_in_block = (offset > block_start) ? offset - block_start : 0;
            size_t to_copy = std::min(block_data_size - offset_in_block, end_offset - (offset + bytes_copied));

            memcpy(to + bytes_copied, cell->data() + offset_in_block, to_copy);
            bytes_copied += to_copy;

            ProfileEvents::increment(ProfileEvents::PageCacheReadBytes, to_copy);

            if (progress_callback)
                return progress_callback(bytes_copied);
            return false;
        });

    return bytes_copied;
}

VectorWithMemoryTracking<SeekableReadBuffer::CachedRegion> CachedInMemoryReadBufferFromFile::readBigAtRetainCells(size_t n, size_t offset) const
{
    if (n == 0 || offset >= file_size.value())
        return {};

    size_t block_size = settings.block_size;
    size_t end_offset = offset + std::min(n, file_size.value() - offset);
    size_t first_block_start = offset / block_size * block_size;

    auto cells = populateBlockRange(offset, n);

    VectorWithMemoryTracking<CachedRegion> regions;
    size_t current_offset = offset;
    for (size_t i = 0; i < cells.size() && current_offset < end_offset; ++i)
    {
        size_t block_start = first_block_start + i * block_size;
        size_t block_data_size = std::min(block_size, file_size.value() - block_start);
        size_t offset_in_block = (current_offset > block_start) ? current_offset - block_start : 0;
        size_t usable = std::min(block_data_size - offset_in_block, end_offset - current_offset);

        const char * data_ptr = cells[i]->data() + offset_in_block;
        regions.push_back(CachedRegion{
            .handle = std::move(cells[i]),
            .data = data_ptr,
            .size = usable,
            .file_offset = current_offset,
        });

        current_offset += usable;
        ProfileEvents::increment(ProfileEvents::PageCacheReadBytes, usable);
    }

    return regions;
}

bool CachedInMemoryReadBufferFromFile::isContentCached(size_t offset, size_t /*size*/)
{
    /// Usually this is called immediately after seek()ing to `offset`.

    if (!working_buffer.empty())
    {
        chassert(chunk);
        return chunk->range.offset <= offset && chunk->range.offset + chunk->range.size > offset;
    }

    size_t block_size = settings.block_size;
    cache_range.offset = offset / block_size * block_size;
    cache_range.size = std::min(block_size, file_size.value() - cache_range.offset);

    /// Use get() instead of contains() to populate `chunk`, so the subsequent nextImpl() call
    /// can reuse it without a second cache lookup.
    UInt128 key_hash = cache_range.hash(cache_key_base_hash);
    chunk = cache->get(key_hash, settings.random_eviction_for_tests);

    return chunk != nullptr;
}

bool CachedInMemoryReadBufferFromFile::canReadWithoutParking(size_t size)
{
    const size_t offset = getPosition();
    if (chunk && chunk->range.offset <= offset && offset < chunk->range.offset + chunk->range.size)
        return true;

    /// The last block is consumed. Without the reset, `isContentCached` answers for that block and not for the next one.
    resetWorkingBuffer();
    return isContentCached(offset, size);
}

}
