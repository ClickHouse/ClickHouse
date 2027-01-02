#include <Compression/CachedCompressedReadBuffer.h>
#include <Common/ServerOwnedMemory.h>

#include <IO/WriteHelpers.h>
#include <Compression/LZ4_decompress_faster.h>

#include <utility>
#include <IO/ByteRangeSet.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int SEEK_POSITION_OUT_OF_BOUND;
}


void CachedCompressedReadBuffer::initInput()
{
    if (!file_in)
    {
        file_in = file_in_creator();
        compressed_in = file_in.get();

        if (profile_callback)
            file_in->setProfileCallback(profile_callback, clock_type);

        if (has_pending_read_until)
        {
            has_pending_read_until = false;
            if (read_until_position)
                file_in->setReadUntilPosition(*read_until_position);
            else
                file_in->setReadUntilEnd();
        }

        if (pending_request_map)
        {
            auto ranges = std::move(pending_request_map);
            file_in->setRequestMap(std::move(*ranges));
        }
    }
}


void CachedCompressedReadBuffer::prefetch(Priority priority)
{
    if ((read_until_position && file_pos >= *read_until_position) || cache->contains(UncompressedCache::hash(path, file_pos)))
        return;

    /// `seek` is lazy, so move `file_in` to the block that the next `nextImpl` reads,
    /// otherwise the prefetch reads at a stale position and is discarded by that seek.
    initInput();
    file_in->seek(file_pos, SEEK_SET);
    file_in->prefetch(priority);
}


bool CachedCompressedReadBuffer::nextImpl()
{
    auto load = [&]()
    {
        initInput();
        file_in->seek(file_pos, SEEK_SET);

        auto cell = makeServerOwned<UncompressedCacheCell>();
        {
            ServerOwnedMemoryScope not_charged_to_query_or_user;
            cell->path = path;
        }

        size_t size_decompressed = 0;
        size_t size_compressed_without_checksum = 0;
        cell->compressed_size = readCompressedData(size_decompressed, size_compressed_without_checksum, false);

        if (cell->compressed_size)
        {
            cell->additional_bytes = codec->getAdditionalSizeAtTheEndOfBuffer();
            {
                ServerOwnedMemoryScope not_charged_to_query_or_user;
                cell->data.resize(size_decompressed + cell->additional_bytes);
            }
            decompressTo(cell->data.data(), size_decompressed, size_compressed_without_checksum);
        }

        return cell;
    };

    /// The cache is shared by every reader of the file, so a block at or past this reader's bound is not put into it.
    if (read_until_position && file_pos >= *read_until_position)
    {
        owned_cell = load();
    }
    else
    {
        /// Let's check for the presence of a decompressed block in the cache, grab the ownership of this block, if it exists.
        owned_cell = cache->getOrSet(UncompressedCache::hash(path, file_pos), load);
    }

    if (owned_cell->data.size() == 0)
        return false;

    working_buffer = WorkingBuffer::fromPaddedStorage(owned_cell->data, 0, owned_cell->data.size() - owned_cell->additional_bytes);

    /// nextimpl_working_buffer_offset is set in the seek function (lazy seek). So we have to
    /// check that we are not seeking beyond working buffer.
    if (nextimpl_working_buffer_offset > working_buffer.size())
        throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Seek position is beyond the decompressed block (pos: "
        "{}, block size: {})", nextimpl_working_buffer_offset, toString(working_buffer.size()));

    if (ranges_read)
        recordBlockRead(file_pos, file_pos + owned_cell->compressed_size);
    file_pos += owned_cell->compressed_size;

    return true;
}

CachedCompressedReadBuffer::CachedCompressedReadBuffer(
    const std::string & path_, std::function<std::unique_ptr<ReadBufferFromFileBase>()> file_in_creator_, UncompressedCache * cache_, bool allow_different_codecs_)
    : ReadBuffer(nullptr, 0), file_in_creator(std::move(file_in_creator_)), cache(cache_), path(path_), file_pos(0)
{
    allow_different_codecs = allow_different_codecs_;
}

CachedCompressedReadBuffer::~CachedCompressedReadBuffer() = default;

void CachedCompressedReadBuffer::seek(size_t offset_in_compressed_file, size_t offset_in_decompressed_block)
{
    /// Nothing to do if we already at required position
    if (!owned_cell && file_pos == offset_in_compressed_file
        && nextimpl_working_buffer_offset == offset_in_decompressed_block)
        return;

    /// Guarded subtraction, so that a corrupt mark near `SIZE_MAX` cannot alias `file_pos` through a wrapped sum.
    if (owned_cell &&
        offset_in_compressed_file <= file_pos &&
        file_pos - offset_in_compressed_file == owned_cell->compressed_size &&
        offset_in_decompressed_block <= working_buffer.size())
    {
        pos = working_buffer.begin() + offset_in_decompressed_block;
    }
    else
    {
        /// Defer the file seek until a cache miss in `prefetch` or `nextImpl`.
        file_pos = offset_in_compressed_file;
        /// We will discard our working_buffer, but have to account rest bytes
        bytes += offset();
        /// No data, everything discarded
        resetWorkingBuffer();
        owned_cell.reset();

        /// Remember required offset in decompressed block which will be set in
        /// the next ReadBuffer::next() call
        nextimpl_working_buffer_offset = offset_in_decompressed_block;
    }
}


void CachedCompressedReadBuffer::setRequestMap(ByteRangeSet ranges)
{
    if (file_in)
    {
        pending_request_map.reset();
        file_in->setRequestMap(std::move(ranges));
    }
    else
    {
        pending_request_map = std::make_unique<ByteRangeSet>(std::move(ranges));
    }
}

}
