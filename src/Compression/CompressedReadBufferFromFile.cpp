
#include <Compression/CompressedReadBufferFromFile.h>

#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <IO/WriteHelpers.h>
#include <IO/ByteRangeSet.h>


namespace ProfileEvents
{
    extern const Event CompressedReadBufferFSSTBlocksWithoutDecoding;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int SEEK_POSITION_OUT_OF_BOUND;
}

/// Cached: `getLogger` takes a process-global mutex, and these buffers are created per column stream
/// of every read task.
static LoggerPtr getCompressedReadBufferFromFileLogger()
{
    static LoggerPtr log = getLogger("CompressedReadBufferFromFile");
    return log;
}

bool CompressedReadBufferFromFile::nextImpl()
{
    try
    {
        if (has_pending_fsst_block)
        {
            decodePendingFSSTBlock();
            return true;
        }

        size_t size_decompressed = 0;
        size_t size_compressed_without_checksum = 0;
        const size_t block_offset = ranges_read ? file_in.getPosition() : 0;
        size_compressed = readCompressedData(size_decompressed, size_compressed_without_checksum, false);
        if (!size_compressed)
            return false;
        if (ranges_read)
            recordBlockRead(block_offset, block_offset + size_compressed);

        auto additional_size_at_the_end_of_buffer = codec->getAdditionalSizeAtTheEndOfBuffer();

        /// This is for clang static analyzer.
        chassert(size_decompressed + additional_size_at_the_end_of_buffer > 0);

        memory.resize(size_decompressed + additional_size_at_the_end_of_buffer);
        working_buffer = WorkingBuffer::fromPaddedStorage(memory, 0, size_decompressed);

        decompress(working_buffer, size_decompressed, size_compressed_without_checksum);

        /// nextimpl_working_buffer_offset is set in the seek function (lazy seek). So we have to
        /// check that we are not seeking beyond working buffer.
        if (nextimpl_working_buffer_offset > working_buffer.size())
            throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Required to move position beyond the decompressed block (pos: "
            "{}, block size: {})", nextimpl_working_buffer_offset, toString(working_buffer.size()));

        return true;
    }
    catch (Exception & e)
    {
        addDiagnostics(e);
        throw;
    }
}


CompressedReadBufferFromFile::CompressedReadBufferFromFile(std::unique_ptr<ReadBufferFromFileBase> buf, bool allow_different_codecs_)
    : BufferWithOwnMemory<ReadBuffer>(0)
    , p_file_in(std::move(buf))
    , file_in(*p_file_in)
    , log(getCompressedReadBufferFromFileLogger(), /* allowed_count */ 1, /* interval */ 1)
{
    compressed_in = &file_in;
    allow_different_codecs = allow_different_codecs_;
    LOG_TEST(log, "Decompressing {}", file_in.getFileName());
}


void CompressedReadBufferFromFile::decodePendingFSSTBlock()
{
    chassert(has_pending_fsst_block && working_buffer.empty());
    has_pending_fsst_block = false;

    const size_t size_decompressed = fsst_block.decoded_size;
    memory.resize(size_decompressed);
    working_buffer = WorkingBuffer::fromPaddedStorage(memory, 0, size_decompressed);

    const auto & encoded = fsst_block.encoded;
    FSST::decodeBlock(encoded.table, encoded.codes, encoded.codes_size, working_buffer.begin(), size_decompressed, encoded.error_code);

    /// A part of the data before the position was consumed by the reader of the encoded block and accounted in `bytes`
    /// by `finishFSSTBlock`, but `next` will account the whole block up to the position where it is read.
    /// The data skipped by `seek` was never accounted.
    chassert(bytes >= fsst_block_bytes_accounted);
    bytes -= fsst_block_bytes_accounted;
    fsst_block_bytes_accounted = 0;
    nextimpl_working_buffer_offset = fsst_block.start_offset;
}

const FSSTBlock * CompressedReadBufferFromFile::readFSSTBlock()
{
    try
    {
        if (has_pending_fsst_block)
        {
            ProfileEvents::increment(ProfileEvents::CompressedReadBufferFSSTBlocksWithoutDecoding);
            return &fsst_block;
        }

        if (pos < working_buffer.end())
            return nullptr;

        bytes += offset();
        resetWorkingBuffer();
        size_compressed = 0;

        size_t size_decompressed = 0;
        size_t size_compressed_without_checksum = 0;
        const size_t block_offset = ranges_read ? file_in.getPosition() : 0;
        size_t new_size_compressed = readCompressedData(size_decompressed, size_compressed_without_checksum, false);
        if (!new_size_compressed)
            return nullptr;
        if (ranges_read)
            recordBlockRead(block_offset, block_offset + new_size_compressed);

        size_compressed = new_size_compressed;

        if (nextimpl_working_buffer_offset > size_decompressed)
            throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Required to move position beyond the decompressed block (pos: "
                "{}, block size: {})", nextimpl_working_buffer_offset, size_decompressed);

        if (tryGetFSSTEncodedBlock(size_decompressed, size_compressed_without_checksum, fsst_block.encoded, fsst_codes_buffer))
        {
            fsst_block.decoded_size = size_decompressed;
            fsst_block.start_offset = nextimpl_working_buffer_offset;
            fsst_block.start_cursor = {};
            const auto & encoded = fsst_block.encoded;
            FSST::skip(encoded.table, encoded.codes, encoded.codes_size, fsst_block.start_cursor, fsst_block.start_offset, encoded.error_code);
            nextimpl_working_buffer_offset = 0;
            /// The data before `start_offset` is skipped by `seek`, so it is not accounted in `bytes`.
            fsst_block_bytes_accounted = 0;
            has_pending_fsst_block = true;
            ProfileEvents::increment(ProfileEvents::CompressedReadBufferFSSTBlocksWithoutDecoding);
            return &fsst_block;
        }

        /// The same as `nextImpl` and `next` do.
        auto additional_size_at_the_end_of_buffer = codec->getAdditionalSizeAtTheEndOfBuffer();
        memory.resize(size_decompressed + additional_size_at_the_end_of_buffer);
        working_buffer = WorkingBuffer::fromPaddedStorage(memory, 0, size_decompressed);
        decompress(working_buffer, size_decompressed, size_compressed_without_checksum);
        pos = working_buffer.begin() + nextimpl_working_buffer_offset;
        nextimpl_working_buffer_offset = 0;
        return nullptr;
    }
    catch (Exception & e)
    {
        addDiagnostics(e);
        throw;
    }
}

void CompressedReadBufferFromFile::finishFSSTBlock(size_t end_offset, const FSST::Cursor & end_cursor)
{
    chassert(has_pending_fsst_block && end_offset >= fsst_block.start_offset && end_offset <= fsst_block.decoded_size);

    bytes += end_offset - fsst_block.start_offset;
    fsst_block_bytes_accounted += end_offset - fsst_block.start_offset;
    fsst_block.start_offset = end_offset;
    fsst_block.start_cursor = end_cursor;

    if (end_offset == fsst_block.decoded_size)
    {
        /// The block is consumed entirely: the state is the same as after reading a decompressed block to the end.
        has_pending_fsst_block = false;
        size_compressed = 0;
        return;
    }

    /// The block stays pending until the next read. Its codes may point to the memory of `compressed_in`,
    /// which may be reused before that, e.g. by `setReadUntilPosition`, so keep a copy of them.
    const char * codes = reinterpret_cast<const char *>(fsst_block.encoded.codes);
    if (codes < fsst_codes_buffer.data() || codes >= fsst_codes_buffer.data() + fsst_codes_buffer.size())
    {
        fsst_codes_buffer.assign(codes, codes + fsst_block.encoded.codes_size);
        fsst_block.encoded.codes = reinterpret_cast<const UInt8 *>(fsst_codes_buffer.data());
    }
}

void CompressedReadBufferFromFile::prefetch(Priority priority)
{
    file_in.prefetch(priority);
}


void CompressedReadBufferFromFile::seek(size_t offset_in_compressed_file, size_t offset_in_decompressed_block)
{
    chassert(size_compressed || working_buffer.empty());

    if (has_pending_fsst_block)
    {
        /// The seek is within the pending block: move the position in it.
        if (offset_in_compressed_file == file_in.getPosition() - size_compressed && offset_in_decompressed_block <= fsst_block.decoded_size)
        {
            /// A forward seek continues from the current position, so that a sequence of increasing seeks
            /// within one block (e.g. many small ranges of marks) walks over its codes only once.
            if (offset_in_decompressed_block < fsst_block.start_offset)
            {
                fsst_block.start_offset = 0;
                fsst_block.start_cursor = {};
            }
            const auto & encoded = fsst_block.encoded;
            FSST::skip(encoded.table, encoded.codes, encoded.codes_size, fsst_block.start_cursor,
                offset_in_decompressed_block - fsst_block.start_offset, encoded.error_code);
            fsst_block.start_offset = offset_in_decompressed_block;
            return;
        }

        has_pending_fsst_block = false;
        size_compressed = 0;
    }

    /// Nothing to do if we already at required position
    if (!size_compressed && static_cast<size_t>(file_in.getPosition()) == offset_in_compressed_file && /// correct position in compressed file
        nextimpl_working_buffer_offset == offset_in_decompressed_block) /// we will move our position to correct one
        return;

    /// Our seek is within working_buffer, so just move the position
    /// Compare by subtracting from the current position, guarded against wrap-around: a corrupt mark near
    /// `SIZE_MAX` must not alias the current position through a wrapped sum.
    const size_t current_position_in_compressed_file = static_cast<size_t>(file_in.getPosition());
    if (size_compressed &&
        offset_in_compressed_file <= current_position_in_compressed_file &&
        current_position_in_compressed_file - offset_in_compressed_file == size_compressed &&
        offset_in_decompressed_block <= working_buffer.size())
    {
        pos = working_buffer.begin() + offset_in_decompressed_block;
    }
    else /// Our seek outside working buffer, so perform "lazy seek"
    {
        /// Actually seek compressed file
        LOG_TEST(log, "Seek to position {} in compressed file {}", offset_in_compressed_file, file_in.getFileName());
        file_in.seek(offset_in_compressed_file, SEEK_SET);
        /// We will discard our working_buffer, but have to account rest bytes
        bytes += offset();
        /// No data, everything discarded
        resetWorkingBuffer();
        size_compressed = 0;
        /// Remember required offset in decompressed block which will be set in
        /// the next ReadBuffer::next() call
        nextimpl_working_buffer_offset = offset_in_decompressed_block;
    }
}

off_t CompressedReadBufferFromFile::getPosition() const
{
    return file_in.getPosition();
}

size_t CompressedReadBufferFromFile::readBigWithPadding(char * to, size_t n, size_t padding)
{
    try
    {
        size_t bytes_read = 0;

        if (has_pending_fsst_block)
            next();

        /// If there are unread bytes in the buffer, then we copy needed to `to`.
        if (pos < working_buffer.end())
            bytes_read += read(to, std::min(static_cast<size_t>(working_buffer.end() - pos), n));

        /// If you need to read more - we will, if possible, decompress at once to `to`.
        while (bytes_read < n)
        {
            size_t size_decompressed = 0;
            size_t size_compressed_without_checksum = 0;

            bytes += offset();
            resetWorkingBuffer();
            size_compressed = 0;
            const size_t block_offset = ranges_read ? file_in.getPosition() : 0;
            bool read_to_destination = false;
            size_t new_size_compressed = readCompressedData(
                size_decompressed,
                size_compressed_without_checksum,
                false,
                nextimpl_working_buffer_offset == 0 ? to + bytes_read : nullptr,
                n - bytes_read,
                &read_to_destination);

            if (!new_size_compressed)
                return bytes_read;
            if (ranges_read)
                recordBlockRead(block_offset, block_offset + new_size_compressed);

            if (read_to_destination)
            {
                bytes_read += size_decompressed;
                bytes += size_decompressed;
                continue;
            }

            auto additional_size_at_the_end_of_buffer = codec->getAdditionalSizeAtTheEndOfBuffer();

            /// If the decompressed block fits entirely where it needs to be copied and we don't
            /// need to skip some bytes in decompressed data (seek happened before readBig call).
            /// The codec may write past the end of the block, into the rest of `to` or the padding after it.
            if (nextimpl_working_buffer_offset == 0 && size_decompressed <= n - bytes_read
                && size_decompressed + additional_size_at_the_end_of_buffer <= n - bytes_read + padding)
            {
                decompressTo(to + bytes_read, size_decompressed, size_compressed_without_checksum);
                bytes_read += size_decompressed;
                bytes += size_decompressed;
            }
            else if (nextimpl_working_buffer_offset > 0)
            {
                /// Need to skip some bytes in decompressed data (seek happened before readBig call).
                size_compressed = new_size_compressed;

                /// This is for clang static analyzer.
                chassert(size_decompressed + additional_size_at_the_end_of_buffer > 0);
                memory.resize(size_decompressed + additional_size_at_the_end_of_buffer);
                working_buffer = WorkingBuffer::fromPaddedStorage(memory, 0, size_decompressed);
                /// Synchronous mode must be set since we need read partial data immediately from working buffer to target buffer.
                decompress(working_buffer, size_decompressed, size_compressed_without_checksum);

                if (nextimpl_working_buffer_offset > working_buffer.size())
                    throw Exception(
                        ErrorCodes::SEEK_POSITION_OUT_OF_BOUND,
                        "Required to move position beyond the decompressed block (pos: {}, block size: {})",
                        nextimpl_working_buffer_offset,
                        toString(working_buffer.size()));

                /// Read partial data from first block. Won't run here at second block.
                /// Avoid to call nextImpl and unnecessary memcpy in read when the second block fits entirely to output buffer.
                size_t size_partial = std::min((size_decompressed - nextimpl_working_buffer_offset),(n - bytes_read));
                pos = working_buffer.begin() + nextimpl_working_buffer_offset;
                nextimpl_working_buffer_offset = 0;
                bytes_read += read(to + bytes_read, size_partial);
            }
            else
            {
                size_compressed = new_size_compressed;

                /// This is for clang static analyzer.
                chassert(size_decompressed + additional_size_at_the_end_of_buffer > 0);
                memory.resize(size_decompressed + additional_size_at_the_end_of_buffer);
                working_buffer = WorkingBuffer::fromPaddedStorage(memory, 0, size_decompressed);
                // Asynchronous mode can be set here because working_buffer wouldn't be overwritten any more since this is the last block.
                decompress(working_buffer, size_decompressed, size_compressed_without_checksum);

                /// Read partial data from last block.
                pos = working_buffer.begin();
                bytes_read += read(to + bytes_read, n - bytes_read);
                break;
            }
        }

        return bytes_read;
    }
    catch (Exception & e)
    {
        addDiagnostics(e);
        throw;
    }
}


void CompressedReadBufferFromFile::setRequestMap(ByteRangeSet ranges)
{
    file_in.setRequestMap(std::move(ranges));
}

}
