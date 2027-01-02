
#include <Compression/CompressedReadBufferFromFile.h>

#include <Compression/CompressionInfo.h>
#include <Compression/ZstdIncrementalDecompressor.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <IO/WriteHelpers.h>
#include <IO/ByteRangeSet.h>
#include <IO/AsynchronousReadBufferFromFileDescriptor.h>
#include <IO/MMapReadBufferFromFileDescriptor.h>
#include <IO/MMapReadBufferFromFileWithCache.h>
#include <IO/ReadBufferFromFileDescriptor.h>
#include <base/arithmeticOverflow.h>


namespace ProfileEvents
{
    extern const Event CompressedReadBufferBlocks;
    extern const Event CompressedReadBufferBytes;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
}

bool CompressedReadBufferFromFile::startPartialDecompression(size_t size_decompressed, size_t size_compressed_without_checksum, size_t min_bytes)
{
    if (!codec || codec->getMethodByte() != static_cast<uint8_t>(CompressionMethodByte::ZSTD)
        || min_bytes + ZstdIncrementalDecompressor::max_block_size >= size_decompressed)
        return false;

    const UInt8 header_size = ICompressionCodec::getHeaderSize();
    if (size_compressed_without_checksum <= header_size)
        return false;

    const char * frame = compressed_buffer + header_size;
    const size_t frame_size = size_compressed_without_checksum - header_size;
    if (!partial_decompressor)
        partial_decompressor = std::make_unique<ZstdIncrementalDecompressor>();
    if (!partial_decompressor->start(frame, frame_size, memory.data(), size_decompressed))
        return false;

    /// `readCompressedData` either copies the block to `own_compressed_buffer` after the checksum or uses it in `file_in`'s buffer.
    partial_source_in_file_in = !file_in_keeps_returned_data && compressed_buffer != own_compressed_buffer.data() + sizeof(Checksum);

    ProfileEvents::increment(ProfileEvents::CompressedReadBufferBlocks);
    continuePartialDecompression(min_bytes);
    return true;
}

bool CompressedReadBufferFromFile::partialDecompressionInProgress() const
{
    return partial_decompressor && partial_decompressor->inProgress();
}

void CompressedReadBufferFromFile::continuePartialDecompression(size_t min_bytes)
{
    const size_t decompressed_before = partial_decompressor->decompressedBytes();
    const size_t decompressed = partial_decompressor->decompressAtLeast(min_bytes);
    ProfileEvents::increment(ProfileEvents::CompressedReadBufferBytes, decompressed - decompressed_before);
    working_buffer = WorkingBuffer::fromPaddedStorage(memory, 0, decompressed);
}

void CompressedReadBufferFromFile::detachPartialDecompressionSource()
{
    if (!partial_source_in_file_in || !partialDecompressionInProgress())
        return;

    const size_t size = partial_decompressor->remainingSourceSize();
    own_compressed_buffer.resize(size);
    memcpy(own_compressed_buffer.data(), partial_decompressor->remainingSource(), size);
    own_compressed_buffer_header_init = false;
    partial_decompressor->relocateSource(own_compressed_buffer.data());
    partial_source_in_file_in = false;
}

/// Whether the data that `in` has returned stays valid until `in` is read or seeked again, also across `prefetch`,
/// `setReadUntilPosition`, `setReadUntilEnd` and `setRequestMap`: the local file buffers do not override the last three,
/// and their `prefetch` reads into another buffer or only advises the OS. Other buffers may release their data there.
static bool keepsReturnedData(const ReadBufferFromFileBase & in)
{
    return dynamic_cast<const ReadBufferFromFileDescriptor *>(&in)
        || dynamic_cast<const AsynchronousReadBufferFromFileDescriptor *>(&in)
        || dynamic_cast<const MMapReadBufferFromFileDescriptor *>(&in)
        || dynamic_cast<const MMapReadBufferFromFileWithCache *>(&in);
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
        if (partialDecompressionInProgress())
        {
            /// `working_buffer` keeps the beginning of the block (ZSTD needs it as the history): skip the old part,
            /// which `next` has already added to `bytes`.
            const size_t old_size = working_buffer.size();
            continuePartialDecompression(old_size + 1);
            bytes -= old_size;
            nextimpl_working_buffer_offset = old_size;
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
    , file_in_keeps_returned_data(keepsReturnedData(file_in))
    , log(getCompressedReadBufferFromFileLogger(), /* allowed_count */ 1, /* interval */ 1)
{
    compressed_in = &file_in;
    allow_different_codecs = allow_different_codecs_;
    LOG_TEST(log, "Decompressing {}", file_in.getFileName());
}

CompressedReadBufferFromFile::~CompressedReadBufferFromFile() = default;


void CompressedReadBufferFromFile::prefetch(Priority priority)
{
    detachPartialDecompressionSource();
    file_in.prefetch(priority);
}


void CompressedReadBufferFromFile::seek(size_t offset_in_compressed_file, size_t offset_in_decompressed_block)
{
    chassert(size_compressed || working_buffer.empty());

    if (partialDecompressionInProgress())
    {
        if (size_compressed && offset_in_compressed_file == file_in.getPosition() - size_compressed)
        {
            if (offset_in_decompressed_block > working_buffer.size())
            {
                const size_t pos_offset = offset();
                continuePartialDecompression(offset_in_decompressed_block);
                pos = working_buffer.begin() + pos_offset;
            }
        }
        else
            partial_decompressor->reset();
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

        /// If there are unread bytes in the buffer, then we copy needed to `to`.
        if (pos < working_buffer.end())
            bytes_read += read(to, std::min(static_cast<size_t>(working_buffer.end() - pos), n));

        /// If you need to read more - we will, if possible, decompress at once to `to`.
        while (bytes_read < n)
        {
            if (partialDecompressionInProgress())
            {
                if (!next())
                    return bytes_read;
                bytes_read += read(to + bytes_read, std::min(available(), n - bytes_read));
                continue;
            }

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

                if (!startPartialDecompression(size_decompressed, size_compressed_without_checksum, n - bytes_read))
                {
                    working_buffer = WorkingBuffer::fromPaddedStorage(memory, 0, size_decompressed);
                    // Asynchronous mode can be set here because working_buffer wouldn't be overwritten any more since this is the last block.
                    decompress(working_buffer, size_decompressed, size_compressed_without_checksum);
                }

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


void CompressedReadBufferFromFile::ignoreBig(size_t n)
{
    if (n <= available())
    {
        ignore(n);
        return;
    }

    try
    {
        n -= available();

        if (partialDecompressionInProgress())
        {
            const size_t rest_of_block = partial_decompressor->remainingDecompressedSize();
            if (n < rest_of_block)
            {
                const size_t new_offset = working_buffer.size() + n;
                continuePartialDecompression(new_offset);
                pos = working_buffer.begin() + new_offset;
                return;
            }

            n -= rest_of_block;
            bytes += rest_of_block;
            partial_decompressor->reset();
        }

        pos = working_buffer.end();
        bytes += offset();
        resetWorkingBuffer();
        size_compressed = 0;

        /// After a lazy seek the position is this many bytes into the next block.
        size_t offset_in_first_block = std::exchange(nextimpl_working_buffer_offset, 0);
        bool first_block = true;

        while (n)
        {
            size_t size_decompressed = 0;
            size_t size_compressed_without_checksum = 0;
            const size_t block_offset = ranges_read ? file_in.getPosition() : 0;
            const size_t new_size_compressed = readCompressedData(size_decompressed, size_compressed_without_checksum, false);
            if (!new_size_compressed)
                throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Attempt to read after eof");
            if (ranges_read)
                recordBlockRead(block_offset, block_offset + new_size_compressed);

            if (first_block)
            {
                if (offset_in_first_block > size_decompressed || common::addOverflow(n, offset_in_first_block, n))
                    throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Required to move position beyond the decompressed block (pos: "
                        "{}, block size: {})", offset_in_first_block, size_decompressed);
                first_block = false;
            }

            if (n < size_decompressed)
            {
                size_compressed = new_size_compressed;
                memory.resize(size_decompressed + codec->getAdditionalSizeAtTheEndOfBuffer());
                if (!startPartialDecompression(size_decompressed, size_compressed_without_checksum, n))
                {
                    working_buffer = WorkingBuffer::fromPaddedStorage(memory, 0, size_decompressed);
                    decompress(working_buffer, size_decompressed, size_compressed_without_checksum);
                }
                pos = working_buffer.begin() + n;
                return;
            }

            n -= size_decompressed;
            bytes += size_decompressed;
        }
    }
    catch (Exception & e)
    {
        addDiagnostics(e);
        throw;
    }
}


void CompressedReadBufferFromFile::setReadUntilPosition(size_t position)
{
    detachPartialDecompressionSource();
    file_in.setReadUntilPosition(position);
}

void CompressedReadBufferFromFile::setReadUntilEnd()
{
    detachPartialDecompressionSource();
    file_in.setReadUntilEnd();
}

void CompressedReadBufferFromFile::setRequestMap(ByteRangeSet ranges)
{
    detachPartialDecompressionSource();
    file_in.setRequestMap(std::move(ranges));
}

}
