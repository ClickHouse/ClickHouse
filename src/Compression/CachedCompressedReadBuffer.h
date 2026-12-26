#pragma once

#include <memory>
#include <optional>
#include <ctime>
#include <IO/ReadBufferFromFileBase.h>
#include <Compression/CompressedReadBufferBase.h>
#include <IO/UncompressedCache.h>


namespace DB
{

/** A buffer for reading from a compressed file using the cache of decompressed blocks.
  * The external cache is passed as an argument to the constructor.
  * Allows you to increase performance in cases where the same blocks are often read.
  * Disadvantages:
  * - in case you need to read a lot of data in a row, but some of them only a part is cached, you have to do seek-and.
  */
class CachedCompressedReadBuffer final : public CompressedReadBufferBase, public ReadBuffer
{
private:
    std::function<std::unique_ptr<ReadBufferFromFileBase>()> file_in_creator;
    UncompressedCache * cache;
    std::unique_ptr<ReadBufferFromFileBase> file_in;

    const std::string path;

    /// Compressed offset of the next block. The underlying file can be at a different offset.
    size_t file_pos;

    /// The bound passed to `file_in`: its input may end there, before the end of the file.
    /// Applied lazily in `initInput` when `file_in` has not been created yet, so cache hits
    /// avoid opening the underlying file.
    std::optional<size_t> read_until_position;
    bool has_pending_read_until = false;
    std::unique_ptr<ByteRangeSet> pending_request_map;

    /// A piece of data from the cache, or a piece of read data that we put into the cache.
    UncompressedCache::MappedPtr owned_cell;

    void initInput();

    bool nextImpl() override;

    void prefetch(Priority priority) override;

    /// Passed into file_in.
    ReadBufferFromFileBase::ProfileCallback profile_callback;
    clockid_t clock_type {};


    /// Check comment in CompressedReadBuffer
    /* size_t nextimpl_working_buffer_offset; */

public:
    CachedCompressedReadBuffer(const std::string & path, std::function<std::unique_ptr<ReadBufferFromFileBase>()> file_in_creator, UncompressedCache * cache_, bool allow_different_codecs_ = false);
    ~CachedCompressedReadBuffer() override;

    /// Record the offset without moving the underlying file on a cache hit.
    void seek(size_t offset_in_compressed_file, size_t offset_in_decompressed_block) override;

    off_t getPosition() const override { return file_pos; }

    void setProfileCallback(const ReadBufferFromFileBase::ProfileCallback & profile_callback_, clockid_t clock_type_ = CLOCK_MONOTONIC_COARSE)
    {
        profile_callback = profile_callback_;
        clock_type = clock_type_;
    }

    void setReadUntilPosition(size_t position) override
    {
        read_until_position = position;
        if (file_in)
        {
            file_in->setReadUntilPosition(position);
            has_pending_read_until = false;
        }
        else
        {
            has_pending_read_until = true;
        }
    }

    void setReadUntilEnd() override
    {
        read_until_position.reset();
        if (file_in)
        {
            file_in->setReadUntilEnd();
            has_pending_read_until = false;
        }
        else
        {
            has_pending_read_until = true;
        }
    }

    void setRequestMap(ByteRangeSet ranges) override;
};

}
