#pragma once

#include <memory>
#include <time.h>
#include <Compression/CompressedReadBufferBase.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Common/LoggingHelpers.h>


namespace DB
{

class MMappedFileCache;
class ZstdIncrementalDecompressor;


/// Unlike CompressedReadBuffer, it can do seek.
class CompressedReadBufferFromFile final : public CompressedReadBufferBase, public BufferWithOwnMemory<ReadBuffer>
{
private:
      /** At any time, one of three things is true:
      * a) size_compressed = 0 and working_buffer is empty
      * b)
      *  - `working_buffer` contains the entire block.
      *  - `file_in` points to the end of this block.
      *  - `size_compressed` contains the compressed size of this block.
      * c) as b), but a frame is in progress in `partial_decompressor`: `working_buffer` ends at the end of the decompressed part,
      *  `file_in` is not read or seeked until the reader leaves the block, and the rest is read where `readCompressedData`
      *  left it. If that is the buffer of a `file_in` that may release it, see `detachPartialDecompressionSource`.
      */
    std::unique_ptr<ReadBufferFromFileBase> p_file_in;
    ReadBufferFromFileBase & file_in;
    const bool file_in_keeps_returned_data;
    size_t size_compressed = 0;

    LogSeriesLimiter log;

    /// This field inherited from ReadBuffer. It's used to perform "lazy" seek, so in seek() call we:
    /// 1) actually seek only underlying compressed file_in to offset_in_compressed_file;
    /// 2) reset current working_buffer;
    /// 3) remember the position in decompressed block in nextimpl_working_buffer_offset.
    /// After following ReadBuffer::next() -> nextImpl call we will read new data into working_buffer and
    /// ReadBuffer::next() will move our position in the fresh working_buffer to nextimpl_working_buffer_offset and
    /// reset it to zero.
    ///
    /// NOTE: We have independent readBig implementation, so we have to take
    /// nextimpl_working_buffer_offset into account there as well.
    ///
    /* size_t nextimpl_working_buffer_offset; */

    /// Decompresses only the beginning of a ZSTD block when a read needs only that (state c above). Created at the first such block.
    std::unique_ptr<ZstdIncrementalDecompressor> partial_decompressor;
    bool partial_source_in_file_in = false;

    [[nodiscard]] bool partialDecompressionInProgress() const;
    bool startPartialDecompression(size_t size_decompressed, size_t size_compressed_without_checksum, size_t min_bytes);
    void continuePartialDecompression(size_t min_bytes);
    /// Called before `prefetch`, `setReadUntilPosition`, `setReadUntilEnd` and `setRequestMap` of `file_in`, which may release
    /// its buffer: copies the rest of the frame in progress from that buffer to `own_compressed_buffer`.
    void detachPartialDecompressionSource();

    bool nextImpl() override;

    void prefetch(Priority priority) override;

public:
    explicit CompressedReadBufferFromFile(std::unique_ptr<ReadBufferFromFileBase> buf, bool allow_different_codecs_ = false);
    ~CompressedReadBufferFromFile() override;

    /// Seek is lazy in some sense. We move position in compressed file_in to offset_in_compressed_file, but don't
    /// read data into working_buffer and don't shift our position to offset_in_decompressed_block. Instead
    /// we store this offset inside nextimpl_working_buffer_offset.
    void seek(size_t offset_in_compressed_file, size_t offset_in_decompressed_block) override;

    [[nodiscard]] off_t getPosition() const override;

    [[nodiscard]] size_t readBig(char * to, size_t n) override { return readBigWithPadding(to, n, 0); }
    [[nodiscard]] size_t readBigWithPadding(char * to, size_t n, size_t padding) override;

    /// The compressed blocks whose data lies wholly within the skipped bytes are read and their checksums verified, but not decompressed.
    void ignoreBig(size_t n) override;

    void setProfileCallback(const ReadBufferFromFileBase::ProfileCallback & profile_callback_, clockid_t clock_type_ = CLOCK_MONOTONIC_COARSE)
    {
        file_in.setProfileCallback(profile_callback_, clock_type_);
    }

    void setReadUntilPosition(size_t position) override;

    void setReadUntilEnd() override;

    void setRequestMap(ByteRangeSet ranges) override;
};

}
