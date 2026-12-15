#pragma once

#include <Common/PODArray.h>
#include <Compression/CompressionCodecFSST.h>
#include <Compression/ICompressionCodec.h>
#include <IO/BufferBase.h>

#include <Common/VectorWithMemoryTracking.h>
#include <city.h>

#include <optional>
#include <string_view>


namespace DB
{

class Exception;
class ReadBuffer;

/// An encoded block of the `FSST` codec, see `CompressedReadBufferFromFile::readFSSTBlock`.
struct FSSTBlock
{
    CompressionCodecFSST::EncodedBlock encoded;
    /// The size of the decoded data of the block.
    size_t decoded_size = 0;
    /// The position in the decoded data of the block where reading starts, and the same position in the codes.
    size_t start_offset = 0;
    FSST::Cursor start_cursor;
};

/// Ranges in a file, [begin, end), of compressed blocks.
using CompressedBlockRanges = VectorWithMemoryTracking<std::pair<size_t, size_t>>;

/** Basic functionality for implementation of
  *  CompressedReadBuffer, CompressedReadBufferFromFile and CachedCompressedReadBuffer.
  */
class CompressedReadBufferBase
{
protected:
    ReadBuffer * compressed_in;

    /// If 'compressed_in' buffer has whole compressed block - then use it. Otherwise copy parts of data to 'own_compressed_buffer'.
    PODArray<char> own_compressed_buffer;
    bool own_compressed_buffer_header_init = false; // true if own_compressed_buffer header was initialized
    /// Points to memory, holding compressed block.
    char * compressed_buffer = nullptr;

    /// Don't checksum on decompressing.
#if defined(FUZZER)
    bool disable_checksum = true;
#else
    bool disable_checksum = false;
#endif

    /// Allow reading data, compressed by different codecs from one file.
    bool allow_different_codecs;

    /// Report decompression errors as CANNOT_DECOMPRESS, not CORRUPTED_DATA
    bool external_data;

    /// See `refuseGatedCodecs`.
    bool refuse_gated_codecs = false;

    UInt64 statistics_hint = 0;

    /// Read compressed data into compressed_buffer. Get size of decompressed data from block header. Checksum if need.
    ///
    /// If always_copy is true then even if the compressed block is already stored in compressed_in.buffer()
    /// it will be copied into own_compressed_buffer.
    /// This is required for CheckingCompressedReadBuffer, since this is just a proxy.
    ///
    /// Returns number of compressed bytes read.
    ///
    /// If `data_to` is set, the data of a block stored as is that is not wholly in compressed_in.buffer() and fits in
    /// `data_to_size` bytes is read straight to `data_to`; then `*read_to_data_to` is true and compressed_buffer is null.
    size_t readCompressedData(
        size_t & size_decompressed,
        size_t & size_compressed_without_checksum,
        bool always_copy,
        char * data_to = nullptr,
        size_t data_to_size = 0,
        bool * read_to_data_to = nullptr);

    /// Decompress into memory pointed by `to`
    void decompressTo(char * to, size_t size_decompressed, size_t size_compressed_without_checksum);

    /// This method can change location of `to` to avoid unnecessary copy if data is uncompressed.
    /// It is more efficient for compression codec NONE but not suitable if you want to decompress into specific location.
    void decompress(BufferBase::WorkingBuffer & to, size_t size_decompressed, size_t size_compressed_without_checksum);

    /// If the block read by `readCompressedData` is encoded by `FSST`, alone or as the first codec of a chain,
    /// parses it into `block` without decoding and returns true. For a chain, the other stages are decompressed
    /// into `buffer`, which then holds the codes. Returns false for any other block, which is to be decompressed as usual.
    bool tryGetFSSTEncodedBlock(
        size_t size_decompressed, size_t size_compressed_without_checksum, CompressionCodecFSST::EncodedBlock & block, PODArray<char> & buffer);

    /// Adds diagnostics to the error message.
    void addDiagnostics(Exception & e) const;

    /// See `setRangesReadSink`. Maintained by the buffers that read from a file.
    CompressedBlockRanges * ranges_read = nullptr;

    /// A block that touches the last range extends it instead of taking a range of its own: one that follows it,
    /// from reading on, one that precedes it, from reading backwards, or one inside it, from loading a block again.
    void recordBlockRead(size_t begin, size_t end)
    {
        if (!ranges_read->empty() && begin <= ranges_read->back().second && ranges_read->back().first <= end)
        {
            auto & last = ranges_read->back();
            last.first = std::min(last.first, begin);
            last.second = std::max(last.second, end);
        }
        else
            ranges_read->emplace_back(begin, end);
    }

public:
    /// 'compressed_in' could be initialized lazily, but before first call of 'readCompressedData'.
    explicit CompressedReadBufferBase(ReadBuffer * in = nullptr, bool allow_different_codecs_ = false, bool external_data_ = false);
    virtual ~CompressedReadBufferBase();

    /// A compressed block as it is stored after its checksum: its header, which its method begins, then its payload.
    struct CompressedBlock
    {
        std::string_view data;
        size_t decompressed_bytes = 0;

        [[nodiscard]] UInt8 method() const { return static_cast<UInt8>(data.front()); }
        [[nodiscard]] std::string_view payload() const { return data.substr(ICompressionCodec::getHeaderSize()); }
    };

    /// The next block of `compressed_in`, its checksum checked unless checksums are disabled, without decompressing it,
    /// for a reader that decompresses it elsewhere; nothing at the end of `compressed_in`. The data is valid until the
    /// next read. Not to be mixed with reads of decompressed data, whose position this does not know of.
    std::optional<CompressedBlock> readCompressedBlock();

    /** Disable checksums.
      * For example, may be used when
      *  compressed data is generated by client, that cannot calculate checksums, and fill checksums with zeros instead.
      */
    void disableChecksumming()
    {
        disable_checksum = true;
    }

    /// Refuse the blocks of the codecs gated by a setting, experimental or beta, also when they are nested in `Multiple`, and
    /// the gated variants of the other codecs, see `CompressionCodecFactory::checkMethodByteIsNotGated`. For data received
    /// from a client or another server: unlike `external_data`, which a client can turn off by declaring a secondary query.
    void refuseGatedCodecs()
    {
        refuse_gated_codecs = true;
    }

    /// Makes the buffer append the range in the file, [offset, offset + compressed size with the header and the checksum),
    /// of every block it decompresses or takes decompressed from a cache, every time it loads it. `nullptr` stops it.
    void setRangesReadSink(CompressedBlockRanges * ranges_read_) { ranges_read = ranges_read_; }

    /// Identifies the column this buffer reads, see LZ4StatisticsHint.h.
    void setStatisticsHint(UInt64 hint) { statistics_hint = hint; }

    /// Some compressed read buffer can do useful seek operation
    virtual void seek(size_t /* offset_in_compressed_file */, size_t /* offset_in_decompressed_block */);
    [[nodiscard]] virtual off_t getPosition() const;

    /// Each compressed block starts with the checksum of its header and compressed data.
    using Checksum = CityHash_v1_0_2::uint128;

    /// Returns the checksum at the start of the compressed block at `source`.
    static Checksum readChecksum(const char * source);

    /// Checks that `expected_checksum` is the checksum of the `size` bytes at `data`, the header and the
    /// compressed data of a block. On a mismatch, throws an exception that tells whether a single flipped bit
    /// explains it. Its code is `CANNOT_DECOMPRESS` for external data and `CHECKSUM_DOESNT_MATCH` otherwise.
    static void validateChecksum(const char * data, size_t size, Checksum expected_checksum, bool external_data);

    CompressionCodecPtr codec;
};

}
