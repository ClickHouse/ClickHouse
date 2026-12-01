#pragma once

#include <memory>
#include <tuple>
#include <unordered_map>

#include <base/types.h>
#include <Common/PODArray.h>
#include <Common/JemallocCacheAllocator.h>


namespace DB
{

template <typename> struct ServerOwnedObjectAllocator;

/** Mark is the position in the compressed file. The compressed file consists of adjacent compressed blocks.
  * Mark is a tuple - the offset in the file to the start of the compressed block, the offset in the decompressed block to the start of the data.
  */
struct MarkInCompressedFile
{
    size_t offset_in_compressed_file;
    size_t offset_in_decompressed_block;

    auto operator<=>(const MarkInCompressedFile &) const = default;

    [[nodiscard]] auto asTuple() const { return std::make_tuple(offset_in_compressed_file, offset_in_decompressed_block); }

    [[nodiscard]] String toString() const;
    [[nodiscard]] String toStringWithRows(size_t rows_num) const;
};

/**
 * In-memory representation of an array of marks.
 *
 * Compressed files can be retained with an immutable block index, while each
 * `Reader` keeps a bounded set of decoded blocks. Plain marks use a bit-packed
 * representation that allows random access in O(1) time.
 *
 * A retained compressed file is cheap to load, but every `Reader` decodes the blocks it touches again.
 * So it is kept only while it pays off: it is not created at all if the bit-packed representation is
 * estimated to take less memory, and it is converted to the bit-packed representation once its readers
 * have decoded as many bytes as decoding the whole file takes (see `tryConvertToPacked`).
 *
 * Typical memory usage of the bit-packed representation:
 *  * ~3 bytes/mark for integer columns
 *  * ~5 bytes/mark for string columns
 *  * ~0.3 bytes/mark for trivial marks in auxiliary dict files of LowCardinality columns
 */
class MarksInCompressedFile
{
private:
    struct CompressedFile;
    /** Throughout this class:
     *   * "x" stands for offset_in_compressed_file,
     *   * "y" stands for offset_in_decompressed_block.
     */

    /** We need to store a sequence of marks, each consisting of two 64-bit integers:
     * offset_in_compressed_file and offset_in_decompressed_block. We'll call them x and y for
     * convenience, since compression doesn't care what they mean. The compression exploits the
     * following regularities:
     *  * y is usually zero.
     *  * x usually increases steadily.
     *  * Differences between x values in nearby marks usually fit in much fewer than 64 bits.
     *
     * We split the sequence of marks into blocks, each containing MARKS_PER_BLOCK marks.
     * (Not to be confused with data blocks.)
     * For each mark, we store the difference [value] - [min value in the block], for each of the
     * two values in the mark. Each block specifies the number of bits to use for these differences
     * for all marks in this block.
     * The smaller the blocks the fewer bits are required, but the bigger the relative overhead of
     * block headers.
     *
     * Packed marks and block headers all live in one contiguous array.
     */

    struct BlockInfo
    {
        // Min offset_in_compressed_file and offset_in_decompressed_block, correspondingly.
        size_t min_x = UINT64_MAX;
        size_t min_y = UINT64_MAX;

        // Place in `packed` where this block start.
        size_t bit_offset_in_packed_array{};

        // How many bits each mark takes. These numbers are bit-packed in the `packed` array.
        // Can be zero. (Especially for y, which is typically all zeroes.)
        UInt8 bits_for_x{};
        UInt8 bits_for_y{};
        // The `y` values should be <<'ed by this amount.
        // Useful for integer columns when marks granularity is a power of 2; in this case all
        // offset_in_decompressed_block values are divisible by 2^15 or so.
        UInt8 trailing_zero_bits_in_y = 63;
    };

public:
    using PlainArray = PODArray<MarkInCompressedFile>;

    /// Reader-local decompressed blocks. The shared mark-cache entry stays immutable.
    class Reader
    {
    public:
        ~Reader();

    private:
        friend MarksInCompressedFile;
        struct Impl;
        explicit Reader(std::shared_ptr<const CompressedFile> file);
        MarkInCompressedFile get(size_t idx);
        std::unique_ptr<Impl> impl;
    };

    /// Create from a complete plain marks array.
    static std::shared_ptr<MarksInCompressedFile> create(const PlainArray & marks);

    /// Index and checksum the compressed blocks without decoding all marks.
    /// If the bit-packed representation is estimated (by decoding a few samples of marks) to take
    /// less memory than the compressed file with its block index, decodes all marks and returns
    /// the bit-packed representation instead, so the choice never makes a cache entry larger.
    static std::shared_ptr<MarksInCompressedFile> createFromCompressedFile(
        PODArray<char, 4096, JemallocCacheAllocator> && content, size_t num_rows,
        size_t num_columns, bool adaptive, const String & file_name);

    [[nodiscard]] std::unique_ptr<Reader> createReader() const;
    [[nodiscard]] MarkInCompressedFile get(size_t idx, Reader * reader = nullptr) const;

    /// True if this is a retained compressed file whose readers have already decoded, in total, at least as
    /// many bytes as the whole file decompresses to. From this point on, decoding on demand costs more than
    /// decoding everything once, so the entry should be replaced with the bit-packed representation.
    [[nodiscard]] bool shouldConvertToPacked() const;

    /// Decodes all marks of a retained compressed file into the bit-packed representation.
    /// Returns nullptr if this is not a compressed file or if another thread has already claimed the conversion,
    /// so concurrent readers of a shared cache entry don't repeat the work.
    [[nodiscard]] std::shared_ptr<MarksInCompressedFile> tryConvertToPacked() const;

    /// Releases the claim taken by a successful `tryConvertToPacked` when the converted marks could not be
    /// published to the cache, so that a later reader of the same cache entry retries the conversion.
    void releaseConversionClaim() const;

    [[nodiscard]] size_t approximateMemoryUsage() const;

    [[nodiscard]] size_t getNumberOfMarks() const { return num_marks; }

    static constexpr size_t MARKS_PER_BLOCK = 256;

    /// Streaming builder that compresses marks one block at a time,
    /// avoiding the need to materialize the full plain marks array.
    /// Callers can feed marks in arbitrary-sized chunks; the builder
    /// internally buffers and flushes at MARKS_PER_BLOCK boundaries.
    class Builder
    {
    public:
        explicit Builder(size_t total_marks_);

        /// Add arbitrary number of marks. Internally buffers and compresses
        /// in MARKS_PER_BLOCK-sized blocks.
        void addMarks(const MarkInCompressedFile * marks, size_t count);

        /// Finalize and return the compressed marks object.
        /// Flushes any remaining buffered marks.
        std::shared_ptr<MarksInCompressedFile> finish();

    private:
        friend MarksInCompressedFile;

        /// Add all marks at once. Processes full blocks directly without
        /// copying into the internal buffer. Must only be called once on
        /// an empty builder (no prior addMarks calls). Used by create.
        void addAllMarks(const MarkInCompressedFile * marks, size_t count);

        /// Compress up to MARKS_PER_BLOCK marks into one internal block.
        void flushBlock(const MarkInCompressedFile * data, size_t count);

        size_t total_marks;
        size_t marks_flushed = 0;
        size_t packed_bits = 0;
        PODArray<MarkInCompressedFile> pending;
        PODArray<BlockInfo, 4096, JemallocCacheAllocator> blocks;
        PODArray<UInt64, 4096, JemallocCacheAllocator> packed;
    };

private:
    /// Private constructor used by Builder::finish, through `makeServerOwned`.
    template <typename> friend struct ServerOwnedObjectAllocator;
    MarksInCompressedFile(
        size_t num_marks_,
        PODArray<BlockInfo, 4096, JemallocCacheAllocator> && blocks_,
        PODArray<UInt64, 4096, JemallocCacheAllocator> && packed_);

    size_t num_marks;
    PODArray<BlockInfo, 4096, JemallocCacheAllocator> blocks;
    PODArray<UInt64, 4096, JemallocCacheAllocator> packed;
    std::shared_ptr<const CompressedFile> compressed_file;

    [[nodiscard]] std::shared_ptr<MarksInCompressedFile> convertToPacked() const;
    /// Estimates `approximateMemoryUsage` of the bit-packed representation from a few samples of marks.
    [[nodiscard]] size_t estimatePackedMemoryUsage() const;

    // Mark idx -> {block info, bit offset in `packed`}.
    [[nodiscard]] std::tuple<const BlockInfo *, size_t> lookUpMark(size_t idx) const;
};

using PlainMarksByName = std::unordered_map<String, std::unique_ptr<MarksInCompressedFile::PlainArray>>;

}
