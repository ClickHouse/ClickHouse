#pragma once

#include <limits>
#include <memory>
#include <optional>
#include <tuple>
#include <unordered_map>

#include <base/types.h>
#include <Common/PODArray.h>
#include <Common/JemallocCacheAllocator.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Compression/CompressedBlockSizes.h>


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
 * There are two representations.
 *
 * The bit-packed one holds all marks and allows random access in O(1) time.
 * Typical memory usage:
 *  * ~3 bytes/mark for integer columns
 *  * ~5 bytes/mark for string columns
 *  * ~0.3 bytes/mark for trivial marks in auxiliary dict files of LowCardinality columns
 *
 * The other one is a compressed marks file that is decoded on demand (see `createFromCompressedFile`).
 * Loading it does not decode anything, so a cold read of a few ranges decodes only the compressed blocks
 * with the marks it needs, instead of all marks of the file. Every block is decoded at most once: its marks
 * are bit-packed and kept in the object, which is shared through the mark cache, so reading the same marks
 * again costs the same as with the bit-packed representation. The object grows while its blocks are decoded.
 * As soon as it takes more memory than the bit-packed marks of the whole file would take (their size is estimated
 * from the marks that are already decoded), the rest of the file is decoded, and the object is to be replaced
 * with the bit-packed representation (see `getPacked`).
 * So no compressed block is decoded twice, and while the object is decoded on demand, it takes no more memory
 * than the bit-packed representation would, up to the marks of one compressed block.
 *
 * A compressed file whose blocks are known without reading it can also be loaded on demand (see
 * `createForCompressedFile`): the object does not hold the whole file, and a read reads from the file only the ranges
 * with the marks it needs (see `isLoadedOnDemand`). The ranges are held and decoded on demand the same way as the
 * whole file is, and the object is to be replaced with the bit-packed representation by the same rule, once the
 * whole file is loaded.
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

    /// Create from a complete plain marks array.
    static std::shared_ptr<MarksInCompressedFile> create(const PlainArray & marks);

    /// Create from the content of a compressed marks file with `num_rows` rows of `num_columns` marks each
    /// (and the granularity after them, if `adaptive`).
    /// Indexes and checksums the compressed blocks, but does not decode them: the result decodes them on demand.
    /// A file with a single compressed block has nothing to save, so its marks are decoded at once,
    /// and the result is the bit-packed representation.
    static std::shared_ptr<MarksInCompressedFile> createFromCompressedFile(
        PODArray<char, 4096, JemallocCacheAllocator> && content, size_t num_rows,
        size_t num_columns, bool adaptive, const String & file_name);

    /// Create for a compressed marks file whose blocks are known without reading it: `block_sizes` are the sizes
    /// of every block, in the file and of its data. The file has `num_rows` rows of `num_columns` marks each
    /// (and the granularity after them, if `adaptive`). Nothing is read here: the result is loaded on demand.
    static std::shared_ptr<MarksInCompressedFile> createForCompressedFile(
        const VectorWithMemoryTracking<CompressedBlockSizes> & block_sizes, size_t num_rows,
        size_t num_columns, bool adaptive, const String & file_name);

    /// Thread safe. For a compressed file that is decoded on demand, decodes the compressed blocks
    /// with the mark, unless they are already decoded.
    [[nodiscard]] MarkInCompressedFile get(size_t idx) const;

    /// Whether the marks are loaded on demand: the object does not hold the whole file, and the caller reads the
    /// blocks with the marks it needs from the file. Before `get`, the caller asks for the range of the file that
    /// is missing for the marks (`getMissingFileRange`), claims it (`claimFileRange`), reads it, gives it to
    /// `addFileRange`, and releases it (`releaseFileRange`).
    /// Such marks are decoded on demand as well, so the methods for the owner of a mark cache entry apply to them.
    [[nodiscard]] bool isLoadedOnDemand() const;

    struct FileRange
    {
        size_t begin = 0;
        size_t end = 0;
    };

    /// The range of the file with all the blocks that the marks [begin, end) need and that are not loaded yet,
    /// or `nullopt` if nothing is missing, as it is for marks that are not loaded on demand. Thread safe.
    /// A range smaller than `min_size` is extended with the blocks after it that are not loaded either,
    /// so that the marks which are likely to be read next do not take a read of their own.
    /// Blocks in the middle that are loaded already are inside the range only while a run of them takes less than
    /// `max_loaded_gap` bytes, which is what another read costs. The range ends before a longer run, so the caller
    /// loads the range and asks again, until nothing is missing.
    [[nodiscard]] std::optional<FileRange> getMissingFileRange(
        size_t begin, size_t end, size_t min_size = 0, size_t max_loaded_gap = std::numeric_limits<size_t>::max()) const;

    /// Claims a range that `getMissingFileRange` has returned, so that the caller alone reads it from the file.
    /// While a range is claimed, another caller that asks for a range with a block of it waits, and then gets only
    /// what is still missing of its range. So a block is read once, also when many threads need it at the same time.
    /// Returns what the caller has to read: the claimed range without the blocks at its ends that are loaded now,
    /// or `nullopt` if nothing is left to read. A claimed range must be released, whatever happens to the read.
    [[nodiscard]] std::optional<FileRange> claimFileRange(FileRange range) const;
    void releaseFileRange(FileRange range) const;

    /// Takes the content of a range of the file, which `getMissingFileRange` or `claimFileRange` has returned.
    /// The blocks of the range are kept as they are in the file and are decoded on demand, as the blocks of a file
    /// that is held as a whole are. Thread safe: a block that another thread has loaded in the meantime is skipped.
    /// A block is kept once: if some blocks of the range are loaded already, only the content of the other ones
    /// is kept, so the object never holds more than its loaded blocks take in the file.
    /// Returns the number of marks in the blocks that it has loaded.
    size_t addFileRange(FileRange range, PODArray<char, 4096, JemallocCacheAllocator> && data) const;

    /// The methods below are for the owner of a mark cache entry with a compressed file that is decoded on demand.
    /// Decoding a block makes the object larger, and at some point the object should be replaced with the bit-packed
    /// representation, while the mark cache charges an entry by its memory usage at the time it was set.
    /// So after a call of `get`, the owner should check `takeCacheUpdate`, and if it returns true, either replace
    /// the cache entry with `getPacked`, if it is not nullptr, or make the cache weigh the entry again.

    [[nodiscard]] bool isDecodedOnDemand() const { return compressed_file != nullptr; }

    /// Returns true if `approximateMemoryUsage` or `getPacked` has changed since the last call that returned true.
    [[nodiscard]] bool takeCacheUpdate() const;

    /// Makes a later call of `takeCacheUpdate` return true again, for a caller that got true but failed to update the cache.
    void requestCacheUpdate() const;

    /// The bit-packed marks of the whole file. It is nullptr while decoding on demand takes less memory than them.
    /// Once it is not nullptr, `get` takes the marks from it.
    [[nodiscard]] std::shared_ptr<MarksInCompressedFile> getPacked() const;

    /// Decodes the blocks of a compressed file that are not decoded yet, and returns the bit-packed marks of the whole file,
    /// the same ones as `getPacked` returns after that. It is for a caller that wants all the marks to be ready,
    /// such as prewarming of the mark cache. Only for marks that are decoded on demand. If they are loaded on demand,
    /// all the blocks must be loaded before.
    [[nodiscard]] std::shared_ptr<MarksInCompressedFile> decodeAll() const;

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
    /// If it is set, this is a compressed file that is decoded on demand, and `blocks` and `packed` are empty.
    /// It synchronizes its changes itself.
    std::shared_ptr<CompressedFile> compressed_file;

    /// The memory taken by `blocks` and `packed` if nothing more is allocated for them than they hold.
    [[nodiscard]] size_t packedBytes() const;

    // Mark idx -> {block info, bit offset in `packed`}.
    [[nodiscard]] std::tuple<const BlockInfo *, size_t> lookUpMark(size_t idx) const;
};

using PlainMarksByName = UnorderedMapWithMemoryTracking<String, std::unique_ptr<MarksInCompressedFile::PlainArray>>;

}
