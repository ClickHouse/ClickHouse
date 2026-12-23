#pragma once

#include <IO/Deflate/DeflateCommon.h>


namespace DB::Deflate
{

/// The functions to allocate and free the memory of a compressor. By default, `malloc` and `free`.
struct MemoryFunctions
{
    void * (*allocate)(void * opaque, size_t size) = nullptr;
    void (*free)(void * opaque, void * ptr) = nullptr;
    void * opaque = nullptr;
};

/// What a compressor is restricted to, in addition to the level: the strategies of zlib.
enum class CompressionStrategy : UInt8
{
    Default,
    /// No matches, only the Huffman coding of the bytes.
    HuffmanOnly,
    /// Only the matches with the offset 1: runs of equal bytes.
    RunLength,
    /// No blocks with dynamic Huffman codes.
    FixedCodes,
};

struct CompressorOptions
{
    int level = 6;
    CompressionStrategy strategy = CompressionStrategy::Default;

    /// The size of the window of the decoder: the offsets of matches are smaller than it.
    UInt32 window_size = MAX_MATCH_OFFSET;

    /// If not zero, they replace the parameters of the level: how many candidates for a match are looked at,
    /// and the length of a match that is taken without looking further. The level still selects the algorithm.
    /// At the level 1, a depth of 1 selects the quick mode: one earlier position with the same hash is tried
    /// instead of two. It is faster, it compresses worse, and it is not what libdeflate does at any level.
    UInt32 max_search_depth = 0;
    UInt32 nice_match_length = 0;

    /// For the quick mode of the level 1 and for the levels 2 - 9. If not zero, of the positions inside a match
    /// (after the ones where a match was searched) only the first `max_insert_length` are remembered for the search
    /// of the next matches; zlib has a similar limit at its fast levels. It is faster on highly compressible data,
    /// where remembering every byte of the long matches is a large part of the work, it compresses a little worse,
    /// and the output is not the one of libdeflate anymore.
    UInt32 max_insert_length = 0;

    /// If not zero, `compressBlocks` will be called only with parts not larger than this, and `compress` will not be
    /// called at all: the state of the compressor is smaller then.
    size_t max_part_size = 0;

    MemoryFunctions memory_functions;
};

/// Where the compressed bits go. The bits that do not make a whole byte yet are kept in `bitbuf`.
struct OutputBitstream
{
    UInt64 bitbuf = 0;
    /// The number of bits in `bitbuf`: at most 7 between the blocks.
    UInt32 bitcount = 0;
    UInt8 * next = nullptr;
    UInt8 * end = nullptr;
    /// A block did not fit into the output. Nothing of it was written.
    bool overflow = false;
};

/** A compressor to the raw DEFLATE format.
  *
  * The compression levels are the ones of libdeflate, and the output for the whole input at once is byte-identical
  * to the output of libdeflate at the same level:
  *
  *   0       no compression, only uncompressed blocks;
  *   1       the first match from a hash table with two entries per bucket, blocks of a fixed size;
  *   2 - 4   greedy parsing: the longest match from hash chains;
  *   5 - 7   lazy parsing: a match is taken if there is no better one at the next position;
  *   8 - 9   the same, looking two positions ahead;
  *   10 - 12 near-optimal parsing: all the matches are found with binary trees, and then the cheapest sequence
  *           of them is chosen for every block in a few passes, with the costs of the symbols from the previous pass.
  *
  * The levels from 2 split the input into blocks where the statistics of the data change.
  *
  * The compressor can also continue a stream: compress the next part of the data using the previous 32 KiB
  * as the dictionary (`compressBlocks`). This is what the implementation of the zlib API is built on.
  *
  * The object is a handle of the state, which is from 200 KiB to 9 MiB depending on the level.
  */
class Compressor
{
public:
    static constexpr int MIN_LEVEL = 0;
    static constexpr int MAX_LEVEL = 12;
    static constexpr int DEFAULT_LEVEL = 6;

    /** The options for a level of zlib, from 0 to 9. The levels of zlib are mapped to the algorithms of this compressor
      * with their own parameters, which are chosen so that at every level the compression is faster than the one
      * of zlib-ng at this level, and the result is not larger or larger by a fraction of a percent, for different kinds
      * of data (text, rows in TSV and JSON, columns of numbers, logs, machine code) on x86-64 and AArch64.
      */
    static CompressorOptions optionsForZlibLevel(int zlib_level);

    /// An empty object: only to be assigned to.
    Compressor() = default;

    /// The compressor is not usable (`isValid` returns false) if the level is out of range or there is no memory.
    explicit Compressor(int level, const MemoryFunctions & memory_functions = {});
    explicit Compressor(const CompressorOptions & options);
    ~Compressor();

    Compressor(const Compressor &) = delete;
    Compressor & operator=(const Compressor &) = delete;
    Compressor(Compressor && other) noexcept;
    Compressor & operator=(Compressor && other) noexcept;

    [[nodiscard]] bool isValid() const { return state != nullptr; }
    [[nodiscard]] int getLevel() const;

    /// Compress the whole input into a complete DEFLATE stream.
    /// Returns the size of the result, or 0 if it does not fit into the output.
    size_t compress(const void * in, size_t in_size, void * out, size_t out_capacity);

    /** Compress a chunk of a DEFLATE stream without terminating the stream and independently of the other chunks:
      * the output consists of non-final blocks and ends at a byte boundary, so the outputs for several chunks
      * can be concatenated and then followed by a final block.
      * Returns the size of the result, or 0 if it does not fit into the output.
      */
    size_t compressChunk(const void * in, size_t in_size, void * out, size_t out_capacity);

    /// The upper bound of the size of the result of `compress` for an input of the given size.
    static size_t compressBound(size_t in_size);
    /// The same for `compressChunk`.
    static size_t compressChunkBound(size_t in_size);

    /// Start a new stream for `compressBlocks`.
    void resetStream();

    /** Compress the next part of a stream into blocks, which are appended to `os`; the last of them is marked as final
      * if `is_final`. The part must be located in memory right after the previous part of the stream (at least
      * the last 32 KiB of it), which serves as the dictionary. If the data was moved in memory along with
      * the dictionary, call `moveData` before.
      *
      * The blocks are not aligned to a byte boundary: after the call, up to 7 bits remain in `os`.
      * If the output is too small, `os.overflow` is set, and the stream cannot be continued.
      */
    void compressBlocks(const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os);

    /// Tell that the data of the stream was moved by `distance` bytes towards lower addresses.
    void moveData(size_t distance);

    /// Start a new stream that has a preset dictionary: `size` bytes (32 KiB at most) located in memory
    /// right before the first part of the data.
    void resetStreamWithDictionary(const UInt8 * dictionary, size_t size);

    /// The upper bound of the number of bytes that `compressBlocks` writes for a part of the given size.
    static size_t compressBlocksBound(size_t in_size);

    /// The state is defined in the implementation.
    struct State;

private:
    void create(const CompressorOptions & options);

    State * state = nullptr;
    MemoryFunctions memory;
};

}
