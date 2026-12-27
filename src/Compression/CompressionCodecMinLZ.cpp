#include <Compression/CodecContextPools.h>
#include <Compression/CompressionFactory.h>
#include <Compression/CompressionInfo.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/MinLZ.h>
#include <Compression/registerCompressionCodecs.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>
#include <Common/memory.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>
#include <base/defines.h>
#include <base/unaligned.h>
#include <base/unit.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
    extern const int ILLEGAL_CODEC_PARAMETER;
    extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
}

namespace
{

/// The working memory of the encoders and of the decoder (`MinLZ::Scratch`) is not allocated for every block: idle
/// pieces of it are pooled process-wide, see `CodecContextPools`. An encoder of a block of a megabyte needs megabytes
/// (hash tables, streams, a second block to compare), and the decoder of a block with entropy coding needs more than
/// the size of the data. Allocating that for every block costs little where the allocator hands the same pages back,
/// but where it returns freed pages to the OS at once (`dirty_decay_ms` is zero on a machine with little memory)
/// every block takes all its pages from the OS again.
///
/// A context grows to what the largest block that it was used for needed. Before it goes back to a pool, its largest
/// parts are freed until it has at most `max_pooled_size` bytes. That is enough for the blocks of up to a megabyte,
/// which is the most that `MergeTree` writes by default, at every level but 7 (the encoder needs 4.4 MiB at the level 6,
/// and the decoder 1.25 MiB); the level 7 has tables of more than 10 MiB, which are not kept.
///
/// No context is taken for what needs no working memory: the blocks without entropy coding (all the blocks of
/// the levels below 4) are decompressed without it, and so is small data compressed at the levels -1 and 1.
///
/// A compression context is used again by the same level only. The levels need very different amounts of memory
/// (128 KiB at the level 1 and 4.4 MiB at the level 6 for a block of a megabyte), and a query is charged for the
/// context that it takes, so it is charged for what its own level needs and not for what another level left.
enum class Direction : UInt8
{
    Compression,
    Decompression,
};

template <Direction direction, size_t max_size, size_t num_indices>
struct Context
{
    static constexpr size_t num_pool_indices = num_indices;
    static constexpr size_t max_pooled_size = max_size;

    explicit Context(size_t pool_index_)
        : pool_index(pool_index_)
    {
    }

    [[nodiscard]] size_t poolIndex() const { return pool_index; }
    [[nodiscard]] bool canBePooled() const { return scratch.allocatedBytes() <= max_pooled_size; }
    [[nodiscard]] Int64 trackedSize() const { return static_cast<Int64>(own_bytes + scratch.allocatedBytes()); }

    const size_t pool_index;
    /// The memory of the object itself.
    const size_t own_bytes = ::Memory::getActualAllocationSize(sizeof(Context));
    MinLZ::Scratch scratch;
    /// Next idle context in the same pool.
    Context * next = nullptr;
};

/// One pool index for every level, the levels that do not exist included.
using CompressionContext = Context<Direction::Compression, 5_MiB, MinLZ::MAX_LEVEL - MinLZ::MIN_LEVEL + 1>;
using DecompressionContext = Context<Direction::Decompression, 2_MiB, 1>;

/// A context for the time of compressing data: from a pool, or a new one. It goes back to a pool afterwards.
/// A pooled context is charged to the query while the query uses it; a new one is charged by its own allocations,
/// as is what a context grows by. The memory limits apply the same way in both cases: the working memory is from
/// `Allocator`, and the charge for a context from a pool is checked as an allocation of its size is. So an encoder
/// that needs more memory than the query may have throws `MEMORY_LIMIT_EXCEEDED`, whatever is in the pools.
/// Taking a context from a pool and returning it allocate nothing.
class CompressionContextHolder
{
public:
    explicit CompressionContextHolder(int level)
        : context(Pools::take(poolIndexFor(level)))
    {
        if (!context)
        {
            context = std::make_unique<CompressionContext>(poolIndexFor(level));
            return;
        }

        try
        {
            chargeQueryForTakenContextWithLimits(context->trackedSize());
        }
        catch (...)
        {
            /// The query has no memory for the context and is not charged for it: the context goes back
            /// as it was taken, or is freed as the memory of the server that it is.
            if (!Pools::tryPut(context))
            {
                ServerOwnedMemoryScope server_owned;
                context.reset();
            }
            throw;
        }
    }

    ~CompressionContextHolder()
    {
        context->scratch.shrinkTo(CompressionContext::max_pooled_size);
        const Int64 context_size = context->trackedSize();
        if (Pools::tryPut(context))
            chargeQueryForPooledContext(-context_size);
    }

    CompressionContextHolder(const CompressionContextHolder &) = delete;
    CompressionContextHolder & operator=(const CompressionContextHolder &) = delete;

    [[nodiscard]] MinLZ::Scratch & scratch() { return context->scratch; }

private:
    using Pools = CodecContextPools<CompressionContext>;

    static size_t poolIndexFor(int level) { return static_cast<size_t>(level - MinLZ::MIN_LEVEL); }

    std::unique_ptr<CompressionContext> context;
};

/// A context for the time of decompressing data: from a pool, or a new one, taken when the first block needs it.
/// It goes back to a pool afterwards. Decompression contexts are server-owned for their whole life: what allocates
/// and frees their memory does it in `ServerOwnedMemoryScope`, also when a context grows.
class DecompressionContextHolder
{
public:
    DecompressionContextHolder() = default;

    ~DecompressionContextHolder()
    {
        if (!context)
            return;

        ServerOwnedMemoryScope server_owned;
        context->scratch.shrinkTo(DecompressionContext::max_pooled_size);
        if (!Pools::tryPut(context))
            context.reset();
    }

    DecompressionContextHolder(const DecompressionContextHolder &) = delete;
    DecompressionContextHolder & operator=(const DecompressionContextHolder &) = delete;

    /// It reads only the block and writes only the data, whatever the block contains.
    [[nodiscard]] bool decompress(const UInt8 * block, size_t block_size, UInt8 * data, size_t data_size)
    {
        if (!MinLZ::needsScratchToDecompress(block, block_size))
        {
            const bool res = MinLZ::decompress(block, block_size, data, data_size, no_scratch);
            chassert(no_scratch.allocatedBytes() == 0);
            return res;
        }

        /// What is allocated in `ServerOwnedMemoryScope` has to be freed in it, and a `MEMORY_LIMIT_EXCEEDED`
        /// exception thrown in the scope would be freed out of it.
        LockMemoryExceptionInThread lock(VariableContext::Global);
        ServerOwnedMemoryScope server_owned;
        if (!context)
        {
            context = Pools::take(0);
            if (!context)
                context = std::make_unique<DecompressionContext>(0);
        }
        return MinLZ::decompress(block, block_size, data, data_size, context->scratch);
    }

private:
    using Pools = CodecContextPools<DecompressionContext>;

    std::unique_ptr<DecompressionContext> context;
    /// For the blocks that need no working memory: it stays empty.
    MinLZ::Scratch no_scratch;
};

/// MinLZ (https://github.com/minio/minlz) is an LZ codec of the same class as `LZ4`: a byte-aligned format that is
/// fast to compress and to decompress. The implementation is in `MinLZ.h`.
///
/// The levels are the levels of the MinLZ libraries. -1 (the fastest), 1 and 2 write classic blocks, which are
/// byte-aligned like the blocks of `LZ4`. 4, 5, 6 and 7 write blocks with entropy coding ("SIMD blocks" in the
/// specification): the operations and the literals are in separate streams coded with Huffman codes, which makes
/// the data 27 to 38% smaller than the classic blocks of the same search for matches, and the streams are laid out
/// so that the decoder works with vector instructions.
/// Level 3 (the slowest search with classic blocks) is not implemented: level 4 is both smaller and many times faster.
///
/// There are two exceptions, where a classic block is smaller. Data that is mostly long runs of the same values,
/// which is common in columns: a classic block describes a run in a few bytes, and it is decoded several times faster.
/// And small data, a few kilobytes or less: the tables of the Huffman codes and the sizes of the streams take more
/// than the codes save, and the MinLZ libraries store such data as is when a block with entropy coding does not make
/// it at least 64 bytes smaller. So when a level from 4 to 7 gets a block that is small, for the data or in bytes,
/// it compresses the data once more, as a classic block, and writes the smaller block of the two
/// (see `isWorthTryingClassic`). A block tells its type, so the reader does not depend on the level.
///
/// A MinLZ block holds at most 8 MiB, so the data is split into chunks of 8 MiB (the last one is shorter), and every
/// chunk is one block. Every block except the last one is preceded by its size, a little-endian `UInt32`.
/// The compressed data of at most 8 MiB is therefore exactly one MinLZ block, as other MinLZ decoders read it.
///
/// The blocks have no checksums of their own: the frame of the compressed data has one.
class CompressionCodecMinLZ final : public ICompressionCodec
{
public:
    static constexpr Int64 DEFAULT_LEVEL = 1;

    static bool isValidLevel(Int64 level) { return level >= MinLZ::MIN_LEVEL && level <= MinLZ::MAX_LEVEL && MinLZ::isValidLevel(static_cast<int>(level)); }

    explicit CompressionCodecMinLZ(Int64 level_)
        : level(static_cast<int>(level_))
    {
    }

    [[nodiscard]] uint8_t getMethodByte() const override { return static_cast<uint8_t>(CompressionMethodByte::MinLZ); }

    [[nodiscard]] ASTPtr getCodecDescription() const override
    {
        return makeCodecDescription("MinLZ", {CompressionCodecFactory::makeLevelLiteral(level)});
    }

    void updateHash(SipHash & hash) const override { getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true); }

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override
    {
        const UInt64 full_chunks = uncompressed_size / MAX_CHUNK_SIZE;
        const UInt64 rest = uncompressed_size % MAX_CHUNK_SIZE;
        /// Data of zero bytes is one empty block.
        const UInt64 chunks = full_chunks + (rest != 0 || full_chunks == 0);

        const UInt64 bound = full_chunks * MinLZ::maxCompressedSize(MAX_CHUNK_SIZE)
            + (chunks != full_chunks ? MinLZ::maxCompressedSize(rest) : 0) + (chunks - 1) * sizeof(UInt32);

        if (bound > std::numeric_limits<UInt32>::max() - getHeaderSize())
            throw Exception(
                ErrorCodes::CANNOT_COMPRESS,
                "Cannot compress with MinLZ codec, block of {} bytes is too large: worst-case compressed size {} does not fit into 32 bits",
                uncompressed_size,
                bound);
        return static_cast<UInt32>(bound);
    }

protected:
    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override
    {
        const char * const source_end = source + source_size;
        const char * chunk = source;
        char * out = dest;

        /// A context is taken only if the working memory is needed: for the encoder (the first chunk is the largest
        /// one), or for the second block of a level that has a classic alternative.
        std::optional<CompressionContextHolder> context;
        MinLZ::Scratch no_scratch;
        const bool needs_scratch = classicAlternative(level) != 0
            || MinLZ::needsScratchToCompress(std::min<size_t>(source_size, MAX_CHUNK_SIZE), level);
        MinLZ::Scratch & scratch = needs_scratch ? context.emplace(level).scratch() : no_scratch;

        do
        {
            const size_t chunk_size = std::min<size_t>(source_end - chunk, MAX_CHUNK_SIZE);
            const bool is_last = chunk + chunk_size == source_end;
            char * block = is_last ? out : out + sizeof(UInt32);

            /// The block is written in place: the buffer has `MinLZ::maxCompressedSize` bytes for every chunk.
            size_t block_size = MinLZ::compress(
                reinterpret_cast<const UInt8 *>(chunk), chunk_size, reinterpret_cast<UInt8 *>(block), level, scratch);

            if (const int classic_level = classicAlternative(level); classic_level && isWorthTryingClassic(block_size, chunk_size))
            {
                UInt8 * const classic = scratch.get(MinLZ::Scratch::CALLER, MinLZ::maxCompressedSize(chunk_size));
                const size_t classic_size
                    = MinLZ::compress(reinterpret_cast<const UInt8 *>(chunk), chunk_size, classic, classic_level, scratch);
                if (classic_size < block_size)
                {
                    memcpy(block, classic, classic_size);
                    block_size = classic_size;
                }
            }

            if (!is_last)
                unalignedStoreLittleEndian<UInt32>(out, static_cast<UInt32>(block_size));

            chunk += chunk_size;
            out = block + block_size;
        } while (chunk != source_end);

        chassert(no_scratch.allocatedBytes() == 0);
        return static_cast<UInt32>(out - dest);
    }

    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const override
    {
        const char * const source_end = source + source_size;
        const char * const dest_end = dest + uncompressed_size;
        const char * block = source;
        char * chunk = dest;

        DecompressionContextHolder context;

        do
        {
            const size_t chunk_size = std::min<size_t>(dest_end - chunk, MAX_CHUNK_SIZE);
            const bool is_last = chunk + chunk_size == dest_end;

            /// The last block takes the rest of the data.
            size_t block_size = source_end - block;
            if (!is_last)
            {
                if (block_size < sizeof(UInt32))
                    throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress MinLZ-encoded data: the size of a block is cut off");

                const size_t rest_size = block_size - sizeof(UInt32);
                block_size = unalignedLoadLittleEndian<UInt32>(block);
                block += sizeof(UInt32);

                if (block_size > rest_size)
                    throw Exception(
                        ErrorCodes::CANNOT_DECOMPRESS,
                        "Cannot decompress MinLZ-encoded data: a block of {} bytes, where only {} bytes are left",
                        block_size,
                        rest_size);
            }

            /// It reads only the block and writes only the chunk, whatever the block contains.
            if (!context.decompress(reinterpret_cast<const UInt8 *>(block), block_size, reinterpret_cast<UInt8 *>(chunk), chunk_size))
                throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress MinLZ-encoded data");

            block += block_size;
            chunk += chunk_size;
        } while (chunk != dest_end);

        return uncompressed_size;
    }

    [[nodiscard]] bool isCompression() const override { return true; }
    [[nodiscard]] bool isGenericCompression() const override { return true; }

    [[nodiscard]] String getDescription() const override
    {
        return "LZ codec (MinLZ): very fast compression, fast decompression. Levels -1, 1 and 2 are of the same class as LZ4; "
               "levels 4 to 7 add Huffman coding, in blocks that are decoded with SIMD.";
    }

private:
    /// The size of the data of one MinLZ block. This is a part of the format of the codec.
    static constexpr size_t MAX_CHUNK_SIZE = 8 << 20;
    static_assert(MAX_CHUNK_SIZE <= MinLZ::MAX_BLOCK_SIZE);

    /// Whether to compress the data once more, as a classic block, after a level with SIMD blocks made a block
    /// of `block_size` bytes out of `data_size` bytes (also when it stored the data as is). The smaller block is kept.
    ///
    /// The numbers are from the columns of five tables (web analytics, reviews, weather, JSON events, flights).
    /// - A block that is at least 16 times smaller than the data: with MergeTree's blocks it is a third of the bytes,
    ///   which are compressed at gigabytes per second, so the second pass adds 1 to 5% to the time. The classic block
    ///   is the smaller one, 3 to 10 times, for nearly all the blocks that are 64 times smaller than the data,
    ///   and for a half of the blocks from 32 to 64 times. Below 16 times it would change the size by less than 0.1%.
    /// - A block of less than 2 KB: it is all the data of up to 2 KB and the data of up to 32 KB that compresses well.
    ///   The classic blocks make pieces of 128 bytes 18 to 20% smaller in total, pieces of 512 bytes 7 to 9% smaller,
    ///   and pieces of 2 KB 3 to 6% smaller.
    static constexpr bool isWorthTryingClassic(size_t block_size, size_t data_size)
    {
        constexpr size_t SMALL_BLOCK_SIZE = 2048;
        constexpr size_t HIGH_RATIO = 16;
        return block_size < SMALL_BLOCK_SIZE || block_size * HIGH_RATIO <= data_size;
    }

    /// The level with classic blocks to try after `level`: the one with the same search for matches, and for
    /// the level 7 the closest one. Zero if `level` writes classic blocks itself.
    static constexpr int classicAlternative(int level)
    {
        switch (level)
        {
            case 4:
                return -1;
            case 5:
                return 1;
            case 6:
            case 7:
                return 2;
            default:
                return 0;
        }
    }

    const int level;
};

}

void registerCodecMinLZ(CompressionCodecFactory & factory)
{
    const UInt8 method_code = static_cast<UInt8>(CompressionMethodByte::MinLZ);
    factory.registerCompressionCodec("MinLZ", method_code, [&](const ASTPtr & arguments) -> CompressionCodecPtr
    {
        Int64 level = CompressionCodecMinLZ::DEFAULT_LEVEL;
        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() != 1)
                throw Exception(
                    ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "MinLZ codec must have 1 parameter, given {}", arguments->children.size());

            /// The parser reads a negative number as `Int64` and the others as `UInt64`.
            const auto * literal = arguments->children[0]->as<ASTLiteral>();
            const bool is_negative = literal && literal->value.getType() == Field::Types::Int64;
            if (!is_negative && !(literal && literal->value.getType() == Field::Types::UInt64))
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "MinLZ codec argument must be an integer");

            /// The largest positive level also keeps the conversion to `Int64` in range.
            if (is_negative)
                level = literal->value.safeGet<Int64>();
            else
                level = static_cast<Int64>(std::min<UInt64>(literal->value.safeGet<UInt64>(), MinLZ::MAX_LEVEL + 1));

            if (!CompressionCodecMinLZ::isValidLevel(level))
                throw Exception(
                    ErrorCodes::ILLEGAL_CODEC_PARAMETER,
                    "MinLZ codec level must be -1, 1, 2 or from 4 to 7, given {}",
                    applyVisitor(FieldVisitorToString(), literal->value));
        }

        return std::make_shared<CompressionCodecMinLZ>(level);
    });
}

}
