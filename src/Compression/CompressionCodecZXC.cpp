#include <Compression/CompressionCodecZXC.h>
#include <Compression/CodecContextPools.h>
#include <Compression/CompressionInfo.h>
#include <Compression/CompressionFactory.h>
#include <Compression/registerCompressionCodecs.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/memory.h>
#include <base/unit.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTLiteral.h>

#include <algorithm>
#include <bit>
#include <memory>
#include <new>

#include <zxc.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
    extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
    extern const int ILLEGAL_CODEC_PARAMETER;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// zxc contexts are carved in workspaces allocated here (static context API) instead of per call,
/// and idle ones are pooled process-wide, see `CodecContextPools`.

constexpr std::align_val_t workspace_alignment{64}; /// zxc requires a cache-line aligned workspace.

/// Largest zxc block size written; a larger input is split into several zxc blocks. A context thus never takes more memory
/// than with the one-shot API used before, which always took the default block size.
constexpr size_t max_block_size = ZXC_BLOCK_SIZE_DEFAULT;
static_assert(std::has_single_bit(max_block_size) && max_block_size >= ZXC_BLOCK_SIZE_MIN && max_block_size <= ZXC_BLOCK_SIZE_MAX);

/// No context with a larger workspace is pooled. This leaves out only levels 6 and 7 on large blocks.
constexpr size_t max_pooled_workspace = 2_MiB;

constexpr size_t num_pooled_block_sizes = std::countr_zero(max_block_size) - ZXC_BLOCK_SIZE_MIN_LOG2 + 1;

/// Smallest zxc block size holding the whole input, up to `max_block_size`. The decoder reads it from the frame header.
size_t blockSizeFor(UInt32 source_size)
{
    return std::clamp<size_t>(std::bit_ceil(static_cast<size_t>(source_size)), ZXC_BLOCK_SIZE_MIN, max_block_size);
}

bool isValidBlockSize(size_t block_size)
{
    return std::has_single_bit(block_size) && block_size >= ZXC_BLOCK_SIZE_MIN && block_size <= ZXC_BLOCK_SIZE_MAX;
}

/// Data written by other versions may use larger blocks; their contexts are not pooled.
bool isPooledBlockSize(size_t block_size)
{
    return isValidBlockSize(block_size) && block_size <= max_block_size;
}

size_t blockSizeIndex(size_t block_size)
{
    chassert(isPooledBlockSize(block_size));
    return static_cast<size_t>(std::countr_zero(block_size)) - ZXC_BLOCK_SIZE_MIN_LOG2;
}

/// zxc returns 0 for parameters it does not support.
size_t checkWorkspaceSize(size_t size, size_t block_size)
{
    if (size == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported parameters for a ZXC context with blocks of {} bytes", block_size);
    return size;
}

class Workspace
{
public:
    explicit Workspace(size_t size_) : size(size_), data(::operator new(size_, workspace_alignment)) {}
    ~Workspace()
    {
#if defined(__cpp_sized_deallocation)
        ::operator delete(data, size, workspace_alignment);
#else
        /// Windows has no sized `operator delete`, see `AllocationInterceptors.cpp`.
        ::operator delete(data, workspace_alignment);
#endif
    }

    Workspace(const Workspace &) = delete;
    Workspace & operator=(const Workspace &) = delete;

    [[nodiscard]] void * get() const { return data; }
    [[nodiscard]] size_t bytes() const { return size; }

    [[nodiscard]] Int64 trackedSize() const { return ::Memory::getActualAllocationSize(size, workspace_alignment); }

private:
    const size_t size;
    void * const data;
};

struct CompressionContext
{
    /// From `ZXC_LEVEL_DENSITY`, a level needs the optimal-parser scratch that lower levels do not carve,
    /// so the two tiers are pooled apart. Levels within a tier share the same workspace.
    static constexpr size_t num_pool_indices = num_pooled_block_sizes * 2;
    static constexpr size_t max_pooled_size = max_pooled_workspace;
    static size_t poolIndexFor(size_t block_size, int level) { return blockSizeIndex(block_size) * 2 + (level >= ZXC_LEVEL_DENSITY); }

    CompressionContext(size_t block_size_, int level_)
        : block_size(block_size_)
        , carved_level(level_)
        , current_level(level_)
        , workspace(checkWorkspaceSize(zxc_static_cctx_workspace_size(block_size_, level_), block_size_))
        , cctx(zxc_init_static_cctx(workspace.get(), workspace.bytes(), block_size_, level_))
    {
        if (!cctx)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Cannot create a ZXC compression context for blocks of {} bytes at level {}", block_size, carved_level);
    }

    [[nodiscard]] size_t poolIndex() const { return poolIndexFor(block_size, carved_level); }
    [[nodiscard]] bool canBePooled() const { return isPooledBlockSize(block_size) && workspace.bytes() <= max_pooled_size; }
    [[nodiscard]] Int64 trackedSize() const { return ::Memory::getActualAllocationSize(sizeof(*this)) + workspace.trackedSize(); }

    const size_t block_size;
    const int carved_level;
    int current_level;
    Workspace workspace;
    /// Points inside `workspace`.
    zxc_cctx * const cctx;
    /// Next idle context in the same pool.
    CompressionContext * next = nullptr;
};

struct DecompressionContext
{
    static constexpr size_t num_pool_indices = num_pooled_block_sizes;
    static constexpr size_t max_pooled_size = max_pooled_workspace;
    static size_t poolIndexFor(size_t block_size) { return blockSizeIndex(block_size); }

    explicit DecompressionContext(size_t block_size_)
        : block_size(block_size_)
        , workspace(checkWorkspaceSize(zxc_static_dctx_workspace_size(block_size_), block_size_))
        , dctx(zxc_init_static_dctx(workspace.get(), workspace.bytes(), block_size_))
    {
        if (!dctx)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create a ZXC decompression context for blocks of {} bytes", block_size);
    }

    [[nodiscard]] size_t poolIndex() const { return poolIndexFor(block_size); }
    [[nodiscard]] bool canBePooled() const { return isPooledBlockSize(block_size) && workspace.bytes() <= max_pooled_size; }
    [[nodiscard]] Int64 trackedSize() const { return ::Memory::getActualAllocationSize(sizeof(*this)) + workspace.trackedSize(); }

    const size_t block_size;
    Workspace workspace;
    /// Points inside `workspace`.
    zxc_dctx * const dctx;
    /// Next idle context in the same pool.
    DecompressionContext * next = nullptr;
};

}

uint8_t CompressionCodecZXC::getMethodByte() const
{
    return static_cast<uint8_t>(CompressionMethodByte::ZXC);
}

void CompressionCodecZXC::updateHash(SipHash & hash) const
{
    getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true);
}

UInt32 CompressionCodecZXC::getMaxCompressedDataSize(UInt32 uncompressed_size) const
{
    /// The bound assumes the smallest block size, so it holds for any block size chosen below.
    return static_cast<UInt32>(zxc_compress_bound(uncompressed_size));
}

UInt32 CompressionCodecZXC::getAdditionalSizeAtTheEndOfBuffer() const
{
    /// zxc decodes straight into `dest` only with `ZXC_DECOMPRESS_TAIL_PAD` bytes of room past the data for its wild copies,
    /// otherwise through its scratch buffer and a copy. This also covers its 32-byte over-reads past the compressed input.
    return static_cast<UInt32>(zxc_decompress_block_bound(0));
}

UInt32 CompressionCodecZXC::doCompressData(const char * source, UInt32 source_size, char * dest) const
{
    using Pools = CodecContextPools<CompressionContext>;
    /// Returning a context to its pool must not throw `MEMORY_LIMIT_EXCEEDED`.
    LockMemoryExceptionInThread lock(VariableContext::Global);

    const size_t block_size = blockSizeFor(source_size);
    auto context = Pools::take(CompressionContext::poolIndexFor(block_size, level));
    if (context)
        chargeQueryForPooledContext(context->trackedSize());
    else
        context = std::make_unique<CompressionContext>(block_size, level);

    /// No zxc checksum: ClickHouse checksums compressed blocks itself.
    int64_t compressed_size = ZXC_OK;
    if (context->current_level != level)
    {
        compressed_size = zxc_cctx_set_param(context->cctx, ZXC_C_LEVEL, level);
        if (compressed_size == ZXC_OK)
            context->current_level = level;
    }
    if (compressed_size == ZXC_OK)
        compressed_size = zxc_compress_cctx(context->cctx, source, source_size, dest, zxc_compress_bound(source_size));

    /// Release the context before throwing. A pooled context is no longer charged to the query.
    const Int64 context_size = context->trackedSize();
    if (Pools::tryPut(context))
        chargeQueryForPooledContext(-context_size);
    else
        context.reset();

    if (compressed_size < 0)
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress with ZXC codec at level {}: {}",
            level, zxc_error_name(static_cast<int>(compressed_size)));

    return static_cast<UInt32>(compressed_size);
}

UInt32 CompressionCodecZXC::doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const
{
    using Pools = CodecContextPools<DecompressionContext>;
    LockMemoryExceptionInThread lock(VariableContext::Global);

    /// A static context accepts only its own block size.
    zxc_frame_info_t info{};
    if (int rc = zxc_get_frame_info(source, source_size, &info, sizeof(info)); rc != ZXC_OK)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ZXC-encoded data: {}", zxc_error_name(rc));
    if (!isValidBlockSize(info.block_size))
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ZXC-encoded data: invalid block size {}", info.block_size);

    std::unique_ptr<DecompressionContext> context;
    if (isPooledBlockSize(info.block_size))
        context = Pools::take(DecompressionContext::poolIndexFor(info.block_size));
    if (!context)
    {
        /// Decompression contexts are server-owned for their whole life.
        ServerOwnedMemoryScope server_owned;
        context = std::make_unique<DecompressionContext>(info.block_size);
    }

    /// Callers reserve `getAdditionalSizeAtTheEndOfBuffer` bytes past `dest`.
    const int64_t decompressed_size = zxc_decompress_dctx(context->dctx, source, source_size, dest,
        static_cast<size_t>(uncompressed_size) + getAdditionalSizeAtTheEndOfBuffer());

    if (!Pools::tryPut(context))
    {
        ServerOwnedMemoryScope server_owned;
        context.reset();
    }

    if (decompressed_size < 0)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ZXC-encoded data: {}",
            zxc_error_name(static_cast<int>(decompressed_size)));
    if (static_cast<UInt32>(decompressed_size) != uncompressed_size)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS,
            "Cannot decompress ZXC-encoded data: decompressed size {} does not match the expected size {}",
            decompressed_size, uncompressed_size);

    return static_cast<UInt32>(decompressed_size);
}

CompressionCodecZXC::CompressionCodecZXC(int level_)
    : level(level_)
{
}

ASTPtr CompressionCodecZXC::getCodecDescription() const
{
    return makeCodecDescription("ZXC", {make_intrusive<ASTLiteral>(static_cast<UInt64>(level))});
}

void registerCodecZXC(CompressionCodecFactory & factory)
{
    UInt8 method_code = static_cast<UInt8>(CompressionMethodByte::ZXC);
    factory.registerCompressionCodec("ZXC", method_code, [&](const ASTPtr & arguments) -> CompressionCodecPtr
    {
        int level = CompressionCodecZXC::ZXC_DEFAULT_LEVEL;
        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() != 1)
                throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "ZXC codec must have 1 parameter, given {}",
                    arguments->children.size());

            const auto * literal = arguments->children[0]->as<ASTLiteral>();
            if (!literal || !isInt64OrUInt64orBoolFieldType(literal->value.getType()))
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "ZXC codec argument must be integer");

            const UInt64 level_value = literal->value.safeGet<UInt64>();
            if (level_value < static_cast<UInt64>(zxc_min_level()) || level_value > static_cast<UInt64>(zxc_max_level()))
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER,
                    "ZXC codec level must be between {} and {}, given {}",
                    zxc_min_level(), zxc_max_level(), fieldToString(literal->value));
            level = static_cast<int>(level_value);
        }
        return std::make_shared<CompressionCodecZXC>(level);
    });
}

}
