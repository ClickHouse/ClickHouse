#include <Compression/CompressionCodecZSTD.h>
#include <Compression/ZstdIncrementalDecompressor.h>
#include <Compression/CompressionInfo.h>
#include <Compression/CompressionFactory.h>
#include <Compression/registerCompressionCodecs.h>
/// The bufferless decompression API is not in the stable ABI of zstd, which is linked statically from contrib.
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#include <Common/CacheLine.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/PerCPU.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/memory.h>
#include <base/unit.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTLiteral.h>
#include <IO/WriteHelpers.h>
#include <IO/ZstdContext.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

namespace CurrentMetrics
{
    extern const Metric Decompressing;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
    extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
    extern const int ILLEGAL_CODEC_PARAMETER;
}

uint8_t CompressionCodecZSTD::getMethodByte() const
{
    return static_cast<uint8_t>(CompressionMethodByte::ZSTD);
}

void CompressionCodecZSTD::updateHash(SipHash & hash) const
{
    /// The hash orders the streams in the checksums of a Compact part, which replicas of different versions compare,
    /// so it must not change: a negative level is still hashed as `UInt64`.
    makeDescription(Field(static_cast<UInt64>(level)))->updateTreeHash(hash, /*ignore_aliases=*/ true);
}

UInt32 CompressionCodecZSTD::getMaxCompressedDataSize(UInt32 uncompressed_size) const
{
    return static_cast<UInt32>(ZSTD_compressBound(uncompressed_size));
}


namespace
{

/// A new `ZSTD` context allocates about 650 KiB at level 3 and zeroes a large part of it. A context keeps no state that affects
/// the next block once it is reset, so the contexts are shared by all queries and tables through process-wide per-CPU pools.
/// When the pool of the current CPU is empty, an idle context is taken from the pool of another CPU before a new one is created:
/// threads roam over CPUs, and otherwise every CPU a thread happens to run on would keep its own resident context.
template <typename ContextPtr>
struct ContextPools
{
    struct Pool
    {
        std::mutex mutex;
        std::vector<std::unique_ptr<ContextPtr>> idle; /// STYLE_CHECK_ALLOW_STD_CONTAINERS: process-wide, not charged to a query
    };

    /// Returns a context to the pool of the CPU that took it, which is not necessarily the pool it was taken from.
    struct Deleter
    {
        Pool * pool = nullptr;

        void operator()(ContextPtr * context) const
        {
            std::lock_guard lock(pool->mutex);
            pool->idle.emplace_back(context);
            ++num_idle;
        }
    };

    using Holder = std::unique_ptr<ContextPtr, Deleter>;

    /// Number of idle contexts in all pools, so that no pool is locked when there are none.
    static inline std::atomic<size_t> num_idle = 0;
};

template <typename ContextPtr, typename Factory>
typename ContextPools<ContextPtr>::Holder getPooledContext(Factory && create)
{
    using Pools = ContextPools<ContextPtr>;
    static const size_t num_pools = PerCPU::getNumPossibleCPUs();
    static auto * pools = new typename Pools::Pool[num_pools];
    const size_t current = static_cast<size_t>(PerCPU::getCurrentCPU()) % num_pools;
    /// A context taken from another pool goes back to the pool of the current CPU, so it is searched for only once after
    /// a thread moves to another CPU. The counter may be stale, which costs at most one fruitless search or one new context.
    for (size_t i = 0; i < num_pools && Pools::num_idle.load(std::memory_order_relaxed) > 0; ++i)
    {
        auto & pool = pools[(current + i) % num_pools];
        std::lock_guard lock(pool.mutex);
        if (!pool.idle.empty())
        {
            ContextPtr * context = pool.idle.back().release();
            pool.idle.pop_back();
            --Pools::num_idle;
            return {context, {&pools[current]}};
        }
    }
    return {create(), {&pools[current]}};
}

/// Memory of a context as the memory tracker counts it: the holder, the context from `ZSTD_createCCtx` and the workspace
/// that `ZSTD_compress2` allocates, each rounded up by the allocator.
Int64 trackedSize([[maybe_unused]] ZSTD_CCtx * cctx)
{
#if USE_JEMALLOC
    static const size_t context_size = ZSTD_sizeof_CCtx(ZstdCCtxPtr(ZSTD_createCCtx()).get());
    static const Int64 fixed_size
        = ::Memory::getActualAllocationSize(sizeof(ZstdCCtxPtr)) + ::Memory::getActualAllocationSize(context_size);
    size_t workspace_size = ZSTD_sizeof_CCtx(cctx) - context_size;
    return fixed_size + (workspace_size ? ::Memory::getActualAllocationSize(workspace_size) : 0);
#else
    /// Without jemalloc, the allocations of `libzstd` are not tracked: only the holder from `new` is.
    return sizeof(ZstdCCtxPtr);
#endif
}

/// Charges the query for a pooled context while it uses it; the global tracker already counts the pool, so it takes the charge back.
void chargeQuery(Int64 bytes)
{
    std::ignore = bytes > 0 ? CurrentMemoryTracker::allocNoThrow(bytes) : CurrentMemoryTracker::free(-bytes);
    MemoryTrackerBlockerInThread blocker(VariableContext::Global);
    total_memory_tracker.adjustWithUntrackedMemory(-bytes);
}

/// Two slots per CPU, each holding an idle decompression context or null: idle memory is bounded and no thread waits for another.
struct alignas(CH_CACHE_LINE_SIZE) DecompressionContextSlots
{
    std::atomic<ZSTD_DCtx *> slots[2] = {nullptr, nullptr};
};

DecompressionContextSlots & decompressionContextSlots()
{
    static const size_t num_pools = PerCPU::getNumPossibleCPUs();
    static auto * pools = new DecompressionContextSlots[num_pools];
    return pools[static_cast<size_t>(PerCPU::getCurrentCPU()) % num_pools];
}

/// The caller blocks the query memory tracker (contexts are not charged to queries) and `MEMORY_LIMIT_EXCEEDED` of the global one.
ZSTD_DCtx * takeDecompressionContext(DecompressionContextSlots & pool)
{
    for (auto & slot : pool.slots)
    {
        if (ZSTD_DCtx * ctx = slot.exchange(nullptr, std::memory_order_acquire))
            return ctx;
    }

    ZSTD_DCtx * ctx = ZSTD_createDCtx();
    if (!ctx)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ZSTD-encoded data: failed to create decompression context");
    return ctx;
}

void returnDecompressionContext(DecompressionContextSlots & pool, ZSTD_DCtx * ctx)
{
    for (auto & slot : pool.slots)
    {
        ZSTD_DCtx * expected = nullptr;
        if (slot.compare_exchange_strong(expected, ctx, std::memory_order_release, std::memory_order_relaxed))
            return;
    }
    ZSTD_freeDCtx(ctx);
}

constexpr size_t max_frames_to_decompress_at_once = 64;

}

UInt32 CompressionCodecZSTD::doCompressData(const char * source, UInt32 source_size, char * dest) const
{
    static std::atomic<size_t> num_contexts = 0;
    /// Returning a context to its pool happens in a destructor, which must not throw `MEMORY_LIMIT_EXCEEDED`.
    LockMemoryExceptionInThread lock(VariableContext::Global);
    bool created = false;
    auto holder = getPooledContext<ZstdCCtxPtr>([&]
    {
        ZstdCCtxPtr ctx(ZSTD_createCCtx());
        if (!ctx)
            throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress with ZSTD codec: failed to create compression context");
        ++num_contexts;
        created = true;
        return new ZstdCCtxPtr(std::move(ctx));
    });
    ZSTD_CCtx * cctx = holder->get();
    /// A new context is charged to the query by its own allocations.
    if (!created)
        chargeQuery(trackedSize(cctx));
    /// The previous user may have set other parameters or failed mid-frame.
    ZSTD_CCtx_reset(cctx, ZSTD_reset_session_and_parameters);
    ZSTD_CCtx_setParameter(cctx, ZSTD_c_compressionLevel, level);
    if (enable_long_range)
    {
        ZSTD_CCtx_setParameter(cctx, ZSTD_c_enableLongDistanceMatching, 1);
        ZSTD_CCtx_setParameter(cctx, ZSTD_c_windowLog, window_log); // NB zero window_log means "use default" for libzstd
    }
    size_t compressed_size = ZSTD_compress2(cctx, dest, ZSTD_compressBound(source_size), source, source_size);
    /// Pool at most two contexts per usable core (threads may roam over more CPUs) and none with a large workspace.
    if (num_contexts > 2 * getNumberOfCPUCoresToUse() || ZSTD_sizeof_CCtx(cctx) > 2_MiB)
    {
        delete holder.release();
        --num_contexts;
    }
    else
        chargeQuery(-trackedSize(cctx));

    if (ZSTD_isError(compressed_size))
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress with ZSTD codec: {}", ZSTD_getErrorName(compressed_size));

    return static_cast<UInt32>(compressed_size);
}


UInt32 CompressionCodecZSTD::doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const
{
    ServerOwnedMemoryScope blocker;
    LockMemoryExceptionInThread lock(VariableContext::Global);
    auto & pool = decompressionContextSlots();
    ZSTD_DCtx * ctx = takeDecompressionContext(pool);
    size_t res = ZSTD_decompressDCtx(ctx, dest, uncompressed_size, source, source_size);
    returnDecompressionContext(pool, ctx);

    if (ZSTD_isError(res))
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ZSTD-encoded data: {}", std::string(ZSTD_getErrorName(res)));
    return static_cast<UInt32>(res);
}

struct ZstdIncrementalDecompressor::Impl
{
    ZSTD_DCtx * context = nullptr;
    const char * source = nullptr;
    size_t source_size = 0;
    size_t source_pos = 0;
    char * dest = nullptr;
    size_t dest_size = 0;
    size_t decompressed = 0;

    /// Block by block costs more per byte, so after a frame read to the end this many next frames are decompressed at once.
    size_t frames_to_decompress_at_once = 0;
    size_t next_frames_to_decompress_at_once = 1;
};

ZstdIncrementalDecompressor::ZstdIncrementalDecompressor() = default;

ZstdIncrementalDecompressor::~ZstdIncrementalDecompressor()
{
    reset();
}

bool ZstdIncrementalDecompressor::inProgress() const { return impl && impl->context; }
size_t ZstdIncrementalDecompressor::decompressedBytes() const { return impl ? impl->decompressed : 0; }
const char * ZstdIncrementalDecompressor::remainingSource() const { return impl->source + impl->source_pos; }
size_t ZstdIncrementalDecompressor::remainingSourceSize() const { return impl->source_size - impl->source_pos; }

void ZstdIncrementalDecompressor::relocateSource(const char * new_source)
{
    impl->source = new_source;
    impl->source_size -= impl->source_pos;
    impl->source_pos = 0;
}

void ZstdIncrementalDecompressor::reset()
{
    if (!inProgress())
        return;

    if (impl->decompressed && impl->decompressed < impl->dest_size)
        impl->next_frames_to_decompress_at_once = 1;

    ServerOwnedMemoryScope blocker;
    LockMemoryExceptionInThread lock(VariableContext::Global);
    returnDecompressionContext(decompressionContextSlots(), std::exchange(impl->context, nullptr));
}

bool ZstdIncrementalDecompressor::start(const char * source, size_t source_size, char * dest, size_t dest_size)
{
    reset();

    if (impl && impl->frames_to_decompress_at_once)
    {
        --impl->frames_to_decompress_at_once;
        return false;
    }

    /// Several frames, skippable frames and trailing data are left to the one-shot decompression.
    if (ZSTD_findFrameCompressedSize(source, source_size) != source_size)
        return false;

    if (ZSTD_getFrameContentSize(source, source_size) != dest_size)
        return false;

    if (!impl)
        impl = std::make_unique<Impl>();
    {
        ServerOwnedMemoryScope blocker;
        LockMemoryExceptionInThread lock(VariableContext::Global);
        impl->context = takeDecompressionContext(decompressionContextSlots());
    }

    impl->source = source;
    impl->source_size = source_size;
    impl->source_pos = 0;
    impl->dest = dest;
    impl->dest_size = dest_size;
    impl->decompressed = 0;

    ZSTD_DCtx * dctx = impl->context;
    bool ok = !ZSTD_isError(ZSTD_decompressBegin(dctx));
    while (ok && ZSTD_nextInputType(dctx) == ZSTDnit_frameHeader)
    {
        const size_t src_size = ZSTD_nextSrcSizeToDecompress(dctx);
        ok = src_size != 0 && src_size <= source_size - impl->source_pos
            && ZSTD_decompressContinue(dctx, dest, dest_size, source + impl->source_pos, src_size) == 0;
        impl->source_pos += src_size;
    }

    if (!ok || ZSTD_nextInputType(dctx) != ZSTDnit_blockHeader)
    {
        reset();
        return false;
    }
    return true;
}

size_t ZstdIncrementalDecompressor::decompressAtLeast(size_t min_bytes)
{
    if (!inProgress())
        return decompressedBytes();

    CurrentMetrics::Increment metric_increment(CurrentMetrics::Decompressing);

    ZSTD_DCtx * dctx = impl->context;
    const size_t decompressed_before = impl->decompressed;
    /// When the destination is full, the frame may still have stages without output (the content checksum).
    size_t src_size = 0;
    while (impl->decompressed < min_bytes || impl->decompressed == decompressed_before || impl->decompressed == impl->dest_size)
    {
        src_size = ZSTD_nextSrcSizeToDecompress(dctx);
        if (src_size == 0)
            break;
        if (src_size > impl->source_size - impl->source_pos)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ZSTD-encoded data: the frame is truncated");

        const size_t res = ZSTD_decompressContinue(
            dctx, impl->dest + impl->decompressed, impl->dest_size - impl->decompressed, impl->source + impl->source_pos, src_size);
        if (ZSTD_isError(res))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ZSTD-encoded data: {}", std::string(ZSTD_getErrorName(res)));

        impl->source_pos += src_size;
        impl->decompressed += res;
    }

    if (src_size == 0)
    {
        if (impl->decompressed != impl->dest_size)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress ZSTD-encoded data: the size after decompression ({}) is different than the expected size ({})",
                impl->decompressed, impl->dest_size);
        chassert(impl->source_pos == impl->source_size);
        impl->frames_to_decompress_at_once = impl->next_frames_to_decompress_at_once;
        impl->next_frames_to_decompress_at_once = std::min(2 * impl->next_frames_to_decompress_at_once, max_frames_to_decompress_at_once);
        reset();
    }

    return impl->decompressed;
}

CompressionCodecZSTD::CompressionCodecZSTD(int level_, int window_log_)
    : level(level_)
    , enable_long_range(true)
    , window_log(window_log_)
{
}

CompressionCodecZSTD::CompressionCodecZSTD(int level_)
    : level(level_)
    , enable_long_range(false)
    , window_log(0)
{
}

ASTPtr CompressionCodecZSTD::getCodecDescription() const
{
    /// The parser reads a negative number as `Int64` and the others as `UInt64`.
    return makeDescription(level < 0 ? Field(static_cast<Int64>(level)) : Field(static_cast<UInt64>(level)));
}

ASTPtr CompressionCodecZSTD::makeDescription(const Field & level_field) const
{
    ASTs arguments{make_intrusive<ASTLiteral>(level_field)};
    if (enable_long_range)
        arguments.push_back(make_intrusive<ASTLiteral>(static_cast<UInt64>(window_log)));
    return makeCodecDescription("ZSTD", arguments);
}

void registerCodecZSTD(CompressionCodecFactory & factory)
{
    UInt8 method_code = static_cast<UInt8>(CompressionMethodByte::ZSTD);
    factory.registerCompressionCodec("ZSTD", method_code, [&](const ASTPtr & arguments) -> CompressionCodecPtr {
        int level = CompressionCodecZSTD::ZSTD_DEFAULT_LEVEL;
        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() > 2)
                throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "ZSTD codec must have 1 or 2 parameters, given {}",
                    arguments->children.size());

            const auto children = arguments->children;
            const auto * literal = children[0]->as<ASTLiteral>();
            if (!literal || !isInt64OrUInt64orBoolFieldType(literal->value.getType()))
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "ZSTD codec argument must be integer");

            level = static_cast<int>(literal->value.safeGet<UInt64>());
            if (level > ZSTD_maxCLevel())
            {
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER,
                    "ZSTD codec can't have level more than {}, given {}",
                    ZSTD_maxCLevel(), level);
            }
            if (arguments->children.size() > 1)
            {
                const auto * window_literal = children[1]->as<ASTLiteral>();
                if (!window_literal || !isInt64OrUInt64orBoolFieldType(window_literal->value.getType()))
                    throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "ZSTD codec second argument must be integer");

                const int window_log = static_cast<int>(window_literal->value.safeGet<UInt64>());

                ZSTD_bounds window_log_bounds = ZSTD_cParam_getBounds(ZSTD_c_windowLog);
                if (ZSTD_isError(window_log_bounds.error))
                    throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "ZSTD windowLog parameter is not supported {}",
                        std::string(ZSTD_getErrorName(window_log_bounds.error)));
                // 0 means "use default" for libzstd
                if (window_log != 0 && (window_log > window_log_bounds.upperBound || window_log < window_log_bounds.lowerBound))
                    throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER,
                                    "ZSTD codec can't have window log more than {} and lower than {}, given {}",
                                    toString(window_log_bounds.upperBound),
                                    toString(window_log_bounds.lowerBound), toString(window_log));

                return std::make_shared<CompressionCodecZSTD>(level, window_log);
            }
        }
        return std::make_shared<CompressionCodecZSTD>(level);
    });
}

CompressionCodecPtr getCompressionCodecZSTD(int level)
{
    return std::make_shared<CompressionCodecZSTD>(level);
}

}
