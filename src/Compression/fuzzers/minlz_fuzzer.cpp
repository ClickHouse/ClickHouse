#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Compression/MinLZ.h>
#include <Interpreters/Context.h>
#include <base/types.h>

#include <cstdlib>
#include <cstring>
#include <iterator>

/// A fuzzer of the MinLZ implementation (`MinLZ.h`), without the codec around it.
/// The buffers are of exactly the sizes that the functions are told, so that a sanitizer sees
/// every read and write outside of them.

using namespace DB;
static ContextMutablePtr context;

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    if (context)
        return true;

    static SharedContextHolder shared_context = Context::createShared();
    context = Context::createGlobal(shared_context.get());
    context->makeGlobalContext();

    MainThreadStatus::getInstance();

    return 0;
}

namespace
{

struct ExactBuffer
{
    UInt8 * data;

    explicit ExactBuffer(size_t size)
        : data(static_cast<UInt8 *>(malloc(size ? size : 1))) /// NOLINT(cppcoreguidelines-no-malloc)
    {
        if (!data)
            abort();
    }

    ExactBuffer(const UInt8 * from, size_t size)
        : ExactBuffer(size)
    {
        if (size)
            memcpy(data, from, size);
    }

    ~ExactBuffer() { free(data); } /// NOLINT(cppcoreguidelines-no-malloc)

    ExactBuffer(const ExactBuffer &) = delete;
    ExactBuffer & operator=(const ExactBuffer &) = delete;
};

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    /// The first bytes: the size of the data that the block is said to contain, the level, how many times the input
    /// is repeated to make the data, and what to change in the block.
    if (size < 8)
        return 0;

    const size_t said_size = (static_cast<size_t>(data[0]) | (static_cast<size_t>(data[1]) << 8) | (static_cast<size_t>(data[2]) << 16)) % (1 << 20);
    static constexpr int levels[] = {-1, 1, 2, 4, 5, 6, 7};
    const int level = levels[data[3] % std::size(levels)];
    const size_t repeats = 1 + data[4] % 16;
    const size_t damaged_position = static_cast<size_t>(data[5]) | (static_cast<size_t>(data[6]) << 8);
    const UInt8 damage = data[7];
    data += 8;
    size -= 8;

    /// One working memory for all the calls, as the codec has: no call depends on what an earlier one left in it.
    MinLZ::Scratch scratch;

    /// The input as a block: the decoder restores the data or rejects the block.
    {
        const ExactBuffer block(reinterpret_cast<const UInt8 *>(data), size);
        const ExactBuffer output(said_size);
        (void)MinLZ::decompress(block.data, size, output.data, said_size, scratch);

        /// The codec gives no working memory to the decoder of a block that is said not to need it.
        if (!MinLZ::needsScratchToDecompress(block.data, size))
        {
            MinLZ::Scratch unused;
            (void)MinLZ::decompress(block.data, size, output.data, said_size, unused);
            if (unused.allocatedBytes() != 0)
                abort();
        }
    }

    /// The input as data: the decoder restores what the encoder wrote. The input is repeated, because the blocks
    /// with entropy coding (the levels from 4) are written only for the data that they make smaller.
    {
        const size_t source_size = size * repeats;
        const ExactBuffer source(source_size);
        for (size_t i = 0; i < repeats; ++i)
            if (size)
                memcpy(source.data + i * size, data, size);

        const ExactBuffer compressed(MinLZ::maxCompressedSize(source_size));
        const size_t compressed_size = MinLZ::compress(source.data, source_size, compressed.data, level, scratch);
        if (compressed_size == 0 || compressed_size > source_size + 2)
            abort();

        /// The codec gives no working memory to the encoder of the data that is said not to need it.
        if (!MinLZ::needsScratchToCompress(source_size, level))
        {
            MinLZ::Scratch unused;
            const ExactBuffer again(MinLZ::maxCompressedSize(source_size));
            if (MinLZ::compress(source.data, source_size, again.data, level, unused) != compressed_size
                || 0 != memcmp(again.data, compressed.data, compressed_size)
                || unused.allocatedBytes() != 0)
                abort();
        }

        const ExactBuffer block(compressed.data, compressed_size);
        const ExactBuffer restored(source_size);
        if (!MinLZ::decompress(block.data, compressed_size, restored.data, source_size, scratch)
            || (source_size && 0 != memcmp(restored.data, source.data, source_size)))
            abort();

        /// A valid block with one byte changed, or cut short: the decoder restores some data or rejects the block.
        /// Most of the checks of the decoder are far from the reach of a random input.
        const size_t position = damaged_position % compressed_size;
        const size_t damaged_size = damage ? compressed_size : position;
        const ExactBuffer damaged(compressed.data, damaged_size);
        if (damage)
            damaged.data[position] ^= damage;
        (void)MinLZ::decompress(damaged.data, damaged_size, restored.data, source_size, scratch);
    }

    return 0;
}
