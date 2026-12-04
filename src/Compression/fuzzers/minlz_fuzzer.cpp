#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Compression/MinLZ.h>
#include <Interpreters/Context.h>
#include <base/types.h>

#include <cstdlib>
#include <cstring>

/// A fuzzer of the MinLZ implementation (`MinLZ.h`), without the codec around it.
/// The buffers are of exactly the sizes that the functions are told, so that a sanitizer sees
/// every read and write outside of them.

using namespace DB;
ContextMutablePtr context;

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

    /// The first bytes are the size of the data that the block is said to contain, and the level.
    if (size < 4)
        return 0;

    const size_t said_size = (static_cast<size_t>(data[0]) | (static_cast<size_t>(data[1]) << 8) | (static_cast<size_t>(data[2]) << 16)) % (1 << 20);
    static constexpr int levels[] = {-1, 1, 2};
    const int level = levels[data[3] % 3];
    data += 4;
    size -= 4;

    /// The input as a block: the decoder restores the data or rejects the block.
    {
        const ExactBuffer block(reinterpret_cast<const UInt8 *>(data), size);
        const ExactBuffer output(said_size);
        (void)MinLZ::decompress(block.data, size, output.data, said_size);
    }

    /// The input as data: the decoder restores what the encoder wrote.
    {
        const ExactBuffer source(reinterpret_cast<const UInt8 *>(data), size);
        const ExactBuffer compressed(MinLZ::maxCompressedSize(size));
        const size_t compressed_size = MinLZ::compress(source.data, size, compressed.data, level);
        if (compressed_size > size + 2)
            abort();

        const ExactBuffer block(compressed.data, compressed_size);
        const ExactBuffer restored(size);
        if (!MinLZ::decompress(block.data, compressed_size, restored.data, size) || (size && 0 != memcmp(restored.data, source.data, size)))
            abort();
    }

    return 0;
}
