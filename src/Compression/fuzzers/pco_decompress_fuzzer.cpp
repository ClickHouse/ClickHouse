#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Compression/Pco.h>
#include <Interpreters/Context.h>
#include <base/types.h>

#include <cstdlib>
#include <cstring>

/// A fuzzer of the decoder of the pco format (`Pco.h`), without the codec around it.
/// The buffers are of exactly the sizes that the decoder is told, so that a sanitizer sees
/// every read and write outside of them.
/// The decoder rejects a stream with the `CANNOT_DECOMPRESS` exception and with nothing else:
/// the memory that it allocates is far below the limit that is set here, so any other exception is a finding.
/// Only a `LOGICAL_ERROR` does not stop the fuzzer: it is reported where it is thrown (`LogicalErrorReporter.h`).

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int CANNOT_DECOMPRESS;
    extern const int LOGICAL_ERROR;
}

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
    char * data;

    explicit ExactBuffer(size_t size)
        : data(static_cast<char *>(malloc(size ? size : 1))) /// NOLINT(cppcoreguidelines-no-malloc)
    {
        if (!data)
            abort();
    }

    ExactBuffer(const uint8_t * from, size_t size)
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

    /// The first bytes: the count of the numbers that the stream is said to hold, and the type that they are said to be of.
    if (size < 4)
        return 0;

    const size_t said_count = (static_cast<size_t>(data[0]) | (static_cast<size_t>(data[1]) << 8) | (static_cast<size_t>(data[2]) << 16)) % (1 << 18);
    const UInt8 said_type = data[3] % 12;
    data += 4;
    size -= 4;

    const ExactBuffer stream(data, size);

    /// The decoder restores the numbers or rejects the stream. A stream holds the numbers of one size,
    /// so at most one of the calls gets further than the header.
    for (size_t value_size : {1, 2, 4, 8})
    {
        const ExactBuffer output(said_count * value_size);
        for (UInt8 expected_type : {UInt8(0), said_type})
        {
            try
            {
                Pco::decompress(stream.data, size, output.data, said_count, value_size, expected_type);
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::CANNOT_DECOMPRESS && e.code() != ErrorCodes::LOGICAL_ERROR)
                    throw;
            }
        }
    }

    return 0;
}
