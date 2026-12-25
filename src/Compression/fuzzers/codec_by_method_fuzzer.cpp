#include <Compression/CompressionFactory.h>
#include <Compression/ICompressionCodec.h>
#include <IO/BufferWithOwnMemory.h>
#include <Interpreters/Context.h>
#include <base/clickhouseGetEnv.h>
#include <base/types.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>

#include <cstdlib>
#include <cstring>
#include <optional>

/// Decompresses the input with the codec that a method byte selects, the way a compressed block received from a client
/// is decoded: the codec is created by `CompressionCodecFactory::get(uint8_t)`, without arguments and without a data type,
/// and reads its parameters from the data.
///
/// The `CODEC_METHOD` environment variable (the `[env]` section `codec_method` of the options of an instance, e.g. `0x9f`)
/// fixes the method byte, so each codec has its own corpus. Without it, the first byte of the input is the method byte.
/// The next 2 bytes are the declared decompressed size (little endian), the rest is the compressed payload without the header.

using namespace DB;

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace
{

std::optional<uint8_t> fixed_method_byte;

}

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    static SharedContextHolder shared_context = Context::createShared();
    static ContextMutablePtr context = Context::createGlobal(shared_context.get());
    context->makeGlobalContext();

    MainThreadStatus::getInstance();

    if (const char * env = clickhouseGetEnv("CODEC_METHOD"))
    {
        char * end = nullptr;
        const UInt64 value = std::strtoull(env, &end, 0);
        /// A wrong value would fuzz another codec than the instance is named after, silently.
        if (end == env || *end != 0 || value > 0xff)
            abort();
        fixed_method_byte = static_cast<uint8_t>(value);
    }

    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    uint8_t method_byte = 0;
    if (fixed_method_byte)
    {
        method_byte = *fixed_method_byte;
    }
    else
    {
        if (size < 1)
            return 0;
        method_byte = data[0];
        ++data;
        --size;
    }

    if (size < 2)
        return 0;
    const UInt32 decompressed_size = static_cast<UInt32>(data[0]) | (static_cast<UInt32>(data[1]) << 8);
    /// `ICompressionCodec::decompress` rejects a zero decompressed size before it reaches the codec.
    if (decompressed_size == 0)
        return 0;
    data += 2;
    size -= 2;

    try
    {
        auto codec = CompressionCodecFactory::instance().get(method_byte);
        codec->setExternalDataFlag();

        /// Exactly the sizes plus the padding the codec asks for, as `CompressedReadBufferBase` allocates them, so that
        /// ASan sees every access beyond them.
        const UInt32 padding = codec->getAdditionalSizeAtTheEndOfBuffer();
        Memory<> source(size + padding);
        if (size)
            memcpy(source.data(), data, size);
        Memory<> dest(decompressed_size + padding);

        codec->doDecompressData(source.data(), static_cast<UInt32>(size), dest.data(), decompressed_size);
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: an exception is the expected result for invalid input.
    {
    }

    return 0;
}
