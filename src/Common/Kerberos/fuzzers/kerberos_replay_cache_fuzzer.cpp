#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

#include <algorithm>
#include <cstdlib>
#include <limits>

#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

/// Stores a tag in a replay cache file of the MIT `file2` format with arbitrary content, then checks that the stored
/// tag is found again. The input is the tag, the time, the reuse interval, whether the length is made a seed and whole
/// records, and pieces of the file at chosen offsets,
/// so that the probes of the later tables, which start beyond 16 KiB, are reached in a sparse file.

using namespace DB;
using namespace DB::Kerberos;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    static const int fd = []
    {
        int result = ::memfd_create("kerberos_replay_cache_fuzzer", MFD_CLOEXEC);
        if (result < 0)
            abort();
        return result;
    }();
    static const String path = "replay cache of the fuzzer";

    Fuzzing::Input input(std::string_view(reinterpret_cast<const char *>(data), size));
    const String tag = input.shortString();
    const UInt32 now = input.uint32();
    const UInt32 reuse_after = input.uint32();
    /// Most inputs get a length of a seed and whole records, the others test the refusal of damaged files.
    const bool align = 0 != (input.byte() & 7);

    if (0 != ::ftruncate(fd, 0))
        abort();
    for (size_t piece = 0; piece < 32 && !input.empty(); ++piece)
    {
        const off_t offset = input.uint32() & std::numeric_limits<Int32>::max();
        const String bytes = input.shortString();
        if (static_cast<ssize_t>(bytes.size()) != ::pwrite(fd, bytes.data(), bytes.size(), offset))
            abort();
    }

    struct stat status{};
    if (0 != ::fstat(fd, &status))
        abort();
    if (align && 0 != status.st_size)
    {
        const off_t aligned = std::max<off_t>(16, (status.st_size + 15) / 16 * 16);
        if (0 != ::ftruncate(fd, aligned))
            abort();
        status.st_size = aligned;
    }
    const off_t size_before = status.st_size;

    bool stored = false;
    Fuzzing::runCatchingExpected([&]
    {
        GSSReplayCache::store(fd, path, tag, now, reuse_after);
        stored = true;
    });
    if (!stored)
        return 0;

    /// A store never grows the file beyond the limit of the format.
    if (0 != ::fstat(fd, &status) || (status.st_size > size_before && status.st_size > std::numeric_limits<Int32>::max()))
        abort();

    /// A stored tag with a nonzero time is a replay from now on. Time zero marks an empty slot in the format.
    if (0 != now)
    {
        bool replay = false;
        try
        {
            GSSReplayCache::store(fd, path, tag, now, reuse_after);
        }
        catch (const DB::Exception & e)
        {
            replay = e.message().find("Request is a replay") != String::npos;
        }
        if (!replay)
            abort();
    }
    return 0;
}
