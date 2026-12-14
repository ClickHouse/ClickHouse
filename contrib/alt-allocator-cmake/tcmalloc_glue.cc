/// What an application has to do for tcmalloc, and its tunables as environment variables (for benchmarks without rebuilds).
///
/// tcmalloc does not start threads by itself: the application is expected to run `ProcessBackgroundActions` in a
/// dedicated thread. Without it, memory is not released to the OS in the background, and the per-CPU caches are
/// neither resized according to the demand nor reclaimed from idle CPUs.

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string>

#include "absl/time/time.h"
#include "tcmalloc/malloc_extension.h"

namespace
{

void * backgroundThread(void *)
{
    tcmalloc::MallocExtension::ProcessBackgroundActions();
    return nullptr;
}

void printStats()
{
    std::string stats = tcmalloc::MallocExtension::GetStats();
    fwrite(stats.data(), 1, stats.size(), stderr);
}

bool env(const char * name, long long & value)
{
    const char * str = getenv(name); // NOLINT(concurrency-mt-unsafe)
    if (!str || !*str)
        return false;
    value = atoll(str);
    return true;
}

__attribute__((constructor)) void tcmallocGlueInit()
{
    using tcmalloc::MallocExtension;
    long long value = 0;

    if (env("TCM_MAX_PER_CPU_CACHE_SIZE", value))
        MallocExtension::SetMaxPerCpuCacheSize(static_cast<int32_t>(value));
    if (env("TCM_MAX_TOTAL_THREAD_CACHE_BYTES", value))
        MallocExtension::SetMaxTotalThreadCacheBytes(value);
    if (env("TCM_PROFILE_SAMPLING_INTERVAL", value))
        MallocExtension::SetProfileSamplingInterval(value);
    if (env("TCM_GUARDED_SAMPLING_INTERVAL", value))
        MallocExtension::SetGuardedSamplingInterval(value);
    if (env("TCM_BACKGROUND_RELEASE_RATE", value))
        MallocExtension::SetBackgroundReleaseRate(static_cast<MallocExtension::BytesPerSecond>(value));
    if (env("TCM_SKIP_SUBRELEASE_SHORT_INTERVAL_MS", value))
        MallocExtension::SetSkipSubreleaseShortInterval(absl::Milliseconds(value));
    if (env("TCM_SKIP_SUBRELEASE_LONG_INTERVAL_MS", value))
        MallocExtension::SetSkipSubreleaseLongInterval(absl::Milliseconds(value));
    if (env("TCM_BACKGROUND_SLEEP_INTERVAL_MS", value))
        MallocExtension::SetBackgroundProcessSleepInterval(absl::Milliseconds(value));

    /// TCM_PRINT_STATS=1: the statistics of the allocator (per size class, per CPU cache, page heap) to stderr at exit.
    if (env("TCM_PRINT_STATS", value) && value)
        atexit(printStats); // NOLINT(concurrency-mt-unsafe)

    value = 1;
    env("TCM_BACKGROUND_THREAD", value);
    if (value)
    {
        pthread_t thread;
        if (0 == pthread_create(&thread, nullptr, backgroundThread, nullptr))
            pthread_detach(thread);
    }
}

}

/// The linker takes an object file out of a static library only if something refers to it:
/// the library is linked with `--undefined=tcmallocGlueAnchor`.
extern "C" void tcmallocGlueAnchor()
{
}
