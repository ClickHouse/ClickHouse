#include <Common/MemoryWorker.h>
#if defined(OS_WINDOWS)
#include <Poco/UnWindows.h>
#endif

#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromFileDescriptor.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <base/cgroupsv2.h>
#include <base/getMemoryAmount.h>
#include <Common/CurrentMetrics.h>
#include <Common/Jemalloc.h>
#include <Common/MemoryTracker.h>
#include <Common/OSThreadNiceValue.h>
#include <Common/ProfileEvents.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

#include <base/defines.h>

#include <fmt/ranges.h>

#include <filesystem>
#include <limits>
#include <optional>

#include <unistd.h>

#if defined(ADDRESS_SANITIZER) || defined(THREAD_SANITIZER) || defined(MEMORY_SANITIZER)
#include <sanitizer/allocator_interface.h>
#endif

namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event MemoryAllocatorPurge;
    extern const Event MemoryAllocatorPurgeTimeMicroseconds;
    extern const Event MemoryWorkerRun;
    extern const Event MemoryWorkerRunElapsedMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric Query;
}

namespace DB
{

#if USE_JEMALLOC
namespace
{

std::optional<uint64_t> getLowMemoryDirtyDecayMs()
{
    static const std::optional<uint64_t> decay_ms = []() -> std::optional<uint64_t>
    {
        size_t available_memory = getMemoryAmount();
        if (available_memory == 0 || available_memory >= (4ul << 30))
            return std::nullopt;
        return available_memory < (3ul << 30) ? 0 : 1000;
    }();
    return decay_ms;
}

bool keepsFreedPagesBriefly()
{
    auto decay_ms = getLowMemoryDirtyDecayMs();
    return decay_ms && *decay_ms > 0;
}

constexpr size_t low_memory_purge_min_bytes = 16ul << 20;

std::mutex low_memory_worker_mutex;
MemoryWorker * low_memory_worker TSA_GUARDED_BY(low_memory_worker_mutex) = nullptr;

/// `releaseFreedPagesOnLowMemorySystem` has nothing to do while the global memory tracker is at or above this value.
std::atomic<Int64> release_freed_pages_floor{std::numeric_limits<Int64>::max()};

}
#endif

namespace ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
}

#if defined(OS_LINUX)
namespace
{

/// Format is
///   kernel 5
///   rss 15
///   [...]
std::map<std::string, uint64_t> readAllMetricsFromStatFile(ReadBufferFromFile & buf)
{
    std::map<std::string, uint64_t> metrics;
    while (!buf.eof())
    {
        std::string current_key;
        readStringUntilWhitespace(current_key, buf);

        assertChar(' ', buf);

        uint64_t value = 0;
        readIntText(value, buf);
        assertChar('\n', buf);

        auto [_, inserted] = metrics.emplace(std::move(current_key), value);
        chassert(inserted, "Duplicate keys in stat file");
    }
    return metrics;
}

using Metrics = std::map<std::string_view, uint64_t>;

std::optional<uint64_t> findMetric(const Metrics & metrics, std::string_view key)
{
    auto it = metrics.find(key);
    if (it == metrics.end())
        return std::nullopt;
    return it->second;
}

uint64_t getMetric(const Metrics & metrics, std::string_view key)
{
    return findMetric(metrics, key).value_or(0);
}

void readMetricsFromStatFile(
    ReadBufferFromFile & buf,
    Metrics & metrics,
    std::initializer_list<std::string_view> keys,
    bool * warnings_printed,
    std::initializer_list<std::string_view> optional_keys = {})
{
    /// Zero out existing values; keeps map nodes allocated for reuse.
    for (auto & [_, v] : metrics)
        v = 0;

    /// Track which keys were actually seen in this pass.
    uint64_t seen_mask = 0;

    bool print_warnings = !*warnings_printed;
    while (!buf.eof())
    {
        std::string current_key;
        readStringUntilWhitespace(current_key, buf);

        const auto * it = std::find(keys.begin(), keys.end(), current_key);
        if (it == keys.end())
        {
            std::string dummy;
            readStringUntilNewlineInto(dummy, buf);
            buf.tryIgnore(1);
            continue;
        }

        assertChar(' ', buf);
        uint64_t value = 0;
        readIntText(value, buf);
        buf.tryIgnore(1);

        uint64_t key_bit = 1ull << (it - keys.begin());
        if (seen_mask & key_bit)
        {
            if (print_warnings)
            {
                *warnings_printed = true;
                LOG_ERROR(getLogger("CgroupsReader"), "Duplicate key '{}' in '{}'", current_key, buf.getFileName());
            }
        }
        seen_mask |= key_bit;

        /// Use the string_view from keys (string literals) as map key.
        metrics[*it] = value;
    }

    for (const auto * it = keys.begin(); it != keys.end(); ++it)
    {
        uint64_t key_bit = 1ull << (it - keys.begin());
        if (seen_mask & key_bit)
            continue;

        /// A requested key that is absent from the file must not be reported as a zero value:
        /// callers distinguish "the kernel does not expose this statistic" from a real zero
        /// (e.g. `CGroupMemoryInactiveFile` is omitted rather than published as 0).
        metrics.erase(*it);

        /// An optional key may legitimately be absent (e.g. an older kernel does not expose `inactive_file`),
        /// so it must not be logged as an error nor consume the single warning slot.
        if (std::find(optional_keys.begin(), optional_keys.end(), *it) != optional_keys.end())
            continue;

        if (print_warnings)
        {
            *warnings_printed = true;
            LOG_ERROR(getLogger("CgroupsReader"), "Cannot find '{}' in '{}'", *it, buf.getFileName());
        }
    }
}

struct CgroupsV1Reader : ICgroupsReader
{
    explicit CgroupsV1Reader(const fs::path & stat_file_dir) : buf(stat_file_dir / "memory.stat") { }

    uint64_t readMemoryUsage() override
    {
        std::lock_guard lock(mutex);
        buf.rewind();
        /// Only the keys needed for the usage value are parsed here, so that the long-existing usage path
        /// does not depend on the fields that are read only for the `CGroupMemoryInactiveFile` metric.
        readMetricsFromStatFile(buf, metrics, {"rss"}, &warnings_printed);
        return calculateUsage(metrics);
    }

    CgroupsMemoryUsageAndInactive readMemoryUsageAndInactiveFile() override
    {
        std::lock_guard lock(mutex);
        buf.rewind();
        /// Use total_inactive_file for cgroups v1 to get the hierarchical value
        /// (includes child cgroups), matching Kubernetes cadvisor behavior.
        readMetricsFromStatFile(buf, metrics, {"rss", "total_inactive_file"}, &warnings_printed, {"total_inactive_file"});

        CgroupsMemoryUsageAndInactive result;
        result.usage = calculateUsage(metrics);
        /// Keep "the key is absent" distinct from a real zero: an older kernel may not expose it at all.
        result.inactive_file = findMetric(metrics, "total_inactive_file");
        return result;
    }

    std::string dumpAllStats() override
    {
        std::lock_guard lock(mutex);
        buf.rewind();
        return fmt::format("{}", readAllMetricsFromStatFile(buf));
    }

private:
    /// The single source of truth for the cgroups v1 usage value.
    static uint64_t calculateUsage(const Metrics & metrics)
    {
        return getMetric(metrics, "rss");
    }

    std::mutex mutex;
    ReadBufferFromFile buf TSA_GUARDED_BY(mutex);
    Metrics metrics TSA_GUARDED_BY(mutex);
    bool warnings_printed TSA_GUARDED_BY(mutex) = false;
};

struct CgroupsV2Reader : ICgroupsReader
{
    explicit CgroupsV2Reader(const fs::path & stat_file_dir) : stat_buf(stat_file_dir / "memory.stat") { }

    uint64_t readMemoryUsage() override
    {
        std::lock_guard lock(mutex);
        stat_buf.rewind();
        /// Only the keys needed for the usage value are parsed here, so that the long-existing usage path
        /// does not depend on the fields that are read only for the `CGroupMemoryInactiveFile` metric.
        readMetricsFromStatFile(stat_buf, metrics, {"anon", "sock", "kernel", "slab_reclaimable"}, &warnings_printed);
        return calculateUsage(metrics);
    }

    CgroupsMemoryUsageAndInactive readMemoryUsageAndInactiveFile() override
    {
        std::lock_guard lock(mutex);
        stat_buf.rewind();
        readMetricsFromStatFile(
            stat_buf, metrics, {"anon", "sock", "kernel", "slab_reclaimable", "inactive_file"}, &warnings_printed, {"inactive_file"});

        CgroupsMemoryUsageAndInactive result;
        result.usage = calculateUsage(metrics);
        /// Keep "the key is absent" distinct from a real zero: an older kernel may not expose it at all.
        result.inactive_file = findMetric(metrics, "inactive_file");
        return result;
    }

    std::string dumpAllStats() override
    {
        std::lock_guard lock(mutex);
        stat_buf.rewind();
        return fmt::format("{}", readAllMetricsFromStatFile(stat_buf));
    }

private:
    /// The single source of truth for the cgroups v2 usage value.
    /// anon + sock: actual process memory.
    /// kernel - slab_reclaimable: non-reclaimable kernel memory (pagetables, kernel_stack, slab_unreclaimable).
    /// slab_reclaimable is excluded because the kernel reclaims it synchronously under memory pressure
    /// before invoking the OOM killer, so it should not count against the application's memory budget.
    static uint64_t calculateUsage(const Metrics & metrics)
    {
        uint64_t usage = getMetric(metrics, "anon") + getMetric(metrics, "sock");
        uint64_t kernel = getMetric(metrics, "kernel");
        uint64_t slab_reclaimable = getMetric(metrics, "slab_reclaimable");
        if (kernel > slab_reclaimable)
            usage += kernel - slab_reclaimable;
        return usage;
    }

    std::mutex mutex;
    ReadBufferFromFile stat_buf TSA_GUARDED_BY(mutex);
    Metrics metrics TSA_GUARDED_BY(mutex);
    bool warnings_printed TSA_GUARDED_BY(mutex) = false;
};

/// Caveats:
/// - All of the logic in this file assumes that the current process is the only process in the
///   containing cgroup (or more precisely: the only process with significant memory consumption).
///   If this is not the case, then other processe's memory consumption may affect the internal
///   memory tracker ...
/// - Cgroups v1 and v2 allow nested cgroup hierarchies. As v1 is deprecated for over half a
///   decade and will go away at some point, hierarchical detection is only implemented for v2.
/// - I did not test what happens if a host has v1 and v2 simultaneously enabled. I believe such
///   systems existed only for a short transition period.

std::optional<std::string> getCgroupsV1Path()
{
    auto path = std::filesystem::path(default_cgroups_mount) / "memory/memory.stat";
    if (!fs::exists(path))
        return {};
    return {std::filesystem::path(default_cgroups_mount) / "memory"};
}

}

std::pair<std::string, ICgroupsReader::CgroupsVersion> ICgroupsReader::getCgroupsPath()
{
    auto v2_path = getCgroupsV2PathContainingFile("memory.current");
    if (v2_path.has_value())
        return {*v2_path, ICgroupsReader::CgroupsVersion::V2};

    auto v1_path = getCgroupsV1Path();
    if (v1_path.has_value())
        return {*v1_path, ICgroupsReader::CgroupsVersion::V1};

    throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Cannot find cgroups v1 or v2 current memory file");
}

std::shared_ptr<ICgroupsReader> ICgroupsReader::createCgroupsReader(ICgroupsReader::CgroupsVersion version, const std::filesystem::path & cgroup_path)
{
    if (version == CgroupsVersion::V2)
        return std::make_shared<CgroupsV2Reader>(cgroup_path);

    chassert(version == CgroupsVersion::V1);
    return std::make_shared<CgroupsV1Reader>(cgroup_path);
}

CgroupsMemoryUsageAndOptionalInactive ICgroupsReader::readMemoryUsageAndOptionalInactiveFile()
{
    CgroupsMemoryUsageAndOptionalInactive result;
    try
    {
        auto stats = readMemoryUsageAndInactiveFile();
        result.usage = stats.usage;
        result.inactive_file = stats.inactive_file;
    }
    catch (...)
    {
        /// A malformed inactive-file line must not take down the pre-existing usage-based
        /// metrics; `readMemoryUsage` parses only the fields the usage value is made of.
        tryLogCurrentException("CgroupsReader");
        result.usage = readMemoryUsage();
    }
    return result;
}

namespace MemoryWorkerHelpers
{

CgroupLevelAvailability decideCgroupLevelAvailability(std::string_view max_token, uint64_t used, uint64_t host_memory_bytes)
{
    /// `memory.max` value `"max"` means "no limit at this level". Handle it explicitly
    /// so the common path doesn't depend on parse-failure semantics.
    if (max_token == "max")
        return {CgroupLevelKind::Unbounded, 0};

    uint64_t limit_bytes = 0;
    ReadBufferFromMemory token_buf(max_token.data(), max_token.size());
    /// Treat an unparseable value or a literal `0` as "no usable finite limit here":
    /// a `0` limit would otherwise mean "no allocation allowed", which is never what a
    /// real cgroup imposes on a running ClickHouse.
    if (!tryReadIntText(limit_bytes, token_buf) || limit_bytes == 0)
        return {CgroupLevelKind::Unbounded, 0};

    /// On cgroup v1, `memory.limit_in_bytes` uses a huge sentinel value (`PAGE_COUNTER_MAX`,
    /// around `2^63`) to mean "no limit". On a host without cgroup memory limits this looks
    /// like a finite limit far above any real RAM amount and would otherwise pin the dynamic
    /// limit to the startup ceiling. Anything `>= host_memory_bytes` is effectively unbounded,
    /// so treat it the same as the v2 `"max"` token.
    if (host_memory_bytes != 0 && limit_bytes >= host_memory_bytes)
        return {CgroupLevelKind::Unbounded, 0};

    uint64_t available = (limit_bytes > used) ? (limit_bytes - used) : 0;
    return {CgroupLevelKind::Finite, available};
}

uint64_t reclaimableFromCgroupV2Stat(ReadBuffer & buf)
{
    /// `memory.stat` is a sequence of "key value\n" lines. We only need the reclaimable
    /// categories; everything else is skipped. Missing keys keep their `0` initializer.
    uint64_t active_file = 0;
    uint64_t inactive_file = 0;
    uint64_t slab_reclaimable = 0;
    bool have_active_file = false;
    bool have_inactive_file = false;
    bool have_slab_reclaimable = false;

    while (!buf.eof() && !(have_active_file && have_inactive_file && have_slab_reclaimable))
    {
        std::string name;
        readStringUntilWhitespace(name, buf);
        skipWhitespaceIfAny(buf, true);

        uint64_t value = 0;
        readIntText(value, buf);

        if (name == "active_file")
        {
            active_file = value;
            have_active_file = true;
        }
        else if (name == "inactive_file")
        {
            inactive_file = value;
            have_inactive_file = true;
        }
        else if (name == "slab_reclaimable")
        {
            slab_reclaimable = value;
            have_slab_reclaimable = true;
        }

        skipToNextLineOrEOF(buf);
    }

    return active_file + inactive_file + slab_reclaimable;
}

}
#endif

namespace
{

std::string_view sourceToString(MemoryWorker::MemoryUsageSource source)
{
    switch (source)
    {
        case MemoryWorker::MemoryUsageSource::Cgroups: return "Cgroups";
        case MemoryWorker::MemoryUsageSource::Jemalloc: return "Jemalloc";
        case MemoryWorker::MemoryUsageSource::OS: return "OS";
        case MemoryWorker::MemoryUsageSource::None: return "None";
    }
}

}

/// We try to pick the best possible supported source for reading memory usage.
/// Supported sources in order of priority
/// - reading from cgroups' pseudo-files (fastest and most accurate)
/// - reading jemalloc's resident stat (doesn't take into account allocations that didn't use jemalloc)
/// - reading process RSS when cgroups and jemalloc are unavailable
/// Also, different tick rates are used because not all options are equally fast
MemoryWorker::MemoryWorker(
    MemoryWorkerConfig config,
    std::shared_ptr<PageCache> page_cache_)
    : log(getLogger("MemoryWorker"))
    , rss_update_period_ms(config.rss_update_period_ms)
    , correct_tracker(config.correct_tracker)
    , purge_total_memory_threshold_ratio(config.purge_total_memory_threshold_ratio)
    , purge_dirty_pages_threshold_ratio(config.purge_dirty_pages_threshold_ratio)
    , decay_adjustment_period_ms(config.decay_adjustment_period_ms)
    , rss_speculative_reserve_ratio(config.rss_speculative_reserve_ratio)
    , dynamic_hard_limit_ratio(config.dynamic_hard_limit_ratio)
    , page_cache(page_cache_)
{
#if USE_JEMALLOC
    page_size = pagesize_mib.getValue();
#endif

    /// Captured once for use in `readAvailableForDynamicLimit` to detect the
    /// cgroup v1 "no limit" sentinel. We deliberately use `getMemoryAmountOrZero`
    /// rather than the cgroup-aware `getMemoryAmount` so that nested cgroups
    /// with their own finite limits do not also poison this threshold; here we
    /// want only the host's physical RAM.
    {
#if defined(OS_WINDOWS)
        /// `GlobalMemoryStatusEx` reports the installed physical memory in bytes directly, so
        /// there is no page count to multiply out as there is with `sysconf`.
        MEMORYSTATUSEX memory_status{};
        memory_status.dwLength = sizeof(memory_status);
        if (GlobalMemoryStatusEx(&memory_status))
            host_memory_bytes = memory_status.ullTotalPhys;
#else
        int64_t num_pages = sysconf(_SC_PHYS_PAGES);
        int64_t page_size_bytes = sysconf(_SC_PAGESIZE);
        if (num_pages > 0 && page_size_bytes > 0)
            host_memory_bytes = static_cast<uint64_t>(num_pages) * static_cast<uint64_t>(page_size_bytes);
#endif
    }

    if (config.use_cgroup)
    {
#if defined(OS_LINUX)
        try
        {
            static constexpr uint64_t cgroups_memory_usage_tick_ms{50};

            const auto [cgroup_path, version] = ICgroupsReader::getCgroupsPath();
            LOG_INFO(
                getLogger("CgroupsReader"),
                "Will create cgroup reader from '{}' (cgroups version: {})",
                cgroup_path,
                (version == ICgroupsReader::CgroupsVersion::V1) ? "v1" : "v2");

            cgroups_reader = ICgroupsReader::createCgroupsReader(version, cgroup_path);
            source = MemoryUsageSource::Cgroups;
            if (rss_update_period_ms == 0)
                rss_update_period_ms = cgroups_memory_usage_tick_ms;

            /// Open files for the cgroup memory limit so the dynamic hard-limit
            /// adjustment can read them cheaply on each tick. v1 and v2 use different
            /// file names and v2 uses a hierarchy.
            if (version == ICgroupsReader::CgroupsVersion::V2)
            {
                cgroup_memory_levels = openCgroupsV2MemoryLevels(cgroup_path);
                cgroups_v2_lookup.emplace();
                cgroups_v2_lookup->dir = cgroup_path;
            }
            else
            {
                fs::path memory_max_path = fs::path(cgroup_path) / "memory.limit_in_bytes";
                if (fs::exists(memory_max_path))
                {
                    CgroupMemoryLevel level;
                    level.max_path = memory_max_path.string();
                    /// v1 has no per-level `memory.current` analogue we use here;
                    /// leaf usage comes from `cgroups_reader` in `readAvailableForDynamicLimit`,
                    /// so `current_path` is left empty.
                    try
                    {
                        level.max_buf = std::make_unique<ReadBufferFromFile>(level.max_path);
                    }
                    catch (...)
                    {
                        /// Keep the level for a later reopen attempt; see the v2 branch above.
                        level.max_buf.reset();
                        tryLogCurrentException(log, "Cannot open cgroup memory limit file");
                    }
                    cgroup_memory_levels.push_back(std::move(level));
                }
            }

            return;
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot use cgroups reader");
            /// Fail closed: the hierarchy walk above may have already assigned `cgroups_reader`
            /// and pushed some (but not all) ancestor levels before throwing. Leaving that
            /// partial state would make `readAvailableForDynamicLimit` take the cgroup branch
            /// (it only checks `cgroups_reader && !cgroup_memory_levels.empty()`) and compute
            /// the headroom minimum from an incomplete ancestor set, overestimating the real
            /// budget when the dropped ancestor was the tighter one. Drop everything so we
            /// fall back to the jemalloc source and host-wide `/proc/meminfo` instead.
            cgroups_reader.reset();
            cgroup_memory_levels.clear();
            cgroups_v2_lookup.reset();
            source = MemoryUsageSource::None;
        }
#endif
    }

#if USE_JEMALLOC
    static constexpr uint64_t jemalloc_memory_usage_tick_ms{100};

    source = MemoryUsageSource::Jemalloc;
    if (rss_update_period_ms == 0)
        rss_update_period_ms = jemalloc_memory_usage_tick_ms;
#elif HAS_MEMORY_STATISTICS_OS
    static constexpr uint64_t os_memory_usage_tick_ms{100};

    os_memory_statistics = std::make_unique<MemoryStatisticsOS>();
    source = MemoryUsageSource::OS;
    if (rss_update_period_ms == 0)
        rss_update_period_ms = os_memory_usage_tick_ms;
#endif
}

#if defined(OS_LINUX)
std::vector<MemoryWorker::CgroupMemoryLevel> MemoryWorker::openCgroupsV2MemoryLevels(const std::string & cgroup_path)
{
    /// In cgroup v2, every ancestor cgroup has its own `memory.max` and
    /// `memory.current`. We pair them at the same level so the computed
    /// per-level `available_i = max_i - current_i` reflects sibling
    /// consumption inside an ancestor: using the leaf's `memory.current`
    /// against an ancestor's `memory.max` would ignore other children of
    /// that ancestor and let us exceed its budget.
    std::vector<CgroupMemoryLevel> levels;
    fs::path current = fs::path(cgroup_path);
    while (current != std::filesystem::path(default_cgroups_mount).parent_path())
    {
        fs::path max_path = current / "memory.max";
        fs::path current_path = current / "memory.current";
        fs::path stat_path = current / "memory.stat";
        if (fs::exists(max_path) && fs::exists(current_path))
        {
            CgroupMemoryLevel level;
            level.max_path = max_path.string();
            level.current_path = current_path.string();
            /// `memory.stat` lets us discount reclaimable page cache/slab from
            /// `memory.current`. If it is missing, the level falls back to treating
            /// the raw `memory.current` as usage (stricter, never over-budget).
            if (fs::exists(stat_path))
                level.stat_path = stat_path.string();
            try
            {
                level.max_buf = std::make_unique<ReadBufferFromFile>(level.max_path);
                level.current_buf = std::make_unique<ReadBufferFromFile>(level.current_path);
                if (!level.stat_path.empty())
                    level.stat_buf = std::make_unique<ReadBufferFromFile>(level.stat_path);
            }
            catch (...)
            {
                /// Keep the level (with its paths) but leave the buffers null:
                /// `readAvailableForDynamicLimit` retries the open on each tick and
                /// fails the tick closed until it succeeds, instead of silently
                /// dropping this (possibly tighter) ancestor and overestimating headroom.
                level.max_buf.reset();
                level.current_buf.reset();
                level.stat_buf.reset();
                tryLogCurrentException(log, fmt::format("Cannot open cgroup memory files at '{}'", current.string()));
            }
            levels.push_back(std::move(level));
        }
        current = current.parent_path();
    }
    return levels;
}

bool MemoryWorker::lookUpCgroupsV2MemoryFiles()
{
    std::optional<std::string> dir;
    std::shared_ptr<ICgroupsReader> reader;
    std::vector<CgroupMemoryLevel> levels;
    bool failed = false;
    try
    {
        dir = getCgroupsV2PathContainingFile("memory.current");
        if (dir == cgroups_v2_lookup->dir && !cgroups_v2_lookup->reopen)
            return false;

        if (dir)
        {
            reader = ICgroupsReader::createCgroupsReader(ICgroupsReader::CgroupsVersion::V2, *dir);
            levels = openCgroupsV2MemoryLevels(*dir);
        }
    }
    catch (...)
    {
        /// Handled as if no cgroup was visible, so the lookup is retried in `cgroups_v2_lookup_period`, not on the next tick.
        tryLogCurrentException(log, "Cannot look up the cgroup memory files");
        dir.reset();
        reader.reset();
        levels.clear();
        failed = true;
    }
#if !USE_JEMALLOC && HAS_MEMORY_STATISTICS_OS
    if (!dir && !os_memory_statistics)
        os_memory_statistics = std::make_unique<MemoryStatisticsOS>();
#endif

    const bool replaced = cgroups_reader || reader;
    cgroups_reader = std::move(reader);
    cgroup_memory_levels = std::move(levels);

    if (dir != cgroups_v2_lookup->dir && !failed)
    {
        if (dir)
            LOG_INFO(log, "Reopened the cgroup memory files from '{}', the nearest cgroup with memory.current now (was '{}')",
                *dir, cgroups_v2_lookup->dir.value_or(""));
        else
            LOG_INFO(log, "No cgroup has memory.current anymore (was '{}'), reading the resident memory from {} instead",
                cgroups_v2_lookup->dir.value_or(""), USE_JEMALLOC ? "jemalloc" : "the OS");
    }
    cgroups_v2_lookup->dir = std::move(dir);
    cgroups_v2_lookup->reopen = false;
    return replaced;
}
#endif

void MemoryWorker::setReleasableCache(std::shared_ptr<IMemoryReleasableCache> cache)
{
    std::lock_guard lock(releasable_cache_mutex);
    releasable_cache = std::move(cache);
}

std::shared_ptr<IMemoryReleasableCache> MemoryWorker::getReleasableCache()
{
    std::lock_guard lock(releasable_cache_mutex);
    return releasable_cache;
}

MemoryWorker::MemoryUsageSource MemoryWorker::getSource()
{
    return source;
}

void MemoryWorker::start()
{
    if (source == MemoryUsageSource::None)
        return;

    const std::string purge_dirty_pages_info = purge_dirty_pages_threshold_ratio > 0 || purge_total_memory_threshold_ratio > 0
        ? fmt::format(
              "enabled (total memory threshold ratio: {}, dirty pages threshold ratio: {}, page size: {})",
              purge_total_memory_threshold_ratio,
              purge_dirty_pages_threshold_ratio,
              page_size)
        : "disabled";

    LOG_INFO(
        log,
        "Starting background memory thread with period of {}ms, using {} as source, purging dirty pages {}",
        rss_update_period_ms,
        sourceToString(source),
        purge_dirty_pages_info);

    update_resident_memory_thread = ThreadFromGlobalPool([this] { updateResidentMemoryThread(); });

#if USE_JEMALLOC
    purge_dirty_pages_thread = ThreadFromGlobalPool([this] { purgeDirtyPagesThread(); });

    if (correct_tracker && keepsFreedPagesBriefly())
    {
        std::lock_guard lock(low_memory_worker_mutex);
        low_memory_worker = this;
    }
#endif
}

void MemoryWorker::releaseFreedPagesOnLowMemorySystem()
{
#if USE_JEMALLOC
    if (!keepsFreedPagesBriefly())
        return;

    /// Read the tracker before the floor: a tracker corrected by a tick comes with that tick's floor or the maximum.
    const Int64 tracked = total_memory_tracker.get();
    std::atomic_thread_fence(std::memory_order_acquire);
    if (tracked >= release_freed_pages_floor.load(std::memory_order_acquire))
        return;

    std::lock_guard worker_lock(low_memory_worker_mutex);
    if (!low_memory_worker)
        return;

    low_memory_worker->releaseFreedPages();
#endif
}

#if USE_JEMALLOC
void MemoryWorker::releaseFreedPages()
{
    /// Waits for a running purge or tick, and keeps the purging thread from purging until the requested tick has measured.
    std::lock_guard purge_lock(purge_dirty_pages_mutex);
    std::unique_lock lock(rss_update_mutex);
    epoch_mib.setValue(0);
    const size_t dirty_bytes = pdirty_mib.getValue() * page_size;
    /// The tracker over-counts the pages that were dirty at the last correction and have been purged or reused since.
    if (dirty_bytes <= low_memory_purge_min_bytes && dirty_bytes_at_correction <= dirty_bytes + low_memory_purge_min_bytes)
        return;

    const UInt64 tick = completed_ticks + 1;
    release_freed_pages_requested = true;
    rss_update_cv.notify_all();
    tick_done_cv.wait(lock, [&] { return shutdown || completed_ticks >= tick; });

    if (!shutdown && (last_tick_failed || last_tick_dirty_bytes_left > low_memory_purge_min_bytes))
        LOG_DEBUG(log, "Could not return the freed pages before a query is planned (measurement failed: {}, dirty pages left: {})",
            last_tick_failed, formatReadableSizeWithBinarySuffix(last_tick_dirty_bytes_left));
}
#endif

MemoryWorker::~MemoryWorker()
{
#if USE_JEMALLOC
    {
        std::lock_guard lock(low_memory_worker_mutex);
        if (low_memory_worker == this)
            low_memory_worker = nullptr;
    }
#endif

    {
        std::scoped_lock lock(rss_update_mutex, purge_dirty_pages_mutex);
        shutdown = true;
    }

    rss_update_cv.notify_all();
    purge_dirty_pages_cv.notify_all();
#if USE_JEMALLOC
    tick_done_cv.notify_all();
#endif

    if (update_resident_memory_thread.joinable())
        update_resident_memory_thread.join();

#if USE_JEMALLOC
    if (purge_dirty_pages_thread.joinable())
        purge_dirty_pages_thread.join();
#endif
}

#if USE_JEMALLOC
Int64 MemoryWorker::getJemallocAllocated()
{
    /// jemalloc statistics are snapshots taken when the epoch is advanced, so refresh it here unconditionally:
    /// `getMemoryUsage` advances it only when jemalloc is the memory usage source, and with the cgroup-backed source
    /// (the default on Linux) a stale snapshot could predate the frees that drove the tracker negative.
    epoch_mib.setValue(0);
    return static_cast<Int64>(allocated_mib.getValue());
}
#endif

MemoryWorker::MemoryUsage MemoryWorker::getMemoryUsage(bool log_error)
{
    MemoryUsage usage;
    [[maybe_unused]] bool jemalloc_stats_refreshed = false;

    switch (source)
    {
        case MemoryUsageSource::Cgroups:
        {
            if (cgroups_reader != nullptr)
            {
                usage.resident = cgroups_reader->readMemoryUsage();
                break;
            }
            [[fallthrough]];
        }
        case MemoryUsageSource::Jemalloc:
#if USE_JEMALLOC
            epoch_mib.setValue(0);
            jemalloc_stats_refreshed = true;
            usage.resident = resident_mib.getValue();
            break;
#else
            [[fallthrough]];
#endif
        case MemoryUsageSource::OS:
#if HAS_MEMORY_STATISTICS_OS
            if (os_memory_statistics != nullptr)
            {
                usage.resident = os_memory_statistics->get().resident;
                break;
            }
#endif
            [[fallthrough]];
        case MemoryUsageSource::None:
        {
            if (log_error)
                LOG_ERROR(log, "Trying to fetch memory usage while no memory source can be used");
            break;
        }
    }

#if defined(ADDRESS_SANITIZER) || defined(THREAD_SANITIZER) || defined(MEMORY_SANITIZER)
    /// `allocated` is used only to correct `total_memory_tracker`. `MemoryTracker` does not count
    /// sanitizer overhead (redzones, quarantine), but RSS does, so use sanitizer allocator bytes.
    /// RSS is still checked against the hard limit via `MemoryTracker::updateRSS`.
    usage.allocated = __sanitizer_get_current_allocated_bytes();
#elif USE_JEMALLOC
    /// Every allocation of `Allocator` goes through jemalloc, and `stats.allocated` counts the bytes
    /// handed out to the application even if their pages are not touched yet, while the resident
    /// memory does not include such pages. Correcting the tracker down to the resident memory alone
    /// would forget memory that is allocated but not yet used and admit allocations past
    /// `max_server_memory_usage` until the process is killed by the OOM killer. Correcting it down to
    /// `stats.allocated` still removes the drift: bytes counted in the tracker without any allocation
    /// behind them.
    if (!jemalloc_stats_refreshed)
        epoch_mib.setValue(0);
    usage.allocated = std::max<Int64>(usage.resident, allocated_mib.getValue());
#else
    usage.allocated = usage.resident;
#endif

    return usage;
}

namespace
{

[[maybe_unused]] std::chrono::milliseconds getCurrentTimeMs()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch());
}

}

void MemoryWorker::setDynamicHardLimitSettings(Int64 ceiling, double ratio)
{
    /// Hold the mutex around the whole sequence of "store new settings" and
    /// "install new hard limit". The worker re-checks `settings_generation`
    /// under the same mutex before calling `setHardLimit`, so an in-flight
    /// tick that computed against the old ratio cannot win the race against
    /// this reload — it observes either the old generation while we still
    /// hold the mutex (and waits), or the bumped generation (and skips).
    std::lock_guard lock(dynamic_hard_limit_apply_mutex);

    /// Whether this is the first time the settings are configured. Until then,
    /// `external_hard_limit` is `-1` and the worker suppresses the dynamic adjustment,
    /// so there is no previously-shrunk dynamic value to preserve.
    const bool first_configuration = external_hard_limit.load(std::memory_order_relaxed) < 0;

    /// Order matters: write the ratio first. The worker thread reads `external_hard_limit`
    /// first, and only proceeds with the adjustment when it is >= 0. By the time the
    /// adjustment is enabled (ceiling becomes >= 0), the new ratio is already visible.
    dynamic_hard_limit_ratio.store(ratio, std::memory_order_relaxed);
    external_hard_limit.store(ceiling, std::memory_order_relaxed);
    /// Bump generation *after* writing values so the worker, which reads the
    /// generation before and after its tick, can detect a reload that happened
    /// in flight and skip applying a stale `setHardLimit`. Release pairs with the
    /// worker's acquire load when re-checking.
    settings_generation.fetch_add(1, std::memory_order_release);

    /// Decide which hard limit to install now, while we still hold the mutex. Doing this
    /// here (instead of in the caller) closes the race window where the worker could
    /// overwrite an out-of-band `setHardLimit` with a stale value before observing the
    /// new generation.
    /// The "keep the shrunk value" logic below is only safe when the worker can actually
    /// recompute and raise the limit back toward `ceiling` on a later tick. That requires
    /// both a live source (`start` runs no tick when `source == None`) and a platform where
    /// `readAvailableForDynamicLimit` can return a value (Linux only; elsewhere it always
    /// returns `std::nullopt`). When neither holds — non-Linux, or a build/config with no
    /// memory source — the dynamic adjustment is a no-op, so preserving a previously-shrunk
    /// value would strand `total_memory_tracker` below the new `ceiling` forever (e.g. a
    /// reload raising `max_server_memory_usage` from 8 GiB to 16 GiB would never take
    /// effect). In that case apply the new `ceiling` directly, matching the pre-PR behavior.
#if defined(OS_LINUX)
    const bool worker_can_recompute = source != MemoryUsageSource::None;
#else
    const bool worker_can_recompute = false;
#endif

    Int64 limit_to_apply = ceiling;
    if (ratio > 0.0 && !first_configuration && worker_can_recompute)
    {
        /// Dynamic adjustment is enabled and the worker may have already shrunk the hard
        /// limit below `ceiling` under memory pressure. An unrelated config reload (e.g.
        /// `SYSTEM RELOAD CONFIG` with unchanged memory settings) must not raise the limit
        /// back to the static `ceiling`: that would briefly re-admit the very allocations
        /// the dynamic limiter had already blocked, until the next worker tick. Only lower
        /// the limit here (when the new `ceiling` is below the current value); never raise
        /// it. The next worker tick recomputes from live headroom and may raise it back
        /// toward `ceiling` when memory is actually available.
        ///
        /// `0` means "unlimited" for both the current hard limit and the ceiling, so treat
        /// it as `+inf` when taking the minimum; the result `0` again means "unlimited".
        const Int64 current = total_memory_tracker.getHardLimit();
        auto as_cap = [](Int64 v) { return v <= 0 ? std::numeric_limits<Int64>::max() : v; };
        const Int64 capped = std::min(as_cap(current), as_cap(ceiling));
        limit_to_apply = (capped == std::numeric_limits<Int64>::max()) ? 0 : capped;
    }

    total_memory_tracker.setHardLimit(limit_to_apply);
}

std::optional<uint64_t> MemoryWorker::readAvailableForDynamicLimit()
{
#if defined(OS_LINUX)
    /// Fail closed while no cgroup is visible: a cgroup limit outside of the view may still bind.
    if (cgroups_v2_lookup && !cgroups_v2_lookup->dir)
        return std::nullopt;

    /// When running in a cgroup with a finite limit, the host-wide `/proc/meminfo` is
    /// the wrong source: the cgroup may be much smaller than the host, and other
    /// processes in the cgroup count toward our budget. Use the cgroup view instead,
    /// the same way `AsynchronousMetrics` reports `CGroupMemoryTotal` / `CGroupMemoryUsed`.
    ///
    /// In cgroup v2, walk all ancestors and compute per-level headroom
    /// `available_i = memory.max_i - (memory.current_i - reclaimable_i)`, then take the
    /// minimum. `reclaimable_i` is the level's reclaimable page cache and slab (from its
    /// `memory.stat`), which the kernel frees under pressure before OOM-killing; not
    /// discounting it would treat a warm page cache as usage and could throw
    /// `MEMORY_LIMIT_EXCEEDED` on read-heavy servers. This mirrors the host-wide
    /// `MemAvailable` path. Pairing max and current at the *same* level matters: an
    /// ancestor's `memory.current` includes sibling cgroups under that ancestor, while the
    /// leaf's `memory.current` does not. Using the leaf's usage against an ancestor's limit
    /// would ignore siblings and let the dynamic hard limit exceed the ancestor's remaining
    /// budget, which can still trigger a cgroup OOM kill.
    /// If *no* level has a finite limit, the cgroup has no memory limit at all, and
    /// `/proc/meminfo` (host-wide) is the right source.
    if (cgroups_reader && !cgroup_memory_levels.empty())
    {
        uint64_t min_available = std::numeric_limits<uint64_t>::max();
        bool any_finite = false;
        bool any_read_failure = false;
        for (auto & level : cgroup_memory_levels)
        {
            try
            {
                /// Lazily (re)open files that were never opened or failed to open at
                /// construction, and reopen any descriptor that became unusable after a
                /// previous read failure. A persistent open failure keeps throwing here and
                /// fails the whole tick closed below, instead of permanently dropping a
                /// (possibly tighter) ancestor and overestimating headroom.
                if (!level.max_buf)
                    level.max_buf = std::make_unique<ReadBufferFromFile>(level.max_path);
                else
                    level.max_buf->rewind();

                String first_token;
                readStringUntilWhitespace(first_token, *level.max_buf);

                uint64_t used = 0;
                if (!level.current_path.empty())
                {
                    /// v2: read `memory.current` for the same level, so sibling
                    /// consumption inside an ancestor counts against that ancestor's budget.
                    if (!level.current_buf)
                        level.current_buf = std::make_unique<ReadBufferFromFile>(level.current_path);
                    else
                        level.current_buf->rewind();
                    readIntText(used, *level.current_buf);

                    /// `memory.current` includes reclaimable page cache and reclaimable slab,
                    /// which the kernel frees under pressure before OOM-killing. Counting them
                    /// as usage would shrink the headroom on a read-heavy server with a warm
                    /// page cache (`memory.current` close to `memory.max`) and could make
                    /// ClickHouse throw `MEMORY_LIMIT_EXCEEDED` even though most of that memory
                    /// is reclaimable. Subtract the level's own reclaimable bytes so the
                    /// headroom mirrors the host-wide `MemAvailable` path. `resident` (the
                    /// formula's baseline) likewise excludes reclaimable memory, so on a
                    /// dedicated cgroup `resident + available` converges to `memory.max`.
                    if (!level.stat_path.empty())
                    {
                        if (!level.stat_buf)
                            level.stat_buf = std::make_unique<ReadBufferFromFile>(level.stat_path);
                        else
                            level.stat_buf->rewind();
                        uint64_t reclaimable = MemoryWorkerHelpers::reclaimableFromCgroupV2Stat(*level.stat_buf);
                        used = (used > reclaimable) ? (used - reclaimable) : 0;
                    }
                }
                else
                {
                    /// v1: the only level is the leaf cgroup; use the same usage source as
                    /// `cgroups_reader`. v1 does not traverse the hierarchy.
                    /// `cgroups_reader->readMemoryUsage` already excludes reclaimable memory
                    /// (it sums anon + sock + non-reclaimable kernel), so no further adjustment
                    /// is needed here.
                    used = cgroups_reader->readMemoryUsage();
                }

                auto decision = MemoryWorkerHelpers::decideCgroupLevelAvailability(first_token, used, host_memory_bytes);
                if (decision.kind == MemoryWorkerHelpers::CgroupLevelKind::Finite)
                {
                    min_available = std::min(min_available, decision.available);
                    any_finite = true;
                }
            }
            catch (...)
            {
                any_read_failure = true;
                /// Drop the (possibly corrupt) descriptors so the next tick reopens cleanly.
                level.max_buf.reset();
                level.current_buf.reset();
                level.stat_buf.reset();
                if (!std::exchange(cgroup_memory_max_warnings_printed, true))
                    tryLogCurrentException(log, "Cannot read cgroup memory limit/current");
            }
        }
        /// Fail-close on any per-level read failure. If even one ancestor's
        /// `memory.max`/`memory.current` could not be read, the omitted level may
        /// have been more restrictive than the levels we observed, so `min_available`
        /// over only the successful subset can overestimate the real headroom.
        /// Falling through to host-wide `/proc/meminfo` would compound the problem
        /// on containerized deployments, where the host's free memory can be far
        /// above the cgroup budget, and using it as the headroom estimate can let
        /// `total_memory_tracker` grow past the cgroup limit and trigger a cgroup
        /// OOM kill. Skip the adjustment this tick; the worker will retry next tick.
        if (any_read_failure)
            return std::nullopt;
        if (any_finite)
        {
            /// `min_available == 0` is a real "at or over the binding limit" signal,
            /// not a read failure. The caller's `used + safety_margin` clamp will keep
            /// the dynamic limit from strangling in-flight queries, while still
            /// shrinking the budget at the highest-pressure point.
            return min_available;
        }
    }
#endif
    return readSystemAvailableMemory();
}

std::optional<uint64_t> MemoryWorker::readSystemAvailableMemory()
{
#if defined(OS_LINUX)
    static constexpr std::string_view path = "/proc/meminfo";

    try
    {
        if (!meminfo_buf)
            meminfo_buf = std::make_unique<ReadBufferFromFile>(std::string{path});
        meminfo_buf->rewind();

        while (!meminfo_buf->eof())
        {
            std::string name;
            readStringUntilWhitespace(name, *meminfo_buf);
            skipWhitespaceIfAny(*meminfo_buf, true);

            uint64_t kb = 0;
            readIntText(kb, *meminfo_buf);

            if (name == "MemAvailable:")
                return kb * 1024ULL;

            skipToNextLineOrEOF(*meminfo_buf);
        }

        if (!std::exchange(meminfo_warnings_printed, true))
            LOG_ERROR(log, "Cannot find 'MemAvailable' in '{}'", path);
        return std::nullopt;
    }
    catch (...)
    {
        if (!std::exchange(meminfo_warnings_printed, true))
            tryLogCurrentException(log, fmt::format("Cannot read '{}'", path));
        /// Reopen on next attempt in case the descriptor became unusable.
        meminfo_buf.reset();
        return std::nullopt;
    }
#else
    return std::nullopt;
#endif
}

void MemoryWorker::updateResidentMemoryThread()
{
    DB::setThreadName(ThreadName::MEMORY_WORKER);

    /// Set the biggest priority for this thread to avoid drift
    /// under the CPU starvation.
    OSThreadNiceValue::set(-20);

    std::chrono::milliseconds chrono_period_ms{rss_update_period_ms};
    bool first_run = true;
    /// Resident memory observed on the previous iteration, to compute the last-interval
    /// growth for the speculative reservation below. Initialized on the first iteration
    /// (speculation is skipped there).
    Int64 prev_resident = 0;
    std::unique_lock rss_update_lock(rss_update_mutex);

#if USE_JEMALLOC
    /// First time we switched the state of purging dirty pages (purging -> not purging OR not purging -> purging)
    bool purging_dirty_pages = false;
    std::chrono::milliseconds purge_state_change_time_ms{0};
#endif

    while (true)
    {
#if USE_JEMALLOC
        bool tick_failed = false;
        size_t dirty_bytes_left = 0;
        size_t dirty_bytes_at_measurement = 0;
#endif
        try
        {
#if USE_JEMALLOC
            rss_update_cv.wait_for(rss_update_lock, chrono_period_ms, [this] { return shutdown || release_freed_pages_requested; });
#else
            rss_update_cv.wait_for(rss_update_lock, chrono_period_ms, [this] { return shutdown; });
#endif
            if (shutdown)
                return;

            Stopwatch total_watch;

            bool cgroups_reopened = false;
#if defined(OS_LINUX)
            static constexpr std::chrono::milliseconds cgroups_v2_lookup_period{1000};
            if (cgroups_v2_lookup
                && (cgroups_v2_lookup->reopen || getCurrentTimeMs() - cgroups_v2_lookup->time >= cgroups_v2_lookup_period))
            {
                cgroups_v2_lookup->time = getCurrentTimeMs();
                cgroups_reopened = lookUpCgroupsV2MemoryFiles();
            }
#endif

#if USE_JEMALLOC
            /// Purge before measuring, so that this tick corrects the tracker without the freed pages.
            if (keepsFreedPagesBriefly())
            {
                const auto running_queries = CurrentMetrics::get(CurrentMetrics::Query);
                if (std::exchange(release_freed_pages_requested, false) || running_queries == 0)
                    dirty_bytes_left = purgeFreedPagesOnLowMemorySystem();
                else
                {
                    epoch_mib.setValue(0);
                    dirty_bytes_left = pdirty_mib.getValue() * page_size;
                }

                /// Pages freed by one query count against the limit of the others: keep them only while at most one query runs.
                const bool concurrent = running_queries > 1;
                if (concurrent_queries.exchange(concurrent, std::memory_order_relaxed) != concurrent)
                    purge_dirty_pages_cv.notify_all();
            }
#endif

#if USE_JEMALLOC
            const Int64 tracked_at_measurement = total_memory_tracker.get();
#endif
            const MemoryUsage memory_usage = getMemoryUsage(first_run);
#if USE_JEMALLOC
            /// Pages freed after the sample above are measured too; `getMemoryUsage` refreshed the statistics.
            if (keepsFreedPagesBriefly())
                dirty_bytes_at_measurement = std::max<size_t>(dirty_bytes_left, pdirty_mib.getValue() * page_size);
#endif

            /// Speculatively reserve growth headroom on top of the observed RSS.
            /// `resident - prev_resident` is how much RSS actually grew during the last tick;
            /// on the assumption that the next interval may grow by the same amount, with the
            /// default `ratio = 1.0` we reserve one full growth delta of headroom, so
            /// `MemoryTracker::allocImpl` will throw `MEMORY_LIMIT_EXCEEDED` (via the global
            /// `will_be_rss > current_hard_limit` branch) before the kernel OOM-killer closes
            /// the gap.
            /// The reservation is additionally capped by `resident - tracked`, the part of RSS
            /// the global tracker does not see: growth that has already flowed into the tracker
            /// is handled by the ordinary `will_be > current_hard_limit` check, so reserving for
            /// it would only make the limit fire needlessly early on fully-tracked workloads.
            /// Note that the *cumulative* gap `resident - tracked` must not be used as the
            /// reservation itself: on a long-running server, jemalloc page retention and
            /// fragmentation make that gap structurally large (gigabytes) even when nothing is
            /// growing. In particular, right after a large query frees its memory, `tracked`
            /// collapses while `resident` stays high, so reserving the whole gap pins the
            /// published `rss` at the hard limit and unrelated small allocations get false
            /// `MEMORY_LIMIT_EXCEEDED` until a later tick republishes a sane value (this was
            /// breaking queries in the performance-comparison CI).
            /// `ratio = 0` disables the speculation (`rss = resident`); sanitizer builds
            /// default to `0` (computed at compile time in
            /// `getDefaultMemoryWorkerRssSpeculativeReserveRatio`) because shadow-memory
            /// overhead dominates the `resident - tracked` gap there.
            /// Skip speculation on the very first run: there is no previous interval to
            /// extrapolate from.
            Int64 speculative_rss = memory_usage.resident;
            /// Speculation only influences the global hard-limit check in
            /// `MemoryTracker::allocImpl` (the `will_be_rss > current_hard_limit` branch),
            /// so it is only meaningful when a global hard limit is configured. When the
            /// hard limit is `0` (unlimited) we skip speculation entirely: biasing `rss`
            /// upward would change no limit decision and could only publish a misleadingly
            /// large value.
            const Int64 current_hard_limit = total_memory_tracker.getHardLimit();
            /// After a reopen `prev_resident` was read from another cgroup or source, so the difference is not growth.
            if (!first_run && !cgroups_reopened && rss_speculative_reserve_ratio > 0.0 && current_hard_limit > 0)
            {
                /// `total_memory_tracker.get()` can legitimately go negative (the lazy
                /// correction below handles this via `MemoryTracker::updateAllocated`).
                /// That correction runs *after* this branch, so if we used the raw
                /// value here a transiently-negative tracker would make `delta` larger
                /// than `resident` and push the speculative `rss` arbitrarily far above
                /// real resident, triggering false `MEMORY_LIMIT_EXCEEDED` decisions in
                /// `MemoryTracker::allocImpl`. Clamp `tracked` to `0` first.
                Int64 tracked = std::max<Int64>(0, total_memory_tracker.get());
                Int64 delta = std::min(memory_usage.resident - prev_resident, memory_usage.resident - tracked);
                /// Speculate only while real `resident` is still below the hard limit.
                /// Once `resident >= current_hard_limit`, any positive allocation already
                /// trips the `will_be_rss > current_hard_limit` branch in
                /// `MemoryTracker::allocImpl`, so there is nothing left to reserve.
                if (delta > 0 && memory_usage.resident < current_hard_limit)
                {
                    /// The reservation can be at most `current_hard_limit - resident`:
                    /// reserving beyond the hard limit gains no early-throw power (any
                    /// positive allocation already trips the limit once the published RSS
                    /// reaches it). Capping the reservation *before* adding it to `resident`
                    /// also guarantees the signed `Int64` addition cannot overflow, even
                    /// with a very large configured ratio.
                    const Int64 headroom = current_hard_limit - memory_usage.resident;
                    double reserve_double = static_cast<double>(delta) * rss_speculative_reserve_ratio;
                    Int64 reserve = (reserve_double >= static_cast<double>(headroom))
                        ? headroom
                        : static_cast<Int64>(reserve_double);
                    speculative_rss += reserve;
                }
            }
            prev_resident = memory_usage.resident;
            MemoryTracker::updateRSS(speculative_rss);

            if (page_cache)
                page_cache->autoResize(std::max(memory_usage.resident, total_memory_tracker.get()), total_memory_tracker.getHardLimit());

            if (auto cache = getReleasableCache())
                cache->autoResize(std::max(memory_usage.resident, total_memory_tracker.get()), total_memory_tracker.getHardLimit());

#if USE_JEMALLOC
            const auto memory_tracker_limit = total_memory_tracker.getHardLimit();
            const auto purge_total_memory_threshold = static_cast<double>(memory_tracker_limit) * purge_total_memory_threshold_ratio;
            const auto purge_dirty_pages_threshold = static_cast<double>(memory_tracker_limit) * purge_dirty_pages_threshold_ratio;

            const bool needs_purge
                = (purge_total_memory_threshold_ratio > 0 && static_cast<double>(memory_usage.resident) > purge_total_memory_threshold)
                || (purge_dirty_pages_threshold_ratio > 0
                    && static_cast<double>(pdirty_mib.getValue() * page_size) > purge_dirty_pages_threshold);

            auto current_decay_state = decay_state.load(std::memory_order_relaxed);
            if (needs_purge)
            {
                bool notify_purge = false;
                if (decay_adjustment_period_ms.count() > 0)
                {
                    if (!std::exchange(purging_dirty_pages, true))
                    {
                        /// Transitioned into purging state, record the time
                        purge_state_change_time_ms = getCurrentTimeMs();
                    }
                    else if (
                        (getCurrentTimeMs() - purge_state_change_time_ms >= decay_adjustment_period_ms)
                        && current_decay_state == MemoryWorker::DecayState::Enabled)
                    {
                        /// Sustained memory pressure - request disabling decay
                        MemoryWorker::DecayState expected = MemoryWorker::DecayState::Enabled;
                        notify_purge |= decay_state.compare_exchange_strong(
                            expected, MemoryWorker::DecayState::DisableRequested, std::memory_order_relaxed);
                    }
                }

                if (current_decay_state != MemoryWorker::DecayState::Disabled)
                {
                    /// Trigger immediate purge if decay is not yet disabled
                    bool expected_purge_dirty_pages = false;
                    notify_purge |= purge_dirty_pages.compare_exchange_strong(expected_purge_dirty_pages, true, std::memory_order_relaxed);
                }

                if (notify_purge)
                    purge_dirty_pages_cv.notify_all();
            }
            else if (decay_adjustment_period_ms.count() > 0)
            {
                if (std::exchange(purging_dirty_pages, false))
                {
                    /// Transitioned out of purging state, record the time
                    purge_state_change_time_ms = getCurrentTimeMs();
                }
                else if (
                    (getCurrentTimeMs() - purge_state_change_time_ms >= decay_adjustment_period_ms)
                    && current_decay_state == MemoryWorker::DecayState::Disabled)
                {
                    /// Sustained normal conditions - request enabling decay
                    MemoryWorker::DecayState expected = MemoryWorker::DecayState::Disabled;
                    if (decay_state.compare_exchange_strong(expected, MemoryWorker::DecayState::EnableRequested, std::memory_order_relaxed))
                    {
                        purge_dirty_pages_cv.notify_all();
                    }
                }
            }
#endif

#if USE_JEMALLOC
            /// No floor while the tracker is corrected, so that a reader of the corrected tracker never sees an older floor.
            const bool publish_release_floor = correct_tracker && keepsFreedPagesBriefly();
            Int64 freed_since_measurement = 0;
            if (publish_release_floor)
            {
                release_freed_pages_floor.store(std::numeric_limits<Int64>::max(), std::memory_order_relaxed);
                std::atomic_thread_fence(std::memory_order_release);
                freed_since_measurement = std::max<Int64>(0, tracked_at_measurement - total_memory_tracker.get());
            }
#endif

            /// Re-baseline the global memory tracker from the amount of live allocations (jemalloc's `stats.allocated`,
            /// or sanitizer allocator bytes in sanitizer builds) when:
            ///  - it's a first run of MemoryWorker (MemoryTracker could've missed some allocation before its initialization)
            ///  - MemoryTracker stores a negative value (memory allocated before its initialization was freed later)
            /// These are one-shot corrections: the tracker keeps accumulating allocations and frees on top of the
            /// corrected value and nothing lowers it afterwards, so the value must be the amount of live allocations,
            /// which is what the tracker counts. It must not be `resident`: right after a large query finishes,
            /// `resident` stays close to the query's peak until jemalloc purges the freed pages, so correcting to it
            /// would pin the tracker at that peak and every allocation would fail with `MEMORY_LIMIT_EXCEEDED`
            /// until the hard limit rises above it (https://github.com/ClickHouse/ClickHouse/issues/117681).
            /// `correct_tracker` is different: it re-applies `memory_usage.allocated` on every tick, so it cannot get stuck.
            /// Builds without jemalloc and without a sanitizer (e.g. `ENABLE_JEMALLOC=0`, LoongArch) have no counter
            /// of live allocations, `memory_usage.allocated` is `resident` there, so the one-shot correction to it
            /// is disabled: the first run does not re-baseline the tracker (memory may have been allocated and freed
            /// during the first `rss_update_period_ms`), and a negative tracker is reset to zero.
            ///
            /// When the tracker is not corrected on this tick, refresh `MemoryTrackingUncorrected`
            /// anyway, so that the metric stays a snapshot of the plain counter that is at most
            /// one tick old in both modes.
#if USE_JEMALLOC || defined(ADDRESS_SANITIZER) || defined(THREAD_SANITIZER) || defined(MEMORY_SANITIZER)
            const bool rebaseline_tracker = first_run || total_memory_tracker.get() < 0;
#else
            const bool rebaseline_tracker = total_memory_tracker.get() < 0;
#endif
            if (rebaseline_tracker) [[unlikely]]
            {
#if defined(ADDRESS_SANITIZER) || defined(THREAD_SANITIZER) || defined(MEMORY_SANITIZER)
                /// The sanitizer allocator bytes take precedence, like in `getMemoryUsage`: the tracker follows that allocator.
                MemoryTracker::updateAllocated(memory_usage.allocated, /*log_change=*/true);
#elif USE_JEMALLOC
                MemoryTracker::updateAllocated(getJemallocAllocated(), /*log_change=*/true);
#else
                MemoryTracker::updateAllocated(0, /*log_change=*/true);
#endif
            }
            else if (correct_tracker)
                MemoryTracker::updateAllocated(memory_usage.allocated, /*log_change=*/false);
            else
                MemoryTracker::updateUncorrected();
#if USE_JEMALLOC
            /// The corrected tracker over-counts by `counted`. Until it drops by the rest of `low_memory_purge_min_bytes`, the
            /// dirty pages stay below that too, assuming freed pages are reused before new ones are faulted in.
            if (publish_release_floor)
            {
                const size_t counted = dirty_bytes_at_measurement + static_cast<size_t>(freed_since_measurement);
                if (counted <= low_memory_purge_min_bytes)
                    release_freed_pages_floor.store(
                        memory_usage.allocated - static_cast<Int64>(low_memory_purge_min_bytes - counted), std::memory_order_release);
            }
#endif

            /// Capture the settings generation before reading ratio/ceiling. We re-read
            /// it just before `setHardLimit` and skip the write if a reload happened
            /// concurrently — otherwise the worker could overwrite the value the reload
            /// just installed with one computed from the old ratio.
            const uint64_t gen_before = settings_generation.load(std::memory_order_acquire);
            const double ratio = dynamic_hard_limit_ratio.load(std::memory_order_relaxed);
            if (ratio > 0.0)
            {
                /// Suppress the adjustment until the server has had a chance to call
                /// `setDynamicHardLimitSettings`. Otherwise we'd inflate the hard limit during
                /// the brief window between `MemoryWorker::start` and the first config
                /// reload that computes `max_server_memory_usage`.
                Int64 ceiling = external_hard_limit.load(std::memory_order_relaxed);
                if (ceiling >= 0)
                {
                    /// Distinguish "couldn't read the metric" (`nullopt`, skip this tick) from
                    /// "metric is genuinely zero" (`0`, real high-pressure signal). Skipping
                    /// on `0` would keep the previous (larger) hard limit in place exactly
                    /// when ClickHouse should be shrinking its budget the most.
                    std::optional<uint64_t> available_opt = readAvailableForDynamicLimit();
                    if (available_opt)
                    {
                        uint64_t available = *available_opt;
                        /// Use `resident` (jemalloc RSS or cgroup `memory.current`) as the baseline
                        /// of "memory we already own", not the MemoryTracker counter. The tracker
                        /// only counts allocations it sees through `Allocator`; jemalloc-internal
                        /// fragmentation, mmap'd pages, page cache, and any untracked allocation
                        /// are excluded. Under load `tracked` can be orders of magnitude smaller
                        /// than the actual RSS, which makes `(tracked + available) * ratio` compute
                        /// a hard limit close to current RSS and reject every subsequent allocation.
                        Int64 used = std::max<Int64>(0, memory_usage.resident);
                        /// `used + available` is the upper bound of memory we could potentially own:
                        /// what we already use plus what is still free in our cgroup (or on the host).
                        /// Scaling by `ratio < 1` leaves headroom for other processes on the host.
                        auto new_hard_limit = static_cast<Int64>(
                            static_cast<double>(static_cast<uint64_t>(used) + available) * ratio);

                        /// Under high memory pressure the formula can produce `new_hard_limit <= used`.
                        /// Setting the hard limit at or below current RSS would reject every new
                        /// allocation and break in-flight queries — the server cannot release memory
                        /// instantly. But skipping the tick entirely would leave the previous (often
                        /// much larger) hard limit in place, defeating the whole point of dynamic
                        /// adjustment: that ClickHouse should *shrink* its budget when free memory
                        /// is gone, so co-located processes are not killed.
                        ///
                        /// Clamp instead of skipping: keep a small safety margin above `used` so
                        /// queries can still allocate between ticks, but still apply the shrink so
                        /// subsequent allocations are throttled.
                        static constexpr Int64 safety_margin = 64ll * 1024 * 1024;
                        new_hard_limit = std::max(new_hard_limit, used + safety_margin);

                        /// Never exceed the configured `max_server_memory_usage`. The dynamic
                        /// adjustment may only shrink the budget further, not raise it above the
                        /// explicit user setting. This must come *after* the `used + margin` floor:
                        /// if we are already over `ceiling`, we cannot shrink to below `used`
                        /// without strangling our own queries, but we still must not exceed `ceiling`.
                        if (ceiling > 0)
                            new_hard_limit = std::min(new_hard_limit, ceiling);

                        /// Renamed from `current_hard_limit` to avoid shadowing the
                        /// `current_hard_limit` the speculative-reserve block reads earlier in
                        /// `updateResidentMemoryThread` (`-Wshadow`/`-Werror`); no behavior change.
                        Int64 installed_hard_limit = total_memory_tracker.getHardLimit();

                        /// Only adjust when the change is large enough to matter. `resident` and
                        /// `available` jitter by a few MiB on every tick (every ~50ms), so testing
                        /// for exact inequality would recompute and re-apply a hard limit that differs
                        /// by a negligible amount on almost every tick — flooding the log with
                        /// "Adjusting ... from 89.98 GiB to 89.98 GiB" lines and calling `setHardLimit`
                        /// dozens of times per second to no practical effect. Require the change to
                        /// exceed a small fraction of the current limit before acting; a genuine
                        /// memory-pressure shift moves the limit by far more than this, so the dynamic
                        /// adjustment still reacts promptly when it actually needs to.
                        static constexpr double min_change_ratio = 0.01; /// 1%
                        const Int64 change_threshold = static_cast<Int64>(
                            static_cast<double>(std::max<Int64>(0, installed_hard_limit)) * min_change_ratio);
                        const Int64 limit_change = new_hard_limit > installed_hard_limit
                            ? new_hard_limit - installed_hard_limit
                            : installed_hard_limit - new_hard_limit;
                        if (limit_change > change_threshold)
                        {
                            /// Defeat the reload race: take the apply mutex and re-check the
                            /// generation under it. If a concurrent `setDynamicHardLimitSettings`
                            /// already installed its own value, the generation will have changed
                            /// and we skip the write so the reload's value persists. The mutex
                            /// also rules out a TOCTOU window between the check and the apply.
                            std::lock_guard apply_lock(dynamic_hard_limit_apply_mutex);
                            if (settings_generation.load(std::memory_order_acquire) == gen_before)
                            {
                                LOG_TRACE(
                                    log,
                                    "Adjusting total memory hard limit from {} to {} (resident: {}, available: {}, ceiling: {}, ratio: {})",
                                    formatReadableSizeWithBinarySuffix(installed_hard_limit),
                                    formatReadableSizeWithBinarySuffix(new_hard_limit),
                                    formatReadableSizeWithBinarySuffix(used),
                                    formatReadableSizeWithBinarySuffix(available),
                                    formatReadableSizeWithBinarySuffix(ceiling),
                                    ratio);
                                total_memory_tracker.setHardLimit(new_hard_limit);
                            }
                        }
                    }
                }
            }

            ProfileEvents::increment(ProfileEvents::MemoryWorkerRun);
            ProfileEvents::increment(ProfileEvents::MemoryWorkerRunElapsedMicroseconds, total_watch.elapsedMicroseconds());
            first_run = false;
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to update resident memory");
#if defined(OS_LINUX)
            if (cgroups_v2_lookup)
                cgroups_v2_lookup->reopen = true;
#endif
#if USE_JEMALLOC
            tick_failed = true;
#endif
        }

#if USE_JEMALLOC
        last_tick_failed = tick_failed;
        last_tick_dirty_bytes_left = dirty_bytes_left;
        if (!tick_failed)
            dirty_bytes_at_correction = dirty_bytes_at_measurement;
        ++completed_ticks;
        tick_done_cv.notify_all();
#endif
    }
}

#if USE_JEMALLOC
void MemoryWorker::setDirtyDecayForAllArenas(size_t decay_ms)
{
    try
    {
        /// First, set the default for any NEW arenas that get created
        Jemalloc::setValue("arenas.dirty_decay_ms", decay_ms);

        /// Now update all EXISTING arenas
        /// Query how many arenas currently exist
        unsigned narenas = 0;
        if (!Jemalloc::tryGetValue("arenas.narenas", narenas))
        {
            LOG_TRACE(log, "jemalloc mallctl arenas.narenas unavailable; skipping per-arena dirty_decay_ms update");
            return;
        }

        /// Iterate through each arena and set its dirty_decay_ms
        for (unsigned i = 0; i < narenas; ++i)
        {
            std::string arena_path = fmt::format("arena.{}.dirty_decay_ms", i);

            try
            {
                Jemalloc::setValue(arena_path.c_str(), decay_ms);
            }
            catch (...) // Ok: some arenas might not exist or be accessible, skip them
            {
                /// Some arenas might not exist or be accessible, skip them
                LOG_TRACE(log, "Failed to set dirty_decay_ms for arena {}", i);
            }
        }
    }
    catch (...) // Ok: jemalloc arena config is best-effort
    {
        tryLogCurrentException(log, "Failed to set dirty_decay_ms");
    }
}

size_t MemoryWorker::purgeFreedPagesOnLowMemorySystem()
{
    epoch_mib.setValue(0);
    const size_t dirty_bytes = pdirty_mib.getValue() * page_size;
    if (dirty_bytes <= low_memory_purge_min_bytes)
        return dirty_bytes;

    Stopwatch purge_watch;
    purge_mib.run();
    ProfileEvents::increment(ProfileEvents::MemoryAllocatorPurge);
    ProfileEvents::increment(ProfileEvents::MemoryAllocatorPurgeTimeMicroseconds, purge_watch.elapsedMicroseconds());

    /// A purge skips an arena whose decay is running.
    epoch_mib.setValue(0);
    return pdirty_mib.getValue() * page_size;
}

void MemoryWorker::purgeDirtyPagesThread()
{
    /// Instead of having completely separate logic for purging dirty pages,
    /// we rely on the main thread to notify us when we need to purge dirty pages.
    /// We do it to avoid reading RSS value in both threads. Even though they are fairly
    /// fast, they are still not free.
    /// So we keep the work of reading current RSS in one thread which allows us to keep the low period time for it.
    DB::setThreadName(ThreadName::MEMORY_WORKER);

    std::unique_lock purge_dirty_pages_lock(purge_dirty_pages_mutex);

    uint64_t default_dirty_decay_ms = dirty_decay_ms_mib.getValue();
    LOG_INFO(log, "Default dirty pages decay period: {}ms", default_dirty_decay_ms);

    /// On low-memory systems (< 4 GiB), shorten or disable jemalloc dirty page retention to prevent RSS inflation.
    auto low_memory_dirty_decay_ms = getLowMemoryDirtyDecayMs();
    if (low_memory_dirty_decay_ms && default_dirty_decay_ms > *low_memory_dirty_decay_ms)
    {
        LOG_INFO(log, "Low memory system detected ({}). Setting dirty_decay_ms={}",
            formatReadableSizeWithBinarySuffix(getMemoryAmount()), *low_memory_dirty_decay_ms);
        setDirtyDecayForAllArenas(*low_memory_dirty_decay_ms);
        default_dirty_decay_ms = *low_memory_dirty_decay_ms;
    }

    uint64_t current_dirty_decay_ms = default_dirty_decay_ms;
    auto wanted_dirty_decay_ms = [&] { return concurrent_queries.load(std::memory_order_relaxed) ? 0 : default_dirty_decay_ms; };

    while (true)
    {
        try
        {
            /// We add timeout of 1 second to protect against rare race condition where
            /// signal could be missed leading to this thread being suck forever.
            /// We cannot use mutex in RSS update thread because we want to keep them independent,
            /// i.e. purging dirty pages should not block RSS update.
            purge_dirty_pages_cv.wait_for(
                purge_dirty_pages_lock,
                std::chrono::seconds(1),
                [&]
                {
                    auto state = decay_state.load(std::memory_order_relaxed);
                    return shutdown || purge_dirty_pages.load(std::memory_order_relaxed)
                        || state == MemoryWorker::DecayState::DisableRequested || state == MemoryWorker::DecayState::EnableRequested
                        || (state == MemoryWorker::DecayState::Enabled && wanted_dirty_decay_ms() != current_dirty_decay_ms);
                });

            if (shutdown)
                return;

            /// Handle decay state transitions
            auto current_state = decay_state.load(std::memory_order_relaxed);
            if (current_state == MemoryWorker::DecayState::DisableRequested)
            {
                LOG_INFO(
                    log,
                    "Setting jemalloc's dirty pages decay period to 0ms (disabling automatic decay) because of high memory usage for a "
                    "longer "
                    "period of time (> {}ms). This should provide server with more memory but it could negatively impact the performance",
                    decay_adjustment_period_ms.count());
                setDirtyDecayForAllArenas(0);
                current_dirty_decay_ms = 0;
                decay_state.store(MemoryWorker::DecayState::Disabled, std::memory_order_relaxed);
            }
            else if (current_state == MemoryWorker::DecayState::EnableRequested)
            {
                LOG_INFO(
                    log,
                    "Setting jemalloc's dirty pages decay period to {}ms (re-enabling automatic decay). Server has been operating with "
                    "normal "
                    "memory usage for at least {}ms",
                    default_dirty_decay_ms,
                    decay_adjustment_period_ms.count());
                setDirtyDecayForAllArenas(default_dirty_decay_ms);
                current_dirty_decay_ms = default_dirty_decay_ms;
                decay_state.store(MemoryWorker::DecayState::Enabled, std::memory_order_relaxed);
            }

            if (decay_state.load(std::memory_order_relaxed) == MemoryWorker::DecayState::Enabled
                && wanted_dirty_decay_ms() != current_dirty_decay_ms)
            {
                current_dirty_decay_ms = wanted_dirty_decay_ms();
                setDirtyDecayForAllArenas(current_dirty_decay_ms);
            }

            bool is_purge_enabled = true;
            if (!purge_dirty_pages.compare_exchange_strong(is_purge_enabled, false, std::memory_order_relaxed))
                continue;

            Stopwatch purge_watch;
            purge_mib.run();
            ProfileEvents::increment(ProfileEvents::MemoryAllocatorPurge);
            ProfileEvents::increment(ProfileEvents::MemoryAllocatorPurgeTimeMicroseconds, purge_watch.elapsedMicroseconds());
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to purge dirty pages");
        }
    }
}
#endif

}
