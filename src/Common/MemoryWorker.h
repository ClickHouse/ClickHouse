#pragma once

#include <Common/CgroupsMemoryUsageObserver.h>
#include <Common/ThreadPool.h>
#include <Common/Jemalloc.h>
#include <Common/MemoryStatisticsOS.h>
#include <Common/PageCache.h>
#include <Common/IMemoryReleasableCache.h>
#include <IO/ReadBufferFromFile.h>

#include <atomic>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string_view>

namespace DB
{

/// Result of the combined read of the usage value and the inactive-file statistic.
/// `inactive_file` is empty when the kernel does not expose the corresponding key
/// (`inactive_file` on cgroup v2, `total_inactive_file` on cgroup v1) in `memory.stat`:
/// an absent statistic must not be reported as a real zero.
struct CgroupsMemoryUsageAndInactive
{
    uint64_t usage = 0;
    std::optional<uint64_t> inactive_file;
};

/// Result of the best-effort combined read used by the asynchronous metrics: the usage value is
/// always present, while `inactive_file` is empty if the inactive-file fields could not be parsed
/// or are not present in `memory.stat` at all.
struct CgroupsMemoryUsageAndOptionalInactive
{
    uint64_t usage = 0;
    std::optional<uint64_t> inactive_file;
};

struct ICgroupsReader
{
    enum class CgroupsVersion : uint8_t
    {
        V1,
        V2
    };

#if defined(OS_LINUX)
    static std::shared_ptr<ICgroupsReader>
    createCgroupsReader(ICgroupsReader::CgroupsVersion version, const std::filesystem::path & cgroup_path);

    /// Return <path, version>
    static std::pair<std::string, CgroupsVersion> getCgroupsPath();
#endif

    virtual ~ICgroupsReader() = default;

    virtual uint64_t readMemoryUsage() = 0;

    virtual CgroupsMemoryUsageAndInactive readMemoryUsageAndInactiveFile() = 0;

    /// Combined read for the asynchronous metrics (`CGroupMemoryUsed` etc. plus the newer
    /// `CGroupMemoryInactiveFile`). Parses `memory.stat` once via `readMemoryUsageAndInactiveFile`
    /// in the common case. A failure to parse the inactive-file fields must not suppress the
    /// pre-existing usage-based metrics for the update cycle, so on failure the usage is re-read
    /// via the usage-only `readMemoryUsage` path (which does not depend on those fields) and
    /// `inactive_file` is left empty. Only a failure of the usage path itself propagates.
    CgroupsMemoryUsageAndOptionalInactive readMemoryUsageAndOptionalInactiveFile();

    virtual std::string dumpAllStats() = 0;
};

#if defined(OS_LINUX)
/// Pure decision helper for the dynamic hard-limit headroom computation, factored out of
/// `MemoryWorker::readAvailableForDynamicLimit` so the cgroup decision matrix is unit-testable.
namespace MemoryWorkerHelpers
{
    enum class CgroupLevelKind : uint8_t
    {
        /// No finite limit at this level: the cgroup v2 `"max"` token, an unparseable or
        /// zero value, or the cgroup v1 "no limit" sentinel (a value `>= host RAM`). Such a
        /// level imposes no cap and does not contribute to the headroom minimum.
        Unbounded,
        /// A real finite limit; `available` is meaningful (`max(0, limit - used)`).
        Finite,
    };

    struct CgroupLevelAvailability
    {
        CgroupLevelKind kind = CgroupLevelKind::Unbounded;
        uint64_t available = 0;
    };

    /// Decide a single cgroup level's contribution from the raw first token of its
    /// `memory.max` (cgroup v2) / `memory.limit_in_bytes` (cgroup v1) file and the level's
    /// current usage. `host_memory_bytes` filters the cgroup v1 "no limit" sentinel
    /// (`PAGE_COUNTER_MAX`, ~2^63): any value `>= host_memory_bytes` is treated as unbounded.
    /// A `host_memory_bytes` of `0` disables that filter.
    ///
    /// `used` is expected to already exclude reclaimable memory (page cache, reclaimable
    /// slab): the headroom `max - used` then mirrors the kernel's `MemAvailable`, counting
    /// memory the kernel can reclaim under pressure as still-available. See
    /// `reclaimableFromCgroupV2Stat`, which `readAvailableForDynamicLimit` subtracts from the
    /// raw `memory.current` before calling this.
    CgroupLevelAvailability decideCgroupLevelAvailability(std::string_view max_token, uint64_t used, uint64_t host_memory_bytes);

    /// Sum the reclaimable memory reported in a cgroup v2 `memory.stat`: file-backed page
    /// cache (`active_file` + `inactive_file`) plus reclaimable slab (`slab_reclaimable`).
    /// These are exactly the categories the kernel frees under memory pressure before
    /// invoking the OOM killer, so subtracting them from `memory.current` yields a
    /// `MemAvailable`-like view of what the level actually owns. Missing keys count as `0`
    /// (older kernels), so the result degrades to a conservative (smaller) reclaimable sum.
    uint64_t reclaimableFromCgroupV2Stat(ReadBuffer & buf);
}
#endif

struct MemoryWorkerConfig
{
    uint64_t rss_update_period_ms = 0;
    double purge_dirty_pages_threshold_ratio = 0.0;
    double purge_total_memory_threshold_ratio = 0.0;
    bool correct_tracker = false;
    uint64_t decay_adjustment_period_ms = 0;
    bool use_cgroup = true;
    double rss_speculative_reserve_ratio = 0.0;
    double dynamic_hard_limit_ratio = 0.0;
};

/// Correct MemoryTracker based on external information (e.g. Cgroups or stats.resident from jemalloc)
/// The worker spawns a background thread which periodically reads current resident memory from the source,
/// whose value is sent to global MemoryTracker.
/// It can do additional things like purging jemalloc dirty pages if the current memory usage is higher than global hard limit.
class MemoryWorker
{
public:
    MemoryWorker(MemoryWorkerConfig config, std::shared_ptr<PageCache> page_cache_);

    /// Register (or, with nullptr, unregister) a cache to resize on every tick, see `releasable_cache`.
    void setReleasableCache(std::shared_ptr<IMemoryReleasableCache> cache);

    enum class MemoryUsageSource : uint8_t
    {
        None,
        Cgroups,
        Jemalloc,
        OS
    };

    /// Snapshot published by `MemoryWorker` on each tick to an optional pressure observer.
    struct PressureSnapshot
    {
        Int64 resident_bytes = 0;
        Int64 hard_limit_bytes = 0;
    };

    using PressureObserver = std::function<void(const PressureSnapshot &)>;

    /// Register a lightweight, non-blocking observer invoked at the end of each `MemoryWorker` tick.
    void setPressureObserver(PressureObserver observer);

    /// Unregister the observer. Blocks until any in-flight invocation finishes, so the caller
    /// can safely destroy resources referenced by the observer immediately after this returns.
    void clearPressureObserver();

    /// Request an asynchronous jemalloc dirty-page purge (no-op without jemalloc).
    void triggerPurge();

    [[nodiscard]] uint64_t getPeriodMs() const noexcept { return rss_update_period_ms; }

    MemoryUsageSource getSource();

    void start();

    /// Update the dynamic hard-limit settings from a config reload, and atomically apply
    /// `ceiling` as the new `total_memory_tracker` hard limit.
    ///   * `ceiling` is the configured `max_server_memory_usage` (after applying the ratio);
    ///     the dynamic adjustment may never set the hard limit above this. A value <= 0
    ///     disables the cap (i.e. unlimited).
    ///   * `ratio` is the `max_server_memory_usage_to_ram_ratio`; setting it to 0 disables
    ///     the dynamic adjustment entirely.
    ///
    /// The call is serialized with the worker's own `setHardLimit` via
    /// `dynamic_hard_limit_apply_mutex`, so a concurrent worker tick that computed a value
    /// against the old ratio cannot overwrite the freshly installed limit.
    ///
    /// Until this is called for the first time, the dynamic adjustment is suppressed, so
    /// the worker cannot inflate the hard limit before the server has had a chance to load
    /// its memory settings. Re-calling it on config reload keeps both values in sync.
    void setDynamicHardLimitSettings(Int64 ceiling, double ratio);

    ~MemoryWorker();
private:
    struct MemoryUsage
    {
        Int64 resident = 0;
        Int64 allocated = 0;
    };

    MemoryUsage getMemoryUsage(bool log_error);

#if USE_JEMALLOC
    /// The amount of live jemalloc allocations (`stats.allocated`) after refreshing the statistics epoch.
    /// Used to re-baseline the global `MemoryTracker`; it must be fresh regardless of the memory usage source.
    Int64 getJemallocAllocated();
#endif

    void updateResidentMemoryThread();

    ThreadFromGlobalPool update_resident_memory_thread;

    std::mutex rss_update_mutex;
    std::condition_variable rss_update_cv;

    std::mutex purge_dirty_pages_mutex;
    std::condition_variable purge_dirty_pages_cv;

    bool shutdown = false;

    LoggerPtr log;

    uint64_t rss_update_period_ms;

    bool correct_tracker = false;

    double purge_total_memory_threshold_ratio;
    double purge_dirty_pages_threshold_ratio;
    uint64_t page_size = 0;
    std::chrono::milliseconds decay_adjustment_period_ms{0};
    double rss_speculative_reserve_ratio = 0.0;

    /// Scaling factor the dynamic adjustment applies to `resident + available` to compute
    /// the new hard limit. Mirrors `max_server_memory_usage_to_ram_ratio` and is refreshed
    /// on each config reload via `setDynamicHardLimitSettings`. A value <= 0 disables the
    /// dynamic adjustment.
    std::atomic<double> dynamic_hard_limit_ratio{0.0};

    /// Ceiling for the dynamic hard limit, set by Server.cpp / LocalServer.cpp.
    /// Initial value -1 means "not configured yet"; the dynamic adjustment then skips this tick.
    std::atomic<Int64> external_hard_limit{-1};

    /// Amount of memory that may still be allocated by ClickHouse, used as input to the
    /// dynamic hard-limit formula. Prefers the cgroup view (`memory.max` minus the cgroup's
    /// `memory.current`-equivalent via `cgroups_reader`) when running in a cgroup with a
    /// finite limit; otherwise falls back to `/proc/meminfo`'s `MemAvailable`.
    ///
    /// Returns `std::nullopt` if no source could be read at all. A successful read returning
    /// `0` is a legitimate "fully under pressure" signal (cgroup at/over its limit, or
    /// `MemAvailable: 0`) and is distinct from a read failure: the dynamic limit must still
    /// shrink in that case rather than keep the previous (larger) value.
    std::optional<uint64_t> readAvailableForDynamicLimit();

    /// Reads `MemAvailable` from /proc/meminfo. Returns `std::nullopt` if the file can't be
    /// read or the field is missing; returns `0` if `MemAvailable` is genuinely `0`.
    /// The lazily-opened buffer is owned by `updateResidentMemoryThread`, which is the only caller.
    std::optional<uint64_t> readSystemAvailableMemory();
    std::unique_ptr<ReadBufferFromFile> meminfo_buf;
    [[maybe_unused]] bool meminfo_warnings_printed = false;

    /// Per-cgroup-level open files used to compute headroom. On cgroup v2, every ancestor
    /// cgroup up to the mount root has its own `memory.max` *and* `memory.current`, and
    /// any of them can be the binding limit. We pair each level's `memory.max` with the
    /// same level's `memory.current` so the computed `available_i = max_i - current_i`
    /// reflects sibling consumption inside an ancestor (otherwise the leaf's
    /// `memory.current` would undercount and we could exceed the ancestor's budget).
    /// We then take the minimum of `available_i` across the hierarchy.
    /// On cgroup v1 there is a single `memory.limit_in_bytes` for the leaf cgroup,
    /// and leaf usage comes from `cgroups_reader` (`current_buf` is left empty).
    /// `max_path`/`current_path` are retained so a level whose files exist but could not be
    /// opened at construction (or whose descriptor later became unusable) is *reopened* on a
    /// subsequent tick instead of being permanently dropped. Dropping a level silently would
    /// let `readAvailableForDynamicLimit` compute the headroom minimum from an incomplete set
    /// of ancestors and overestimate it when the dropped ancestor was the tighter one.
    /// `current_path` is empty on cgroup v1 (leaf usage comes from `cgroups_reader`).
    /// `stat_path` points at the same level's `memory.stat` (cgroup v2 only); it is read to
    /// subtract reclaimable page cache and slab from `memory.current`, so the level's headroom
    /// mirrors `MemAvailable` instead of counting warm page cache as usage. It is empty on
    /// cgroup v1, where leaf usage from `cgroups_reader` already excludes reclaimable memory.
    struct CgroupMemoryLevel
    {
        std::string max_path;
        std::string current_path;
        std::string stat_path;
        std::unique_ptr<ReadBufferFromFile> max_buf;
        std::unique_ptr<ReadBufferFromFile> current_buf;
        std::unique_ptr<ReadBufferFromFile> stat_buf;
    };
    std::vector<CgroupMemoryLevel> cgroup_memory_levels;
    [[maybe_unused]] bool cgroup_memory_max_warnings_printed = false;

#if defined(OS_LINUX)
    std::vector<CgroupMemoryLevel> openCgroupsV2MemoryLevels(const std::string & cgroup_path);

    /// The `memory` files of a cgroup v2 exist only while its parent enables the `memory` controller,
    /// so the nearest cgroup with `memory.current` can change at runtime. Engaged only for a cgroup v2 source.
    struct CgroupsV2Lookup
    {
        /// Where `cgroups_reader` and `cgroup_memory_levels` were opened; empty if no cgroup has `memory.current`.
        std::optional<std::string> dir;
        std::chrono::milliseconds time{0};
        /// A tick failed: reopen even if `dir` did not change, its files may have been removed and created again.
        bool reopen = false;
    };
    std::optional<CgroupsV2Lookup> cgroups_v2_lookup;

    /// Returns true if `cgroups_reader` was replaced.
    bool lookUpCgroupsV2MemoryFiles();
#endif

    /// Total host RAM, captured at construction. Used to filter out the cgroup v1
    /// "no limit" sentinel (`PAGE_COUNTER_MAX`, ~2^63), which is far larger than any
    /// real RAM amount. Treating it as finite would pin the dynamic limit to the
    /// startup ceiling on v1-unlimited hosts instead of tracking host `MemAvailable`.
    uint64_t host_memory_bytes = 0;

    /// Bumped by `setDynamicHardLimitSettings` after writing the new ratio/ceiling.
    /// The worker captures the generation when it starts a dynamic update tick, then
    /// re-checks under `dynamic_hard_limit_apply_mutex` before calling `setHardLimit`.
    /// If the generation changed while the tick was in flight, a config reload took
    /// effect concurrently and the tick's computed value would be stale, so we skip
    /// applying it.
    std::atomic<uint64_t> settings_generation{0};

    /// Serializes `total_memory_tracker.setHardLimit` between the worker's tick and
    /// `setDynamicHardLimitSettings`. Without it, a worker that observed the old
    /// generation could call `setHardLimit` after the reload installed its own value,
    /// overwriting it with a stale number computed against the old ratio.
    std::mutex dynamic_hard_limit_apply_mutex;

    MemoryUsageSource source{MemoryUsageSource::None};

    std::shared_ptr<ICgroupsReader> cgroups_reader;

#if HAS_MEMORY_STATISTICS_OS
    std::unique_ptr<MemoryStatisticsOS> os_memory_statistics;
#endif

    std::shared_ptr<PageCache> page_cache;

    /// Another cache that gives memory back on demand, resized on every tick like the page cache.
    /// Set after construction, once the cache exists. See `IMemoryReleasableCache`.
    std::mutex releasable_cache_mutex;
    std::shared_ptr<IMemoryReleasableCache> releasable_cache;
    std::shared_ptr<IMemoryReleasableCache> getReleasableCache();

    /// Optional decoupled observer notified on every `MemoryWorker` tick.
    /// Guarded by `pressure_observer_mutex` so `clearPressureObserver` guarantees no
    /// invocation can run after it returns; `has_pressure_observer` skips locking when disabled.
    std::atomic<bool> has_pressure_observer{false};
    std::mutex pressure_observer_mutex;
    PressureObserver pressure_observer;

#if USE_JEMALLOC
    void purgeDirtyPagesThread();
    void setDirtyDecayForAllArenas(size_t decay_ms);

    ThreadFromGlobalPool purge_dirty_pages_thread;

    /// State machine for dynamic dirty pages decay control
    enum class DecayState : uint8_t
    {
        Enabled,           /// Decay is enabled (normal operation)
        DisableRequested,  /// Update thread requests disabling decay due to sustained memory pressure
        Disabled,          /// Decay is disabled (aggressive memory reclaim mode)
        EnableRequested    /// Update thread requests enabling decay after sustained normal conditions
    };

    /// Used to notify the purging thread about actions to take
    std::atomic<bool> purge_dirty_pages = false;

    /// Current state of the decay control state machine
    std::atomic<DecayState> decay_state{DecayState::Enabled};

    Jemalloc::MibCache<uint64_t> epoch_mib{"epoch"};
    Jemalloc::MibCache<size_t> resident_mib{"stats.resident"};
    Jemalloc::MibCache<size_t> allocated_mib{"stats.allocated"};
    Jemalloc::MibCache<size_t> pagesize_mib{"arenas.page"};
    Jemalloc::MibCache<size_t> dirty_decay_ms_mib{"arenas.dirty_decay_ms"};

#define STRINGIFY_HELPER(x) #x
#define STRINGIFY(x) STRINGIFY_HELPER(x)
    Jemalloc::MibCache<size_t> pdirty_mib{"stats.arenas." STRINGIFY(MALLCTL_ARENAS_ALL) ".pdirty"};
    Jemalloc::MibCache<size_t> purge_mib{"arena." STRINGIFY(MALLCTL_ARENAS_ALL) ".purge"};
#undef STRINGIFY
#undef STRINGIFY_HELPER
#endif
};

}
