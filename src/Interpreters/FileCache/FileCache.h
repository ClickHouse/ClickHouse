#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <boost/functional/hash.hpp>

#include <Common/callOnce.h>
#include <Common/CurrentMetrics.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/StatusFile.h>
#include <Interpreters/FileCache/FileCache_fwd.h>
#include <Interpreters/FileCache/FileSegment.h>
#include <Interpreters/FileCache/Metadata.h>
#include <Interpreters/FileCache/FileCache_fwd_internal.h>
#include <Interpreters/FileCache/FileCacheMaintenanceTask.h>
#include <Interpreters/FileCache/FileCacheSettings.h>
#include <Interpreters/FileCache/FileCacheEfficiency.h>
#include <Interpreters/FileCache/FileCacheSegmentSizes.h>
#include <Interpreters/FileCache/FileCacheOriginInfo.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/FileCache/SplitFileCachePriority.h>
#include <filesystem>
#include <random>
#include <pcg_random.hpp>


namespace DB
{

struct ReadSettings;
struct FilesystemCacheSettings;

/// Track acquired space in cache during reservation
/// to make error messages when no space left more informative.
struct FileCacheReserveStat
{
    struct Stat
    {
        size_t releasable_size = 0;
        size_t releasable_count = 0;

        size_t non_releasable_size = 0;
        size_t non_releasable_count = 0;

        size_t evicting_count = 0;
        size_t moving_count = 0;
        size_t invalidated_count = 0;
        size_t locked_key_count = 0;

        size_t candidates_iteration_steps = 0;
        size_t clients_iterated = 0;

        Stat & operator +=(const Stat & other)
        {
            releasable_size += other.releasable_size;
            releasable_count += other.releasable_count;
            non_releasable_size += other.non_releasable_size;
            non_releasable_count += other.non_releasable_count;
            evicting_count += other.evicting_count;
            moving_count += other.moving_count;
            invalidated_count += other.invalidated_count;
            locked_key_count += other.locked_key_count;
            candidates_iteration_steps += other.candidates_iteration_steps;
            clients_iterated += other.clients_iterated;
            return *this;
        }

        [[nodiscard]] std::string toString() const;
    };

    Stat total_stat;
    std::array<Stat, magic_enum::enum_count<FileSegmentKind>()> stat_by_kind{};
    /// Set if the reservation failed because the cache or the query limit had no room for it.
    bool not_enough_space = false;

    Stat & getStatByKind(FileSegmentKind kind) { return stat_by_kind[static_cast<uint8_t>(kind)]; }
    [[nodiscard]] const Stat & getStatByKind(FileSegmentKind kind) const { return stat_by_kind[static_cast<uint8_t>(kind)]; }

    enum class State
    {
        Releasable,
        NonReleasable,
        Evicting,
        Moving,
        Invalidated,
        LockedKey,
    };
    void update(size_t size, FileSegmentKind kind, State state);

    FileCacheReserveStat & operator +=(const FileCacheReserveStat & other)
    {
        total_stat += other.total_stat;
        for (size_t i = 0; i < stat_by_kind.size(); ++i)
            stat_by_kind[i] += other.stat_by_kind[i];
        not_enough_space |= other.not_enough_space;
        return *this;
    }
};

/// Local cache for remote filesystem files, represented as a set of non-overlapping non-empty file segments.
/// Different caching algorithms are implemented using IFileCachePriority.
class FileCache : private boost::noncopyable
{
public:
    using Key = DB::FileCacheKey;
    using Priority = IFileCachePriority;
    using PriorityEntry = IFileCachePriority::Entry;
    using OriginInfo = FileCacheOriginInfo;
    using UserID = FileCacheOriginInfo::UserID;
    using Type = FileSegmentKeyType;
    using CachePriorityCreatorFunction = SplitFileCachePriority::CachePriorityCreatorFunction;

    FileCache(const std::string & cache_name, const FileCacheSettings & settings);

    ~FileCache();

    void initialize();

    bool isInitialized() const;

    /// Throws if `!load_metadata_asynchronously` and there is an exception in `init_exception`
    void throwInitExceptionIfNeeded();

    const String & getBasePath() const;

    bool skipCacheOnDiskFailure() const;

    static const FileCacheOriginInfo & getCommonOrigin();

    static const OriginInfo & getInternalOrigin();

    /// The common origin with a segment key type derived from the file extension or given explicitly.
    /// Both return the common origin as is if the cache is not split (`use_split_cache`).
    OriginInfo getCommonOriginWithSegmentKeyType(const std::filesystem::path & filename) const;
    OriginInfo getCommonOriginWithSegmentKeyType(FileSegmentKeyType segment_type) const;

    String getFileSegmentPath(const Key & key, size_t offset, FileSegmentKind segment_kind, const OriginInfo & origin, std::optional<size_t> size = std::nullopt) const;

    String getKeyPath(const Key & key, const OriginInfo & origin) const;

    /**
     * Given an `offset` and `size` representing [offset, offset + size) bytes interval,
     * return list of cached non-overlapping non-empty
     * file segments `[segment1, ..., segmentN]` which intersect with given interval.
     *
     * Segments in returned list are ordered in ascending order and represent a full contiguous
     * interval (no holes). Each segment in returned list has state: DOWNLOADED, DOWNLOADING or EMPTY.
     *
     * As long as pointers to returned file segments are held
     * it is guaranteed that these file segments are not removed from cache.
     *
     * With `split_into_cells`, new file segments also end at the multiples of a cell: the smallest
     * multiple of the alignment that is at least `FILECACHE_DEFAULT_FILE_SEGMENT_ALIGNMENT`.
     */
    FileSegmentsHolderPtr getOrSet(
        const Key & key,
        size_t offset,
        size_t size,
        size_t file_size,
        const CreateFileSegmentSettings & settings,
        size_t file_segments_limit,
        const OriginInfo & origin,
        std::optional<size_t> boundary_alignment_ = std::nullopt,
        bool split_into_cells = false,
        /// The range the caller's reads stay within: the alignment does not create segments past it.
        std::optional<FileSegment::Range> alignment_bounds = std::nullopt);

    /**
     * Segments in returned list are ordered in ascending order and represent a full contiguous
     * interval (no holes). Each segment in returned list has state: DOWNLOADED, DOWNLOADING or EMPTY.
     *
     * If file segment has state EMPTY, then it is also marked as "detached". E.g. it is "detached"
     * from cache (not owned by cache), and as a result will never change it's state and will be destructed
     * with the destruction of the holder, while in getOrSet() EMPTY file segments can eventually change
     * it's state (and become DOWNLOADED).
     */
    FileSegmentsHolderPtr get(
        const Key & key,
        size_t offset,
        size_t size,
        size_t file_segments_limit,
        const UserID & user_id);

    /// Cache-only / must-exist lookup: returns existing segments covering [offset, offset + size)
    /// contiguously with a sufficient downloaded prefix, otherwise an EMPTY holder. Never fills holes,
    /// synthesizes DETACHED placeholders or creates segments. State is deliberately not checked:
    /// a committed Ephemeral segment stays PARTIALLY_DOWNLOADED (DOWNLOADED requires !is_unbound).
    FileSegmentsHolderPtr getDownloadedContiguousOrEmpty(
        const Key & key,
        size_t offset,
        size_t size,
        const UserID & user_id);

    FileSegmentsHolderPtr set(
        const Key & key,
        size_t offset,
        size_t size,
        const CreateFileSegmentSettings & settings,
        const OriginInfo & origin);

    FileSegmentsHolderPtr trySet(
        const Key & key,
        size_t offset,
        size_t size,
        const CreateFileSegmentSettings & settings,
        const OriginInfo & origin);

    /// Remove file segment by `key` and `offset`. Throws if file segment does not exist.
    void removeFileSegment(const Key & key, size_t offset, const UserID & user_id);

    /// Remove file segment by `key` and `offset`. Does nothing if file segment does not exist.
    void removeFileSegmentIfExists(const Key & key, size_t offset, const UserID & user_id);

    /// Remove files by `key`. Throws if key does not exist.
    void removeKey(const Key & key, const UserID & user_id);

    /// Remove files by `key`.
    void removeKeyIfExists(const Key & key, const UserID & user_id);

    /// Removes files by `path`.
    void removePathIfExists(const String & path, const UserID & user_id);

    /// Remove files by `key`.
    void removeAllReleasable(const UserID & user_id);

    std::vector<String> tryGetCachePaths(const Key & key);

    size_t getUsedCacheSize() const;
    size_t getMaxCacheSize() const;

    size_t getFileSegmentsNum() const;

    size_t getMaxFileSegmentSize() const { return max_file_segment_size; }

    size_t getBackgroundDownloadMaxFileSegmentSize() const { return background_download_max_file_segment_size.load(); }

    size_t getBoundaryAlignment() const { return boundary_alignment; }

    size_t getReserveGranularity() const { return reserve_granularity.load(std::memory_order_relaxed); }

    FileCacheEfficiency & getEfficiency() { return efficiency; }
    FileCacheSegmentSizes & getSegmentSizes() { return segment_sizes; }

    bool tryReserve(
        FileSegment & file_segment,
        size_t size,
        FileCacheReserveStat & stat,
        const OriginInfo & origin,
        size_t lock_wait_timeout_milliseconds,
        std::string & failure_reason);

    bool tryIncreasePriority(Priority::Iterator & iterator, bool is_space_reservation_complete);

    std::vector<FileSegment::Info> getFileSegmentInfos(const UserID & user_id);

    std::vector<FileSegment::Info> getFileSegmentInfos(const Key & key, const UserID & user_id);

    /// Same as above, but returns an empty vector if there is no such key.
    std::vector<FileSegment::Info> tryGetFileSegmentInfos(const Key & key, const UserID & user_id);

    IFileCachePriority::PriorityDumpPtr dumpQueue();

    /// See `IFileCachePriority::observeFilesystemCache`.
    FileSegmentSummaryInfoList observeFilesystemCache(
        UInt64 query_max_elements,
        UInt64 query_max_total_size,
        IFileCachePriority::IterationOrder query_order,
        const std::atomic<bool> * cancellation_flag = nullptr);

    IFileCachePriority::Type getEvictionPolicyType();

    using UsageStat = IFileCachePriority::UsageStat;
    std::unordered_map<UserID, UsageStat> getUsageStatPerClient();
    std::optional<UsageStat> tryGetUsageStat(const UserID & user_id);

    void deactivateBackgroundOperations();

    std::vector<FileSegment::Info> sync();

    using IterateFunc = std::function<void(const FileSegmentInfo &)>;
    void iterate(IterateFunc && func, const UserID & user_id);

    using CacheIteratorPtr = CacheMetadata::IteratorPtr;
    CacheIteratorPtr getCacheIterator(const UserID & user_id);

    void applySettingsIfPossible(const FileCacheSettings & new_settings, FileCacheSettings & actual_settings);

    void freeSpaceRatioKeepingThreadFunc();

    const String & getName() const { return name; }

private:
    using MaintenanceTimePoint = FileCacheMaintenanceTask::TimePoint;

    /// Evicts idle clients and asks to be called again after the check interval. A job of `maintenance_task`.
    void runIdleClientEvictionJob(MaintenanceTimePoint now, MaintenanceTimePoint & next_due_time);

    /// Removes the cache of every client which was not accessed for `ttl`.
    void evictIdleClients(std::chrono::seconds ttl);

    void onSegmentEvicted(const FileSegment & segment, size_t disk_accounted_size, const String & user_id) const;
    IFileCachePriority::OnEvictCallback getOnBackgroundEvictCallback() const;
    void onSegmentEvictedInTheBackground(const FileSegment & segment, size_t disk_accounted_size, const String & user_id) const;

    using KeyAndOffset = FileCacheKeyAndOffset;

    std::atomic<size_t> max_file_segment_size;
    const size_t bypass_cache_threshold;
    const size_t boundary_alignment;
    std::atomic<size_t> reserve_granularity;
    std::atomic<size_t> background_download_max_file_segment_size;
    std::atomic<size_t> max_observed_elements;
    UInt64 load_metadata_threads;
    const bool load_metadata_asynchronously;
    std::atomic<bool> stop_loading_metadata = false;
    std::unique_ptr<ThreadFromGlobalPool> load_metadata_main_thread;
    const bool write_cache_per_user_directory;
    const bool allow_dynamic_cache_resize;
    const size_t dynamic_resize_lock_wait_ms;
    CurrentMetrics::Increment size_limit_metric;

    /// Runs only while a free space ratio is set; a settings reload which sets one schedules it.
    BackgroundSchedulePoolTaskHolder keep_up_free_space_ratio_task;
    std::atomic<double> keep_current_size_to_max_ratio;
    std::atomic<double> keep_current_elements_to_max_ratio;
    std::atomic<size_t> keep_up_free_space_remove_batch;
    std::atomic<size_t> keep_up_free_space_eviction_threads;
    std::atomic<size_t> keep_up_free_space_state_lock_timeout_ms;
    /// Whether a reservation which had to evict by itself may wake the task. Only `Allowed` lets it.
    enum class FreeSpaceKeepingWakeState : uint8_t
    {
        Allowed,
        Requested, /// A reservation woke the task. A run which evicts something returns to `Allowed`.
        BlockedUntilNextRun, /// The requested run evicted nothing. The next run returns to `Allowed`.
    };
    std::atomic<FreeSpaceKeepingWakeState> free_space_keeping_wake_state = FreeSpaceKeepingWakeState::Allowed;

    /// Removes (deletes from filesystem) eviction candidate batches without holding the cache lock.
    /// Fed by `keep_up_free_space_ratio_task`, which collects candidates and frees their queue entries.
    std::unique_ptr<ThreadPool> eviction_pool;

    /// Pool for parallel keys removal on `SYSTEM DROP FILESYSTEM CACHE`.
    /// Keeps no idle threads, so it costs nothing between drop requests.
    const size_t drop_cache_threads;
    std::unique_ptr<ThreadPool> drop_cache_pool;

    /// Must outlive `main_priority`, which keeps pointers into it, so it is declared first.
    FileCacheMaintenanceTask maintenance_task;

    /// Per-client last-access timestamps live in the overcommit priority's
    /// `CacheUsage` (reached via `main_priority`). The TTL and check interval are
    /// reloadable; a zero TTL disables purging while access tracking keeps running.
    std::atomic<UInt64> idle_client_ttl_sec{0};
    std::atomic<UInt64> idle_client_check_interval_sec{0};
    const UInt64 idle_client_eviction_threads;
    /// Empty if the cache policy does not track clients.
    FileCacheMaintenanceTask::JobHandle idle_client_eviction_job;
    /// Decided in the constructor: only overcommit policies with per-user-id
    /// directories track per-client usage, so idle eviction is possible only then.
    bool client_tracking_possible = false;

    // Use IFileCachePriority wrapper in order to separate data/system files into different segments.
    const bool use_split_cache;
    const double split_cache_ratio;
    const std::set<std::string> system_cache_extensions;

    const bool skip_cache_on_disk_failure;
    std::atomic<bool> expose_eviction_metrics;
    std::atomic<bool> expose_eviction_metrics_per_user;
    FileCacheSegmentSizes segment_sizes;
    FileCacheEfficiency efficiency;

    String name;
    LoggerPtr log;

    std::exception_ptr init_exception;
    std::atomic<bool> is_initialized = false;
    OnceFlag initialize_called;
    mutable std::mutex init_mutex;
    std::unique_ptr<StatusFile> status_file;
    std::atomic<bool> shutdown = false;
    /// Taken exclusively (`try_lock_for`) by `doDynamicResize`, shared (`try_lock`) by
    /// `tryReserve` and `tryIncreasePriority` - both skip it when the policy cannot resize.
    /// This lock alone prevents growth while the resize path has the priority guards released.
    std::shared_timed_mutex dynamic_resize_lock;
    /// Cached `main_priority->supportsDynamicResize`: non-resizable policies skip the
    /// `dynamic_resize_lock` gate on every reservation and priority increase.
    bool supports_dynamic_resize = false;

    IFileCachePriority::SharedEvictionCursor reserve_cursor{IFileCachePriority::EvictionCursor::Reserve};

    std::mutex apply_settings_mutex;

    FileCachePriorityPtr main_priority;

    /// Must be declared after main_priority: metadata holds iterators that reference
    /// the priority's internal state, so metadata must be destroyed first
    CacheMetadata metadata;
    mutable CacheStateGuard cache_state_guard;

    /// Random checks for cache correctness.
    /// They are heavy, so cannot be done on each cache access.
    struct CheckCacheProbability
    {
        explicit CheckCacheProbability(double probability, UInt64 seed = 0);

        bool doCheck();

    private:
        pcg64_fast rndgen;
        std::bernoulli_distribution distribution;
        std::mutex mutex;
    };
    CheckCacheProbability check_cache_probability;

    void initializeImpl(bool load_metadata);

    void assertInitialized() const;
    void assertCacheCorrectness();
    void assertCacheCorrectnessWithProbability();

    void loadMetadata();
    void loadMetadataImpl();
    struct LoadMetadataProgress;
    void loadMetadataForKey(const std::filesystem::path & key_dir, const OriginInfo & origin, LoadMetadataProgress & progress);

    /// Get all file segments from cache which intersect with `range`.
    /// If `file_segments_limit` > 0, return no more than first file_segments_limit
    /// file segments.
    /// If `ignore_bypass_threshold` is true, the `enable_bypass_cache_with_threshold`
    /// short-circuit is skipped, so the actual cached segments are inspected even for
    /// large ranges. This is required by callers that need to know what is really
    /// downloaded (e.g. `getDownloadedContiguousOrEmpty`).
    FileSegments getImpl(
        const LockedKey & locked_key,
        const FileSegment::Range & range,
        size_t file_segments_limit,
        bool ignore_bypass_threshold = false) const;

    /// Split range into subranges by max_size,
    /// each subrange size must be less or equal to max_size,
    /// and, if `cell` is not 0, at its multiples.
    std::vector<FileSegment::Range> splitRange(size_t offset, size_t size, size_t aligned_size, size_t max_size, size_t cell = 0);

    FileSegments createFileSegmentsFromRanges(
        LockedKey & locked_key,
        const std::vector<FileSegment::Range> & ranges,
        size_t & file_segments_count,
        size_t file_segments_limit,
        const CreateFileSegmentSettings & create_settings);

    void fillHolesWithEmptyFileSegments(
        LockedKey & locked_key,
        FileSegments & file_segments,
        const FileSegment::Range & range,
        size_t non_aligned_right_offset,
        size_t file_segments_limit,
        bool fill_with_detached_file_segments,
        const CreateFileSegmentSettings & settings,
        size_t max_size,
        size_t cell = 0);

    KeyMetadata::iterator addFileSegment(
        LockedKey & locked_key,
        size_t offset,
        size_t size,
        FileSegment::State state,
        const CreateFileSegmentSettings & create_settings);

    struct SizeLimits
    {
        size_t max_size = 0;
        size_t max_elements = 0;
        double slru_size_ratio = 0;
    };
    SizeLimits doDynamicResize(const SizeLimits & prev_limits, const SizeLimits & desired_limits);
    /// Takes `cache_state_guard` itself, in several short spans; the caller must not hold it.
    bool doDynamicResizeImpl(
        const SizeLimits & prev_limits,
        const SizeLimits & desired_limits,
        SizeLimits & result_limits);

    bool doTryReserve(
        FileSegment & file_segment,
        size_t size,
        FileCacheReserveStat & stat,
        const OriginInfo & origin_info,
        size_t lock_wait_timeout_milliseconds,
        std::string & failure_reason);

    bool doEviction(
        EvictionInfo & main_eviction_info,
        const OriginInfo & origin_info,
        const IFileCachePriority::IteratorPtr & main_priority_iterator,
        FileCacheReserveStat & reserve_stat,
        EvictionCandidates & eviction_candidates,
        std::string & failure_reason);

    /// How much still needs to be evicted to reach the desired free-space ratio, given the live
    /// cache size and `in_flight` (already collected, awaiting removal). Null if nothing is needed.
    std::unique_ptr<EvictionInfo> collectFreeSpaceEvictionInfo(
        const CacheStateGuard::Lock & lock, size_t in_flight_size, size_t in_flight_elements);

    /// Run one background eviction pass: this (collector) thread re-evaluates the target against the
    /// live cache size, feeds batches to the `eviction_pool` removers (lock-free deletion), then
    /// finalizes them. Sets `reschedule_ms` when the cache is too busy. Returns the number of evicted file segments.
    size_t freeSpaceRatioImpl(size_t & reschedule_ms);

    bool isFreeSpaceRatioKeepingEnabled() const;

    /// Runs the free space keeping task now instead of on its timer.
    void requestFreeSpaceRatioKeepingRun();
};

}
