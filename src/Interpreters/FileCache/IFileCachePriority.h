#pragma once

#include <Interpreters/FileCache/FileCacheOriginInfo.h>
#include <Interpreters/FileCache/FileCacheKey.h>
#include <Core/Types.h>
#include <Interpreters/FileCache/Guards.h>
#include <Interpreters/FileCache/FileCache_fwd_internal.h>
#include <Interpreters/FileCache/FileCacheMaintenanceTask.h>
#include <Interpreters/FileCache/FileCachePrioritySettings.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

#include <fmt/ranges.h>

namespace DB
{

struct FileCacheSettings;
struct FileCacheReserveStat;
class EvictionCandidates;
class FileSegment;
struct FileSegmentInfo;
struct FileSegmentSummaryInfo;
struct FileSegmentSummaryInfos;
class EvictionInfo;
using EvictionInfoPtr = std::unique_ptr<EvictionInfo>;
struct CacheUsage;
using CacheUsagePtr = std::shared_ptr<CacheUsage>;


class IFileCachePriority : private boost::noncopyable
{
    /// SplitFileCachePriority reaches its inner priorities through base references.
    friend class SplitFileCachePriority;
    /// OvercommitFileCachePriority reaches its per-user priorities through base pointers.
    template <typename BasePriority>
    friend class OvercommitFileCachePriority;

public:
    using Key = FileCacheKey;

    enum class QueueType
    {
        Main, /// Global queue
        Query, /// Per-query queue
    };

    enum class QueueEntryType : uint8_t
    {
        None,
        LRU,
        SLRU_Protected,
        SLRU_Probationary,
        SplitCache_Data,
        SplitCache_System,
    };
    using OriginInfo = FileCacheOriginInfo;
    using UserID = OriginInfo::UserID;

    struct Entry
    {
        const Key key;
        const size_t offset;
        /// Weak so invalidated entries awaiting lazy removal do not pin KeyMetadata.
        /// While Active it is kept alive by the metadata bucket.
        const KeyMetadataWeakPtr key_metadata;

        std::atomic<size_t> size;

        std::string toString(const std::string & prefix = "") const;

        /// Locks `key_metadata`, throwing if it expired.
        KeyMetadataPtr getKeyMetadata() const;

        enum class State
        {
            Active,
            /// Temporary state used only in SLRU during queue transitions (downgrade from
            /// protected to probationary, or upgrade from probationary to protected).
            /// The new entry is added to the destination queue with this state and transitions
            /// to Active atomically together with the SLRUIterator's inner pointer update in
            /// `SLRUIterator::setIterator`. This ensures that `iterateImpl`, which checks entry
            /// state before evicting, never sees the entry as evictable until the SLRUIterator
            /// already points to it: a concurrent iteration that observes Active state will
            /// always find this entry (not the previous queue entry) when it calls getEntry().
            PreActive,
            /// Entry is collected for eviction via IFileCachePriority::collectEvictionCandidates
            /// and is being or soon will be removed from filesystem.
            Evicting,
            /// Can only be set in SLRU eviciton policy during moves
            /// in between protected/probationary queues.
            Moving,
            /// Has size 0, will never get non-zero size and must soon be removed from queue.
            Invalidated,
            /// Removed from queue completely.
            Removed,
        };

        Entry(const Key & key_, size_t offset_, size_t size_, KeyMetadataPtr key_metadata_, State initial_state = State::Active);
        Entry(const Entry & other);

        State getState() const { return state.load(); }

        /// Transitions PreActive → Active. Must be called inside `SLRUIterator::entry_mutex`
        /// together with the pointer update so that `getEntry()` and state visibility are atomic.
        void setActiveFlag(const CacheStateGuard::Lock &)
        {
            [[maybe_unused]] auto prev = state.exchange(State::Active);
            chassert(
                prev == State::PreActive,
                printUnexpectedState(prev, "PreActive", "Active"));
        }

        void setEvictingFlag(const LockedKey &)
        {
            [[maybe_unused]] auto prev = state.exchange(State::Evicting);
            chassert(
                prev == State::Active,
                printUnexpectedState(prev, "Active", "Evicting"));
        }

        void setMovingFlag(const LockedKey &)
        {
            [[maybe_unused]] auto prev = state.exchange(State::Moving);
            chassert(
                prev == State::Active,
                printUnexpectedState(prev, "Active", "Moving"));
        }

        void setRemoved(const CachePriorityGuard::WriteLock &)
        {
            [[maybe_unused]] auto prev = state.exchange(State::Removed);
            chassert(
                prev == State::Active || prev == State::Evicting || prev == State::Invalidated,
                printUnexpectedState(prev, "Active or Evicting or Invalidated", "Removed"));
        }

        void setInvalidatedFlag()
        {
            [[maybe_unused]] auto prev = state.exchange(State::Invalidated);
            /// Active in case of FileCache::remove
            /// Evicting in case of FileCache::tryReserve
            /// Moving in case of SLRU queue moves
            /// PreActive in case of exception during SLRU queue transition
            chassert(
                prev == State::Active || prev == State::Evicting || prev == State::Moving || prev == State::PreActive,
                printUnexpectedState(prev, "Active or Moving or Evicting or PreActive", "Invalidated"));
        }

        void resetFlag(State from_state, State to_state = State::Active) noexcept
        {
            [[maybe_unused]] auto prev = state.exchange(to_state);
            chassert(
                prev == from_state,
                printUnexpectedState(prev, magic_enum::enum_name(from_state), fmt::format("{}", magic_enum::enum_name(to_state))));
        }

    private:
        std::string printUnexpectedState(
            State prev_state, std::string_view expected_state, std::string type) const
        {
            return fmt::format(
                "Previous state is {}, but expected state to be {} while setting {} flag for {}",
                magic_enum::enum_name(prev_state), expected_state, type, toString());
        }

        std::atomic<State> state = State::Active;
    };
    using EntryPtr = std::shared_ptr<Entry>;

    class Iterator
    {
    public:
        virtual ~Iterator() = default;

        [[nodiscard]] virtual EntryPtr getEntry() const = 0;

        /// Note: IncrementSize unlike decrementSize requires a cache lock, because
        /// it requires more consistency guarantees for eviction.

        virtual void incrementSize(size_t size, const CacheStateGuard::Lock &) = 0;

        virtual void decrementSize(size_t size) = 0;

        [[nodiscard]] virtual bool isValid(const CachePriorityGuard::WriteLock &) const = 0;

        /// Batch removal: the caller holds the queue's write lock across several removes.
        virtual void remove(const CachePriorityGuard::WriteLock &) = 0;

        /// Single removal: takes the queue's write lock itself.
        virtual void remove() = 0;

        virtual void invalidate() noexcept = 0;

        /// Same as invalidate, but for callers which remove the entry under the same
        /// write lock right after: the entry is not registered for the background
        /// cleanup of invalidated entries (such a ref would be stale from birth and
        /// would only pin the entry allocation until the cleanup discards it).
        virtual void invalidateBeforeRemove(const CachePriorityGuard::WriteLock &) noexcept { invalidate(); }

        [[nodiscard]] virtual QueueEntryType getType() const = 0;

        [[nodiscard]] virtual const Iterator * getNestedOrThis() const { return this; }
        virtual Iterator * getNestedOrThis() { return this; }

        /// The structural guard protecting this iterator's queue entry.
        [[nodiscard]] virtual CachePriorityGuard & getPriorityGuard() const = 0;

        virtual void check(const CacheStateGuard::Lock &) const {}
    };
    using IteratorPtr = std::shared_ptr<Iterator>;

    virtual ~IFileCachePriority() = default;

    enum class Type
    {
        LRU,
        SLRU,
        LRU_OVERCOMMIT,
        SLRU_OVERCOMMIT,
    };
    virtual Type getType() const = 0;

    QueueType getQueueType() const { return queue_type; }

    size_t getSizeLimit(const CacheStateGuard::Lock &) const { return max_size; }
    size_t getSizeLimitApprox() const { return max_size.load(std::memory_order_relaxed); }

    size_t getElementsLimit(const CacheStateGuard::Lock &) const { return max_elements; }
    size_t getElementsLimitApprox() const { return max_elements.load(std::memory_order_relaxed); }

    virtual size_t getSize(const CacheStateGuard::Lock &) const = 0;
    virtual size_t getSizeApprox() const = 0;

    virtual size_t getElementsCount(const CacheStateGuard::Lock &) const = 0;
    virtual size_t getElementsCountApprox() const = 0;

    virtual double getSLRUSizeRatio() const { return 0; }

    virtual std::string getStateInfoForLog(const CacheStateGuard::Lock &) const = 0;
    /// Check correctness of cache state.
    virtual void check(const CacheStateGuard::Lock &) const;

    /// `reservee_queue_type` is the queue where the space is needed (for example `SLRU_Protected`),
    /// when the caller cannot pass `reservee`, because the reservee belongs to another priority object.
    /// `None` means that the queue follows from `reservee`.
    virtual EvictionInfoPtr collectEvictionInfo( /// NOLINT
        size_t size,
        size_t elements,
        IFileCachePriority::Iterator * reservee,
        bool is_total_space_cleanup,
        const IFileCachePriority::OriginInfo & origin,
        const CacheStateGuard::Lock &,
        QueueEntryType reservee_queue_type = QueueEntryType::None) = 0;

    enum class IterationResult : uint8_t
    {
        BREAK,
        CONTINUE,
    };

    using IterateFunc = std::function<IterationResult(LockedKey &, const FileSegmentMetadataPtr &)>;
    virtual void iterate(IterateFunc func, FileCacheReserveStat & stat) = 0;

    /// Order in which `observeFilesystemCache` selects queue entries.
    enum class IterationOrder : uint8_t
    {
        /// Highest-priority entries first.
        HOTTEST = 0,
        /// Next eviction candidates first.
        COLDEST,
        /// A uniformly random sample of entries in random order
        RANDOM,
    };

    /// The sub-queue which `iterate` walks, reported for its segments in the `split_queue` and `slru_queue`
    /// columns of `filesystemCache`. Each wrapper sets its own field for the sub-queue it walks, so they combine,
    /// e.g. a split cache with the SLRU policy reports both.
    struct ObservedQueue
    {
        /// `Data` and `System` are the same names as in `system.filesystem_cache.segment_type`.
        enum class SplitQueue : uint8_t { None, Data, System };
        enum class SLRUQueue : uint8_t { None, Probationary, Protected };

        /// `None` if the cache is not split.
        SplitQueue split_queue = SplitQueue::None;
        /// `None` if the policy is not SLRU.
        SLRUQueue slru_queue = SLRUQueue::None;
    };

    /// Returns the file segments of the queue, selected by their priority.
    /// It copies the selected queue entries under the priority lock first, and reads their file segments,
    /// which needs the key locks, after it is released.
    /// `query_max_elements`: Upper bound on returned rows
    /// `query_max_total_size`: upper bound on the sum of size of returned rows; the entry that would cross the bound is not returned.
    /// `query_order`: Defines the order on returned rows
    /// `cancellation_flag`: if not `nullptr`, the walk stops once it is set, and the result is incomplete.
    std::vector<FileSegmentSummaryInfo> observeFilesystemCache(
        UInt64 query_max_elements,
        UInt64 query_max_total_size,
        IterationOrder query_order,
        const std::atomic<bool> * cancellation_flag = nullptr);

    /// Throws exception if there is not enough size to fit it.
    virtual IteratorPtr add( /// NOLINT
        KeyMetadataPtr key_metadata,
        size_t offset,
        size_t size,
        const CacheStateGuard::Lock *,
        bool is_initial_load = false) = 0;

    /// Restore a previously removed entry back to the queue it came from.
    /// `original_queue_type` is the `QueueEntryType` the entry had before removal.
    virtual IteratorPtr addForRestore( /// NOLINT
        KeyMetadataPtr key_metadata,
        size_t offset,
        size_t size,
        QueueEntryType /* original_queue_type */,
        const CachePriorityGuard::WriteLock & lock,
        const CacheStateGuard::Lock * state_lock) = 0;

    /// `reservee` is the entry for which are reserving now.
    /// It does not exist, if it is the first space reservation attempt
    /// for the corresponding file segment.
    virtual bool canFit( /// NOLINT
        size_t size,
        size_t elements,
        const CacheStateGuard::Lock &,
        IteratorPtr reservee = nullptr,
        const OriginInfo & origin_info = {},
        bool is_initial_load = false) const = 0;

    virtual bool tryIncreasePriority(
        Iterator & iterator,
        bool is_space_reservation_complete,
        CacheStateGuard & state_guard) = 0;

    virtual void shuffle() = 0;

    struct IPriorityDump
    {
        std::vector<FileSegmentInfo> infos;
        IPriorityDump();
        explicit IPriorityDump(const std::vector<FileSegmentInfo> & infos_);
        void merge(const IPriorityDump & other);
        virtual ~IPriorityDump();
    };

    using PriorityDumpPtr = std::shared_ptr<IPriorityDump>;

    virtual PriorityDumpPtr dump() = 0;

    /// Which cursor a candidate-collection pass resumes from.
    enum class EvictionCursor
    {
        FromHead,   /// Start from the queue head; do not persist a position.
        Reserve,    /// Foreground reserve path (shared by concurrent reservers).
        Background, /// Background free-space keeping thread.
        Promotion,  /// SLRU downgrade walk over the protected queue (shared by concurrent promoters).
    };

    /// A cursor shared by the threads which run the same kind of eviction walk. A lone thread
    /// resets it and scans from the head in strict LRU order; overlapping threads resume where the
    /// previous one stopped, a clock-like order that is cheaper than rescanning the head each time.
    class SharedEvictionCursor : private boost::noncopyable
    {
    public:
        explicit SharedEvictionCursor(EvictionCursor cursor_) : cursor(cursor_) {}

        /// Counts the current thread as an evictor for as long as it may walk.
        class ActiveEvictor : private boost::noncopyable
        {
        public:
            explicit ActiveEvictor(SharedEvictionCursor & shared_) : shared(shared_)
            {
                shared.active_evictors.fetch_add(1, std::memory_order_relaxed);
            }
            ~ActiveEvictor() { shared.active_evictors.fetch_sub(1, std::memory_order_relaxed); }

        private:
            SharedEvictionCursor & shared;
        };

        /// Resets the cursor when this thread is the only active evictor. Called right before
        /// the walk, so that it sees the evictors active at that moment.
        EvictionCursor getCursor(IFileCachePriority & priority) const
        {
            if (active_evictors.load(std::memory_order_relaxed) > 1)
                return cursor;
            priority.resetEvictionPos(cursor);
            return EvictionCursor::FromHead;
        }

    private:
        const EvictionCursor cursor;
        std::atomic<size_t> active_evictors = 0;
    };

    /// Collect eviction candidates sufficient to free `size` bytes
    /// and `elements` elements from cache.
    /// Pass the same `reservee_queue_type` as to `collectEvictionInfo`: both must target the same queue.
    virtual bool collectCandidatesForEviction( /// NOLINT
        EvictionInfo & eviction_info,
        FileCacheReserveStat & stat,
        EvictionCandidates & res,
        IteratorPtr reservee,
        EvictionCursor eviction_cursor,
        size_t max_candidates_size,
        bool is_total_space_cleanup,
        const OriginInfo & origin_info,
        CacheStateGuard &,
        QueueEntryType reservee_queue_type = QueueEntryType::None) = 0;

    /// Collect eviction candidates sufficient to have `desired_size`
    /// and `desired_elements_num` as current cache state.
    /// Collect no more than `max_candidates_to_evict` elements.
    /// Return SUCCESS status if the first condition is satisfied.
    enum class CollectStatus
    {
        SUCCESS,
        CANNOT_EVICT,
        REACHED_MAX_CANDIDATES_LIMIT,
    };

    /// Whether `modifySizeLimits` can change the limits for this policy.
    /// Checked before any resize work starts and before `FileCache::dynamic_resize_lock` is taken.
    virtual bool supportsDynamicResize() const { return true; }

    virtual bool modifySizeLimits(
        size_t max_size_,
        size_t max_elements_,
        double size_ratio_,
        const CacheStateGuard::Lock &) = 0;

    /// Compute eviction info needed to resize the cache to the given limits.
    /// Unlike collectEvictionInfo which takes total amounts to evict,
    /// this method takes desired limits and computes per-sub-queue eviction
    /// correctly for priority types with internal structure (e.g., SLRU).
    virtual EvictionInfoPtr collectEvictionInfoForResize(
        size_t desired_max_size,
        size_t desired_max_elements,
        const OriginInfo & origin_info,
        const CacheStateGuard::Lock & lock) = 0;

    virtual void resetEvictionPos(EvictionCursor cursor) = 0;

    /// Adds the jobs of this priority to `task`, which must outlive this priority. Called once, by `FileCache` on its
    /// top-level priority, before `task.start`.
    void registerMaintenanceJobs(FileCacheMaintenanceTask & task, const FileCacheSettings & settings);

    /// Applies the settings of this priority which can be changed at runtime. Called on the top-level priority.
    void reloadSettings(const FileCacheSettings & settings);

    struct UsageStat
    {
        size_t size = 0;
        size_t elements = 0;
        /// Client weight for proportional cache sharing (0 if not set).
        UInt64 weight = 0;
        /// Approximate wall-clock time of the client's last cache access (converted from the
        /// steady-clock timestamp of the idle-client TTL). Empty if there was no access yet.
        std::optional<time_t> last_access_time;
    };
    virtual std::unordered_map<UserID, UsageStat> getUsageStatPerClient();
    virtual std::optional<UsageStat> tryGetUsageStat(const UserID & user_id);

    class HoldSpace;
    using HoldSpacePtr = std::unique_ptr<HoldSpace>;
    /// A space holder implementation, which allows to take hold of
    /// some space in cache given that this space was freed.
    /// Takes hold of the space in constructor and releases it in destructor.
    class HoldSpace : private boost::noncopyable
    {
    public:
        HoldSpace(
            size_t size_,
            size_t elements_,
            IFileCachePriority & priority_,
            const CacheStateGuard::Lock & lock)
            : size(size_), elements(elements_), priority(priority_)
        {
            priority.holdImpl(size, elements, lock);
        }

        [[nodiscard]] size_t getSize() const { return size; }

        [[nodiscard]] size_t getElements() const { return elements; }

        void release(const CacheStateGuard::Lock &) { releaseUnlocked(); }

        void merge(HoldSpacePtr other)
        {
            size += other->size;
            elements += other->elements;
            other->size = other->elements = 0;
        }

        ~HoldSpace()
        {
            if (!released)
                releaseUnlocked();
        }

    private:
        size_t size;
        size_t elements;
        IFileCachePriority & priority;
        bool released = false;

        void releaseUnlocked()
        {
            if (released || (!size && !elements))
                return;
            released = true;
            priority.releaseImpl(size, elements);
            size = elements = 0;
        }
    };

    virtual size_t getHoldSize() = 0;

    virtual size_t getHoldElements() = 0;

    /// Wired by `CacheUsagePerUser::getOrSet`; state mutations mirror into the
    /// per-user `total_size`/`total_elements` counters (plain atomics).
    virtual void setCacheUsage(CacheUsagePtr) {}

    /// Idle-client TTL tracking (distributed-cache server). Only the overcommit
    /// policy keeps per-user `CacheUsage`; the base is a no-op.
    virtual void touchClientAccess(const UserID &) {}
    /// Idle clients (>= ttl) paired with their usage, so the caller can re-check
    /// before purging without a second lookup.
    virtual std::vector<std::pair<UserID, CacheUsagePtr>> collectIdleClients(std::chrono::seconds) const { return {}; }

    /// Invoked by `EvictionCandidates::evict` for each successfully-evicted
    /// segment. `disk_accounted_size` is the size that was freed from
    /// `FilesystemCacheSize` (aligned to the filesystem block when
    /// `use_real_disk_size` is on); it is captured before the segment is
    /// detached, because `FileSegment::getDiskAccountedSize` would fall back to
    /// the raw reserved size once the segment loses its key metadata.
    using OnEvictCallback = std::function<void(const FileSegment & segment, size_t disk_accounted_size, const UserID & user_id)>;
    virtual void setOnEvictCallback(OnEvictCallback callback)
    {
        chassert(!on_evict_callback, "on_evict_callback cannot be set twice");
        on_evict_callback = std::move(callback);
    }
    const OnEvictCallback & getOnEvictCallback() const { return on_evict_callback; }

protected:
    IFileCachePriority(QueueType queue_type_, size_t max_size_, size_t max_elements_);

    virtual void holdImpl(size_t /* size */, size_t /* elements */, const CacheStateGuard::Lock &) {}
    /// No lock is required in releaseImpl unlike holdImpl,
    /// because for releasing hold space we do not need strong guarantees.
    virtual void releaseImpl(size_t /* size */, size_t /* elements */) {}

    /// Whether `observeFilesystemCache` may return the file segment of a queue entry with this state.
    /// During an SLRU upgrade/downgrade, both the old (`Moving` or `Evicting`) and the new (`PreActive`) entry of a segment
    /// are in the queues: both may be copied, and `observeFilesystemCache` returns only the current entry of the segment.
    static bool isObservable(Entry::State state)
    {
        switch (state)
        {
            case Entry::State::Active:
            case Entry::State::PreActive:
            case Entry::State::Evicting:
            case Entry::State::Moving:
                return true;
            case Entry::State::Invalidated:
            case Entry::State::Removed:
                return false;
        }
    }

    /// Guard protecting this priority queue's structure (add/remove/move of entries), so
    /// operations on different queues do not contend. Overridden by `LRUFileCachePriority` to
    /// return a redirected guard, and by the Overcommit/Split wrappers to throw.
    virtual CachePriorityGuard & getPriorityGuard() const { return priority_guard; }

    /// What the queues of a cache need for its background jobs. Owned by the top-level priority.
    struct Maintenance
    {
        explicit Maintenance(const FileCacheSettings & settings_) : settings(settings_) {}

        FileCachePrioritySettings settings;
        /// Woken by a queue in which the number of invalidated entries reaches the threshold.
        FileCacheMaintenanceTask::JobHandle invalidated_entries_cleanup_job;
    };

    /// Gives this priority the `Maintenance` of its top-level priority. A wrapper must pass the call on to its
    /// inner priorities.
    virtual void setMaintenance(const Maintenance & maintenance_) { maintenance = &maintenance_; }

    /// Removes up to `max_batch` invalidated entries and returns the number removed. Each entry is removed under the
    /// write lock of its queue. A wrapper removes from all its inner priorities.
    virtual size_t removeInvalidatedEntries(size_t max_batch) = 0;

    const QueueType queue_type;
    std::atomic<size_t> max_size = 0;
    std::atomic<size_t> max_elements = 0;

    mutable CachePriorityGuard priority_guard;

    OnEvictCallback on_evict_callback;

    /// Null in a priority without a cache, as in a query priority or in a test.
    const Maintenance * maintenance = nullptr;

private:
    /// Set only in the top-level priority of a cache.
    std::unique_ptr<Maintenance> maintenance_holder;

    /// Each concrete implementation of IFileCachePriority should know better how to implement this
    /// Copies the entries of this queue to `result` under the priority lock, without taking any key lock.
    /// `result` may already hold the entries of previous sub-queues (SLRU's first one, Split's first one):
    /// `query_max_elements` and `query_max_total_size` apply to all of them together.
    /// For `RANDOM`, `result.entries` is a reservoir which all sub-queues share.
    /// `observed_queue` holds the sub-queues chosen by the wrappers above this queue.
    virtual void iterate(
        UInt64 query_max_elements,
        UInt64 query_max_total_size,
        IterationOrder query_order,
        const ObservedQueue & observed_queue,
        FileSegmentSummaryInfos & result)
        = 0;
};

using IFileCachePriorityPtr = std::unique_ptr<IFileCachePriority>;

}
