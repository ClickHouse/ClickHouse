#pragma once

#include <Core/Names.h>
#include <Core/Field.h>
#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/CurrentMetrics.h>
#include <Storages/MergeTree/MergeType.h>
#include <Storages/MergeTree/MergeAlgorithm.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/BackgroundProcessList.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <boost/noncopyable.hpp>
#include <functional>
#include <memory>
#include <mutex>
#include <atomic>
#include <utility>
#include <vector>


namespace CurrentMetrics
{
    extern const Metric Merge;
}

class MemoryTracker;

namespace DB
{

struct MergeInfo
{
    std::string database;
    std::string table;
    std::string result_part_name;
    std::string result_part_path;
    Array source_part_names;
    Array source_part_paths;
    std::string partition_id;
    std::string partition;
    bool is_mutation{};
    Float64 elapsed{};
    Float64 progress{};
    UInt64 num_parts{};
    UInt64 total_size_bytes_compressed{};
    UInt64 total_size_bytes_uncompressed{};
    UInt64 total_size_marks{};
    UInt64 total_rows_count{};
    UInt64 bytes_read_uncompressed{};
    UInt64 bytes_written_uncompressed{};
    UInt64 rows_read{};
    UInt64 rows_written{};
    UInt64 columns_written{};
    UInt64 memory_usage{};
    UInt64 thread_id{};
    bool is_waiting_for_pool_slot{};
    bool is_execution_started{};
    std::string merge_type;
    std::string merge_algorithm;

    std::string current_projection;
    Float64 current_projection_progress{0};
    UInt64 current_projection_parts_merging{0};
    UInt64 current_projection_parts_remaining{0};
    Array projections_completed;
    Array projections_remaining;
};

struct FutureMergedMutatedPart;
using FutureMergedMutatedPartPtr = std::shared_ptr<FutureMergedMutatedPart>;

struct MergeListElement;
using MergeListEntry = BackgroundProcessListEntry<MergeListElement, MergeInfo>;

class ThreadGroup;
using ThreadGroupPtr = std::shared_ptr<ThreadGroup>;

struct Settings;

/// State used to cancel a running merge/mutation pipeline from another thread (e.g. KILL MUTATION).
/// It is kept in a `shared_ptr` (see `MergeListElement::pipeline_cancel_state`) so the cancellation
/// hook that invokes it outlives the `MergeListElement` that owns the entry: the hook captures this
/// state by value, so it never dereferences the (possibly already destroyed) merge list entry and
/// never locks a mutex that belongs to a freed object.
struct PipelineCancelState
{
    mutable std::mutex mutex;
    std::function<void()> hook;
    /// Cancels the pipeline executor published by the owning task. Guarded by `mutex` and cleared
    /// before the executor is destroyed. The hook captures only this state (never the owning task
    /// context), so a cancellation callback that outlives the task never promotes the context or
    /// accesses its borrowed table state.
    std::function<void()> cancel_executor;
};
using PipelineCancelStatePtr = std::shared_ptr<PipelineCancelState>;


struct MergeListElement : boost::noncopyable
{
    static const MergeTreePartInfo FAKE_RESULT_PART_FOR_PROJECTION;

    const StorageID table_id;
    std::string partition_id;
    std::string partition;

    const std::string result_part_name;
    const std::string result_part_path;
    MergeTreePartInfo result_part_info;
    bool is_mutation{};

    UInt64 num_parts{};
    Names source_part_names;
    Names source_part_paths;
    Int64 source_data_version{};

    /// Restarted when the execution starts (see `onExecutionStart`), while `system.merges` may be reading it.
    AtomicStopwatch watch;
    std::atomic<Float64> progress{};
    std::atomic<bool> is_cancelled{};

    /// Optional hook to cancel the running merge/mutation pipeline when the entry
    /// is cancelled (e.g. KILL MUTATION). Set and cleared by the owning task. The
    /// `PipelineCancelState` keeps its mutex (and the hook) alive independently of this
    /// entry, so a concurrent cancellation cannot touch a freed object.
    PipelineCancelStatePtr pipeline_cancel_state = std::make_shared<PipelineCancelState>();

    /// Set once `MergeTask::prepare` has settled it: a regular merge that removes expired values is
    /// cancellable by `SYSTEM STOP TTL MERGES`, one that had removal disabled up front is not.
    std::atomic<bool> is_removing_expired_values{};

    UInt64 total_size_bytes_compressed{};
    UInt64 total_size_bytes_uncompressed{};
    UInt64 total_size_marks{};
    UInt64 total_rows_count{};
    std::atomic<UInt64> bytes_read_uncompressed{};
    std::atomic<UInt64> bytes_written_uncompressed{};

    /// In case of Vertical algorithm they are actual only for primary key columns
    std::atomic<UInt64> rows_read{};
    std::atomic<UInt64> rows_written{};

    /// Updated only for Vertical algorithm
    std::atomic<UInt64> columns_written{};

    /// The thread that executes the merge or mutation. Zero while it waits for a free slot of the background pool.
    std::atomic<UInt64> thread_id;

    /// The merge or mutation is not being executed at the moment, because it waits for a free slot of the background pool:
    /// - it has been assigned and waits in the queue of the pool for a free thread, before its first step or between
    ///   its steps (the pool accepts more tasks than it has threads, see `background_merges_mutations_concurrency_ratio`);
    /// - or an `OPTIMIZE` query is going to execute it and waits for the pool to have a free slot.
    /// Shown as `state` in `system.merges`.
    std::atomic<bool> is_waiting_for_pool_slot{false};

    /// False for a merge or mutation that is listed from the moment it is assigned (see `setAssigned`),
    /// until a thread starts to execute it (see `onExecutionStart`).
    std::atomic<bool> is_execution_started{true};

    MergeType merge_type;
    /// Detected after merge already started
    std::atomic<MergeAlgorithm> merge_algorithm;

    /// Projection merge introspection.
    /// Updated by MergeTask when merging/rebuilding projections.
    mutable std::mutex projection_introspection_mutex;
    String current_projection;
    Names projections_done;
    Names projections_pending;

    /// Atomic fields for projection sub-merge progress (lock-free reads from system.merges).
    /// current_projection_progress is written by child MergeListElement via parent_progress pointer.
    std::atomic<Float64> current_projection_progress{0};
    std::atomic<UInt64> current_projection_parts_merging{0};
    std::atomic<UInt64> current_projection_parts_remaining{0};

    /// When non-null, child MergeListElement writes its progress here.
    /// Points to parent's current_projection_progress. Safe because parent
    /// lifetime always exceeds child lifetime.
    std::atomic<Float64> * parent_progress{nullptr};

    ThreadGroupPtr thread_group;

    /// `thread_group_` is the group of the task that runs the merge or mutation. If it is null, a new group is created.
    MergeListElement(
        const StorageID & table_id_,
        FutureMergedMutatedPartPtr future_part,
        const ContextPtr & context,
        ThreadGroupPtr thread_group_ = nullptr);

    MergeInfo getInfo() const;

    /// Called by the task of the merge or mutation when the background pool puts it into its queue (`true`)
    /// and when a thread of the pool takes it from there to execute its next step (`false`).
    /// Does not allocate memory: the pool calls it where allocations are denied.
    void setWaitingForPoolSlot(bool waiting) noexcept;

    /// Called for a merge or mutation that is listed when it is assigned, before a thread starts to execute it.
    /// No thread executes it yet, and `elapsed` in `system.merges` is the time since it was assigned.
    void setAssigned() noexcept;

    /// Called by the thread that starts to execute a merge or mutation that was listed when it was assigned:
    /// `elapsed` in `system.merges` is counted from this moment.
    void onExecutionStart() noexcept;

    const MemoryTracker & getMemoryTracker() const;

    MergeListElement * ptr() { return this; }

    MergeListElement & ref() { return *this; }

    ~MergeListElement();
};

/** Maintains a list of currently running merges.
  * For implementation of system.merges table.
  */
class MergeList final : public BackgroundProcessList<MergeListElement, MergeInfo>
{
private:
    using Parent = BackgroundProcessList<MergeListElement, MergeInfo>;
    std::atomic<size_t> merges_with_ttl_counter = 0;
    /// Set by cancelAll (on server shutdown): entries inserted after it are cancelled at birth.
    std::atomic<bool> all_cancelled = false;
public:
    MergeList()
        : Parent(CurrentMetrics::Merge)
    {}

    void cancelPartMutations(const StorageID & table_id, const String & partition_id, Int64 mutation_version)
    {
        /// Mark entries as cancelled and collect their hooks under the merge list mutex, then invoke
        /// the hooks after it is released: a hook cancels a running pipeline, which must not touch
        /// the merge list under a lock. Marking is allocation-free and infallible and always precedes
        /// hook collection, so no matching entry escapes cancellation; the hook pass is best-effort
        /// and only affects how promptly the in-flight pipeline is interrupted. The whole collect must
        /// not throw out of this function (a `std::function` copy can allocate, e.g. OOM): a throw here
        /// would break the callers, e.g. `StorageMergeTree::killMutation` erases the entry before
        /// calling us and must still remove the mutation file afterwards, and the for-loop of the
        /// replicated `killMutation` must still cancel the remaining partitions. Marking has already
        /// happened before collection, so a failure of the best-effort pass is logged and skipped
        /// without undoing any cancellation.
        std::vector<std::function<void()>> hooks_to_invoke;
        try
        {
            std::lock_guard lock{mutex};
            auto matches = [&](const MergeListElement & merge_element)
            {
                return (partition_id.empty() || merge_element.partition_id == partition_id)
                    && merge_element.table_id == table_id
                    && merge_element.source_data_version < mutation_version
                    && merge_element.result_part_info.getDataVersion() >= mutation_version;
            };
            for (auto & merge_element : entries)
                if (matches(merge_element))
                    merge_element.is_cancelled = true;
            for (auto & merge_element : entries)
            {
                if (!matches(merge_element))
                    continue;
                std::lock_guard hook_lock{merge_element.pipeline_cancel_state->mutex};
                if (merge_element.pipeline_cancel_state->hook)
                    hooks_to_invoke.push_back(merge_element.pipeline_cancel_state->hook);
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        for (const auto & hook : hooks_to_invoke)
        {
            try
            {
                hook();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
    }

    /// Cancel all current and future merges and mutations.
    /// Used on server shutdown, when their results would be discarded anyway.
    void cancelAll()
    {
        /// The flag is set before cancelling; `insert` checks it after linking
        /// a new entry, so none can escape.
        all_cancelled = true;
        cancelCurrent();
    }

    /// Cancel all current merges and mutations.
    /// Used by the OOM canary to free resources (does not reject future merges).
    void cancelCurrent()
    {
        /// Marking is allocation-free and infallible and always precedes the best-effort
        /// hook collection, so no entry escapes cancellation even if a `std::function`
        /// copy throws (e.g. OOM): the throw is logged and skipped without undoing any
        /// marking, and never propagates to the caller (`cancelAll`, the OOM canary).
        std::vector<std::function<void()>> hooks_to_invoke;
        try
        {
            std::lock_guard lock{mutex};
            for (auto & merge_element : entries)
                merge_element.is_cancelled = true;
            for (auto & merge_element : entries)
            {
                std::lock_guard hook_lock{merge_element.pipeline_cancel_state->mutex};
                if (merge_element.pipeline_cancel_state->hook)
                    hooks_to_invoke.push_back(merge_element.pipeline_cancel_state->hook);
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        for (const auto & hook : hooks_to_invoke)
        {
            try
            {
                hook();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
    }

    template <typename... Args>
    EntryPtr insert(Args &&... args)
    {
        auto entry = Parent::insert(std::forward<Args>(args)...);
        if (all_cancelled)
            (*entry)->is_cancelled = true;
        return entry;
    }

    /// The `MergeParts` metric counts the source parts of the listed merges only (those shown in `system.merges`).
    void onEntryCreate(const Entry & entry) override;
    void onEntryDestroy(const Entry & entry) override;

    void cancelInPartition(const StorageID & table_id, const String & partition_id, Int64 delimiting_block_number)
    {
        /// Cancel every running merge/mutation in the partition, including a still in-flight pipeline.
        /// Same split into an infallible marking pass and a best-effort hook pass as the other cancels:
        /// marking always precedes hook collection and a failure of the latter is logged and skipped,
        /// never thrown out of this function.
        std::vector<std::function<void()>> hooks_to_invoke;
        try
        {
            std::lock_guard lock{mutex};
            auto matches = [&](const MergeListElement & merge_element)
            {
                return merge_element.table_id == table_id
                    && merge_element.partition_id == partition_id
                    && merge_element.result_part_info.min_block < delimiting_block_number;
            };
            for (auto & merge_element : entries)
                if (matches(merge_element))
                    merge_element.is_cancelled = true;
            for (auto & merge_element : entries)
            {
                if (!matches(merge_element))
                    continue;
                std::lock_guard hook_lock{merge_element.pipeline_cancel_state->mutex};
                if (merge_element.pipeline_cancel_state->hook)
                    hooks_to_invoke.push_back(merge_element.pipeline_cancel_state->hook);
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        for (const auto & hook : hooks_to_invoke)
        {
            try
            {
                hook();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
    }

    /// A merge consists of two parts: assignment and execution, and only the execution puts an entry
    /// into this list. Counting the entries at assignment time would therefore let more merges with
    /// TTL be assigned than `max_number_of_merges_with_ttl_in_pool` allows, so a slot is taken as
    /// soon as the merge is selected, by this token.
    ///
    /// The token owns the slot for the whole life of the selected merge, which is what makes the
    /// count exact: the slot comes back however that merge ends, including when it is dropped
    /// without ever being executed - the background pool discards a queued task when its table goes
    /// away, and then no entry is ever inserted here to account for it.
    class TTLMergeSlot
    {
    public:
        TTLMergeSlot() = default;

        explicit TTLMergeSlot(MergeList & merge_list_)
            : merge_list(&merge_list_)
        {
            ++merge_list->merges_with_ttl_counter;
        }

        TTLMergeSlot(TTLMergeSlot && other) noexcept
            : merge_list(std::exchange(other.merge_list, nullptr))
        {
        }

        TTLMergeSlot & operator=(TTLMergeSlot && other) noexcept
        {
            if (this != &other)
            {
                release();
                merge_list = std::exchange(other.merge_list, nullptr);
            }
            return *this;
        }

        TTLMergeSlot(const TTLMergeSlot &) = delete;
        TTLMergeSlot & operator=(const TTLMergeSlot &) = delete;

        ~TTLMergeSlot()
        {
            release();
        }

    private:
        void release() noexcept
        {
            if (merge_list)
                --merge_list->merges_with_ttl_counter;
            merge_list = nullptr;
        }

        MergeList * merge_list = nullptr;
    };

    size_t getMergesWithTTLCount() const
    {
        return merges_with_ttl_counter;
    }
};

}
