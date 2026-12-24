#pragma once


#include <pcg_random.hpp>

#include <Storages/MergeTree/IExecutableTask.h>
#include <Storages/MergeTree/ReplicatedMergeTreeQueue.h>
#include <Common/randomSeed.h>


namespace DB
{

class StorageReplicatedMergeTree;

/**
 * This is used as a base of MergeFromLogEntryTask and MutateFromLogEntryTaskBase
 */
class ReplicatedMergeMutateTaskBase : public IExecutableTask
{
public:
    ReplicatedMergeMutateTaskBase(
        LoggerPtr log_,
        StorageReplicatedMergeTree & storage_,
        ReplicatedMergeTreeQueue::SelectedEntryPtr & selected_entry_,
        IExecutableTask::TaskResultCallback & task_result_callback_);

    ~ReplicatedMergeMutateTaskBase() override = default;
    void onCompleted() override;
    StorageID getStorageID() const override;
    String getQueryId() const override { return getStorageID().getShortName() + "::" + selected_entry->log_entry->new_part_name; }
    bool executeStep() override;

    /// Before the first step the entry is listed in `system.merges` by `waiting_merge_list_entry`,
    /// and after it by the element that `prepare` has created.
    void setWaitingForPoolSlot(bool waiting) noexcept override
    {
        if (merge_mutate_entry)
            (*merge_mutate_entry)->setWaitingForPoolSlot(waiting);
        else if (waiting_merge_list_entry)
            (*waiting_merge_list_entry)->setWaitingForPoolSlot(waiting);
    }

    bool printExecutionException() const override { return print_exception; }

protected:
    using PartLogWriter =  std::function<void(const ExecutionStatus &)>;

    struct PrepareResult
    {
        bool prepared_successfully;
        bool need_to_check_missing_part_in_fetch;
        PartLogWriter part_log_writer;
        /// Set it when the entry is intentionally not executed now because we are waiting for another
        /// replica to produce the part, and no exception will be thrown. Without an exception the queue
        /// cannot apply its exponential backoff (it is armed by `updateLastExeption`), so ask the
        /// background assignee to postpone the next attempt instead of triggering it immediately.
        bool postpone_next_attempt = false;
    };

    virtual ContextMutablePtr createTaskContext() const = 0;
    virtual PrepareResult prepare() = 0;
    virtual bool finalize(ReplicatedMergeMutateTaskBase::PartLogWriter write_part_log) = 0;

    void maybeSleepBeforeZeroCopyLock(uint64_t estimated_space_for_result);

    /// Will execute a part of inner MergeTask or MutateTask
    virtual bool executeInnerTask() = 0;

    StorageReplicatedMergeTree & storage;

    /// A callback to reschedule merge_selecting_task after destroying merge_mutate_entry
    /// The order is important, because merge_selecting_task may rely on the number of entries in MergeList
    scope_guard finish_callback;

    /// This is important not to execute the same mutation in parallel
    /// selected_entry is a RAII class, so the time of living must be the same as for the whole task
    ReplicatedMergeTreeQueue::SelectedEntryPtr selected_entry;
    ReplicatedMergeTreeLogEntry & entry;
    MergeList::EntryPtr merge_mutate_entry{nullptr};
    /// Lists the entry in `system.merges` from the moment the task is created until `prepare` has decided what to do
    /// with it, so that a merge or mutation is seen there also while it waits in the queue of the background pool
    /// for its first step. `prepare` creates `merge_mutate_entry` only if the replica executes the entry itself
    /// instead of fetching the result from another replica, which it knows after requests to ZooKeeper.
    /// Null if the replica is going to fetch the result anyway: it does not have all the source parts,
    /// or it is set to always fetch (`always_fetch_merged_part`, `always_fetch_mutated_part`).
    MergeList::EntryPtr waiting_merge_list_entry{nullptr};
    LoggerPtr log;
    /// Collects the counters and the memory of all threads of the task, from its first step.
    ThreadGroupPtr thread_group;
    ContextMutablePtr task_context;

private:
    enum class CheckExistingPartResult : uint8_t
    {
        PART_EXISTS,
        /// The part is active locally, but its node under `replicas/<r>/parts/` is missing. It has
        /// been enqueued for check; the entry has to wait for the part check thread to reconcile it.
        PART_MISSING_IN_ZOOKEEPER,
        OK
    };

    CheckExistingPartResult checkExistingPart();
    bool executeImpl();

    /// Creates `waiting_merge_list_entry`.
    void listAsWaitingForPoolSlot();

    enum class State : uint8_t
    {
        NEED_PREPARE,
        NEED_EXECUTE_INNER_MERGE,
        NEED_FINALIZE,

        SUCCESS
    };

    PartLogWriter part_log_writer{};
    State state{State::NEED_PREPARE};
    bool postpone_next_attempt = false;
    IExecutableTask::TaskResultCallback task_result_callback;
    bool print_exception = true;
    pcg64 rng;
};

}
