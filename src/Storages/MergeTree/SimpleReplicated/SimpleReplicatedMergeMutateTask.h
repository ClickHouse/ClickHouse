#pragma once

#include <Storages/MergeTree/IExecutableTask.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeTask.h>
#include <Storages/MergeTree/MutateTask.h>
#include <Storages/StorageSimpleReplicatedMergeTree.h>


namespace DB
{

/** Produces a part of the common set of parts of a `SimpleReplicatedMergeTree` table
  * by merging or mutating the source parts that the replica has.
  *
  * When the part is written, the task compares its checksums with the checksums of the same part on other replicas:
  * the first replica that has produced the part writes the checksums into Keeper.
  * If the checksums are different, the result is thrown away and the part will be fetched from another replica.
  */
class SimpleReplicatedMergeMutateTask : public IExecutableTask
{
public:
    SimpleReplicatedMergeMutateTask(
        StorageSimpleReplicatedMergeTree & storage_,
        StorageSimpleReplicatedMergeTree::PartTask && task_,
        IExecutableTask::TaskResultCallback & task_result_callback_);

    bool executeStep() override;
    void onCompleted() override;
    void cancel() noexcept override;
    StorageID getStorageID() const override;
    Priority getPriority() const override { return priority; }
    String getQueryId() const override { return getStorageID().getShortName() + "::" + task.part_name; }

private:
    enum class State : uint8_t
    {
        NEED_PREPARE,
        NEED_EXECUTE,
        NEED_FINALIZE,
        SUCCESS,
        FAILED,
    };

    bool executeImpl();
    void prepare();
    void finalize();

    ContextMutablePtr createTaskContext() const;
    void writePartLog(const ExecutionStatus & execution_status);

    bool isMerge() const { return task.type == StorageSimpleReplicatedMergeTree::PartTask::Type::Merge; }

    StorageSimpleReplicatedMergeTree & storage;
    StorageSimpleReplicatedMergeTree::PartTask task;
    IExecutableTask::TaskResultCallback task_result_callback;
    LoggerPtr log;

    State state = State::NEED_PREPARE;
    Priority priority;

    TableLockHolder table_lock_holder;
    StorageMetadataPtr metadata_snapshot;
    FutureMergedMutatedPartPtr future_part;
    ReservationSharedPtr reserved_space;
    std::optional<CurrentlySubmergingEmergingTagger> tagger;

    ContextMutablePtr task_context;
    ThreadGroupPtr thread_group;
    std::unique_ptr<Stopwatch> stopwatch;
    std::unique_ptr<MergeListEntry> merge_list_entry;

    MergeTaskPtr merge_task;
    MutateTaskPtr mutate_task;
    MutationCommandsConstPtr commands;
    Strings mutation_ids;

    MergeTreeData::MutableDataPartPtr new_part;
};

}
