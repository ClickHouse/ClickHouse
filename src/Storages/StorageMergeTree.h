#pragma once

#include <functional>
#include <limits>
#include <optional>
#include <string>
#include <Core/Names.h>
#include <Storages/AlterCommands.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeCleanupThread.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreePartsMover.h>
#include <Storages/MergeTree/MergeTreeMutationEntry.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/MergeTree/MergeTreeDeduplicationLog.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergePlainMergeTreeTask.h>
#include <Storages/MergeTree/MutatePlainMergeTreeTask.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>
#include <Storages/MergeTree/PatchParts/PatchPartInfo.h>
#include <Storages/MergeTree/PatchParts/PatchPartsLock.h>

#include <Disks/StoragePolicy.h>
#include <Common/SimpleIncrement.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

class MergeTreeLeaderElection;
class PreparedSetsCache;
using PreparedSetsCachePtr = std::shared_ptr<PreparedSetsCache>;

/** See the description of the data structure in MergeTreeData.
  */
class StorageMergeTree final : public MergeTreeData
{
public:
    /** Attach the table with the appropriate name, along the appropriate path (with / at the end),
      *  (correctness of names and paths are not checked)
      *  consisting of the specified columns.
      *
      * See MergeTreeData constructor for comments on parameters.
      */
    StorageMergeTree(
        const StorageID & table_id_,
        const String & relative_data_path_,
        const StorageInMemoryMetadata & metadata,
        LoadingStrictnessLevel mode,
        ContextMutablePtr context_,
        const String & date_column_name,
        const MergingParams & merging_params_,
        std::unique_ptr<MergeTreeSettings> settings_);

    void startup() override;
    void flushAndPrepareForShutdown() override;
    void shutdown(bool is_drop) override;

    ~StorageMergeTree() override;

    std::string getName() const override { return merging_params.getModeName() + "MergeTree"; }

    bool supportsStreaming() const override { return true; }

    CursorPromotersMap buildPromoters() override;

    bool supportsTransactions() const override { return support_transaction; }

    /// A table with `leader_election` keeps using the policy it started with, see `LeaderElectionState::storage_policy`.
    StoragePolicyPtr getStoragePolicy() const override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    std::optional<UInt64> totalRows(ContextPtr) const override;
    std::optional<UInt64> totalRowsByPartitionPredicate(const ActionsDAG & filter_actions_dag, ContextPtr) const override;
    std::optional<UInt64> totalBytes(ContextPtr) const override;
    std::optional<UInt64> totalBytesUncompressed(const Settings &) const override;
    MutationCounters getMutationCounters() const override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & /*metadata_snapshot*/, ContextPtr context, bool async_insert) override;

    void checkInsertIsAllowed(ContextPtr context) const override;

    /** Perform the next step in combining the parts.
      */
    bool optimize(
        const ASTPtr & query,
        const StorageMetadataPtr & /*metadata_snapshot*/,
        const ASTPtr & partition,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr context) override;

    void mutate(const MutationCommands & commands, ContextPtr context) override;
    QueryPipeline updateLightweight(const MutationCommands & commands, ContextPtr query_context) override;

    /// Return introspection information about currently processing or recently processed mutations.
    std::vector<MergeTreeMutationStatus> getMutationsStatus() const override;

    CancellationCode killMutation(const String & mutation_id) override;

    /// Makes backup entries to backup the data of the storage.
    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

    /// Restores the data of the storage from a backup. Fenced at admission under
    /// `leader_election`: restoring copies every file of every part into `tmp_restore_*`
    /// directories under the table's (shared) data path long before `attachRestoredParts`
    /// publishes anything, so a follower must be rejected here rather than only at publish time.
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

    void drop() override;
    void truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &) override;

    /// Under `leader_election`, table data lives on shared object storage that is
    /// not owned exclusively by this node. After this storage's own `drop()` skips
    /// cleanup, `DatabaseCatalog::dropTableFinally` must also skip its per-disk
    /// recursive removal — otherwise the second node to drop the table retries
    /// forever against keys the first node already deleted.
    bool dropSkipsDataDirectoryCleanup() const override;

    /// `MergeTreeData::rename` moves the data directory on every disk in the storage policy.
    /// Under `leader_election`, the data directory is shared between nodes and the lease
    /// path is captured at startup — neither the followers' lease path nor their in-memory
    /// `relative_data_path` would be updated, so we refuse the rename rather than diverge.
    void rename(const String & new_table_path, const StorageID & new_table_id) override;

    /// The rejection lives here, not only in `rename`, because the default `Atomic` database
    /// reaches a rename through `checkTableCanBeRenamed` + `renameInMemory` and never calls
    /// `StorageMergeTree::rename` (only the on-disk/`Ordinary` path does). Overriding this hook
    /// makes the `leader_election` rejection cover both paths.
    void checkTableCanBeRenamed(const StorageID & new_name) const override;

    /// `RENAME DATABASE` carries this table along via `renameInMemory` without ever calling
    /// `checkTableCanBeRenamed` (and the generic check cannot be reused there — see
    /// `IStorage::checkTableCanBeRenamedByDatabaseRename`). Reject the database-level rename too,
    /// for the same reason as a table rename: the shared lease path is captured at startup and
    /// there is no protocol to broadcast a new path to followers.
    void checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const override;

    void alter(const AlterCommands & commands, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    /// Reject metadata-mutating ALTERs under `leader_election` before the generic
    /// `MergeTreeData` checks (which can fail with confusing errors like
    /// "cannot modify primary key type" on a follower that has no business
    /// running the ALTER in the first place).
    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;

    Pipe alterPartition(
        const StorageMetadataPtr & metadata_snapshot,
        const PartitionCommands & commands,
        ContextPtr query_context) override;

    ActionLock getActionLock(StorageActionBlockType action_type) override;

    void onActionLockRemove(StorageActionBlockType action_type) override;

    DataValidationTasksPtr getCheckTaskList(const CheckTaskFilter & check_task_filter, ContextPtr context) override;
    std::optional<CheckResult> checkDataNext(DataValidationTasksPtr & check_task_list) override;

    bool scheduleDataProcessingJob(BackgroundJobsAssignee & assignee) override;
    bool scheduleDataMovingJob(BackgroundJobsAssignee & assignee) override;

    std::map<std::string, MutationCommands> getUnfinishedMutationCommands() const override;

    /// Callers keep the returned pointer for the whole operation: under `leader_election` the log
    /// object is replaced on every leadership acquisition (see `loadDeduplicationLog`), and the
    /// shared ownership keeps the previous object alive for foreground operations still using it.
    std::shared_ptr<MergeTreeDeduplicationLog> getDeduplicationLog() const;

    void dropDeduplicationOfRolledBackPart(const IMergeTreeDataPart & part) override;

    void deleteByUniqueKey(const ASTPtr & query_ptr, ContextPtr context) override;

    std::unique_ptr<BlockAllocation> allocateUniqueKeyBlock(
        IMergeTreeDataPart & part, const std::vector<DeduplicationHash> & deduplication_hashes, const MergeTreeTransactionPtr & txn) override;
    void publishUniqueKeyPart(
        MutableDataPartPtr & part,
        const std::vector<DeduplicationHash> & deduplication_hashes,
        const MergeTreeTransactionPtr & txn,
        const ContextPtr & context) override;

    /// Called when the deferred fsync of an inserted part failed, see `DeferredPartsSync`. Its data may not be durable,
    /// so the part is moved to `detached` with the prefix `fsync-failed`, and it is removed from the deduplication log,
    /// so that a retry of the insert writes the data again, even after a restart of the server.
    void detachPartAfterFailedFsync(const DataPartPtr & part);

private:

    /// Mutex and condvar for synchronous mutations wait
    std::mutex mutation_wait_mutex;
    std::condition_variable mutation_wait_event;

    MergeTreeDataWriter writer;
    MergeTreeDataMergerMutator merger_mutator;

    /// For block numbers. It is declared here to take the place of the padding before `cleanup_thread`.
    SimpleIncrement increment;

    MergeTreeCleanupThread cleanup_thread;

    /// Without `leader_election` the pointer is set once, by the constructor. Under `leader_election` every
    /// leadership acquisition loads a new log, so the pointer is read and replaced only under
    /// `LeaderElectionState::deduplication_log_mutex`. It is accessed only by `loadDeduplicationLog` and
    /// `getDeduplicationLogAndEpoch`.
    std::shared_ptr<MergeTreeDeduplicationLog> deduplication_log;

    /// For clearOldBrokenDetachedParts
    AtomicStopwatch time_after_previous_cleanup_broken_detached_parts;

    /// Mutex for parts currently processing in background
    /// merging (also with TTL), mutating or moving.
    mutable std::mutex currently_processing_in_background_mutex;
    mutable std::condition_variable currently_processing_in_background_condition;

    /// Parts that currently participate in merge or mutation.
    /// This set have to be used with `currently_processing_in_background_mutex`.
    DataParts currently_merging_mutating_parts;
    /// Incremented under `currently_processing_in_background_mutex` each time parts stop being merged or mutated.
    UInt64 finished_background_operations = 0;

    /// currently mutating parts with future version
    std::map<DataPartPtr, Int64> currently_mutating_part_future_versions;

    /// current parts postpone reasons
    std::map<std::string, std::string> current_parts_postpone_reasons;

    std::map<UInt64, MergeTreeMutationEntry> current_mutations_by_version;

    /// A query that waits for a mutation has to tell a finished mutation from a killed one when the entry
    /// is missing from `current_mutations_by_version`: `clearOldMutations` can remove the entry of a finished
    /// mutation before the query takes a look at it (if `finished_mutations_to_keep` is zero, the next run
    /// of the cleanup thread removes it). The two fields below keep what is needed for that.
    /// They have to be used with `currently_processing_in_background_mutex`.
    ///
    /// The greatest version among the finished mutations whose entries were removed by `clearOldMutations`.
    /// It removes only a prefix of the map consisting of finished mutations, so every mutation that is not
    /// greater than this version was either finished or removed before that for another reason.
    UInt64 max_cleared_finished_mutation_version = 0;
    /// Versions of the mutations whose entries were removed before the mutations were finished: killed
    /// by `KILL MUTATION` or rolled back. Only the latest ones are kept, see `rememberUnfinishedRemovedMutation`.
    std::set<UInt64> unfinished_removed_mutation_versions;
    static constexpr size_t max_remembered_unfinished_removed_mutations = 1000;

    /// Remembers that the entry of the mutation is removed before the mutation is finished.
    /// The queries waiting for such a mutation are woken up when it happens, so the versions are needed
    /// for a short time only, and the oldest ones are forgotten to keep the set small.
    /// Requires `currently_processing_in_background_mutex`.
    void rememberUnfinishedRemovedMutation(UInt64 version);

    /// Unfinished mutations that are required for AlterConversions.
    MutationCounters mutation_counters;

    CommittingBlocksSet committing_blocks;
    mutable std::mutex committing_blocks_mutex;
    mutable std::condition_variable committing_blocks_cv;

    void removeCommittingBlock(CommittingBlock block);
    std::unique_ptr<PlainCommittingBlockHolder> allocateBlockNumber(CommittingBlock::Op op);
    void waitForCommittingInsertsAndMutations(Int64 max_block_number, size_t timeout_ms) const;

    /// Throws if a mutation with a lower version than the lightweight update with `block_number` clears
    /// `_block_number` / `_block_offset` (see `isClearOfBlockColumns`) and is not finished.
    void assertNoUnfinishedClearOfBlockColumns(Int64 block_number, const StorageMetadataPtr & metadata_snapshot) const;
    CommittingBlocksSet getCommittingBlocks() const;

    std::atomic<bool> shutdown_called {false};
    std::atomic<bool> flush_called {false};

    /// PreparedSets cache for one executing mutation.
    /// NOTE: we only store weak_ptr to PreparedSetsCache, so that the cache is shared between mutation tasks that are executed in parallel.
    /// The goal is to avoiding consuming a lot of memory when the same big sets are used by multiple tasks at the same time.
    /// If the tasks are executed without time overlap, we will destroy the cache to free memory, and the next task might rebuild the same sets.
    std::mutex mutation_prepared_sets_cache_mutex;
    std::map<Int64, PreparedSetsCachePtr::weak_type> mutation_prepared_sets_cache;
    PlainLightweightUpdatesSync lightweight_updates_sync;

    /// The two pointers below are declared before the one-byte members that follow (`support_transaction` and the
    /// flags after it), so that those share one word.
    std::shared_ptr<MergeTreeLeaderElection> leader_election_ptr;

    /// The state that only a table with `leader_election` has. The constructor of such a table allocates it, before
    /// `leader_election_ptr`, so a table without `leader_election` pays one pointer for it: there is a
    /// `StorageMergeTree` for every `MergeTree` table of the server.
    struct LeaderElectionState
    {
        /// The storage policy of the table: `getStoragePolicy` returns it instead of looking up the current one in
        /// the context. Set once in the constructor of the table, before anything runs concurrently, and never
        /// changed afterwards: such a table requires every disk of its policy to be shared, and that is validated
        /// only for the policy it starts with. A configuration reload may add volumes and disks to a policy
        /// (`StoragePolicy::checkCompatibleWith`), e.g. a local one, and parts reserved or moved there would be
        /// invisible to the next leader. A changed policy takes effect, and is validated, when the table is
        /// attached again.
        StoragePolicyPtr storage_policy;

        /// The disk of the storage policy that keeps the lease and what else is one for the table (the deduplication
        /// log). It is the same on every node of the table, unlike the first disk of the policy. Set once, in the
        /// constructor of the table.
        DiskPtr lease_disk;

        /// Protects the pointer `deduplication_log` itself, not the log object (it has its own synchronization).
        std::mutex deduplication_log_mutex;
        /// The leadership epoch (see `currentLeadershipEpoch`) sampled when `deduplication_log` was loaded.
        /// Every leadership acquisition loads a new log, so a foreground operation admitted in an earlier
        /// epoch can tell that the current log belongs to another epoch.
        UInt64 deduplication_log_epoch TSA_GUARDED_BY(deduplication_log_mutex) = 0;

        /// Held while this instance is NOT the leader. The cancellations cause
        /// `MergeTreeDataMergerMutator::merges_blocker` and `MergeTreePartsMover::moves_blocker`
        /// to report active — any in-flight merge or move task aborts at the next check, and no
        /// new tasks can be scheduled. Released when leadership is acquired.
        ActionLock follower_merges_cancellation;
        ActionLock follower_moves_cancellation;

        /// The parts that this server, as the leader, has replaced with their copies on another disk. The object
        /// of such a part removes its directory when it is destroyed, so it is kept here until the lease has recorded
        /// `generation` (see "Moves of parts between the disks" in `MergeTreeLeaderElection`).
        struct SourceOfMovedPart
        {
            DataPartPtr part;
            UInt64 generation = 0;
        };
        std::mutex sources_of_moved_parts_mutex;
        VectorWithMemoryTracking<SourceOfMovedPart> sources_of_moved_parts TSA_GUARDED_BY(sources_of_moved_parts_mutex);
    };
    std::unique_ptr<LeaderElectionState> leader_election_state;

    const bool support_transaction;

    /// The deduplication log and the leadership epoch it was loaded in (0 without `leader_election`), read together.
    std::pair<std::shared_ptr<MergeTreeDeduplicationLog>, UInt64> getDeduplicationLogAndEpoch() const;

    void assertCanCommitTransaction() const override;

    /// The current leadership epoch (0 when `leader_election` is disabled). A write path captures
    /// this at admission / block-number allocation and passes it back to `assertWritableLeaderAtEpoch`
    /// before publishing the part.
    UInt64 currentLeadershipEpoch() const override;

    String getLeadershipEpochName(UInt64 epoch) const override;

    void stepDownFromLeadershipEpoch(UInt64 epoch) const noexcept override;
    UInt64 getAbandonedStorageRollbacks() const override;

    bool hasLeaderElection() const override;

    /// Guard called by write paths immediately BEFORE the first irreversible rename that publishes
    /// a part on (possibly shared) storage (`MergeTreeSink::commitPart`, the merge finalize). For a
    /// non-`leader_election` table it is a no-op. Otherwise it requires that this node still holds a
    /// fresh, writable lease AND is in the same leadership epoch as `admission_epoch`. Enforcing the
    /// check before the rename (rather than only inside `commit`) prevents a node that lost — or lost
    /// and reacquired — leadership from publishing a part prepared under a stale lease, which a new
    /// leader could otherwise activate via `loadNewlyAppearedParts`.
    /// Also called by `MergeTreeData::Transaction::renameParts` before each rename of a batched
    /// publish, via `Transaction::setPublishFenceEpoch`.
    void assertWritableLeaderAtEpoch(UInt64 admission_epoch) const override;

    /// Under `leader_election`, partition commands inside a user transaction are rejected: the
    /// transactional branch stages removals (persisting `removal_tid` to shared part metadata)
    /// while leader, but the final `COMMIT TRANSACTION` goes through `TransactionLog` without any
    /// leadership or epoch re-check, so a leader that lost its lease could finalize the removal
    /// after failover. Fail closed at admission instead. The same for the partition commands that are not a
    /// part of a transaction at all (`DROP DETACHED`, `FREEZE`, the moves between disks): they change the
    /// shared storage at once, and `ROLLBACK` does not take that back (see `alterPartition`).
    void throwIfTransactionalPartitionOpUnderLeaderElection(const MergeTreeTransactionPtr & txn, std::string_view command) const;

    /// Synchronous destructive cleanup run at the end of `truncate` / `dropPart` / `dropPartition`.
    /// Under `leader_election` the lease freshness is re-checked before EACH destructive helper,
    /// not just once: the lease may go stale inside `clearOldMutations` / `clearOldPartsFromFilesystem`
    /// (which fails closed by itself, rolling the covered parts back to `Outdated`), and running
    /// `clearEmptyParts` after that would still outdate the just-committed covering empty parts.
    /// If this node later reacquired the lease (or crashed mid-cleanup), the covering empty parts
    /// could be deleted from shared storage while the covered parts remain, letting the dropped
    /// data reappear and effectively undo the DDL. The committed empty parts already make the DDL
    /// effective, so on a stale lease the cleanup is simply left to the current leader.
    ///
    /// `admission_epoch` is the leadership epoch that has admitted the command. If the epoch is another one, the node
    /// has lost the leadership and acquired it again while the command was between its commit and this cleanup:
    /// the cleanup is left to the cleanup thread, which works with the state of the current epoch.
    void clearDataAfterPartitionDDL(std::string_view ddl_kind, bool with_mutations, UInt64 admission_epoch);

    /// Whether this node is the leader that has finished the takeover synchronization of the given leadership epoch
    /// (always true without `leader_election`). Then what the node has in memory was reconciled with the shared
    /// storage in this epoch (the takeover reloads the parts and the mutations, see `loadMutations`), and only this
    /// node has changed the storage since then.
    bool isWritableLeaderAtEpoch(UInt64 epoch) const override;

    /// Under `leader_election`, only the lease-holding leader may mutate shared object storage
    /// (delete stale mutation/dedup files, rotate the deduplication log, repair/detach/remove
    /// parts, persist removal TIDs). During construction and while a follower the lease is not
    /// held, so these maintenance writes are deferred and re-run by the leadership-acquisition
    /// callback as the single writer. Keyed on the persisted setting rather than
    /// `leader_election_ptr` so the very first load is
    /// read-only on a follower.
    bool mayMutateSharedStorage() const override;

    /// Under `leader_election`, temporary part directories and files are created under the shared
    /// `relative_data_path` by every participating server process, while their names are derived
    /// from process-local counters or deterministic part names (`tmp_insert_*`, `tmp_empty_*`,
    /// `tmp_move_from_*`, `tmp_replace_from_*`, `tmp_mutation_*`, `tmp_merge_*`, `tmp_mut_*`,
    /// `tmp_clone_*`). Scope them with a stable per-node token so in-flight temporary work of two
    /// processes cannot collide during failover. Empty (no postfix) when `leader_election` is
    /// disabled.
    std::string getPostfixForTempPartName() const override;

    /// `reloading` is set on a `leader_election` leadership takeover, when mutation entries
    /// created by the previous leader while this node was a follower must be picked up. Already
    /// known entries are then skipped instead of triggering the "already exists" bug check.
    void loadMutations(bool reloading = false);
    /// Reads a `mutation_*.txt` entry, reporting an entry that the owner of a shared directory removed meanwhile.
    /// Returns `std::nullopt` when this node is a `leader_election` follower that does not hold the lease and the
    /// leader removed the entry between the listing and the read.
    std::optional<MergeTreeMutationEntry> loadMutationEntry(const DiskPtr & disk, const String & file_name) const;
    /// Removes the mutation entries and the deduplication log, which `dropAllData` leaves alone when the table
    /// occupies the whole disk (`table_disk`).
    void removeOwnFilesInDiskRootOnDrop(const DiskPtr & disk) override;

    /// Load and initialize deduplication logs. Even if deduplication setting
    /// equals zero creates object with deduplication window equals zero.
    void loadDeduplicationLog();

    /// Retire deduplication entries only while the current leadership epoch remains
    /// trustworthy. `dropPart` updates its in-memory map incrementally; after a committed
    /// data retirement, an error must therefore relinquish leadership rather than leave a
    /// writable table with stale block ids that can silently deduplicate a retry.
    /// `admission_epoch` is the leadership epoch the caller sampled together with its admission check: the
    /// block ids are retired only in the log loaded in that epoch. After a loss and reacquisition of the
    /// leadership the part names can be reused by new data, so retiring them in a newer log would drop the
    /// block ids of that data; the newer log was already reconciled with the committed covering parts on load.
    void dropDeduplicationLogParts(const DataPartsVector & parts, UInt64 admission_epoch);

    /// Forgets the entries of exactly this rolled back part in `from_log`, which can be a log that is not published yet.
    static void dropDeduplicationOfRolledBackPartFromLog(MergeTreeDeduplicationLog & from_log, const IMergeTreeDataPart & part);

    /** Determines what parts should be merged and merges it.
      * If aggressive - when selects parts don't takes into account their ratio size and novelty (used for OPTIMIZE query).
      * The merge runs on this thread for the query of `query_thread_group`, which gets the counters of the merge.
      * Returns true if merge is finished successfully.
      * `deduplicate_metadata_snapshot` is the structure `deduplicate_by_columns` were resolved and the projections checked against.
      */
    bool merge(
            bool aggressive,
            const String & partition_id,
            bool final, bool deduplicate,
            const Names & deduplicate_by_columns,
            const StorageMetadataPtr & deduplicate_metadata_snapshot,
            bool cleanup,
            const MergeTreeTransactionPtr & txn,
            const ThreadGroupPtr & query_thread_group,
            PreformattedMessage & out_disable_reason,
            bool optimize_skip_merged_partitions = false);

    /// Returns the parts that the new empty parts covered, i.e. the parts this call removed.
    /// `admission_epoch` is the leadership epoch captured by the caller at the DDL's admission
    /// gate; it is re-checked immediately before the covering empty parts are published (see
    /// `assertWritableLeaderAtEpoch`).
    DataPartsVector renameAndCommitEmptyParts(MutableDataPartsVector & new_parts, Transaction & transaction, UInt64 admission_epoch, bool remove_covered_parts_immediately);

    /// Must be called from a `catch` block after renaming the empty parts of `transaction` failed or committing them failed.
    /// Without a `MergeTreeTransaction`, removes the rolled back empty parts from disk right away. Rethrows the current exception.
    [[noreturn]] void removeRolledBackEmptyPartsAndRethrow(MutableDataPartsVector & new_parts, Transaction & transaction);

    /// Copy the parts to `detached/`. Must run after the removal is committed: cloning first would
    /// leave an orphan copy behind whenever the removal is still refused, and every retry of the
    /// statement would add another `_tryN` directory next to it. Under `leader_election` that
    /// ordering is what keeps the shared `detached/` namespace free of copies of a `DETACH` that
    /// was rejected: another server's `ATTACH PARTITION` only consults its OWN `temporary_parts`
    /// set, so a copy visible there before the commit could be attached by a new leader after a
    /// failover, duplicating rows that are still live.
    /// `admission_epoch` is the leadership epoch captured at the DDL's admission gate; it is
    /// re-checked before each clone, so a node that lost leadership after the commit does not keep
    /// writing into the shared `detached/` namespace as a follower.
    void clonePartsToDetached(const DataPartsVector & parts, ContextPtr query_context, UInt64 admission_epoch);

    /// A fast path for `clonePartsToDetached`, like `checkPartsCanBeRemovedNonTransactionally` is for the
    /// removal: since the clone runs after the removal is committed, a clone that cannot pick a free name
    /// in `detached/` would leave the parts neither in the table nor in `detached/`. Find that out first.
    static void checkPartsCanBeClonedToDetached(const DataPartsVector & parts);

    /// Make part state outdated and queue it to remove without timeout
    /// If force, then stop merges and block them until part state became outdated. Throw exception if part doesn't exists
    /// If not force, then take merges selector and check that part is not participating in background operations.
    MergeTreeDataPartPtr outdatePart(MergeTreeTransaction * txn, const String & part_name, bool force, bool clear_without_timeout = true);
    ActionLock stopMergesAndWait();
    ActionLock stopMergesAndWaitForPartition(String partition_id);

    /// Result of `prepareMutationEntry`. Holds the block-number reservation
    /// that must outlive the call to `addPreparedMutationEntry`.
    struct PreparedMutationEntry
    {
        MergeTreeMutationEntry entry;
        Int64 version;
        String mutation_id;
        String additional_info;
        std::unique_ptr<PlainCommittingBlockHolder> block_holder;
        /// The leadership epoch under which the mutation file was published (`leader_election`).
        UInt64 admission_epoch = 0;
    };

    /// Allocate a block number, build the mutation entry, and commit it to disk.
    /// Touches no state guarded by `currently_processing_in_background_mutex`, so
    /// it is safe to call without that lock. The result must subsequently be
    /// passed to `addPreparedMutationEntry` under the mutex.
    /// `admission_epoch` is the leadership epoch the caller captured before its write gate (`assertNotReadonly`).
    PreparedMutationEntry prepareMutationEntry(const MutationCommands & commands, ContextPtr query_context, UInt64 admission_epoch);

    /// Register a prepared mutation in `current_mutations_by_version` and
    /// increment `mutation_counters`. Caller must hold
    /// `currently_processing_in_background_mutex`.
    void addPreparedMutationEntry(PreparedMutationEntry prepared);

    /// Put an entry that `killMutation` had already taken out of
    /// `current_mutations_by_version` back, because the removal of its
    /// `mutation_*.txt` was rejected by the leadership fence and the file
    /// therefore still exists on shared storage. A no-op if the entry is
    /// already there (a takeover reload can re-add it under the new epoch), and
    /// skipped if the leadership was reacquired after `admission_epoch`: the
    /// takeover reload owns the mutation then.
    /// Takes `currently_processing_in_background_mutex` itself.
    void restoreKilledMutationEntry(UInt64 mutation_version, MergeTreeMutationEntry entry, UInt64 admission_epoch);

    /// Under `leader_election`: waits until the lease records `version` as the version of a mutation, and throws if
    /// this node stops being the writable leader of the leadership epoch `epoch` before that. Does nothing otherwise.
    ///
    /// It is called before the file of a mutation is published and before it is removed. A node that acquires the
    /// lease counts the block numbers from at least the recorded version, so the name of the file is not given to
    /// another mutation, and a request of this node that reaches the storage after the lease was lost affects only
    /// the file of its own mutation (see "Versions of mutations" in `MergeTreeLeaderElection`).
    ///
    /// The checks that compare the leadership epoch or the contents of an entry before a file is touched by its
    /// name (`isSameMutation`, `may_remove_unregistered_file`, the ones in `loadMutations` and `clearOldMutations`)
    /// do not rely on it, and they stay: the lease records nothing after it was replaced because it could not be
    /// parsed.
    void recordMutationVersionInLease(UInt64 version, UInt64 epoch);

    /// Under `leader_election`, after the file of a mutation was published and before the mutation is reported as
    /// accepted. The request that publishes the file can reach the storage after the lease of this node has expired
    /// and the next leader has listed the mutations of the table: that leader does not have the mutation and does
    /// not execute it, although the file is there. So the command waits for a renewal of the lease that has started
    /// after the file was published (see `MergeTreeLeaderElection::waitForLeaseRenewalStartedAfterNow`), and fails
    /// if there is none: this node does not know then whether the leader of the table has the mutation, and the
    /// file is left to that leader.
    void confirmLeaseAfterMutationFilePublished(const String & file_name, UInt64 epoch);

    /// Under `leader_election`, after `KILL MUTATION` has removed the file of the mutation and before the cancellation
    /// is reported, for the same reason as `confirmLeaseAfterMutationFilePublished`: a removal that reaches the
    /// storage after the next leader has listed the mutations does not cancel the mutation on that leader.
    void confirmLeaseAfterKilledMutationFileRemoved(const String & mutation_id, UInt64 epoch);

    /// Register a mutation prepared by `prepareMutationEntry` in the in-memory structures
    /// and wake up the merge-mutation task. Returns the mutation version.
    Int64 startMutation(PreparedMutationEntry prepared, ContextPtr query_context);
    /// Wait until mutation with version will finish mutation for all parts
    void waitForMutation(Int64 version, bool wait_for_another_mutation);
    void waitForMutation(const String & mutation_id, bool wait_for_another_mutation) override;
    void waitForMutation(Int64 version, const String & mutation_id, bool wait_for_another_mutation = false);
    void setMutationCSN(const String & mutation_id, CSN csn) override;

    friend struct CurrentlyMergingPartsTagger;
    friend class MergeTreeMergePredicate;
    friend struct PlainCommittingBlockHolder;

    /// `metadata_snapshot` is re-read when the selection waits for running merges (`OPTIMIZE ... FINAL`).
    /// If `deduplicate_metadata_snapshot` is set, no merge is selected when the columns or projections of `metadata_snapshot` differ from it.
    std::expected<MergeMutateSelectedEntryPtr, SelectMergeFailure> selectPartsToMerge(
        StorageMetadataPtr & metadata_snapshot,
        bool aggressive,
        const String & partition_id,
        bool final,
        const StorageMetadataPtr & deduplicate_metadata_snapshot,
        TableLockHolder & table_lock_holder,
        std::unique_lock<std::mutex> & lock,
        const MergeTreeTransactionPtr & txn,
        bool optimize_skip_merged_partitions = false,
        const std::function<void()> & on_wait_for_running_merges = {});

    MergeMutateSelectedEntryPtr selectPartsToMutate(
        const StorageMetadataPtr & metadata_snapshot, PreformattedMessage & disable_reason,
        TableLockHolder & table_lock_holder, std::unique_lock<std::mutex> & currently_processing_in_background_mutex_lock);

    /// Returns a lock for lightweight update according to the update_parallel_mode setting
    std::unique_ptr<PlainLightweightUpdateLock> getLockForLightweightUpdate(const MutationCommands & commands, const ContextPtr & local_context);

    /// For current mutations queue, returns maximum version of mutation for a part,
    /// with respect of mutations which would not change it.
    /// Returns 0 if there is no such mutation in active status.
    UInt64 getCurrentMutationVersion(UInt64 data_version, std::unique_lock<std::mutex> & /* currently_processing_in_background_mutex_lock */) const;
    UInt64 getNextMutationVersion(UInt64 data_version, std::unique_lock<std::mutex> & /* currently_processing_in_background_mutex_lock */) const;

    /// Whether none of `mutation_ids` was removed from `current_mutations_by_version`, e.g. by `KILL MUTATION`.
    bool areMutationsRegistered(const Strings & mutation_ids) const;

    /// A merge writes its result with the column names of the current metadata, so it materializes
    /// every pending metadata mutation (`RENAME COLUMN`, `DROP COLUMN`) by itself. Returns the
    /// mutation version the result part has to carry so that those mutations are not applied to it a
    /// second time, or `nullopt` when the merge must not run at all. `partition_id` is the partition
    /// of the result part: a pending command scoped to another partition is never applied to it and
    /// so does not stand in the way. See #111001.
    std::optional<Int64> getMutationVersionForMergedPart(
        Int64 sources_data_version,
        const String & partition_id,
        std::unique_lock<std::mutex> & /* currently_processing_in_background_mutex_lock */) const;

    /// Returns the maximum level and the maximum mutation version of the outdated parts in a range
    /// (left; right) whose creation was not rolled back, or zeros in case if empty range.
    /// Merges have to be aware of the outdated part's levels and mutation versions inside designated merge range.
    /// When two parts all_1_1_0, all_3_3_0 are merged into all_1_3_1, the gap between those parts have to be verified.
    /// There should not be an unactive part all_1_1_1 or all_1_1_0_9. Otherwise it is impossible to load parts after restart, they intersects.
    /// Therefore this function is used in merge predicate in order to prevent merges over such gaps.
    std::pair<UInt32, Int64> getMaxLevelMutationInBetween(const PartProperties & left, const PartProperties & right) const;

    /// Marks leading non-transactional mutations that have no parts left to process as done and
    /// returns their count. Mutations with version >= `first_just_completed_version` were completed
    /// by the calling event itself, so the current time is stamped as their `finish_time`; with the
    /// default argument nothing is stamped — the caller observed the mutations as done without
    /// knowing their actual completion moment, and `finish_time` stays zero (unknown).
    /// Must be called under `currently_processing_in_background_mutex` (except in the constructor,
    /// where locking is unnecessary — see `loadMutations`).
    size_t markFinishedMutations(UInt64 first_just_completed_version = std::numeric_limits<UInt64>::max());

    /// Removes the entries and the files of the finished mutations that are not kept (all of them with `truncate`).
    /// `cleanup_epoch` is the leadership epoch that the cleanup belongs to: the one of the iteration of the cleanup
    /// thread, or the one that has admitted the partition command. See the comment in the function.
    size_t clearOldMutations(bool truncate, UInt64 cleanup_epoch);

    /// Delete irrelevant parts from memory and disk.
    /// If 'force' - don't wait for old_parts_lifetime.
    size_t clearOldPartsFromFilesystem(bool force = false, bool with_pause_fail_point = false);

    /// Under `leader_election`: stamps every part that is outdated by now with the number of the latest write of
    /// the lease (`IMergeTreeDataPart::removal_lease_sequence`), unless it has a stamp already. Returns false if
    /// there are no outdated parts. See `clearOldPartsFromFilesystem`.
    bool stampOutdatedPartsForReaders();

    /// Under `leader_election`: tells the leader, through the reader file of this server, how recent the set of
    /// parts of this follower is and which parts its queries still hold. See `MergeTreeLeaderElection`.
    void onPartsRefreshedFromSharedStorage(std::chrono::steady_clock::time_point view_time, Names parts_to_keep) override;

    std::optional<String> getObservedMovedPartsMarkOfLeader(std::chrono::steady_clock::time_point time) override;
    std::optional<String> readMovedPartsMarkOfLeader() override;

    void onSourceOfMovedPartReplaced(const DataPartPtr & source) override;
    void releaseSourcesOfMovedParts(bool wait) override;
    /// Forgets the parts that `onSourceOfMovedPartReplaced` keeps. Their directories stay on the storage unless this
    /// server is still the leader in the leadership epoch of the move (`IMergeTreeDataPart::removeIfNeeded`).
    void dropSourcesOfMovedParts();

    /// Under `leader_election`: a follower forgets the mutations whose files the leader has removed.
    void onRefreshedFromSharedStorage() override;
    /// For a `leader_election` follower: loads the entries of the mutations that the leader has added since they were loaded.
    /// Returns whether an entry was added.
    bool loadMutationsAddedByLeader();

    // Partition helpers
    void dropPartsNoWaitNoThrow(const Strings & part_names) override;
    size_t dropPartsSelectedByCleanup(DataPartsVector && parts, UInt64 cleanup_epoch, bool only_empty) override;
    void dropPart(const String & part_name, bool detach, ContextPtr context) override;
    void dropPartition(const ASTPtr & partition, bool detach, ContextPtr context) override;
    void dropPartsImpl(DataPartsVector && parts_to_remove, bool detach, ContextPtr context, UInt64 admission_epoch);
    PartitionCommandsResultInfo attachPartition(const PartitionCommand & command, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context) override;

    void replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr context) override;
    void movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr context) override;

    /// Throws if the table has a non-adaptive part, in any state or detached. Such a part takes its granule size from
    /// `index_granularity` whenever it is loaded, so the setting cannot change under it. Called under
    /// `lockOperationsWithParts`, which `ATTACH`, `REPLACE` and `MOVE PARTITION` hold.
    void checkNoNonAdaptivePartsForGranularityChange() const;

    bool partIsAssignedToBackgroundOperation(const DataPartPtr & part) const override;
    /// Update mutation entries after part mutation execution. May reset old
    /// errors if mutation was successful. Otherwise update last_failed* fields
    /// in mutation entries.
    void updateMutationEntriesErrors(FutureMergedMutatedPartPtr result_part, bool is_successful, const String & exception_message, const String & error_code_name);

    /// Add the rows affected by the commands of mutations in a mutated part to the mutation entries.
    /// Must be called after the part is committed.
    void addAffectedRowsToMutationEntries(const AffectedRowsByMutationCommandsMap & affected_rows);

    /// Return empty optional if mutation was killed. Otherwise return partially
    /// filled mutation status with information about error (latest_fail*) and
    /// is_done. mutation_ids filled with mutations with the same errors,
    /// because we can execute several mutations at once. Order is important for
    /// better readability of exception message. If mutation was killed doesn't
    /// return any ids. A finished mutation whose entry was already removed by
    /// `clearOldMutations` is reported as done.
    std::optional<MergeTreeMutationStatus> getIncompleteMutationsStatus(Int64 mutation_version, std::set<String> * mutation_ids = nullptr,
                                                                        bool from_another_mutation = false) const;

    std::optional<MergeTreeMutationStatus> getIncompleteMutationsStatusUnlocked(Int64 mutation_version, std::unique_lock<std::mutex> & lock,
                                                                        std::set<String> * mutation_ids = nullptr, bool from_another_mutation = false) const;

    std::unique_ptr<PlainCommittingBlockHolder> fillNewPartName(MutableDataPartPtr & part, DataPartsLock & lock);
    std::unique_ptr<PlainCommittingBlockHolder> fillNewPartNameAndResetLevel(MutableDataPartPtr & part, DataPartsLock & lock);

    void startBackgroundMovesIfNeeded() override;
    bool areBackgroundWorkersEnabled() const override { return background_workers_enabled; }
    bool isReadonlyCommitInFlight() const override { return readonly_commit_in_flight; }

    BackupEntries backupMutations(UInt64 version, const String & data_path_in_backup) const;

    /// Attaches restored parts to the storage.
    void attachRestoredParts(
        MutableDataPartsVector && parts,
        const ContextPtr & query_context,
        const std::optional<ZooKeeperRetriesInfo> & zookeeper_retries_info,
        UInt64 admission_epoch) override;

    std::unique_ptr<MergeTreeSettings> getDefaultSettings() const override;

    PreparedSetsCachePtr getPreparedSetsCache(Int64 mutation_id);

    bool isTableReadonly() const;
    void assertNotReadonly() const;

    /// The `table_readonly` setting as it is currently visible in memory, which a settings `ALTER`
    /// changes before the commit. Only the `ALTER` itself, which decides what the transition is,
    /// uses this; everything else must use `isTableReadonly`, which reports the durable value.
    bool isReadonlySettingSet() const;

    /// Starts every background worker that only a writable table runs. Called on startup of a writable
    /// table and again when `table_readonly` is turned back off, so that a table that was attached
    /// read-only regains merges, moves, cleanup, and outdated part loading without a restart.
    /// The statistics refresh and the streaming assignee only read parts; `startup` starts them for
    /// every table, read-only or not, so they are not part of this set.
    ///
    /// Starting allocates and enqueues the scheduling tasks, so it may throw. A started worker
    /// runs nothing while `background_workers_enabled` is unset, which lets the `table_readonly`
    /// 1 -> 0 `ALTER` be exception-safe as a unit: `startBackgroundWorkers` runs before the
    /// metadata commit inside its rollback unit, and `enableBackgroundWorkers` is the only step
    /// after the commit, a plain flag flip that cannot fail. Starting is idempotent.
    ///
    /// `started` receives which assignees the call created, as opposed to found already running,
    /// updated after each one so that it is accurate even when the call throws partway through.
    /// `BackgroundJobsAssignee::start` itself is all or nothing, so an assignee whose activation
    /// threw has no task left behind and is correctly not recorded here.
    /// The rollback of the `ALTER` passes it to `finishBackgroundWorkers`, which tears down exactly
    /// those assignees: a table that had no workers before the failed `ALTER` has none after it,
    /// while the workers of a table that started writable are left as they were.
    struct StartedBackgroundWorkers
    {
        bool operations = false;
        bool moves = false;
    };
    void startBackgroundWorkers(StartedBackgroundWorkers * started = nullptr);
    void finishBackgroundWorkers(const StartedBackgroundWorkers & started) noexcept;
    /// Stops every background task of the table: the periodic refresh tasks, the part loaders, the cleanup
    /// thread and all assignees. Idempotent. Used after `shutdown_called` is set, both by `shutdown` and by a
    /// `startup` or an `ALTER` that armed some tasks and then observed a concurrent `shutdown`.
    void stopAllBackgroundTasks();
    void enableBackgroundWorkers() noexcept;
    void disableBackgroundWorkers() noexcept;
    /// Schedules the merge/mutate and move assignees, the cleanup thread, and the outdated and
    /// unexpected part loaders to run now instead of after their backoff. Used after a
    /// `table_readonly` 1 -> 0 commit, and after the rollback of a failed 0 -> 1 commit, whose
    /// temporary `table_readonly = 1` may have sent a worker that woke up in the commit window into
    /// its backoff with work pending, or a part loader into staying idle. Best effort, never throws.
    void wakeupBackgroundWorkers() noexcept;

    /// Whether the started background workers may do work. Every worker entry point
    /// (`scheduleDataProcessingJob`, `scheduleDataMovingJob`, the cleanup iteration, the outdated and
    /// unexpected part loaders) checks it in addition to `isTableReadonly`, so a worker that wakes up
    /// while a settings `ALTER` has made the table writable in memory but not yet durably cannot queue
    /// a merge, mutation, move, disk cleanup, or part detach/removal that would survive a rolled-back
    /// commit. `startBackgroundMovesIfNeeded` starts nothing while it is unset: the toggle starts the
    /// move assignee itself.
    ///
    /// Set exactly when the table is durably writable and no `table_readonly` commit is in flight:
    /// on the startup of a writable table and after the commit of a `table_readonly` 1 -> 0 `ALTER`;
    /// unset for the whole commit of a 0 -> 1 `ALTER`, from the moment the new value is visible in
    /// memory, and set again only if that commit fails. So the cleanup thread and the outdated part
    /// loader of a table that started writable, whose only guard this is, never start modifying the
    /// disk once the table is durably read-only.
    std::atomic<bool> background_workers_enabled {false};

    /// Whether a settings `ALTER` that turns `table_readonly` off is between making the new value
    /// visible in memory and committing it durably. `changeSettings` publishes the new settings
    /// immediately, but the table becomes durably writable only when `alterTable` returns, and the
    /// `ALTER` holds `alter_lock`, which does not serialize with the `lockForShare` that the write
    /// paths take. Without this flag a concurrent `INSERT`, mutation, `TRUNCATE`, `MOVE PARTITION TO
    /// TABLE` or `REPLACE PARTITION` would pass `assertNotReadonly` inside that window and modify a
    /// table whose failed commit leaves it read-only. `isTableReadonly` therefore reports the old,
    /// durable value while it is set, and the `ALTER` itself uses `isReadonlySettingSet` where it
    /// means the new in-memory value.
    ///
    /// Only the 1 -> 0 direction needs this. A 0 -> 1 `ALTER` makes the table look read-only before
    /// the commit, which merely rejects a concurrent write that a rolled-back commit would have
    /// allowed: conservative, and never a write to a read-only table.
    std::atomic<bool> readonly_commit_in_flight {false};

    /// Whether destructive background cleanup (`clearOldParts*`, `clearOldMutations`, ...)
    /// is currently allowed. When `leader_election` is off this is always true. When on,
    /// the cleanup thread is started/stopped by the leadership callbacks, but a stalled
    /// heartbeat can delay the loss callback past the freshness threshold while another
    /// node legitimately takes over. `isLeader()` includes that freshness check, so the
    /// cleanup iteration re-checks it to fail closed even when the stop callback is delayed.
    bool canRunDestructiveCleanup() const override;

    /// Makes the result `part` of a merge or mutation Active under `txn`, retiring `source_parts`.
    void publishUniqueKeyMerge(
        MutableDataPartPtr & part, const DataPartsVector & source_parts, const MergeTreeTransactionPtr & txn);

    friend class MergeTreeSink;
    friend class MergeTreeSinkPatch;
    friend class MergeTreeData;
    friend class MergePlainMergeTreeTask;
    friend class MutatePlainMergeTreeTask;
    friend class MergeTreeCleanupThread;

    struct DataValidationTasks : public IStorage::DataValidationTasksBase
    {
        DataValidationTasks(DataPartsVector && parts_, ContextPtr context_)
            : parts(std::move(parts_)), it(parts.begin()), context(std::move(context_))
        {}

        DataPartPtr next()
        {
            std::lock_guard lock(mutex);
            if (it == parts.end())
                return nullptr;
            DataPartPtr res = *it;
            ++it;
            return res;
        }

        size_t size() const override
        {
            std::lock_guard lock(mutex);
            return std::distance(it, parts.end());
        }

        mutable std::mutex mutex;
        DataPartsVector parts;
        DataPartsVector::const_iterator it;

        ContextPtr context;
    };

    struct MutationsSnapshot final : public MutationsSnapshotBase
    {
        using MutationsByVersion = std::map<UInt64, std::shared_ptr<const MutationCommands>>;
        MutationsByVersion mutations_by_version;

        MutationsSnapshot() = default;
        MutationsSnapshot(Params params_, MutationCounters counters_, MutationsByVersion mutations_snapshot, DataPartsVector patches_);

        [[nodiscard]] MutationCommands getOnFlyMutationCommandsForPart(const MergeTreeData::DataPartPtr & part) const override;
        [[nodiscard]] std::shared_ptr<MergeTreeData::IMutationsSnapshot> cloneEmpty() const override { return std::make_shared<MutationsSnapshot>(); }
        [[nodiscard]] NameSet getColumnsChangedOnFly() const override;
    };

    class PartMutationBackoffPolicy
    {
        struct PartMutationInfo
        {
            size_t retry_count;
            size_t latest_fail_time_us;
            size_t max_postpone_time_ms;
            size_t max_postpone_power;

            explicit PartMutationInfo(size_t max_postpone_time_ms_)
                            : retry_count(0ull)
                            , latest_fail_time_us(static_cast<size_t>(Poco::Timestamp().epochMicroseconds()))
                            , max_postpone_time_ms(max_postpone_time_ms_)
                            , max_postpone_power(max_postpone_time_ms_ ? static_cast<size_t>(std::log2(max_postpone_time_ms_)) : 0ull)
            {}


            [[nodiscard]] size_t getNextMinExecutionTimeUsResolution() const
            {
                if (max_postpone_time_ms == 0)
                    return static_cast<size_t>(Poco::Timestamp().epochMicroseconds());
                size_t current_backoff_interval_us = (1 << retry_count) * 1000ul;
                return latest_fail_time_us + current_backoff_interval_us;
            }

            void addPartFailure()
            {
                if (max_postpone_time_ms == 0)
                    return;
                retry_count = std::min(max_postpone_power, retry_count + 1);
                latest_fail_time_us = static_cast<size_t>(Poco::Timestamp().epochMicroseconds());
            }

            [[nodiscard]] bool partCanBeMutated() const
            {
                if (max_postpone_time_ms == 0)
                    return true;

                auto current_time_us = static_cast<size_t>(Poco::Timestamp().epochMicroseconds());
                return current_time_us >= getNextMinExecutionTimeUsResolution();
            }
        };

        using DataPartsWithRetryInfo = std::unordered_map<String, PartMutationInfo>;
        DataPartsWithRetryInfo failed_mutation_parts;
        mutable std::mutex parts_info_lock;

    public:

        void resetMutationFailures()
        {
            std::unique_lock _lock(parts_info_lock);
            failed_mutation_parts.clear();
        }

        void removePartFromFailed(const String & part_name)
        {
            std::unique_lock _lock(parts_info_lock);
            failed_mutation_parts.erase(part_name);
        }

        void addPartMutationFailure (const String& part_name, size_t max_postpone_time_ms_)
        {
            std::unique_lock _lock(parts_info_lock);
            auto part_info_it = failed_mutation_parts.find(part_name);
            if (part_info_it == failed_mutation_parts.end())
            {
                auto [it, success] = failed_mutation_parts.emplace(part_name, PartMutationInfo(max_postpone_time_ms_));
                std::swap(it, part_info_it);
            }
            auto& part_info = part_info_it->second;
            part_info.addPartFailure();
        }

        bool partCanBeMutated(const String& part_name)
        {

            std::unique_lock _lock(parts_info_lock);
            auto iter = failed_mutation_parts.find(part_name);
            if (iter == failed_mutation_parts.end())
                return true;
            return iter->second.partCanBeMutated();
        }
    };
    /// Controls postponing logic for failed mutations.
    PartMutationBackoffPolicy mutation_backoff_policy;

    MutationsSnapshotPtr getMutationsSnapshot(const IMutationsSnapshot::Params & params) const override;
};

}
