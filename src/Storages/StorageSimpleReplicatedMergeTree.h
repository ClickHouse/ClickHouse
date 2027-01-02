#pragma once

#include <atomic>
#include <condition_variable>
#include <expected>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <unordered_map>
#include <unordered_set>

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/InterserverIOHandler.h>
#include <Storages/MergeTree/DataPartsExchange.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/MergeTree/ReplicatedTableStatus.h>
#include <Storages/MergeTree/SimpleReplicated/SimpleReplicatedPartEntry.h>
#include <Parsers/SyncReplicaMode.h>
#include <Storages/MutationCommands.h>
#include <Storages/TableZnodeInfo.h>
#include <Common/ActionBlocker.h>
#include <Common/EventNotifier.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Throttler.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <Poco/Event.h>


namespace DB
{

/** The table engine `SimpleReplicatedMergeTree`: a replicated `MergeTree` table with a simplified coordination.
  * See https://github.com/ClickHouse/ClickHouse/issues/13978
  *
  * In contrast to `ReplicatedMergeTree`, there is no replication log, no queues of the replicas and no separate
  * sets of parts of the replicas in Keeper. There is one set of data parts that is common for all replicas,
  * and every replica converges to this set:
  * - it fetches (or produces by a merge or a mutation of local parts) the parts of the common set that it does not have;
  * - it removes the local parts that are covered by the parts of the common set.
  *
  * Inserts, merges, mutations of parts and removal of data are atomic modifications of the common set:
  * - an INSERT adds the nodes of the new parts;
  * - a merge (or a mutation of a part) replaces the nodes of the source parts with the node of the result part.
  *   The node tells how to produce the part, so every replica that has the source parts can produce it.
  *   The first replica that has finished writes the checksums of the result into the node,
  *   and the other replicas compare their results with it and fetch the part if the result differs;
  * - `DROP PARTITION` and similar queries replace the nodes of the removed parts with a node of a special type
  *   (a marker) that covers the removed range of blocks. Every replica removes the covered local parts.
  *   A marker is removed when all replicas have done it, and a replica processes the markers in the order of their creation.
  *
  * The structure in Keeper (the names in braces are placeholders):
  *
  *  {table_path}/metadata           - the description of the table structure; the version of the node is the version of the metadata.
  *  {table_path}/columns            - the list of columns.
  *  {table_path}/incompatible_alter - the version of the metadata of the last ALTER that has dropped or renamed something
  *                                    (a column, an index, a projection). A part that is written with the older metadata
  *                                    cannot be added to the table after such ALTER: the mutation of the ALTER would not be applied to it.
  *                                    So an INSERT checks that the version of this node did not change while the data was being written.
  *  {table_path}/block_number       - the last allocated block number, -1 if there were none. Block numbers are common for all partitions
  *                                    of the table, as in a non-replicated `MergeTree` table. A block number is allocated by the `Increment`
  *                                    request of ClickHouse Keeper, in the same transaction that adds what the number is allocated for:
  *                                    the parts of an INSERT, a mutation or a marker of a removed range. Keeper puts the number
  *                                    into the names and the values of the nodes of the transaction, see `commitWithBlockNumbers`.
  *                                    So the allocations of the replicas do not conflict, and the `increment` feature flag
  *                                    of ClickHouse Keeper is required.
  *  {table_path}/lost_part_count    - the number of the parts that were removed from the common set of parts because no replica had them.
  *                                    It is incremented by the transaction that removes such a part, see `removeLostInsertedPart`.
  *                                    It is shown in the `system.replicas` table.
  *  {table_path}/parts_to_confirm/{part_name}:{replica}
  *                                  - the parts of the replica that another replica has stored by itself as the data
  *                                    of a repeated INSERT, while the replica that has inserted the part can still have it
  *                                    in the temporary directory of the query, see `rememberPartToConfirm`. The value is what
  *                                    identifies the data of the part. Usually there are no such nodes, and the node does not exist.
  *  {table_path}/parts/{partition_id}/{part_name}
  *                                  - the common set of parts, see `SimpleReplicatedPartEntry`.
  *  {table_path}/blocks/{block_id}  - the identifiers of the recently inserted blocks for deduplication. The value is the name of the part.
  *  {table_path}/mutations/{version}
  *                                  - the mutations. The version of a mutation is a block number (the name of the node is the number
  *                                    without padding, as Keeper writes it): the mutation has to be applied
  *                                    to the parts with lesser data versions. The version of the `mutations` node itself
  *                                    is changed whenever a mutation is added or removed.
  *                                    The mutation of an ALTER of metadata also has the metadata that the ALTER has replaced:
  *                                    a replica applies the latest metadata at once, without waiting for the mutations of the previous
  *                                    ALTER queries, and the parts that the mutation of an ALTER is not applied to yet are merged
  *                                    and mutated with the metadata that the table had before it, see `getMetadataAsOfDataVersion`.
  *  {table_path}/replicas/{replica}/host
  *                                  - the address of the replica for fetching parts from it.
  *  {table_path}/replicas/{replica}/is_active
  *                                  - an ephemeral node that exists while the replica is working.
  *  {table_path}/replicas/{replica}/metadata_version
  *                                  - the version of the table metadata that the replica has applied.
  *  {table_path}/replicas/{replica}/mutation_pointer
  *                                  - the version of the last mutation that is done on the replica.
  *  {table_path}/replicas/{replica}/last_commit
  *                                  - the record of the last transaction of the replica that has allocated block numbers:
  *                                    its first block number. The transaction updates the node with a check of its version.
  *                                    If the connection with Keeper is lost during the transaction, the replica finds out from the record
  *                                    whether the transaction was committed, see `commitWithBlockNumbers`.
  *  {table_path}/replicas/{replica}/delay_start_time
  *                                  - the time since which the replica does not have the rows of some part of the common set,
  *                                    0 if it has the rows of all parts. The replica writes it when its delay reaches
  *                                    the `min_relative_delay_to_measure` setting, and the other replicas compare their delays with it,
  *                                    see `getReplicaDelays`. The node does not exist if the replica has never reported a delay.
  *
  * A replica assigns merges by its state in memory, which can be obsolete. Why it cannot break the common set of parts:
  * - a part gets into the set of common parts in memory only when its partition is listed from Keeper (the listing is a consistent
  *   snapshot), or as a result of a merge or a mutation that is assigned by this replica from the parts of that set.
  *   In particular, a part that is inserted by this replica is not added to the set directly;
  * - new parts always get block numbers that are greater than all existing block numbers, and there are no block numbers
  *   that are allocated but not committed. So every part that the replica does not know about has greater block numbers
  *   than all parts of its set, and it cannot be between two parts that are adjacent in the set;
  * - the transaction that assigns a merge removes the nodes of the source parts, so it fails if one of them is already replaced or removed;
  * - the transaction checks the version of the `mutations` node, so the replica knows all mutations
  *   that have to be applied to the source parts, and it does not merge the parts with different sets of applied mutations.
  *
  * A mutation of a part is assigned in the same way, and its transaction checks the version of the `mutations` node as well:
  * the result part gets the version of the last mutation that the replica knows, so the replica must know all mutations before it.
  * That version of the node is written to the entry of the part, and another replica produces the part only when it has loaded
  * the mutations of that version or of a newer one. Then it applies the same mutations, except for the ones that were killed
  * in the meantime (if the results differ because of it, the replica fetches the part from the replica that was the first).
  *
  * There is a rudimentary support for replicas that keep their data on the same storage. When a replica needs a part of the common set,
  * it looks for the directory of the part on its disks first: if another replica has already written the part there, the part is loaded
  * from the disk instead of being fetched or produced, see `tryUseExistingLocalPart`. A replica whose disks are read-only obtains parts
  * only this way, and it never writes to its disks or removes anything from them.
  * The operations of the replicas on the storage are not coordinated, so only one replica can write to a storage, and it is not checked:
  * a replica does not know which replicas use the same storage. Several replicas that write to the same storage corrupt or remove
  * the data of each other (the same names of temporary directories, removal of old parts, removal of the data of a dropped table).
  * The writing replica also removes the old parts and the data of a dropped table while the replicas on read-only disks use them.
  * A protection would need the storage to have an owner that is known to all replicas, and it is not a part of this rudimentary support.
  */
class StorageSimpleReplicatedMergeTree : public MergeTreeData
{
public:
    /// Where the replicas that have a part of the common set are recorded in Keeper.
    enum class PartReplicasLayout : uint8_t
    {
        /// The names of the replicas are in the value of the node of the part. The node is rewritten by every replica that obtains the part.
        InValue,
        /// Every replica that has the part has a child node of the node of the part, `replica:{replica}`.
        /// The value of the node of the part does not have the names, and the replicas that obtain a part do not conflict with each other.
        /// It is the layout of `DistributedMergeTree`, where a part is on a few replicas of many.
        InChildNodes,
    };

    StorageSimpleReplicatedMergeTree(
        const TableZnodeInfo & zookeeper_info_,
        LoadingStrictnessLevel mode,
        const StorageID & table_id_,
        const String & relative_data_path_,
        const StorageInMemoryMetadata & metadata_,
        ContextMutablePtr context_,
        const String & date_column_name,
        const MergingParams & merging_params_,
        std::unique_ptr<MergeTreeSettings> settings_,
        bool need_check_structure,
        PartReplicasLayout part_replicas_layout_ = PartReplicasLayout::InValue);

    ~StorageSimpleReplicatedMergeTree() override;

    void startup() override;
    void flushAndPrepareForShutdown() override;
    void shutdown(bool is_drop) override;

    std::string getName() const override { return getEngineName(); }
    /// The name of the table engine. It is not virtual, so it can be used in the constructor.
    [[nodiscard]] std::string getEngineName() const
    {
        return (part_replicas_layout == PartReplicasLayout::InChildNodes ? "Distributed" : "SimpleReplicated") + merging_params.getModeName() + "MergeTree";
    }

    bool supportsParallelInsert() const override { return true; }
    bool supportsReplication() const override { return true; }

    /// A replica is registered for a part that it inserts by the transaction that tells the name of the part,
    /// and the part is moved to its place right after it. Another replica can ask for the part in between.
    /// It waits while the part can be a part that a query of this replica is adding to the table right now:
    /// as long as a transaction in Keeper and a rename of a directory, and the wait is limited.
    void waitForPartBeingAdded(const String & part_name, bool until_in_working_set) override;
    bool supportsDeduplication() const override { return true; }

    CursorPromotersMap buildPromoters() override;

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

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;

    bool optimize(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        const ASTPtr & partition,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr context) override;

    void alter(const AlterCommands & commands, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    void mutate(const MutationCommands & commands, ContextPtr context) override;

    /// Lightweight updates (patch parts) are not supported yet. The queries that can choose between a lightweight update
    /// and a mutation (`ALTER TABLE ... UPDATE`, `DELETE`) are executed as mutations.
    std::expected<void, PreformattedMessage> supportsLightweightUpdate() const override;

    void waitForMutation(const String & mutation_id, bool wait_for_another_mutation) override;
    std::vector<MergeTreeMutationStatus> getMutationsStatus() const override;
    CancellationCode killMutation(const String & mutation_id) override;
    std::map<std::string, MutationCommands> getUnfinishedMutationCommands() const override;
    MutationCounters getMutationCounters() const override;

    void drop() override;
    void truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &) override;

    void checkTableCanBeRenamed(const StorageID & new_name) const override;
    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;

    /// If several replicas are backed up by one query (`BACKUP ... ON CLUSTER`, a table in a `Replicated` database),
    /// every part is written to the backup by one of the replicas that have it, and the parts covered by the parts of another replica are not written.
    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

    /// The definition of the table in a backup is made of the metadata in Keeper: this replica can lag behind the other replicas
    /// in applying `ALTER` queries, and the parts of the backup can be written by the other replicas.
    void applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const override;

    /// If several replicas are restored by one query, the data is restored by one of them: the parts are added to the common set of parts.
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

    ActionLock getActionLock(StorageActionBlockType action_type) override;
    void onActionLockRemove(StorageActionBlockType action_type) override;

    bool scheduleDataProcessingJob(BackgroundJobsAssignee & assignee) override;

    /// The hook of `DataPartsExchange`.
    ThrottlerPtr getSendsThrottler() const override { return replicated_sends_throttler; }

    /// Wait until the replica has all parts that are in the common set of parts at the moment of the call
    /// (this is what `SYSTEM SYNC REPLICA` does). Returns false on timeout.
    /// There is no replication log and no queue, so the modes of the query mean the following:
    /// - `PULL`: only update what the replica knows about the common set of parts, without waiting for the parts;
    /// - `LIGHTWEIGHT`: wait until the replica has the rows of all parts, but not for the merges and mutations
    ///   of the parts that the replica has;
    /// - `STRICT`: the same as the default mode.
    /// If `source_replicas` is not empty (the `FROM` modifier), only the parts whose data these replicas have are waited for:
    /// after that, these replicas can be dropped without a loss of data.
    bool waitForReplicaToSync(
        SyncReplicaMode sync_mode, const std::unordered_set<String> & source_replicas, UInt64 timeout_milliseconds, ContextPtr query_context);

    /// Allow the next attempt to obtain the parts that are postponed after a failure.
    void retryPostponedPartsNow();

    /// Remove the information about a replica that does not work anymore from Keeper (`SYSTEM DROP REPLICA`).
    static void dropReplica(const zkutil::ZooKeeperPtr & zookeeper, const String & table_path, const String & replica, LoggerPtr logger);

    const String & getZooKeeperName() const { return zookeeper_name; }
    const String & getZooKeeperPath() const { return zookeeper_path; }
    const String & getReplicaName() const { return replica_name; }

    /// Whether the replica has no session with Keeper.
    bool isReadonly() const { return is_readonly; }

    /// Whether the replica cannot accept writes: it has no session with Keeper, or all its disks are read-only.
    /// A replica on read-only disks still follows the common set of parts, so it is not `isReadonly`.
    bool isTableReadOnly() const { return is_readonly || isStaticStorage(); }

    /// The status of the replica for the `system.replicas` table. There is no replication queue:
    /// the parts of the common set that the replica has to obtain are reported in its place.
    using ReplicatedStatus = ReplicatedTableStatus;
    void getStatus(ReplicatedStatus & res, bool with_zk_fields = true);

    /// For how long the replica does not have the rows of the oldest part of the common set that it has to obtain, in seconds.
    /// A merged or mutated part does not count if the replica has its source parts.
    /// If the replica cannot synchronize with Keeper (there is no session, or the last synchronization has failed),
    /// it does not know what it has to obtain, and the delay is not less than the time since its last successful synchronization.
    time_t getAbsoluteDelay() const;
    /// The relative delay is how much the delay of this replica is greater than the least delay of the other active replicas,
    /// as in `ReplicatedMergeTree`. It is calculated only if the absolute delay is not less than `min_relative_delay_to_measure`.
    /// A replica knows only its own delay, so the replicas report their delays in Keeper, see `reportDelayStartTime`.
    /// Throws if the replica has no session with Keeper.
    void getReplicaDelays(time_t & out_absolute_delay, time_t & out_relative_delay) const;

    /// The parts are checked against their checksums. A broken part is only reported: it is not removed and not fetched again.
    DataValidationTasksPtr getCheckTaskList(const CheckTaskFilter & check_task_filter, ContextPtr query_context) override;
    std::optional<CheckResult> checkDataNext(DataValidationTasksPtr & check_task_list) override;

protected:
    friend class SimpleReplicatedMergeTreeSink;
    friend class SimpleReplicatedMergeMutateTask;
    friend class SimpleReplicatedMergePredicate;
    friend class SimpleReplicatedPartsCollector;

    using PartEntry = SimpleReplicatedPartEntry;

    /// A mutation of the table: the value of a node in `{table_path}/mutations`.
    struct MutationEntry
    {
        Int64 version = 0;
        time_t create_time = 0;
        String source_replica;
        std::shared_ptr<const MutationCommands> commands;
        /// The version of the table metadata that the mutation was created along with, or -1 if it does not belong to an `ALTER` of metadata.
        Int64 alter_version = -1;
        /// The metadata that the `ALTER` has replaced (the values of the `metadata` and `columns` nodes), if the mutation belongs to an `ALTER`.
        /// The parts that this mutation is not applied to yet are merged and mutated with it, see `getMetadataAsOfDataVersion`.
        String previous_metadata;
        String previous_columns;

        /// The state on this replica.

        /// The parts of the table were listed from Keeper after the mutation had become known to the replica.
        /// Before that, the replica may not know about some parts that the mutation has to be applied to
        /// (the parts that were inserted on other replicas just before the mutation), so the mutation cannot be considered done.
        bool parts_are_synced = false;
        bool is_done = false;
        time_t finish_time = 0;
        String latest_failed_part;
        time_t latest_fail_time = 0;
        String latest_fail_reason;
        String latest_fail_error_code_name;

        [[nodiscard]] static String znodeName(Int64 version);
        [[nodiscard]] String toString() const;
        static MutationEntry parse(const String & str, Int64 version);
    };

    /// The parts to check by `CHECK TABLE`.
    struct DataValidationTasks : public IStorage::DataValidationTasksBase
    {
        DataValidationTasks(DataPartsVector && parts_, ContextPtr context_)
            : parts(std::move(parts_)), it(parts.begin()), context(std::move(context_))
        {
        }

        DataPartPtr next()
        {
            std::lock_guard lock(mutex);
            if (it == parts.end())
                return nullptr;
            return *(it++);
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

    /// A part of the common set that the replica does not have.
    struct MissingPart
    {
        MergeTreePartInfo info;
        time_t first_seen_time = 0;
        /// The time since which the replica does not have the rows of the part. It is earlier than `first_seen_time`
        /// if the part was added to the table long before the replica has found out about it (the replica was not running),
        /// or if the part has replaced the parts that the replica did not have: a merge or a mutation that is assigned
        /// by another replica does not make this replica less stale, see `forgetReplacedMissingPart`
        /// and `PartEntry::getRowsMissingSince`.
        time_t rows_missing_since = 0;
        /// How the part was created. It is known since the entry of the part is read, see `loadEntriesOfNewMissingParts`.
        std::optional<PartEntry::Type> type;
        /// The replica has all source parts of the merge or of the mutation:
        /// it has the rows of the part, and only the form of the data is behind.
        bool has_source_parts = false;
        size_t num_tries = 0;
        time_t last_try_time = 0;
        /// Do not try to obtain the part until this moment (in milliseconds of the monotonic clock).
        UInt64 postpone_until_ms = 0;
        String last_exception;
        /// There is a task that obtains the part right now.
        bool is_processing = false;
        /// The result of a local merge or mutation differed from what another replica had produced.
        bool must_fetch = false;
        /// The last attempt has failed for that reason. The part will be fetched: it is not an error for a query that waits for the part.
        bool last_failure_is_mismatch = false;
        /// The last attempt has not started a task: the replica has nothing to do for the part right now (`last_exception` is the reason).
        /// For example, the replica does not merge the parts by itself, and another replica has not merged them yet.
        /// It is not an error for a query that waits for the part either.
        bool is_postponed = false;

        /// The kind of the last task that was selected for the part. If there are no free threads for the tasks of some kind,
        /// the parts that need such tasks are skipped, so they do not block the tasks of the other kind.
        enum class TaskKind : uint8_t
        {
            Unknown,
            Fetch,
            MergeOrMutation,
        };
        TaskKind last_task_kind = TaskKind::Unknown;
    };

    /// What changed in Keeper since the last synchronization. It is updated by the watches.
    struct ChangesInKeeper
    {
        std::mutex mutex;
        bool everything = true;
        bool partitions = true;
        std::unordered_set<String> parts_in_partitions;
        bool mutations = true;
        bool metadata = true;
        /// The set of the replicas that are working (only for `DistributedMergeTree`, see `syncReplicasWithKeeper`).
        bool replicas = true;

        /// A watch is identified by its callback, so the same callback is used for all watches of the same node:
        /// otherwise the repeated requests would add more and more watches.
        Coordination::WatchCallbackPtr partitions_watch;
        std::unordered_map<String, Coordination::WatchCallbackPtr> parts_watches;
        Coordination::WatchCallbackPtr mutations_watch;
        Coordination::WatchCallbackPtr metadata_watch;
        Coordination::WatchCallbackPtr replicas_watch;
    };

    /// What to do to obtain a part of the common set.
    struct PartTask
    {
        enum class Type : uint8_t
        {
            Fetch,
            Merge,
            Mutate,
        };

        Type type = Type::Fetch;
        /// The part to obtain. It is not a part of the common set when a source part of a merge is being fetched.
        String part_name;
        /// The part of the common set this task works for.
        String target_part_name;
        /// For Fetch: the replicas to fetch from.
        Strings source_replicas;
        /// For Merge and Mutate.
        PartEntry entry;
        DataPartsVector source_parts;
    };

    /// A part to add to the table with a new block number.
    struct NewPart
    {
        MutableDataPartPtr part;
        /// The identifiers of the blocks for deduplication.
        Strings block_ids;
        /// The part is attached from the `detached` directory or restored from a backup: its mutation version is not kept.
        bool reset_mutation = false;
        /// The part is attached from the `detached` directory: its level is not kept. A restored part keeps its level,
        /// it is reset before by `MergeTreeData::restorePartsFromBackup` when the merge semantics of the backup are not known to be the same.
        bool reset_level = false;
        /// The part had exactly the data of a part of the common set that the replica did not have, and it is already in the table
        /// under the name of that part, see `ensureDuplicatesAreNotLost`. It is a duplicate as a whole, and it is not a new part anymore:
        /// it must not be committed again.
        bool is_stored_as_existing_part = false;
        /// The lock of the temporary directory of a part of an `INSERT`, see `MergeTreeTemporaryPart`. If the query fails when
        /// the replica is registered for the part (or can be registered), the part is not removed with the query:
        /// the storage keeps it along with the lock, see `interrupted_inserted_parts`.
        scope_guard * temporary_directory_lock = nullptr;
    };

    /// The entry of a part of the common set as it is in Keeper.
    struct PartEntryInKeeper
    {
        /// With the replicas that have the part, wherever they are recorded, see `PartReplicasLayout`.
        PartEntry entry;
        /// The version of the node of the part: it is changed when the value is changed.
        Int32 version = -1;
        /// The names of the child nodes of the node of the part (only with `PartReplicasLayout::InChildNodes`).
        /// The node of a part is removed along with them, and it cannot be removed if a child node has appeared in the meantime:
        /// so a transaction that removes the node knows exactly which replicas are registered for the part.
        Strings children;
    };

    using PartsInPartition = std::map<MergeTreePartInfo, String>;

    /// The parameters of the table in Keeper.
    const TableZnodeInfo zookeeper_info;
    const String zookeeper_name;
    const String zookeeper_path;
    const String replica_name;
    const String replica_path;
    const PartReplicasLayout part_replicas_layout;

    MergeTreeDataWriter writer;
    MergeTreeDataMergerMutator merger_mutator;
    DataPartsExchange::Fetcher fetcher;
    /// Is used with `std::atomic_load` and `std::atomic_exchange`.
    InterserverIOEndpointPtr data_parts_exchange_endpoint;
    ThrottlerPtr replicated_fetches_throttler;
    ThrottlerPtr replicated_sends_throttler;

    /// `SYSTEM STOP REPLICATION QUEUES`: the replica does not obtain the parts of the common set,
    /// and it does not assign merges and mutations, see `scheduleDataProcessingJob`.
    ActionBlocker replication_blocker;

    mutable std::mutex current_zookeeper_mutex;
    zkutil::ZooKeeperPtr current_zookeeper;
    zkutil::EphemeralNodeHolderPtr replica_is_active_node;
    /// The identifier of this instance of the table, it is written to the `is_active` node.
    const String active_node_identity;

    /// The replica does not accept writes and does not do background work
    /// while it has no session with Keeper or has not synchronized its state yet.
    std::atomic<bool> is_readonly {true};
    /// When the replica became read-only, zero if it is not read-only. The replica is read-only until it is activated.
    std::atomic<UInt32> readonly_start_time {static_cast<UInt32>(time(nullptr))};
    /// The first synchronization with Keeper after the start of the table is done.
    std::atomic<bool> is_initialized {false};
    std::atomic<bool> shutdown_called {false};
    std::atomic<bool> shutdown_prepared_called {false};
    /// The replica is being removed from Keeper, or it was found to be removed.
    std::atomic<bool> is_replica_removed {false};

    std::mutex shutdown_mutex;
    Poco::Event first_initialization_attempt_done;
    EventNotifier::HandlerPtr session_expired_callback_handler;

    /// Establishes the session with Keeper and initializes the replica after the start and after the session expiration.
    BackgroundSchedulePoolTaskHolder restarting_task;
    /// Synchronizes the state in memory with Keeper when something has changed there.
    BackgroundSchedulePoolTaskHolder sync_task;
    /// The time of the last run of `syncTask` (in milliseconds of the monotonic clock). It is used only by the task.
    UInt64 last_sync_task_time_ms = 0;
    /// Removes old parts, old blocks for deduplication, finished mutations and processed markers of removed ranges.
    BackgroundSchedulePoolTaskHolder cleanup_task;

    std::shared_ptr<ChangesInKeeper> changes_in_keeper;

    /// Allows only one synchronization with Keeper at a time: it is done by the task and by queries.
    std::mutex sync_mutex;
    /// The value of the `replicas/{replica}/delay_start_time` node, which is written only by this replica.
    /// It is not known until the first synchronization. Protected by `sync_mutex`.
    std::optional<time_t> reported_delay_start_time;

    /// Allows only one transaction that allocates block numbers from this replica at a time: the record of the last transaction
    /// of the replica tells the result of one transaction, see `commitWithBlockNumbers`.
    std::mutex commit_mutex;
    /// The version of the `replicas/{replica}/last_commit` node, which is written only by this replica. Protected by `commit_mutex`.
    std::optional<Int32> cached_last_commit_version;

    /// Locked while the parts of the failed `INSERT` queries are being moved to their places, see `interrupted_inserted_parts`.
    /// It is locked before `commit_mutex` and `state_mutex`.
    std::mutex interrupted_inserted_parts_restore_mutex;

    /// Protects everything below up to the end of the section.
    /// It can be locked before the lock of the data parts, but not after it.
    mutable std::mutex state_mutex;
    mutable std::condition_variable state_changed;

    /// What is known to the replica about the common set of parts: partition_id -> parts.
    std::map<String, PartsInPartition> common_parts;
    std::map<String, MissingPart> missing_parts;
    /// The ranges of blocks that were removed since the start of the replica: partition_id -> [(min_block, max_block)].
    /// A part inside such a range must not be added to the working set even if it was obtained
    /// when the marker of the removed range has been already processed and removed from Keeper.
    /// So a range is kept while its marker exists and while a query or a task is obtaining a part inside it, see `reconcileParts`.
    std::unordered_map<String, std::vector<std::pair<Int64, Int64>>> removed_ranges;
    /// The markers of removed ranges that are processed by this replica.
    std::set<String> processed_drop_markers;
    /// Incremented when the state is synchronized with Keeper.
    UInt64 sync_generation = 0;
    String last_sync_exception;
    time_t last_sync_time = 0;
    /// The parts that are being added to the common set by the queries on this replica
    /// and are not added to the working set of the replica yet.
    /// The name of a part has its block number, which is allocated by the transaction that adds the part to the common set,
    /// so the name is put here after the transaction. In between, the query is counted in `commits_with_unknown_part_names`:
    /// a part of the common set that the replica is registered for can be a part of such a query. See `mayBeBeingCommitted`.
    SetWithMemoryTracking<String> parts_being_committed;
    size_t commits_with_unknown_part_names = 0;
    /// The parts of `parts_being_committed` that are not moved to their places on the disks yet. The other replicas know
    /// about such a part already, and a request of another replica for it waits, see `waitForPartBeingAdded`.
    SetWithMemoryTracking<String> parts_being_moved_to_their_places;
    /// The parts of the `INSERT` queries that have failed after the transaction that registers the replica for the parts
    /// (or when the result of the transaction has remained unknown) and before the parts were moved to their places.
    /// The data of such a part is not removed with the query, see `restoreInsertedPartsOnStart`.
    struct InterruptedInsertedPart
    {
        /// It is declared before the part: the directory is held as a directory that is in use until the part is destroyed.
        scope_guard directory_holder;
        MutableDataPartPtr part;
        /// The name of the temporary directory of the part.
        String directory;
        /// The hash of the columns and the checksums of the part, as in the entry of the part in Keeper.
        String header;
        /// The result of the transaction of the query is not known: it can be committed, and it can even be committed later.
        bool is_result_unknown = false;
        /// The block number that the transaction has allocated for the part, if the result of the transaction is known.
        std::optional<Int64> block_number;
        /// The number of the parts of the transaction: its block numbers are consecutive.
        size_t num_parts_of_transaction = 0;
        /// The part was looked for in the common set, and it is not known whether the replica is registered for it:
        /// not all parts of the common set were looked at. It is kept until the replica has all parts that it is registered for.
        bool is_scanned = false;
    };
    using InterruptedInsertedParts = VectorWithMemoryTracking<InterruptedInsertedPart>;
    InterruptedInsertedParts interrupted_inserted_parts;
    /// The parts that are being fetched right now. A part can be needed by two tasks at once:
    /// as a part of the common set and as a source part of a merge that was assigned in the meantime.
    std::set<String> currently_fetching_parts;
    /// The parts that were added to the working set, while the replica is not registered as having them yet,
    /// or it is not known if it is registered: the request to Keeper is in progress, or it has failed.
    /// In the latter case it is repeated by `syncWithKeeper`, see `registerReplicaForObtainedParts`.
    SetWithMemoryTracking<String> parts_to_register;

    std::map<Int64, MutationEntry> mutations;
    /// The mutations that were done on all replicas and removed from Keeper, while the replica still has the parts
    /// that were replaced by them. A query takes its parts first and the mutations after that, so it can have such parts,
    /// and their rows are read with the commands of these mutations, see `getMutationsSnapshot`.
    /// The commands are not for the parts that have appeared after the mutation (a part with the older metadata
    /// that is attached later, for example): for them the mutation is forgotten when it is removed from Keeper, on every replica.
    /// The mutations are forgotten along with the parts from before them, see `forgetRemovedMutations`.
    std::map<Int64, MutationEntry> removed_mutations;
    /// The version of the `mutations` node that corresponds to `mutations`.
    Int32 mutations_node_version = -1;
    /// The counters of the mutations that are not done.
    MutationCounters mutation_counters;
    /// The versions of the mutations that were removed before they were done (killed).
    std::set<Int64> killed_mutations;
    /// The number of the queries of this replica that are creating a mutation right now, and the mutations of this replica
    /// that were loaded from Keeper in the meantime. The version of a mutation is a block number that is allocated
    /// by the transaction that creates it, so the query knows it only after the transaction. A mutation can be loaded
    /// by the synchronization, done on all replicas and removed from Keeper before its query continues (the query can take long
    /// to find out whether its transaction was committed, see `commitWithBlockNumbers`). Such a mutation must not look like a mutation
    /// that was killed right after it was created, see `loadCreatedMutation`.
    size_t mutations_being_created = 0;
    SetWithMemoryTracking<Int64> mutations_loaded_while_being_created;
    Int64 mutation_pointer_in_keeper = -1;

    /// The value and the version of the `incompatible_alter` node. They are updated after the metadata of that ALTER is applied on this replica.
    Int64 last_incompatible_alter_metadata_version = 0;
    Int32 incompatible_alter_node_version = -1;

    /// --- The end of the section protected by `state_mutex`. ---

    /// The creation times of the nodes in `blocks`. It is used only by the cleanup task.
    std::map<String, Int64> cached_block_creation_times;

    /// The version of the metadata that this replica has written to `replicas/{replica}/metadata_version` in Keeper.
    /// It is less than the version of the metadata in memory if the request to Keeper has failed after the metadata was applied,
    /// then the version is written by the next synchronization. The mutex is also held while the metadata is being applied.
    std::mutex reported_metadata_version_mutex;
    Int32 reported_metadata_version TSA_GUARDED_BY(reported_metadata_version_mutex) = -1;

    /// Writes the version of the metadata in memory to Keeper if it is not written yet.
    void reportAppliedMetadataVersion(const zkutil::ZooKeeperPtr & zookeeper);

    std::mutex metadata_apply_mutex;
    std::condition_variable metadata_applied;

    /// --- Keeper ---

    zkutil::ZooKeeperPtr tryGetZooKeeper() const;
    zkutil::ZooKeeperPtr getZooKeeper() const;
    void setZooKeeper(zkutil::ZooKeeperPtr zookeeper);
    void assertNotReadonly() const;
    /// Throws if the replica cannot change the data or the state of the table: it is readonly, or its disks are read-only.
    /// The queries that only read, wait or sync (such as `SYSTEM SYNC REPLICA`) need only `assertNotReadonly`.
    void assertCanWrite() const;
    /// Throws if the table is shut down or the query is cancelled. It is called in the loops that wait for something.
    void checkCanContinueWaiting(const ContextPtr & query_context) const;

    /// The replicas that a synchronous query waits for, each with the `czxid` of its node in Keeper. The name of a replica
    /// is not enough: a replica can be dropped and created again with the same name while the query waits, and the new replica
    /// is not what the query waits for, the same as a replica that is created later with a new name.
    /// The names and the `czxid` are of the same moment: a replica that is created again while they are read is not mixed in.
    using ReplicasToWait = std::vector<std::pair<String, int64_t>>;
    ReplicasToWait getReplicasToWait(const zkutil::ZooKeeperPtr & zookeeper, const ContextPtr & query_context) const;
    /// The replicas from `replicas_to_wait` that still exist and are not created again. It must be called after reading
    /// the state of the replicas: if a replica is the same after the read, the state that was read belongs to it.
    NameSet getRemainingReplicasToWait(const zkutil::ZooKeeperPtr & zookeeper, const ReplicasToWait & replicas_to_wait) const;

    String getPartPath(const String & partition_id, const String & part_name) const;
    String getPartPath(const MergeTreePartInfo & info, const String & part_name) const;
    String getPartitionPath(const String & partition_id) const;
    String getEndpointName() const;
    /// The same for another replica of the table.
    [[nodiscard]] String getEndpointNameOfReplica(const String & replica) const;
    /// The value of the `host` node of this replica, see `ReplicatedMergeTreeAddress`.
    [[nodiscard]] String getAddressOfThisReplica() const;
    Strings getActiveReplicas(const zkutil::ZooKeeperPtr & zookeeper) const;

    /// The node of a `DistributedMergeTree` table with the ephemeral nodes of the replicas that are working.
    static constexpr auto ACTIVE_REPLICAS_NODE = "active_replicas";

    /// Create the nodes of the table if they do not exist, and the nodes of the replica.
    /// If the table already exists, check that its structure is the same.
    /// If the replica has data parts (`has_local_parts`), the table must already exist: the parts are compared with its common set of parts.
    /// Without `need_check_structure` the table in Keeper can have a newer structure, and the replica applies it after it is created:
    /// it is for a query of a `Replicated` database that is executed after the table was altered by another replica.
    void createTableAndReplicaInKeeper(const zkutil::ZooKeeperPtr & zookeeper, bool has_local_parts, bool need_check_structure);
    /// A replica with the same name could exist before, and it is not removed from the entries of the parts when it is dropped.
    /// Remove the name from the entries of all parts before the replica is created: the new replica does not have these parts and their rows.
    /// Returns false if the table is being removed from Keeper.
    bool removeReplicaFromPartEntries(const zkutil::ZooKeeperPtr & zookeeper) const;
    /// It is called after a replica is removed. If it was the last one, the query becomes the only one that removes the nodes of the table.
    static void removeTableFromKeeperIfNoReplicas(const zkutil::ZooKeeperPtr & zookeeper, const String & table_path, LoggerPtr logger);
    /// Removes the nodes of a table that has no replicas. It is called by the query that holds `drop_lock` (the `dropped/lock` node).
    /// Returns false if the nodes are not removed completely.
    static bool removeTableNodesFromKeeper(
        const zkutil::ZooKeeperPtr & zookeeper, const String & table_path, const zkutil::EphemeralNodeHolder::Ptr & drop_lock, LoggerPtr logger);
    /// The nodes of a table whose last replica was removed (it has the `dropped` node) are removed, if nobody is removing them right now.
    /// Returns false if another query is removing them.
    static bool tryRemoveLeftoversOfRemovedTable(const zkutil::ZooKeeperPtr & zookeeper, const String & table_path, LoggerPtr logger);

    /// --- The tasks ---

    void restartingTask();
    void tryInitializeReplica();
    /// Throws `INCOMPATIBLE_COLUMNS` if the replica has applied the latest version of the metadata in Keeper,
    /// but its local structure is different, for example, if the table is attached with a different definition.
    void checkLocalStructureIsTheSameAsInKeeper(const zkutil::ZooKeeperPtr & zookeeper);
    /// Tells that the replica is working: creates its ephemeral nodes.
    virtual void activateReplica(const zkutil::ZooKeeperPtr & zookeeper);
    /// Removes the ephemeral nodes of the replica if the session is still alive.
    virtual void deactivateReplica();
    void partialShutdown();
    /// The part of `partialShutdown` that does not depend on the engine: the replica stops following the state in Keeper.
    void stopSynchronization();

    void syncTask();
    void cleanupTask();

    Coordination::WatchCallbackPtr makeWatchCallback(std::function<void(ChangesInKeeper &)> on_change);

    /// --- Synchronization of the state with Keeper ---

    /// Read what has changed in Keeper and update the state in memory.
    void syncWithKeeper(const zkutil::ZooKeeperPtr & zookeeper);
    void syncPartsWithKeeper(
        const zkutil::ZooKeeperPtr & zookeeper, bool sync_all_partitions, bool sync_list_of_partitions, std::unordered_set<String> partitions_to_sync);
    void syncMutationsWithKeeper(const zkutil::ZooKeeperPtr & zookeeper);
    /// Returns false if the new metadata cannot be applied right now, then it has to be tried again later.
    bool syncMetadataWithKeeper(const zkutil::ZooKeeperPtr & zookeeper);

    /// Compare the common set of parts with the local set of parts:
    /// find the parts that the replica has to obtain and remove the parts that were removed from the table.
    void reconcileParts(const zkutil::ZooKeeperPtr & zookeeper);
    /// Forget about a part that is not in the common set of parts anymore and is not being obtained.
    /// If the replica does not have the rows of the part, and the part is replaced by a part that the replica has to obtain,
    /// the latter takes over the time since which the rows are missing. Returns the iterator to the next part.
    /// Requires `state_mutex`.
    std::map<String, MissingPart>::iterator forgetReplacedMissingPart(std::map<String, MissingPart>::iterator it, const DataPartsAnyLock & parts_lock);
    /// Remembers what the entry of a part that the replica does not have tells: how the part was created, whether the replica
    /// has its source parts, and since when the replica does not have its rows, see `PartEntry::getRowsMissingSince`.
    /// Returns true if the replica has found out that it has the source parts.
    bool updateMissingPartFromEntry(const String & part_name, const PartEntry & entry);
    /// Reads the entries of the parts that the replica has just found out about. So the delay of the replica is known
    /// when the synchronization is finished, before the tasks that obtain the parts are selected.
    void loadEntriesOfNewMissingParts(const zkutil::ZooKeeperPtr & zookeeper);
    /// The time since which the replica does not have the rows of some part of the common set, 0 if it has the rows of all parts.
    /// Requires `state_mutex`.
    time_t getDelayStartTime() const;
    /// Write that time to Keeper for the other replicas if it has changed, see `getReplicaDelays`.
    /// A delay that is less than `min_relative_delay_to_measure` is reported as no delay: usually a replica obtains
    /// a new part of the common set at once, and it does not write anything to Keeper for that. Requires `sync_mutex`.
    void reportDelayStartTime(const zkutil::ZooKeeperPtr & zookeeper);
    /// Check the local parts after the start of the table.
    void checkPartsOnStart(const zkutil::ZooKeeperPtr & zookeeper);

    /// The transaction of an `INSERT` registers the replica for its parts, and the parts are moved from the temporary directories
    /// of the query to their places after the transaction, because their names have the block numbers that the transaction allocates.
    /// In between, the replica is registered for the parts whose data is in the temporary directories, and the other replicas
    /// and the queries rely on the registration: an `INSERT` with a quorum counts it, an `INSERT` of the same data is skipped
    /// as a duplicate of a part that is not lost, and in `DistributedMergeTree` a merge can be assigned to the part.
    /// So the data of a part that the replica is registered for (or can be registered for) is never removed by the replica,
    /// and it is moved to its place as soon as the replica can do it:
    /// - if the server is stopped in between, the directories stay on the disks. When the replica starts, before it accepts queries,
    ///   it finds the directory of every such part by the checksums that the entry of the part has, and moves it to its place.
    ///   The directories that are not found are kept in `interrupted_inserted_parts` until the replica has obtained all parts
    ///   of the common set: a part that the replica is registered for is looked for among them before it is considered lost.
    /// - if the query fails in between, or the result of its transaction remains unknown, the parts are kept
    ///   in `interrupted_inserted_parts` instead of being removed with the query, and they are moved to their places in background.
    ///   Such a part is removed only when it is known that the replica is not registered for it.
    void restoreInsertedPartsOnStart(const zkutil::ZooKeeperPtr & zookeeper);
    void restoreInterruptedInsertedParts(const zkutil::ZooKeeperPtr & zookeeper);

    /// Keeps the parts of a failed `INSERT` that are still temporary parts, see `interrupted_inserted_parts`.
    /// `first_block_number` is the first block number of the transaction of the query if it is committed,
    /// and nothing if its result is unknown.
    void keepInterruptedInsertedParts(std::vector<NewPart> & parts, const std::vector<String> & headers, std::optional<Int64> first_block_number);

    /// Finds the parts of the common set that this replica is registered for and does not have among the parts
    /// that are kept in the temporary directories (they are grouped by the partition), and moves them to their places.
    /// The parts that are found are removed from `candidates`. Returns false if not all parts of the common set were looked at,
    /// so it is not known whether the replica is registered for the remaining parts.
    /// With `all_candidates_are_known` the candidates are all temporary directories of the replica (it is so when the replica starts):
    /// a part that is not among them is not on the replica.
    using InterruptedInsertedPartsByPartition = MapWithMemoryTracking<String, InterruptedInsertedParts>;
    bool restoreInsertedParts(
        const zkutil::ZooKeeperPtr & zookeeper, InterruptedInsertedPartsByPartition & candidates, size_t & num_restored, bool all_candidates_are_known);

    /// A replica that stores the data of a repeated `INSERT` as the part that another replica has inserted (see `ensureDuplicatesAreNotLost`)
    /// can merge or mutate the part at once, while the replica that has inserted the part can still have it in the temporary directory
    /// of the query: then the entry of the part is not in the common set when that replica looks for the part.
    /// So the replica that stores the data records what identifies the data of the part for the replica that has inserted it,
    /// in the node `{table_path}/parts_to_confirm/{part_name}:{replica}`. That replica looks at the records
    /// when it moves its parts to their places, and removes them.
    struct PartToConfirm
    {
        String part_name;
        /// The replica that has inserted the part.
        String replica;
        /// The hash of the columns and the checksums of the part, as in the entry of the part.
        String header;
        String path;
    };
    using PartsToConfirm = VectorWithMemoryTracking<PartToConfirm>;
    void rememberPartToConfirm(const zkutil::ZooKeeperPtr & zookeeper, const String & part_name, const PartEntry & entry);
    /// The records about the parts of this replica, or of all replicas.
    PartsToConfirm getPartsToConfirm(const zkutil::ZooKeeperPtr & zookeeper, bool of_all_replicas = false) const;
    /// Removes the records about the parts that this replica has, and the records of the replicas that were removed.
    void clearPartsToConfirm(const zkutil::ZooKeeperPtr & zookeeper);

    /// Moves a part from the temporary directory of an `INSERT` to the place of the part `part_name`.
    /// Returns false if the part is not needed anymore (for example, its range of blocks was removed in the meantime).
    bool restoreInsertedPart(InterruptedInsertedPart & candidate, const MergeTreePartInfo & info, const String & part_name);

    /// If the part `part_name` is among the parts that are kept after the failed `INSERT` queries (it is found by the checksums),
    /// moves it to its place. It is called when the replica finds out that it is registered for a part that it does not have,
    /// before the part is considered lost. Returns true if the replica has the part after that.
    bool tryRestoreInterruptedInsertedPart(const MergeTreePartInfo & info, const String & part_name, const String & header);

    /// What is compared when the part in a temporary directory is looked for: the hash of the columns and of the uncompressed data.
    /// See `arePartHeadersEqual`.
    [[nodiscard]] static String getPartHeaderDigest(const String & header);

    /// The number of replicas that a part gets to when the table has `num_replicas` replicas: all of them.
    /// In `DistributedMergeTree` a part is stored on some of the replicas, and an `INSERT` with a quorum cannot wait for more of them.
    [[nodiscard]] virtual size_t getNumberOfReplicasOfPart(size_t num_replicas) const { return num_replicas; }

    /// --- The points where `DistributedMergeTree` differs: a replica of it has only some of the parts of the common set. ---

    /// Whether the replica has to obtain a part of the common set that it does not have, as far as it can tell without the entry
    /// of the part. Requires `state_mutex`.
    virtual bool shouldObtainPart(const MergeTreePartInfo & /*info*/, const String & /*part_name*/) { return true; }
    /// The same when the entry of the part is read from Keeper. If it returns false, the replica forgets about the part
    /// until `shouldObtainPart` tells otherwise.
    virtual bool shouldObtainPartByEntry(const MergeTreePartInfo & /*info*/, const String & /*part_name*/, const PartEntryInKeeper & /*entry*/) { return true; }
    /// Updates what the replica knows about the other replicas. It is called by `syncWithKeeper` before the parts are compared
    /// with the common set, if `ChangesInKeeper::replicas` is set.
    virtual void syncReplicasWithKeeper(const zkutil::ZooKeeperPtr & /*zookeeper*/) {}
    /// It is called at the end of `syncWithKeeper`.
    virtual void onSyncedWithKeeper(const zkutil::ZooKeeperPtr & /*zookeeper*/) {}
    /// The minimum time between two runs of `syncTask`, zero if it is not limited. The queries that synchronize the state
    /// by themselves (`SYSTEM SYNC REPLICA`, `OPTIMIZE`) are not limited.
    [[nodiscard]] virtual UInt64 getMinPeriodOfSyncTaskMs() const { return 0; }
    /// Fills what the entry of a part that this replica has written tells besides the value, see `PartEntry::shared_disks`.
    /// The part is not at its place yet: it will have the name `new_part_name` (with a placeholder instead of the block number,
    /// see `commitWithBlockNumbers`).
    virtual void fillSharedDisksOfNewPart(PartEntry & /*entry*/, const DataPartPtr & /*part*/, const String & /*new_part_name*/) const {}
    /// Whether the result of a merge or of a mutation is produced by one replica, and the other replicas fetch it.
    /// Otherwise every replica that has the source parts produces the part by itself.
    [[nodiscard]] virtual bool isPartProducedByOneReplica() const { return false; }
    /// If `isPartProducedByOneReplica`: makes this replica the one that produces the part. Returns false if another replica
    /// is producing it (`reason` is why). It is undone by `stopProducingPart`. `entry_in_keeper` is the entry of the part
    /// as it was read just before: if it tells that another replica is producing the part, nothing is asked from Keeper.
    virtual bool tryStartProducingPart(
        const zkutil::ZooKeeperPtr & /*zookeeper*/, const MergeTreePartInfo & /*info*/, const String & /*part_name*/,
        const PartEntryInKeeper & /*entry_in_keeper*/, String & /*reason*/) { return true; }
    virtual void stopProducingPart(const String & /*part_name*/) {}
    /// Adds the requests that record where this replica has the part, besides its name, to the transaction that registers
    /// the replica for the part: `DistributedMergeTree` records the disk of the part if the disk is shared between the replicas.
    virtual void addRequestsOfRegisteredPart(
        Coordination::Requests & /*ops*/, const String & /*path*/, const PartEntryInKeeper & /*current*/,
        const MergeTreePartInfo & /*info*/, const String & /*part_name*/) const {}
    /// Whether a part can be fetched from one of these replicas, as far as this replica knows: `DistributedMergeTree` knows
    /// which replicas work. If a part that is produced by one replica cannot be fetched from any replica that has it
    /// (the replica that has produced it has stopped), the part is produced again from its source parts.
    [[nodiscard]] virtual bool canFetchFromAnyOf(const Strings & /*replicas*/) const { return true; }
    /// Whether it is known without asking Keeper that all these replicas of the table exist (they were not removed).
    [[nodiscard]] virtual bool areReplicasKnownToExist(const Strings & /*replicas*/) const { return false; }
    /// Whether a part of the common set can be replaced with the result of a merge or of a mutation.
    /// In `DistributedMergeTree` a part is not merged until enough replicas store it: the merge would make
    /// the replicas that are obtaining the part obtain nothing.
    [[nodiscard]] virtual bool canReplaceSourcePart(const MergeTreePartInfo & /*info*/, const PartEntryInKeeper & /*entry*/) const { return true; }
    /// Whether the mutation is applied to the parts that this replica does not have and does not obtain,
    /// for a query that waits for the mutation. It is called without `state_mutex`.
    virtual bool isMutationAppliedToPartsOfOtherReplicas(Int64 /*version*/) { return true; }
    /// A source part of a merge that this replica does not have, to be read from another replica.
    /// Returns nullptr if the source parts of a merge must be on this replica.
    virtual DataPartPtr tryGetSourcePartOfAnotherReplica(const PartEntry & /*entry*/, const String & /*source_part_name*/) { return nullptr; }

    /// --- Operations with the common set of parts in memory. They require `state_mutex`. ---

    void addCommonPart(const String & part_name);
    void removeCommonPart(const String & part_name);
    bool hasCommonPart(const MergeTreePartInfo & info, const String & part_name) const;
    /// Returns the name of the part of the common set that contains the specified part (it can be the part itself), or an empty string.
    String getContainingCommonPart(const MergeTreePartInfo & info) const;
    bool isInRemovedRange(const MergeTreePartInfo & info) const;
    void addRemovedRange(const MergeTreePartInfo & marker_info);
    void forgetRemovedRange(const MergeTreePartInfo & marker_info);
    /// Whether there are no parts of the common set between two parts of the same partition.
    bool areAdjacentInCommonSet(const MergeTreePartInfo & left, const MergeTreePartInfo & right) const;

    static bool isDropMarker(const MergeTreePartInfo & info);
    /// The name of a marker of a removed range. A name in the old format contains a range of dates: the whole month is used.
    String getDropMarkerName(const MergeTreePartInfo & marker_info) const;
    /// Whether a part of the common set covers the part. A marker of a removed range covers the parts by their block numbers only.
    static bool containsPart(const MergeTreePartInfo & common_info, const MergeTreePartInfo & info);

    /// --- Entries of parts in Keeper ---

    /// The name of the child node of the node of a part that tells that the replica has the part (`PartReplicasLayout::InChildNodes`).
    static String getReplicaNodeName(const String & replica);
    /// The replica of a child node of the node of a part, if it is a node of a replica.
    static std::optional<String> tryGetReplicaOfNodeName(const String & node_name);
    /// The name of the child node of the node of a part that tells that the part is on a disk that is shared between the replicas.
    static String getSharedDiskNodeName(const String & disk);

    /// Reads the entry of a part. Returns false if there is no such node.
    [[nodiscard]] bool tryReadPartEntry(const zkutil::ZooKeeperPtr & zookeeper, const String & path, PartEntryInKeeper & res) const;
    /// The same for many parts. An element is empty if there is no such node.
    [[nodiscard]] std::vector<std::optional<PartEntryInKeeper>> tryReadPartEntries(const zkutil::ZooKeeperPtr & zookeeper, const Strings & paths) const;

    /// The value of the node of a part.
    [[nodiscard]] String getPartEntryValue(const PartEntry & entry) const;
    /// Adds the requests that create the node of a part with the replicas of `entry` registered for it.
    void addCreatePartRequests(Coordination::Requests & ops, const String & path, const PartEntry & entry) const;
    /// How many requests `addCreatePartRequests` adds for the entry.
    [[nodiscard]] size_t getNumberOfCreatePartRequests(const PartEntry & entry) const;
    /// Adds the requests that replace the entry `current` (as it was read from Keeper) with `new_entry`. The transaction fails
    /// if the value of the node was changed in the meantime, or if a registration that it changes was changed.
    /// Returns false if there is nothing to change.
    bool addUpdatePartRequests(Coordination::Requests & ops, const String & path, const PartEntryInKeeper & current, const PartEntry & new_entry) const;
    /// Adds the requests that remove the node of a part if it is as it was read from Keeper: the value is not changed,
    /// and no replica has registered itself for the part or has removed its registration in the meantime.
    void addRemovePartRequests(Coordination::Requests & ops, const String & path, const PartEntryInKeeper & current) const;
    /// Adds the request that removes the node of a part whatever its state is.
    void addRemovePartRequestWithoutChecks(const zkutil::ZooKeeperPtr & zookeeper, Coordination::Requests & ops, const String & path) const;
    /// Whether a transaction with the requests above has failed because the node of the part was changed or removed
    /// by another replica in the meantime, so the entry has to be read again.
    static bool isPartEntryConflict(Coordination::Error code);

    /// The value for `PartEntry::part_header`.
    static String getPartHeader(const DataPartPtr & part);
    /// Whether the parts with these headers have the same data: the same columns and the same checksums of the uncompressed data.
    /// The compressed data can be different: the settings of a table are not replicated, so the replicas can compress the data differently.
    static bool arePartHeadersEqual(const String & left, const String & right);
    /// Throws if the headers are different, see `arePartHeadersEqual`.
    static void checkPartHeadersAreEqual(const String & expected, const String & actual, const String & part_name);

    /// Compares the header of a part of this replica with the entry of the part: throws if a replica has the part with another header;
    /// if nobody has the part, sets the header in the entry. Returns true if the entry was changed.
    bool checkPartHeaderInEntry(const zkutil::ZooKeeperPtr & zookeeper, PartEntry & entry, const String & header, const String & part_name) const;

    /// Add this replica to the list of the replicas that have the part. Returns false if there is no such part in the common set.
    /// If `header_to_check` is not empty: if nobody has produced the part yet, set its header; otherwise check that the header is the same (throws if not).
    ///
    /// A replica that is registered for a part has the part: the registration is counted by the queries that wait for the replicas,
    /// and the entry of the result of a merge inherits it, see `prepareReplacementOfSourceParts`. So a caller that registers
    /// the replica before the part is visible passes `may_be_registered`. It is set when the request is sent: its result
    /// can be unknown if the request fails. From that moment the caller makes the part visible, also if it fails after that:
    /// the part is on the disk under its name, so the replica has it after a restart as well.
    /// The registration is never left to be removed later: the request that removes it could fail too.
    bool registerReplicaForPart(
        const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name, const String & header_to_check,
        bool * may_be_registered = nullptr);
    /// The replica does not have the part that it is registered for. If the part is replaced with the result of a merge
    /// or of a mutation in the meantime, the registration that the entry of the result has inherited is removed as well.
    void unregisterReplicaForPart(const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name);
    /// The replica has made a part visible, and it is not known if it is registered as having the part:
    /// the request is repeated by `syncWithKeeper`, see `parts_to_register`.
    void registerReplicaForPartLater(const String & part_name);
    /// The local part differs from the part of the common set, or it is not there: it is moved to the detached directory
    /// (or only removed from the working set, if the disks are read-only).
    void removeUnexpectedPart(const DataPartPtr & part);
    /// Tells that this replica has the rows of a part that is not in the common set anymore: the part was replaced with the result
    /// of a merge or a mutation that the replica does not have, and the replica has obtained the part after that.
    /// It is written to the entry of the part of the common set that contains the part, see `PartEntry::replicas_with_some_sources`.
    void registerReplicaForSourcePart(const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name);
    /// Prepares the replacement of the source parts of `entry` in the common set with the result of their merge or mutation:
    /// adds the requests that remove the entries of the source parts if they are not changed,
    /// and writes to `entry` the replicas that have the data of the source parts,
    /// see `PartEntry::replicas_with_sources` and `PartEntry::replicas_with_some_sources`.
    /// Returns false if some of the source parts is not in the common set anymore.
    bool prepareReplacementOfSourceParts(
        const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id, PartEntry & entry, Coordination::Requests & ops) const;

    /// Removes an inserted part that no replica is registered as having from the common set of parts,
    /// and increments the `lost_part_count` node, by one transaction. The node of the part is replaced
    /// with a marker of its range, as `DROP PART` does it: a replica that has fetched the part and has not registered itself yet
    /// removes the part from its working set and keeps a copy of it in the `detached` directory, see `processDropMarkers`.
    /// The blocks of the part for deduplication are removed after that, as `DROP PART` does it, see `removeBlocksOfRemovedParts`.
    /// Returns false if the node of the part was changed in the meantime (`version` is its version).
    bool removeLostInsertedPart(
        const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name, const PartEntryInKeeper & current);

    /// --- Block numbers ---

    /// Allocates `count` block numbers and executes the requests atomically with it.
    ///
    /// The block numbers are allocated by the `Increment` request of ClickHouse Keeper (the `increment` feature flag is required),
    /// so the allocations of the replicas do not conflict, and nothing is read or retried to allocate a block number.
    /// A block number is not known before the transaction: `make_requests` is called for every block number
    /// (with its index from zero) and adds the requests that use it with `placeholder` instead of the block number,
    /// in the paths and in the values of the nodes, and Keeper puts the block number there. `make_requests` can be called
    /// again for all block numbers if the transaction is repeated.
    ///
    /// The transaction also writes its first block number to the `replicas/{replica}/last_commit` node, with a check of the version of the node.
    /// If the connection with Keeper is lost during the transaction, its result is unknown, and it is decided by a write to that node
    /// with a check of the same version: if the write succeeds, the transaction was not committed, and it cannot be committed anymore,
    /// so it is done again. Otherwise the transaction was committed, and the node has its first block number.
    /// The nodes that the transaction creates are not looked at, because they can be removed by the other replicas
    /// right after the transaction: a part by `DROP PARTITION`, a marker of a removed range when it is processed by all replicas.
    ///
    /// Returns ZOK if the transaction is committed, or the error of the request that is not about the allocation of the block number
    /// (the index of the failed request among the ones added by `make_requests` is returned in `failed_request_index`).
    ///
    /// If the function throws when the transaction is sent and its result is not found out, `is_result_unknown` is set:
    /// the transaction can be committed, and it can even be committed later.
    Coordination::Error commitWithBlockNumbers(
        size_t count,
        const std::function<void(size_t index, const String & placeholder, Coordination::Requests & requests)> & make_requests,
        Int64 & first_block_number,
        size_t & failed_request_index,
        bool * is_result_unknown = nullptr);

    /// A name with `placeholder` instead of the block number that is allocated by the transaction, see `commitWithBlockNumbers`.
    /// `name_with_zero` and `name_with_one` are the same name with 0 and with 1 as that block number,
    /// so it does not depend on the format of the names.
    [[nodiscard]] static String makeNameWithPlaceholder(const String & name_with_zero, const String & name_with_one, const String & placeholder);

    /// --- Obtaining the parts of the common set ---

    std::optional<PartTask> selectPartTask(const zkutil::ZooKeeperPtr & zookeeper, bool skip_fetches, bool skip_merges_and_mutations);
    bool schedulePartTask(BackgroundJobsAssignee & assignee, const PartTask & task);
    void finishPartTask(const String & target_part_name, bool success, const String & exception_message, bool must_fetch = false);

    /// Returns false if the part was not fetched (for example, it is not needed anymore).
    bool fetchPart(const String & part_name, const Strings & source_replicas, bool is_part_of_common_set);

    /// Tells that the replica has the part that it has fetched and added to the working set: registers the replica for the part
    /// if the part is in the common set, otherwise the part is a source part of a merge or a mutation, see `registerReplicaForSourcePart`.
    /// See `registerReplicaForPart` about `header_to_check`.
    void registerReplicaForObtainedPart(
        const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name, const String & header_to_check = {});

    /// Repeats `registerReplicaForObtainedPart` for the parts whose requests have failed, see `parts_to_register`.
    void registerReplicaForObtainedParts(const zkutil::ZooKeeperPtr & zookeeper);

    /// Add the part produced by a merge or a mutation to the working set, if its result is the same as on other replicas.
    /// The part is moved to its place on the disk before the replica is registered as having it, and it becomes visible
    /// for the queries right after that. Returns false if the part is not needed anymore. Throws if the result is different.
    /// In both cases the part is removed by the rollback of the transaction.
    bool commitMergedOrMutatedPart(MutableDataPartPtr & part, const String & part_name, Transaction & transaction);

    /// The two steps of `commitMergedOrMutatedPart`. The first one renames the temporary part and adds it to the transaction,
    /// the second one commits the transaction, unless the range of the part was removed in the meantime (then it is rolled back).
    bool renamePartToItsPlace(MutableDataPartPtr & part, Transaction & transaction);
    bool commitRenamedPart(const DataPartPtr & part, Transaction & transaction);

    /// Whether the replica has a part with the name of a new part or a part with the same block numbers.
    /// It does not happen: the block number of a new part is allocated in Keeper by the transaction of the part, so it is greater
    /// than the block numbers of all parts that exist. It is checked in case the state of Keeper was replaced with an older one.
    bool hasPartWithBlockNumbersOf(const MergeTreePartInfo & info, DataPartsLock & parts_lock) const;

    /// Whether a part of the common set that this replica is registered for, while the replica does not have it in the working set,
    /// can be a part that a query of this replica is adding to the table right now. `state_mutex` must be locked.
    /// The order is important: a query removes the name from `parts_being_committed` after it has added the part to the working set,
    /// so the working set is checked after this function.
    [[nodiscard]] bool mayBeBeingCommitted(const String & part_name) const
    {
        return commits_with_unknown_part_names > 0 || parts_being_committed.contains(part_name);
    }

    /// A part before it is renamed to its place: a temporary part of an `INSERT`, or a part in the `detached` directory that is being attached.
    struct TemporaryPartState
    {
        explicit TemporaryPartState(const MutableDataPartPtr & part);

        String name;
        MergeTreePartInfo info;
        String directory;
        bool is_temp;
    };

    /// Undo the renaming of a part that was added to the transaction but will not be committed under that name:
    /// the part is as it was before, so it can be added under another name. It is used by an `INSERT`.
    /// The directory is renamed back while the part is still in the working set, so another query cannot choose the name
    /// until the directory with this name does not exist.
    void returnPartToTemporaryState(MutableDataPartPtr & part, Transaction & transaction, const TemporaryPartState & temporary_state);

    /// Add the part to the working set if it is still a part of the common set and is not inside a removed range.
    /// If `is_in_place`, the directory of the part already has its final name, otherwise it is a temporary directory that is renamed.
    bool addPartToWorkingSetIfNeeded(
        MutableDataPartPtr & part, Transaction & transaction, bool check_common_set, DataPartsVector * replaced_parts = nullptr, bool is_in_place = false);

    /// Rudimentary support of a storage that is shared between replicas (the same directory of a shared file system
    /// or the same location in an object storage). If the directory of a part of the common set already exists on a disk of the table,
    /// another replica has written the part there. The part is loaded from it and added to the working set,
    /// so the replica does not fetch the part and does not produce it by a merge or a mutation.
    /// Returns true if the replica has got the part this way.
    bool tryUseExistingLocalPart(const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & part_info, const String & part_name);

    /// Load the marks, the primary index and the statistics of a part that was not written by this replica
    /// (it was fetched or found on a shared storage) into the caches, according to the settings of the table.
    void prewarmCachesForObtainedPart(const DataPartPtr & part) const;

    /// --- Merges and mutations ---

    /// Selects parts to merge and adds the merge to the common set of parts. Returns the name of the part to produce.
    virtual std::expected<String, SelectMergeFailure> selectAndAssignMerge(
        const zkutil::ZooKeeperPtr & zookeeper,
        const StorageMetadataPtr & metadata_snapshot,
        bool aggressive,
        const String & partition_id,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        bool optimize_skip_merged_partitions);

    /// Adds the merge of the source parts of `entry` into the part `new_part_name` to the common set of parts.
    /// `mutations_version` is the version of the `mutations` node that the parts were selected with.
    std::expected<String, SelectMergeFailure> assignMerge(
        const zkutil::ZooKeeperPtr & zookeeper, PartEntry entry, const MergeTreePartInfo & new_part_info, const String & new_part_name, Int32 mutations_version);

    /// Selects a part to mutate and adds the mutation of the part to the common set of parts. Returns the name of the part to produce.
    std::optional<String> selectAndAssignMutation(const zkutil::ZooKeeperPtr & zookeeper);

    /// Returns the version of the last mutation that does not have to be applied to a part with the data version, or 0. Requires `state_mutex`.
    Int64 getCurrentMutationVersion(Int64 data_version) const;
    /// The commands of the mutations with versions in (from_version, to_version].
    /// `required_mutations_version` is the version of the `mutations` node that the replica must have loaded.
    MutationCommandsConstPtr getMutationCommands(
        Int64 from_version, Int64 to_version, Int32 required_mutations_version, Strings & mutation_ids, Int64 & max_alter_version) const;

    /// Counts a query that is creating a mutation in `mutations_being_created`.
    class MutationBeingCreated
    {
    public:
        explicit MutationBeingCreated(StorageSimpleReplicatedMergeTree & storage_);
        ~MutationBeingCreated();

    private:
        StorageSimpleReplicatedMergeTree & storage;
    };

    /// Returns the version of the created mutation.
    Int64 createMutation(const MutationCommands & commands);
    /// Loads the mutation that was just created by this replica. It is called while the query is counted in `mutations_being_created`.
    void loadCreatedMutation(const zkutil::ZooKeeperPtr & zookeeper, Int64 version);
    void waitForMutation(Int64 version, size_t mutations_sync, ContextPtr query_context);
    /// Mark the mutations that are applied to all parts of the replica as done and update the pointer in Keeper.
    void updateMutationsState(const zkutil::ZooKeeperPtr & zookeeper);
    /// `applied_mutation_ids` are the mutations that the task was applying to the part.
    void updateMutationEntriesErrors(
        const String & part_name, Int64 from_version, Int64 to_version, const Strings & applied_mutation_ids,
        bool is_successful, const String & exception_message, const String & error_code_name);
    /// Requires `state_mutex`.
    bool isMutationDoneOnReplica(Int64 version) const;

    /// Wait for the part of the common set, or for the part that has replaced it, to appear on this replica:
    /// another replica can merge or mutate the part further before this replica obtains it.
    /// It returns if the data of the part was removed from the table. It throws if an attempt to obtain the part has failed,
    /// and it continues to wait if the replica has nothing to do for the part right now (see `MissingPart::is_postponed`).
    void waitForPart(const String & part_name, ContextPtr query_context);
    /// Wait for the parts of the common set, or for the parts that have replaced them, to appear on all replicas.
    void waitForPartsOnReplicas(const Strings & part_names, bool only_active, ContextPtr query_context);

    /// --- Metadata ---

    /// The metadata of the table that is made of the values of the `metadata` and `columns` nodes. It is not applied to the table.
    StorageInMemoryMetadata buildMetadataFromKeeper(
        const String & metadata_str, const String & columns_str, Int32 version, const StorageMetadataPtr & current_metadata, ContextPtr alter_context) const;

    /// The metadata to produce a part with the data version from the source parts by a merge or by a mutation:
    /// the metadata that the table had before the first `ALTER` with a mutation after that version.
    /// This replica can have the metadata of the later `ALTER` queries already, but their mutations are not applied to the parts yet,
    /// and the parts must not be read with it. For example, the type of a column can be changed only after an `UPDATE`
    /// that makes its values convertible, so the parts are merged, and the mutations up to the `UPDATE` are applied,
    /// with the old type of the column. And when a merge is assigned, its source parts cannot be mutated anymore,
    /// so a merge that cannot convert the values would never finish.
    /// The result is not older than the metadata that the source parts are written with.
    ///
    /// With `for_merge`: a merge writes the columns that some of the source parts do not have with their defaults, and the default
    /// or the type of such a column can be changed by a later `ALTER`. The result has the current default of such a column where
    /// it gives the same values, so the merge writes what the queries read from these parts now. If it is not possible for a column,
    /// its name is written to `unfillable_column`: a merge of these parts must not be assigned until the mutations are applied to them.
    /// Without `for_merge` (a mutation), the defaults are the ones of that metadata: the commands are executed as of their version.
    StorageMetadataPtr getMetadataAsOfDataVersion(
        const StorageMetadataPtr & current_metadata, const DataPartsVector & source_parts, Int64 data_version,
        bool for_merge, String * unfillable_column = nullptr) const;

    /// Returns false if the locks of the table cannot be acquired right now (only if `alter_lock_is_held` is not set).
    bool applyMetadataFromKeeper(
        const zkutil::ZooKeeperPtr & zookeeper, const String & metadata_str, const String & columns_str, Int32 version, bool alter_lock_is_held);
    void waitForMetadataVersionOnReplicas(Int32 version, bool only_active, ContextPtr query_context);
    void loadIncompatibleAlterVersion(const zkutil::ZooKeeperPtr & zookeeper);

    /// --- Adding and removal of data ---

    /// Add the parts to the table as new parts with new block numbers, atomically.
    /// Returns an empty vector if the parts are added. Otherwise returns, for every part, the identifiers of its blocks
    /// that already exist in the table, and nothing is added.
    /// If `metadata_version_to_check` is not negative, it is the version of the metadata that the parts are written with:
    /// the parts are added only if nothing was dropped or renamed in the table since that version, see `incompatible_alter`.
    ///
    /// `blocks_of_removed_parts` are the identifiers of blocks that were found to refer to the parts that are removed from the common set.
    /// The transaction that commits the new parts replaces the nodes of such blocks, see `ensureDuplicatesAreNotLost`.
    std::vector<Strings> commitNewParts(
        std::vector<NewPart> & parts, Int64 metadata_version_to_check, ContextPtr query_context, const NameSet & blocks_of_removed_parts = {});
    /// The number of replicas that have to confirm that they have the parts of an `INSERT` with the settings of `query_context`,
    /// or 0 if the `INSERT` does not need a quorum. Throws `TOO_FEW_LIVE_REPLICAS` if there are fewer active replicas.
    size_t getInsertQuorum(const zkutil::ZooKeeperPtr & zookeeper, const ContextPtr & query_context) const;
    enum class QuorumStatus : uint8_t
    {
        Reached,
        NotReached,
        /// A part (or the part that contains it) is removed from the common set before it has reached the quorum.
        /// It cannot reach the quorum anymore, and it is unknown whether it ever did.
        PartRemoved,
    };
    /// Whether every part (or the part that contains it) is on at least `quorum` replicas.
    QuorumStatus isQuorumReached(const zkutil::ZooKeeperPtr & zookeeper, const std::vector<MergeTreePartInfo> & infos, size_t quorum) const;

    void waitForQuorum(const zkutil::ZooKeeperPtr & zookeeper, const Strings & part_names, size_t quorum, UInt64 timeout_ms, ContextPtr query_context);
    /// The blocks `conflicts` of the new parts are already inserted. Makes sure that the data of those inserts is not lost,
    /// so the new parts can be skipped as duplicates: the replica must have the parts that the blocks were inserted with
    /// (if needed, it stores the new part under the name of the existing part or waits until the existing part is fetched).
    /// Returns false if the blocks are not duplicates anymore, and the parts have to be committed again.
    ///
    /// A block can refer to a part that was removed along with its range of blocks or as a lost part: the blocks are removed
    /// after the parts (see `removeBlocksOfRemovedParts`), and it can be interrupted in between. The data of such a block can be inserted again.
    /// Such a block exists only while the marker of the removed range exists: the cleanup removes the blocks before the marker.
    /// The identifiers of such blocks are put into `blocks_of_removed_parts`.
    ///
    /// `parts_of_blocks` gets the names of the parts that the blocks were inserted with, as they were read by the last check:
    /// a query that waits for the quorum of the duplicates waits for these parts.
    bool ensureDuplicatesAreNotLost(
        const zkutil::ZooKeeperPtr & zookeeper,
        std::vector<NewPart> & parts,
        const std::vector<String> & headers,
        const std::vector<Strings> & conflicts,
        NameSet & blocks_of_removed_parts,
        UnorderedMapWithMemoryTracking<String, String> & parts_of_blocks,
        ContextPtr query_context);

    /// Whether there is no part with the data of the part `info` in the common set of parts in Keeper:
    /// neither the part itself nor a part that contains it.
    /// A part that contains the block numbers of the part `info` has its data: the parts are not merged over the marker
    /// of a removed range, and the blocks of the removed parts do not outlive the marker, see `clearProcessedDropMarkers`.
    bool isPartRemovedFromCommonSet(const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info) const;

    /// Replace all parts of the partitions in the common set with the markers of the removed ranges.
    /// If `detach` is set, the replicas copy the removed parts to the `detached` directory.
    /// The markers of the earlier removals are not touched: a marker is removed only when all replicas have processed it,
    /// see `clearProcessedDropMarkers`, and that is what `waitForDropMarkersOnReplicas` relies on.
    void dropPartsInPartitions(const std::vector<String> & partition_ids, bool detach, ContextPtr query_context);
    void dropPartImpl(const String & part_name, bool detach, bool throw_if_noop, ContextPtr query_context);
    /// Remove the identifiers of the blocks of the parts inside the removed ranges, so the same data can be inserted again.
    /// Returns false if some of these blocks are not removed, because parts are being added to the table at the same time.
    /// It is called after the parts are removed (by a query or as lost parts, see `removeLostInsertedPart`), where it can be interrupted,
    /// and by the cleanup, which does not remove the marker of a range while the blocks of its parts exist, see `clearProcessedDropMarkers`.
    bool removeBlocksOfRemovedParts(const zkutil::ZooKeeperPtr & zookeeper, const std::vector<MergeTreePartInfo> & removed_ranges_infos);
    void waitForDropMarkersOnReplicas(
        const zkutil::ZooKeeperPtr & zookeeper, const std::vector<MergeTreePartInfo> & marker_infos, const Strings & markers,
        bool only_active, ContextPtr query_context);
    /// Remove the local parts covered by the markers of removed ranges and tell that the markers are processed by this replica.
    void processDropMarkers(const zkutil::ZooKeeperPtr & zookeeper, const Strings & markers);

    /// --- Overrides of MergeTreeData ---

    void dropPartsNoWaitNoThrow(const Strings & part_names) override;
    void dropPart(const String & part_name, bool detach, ContextPtr context) override;
    void dropPartition(const ASTPtr & partition, bool detach, ContextPtr context) override;
    PartitionCommandsResultInfo attachPartition(const PartitionCommand & command, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) override;
    void replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr context) override;
    void movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr context) override;
    bool partIsAssignedToBackgroundOperation(const DataPartPtr & part) const override;
    void attachRestoredParts(MutableDataPartsVector && parts, const ContextPtr & query_context, const std::optional<ZooKeeperRetriesInfo> & zookeeper_retries_info) override;
    void startBackgroundMovesIfNeeded() override;
    std::unique_ptr<MergeTreeSettings> getDefaultSettings() const override;

    /// Throws if a setting that the engine does not support is turned on. A table with such a setting is not loaded,
    /// so it is checked both when the table is created or attached and when its settings are changed.
    void checkSettingsAreSupported(const MergeTreeSettings & settings) const;

    MutationsSnapshotPtr getMutationsSnapshot(const IMutationsSnapshot::Params & params) const override;

    struct MutationsSnapshot final : public MutationsSnapshotBase
    {
        struct Mutation
        {
            std::shared_ptr<const MutationCommands> commands;
            Int64 alter_version = -1;
            /// The mutation is removed from Keeper, see `removed_mutations`: it is only for the parts from before the mutation.
            bool is_removed = false;
        };

        using MutationsByVersion = std::map<Int64, Mutation>;
        MutationsByVersion mutations_by_version;

        MutationsSnapshot() = default;
        MutationsSnapshot(Params params_, MutationCounters counters_, MutationsByVersion mutations_);

        [[nodiscard]] MutationCommands getOnFlyMutationCommandsForPart(const DataPartPtr & part) const override;
        [[nodiscard]] std::shared_ptr<IMutationsSnapshot> cloneEmpty() const override { return std::make_shared<MutationsSnapshot>(); }
        [[nodiscard]] NameSet getColumnsChangedOnFly() const override;
    };

    /// --- Cleanup ---

    void clearOldPartsFromFilesystem(bool force = false);
    void clearOldBlocksInKeeper(const zkutil::ZooKeeperPtr & zookeeper);
    void clearOldMutationsInKeeper(const zkutil::ZooKeeperPtr & zookeeper);
    /// Forget the mutations that are removed from Keeper when no part of the replica needs their commands. Requires `state_mutex`.
    void forgetRemovedMutations();
    void clearProcessedDropMarkers(const zkutil::ZooKeeperPtr & zookeeper);
};

}
