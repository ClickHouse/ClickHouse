#pragma once

#include <Storages/MergeTree/Distributed/DistributedMergeTreePlacement.h>
#include <Storages/StorageSimpleReplicatedMergeTree.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <filesystem>


namespace DB
{

class DistributedMergeTreeRemoteIOService;
class DiskDistributedMergeTreeRemotePart;
class DistributedMergeTreeUnreachableReplicas;

/** The table engine `DistributedMergeTree`: a `MergeTree` table whose replicas observe one common set of data parts,
  * while every part is stored only by some of the replicas.
  *
  * It is `SimpleReplicatedMergeTree` with another notion of a replica. A replica of `SimpleReplicatedMergeTree` has a copy
  * of all data, which is impractical for a large number of replicas. A replica of `DistributedMergeTree` is a server
  * that observes the common set of parts in Keeper and has some of the parts:
  *
  * - the replicas that have a part are recorded by the child nodes of the node of the part,
  *   `{table_path}/parts/{partition_id}/{part_name}/replica:{replica}`, see `PartReplicasLayout::InChildNodes`.
  *   A part that is on a storage that is shared between the replicas is recorded in the same way,
  *   by the node `disk:{disk_name}`;
  *
  * - how many replicas have to store a part is set by the settings of the table: `distributed_replicas_per_part`,
  *   `distributed_availability_zones_per_part`, `distributed_shared_disks_per_part`. Which replicas store a part
  *   is decided by rendezvous hashing, see `DistributedMergeTreePlacement`: a replica that is chosen for a part
  *   fetches the part, and the other replicas do not. A replica can be declared as not storing parts at all
  *   (`distributed_store_parts = 0`): it observes the common set of parts and processes queries;
  *
  * - a replica reads the parts that it does not have from the replicas that have them, by the remote IO,
  *   see `DistributedMergeTreeRemoteIO.h`: such a part is opened as an ordinary data part on a read-only disk
  *   that requests the files from another replica. The part is not in the working set of the replica.
  *
  * The working replicas have ephemeral nodes in `{table_path}/active_replicas/{replica}` with their addresses,
  * their availability zones and whether they store parts, so a replica finds out about the other replicas by one listing.
  */
class StorageDistributedMergeTree final : public StorageSimpleReplicatedMergeTree
{
public:
    StorageDistributedMergeTree(
        const TableZnodeInfo & zookeeper_info_,
        LoadingStrictnessLevel mode,
        const StorageID & table_id_,
        const String & relative_data_path_,
        const StorageInMemoryMetadata & metadata_,
        ContextMutablePtr context_,
        const String & date_column_name,
        const MergingParams & merging_params_,
        std::unique_ptr<MergeTreeSettings> settings_,
        bool need_check_structure);

    ~StorageDistributedMergeTree() override;

    void startup() override;
    void shutdown(bool is_drop) override;
    void drop() override;

    /// A query is processed in one of two ways:
    /// - the replicas that have the parts process their parts, and this replica merges the results, as a `Distributed` table does.
    ///   Every part is processed by one of the replicas that have it, and the replicas are chosen so that the query
    ///   is sent to as few of them as possible;
    /// - this replica processes the query by itself and reads the parts of other replicas by the remote IO
    ///   (the `distributed_merge_tree_read_with_remote_io` setting, and the queries that cannot be split between the replicas).
    QueryProcessingStage::Enum getQueryProcessingStage(ContextPtr, QueryProcessingStage::Enum, const StorageSnapshotPtr &, SelectQueryInfo &) const override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    /// The replica has only some of the parts, so it does not know the number of rows of the table without reading the parts:
    /// `totalRows` is the number of rows that this replica has.
    bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override { return false; }

private:
    using Replica = DistributedMergeTreeReplica;
    using Placement = DistributedMergeTreePlacement;

    struct ReplicaState
    {
        Replica replica;
        /// The moment when the replica was found not working (in milliseconds of the monotonic clock), zero if it is working.
        /// A replica that does not work for a short time still counts as a replica that stores its parts.
        UInt64 inactive_since_ms = 0;
    };

    /// What the replica knows about the replicas of the table. It is immutable: a new one is made when something changes.
    struct Replicas
    {
        /// It is changed when the set of replicas or their properties change: what was decided about the placement
        /// of the parts with another generation is decided again.
        UInt64 generation = 0;
        MapWithMemoryTracking<String, ReplicaState> replicas;
        /// The replicas that can obtain a part: the working replicas that store parts. The pointers are to `replicas`.
        /// A replica that does not work for a short time is not one of them, but it counts as a replica that stores its parts,
        /// see `tryGetStoring`: its parts are not copied, and the new parts are stored by the working replicas.
        Placement::Replicas candidates;

        /// A replica that stores parts, working or not working for a short time.
        [[nodiscard]] const Replica * tryGetStoring(const String & name) const;
        /// A replica that is working.
        [[nodiscard]] const Replica * tryGetActive(const String & name) const;
    };

    using ReplicasPtr = std::shared_ptr<const Replicas>;

    /// --- The replicas of the table ---

    void activateReplica(const zkutil::ZooKeeperPtr & zookeeper) override;
    void deactivateReplica() override;
    void syncReplicasWithKeeper(const zkutil::ZooKeeperPtr & zookeeper) override;

    [[nodiscard]] String getActiveReplicasPath() const;
    /// How this replica describes itself for the other replicas.
    [[nodiscard]] Replica getThisReplica() const;
    [[nodiscard]] ReplicasPtr getReplicas() const;

    /// --- The placement of parts ---

    /// Every change of the common set of parts wakes up every replica, and a replica lists the parts of the changed partition.
    /// A replica needs a new part only if it is chosen to store it, so the replicas of a large table list the parts less often:
    /// the total work stays proportional to the number of replicas, not to its square.
    [[nodiscard]] UInt64 getMinPeriodOfSyncTaskMs() const override;

    [[nodiscard]] size_t getNumberOfReplicasOfPart(size_t num_replicas) const override;
    bool shouldObtainPart(const MergeTreePartInfo & info, const String & part_name) override;
    bool shouldObtainPartByEntry(const MergeTreePartInfo & info, const String & part_name, const PartEntryInKeeper & entry) override;
    void onSyncedWithKeeper(const zkutil::ZooKeeperPtr & zookeeper) override;

    [[nodiscard]] DistributedMergeTreePlacementRule getPlacementRule() const;
    [[nodiscard]] UInt64 getPlacementHash(const MergeTreePartInfo & info) const;
    /// The replicas that store parts and have the part according to its entry, except for this replica.
    [[nodiscard]] Placement::Replicas getOtherStoringHolders(const Replicas & replicas, const PartEntry & entry) const;

    /// Whether the part is stored as reliably as the settings of the table require, or as reliably as it is possible
    /// with the replicas that the table has. `with_this_replica`: this replica counts if it has the part.
    [[nodiscard]] bool isStoredReliably(const Replicas & replicas_snapshot, const MergeTreePartInfo & info, const PartEntry & entry, bool with_this_replica) const;

    /// The periodic work of the replica that is specific to the engine.
    void placementTask();
    /// Removes the local parts that the replica does not have to keep:
    /// - a part that is replaced in the common set by a part that this replica does not store, when the latter is stored reliably
    ///   by other replicas. Until then the replica keeps the part: it is read by the queries and by the merge that produces the result;
    /// - if the replica does not store parts: a part that it has written, when the part is stored reliably by other replicas.
    /// Returns true if there are parts that will be removed later.
    bool removeUnneededLocalParts(const zkutil::ZooKeeperPtr & zookeeper);
    /// Whether there are replicas that do not work for too long: they are forgotten by `syncReplicasWithKeeper`.
    /// `time_until_next_ms` is the time until the next of the other replicas that do not work is forgotten, zero if there are none.
    [[nodiscard]] bool hasExpiredInactiveReplicas(UInt64 & time_until_next_ms) const;
    /// Runs `placementTask` after the delay, or earlier if it is already scheduled for an earlier time.
    void schedulePlacementTask(UInt64 delay_ms);

    /// --- Reading the parts of other replicas ---

    /// A part to read from another replica.
    struct RemotePartToRead
    {
        String name;
        /// The replicas that have it.
        Strings replicas;
        /// The number of rows, if it is known: the parts of a query are divided between the replicas by it.
        UInt64 rows = 0;
    };

    /// A part of this replica that other replicas can process too: they have it,
    /// or the part is on a disk that is shared between the replicas, and then every replica reads it from there.
    struct LocalPartOfOtherReplicas
    {
        DataPartPtr part;
        Strings replicas;
        bool is_on_shared_disk = false;
    };

    /// A part to read from a disk that is shared between the replicas.
    struct SharedDiskPartToRead
    {
        String name;
        MergeTreePartInfo info;
        /// The shared disks that the part is recorded on in Keeper. If it is empty, the part is not in the common set anymore
        /// (it is a source part of a merge that is not finished), and it is looked for in the directories of `replicas`
        /// on the shared disks of the table.
        Strings disks;
        /// The replicas that have it.
        Strings replicas;
        UInt64 rows = 0;
    };

    /// The parts that a query has to read: the parts of the common set, or the parts they are made of if a merge or a mutation
    /// is not finished yet. `local_parts` are the parts of the snapshot of the query.
    /// Returns nothing if the common set of parts in memory is obsolete, then `partitions_to_sync` has to be synchronized.
    struct PartsToRead
    {
        /// The parts that this replica reads by itself: its own parts and the parts on the shared disks.
        DataPartsVector local;
        VectorWithMemoryTracking<RemotePartToRead> remote;
        VectorWithMemoryTracking<SharedDiskPartToRead> shared;
        /// Only with `divide_local_parts`: the parts of this replica that can be processed by other replicas as well.
        /// They are not in `local`.
        VectorWithMemoryTracking<LocalPartOfOtherReplicas> local_of_other_replicas;
    };
    /// `divide_local_parts`: the query is processed by the replicas that have the parts, and this replica is one of them.
    /// Then it does not have to process all of its parts: the other replicas of each part are found out too.
    std::optional<PartsToRead> tryChoosePartsToRead(
        const zkutil::ZooKeeperPtr & zookeeper, const DataPartsVector & local_parts, bool divide_local_parts, NameSet & partitions_to_sync);
    PartsToRead choosePartsToRead(const DataPartsVector & local_parts, bool divide_local_parts);

    /// The entries of the parts of the common set that the replica does not have. They are cached for a short time.
    VectorWithMemoryTracking<std::optional<PartEntry>> getEntriesOfRemoteParts(
        const zkutil::ZooKeeperPtr & zookeeper, const VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> & parts);

    /// Whether the query is processed by the replicas that have the parts.
    [[nodiscard]] bool shouldProcessQueryOnOtherReplicas(const ContextPtr & query_context, QueryProcessingStage::Enum to_stage, const SelectQueryInfo & query_info) const;
    /// Whether the replica has all parts of the common set.
    [[nodiscard]] bool hasAllParts() const;

    /// The parts of this replica that a query of another replica (or of this one) asks to process: `parts` is what follows
    /// the path of the table in the `distributed_merge_tree_parts_to_read` setting.
    [[nodiscard]] DataPartsVector getPartsToProcessForAnotherReplica(const String & parts);

    /// Whether the placement of the parts is chosen to keep the parts of the table together on a few replicas
    /// (`distributed_placement_groups`, or `distributed_placement_key` other than `part`), so that a query asks few replicas.
    [[nodiscard]] bool isPlacementForFewReplicas() const;

    /// The parts that the replicas have to process, so that every part is processed by one replica that has it.
    /// - With the default placement the parts are spread over all replicas evenly, and they are divided so that
    ///   the replicas, this one included, process about the same number of rows: the time of a query is the time
    ///   of the replica that works the longest.
    /// - With a placement for few replicas (`isPlacementForFewReplicas`) the query is sent to as few replicas as possible.
    /// The replicas that are working by the records in Keeper, but to which there is no connection, are not asked.
    struct ReplicaToAsk
    {
        const Replica * replica = nullptr;
        Strings parts;
    };
    struct DividedParts
    {
        VectorWithMemoryTracking<ReplicaToAsk> replicas;
        /// The parts of `local_of_other_replicas` that this replica processes.
        DataPartsVector local;
    };
    [[nodiscard]] DividedParts chooseReplicasToAsk(
        const Replicas & replicas_snapshot, const PartsToRead & parts_to_read, const NameSet & replicas_without_connection) const;
    [[nodiscard]] DividedParts chooseFewestReplicasToAsk(
        const Replicas & replicas_snapshot, const VectorWithMemoryTracking<RemotePartToRead> & parts, const NameSet & replicas_without_connection) const;

    /// Returns false if the parts to read have to be chosen again: there is no connection to a replica, and the table
    /// has shared disks, where the parts of that replica can be read from. `replicas_without_connection` are the replicas
    /// that the query has not connected to, they are not asked again.
    bool readOnReplicas(
        QueryPlan & query_plan,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr local_context,
        QueryProcessingStage::Enum processed_stage,
        PartsToRead && parts_to_read,
        NameSet & replicas_without_connection);

    /// --- The disks that are shared between the replicas ---

    /// The disks of the `distributed_shared_disks` setting.
    [[nodiscard]] NameSet getSharedDisks() const;
    /// The value of the node `disk:{disk}` of a part of this replica.
    [[nodiscard]] String getSharedDiskNodeValue(const DataPartPtr & part) const;
    /// A part that the replica writes to a shared disk is recorded there by the transaction that adds the part to the common set.
    void fillSharedDisksOfNewPart(PartEntry & entry, const DataPartPtr & part, const String & new_part_name) const override;
    /// A part that the replica has produced or fetched is recorded on its shared disk by the transaction that registers the replica.
    void addRequestsOfRegisteredPart(
        Coordination::Requests & ops, const String & path, const PartEntryInKeeper & current,
        const MergeTreePartInfo & info, const String & part_name) const override;
    /// Tells in Keeper about the parts of this replica that are on the shared disks: creates the nodes `disk:{disk}` of the parts.
    /// The value of the node is the replica that has written the part and the path of the part on the disk.
    void registerPartsOnSharedDisks(const zkutil::ZooKeeperPtr & zookeeper);
    /// Opens a part that another replica has written to a shared disk. Returns nullptr if the part is not there.
    DataPartPtr tryGetSharedDiskPart(const zkutil::ZooKeeperPtr & zookeeper, const SharedDiskPartToRead & part);
    /// Opens a part on a shared disk by its place there, which the replica that has sent a query tells: that replica has opened
    /// the part already, and the record of the part in Keeper can be removed by now (the part was merged). The place is checked:
    /// it must be in the directory of the table of one of its replicas. Returns nullptr if the part is not there.
    DataPartPtr tryGetSharedDiskPartByPlace(const String & part_name, const String & disk_name, const String & path);
    DataPartPtr openSharedDiskPart(const DiskPtr & disk, const std::filesystem::path & path_on_disk, const String & part_name);
    /// Opens a part that one of the replicas has on a shared disk, by the directories of the tables of the replicas:
    /// it is for a part that is not in the common set anymore, so its place is not recorded in Keeper
    /// (a source part of a merge that is not finished). Returns nullptr if the part is not found.
    DataPartPtr tryGetSharedDiskPartOfReplicas(const zkutil::ZooKeeperPtr & zookeeper, const String & part_name, const Strings & replicas_with_part);
    /// The directories of the tables of the replicas, relative to their disks: a replica records it in Keeper when it starts.
    /// It is known also for a replica that does not work. A replica without a record is not in the result.
    MapWithMemoryTracking<String, String> getDataPathsOfReplicas(const zkutil::ZooKeeperPtr & zookeeper, const Strings & replica_names);

    /// A part of another replica that is opened for reading.
    struct RemotePart
    {
        DataPartPtr part;
        String replica;
        /// The disk of the part: it reads the files from the replica, and it knows whether a read has failed.
        std::shared_ptr<const DiskDistributedMergeTreeRemotePart> disk;
        UInt64 last_used_ms = 0;
    };

    /// Opens a part of another replica: the result is a data part on a disk that reads the files from that replica.
    /// An opened part is used again while its replica works and has the part, and while the reads from it succeed.
    DataPartPtr getRemotePart(const RemotePartToRead & part);
    [[nodiscard]] RemotePart openRemotePart(const Replica & replica, const String & part_name) const;

    /// --- Merges and mutations ---

    /// The result of a merge or of a mutation is produced by one replica: the one that has created the ephemeral node `lock`
    /// in the node of the part. The other replicas that store the part fetch it.
    bool isPartProducedByOneReplica() const override { return true; }
    bool tryStartProducingPart(
        const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name,
        const PartEntryInKeeper & entry_in_keeper, String & reason) override;
    /// The replicas that are in the list of replicas in memory: working, or not working for a short time.
    bool areReplicasKnownToExist(const Strings & replica_names) const override;
    /// The replicas that work, and to which a request has not failed recently.
    bool canFetchFromAnyOf(const Strings & replica_names) const override;
    [[nodiscard]] bool isAnyReplicaReachable(const Replicas & replicas_snapshot, const Strings & replica_names) const;
    void stopProducingPart(const String & part_name) override;
    DataPartPtr tryGetSourcePartOfAnotherReplica(const PartEntry & entry, const String & source_part_name) override;
    bool canReplaceSourcePart(const MergeTreePartInfo & info, const PartEntryInKeeper & entry) const override;
    bool isMutationAppliedToPartsOfOtherReplicas(Int64 version) override;

    /// The parts to merge are selected by what is recorded in Keeper about the parts, not by the local parts:
    /// the replica has only some of the parts, and the parts that are adjacent in the common set are usually on different replicas.
    /// The merges of a partition are assigned by one replica, see `isMergeSelectorOfPartition`.
    std::expected<String, SelectMergeFailure> selectAndAssignMerge(
        const zkutil::ZooKeeperPtr & zookeeper,
        const StorageMetadataPtr & metadata_snapshot,
        bool aggressive,
        const String & partition_id,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        bool optimize_skip_merged_partitions) override;

    /// Whether this replica is the one that assigns the merges of the partition in background: the working replica
    /// with the highest score for the partition. So the replicas do not select the same parts at the same time.
    [[nodiscard]] bool isMergeSelectorOfPartition(const Replicas & replicas_snapshot, const String & partition_id) const;

    /// What the replica that assigns merges knows about a part of the common set.
    struct MergeCandidate
    {
        UInt64 rows = 0;
        UInt64 bytes_on_disk = 0;
        time_t create_time = 0;
        /// The part is produced and it is stored reliably.
        bool can_be_merged = false;
        UInt64 checked_ms = 0;
    };

    /// Reads the entries of the parts that are not known yet, and of the parts that could not be merged the last time.
    void updateMergeCandidates(
        const zkutil::ZooKeeperPtr & zookeeper, const Replicas & replicas_snapshot,
        const VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> & parts);

    std::mutex merge_candidates_mutex;
    UnorderedMapWithMemoryTracking<String, MergeCandidate> merge_candidates TSA_GUARDED_BY(merge_candidates_mutex);

    std::mutex production_mutex;
    MapWithMemoryTracking<String, zkutil::EphemeralNodeHolderPtr> production_locks TSA_GUARDED_BY(production_mutex);

    zkutil::EphemeralNodeHolderPtr active_replica_node;

    mutable std::mutex replicas_mutex;
    ReplicasPtr replicas TSA_GUARDED_BY(replicas_mutex);

    /// What is decided about the placement of the parts that the replica does not have, for the generation of `replicas`.
    std::mutex placement_mutex;
    UInt64 placement_generation TSA_GUARDED_BY(placement_mutex) = 0;
    /// Whether the replica can be chosen for the part, see `Placement::canBeHolder`.
    UnorderedMapWithMemoryTracking<String, bool> can_be_holder TSA_GUARDED_BY(placement_mutex);
    /// The parts that the replica could be chosen for, but enough replicas have them.
    UnorderedSetWithMemoryTracking<String> parts_with_enough_holders TSA_GUARDED_BY(placement_mutex);

    BackgroundSchedulePoolTaskHolder placement_task;
    /// The time that the task is scheduled for (in milliseconds of the monotonic clock), the maximum value if it is not scheduled.
    std::mutex placement_task_mutex;
    UInt64 placement_task_time_ms TSA_GUARDED_BY(placement_task_mutex) = std::numeric_limits<UInt64>::max();
    UInt64 last_placement_refresh_ms = 0;

    std::shared_ptr<DistributedMergeTreeRemoteIOService> remote_io_endpoint;

    /// The replicas to which a query or a request for a part has failed recently because there is no connection.
    const std::shared_ptr<DistributedMergeTreeUnreachableReplicas> recently_unreachable_replicas;

    struct CachedEntry
    {
        PartEntry entry;
        UInt64 loaded_ms = 0;
    };

    /// The local parts that a query of this replica processes by a plan of its own, see `readOnReplicas`:
    /// the plan is told about them by a number in the `distributed_merge_tree_parts_to_read` setting.
    mutable std::mutex local_parts_to_process_mutex;
    mutable UInt64 last_local_parts_to_process_id TSA_GUARDED_BY(local_parts_to_process_mutex) = 0;
    mutable MapWithMemoryTracking<UInt64, DataPartsVector> local_parts_to_process TSA_GUARDED_BY(local_parts_to_process_mutex);

    /// The parts of this replica that are known to be registered on the shared disks. It is used only by `placementTask`.
    NameSet parts_registered_on_shared_disks;

    /// The directories of the tables of the replicas that are read from Keeper, see `getDataPathsOfReplicas`.
    std::mutex data_paths_mutex;
    MapWithMemoryTracking<String, String> data_paths_of_replicas TSA_GUARDED_BY(data_paths_mutex);

    std::mutex remote_parts_mutex;
    MapWithMemoryTracking<String, RemotePart> remote_parts TSA_GUARDED_BY(remote_parts_mutex);
    UnorderedMapWithMemoryTracking<String, CachedEntry> entries_of_remote_parts TSA_GUARDED_BY(remote_parts_mutex);
};

}
