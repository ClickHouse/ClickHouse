#pragma once

#include <Core/Names.h>
#include <Core/Types.h>
#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>
#include <Storages/MergeTree/MergeType.h>

#include <ctime>


namespace DB
{

struct MergeTreePartInfo;

/** The value of the node `{table_path}/parts/{partition_id}/{part_name}` of a `SimpleReplicatedMergeTree` table.
  *
  * The nodes under `parts` form the set of data parts that is common for all replicas of the table.
  * Every replica converges to this set: it fetches or produces the parts that it does not have,
  * and removes the local parts that are covered by the parts of the common set.
  *
  * The entry tells how the part appeared, so that a replica can produce the part by itself
  * (if it has the source parts) instead of fetching it, and which replicas already have the part.
  */
struct SimpleReplicatedPartEntry
{
    enum class Type : uint8_t
    {
        /// The part was written by a replica as a whole: by `INSERT`, `ATTACH PARTITION`, `RESTORE`, etc.
        /// It can only be fetched from a replica that has it.
        Insert = 1,
        /// The part is the result of merging the source parts.
        Merge = 2,
        /// The part is the result of mutating the single source part up to the mutation version in the name of the part.
        Mutate = 3,
        /// The part does not contain data. It tells that the data in its range of blocks was removed
        /// (by `DROP PARTITION`, `DROP PART`, `TRUNCATE`, etc). No replica stores such a part.
        /// A replica removes the local parts covered by it and adds itself to `replicas`.
        Drop = 4,
    };

    Type type = Type::Insert;
    time_t create_time = 0;

    /// The time when the oldest rows of the part were added to the table (for `Merge` and `Mutate`): the earliest creation time
    /// of the parts that were written as a whole and that the part is made of. The entries of those parts do not exist anymore,
    /// and a replica that has none of the rows of the part does not have them since that time, see `getRowsMissingSince`.
    /// For the other types it is zero, and the time is `create_time`.
    time_t oldest_rows_time = 0;

    /// The replica that has created the entry.
    String creator;

    /// The parts that were replaced by this part (for `Merge` and `Mutate`).
    /// They were removed from the common set in the same transaction that created this entry.
    Strings source_parts;

    /// The parameters of the merge (for `Merge`).
    MergeType merge_type = MergeType::Regular;
    bool deduplicate = false;
    Names deduplicate_by_columns;
    bool cleanup = false;

    /// The format of the result part (for `Merge` and `Mutate`), so all replicas produce the part in the same format.
    /// See `MergeTreeDataPartType` and `MergeTreeDataPartStorageType`. If empty, the replica chooses the format by its settings.
    String part_type;
    String storage_type;

    /// The version of the `mutations` node in Keeper at the moment when the mutation of the part was assigned (for `Mutate`).
    /// The replica that has assigned it knew exactly the mutations that existed at that version, and the transaction has checked it.
    /// Another replica produces the part only when it has loaded the mutations of that version or of a newer one,
    /// so it knows all those mutations except for the ones that were killed in the meantime.
    Int32 mutations_version = -1;

    /// The replicas have to copy the removed parts to the `detached` directory (for `Drop`).
    bool detach = false;

    /// The identifiers of the blocks for deduplication that were registered along with the part (for `Insert`).
    Strings block_ids;

    /// The size of the part as it was known when the entry was created: the exact size of a part that was written as a whole,
    /// and the total size of the source parts for `Merge` and `Mutate` (the result can be smaller).
    /// A replica of `DistributedMergeTree` selects the parts to merge by these sizes: it does not have most of the parts.
    UInt64 rows = 0;
    UInt64 bytes_on_disk = 0;
    UInt64 bytes_uncompressed = 0;

    /// The hash of the columns and the checksums of the part, see `ReplicatedMergeTreePartHeader`.
    /// It is empty while no replica has produced the part: for a merge or a mutation that is assigned but not finished.
    /// The first replica that finishes it writes the value, and the other replicas compare their results with it.
    String part_header;

    /// The replicas that have the part.
    /// For `Drop`: the replicas that have removed the parts covered by the entry.
    /// In `DistributedMergeTree` the names are not a part of the value: every replica has a child node of the node of the part,
    /// and the code that reads the entry from Keeper fills the field, see `StorageSimpleReplicatedMergeTree::tryReadPartEntries`.
    Strings replicas;

    /// The shared disks that have the part (only in `DistributedMergeTree`): every replica can read the part from such a disk.
    /// They are not a part of the value either: every disk has a child node of the node of the part.
    Strings shared_disks;
    /// The values of the nodes of `shared_disks`, in the same order: the replica that has written the part and the path
    /// of the part on the disk. They are filled only in an entry that is going to be created.
    Strings shared_disk_values;

    /// The replicas that had the data of all source parts at the moment when the entry was created (for `Merge` and `Mutate`):
    /// every source part was either on the replica or was itself made of the parts that were on the replica.
    /// These replicas have the rows of the part although they may not have the part yet.
    /// It is needed for the inserts with a quorum: a part can be merged before the insert has found out that the quorum is reached.
    Strings replicas_with_sources;

    /// The replicas that had the data of some source parts, but not of all of them, at the moment when the entry was created
    /// (for `Merge` and `Mutate`), and the parts whose rows such a replica had: the source parts or the parts they were made of.
    /// A replica is not listed here and in `replicas_with_sources` at the same time.
    /// It is needed for the inserts with a quorum as well: a replica that had the inserted part has the inserted rows
    /// even if it cannot produce the result of the merge, because it does not have another source part of it.
    /// A part of a replica is inside one part of the common set, so the lists are not longer than the list of the parts of the replica.
    /// A replica that obtains a source part after the entry was created adds itself as well, see `addReplicaWithSourcePart`.
    struct ReplicaWithSomeSources
    {
        String replica;
        Strings parts;
        /// The time since which the replica does not have the other rows of the part: the earliest time of the source parts
        /// that it did not have when the entry was created. Zero if it is not known (the replica was added to the list later):
        /// then it is the time of the oldest rows of the part.
        time_t rows_missing_since = 0;
    };
    std::vector<ReplicaWithSomeSources> replicas_with_some_sources;

    /// The replicas that had each of the source parts when the entry was created (for `Merge` and `Mutate`), in the order
    /// of `source_parts`. It is filled only in `DistributedMergeTree`, where the source parts are read from other replicas
    /// until the result is produced. Unlike the lists above, it is about the parts themselves: a replica that had the rows
    /// of a source part in the form of the parts it was made of is not listed, such a replica cannot be asked for the part.
    std::vector<Strings> source_part_replicas;

    /// What identifies the data of the source parts that only the replicas that have inserted them were registered for
    /// when the entry was created (a hash of the columns and of the checksums of a part, see
    /// `StorageSimpleReplicatedMergeTree::getPartHeaderDigest`), in the order of `source_parts`; empty for the other source parts,
    /// and the list is empty if there are no such source parts. It is filled only in `DistributedMergeTree`, where a merge
    /// is assigned by a replica that does not have the source parts. The replica that has inserted such a part registers itself
    /// for the part before the part is moved to its place from the temporary directory of the query, and if the replica was stopped
    /// in between, it finds the directory by this value after the entry of the part itself is replaced by this entry,
    /// see `StorageSimpleReplicatedMergeTree::restoreInsertedPartsOnStart`. The list is cleared when the result is produced:
    /// the source parts were read at their places then.
    Strings source_part_digests;

    /// Without `with_replicas` the names of the replicas that have the part are not written, see `replicas`.
    [[nodiscard]] String toString(bool with_replicas = true) const;
    static SimpleReplicatedPartEntry parse(const String & str);

    [[nodiscard]] bool hasReplica(const String & replica) const;
    void addReplica(const String & replica);
    void removeReplica(const String & replica);

    /// The replicas that have all rows of the part: as the part itself or as the parts it is made of.
    [[nodiscard]] Strings getReplicasWithData() const;

    /// The replicas that have the rows of the part `info` that is inside this part: the replicas that have all rows of this part,
    /// and the replicas that have only some of the parts it is made of, if `info` is inside one of them.
    [[nodiscard]] Strings getReplicasWithDataOfPart(const MergeTreePartInfo & info, MergeTreeDataFormatVersion format_version) const;

    /// The replicas that have at least some rows of the part.
    [[nodiscard]] Strings getReplicasWithSomeData() const;

    /// The time when the oldest rows of the part were added to the table.
    [[nodiscard]] time_t getOldestRowsTime() const { return oldest_rows_time ? oldest_rows_time : create_time; }

    /// The time since which a replica that does not have the part does not have some of its rows, as far as the entry tells:
    /// - a replica that had all rows of the part when the entry was created has lost them after that;
    /// - a replica that had the rows of some source parts does not have the rows of the other source parts
    ///   since the earliest of them was added to the table;
    /// - a replica that had no rows of the part (it also was not running, or it did not exist) does not have its oldest rows.
    /// A merge or a mutation replaces the entries of the parts, but it does not make a replica less stale,
    /// and the replica finds it out from the entry of the result, even if it has not seen the entries of the source parts.
    [[nodiscard]] time_t getRowsMissingSince(const String & replica) const;

    /// Remembers in `replicas_with_some_sources` that the replica has the rows of the part `part_name` that is inside this part.
    /// Returns false if it is already known.
    bool addReplicaWithSourcePart(const String & replica, const String & part_name, MergeTreeDataFormatVersion format_version);

    /// The opposite: the replica does not have the rows of the part `part_name` that is inside this part, although the entry tells that it has.
    /// It happens if the replica was registered for that part, failed to obtain it, and the part was replaced with this part in the meantime:
    /// this entry has inherited the registration. A replica that was counted as having all source parts is counted as having
    /// the other source parts. Returns false if nothing is changed.
    bool removeReplicaWithSourcePart(const String & replica, const String & part_name, MergeTreeDataFormatVersion format_version);

    /// The replicas that had the source part itself when the entry was created, see `source_part_replicas`.
    [[nodiscard]] Strings getReplicasOfSourcePart(const String & source_part_name) const;

    /// Fills `source_part_replicas` of an entry that replaces the parts `source_entries` (they correspond to `source_parts`).
    void setSourcePartReplicas(const std::vector<SimpleReplicatedPartEntry> & source_entries);

    /// Fills `replicas_with_sources`, `replicas_with_some_sources`, `oldest_rows_time` and the size of an entry that replaces
    /// the parts `source_entries` (they correspond to `source_parts`) in the common set.
    void setReplicasWithSources(const std::vector<SimpleReplicatedPartEntry> & source_entries);

    /// Whether some replica has the part, so it can be fetched, or the part is on a shared disk.
    [[nodiscard]] bool isProduced() const { return type != Type::Drop && !part_header.empty() && (!replicas.empty() || !shared_disks.empty()); }

    [[nodiscard]] static const char * typeToString(Type type);
};

}
