#pragma once

#include <Core/Names.h>
#include <Core/Types.h>
#include <Storages/MergeTree/MergeType.h>

#include <ctime>


namespace DB
{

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

    /// The hash of the columns and the checksums of the part, see `ReplicatedMergeTreePartHeader`.
    /// It is empty while no replica has produced the part: for a merge or a mutation that is assigned but not finished.
    /// The first replica that finishes it writes the value, and the other replicas compare their results with it.
    String part_header;

    /// The replicas that have the part.
    /// For `Drop`: the replicas that have removed the parts covered by the entry.
    Strings replicas;

    /// The replicas that had the data of all source parts at the moment when the entry was created (for `Merge` and `Mutate`):
    /// every source part was either on the replica or was itself made of the parts that were on the replica.
    /// These replicas have the rows of the part although they may not have the part yet.
    /// It is needed for the inserts with a quorum: a part can be merged before the insert has found out that the quorum is reached.
    Strings replicas_with_sources;

    [[nodiscard]] String toString() const;
    static SimpleReplicatedPartEntry parse(const String & str);

    [[nodiscard]] bool hasReplica(const String & replica) const;
    void addReplica(const String & replica);
    void removeReplica(const String & replica);

    /// The replicas that have the rows of the part: as the part itself or as the parts it is made of.
    [[nodiscard]] Strings getReplicasWithData() const;

    /// Whether some replica has the part, so it can be fetched.
    [[nodiscard]] bool isProduced() const { return type != Type::Drop && !part_header.empty() && !replicas.empty(); }

    [[nodiscard]] static const char * typeToString(Type type);
};

}
