#pragma once

#include <Core/Types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <string_view>


namespace DB
{

struct MergeTreePartInfo;

/// A replica of a `DistributedMergeTree` table as the other replicas see it.
struct DistributedMergeTreeReplica
{
    String name;
    /// The replica stores parts. Otherwise it only processes queries: it observes the common set of parts, reads the parts
    /// from the replicas that have them, and it has a part only until the replicas that store parts have obtained it
    /// (a part that it has inserted).
    bool stores_parts = true;
    String availability_zone;
    /// The value of `ReplicatedMergeTreeAddress`: the host and the ports for the exchange of parts and for the queries.
    String address;
    /// The directory of the table of the replica, relative to its disks. A part of the replica on a disk that is shared
    /// between the replicas is in this directory: another replica is allowed to read a part of the table only from there.
    String data_path;

    /// `sipHash64` of the name.
    UInt64 name_hash = 0;

    [[nodiscard]] String toString() const;
    static DistributedMergeTreeReplica parse(const String & name, const String & str);
};

/// What a part needs to be considered stored reliably.
struct DistributedMergeTreePlacementRule
{
    /// The number of replicas that store the part.
    UInt64 replicas = 3;
    /// The number of availability zones of these replicas.
    UInt64 availability_zones = 1;
    /// A part that is on that many shared disks does not need replicas. Zero: the shared disks do not count.
    UInt64 shared_disks = 1;
};

/// What decides which replicas store a part, see `getPlacementHash`.
enum class DistributedMergeTreePlacementKey : uint8_t
{
    /// The partition and the first block number of the part. The parts are spread over all replicas evenly.
    /// The result of a mutation is stored where its source part is, and the result of a merge is stored where the first of its
    /// source parts is.
    Part,
    /// The partition. All parts of a partition are on the same replicas, so the merges read their source parts locally,
    /// and a query that needs one partition can be processed by one replica.
    Partition,
    /// Nothing: all parts of the table are on the same replicas, and the other replicas only process queries.
    Table,
};

DistributedMergeTreePlacementKey parseDistributedMergeTreePlacementKey(std::string_view str);

/** Which replicas store a part of a `DistributedMergeTree` table.
  *
  * It is decided by rendezvous hashing: every replica gets a score for the placement key of the part,
  * and the replicas with the highest scores store the part. Every replica calculates it by itself, and the result
  * is the same on all replicas that know the same set of replicas. When a replica is added or removed,
  * only the parts whose best replicas have changed are moved.
  *
  * The replicas that already have a part keep it, whatever their scores are (the replica that has inserted the part,
  * for example): the best replicas only add themselves until the rule is satisfied.
  */
class DistributedMergeTreePlacement
{
public:
    using Replica = DistributedMergeTreeReplica;
    using Rule = DistributedMergeTreePlacementRule;
    using Replicas = VectorWithMemoryTracking<const Replica *>;

    /// The hash of what decides the placement of the part. With `num_groups`, there are only that many different values,
    /// so the parts of the table are on at most `num_groups` different sets of replicas: it bounds the number of replicas
    /// that a query has to ask.
    static UInt64 getPlacementHash(const MergeTreePartInfo & info, DistributedMergeTreePlacementKey key, UInt64 num_groups);

    /// The score of a replica for a part: the replicas with the higher scores store the part.
    static UInt64 getScore(UInt64 placement_hash, const Replica & replica);

    /// Whether the replicas `holders` and the shared disks that have the part are enough.
    static bool isSatisfied(const Rule & rule, const Replicas & holders, size_t num_shared_disks);

    /// The replicas that have to obtain the part in addition to `holders` (the replicas that store parts and have this part),
    /// in the order of their scores. `candidates` are the replicas that store parts.
    static Replicas chooseNewHolders(
        const Rule & rule, UInt64 placement_hash, const Replicas & candidates, const Replicas & holders, size_t num_shared_disks);

    /// Whether the replica can be among the replicas that have to obtain the part, if nobody has the part.
    /// It does not need the replicas that have the part, so the entry of the part is not read from Keeper
    /// by the replicas that will not store the part anyway.
    static bool canBeHolder(const Rule & rule, UInt64 placement_hash, const Replicas & candidates, const Replica & replica);
};

}
