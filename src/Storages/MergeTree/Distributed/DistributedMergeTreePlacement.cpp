#include <Storages/MergeTree/Distributed/DistributedMergeTreePlacement.h>

#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Common/Exception.h>
#include <Common/HashTable/Hash.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SipHash.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_FORMAT_VERSION;
}

String DistributedMergeTreeReplica::toString() const
{
    WriteBufferFromOwnString out;
    out << "format version: 1\n"
        << "stores parts: " << stores_parts << "\n"
        << "availability zone: " << escape << availability_zone << "\n"
        << "address: " << escape << address << "\n"
        << "data path: " << escape << data_path << "\n";
    return out.str();
}

DistributedMergeTreeReplica DistributedMergeTreeReplica::parse(const String & name, const String & str)
{
    DistributedMergeTreeReplica res;
    res.name = name;
    res.name_hash = sipHash64(name);

    ReadBufferFromString in(str);

    UInt64 format_version = 0;
    in >> "format version: " >> format_version >> "\n";
    if (format_version != 1)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown format version {} of the node of a replica of a DistributedMergeTree table", format_version);

    in >> "stores parts: " >> res.stores_parts >> "\n";
    in >> "availability zone: " >> escape >> res.availability_zone >> "\n";
    in >> "address: " >> escape >> res.address >> "\n";
    in >> "data path: " >> escape >> res.data_path >> "\n";
    assertEOF(in);

    return res;
}

DistributedMergeTreePlacementKey parseDistributedMergeTreePlacementKey(std::string_view str)
{
    if (str == "part")
        return DistributedMergeTreePlacementKey::Part;
    if (str == "partition")
        return DistributedMergeTreePlacementKey::Partition;
    if (str == "table")
        return DistributedMergeTreePlacementKey::Table;

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Unknown value '{}' of the `distributed_placement_key` setting: it must be 'part', 'partition' or 'table'", str);
}

UInt64 DistributedMergeTreePlacement::getPlacementHash(const MergeTreePartInfo & info, DistributedMergeTreePlacementKey key, UInt64 num_groups)
{
    UInt64 hash = 0;

    switch (key)
    {
        case DistributedMergeTreePlacementKey::Part:
        {
            SipHash sip;
            const String & partition_id = info.getPartitionId();
            sip.update(partition_id.size());
            sip.update(partition_id.data(), partition_id.size());
            sip.update(info.min_block);
            hash = sip.get64();
            break;
        }
        case DistributedMergeTreePlacementKey::Partition:
        {
            const String & partition_id = info.getPartitionId();
            hash = sipHash64(partition_id);
            break;
        }
        case DistributedMergeTreePlacementKey::Table:
            break;
    }

    if (num_groups)
        hash %= num_groups;

    return hash;
}

UInt64 DistributedMergeTreePlacement::getScore(UInt64 placement_hash, const Replica & replica)
{
    return intHash64(intHash64(placement_hash) ^ replica.name_hash);
}

namespace
{

size_t countAvailabilityZones(const DistributedMergeTreePlacement::Replicas & replicas)
{
    SetWithMemoryTracking<std::string_view> zones;
    for (const auto * replica : replicas)
        zones.insert(replica->availability_zone);
    return zones.size();
}

}

bool DistributedMergeTreePlacement::isSatisfied(const Rule & rule, const Replicas & holders, size_t num_shared_disks)
{
    if (rule.shared_disks && num_shared_disks >= rule.shared_disks)
        return true;

    return holders.size() >= rule.replicas && countAvailabilityZones(holders) >= rule.availability_zones;
}

DistributedMergeTreePlacement::Replicas DistributedMergeTreePlacement::chooseNewHolders(
    const Rule & rule, UInt64 placement_hash, const Replicas & candidates, const Replicas & holders, size_t num_shared_disks)
{
    Replicas res;

    if (rule.shared_disks && num_shared_disks >= rule.shared_disks)
        return res;

    SetWithMemoryTracking<std::string_view> chosen;
    SetWithMemoryTracking<std::string_view> zones;
    for (const auto * holder : holders)
    {
        chosen.insert(holder->name);
        zones.insert(holder->availability_zone);
    }

    if (chosen.size() >= rule.replicas && zones.size() >= rule.availability_zones)
        return res;

    VectorWithMemoryTracking<std::pair<UInt64, const Replica *>> ranked;
    ranked.reserve(candidates.size());
    for (const auto * candidate : candidates)
        if (!chosen.contains(candidate->name))
            ranked.emplace_back(getScore(placement_hash, *candidate), candidate);

    /// The names break the ties, so the order is the same on all replicas.
    std::sort(ranked.begin(), ranked.end(), [](const auto & left, const auto & right)
    {
        if (left.first != right.first)
            return left.first > right.first;
        return left.second->name < right.second->name;
    });

    /// The best replicas are taken until there are enough of them. A replica is skipped if the remaining places
    /// would not be enough for the availability zones that are still needed.
    for (const auto & [_, candidate] : ranked)
    {
        if (chosen.size() >= rule.replicas)
            break;

        const size_t places_after = rule.replicas - chosen.size() - 1;
        const size_t zones_after = zones.size() + (zones.contains(candidate->availability_zone) ? 0 : 1);
        const size_t zones_needed_after = rule.availability_zones > zones_after ? rule.availability_zones - zones_after : 0;
        if (zones_needed_after > places_after)
            continue;

        chosen.insert(candidate->name);
        zones.insert(candidate->availability_zone);
        res.push_back(candidate);
    }

    /// The replicas that have the part can be in too few availability zones: then more replicas than `rule.replicas` are needed.
    for (const auto & [_, candidate] : ranked)
    {
        if (zones.size() >= rule.availability_zones)
            break;

        if (chosen.contains(candidate->name) || zones.contains(candidate->availability_zone))
            continue;

        chosen.insert(candidate->name);
        zones.insert(candidate->availability_zone);
        res.push_back(candidate);
    }

    return res;
}

bool DistributedMergeTreePlacement::canBeHolder(const Rule & rule, UInt64 placement_hash, const Replicas & candidates, const Replica & replica)
{
    /// A replica that is not among the best `rule.replicas` ones can be chosen only as the best replica of its availability zone.
    /// It is checked first, without sorting the replicas: it is done for every part of the table on every replica.
    const UInt64 score = getScore(placement_hash, replica);

    size_t num_better = 0;
    bool has_better_in_zone = false;
    bool is_candidate = false;

    for (const auto * candidate : candidates)
    {
        if (candidate->name == replica.name)
        {
            is_candidate = true;
            continue;
        }

        const UInt64 candidate_score = getScore(placement_hash, *candidate);
        if (candidate_score > score || (candidate_score == score && candidate->name < replica.name))
        {
            ++num_better;
            has_better_in_zone |= candidate->availability_zone == replica.availability_zone;
        }
    }

    if (!is_candidate)
        return false;

    if (num_better < rule.replicas && rule.availability_zones <= 1)
        return true;

    if (num_better >= rule.replicas && (rule.availability_zones <= 1 || has_better_in_zone))
        return false;

    const Replicas new_holders = chooseNewHolders(rule, placement_hash, candidates, {}, 0);
    return std::ranges::any_of(new_holders, [&](const Replica * holder) { return holder->name == replica.name; });
}

}
