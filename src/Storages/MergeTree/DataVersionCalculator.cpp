#include <Storages/MergeTree/DataVersionCalculator.h>

#include <Common/SipHash.h>

namespace DB
{

namespace
{

UInt64 hashPartsGeneration(const DataPartsVector & parts)
{
    SipHash hash;
    hash.update(parts.size());
    for (const auto & part : parts)
        hash.update(part->name);
    return hash.get64();
}

template <typename Map>
UInt64 hashVersionMap(const Map & map)
{
    /// Hash each entry separately and sum the results to stay independent of unordered_map iteration order.
    UInt64 result = 0;
    for (const auto & [key, value] : map)
    {
        SipHash hash;
        hash.update(key);
        hash.update(static_cast<Int64>(value));
        result += hash.get64();
    }
    return result;
}

UInt64 hashMutationState(const MergeTreeData::IMutationsSnapshot & snapshot, const DeleteBitmapSnapshotPtr & uk_read_snapshot)
{
    const auto * mutations = dynamic_cast<const MergeTreeData::MutationsSnapshotBase *>(&snapshot);
    if (!mutations)
        return 0;

    SipHash hash;
    const auto & params = mutations->params;
    hash.update(params.metadata_version);
    hash.update(params.min_part_metadata_version);
    hash.update(params.min_patch_metadata_version);
    hash.update(params.need_data_mutations);
    hash.update(params.need_alter_mutations);
    hash.update(params.need_patch_parts);
    hash.update(params.has_lightweight_delete_parts);
    hash.update(params.min_part_data_versions ? hashVersionMap(*params.min_part_data_versions) : 0);
    hash.update(params.max_mutation_versions ? hashVersionMap(*params.max_mutation_versions) : 0);

    /// Patch parts do not belong to `parts`, but they affect read results after lightweight updates.
    UInt64 patch_parts_hash = 0;
    for (const auto & [partition_id, patches] : mutations->patches_by_partition)
    {
        SipHash patches_hash;
        patches_hash.update(partition_id);
        patches_hash.update(patches.size());
        for (const auto & patch : patches)
            patches_hash.update(patch->name);
        patch_parts_hash += patches_hash.get64();
    }
    hash.update(patch_parts_hash);

    hash.update(mutations->counters.num_data);
    hash.update(mutations->counters.num_alter);
    hash.update(mutations->counters.num_metadata);

    if (uk_read_snapshot)
    {
        hash.update(uk_read_snapshot->snapshotCSN());
        hash.update(uk_read_snapshot->readerTID().getHash());
    }
    else
    {
        hash.update(static_cast<UInt64>(0));
        hash.update(static_cast<UInt64>(0));
    }

    return hash.get64();
}

}

DataVersion computeDataVersion(
    UInt64 version,
    const DataPartsVector & parts,
    const MergeTreeData::IMutationsSnapshot & mutations_snapshot,
    const DeleteBitmapSnapshotPtr & uk_read_snapshot,
    UInt64 metadata_version)
{
    DataVersion result;
    result.version = version;
    result.parts_generation = hashPartsGeneration(parts);
    result.mutation_version = hashMutationState(mutations_snapshot, uk_read_snapshot);
    result.metadata_version = metadata_version;
    return result;
}

}
