#pragma once

#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/RangesInDataPart.h>

namespace DB
{

struct PartsRemoteFSInfo
{
    /// True for an empty set of parts, like `std::all_of`. `ReadFromMergeTree::read` relies on it: reading a
    /// layer of key ranges that has no parts still has to return a stream, so that the streams of the tables
    /// of a join sharded by primary-key ranges stay paired one to one.
    bool all_parts_on_remote_disk = true;
    bool any_parts_on_remote_disk = false;
};

inline PartsRemoteFSInfo analyzePartsOnRemoteFS(const RangesInDataParts & parts)
{
    PartsRemoteFSInfo result;

    for (const auto & part : parts)
    {
        const bool part_on_remote_disk = part.data_part->isStoredOnRemoteDisk();
        result.any_parts_on_remote_disk |= part_on_remote_disk;
        result.all_parts_on_remote_disk &= part_on_remote_disk;

        // Once both flags diverge, the result cannot change anymore.
        if (result.any_parts_on_remote_disk && !result.all_parts_on_remote_disk)
            break;
    }

    return result;
}

}
