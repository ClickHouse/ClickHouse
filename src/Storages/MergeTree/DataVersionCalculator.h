#pragma once

#include <Storages/MergeTree/MergeTreeData.h>

namespace DB
{

/// Fingerprint of the exact data view a storage snapshot holds (active parts, mutation state and
/// metadata). Computed only when the query plan cache is enabled; kept out of `MergeTreeData` so
/// the cache support adds no algorithm there.
DataVersion computeDataVersion(
    UInt64 version,
    const DataPartsVector & parts,
    const MergeTreeData::IMutationsSnapshot & mutations_snapshot,
    const DeleteBitmapSnapshotPtr & uk_read_snapshot,
    UInt64 metadata_version);

}
