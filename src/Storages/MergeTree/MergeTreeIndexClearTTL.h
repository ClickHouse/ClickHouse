#pragma once

#include <Core/Names.h>
#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>

#include <ctime>
#include <map>
#include <memory>

namespace DB
{

class IMergeTreeDataPart;
using MergeTreeDataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;
struct StorageInMemoryMetadata;

/// The skip indexes whose `CLEAR INDEX` rule has expired for every row covered by `ttl_infos`,
/// mapped to the earliest such rule's TTL. A TTL at or before the Unix epoch maps to 1.
std::map<String, time_t> getIndexesWithExpiredClearTTL(
    const StorageInMemoryMetadata & metadata, const MergeTreeDataPartTTLInfos & ttl_infos, time_t current_time);

/// Whether every `CLEAR INDEX` TTL reads only columns in `columns`.
bool indexClearTTLsReadOnly(const StorageInMemoryMetadata & metadata, const Names & columns);

struct ExpiredIndexFiles
{
    NameSet files;
    bool packed_archive_dirty = false;
};

/// The files of the part's expired skip indexes, and whether any of them is in `skp_idx.packed`.
ExpiredIndexFiles getExpiredIndexFiles(
    const IMergeTreeDataPart & part, const std::shared_ptr<const StorageInMemoryMetadata> & metadata_snapshot, time_t current_time);

/// Whether a `TTLClearIndex` merge can hardlink the part's files on this replica rather than copy them.
bool canHardlinkFilesForIndexClear(const MergeTreeDataPartPtr & part);

}
