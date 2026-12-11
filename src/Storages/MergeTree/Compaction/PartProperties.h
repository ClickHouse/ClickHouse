#pragma once

#include <Storages/MergeTree/MergeTreePartInfo.h>

#include <Disks/IStoragePolicy.h>

#include <Core/UUID.h>

#include <optional>
#include <set>
#include <span>
#include <ctime>

namespace DB
{

class IMergeTreeDataPart;
using MergeTreeDataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;

struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

struct PartProperties
{
    const std::string name;
    const MergeTreePartInfo info;
    const std::set<std::string> projection_names = {};

    /// Whether the part has the `_block_number` and `_block_offset` columns. Only merges and mutations store them,
    /// so a part that stores neither of them is not different from the parts that a merge in this table produces:
    /// it counts as having the columns enabled for the table, or both if none is enabled.
    const bool has_block_number_column = false;
    const bool has_block_offset_column = false;

    const bool all_ttl_calculated_if_any = false;
    const bool is_in_volume_where_merges_avoid = false;

    /// Size of data part in bytes.
    const size_t size = 0;

    /// How old this data part in seconds. Negative if the part was modified after the time it is measured against.
    const time_t age = 0;

    /// Number of rows in part.
    const size_t rows = 0;

    /// Information about different TTLs for part. Used by Part/Row Delete Merge Selectors.
    struct GeneralTTLInfo
    {
        const bool has_any_non_finished_ttls;
        const bool has_any_non_finished_row_ttls;
        const bool has_any_non_finished_column_ttls;
        const time_t part_min_ttl;
        const time_t part_max_ttl;
        /// The earliest due time among the unfinished column TTLs, as opposed to `part_min_ttl`,
        /// which is the minimum across the row TTLs as well.
        const time_t column_min_ttl;
    };
    const std::optional<GeneralTTLInfo> general_ttl_info = std::nullopt;

    /// Information about recompression TTL for part. Used by Recompress Merge Selector.
    struct RecompressTTLInfo
    {
        const bool will_change_codec;
        const time_t next_recompress_ttl;
    };
    const std::optional<RecompressTTLInfo> recompression_ttl_info = std::nullopt;
};

using PartsRange = std::vector<PartProperties>;
using PartsRanges = std::vector<PartsRange>;
using PartsRangeView = std::span<const PartProperties>;

PartProperties buildPartProperties(
    const MergeTreeDataPartPtr & part,
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    time_t current_time);

}
