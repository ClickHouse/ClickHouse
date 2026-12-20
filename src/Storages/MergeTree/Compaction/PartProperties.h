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

struct MergeTreeDataPartTTLInfos;

struct PartProperties
{
    const std::string name;
    const MergeTreePartInfo info;
    const std::set<std::string> projection_names = {};

    const bool all_ttl_calculated_if_any = false;
    const bool is_in_volume_where_merges_avoid = false;

    /// Size of data part in bytes.
    const size_t size = 0;

    /// How old this data part in seconds. Negative if the part was modified after the time it is measured against.
    const time_t age = 0;

    /// Number of rows in part.
    const size_t rows = 0;

    /// Information about different TTLs for part. Used by Part Drop, Row Delete, Group By and Column Delete Merge Selectors.
    struct GeneralTTLInfo
    {
        const bool has_any_non_finished_ttls;
        /// The TTLs deleting rows: table and `WHERE`.
        const bool has_any_non_finished_row_delete_ttls;
        const bool has_any_non_finished_group_by_ttls;
        const bool has_any_non_finished_column_ttls;

        /// See `getPartDropTTL`.
        const time_t drop_ttl;
        /// The earliest time at which a row expires for an unfinished TTL deleting rows.
        const time_t row_delete_min_ttl;
        /// The earliest time at which a row expires for an unfinished `GROUP BY` TTL.
        const time_t group_by_min_ttl;
        /// The earliest time at which all rows have expired for an unfinished `GROUP BY` TTL (the minimum of their `max`).
        const time_t group_by_min_of_max_ttl;
        /// The earliest due time among the unfinished column TTLs.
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

/// The time after which a merge drops the whole part: every TTL of the part has expired, and the DELETE TTL
/// has expired for every row. Zero if the DELETE TTL never removes all rows of the part.
time_t getPartDropTTL(const StorageInMemoryMetadata & metadata_snapshot, const MergeTreeDataPartTTLInfos & ttl_infos);

PartProperties buildPartProperties(
    const MergeTreeDataPartPtr & part,
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    time_t current_time);

}
