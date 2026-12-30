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

    const bool all_ttl_calculated_if_any = false;
    const bool is_in_volume_where_merges_avoid = false;

    /// Version of the sorting key that the part was written with, see `IMergeTreeDataPart::getSortingKeyVersion`.
    /// A part with a version lower than the one of the table is merged alone to get the current sorting key
    /// (see `MergeSelectorApplier`), so whatever builds the properties of the parts of a table that can have
    /// such versions (see `MergeTreeData::supportsSortingKeyVersions`) has to fill it.
    const UInt32 sorting_key_version = 0;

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

        /// When the whole part can be dropped, zero if never.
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

PartProperties buildPartProperties(
    const MergeTreeDataPartPtr & part,
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    time_t current_time);

}
