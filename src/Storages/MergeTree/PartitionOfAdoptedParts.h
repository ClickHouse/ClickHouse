#pragma once

#include <Core/Range.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreePartition.h>

#include <functional>
#include <optional>

namespace DB
{

/** A table can adopt the data parts of another table with a different partition key
  * (see `ALTER TABLE ... ATTACH PARTITION ... FROM` and `ALTER TABLE ... MOVE PARTITION ... TO TABLE`)
  * if the partition key of the source table is more granular: all rows of a partition of the source table
  * belong to one partition of the destination table. For example, the partitions of a table partitioned
  * by day can be adopted by a table partitioned by month, or by a table without a partition key.
  *
  * The partition of the destination table is derived from the min-max index of the source parts, the data
  * is not read. The min-max index has the columns of the partition key of the source table, so the partition
  * key of the destination table can use only these columns. The partition is found if every expression
  * of the partition key of the destination table is one of the following:
  *
  * - An expression of columns that have a single value in the parts. Then it has a single value as well.
  *   For example, the source table has `PARTITION BY date` and the destination table has `PARTITION BY toYYYYMM(date)`.
  *
  * - An expression that the index analysis (`KeyCondition`) proves to have the same value for every row
  *   inside the ranges of the columns. It needs the functions of the expression to be monotonic in the ranges.
  *   For example, the source table has `PARTITION BY toDate(time)` and the destination table has
  *   `PARTITION BY toYYYYMM(time)`: a part with `time` inside one day is inside one month.
  *
  * In every other case the partition is not found, even if the rows do belong to one partition.
  *
  * `src_parts` must not have empty parts, and must not be empty unless the destination table has no partition key.
  *
  * Returns `std::nullopt` and fills `reason` if the partition is not found.
  */
std::optional<MergeTreePartition> tryGetPartitionOfAdoptedParts(
    const MergeTreeData::DataPartsVector & src_parts,
    const MergeTreeData & src_data,
    const StorageMetadataPtr & src_metadata,
    const StorageMetadataPtr & dst_metadata,
    ContextPtr context,
    String & reason);

/// Returns the range of the values of a column of the partition key of the destination table in the adopted data parts,
/// as their min-max index tells it. Returns `std::nullopt` and fills the reason if the range is not known.
using RangeOfAdoptedPartsGetter = std::function<std::optional<Range>(const NameAndTypePair & column, String & reason)>;

/// The same for data parts whose min-max index the caller reads by itself. This is how the data parts that came from
/// another server are adopted: they are not parts of a table of this server, and they cannot be loaded as the parts
/// of the destination table before they have got its partition.
std::optional<MergeTreePartition> tryGetPartitionOfAdoptedParts(
    const RangeOfAdoptedPartsGetter & get_range,
    const StorageMetadataPtr & dst_metadata,
    ContextPtr context,
    String & reason);

/// The same, but throws an exception if the partition is not found.
MergeTreePartition getPartitionOfAdoptedParts(
    const MergeTreeData::DataPartsVector & src_parts,
    const MergeTreeData & src_data,
    const StorageMetadataPtr & src_metadata,
    const MergeTreeData & dst_data,
    const StorageMetadataPtr & dst_metadata,
    ContextPtr context);

}
