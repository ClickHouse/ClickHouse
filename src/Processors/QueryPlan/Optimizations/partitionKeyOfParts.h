#pragma once

#include <Core/Names.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <base/types.h>
#include <optional>

namespace DB
{

class ReadFromMergeTree;

namespace QueryPlanOptimizations
{

/// Whether every part is in the partition which the current partition key gives for the values in the
/// part. A reader that groups parts by partition needs it: rows with equal keys meet in one group only if
/// their parts are in the partition of the keys.
///
/// It does not hold for the parts whose partition was computed in another way, e.g. before an
/// `ALTER TABLE ... MODIFY COLUMN` which changed the results of the partition key: a part keeps its
/// partition when it is merged or mutated. So the partition key is evaluated for every part, on the
/// smallest and on the largest value of each of its columns in the part, which are in the minmax index of
/// the part. Every checked element of the partition key must be computed from one column, so these are the
/// values of the element in two rows of the part.
///
/// For an element which is monotonic in its column it proves that every row of the part is in the
/// partition of the part. For another element (`a % 4`, a hash) it proves it for these two rows only,
/// and no metadata of a part tells more. A part passes with other rows in a wrong partition only if a
/// function gives other results than when the part was written for some of the values and not for the
/// smallest and the largest ones. The pruning of partitions by a filter (`WHERE a % 4 = 1` drops the
/// parts of the other partitions) has to assume that it does not happen as well: a function whose results
/// change is kept under another name for the partition keys (`moduloLegacy`, see
/// `MergeTreePartition::adjustPartitionKey`, used here too). A change of the type of a column is
/// different, it is an allowed operation: a function of a column whose type could have been changed is
/// not proved by this check unless the function is monotonic, so the caller must not accept it.
///
/// With `key_element` only that element of the partition key is computed and checked. The other elements can
/// then be computed from several columns.
bool partsFollowPartitionKey(
    const ReadFromMergeTree & reading, const RangesInDataParts & parts, std::optional<size_t> key_element = std::nullopt);

/// Whether a merge can change the value of one of `partition_key_columns`. The merged row stays in the partition
/// of its source rows, so equal values of the column can then be in different partitions.
bool mergesCanChangePartitionKeyColumns(const ReadFromMergeTree & reading, const Names & partition_key_columns);

/// Whether one of `parts` has a record of a `TTL ... GROUP BY` that the table no longer has. The assignments of the TTL
/// are not in the record, so it could have changed any column, and the changed rows stay in the partition of the part.
/// A part loses the record when the table gets another TTL and the TTL values of the part are calculated again.
bool partsHaveRemovedGroupByTTL(const ReadFromMergeTree & reading, const RangesInDataParts & parts);

}

}
