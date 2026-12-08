#pragma once

#include <Core/Names.h>
#include <Core/NamesAndTypes.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>

#include <functional>
#include <memory>
#include <vector>

namespace DB
{

class MergeTreeData;
class AlterConversions;
using AlterConversionsPtr = std::shared_ptr<const AlterConversions>;
struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

/// The codebooks of the `Quantized('product', ...)` columns of `columns` that a merge of `parts` writes: for each, the
/// codebook of the largest source part with the column (held, or read as its default) if it holds one and has at least
/// `getTrainingSampleSize` rows and at least half of the rows of those parts, otherwise one trained on vectors read from
/// granules spread evenly over all of them, if they all have the codec's dimensions. Null if there is none.
ProductQuantizationCodebooksPtr getProductQuantizationCodebooksForMerge(
    const MergeTreeData & data,
    const StorageSnapshotPtr & storage_snapshot,
    const std::vector<MergeTreeDataPartPtr> & parts,
    const std::vector<AlterConversionsPtr> & alter_conversions,
    const NamesAndTypesList & columns,
    const std::function<void()> & check_cancelled);

/// The codebooks of the `Quantized('product', ...)` columns of `columns` that a mutation of `part` writes: the codebook
/// of the source column, by `live_source_names` (column of the new part -> column of `part`), if it has the shape of
/// the new column's, otherwise one trained on vectors read from granules spread evenly over the source column (or the
/// default of a column `part` does not hold), if they all have the codec's dimensions. Null if there is none.
ProductQuantizationCodebooksPtr getProductQuantizationCodebooksForMutation(
    const MergeTreeData & data,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeDataPartPtr & part,
    const AlterConversionsPtr & alter_conversions,
    const NamesAndTypesList & columns,
    const NameToNameMap & live_source_names,
    const std::function<void()> & check_cancelled);

}
