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
/// codebook of the largest source part holding the column if it has at least `getMaxTrainingVectors` rows, otherwise one
/// trained on vectors read from granules spread evenly over all source parts holding it. The merge output is sorted, so
/// its first block is no sample. Null if `columns` has no such column.
ProductQuantizationCodebooksPtr getProductQuantizationCodebooksForMerge(
    const MergeTreeData & data,
    const StorageSnapshotPtr & storage_snapshot,
    const std::vector<MergeTreeDataPartPtr> & parts,
    const std::vector<AlterConversionsPtr> & alter_conversions,
    const NamesAndTypesList & columns,
    const std::function<void()> & check_cancelled);

/// The codebooks of the `Quantized('product', ...)` columns of `columns` that a mutation of `part` writes: the codebook
/// of the source column, by `live_source_names` (column of the new part -> column of `part`). Null if there is none.
ProductQuantizationCodebooksPtr getProductQuantizationCodebooksForMutation(
    const MergeTreeDataPartPtr & part,
    const NamesAndTypesList & columns,
    const NameToNameMap & live_source_names);

}
