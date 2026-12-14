#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmap.h>

#include <base/types.h>

#include <memory>
#include <optional>
#include <vector>

namespace DB
{

class IDataPartStorage;
class IMergeTreeDataPart;
class MergedPartOffsets;
class DeleteBitmapSnapshot;
struct MergeTreeDataPartChecksums;
struct MergeTreeSettings;
using MergeTreeDataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;
using MergeTreeDataPartsVector = std::vector<MergeTreeDataPartPtr>;

/// Where each source row of a UNIQUE KEY merge landed in the merged part. Borrows `sources` and `merged_part_offsets`.
class UniqueKeyMergeRowMap
{
public:
    /// Requires `merged_part_offsets` to map the rows. Throws LIMIT_EXCEEDED if the merged part has more rows
    /// than the dense index's UInt32 row numbers address.
    UniqueKeyMergeRowMap(
        const MergeTreeDataPartsVector & sources,
        const DeleteBitmapSnapshot & read_snapshot,
        const MergedPartOffsets & merged_part_offsets);

    /// The merged row of `source_row` of source `source_index`, or nullopt if it was dead at the snapshot.
    /// Throws CORRUPTED_DATA if `source_row` is past the source's rows.
    [[nodiscard]] std::optional<UInt64> toMergedRow(size_t source_index, UInt64 source_row) const;

    /// Every source row live at the snapshot, which is the merged part's row count.
    [[nodiscard]] UInt64 mergedRowsCount() const { return merged_rows_count; }

private:
    const MergeTreeDataPartsVector & sources;
    /// Resolved once: `toMergedRow` runs per index entry and per late kill.
    std::vector<ConstDeleteBitmapPtr> source_bitmaps;
    const MergedPartOffsets & merged_part_offsets;
    /// Per source, the rows dead at the snapshot before a given row.
    std::vector<DeleteBitmapPrefixCounts> dead_prefix_counts;
    UInt64 merged_rows_count = 0;
};

/// Writes the merged part's `unique_key_index.sst` as a k-way merge of the sources' SSTs and commits it like the INSERT path.
void writeDenseIndexOnMerge(
    const MergeTreeDataPartsVector & sources,
    const DeleteBitmapSnapshot & read_snapshot,
    const MergedPartOffsets & merged_part_offsets,
    IDataPartStorage & merged_part_storage,
    const ContextPtr & context,
    const MergeTreeSettings & storage_settings,
    MergeTreeDataPartChecksums & out_checksums,
    bool fsync);

}
