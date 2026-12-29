#pragma once

#include <Core/DistributedExecutionFormats.h>
#include <Core/Field.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/SortDescription.h>
#include <Interpreters/ActionsDAG.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/RangesInDataPart.h>

#include <functional>
#include <optional>

namespace DB
{

/// Adds the FINAL merge transform for the table's merging engine on top of `pipe`, collapsing rows
/// that share the sort key into the single FINAL result. The pipe's input streams must already be
/// sorted by `sort_description`. For `Replacing` with `enable_vertical_final`, appends the
/// `SelectByIndicesTransform` that materializes the vertical-final result. `read_in_reverse` means
/// the input streams are read in the reverse order relative to the storage order (supported only
/// for `Replacing`, see `ReplacingSortedAlgorithm`).
void addMergingFinal(
    Pipe & pipe,
    const SortDescription & sort_description,
    MergeTreeData::MergingParams merging_params,
    const StorageMetadataPtr & metadata_snapshot,
    size_t max_block_size_rows,
    bool enable_vertical_final,
    bool read_in_reverse = false);

/// One lane of a distributed task's read: the marks it reads, and for a lane with borders the range
/// `(borders[index-1], borders[index]]` of key values to which its rows are trimmed. The marks of such a lane also
/// hold the granules that cross a border. In a `FINAL` read, a lane with borders is an intersecting layer: it is
/// read in order, trimmed, then merge-deduplicated. In another read it is a bucket of a read divided by key ranges.
struct DistributedReadBucket
{
    RangesInDataPartsDescription marks;
    bool has_borders = false;
    VectorWithMemoryTracking<VectorWithMemoryTracking<Field>> borders;
    size_t index = 0;

    /// The format of one lane in the task parameter of a distributed read. The borders are written as values of
    /// the first columns of `primary_key`.
    void serialize(WriteBuffer & out, const KeyDescription & primary_key, const DistributedExecutionFormatsVersion & formats) const;
    void deserialize(ReadBuffer & in, const KeyDescription & primary_key, const DistributedExecutionFormatsVersion & formats);
};

/// Checks the lanes that the task of a read without `FINAL` received, and keeps in `pipe`, the read of the only lane,
/// the rows of the key range of the lane. `divided_by_key_ranges` is what the read step says about its lanes.
/// Without the trim, the rows of a granule that crosses a border would come from two tasks.
void trimToKeyRangeOfTask(
    Pipe & pipe,
    const DistributedReadBucket & lane,
    bool divided_by_key_ranges,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr context);

/// Reads one lane's marks into a pipe -- the part-source-specific seam of `buildDistributedFinalPipe`.
using DistributedFinalReadStepGetter = std::function<Pipe(const RangesInDataPartsDescription & marks)>;

/// Reads the non-intersecting (no-merge) lanes of a distributed FINAL, applying the engine's FINAL
/// sign/is-deleted filter (`Collapsing` hides unmatched negative-sign rows; `Replacing` with an is-deleted
/// column hides deleted rows; other engines need none). `read` reads the given columns into a pipe.
Pipe readNonIntersectingFinalWithEngineFilter(
    const MergeTreeData::MergingParams & merging_params,
    const Names & origin_column_names,
    ContextPtr context,
    const std::function<Pipe(const Names & columns)> & read);

/// Builds a single full FINAL merge over all parts: sorts the in-order streams from `read_all_parts_in_order`
/// by the sorting key and merges them in one group to remove duplicate rows, with no primary-key-range split.
/// Used when a FINAL read was not split by primary-key range (a distributed read that lands every part on one
/// node, so a full merge over them matches single-node FINAL). The primary key need not be range-splittable.
/// `out_projection` maps the merge output (which carries the extra sorting columns) back to the input columns.
Pipe buildFullFinalMergePipe(
    const StorageMetadataPtr & metadata_snapshot,
    MergeTreeData::MergingParams merging_params,
    size_t max_block_size_rows,
    bool enable_vertical_final,
    ContextPtr context,
    std::optional<ActionsDAG> & out_projection,
    const std::function<Pipe()> & read_all_parts_in_order);

/// Builds the FINAL read pipe for a distributed task's lanes, like single-node parallel FINAL: one in-order
/// read + PK-range-layer trim + merge-dedup per intersecting lane, plus one engine-filtered read of the
/// non-intersecting lanes, all united. `read_lane_in_order` and `read_non_intersecting` turn lane marks into
/// pipes (the part-source seam).
Pipe buildDistributedFinalPipe(
    const VectorWithMemoryTracking<DistributedReadBucket> & lanes,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeData::MergingParams & merging_params,
    size_t max_block_size_rows,
    bool enable_vertical_final,
    ContextPtr context,
    std::optional<ActionsDAG> & out_projection,
    const DistributedFinalReadStepGetter & read_lane_in_order,
    const DistributedFinalReadStepGetter & read_non_intersecting);

}
