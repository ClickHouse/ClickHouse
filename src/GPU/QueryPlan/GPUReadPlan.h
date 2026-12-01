#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUTypes.cuh>
#include <GPU/QueryPlan/ReadFromGPUCompressedColumns.h>

#include <Core/NamesAndTypes.h>
#include <Storages/MergeTree/MarkRange.h>

#include <vector>

namespace DB
{

/// How a GPU read is spread over its readers: how many there are, the rows of a batch, and the pieces of the parts, which
/// the readers take one at a time.
struct GPUReadPlan
{
    size_t readers = 0;
    size_t batch_rows = 0;
    std::vector<ReadFromGPUCompressedColumns::PartToRead> pieces;
};

/// The plan of a read of `columns`, of the element types `column_types` on the device, from `parts`:
/// - `num_readers` readers, or with 0, as many as suit the disks of the parts;
/// - batches of `batch_bytes` at most, and smaller if the batches of all readers would take too much of the device;
/// - the parts cut into pieces so that every reader has some to read.
GPUReadPlan planGPURead(
    std::vector<ReadFromGPUCompressedColumns::PartToRead> parts,
    const std::vector<NameAndTypePair> & columns,
    const std::vector<GPU::GPUElementType> & column_types,
    size_t batch_bytes,
    size_t num_readers);

/// The `ranges` of `part`, or all its marks, cut into batches of at most `batch_rows` rows and at least a granule, so
/// that every column of a batch starts and ends at a mark.
MarkRanges batchRangesOf(const IMergeTreeDataPart & part, const MarkRanges & ranges, size_t batch_rows);

}

#endif
