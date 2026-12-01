#pragma once

#include "config.h"

#if USE_GPU

#include <Processors/QueryPlan/ISourceStep.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageSnapshot.h>

namespace DB
{

/** Reads the columns of `MergeTree` parts, those of its header, as the compressed blocks they are stored in, and has the
  * device expand them, so that the host neither decompresses nor sends the values at full width. It reads the ranges of
  * marks the indexes left of a part, whole compressed blocks from the one each range starts in, and the device leaves the
  * rows outside the range out of the blocks it expands.
  *
  * The rows stay on the device, see `GPUChunk`, for the steps on the GPU above it, up to `GPUToHostStep`.
  */
class ReadFromGPUCompressedColumns : public ISourceStep
{
public:
    /// A part to read: the ranges of its marks, or every row where there are none.
    struct PartToRead
    {
        DataPartPtr part;
        MarkRanges ranges;
    };

    ReadFromGPUCompressedColumns(
        SharedHeader output_header_,
        std::vector<PartToRead> parts_,
        StorageSnapshotPtr storage_snapshot_,
        ContextPtr context_,
        std::shared_ptr<const StorageLimitsList> storage_limits_,
        size_t batch_bytes_,
        size_t num_readers_);

    String getName() const override { return "ReadFromGPUCompressedColumns"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

private:
    std::vector<PartToRead> parts;
    StorageSnapshotPtr storage_snapshot;
    ContextPtr context;
    /// The limits of the rows and bytes read, of the read on the CPU this one replaces.
    std::shared_ptr<const StorageLimitsList> storage_limits;
    /// The bytes of a batch at most, which the device expands at once.
    size_t batch_bytes;
    /// Threads that read the parts, each a part at a time; with 0, as many as suit the disks of the parts.
    size_t num_readers;
};

}

#endif
