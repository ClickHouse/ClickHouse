#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUDeviceBatch.h>
#include <GPU/GPUFuture.h>
#include <GPU/GPUHostBatch.h>
#include <GPU/GPUMemory.h>
#include <GPU/QueryPlan/MergeTreeCompressedColumnsReader.h>

#include <array>
#include <memory>
#include <optional>
#include <vector>

namespace DB
{

/** The compressed blocks that a source of a GPU read sends to the device, staged in pinned memory, from which the device
  * copies them without the host waiting. The source fills one batch while the device copies and expands the other, both on
  * the stream of the batches, and fills a batch again once the device is done with it.
  *
  * Once the device is done with a batch, its blocks are checked as the device found them: by the statuses of nvcomp, and by
  * where the strings end. The reader checks the checksums of the blocks, so that only a fault of nvcomp or of the reader is
  * found here, and the batch is checked when it is filled again, or at `finish`.
  */
class GPUPinnedBatches
{
public:
    using ColumnBlock = MergeTreeCompressedColumnsReader::ColumnBlock;

    /// Of columns of `column_types`, the columns that the blocks are of, with `column_widths` elements in a row.
    GPUPinnedBatches(const std::vector<GPU::GPUElementType> & column_types, const std::vector<size_t> & column_widths);

    /// Waits for the device to be done with the pinned memory.
    ~GPUPinnedBatches();

    GPUPinnedBatches(const GPUPinnedBatches &) = delete;
    GPUPinnedBatches & operator=(const GPUPinnedBatches &) = delete;

    /// The stream the batches are copied and expanded on, which the chunks of the source are made on.
    const std::shared_ptr<GPU::StreamPtr> & stream() const { return upload_stream; }

    /// Stages a block in the batch being filled.
    void add(const ColumnBlock & block);

    /// Sends the batch being filled, of `rows` rows, to the device, and goes on to fill the other. Its columns on the device
    /// are ready once the stream is done with what is queued on it now.
    GPU::GPUFuture<GPU::GPUDeviceBatch> send(size_t rows);

    /// Once the read is done: waits for the device to be done with every batch sent, and checks them.
    void finish();

private:
    struct Batch
    {
        GPU::GPUHostBatch host;
        /// Of a batch sent: what the device finds of its blocks, once it is done with it.
        std::optional<GPU::GPUFuture<GPU::GPUUploadCheck>> check;
    };

    /// The batch being filled, once the device is done with it.
    Batch & filling();

    static void waitAndCheck(Batch & batch);

    const std::shared_ptr<GPU::StreamPtr> upload_stream;
    std::array<Batch, 2> batches;
    size_t current = 0;
};

}

#endif
