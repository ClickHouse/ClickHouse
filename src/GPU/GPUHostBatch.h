#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/CompressedHostColumn.h>
#include <GPU/GPUTypes.cuh>

#include <memory>
#include <mutex>
#include <vector>

namespace DB::GPU
{

/// A column of a batch of a reader on the host: a run of compressed blocks of each of its streams, as MergeTree stores
/// them, of exactly the rows of the batch, as the marks of the streams delimit them: from the block the first row is in,
/// which skips the bytes before it, to the one the last row is in, which is cut after it. The bytes of a `String` are as
/// long as its sizes say, and may go past its rows.
struct GPUHostColumn
{
    GPUElementType type = GPUElementType::UInt8;
    CompressedHostColumn values;
    /// Of a `String` only, as `string_serialization_version = 'with_size_stream'` writes them.
    CompressedHostColumn sizes;

    void clear();
};

/// A batch of a reader on the host: a run of each column the reader reads, of exactly the `rows` rows of a range of marks.
struct GPUHostBatch
{
    std::vector<GPUHostColumn> columns;
    size_t rows = 0;

    void clear();
};

/// Batches to fill again, so that pinned memory is allocated once per stream.
class GPUHostBatchPool
{
public:
    /// An empty batch of columns of `column_types`.
    std::unique_ptr<GPUHostBatch> take(const std::vector<GPUElementType> & column_types);
    void give(std::unique_ptr<GPUHostBatch> batch);

private:
    std::mutex mutex;
    std::vector<std::unique_ptr<GPUHostBatch>> free_batches;
};

}

#endif
