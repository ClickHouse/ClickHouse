#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/CompressedHostColumn.h>
#include <GPU/GPUTypes.cuh>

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

}

#endif
