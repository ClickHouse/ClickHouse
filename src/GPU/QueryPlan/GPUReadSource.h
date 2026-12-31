#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUTypes.cuh>
#include <GPU/QueryPlan/ReadFromGPUCompressedColumns.h>

#include <Core/NamesAndTypes.h>
#include <Processors/ISource.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>

#include <atomic>
#include <memory>
#include <vector>

namespace DB
{

class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

/// The tasks of a GPU read, which its sources take one at a time, whichever is free first, like `MergeTreeReadPool`: a
/// part, and the ranges of marks of its batches to read, each a batch.
class GPUReadPool
{
public:
    explicit GPUReadPool(RangesInDataParts tasks_) : tasks(std::move(tasks_)) { }

    /// The next task no source took yet, if any.
    const RangesInDataPart * take()
    {
        const size_t index = next.fetch_add(1);
        return index < tasks.size() ? &tasks[index] : nullptr;
    }

private:
    const RangesInDataParts tasks;
    std::atomic<size_t> next{0};
};

/// What every source of a GPU read reads: the same for all of them.
struct GPUReadSettings
{
    /// The columns read, and the element types the device takes them as.
    std::vector<NameAndTypePair> columns;
    std::vector<GPU::GPUElementType> column_types;
    /// The elements of a row of each, see `GPU::uploadWidthOf`.
    std::vector<size_t> column_widths;
    MergeTreeReaderSettings reader_settings = MergeTreeReaderSettings::createFromSettings();
};

/// A source that reads the tasks of `pool` one at a time, and sends their compressed blocks to the device, a batch of a
/// range of marks at a time, which the device expands there: a chunk per batch, of its rows on the device, see `GPUChunk`.
std::shared_ptr<ISource> makeGPUReadSource(
    std::shared_ptr<GPUReadPool> pool, std::shared_ptr<const GPUReadSettings> settings, QueryStatusPtr query_status);

}

#endif
