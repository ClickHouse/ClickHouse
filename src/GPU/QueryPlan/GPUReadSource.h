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

/// The pieces of parts that the sources of a GPU read take one at a time, whichever is free first, like
/// `MergeTreeReadPool`.
class GPUReadPool
{
public:
    explicit GPUReadPool(std::vector<ReadFromGPUCompressedColumns::PartToRead> pieces_) : pieces(std::move(pieces_)) { }

    /// The next piece no source took yet, if any.
    const ReadFromGPUCompressedColumns::PartToRead * take()
    {
        const size_t index = next.fetch_add(1);
        return index < pieces.size() ? &pieces[index] : nullptr;
    }

private:
    const std::vector<ReadFromGPUCompressedColumns::PartToRead> pieces;
    std::atomic<size_t> next{0};
};

/// What every source of a GPU read reads: the same for all of them.
struct GPUReadSettings
{
    /// The columns read, and the element types the device takes them as.
    std::vector<NameAndTypePair> columns;
    std::vector<GPU::GPUElementType> column_types;
    MergeTreeReaderSettings reader_settings = MergeTreeReaderSettings::createFromSettings();
    /// The rows of a batch at most, a range of marks each.
    size_t batch_rows = 0;
};

/// A source that reads the pieces of `pool` one at a time, and sends their compressed blocks to the device, a batch of a
/// range of marks at a time, which the device expands there: a chunk per batch, of its rows on the device, see `GPUChunk`.
std::shared_ptr<ISource> makeGPUReadSource(
    std::shared_ptr<GPUReadPool> pool, std::shared_ptr<const GPUReadSettings> settings, QueryStatusPtr query_status);

}

#endif
