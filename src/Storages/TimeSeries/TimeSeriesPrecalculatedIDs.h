#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/PODArray_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/Chunk.h>
#include <Storages/TimeSeries/TimeSeriesDeduplicationCache.h>
#include <Storages/TimeSeries/TimeSeriesTagsRows.h>

#include <functional>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>


namespace DB
{
class StorageTimeSeries;

/// The identifiers of the time series of a remote-write request, calculated before the insert.
/// A series without labels in the request's block is known: its rows were in the "tags" table when `cache` was asked.
struct TimeSeriesPrecalculatedIDs
{
    /// For the first `ids->size()` rows of the request's block.
    ColumnPtr ids;
    DataTypePtr id_type;

    /// The table replaces its cache object when the "tags" table may have lost rows.
    TimeSeriesDeduplicationCachePtr cache;

    size_t num_known_series = 0;

    /// The approximate size of the labels left out of the request's block.
    size_t omitted_bytes = 0;

    /// Whether the flush has written the request's block. The flush sets it before it finishes the queue entry.
    bool in_flush = false;
};

/// Attached to the flushed chunk.
struct TimeSeriesPrecalculatedIDsInfo : public ChunkInfoCloneable<TimeSeriesPrecalculatedIDsInfo>
{
    struct Part
    {
        std::shared_ptr<const TimeSeriesPrecalculatedIDs> ids;
        size_t first_row;
    };

    TimeSeriesPrecalculatedIDsInfo() = default;
    TimeSeriesPrecalculatedIDsInfo(const TimeSeriesPrecalculatedIDsInfo & other) = default;

    /// Ordered by `first_row`.
    VectorWithMemoryTracking<Part> parts;
};

/// Fills the labels of time series `i`, including the metric name.
using GetTimeSeriesLabels = std::function<void(size_t i, std::vector<std::pair<std::string_view, std::string_view>> & labels)>;

/// Calculates the identifiers of `num_series` time series, looks them up in the deduplication cache of the "tags" table,
/// and sets `known` for the series whose rows are all there.
/// Returns null and leaves `known` empty if the request must be inserted with all its labels.
std::shared_ptr<TimeSeriesPrecalculatedIDs> tryPrecalculateTimeSeriesIDs(
    const StorageTimeSeries & storage,
    const ContextPtr & context,
    size_t num_series,
    const TimestampsArrays & timestamps_arrays,
    const DataTypePtr & timestamp_type,
    const GetTimeSeriesLabels & get_labels,
    PaddedPODArray<UInt8> & known);

/// Attaches the identifiers of a request to the chunk of a flush, where the request's rows start at `first_row`.
/// Returns false if the known series must be written with their labels after all, then the request must be left out of the flush.
bool addPrecalculatedTimeSeriesIDsToFlush(
    const std::shared_ptr<TimeSeriesPrecalculatedIDs> & ids,
    const StorageTimeSeries & storage,
    Chunk::ChunkInfoCollection & chunk_infos,
    size_t first_row);

}
