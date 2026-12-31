#pragma once

#include <Columns/ColumnArray.h>
#include <Columns/IColumn.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <DataTypes/IDataType.h>
#include <Parsers/IAST_fwd.h>
#include <base/Decimal.h>

#include <string_view>
#include <utility>
#include <vector>


namespace DB
{

struct StorageID;
struct StorageInMemoryMetadata;
struct TimeSeriesSettings;

/// What decides the rows of the "tags" table of a TimeSeries table. It is shared by the code writing the rows and the code looking
/// them up in the deduplication cache, because both must come to the same `id` and the same buckets.

/// Sorts tags by name, removes exact duplicates and tags with empty values,
/// and throws if the `__name__` tag is missing or appears with conflicting values.
void sortTagsAndRemoveDuplicates(std::vector<std::pair<std::string_view, std::string_view>> & tags);

/// How the identifiers of the time series are generated.
struct TimeSeriesIDGenerator
{
    DataTypePtr id_type;
    ASTPtr expression;

    /// Whether `TimeSeriesDefaultIDCalculator` can replace `expression`.
    bool is_default = false;
};

/// `tags_metadata` is the metadata of the "tags" table.
TimeSeriesIDGenerator getTimeSeriesIDGenerator(
    const TimeSeriesSettings & settings, const StorageInMemoryMetadata & tags_metadata, const StorageID & time_series_storage_id);

/// Returns the step of the buckets of the "tags" table with the scale of the timestamp type,
/// zero for a table of an earlier version storing one row per time series.
Decimal64 getTimeSeriesTagsBucketStep(const TimeSeriesSettings & settings, const IDataType & timestamp_type);

/// The timestamps of one kind of samples (the float samples or the histogram samples) in the outer columns of the input block:
/// `offsets[i]` is the end of the range of row `i` in `timestamps`.
struct TimestampsArray
{
    TimestampsArray(ColumnArray::OffsetsView offsets_, const IColumn & timestamps_) : offsets(offsets_), timestamps(timestamps_) {}

    ColumnArray::OffsetsView offsets;
    const IColumn & timestamps;
};

using TimestampsArrays = VectorWithMemoryTracking<TimestampsArray>;

/// Converts a timestamp to `Decimal64` with the scale of the timestamp type.
inline Decimal64 toDecimal64(DateTime64 timestamp)
{
    return timestamp;
}

inline Decimal64 toDecimal64(UInt32 timestamp)
{
    return Decimal64(timestamp);
}

/// Converts a `Decimal64` value with the scale of the timestamp type back
/// to the value type of the timestamp column.
template <typename TimestampColumn>
typename TimestampColumn::ValueType toTimestamp(Decimal64 value)
{
    using TimestampValue = typename TimestampColumn::ValueType;
    if constexpr (is_decimal<TimestampValue>)
        return TimestampValue(value.value);
    else
        return static_cast<TimestampValue>(value.value);
}

/// Splits the rows of the tags block by time buckets of `tags_bucket_step` (with the scale of the timestamp type):
/// a time series gets a row for each bucket containing samples of the series (of any kind in `timestamps_arrays`),
/// and no rows if it has no samples. The `bucket` column with the buckets is added at the end of the block.
Block splitTagsBlockByBuckets(
    const Block & tags_block,
    const PaddedPODArray<UInt8> & filter,
    const TimestampsArrays & timestamps_arrays,
    const DataTypePtr & timestamp_type,
    Decimal64 tags_bucket_step,
    bool end_inclusive_buckets);

}
