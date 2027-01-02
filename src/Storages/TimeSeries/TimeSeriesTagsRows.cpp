#include <Storages/TimeSeries/TimeSeriesTagsRows.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnsNumber.h>
#include <Common/typeid_cast.h>
#include <Core/DecimalFunctions.h>
#include <Core/TimeSeries/TimeSeriesTimestampLimits.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Parsers/ASTFunction.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesDefaultIDCalculator.h>
#include <Storages/TimeSeries/TimeSeriesID.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/getTimeSeriesBucket.h>
#include <base/sort.h>

#include <algorithm>


namespace DB
{

namespace TimeSeriesSetting
{
    extern const TimeSeriesSettingsASTFunction id_generator;
    extern const TimeSeriesSettingsUInt64 tags_bucket_step_seconds;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TIME_SERIES_TAGS;
}


void sortTagsAndRemoveDuplicates(std::vector<std::pair<std::string_view, std::string_view>> & tags)
{
    if (!std::is_sorted(tags.begin(), tags.end()))
        std::sort(tags.begin(), tags.end());
    tags.erase(std::unique(tags.begin(), tags.end()), tags.end());

    /// After lexicographic sort, if there is a tag with an empty name it should be first.
    if (!tags.empty() && tags.front().first.empty())
        throw Exception(ErrorCodes::ILLEGAL_TIME_SERIES_TAGS, "Tag name must not be empty");

    std::erase_if(tags, [](const auto & x) { return x.second.empty(); });

    auto adjacent = std::adjacent_find(tags.begin(), tags.end(),
        [](const auto & left, const auto & right) { return left.first == right.first; });
    if (adjacent != tags.end())
    {
        throw Exception(
            ErrorCodes::ILLEGAL_TIME_SERIES_TAGS,
            "Found two tags with the same name {} but different values {} and {}",
            adjacent->first, adjacent->second, std::next(adjacent)->second);
    }

    auto it = std::lower_bound(tags.begin(), tags.end(), TimeSeriesTagNames::MetricName,
        [](const auto & tag, const char * name) { return tag.first < name; });
    if (it == tags.end() || it->first != TimeSeriesTagNames::MetricName)
        throw Exception(ErrorCodes::ILLEGAL_TIME_SERIES_TAGS,
            "Metric name is missing: the `metric_name` column is empty and there is no `{}` tag with a non-empty value",
            TimeSeriesTagNames::MetricName);
}


TimeSeriesIDGenerator getTimeSeriesIDGenerator(
    const TimeSeriesSettings & settings, const StorageInMemoryMetadata & tags_metadata, const StorageID & time_series_storage_id)
{
    const auto & id_column = tags_metadata.columns.get(TimeSeriesColumnNames::ID);

    TimeSeriesIDGenerator res;
    res.id_type = id_column.type;
    res.expression = settings[TimeSeriesSetting::id_generator].value;
    if (!res.expression)
        res.expression = id_column.default_desc.expression;
    if (!res.expression)
        res.expression = TimeSeriesID::getDefaultExpression(res.id_type, time_series_storage_id);

    const auto & metric_name_type = tags_metadata.columns.get(TimeSeriesColumnNames::MetricName).type;
    const auto * tags_type = typeid_cast<const DataTypeMap *>(tags_metadata.columns.get(TimeSeriesColumnNames::Tags).type.get());
    res.is_default = tags_type && TimeSeriesDefaultIDCalculator::isSupported(res.id_type, *res.expression, *metric_name_type, *tags_type);
    return res;
}


Decimal64 getTimeSeriesTagsBucketStep(const TimeSeriesSettings & settings, const IDataType & timestamp_type)
{
    if (!settings.hasBucketedTags())
        return Decimal64(0);

    Int64 timestamp_scale_multiplier = DecimalUtils::scaleMultiplier<Int64>(tryGetDecimalScale(timestamp_type).value_or(0));
    return Decimal64(static_cast<Int64>(settings[TimeSeriesSetting::tags_bucket_step_seconds].value) * timestamp_scale_multiplier);
}


namespace
{
    /// Splits the rows of the tags block by time buckets for the timestamps stored in `TimestampColumn` (see splitTagsBlockByBuckets).
    template <typename TimestampColumn>
    Block splitTagsBlockByBucketsForTimestampType(
        const Block & tags_block,
        const PaddedPODArray<UInt8> & filter,
        const TimestampsArrays & timestamps_arrays,
        const DataTypePtr & timestamp_type,
        Decimal64 tags_bucket_step,
        bool end_inclusive_buckets)
    {
        auto bucket_column = timestamp_type->createColumn();
        auto & bucket_data = assert_cast<TimestampColumn &>(*bucket_column).getData();
        bucket_data.reserve(tags_block.rows());

        IColumn::Offsets replicate_offsets;
        replicate_offsets.reserve(tags_block.rows());

        const DateTime64 min_representable_time = timeSeriesMinRepresentableTime(timestamp_type);
        const DateTime64 max_representable_time = timeSeriesMaxRepresentableTime(timestamp_type);

        VectorWithMemoryTracking<DateTime64> buckets_of_series;
        size_t num_rows = 0;
        for (size_t i = 0; i < filter.size(); ++i)
        {
            if (!filter[i])
                continue;

            buckets_of_series.clear();
            for (const auto & array : timestamps_arrays)
            {
                const auto & timestamps = assert_cast<const TimestampColumn &>(array.timestamps).getData();
                const size_t ts_start = (i == 0) ? 0 : array.offsets[i - 1];
                const size_t ts_end = array.offsets[i];
                for (size_t j = ts_start; j != ts_end; ++j)
                {
                    const DateTime64 bucket = getTimeSeriesBucket(
                        toDecimal64(timestamps[j]), tags_bucket_step, end_inclusive_buckets, min_representable_time, max_representable_time);
                    if (buckets_of_series.empty() || (buckets_of_series.back() != bucket))
                        buckets_of_series.push_back(bucket);
                }
            }

            /// The samples of a series are usually sorted, then the buckets of one kind are distinct already.
            if (buckets_of_series.size() > 1)
            {
                ::sort(buckets_of_series.begin(), buckets_of_series.end());
                buckets_of_series.erase(std::unique(buckets_of_series.begin(), buckets_of_series.end()), buckets_of_series.end());
            }

            for (DateTime64 bucket : buckets_of_series)
                bucket_data.push_back(toTimestamp<TimestampColumn>(bucket));
            num_rows += buckets_of_series.size();
            replicate_offsets.push_back(num_rows);
        }
        chassert(replicate_offsets.size() == tags_block.rows());

        Block res;
        for (const auto & column : tags_block)
            res.insert(ColumnWithTypeAndName{column.column->replicate(replicate_offsets), column.type, column.name});
        res.insert(ColumnWithTypeAndName{std::move(bucket_column), timestamp_type, TimeSeriesColumnNames::Bucket});
        return res;
    }
}


Block splitTagsBlockByBuckets(
    const Block & tags_block,
    const PaddedPODArray<UInt8> & filter,
    const TimestampsArrays & timestamps_arrays,
    const DataTypePtr & timestamp_type,
    Decimal64 tags_bucket_step,
    bool end_inclusive_buckets)
{
    /// The timestamps of every kind of samples have the same type.
    const IColumn & timestamps = timestamps_arrays.at(0).timestamps;

    if (typeid_cast<const ColumnDecimal<DateTime64> *>(&timestamps))
        return splitTagsBlockByBucketsForTimestampType<ColumnDecimal<DateTime64>>(
            tags_block, filter, timestamps_arrays, timestamp_type, tags_bucket_step, end_inclusive_buckets);

    if (typeid_cast<const ColumnUInt32 *>(&timestamps))
        return splitTagsBlockByBucketsForTimestampType<ColumnUInt32>(
            tags_block, filter, timestamps_arrays, timestamp_type, tags_bucket_step, end_inclusive_buckets);

    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column {} of timestamps in the column with samples", timestamps.getName());
}

}
