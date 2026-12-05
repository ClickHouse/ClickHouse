#include <Storages/TimeSeries/TimeSeriesSink.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/DateLUTImpl.h>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Core/DecimalFunctions.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/InsertDependenciesBuilder.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/addMissingDefaults.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Executors/PushingAsyncPipelineExecutor.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreePartition.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageCluster.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageFile.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/StorageURL.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <DataTypes/TimeSeries/TimeSeriesDuplicateTimestampRule.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/detectTimeSeriesHistogramResets.h>
#include <Storages/TimeSeries/normalizeTimeSeriesDefinition.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>
#include <Storages/TimeSeries/TimeSeriesIDGenerator.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/validateTimeSeriesHistograms.h>
#include <base/EnumReflection.h>
#include <base/sort.h>

#include <algorithm>
#include <array>
#include <optional>
#include <ranges>
#include <span>
#include <string_view>
#include <unordered_map>
#include <vector>


namespace DB
{

namespace TimeSeriesSetting
{
    extern const TimeSeriesSettingsUInt64 native_histogram_bucket_limit;
    extern const TimeSeriesSettingsASTFunction id_generator;
    extern const TimeSeriesSettingsUInt64 recent_samples_bucket_step_seconds;
    extern const TimeSeriesSettingsUInt64 samples_bucket_step_seconds;
    extern const TimeSeriesSettingsMap tags_to_columns;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TIME_SERIES_TAGS;
    extern const int INCORRECT_DATA;
}


namespace
{
    /// Sorts tags by name, removes exact duplicates and tags with empty values,
    /// and throws if the `__name__` tag is missing or appears with conflicting values.
    void sortTagsAndRemoveDuplicates(std::vector<std::pair<std::string_view, std::string_view>> & tags)
    {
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

    /// Dispatches one row of already-sorted tags into the appropriate output columns.
    /// Every tag goes to `out_tags_names`/`out_tags_values`; tags matching a key in `columns_by_tag_name`
    /// are also copied to the corresponding column.
    void insertSortedTagsToColumns(
        const std::vector<std::pair<std::string_view, std::string_view>> & sorted_tags,
        IColumn & out_tags_names,
        IColumn & out_tags_values,
        IColumn & out_tags_offsets,
        std::unordered_map<std::string_view, IColumn *> & columns_by_tag_name)
    {
        for (const auto & [tag_name, tag_value] : sorted_tags)
        {
            auto it = columns_by_tag_name.find(tag_name);
            if (it != columns_by_tag_name.end())
                it->second->insertData(tag_value.data(), tag_value.size());

            /// The "tags" column gets all the tags, including the metric name and the tags
            /// which are also stored in dedicated columns.
            out_tags_names.insertData(tag_name.data(), tag_name.size());
            out_tags_values.insertData(tag_value.data(), tag_value.size());
        }

        out_tags_offsets.insert(out_tags_names.size());

        /// For named-tag columns that had no matching tag in this row, insert the default value.
        size_t expected_num_rows = out_tags_offsets.size();

        for (IColumn * column : std::views::values(columns_by_tag_name))
        {
            if (column->size() < expected_num_rows)
                column->insertDefault();
        }
    }

    /// Fills tag columns for the "tags" table by iterating over the columns metric_name and tags.
    void fillTagsColumns(
        const PaddedPODArray<UInt8> & filter,
        const IColumn & metric_name_column,
        const ColumnArray::Offsets & tags_offsets,
        const IColumn & tags_keys,
        const IColumn & tags_values,
        IColumn & out_tags_names,
        IColumn & out_tags_values,
        IColumn & out_tags_offsets,
        std::unordered_map<std::string_view, IColumn *> & columns_by_tag_name)
    {
        std::vector<std::pair<std::string_view, std::string_view>> sorted_tags;

        for (size_t i = 0; i < filter.size(); ++i)
        {
            if (!filter[i])
                continue;

            sorted_tags.clear();
            size_t tags_start = (i == 0) ? 0 : tags_offsets[static_cast<ssize_t>(i) - 1];
            size_t tags_end = tags_offsets[i];
            sorted_tags.reserve(tags_end - tags_start + 1);
            for (size_t j = tags_start; j < tags_end; ++j)
                sorted_tags.emplace_back(tags_keys.getDataAt(j), tags_values.getDataAt(j));
            std::string_view metric_name_sv = metric_name_column.getDataAt(i);
            if (!metric_name_sv.empty())
                sorted_tags.emplace_back(TimeSeriesTagNames::MetricName, metric_name_sv);

            sortTagsAndRemoveDuplicates(sorted_tags);

            insertSortedTagsToColumns(
                sorted_tags,
                out_tags_names, out_tags_values, out_tags_offsets,
                columns_by_tag_name);
        }
    }

    /// Returns the minimum and maximum values in a range in a column.
    std::pair<Field, Field> findMinMax(const IColumn & column, size_t start, size_t end)
    {
        chassert(start < end);
        Field min_value;
        column.get(start, min_value);
        Field max_value = min_value;
        for (size_t j = start + 1; j < end; ++j)
        {
            Field value;
            column.get(j, value);
            if (value < min_value)
                min_value = value;
            if (value > max_value)
                max_value = value;
        }
        return {min_value, max_value};
    }

    /// The timestamps of one kind of samples (the float samples or the histogram samples) in the outer columns of the input block:
    /// `offsets[i]` is the end of the range of row `i` in `timestamps`.
    struct TimestampsArray
    {
        const ColumnArray::Offsets & offsets;
        const IColumn & timestamps;
    };

    /// Fills columns id, min_time and max_time for the "time ranges" table: the time range of a series covers every kind of samples.
    /// Time series without samples are skipped: they have no time range.
    void fillTimeRangesColumns(
        const PaddedPODArray<UInt8> & filter,
        const IColumn & id_column,
        std::span<const TimestampsArray> timestamps_arrays,
        IColumn & out_id_column,
        IColumn & out_min_time_column,
        IColumn & out_max_time_column)
    {
        size_t id_index = 0;
        for (size_t i = 0; i < filter.size(); ++i)
        {
            if (!filter[i])
                continue;

            std::optional<std::pair<Field, Field>> min_max;
            for (const auto & array : timestamps_arrays)
            {
                const size_t ts_start = (i == 0) ? 0 : array.offsets[i - 1];
                const size_t ts_end = array.offsets[i];
                if (ts_start == ts_end)
                    continue;

                auto [min_time, max_time] = findMinMax(array.timestamps, ts_start, ts_end);
                if (!min_max)
                {
                    min_max.emplace(std::move(min_time), std::move(max_time));
                    continue;
                }
                if (min_time < min_max->first)
                    min_max->first = std::move(min_time);
                if (max_time > min_max->second)
                    min_max->second = std::move(max_time);
            }

            if (min_max)
            {
                out_id_column.insertFrom(id_column, id_index);
                out_min_time_column.insert(min_max->first);
                out_max_time_column.insert(min_max->second);
            }

            ++id_index;
        }
    }

    /// Builds a block for the time ranges table (the columns `id`, `min_time`, `max_time`) from the series in the input block:
    /// `timestamps_arrays` are the timestamps of each kind of samples present (see TimestampsArray), the range covers them all.
    /// `num_time_series` is the number of the series in the input block, used to reserve the columns.
    Block makeTimeRangesBlock(
        const PaddedPODArray<UInt8> & filter,
        const IColumn & id_column,
        const DataTypePtr & id_type,
        std::span<const TimestampsArray> timestamps_arrays,
        const DataTypePtr & timestamp_type,
        size_t num_time_series)
    {
        auto out_id = id_type->createColumn();
        out_id->reserve(num_time_series);

        auto out_min_time = timestamp_type->createColumn();
        out_min_time->reserve(num_time_series);

        auto out_max_time = timestamp_type->createColumn();
        out_max_time->reserve(num_time_series);

        fillTimeRangesColumns(filter, id_column, timestamps_arrays, *out_id, *out_min_time, *out_max_time);

        Block time_ranges_block;
        time_ranges_block.insert(ColumnWithTypeAndName{std::move(out_id), id_type, TimeSeriesColumnNames::ID});
        time_ranges_block.insert(ColumnWithTypeAndName{std::move(out_min_time), timestamp_type, TimeSeriesColumnNames::MinTime});
        time_ranges_block.insert(ColumnWithTypeAndName{std::move(out_max_time), timestamp_type, TimeSeriesColumnNames::MaxTime});
        return time_ranges_block;
    }

    /// Fills columns min_time and max_time for the "tags" table (tables of earlier versions).
    void fillMinMaxTimeColumns(
        const PaddedPODArray<UInt8> & filter,
        const ColumnArray::Offsets & ts_offsets,
        const IColumn & ts_timestamps,
        IColumn & out_min_time_column,
        IColumn & out_max_time_column)
    {
        for (size_t i = 0; i < filter.size(); ++i)
        {
            if (!filter[i])
                continue;

            size_t ts_start = (i == 0) ? 0 : ts_offsets[static_cast<ssize_t>(i) - 1];
            size_t ts_end = ts_offsets[i];

            if (ts_start == ts_end)
            {
                out_min_time_column.insertDefault();
                out_max_time_column.insertDefault();
                continue;
            }

            auto [min_time, max_time] = findMinMax(ts_timestamps, ts_start, ts_end);
            out_min_time_column.insert(min_time);
            out_max_time_column.insert(max_time);
        }
    }

    /// Throws if a row without a metric name and tags has samples: such samples can't be stored.
    /// `kind` names the kind of samples in the message: "samples" or "histogram samples".
    void checkNoSamplesWithoutTimeSeries(size_t num_samples, std::string_view kind)
    {
        if (num_samples > 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Got {} {} without a metric name or tags", num_samples, kind);
    }

    /// Fills columns id, timestamp, value for the "samples" table of a table storing one sample per row
    /// (tables of earlier versions, see `TimeSeriesSettings::hasBucketedSamples`).
    void fillSamplesColumns(
        const PaddedPODArray<UInt8> & filter,
        const IColumn & id_column,
        const IColumn & ts_timestamps,
        const IColumn & ts_values,
        const ColumnArray::Offsets & ts_offsets,
        IColumn & out_id_column,
        IColumn & out_timestamp_column,
        IColumn & out_value_column)
    {
        size_t id_index = 0;
        for (size_t i = 0; i < filter.size(); ++i)
        {
            size_t ts_start = (i == 0) ? 0 : ts_offsets[static_cast<ssize_t>(i) - 1];
            size_t ts_end = ts_offsets[i];
            size_t num_samples = ts_end - ts_start;

            if (!filter[i])
            {
                checkNoSamplesWithoutTimeSeries(num_samples, "samples");
                continue;
            }

            if (num_samples > 0)
            {
                out_id_column.insertManyFrom(id_column, id_index, num_samples);
                out_timestamp_column.insertRangeFrom(ts_timestamps, ts_start, num_samples);
                out_value_column.insertRangeFrom(ts_values, ts_start, num_samples);
            }

            ++id_index;
        }
    }

    /// Sorts the samples of each time series by timestamp and removes the samples with duplicate timestamps: of a run of equal
    /// timestamps the sample preferred by `new_sample_wins(kept_index, new_index)` is kept (see TimeSeriesDuplicateTimestampRule).
    /// The function works for the float samples and for the histogram samples (`kind` names them in the error messages).
    /// The result is stored as indexes of the samples in the nested columns of the outer columns:
    /// `sorted_indices` contains the indexes, and `sorted_offsets[i]` is the end of the range of row `i` in `sorted_indices`.
    template <typename TimestampColumn, typename NewSampleWins>
    void sortSamples(
        const PaddedPODArray<UInt8> & filter,
        const ColumnArray::Offsets & ts_offsets,
        const TimestampColumn & ts_timestamps,
        const NewSampleWins & new_sample_wins,
        std::string_view kind,
        PaddedPODArray<size_t> & sorted_indices,
        PaddedPODArray<size_t> & sorted_offsets)
    {
        const auto & timestamps = ts_timestamps.getData();

        sorted_indices.clear();
        sorted_indices.reserve(timestamps.size());
        sorted_offsets.clear();
        sorted_offsets.reserve(filter.size());

        for (size_t i = 0; i < filter.size(); ++i)
        {
            size_t ts_start = (i == 0) ? 0 : ts_offsets[i - 1];
            size_t ts_end = ts_offsets[i];
            size_t num_samples = ts_end - ts_start;

            if (!filter[i])
            {
                checkNoSamplesWithoutTimeSeries(num_samples, kind);
                sorted_offsets.push_back(sorted_indices.size());
                continue;
            }

            size_t row_begin = sorted_indices.size();
            for (size_t j = ts_start; j < ts_end; ++j)
                sorted_indices.push_back(j);

            auto less_by_timestamp = [&](size_t lhs, size_t rhs) { return timestamps[lhs] < timestamps[rhs]; };
            size_t * row_data = sorted_indices.data() + row_begin;

            /// Samples usually arrive in timestamp order.
            if (!std::is_sorted(row_data, row_data + num_samples, less_by_timestamp))
                ::sort(row_data, row_data + num_samples, less_by_timestamp);

            /// Collapse each run of equal timestamps into one sample.
            size_t last_unique = 0;
            for (size_t k = 1; k < num_samples; ++k)
            {
                if (timestamps[row_data[k]] == timestamps[row_data[last_unique]])
                {
                    if (new_sample_wins(row_data[last_unique], row_data[k]))
                        row_data[last_unique] = row_data[k];
                }
                else
                {
                    row_data[++last_unique] = row_data[k];
                }
            }
            if (num_samples > 0)
                sorted_indices.resize(row_begin + last_unique + 1);

            sorted_offsets.push_back(sorted_indices.size());
        }
    }

    /// The rules for the samples with the same timestamp, as `new_sample_wins` of sortSamples: those of TimeSeriesDuplicateTimestampRule,
    /// shared with the aggregate functions merging the rows of the samples tables.
    auto makeFloatSampleWins(const IColumn & ts_values)
    {
        const auto * const float32_values = typeid_cast<const ColumnFloat32 *>(&ts_values);
        return [&ts_values, float32_values](size_t kept_index, size_t new_index)
        {
            /// Float32 values are compared as Float32, because widening them would quiet a signaling NaN.
            if (float32_values)
            {
                const auto & values = float32_values->getData();
                return TimeSeriesDuplicateTimestampRule::compareFloats(values[new_index], values[kept_index]) > 0;
            }
            return TimeSeriesDuplicateTimestampRule::compareFloats(ts_values.getFloat64(new_index), ts_values.getFloat64(kept_index)) > 0;
        };
    }

    auto makeHistogramSampleWins(const TimeSeriesHistogramsColumnsView & view)
    {
        return [&view](size_t kept_index, size_t new_index)
        {
            return TimeSeriesDuplicateTimestampRule::compareHistogramSamples(view, new_index, kept_index) > 0;
        };
    }

    /// Returns the start of the bucket containing a timestamp: the timestamp rounded down to a multiple of the bucket step.
    /// The timestamp, the step and the result have the scale of the timestamp type.
    Decimal64 getBucket(Decimal64 timestamp, Decimal64 bucket_step)
    {
        /// The rounding is towards negative infinity, which matters for timestamps before 1970 (negative values):
        /// the start of a bucket must not be greater than any timestamp in it.
        return Decimal64(DateLUTImpl::roundDownToMultiple(timestamp.value, bucket_step.value));
    }

    /// The timestamps of the histogram samples with the type of the timestamps of the float samples: the outer columns share it
    /// (checked once in TimeSeriesSink::initTagsAndSamplesPipelines, so the cast here is the typed accessor).
    template <typename TimestampColumn>
    const TimestampColumn & getHistogramTimestamps(const TimeSeriesHistogramsColumnsView & histograms)
    {
        const auto * timestamps = typeid_cast<const TimestampColumn *>(&histograms.timestamps);
        if (!timestamps)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column {} of timestamps in the column `{}`",
                histograms.timestamps.getName(), TimeSeriesColumnNames::Histograms);
        return *timestamps;
    }

    /// The outer column `histograms` of the input block: an array of the histogram samples of each row.
    const ColumnArray & getHistogramsArray(const ColumnWithTypeAndName & histograms)
    {
        const auto * array = typeid_cast<const ColumnArray *>(histograms.column.get());
        if (!array)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Expected ColumnArray for the column `{}`, got {}", histograms.name, histograms.column->getName());
        return *array;
    }

    /// Converts a timestamp to `Decimal64` with the scale of the timestamp type.
    Decimal64 toDecimal64(DateTime64 timestamp)
    {
        return timestamp;
    }

    Decimal64 toDecimal64(UInt32 timestamp)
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

    /// The type of the `samples` column of a samples block: `Array(Tuple(timestamp <timestamp_type>, value <value_type>))`.
    DataTypePtr makeSamplesType(const DataTypePtr & timestamp_type, const DataTypePtr & value_type)
    {
        return std::make_shared<DataTypeArray>(std::make_shared<DataTypeTuple>(
            DataTypes{timestamp_type, value_type}, Strings{TimeSeriesColumnNames::Timestamp, TimeSeriesColumnNames::Value}));
    }

    /// One kind of samples of the input block, the float samples or the histogram samples, sorted and deduplicated per series (see
    /// sortSamples): the typed timestamps, the nested columns of the outer arrays in the order of the elements of the stored tuple
    /// (the timestamps first), the sorted indices, and the name and the type of the array column of the samples block they make
    /// (`samples` or `histograms`). A kind without columns is absent from the INSERT: a table storing histograms gets an empty
    /// `histograms` array in every row then.
    template <typename TimestampColumn>
    class SortedSamples
    {
    public:
        SortedSamples(const TimestampColumn * timestamps_, std::vector<const IColumn *> columns_, String column_name_, DataTypePtr array_type_)
            : timestamps(timestamps_), columns(std::move(columns_)), column_name(std::move(column_name_)), array_type(std::move(array_type_))
        {
        }

        template <typename NewSampleWins>
        void sort(const PaddedPODArray<UInt8> & filter, const ColumnArray::Offsets & offsets, const NewSampleWins & new_sample_wins, std::string_view kind)
        {
            sortSamples(filter, offsets, *timestamps, new_sample_wins, kind, sorted_indices, sorted_offsets);
        }

        [[nodiscard]] bool isAbsent() const { return columns.empty(); }

        const TimestampColumn * const timestamps;
        const std::vector<const IColumn *> columns;
        const String column_name;
        const DataTypePtr array_type;
        PaddedPODArray<size_t> sorted_indices;
        PaddedPODArray<size_t> sorted_offsets;
    };

    /// Writes the samples of one kind (see SortedSamples) into its array column of a samples block, a row per series and bucket of
    /// `bucket_step`: makeSamplesBlock feeds it row by row, a writer per samples table (the tables have their own bucket steps).
    template <typename TimestampColumn>
    class SamplesArrayWriter
    {
    public:
        SamplesArrayWriter(const SortedSamples<TimestampColumn> & source_, Decimal64 bucket_step_)
            : source(source_), bucket_step(bucket_step_)
        {
            /// The output columns are empty clones of the input ones: the rows are copied as they are with insertRangeFrom.
            for (const IColumn * column : source.columns)
            {
                destinations.push_back(column->cloneEmpty());
                destinations.back()->reserve(source.sorted_indices.size());
            }
        }

        /// Starts the sorted samples of row `row` of the input block.
        void startRow(size_t row)
        {
            if (source.isAbsent())
                return;
            cursor = (row == 0) ? 0 : source.sorted_offsets[row - 1];
            row_end = source.sorted_offsets[row];
        }

        /// Whether the row has samples left; they are sorted, so their buckets go in increasing order.
        [[nodiscard]] bool hasMore() const { return cursor < row_end; }
        [[nodiscard]] Decimal64 nextBucket() const { return bucketAt(cursor); }

        /// Appends the array of the row being emitted: the samples of `bucket`, none if the next sample is in a later bucket.
        /// Returns the time range of the appended samples, unset for none.
        std::optional<std::pair<Decimal64, Decimal64>> emitBucket(Decimal64 bucket)
        {
            const size_t begin = cursor;
            while (hasMore() && (bucketAt(cursor) == bucket))
                ++cursor;

            /// A row has an array of every kind, empty for a kind without samples in the bucket: an offset is pushed either way.
            if (begin == cursor)
            {
                offsets->getData().push_back(num_appended);
                return std::nullopt;
            }

            appendSamples(begin, cursor);
            offsets->getData().push_back(num_appended);
            return std::pair{timestampAt(begin), timestampAt(cursor - 1)};
        }

        /// The array column with the rows emitted so far. An absent kind gets its empty nested column from the type.
        ColumnWithTypeAndName finish()
        {
            MutableColumnPtr nested;
            if (destinations.empty())
                nested = assert_cast<const DataTypeArray &>(*source.array_type).getNestedType()->createColumn();
            else
                nested = ColumnTuple::create(std::move(destinations));
            return {ColumnArray::create(std::move(nested), std::move(offsets)), source.array_type, source.column_name};
        }

    private:
        [[nodiscard]] Decimal64 timestampAt(size_t position) const { return toDecimal64(source.timestamps->getData()[source.sorted_indices[position]]); }
        [[nodiscard]] Decimal64 bucketAt(size_t position) const { return getBucket(timestampAt(position), bucket_step); }

        /// Copies the samples `sorted_indices[begin, end)` of every column of the kind to the output columns.
        void appendSamples(size_t begin, size_t end)
        {
            const size_t * const indices = source.sorted_indices.data();

            /// The indices are increasing, so the samples are copied by ranges:
            /// usually the input is already sorted and a bucket is one range.
            size_t range_start = begin;
            while (range_start < end)
            {
                size_t range_end = range_start + 1;
                while ((range_end < end) && (indices[range_end] == indices[range_end - 1] + 1))
                    ++range_end;
                const size_t first_index = indices[range_start];
                for (size_t c = 0; c != destinations.size(); ++c)
                    destinations[c]->insertRangeFrom(*source.columns[c], first_index, range_end - range_start);
                range_start = range_end;
            }
            num_appended += end - begin;
        }

        const SortedSamples<TimestampColumn> & source;
        const Decimal64 bucket_step;
        MutableColumns destinations;
        ColumnArray::ColumnOffsets::MutablePtr offsets = ColumnArray::ColumnOffsets::create();

        /// The samples appended so far: the next offset.
        size_t num_appended = 0;

        /// The sorted samples of the current row left to emit: `sorted_indices[cursor, row_end)`.
        size_t cursor = 0;
        size_t row_end = 0;
    };

    /// Builds a block for a samples table from the sorted samples of each kind of the series in the input block (see SortedSamples).
    /// A row holds the samples of one series within one bucket of `bucket_step` (with the scale of the timestamp type): the array of
    /// each kind (all but one may be empty), `bucket`, and `min_time`/`max_time` over the samples of every kind.
    template <typename TimestampColumn>
    Block makeSamplesBlock(
        const PaddedPODArray<UInt8> & filter,
        const IColumn & id_column,
        const DataTypePtr & id_type,
        const TimestampColumn & ts_timestamps,
        const DataTypePtr & timestamp_type,
        std::span<const SortedSamples<TimestampColumn>> kinds,
        Decimal64 bucket_step)
    {
        auto out_id = id_type->createColumn();

        /// `cloneEmpty` keeps the scale of `DateTime64`.
        auto out_bucket = ts_timestamps.cloneEmpty();
        auto out_min_time = ts_timestamps.cloneEmpty();
        auto out_max_time = ts_timestamps.cloneEmpty();
        auto & bucket_data = assert_cast<TimestampColumn &>(*out_bucket).getData();
        auto & min_time_data = assert_cast<TimestampColumn &>(*out_min_time).getData();
        auto & max_time_data = assert_cast<TimestampColumn &>(*out_max_time).getData();

        std::vector<SamplesArrayWriter<TimestampColumn>> writers;
        writers.reserve(kinds.size());
        for (const auto & kind : kinds)
            writers.emplace_back(kind, bucket_step);

        /// The filtered-in rows and the rows of `id_column` correspond one-to-one.
        size_t id_index = 0;
        for (size_t i = 0; i < filter.size(); ++i)
        {
            if (!filter[i])
                continue;

            for (auto & writer : writers)
                writer.startRow(i);

            /// The samples of each kind are sorted, so the buckets go in increasing order:
            /// the next row gets the earliest bucket which has samples of any kind left.
            for (;;)
            {
                std::optional<Decimal64> bucket;
                for (const auto & writer : writers)
                {
                    if (writer.hasMore() && (!bucket || (writer.nextBucket() < *bucket)))
                        bucket = writer.nextBucket();
                }
                if (!bucket)
                    break;

                out_id->insertFrom(id_column, id_index);
                bucket_data.push_back(toTimestamp<TimestampColumn>(*bucket));

                /// The time range of the row covers its samples of every kind.
                std::optional<std::pair<Decimal64, Decimal64>> time_range;
                for (auto & writer : writers)
                {
                    const auto range = writer.emitBucket(*bucket);
                    if (!range)
                        continue;
                    if (!time_range)
                        time_range = range;
                    else
                        time_range = std::pair{std::min(time_range->first, range->first), std::max(time_range->second, range->second)};
                }

                /// `time_range` must have value, since at least one writer promised to emit a bucket.
                chassert(time_range.has_value());
                min_time_data.push_back(toTimestamp<TimestampColumn>(time_range->first));
                max_time_data.push_back(toTimestamp<TimestampColumn>(time_range->second));
            }

            ++id_index;
        }

        Block samples_block;
        samples_block.insert(ColumnWithTypeAndName{std::move(out_id), id_type, TimeSeriesColumnNames::ID});
        for (auto & writer : writers)
            samples_block.insert(writer.finish());
        samples_block.insert(ColumnWithTypeAndName{std::move(out_bucket), timestamp_type, TimeSeriesColumnNames::Bucket});
        samples_block.insert(ColumnWithTypeAndName{std::move(out_min_time), timestamp_type, TimeSeriesColumnNames::MinTime});
        samples_block.insert(ColumnWithTypeAndName{std::move(out_max_time), timestamp_type, TimeSeriesColumnNames::MaxTime});
        return samples_block;
    }

    /// Builds a block for a samples table of an earlier version storing one sample per row (the columns `id`, `timestamp`, `value`).
    /// `total_samples` is the number of the samples in the input block, used to reserve the columns.
    Block makeSamplesBlockWithOneSamplePerRow(
        const PaddedPODArray<UInt8> & filter,
        const IColumn & id_column,
        const DataTypePtr & id_type,
        const IColumn & ts_timestamps,
        const DataTypePtr & timestamp_type,
        const IColumn & ts_values,
        const DataTypePtr & value_type,
        const ColumnArray::Offsets & ts_offsets,
        size_t total_samples)
    {
        auto out_id = id_type->createColumn();
        out_id->reserve(total_samples);

        auto out_timestamps = timestamp_type->createColumn();
        out_timestamps->reserve(total_samples);

        auto out_values = value_type->createColumn();
        out_values->reserve(total_samples);

        fillSamplesColumns(filter, id_column, ts_timestamps, ts_values, ts_offsets, *out_id, *out_timestamps, *out_values);

        Block samples_block;
        samples_block.insert(ColumnWithTypeAndName{std::move(out_id), id_type, TimeSeriesColumnNames::ID});
        samples_block.insert(ColumnWithTypeAndName{std::move(out_timestamps), timestamp_type, TimeSeriesColumnNames::Timestamp});
        samples_block.insert(ColumnWithTypeAndName{std::move(out_values), value_type, TimeSeriesColumnNames::Value});
        return samples_block;
    }

    /// The blocks to insert into the samples table and into the recent samples table (if there is one).
    struct SamplesBlocks
    {
        Block samples_block;
        std::optional<Block> recent_samples_block;
    };

    /// Builds the blocks for the samples tables from the series in the input block: the samples of each kind (the float samples, and
    /// the histogram samples if `histograms` is set) are sorted once (see SortedSamples), then split into the buckets of each table
    /// (see makeSamplesBlock). `recent_samples_bucket_step` is unset if there is no recent samples table.
    template <typename TimestampColumn>
    SamplesBlocks makeSamplesBlocksForTimestampType(
        const PaddedPODArray<UInt8> & filter,
        const IColumn & id_column,
        const DataTypePtr & id_type,
        const TimestampColumn & ts_timestamps,
        const DataTypePtr & timestamp_type,
        const IColumn & ts_values,
        const DataTypePtr & value_type,
        const ColumnArray::Offsets & ts_offsets,
        const TimeSeriesHistogramsColumnsView * histograms,
        const DataTypePtr & histograms_array_type,
        Decimal64 samples_bucket_step,
        std::optional<Decimal64> recent_samples_bucket_step)
    {
        /// The two kinds of samples: the float samples, and the `histograms` array of every row of a table storing histogram samples
        /// (the histogram samples of the INSERT if it has them, otherwise empty arrays: an absent kind). A table without the column
        /// (`histograms_array_type` is null) uses the first kind only.
        std::vector<const IColumn *> histogram_columns;
        if (histograms)
        {
            const auto stored_columns = histograms->getColumnsInStoredOrder();
            histogram_columns.assign(stored_columns.begin(), stored_columns.end());
        }
        std::array<SortedSamples<TimestampColumn>, 2> kinds{
            SortedSamples<TimestampColumn>{
                &ts_timestamps, {&ts_timestamps, &ts_values}, TimeSeriesColumnNames::Samples, makeSamplesType(timestamp_type, value_type)},
            SortedSamples<TimestampColumn>{
                histograms ? &getHistogramTimestamps<TimestampColumn>(*histograms) : nullptr,
                std::move(histogram_columns),
                TimeSeriesColumnNames::Histograms,
                histograms_array_type}};
        kinds[0].sort(filter, ts_offsets, makeFloatSampleWins(ts_values), "samples");
        if (histograms)
            kinds[1].sort(filter, *histograms->outer_offsets, makeHistogramSampleWins(*histograms), "histogram samples");
        const std::span<const SortedSamples<TimestampColumn>> used_kinds = std::span(kinds.data(), histograms_array_type ? 2 : 1);

        ColumnPtr series_histogram_hints;
        const auto make_block = [&](Decimal64 bucket_step)
        {
            auto block = makeSamplesBlock(filter, id_column, id_type, ts_timestamps, timestamp_type, used_kinds, bucket_step);
            if (histograms)
            {
                /// The writer creates fresh columns, so mutation does not copy their data. Both tables have the same flattened
                /// sample order: detect resets within the series once and share the hints between their blocks.
                auto & column = block.getByName(TimeSeriesColumnNames::Histograms).column;
                auto mutable_column = IColumn::mutate(std::move(column));
                auto & array = assert_cast<ColumnArray &>(*mutable_column);
                auto & tuple = assert_cast<ColumnTuple &>(array.getData());
                auto & hints = tuple.getColumnPtr(TimeSeriesHistogramsColumns::getTuplePosition(TimeSeriesHistogramsColumn::CounterResetHint));
                if (series_histogram_hints)
                    hints = series_histogram_hints;
                else
                {
                    detectTimeSeriesHistogramResets(tuple, kinds[1].sorted_offsets);
                    series_histogram_hints = hints;
                }
                /// The rows of a series start at other samples in the two tables, whose bucket steps differ: the first sample of each
                /// row gets its hint in a copy of the shared hints.
                hints = IColumn::mutate(std::move(hints));
                setFirstTimeSeriesHistogramHints(tuple, array.getOffsets());
                column = std::move(mutable_column);
            }
            return block;
        };

        SamplesBlocks res;
        res.samples_block = make_block(samples_bucket_step);

        if (recent_samples_bucket_step)
        {
            /// The same block is reused if the buckets of the two tables have the same step
            /// (a Block copy is cheap: it only copies column pointers).
            if (*recent_samples_bucket_step == samples_bucket_step)
                res.recent_samples_block = res.samples_block;
            else
                res.recent_samples_block = make_block(*recent_samples_bucket_step);
        }

        return res;
    }

    /// Builds the blocks for the samples tables from the series in the input block.
    /// For a table with buckets of samples the samples of a series are sorted, deduplicated and split into time buckets,
    /// each bucket makes a row with the columns `id`, `samples`, `bucket`, `min_time`, `max_time` (see makeSamplesBlocksForTimestampType).
    /// For a table of an earlier version every sample makes a row with the columns `id`, `timestamp`, `value`,
    /// then `samples_bucket_step` is zero (see makeSamplesBlockWithOneSamplePerRow).
    /// `histograms` are the histogram samples of the input block (the outer column `histograms`) when the INSERT has them, and
    /// `histograms_array_type` is the type of the `histograms` column of a table storing histogram samples (see makeSamplesBlock);
    /// both are null for a table without that column. `recent_samples_bucket_step` is unset if there is no recent samples table.
    SamplesBlocks makeSamplesBlocks(
        const PaddedPODArray<UInt8> & filter,
        const IColumn & id_column,
        const DataTypePtr & id_type,
        const IColumn & ts_timestamps,
        const DataTypePtr & timestamp_type,
        const IColumn & ts_values,
        const DataTypePtr & value_type,
        const ColumnArray::Offsets & ts_offsets,
        size_t total_samples,
        const TimeSeriesHistogramsColumnsView * histograms,
        const DataTypePtr & histograms_array_type,
        Decimal64 samples_bucket_step,
        std::optional<Decimal64> recent_samples_bucket_step)
    {
        if (!samples_bucket_step.value)
        {
            /// Tables storing one sample per row are older than the ones storing histogram samples.
            chassert(!histograms && !histograms_array_type);

            /// The recent samples table stores the same rows (a Block copy is cheap: it only copies column pointers).
            SamplesBlocks res;
            res.samples_block = makeSamplesBlockWithOneSamplePerRow(
                filter, id_column, id_type, ts_timestamps, timestamp_type, ts_values, value_type, ts_offsets, total_samples);
            if (recent_samples_bucket_step)
                res.recent_samples_block = res.samples_block;
            return res;
        }

        if (const auto * decimal_timestamps = typeid_cast<const ColumnDecimal<DateTime64> *>(&ts_timestamps))
            return makeSamplesBlocksForTimestampType(
                filter, id_column, id_type, *decimal_timestamps, timestamp_type, ts_values, value_type, ts_offsets,
                histograms, histograms_array_type, samples_bucket_step, recent_samples_bucket_step);

        if (const auto * uint32_timestamps = typeid_cast<const ColumnUInt32 *>(&ts_timestamps))
            return makeSamplesBlocksForTimestampType(
                filter, id_column, id_type, *uint32_timestamps, timestamp_type, ts_values, value_type, ts_offsets,
                histograms, histograms_array_type, samples_bucket_step, recent_samples_bucket_step);

        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column {} of timestamps in the column with samples", ts_timestamps.getName());
    }

    /// Returns the total number of samples in the outer column with samples across all rows.
    size_t getTotalSamples(const ColumnArray::Offsets & ts_offsets)
    {
        return ts_offsets.empty() ? 0 : ts_offsets.back();
    }

    /// Fills `filter` with 1 for rows that have either a non-empty metric name or at least one tag.
    /// Returns the number of such rows.
    /// The function returns 0 and leaves `filter` empty if there are no such rows.
    size_t findRowsWithMetricNameOrTags(
        const IColumn & metric_name_column,
        const ColumnArray::Offsets & tags_offsets,
        PaddedPODArray<UInt8> & filter)
    {
        filter.clear();
        size_t count = 0;

        size_t num_rows = metric_name_column.size();
        chassert(tags_offsets.size() == num_rows);
        if (!num_rows)
            return 0;

        auto set_filter = [&](size_t i)
        {
            if (filter.empty())
                filter.resize_fill(num_rows);
            if (!filter[i])
            {
                filter[i] = 1;
                ++count;
            }
        };

        for (size_t i = 0; i != num_rows; ++i)
            if (!metric_name_column.getDataAt(i).empty())
                set_filter(i);

        if (tags_offsets.back() != 0)
        {
            for (size_t i = 0; i != num_rows; ++i)
            {
                size_t start = (i == 0) ? 0 : tags_offsets[static_cast<ssize_t>(i) - 1];
                if (tags_offsets[i] > start)
                    set_filter(i);
            }
        }

        return count;
    }

    /// Marks the rows with a non-empty `metric_family` in `filter` and returns the number of such rows.
    /// The other rows must have empty `type`, `unit` and `help` too.
    /// The function returns 0 and leaves `filter` empty if there are no such rows.
    size_t findRowsWithMetricFamily(
        const IColumn & metric_family_column,
        const IColumn & type_column,
        const IColumn & unit_column,
        const IColumn & help_column,
        IColumn::Filter & filter)
    {
        filter.clear();
        size_t count = 0;
        size_t num_rows = metric_family_column.size();

        for (size_t i = 0; i != num_rows; ++i)
        {
            if (!metric_family_column.getDataAt(i).empty())
            {
                if (filter.empty())
                    filter.resize_fill(num_rows);
                filter[i] = true;
                ++count;
                continue;
            }

            if (!type_column.getDataAt(i).empty())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Got non-empty type without a metric family");
            if (!unit_column.getDataAt(i).empty())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Got non-empty unit without a metric family");
            if (!help_column.getDataAt(i).empty())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Got non-empty help without a metric family");
        }

        return count;
    }

    /// Makes a block for the metric families table from the outer columns `metric_family`, `type`, `unit`, `help`.
    /// The columns can be null: the same layout is used for the header of the pipeline.
    /// The column with the metric family is named by the version (see TimeSeriesColumnNames::getInnerMetricFamily).
    Block makeMetricFamiliesBlock(
        const ColumnPtr & metric_family_column,
        const DataTypePtr & metric_family_data_type,
        const ColumnPtr & type_column,
        const DataTypePtr & type_data_type,
        const ColumnPtr & unit_column,
        const DataTypePtr & unit_data_type,
        const ColumnPtr & help_column,
        const DataTypePtr & help_data_type,
        UInt64 time_series_version)
    {
        Block metric_families_block;
        metric_families_block.insert(ColumnWithTypeAndName{metric_family_column, metric_family_data_type, TimeSeriesColumnNames::getInnerMetricFamily(time_series_version)});
        metric_families_block.insert(ColumnWithTypeAndName{type_column, type_data_type, TimeSeriesColumnNames::Type});
        metric_families_block.insert(ColumnWithTypeAndName{unit_column, unit_data_type, TimeSeriesColumnNames::Unit});
        metric_families_block.insert(ColumnWithTypeAndName{help_column, help_data_type, TimeSeriesColumnNames::Help});
        return metric_families_block;
    }

    /// True when every row belongs to one partition of a MergeTree target.
    /// One part does not commit an earlier part during consume.
    bool blockIsOneMergeTreePartition(const StoragePtr & storage, const Block & block, ContextPtr context)
    {
        auto merge_tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
        if (!merge_tree)
            return false;

        auto metadata = merge_tree->getInMemoryMetadataPtr(context, false);
        if (!metadata->hasPartitionKey())
            return true;

        const auto adjusted_partition_key = MergeTreePartition::adjustPartitionKey(metadata, context);
        for (const auto & required_column : adjusted_partition_key.expression->getRequiredColumns())
        {
            if (!block.has(required_column))
                return false;
        }

        Block block_copy = block;
        const auto partition_columns = MergeTreePartition::executePartitionByExpression(metadata, block_copy, context);
        for (const auto & element : partition_columns)
        {
            const auto column = block_copy.getColumnOrSubcolumnByName(element.name).column;
            if (!column->hasEqualValues())
                return false;
        }
        return true;
    }

}


void TimeSeriesSink::TargetPipeline::push(Block block) const
{
    converting_actions->execute(block);
    if (async_executor)
        async_executor->push(std::move(block));
    else
        executor->push(std::move(block));
}

void TimeSeriesSink::TargetPipeline::finish() const
{
    if (async_executor)
        async_executor->finish();
    else
        executor->finish();
}

TimeSeriesSink::TargetPipeline::~TargetPipeline()
{
    /// On cancellation without an exception (e.g. `KILL QUERY`) neither
    /// `onFinish` nor `onException` runs, leaving the executor started but unfinished.
    /// Cancel it so `~PushingPipelineExecutor`'s finished-or-unwinding invariant holds.
    if (async_executor || executor)
    {
        try
        {
            if (async_executor)
                async_executor->cancel();
            else
                executor->cancel();
        }
        catch (...)
        {
            tryLogCurrentException("TimeSeriesSink");
        }
    }
}


namespace
{

String contentHashForDedupToken(const Block & block)
{
    SipHash hash;
    const size_t rows = block.rows();
    for (const auto & column : block.getColumns())
    {
        auto dense = column->convertToFullIfWrapped();
        dense->updateHashWithValueRange(0, rows, hash);
    }
    const auto value = hash.get128();
    return fmt::format("{}_{}", value.items[0], value.items[1]);
}

bool storageNeedsSingleInsertStream(const StoragePtr & storage, const ContextPtr & context, size_t depth = 0)
{
    if (!storage || depth > max_storage_proxy_depth)
        return true;
    for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(storage->getStorageID()))
    {
        auto view_storage = DatabaseCatalog::instance().tryGetTable(view_id, context);
        if (!view_storage || storageNeedsSingleInsertStream(view_storage, context, depth + 1))
            return true;
    }
    if (const auto * alias = castStorage<StorageAlias>(storage, DeferredTable::Load).get())
        return storageNeedsSingleInsertStream(alias->tryGetTargetTable(), context, depth + 1);
    if (const auto * view = castStorage<StorageMaterializedView>(storage, DeferredTable::Load).get())
    {
        auto target = view->tryGetTargetTable();
        if (!target)
            return !context->getSettingsRef().get("ignore_materialized_views_with_dropped_target_table").safeGet<bool>();
        return storageNeedsSingleInsertStream(target, context, depth + 1);
    }
    return castStorage<StorageFile>(storage, DeferredTable::Load) != nullptr
        || castStorage<IStorageURLBase>(storage, DeferredTable::Load) != nullptr
        || castStorage<StorageObjectStorage>(storage, DeferredTable::Load) != nullptr
        || castStorage<StorageObjectStorageCluster>(storage, DeferredTable::Load) != nullptr;
}

}


bool TimeSeriesSink::blockFitsInsertLimits(const Block & block) const
{
    const auto & settings = getContext()->getSettingsRef();
    const auto max_rows = settings.get("max_insert_block_size").safeGet<UInt64>();
    const auto max_bytes = settings.get("max_insert_block_size_bytes").safeGet<UInt64>();
    return block.rows() <= max_rows && (max_bytes == 0 || block.bytes() <= max_bytes);
}

bool TimeSeriesSink::targetCanDelayCommit(ViewTarget::Kind kind, const Block & block) const
{
    if (!blockFitsInsertLimits(block))
        return false;
    auto storage = time_series_storage.getTargetTable(kind, getContext());
    return blockIsOneMergeTreePartition(storage, block, getContext())
        && DatabaseCatalog::instance().getDependentViews(storage->getStorageID()).empty();
}

std::unique_ptr<TimeSeriesSink::TargetPipeline> TimeSeriesSink::createTargetPipeline(
    ViewTarget::Kind kind, const Block & header, bool use_async_executor, bool delay_commit, const Block * block)
{
    auto pipeline = std::make_unique<TargetPipeline>();

    const auto & target_table_id = time_series_storage.getTargetTableID(kind, getContext());

    auto insert_query = make_intrusive<ASTInsertQuery>();
    insert_query->table_id = target_table_id;

    auto columns_ast = make_intrusive<ASTExpressionList>();
    for (const auto & name : header.getNames())
        columns_ast->children.emplace_back(make_intrusive<ASTIdentifier>(name));
    insert_query->columns = columns_ast;

    pipeline->context = Context::createCopy(insert_context);
    pipeline->context->setCurrentQueryId(
        fmt::format("{}:{}:{}", getContext()->getCurrentQueryId(), kind, ++target_pipeline_sequence));

    const auto user_token = getContext()->getSettingsRef().get("insert_deduplication_token").safeGet<String>();
    if (block && !user_token.empty())
    {
        pipeline->context->setSetting("insert_deduplication_token", Field(fmt::format("{}_{}", user_token, input_block_index)));
    }
    else if (block && input_block_index > 1)
    {
        auto target_storage = time_series_storage.getTargetTable(kind, getContext());
        if (InsertDependenciesBuilder::storageDeduplicatesBlocksOnInsert(target_storage)
            || !DatabaseCatalog::instance().getDependentViews(target_table_id).empty()
            || InsertDependenciesBuilder::forwardedInsertReachesDependentView(target_storage))
        {
            pipeline->context->setSetting(
                "insert_deduplication_token",
                Field(fmt::format("{}_{}", contentHashForDedupToken(*block), input_block_index)));
        }
    }

    if (block)
    {
        /// The outer insert already applied the minimum block size, so the inner squash only enforces the strict maximum.
        pipeline->context->setSetting("min_insert_block_size_rows", Field(UInt64(0)));
        pipeline->context->setSetting("min_insert_block_size_bytes", Field(UInt64(0)));
    }

    if (delay_commit)
    {
        /// A pushed block stays uncommitted until finish, including when the outer insert commits each block early.
        pipeline->context->setSetting("input_format_max_block_wait_ms", Field(UInt64(0)));
        pipeline->context->setSetting("wait_for_part_commit_in_dependent_materialized_views", false);
    }

    InterpreterInsertQuery interpreter(
        insert_query,
        pipeline->context,
        /* allow_materialized= */ true,
        /* no_squash= */ false,
        /* no_destination= */ false,
        async_insert);

    pipeline->io = interpreter.execute();

    const Block * target_header = nullptr;
    if (use_async_executor && pipeline->io.pipeline.getNumThreads() > 1)
    {
        /// The outer insert already reports the read progress of these rows.
        pipeline->async_executor = std::make_unique<PushingAsyncPipelineExecutor>(pipeline->io.pipeline, /* report_read_progress= */ false);
        pipeline->async_executor->start();
        target_header = &pipeline->async_executor->getHeader();
    }
    else
    {
        pipeline->executor = std::make_unique<PushingPipelineExecutor>(pipeline->io.pipeline);
        pipeline->executor->start();
        target_header = &pipeline->executor->getHeader();
    }

    /// Precompute converting actions from our source block types to the pipeline's expected types.
    auto converting_dag = ActionsDAG::makeConvertingActions(
        header.getColumnsWithTypeAndName(),
        target_header->getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        pipeline->context);
    pipeline->converting_actions = std::make_shared<ExpressionActions>(
        std::move(converting_dag), ExpressionActionsSettings(pipeline->context));

    return pipeline;
}


TimeSeriesSink::TimeSeriesSink(
    StorageTimeSeries & time_series_storage_,
    const Block & header_,
    const Names & insert_columns_,
    ContextPtr context_,
    bool async_insert_)
    : SinkToStorage(std::make_shared<const Block>(header_))
    , WithContext(context_)
    , time_series_storage(time_series_storage_)
    , time_series_settings(time_series_storage_.getStorageSettings())
    , log(getLogger("TimeSeriesSink"))
    , async_insert(async_insert_)
{
    /// Determine which target tables need pipelines based on the columns mentioned in the INSERT query.
    /// If insert_columns is empty (e.g. INSERT INTO mytable VALUES ...), all columns are being inserted.
    auto is_insert_column = [&](const String & name)
    {
        return (insert_columns_.empty() || std::find(insert_columns_.begin(), insert_columns_.end(), name) != insert_columns_.end());
    };

    /// The `histograms` column exists in tables storing histogram samples only (see TimeSeriesSettings::hasHistogramsInSamples).
    has_histograms_column = time_series_settings->hasHistogramsInSamples();
    insert_histograms = has_histograms_column && is_insert_column(TimeSeriesColumnNames::Histograms);

    insert_tags_and_samples = is_insert_column(TimeSeriesColumnNames::MetricName)
        || is_insert_column(TimeSeriesColumnNames::Tags)
        || is_insert_column(TimeSeriesColumnNames::getOuterSamples(time_series_storage.getVersion()))
        || insert_histograms;

    insert_metric_families = is_insert_column(TimeSeriesColumnNames::MetricFamily)
        || is_insert_column(TimeSeriesColumnNames::Type)
        || is_insert_column(TimeSeriesColumnNames::Unit)
        || is_insert_column(TimeSeriesColumnNames::Help);
}


void TimeSeriesSink::initPipelines()
{
    if (pipelines_initialized)
        return;

    insert_context = Context::createCopy(getContext());
    insert_context->enableInsertTableAdmission();

    if (insert_tags_and_samples)
        initTagsAndSamplesPipelines();

    if (insert_metric_families)
        initMetricFamiliesPipeline();

    pipelines_initialized = true;
}


void TimeSeriesSink::consume(Chunk & chunk)
{
    if (!chunk.getNumRows())
        return;

    ++input_block_index;
    initPipelines();

    Block block = getHeader().cloneWithColumns(chunk.getColumns());

    if (insert_tags_and_samples)
        consumeTagsAndSamples(block);

    if (insert_metric_families)
        consumeMetricFamilies(block);
}


void TimeSeriesSink::initTagsAndSamplesPipelines()
{
    /// It's important to use here for `tags_header` and `samples_header`
    /// the same data types as function consumeTagsAndSamples() uses to push blocks.
    /// There is a conversion step in all the target pipelines, so we don't have to always
    /// match the data types of the columns in the "tags" or "samples" tables.

    auto tags_target = time_series_storage.getTargetTable(ViewTarget::Tags, getContext());
    auto tags_target_metadata = tags_target->getInMemoryMetadataPtr(getContext(), false);
    const auto & settings = *time_series_settings;

    /// Resolve the expression for generating `id`.
    const auto & tags_id_col = tags_target_metadata->columns.get(TimeSeriesColumnNames::ID);
    id_type = tags_id_col.type;
    ASTPtr id_generator = settings[TimeSeriesSetting::id_generator].value;
    if (!id_generator)
        id_generator = tags_id_col.default_desc.expression;
    if (!id_generator)
        id_generator = TimeSeriesIDGenerator::getDefault(id_type, time_series_storage.getStorageID());
    id_generator_uses_all_tags = TimeSeriesIDGenerator::usesAllTags(id_generator);

    /// Build the tags header WITHOUT the "id" column (matches what consume() produces before ID calculation).
    auto metric_name_type = tags_target_metadata->columns.get(TimeSeriesColumnNames::MetricName).type;
    tags_header_before_id.insert(ColumnWithTypeAndName{metric_name_type, TimeSeriesColumnNames::MetricName});

    const Map & tags_to_columns = settings[TimeSeriesSetting::tags_to_columns];
    for (const auto & tag_name_and_column_name : tags_to_columns)
    {
        const auto & tuple = tag_name_and_column_name.safeGet<Tuple>();
        const auto & column_name = tuple.at(1).safeGet<String>();
        auto column_type = tags_target_metadata->columns.get(column_name).type;
        tags_header_before_id.insert(ColumnWithTypeAndName{column_type, column_name});
    }

    auto tags_map_type = typeid_cast<std::shared_ptr<const DataTypeMap>>(tags_target_metadata->columns.get(TimeSeriesColumnNames::Tags).type);
    if (!tags_map_type)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have a Map type", TimeSeriesColumnNames::Tags);
    tags_header_before_id.insert(ColumnWithTypeAndName{tags_map_type, TimeSeriesColumnNames::Tags});

    if (id_generator_uses_all_tags)
    {
        /// The `all_tags` column always contains the same data as the `tags` column.
        tags_header_before_id.insert(ColumnWithTypeAndName{tags_map_type, TimeSeriesColumnNames::AllTags});
    }

    /// Get timestamp/value types from the inner tuple of the outer column with samples.
    /// This part is different from class PrometheusRemoteWriteProtocol.
    /// Class PrometheusRemoteWriteProtocol derives these types from the samples target metadata
    /// because it creates columns from protobuf data.
    /// And here we derive them from the input chunk's column because the samples are copied from the input columns as is
    /// with insertRangeFrom(), which requires matching binary representations.
    /// In the end any final difference is handled by the converting actions inside `samples_pipeline`.
    const auto * samples_column_name = TimeSeriesColumnNames::getOuterSamples(time_series_storage.getVersion());
    std::tie(timestamp_type, value_type) = splitTimeSeriesType(getHeader().getByName(samples_column_name).type);

    if (settings.hasMinTimeAndMaxTimeInTagsTable())
    {
        /// Use Nullable(timestamp_type) as min_max_time_type.
        /// This part is different from class PrometheusRemoteWriteProtocol.
        /// Class PrometheusRemoteWriteProtocol derives types `min_time_type`, `max_time_type`
        /// from the tags target metadata because it creates columns from protobuf data.
        /// And here we derive them from the input chunk's column because findMinMax() will return
        /// a Field of the same type, and ColumnDecimal::insert(Field) doesn't do any conversion.
        /// In the end any final difference is handled by the converting actions inside `tags_pipeline`.
        auto min_max_time_type = makeNullable(timestamp_type);
        tags_header_before_id.insert(ColumnWithTypeAndName{min_max_time_type, TimeSeriesColumnNames::MinTime});
        tags_header_before_id.insert(ColumnWithTypeAndName{min_max_time_type, TimeSeriesColumnNames::MaxTime});
    }

    /// Precompute ExpressionActions for calculating the "id" column.
    ColumnDescription id_column_description{TimeSeriesColumnNames::ID, id_type};
    id_column_description.default_desc.kind = ColumnDefaultKind::Default;
    id_column_description.default_desc.expression = id_generator;

    /// A single-column header containing just the "id" column, used to build the ExpressionActions for ID calculation.
    Block id_header;
    id_header.insert(ColumnWithTypeAndName{id_type, TimeSeriesColumnNames::ID});

    /// Evaluates the id_generator expression (e.g. reinterpretAsUUID(sipHash128(tags)))
    /// to compute the "id" column from tags columns.
    auto calculate_id_dag = addMissingDefaults(
        tags_header_before_id,
        id_header.getNamesAndTypesList(),
        ColumnsDescription{id_column_description},
        getContext());
    auto calculate_id_result_columns = calculate_id_dag.getResultColumns();
    calculate_id_actions = std::make_shared<ExpressionActions>(std::move(calculate_id_dag));

    /// Converts the computed "id" column to the configured id_type.
    auto convert_id_dag = ActionsDAG::makeConvertingActions(
        calculate_id_result_columns,
        id_header.getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Position,
        getContext());
    convert_id_actions = std::make_shared<ExpressionActions>(
        std::move(convert_id_dag),
        ExpressionActionsSettings(getContext(), CompileExpressions::yes));

    /// Build the full tags source header WITH the "id" column (what we push to the pipeline).
    Block tags_header;
    tags_header.insert(ColumnWithTypeAndName{id_type, TimeSeriesColumnNames::ID});
    for (const auto & column : tags_header_before_id)
    {
        /// The "all_tags" column is not a stored column, we may have used it only to calculate "id",
        /// so we don't insert it to the "tags" table.
        if (column.name != TimeSeriesColumnNames::AllTags)
            tags_header.insert(column);
    }

    bool persistent = storageNeedsSingleInsertStream(tags_target, getContext());
    tags_pipeline_header = std::move(tags_header);
    if (persistent)
        tags_pipeline = createTargetPipeline(ViewTarget::Tags, tags_pipeline_header);
    tags_deduplication_cache = time_series_storage.getTagsDeduplicationCache();

    /// The time ranges table (if any) receives the time range of every time series with samples.
    /// The types of `min_time` and `max_time` are the timestamp type of the input chunk, the same way as for
    /// the tags table above; the converting actions inside the pipeline convert them to the types of the table.
    if (time_series_storage.hasTarget(ViewTarget::TimeRanges))
    {
        Block time_ranges_header;
        time_ranges_header.insert(ColumnWithTypeAndName{id_type, TimeSeriesColumnNames::ID});
        time_ranges_header.insert(ColumnWithTypeAndName{timestamp_type, TimeSeriesColumnNames::MinTime});
        time_ranges_header.insert(ColumnWithTypeAndName{timestamp_type, TimeSeriesColumnNames::MaxTime});
        time_ranges_pipeline_header = std::move(time_ranges_header);
        persistent = persistent || storageNeedsSingleInsertStream(time_series_storage.getTargetTable(ViewTarget::TimeRanges, getContext()), getContext());
        if (persistent)
            time_ranges_pipeline = createTargetPipeline(ViewTarget::TimeRanges, time_ranges_pipeline_header);
    }

    /// Build source header for samples block.
    Block samples_header;
    samples_header.insert(ColumnWithTypeAndName{id_type, TimeSeriesColumnNames::ID});
    if (settings.hasBucketedSamples())
    {
        /// A row contains the samples of one series within one time bucket.
        samples_header.insert(ColumnWithTypeAndName{makeSamplesType(timestamp_type, value_type), TimeSeriesColumnNames::Samples});

        if (has_histograms_column)
        {
            /// The row also contains the histogram samples of the series within the bucket, with the type of the outer `histograms`
            /// column: the insert pipeline converts the column to its declared type, the registry's (see normalizeTimeSeriesDefinition),
            /// so it is checked here once. The column is in the block of every INSERT, filled with empty arrays when the outer column
            /// is not inserted (see makeSamplesBlock).
            histograms_array_type = TimeSeriesHistogramsColumns::makeHistogramsArrayType(timestamp_type);
            const auto & histograms_column = getHeader().getByName(TimeSeriesColumnNames::Histograms);
            if (!histograms_column.type->equals(*histograms_array_type))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have type {}, got {}",
                    histograms_column.name, histograms_array_type->getName(), histograms_column.type->getName());

            native_histogram_bucket_limit = settings[TimeSeriesSetting::native_histogram_bucket_limit];
            samples_header.insert(ColumnWithTypeAndName{histograms_array_type, TimeSeriesColumnNames::Histograms});
        }

        samples_header.insert(ColumnWithTypeAndName{timestamp_type, TimeSeriesColumnNames::Bucket});
        samples_header.insert(ColumnWithTypeAndName{timestamp_type, TimeSeriesColumnNames::MinTime});
        samples_header.insert(ColumnWithTypeAndName{timestamp_type, TimeSeriesColumnNames::MaxTime});

        /// The steps of the buckets are converted from seconds to the scale of the timestamp type.
        Int64 timestamp_scale_multiplier = DecimalUtils::scaleMultiplier<Int64>(tryGetDecimalScale(*timestamp_type).value_or(0));
        samples_bucket_step = Decimal64(static_cast<Int64>(settings[TimeSeriesSetting::samples_bucket_step_seconds].value) * timestamp_scale_multiplier);
        if (time_series_storage.hasTarget(ViewTarget::RecentSamples))
            recent_samples_bucket_step = Decimal64(static_cast<Int64>(settings[TimeSeriesSetting::recent_samples_bucket_step_seconds].value) * timestamp_scale_multiplier);
    }
    else
    {
        /// A row contains one sample (tables of earlier versions), the steps of the buckets are zero.
        chassert(!has_histograms_column);
        samples_header.insert(ColumnWithTypeAndName{timestamp_type, TimeSeriesColumnNames::Timestamp});
        samples_header.insert(ColumnWithTypeAndName{value_type, TimeSeriesColumnNames::Value});
        if (time_series_storage.hasTarget(ViewTarget::RecentSamples))
            recent_samples_bucket_step = Decimal64(0);
    }
    samples_pipeline_header = std::move(samples_header);
    persistent = persistent || storageNeedsSingleInsertStream(time_series_storage.getTargetTable(ViewTarget::Samples, getContext()), getContext());
    if (persistent)
        samples_pipeline = createTargetPipeline(ViewTarget::Samples, samples_pipeline_header);

    /// The recent samples table (if any) receives every sample too, but its buckets can have another step.
    if (time_series_storage.hasTarget(ViewTarget::RecentSamples)
        && (persistent || storageNeedsSingleInsertStream(time_series_storage.getTargetTable(ViewTarget::RecentSamples, getContext()), getContext())))
        recent_samples_pipeline = createTargetPipeline(ViewTarget::RecentSamples, samples_pipeline_header);
}


Block TimeSeriesSink::makeTagsBlock(
    const IColumn::Filter & filter,
    size_t num_time_series,
    const IColumn & metric_name_column,
    const IColumn::Offsets & tags_offsets,
    const IColumn & tags_keys,
    const IColumn & tags_values,
    const IColumn::Offsets & ts_offsets,
    const IColumn & ts_timestamps) const
{
    /// Build the columns for the tags block.
    std::vector<std::tuple<String, MutableColumnPtr, DataTypePtr>> columns_by_tag_name_holder;
    std::unordered_map<std::string_view, IColumn *> columns_by_tag_name;

    auto add_tag_column = [&](std::string_view tag_name, const String & column_name)
    {
        auto type = tags_header_before_id.getByName(column_name).type;
        auto column = type->createColumn();
        column->reserve(num_time_series);
        columns_by_tag_name[tag_name] = column.get();
        columns_by_tag_name_holder.emplace_back(column_name, std::move(column), std::move(type));
    };

    add_tag_column(TimeSeriesTagNames::MetricName, TimeSeriesColumnNames::MetricName);

    const auto & settings = *time_series_settings;
    const Map & tags_to_columns = settings[TimeSeriesSetting::tags_to_columns];
    for (const auto & tag_name_and_column_name : tags_to_columns)
    {
        const auto & tuple = tag_name_and_column_name.safeGet<Tuple>();
        add_tag_column(tuple.at(0).safeGet<String>(), tuple.at(1).safeGet<String>());
    }

    auto tags_map_type = typeid_cast<std::shared_ptr<const DataTypeMap>>(tags_header_before_id.getByName(TimeSeriesColumnNames::Tags).type);
    auto new_tags_names = tags_map_type->getKeyType()->createColumn();
    new_tags_names->reserve(num_time_series);
    auto new_tags_values = tags_map_type->getValueType()->createColumn();
    new_tags_values->reserve(num_time_series);
    auto new_tags_offsets = ColumnArray::ColumnOffsets::create();
    new_tags_offsets->reserve(num_time_series);

    fillTagsColumns(
        filter,
        metric_name_column,
        tags_offsets, tags_keys, tags_values,
        *new_tags_names, *new_tags_values, *new_tags_offsets,
        columns_by_tag_name);

    /// Fill min_time and max_time columns if the tags table stores them (tables of earlier versions).
    MutableColumnPtr min_time_column;
    MutableColumnPtr max_time_column;
    DataTypePtr min_max_time_type;
    if (settings.hasMinTimeAndMaxTimeInTagsTable())
    {
        min_max_time_type = makeNullable(timestamp_type);
        min_time_column = min_max_time_type->createColumn();
        max_time_column = min_max_time_type->createColumn();
        min_time_column->reserve(num_time_series);
        max_time_column->reserve(num_time_series);
        fillMinMaxTimeColumns(filter, ts_offsets, ts_timestamps, *min_time_column, *max_time_column);
    }

    /// Assemble the tags block.
    Block tags_block;
    for (auto & [column_name, column, type] : columns_by_tag_name_holder)
        tags_block.insert(ColumnWithTypeAndName{std::move(column), type, column_name});

    Columns new_tags_tuples_columns;
    new_tags_tuples_columns.push_back(std::move(new_tags_names));
    new_tags_tuples_columns.push_back(std::move(new_tags_values));
    ColumnPtr new_tags_column = ColumnMap::create(
        ColumnArray::create(ColumnTuple::create(std::move(new_tags_tuples_columns)), std::move(new_tags_offsets)));
    tags_block.insert(ColumnWithTypeAndName{new_tags_column, tags_map_type, TimeSeriesColumnNames::Tags});

    if (id_generator_uses_all_tags)
    {
        /// The `all_tags` column contains the same data as the `tags` column.
        tags_block.insert(ColumnWithTypeAndName{new_tags_column, tags_map_type, TimeSeriesColumnNames::AllTags});
    }

    if (min_time_column)
    {
        tags_block.insert(ColumnWithTypeAndName{std::move(min_time_column), min_max_time_type, TimeSeriesColumnNames::MinTime});
        tags_block.insert(ColumnWithTypeAndName{std::move(max_time_column), min_max_time_type, TimeSeriesColumnNames::MaxTime});
    }

    /// Calculate the identifiers with the precomputed expression actions on a copy of the block (the actions add columns
    /// to the block they run on; a Block copy is cheap, it only copies column pointers). The `all_tags` column is used only for that.
    ColumnPtr id_column;
    {
        Block block_for_id = tags_block;
        calculate_id_actions->execute(block_for_id);
        convert_id_actions->execute(block_for_id);
        id_column = block_for_id.getByName(TimeSeriesColumnNames::ID).column;
    }
    tags_block.insert(0, ColumnWithTypeAndName{id_column, id_type, TimeSeriesColumnNames::ID});
    if (tags_block.has(TimeSeriesColumnNames::AllTags))
        tags_block.erase(TimeSeriesColumnNames::AllTags);

    return tags_block;
}


void TimeSeriesSink::consumeTagsAndSamples(const Block & block)
{
    /// Step 1. Extract columns from the input block.
    const auto & metric_name_col = block.getByName(TimeSeriesColumnNames::MetricName);
    const auto & tags_col = block.getByName(TimeSeriesColumnNames::Tags);
    const auto & time_series_col = block.getByName(TimeSeriesColumnNames::getOuterSamples(time_series_storage.getVersion()));

    const auto * tags_map_column = typeid_cast<const ColumnMap *>(tags_col.column.get());
    if (!tags_map_column)
        throw Exception(ErrorCodes::ILLEGAL_TIME_SERIES_TAGS, "Expected ColumnMap for tags column, got {}", tags_col.column->getName());
    const auto & tags_map_nested = tags_map_column->getNestedColumn();
    const ColumnArray::Offsets & tags_offsets = tags_map_nested.getOffsets();

    const auto * ts_arrays = typeid_cast<const ColumnArray *>(time_series_col.column.get());
    if (!ts_arrays)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Expected ColumnArray for the column `{}`, got {}", time_series_col.name, time_series_col.column->getName());
    const auto * ts_tuples = typeid_cast<const ColumnTuple *>(&ts_arrays->getData());
    if (!ts_tuples)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Expected ColumnTuple for the data of the column `{}`, got {}", time_series_col.name, ts_arrays->getData().getName());
    if (ts_tuples->tupleSize() != 2)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Expected ColumnTuple with 2 elements for the data of the column `{}`, got {}", time_series_col.name, ts_tuples->tupleSize());
    const ColumnArray::Offsets & ts_offsets = ts_arrays->getOffsets();
    size_t total_samples = getTotalSamples(ts_offsets);

    /// The histogram samples of the rows are in the outer column `histograms`, whose tuples the view checks against the registry
    /// (see TimeSeriesHistogramsColumns). They are validated before anything is pushed, so an invalid histogram leaves no partial
    /// data behind.
    const ColumnArray * const histograms_array
        = insert_histograms ? &getHistogramsArray(block.getByName(TimeSeriesColumnNames::Histograms)) : nullptr;
    const std::optional<TimeSeriesHistogramsColumnsView> histograms_view
        = histograms_array ? std::make_optional<TimeSeriesHistogramsColumnsView>(*histograms_array) : std::nullopt;
    const size_t total_histograms = histograms_array ? getTotalSamples(histograms_array->getOffsets()) : 0;
    if (total_histograms)
        validateTimeSeriesHistograms(*histograms_array, timestamp_type, native_histogram_bucket_limit);
    const TimeSeriesHistogramsColumnsView * const histograms = histograms_view ? &*histograms_view : nullptr;

    PaddedPODArray<UInt8> filter;
    size_t num_time_series = findRowsWithMetricNameOrTags(*metric_name_col.column, tags_offsets, filter);

    if (!num_time_series)
    {
        /// All rows have empty metric names and no tags - samples must also be empty.
        checkNoSamplesWithoutTimeSeries(total_samples, "samples");
        checkNoSamplesWithoutTimeSeries(total_histograms, "histogram samples");

        /// Nothing to insert.
        return;
    }

    if (num_time_series < block.rows())
    {
        for (size_t i = 0; i < filter.size(); ++i)
        {
            if (filter[i])
                continue;
            checkNoSamplesWithoutTimeSeries(ts_offsets[i] - (i ? ts_offsets[i - 1] : 0), "samples");
            if (histograms)
                checkNoSamplesWithoutTimeSeries((*histograms->outer_offsets)[i] - (i ? (*histograms->outer_offsets)[i - 1] : 0), "histogram samples");
        }
    }

    total_samples += total_histograms;

    const auto & tags_tuple = assert_cast<const ColumnTuple &>(tags_map_nested.getData());
    chassert(tags_tuple.tupleSize() == 2);
    const IColumn & tags_keys = tags_tuple.getColumn(0);
    const IColumn & tags_values = tags_tuple.getColumn(1);

    const IColumn & ts_timestamps = ts_tuples->getColumn(0);
    const IColumn & ts_values = ts_tuples->getColumn(1);

    /// Step 2. Make the tags block with the identifiers of the time series.
    Block tags_block = makeTagsBlock(filter, num_time_series, *metric_name_col.column, tags_offsets, tags_keys, tags_values, ts_offsets, ts_timestamps);

    /// The identifiers are also used for the time ranges and the samples blocks below.
    ColumnPtr id_column = tags_block.getByName(TimeSeriesColumnNames::ID).column;

    if (!tags_pipeline)
    {
        TimeSeriesDeduplicationCache::PendingRows local_pending_tags;
        if (tags_deduplication_cache)
            tags_block = tags_deduplication_cache->filterOutWrittenRows(
                tags_block, /* key_column_index = */ tags_block.getPositionByName(TimeSeriesColumnNames::ID), local_pending_tags);

        std::optional<Block> time_ranges_block;
        if (!time_ranges_pipeline_header.empty() && total_samples)
        {
            std::vector<TimestampsArray> timestamps_arrays{{ts_offsets, ts_timestamps}};
            if (histograms)
                timestamps_arrays.push_back({*histograms->outer_offsets, histograms->timestamps});
            Block candidate = makeTimeRangesBlock(filter, *id_column, id_type, timestamps_arrays, timestamp_type, num_time_series);
            if (candidate.rows())
                time_ranges_block = std::move(candidate);
        }

        const bool has_tags = tags_block.rows() > 0;
        const bool overlap_time_ranges = time_ranges_block && !time_ranges_pipeline
            && (!has_tags || (blockFitsInsertLimits(tags_block) && targetCanDelayCommit(ViewTarget::TimeRanges, *time_ranges_block)));

        std::unique_ptr<TargetPipeline> tags;
        if (has_tags)
        {
            tags = createTargetPipeline(
                ViewTarget::Tags, tags_pipeline_header, /* use_async_executor= */ overlap_time_ranges || total_samples > 0, /* delay_commit= */ false, &tags_block);
            tags->push(std::move(tags_block));
        }

        std::unique_ptr<TargetPipeline> time_ranges;
        if (overlap_time_ranges)
        {
            time_ranges = createTargetPipeline(
                ViewTarget::TimeRanges, time_ranges_pipeline_header, /* use_async_executor= */ has_tags || total_samples > 0, /* delay_commit= */ has_tags, &*time_ranges_block);
            time_ranges->push(std::move(*time_ranges_block));
        }

        std::optional<SamplesBlocks> samples_blocks;
        if (total_samples)
            samples_blocks = makeSamplesBlocks(
                filter, *id_column, id_type, ts_timestamps, timestamp_type, ts_values, value_type, ts_offsets, total_samples,
                histograms, histograms_array_type, samples_bucket_step, recent_samples_bucket_step);

        /// Tags commit before time ranges; if `tags->finish` throws, `time_ranges` cancels without committing.
        if (tags)
        {
            tags->finish();
            if (tags_deduplication_cache && !local_pending_tags.empty())
                tags_deduplication_cache->markRowsAsWritten(std::move(local_pending_tags));
        }

        if (time_ranges)
            time_ranges->finish();
        else if (time_ranges_block && time_ranges_pipeline)
            time_ranges_pipeline->push(std::move(*time_ranges_block));
        else if (time_ranges_block)
        {
            time_ranges = createTargetPipeline(
                ViewTarget::TimeRanges, time_ranges_pipeline_header, /* use_async_executor= */ false, /* delay_commit= */ false, &*time_ranges_block);
            time_ranges->push(std::move(*time_ranges_block));
            time_ranges->finish();
        }

        if (samples_blocks)
            writeSamplesAndRecent(std::move(samples_blocks->samples_block), std::move(samples_blocks->recent_samples_block));
        return;
    }

    /// Step 3. Push the tags block without the time series already written to the "tags" table.
    if (tags_deduplication_cache)
        tags_block = tags_deduplication_cache->filterOutWrittenRows(
            tags_block, /* key_column_index = */ tags_block.getPositionByName(TimeSeriesColumnNames::ID), pending_tags);

    /// Tags are pushed first so that if the samples insert fails,
    /// we don't end up with sample rows referencing IDs that were never written to the tags table.
    if (tags_block.rows())
        tags_pipeline->push(std::move(tags_block));

    /// Step 4. Assemble and push the time ranges block.
    /// The time ranges are pushed before the samples: a time range without samples is harmless (the samples
    /// are filtered by their timestamps anyway), while samples outside of the stored time range of their
    /// time series would be invisible to queries filtering time series by time.
    if (time_ranges_pipeline && total_samples)
    {
        /// The time range of a series covers its samples of both kinds.
        std::vector<TimestampsArray> timestamps_arrays;
        timestamps_arrays.push_back({ts_offsets, ts_timestamps});
        if (histograms)
            timestamps_arrays.push_back({*histograms->outer_offsets, histograms->timestamps});

        time_ranges_pipeline->push(makeTimeRangesBlock(filter, *id_column, id_type, timestamps_arrays, timestamp_type, num_time_series));
    }

    /// Step 5. Assemble and push the samples blocks.
    /// The samples table is written before the recent samples table: if the insert fails between
    /// the two writes, the sample is then missing from the recent samples table and just stays
    /// invisible until the TTL window slides past it. With the opposite order the sample would be
    /// visible in the TTL window and then disappear, which looks like data loss.
    if (total_samples)
    {
        /// A table storing histogram samples gets them from the `histograms` column of the INSERT, or empty arrays when the
        /// INSERT has none (`histograms_array_type` is null for a table without the `histograms` column).
        SamplesBlocks samples_blocks = makeSamplesBlocks(
            filter, *id_column, id_type, ts_timestamps, timestamp_type, ts_values, value_type, ts_offsets, total_samples,
            histograms, histograms_array_type, samples_bucket_step, recent_samples_bucket_step);

        samples_pipeline->push(std::move(samples_blocks.samples_block));
        if (samples_blocks.recent_samples_block)
            recent_samples_pipeline->push(std::move(*samples_blocks.recent_samples_block));
    }
}


void TimeSeriesSink::writeSamplesAndRecent(Block samples_block, std::optional<Block> recent_samples_block)
{
    if (!samples_pipeline && !recent_samples_pipeline && blockFitsInsertLimits(samples_block) && recent_samples_block
        && targetCanDelayCommit(ViewTarget::RecentSamples, *recent_samples_block))
    {
        auto samples = createTargetPipeline(
            ViewTarget::Samples, samples_pipeline_header, /* use_async_executor= */ true, /* delay_commit= */ false, &samples_block);
        samples->push(samples_block);
        auto recent = createTargetPipeline(
            ViewTarget::RecentSamples, samples_pipeline_header, /* use_async_executor= */ true, /* delay_commit= */ true, &*recent_samples_block);
        recent->push(std::move(*recent_samples_block));
        /// Samples commit first. If this throws, `recent` is destroyed without `finish` and does not commit.
        samples->finish();
        recent->finish();
        return;
    }

    if (samples_pipeline)
        samples_pipeline->push(std::move(samples_block));
    else
    {
        auto samples = createTargetPipeline(
            ViewTarget::Samples, samples_pipeline_header, /* use_async_executor= */ false, /* delay_commit= */ false, &samples_block);
        samples->push(std::move(samples_block));
        samples->finish();
    }

    if (recent_samples_block && recent_samples_pipeline)
        recent_samples_pipeline->push(std::move(*recent_samples_block));
    else if (recent_samples_block)
    {
        auto recent = createTargetPipeline(
            ViewTarget::RecentSamples, samples_pipeline_header, /* use_async_executor= */ false, /* delay_commit= */ false, &*recent_samples_block);
        recent->push(std::move(*recent_samples_block));
        recent->finish();
    }
}


void TimeSeriesSink::initMetricFamiliesPipeline()
{
    /// It's important to use here for `metric_families_header`
    /// the same data types as function consumeMetricFamilies() uses to push blocks.
    /// There is a conversion step in the target pipelines, so we don't have to always
    /// match the data types of the columns in the "tags" or "samples" tables.

    const Block & header = getHeader();

    Block metric_families_header = makeMetricFamiliesBlock(
        /* metric_family_column = */ nullptr, header.getByName(TimeSeriesColumnNames::MetricFamily).type,
        /* type_column = */ nullptr, header.getByName(TimeSeriesColumnNames::Type).type,
        /* unit_column = */ nullptr, header.getByName(TimeSeriesColumnNames::Unit).type,
        /* help_column = */ nullptr, header.getByName(TimeSeriesColumnNames::Help).type,
        time_series_storage.getVersion());

    metric_families_pipeline = createTargetPipeline(ViewTarget::MetricFamilies, metric_families_header);
    metric_families_deduplication_cache = time_series_storage.getMetricFamiliesDeduplicationCache();
}


void TimeSeriesSink::consumeMetricFamilies(const Block & block)
{
    /// Step 1. Extract columns from the input block.
    const auto & metric_family_col = block.getByName(TimeSeriesColumnNames::MetricFamily);
    const auto & type_col = block.getByName(TimeSeriesColumnNames::Type);
    const auto & unit_col = block.getByName(TimeSeriesColumnNames::Unit);
    const auto & help_col = block.getByName(TimeSeriesColumnNames::Help);

    /// Step 2. Mark the rows with a metric family.
    IColumn::Filter filter;
    size_t num_rows_with_metric_family = findRowsWithMetricFamily(*metric_family_col.column, *type_col.column, *unit_col.column, *help_col.column, filter);
    if (!num_rows_with_metric_family)
        return;

    /// Step 3. Assemble the block without the other rows and without the metric families already written, and push it to the "metric families" table.
    UInt64 time_series_version = time_series_storage.getVersion();
    Block metric_families_block = makeMetricFamiliesBlock(
        metric_family_col.column, metric_family_col.type,
        type_col.column, type_col.type,
        unit_col.column, unit_col.type,
        help_col.column, help_col.type,
        time_series_version);

    if (metric_families_deduplication_cache)
    {
        metric_families_block = metric_families_deduplication_cache->filterOutWrittenRows(
            metric_families_block,
            /* key_column_index = */ metric_families_block.getPositionByName(TimeSeriesColumnNames::getInnerMetricFamily(time_series_version)),
            pending_metric_families,
            std::move(filter));
    }
    else if (num_rows_with_metric_family != metric_families_block.rows())
    {
        for (auto & column : metric_families_block)
            column.column = column.column->filter(filter, num_rows_with_metric_family);
    }

    if (!metric_families_block.rows())
        return;

    metric_families_pipeline->push(std::move(metric_families_block));
}


void TimeSeriesSink::onFinish()
{
    if (tags_pipeline)
    {
        tags_pipeline->executor->finish();
        /// The pending rows are in the table for sure now.
        if (tags_deduplication_cache && !pending_tags.empty())
            tags_deduplication_cache->markRowsAsWritten(std::move(pending_tags));
    }
    if (time_ranges_pipeline)
        time_ranges_pipeline->executor->finish();
    if (samples_pipeline)
        samples_pipeline->executor->finish();
    if (recent_samples_pipeline)
        recent_samples_pipeline->executor->finish();
    if (metric_families_pipeline)
    {
        metric_families_pipeline->executor->finish();
        /// The pending rows are in the table for sure now.
        if (metric_families_deduplication_cache && !pending_metric_families.empty())
            metric_families_deduplication_cache->markRowsAsWritten(std::move(pending_metric_families));
    }
}

void TimeSeriesSink::onPipelineFinished()
{
    /// Stopped by `timeout_overflow_mode = 'break'`: the target INSERTs finish as if the input had ended.
    if (isCancelled() && stage != Stage::Exception)
        onFinish();
}

}
