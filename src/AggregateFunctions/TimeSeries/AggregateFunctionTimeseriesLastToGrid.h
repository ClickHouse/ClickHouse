#pragma once

#include <algorithm>
#include <cstddef>
#include <optional>
#include <type_traits>

#include <base/defines.h>

#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesHistogramGridWriter.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramSource.h>
#include <Core/TimeSeries/PrometheusStaleMarker.h>
#include <Core/TimeSeries/TimeSeriesDuplicateTimestampRule.h>
#include <Core/TimeSeries/TimeSeriesHistogramRecord.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumnsView.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

/// Histograms decoded from their records into payload columns, one row per histogram: `TimeSeriesDuplicateTimestampRule` compares
/// samples in columns.
class AggregateFunctionTimeseriesDecodedHistograms
{
public:
    AggregateFunctionTimeseriesDecodedHistograms()
        : columns(TimeSeriesHistogramPayloadColumnsMutableView::createPayloadColumns())
        , mutable_view(columns)
        , view(mutable_view)
    {
    }

    /// Decodes `record` and returns the row of its histogram in `getView`.
    size_t append(const TimeSeriesHistogramRecord & record)
    {
        const size_t row = view.size();
        record.insertInto(mutable_view);
        return row;
    }

    [[nodiscard]] const TimeSeriesHistogramPayloadColumnsView & getView() const { return view; }

private:
    const TimeSeriesHistogramPayloadColumnsMutableView::Columns columns;
    const TimeSeriesHistogramPayloadColumnsMutableView mutable_view;
    const TimeSeriesHistogramPayloadColumnsView view;
};


/// The histogram grid bucket of `timeSeriesLastToGrid` (see `AggregateFunctionTimeseriesBase::GridBucketHistograms`): the newest
/// histogram sample of the grid bucket, the only one of it that can be the newest of a window, as its record. Of several samples
/// at one timestamp the one `TimeSeriesDuplicateTimestampRule` prefers is kept, whatever the order they come in. The rule compares
/// their records, where every histogram is a float one. So the kept sample can differ from the one `timeSeriesGroupArray` keeps
/// if the samples have different flavours but equal counts and sums, or integer counts above 2^53 that are equal as `Float64`.
/// Samples equal under the rule are one sample: its counter reset hint becomes unknown if theirs differ.
template <typename TimestampType>
class AggregateFunctionTimeseriesNewestHistogram
{
public:
    using Source = AggregateFunctionTimeseriesHistogramSource<TimestampType>;
    using Record = TimeSeriesHistogramRecord;

    /// The buffer has no pointers into the grid bucket, so the bucket map can relocate the grid bucket with `memcpy`.
    static constexpr bool is_position_independent = true;

    /// A grid bucket has no sample only if adding its first one threw.
    [[nodiscard]] bool empty() const { return record.empty(); }

    /// The sample. There must be one.
    [[nodiscard]] const Record & getRecord() const
    {
        chassert(!empty());
        return Record::at(record.data());
    }

    [[nodiscard]] Record & getRecord()
    {
        chassert(!empty());
        return Record::at(record.data());
    }

    [[nodiscard]] TimestampType getTimestamp() const { return static_cast<TimestampType>(getRecord().timestamp); }

    [[nodiscard]] bool isStale() const { return isPrometheusStaleMarker(getRecord().sum); }

    void addMany(const Source & source, size_t run_begin, size_t count)
    {
        chassert(count > 0);
        const TimestampType * const run_timestamps = source.timestamps + run_begin;
        const TimestampType newest = *std::max_element(run_timestamps, run_timestamps + count);
        if (!empty() && static_cast<Int64>(newest) < getRecord().timestamp)
            return;

        RecordMemory candidate_memory;
        for (size_t row = run_begin; row != run_begin + count; ++row)
        {
            /// Only a sample with the newest timestamp of the run can become the newest of the grid bucket, so no other one gets
            /// a record.
            if (source.timestamps[row] != newest)
                continue;

            /// The record is written aside: the kept one stays as it was if anything throws.
            const size_t size = Record::sizeInBytes(source.payloads, row);
            candidate_memory.resize(size / sizeof(UInt64));
            char * const candidate_bytes = reinterpret_cast<char *>(candidate_memory.data());
            addRecord(Record::write(candidate_bytes, static_cast<Int64>(newest), source.payloads, row));
        }
    }

    void merge(const AggregateFunctionTimeseriesNewestHistogram & other)
    {
        if (!other.empty())
            addRecord(other.getRecord());
    }

    void serialize(WriteBuffer & buf) const
    {
        if (empty())
            writeVarUInt(0, buf);
        else
            getRecord().serialize(buf);
    }

    void deserialize(ReadBuffer & buf)
    {
        record.clear();

        /// A zero byte stands for no record: a serialized record never starts with one.
        if (!checkChar('\0', buf))
            Record::deserialize(record, buf);
    }

    template <typename RangeType>
    void checkTimestampsInRange(const RangeType & range) const
    {
        if (empty())
            return;
        /// The record keeps a 64-bit timestamp whatever the type of the timestamps is.
        const Int64 record_timestamp = getRecord().timestamp;
        const TimestampType timestamp = static_cast<TimestampType>(record_timestamp);
        if ((static_cast<Int64>(timestamp) != record_timestamp) || !range.contains(timestamp))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize data: timestamp {} of a histogram is outside its bucket's range", record_timestamp);
    }

private:
    /// The memory of a record being added, aligned for it. The records of most histograms fit into its stack memory.
    using RecordMemory = PODArrayWithStackMemory<UInt64, 1024>;

    /// Keeps `candidate` if it is newer than the kept sample, or preferred to it at the same timestamp.
    void addRecord(const Record & candidate)
    {
        if (!empty())
        {
            const Record & kept = getRecord();
            if (candidate.timestamp < kept.timestamp)
                return;
            if (candidate.timestamp == kept.timestamp)
            {
                const int order = compareRecords(candidate, kept);
                if (order == 0)
                    mergeHintOfSameSample(candidate.counter_reset_hint);
                if (order <= 0)
                    return;
            }
        }

        const char * const candidate_bytes = reinterpret_cast<const char *>(&candidate);
        record.assign(candidate_bytes, candidate_bytes + candidate.sizeInBytes());
    }

    /// The order of `TimeSeriesDuplicateTimestampRule` over the histograms of two records.
    static int compareRecords(const Record & lhs, const Record & rhs)
    {
        /// The same payload needs no decision, so the samples are decoded only if their payloads differ.
        if (lhs.payload() == rhs.payload())
            return 0;

        /// Both records have `Float64` counts, so the rule sees two float histograms whatever the samples were sent as: the result
        /// doesn't depend on which of them came as a row of a block and which was kept in a state.
        AggregateFunctionTimeseriesDecodedHistograms decoded;
        const size_t lhs_row = decoded.append(lhs);
        const size_t rhs_row = decoded.append(rhs);
        return TimeSeriesDuplicateTimestampRule::compareHistogramSamples(decoded.getView(), lhs_row, rhs_row);
    }

    /// If the copies of the sample disagree about the reset, neither hint can be trusted. In this case set the hint to `Unknown`
    /// to detect the reset from data.
    void mergeHintOfSameSample(UInt8 hint)
    {
        chassert(!empty());
        Record & kept = getRecord();

        if (kept.counter_reset_hint != hint)
            kept.counter_reset_hint = static_cast<UInt8>(TimeSeriesHistogramCounterResetHint::Unknown);
    }

    /// The record of the sample, empty if there is none.
    PODArray<char> record;
};


/// Traits of timeSeriesLastToGrid (PromQL last_over_time) and timeSeriesTimestampOfLastToGrid (PromQL ts_of_last_over_time).
///
/// The bucket is its latest float sample: the duplicate-timestamp rule keeps the greatest value at a timestamp, which
/// doesn't change which timestamp is the latest one. The latest histogram sample of a bucket is kept by `NewestHistogram`.
template <typename TimestampType_, typename ValueType_, bool return_timestamp_>
struct AggregateFunctionTimeseriesLastToGridTraits
{
    /// Return the timestamp of the latest sample (ts_of_last_over_time) instead of its value.
    static constexpr bool return_timestamp = return_timestamp_;
    using GridScaleTimestampType = DateTime64;
    using ValueType = ValueType_;
    using TimestampType = TimestampType_;

    /// The timestamp is returned as is, with the type of the timestamps in the input columns. The latest sample of
    /// `timeSeriesLastToGrid` can be a histogram, returned as its record in the state.
    using ResultType = std::conditional_t<return_timestamp, TimestampType, AggregateFunctionTimeSeriesFloatOrHistogramResult<ValueType>>;

    using NewestHistogram = AggregateFunctionTimeseriesNewestHistogram<TimestampType>;

    /// Only `timeSeriesLastToGrid` takes histograms.
    using GridBucketHistograms = std::conditional_t<return_timestamp, void, NewestHistogram>;

    static String getName()
    {
        return return_timestamp ? "timeSeriesTimestampOfLastToGrid" : "timeSeriesLastToGrid";
    }

    /// The latest sample. Samples at the same timestamp are collapsed by `TimeSeriesDuplicateTimestampRule::floatSampleWinner`.
    struct Summary
    {
        TimestampType timestamp{};
        ValueType value{};
        bool has_value = false;

        [[nodiscard]] bool empty() const { return !has_value; }

        void add(TimestampType sample_timestamp, ValueType sample_value)
        {
            if (!has_value || sample_timestamp > timestamp)
            {
                timestamp = sample_timestamp;
                value = sample_value;
                has_value = true;
            }
            else if (sample_timestamp == timestamp)
            {
                value = TimeSeriesDuplicateTimestampRule::floatSampleWinner(value, sample_value);
            }
        }

        /// Bulk `add`, for the batch bucketing kernel of `AggregateFunctionTimeseriesBase`.
        ALWAYS_INLINE void addMany(const TimestampType * __restrict timestamps, const ValueType * __restrict values, size_t count)
        {
            for (size_t i = 0; i < count; ++i)
                add(timestamps[i], values[i]);
        }

        void merge(const Summary & other)
        {
            if (other.has_value)
                add(other.timestamp, other.value);
        }

        void serialize(WriteBuffer & buf) const
        {
            writeBinary(has_value, buf);
            writeBinaryLittleEndian(timestamp, buf);
            writeBinaryLittleEndian(value, buf);
        }

        void deserialize(ReadBuffer & buf)
        {
            readBinary(has_value, buf);
            readBinaryLittleEndian(timestamp, buf);
            readBinaryLittleEndian(value, buf);
        }

        template <typename RangeType>
        void checkTimestampsInRange(const RangeType & range) const
        {
            if (has_value && !range.contains(timestamp))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Cannot deserialize data: timestamp {} is outside its bucket's range",
                    static_cast<Int64>(timestamp));
        }
    };

    /// Sliding aggregator: the result at a grid point is the latest sample inside its window. Buckets are added in time order,
    /// so each new bucket's sample of a kind is newer than the kept one; keeping the single latest sample of each kind is enough.
    /// Once such a sample falls out of the window every older sample of its kind is out too.
    struct Aggregator
    {
        Summary latest;

        /// The grid bucket of the latest histogram sample, null if there is none. It belongs to the state the grid is computed from.
        const NewestHistogram * latest_histogram = nullptr;

        const Int64 column_to_grid_multiplier;

        explicit Aggregator(Int64 column_to_grid_multiplier_)
            : column_to_grid_multiplier(column_to_grid_multiplier_)
        {
        }

        void add(const Summary & bucket, GridScaleTimestampType /*bucket_end_timestamp*/)
        {
            /// `merge` keeps the newer sample and ignores an empty bucket.
            latest.merge(bucket);
        }

        void add(const NewestHistogram & histograms, GridScaleTimestampType /*bucket_end_timestamp*/)
        {
            if (!histograms.empty())
                latest_histogram = &histograms;
        }

        void add(const Summary & bucket, const NewestHistogram & histograms, GridScaleTimestampType bucket_end_timestamp)
        {
            add(bucket, bucket_end_timestamp);
            add(histograms, bucket_end_timestamp);
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            if (latest.has_value && static_cast<Int64>(latest.timestamp) * column_to_grid_multiplier <= cut_off)
                latest = Summary{};
            if (latest_histogram && static_cast<Int64>(latest_histogram->getTimestamp()) * column_to_grid_multiplier <= cut_off)
                latest_histogram = nullptr;
        }

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType /*grid_timestamp*/) const
        {
            if constexpr (return_timestamp)
            {
                if (latest.empty())
                    return std::nullopt;
                return latest.timestamp;
            }
            else
            {
                if (latest.has_value && (!latest_histogram || latest.timestamp >= latest_histogram->getTimestamp()))
                    return latest.value;
                if (!latest_histogram)
                    return std::nullopt;

                /// A stale histogram hides the older samples, but is absent itself, as a stale float value becomes absence in PromQL.
                if (latest_histogram->isStale())
                    return std::nullopt;
                return &latest_histogram->getRecord();
            }
        }
    };

    /// The summary itself, see above.
    using Bucket = Summary;

    static constexpr UInt16 FORMAT_VERSION = 5;

    /// The version of the serialized histogram grid buckets, which follow the float ones in the states of the form
    /// `(samples, histograms)`.
    static constexpr UInt16 HISTOGRAMS_FORMAT_VERSION = 1;
};


/// Aggregate function to calculate PromQL-like last_over_time (or ts_of_last_over_time) on a grid. Missing values are filled with NULLs.
/// `timeSeriesLastToGrid` also takes the samples of both kinds of a series, `(samples, histograms)` (see resolveTimeseriesArguments):
/// at every grid point the newest sample of either kind within the window is chosen, a float sample winning a tie, and the result is
/// the tuple `(values, histograms)`, the float values where a float sample was chosen and the histograms, with `Float64` counts,
/// where a histogram was. A chosen stale histogram (the stale marker in `sum`) is written as NULL, a chosen stale float value as is.
template <typename TimestampType_, typename ValueType_, bool return_timestamp_>
class AggregateFunctionTimeseriesLastToGrid final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesLastToGrid<TimestampType_, ValueType_, return_timestamp_>,
        AggregateFunctionTimeseriesLastToGridTraits<TimestampType_, ValueType_, return_timestamp_>>
{
public:
    using Traits = AggregateFunctionTimeseriesLastToGridTraits<TimestampType_, ValueType_, return_timestamp_>;

    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesLastToGrid, Traits>;
    using Base::Base;

    Aggregator createAggregator(size_t /* stack_size_for_two_stacks */) const
    {
        return Aggregator{Base::column_to_grid_multiplier};
    }
};

}
