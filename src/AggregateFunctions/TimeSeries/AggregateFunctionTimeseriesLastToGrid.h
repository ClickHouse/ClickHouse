#pragma once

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
#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>
#include <DataTypes/TimeSeries/TimeSeriesDuplicateTimestampRule.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramRecord.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumnsView.h>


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
/// at one timestamp the one `TimeSeriesDuplicateTimestampRule` prefers is kept, whatever the order they come in. Samples equal
/// under the rule are one sample: its counter reset hint becomes unknown if theirs differ.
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
        /// Only the newest sample of the run can become the newest of the grid bucket, so no other one gets a record.
        const RunWinner candidate = newestOfRun(source, run_begin, count);
        const Int64 candidate_timestamp = static_cast<Int64>(source.timestamps[candidate.row]);
        if (!empty() && candidate_timestamp < getRecord().timestamp)
            return;

        /// The record is written aside: the kept one is compared with it at a tie, and stays as it was if anything throws.
        const size_t size = Record::sizeInBytes(source.payloads, candidate.row);
        RecordMemory candidate_memory;
        candidate_memory.resize(size / sizeof(UInt64));
        char * const candidate_bytes = reinterpret_cast<char *>(candidate_memory.data());
        Record & candidate_record = Record::write(candidate_bytes, candidate_timestamp, source.payloads, candidate.row);
        /// Always detect reset from data if multiple samples with the same timestamp differ only in the reset hint to
        /// make the hint independent of the order of the samples.
        if (candidate.hints_differ)
            candidate_record.counter_reset_hint = static_cast<UInt8>(TimeSeriesHistogramCounterResetHint::Unknown);

        if (!empty() && candidate_timestamp == getRecord().timestamp)
        {
            /// The same payload again needs no decision, and the kept sample is decoded only for another one.
            if (candidate_record.payload() == getRecord().payload())
                return;
            AggregateFunctionTimeseriesDecodedHistograms kept;
            const size_t kept_row = kept.append(getRecord());
            const int order
                = TimeSeriesDuplicateTimestampRule::compareHistogramSamples(source.payloads, candidate.row, kept.getView(), kept_row);
            if (order == 0)
                mergeHintOfSameSample(candidate_record.counter_reset_hint);
            if (order <= 0)
                return;
        }

        record.assign(candidate_bytes, candidate_bytes + size);
    }

    void merge(const AggregateFunctionTimeseriesNewestHistogram & other)
    {
        if (other.empty())
            return;

        if (empty() || other.getRecord().timestamp > getRecord().timestamp)
        {
            record.assign(other.record);
            return;
        }

        const Record & kept_record = getRecord();
        const Record & other_record = other.getRecord();

        if (other_record.timestamp < kept_record.timestamp)
            return;

        /// The same payload in both states needs no decision, and the two samples are decoded only if they differ.
        if (other_record.payload() == kept_record.payload())
            return;

        AggregateFunctionTimeseriesDecodedHistograms samples;
        const size_t kept_row = samples.append(kept_record);
        const size_t other_row = samples.append(other_record);
        const int order = TimeSeriesDuplicateTimestampRule::compareHistogramSamples(samples.getView(), other_row, kept_row);

        if (order == 0)
            mergeHintOfSameSample(other_record.counter_reset_hint);

        if (order <= 0)
            return;

        record.assign(other.record);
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

    /// The sample of a run that the grid bucket keeps if the samples of the run are added one by one.
    struct RunWinner
    {
        size_t row;

        /// The samples of the run equal to it under `TimeSeriesDuplicateTimestampRule` have different counter reset hints.
        bool hints_differ;
    };

    static RunWinner newestOfRun(const Source & source, size_t begin, size_t count)
    {
        chassert(count > 0);

        const auto & hints = source.payloads.counter_reset_hint.getData();
        const size_t last = begin + count - 1;
        /// In the common case of a sorted run the last sample is the newest.
        RunWinner winner{.row = last, .hints_differ = false};
        for (size_t i = 1; i < count; ++i)
        {
            const size_t pos = last - i;
            if (source.timestamps[pos] < source.timestamps[winner.row])
                continue;

            const int order = (source.timestamps[pos] > source.timestamps[winner.row])
                ? 1
                : TimeSeriesDuplicateTimestampRule::compareHistogramSamples(source.payloads, pos, winner.row);
            if (order > 0)
                winner = {.row = pos, .hints_differ = false};
            else if (order == 0 && hints[pos] != hints[winner.row])
                winner.hints_differ = true;
        }
        return winner;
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
/// the tuple `(values, histograms)`, the float values where a float sample was chosen and the stored payloads where a histogram
/// was. A chosen stale histogram (the stale marker in `sum`) is written as NULL, a chosen stale float value as is.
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
