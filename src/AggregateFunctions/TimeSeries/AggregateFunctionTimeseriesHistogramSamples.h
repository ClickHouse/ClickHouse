#pragma once

#include <algorithm>

#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/TimeSeries/TimeSeriesHistogramRecord.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramRecords.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramSource.h>


namespace DB
{

/// The histogram grid bucket of a function reading every sample of a window (the `rate` family, see
/// `AggregateFunctionTimeseriesBase::GridBucketHistograms`): the records of the samples one after another in one buffer, in the
/// order they came in. A record is too big to move, so an add and a merge only append, and nothing sorts the records or drops
/// one of the samples at one timestamp: a reader orders the places of the records instead, unless they are in time order already.
template <typename TimestampType>
class AggregateFunctionTimeseriesHistogramSamples
{
public:
    using Source = AggregateFunctionTimeseriesHistogramSource<TimestampType>;
    using Record = TimeSeriesHistogramRecord;

    /// The buffer has no pointers into the grid bucket, so the bucket map can relocate the grid bucket with `memcpy`.
    static constexpr bool is_position_independent = true;

    [[nodiscard]] bool empty() const { return records.empty(); }

    void addMany(const Source & source, size_t run_begin, size_t count)
    {
        /// The sizes are taken first: a sample that can't be a record throws there, before the grid bucket changes.
        size_t added_bytes = 0;
        for (size_t pos = run_begin; pos != run_begin + count; ++pos)
            added_bytes += Record::sizeInBytes(source.payloads, pos);

        /// A grid bucket mostly gets one run, so its first buffer has the exact size, and only the next ones grow geometrically.
        if (records.empty())
            records.reserve_exact(added_bytes);
        else
            records.reserve(records.size() + added_bytes);

        for (size_t pos = run_begin; pos != run_begin + count; ++pos)
        {
            const size_t offset = records.size();
            const Record & record
                = Record::write(records.data() + offset, static_cast<Int64>(source.timestamps[pos]), source.payloads, pos);
            records.resize_assume_reserved(offset + record.sizeInBytes());
            noteAppended(offset, record.timestamp);
        }
    }

    void merge(const AggregateFunctionTimeseriesHistogramSamples & other)
    {
        if (other.empty())
            return;

        /// Partial states often cover disjoint time ranges in time order: then the samples stay in time order.
        const bool other_follows = empty() || (last_timestamp < Record::at(other.records.data()).timestamp);
        if (empty())
            records.assign(other.records);
        else
            records.insert(other.records.begin(), other.records.end());
        in_time_order = in_time_order && other.in_time_order && other_follows;
        last_timestamp = other.last_timestamp;
    }

    void serialize(WriteBuffer & buf) const
    {
        AggregateFunctionTimeseriesHistogramRecords::serialize(records, buf);
    }

    void deserialize(ReadBuffer & buf)
    {
        AggregateFunctionTimeseriesHistogramRecords::deserialize(records, buf);

        /// The order of the samples of a serialized state is not trusted: it is found here.
        in_time_order = true;
        size_t offset = 0;
        AggregateFunctionTimeseriesHistogramRecords::forEach(records, [&](const Record & record)
        {
            noteAppended(offset, record.timestamp);
            offset += record.sizeInBytes();
        });
    }

    /// Throws if the timestamp of a sample is outside the closed range.
    template <typename RangeType>
    void checkTimestampsInRange(const RangeType & range) const
    {
        AggregateFunctionTimeseriesHistogramRecords::forEach(records, [&range](const Record & record)
        {
            AggregateFunctionTimeseriesHistogramRecords::checkTimestampInRange<TimestampType>(record, range);
        });
    }

    /// Calls `f(record)` for the samples in time order, one sample per timestamp: of the samples at one timestamp the one
    /// `TimeSeriesDuplicateTimestampRule` prefers. The records are the ones of the grid bucket, which doesn't change.
    template <typename F>
    void forEachSample(F && f) const
    {
        if (in_time_order) [[likely]]
        {
            AggregateFunctionTimeseriesHistogramRecords::forEach(records, f);
            return;
        }

        /// The places of the records are put in time order instead of the records.
        VectorWithMemoryTracking<Place> places;
        VectorWithMemoryTracking<size_t> run_ends;
        AggregateFunctionTimeseriesHistogramRecords::forEach(records, [&](const Record & record)
        {
            if (!places.empty() && !(places.back().timestamp < record.timestamp))
                run_ends.push_back(places.size());
            places.push_back({record.timestamp, &record});
        });
        run_ends.push_back(places.size());
        mergeRuns(places, run_ends);

        for (size_t begin = 0; begin != places.size();)
        {
            const Record * kept = places[begin].record;
            size_t end = begin + 1;
            for (; end != places.size() && places[end].timestamp == places[begin].timestamp; ++end)
            {
                if (AggregateFunctionTimeseriesHistogramRecords::replaces(*places[end].record, *kept))
                    kept = places[end].record;
            }

            f(*kept);
            begin = end;
        }
    }

private:
    /// A record of the buffer.
    struct Place
    {
        Int64 timestamp;
        const Record * record;
    };

    /// Keeps `in_time_order` and `last_timestamp` after the record at `offset`, the last one, was appended.
    void noteAppended(size_t offset, Int64 timestamp)
    {
        /// Two samples at one timestamp are not in order either: a reader takes one of them.
        if (offset != 0 && !(last_timestamp < timestamp))
            in_time_order = false;
        last_timestamp = timestamp;
    }

    /// Puts `places` in time order. They are runs in time order one after another, which end at `run_ends`: a grid bucket merged of
    /// a few states has a few long runs, so the runs are merged.
    static void mergeRuns(VectorWithMemoryTracking<Place> & places, VectorWithMemoryTracking<size_t> & run_ends)
    {
        const auto earlier = [](const Place & lhs, const Place & rhs) { return lhs.timestamp < rhs.timestamp; };
        VectorWithMemoryTracking<Place> merged(places.size());
        while (run_ends.size() > 1)
        {
            /// Every two adjacent runs become one.
            size_t num_merged_runs = 0;
            size_t begin = 0;
            for (size_t run = 0; run < run_ends.size(); run += 2)
            {
                const size_t middle = run_ends[run];
                const size_t end = (run + 1 < run_ends.size()) ? run_ends[run + 1] : middle;
                std::merge(places.begin() + begin, places.begin() + middle, places.begin() + middle, places.begin() + end,
                    merged.begin() + begin, earlier);
                run_ends[num_merged_runs++] = end;
                begin = end;
            }
            run_ends.resize(num_merged_runs);
            places.swap(merged);
        }
    }

    /// The records of the samples, in the order they came in.
    PODArray<char> records;

    /// Whether the records are in time order with one sample per timestamp, so that they are read as they are.
    bool in_time_order = true;

    /// The timestamp of the last record of the buffer.
    Int64 last_timestamp = 0;
};

}
