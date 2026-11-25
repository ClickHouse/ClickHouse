#pragma once

#include <cstring>
#include <optional>

#include <Common/PODArray.h>
#include <Core/TimeSeries/TimeSeriesHistogramRecord.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramRecords.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramSource.h>


namespace DB
{

/// The histogram grid bucket of a function reading only the two newest samples of a window (the `irate` family, see
/// `AggregateFunctionTimeseriesBase::GridBucketHistograms`): the records of the two newest samples of the grid bucket, the older
/// one first, with one sample per timestamp, the one `AggregateFunctionTimeseriesHistogramSamples` would give. The grid bucket
/// holds the same two samples whatever the order of the adds and the merges is, up to their counter reset hints.
template <typename TimestampType>
class AggregateFunctionTimeseriesHistogramLast2Samples
{
public:
    using Source = AggregateFunctionTimeseriesHistogramSource<TimestampType>;
    using Record = TimeSeriesHistogramRecord;

    /// The buffer has no pointers into the grid bucket, so the bucket map can relocate the grid bucket with `memcpy`.
    static constexpr bool is_position_independent = true;

    [[nodiscard]] bool empty() const { return records.empty(); }

    void addMany(const Source & source, size_t run_begin, size_t count)
    {
        const size_t run_end = run_begin + count;
        /// Only the samples at the two newest timestamps of the run can stay, so no other one gets a record.
        const TimestampType oldest_to_take = oldestTimestampToTake(source.timestamps + run_begin, count);

        if (records.empty())
        {
            /// A grid bucket mostly gets one run in time order, so its first buffer has the exact size of what stays of that run.
            size_t bytes = 0;
            for (size_t pos = run_begin; pos != run_end; ++pos)
            {
                if (!(source.timestamps[pos] < oldest_to_take))
                    bytes += Record::sizeInBytes(source.payloads, pos);
            }
            records.reserve_exact(bytes);
        }

        for (size_t pos = run_begin; pos != run_end; ++pos)
        {
            if (!(source.timestamps[pos] < oldest_to_take))
                addSample(source, pos);
        }
    }

    void merge(const AggregateFunctionTimeseriesHistogramLast2Samples & other)
    {
        if (empty())
        {
            records.assign(other.records);
            return;
        }
        other.forEachSample([this](const Record & sample) { insertRecord(sample); });
    }

    void serialize(WriteBuffer & buf) const
    {
        AggregateFunctionTimeseriesHistogramRecords::serialize(records, buf);
    }

    void deserialize(ReadBuffer & buf)
    {
        AggregateFunctionTimeseriesHistogramRecords::deserialize(records, buf);
        if (holdsTwoNewest())
            return;

        /// Neither the number nor the order of the samples of a serialized state is trusted: they are taken one by one, as a merge
        /// takes them.
        PODArray<char> serialized;
        serialized.swap(records);
        AggregateFunctionTimeseriesHistogramRecords::forEach(serialized, [this](const Record & sample) { insertRecord(sample); });
    }

    /// Throws if the timestamp of a sample is outside the closed range.
    template <typename RangeType>
    void checkTimestampsInRange(const RangeType & range) const
    {
        forEachSample([&range](const Record & sample)
        {
            AggregateFunctionTimeseriesHistogramRecords::checkTimestampInRange<TimestampType>(sample, range);
        });
    }

    /// Calls `f(record)` for the samples, in time order. The records are the ones of the grid bucket.
    template <typename F>
    void forEachSample(F && f) const
    {
        AggregateFunctionTimeseriesHistogramRecords::forEach(records, f);
    }

private:
    /// The samples of the grid bucket: `newest` is null if there is none, `older` if there are fewer than two.
    struct Kept
    {
        const Record * older = nullptr;
        const Record * newest = nullptr;
    };

    [[nodiscard]] Kept getKept() const
    {
        if (records.empty())
            return {.older = nullptr, .newest = nullptr};
        const Record & first = Record::at(records.data());
        const size_t first_size = first.sizeInBytes();
        if (first_size == records.size())
            return {.older = nullptr, .newest = &first};
        return {.older = &first, .newest = &Record::at(records.data() + first_size)};
    }

    /// Whether the buffer, read from a serialized state, is the one of a grid bucket: at most two samples in time order.
    [[nodiscard]] bool holdsTwoNewest() const
    {
        const Kept kept = getKept();
        if (!kept.older)
            return true;
        return (kept.older->sizeInBytes() + kept.newest->sizeInBytes() == records.size())
            && (kept.older->timestamp < kept.newest->timestamp);
    }

    /// The oldest timestamp with which a sample of a run can be one of its two newest ones: the second newest timestamp of the run,
    /// or its only one.
    static TimestampType oldestTimestampToTake(const TimestampType * timestamps, size_t count)
    {
        chassert(count > 0);

        if (count == 1)
            return timestamps[0];

        TimestampType newest = timestamps[count - 1];
        TimestampType second_newest = timestamps[count - 2];
        size_t i = 3;
        for (; i <= count && second_newest == newest; ++i)
            second_newest = timestamps[count - i];

        if (newest < second_newest)
            std::swap(newest, second_newest);

        for (; i <= count; ++i)
        {
            const TimestampType timestamp = timestamps[count - i];
            if (newest < timestamp)
            {
                second_newest = newest;
                newest = timestamp;
            }
            else if (timestamp < newest && (timestamp > second_newest))
            {
                second_newest = timestamp;
            }
        }

        return second_newest;
    }

    void addSample(const Source & source, size_t pos)
    {
        const Int64 timestamp = static_cast<Int64>(source.timestamps[pos]);
        const Kept kept = getKept();
        if (kept.older && timestamp < kept.older->timestamp)
            return;

        const size_t size = Record::sizeInBytes(source.payloads, pos);
        if (!kept.newest || kept.newest->timestamp < timestamp)
        {
            /// The common case, samples in time order: the record is written where it stays, after the one that was the newest.
            const size_t older_size = kept.older ? kept.older->sizeInBytes() : 0;
            /// Allocated first: the grid bucket stays as it was if that throws.
            records.reserve(records.size() - older_size + size);
            removeBytes(0, older_size);
            Record::write(records.data() + records.size(), timestamp, source.payloads, pos);
            records.resize_assume_reserved(records.size() + size);
            return;
        }

        /// Another sample is compared with the kept ones, so its record is written aside.
        AggregateFunctionTimeseriesHistogramRecords::RecordMemory memory;
        memory.resize(size / sizeof(UInt64));
        insertRecord(Record::write(reinterpret_cast<char *>(memory.data()), timestamp, source.payloads, pos));
    }

    /// Takes `candidate`, a sample outside the buffer: it stays if it is one of the two newest samples with it.
    void insertRecord(const Record & candidate)
    {
        const Kept kept = getKept();
        const size_t older_size = kept.older ? kept.older->sizeInBytes() : 0;

        if (kept.older && !(kept.older->timestamp < candidate.timestamp))
        {
            if (kept.older->timestamp == candidate.timestamp)
                chooseOfDuplicates(0, candidate);
            return;
        }

        if (!kept.newest || kept.newest->timestamp < candidate.timestamp)
        {
            /// The newest sample now: the one that was the newest becomes the older one.
            records.reserve(records.size() - older_size + candidate.sizeInBytes());
            removeBytes(0, older_size);
            putRecord(records.size(), 0, candidate);
        }
        else if (kept.newest->timestamp == candidate.timestamp)
        {
            chooseOfDuplicates(older_size, candidate);
        }
        else
        {
            /// The sample before the newest one now.
            putRecord(0, older_size, candidate);
        }
    }

    /// Keeps `candidate` or the kept sample at `offset`, which has its timestamp.
    void chooseOfDuplicates(size_t offset, const Record & candidate)
    {
        const Record & kept = Record::at(records.data() + offset);
        if (AggregateFunctionTimeseriesHistogramRecords::replaces(candidate, kept))
            putRecord(offset, kept.sizeInBytes(), candidate);
    }

    void removeBytes(size_t offset, size_t size)
    {
        if (size == 0)
            return;
        char * const place = records.data() + offset;
        memmove(place, place + size, records.size() - offset - size);
        records.resize_assume_reserved(records.size() - size);
    }

    /// Replaces the `old_size` bytes at `offset`, a record or nothing, with a copy of `record`, a record outside the buffer.
    void putRecord(size_t offset, size_t old_size, const Record & record)
    {
        const size_t new_size = record.sizeInBytes();
        const size_t tail_size = records.size() - offset - old_size;
        /// Allocated first: the grid bucket stays as it was if that throws.
        records.reserve(records.size() - old_size + new_size);
        char * const place = records.data() + offset;
        memmove(place + new_size, place + old_size, tail_size);
        memcpy(place, &record, new_size);
        records.resize_assume_reserved(offset + new_size + tail_size);
    }

    /// The records of the samples, at most two: the older one, then the newest one.
    PODArray<char> records;
};

}
