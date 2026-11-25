#pragma once

#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Core/TimeSeries/TimeSeriesDuplicateTimestampRule.h>
#include <Core/TimeSeries/TimeSeriesHistogramRecord.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>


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


/// What the histogram grid buckets keeping several samples as their records (TimeSeriesHistogramRecord) share: the records are
/// kept one after another in one buffer.
namespace AggregateFunctionTimeseriesHistogramRecords
{
    using Record = TimeSeriesHistogramRecord;

    /// The memory of a record written aside, aligned for it. The records of most histograms fit into its stack memory.
    using RecordMemory = PODArrayWithStackMemory<UInt64, 1024>;

    /// Whether the sample `candidate` replaces the sample `kept` with the same timestamp by `TimeSeriesDuplicateTimestampRule`;
    /// of samples equal under the rule `kept` stays.
    inline bool replaces(const Record & candidate, const Record & kept)
    {
        /// The same payload again needs no decision, so the samples are decoded only if their payloads differ.
        if (candidate.payload() == kept.payload())
            return false;

        AggregateFunctionTimeseriesDecodedHistograms decoded;
        const size_t kept_row = decoded.append(kept);
        const size_t candidate_row = decoded.append(candidate);
        return TimeSeriesDuplicateTimestampRule::compareHistogramSamples(decoded.getView(), candidate_row, kept_row) > 0;
    }

    /// Calls `f(record)` for the records of `bytes`, in the order they are kept in.
    template <typename F>
    void forEach(const PODArray<char> & bytes, F && f)
    {
        for (size_t offset = 0; offset != bytes.size();)
        {
            const Record & record = Record::at(bytes.data() + offset);
            offset += record.sizeInBytes();
            f(record);
        }
    }

    /// Writes the records of `bytes` one by one, then a zero byte: a serialized record never starts with one.
    inline void serialize(const PODArray<char> & bytes, WriteBuffer & buf)
    {
        forEach(bytes, [&buf](const Record & record) { record.serialize(buf); });
        writeVarUInt(0, buf);
    }

    /// Reads into `bytes` what `serialize` wrote. Throws INCORRECT_DATA unless every record is safe to read; neither the order
    /// nor the number of the records is checked.
    inline void deserialize(PODArray<char> & bytes, ReadBuffer & buf)
    {
        bytes.clear();
        while (!checkChar('\0', buf))
            Record::deserializeAndAppend(bytes, buf);
    }

    /// Throws INCORRECT_DATA if the timestamp of `record`, a sample of a serialized state, is outside the closed `range` of
    /// timestamps of the type `TimestampType`.
    template <typename TimestampType, typename RangeType>
    void checkTimestampInRange(const Record & record, const RangeType & range)
    {
        /// The record keeps a 64-bit timestamp whatever the type of the timestamps is.
        const TimestampType timestamp = static_cast<TimestampType>(record.timestamp);
        if ((static_cast<Int64>(timestamp) != record.timestamp) || !range.contains(timestamp))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize data: timestamp {} of a histogram is outside its bucket's range", record.timestamp);
    }
}

}
