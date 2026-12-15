#include <Core/TimeSeries/TimeSeriesHistogramRecord.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Common/assert_cast.h>
#include <Common/transformEndianness.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <IO/ReadBuffer.h>
#include <IO/VarInt.h>
#include <IO/WriteBuffer.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <span>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{
    using Record = TimeSeriesHistogramRecord;
    using View = TimeSeriesHistogramPayloadColumnsView;
    using MutableView = TimeSeriesHistogramPayloadColumnsMutableView;

    /// How many bytes of a serialized record `deserialize` allocates before reading them. A bigger record grows while it is read.
    constexpr size_t MAX_BYTES_TO_RESERVE = 4096;

    /// Where the arrays of a record are, in bytes from its beginning. The arrays of 8-byte elements come first, so each array is
    /// aligned for its elements.
    struct ArrayOffsets
    {
        UInt64 positive_counts;
        UInt64 negative_counts;
        UInt64 custom_values;
        UInt64 positive_indexes;
        UInt64 negative_indexes;

        /// The end of the arrays. Zero bytes follow up to `size`.
        UInt64 end;

        /// The number of bytes of the record, a multiple of 8.
        UInt64 size;
    };

    /// The numbers of elements of a record are 32-bit, so the offsets fit 64 bits whatever they are.
    constexpr ArrayOffsets arrayOffsets(UInt64 num_positive, UInt64 num_negative, UInt64 num_custom_values)
    {
        const UInt64 positive_counts = sizeof(Record);
        const UInt64 negative_counts = positive_counts + sizeof(UInt64) * num_positive;
        const UInt64 custom_values = negative_counts + sizeof(UInt64) * num_negative;
        const UInt64 positive_indexes = custom_values + sizeof(Float64) * num_custom_values;
        const UInt64 negative_indexes = positive_indexes + sizeof(Int32) * num_positive;
        const UInt64 end = negative_indexes + sizeof(Int32) * num_negative;
        return {
            .positive_counts = positive_counts,
            .negative_counts = negative_counts,
            .custom_values = custom_values,
            .positive_indexes = positive_indexes,
            .negative_indexes = negative_indexes,
            .end = end,
            .size = (end + (alignof(Record) - 1)) & ~(alignof(Record) - 1)};
    }

    ArrayOffsets arrayOffsets(const Record & record)
    {
        return arrayOffsets(record.num_positive, record.num_negative, record.num_custom_values);
    }

    /// The flavour of a sample and the numbers of the elements of that flavour.
    struct Shape
    {
        bool is_float;
        UInt32 num_positive;
        UInt32 num_negative;
        UInt32 num_custom_values;
    };

    UInt32 checkedNumElements(size_t size)
    {
        if (size > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "A native histogram has an array of {} elements, which is too many", size);
        return static_cast<UInt32>(size);
    }

    Shape shapeOf(const View & samples, size_t row)
    {
        const bool is_float = samples.isFloatAt(row);
        const ColumnArray & positive = is_float ? samples.positive_float : samples.positive_int;
        const ColumnArray & negative = is_float ? samples.negative_float : samples.negative_int;
        return {
            .is_float = is_float,
            .num_positive = checkedNumElements(positive.getSize(row)),
            .num_negative = checkedNumElements(negative.getSize(row)),
            .num_custom_values = checkedNumElements(samples.custom_values.getSize(row))};
    }

    template <typename Count>
    void copyBuckets(const TimeSeriesHistogramBucketPairs<Count> & buckets, char * counts, char * indexes)
    {
        memcpy(counts, buckets.counts.data(), buckets.counts.size_bytes());
        memcpy(indexes, buckets.indexes.data(), buckets.indexes.size_bytes());
    }

    /// Appends the buckets of one side of a histogram as one row of `column`, an array of `Tuple(index Int32, count Count)`.
    template <typename Count>
    void insertBuckets(ColumnArray & column, std::span<const Int32> indexes, std::span<const Count> counts)
    {
        auto & pairs = assert_cast<ColumnTuple &>(column.getData());
        auto & index_data = assert_cast<ColumnInt32 &>(pairs.getColumn(TimeSeriesHistogramsColumns::getPairIndexPosition())).getData();
        auto & count_data
            = assert_cast<ColumnVector<Count> &>(pairs.getColumn(TimeSeriesHistogramsColumns::getPairCountPosition())).getData();
        index_data.insert(indexes.begin(), indexes.end());
        count_data.insert(counts.begin(), counts.end());
        column.getOffsets().push_back(index_data.size());
    }

    /// The serialized form of a record is little-endian. On a big-endian host the two functions below convert a record between
    /// that form and the byte order of the host, in either direction; on a little-endian host they change nothing.
    void swapBytesOfHeaderOnBigEndian(Record & record)
    {
        transformEndianness<std::endian::little>(record.timestamp);
        transformEndianness<std::endian::little>(record.sum);
        transformEndianness<std::endian::little>(record.zero_threshold);
        transformEndianness<std::endian::little>(record.count);
        transformEndianness<std::endian::little>(record.zero_count);
        transformEndianness<std::endian::little>(record.num_positive);
        transformEndianness<std::endian::little>(record.num_negative);
        transformEndianness<std::endian::little>(record.num_custom_values);
    }

    /// The header of `record` must be in the byte order of the host: it tells where the arrays are.
    void swapBytesOfArraysOnBigEndian(Record & record)
    {
        const ArrayOffsets offsets = arrayOffsets(record);
        char * const bytes = reinterpret_cast<char *>(&record);
        UInt64 * const counts_and_values_end = reinterpret_cast<UInt64 *>(bytes + offsets.positive_indexes);
        for (UInt64 * element = reinterpret_cast<UInt64 *>(bytes + offsets.positive_counts); element != counts_and_values_end; ++element)
            transformEndianness<std::endian::little>(*element);
        UInt32 * const indexes_end = reinterpret_cast<UInt32 *>(bytes + offsets.end);
        for (UInt32 * element = reinterpret_cast<UInt32 *>(bytes + offsets.positive_indexes); element != indexes_end; ++element)
            transformEndianness<std::endian::little>(*element);
    }
}


size_t TimeSeriesHistogramRecord::sizeInBytes(const View & samples, size_t row)
{
    const Shape shape = shapeOf(samples, row);
    return arrayOffsets(shape.num_positive, shape.num_negative, shape.num_custom_values).size;
}

TimeSeriesHistogramRecord & TimeSeriesHistogramRecord::write(char * to, Int64 timestamp_, const View & samples, size_t row)
{
    const Shape shape = shapeOf(samples, row);
    Record & record = at(to);

    record.timestamp = timestamp_;
    record.sum = samples.sum.getData()[row];
    record.zero_threshold = samples.zero_threshold.getData()[row];
    record.num_positive = shape.num_positive;
    record.num_negative = shape.num_negative;
    record.num_custom_values = shape.num_custom_values;
    record.schema = samples.schema.getData()[row];
    record.counter_reset_hint = static_cast<UInt8>(samples.counter_reset_hint.getData()[row]);
    record.is_float = shape.is_float;
    record.padding = 0;

    const ArrayOffsets offsets = arrayOffsets(record);
    if (shape.is_float)
    {
        record.count = std::bit_cast<UInt64>(samples.count_float.getData()[row]);
        record.zero_count = std::bit_cast<UInt64>(samples.zero_count_float.getData()[row]);
        copyBuckets(View::floatPairsAt(samples.positive_float, row), to + offsets.positive_counts, to + offsets.positive_indexes);
        copyBuckets(View::floatPairsAt(samples.negative_float, row), to + offsets.negative_counts, to + offsets.negative_indexes);
    }
    else
    {
        record.count = static_cast<UInt64>(samples.count_int.getData()[row]);
        record.zero_count = static_cast<UInt64>(samples.zero_count_int.getData()[row]);
        copyBuckets(View::intPairsAt(samples.positive_int, row), to + offsets.positive_counts, to + offsets.positive_indexes);
        copyBuckets(View::intPairsAt(samples.negative_int, row), to + offsets.negative_counts, to + offsets.negative_indexes);
    }

    const std::span<const Float64> custom_values = View::floatsAt(samples.custom_values, row);
    memcpy(to + offsets.custom_values, custom_values.data(), custom_values.size_bytes());

    /// Two records of one histogram have the same bytes after the timestamp only if the bytes between the arrays and the end are set.
    memset(to + offsets.end, 0, offsets.size - offsets.end);

    return record;
}

size_t TimeSeriesHistogramRecord::sizeInBytes() const
{
    return arrayOffsets(*this).size;
}

std::string_view TimeSeriesHistogramRecord::payload() const
{
    const size_t payload_offset = offsetof(TimeSeriesHistogramRecord, sum);
    return {reinterpret_cast<const char *>(this) + payload_offset, sizeInBytes() - payload_offset};
}

void TimeSeriesHistogramRecord::insertInto(const MutableView & to) const
{
    const ArrayOffsets offsets = arrayOffsets(*this);
    const char * const bytes = reinterpret_cast<const char *>(this);
    const std::span<const Int32> positive_indexes{reinterpret_cast<const Int32 *>(bytes + offsets.positive_indexes), num_positive};
    const std::span<const Int32> negative_indexes{reinterpret_cast<const Int32 *>(bytes + offsets.negative_indexes), num_negative};

    to.is_float.insertValue(is_float);
    to.counter_reset_hint.insertValue(static_cast<Int8>(counter_reset_hint));
    to.schema.insertValue(schema);
    to.zero_threshold.insertValue(zero_threshold);
    to.sum.insertValue(sum);
    if (is_float)
    {
        to.count_int.insertValue(0);
        to.zero_count_int.insertValue(0);
        to.count_float.insertValue(std::bit_cast<Float64>(count));
        to.zero_count_float.insertValue(std::bit_cast<Float64>(zero_count));
        to.positive_int.insertDefault();
        to.negative_int.insertDefault();
        insertBuckets<Float64>(
            to.positive_float, positive_indexes, {reinterpret_cast<const Float64 *>(bytes + offsets.positive_counts), num_positive});
        insertBuckets<Float64>(
            to.negative_float, negative_indexes, {reinterpret_cast<const Float64 *>(bytes + offsets.negative_counts), num_negative});
    }
    else
    {
        to.count_int.insertValue(static_cast<Int64>(count));
        to.zero_count_int.insertValue(static_cast<Int64>(zero_count));
        to.count_float.insertValue(0);
        to.zero_count_float.insertValue(0);
        insertBuckets<Int64>(
            to.positive_int, positive_indexes, {reinterpret_cast<const Int64 *>(bytes + offsets.positive_counts), num_positive});
        insertBuckets<Int64>(
            to.negative_int, negative_indexes, {reinterpret_cast<const Int64 *>(bytes + offsets.negative_counts), num_negative});
        to.positive_float.insertDefault();
        to.negative_float.insertDefault();
    }

    const std::span<const Float64> values{reinterpret_cast<const Float64 *>(bytes + offsets.custom_values), num_custom_values};
    auto & custom_values_data = assert_cast<ColumnFloat64 &>(to.custom_values.getData()).getData();
    custom_values_data.insert(values.begin(), values.end());
    to.custom_values.getOffsets().push_back(custom_values_data.size());
}

void TimeSeriesHistogramRecord::serialize(WriteBuffer & out) const
{
    const size_t size = sizeInBytes();
    writeVarUInt(size, out);

    const char * const bytes = reinterpret_cast<const char *>(this);
    if constexpr (std::endian::native == std::endian::little)
    {
        out.write(bytes, size);
    }
    else
    {
        PODArray<char> converted(bytes, bytes + size);
        Record & record = at(converted.data());
        swapBytesOfArraysOnBigEndian(record);
        swapBytesOfHeaderOnBigEndian(record);
        out.write(converted.data(), size);
    }
}

void TimeSeriesHistogramRecord::deserialize(PODArray<char> & to, ReadBuffer & in)
{
    size_t size = 0;
    readVarUInt(size, in);
    if (size < sizeof(Record))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize data: {} bytes are less than the header of a histogram", size);

    /// The size is read from the state and can't be trusted, so a big record grows while it is read: a corrupted size fails with an
    /// end-of-buffer error instead of allocating the claimed number of bytes.
    to.clear();
    to.reserve_exact(std::min(size, MAX_BYTES_TO_RESERVE));
    while (to.size() < size)
    {
        const size_t old_size = to.size();
        const size_t chunk_size = std::min(size - old_size, std::max(old_size, MAX_BYTES_TO_RESERVE));
        to.resize(old_size + chunk_size);
        in.readStrict(to.data() + old_size, chunk_size);
    }

    Record & record = at(to.data());
    swapBytesOfHeaderOnBigEndian(record);

    /// The arrays are read where the numbers of elements say they are, so these must describe exactly the bytes that were read.
    const UInt64 size_of_record = arrayOffsets(record).size;
    if (size_of_record != size)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Cannot deserialize data: {} bytes of a histogram whose arrays make it {} bytes", size, size_of_record);

    swapBytesOfArraysOnBigEndian(record);

    /// The domains of `Enum8` and `Bool` are smaller than those of the `Int8` and `UInt8` columns that store them, and the columns
    /// accept any value, so a hint or a flavour outside its type has to be rejected here.
    if (record.counter_reset_hint > static_cast<UInt8>(TimeSeriesHistogramCounterResetHint::Gauge))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Cannot deserialize data: a histogram has the counter reset hint {}", static_cast<UInt32>(record.counter_reset_hint));
    if (record.is_float > 1)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Cannot deserialize data: a histogram has the flavour {}", static_cast<UInt32>(record.is_float));
}

}
