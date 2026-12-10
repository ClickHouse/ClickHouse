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

    using ArrayOffsets = Record::ArrayOffsets;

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

    /// Writes the buckets of one side of a histogram: the counts as `Float64`, whatever `Count` is.
    template <typename Count>
    void writeBuckets(const TimeSeriesHistogramBucketPairs<Count> & buckets, char * counts, char * indexes)
    {
        Float64 * const float_counts = reinterpret_cast<Float64 *>(counts);
        for (size_t i = 0; i != buckets.counts.size(); ++i)
            float_counts[i] = static_cast<Float64>(buckets.counts[i]);
        if (!buckets.indexes.empty())
            memcpy(indexes, buckets.indexes.data(), buckets.indexes.size_bytes());
    }

    template <typename Element>
    void copyElements(std::span<const Element> elements, char * to)
    {
        /// An empty span can have no address, which `memcpy` doesn't accept.
        if (!elements.empty())
            memcpy(to, elements.data(), elements.size_bytes());
    }

    /// Appends the buckets of one side of a histogram as one row of `column`, an array of `Tuple(index Int32, count Float64)`.
    void insertBuckets(ColumnArray & column, std::span<const Int32> indexes, std::span<const Float64> counts)
    {
        auto & pairs = assert_cast<ColumnTuple &>(column.getData());
        auto & index_data = assert_cast<ColumnInt32 &>(pairs.getColumn(TimeSeriesHistogramsColumns::getPairIndexPosition())).getData();
        auto & count_data
            = assert_cast<ColumnFloat64 &>(pairs.getColumn(TimeSeriesHistogramsColumns::getPairCountPosition())).getData();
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
        const ArrayOffsets offsets = record.arrayOffsets();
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

size_t TimeSeriesHistogramRecord::sizeInBytes(const Arrays & arrays)
{
    return arrayOffsets(arrays.positive_indexes.size(), arrays.negative_indexes.size(), arrays.custom_values.size()).size;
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
    record.padding = 0;

    const ArrayOffsets offsets = record.arrayOffsets();
    if (shape.is_float)
    {
        record.count = samples.count_float.getData()[row];
        record.zero_count = samples.zero_count_float.getData()[row];
        writeBuckets(View::floatPairsAt(samples.positive_float, row), to + offsets.positive_counts, to + offsets.positive_indexes);
        writeBuckets(View::floatPairsAt(samples.negative_float, row), to + offsets.negative_counts, to + offsets.negative_indexes);
    }
    else
    {
        record.count = static_cast<Float64>(samples.count_int.getData()[row]);
        record.zero_count = static_cast<Float64>(samples.zero_count_int.getData()[row]);
        writeBuckets(View::intPairsAt(samples.positive_int, row), to + offsets.positive_counts, to + offsets.positive_indexes);
        writeBuckets(View::intPairsAt(samples.negative_int, row), to + offsets.negative_counts, to + offsets.negative_indexes);
    }

    copyElements(View::floatsAt(samples.custom_values, row), to + offsets.custom_values);

    /// Two records of one histogram have the same bytes after the timestamp only if the bytes between the arrays and the end are set.
    memset(to + offsets.end, 0, offsets.size - offsets.end);

    return record;
}

TimeSeriesHistogramRecord & TimeSeriesHistogramRecord::write(char * to, const Record & header, const Arrays & arrays)
{
    chassert(arrays.positive_indexes.size() == arrays.positive_counts.size());
    chassert(arrays.negative_indexes.size() == arrays.negative_counts.size());

    Record & record
        = writeWithUnsetBuckets(to, header, arrays.positive_indexes.size(), arrays.negative_indexes.size(), arrays.custom_values);

    const ArrayOffsets offsets = record.arrayOffsets();
    copyElements(arrays.positive_counts, to + offsets.positive_counts);
    copyElements(arrays.negative_counts, to + offsets.negative_counts);
    copyElements(arrays.positive_indexes, to + offsets.positive_indexes);
    copyElements(arrays.negative_indexes, to + offsets.negative_indexes);

    return record;
}

TimeSeriesHistogramRecord & TimeSeriesHistogramRecord::writeWithUnsetBuckets(
    char * to, const Record & header, size_t num_positive_, size_t num_negative_, std::span<const Float64> custom_values)
{
    Record & record = at(to);

    record.timestamp = header.timestamp;
    record.sum = header.sum;
    record.zero_threshold = header.zero_threshold;
    record.count = header.count;
    record.zero_count = header.zero_count;
    record.num_positive = checkedNumElements(num_positive_);
    record.num_negative = checkedNumElements(num_negative_);
    record.num_custom_values = checkedNumElements(custom_values.size());
    record.schema = header.schema;
    record.counter_reset_hint = header.counter_reset_hint;
    record.padding = 0;

    const ArrayOffsets offsets = record.arrayOffsets();
    copyElements(custom_values, to + offsets.custom_values);
    memset(to + offsets.end, 0, offsets.size - offsets.end);

    return record;
}

std::string_view TimeSeriesHistogramRecord::payload() const
{
    const size_t payload_offset = offsetof(TimeSeriesHistogramRecord, sum);
    return {reinterpret_cast<const char *>(this) + payload_offset, sizeInBytes() - payload_offset};
}

void TimeSeriesHistogramRecord::insertInto(const MutableView & to) const
{
    to.is_float.insertValue(true);
    to.counter_reset_hint.insertValue(static_cast<Int8>(counter_reset_hint));
    to.schema.insertValue(schema);
    to.zero_threshold.insertValue(zero_threshold);
    to.sum.insertValue(sum);
    to.count_int.insertValue(0);
    to.zero_count_int.insertValue(0);
    to.count_float.insertValue(count);
    to.zero_count_float.insertValue(zero_count);
    to.positive_int.insertDefault();
    to.negative_int.insertDefault();
    insertBuckets(to.positive_float, positiveIndexes(), positiveCounts());
    insertBuckets(to.negative_float, negativeIndexes(), negativeCounts());

    const std::span<const Float64> values = customValues();
    auto & custom_values_data = assert_cast<ColumnFloat64 &>(to.custom_values.getData()).getData();
    custom_values_data.insert(values.begin(), values.end());
    to.custom_values.getOffsets().push_back(custom_values_data.size());
}

void TimeSeriesHistogramRecord::shrinkBuckets(size_t new_num_positive, size_t new_num_negative)
{
    chassert((new_num_positive <= num_positive) && (new_num_negative <= num_negative));
    if ((new_num_positive == num_positive) && (new_num_negative == num_negative))
        return;

    const ArrayOffsets old_offsets = arrayOffsets();
    const ArrayOffsets new_offsets = arrayOffsets(new_num_positive, new_num_negative, num_custom_values);
    char * const bytes = reinterpret_cast<char *>(this);

    /// Every array moves towards the beginning and ends there before the old place of the next array, so the arrays are moved in
    /// their order. The counts of the positive buckets stay where they are.
    memmove(bytes + new_offsets.negative_counts, bytes + old_offsets.negative_counts, sizeof(Float64) * new_num_negative);
    memmove(bytes + new_offsets.custom_values, bytes + old_offsets.custom_values, sizeof(Float64) * num_custom_values);
    memmove(bytes + new_offsets.positive_indexes, bytes + old_offsets.positive_indexes, sizeof(Int32) * new_num_positive);
    memmove(bytes + new_offsets.negative_indexes, bytes + old_offsets.negative_indexes, sizeof(Int32) * new_num_negative);

    num_positive = static_cast<UInt32>(new_num_positive);
    num_negative = static_cast<UInt32>(new_num_negative);
    memset(bytes + new_offsets.end, 0, new_offsets.size - new_offsets.end);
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
    to.clear();
    deserializeAndAppend(to, in);
}

void TimeSeriesHistogramRecord::deserializeAndAppend(PODArray<char> & to, ReadBuffer & in)
{
    /// Every record is a multiple of 8 bytes, so the next one is aligned.
    const size_t begin = to.size();

    size_t size = 0;
    readVarUInt(size, in);
    if (size < sizeof(Record))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize data: {} bytes are less than the header of a histogram", size);

    /// The size is read from the state and can't be trusted, so a big record grows while it is read: a corrupted size fails with an
    /// end-of-buffer error instead of allocating the claimed number of bytes.
    if (begin == 0)
        to.reserve_exact(std::min(size, MAX_BYTES_TO_RESERVE));
    while (to.size() - begin < size)
    {
        const size_t read_size = to.size() - begin;
        const size_t chunk_size = std::min(size - read_size, std::max(read_size, MAX_BYTES_TO_RESERVE));
        to.resize(to.size() + chunk_size);
        in.readStrict(to.data() + begin + read_size, chunk_size);
    }

    Record & record = at(to.data() + begin);
    swapBytesOfHeaderOnBigEndian(record);

    /// The arrays are read where the numbers of elements say they are, so these must describe exactly the bytes that were read.
    const UInt64 size_of_record = record.sizeInBytes();
    if (size_of_record != size)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Cannot deserialize data: {} bytes of a histogram whose arrays make it {} bytes", size, size_of_record);

    swapBytesOfArraysOnBigEndian(record);

    /// The domain of `Enum8` is smaller than that of the `Int8` column that stores it, and the column accepts any value, so a hint
    /// outside its type has to be rejected here.
    if (record.counter_reset_hint > static_cast<UInt8>(TimeSeriesHistogramCounterResetHint::Gauge))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Cannot deserialize data: a histogram has the counter reset hint {}", static_cast<UInt32>(record.counter_reset_hint));
}

}
