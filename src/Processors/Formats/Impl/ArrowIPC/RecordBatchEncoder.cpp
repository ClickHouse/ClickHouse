#include <Processors/Formats/Impl/ArrowIPC/RecordBatchEncoder.h>

#if USE_ARROW

#include <Processors/Formats/Impl/ArrowBatchRowLimit.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <IO/NetUtils.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteBufferFromVector.h>
#include <Processors/Formats/Impl/ArrowOpaqueColumn.h>
#include <Core/UUID.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <optional>

namespace DB
{
namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int DECIMAL_OVERFLOW;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}
}

namespace DB::ArrowIPC
{

namespace
{

/// The writer splits an oversized chunk across batches, so normally only a single row too large on its own
/// gets here; it is also the backstop for a shape the row limit does not cover, such as a `LowCardinality`
/// dictionary exceeding one buffer.
[[noreturn]] void throwValueDoesNotFitArrowBuffer(Int64 bytes)
{
    throw Exception(
        ErrorCodes::TOO_LARGE_ARRAY_SIZE,
        "Cannot write {} bytes of string data to Arrow IPC: `Utf8`/`Binary` offsets are 32-bit, so one record "
        "batch cannot hold more than {} bytes",
        bytes, MAX_ARROW_BUFFER_SIZE);
}


/// Pack one bit per input byte into `out` (size (num_rows + 7) / 8, zero-initialised by the caller):
/// bit = 1 where the byte is non-zero, optionally inverted. Arrow validity uses invert = true (1 = not-null),
/// Bool uses invert = false. Processes 64 bytes per step via `bytes64MaskToBits64Mask`, scalar for the tail.
void packBytesToBits(const UInt8 * bytes, size_t num_rows, char * out, bool invert)
{
    auto * bits = reinterpret_cast<UInt8 *>(out);
    const UInt64 flip = invert ? ~UInt64(0) : 0;
    size_t i = 0;
    for (; i + 64 <= num_rows; i += 64)
    {
        /// `word` holds row i+0 in its least significant bit; store little-endian so the byte covering rows
        /// i..i+7 lands at bits[i/8] on both little- and big-endian hosts.
        const UInt64 word = bytes64MaskToBits64Mask(bytes + i) ^ flip;
        const UInt64 le = DB::toLittleEndian(word);
        memcpy(bits + i / 8, &le, sizeof(le));
    }
    for (; i < num_rows; ++i)
    {
        if ((bytes[i] != 0) != invert)
            bits[i >> 3] |= static_cast<UInt8>(1) << (i & 7);
    }
}

}

void RecordBatchEncoder::appendBuffer(const void * data, size_t length)
{
    while (body.size() % 8 != 0)
        body.push_back('\0');
    const size_t offset = body.size();
    buffers.emplace_back(static_cast<Int64>(offset), static_cast<Int64>(length));
    if (length > 0)
    {
        body.resize(offset + length);
        memcpy(body.data() + offset, data, length);
    }
}

void RecordBatchEncoder::appendEmptyBuffer()
{
    while (body.size() % 8 != 0)
        body.push_back('\0');
    buffers.emplace_back(static_cast<Int64>(body.size()), 0);
}

Int64 RecordBatchEncoder::appendValidity(const IColumn * null_map_column, size_t begin, size_t end)
{
    if (!null_map_column)
    {
        /// Non-nullable: emit a zero-length validity buffer (the slot still exists in the layout).
        appendEmptyBuffer();
        return 0;
    }

    const size_t num_rows = end - begin;
    const auto & null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();
    PODArray<char> bitmap((num_rows + 7) / 8, 0);
    packBytesToBits(null_map.data() + begin, num_rows, bitmap.data(), /*invert=*/true); /// Arrow validity bit: 1 = valid.
    appendBuffer(bitmap.data(), bitmap.size());
    return countBytesInFilter(null_map.data(), begin, end);
}

void RecordBatchEncoder::appendOffsets(IColumn::OffsetsView ch_offsets, size_t begin, size_t end)
{
    const size_t num_rows = end - begin;
    const UInt64 base = ch_offsets[static_cast<ssize_t>(begin) - 1];
    PODArray<Int32> arrow_offsets(num_rows + 1);
    arrow_offsets[0] = 0;
    for (size_t i = 0; i < num_rows; ++i)
    {
        const UInt64 offset = ch_offsets[begin + i] - base;
        /// The row limit bounds the element count of `Array`/`Map` exactly, so only a row too large on its
        /// own gets here.
        if (offset > MAX_ARROW_BUFFER_SIZE)
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Cannot write a row of {} elements to Arrow IPC: `List` offsets are 32-bit, so a single row "
                "cannot hold more than {} elements",
                offset, MAX_ARROW_BUFFER_SIZE);
        arrow_offsets[i + 1] = static_cast<Int32>(offset);
    }
    appendBuffer(arrow_offsets.data(), (num_rows + 1) * sizeof(Int32));
}

namespace
{

/// Appends a fixed-width column's contiguous data straight into the body (a single copy, no temporary).
template <typename Col>
void appendFixedWidth(RecordBatchEncoder & self, const IColumn & column, size_t begin, size_t end)
{
    using V = typename Col::ValueType;
    const auto & data = assert_cast<const Col &>(column).getData();
    self.appendBuffer(data.data() + begin, (end - begin) * sizeof(V));
}

int arrowTimeUnitForScale(UInt32 scale)
{
    if (scale == 0)
        return flatbuf::TimeUnit_SECOND;
    if (scale <= 3)
        return flatbuf::TimeUnit_MILLISECOND;
    if (scale <= 6)
        return flatbuf::TimeUnit_MICROSECOND;
    return flatbuf::TimeUnit_NANOSECOND;
}

/// Number of raw column units in one day for a `Time`/`Time64(scale)` column (86400 * 10^scale).
/// Arrow time32/time64 values are a time of day and must lie in [0, units_per_day).
Int64 timeUnitsPerDay(UInt32 scale)
{
    Int64 units_per_day = 86400;
    for (UInt32 i = 0; i < scale; ++i)
        units_per_day *= 10;
    return units_per_day;
}

[[noreturn]] void throwArrowTimeOutOfRange(Int64 value, Int64 units_per_day)
{
    throw Exception(
        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
        "Cannot convert value {} to an Arrow time type: it is outside the valid time-of-day range [0, {}). "
        "Arrow time types represent a time of day, so negative or >= 24h ClickHouse Time/Time64 values cannot be represented.",
        value,
        units_per_day);
}

}

void RecordBatchEncoder::encodeValues(
    const IColumn & column, const DataTypePtr & type, size_t begin, size_t end, const IColumn * null_map_column)
{
    const WhichDataType which(type);
    const size_t num_rows = end - begin;

    if (isBool(type))
    {
        /// Pack the 0/1 UInt8 column into an Arrow bit-packed boolean buffer.
        const auto & data = assert_cast<const ColumnUInt8 &>(column).getData();
        PODArray<char> bitmap((num_rows + 7) / 8, 0);
        packBytesToBits(data.data() + begin, num_rows, bitmap.data(), /*invert=*/false);
        appendBuffer(bitmap.data(), bitmap.size());
        return;
    }

    switch (which.idx)
    {
        case TypeIndex::UInt8: appendFixedWidth<ColumnUInt8>(*this, column, begin, end); return;
        case TypeIndex::UInt16: appendFixedWidth<ColumnUInt16>(*this, column, begin, end); return;
        case TypeIndex::UInt32: appendFixedWidth<ColumnUInt32>(*this, column, begin, end); return;
        case TypeIndex::UInt64: appendFixedWidth<ColumnUInt64>(*this, column, begin, end); return;
        case TypeIndex::Int8: appendFixedWidth<ColumnInt8>(*this, column, begin, end); return;
        case TypeIndex::Enum8: appendFixedWidth<ColumnInt8>(*this, column, begin, end); return;
        case TypeIndex::Int16: appendFixedWidth<ColumnInt16>(*this, column, begin, end); return;
        case TypeIndex::Enum16: appendFixedWidth<ColumnInt16>(*this, column, begin, end); return;
        case TypeIndex::Int32: appendFixedWidth<ColumnInt32>(*this, column, begin, end); return;
        case TypeIndex::Int64: appendFixedWidth<ColumnInt64>(*this, column, begin, end); return;
        case TypeIndex::Float32: appendFixedWidth<ColumnFloat32>(*this, column, begin, end); return;
        case TypeIndex::Float64: appendFixedWidth<ColumnFloat64>(*this, column, begin, end); return;
        case TypeIndex::Date32: appendFixedWidth<ColumnInt32>(*this, column, begin, end); return;
        case TypeIndex::DateTime:
        {
            if (!settings.arrow.output_datetime_as_timestamp)
            {
                appendFixedWidth<ColumnUInt32>(*this, column, begin, end);
                return;
            }
            /// A timestamp in seconds is 64-bit.
            const auto & data = assert_cast<const ColumnUInt32 &>(column).getData();
            PODArray<Int64> timestamps(end - begin);
            for (size_t i = begin; i < end; ++i)
                timestamps[i - begin] = data[i];
            appendBuffer(timestamps.data(), timestamps.size() * sizeof(Int64));
            return;
        }
        case TypeIndex::Date:
        {
            if (settings.arrow.output_date_as_uint16)
            {
                /// Backwards-compatible mode: write Date as a plain uint16.
                appendFixedWidth<ColumnUInt16>(*this, column, begin, end);
                return;
            }
            /// Date is UInt16 days; widen to Int32 to match Arrow date32.
            const auto & data = assert_cast<const ColumnUInt16 &>(column).getData();
            PODArray<Int32> widened(num_rows);
            for (size_t i = 0; i < num_rows; ++i)
                widened[i] = static_cast<Int32>(data[begin + i]);
            appendBuffer(widened.data(), num_rows * sizeof(Int32));
            return;
        }
        case TypeIndex::DateTime64:
        {
            const UInt32 scale = assert_cast<const DataTypeDateTime64 &>(*type).getScale();
            const UInt32 target_scale = static_cast<UInt32>(arrowTimeUnitForScale(scale)) * 3;
            Int64 factor = 1;
            for (UInt32 i = scale; i < target_scale; ++i)
                factor *= 10;
            const auto & data = assert_cast<const ColumnDecimal<DateTime64> &>(column).getData();
            std::optional<NullMapView> null_map;
            if (null_map_column)
                null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();
            PODArray<Int64> values(num_rows);
            for (size_t i = 0; i < num_rows; ++i)
            {
                /// A null row carries an arbitrary nested value that the validity bitmap already masks as
                /// NULL; do not rescale it (matching the Apache Arrow writer), so junk in a NULL row cannot
                /// raise DECIMAL_OVERFLOW for a value that is emitted as NULL anyway.
                if (null_map && (*null_map)[begin + i])
                {
                    values[i] = 0;
                    continue;
                }
                /// Widening to a coarser Arrow unit multiplies the value; guard against silent wraparound,
                /// matching the Apache Arrow writer which raises `DECIMAL_OVERFLOW` for the same case.
                if (common::mulOverflow(data[begin + i].value, factor, values[i]))
                    throw Exception(
                        ErrorCodes::DECIMAL_OVERFLOW, "Decimal value is too large to convert to the Arrow timestamp scale");
            }
            appendBuffer(values.data(), num_rows * sizeof(Int64));
            return;
        }
        case TypeIndex::Time:
        {
            /// ClickHouse `Time` is seconds-of-day stored as Int32 → Arrow `time32[s]` (4-byte values).
            /// Arrow `time32[s]` represents a time of day in [0, 86400); reject negative or >= 24h values
            /// instead of writing out-of-spec Arrow data. A null row carries an arbitrary value masked by
            /// the validity bitmap, so skip it.
            const auto & data = assert_cast<const ColumnInt32 &>(column).getData();
            std::optional<NullMapView> null_map;
            if (null_map_column)
                null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();
            for (size_t i = 0; i < num_rows; ++i)
            {
                if (null_map && (*null_map)[begin + i])
                    continue;
                if (data[begin + i] < 0 || data[begin + i] >= 86400)
                    throwArrowTimeOutOfRange(data[begin + i], 86400);
            }
            appendFixedWidth<ColumnInt32>(*this, column, begin, end);
            return;
        }
        case TypeIndex::Time64:
        {
            /// `Time64(scale)` → Arrow `time32` (scale <= 3) or `time64`, rescaling the value up to the
            /// Arrow unit's scale, mirroring the library writer (`fillArrowArrayWithTime64ColumnData`).
            const UInt32 scale = assert_cast<const DataTypeTime64 &>(*type).getScale();
            const int unit = arrowTimeUnitForScale(scale);
            const UInt32 target_scale = static_cast<UInt32>(unit) * 3;
            Int64 factor = 1;
            for (UInt32 i = scale; i < target_scale; ++i)
                factor *= 10;
            /// Validate the raw value (in the column's own scale) against the valid time-of-day range
            /// [0, 86400 * 10^scale) before rescaling, so out-of-range inputs report a consistent
            /// VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE instead of writing invalid Arrow data.
            const Int64 source_units_per_day = timeUnitsPerDay(scale);
            const bool to_time32 = (unit == flatbuf::TimeUnit_SECOND || unit == flatbuf::TimeUnit_MILLISECOND);
            const auto & data = assert_cast<const ColumnDecimal<Time64> &>(column).getData();
            std::optional<NullMapView> null_map;
            if (null_map_column)
                null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();
            if (to_time32)
            {
                PODArray<Int32> values(num_rows);
                for (size_t i = 0; i < num_rows; ++i)
                {
                    /// A null row's arbitrary value is masked by the validity bitmap; do not rescale or
                    /// range-check it (matching the library writer's `AppendNull`).
                    if (null_map && (*null_map)[begin + i])
                    {
                        values[i] = 0;
                        continue;
                    }
                    Int64 value = data[begin + i].value;
                    if (value < 0 || value >= source_units_per_day)
                        throwArrowTimeOutOfRange(value, source_units_per_day);
                    if (common::mulOverflow(value, factor, value)
                        || value > std::numeric_limits<Int32>::max() || value < std::numeric_limits<Int32>::min())
                        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow");
                    values[i] = static_cast<Int32>(value);
                }
                appendBuffer(values.data(), num_rows * sizeof(Int32));
            }
            else
            {
                PODArray<Int64> values(num_rows);
                for (size_t i = 0; i < num_rows; ++i)
                {
                    if (null_map && (*null_map)[begin + i])
                    {
                        values[i] = 0;
                        continue;
                    }
                    if (data[begin + i].value < 0 || data[begin + i].value >= source_units_per_day)
                        throwArrowTimeOutOfRange(data[begin + i].value, source_units_per_day);
                    if (common::mulOverflow(data[begin + i].value, factor, values[i]))
                        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow");
                }
                appendBuffer(values.data(), num_rows * sizeof(Int64));
            }
            return;
        }
        case TypeIndex::Decimal32: case TypeIndex::Decimal64: case TypeIndex::Decimal128: case TypeIndex::Decimal256:
        {
            const size_t arrow_width = which.idx == TypeIndex::Decimal256 ? 32 : 16;
            /// Every byte of every slot is written below (value bytes + sign extension), so no zero-init.
            PODArray<char> out(num_rows * arrow_width);
            auto emit = [&](const auto & col)
            {
                using ValueType = typename std::decay_t<decltype(col)>::ValueType;
                const size_t ch_width = sizeof(ValueType);
                const auto & data = col.getData();
                for (size_t i = 0; i < num_rows; ++i)
                {
                    const char * src = reinterpret_cast<const char *>(&data[begin + i]);
                    char * dst = out.data() + i * arrow_width;
                    memcpy(dst, src, ch_width);
                    /// Sign-extend to the wider Arrow representation (little-endian two's complement).
                    const char sign = (src[ch_width - 1] & static_cast<char>(0x80)) ? static_cast<char>(0xFF) : 0;
                    memset(dst + ch_width, sign, arrow_width - ch_width);
                }
            };
            switch (which.idx)
            {
                case TypeIndex::Decimal32: emit(assert_cast<const ColumnDecimal<Decimal32> &>(column)); break;
                case TypeIndex::Decimal64: emit(assert_cast<const ColumnDecimal<Decimal64> &>(column)); break;
                case TypeIndex::Decimal128: emit(assert_cast<const ColumnDecimal<Decimal128> &>(column)); break;
                default: emit(assert_cast<const ColumnDecimal<Decimal256> &>(column)); break;
            }
            appendBuffer(out.data(), out.size());
            return;
        }
        case TypeIndex::String:
        {
            const auto & cs = assert_cast<const ColumnString &>(column);
            const auto & chars = cs.getChars();
            const auto & offs = cs.getOffsets();
            std::optional<NullMapView> null_map;
            if (null_map_column)
                null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();
            /// ClickHouse ColumnString stores no trailing '\0', so the offsets rebased against the row
            /// before the range already are the Arrow ones.
            const UInt64 base = offs[static_cast<ssize_t>(begin) - 1];
            const UInt64 total_bytes = offs[static_cast<ssize_t>(end) - 1] - base;
            PODArray<Int32> arrow_offsets(num_rows + 1);
            arrow_offsets[0] = 0;

            if (!null_map)
            {
                /// The bytes of the whole range are contiguous, so no full-size temporary is needed.
                if (total_bytes > MAX_ARROW_BUFFER_SIZE)
                    throwValueDoesNotFitArrowBuffer(static_cast<Int64>(total_bytes));
                for (size_t i = 0; i < num_rows; ++i)
                    arrow_offsets[i + 1] = static_cast<Int32>(offs[begin + i] - base);
                appendBuffer(arrow_offsets.data(), (num_rows + 1) * sizeof(Int32));
                appendBuffer(chars.data() + base, total_bytes);
                return;
            }

            PODArray<char> data;
            data.reserve(total_bytes); /// An upper bound: null rows contribute nothing.
            Int64 cur = 0;
            for (size_t i = 0; i < num_rows; ++i)
            {
                /// A null row carries an arbitrary nested value that the validity bitmap already masks as
                /// NULL; emit a zero-length slot for it (matching the Apache Arrow writer's `AppendNull`)
                /// so the bytes of a logically-NULL row never reach the IPC body.
                if (!(*null_map)[begin + i])
                {
                    const size_t start = offs[static_cast<ssize_t>(begin + i) - 1];
                    const size_t len = offs[begin + i] - start;
                    cur += static_cast<Int64>(len);
                    if (static_cast<UInt64>(cur) > MAX_ARROW_BUFFER_SIZE)
                        throwValueDoesNotFitArrowBuffer(cur);
                    const size_t old = data.size();
                    data.resize(old + len);
                    if (len)
                        memcpy(data.data() + old, &chars[start], len);
                }
                arrow_offsets[i + 1] = static_cast<Int32>(cur);
            }
            appendBuffer(arrow_offsets.data(), (num_rows + 1) * sizeof(Int32));
            appendBuffer(data.data(), data.size());
            return;
        }
        case TypeIndex::FixedString:
        {
            const auto & cfs = assert_cast<const ColumnFixedString &>(column);
            if (settings.arrow.output_fixed_string_as_fixed_byte_array)
            {
                appendBuffer(cfs.getChars().data() + begin * cfs.getN(), num_rows * cfs.getN());
                return;
            }
            /// `output_fixed_string_as_fixed_byte_array = 0`: the schema advertises a variable-width
            /// Utf8/Binary, so emit the int32 offsets buffer (each non-null row is exactly N bytes) and the
            /// data buffer, instead of a single fixed-width values buffer.
            const size_t n = cfs.getN();
            const auto & chars = cfs.getChars();
            std::optional<NullMapView> null_map;
            if (null_map_column)
                null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();
            PODArray<Int32> arrow_offsets(num_rows + 1);
            arrow_offsets[0] = 0;
            if (!null_map)
            {
                /// No null map: every row contributes exactly N bytes, so the offsets are regular and the
                /// nested buffer can be copied in one shot.
                for (size_t i = 0; i < num_rows; ++i)
                {
                    const UInt64 slot_end = static_cast<UInt64>(i + 1) * n;
                    if (slot_end > MAX_ARROW_BUFFER_SIZE)
                        throwValueDoesNotFitArrowBuffer(static_cast<Int64>(slot_end));
                    arrow_offsets[i + 1] = static_cast<Int32>(slot_end);
                }
                appendBuffer(arrow_offsets.data(), (num_rows + 1) * sizeof(Int32));
                appendBuffer(chars.data() + begin * n, num_rows * n);
                return;
            }
            /// A null row carries an arbitrary nested value that the validity bitmap already masks as NULL;
            /// emit a zero-length slot for it (matching the Apache Arrow writer's `AppendNull`, and the
            /// `String` path above) so the bytes of a logically-NULL row never reach the IPC body.
            PODArray<char> data;
            Int64 cur = 0;
            for (size_t i = 0; i < num_rows; ++i)
            {
                if (!(*null_map)[begin + i])
                {
                    cur += static_cast<Int64>(n);
                    if (static_cast<UInt64>(cur) > MAX_ARROW_BUFFER_SIZE)
                        throwValueDoesNotFitArrowBuffer(cur);
                    const size_t old = data.size();
                    data.resize(old + n);
                    if (n)
                        memcpy(data.data() + old, &chars[(begin + i) * n], n);
                }
                arrow_offsets[i + 1] = static_cast<Int32>(cur);
            }
            appendBuffer(arrow_offsets.data(), (num_rows + 1) * sizeof(Int32));
            appendBuffer(data.data(), data.size());
            return;
        }
        case TypeIndex::IPv4: appendFixedWidth<ColumnVector<IPv4>>(*this, column, begin, end); return;
        case TypeIndex::Int128: appendFixedWidth<ColumnVector<Int128>>(*this, column, begin, end); return;
        case TypeIndex::UInt128: appendFixedWidth<ColumnVector<UInt128>>(*this, column, begin, end); return;
        case TypeIndex::Int256: appendFixedWidth<ColumnVector<Int256>>(*this, column, begin, end); return;
        case TypeIndex::UInt256: appendFixedWidth<ColumnVector<UInt256>>(*this, column, begin, end); return;
        case TypeIndex::Int512: appendFixedWidth<ColumnVector<Int512>>(*this, column, begin, end); return;
        case TypeIndex::UInt512: appendFixedWidth<ColumnVector<UInt512>>(*this, column, begin, end); return;
        case TypeIndex::IPv6: appendFixedWidth<ColumnVector<IPv6>>(*this, column, begin, end); return;
        case TypeIndex::Interval: appendFixedWidth<ColumnVector<Int64>>(*this, column, begin, end); return;
        case TypeIndex::UUID:
        case TypeIndex::UUID2:
        {
            /// fixed_size_binary(16) with the two 64-bit halves byte-reversed, matching the library writer.
            /// UUID2 stores the two 64-bit halves in the opposite order, so swap them first to emit the same
            /// canonical bytes as UUID for the same textual value.
            const bool is_uuid2 = which.idx == TypeIndex::UUID2;
            const auto & data = assert_cast<const ColumnVector<UUID> &>(column).getData();
            PODArray<char> out(num_rows * 16);
            for (size_t i = 0; i < num_rows; ++i)
            {
                UUID value = data[begin + i];
                if (is_uuid2)
                    value = UUIDHelpers::swapHalves(value);
                auto * bytes = reinterpret_cast<uint8_t *>(&value);
                std::reverse(bytes, bytes + 8);
                std::reverse(bytes + 8, bytes + 16);
                memcpy(out.data() + i * 16, bytes, 16);
            }
            appendBuffer(out.data(), out.size());
            return;
        }
        case TypeIndex::Array:
        {
            const auto & ca = assert_cast<const ColumnArray &>(column);
            const auto & array_offsets = ca.getOffsets();
            appendOffsets(array_offsets, begin, end);
            const DataTypePtr & element_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
            encodeField(
                ca.getData(), element_type, array_offsets[static_cast<ssize_t>(begin) - 1], array_offsets[static_cast<ssize_t>(end) - 1]);
            return;
        }
        case TypeIndex::Tuple:
        {
            const auto & ct = assert_cast<const ColumnTuple &>(column);
            const auto & elem_types = assert_cast<const DataTypeTuple &>(*type).getElements();
            for (size_t i = 0; i < elem_types.size(); ++i)
                encodeField(ct.getColumn(i), elem_types[i], begin, end);
            return;
        }
        case TypeIndex::Map:
        {
            const auto & cm = assert_cast<const ColumnMap &>(column);
            const auto & arr = cm.getNestedColumn(); /// ColumnArray(ColumnTuple(key, value))
            const auto & array_offsets = arr.getOffsets();
            appendOffsets(array_offsets, begin, end);

            const auto & entries = assert_cast<const ColumnTuple &>(arr.getData());
            const size_t entries_begin = array_offsets[static_cast<ssize_t>(begin) - 1];
            const size_t entries_end = array_offsets[static_cast<ssize_t>(end) - 1];
            /// The entries struct node (non-nullable), then its key and value children.
            nodes.emplace_back(static_cast<Int64>(entries_end - entries_begin), 0);
            appendEmptyBuffer();
            const auto & map_type = assert_cast<const DataTypeMap &>(*type);
            /// An Arrow map key must not be nullable, so a `Variant` key written as text writes NULL as JSON `null`.
            if (isVariant(map_type.getKeyType()) && settings.arrow.output_variant_as_json_string)
                encodeVariantAsJSONText(entries.getColumn(0), map_type.getKeyType(), entries_begin, entries_end, /*nullable=*/ false);
            else
                encodeField(entries.getColumn(0), map_type.getKeyType(), entries_begin, entries_end);
            encodeField(entries.getColumn(1), map_type.getValueType(), entries_begin, entries_end);
            return;
        }
        default:
            /// A type with no first-class Arrow mapping, written as an opaque variable-width column or
            /// rejected, per `output_format_arrow_unsupported_types`. `SchemaConverter::buildField` makes
            /// the same decision for the schema, so the two cannot disagree.
            if (settings.arrow.output_unsupported_types == FormatSettings::ArrowUnsupportedTypes::THROW)
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Native Arrow IPC writer does not support encoding type {}. Set "
                    "output_format_arrow_unsupported_types to 'text' or 'binary' to write it as an opaque column",
                    type->getName());
            encodeAsOpaque(column, type, begin, end, null_map_column);
            return;
    }
}

void RecordBatchEncoder::encodeAsOpaque(
    const IColumn & column, const DataTypePtr & type, size_t begin, size_t end, const IColumn * null_map_column)
{
    /// Serialize one value per row into a variable-width Arrow column. This goes through
    /// `ISerialization` rather than `IColumn::getDataAt`: `getDataAt` exposes a column's contiguous
    /// in-memory bytes, which most of the types reaching this path do not have - `ColumnObject`,
    /// `ColumnVariant` (hence `ColumnDynamic`) and `ColumnQBit` throw `NOT_IMPLEMENTED`, and
    /// `ColumnAggregateFunction` returns the `AggregateDataPtr` itself, so the export would carry heap
    /// addresses instead of aggregate states. `serializeText`/`serializeBinary` are pure virtual on
    /// `ISerialization`, so every type has a real per-value representation here.
    const size_t num_rows = end - begin;
    std::optional<NullMapView> null_map;
    if (null_map_column)
        null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();
    /// `SchemaConverter::buildField` types this column from the same predicate, so what is written here
    /// cannot disagree with what the reader has been told the column holds.
    const bool as_text = arrowOpaqueValueIsText(settings.arrow.output_unsupported_types, type);
    const auto serialization = type->getDefaultSerialization();

    PODArray<Int32> arrow_offsets(num_rows + 1);
    arrow_offsets[0] = 0;
    PODArray<char> data;
    /// One loop per representation, so the per-row loop does not test `as_text` and the binary one stays small.
    auto encode_rows = [&]<bool as_text_value>()
    {
        WriteBufferFromVector<PODArray<char>> buffer(data);
        WriteBufferFromOwnString value;
        String valid_utf8_scratch;
        for (size_t i = 0; i < num_rows; ++i)
        {
            /// Skip the payload of a logically-NULL row (matching the Apache Arrow writer's `AppendNull`):
            /// emit a zero-length slot instead of the arbitrary bytes the null row may carry.
            if (!(null_map && (*null_map)[begin + i]))
            {
                if constexpr (as_text_value)
                {
                    value.restart();
                    serialization->serializeText(column, begin + i, value, settings);
                    const std::string_view valid = makeValidUTF8View(value.stringView(), valid_utf8_scratch);
                    buffer.write(valid.data(), valid.size());
                }
                else
                    serialization->serializeBinary(column, begin + i, buffer, settings);
            }
            const size_t total = buffer.count();
            if (total > MAX_ARROW_BUFFER_SIZE)
                throwValueDoesNotFitArrowBuffer(static_cast<Int64>(total));
            arrow_offsets[i + 1] = static_cast<Int32>(total);
        }
        buffer.finalize();
    };
    if (as_text)
        encode_rows.template operator()<true>();
    else
        encode_rows.template operator()<false>();
    appendBuffer(arrow_offsets.data(), (num_rows + 1) * sizeof(Int32));
    appendBuffer(data.data(), data.size());
}

void RecordBatchEncoder::encodeField(const IColumn & column, const DataTypePtr & type, size_t begin, size_t end)
{
    checkStackSize();

    /// Materializing only the range keeps a split batch from expanding the whole chunk. `cut` is cheap for
    /// these representations: it slices indexes or resizes a constant, it does not copy values.
    if (isColumnConst(column))
    {
        auto full = column.cut(begin, end - begin)->convertToFullColumnIfConst();
        encodeField(*full, type, 0, end - begin);
        return;
    }

    /// Materialize a lazily-replicated column (`ColumnReplicated`, produced by `JOIN`/`ARRAY JOIN` with
    /// `enable_lazy_columns_replication`) before the type-specific casts below, matching the Apache Arrow
    /// library writer's normalization. We could not reproduce such a column actually reaching this writer
    /// (the SELECT pipeline materializes it before the output format), so this is defensive parity with the
    /// library rather than a fix for an observed failure.
    if (column.isReplicated())
    {
        auto full = column.cut(begin, end - begin)->convertToFullColumnIfReplicated();
        encodeField(*full, type, 0, end - begin);
        return;
    }

    if (type->lowCardinality())
    {
        /// Materialize LowCardinality to its full column (matches output_format_arrow_low_cardinality_as_dictionary=false).
        auto full = column.cut(begin, end - begin)->convertToFullColumnIfLowCardinality();
        encodeField(*full, removeLowCardinality(type), 0, end - begin);
        return;
    }

    /// The Arrow `Null` type has no buffers at all: all its values are null.
    if (settings.arrow.output_nothing_as_null && isNothing(removeNullable(type)))
    {
        nodes.emplace_back(static_cast<Int64>(end - begin), static_cast<Int64>(end - begin));
        return;
    }

    if (isVariant(type) && settings.arrow.output_variant_as_json_string)
    {
        encodeVariantAsJSONText(column, type, begin, end, /*nullable=*/ true);
        return;
    }

    /// Variant maps to an Arrow dense union, which (unlike every other type) has no validity buffer.
    if (isVariant(type))
    {
        encodeVariant(column, type, begin, end);
        return;
    }

    const IColumn * nested = &column;
    const IColumn * null_map_column = nullptr;
    DataTypePtr nested_type = type;
    if (type->isNullable())
    {
        const auto & nullable = assert_cast<const ColumnNullable &>(column);
        null_map_column = nullable.tryGetNullMapColumn();
        nested = &nullable.getNestedColumn();
        nested_type = removeNullable(type);
    }

    /// `appendValidity` packs the validity buffer and returns the null count in one pass over the null map.
    const Int64 null_count = appendValidity(null_map_column, begin, end);
    nodes.emplace_back(static_cast<Int64>(end - begin), null_count);
    encodeValues(*nested, nested_type, begin, end, null_map_column);
}

void RecordBatchEncoder::encodeVariantAsJSONText(
    const IColumn & column, const DataTypePtr & type, size_t begin, size_t end, bool nullable)
{
    const auto & variant_column = assert_cast<const ColumnVariant &>(column);
    const size_t num_rows = end - begin;

    /// In a non-nullable field, a NULL value is written as its JSON text `null`.
    auto null_map_column = ColumnUInt8::create(num_rows, static_cast<UInt8>(0));
    auto & null_map = null_map_column->getData();
    if (nullable)
    {
        for (size_t i = 0; i < num_rows; ++i)
            null_map[i] = variant_column.isNullAt(begin + i);
    }

    const Int64 null_count = appendValidity(nullable ? null_map_column.get() : nullptr, 0, num_rows);
    nodes.emplace_back(static_cast<Int64>(num_rows), null_count);

    const auto serialization = type->getDefaultSerialization();
    PODArray<Int32> arrow_offsets(num_rows + 1);
    arrow_offsets[0] = 0;
    PODArray<char> data;
    {
        WriteBufferFromVector<PODArray<char>> buffer(data);
        WriteBufferFromOwnString value;
        String valid_utf8_scratch;
        for (size_t i = 0; i < num_rows; ++i)
        {
            /// A NULL row is a zero-length slot.
            if (!null_map[i])
            {
                value.restart();
                serialization->serializeTextJSON(column, begin + i, value, settings);
                /// An Arrow `Utf8` column must hold valid UTF-8, while a `String` alternative can hold arbitrary bytes.
                const std::string_view valid = makeValidUTF8View(value.stringView(), valid_utf8_scratch);
                buffer.write(valid.data(), valid.size());
            }
            const size_t total = buffer.count();
            if (total > MAX_ARROW_BUFFER_SIZE)
                throwValueDoesNotFitArrowBuffer(static_cast<Int64>(total));
            arrow_offsets[i + 1] = static_cast<Int32>(total);
        }
        buffer.finalize();
    }
    appendBuffer(arrow_offsets.data(), (num_rows + 1) * sizeof(Int32));
    appendBuffer(data.data(), data.size());
}

void RecordBatchEncoder::encodeVariant(const IColumn & column, const DataTypePtr & type, size_t begin, size_t end)
{
    const auto & variant_column = assert_cast<const ColumnVariant &>(column);
    const auto & variant_type = assert_cast<const DataTypeVariant &>(*type);
    const size_t num_variants = variant_type.getVariants().size();
    /// An Arrow dense-union type id is a signed int8 and the trailing NULL child uses id `num_variants`,
    /// so a Variant with more than 127 alternatives cannot be represented.
    if (num_variants > 127)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Native Arrow IPC writer does not support a Variant with {} alternatives (maximum is 127)", num_variants);
    const size_t num_rows = end - begin;
    const auto & local_discriminators = variant_column.getLocalDiscriminators();
    const auto & ch_offsets = variant_column.getOffsets();

    /// Each alternative's rows are contiguous within a contiguous row range (see
    /// `ColumnVariant::updateHashWithValueRange`), so the range maps to one contiguous child range per
    /// alternative, and the union offsets are rebased against that child's start.
    const size_t num_local = variant_column.getNumVariants();
    VectorWithMemoryTracking<size_t> nested_begin(num_local, 0);
    VectorWithMemoryTracking<size_t> nested_rows(num_local, 0);
    for (size_t row = begin; row != end; ++row)
    {
        const auto local = local_discriminators[row];
        if (local == ColumnVariant::NULL_DISCRIMINATOR)
            continue;
        if (nested_rows[local] == 0)
            nested_begin[local] = ch_offsets[row];
        ++nested_rows[local];
    }

    /// The union node itself: no nulls are reported here (NULL rows use the dedicated null child).
    nodes.emplace_back(static_cast<Int64>(num_rows), 0);

    PODArray<Int8> type_ids(num_rows);
    PODArray<Int32> value_offsets(num_rows);
    for (size_t i = 0; i < num_rows; ++i)
    {
        const auto local = local_discriminators[begin + i];
        if (local == ColumnVariant::NULL_DISCRIMINATOR)
        {
            type_ids[i] = static_cast<Int8>(num_variants);
            value_offsets[i] = 0;
            continue;
        }
        type_ids[i] = static_cast<Int8>(variant_column.globalDiscriminatorByLocal(local));
        const UInt64 off = ch_offsets[begin + i] - nested_begin[local];
        if (off > MAX_ARROW_BUFFER_SIZE)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Arrow IPC dense union offset exceeds 32 bits");
        value_offsets[i] = static_cast<Int32>(off);
    }
    appendBuffer(type_ids.data(), num_rows * sizeof(Int8));
    appendBuffer(value_offsets.data(), num_rows * sizeof(Int32));

    /// Children in global discriminator order, then a trailing single-element null child for NULL rows.
    for (size_t global_discr = 0; global_discr < num_variants; ++global_discr)
    {
        const auto local = variant_column.localDiscriminatorByGlobal(static_cast<ColumnVariant::Discriminator>(global_discr));
        encodeField(
            variant_column.getVariantByGlobalDiscriminator(global_discr),
            variant_type.getVariant(global_discr),
            nested_begin[local],
            nested_begin[local] + nested_rows[local]);
    }
    nodes.emplace_back(1, 1);
}

RecordBatchEncoder::EncodedBatch RecordBatchEncoder::encode(
    const Columns & columns, const DataTypes & types, size_t begin, size_t end)
{
    nodes.clear();
    buffers.clear();
    body.clear();

    const size_t num_rows = end - begin;

    /// Reserve the body up front so `appendBuffer` does not repeatedly reallocate and copy as it grows.
    /// The column byte sizes approximate the Arrow body size closely enough to serve as a capacity hint,
    /// scaled to the share of the chunk this batch covers.
    size_t body_hint = 0;
    for (const auto & column : columns)
        body_hint += column->byteSize();
    if (const size_t total_rows = columns.empty() ? 0 : columns.front()->size(); total_rows > num_rows)
        body_hint = body_hint / total_rows * num_rows;
    body.reserve(body_hint);

    for (size_t i = 0; i < columns.size(); ++i)
        encodeField(*columns[i], types[i], begin, end);

    /// Pad the body so its total length is a multiple of 8.
    while (body.size() % 8 != 0)
        body.push_back('\0');

    EncodedBatch result;
    result.num_rows = static_cast<Int64>(num_rows);

    if (settings.arrow.output_compression_method == FormatSettings::ArrowCompression::NONE)
    {
        result.nodes = std::move(nodes);
        result.buffers = std::move(buffers);
        result.body = std::move(body);
    }
    else
    {
        const auto codec = settings.arrow.output_compression_method == FormatSettings::ArrowCompression::ZSTD
            ? CompressionCodec::Zstd : CompressionCodec::Lz4Frame;
        const int level = codec == CompressionCodec::Zstd ? 1 : 0;
        result.codec = codec;
        result.nodes = std::move(nodes);

        /// Compress every (non-empty) buffer independently. Like the Apache Arrow writer, do this in
        /// parallel across the shared format thread pool — compression CPU dominates here. The body is
        /// then assembled sequentially (each buffer: an 8-byte little-endian uncompressed length, then
        /// the compressed bytes; or, if compression does not shrink it, the raw bytes with a -1 prefix).
        const size_t n = buffers.size();
        VectorWithMemoryTracking<std::pair<const char *, size_t>> inputs(n);
        for (size_t i = 0; i < n; ++i)
            inputs[i] = {body.data() + buffers[i].offset(), static_cast<size_t>(buffers[i].length())};
        VectorWithMemoryTracking<PODArray<char>> compressed(n);
        compressBuffersParallel(codec, level, inputs, compressed);

        for (size_t i = 0; i < n; ++i)
        {
            const auto & buffer = buffers[i];
            const size_t len = static_cast<size_t>(buffer.length());

            while (result.body.size() % 8 != 0)
                result.body.push_back('\0');
            const size_t dst_offset = result.body.size();

            if (len == 0)
            {
                result.buffers.emplace_back(static_cast<Int64>(dst_offset), 0);
                continue;
            }

            Int64 prefix = 0;
            const char * payload = nullptr;
            size_t payload_size = 0;
            if (compressed[i].size() < len)
            {
                prefix = DB::toLittleEndian(static_cast<Int64>(len));
                payload = compressed[i].data();
                payload_size = compressed[i].size();
            }
            else
            {
                prefix = DB::toLittleEndian(static_cast<Int64>(-1));
                payload = body.data() + buffer.offset();
                payload_size = len;
            }

            const size_t total = sizeof(Int64) + payload_size;
            result.body.resize(dst_offset + total);
            memcpy(result.body.data() + dst_offset, &prefix, sizeof(prefix));
            memcpy(result.body.data() + dst_offset + sizeof(Int64), payload, payload_size);
            result.buffers.emplace_back(static_cast<Int64>(dst_offset), static_cast<Int64>(total));
        }
        while (result.body.size() % 8 != 0)
            result.body.push_back('\0');
    }

    nodes = {};
    buffers = {};
    body = {};
    return result;
}

}

#endif
