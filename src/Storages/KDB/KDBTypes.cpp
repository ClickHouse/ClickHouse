#include <Storages/KDB/KDBTypes.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnsDateTime.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/DateTimeTransforms.h>
#include <IO/ReadHelpers.h>

#include <base/arithmeticOverflow.h>
#include <base/unaligned.h>

#include <bit>
#include <cmath>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace KDB
{

namespace
{

/// kdb+ counts dates and times from 2000-01-01.
constexpr Int64 epoch_offset_days = 10957;
constexpr Int64 epoch_offset_seconds = epoch_offset_days * 86400;
constexpr Int64 epoch_offset_milliseconds = epoch_offset_seconds * 1000;
constexpr Int64 epoch_offset_nanoseconds = epoch_offset_seconds * 1'000'000'000;

/// The values of kdb+ that are outside of the range of the type of ClickHouse (its infinities are) become the nearest value of the range.
constexpr Int64 max_time_seconds = MAX_TIME_TIMESTAMP;

Int64 clampTime64(Int64 value, Int64 scale_multiplier)
{
    return std::clamp(value, minTicksForTime64(scale_multiplier), maxTicksForTime64(scale_multiplier));
}

constexpr Int16 null_short = std::numeric_limits<Int16>::min();
constexpr Int32 null_int = std::numeric_limits<Int32>::min();
constexpr Int64 null_long = std::numeric_limits<Int64>::min();
/// The null of `float` and `real` is the NaN that kdb+ writes: a quiet NaN with the sign bit set.
constexpr UInt64 null_float_bits = 0xFFF8000000000000ULL;
constexpr UInt32 null_real_bits = 0xFFC00000U;

const DateLUTImpl & getDateLUT()
{
    return DateLUT::instance("UTC");
}

Int64 saturatingAdd(Int64 x, Int64 y)
{
    Int64 res = 0;
    if (common::addOverflow(x, y, res))
        return y > 0 ? std::numeric_limits<Int64>::max() : std::numeric_limits<Int64>::min();
    return res;
}

/// The day number of the first day of a month, which is counted from 2000-01.
Int32 monthToDayNum(Int32 months)
{
    Int64 year = 2000 + (months >= 0 ? months / 12 : -((-static_cast<Int64>(months) + 11) / 12));
    Int64 month = static_cast<Int64>(months) - (year - 2000) * 12 + 1;
    if (year < 0)
        return DATE_LUT_MIN_EXTEND_DAY_NUM;
    if (year > 9999)
        return DATE_LUT_MAX_EXTEND_DAY_NUM;
    return getDateLUT().makeDayNum(static_cast<Int16>(year), static_cast<UInt8>(month), 1);
}

Int32 dayNumToMonth(Int32 day_num)
{
    const auto & lut = getDateLUT();
    ExtendedDayNum day(std::clamp<Int32>(day_num, DATE_LUT_MIN_EXTEND_DAY_NUM, DATE_LUT_MAX_EXTEND_DAY_NUM));
    return (static_cast<Int32>(lut.toYear(day)) - 2000) * 12 + (static_cast<Int32>(lut.toMonth(day)) - 1);
}

template <typename T>
Int64 getRawValue(const T & x)
{
    if constexpr (is_decimal<T>)
        return x.value;
    else
        return static_cast<Int64>(x);
}

/// Reads `count` values of type `Raw`, converts each of them with `convert(raw, is_null)` and appends them to the column.
template <typename Raw, typename ColumnType, typename Convert>
void appendConverted(const char * data, size_t count, IColumn & column, NullMap & null_map, Convert && convert)
{
    auto & to = assert_cast<ColumnType &>(column).getData();
    size_t old_size = to.size();
    to.resize(old_size + count);
    size_t old_null_map_size = null_map.size();
    null_map.resize(old_null_map_size + count);

    for (size_t i = 0; i < count; ++i)
    {
        Raw raw = unalignedLoadLittleEndian<Raw>(data + i * sizeof(Raw));
        bool is_null = false;
        auto value = convert(raw, is_null);
        to[old_size + i] = static_cast<typename ColumnType::ValueType>(is_null ? decltype(value){} : value);
        null_map[old_null_map_size + i] = is_null;
    }
}

template <typename Raw, typename ColumnType, typename Convert>
void serializeConverted(
    const IColumn & column, const UInt8 * null_map, size_t offset, size_t count, PODArray<char> & out, Raw null_value, Convert && convert)
{
    const auto & from = assert_cast<const ColumnType &>(column).getData();
    size_t old_size = out.size();
    out.resize(old_size + count * sizeof(Raw));
    char * pos = out.data() + old_size;

    for (size_t i = 0; i < count; ++i)
    {
        Raw raw = (null_map && null_map[offset + i]) ? null_value : static_cast<Raw>(convert(from[offset + i]));
        unalignedStoreLittleEndian<Raw>(pos + i * sizeof(Raw), raw);
    }
}

/// A value that is not a null must not turn into the bit pattern of a null.
template <typename Raw>
Raw avoidNull(Int64 value)
{
    Int64 min = static_cast<Int64>(std::numeric_limits<Raw>::min()) + 1;
    Int64 max = std::numeric_limits<Raw>::max();
    return static_cast<Raw>(std::clamp(value, min, max));
}

}


size_t valueSize(UInt8 type)
{
    switch (type)
    {
        case TypeCode::Boolean:
        case TypeCode::Byte:
        case TypeCode::Char:
            return 1;
        case TypeCode::Short:
            return 2;
        case TypeCode::Int:
        case TypeCode::Real:
        case TypeCode::Month:
        case TypeCode::Date:
        case TypeCode::Minute:
        case TypeCode::Second:
        case TypeCode::Time:
            return 4;
        case TypeCode::Long:
        case TypeCode::Float:
        case TypeCode::Timestamp:
        case TypeCode::DateTime:
        case TypeCode::Timespan:
            return 8;
        case TypeCode::GUID:
            return 16;
        default:
            return 0;
    }
}

String typeName(UInt8 type)
{
    switch (type)
    {
        case TypeCode::List: return "list";
        case TypeCode::Boolean: return "boolean";
        case TypeCode::GUID: return "guid";
        case TypeCode::Byte: return "byte";
        case TypeCode::Short: return "short";
        case TypeCode::Int: return "int";
        case TypeCode::Long: return "long";
        case TypeCode::Real: return "real";
        case TypeCode::Float: return "float";
        case TypeCode::Char: return "char";
        case TypeCode::Symbol: return "symbol";
        case TypeCode::Timestamp: return "timestamp";
        case TypeCode::Month: return "month";
        case TypeCode::Date: return "date";
        case TypeCode::DateTime: return "datetime";
        case TypeCode::Timespan: return "timespan";
        case TypeCode::Minute: return "minute";
        case TypeCode::Second: return "second";
        case TypeCode::Time: return "time";
        case TypeCode::AnyMap: return "mapped list";
        case TypeCode::Table: return "table";
        case TypeCode::Dict:
        case TypeCode::SortedDict: return "dictionary";
        default: break;
    }
    if (type >= TypeCode::EnumFirst && type <= TypeCode::EnumLast)
        return "enumeration";
    if (type >= TypeCode::NestedFirst && type <= TypeCode::NestedLast)
        return "list of " + typeName(type - TypeCode::AnyMap) + " lists";
    return "type " + std::to_string(static_cast<int>(type));
}

String kindName(const ColumnKind & kind)
{
    String res = typeName(kind.type);
    for (size_t i = 0; i < kind.depth; ++i)
        res = "list of " + res;
    return res;
}

bool hasDistinctNull(UInt8 type)
{
    switch (type)
    {
        case TypeCode::Short:
        case TypeCode::Int:
        case TypeCode::Long:
        case TypeCode::Timestamp:
        case TypeCode::Month:
        case TypeCode::Date:
        case TypeCode::DateTime:
        case TypeCode::Timespan:
        case TypeCode::Minute:
        case TypeCode::Second:
        case TypeCode::Time:
            return true;
        default:
            return false;
    }
}

DataTypePtr getValueDataType(UInt8 type)
{
    switch (type)
    {
        case TypeCode::Boolean: return DataTypeFactory::instance().get("Bool");
        case TypeCode::GUID: return make_intrusive<DataTypeUUID>();
        case TypeCode::Byte: return make_intrusive<DataTypeUInt8>();
        case TypeCode::Short: return make_intrusive<DataTypeInt16>();
        case TypeCode::Int: return make_intrusive<DataTypeInt32>();
        case TypeCode::Long: return make_intrusive<DataTypeInt64>();
        case TypeCode::Real: return make_intrusive<DataTypeFloat32>();
        case TypeCode::Float: return make_intrusive<DataTypeFloat64>();
        case TypeCode::Char: return make_intrusive<DataTypeFixedString>(1);
        case TypeCode::Timestamp: return make_intrusive<DataTypeDateTime64>(9, "UTC");
        case TypeCode::Month: return make_intrusive<DataTypeDate32>();
        case TypeCode::Date: return make_intrusive<DataTypeDate32>();
        case TypeCode::DateTime: return make_intrusive<DataTypeDateTime64>(3, "UTC");
        case TypeCode::Timespan: return make_intrusive<DataTypeTime64>(9);
        case TypeCode::Minute: return make_intrusive<DataTypeTime>();
        case TypeCode::Second: return make_intrusive<DataTypeTime>();
        case TypeCode::Time: return make_intrusive<DataTypeTime64>(3);
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The kdb+ type {} does not have a fixed width", typeName(type));
    }
}

DataTypePtr getDataType(const ColumnKind & kind, bool make_nullable)
{
    DataTypePtr res;
    size_t depth = kind.depth;

    if (kind.type == TypeCode::Symbol)
    {
        /// A column of symbols has few distinct values by its nature. Inside of a list it is a plain string.
        if (depth == 0)
            return make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
        res = make_intrusive<DataTypeString>();
    }
    else if (kind.type == TypeCode::Char && depth > 0)
    {
        res = make_intrusive<DataTypeString>();
        --depth;
    }
    else
    {
        res = getValueDataType(kind.type);
        if (make_nullable && hasDistinctNull(kind.type))
            res = make_intrusive<DataTypeNullable>(res);
    }

    for (size_t i = 0; i < depth; ++i)
        res = make_intrusive<DataTypeArray>(res);
    return res;
}

ColumnKind getKindOfEmptyLists(const std::optional<ColumnKind> & hint)
{
    if (hint && hint->depth > 0)
        return *hint;
    return {TypeCode::Char, 1};
}

std::optional<ColumnKind> tryGetKindForDataType(const DataTypePtr & data_type)
{
    if (const auto * array = typeid_cast<const DataTypeArray *>(data_type.get()))
    {
        auto kind = tryGetKindForDataType(array->getNestedType());
        if (!kind || kind->depth >= max_kind_depth || *kind == ColumnKind{TypeCode::Char, 0})
            return {};
        ++kind->depth;
        return kind;
    }

    bool low_cardinality = data_type->lowCardinality();
    DataTypePtr type = removeLowCardinalityAndNullable(data_type);
    WhichDataType which(type);

    if (which.isEnum())
        return ColumnKind{TypeCode::Symbol, 0};
    if (which.isString())
        return low_cardinality ? ColumnKind{TypeCode::Symbol, 0} : ColumnKind{TypeCode::Char, 1};
    if (which.isFixedString())
    {
        if (low_cardinality)
            return ColumnKind{TypeCode::Symbol, 0};
        bool one_char = assert_cast<const DataTypeFixedString &>(*type).getN() == 1;
        return ColumnKind{TypeCode::Char, static_cast<UInt8>(one_char ? 0 : 1)};
    }
    if (isBool(type))
        return ColumnKind{TypeCode::Boolean, 0};
    if (which.isUInt8())
        return ColumnKind{TypeCode::Byte, 0};
    if (which.isInt8() || which.isInt16())
        return ColumnKind{TypeCode::Short, 0};
    if (which.isUInt16() || which.isInt32())
        return ColumnKind{TypeCode::Int, 0};
    if (which.isUInt32() || which.isInt64() || which.isUInt64())
        return ColumnKind{TypeCode::Long, 0};
    if (which.isFloat32())
        return ColumnKind{TypeCode::Real, 0};
    if (which.isFloat64())
        return ColumnKind{TypeCode::Float, 0};
    if (which.isUUID())
        return ColumnKind{TypeCode::GUID, 0};
    if (which.isDate() || which.isDate32())
        return ColumnKind{TypeCode::Date, 0};
    if (which.isDateTime() || which.isDateTime64())
        return ColumnKind{TypeCode::Timestamp, 0};
    if (which.isTime())
        return ColumnKind{TypeCode::Second, 0};
    if (which.isTime64())
    {
        UInt32 scale = assert_cast<const DataTypeTime64 &>(*type).getScale();
        return ColumnKind{scale <= 3 ? TypeCode::Time : TypeCode::Timespan, 0};
    }

    return {};
}

ColumnKind getKindForDataType(const DataTypePtr & data_type)
{
    auto kind = tryGetKindForDataType(data_type);
    if (!kind)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The type {} cannot be stored in a kdb+ table", data_type->getName());
    return *kind;
}

void appendValues(UInt8 type, const char * data, size_t count, IColumn & column, NullMap & null_map)
{
    switch (type)
    {
        case TypeCode::Boolean:
            appendConverted<UInt8, ColumnUInt8>(data, count, column, null_map, [](UInt8 raw, bool &) { return static_cast<UInt8>(raw != 0); });
            return;
        case TypeCode::Byte:
            appendConverted<UInt8, ColumnUInt8>(data, count, column, null_map, [](UInt8 raw, bool &) { return raw; });
            return;
        case TypeCode::Short:
            appendConverted<Int16, ColumnInt16>(data, count, column, null_map, [](Int16 raw, bool & is_null) { is_null = raw == null_short; return raw; });
            return;
        case TypeCode::Int:
            appendConverted<Int32, ColumnInt32>(data, count, column, null_map, [](Int32 raw, bool & is_null) { is_null = raw == null_int; return raw; });
            return;
        case TypeCode::Long:
            appendConverted<Int64, ColumnInt64>(data, count, column, null_map, [](Int64 raw, bool & is_null) { is_null = raw == null_long; return raw; });
            return;
        case TypeCode::Real:
            appendConverted<UInt32, ColumnFloat32>(data, count, column, null_map, [](UInt32 raw, bool &) { return std::bit_cast<Float32>(raw); });
            return;
        case TypeCode::Float:
            appendConverted<UInt64, ColumnFloat64>(data, count, column, null_map, [](UInt64 raw, bool &) { return std::bit_cast<Float64>(raw); });
            return;
        case TypeCode::Char:
        {
            auto & chars = assert_cast<ColumnFixedString &>(column).getChars();
            chars.insert(data, data + count);
            null_map.resize_fill(null_map.size() + count);
            return;
        }
        case TypeCode::GUID:
        {
            auto & to = assert_cast<ColumnUUID &>(column).getData();
            size_t old_size = to.size();
            to.resize(old_size + count);
            for (size_t i = 0; i < count; ++i)
            {
                /// The bytes of a guid are in the order of its text.
                UUIDHelpers::getHighBytes(to[old_size + i]) = unalignedLoadBigEndian<UInt64>(data + i * 16);
                UUIDHelpers::getLowBytes(to[old_size + i]) = unalignedLoadBigEndian<UInt64>(data + i * 16 + 8);
            }
            null_map.resize_fill(null_map.size() + count);
            return;
        }
        case TypeCode::Timestamp:
            appendConverted<Int64, ColumnDateTime64>(data, count, column, null_map, [](Int64 raw, bool & is_null)
            {
                is_null = raw == null_long;
                return saturatingAdd(raw, epoch_offset_nanoseconds);
            });
            return;
        case TypeCode::Month:
            appendConverted<Int32, ColumnDate32>(data, count, column, null_map, [](Int32 raw, bool & is_null)
            {
                is_null = raw == null_int;
                return is_null ? 0 : monthToDayNum(raw);
            });
            return;
        case TypeCode::Date:
            appendConverted<Int32, ColumnDate32>(data, count, column, null_map, [](Int32 raw, bool & is_null)
            {
                is_null = raw == null_int;
                return static_cast<Int32>(std::clamp<Int64>(
                    static_cast<Int64>(raw) + epoch_offset_days, DATE_LUT_MIN_EXTEND_DAY_NUM, DATE_LUT_MAX_EXTEND_DAY_NUM));
            });
            return;
        case TypeCode::DateTime:
            appendConverted<UInt64, ColumnDateTime64>(data, count, column, null_map, [](UInt64 raw, bool & is_null)
            {
                /// A fractional number of days.
                Float64 days = std::bit_cast<Float64>(raw);
                is_null = std::isnan(days);
                if (is_null)
                    return Int64(0);
                Float64 milliseconds = std::round(days * 86400000.0);
                /// The limits are the nearest values that `Float64` has inside the range of `Int64`.
                Int64 value = milliseconds >= 9.2e18 ? std::numeric_limits<Int64>::max()
                    : milliseconds <= -9.2e18 ? std::numeric_limits<Int64>::min()
                    : static_cast<Int64>(milliseconds);
                return std::clamp(saturatingAdd(value, epoch_offset_milliseconds), minTicksForDateTime64(1000), maxTicksForDateTime64(1000));
            });
            return;
        case TypeCode::Timespan:
            appendConverted<Int64, ColumnTime64>(data, count, column, null_map, [](Int64 raw, bool & is_null)
            {
                is_null = raw == null_long;
                return clampTime64(raw, 1'000'000'000);
            });
            return;
        case TypeCode::Minute:
            appendConverted<Int32, ColumnTime>(data, count, column, null_map, [](Int32 raw, bool & is_null)
            {
                is_null = raw == null_int;
                return static_cast<Int32>(std::clamp<Int64>(static_cast<Int64>(raw) * 60, -max_time_seconds, max_time_seconds));
            });
            return;
        case TypeCode::Second:
            appendConverted<Int32, ColumnTime>(data, count, column, null_map, [](Int32 raw, bool & is_null)
            {
                is_null = raw == null_int;
                return static_cast<Int32>(std::clamp<Int64>(raw, -max_time_seconds, max_time_seconds));
            });
            return;
        case TypeCode::Time:
            appendConverted<Int32, ColumnTime64>(data, count, column, null_map, [](Int32 raw, bool & is_null)
            {
                is_null = raw == null_int;
                return clampTime64(raw, 1000);
            });
            return;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The kdb+ type {} does not have a fixed width", typeName(type));
    }
}

namespace
{

/// The order of integers is the order of kdb+: its null is the smallest number of the type.
template <typename Raw>
int compareIntegers(const char * left, const char * right)
{
    Raw x = unalignedLoadLittleEndian<Raw>(left);
    Raw y = unalignedLoadLittleEndian<Raw>(right);
    return x < y ? -1 : (x > y ? 1 : 0);
}

/// The null of a float is a NaN, and it is before every number.
template <typename Bits, typename Raw>
int compareFloats(const char * left, const char * right)
{
    Raw x = std::bit_cast<Raw>(unalignedLoadLittleEndian<Bits>(left));
    Raw y = std::bit_cast<Raw>(unalignedLoadLittleEndian<Bits>(right));
    bool x_is_null = std::isnan(x);
    bool y_is_null = std::isnan(y);
    if (x_is_null || y_is_null)
        return static_cast<int>(y_is_null) - static_cast<int>(x_is_null);
    return x < y ? -1 : (x > y ? 1 : 0);
}

}

bool hasKnownOrder(UInt8 type)
{
    return valueSize(type) && type != TypeCode::Char && type != TypeCode::GUID;
}

bool keepsOrder(const DataTypePtr & natural, const DataTypePtr & declared)
{
    DataTypePtr from = removeLowCardinalityAndNullable(natural);
    DataTypePtr to = removeLowCardinalityAndNullable(declared);
    if (from->equals(*to))
        return true;

    WhichDataType which_from(from);
    WhichDataType which_to(to);

    /// An integer type that has all values of the type that is read.
    if (which_from.isNativeInteger() && which_to.isNativeInteger())
    {
        size_t from_size = from->getSizeOfValueInMemory();
        size_t to_size = to->getSizeOfValueInMemory();
        if (which_from.isNativeUInt())
            return to_size > from_size || (to_size == from_size && which_to.isNativeUInt());
        return which_to.isNativeInt() && to_size >= from_size;
    }

    if (which_from.isFloat32() && which_to.isFloat64())
        return true;

    /// The time zone does not change the values, and a smaller scale does not change their order.
    if (which_from.isDateTime64() && which_to.isDateTime64())
        return assert_cast<const DataTypeDateTime64 &>(*to).getScale() <= assert_cast<const DataTypeDateTime64 &>(*from).getScale();

    return false;
}

bool isTemporalType(UInt8 type)
{
    switch (type)
    {
        case TypeCode::Timestamp:
        case TypeCode::Month:
        case TypeCode::Date:
        case TypeCode::DateTime:
        case TypeCode::Timespan:
        case TypeCode::Minute:
        case TypeCode::Second:
        case TypeCode::Time:
            return true;
        default:
            return false;
    }
}

bool keepsDifferentValues(const DataTypePtr & natural, const DataTypePtr & declared)
{
    if (!keepsOrder(natural, declared))
        return false;

    DataTypePtr from = removeLowCardinalityAndNullable(natural);
    DataTypePtr to = removeLowCardinalityAndNullable(declared);
    /// `Bool` is the same type as `UInt8` for `equals`, and a number that is read as `Bool` is true or false:
    /// all its values but zero are one value.
    if (isBool(to) && !isBool(from))
        return false;
    /// The other types that keep the order have all values of the type that is read: see `keepsOrder`.
    if (WhichDataType(from).isDateTime64() && WhichDataType(to).isDateTime64())
        return assert_cast<const DataTypeDateTime64 &>(*to).getScale() == assert_cast<const DataTypeDateTime64 &>(*from).getScale();
    return true;
}

bool canBeOrdered(const ColumnKind & kind)
{
    return kind.depth == 0 && (kind.type == TypeCode::Symbol || hasKnownOrder(kind.type));
}

int compareValues(UInt8 type, const char * left, const char * right)
{
    switch (type)
    {
        case TypeCode::Boolean:
        case TypeCode::Byte:
            return compareIntegers<UInt8>(left, right);
        case TypeCode::Short:
            return compareIntegers<Int16>(left, right);
        case TypeCode::Int:
        case TypeCode::Month:
        case TypeCode::Date:
        case TypeCode::Minute:
        case TypeCode::Second:
        case TypeCode::Time:
            return compareIntegers<Int32>(left, right);
        case TypeCode::Long:
        case TypeCode::Timestamp:
        case TypeCode::Timespan:
            return compareIntegers<Int64>(left, right);
        case TypeCode::Real:
            return compareFloats<UInt32, Float32>(left, right);
        case TypeCode::Float:
        case TypeCode::DateTime:
            return compareFloats<UInt64, Float64>(left, right);
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The order of the values of the kdb+ type {} is not known", typeName(type));
    }
}

bool areValuesSorted(UInt8 type, const char * data, size_t count, bool strictly)
{
    size_t size = valueSize(type);
    for (size_t i = 1; i < count; ++i)
    {
        int order = compareValues(type, data + (i - 1) * size, data + i * size);
        if (order > 0 || (strictly && order == 0))
            return false;
    }
    return true;
}

namespace
{

template <typename Raw, typename Column, typename DataType>
ColumnWithTypeAndName makeNumbers(const char * data, size_t count)
{
    auto column = Column::create(count);
    auto & numbers = column->getData();
    for (size_t i = 0; i < count; ++i)
        numbers[i] = unalignedLoadLittleEndian<Raw>(data + i * sizeof(Raw));
    return {std::move(column), make_intrusive<DataType>(), String()};
}

template <typename Bits, typename Raw, typename Column, typename DataType>
ColumnWithTypeAndName makeFloats(const char * data, size_t count)
{
    auto column = Column::create(count);
    auto & numbers = column->getData();
    for (size_t i = 0; i < count; ++i)
        numbers[i] = std::bit_cast<Raw>(unalignedLoadLittleEndian<Bits>(data + i * sizeof(Bits)));
    return {std::move(column), make_intrusive<DataType>(), String()};
}

}

ColumnWithTypeAndName getValuesAsNumbers(UInt8 type, const char * data, size_t count)
{
    /// The same types as in `compareValues`.
    switch (type)
    {
        case TypeCode::Boolean:
        case TypeCode::Byte:
            return makeNumbers<UInt8, ColumnUInt8, DataTypeUInt8>(data, count);
        case TypeCode::Short:
            return makeNumbers<Int16, ColumnInt16, DataTypeInt16>(data, count);
        case TypeCode::Int:
        case TypeCode::Month:
        case TypeCode::Date:
        case TypeCode::Minute:
        case TypeCode::Second:
        case TypeCode::Time:
            return makeNumbers<Int32, ColumnInt32, DataTypeInt32>(data, count);
        case TypeCode::Long:
        case TypeCode::Timestamp:
        case TypeCode::Timespan:
            return makeNumbers<Int64, ColumnInt64, DataTypeInt64>(data, count);
        case TypeCode::Real:
            return makeFloats<UInt32, Float32, ColumnFloat32, DataTypeFloat32>(data, count);
        case TypeCode::Float:
        case TypeCode::DateTime:
            return makeFloats<UInt64, Float64, ColumnFloat64, DataTypeFloat64>(data, count);
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The order of the values of the kdb+ type {} is not known", typeName(type));
    }
}

void serializeValues(UInt8 type, const IColumn & column, const UInt8 * null_map, size_t offset, size_t count, PODArray<char> & out)
{
    switch (type)
    {
        case TypeCode::Boolean:
            serializeConverted<UInt8, ColumnUInt8>(column, null_map, offset, count, out, 0, [](UInt8 x) { return static_cast<UInt8>(x != 0); });
            return;
        case TypeCode::Byte:
            serializeConverted<UInt8, ColumnUInt8>(column, null_map, offset, count, out, 0, [](UInt8 x) { return x; });
            return;
        case TypeCode::Short:
            serializeConverted<Int16, ColumnInt16>(column, null_map, offset, count, out, null_short, [](Int16 x) { return avoidNull<Int16>(x); });
            return;
        case TypeCode::Int:
            serializeConverted<Int32, ColumnInt32>(column, null_map, offset, count, out, null_int, [](Int32 x) { return avoidNull<Int32>(x); });
            return;
        case TypeCode::Long:
            serializeConverted<Int64, ColumnInt64>(column, null_map, offset, count, out, null_long, [](Int64 x) { return avoidNull<Int64>(x); });
            return;
        case TypeCode::Real:
            serializeConverted<UInt32, ColumnFloat32>(column, null_map, offset, count, out, null_real_bits, [](Float32 x) { return std::bit_cast<UInt32>(x); });
            return;
        case TypeCode::Float:
            serializeConverted<UInt64, ColumnFloat64>(column, null_map, offset, count, out, null_float_bits, [](Float64 x) { return std::bit_cast<UInt64>(x); });
            return;
        case TypeCode::Char:
        {
            const auto & chars = assert_cast<const ColumnFixedString &>(column).getChars();
            size_t old_size = out.size();
            out.resize(old_size + count);
            for (size_t i = 0; i < count; ++i)
                out[old_size + i] = (null_map && null_map[offset + i]) ? ' ' : static_cast<char>(chars[offset + i]);
            return;
        }
        case TypeCode::GUID:
        {
            const auto & from = assert_cast<const ColumnUUID &>(column).getData();
            size_t old_size = out.size();
            out.resize_fill(old_size + count * 16);
            for (size_t i = 0; i < count; ++i)
            {
                if (null_map && null_map[offset + i])
                    continue;
                unalignedStoreBigEndian<UInt64>(out.data() + old_size + i * 16, UUIDHelpers::getHighBytes(from[offset + i]));
                unalignedStoreBigEndian<UInt64>(out.data() + old_size + i * 16 + 8, UUIDHelpers::getLowBytes(from[offset + i]));
            }
            return;
        }
        case TypeCode::Timestamp:
            serializeConverted<Int64, ColumnDateTime64>(column, null_map, offset, count, out, null_long, [](DateTime64 x)
            {
                return avoidNull<Int64>(saturatingAdd(x.value, -epoch_offset_nanoseconds));
            });
            return;
        case TypeCode::Month:
            serializeConverted<Int32, ColumnDate32>(column, null_map, offset, count, out, null_int, [](Int32 x) { return dayNumToMonth(x); });
            return;
        case TypeCode::Date:
            serializeConverted<Int32, ColumnDate32>(column, null_map, offset, count, out, null_int, [](Int32 x)
            {
                return avoidNull<Int32>(static_cast<Int64>(x) - epoch_offset_days);
            });
            return;
        case TypeCode::DateTime:
            serializeConverted<UInt64, ColumnDateTime64>(column, null_map, offset, count, out, null_float_bits, [](DateTime64 x)
            {
                Float64 days = static_cast<Float64>(saturatingAdd(x.value, -epoch_offset_milliseconds)) / 86400000.0;
                return std::bit_cast<UInt64>(days);
            });
            return;
        case TypeCode::Timespan:
            serializeConverted<Int64, ColumnTime64>(column, null_map, offset, count, out, null_long, [](Time64 x) { return avoidNull<Int64>(x.value); });
            return;
        case TypeCode::Minute:
            serializeConverted<Int32, ColumnTime>(column, null_map, offset, count, out, null_int, [](Int32 x)
            {
                /// Rounds down, like `x.minute` of q does.
                Int32 minutes = x / 60;
                if (x % 60 < 0)
                    --minutes;
                return minutes;
            });
            return;
        case TypeCode::Second:
            serializeConverted<Int32, ColumnTime>(column, null_map, offset, count, out, null_int, [](Int32 x) { return avoidNull<Int32>(x); });
            return;
        case TypeCode::Time:
            serializeConverted<Int32, ColumnTime64>(column, null_map, offset, count, out, null_int, [](Time64 x) { return avoidNull<Int32>(x.value); });
            return;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The kdb+ type {} does not have a fixed width", typeName(type));
    }
}


const char * partitionColumnName(PartitionKind kind)
{
    switch (kind)
    {
        case PartitionKind::Date: return "date";
        case PartitionKind::Month: return "month";
        case PartitionKind::Year: return "year";
        case PartitionKind::Int: return "int";
    }
}

DataTypePtr getPartitionDataType(PartitionKind kind)
{
    switch (kind)
    {
        case PartitionKind::Date:
        case PartitionKind::Month:
            return make_intrusive<DataTypeDate32>();
        case PartitionKind::Year:
            return make_intrusive<DataTypeInt32>();
        case PartitionKind::Int:
            return make_intrusive<DataTypeInt64>();
    }
}

void checkTypeOfPartitionColumnToInsert(PartitionKind kind, const DataTypePtr & type)
{
    DataTypePtr inner = removeNullable(removeLowCardinality(type));
    bool has_dates = kind == PartitionKind::Date || kind == PartitionKind::Month;
    bool suitable = has_dates ? (isDate(inner) || isDate32(inner)) : isInteger(inner);
    if (!suitable)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The column `{}` tells the partitions of a kdb+ table, so the values to insert have to be {}, and they are of the type {}. "
            "Convert them in the query",
            partitionColumnName(kind), has_dates ? "of the type `Date` or `Date32`" : "integers", type->getName());
}

namespace
{

bool parseDigits(std::string_view s, Int64 & value)
{
    if (s.empty() || s.size() > 10)
        return false;
    value = 0;
    for (char c : s)
    {
        if (!isNumericASCII(c))
            return false;
        value = value * 10 + (c - '0');
    }
    return true;
}

/// The name of a partition by number. The values of these partitions are of the type `long` of kdb+, so the name is
/// any number that `Int64` has, as kdb+ writes it: without a sign and without leading zeros.
bool parseNumberOfPartition(std::string_view s, Int64 & value)
{
    /// The largest `Int64` has 19 digits, and a number of 19 digits fits into `UInt64`.
    if (s.empty() || s.size() > 19 || (s.size() > 1 && s[0] == '0'))
        return false;
    UInt64 number = 0;
    for (char c : s)
    {
        if (!isNumericASCII(c))
            return false;
        number = number * 10 + (c - '0');
    }
    if (number > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
        return false;
    value = static_cast<Int64>(number);
    return true;
}

}

bool tryParsePartitionNameOfKind(std::string_view name, PartitionKind kind, Int64 & value)
{
    switch (kind)
    {
        case PartitionKind::Date:
        case PartitionKind::Month:
        {
            bool is_date = kind == PartitionKind::Date;
            if (name.size() != (is_date ? 10 : 7) || name[4] != '.' || (is_date && name[7] != '.'))
                return false;
            Int64 year = 0;
            Int64 month = 0;
            Int64 day = 1;
            if (!parseDigits(name.substr(0, 4), year) || !parseDigits(name.substr(5, 2), month)
                || (is_date && !parseDigits(name.substr(8, 2), day)))
                return false;
            if (month < 1 || month > 12 || day < 1 || day > 31)
                return false;
            const auto & lut = getDateLUT();
            ExtendedDayNum day_num = lut.makeDayNum(static_cast<Int16>(year), static_cast<UInt8>(month), static_cast<UInt8>(day));
            /// Refuse a day that the month does not have, like 2024.02.31.
            if (lut.toYear(day_num) != year || lut.toMonth(day_num) != month || lut.toDayOfMonth(day_num) != day)
                return false;
            value = day_num;
            return true;
        }
        case PartitionKind::Year:
            return name.size() == 4 && parseDigits(name, value);
        case PartitionKind::Int:
            return parseNumberOfPartition(name, value);
    }
}

bool tryParsePartitionName(std::string_view name, PartitionKind & kind, Int64 & value)
{
    /// kdb+ tells the kind by the length of the name.
    for (auto candidate : {PartitionKind::Date, PartitionKind::Month, PartitionKind::Year, PartitionKind::Int})
    {
        if (tryParsePartitionNameOfKind(name, candidate, value))
        {
            kind = candidate;
            return true;
        }
    }
    return false;
}

String formatPartitionName(PartitionKind kind, Int64 value)
{
    switch (kind)
    {
        case PartitionKind::Date:
        case PartitionKind::Month:
        {
            const auto & lut = getDateLUT();
            if (value < DATE_LUT_MIN_EXTEND_DAY_NUM || value > DATE_LUT_MAX_EXTEND_DAY_NUM)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The day number {} is out of the range of a kdb+ partition", value);
            ExtendedDayNum day_num(static_cast<Int32>(value));
            UInt32 year = lut.toYear(day_num);
            UInt32 month = lut.toMonth(day_num);
            UInt32 day = lut.toDayOfMonth(day_num);
            if (kind == PartitionKind::Date)
                return fmt::format("{:04}.{:02}.{:02}", year, month, day);
            return fmt::format("{:04}.{:02}", year, month);
        }
        case PartitionKind::Year:
            if (value < 0 || value > 9999)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The year {} is out of the range of a kdb+ partition", value);
            return fmt::format("{:04}", value);
        case PartitionKind::Int:
            if (value < 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The number {} is out of the range of a kdb+ partition", value);
            return fmt::format("{}", value);
    }
}

}

}
