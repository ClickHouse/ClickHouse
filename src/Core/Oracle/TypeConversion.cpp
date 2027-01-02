#include <Core/Oracle/TypeConversion.h>

#include <Core/Oracle/Values.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/arithmeticOverflow.h>
#include <base/extended_types.h>
#include <base/itoa.h>

#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int CANNOT_CONVERT_TYPE;
    extern const int NOT_IMPLEMENTED;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

namespace Oracle
{

namespace
{

constexpr UInt32 UNBOUNDED_NUMBER_PRECISION = 38;
constexpr UInt32 UNBOUNDED_NUMBER_SCALE = 10;
constexpr UInt32 MAX_DECIMAL_PRECISION = 76;
constexpr UInt32 DEFAULT_TIMESTAMP_SCALE = 6;
constexpr UInt32 MAX_TIMESTAMP_SCALE = 9;

bool isTimestampWithTimeZone(UInt8 type)
{
    return type == TypeNum::TIMESTAMP_TZ || type == TypeNum::TIMESTAMP_LTZ;
}

/// The number of fractional digits of the seconds of a timestamp column.
UInt32 getTimestampScale(const ColumnInfo & column)
{
    if (column.type == TypeNum::DATE)
        return 0;
    if (column.scale < 0 || static_cast<UInt32>(column.scale) > MAX_TIMESTAMP_SCALE)
        return DEFAULT_TIMESTAMP_SCALE;
    return static_cast<UInt32>(column.scale);
}

[[noreturn]] void throwNotRepresentable(const DecodedNumber & number, std::string_view column_name, const IDataType & type, std::string_view reason)
{
    WriteBufferFromOwnString text;
    if (number.negative)
        text << '-';
    for (size_t i = 0; i < number.num_digits; ++i)
        text << static_cast<char>('0' + number.digits[i]);
    if (number.exponent)
        text << 'E' << number.exponent;

    throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
        "The value {} of the column `{}` in Oracle cannot be represented as {}: {}. "
        "Declare the column with another type in a table with the Oracle engine, or convert it in a query passed to Oracle",
        number.infinite ? (number.negative ? "-infinity" : "infinity") : text.str(), column_name, type.getName(), reason);
}

/// Calculates `digits * 10^(number.exponent + shift)` as an unsigned integer that must not exceed `max`.
/// If the result is not an integer, it is rounded half away from zero when `round` is set; otherwise it is an error.
template <typename U>
U getScaledMagnitude(
    const DecodedNumber & number, Int32 shift, const U & max, bool round, std::string_view column_name, const IDataType & type)
{
    if (number.infinite)
        throwNotRepresentable(number, column_name, type, "it is infinite");

    const Int64 exponent = static_cast<Int64>(number.exponent) + shift;

    /// The digits that are taken into the result, and whether the result is incremented by rounding.
    Int64 num_digits = static_cast<Int64>(number.num_digits);
    bool increment = false;
    if (exponent < 0)
    {
        if (!round)
            throwNotRepresentable(number, column_name, type, "it has a fractional part");
        num_digits += exponent;
        if (num_digits < 0)
            return U(0);
        increment = number.digits[num_digits] >= 5;
    }

    const U max_div_10 = max / U(10);
    const UInt8 max_mod_10 = static_cast<UInt8>(max % U(10));

    U res(0);
    const auto append_digit = [&](UInt8 digit)
    {
        if (res > max_div_10 || (res == max_div_10 && digit > max_mod_10))
            throwNotRepresentable(number, column_name, type, "it is too large");
        res = res * U(10) + U(digit);
    };

    for (Int64 i = 0; i < num_digits; ++i)
        append_digit(number.digits[i]);
    for (Int64 i = 0; i < exponent; ++i)
        append_digit(0);

    if (increment)
    {
        if (res == max)
            throwNotRepresentable(number, column_name, type, "it is too large");
        res = res + U(1);
    }
    return res;
}

template <typename T>
T convertToInteger(const DecodedNumber & number, std::string_view column_name, const IDataType & type)
{
    using U = make_unsigned_t<T>;

    if (!is_signed_v<T> && number.negative && !number.infinite)
        throwNotRepresentable(number, column_name, type, "it is negative");

    U max = std::numeric_limits<U>::max();
    if constexpr (is_signed_v<T>)
    {
        /// The magnitude of the minimum value is greater by one than the maximum value.
        max = static_cast<U>(std::numeric_limits<T>::max());
        if (number.negative)
            max = static_cast<U>(max + U(1));
    }

    const U magnitude = getScaledMagnitude<U>(number, 0, max, false, column_name, type);
    if (!number.negative)
        return static_cast<T>(magnitude);

    if constexpr (is_signed_v<T>)
    {
        /// The minimum value has no positive counterpart.
        if (magnitude == max)
            return std::numeric_limits<T>::min();
        return static_cast<T>(-static_cast<T>(magnitude));
    }
    else
    {
        /// Only a zero gets here: a negative number is rejected above.
        return T(0);
    }
}

template <typename T>
T convertToDecimal(const DecodedNumber & number, UInt32 precision, UInt32 scale, std::string_view column_name, const IDataType & type)
{
    using NativeType = typename T::NativeType;
    using U = make_unsigned_t<NativeType>;

    const U max = static_cast<U>(DecimalUtils::scaleMultiplier<NativeType>(precision)) - U(1);
    /// The magnitude is less than a power of ten that fits into the type, so the negation cannot overflow.
    const U magnitude = getScaledMagnitude<U>(number, static_cast<Int32>(scale), max, true, column_name, type);
    const NativeType value = static_cast<NativeType>(magnitude);
    return T(number.negative ? -value : value);
}

Float64 convertToFloat(const DecodedNumber & number)
{
    if (number.infinite)
        return number.negative ? -std::numeric_limits<Float64>::infinity() : std::numeric_limits<Float64>::infinity();
    if (number.num_digits == 0)
        return 0;

    /// The nearest floating point number is found by the parser of the decimal text.
    char text[DecodedNumber::MAX_DIGITS + 16];
    size_t size = 0;
    if (number.negative)
    {
        text[size] = '-';
        ++size;
    }
    for (size_t i = 0; i < number.num_digits; ++i)
    {
        text[size] = static_cast<char>('0' + number.digits[i]);
        ++size;
    }
    text[size] = 'e';
    ++size;
    size += static_cast<size_t>(itoa(number.exponent, text + size) - (text + size));

    Float64 res = 0;
    ReadBufferFromMemory buf(text, size);
    readFloatTextPrecise(res, buf);
    return res;
}

void appendNumberText(const DecodedNumber & number, ColumnString::Chars & chars)
{
    const auto append = [&](char c) { chars.push_back(static_cast<UInt8>(c)); };

    if (number.infinite)
    {
        for (char c : std::string_view(number.negative ? "-inf" : "inf"))
            append(c);
        return;
    }
    if (number.num_digits == 0)
    {
        append('0');
        return;
    }

    if (number.negative)
        append('-');

    const Int64 integer_digits = static_cast<Int64>(number.num_digits) + number.exponent;
    if (integer_digits <= 0)
    {
        append('0');
        append('.');
        for (Int64 i = integer_digits; i < 0; ++i)
            append('0');
        for (size_t i = 0; i < number.num_digits; ++i)
            append(static_cast<char>('0' + number.digits[i]));
        return;
    }

    for (size_t i = 0; i < number.num_digits; ++i)
    {
        if (static_cast<Int64>(i) == integer_digits)
            append('.');
        append(static_cast<char>('0' + number.digits[i]));
    }
    for (Int64 i = 0; i < number.exponent; ++i)
        append('0');
}

UInt8 getDaysInMonth(Int32 year, UInt8 month)
{
    static constexpr UInt8 days[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    if (month == 2 && year % 4 == 0 && (year % 100 != 0 || year % 400 == 0))
        return 29;
    return days[month - 1];
}

[[noreturn]] void throwDateNotRepresentable(const DecodedDateTime & value, std::string_view column_name, const IDataType & type)
{
    throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
        "The value {:04}-{:02}-{:02} {:02}:{:02}:{:02} of the column `{}` in Oracle cannot be represented as {}. "
        "Declare the column as String in a table with the Oracle engine to read it as text, or convert it in a query passed to Oracle",
        value.year, static_cast<UInt32>(value.month), static_cast<UInt32>(value.day),
        static_cast<UInt32>(value.hour), static_cast<UInt32>(value.minute), static_cast<UInt32>(value.second),
        column_name, type.getName());
}

/// The dates of Oracle before the year 1 and the days that exist only in the Julian calendar,
/// which Oracle uses before 1582-10-15, have no counterpart in ClickHouse.
void checkDate(const DecodedDateTime & value, std::string_view column_name, const IDataType & type)
{
    if (value.year < 1 || value.year > 9999 || value.day > getDaysInMonth(value.year, value.month))
        throwDateNotRepresentable(value, column_name, type);
}

/// The number of seconds since the epoch of a local time in the time zone.
Int64 toSeconds(const DecodedDateTime & value, const DateLUTImpl & time_zone, std::string_view column_name, const IDataType & type)
{
    checkDate(value, column_name, type);
    const auto seconds = time_zone.tryToMakeDateTime(
        static_cast<Int16>(value.year), value.month, value.day, value.hour, value.minute, value.second);
    if (!seconds)
        throwDateNotRepresentable(value, column_name, type);
    return *seconds;
}

void appendDateTimeText(const DecodedDateTime & value, UInt32 scale, bool with_time_zone, ColumnString::Chars & chars)
{
    String text = fmt::format("{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        value.year, static_cast<UInt32>(value.month), static_cast<UInt32>(value.day),
        static_cast<UInt32>(value.hour), static_cast<UInt32>(value.minute), static_cast<UInt32>(value.second));
    if (scale)
    {
        const String fraction = fmt::format("{:09}", value.nanosecond);
        text += '.';
        text += fraction.substr(0, scale);
    }
    if (with_time_zone)
        text += "+00:00";
    chars.insert(text.begin(), text.end());
}

/// A reader of a value whose text form is appended to a string column.
template <typename AppendText>
ValueReader makeStringReader(AppendText && append_text)
{
    return [append = std::forward<AppendText>(append_text)](IColumn & column, std::string_view value)
    {
        auto & string_column = assert_cast<ColumnString &>(column);
        auto & chars = string_column.getChars();
        append(value, chars);
        string_column.getOffsets().push_back(chars.size());
    };
}

[[noreturn]] void throwUnsupportedType(const ColumnInfo & column)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "The Oracle type {} of the column `{}` is not supported. Convert the column to a supported type in a query "
        "passed to Oracle with `query('...')`, for example, with `JSON_SERIALIZE` for `JSON` or `XMLSERIALIZE` for `XMLTYPE`",
        getTypeName(column.type), column.name);
}

bool isSupportedType(UInt8 type)
{
    /// `TypeNum::VECTOR` is not in the list, although a `VECTOR` column is read, as its text. The client does not
    /// announce the capability for vectors (`CompileCap::VECTOR_FEATURES`), and the server then describes such
    /// a column as a `CLOB` and sends the text of the value. The type number itself is for a client that announces
    /// the capability and reads the binary form of the value, which is not implemented here.
    switch (type)
    {
        case TypeNum::VARCHAR:
        case TypeNum::NUMBER:
        case TypeNum::BINARY_INTEGER:
        case TypeNum::LONG:
        case TypeNum::ROWID:
        case TypeNum::DATE:
        case TypeNum::RAW:
        case TypeNum::LONG_RAW:
        case TypeNum::CHAR:
        case TypeNum::BINARY_FLOAT:
        case TypeNum::BINARY_DOUBLE:
        case TypeNum::CLOB:
        case TypeNum::BLOB:
        case TypeNum::TIMESTAMP:
        case TypeNum::TIMESTAMP_TZ:
        case TypeNum::INTERVAL_YM:
        case TypeNum::INTERVAL_DS:
        case TypeNum::UROWID:
        case TypeNum::TIMESTAMP_LTZ:
        case TypeNum::BOOLEAN:
            return true;
        default:
            return false;
    }
}

[[noreturn]] void throwNoConversion(const ColumnInfo & column, const IDataType & type)
{
    if (!isSupportedType(column.type))
        throwUnsupportedType(column);

    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE,
        "Values of the column `{}` of the Oracle type {} cannot be read into the ClickHouse type {}",
        column.name, getTypeName(column.type), type.getName());
}

ValueReader createNumberReader(const ColumnInfo & column, const DataTypePtr & type)
{
    const WhichDataType which(type);
    const String name = column.name;

#define DISPATCH(TYPE) \
    if (which.is##TYPE()) \
        return [name, type](IColumn & destination, std::string_view value) \
        { \
            assert_cast<ColumnVector<TYPE> &>(destination).insertValue(convertToInteger<TYPE>(decodeNumber(value), name, *type)); \
        };
    DISPATCH(UInt8)
    DISPATCH(UInt16)
    DISPATCH(UInt32)
    DISPATCH(UInt64)
    DISPATCH(UInt128)
    DISPATCH(UInt256)
    DISPATCH(Int8)
    DISPATCH(Int16)
    DISPATCH(Int32)
    DISPATCH(Int64)
    DISPATCH(Int128)
    DISPATCH(Int256)
#undef DISPATCH

#define DISPATCH(TYPE) \
    if (which.is##TYPE()) \
    { \
        const UInt32 precision = getDecimalPrecision(*type); \
        const UInt32 scale = getDecimalScale(*type); \
        return [name, type, precision, scale](IColumn & destination, std::string_view value) \
        { \
            assert_cast<ColumnDecimal<TYPE> &>(destination).insertValue( \
                convertToDecimal<TYPE>(decodeNumber(value), precision, scale, name, *type)); \
        }; \
    }
    DISPATCH(Decimal32)
    DISPATCH(Decimal64)
    DISPATCH(Decimal128)
    DISPATCH(Decimal256)
#undef DISPATCH

    if (which.isFloat64())
        return [](IColumn & destination, std::string_view value)
        {
            assert_cast<ColumnFloat64 &>(destination).insertValue(convertToFloat(decodeNumber(value)));
        };
    if (which.isFloat32())
        return [](IColumn & destination, std::string_view value)
        {
            assert_cast<ColumnFloat32 &>(destination).insertValue(static_cast<Float32>(convertToFloat(decodeNumber(value))));
        };
    if (which.isString())
        return makeStringReader([](std::string_view value, ColumnString::Chars & chars) { appendNumberText(decodeNumber(value), chars); });

    throwNoConversion(column, *type);
}

ValueReader createDateTimeReader(const ColumnInfo & column, const DataTypePtr & type)
{
    const WhichDataType which(type);
    const String name = column.name;
    const bool with_time_zone = isTimestampWithTimeZone(column.type);

    /// The fields of a value with a time zone are in UTC; otherwise they are a local time in the time zone of the type.
    const auto get_time_zone = [&](const DateLUTImpl & type_time_zone) -> const DateLUTImpl *
    {
        return with_time_zone ? &DateLUT::instance("UTC") : &type_time_zone;
    };

    if (which.isDateTime64())
    {
        const auto & datetime_type = assert_cast<const DataTypeDateTime64 &>(*type);
        const UInt32 scale = datetime_type.getScale();
        const Int64 multiplier = DecimalUtils::scaleMultiplier<Int64>(scale);
        const Int64 fraction_divisor = DecimalUtils::scaleMultiplier<Int64>(MAX_TIMESTAMP_SCALE - scale);
        const DateLUTImpl * time_zone = get_time_zone(datetime_type.getTimeZone());

        return [name, type, multiplier, fraction_divisor, time_zone](IColumn & destination, std::string_view value)
        {
            const auto decoded = decodeDateTime(value);
            const Int64 seconds = toSeconds(decoded, *time_zone, name, *type);
            Int64 ticks = 0;
            if (common::mulOverflow(seconds, multiplier, ticks)
                || common::addOverflow(ticks, static_cast<Int64>(decoded.nanosecond) / fraction_divisor, ticks))
                throwDateNotRepresentable(decoded, name, *type);
            assert_cast<ColumnDateTime64 &>(destination).insertValue(DateTime64(ticks));
        };
    }

    if (which.isDateTime())
    {
        const DateLUTImpl * time_zone = get_time_zone(assert_cast<const DataTypeDateTime &>(*type).getTimeZone());
        return [name, type, time_zone](IColumn & destination, std::string_view value)
        {
            const auto decoded = decodeDateTime(value);
            const Int64 seconds = toSeconds(decoded, *time_zone, name, *type);
            if (seconds < 0 || seconds > std::numeric_limits<UInt32>::max())
                throwDateNotRepresentable(decoded, name, *type);
            assert_cast<ColumnUInt32 &>(destination).insertValue(static_cast<UInt32>(seconds));
        };
    }

    if (which.isDate32() || which.isDate())
    {
        const bool is_date32 = which.isDate32();
        return [name, type, is_date32](IColumn & destination, std::string_view value)
        {
            const auto decoded = decodeDateTime(value);
            checkDate(decoded, name, *type);
            const auto day = DateLUT::instance("UTC").tryToMakeDayNum(static_cast<Int16>(decoded.year), decoded.month, decoded.day);
            if (!day)
                throwDateNotRepresentable(decoded, name, *type);
            const Int64 day_number = day->toUnderType();
            if (is_date32)
            {
                assert_cast<ColumnInt32 &>(destination).insertValue(static_cast<Int32>(day_number));
            }
            else
            {
                if (day_number < 0 || day_number > std::numeric_limits<UInt16>::max())
                    throwDateNotRepresentable(decoded, name, *type);
                assert_cast<ColumnUInt16 &>(destination).insertValue(static_cast<UInt16>(day_number));
            }
        };
    }

    if (which.isString())
    {
        const UInt32 scale = getTimestampScale(column);
        return makeStringReader([scale, with_time_zone](std::string_view value, ColumnString::Chars & chars)
        {
            appendDateTimeText(decodeDateTime(value), scale, with_time_zone, chars);
        });
    }

    throwNoConversion(column, *type);
}

template <typename T>
bool tryInsertInteger(IColumn & column, const WhichDataType & which, T value)
{
#define DISPATCH(TYPE) \
    if (which.is##TYPE()) \
    { \
        assert_cast<ColumnVector<TYPE> &>(column).insertValue(static_cast<TYPE>(value)); \
        return true; \
    }
    DISPATCH(UInt8)
    DISPATCH(UInt16)
    DISPATCH(UInt32)
    DISPATCH(UInt64)
    DISPATCH(Int8)
    DISPATCH(Int16)
    DISPATCH(Int32)
    DISPATCH(Int64)
#undef DISPATCH
    return false;
}

/// Encodes an integer or a fixed point number given as the text of its unscaled value.
void appendNumber(BindColumn & bind, std::string_view text, Int32 exponent)
{
    const bool negative = !text.empty() && text.front() == '-';
    if (negative)
        text.remove_prefix(1);
    char encoded[NUMBER_MAX_ENCODED_SIZE];
    const size_t size = encodeNumber(negative, text, exponent, encoded);
    bind.data.append(encoded, size);
}

void appendDateTime(BindColumn & bind, Int64 seconds, UInt32 nanosecond, bool with_fraction, const DateLUTImpl & time_zone, const IDataType & type)
{
    const auto components = time_zone.toDateTimeComponents(seconds);
    if (components.date.year < 1 || components.date.year > 9999)
        throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
            "A value of the type {} with the year {} cannot be sent to Oracle", type.getName(), components.date.year);

    DecodedDateTime value;
    value.year = components.date.year;
    value.month = components.date.month;
    value.day = components.date.day;
    value.hour = static_cast<UInt8>(components.time.hour);
    value.minute = components.time.minute;
    value.second = components.time.second;
    value.nanosecond = nanosecond;

    char encoded[TIMESTAMP_ENCODED_SIZE];
    encodeDateTime(value, with_fraction, encoded);
    bind.data.append(encoded, with_fraction ? TIMESTAMP_ENCODED_SIZE : DATE_ENCODED_SIZE);
}

}


DataTypePtr getDefaultDataType(const ColumnInfo & column, bool use_nulls)
{
    DataTypePtr res;

    switch (column.type)
    {
        case TypeNum::NUMBER:
        {
            const Int32 precision = column.precision;
            const Int32 scale = column.scale;

            if (precision == 0)
            {
                /// A `NUMBER` without a precision and a scale holds any decimal floating point number with up to
                /// 38 significant digits. This is also the type of most numeric expressions; the scale is then
                /// reported either as unspecified or as zero. There is no such type in ClickHouse; this one keeps
                /// the integers and the numbers with a few fractional digits exact.
                res = createDecimal<DataTypeDecimal>(UNBOUNDED_NUMBER_PRECISION, UNBOUNDED_NUMBER_SCALE);
            }
            else if (scale == NUMBER_SCALE_UNSPECIFIED)
            {
                /// `FLOAT(n)`: a number with a binary precision.
                res = make_intrusive<DataTypeFloat64>();
            }
            else if (scale <= 0)
            {
                /// An integer of up to this number of digits.
                const Int32 digits = precision - scale;
                if (digits <= 2)
                    res = make_intrusive<DataTypeInt8>();
                else if (digits <= 4)
                    res = make_intrusive<DataTypeInt16>();
                else if (digits <= 9)
                    res = make_intrusive<DataTypeInt32>();
                else if (digits <= 18)
                    res = make_intrusive<DataTypeInt64>();
                else if (digits <= 38)
                    res = make_intrusive<DataTypeInt128>();
                else if (digits <= 76)
                    res = make_intrusive<DataTypeInt256>();
                else
                    res = make_intrusive<DataTypeFloat64>();
            }
            else
            {
                /// The scale may be greater than the precision: `NUMBER(2, 5)` holds numbers like 0.00012.
                const UInt32 decimal_precision = static_cast<UInt32>(std::max(precision, scale));
                if (decimal_precision <= MAX_DECIMAL_PRECISION)
                    res = createDecimal<DataTypeDecimal>(decimal_precision, static_cast<UInt32>(scale));
                else
                    res = make_intrusive<DataTypeFloat64>();
            }
            break;
        }
        case TypeNum::BINARY_INTEGER:
            res = make_intrusive<DataTypeInt64>();
            break;
        case TypeNum::BINARY_FLOAT:
            res = make_intrusive<DataTypeFloat32>();
            break;
        case TypeNum::BINARY_DOUBLE:
            res = make_intrusive<DataTypeFloat64>();
            break;
        case TypeNum::DATE:
        case TypeNum::TIMESTAMP:
            /// A value without a time zone is the date and time that is written in it, whoever reads it. It is this
            /// local time in UTC: the value is shown as it is in Oracle and a string is compared with it as it is
            /// written, with any time zone of the session and of the server. A type without a time zone would take
            /// the time zone of the session that creates it, which is not in the definition of a table: the same
            /// row would be another moment of time after the table is attached again.
            res = make_intrusive<DataTypeDateTime64>(getTimestampScale(column), "UTC");
            break;
        case TypeNum::TIMESTAMP_TZ:
        case TypeNum::TIMESTAMP_LTZ:
            res = make_intrusive<DataTypeDateTime64>(getTimestampScale(column), "UTC");
            break;
        case TypeNum::INTERVAL_YM:
            res = make_intrusive<DataTypeInt32>();
            break;
        case TypeNum::INTERVAL_DS:
            res = make_intrusive<DataTypeInt64>();
            break;
        case TypeNum::BOOLEAN:
            res = DataTypeFactory::instance().get("Bool");
            break;
        case TypeNum::VARCHAR:
        case TypeNum::CHAR:
        case TypeNum::LONG:
        case TypeNum::RAW:
        case TypeNum::LONG_RAW:
        case TypeNum::CLOB:
        case TypeNum::BLOB:
        case TypeNum::ROWID:
        case TypeNum::UROWID:
            res = make_intrusive<DataTypeString>();
            break;
        default:
            throwUnsupportedType(column);
    }

    if (use_nulls && column.nullable)
        res = make_intrusive<DataTypeNullable>(res);
    return res;
}


namespace
{
ValueReader createValueReaderImpl(const ColumnInfo & column, const DataTypePtr & type, UInt16 national_charset);
}

ValueReader createValueReader(const ColumnInfo & column, const DataTypePtr & type, UInt16 national_charset)
{
    ValueReader reader = createValueReaderImpl(column, type, national_charset);

    /// `Bool` is `UInt8` with another name, and its values are 0 and 1 only: a number that is not zero is `true`,
    /// like in a conversion of a number to `Bool`. The raw number would print as `true` and compare as itself.
    if (isBool(type))
        return [nested_reader = std::move(reader)](IColumn & destination, std::string_view value)
        {
            nested_reader(destination, value);
            auto & data = assert_cast<ColumnUInt8 &>(destination).getData();
            data.back() = data.back() != 0;
        };

    return reader;
}

namespace
{

ValueReader createValueReaderImpl(const ColumnInfo & column, const DataTypePtr & type, UInt16 national_charset)
{
    const WhichDataType which(type);

    if (!isSupportedType(column.type))
        throwUnsupportedType(column);

    switch (column.fetch_type)
    {
        case TypeNum::NUMBER:
        case TypeNum::BINARY_INTEGER:
            return createNumberReader(column, type);

        case TypeNum::DATE:
        case TypeNum::TIMESTAMP:
        case TypeNum::TIMESTAMP_TZ:
        case TypeNum::TIMESTAMP_LTZ:
            return createDateTimeReader(column, type);

        case TypeNum::BINARY_FLOAT:
            if (which.isFloat32())
                return [](IColumn & destination, std::string_view value)
                {
                    assert_cast<ColumnFloat32 &>(destination).insertValue(decodeBinaryFloat(value));
                };
            if (which.isFloat64())
                return [](IColumn & destination, std::string_view value)
                {
                    assert_cast<ColumnFloat64 &>(destination).insertValue(static_cast<Float64>(decodeBinaryFloat(value)));
                };
            break;

        case TypeNum::BINARY_DOUBLE:
            if (which.isFloat64())
                return [](IColumn & destination, std::string_view value)
                {
                    assert_cast<ColumnFloat64 &>(destination).insertValue(decodeBinaryDouble(value));
                };
            if (which.isFloat32())
                return [](IColumn & destination, std::string_view value)
                {
                    assert_cast<ColumnFloat32 &>(destination).insertValue(static_cast<Float32>(decodeBinaryDouble(value)));
                };
            break;

        case TypeNum::VARCHAR:
        case TypeNum::CHAR:
        case TypeNum::LONG:
            if (!which.isString())
                break;
            if (column.charset_form == CHARSET_FORM_NCHAR)
            {
                /// The national character set is either AL16UTF16 or a variant of UTF-8.
                if (national_charset == CHARSET_AL16UTF16)
                    return [](IColumn & destination, std::string_view value)
                    {
                        String text;
                        appendUTF16BEAsUTF8(value, text);
                        assert_cast<ColumnString &>(destination).insertData(text.data(), text.size());
                    };
                if (national_charset == CHARSET_UTF8)
                    return [](IColumn & destination, std::string_view value)
                    {
                        String text;
                        appendCESU8AsUTF8(value, text);
                        assert_cast<ColumnString &>(destination).insertData(text.data(), text.size());
                    };
                if (national_charset != CHARSET_AL32UTF8)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "The national character set {} of the Oracle server is not supported, cannot read the column `{}`",
                        national_charset, column.name);
            }
            return [](IColumn & destination, std::string_view value)
            {
                assert_cast<ColumnString &>(destination).insertData(value.data(), value.size());
            };

        case TypeNum::RAW:
        case TypeNum::LONG_RAW:
        case TypeNum::ROWID:
        case TypeNum::UROWID:
            if (!which.isString())
                break;
            return [](IColumn & destination, std::string_view value)
            {
                assert_cast<ColumnString &>(destination).insertData(value.data(), value.size());
            };

        case TypeNum::BOOLEAN:
            if (which.isString())
                return [](IColumn & destination, std::string_view value)
                {
                    const std::string_view text = !value.empty() && value.front() == 1 ? "true" : "false";
                    assert_cast<ColumnString &>(destination).insertData(text.data(), text.size());
                };
            if (which.isNativeInteger())
                return [which, name = column.name](IColumn & destination, std::string_view value)
                {
                    if (!tryInsertInteger(destination, which, static_cast<UInt8>(!value.empty() && value.front() == 1)))
                        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot read the column `{}` of the Oracle type BOOLEAN", name);
                };
            break;

        case TypeNum::INTERVAL_YM:
        case TypeNum::INTERVAL_DS:
        {
            if (!which.isNativeInteger())
                break;
            const bool is_year_to_month = column.fetch_type == TypeNum::INTERVAL_YM;
            return [which, is_year_to_month, name = column.name, type](IColumn & destination, std::string_view value)
            {
                const Int64 interval = is_year_to_month ? decodeIntervalYearToMonth(value) : decodeIntervalDayToSecond(value);
                const bool fits = which.isInt64()
                    || (which.isInt32() && interval >= std::numeric_limits<Int32>::min() && interval <= std::numeric_limits<Int32>::max());
                if (!fits || !tryInsertInteger(destination, which, interval))
                    throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "The interval of the column `{}` in Oracle cannot be represented as {}; use Int64", name, type->getName());
            };
        }

        default:
            break;
    }

    throwNoConversion(column, *type);
}


}

bool isPushdownSafe(const ColumnInfo & column, const DataTypePtr & type, const DateLUTImpl & session_time_zone)
{
    /// The values of a `Bool` column are 0 and 1, whatever the numbers in Oracle are.
    if (isBool(removeNullable(type)))
        return false;

    /// A `NULL` read into a column that is not `Nullable` becomes a default value, which compares differently.
    if (column.nullable && !type->isNullable())
        return false;

    const DataTypePtr nested = removeNullable(type);
    const WhichDataType which(nested);

    switch (column.type)
    {
        case TypeNum::NUMBER:
        {
            /// The conversion to an integer is exact or fails.
            if (which.isInteger())
                return true;

            /// The conversion to a fixed point number is exact if no digits are rounded,
            /// which is known only for a column with a declared precision and scale.
            if (which.isDecimal())
                return column.precision > 0 && column.scale != NUMBER_SCALE_UNSPECIFIED
                    && column.scale <= static_cast<Int32>(getDecimalScale(*nested));

            return false;
        }
        case TypeNum::DATE:
        case TypeNum::TIMESTAMP:
        {
            /// The values are local times without a time zone, and a value in ClickHouse is this local time in the time
            /// zone of the type. The order of the local times is the order of the moments of time only in a time zone
            /// without clock changes. The constants that the column is compared with are checked by the caller.
            ///
            /// A string is converted by ClickHouse to the type of the column in the time zone that is written in
            /// the type. If the type has none, it is the time zone of the session of the query, while the values
            /// are read in the time zone of the session that has created the type, so they must be the same.
            const DateLUTImpl * time_zone = nullptr;
            bool has_explicit_time_zone = false;
            if (which.isDateTime64())
            {
                const auto & datetime_type = assert_cast<const DataTypeDateTime64 &>(*nested);
                if (datetime_type.getScale() < getTimestampScale(column))
                    return false;
                time_zone = &datetime_type.getTimeZone();
                has_explicit_time_zone = datetime_type.hasExplicitTimeZone();
            }
            else if (which.isDateTime() && column.type == TypeNum::DATE)
            {
                const auto & datetime_type = assert_cast<const DataTypeDateTime &>(*nested);
                time_zone = &datetime_type.getTimeZone();
                has_explicit_time_zone = datetime_type.hasExplicitTimeZone();
            }
            else
            {
                return false;
            }
            return time_zone->hasFixedOffset() && (has_explicit_time_zone || time_zone == &session_time_zone);
        }
        default:
            return false;
    }
}


void fillBindColumn(
    BindColumn & bind, const IColumn & column, const DataTypePtr & type, const ColumnInfo & remote_column, size_t offset, size_t limit)
{
    bind.data.clear();
    bind.offsets.clear();
    bind.nulls.clear();
    bind.offsets.reserve(limit);
    bind.nulls.reserve(limit);
    bind.charset_form = 0;

    const IColumn * nested_column = &column;
    std::optional<NullMapView> null_map;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
    {
        nested_column = &nullable->getNestedColumn();
        null_map = nullable->tryGetNullMapData();
    }
    const DataTypePtr nested_type = removeNullable(type);
    const WhichDataType which(nested_type);

    const auto fill = [&](UInt8 oracle_type, UInt32 buffer_size, auto && append_value)
    {
        bind.type = oracle_type;
        size_t max_size = 0;
        for (size_t row = offset; row < offset + limit; ++row)
        {
            const size_t size_before = bind.data.size();
            const bool is_null = null_map && (*null_map)[row];
            if (!is_null)
                append_value(row);
            const size_t size = bind.data.size() - size_before;
            max_size = std::max(max_size, size);

            /// A value of zero length is `NULL` in Oracle, this is how an empty string is stored.
            bind.nulls.push_back(size == 0);
            bind.offsets.push_back(bind.data.size());
        }
        if (max_size > MAX_LONG_LENGTH)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Too long value for Oracle: {} bytes", max_size);
        bind.buffer_size = buffer_size ? buffer_size : std::max<UInt32>(1, static_cast<UInt32>(max_size));
    };

    /// The server does not convert a number to an interval, and the columns of these types are read as numbers.
    if (remote_column.type == TypeNum::INTERVAL_YM || remote_column.type == TypeNum::INTERVAL_DS)
    {
        if (!which.isNativeInt() && !which.isUInt8() && !which.isUInt16() && !which.isUInt32())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Values of the type {} cannot be inserted into the column `{}` of the Oracle type {}: "
                "an interval is a number of months or of nanoseconds, use Int64",
                type->getName(), remote_column.name, getTypeName(remote_column.type));

        if (remote_column.type == TypeNum::INTERVAL_YM)
        {
            fill(TypeNum::INTERVAL_YM, INTERVAL_YEAR_TO_MONTH_ENCODED_SIZE, [&](size_t row)
            {
                char encoded[INTERVAL_YEAR_TO_MONTH_ENCODED_SIZE];
                encodeIntervalYearToMonth(nested_column->getInt(row), encoded);
                bind.data.append(encoded, sizeof(encoded));
            });
        }
        else
        {
            fill(TypeNum::INTERVAL_DS, INTERVAL_DAY_TO_SECOND_ENCODED_SIZE, [&](size_t row)
            {
                char encoded[INTERVAL_DAY_TO_SECOND_ENCODED_SIZE];
                encodeIntervalDayToSecond(nested_column->getInt(row), encoded);
                bind.data.append(encoded, sizeof(encoded));
            });
        }
        return;
    }

#define DISPATCH(TYPE) \
    if (which.is##TYPE()) \
    { \
        const auto & data = assert_cast<const ColumnVector<TYPE> &>(*nested_column).getData(); \
        fill(TypeNum::NUMBER, NUMBER_MAX_ENCODED_SIZE, [&](size_t row) { appendNumber(bind, toString(data[row]), 0); }); \
        return; \
    }
    DISPATCH(UInt8)
    DISPATCH(UInt16)
    DISPATCH(UInt32)
    DISPATCH(UInt64)
    DISPATCH(UInt128)
    DISPATCH(UInt256)
    DISPATCH(Int8)
    DISPATCH(Int16)
    DISPATCH(Int32)
    DISPATCH(Int64)
    DISPATCH(Int128)
    DISPATCH(Int256)
#undef DISPATCH

#define DISPATCH(TYPE) \
    if (which.is##TYPE()) \
    { \
        const auto & data = assert_cast<const ColumnDecimal<TYPE> &>(*nested_column).getData(); \
        const Int32 exponent = -static_cast<Int32>(getDecimalScale(*nested_type)); \
        fill(TypeNum::NUMBER, NUMBER_MAX_ENCODED_SIZE, [&](size_t row) { appendNumber(bind, toString(data[row].value), exponent); }); \
        return; \
    }
    DISPATCH(Decimal32)
    DISPATCH(Decimal64)
    DISPATCH(Decimal128)
    DISPATCH(Decimal256)
#undef DISPATCH

    if (which.isFloat32() || which.isFloat64())
    {
        fill(TypeNum::BINARY_DOUBLE, sizeof(Float64), [&](size_t row)
        {
            char encoded[sizeof(Float64)];
            encodeBinaryDouble(nested_column->getFloat64(row), encoded);
            bind.data.append(encoded, sizeof(encoded));
        });
        return;
    }

    if (which.isString() || which.isFixedString())
    {
        /// The columns of bytes are read as they are, so they are written as they are as well.
        /// The server would convert a text to bytes as a string of hexadecimal digits.
        const bool is_binary = remote_column.type == TypeNum::RAW || remote_column.type == TypeNum::LONG_RAW || remote_column.type == TypeNum::BLOB;
        fill(is_binary ? TypeNum::RAW : TypeNum::VARCHAR, 0, [&](size_t row)
        {
            const auto value = nested_column->getDataAt(row);
            bind.data.append(value.data(), value.size());
        });
        if (!is_binary)
            bind.charset_form = CHARSET_FORM_IMPLICIT;
        return;
    }

    if (which.isDate() || which.isDate32())
    {
        const auto & time_zone = DateLUT::instance("UTC");
        fill(TypeNum::DATE, DATE_ENCODED_SIZE, [&](size_t row)
        {
            const Int64 day = which.isDate()
                ? static_cast<Int64>(assert_cast<const ColumnUInt16 &>(*nested_column).getData()[row])
                : static_cast<Int64>(assert_cast<const ColumnInt32 &>(*nested_column).getData()[row]);
            appendDateTime(bind, day * 86400, 0, false, time_zone, *nested_type);
        });
        return;
    }

    /// A column without a time zone in Oracle holds a local time: it is the time in the time zone of the column
    /// in ClickHouse, the same as when it is read. A column with a time zone holds an instant. Oracle makes it
    /// of the time that is sent and of the time zone of the session, which is UTC, so the time in UTC is sent.
    const bool remote_column_has_time_zone = remote_column.type == TypeNum::TIMESTAMP_TZ || remote_column.type == TypeNum::TIMESTAMP_LTZ;

    if (which.isDateTime())
    {
        const auto & time_zone = remote_column_has_time_zone
            ? DateLUT::instance("UTC")
            : assert_cast<const DataTypeDateTime &>(*nested_type).getTimeZone();
        const auto & data = assert_cast<const ColumnUInt32 &>(*nested_column).getData();
        fill(TypeNum::DATE, DATE_ENCODED_SIZE, [&](size_t row) { appendDateTime(bind, data[row], 0, false, time_zone, *nested_type); });
        return;
    }

    if (which.isDateTime64())
    {
        const auto & datetime_type = assert_cast<const DataTypeDateTime64 &>(*nested_type);
        const auto & time_zone = remote_column_has_time_zone ? DateLUT::instance("UTC") : datetime_type.getTimeZone();
        const UInt32 scale = datetime_type.getScale();
        const Int64 multiplier = DecimalUtils::scaleMultiplier<Int64>(scale);
        const Int64 nanosecond_multiplier = DecimalUtils::scaleMultiplier<Int64>(MAX_TIMESTAMP_SCALE - scale);
        const auto & data = assert_cast<const ColumnDateTime64 &>(*nested_column).getData();
        fill(TypeNum::TIMESTAMP, TIMESTAMP_ENCODED_SIZE, [&](size_t row)
        {
            const Int64 ticks = data[row].value;
            Int64 seconds = ticks / multiplier;
            Int64 fraction = ticks % multiplier;
            if (fraction < 0)
            {
                --seconds;
                fraction += multiplier;
            }
            appendDateTime(bind, seconds, static_cast<UInt32>(fraction * nanosecond_multiplier), true, time_zone, *nested_type);
        });
        return;
    }

    if (which.isUUID() || which.isUUID2() || which.isIPv4() || which.isIPv6() || which.isEnum())
    {
        const auto serialization = nested_type->getDefaultSerialization();
        const FormatSettings format_settings;
        fill(TypeNum::VARCHAR, 0, [&](size_t row)
        {
            WriteBufferFromOwnString text;
            serialization->serializeText(*nested_column, row, text, format_settings);
            bind.data.append(text.str().data(), text.str().size());
        });
        bind.charset_form = CHARSET_FORM_IMPLICIT;
        return;
    }

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Values of the type {} cannot be inserted into Oracle", type->getName());
}

}

}
