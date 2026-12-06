#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnsDateTime.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int CANNOT_PARSE_DATETIME;
}

namespace
{

/// The `timestamp` function accepts a single whole DateTime value in the documented format
/// 'yyyy-mm-dd[ hh:mm:ss[.mmmmmm]]'. The DateTime parser stops at the first character that cannot
/// continue the value (such as a field delimiter in row-based input), so a malformed argument like
/// '2024 April 4' would otherwise be silently truncated to the Unix timestamp 2024. Reject any
/// characters left after the value. The `Time64` parser also pads a fractional part that consists of a
/// bare '.' with zeros, so reject a value that ends with '.', like '12:00:00.'.
/// `value` is the whole argument: its start cannot be taken from `buf.buffer()`, because
/// `ReadBuffer::next` resets the working buffer to an empty one at the end of the data.
void assertDateTimeFullyParsed(ReadBufferFromMemory & buf, std::string_view value, bool skip_zero_padding)
{
    const char * value_begin = value.data();
    const char * value_end = buf.position();

    /// FixedString values are right-padded with zero bytes.
    if (skip_zero_padding)
        while (!buf.eof() && *buf.position() == 0)
            ++buf.position();

    if (!buf.eof())
        throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Argument of function timestamp has trailing characters after the value");

    if (value_end != value_begin && value_end[-1] == '.')
        throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Argument of function timestamp has no digits after the fractional separator");
}

/** timestamp(expr[, expr_time])
 *
 * Emulates MySQL's TIMESTAMP() but supports only input format 'yyyy-mm-dd[ hh:mm:ss[.mmmmmm]]' instead of
 * MySQLs possible input formats (https://dev.mysql.com/doc/refman/8.0/en/date-and-time-literals.html).
 * The value is read by the basic `DateTime64` text parser, so, as everywhere that parser is used, a numeric
 * string with an optional fractional part (e.g. '1234567890', '1234.5', '-0.5') is a unix timestamp.
  */
class FunctionTimestamp final : public IFunction
{
public:
    static constexpr UInt32 DATETIME_SCALE = 6;

    static constexpr auto name = "timestamp";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionTimestamp>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    /// Throws when a row cannot be parsed.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    /// An empty time and a zero-filled `FixedString`, the defaults behind a `NULL`, cannot be parsed.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(StringOrFixedString, [String]) -> DateTime64(6)";
    }

    /// Values of a `FixedString` column are right-padded with zero bytes, which are not a part of the value.
    static bool isFixedString(const ColumnConst & column)
    {
        return checkAndGetColumn<ColumnFixedString>(&column.getDataColumn()) != nullptr;
    }

    static DateTime64 parseDateTime(std::string_view str, const DateLUTImpl & time_zone, bool skip_zero_padding)
    {
        ReadBufferFromMemory read_buffer(str);
        DateTime64 value = 0;
        readDateTime64Text(value, DATETIME_SCALE, read_buffer, time_zone);
        assertDateTimeFullyParsed(read_buffer, str, skip_zero_padding);
        return value;
    }

    static Decimal64 parseTime(std::string_view str, bool skip_zero_padding)
    {
        ReadBufferFromMemory read_buffer(str);
        Decimal64 value = 0;
        readTime64Text(value, DATETIME_SCALE, read_buffer);
        assertDateTimeFullyParsed(read_buffer, str, skip_zero_padding);
        return value;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const DateLUTImpl & local_time_zone = DateLUT::instance();

        auto col_result = ColumnDateTime64::create(input_rows_count, DATETIME_SCALE);
        ColumnDateTime64::Container & vec_result = col_result->getData();

        const IColumn * col_timestamp = arguments[0].column.get();

        if (const ColumnConst * col_timestamp_const = checkAndGetColumn<ColumnConst>(col_timestamp))
        {
            std::fill(vec_result.begin(), vec_result.end(), parseDateTime(col_timestamp_const->getDataAt(0), local_time_zone, isFixedString(*col_timestamp_const)));
        }
        else if (const ColumnString * col_timestamp_string = checkAndGetColumn<ColumnString>(col_timestamp))
        {
            for (size_t i = 0; i < input_rows_count; ++i)
                vec_result[i] = parseDateTime(col_timestamp_string->getDataAt(i), local_time_zone, /*skip_zero_padding=*/false);
        }
        else if (const ColumnFixedString * col_timestamp_fixed_string = checkAndGetColumn<ColumnFixedString>(col_timestamp))
        {
            for (size_t i = 0; i < input_rows_count; ++i)
                vec_result[i] = parseDateTime(col_timestamp_fixed_string->getDataAt(i), local_time_zone, /*skip_zero_padding=*/true);
        }
        else
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of 1st argument of function {}. Must be String or FixedString",
                col_timestamp->getName(),
                getName());
        }

        if (arguments.size() == 1)
            return col_result;

        const IColumn * col_time = arguments[1].column.get();

        if (const ColumnConst * col_time_const = checkAndGetColumn<ColumnConst>(col_time))
        {
            const Decimal64 time_value = parseTime(col_time_const->getDataAt(0), isFixedString(*col_time_const));
            for (auto & value : vec_result)
                value.addOverflow(time_value);
        }
        else if (const ColumnString * col_time_string = checkAndGetColumn<ColumnString>(col_time))
        {
            for (size_t i = 0; i < input_rows_count; ++i)
                vec_result[i].addOverflow(parseTime(col_time_string->getDataAt(i), /*skip_zero_padding=*/false));
        }
        else if (const ColumnFixedString * col_time_fixed_string = checkAndGetColumn<ColumnFixedString>(col_time))
        {
            for (size_t i = 0; i < input_rows_count; ++i)
                vec_result[i].addOverflow(parseTime(col_time_fixed_string->getDataAt(i), /*skip_zero_padding=*/true));
        }
        else
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of 2nd argument of function {}. Must be String or FixedString",
                col_time->getName(),
                getName());
        }

        return col_result;
    }
};

}

REGISTER_FUNCTION(Timestamp)
{
    FunctionDocumentation::Description description = R"(
Converts the first argument `expr` to type [`DateTime64(6)`](/reference/data-types/datetime64).
If a second argument `expr_time` is provided, it adds the specified time to the converted value.

The value is parsed in the same way as a `DateTime64` string in the basic format: a date `YYYY-MM-DD`, a date with time `YYYY-MM-DD hh:mm:ss[.ffffff]`,
or a Unix timestamp with an optional fractional part, such as `1234567890.123456`, `1234.5`, or `-0.5`. The whole argument must be consumed, so trailing characters are rejected.
    )";
    FunctionDocumentation::Syntax syntax = R"(
    timestamp(expr[, expr_time])
    )";
    FunctionDocumentation::Arguments arguments =
    {
        {"expr", "Date, date with time, or a Unix timestamp with an optional fractional part.", {"String"}},
        {"expr_time", "Optional. Time to add to the converted value.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the converted value of `expr`, or `expr` with added time", {"DateTime64(6)"}};
    FunctionDocumentation::Examples examples = {
        {"Convert date string to DateTime64(6)", R"(
SELECT timestamp('2023-12-31') AS ts;
    )",
        R"(
┌─────────────────────────ts─┐
│ 2023-12-31 00:00:00.000000 │
└────────────────────────────┘
    )"},
        {"Convert a Unix timestamp string to DateTime64(6)", R"(
SELECT timestamp('1234.5') AS ts SETTINGS session_timezone = 'UTC';
    )",
        R"(
┌─────────────────────────ts─┐
│ 1970-01-01 00:20:34.500000 │
└────────────────────────────┘
    )"},
        {"Add time to date string", R"(
SELECT timestamp('2023-12-31 12:00:00', '12:00:00.11') AS ts;
    )",
        R"(
┌─────────────────────────ts─┐
│ 2024-01-01 00:00:00.110000 │
└────────────────────────────┘
    )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {23, 9};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::DateAndTime;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTimestamp>(documentation, FunctionFactory::Case::Insensitive);
}

}
