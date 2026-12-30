#include <Storages/TimeSeries/timeSeriesTypesToAST.h>

#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypesDecimal.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{
    /// Adds a timezone to the list of argument of the function `toDateTime64()` or `toDateTime()`.
    boost::intrusive_ptr<ASTFunction> addTimeZone(boost::intrusive_ptr<ASTFunction> && ast, String timezone)
    {
        if (!timezone.empty())
            ast->arguments->children.push_back(make_intrusive<ASTLiteral>(std::move(timezone)));
        return ast;
    }
}


ASTPtr timeSeriesTimestampToAST(DateTime64 timestamp, const DataTypePtr & timestamp_data_type)
{
    if (isDateTime64(timestamp_data_type))
    {
        auto scale = getDecimalScale(*timestamp_data_type);
        if (scale == 0)
            return timeSeriesTimestampASTCast(make_intrusive<ASTLiteral>(timestamp.value), timestamp_data_type);

        /// Wrap with `toDecimal128` so the literal is parsed as a decimal number first and only then
        /// converted to `DateTime64`. This avoids two pitfalls of string-to-`DateTime64` parsing:
        ///   1. Small numbers (e.g. "1000") would otherwise be parsed as a year by basic mode.
        ///   2. Numeric timestamp strings are not accepted by `cast_string_to_date_time_mode = best_effort`.
        /// `Decimal128` is used (rather than `Decimal64`) because `Decimal64`'s precision of 18
        /// digits is not enough for `DateTime64(9)` past 2001-09-09 (raw value > 10^18).
        String str = toString(timestamp, scale);
        return timeSeriesTimestampASTCast(
            makeASTFunction("toDecimal128", make_intrusive<ASTLiteral>(std::move(str)), make_intrusive<ASTLiteral>(scale)),
            timestamp_data_type);
    }
    else if (isDecimal(timestamp_data_type))
    {
        auto scale = getDecimalScale(*timestamp_data_type);
        if (scale == 0)
            return timeSeriesTimestampASTCast(make_intrusive<ASTLiteral>(timestamp.value), timestamp_data_type);

        String str = toString(timestamp, scale);
        return timeSeriesTimestampASTCast(make_intrusive<ASTLiteral>(std::move(str)), timestamp_data_type);
    }
    else
    {
        return timeSeriesTimestampASTCast(make_intrusive<ASTLiteral>(timestamp.value), timestamp_data_type);
    }
}


ASTPtr timeSeriesDurationToAST(Decimal64 duration, const DataTypePtr & timestamp_data_type)
{
    if (isDateTime64(timestamp_data_type) || isDecimal(timestamp_data_type))
    {
        auto scale = getDecimalScale(*timestamp_data_type);
        /// Wrap with `toDecimal128` because parsing a string as `Decimal64` is limited to 18 digits,
        /// which rejects durations of 10^9 seconds or more for `DateTime64(9)` even though they fit into `Int64`.
        String str = toString(duration, scale);
        return timeSeriesDurationASTCast(
            makeASTFunction("toDecimal128", make_intrusive<ASTLiteral>(std::move(str)), make_intrusive<ASTLiteral>(scale)),
            timestamp_data_type);
    }
    else
    {
        return timeSeriesDurationASTCast(make_intrusive<ASTLiteral>(duration.value), timestamp_data_type);
    }
}


ASTPtr timeSeriesScalarToAST(Float64 value)
{
    return make_intrusive<ASTLiteral>(value);
}


ASTPtr timeSeriesNoTagsGroupToAST()
{
    return makeASTFunction("CAST", make_intrusive<ASTLiteral>(0u), make_intrusive<ASTLiteral>("UInt64"));
}


ASTPtr timeSeriesScopedIDToAST(UInt64 scope)
{
    return makeASTFunction(
        "tuple",
        makeASTFunction("CAST", make_intrusive<ASTLiteral>(scope), make_intrusive<ASTLiteral>("UInt64")),
        make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
}


ASTPtr timeSeriesTimestampASTCast(ASTPtr && ast, const DataTypePtr & timestamp_data_type)
{
    WhichDataType which_data_type{timestamp_data_type};
    if (which_data_type.isDateTime64())
    {
        auto scale = getDecimalScale(*timestamp_data_type);
        return addTimeZone(
            makeASTFunction("toDateTime64", std::move(ast), make_intrusive<ASTLiteral>(scale)), getDateTimeTimezone(*timestamp_data_type));
    }
    else if (which_data_type.isDecimal64())
    {
        auto scale = getDecimalScale(*timestamp_data_type);
        return makeASTFunction("toDecimal64", std::move(ast), make_intrusive<ASTLiteral>(scale));
    }
    else if (which_data_type.isDecimal32())
    {
        auto scale = getDecimalScale(*timestamp_data_type);
        return makeASTFunction("toDecimal32", std::move(ast), make_intrusive<ASTLiteral>(scale));
    }
    else if (which_data_type.isDateTime())
    {
        return addTimeZone(makeASTFunction("toDateTime", std::move(ast)), getDateTimeTimezone(*timestamp_data_type));
    }
    else if (which_data_type.isUInt32())
    {
        return makeASTFunction("toUInt32", std::move(ast));
    }
    else
    {
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Can't cast {} to the timestamp type {}",
                        ast->formatForLogging(), timestamp_data_type->getName());
    }
}


ASTPtr timeSeriesDurationASTCast(ASTPtr && ast, const DataTypePtr & timestamp_data_type)
{
    WhichDataType which_data_type{timestamp_data_type};
    if (which_data_type.isDateTime64())
    {
        auto scale = getDecimalScale(*timestamp_data_type);
        return makeASTFunction("toDecimal64", std::move(ast), make_intrusive<ASTLiteral>(scale));
    }
    else if (which_data_type.isDecimal64())
    {
        auto scale = getDecimalScale(*timestamp_data_type);
        return makeASTFunction("toDecimal64", std::move(ast), make_intrusive<ASTLiteral>(scale));
    }
    else if (which_data_type.isDecimal32())
    {
        auto scale = getDecimalScale(*timestamp_data_type);
        return makeASTFunction("toDecimal32", std::move(ast), make_intrusive<ASTLiteral>(scale));
    }
    else if (which_data_type.isDateTime() || which_data_type.isUInt32())
    {
        return makeASTFunction("toInt32", std::move(ast));
    }
    else
    {
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Can't cast {} to the duration type for the timestamp type {}",
                        ast->formatForLogging(), timestamp_data_type->getName());
    }
}


ASTPtr timeSeriesScalarASTCast(ASTPtr && ast)
{
    return makeASTFunction("toFloat64", std::move(ast));
}

}
