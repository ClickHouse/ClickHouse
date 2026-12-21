#include <Functions/FunctionStreamColumnAccessor.h>
#include <Functions/FunctionFactory.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_STREAM;
}

FunctionStreamColumnAccessor::FunctionStreamColumnAccessor(StreamColumn column_, DataTypePtr return_type_)
    : column(column_)
    , return_type(std::move(return_type_))
{
}

String FunctionStreamColumnAccessor::getName() const
{
    return getStreamColumnAccessorName(column);
}

StreamColumn FunctionStreamColumnAccessor::getStreamColumn() const
{
    return column;
}

size_t FunctionStreamColumnAccessor::getNumberOfArguments() const
{
    return 0;
}

bool FunctionStreamColumnAccessor::isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const
{
    return false;
}

bool FunctionStreamColumnAccessor::isSuitableForConstantFolding() const
{
    return false;
}

bool FunctionStreamColumnAccessor::isDeterministic() const
{
    return false;
}

bool FunctionStreamColumnAccessor::isDeterministicInScopeOfQuery() const
{
    return false;
}

DataTypePtr FunctionStreamColumnAccessor::getReturnTypeImpl(const DataTypes & /*arguments*/) const
{
    if (!return_type)
        throw Exception(ErrorCodes::ILLEGAL_STREAM,
            "Function {} reads the column {} of a stream and can be used only in a query of the analyzer over a stream",
            getName(),
            getStreamColumnName(column));

    return return_type;
}

ColumnPtr FunctionStreamColumnAccessor::executeImpl(const ColumnsWithTypeAndName & /*arguments*/, const DataTypePtr & /*result_type*/, size_t /*input_rows_count*/) const
{
    throw Exception(ErrorCodes::ILLEGAL_STREAM,
        "Function {} reads the column {} of a stream and cannot be calculated",
        getName(),
        getStreamColumnName(column));
}

REGISTER_FUNCTION(StreamColumnAccessor)
{
    FunctionDocumentation::Description description = R"(
Returns the time attribute of the current row of a stream: its event time.

For a row of a table read with `STREAM ... WATERMARK FOR column AS expression` it is the value of that column.
For a row that a window aggregation returns it is the last moment of its window: `windowEnd()` minus one unit of the type.
The value is not a column of a table, so the function cannot be used in `PREWHERE`.
    )";
    FunctionDocumentation::Syntax syntax = "timeAttribute()";
    FunctionDocumentation::Arguments arguments = {};
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the time attribute of the current row, of the type of the `WATERMARK FOR` column.",
        {"Date", "Date32", "DateTime", "DateTime64"}};
    FunctionDocumentation::Examples examples = {
    {
        "The time of each row of a stream",
        R"(
SET enable_streaming_queries = 1;

CREATE TABLE events
(
    ts DateTime,
    x UInt64
)
ENGINE = MergeTree
ORDER BY ts
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO events VALUES
    ('2025-01-01 00:00:10', 1),
    ('2025-01-01 00:00:20', 2);

SELECT x, timeAttribute()
FROM events STREAM BOUNDED WATERMARK FOR ts AS ts - INTERVAL 5 SECOND
ORDER BY x;
        )",
        R"(
┌─x─┬─────timeAttribute()─┐
│ 1 │ 2025-01-01 00:00:10 │
│ 2 │ 2025-01-01 00:00:20 │
└───┴─────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction(
        getStreamColumnAccessorName(StreamColumn::TimeAttribute),
        [](ContextPtr) -> FunctionPtr { return std::make_shared<FunctionStreamColumnAccessor>(StreamColumn::TimeAttribute, nullptr); },
        documentation);
    factory.registerAlias("rowTime", getStreamColumnAccessorName(StreamColumn::TimeAttribute));
}

REGISTER_FUNCTION(WindowStart)
{
    FunctionDocumentation::Description description = R"(
Returns the start of the window of the current row of a stream. The start belongs to the window.

A stream has windows when it is read with `STREAM ... WATERMARK ... TUMBLE` or `STREAM ... WATERMARK ... HOP`.
Only the rows that a window aggregation returns have a window. For other rows the function throws an exception.

A window aggregation is a `GROUP BY`, or an aggregate function without it, over a stream with windows.
It returns one row per window and key when the watermark passes the end of the window.
A window without rows returns nothing, and the last window stays open until a later row moves the watermark.
A row that comes after the watermark has passed the end of its window is dropped.
An aggregation over `HOP` windows is not supported yet.
    )";
    FunctionDocumentation::Syntax syntax = "windowStart()";
    FunctionDocumentation::Arguments arguments = {};
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the start of the window of the current row, of the type of the `WATERMARK FOR` column.",
        {"Date", "Date32", "DateTime", "DateTime64"}};
    FunctionDocumentation::Examples examples = {
    {
        "The windows of a TUMBLE aggregation",
        R"(
SET enable_streaming_queries = 1;

CREATE TABLE events
(
    ts DateTime,
    x UInt64
)
ENGINE = MergeTree
ORDER BY ts
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO events VALUES
    ('2025-01-01 00:00:10', 1),
    ('2025-01-01 00:00:20', 2),
    ('2025-01-01 00:01:30', 3),
    ('2025-01-01 00:02:05', 4);

SELECT windowStart(), windowEnd(), count(), sum(x)
FROM events STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE
LIMIT 2;
        )",
        R"(
┌───────windowStart()─┬─────────windowEnd()─┬─count()─┬─sum(x)─┐
│ 2025-01-01 00:00:00 │ 2025-01-01 00:01:00 │       2 │      3 │
│ 2025-01-01 00:01:00 │ 2025-01-01 00:02:00 │       1 │      3 │
└─────────────────────┴─────────────────────┴─────────┴────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction(
        getStreamColumnAccessorName(StreamColumn::WindowStart),
        [](ContextPtr) -> FunctionPtr { return std::make_shared<FunctionStreamColumnAccessor>(StreamColumn::WindowStart, nullptr); },
        documentation);
}

REGISTER_FUNCTION(WindowEnd)
{
    FunctionDocumentation::Description description = R"(
Returns the end of the window of the current row of a stream. The end does not belong to the window.

A stream has windows when it is read with `STREAM ... WATERMARK ... TUMBLE` or `STREAM ... WATERMARK ... HOP`.
Only the rows that a window aggregation returns have a window. For other rows the function throws an exception.

A window aggregation is a `GROUP BY`, or an aggregate function without it, over a stream with windows.
It returns one row per window and key when the watermark passes the end of the window.
A window without rows returns nothing, and the last window stays open until a later row moves the watermark.
A row that comes after the watermark has passed the end of its window is dropped.
An aggregation over `HOP` windows is not supported yet.
    )";
    FunctionDocumentation::Syntax syntax = "windowEnd()";
    FunctionDocumentation::Arguments arguments = {};
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the end of the window of the current row, of the type of the `WATERMARK FOR` column.",
        {"Date", "Date32", "DateTime", "DateTime64"}};
    FunctionDocumentation::Examples examples = {
    {
        "The windows of a TUMBLE aggregation",
        R"(
SET enable_streaming_queries = 1;

CREATE TABLE events
(
    ts DateTime,
    x UInt64
)
ENGINE = MergeTree
ORDER BY ts
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO events VALUES
    ('2025-01-01 00:00:10', 1),
    ('2025-01-01 00:00:20', 2),
    ('2025-01-01 00:01:30', 3),
    ('2025-01-01 00:02:05', 4);

SELECT windowStart(), windowEnd(), count(), sum(x)
FROM events STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE
LIMIT 2;
        )",
        R"(
┌───────windowStart()─┬─────────windowEnd()─┬─count()─┬─sum(x)─┐
│ 2025-01-01 00:00:00 │ 2025-01-01 00:01:00 │       2 │      3 │
│ 2025-01-01 00:01:00 │ 2025-01-01 00:02:00 │       1 │      3 │
└─────────────────────┴─────────────────────┴─────────┴────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction(
        getStreamColumnAccessorName(StreamColumn::WindowEnd),
        [](ContextPtr) -> FunctionPtr { return std::make_shared<FunctionStreamColumnAccessor>(StreamColumn::WindowEnd, nullptr); },
        documentation);
}

}
