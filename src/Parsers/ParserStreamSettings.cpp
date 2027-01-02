#include <Core/Field.h>

#include <limits>

#include <Common/IntervalKind.h>

#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTStreamSettings.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ParserStreamSettings.h>
#include <Parsers/parseIntervalKind.h>

#include <base/arithmeticOverflow.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// Recursively parses a nested JSON-like object
///   {'key': int | {'key': int | {...}}, ...}
/// and flattens it into `flat` with dotted-path keys.
bool parseCursorObject(IParser::Pos & pos, Expected & expected, Map & flat, const String & path_prefix)
{
    ParserToken l_br(TokenType::OpeningCurlyBrace);
    ParserToken r_br(TokenType::ClosingCurlyBrace);
    ParserToken comma(TokenType::Comma);
    ParserToken colon(TokenType::Colon);
    ParserStringLiteral key_p;
    ParserUnsignedInteger value_p;

    if (!l_br.ignore(pos, expected))
        return false;

    bool first = true;
    while (!r_br.ignore(pos, expected))
    {
        if (!first && !comma.ignore(pos, expected))
            return false;
        first = false;

        ASTPtr key_ast;
        if (!key_p.parse(pos, key_ast, expected))
            return false;

        const String & key = key_ast->as<ASTLiteral>()->value.safeGet<String>();

        if (!colon.ignore(pos, expected))
            return false;

        const String new_path = path_prefix.empty() ? key : (path_prefix + "." + key);

        /// Peek at next token: `{` starts a nested object, integer is a leaf.
        if (pos->type == TokenType::OpeningCurlyBrace)
        {
            /// This helper recurses directly instead of going through IParserBase::parse,
            /// so the depth has to be accounted for here to keep `max_parser_depth` in effect.
            pos.increaseDepth();
            const bool parsed = parseCursorObject(pos, expected, flat, new_path);
            pos.decreaseDepth();
            if (!parsed)
                return false;
        }
        else
        {
            /// A value may be negative: a cursor has e.g. `block_offset` -1 for "no row of the block read yet",
            /// and a formatted cursor (in the query for a shard of a `Distributed` table) must be parsed back.
            ParserToken minus(TokenType::Minus);
            const bool negative = minus.ignore(pos, expected);

            ASTPtr val_ast;
            if (!value_p.parse(pos, val_ast, expected))
                return false;

            Field value = val_ast->as<ASTLiteral>()->value;
            if (negative)
            {
                const UInt64 magnitude = value.safeGet<UInt64>();
                constexpr UInt64 min_magnitude = static_cast<UInt64>(std::numeric_limits<Int64>::max()) + 1;
                if (magnitude > min_magnitude)
                    return false;
                /// The magnitude of `Int64::min` is not representable as a positive `Int64`.
                value = magnitude == min_magnitude ? std::numeric_limits<Int64>::min() : -static_cast<Int64>(magnitude);
            }

            flat.push_back(Tuple{new_path, value});
        }
    }

    return true;
}

std::optional<Map> parseCursorClause(IParser::Pos & pos, Expected & expected)
{
    Map flat;
    if (!parseCursorObject(pos, expected, flat, ""))
        return std::nullopt;
    return flat;
}

bool parseInterval(IParser::Pos & pos, Expected & expected, UInt64 & count, IntervalKind & kind)
{
    ParserKeyword{Keyword::INTERVAL}.ignore(pos, expected);

    ASTPtr count_ast;
    if (!ParserUnsignedInteger{}.parse(pos, count_ast, expected))
        return false;

    if (!parseIntervalKind(pos, expected, kind))
        return false;

    count = count_ast->as<ASTLiteral &>().value.safeGet<UInt64>();

    return true;
}

std::optional<TimeSettings> parseWatermarkClause(IParser::Pos & pos, Expected & expected)
{
    ParserKeyword s_for{Keyword::FOR};
    if (!s_for.ignore(pos, expected))
        return std::nullopt;

    ASTPtr column_ast;
    ParserIdentifier identifier_p;
    if (!identifier_p.parse(pos, column_ast, expected))
        return std::nullopt;

    ParserKeyword s_as{Keyword::AS};
    if (!s_as.ignore(pos, expected))
        return std::nullopt;

    ASTPtr expression_ast;
    ParserExpression expression_p;
    if (!expression_p.parse(pos, expression_ast, expected))
        return std::nullopt;

    TimeSettings time_settings;
    time_settings.event_time_column = getIdentifierName(column_ast);
    time_settings.watermark_expression = std::move(expression_ast);

    return time_settings;
}

bool parseIdleTimeoutClause(IParser::Pos & pos, Expected & expected, TimeSettings & time_settings)
{
    ParserKeyword s_idle_timeout{Keyword::IDLE_TIMEOUT};
    if (!s_idle_timeout.ignore(pos, expected))
        return true;

    UInt64 num_intervals = 0;
    IntervalKind interval_kind;
    if (!parseInterval(pos, expected, num_intervals, interval_kind))
        return false;

    Int64 idle_timeout_ms = 0;
    if (num_intervals > static_cast<UInt64>(std::numeric_limits<Int64>::max())
        || common::mulOverflow(static_cast<Int64>(num_intervals), interval_kind.toAvgMilliseconds(), idle_timeout_ms))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Watermark idle timeout {} {} is out of `Int64` milliseconds range", num_intervals, interval_kind.toKeyword());
    if (idle_timeout_ms > 0)
        time_settings.idle_timeout = std::chrono::milliseconds(idle_timeout_ms);

    return true;
}

std::optional<WindowSettings> parseTumbleClause(IParser::Pos & pos, Expected & expected)
{
    WindowSettings window;
    if (!parseInterval(pos, expected, window.size, window.size_kind))
        return std::nullopt;

    window.slide = window.size;
    window.slide_kind = window.size_kind;

    return window;
}

std::optional<WindowSettings> parseHopClause(IParser::Pos & pos, Expected & expected)
{
    WindowSettings window;
    if (!parseInterval(pos, expected, window.size, window.size_kind))
        return std::nullopt;

    if (!ParserKeyword{Keyword::EVERY}.ignore(pos, expected))
        return std::nullopt;

    if (!parseInterval(pos, expected, window.slide, window.slide_kind))
        return std::nullopt;

    return window;
}

}

bool ParserStreamSettings::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_bounded{Keyword::BOUNDED};
    ParserKeyword s_unordered{Keyword::UNORDERED};
    ParserKeyword s_cursor{Keyword::CURSOR};
    ParserKeyword s_tail{Keyword::TAIL};
    ParserKeyword s_watermark{Keyword::WATERMARK};
    ParserKeyword s_proctime{Keyword::PROCTIME};
    ParserKeyword s_tumble{Keyword::TUMBLE};
    ParserKeyword s_hop{Keyword::HOP};

    auto stream_settings = make_intrusive<ASTStreamSettings>();

    /// BOUNDED
    if (s_bounded.ignore(pos, expected))
        stream_settings->setSubscribeForUpdates(false);

    /// UNORDERED
    if (s_unordered.ignore(pos, expected))
        stream_settings->setUnordered(true);

    /// CURSOR | TAIL
    if (s_cursor.ignore(pos, expected))
    {
        auto cursor = parseCursorClause(pos, expected);
        if (!cursor.has_value())
            return false;

        stream_settings->setCursor(buildCursorTree(cursor.value()));
    }
    else if (s_tail.ignore(pos, expected))
    {
        stream_settings->setTail(true);
    }

    /// WATERMARK | PROCTIME
    if (s_watermark.ignore(pos, expected))
    {
        std::optional<TimeSettings> time_settings = parseWatermarkClause(pos, expected);
        if (!time_settings.has_value())
            return false;

        if (!parseIdleTimeoutClause(pos, expected, time_settings.value()))
            return false;

        stream_settings->setTime(std::make_shared<TimeSettings>(std::move(time_settings.value())));
    }
    else if (s_proctime.ignore(pos, expected))
    {
        TimeSettings time_settings{ .proctime = true, };

        if (!parseIdleTimeoutClause(pos, expected, time_settings))
            return false;

        stream_settings->setTime(std::make_shared<TimeSettings>(std::move(time_settings)));
    }

    /// TUMBLE | HOP
    if (s_tumble.ignore(pos, expected))
    {
        auto window = parseTumbleClause(pos, expected);
        if (!window.has_value())
            return false;

        stream_settings->setWindow(std::make_shared<WindowSettings>(window.value()));
    }
    else if (s_hop.ignore(pos, expected))
    {
        auto window = parseHopClause(pos, expected);
        if (!window.has_value())
            return false;

        stream_settings->setWindow(std::make_shared<WindowSettings>(window.value()));
    }

    node = std::move(stream_settings);
    return true;
}

MapWithMemoryTracking<String, Documentation> ParserStreamSettings::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["Streaming"] =
    {
        .description = R"DOCS_MD(
<Note>
Streaming queries are an experimental feature. Enable them with the setting [`enable_streaming_queries`](/reference/settings/session-settings/enable#enable_streaming_queries).
</Note>

A streaming query reads a table as a stream of rows. It returns the rows that the table has, then waits for new rows and returns them as they are inserted.

## Syntax {#syntax}

`STREAM` is a modifier of a table in the [`FROM`](/reference/statements/select/from) clause:

```sql
SELECT ...
FROM table STREAM
    [BOUNDED]
    [UNORDERED]
    [CURSOR {...} | TAIL]
    [WATERMARK FOR column AS expression | PROCTIME [IDLE TIMEOUT INTERVAL n unit]]
    [TUMBLE INTERVAL n unit | HOP INTERVAL n unit EVERY INTERVAL n unit]
```

## Reading a table as a stream {#reading-a-table-as-a-stream}

A query with `STREAM` does not end by itself. It ends when its [`LIMIT`](/reference/statements/select/limit) is reached or when it is cancelled.

```sql
SET enable_streaming_queries = 1;

CREATE TABLE events (ts DateTime('UTC'), x UInt64)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

SELECT * FROM events STREAM;
```

- `STREAM` can be used with tables of the [`MergeTree`](/reference/engines/table-engines/mergetree-family/mergetree) family.
- A stream follows the rows by their block number and block offset. Create the table with the settings [`enable_block_number_column`](/reference/settings/merge-tree-settings/enable-block#enable_block_number_column) and [`enable_block_offset_column`](/reference/settings/merge-tree-settings/enable-block#enable_block_offset_column), which keep both for every row.
- The rows of a partition are returned in the order they were inserted.
- `STREAM` cannot be combined with `FINAL` or `SAMPLE`.

### Where a stream starts {#where-a-stream-starts}

By default a stream starts from the first row of the table. Two options change that:

- `TAIL` skips the rows that the table already has. The query returns only the rows that are inserted after it has started.
- `CURSOR` continues after a given row. A cursor names, for each partition, the block number and the block offset of the last row that was read. A partition that the cursor does not name is read from its beginning.

```sql
SELECT * FROM events STREAM CURSOR {'all': {'block_number': 8, 'block_offset': 5}};
```

The keys of a cursor are partition identifiers; a table without a partition key has one partition, `all`. The position of a row is in its virtual columns `_partition_id`, `_block_number` and `_block_offset`.

### Bounded streams {#bounded-streams}

With `STREAM BOUNDED` the query reads the rows that the table has when the query starts, and ends. `WATERMARK`, `PROCTIME`, `TUMBLE` and `HOP` cannot be used with `STREAM BOUNDED`.

### Unordered streams {#unordered-streams}

With `UNORDERED` the rows that are read in one step are returned in any order, and the order is kept only between the steps. This saves a sort. `UNORDERED` cannot be used together with `WATERMARK` or `PROCTIME`.

### Commit-order projection and min-max indexes {#commit-order-projection-and-min-max-indexes}

A stream reads the table in steps. Each step takes the rows after the position of the stream and sorts them by `_block_number` and `_block_offset`. A projection and two kinds of min-max indexes make a step cheaper:

- A projection of the type `commit_order` keeps the rows of a part in the order they were inserted, so a stream reads them without a sort. It needs the setting [`allow_commit_order_projection`](/reference/settings/merge-tree-settings/allow#allow_commit_order_projection). `INDEX *` stores all columns of the table; a projection that stores only some columns is used when it has every column that the query reads.
- The setting [`part_minmax_index_columns = 'with_block_number_offset'`](/reference/settings/merge-tree-settings/other#part_minmax_index_columns) adds `_block_number` and `_block_offset` to the min-max index of a part. A stream skips the parts that have no rows after its position.
- The settings [`add_minmax_index_for_block_number_column`](/reference/settings/merge-tree-settings/add-minmax#add_minmax_index_for_block_number_column) and [`add_minmax_index_for_block_offset_column`](/reference/settings/merge-tree-settings/add-minmax#add_minmax_index_for_block_offset_column) add implicit min-max indexes on `_block_number` and `_block_offset`. Inside a part, a stream skips the granules that have no rows after its position.

The projection and the implicit min-max indexes are built by merges, not by inserts. A part that is not merged yet has neither of them: it is read from the table itself and sorted.

```sql
CREATE TABLE events
(
    ts DateTime('UTC'),
    x UInt64,
    PROJECTION commit_order INDEX * TYPE commit_order
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS enable_block_number_column = 1,
         enable_block_offset_column = 1,
         allow_commit_order_projection = 1,
         part_minmax_index_columns = 'with_block_number_offset',
         add_minmax_index_for_block_number_column = 1,
         add_minmax_index_for_block_offset_column = 1;
```

## Watermark {#watermark}

`WATERMARK FOR column AS expression` names the column that holds the event time of a row, and tells how far out of order the rows can be.

- `column` is a column of the table of type `Date`, `Date32`, `DateTime` or `DateTime64`.
- `expression` is computed for each row and has the type of `column`.

As rows are read, the largest value of `expression` becomes the watermark: no row with an earlier time is expected after it. For example, with `WATERMARK FOR ts AS ts - INTERVAL 5 SECOND` rows can come up to five seconds out of order.

For a table with several partitions the watermark is the smallest one among its partitions. With `IDLE TIMEOUT INTERVAL n unit` after the expression, a partition that gets no new rows for that long stops holding the watermark back.

The [`timeAttribute`](/reference/functions/regular-functions/other-functions#timeAttribute) function returns the event time of the current row.

## Processing time {#processing-time}

`PROCTIME` stands in the place of `WATERMARK`. The time of a row is then not a column of the table: it is the time at which the query reads the row, taken from the clock of the server.

```sql
SELECT timeAttribute(), x FROM events STREAM PROCTIME;
```

- The time has the type `DateTime64(3)`. The [`timeAttribute`](/reference/functions/regular-functions/other-functions#timeAttribute) function returns it.
- Rows that are read together get the same time.
- The rows are never out of order and never late, so `PROCTIME` has no expression.
- The time is not stored. A row gets another time each time it is read: in another query, or in a query that continues from a cursor.

When the table gets no new rows, the watermark still follows the clock. `IDLE TIMEOUT INTERVAL n unit` after `PROCTIME` tells how long the stream waits for new rows before it moves the watermark to the current time. It is one second when it is not given.

## Windows {#windows}

A stream with `WATERMARK` or `PROCTIME` can be split into windows of time:

- `TUMBLE INTERVAL size` makes windows of the length `size` that follow each other without a gap.
- `HOP INTERVAL size EVERY INTERVAL slide` makes windows of the length `size` that start every `slide`. When `slide` is less than `size` the windows overlap, and a row belongs to every window that covers its time. `slide` cannot be greater than `size`.

An interval has a fixed length and is a whole number of units of the type of the watermark column: days for `Date` and `Date32`, seconds for `DateTime`, and the smallest unit of its scale for `DateTime64`. With `PROCTIME` it is a whole number of milliseconds.

## Window aggregation {#window-aggregation}

A [`GROUP BY`](/reference/statements/select/group-by), or an aggregate function without it, over a stream with windows aggregates the rows of each window. The query returns one row for each window and key when the watermark passes the end of the window. The [`windowStart`](/reference/functions/regular-functions/other-functions#windowStart) and [`windowEnd`](/reference/functions/regular-functions/other-functions#windowEnd) functions return the bounds of the window of a result row.

- A window without rows returns nothing.
- The last window stays open until a later row moves the watermark past its end.
- With `PROCTIME` the clock moves the watermark, so a window is returned when its end has passed, also when the table gets no new rows: no later than the `IDLE TIMEOUT` of the stream after its end.
- A row that arrives after the watermark has passed the end of a window is not counted in that window. With `HOP` it is still counted in the windows that cover its time and are not returned yet.

The examples below read these rows:

```sql
INSERT INTO events VALUES
    ('2020-01-01 00:00:01', 1),
    ('2020-01-01 00:00:03', 2),
    ('2020-01-01 00:00:05', 4),
    ('2020-01-01 00:00:09', 8),
    ('2030-01-01 00:00:00', 0);
```

The row at `2030-01-01` moves the watermark far ahead: the windows before it are complete and are returned, and its own windows stay open.

### Tumble windows {#tumble-windows}

With `TUMBLE INTERVAL size` the windows follow each other without a gap. Every row belongs to one window and is counted once, so a late row is not counted at all.

```sql
SELECT windowStart(), windowEnd(), count(), sum(x)
FROM events STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 4 SECOND
LIMIT 3;
```

```text
┌───────windowStart()─┬─────────windowEnd()─┬─count()─┬─sum(x)─┐
│ 2020-01-01 00:00:00 │ 2020-01-01 00:00:04 │       2 │      3 │
│ 2020-01-01 00:00:04 │ 2020-01-01 00:00:08 │       1 │      4 │
│ 2020-01-01 00:00:08 │ 2020-01-01 00:00:12 │       1 │      8 │
└─────────────────────┴─────────────────────┴─────────┴────────┘
```

The windows are four seconds long. The first two rows fall into one window, and the next two rows have a window each.

### Hop windows {#hop-windows}

With `HOP INTERVAL size EVERY INTERVAL slide` a window of the length `size` starts every `slide`. When `slide` is less than `size` the windows overlap: a row belongs to every window that covers its time and is counted in each of them. A late row is still counted in the windows that cover its time and are not returned yet. With `slide` equal to `size` the windows are the same as with `TUMBLE`.

```sql
SELECT windowStart(), windowEnd(), count(), sum(x)
FROM events STREAM WATERMARK FOR ts AS ts HOP INTERVAL 4 SECOND EVERY INTERVAL 2 SECOND
LIMIT 6;
```

```text
┌───────windowStart()─┬─────────windowEnd()─┬─count()─┬─sum(x)─┐
│ 2019-12-31 23:59:58 │ 2020-01-01 00:00:02 │       1 │      1 │
│ 2020-01-01 00:00:00 │ 2020-01-01 00:00:04 │       2 │      3 │
│ 2020-01-01 00:00:02 │ 2020-01-01 00:00:06 │       2 │      6 │
│ 2020-01-01 00:00:04 │ 2020-01-01 00:00:08 │       1 │      4 │
│ 2020-01-01 00:00:06 │ 2020-01-01 00:00:10 │       1 │      8 │
│ 2020-01-01 00:00:08 │ 2020-01-01 00:00:12 │       1 │      8 │
└─────────────────────┴─────────────────────┴─────────┴────────┘
```

The windows are four seconds long and start every two seconds, so each row is counted in two of them.

## Aggregation without a window {#aggregation-without-a-window}

A [`GROUP BY`](/reference/statements/select/group-by), or an aggregate function without it, over a stream without windows aggregates all rows of the stream. Such a result is never complete, so the query returns updates: every time new rows of a group are read, it returns one row with the current values of the group, computed over all rows of the group so far.

- Rows of a group that are read together give one result row.
- A group that gets no new rows returns nothing.
- An earlier row of a group is not taken back. The latest row of a group has its current values.
- A query that reads the result as a subquery takes every result row as a new row.
- A row is counted as soon as it is read. The query does not wait for the watermark, and a row that comes out of order is counted like any other.
- With a watermark, the [`timeAttribute`](/reference/functions/regular-functions/other-functions#timeAttribute) function returns the largest event time among the rows of the group so far.
- [`HAVING`](/reference/statements/select/having) is checked for every result row, and [`LIMIT`](/reference/statements/select/limit) counts the result rows, not the groups.
- The groups are kept until the query ends. The setting [`max_rows_to_group_by`](/reference/settings/session-settings/max-rows#max_rows_to_group_by) limits their number.

With `STREAM BOUNDED` the query has an end, so it returns every group once, like a query over a table.

### Example {#aggregation-without-a-window-example}

With the same rows:

```sql
SELECT x % 2 AS odd, count(), sum(x)
FROM events STREAM
GROUP BY odd;
```

```text
┌─odd─┬─count()─┬─sum(x)─┐
│   1 │       1 │      1 │
│   0 │       4 │     14 │
└─────┴─────────┴────────┘
```

The query keeps running. After one more row is inserted, it returns the new values of the group of that row:

```sql
INSERT INTO events VALUES ('2030-01-01 00:00:01', 3);
```

```text
┌─odd─┬─count()─┬─sum(x)─┐
│   1 │       2 │      4 │
└─────┴─────────┴────────┘
```

With `PROCTIME` the same kind of query counts the rows by the time at which they are read. This one counts the rows that the query reads in each minute:

```sql
SELECT windowStart(), count()
FROM events STREAM PROCTIME TUMBLE INTERVAL 1 MINUTE;
```

## Limitations {#limitations}

The following restrictions apply to unbounded streams:

- `JOIN` and `ARRAY JOIN` are not supported.
- `ORDER BY` and window functions are not supported.
- `WITH TOTALS`, `ROLLUP`, `CUBE` and `GROUPING SETS` are not supported.

These restrictions do not apply to `STREAM BOUNDED`.
However, `WATERMARK`, `PROCTIME`, `TUMBLE` and `HOP` are supported only on unbounded streams.
)DOCS_MD",
        .syntax = R"(
SELECT ...
FROM table STREAM
    [BOUNDED]
    [UNORDERED]
    [CURSOR {...} | TAIL]
    [WATERMARK FOR column AS expression | PROCTIME [IDLE TIMEOUT INTERVAL n unit]]
    [TUMBLE INTERVAL n unit | HOP INTERVAL n unit EVERY INTERVAL n unit]
)",
        .parent = "SELECT",
        .related = {"SELECT", "FROM", "GROUP BY", "LIMIT"},
    };

    return documentation;
}

}
