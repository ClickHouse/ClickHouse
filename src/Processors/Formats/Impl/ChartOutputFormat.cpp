#include <Processors/Formats/Impl/ChartOutputFormat.h>

#include <Formats/ChartLayout.h>
#include <Formats/ChartSVG.h>
#include <Formats/ChartUnicode.h>
#include <Formats/FormatFactory.h>
#include <Processors/Port.h>
#include <Common/TerminalSize.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_MANY_ROWS;
}

namespace
{

constexpr auto FORMAT_NAME = "Chart";

constexpr size_t DEFAULT_WIDTH_UNICODE = 80;
constexpr size_t MAX_AUTO_WIDTH_UNICODE = 200;
constexpr size_t MIN_AUTO_HEIGHT_UNICODE = 12;
constexpr size_t MAX_AUTO_HEIGHT_UNICODE = 30;
constexpr size_t MIN_WIDTH_UNICODE = 20;
constexpr size_t MIN_HEIGHT_UNICODE = 5;
constexpr size_t MAX_SIZE_UNICODE = 1000;

constexpr size_t DEFAULT_WIDTH_SVG = 800;
constexpr size_t DEFAULT_HEIGHT_SVG = 400;
constexpr size_t MIN_WIDTH_SVG = 100;
constexpr size_t MIN_HEIGHT_SVG = 60;
constexpr size_t MAX_SIZE_SVG = 16384;

void checkSize(const char * setting_name, UInt64 value, size_t min, size_t max, const char * unit)
{
    if (value && (value < min || value > max))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The value {} of the setting `{}` is out of range: it must be 0 or between {} and {} {}",
            value, setting_name, min, max, unit);
}

}


bool ChartOutputFormat::isUnicodeOutput(const FormatSettings & settings)
{
    switch (settings.chart.output)
    {
        case FormatSettings::ChartOutput::Unicode:
            return true;
        case FormatSettings::ChartOutput::SVG:
            return false;
        case FormatSettings::ChartOutput::Auto:
            return settings.is_writing_to_terminal;
    }
}

ChartOutputFormat::ChartOutputFormat(WriteBuffer & out_, SharedHeader header_, const FormatSettings & settings_)
    : IOutputFormat(header_, out_)
    , format_settings(settings_)
    , columns(resolveChartColumns(*header_, settings_))
    , unicode(isUnicodeOutput(settings_))
{
    const auto & chart = format_settings.chart;
    width = chart.width;
    height = chart.height;
    auto_height = height == 0;

    if (unicode)
    {
        checkSize("chart_width", chart.width, MIN_WIDTH_UNICODE, MAX_SIZE_UNICODE, "characters");
        checkSize("chart_height", chart.height, MIN_HEIGHT_UNICODE, MAX_SIZE_UNICODE, "lines");

        size_t terminal_width = 0;
        size_t terminal_height = 0;
        if (format_settings.is_writing_to_terminal)
            std::tie(terminal_width, terminal_height) = getTerminalSize();

        if (!width)
        {
            width = DEFAULT_WIDTH_UNICODE;
            /// One character less than the terminal, so that no terminal wraps the lines.
            if (terminal_width > MIN_WIDTH_UNICODE)
                width = std::min(terminal_width - 1, MAX_AUTO_WIDTH_UNICODE);
        }

        if (!height)
        {
            height = std::clamp(width * 3 / 10, MIN_AUTO_HEIGHT_UNICODE, MAX_AUTO_HEIGHT_UNICODE);
            /// Leave place for the prompt, so that the whole chart is visible.
            if (terminal_height > MIN_HEIGHT_UNICODE + 2)
                height = std::min(height, terminal_height - 2);
        }
    }
    else
    {
        checkSize("chart_width", chart.width, MIN_WIDTH_SVG, MAX_SIZE_SVG, "pixels");
        checkSize("chart_height", chart.height, MIN_HEIGHT_SVG, MAX_SIZE_SVG, "pixels");

        if (!width)
            width = DEFAULT_WIDTH_SVG;
        if (!height)
            height = DEFAULT_HEIGHT_SVG;
    }
}

void ChartOutputFormat::consume(Chunk chunk)
{
    num_rows += chunk.getNumRows();
    if (format_settings.chart.max_rows && num_rows > format_settings.chart.max_rows)
    {
        failed = true;
        chunks.clear();
        throw Exception(ErrorCodes::TOO_MANY_ROWS,
            "The result has more than {} rows, which is the limit for the `Chart` format (the setting `chart_max_rows`). "
            "A chart of a part of the data would be misleading: aggregate the data in the query instead",
            format_settings.chart.max_rows);
    }

    chunks.push_back(std::move(chunk));
}

void ChartOutputFormat::finalizeImpl()
{
    if (failed)
        return;

    /// If the chart cannot be drawn, the exception is thrown once: the format may be finalized again after it.
    failed = true;

    ChartData data = buildChartData(getPort(PortKind::Main).getHeader(), columns, chunks, format_settings);
    chunks.clear();

    if (unicode)
    {
        bool color = format_settings.pretty.color == 1 || (format_settings.pretty.color == 2 && format_settings.is_writing_to_terminal);
        renderChartUnicode(layoutChart(data, getChartMetricsUnicode(width, height, auto_height)), color, out);
    }
    else
    {
        renderChartSVG(layoutChart(data, getChartMetricsSVG(width, height, auto_height)), out);
    }
}

void ChartOutputFormat::resetFormatterImpl()
{
    chunks.clear();
    num_rows = 0;
    failed = false;
}


void registerOutputFormatChart(FormatFactory & factory);
void registerOutputFormatChart(FormatFactory & factory)
{
    factory.registerOutputFormat(
        FORMAT_NAME,
        [](WriteBuffer & buf, const Block & sample, const FormatSettings & settings, FormatFilterInfoPtr)
        {
            return std::make_shared<ChartOutputFormat>(buf, std::make_shared<const Block>(sample), settings);
        });

    factory.setContentType(FORMAT_NAME, [](const std::optional<FormatSettings> & settings) -> String
    {
        if (settings && ChartOutputFormat::isUnicodeOutput(*settings))
            return "text/plain; charset=UTF-8";
        return "image/svg+xml";
    });

    /// The output is a complete document, so another chart cannot be appended to the same file.
    factory.markFormatHasNoAppendSupport(FORMAT_NAME);

    /// `INTO OUTFILE 'chart.svg'` draws a chart without the `FORMAT` clause.
    factory.registerFileExtension("svg", FORMAT_NAME);

    factory.setDocumentation(FORMAT_NAME, Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✗     | ✔      |   ✗   |

## Description {#description}

Draws the result of a query as a chart: a line chart, a bar chart, or a scatter plot.

The chart is written in one of two representations:

- as text drawn with Unicode characters, to look at the result in a terminal;
- as an SVG image, to save it to a file or to show it on a web page.

The format is meant for a quick look at the result of a query, so most queries need no settings:
the roles of the columns, the type of the chart, and its representation are chosen by the result.

The format draws the rows that it gets and calculates nothing.
Aggregation, the buckets of a histogram, the top N values, or a moving average belong to the query.

## Roles of the columns {#roles-of-the-columns}

Every column of the result has one of three roles:

| Role   | Setting        | Default                                                                               |
|--------|----------------|---------------------------------------------------------------------------------------|
| X      | `chart_x`      | The first column. If the result has a single column, the row number, starting from 1. |
| Y      | `chart_y`      | All numeric columns that have no other role, each of them as a separate series.       |
| Series | `chart_series` | The only column that is neither the X column nor a numeric one, if there is one.      |

The value of `chart_x` and `chart_series` is the name of a column.
The value of `chart_y` is a list of the names of columns, separated by commas.
A column without an alias is named as the expression is written in the query, for example, `chart_y = 'count(), avg(duration)'`.

The series column is for a result in the long form: one row for every pair of X and series.
Every distinct value of the series column becomes a separate series.
Without the series column, every Y column is a series (the wide form).

If the roles cannot be chosen without a doubt, for example, if two columns besides X are not numeric,
the query throws an exception that tells which setting to use.

The type of the X column defines the horizontal axis:

| Type of the X column                       | Axis                                                                  |
|--------------------------------------------|-----------------------------------------------------------------------|
| `Date`, `Date32`, `DateTime`, `DateTime64` | A time axis with the ticks at round moments of the calendar.          |
| Numeric types                              | A numeric axis.                                                       |
| Other types                                | A category for every distinct value, in the order of the result.      |

Rows with `NULL`, `NaN`, or infinity as the value of X are skipped, and so are the values of Y of that kind.
The same applies to the numbers with a magnitude above 1e300.

## Types of charts {#types-of-charts}

The type is set by `chart_type`. With the default value `auto`, it is chosen by the X column:

| X column                  | Type      |
|---------------------------|-----------|
| A date or a time          | `line`    |
| A category                | `bar`     |
| A number, in sorted order | `line`    |
| A number, not sorted      | `scatter` |

- `line` connects the points of every series in the order of X.
- `bar` draws a bar from zero to every value. If X is a category, the bars are horizontal, with the names
  of the categories at the left and the values at the ends of the bars. Otherwise the bars are vertical.
- `scatter` draws a point for every row.

## Representations {#representations}

The representation is set by `chart_output`:

- `unicode`: text with Braille patterns for lines and points, block elements for bars, and box-drawing characters for axes.
  The series differ by color, which is done with ANSI escape sequences under the control of the setting
  [`output_format_pretty_color`](/reference/settings/formats/output-format#output_format_pretty_color):
  by default, they are used only if the output is a terminal.
  Where the text is shown with a font that has no Braille patterns, for example, on a web page, they are taken
  from another font and are not as wide as the other characters. For the chart to keep its shape there,
  a plot of Braille patterns has blank Braille patterns (U+2800) rather than spaces in its empty places,
  and its horizontal axis is a dotted line that is made of Braille patterns as well,
  with blank Braille patterns between the labels under it. The labels themselves are ordinary characters,
  so with such a font a label is to the left of its tick, the more so the more characters of labels
  are to the left of it: a little for a few short labels, noticeably for many long ones, such as dates.
  In a terminal, everything is aligned. For a web page, use the `svg` representation.
- `svg`: a standalone SVG document without scripts and external resources. It has a light and a dark theme,
  chosen by the preferences of the viewer, and shows the values under the mouse pointer.
- `auto` (the default): `unicode` if the output is a terminal, and `svg` otherwise.
  So a query in `clickhouse-client` shows the chart in the terminal, and the same query with `INTO OUTFILE 'chart.svg'`
  or over the HTTP interface gives an image. Over HTTP, the `Content-Type` is `image/svg+xml`.
  The format is also chosen by the `.svg` extension of the output file, so the `FORMAT` clause can be omitted.

The size is set by `chart_width` and `chart_height`: in characters and lines for `unicode`, in pixels for `svg`.
By default, the text takes the width of the terminal, and the image is 800 by 400 pixels.
A chart of horizontal bars is as high as the number of its bars requires.

## Limits {#limits}

The format keeps the whole result in memory until the end of the query.
If the result has more rows than `chart_max_rows` (1,000,000 by default), the query throws an exception
rather than draws a part of the data.
A chart has at most 100 series and at most 10,000 bars.
The values of `Nullable` and `LowCardinality` types are supported. The totals and extremes of the query are not drawn.

## Example usage {#example-usage}

### A line chart in the terminal {#line-chart-in-the-terminal}

```sql
SELECT number AS x, pow(number - 30, 2) AS y
FROM numbers(61)
FORMAT Chart
SETTINGS chart_output = 'unicode', chart_width = 60, chart_height = 14
```

```text
y
1000 ┤
     │⠢⡀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⣀⠔
     │⠀⠈⠱⡀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢀⠜
     │⠀⠀⠀⠈⠢⣀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⡠⠔⠁
 500 ┤⠀⠀⠀⠀⠀⠀⠣⢄⡀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢀⠤⠒⠁
     │⠀⠀⠀⠀⠀⠀⠀⠀⠈⠢⢄⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢀⡠⠒⠁
     │⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠉⠒⠤⣀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⡠⠔⠊⠁
     │⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠑⠢⠤⢄⣀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢀⣀⡠⠤⠒⠉
   0 ┤⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠉⠉⠒⠒⠒⠒⠢⠔⠒⠒⠒⠊⠉⠁
     └⡆⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⡆⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⢲⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⠂⢲
      0⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀20⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀40⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀60
      ⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀x
```

### A bar chart of categories {#bar-chart-of-categories}

```sql
SELECT ['ClickHouse', 'Parquet', 'Arrow', 'ORC'][number + 1] AS name, [120, 75, 42, 9][number + 1] AS value
FROM numbers(4)
FORMAT Chart
SETTINGS chart_output = 'unicode', chart_width = 60
```

```text
value
ClickHouse │████████████████████████████████████████████ 120
   Parquet │███████████████████████████▌ 75
     Arrow │███████████████▍ 42
       ORC │███▎ 9
```

### A time series with several series as an image {#time-series-as-an-image}

```sql
SELECT toStartOfMonth(EventDate) AS month, OS, count() AS hits
FROM hits
GROUP BY month, OS
ORDER BY month, OS
INTO OUTFILE 'hits.svg'
FORMAT Chart
SETTINGS chart_title = 'Hits by operating system'
```

The first column is the X axis, the only other column that is not numeric (`OS`) splits the rows into series,
and the type is `line`, because X is a date.

### Explicit roles {#explicit-roles}

```sql
SELECT region, toDate(time) AS day, count(), avg(duration)
FROM requests
WHERE region = 'eu'
GROUP BY ALL
ORDER BY day
FORMAT Chart
SETTINGS chart_x = 'day', chart_y = 'avg(duration)', chart_series = 'region'
```

## Format settings {#format-settings}

| Setting          | Description                                                                 | Default   |
|------------------|-----------------------------------------------------------------------------|-----------|
| `chart_type`     | The type of the chart: `auto`, `line`, `bar`, `scatter`.                    | `auto`    |
| `chart_output`   | The representation: `auto`, `unicode`, `svg`.                               | `auto`    |
| `chart_x`        | The column for the X axis.                                                  | `` (empty)|
| `chart_y`        | The columns for the Y axis, separated by commas.                            | `` (empty)|
| `chart_series`   | The column that splits the rows into series.                                | `` (empty)|
| `chart_title`    | The title of the chart.                                                     | `` (empty)|
| `chart_width`    | The width: in characters for `unicode`, in pixels for `svg`. 0 means auto.  | `0`       |
| `chart_height`   | The height: in lines for `unicode`, in pixels for `svg`. 0 means auto.      | `0`       |
| `chart_max_rows` | The maximum number of rows in the result. 0 means no limit.                 | `1000000` |

These settings are accepted with any format, so an application that draws charts by itself
can take the result in another format, such as `JSON`, and let the query define the chart with the same settings.
)DOCS_MD"});
}

}
