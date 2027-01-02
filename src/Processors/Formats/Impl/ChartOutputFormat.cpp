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

/// The number of tiles of a heatmap along the horizontal axis.
constexpr size_t MAX_GRID_SIZE = 1000;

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

    /// The sizes of both representations are checked, whichever is written: a wrong value is found at once,
    /// and not when the output is switched from a terminal to a file.
    checkSize("chart_text_width", chart.text_width, MIN_WIDTH_UNICODE, MAX_SIZE_UNICODE, "characters");
    checkSize("chart_text_height", chart.text_height, MIN_HEIGHT_UNICODE, MAX_SIZE_UNICODE, "lines");
    checkSize("chart_image_width", chart.image_width, MIN_WIDTH_SVG, MAX_SIZE_SVG, "pixels");
    checkSize("chart_image_height", chart.image_height, MIN_HEIGHT_SVG, MAX_SIZE_SVG, "pixels");

    width = unicode ? chart.text_width : chart.image_width;
    height = unicode ? chart.text_height : chart.image_height;
    auto_height = height == 0;

    if (chart.grid_size > MAX_GRID_SIZE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The value {} of the setting `chart_grid_size` is out of range: it must be at most {} tiles",
            chart.grid_size, MAX_GRID_SIZE);

    if (unicode)
    {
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

        /// The chart has only a part of the terminal. A height that was chosen by the format stays such a height
        /// (`auto_height`): the chart of a preview is laid out as the chart of the result is.
        if (chart.max_text_height)
            height = std::min(height, std::max<size_t>(chart.max_text_height, MIN_HEIGHT_UNICODE));
    }
    else
    {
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
        /// The same setting as for the `Pretty` formats: the client sets it if the terminal is not in UTF-8.
        bool ascii = format_settings.pretty.charset == FormatSettings::Pretty::Charset::ASCII;
        renderChartUnicode(layoutChart(data, getChartMetricsUnicode(width, height, auto_height, color, ascii)), color, ascii, out);
    }
    else
    {
        renderChartSVG(layoutChart(data, getChartMetricsSVG(width, height, auto_height, format_settings.chart.grid_size)), out);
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

Draws the result of a query as a line chart, a bar chart, a scatter plot, a heatmap, sparklines, or a horizon chart.

The chart is written in one of two representations:

- as text drawn with Unicode characters, to look at the result in a terminal;
- as an SVG image, to save it to a file or to show it on a web page.

The format is meant for a quick look at the result of a query, so most queries need no settings:
the roles of the columns, the type of the chart, and its representation are chosen by the result.

The format draws the rows that it gets and calculates nothing.
Aggregation, the buckets of a histogram, the top N values, or a moving average belong to the query.
The only exception is a heatmap, which adds up the rows that fall into the same tile.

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

Rows with `NULL`, `NaN`, or infinity as the value of X on a time axis or a numeric axis are skipped,
and so are the values of Y of that kind. The same applies to the numbers with a magnitude above 1e300.
On an axis of categories, `NULL` is a category of its own. A row that has no value of Y left adds nothing to the chart:
it starts neither a category nor a series.

The roles of the columns of a heatmap are different: see [Heatmaps](#heatmaps).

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
  The rows of a series with the same X are one bar: of the sum of their values.
- `scatter` draws a point for every row.
- `sparkline` draws a compact line in a separate row for each series.
- `horizon` draws the area between each line and zero in overlapping bands of color.
- `heatmap` divides the plot into tiles and shows with the color of every tile how many rows are in it,
  or what the sum of their values is. It is never chosen by `auto`.

## Sparklines and horizon charts {#sparklines-and-horizon-charts}

Use these charts to compare many series without drawing them on top of each other.
Each series has a labeled row. All rows share the same X scale, so events at the same time line up.
The points in each row are sorted by X as in a line chart.

- `sparkline` scales each row from its own minimum to its own maximum. This makes it easy to compare
  the shapes of series with different units. A constant series runs through the middle of its row.
  A single sparkline omits the X axis and fits on one line of a terminal.
- `horizon` uses the same scale for all rows. The distance from zero to the largest absolute value
  is divided into three equal bands. Each band starts at the bottom of the row and covers the previous
  band with a stronger color. For example, if the largest magnitude is 90, a value of 45 fills the row
  with the first shade and the lower half with the second shade. Positive values are blue.
  Negative values are reflected above zero and shown in orange. In a terminal without colors,
  the key shows the characters used for each band.

```sql
SELECT
    toDate('2026-01-01') + number AS day,
    sin(number / 8) AS first,
    cos(number / 5) AS second
FROM numbers(90)
FORMAT Chart
SETTINGS chart_type = 'horizon'
```

Change `chart_type` to `sparkline` to see the same series as lines. For a result such as `day, topic, views`,
the format draws a row per topic. You can also use the settings of a heatmap with a row per category.
With `chart_value = 'views'`, `chart_y = 'topic'` names the rows, just like `chart_series = 'topic'`.

## Heatmaps {#heatmaps}

A heatmap (`chart_type = 'heatmap'`) has one or two coordinates. The columns get their roles in the order of the result:

| Role   | Setting        | Default                                                                                          |
|--------|----------------|--------------------------------------------------------------------------------------------------|
| X      | `chart_x`      | The first column that is a number, a date or a time.                                             |
| Y      | `chart_y`      | The first of the other columns. Without it, the heatmap is a single horizontal stripe.           |
| Values | `chart_value`  | The numeric columns among the rest. Without them, a tile shows the number of the rows in it.     |
| Series | `chart_series` | The column among the rest that is not numeric.                                                   |

What a heatmap shows depends on the columns of the result:

| Columns                             | Heatmap                                                                              |
|-------------------------------------|--------------------------------------------------------------------------------------|
| `x`                                 | A stripe with the density of the rows along X.                                       |
| `x, y`                              | The density of the rows on the plane.                                                |
| `x, y, value`                       | The sum of the value in every tile.                                                  |
| `x, y, first, second`               | The sums of every value in its own color. The colors are mixed in the tiles.         |
| `x, y, category`                    | The density of the rows of every category in its own color, mixed in the tiles.      |
| `x, category`                       | A row for every category, with the density of the rows along X.                      |
| `x, category, value`                | A row for every category, with the sums of the value.                                |

If the Y column is not numeric, every distinct value of it is a row of the heatmap, in the order of the result.
A heatmap with a single coordinate and a value needs `chart_value`, for example, `SELECT hour, count()` with
`chart_value = 'count()'`: otherwise the second column is the second coordinate.

The color of a tile shows its sum as a share of the largest sum among the tiles, on a linear scale.
A tile that has any rows differs from an empty one, however small its share is. With one series, the key of the colors
with zero and the largest sum at its ends is shown above the plot. With several series, the share is calculated
for every series separately, the color of a tile is the mix of the colors of the series in proportion to their shares,
and the legend shows the colors of the series. The values cannot be negative: the query throws an exception if they are.

The tiles are chosen by the data:

- If the values of a coordinate are at equal distances from each other, as the hours of a day or the beginnings of months
  are, every value has a tile of its own, and the tiles are as large as the size of the chart allows.
- Otherwise the range of the coordinate is divided into equal bins with boundaries at round numbers, so the ticks of the axis
  are at the boundaries of the tiles. In the text, a tile is a character. In the image, a tile is about a square
  of about 10 pixels, and `chart_grid_size` sets the largest number of the tiles along the horizontal axis instead.
- If there are more values than tiles, and the values are whole numbers of some unit, as the times in seconds or
  the times rounded to hours are, a tile is a whole number of such units, so that every tile has the same number of the values.
  Otherwise the tiles with one value more would look as if they had more data. It is not so for the tiles of 16 units
  or more, where one more value is not visible: their boundaries are at round numbers.

For the boundaries of the tiles to be at round numbers, the plot can be narrower and lower than the chart.

## Representations {#representations}

The representation is set by `chart_output`:

- `unicode`: text with Braille patterns for lines and points, block elements for bars, and box-drawing characters for axes.
  The series differ by color, which is done with ANSI escape sequences under the control of the setting
  [`output_format_pretty_color`](/reference/settings/formats/output-format#output_format_pretty_color):
  by default, they are used only if the output is a terminal.
  The tiles of a heatmap are spaces with a background of a 24-bit color over a dark surface, so they need a terminal
  with 24-bit colors. Without colors, the tiles are the block elements of four densities: `░▒▓█`.
  If the setting [`output_format_pretty_grid_charset`](/reference/settings/formats/output-format#output_format_pretty_grid_charset)
  is `ASCII`, which the client sets if the terminal is not in UTF-8, the chart is made of ASCII characters only:
  the axes of `|`, `-` and `+`, the lines and the points of `.`, `'` and `:`, the bars of `#`,
  and the tiles of a heatmap without colors of nine characters from the lightest to the heaviest one: `.:-=+*#%@`.
  The text is made for a terminal, where all characters have the same width.
  Where the text is shown with a font whose Braille patterns are not as wide as its other characters,
  which happens on web pages, the plot is not as wide as the axis and the labels under it.
  The empty places before Braille patterns are blank Braille patterns (U+2800) rather than spaces,
  so at least the lines of the plot keep their shape there. For a web page, use the `svg` representation.
- `svg`: a standalone SVG document without scripts and external resources. It has a light and a dark theme,
  chosen by the preferences of the viewer, and shows the values under the mouse pointer.
  Every mark of a series (a bar, a point, a line, a value next to a bar) has the class `m<N>`, and the key and the name
  of its legend item have the class `k<N>`, where `N` is the number of the series from zero, so a page that embeds
  the picture can find the marks of a series, for example, to hide them when its legend item is clicked,
  as the Web UI does.
- `auto` (the default): `unicode` if the output is a terminal, and `svg` otherwise.
  So a query in `clickhouse-client` shows the chart in the terminal, and the same query with `INTO OUTFILE 'chart.svg'`
  or over the HTTP interface gives an image. Over HTTP, the `Content-Type` is `image/svg+xml`.
  The format is also chosen by the `.svg` extension of the output file, so the `FORMAT` clause can be omitted.

The Web UI (`/play`) shows the image of a query with `FORMAT Chart` in the whole width of the result,
and the image is resized along with the window. The image is a part of the page there,
so it shows the values under the mouse pointer as well. With `chart_output = 'unicode'` it shows the text.

The size of the text is set by `chart_text_width` and `chart_text_height`, in characters and lines,
and the size of the image by `chart_image_width` and `chart_image_height`, in pixels.
The two pairs are independent: both can be set at once, for example in a profile, and each representation takes its own.
By default, the text takes the width of the terminal, and the image is 800 by 400 pixels.
In the text, the distance between the ticks of an axis is a whole number of characters or lines, so the ticks are at equal distances
from each other. For that, the chart can take a few characters and lines less than requested.
It is not so for the ticks that are not at equal distances in time, as the beginnings of months are,
and for the bars that are thinner than a character: there the ticks are where their values are.
The automatic height depends on the number of rows for horizontal bars, heatmaps with a row per category,
sparklines and horizon charts.
A chart is also larger than requested if something has no place in it: the plot (it is at least eight characters wide
and has a place for two labels of the vertical axis), the bars of many series of one value of X
(a bar is not thinner than half a pixel of an image or one character of a text), or the key of the colors of a heatmap
with the largest value after it.

## Real-time previews {#real-time-previews}

With the experimental setting `query_result_previews`, the chart is redrawn while the query runs:
every preview of the result of a long-running aggregation or sorting with a limit is a complete chart of the intermediate result.

- `clickhouse-client` and `clickhouse-local` draw it as text below the progress bar. The axes and the labels have a muted color,
  the series keep their colors, and the chart of the result replaces it. It is a text that fits the terminal
  even if the result is an image, for example, if it is written to a file with `INTO OUTFILE`.
- The Web UI (`/play`) shows it in place of the result, faded, until the chart of the result replaces it.
- Over the HTTP interface with a [framing format](/interfaces/framing-formats), every `preview` packet is a complete
  document of the format: an image or a text, which replaces the previous one.

The chart of a preview has the same roles of the columns and the same type as the chart of the result, but its scales
are chosen by the intermediate values, so they change from one preview to the next.

## Limits {#limits}

The format keeps the whole result in memory until the end of the query.
If the result has more rows than `chart_max_rows` (1,000,000 by default), the query throws an exception
rather than draws a part of the data.
A chart has at most 100 series and at most 10,000 bars. A heatmap has at most 1,000 rows of categories.
The values of `Nullable` and `LowCardinality` types are supported. The totals and extremes of the query are not drawn.

## Example usage {#example-usage}

### A line chart in the terminal {#line-chart-in-the-terminal}

```sql
SELECT number AS x, pow(number - 30, 2) AS y
FROM numbers(61)
FORMAT Chart
SETTINGS chart_output = 'unicode', chart_text_width = 67, chart_text_height = 14
```

![Terminal line chart showing a parabola from (0, 900) through (30, 0) to (60, 900)](/images/formats/chart-line-terminal.webp)

### A bar chart of categories {#bar-chart-of-categories}

```sql
SELECT ['ClickHouse', 'Parquet', 'Arrow', 'ORC'][number + 1] AS name, [120, 75, 42, 9][number + 1] AS value
FROM numbers(4)
FORMAT Chart
SETTINGS chart_output = 'unicode', chart_text_width = 60
```

```text
value
ClickHouse │████████████████████████████████████████████ 120
   Parquet │███████████████████████████▌ 75
     Arrow │███████████████▍ 42
       ORC │███▎ 9
```

### A heatmap in the terminal {#heatmap-in-the-terminal}

The first column is X, the next one is not numeric, so it gives a row for each of its values, and the last one is the value.
With colors, which is the default in a terminal, the tiles are solid rectangles of 24-bit colors.
Here the colors are turned off, and the tiles are the block elements of different density:

```sql
SELECT
    number % 24 AS hour,
    ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'][intDiv(number, 24) + 1] AS day,
    round(100 * exp(-pow(hour - 14, 2) / 30) * if(number >= 120, 0.5, 1)) AS visits
FROM numbers(168)
FORMAT Chart
SETTINGS chart_type = 'heatmap', chart_output = 'unicode', chart_text_width = 60, output_format_pretty_color = 0
```

```text
visits 0 ░▒▓█ 100
day
Mon │    ░░░░░░░░░░░░▒▒▒▒▓▓▓▓██████████▓▓▓▓▒▒▒▒░░░░░░
Tue │    ░░░░░░░░░░░░▒▒▒▒▓▓▓▓██████████▓▓▓▓▒▒▒▒░░░░░░
Wed │    ░░░░░░░░░░░░▒▒▒▒▓▓▓▓██████████▓▓▓▓▒▒▒▒░░░░░░
Thu │    ░░░░░░░░░░░░▒▒▒▒▓▓▓▓██████████▓▓▓▓▒▒▒▒░░░░░░
Fri │    ░░░░░░░░░░░░▒▒▒▒▓▓▓▓██████████▓▓▓▓▒▒▒▒░░░░░░
Sat │      ░░░░░░░░░░░░░░▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒░░░░░░░░░░
Sun │      ░░░░░░░░░░░░░░▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒░░░░░░░░░░
    └─┬─────────┬─────────┬─────────┬─────────┬──────
      0         5        10        15        20
                           hour
```

The same with `output_format_pretty_grid_charset = 'ASCII'`:

```text
visits 0 .:-=+*#%@ 100
day
Mon |    ........::::--==**##%%@@@@@@%%##**==--::::..
Tue |    ........::::--==**##%%@@@@@@%%##**==--::::..
Wed |    ........::::--==**##%%@@@@@@%%##**==--::::..
Thu |    ........::::--==**##%%@@@@@@%%##**==--::::..
Fri |    ........::::--==**##%%@@@@@@%%##**==--::::..
Sat |      ..........::::--====++++++====--::::......
Sun |      ..........::::--====++++++====--::::......
    +-+---------+---------+---------+---------+------
      0         5        10        15        20
                           hour
```

### A heatmap of the density of points as an image {#heatmap-of-density-as-an-image}

```sql
SELECT duration, size
FROM requests
INTO OUTFILE 'requests.svg'
FORMAT Chart
SETTINGS chart_type = 'heatmap', chart_grid_size = 100
```

Both columns are numeric, so they are the coordinates, and the color of a tile shows the number of the requests in it.
The plot is 100 tiles wide instead of about 70 tiles of 10 pixels.

### A time series with several series as an image {#time-series-as-an-image}

```sql
SELECT toStartOfMonth(EventDate) AS month, OS, count() AS hits
FROM hits
GROUP BY month, OS
ORDER BY month, OS
INTO OUTFILE 'hits.svg'
FORMAT Chart
SETTINGS chart_series = 'OS', chart_title = 'Hits by operating system'
```

The first column is the X axis. Setting `chart_series` to `OS` splits the rows into series by operating system
instead of plotting the numeric `OS` codes as a measure. The chart type is `line` because X is a date.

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
| `chart_type`      | The type of the chart. See [Types of charts](#types-of-charts).                       | `auto`    |
| `chart_output`    | The representation: `auto`, `unicode`, `svg`.                                         | `auto`    |
| `chart_x`         | The column for the X axis.                                                            | `` (empty)|
| `chart_y`         | The columns for the Y axis, separated by commas. For a heatmap, a single column.      | `` (empty)|
| `chart_series`    | The column that splits the rows into series.                                          | `` (empty)|
| `chart_value`     | Value columns for a heatmap, sparklines or a horizon chart, separated by commas.       | `` (empty)|
| `chart_title`     | The title of the chart.                                                               | `` (empty)|
| `chart_text_width`   | The width of the text (`unicode`) in characters. 0 means auto.                     | `0`       |
| `chart_text_height`  | The height of the text (`unicode`) in lines. 0 means auto.                         | `0`       |
| `chart_image_width`  | The width of the image (`svg`) in pixels. 0 means 800.                             | `0`       |
| `chart_image_height` | The height of the image (`svg`) in pixels. 0 means auto.                           | `0`       |
| `chart_grid_size` | The number of tiles along the horizontal axis of a heatmap for `svg`. 0 means auto.   | `0`       |
| `chart_max_rows`  | The maximum number of rows in the result. 0 means no limit.                           | `1000000` |

These settings are accepted with any format, so an application that draws charts by itself
can take the result in another format, such as `JSON`, and let the query define the chart with the same settings.
)DOCS_MD"});
}

}
