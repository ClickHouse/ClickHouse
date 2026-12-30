#pragma once

#include <Formats/FormatSettings.h>
#include <Processors/Chunk.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <optional>
#include <string_view>


class DateLUTImpl;

namespace DB
{

class Block;

/// These charts give each series its own row along a common X axis.
inline bool chartHasSeriesRows(FormatSettings::ChartType type)
{
    return type == FormatSettings::ChartType::Sparkline || type == FormatSettings::ChartType::Horizon;
}

/// What the values along an axis are.
enum class ChartAxisKind : uint8_t
{
    Numeric,
    Time,     /// Seconds since the epoch, in a time zone.
    Category, /// Indices in the list of categories.
};

/** The roles of the columns of a result in a chart, determined by the header of the result and the `chart_*` settings.
  *
  * This is the part of the chart specification that does not depend on the way the chart is drawn.
  */
struct ChartColumns
{
    std::optional<size_t> x; /// If there is no column, the row number is the X value.
    VectorWithMemoryTracking<size_t> y;
    std::optional<size_t> series;
    ChartAxisKind x_kind = ChartAxisKind::Numeric;

    /// Only for a heatmap. There, `y` is at most one column: the second coordinate if `y_kind` is `Numeric`,
    /// or the column whose values are the rows of the heatmap if it is `Category`.
    /// The `values` are the columns that are added up in the tiles; without them, the rows of the result are counted.
    VectorWithMemoryTracking<size_t> values;
    ChartAxisKind y_kind = ChartAxisKind::Numeric;
};

/// Throws an exception if the settings name columns that do not exist, or if the roles cannot be determined.
ChartColumns resolveChartColumns(const Block & header, const FormatSettings & settings);

struct ChartSeries
{
    String name;
    /// The points. `y` is never NaN or infinite: rows without a value are skipped.
    VectorWithMemoryTracking<Float64> x;
    VectorWithMemoryTracking<Float64> y;
    /// Only for a heatmap: what every point adds to its tile. It is never negative.
    /// If empty, every point adds one.
    VectorWithMemoryTracking<Float64> weight;
};

/// The data of a chart, extracted from the result.
struct ChartData
{
    FormatSettings::ChartType type = FormatSettings::ChartType::Line; /// Never `Auto`.
    String title;

    ChartAxisKind x_kind = ChartAxisKind::Numeric;
    String x_name;
    VectorWithMemoryTracking<String> categories;
    /// For the time axis.
    const DateLUTImpl * time_zone = nullptr;
    bool x_has_time_of_day = false; /// False for dates.
    UInt32 x_scale = 0;             /// The number of digits in the fraction of a second.

    /// Only for a heatmap: what is along the vertical axis. The second coordinate if `y_kind` is `Numeric`;
    /// a row for every one of `y_categories` if it is `Category`, and then `y` of a point is the index of its row.
    /// Without the vertical axis, the heatmap is a single stripe, and `y` of every point is zero.
    bool has_y = false;
    ChartAxisKind y_kind = ChartAxisKind::Numeric;
    String y_name;
    VectorWithMemoryTracking<String> y_categories;

    VectorWithMemoryTracking<ChartSeries> series;
};

ChartData buildChartData(const Block & header, const ChartColumns & columns, const VectorWithMemoryTracking<Chunk> & chunks, const FormatSettings & settings);

/// Makes a text safe to show: replaces invalid UTF-8 sequences and control characters,
/// and removes the characters that change the direction of the text.
/// The values of the data are shown inside a terminal and inside a document, and must not be able to control either.
String sanitizeChartText(std::string_view text);

}
