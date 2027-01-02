#include <Formats/ChartData.h>

#include <Columns/ColumnNullable.h>
#include <Columns/replaceNegativeZeros.h>
#include <Core/Block.h>
#include <Core/Defines.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <IO/WriteBufferFromString.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/IAST.h>
#include <Parsers/parseQuery.h>
#include <Common/Arena.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/UTF8Helpers.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <cmath>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_MANY_ROWS;
}

namespace
{

/// More series than that cannot be told apart, and it is more likely that a wrong column was taken for the series.
constexpr size_t MAX_SERIES = 100;

/// Unlike lines and points, whose number is limited by the resolution of the image, every bar is drawn separately.
constexpr size_t MAX_BARS = 10000;

/// Every row of a heatmap takes at least a line of text.
constexpr size_t MAX_HEATMAP_ROWS = 1000;

constexpr Float64 SECONDS_PER_DAY = 86400;

/// The numbers of a larger magnitude are not drawn, as well as the infinite ones:
/// the calculation of the scales needs a margin from the overflow.
constexpr Float64 MAX_MAGNITUDE = 1e300;

/// False for NaN as well.
bool canBeDrawn(Float64 value)
{
    return std::abs(value) <= MAX_MAGNITUDE;
}

DataTypePtr unwrapType(const DataTypePtr & type)
{
    return removeNullable(removeLowCardinality(type));
}

bool isNumericColumn(const Block & header, size_t position)
{
    return WhichDataType(unwrapType(header.getByPosition(position).type)).isNumber();
}

ChartAxisKind getAxisKind(const DataTypePtr & type)
{
    WhichDataType which(unwrapType(type));
    if (which.isDate() || which.isDate32() || which.isDateTime() || which.isDateTime64())
        return ChartAxisKind::Time;
    if (which.isNumber())
        return ChartAxisKind::Numeric;
    return ChartAxisKind::Category;
}

size_t getColumnOfExpression(const Block & header, const String & setting_name, const IAST & expression)
{
    String name = expression.getColumnName();
    if (!header.has(name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "There is no column `{}` in the result, but the setting `{}` refers to it. The columns of the result: {}",
            name, setting_name, header.dumpNames());
    header.checkColumnIsUnambiguous(name);
    return header.getPositionByName(name);
}

/// The positions of the columns listed in the value of a setting.
/// The value is either the name of a column as is, or a list of expressions as in the `SELECT` clause.
/// The latter matches a column by the name that the expression gets in the result, so that
/// columns without an alias, such as `count()` or `toDate(time)`, can be referred to as they were written.
VectorWithMemoryTracking<size_t> findColumns(const Block & header, const String & setting_name, const String & value)
{
    if (header.has(value))
    {
        header.checkColumnIsUnambiguous(value);
        return {header.getPositionByName(value)};
    }

    ParserExpressionList parser(/* allow_alias_without_as_keyword_ = */ false);
    ASTPtr list = parseQuery(
        parser, value, fmt::format("setting {}", setting_name),
        DBMS_DEFAULT_MAX_QUERY_SIZE, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    VectorWithMemoryTracking<size_t> positions;
    positions.reserve(list->children.size());
    for (const auto & expression : list->children)
        positions.push_back(getColumnOfExpression(header, setting_name, *expression));
    return positions;
}

size_t findColumn(const Block & header, const String & setting_name, const String & value)
{
    auto positions = findColumns(header, setting_name, value);
    if (positions.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The setting `{}` must name a single column, but its value '{}' is a list of {} columns",
            setting_name, value, positions.size());
    return positions.front();
}

/// A numeric column of a chunk without its wrappers.
struct NumericColumn
{
    ColumnPtr holder;
    const IColumn * nested = nullptr;
    std::optional<NullMapView> null_map;
    bool is_float = false;

    explicit NumericColumn(const ColumnPtr & column)
        : holder(column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality())
        , nested(holder.get())
    {
        if (const auto * nullable = typeid_cast<const ColumnNullable *>(nested))
        {
            null_map = nullable->tryGetNullMapData();
            nested = &nullable->getNestedColumn();
        }

        TypeIndex type = nested->getDataType();
        is_float = type == TypeIndex::Float64 || type == TypeIndex::Float32 || type == TypeIndex::BFloat16;
    }

    /// NaN for NULL.
    [[nodiscard]] Float64 get(size_t row) const
    {
        if (null_map && (*null_map)[row])
            return std::numeric_limits<Float64>::quiet_NaN();
        return nested->getFloat64(row);
    }

    /// What tells the values that are not NULL apart: the value itself, in its bytes. It is not the number
    /// that `get` returns: two different integers above 2^53 are the same `Float64` number.
    [[nodiscard]] String key(size_t row) const
    {
        if (is_float)
        {
            /// The number itself: zero and negative zero are the same value in different bytes.
            Float64 value = nested->getFloat64(row) + 0.0;
            return String(reinterpret_cast<const char *>(&value), sizeof(value));
        }
        return String(nested->getDataAt(row));
    }
};

/// A column of a chunk whose values are categories or series.
struct TextColumn
{
    ColumnPtr holder;
    SerializationPtr serialization;
    /// The place where a key is written before it is copied.
    Arena arena;

    /// A negative zero is replaced with zero at any depth of the column, the same as the keys of `GROUP BY` are prepared:
    /// the two are equal, but their bytes are not.
    TextColumn(const ColumnPtr & column, const DataTypePtr & type)
        : holder(replaceNegativeZeros(column->convertToFullIfWrapped()))
        , serialization(type->getDefaultSerialization())
    {
    }

    /// What tells the values apart: the key of a category or of a series. It is the value itself, in the form
    /// that `GROUP BY` has for its keys (see also the constructor), so the values that are one group there
    /// are one category here.
    /// It is not the text of the value: two different values can have the same text, such as the two times of the hour
    /// that is repeated when the clocks are set back, or two strings that differ in a control character.
    /// And it is not the binary format of the value: for the same `JSON` object, it depends on how the column keeps its paths.
    [[nodiscard]] String key(size_t row)
    {
        const char * begin = nullptr;
        auto serialized = holder->serializeValueIntoArena(row, arena, begin, nullptr);
        String res(serialized);

        /// The key is the last allocation of the arena, as it is for the keys of `GROUP BY`. The memory is taken back,
        /// so the arena does not grow with the number of the rows.
        [[maybe_unused]] void * head = arena.rollback(serialized.size());
        chassert(head == serialized.data());
        return res;
    }

    /// The text of the value as it is shown.
    [[nodiscard]] String text(size_t row, const FormatSettings & settings) const
    {
        WriteBufferFromOwnString buf;
        serialization->serializeText(*holder, row, buf, settings);
        return sanitizeChartText(buf.str());
    }
};

bool isSorted(const VectorWithMemoryTracking<Float64> & values)
{
    return std::is_sorted(values.begin(), values.end());
}

String describeColumn(const Block & header, size_t position)
{
    return fmt::format("`{}` of type {}", header.getByPosition(position).name, header.getByPosition(position).type->getName());
}

/// The roles of the columns in a heatmap. It has one or two coordinates, and it shows how much there is
/// in every place: the number of the rows of the result, or the sum of the values.
ChartColumns resolveHeatmapColumns(const Block & header, const FormatSettings & settings)
{
    const auto & chart = settings.chart;
    size_t num_columns = header.columns();

    ChartColumns res;
    VectorWithMemoryTracking<UInt8> has_role(num_columns, 0);

    auto assign_role = [&](size_t position, const char * setting_name)
    {
        if (has_role[position])
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column `{}` is used more than once in the settings `chart_x`, `chart_y`, `chart_series`, `chart_value` (the last time in `{}`)",
                header.getByPosition(position).name, setting_name);
        has_role[position] = 1;
    };

    if (!chart.x.empty())
    {
        res.x = findColumn(header, "chart_x", chart.x);
        assign_role(*res.x, "chart_x");
        if (getAxisKind(header.getByPosition(*res.x).type) == ChartAxisKind::Category)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column {} cannot be the X axis of a heatmap (setting `chart_x`): it is not a number, a date or a time. "
                "To draw a row for every value of it, name it in the setting `chart_y`",
                describeColumn(header, *res.x));
    }

    if (!chart.y.empty())
    {
        res.y.push_back(findColumn(header, "chart_y", chart.y));
        assign_role(res.y.front(), "chart_y");
    }

    if (!chart.series.empty())
    {
        res.series = findColumn(header, "chart_series", chart.series);
        assign_role(*res.series, "chart_series");
    }

    if (!chart.value.empty())
    {
        res.values = findColumns(header, "chart_value", chart.value);
        for (size_t position : res.values)
        {
            assign_role(position, "chart_value");
            if (!isNumericColumn(header, position))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The column {} cannot be the value of a heatmap (setting `chart_value`): it is not numeric",
                    describeColumn(header, position));
        }
    }

    /// X is the first column that can be a coordinate.
    if (!res.x)
    {
        for (size_t i = 0; i < num_columns; ++i)
        {
            if (!has_role[i] && getAxisKind(header.getByPosition(i).type) != ChartAxisKind::Category)
            {
                res.x = i;
                has_role[i] = 1;
                break;
            }
        }

        if (!res.x)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A heatmap needs a column of numbers, dates or times for the X axis. The columns of the result: {}",
                header.dumpStructure());
    }

    /// The other roles are chosen in the order of the columns of the result, as X is.
    /// Y is the next column: the second coordinate if it is numeric, and a row for each of its values otherwise.
    /// So `time, host, count()` is a row for every host, and `x, y, category` is a mix of the colors of the categories.
    bool need_y = chart.y.empty();
    for (size_t i = 0; i < num_columns; ++i)
    {
        if (has_role[i])
            continue;

        if (need_y)
        {
            res.y.push_back(i);
            need_y = false;
        }
        else if (isNumericColumn(header, i))
        {
            /// Of the rest of the columns, the numeric ones are the values.
            if (!chart.value.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The column {} has no role in the heatmap: the columns of its values are named in the setting `chart_value`. "
                    "Add the column to the setting, or remove it from the query",
                    describeColumn(header, i));
            res.values.push_back(i);
        }
        else if (!res.series)
        {
            /// And the other one is the series: every series has a color, and the colors are mixed in the tiles.
            res.series = i;
        }
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column {} has no role in the heatmap: it is not numeric, and the series are the values of the column `{}`. "
                "Remove it from the query, or name the columns in the settings `chart_y` and `chart_series`",
                describeColumn(header, i), header.getByPosition(*res.series).name);
    }

    if (res.series && res.values.size() > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Every series of a heatmap has a color, and the series are either the values of a column (here it is `{}`) "
            "or the columns of the values, of which there are {}. Leave one column of the values in the setting `chart_value`, "
            "or remove the column of the series from the query",
            header.getByPosition(*res.series).name, res.values.size());

    if (res.values.size() > MAX_SERIES)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `Chart` format cannot draw {} columns as separate series: the maximum is {}", res.values.size(), MAX_SERIES);

    res.x_kind = getAxisKind(header.getByPosition(*res.x).type);
    if (!res.y.empty() && !isNumericColumn(header, res.y.front()))
        res.y_kind = ChartAxisKind::Category;
    return res;
}

/// The points of a heatmap: a series for every color.
void fillHeatmapData(
    ChartData & data, const Block & header, const ChartColumns & columns,
    const VectorWithMemoryTracking<Chunk> & chunks, const FormatSettings & settings, Float64 x_multiplier)
{
    data.type = FormatSettings::ChartType::Heatmap;
    data.has_y = !columns.y.empty();
    data.y_kind = columns.y_kind;

    DataTypePtr y_type;
    if (data.has_y)
    {
        const auto & y_column = header.getByPosition(columns.y.front());
        data.y_name = sanitizeChartText(y_column.name);
        y_type = y_column.type;
    }
    const bool has_rows = data.has_y && data.y_kind == ChartAxisKind::Category;

    /// The series are the values of the series column, or the columns of the values, or the only one.
    const bool weighted = !columns.values.empty();
    if (!columns.series)
    {
        if (!weighted)
            data.series.emplace_back().name = "count";
        for (size_t position : columns.values)
            data.series.emplace_back().name = sanitizeChartText(header.getByPosition(position).name);
    }

    UnorderedMapWithMemoryTracking<String, size_t> series_indices;
    UnorderedMapWithMemoryTracking<String, size_t> row_indices;
    VectorWithMemoryTracking<Float64> weights(columns.values.size());

    for (const auto & chunk : chunks)
    {
        const auto & chunk_columns = chunk.getColumns();
        size_t num_rows = chunk.getNumRows();

        NumericColumn x_values(chunk_columns[*columns.x]);

        std::optional<NumericColumn> y_values;
        std::optional<TextColumn> y_texts;
        if (has_rows)
            y_texts.emplace(chunk_columns[columns.y.front()], y_type);
        else if (data.has_y)
            y_values.emplace(chunk_columns[columns.y.front()]);

        std::optional<TextColumn> series_texts;
        if (columns.series)
            series_texts.emplace(chunk_columns[*columns.series], header.getByPosition(*columns.series).type);

        VectorWithMemoryTracking<NumericColumn> values;
        values.reserve(columns.values.size());
        for (size_t position : columns.values)
            values.emplace_back(chunk_columns[position]);

        for (size_t row = 0; row < num_rows; ++row)
        {
            Float64 x = x_values.get(row) * x_multiplier;
            if (!canBeDrawn(x))
                continue;

            Float64 y = 0;
            if (y_values)
            {
                y = y_values->get(row);
                if (!canBeDrawn(y))
                    continue;
            }

            /// A row without a value adds nothing, and it does not start a series or a row of the heatmap.
            bool has_value = !weighted;
            for (size_t i = 0; i < values.size(); ++i)
            {
                weights[i] = values[i].get(row);
                if (!canBeDrawn(weights[i]))
                    continue;
                if (weights[i] < 0)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The values of a heatmap are added up in its tiles and shown as shares of the largest sum, "
                        "so they cannot be negative, but the column `{}` has the value {}",
                        header.getByPosition(columns.values[i]).name, weights[i]);
                has_value = true;
            }
            if (!has_value)
                continue;

            if (y_texts)
            {
                auto [it, inserted] = row_indices.try_emplace(y_texts->key(row), data.y_categories.size());
                if (inserted)
                {
                    if (data.y_categories.size() >= MAX_HEATMAP_ROWS)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The column `{}` has more than {} distinct values, and each of them is a row of the heatmap. "
                            "Leave fewer of its values in the query, for example, by combining the smaller ones into one",
                            header.getByPosition(columns.y.front()).name, MAX_HEATMAP_ROWS);
                    data.y_categories.push_back(y_texts->text(row, settings));
                }
                y = static_cast<Float64>(it->second);
            }

            size_t first_series = 0;
            if (series_texts)
            {
                auto [it, inserted] = series_indices.try_emplace(series_texts->key(row), data.series.size());
                if (inserted)
                {
                    if (data.series.size() >= MAX_SERIES)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The column `{}` splits the chart into more than {} series. "
                            "Leave fewer of its values in the query, for example, by combining the smaller ones into one",
                            header.getByPosition(*columns.series).name, MAX_SERIES);
                    data.series.emplace_back().name = series_texts->text(row, settings);
                }
                first_series = it->second;
            }

            if (!weighted)
            {
                auto & series = data.series[first_series];
                series.x.push_back(x);
                series.y.push_back(y);
                continue;
            }

            for (size_t i = 0; i < values.size(); ++i)
            {
                if (!canBeDrawn(weights[i]))
                    continue;

                /// With the series column, there is one column of the values.
                auto & series = data.series[columns.series ? first_series : i];
                series.x.push_back(x);
                series.y.push_back(y);
                series.weight.push_back(weights[i]);
            }
        }
    }
}

void sortByX(ChartSeries & series)
{
    if (isSorted(series.x))
        return;

    VectorWithMemoryTracking<size_t> permutation(series.x.size());
    iota(permutation.data(), permutation.size(), size_t(0));
    std::stable_sort(permutation.begin(), permutation.end(), [&](size_t a, size_t b) { return series.x[a] < series.x[b]; });

    VectorWithMemoryTracking<Float64> x(series.x.size());
    VectorWithMemoryTracking<Float64> y(series.y.size());
    for (size_t i = 0; i < permutation.size(); ++i)
    {
        x[i] = series.x[permutation[i]];
        y[i] = series.y[permutation[i]];
    }
    series.x = std::move(x);
    series.y = std::move(y);
}

/// Removes the points whose value cannot be drawn.
void removePointsThatCannotBeDrawn(ChartSeries & series)
{
    size_t size = 0;
    for (size_t i = 0; i < series.x.size(); ++i)
    {
        if (!canBeDrawn(series.y[i]))
            continue;
        series.x[size] = series.x[i];
        series.y[size] = series.y[i];
        ++size;
    }
    series.x.resize(size);
    series.y.resize(size);
}

}


String sanitizeChartText(std::string_view text)
{
    String res;
    res.reserve(text.size());

    const auto * pos = reinterpret_cast<const UInt8 *>(text.data());
    const auto * end = pos + text.size();
    while (pos < end)
    {
        size_t length = UTF8::seqLength(*pos);
        if (length > static_cast<size_t>(end - pos) || !UTF8::isLegalSequence(pos, length))
        {
            res += "\xEF\xBF\xBD"; /// U+FFFD REPLACEMENT CHARACTER
            ++pos;
            continue;
        }

        auto code_point = UTF8::convertUTF8ToCodePoint(reinterpret_cast<const char *>(pos), length);
        if (!code_point)
        {
            res += "\xEF\xBF\xBD";
            pos += length;
            continue;
        }

        UInt32 c = *code_point;

        /// Noncharacters (U+FDD0..U+FDEF and the last two code points of every plane) and surrogates
        /// are valid as bytes of UTF-8, but they are not text: XML does not allow U+FFFE and U+FFFF at all.
        bool is_not_text = (c & 0xFFFE) == 0xFFFE || (c >= 0xFDD0 && c <= 0xFDEF) || (c >= 0xD800 && c <= 0xDFFF) || c > 0x10FFFF;
        if (is_not_text)
        {
            res += "\xEF\xBF\xBD";
            pos += length;
            continue;
        }

        bool is_control = c < 0x20 || (c >= 0x7F && c <= 0x9F) || c == 0x2028 || c == 0x2029;
        bool is_invisible = (c >= 0x200B && c <= 0x200F) || (c >= 0x202A && c <= 0x202E) || (c >= 0x2060 && c <= 0x206F) || c == 0xFEFF;

        if (is_control)
            res += ' ';
        else if (!is_invisible)
            res.append(reinterpret_cast<const char *>(pos), length);

        pos += length;
    }
    return res;
}


ChartColumns resolveChartColumns(const Block & header, const FormatSettings & settings)
{
    const auto & chart = settings.chart;
    size_t num_columns = header.columns();
    if (num_columns == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `Chart` format needs at least one column");

    if (chart.type == FormatSettings::ChartType::Heatmap)
        return resolveHeatmapColumns(header, settings);

    /// The same query can also be drawn as a heatmap with a row per category. In that notation
    /// `chart_y` names the rows and `chart_value` names the measurements.
    const bool explicit_values = !chart.value.empty();
    if (explicit_values && !chartHasSeriesRows(chart.type))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The setting `chart_value` applies only to heatmaps, sparklines and horizon charts. "
            "For other charts, name the columns in the setting `chart_y`");

    if (explicit_values && !chart.y.empty() && !chart.series.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "When `chart_value` names the values, use either `chart_y` or `chart_series` to name the rows");

    ChartColumns res;
    VectorWithMemoryTracking<UInt8> has_role(num_columns, 0);

    auto assign_role = [&](size_t position, const char * setting_name)
    {
        if (has_role[position])
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column `{}` is used more than once in the chart settings (the last time in `{}`)",
                header.getByPosition(position).name, setting_name);
        has_role[position] = 1;
    };

    if (!chart.x.empty())
    {
        res.x = findColumn(header, "chart_x", chart.x);
        assign_role(*res.x, "chart_x");
    }

    if (explicit_values && !chart.y.empty())
    {
        res.series = findColumn(header, "chart_y", chart.y);
        assign_role(*res.series, "chart_y");
    }
    else if (!chart.series.empty())
    {
        res.series = findColumn(header, "chart_series", chart.series);
        assign_role(*res.series, "chart_series");
    }

    const auto & value_columns = explicit_values ? chart.value : chart.y;
    if (!value_columns.empty())
    {
        const char * setting = explicit_values ? "chart_value" : "chart_y";
        res.y = findColumns(header, setting, value_columns);
        for (size_t position : res.y)
        {
            assign_role(position, setting);
            if (!isNumericColumn(header, position))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The column `{}` of type {} cannot be drawn along the Y axis (setting `{}`): it is not numeric",
                    header.getByPosition(position).name, header.getByPosition(position).type->getName(), setting);
        }
    }

    VectorWithMemoryTracking<size_t> free_columns;
    for (size_t i = 0; i < num_columns; ++i)
        if (!has_role[i])
            free_columns.push_back(i);

    /// The first column is X, unless it is the only one that can be Y: then the row number is X.
    if (!res.x && !free_columns.empty() && (free_columns.size() > 1 || !res.y.empty()))
    {
        res.x = free_columns.front();
        free_columns.erase(free_columns.begin());
    }

    VectorWithMemoryTracking<size_t> other_columns;
    for (size_t position : free_columns)
    {
        if (isNumericColumn(header, position))
        {
            if (value_columns.empty())
                res.y.push_back(position);
        }
        else
            other_columns.push_back(position);
    }

    if (!res.series && !other_columns.empty())
    {
        if (other_columns.size() > 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot choose the column that splits the chart into series: the columns `{}` of type {} and `{}` of type {} "
                "are both not numeric. Name it in the setting `chart_series`, and remove the other columns from the query",
                header.getByPosition(other_columns[0]).name, header.getByPosition(other_columns[0]).type->getName(),
                header.getByPosition(other_columns[1]).name, header.getByPosition(other_columns[1]).type->getName());
        res.series = other_columns.front();
    }
    else if (!other_columns.empty())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The column `{}` of type {} has no role in the chart: it is not numeric, and the series are already defined by the column `{}`. "
            "Remove it from the query",
            header.getByPosition(other_columns[0]).name, header.getByPosition(other_columns[0]).type->getName(),
            header.getByPosition(*res.series).name);
    }

    if (res.y.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `Chart` format needs at least one numeric column to draw along the Y axis. The columns of the result: {}",
            header.dumpStructure());

    if (res.y.size() > MAX_SERIES)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `Chart` format cannot draw {} columns as separate series: the maximum is {}", res.y.size(), MAX_SERIES);

    res.x_kind = res.x ? getAxisKind(header.getByPosition(*res.x).type) : ChartAxisKind::Numeric;
    return res;
}


ChartData buildChartData(const Block & header, const ChartColumns & columns, const VectorWithMemoryTracking<Chunk> & chunks, const FormatSettings & settings)
{
    ChartData data;
    data.title = sanitizeChartText(settings.chart.title);
    data.x_kind = columns.x_kind;

    /// Dates are day numbers, and the axis is in seconds.
    Float64 x_multiplier = 1;
    DataTypePtr x_type;
    if (columns.x)
    {
        const auto & x_column = header.getByPosition(*columns.x);
        data.x_name = sanitizeChartText(x_column.name);
        x_type = x_column.type;

        DataTypePtr unwrapped = unwrapType(x_type);
        WhichDataType which(unwrapped);
        if (which.isDate() || which.isDate32())
        {
            data.time_zone = &DateLUT::instance("UTC");
            x_multiplier = SECONDS_PER_DAY;
        }
        else if (which.isDateTime())
        {
            data.time_zone = &assert_cast<const DataTypeDateTime &>(*unwrapped).getTimeZone();
            data.x_has_time_of_day = true;
        }
        else if (which.isDateTime64())
        {
            const auto & type = assert_cast<const DataTypeDateTime64 &>(*unwrapped);
            data.time_zone = &type.getTimeZone();
            data.x_has_time_of_day = true;
            data.x_scale = type.getScale();
        }
    }

    if (settings.chart.type == FormatSettings::ChartType::Heatmap)
    {
        fillHeatmapData(data, header, columns, chunks, settings, x_multiplier);
        return data;
    }

    VectorWithMemoryTracking<String> y_names;
    for (size_t position : columns.y)
        y_names.push_back(sanitizeChartText(header.getByPosition(position).name));

    /// Without a column of series, every Y column is a series. With it, every its value is: one for each of the Y columns.
    if (!columns.series)
        for (const auto & name : y_names)
            data.series.emplace_back().name = name;

    UnorderedMapWithMemoryTracking<String, size_t> first_series_of_key;
    UnorderedMapWithMemoryTracking<String, size_t> category_indices;
    size_t row_number = 0;

    /// In a bar chart, the rows of a series with the same X are one bar of the sum of their values, as if their bars
    /// stood on each other: a bar shows an amount, and otherwise the bars would be drawn over each other.
    /// Whether the chart has bars is known before the data: `auto` chooses them only for categories.
    const bool has_bars = settings.chart.type == FormatSettings::ChartType::Bar
        || (settings.chart.type == FormatSettings::ChartType::Auto && data.x_kind == ChartAxisKind::Category);
    /// For every series: the place of the bar of every value of X. The value is told by its bytes,
    /// not by the number of its coordinate: two different integers above 2^53 have the same coordinate.
    VectorWithMemoryTracking<UnorderedMapWithMemoryTracking<String, size_t>> bars_of_series;

    for (const auto & chunk : chunks)
    {
        const auto & chunk_columns = chunk.getColumns();
        size_t num_rows = chunk.getNumRows();

        std::optional<NumericColumn> x_values;
        std::optional<TextColumn> x_texts;
        if (columns.x)
        {
            if (columns.x_kind == ChartAxisKind::Category)
                x_texts.emplace(chunk_columns[*columns.x], x_type);
            else
                x_values.emplace(chunk_columns[*columns.x]);
        }

        std::optional<TextColumn> series_texts;
        if (columns.series)
            series_texts.emplace(chunk_columns[*columns.series], header.getByPosition(*columns.series).type);

        VectorWithMemoryTracking<NumericColumn> y_values;
        y_values.reserve(columns.y.size());
        for (size_t position : columns.y)
            y_values.emplace_back(chunk_columns[position]);

        for (size_t row = 0; row < num_rows; ++row)
        {
            ++row_number;

            /// A row without a value adds nothing, and it does not start a category or a series.
            /// Otherwise the categories without a single bar would take the place on the chart, and any number of them.
            bool has_value = false;
            for (const auto & values : y_values)
                has_value = has_value || canBeDrawn(values.get(row));
            if (!has_value)
                continue;

            Float64 x = 0;
            if (x_texts)
            {
                auto [it, inserted] = category_indices.try_emplace(x_texts->key(row), data.categories.size());
                if (inserted)
                    data.categories.push_back(x_texts->text(row, settings));
                x = static_cast<Float64>(it->second);
            }
            else if (x_values)
            {
                x = x_values->get(row) * x_multiplier;
                if (!canBeDrawn(x))
                    continue;
            }
            else
            {
                x = static_cast<Float64>(row_number);
            }

            String x_key;
            if (has_bars)
            {
                /// The number of a category or of a row is exact.
                if (x_values)
                    x_key = x_values->key(row);
                else
                    x_key.assign(reinterpret_cast<const char *>(&x), sizeof(x));
            }

            size_t first_series = 0;
            if (series_texts)
            {
                auto [it, inserted] = first_series_of_key.try_emplace(series_texts->key(row), data.series.size());
                if (inserted)
                {
                    if (data.series.size() + y_names.size() > MAX_SERIES)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The column `{}` splits the chart into more than {} series. "
                            "Leave fewer of its values in the query, for example, by combining the smaller ones into one",
                            header.getByPosition(*columns.series).name, MAX_SERIES);

                    String name = series_texts->text(row, settings);
                    for (const auto & y_name : y_names)
                        data.series.emplace_back().name = y_names.size() == 1 ? name : fmt::format("{}, {}", name, y_name);
                }
                first_series = it->second;
            }

            for (size_t i = 0; i < y_values.size(); ++i)
            {
                Float64 y = y_values[i].get(row);
                if (!canBeDrawn(y))
                    continue;

                auto & series = data.series[first_series + i];
                if (has_bars)
                {
                    if (bars_of_series.size() < data.series.size())
                        bars_of_series.resize(data.series.size());

                    auto [it, inserted] = bars_of_series[first_series + i].try_emplace(x_key, series.x.size());
                    if (!inserted)
                    {
                        /// The sum is not limited on the way: it would depend on the order of the rows.
                        series.y[it->second] += y;
                        continue;
                    }
                }
                series.x.push_back(x);
                series.y.push_back(y);
            }
        }
    }

    data.type = settings.chart.type;
    if (data.type == FormatSettings::ChartType::Auto)
    {
        if (data.x_kind == ChartAxisKind::Time)
            data.type = FormatSettings::ChartType::Line;
        else if (data.x_kind == ChartAxisKind::Category)
            data.type = FormatSettings::ChartType::Bar;
        else if (std::ranges::all_of(data.series, [](const ChartSeries & series) { return isSorted(series.x); }))
            data.type = FormatSettings::ChartType::Line;
        else
            data.type = FormatSettings::ChartType::Scatter;
    }

    if (data.type == FormatSettings::ChartType::Line || chartHasSeriesRows(data.type))
    {
        for (auto & series : data.series)
            sortByX(series);
    }
    else if (data.type == FormatSettings::ChartType::Bar)
    {
        /// The bars are counted before the ones that cannot be drawn are skipped: the category of a skipped bar
        /// still has its place on the chart.
        size_t num_bars = 0;
        for (const auto & series : data.series)
            num_bars += series.x.size();
        if (num_bars > MAX_BARS)
            throw Exception(ErrorCodes::TOO_MANY_ROWS,
                "A chart cannot have {} bars: the maximum is {}. Aggregate the data in the query into fewer bars, "
                "or choose another kind of the chart with the setting `chart_type`",
                num_bars, MAX_BARS);

        /// The sum of the values of a bar can be out of the range of what is drawn, or not a number,
        /// if it was infinite on the way. Such a bar is skipped, as a row with such a value is.
        for (auto & series : data.series)
            removePointsThatCannotBeDrawn(series);
    }

    return data;
}

}
