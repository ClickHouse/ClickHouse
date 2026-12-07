#include <Formats/ChartData.h>

#include <Columns/ColumnNullable.h>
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
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/UTF8Helpers.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>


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
    return header.getPositionByName(name);
}

/// The positions of the columns listed in the value of a setting.
/// The value is either the name of a column as is, or a list of expressions as in the `SELECT` clause.
/// The latter matches a column by the name that the expression gets in the result, so that
/// columns without an alias, such as `count()` or `toDate(time)`, can be referred to as they were written.
VectorWithMemoryTracking<size_t> findColumns(const Block & header, const String & setting_name, const String & value)
{
    if (header.has(value))
        return {header.getPositionByName(value)};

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
    const NullMap * null_map = nullptr;

    explicit NumericColumn(const ColumnPtr & column)
        : holder(column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality())
        , nested(holder.get())
    {
        if (const auto * nullable = typeid_cast<const ColumnNullable *>(nested))
        {
            null_map = &nullable->getNullMapData();
            nested = &nullable->getNestedColumn();
        }
    }

    /// NaN for NULL.
    [[nodiscard]] Float64 get(size_t row) const
    {
        if (null_map && (*null_map)[row])
            return std::numeric_limits<Float64>::quiet_NaN();
        return nested->getFloat64(row);
    }
};

/// A column of a chunk whose values are shown as text.
struct TextColumn
{
    ColumnPtr holder;
    SerializationPtr serialization;

    TextColumn(const ColumnPtr & column, const DataTypePtr & type)
        : holder(column->convertToFullIfWrapped())
        , serialization(type->getDefaultSerialization())
    {
    }

    [[nodiscard]] String get(size_t row, const FormatSettings & settings) const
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

void sortByX(ChartSeries & series)
{
    if (isSorted(series.x))
        return;

    VectorWithMemoryTracking<size_t> permutation(series.x.size());
    std::iota(permutation.begin(), permutation.end(), 0);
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

    ChartColumns res;
    VectorWithMemoryTracking<UInt8> has_role(num_columns, 0);

    auto assign_role = [&](size_t position, const char * setting_name)
    {
        if (has_role[position])
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column `{}` is used more than once in the settings `chart_x`, `chart_y`, `chart_series` (the last time in `{}`)",
                header.getByPosition(position).name, setting_name);
        has_role[position] = 1;
    };

    if (!chart.x.empty())
    {
        res.x = findColumn(header, "chart_x", chart.x);
        assign_role(*res.x, "chart_x");
    }

    if (!chart.series.empty())
    {
        res.series = findColumn(header, "chart_series", chart.series);
        assign_role(*res.series, "chart_series");
    }

    if (!chart.y.empty())
    {
        res.y = findColumns(header, "chart_y", chart.y);
        for (size_t position : res.y)
        {
            assign_role(position, "chart_y");
            if (!isNumericColumn(header, position))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The column `{}` of type {} cannot be drawn along the Y axis (setting `chart_y`): it is not numeric",
                    header.getByPosition(position).name, header.getByPosition(position).type->getName());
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
            if (chart.y.empty())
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

            Float64 x = 0;
            if (x_texts)
            {
                auto [it, inserted] = category_indices.try_emplace(x_texts->get(row, settings), data.categories.size());
                if (inserted)
                    data.categories.push_back(it->first);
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

            size_t first_series = 0;
            if (series_texts)
            {
                String key = series_texts->get(row, settings);
                auto [it, inserted] = first_series_of_key.try_emplace(key, data.series.size());
                if (inserted)
                {
                    if (data.series.size() + y_names.size() > MAX_SERIES)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The column `{}` splits the chart into more than {} series. "
                            "Leave fewer of its values in the query, for example, by combining the smaller ones into one",
                            header.getByPosition(*columns.series).name, MAX_SERIES);

                    for (const auto & y_name : y_names)
                        data.series.emplace_back().name = y_names.size() == 1 ? key : fmt::format("{}, {}", key, y_name);
                }
                first_series = it->second;
            }

            for (size_t i = 0; i < y_values.size(); ++i)
            {
                Float64 y = y_values[i].get(row);
                if (!canBeDrawn(y))
                    continue;

                auto & series = data.series[first_series + i];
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

    if (data.type == FormatSettings::ChartType::Line)
    {
        for (auto & series : data.series)
            sortByX(series);
    }
    else if (data.type == FormatSettings::ChartType::Bar)
    {
        size_t num_bars = 0;
        for (const auto & series : data.series)
            num_bars += series.x.size();
        if (num_bars > MAX_BARS)
            throw Exception(ErrorCodes::TOO_MANY_ROWS,
                "A chart cannot have {} bars: the maximum is {}. Aggregate the data in the query into fewer bars, "
                "or choose another kind of the chart with the setting `chart_type`",
                num_bars, MAX_BARS);
    }

    return data;
}

}
