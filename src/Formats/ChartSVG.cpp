#include <Formats/ChartSVG.h>

#include <Common/SetWithMemoryTracking.h>
#include <Formats/ChartColor.h>
#include <IO/Operators.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>

#include <fmt/format.h>

#include <algorithm>
#include <cmath>


namespace DB
{

namespace
{

using Anchor = ChartScene::Anchor;
using TextRole = ChartScene::TextRole;

constexpr size_t NUM_COLORS = 8;

/// The colors are selected for each of the color schemes separately. The colors of the series are in the order
/// that keeps the adjacent ones distinguishable with any kind of color vision, so the order matters.
/// The first series, which is the only one of most charts, is of the yellow of ClickHouse in the dark theme, and magenta in the light theme,
/// as on a white surface the yellow is hardly visible. Magenta is hard to tell from blue without the perception of red,
/// so the order of the rest of the colors is different in the light theme.
struct Theme
{
    const char * surface = nullptr;
    const char * primary_text = nullptr;
    const char * secondary_text = nullptr;
    const char * grid = nullptr;
    const char * axis = nullptr;
    ChartColor series[NUM_COLORS] = {};
};

constexpr Theme LIGHT_THEME
{
    .surface = "#ffffff",
    .primary_text = "#191919",
    .secondary_text = "#666666",
    .grid = "#e7e7e7",
    .axis = "#c2c2c2",
    .series = {
        {0xff, 0x00, 0xc8}, {0x00, 0x8a, 0x17}, {0x00, 0xb8, 0x94}, {0x6a, 0x4c, 0xe2},
        {0xf4, 0x72, 0x30}, {0x25, 0x7d, 0xe0}, {0xf2, 0xa6, 0x00}, {0xec, 0x46, 0x47}},
};

constexpr Theme DARK_THEME
{
    .surface = "#191919",
    .primary_text = "#efefef",
    .secondary_text = "#9c9c9c",
    .grid = "#303030",
    .axis = "#474747",
    .series = {
        {0xfa, 0xff, 0x69}, {0x33, 0x8c, 0xed}, {0xe7, 0x66, 0x24}, {0x00, 0xa8, 0x88},
        {0xe2, 0x4d, 0x8b}, {0x0a, 0xac, 0x23}, {0x98, 0x87, 0xef}, {0xeb, 0x62, 0x63}},
};

constexpr Float64 FONT_SIZE = 12;
constexpr Float64 LINE_HEIGHT = 16;
constexpr Float64 TITLE_FONT_SIZE = 14;
constexpr Float64 TITLE_HEIGHT = 22;
/// The width of an average character of the font, which is not known: enough for the digits, of which the labels mostly consist.
constexpr Float64 CHARACTER_WIDTH = 7;
constexpr Float64 KEY_SIZE = 10;
constexpr Float64 TICK_LENGTH = 4;
/// The width of a line whose points are far from each other, and of a line that has a point in every pixel or more.
/// Between them, the width changes with the logarithm of the distance between the points, so that a dense line,
/// which goes up and down at every pixel, does not become a solid stripe.
constexpr Float64 MAX_LINE_WIDTH = 2;
constexpr Float64 MIN_LINE_WIDTH = 1;
/// The distance between the points from which a line has the largest width.
constexpr Float64 POINT_SPACING_FOR_MAX_LINE_WIDTH = 4;
/// The radius of the invisible area around a point of a line that shows its tooltip.
constexpr Float64 HIT_RADIUS = 8;

/// The size of a tile of a heatmap, unless the number of the tiles is requested or follows from the data.
constexpr Float64 TILE_SIZE = 10;
/// The key of the colors of a heatmap: its width and the number of the steps of the color in it.
constexpr Float64 RAMP_WIDTH = 80;
constexpr size_t RAMP_STEPS = 16;

/// Every mark of a series (a bar, a point, a line, a value next to a bar) has the class `m<series>`, and both parts of its legend item
/// (the key and the name) have the class `k<series>`, with the number of the series itself rather than the number of its color.
/// A document that shows the picture can find the marks of a series by them, to hide them when its legend item is clicked.
/// The classes `s<color>` and `l<color>` are the colors.

/// A coordinate, with two digits after the decimal point at most.
void writeCoordinate(Float64 value, WriteBuffer & out)
{
    String text = fmt::format("{:.2f}", value);
    while (text.back() == '0')
        text.pop_back();
    if (text.back() == '.')
        text.pop_back();
    if (text == "-0")
        text = "0";
    writeString(text, out);
}

struct Coordinate
{
    Float64 value;
};

WriteBuffer & operator<<(WriteBuffer & out, Coordinate coordinate)
{
    writeCoordinate(coordinate.value, out);
    return out;
}

void writeEscaped(std::string_view text, WriteBuffer & out)
{
    writeXMLStringForTextElementOrAttributeValue(text, out);
}

/// The six hexadecimal digits of a color.
String toHex(ChartColor color)
{
    return fmt::format(
        "{:02x}{:02x}{:02x}", static_cast<UInt32>(color.red), static_cast<UInt32>(color.green), static_cast<UInt32>(color.blue));
}

void writeThemeRules(const Theme & theme, size_t num_colors, bool has_tiles, const ChartBandColors * bands, WriteBuffer & out)
{
    out << ".bg{fill:" << theme.surface << "}"
        << "text{fill:" << theme.secondary_text << "}"
        << ".title,.value{fill:" << theme.primary_text << "}"
        << ".grid{stroke:" << theme.grid << "}"
        << ".axis{stroke:" << theme.axis << "}"
        << ".dot{stroke:" << theme.surface << "}";
    if (has_tiles)
        out << ".tiles :hover{stroke:" << theme.primary_text << "}";
    if (bands)
        for (size_t i = 0; i < ChartBandColors::count; ++i)
            out << ".positive" << i << "{fill:#" << toHex(bands->positive[i]) << "}"
                << ".negative" << i << "{fill:#" << toHex(bands->negative[i]) << "}";
    for (size_t i = 0; i < num_colors; ++i)
        out << ".s" << i << "{fill:#" << toHex(theme.series[i]) << "}"
            << ".l" << i << "{stroke:#" << toHex(theme.series[i]) << "}";
}

void writeTooltip(const String & tooltip, WriteBuffer & out)
{
    out << "<title>";
    writeEscaped(tooltip, out);
    out << "</title>";
}

/// A rectangle of a color of a heatmap: of the color of a series, or of a mix of them,
/// which is the more opaque over the surface, the stronger it is. Without the end of the tag.
/// A mix has the color of the light theme in the attribute, and a class named after its color in the dark theme,
/// whose rule, which is only in the dark theme, overrides the attribute (see `writeMixedTileRules`).
void writeShade(
    Float64 left, Float64 top, Float64 width, Float64 height, const ChartTileColor & color, ChartColor dark_color, WriteBuffer & out)
{
    out << "<path ";
    if (color.pure)
        out << R"(class="s)" << color.series % NUM_COLORS << '"';
    else
        out << R"(class="d)" << toHex(dark_color) << R"(" fill="#)" << toHex(color.color) << '"';

    out << " d=\"M" << Coordinate{left} << " " << Coordinate{top}
        << "h" << Coordinate{width} << "v" << Coordinate{height} << "h" << Coordinate{-width} << R"(z")";

    if (color.strength < 0.995)
        out << " fill-opacity=\"" << Coordinate{color.strength} << '"';
}

ChartTileColor getTileColor(const ChartScene::Tiles & tiles, size_t row, size_t column, const Theme & theme)
{
    return mixChartTileColor(tiles.sharesOfTile(row, column), tiles.num_series, theme.series, NUM_COLORS);
}

/// The rules of the dark theme for the tiles that are of a mix of the colors of several series.
void writeMixedTileRules(const ChartScene & scene, WriteBuffer & out)
{
    SetWithMemoryTracking<String> colors;
    for (const auto & tiles : scene.tiles)
    {
        if (tiles.num_series < 2)
            continue;

        for (size_t row = 0; row < tiles.rows; ++row)
        {
            for (size_t column = 0; column < tiles.columns; ++column)
            {
                auto color = getTileColor(tiles, row, column, DARK_THEME);
                if (color.strength > 0 && !color.pure)
                    colors.insert(toHex(color.color));
            }
        }
    }

    for (const auto & color : colors)
        out << ".d" << color << "{fill:#" << color << "}";
}

void writeTiles(const ChartScene::Tiles & tiles, WriteBuffer & out)
{
    /// The tiles are apart if they are large enough for that, and they are a continuous image otherwise.
    Float64 smaller_side = std::min(tiles.tile_width, tiles.tile_height);
    Float64 gap = 0;
    if (smaller_side >= 20)
        gap = 2;
    else if (smaller_side >= 8)
        gap = 1;

    /// The rows of a heatmap with a row for every category are apart already.
    Float64 width = tiles.tile_width - gap;
    Float64 height = tiles.row_pitch > tiles.tile_height ? tiles.tile_height : tiles.tile_height - gap;

    out << R"(<g class="tiles">)" "\n";
    for (size_t row = 0; row < tiles.rows; ++row)
    {
        Float64 top = tiles.top + tiles.row_pitch * static_cast<Float64>(row);
        for (size_t column = 0; column < tiles.columns; ++column)
        {
            auto color = getTileColor(tiles, row, column, LIGHT_THEME);
            if (!(color.strength > 0))
                continue;

            auto dark_color = getTileColor(tiles, row, column, DARK_THEME).color;
            writeShade(tiles.left + tiles.tile_width * static_cast<Float64>(column), top, width, height, color, dark_color, out);

            const String * tooltip = tiles.tooltips.empty() ? nullptr : &tiles.tooltips[row * tiles.columns + column];
            if (tooltip && !tooltip->empty())
            {
                out << ">";
                writeTooltip(*tooltip, out);
                out << "</path>\n";
            }
            else
                out << "/>\n";
        }
    }
    out << "</g>\n";
}

void writeRamp(const ChartScene::Ramp & ramp, WriteBuffer & out)
{
    Float64 step = ramp.width / static_cast<Float64>(RAMP_STEPS);
    out << R"(<g class="ramp">)" "\n";
    for (size_t i = 0; i < RAMP_STEPS; ++i)
    {
        ChartTileColor color;
        color.pure = true;
        color.series = ramp.series;
        color.strength = getChartTileStrength(static_cast<Float64>(i + 1) / static_cast<Float64>(RAMP_STEPS));
        writeShade(ramp.x + step * static_cast<Float64>(i), ramp.y + (LINE_HEIGHT - KEY_SIZE) / 2, step, KEY_SIZE, color, color.color, out);
        out << "/>\n";
    }
    out << "</g>\n";
}

/// The outline of a bar: a rectangle from the base to the tip.
void writeBarPath(const ChartScene::Bar & bar, WriteBuffer & out)
{
    auto x = [](Float64 value) { return Coordinate{value}; };

    if (bar.horizontal)
        out << "M" << x(bar.base) << " " << x(bar.band_begin)
            << "H" << x(bar.tip)
            << "V" << x(bar.band_end)
            << "H" << x(bar.base) << "Z";
    else
        out << "M" << x(bar.band_begin) << " " << x(bar.base)
            << "V" << x(bar.tip)
            << "H" << x(bar.band_end)
            << "V" << x(bar.base) << "Z";
}

}


void renderChartSVG(const ChartScene & scene, WriteBuffer & out)
{
    auto x = [](Float64 value) { return Coordinate{value}; };

    auto width = static_cast<UInt64>(std::ceil(scene.width));
    auto height = static_cast<UInt64>(std::ceil(scene.height));
    size_t num_colors = std::min(scene.num_series, NUM_COLORS);

    out << R"(<svg xmlns="http://www.w3.org/2000/svg" width=")" << width << R"(" height=")" << height
        << R"(" viewBox="0 0 )" << width << " " << height << R"(" role="img")";
    if (!scene.title.empty())
    {
        out << " aria-label=\"";
        writeEscaped(scene.title, out);
        out << '"';
    }
    out << ">\n";

    /// The radius of a point depends on the number of the points. A point has a ring of the color of the surface around it,
    /// so that overlapping points can be told apart.
    Float64 dot_radius = 4;
    Float64 dot_ring = 2;
    if (scene.num_visible_dots > 3000)
    {
        dot_radius = 2;
        dot_ring = 0.5;
    }
    else if (scene.num_visible_dots > 300)
    {
        dot_radius = 3;
        dot_ring = 1;
    }

    Float64 line_width = MAX_LINE_WIDTH;
    if (scene.line_point_spacing < POINT_SPACING_FOR_MAX_LINE_WIDTH)
        line_width = MIN_LINE_WIDTH
            + (MAX_LINE_WIDTH - MIN_LINE_WIDTH) * std::max(std::log2(scene.line_point_spacing), 0.0) / std::log2(POINT_SPACING_FOR_MAX_LINE_WIDTH);

    /// The picture has no rounded corners: the bars and the keys of the legend are plain rectangles,
    /// and the lines have the joins and the caps that are the default ones (`miter` and `butt`).
    out << "<style>"
        << "text{font:" << static_cast<UInt64>(FONT_SIZE) << R"(px system-ui,-apple-system,"Segoe UI",sans-serif;font-variant-numeric:tabular-nums})"
        << ".title{font-size:" << static_cast<UInt64>(TITLE_FONT_SIZE) << "px;font-weight:600}"
        << ".grid,.axis{fill:none;shape-rendering:crispEdges}"
        << ".line{fill:none;stroke-width:" << x(line_width) << "}"
        << ".dot{stroke-width:" << x(dot_ring) << "}"
        << ".hit{fill:transparent}"
        << ".bar:hover,.dot:hover{opacity:.75}";
    bool has_tiles = !scene.tiles.empty();
    if (has_tiles)
        out << ".tiles,.ramp{shape-rendering:crispEdges}";
    writeThemeRules(LIGHT_THEME, num_colors, has_tiles, scene.bands.empty() ? nullptr : &LIGHT_BANDS, out);
    out << "@media (prefers-color-scheme:dark){";
    writeThemeRules(DARK_THEME, num_colors, has_tiles, scene.bands.empty() ? nullptr : &DARK_BANDS, out);
    writeMixedTileRules(scene, out);
    out << "}</style>\n";

    out << R"(<rect class="bg" width="100%" height="100%"/>)" "\n";

    /// The grid: a horizontal line at every tick of the vertical axis.
    for (const auto & axis : scene.axes)
    {
        if (!axis.vertical || !axis.grid || axis.ticks.empty())
            continue;

        out << R"(<path class="grid" d=")";
        for (Float64 tick : axis.ticks)
            out << "M" << x(scene.plot_left) << " " << x(tick) << "H" << x(scene.plot_right);
        out << R"("/>)" "\n";
    }

    for (const auto & tiles : scene.tiles)
        writeTiles(tiles, out);

    for (const auto & band : scene.bands)
    {
        out << R"(<path class=")" << (band.negative ? "negative" : "positive") << band.level;
        if (band.series)
            out << " m" << *band.series;
        out << R"(" d="M)" << x(band.points.front().x) << " " << x(band.base);
        for (const auto & point : band.points)
            out << "L" << x(point.x) << " " << x(point.y);
        out << "V" << x(band.base) << "Z\"/>\n";
    }

    for (const auto & bar : scene.bars)
    {
        out << R"(<path class="bar s)" << bar.series % NUM_COLORS << " m" << bar.series << R"(" d=")";
        writeBarPath(bar, out);
        if (bar.tooltip.empty())
        {
            out << R"("/>)" "\n";
        }
        else
        {
            out << R"(">)";
            writeTooltip(bar.tooltip, out);
            out << "</path>\n";
        }
    }

    for (const auto & polyline : scene.polylines)
    {
        out << R"(<polyline class="line l)" << polyline.series % NUM_COLORS << " m" << polyline.series << R"(" points=")";
        bool first = true;
        for (const auto & point : polyline.points)
        {
            if (!first)
                out << " ";
            first = false;
            out << x(point.x) << "," << x(point.y);
        }
        out << R"("/>)" "\n";
    }

    /// The axes: the horizontal one with its ticks, and the vertical one only if it has no grid
    /// (otherwise the grid is enough).
    for (const auto & axis : scene.axes)
    {
        if (axis.vertical && axis.grid && !axis.ticks.empty())
            continue;

        out << R"(<path class="axis" d=")";
        if (axis.vertical)
        {
            out << "M" << x(axis.position) << " " << x(axis.begin) << "V" << x(axis.end);
            for (Float64 tick : axis.ticks)
                out << "M" << x(axis.position) << " " << x(tick) << "h" << x(-TICK_LENGTH);
        }
        else
        {
            out << "M" << x(axis.begin) << " " << x(axis.position) << "H" << x(axis.end);
            for (Float64 tick : axis.ticks)
                out << "M" << x(tick) << " " << x(axis.position) << "v" << x(TICK_LENGTH);
        }
        out << R"("/>)" "\n";
    }

    /// The invisible points go after the visible marks, so that they are above them.
    for (bool visible : {true, false})
    {
        for (const auto & dot : scene.dots)
        {
            if (dot.visible != visible)
                continue;

            out << "<circle ";
            if (visible)
                out << R"(class="dot s)" << dot.series % NUM_COLORS << " m" << dot.series << '"';
            else
                out << R"(class="hit m)" << dot.series << '"';
            out << " cx=\"" << x(dot.x) << R"(" cy=")" << x(dot.y)
                << R"(" r=")" << x(visible ? dot_radius + dot_ring / 2 : HIT_RADIUS) << '"';

            if (dot.tooltip.empty())
            {
                out << "/>\n";
            }
            else
            {
                out << ">";
                writeTooltip(dot.tooltip, out);
                out << "</circle>\n";
            }
        }
    }

    for (const auto & ramp : scene.ramps)
        writeRamp(ramp, out);

    for (const auto & key : scene.keys)
        out << R"(<rect class="s)" << key.series % NUM_COLORS << " k" << key.series << R"(" x=")" << x(key.x) << R"(" y=")" << x(key.y + (LINE_HEIGHT - KEY_SIZE) / 2)
            << R"(" width=")" << x(KEY_SIZE) << R"(" height=")" << x(KEY_SIZE) << R"("/>)" "\n";

    for (const auto & text : scene.texts)
    {
        bool is_title = text.role == TextRole::Title;
        Float64 line_height = is_title ? TITLE_HEIGHT : LINE_HEIGHT;
        Float64 font_size = is_title ? TITLE_FONT_SIZE : FONT_SIZE;
        /// The position of the text is its top, and SVG needs the base line.
        Float64 base_line = text.y + (line_height - font_size) / 2 + font_size * 0.8;

        out << R"(<text x=")" << x(text.x) << R"(" y=")" << x(base_line) << '"';
        if (text.anchor == Anchor::Middle)
            out << " text-anchor=\"middle\"";
        else if (text.anchor == Anchor::End)
            out << " text-anchor=\"end\"";
        if (is_title)
            out << " class=\"title\"";
        else if (text.role == TextRole::Value)
        {
            out << " class=\"value";
            if (text.series)
                out << " m" << *text.series;
            out << '"';
        }
        else if (text.series)
            out << " class=\"k" << *text.series << '"';
        out << ">";
        writeEscaped(text.text, out);
        out << "</text>\n";
    }

    out << "</svg>\n";
}

ChartMetrics getChartMetricsSVG(size_t width, size_t height, bool auto_height, size_t grid_size)
{
    ChartMetrics metrics;
    metrics.width = static_cast<Float64>(width);
    metrics.height = static_cast<Float64>(height);
    metrics.auto_height = auto_height;
    metrics.char_width = CHARACTER_WIDTH;
    metrics.line_height = LINE_HEIGHT;
    metrics.title_char_width = CHARACTER_WIDTH * TITLE_FONT_SIZE / FONT_SIZE;
    metrics.title_height = TITLE_HEIGHT;
    metrics.padding = 12;
    metrics.label_gap = 6;
    metrics.axis_thickness = 0;
    metrics.tick_length = TICK_LENGTH;
    metrics.min_tick_spacing = 40;
    metrics.axis_label_gap = 2;
    metrics.caption_gap = 12;
    metrics.legend_key_width = KEY_SIZE + 6;
    metrics.legend_item_gap = 16;
    metrics.max_bar_thickness = 24;
    metrics.bar_gap = 2;
    metrics.bar_thickness = 16;
    metrics.cells = false;
    metrics.tooltips = true;
    metrics.ascii = false;
    metrics.tile_size = TILE_SIZE;
    metrics.grid_size = grid_size;
    metrics.stripe_thickness = 20;
    metrics.single_stripe_thickness = 32;
    metrics.stripe_gap = 2;
    metrics.ramp_width = RAMP_WIDTH;
    return metrics;
}

}
