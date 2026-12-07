#include <Formats/ChartSVG.h>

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
struct Theme
{
    const char * surface;
    const char * primary_text;
    const char * secondary_text;
    const char * grid;
    const char * axis;
    const char * series[NUM_COLORS];
};

constexpr Theme LIGHT_THEME
{
    .surface = "#ffffff",
    .primary_text = "#191919",
    .secondary_text = "#666666",
    .grid = "#e7e7e7",
    .axis = "#c2c2c2",
    .series = {"#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"},
};

constexpr Theme DARK_THEME
{
    .surface = "#191919",
    .primary_text = "#efefef",
    .secondary_text = "#9c9c9c",
    .grid = "#303030",
    .axis = "#474747",
    .series = {"#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"},
};

constexpr Float64 FONT_SIZE = 12;
constexpr Float64 LINE_HEIGHT = 16;
constexpr Float64 TITLE_FONT_SIZE = 14;
constexpr Float64 TITLE_HEIGHT = 22;
/// The width of an average character of the font, which is not known: enough for the digits, of which the labels mostly consist.
constexpr Float64 CHARACTER_WIDTH = 7;
constexpr Float64 KEY_SIZE = 10;
constexpr Float64 TICK_LENGTH = 4;
/// The radius of the rounded corners at the tip of a bar. The base of a bar is square.
constexpr Float64 BAR_CORNER_RADIUS = 4;
/// The radius of the invisible area around a point of a line that shows its tooltip.
constexpr Float64 HIT_RADIUS = 8;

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

void writeThemeRules(const Theme & theme, size_t num_colors, WriteBuffer & out)
{
    out << ".bg{fill:" << theme.surface << "}"
        << "text{fill:" << theme.secondary_text << "}"
        << ".title,.value{fill:" << theme.primary_text << "}"
        << ".grid{stroke:" << theme.grid << "}"
        << ".axis{stroke:" << theme.axis << "}"
        << ".dot{stroke:" << theme.surface << "}";
    for (size_t i = 0; i < num_colors; ++i)
        out << ".s" << i << "{fill:" << theme.series[i] << "}"
            << ".l" << i << "{stroke:" << theme.series[i] << "}";
}

void writeTooltip(const String & tooltip, WriteBuffer & out)
{
    out << "<title>";
    writeEscaped(tooltip, out);
    out << "</title>";
}

/// The outline of a bar: a rectangle from the base to the tip, with rounded corners at the tip.
void writeBarPath(const ChartScene::Bar & bar, WriteBuffer & out)
{
    Float64 begin = bar.band_begin;
    Float64 end = bar.band_end;
    Float64 direction = bar.tip >= bar.base ? 1 : -1;
    Float64 radius = std::min({BAR_CORNER_RADIUS, (end - begin) / 2, std::abs(bar.tip - bar.base)});
    Float64 shoulder = bar.tip - direction * radius;

    auto x = [](Float64 value) { return Coordinate{value}; };

    if (bar.horizontal)
        out << "M" << x(bar.base) << " " << x(begin)
            << "H" << x(shoulder)
            << "Q" << x(bar.tip) << " " << x(begin) << " " << x(bar.tip) << " " << x(begin + radius)
            << "V" << x(end - radius)
            << "Q" << x(bar.tip) << " " << x(end) << " " << x(shoulder) << " " << x(end)
            << "H" << x(bar.base) << "Z";
    else
        out << "M" << x(begin) << " " << x(bar.base)
            << "V" << x(shoulder)
            << "Q" << x(begin) << " " << x(bar.tip) << " " << x(begin + radius) << " " << x(bar.tip)
            << "H" << x(end - radius)
            << "Q" << x(end) << " " << x(bar.tip) << " " << x(end) << " " << x(shoulder)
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

    out << "<style>"
        << "text{font:" << static_cast<UInt64>(FONT_SIZE) << R"(px system-ui,-apple-system,"Segoe UI",sans-serif;font-variant-numeric:tabular-nums})"
        << ".title{font-size:" << static_cast<UInt64>(TITLE_FONT_SIZE) << "px;font-weight:600}"
        << ".grid,.axis{fill:none;shape-rendering:crispEdges}"
        << ".line{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}"
        << ".dot{stroke-width:" << x(dot_ring) << "}"
        << ".hit{fill:transparent}"
        << ".bar:hover,.dot:hover{opacity:.75}";
    writeThemeRules(LIGHT_THEME, num_colors, out);
    out << "@media (prefers-color-scheme:dark){";
    writeThemeRules(DARK_THEME, num_colors, out);
    out << "}</style>\n";

    out << R"(<rect class="bg" width="100%" height="100%"/>)" "\n";

    /// The grid: a horizontal line at every tick of the vertical axis.
    for (const auto & axis : scene.axes)
    {
        if (!axis.vertical || axis.ticks.empty())
            continue;

        out << R"(<path class="grid" d=")";
        for (Float64 tick : axis.ticks)
            out << "M" << x(scene.plot_left) << " " << x(tick) << "H" << x(scene.plot_right);
        out << R"("/>)" "\n";
    }

    for (const auto & bar : scene.bars)
    {
        out << R"(<path class="bar s)" << bar.series % NUM_COLORS << R"(" d=")";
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
        out << R"(<polyline class="line l)" << polyline.series % NUM_COLORS << R"(" points=")";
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

    /// The axes: the horizontal one with its ticks, and the vertical one only if it has no ticks
    /// (otherwise the grid is enough).
    for (const auto & axis : scene.axes)
    {
        if (axis.vertical && !axis.ticks.empty())
            continue;

        out << R"(<path class="axis" d=")";
        if (axis.vertical)
        {
            out << "M" << x(axis.position) << " " << x(axis.begin) << "V" << x(axis.end);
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
                out << R"(class="dot s)" << dot.series % NUM_COLORS << '"';
            else
                out << R"(class="hit")";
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

    for (const auto & key : scene.keys)
        out << R"(<rect class="s)" << key.series % NUM_COLORS << R"(" x=")" << x(key.x) << R"(" y=")" << x(key.y + (LINE_HEIGHT - KEY_SIZE) / 2)
            << R"(" width=")" << x(KEY_SIZE) << R"(" height=")" << x(KEY_SIZE) << R"(" rx="2"/>)" "\n";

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
            out << " class=\"value\"";
        out << ">";
        writeEscaped(text.text, out);
        out << "</text>\n";
    }

    out << "</svg>\n";
}

ChartMetrics getChartMetricsSVG(size_t width, size_t height, bool auto_height)
{
    ChartMetrics metrics;
    metrics.width = static_cast<Float64>(width);
    metrics.height = static_cast<Float64>(height);
    metrics.auto_height = auto_height;
    metrics.char_width = CHARACTER_WIDTH;
    metrics.line_height = LINE_HEIGHT;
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
    return metrics;
}

}
