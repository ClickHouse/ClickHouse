#include <Formats/ChartUnicode.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Common/UTF8Helpers.h>

#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <string_view>


namespace DB
{

namespace
{

using Anchor = ChartScene::Anchor;
using TextRole = ChartScene::TextRole;

/// The colors of the series: the entries of the 256-color palette of terminals that are the closest
/// to the colors of the vector image. Unlike the first 16 colors, they are the same in every terminal.
constexpr UInt8 SERIES_COLORS[] = {33, 166, 36, 172, 168, 34, 105, 203};

constexpr char32_t FULL_BLOCK = U'█';
constexpr char32_t LOWER_ONE_EIGHTH_BLOCK = U'▁'; /// Followed by the taller ones, up to seven eighths.
constexpr char32_t LEFT_ONE_EIGHTH_BLOCK = U'▏';  /// Preceded by the wider ones, up to seven eighths.
constexpr char32_t UPPER_HALF_BLOCK = U'▀';
constexpr char32_t UPPER_ONE_EIGHTH_BLOCK = U'▔';
constexpr char32_t RIGHT_HALF_BLOCK = U'▐';
constexpr char32_t RIGHT_ONE_EIGHTH_BLOCK = U'▕';
constexpr char32_t BRAILLE_PATTERN_BLANK = U'⠀';

/// The dots of a Braille pattern, by the row and the column of the dot.
constexpr UInt8 BRAILLE_DOTS[4][2] = {{0x01, 0x08}, {0x02, 0x10}, {0x04, 0x20}, {0x40, 0x80}};

/// The row of the dots, out of four, of the line of a horizontal axis made of Braille patterns. The ticks go down from it.
constexpr Int64 AXIS_DOT_ROW = 1;

/// The positions are compared with the edges of the cells, and are not exact.
constexpr Float64 EPSILON = 1e-6;

struct Cell
{
    char32_t character = 0; /// Zero: an empty cell, or a Braille pattern if there are dots.
    UInt32 combining = 0;   /// If not zero, the index (plus one) of the combining characters that follow the character.
    UInt8 dots = 0;
    UInt8 color = 0;        /// Zero: the default color; otherwise the number of the series plus one.
    bool bold = false;
    bool continuation = false; /// The right half of a wide character.

    [[nodiscard]] bool empty() const { return character == 0 && dots == 0; }
};

class Canvas
{
public:
    Canvas(Int64 width_, Int64 height_)
        : width(width_)
        , height(height_)
        , cells(static_cast<size_t>(width_ * height_))
    {
    }

    /// The index of the cell that contains the position, or the nearest one if it is outside.
    static Int64 toIndex(Float64 position, Int64 size)
    {
        if (!(position >= 0))
            return 0;
        if (position >= static_cast<Float64>(size))
            return size - 1;
        return static_cast<Int64>(position);
    }

    void put(Int64 column, Int64 row, char32_t character, UInt8 color = 0, bool bold = false)
    {
        if (column < 0 || column >= width || row < 0 || row >= height)
            return;
        cells[row * width + column] = Cell{.character = character, .color = color, .bold = bold};
    }

    void setDot(Int64 dot_column, Int64 dot_row, UInt8 color)
    {
        if (dot_column < 0 || dot_column >= width * 2 || dot_row < 0 || dot_row >= height * 4)
            return;

        auto & cell = cells[(dot_row / 4) * width + dot_column / 2];
        if (cell.character != 0)
            return;
        cell.dots |= BRAILLE_DOTS[dot_row % 4][dot_column % 2];
        cell.color = color;
    }

    void dot(Float64 x, Float64 y, UInt8 color)
    {
        setDot(toIndex(x * 2, width * 2), toIndex(y * 4, height * 4), color);
    }

    void line(const ChartScene::Point & from, const ChartScene::Point & to, UInt8 color)
    {
        Int64 x = toIndex(from.x * 2, width * 2);
        Int64 y = toIndex(from.y * 4, height * 4);
        Int64 x_end = toIndex(to.x * 2, width * 2);
        Int64 y_end = toIndex(to.y * 4, height * 4);

        /// The algorithm of Bresenham.
        Int64 dx = std::abs(x_end - x);
        Int64 dy = -std::abs(y_end - y);
        Int64 step_x = x < x_end ? 1 : -1;
        Int64 step_y = y < y_end ? 1 : -1;
        Int64 error = dx + dy;
        while (true)
        {
            setDot(x, y, color);
            if (x == x_end && y == y_end)
                break;

            Int64 doubled_error = 2 * error;
            if (doubled_error >= dy)
            {
                error += dy;
                x += step_x;
            }
            if (doubled_error <= dx)
            {
                error += dx;
                y += step_y;
            }
        }
    }

    void bar(const ChartScene::Bar & bar, UInt8 color)
    {
        /// The band is a whole number of cells, at least one.
        auto band_begin = static_cast<Int64>(std::round(bar.band_begin));
        auto band_end = std::max(static_cast<Int64>(std::round(bar.band_end)), band_begin + 1);

        Float64 from = std::min(bar.base, bar.tip);
        Float64 to = std::max(bar.base, bar.tip);
        if (from == to)
            return;

        /// The bar grows towards the greater coordinate: to the right or down.
        bool forward = bar.tip > bar.base;

        auto first_full = static_cast<Int64>(std::ceil(from - EPSILON));
        auto end_full = static_cast<Int64>(std::floor(to + EPSILON));

        /// The cell at the tip that is filled partially, and the block element for it.
        Int64 partial = 0;
        char32_t partial_character = 0;
        if (forward)
        {
            partial = end_full;
            auto eighths = static_cast<int>(std::round((to - static_cast<Float64>(end_full)) * 8));
            if (bar.horizontal)
            {
                /// There are left blocks of every eighth.
                if (eighths > 0)
                    partial_character = LEFT_ONE_EIGHTH_BLOCK - (eighths - 1);
                else if (first_full >= end_full)
                    partial_character = LEFT_ONE_EIGHTH_BLOCK; /// The bar is not empty, so it should be visible.
            }
            else
            {
                /// A bar that grows down. There are only two upper blocks: a half and one eighth.
                if (eighths >= 6)
                    partial_character = FULL_BLOCK;
                else if (eighths >= 2)
                    partial_character = UPPER_HALF_BLOCK;
                else if (first_full >= end_full)
                    partial_character = UPPER_ONE_EIGHTH_BLOCK;
            }
        }
        else
        {
            partial = first_full - 1;
            auto eighths = static_cast<int>(std::round((static_cast<Float64>(first_full) - from) * 8));
            if (bar.horizontal)
            {
                /// A bar that grows to the left. There are only two right blocks: a half and one eighth.
                if (eighths >= 6)
                    partial_character = FULL_BLOCK;
                else if (eighths >= 2)
                    partial_character = RIGHT_HALF_BLOCK;
                else if (first_full >= end_full)
                    partial_character = RIGHT_ONE_EIGHTH_BLOCK;
            }
            else
            {
                /// There are lower blocks of every eighth.
                if (eighths > 0)
                    partial_character = LOWER_ONE_EIGHTH_BLOCK + (eighths - 1);
                else if (first_full >= end_full)
                    partial_character = LOWER_ONE_EIGHTH_BLOCK;
            }
        }

        for (Int64 band = band_begin; band < band_end; ++band)
        {
            for (Int64 along = first_full; along < end_full; ++along)
                putAlong(bar.horizontal, along, band, FULL_BLOCK, color);
            if (partial_character)
                putAlong(bar.horizontal, partial, band, partial_character, color);
        }
    }

    void axis(const ChartScene::Axis & axis)
    {
        auto begin = static_cast<Int64>(std::round(axis.begin));
        auto end = static_cast<Int64>(std::round(axis.end));
        Int64 position = toIndex(axis.position, axis.vertical ? width : height);

        for (Int64 along = begin; along < end; ++along)
            putAlong(!axis.vertical, along, position, axis.vertical ? U'│' : U'─');

        for (Float64 tick : axis.ticks)
        {
            auto along = static_cast<Int64>(std::floor(tick + EPSILON));
            if (along >= begin && along < end)
                putAlong(!axis.vertical, along, position, axis.vertical ? U'┤' : U'┬');
        }
    }

    /// The horizontal axis under a plot of Braille patterns: a dotted line with ticks, made of Braille patterns as well.
    /// So the axis is as wide as the plot, and its ticks are under the dots of the data, with any font: see `write`.
    /// A dot per cell rather than two makes the axis lighter than the lines of the data.
    void dottedAxis(const ChartScene::Axis & axis)
    {
        auto begin = static_cast<Int64>(std::round(axis.begin));
        auto end = static_cast<Int64>(std::round(axis.end));
        Int64 row = toIndex(axis.position, height);

        for (Int64 column = begin; column < end; ++column)
            setDot(column * 2, row * 4 + AXIS_DOT_ROW, 0);

        for (Float64 tick : axis.ticks)
        {
            /// The same column of dots as of a point of the data with this position.
            Int64 dot_column = toIndex(tick * 2, width * 2);
            if (dot_column >= begin * 2 && dot_column < end * 2)
                for (Int64 dot_row = AXIS_DOT_ROW; dot_row < 4; ++dot_row)
                    setDot(dot_column, row * 4 + dot_row, 0);
        }
    }

    /// The cells to the right of `left` and below `top`, inclusive, are the plot of Braille patterns
    /// with its horizontal axis and the labels under it. See `write`.
    void setBrailleArea(Int64 left, Int64 top)
    {
        braille_area_left = left;
        braille_area_top = top;
    }

    void text(const ChartScene::Text & text)
    {
        const auto * data = reinterpret_cast<const UInt8 *>(text.text.data());
        size_t size = text.text.size();
        auto text_width = static_cast<Float64>(UTF8::computeWidth(data, size));

        Float64 start = text.x;
        if (text.anchor == Anchor::Middle)
            start -= text_width / 2;
        else if (text.anchor == Anchor::End)
            start -= text_width;

        auto column = static_cast<Int64>(std::round(start));
        auto row = static_cast<Int64>(std::floor(text.y + EPSILON));
        if (row < 0 || row >= height)
            return;

        bool bold = text.role == TextRole::Title;
        Cell * previous = nullptr;

        for (size_t pos = 0; pos < size;)
        {
            size_t length = std::min(UTF8::seqLength(data[pos]), size - pos);
            auto code_point = UTF8::convertUTF8ToCodePoint(reinterpret_cast<const char *>(data + pos), length);
            auto character_width = static_cast<Int64>(UTF8::computeWidth(data + pos, length));
            std::string_view bytes(text.text.data() + pos, length);
            pos += length;

            if (!code_point)
                continue;

            if (character_width == 0)
            {
                /// A combining character belongs to the cell of the previous character.
                if (previous)
                {
                    if (!previous->combining)
                    {
                        combining_characters.emplace_back();
                        previous->combining = static_cast<UInt32>(combining_characters.size());
                    }
                    combining_characters[previous->combining - 1] += bytes;
                }
                continue;
            }

            if (column >= 0 && column + character_width <= width)
            {
                auto & cell = cells[row * width + column];
                cell = Cell{.character = *code_point, .bold = bold};
                previous = &cell;
                for (Int64 i = 1; i < character_width; ++i)
                    cells[row * width + column + i] = Cell{.continuation = true};
            }
            else
                previous = nullptr;

            column += character_width;
        }
    }

    void write(WriteBuffer & out, bool use_color) const
    {
        for (Int64 row = 0; row < height; ++row)
        {
            const Cell * line = &cells[row * width];

            Int64 line_width = width;
            while (line_width > 0 && line[line_width - 1].empty())
                --line_width;

            UInt8 current_color = 0;
            bool current_bold = false;
            for (Int64 column = 0; column < line_width; ++column)
            {
                const auto & cell = line[column];
                if (cell.continuation)
                    continue;

                if (use_color && (cell.color != current_color || cell.bold != current_bold))
                {
                    if (current_color || current_bold)
                        writeCString("\033[0m", out);
                    if (cell.bold)
                        writeCString("\033[1m", out);
                    if (cell.color)
                    {
                        writeCString("\033[38;5;", out);
                        writeIntText(static_cast<UInt32>(SERIES_COLORS[(cell.color - 1) % std::size(SERIES_COLORS)]), out);
                        writeChar('m', out);
                    }
                    current_color = cell.color;
                    current_bold = cell.bold;
                }

                if (cell.character)
                {
                    writeCodePoint(cell.character, out);
                    if (cell.combining)
                        writeString(combining_characters[cell.combining - 1], out);
                }
                else if (cell.dots)
                    writeCodePoint(static_cast<char32_t>(static_cast<UInt32>(BRAILLE_PATTERN_BLANK) + static_cast<UInt32>(cell.dots)), out);
                else if (column >= braille_area_left && row >= braille_area_top)
                {
                    /// An empty cell of a plot of Braille patterns, and of the lines under it, is a blank Braille pattern
                    /// rather than a space. Where the text is shown with a font that has no Braille patterns
                    /// (a web page, a chat), they are taken from another font, and their width differs from the width
                    /// of a space. If the gaps were spaces, the lines with more patterns would be shifted against
                    /// the lines with fewer of them: the chart would be distorted, and it would not match its axis.
                    /// So every cell of this area has the width of a Braille pattern, except the characters of the labels.
                    writeCodePoint(BRAILLE_PATTERN_BLANK, out);
                }
                else
                    writeChar(' ', out);
            }

            if (current_color || current_bold)
                writeCString("\033[0m", out);
            writeChar('\n', out);
        }
    }

private:
    Int64 width;
    Int64 height;
    VectorWithMemoryTracking<Cell> cells;
    VectorWithMemoryTracking<String> combining_characters;

    /// No such area by default.
    Int64 braille_area_left = std::numeric_limits<Int64>::max();
    Int64 braille_area_top = std::numeric_limits<Int64>::max();

    /// Puts a character at the position `along` the direction (horizontal or vertical) and `across` it.
    void putAlong(bool horizontal, Int64 along, Int64 across, char32_t character, UInt8 color = 0)
    {
        if (horizontal)
            put(along, across, character, color);
        else
            put(across, along, character, color);
    }

    static void writeCodePoint(char32_t code_point, WriteBuffer & out)
    {
        char bytes[4];
        size_t length = UTF8::convertCodePointToUTF8(static_cast<int>(code_point), bytes, sizeof(bytes));
        out.write(bytes, length);
    }
};

UInt8 colorOfSeries(size_t series)
{
    return static_cast<UInt8>(series % std::size(SERIES_COLORS) + 1);
}

}


void renderChartUnicode(const ChartScene & scene, bool color, WriteBuffer & out)
{
    Canvas canvas(
        std::max(static_cast<Int64>(std::ceil(scene.width - EPSILON)), Int64(1)),
        std::max(static_cast<Int64>(std::ceil(scene.height - EPSILON)), Int64(1)));

    /// Lines and points are drawn with Braille patterns, and bars are drawn with block elements.
    bool braille_plot = !scene.polylines.empty() || scene.num_visible_dots != 0;
    if (braille_plot)
        canvas.setBrailleArea(
            static_cast<Int64>(std::floor(scene.plot_left + EPSILON)), static_cast<Int64>(std::floor(scene.plot_top + EPSILON)));

    const ChartScene::Axis * vertical_axis = nullptr;
    const ChartScene::Axis * horizontal_axis = nullptr;
    for (const auto & axis : scene.axes)
    {
        if (braille_plot && !axis.vertical)
            canvas.dottedAxis(axis);
        else
            canvas.axis(axis);
        (axis.vertical ? vertical_axis : horizontal_axis) = &axis;
    }

    /// The corner where the axes meet.
    if (vertical_axis && horizontal_axis)
        canvas.put(
            static_cast<Int64>(std::floor(vertical_axis->position + EPSILON)),
            static_cast<Int64>(std::floor(horizontal_axis->position + EPSILON)),
            U'└');

    for (const auto & bar : scene.bars)
        canvas.bar(bar, colorOfSeries(bar.series));

    for (const auto & polyline : scene.polylines)
        for (size_t i = 1; i < polyline.points.size(); ++i)
            canvas.line(polyline.points[i - 1], polyline.points[i], colorOfSeries(polyline.series));

    for (const auto & dot : scene.dots)
        if (dot.visible)
            canvas.dot(dot.x, dot.y, colorOfSeries(dot.series));

    for (const auto & key : scene.keys)
        canvas.put(
            static_cast<Int64>(std::round(key.x)), static_cast<Int64>(std::floor(key.y + EPSILON)),
            U'■', colorOfSeries(key.series));

    for (const auto & text : scene.texts)
        canvas.text(text);

    canvas.write(out, color);
}

ChartMetrics getChartMetricsUnicode(size_t width, size_t height, bool auto_height)
{
    ChartMetrics metrics;
    metrics.width = static_cast<Float64>(width);
    metrics.height = static_cast<Float64>(height);
    metrics.auto_height = auto_height;
    metrics.char_width = 1;
    metrics.line_height = 1;
    metrics.title_height = 1;
    metrics.padding = 0;
    metrics.label_gap = 1;
    metrics.axis_thickness = 1;
    metrics.tick_length = 0;
    metrics.min_tick_spacing = 3;
    metrics.axis_label_gap = 0;
    metrics.caption_gap = 0;
    metrics.legend_key_width = 2;
    metrics.legend_item_gap = 2;
    metrics.max_bar_thickness = 8;
    metrics.bar_gap = 0;
    metrics.bar_thickness = 1;
    metrics.cells = true;
    metrics.tooltips = false;
    return metrics;
}

}
