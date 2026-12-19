#include <Formats/ChartUnicode.h>

#include <Formats/ChartColor.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Common/UTF8Helpers.h>

#include <algorithm>
#include <cmath>
#include <cstdlib>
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

/// The same colors as they are defined in that palette. The tiles of a heatmap are of the colors between them
/// and the color of the surface, and there are too few of such colors in the palette, so they are 24-bit.
constexpr ChartColor SERIES_COLORS_RGB[] = {
    {0x00, 0x87, 0xff}, {0xd7, 0x5f, 0x00}, {0x00, 0xaf, 0x87}, {0xd7, 0x87, 0x00},
    {0xd7, 0x5f, 0x87}, {0x00, 0xaf, 0x00}, {0x87, 0x87, 0xff}, {0xff, 0x5f, 0x5f}};

/// The color of an empty tile of a heatmap. The background of a terminal is not known,
/// so a heatmap brings its own surface: the colors of its tiles are chosen for it.
constexpr ChartColor HEATMAP_SURFACE = {0x10, 0x12, 0x16};

/// The number of cells in the key of the colors of a heatmap.
constexpr size_t COLOR_RAMP_WIDTH = 10;

/// Without colors, the tiles of a heatmap are filled with the characters of different density.
constexpr char32_t UNICODE_SHADES[] = {U'░', U'▒', U'▓', U'█'};
constexpr char32_t ASCII_SHADES[] = {U'.', U':', U'-', U'=', U'+', U'*', U'#', U'%', U'@'};

constexpr char32_t FULL_BLOCK = U'█';
constexpr char32_t LOWER_ONE_EIGHTH_BLOCK = U'▁'; /// Followed by the taller ones, up to seven eighths.
constexpr char32_t LEFT_ONE_EIGHTH_BLOCK = U'▏';  /// Preceded by the wider ones, up to seven eighths.
constexpr char32_t UPPER_HALF_BLOCK = U'▀';
constexpr char32_t UPPER_ONE_EIGHTH_BLOCK = U'▔';
constexpr char32_t RIGHT_HALF_BLOCK = U'▐';
constexpr char32_t RIGHT_ONE_EIGHTH_BLOCK = U'▕';
constexpr char32_t BRAILLE_PATTERN_BLANK = U'⠀';

/// The box-drawing characters of a line, by the directions in which it goes from the center of the cell.
/// A cell where the line only goes to one side, at its ends, has a whole horizontal line.
constexpr UInt8 LINE_LEFT = 1;
constexpr UInt8 LINE_RIGHT = 2;
constexpr UInt8 LINE_UP = 4;
constexpr UInt8 LINE_DOWN = 8;
constexpr char32_t LINE_CHARACTERS[16] = {
    U'─', U'─', U'─', U'─',
    U'╵', U'╯', U'╰', U'┴',
    U'╷', U'╮', U'╭', U'┬',
    U'│', U'┤', U'├', U'┼'};

/// The dots of a Braille pattern, by the row and the column of the dot.
constexpr UInt8 BRAILLE_DOTS[4][2] = {{0x01, 0x08}, {0x02, 0x10}, {0x04, 0x20}, {0x40, 0x80}};
constexpr UInt8 BRAILLE_UPPER_DOTS = 0x01 | 0x08 | 0x02 | 0x10;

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
    bool has_background = false;
    ChartColor background = {};

    [[nodiscard]] bool empty() const { return character == 0 && dots == 0 && !has_background; }
};

/// In place of a Braille pattern, if there are only the characters of ASCII:
/// the dots in the upper half of the cell, in the lower half of it, or in both.
char toASCII(UInt8 dots)
{
    bool upper = dots & BRAILLE_UPPER_DOTS;
    bool lower = dots & ~BRAILLE_UPPER_DOTS;
    if (upper && lower)
        return ':';
    return upper ? '\'' : '.';
}

class Canvas
{
public:
    Canvas(Int64 width_, Int64 height_, bool use_color_, bool ascii_)
        : width(width_)
        , height(height_)
        , use_color(use_color_)
        , ascii(ascii_)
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

    /// A line of box-drawing characters: a cell for every column, with the corners where the line goes up or down,
    /// as it is drawn by hand. Its points are ordered by X. The line stays inside the plot: [left, right) and [top, bottom).
    ///
    /// The line enters a column at its left edge and leaves it at its right edge, at the heights of the line there,
    /// and in between it goes through the points that are inside the column. The column has a vertical segment
    /// from the highest of these heights to the lowest one, the entry is connected to it from the left
    /// and the exit to the right. So a spike between two columns is not lost, and the adjacent columns are connected,
    /// because the exit of one column is the entry of the next one.
    void polyline(const ChartScene::Polyline & polyline, UInt8 color, Int64 left, Int64 top, Int64 right, Int64 bottom)
    {
        const auto & points = polyline.points;
        if (points.empty() || left >= right || top >= bottom)
            return;

        auto column_of = [&](Float64 x) { return std::clamp(static_cast<Int64>(std::floor(x)), left, right - 1); };
        auto row_of = [&](Float64 y) { return std::clamp(static_cast<Int64>(std::floor(y)), top, bottom - 1); };
        auto less_x = [](const ChartScene::Point & point, Float64 x) { return point.x < x; };

        /// The height of the line at the position, which is between the first and the last point.
        auto y_at = [&](Float64 x)
        {
            auto it = std::lower_bound(points.begin(), points.end(), x, less_x);
            if (it == points.end())
                return points.back().y;
            if (it == points.begin() || it->x == x)
                return it->y;
            auto previous = std::prev(it);
            return previous->y + (it->y - previous->y) * (x - previous->x) / (it->x - previous->x);
        };

        Int64 first_column = column_of(points.front().x);
        Int64 last_column = column_of(points.back().x);
        for (Int64 column = first_column; column <= last_column; ++column)
        {
            Float64 begin = column == first_column ? points.front().x : static_cast<Float64>(column);
            Float64 end = column == last_column ? points.back().x : static_cast<Float64>(column + 1);

            Int64 entry = row_of(y_at(begin));
            Int64 exit = row_of(y_at(end));
            Int64 highest = std::min(entry, exit);
            Int64 lowest = std::max(entry, exit);
            for (auto it = std::lower_bound(points.begin(), points.end(), begin, less_x); it != points.end() && it->x <= end; ++it)
            {
                highest = std::min(highest, row_of(it->y));
                lowest = std::max(lowest, row_of(it->y));
            }

            for (Int64 row = highest; row <= lowest; ++row)
            {
                UInt8 connections = 0;
                if (row == entry && column != first_column)
                    connections |= LINE_LEFT;
                if (row == exit && column != last_column)
                    connections |= LINE_RIGHT;
                if (row != highest)
                    connections |= LINE_UP;
                if (row != lowest)
                    connections |= LINE_DOWN;
                put(column, row, LINE_CHARACTERS[connections], color);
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

        if (ascii)
        {
            /// There are no characters for a part of a cell, so the bar is a whole number of cells, at least one.
            auto first = static_cast<Int64>(std::round(from));
            auto end = static_cast<Int64>(std::round(to));
            if (forward)
                end = std::max(end, first + 1);
            else
                first = std::min(first, end - 1);

            for (Int64 band = band_begin; band < band_end; ++band)
                for (Int64 along = first; along < end; ++along)
                    putAlong(bar.horizontal, along, band, U'#', color);
            return;
        }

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

        char32_t line_character = axis.vertical ? U'│' : U'─';
        char32_t tick_character = axis.vertical ? U'┤' : U'┬';
        if (ascii)
        {
            line_character = axis.vertical ? U'|' : U'-';
            tick_character = U'+';
        }

        for (Int64 along = begin; along < end; ++along)
            putAlong(!axis.vertical, along, position, line_character);

        for (Float64 tick : axis.ticks)
        {
            auto along = static_cast<Int64>(std::floor(tick + EPSILON));
            if (along >= begin && along < end)
                putAlong(!axis.vertical, along, position, tick_character);
        }
    }

    /// The corner where the axes meet.
    void corner(Float64 x, Float64 y)
    {
        put(static_cast<Int64>(std::floor(x + EPSILON)), static_cast<Int64>(std::floor(y + EPSILON)), ascii ? U'+' : U'└');
    }

    /// The key of a legend item.
    void key(const ChartScene::Key & key, UInt8 color)
    {
        put(static_cast<Int64>(std::round(key.x)), static_cast<Int64>(std::floor(key.y + EPSILON)), ascii ? U'#' : U'■', color);
    }

    /// A tile is a whole number of cells, at least one.
    void tiles(const ChartScene::Tiles & tiles)
    {
        for (size_t row = 0; row < tiles.rows; ++row)
        {
            Float64 y = tiles.top + tiles.row_pitch * static_cast<Float64>(row);
            auto top = static_cast<Int64>(std::round(y));
            auto bottom = std::max(static_cast<Int64>(std::round(y + tiles.tile_height)), top + 1);

            for (size_t column = 0; column < tiles.columns; ++column)
            {
                auto left = static_cast<Int64>(std::round(tiles.left + tiles.tile_width * static_cast<Float64>(column)));
                auto right = std::max(static_cast<Int64>(std::round(tiles.left + tiles.tile_width * static_cast<Float64>(column + 1))), left + 1);

                auto tile = mixChartTileColor(
                    tiles.sharesOfTile(row, column), tiles.num_series, SERIES_COLORS_RGB, std::size(SERIES_COLORS_RGB));
                shade(left, top, right, bottom, tile.share, tile.color);
            }
        }
    }

    void ramp(const ChartScene::Ramp & ramp)
    {
        auto left = static_cast<Int64>(std::round(ramp.x));
        auto row = static_cast<Int64>(std::floor(ramp.y + EPSILON));
        auto size = std::max(static_cast<Int64>(std::round(ramp.width)), Int64(1));

        for (Int64 i = 0; i < size; ++i)
            shade(
                left + i, row, left + i + 1, row + 1,
                static_cast<Float64>(i + 1) / static_cast<Float64>(size), SERIES_COLORS_RGB[ramp.series % std::size(SERIES_COLORS_RGB)]);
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

    void write(WriteBuffer & out) const
    {
        for (Int64 row = 0; row < height; ++row)
        {
            const Cell * line = &cells[row * width];

            Int64 line_width = width;
            while (line_width > 0 && line[line_width - 1].empty())
                --line_width;

            UInt8 current_color = 0;
            bool current_bold = false;
            bool current_has_background = false;
            ChartColor current_background;
            Int64 next_filled = 0; /// The first cell that is not empty, starting from the current one.
            for (Int64 column = 0; column < line_width; ++column)
            {
                const auto & cell = line[column];
                if (cell.continuation)
                    continue;

                /// The last cell of the line is not empty, so the search ends inside the line.
                next_filled = std::max(next_filled, column);
                while (line[next_filled].empty())
                    ++next_filled;

                if (use_color)
                {
                    bool same_background = cell.has_background == current_has_background
                        && (!cell.has_background || cell.background == current_background);

                    if (cell.color != current_color || cell.bold != current_bold || (current_has_background && !cell.has_background))
                    {
                        if (current_color || current_bold || current_has_background)
                            writeCString("\033[0m", out);
                        if (cell.bold)
                            writeCString("\033[1m", out);
                        if (cell.color)
                        {
                            writeCString("\033[38;5;", out);
                            writeIntText(static_cast<UInt32>(SERIES_COLORS[(cell.color - 1) % std::size(SERIES_COLORS)]), out);
                            writeChar('m', out);
                        }
                        if (cell.has_background)
                            writeBackground(cell.background, out);
                    }
                    else if (!same_background)
                    {
                        /// The adjacent tiles of a heatmap differ only in this.
                        writeBackground(cell.background, out);
                    }

                    current_color = cell.color;
                    current_bold = cell.bold;
                    current_has_background = cell.has_background;
                    current_background = cell.background;
                }

                if (cell.character)
                {
                    writeCodePoint(cell.character, out);
                    if (cell.combining)
                        writeString(combining_characters[cell.combining - 1], out);
                }
                else if (cell.dots)
                {
                    if (ascii)
                        writeChar(toASCII(cell.dots), out);
                    else
                        writeCodePoint(static_cast<char32_t>(static_cast<UInt32>(BRAILLE_PATTERN_BLANK) + static_cast<UInt32>(cell.dots)), out);
                }
                else if (!ascii && !cell.has_background && line[next_filled].dots)
                {
                    /// An empty cell before a Braille pattern is a blank Braille pattern rather than a space.
                    /// Where the text is shown with a font that has no Braille patterns (a web page, a chat),
                    /// they are taken from another font, and their width differs from the width of a space.
                    /// If the gaps were spaces, the lines with more patterns would be shifted against
                    /// the lines with fewer of them, and the chart would be distorted.
                    writeCodePoint(BRAILLE_PATTERN_BLANK, out);
                }
                else
                    writeChar(' ', out);
            }

            if (current_color || current_bold || current_has_background)
                writeCString("\033[0m", out);
            writeChar('\n', out);
        }
    }

private:
    Int64 width;
    Int64 height;
    bool use_color;
    bool ascii;
    VectorWithMemoryTracking<Cell> cells;
    VectorWithMemoryTracking<String> combining_characters;

    /// Puts a character at the position `along` the direction (horizontal or vertical) and `across` it.
    void putAlong(bool horizontal, Int64 along, Int64 across, char32_t character, UInt8 color = 0)
    {
        if (horizontal)
            put(along, across, character, color);
        else
            put(across, along, character, color);
    }

    /// Fills the cells with what shows the share, from 0 to 1, of the largest value of a heatmap:
    /// with the color between the surface and the `color` or, if there are no colors, with a character.
    void shade(Int64 left, Int64 top, Int64 right, Int64 bottom, Float64 share, ChartColor color)
    {
        Cell cell;
        if (use_color)
        {
            cell.has_background = true;
            cell.background = blendChartColors(HEATMAP_SURFACE, color, getChartTileStrength(share));
        }
        else if (share > 0)
        {
            size_t num_shades = ascii ? std::size(ASCII_SHADES) : std::size(UNICODE_SHADES);
            auto shade_index = static_cast<size_t>(
                std::clamp(std::ceil(share * static_cast<Float64>(num_shades) - EPSILON), 1.0, static_cast<Float64>(num_shades)) - 1);
            cell.character = ascii ? ASCII_SHADES[shade_index] : UNICODE_SHADES[shade_index];
        }
        else
            return;

        for (Int64 row = std::max(top, Int64(0)); row < std::min(bottom, height); ++row)
            for (Int64 column = std::max(left, Int64(0)); column < std::min(right, width); ++column)
                cells[row * width + column] = cell;
    }

    static void writeBackground(ChartColor color, WriteBuffer & out)
    {
        writeCString("\033[48;2;", out);
        writeIntText(static_cast<UInt32>(color.red), out);
        writeChar(';', out);
        writeIntText(static_cast<UInt32>(color.green), out);
        writeChar(';', out);
        writeIntText(static_cast<UInt32>(color.blue), out);
        writeChar('m', out);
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


void renderChartUnicode(const ChartScene & scene, bool color, bool ascii, WriteBuffer & out)
{
    Canvas canvas(
        std::max(static_cast<Int64>(std::ceil(scene.width - EPSILON)), Int64(1)),
        std::max(static_cast<Int64>(std::ceil(scene.height - EPSILON)), Int64(1)),
        color, ascii);

    const ChartScene::Axis * vertical_axis = nullptr;
    const ChartScene::Axis * horizontal_axis = nullptr;
    for (const auto & axis : scene.axes)
    {
        canvas.axis(axis);
        (axis.vertical ? vertical_axis : horizontal_axis) = &axis;
    }

    if (vertical_axis && horizontal_axis)
        canvas.corner(vertical_axis->position, horizontal_axis->position);

    for (const auto & tiles : scene.tiles)
        canvas.tiles(tiles);

    for (const auto & bar : scene.bars)
        canvas.bar(bar, colorOfSeries(bar.series));

    /// The lines are of box-drawing characters. There are no such characters in ASCII,
    /// and the lines are of the dots in the upper and the lower halves of the cells, as the points are.
    for (const auto & polyline : scene.polylines)
    {
        if (ascii)
        {
            for (size_t i = 1; i < polyline.points.size(); ++i)
                canvas.line(polyline.points[i - 1], polyline.points[i], colorOfSeries(polyline.series));
        }
        else
        {
            canvas.polyline(
                polyline, colorOfSeries(polyline.series),
                static_cast<Int64>(std::floor(scene.plot_left + EPSILON)), static_cast<Int64>(std::floor(scene.plot_top + EPSILON)),
                static_cast<Int64>(std::ceil(scene.plot_right - EPSILON)), static_cast<Int64>(std::ceil(scene.plot_bottom - EPSILON)));
        }
    }

    for (const auto & dot : scene.dots)
        if (dot.visible)
            canvas.dot(dot.x, dot.y, colorOfSeries(dot.series));

    for (const auto & ramp : scene.ramps)
        canvas.ramp(ramp);

    for (const auto & key : scene.keys)
        canvas.key(key, colorOfSeries(key.series));

    for (const auto & text : scene.texts)
        canvas.text(text);

    canvas.write(out);
}

ChartMetrics getChartMetricsUnicode(size_t width, size_t height, bool auto_height, bool color, bool ascii)
{
    ChartMetrics metrics;
    metrics.width = static_cast<Float64>(width);
    metrics.height = static_cast<Float64>(height);
    metrics.auto_height = auto_height;
    metrics.char_width = 1;
    metrics.line_height = 1;
    metrics.title_char_width = 1;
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
    metrics.ascii = ascii;
    metrics.tile_size = 1;
    metrics.stripe_thickness = 1;
    metrics.single_stripe_thickness = 2;
    metrics.stripe_gap = 0;
    /// A cell of the key for every shade.
    if (color)
        metrics.ramp_width = static_cast<Float64>(COLOR_RAMP_WIDTH);
    else
        metrics.ramp_width = static_cast<Float64>(ascii ? std::size(ASCII_SHADES) : std::size(UNICODE_SHADES));
    return metrics;
}

}
