#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <limits>
#include <optional>


namespace DB
{

/** The properties of the device a chart is drawn on.
  *
  * The layout of a chart is the same for every representation; only these numbers differ.
  * All of them are in the units of the device: pixels for `SVG`, character cells for the Unicode text.
  */
struct ChartMetrics
{
    Float64 width = 0;
    Float64 height = 0;
    /// The height was not requested explicitly, so a chart whose marks need a certain height
    /// (one line per horizontal bar) may take as much as it needs.
    bool auto_height = false;

    /// The advance of a character (approximate, if the font is not known) and the height of a line of text.
    Float64 char_width = 1;
    Float64 line_height = 1;
    /// The same for the title, which can have a larger font.
    Float64 title_char_width = 1;
    Float64 title_height = 1;

    /// Empty space around the chart.
    Float64 padding = 0;
    /// The distance between a mark or an axis and its label.
    Float64 label_gap = 1;
    /// The space that an axis line takes: a whole cell of the text, nothing in a vector image.
    Float64 axis_thickness = 0;
    /// The length of the tick marks of the horizontal axis.
    Float64 tick_length = 0;
    /// The smallest distance between the ticks of the vertical axis.
    Float64 min_tick_spacing = 1;
    /// The space between the horizontal axis and the labels of its ticks.
    Float64 axis_label_gap = 0;
    /// The space between the caption (the title and the legend) and the plot.
    Float64 caption_gap = 0;

    /// The width of the key of a legend item and the distance between the items.
    Float64 legend_key_width = 1;
    Float64 legend_item_gap = 2;

    Float64 max_bar_thickness = 1; /// A few bars do not become wide to fill the plot.
    Float64 bar_gap = 0;           /// Between the adjacent bars of a group.

    /// The thickness of a horizontal bar, when the height of the chart is chosen by the number of the bars.
    Float64 bar_thickness = 1;

    /// The device is a grid of character cells: the positions of the bars and of the ticks of the vertical axis
    /// are aligned to whole cells.
    bool cells = false;
    /// The device can show a text when a mark is pointed at.
    bool tooltips = false;
    /// The texts that the layout adds by itself are of ASCII characters only.
    bool ascii = false;

    /// The size of a tile of a heatmap, unless the number of the tiles is requested or follows from the data.
    Float64 tile_size = 1;
    /// The requested number of tiles of a heatmap along the horizontal axis, or zero.
    size_t grid_size = 0;
    /// The height of a row of a heatmap whose rows are categories, when the height of the chart is chosen
    /// by the number of the rows; the same for a heatmap that is a single stripe; and the distance between the rows.
    Float64 stripe_thickness = 1;
    Float64 single_stripe_thickness = 1;
    Float64 stripe_gap = 0;
    /// The width of the key of a heatmap of a single series: of its colors from the smallest value to the largest one.
    Float64 ramp_width = 1;
};


/** A chart, laid out for a particular device: a list of primitive marks with coordinates.
  *
  * This is the only thing that a representation (`SVG`, Unicode text) has to know how to draw,
  * so a new kind of chart does not require changes in the representations, and vice versa.
  *
  * The origin is the top left corner, Y grows downwards.
  * All the texts are valid UTF-8 without control characters, except that a tooltip can have several lines.
  */
struct ChartScene
{
    enum class Anchor : uint8_t
    {
        Start,
        Middle,
        End,
    };

    enum class TextRole : uint8_t
    {
        Title,
        Label, /// The labels of the axes and the legend: secondary.
        Value, /// A value written next to its mark.
    };

    struct Text
    {
        Float64 x = 0; /// The position of the anchor.
        Float64 y = 0; /// The top of the line of text.
        String text;
        Anchor anchor = Anchor::Start;
        TextRole role = TextRole::Label;
        /// The series of the name of a legend item or of a value written next to its mark.
        std::optional<size_t> series;
    };

    /// An axis line with ticks. A vertical axis is drawn at the left of the plot, a horizontal one at its bottom.
    struct Axis
    {
        bool vertical = false;
        Float64 position = 0; /// X of a vertical axis, Y of a horizontal one.
        Float64 begin = 0;
        Float64 end = 0;
        VectorWithMemoryTracking<Float64> ticks; /// Positions along the axis.
        /// The ticks of a vertical axis continue across the plot as the lines of a grid, where the device can draw them.
        /// It is not so if the plot is covered with marks, as in a heatmap.
        bool grid = true;
    };

    /// The key of a legend item: a mark of the color of the series.
    struct Key
    {
        Float64 x = 0;
        Float64 y = 0; /// The top of the line of text.
        size_t series = 0;
    };

    struct Point
    {
        Float64 x = 0;
        Float64 y = 0;
    };

    struct Polyline
    {
        size_t series = 0;
        VectorWithMemoryTracking<Point> points;
    };

    /// The area between a line and a horizontal baseline. The bands of a horizon chart
    /// are drawn on top of each other, from the lightest to the most intense.
    struct Band
    {
        std::optional<size_t> series; /// Empty for a sample in the key.
        bool negative = false;
        size_t level = 0;
        Float64 base = 0;
        VectorWithMemoryTracking<Point> points;
    };

    /// A bar from the base line to the tip. A horizontal bar occupies [band_begin, band_end) along Y
    /// and [base, tip] along X; a vertical one - the other way around. The tip can be on either side of the base.
    struct Bar
    {
        size_t series = 0;
        bool horizontal = false;
        Float64 band_begin = 0;
        Float64 band_end = 0;
        Float64 base = 0;
        Float64 tip = 0;
        String tooltip;
    };

    struct Dot
    {
        size_t series = 0;
        Float64 x = 0;
        Float64 y = 0;
        /// An invisible dot only shows its tooltip, where the representation has such a thing.
        bool visible = true;
        String tooltip;
    };

    /// The tiles of a heatmap: a grid of rectangles of the same size.
    /// The color of a tile is the mix of the colors of the series in proportion to their shares in it,
    /// and the larger the shares are, the stronger the color is. A tile without the shares is empty.
    struct Tiles
    {
        Float64 left = 0;
        Float64 top = 0;
        Float64 tile_width = 0;
        Float64 tile_height = 0;
        /// The distance between the tops of the adjacent rows: more than the height of a tile if the rows are apart.
        Float64 row_pitch = 0;
        size_t columns = 0;
        size_t rows = 0;
        size_t num_series = 0;
        /// For every tile (row by row from the top, from the left to the right) and for every series:
        /// the sum of the series in the tile as a share of the largest of its sums, from 0 to 1.
        VectorWithMemoryTracking<Float32> shares;
        /// For every tile, or nothing.
        VectorWithMemoryTracking<String> tooltips;

        [[nodiscard]] const Float32 * sharesOfTile(size_t row, size_t column) const
        {
            return shares.data() + (row * columns + column) * num_series;
        }
    };

    /// The key of the tiles of a single series: its colors from the smallest share to the largest one.
    struct Ramp
    {
        Float64 x = 0;
        Float64 y = 0; /// The top of the line of text.
        Float64 width = 0;
        size_t series = 0;
    };

    Float64 width = 0;
    Float64 height = 0;

    /// The area of the marks.
    Float64 plot_left = 0;
    Float64 plot_top = 0;
    Float64 plot_right = 0;
    Float64 plot_bottom = 0;

    String title; /// Also present in `texts`; kept separately as the description of the whole image.
    size_t num_series = 0;
    size_t num_visible_dots = 0;
    /// The average distance along X between the adjacent points of the densest line, in the units of the device,
    /// before the points that make no difference are left out. The gaps, across which a line is not drawn, do not count.
    /// Infinite if there are no lines.
    Float64 line_point_spacing = std::numeric_limits<Float64>::infinity();

    VectorWithMemoryTracking<Axis> axes;
    VectorWithMemoryTracking<Bar> bars;
    VectorWithMemoryTracking<Polyline> polylines;
    VectorWithMemoryTracking<Band> bands;
    VectorWithMemoryTracking<Dot> dots;
    VectorWithMemoryTracking<Tiles> tiles;
    VectorWithMemoryTracking<Ramp> ramps;
    VectorWithMemoryTracking<Key> keys;
    VectorWithMemoryTracking<Text> texts;
};

}
