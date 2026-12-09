#include <Formats/ChartLayout.h>

#include <Formats/ChartAxis.h>
#include <Formats/ChartData.h>
#include <Common/UTF8Helpers.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <fmt/format.h>

#include <algorithm>
#include <cmath>
#include <limits>


namespace DB
{

namespace
{

using Anchor = ChartScene::Anchor;
using TextRole = ChartScene::TextRole;
using ChartType = FormatSettings::ChartType;

/// Longer names of categories and series are cut, in characters.
constexpr size_t MAX_LABEL_WIDTH = 40;
/// The same for the names of categories under the horizontal axis.
constexpr size_t MAX_TICK_LABEL_WIDTH = 16;
/// With more points than that, a chart has no tooltips: they would only make it larger.
constexpr size_t MAX_TOOLTIPS = 2000;
/// With more points than that, the points of a scatter plot that fall into the same place of a vector image are drawn once.
constexpr size_t MAX_POINTS_WITHOUT_DEDUPLICATION = 5000;
/// The share of the space between the adjacent values of X that the bars of one value take.
constexpr Float64 BAR_GROUP_SHARE = 0.8;

constexpr Float64 SECONDS_PER_DAY = 86400;

/// A whole number of cells is not exact after the calculations, so it is compared with this tolerance.
constexpr Float64 EPSILON = 1e-6;
/// The ticks are considered to be at the same distance from each other if every one of them is
/// that close to its place among the evenly spaced ones, as a share of the distance.
constexpr Float64 MAX_DEVIATION_OF_UNIFORM_TICKS = 0.01;

size_t widthInCharacters(const String & text)
{
    return UTF8::computeWidth(reinterpret_cast<const UInt8 *>(text.data()), text.size());
}

/// Cuts a text to the width of `max_width` characters, with an ellipsis in place of the cut part.
String truncateText(const String & text, size_t max_width)
{
    if (widthInCharacters(text) <= max_width)
        return text;
    if (max_width == 0)
        return {};

    size_t bytes = UTF8::computeBytesBeforeWidth(reinterpret_cast<const UInt8 *>(text.data()), text.size(), 0, max_width - 1);
    return text.substr(0, bytes) + "…";
}

/// The place of a value in a range as a share from 0 to 1.
/// The values of a chart are inside the ranges of its axes. But a range that is tiny relative to its values
/// is lost in the precision of floating point numbers, and then the share calculated from it can be anything.
Float64 shareOfRange(Float64 value, Float64 min, Float64 max)
{
    Float64 share = (value - min) / (max - min);
    /// Also for NaN.
    if (!(share > 0))
        return 0;
    return std::min(share, 1.0);
}

/// The distance between the adjacent ticks if they are at the same distance from each other, and zero otherwise.
/// The ticks at the boundaries of years are: a leap day is a quarter of a percent of a year, and it is not visible.
/// The ticks at the boundaries of months are not: February is shorter than January by a tenth.
Float64 uniformStep(const VectorWithMemoryTracking<ChartTick> & ticks)
{
    if (ticks.size() < 2)
        return 0;

    Float64 first = ticks.front().value;
    Float64 step = (ticks.back().value - first) / static_cast<Float64>(ticks.size() - 1);
    if (!(step > 0))
        return 0;

    for (size_t i = 1; i + 1 < ticks.size(); ++i)
        if (std::abs(ticks[i].value - first - step * static_cast<Float64>(i)) > step * MAX_DEVIATION_OF_UNIFORM_TICKS)
            return 0;
    return step;
}

/// Leaves at most four points for every unit of the width: the first, the lowest, the highest and the last one.
/// The line through them looks the same. The points are ordered by X.
void decimate(VectorWithMemoryTracking<ChartScene::Point> & points, Float64 width)
{
    if (static_cast<Float64>(points.size()) <= 4 * std::max(width, 1.0))
        return;

    VectorWithMemoryTracking<ChartScene::Point> res;
    size_t i = 0;
    while (i < points.size())
    {
        Float64 column = std::floor(points[i].x);
        size_t first = i;
        size_t lowest = i;
        size_t highest = i;
        for (; i < points.size() && std::floor(points[i].x) == column; ++i)
        {
            if (points[i].y < points[lowest].y)
                lowest = i;
            if (points[i].y > points[highest].y)
                highest = i;
        }
        size_t last = i - 1;

        size_t previous = points.size();
        for (size_t index : {first, std::min(lowest, highest), std::max(lowest, highest), last})
        {
            if (index != previous)
                res.push_back(points[index]);
            previous = index;
        }
    }
    points = std::move(res);
}

class Layout
{
public:
    Layout(const ChartData & data_, const ChartMetrics & metrics_)
        : data(data_)
        , m(metrics_)
    {
        scene.width = m.width;
        scene.num_series = data.series.size();
    }

    ChartScene run()
    {
        size_t num_points = 0;
        for (const auto & series : data.series)
            num_points += series.x.size();
        with_tooltips = m.tooltips && num_points <= MAX_TOOLTIPS;

        Float64 top = layoutCaption();

        if (num_points == 0)
            layoutEmpty(top);
        else if (data.type == ChartType::Bar && data.x_kind == ChartAxisKind::Category)
            layoutHorizontalBars(top);
        else
            layoutCartesian(top, num_points);

        for (const auto & dot : scene.dots)
            scene.num_visible_dots += dot.visible;

        return std::move(scene);
    }

private:
    const ChartData & data;
    const ChartMetrics & m;
    ChartScene scene;
    bool with_tooltips = false;

    [[nodiscard]] Float64 textWidth(const String & text) const
    {
        return static_cast<Float64>(widthInCharacters(text)) * m.char_width;
    }

    void addText(Float64 x, Float64 y, String text, Anchor anchor, TextRole role)
    {
        if (text.empty())
            return;
        scene.texts.push_back({.x = x, .y = y, .text = std::move(text), .anchor = anchor, .role = role});
    }

    [[nodiscard]] String formatX(Float64 x) const
    {
        switch (data.x_kind)
        {
            case ChartAxisKind::Category:
                return data.categories[static_cast<size_t>(x)];
            case ChartAxisKind::Time:
                return formatChartTime(x, *data.time_zone, data.x_has_time_of_day, data.x_scale);
            case ChartAxisKind::Numeric:
                return formatChartNumber(x);
        }
    }

    [[nodiscard]] String makeTooltip(const ChartSeries & series, size_t i) const
    {
        if (!with_tooltips)
            return {};

        String res = fmt::format("{}: {}", formatX(series.x[i]), formatChartNumber(series.y[i]));
        if (data.series.size() > 1 && !series.name.empty())
            res = fmt::format("{}\n{}", series.name, res);
        return res;
    }

    /// The title and the legend. Returns the position below them.
    Float64 layoutCaption()
    {
        Float64 left = m.padding;
        Float64 right = m.width - m.padding;
        Float64 y = m.padding;
        auto max_characters = static_cast<size_t>(std::max((right - left) / m.char_width, 1.0));

        if (!data.title.empty())
        {
            scene.title = data.title;
            addText(left, y, truncateText(data.title, max_characters), Anchor::Start, TextRole::Title);
            y += m.title_height;
        }

        if (data.series.size() >= 2)
        {
            /// A legend: the items go one after another and wrap to the next line.
            auto max_name_characters = static_cast<size_t>(std::max((right - left - m.legend_key_width) / m.char_width, 1.0));
            Float64 x = left;
            for (size_t i = 0; i < data.series.size(); ++i)
            {
                String name = truncateText(data.series[i].name, max_name_characters);
                Float64 item_width = m.legend_key_width + textWidth(name);
                if (x > left && x + item_width > right)
                {
                    x = left;
                    y += m.line_height;
                }

                scene.keys.push_back({.x = x, .y = y, .series = i});
                addText(x + m.legend_key_width, y, std::move(name), Anchor::Start, TextRole::Label);
                x += item_width + m.legend_item_gap;
            }
            y += m.line_height;
        }
        else if (data.series.size() == 1 && !data.series.front().name.empty())
        {
            /// A single series needs no legend: its name is enough.
            addText(left, y, truncateText(data.series.front().name, max_characters), Anchor::Start, TextRole::Label);
            y += m.line_height;
        }

        if (y > m.padding)
            y += m.caption_gap;
        return y;
    }

    void layoutEmpty(Float64 top)
    {
        if (m.cells)
        {
            addText(m.padding, top, "No data", Anchor::Start, TextRole::Label);
            scene.height = top + m.line_height + m.padding;
        }
        else
        {
            scene.height = std::max(m.height, top + m.line_height + m.padding);
            addText(m.width / 2, (top + scene.height - m.line_height) / 2, "No data", Anchor::Middle, TextRole::Label);
        }
    }

    /// A bar for every category, one under another, with the names of the categories at the left
    /// and the values at the tips of the bars. There is no axis of values: every value is written.
    void layoutHorizontalBars(Float64 top)
    {
        size_t num_categories = data.categories.size();
        auto num_series = static_cast<Float64>(data.series.size());

        Float64 left_edge = m.padding;
        Float64 right_edge = m.width - m.padding;

        /// The names of the categories take at most 40% of the width.
        auto max_label_characters = std::min(
            MAX_LABEL_WIDTH, static_cast<size_t>(std::max((right_edge - left_edge) * 0.4 / m.char_width, 1.0)));

        VectorWithMemoryTracking<String> labels;
        labels.reserve(num_categories);
        Float64 label_width = 0;
        for (const auto & category : data.categories)
        {
            labels.push_back(truncateText(category, max_label_characters));
            label_width = std::max(label_width, textWidth(labels.back()));
        }

        Float64 min_value = 0;
        Float64 max_value = 0;
        Float64 positive_label_width = 0;
        Float64 negative_label_width = 0;
        for (const auto & series : data.series)
        {
            for (Float64 value : series.y)
            {
                min_value = std::min(min_value, value);
                max_value = std::max(max_value, value);
                auto & width = value < 0 ? negative_label_width : positive_label_width;
                width = std::max(width, textWidth(formatChartNumber(value)));
            }
        }
        if (min_value == max_value)
            max_value = 1;

        Float64 values_left = left_edge + label_width + m.label_gap;
        if (min_value < 0)
            values_left += negative_label_width + m.label_gap;
        Float64 values_right = right_edge - positive_label_width - m.label_gap;

        /// The length of the axis of values. If the labels leave no place for it, the chart gets wider than requested.
        Float64 span = std::max(values_right - values_left - m.axis_thickness, 8 * m.char_width);
        /// In a grid of cells the base line is in a whole cell: one cell is reserved for moving it there.
        if (m.cells && min_value < 0)
            span -= 1;
        Float64 unit = span / (max_value - min_value);
        Float64 base = values_left - min_value * unit;
        if (m.cells)
            base = std::ceil(base);

        Float64 thickness = m.bar_thickness;
        Float64 group_gap = m.line_height / 2;
        if (m.cells)
            group_gap = data.series.size() > 1 ? 1 : 0;
        Float64 band = thickness * num_series + m.bar_gap * (num_series - 1) + group_gap;

        if (!m.cells && !m.auto_height)
        {
            /// Fit the bars into the requested height.
            band = std::max(m.height - top - m.padding, 1.0) / static_cast<Float64>(num_categories);
            thickness = (band * BAR_GROUP_SHARE - m.bar_gap * (num_series - 1)) / num_series;
            thickness = std::clamp(thickness, 0.5, m.max_bar_thickness);
        }

        Float64 group_height = thickness * num_series + m.bar_gap * (num_series - 1);
        Float64 group_offset = m.cells ? 0 : (band - group_height) / 2;

        /// If the bars are thinner than a line of text, not every one of them has place for a label.
        auto label_period = static_cast<size_t>(std::max(std::ceil(m.line_height / band), 1.0));
        bool with_values = thickness + m.bar_gap >= m.line_height * 0.75;

        for (size_t i = 0; i < num_categories; i += label_period)
        {
            Float64 group_top = top + band * static_cast<Float64>(i) + group_offset;
            Float64 y = m.cells ? group_top : group_top + (group_height - m.line_height) / 2;
            addText(left_edge + label_width, y, labels[i], Anchor::End, TextRole::Label);
        }

        for (size_t series_index = 0; series_index < data.series.size(); ++series_index)
        {
            const auto & series = data.series[series_index];
            for (size_t i = 0; i < series.x.size(); ++i)
            {
                Float64 value = series.y[i];
                Float64 bar_top = top + band * series.x[i] + group_offset + (thickness + m.bar_gap) * static_cast<Float64>(series_index);

                ChartScene::Bar bar;
                bar.series = series_index;
                bar.horizontal = true;
                bar.band_begin = bar_top;
                bar.band_end = bar_top + thickness;
                bar.base = value < 0 ? base : base + m.axis_thickness;
                bar.tip = bar.base + value * unit;
                bar.tooltip = makeTooltip(series, i);

                if (with_values)
                {
                    Float64 y = m.cells ? bar_top : bar_top + (thickness - m.line_height) / 2;
                    if (value < 0)
                        addText((m.cells ? std::floor(bar.tip) : bar.tip) - m.label_gap, y, formatChartNumber(value), Anchor::End, TextRole::Value);
                    else
                        addText((m.cells ? std::ceil(bar.tip) : bar.tip) + m.label_gap, y, formatChartNumber(value), Anchor::Start, TextRole::Value);
                }

                scene.bars.push_back(std::move(bar));
            }
        }

        Float64 bottom = top + band * static_cast<Float64>(num_categories) - (m.cells ? group_gap : 0);
        scene.axes.push_back({.vertical = true, .position = base, .begin = top, .end = bottom, .ticks = {}});

        scene.plot_left = values_left;
        scene.plot_top = top;
        scene.plot_right = values_left + m.axis_thickness + span;
        scene.plot_bottom = bottom;
        scene.width = std::max(m.width, scene.plot_right + m.label_gap + positive_label_width + m.padding);
        scene.height = bottom + m.padding;
    }

    /// The smallest distance between two different values of X, or zero if there is only one value.
    [[nodiscard]] Float64 smallestDistanceBetweenX() const
    {
        VectorWithMemoryTracking<Float64> values;
        for (const auto & series : data.series)
            values.insert(values.end(), series.x.begin(), series.x.end());
        std::sort(values.begin(), values.end());

        Float64 res = 0;
        for (size_t i = 1; i < values.size(); ++i)
        {
            Float64 distance = values[i] - values[i - 1];
            if (distance > 0 && (res == 0 || distance < res))
                res = distance;
        }
        return res;
    }

    /// Lines, points and vertical bars: X goes to the right, Y goes up, with an axis for each.
    void layoutCartesian(Float64 top, size_t num_points)
    {
        const bool bars = data.type == ChartType::Bar;
        const bool scatter = data.type == ChartType::Scatter;

        Float64 x_min = std::numeric_limits<Float64>::infinity();
        Float64 x_max = -std::numeric_limits<Float64>::infinity();
        Float64 y_min = std::numeric_limits<Float64>::infinity();
        Float64 y_max = -std::numeric_limits<Float64>::infinity();
        for (const auto & series : data.series)
        {
            for (size_t i = 0; i < series.x.size(); ++i)
            {
                x_min = std::min(x_min, series.x[i]);
                x_max = std::max(x_max, series.x[i]);
                y_min = std::min(y_min, series.y[i]);
                y_max = std::max(y_max, series.y[i]);
            }
        }

        /// The range of X. A bar takes a place around its value, so the range is extended by half of it at both sides.
        Float64 slot = 0;
        if (bars)
        {
            slot = smallestDistanceBetweenX();
            if (slot == 0)
            {
                if (data.x_kind != ChartAxisKind::Time)
                    slot = 1;
                else
                    slot = data.x_has_time_of_day ? 3600 : SECONDS_PER_DAY;
            }
            x_min -= slot / 2;
            x_max += slot / 2;
        }
        else if (data.x_kind == ChartAxisKind::Category)
        {
            x_min = -0.5;
            x_max = static_cast<Float64>(data.categories.size()) - 0.5;
        }
        else if (x_min == x_max)
        {
            Float64 margin = 1;
            if (data.x_kind == ChartAxisKind::Time && !data.x_has_time_of_day)
                margin = SECONDS_PER_DAY;
            x_min -= margin;
            x_max += margin;
        }

        /// The range of Y. Bars grow from zero. A single value is shown against zero as well.
        if (bars)
        {
            y_min = std::min(y_min, 0.0);
            y_max = std::max(y_max, 0.0);
        }
        if (y_min == y_max)
        {
            if (y_min > 0)
                y_min = 0;
            else if (y_max < 0)
                y_max = 0;
            else
                y_max = 1;
        }

        /// In a grid of cells, the ticks of the vertical axis are in the middles of the lines of text,
        /// so that their labels are exactly at their level. But bars stand on the bottom edge of a line.
        const bool centered = m.cells && !bars;
        const bool has_x_title = data.x_kind == ChartAxisKind::Numeric && !data.x_name.empty();
        const Float64 x_label_characters = data.x_kind == ChartAxisKind::Time ? 12 : 8;

        /// The width of the labels of the vertical axis defines the width of the plot, which defines the ticks of the
        /// horizontal axis, whose labels (one or two lines) define the height of the plot, which defines the ticks of the
        /// vertical axis. Start from the smallest margins and let them grow until they are enough.
        Float64 left_margin = m.padding + m.char_width + m.label_gap + m.axis_thickness;
        size_t x_label_lines = 1;

        Float64 plot_left = 0;
        Float64 plot_right = 0;
        Float64 plot_bottom = 0;
        Float64 x_domain_min = 0;
        Float64 x_domain_max = 0;
        Float64 y_spacing = 0;
        /// The number of cells for every value of X of a bar chart, or zero.
        Float64 bar_slot_width = 0;
        ChartLinearScale y_scale;
        VectorWithMemoryTracking<ChartTick> y_ticks;
        VectorWithMemoryTracking<ChartTick> x_ticks;

        for (size_t iteration = 0; iteration < 4; ++iteration)
        {
            plot_left = left_margin;
            plot_right = std::max(m.width - m.padding, plot_left + 8 * m.char_width);

            if (bars && m.cells)
            {
                /// Every value of X takes a whole number of cells, so that the bars are of the same width
                /// and at the same distance from each other.
                Float64 num_slots = (x_max - x_min) / slot;
                bar_slot_width = num_slots >= 1 ? std::floor((plot_right - plot_left) / num_slots) : 0;
                if (bar_slot_width >= 1)
                    plot_right = plot_left + std::ceil(bar_slot_width * num_slots);
            }

            Float64 below = m.axis_thickness + m.tick_length + m.axis_label_gap
                + m.line_height * static_cast<Float64>(x_label_lines + has_x_title) + m.padding;
            /// At least two ticks with their labels. If the requested height is not enough for that, the chart gets higher.
            Float64 usable = std::max(m.height - top - below, 2 * m.line_height) - (centered ? 1 : 0);

            y_scale = chooseLinearScale(y_min, y_max, static_cast<size_t>(usable / m.min_tick_spacing) + 1);
            y_spacing = usable / static_cast<Float64>(y_scale.count - 1);
            if (m.cells)
                y_spacing = std::max(std::floor(y_spacing), 1.0);
            plot_bottom = top + y_spacing * static_cast<Float64>(y_scale.count - 1) + (centered ? 1 : 0);
            y_ticks = makeLinearTicks(y_scale);

            auto max_x_ticks = std::max<size_t>(static_cast<size_t>((plot_right - plot_left) / (x_label_characters * m.char_width)), 2);
            x_domain_min = x_min;
            x_domain_max = x_max;
            x_ticks.clear();
            switch (data.x_kind)
            {
                case ChartAxisKind::Numeric:
                {
                    if (scatter)
                    {
                        /// The points are not at the very edges of the plot.
                        auto x_scale = chooseLinearScale(x_min, x_max, max_x_ticks);
                        x_domain_min = x_scale.min;
                        x_domain_max = x_scale.max();
                        x_ticks = makeLinearTicks(x_scale);
                    }
                    else
                        x_ticks = makeNumericTicks(x_min + slot / 2, x_max - slot / 2, max_x_ticks);
                    break;
                }
                case ChartAxisKind::Time:
                {
                    x_ticks = makeTimeTicks(x_min + slot / 2, x_max - slot / 2, max_x_ticks, *data.time_zone, data.x_has_time_of_day);
                    break;
                }
                case ChartAxisKind::Category:
                {
                    for (size_t i = 0; i < data.categories.size(); ++i)
                        x_ticks.push_back({
                            .value = static_cast<Float64>(i),
                            .label = truncateText(data.categories[i], MAX_TICK_LABEL_WIDTH),
                            .sublabel = {}});
                    break;
                }
            }

            Float64 needed_left_margin = m.padding + m.label_gap + m.axis_thickness;
            Float64 y_label_width = 0;
            for (const auto & tick : y_ticks)
                y_label_width = std::max(y_label_width, textWidth(tick.label));
            needed_left_margin += y_label_width;

            size_t needed_x_label_lines = 1;
            for (const auto & tick : x_ticks)
                if (!tick.sublabel.empty())
                    needed_x_label_lines = 2;

            if (needed_left_margin <= left_margin && needed_x_label_lines <= x_label_lines)
                break;
            left_margin = std::max(left_margin, needed_left_margin);
            x_label_lines = std::max(x_label_lines, needed_x_label_lines);
        }

        const Float64 x_inset = centered ? 0.25 : 0;

        /// In a grid of cells, the distance between the ticks of the horizontal axis is a whole number of cells.
        /// Otherwise the ticks would be at different distances from each other: of eight cells here and of nine cells there.
        /// For that, the plot becomes narrower: by less than a cell for every tick.
        /// It is the same as what is done above for the vertical axis and for the bars.
        /// The checks below are also false for NaN and for the infinity: if the ticks are not at the same distance
        /// from each other, or the range is lost in the precision of its values.
        Float64 tick_distance = 0;
        /// The width of the place of the range of X, if it is less than the width that is available for it.
        Float64 snapped_span = 0;
        if (m.cells)
        {
            Float64 step = uniformStep(x_ticks);
            if (bars)
            {
                /// A value of X takes a whole number of cells already. But the ticks can be closer to each other than the bars:
                /// with two ticks for every bar, the bar has to take an even number of cells.
                Float64 num_slots = (x_max - x_min) / slot;
                Float64 steps_in_slot = slot / step;
                bool whole_slots = std::abs(num_slots - std::round(num_slots)) < EPSILON;
                for (auto cells = static_cast<Int64>(bar_slot_width); whole_slots && cells >= 1; --cells)
                {
                    auto slot_width = static_cast<Float64>(cells);
                    Float64 distance = slot_width / steps_in_slot;
                    if (distance >= 1 && std::abs(distance - std::round(distance)) < EPSILON)
                    {
                        tick_distance = std::round(distance);
                        plot_right = plot_left + slot_width * std::round(num_slots);
                        break;
                    }
                }
            }
            else
            {
                Float64 available = plot_right - plot_left - 2 * x_inset;
                Float64 steps_in_range = (x_domain_max - x_domain_min) / step;
                Float64 distance = std::floor(available / steps_in_range + EPSILON);
                Float64 span = steps_in_range * distance;
                if (distance >= 1 && span <= available + EPSILON)
                {
                    tick_distance = distance;
                    snapped_span = span;
                    /// The plot ends with the cell of the last value.
                    plot_right = plot_left + std::floor(x_inset + span + EPSILON) + 1;
                }
            }
        }

        const Float64 plot_width = plot_right - plot_left;
        const Float64 x_span = snapped_span > 0 ? snapped_span : plot_width - 2 * x_inset;
        const Float64 y_base = plot_bottom - (centered ? 0.5 : 0);

        auto map_x = [&](Float64 x)
        {
            return plot_left + x_inset + shareOfRange(x, x_domain_min, x_domain_max) * x_span;
        };
        auto map_y = [&](Float64 y)
        {
            return y_base - shareOfRange(y, y_scale.min, y_scale.max()) * y_spacing * static_cast<Float64>(y_scale.count - 1);
        };

        /// The vertical axis.
        ChartScene::Axis y_axis{.vertical = true, .position = plot_left - m.axis_thickness, .begin = top, .end = plot_bottom, .ticks = {}};
        for (const auto & tick : y_ticks)
        {
            Float64 y = map_y(tick.value);
            y_axis.ticks.push_back(y);
            addText(
                plot_left - m.axis_thickness - m.label_gap, m.cells ? std::floor(y) : y - m.line_height / 2,
                tick.label, Anchor::End, TextRole::Label);
        }
        scene.axes.push_back(std::move(y_axis));

        /// The horizontal axis. A label that does not fit next to the previous one is omitted with its tick.
        ChartScene::Axis x_axis{.vertical = false, .position = plot_bottom, .begin = plot_left, .end = plot_right, .ticks = {}};
        Float64 labels_top = plot_bottom + m.axis_thickness + m.tick_length + m.axis_label_gap;
        Float64 leftmost = m.padding;
        Float64 rightmost = std::max(m.width, plot_right) - m.padding;
        Float64 previous_right = -std::numeric_limits<Float64>::infinity();
        for (size_t i = 0; i < x_ticks.size(); ++i)
        {
            const auto & tick = x_ticks[i];
            /// The ticks that are at the same distance from each other are at the same number of cells from each other,
            /// whatever the rounding of their positions is.
            Float64 x = tick_distance > 0
                ? map_x(x_ticks.front().value) + tick_distance * static_cast<Float64>(i)
                : map_x(tick.value);
            Float64 width = std::max(textWidth(tick.label), textWidth(tick.sublabel));

            /// The place of the label is reserved by its widest line.
            Float64 left = std::clamp(x - width / 2, leftmost, std::max(leftmost, rightmost - width));
            if (left < previous_right + m.char_width)
                continue;
            previous_right = left + width;

            x_axis.ticks.push_back(x);

            /// Every line is under the tick by itself, and it is moved inside the chart only if it does not fit.
            /// So a short time is under its tick even if the date under it is not.
            auto add_line = [&](const String & line, Float64 y)
            {
                Float64 line_width = textWidth(line);
                if (x - line_width / 2 < leftmost)
                    addText(leftmost, y, line, Anchor::Start, TextRole::Label);
                else if (x + line_width / 2 > rightmost)
                    addText(rightmost, y, line, Anchor::End, TextRole::Label);
                else
                    addText(x, y, line, Anchor::Middle, TextRole::Label);
            };

            add_line(tick.label, labels_top);
            if (x_label_lines > 1)
                add_line(tick.sublabel, labels_top + m.line_height);
        }
        scene.axes.push_back(std::move(x_axis));

        Float64 bottom = labels_top + m.line_height * static_cast<Float64>(x_label_lines);
        if (has_x_title)
        {
            auto max_characters = static_cast<size_t>(std::max(plot_width / m.char_width, 1.0));
            addText((plot_left + plot_right) / 2, bottom, truncateText(data.x_name, max_characters), Anchor::Middle, TextRole::Label);
            bottom += m.line_height;
        }

        /// The marks.
        if (bars)
        {
            auto num_series = static_cast<Float64>(data.series.size());
            Float64 slot_width = slot / (x_domain_max - x_domain_min) * plot_width;
            /// Also for NaN: see `shareOfRange`.
            if (!(slot_width > 0 && slot_width <= plot_width))
                slot_width = plot_width;

            Float64 thickness = 0;
            if (m.cells)
                thickness = std::clamp(std::floor(slot_width * BAR_GROUP_SHARE / num_series), 1.0, m.max_bar_thickness);
            else
                thickness = std::clamp((slot_width * BAR_GROUP_SHARE - m.bar_gap * (num_series - 1)) / num_series, 0.5, m.max_bar_thickness);

            Float64 group_width = thickness * num_series + m.bar_gap * (num_series - 1);
            Float64 base = map_y(0);

            for (size_t series_index = 0; series_index < data.series.size(); ++series_index)
            {
                const auto & series = data.series[series_index];
                for (size_t i = 0; i < series.x.size(); ++i)
                {
                    Float64 group_left = map_x(series.x[i]) - group_width / 2;
                    if (m.cells)
                        group_left = std::clamp(std::round(group_left), plot_left, std::max(plot_right - group_width, plot_left));

                    ChartScene::Bar bar;
                    bar.series = series_index;
                    bar.band_begin = group_left + (thickness + m.bar_gap) * static_cast<Float64>(series_index);
                    bar.band_end = bar.band_begin + thickness;
                    bar.base = base;
                    bar.tip = map_y(series.y[i]);
                    bar.tooltip = makeTooltip(series, i);
                    scene.bars.push_back(std::move(bar));
                }
            }
        }
        else if (scatter)
        {
            const bool deduplicate = !m.cells && num_points > MAX_POINTS_WITHOUT_DEDUPLICATION;
            for (size_t series_index = 0; series_index < data.series.size(); ++series_index)
            {
                const auto & series = data.series[series_index];
                UnorderedSetWithMemoryTracking<UInt64> occupied;
                for (size_t i = 0; i < series.x.size(); ++i)
                {
                    Float64 x = map_x(series.x[i]);
                    Float64 y = map_y(series.y[i]);
                    if (deduplicate)
                    {
                        /// A point is larger than two units, so the points that are closer look like one.
                        x = std::round(x / 2) * 2;
                        y = std::round(y / 2) * 2;
                        UInt64 place = (static_cast<UInt64>(std::max(x, 0.0)) << 32) | static_cast<UInt64>(std::max(y, 0.0));
                        if (!occupied.insert(place).second)
                            continue;
                    }
                    scene.dots.push_back({.series = series_index, .x = x, .y = y, .visible = true, .tooltip = makeTooltip(series, i)});
                }
            }
        }
        else
        {
            for (size_t series_index = 0; series_index < data.series.size(); ++series_index)
            {
                const auto & series = data.series[series_index];
                if (series.x.empty())
                    continue;

                /// A line of a single point is a point.
                if (series.x.size() == 1)
                {
                    scene.dots.push_back({
                        .series = series_index, .x = map_x(series.x[0]), .y = map_y(series.y[0]),
                        .visible = true, .tooltip = makeTooltip(series, 0)});
                    continue;
                }

                ChartScene::Polyline polyline;
                polyline.series = series_index;
                polyline.points.reserve(series.x.size());
                for (size_t i = 0; i < series.x.size(); ++i)
                    polyline.points.push_back({.x = map_x(series.x[i]), .y = map_y(series.y[i])});

                /// The points of the line show their values when pointed at.
                if (with_tooltips)
                    for (size_t i = 0; i < series.x.size(); ++i)
                        scene.dots.push_back({
                            .series = series_index, .x = polyline.points[i].x, .y = polyline.points[i].y,
                            .visible = false, .tooltip = makeTooltip(series, i)});

                /// In a grid of cells every point costs nothing, and the width is counted in pairs of dots.
                if (!m.cells)
                    decimate(polyline.points, plot_width);
                scene.polylines.push_back(std::move(polyline));
            }
        }

        scene.plot_left = plot_left;
        scene.plot_top = top;
        scene.plot_right = plot_right;
        scene.plot_bottom = plot_bottom;
        scene.width = std::max(m.width, plot_right + m.padding);
        scene.height = bottom + m.padding;
    }
};

}


ChartScene layoutChart(const ChartData & data, const ChartMetrics & metrics)
{
    return Layout(data, metrics).run();
}

}
