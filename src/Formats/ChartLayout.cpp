#include <Formats/ChartLayout.h>

#include <Formats/ChartAxis.h>
#include <Formats/ChartColor.h>
#include <Formats/ChartData.h>
#include <Common/UTF8Helpers.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <fmt/format.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>
#include <optional>
#include <string_view>


namespace DB
{

namespace
{

using Anchor = ChartScene::Anchor;
using Band = ChartScene::Band;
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

/// With more tiles than that, a heatmap has no tooltips: they would only make it larger.
constexpr size_t MAX_TILE_TOOLTIPS = 4096;
/// More distinct values of a coordinate of a heatmap than that are not looked at as at the nodes of a grid.
constexpr size_t MAX_LATTICE_SIZE = 4096;
/// The values of a coordinate are at the nodes of a grid if every one of them is that close to its node, as a share of the step.
constexpr Float64 MAX_DEVIATION_FROM_LATTICE = 0.25;
/// The same, if the values are only about at the same distance from each other, as the beginnings of months are:
/// February is shorter than the average month by a tenth.
constexpr Float64 MAX_DEVIATION_FROM_UNEVEN_LATTICE = 0.1;
/// A bin of a heatmap is a whole number of the steps of the lattice of its values, unless it has at least that many of them:
/// then a bin with one step more than the other has only a few percent more values, which is not visible.
constexpr Float64 MIN_STEPS_IN_BIN_TO_SPLIT_STEP = 16;
/// The differences of the whole numbers below 2^53 are exact.
constexpr Float64 MAX_EXACT_WHOLE_NUMBER = 9007199254740992.0;
/// A line is broken where the distance between its adjacent points along X is larger than its usual step that many times:
/// a missing value of a regular series is a gap rather than a straight segment. The usual step is the median of the distances.
/// The series is regular if at least `MIN_SHARE_OF_REGULAR_STEPS` of the distances are about whole numbers of the steps:
/// not farther from them than `MAX_DEVIATION_OF_REGULAR_STEP` of the step (the beginnings of the months are).
/// Otherwise the distances are a part of the data, and the line is drawn through them.
constexpr Float64 GAP_RATIO = 1.5;
constexpr Float64 MIN_SHARE_OF_REGULAR_STEPS = 0.9;
constexpr Float64 MAX_DEVIATION_OF_REGULAR_STEP = 0.15;

/// The tolerance for comparing with a whole number a distance between two values that is measured in `unit`,
/// where the values are up to `magnitude`: the share of the unit that is lost in the precision of the values.
/// A time of today in seconds has seven digits after the decimal point, so only four of them are left for a millisecond.
Float64 lostShareOfUnit(Float64 magnitude, Float64 unit)
{
    Float64 lost = 8 * std::numeric_limits<Float64>::epsilon() * std::abs(magnitude) / unit;
    /// Also for NaN.
    if (!(lost > EPSILON))
        return EPSILON;
    return std::min(lost, MAX_DEVIATION_FROM_LATTICE);
}

size_t widthInCharacters(const String & text)
{
    return UTF8::computeWidth(reinterpret_cast<const UInt8 *>(text.data()), text.size());
}

/// Cuts a text to the width of `max_width` characters, with an ellipsis in place of the cut part.
String truncateText(const String & text, size_t max_width, bool ascii)
{
    if (widthInCharacters(text) <= max_width)
        return text;

    std::string_view ellipsis = ascii ? "..." : "…";
    size_t ellipsis_width = ascii ? 3 : 1;
    if (max_width < ellipsis_width)
        return {};

    size_t bytes = UTF8::computeBytesBeforeWidth(
        reinterpret_cast<const UInt8 *>(text.data()), text.size(), 0, max_width - ellipsis_width);
    return text.substr(0, bytes) + String(ellipsis);
}

/// The values of a coordinate of a heatmap that are at the nodes of a regular grid: at equal distances from each other.
/// Such are the values that are already made round by the query: the hours of a day, the beginnings of days or months.
/// Then every value has a bin of its own. Otherwise the bins would not match the values:
/// with more bins than values, there would be empty stripes between them.
struct Lattice
{
    Float64 first = 0;
    Float64 step = 0; /// Zero if there is a single value.
    size_t count = 1;
    /// If not empty: the values of the nodes, which are not exactly at the multiples of the step.
    VectorWithMemoryTracking<Float64> values;

    [[nodiscard]] Float64 valueOfNode(size_t index) const
    {
        return values.empty() ? first + step * static_cast<Float64>(index) : values[index];
    }

    /// Where the value would be if the nodes were exactly at the multiples of the step.
    /// So a year is twelve steps of a lattice of months, although the months are of different length.
    [[nodiscard]] Float64 toRegular(Float64 value) const
    {
        if (values.size() < 2)
            return value;

        /// The values between two nodes are between them; the values outside continue the nearest pair of the nodes.
        auto next = static_cast<size_t>(std::upper_bound(values.begin(), values.end(), value) - values.begin());
        size_t node = std::clamp<size_t>(next, 1, values.size() - 1) - 1;
        Float64 share = (value - values[node]) / (values[node + 1] - values[node]);
        return first + (static_cast<Float64>(node) + share) * step;
    }
};

/// `values` are distinct and in ascending order.
std::optional<Lattice> findLattice(const VectorWithMemoryTracking<Float64> & values)
{
    if (values.empty())
        return {};
    if (values.size() == 1)
        return Lattice{.first = values.front(), .step = 0, .count = 1, .values = {}};

    Float64 first = values.front();
    Float64 range = values.back() - first;

    /// Whether the values are at the nodes: at the consecutive ones, or at any of them.
    auto fits = [&](Float64 step, bool consecutive)
    {
        Float64 max_deviation = consecutive ? MAX_DEVIATION_FROM_UNEVEN_LATTICE : MAX_DEVIATION_FROM_LATTICE;
        for (size_t i = 0; i < values.size(); ++i)
        {
            Float64 position = (values[i] - first) / step;
            Float64 node = consecutive ? static_cast<Float64>(i) : std::round(position);
            /// Also false for NaN.
            if (!(std::abs(position - node) <= max_deviation))
                return false;
        }
        return true;
    };

    /// The values at about the same distance from each other, such as the beginnings of months.
    Float64 mean_step = range / static_cast<Float64>(values.size() - 1);
    if (mean_step > 0 && fits(mean_step, true))
        return Lattice{.first = first, .step = mean_step, .count = values.size(), .values = values};

    /// The values at the multiples of the smallest distance, where some of the nodes have no value.
    Float64 min_step = range;
    for (size_t i = 1; i < values.size(); ++i)
        min_step = std::min(min_step, values[i] - values[i - 1]);

    Float64 count = std::round(range / min_step) + 1;
    if (min_step > 0 && count <= static_cast<Float64>(MAX_LATTICE_SIZE) && fits(min_step, false))
        return Lattice{.first = first, .step = min_step, .count = static_cast<size_t>(count), .values = {}};

    return {};
}

/// The division of an axis of a heatmap into bins of the same size.
struct Bins
{
    Float64 min = 0;   /// The value at the beginning of the first bin.
    Float64 width = 1; /// The size of a bin in the units of the values.
    size_t count = 1;
    Float64 size = 1;  /// The size of a bin in the units of the device.
    /// If set, the values are at the nodes of the lattice, and a bin is a whole number of its steps,
    /// so that every bin has the same number of the nodes. Otherwise the bins with more nodes would look
    /// as if they had more data. The values are counted in the steps of the lattice: see `Lattice::toRegular`.
    const Lattice * lattice = nullptr;

    [[nodiscard]] Float64 toRegular(Float64 value) const
    {
        return lattice ? lattice->toRegular(value) : value;
    }

    /// The distance of a value from the beginning of the axis, in the units of the device.
    [[nodiscard]] Float64 position(Float64 value) const
    {
        return (toRegular(value) - min) / width * size;
    }

    [[nodiscard]] Float64 length() const
    {
        return size * static_cast<Float64>(count);
    }

    /// The largest absolute value on the axis.
    [[nodiscard]] Float64 magnitude() const
    {
        return std::max(std::abs(min), std::abs(min + width * static_cast<Float64>(count)));
    }

    /// The bin of a value. A value at the boundary of two bins is in the second one, and the last bin includes its end.
    [[nodiscard]] size_t index(Float64 value) const
    {
        Float64 bin = std::floor((toRegular(value) - min) / width + lostShareOfUnit(magnitude(), width));
        /// Also for NaN: a range that is tiny relative to its values is lost in the precision of floating point numbers.
        if (!(bin > 0))
            return 0;
        if (bin >= static_cast<Float64>(count))
            return count - 1;
        return static_cast<size_t>(bin);
    }
};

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
Float64 uniformStep(const VectorWithMemoryTracking<Float64> & values)
{
    if (values.size() < 2)
        return 0;

    Float64 first = values.front();
    Float64 step = (values.back() - first) / static_cast<Float64>(values.size() - 1);
    if (!(step > 0))
        return 0;

    for (size_t i = 1; i + 1 < values.size(); ++i)
        if (std::abs(values[i] - first - step * static_cast<Float64>(i)) > step * MAX_DEVIATION_OF_UNIFORM_TICKS)
            return 0;
    return step;
}

Float64 uniformStep(const VectorWithMemoryTracking<ChartTick> & ticks)
{
    VectorWithMemoryTracking<Float64> values;
    values.reserve(ticks.size());
    for (const auto & tick : ticks)
        values.push_back(tick.value);
    return uniformStep(values);
}

/// The indices of the points of a line (ordered by X) that begin a new piece of it after a gap, see `GAP_RATIO`.
VectorWithMemoryTracking<size_t> findGaps(const VectorWithMemoryTracking<Float64> & x)
{
    VectorWithMemoryTracking<Float64> steps;
    steps.reserve(x.size());
    for (size_t i = 1; i < x.size(); ++i)
        if (x[i] > x[i - 1])
            steps.push_back(x[i] - x[i - 1]);

    VectorWithMemoryTracking<size_t> gaps;
    /// The usual step of two or three distances says nothing.
    if (steps.size() < 4)
        return gaps;

    auto middle = steps.begin() + steps.size() / 2;
    std::nth_element(steps.begin(), middle, steps.end());
    Float64 step = *middle;

    size_t regular = std::ranges::count_if(steps, [&](Float64 value)
    {
        Float64 ratio = value / step;
        return ratio >= 1 - MAX_DEVIATION_OF_REGULAR_STEP && std::abs(ratio - std::round(ratio)) <= MAX_DEVIATION_OF_REGULAR_STEP;
    });
    if (static_cast<Float64>(regular) < static_cast<Float64>(steps.size()) * MIN_SHARE_OF_REGULAR_STEPS)
        return gaps;

    for (size_t i = 1; i < x.size(); ++i)
        if (x[i] - x[i - 1] > step * GAP_RATIO)
            gaps.push_back(i);
    return gaps;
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
        else if (data.type == ChartType::Heatmap)
            layoutHeatmap(top);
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
    /// Where the labels of the horizontal axis end, if they begin at the left side of the chart: see `layoutHorizontalAxis`.
    Float64 x_labels_right = 0;

    /// The text of the name of the single series of a heatmap, in the caption. The key of the colors is after it.
    std::optional<size_t> key_name;

    [[nodiscard]] Float64 textWidth(const String & text) const
    {
        return static_cast<Float64>(widthInCharacters(text)) * m.char_width;
    }

    [[nodiscard]] String truncate(const String & text, size_t max_width) const
    {
        return truncateText(text, max_width, m.ascii);
    }

    void addText(Float64 x, Float64 y, String text, Anchor anchor, TextRole role, std::optional<size_t> series = {})
    {
        if (text.empty())
            return;
        scene.texts.push_back({.x = x, .y = y, .text = std::move(text), .anchor = anchor, .role = role, .series = series});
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
            /// The title can have a larger font than the other texts.
            auto max_title_characters = static_cast<size_t>(std::max((right - left) / m.title_char_width, 1.0));
            scene.title = data.title;
            addText(left, y, truncate(data.title, max_title_characters), Anchor::Start, TextRole::Title);
            y += m.title_height;
        }

        /// The names of the series are next to their rows.
        if (chartHasSeriesRows(data.type))
            return y > m.padding ? y + m.caption_gap : y;

        if (data.series.size() >= 2)
        {
            /// A legend: the items go one after another and wrap to the next line.
            auto max_name_characters = static_cast<size_t>(std::max((right - left - m.legend_key_width) / m.char_width, 1.0));
            Float64 x = left;
            for (size_t i = 0; i < data.series.size(); ++i)
            {
                String name = truncate(data.series[i].name, max_name_characters);
                Float64 item_width = m.legend_key_width + textWidth(name);
                if (x > left && x + item_width > right)
                {
                    x = left;
                    y += m.line_height;
                }

                scene.keys.push_back({.x = x, .y = y, .series = i});
                addText(x + m.legend_key_width, y, std::move(name), Anchor::Start, TextRole::Label, i);
                x += item_width + m.legend_item_gap;
            }
            y += m.line_height;
        }
        else if (data.series.size() == 1 && !data.series.front().name.empty())
        {
            /// A single series needs no legend: its name is enough.
            /// In a heatmap, it is followed by the key of the colors with the smallest and the largest value at its ends.
            /// The largest value is not known yet: see `layoutHeatmap`.
            if (data.type == ChartType::Heatmap)
                key_name = scene.texts.size();
            addText(left, y, truncate(data.series.front().name, max_characters), Anchor::Start, TextRole::Label);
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
            labels.push_back(truncate(category, max_label_characters));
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
        /// The length of a bar is the share of its value in the range, multiplied by the length of the axis.
        /// Not the value multiplied by the length of a unit: for a range of subnormal numbers that length is infinite.
        const Float64 range = max_value - min_value;
        auto length_of = [&](Float64 value)
        {
            return value / range * span;
        };

        Float64 base = values_left + length_of(-min_value);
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
            /// The bars are not thinner than that, and the gaps between them are not smaller.
            /// If the requested height is not enough for the bars of a category, the chart gets higher.
            band = std::max(band, thickness * num_series + m.bar_gap * (num_series - 1));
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
                bar.tip = bar.base + length_of(value);
                bar.tooltip = makeTooltip(series, i);

                if (with_values)
                {
                    Float64 y = m.cells ? bar_top : bar_top + (thickness - m.line_height) / 2;

                    /// The end of the bar as it is drawn. In a grid of cells, the last cell of a bar is filled partially,
                    /// or, if there are only the characters of ASCII, the bar is a whole number of cells, at least one.
                    Float64 tip = bar.tip;
                    if (m.ascii && value != 0)
                        tip = value < 0 ? std::min(std::round(tip), bar.base - 1) : std::max(std::round(tip), bar.base + 1);
                    else if (m.cells)
                        tip = value < 0 ? std::floor(tip) : std::ceil(tip);

                    if (value < 0)
                        addText(tip - m.label_gap, y, formatChartNumber(value), Anchor::End, TextRole::Value, bar.series);
                    else
                        addText(tip + m.label_gap, y, formatChartNumber(value), Anchor::Start, TextRole::Value, bar.series);
                }

                scene.bars.push_back(std::move(bar));
            }
        }

        Float64 bottom = top + band * static_cast<Float64>(num_categories) - (m.cells ? group_gap : 0);
        scene.axes.push_back({.vertical = true, .position = base, .begin = top, .end = bottom, .ticks = {}, .grid = true});

        /// Where the longest bar ends, as it is drawn: the base line could have been moved to a whole cell,
        /// and a bar is at least one cell long if there are only the characters of ASCII.
        Float64 values_end = base + m.axis_thickness + length_of(std::max(max_value, 0.0));
        if (m.cells)
            values_end = std::max(std::ceil(values_end), base + m.axis_thickness + (max_value > 0 ? 1 : 0));

        scene.plot_left = values_left;
        scene.plot_top = top;
        scene.plot_right = values_end;
        scene.plot_bottom = bottom;
        scene.width = std::max(m.width, values_end + m.label_gap + positive_label_width + m.padding);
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

    /// The horizontal axis under the plot: the line, the ticks at the `positions` with their labels, and the name of X.
    /// A label that does not fit next to the previous one is omitted with its tick. Its second line, the date
    /// that begins at this tick, is not lost: it goes under the next tick that is shown, unless that one has its own.
    /// Returns the position below all of that.
    Float64 layoutHorizontalAxis(
        const VectorWithMemoryTracking<ChartTick> & ticks, const VectorWithMemoryTracking<Float64> & positions,
        Float64 plot_left, Float64 plot_right, Float64 plot_bottom, size_t label_lines, bool has_title)
    {
        ChartScene::Axis axis{
            .vertical = false, .position = plot_bottom, .begin = plot_left, .end = plot_right, .ticks = {}, .grid = true};
        Float64 labels_top = plot_bottom + m.axis_thickness + m.tick_length + m.axis_label_gap;
        Float64 leftmost = m.padding;
        /// A plot that is wider than what was requested makes the chart wider: see where the width of the scene is set.
        Float64 rightmost = std::max(m.width - m.padding, plot_right);
        Float64 previous_right = -std::numeric_limits<Float64>::infinity();
        const String * omitted_sublabel = nullptr;
        for (size_t i = 0; i < ticks.size(); ++i)
        {
            const auto & tick = ticks[i];
            Float64 x = positions[i];
            const String & sublabel = tick.sublabel.empty() && omitted_sublabel ? *omitted_sublabel : tick.sublabel;
            Float64 width = std::max(textWidth(tick.label), textWidth(sublabel));

            /// The place of the label is reserved by its widest line.
            Float64 left = std::clamp(x - width / 2, leftmost, std::max(leftmost, rightmost - width));
            if (left < previous_right + m.char_width)
            {
                if (!sublabel.empty())
                    omitted_sublabel = &sublabel;
                continue;
            }
            previous_right = left + width;
            omitted_sublabel = nullptr;

            axis.ticks.push_back(x);

            /// Every line is under the tick by itself, and it is moved inside the chart only if it does not fit.
            /// So a short time is under its tick even if the date under it is not.
            /// A line that is wider than the whole chart, as a time with microseconds is in a tiny image,
            /// begins at the left side, and the chart gets wider: a time that is cut is another time.
            auto add_line = [&](const String & line, Float64 y)
            {
                Float64 line_width = textWidth(line);
                if (x - line_width / 2 < leftmost || line_width > rightmost - leftmost)
                {
                    addText(leftmost, y, line, Anchor::Start, TextRole::Label);
                    x_labels_right = std::max(x_labels_right, leftmost + line_width);
                }
                else if (x + line_width / 2 > rightmost)
                    addText(rightmost, y, line, Anchor::End, TextRole::Label);
                else
                    addText(x, y, line, Anchor::Middle, TextRole::Label);
            };

            add_line(tick.label, labels_top);
            if (label_lines > 1)
                add_line(sublabel, labels_top + m.line_height);
        }
        scene.axes.push_back(std::move(axis));

        Float64 bottom = labels_top + m.line_height * static_cast<Float64>(label_lines);
        if (has_title)
        {
            auto max_characters = static_cast<size_t>(std::max((plot_right - plot_left) / m.char_width, 1.0));
            addText((plot_left + plot_right) / 2, bottom, truncate(data.x_name, max_characters), Anchor::Middle, TextRole::Label);
            bottom += m.line_height;
        }
        return bottom;
    }

    /// The lattice of the values of a coordinate of the points, if they are at the nodes of one.
    [[nodiscard]] std::optional<Lattice> findLatticeOfValues(bool vertical) const
    {
        UnorderedSetWithMemoryTracking<Float64> distinct;
        bool few = true;
        bool whole = true;
        Float64 min = std::numeric_limits<Float64>::infinity();
        Float64 max = -std::numeric_limits<Float64>::infinity();

        for (const auto & series : data.series)
        {
            for (Float64 value : vertical ? series.y : series.x)
            {
                if (few && distinct.insert(value).second && distinct.size() > MAX_LATTICE_SIZE)
                    few = false;
                whole = whole && value == std::floor(value);
                min = std::min(min, value);
                max = std::max(max, value);
            }
        }

        if (few)
        {
            VectorWithMemoryTracking<Float64> values(distinct.begin(), distinct.end());
            std::sort(values.begin(), values.end());
            if (auto lattice = findLattice(values))
                return lattice;
        }

        /// Many whole numbers, such as the times in seconds: they are at the multiples of their greatest common divisor.
        /// The times that are rounded to minutes in the query are at the multiples of 60, whatever their number is.
        if (whole && max > min && max - min < MAX_EXACT_WHOLE_NUMBER)
        {
            UInt64 divisor = 0;
            for (const auto & series : data.series)
                for (Float64 value : vertical ? series.y : series.x)
                    divisor = std::gcd(divisor, static_cast<UInt64>(value - min));

            auto step = static_cast<Float64>(divisor);
            return Lattice{.first = min, .step = step, .count = static_cast<size_t>((max - min) / step) + 1, .values = {}};
        }

        return {};
    }

    /// Divides an axis of a heatmap with the values from `min` to `max` into at most `max_count` bins,
    /// for which there is `available` space on the device. There can be more of them, up to `limit`,
    /// if otherwise the ticks would not be at the boundaries of the bins.
    [[nodiscard]] Bins chooseBins(
        Float64 min, Float64 max, const std::optional<Lattice> & lattice, const VectorWithMemoryTracking<ChartTick> & ticks,
        Float64 available, size_t max_count, size_t limit, Float64 unit) const
    {
        /// The size of a bin on the device is a whole number of cells or pixels, so that all the tiles are the same.
        auto size_of_bin = [&](Float64 count)
        {
            Float64 size = available / count;
            return size >= 1 ? std::floor(size + EPSILON) : size;
        };
        auto max_bins = static_cast<Float64>(max_count);
        const Lattice * nodes = lattice ? &*lattice : nullptr;

        /// A bin for every value, with the value in its middle.
        if (nodes && nodes->count <= max_count)
        {
            Float64 step = nodes->step > 0 ? nodes->step : unit;
            return {
                .min = nodes->first - step / 2, .width = step, .count = nodes->count,
                .size = size_of_bin(static_cast<Float64>(nodes->count)), .lattice = nodes};
        }

        /// There are more values than bins. If the values are at the nodes of a lattice, a bin is a whole number of its steps.
        Float64 node_step = 0;
        if (nodes)
        {
            node_step = nodes->step;
            min = nodes->first;
            max = nodes->first + node_step * static_cast<Float64>(nodes->count - 1);
        }

        /// A whole number of bins between the adjacent ticks, and the ticks at the boundaries of the bins.
        /// So the distance between the ticks is a whole number of bins, and a tick is at the first bin of its value.
        /// The checks are also false for NaN and for the infinity, if the range is lost in the precision of its values.
        VectorWithMemoryTracking<Float64> tick_values;
        tick_values.reserve(ticks.size());
        for (const auto & tick : ticks)
            tick_values.push_back(nodes ? nodes->toRegular(tick.value) : tick.value);

        Float64 step = uniformStep(tick_values);
        if (step > 0 && max > min)
        {
            const Float64 magnitude = std::max(std::abs(min), std::abs(max));

            /// Whether a bin is a whole number of the steps of the lattice is found out in whole numbers:
            /// the step of the ticks is that many steps of the lattice, and it is divided into that many bins.
            UInt64 nodes_in_tick_step = 0;
            if (nodes)
            {
                Float64 quotient = step / node_step;
                Float64 nearest = std::round(quotient);
                Float64 tolerance = std::min(quotient * lostShareOfUnit(magnitude, node_step), MAX_DEVIATION_FROM_LATTICE);
                if (nearest >= 1 && nearest < MAX_EXACT_WHOLE_NUMBER && std::abs(quotient - nearest) <= tolerance)
                    nodes_in_tick_step = static_cast<UInt64>(nearest);
            }

            Float64 origin = tick_values.front();
            Float64 bins_in_tick_step = std::floor(max_bins * step / (max - min));
            /// No bins for NaN: the range is lost in the precision of its values.
            size_t most_bins_in_step
                = std::isnan(bins_in_tick_step) ? 0 : static_cast<size_t>(std::clamp(bins_in_tick_step, 1.0, max_bins));
            for (size_t number_of_bins = most_bins_in_step; number_of_bins >= 1; --number_of_bins)
            {
                auto bins_in_step = static_cast<Float64>(number_of_bins);
                Float64 width = step / bins_in_step;
                if (nodes)
                {
                    Float64 steps_in_bin = width / node_step;
                    bool whole = nodes_in_tick_step && nodes_in_tick_step % number_of_bins == 0;
                    if (!whole && !(steps_in_bin >= MIN_STEPS_IN_BIN_TO_SPLIT_STEP))
                        continue;
                }

                Float64 tolerance = lostShareOfUnit(magnitude, width);
                Float64 first = std::floor((min - origin) / width + tolerance);
                Float64 last = std::floor((max - origin) / width + tolerance);
                Float64 count = last - first + 1;
                /// A bin between every pair of the adjacent ticks is the last resort.
                if (count >= 1 && count <= (bins_in_step > 1 ? max_bins : static_cast<Float64>(std::max(limit, max_count))))
                    return {
                        .min = origin + first * width, .width = width, .count = static_cast<size_t>(count),
                        .size = size_of_bin(count), .lattice = nodes};
            }
        }

        /// The ticks are at different distances from each other, as the beginnings of months are, or between the nodes
        /// of the lattice: the bins cannot follow them.
        if (nodes && static_cast<Float64>(nodes->count) < max_bins * MIN_STEPS_IN_BIN_TO_SPLIT_STEP)
        {
            Float64 nodes_in_bin = std::ceil(static_cast<Float64>(nodes->count) / max_bins);
            Float64 count = std::ceil(static_cast<Float64>(nodes->count) / nodes_in_bin);
            return {
                .min = min - node_step / 2, .width = node_step * nodes_in_bin, .count = static_cast<size_t>(count),
                .size = size_of_bin(count), .lattice = nodes};
        }

        if (!(max > min))
            return {.min = min - unit / 2, .width = unit, .count = 1, .size = size_of_bin(1), .lattice = nullptr};

        return {.min = min, .width = (max - min) / max_bins, .count = max_count, .size = size_of_bin(max_bins), .lattice = nodes};
    }

    /// A text for a bin of a heatmap: its boundaries, or its values if they are at the nodes of a lattice.
    template <typename Format>
    [[nodiscard]] String describeBin(const Bins & bins, size_t index, Format && format) const
    {
        Float64 begin = bins.min + bins.width * static_cast<Float64>(index);
        Float64 end = begin + bins.width;
        if (!bins.lattice)
            return fmt::format("{} – {}", format(begin), format(end));

        const auto & lattice = *bins.lattice;
        if (!(lattice.step > 0))
            return format(lattice.first);

        /// The nodes from the beginning of the bin to its end, not including the end.
        auto last_node = static_cast<Float64>(lattice.count - 1);
        Float64 tolerance = lostShareOfUnit(bins.magnitude(), lattice.step);
        Float64 first_in_bin = std::clamp(std::ceil((begin - lattice.first) / lattice.step - tolerance), 0.0, last_node);
        Float64 last_in_bin = std::clamp(std::ceil((end - lattice.first) / lattice.step - tolerance) - 1, first_in_bin, last_node);

        String res = format(lattice.valueOfNode(static_cast<size_t>(first_in_bin)));
        if (last_in_bin > first_in_bin)
            res = fmt::format("{} – {}", res, format(lattice.valueOfNode(static_cast<size_t>(last_in_bin))));
        return res;
    }

    /// A heatmap: the plot is divided into tiles, and the color of a tile shows how many points are in it,
    /// or what the sum of their values is. Along X there is a coordinate. Along Y there is another coordinate,
    /// or a row for every category, or nothing: then the heatmap is a single stripe.
    void layoutHeatmap(Float64 top)
    {
        const bool has_rows = data.has_y && data.y_kind == ChartAxisKind::Category;
        const bool has_y_axis = data.has_y && !has_rows;
        const size_t num_series = data.series.size();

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

        const Float64 left_edge = m.padding;
        const Float64 right_edge = m.width - m.padding;

        /// The name of what is along the vertical axis is above it.
        if (data.has_y && !data.y_name.empty())
        {
            auto max_characters = static_cast<size_t>(std::max((right_edge - left_edge) / m.char_width, 1.0));
            addText(left_edge, top, truncate(data.y_name, max_characters), Anchor::Start, TextRole::Label);
            top += m.line_height;
        }

        const bool has_x_title = data.x_kind == ChartAxisKind::Numeric && !data.x_name.empty();
        const Float64 x_label_characters = data.x_kind == ChartAxisKind::Time ? 12 : 8;
        Float64 x_unit = 1;
        if (data.x_kind == ChartAxisKind::Time)
            x_unit = data.x_has_time_of_day ? 3600 : SECONDS_PER_DAY;

        const auto x_lattice = findLatticeOfValues(false);
        std::optional<Lattice> y_lattice;
        if (has_y_axis)
            y_lattice = findLatticeOfValues(true);

        /// The names of the rows take at most 40% of the width.
        VectorWithMemoryTracking<String> row_labels;
        Float64 row_label_width = 0;
        if (has_rows)
        {
            auto max_label_characters = std::min(
                MAX_LABEL_WIDTH, static_cast<size_t>(std::max((right_edge - left_edge) * 0.4 / m.char_width, 1.0)));
            row_labels.reserve(data.y_categories.size());
            for (const auto & category : data.y_categories)
            {
                row_labels.push_back(truncate(category, max_label_characters));
                row_label_width = std::max(row_label_width, textWidth(row_labels.back()));
            }
        }
        const size_t num_stripes = has_rows ? data.y_categories.size() : 1;

        /// The width of the labels of the vertical axis defines the width of the plot, which defines the ticks of the
        /// horizontal axis, whose labels (one or two lines) define the height of the plot, which defines the ticks of the
        /// vertical axis. Start from the smallest margins and let them grow until they are enough.
        Float64 left_margin = left_edge;
        if (has_rows)
            left_margin += row_label_width + m.label_gap + m.axis_thickness;
        else if (has_y_axis)
            left_margin += m.char_width + m.label_gap + m.axis_thickness;
        size_t x_label_lines = 1;

        Float64 plot_left = 0;
        Bins x_bins;
        Bins y_bins;
        VectorWithMemoryTracking<ChartTick> x_ticks;
        VectorWithMemoryTracking<ChartTick> y_ticks;
        size_t num_tile_rows = 1;
        Float64 tile_height = 0;
        Float64 row_pitch = 0;

        for (size_t iteration = 0; iteration < 4; ++iteration)
        {
            plot_left = left_margin;
            Float64 available_width = std::max(right_edge - plot_left, 8 * m.char_width);

            /// A tile is not smaller than a cell, or than a pixel.
            auto x_bins_limit = std::clamp<size_t>(static_cast<size_t>(available_width), 1, MAX_LATTICE_SIZE);
            auto max_x_bins = static_cast<size_t>(available_width / m.tile_size);
            if (m.grid_size)
            {
                max_x_bins = m.grid_size;
                x_bins_limit = m.grid_size;
            }
            max_x_bins = std::clamp<size_t>(max_x_bins, 1, x_bins_limit);

            /// Not more ticks than there are tiles, or values.
            auto max_x_ticks = static_cast<size_t>(available_width / (x_label_characters * m.char_width));
            max_x_ticks = std::min(max_x_ticks, max_x_bins);
            if (x_lattice)
                max_x_ticks = std::min(max_x_ticks, x_lattice->count);

            x_ticks = data.x_kind == ChartAxisKind::Time
                ? makeTimeTicks(x_min, x_max, max_x_ticks, *data.time_zone, data.x_has_time_of_day)
                : makeNumericTicks(x_min, x_max, max_x_ticks);
            x_bins = chooseBins(x_min, x_max, x_lattice, x_ticks, available_width, max_x_bins, x_bins_limit, x_unit);

            size_t needed_x_label_lines = 1;
            for (const auto & tick : x_ticks)
                if (!tick.sublabel.empty())
                    needed_x_label_lines = 2;

            Float64 below = m.axis_thickness + m.tick_length + m.axis_label_gap
                + m.line_height * static_cast<Float64>(x_label_lines + has_x_title) + m.padding;
            Float64 available_height = std::max(m.height - top - below, 2 * m.line_height);

            Float64 needed_left_margin = left_margin;
            if (has_y_axis)
            {
                /// The tiles are about squares, if the device can draw them.
                auto y_bins_limit = std::clamp<size_t>(static_cast<size_t>(available_height), 1, MAX_LATTICE_SIZE);
                auto max_y_bins = static_cast<size_t>(available_height / (m.cells ? 1 : std::max(x_bins.size, m.tile_size / 8)));
                max_y_bins = std::clamp<size_t>(max_y_bins, 1, y_bins_limit);

                auto max_y_ticks = static_cast<size_t>(available_height / m.min_tick_spacing) + 1;
                max_y_ticks = std::min(max_y_ticks, max_y_bins);
                if (y_lattice)
                    max_y_ticks = std::min(max_y_ticks, y_lattice->count);

                y_ticks = makeNumericTicks(y_min, y_max, max_y_ticks);
                y_bins = chooseBins(y_min, y_max, y_lattice, y_ticks, available_height, max_y_bins, y_bins_limit, 1);
                num_tile_rows = y_bins.count;
                tile_height = y_bins.size;
                row_pitch = tile_height;

                Float64 y_label_width = 0;
                for (const auto & tick : y_ticks)
                    y_label_width = std::max(y_label_width, textWidth(tick.label));
                needed_left_margin = left_edge + y_label_width + m.label_gap + m.axis_thickness;
            }
            else
            {
                num_tile_rows = num_stripes;
                tile_height = has_rows ? m.stripe_thickness : m.single_stripe_thickness;
                if (!m.auto_height)
                {
                    /// Fit the stripes into the requested height.
                    Float64 pitch = (available_height + m.stripe_gap) / static_cast<Float64>(num_stripes);
                    tile_height = std::max(pitch - m.stripe_gap, 1.0);
                    if (m.cells)
                        tile_height = std::floor(tile_height);
                }
                row_pitch = tile_height + m.stripe_gap;
            }

            if (needed_left_margin <= left_margin && needed_x_label_lines <= x_label_lines)
                break;
            left_margin = std::max(left_margin, needed_left_margin);
            x_label_lines = std::max(x_label_lines, needed_x_label_lines);
        }

        const size_t num_columns = x_bins.count;
        const Float64 plot_right = plot_left + x_bins.length();
        const Float64 plot_bottom = top + row_pitch * static_cast<Float64>(num_tile_rows) - (has_y_axis ? 0 : m.stripe_gap);

        /// The sums of the values in the tiles.
        VectorWithMemoryTracking<Float64> sums(num_tile_rows * num_columns * num_series);
        for (size_t series_index = 0; series_index < num_series; ++series_index)
        {
            const auto & series = data.series[series_index];
            for (size_t i = 0; i < series.x.size(); ++i)
            {
                size_t column = x_bins.index(series.x[i]);
                size_t row = has_y_axis
                    ? num_tile_rows - 1 - y_bins.index(series.y[i])
                    : std::min(static_cast<size_t>(series.y[i]), num_tile_rows - 1);
                sums[(row * num_columns + column) * num_series + series_index] += series.weight.empty() ? 1 : series.weight[i];
            }
        }

        /// The sums of every series are shown relative to the largest of them.
        VectorWithMemoryTracking<Float64> largest(num_series);
        size_t num_filled_tiles = 0;
        for (size_t tile = 0; tile < num_tile_rows * num_columns; ++tile)
        {
            bool filled = false;
            for (size_t series_index = 0; series_index < num_series; ++series_index)
            {
                Float64 sum = sums[tile * num_series + series_index];
                largest[series_index] = std::max(largest[series_index], sum);
                filled |= sum > 0;
            }
            num_filled_tiles += filled;
        }

        ChartScene::Tiles tiles;
        tiles.left = plot_left;
        tiles.top = top;
        tiles.tile_width = x_bins.size;
        tiles.tile_height = tile_height;
        tiles.row_pitch = row_pitch;
        tiles.columns = num_columns;
        tiles.rows = num_tile_rows;
        tiles.num_series = num_series;
        tiles.shares.resize(sums.size());
        for (size_t i = 0; i < sums.size(); ++i)
        {
            Float64 share = sums[i] / largest[i % num_series];
            /// Also for NaN, if the series has only zeros.
            tiles.shares[i] = share > 0 ? static_cast<Float32>(std::min(share, 1.0)) : 0;
            /// A tile that has something is not shown as an empty one, however small its share is:
            /// the share can be less than the smallest number of its type, if another tile has so much more.
            if (sums[i] > 0 && !(tiles.shares[i] > 0))
                tiles.shares[i] = std::numeric_limits<Float32>::min();
        }

        if (m.tooltips && num_filled_tiles <= MAX_TILE_TOOLTIPS)
        {
            auto format_x = [&](Float64 value) { return formatX(value); };
            auto format_y = [](Float64 value) { return formatChartNumber(value); };

            tiles.tooltips.resize(num_tile_rows * num_columns);
            for (size_t row = 0; row < num_tile_rows; ++row)
            {
                String place_along_y;
                if (has_rows)
                    place_along_y = data.y_categories[row];
                else if (has_y_axis)
                    place_along_y = describeBin(y_bins, num_tile_rows - 1 - row, format_y);
                if (!place_along_y.empty() && !data.y_name.empty())
                    place_along_y = fmt::format("{}: {}", data.y_name, place_along_y);

                for (size_t column = 0; column < num_columns; ++column)
                {
                    size_t tile = row * num_columns + column;
                    String values;
                    for (size_t series_index = 0; series_index < num_series; ++series_index)
                    {
                        Float64 sum = sums[tile * num_series + series_index];
                        if (sum > 0)
                            values += fmt::format("\n{}: {}", data.series[series_index].name, formatChartNumber(sum));
                    }
                    if (values.empty())
                        continue;

                    String place = describeBin(x_bins, column, format_x);
                    if (!data.x_name.empty())
                        place = fmt::format("{}: {}", data.x_name, place);
                    if (!place_along_y.empty())
                        place = fmt::format("{}\n{}", place, place_along_y);

                    tiles.tooltips[tile] = place + values;
                }
            }
        }
        scene.tiles.push_back(std::move(tiles));

        /// The key of a single series: its colors, with zero and the largest sum at the ends.
        Float64 key_right = 0;
        if (key_name)
        {
            String largest_label = formatChartNumber(largest.front());
            Float64 key_width = textWidth("0") + m.label_gap + m.ramp_width + m.label_gap + textWidth(largest_label);

            /// The name is shortened to leave a place for the key after it, but not below eight characters.
            Float64 place_for_name = right_edge - left_edge - key_width - m.char_width;
            size_t max_name_characters = place_for_name > 0 ? static_cast<size_t>(place_for_name / m.char_width) : 0;
            String name = truncate(data.series.front().name, std::max<size_t>(max_name_characters, 8));

            Float64 x = scene.texts[*key_name].x + textWidth(name) + m.char_width;
            Float64 y = scene.texts[*key_name].y;
            scene.texts[*key_name].text = std::move(name);

            addText(x, y, "0", Anchor::Start, TextRole::Label);
            x += textWidth("0") + m.label_gap;
            scene.ramps.push_back({.x = x, .y = y, .width = m.ramp_width, .series = 0});
            x += m.ramp_width + m.label_gap;
            key_right = x + textWidth(largest_label);
            addText(x, y, std::move(largest_label), Anchor::Start, TextRole::Label);
        }

        /// The vertical axis.
        if (data.has_y)
        {
            ChartScene::Axis y_axis{
                .vertical = true, .position = plot_left - m.axis_thickness, .begin = top, .end = plot_bottom, .ticks = {}, .grid = false};
            Float64 labels_right = plot_left - m.axis_thickness - m.label_gap;

            if (has_rows)
            {
                /// If the rows are thinner than a line of text, not every one of them has place for a label.
                auto label_period = static_cast<size_t>(std::max(std::ceil(m.line_height / row_pitch), 1.0));
                for (size_t row = 0; row < num_stripes; row += label_period)
                {
                    Float64 y = top + row_pitch * static_cast<Float64>(row) + (tile_height - m.line_height) / 2;
                    addText(labels_right, m.cells ? std::floor(y + EPSILON) : y, row_labels[row], Anchor::End, TextRole::Label);
                }
            }
            else
            {
                Float64 previous_top = std::numeric_limits<Float64>::infinity();
                for (const auto & tick : y_ticks)
                {
                    Float64 y = plot_bottom - y_bins.position(tick.value);
                    Float64 label_top = y - m.line_height / 2;
                    if (m.cells)
                    {
                        /// The tick is at the line of the bin of its value: the one above the boundary.
                        label_top = std::clamp(std::ceil(y - EPSILON) - 1, top, plot_bottom - 1);
                        y = label_top + 0.5;
                    }

                    /// The ticks go from the bottom to the top. A label that does not fit above the previous one is omitted.
                    if (label_top + m.line_height > previous_top + EPSILON)
                        continue;
                    previous_top = label_top;

                    y_axis.ticks.push_back(y);
                    addText(labels_right, label_top, tick.label, Anchor::End, TextRole::Label);
                }
            }
            scene.axes.push_back(std::move(y_axis));
        }

        /// The horizontal axis.
        VectorWithMemoryTracking<Float64> x_tick_positions;
        x_tick_positions.reserve(x_ticks.size());
        for (const auto & tick : x_ticks)
            x_tick_positions.push_back(plot_left + x_bins.position(tick.value));
        Float64 bottom = layoutHorizontalAxis(x_ticks, x_tick_positions, plot_left, plot_right, plot_bottom, x_label_lines, has_x_title);

        scene.plot_left = plot_left;
        scene.plot_top = top;
        scene.plot_right = plot_right;
        scene.plot_bottom = plot_bottom;
        /// The key of the colors has a fixed width, and the largest sum at its end is written in full.
        /// If the requested width is not enough for them after a short name, the chart gets wider:
        /// a key that is cut says nothing, and a number that is cut is another number.
        scene.width = std::max({m.width, plot_right + m.padding, key_right + m.padding, x_labels_right + m.padding});
        scene.height = bottom + m.padding;
    }

    /// The key shows the bands in order of value, with zero between the two signs.
    Float64 layoutBandKey(Float64 top, Float64 magnitude, bool negative, bool positive)
    {
        Float64 x = m.padding;
        auto label = [&](Float64 value)
        {
            String text = formatChartNumber(value);
            addText(x, top, text, Anchor::Start, TextRole::Label);
            x += textWidth(text);
        };
        auto samples = [&](bool below_zero)
        {
            x += m.label_gap;
            Float64 size = m.legend_key_width - m.label_gap;
            Float64 y = top + (m.line_height - size) / 2;
            for (size_t i = 0; i < ChartBandColors::count; ++i)
            {
                scene.bands.push_back({
                    .series = {}, .negative = below_zero, .level = below_zero ? ChartBandColors::count - 1 - i : i,
                    .base = y + size, .points = {{x, y}, {x + size, y}}});
                x += size;
            }
            x += m.label_gap;
        };

        if (negative)
        {
            label(-magnitude);
            samples(true);
        }
        label(0);
        if (positive)
        {
            samples(false);
            label(magnitude);
        }
        scene.width = std::max(scene.width, x + m.padding);
        return top + m.line_height + m.caption_gap;
    }

    /// The heights of the points are signed numbers of bands. Cut the area between the line and zero
    /// into bands of unit height, reflect the negative ones and draw them all on the same baseline.
    void layoutBands(const ChartScene::Polyline & line, Float64 base, Float64 height)
    {
        for (bool negative : {false, true})
        {
            for (size_t level = 0; level < ChartBandColors::count; ++level)
            {
                Band band{.series = line.series, .negative = negative, .level = level, .base = base, .points = {}};
                auto add = [&](Float64 x, Float64 y)
                {
                    /// Keep just the ends of a run along an edge of the band.
                    Float64 position = base - height * std::clamp(y, 0.0, 1.0);
                    auto & points = band.points;
                    if (points.size() >= 2 && points.back().y == position && points[points.size() - 2].y == position)
                        points.back().x = x;
                    else
                        points.push_back({x, position});
                };
                auto offset = [&](Float64 y) { return (negative ? -y : y) - static_cast<Float64>(level); };
                Float64 previous = offset(line.points.front().y);
                add(line.points.front().x, previous);
                bool visible = previous > 0;
                for (size_t i = 1; i < line.points.size(); ++i)
                {
                    const auto & point = line.points[i];
                    Float64 current = offset(point.y);
                    /// Clamping just the ends of a segment would move the crossings of the band edges.
                    for (Float64 edge : {0.0, 1.0})
                    {
                        Float64 boundary = current > previous ? edge : 1 - edge;
                        if ((previous < boundary && current > boundary) || (previous > boundary && current < boundary))
                            add(std::lerp(line.points[i - 1].x, point.x, (boundary - previous) / (current - previous)), boundary);
                    }
                    add(point.x, current);
                    visible = visible || current > 0;
                    previous = current;
                }
                if (!visible)
                    break;
                scene.bands.push_back(std::move(band));
            }
        }
    }

    /// Break a line at gaps in X before thinning it or filling the area under it.
    void layoutLine(size_t series_index, const VectorWithMemoryTracking<ChartScene::Point> & points, Float64 base, Float64 row_height)
    {
        const auto & series = data.series[series_index];
        const bool horizon = data.type == ChartType::Horizon;

        /// A line of a single point is a point.
        if (!horizon && series.x.size() == 1)
        {
            scene.dots.push_back({
                .series = series_index, .x = points[0].x, .y = points[0].y,
                .visible = true, .tooltip = makeTooltip(series, 0)});
            return;
        }

        /// The points of the line show their values when pointed at.
        if (with_tooltips)
            for (size_t i = 0; i < series.x.size(); ++i)
            {
                Float64 y = points[i].y;
                if (horizon)
                {
                    Float64 value = std::abs(y);
                    y = base - row_height * (value - std::max(std::ceil(value) - 1, 0.0));
                }
                scene.dots.push_back({
                    .series = series_index, .x = points[i].x, .y = y,
                    .visible = false, .tooltip = makeTooltip(series, i)});
            }

        /// The line is not drawn across the gaps along X. A piece of a single point is a point.
        auto gaps = findGaps(series.x);
        gaps.push_back(series.x.size());
        /// The length along X of the pieces of the line, and the number of the distances between their adjacent points.
        Float64 drawn_length = 0;
        size_t drawn_steps = 0;
        size_t begin = 0;
        for (size_t end : gaps)
        {
            /// Its tooltip is of the invisible point above.
            if (end - begin == 1 && !horizon)
                scene.dots.push_back({.series = series_index, .x = points[begin].x, .y = points[begin].y, .visible = true, .tooltip = {}});
            else
            {
                drawn_length += points[end - 1].x - points[begin].x;
                drawn_steps += end - begin - 1;

                ChartScene::Polyline polyline;
                polyline.series = series_index;
                polyline.points.assign(points.begin() + begin, points.begin() + end);
                /// Lines in text are drawn with pairs of dots per cell. A band has one height per cell.
                if (!m.cells || horizon)
                    decimate(polyline.points, scene.plot_right - scene.plot_left);
                if (horizon)
                {
                    /// An isolated observation needs a width for its area to be visible. If several
                    /// observations coincide, keep the one farthest from zero.
                    if (polyline.points.front().x == polyline.points.back().x)
                    {
                        auto peak = std::ranges::max_element(polyline.points, {}, [](const auto & point) { return std::abs(point.y); });
                        Float64 x = m.cells ? std::floor(peak->x) : std::clamp(peak->x - 0.5, scene.plot_left, scene.plot_right - 1);
                        polyline.points = {{x, peak->y}, {x + 1, peak->y}};
                    }
                    layoutBands(polyline, base, row_height);
                }
                else
                    scene.polylines.push_back(std::move(polyline));
            }
            begin = end;
        }

        /// The gaps do not count: nothing is drawn there, so a wide gap does not make the pieces of the line less dense.
        if (drawn_steps)
            scene.line_point_spacing = std::min(scene.line_point_spacing, drawn_length / static_cast<Float64>(drawn_steps));
    }

    /// Lines, points and vertical bars share the horizontal axis. Sparklines and horizon charts
    /// have a row for every series in place of the vertical scale.
    void layoutCartesian(Float64 top, size_t num_points)
    {
        const bool bars = data.type == ChartType::Bar;
        const bool scatter = data.type == ChartType::Scatter;
        const bool rows = chartHasSeriesRows(data.type);
        const bool horizon = data.type == ChartType::Horizon;
        const bool single_sparkline = data.type == ChartType::Sparkline && data.series.size() == 1;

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

        const Float64 magnitude = std::max(std::abs(y_min), std::abs(y_max));
        if (horizon)
            top = layoutBandKey(top, magnitude, y_min < 0, y_max > 0);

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

        VectorWithMemoryTracking<String> row_labels;
        if (rows)
        {
            auto max_characters = std::min(
                MAX_LABEL_WIDTH, static_cast<size_t>(std::max((m.width - 2 * m.padding) * 0.4 / m.char_width, 1.0)));
            for (const auto & series : data.series)
            {
                row_labels.push_back(truncate(series.name, max_characters));
                left_margin = std::max(left_margin, m.padding + textWidth(row_labels.back()) + m.label_gap + m.axis_thickness);
            }
        }
        Float64 row_gap = m.cells ? 0 : m.label_gap;
        Float64 row_height = 0;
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
            if (rows)
            {
                if (single_sparkline)
                    below = m.padding;
                auto count = static_cast<Float64>(data.series.size());
                /// Leave a blank line between filled rows if the requested height allows two lines per row.
                if (m.cells && horizon && !m.auto_height)
                    row_gap = m.height - top - below >= 3 * count - 1 ? 1 : 0;
                if (m.auto_height)
                    row_height = m.cells && !horizon ? 1 : 2 * m.line_height;
                else
                    row_height = std::max((m.height - top - below + row_gap) / count - row_gap, m.line_height);
                if (m.cells)
                    row_height = std::floor(row_height);
                plot_bottom = top + count * (row_height + row_gap) - row_gap;
            }
            else
            {
                /// At least two ticks with their labels, and three if the values are of both signs: see `chooseLinearScale`.
                /// If the requested height is not enough for that, the chart gets higher.
                Float64 usable = std::max(m.height - top - below, 2 * m.line_height) - (centered ? 1 : 0);
                y_scale = chooseLinearScale(y_min, y_max, static_cast<size_t>(usable / m.min_tick_spacing) + 1);
                y_spacing = usable / static_cast<Float64>(y_scale.count - 1);
                if (m.cells)
                    y_spacing = std::max(std::floor(y_spacing), 1.0);
                plot_bottom = top + y_spacing * static_cast<Float64>(y_scale.count - 1) + (centered ? 1 : 0);
                y_ticks = makeLinearTicks(y_scale);
            }

            auto max_x_ticks = static_cast<size_t>((plot_right - plot_left) / (x_label_characters * m.char_width));
            x_domain_min = x_min;
            x_domain_max = x_max;
            if (single_sparkline)
                break;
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
                            .label = truncate(data.categories[i], MAX_TICK_LABEL_WIDTH),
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

        /// The bars of a value of X, as thin as they can be, with the gaps between them. They have to be inside the plot:
        /// if the requested width is not enough for them, the chart gets wider.
        const Float64 min_bar_thickness = m.cells ? 1 : 0.5;
        if (bars)
        {
            auto num_series = static_cast<Float64>(data.series.size());
            plot_right = std::max(plot_right, plot_left + min_bar_thickness * num_series + m.bar_gap * (num_series - 1));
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
        ChartScene::Axis y_axis{
            .vertical = true, .position = plot_left - m.axis_thickness, .begin = top, .end = plot_bottom, .ticks = {}, .grid = true};
        for (const auto & tick : y_ticks)
        {
            Float64 y = map_y(tick.value);
            y_axis.ticks.push_back(y);
            addText(
                plot_left - m.axis_thickness - m.label_gap, m.cells ? std::floor(y) : y - m.line_height / 2,
                tick.label, Anchor::End, TextRole::Label);
        }
        if (!rows || m.cells)
            scene.axes.push_back(std::move(y_axis));

        /// The horizontal axis.
        VectorWithMemoryTracking<Float64> x_tick_positions;
        x_tick_positions.reserve(x_ticks.size());
        for (size_t i = 0; i < x_ticks.size(); ++i)
        {
            /// The ticks that are at the same distance from each other are at the same number of cells from each other,
            /// whatever the rounding of their positions is.
            x_tick_positions.push_back(tick_distance > 0
                ? map_x(x_ticks.front().value) + tick_distance * static_cast<Float64>(i)
                : map_x(x_ticks[i].value));
        }
        Float64 bottom = single_sparkline ? plot_bottom
            : layoutHorizontalAxis(x_ticks, x_tick_positions, plot_left, plot_right, plot_bottom, x_label_lines, has_x_title);

        scene.plot_left = plot_left;
        scene.plot_top = top;
        scene.plot_right = plot_right;
        scene.plot_bottom = plot_bottom;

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
                thickness = std::clamp(std::floor(slot_width * BAR_GROUP_SHARE / num_series), min_bar_thickness, m.max_bar_thickness);
            else
                thickness = std::clamp(
                    (slot_width * BAR_GROUP_SHARE - m.bar_gap * (num_series - 1)) / num_series, min_bar_thickness, m.max_bar_thickness);

            Float64 group_width = thickness * num_series + m.bar_gap * (num_series - 1);
            Float64 base = map_y(0);

            for (size_t series_index = 0; series_index < data.series.size(); ++series_index)
            {
                const auto & series = data.series[series_index];
                for (size_t i = 0; i < series.x.size(); ++i)
                {
                    Float64 group_left = map_x(series.x[i]) - group_width / 2;
                    if (m.cells)
                        group_left = std::round(group_left);
                    /// The bars that cannot be thinner can take more than the place of their value of X. They stay inside the plot.
                    group_left = std::clamp(group_left, plot_left, std::max(plot_right - group_width, plot_left));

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
                Float64 row_top = top + (row_height + row_gap) * static_cast<Float64>(series_index);
                if (rows)
                    addText(plot_left - m.axis_thickness - m.label_gap, row_top + (row_height - m.line_height) / 2,
                        row_labels[series_index], Anchor::End, TextRole::Label, series_index);
                if (series.x.empty())
                    continue;

                /// A sparkline uses the range of its own row. A horizon chart uses the same band height in every row.
                std::ranges::minmax_result<Float64> range{};
                if (data.type == ChartType::Sparkline)
                    range = std::ranges::minmax(series.y);
                auto ordinate = [&](Float64 y)
                {
                    if (horizon)
                        return magnitude > 0 ? y / magnitude * ChartBandColors::count : 0.0;
                    if (!rows)
                        return map_y(y);
                    Float64 share = range.min == range.max ? 0.5 : shareOfRange(y, range.min, range.max);
                    Float64 inset = m.cells ? 0.125 : 0;
                    return row_top + inset + (1 - share) * (row_height - 2 * inset);
                };
                Float64 base = row_top + row_height;
                VectorWithMemoryTracking<ChartScene::Point> points;
                points.reserve(series.x.size());
                for (size_t i = 0; i < series.x.size(); ++i)
                    points.push_back({.x = map_x(series.x[i]), .y = ordinate(series.y[i])});

                layoutLine(series_index, points, base, row_height);
            }
        }

        scene.width = std::max({scene.width, plot_right + m.padding, x_labels_right + m.padding});
        scene.height = bottom + m.padding;
    }
};

}


ChartScene layoutChart(const ChartData & data, const ChartMetrics & metrics)
{
    return Layout(data, metrics).run();
}

}
