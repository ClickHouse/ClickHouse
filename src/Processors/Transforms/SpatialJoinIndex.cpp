#include <Processors/Transforms/SpatialJoinIndex.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
#include <Interpreters/castColumn.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/RadixSort.h>
#include <Common/ThreadPool.h>
#include <Common/assert_cast.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstring>
#include <optional>

namespace CurrentMetrics
{
    extern const Metric SpatialJoinThreads;
    extern const Metric SpatialJoinThreadsActive;
    extern const Metric SpatialJoinThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The boxes are enlarged by this fraction of the largest coordinate. The predicates compare coordinates with a relative
/// tolerance of a few `epsilon`; a larger value only adds candidates for the exact check.
constexpr Float64 BOX_PADDING = 4096 * std::numeric_limits<Float64>::epsilon();

constexpr SpatialBox UNBOUNDED_BOX{
    -std::numeric_limits<Float64>::infinity(), -std::numeric_limits<Float64>::infinity(),
    std::numeric_limits<Float64>::infinity(), std::numeric_limits<Float64>::infinity()};

struct NativeGeometryType
{
    /// 0 for a point, 1 for a ring, 2 for a polygon, 3 for a multipolygon.
    size_t array_depth = 0;
    bool is_areal = true;
    bool has_float64_coordinates = false;
};

std::optional<NativeGeometryType> tryGetNativeGeometryType(const DataTypePtr & type)
{
    NativeGeometryType result;
    /// These have the same structure as `Ring` and `Polygon`, and only the name tells them apart.
    if (const auto * custom_name = type->getCustomName())
    {
        const auto name = custom_name->getName();
        result.is_areal = name != "LineString" && name != "MultiLineString" && name != "MultiPoint";
    }

    const IDataType * current = type.get();
    while (const auto * array = typeid_cast<const DataTypeArray *>(current))
    {
        ++result.array_depth;
        current = array->getNestedType().get();
    }

    const auto * tuple = typeid_cast<const DataTypeTuple *>(current);
    if (result.array_depth > 3 || !tuple || tuple->getElements().size() != 2)
        return {};

    const auto & elements = tuple->getElements();
    if (!isNativeNumber(elements[0]) || !isNativeNumber(elements[1]))
        return {};

    result.is_areal &= result.array_depth != 0;
    result.has_float64_coordinates = WhichDataType(elements[0]).isFloat64() && WhichDataType(elements[1]).isFloat64();
    return result;
}

SpatialBox enlarge(SpatialBox box)
{
    const Float64 magnitude = std::max({1.0, std::abs(box.min_x), std::abs(box.min_y), std::abs(box.max_x), std::abs(box.max_y)});
    const Float64 padding = magnitude * BOX_PADDING;
    return {box.min_x - padding, box.min_y - padding, box.max_x + padding, box.max_y + padding};
}

/// The position of a cell along the Hilbert curve over a grid of 2^16 x 2^16 cells.
UInt32 hilbertIndex(UInt32 x, UInt32 y)
{
    UInt32 result = 0;
    for (UInt32 side = 1U << 15; side != 0; side >>= 1)
    {
        const UInt32 right = (x & side) != 0;
        const UInt32 upper = (y & side) != 0;
        result += side * side * ((3 * right) ^ upper);
        if (!upper)
        {
            if (right)
            {
                x = 0xFFFF - x;
                y = 0xFFFF - y;
            }
            std::swap(x, y);
        }
    }
    return result;
}

UInt32 gridCoordinate(Float64 min, Float64 max, Float64 origin, Float64 scale)
{
    const Float64 position = ((min / 2 + max / 2) - origin) * scale;
    /// The order of the entries affects only the speed, so a box that has no center can take any place. The comparison is
    /// false for NaN.
    return position > 0 ? static_cast<UInt32>(std::min(position, 65535.0)) : 0;
}

/// The index is built by one thread for every so many rows. Fewer rows are not worth starting a thread.
constexpr size_t MIN_ROWS_PER_THREAD = 64 * 1024;
/// More ranges than threads even out the work, and a smaller range is faster to sort.
constexpr size_t RANGES_PER_THREAD = 4;
constexpr size_t SAMPLES_PER_RANGE = 64;
constexpr size_t NODES_PER_TASK = 4096;

/// Calls `callback` with the number of a task and the number of a thread for all tasks. Uses one thread if there is no pool.
template <typename Callback>
void runInParallel(std::optional<ThreadPool> & pool, size_t num_threads, size_t num_tasks, Callback && callback)
{
    std::atomic<size_t> next_task = 0;
    auto run_tasks = [&](size_t thread)
    {
        for (size_t task = next_task.fetch_add(1, std::memory_order_relaxed); task < num_tasks;
             task = next_task.fetch_add(1, std::memory_order_relaxed))
            callback(task, thread);
    };

    if (!pool || num_tasks <= 1)
    {
        run_tasks(0);
        return;
    }

    /// Declared last, so that it joins the threads before what they use is destroyed.
    ThreadPoolCallbackRunnerLocal<void> runner(*pool, ThreadName::SPATIAL_JOIN);
    for (size_t thread = 0; thread < std::min(num_threads, num_tasks); ++thread)
        runner.enqueueAndKeepTrack([&run_tasks, thread] { run_tasks(thread); });
    runner.waitForAllToFinishAndRethrowFirstError();
}

}

bool isIndexableSpatialPredicate(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base || !node.function_base->isSpatialPredicate()
        || node.children.size() != 2)
        return false;

    const auto left = tryGetNativeGeometryType(node.children[0]->result_type);
    const auto right = tryGetNativeGeometryType(node.children[1]->result_type);
    if (!left || !right)
        return false;

    const auto name = node.function_base->getName();
    if (name == "pointInPolygon")
        return left->array_depth == 0 && right->is_areal;

    /// These read only `Float64` coordinates and are defined only for areal geometries.
    if (name == "polygonsIntersectCartesian" || name == "polygonsWithinCartesian")
        return left->is_areal && left->has_float64_coordinates && right->is_areal && right->has_float64_coordinates;

    /// A user-defined function has checked the types of its arguments already.
    return true;
}

bool canMatchGeometryWithoutBox(const ActionsDAG::Node & node)
{
    const auto name = node.function_base->getName();
    return name != "pointInPolygon" && name != "polygonsIntersectCartesian" && name != "polygonsWithinCartesian";
}

void SpatialBox::extend(const SpatialBox & other)
{
    min_x = std::min(min_x, other.min_x);
    min_y = std::min(min_y, other.min_y);
    max_x = std::max(max_x, other.max_x);
    max_y = std::max(max_y, other.max_y);
}

SpatialBoxReader::SpatialBoxReader(const ColumnPtr & column, const DataTypePtr & type, const SpatialKeyColumn & key_)
    : key(key_)
    , full_column(recursiveRemoveSparse(column->convertToFullIfWrapped()))
{
    const IColumn * current = full_column.get();
    const IDataType * current_type = type.get();
    while (const auto * array = typeid_cast<const ColumnArray *>(current))
    {
        levels.push_back(array);
        current = &array->getData();
        current_type = assert_cast<const DataTypeArray &>(*current_type).getNestedType().get();
    }

    const auto * tuple = typeid_cast<const ColumnTuple *>(current);
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(current_type);
    if (!tuple || !tuple_type || tuple->tupleSize() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot compute bounding boxes for a column of type {}", type->getName());

    x_column = {tuple->getColumnPtr(0), tuple_type->getElement(0), ""};
    y_column = {tuple->getColumnPtr(1), tuple_type->getElement(1), ""};
}

void SpatialBoxReader::read(size_t begin, size_t end, SpatialBoxes & boxes) const
{
    boxes.clear();
    boxes.reserve(end - begin);

    /// The first point of the element `row` of the outermost level.
    auto first_point = [&](size_t row)
    {
        for (const auto * array : levels)
            row = array->getOffsets()[static_cast<ssize_t>(row) - 1];
        return row;
    };

    size_t point_begin = first_point(begin);

    /// The predicates compare the coordinates as `Float64` whatever their type is. Only the coordinates of these rows are
    /// converted, because the column can be shared by many readers that read other rows.
    const size_t first_converted_point = point_begin;
    const size_t num_points = first_point(end) - point_begin;
    auto get_coordinates = [&](const ColumnWithTypeAndName & coordinates)
    {
        ColumnWithTypeAndName slice{coordinates.column->cut(first_converted_point, num_points), coordinates.type, coordinates.name};
        return castColumn(slice, make_intrusive<DataTypeFloat64>())->convertToFullColumnIfConst();
    };
    const bool is_float64
        = typeid_cast<const ColumnFloat64 *>(x_column.column.get()) && typeid_cast<const ColumnFloat64 *>(y_column.column.get());
    const ColumnPtr x_float64 = is_float64 ? x_column.column : get_coordinates(x_column);
    const ColumnPtr y_float64 = is_float64 ? y_column.column : get_coordinates(y_column);
    const auto & x = assert_cast<const ColumnFloat64 &>(*x_float64).getData();
    const auto & y = assert_cast<const ColumnFloat64 &>(*y_float64).getData();
    const size_t point_offset = is_float64 ? 0 : first_converted_point;

    for (size_t row = begin; row < end; ++row)
    {
        const size_t point_end = first_point(row + 1);

        SpatialBox box;
        bool is_finite = true;
        for (size_t i = point_begin - point_offset; i < point_end - point_offset; ++i)
        {
            is_finite &= std::isfinite(x[i]) && std::isfinite(y[i]);
            box.extend({x[i], y[i], x[i], y[i]});
        }

        const bool has_points = point_begin != point_end;
        if (has_points && is_finite)
            boxes.push_back(enlarge(box));
        else if (key.can_match_without_box || (has_points && !levels.empty()))
            boxes.push_back(UNBOUNDED_BOX);
        else
            boxes.emplace_back();
        point_begin = point_end;
    }
}

SpatialJoinIndex::SpatialJoinIndex(std::span<const SpatialBoxes> boxes, size_t max_threads)
{
    VectorWithMemoryTracking<size_t> part_offsets;
    part_offsets.reserve(boxes.size());
    size_t total_rows = 0;
    for (const auto & part : boxes)
    {
        part_offsets.push_back(total_rows);
        total_rows += part.size();
    }

    if (total_rows > MAX_ROWS)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many rows for a spatial join index: {}", total_rows);

    const size_t num_threads = std::clamp<size_t>(total_rows / MIN_ROWS_PER_THREAD, 1, std::max<size_t>(max_threads, 1));
    std::optional<ThreadPool> pool;
    if (num_threads > 1)
        pool.emplace(
            CurrentMetrics::SpatialJoinThreads,
            CurrentMetrics::SpatialJoinThreadsActive,
            CurrentMetrics::SpatialJoinThreadsScheduled,
            num_threads);

    VectorWithMemoryTracking<SpatialBox> thread_extents(num_threads);
    runInParallel(pool, num_threads, boxes.size(), [&](size_t part, size_t thread)
    {
        SpatialBox part_extent;
        for (const auto & box : boxes[part])
            if (std::isfinite(box.min_x) && std::isfinite(box.min_y) && std::isfinite(box.max_x) && std::isfinite(box.max_y))
                part_extent.extend(box);
        thread_extents[thread].extend(part_extent);
    });
    SpatialBox extent;
    for (const auto & thread_extent : thread_extents)
        extent.extend(thread_extent);

    auto get_scale = [](Float64 min, Float64 max)
    {
        const Float64 size = max - min;
        return size > 0 && std::isfinite(size) ? 65535.0 / size : 0.0;
    };
    const Float64 scale_x = get_scale(extent.min_x, extent.max_x);
    const Float64 scale_y = get_scale(extent.min_y, extent.max_y);

    /// The position along the curve in the high half, the number of the row in the low half.
    auto get_key = [&](const SpatialBox & box, size_t row)
    {
        const UInt32 position = hilbertIndex(
            gridCoordinate(box.min_x, box.max_x, extent.min_x, scale_x),
            gridCoordinate(box.min_y, box.max_y, extent.min_y, scale_y));
        return (static_cast<UInt64>(position) << 32) | row;
    };

    /// Every range of the keys is sorted on its own. The bounds of the ranges come from a sample. All keys are different, so
    /// the ranges have similar sizes even if most of the boxes are in one place.
    const size_t num_ranges = num_threads == 1 ? 1 : num_threads * RANGES_PER_THREAD;
    PaddedPODArray<UInt64> range_bounds;
    if (num_ranges > 1)
    {
        const size_t sample_step = std::max<size_t>(1, total_rows / (num_ranges * SAMPLES_PER_RANGE));
        PaddedPODArray<UInt64> sample;
        for (size_t part = 0, row = 0; part < boxes.size(); ++part)
            for (; row < part_offsets[part] + boxes[part].size(); row += sample_step)
                if (const auto & box = boxes[part][row - part_offsets[part]]; !box.empty())
                    sample.push_back(get_key(box, row));
        std::ranges::sort(sample);
        for (size_t range = 1; range < num_ranges && !sample.empty(); ++range)
            range_bounds.push_back(sample[range * sample.size() / num_ranges]);
    }

    VectorWithMemoryTracking<VectorWithMemoryTracking<PaddedPODArray<UInt64>>> thread_keys(num_threads);
    for (auto & keys : thread_keys)
        keys.resize(num_ranges);
    runInParallel(pool, num_threads, boxes.size(), [&](size_t part, size_t thread)
    {
        for (size_t i = 0; i < boxes[part].size(); ++i)
        {
            const auto & box = boxes[part][i];
            if (box.empty())
                continue;
            const UInt64 key = get_key(box, part_offsets[part] + i);
            const size_t range = std::ranges::upper_bound(range_bounds, key) - range_bounds.begin();
            thread_keys[thread][range].push_back(key);
        }
    });

    VectorWithMemoryTracking<size_t> range_offsets(num_ranges + 1, 0);
    for (size_t range = 0; range < num_ranges; ++range)
    {
        range_offsets[range + 1] = range_offsets[range];
        for (const auto & keys : thread_keys)
            range_offsets[range + 1] += keys[range].size();
    }

    const size_t num_leaves = range_offsets.back();
    if (num_leaves == 0)
        return;

    leaves.resize_exact(num_leaves);
    leaf_rows.resize_exact(num_leaves);
    runInParallel(pool, num_threads, num_ranges, [&](size_t range, size_t)
    {
        PaddedPODArray<UInt64> range_keys;
        range_keys.reserve_exact(range_offsets[range + 1] - range_offsets[range]);
        for (auto & keys : thread_keys)
        {
            range_keys.insert(keys[range].begin(), keys[range].end());
            keys[range] = {};
        }
        RadixSort<RadixSortUIntTraits<UInt64>>::executeLSD(range_keys.data(), range_keys.size());

        for (size_t i = 0; i < range_keys.size(); ++i)
        {
            const auto row = static_cast<UInt32>(range_keys[i]);
            const size_t part = std::ranges::upper_bound(part_offsets, row) - part_offsets.begin() - 1;
            leaves[range_offsets[range] + i] = boxes[part][row - part_offsets[part]];
            leaf_rows[range_offsets[range] + i] = row;
        }
    });

    level_offsets.push_back(0);
    for (size_t num_children = num_leaves; num_children > 1 || level_offsets.size() == 1;)
    {
        num_children = (num_children + NODE_SIZE - 1) / NODE_SIZE;
        level_offsets.push_back(level_offsets.back() + num_children);
    }

    nodes.resize_exact(level_offsets.back());
    for (size_t level = 0; level + 1 < level_offsets.size(); ++level)
    {
        const auto & children = level == 0 ? leaves : nodes;
        const size_t children_begin = level == 0 ? 0 : level_offsets[level - 1];
        const size_t children_end = level == 0 ? num_leaves : level_offsets[level];
        const size_t num_nodes = levelSize(level);
        runInParallel(pool, num_threads, (num_nodes + NODES_PER_TASK - 1) / NODES_PER_TASK, [&](size_t task, size_t)
        {
            for (size_t node = task * NODES_PER_TASK; node < std::min((task + 1) * NODES_PER_TASK, num_nodes); ++node)
            {
                SpatialBox box;
                const size_t begin = children_begin + node * NODE_SIZE;
                for (size_t child = begin; child < std::min(begin + NODE_SIZE, children_end); ++child)
                    box.extend(children[child]);
                nodes[level_offsets[level] + node] = box;
            }
        });
    }

    if (num_leaves <= MAX_LEAVES_WITH_GRID)
        buildGrid();
}

SpatialJoinIndex::GridRange SpatialJoinIndex::getGridRange(const SpatialBox & box) const
{
    /// Monotonic, so the ranges of two boxes that intersect overlap.
    auto get_cell = [](Float64 value, Float64 origin, Float64 scale)
    {
        return static_cast<UInt32>(static_cast<Int32>(std::clamp((value - origin) * scale, 0.0, static_cast<Float64>(GRID_SIZE - 1))));
    };
    const auto & extent = nodes.back();
    return {
        get_cell(box.min_x, extent.min_x, grid_scale_x),
        get_cell(box.max_x, extent.min_x, grid_scale_x),
        get_cell(box.min_y, extent.min_y, grid_scale_y),
        get_cell(box.max_y, extent.min_y, grid_scale_y)};
}

void SpatialJoinIndex::buildGrid()
{
    const auto & extent = nodes.back();
    const Float64 size_x = extent.max_x - extent.min_x;
    const Float64 size_y = extent.max_y - extent.min_y;
    grid_scale_x = GRID_SIZE / size_x;
    grid_scale_y = GRID_SIZE / size_y;
    /// There is an unbounded box, or all boxes are on one line, or the numbers are out of range.
    if (!std::isfinite(size_x) || !std::isfinite(size_y) || !std::isfinite(grid_scale_x) || !std::isfinite(grid_scale_y)
        || grid_scale_x <= 0 || grid_scale_y <= 0)
        return;

    grid.resize_fill(GRID_SIZE * GRID_SIZE / 64, 0);
    for (const auto & leaf : leaves)
    {
        const auto range = getGridRange(leaf);
        for (size_t y = range.min_y; y <= range.max_y; ++y)
        {
            const size_t begin = y * GRID_SIZE + range.min_x;
            const size_t end = y * GRID_SIZE + range.max_x;
            const UInt64 first_mask = ~UInt64(0) << (begin % 64);
            const UInt64 last_mask = ~UInt64(0) >> (63 - end % 64);
            if (begin / 64 == end / 64)
            {
                grid[begin / 64] |= first_mask & last_mask;
                continue;
            }
            grid[begin / 64] |= first_mask;
            for (size_t word = begin / 64 + 1; word < end / 64; ++word)
                grid[word] = ~UInt64(0);
            grid[end / 64] |= last_mask;
        }
    }
}

bool SpatialJoinIndex::mayIntersectLeaf(const SpatialBox & box) const
{
    if (!nodes.back().intersects(box))
        return false;
    if (grid.empty())
        return true;

    const auto range = getGridRange(box);
    if (range.max_x - range.min_x >= MAX_CHECKED_CELLS || range.max_y - range.min_y >= MAX_CHECKED_CELLS)
        return true;
    for (size_t y = range.min_y; y <= range.max_y; ++y)
        for (size_t x = range.min_x; x <= range.max_x; ++x)
            if ((grid[(y * GRID_SIZE + x) / 64] >> (x % 64)) & 1)
                return true;
    return false;
}

void SpatialJoinIndex::start(Search & search, const SpatialBox & box) const
{
    search.box = box;
    search.stack.clear();
    if (!nodes.empty() && !box.empty() && mayIntersectLeaf(box))
        search.stack.emplace_back(static_cast<UInt32>(level_offsets.size() - 2), 0);
}

void SpatialJoinIndex::next(Search & search, PaddedPODArray<UInt32> & rows) const
{
    const auto [level, index] = search.stack.back();
    search.stack.pop_back();

    const size_t begin = static_cast<size_t>(index) * NODE_SIZE;
    if (level == 0)
    {
        const size_t end = std::min(begin + NODE_SIZE, leaves.size());
        for (size_t i = begin; i < end; ++i)
            if (leaves[i].intersects(search.box))
                rows.push_back(leaf_rows[i]);
        return;
    }

    const size_t end = std::min(begin + NODE_SIZE, levelSize(level - 1));
    for (size_t i = begin; i < end; ++i)
        if (nodes[level_offsets[level - 1] + i].intersects(search.box))
            search.stack.emplace_back(level - 1, static_cast<UInt32>(i));
}

}
