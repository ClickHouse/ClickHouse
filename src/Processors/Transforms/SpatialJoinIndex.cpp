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
#include <Common/Exception.h>
#include <Common/RadixSort.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <cmath>
#include <optional>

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

SpatialBoxes computeSpatialBoxes(const ColumnPtr & column, const DataTypePtr & type, bool can_match_without_box)
{
    const size_t num_rows = column->size();
    const ColumnPtr full_column = recursiveRemoveSparse(column->convertToFullIfWrapped());

    VectorWithMemoryTracking<const ColumnArray *> levels;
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

    /// The predicates compare the coordinates as `Float64` whatever their type is.
    const auto float64_type = make_intrusive<DataTypeFloat64>();
    auto get_coordinates = [&](size_t i)
    {
        return castColumn({tuple->getColumnPtr(i), tuple_type->getElement(i), ""}, float64_type)->convertToFullColumnIfConst();
    };
    const ColumnPtr x_column = get_coordinates(0);
    const ColumnPtr y_column = get_coordinates(1);
    const auto & x = assert_cast<const ColumnFloat64 &>(*x_column).getData();
    const auto & y = assert_cast<const ColumnFloat64 &>(*y_column).getData();

    /// The first point of the element `row` of the outermost level.
    auto first_point = [&](size_t row)
    {
        for (const auto * array : levels)
            row = array->getOffsets()[static_cast<ssize_t>(row) - 1];
        return row;
    };

    constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();

    SpatialBoxes boxes(num_rows);
    size_t begin = 0;
    for (size_t row = 0; row < num_rows; ++row)
    {
        const size_t end = first_point(row + 1);

        SpatialBox box;
        bool is_finite = true;
        for (size_t i = begin; i < end; ++i)
        {
            is_finite &= std::isfinite(x[i]) && std::isfinite(y[i]);
            box.extend({x[i], y[i], x[i], y[i]});
        }

        if (begin != end && is_finite)
            boxes[row] = enlarge(box);
        else if (can_match_without_box || (begin != end && !levels.empty()))
            boxes[row] = {-infinity, -infinity, infinity, infinity};
        begin = end;
    }
    return boxes;
}

SpatialJoinIndex::SpatialJoinIndex(std::span<const SpatialBoxes> boxes)
{
    size_t total_rows = 0;
    SpatialBox extent;
    for (const auto & part : boxes)
    {
        total_rows += part.size();
        for (const auto & box : part)
            if (std::isfinite(box.min_x) && std::isfinite(box.min_y) && std::isfinite(box.max_x) && std::isfinite(box.max_y))
                extent.extend(box);
    }

    if (total_rows > MAX_ROWS)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many rows for a spatial join index: {}", total_rows);

    auto get_scale = [](Float64 min, Float64 max)
    {
        const Float64 size = max - min;
        return size > 0 && std::isfinite(size) ? 65535.0 / size : 0.0;
    };
    const Float64 scale_x = get_scale(extent.min_x, extent.max_x);
    const Float64 scale_y = get_scale(extent.min_y, extent.max_y);

    /// The position along the curve in the high half, the number of the row in the low half.
    PaddedPODArray<UInt64> order;
    order.reserve(total_rows);
    VectorWithMemoryTracking<size_t> part_offsets;
    part_offsets.reserve(boxes.size());
    size_t part_offset = 0;
    for (const auto & part : boxes)
    {
        part_offsets.push_back(part_offset);
        for (size_t i = 0; i < part.size(); ++i)
        {
            const auto & box = part[i];
            if (box.empty())
                continue;
            const UInt32 position = hilbertIndex(
                gridCoordinate(box.min_x, box.max_x, extent.min_x, scale_x),
                gridCoordinate(box.min_y, box.max_y, extent.min_y, scale_y));
            order.push_back((static_cast<UInt64>(position) << 32) | (part_offset + i));
        }
        part_offset += part.size();
    }

    if (order.empty())
        return;

    RadixSort<RadixSortUIntTraits<UInt64>>::executeLSD(order.data(), order.size());

    leaves.reserve(order.size());
    leaf_rows.reserve_exact(order.size());
    for (const UInt64 entry : order)
    {
        const auto row = static_cast<UInt32>(entry);
        const size_t part = std::ranges::upper_bound(part_offsets, row) - part_offsets.begin() - 1;
        leaves.push_back(boxes[part][row - part_offsets[part]]);
        leaf_rows.push_back(row);
    }

    level_offsets.push_back(0);
    size_t children_offset = 0;
    size_t num_children = leaves.size();
    do
    {
        for (size_t child = 0; child < num_children; child += NODE_SIZE)
        {
            SpatialBox node;
            for (size_t i = child; i < std::min(child + NODE_SIZE, num_children); ++i)
                node.extend(level_offsets.size() == 1 ? leaves[i] : nodes[children_offset + i]);
            nodes.push_back(node);
        }
        children_offset = level_offsets.back();
        num_children = nodes.size() - children_offset;
        level_offsets.push_back(nodes.size());
    } while (num_children > 1);
}

void SpatialJoinIndex::start(Search & search, const SpatialBox & box) const
{
    search.box = box;
    search.stack.clear();
    if (!nodes.empty() && !box.empty() && nodes.back().intersects(box))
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
