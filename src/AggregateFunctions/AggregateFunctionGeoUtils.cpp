#include <AggregateFunctions/AggregateFunctionGeoUtils.h>
#include <AggregateFunctions/AggregateFunctionGeoRectangle.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsNumber.h>

#include <DataTypes/DataTypeVariant.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <Common/Geometry/Envelope.h>
#include <Common/Geometry/Math.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/Overlay.h>
#include <Common/Geometry/Validity.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <numeric>


namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int INCORRECT_DATA;
}

namespace
{

/// Polygonal materialization guards local to the implementation.
constexpr size_t MIN_POINTS_PER_POLYGONAL_RING = 4;
constexpr size_t MAX_POINTS_PER_RING = 10'000'000;
/// A valid writer-emitted ring has at least four points, so this cumulative
/// metadata budget is derived from the point budget.
constexpr size_t MAX_RINGS_IN_POLYGONAL_STATE = MAX_POINTS_IN_POLYGONAL_STATE / MIN_POINTS_PER_POLYGONAL_RING;
constexpr size_t POLYGONAL_MATERIALIZATION_INITIAL_CAPACITY = 4096;

struct ArrayRange
{
    const IColumn & data;
    size_t begin;
    size_t end;
};


struct PointColumns
{
    const ColumnFloat64::Container & x;
    const ColumnFloat64::Container & y;
};


ArrayRange getArrayRange(const IColumn & column, size_t row_num)
{
    const auto & array = assert_cast<const ColumnArray &>(column);
    const auto & offsets = array.getOffsets();
    const size_t begin = row_num == 0 ? 0 : offsets[row_num - 1];
    return {array.getData(), begin, offsets[row_num]};
}


PointColumns getPointColumns(const IColumn & column)
{
    const auto & tuple = assert_cast<const ColumnTuple &>(column);
    const auto & x = assert_cast<const ColumnFloat64 &>(tuple.getColumn(0)).getData();
    const auto & y = assert_cast<const ColumnFloat64 &>(tuple.getColumn(1)).getData();
    return {x, y};
}


CartesianPoint getPointFromColumns(const PointColumns & columns, size_t row_num)
{
    return {columns.x[row_num], columns.y[row_num]};
}


void validateFinitePoint(const CartesianPoint & point, const char * function_name)
{
    const Float64 x = point.x;
    const Float64 y = point.y;

    if (std::isnan(x) || std::isnan(y))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument of aggregate function {} must not contain NaN coordinates", function_name);
    if (std::isinf(x) || std::isinf(y))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Argument of aggregate function {} must not contain infinite coordinates", function_name);
}


/// The overlay and the validation compute determinants, products of determinants, and determinant * segment
/// differences before division. Keep half the `Float64` exponent range available for differences
/// and accumulation in the ordinary path. Beyond that range, the coordinates are scaled by a power of two
/// (which is exact, unless a coordinate becomes subnormal) into it, and the results are scaled back.
constexpr Float64 MAX_ORDINARY_POLYGONAL_COORDINATE = 0x1p128;
static_assert(std::numeric_limits<Float64>::max_exponent == 1024);

template <typename Geometry>
void checkPolygonalPointBudget(const Geometry & geometry, std::optional<size_t> max_result_points, const char * function_name)
{
    if (!max_result_points)
        return;

    size_t points = 0;
    for (const auto & polygon : geometry)
    {
        points += polygon.outer.size();
        for (const auto & inner : polygon.inners)
            points += inner.size();
    }
    if (points > *max_result_points)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Aggregate function {} state has too many points after reduction: {} (limit {})",
            function_name,
            points,
            *max_result_points);
}

Float64 maxAbsCoordinate(const CartesianMultiPolygon & geometry)
{
    Float64 result = 0;
    Geo::forEachPoint(geometry, [&](const CartesianPoint & point) { result = std::max({result, std::abs(point.x), std::abs(point.y)}); });
    return result;
}

/// The binary exponent by which the coordinates are scaled down: the largest of them becomes less than 2^65.
int wideScaleExponent(Float64 magnitude)
{
    return std::ilogb(magnitude) - 64;
}

void scaleMultiPolygon(const CartesianMultiPolygon & source, CartesianMultiPolygon & destination, int exponent)
{
    destination = source;
    Geo::forEachPoint(destination, [exponent](CartesianPoint & point)
    {
        point.x = std::ldexp(point.x, exponent);
        point.y = std::ldexp(point.y, exponent);
    });
}

bool isValidMultiPolygon(const CartesianMultiPolygon & geometry, String & reason)
{
    const Geo::GeometryParts parts(geometry);
    return Geo::isValid(parts.view(), Geo::RingOrder::Clockwise, &reason);
}

bool isValidPolygon(const CartesianPolygon & polygon)
{
    const Geo::GeometryParts parts(polygon);
    return Geo::isValid(parts.view(), Geo::RingOrder::Clockwise);
}

void unionOfMultiPolygons(const CartesianMultiPolygon & left, const CartesianMultiPolygon & right, CartesianMultiPolygon & result)
{
    const Geo::GeometryParts left_parts(left);
    const Geo::GeometryParts right_parts(right);
    Geo::FlatMultiPolygon flat;
    Geo::unionOf<Geo::Cartesian>(left_parts.view(), right_parts.view(), flat);
    result = Geo::toMultiPolygon(flat);
}

void intersectionOfMultiPolygons(const CartesianMultiPolygon & left, const CartesianMultiPolygon & right, CartesianMultiPolygon & result)
{
    const Geo::GeometryParts left_parts(left);
    const Geo::GeometryParts right_parts(right);
    Geo::FlatMultiPolygon flat;
    Geo::intersectionOf<Geo::Cartesian>(left_parts.view(), right_parts.view(), flat);
    result = Geo::toMultiPolygon(flat);
}

/// Calls `callback(i, j)` for every pair of the boxes `first[i]` and `second[j]` that intersect (including their borders),
/// in the order of `j`, then of `i`.
template <typename Callback>
void forEachIntersectingBoxPair(std::span<const Geo::Box> first, std::span<const Geo::Box> second, Callback && callback)
{
    /// A sweep over `x`: the boxes of both sets are visited in the order of their left sides, and every box is compared
    /// with the boxes of the other set that it has not passed yet.
    auto sorted_by_left_side = [](std::span<const Geo::Box> boxes)
    {
        Geo::Vector<UInt32> order(boxes.size());
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(), [&](UInt32 a, UInt32 b) { return boxes[a].min_corner.x < boxes[b].min_corner.x; });
        return order;
    };
    const auto first_order = sorted_by_left_side(first);
    const auto second_order = sorted_by_left_side(second);

    auto overlap_in_y = [](const Geo::Box & a, const Geo::Box & b)
    {
        return a.min_corner.y <= b.max_corner.y && b.min_corner.y <= a.max_corner.y;
    };

    Geo::Vector<std::pair<UInt32, UInt32>> pairs;
    Geo::Vector<UInt32> first_active;
    Geo::Vector<UInt32> second_active;
    size_t first_position = 0;
    size_t second_position = 0;
    while (first_position < first_order.size() && second_position < second_order.size())
    {
        const UInt32 i = first_order[first_position];
        const UInt32 j = second_order[second_position];
        if (first[i].min_corner.x <= second[j].min_corner.x)
        {
            const Float64 left = first[i].min_corner.x;
            std::erase_if(second_active, [&](UInt32 k) { return second[k].max_corner.x < left; });
            for (UInt32 k : second_active)
                if (overlap_in_y(first[i], second[k]))
                    pairs.emplace_back(k, i);
            first_active.push_back(i);
            ++first_position;
        }
        else
        {
            const Float64 left = second[j].min_corner.x;
            std::erase_if(first_active, [&](UInt32 k) { return first[k].max_corner.x < left; });
            for (UInt32 k : first_active)
                if (overlap_in_y(second[j], first[k]))
                    pairs.emplace_back(j, k);
            second_active.push_back(j);
            ++second_position;
        }
    }
    /// The rest of one set starts to the right of all boxes of the other set that are already visited,
    /// so it is compared only with the active boxes of the other set.
    for (; first_position < first_order.size(); ++first_position)
    {
        const UInt32 i = first_order[first_position];
        for (UInt32 k : second_active)
            if (second[k].max_corner.x >= first[i].min_corner.x && overlap_in_y(first[i], second[k]))
                pairs.emplace_back(k, i);
    }
    for (; second_position < second_order.size(); ++second_position)
    {
        const UInt32 j = second_order[second_position];
        for (UInt32 k : first_active)
            if (first[k].max_corner.x >= second[j].min_corner.x && overlap_in_y(second[j], first[k]))
                pairs.emplace_back(j, k);
    }

    std::sort(pairs.begin(), pairs.end());
    for (const auto & [j, i] : pairs)
        callback(static_cast<size_t>(i), static_cast<size_t>(j));
}

Geo::Box widenBox(const Geo::Box & box, Float64 margin)
{
    return Geo::Box{
        {box.min_corner.x - margin, box.min_corner.y - margin},
        {box.max_corner.x + margin, box.max_corner.y + margin}};
}

bool areValidSeparatedRectangles(const CartesianMultiPolygon & geometry)
{
    if (geometry.size() < 2)
        return false;

    std::optional<GeoRectangle> previous;
    for (const auto & polygon : geometry)
    {
        if (!polygon.inners.empty())
            return false;
        const auto rectangle = tryGetGeoRectangle(polygon.outer);
        if (!rectangle)
            return false;

        if (previous)
        {
            if (previous->max_x > rectangle->min_x)
                return false;
            if (previous->max_x == rectangle->min_x)
            {
                /// Shared vertical edges are invalid in a multi-polygon; point contacts are allowed.
                if (std::max(previous->min_y, rectangle->min_y) < std::min(previous->max_y, rectangle->max_y))
                    return false;
            }
            else if (Geo::Math::equals(previous->max_x, rectangle->min_x))
                return false;
        }

        /// Preserve the ordinary numeric validity rules for each ring. The rectangle and interval
        /// certificates replace only the cross-component topology work, not individual validation.
        if (!isValidPolygon(polygon))
            return false;
        previous = rectangle;
    }
    return true;
}

bool correctAndValidatePolygonalGeometry(
    CartesianMultiPolygon & geometry, String & reason, std::optional<size_t> max_result_points = {}, const char * function_name = nullptr)
{
    const Float64 magnitude = maxAbsCoordinate(geometry);
    if (magnitude > MAX_ORDINARY_POLYGONAL_COORDINATE)
    {
        /// Correct and validate the scaled geometry, and apply the same corrections to the original rings,
        /// so that their coordinates stay exactly as they are.
        CartesianMultiPolygon scaled;
        scaleMultiPolygon(geometry, scaled, -wideScaleExponent(magnitude));
        auto correct_ring = [](CartesianRing & ring, const CartesianRing & scaled_ring, bool is_exterior)
        {
            const auto correction = Geo::ringCorrection<Geo::Cartesian>(Geo::PointsView(scaled_ring.data(), scaled_ring.size()), is_exterior);
            if (correction.append_first)
                ring.push_back(ring.front());
            if (correction.reverse)
                std::reverse(ring.begin(), ring.end());
        };
        for (size_t i = 0; i < geometry.size(); ++i)
        {
            correct_ring(geometry[i].outer, scaled[i].outer, true);
            for (size_t j = 0; j < geometry[i].inners.size(); ++j)
                correct_ring(geometry[i].inners[j], scaled[i].inners[j], false);
        }
        Geo::correct<Geo::Cartesian>(scaled);
        checkPolygonalPointBudget(geometry, max_result_points, function_name);
        return isValidMultiPolygon(scaled, reason);
    }

    Geo::correct<Geo::Cartesian>(geometry);
    checkPolygonalPointBudget(geometry, max_result_points, function_name);
    if (areValidSeparatedRectangles(geometry))
        return true;
    return isValidMultiPolygon(geometry, reason);
}

/// Calls `operation(left, right, result, scaled)`. If the coordinates are too large for the ordinary arithmetic,
/// the operation is applied to the scaled operands (then `scaled` is true), and its result is scaled back.
template <typename Operation>
void evaluatePolygonalOverlay(
    const CartesianMultiPolygon & left, const CartesianMultiPolygon & right, CartesianMultiPolygon & result, Operation operation)
{
    const Float64 magnitude = std::max(maxAbsCoordinate(left), maxAbsCoordinate(right));
    if (magnitude > MAX_ORDINARY_POLYGONAL_COORDINATE)
    {
        /// The points of the result are within the envelope of the operands, so scaling them back does not overflow.
        const int exponent = wideScaleExponent(magnitude);
        CartesianMultiPolygon scaled_left;
        CartesianMultiPolygon scaled_right;
        CartesianMultiPolygon scaled_result;
        scaleMultiPolygon(left, scaled_left, -exponent);
        scaleMultiPolygon(right, scaled_right, -exponent);
        operation(scaled_left, scaled_right, scaled_result, true);
        scaleMultiPolygon(scaled_result, result, exponent);
    }
    else
        operation(left, right, result, false);
}

void validateValidPolygonalGeometry(CartesianMultiPolygon & geometry, const char * function_name)
{
    String reason;
    if (!correctAndValidatePolygonalGeometry(geometry, reason))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Argument of aggregate function {} must be a valid polygonal geometry: {}", function_name, reason);
}


void validatePointRange(const ArrayRange & range, const char * function_name)
{
    const auto columns = getPointColumns(range.data);
    for (size_t i = range.begin; i < range.end; ++i)
        validateFinitePoint(getPointFromColumns(columns, i), function_name);
}


size_t appendPointRangeBatch(const ArrayRange & range, size_t & point_index, size_t max_points, CartesianMultiPoint & out)
{
    const size_t count = std::min(max_points, range.end - point_index);
    const auto columns = getPointColumns(range.data);
    /// Let `push_back` grow capacity geometrically across rows and components. Reserving the
    /// exact size of each range would repeatedly copy the accumulated points for small carriers.
    const size_t batch_end = point_index + count;
    for (size_t i = point_index; i < batch_end; ++i)
        out.push_back(getPointFromColumns(columns, i));
    point_index = batch_end;
    return count;
}


CartesianRing getRingFromColumn(const IColumn & column, size_t row_num, const char * function_name)
{
    const auto range = getArrayRange(column, row_num);
    const auto columns = getPointColumns(range.data);
    CartesianRing ring;
    ring.reserve(range.end - range.begin);
    for (size_t i = range.begin; i < range.end; ++i)
    {
        auto point = getPointFromColumns(columns, i);
        validateFinitePoint(point, function_name);
        ring.push_back(std::move(point));
    }
    return ring;
}


[[noreturn]] void throwEmptyOuterWithInner(const char * function_name)
{
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Argument of aggregate function {} has a polygon with an empty outer ring but non-empty inner rings",
        function_name);
}


[[noreturn]] void throwEmptyInnerRing(const char * function_name)
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument of aggregate function {} has a polygon with an empty inner ring", function_name);
}


void chargePolygonalInputRing(const ArrayRange & range, size_t & normalized_points, const char * function_name)
{
    chassert(range.begin != range.end);

    const size_t raw_points = range.end - range.begin;
    const auto columns = getPointColumns(range.data);
    const bool is_closed = columns.x[range.begin] == columns.x[range.end - 1] && columns.y[range.begin] == columns.y[range.end - 1];

    /// `Geo::correct` closes an open ring by appending its first point. Account for
    /// that point before allocating the geometry so direct input cannot temporarily exceed
    /// the same point budget enforced on aggregate state.
    if (raw_points > MAX_POINTS_IN_POLYGONAL_STATE || (!is_closed && raw_points == MAX_POINTS_IN_POLYGONAL_STATE))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Argument of aggregate function {} has too many points after ring normalization (limit {})",
            function_name,
            MAX_POINTS_IN_POLYGONAL_STATE);

    const size_t normalized_ring_points = raw_points + (is_closed ? 0 : 1);
    if (normalized_ring_points < MIN_POINTS_PER_POLYGONAL_RING)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Argument of aggregate function {} has a ring with {} points after normalization (minimum {})",
            function_name,
            normalized_ring_points,
            MIN_POINTS_PER_POLYGONAL_RING);

    if (normalized_ring_points > MAX_POINTS_IN_POLYGONAL_STATE - normalized_points)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Argument of aggregate function {} has too many points after ring normalization (limit {})",
            function_name,
            MAX_POINTS_IN_POLYGONAL_STATE);
    normalized_points += normalized_ring_points;
}


void validatePolygonForMaterialization(const IColumn & column, size_t row_num, size_t & normalized_points, const char * function_name)
{
    const auto rings = getArrayRange(column, row_num);
    if (rings.begin == rings.end)
        return;

    const auto outer = getArrayRange(rings.data, rings.begin);
    if (outer.begin == outer.end)
    {
        if (rings.end - rings.begin > 1)
            throwEmptyOuterWithInner(function_name);
        return;
    }

    chargePolygonalInputRing(outer, normalized_points, function_name);
    for (size_t i = rings.begin + 1; i < rings.end; ++i)
    {
        const auto inner = getArrayRange(rings.data, i);
        if (inner.begin == inner.end)
            throwEmptyInnerRing(function_name);
        chargePolygonalInputRing(inner, normalized_points, function_name);
    }
}


CartesianPolygon getPolygonFromColumn(const IColumn & column, size_t row_num, size_t & normalized_points, const char * function_name)
{
    const auto rings = getArrayRange(column, row_num);
    CartesianPolygon polygon;
    if (rings.begin == rings.end)
        return polygon;

    /// Validate every ring and charge its normalized point count before allocating any
    /// ring. In particular, a raw hole count containing empty rings must not drive `reserve` or
    /// append one empty `CartesianRing` object per hole before validity checking.
    validatePolygonForMaterialization(column, row_num, normalized_points, function_name);

    polygon.outer = getRingFromColumn(rings.data, rings.begin, function_name);
    if (polygon.outer.empty())
        return polygon;

    polygon.inners.reserve(rings.end - rings.begin - 1);
    for (size_t i = rings.begin + 1; i < rings.end; ++i)
        polygon.inners.push_back(getRingFromColumn(rings.data, i, function_name));
    return polygon;
}


void validatePolygonColumn(const IColumn & column, size_t row_num, const char * function_name)
{
    const auto rings = getArrayRange(column, row_num);
    if (rings.begin == rings.end)
        return;

    const auto outer = getArrayRange(rings.data, rings.begin);
    if (outer.begin == outer.end && rings.end - rings.begin > 1)
        throwEmptyOuterWithInner(function_name);

    validatePointRange(outer, function_name);
    for (size_t i = rings.begin + 1; i < rings.end; ++i)
        validatePointRange(getArrayRange(rings.data, i), function_name);
}


std::optional<ArrayRange> getPolygonOuterRange(const IColumn & column, size_t row_num)
{
    const auto rings = getArrayRange(column, row_num);
    if (rings.begin == rings.end)
        return std::nullopt;
    return getArrayRange(rings.data, rings.begin);
}


void advanceToNextNonEmptyLine(const ArrayRange & lines, ConvexHullPointsCursor & cursor)
{
    while (cursor.component_index < lines.end)
    {
        const auto points = getArrayRange(lines.data, cursor.component_index);
        cursor.point_index = points.begin;
        if (points.begin != points.end)
            return;
        ++cursor.component_index;
    }
    cursor.finished = true;
}


void advanceToNextNonEmptyPolygonOuter(const ArrayRange & polygons, ConvexHullPointsCursor & cursor)
{
    while (cursor.component_index < polygons.end)
    {
        const auto outer = getPolygonOuterRange(polygons.data, cursor.component_index);
        if (outer && outer->begin != outer->end)
        {
            cursor.point_index = outer->begin;
            return;
        }
        ++cursor.component_index;
    }
    cursor.finished = true;
}

}


std::optional<GeometryColumnType> getUnambiguousGeometryColumnTypeFromDataType(const DataTypePtr & type, const String & function_name)
{
    auto geo_type = getGeometryColumnTypeFromDataType(type);
    if (!geo_type)
        return std::nullopt;

    const auto & type_name = type->getName();
    if (*geo_type == GeometryColumnType::Ring && type_name != "Ring")
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Argument of function {} has type {} which is ambiguous between Ring and LineString. "
            "Cast it to an explicit geometry type.",
            function_name,
            type_name);

    if (*geo_type == GeometryColumnType::Polygon && type_name != "Polygon")
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Argument of function {} has type {} which is ambiguous between Polygon and MultiLineString. "
            "Cast it to an explicit geometry type.",
            function_name,
            type_name);

    return geo_type;
}


VariantTypeMap buildVariantTypeMap(const DataTypePtr & argument_type)
{
    const auto * variant_type = typeid_cast<const DataTypeVariant *>(argument_type.get());
    if (!variant_type)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Expected Geometry (Variant) type, got {}", argument_type->getName());

    const auto & variants = variant_type->getVariants();
    VariantTypeMap map;
    map.reserve(variants.size());
    for (const auto & variant : variants)
    {
        auto geo_type = getGeometryColumnTypeFromDataType(variant);
        if (!geo_type)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Unrecognized variant type {} in Geometry", variant->getName());
        map.push_back(*geo_type);
    }
    return map;
}


GeometryColumnValue getGeometryColumnValue(
    const IColumn * column, size_t row_num, GeometryColumnType declared_type, bool is_variant, const VariantTypeMap & type_map)
{
    if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
    {
        column = &column_const->getDataColumn();
        row_num = 0;
    }

    if (!is_variant)
        return {column, row_num, declared_type};

    const auto * column_variant = typeid_cast<const ColumnVariant *>(column);
    if (!column_variant)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a Geometry (Variant) column");

    const auto global_discriminator = column_variant->globalDiscriminatorAt(row_num);
    if (global_discriminator == ColumnVariant::NULL_DISCRIMINATOR)
        return {};

    if (global_discriminator >= type_map.size())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Geometry variant discriminator {} out of range ({})",
            static_cast<int>(global_discriminator),
            type_map.size());

    return {
        &column_variant->getVariantByGlobalDiscriminator(global_discriminator),
        column_variant->offsetAt(row_num),
        type_map[global_discriminator]};
}


GeometryColumnType normalizePolygonalVariantType(GeometryColumnType type)
{
    if (type == GeometryColumnType::Linestring)
        return GeometryColumnType::Ring;
    if (type == GeometryColumnType::MultiLinestring)
        return GeometryColumnType::Polygon;
    return type;
}


void normalizeAndValidatePolygonalResult(
    CartesianMultiPolygon & geometry, const char * function_name, std::optional<size_t> max_result_points, bool valid_by_construction)
{
    /// A caller can bound a final state before the more expensive topology validation. Intermediate
    /// overlays may still shrink in a later reduction and retain their existing uncapped contract.
    checkPolygonalPointBudget(geometry, max_result_points, function_name);
    if (valid_by_construction)
        return;

    auto validate_result_point = [function_name](const CartesianPoint & point)
    {
        if (!std::isfinite(point.x) || !std::isfinite(point.y))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Aggregate function {} produced a non-finite coordinate ({}, {}) during reduction",
                function_name,
                point.x,
                point.y);
    };

    for (auto & polygon : geometry)
    {
        if (polygon.outer.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Aggregate function {} produced a polygon with an empty outer ring during reduction",
                function_name);
        for (const auto & point : polygon.outer)
            validate_result_point(point);
        for (const auto & inner : polygon.inners)
            for (const auto & point : inner)
                validate_result_point(point);
    }

    String reason;
    if (!correctAndValidatePolygonalGeometry(geometry, reason, max_result_points, function_name))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Aggregate function {} produced invalid polygonal geometry during reduction: {}",
            function_name,
            reason);
}

bool unionPolygonalGeometries(const CartesianMultiPolygon & left, const CartesianMultiPolygon & right, CartesianMultiPolygon & result)
{
    if (left.size() == 1 && right.size() == 1 && left[0].inners.empty() && right[0].inners.empty())
    {
        const auto first = tryGetGeoRectangle(left[0].outer);
        const auto second = tryGetGeoRectangle(right[0].outer);
        if (first && second)
        {
            const bool same_height = first->min_y == second->min_y && first->max_y == second->max_y
                && std::max(first->min_x, second->min_x) <= std::min(first->max_x, second->max_x);
            const bool same_width = first->min_x == second->min_x && first->max_x == second->max_x
                && std::max(first->min_y, second->min_y) <= std::min(first->max_y, second->max_y);
            if (same_height || same_width || first->contains(*second) || second->contains(*first))
            {
                /// These sufficient conditions make the union exactly its envelope. In particular,
                /// a diagonal overlap alone is not sufficient. The envelope of two valid rectangles
                /// is a valid clockwise closed rectangle, so it needs no topology validation.
                const GeoRectangle united{
                    std::min(first->min_x, second->min_x), std::min(first->min_y, second->min_y),
                    std::max(first->max_x, second->max_x), std::max(first->max_y, second->max_y)};
                result.push_back(united.polygon());
                return true;
            }
        }
    }

    bool valid_by_construction = false;
    evaluatePolygonalOverlay(
        left,
        right,
        result,
        [&valid_by_construction](
            const CartesianMultiPolygon & first, const CartesianMultiPolygon & second, CartesianMultiPolygon & output, bool scaled)
    {
        if (!scaled && !first.empty() && !second.empty())
        {
            const auto first_box = Geo::envelope(Geo::GeometryParts(first).view());
            const auto second_box = Geo::envelope(Geo::GeometryParts(second).view());
            const auto magnitude = std::max(
                {std::abs(first_box.min_corner.x), std::abs(first_box.min_corner.y),
                 std::abs(first_box.max_corner.x), std::abs(first_box.max_corner.y),
                 std::abs(second_box.min_corner.x), std::abs(second_box.min_corner.y),
                 std::abs(second_box.max_corner.x), std::abs(second_box.max_corner.y)});
            /// The envelopes bound every coordinate of both operands.
            const auto margin = geoSeparationMargin(magnitude);
            auto separated = [margin](const Geo::Box & a, const Geo::Box & b)
            {
                return geoSeparatedBy(a.max_corner.x, b.min_corner.x, margin) || geoSeparatedBy(b.max_corner.x, a.min_corner.x, margin)
                    || geoSeparatedBy(a.max_corner.y, b.min_corner.y, margin) || geoSeparatedBy(b.max_corner.y, a.min_corner.y, margin);
            };
            auto component_boxes = [](const CartesianMultiPolygon & geometry)
            {
                Geo::Vector<Geo::Box> boxes;
                boxes.reserve(geometry.size());
                for (const auto & polygon : geometry)
                    boxes.push_back(Geo::envelope(polygon));
                return boxes;
            };
            /// Separation by more than the margin excludes boundary contacts and interior
            /// intersections, also under the tolerances of the geometry validator; nearly
            /// adjacent boundaries use the general overlay. Both operands are already valid,
            /// so their concatenation is valid by construction and only its budget is checked.
            bool disjoint = separated(first_box, second_box);
            if (!disjoint && first.size() + second.size() < 64 && (first.size() > 1 || second.size() > 1))
            {
                /// For small operands, compare every pair of component envelopes. At most 32 * 32
                /// box checks are far cheaper than the general overlay and its result validation.
                const auto first_boxes = component_boxes(first);
                const auto second_boxes = component_boxes(second);
                disjoint = true;
                for (size_t i = 0; i < first.size() && disjoint; ++i)
                    for (size_t j = 0; j < second.size() && disjoint; ++j)
                        disjoint = separated(first_boxes[i], second_boxes[j]);
            }
            else if (!disjoint && first.size() + second.size() >= 64)
            {
                /// A global envelope can hide gaps between components, and a single contact would send
                /// every component through the overlay, whose cost grows with all of them. Overlay only
                /// the components within the margin of the other operand and append the rest unchanged.
                const bool first_is_smaller = first.size() <= second.size();
                const auto & smaller = first_is_smaller ? first : second;
                const auto & larger = first_is_smaller ? second : first;
                const auto smaller_boxes = component_boxes(smaller);
                auto larger_boxes = component_boxes(larger);
                for (auto & box : larger_boxes)
                    box = widenBox(box, margin);
                Geo::Vector<UInt8> smaller_near(smaller.size());
                Geo::Vector<UInt8> larger_near(larger.size());
                size_t near_count = 0;
                forEachIntersectingBoxPair(smaller_boxes, larger_boxes, [&](size_t i, size_t j)
                {
                    near_count += !smaller_near[i] + !larger_near[j];
                    smaller_near[i] = 1;
                    larger_near[j] = 1;
                });
                if (near_count == 0)
                    disjoint = true;
                else if (near_count < first.size() + second.size())
                {
                    CartesianMultiPolygon smaller_part;
                    CartesianMultiPolygon larger_part;
                    CartesianMultiPolygon far;
                    for (size_t i = 0; i < smaller.size(); ++i)
                        (smaller_near[i] ? smaller_part : far).push_back(smaller[i]);
                    for (size_t j = 0; j < larger.size(); ++j)
                        (larger_near[j] ? larger_part : far).push_back(larger[j]);
                    CartesianMultiPolygon overlay;
                    unionOfMultiPolygons(smaller_part, larger_part, overlay);
                    /// The far components are separated from the other operand and valid among themselves,
                    /// so only the overlay and the far components within the margin of it need validation.
                    String reason;
                    bool valid = !overlay.empty() && correctAndValidatePolygonalGeometry(overlay, reason);
                    if (valid)
                    {
                        const auto overlay_boxes = component_boxes(overlay);
                        auto far_boxes = component_boxes(far);
                        for (auto & box : far_boxes)
                            box = widenBox(box, margin);
                        Geo::Vector<UInt8> far_near(far.size());
                        forEachIntersectingBoxPair(overlay_boxes, far_boxes, [&](size_t, size_t j) { far_near[j] = 1; });
                        CartesianMultiPolygon neighbourhood = overlay;
                        for (size_t j = 0; j < far.size(); ++j)
                            if (far_near[j])
                                neighbourhood.push_back(far[j]);
                        valid = neighbourhood.size() == overlay.size() || isValidMultiPolygon(neighbourhood, reason);
                    }
                    /// Otherwise keep the general overlay of the whole operands and its full validation.
                    if (valid)
                    {
                        output = std::move(overlay);
                        output.insert(output.end(), far.begin(), far.end());
                        valid_by_construction = true;
                        return;
                    }
                }
            }
            if (disjoint)
            {
                output.reserve(first.size() + second.size());
                output.insert(output.end(), first.begin(), first.end());
                output.insert(output.end(), second.begin(), second.end());
                valid_by_construction = true;
                return;
            }
        }
        unionOfMultiPolygons(first, second, output);
    });
    return valid_by_construction;
}

void intersectPolygonalGeometries(const CartesianMultiPolygon & left, const CartesianMultiPolygon & right, CartesianMultiPolygon & result)
{
    if (!left.empty() && !right.empty() && (left.size() > 1 || right.size() > 1))
    {
        auto get_rectangles = [](const CartesianMultiPolygon & geometry)
            -> std::optional<std::vector<GeoRectangle, AllocatorWithMemoryTracking<GeoRectangle>>> // STYLE_CHECK_ALLOW_STD_CONTAINERS
        {
            std::vector<GeoRectangle, AllocatorWithMemoryTracking<GeoRectangle>> rectangles; // STYLE_CHECK_ALLOW_STD_CONTAINERS
            rectangles.reserve(geometry.size());
            for (const auto & polygon : geometry)
            {
                if (!polygon.inners.empty())
                    return std::nullopt;
                const auto rectangle = tryGetGeoRectangle(polygon.outer);
                if (!rectangle || std::abs(rectangle->min_x) > MAX_ORDINARY_POLYGONAL_COORDINATE
                    || std::abs(rectangle->min_y) > MAX_ORDINARY_POLYGONAL_COORDINATE
                    || std::abs(rectangle->max_x) > MAX_ORDINARY_POLYGONAL_COORDINATE
                    || std::abs(rectangle->max_y) > MAX_ORDINARY_POLYGONAL_COORDINATE)
                    return std::nullopt;
                rectangles.push_back(*rectangle);
            }
            return rectangles;
        };
        const auto first = get_rectangles(left);
        const auto second = first ? get_rectangles(right) : std::nullopt;
        if (first && second)
        {
            const auto & smaller = first->size() <= second->size() ? *first : *second;
            const auto & larger = first->size() <= second->size() ? *second : *first;
            auto box = [](const GeoRectangle & rectangle)
            {
                return Geo::Box{{rectangle.min_x, rectangle.min_y}, {rectangle.max_x, rectangle.max_y}};
            };
            Geo::Vector<Geo::Box> smaller_boxes;
            smaller_boxes.reserve(smaller.size());
            for (const auto & rectangle : smaller)
                smaller_boxes.push_back(box(rectangle));
            Geo::Vector<Geo::Box> larger_boxes;
            larger_boxes.reserve(larger.size());
            for (const auto & rectangle : larger)
                larger_boxes.push_back(box(rectangle));
            CartesianMultiPolygon rectangles;
            Geo::Vector<GeoRectangle> clipped;
            bool representable = true;
            forEachIntersectingBoxPair(smaller_boxes, larger_boxes, [&](size_t i, size_t j)
            {
                if (!representable)
                    return;
                const auto & rectangle = larger[j];
                const auto & other = smaller[i];
                const GeoRectangle intersection{
                    std::max(rectangle.min_x, other.min_x), std::max(rectangle.min_y, other.min_y),
                    std::min(rectangle.max_x, other.max_x), std::min(rectangle.max_y, other.max_y)};
                /// A line or point has no polygonal area. Distinct output interiors cannot
                /// overlap because both input multi-polygons were validated. Keep the caller's
                /// full result validation, including boundary contacts and the point budget.
                if (intersection.min_x < intersection.max_x && intersection.min_y < intersection.max_y)
                {
                    auto polygon = intersection.polygon();
                    /// The ordinary numeric predicates can collapse a very narrow rectangle.
                    /// Require a representable ring before selecting this kernel; the general
                    /// overlay retains its existing treatment of such near-degenerate intersections.
                    if (!isValidPolygon(polygon))
                    {
                        representable = false;
                        return;
                    }
                    rectangles.push_back(std::move(polygon));
                    clipped.push_back(intersection);
                }
            });
            if (representable && clipped.size() > 1)
            {
                /// Valid components do not make a valid multi-polygon: clipping can bring the pieces of
                /// nearly adjacent input components within the tolerance of the validator, which then
                /// rejects them, while the general overlay resolves such contacts. Pieces separated by
                /// more than the margin are valid together. Otherwise select this kernel only if the
                /// validator accepts its result.
                Float64 magnitude = 0;
                for (const auto & piece : clipped)
                    magnitude = std::max({magnitude, std::abs(piece.min_x), std::abs(piece.min_y), std::abs(piece.max_x), std::abs(piece.max_y)});
                const auto margin = geoSeparationMargin(magnitude);
                Geo::Vector<Geo::Box> pieces;
                pieces.reserve(clipped.size());
                for (const auto & piece : clipped)
                    pieces.push_back(box(piece));
                Geo::Vector<Geo::Box> widened_pieces;
                widened_pieces.reserve(clipped.size());
                for (const auto & piece : pieces)
                    widened_pieces.push_back(widenBox(piece, margin));
                bool separated = true;
                forEachIntersectingBoxPair(pieces, widened_pieces, [&](size_t i, size_t j) { separated = separated && i == j; });
                if (!separated)
                {
                    String reason;
                    representable = isValidMultiPolygon(rectangles, reason);
                }
            }
            if (representable)
            {
                result = std::move(rectangles);
                return;
            }
        }
    }

    evaluatePolygonalOverlay(
        left,
        right,
        result,
        [](const CartesianMultiPolygon & first, const CartesianMultiPolygon & second, CartesianMultiPolygon & output, bool)
        { intersectionOfMultiPolygons(first, second, output); });
}


size_t countMultiPolygonPoints(const CartesianMultiPolygon & mp)
{
    size_t total = 0;
    for (const auto & polygon : mp)
    {
        total += polygon.outer.size();
        for (const auto & inner : polygon.inners)
            total += inner.size();
    }
    return total;
}


size_t recountPolygonalPointsAndCheck(
    const std::vector<CartesianMultiPolygon> & chunks, // STYLE_CHECK_ALLOW_STD_CONTAINERS
    const char * function_name)
{
    /// `Geo::correct` can append closing points that were not
    /// charged when the input was first accumulated. Derive the trusted count
    /// from the normalized geometry and re-enforce the state budget.
    size_t total = 0;
    for (const auto & chunk : chunks)
        total += countMultiPolygonPoints(chunk);
    if (total > MAX_POINTS_IN_POLYGONAL_STATE)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Corrupted state of aggregate function {}: total points {} exceed the limit {} after normalization",
            function_name,
            total,
            MAX_POINTS_IN_POLYGONAL_STATE);
    return total;
}


void serializeGeoRing(const CartesianRing & ring, WriteBuffer & buf)
{
    writeVarUInt(ring.size(), buf);
    for (const auto & point : ring)
    {
        writeBinaryLittleEndian(point.x, buf);
        writeBinaryLittleEndian(point.y, buf);
    }
}


void serializeGeoPolygon(const CartesianPolygon & polygon, WriteBuffer & buf)
{
    serializeGeoRing(polygon.outer, buf);
    writeVarUInt(polygon.inners.size(), buf);
    for (const auto & inner : polygon.inners)
        serializeGeoRing(inner, buf);
}


void serializeGeoMultiPolygon(const CartesianMultiPolygon & mp, WriteBuffer & buf)
{
    writeVarUInt(mp.size(), buf);
    for (const auto & polygon : mp)
        serializeGeoPolygon(polygon, buf);
}


CartesianRing deserializeGeoRing(ReadBuffer & buf, const char * function_name, PolygonalStateBudget & budget)
{
    UInt64 size = 0;
    readVarUInt(size, buf);

    /// The writer only emits corrected, valid rings. Reject shorter rings
    /// before allocation so every ring consumes the minimum share used to
    /// derive the cumulative ring budget.
    if (size < MIN_POINTS_PER_POLYGONAL_RING)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Corrupted state of aggregate function {}: ring has {} points (minimum {})",
            function_name,
            size,
            MIN_POINTS_PER_POLYGONAL_RING);

    if (size > MAX_POINTS_PER_RING)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Corrupted state of aggregate function {}: ring has {} points (limit {})",
            function_name,
            size,
            MAX_POINTS_PER_RING);

    if (size > MAX_POINTS_IN_POLYGONAL_STATE - budget.points)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Corrupted state of aggregate function {}: total points exceed polygonal state budget {}",
            function_name,
            MAX_POINTS_IN_POLYGONAL_STATE);
    budget.points += size;

    /// Do not resize to an untrusted declared count. A truncated payload could
    /// otherwise allocate up to the full ring limit before the first failed
    /// coordinate read. Grow incrementally from a bounded initial reservation.
    static constexpr UInt64 deserialize_ring_batch = 4096;
    CartesianRing ring;
    ring.reserve(size < deserialize_ring_batch ? static_cast<size_t>(size) : deserialize_ring_batch);
    for (UInt64 i = 0; i < size; ++i)
    {
        Float64 x = 0;
        Float64 y = 0;
        readBinaryLittleEndian(x, buf);
        readBinaryLittleEndian(y, buf);
        if (!std::isfinite(x) || !std::isfinite(y))
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Corrupted state of aggregate function {}: non-finite coordinate ({}, {})",
                function_name,
                x,
                y);
        ring.push_back(CartesianPoint(x, y));
    }
    return ring;
}


namespace
{

void chargeRingBudget(UInt64 count, const char * function_name, PolygonalStateBudget & budget)
{
    if (count > MAX_RINGS_IN_POLYGONAL_STATE - budget.rings)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Corrupted state of aggregate function {}: total rings exceed polygonal state budget {}",
            function_name,
            MAX_RINGS_IN_POLYGONAL_STATE);
    budget.rings += count;
}

}


CartesianPolygon deserializeGeoPolygon(ReadBuffer & buf, const char * function_name, PolygonalStateBudget & budget)
{
    CartesianPolygon polygon;
    polygon.outer = deserializeGeoRing(buf, function_name, budget);

    UInt64 inner_count = 0;
    readVarUInt(inner_count, buf);

    /// The number of inner rings is bounded cumulatively rather than per
    /// polygon, preserving all shapes the writer can emit within the point
    /// budget. Fill incrementally to avoid trusting a truncated count.
    chargeRingBudget(inner_count, function_name, budget);

    static constexpr UInt64 deserialize_ring_batch = 4096;
    auto & inners = polygon.inners;
    inners.reserve(inner_count < deserialize_ring_batch ? static_cast<size_t>(inner_count) : deserialize_ring_batch);
    for (UInt64 i = 0; i < inner_count; ++i)
        inners.push_back(deserializeGeoRing(buf, function_name, budget));
    return polygon;
}


CartesianMultiPolygon deserializeGeoMultiPolygon(ReadBuffer & buf, const char * function_name, PolygonalStateBudget & budget)
{
    UInt64 polygon_count = 0;
    readVarUInt(polygon_count, buf);

    if (polygon_count == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Corrupted state of aggregate function {}: empty multipolygon chunk", function_name);

    /// A union may legitimately produce many disjoint polygons. Use the same
    /// cumulative ring budget as the writer and keep the initial reservation
    /// bounded for truncated payloads.
    chargeRingBudget(polygon_count, function_name, budget);
    static constexpr UInt64 deserialize_polygon_batch = 4096;
    CartesianMultiPolygon mp;
    mp.reserve(polygon_count < deserialize_polygon_batch ? static_cast<size_t>(polygon_count) : deserialize_polygon_batch);
    for (UInt64 i = 0; i < polygon_count; ++i)
        mp.push_back(deserializeGeoPolygon(buf, function_name, budget));
    return mp;
}


void validateDeserializedMultiPolygon(CartesianMultiPolygon & mp, const char * function_name)
{
    /// Restore the same corrected-and-valid invariant enforced by the add path.
    String reason;
    if (!correctAndValidatePolygonalGeometry(mp, reason))
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Corrupted state of aggregate function {}: deserialized geometry is invalid: {}",
            function_name,
            reason);
}


void insertMultiPolygonIntoColumn(const CartesianMultiPolygon & mp, IColumn & to)
{
    auto & multipolygon_array = assert_cast<ColumnArray &>(to);
    auto & multipolygon_offsets = multipolygon_array.getOffsets();
    auto & polygon_array = assert_cast<ColumnArray &>(multipolygon_array.getData());
    auto & polygon_offsets = polygon_array.getOffsets();
    auto & ring_array = assert_cast<ColumnArray &>(polygon_array.getData());
    auto & ring_offsets = ring_array.getOffsets();
    auto & tuple_column = assert_cast<ColumnTuple &>(ring_array.getData());
    auto & x_column = assert_cast<ColumnFloat64 &>(tuple_column.getColumn(0));
    auto & y_column = assert_cast<ColumnFloat64 &>(tuple_column.getColumn(1));

    for (const auto & polygon : mp)
    {
        for (const auto & point : polygon.outer)
        {
            x_column.getData().push_back(point.x);
            y_column.getData().push_back(point.y);
        }
        ring_offsets.push_back(x_column.getData().size());

        for (const auto & inner : polygon.inners)
        {
            for (const auto & point : inner)
            {
                x_column.getData().push_back(point.x);
                y_column.getData().push_back(point.y);
            }
            ring_offsets.push_back(x_column.getData().size());
        }

        polygon_offsets.push_back(ring_offsets.size());
    }

    multipolygon_offsets.push_back(polygon_offsets.size());
}


CartesianMultiPolygon columnToMultiPolygon(const IColumn & column, size_t row_num, GeometryColumnType geo_type, const char * function_name)
{
    CartesianMultiPolygon result;
    size_t normalized_points = 0;

    switch (geo_type)
    {
        case GeometryColumnType::Ring: {
            const auto range = getArrayRange(column, row_num);
            if (range.begin == range.end)
                break;
            chargePolygonalInputRing(range, normalized_points, function_name);
            auto ring = getRingFromColumn(column, row_num, function_name);
            CartesianPolygon polygon;
            polygon.outer = std::move(ring);
            result.push_back(std::move(polygon));
            break;
        }
        case GeometryColumnType::Polygon: {
            auto polygon = getPolygonFromColumn(column, row_num, normalized_points, function_name);
            if (polygon.outer.empty())
            {
                if (!polygon.inners.empty())
                    throwEmptyOuterWithInner(function_name);
                break;
            }
            result.push_back(std::move(polygon));
            break;
        }
        case GeometryColumnType::MultiPolygon: {
            const auto polygons = getArrayRange(column, row_num);
            /// Empty polygon slots are skipped, so their raw count is not a safe allocation size.
            /// Keep the initial allocation bounded and let actual non-empty polygons drive growth.
            result.reserve(std::min(polygons.end - polygons.begin, POLYGONAL_MATERIALIZATION_INITIAL_CAPACITY));
            for (size_t i = polygons.begin; i < polygons.end; ++i)
            {
                auto polygon = getPolygonFromColumn(polygons.data, i, normalized_points, function_name);
                if (polygon.outer.empty())
                {
                    if (!polygon.inners.empty())
                        throwEmptyOuterWithInner(function_name);
                    continue;
                }
                result.push_back(std::move(polygon));
            }
            break;
        }
        case GeometryColumnType::Point:
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "{} does not accept Point arguments", function_name);
        case GeometryColumnType::MultiPoint:
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "{} does not accept MultiPoint arguments", function_name);
        case GeometryColumnType::Linestring:
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "{} does not accept LineString arguments", function_name);
        case GeometryColumnType::MultiLinestring:
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "{} does not accept MultiLineString arguments", function_name);
        case GeometryColumnType::Null: break;
    }

    if (!result.empty())
        validateValidPolygonalGeometry(result, function_name);

    return result;
}


size_t appendConvexHullPointsBatchFromColumn(
    const IColumn & column,
    size_t row_num,
    GeometryColumnType geo_type,
    CartesianMultiPoint & out,
    ConvexHullPointsCursor & cursor,
    size_t max_batch_points,
    const char * function_name)
{
    chassert(max_batch_points > 0);

    if (cursor.finished)
        return 0;

    /// Validate the complete carrier before appending its first point. In particular,
    /// an invalid coordinate in a later line or inner ring must not partially mutate
    /// the aggregate state.
    if (!cursor.initialized)
    {
        switch (geo_type)
        {
            case GeometryColumnType::Point:
                validateFinitePoint(getPointFromColumns(getPointColumns(column), row_num), function_name);
                break;
            case GeometryColumnType::MultiPoint:
            case GeometryColumnType::Ring:
            case GeometryColumnType::Linestring: {
                const auto points = getArrayRange(column, row_num);
                validatePointRange(points, function_name);
                cursor.point_index = points.begin;
                cursor.finished = points.begin == points.end;
                break;
            }
            case GeometryColumnType::MultiLinestring: {
                const auto lines = getArrayRange(column, row_num);
                for (size_t i = lines.begin; i < lines.end; ++i)
                    validatePointRange(getArrayRange(lines.data, i), function_name);
                cursor.component_index = lines.begin;
                advanceToNextNonEmptyLine(lines, cursor);
                break;
            }
            case GeometryColumnType::Polygon: {
                validatePolygonColumn(column, row_num, function_name);
                const auto outer = getPolygonOuterRange(column, row_num);
                if (outer && outer->begin != outer->end)
                    cursor.point_index = outer->begin;
                else
                    cursor.finished = true;
                break;
            }
            case GeometryColumnType::MultiPolygon: {
                const auto polygons = getArrayRange(column, row_num);
                for (size_t i = polygons.begin; i < polygons.end; ++i)
                    validatePolygonColumn(polygons.data, i, function_name);
                cursor.component_index = polygons.begin;
                advanceToNextNonEmptyPolygonOuter(polygons, cursor);
                break;
            }
            case GeometryColumnType::Null: cursor.finished = true; break;
        }
        cursor.initialized = true;
    }

    if (cursor.finished)
        return 0;

    switch (geo_type)
    {
        case GeometryColumnType::Point: {
            auto point = getPointFromColumns(getPointColumns(column), row_num);
            out.push_back(std::move(point));
            cursor.finished = true;
            return 1;
        }
        case GeometryColumnType::MultiPoint:
        case GeometryColumnType::Ring:
        case GeometryColumnType::Linestring: {
            const auto points = getArrayRange(column, row_num);
            const size_t appended = appendPointRangeBatch(points, cursor.point_index, max_batch_points, out);
            cursor.finished = cursor.point_index == points.end;
            return appended;
        }
        case GeometryColumnType::MultiLinestring: {
            const auto lines = getArrayRange(column, row_num);
            size_t appended = 0;
            while (!cursor.finished && appended < max_batch_points)
            {
                const auto points = getArrayRange(lines.data, cursor.component_index);
                appended += appendPointRangeBatch(points, cursor.point_index, max_batch_points - appended, out);
                if (cursor.point_index == points.end)
                {
                    ++cursor.component_index;
                    advanceToNextNonEmptyLine(lines, cursor);
                }
            }
            return appended;
        }
        case GeometryColumnType::Polygon: {
            const auto outer = getPolygonOuterRange(column, row_num);
            chassert(outer.has_value());
            const size_t appended = appendPointRangeBatch(*outer, cursor.point_index, max_batch_points, out);
            cursor.finished = cursor.point_index == outer->end;
            return appended;
        }
        case GeometryColumnType::MultiPolygon: {
            const auto polygons = getArrayRange(column, row_num);
            size_t appended = 0;
            while (!cursor.finished && appended < max_batch_points)
            {
                const auto outer = getPolygonOuterRange(polygons.data, cursor.component_index);
                chassert(outer.has_value());
                appended += appendPointRangeBatch(*outer, cursor.point_index, max_batch_points - appended, out);
                if (cursor.point_index == outer->end)
                {
                    ++cursor.component_index;
                    advanceToNextNonEmptyPolygonOuter(polygons, cursor);
                }
            }
            return appended;
        }
        case GeometryColumnType::Null: return 0;
    }

    UNREACHABLE();
}

}
