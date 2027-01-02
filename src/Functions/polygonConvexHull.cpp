#include <Functions/FunctionFactory.h>
#include <Functions/FunctionGeometryDomainChecked.h>
#include <Functions/geometryConverters.h>

#include <Common/Geometry/ConvexHull.h>
#include <Common/Geometry/Hulls.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <memory>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

/// Multiplies the x and the y coordinates by powers of two, which is exact unless a result is subnormal.
void scaleByPowersOfTwo(std::span<Geo::Point> points, int x_exponent, int y_exponent)
{
    /// A multiplication by a power of two rounds the same as `std::ldexp`, and it is much faster.
    auto is_normal_exponent = [](int exponent) { return exponent >= -1022 && exponent <= 1023; };
    if (is_normal_exponent(x_exponent) && is_normal_exponent(y_exponent))
    {
        const Float64 x_factor = std::ldexp(1.0, x_exponent);
        const Float64 y_factor = std::ldexp(1.0, y_exponent);
        for (Geo::Point & point : points)
            point = Geo::Point(point.x * x_factor, point.y * y_factor);
        return;
    }
    for (Geo::Point & point : points)
        point = Geo::Point(std::ldexp(point.x, x_exponent), std::ldexp(point.y, y_exponent));
}

int exponentOf(Float64 value)
{
    return value == 0 || std::isinf(value) ? 0 : std::ilogb(value);
}

/// The powers of two for the x and the y coordinates before the convex hull, from the smallest nonzero
/// and the largest absolute values on each axis. The products of the differences of the scaled coordinates must neither
/// overflow nor underflow. Bringing the largest value of each axis to 2^500 does that, so these powers are preferred,
/// but they are moved, if possible, so that no coordinate becomes subnormal, where it would be rounded.
/// If that is not possible together with the bound for underflow, which is for the smallest differences on both axes at once,
/// the bound is dropped: a rounded coordinate is a sure error, and a product that underflows rarely decides a side.
/// An axis that spans more than `Float64` can hold after scaling keeps only the bound for overflow, and its smallest values round.
std::pair<int, int> hullScales(Float64 min_x, Float64 max_x, Float64 min_y, Float64 max_y)
{
    const int x_high = 1020 - exponentOf(max_x);
    const int y_high = 1020 - exponentOf(max_y);
    const int x_low = std::min(-1022 - exponentOf(min_x), x_high);
    const int y_low = std::min(-1022 - exponentOf(min_y), y_high);
    const int sum_high = std::min(1000 - exponentOf(max_x) - exponentOf(max_y), x_high + y_high);
    int sum_low = std::max(-800 - exponentOf(min_x) - exponentOf(min_y), x_low + y_low);
    if (sum_low > sum_high)
        sum_low = x_low + y_low;

    int x_scale = 500 - exponentOf(max_x);
    int y_scale = 500 - exponentOf(max_y);
    if (sum_low <= sum_high)
    {
        const int sum = std::clamp(x_scale + y_scale, sum_low, sum_high);
        x_scale = std::clamp(x_scale, std::max(x_low, sum - y_high), std::min(x_high, sum - y_low));
        y_scale = sum - x_scale;
    }
    return {x_scale, y_scale};
}

/// `polygonConvexHullCartesian`, or `polygonMinimumRotatedRectangleCartesian` if `minimum_rotated_rectangle` is true.
template <bool minimum_rotated_rectangle>
class FunctionPolygonConvexHull final : public FunctionGeometryDomainChecked
{
public:
    static const char * name;

    explicit FunctionPolygonConvexHull() = default;

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionPolygonConvexHull>();
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isVariadic() const override
    {
        return false;
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any) -> Polygon";
    }

    /// The `ColumnsWithTypeAndName` overload lives in the base: it forwards to the check below.
    using FunctionGeometryDomainChecked::getReturnTypeImpl;

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        checkGeometryArgumentIsNotPoint(getGeometryKind(arguments[0]), getName());
        return DataTypeFactory::instance().get("Polygon");
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        PolygonSerializer serializer;

        const GeometryKind kind = getGeometryKind(arguments[0].type);
        if (kind == GeometryKind::Point)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "The argument of function {} must not be a Point", getName());

        ColumnGeometries geometries(arguments[0].column, kind, RingCorrection::None, input_rows_count);

        /// Reused between rows to keep their memory.
        Geo::Ring result;
        Geo::Vector<Geo::Point> scaled_points;
        Geo::Vector<Geo::Part> scaled_parts;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            Geo::GeometryView geometry = geometries.get(i);

            /// The side of a point is decided exactly from the products of differences of x and y coordinates,
            /// unless they overflow or underflow. Multiplying the x and the y coordinates by positive factors keeps
            /// the convex hull the same, so then each of them is scaled by a power of two, see `hullScales`.
            Float64 max_x = 0;
            Float64 max_y = 0;
            Float64 min_x = std::numeric_limits<Float64>::infinity(); /// The smallest nonzero absolute values.
            Float64 min_y = std::numeric_limits<Float64>::infinity();
            size_t point_count = 0;
            for (const Geo::Part & part : geometry.parts)
            {
                point_count += part.size;
                for (const Geo::Point & point : part.points())
                {
                    const Float64 abs_x = std::abs(point.x);
                    const Float64 abs_y = std::abs(point.y);
                    max_x = std::max(max_x, abs_x);
                    max_y = std::max(max_y, abs_y);
                    if (abs_x != 0)
                        min_x = std::min(min_x, abs_x);
                    if (abs_y != 0)
                        min_y = std::min(min_y, abs_y);
                }
            }
            /// A nonzero difference of coordinates is at least 2^-52 of the smaller of them, or of the nonzero one.
            /// A difference of coordinates near the largest `Float64` overflows by itself.
            const bool scaled = exponentOf(max_x) + exponentOf(max_y) > 1000 || exponentOf(min_x) + exponentOf(min_y) < -800
                || std::max(exponentOf(max_x), exponentOf(max_y)) > 1020;
            const auto [x_scale, y_scale] = scaled ? hullScales(min_x, max_x, min_y, max_y) : std::pair(0, 0);
            if (scaled)
            {
                /// A scaled copy of the geometry.
                scaled_points.clear();
                scaled_points.reserve(point_count);
                scaled_parts.clear();
                scaled_parts.reserve(geometry.parts.size());
                for (const Geo::Part & part : geometry.parts)
                {
                    scaled_parts.push_back(Geo::Part{scaled_points.data() + scaled_points.size(), part.size, part.starts_polygon});
                    scaled_points.insert(scaled_points.end(), part.data, part.data + part.size);
                }
                scaleByPowersOfTwo(scaled_points, x_scale, y_scale);
                geometry.parts = std::span<const Geo::Part>(scaled_parts.data(), scaled_parts.size());
            }

            Geo::convexHull(geometry, result);

            if (scaled)
                scaleByPowersOfTwo(result, -x_scale, -y_scale);
            if constexpr (minimum_rotated_rectangle)
                Geo::minimumRotatedRectangle(result);

            serializer.add(result);
        }

        return serializer.finalize();
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }
};

template <>
const char * FunctionPolygonConvexHull<false>::name = "polygonConvexHullCartesian";

template <>
const char * FunctionPolygonConvexHull<true>::name = "polygonMinimumRotatedRectangleCartesian";

}

REGISTER_FUNCTION(PolygonConvexHull)
{
    FunctionDocumentation::Description description = R"(
Calculates a convex hull: the smallest convex polygon that contains all the points of the geometry.

Coordinates are in Cartesian coordinate system.
    )";
    FunctionDocumentation::Syntax syntax = "polygonConvexHullCartesian(multipolygon)";
    FunctionDocumentation::Arguments arguments = {
        {"multipolygon", "A MultiPolygon value.", {"MultiPolygon"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the convex hull as a Polygon.", {"Polygon"}};
    FunctionDocumentation::Examples examples =
    {
    {
        "Conve hull example",
        R"(
SELECT wkt(polygonConvexHullCartesian([[[(0., 0.), (0., 5.), (5., 5.), (5., 0.), (2., 3.)]]]))
        )",
        R"(
POLYGON((0 0,0 5,5 5,5 0,0 0))
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 4};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionPolygonConvexHull<false>>(function_documentation);

    {
        FunctionDocumentation::Description rectangle_description = R"(
Returns the rectangle of the smallest area that contains a geometry, which can be rotated (the oriented envelope),
like `ST_OrientedEnvelope` in PostGIS and `ST_MinimumRotatedRectangle` in DuckDB.
It is found with rotating calipers over the convex hull, so the function takes the same arguments as `polygonConvexHullCartesian`.
For collinear points the rectangle has zero width, for a single point all its corners are that point, and without points the ring is empty.

Coordinates are in Cartesian coordinate system.
        )";
        FunctionDocumentation::Syntax rectangle_syntax = "polygonMinimumRotatedRectangleCartesian(geometry)";
        FunctionDocumentation::Arguments rectangle_arguments = {
            {"geometry", "A geometry other than a point.", {"MultiPolygon", "Polygon", "Ring", "MultiLineString", "LineString", "MultiPoint", "Geometry"}}
        };
        FunctionDocumentation::ReturnedValue rectangle_returned_value = {
            "Returns the rectangle as a Polygon with one ring: the four corners clockwise, and the first corner again.", {"Polygon"}};
        FunctionDocumentation::Examples rectangle_examples =
        {
        {
            "Rotated rectangle around points",
            R"(
SELECT polygonMinimumRotatedRectangleCartesian([(0., 0.), (4., 3.), (2., 3.), (-1.5, 2.), (1., 1.5)]::MultiPoint)
            )",
            R"(
[[(-1.5,2),(2.5,5),(4,3),(0,0),(-1.5,2)]]
            )"
        }
        };
        FunctionDocumentation::IntroducedIn rectangle_introduced_in = {26, 11};
        FunctionDocumentation rectangle_documentation = {
            rectangle_description, rectangle_syntax, rectangle_arguments, {}, rectangle_returned_value, rectangle_examples, rectangle_introduced_in, category};

        factory.registerFunction<FunctionPolygonConvexHull<true>>(rectangle_documentation);
    }
}

}
