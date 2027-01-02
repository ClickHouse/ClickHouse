#include <cmath>
#include <limits>
#include <numbers>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVariant.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/geometry.h>
#include <Functions/geometryConverters.h>
#include <Interpreters/CancellationBudget.h>
#include <Common/Geometry/ClipLines.h>
#include <Common/Geometry/SnapRounding.h>
#include <Common/Geometry/Envelope.h>
#include <Common/Geometry/Measures.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

using BPoint = Geo::Point;
using BBox = Geo::Box;

/// Global discriminators of the `Geometry` Variant. The order is fixed and new geo types are appended.
namespace GeoDisc
{
    constexpr UInt8 LineString = 0;
    constexpr UInt8 MultiLineString = 1;
    constexpr UInt8 MultiPolygon = 2;
    constexpr UInt8 Point = 3;
    constexpr UInt8 Polygon = 4;
    constexpr UInt8 Ring = 5;
    constexpr UInt8 MultiPoint = 6;
    constexpr UInt8 GeometryCollection = 7;
}

/// The Web Mercator projection spans 2^32 units on each axis (the standard XYZ tile scheme).
constexpr double mercator_max = 4294967296.0; /// 2^32
/// Latitude bound of the Web Mercator projection (it diverges at the poles).
constexpr double latitude_limit = 85.05112877980659;
/// The non-clipping path bounds geometry to the window `[-(2^30 - 1), 2^30 - 1]`: every delta between two of its points
/// fits the MVT command stream (at most 2^31 - 1), and `snapRoundRings` gets coordinates of absolute value at most 2^31.
/// 2^30 is the pixel span of the whole world at zoom 18 / extent 4096 (2^18 * 4096), so realistic geometry is validated but
/// never clipped; only geometry projected beyond it (extreme zoom/extent) is.
constexpr double max_unclipped_coordinate = 1073741823.0; /// 2^30 - 1

/// Per-row projection from geographic (lon, lat) degrees to tile-local pixel space.
struct Projection
{
    double tile_x_begin = 0;
    double tile_y_begin = 0;
    double scale = 0;

    void operator()(BPoint & p) const
    {
        const double lon = std::clamp(p.x, -180.0, 180.0);
        const double lat = std::clamp(p.y, -latitude_limit, latitude_limit);
        const double mercator_x = mercator_max * (lon + 180.0) / 360.0;
        const double mercator_y
            = mercator_max * (0.5 - std::log(std::tan((lat + 90.0) / 360.0 * std::numbers::pi)) / (2.0 * std::numbers::pi));
        p.x = (mercator_x - tile_x_begin) * scale;
        p.y = (mercator_y - tile_y_begin) * scale;
    }

    /// Whether all points of `ring` (in degrees) are projected to the outside of `window`, even after rounding to the grid,
    /// found without projecting all of them. The projection is monotone on each axis (`x` grows with the longitude, `y`
    /// falls with the latitude), so the extremes of the coordinates bound the projected ring. The margin covers, many
    /// times over, the errors of `tan` and `log`, which are not correctly rounded.
    [[nodiscard]] bool projectsOutside(const Geo::Ring & ring, const BBox & window) const
    {
        if (ring.empty())
            return false;
        const BBox bounds = Geo::envelope(ring);
        BPoint low(bounds.min_corner.x, bounds.max_corner.y);
        BPoint high(bounds.max_corner.x, bounds.min_corner.y);
        (*this)(low);
        (*this)(high);
        const Float64 margin = 1.0 + scale * 0x1p-12;
        return high.x < window.min_corner.x - margin || low.x > window.max_corner.x + margin || high.y < window.min_corner.y - margin
            || low.y > window.max_corner.y + margin;
    }
};

/// Snap every coordinate of a (tile-space) geometry to the integer pixel grid, matching the MVT geometry model and
/// letting `GROUP BY` collapse sub-pixel duplicates into a single cluster.
/// Rounds to the nearest integer (ties to even, via rint, matching PostGIS) and normalises negative zero to positive
/// zero so coordinates clipped to an axis do not surface as "-0".
inline Float64 roundCoordinate(Float64 value)
{
    const Float64 rounded = std::rint(value);
    return rounded == 0.0 ? 0.0 : rounded;
}

template <typename Geometry>
void roundToGrid(Geometry & geometry)
{
    Geo::forEachPoint(geometry, [](BPoint & p)
    {
        p.x = roundCoordinate(p.x);
        p.y = roundCoordinate(p.y);
    });
}

/// Sutherland-Hodgman clip of a ring against the axis-aligned box `window`. Unlike
/// an intersection of polygons it works on any ring, including self-intersecting ("bow-tie") ones, and it bounds the
/// output coordinates to the box, as `snapRoundRings` requires, for geometry far from the tile. The clipped ring may
/// still be self-intersecting and may include connector edges along the box boundary; `snapRoundRings` repairs it
/// into valid MVT polygons. Clip-introduced crossing points are rounded back to
/// the integer grid (the input ring is already snapped).
Geo::Ring clipRingToBox(Geo::Ring poly, const BBox & window)
{
    /// Drop a duplicate closing vertex; the clip treats the vertex list as implicitly closed.
    if (poly.size() >= 2 && poly.front().x == poly.back().x && poly.front().y == poly.back().y)
        poly.pop_back();

    /// The clip does not change a ring inside the box.
    if (const BBox bounds = Geo::envelope(poly); Geo::coveredBy(bounds.min_corner, window) && Geo::coveredBy(bounds.max_corner, window))
        return poly;

    /// Clip the vertex list against one half-plane: axis 0 = x, axis 1 = y; keep_lower keeps coord >= bound,
    /// otherwise coord <= bound.
    auto clip_edge = [](const Geo::Ring & input, int axis, Float64 bound, bool keep_lower)
    {
        Geo::Ring output;
        const size_t n = input.size();
        if (n == 0)
            return output;
        auto coord = [axis](const BPoint & p) { return axis == 0 ? p.x : p.y; };
        auto inside = [&](const BPoint & p) { return keep_lower ? coord(p) >= bound : coord(p) <= bound; };
        auto intersect = [axis, bound](const BPoint & a, const BPoint & b)
        {
            const Float64 ax = a.x;
            const Float64 ay = a.y;
            const Float64 bx = b.x;
            const Float64 by = b.y;
            if (axis == 0)
            {
                const Float64 t = (bound - ax) / (bx - ax);
                return BPoint(bound, ay + t * (by - ay));
            }
            const Float64 t = (bound - ay) / (by - ay);
            return BPoint(ax + t * (bx - ax), bound);
        };
        for (size_t i = 0; i < n; ++i)
        {
            const BPoint & cur = input[i];
            const BPoint & prev = input[(i + n - 1) % n];
            const bool cur_in = inside(cur);
            if (cur_in)
            {
                if (!inside(prev))
                    output.push_back(intersect(prev, cur));
                output.push_back(cur);
            }
            else if (inside(prev))
            {
                output.push_back(intersect(prev, cur));
            }
        }
        return output;
    };

    poly = clip_edge(poly, 0, window.min_corner.x, true);
    poly = clip_edge(poly, 0, window.max_corner.x, false);
    poly = clip_edge(poly, 1, window.min_corner.y, true);
    poly = clip_edge(poly, 1, window.max_corner.y, false);

    /// Round the clip-introduced crossing points back to the integer grid (the input ring is already snapped).
    roundToGrid(poly);
    return poly;
}

/// Accumulates the per-row tile-space geometries into a `Geometry` (Variant) result column.
struct GeometryVariantBuilder
{
    PointSerializer point;
    MultiPointSerializer multi_point;
    LineStringSerializer line_string;
    MultiLineStringSerializer multi_line_string;
    PolygonSerializer polygon;
    MultiPolygonSerializer multi_polygon;
    RingSerializer ring;
    /// The function does not return collections, but the result type `Geometry` has the alternative, so the column of it stays empty.
    GeometryCollectionSerializer geometry_collection;
    ColumnVariant::ColumnDiscriminators::MutablePtr discriminators = ColumnVariant::ColumnDiscriminators::create();

    void addNull() { discriminators->insertValue(ColumnVariant::NULL_DISCRIMINATOR); }

    void addPoint(const BPoint & p)
    {
        point.add(p);
        discriminators->insertValue(GeoDisc::Point);
    }

    void addMultiPoint(const Geo::MultiPoint & value)
    {
        multi_point.add(value);
        discriminators->insertValue(GeoDisc::MultiPoint);
    }

    void addMultiLineString(const Geo::MultiLineString & value)
    {
        multi_line_string.add(value);
        discriminators->insertValue(GeoDisc::MultiLineString);
    }

    void addMultiPolygon(const Geo::MultiPolygon & value)
    {
        multi_polygon.add(value);
        discriminators->insertValue(GeoDisc::MultiPolygon);
    }

    ColumnPtr finalize()
    {
        Columns columns;
        columns.push_back(line_string.finalize());        /// 0 LineString
        columns.push_back(multi_line_string.finalize());  /// 1 MultiLineString
        columns.push_back(multi_polygon.finalize());      /// 2 MultiPolygon
        columns.push_back(point.finalize());              /// 3 Point
        columns.push_back(polygon.finalize());            /// 4 Polygon
        columns.push_back(ring.finalize());               /// 5 Ring
        columns.push_back(multi_point.finalize());        /// 6 MultiPoint
        columns.push_back(geometry_collection.finalize()); /// 7 GeometryCollection
        return ColumnVariant::create(std::move(discriminators), columns);
    }
};

/// MVTEncodeGeom(geometry, zoom, tile_x, tile_y[, extent[, buffer[, clip]]]) -> Geometry
///
/// Projects a geometry (in geographic lon/lat) into the tile-local pixel space of the slippy-map tile identified by
/// zoom/tile_x/tile_y, snaps it to the integer pixel grid, optionally clips it to the tile expanded by `buffer` pixels,
/// and returns the tile-space geometry as a `Geometry` (NULL when the geometry falls entirely outside the clip window). The
/// result feeds the aggregate function `MVTEncode`. Analogue of PostGIS `ST_AsMVTGeom` (registered alias `ST_AsMVTGeom`).
class FunctionMVTEncodeGeom final : public IFunction
{
public:
    static constexpr auto name = "MVTEncodeGeom";

    static constexpr UInt64 default_extent = 4096;
    static constexpr UInt64 default_buffer = 1;
    static constexpr Int64 max_extent_or_buffer = std::numeric_limits<Int32>::max();

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionMVTEncodeGeom>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    /// Disabled: the result `Geometry` (a Variant) cannot be wrapped in Nullable, so the default null adaptor would
    /// strip nullability and evaluate null rows with the default value, leaking a spurious feature. Nullability is
    /// handled explicitly in executeImpl (any null argument yields a NULL geometry for that row).
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() < 4 || arguments.size() > 7)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Function {} requires 4 to 7 arguments (geometry, zoom, tile_x, tile_y[, extent[, buffer[, clip]]]), got {}",
                getName(),
                arguments.size());

        const auto geometry_type = removeNullable(arguments[0].type);
        if (geometry_type->getName() != "Geometry" && !getGeometryColumnTypeFromDataType(geometry_type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The first argument of function {} must be a geometry (Point, MultiPoint, LineString, MultiLineString, Ring, Polygon, "
                "MultiPolygon or Geometry), got {}",
                getName(),
                arguments[0].type->getName());

        /// zoom, tile_x, tile_y, extent, buffer and clip must be unsigned integers (matching MVTBoundingBox); accepting
        /// arbitrary numeric types would silently truncate fractional values such as a zoom of 1.9 to 1.
        for (size_t i = 1; i < arguments.size(); ++i)
            if (!isNativeUInt(removeNullable(arguments[i].type)))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Argument #{} of function {} must be an unsigned integer, got {}",
                    i + 1,
                    getName(),
                    arguments[i].type->getName());

        return DataTypeFactory::instance().get("Geometry");
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        /// Repairing one large polygon can take long: the query can be cancelled in the middle of it.
        const auto check_cancellation = makeCancellationCheck(getName());
        CancellationBudget cancellation(check_cancellation);

        auto full = arguments;
        for (auto & a : full)
            a.column = a.column->convertToFullColumnIfConst();

        /// Null propagation is handled here (the default adaptor is disabled): a row is NULL if any argument is NULL,
        /// and such rows emit a NULL geometry. Read from the unwrapped (nested) columns for the remaining rows.
        NullMap null_rows(input_rows_count, 0);
        bool has_nulls = false;
        for (auto & a : full)
        {
            if (const auto * nullable = checkAndGetColumn<ColumnNullable>(a.column.get()))
            {
                if (auto map = nullable->tryGetNullMapData())
                {
                    has_nulls = true;
                    for (size_t row = 0; row < input_rows_count; ++row)
                        null_rows[row] |= (*map)[row];
                }
                a.column = nullable->getNestedColumnPtr();
            }
        }

        const IColumn & col_zoom = *full[1].column;
        const IColumn & col_tile_x = *full[2].column;
        const IColumn & col_tile_y = *full[3].column;
        const bool has_extent = full.size() >= 5;
        const bool has_buffer = full.size() >= 6;
        const bool has_clip = full.size() >= 7;
        const IColumn * col_extent = has_extent ? full[4].column.get() : nullptr;
        const IColumn * col_buffer = has_buffer ? full[5].column.get() : nullptr;
        const IColumn * col_clip = has_clip ? full[6].column.get() : nullptr;

        GeometryVariantBuilder builder;

        /// Resolve, per row, the projection and clip window, then dispatch on the geometry kind.
        auto row_context = [&](size_t row, Projection & projection, BBox & box, bool & clip)
        {
            const UInt64 zoom = col_zoom.getUInt(row);
            if (zoom > 32)
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The zoom argument ({}) of function {} must be in [0, 32]", zoom, getName());

            const UInt64 extent = has_extent ? col_extent->getUInt(row) : default_extent;
            if (extent == 0 || extent > static_cast<UInt64>(max_extent_or_buffer))
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The extent argument of function {} must be in [1, {}]", getName(), max_extent_or_buffer);

            const UInt64 buffer = has_buffer ? col_buffer->getUInt(row) : default_buffer;
            if (buffer > static_cast<UInt64>(max_extent_or_buffer))
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The buffer argument of function {} must be in [0, {}]", getName(), max_extent_or_buffer);

            clip = has_clip ? (col_clip->getUInt(row) != 0) : true;

            /// When clipping, coordinates lie in [-buffer, extent + buffer], so a segment across the buffered tile can
            /// have a delta of extent + 2 * buffer; require it to fit Int32 so the clipped result is always encodable by
            /// MVTEncode. With clipping disabled the buffer is unused, and any out-of-range coordinate or delta is
            /// rejected by MVTEncode instead.
            if (clip && extent + 2 * buffer > static_cast<UInt64>(max_extent_or_buffer))
                throw Exception(
                    ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                    "extent + 2 * buffer ({}) of function {} must not exceed {} so the clipped geometry fits the MVT command stream",
                    extent + 2 * buffer, getName(), max_extent_or_buffer);

            const UInt64 tile_x = col_tile_x.getUInt(row);
            const UInt64 tile_y = col_tile_y.getUInt(row);
            const UInt64 num_tiles = UInt64{1} << zoom;
            if (tile_x >= num_tiles || tile_y >= num_tiles)
                throw Exception(
                    ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                    "The tile indices (tile_x = {}, tile_y = {}) of function {} must be less than 2^zoom = {}",
                    tile_x, tile_y, getName(), num_tiles);

            const double tile_size = std::exp2(static_cast<double>(32 - zoom));
            projection = Projection{static_cast<double>(tile_x) * tile_size, static_cast<double>(tile_y) * tile_size, static_cast<double>(extent) / tile_size};
            const double lo = -static_cast<double>(buffer);
            const double hi = static_cast<double>(extent) + static_cast<double>(buffer);
            box = BBox(BPoint(lo, lo), BPoint(hi, hi));
        };

        /// Process one geometry of a concrete Boost type into the result builder.
        auto process_point = [&](BPoint p, const Projection & projection, const BBox & box, bool clip)
        {
            projection(p);
            /// Snap to the integer pixel grid before clipping, so a coordinate a fraction of a pixel outside the
            /// tile rounds onto the boundary pixel and is kept rather than dropped.
            p.x = roundCoordinate(p.x);
            p.y = roundCoordinate(p.y);
            if (clip && !Geo::coveredBy(p, box))
            {
                builder.addNull();
                return;
            }
            builder.addPoint(p);
        };

        auto process_multipoint = [&](const Geo::MultiPoint & points, const Projection & projection, const BBox & box, bool clip)
        {
            /// Snap to the integer pixel grid before clipping (see process_point). Clipping a point set
            /// keeps the points inside the window and drops the rest.
            Geo::MultiPoint result;
            result.reserve(points.size());
            for (BPoint p : points)
            {
                projection(p);
                p.x = roundCoordinate(p.x);
                p.y = roundCoordinate(p.y);
                if (clip && !Geo::coveredBy(p, box))
                    continue;
                result.push_back(p);
            }
            if (result.empty())
            {
                builder.addNull();
                return;
            }
            builder.addMultiPoint(result);
        };

        auto process_lines = [&](Geo::MultiLineString lines, const Projection & projection, const BBox & box, bool clip)
        {
            Geo::forEachPoint(lines, projection);
            /// Snap to the integer pixel grid before clipping (see process_point), then round again after clipping
            /// because intersecting with the box can introduce fractional crossing points on its edges.
            roundToGrid(lines);
            Geo::MultiLineString result;
            if (clip)
                result = Geo::clipLinesByBox(lines, box);
            else
                result = std::move(lines);
            /// A single empty input is wrapped into a Multi container holding one empty element, so the
            /// container is non-empty despite having no vertices; check the vertex count to map it to NULL.
            if (Geo::pointCount(result) == 0)
            {
                builder.addNull();
                return;
            }
            roundToGrid(result);
            builder.addMultiLineString(result);
        };

        auto process_polygons = [&](const Geo::MultiPolygon & polygons, const Projection & projection, const BBox & box, bool clip)
        {
            /// A single empty input is wrapped into a Multi container holding one empty element, so the
            /// container is non-empty despite having no vertices; check the vertex count to map it to NULL.
            if (Geo::pointCount(polygons) == 0)
            {
                builder.addNull();
                return;
            }

            /// Every ring is Sutherland-Hodgman clipped to the window (the tile-plus-buffer box when clipping, otherwise
            /// the 2^30 window, so realistic geometry is validated but not clipped), then `snapRoundRings` repairs
            /// self-intersections and nested rings into MVT-valid polygons. The even-odd fill rule resolves
            /// self-intersections independently of the input ring winding.
            const BBox window = clip ? box
                                     : BBox(BPoint(-max_unclipped_coordinate, -max_unclipped_coordinate),
                                            BPoint(max_unclipped_coordinate, max_unclipped_coordinate));

            Geo::Vector<Geo::Ring> rings;
            auto add_clipped = [&](const Geo::Ring & ring)
            {
                cancellation.chargeUnits(ring.size() + 1);
                /// The clip would remove the ring: most rings of a large polygon are far from a tile.
                if (projection.projectsOutside(ring, window))
                    return;
                Geo::Ring projected = ring;
                Geo::forEachPoint(projected, projection);
                /// Snap to the integer pixel grid before clipping (clip-vs-snap ordering, matching PostGIS).
                roundToGrid(projected);
                Geo::Ring clipped = clipRingToBox(std::move(projected), window);
                if (clipped.size() >= 3)
                    rings.push_back(std::move(clipped));
            };
            for (const auto & poly : polygons)
            {
                add_clipped(poly.outer);
                for (const auto & inner : poly.inners)
                    add_clipped(inner);
            }

            Geo::MultiPolygon result;
            Geo::snapRoundRings(rings, result, &cancellation);
            if (result.empty())
            {
                builder.addNull();
                return;
            }
            Geo::correct<Geo::Cartesian>(result);
            builder.addMultiPolygon(result);
        };

        /// Dispatch a single Boost geometry value (the right overload is chosen by type).
        auto dispatch = [&](const BPoint & g, const Projection & pr, const BBox & b, bool c) { process_point(g, pr, b, c); };
        auto dispatch_line = [&](const Geo::LineString & g, const Projection & pr, const BBox & b, bool c)
        {
            Geo::MultiLineString m;
            m.push_back(g);
            process_lines(std::move(m), pr, b, c);
        };
        auto dispatch_mline = [&](const Geo::MultiLineString & g, const Projection & pr, const BBox & b, bool c) { process_lines(g, pr, b, c); };
        auto dispatch_mpoint = [&](const Geo::MultiPoint & g, const Projection & pr, const BBox & b, bool c) { process_multipoint(g, pr, b, c); };
        auto dispatch_ring = [&](const Geo::Ring & g, const Projection & pr, const BBox & b, bool c)
        {
            Geo::Polygon poly;
            poly.outer = g;
            Geo::MultiPolygon m;
            m.push_back(std::move(poly));
            process_polygons(m, pr, b, c);
        };
        auto dispatch_polygon = [&](const Geo::Polygon & g, const Projection & pr, const BBox & b, bool c)
        {
            Geo::MultiPolygon m;
            m.push_back(g);
            process_polygons(m, pr, b, c);
        };
        auto dispatch_mpolygon = [&](const Geo::MultiPolygon & g, const Projection & pr, const BBox & b, bool c) { process_polygons(g, pr, b, c); };

        const auto geometry_type = removeNullable(arguments[0].type);

        if (geometry_type->getName() == "Geometry")
        {
            const auto & variant = assert_cast<const ColumnVariant &>(*full[0].column);

            /// Convert each present sub-column to Boost once, then index by (discriminator, offset) per row.
            const auto convert_sub = [&](UInt8 disc, auto converter) -> decltype(converter(ColumnPtr{}))
            {
                return converter(variant.getVariantPtrByGlobalDiscriminator(disc));
            };
            auto points = convert_sub(GeoDisc::Point, [](ColumnPtr c) { return c ? ColumnToPointsConverter::convert(c) : VectorWithMemoryTracking<BPoint>{}; });
            auto lines = convert_sub(GeoDisc::LineString, [](ColumnPtr c) { return c ? ColumnToLineStringsConverter::convert(c) : VectorWithMemoryTracking<Geo::LineString>{}; });
            auto mlines = convert_sub(GeoDisc::MultiLineString, [](ColumnPtr c) { return c ? ColumnToMultiLineStringsConverter::convert(c) : VectorWithMemoryTracking<Geo::MultiLineString>{}; });
            auto mpoints = convert_sub(GeoDisc::MultiPoint, [](ColumnPtr c) { return c ? ColumnToMultiPointsConverter::convert(c) : VectorWithMemoryTracking<Geo::MultiPoint>{}; });
            auto rings = convert_sub(GeoDisc::Ring, [](ColumnPtr c) { return c ? ColumnToRingsConverter::convert(c) : VectorWithMemoryTracking<Geo::Ring>{}; });
            auto polygons = convert_sub(GeoDisc::Polygon, [](ColumnPtr c) { return c ? ColumnToPolygonsConverter::convert(c) : VectorWithMemoryTracking<Geo::Polygon>{}; });
            auto mpolygons = convert_sub(GeoDisc::MultiPolygon, [](ColumnPtr c) { return c ? ColumnToMultiPolygonsConverter::convert(c) : VectorWithMemoryTracking<Geo::MultiPolygon>{}; });

            for (size_t row = 0; row < input_rows_count; ++row)
            {
                if (has_nulls && null_rows[row])
                {
                    builder.addNull();
                    continue;
                }
                const UInt8 disc = variant.globalDiscriminatorAt(row);
                if (disc == ColumnVariant::NULL_DISCRIMINATOR)
                {
                    builder.addNull();
                    continue;
                }
                Projection projection; BBox box; bool clip = false;
                row_context(row, projection, box, clip);
                const size_t off = variant.offsetAt(row);
                switch (disc)
                {
                    case GeoDisc::Point: dispatch(points[off], projection, box, clip); break;
                    case GeoDisc::LineString: dispatch_line(lines[off], projection, box, clip); break;
                    case GeoDisc::MultiLineString: dispatch_mline(mlines[off], projection, box, clip); break;
                    case GeoDisc::MultiPoint: dispatch_mpoint(mpoints[off], projection, box, clip); break;
                    case GeoDisc::Ring: dispatch_ring(rings[off], projection, box, clip); break;
                    case GeoDisc::Polygon: dispatch_polygon(polygons[off], projection, box, clip); break;
                    case GeoDisc::MultiPolygon: dispatch_mpolygon(mpolygons[off], projection, box, clip); break;
                    case GeoDisc::GeometryCollection:
                        /// A feature of a vector tile has one geometry type, and a collection can have members of different types.
                        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Function {} does not support the geometry type GeometryCollection", getName());
                    default: builder.addNull(); break;
                }
            }
        }
        else
        {
            callOnGeometryDataType(geometry_type, [&](const auto & converter_type)
            {
                using Converter = std::decay_t<decltype(converter_type)>::Type;
                auto geometries = Converter::convert(full[0].column);
                for (size_t row = 0; row < input_rows_count; ++row)
                {
                    if (has_nulls && null_rows[row])
                    {
                        builder.addNull();
                        continue;
                    }
                    Projection projection; BBox box; bool clip = false;
                    row_context(row, projection, box, clip);
                    if constexpr (std::is_same_v<Converter, ColumnToPointsConverter>)
                        dispatch(geometries[row], projection, box, clip);
                    else if constexpr (std::is_same_v<Converter, ColumnToLineStringsConverter>)
                        dispatch_line(geometries[row], projection, box, clip);
                    else if constexpr (std::is_same_v<Converter, ColumnToMultiLineStringsConverter>)
                        dispatch_mline(geometries[row], projection, box, clip);
                    else if constexpr (std::is_same_v<Converter, ColumnToMultiPointsConverter>)
                        dispatch_mpoint(geometries[row], projection, box, clip);
                    else if constexpr (std::is_same_v<Converter, ColumnToRingsConverter>)
                        dispatch_ring(geometries[row], projection, box, clip);
                    else if constexpr (std::is_same_v<Converter, ColumnToPolygonsConverter>)
                        dispatch_polygon(geometries[row], projection, box, clip);
                    else if constexpr (std::is_same_v<Converter, ColumnToMultiPolygonsConverter>)
                        dispatch_mpolygon(geometries[row], projection, box, clip);
                }
            });
        }

        return builder.finalize();
    }
};

}

REGISTER_FUNCTION(MVTEncodeGeom)
{
    FunctionDocumentation::Description description = R"(
Projects a geometry given in geographic coordinates (longitude/latitude) into the tile-local pixel space of the
slippy-map tile identified by `zoom`, `tile_x` and `tile_y`, snaps it to the integer pixel grid, optionally clips it
to the tile, and returns the tile-space geometry as a `Geometry`.

The projection is Web Mercator over the full `UInt32` coordinate range; the origin is the tile's top-left corner with the
y axis pointing downwards (the Mapbox Vector Tile convention). When `clip` is enabled (the default) the geometry is
clipped to the tile expanded by `buffer` pixels, and geometries that fall entirely outside become `NULL`. The result is
intended to be passed to the aggregate function `MVTEncode`. This function is the analogue of PostGIS `ST_AsMVTGeom`.

Supported input geometry types are `Point`, `MultiPoint`, `LineString`, `MultiLineString`, `Ring`, `Polygon`, `MultiPolygon` and the
`Geometry` variant.
    )";
    FunctionDocumentation::Syntax syntax = "MVTEncodeGeom(geometry, zoom, tile_x, tile_y[, extent[, buffer[, clip]]])";
    FunctionDocumentation::Arguments arguments = {
        {"geometry", "Geometry in longitude/latitude degrees.", {"Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon", "Geometry"}},
        {"zoom", "Slippy-map zoom level, in the range `[0, 32]`.", {"UInt8"}},
        {"tile_x", "Tile column index, in the range `[0, 2^zoom - 1]`.", {"UInt32"}},
        {"tile_y", "Tile row index, in the range `[0, 2^zoom - 1]`.", {"UInt32"}},
        {"extent", "Optional tile extent in pixels per side. Defaults to `4096`.", {"UInt32"}},
        {"buffer", "Optional clip buffer in pixels. Defaults to `1`.", {"UInt32"}},
        {"clip", "Optional flag; when nonzero (default) the geometry is clipped to the tile plus buffer.", {"UInt8"}},
    };
    FunctionDocumentation::ReturnedValue returned_value
        = {"Returns the tile-space geometry, or `NULL` if it is fully clipped out.", {"Geometry"}};
    FunctionDocumentation::Examples examples = {
        {
            "Project a point into a tile",
            "SELECT MVTEncodeGeom((13.37, 52.52)::Point, 10, 550, 335)",
            R"(
┌─MVTEncodeGeom(CAST('(13.37, 52.52)', 'Point'), 10, 550, 335)─┐
│ (124,3384)                                                   │
└──────────────────────────────────────────────────────────────┘
)",
        },
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 7};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionMVTEncodeGeom>(documentation);
    factory.registerAlias("ST_AsMVTGeom", FunctionMVTEncodeGeom::name, FunctionFactory::Case::InsensitiveKeepName);
}

}
