#include <Functions/geometryFunctions.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Geometry/ValidityOGC.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeFactory.h>

#include <limits>

namespace DB
{

namespace
{

/// The work memory of the check, so that a column of small polygons is checked without an allocation for every row.
class ValidityState final : public GeometryFunctionState
{
public:
    Geo::ValidityWorkspace workspace;
};

Geo::ValidityResult checkValidity(const Geo::GeometryView & geometry, Int64 flags, ValidityState & state)
{
    /// Only the lowest bit of the flags has a meaning, and the other ones are ignored, as in PostGIS.
    return Geo::checkValidity(geometry, (flags & 1) != 0, state.workspace);
}

/// A collection is valid if its members are, and what is reported is the first member that is not valid, as in PostGIS.
Geo::ValidityResult checkValidity(const Geo::CollectionView & geometry, Int64 flags, ValidityState & state)
{
    Geo::ValidityResult result;
    for (const Geo::GeometryView & member : geometry.members)
    {
        Geo::checkInterrupt();
        result = checkValidity(member, flags, state);
        if (!result.valid)
            break;
    }
    return result;
}

bool geometryIsValid(const Geo::GeometryView & geometry, ValidityState & state)
{
    return checkValidity(geometry, 0, state).valid;
}

bool geometryIsValidWithFlags(const Geo::GeometryView & geometry, Int64 flags, ValidityState & state)
{
    return checkValidity(geometry, flags, state).valid;
}

void geometryIsValidReason(const Geo::CollectionView & geometry, ValidityState & state, String & result)
{
    Geo::writeValidityReason(checkValidity(geometry, 0, state), result);
}

/// The variant with the flags returns the text without the location: this is what PostGIS does.
void geometryIsValidReasonWithFlags(const Geo::CollectionView & geometry, Int64 flags, ValidityState & state, String & result)
{
    result = Geo::validityErrorText(checkValidity(geometry, flags, state).error);
}

DataTypePtr geometryIsValidDetailType()
{
    return DataTypeFactory::instance().get("Tuple(valid Bool, reason String, location Point)");
}

void geometryIsValidDetailWithFlags(const Geo::CollectionView & geometry, Int64 flags, ValidityState & state, IColumn & result)
{
    const Geo::ValidityResult validity = checkValidity(geometry, flags, state);

    /// A valid geometry has no reason and no location: an empty string and the empty point.
    std::string_view reason;
    Geo::Point location(std::numeric_limits<Float64>::quiet_NaN(), std::numeric_limits<Float64>::quiet_NaN());
    if (!validity.valid)
    {
        reason = Geo::validityErrorText(validity.error);
        location = validity.location;
    }

    auto & tuple = assert_cast<ColumnTuple &>(result);
    assert_cast<ColumnUInt8 &>(tuple.getColumn(0)).insertValue(validity.valid);
    assert_cast<ColumnString &>(tuple.getColumn(1)).insertData(reason.data(), reason.size());
    auto & point = assert_cast<ColumnTuple &>(tuple.getColumn(2));
    assert_cast<ColumnFloat64 &>(point.getColumn(0)).insertValue(location.x);
    assert_cast<ColumnFloat64 &>(point.getColumn(1)).insertValue(location.y);
}

void geometryIsValidDetail(const Geo::CollectionView & geometry, ValidityState & state, IColumn & result)
{
    geometryIsValidDetailWithFlags(geometry, 0, state, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsValidity)
{
    const FunctionDocumentation::Argument geometry_argument{"geometry", "A geometry.", {"Geometry", "String"}};
    const FunctionDocumentation::Argument flags_argument{
        "flags",
        "Optional, `0` by default. If the lowest bit is set (`1`), a ring may touch itself in a point when the part "
        "that it cuts off is outside of the polygon. The other bits are ignored.",
        {"(U)Int*"}};

    /// The check must see the geometry as it is stored: the kernel closes a ring that is not closed itself,
    /// and reports a NaN or an infinite coordinate as an error of the geometry instead of an exception.
    GeometryFunctionOptions as_stored;
    as_stored.correction = RingCorrection::None;
    as_stored.check_finite = false;

    GeometryFunctionOptions as_stored_with_detail = as_stored;
    as_stored_with_detail.custom_result_type = &geometryIsValidDetailType;

    registerGeometryFunction<&geometryIsValid, &geometryIsValidWithFlags>(
        factory,
        "geometryIsValid",
        geometryFunctionDocumentation(
            R"(
Returns whether a geometry is valid as the OGC Simple Features standard defines it, the same as `ST_IsValid` of PostGIS.

A geometry is valid if all of this holds:
- every coordinate is a finite number;
- a line has at least two different points;
- a ring of a polygon has at least four points, counting its closing point and not counting the points that repeat the previous one;
- the rings of a polygon, and of all polygons of a multi-polygon, do not cross each other and do not run along each other, and no ring crosses itself, touches itself or runs along itself. Different rings may touch each other in separate points;
- every hole is inside the exterior ring of its polygon, and no hole is inside another hole;
- no polygon of a multi-polygon is inside another one, unless it is in a hole of it;
- the interior of every polygon is connected: the rings that touch each other do not cut a part of it off.

So points with finite coordinates are always valid, and a line may cross itself (see `geometryIsSimple` for that). The direction of the rings does not matter. An empty geometry is valid.

If the lowest bit of `flags` is set, a ring may touch itself in a point when the part that it cuts off is outside of the polygon: an exterior ring that touches itself and so forms a hole, or a hole that touches itself and so is two holes with a common point. Some software, such as the one of ESRI, writes polygons this way. The answer is the one of PostGIS also for a ring that is two parts of the polygon with a common point, where it depends on the direction of the ring.

The geometry is checked as it is stored, and this is where the function differs from PostGIS:
- a ring whose last point is not its first point is checked as if it were closed, because a `Ring` and the rings of a `Polygon` in ClickHouse often do not repeat the first point. PostGIS does not take such a ring;
- a `Point` with a NaN coordinate is the empty point, so it is valid, while PostGIS says that it is not. NaN in a geometry of another type and an infinite coordinate in any geometry make it invalid;
- a line of one point, a ring that has fewer than four points with its closing point, and a polygon that has holes and an empty exterior ring are geometries here, and invalid ones. PostGIS does not take them.

The check usually takes O(n log n) time for a geometry of n points. It is slower, up to quadratic, for a geometry with many long pieces whose bounding boxes all overlap, such as long spikes side by side, and for thousands of rings that all touch each other or are all nested in each other.

`geometryIsValidReason` and `geometryIsValidDetail` tell what is wrong with a geometry and where.
)",
            "geometryIsValid(geometry[, flags])",
            {geometry_argument, flags_argument},
            {"`1` if the geometry is valid, `0` otherwise. `NULL` if an argument is `NULL`.", {"UInt8", "Nullable(UInt8)"}},
            {{"A square and a polygon that crosses itself",
              "SELECT geometryIsValid('POLYGON((0 0,10 0,10 10,0 10,0 0))') AS square, "
              "geometryIsValid('POLYGON((0 0,10 10,10 0,0 10,0 0))') AS crosses_itself",
              "1\t0"},
             {"An exterior ring that touches itself and forms a hole",
              "SELECT geometryIsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))') AS by_default, "
              "geometryIsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 1) AS with_the_flag",
              "0\t1"},
             {"A ring that does not repeat its first point",
              "SELECT geometryIsValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10)] AS Ring)) AS valid",
              "1"}}),
        withCollections(as_stored, GeometryCollectionPolicy::All));
    registerPostGISAliases(factory, "geometryIsValid", {"ST_IsValid"});

    registerGeometryFunction<&geometryIsValidReason, &geometryIsValidReasonWithFlags>(
        factory,
        "geometryIsValidReason",
        geometryFunctionDocumentation(
            R"(
Returns a text that tells whether a geometry is valid and, if it is not, what is wrong with it and where, the same as `ST_IsValidReason` of PostGIS. See `geometryIsValid` for what a valid geometry is and for the meaning of `flags`.

The text is `Valid Geometry` for a valid geometry. Otherwise it is one of these, followed by the place of the error in square brackets, like `Self-intersection[5 5]`:
- `Invalid Coordinate`: a coordinate is NaN or infinite;
- `Too few points in geometry component`: a line has fewer than two different points, or a ring has fewer than four points, counting its closing point and not counting the points that repeat the previous one;
- `Self-intersection`: two rings cross each other or run along each other, or a ring crosses itself or runs along itself;
- `Ring Self-intersection`: a ring touches itself in a point;
- `Hole lies outside shell`: a hole is not inside the exterior ring of its polygon;
- `Holes are nested`: a hole is inside another hole;
- `Nested shells`: a polygon of a multi-polygon is inside another one;
- `Interior is disconnected`: the rings that touch each other cut a part of the interior of a polygon off.

The coordinates of the place are written with 15 significant digits. With the argument `flags` the text has no place of the error, as in PostGIS; `geometryIsValidDetail` returns the place in this case too.

Only one error is reported for a geometry that has several. It is the one that PostGIS reports, with its place, if the rings of the geometry consist of no more than 16 monotone pieces in total (a monotone piece is a run of consecutive segments along which neither coordinate changes its direction; a convex ring has about four). For a larger geometry with several errors, another one of its errors can be reported. Whether the geometry is valid never differs.

The other differences from PostGIS are the ones of `geometryIsValid`: a ring that is not closed is checked as if it were closed; a `Point` with a NaN coordinate is the empty point, which is valid; a line of one point and a ring that has fewer than four points with its closing point give `Too few points in geometry component`; a polygon that has holes and an empty exterior ring gives `Hole lies outside shell`.
)",
            "geometryIsValidReason(geometry[, flags])",
            {geometry_argument, flags_argument},
            {"`Valid Geometry`, or what is wrong with the geometry. `NULL` if an argument is `NULL`.", {"String", "Nullable(String)"}},
            {{"A polygon that crosses itself",
              "SELECT geometryIsValidReason('POLYGON((0 0,10 10,10 0,0 10,0 0))') AS reason",
              "Self-intersection[5 5]"},
             {"A hole outside of the polygon and a valid geometry",
              "SELECT geometryIsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,21 20,21 21,20 21,20 20))') AS hole, "
              "geometryIsValidReason('LINESTRING(0 0,1 1)') AS line",
              "Hole lies outside shell[20 20]\tValid Geometry"},
             {"With the flags the place of the error is not written",
              "SELECT geometryIsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))', 0) AS reason",
              "Nested shells"}}),
        as_stored);
    registerPostGISAliases(factory, "geometryIsValidReason", {"ST_IsValidReason"});

    registerGeometryFunction<&geometryIsValidDetail, &geometryIsValidDetailWithFlags>(
        factory,
        "geometryIsValidDetail",
        geometryFunctionDocumentation(
            R"(
Returns whether a geometry is valid together with what is wrong with it and where, as a tuple; the same as `ST_IsValidDetail` of PostGIS. See `geometryIsValid` for what a valid geometry is and for the meaning of `flags`.

The elements of the tuple:
- `valid`: whether the geometry is valid, what `geometryIsValid` returns;
- `reason`: what is wrong with the geometry, one of the texts that `geometryIsValidReason` lists, without the place of the error. An empty string for a valid geometry;
- `location`: the place of the error. The empty point, `(nan, nan)`, for a valid geometry.

PostGIS returns `NULL` as `reason` and as `location` of a valid geometry, and here they are an empty string and the empty point. If an argument is `NULL`, the whole tuple is `NULL`. The other differences from PostGIS are the ones of `geometryIsValid` and `geometryIsValidReason`.
)",
            "geometryIsValidDetail(geometry[, flags])",
            {geometry_argument, flags_argument},
            {"The tuple of `valid`, `reason` and `location`. `NULL` if an argument is `NULL`.",
             {"Tuple(valid Bool, reason String, location Point)", "Nullable(Tuple(valid Bool, reason String, location Point))"}},
            {{"A polygon that crosses itself",
              "SELECT geometryIsValidDetail('POLYGON((0 0,10 10,10 0,0 10,0 0))') AS detail",
              "(false,'Self-intersection',(5,5))"},
             {"The elements of the tuple",
              "SELECT geometryIsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,21 20,21 21,20 21,20 20))') AS detail, "
              "detail.valid, detail.reason, detail.location",
              "(false,'Hole lies outside shell',(20,20))\tfalse\tHole lies outside shell\t(20,20)"},
             {"A valid geometry", "SELECT geometryIsValidDetail('POINT(1 2)') AS detail", "(true,'',(nan,nan))"}}),
        as_stored_with_detail);
    registerPostGISAliases(factory, "geometryIsValidDetail", {"ST_IsValidDetail"});
}

}
