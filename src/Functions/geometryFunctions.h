#pragma once

#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>

#include <Columns/IColumn.h>
#include <Common/Geometry/Collection.h>
#include <Common/Geometry/Collections.h>
#include <Common/Geometry/Geometry.h>

#include <array>
#include <concepts>
#include <initializer_list>
#include <memory>
#include <optional>
#include <source_location>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

/** The functions of geometries of any type: the common part.
  *
  * A function is written as a plain function of the geometries and the other arguments of one row, for example
  *
  *     Float64 azimuth(const Geo::GeometryView & from, const Geo::GeometryView & to);
  *     bool centroid(const Geo::GeometryView & geometry, Geo::Point & result);
  *     void buffer(const Geo::GeometryView & geometry, Float64 distance, std::string_view parameters, Geo::Geometry & result);
  *
  * and is registered with `registerGeometryFunction`. The types of its parameters say what the SQL function takes
  * and what it returns:
  *
  *     const Geo::GeometryView &   a geometry: a value of a geometry data type (`Point`, ... `MultiPolygon`), of `Geometry`,
  *                                 or a `String` with WKT, EWKT, WKB, EWKB or hexadecimal EWKB;
  *     std::span<const Geo::GeometryView>   an array of geometries (the NULL elements are skipped, or are empty points
  *                                 with the option `null_elements_as_empty`);
  *     GeometrySRID                (right after a geometry) not an argument of the SQL function: the spatial reference
  *                                 identifier of that geometry, which only a string with EWKT or EWKB has;
  *     State &                     (`State` is a class derived from `GeometryFunctionState`) not an argument of the SQL
  *                                 function: an object that the function keeps between the rows, see `GeometryFunctionState`;
  *     Float64, Int64, UInt64, bool, std::string_view   a number (a `UInt64` only takes an unsigned one), a Bool, a String;
  *     Geo::Geometry &             (the last parameter) the function returns a geometry;
  *     Geo::Point &                (the last parameter) the function returns a point;
  *     Geo::Vector<Geo::Geometry> &   (the last parameter) the function returns an array of geometries;
  *     String &                    (the last parameter) the function returns a String;
  *     IColumn &                   (the last parameter) the function appends one value of its own result type.
  *
  * A function without such a last parameter returns a number or a Bool: its return value. With `std::optional`
  * of it, or with `bool` for a function that has the last parameter for the result, the function can return no result
  * for a row.
  *
  * NULLs and types follow one rule for all functions:
  * - If no geometry argument is `Geometry` or `String` and no argument is `Nullable`, the types of the geometries
  *   are known from the query and no row is NULL. Then a number is returned as it is, and a row without a result gets
  *   NaN, zero or an empty value. A geometry is returned as the data type the function declares (`result_kind`),
  *   and as `Geometry` if the type depends on the data.
  * - Otherwise a row can be NULL and can hold a geometry of any type, so the result is `Nullable` (or `Geometry`,
  *   which has NULL): it is NULL for a NULL argument and for a row without a result, as in PostGIS.
  * An array of geometries is returned as an array in both cases: it is empty for a row without a result.
  *
  * Several functions can be registered under one name if they differ by the number or the types of the arguments.
  */

namespace DB
{

/// The kinds of geometries as a bit mask, to say which ones an argument can be.
namespace GeometryKinds
{
    constexpr UInt8 Point = 1 << static_cast<UInt8>(GeometryKind::Point);
    constexpr UInt8 MultiPoint = 1 << static_cast<UInt8>(GeometryKind::MultiPoint);
    constexpr UInt8 LineString = 1 << static_cast<UInt8>(GeometryKind::LineString);
    constexpr UInt8 MultiLineString = 1 << static_cast<UInt8>(GeometryKind::MultiLineString);
    constexpr UInt8 Ring = 1 << static_cast<UInt8>(GeometryKind::Ring);
    constexpr UInt8 Polygon = 1 << static_cast<UInt8>(GeometryKind::Polygon);
    constexpr UInt8 MultiPolygon = 1 << static_cast<UInt8>(GeometryKind::MultiPolygon);

    constexpr UInt8 Pointlike = Point | MultiPoint;
    constexpr UInt8 Linear = LineString | MultiLineString;
    constexpr UInt8 Areal = Ring | Polygon | MultiPolygon;
    constexpr UInt8 Any = Pointlike | Linear | Areal;
}

enum class GeometryFunctionArgument : UInt8
{
    Geometry,
    GeometryArray,
    Float64,
    Int64,
    UInt64,
    Bool,
    String,
};

enum class GeometryFunctionResult : UInt8
{
    Geometry,
    Point,
    GeometryArray,
    Float64,
    Int64,
    UInt64,
    Bool,
    String,
    Custom,
};

/// The spatial reference identifier of a geometry: zero if it has none. Geometries do not keep it, so only
/// a geometry that is given as a string with EWKT or EWKB (`SRID=4326;POINT(1 2)`) has one.
struct GeometrySRID
{
    Int32 value = 0;
};

/// What a function with a state is told before the rows of a block.
struct GeometryFunctionBlock
{
    /// By the position of the argument: the geometry of an argument that has the same geometry in every row of the block
    /// (a constant), and a null pointer for the other arguments. The views are valid until the end of the block.
    std::span<const Geo::GeometryView * const> constant_geometries;
};

/** What a function keeps between the rows: the memory it works in, so that it is not allocated for every row,
  * and what it prepares for a constant argument, such as an index of a polygon that every row is compared with.
  * A function gets it as a parameter `State &`, where `State` is a class that is derived from this one and has
  * a default constructor.
  *
  * A state is created for every thread that calls the function, and is used for many blocks of a query, one at a time.
  * An argument that is a constant in one block can have another value in the next one, so `beginBlock`
  * must check that what it has prepared is for the same geometry.
  */
class GeometryFunctionState
{
public:
    GeometryFunctionState() = default;
    GeometryFunctionState(const GeometryFunctionState &) = delete;
    GeometryFunctionState & operator=(const GeometryFunctionState &) = delete;
    virtual ~GeometryFunctionState() = default;

    /// Called before the rows of every block.
    virtual void beginBlock(const GeometryFunctionBlock & /*block*/) {}
};

/// The arguments of one row and the place for its result: what a registered function is called with.
struct GeometryFunctionRow
{
    /// By the position of the argument; only the positions of geometries are filled.
    const Geo::GeometryView * geometries = nullptr;
    /// By the position of the argument; only the positions of geometries are filled.
    const Int32 * srids = nullptr;
    /// By the position of the argument; only the positions of arrays of geometries are filled.
    const std::span<const Geo::GeometryView> * geometry_arrays = nullptr;
    /// By the position of the argument; only the positions of geometries are filled: the geometry as a collection,
    /// for a function that takes one (`Geo::CollectionView`). A geometry that is not a collection is its only member.
    const Geo::CollectionView * collections = nullptr;
    /// By the position of the argument: the columns of the other arguments, to be asked for the value of `row`.
    const IColumn * const * columns = nullptr;
    size_t row = 0;
    /// The state of the function, if it has one.
    GeometryFunctionState * state = nullptr;

    Geo::Geometry * result_geometry = nullptr;
    /// The result of a function that can return a collection (`Geo::GeometryOrCollection`).
    Geo::GeometryOrCollection * result_collection = nullptr;
    Geo::Vector<Geo::Geometry> * result_geometries = nullptr;
    Geo::Point result_point;
    String * result_string = nullptr;
    IColumn * result_column = nullptr;
    Float64 result_float64 = 0;
    Int64 result_int64 = 0;
    UInt64 result_uint64 = 0;
    bool result_bool = false;
};

struct GeometryFunctionOverload
{
    VectorWithMemoryTracking<GeometryFunctionArgument> arguments;
    GeometryFunctionResult result = GeometryFunctionResult::Geometry;
    /// Returns false if the row has no result.
    bool (*invoke)(GeometryFunctionRow &) = nullptr;
    /// Creates the state of the function, if it has one.
    std::unique_ptr<GeometryFunctionState> (*create_state)() = nullptr;
    /// The positions of the arguments that the function takes as `Geo::CollectionView`, a bit for every position:
    /// it works with a collection of geometries of different types there.
    UInt8 collection_positions = 0;
    /// The result is `Geo::GeometryOrCollection`: it can be a collection.
    bool returns_collection = false;
};

/// What a function does with an argument that is a collection of geometries of different types (`GEOMETRYCOLLECTION`),
/// if the function itself takes one geometry there (`Geo::GeometryView`). PostGIS has an answer for a collection
/// in nearly every function, and for many of them it follows from the answers for the members.
enum class GeometryCollectionPolicy : UInt8
{
    /// The function does not work with collections: an exception.
    Reject,
    /// The function has no result for a collection (NULL), as for a geometry of a type that it does not work with.
    Null,
    /// The function returns a collection as it is: for a function that changes only geometries of some types,
    /// and a collection is not one of them.
    Same,
    /// The function is called for every member, and the results are the members of the result, which is a collection:
    /// for a function of one geometry argument that returns a geometry (the functions that move the points).
    /// A member without a result is left out.
    Each,
    /// The function is called for every member, and the arrays that it returns are put together into one:
    /// for a function that returns the parts of a geometry as an array.
    Concat,
    /// The function is called for every member, and the result is the union of the results: for a function
    /// whose result for a union of geometries is the union of its results for them (the buffer).
    UnionOfEach,
    /// The function is given all the points of the members as one `MultiPoint`: for a function of the set of the points
    /// of a geometry (a hull, a bounding box, a triangulation of the vertices).
    Points,
    /// The function is given the members of the highest dimension that the collection has, as one `MultiPolygon`,
    /// `MultiLineString` or `MultiPoint`: for a function that looks only at them, as the centroid does.
    Highest,
    /// The function is given the lines and the rings of the members as one `MultiLineString`: for a function
    /// that looks only at the lines of a geometry (the merging of lines).
    Lines,
    /// The same with the points of the members, each as a line of one point: for a function that looks only
    /// at the vertices and the segments of a geometry (the Hausdorff distance, the minimum clearance).
    LinesAndPoints,
    /// The function is given all the members as one `MultiPolygon`, `MultiLineString` or `MultiPoint`
    /// if they are of one dimension, and it is not implemented for a collection of points, lines and areas together:
    /// for a function whose answer for such a collection does not follow from the answers for the members
    /// (the relation of two geometries).
    Merged,
    /// The function is called for every member (for every pair of members if two arguments are collections),
    /// and the result is the sum, the least, the largest of the results, or whether all or any of them are true.
    /// The members without a result do not count. The sum of nothing is zero, all of nothing is true, any of nothing
    /// is false, and the least and the largest of nothing is no result.
    Sum,
    Min,
    Max,
    All,
    Any,
    /// As `All`, but the members without points are not looked at, and the result is false if there is no other member:
    /// for a relation that nothing has with an empty geometry (a geometry covers no empty geometry).
    AllOfSome,
};

/// What a number of a function is, by how it changes when the unit of the coordinates does.
enum class GeometryQuantity : UInt8
{
    /// It does not change: a flag, a count, a fraction, an angle. Also for the arguments that are not numbers.
    Other,
    /// A coordinate, a distance, a tolerance, a size of a grid.
    Length,
    Area,
};

/** For a function of the plane that multiplies coordinates by each other (a distance, an area, a test of the side
  * of a line a point is on): how its numbers depend on the unit of the coordinates.
  *
  * Such a function loses the squares of coordinates above about 1e154 and below 1e-154, and gives a wrong result
  * without any notice. So a row whose largest coordinate is not between 2^-100 and 2^451 (about 1e-30 and 1e135)
  * is computed in another unit: the coordinates of all its geometries, and the arguments that are lengths or areas,
  * are multiplied by a power of two, which changes no digit of them, and the coordinates, the length or the area
  * of the result are multiplied back (`Geo::TopologyDetail::extremeShiftOfTwo`). The other rows are computed
  * as they are.
  *
  * A length that does not fit into the numbers of the other unit is infinite there, and one that is too small for them
  * is the least number: it is what a tolerance or a limit of a distance means for geometries of another magnitude,
  * but not what a distance that the result is made of does. A function of that kind (`lineExtend`) does not have it
  * and looks after the magnitudes itself.
  *
  * A function that has it must be given finite coordinates (`check_finite`), as the largest coordinate of a row
  * is found while they are checked. The result can be a geometry, a point, an array of geometries, a number
  * of the degree `result`, a Bool, an integer, a `String` that does not depend on the unit, or a value of its own type:
  * in that one every `Float64` is taken as a coordinate or a length.
  */
struct GeometryFunctionScaling
{
    /// By the position of the argument of the SQL function, for the `Float64` arguments. One list is for all
    /// the overloads: an argument of another type at a position is as it is.
    std::array<GeometryQuantity, 8> arguments{};
    /// What a `Float64` result is.
    GeometryQuantity result = GeometryQuantity::Other;

    /// The function multiplies coordinates only for the geometries of this dimension and above: `Linear` if it does so
    /// for lines and areas, and what it does with points and sets of points is a comparison of their coordinates
    /// (two points intersect if they are equal) or nothing (they are returned as they are); `Areal` if it does so
    /// only for areas. A row whose geometries are all below it is computed as it is, whatever its coordinates are.
    /// In another unit a coordinate that is hundreds of orders of magnitude less than the largest one of the row
    /// has no number, so two different points would be one point, and a point would be returned with a zero.
    std::optional<Geo::Dimension> multiplies_from;
    /// The arguments of the SQL function that `multiplies_from` is about, a bit for every position. A geometry
    /// at another position is only compared with, whatever it is: the rectangle of `clipByBox2D`.
    UInt8 multiplied_positions = 0xFF;

    /// The function takes a collection itself and computes every member of it as a geometry alone is computed,
    /// in the unit of the member: a row with a collection is given to the function as it is.
    bool collections_as_they_are = false;

    /// The function multiplies coordinates only if an argument that is a length is positive: without a tolerance
    /// it only compares the points with each other. A row without a positive length is computed as it is.
    bool only_with_positive_length = false;
};

struct GeometryFunctionOptions
{
    /// The rings of areal arguments: closed (`Close`), also oriented, the exterior rings clockwise (`Cartesian`),
    /// or as they are stored (`None`).
    RingCorrection correction = RingCorrection::Close;

    /// Throw an exception if a coordinate is NaN or infinite. Without it the function must work with any values.
    /// A point with a NaN coordinate is an empty point for every function.
    bool check_finite = true;

    /// The type of the geometries the function returns, if they all have one type: then the function returns this
    /// data type, unless a row can be NULL. An array of geometries has elements of this type in any case.
    std::optional<GeometryKind> result_kind;

    /// The function returns a geometry of the type of this geometry argument (counting only the geometry arguments,
    /// from zero), like a function that moves the points: then the result has the data type of the argument
    /// if it is a geometry data type (a `Ring` stays a `Ring`: the function can return its polygon of one ring),
    /// and it is `Geometry` if the argument is `Geometry` or a `String`, or if a row can be NULL.
    std::optional<size_t> result_kind_of_argument;

    /// For a function whose overloads return different types: `result_kind` of every overload, in the order
    /// they are registered in, and nothing for an overload whose result type depends on the data (`Geometry`).
    /// If it is not empty, `result_kind` and `result_kind_of_argument` are not used.
    VectorWithMemoryTracking<std::optional<GeometryKind>> result_kind_of_overloads;

    /// The kinds of geometries that the geometry arguments, in their order, can be: `GeometryKinds`.
    /// For an argument of another data type the query is rejected, and for another geometry in a row of `Geometry`
    /// the result is NULL. The elements of arrays of geometries are not checked.
    std::array<UInt8, 4> kinds = {GeometryKinds::Any, GeometryKinds::Any, GeometryKinds::Any, GeometryKinds::Any};

    /// An array of geometries keeps its NULL elements, as empty points, so that the function sees an element
    /// for every element of the array: for the functions that return a value for each of them, in their order.
    bool null_elements_as_empty = false;

    /// An element of an array of geometries that is a collection is its members, one after another: for the functions
    /// of all the geometries of an array together (their union, the collection of them).
    bool collections_in_arrays_as_members = false;

    /// An element of an array of geometries that is a collection is one geometry: all its members as a multi-geometry
    /// if they are of one dimension (`Merged`; it is not implemented for the other collections), or its members
    /// of the highest dimension (`Highest`). It is for the functions that return a value for every element
    /// of the array (the numbers of the clusters).
    std::optional<GeometryCollectionPolicy> collections_in_arrays_as_one;

    /// An empty string is NULL and not a text that cannot be parsed. It is for the functions that leave `Nullable`
    /// to the default implementation: when the result cannot be inside `Nullable` (it is `Geometry`), that gives
    /// the function the default value, an empty string, in place of NULL.
    bool empty_string_is_null = false;

    /// The data type of the result of a function that writes it to `IColumn &`.
    DataTypePtr (*custom_result_type)() = nullptr;

    /// The function multiplies coordinates by each other: see `GeometryFunctionScaling`.
    std::optional<GeometryFunctionScaling> scaling;

    /// See `GeometryCollectionPolicy`: for every geometry argument, and for the ones that have another policy
    /// (by the number of the geometry argument, counting only them, from zero). The arguments that are called for
    /// every member have one policy; `Points` and `Highest` can be the policy of another argument next to them.
    GeometryCollectionPolicy collections = GeometryCollectionPolicy::Reject;
    std::array<std::optional<GeometryCollectionPolicy>, 4> collections_of_argument;

    /// For a function whose result can be a collection (`Geo::GeometryOrCollection`): it is one only if an argument is.
    /// Then the result has a geometry data type if the arguments have (see `result_kind`), and it is `Geometry`
    /// otherwise; without it the result is always `Geometry`.
    bool returns_collection_only_for_collections = false;

    /// With the policy `Points` or `Highest`: if the collection has no points and the result is an empty geometry,
    /// the result is the collection without members, as PostGIS returns its argument in this case.
    bool returns_empty_collection_as_it_is = false;

    /// What an array without the name of a geometry data type is. `MultiPoint`, `LineString` and `Ring` are names
    /// of one type, `Array(Point)`, and so are `MultiLineString` and `Polygon`, and a function of arrays
    /// that does not keep the name, like `arrayReverse`, returns a line as such an array.
    ///
    /// By default the type of an argument has to say what the geometry is: an array is a geometry if only one geometry
    /// data type can be this type (`Array(LineString)` is a `MultiLineString`), and the query is rejected otherwise,
    /// so that a line is not calculated as an area. It is what `geometryIntersectCartesian` does.
    ///
    /// With this option an array is a `Ring`, a `Polygon` or a `MultiPolygon` by the number of the levels of arrays,
    /// see `getGeometryColumnTypeFromDataType`: as the functions that had it before take it.
    bool unnamed_arrays_are_areas = false;

    bool is_deterministic = true;
};

/// The options of a function that multiplies coordinates by each other, see `GeometryFunctionScaling`: `lengths` are
/// the positions of the arguments of the SQL function that are coordinates, distances or tolerances, and `result`
/// is what a `Float64` result is.
inline GeometryFunctionOptions withScaling(
    GeometryFunctionOptions options,
    std::initializer_list<size_t> lengths = {},
    GeometryQuantity result = GeometryQuantity::Other)
{
    GeometryFunctionScaling scaling;
    for (const size_t position : lengths)
        scaling.arguments.at(position) = GeometryQuantity::Length;
    scaling.result = result;
    options.scaling = scaling;
    return options;
}

/// The same for a function that multiplies coordinates for lines and areas, and only compares the coordinates of points
/// with each other or returns the points as they are: see `GeometryFunctionScaling::multiplies_from`.
inline GeometryFunctionOptions withScalingOfLinesAndAreas(GeometryFunctionOptions options, std::initializer_list<size_t> lengths = {})
{
    options = withScaling(std::move(options), lengths);
    options.scaling->multiplies_from = Geo::Dimension::Linear;
    return options;
}

/// The same for a function that multiplies coordinates only for areas.
inline GeometryFunctionOptions withScalingOfAreas(GeometryFunctionOptions options)
{
    options = withScaling(std::move(options));
    options.scaling->multiplies_from = Geo::Dimension::Areal;
    return options;
}

/// The options of a function with a scaling that looks after the units of the members of a collection itself:
/// see `GeometryFunctionScaling::collections_as_they_are`.
inline GeometryFunctionOptions withCollectionsAsTheyAre(GeometryFunctionOptions options)
{
    options.scaling->collections_as_they_are = true;
    return options;
}

/// The options of a function that has a way with collections of geometries of different types: see `GeometryCollectionPolicy`.
inline GeometryFunctionOptions withCollections(GeometryFunctionOptions options, GeometryCollectionPolicy policy)
{
    options.collections = policy;
    return options;
}

/// The options of a function of the points of a geometry that returns a collection without points as it is.
inline GeometryFunctionOptions withCollectionAsPoints(GeometryFunctionOptions options)
{
    options.collections = GeometryCollectionPolicy::Points;
    options.returns_empty_collection_as_it_is = true;
    return options;
}

/// The options of a function whose result for a collection without points, if it is nothing, is the collection
/// without members, as PostGIS returns it.
inline GeometryFunctionOptions withEmptyCollectionAsItIs(GeometryFunctionOptions options)
{
    options.returns_empty_collection_as_it_is = true;
    return options;
}

/// The options of a function of the geometries of an array that takes the members of the collections among them.
inline GeometryFunctionOptions withCollectionsInArraysAsMembers(GeometryFunctionOptions options)
{
    options.collections_in_arrays_as_members = true;
    return options;
}

/// The options of a function of the geometries of an array that takes a collection among them as one geometry:
/// see `collections_in_arrays_as_one`.
inline GeometryFunctionOptions withCollectionsInArraysAsOne(GeometryFunctionOptions options, GeometryCollectionPolicy policy)
{
    options.collections_in_arrays_as_one = policy;
    return options;
}

/// The options of a function that returns `Geo::GeometryOrCollection`, which is a collection only for a collection.
inline GeometryFunctionOptions withCollectionOnlyForCollections(GeometryFunctionOptions options)
{
    options.returns_collection_only_for_collections = true;
    return options;
}

/// The same with another policy for a geometry argument: `argument` is its number, counting only the geometry
/// arguments, from zero.
inline GeometryFunctionOptions withCollectionsOf(GeometryFunctionOptions options, size_t argument, GeometryCollectionPolicy policy)
{
    options.collections_of_argument.at(argument) = policy;
    return options;
}

struct GeometryFunctionDefinition
{
    String name;
    VectorWithMemoryTracking<GeometryFunctionOverload> overloads;
    GeometryFunctionOptions options;
};

namespace GeometryFunctionDetail
{

template <typename T>
struct IsOptional : std::false_type {};

template <typename T>
struct IsOptional<std::optional<T>> : std::true_type {};

/// Throws `ARGUMENT_OUT_OF_BOUND` if the value of the row is a `UInt64` that is not in the range of `Int64`.
void checkIntegerArgumentIsInRange(const IColumn & column, size_t row);

/// What a parameter of a registered function is: an argument of the SQL function or the place for the result.
template <typename T>
struct Parameter;

template <>
struct Parameter<const Geo::GeometryView &>
{
    static constexpr bool is_argument = true;
    static constexpr bool is_result = false;
    static constexpr auto argument = GeometryFunctionArgument::Geometry;
    static const Geo::GeometryView & get(GeometryFunctionRow & row, size_t position) { return row.geometries[position]; }
};

/// A geometry that can be a collection of geometries of different types.
template <>
struct Parameter<const Geo::CollectionView &>
{
    static constexpr bool is_argument = true;
    static constexpr bool is_result = false;
    static constexpr bool takes_collection = true;
    static constexpr auto argument = GeometryFunctionArgument::Geometry;
    static const Geo::CollectionView & get(GeometryFunctionRow & row, size_t position) { return row.collections[position]; }
};

template <>
struct Parameter<GeometrySRID>
{
    static constexpr bool is_argument = false;
    static constexpr bool is_result = false;
    /// `position` is the position of the next argument: the geometry is the one before it.
    static GeometrySRID get(GeometryFunctionRow & row, size_t position) { return GeometrySRID{row.srids[position - 1]}; }
};

template <typename State>
    requires std::derived_from<State, GeometryFunctionState>
struct Parameter<State &>
{
    static constexpr bool is_argument = false;
    static constexpr bool is_result = false;
    static State & get(GeometryFunctionRow & row, size_t) { return static_cast<State &>(*row.state); }
    static std::unique_ptr<GeometryFunctionState> create() { return std::make_unique<State>(); }
};

template <>
struct Parameter<std::span<const Geo::GeometryView>>
{
    static constexpr bool is_argument = true;
    static constexpr bool is_result = false;
    static constexpr auto argument = GeometryFunctionArgument::GeometryArray;
    static std::span<const Geo::GeometryView> get(GeometryFunctionRow & row, size_t position) { return row.geometry_arrays[position]; }
};

template <>
struct Parameter<Float64>
{
    static constexpr bool is_argument = true;
    static constexpr bool is_result = false;
    static constexpr auto argument = GeometryFunctionArgument::Float64;
    static Float64 get(GeometryFunctionRow & row, size_t position) { return row.columns[position]->getFloat64(row.row); }
};

template <>
struct Parameter<Int64>
{
    static constexpr bool is_argument = true;
    static constexpr bool is_result = false;
    static constexpr auto argument = GeometryFunctionArgument::Int64;
    static Int64 get(GeometryFunctionRow & row, size_t position)
    {
        const Int64 value = row.columns[position]->getInt(row.row);
        /// The argument can be of any integer type, and a `UInt64` above the range of `Int64` is a negative number here.
        if (value < 0)
            checkIntegerArgumentIsInRange(*row.columns[position], row.row);
        return value;
    }
};

template <>
struct Parameter<UInt64>
{
    static constexpr bool is_argument = true;
    static constexpr bool is_result = false;
    static constexpr auto argument = GeometryFunctionArgument::UInt64;
    static UInt64 get(GeometryFunctionRow & row, size_t position) { return row.columns[position]->getUInt(row.row); }
};

template <>
struct Parameter<bool>
{
    static constexpr bool is_argument = true;
    static constexpr bool is_result = false;
    static constexpr auto argument = GeometryFunctionArgument::Bool;
    static bool get(GeometryFunctionRow & row, size_t position) { return row.columns[position]->getBool(row.row); }
};

template <>
struct Parameter<std::string_view>
{
    static constexpr bool is_argument = true;
    static constexpr bool is_result = false;
    static constexpr auto argument = GeometryFunctionArgument::String;
    static std::string_view get(GeometryFunctionRow & row, size_t position) { return row.columns[position]->getDataAt(row.row); }
};

template <>
struct Parameter<Geo::Geometry &>
{
    static constexpr bool is_argument = false;
    static constexpr bool is_result = true;
    static constexpr auto result = GeometryFunctionResult::Geometry;
    static Geo::Geometry & get(GeometryFunctionRow & row, size_t) { return *row.result_geometry; }
};

/// The members of two geometries that can be collections that are the nearest to each other, by a function of the distance
/// between two geometries (it returns nothing if one of them is empty): the functions of the nearest points
/// of two geometries are computed for them. False if there are no such members.
/// Of several pairs of members that are equally near (members that intersect are all at the distance zero) it is
/// the first one in the order of the members, as in PostGIS. In a collection of `min_members_to_merge` members and more
/// the points and the lines are one member each (`merged` is the memory for them, which the result refers to), so that
/// two collections of thousands of points are not millions of pairs; then the nearest of the points of a collection
/// is found as in the `MultiPoint` of them, by the function that is called for the members.
template <typename Distance>
bool findNearestMembers(
    const Geo::CollectionView & a,
    const Geo::CollectionView & b,
    Distance && distance,
    size_t min_members_to_merge,
    std::array<Geo::MembersWithMergedPointsAndLines, 2> & merged,
    Geo::GeometryView & nearest_a,
    Geo::GeometryView & nearest_b)
{
    /// Two geometries that are not collections.
    if (a.members.size() == 1 && b.members.size() == 1)
    {
        nearest_a = a.members[0];
        nearest_b = b.members[0];
        return true;
    }

    std::span<const Geo::GeometryView> members_a = a.members;
    std::span<const Geo::GeometryView> members_b = b.members;
    if (members_a.size() >= min_members_to_merge)
        members_a = merged[0].assign(members_a);
    if (members_b.size() >= min_members_to_merge)
        members_b = merged[1].assign(members_b);

    std::optional<Float64> nearest;
    for (const Geo::GeometryView & member_a : members_a)
    {
        for (const Geo::GeometryView & member_b : members_b)
        {
            Geo::checkInterrupt();
            const std::optional<Float64> current = distance(member_a, member_b);
            if (current && (!nearest || *current < *nearest))
            {
                nearest = current;
                nearest_a = member_a;
                nearest_b = member_b;
            }
        }
    }
    return nearest.has_value();
}

/// A geometry that can be a collection of geometries of different types.
template <>
struct Parameter<Geo::GeometryOrCollection &>
{
    static constexpr bool is_argument = false;
    static constexpr bool is_result = true;
    static constexpr bool returns_collection = true;
    static constexpr auto result = GeometryFunctionResult::Geometry;
    static Geo::GeometryOrCollection & get(GeometryFunctionRow & row, size_t) { return *row.result_collection; }
};

template <>
struct Parameter<Geo::Point &>
{
    static constexpr bool is_argument = false;
    static constexpr bool is_result = true;
    static constexpr auto result = GeometryFunctionResult::Point;
    static Geo::Point & get(GeometryFunctionRow & row, size_t) { return row.result_point; }
};

template <>
struct Parameter<Geo::Vector<Geo::Geometry> &>
{
    static constexpr bool is_argument = false;
    static constexpr bool is_result = true;
    static constexpr auto result = GeometryFunctionResult::GeometryArray;
    static Geo::Vector<Geo::Geometry> & get(GeometryFunctionRow & row, size_t) { return *row.result_geometries; }
};

template <>
struct Parameter<String &>
{
    static constexpr bool is_argument = false;
    static constexpr bool is_result = true;
    static constexpr auto result = GeometryFunctionResult::String;
    static String & get(GeometryFunctionRow & row, size_t) { return *row.result_string; }
};

template <>
struct Parameter<IColumn &>
{
    static constexpr bool is_argument = false;
    static constexpr bool is_result = true;
    static constexpr auto result = GeometryFunctionResult::Custom;
    static IColumn & get(GeometryFunctionRow & row, size_t) { return *row.result_column; }
};

/// The result that a function returns by value.
template <typename T>
struct ReturnValue;

template <>
struct ReturnValue<Float64>
{
    static constexpr auto result = GeometryFunctionResult::Float64;
    static void set(GeometryFunctionRow & row, Float64 value) { row.result_float64 = value; }
};

template <>
struct ReturnValue<Int64>
{
    static constexpr auto result = GeometryFunctionResult::Int64;
    static void set(GeometryFunctionRow & row, Int64 value) { row.result_int64 = value; }
};

template <>
struct ReturnValue<UInt64>
{
    static constexpr auto result = GeometryFunctionResult::UInt64;
    static void set(GeometryFunctionRow & row, UInt64 value) { row.result_uint64 = value; }
};

template <>
struct ReturnValue<bool>
{
    static constexpr auto result = GeometryFunctionResult::Bool;
    static void set(GeometryFunctionRow & row, bool value) { row.result_bool = value; }
};

template <auto function, typename Signature = decltype(function)>
struct Thunk;

template <auto function, typename Return, typename... Parameters>
struct Thunk<function, Return (*)(Parameters...)>
{
    static constexpr size_t parameter_count = sizeof...(Parameters);
    static constexpr bool has_result_parameter = (... || Parameter<Parameters>::is_result);

    /// The positions of the SQL arguments that the parameters take.
    static constexpr std::array<size_t, parameter_count> positions = []
    {
        std::array<size_t, parameter_count> res{};
        const std::array<bool, parameter_count> is_argument{Parameter<Parameters>::is_argument...};
        size_t position = 0;
        for (size_t i = 0; i < parameter_count; ++i)
        {
            res[i] = position;
            position += is_argument[i];
        }
        return res;
    }();

    template <size_t... I>
    static bool call(GeometryFunctionRow & row, std::index_sequence<I...>)
    {
        if constexpr (std::is_void_v<Return>)
        {
            function(Parameter<Parameters>::get(row, positions[I])...);
            return true;
        }
        else if constexpr (has_result_parameter)
        {
            static_assert(std::is_same_v<Return, bool>, "A geometry function with a parameter for the result returns void or bool");
            return function(Parameter<Parameters>::get(row, positions[I])...);
        }
        else if constexpr (IsOptional<Return>::value)
        {
            const Return value = function(Parameter<Parameters>::get(row, positions[I])...);
            if (!value)
                return false;
            ReturnValue<typename Return::value_type>::set(row, *value);
            return true;
        }
        else
        {
            ReturnValue<Return>::set(row, function(Parameter<Parameters>::get(row, positions[I])...));
            return true;
        }
    }

    static bool invoke(GeometryFunctionRow & row) { return call(row, std::index_sequence_for<Parameters...>{}); }

    static GeometryFunctionOverload describe()
    {
        GeometryFunctionOverload overload;
        overload.invoke = &invoke;

        auto add_parameter = [&]<typename T>(std::type_identity<T>)
        {
            if constexpr (Parameter<T>::is_argument)
            {
                if constexpr (requires { Parameter<T>::takes_collection; })
                    overload.collection_positions |= static_cast<UInt8>(1U << overload.arguments.size());
                overload.arguments.push_back(Parameter<T>::argument);
            }
            else if constexpr (Parameter<T>::is_result)
            {
                overload.result = Parameter<T>::result;
                if constexpr (requires { Parameter<T>::returns_collection; })
                    overload.returns_collection = true;
            }
            else if constexpr (requires { Parameter<T>::create; })
            {
                overload.create_state = &Parameter<T>::create;
            }
        };
        (add_parameter(std::type_identity<Parameters>{}), ...);

        if constexpr (!has_result_parameter)
        {
            if constexpr (IsOptional<Return>::value)
                overload.result = ReturnValue<typename Return::value_type>::result;
            else
                overload.result = ReturnValue<Return>::result;
        }
        return overload;
    }
};

}

/// Registers the SQL function `name` that calls one of `functions` for every row: the one that takes the arguments
/// of the query. If several of them do, the first one is called.
void registerGeometryFunction(FunctionFactory & factory, GeometryFunctionDefinition definition, FunctionDocumentation documentation);

template <auto... functions>
void registerGeometryFunction(
    FunctionFactory & factory, const String & name, FunctionDocumentation documentation, GeometryFunctionOptions options = {})
{
    GeometryFunctionDefinition definition;
    definition.name = name;
    definition.options = options;
    (definition.overloads.push_back(GeometryFunctionDetail::Thunk<functions>::describe()), ...);
    registerGeometryFunction(factory, std::move(definition), std::move(documentation));
}

/// Registers the names of PostGIS for a function, in any letter case, as PostgreSQL does not tell the case of
/// function names: `ST_Area`, `st_area`, `ST_AREA`.
void registerPostGISAliases(FunctionFactory & factory, const String & name, std::initializer_list<const char *> aliases);

/// The documentation of a function of this family: the version and the category are the same for all of them.
/// `source` is the file of the caller, as in `FunctionDocumentation`.
FunctionDocumentation geometryFunctionDocumentation(
    FunctionDocumentation::Description description,
    FunctionDocumentation::Syntax syntax,
    FunctionDocumentation::Arguments arguments,
    FunctionDocumentation::ReturnedValue returned_value,
    FunctionDocumentation::Examples examples,
    const char * source = std::source_location::current().file_name());


/** The geometries of the rows of an argument of any type that holds geometries: a geometry data type, `Geometry`
  * (or another `Variant` of geometry data types, which can have `String` among them), or `String` with a text or a binary
  * representation of a geometry.
  */
class GeometryArgument
{
public:
    /// What a data type is as an argument: nothing if it does not hold geometries.
    struct Type
    {
        /// The kind of every geometry, if it is known from the type.
        std::optional<GeometryKind> kind;
        /// The type is `GeometryCollection`: every row is a collection of geometries of different types.
        bool is_collection = false;
        /// A row can be NULL (the type is a `Variant` or `Nullable`).
        bool can_be_null = false;
        /// The geometries are parsed from strings.
        bool is_text = false;
    };

    /// `unnamed_arrays_are_areas` is the option of `GeometryFunctionOptions`.
    static std::optional<Type> classify(const DataTypePtr & type, bool unnamed_arrays_are_areas = false);

    /// The geometry data types that a type can be, if it does not say which of them it is and `classify` does not
    /// take it for that reason: `MultiPoint, LineString or Ring` for `Array(Point)`. An empty string otherwise.
    static String describeAmbiguity(const DataTypePtr & type);

    /// `rows` is the number of rows of the block (a constant column has one value for all of them).
    GeometryArgument(const ColumnWithTypeAndName & argument, const GeometryFunctionOptions & options, size_t rows, const String & function_name);
    ~GeometryArgument();

    GeometryArgument(const GeometryArgument &) = delete;
    GeometryArgument & operator=(const GeometryArgument &) = delete;

    /// The geometry of the row: false if the row is NULL. The view is valid until the next call.
    /// Throws if the row is a collection of geometries of different types.
    bool get(size_t row, Geo::GeometryView & view);

    /// The same for a row that can be a collection: its members. A geometry that is not a collection is the only member.
    /// The views are valid until the next call.
    bool getMembers(size_t row, Geo::CollectionView & collection);

    /// The spatial reference identifier of the geometry that the last call returned: zero if it has none.
    [[nodiscard]] Int32 getSRID() const;

    /// The largest absolute value of the coordinates of the geometry that the last call returned, as the bits
    /// of the number: it is found while the coordinates are checked, and it is zero if they are not (`check_finite`).
    [[nodiscard]] UInt64 getMagnitude() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

/// Reads a geometry from a text or a binary representation, whichever the string is:
/// WKT or EWKT (`SRID=4326;POINT(1 2)`), WKB or EWKB, or one of the latter in hexadecimal digits.
/// Z and M coordinates are skipped. The spatial reference identifier is written to `srid` if it is not null
/// (zero if the string has none).
void readGeometryFromString(std::string_view data, Geo::Geometry & geometry, Int32 * srid = nullptr);

/// The same for a string that can be a collection of geometries of different types.
void readGeometryFromString(std::string_view data, Geo::GeometryOrCollection & result, Int32 * srid = nullptr);


/** The column of the results of a function that returns geometries: a column of `Geometry`,
  * or of one geometry data type.
  */
/// Whether the data type is `String` or `Nullable(String)`: an argument of a geometry function with WKT or WKB.
bool isGeometryText(const DataTypePtr & type);

/// The geometries of an argument with WKT or WKB (see `isGeometryText`) as a column of `Geometry` of `rows` rows,
/// with NULL for a NULL string and for an empty one (see `empty_string_is_null`): for the functions that work
/// with the columns of the geometry data types themselves.
/// The rings are as they are written, and the coordinates are not checked.
ColumnPtr parseGeometryColumn(const ColumnWithTypeAndName & argument, size_t rows, const String & function_name);

class GeometryResultColumn
{
public:
    /// With `kind` the column has this geometry data type; without, it is `Geometry`.
    explicit GeometryResultColumn(std::optional<GeometryKind> kind);
    ~GeometryResultColumn();

    GeometryResultColumn(const GeometryResultColumn &) = delete;
    GeometryResultColumn & operator=(const GeometryResultColumn &) = delete;

    static DataTypePtr getDataType(std::optional<GeometryKind> kind);

    /// NULL in a column of `Geometry`; an empty geometry in a column of a geometry data type (for `Point`,
    /// which cannot be empty, it is the point with NaN coordinates).
    void addNull();

    /// A geometry of the type of the column; a column of a multi-geometry type also takes its single counterpart
    /// (a column of `MultiPolygon` takes a `Polygon`), and every column takes an empty geometry of any type.
    void add(const Geo::Geometry & geometry);

    void addPoint(const Geo::Point & point);

    /// A collection of geometries of different types, into a column of `Geometry`: the members in their order.
    /// A `Ring` is added as the polygon of this ring.
    void addCollection(std::span<const Geo::Geometry> members);

    ColumnPtr finalize();

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
