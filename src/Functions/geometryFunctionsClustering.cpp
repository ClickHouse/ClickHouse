#include <Functions/geometryFunctions.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Geometry/ClipByBox.h>
#include <Common/Geometry/Clustering.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Subdivide.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>

#include <limits>

/// The clustering of geometries, the clipping by a rectangle and the subdivision, with the names and the behaviour
/// of PostGIS: `ST_ClusterDBSCAN`, `ST_ClusterKMeans`, `ST_ClusterWithinWin`, `ST_ClusterIntersectingWin`,
/// `ST_ClipByBox2D`, `ST_Subdivide`.
///
/// The clustering functions are window functions in PostGIS. Here they take all the geometries as an array
/// and return the array of the numbers of their clusters.

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

using GeometryView = Geo::GeometryView;
using GeometryArray = std::span<const GeometryView>;

DataTypePtr clusterNumbersType()
{
    return make_intrusive<DataTypeArray>(make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt32>()));
}

/// Appends the array of the numbers of the clusters to the column of the result:
/// NULL for a geometry that is in no cluster (the kernel returns -1 for it).
void insertClusterNumbers(const Geo::Vector<Int64> & clusters, IColumn & result)
{
    auto & array = assert_cast<ColumnArray &>(result);
    auto & nullable = assert_cast<ColumnNullable &>(array.getData());
    auto & numbers = assert_cast<ColumnInt32 &>(nullable.getNestedColumn()).getData();
    auto & null_map = nullable.getNullMapData();

    /// The kernel does not take so many geometries that their clusters cannot be numbered, but the division of clusters
    /// by a radius adds numbers. Checked before the column is touched.
    for (size_t i = 0; i < clusters.size(); ++i)
    {
        Geo::checkInterruptAtStep(i);
        if (clusters[i] > std::numeric_limits<Int32>::max())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many clusters: the number of a cluster is {}", clusters[i]);
    }

    /// The query is looked at between the numbers: the column is not used after an exception.
    numbers.reserve(numbers.size() + clusters.size());
    null_map.reserve(null_map.size() + clusters.size());
    Geo::forEachWithInterrupt(clusters, [&](Int64 cluster)
    {
        const bool is_null = cluster < 0;
        numbers.push_back(is_null ? 0 : static_cast<Int32>(cluster));
        null_map.push_back(is_null);
    });
    array.getOffsets().push_back(numbers.size());
}

void clusterNumbersDBSCAN(GeometryArray geometries, Float64 eps, Int64 min_points, IColumn & result)
{
    Geo::Vector<Int64> clusters;
    Geo::clusterDBSCAN(geometries, eps, min_points, clusters);
    insertClusterNumbers(clusters, result);
}

void clusterNumbersKMeans(GeometryArray geometries, Int64 k, IColumn & result)
{
    Geo::Vector<Int64> clusters;
    Geo::clusterKMeans(geometries, k, clusters);
    insertClusterNumbers(clusters, result);
}

void clusterNumbersKMeansWithMaxRadius(GeometryArray geometries, Int64 k, Float64 max_radius, IColumn & result)
{
    Geo::Vector<Int64> clusters;
    Geo::clusterKMeansWithMaxRadius(geometries, k, max_radius, clusters);
    insertClusterNumbers(clusters, result);
}

void clusterNumbersWithin(GeometryArray geometries, Float64 distance, IColumn & result)
{
    Geo::Vector<Int64> clusters;
    Geo::clusterWithin(geometries, distance, clusters);
    insertClusterNumbers(clusters, result);
}

void clusterNumbersIntersecting(GeometryArray geometries, IColumn & result)
{
    Geo::Vector<Int64> clusters;
    Geo::clusterIntersecting(geometries, clusters);
    insertClusterNumbers(clusters, result);
}

/// The default of `ST_Subdivide`.
void subdivideByDefault(const GeometryView & geometry, Geo::Vector<Geo::Geometry> & result)
{
    Geo::subdivide(geometry, 256, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsClustering)
{
    /// A NULL element of the array is passed as an empty point, which is in no cluster,
    /// so that the result has a number (NULL) for every element of the array.
    GeometryFunctionOptions cluster_numbers;
    cluster_numbers.null_elements_as_empty = true;
    cluster_numbers.custom_result_type = &clusterNumbersType;

    /// An element that is a collection is one geometry. For the neighbours it is the multi-geometry of its members
    /// (the union of its polygons), if they are all points, all lines or all polygons; the centroid of a collection
    /// is the one of its members of the highest dimension.
    const GeometryFunctionOptions neighbours = withCollectionsInArraysAsOne(cluster_numbers, GeometryCollectionPolicy::Merged);
    const GeometryFunctionOptions centroids = withCollectionsInArraysAsOne(cluster_numbers, GeometryCollectionPolicy::Highest);

    const FunctionDocumentation::Argument geometries_argument{
        "geometries", "An array of geometries of any types.", {"Array(Geometry)", "Array(String)"}};
    const FunctionDocumentation::ReturnedValue cluster_numbers_result{
        "The numbers of the clusters of the geometries, in the order of the array: `NULL` for a geometry that is in no cluster.",
        {"Array(Nullable(Int32))"}};

    registerGeometryFunction<&clusterNumbersDBSCAN>(
        factory,
        "clusterDBSCAN",
        geometryFunctionDocumentation(
            R"(
Returns the number of the cluster of every geometry of an array, found by the density-based clustering DBSCAN, the same as `ST_ClusterDBSCAN` of PostGIS. The coordinates are Cartesian (planar).

`ST_ClusterDBSCAN` is a window function. Here the function takes all the geometries as an array, for example `clusterDBSCAN(groupArray(geometry), 0.5, 5)`, and returns an array with the number of the cluster of every element, in the same order.

The distance between two geometries is the smallest distance between their points, so geometries that intersect are at the distance 0. A geometry is a core geometry if at least `min_points` geometries of the array, itself included, are within the distance `eps` of it. Core geometries that are within `eps` of each other are in one cluster. A geometry that is not a core one but is within `eps` of a core geometry is in the cluster of the first such core geometry of the array. The other geometries are noise: their number is `NULL`. With `min_points` of 0 or 1 every geometry is a core one, and the result is the one of `clusterWithin`.

The clusters are numbered from 0 in the order of their first geometries in the array. They are the same sets of geometries as in PostGIS, but PostGIS can number them in another order. A `NULL` element and a geometry without points are in no cluster: their number is `NULL`. PostGIS gives an empty geometry a cluster of its own if `min_points` is 0 or 1. A collection of geometries among the elements is one geometry, the union of its members, which must be all points, all lines or all polygons; a collection of members of different dimensions is an exception (`NOT_IMPLEMENTED`), where PostGIS takes it.

It is an error if `eps` or `min_points` is negative. If an argument is `NULL`, the result is an empty array.

To get the geometries of every cluster, join the array of the numbers and the array of the geometries with `ARRAY JOIN` and group by the number, as in the second example.
)",
            "clusterDBSCAN(geometries, eps, min_points)",
            {geometries_argument,
             {"eps", "The distance within which two geometries are neighbours. Not negative.", {"Float64"}},
             {"min_points",
              "The number of geometries, the geometry itself included, that must be within `eps` of a geometry to make it a core "
              "geometry. Not negative.",
              {"(U)Int*"}}},
            cluster_numbers_result,
            {{"Two clusters and a point that is noise",
              "SELECT clusterDBSCAN(['POINT(0 0)', 'POINT(1 0)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 10)', 'POINT(50 50)'], 1.5, 2)",
              "[0,0,0,1,1,NULL]"},
             {"The geometries of every cluster",
              "SELECT cluster, groupArray(geometry) AS geometries\n"
              "FROM (SELECT ['POINT(0 0)', 'POINT(1 0)', 'POINT(10 10)', 'POINT(11 10)', 'POINT(50 50)'] AS points)\n"
              "ARRAY JOIN clusterDBSCAN(points, 1.5, 2) AS cluster, points AS geometry\n"
              "GROUP BY cluster\n"
              "ORDER BY cluster",
              "0\t['POINT(0 0)','POINT(1 0)']\n1\t['POINT(10 10)','POINT(11 10)']\n\\N\t['POINT(50 50)']"}}),
        withScaling(neighbours, {1}));
    registerPostGISAliases(factory, "clusterDBSCAN", {"ST_ClusterDBSCAN"});

    registerGeometryFunction<&clusterNumbersKMeans, &clusterNumbersKMeansWithMaxRadius>(
        factory,
        "clusterKMeans",
        geometryFunctionDocumentation(
            R"(
Returns the number of the cluster of every geometry of an array, found by the k-means clustering of the centroids of the geometries, the same as `ST_ClusterKMeans` of PostGIS. The coordinates are Cartesian (planar).

`ST_ClusterKMeans` is a window function. Here the function takes all the geometries as an array, for example `clusterKMeans(groupArray(geometry), 10)`, and returns an array with the number of the cluster of every element, in the same order.

The geometries are divided into `k` clusters so that the sum of the squares of the distances from the centroids of the geometries to the centres of their clusters is small. The initial centres are two centroids that are far from each other and then, one by one, the centroid that is the farthest from the centres taken before; after that the centres are adjusted by the algorithm of Lloyd. Nothing is random, so the result is the same every time, and the numbers of the clusters are the ones of PostGIS.

With `max_radius`, every cluster that has a centroid farther than `max_radius` from the centre of the cluster is then divided in two, until there is no such cluster, so there can be more than `k` clusters. A `max_radius` that is zero or negative is no limit.

There are fewer than `k` clusters if there are fewer than `k` different centroids. If `k` is zero or negative, no geometry is in a cluster. A `NULL` element and a geometry without points are in no cluster: their number is `NULL`, where PostGIS returns -1. The centroid of a collection of geometries is the one of its members of the highest dimension, as in PostGIS.

It is an error if `k` is greater than the number of the elements of the array. If an argument is `NULL`, the result is an empty array.
)",
            "clusterKMeans(geometries, k[, max_radius])",
            {geometries_argument,
             {"k", "The number of clusters.", {"(U)Int*"}},
             {"max_radius",
              "Optional. The largest distance from the centre of a cluster to the centroid of a geometry of the cluster.",
              {"Float64"}}},
            cluster_numbers_result,
            {{"Two clusters",
              "SELECT clusterKMeans(['POINT(0 0)', 'POINT(1 1)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 11)', 'POINT(10 11)'], 2)",
              "[1,1,1,0,0,0]"},
             {"One cluster that is divided, because it is wider than the radius",
              "SELECT clusterKMeans(['POINT(0 0)', 'POINT(1 0)', 'POINT(10 0)', 'POINT(11 0)'], 1, 2)",
              "[1,1,0,0]"}}),
        withScaling(centroids, {2}));
    registerPostGISAliases(factory, "clusterKMeans", {"ST_ClusterKMeans"});

    registerGeometryFunction<&clusterNumbersWithin>(
        factory,
        "clusterWithin",
        geometryFunctionDocumentation(
            R"(
Returns the number of the cluster of every geometry of an array, where two geometries are in one cluster if the distance between them is not greater than `distance`, or if a chain of such geometries connects them. It is the same as `ST_ClusterWithinWin` of PostGIS, and as `clusterDBSCAN` with `min_points` of 1. The coordinates are Cartesian (planar).

`ST_ClusterWithinWin` is a window function. Here the function takes all the geometries as an array, for example `clusterWithin(groupArray(geometry), 100)`, and returns an array with the number of the cluster of every element, in the same order.

The distance between two geometries is the smallest distance between their points, so geometries that intersect are at the distance 0.

The clusters are numbered from 0 in the order of their first geometries in the array. They are the same sets of geometries as in PostGIS, but PostGIS can number them in another order. A `NULL` element and a geometry without points are in no cluster: their number is `NULL`. PostGIS gives an empty geometry a cluster of its own. A collection of geometries among the elements is one geometry, the union of its members, which must be all points, all lines or all polygons; a collection of members of different dimensions is an exception (`NOT_IMPLEMENTED`), where PostGIS takes it.

It is an error if `distance` is negative. If an argument is `NULL`, the result is an empty array.

The aggregate function `ST_ClusterWithin` of PostGIS returns the clusters as geometry collections, which do not exist here. To get the geometries of every cluster, join the array of the numbers and the array of the geometries with `ARRAY JOIN` and group by the number, as in the example of `clusterIntersecting`.
)",
            "clusterWithin(geometries, distance)",
            {geometries_argument,
             {"distance", "The largest distance between two neighbours in a cluster. Not negative.", {"Float64"}}},
            cluster_numbers_result,
            {{"Two clusters of points",
              "SELECT clusterWithin(['POINT(0 0)', 'POINT(1 1)', 'POINT(2 2)', 'POINT(10 10)', 'POINT(10 11)'], 1.5)",
              "[0,0,0,1,1]"},
             {"Geometries of different types",
              "SELECT clusterWithin(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'POINT(2.5 1)', 'LINESTRING(5 0,5 5)', 'POINT(5 6)'], 1)",
              "[0,0,1,1]"}}),
        withScaling(neighbours, {1}));
    registerPostGISAliases(factory, "clusterWithin", {"ST_ClusterWithinWin"});

    registerGeometryFunction<&clusterNumbersIntersecting>(
        factory,
        "clusterIntersecting",
        geometryFunctionDocumentation(
            R"(
Returns the number of the cluster of every geometry of an array, where two geometries are in one cluster if they intersect, or if a chain of geometries that intersect connects them. It is the same as `ST_ClusterIntersectingWin` of PostGIS. The coordinates are Cartesian (planar).

`ST_ClusterIntersectingWin` is a window function. Here the function takes all the geometries as an array, for example `clusterIntersecting(groupArray(geometry))`, and returns an array with the number of the cluster of every element, in the same order.

Two geometries intersect if they have a common point, as `ST_Intersects` tells: geometries that only touch each other intersect too.

The clusters are numbered from 0 in the order of their first geometries in the array. They are the same sets of geometries as in PostGIS, but PostGIS can number them in another order. A `NULL` element and a geometry without points are in no cluster: their number is `NULL`. PostGIS gives an empty geometry a cluster of its own. A collection of geometries among the elements is one geometry, the union of its members, which must be all points, all lines or all polygons; a collection of members of different dimensions is an exception (`NOT_IMPLEMENTED`), where PostGIS takes it.

If the argument is `NULL`, the result is an empty array.

The aggregate function `ST_ClusterIntersecting` of PostGIS returns the clusters as geometry collections, which do not exist here. To get the geometries of every cluster, join the array of the numbers and the array of the geometries with `ARRAY JOIN` and group by the number, as in the second example.
)",
            "clusterIntersecting(geometries)",
            {geometries_argument},
            cluster_numbers_result,
            {{"Three polygons that are connected and one apart",
              "SELECT clusterIntersecting(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'POLYGON((1 1,1 3,3 3,3 1,1 1))', "
              "'POLYGON((3 3,3 4,4 4,4 3,3 3))', 'POLYGON((10 10,10 11,11 11,11 10,10 10))'])",
              "[0,0,0,1]"},
             {"The geometries of every cluster",
              "SELECT cluster, groupArray(geometry) AS geometries\n"
              "FROM (SELECT ['LINESTRING(0 0,2 2)', 'LINESTRING(0 2,2 0)', 'LINESTRING(5 5,6 6)', 'POINT(1 1)'] AS lines)\n"
              "ARRAY JOIN clusterIntersecting(lines) AS cluster, lines AS geometry\n"
              "GROUP BY cluster\n"
              "ORDER BY cluster",
              "0\t['LINESTRING(0 0,2 2)','LINESTRING(0 2,2 0)','POINT(1 1)']\n1\t['LINESTRING(5 5,6 6)']"}}),
        /// Not with `withScaling`: every two geometries are compared in the unit of the two of them, by the kernel.
        neighbours);
    registerPostGISAliases(factory, "clusterIntersecting", {"ST_ClusterIntersectingWin"});

    const FunctionDocumentation::Argument geometry_argument{"geometry", "A geometry.", {"Geometry", "String"}};

    /// The points are only compared with the bounds, and the geometry of the box gives nothing but its bounds.
    GeometryFunctionOptions clipped_by_box = withScalingOfLinesAndAreas({}, {1, 2, 3, 4});
    clipped_by_box.scaling->multiplied_positions = 1;

    registerGeometryFunction<&Geo::clipByBoxOfGeometry, &Geo::clipByBox>(
        factory,
        "clipByBox2D",
        geometryFunctionDocumentation(
            R"(
Returns the part of a geometry that is inside a rectangle with sides parallel to the axes, the same as `ST_ClipByBox2D` of PostGIS. The coordinates are Cartesian (planar).

It is a fast clipping that does not need the general intersection of polygons. A point is kept if it is strictly inside the rectangle. Of a line, the pieces that go through the inside of the rectangle are kept. A polygon is cut by the lines of the four sides: a polygon that the rectangle divides gives several polygons, and a hole that reaches the border of the rectangle becomes a part of the exterior ring.

The rectangle is given by four numbers or by a geometry, whose bounding box is the rectangle: there is no `box2d` data type, and the functions `makeEnvelope`, `makeBox2D` and `envelope` return such geometries. The bounds can be given in any order.

Points give a `Point` or a `MultiPoint`, lines give a `LineString` or a `MultiLineString`, polygons give a `Polygon` or a `MultiPolygon`. A geometry that is strictly inside the rectangle is returned as it is. If nothing is inside, the result is the empty geometry of the type of the argument. The result is `NULL` if the rectangle has no width or no height and the geometry is not apart from it, if a bound is NaN, if the geometry of the box has no points, or if an argument is `NULL`.

Differences from PostGIS:
- The rectangle is used with its exact coordinates. PostGIS rounds the bounding box of a geometry outwards to single precision, so it can clip by a slightly larger rectangle.
- The result for a valid polygon is a valid polygon or multi-polygon that is equal to the intersection of the polygon and the rectangle. `ST_ClipByBox2D` returns a polygon that is not valid in some cases, for example if a hole touches the border of the rectangle in two points.
- If rings of a polygon touch in a point that is a vertex of only one of them, it becomes a vertex of both, so the result can have more vertices than in PostGIS.
- If nothing is inside, PostGIS returns `GEOMETRYCOLLECTION EMPTY` in some cases.
)",
            "clipByBox2D(geometry, box)\nclipByBox2D(geometry, xmin, ymin, xmax, ymax)",
            {geometry_argument,
             {"box", "A geometry whose bounding box is the rectangle.", {"Geometry", "String"}},
             {"xmin", "The minimum X coordinate of the rectangle.", {"Float64"}},
             {"ymin", "The minimum Y coordinate of the rectangle.", {"Float64"}},
             {"xmax", "The maximum X coordinate of the rectangle.", {"Float64"}},
             {"ymax", "The maximum Y coordinate of the rectangle.", {"Float64"}}},
            {"The part of the geometry that is inside the rectangle, or `NULL`.", {"Geometry"}},
            {{"A polygon",
              "SELECT asText(clipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0))', 5, 5, 15, 15))",
              "POLYGON((5 5,5 10,10 10,10 5,5 5))"},
             {"A line and a rectangle that is given by a geometry",
              "SELECT asText(clipByBox2D('LINESTRING(0 0,10 10,20 0)', makeEnvelope(5, 0, 15, 20)))",
              "LINESTRING(5 5,10 10,15 5)"},
             {"A polygon that the rectangle divides",
              "SELECT asText(clipByBox2D('POLYGON((0 0,0 10,3 10,3 3,7 3,7 10,10 10,10 0,0 0))', -1, 5, 11, 11))",
              "MULTIPOLYGON(((0 5,0 10,3 10,3 5,0 5)),((7 5,7 10,10 10,10 5,7 5)))"}}),
        withCollectionsOf(withCollections(clipped_by_box, GeometryCollectionPolicy::Each), 1, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "clipByBox2D", {"ST_ClipByBox2D"});

    registerGeometryFunction<&Geo::subdivide, &subdivideByDefault>(
        factory,
        "subdivide",
        geometryFunctionDocumentation(
            R"(
Divides a geometry into pieces that have no more than `max_vertices` points each, the same as `ST_Subdivide` of PostGIS. The coordinates are Cartesian (planar).

`ST_Subdivide` returns a set of rows. Here the pieces are returned as one array, which is empty for a geometry without points and for `NULL`.

A geometry that has more points than `max_vertices` is divided in two by a line parallel to an axis, across the longer side of its bounding box: a line or a multi-point in the middle of the box, a polygon at the vertex that is the nearest to the middle, so that fewer new points appear. The halves are divided again in the same way until every piece is small enough, but not more than 50 times in a row, so a piece can have more points in rare cases. As in PostGIS, the points of a half that lie on the segment between their neighbours are removed, except the first point of a ring of the polygon; a geometry that is not divided keeps such points. The pieces of polygons are polygons that do not overlap, the pieces of lines are lines, the pieces of a multi-point are multi-points and points. The elements of a multi-line and of a multi-polygon are divided separately, so they are separate elements of the array even if they are small enough. Another geometry that is small enough is returned as it is, as the only element of the array.

It is an error if `max_vertices` is less than 5. The default is 256.

Differences from PostGIS:
- A point of a multi-point or a segment of a line that lies exactly on a dividing line goes to one of the two halves. PostGIS can return it in both.
- A line that crosses itself or goes back along itself is not cut in the points where it does so, so the number of the pieces can differ from the one of PostGIS.
- Whether a point lies on the segment between its neighbours is decided exactly. PostGIS calculates it in floating point, so it can keep such a point if the coordinates have many digits.
- PostGIS also keeps the point where it begins a ring of a half, which can be a vertex on a dividing line. So for a polygon with vertices on the dividing lines the pieces and their number can differ.
- A multi-point whose points all coincide is returned as it is, or as one point if it has more points than `max_vertices`. PostGIS returns nothing for it.
- For a polygon whose rings touch each other, or that is not valid, the pieces and their number can differ from the ones of PostGIS.
- There is no `gridSize` argument.
)",
            "subdivide(geometry[, max_vertices])",
            {geometry_argument,
             {"max_vertices", "Optional. The largest number of points of a piece, at least 5. The default is 256.", {"(U)Int*"}}},
            {"The pieces of the geometry.", {"Array(Geometry)"}},
            {{"A line",
              "SELECT arrayMap(piece -> asText(piece), subdivide('LINESTRING(0 0,10 1,20 0,30 1,40 0,50 1,60 0)', 5))",
              "['LINESTRING(0 0,10 1,20 0,30 1)','LINESTRING(30 1,40 0,50 1,60 0)']"},
             {"Points on the segment between their neighbours are removed",
              "SELECT arrayMap(piece -> asText(piece), subdivide('LINESTRING(0 0,1 1,2 2,3 3,4 4,5 5,6 6,7 7,8 8,9 9)', 5))",
              "['LINESTRING(0 0,4.5 4.5)','LINESTRING(4.5 4.5,9 9)']"},
             {"A polygon",
              "SELECT arrayMap(piece -> asText(piece), subdivide('POLYGON((0 0,0 4,2 4,2 2,4 2,4 0,0 0))', 5))",
              "['POLYGON((4 2,4 0,0 0,0 2,4 2))','POLYGON((0 2,0 4,2 4,2 2,0 2))']"},
             {"A geometry that is small enough",
              "SELECT arrayMap(piece -> asText(piece), subdivide('POLYGON((0 0,0 4,2 4,2 2,4 2,4 0,0 0))'))",
              "['POLYGON((0 0,0 4,2 4,2 2,4 2,4 0,0 0))']"}}),
        withCollections(withScalingOfLinesAndAreas({}), GeometryCollectionPolicy::Concat));
    registerPostGISAliases(factory, "subdivide", {"ST_Subdivide"});
}

}
