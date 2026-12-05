#pragma once

#include <Common/Geometry/Types.h>

#include <span>

/** Clustering of an array of geometries in the plane: the functions `ST_ClusterDBSCAN`, `ST_ClusterWithin`,
  * `ST_ClusterIntersecting` and `ST_ClusterKMeans` of PostGIS 3.7.
  *
  * Every function takes the whole array and writes one number per geometry to `clusters`, in the order of the array:
  * the number of the cluster of the geometry, from zero, or -1 if the geometry is in no cluster.
  * A geometry without points is in no cluster. (PostGIS gives it a cluster of its own where one geometry is enough
  * for a cluster, and `ST_ClusterKMeans` returns -1 for it.)
  * An array of more than 2^31 - 1 geometries is an exception with the code `BAD_ARGUMENTS`.
  *
  * Rings of areal geometries are in any orientation; coordinates are finite.
  *
  * Two geometries are compared as PostGIS compares them: they intersect if `Relation::intersects` of `Relation.h` says so
  * (`ST_Intersects`), and they are within a distance if `isWithinDistance` of `DistanceOps.h` says so (`ST_DWithin`).
  * Two single points are compared by the distance between them, which is the same.
  *
  * The clusters are the same sets as PostGIS finds. The numbers of the clusters of `clusterKMeans` are the ones of PostGIS.
  * The clusters of the other functions are numbered in the order of their first geometries in the array. PostGIS numbers
  * them in the order of the roots of its union-find structure, which depends on the order in which its spatial index returns
  * the neighbours; it is the order of the first geometries in most cases, but not always.
  */

namespace DB::Geo
{

/// `ST_ClusterDBSCAN`: the density-based clustering. The distance between two geometries is the least distance between
/// their points, so geometries that intersect are at the distance zero.
///
/// A geometry is a core geometry if at least `min_points` geometries, itself included, are within the distance `eps`
/// of it. Core geometries within `eps` of each other are in one cluster. A geometry that is not a core one but is
/// within `eps` of a core geometry (a border geometry) is in the cluster of the first such core geometry of the array.
/// The other geometries are in no cluster. With `min_points` of 0 or 1 every geometry is a core one, and the clusters
/// are the ones of `clusterWithin`.
///
/// Throws an exception with the code `BAD_ARGUMENTS` if `eps` or `min_points` is negative.
void clusterDBSCAN(std::span<const GeometryView> geometries, Float64 eps, Int64 min_points, Vector<Int64> & clusters);

/// `ST_ClusterWithin`, `ST_ClusterWithinWin`: two geometries are in one cluster if there is a chain of geometries
/// between them where every next one is within `distance` of the previous one.
///
/// Throws an exception with the code `BAD_ARGUMENTS` if `distance` is negative.
void clusterWithin(std::span<const GeometryView> geometries, Float64 distance, Vector<Int64> & clusters);

/// `ST_ClusterIntersecting`, `ST_ClusterIntersectingWin`: two geometries are in one cluster if there is a chain of
/// geometries between them where every next one intersects the previous one.
void clusterIntersecting(std::span<const GeometryView> geometries, Vector<Int64> & clusters);

/// `ST_ClusterKMeans`: `k` clusters of the centroids of the geometries with the least sum of the squares of the distances
/// from the centroids to the centres of their clusters, found by the algorithm of Lloyd from the initial centres that
/// PostGIS takes (two centroids far from each other, and then, one by one, the centroid that is the farthest from
/// the centres taken before). The result does not depend on anything random.
///
/// Less than `k` clusters are found if there are less than `k` different centroids.
/// If `k` is zero or negative, no geometry is in a cluster.
/// Throws an exception with the code `BAD_ARGUMENTS` if `k` is greater than the number of geometries.
void clusterKMeans(std::span<const GeometryView> geometries, Int64 k, Vector<Int64> & clusters);

/// `ST_ClusterKMeans` with the third argument: after the clustering, every cluster that has a centroid farther than
/// `max_radius` from its centre is divided in two, and the clusters are adjusted again, until there is no such cluster.
/// So there can be more than `k` clusters. A `max_radius` that is zero, negative or NaN means no limit.
void clusterKMeansWithMaxRadius(std::span<const GeometryView> geometries, Int64 k, Float64 max_radius, Vector<Int64> & clusters);

}
