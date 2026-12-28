#pragma once

#include <AggregateFunctions/AggregateFunctionGroupPolygonOperations.h>
#include <Common/Geometry/Overlay.h>

namespace DB
{

struct GroupPolygonIntersectionPolicy
{
    static constexpr const char * name = "groupPolygonIntersection";

    static bool canSkipAdd(const Geo::MultiPolygon & accumulated) { return accumulated.empty(); }

    /// Replaces `accumulated` with the result of the operation on it and `other`.
    static void combine(Geo::MultiPolygon & accumulated, const Geo::MultiPolygon & other)
    {
        Geo::FlatMultiPolygon result;
        Geo::intersectionOf<Geo::Cartesian>(Geo::GeometryParts(accumulated), Geo::GeometryParts(other), result);
        accumulated = Geo::toMultiPolygon(result);
    }

    static bool tryShortCircuitMerge(Geo::MultiPolygon & lhs, const Geo::MultiPolygon & rhs)
    {
        if (lhs.empty())
            return true;
        if (rhs.empty())
        {
            lhs.clear();
            return true;
        }
        return false;
    }
};

using AggregateFunctionGroupPolygonIntersection = AggregateFunctionGroupPolygonOp<GroupPolygonIntersectionPolicy>;

}
