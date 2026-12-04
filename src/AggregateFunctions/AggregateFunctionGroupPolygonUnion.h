#pragma once

#include <AggregateFunctions/AggregateFunctionGroupPolygonOperations.h>
#include <Common/Geometry/Overlay.h>

namespace DB
{

struct GroupPolygonUnionPolicy
{
    static constexpr const char * name = "groupPolygonUnion";

    static bool canSkipAdd(const Geo::MultiPolygon &) { return false; }

    /// Replaces `accumulated` with the result of the operation on it and `other`.
    static void combine(Geo::MultiPolygon & accumulated, const Geo::MultiPolygon & other)
    {
        Geo::FlatMultiPolygon result;
        Geo::unionOf<Geo::Cartesian>(Geo::GeometryParts(accumulated), Geo::GeometryParts(other), result);
        accumulated = Geo::toMultiPolygon(result);
    }

    static bool tryShortCircuitMerge(Geo::MultiPolygon &, const Geo::MultiPolygon &) { return false; }
};

using AggregateFunctionGroupPolygonUnion = AggregateFunctionGroupPolygonOp<GroupPolygonUnionPolicy>;

}
