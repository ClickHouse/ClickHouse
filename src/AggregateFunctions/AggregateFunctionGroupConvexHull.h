#pragma once

#include <AggregateFunctions/IAggregateFunction.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsNumber.h>

#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <AggregateFunctions/AggregateFunctionGeoHelpers.h>
#include <Common/Geometry/ConvexHull.h>
#include <Common/Geometry/Measures.h>
#include <Functions/geometry.h>
#include <Functions/geometryConverters.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int LOGICAL_ERROR;
}

struct AggregateFunctionGroupConvexHullData
{
    Geo::MultiPolygon accumulated;
    bool has_value = false;
};

class AggregateFunctionGroupConvexHull final
    : public IAggregateFunctionDataHelper<AggregateFunctionGroupConvexHullData, AggregateFunctionGroupConvexHull>
{
private:
    using Data = AggregateFunctionGroupConvexHullData;
    /// `std::nullopt` means `Geometry`.
    std::optional<GeometryColumnType> input_type;
    bool correct_geometry = true;
    size_t prune_interval;

public:
    static constexpr size_t kDefaultPruneInterval = 200;

private:
    /// The convex hull of the exterior rings of the accumulated polygons; empty if they have no points.
    static Geo::Ring computeHullRing(const Geo::MultiPolygon & accumulated)
    {
        Geo::Ring hull;
        Geo::convexHull(Geo::GeometryParts(accumulated), hull);
        return hull;
    }

    static Geo::MultiPolygon computeHull(const Geo::MultiPolygon & accumulated)
    {
        Geo::MultiPolygon result;
        Geo::Ring hull = computeHullRing(accumulated);
        if (hull.empty())
            return result;

        Geo::Polygon polygon;
        polygon.outer = std::move(hull);
        result.emplace_back(std::move(polygon));
        return result;
    }

    /// Replaces the accumulated polygons by their convex hull once there are too many of them.
    /// The decision is based on the actual size of the accumulator, so that it also works for the states
    /// that were merged from deserialized states.
    void pruneIfNeeded(Data & state) const
    {
        if (state.accumulated.size() >= prune_interval)
            state.accumulated = computeHull(state.accumulated);
    }

    /// Returns `std::nullopt` for `Geometry`, whose rows are dispatched by their variant discriminator.
    /// The custom geo type name takes precedence; only a type without a custom name (e.g. a computed
    /// `Array(Array(Tuple(Float64, Float64)))`) is resolved structurally, the same way as for the other geo functions.
    static std::optional<GeometryColumnType> resolveInputType(const DataTypePtr & type)
    {
        if (type->getName() == "Geometry")
            return std::nullopt;

        if (auto geometry_type = getGeometryColumnTypeFromDataType(type))
            return *geometry_type;

        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Unsupported geometry type for {}: {}. Expected Point, MultiPoint, Ring, Polygon, MultiPolygon, LineString, MultiLineString, "
            "or Geometry",
            "groupConvexHull",
            type->getName());
    }

public:
    /// `parameters_` are the parameters as supplied by the user (empty when `prune_interval` is omitted),
    /// so that `getParameters` reports them back to combinators such as `-Array` and to `-State` result types.
    AggregateFunctionGroupConvexHull(
        const DataTypes & argument_types_,
        const Array & parameters_,
        bool correct_geometry_ = true,
        size_t prune_interval_ = kDefaultPruneInterval)
        : IAggregateFunctionDataHelper<Data, AggregateFunctionGroupConvexHull>(
              argument_types_, parameters_, DataTypeFactory::instance().get("Ring"))
        , input_type(resolveInputType(argument_types_.at(0)))
        , correct_geometry(correct_geometry_)
        , prune_interval(prune_interval_)
    {
    }

    [[nodiscard]] String getName() const override { return "groupConvexHull"; }

    /// `prune_interval` only bounds the memory used while accumulating and does not affect the serialized state,
    /// so the states with different `prune_interval` are interchangeable, e.g. `groupConvexHullMerge(10)` can read
    /// the states produced by `groupConvexHullState`.
    [[nodiscard]] bool haveSameStateRepresentationImpl(const IAggregateFunction & rhs) const override
    {
        return getName() == rhs.getName() && this->haveEqualArgumentTypes(rhs);
    }

    [[nodiscard]] DataTypePtr getNormalizedStateType() const override
    {
        return std::make_shared<DataTypeAggregateFunction>(
            std::make_shared<AggregateFunctionGroupConvexHull>(this->argument_types, Array{}, correct_geometry),
            this->argument_types,
            Array{});
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    /// Accumulation helpers — shared by the main switch and the Geometry variant switch.
    static void accumulatePoint(Data & state, Geo::Point && point, bool should_correct)
    {
        Geo::Polygon polygon;
        polygon.outer.push_back(std::move(point));
        if (should_correct)
            Geo::correct<Geo::Cartesian>(polygon);
        state.accumulated.emplace_back(std::move(polygon));
        state.has_value = true;
    }

    static void accumulateMultiPoint(Data & state, Geo::MultiPoint && multipoint, bool should_correct)
    {
        if (multipoint.empty())
            return;
        Geo::Polygon polygon;
        polygon.outer.assign(multipoint.begin(), multipoint.end());
        if (should_correct)
            Geo::correct<Geo::Cartesian>(polygon);
        state.accumulated.emplace_back(std::move(polygon));
        state.has_value = true;
    }

    static void accumulateRing(Data & state, Geo::Ring && ring, bool should_correct)
    {
        /// Empty inputs contribute no points and would leave zero-vertex shells in the accumulator.
        if (ring.empty())
            return;
        Geo::Polygon polygon;
        polygon.outer = std::move(ring);
        if (should_correct)
            Geo::correct<Geo::Cartesian>(polygon);
        state.accumulated.emplace_back(std::move(polygon));
        state.has_value = true;
    }

    static void accumulatePolygon(Data & state, Geo::Polygon && poly, bool should_correct)
    {
        if (poly.outer.empty())
            return;
        if (should_correct)
            Geo::correct<Geo::Cartesian>(poly);
        state.accumulated.emplace_back(std::move(poly));
        state.has_value = true;
    }

    static void accumulateMultiPolygon(Data & state, Geo::MultiPolygon && mpoly, bool should_correct)
    {
        for (auto & poly : mpoly)
        {
            if (poly.outer.empty())
                continue;
            if (should_correct)
                Geo::correct<Geo::Cartesian>(poly);
            state.accumulated.emplace_back(std::move(poly));
            state.has_value = true;
        }
    }

    static void accumulateLineString(Data & state, Geo::LineString && ls, bool should_correct)
    {
        if (ls.empty())
            return;
        Geo::Polygon polygon;
        polygon.outer.assign(ls.begin(), ls.end());
        if (should_correct)
            Geo::correct<Geo::Cartesian>(polygon);
        state.accumulated.emplace_back(std::move(polygon));
        state.has_value = true;
    }

    static void accumulateMultiLineString(Data & state, Geo::MultiLineString && mls, bool should_correct)
    {
        for (auto & ls : mls)
        {
            if (ls.empty())
                continue;
            Geo::Polygon polygon;
            polygon.outer.assign(ls.begin(), ls.end());
            if (should_correct)
                Geo::correct<Geo::Cartesian>(polygon);
            state.accumulated.emplace_back(std::move(polygon));
            state.has_value = true;
        }
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        auto & state = data(place);

        /// If the second argument is provided and is 0, skip geometry correction for this row.
        bool should_correct = correct_geometry;
        if (this->argument_types.size() == 2)
        {
            const auto & col = assert_cast<const ColumnUInt8 &>(*columns[1]);
            should_correct = col.getData()[row_num] != 0;
        }

        /// Extract via Field which works for any column type including ColumnConst.
        Field field;
        columns[0]->get(row_num, field);

        GeometryColumnType geometry_type = GeometryColumnType::Null;
        if (input_type)
        {
            geometry_type = *input_type;
        }
        else
        {
            /// Geometry (Variant) column: `GeometryColumnType` matches the global discriminators of `Geometry`.
            const IColumn * column = columns[0];
            size_t variant_row = row_num;
            if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
            {
                column = &column_const->getDataColumn();
                variant_row = 0;
            }
            const auto & variant_col = assert_cast<const ColumnVariant &>(*column);
            auto global_discr = variant_col.globalDiscriminatorAt(variant_row);
            if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
                return; /// NULL row, skip
            /// A collection is not a value of `GeometryColumnType`, and its members cannot be told apart in a `Field`.
            if (global_discr == static_cast<ColumnVariant::Discriminator>(GeometryDiscriminator::GeometryCollection))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Aggregate function {} does not support the geometry type GeometryCollection", getName());
            geometry_type = static_cast<GeometryColumnType>(global_discr);
        }

        switch (geometry_type)
        {
            case GeometryColumnType::Point: accumulatePoint(state, GeoAggregate::getPointFromField(field), should_correct); break;
            case GeometryColumnType::MultiPoint:
                accumulateMultiPoint(state, GeoAggregate::getPointsFromField<Geo::MultiPoint>(field), should_correct);
                break;
            case GeometryColumnType::Ring: accumulateRing(state, GeoAggregate::getPointsFromField<Geo::Ring>(field), should_correct); break;
            case GeometryColumnType::Polygon: accumulatePolygon(state, GeoAggregate::getPolygonFromField(field), should_correct); break;
            case GeometryColumnType::MultiPolygon:
                accumulateMultiPolygon(state, GeoAggregate::getMultiPolygonFromField(field), should_correct);
                break;
            case GeometryColumnType::Linestring:
                accumulateLineString(state, GeoAggregate::getPointsFromField<Geo::LineString>(field), should_correct);
                break;
            case GeometryColumnType::MultiLinestring:
                accumulateMultiLineString(state, GeoAggregate::getMultiLineStringFromField(field), should_correct);
                break;
            case GeometryColumnType::Null:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected geometry type in {}", getName());
        }

        /// Periodically prune interior points to bound memory.
        pruneIfNeeded(state);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        auto & state = data(place);
        const auto & rhs_state = data(rhs);

        if (!rhs_state.has_value)
            return;

        if (!state.has_value)
        {
            state.accumulated = rhs_state.accumulated;
            state.has_value = true;
        }
        else
        {
            /// Append all polygons from rhs into our accumulator.
            state.accumulated.insert(state.accumulated.end(), rhs_state.accumulated.begin(), rhs_state.accumulated.end());
        }

        /// Prune after merge if the combined state is large.
        pruneIfNeeded(state);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        /// The state must not be modified here: `serialize` can be called concurrently on a shared state
        /// (e.g. when the same column of a `Memory` table is read by several queries).
        /// So the hull, which minimizes the serialized size, is computed into a local geometry.
        const auto & state = data(place);

        writeBinaryLittleEndian(state.has_value, buf);
        if (!state.has_value)
            return;

        GeoAggregate::writeMultiPolygonState(computeHull(state.accumulated), buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        auto & state = data(place);

        readBinaryLittleEndian(state.has_value, buf);
        if (!state.has_value)
            return;

        GeoAggregate::readMultiPolygonState(state.accumulated, buf, getName());
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto & state = data(place);

        auto & column_array = assert_cast<ColumnArray &>(to);

        if (!state.has_value)
        {
            /// Insert an empty ring.
            column_array.insertDefault();
            return;
        }

        /// The result is the convex hull ring; it is empty if the accumulated geometries have no points.
        RingSerializer serializer;
        serializer.add(computeHullRing(state.accumulated));
        auto result_column = serializer.finalize();

        column_array.insertFrom(*result_column, 0);
    }
};

}
