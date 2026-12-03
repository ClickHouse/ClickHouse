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

#include <Functions/geometry.h>
#include <Functions/geometryConverters.h>

#include <boost/geometry.hpp>
#include <boost/geometry/geometries/point_xy.hpp>
#include <boost/geometry/io/wkt/wkt.hpp>

#include <iomanip>
#include <limits>
#include <sstream>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int LOGICAL_ERROR;
extern const int INCORRECT_DATA;
}

template <typename Point>
struct AggregateFunctionGroupConvexHullData
{
    MultiPolygon<Point> accumulated;
    bool has_value = false;
};

template <typename Point>
class AggregateFunctionGroupConvexHull final
    : public IAggregateFunctionDataHelper<AggregateFunctionGroupConvexHullData<Point>, AggregateFunctionGroupConvexHull<Point>>
{
private:
    using Data = AggregateFunctionGroupConvexHullData<Point>;
    /// `std::nullopt` means `Geometry`.
    std::optional<GeometryColumnType> input_type;
    bool correct_geometry = true;
    size_t prune_interval;

public:
    static constexpr size_t kDefaultPruneInterval = 200;

private:
    static MultiPolygon<Point> computeHull(const MultiPolygon<Point> & accumulated)
    {
        if (accumulated.empty())
            return {};

        /// `boost::geometry::convex_hull` over only zero-vertex ranges never assigns its extreme
        /// points, and the output ring would contain uninitialized coordinates.
        bool any_points = false;
        for (const auto & poly : accumulated)
        {
            if (!poly.outer().empty())
            {
                any_points = true;
                break;
            }
        }
        if (!any_points)
            return {};

        Polygon<Point> hull;
        boost::geometry::convex_hull(accumulated, hull);

        MultiPolygon<Point> result;
        result.emplace_back(std::move(hull));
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
        : IAggregateFunctionDataHelper<Data, AggregateFunctionGroupConvexHull<Point>>(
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
            std::make_shared<AggregateFunctionGroupConvexHull<Point>>(this->argument_types, Array{}, correct_geometry),
            this->argument_types,
            Array{});
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    /// Accumulation helpers — shared by the main switch and the Geometry variant switch.
    static void accumulatePoint(Data & state, Point && point, bool should_correct)
    {
        Polygon<Point> polygon;
        polygon.outer().push_back(std::move(point));
        if (should_correct)
            boost::geometry::correct(polygon);
        state.accumulated.emplace_back(std::move(polygon));
        state.has_value = true;
    }

    static void accumulateMultiPoint(Data & state, MultiPoint<Point> && multipoint, bool should_correct)
    {
        if (multipoint.empty())
            return;
        Polygon<Point> polygon;
        polygon.outer().assign(multipoint.begin(), multipoint.end());
        if (should_correct)
            boost::geometry::correct(polygon);
        state.accumulated.emplace_back(std::move(polygon));
        state.has_value = true;
    }

    static void accumulateRing(Data & state, Ring<Point> && ring, bool should_correct)
    {
        /// Empty inputs contribute no points and would leave zero-vertex shells in the accumulator.
        if (ring.empty())
            return;
        Polygon<Point> polygon;
        polygon.outer() = std::move(ring);
        if (should_correct)
            boost::geometry::correct(polygon);
        state.accumulated.emplace_back(std::move(polygon));
        state.has_value = true;
    }

    static void accumulatePolygon(Data & state, Polygon<Point> && poly, bool should_correct)
    {
        if (poly.outer().empty())
            return;
        if (should_correct)
            boost::geometry::correct(poly);
        state.accumulated.emplace_back(std::move(poly));
        state.has_value = true;
    }

    static void accumulateMultiPolygon(Data & state, MultiPolygon<Point> && mpoly, bool should_correct)
    {
        for (auto & poly : mpoly)
        {
            if (poly.outer().empty())
                continue;
            if (should_correct)
                boost::geometry::correct(poly);
            state.accumulated.emplace_back(std::move(poly));
            state.has_value = true;
        }
    }

    static void accumulateLineString(Data & state, LineString<Point> && ls, bool should_correct)
    {
        if (ls.empty())
            return;
        Polygon<Point> polygon;
        polygon.outer().assign(ls.begin(), ls.end());
        if (should_correct)
            boost::geometry::correct(polygon);
        state.accumulated.emplace_back(std::move(polygon));
        state.has_value = true;
    }

    static void accumulateMultiLineString(Data & state, MultiLineString<Point> && mls, bool should_correct)
    {
        for (auto & ls : mls)
        {
            if (ls.empty())
                continue;
            Polygon<Point> polygon;
            polygon.outer().assign(ls.begin(), ls.end());
            if (should_correct)
                boost::geometry::correct(polygon);
            state.accumulated.emplace_back(std::move(polygon));
            state.has_value = true;
        }
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        auto & state = this->data(place);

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
            geometry_type = static_cast<GeometryColumnType>(global_discr);
        }

        switch (geometry_type)
        {
            case GeometryColumnType::Point: accumulatePoint(state, getPointFromField<Point>(field), should_correct); break;
            case GeometryColumnType::MultiPoint:
                accumulateMultiPoint(state, getMultiPointFromField<Point>(field), should_correct);
                break;
            case GeometryColumnType::Ring: accumulateRing(state, getRingFromField<Point>(field), should_correct); break;
            case GeometryColumnType::Polygon: accumulatePolygon(state, getPolygonFromField<Point>(field), should_correct); break;
            case GeometryColumnType::MultiPolygon:
                accumulateMultiPolygon(state, getMultiPolygonFromField<Point>(field), should_correct);
                break;
            case GeometryColumnType::Linestring:
                accumulateLineString(state, getLineStringFromField<Point>(field), should_correct);
                break;
            case GeometryColumnType::MultiLinestring:
                accumulateMultiLineString(state, getMultiLineStringFromField<Point>(field), should_correct);
                break;
            case GeometryColumnType::Null:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected geometry type in {}", getName());
        }

        /// Periodically prune interior points to bound memory.
        pruneIfNeeded(state);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        auto & state = this->data(place);
        const auto & rhs_state = this->data(rhs);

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
        const auto & state = this->data(place);

        writeBinaryLittleEndian(state.has_value, buf);
        if (!state.has_value)
            return;

        MultiPolygon<Point> hull = computeHull(state.accumulated);

        std::stringstream wkt_stream; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
        wkt_stream.exceptions(std::ios::failbit);
        wkt_stream << std::setprecision(std::numeric_limits<double>::max_digits10) << boost::geometry::wkt(hull);
        std::string wkt_str = wkt_stream.str();

        writeVarUInt(wkt_str.size(), buf);
        buf.write(wkt_str.data(), wkt_str.size());
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        auto & state = this->data(place);

        readBinaryLittleEndian(state.has_value, buf);
        if (!state.has_value)
            return;

        /// The same layout as `writeVarUInt` + raw bytes in `serialize`, but with a check of the size.
        String wkt_str;
        readStringBinary(wkt_str, buf);

        try
        {
            boost::geometry::read_wkt(wkt_str, state.accumulated);
        }
        catch (const boost::geometry::read_wkt_exception & e)
        {
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize the state of aggregate function {}: {}", getName(), e.what());
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto & state = this->data(place);

        auto & column_array = assert_cast<ColumnArray &>(to);

        if (!state.has_value)
        {
            /// Insert an empty ring.
            column_array.insertDefault();
            return;
        }

        /// Compute the convex hull of the accumulated multi-polygon.
        /// Zero-vertex input never assigns the extreme points inside `boost::geometry::convex_hull`,
        /// so the output ring would contain uninitialized coordinates.
        bool any_points = false;
        for (const auto & poly : state.accumulated)
        {
            if (!poly.outer().empty())
            {
                any_points = true;
                break;
            }
        }
        if (!any_points)
        {
            column_array.insertDefault();
            return;
        }

        Polygon<Point> hull_polygon;
        boost::geometry::convex_hull(state.accumulated, hull_polygon);

        /// The result is the outer ring of the convex hull polygon.
        const Ring<Point> & hull_ring = hull_polygon.outer();

        RingSerializer<Point> serializer;
        serializer.add(hull_ring);
        auto result_column = serializer.finalize();

        column_array.insertFrom(*result_column, 0);
    }
};

}
