#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>

#include <Common/Geometry/Relate.h>


#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>

#include <memory>

namespace DB
{

namespace
{

template <typename CoordinateSystem>
class FunctionpolygonsIntersect final : public IFunction
{
public:
    static inline const char * name;

    explicit FunctionpolygonsIntersect() = default;

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionpolygonsIntersect>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return false; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any, Any) -> UInt8";
    }

    /// Route the column path through the `DataTypes` override below: the base implementation answers
    /// from the signature above and would skip the geometry-domain check.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes argument_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            argument_types[i] = arguments[i].type;
        return getReturnTypeImpl(argument_types);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        checkGeometryArgumentsAreAreal(getGeometryKind(arguments[0].type), getGeometryKind(arguments[1].type), getName());
        return make_intrusive<DataTypeUInt8>();
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override { return make_intrusive<DataTypeUInt8>(); }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool isSpatialPredicate() const override { return std::is_same_v<CoordinateSystem, Geo::Cartesian>; }

    [[nodiscard]] ColumnPtr
    executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto res_column = ColumnUInt8::create();
        auto & res_data = res_column->getData();
        res_data.reserve(input_rows_count);

        const GeometryKind left_kind = getGeometryKind(arguments[0].type);
        const GeometryKind right_kind = getGeometryKind(arguments[1].type);
        checkGeometryArgumentsAreAreal(left_kind, right_kind, getName());

        const RingCorrection correction = ringCorrectionFor<CoordinateSystem>();
        ColumnGeometries first(arguments[0].column, left_kind, correction, input_rows_count);
        ColumnGeometries second(arguments[1].column, right_kind, correction, input_rows_count);

        for (size_t i = 0; i < input_rows_count; ++i)
            res_data.push_back(Geo::intersects<CoordinateSystem>(first.get(i), second.get(i)));

        return res_column;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
};


template <>
const char * FunctionpolygonsIntersect<Geo::Cartesian>::name = "polygonsIntersectCartesian";

template <>
const char * FunctionpolygonsIntersect<Geo::Spherical>::name = "polygonsIntersectSpherical";

}

REGISTER_FUNCTION(polygonsIntersect)
{
    factory.registerFunction<FunctionpolygonsIntersect<Geo::Cartesian>>(FunctionDocumentation{
        .description = R"(
        Returns true if the two [`Polygon`](/reference/data-types/geo#polygon) or [`MultiPolygon`](/reference/data-types/geo#multipolygon) intersect (share any common area or boundary).
    )",
        .syntax = "polygonsIntersectCartesian(polygon1, polygon2)",
        .arguments
        = {{"polygon1",
            "A value of type [`Polygon`](/reference/data-types/geo#polygon) or "
            "[`MultiPolygon`](/reference/data-types/geo#multipolygon)."},
           {"polygon2",
            "A value of type [`Polygon`](/reference/data-types/geo#polygon) or "
            "[`MultiPolygon`](/reference/data-types/geo#multipolygon)."}},
        .returned_value = {"Returns true (1) if the two polygons intersect. [`Bool`](/reference/data-types/boolean)."},
        .examples
        = {{"Usage example",
            R"(
                SELECT polygonsIntersectCartesian([[[(2., 2.), (2., 3.), (3., 3.), (3., 2.)]]], [[[(1., 1.), (1., 4.), (4., 4.), (4., 1.), (1., 1.)]]])

        )",
            R"(
┌─polygonsIntersectCartesian([[[(2., 2.), (2., 3.), (3., 3.), (3., 2.)]]], [[[(1., 1.), (1., 4.), (4., 4.), (4., 1.), (1., 1.)]]])─┐
│                                                                                                                                1 │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
        )"}},
        .introduced_in = {25, 7},
        .category = FunctionDocumentation::Category::Geo});

    factory.registerFunction<FunctionpolygonsIntersect<Geo::Spherical>>(FunctionDocumentation{
        .description = R"(
        Returns true if the two [`Polygon`](/reference/data-types/geo#polygon) or [`MultiPolygon`](/reference/data-types/geo#multipolygon) intersect (share any common area or boundary).
    )",
        .syntax = "polygonsIntersectSpherical(polygon1, polygon2)",
        .arguments
        = {{"polygon1",
            "A value of type [`Polygon`](/reference/data-types/geo#polygon) or "
            "[`MultiPolygon`](/reference/data-types/geo#multipolygon)."},
           {"polygon2",
            "A value of type [`Polygon`](/reference/data-types/geo#polygon) or "
            "[`MultiPolygon`](/reference/data-types/geo#multipolygon)."}},
        .returned_value = {"Returns true (1) if the two polygons intersect (share any common area or boundary). "
                           "[`Bool`](/reference/data-types/boolean)."},
        .examples
        = {{"Usage example",
            R"(
                SELECT polygonsIntersectSpherical([[[(2., 2.), (2., 3.), (3., 3.), (3., 2.)]]], [[[(1., 1.), (1., 4.), (4., 4.), (4., 1.), (1., 1.)]]])

        )",
            R"(
┌─polygonsIntersectSpherical([[[(2., 2.), (2., 3.), (3., 3.), (3., 2.)]]], [[[(1., 1.), (1., 4.), (4., 4.), (4., 1.), (1., 1.)]]])─┐
│                                                                                                                                1 │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
        )"}},
        .introduced_in = {25, 7},
        .category = FunctionDocumentation::Category::Geo});
}

}
