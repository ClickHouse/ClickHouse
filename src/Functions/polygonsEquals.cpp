#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>

#include <Common/Geometry/Relate.h>


#include <Common/logger_useful.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeCustomGeo.h>

#include <memory>
#include <utility>


namespace DB
{

namespace
{

template <typename CoordinateSystem>
class FunctionPolygonsEquals final : public IFunction
{
public:
    static const char * name;

    explicit FunctionPolygonsEquals() = default;

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionPolygonsEquals>();
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isVariadic() const override
    {
        return false;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 2;
    }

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
        checkGeometryArgumentsAreNotPoints(getGeometryKind(arguments[0].type), getGeometryKind(arguments[1].type), getName());
        return make_intrusive<DataTypeUInt8>();
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeUInt8>();
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto res_column = ColumnUInt8::create();
        auto & res_data = res_column->getData();
        res_data.reserve(input_rows_count);

        const GeometryKind left_kind = getGeometryKind(arguments[0].type);
        const GeometryKind right_kind = getGeometryKind(arguments[1].type);
        checkGeometryArgumentsAreNotPoints(left_kind, right_kind, getName());

        const RingCorrection correction = ringCorrectionFor<CoordinateSystem>();
        ColumnGeometries first(arguments[0].column, left_kind, correction, input_rows_count);
        ColumnGeometries second(arguments[1].column, right_kind, correction, input_rows_count);

        for (size_t i = 0; i < input_rows_count; ++i)
            res_data.push_back(Geo::equals<CoordinateSystem>(first.get(i), second.get(i)));

        return res_column;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }
};

template <>
const char * FunctionPolygonsEquals<Geo::Cartesian>::name = "polygonsEqualsCartesian";

}

REGISTER_FUNCTION(PolygonsEquals)
{
    FunctionDocumentation::Description description = R"(
Returns true if two polygons are equal.
    )";
    FunctionDocumentation::Syntax syntax = "polygonsEqualsCartesian(polygon1, polygon2)";
    FunctionDocumentation::Arguments arguments = {
        {"polygon1", "The first Polygon.", {"Polygon"}},
        {"polygon2", "The second Polygon.", {"Polygon"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns `1` if equal, otherwise `0`.", {"UInt8"}};
    FunctionDocumentation::Examples examples =
    {
    {
        "Equality check example",
        R"(
SELECT polygonsEqualsCartesian([[[(1., 1.), (1., 4.), (4., 4.), (4., 1.)]]], [[[(1., 1.), (1., 4.), (4., 4.), (4., 1.), (1., 1.)]]])
        )",
        R"(
1
    )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 4};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionPolygonsEquals<Geo::Cartesian>>(function_documentation);
}

}
