#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>

#include <Common/Geometry/Distance.h>


#include <Common/logger_useful.h>

#include <Columns/ColumnTuple.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>

#include <memory>


namespace DB
{

namespace
{

template <typename CoordinateSystem>
class FunctionPolygonsDistance final : public IFunction
{
public:
    static inline const char * name;

    explicit FunctionPolygonsDistance() = default;

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionPolygonsDistance>();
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
        return "(Any, Any) -> Float64";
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
        return make_intrusive<DataTypeFloat64>();
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeFloat64>();
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto res_column = ColumnFloat64::create();
        auto & res_data = res_column->getData();
        res_data.reserve(input_rows_count);

        const GeometryKind left_kind = getGeometryKind(arguments[0].type);
        const GeometryKind right_kind = getGeometryKind(arguments[1].type);
        checkGeometryArgumentsAreNotPoints(left_kind, right_kind, getName());

        const RingCorrection correction = ringCorrectionFor<CoordinateSystem>();
        ColumnGeometries first(arguments[0].column, left_kind, correction, input_rows_count);
        ColumnGeometries second(arguments[1].column, right_kind, correction, input_rows_count);

        for (size_t i = 0; i < input_rows_count; ++i)
            res_data.push_back(Geo::distance<CoordinateSystem>(first.get(i), second.get(i)));

        return res_column;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }
};

template <>
const char * FunctionPolygonsDistance<Geo::Cartesian>::name = "polygonsDistanceCartesian";

template <>
const char * FunctionPolygonsDistance<Geo::Spherical>::name = "polygonsDistanceSpherical";

}

REGISTER_FUNCTION(PolygonsDistance)
{
    FunctionDocumentation::Description description_cartesian = R"(
Calculates distance between two polygons.
    )";
    FunctionDocumentation::Syntax syntax_cartesian = "polygonsDistanceCartesian(polygon1, polygon2)";
    FunctionDocumentation::Arguments arguments_cartesian = {
        {"polygon1", "A Polygon value", {"Polygon"}},
        {"polygon2", "A Polygon value", {"Polygon"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_cartesian = {"Returns the minimal distance between the two polygons", {"Float64"}};
    FunctionDocumentation::Examples examples_cartesian =
    {
    {
        "Distance example",
        R"(
SELECT polygonsDistanceCartesian([[[(0, 0), (0, 0.1), (0.1, 0.1), (0.1, 0)]]], [[[(10., 10.), (10., 40.), (40., 40.), (40., 10.), (10., 10.)]]])
        )",
        R"(
14.000714267493642
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_cartesian = {21, 4};
    FunctionDocumentation::Category category_cartesian = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_cartesian = {description_cartesian, syntax_cartesian, arguments_cartesian, {}, returned_value_cartesian, examples_cartesian, introduced_in_cartesian, category_cartesian};

    factory.registerFunction<FunctionPolygonsDistance<Geo::Cartesian>>(function_documentation_cartesian);

    FunctionDocumentation::Description description_spherical = R"(
Calculates the minimal distance between two points where one point belongs to the first polygon and the second to another polygon.
Spherical means that coordinates are interpreted as coordinates on a pure and ideal sphere, which is not true for the Earth.
Using this type of coordinate system speeds up execution, but of course is not precise.
    )";
    FunctionDocumentation::Syntax syntax_spherical = "polygonsDistanceSpherical(polygon1, polygon2)";
    FunctionDocumentation::Arguments arguments_spherical = {
        {"polygon1", "The first Polygon value.", {"Polygon"}},
        {"polygon2", "The second Polygon value.", {"Polygon"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_spherical = {"Returns the minimal distance between the two polygons on a sphere", {"Float64"}};
    FunctionDocumentation::Examples examples_spherical =
    {
    {
        "Spherical distance",
        R"(
SELECT polygonsDistanceSpherical([[[(0, 0), (0, 0.1), (0.1, 0.1), (0.1, 0)]]], [[[(10., 10.), (10., 40.), (40., 40.), (40., 10.), (10., 10.)]]])
        )",
        R"(
0.24372872211133823
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_spherical = {21, 4};
    FunctionDocumentation::Category category_spherical = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_spherical = {description_spherical, syntax_spherical, arguments_spherical, {}, returned_value_spherical, examples_spherical, introduced_in_spherical, category_spherical};

    factory.registerFunction<FunctionPolygonsDistance<Geo::Spherical>>(function_documentation_spherical);
}

}
