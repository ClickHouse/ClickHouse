#include <Functions/FunctionFactory.h>
#include <Functions/FunctionGeometryDomainChecked.h>
#include <Functions/geometryConverters.h>

#include <Common/Geometry/Overlay.h>
#include <Interpreters/CancellationBudget.h>


#include <Common/logger_useful.h>

#include <Columns/ColumnTuple.h>
#include <Columns/ColumnConst.h>

#include <memory>

namespace DB
{

namespace
{

template <typename CoordinateSystem>
class FunctionPolygonsSymDifference final : public FunctionGeometryDomainChecked
{
public:
    static const char * name;

    explicit FunctionPolygonsSymDifference() = default;

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionPolygonsSymDifference>();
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
        return "(Any, Any) -> MultiPolygon";
    }

    /// The `ColumnsWithTypeAndName` overload lives in the base: it forwards to the check below.
    using FunctionGeometryDomainChecked::getReturnTypeImpl;

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        checkGeometryArgumentsAreAreal(getGeometryKind(arguments[0]), getGeometryKind(arguments[1]), getName());
        return DataTypeFactory::instance().get("MultiPolygon");
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        MultiPolygonSerializer serializer;

        const GeometryKind left_kind = getGeometryKind(arguments[0].type);
        const GeometryKind right_kind = getGeometryKind(arguments[1].type);
        checkGeometryArgumentsAreAreal(left_kind, right_kind, getName());

        const RingCorrection correction = ringCorrectionFor<CoordinateSystem>();
        ColumnGeometries first(arguments[0].column, left_kind, correction, input_rows_count);
        ColumnGeometries second(arguments[1].column, right_kind, correction, input_rows_count);

        const auto check_cancellation = makeCancellationCheck(getName());
        CancellationBudget cancellation(check_cancellation);

        Geo::FlatMultiPolygon result;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            Geo::symDifferenceOf<CoordinateSystem>(first.get(i), second.get(i), result, &cancellation);
            serializer.add(result);
        }

        return serializer.finalize();
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }
};

template <>
const char * FunctionPolygonsSymDifference<Geo::Cartesian>::name = "polygonsSymDifferenceCartesian";

template <>
const char * FunctionPolygonsSymDifference<Geo::Spherical>::name = "polygonsSymDifferenceSpherical";

}

REGISTER_FUNCTION(PolygonsSymDifference)
{
    FunctionDocumentation::Description description_cartesian = R"(
The same as [`polygonsSymDifferenceSpherical`](#polygonsSymDifferenceSpherical), but the coordinates are in the Cartesian coordinate system; which is more close to the model of the real Earth.
    )";
    FunctionDocumentation::Syntax syntax_cartesian = "polygonsSymDifferenceCartesian(polygon1, polygon2)";
    FunctionDocumentation::Arguments arguments_cartesian = {
        {"polygon1", "The first Polygon.", {"Polygon"}},
        {"polygon2", "The second Polygon", {"Polygon"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_cartesian = {"Returns the symmetric difference of the polygons as a MultiPolygon.", {"MultiPolygon"}};
    FunctionDocumentation::Examples examples_cartesian =
    {
    {
        "Usage example",
        R"(
SELECT wkt(polygonsSymDifferenceCartesian([[[(0, 0), (0, 3), (1, 2.9), (2, 2.6), (2.6, 2), (2.9, 1), (3, 0), (0, 0)]]], [[[(1., 1.), (1., 4.), (4., 4.), (4., 1.), (1., 1.)]]]))
        )",
        R"(
MULTIPOLYGON(((1 2.9,1 1,2.9 1,3 0,0 0,0 3,1 2.9)),((1 2.9,1 4,4 4,4 1,2.9 1,2.6 2,2 2.6,1 2.9)))
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_cartesian = {21, 4};
    FunctionDocumentation::Category category_cartesian = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_cartesian = {description_cartesian, syntax_cartesian, arguments_cartesian, {}, returned_value_cartesian, examples_cartesian, introduced_in_cartesian, category_cartesian};

    factory.registerFunction<FunctionPolygonsSymDifference<Geo::Cartesian>>(function_documentation_cartesian);

    FunctionDocumentation::Description description_spherical = R"(
Calculates the spatial set theoretic symmetric difference (XOR) between two polygons
    )";
    FunctionDocumentation::Syntax syntax_spherical = "polygonsSymDifferenceSpherical(polygon1, polygon2)";
    FunctionDocumentation::Arguments arguments_spherical = {
        {"polygon1", "The first Polygon.", {"Polygon"}},
        {"polygon2", "The second Polygon", {"Polygon"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_spherical = {"Returns the symmetric difference of the polygons as a MultiPolygon.", {"MultiPolygon"}};
    FunctionDocumentation::Examples examples_spherical =
    {
    {
        "Usage example",
        R"(
SELECT wkt(arrayMap(a -> arrayMap(b -> arrayMap(c -> (round(c.1, 6), round(c.2, 6)), b), a), arraySort(polygonsSymDifferenceSpherical([[(50., 50.), (50., -50.), (-50., -50.), (-50., 50.), (50., 50.)], [(10., 10.), (10., 40.), (40., 40.), (40., 10.), (10., 10.)], [(-10., -10.), (-10., -40.), (-40., -40.), (-40., -10.), (-10., -10.)]], [[(-20., -20.), (-20., 20.), (20., 20.), (20., -20.), (-20., -20.)]]))));
        )",
        R"(
MULTIPOLYGON(((-20 -10.306749,-10 -10,-10 -20.879084,-20 -20,-20 -10.306749)),((10 20.879084,20 20,20 10.306749,10 10,10 20.879084)),((50 50,50 -50,-50 -50,-50 50,50 50),(10 20.879084,-20 20,-20 -10.306749,-40 -10,-40 -40,-10 -40,-10 -20.879084,20 -20,20 10.306749,40 10,40 40,10 40,10 20.879084)))
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_spherical = {21, 4};
    FunctionDocumentation::Category category_spherical = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_spherical = {description_spherical, syntax_spherical, arguments_spherical, {}, returned_value_spherical, examples_spherical, introduced_in_spherical, category_spherical};

    factory.registerFunction<FunctionPolygonsSymDifference<Geo::Spherical>>(function_documentation_spherical);
}

}
