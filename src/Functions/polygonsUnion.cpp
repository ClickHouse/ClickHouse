#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>

#include <Common/Geometry/Overlay.h>


#include <Common/logger_useful.h>

#include <Columns/ColumnTuple.h>

#include <memory>


namespace DB
{

namespace
{

template <typename CoordinateSystem>
class FunctionPolygonsUnion final : public IFunction
{
public:
    static inline const char * name;

    explicit FunctionPolygonsUnion() = default;

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionPolygonsUnion>();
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

        Geo::FlatMultiPolygon result;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            Geo::unionOf<CoordinateSystem>(first.get(i), second.get(i), result);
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
const char * FunctionPolygonsUnion<Geo::Cartesian>::name = "polygonsUnionCartesian";

template <>
const char * FunctionPolygonsUnion<Geo::Spherical>::name = "polygonsUnionSpherical";

}

REGISTER_FUNCTION(PolygonsUnion)
{
    FunctionDocumentation::Description description_cartesian = R"(
Calculates the union of polygons.
    )";
    FunctionDocumentation::Syntax syntax_cartesian = "polygonsUnionCartesian(polygon1, polygon2)";
    FunctionDocumentation::Arguments arguments_cartesian = {
        {"polygon1", "The first Polygon.", {"Polygon"}},
        {"polygon2", "The second Polygon.", {"Polygon"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_cartesian = {"Returns the union of the polygons as a MultiPolygon.", {"MultiPolygon"}};
    FunctionDocumentation::Examples examples_cartesian =
    {
    {
        "Usage example",
        R"(
SELECT wkt(polygonsUnionCartesian([[[(0., 0.), (0., 3.), (1., 2.9), (2., 2.6), (2.6, 2.), (2.9, 1), (3., 0.), (0., 0.)]]], [[[(1., 1.), (1., 4.), (4., 4.), (4., 1.), (1., 1.)]]]))
        )",
        R"(
MULTIPOLYGON(((1 2.9,1 4,4 4,4 1,2.9 1,3 0,0 0,0 3,1 2.9)))
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_cartesian = {21, 4};
    FunctionDocumentation::Category category_cartesian = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_cartesian = {description_cartesian, syntax_cartesian, arguments_cartesian, {}, returned_value_cartesian, examples_cartesian, introduced_in_cartesian, category_cartesian};

    factory.registerFunction<FunctionPolygonsUnion<Geo::Cartesian>>(function_documentation_cartesian);

    FunctionDocumentation::Description description_spherical = R"(
Calculates a union (OR) of polygons.
    )";
    FunctionDocumentation::Syntax syntax_spherical = "polygonsUnionSpherical(polygon1, polygon2)";
    FunctionDocumentation::Arguments arguments_spherical = {
        {"polygon1", "The first Polygon.", {"Polygon"}},
        {"polygon2", "The second Polygon.", {"Polygon"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_spherical = {"Returns the union of the polygons as a MultiPolygon.", {"MultiPolygon"}};
    FunctionDocumentation::Examples examples_spherical =
    {
    {
        "Usage example",
        R"(
SELECT wkt(arrayMap(a -> arrayMap(b -> arrayMap(c -> (round(c.1, 6), round(c.2, 6)), b), a), polygonsUnionSpherical([[[(4.3613577, 50.8651821), (4.349556, 50.8535879), (4.3602419, 50.8435626), (4.3830299, 50.8428851), (4.3904543, 50.8564867), (4.3613148, 50.8651279)]]], [[[(4.346693, 50.858306), (4.367945, 50.852455), (4.366227, 50.840809), (4.344961, 50.833264), (4.338074, 50.848677), (4.346693, 50.858306)]]])))
        )",
        R"(
MULTIPOLYGON(((4.366605 50.843374,4.366227 50.840809,4.344961 50.833264,4.338074 50.848677,4.346693 50.858306,4.35268 50.856658,4.361358 50.865182,4.361315 50.865128,4.390454 50.856487,4.38303 50.842885,4.366605 50.843374)))
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_spherical = {21, 4};
    FunctionDocumentation::Category category_spherical = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_spherical = {description_spherical, syntax_spherical, arguments_spherical, {}, returned_value_spherical, examples_spherical, introduced_in_spherical, category_spherical};

    factory.registerFunction<FunctionPolygonsUnion<Geo::Spherical>>(function_documentation_spherical);
}

}
