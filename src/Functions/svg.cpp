#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/geometryConverters.h>
#include <Columns/ColumnString.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/SVG.h>

#include <string>
#include <memory>

namespace DB
{

namespace
{

class FunctionSvg final : public IFunction
{
public:
    static inline const char * name = "svg";

    explicit FunctionSvg() = default;

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionSvg>();
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isVariadic() const override
    {
        return true;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 2;
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// The arity and the second argument's type are the signature's business; the geometry kind of
    /// the first argument is not expressible there, so it is checked in `getReturnTypeImpl`.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any, [String]) -> String";
    }

    /// Both overloads run the base implementation, which checks the call against the signature above,
    /// and then add the geometry-domain check the signature cannot express.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// `svg` is variadic, so `checkNumberOfArguments` lets any arity through and the base
        /// implementation is the only thing that checks the call against the signature. Run it first,
        /// so that `svg()` reports `NUMBER_OF_ARGUMENTS_DOESNT_MATCH` instead of reaching the
        /// first argument's type of an empty vector.
        auto return_type = IFunction::getReturnTypeImpl(arguments);

        checkGeometryArgumentIsGeometry(arguments[0].type);
        return return_type;
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        /// Same as above: the signature check guards `arguments[0]` and validates the optional style.
        auto return_type = IFunction::getReturnTypeImpl(arguments);

        checkGeometryArgumentIsGeometry(arguments[0]);
        return return_type;
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto res_column = ColumnString::create();
        bool has_style = arguments.size() > 1;
        ColumnPtr style;
        if (has_style)
            style = arguments[1].column;

        callOnGeometryDataType(arguments[0].type, [&] (const auto & type)
        {
            using TypeConverter = std::decay_t<decltype(type)>;
            using Converter = typename TypeConverter::Type;

            auto figures = Converter::convert(arguments[0].column->convertToFullColumnIfConst());

            String serialized;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                /// Rings are closed and oriented before they are drawn; points and lines are drawn as they are.
                if constexpr (requires { Geo::correct<Geo::Cartesian>(figures[i]); })
                    Geo::correct<Geo::Cartesian>(figures[i]);

                serialized.clear();
                Geo::writeSVG(figures[i], has_style ? style->getDataAt(i) : std::string_view{}, serialized);
                res_column->insertData(serialized.data(), serialized.size());
            }
        }
        );

        return res_column;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }
};

}

REGISTER_FUNCTION(Svg)
{
    FunctionDocumentation::Description description = R"(
Returns a string representation of a geometry in [SVG](https://en.wikipedia.org/wiki/SVG) format. The output SVG can be used directly in web pages to visualize geospatial data.
    )";
    FunctionDocumentation::Syntax syntax = "svg(geometry[, style])";
    FunctionDocumentation::Arguments arguments = {
        {"geometry", "Geometry object (Point, MultiPoint, Ring, LineString, MultiLineString, Polygon, MultiPolygon).", {"Point", "MultiPoint", "Ring", "LineString", "MultiLineString", "Polygon", "MultiPolygon"}},
        {"style", "Optional CSS style string to apply to the SVG element.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the SVG representation of the geometry.", {"String"}};
    FunctionDocumentation::Examples examples = {{"Basic point", "SELECT svg((0.0, 1.0))", R"(<circle cx="0" cy="1" r="5" style=""/>)"}};
    FunctionDocumentation::IntroducedIn introduced_in = {21, 4};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Geo;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionSvg>(documentation);
    factory.registerAlias("SVG", "svg");
}

}
