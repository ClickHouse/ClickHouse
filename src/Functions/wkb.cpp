#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>
#include <Common/WKB.h>

#include <memory>
#include <string>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace
{

class FunctionWKB final : public IFunction
{
public:
    static inline const char * name = "wkb";

    explicit FunctionWKB() = default;

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionWKB>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override { return std::make_shared<DataTypeString>(); }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] ColumnPtr
    executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto res_column = ColumnString::create();

        std::shared_ptr<IWKBTransform> transform;
        if (arguments[0].type->getName() == WKBPointTransform::name)
            transform = std::make_shared<WKBPointTransform>();
        else if (arguments[0].type->getName() == WKBLineStringTransform::name)
            transform = std::make_shared<WKBLineStringTransform>();
        else if (arguments[0].type->getName() == WKBPolygonTransform::name)
            transform = std::make_shared<WKBPolygonTransform>();
        else if (arguments[0].type->getName() == WKBMultiPointTransform::name)
            transform = std::make_shared<WKBMultiPointTransform>();
        else if (arguments[0].type->getName() == WKBMultiLineStringTransform::name)
            transform = std::make_shared<WKBMultiLineStringTransform>();
        else if (arguments[0].type->getName() == WKBMultiPolygonTransform::name)
            transform = std::make_shared<WKBMultiPolygonTransform>();
        else if (arguments[0].type->getName() == WKBGeometryCollectionTransform::name)
            transform = std::make_shared<WKBGeometryCollectionTransform>();
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "wkb function is not supported for type {}", arguments[0].type->getName());

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            std::string serialized = transform->dumpObject(*arguments[0].column, i);
            res_column->insertData(serialized.data(), serialized.size());
        }

        return res_column;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
};

}

REGISTER_FUNCTION(WKB)
{
    factory.registerFunction<FunctionWKB>(FunctionDocumentation{
        .description = R"(
    Converts a ClickHouse geometry object to its Well-Known Binary (WKB) representation in the little-endian byte order.
    The geometry is a `Point`, `MultiPoint`, `LineString`, `MultiLineString`, `Polygon`, `MultiPolygon`, `GeometryCollection`, or a `Geometry` with a value of one of these types.
    )",
        .syntax = "wkb(geometry)",
        .arguments{{"geometry", "The input geometry type to convert into WKB."}},
        .examples{
            {"first call",
             "CREATE TABLE IF NOT EXISTS geom1 (a Point) ENGINE = Memory();\n"
             "INSERT INTO geom1 VALUES((0, 0));\n"
             "SELECT hex(wkb(a)) FROM geom1;",
             R"(
┌─hex(wkb(a))────────────────────────────────┐
│ 010100000000000000000000000000000000000000 │
└────────────────────────────────────────────┘
                )"},
        },
        .introduced_in = {25, 7},
        .category = FunctionDocumentation::Category::Geo,
    });

    factory.registerAlias("WKB", "wkb");
}

}
