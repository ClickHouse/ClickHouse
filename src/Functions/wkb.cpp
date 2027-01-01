#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionGeometryDomainChecked.h>
#include <Functions/geometryConverters.h>
#include <Common/WKB.h>

#include <memory>
#include <string>

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

/// `wkb` serializes exactly the named geometry types it has a transform for. Returns `nullptr` for
/// anything else, including `Ring` and the anonymous structural types (`Array(Tuple(Float64,
/// Float64))` and friends) that the geometry dispatch otherwise reads: they have no WKB
/// representation. Shared by `getReturnTypeImpl` and `executeImpl` so the domain is one predicate.
std::shared_ptr<IWKBTransform> tryGetWKBTransform(const DataTypePtr & type)
{
    const auto & name = type->getName();
    if (name == WKBPointTransform::name)
        return std::make_shared<WKBPointTransform>();
    if (name == WKBLineStringTransform::name)
        return std::make_shared<WKBLineStringTransform>();
    if (name == WKBPolygonTransform::name)
        return std::make_shared<WKBPolygonTransform>();
    if (name == WKBMultiPointTransform::name)
        return std::make_shared<WKBMultiPointTransform>();
    if (name == WKBMultiLineStringTransform::name)
        return std::make_shared<WKBMultiLineStringTransform>();
    if (name == WKBMultiPolygonTransform::name)
        return std::make_shared<WKBMultiPolygonTransform>();
    if (name == WKBGeometryCollectionTransform::name)
        return std::make_shared<WKBGeometryCollectionTransform>();
    return nullptr;
}

class FunctionWKB final : public FunctionGeometryDomainChecked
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

    /// The `ColumnsWithTypeAndName` overload lives in the base: it forwards to the check below.
    using FunctionGeometryDomainChecked::getReturnTypeImpl;

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        /// Stated here, so an argument `wkb` cannot serialize is refused during analysis rather than
        /// only once a row reaches `executeImpl`. `ILLEGAL_TYPE_OF_ARGUMENT` is the code
        /// `FunctionBaseVariantAdaptor` reads as type incompatibility, so a `Variant` alternative
        /// `wkb` refuses is skipped instead of failing the query.
        if (!tryGetWKBTransform(arguments[0]))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "{} function is not supported for type {}",
                getName(),
                arguments[0]->getName());
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override { return make_intrusive<DataTypeString>(); }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] ColumnPtr
    executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto res_column = ColumnString::create();

        auto transform = tryGetWKBTransform(arguments[0].type);
        if (!transform)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "{} function is not supported for type {}",
                getName(),
                arguments[0].type->getName());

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
