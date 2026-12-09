#pragma once

#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>

#include <base/EnumReflection.h>

#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionHelpers.h>
#include <base/types.h>

#include <memory>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

/// Must match the global discriminators of the Geometry Variant type (`GeometryDiscriminator`),
/// except `GeometryCollection`: it is not a nested array of points, and the code that uses this enum does not support it.
enum class GeometryColumnType
{
    Linestring = 0,
    MultiLinestring = 1,
    MultiPolygon = 2,
    Point = 3,
    Polygon = 4,
    Ring = 5,
    MultiPoint = 6,
    Null = 255
};

inline GeometryKind toGeometryKind(GeometryColumnType type)
{
    switch (type)
    {
        case GeometryColumnType::Linestring: return GeometryKind::LineString;
        case GeometryColumnType::MultiLinestring: return GeometryKind::MultiLineString;
        case GeometryColumnType::MultiPolygon: return GeometryKind::MultiPolygon;
        case GeometryColumnType::Point: return GeometryKind::Point;
        case GeometryColumnType::Polygon: return GeometryKind::Polygon;
        case GeometryColumnType::Ring: return GeometryKind::Ring;
        case GeometryColumnType::MultiPoint: return GeometryKind::MultiPoint;
        case GeometryColumnType::Null: break;
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown type of geometry {}", static_cast<Int32>(type));
}

/// Tries to determine the geometry column type from a DataType.
/// Works for both custom-named types (like "Polygon") and base types
/// (like "Array(Array(Tuple(Float64, Float64)))") when the custom name is lost.
/// Returns std::nullopt if the type is not a recognized geometry type.
inline std::optional<GeometryColumnType> getGeometryColumnTypeFromDataType(const DataTypePtr & type)
{
    const String & type_name = type->getName();

    /// Check custom type names first.
    if (type_name == "Point") return GeometryColumnType::Point;
    if (type_name == "MultiPoint") return GeometryColumnType::MultiPoint;
    if (type_name == "Ring") return GeometryColumnType::Ring;
    if (type_name == "LineString") return GeometryColumnType::Linestring;
    if (type_name == "Polygon") return GeometryColumnType::Polygon;
    if (type_name == "MultiLineString") return GeometryColumnType::MultiLinestring;
    if (type_name == "MultiPolygon") return GeometryColumnType::MultiPolygon;

    /// Check structural types (when custom names are lost during expression analysis).
    auto is_point_type = [](const DataTypePtr & dt) -> bool
    {
        const auto * tuple = typeid_cast<const DataTypeTuple *>(dt.get());
        if (!tuple)
            return false;
        const auto & elems = tuple->getElements();
        return elems.size() == 2
            && WhichDataType(elems[0]).isFloat64()
            && WhichDataType(elems[1]).isFloat64();
    };

    /// Point: Tuple(Float64, Float64)
    if (is_point_type(type))
        return GeometryColumnType::Point;

    /// Ring/LineString: Array(Tuple(Float64, Float64))
    const auto * array1 = typeid_cast<const DataTypeArray *>(type.get());
    if (!array1)
        return std::nullopt;

    if (is_point_type(array1->getNestedType()))
        return GeometryColumnType::Ring;

    /// Polygon/MultiLineString: Array(Array(Tuple(Float64, Float64)))
    const auto * array2 = typeid_cast<const DataTypeArray *>(array1->getNestedType().get());
    if (!array2)
        return std::nullopt;

    if (is_point_type(array2->getNestedType()))
        return GeometryColumnType::Polygon;

    /// MultiPolygon: Array(Array(Array(Tuple(Float64, Float64))))
    const auto * array3 = typeid_cast<const DataTypeArray *>(array2->getNestedType().get());
    if (!array3)
        return std::nullopt;

    if (is_point_type(array3->getNestedType()))
        return GeometryColumnType::MultiPolygon;

    return std::nullopt;
}

}

/// GeometryColumnType has Null = 255, which is outside the default magic_enum range [-128, 127].
template <> struct magic_enum::customize::enum_range<DB::GeometryColumnType>
{
    static constexpr int min = 0;
    static constexpr int max = 255;
};

namespace DB
{

/// A function of one geometry that returns a number, such as its area.
/// `FunctionToCalculate` is called with the geometry of a row and its kind: `Float64 operator()(const Geo::GeometryView &, GeometryKind)`.
template <typename CoordinateSystem, typename FunctionToCalculate>
class FunctionGeometry final : public IFunction
{
public:
    static const char * name;

    explicit FunctionGeometry() = default;

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionGeometry>();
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
        return 1;
    }

    /// Declarative signature — covers `areaCartesian`, `areaSpherical`,
    /// `perimeterCartesian`, `perimeterSpherical`: a single geometry-typed
    /// argument, a `Float64` result.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any) -> Float64";
    }

    /// The `(Any)` signature is documentation-only: the DSL cannot express "must be a Geometry
    /// (or a custom Variant) type", so keep the legacy `getReturnTypeImpl(DataTypes)` authoritative
    /// to reject non-geometry arguments at analysis time instead of failing later in execution.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;
        return getReturnTypeImpl(data_types);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments[0]->getName() != "Geometry" && !getGeometryColumnTypeFromDataType(arguments[0]))
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument of function {} should be Geometry, got {}", getName(), arguments[0]->getName());
        }

        return std::make_shared<DataTypeFloat64>();
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return std::make_shared<DataTypeFloat64>();
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Geometry functions work with the Geometry type directly which is a Variant with custom name,
    /// and not with individual variant alternatives. So, don't use default implementation.
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return false; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto res_column = ColumnFloat64::create();
        auto & res_data = res_column->getData();
        res_data.resize(input_rows_count);

        /// The coordinates are not checked: the result for a NaN or an infinite coordinate is up to the function.
        const bool check_finite = false;

        const auto * column_variant = typeid_cast<const ColumnVariant *>(arguments.front().column.get());
        if (column_variant)
        {
            /// Geometry (Variant) type path.
            /// GeometryColumnType matches the global discriminators of the Geometry Variant, while the local
            /// order can differ (e.g. after a variant-to-variant conversion), so map local to global per row.
            /// Every alternative is a column of its own with only the rows of this alternative:
            /// its geometries are prepared when the first row of the alternative is met.
            constexpr size_t num_kinds = 7;
            std::optional<ColumnGeometries> geometries_by_type[num_kinds];

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                auto global_discr = column_variant->globalDiscriminatorAt(i);
                /// A collection is not a value of `GeometryColumnType`: the functions of this family do not take it.
                if (global_discr == static_cast<ColumnVariant::Discriminator>(GeometryDiscriminator::GeometryCollection))
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function {} does not support the geometry type GeometryCollection", getName());

                auto type = magic_enum::enum_cast<GeometryColumnType>(global_discr);
                if (!type)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown type of geometry {}", static_cast<Int32>(global_discr));

                if (*type == GeometryColumnType::Null)
                {
                    res_data[i] = 0;
                    continue;
                }

                const GeometryKind kind = toGeometryKind(*type);
                auto & geometries = geometries_by_type[static_cast<size_t>(*type)];
                if (!geometries)
                {
                    const ColumnPtr & variant = column_variant->getVariantPtrByGlobalDiscriminator(global_discr);
                    geometries.emplace(variant, kind, RingCorrection::None, variant->size(), check_finite);
                }
                res_data[i] = FunctionToCalculate()(geometries->get(column_variant->offsetAt(i)), kind);
            }
        }
        else
        {
            /// Individual geometry type path (e.g. Polygon from readWKTPolygon).
            auto geo_type = getGeometryColumnTypeFromDataType(arguments.front().type);
            if (!geo_type)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "First argument of function {} should be Geometry, got {}", getName(), arguments.front().type->getName());

            const GeometryKind kind = toGeometryKind(*geo_type);
            ColumnGeometries geometries(arguments.front().column, kind, RingCorrection::None, input_rows_count, check_finite);
            for (size_t i = 0; i < input_rows_count; ++i)
                res_data[i] = FunctionToCalculate()(geometries.get(i), kind);
        }

        return res_column;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }
};

}
