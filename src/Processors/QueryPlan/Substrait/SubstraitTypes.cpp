#include <Processors/QueryPlan/Substrait/SubstraitTypes.h>

#if USE_SUBSTRAIT

#include <ranges>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

SubstraitType::SubstraitType(Kind kind_, bool nullable_)
    : kind(kind_)
    , nullable(nullable_)
{
    if (kind == Kind::FixedBinary || kind == Kind::Decimal || kind == Kind::List)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Substrait type {} cannot be built without its parameters", signatureName(kind));
}

SubstraitType SubstraitType::fixedBinary(Int32 length, bool nullable)
{
    SubstraitType type;
    type.kind = Kind::FixedBinary;
    type.nullable = nullable;
    type.length = length;
    return type;
}

SubstraitType SubstraitType::decimal(Int32 precision, Int32 scale, bool nullable)
{
    SubstraitType type;
    type.kind = Kind::Decimal;
    type.nullable = nullable;
    type.precision = precision;
    type.scale = scale;
    return type;
}

SubstraitType SubstraitType::list(SubstraitType element, bool nullable)
{
    SubstraitType type;
    type.kind = Kind::List;
    type.nullable = nullable;
    type.element = std::make_shared<const SubstraitType>(std::move(element));
    return type;
}

std::string_view SubstraitType::signatureName(Kind kind)
{
    switch (kind)
    {
        case Kind::Bool: return "bool";
        case Kind::I8: return "i8";
        case Kind::I16: return "i16";
        case Kind::I32: return "i32";
        case Kind::I64: return "i64";
        case Kind::Fp32: return "fp32";
        case Kind::Fp64: return "fp64";
        case Kind::String: return "str";
        case Kind::Date: return "date";
        case Kind::UUID: return "uuid";
        /// A type of an extension is `u!` and its name in the extension.
        case Kind::U8: return "u!u8";
        case Kind::U16: return "u!u16";
        case Kind::U32: return "u!u32";
        case Kind::U64: return "u!u64";
        case Kind::FixedBinary: return "fbin";
        case Kind::Decimal: return "dec";
        case Kind::List: return "list";
    }
}

bool SubstraitType::hasPortableOrder() const
{
    switch (kind)
    {
        case Kind::Bool:
        case Kind::I8:
        case Kind::I16:
        case Kind::I32:
        case Kind::I64:
        case Kind::U8:
        case Kind::U16:
        case Kind::U32:
        case Kind::U64:
        case Kind::Fp32:
        case Kind::Fp64:
        case Kind::String:
        case Kind::Date:
        case Kind::FixedBinary:
        case Kind::Decimal: return true;
        /// ClickHouse compares the second half first.
        case Kind::UUID:
        /// A NULL or a NaN can hide inside.
        case Kind::List: return false;
    }
}

bool SubstraitType::containsFloat() const { return isFloat() || (kind == Kind::List && element->containsFloat()); }

/// A NULL or a NaN inside a list equals itself only in ClickHouse.
bool SubstraitType::hasPortableEquality() const
{
    return kind != Kind::List || (!element->nullable && !element->isFloat() && element->hasPortableEquality());
}

bool SubstraitType::operator==(const SubstraitType & other) const { return nullable == other.nullable && equalsIgnoringNullability(other); }

bool SubstraitType::equalsIgnoringNullability(const SubstraitType & other) const
{
    if (kind != other.kind || length != other.length || precision != other.precision || scale != other.scale)
        return false;
    return kind != Kind::List || *element == *other.element;
}

substrait::Type SubstraitType::toProto(SubstraitPlanExtensions & extensions) const
{
    const auto nullability = nullable ? substrait::Type_Nullability_NULLABILITY_NULLABLE : substrait::Type_Nullability_NULLABILITY_REQUIRED;

    substrait::Type result;
    switch (kind)
    {
        case Kind::Bool: result.mutable_bool_()->set_nullability(nullability); break;
        case Kind::I8: result.mutable_i8()->set_nullability(nullability); break;
        case Kind::I16: result.mutable_i16()->set_nullability(nullability); break;
        case Kind::I32: result.mutable_i32()->set_nullability(nullability); break;
        case Kind::I64: result.mutable_i64()->set_nullability(nullability); break;
        case Kind::Fp32: result.mutable_fp32()->set_nullability(nullability); break;
        case Kind::Fp64: result.mutable_fp64()->set_nullability(nullability); break;
        case Kind::String: result.mutable_string()->set_nullability(nullability); break;
        case Kind::Date: result.mutable_date()->set_nullability(nullability); break;
        case Kind::UUID: result.mutable_uuid()->set_nullability(nullability); break;
        case Kind::U8:
        case Kind::U16:
        case Kind::U32:
        case Kind::U64: {
            auto * user_defined = result.mutable_user_defined();
            const auto name_in_extension = signatureName().substr(std::string_view("u!").size());
            user_defined->set_type_reference(extensions.internType(SubstraitExtensionURN::unsigned_integers, name_in_extension));
            user_defined->set_nullability(nullability);
            break;
        }
        case Kind::FixedBinary: {
            auto * fixed_binary = result.mutable_fixed_binary();
            fixed_binary->set_length(length);
            fixed_binary->set_nullability(nullability);
            break;
        }
        case Kind::Decimal: {
            auto * decimal = result.mutable_decimal();
            decimal->set_precision(precision);
            decimal->set_scale(scale);
            decimal->set_nullability(nullability);
            break;
        }
        case Kind::List: {
            auto * list = result.mutable_list();
            *list->mutable_type() = element->toProto(extensions);
            list->set_nullability(nullability);
            break;
        }
    }
    return result;
}

SubstraitResult<SubstraitType> convertTypeToSubstrait(const DataTypePtr & type)
{
    using Kind = SubstraitType::Kind;

    /// LowCardinality is an encoding, not a semantic type. Unwrapping is lossless.
    const bool nullable = isNullableOrLowCardinalityNullable(type);
    const DataTypePtr nested = removeLowCardinalityAndNullable(type);

    if (isBool(nested))
        return SubstraitType(Kind::Bool, nullable);

    WhichDataType which(nested);

    switch (which.idx)
    {
        case TypeIndex::Int8: return SubstraitType(Kind::I8, nullable);
        case TypeIndex::Int16: return SubstraitType(Kind::I16, nullable);
        case TypeIndex::Int32: return SubstraitType(Kind::I32, nullable);
        case TypeIndex::Int64: return SubstraitType(Kind::I64, nullable);
        case TypeIndex::UInt8: return SubstraitType(Kind::U8, nullable);
        case TypeIndex::UInt16: return SubstraitType(Kind::U16, nullable);
        case TypeIndex::UInt32: return SubstraitType(Kind::U32, nullable);
        case TypeIndex::UInt64: return SubstraitType(Kind::U64, nullable);
        case TypeIndex::Float32: return SubstraitType(Kind::Fp32, nullable);
        case TypeIndex::Float64: return SubstraitType(Kind::Fp64, nullable);
        case TypeIndex::String:
            /// `String` holds any bytes and Substrait `string` is UTF-8. The plan holds no data, so the data handoff has to validate it.
            return SubstraitType(Kind::String, nullable);
        case TypeIndex::Date:
        case TypeIndex::Date32: return SubstraitType(Kind::Date, nullable);
        case TypeIndex::UUID: return SubstraitType(Kind::UUID, nullable);
        case TypeIndex::FixedString: {
            const auto & fixed = assert_cast<const DataTypeFixedString &>(*nested);
            return SubstraitType::fixedBinary(static_cast<Int32>(fixed.getN()), nullable);
        }
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
            return SubstraitType::decimal(
                static_cast<Int32>(getDecimalPrecision(*nested)), static_cast<Int32>(getDecimalScale(*nested)), nullable);
        case TypeIndex::Array: {
            const auto & array = assert_cast<const DataTypeArray &>(*nested);
            auto element = convertTypeToSubstrait(array.getNestedType());
            if (!element)
                return std::unexpected(std::move(element.error()));
            return SubstraitType::list(std::move(*element), nullable);
        }
        case TypeIndex::Tuple: return blocked(fmt::format("type {} is not supported yet", type->getName()));
        default: return blocked(fmt::format("type {} has no exact Substrait representation", type->getName()));
    }
}

String substraitFunctionSignature(std::string_view name, const SubstraitDeclaredArguments & arguments)
{
    const auto name_of = [](const std::optional<SubstraitType::Kind> & kind) -> std::string_view
    { return kind ? SubstraitType::signatureName(*kind) : "any"; };
    return fmt::format("{}:{}", name, fmt::join(arguments | std::views::transform(name_of), "_"));
}

}

#endif
