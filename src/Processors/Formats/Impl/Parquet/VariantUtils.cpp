#include <Processors/Formats/Impl/Parquet/VariantUtils.h>
#include <Processors/Formats/Impl/Parquet/VariantReader.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <IO/ReadHelpers.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace DB::Parquet
{

namespace
{

bool tryInsertFlatJSONPathImpl(
    Object & object,
    std::string_view path,
    Field value,
    const FormatSettings * format_settings,
    size_t depth)
{
    if (format_settings)
        VariantReader::checkVariantReadDepth(*format_settings, depth);

    auto [head, tail] = Nested::splitName(path);
    String key = format_settings
        ? unescapeVariantJSONPathComponent(head, format_settings->json.json_type_escape_dots_in_keys)
        : unescapeDotInJSONKey(String(head));

    if (tail.empty())
    {
        auto [_, inserted] = object.try_emplace(std::move(key), std::move(value));
        return inserted;
    }

    auto [it, inserted] = object.try_emplace(key, Object{});
    if (!inserted && it->second.getType() != Field::Types::Object)
        return false;

    return tryInsertFlatJSONPathImpl(it->second.safeGet<Object>(), tail, std::move(value), format_settings, depth + 1);
}

bool tryBuildNestedObjectFieldImpl(
    Field flat_object_field,
    Field & nested_object_field,
    const FormatSettings * format_settings,
    size_t depth)
{
    if (format_settings)
        VariantReader::checkVariantReadDepth(*format_settings, depth);

    if (flat_object_field.getType() != Field::Types::Object)
        return false;

    Object nested_object;
    Object flat_object = std::move(flat_object_field).safeGet<Object>();
    for (auto & [path, value] : flat_object)
    {
        if (!tryInsertFlatJSONPathImpl(nested_object, path, std::move(value), format_settings, depth))
            return false;
    }

    nested_object_field = std::move(nested_object);
    return true;
}

}

bool isNullableStringType(const IDataType * type)
{
    if (!type)
        return false;

    if (typeid_cast<const DataTypeString *>(type))
        return true;

    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type))
        return typeid_cast<const DataTypeString *>(nullable->getNestedType().get());

    return false;
}

bool isStoredJSONVariantTypeHint(std::string_view hint)
{
    return hint == "JSON" || hint.starts_with("JSON(") || hint == "Nullable(JSON)" || hint.starts_with("Nullable(JSON(");
}

DataTypePtr getVariantTypeHintFromMetadata(std::string_view hint, bool enable_json_parsing)
{
    if (hint.empty())
        return {};

    if (hint == "Dynamic")
        return make_intrusive<DataTypeDynamic>();

    if (hint == "Nullable(Dynamic)")
        return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDynamic>());

    if (isStoredJSONVariantTypeHint(hint))
    {
        if (enable_json_parsing)
            return DataTypeFactory::instance().get(String(hint));

        if (hint.starts_with("Nullable("))
            return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>());

        return make_intrusive<DataTypeString>();
    }

    return {};
}

String getVariantTypeHintForMetadata(const IDataType * type)
{
    if (!type)
        return {};

    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type))
    {
        String nested_hint = getVariantTypeHintForMetadata(nullable->getNestedType().get());
        if (nested_hint.empty())
            return {};

        return "Nullable(" + nested_hint + ")";
    }

    if (typeid_cast<const DataTypeDynamic *>(type))
        return "Dynamic";

    if (const auto * object = typeid_cast<const DataTypeObject *>(type))
    {
        if (object->getSchemaFormat() == DataTypeObject::SchemaFormat::JSON)
            return object->getName();
    }

    return {};
}

DataTypePtr unwrapVariantTypeHint(DataTypePtr type)
{
    while (type)
    {
        if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type.get()))
        {
            type = nullable->getNestedType();
            continue;
        }

        if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(type.get()))
        {
            type = low_cardinality->getDictionaryType();
            continue;
        }

        break;
    }

    return type;
}

DataTypePtr makeVariantWrappedTypedValueType(const DataTypePtr & type)
{
    /// Nested `typed_value` lives inside the outer `{ value, typed_value }` wrapper.
    /// For object payloads (`Tuple`) we need `typed_value` itself to be nullable so readers can
    /// distinguish "row used residual `value`" from "row used shredded object fields". Arrays
    /// cannot be wrapped in `Nullable` in ClickHouse types, so keep them as-is.
    ///
    /// An array `typed_value` therefore cannot be absent for an individual row, and a row of an
    /// array-shredded path that is not an array would have to be written as `value = <residual>`
    /// together with `typed_value = []`, which a foreign `Parquet` `VARIANT` reader cannot tell
    /// from a genuinely empty array. The shredded shape is chosen over the whole file, and
    /// `constructShreddedType` shreds a path as an array only when every value of that path
    /// (including nested array elements) is an array, so such a row never exists: a path with mixed
    /// array and non-array values stays in the residual `value`. `encodeVariantShreddedTypedValueColumnar`
    /// enforces this invariant instead of emitting the ambiguous filler.
    DataTypePtr typed_value_type;
    if (typeid_cast<const DataTypeTuple *>(type.get()))
        typed_value_type = make_intrusive<DataTypeNullable>(type);
    else if (typeid_cast<const DataTypeArray *>(type.get()))
        typed_value_type = type;
    else
        typed_value_type = make_intrusive<DataTypeNullable>(type);

    DataTypes elements
    {
        make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()),
        typed_value_type,
    };
    Names names {"value", "typed_value"};
    return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeTuple>(elements, names));
}

DataTypePtr makeVariantExactOutputTypeNullable(const DataTypePtr & type)
{
    if (!type)
        return type;

    if (typeid_cast<const DataTypeNullable *>(type.get()))
        return type;

    if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(type.get()))
    {
        DataTypePtr dictionary_type = low_cardinality->getDictionaryType();
        if (!typeid_cast<const DataTypeNullable *>(dictionary_type.get()))
        {
            if (!dictionary_type->canBeInsideNullable())
                return nullptr;
            dictionary_type = makeNullable(dictionary_type);
        }
        return make_intrusive<DataTypeLowCardinality>(dictionary_type);
    }

    /// `Array`, `Map`, `Dynamic` and `Variant` cannot be wrapped: a `VARIANT` array such as `[[1], null]`
    /// has no exact ClickHouse type and must be materialized through a non-exact element carrier.
    if (!type->canBeInsideNullable())
        return nullptr;

    return makeNullable(type);
}

size_t getVariantDecimalCarrierWidth(VariantPrimitiveType primitive_type, UInt8 scale)
{
    if (scale > DataTypeDecimal<Decimal128>::maxPrecision())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: decimal scale {} exceeds 38", static_cast<UInt32>(scale));

    size_t physical_width = 16;
    if (primitive_type == VariantPrimitiveType::Decimal4)
        physical_width = 4;
    else if (primitive_type == VariantPrimitiveType::Decimal8)
        physical_width = 8;

    if (physical_width <= 4 && scale <= DataTypeDecimal<Decimal32>::maxPrecision())
        return 4;
    if (physical_width <= 8 && scale <= DataTypeDecimal<Decimal64>::maxPrecision())
        return 8;
    return 16;
}

DataTypePtr getParquetVariantScalarType(VariantPrimitiveType primitive_type, std::optional<UInt8> scale)
{
    switch (primitive_type)
    {
        case VariantPrimitiveType::BooleanTrue:
        case VariantPrimitiveType::BooleanFalse:
        {
            static const DataTypePtr type = DataTypeFactory::instance().get("Bool");
            return type;
        }
        case VariantPrimitiveType::Int8:
        {
            static const DataTypePtr type = make_intrusive<DataTypeInt8>();
            return type;
        }
        case VariantPrimitiveType::Int16:
        {
            static const DataTypePtr type = make_intrusive<DataTypeInt16>();
            return type;
        }
        case VariantPrimitiveType::Int32:
        {
            static const DataTypePtr type = make_intrusive<DataTypeInt32>();
            return type;
        }
        case VariantPrimitiveType::Int64:
        {
            static const DataTypePtr type = make_intrusive<DataTypeInt64>();
            return type;
        }
        case VariantPrimitiveType::Float:
        {
            static const DataTypePtr type = make_intrusive<DataTypeFloat32>();
            return type;
        }
        case VariantPrimitiveType::Double:
        {
            static const DataTypePtr type = make_intrusive<DataTypeFloat64>();
            return type;
        }
        case VariantPrimitiveType::Date:
        {
            static const DataTypePtr type = make_intrusive<DataTypeDate32>();
            return type;
        }
        case VariantPrimitiveType::TimestampMicros:
        {
            static const DataTypePtr type = make_intrusive<DataTypeDateTime64>(6, "UTC");
            return type;
        }
        case VariantPrimitiveType::TimestampNtzMicros:
        {
            static const DataTypePtr type = make_intrusive<DataTypeDateTime64>(6);
            return type;
        }
        case VariantPrimitiveType::TimeNtzMicros:
        {
            static const DataTypePtr type = make_intrusive<DataTypeTime64>(6);
            return type;
        }
        case VariantPrimitiveType::TimestampNanos:
        {
            static const DataTypePtr type = make_intrusive<DataTypeDateTime64>(9, "UTC");
            return type;
        }
        case VariantPrimitiveType::TimestampNtzNanos:
        {
            static const DataTypePtr type = make_intrusive<DataTypeDateTime64>(9);
            return type;
        }
        case VariantPrimitiveType::String:
        case VariantPrimitiveType::Binary:
        {
            static const DataTypePtr type = make_intrusive<DataTypeString>();
            return type;
        }
        case VariantPrimitiveType::UUID:
        {
            static const DataTypePtr type = make_intrusive<DataTypeUUID>();
            return type;
        }
        /// The `VARIANT` specification allows scales 0..38 for every decimal width, so a scale that does
        /// not fit the physical width's carrier selects a wider carrier (see `getVariantDecimalCarrierWidth`).
        case VariantPrimitiveType::Decimal4:
        case VariantPrimitiveType::Decimal8:
        case VariantPrimitiveType::Decimal16:
        {
            UInt8 decimal_scale = scale.value_or(0);
            switch (getVariantDecimalCarrierWidth(primitive_type, decimal_scale))
            {
                case 4:
                    return make_intrusive<DataTypeDecimal<Decimal32>>(static_cast<UInt32>(DataTypeDecimal<Decimal32>::maxPrecision()), decimal_scale);
                case 8:
                    return make_intrusive<DataTypeDecimal<Decimal64>>(static_cast<UInt32>(DataTypeDecimal<Decimal64>::maxPrecision()), decimal_scale);
                default:
                    return make_intrusive<DataTypeDecimal<Decimal128>>(static_cast<UInt32>(DataTypeDecimal<Decimal128>::maxPrecision()), decimal_scale);
            }
        }
        case VariantPrimitiveType::Null:
            break;
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported scalar `Parquet` `VARIANT` primitive tag: {}", static_cast<UInt32>(primitive_type));
}

DataTypePtr inferVariantMaterializationType(const VariantReader::VariantValue & value, const FormatSettings & format_settings, size_t depth)
{
    VariantReader::checkVariantReadDepth(format_settings, depth);

    if (value.exact_type)
        return value.exact_type;

    if (value.isObjectLike())
        return make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON);

    if (value.isArray())
    {
        DataTypePtr common_element_type;
        bool has_null_elements = false;
        bool has_non_null_elements = false;
        bool all_non_null_elements_are_object_like = true;

        for (const auto & element : value.array_elements)
        {
            if (element.isNull())
                continue;

            has_non_null_elements = true;
            if (!element.isObjectLike())
                all_non_null_elements_are_object_like = false;
        }

        for (const auto & element : value.array_elements)
        {
            if (element.isNull())
            {
                has_null_elements = true;
                continue;
            }

            auto element_type = inferVariantMaterializationType(element, format_settings, depth + 1);
            if (!element_type)
            {
                if (all_non_null_elements_are_object_like)
                    return make_intrusive<DataTypeArray>(make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON));

                return make_intrusive<DataTypeArray>(make_intrusive<DataTypeDynamic>());
            }

            if (!common_element_type)
            {
                common_element_type = std::move(element_type);
                continue;
            }

            if (!common_element_type->equals(*element_type))
            {
                if (all_non_null_elements_are_object_like)
                    return make_intrusive<DataTypeArray>(make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON));

                return make_intrusive<DataTypeArray>(make_intrusive<DataTypeDynamic>());
            }
        }

        if (!common_element_type)
        {
            if (has_non_null_elements && all_non_null_elements_are_object_like)
                return make_intrusive<DataTypeArray>(make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON));

            return make_intrusive<DataTypeArray>(make_intrusive<DataTypeDynamic>());
        }

        if (has_null_elements)
        {
            common_element_type = makeVariantExactOutputTypeNullable(common_element_type);
            /// E.g. `[[1], null]`: the element type cannot be inside `Nullable`, and `Dynamic` is the only
            /// element type that holds both the nested arrays and the nulls.
            if (!common_element_type)
                return make_intrusive<DataTypeArray>(make_intrusive<DataTypeDynamic>());
        }

        return make_intrusive<DataTypeArray>(common_element_type);
    }

    if (value.isTuple())
    {
        DataTypes element_types;
        Names element_names;
        element_types.reserve(value.tuple_elements.size());
        element_names.reserve(value.tuple_elements.size());

        for (const auto & [name, element] : value.tuple_elements)
        {
            auto element_type = inferVariantMaterializationType(element, format_settings, depth + 1);
            if (!element_type)
                element_type = make_intrusive<DataTypeDynamic>();

            element_types.emplace_back(std::move(element_type));
            element_names.emplace_back(name);
        }

        return make_intrusive<DataTypeTuple>(element_types, element_names);
    }

    return make_intrusive<DataTypeDynamic>();
}

String appendVariantJSONPath(std::string_view parent_path, std::string_view key, bool escape_dots_in_json_keys)
{
    String escaped_key = escape_dots_in_json_keys ? escapeDotInJSONKey(String(key)) : String(key);
    if (parent_path.empty())
        return escaped_key;

    String result;
    result.reserve(parent_path.size() + 1 + escaped_key.size());
    result.append(parent_path.data(), parent_path.size());
    result.push_back('.');
    result += escaped_key;
    return result;
}

String unescapeVariantJSONPathComponent(std::string_view component, bool escape_dots_in_json_keys)
{
    if (escape_dots_in_json_keys)
        return unescapeDotInJSONKey(String(component));
    return String(component);
}

String appendVariantMetadataPath(std::string_view parent_path, std::string_view key)
{
    if (parent_path.empty())
        return String(key);

    String result;
    result.reserve(parent_path.size() + 1 + key.size());
    result.append(parent_path.data(), parent_path.size());
    result.push_back('\x1f');
    result.append(key.data(), key.size());
    return result;
}

bool tryBuildNestedObjectField(
    Field flat_object_field,
    Field & nested_object_field,
    const FormatSettings & format_settings,
    size_t depth)
{
    return tryBuildNestedObjectFieldImpl(std::move(flat_object_field), nested_object_field, &format_settings, depth);
}

std::optional<VariantWrapperLayout> tryGetVariantWrapperLayout(const DataTypePtr & type)
{
    const IDataType * nested_type = type.get();
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(nested_type))
        nested_type = nullable->getNestedType().get();

    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(nested_type);
    if (!tuple_type || !tuple_type->hasExplicitNames())
        return std::nullopt;

    const size_t num_elements = tuple_type->getElements().size();
    if (num_elements == 0 || num_elements > 2)
        return std::nullopt;

    auto value_pos = tuple_type->tryGetPositionByName("value");
    if (!value_pos.has_value() || !isNullableStringType(tuple_type->getElement(*value_pos).get()))
        return std::nullopt;

    bool value_can_be_null = typeid_cast<const DataTypeNullable *>(tuple_type->getElement(*value_pos).get()) != nullptr;

    std::optional<size_t> typed_value_pos;
    DataTypePtr typed_value_type;
    if (num_elements == 2)
    {
        typed_value_pos = tuple_type->tryGetPositionByName("typed_value");
        if (!typed_value_pos.has_value())
            return std::nullopt;
        typed_value_type = tuple_type->getElement(*typed_value_pos);
    }
    else if (*value_pos != 0)
    {
        return std::nullopt;
    }

    return VariantWrapperLayout
    {
        .value_pos = *value_pos,
        .value_can_be_null = value_can_be_null,
        .typed_value_pos = typed_value_pos,
        .typed_value_type = std::move(typed_value_type),
    };
}

bool isObjectLikeVariantOutputType(const IDataType * type)
{
    if (!type)
        return false;

    if (typeid_cast<const DataTypeObject *>(type))
        return true;

    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type))
        return isObjectLikeVariantOutputType(nullable->getNestedType().get());

    return false;
}

bool isDynamicLikeVariantOutputType(const IDataType * type)
{
    if (!type)
        return false;

    if (typeid_cast<const DataTypeDynamic *>(type))
        return true;

    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type))
        return isDynamicLikeVariantOutputType(nullable->getNestedType().get());

    return false;
}

bool isComplexVariantExactOutputType(const DataTypePtr & type)
{
    const IDataType * normalized = type.get();
    while (normalized)
    {
        if (const auto * nullable = typeid_cast<const DataTypeNullable *>(normalized))
        {
            normalized = nullable->getNestedType().get();
            continue;
        }

        if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(normalized))
        {
            normalized = low_cardinality->getDictionaryType().get();
            continue;
        }

        break;
    }

    if (!normalized)
        return false;

    return typeid_cast<const DataTypeArray *>(normalized)
        || typeid_cast<const DataTypeTuple *>(normalized)
        || typeid_cast<const DataTypeMap *>(normalized)
        || typeid_cast<const DataTypeObject *>(normalized)
        || typeid_cast<const DataTypeDynamic *>(normalized)
        || typeid_cast<const DataTypeVariant *>(normalized);
}

}
