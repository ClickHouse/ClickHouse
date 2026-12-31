#include <algorithm>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <unordered_map>
#include <vector>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Stringifier.h>
#include <Poco/String.h>
#include <fmt/ranges.h>

#include <IO/ReadBufferFromString.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <Columns/ColumnConst.h>
#include <Columns/IColumn.h>
#include <Functions/IFunction.h>
#include <base/types.h>
#include <Common/SharedLockGuard.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <base/scope_guard.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>

#include <IO/ReadHelpers.h>
#include <IO/parseDateTimeBestEffort.h>
#include <Common/DateLUT.h>
#include <Common/Hex.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/ComplexTypeSchemaProcessorFunctions.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int EMPTY_LIST_OF_COLUMNS_PASSED;
extern const int ICEBERG_SPECIFICATION_VIOLATION;
}


namespace
{

void traverseComplexType(
    Poco::JSON::Object::Ptr type, ColumnNameToFieldId & result, const String & current_path, ColumnMapper::StructPaths * struct_paths)
{
    auto type_str = type->getValue<String>(Iceberg::f_type);
    if (type_str == "map")
    {
        auto key_id = type->getValue<Int64>(Iceberg::f_key_id);
        auto value_id = type->getValue<Int64>(Iceberg::f_value_id);
        auto key_name = Nested::concatenateName(current_path, "key");
        auto value_name = Nested::concatenateName(current_path, "value");
        if (type->isObject(Iceberg::f_key))
            traverseComplexType(type->getObject(Iceberg::f_key), result, key_name, struct_paths);
        result[key_name] = key_id;

        if (type->isObject(Iceberg::f_value))
            traverseComplexType(type->getObject(Iceberg::f_value), result, value_name, struct_paths);
        result[value_name] = value_id;
        return;
    }
    if (type_str == "list")
    {
        auto element_id = type->getValue<Int64>(Iceberg::f_element_id);
        auto element_name = Nested::concatenateName(current_path, "element");
        if (type->isObject(Iceberg::f_element))
            traverseComplexType(type->getObject(Iceberg::f_element), result, element_name, struct_paths);
        result[element_name] = element_id;
        return;
    }
    if (type_str == "struct")
    {
        auto fields = type->getArray(Iceberg::f_fields);
        for (UInt32 i = 0; i < fields->size(); ++i)
        {
            auto field = fields->getObject(i);
            auto field_id = field->getValue<Int32>(Iceberg::f_id);
            auto child_path = Nested::concatenateName(current_path, field->getValue<String>(Iceberg::f_name));
            if (field->isObject(Iceberg::f_type))
                traverseComplexType(field->getObject(Iceberg::f_type), result, child_path, struct_paths);
            result[child_path] = field_id;
            if (struct_paths)
                (*struct_paths)[child_path] = current_path;
        }
        return;
    }
}

/// Collects the paths whose Iceberg logical type is exactly `string` (both `string` and `binary`
/// read as DataTypeString). `type` is a JSON string (primitive leaf) or object (complex type).
void collectStringPaths(const Poco::Dynamic::Var & type, ColumnMapper::Paths & result, const String & current_path)
{
    if (type.isString())
    {
        if (type.extract<String>() == Iceberg::f_string)
            result.insert(current_path);
        return;
    }

    const auto & type_object = type.extract<Poco::JSON::Object::Ptr>();
    auto type_str = type_object->getValue<String>(Iceberg::f_type);
    if (type_str == "map")
    {
        if (type_object->has(Iceberg::f_key))
            collectStringPaths(type_object->get(Iceberg::f_key), result, Nested::concatenateName(current_path, "key"));
        if (type_object->has(Iceberg::f_value))
            collectStringPaths(type_object->get(Iceberg::f_value), result, Nested::concatenateName(current_path, "value"));
    }
    else if (type_str == "list")
    {
        if (type_object->has(Iceberg::f_element))
            collectStringPaths(type_object->get(Iceberg::f_element), result, Nested::concatenateName(current_path, "element"));
    }
    else if (type_str == "struct")
    {
        auto fields = type_object->getArray(Iceberg::f_fields);
        for (UInt32 i = 0; i < fields->size(); ++i)
        {
            auto field = fields->getObject(i);
            auto child_path = Nested::concatenateName(current_path, field->getValue<String>(Iceberg::f_name));
            if (field->has(Iceberg::f_type))
                collectStringPaths(field->get(Iceberg::f_type), result, child_path);
        }
    }
}

/// Inserts current_path if optional, then recurses. `required` is current_path's own bit; children
/// read theirs with getValue<bool> (throws on a missing mandatory flag, like the schema parser).
/// A map key is always required per the Iceberg spec.
void collectOptionalPaths(const Poco::Dynamic::Var & type, ColumnMapper::Paths & result, const String & current_path, bool required)
{
    if (!required)
        result.insert(current_path);

    if (type.isString())
        return;

    // Mandatory members (key/value/element/type and the required flags) are read unconditionally so
    // a malformed schema throws here, exactly as the schema parser does, rather than silently
    // leaving a truly-optional path out of the set (which the writer would then emit as required).
    const auto & type_object = type.extract<Poco::JSON::Object::Ptr>();
    auto type_str = type_object->getValue<String>(Iceberg::f_type);
    if (type_str == "map")
    {
        collectOptionalPaths(type_object->get(Iceberg::f_key), result, Nested::concatenateName(current_path, "key"), true);
        collectOptionalPaths(
            type_object->get(Iceberg::f_value), result, Nested::concatenateName(current_path, "value"),
            type_object->getValue<bool>(Iceberg::f_value_required));
    }
    else if (type_str == "list")
    {
        collectOptionalPaths(
            type_object->get(Iceberg::f_element), result, Nested::concatenateName(current_path, "element"),
            type_object->getValue<bool>(Iceberg::f_element_required));
    }
    else if (type_str == "struct")
    {
        auto fields = type_object->getArray(Iceberg::f_fields);
        for (UInt32 i = 0; i < fields->size(); ++i)
        {
            auto field = fields->getObject(i);
            auto child_path = Nested::concatenateName(current_path, field->getValue<String>(Iceberg::f_name));
            collectOptionalPaths(field->get(Iceberg::f_type), result, child_path, field->getValue<bool>(Iceberg::f_required));
        }
    }
}

using namespace Iceberg;

template <typename T>
bool equals(const T & first, const T & second)
{
    return first.stringify() == second.stringify();
}


bool schemasAreIdentical(const Poco::JSON::Object & first, const Poco::JSON::Object & second, const std::unordered_map<String, String> & type_mapping);
bool membersAreStructurallyIdentical(
    const Poco::JSON::Object & first, const Poco::JSON::Object & second, std::span<const char * const> members,
    const std::unordered_map<String, String> & type_mapping);

/// Canonicalize spacing in an Iceberg primitive type string by removing ASCII whitespace that is
/// only optional formatting around the delimiters '(', ')', '[', ']', ',' (and at the string edges).
/// Whitespace embedded inside a token (e.g. between the digits of "decimal(2 0,0)") is preserved so
/// that malformed spellings remain malformed and are still rejected by the parser.
String canonicalizeTypeSpacing(const String & s)
{
    auto is_delimiter = [](char c) { return c == '(' || c == ')' || c == '[' || c == ']' || c == ','; };
    String result;
    result.reserve(s.size());
    for (size_t i = 0; i < s.size(); ++i)
    {
        if (!isWhitespaceASCII(s[i]))
        {
            result.push_back(s[i]);
            continue;
        }
        const char prev = result.empty() ? '\0' : result.back();
        size_t j = i + 1;
        while (j < s.size() && isWhitespaceASCII(s[j]))
            ++j;
        const char next = j < s.size() ? s[j] : '\0';
        /// Drop whitespace only when it is next to a delimiter or at the start/end of the string;
        /// keep it when it sits between two token characters.
        const bool drop = prev == '\0' || next == '\0' || is_delimiter(prev) || is_delimiter(next);
        if (!drop)
            result.push_back(s[i]);
    }
    return result;
}

/// Resolve the names catalogs report instead of the spec ones in a type string with canonical spacing: AWS Glue
/// reports `binary` as the Redshift `varbyte` / `varbyte(N)` (a maximum length, no ClickHouse
/// counterpart), and Hive 3 reports `timestamptz` as `timestamp with local time zone`.
/// Also resolve `bigint` to `long`, write the geography algorithm in lower case and drop it when it is the default `spherical`,
/// resolve the geo types that spell out the default CRS to the short name, and write the length of `fixed[N]`
/// as a plain integer (`fixed[04]` is `fixed[4]`).
String canonicalizeSpacedTypeName(String result)
{
    if (result == f_varbyte || (result.starts_with("varbyte(") && result.ends_with(')')))
        return f_binary;
    if (result == f_timestamp_with_local_time_zone)
        return f_timestamptz;
    if (result == f_bigint)
        return f_long;
    if (result.starts_with("fixed[") && result.ends_with(']'))
    {
        /// Malformed lengths stay as written and are rejected by `getSimpleType`.
        ReadBufferFromString buf(std::string_view(result.begin() + 6, result.end() - 1));
        size_t n = 0;
        if (tryReadIntText(n, buf) && buf.eof())
            return fmt::format("fixed[{}]", n);
    }
    if (size_t comma = result.find(','); result.starts_with("geography(") && result.ends_with(')') && comma != String::npos)
    {
        const String algorithm = Poco::toLower(result.substr(comma + 1, result.size() - comma - 2));
        result = result.substr(0, comma) + (algorithm == "spherical" ? ")" : "," + algorithm + ")");
    }
    if (result == "geometry(OGC:CRS84)" || result == "geography(OGC:CRS84)")
        return result.substr(0, result.find('('));
    return result;
}

String canonicalizeTypeName(const String & s)
{
    return canonicalizeSpacedTypeName(canonicalizeTypeSpacing(s));
}

/// Iceberg v3 also allows promoting a date to a timestamp. Such a change is not rejected; the column keeps its old type and is read without a cast.
bool isDateToTimestampPromotion(const String & old_type, const String & new_type)
{
    const String new_type_name = canonicalizeTypeName(new_type);
    return canonicalizeTypeName(old_type) == f_date && (new_type_name == f_timestamp || new_type_name == f_timestamp_ns);
}

/// Calls `callback(id, type)` for `field_id` and for the ids of the fields, list elements and map keys/values nested in it.
/// `type` is a JSON string (primitive leaf) or object (complex type) describing `field_id`.
template <typename Callback>
void forEachFieldId(const Poco::Dynamic::Var & type, Int64 field_id, Callback && callback)
{
    checkStackSize();
    callback(field_id, type);
    if (type.isString())
        return;

    const auto & type_object = type.extract<Poco::JSON::Object::Ptr>();
    auto type_str = type_object->getValue<String>(f_type);
    if (type_str == "map")
    {
        if (type_object->has(f_key))
            forEachFieldId(type_object->get(f_key), type_object->getValue<Int64>(f_key_id), callback);
        if (type_object->has(f_value))
            forEachFieldId(type_object->get(f_value), type_object->getValue<Int64>(f_value_id), callback);
    }
    else if (type_str == "list")
    {
        if (type_object->has(f_element))
            forEachFieldId(type_object->get(f_element), type_object->getValue<Int64>(f_element_id), callback);
    }
    else if (type_str == "struct")
    {
        auto fields = type_object->getArray(f_fields);
        for (UInt32 i = 0; i < fields->size(); ++i)
        {
            auto field = fields->getObject(i);
            if (field->has(f_type))
                forEachFieldId(field->get(f_type), field->getValue<Int64>(f_id), callback);
        }
    }
}

/// Compare two Iceberg type descriptors for the same field. A type is either a primitive
/// string ("long", "decimal(20, 0)", ...) or a nested object ("struct" with a fields array,
/// or "list" / "map" wrappers whose element/key/value members are themselves types).
/// Primitive type strings are whitespace-insensitive per the Iceberg spec, so recurse into
/// list/map members instead of comparing the wrapper object textually.
bool typesAreStructurallyIdentical(
    const Poco::Dynamic::Var & first_in, const Poco::Dynamic::Var & second_in, const std::unordered_map<String, String> & type_mapping)
{
    Poco::Dynamic::Var first = first_in;
    Poco::Dynamic::Var second = second_in;

    /// Apply configured type aliases (e.g. geography -> binary) to string types.
    /// Canonicalize spacing before the alias prefix match so leading/trailing whitespace does not
    /// defeat it: " geography(C,A)" must map to the same alias as "geography(C, A)". Otherwise the
    /// same schema-id serialized with one spelling that skips aliasing and another that maps to
    /// "binary" would compare unequal and be wrongly rejected.
    if (first.isString())
    {
        const String canon = canonicalizeTypeName(first.toString());
        first = canon;
        for (const auto & [prefix, mapped] : type_mapping)
            if (canon.starts_with(prefix))
            {
                first = mapped;
                break;
            }
    }
    if (second.isString())
    {
        const String canon = canonicalizeTypeName(second.toString());
        second = canon;
        for (const auto & [prefix, mapped] : type_mapping)
            if (canon.starts_with(prefix))
            {
                second = mapped;
                break;
            }
    }

    /// Primitive type strings: e.g. both "decimal(20,0)" and "decimal(20, 0)" denote the same
    /// type. Different writers emit different spacing, so ignore ASCII whitespace.
    if (first.isString() && second.isString())
        return canonicalizeTypeSpacing(first.toString()) == canonicalizeTypeSpacing(second.toString());

    const bool both_objects
        = first.type() == typeid(Poco::JSON::Object::Ptr) && second.type() == typeid(Poco::JSON::Object::Ptr);
    if (both_objects)
    {
        const auto & first_obj = first.extract<Poco::JSON::Object::Ptr>();
        const auto & second_obj = second.extract<Poco::JSON::Object::Ptr>();

        /// struct: compare nested field list recursively.
        if (first_obj->isArray(f_fields) || second_obj->isArray(f_fields))
            return schemasAreIdentical(*first_obj, *second_obj, type_mapping);

        /// list / map: only the members the Iceberg spec defines for the kind; writers that rewrite a schema drop any other member.
        static constexpr const char * list_members[] = {f_type, f_element_id, f_element_required, f_element};
        static constexpr const char * map_members[] = {f_type, f_key_id, f_key, f_value_id, f_value_required, f_value};
        const bool is_map = first_obj->optValue<String>(f_type, "") == f_map;
        return membersAreStructurallyIdentical(
            *first_obj, *second_obj, is_map ? std::span<const char * const>(map_members) : std::span<const char * const>(list_members),
            type_mapping);
    }

    /// Mismatched shapes (string vs object) or scalar values: compare textually.
    Poco::JSON::Object wrapper_first;
    wrapper_first.set(f_type, first);
    Poco::JSON::Object wrapper_second;
    wrapper_second.set(f_type, second);
    return equals(wrapper_first, wrapper_second);
}

bool membersAreStructurallyIdentical(
    const Poco::JSON::Object & first, const Poco::JSON::Object & second, std::span<const char * const> members,
    const std::unordered_map<String, String> & type_mapping)
{
    for (const char * key : members)
    {
        const bool first_has = first.has(key);
        const bool second_has = second.has(key);
        if (first_has != second_has)
            return false;
        if (!first_has)
            continue;

        if (key == f_type || key == f_element || key == f_key || key == f_value)
        {
            if (!typesAreStructurallyIdentical(first.get(key), second.get(key), type_mapping))
                return false;
            continue;
        }

        Poco::JSON::Object wrapper_first;
        wrapper_first.set(key, first.get(key));
        Poco::JSON::Object wrapper_second;
        wrapper_second.set(key, second.get(key));
        if (!equals(wrapper_first, wrapper_second))
            return false;
    }
    return true;
}

bool schemasAreIdentical(const Poco::JSON::Object & first, const Poco::JSON::Object & second, const std::unordered_map<String, String> & type_mapping)
{
    if (!first.isArray(f_fields) || !second.isArray(f_fields))
        return false;
    const auto first_fields = first.getArray(f_fields);
    const auto second_fields = second.getArray(f_fields);
    if (first_fields->size() != second_fields->size())
        return false;
    static constexpr const char * field_members[] = {f_id, f_name, f_required, f_type};
    for (UInt32 i = 0; i != first_fields->size(); ++i)
    {
        const auto first_field = first_fields->getObject(i);
        const auto second_field = second_fields->getObject(i);
        if (!first_field || !second_field || !membersAreStructurallyIdentical(*first_field, *second_field, field_members, type_mapping))
            return false;
    }
    return true;
}

std::pair<size_t, size_t> parseDecimal(const String & type_name)
{
    DB::ReadBufferFromString buf(std::string_view(type_name.begin() + 8, type_name.end() - 1));
    size_t precision = 0;
    size_t scale = 0;
    readIntText(precision, buf);
    skipWhitespaceIfAny(buf);
    assertChar(',', buf);
    skipWhitespaceIfAny(buf);
    /// readIntText (not tryReadIntText) so a missing scale ("decimal(20,)") is rejected instead of
    /// silently read as 0. assertEOF then rejects trailing garbage (e.g. "decimal(20,0 0)", whose
    /// inner whitespace survives canonicalization), mirroring the fixed[N] handling.
    readIntText(scale, buf);
    assertEOF(buf);
    return {precision, scale};
}

std::optional<String> tryGetStringValue(const Poco::JSON::Object::Ptr & object, const String & key)
{
    if (!object || !object->has(key) || !object->get(key).isString())
        return std::nullopt;
    return object->get(key).extract<String>();
}

Poco::JSON::Array::Ptr deepCopyArray(const Poco::JSON::Array::Ptr & array)
{
    Poco::JSON::Parser parser;
    return parser.parse(array->stringify()).extract<Poco::JSON::Array::Ptr>();
}

/// The reader identifies a partition field by its field id, source id, transform and name.
bool partitionSpecsAreEqual(const Poco::JSON::Array::Ptr & first, const Poco::JSON::Array::Ptr & second)
{
    if (first->size() != second->size())
        return false;
    const auto first_field_ids = getPartitionSpecFieldIds(first);
    const auto second_field_ids = getPartitionSpecFieldIds(second);
    for (UInt32 i = 0; i != first->size(); ++i)
    {
        const auto first_field = first->getObject(i);
        const auto second_field = second->getObject(i);
        if (first_field_ids[i] != second_field_ids[i]
            || tryGetInt32Value(first_field, f_source_id) != tryGetInt32Value(second_field, f_source_id)
            || tryGetStringValue(first_field, f_partition_transform) != tryGetStringValue(second_field, f_partition_transform)
            || tryGetStringValue(first_field, f_partition_name) != tryGetStringValue(second_field, f_partition_name))
            return false;
    }
    return true;
}

String defaultValueToString(const Poco::Dynamic::Var & value)
{
    return value.isEmpty() ? "null" : value.toString();
}

[[noreturn]] void throwInvalidDefault(const Poco::Dynamic::Var & value, const Poco::Dynamic::Var & iceberg_type, const String & field_name)
{
    throw Exception(
        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
        "Invalid initial-default {} for field {} of type {}",
        defaultValueToString(value),
        field_name,
        defaultValueToString(iceberg_type));
}

/// `HH:MM:SS[.ffffff]` -> microseconds since midnight.
std::optional<Int64> parseIcebergTime(std::string_view s)
{
    if (s.size() < 8 || s[2] != ':' || s[5] != ':')
        return {};
    auto two_digits = [&](size_t pos) -> Int64
    {
        if (!isNumericASCII(s[pos]) || !isNumericASCII(s[pos + 1]))
            return -1;
        return (s[pos] - '0') * 10 + (s[pos + 1] - '0');
    };
    Int64 hours = two_digits(0);
    Int64 minutes = two_digits(3);
    Int64 seconds = two_digits(6);
    if (hours < 0 || hours > 23 || minutes < 0 || minutes > 59 || seconds < 0 || seconds > 59)
        return {};
    Int64 micros = ((hours * 60 + minutes) * 60 + seconds) * 1000000;
    if (s.size() == 8)
        return micros;
    if (s[8] != '.' || s.size() == 9 || s.size() > 15)
        return {};
    Int64 fraction = 0;
    for (size_t i = 9; i < 15; ++i)
    {
        if (i < s.size() && !isNumericASCII(s[i]))
            return {};
        fraction = fraction * 10 + (i < s.size() ? s[i] - '0' : 0);
    }
    return micros + fraction;
}

/// `YYYY-MM-DDTHH:MM:SS[.f]` with 1 to 9 fraction digits: an Iceberg timestamp without its zone offset.
bool isIcebergTimestampText(std::string_view s)
{
    if (s.size() < 19)
        return false;
    for (size_t i = 0; i < 19; ++i)
    {
        const char separator = (i == 4 || i == 7) ? '-' : (i == 10 ? 'T' : ((i == 13 || i == 16) ? ':' : '\0'));
        if (separator ? s[i] != separator : !isNumericASCII(s[i]))
            return false;
    }
    if (s.size() == 19)
        return true;
    if (s[19] != '.' || s.size() == 20 || s.size() > 29)
        return false;
    return std::all_of(s.begin() + 20, s.end(), isNumericASCII);
}

/// Parses a value in the JSON single-value serialization of the Iceberg spec (Appendix D) of the Iceberg type
/// `iceberg_type` into a Field of the ClickHouse type `type`. `required` is the Iceberg nullability of the position.
Field parseIcebergDefaultValue(
    const Poco::Dynamic::Var & value,
    const Poco::Dynamic::Var & iceberg_type,
    const DataTypePtr & type,
    bool required,
    const String & field_name)
{
    checkStackSize();

    if (value.isEmpty())
    {
        if (required)
            throwInvalidDefault(value, iceberg_type, field_name);
        if (type->isNullable())
            return Field();
        /// The fields of a NULL struct read as fields added to it later do: their own `initial-default`, else the type default.
        if (!iceberg_type.isString() && iceberg_type.extract<Poco::JSON::Object::Ptr>()->getValue<String>(f_type) == f_struct)
        {
            const auto & element_types = assert_cast<const DataTypeTuple &>(*type).getElements();
            auto fields = iceberg_type.extract<Poco::JSON::Object::Ptr>()->getArray(f_fields);
            Tuple result;
            result.reserve(fields->size());
            for (UInt32 i = 0; i < fields->size(); ++i)
                result.push_back(getIcebergInitialDefault(fields->getObject(i), element_types[i]).value_or(element_types[i]->getDefault()));
            return result;
        }
        return type->getDefault();
    }

    const DataTypePtr nested_type = removeNullable(type);

    if (iceberg_type.isString())
    {
        const String type_name = canonicalizeTypeName(iceberg_type.extract<String>());
        const bool is_number = value.isNumeric() && !value.isBoolean() && !value.isString();
        if (type_name == f_boolean)
        {
            if (!value.isBoolean())
                throwInvalidDefault(value, iceberg_type, field_name);
            return Field(value.convert<bool>());
        }
        if (type_name == f_int || type_name == f_long)
        {
            if (!is_number || !value.isInteger() || !value.isSigned())
                throwInvalidDefault(value, iceberg_type, field_name);
            Int64 number = value.convert<Int64>();
            if (type_name == f_int && (number < std::numeric_limits<Int32>::min() || number > std::numeric_limits<Int32>::max()))
                throwInvalidDefault(value, iceberg_type, field_name);
            return Field(number);
        }
        if (type_name == f_float)
        {
            if (!is_number)
                throwInvalidDefault(value, iceberg_type, field_name);
            return Field(static_cast<Float64>(static_cast<Float32>(value.convert<Float64>())));
        }
        if (type_name == f_double)
        {
            if (!is_number)
                throwInvalidDefault(value, iceberg_type, field_name);
            return Field(value.convert<Float64>());
        }

        if (!value.isString())
            throwInvalidDefault(value, iceberg_type, field_name);
        const String & text = value.extract<String>();

        if (type_name == f_string)
            return Field(text);
        if (type_name == f_time)
        {
            auto micros = parseIcebergTime(text);
            if (!micros)
                throwInvalidDefault(value, iceberg_type, field_name);
            return Field(*micros);
        }
        if (type_name == f_timestamp || type_name == f_timestamptz || type_name == f_timestamp_ns || type_name == f_timestamptz_ns)
        {
            /// Parsed in UTC: the stored value of an Iceberg `timestamp` is the microseconds of its wall clock in UTC.
            std::string_view local_text = text;
            if (type_name == f_timestamptz || type_name == f_timestamptz_ns)
            {
                if (!local_text.ends_with("+00:00"))
                    throwInvalidDefault(value, iceberg_type, field_name);
                local_text.remove_suffix(6);
            }
            if (!isIcebergTimestampText(local_text))
                throwInvalidDefault(value, iceberg_type, field_name);
            const UInt32 scale = assert_cast<const DataTypeDateTime64 &>(*nested_type).getScale();
            DateTime64 result;
            ReadBufferFromString buf(local_text);
            if (!tryParseDateTime64BestEffort(result, scale, buf, DateLUT::instance("UTC"), DateLUT::instance("UTC")) || !buf.eof())
                throwInvalidDefault(value, iceberg_type, field_name);
            return DecimalField<DateTime64>(result, scale);
        }
        if (type_name == f_binary || (type_name.starts_with("fixed[") && type_name.ends_with(']')))
        {
            if (text.size() % 2 != 0 || !std::all_of(text.begin(), text.end(), isHexDigit))
                throwInvalidDefault(value, iceberg_type, field_name);
            String bytes(text.size() / 2, '\0');
            for (size_t i = 0; i < bytes.size(); ++i)
                bytes[i] = static_cast<char>(unhex2(text.data() + 2 * i));
            if (const auto * fixed_type = typeid_cast<const DataTypeFixedString *>(nested_type.get());
                fixed_type && bytes.size() != fixed_type->getN())
                throwInvalidDefault(value, iceberg_type, field_name);
            return Field(std::move(bytes));
        }
        if (type_name == f_date || type_name == f_uuid || (type_name.starts_with("decimal(") && type_name.ends_with(')')))
        {
            auto column = nested_type->createColumn();
            ReadBufferFromString buf(text);
            if (!nested_type->getDefaultSerialization()->tryDeserializeWholeText(*column, buf, getDefaultFormatSettings()) || !buf.eof()
                || column->size() != 1)
                throwInvalidDefault(value, iceberg_type, field_name);
            return (*column)[0];
        }
        /// `variant`, `geometry`, `geography` and unknown types must default to null.
        throwInvalidDefault(value, iceberg_type, field_name);
    }

    const auto & type_object = iceberg_type.extract<Poco::JSON::Object::Ptr>();
    const String type_name = type_object->getValue<String>(f_type);
    if (type_name == f_struct)
    {
        if (value.type() != typeid(Poco::JSON::Object::Ptr))
            throwInvalidDefault(value, iceberg_type, field_name);
        const auto & value_object = value.extract<Poco::JSON::Object::Ptr>();
        const auto & element_types = assert_cast<const DataTypeTuple &>(*nested_type).getElements();
        auto fields = type_object->getArray(f_fields);
        Tuple result;
        result.reserve(fields->size());
        /// An `initial-default` never changes, so it can still hold the values of fields dropped from the struct since.
        for (UInt32 i = 0; i < fields->size(); ++i)
        {
            auto child = fields->getObject(i);
            const String key = std::to_string(child->getValue<Int64>(f_id));
            const bool child_required = child->getValue<bool>(f_required);
            const String child_name = child->getValue<String>(f_name);
            if (value_object->has(key))
                result.push_back(
                    parseIcebergDefaultValue(value_object->get(key), child->get(f_type), element_types[i], child_required, child_name));
            else if (auto child_default = getIcebergInitialDefault(child, element_types[i]))
                result.push_back(std::move(*child_default));
            else if (child_required)
                throwInvalidDefault({}, child->get(f_type), child_name);
            else
                result.push_back(element_types[i]->getDefault());
        }
        return result;
    }
    if (type_name == f_list)
    {
        if (value.type() != typeid(Poco::JSON::Array::Ptr))
            throwInvalidDefault(value, iceberg_type, field_name);
        const auto & value_array = value.extract<Poco::JSON::Array::Ptr>();
        const auto & element_type = assert_cast<const DataTypeArray &>(*nested_type).getNestedType();
        const bool element_required = type_object->getValue<bool>(f_element_required);
        Array result;
        result.reserve(value_array->size());
        for (UInt32 i = 0; i < value_array->size(); ++i)
            result.push_back(
                parseIcebergDefaultValue(value_array->get(i), type_object->get(f_element), element_type, element_required, field_name));
        return result;
    }
    if (type_name == f_map)
    {
        if (value.type() != typeid(Poco::JSON::Object::Ptr))
            throwInvalidDefault(value, iceberg_type, field_name);
        const auto & value_object = value.extract<Poco::JSON::Object::Ptr>();
        if (value_object->size() != 2 || !value_object->isArray("keys") || !value_object->isArray("values")
            || value_object->getArray("keys")->size() != value_object->getArray("values")->size())
            throwInvalidDefault(value, iceberg_type, field_name);
        const auto & map_type = assert_cast<const DataTypeMap &>(*nested_type);
        const bool value_required = type_object->getValue<bool>(f_value_required);
        auto keys = value_object->getArray("keys");
        auto values = value_object->getArray("values");
        Map result;
        result.reserve(keys->size());
        for (UInt32 i = 0; i < keys->size(); ++i)
            result.push_back(Tuple{
                parseIcebergDefaultValue(keys->get(i), type_object->get(f_key), map_type.getKeyType(), true, field_name),
                parseIcebergDefaultValue(values->get(i), type_object->get(f_value), map_type.getValueType(), value_required, field_name)});
        return result;
    }
    throwInvalidDefault(value, iceberg_type, field_name);
}

bool hasInitialDefault(const Poco::JSON::Object::Ptr & field)
{
    return field->has(f_initial_default) && !field->get(f_initial_default).isEmpty();
}

/// Whether `type` (a JSON string or object) has a field with an `initial-default` at any depth.
bool typeHasInitialDefault(const Poco::Dynamic::Var & type)
{
    if (type.isString())
        return false;
    const auto & type_object = type.extract<Poco::JSON::Object::Ptr>();
    const auto type_name = type_object->getValue<String>(f_type);
    if (type_name == f_struct)
    {
        auto fields = type_object->getArray(f_fields);
        for (UInt32 i = 0; i < fields->size(); ++i)
        {
            auto field = fields->getObject(i);
            if (hasInitialDefault(field) || typeHasInitialDefault(field->get(f_type)))
                return true;
        }
        return false;
    }
    if (type_name == f_list)
        return typeHasInitialDefault(type_object->get(f_element));
    if (type_name == f_map)
        return typeHasInitialDefault(type_object->get(f_key)) || typeHasInitialDefault(type_object->get(f_value));
    return false;
}

/// Adds the effective `initial-default` of every field nested in `type` (of the ClickHouse type `data_type`) at
/// `path`, with the paths of `traverseSchema`.
void collectInitialDefaults(
    const Poco::Dynamic::Var & type,
    const DataTypePtr & data_type,
    const String & path,
    ColumnMapper::IcebergInitialDefaults & result)
{
    if (type.isString())
        return;
    const auto & type_object = type.extract<Poco::JSON::Object::Ptr>();
    const auto type_name = type_object->getValue<String>(f_type);
    if (type_name == f_struct)
    {
        const auto & element_types = assert_cast<const DataTypeTuple &>(*data_type).getElements();
        auto fields = type_object->getArray(f_fields);
        for (UInt32 i = 0; i < fields->size(); ++i)
        {
            auto field = fields->getObject(i);
            auto child_path = Nested::concatenateName(path, field->getValue<String>(f_name));
            if (auto value = getIcebergInitialDefault(field, element_types[i]))
                result[child_path].push_back(ColumnMapper::IcebergInitialDefault{
                    std::move(*value), element_types[i], field->getValue<Int64>(f_id), /*is_column=*/ false});
            collectInitialDefaults(field->get(f_type), element_types[i], child_path, result);
        }
    }
    else if (type_name == f_list)
    {
        collectInitialDefaults(
            type_object->get(f_element), assert_cast<const DataTypeArray &>(*data_type).getNestedType(),
            Nested::concatenateName(path, "element"), result);
    }
    else if (type_name == f_map)
    {
        const auto & map_type = assert_cast<const DataTypeMap &>(*data_type);
        collectInitialDefaults(type_object->get(f_key), map_type.getKeyType(), Nested::concatenateName(path, "key"), result);
        collectInitialDefaults(type_object->get(f_value), map_type.getValueType(), Nested::concatenateName(path, "value"), result);
    }
}

/// The geo types are `geometry`, `geometry(<crs>)`, `geography`, `geography(<crs>)` and `geography(<crs>,<algorithm>)`,
/// with a non-empty `<crs>`. `type_name` has canonical spacing but otherwise the metadata's spelling, so a violation
/// names the type as written: canonicalizeTypeName would turn `geography(,spherical)` into `geography()`.
std::optional<String> findGeoTypeViolation(const String & type_name)
{
    const bool is_geometry = type_name.starts_with(f_geometry);
    if (!is_geometry && !type_name.starts_with(f_geography))
        return {};

    std::string_view parameters(type_name);
    parameters.remove_prefix(std::string_view(is_geometry ? f_geometry : f_geography).size());
    if (parameters.empty())
        return {};
    if (!parameters.starts_with('(') || !parameters.ends_with(')'))
        return fmt::format("Unknown Iceberg type: {}", type_name);
    parameters = parameters.substr(1, parameters.size() - 2);

    std::string_view crs = parameters;
    std::optional<std::string_view> algorithm;
    if (size_t comma = parameters.find(','); !is_geometry && comma != std::string_view::npos)
    {
        crs = parameters.substr(0, comma);
        algorithm = parameters.substr(comma + 1);
    }
    if (crs.empty())
        return fmt::format("Empty CRS in Iceberg type '{}'", type_name);
    if (is_geometry && crs.contains(')'))
        return fmt::format("Invalid CRS '{}' in Iceberg type '{}'", crs, type_name);

    static constexpr std::string_view algorithms[] = {"spherical", "vincenty", "thomas", "andoyer", "karney"};
    if (algorithm && std::ranges::none_of(algorithms, [&](std::string_view known) { return equalsCaseInsensitive(*algorithm, known); }))
        return fmt::format(
            "Unknown edge interpolation algorithm '{}' in Iceberg type '{}', expected one of spherical, vincenty, thomas, andoyer, karney",
            *algorithm,
            type_name);
    return {};
}

/// A field, list element, map key or map value of a schema.
struct IndexedField
{
    /// `struct`, `list`, `map`, or the canonical name of a primitive type.
    String kind;
    bool required = false;
    std::optional<Int64> parent;
    String path;
};

using FieldIndex = std::unordered_map<Int64, IndexedField>;

bool hasMember(const Poco::JSON::Object & object, const char * key)
{
    return object.has(key) && !object.isNull(key);
}

std::optional<String> findStructViolation(
    const Poco::JSON::Object & holder, std::optional<Int64> parent, const String & path, FieldIndex & index);

/// `type` is the type of the field `id` at `path`, nested in the field `parent`.
std::optional<String> findTypeViolation(
    const Poco::Dynamic::Var & type, Int64 id, bool required, std::optional<Int64> parent, const String & path, FieldIndex & index)
{
    checkStackSize();
    if (type.type() != typeid(Poco::JSON::Object::Ptr))
    {
        const String written = type.isString() ? canonicalizeTypeSpacing(type.extract<String>()) : type.toString();
        if (auto violation = findGeoTypeViolation(written))
            return fmt::format("field '{}': {}", path, *violation);
        index[id] = {type.isString() ? canonicalizeSpacedTypeName(written) : written, required, parent, path};
        return {};
    }

    const auto & object = *type.extract<Poco::JSON::Object::Ptr>();
    if (!hasMember(object, f_type))
        return fmt::format("the type of '{}' has no '{}'", path, f_type);
    const String kind = object.getValue<String>(f_type);
    index[id] = {kind, required, parent, path};
    if (kind == f_struct)
        return findStructViolation(object, id, path, index);
    if (kind == f_list)
    {
        for (const char * member : {f_element_id, f_element_required, f_element})
            if (!hasMember(object, member))
                return fmt::format("list '{}' has no '{}'", path, member);
        return findTypeViolation(
            object.get(f_element), object.getValue<Int64>(f_element_id), object.getValue<bool>(f_element_required), id,
            Nested::concatenateName(path, "element"), index);
    }
    if (kind == f_map)
    {
        for (const char * member : {f_key_id, f_key, f_value_id, f_value_required, f_value})
            if (!hasMember(object, member))
                return fmt::format("map '{}' has no '{}'", path, member);
        if (auto violation = findTypeViolation(
                object.get(f_key), object.getValue<Int64>(f_key_id), true, id, Nested::concatenateName(path, "key"), index))
            return violation;
        return findTypeViolation(
            object.get(f_value), object.getValue<Int64>(f_value_id), object.getValue<bool>(f_value_required), id,
            Nested::concatenateName(path, "value"), index);
    }
    return {};
}

/// `holder` is a struct type, or the schema itself when `path` is empty.
std::optional<String> findStructViolation(
    const Poco::JSON::Object & holder, std::optional<Int64> parent, const String & path, FieldIndex & index)
{
    const String where = path.empty() ? "the schema" : fmt::format("struct '{}'", path);
    if (!holder.isArray(f_fields))
        return fmt::format("{} has no '{}'", where, f_fields);
    const auto fields = holder.getArray(f_fields);
    for (UInt32 i = 0; i != fields->size(); ++i)
    {
        const auto field = fields->getObject(i);
        if (!field)
            return fmt::format("field {} of {} is not an object", i, where);
        if (!hasMember(*field, f_name))
            return fmt::format("field {} of {} has no '{}'", i, where, f_name);
        const String field_path = Nested::concatenateName(path, field->getValue<String>(f_name));
        for (const char * member : {f_id, f_required, f_type})
            if (!hasMember(*field, member))
                return fmt::format("field '{}' has no '{}'", field_path, member);
        if (auto violation = findTypeViolation(
                field->get(f_type), field->getValue<Int64>(f_id), field->getValue<bool>(f_required), parent, field_path, index))
            return violation;
    }
    return {};
}

/// The rules of `identifier-field-ids`, checked in the order of the Java implementation.
std::optional<String> findIdentifierViolation(const Poco::JSON::Object & schema, const FieldIndex & index)
{
    if (!hasMember(schema, f_identifier_field_ids))
        return {};
    if (!schema.isArray(f_identifier_field_ids))
        return fmt::format("'{}' is not an array", f_identifier_field_ids);
    const auto ids = schema.getArray(f_identifier_field_ids);
    for (UInt32 i = 0; i != ids->size(); ++i)
    {
        const auto id = ids->getElement<Int64>(i);
        const auto it = index.find(id);
        if (it == index.end())
            return fmt::format("identifier field id {} does not exist", id);
        const IndexedField & field = it->second;
        const String description = fmt::format("identifier field '{}' (id {})", field.path, id);
        if (field.kind == f_struct || field.kind == f_list || field.kind == f_map || field.kind == f_variant)
            return fmt::format("{} is not a primitive field", description);
        if (!field.required)
            return fmt::format("{} is optional", description);
        if (field.kind == f_float || field.kind == f_double)
            return fmt::format("{} has the floating-point type '{}'", description, field.kind);

        /// Outermost first. The bound stops a cycle that duplicate field ids can create.
        std::vector<const IndexedField *> ancestors;
        for (auto parent = field.parent; parent && ancestors.size() <= index.size(); parent = ancestors.back()->parent)
            ancestors.push_back(&index.at(*parent));
        for (const auto * ancestor : ancestors | std::views::reverse)
        {
            if (ancestor->kind != f_struct)
                return fmt::format("{} is nested in the {} '{}'", description, ancestor->kind, ancestor->path);
            if (!ancestor->required)
                return fmt::format("{} is nested in the optional field '{}'", description, ancestor->path);
        }
    }
    return {};
}

void checkSchema(const Poco::JSON::Object & schema, bool is_table_schema)
{
    if (auto violation = IcebergSchemaProcessor::findSchemaViolation(schema, is_table_schema))
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg schema with schema-id {} is invalid: {}",
            hasMember(schema, f_schema_id) ? schema.get(f_schema_id).toString() : "(none)",
            *violation);
}

/// What a name mapping has an entry for: a field of a struct, the element of a list, the key or the value of a map.
struct NameMappingTarget
{
    Int32 id;
    String name;
    Poco::Dynamic::Var type;
};

/// nullopt for a type that is not a valid struct, list or map: this is called for a schema that may not be checked yet.
std::optional<std::vector<NameMappingTarget>> tryGetNameMappingTargets(const Poco::JSON::Object::Ptr & type)
{
    std::vector<NameMappingTarget> targets;
    const auto add_target = [&](const Poco::JSON::Object::Ptr & object, const char * id_key, const String & name, const char * type_key)
    {
        const auto id = tryGetInt32Value(object, id_key);
        if (!id || !object->has(type_key))
            return false;
        targets.emplace_back(*id, name, object->get(type_key));
        return true;
    };

    if (const auto fields = type->getArray(f_fields))
    {
        for (UInt32 i = 0; i < fields->size(); ++i)
        {
            const auto field = fields->getObject(i);
            if (!field || !field->has(f_name) || !add_target(field, f_id, field->get(f_name).toString(), f_type))
                return {};
        }
    }
    else if (type->has(f_element_id))
    {
        if (!add_target(type, f_element_id, f_element, f_element))
            return {};
    }
    else if (!add_target(type, f_key_id, f_key, f_key) || !add_target(type, f_value_id, f_value, f_value))
    {
        return {};
    }
    return targets;
}

/// Parses a list of fields of a name mapping (https://iceberg.apache.org/spec/#name-mapping-serialization) into `mapping`.
void parseNameMappingFields(const Poco::Dynamic::Var & fields_json, IcebergNameMapping & mapping)
{
    checkStackSize();
    if (fields_json.type() != typeid(Poco::JSON::Array::Ptr))
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Table property `{}` has a list of fields that is not an array: {}",
            f_name_mapping_default,
            fields_json.toString());

    for (const auto & field_json : *fields_json.extract<Poco::JSON::Array::Ptr>())
    {
        if (field_json.type() != typeid(Poco::JSON::Object::Ptr))
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Table property `{}` has a field that is not an object: {}",
                f_name_mapping_default,
                field_json.toString());
        const auto & object = field_json.extract<Poco::JSON::Object::Ptr>();

        IcebergNameMapping::Field field;
        if (object->has(f_field_id) && !object->isNull(f_field_id))
        {
            const auto field_id = object->get(f_field_id);
            if (!field_id.isInteger())
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Table property `{}` has a `{}` that is not an integer: {}",
                    f_name_mapping_default,
                    f_field_id,
                    field_id.toString());
            field.field_id = field_id.convert<Int64>();
        }

        if (object->has(f_fields))
        {
            auto nested = std::make_shared<IcebergNameMapping>();
            parseNameMappingFields(object->get(f_fields), *nested);
            field.nested = std::move(nested);
        }

        if (!object->has(f_names))
            continue;
        const auto names_json = object->get(f_names);
        if (names_json.type() != typeid(Poco::JSON::Array::Ptr))
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Table property `{}` has `{}` that are not an array: {}",
                f_name_mapping_default,
                f_names,
                names_json.toString());

        for (const auto & name : *names_json.extract<Poco::JSON::Array::Ptr>())
        {
            if (!name.isString())
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Table property `{}` has a name that is not a string: {}",
                    f_name_mapping_default,
                    name.toString());
            if (!mapping.fields.emplace(name.extract<String>(), field).second)
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Table property `{}` has the name `{}` more than once in one list of fields",
                    f_name_mapping_default,
                    name.extract<String>());
        }
    }
}

/// Adds the field ids of `fields` (the `fields` of a schema; top level and in structs) to which `fields` gives a
/// name that `scope` does not map to them. The fields of a struct that `scope` does not map to its field id are all added:
/// a data file without field ids is read through the entries of a struct only under an entry with the id of the struct.
/// What is not a valid field is skipped: this is called for a schema that may not be checked yet.
void collectUnboundFieldIds(
    const Poco::JSON::Array::Ptr & fields, const IcebergNameMapping * scope, UnorderedSetWithMemoryTracking<Int64> & unbound_field_ids)
{
    checkStackSize();
    for (UInt32 i = 0; fields && i < fields->size(); ++i)
    {
        const auto field = fields->getObject(i);
        const auto field_id = tryGetInt32Value(field, f_id);
        if (!field_id || !field->has(f_name))
            continue;
        const IcebergNameMapping::Field * mapped = nullptr;
        if (scope)
        {
            auto it = scope->fields.find(field->get(f_name).toString());
            if (it != scope->fields.end() && it->second.field_id == *field_id)
                mapped = &it->second;
        }
        if (!mapped)
            unbound_field_ids.insert(*field_id);
        if (field->isObject(f_type))
        {
            const auto type = field->getObject(f_type);
            if (type->has(f_type) && type->get(f_type).toString() == f_struct)
                collectUnboundFieldIds(type->getArray(f_fields), mapped ? mapped->nested.get() : nullptr, unbound_field_ids);
        }
    }
}

/// The field ids of the entries of a name mapping, each with the field id of the entry that it is in, nullopt at the top level.
using ParentsOfMappedFieldIds = UnorderedMapWithMemoryTracking<Int64, std::optional<Int64>>;

/// Fills `parents` with the entries of `scope`, which are in the entry with the field id `parent_id`. The entries in an entry
/// without a field id are skipped: they are not used, because a field of a data file that the mapping gives no field id is
/// not in the table, with all that is in it. Returns false if the mapping has a field id under two parents.
/// `walked` is the nested mappings that are already in `parents`.
bool collectParentsOfMappedFieldIds(
    const IcebergNameMapping & scope,
    std::optional<Int64> parent_id,
    ParentsOfMappedFieldIds & parents,
    UnorderedSetWithMemoryTracking<const IcebergNameMapping *> & walked)
{
    checkStackSize();
    /// `fields` has an entry per name, so a field with two names is seen twice, with the same parent.
    for (const auto & [name, field] : scope.fields)
    {
        if (!field.field_id)
            continue;
        if (auto [it, inserted] = parents.emplace(*field.field_id, parent_id); !inserted && it->second != parent_id)
            return false;
        /// The entries of one field share its nested mapping. It is walked once, not once per name: otherwise every level
        /// of structs whose fields have two names would double the work. Two fields of the mapping that have the same
        /// field id have different nested mappings, so both are walked.
        if (field.nested && walked.insert(field.nested.get()).second
            && !collectParentsOfMappedFieldIds(*field.nested, field.field_id, parents, walked))
            return false;
    }
    return true;
}

/// Whether the name mapping has a field id of the type (a schema, or a struct, a list or a map in it) under another parent
/// than the type does. `parent_id` is the field id of the type, nullopt for a schema.
/// What is not a valid type is skipped: this is called for a schema that may not be checked yet.
bool nameMappingContradictsType(
    const ParentsOfMappedFieldIds & mapped_parents, const Poco::JSON::Object::Ptr & type, std::optional<Int64> parent_id)
{
    checkStackSize();
    const auto targets = tryGetNameMappingTargets(type);
    if (!targets)
        return false;
    for (const auto & target : *targets)
    {
        if (auto it = mapped_parents.find(target.id); it != mapped_parents.end() && it->second != parent_id)
            return true;
        if (target.type.type() == typeid(Poco::JSON::Object::Ptr)
            && nameMappingContradictsType(mapped_parents, target.type.extract<Poco::JSON::Object::Ptr>(), target.id))
            return true;
    }
    return false;
}

/// Whether a name mapping gives every field of the type the one name the schema gives it, and gives the name of none
/// of its fields to another field id. `scope` is the mapping at the level of the type, nullptr if it has no entries there.
bool nameMappingNamesFieldsAsSchema(const IcebergNameMapping * scope, const Poco::JSON::Object::Ptr & type)
{
    checkStackSize();

    const auto maybe_targets = tryGetNameMappingTargets(type);
    if (!maybe_targets)
        return false;
    const auto & targets = *maybe_targets;
    std::unordered_set<Int32> mapped_ids;
    if (scope)
    {
        /// `fields` has an entry per name, so a field with two names has two entries with its id.
        for (const auto & [name, field] : scope->fields)
        {
            const auto target = std::ranges::find_if(
                targets, [&](const auto & candidate) { return field.field_id && *field.field_id == candidate.id; });
            if (target == targets.end())
            {
                /// A field that the schema does not have, such as a dropped one. A column with one of its names is not
                /// the field that the schema has under this name.
                if (std::ranges::any_of(targets, [&](const auto & candidate) { return candidate.name == name; }))
                    return false;
                continue;
            }
            if (name != target->name || !mapped_ids.insert(target->id).second)
                return false;
            if (target->type.type() == typeid(Poco::JSON::Object::Ptr)
                && !nameMappingNamesFieldsAsSchema(field.nested.get(), target->type.extract<Poco::JSON::Object::Ptr>()))
                return false;
        }
    }
    /// By the mapping, a field without an entry is in no data file without field ids, whatever the names of its columns are.
    return mapped_ids.size() == targets.size();
}

enum class NameMappingOfSchema
{
    Absent,
    NamesFieldsAsSchema,
    Other,
};

/// What `schema.name-mapping.default` of the table (`name_mapping`, nullptr if the table has none) says about the names
/// of the fields of `schema`.
NameMappingOfSchema getNameMappingOfSchema(const IcebergNameMappingPtr & name_mapping, const Poco::JSON::Object::Ptr & schema)
{
    if (!name_mapping)
        return NameMappingOfSchema::Absent;
    if (nameMappingNamesFieldsAsSchema(name_mapping.get(), schema))
        return NameMappingOfSchema::NamesFieldsAsSchema;
    return NameMappingOfSchema::Other;
}

std::optional<Int64> tryGetInt64Value(const Poco::JSON::Object::Ptr & object, const char * key)
{
    if (!object || !object->has(key))
        return {};
    const auto & value = object->get(key);
    /// Poco counts `bool` as an integer type.
    if (!value.isInteger() || value.isBoolean())
        return {};
    if (value.isSigned())
        return value.convert<Int64>();
    const auto unsigned_value = value.convert<UInt64>();
    if (unsigned_value > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
        return {};
    return static_cast<Int64>(unsigned_value);
}

/// The key of the id of the field whose type is under `type_key`: of a struct field, a list element, or a map key or value.
const char * getFieldIdKey(const String & type_key)
{
    if (type_key == f_type)
        return f_id;
    if (type_key == f_element)
        return f_element_id;
    if (type_key == f_key)
        return f_key_id;
    if (type_key == f_value)
        return f_value_id;
    return nullptr;
}

/// Raises `max_field_id` to the largest field id of a struct, list or map type. Returns false if the type is not valid.
bool collectMaxFieldId(const Poco::JSON::Object::Ptr & type, Int64 & max_field_id)
{
    checkStackSize();

    const auto targets = tryGetNameMappingTargets(type);
    if (!targets)
        return false;
    for (const auto & target : *targets)
    {
        max_field_id = std::max<Int64>(max_field_id, target.id);
        if (target.type.type() == typeid(Poco::JSON::Object::Ptr)
            && !collectMaxFieldId(target.type.extract<Poco::JSON::Object::Ptr>(), max_field_id))
            return false;
    }
    return true;
}

/// The ids of the snapshots of the metadata, if it records that `schema` has not changed since their data files were written:
/// - no field has been dropped: `last-column-id` is the largest field id of the schema;
/// - every commit that the metadata records (the ones of `metadata-log` and the last one) after the first snapshot is
///   a snapshot: such a commit has the time of its snapshot, and another one, like a change of the schema, does not;
/// - every snapshot is among these commits, so the record of the commits is complete from the first snapshot on.
std::optional<std::unordered_set<Int64>> tryGetSnapshotsWrittenWithSchema(
    const Poco::JSON::Object::Ptr & metadata_object, const Poco::JSON::Object::Ptr & schema)
{
    Int64 max_field_id = 0;
    if (!collectMaxFieldId(schema, max_field_id) || tryGetInt64Value(metadata_object, f_last_column_id) != max_field_id)
        return {};

    std::unordered_set<Int64> commit_times;
    const auto last_updated_time = tryGetInt64Value(metadata_object, f_last_updated_ms);
    if (!last_updated_time)
        return {};
    commit_times.insert(*last_updated_time);
    if (const auto metadata_log = metadata_object->getArray(f_metadata_log))
    {
        for (UInt32 i = 0; i < metadata_log->size(); ++i)
        {
            const auto time = tryGetInt64Value(metadata_log->getObject(i), f_timestamp_ms);
            if (!time)
                return {};
            commit_times.insert(*time);
        }
    }

    std::unordered_set<Int64> snapshot_ids;
    std::unordered_set<Int64> snapshot_times;
    if (const auto snapshots = metadata_object->getArray(f_snapshots))
    {
        for (UInt32 i = 0; i < snapshots->size(); ++i)
        {
            const auto snapshot = snapshots->getObject(i);
            const auto id = tryGetInt64Value(snapshot, f_metadata_snapshot_id);
            const auto time = tryGetInt64Value(snapshot, f_timestamp_ms);
            if (!id || !time)
                return {};
            snapshot_ids.insert(*id);
            snapshot_times.insert(*time);
        }
    }
    if (snapshot_times.empty())
        return snapshot_ids;

    const Int64 first_snapshot_time = *std::ranges::min_element(snapshot_times);
    for (const auto time : snapshot_times)
        if (!commit_times.contains(time))
            return {};
    for (const auto time : commit_times)
        if (time > first_snapshot_time && !snapshot_times.contains(time))
            return {};
    return snapshot_ids;
}

}

namespace Iceberg
{

std::optional<Field> getIcebergInitialDefault(const Poco::JSON::Object::Ptr & field, const DataTypePtr & type)
{
    if (!hasInitialDefault(field))
        return {};
    const auto value = field->get(f_initial_default);
    const auto iceberg_type = field->get(f_type);
    const auto field_name = field->getValue<String>(f_name);
    /// The default of a struct field carries no values of its fields: those come from the fields' own defaults.
    if (field->isObject(f_type) && field->getObject(f_type)->getValue<String>(f_type) == f_struct
        && (value.type() != typeid(Poco::JSON::Object::Ptr) || value.extract<Poco::JSON::Object::Ptr>()->size() != 0))
        throwInvalidDefault(value, iceberg_type, field_name);
    return parseIcebergDefaultValue(value, iceberg_type, type, field->getValue<bool>(f_required), field_name);
}

[[clang::no_destroy]] std::string IcebergSchemaProcessor::default_link{};
[[clang::no_destroy]] Names IcebergSchemaProcessor::default_path{};

std::optional<String> IcebergSchemaProcessor::findSchemaViolation(const Poco::JSON::Object & schema, bool is_table_schema)
{
    if (is_table_schema)
    {
        if (!hasMember(schema, f_type))
            return fmt::format("'{}' is missing, expected '{}'", f_type, f_struct);
        if (const auto type = schema.get(f_type); !type.isString() || type.extract<String>() != f_struct)
            return fmt::format("'{}' is '{}', expected '{}'", f_type, type.toString(), f_struct);
    }

    FieldIndex index;
    if (schema.isArray(f_fields))
        if (auto violation = findStructViolation(schema, std::nullopt, "", index))
            return violation;

    if (is_table_schema)
        return findIdentifierViolation(schema, index);
    return {};
}

void IcebergSchemaProcessor::checkTableSchemas(const Poco::JSON::Object & metadata)
{
    if (metadata.has(f_schemas))
    {
        const auto schemas = metadata.getArray(f_schemas);
        if (!schemas)
            return;
        for (UInt32 i = 0; i != schemas->size(); ++i)
            if (const auto schema = schemas->getObject(i))
                checkSchema(*schema, /*is_table_schema=*/ true);
    }
    else if (const auto schema = metadata.getObject(f_schema))
        checkSchema(*schema, /*is_table_schema=*/ true);
}

bool IcebergSchemaProcessor::hasOtherLowCardinalityFieldIds(Int32 schema_id) const
{
    auto it = low_cardinality_field_ids_of_schemas.find(schema_id);
    return it != low_cardinality_field_ids_of_schemas.end() && it->second != low_cardinality_field_ids_of_metadata.get(schema_id);
}

void IcebergSchemaProcessor::dropCachedSchema(Int32 schema_id)
{
    processed_metadata_json_cells.clear();
    iceberg_table_schemas_by_ids.erase(schema_id);
    clickhouse_table_schemas_by_ids.erase(schema_id);
    low_cardinality_field_ids_of_schemas.erase(schema_id);
    std::erase_if(transform_dags_by_ids, [schema_id](const auto & item) { return item.first.first == schema_id || item.first.second == schema_id; });
    std::erase_if(clickhouse_types_by_source_ids, [schema_id](const auto & item) { return item.first.first == schema_id; });
    std::erase_if(clickhouse_ids_by_source_names, [schema_id](const auto & item) { return item.first.first == schema_id; });
    std::erase_if(clickhouse_paths_by_source_ids, [schema_id](const auto & item) { return item.first.first == schema_id; });
    std::erase_if(flat_name_counts, [schema_id](const auto & item) { return item.first.first == schema_id; });
}

void IcebergSchemaProcessor::addIcebergTableSchema(
    Poco::JSON::Object::Ptr schema_ptr, SchemaSource source, bool tolerate_conflicting_manifest_schemas)
{
    Int32 schema_id = schema_ptr->getValue<Int32>(f_schema_id);

    /// Databricks UniForm writes a degenerate placeholder schema (e.g. {"schema-id":0,"fields":[]})
    /// into manifest files, while the real schema with the same schema-id lives in metadata.json.
    if (!schema_ptr->isArray(f_fields)
        || (source == SchemaSource::ManifestFile && schema_ptr->getArray(f_fields)->size() == 0))
        return;

    std::unordered_map<String, String> type_mapping;
    if (allow_geo_parser)
    {
        type_mapping[f_geography] = f_binary;
        type_mapping[f_geometry] = f_binary;
    }

    Poco::JSON::Object::Ptr registered_schema;
    {
        SharedLockGuard lock(mutex);
        auto it = iceberg_table_schemas_by_ids.find(schema_id);
        if (it != iceberg_table_schemas_by_ids.end())
        {
            const bool registered_from_manifest = manifest_sourced_schema_ids.contains(schema_id);
            if (source == SchemaSource::ManifestFile && tolerate_conflicting_manifest_schemas && !registered_from_manifest)
                return;
            if (source == SchemaSource::ManifestFile || (!registered_from_manifest && !hasOtherLowCardinalityFieldIds(schema_id)))
                registered_schema = it->second;
        }
    }
    if (registered_schema && schemasAreIdentical(*registered_schema, *schema_ptr, type_mapping))
        return;

    std::lock_guard lock(mutex);

    /// A schema of metadata.json is converted again if its `LowCardinality` fields are not the ones it was converted
    /// with. They are known from the properties of metadata.json, so a schema is registered without them when a
    /// manifest file header is read first, or when it is registered before `registerLowCardinalityFieldIds`.
    if (source == SchemaSource::Metadata && iceberg_table_schemas_by_ids.contains(schema_id) && hasOtherLowCardinalityFieldIds(schema_id)
        && schemasAreIdentical(*iceberg_table_schemas_by_ids.at(schema_id), *schema_ptr, type_mapping))
    {
        dropCachedSchema(schema_id);
        manifest_sourced_schema_ids.erase(schema_id);
    }

    if (iceberg_table_schemas_by_ids.contains(schema_id))
    {
        chassert(clickhouse_table_schemas_by_ids.contains(schema_id));
        if (schemasAreIdentical(*iceberg_table_schemas_by_ids.at(schema_id), *schema_ptr, type_mapping))
        {
            /// A manifest header copy may lack keys the comparison ignores, like `initial-default`: the metadata.json copy wins.
            if (source == SchemaSource::Metadata && manifest_sourced_schema_ids.erase(schema_id))
            {
                iceberg_table_schemas_by_ids[schema_id] = schema_ptr;
                std::erase_if(
                    transform_dags_by_ids,
                    [schema_id](const auto & item) { return item.first.first == schema_id || item.first.second == schema_id; });
            }
            return;
        }

        /// The 'schema' key in a manifest file header is only a copy of the table schema at the
        /// time the manifest was written; metadata.json is the authoritative source. Broken writers
        /// have been observed storing degraded copies in manifest headers under an already-used
        /// schema-id (e.g. AWS S3 Tables maintenance jobs writing `timestamp` instead of
        /// `timestamptz`, or a schema containing only the partition source columns). Other engines
        /// (Spark, Trino, PyIceberg, DuckDB) resolve schemas from metadata.json and ignore such
        /// divergent copies that came from a manifest.
        const bool registered_from_manifest = manifest_sourced_schema_ids.contains(schema_id);
        if (registered_from_manifest)
        {
            if (source == SchemaSource::Metadata)
            {
                /// A read registers the metadata.json schemas before it walks any manifest, but the
                /// maintenance entrypoints (`remove_orphan_files`, `expire_snapshots`, manifest
                /// compaction, mutation validation) can reach a manifest header first on an empty
                /// processor. A schema that came from a manifest is never authoritative, so the
                /// metadata.json copy replaces it, along with everything that was derived from it.
                LOG_WARNING(
                    getLogger("IcebergSchemaProcessor"),
                    "Schema-id {} was registered from a manifest file header and differs from the schema "
                    "metadata.json binds to that id; replacing the schema that came from the manifest",
                    schema_id);
                dropCachedSchema(schema_id);
                manifest_sourced_schema_ids.erase(schema_id);
            }
            else
            {
                /// Two manifest headers disagree on a schema-id that metadata.json has not defined:
                /// there is no authoritative copy to decide which one the data was written with.
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Iceberg schema with schema-id {} is bound to two different schemas by manifest file headers, "
                    "and metadata.json does not define it",
                    schema_id);
            }
        }
        else
        {
            if (source == SchemaSource::ManifestFile && tolerate_conflicting_manifest_schemas)
                return;
            /// A schema-id is immutable per the Iceberg spec: re-binding it to different fields is malformed metadata.
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg schema with schema-id {} is bound to two different schemas across metadata versions",
                schema_id);
        }
    }

    /// Known writers store degraded schema copies in manifest headers (see above), so only the structural rules apply.
    if (source == SchemaSource::ManifestFile)
        checkSchema(*schema_ptr, /*is_table_schema=*/ false);

    auto fields = schema_ptr->get(f_fields).extract<Poco::JSON::Array::Ptr>();
    /// A field name is required per the Iceberg spec, and an empty column name is not representable in ClickHouse.
    for (size_t i = 0; i != fields->size(); ++i)
    {
        auto field = fields->getObject(static_cast<UInt32>(i));
        if (field->getValue<String>(f_name).empty())
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg schema with schema-id {} has a field with id {} whose name is empty",
                schema_id,
                field->getValue<Int32>(f_id));
    }

    current_schema_id = schema_id;
    auto schema_low_cardinality_field_ids = low_cardinality_field_ids_of_metadata.get(schema_id);
    auto clickhouse_schema = std::make_shared<NamesAndTypesList>();
    String current_full_name{};
    Names current_path;
    for (size_t i = 0; i != fields->size(); ++i)
    {
        auto field = fields->getObject(static_cast<UInt32>(i));
        auto name = field->getValue<String>(f_name);
        bool required = field->getValue<bool>(f_required);
        current_full_name = name;
        current_path = {name};
        /// The types of the fields by their ids are for the values of partitions and of the statistics of data files,
        /// and what is done with them: they are without `LowCardinality`. Only the columns of the table have it.
        auto type = getFieldType(field, f_type, required, LowCardinalityFieldIds{}, current_full_name, current_path, true);
        auto column_type = schema_low_cardinality_field_ids.empty()
            ? type
            : getFieldType(field, f_type, required, schema_low_cardinality_field_ids);
        clickhouse_schema->push_back(NameAndTypePair{name, column_type});
        clickhouse_types_by_source_ids[{schema_id, field->getValue<Int32>(f_id)}] = NameAndTypePair{current_full_name, type};
        clickhouse_ids_by_source_names[{schema_id, current_full_name}] = field->getValue<Int32>(f_id);
        clickhouse_paths_by_source_ids[{schema_id, field->getValue<Int32>(f_id)}] = current_path;
    }
    clickhouse_table_schemas_by_ids[schema_id] = clickhouse_schema;
    iceberg_table_schemas_by_ids[schema_id] = schema_ptr;
    low_cardinality_field_ids_of_schemas.insert_or_assign(schema_id, std::move(schema_low_cardinality_field_ids));

    /// Header names come from ClickHouse subcolumn flattening, so they are counted over the ClickHouse type. Every
    /// substream that claims a name is counted, not only the one the name resolves to: a name that two fields share
    /// resolves to one of them, which need not be the field it is looked up for.
    for (const auto & column : *clickhouse_schema)
    {
        Names flat_names{column.name};
        ISerialization::StreamCallback collect_names = [&](const ISerialization::SubstreamPath & path)
        {
            for (size_t i = 0; i < path.size(); ++i)
            {
                const size_t prefix_len = i + 1;
                if (!path[i].visited && ISerialization::hasSubcolumnForPath(path, prefix_len))
                    flat_names.push_back(Nested::concatenateName(column.name, ISerialization::getSubcolumnNameForStream(path, prefix_len)));
                path[i].visited = true;
            }
        };
        ISerialization::EnumerateStreamsSettings settings;
        settings.position_independent_encoding = false;
        settings.enumerate_dynamic_streams = false;
        auto serialization = column.type->getDefaultSerialization();
        serialization->enumerateStreams(settings, collect_names, ISerialization::SubstreamData(serialization).withType(column.type));
        for (const auto & flat_name : flat_names)
            ++flat_name_counts[{schema_id, flat_name}];
    }

    if (source == SchemaSource::ManifestFile)
        manifest_sourced_schema_ids.insert(schema_id);
    current_schema_id = std::nullopt;
}

Int32 IcebergSchemaProcessor::addIcebergTableSchemaWithoutId(Poco::JSON::Object::Ptr schema_ptr)
{
    Int32 schema_id = 0;
    /// A schema without fields is a placeholder that addIcebergTableSchema does not register.
    if (schema_ptr->isArray(f_fields) && schema_ptr->getArray(f_fields)->size() != 0)
    {
        bool is_schema_0 = false;
        {
            SharedLockGuard lock(mutex);
            auto it = iceberg_table_schemas_by_ids.find(0);
            is_schema_0 = it != iceberg_table_schemas_by_ids.end() && !manifest_sourced_schema_ids.contains(0)
                && schemasAreIdentical(*it->second, *schema_ptr, {});
        }
        if (!is_schema_0)
        {
            /// A function of the fields, so that every server that reads the manifest gives the schema the same id.
            const String fields = schema_ptr->getArray(f_fields)->stringify();
            schema_id = -1 - static_cast<Int32>(sipHash64(fields) % std::numeric_limits<Int32>::max());
        }
    }
    schema_ptr->set(f_schema_id, schema_id);
    addIcebergTableSchema(schema_ptr, SchemaSource::ManifestFile);
    return schema_id;
}

NameAndTypePair IcebergSchemaProcessor::getFieldCharacteristics(Int32 schema_version, Int32 source_id) const
{
    SharedLockGuard lock(mutex);

    auto it = clickhouse_types_by_source_ids.find({schema_version, source_id});
    if (it == clickhouse_types_by_source_ids.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Field with source id {} in schema version {} is unknown", source_id, schema_version);
    return it->second;
}

std::optional<NameAndTypePair> IcebergSchemaProcessor::tryGetFieldCharacteristics(Int32 schema_version, Int32 source_id) const
{
    SharedLockGuard lock(mutex);

    auto it = clickhouse_types_by_source_ids.find({schema_version, source_id});
    if (it == clickhouse_types_by_source_ids.end())
        return {};
    return it->second;
}

Names IcebergSchemaProcessor::getFieldPath(Int32 schema_version, Int32 source_id) const
{
    SharedLockGuard lock(mutex);

    auto it = clickhouse_paths_by_source_ids.find({schema_version, source_id});
    if (it == clickhouse_paths_by_source_ids.end())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Element path of field with source id {} in schema version {} is unknown",
            source_id,
            schema_version);
    return it->second;
}

std::optional<Names> IcebergSchemaProcessor::tryGetFieldPath(Int32 schema_id, Int32 field_id) const
{
    SharedLockGuard lock(mutex);

    auto it = clickhouse_paths_by_source_ids.find({schema_id, field_id});
    if (it == clickhouse_paths_by_source_ids.end())
        return {};
    return it->second;
}

std::optional<Int32> IcebergSchemaProcessor::tryGetFieldIdByPath(Int32 schema_id, const Names & path) const
{
    SharedLockGuard lock(mutex);

    for (auto it = clickhouse_paths_by_source_ids.lower_bound({schema_id, std::numeric_limits<Int32>::min()});
         it != clickhouse_paths_by_source_ids.end() && it->first.first == schema_id;
         ++it)
    {
        if (it->second == path)
            return it->first.second;
    }
    return {};
}

bool IcebergSchemaProcessor::flatNameIdentifiesOneColumn(Int32 schema_id, const String & flat_name) const
{
    SharedLockGuard lock(mutex);

    auto it = flat_name_counts.find({schema_id, flat_name});
    return it != flat_name_counts.end() && it->second == 1;
}

std::optional<Int32> IcebergSchemaProcessor::tryGetColumnIDByName(Int32 schema_id, const std::string & name) const
{
    SharedLockGuard lock(mutex);

    auto it = clickhouse_ids_by_source_names.find({schema_id, name});
    if (it == clickhouse_ids_by_source_names.end())
        return {};
    return it->second;
}

NamesAndTypesList IcebergSchemaProcessor::tryGetFieldsCharacteristics(Int32 schema_id, const std::vector<Int32> & source_ids) const
{
    SharedLockGuard lock(mutex);

    NamesAndTypesList fields;
    for (const auto & source_id : source_ids)
    {
        auto it = clickhouse_types_by_source_ids.find({schema_id, source_id});
        if (it != clickhouse_types_by_source_ids.end())
            fields.push_back(it->second);
    }
    return fields;
}

DataTypePtr IcebergSchemaProcessor::getSimpleType(const String & type_name_arg, bool allow_geo_parser, const String & timezone_for_timestamptz)
{
    /// Parameterized primitive type strings (decimal(P, S), fixed[N], geography(...)) can be
    /// serialized with different inner whitespace across metadata files. Canonicalize by removing
    /// ASCII whitespace so parsing accepts every spelling the whitespace-insensitive comparison does.
    const String type_name = canonicalizeTypeName(type_name_arg);

    if (type_name == f_boolean)
        return DataTypeFactory::instance().get("Bool");
    if (type_name == f_int)
        return make_intrusive<DataTypeInt32>();
    if (type_name == f_long)
        return make_intrusive<DataTypeInt64>();
    if (type_name == f_float)
        return make_intrusive<DataTypeFloat32>();
    if (type_name == f_double)
        return make_intrusive<DataTypeFloat64>();
    if (type_name == f_date)
        return make_intrusive<DataTypeDate32>();
    if (type_name == f_time)
        return make_intrusive<DataTypeInt64>();
    if (type_name == f_timestamp)
        return make_intrusive<DataTypeDateTime64>(6);
    if (type_name == f_timestamptz)
        return make_intrusive<DataTypeDateTime64>(6, timezone_for_timestamptz);
    if (type_name == f_timestamp_ns)
        return make_intrusive<DataTypeDateTime64>(9);
    if (type_name == f_timestamptz_ns)
        return make_intrusive<DataTypeDateTime64>(9, timezone_for_timestamptz);
    if (type_name == f_string || type_name == f_binary)
        return make_intrusive<DataTypeString>();
    if (type_name == f_variant)
        return make_intrusive<DataTypeDynamic>();
    if (type_name == f_unknown)
        return makeNullable(make_intrusive<DataTypeNothing>());

    if (type_name.starts_with(f_geometry) || type_name.starts_with(f_geography))
    {
        if (!allow_geo_parser)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Using geometry/geography types is not allowed without enabled allow_geo_types_in_iceberg flag");
        if (auto violation = findGeoTypeViolation(canonicalizeTypeSpacing(type_name_arg)))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", *violation);
        return DataTypeFactory::instance().get("Geometry");
    }
    if (type_name == f_uuid)
        return make_intrusive<DataTypeUUID>();

    if (type_name.starts_with("fixed[") && type_name.ends_with(']'))
    {
        ReadBufferFromString buf(std::string_view(type_name.begin() + 6, type_name.end() - 1));
        size_t n = 0;
        readIntText(n, buf);
        /// Reject trailing garbage such as embedded whitespace ("fixed[1 6]"): the canonicalized
        /// form of a valid spelling has no characters left after the size.
        assertEOF(buf);
        return make_intrusive<DataTypeFixedString>(n);
    }

    if (type_name.starts_with("decimal(") && type_name.ends_with(')'))
    {
        ReadBufferFromString buf(std::string_view(type_name.begin() + 8, type_name.end() - 1));
        auto [precision, scale] = parseDecimal(type_name);
        return createDecimal<DataTypeDecimal>(precision, scale);
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown Iceberg type: {}", type_name);
}

DataTypePtr IcebergSchemaProcessor::getFieldTypeFromIcebergField(const Poco::JSON::Object::Ptr & field, bool allow_geo_parser)
{
    /// A throwaway processor: with is_subfield_of_root left false nothing is written to the
    /// per-schema caches, so this cannot disturb the state of a live processor.
    IcebergSchemaProcessor processor(allow_geo_parser);
    return processor.getFieldType(field, f_type, field->getValue<bool>(f_required), LowCardinalityFieldIds{});
}

DataTypePtr IcebergSchemaProcessor::getComplexTypeFromObject(
    const Poco::JSON::Object::Ptr & type,
    const LowCardinalityFieldIds & low_cardinality_field_ids,
    String & current_full_name,
    Names & current_path,
    bool is_subfield_of_root)
{
    /// The schema comes from the table metadata and can be nested arbitrarily deeply.
    checkStackSize();

    String type_name = type->getValue<String>(f_type);
    if (type_name == f_list)
    {
        bool element_required = type->getValue<bool>("element-required");
        auto element_type = getFieldType(type, f_element, element_required, low_cardinality_field_ids);
        return make_intrusive<DataTypeArray>(element_type);
    }

    if (type_name == f_map)
    {
        auto key_type = getFieldType(type, f_key, true, low_cardinality_field_ids);
        auto value_required = type->getValue<bool>("value-required");
        auto value_type = getFieldType(type, f_value, value_required, low_cardinality_field_ids);
        return make_intrusive<DataTypeMap>(key_type, value_type);
    }

    if (type_name == f_struct)
    {
        DataTypes element_types;
        Names element_names;
        auto fields = type->get(f_fields).extract<Poco::JSON::Array::Ptr>();
        element_types.reserve(fields->size());
        element_names.reserve(fields->size());
        for (size_t i = 0; i != fields->size(); ++i)
        {
            auto field = fields->getObject(static_cast<Int32>(i));
            element_names.push_back(field->getValue<String>(f_name));
            auto required = field->getValue<bool>(f_required);
            if (is_subfield_of_root)
            {
                /// NOTE: getComplexTypeFromObject() with is_subfield_of_root==true called only from addIcebergTableSchema(), which already holds the exclusive lock
                /// So it is OK to use TSA_SUPPRESS_WARNING_FOR_READ/TSA_SUPPRESS_WARNING_FOR_WRITE
                Int32 schema_id = TSA_SUPPRESS_WARNING_FOR_READ(current_schema_id).value();

                (current_full_name += ".").append(element_names.back());
                current_path.push_back(element_names.back());
                scope_guard guard([&]
                {
                    current_full_name.resize(current_full_name.size() - element_names.back().size() - 1);
                    current_path.pop_back();
                });
                element_types.push_back(getFieldType(field, f_type, required, low_cardinality_field_ids, current_full_name, current_path, true));
                TSA_SUPPRESS_WARNING_FOR_WRITE(clickhouse_types_by_source_ids)
                [{schema_id, field->getValue<Int32>(f_id)}] = NameAndTypePair{current_full_name, element_types.back()};

                TSA_SUPPRESS_WARNING_FOR_WRITE(clickhouse_ids_by_source_names)
                [{schema_id, current_full_name}] = field->getValue<Int32>(f_id);

                TSA_SUPPRESS_WARNING_FOR_WRITE(clickhouse_paths_by_source_ids)
                [{schema_id, field->getValue<Int32>(f_id)}] = current_path;
            }
            else
            {
                element_types.push_back(getFieldType(field, f_type, required, low_cardinality_field_ids));
            }
        }

        return make_intrusive<DataTypeTuple>(element_types, element_names);
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown Iceberg type: {}", type_name);
}

DataTypePtr IcebergSchemaProcessor::getFieldType(
    const Poco::JSON::Object::Ptr & field,
    const String & type_key,
    bool required,
    const LowCardinalityFieldIds & low_cardinality_field_ids,
    String & current_full_name,
    Names & current_path,
    bool is_subfield_of_root)
{
    if (field->isObject(type_key))
        return getComplexTypeFromObject(field->getObject(type_key), low_cardinality_field_ids, current_full_name, current_path, is_subfield_of_root);

    auto type = field->get(type_key);
    if (type.isString())
    {
        const String & type_name = type.extract<String>();
        auto data_type = getSimpleType(type_name, allow_geo_parser, timezone_for_timestamptz);
        if (required && data_type->onlyNull())
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg type 'unknown' must be optional, but it is used for a required field, list element or map key or value");
        if (!required && data_type->canBeInsideNullable())
            data_type = makeNullable(data_type);

        if (!low_cardinality_field_ids.empty() && data_type->canBeInsideLowCardinality())
        {
            const char * id_key = getFieldIdKey(type_key);
            const auto field_id = id_key ? tryGetInt32Value(field, id_key) : std::nullopt;
            if (field_id && low_cardinality_field_ids.contains(*field_id))
                data_type = make_intrusive<DataTypeLowCardinality>(data_type);
        }
        return data_type;
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected 'type' field: {}", type.toString());
}

/**
* Iceberg allows only these types of primitive type conversion:
* int -> long
* float -> double
* decimal(P, S) -> decimal(P', S) where P' > P
* unknown -> any type (Iceberg v3; `unknown` has no values but NULL)
* This function checks if `old_type` and `new_type` satisfy to one of these conditions.
**/
bool IcebergSchemaProcessor::allowPrimitiveTypeConversion(const String & old_type_arg, const String & new_type_arg)
{
    /// Match the rules of the comparison and the parser: a whitespace-only difference in a parameterized
    /// type string, or another name of the same type, denotes the identical type.
    const String old_type = canonicalizeTypeName(old_type_arg);
    const String new_type = canonicalizeTypeName(new_type_arg);

    bool allowed_type_conversion = (old_type == new_type);
    allowed_type_conversion |= (old_type == f_int) && (new_type == f_long);
    allowed_type_conversion |= (old_type == f_float) && (new_type == f_double);
    allowed_type_conversion |= (old_type == f_unknown);
    if (old_type.starts_with("decimal(") && old_type.ends_with(')') && new_type.starts_with("decimal(") && new_type.ends_with(")"))
    {
        auto [old_precision, old_scale] = parseDecimal(old_type);
        auto [new_precision, new_scale] = parseDecimal(new_type);
        allowed_type_conversion |= (old_precision <= new_precision) && (old_scale == new_scale);
    }
    return allowed_type_conversion;
}

Poco::Dynamic::Var IcebergSchemaProcessor::getTypeWithOldPrimitives(
    const Poco::JSON::Object::Ptr & old_holder, const Poco::JSON::Object::Ptr & new_holder, const String & key)
{
    checkStackSize();

    auto new_type = new_holder->get(key);
    if (!new_holder->isObject(key))
    {
        auto old_type = old_holder->get(key);
        if (!old_holder->isObject(key) && new_type.isString() && old_type.isString())
        {
            const auto & old_type_name = old_type.extract<String>();
            const auto & new_type_name = new_type.extract<String>();
            if (allowPrimitiveTypeConversion(old_type_name, new_type_name))
                return old_type;
            if (!isDateToTimestampPromotion(old_type_name, new_type_name))
                throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Can't cast type {} to type {}", old_type_name, new_type_name);
        }
        return new_type;
    }
    if (!old_holder->isObject(key))
        return new_type;

    auto old_object = old_holder->getObject(key);
    auto new_object = new_holder->getObject(key);
    const auto type_name = new_object->getValue<String>(f_type);
    if (old_object->getValue<String>(f_type) != type_name)
        return new_type;

    Poco::JSON::Object::Ptr result = new Poco::JSON::Object(*new_object);
    if (type_name == f_list)
    {
        result->set(f_element, getTypeWithOldPrimitives(old_object, new_object, f_element));
    }
    else if (type_name == f_map)
    {
        result->set(f_key, getTypeWithOldPrimitives(old_object, new_object, f_key));
        result->set(f_value, getTypeWithOldPrimitives(old_object, new_object, f_value));
    }
    else if (type_name == f_struct)
    {
        std::unordered_map<Int32, Poco::JSON::Object::Ptr> old_fields_by_id;
        auto old_fields = old_object->get(f_fields).extract<Poco::JSON::Array::Ptr>();
        for (size_t i = 0; i != old_fields->size(); ++i)
        {
            auto old_field = old_fields->getObject(static_cast<UInt32>(i));
            old_fields_by_id[old_field->getValue<Int32>(f_id)] = old_field;
        }

        auto new_fields = new_object->get(f_fields).extract<Poco::JSON::Array::Ptr>();
        Poco::JSON::Array::Ptr fields = new Poco::JSON::Array;
        for (size_t i = 0; i != new_fields->size(); ++i)
        {
            auto new_field = new_fields->getObject(static_cast<UInt32>(i));
            Poco::JSON::Object::Ptr field_copy = new Poco::JSON::Object(*new_field);
            auto old_field_it = old_fields_by_id.find(new_field->getValue<Int32>(f_id));
            if (old_field_it != old_fields_by_id.end())
                field_copy->set(f_type, getTypeWithOldPrimitives(old_field_it->second, new_field, f_type));
            fields->add(field_copy);
        }
        result->set(f_fields, fields);
    }
    return result;
}

// Ids are passed only for error logging purposes
std::shared_ptr<ActionsDAG> IcebergSchemaProcessor::getSchemaTransformationDag(
    const Poco::JSON::Object::Ptr & old_schema, const Poco::JSON::Object::Ptr & new_schema, Int32 old_id, Int32 new_id)
{
    std::unordered_map<size_t, std::pair<Poco::JSON::Object::Ptr, const ActionsDAG::Node *>> old_schema_entries;
    auto old_schema_fields = old_schema->get(f_fields).extract<Poco::JSON::Array::Ptr>();
    std::shared_ptr<ActionsDAG> dag = std::make_shared<ActionsDAG>();
    auto & outputs = dag->getOutputs();

    /// A field can be `LowCardinality` in one of the schemas only: the types are then different, though the Iceberg types
    /// are the same, and the values are cast.
    static const LowCardinalityFieldIds no_low_cardinality_field_ids;
    auto get_low_cardinality_field_ids = [&](Int32 schema_id) -> const LowCardinalityFieldIds &
    {
        const auto & ids_of_schemas = TSA_SUPPRESS_WARNING_FOR_READ(low_cardinality_field_ids_of_schemas);
        auto it = ids_of_schemas.find(schema_id);
        return it == ids_of_schemas.end() ? no_low_cardinality_field_ids : it->second;
    };
    const auto & old_low_cardinality_field_ids = get_low_cardinality_field_ids(old_id);
    const auto & new_low_cardinality_field_ids = get_low_cardinality_field_ids(new_id);

    for (size_t i = 0; i != old_schema_fields->size(); ++i)
    {
        auto field = old_schema_fields->getObject(static_cast<UInt32>(i));
        size_t id = field->getValue<size_t>(f_id);
        auto name = field->getValue<String>(f_name);
        bool required = field->getValue<bool>(f_required);
        old_schema_entries[id] = {field, &dag->addInput(name, getFieldType(field, f_type, required, old_low_cardinality_field_ids))};
    }
    auto new_schema_fields = new_schema->get(f_fields).extract<Poco::JSON::Array::Ptr>();
    for (size_t i = 0; i != new_schema_fields->size(); ++i)
    {
        auto field = new_schema_fields->getObject(static_cast<UInt32>(i));
        size_t id = field->getValue<size_t>(f_id);
        auto name = field->getValue<String>(f_name);
        bool required = field->getValue<bool>(f_required);
        auto type = getFieldType(field, f_type, required, new_low_cardinality_field_ids);
        auto old_node_it = old_schema_entries.find(id);
        if (old_node_it != old_schema_entries.end())
        {
            auto [old_json, old_node] = old_node_it->second;
            if (field->isObject(f_type)
                && (field->getObject(f_type)->getValue<std::string>(f_type) == "struct"
                    || field->getObject(f_type)->getValue<std::string>(f_type) == "list"
                    || field->getObject(f_type)->getValue<std::string>(f_type) == "map"))
            {
                if (!old_json->isObject(f_type))
                {
                    throw Exception(
                        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                        "Can't cast primitive type to the complex type, field id is {}, old schema id is {}, new schema id is {}",
                        id,
                        old_id,
                        new_id);
                }
                /// An unchanged nested type passes through like an unchanged primitive one.
                if (typesAreStructurallyIdentical(old_json->get(f_type), field->get(f_type), {}) && old_node->result_type->equals(*type))
                {
                    outputs.push_back(old_json->getValue<String>(f_name) == name ? old_node : &dag->addAlias(*old_node, name));
                    continue;
                }
                auto old_type = getFieldType(old_json, "type", required, old_low_cardinality_field_ids);
                /// EvolutionFunctionStruct does not convert primitives, so promoted nested ones are cast afterwards,
                /// and so are the ones that are `LowCardinality` in one of the schemas only.
                Poco::JSON::Object::Ptr evolved_field = new Poco::JSON::Object(*field);
                evolved_field->set(f_type, getTypeWithOldPrimitives(old_json, field, f_type));
                auto evolved_type = getFieldType(evolved_field, f_type, required, old_low_cardinality_field_ids);
                auto transform = std::make_shared<EvolutionFunctionStruct>(DataTypes{evolved_type}, DataTypes{old_type}, old_json, field);
                const auto * node = &dag->addFunction(transform, std::vector<const Node *>{old_node}, name);
                if (!evolved_type->equals(*type))
                    node = &dag->addCast(*node, type, name, nullptr);

                outputs.push_back(node);
            }
            else
            {
                if (old_json->isObject(f_type) && !field->isObject(f_type))
                {
                    throw Exception(
                        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                        "Can't cast complex type to the primitive type, field id is {}, old schema id is {}, new schema id is {}",
                        id,
                        old_id,
                        new_id);
                }
                String old_type = old_json->getValue<String>(f_type);
                String new_type = field->getValue<String>(f_type);

                const ActionsDAG::Node * node = old_node;
                /// Parameterized primitive types (decimal, geography, ...) can be serialized with
                /// different spacing across metadata files, and some types have other names, so compare
                /// canonical names: such a difference is the same type and needs only a rename, not a cast.
                if (canonicalizeTypeName(old_type) == canonicalizeTypeName(new_type))
                {
                    /// Nullability is carried by the separate `required` key, so equal type strings
                    /// can still resolve to different types. Only relaxing required to optional is
                    /// legal evolution; the reverse keeps the plain passthrough.
                    /// The same holds for `LowCardinality`, which is not a part of the Iceberg type at all.
                    const bool old_required = old_json->getValue<bool>(f_required);
                    const bool low_cardinality_changed
                        = old_node->result_type->lowCardinality() != type->lowCardinality()
                        && removeLowCardinality(old_node->result_type)->equals(*removeLowCardinality(type));
                    if (((old_required && !required) || low_cardinality_changed) && !old_node->result_type->equals(*type))
                    {
                        node = &dag->addCast(*old_node, type, name, nullptr);
                    }
                    else if (old_json->getValue<String>(f_name) != name)
                    {
                        node = &dag->addAlias(*old_node, name);
                    }
                }
                else if (allowPrimitiveTypeConversion(old_type, new_type))
                {
                    node = &dag->addCast(*old_node, type, name, nullptr);
                }
                else if (!isDateToTimestampPromotion(old_type, new_type))
                {
                    throw Exception(
                        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                        "Can't cast type {} to type {}, field id is {}, old schema id is {}, new schema id is {}",
                        old_type,
                        new_type,
                        id,
                        old_id,
                        new_id);
                }
                outputs.push_back(node);
            }
        }
        else
        {
            auto initial_default = getIcebergInitialDefault(field, type);
            if (!initial_default && required && !field->isObject(f_type))
            {
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Cannot add a column with id {} with required values to the table during schema evolution. This is forbidden by "
                    "Iceberg format specification. Old schema id is {}, new "
                    "schema id is {}",
                    id,
                    old_id,
                    new_id);
            }
            auto default_type_column
                = initial_default ? type->createColumnConst(0, *initial_default) : type->createColumnConstWithDefaultValue(0);
            const auto & constant = dag->addColumn(std::move(default_type_column), type, name);
            /// Materialize so the column leaves the transform as a full column, not a ColumnConst,
            /// like every other missing-column path (inplaceBlockConversions, IMergeTreeReader, ...).
            outputs.push_back(&dag->materializeNode(constant));
        }
    }
    return dag;
}

std::shared_ptr<const ActionsDAG> IcebergSchemaProcessor::getSchemaTransformationDagByIds(Int32 old_id, Int32 new_id)
{
    if (old_id == new_id)
        return nullptr;

    std::lock_guard lock(mutex);
    auto required_transform_dag_it = transform_dags_by_ids.find({old_id, new_id});
    if (required_transform_dag_it != transform_dags_by_ids.end())
        return required_transform_dag_it->second;

    auto old_schema_it = iceberg_table_schemas_by_ids.find(old_id);
    if (old_schema_it == iceberg_table_schemas_by_ids.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Schema with schema-id {} is unknown", old_id);

    auto new_schema_it = iceberg_table_schemas_by_ids.find(new_id);
    if (new_schema_it == iceberg_table_schemas_by_ids.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Schema with schema-id {} is unknown", new_id);

    return transform_dags_by_ids[{old_id, new_id}]
        = getSchemaTransformationDag(old_schema_it->second, new_schema_it->second, old_id, new_id);
}

Poco::JSON::Object::Ptr IcebergSchemaProcessor::getIcebergTableSchemaById(Int32 id) const
{
    SharedLockGuard lock(mutex);

    auto it = iceberg_table_schemas_by_ids.find(id);
    if (it == iceberg_table_schemas_by_ids.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Schema with id {} is unknown", id);
    return it->second;
}

bool IcebergSchemaProcessor::isMetadataJSONProcessed(const std::shared_ptr<IcebergMetadataFilesCacheCell> & metadata_cell) const
{
    SharedLockGuard lock(mutex);
    return std::ranges::any_of(
        processed_metadata_json_cells,
        [&](const auto & processed_cell) { return !processed_cell.owner_before(metadata_cell) && !metadata_cell.owner_before(processed_cell); });
}

void IcebergSchemaProcessor::processMetadataJSONOnce(
    const std::shared_ptr<IcebergMetadataFilesCacheCell> & metadata_cell, const std::function<void()> & process)
{
    if (isMetadataJSONProcessed(metadata_cell))
        return;

    std::lock_guard processing_lock(metadata_json_processing_mutex);
    if (isMetadataJSONProcessed(metadata_cell))
        return;

    process();

    std::lock_guard lock(mutex);
    std::erase_if(processed_metadata_json_cells, [](const auto & processed_cell) { return processed_cell.expired(); });
    processed_metadata_json_cells.push_back(metadata_cell);
}

void IcebergSchemaProcessor::registerSnapshotWithSchemaId(Int64 snapshot_id, Int32 schema_id)
{
    std::lock_guard lock(mutex);
    auto it = schema_id_by_snapshot.find(snapshot_id);
    if (it != schema_id_by_snapshot.end())
    {
        Int32 old_id = it->second;
        if (old_id != schema_id)
        {
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Snapshot with id {} already registered with schema id {}, trying to register with new schema id {}",
                snapshot_id,
                old_id,
                schema_id);
        }
    }
    else
    {
        schema_id_by_snapshot[snapshot_id] = schema_id;
    }
}

Int32 IcebergSchemaProcessor::getSchemaIdForSnapshot(Int64 snapshot_id) const
{
    SharedLockGuard lock(mutex);
    return schema_id_by_snapshot.at(snapshot_id);
}


std::optional<Int32> IcebergSchemaProcessor::tryGetSchemaIdForSnapshot(Int64 snapshot_id) const
{
    SharedLockGuard lock(mutex);
    auto it = schema_id_by_snapshot.find(snapshot_id);
    if (it != schema_id_by_snapshot.end())
        return it->second;
    return std::nullopt;
}

IcebergNameMappingPtr getNameMapping(const Poco::JSON::Object::Ptr & metadata_object)
{
    const auto properties = metadata_object->getObject(f_properties);
    if (!properties || !properties->has(f_name_mapping_default) || properties->isNull(f_name_mapping_default))
        return nullptr;

    const auto mapping_json = properties->getValue<String>(f_name_mapping_default);
    Poco::Dynamic::Var fields_json;
    try
    {
        fields_json = Poco::JSON::Parser().parse(mapping_json);
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Table property `{}` is not valid JSON: {}",
            f_name_mapping_default,
            e.displayText());
    }

    auto mapping = std::make_shared<IcebergNameMapping>();
    parseNameMappingFields(fields_json, *mapping);

    std::vector<Poco::JSON::Object::Ptr> schemas;
    if (const auto schemas_json = metadata_object->getArray(f_schemas))
        for (UInt32 i = 0; i < schemas_json->size(); ++i)
            if (const auto schema = schemas_json->getObject(i))
                schemas.push_back(schema);
    if (const auto schema = metadata_object->getObject(f_schema))
        schemas.push_back(schema);

    /// A mapping that has a field id under another parent than a schema of the table does was not made for these schemas.
    /// E.g. the mapping of a Hive table migrated to Iceberg numbers the fields depth-first, while the schema numbers them
    /// level by level, so with nested types an id is a field of a struct in the mapping and a top-level column in the schema.
    /// Such a mapping cannot tell which field a column of a data file is, so it is not used: the table is read as a table
    /// without a mapping, where a data file without field ids is matched by the names of its columns.
    ParentsOfMappedFieldIds mapped_parents;
    UnorderedSetWithMemoryTracking<const IcebergNameMapping *> walked_nested_mappings;
    bool contradicts_schemas = !collectParentsOfMappedFieldIds(*mapping, std::nullopt, mapped_parents, walked_nested_mappings);
    for (const auto & schema : schemas)
        contradicts_schemas = contradicts_schemas || nameMappingContradictsType(mapped_parents, schema, std::nullopt);
    if (contradicts_schemas)
    {
        LOG_DEBUG(
            getLogger("IcebergSchemaProcessor"),
            "Table property `{}` is not used: it has a field id under another parent than a schema of the table does",
            f_name_mapping_default);
        return nullptr;
    }

    for (const auto & schema : schemas)
        collectUnboundFieldIds(schema->getArray(f_fields), mapping.get(), mapping->unbound_field_ids);
    mapping->hash = sipHash64(mapping_json);
    return mapping;
}

const LowCardinalityFieldIds & LowCardinalityFieldIdsBySchemaId::get(Int32 schema_id) const
{
    static const LowCardinalityFieldIds no_field_ids;
    auto it = entries.upper_bound(schema_id);
    return it == entries.begin() ? no_field_ids : std::prev(it)->second;
}

LowCardinalityFieldIdsBySchemaId getLowCardinalityFieldIds(const Poco::JSON::Object::Ptr & metadata_object)
{
    LowCardinalityFieldIdsBySchemaId result;

    const auto properties = metadata_object->getObject(f_properties);
    if (!properties || !properties->has(f_low_cardinality_field_ids) || properties->isNull(f_low_cardinality_field_ids))
        return result;

    auto throw_invalid = [](const String & reason)
    {
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Table property `{}` is not a JSON object from schema ids to arrays of field ids: {}",
            f_low_cardinality_field_ids,
            reason);
    };

    const auto & value = properties->get(f_low_cardinality_field_ids);
    if (!value.isString())
        throw_invalid("it is not a string");

    Poco::Dynamic::Var json;
    try
    {
        json = Poco::JSON::Parser().parse(value.extract<String>());
    }
    catch (const Poco::Exception & e)
    {
        throw_invalid(e.displayText());
    }
    if (json.type() != typeid(Poco::JSON::Object::Ptr))
        throw_invalid("it is not an object");

    const auto object = json.extract<Poco::JSON::Object::Ptr>();
    for (const auto & key : object->getNames())
    {
        Int32 schema_id = 0;
        if (!tryParse<Int32>(schema_id, key) || schema_id < 0)
            throw_invalid(fmt::format("the key '{}' is not a schema id", key));

        const auto field_ids = object->getArray(key);
        if (!field_ids)
            throw_invalid(fmt::format("the value of the key '{}' is not an array", key));

        auto & entry = result.entries[schema_id];
        for (UInt32 i = 0; i < field_ids->size(); ++i)
        {
            const auto & field_id = field_ids->get(i);
            if (!field_id.isInteger() || field_id.isBoolean() || !field_id.isSigned())
                throw_invalid(fmt::format("the value of the key '{}' has an element that is not a field id", key));
            const auto id = field_id.convert<Int64>();
            if (id < 0 || id > std::numeric_limits<Int32>::max())
                throw_invalid(fmt::format("the value of the key '{}' has an element that is not a field id", key));
            entry.insert(static_cast<Int32>(id));
        }
    }
    return result;
}

void setLowCardinalityFieldIds(Poco::JSON::Object::Ptr metadata_object, Int32 schema_id, const LowCardinalityFieldIds & field_ids)
{
    auto all_field_ids = getLowCardinalityFieldIds(metadata_object);
    if (all_field_ids.get(schema_id) == field_ids)
        return;
    all_field_ids.entries[schema_id] = field_ids;

    String value = "{";
    for (const auto & [id, entry] : all_field_ids.entries)
        value += fmt::format("{}\"{}\":[{}]", value.size() == 1 ? "" : ",", id, fmt::join(entry, ","));
    value += '}';

    auto properties = metadata_object->getObject(f_properties);
    if (!properties)
    {
        properties = new Poco::JSON::Object;
        metadata_object->set(f_properties, properties);
    }
    properties->set(f_low_cardinality_field_ids, value);
}

UnorderedSetWithMemoryTracking<Int64>
IcebergSchemaProcessor::getFieldIdsUnboundByNameMapping(const IcebergNameMapping & name_mapping, Int32 schema_id) const
{
    UnorderedSetWithMemoryTracking<Int64> result = name_mapping.unbound_field_ids;
    collectUnboundFieldIds(getIcebergTableSchemaById(schema_id)->getArray(f_fields), &name_mapping, result);
    return result;
}

IcebergSchemaProcessor::LegacySchemaScopePtr IcebergSchemaProcessor::makeLegacySchemaScope(
    const Poco::JSON::Object::Ptr & metadata_object, const IcebergNameMappingPtr & name_mapping)
{
    if (metadata_object->has(f_schemas))
        return nullptr;
    const auto schema = metadata_object->getObject(f_schema);
    if (!schema)
        return nullptr;

    LegacySchemaScope scope;
    scope.schema_id = tryGetInt32Value(schema, f_schema_id).value_or(0);
    switch (getNameMappingOfSchema(name_mapping, schema))
    {
        case NameMappingOfSchema::NamesFieldsAsSchema:
        {
            scope.of_any_snapshot = true;
            break;
        }
        case NameMappingOfSchema::Other:
        {
            scope.of_any_snapshot = true;
            scope.needs_name_mapping = true;
            break;
        }
        case NameMappingOfSchema::Absent:
        {
            if (auto snapshot_ids = tryGetSnapshotsWrittenWithSchema(metadata_object, schema))
                scope.snapshot_ids = std::move(*snapshot_ids);
            break;
        }
    }
    return std::make_shared<const LegacySchemaScope>(std::move(scope));
}

IcebergSchemaProcessor::LegacySchemaScopePtr IcebergSchemaProcessor::getLegacySchemaScope() const
{
    SharedLockGuard lock(mutex);
    return legacy_schema_scope;
}

void IcebergSchemaProcessor::registerLowCardinalityFieldIds(const Poco::JSON::Object::Ptr & metadata_object)
{
    auto field_ids = getLowCardinalityFieldIds(metadata_object);
    if (field_ids.entries.empty())
        return;

    std::lock_guard lock(mutex);
    for (auto & [schema_id, ids] : field_ids.entries)
        low_cardinality_field_ids_of_metadata.entries.insert_or_assign(schema_id, std::move(ids));
}

void IcebergSchemaProcessor::registerMetadata(const Poco::JSON::Object::Ptr & metadata_object)
{
    registerLowCardinalityFieldIds(metadata_object);

    if (metadata_object->has(f_schemas))
    {
        auto schemas = metadata_object->get(f_schemas).extract<Poco::JSON::Array::Ptr>();
        for (UInt32 j = 0; j < schemas->size(); ++j)
        {
            auto schema = schemas->getObject(j);
            addIcebergTableSchema(schema);
        }
        std::lock_guard lock(mutex);
        has_metadata_with_schemas = true;
        legacy_schema_scope = nullptr;
    }
    else if (auto scope = makeLegacySchemaScope(metadata_object, getNameMapping(metadata_object)))
    {
        std::lock_guard lock(mutex);
        if (!has_metadata_with_schemas)
            legacy_schema_scope = std::move(scope);
    }
    if (metadata_object->has(f_snapshots))
    {
        auto snapshots = metadata_object->get(f_snapshots).extract<Poco::JSON::Array::Ptr>();
        for (size_t i = 0; i < snapshots->size(); ++i)
        {
            const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
            /// `schema-id` of a snapshot is optional: the data files then keep the schema of their manifest file.
            if (snapshot->has(f_schema_id) && !snapshot->isNull(f_schema_id))
                registerSnapshotWithSchemaId(snapshot->getValue<Int64>(f_metadata_snapshot_id), snapshot->getValue<Int32>(f_schema_id));
        }
    }

    const auto specs = tryGetPartitionSpecs(metadata_object);
    if (!specs)
        return;
    for (UInt32 i = 0; i < specs->size(); ++i)
    {
        const auto spec = specs->getObject(i);
        const auto spec_id = tryGetInt32Value(spec, f_spec_id);
        const auto fields = spec ? spec->getArray(f_fields) : nullptr;
        if (!spec_id || !fields)
            continue;

        Poco::JSON::Array::Ptr registered_fields;
        {
            SharedLockGuard lock(mutex);
            if (auto it = partition_spec_fields_by_ids.find(*spec_id); it != partition_spec_fields_by_ids.end())
                registered_fields = it->second;
        }
        if (!registered_fields)
        {
            /// Maintenance operations edit their metadata object in place.
            auto fields_copy = deepCopyArray(fields);
            std::lock_guard lock(mutex);
            registered_fields = partition_spec_fields_by_ids.emplace(*spec_id, std::move(fields_copy)).first->second;
        }
        /// A spec-id is immutable per the Iceberg spec.
        if (!partitionSpecsAreEqual(registered_fields, fields))
        {
            std::lock_guard lock(mutex);
            conflicting_partition_spec_ids.insert(*spec_id);
        }
    }
}

Poco::JSON::Array::Ptr IcebergSchemaProcessor::tryGetPartitionSpecFields(Int32 spec_id) const
{
    SharedLockGuard lock(mutex);
    if (conflicting_partition_spec_ids.contains(spec_id))
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg partition spec with spec-id {} is bound to two different specs across metadata versions",
            spec_id);
    auto it = partition_spec_fields_by_ids.find(spec_id);
    if (it == partition_spec_fields_by_ids.end())
        return nullptr;
    return it->second;
}

std::optional<Int32> tryGetInt32Value(const Poco::JSON::Object::Ptr & object, const std::string & key)
{
    if (!object || !object->has(key))
        return std::nullopt;
    const auto & value = object->get(key);
    /// Poco counts `bool` as an integer type.
    if (!value.isInteger() || value.isBoolean() || !value.isSigned())
        return std::nullopt;
    const auto result = value.convert<Int64>();
    if (result < std::numeric_limits<Int32>::min() || result > std::numeric_limits<Int32>::max())
        return std::nullopt;
    return static_cast<Int32>(result);
}

std::vector<std::optional<Int32>> getPartitionSpecFieldIds(const Poco::JSON::Array::Ptr & spec_fields)
{
    std::vector<std::optional<Int32>> result;
    bool has_any_field_id = false;
    for (UInt32 i = 0; i < spec_fields->size(); ++i)
    {
        const auto field = spec_fields->getObject(i);
        result.push_back(tryGetInt32Value(field, f_field_id));
        has_any_field_id |= field && field->has(f_field_id);
    }
    if (!has_any_field_id)
        for (size_t i = 0; i < result.size(); ++i)
            result[i] = static_cast<Int32>(1000 + i);
    return result;
}

Poco::JSON::Array::Ptr tryGetPartitionSpecs(const Poco::JSON::Object::Ptr & metadata)
{
    if (metadata->has(f_partition_specs))
        return metadata->getArray(f_partition_specs);

    if (tryGetInt32Value(metadata, f_format_version) != 1)
        return nullptr;

    auto fields = metadata->getArray(f_partition_spec);
    if (!fields)
        return nullptr;

    Poco::JSON::Object::Ptr spec = new Poco::JSON::Object;
    spec->set(f_spec_id, 0);
    spec->set(f_fields, fields);
    Poco::JSON::Array::Ptr specs = new Poco::JSON::Array;
    specs->add(spec);
    return specs;
}

bool hasPartitionSpecWithFields(const Poco::JSON::Array::Ptr & specs, const Poco::JSON::Array::Ptr & fields)
{
    if (!specs)
        return false;
    for (UInt32 i = 0; i < specs->size(); ++i)
    {
        const auto spec = specs->getObject(i);
        const auto spec_fields = spec ? spec->getArray(f_fields) : nullptr;
        if (spec_fields && partitionSpecsAreEqual(spec_fields, fields))
            return true;
    }
    return false;
}


std::shared_ptr<NamesAndTypesList> IcebergSchemaProcessor::getClickHouseTableSchemaById(Int32 id)
{
    SharedLockGuard lock(mutex);

    auto it = clickhouse_table_schemas_by_ids.find(id);
    if (it == clickhouse_table_schemas_by_ids.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Schema with id {} is unknown", id);
    if (it->second->empty())
        throw Exception(
            ErrorCodes::EMPTY_LIST_OF_COLUMNS_PASSED,
            "Iceberg schema with schema-id {} has no fields, which is not supported: a table must have at least one column",
            id);
    return it->second;
}

bool IcebergSchemaProcessor::hasClickHouseTableSchemaById(Int32 id) const
{
    SharedLockGuard lock(mutex);

    return clickhouse_table_schemas_by_ids.contains(id);
}

bool IcebergSchemaProcessor::isSchemaRegisteredFromMetadata(Int32 id) const
{
    SharedLockGuard lock(mutex);

    return iceberg_table_schemas_by_ids.contains(id) && !manifest_sourced_schema_ids.contains(id);
}

ColumnNameToFieldId IcebergSchemaProcessor::traverseSchema(Poco::JSON::Array::Ptr schema, ColumnMapper::StructPaths * struct_paths)
{
    ColumnNameToFieldId result;
    for (UInt32 i = 0; i < schema->size(); ++i)
    {
        auto current_object = schema->getObject(i);
        auto field_id = current_object->getValue<Int32>(Iceberg::f_id);
        auto cur_name = current_object->getValue<String>(Iceberg::f_name);
        if (current_object->isObject(Iceberg::f_type))
            traverseComplexType(current_object->getObject(Iceberg::f_type), result, cur_name, struct_paths);
        result[cur_name] = field_id;
        if (struct_paths)
            (*struct_paths)[cur_name] = "";
    }
    return result;
}

Int64 IcebergSchemaProcessor::getMaxFieldId(Poco::JSON::Array::Ptr schema)
{
    Int64 result = 0;
    for (UInt32 i = 0; i < schema->size(); ++i)
    {
        auto current_object = schema->getObject(i);
        if (current_object->has(Iceberg::f_type))
            forEachFieldId(
                current_object->get(Iceberg::f_type), current_object->getValue<Int64>(Iceberg::f_id),
                [&](Int64 field_id, const Poco::Dynamic::Var &) { result = std::max(result, field_id); });
    }
    return result;
}

ColumnMapper::Paths IcebergSchemaProcessor::collectIcebergStringPaths(Poco::JSON::Array::Ptr schema)
{
    ColumnMapper::Paths result;
    for (UInt32 i = 0; i < schema->size(); ++i)
    {
        auto current_object = schema->getObject(i);
        if (current_object->has(Iceberg::f_type))
            collectStringPaths(current_object->get(Iceberg::f_type), result, current_object->getValue<String>(Iceberg::f_name));
    }
    return result;
}

ColumnMapper::Paths IcebergSchemaProcessor::collectIcebergOptionalPaths(Poco::JSON::Array::Ptr schema)
{
    ColumnMapper::Paths result;
    for (UInt32 i = 0; i < schema->size(); ++i)
    {
        auto current_object = schema->getObject(i);
        collectOptionalPaths(
            current_object->get(Iceberg::f_type), result, current_object->getValue<String>(Iceberg::f_name),
            current_object->getValue<bool>(Iceberg::f_required));
    }
    return result;
}

ColumnMapper::FieldIds IcebergSchemaProcessor::collectIcebergFieldIdsOfType(Poco::JSON::Array::Ptr schema, const String & type_name)
{
    ColumnMapper::FieldIds result;
    for (UInt32 i = 0; i < schema->size(); ++i)
    {
        auto current_object = schema->getObject(i);
        if (current_object->has(Iceberg::f_type))
            forEachFieldId(
                current_object->get(Iceberg::f_type), current_object->getValue<Int64>(Iceberg::f_id),
                [&](Int64 field_id, const Poco::Dynamic::Var & type)
                {
                    if (type.isString() && canonicalizeTypeName(type.extract<String>()) == type_name)
                        result.insert(field_id);
                });
    }
    return result;
}

ColumnMapper::FieldIds IcebergSchemaProcessor::collectIcebergTimeFieldIds(Poco::JSON::Array::Ptr schema)
{
    return collectIcebergFieldIdsOfType(schema, Iceberg::f_time);
}

std::unordered_map<Int64, String> IcebergSchemaProcessor::collectIcebergPrimitiveTypesById(Poco::JSON::Array::Ptr schema)
{
    std::unordered_map<Int64, String> result;
    for (UInt32 i = 0; i < schema->size(); ++i)
    {
        auto current_object = schema->getObject(i);
        if (current_object->has(Iceberg::f_type))
            forEachFieldId(
                current_object->get(Iceberg::f_type), current_object->getValue<Int64>(Iceberg::f_id),
                [&](Int64 field_id, const Poco::Dynamic::Var & type)
                {
                    if (type.isString())
                        result.emplace(field_id, canonicalizeTypeName(type.extract<String>()));
                });
    }
    return result;
}

ColumnMapper::IcebergInitialDefaults
IcebergSchemaProcessor::collectIcebergInitialDefaults(Poco::JSON::Array::Ptr schema)
{
    ColumnMapper::IcebergInitialDefaults result;
    IcebergSchemaProcessor processor(/*allow_geo_parser_=*/true);
    for (UInt32 i = 0; i < schema->size(); ++i)
    {
        auto field = schema->getObject(i);
        if (!hasInitialDefault(field) && !typeHasInitialDefault(field->get(f_type)))
            continue;
        auto name = field->getValue<String>(f_name);
        /// A default is a value, which is the same for a `LowCardinality` field.
        auto type = processor.getFieldType(field, f_type, field->getValue<bool>(f_required), LowCardinalityFieldIds{});
        /// The dot-joined name of a field of a struct can be the name of a column: each of the two keeps its default.
        if (auto value = getIcebergInitialDefault(field, type))
            result[name].push_back(
                ColumnMapper::IcebergInitialDefault{std::move(*value), type, field->getValue<Int64>(f_id), /*is_column=*/ true});
        collectInitialDefaults(field->get(f_type), type, name, result);
    }
    return result;
}

ColumnMapperPtr IcebergSchemaProcessor::getColumnMapperById(Int32 id) const
{
    auto schema = getIcebergTableSchemaById(id);
    if (!schema)
        return nullptr;
    return createColumnMapper(schema);
}

/// The names of the columns that are the dot-joined names of fields of structs as well (a column `s.c` and the field `c` of a
/// struct `s`), and the paths of the fields of these columns (of a struct, or the element of a list, or the key and the value
/// of a map): they tell which of the two fields with one name has a field.
static std::pair<ColumnMapper::Paths, ColumnMapper::Paths> collectIcebergAmbiguousNames(Poco::JSON::Array::Ptr fields)
{
    /// The dot-joined name of a field in a column has a dot.
    bool has_column_with_dot = false;
    for (UInt32 i = 0; i < fields->size() && !has_column_with_dot; ++i)
        has_column_with_dot = fields->getObject(i)->getValue<String>(Iceberg::f_name).contains('.');
    if (!has_column_with_dot)
        return {};

    ColumnNameToFieldId fields_in_columns;
    for (UInt32 i = 0; i < fields->size(); ++i)
    {
        auto field = fields->getObject(i);
        if (field->isObject(Iceberg::f_type))
            traverseComplexType(
                field->getObject(Iceberg::f_type), fields_in_columns, field->getValue<String>(Iceberg::f_name), /*struct_paths=*/ nullptr);
    }

    ColumnMapper::Paths ambiguous_names;
    ColumnMapper::Paths fields_of_ambiguous_columns;
    for (UInt32 i = 0; i < fields->size(); ++i)
    {
        auto field = fields->getObject(i);
        auto name = field->getValue<String>(Iceberg::f_name);
        if (!fields_in_columns.contains(name))
            continue;
        if (field->isObject(Iceberg::f_type))
        {
            auto type = field->getObject(Iceberg::f_type);
            auto type_name = type->getValue<String>(Iceberg::f_type);
            if (type_name == Iceberg::f_struct)
            {
                auto struct_fields = type->getArray(Iceberg::f_fields);
                for (UInt32 j = 0; j < struct_fields->size(); ++j)
                    fields_of_ambiguous_columns.insert(
                        Nested::concatenateName(name, struct_fields->getObject(j)->getValue<String>(Iceberg::f_name)));
            }
            else if (type_name == Iceberg::f_list)
                fields_of_ambiguous_columns.insert(Nested::concatenateName(name, "element"));
            else if (type_name == Iceberg::f_map)
            {
                fields_of_ambiguous_columns.insert(Nested::concatenateName(name, "key"));
                fields_of_ambiguous_columns.insert(Nested::concatenateName(name, "value"));
            }
        }
        ambiguous_names.insert(std::move(name));
    }
    return {std::move(ambiguous_names), std::move(fields_of_ambiguous_columns)};
}

ColumnMapperPtr createColumnMapperFromFields(Poco::JSON::Array::Ptr fields)
{
    auto column_mapper = std::make_shared<ColumnMapper>();
    ColumnMapper::StructPaths struct_paths;
    column_mapper->setStorageColumnEncoding(IcebergSchemaProcessor::traverseSchema(fields, &struct_paths));
    column_mapper->setIcebergStructPaths(std::move(struct_paths));
    column_mapper->setIcebergStringPaths(IcebergSchemaProcessor::collectIcebergStringPaths(fields));
    column_mapper->setIcebergOptionalPaths(IcebergSchemaProcessor::collectIcebergOptionalPaths(fields));
    column_mapper->setIcebergTimeFieldIds(IcebergSchemaProcessor::collectIcebergTimeFieldIds(fields));
    auto [ambiguous_names, fields_of_ambiguous_columns] = collectIcebergAmbiguousNames(fields);
    column_mapper->setIcebergInitialDefaults(
        IcebergSchemaProcessor::collectIcebergInitialDefaults(fields), std::move(ambiguous_names), std::move(fields_of_ambiguous_columns));
    column_mapper->setIcebergSchema();
    return column_mapper;
}

ColumnMapperPtr createColumnMapper(Poco::JSON::Object::Ptr schema_object)
{
    return createColumnMapperFromFields(schema_object->getArray(Iceberg::f_fields));
}

}
}
