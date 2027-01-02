#include <algorithm>
#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <variant>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSet.h>
#include <Columns/IColumn.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <Core/Settings.h>
#include <Core/TypeId.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Utils.h>
#include <DataTypes/TimezoneMixin.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Storages/Elasticsearch/ElasticsearchFieldCatalog.h>
#include <Storages/Elasticsearch/ElasticsearchFilterTranslator.h>
#include <Storages/Elasticsearch/ElasticsearchSubcolumnPath.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/intExp10.h>
#include <Common/typeid_cast.h>
#include <Poco/Dynamic/Var.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <base/defines.h>
#include <base/types.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool json_type_escape_dots_in_keys;
    extern const SettingsUInt64 elasticsearch_pushdown_max_terms;
}

namespace
{

struct TranslatedConjunct
{
    enum class Status
    {
        NotAvailable = 0,
        Exact = 1,
        Superset = 2,
    };

    Poco::JSON::Object::Ptr translation = nullptr;
    Status status{};
};

Poco::JSON::Object::Ptr makeObject(const String & key, const Poco::Dynamic::Var & value)
{
    Poco::JSON::Object::Ptr object = new Poco::JSON::Object;
    object->set(key, value);
    return object;
}

Poco::JSON::Object::Ptr makeShouldQuery(const Poco::JSON::Array::Ptr & conditions)
{
    Poco::JSON::Object::Ptr bool_query = new Poco::JSON::Object;
    bool_query->set("should", conditions);
    bool_query->set("minimum_should_match", 1);
    return makeObject("bool", bool_query);
}

TranslatedConjunct translate(
    const ActionsDAG::Node * node, const ElasticsearchFieldCatalog & catalog, const NamesAndTypesList & requested_columns, const ContextPtr & context);

TranslatedConjunct translateAnd(
    const ActionsDAG::Node * node, const ElasticsearchFieldCatalog & catalog, const NamesAndTypesList & requested_columns, const ContextPtr & context)
{
    auto status = TranslatedConjunct::Status::NotAvailable;
    bool has_skipped_child = false;
    Poco::JSON::Array::Ptr conditions = new Poco::JSON::Array;

    for (const auto * child : node->children)
    {
        auto translated_child = translate(child, catalog, requested_columns, context);

        if (translated_child.status == TranslatedConjunct::Status::NotAvailable)
        {
            has_skipped_child = true;
            continue;
        }

        status = std::max(status, translated_child.status);
        conditions->add(translated_child.translation);
    }

    if (conditions->size() == 0)
        return {.status = TranslatedConjunct::Status::NotAvailable};

    if (has_skipped_child)
        status = TranslatedConjunct::Status::Superset;

    if (conditions->size() == 1)
        return {.translation = conditions->getObject(0), .status = status};

    return {.translation = makeObject("bool", makeObject("filter", conditions)), .status = status};
}

TranslatedConjunct translateOr(
    const ActionsDAG::Node * node, const ElasticsearchFieldCatalog & catalog, const NamesAndTypesList & requested_columns, const ContextPtr & context)
{
    auto status = TranslatedConjunct::Status::NotAvailable;
    Poco::JSON::Array::Ptr conditions = new Poco::JSON::Array;

    for (const auto * child : node->children)
    {
        auto translated_child = translate(child, catalog, requested_columns, context);

        if (translated_child.status == TranslatedConjunct::Status::NotAvailable)
            return {.status = TranslatedConjunct::Status::NotAvailable};

        status = std::max(status, translated_child.status);
        conditions->add(translated_child.translation);
    }

    if (conditions->size() == 1)
        return {.translation = conditions->getObject(0), .status = status};

    return {.translation = makeShouldQuery(conditions), .status = status};
}

enum class CompareOp
{
    Equal = 0,
    Less = 1,
    Greater = 2,
    LessOrEqual = 3,
    GreaterOrEqual = 4,
};

std::optional<CompareOp> comparisonOperatorFromFunctionName(std::string_view name)
{
    if (name == "equals")
        return CompareOp::Equal;
    if (name == "less")
        return CompareOp::Less;
    if (name == "greater")
        return CompareOp::Greater;
    if (name == "lessOrEquals")
        return CompareOp::LessOrEqual;
    if (name == "greaterOrEquals")
        return CompareOp::GreaterOrEqual;
    return std::nullopt;
}

CompareOp mirrorComparisonOperator(CompareOp op)
{
    switch (op)
    {
        case CompareOp::Equal: return CompareOp::Equal;
        case CompareOp::Less: return CompareOp::Greater;
        case CompareOp::Greater: return CompareOp::Less;
        case CompareOp::LessOrEqual: return CompareOp::GreaterOrEqual;
        case CompareOp::GreaterOrEqual: return CompareOp::LessOrEqual;
    }
}

struct ComparisonAtom
{
    CompareOp op{};
    ColumnWithTypeAndName constant;
};

struct InSetAtom
{
    ColumnWithTypeAndName values;
};

struct IsNotNullAtom {};

struct FieldRef
{
    String source_path;
    DataTypePtr type;
    bool missing_is_default;
    bool read_without_conversion;
    bool read_from_dynamic;
    bool is_metadata = false;
};

using Predicate = std::variant<ComparisonAtom, InSetAtom, IsNotNullAtom>;

struct CanonicalAtom
{
    FieldRef ref_field;
    Predicate predicate;
};

std::optional<FieldRef> resolveField(const ActionsDAG::Node * node, const NamesAndTypesList & requested_columns, bool escape_dots_in_keys)
{
    const ActionsDAG::Node * input = nullptr;

    if (node->type == ActionsDAG::ActionType::FUNCTION)
    {
        auto function_name = node->function_base->getName();
        if (function_name != "CAST" && function_name != "_CAST")
            return std::nullopt;

        if (node->children.size() != 2)
            return std::nullopt;

        input = node->children[0]->getWithoutAlias();
    }
    else if (node->type == ActionsDAG::ActionType::INPUT)
        input = node;
    else
        return std::nullopt;

    if (input->type != ActionsDAG::ActionType::INPUT)
        return std::nullopt;

    if (input->result_name == "_id" || input->result_name == "_index")
    {
        if (!isString(removeLowCardinalityAndNullable(node->result_type)))
            return std::nullopt;

        return FieldRef{.source_path = input->result_name, .type = make_intrusive<DataTypeString>(), .missing_is_default = false, .read_without_conversion = true, .read_from_dynamic = false, .is_metadata = true};
    }

    if (isDynamic(removeNullable(node->result_type)))
        return std::nullopt;

    auto name_and_type = requested_columns.tryGetByName(input->result_name);

    if (!name_and_type || !name_and_type->isSubcolumn() || !isObject(name_and_type->getTypeInStorage()))
        return std::nullopt;

    auto source_path = tryGetElasticsearchFilterPath(*name_and_type, escape_dots_in_keys);
    if (!source_path)
        return std::nullopt;

    auto can_be_null = [](const DataTypePtr & type) { return isDynamic(type) || isNullableOrLowCardinalityNullable(type); };
    bool missing_field_gives_null = can_be_null(input->result_type) && can_be_null(node->result_type);

    auto type = removeLowCardinalityAndNullable(node->result_type);
    if (source_path->kind == ElasticsearchSubcolumnPath::Kind::Path && !isDynamic(input->result_type)
        && removeLowCardinalityAndNullable(input->result_type)->getName() != type->getName())
        return std::nullopt;

    bool read_without_conversion = source_path->kind == ElasticsearchSubcolumnPath::Kind::TypedSubcolumn
        && removeLowCardinalityAndNullable(input->result_type)->equals(*type);
    bool read_from_dynamic = source_path->kind == ElasticsearchSubcolumnPath::Kind::TypedSubcolumn
        || isDynamic(input->result_type);

    return FieldRef{
        .source_path = std::move(source_path->path),
        .type = std::move(type),
        .missing_is_default = !missing_field_gives_null,
        .read_without_conversion = read_without_conversion,
        .read_from_dynamic = read_from_dynamic};
}

std::optional<CanonicalAtom> parseAtom(const ActionsDAG::Node * node, const NamesAndTypesList & requested_columns, const ContextPtr & context)
{
    const ActionsDAG::Node * field_node = nullptr;
    Predicate  predicate;
    const auto & function_name = node->function_base->getName();

    if (auto op = comparisonOperatorFromFunctionName(function_name))
    {
        if (node->children.size() != 2)
            return std::nullopt;

        const auto * right_node = node->children[1]->getWithoutAlias();
        const auto * left_node = node->children[0]->getWithoutAlias();

        ColumnPtr constant;
        DataTypePtr type;
        if (right_node && right_node->type == ActionsDAG::ActionType::COLUMN && right_node->column)
        {
            constant = right_node->column->getDataColumnPtr();
            type = right_node->result_type;
            field_node = left_node;
        }
        else if (left_node && left_node->type == ActionsDAG::ActionType::COLUMN && left_node->column)
        {
            op = mirrorComparisonOperator(*op);
            constant = left_node->column->getDataColumnPtr();
            type = left_node->result_type;
            field_node = right_node;
        }
        else
            return std::nullopt;

        predicate = ComparisonAtom{.op = *op, .constant = ColumnWithTypeAndName(constant, type, "")};
    }
    else if (function_name == "empty")
    {
        if (node->children.size() != 1)
            return std::nullopt;

        const auto * argument = node->children[0]->getWithoutAlias();

        if (!argument)
            return std::nullopt;

        auto type = argument->result_type;
        if (!isString(removeLowCardinalityAndNullable(type)))
            return std::nullopt;

        field_node = argument;

        auto string_type = make_intrusive<DataTypeString>();
        ColumnWithTypeAndName constant_empty_string(string_type->createColumnConst(1, Field(String())), string_type, "");
        predicate = ComparisonAtom{.op = CompareOp::Equal, .constant = constant_empty_string};
    }
    else if (function_name == "in" || function_name == "globalIn")
    {
        if (node->children.size() != 2)
            return std::nullopt;

        const auto * set_child = node->children[1]->getWithoutAlias();
        if (!set_child || !set_child->column)
            return std::nullopt;

        const auto * set_column = typeid_cast<const ColumnSet *>(&set_child->column->getDataColumn());

        if (!set_column)
            return std::nullopt;

        const auto & set_data = set_column->getData();

        if (!typeid_cast<const FutureSetFromTuple *>(set_data.get()))
            return std::nullopt;

        auto set = set_data->buildOrderedSetInplace(context);

        if (!set || !set->hasExplicitSetElements())
            return std::nullopt;

        auto columns_of_set = set->getSetElements();
        const auto & types_of_set = set->getElementsTypes();

        if (columns_of_set.size() != 1 || types_of_set.size() != 1)
            return std::nullopt;

        field_node = node->children[0]->getWithoutAlias();

        if (!field_node)
            return std::nullopt;

        predicate = InSetAtom{.values = ColumnWithTypeAndName(columns_of_set.front(), types_of_set.front(), "") };
    }
    else if (function_name == "isNotNull")
    {
        if (node->children.size() != 1)
            return std::nullopt;

        field_node = node->children[0]->getWithoutAlias();

        if (!field_node)
            return std::nullopt;

        predicate = IsNotNullAtom{};
    }
    else
        return std::nullopt;

    auto field_ref = resolveField(field_node, requested_columns, context->getSettingsRef()[Setting::json_type_escape_dots_in_keys]);

    if (!field_ref)
        return std::nullopt;

    return CanonicalAtom{.ref_field = std::move(*field_ref), .predicate = std::move(predicate) };
}

enum class ValueKind { Integer, String, Bool, Date };

constexpr std::array<std::pair<std::string_view, ValueKind>, 7> es_type_lookup_table
{
    std::make_pair("long", ValueKind::Integer),
    std::make_pair("integer", ValueKind::Integer),
    std::make_pair("short", ValueKind::Integer),
    std::make_pair("byte", ValueKind::Integer),
    std::make_pair("keyword", ValueKind::String),
    std::make_pair("boolean", ValueKind::Bool),
    std::make_pair("date", ValueKind::Date),
};

DataTypePtr elasticsearchIntegerType(std::string_view es_type)
{
    if (es_type == "byte")
        return make_intrusive<DataTypeInt8>();
    if (es_type == "short")
        return make_intrusive<DataTypeInt16>();
    if (es_type == "integer")
        return make_intrusive<DataTypeInt32>();
    return make_intrusive<DataTypeInt64>();
}

bool isUTC(const DateLUTImpl & time_zone)
{
    return time_zone.getTimeZone() == "UTC" || time_zone.getTimeZone() == "Etc/UTC";
}

std::optional<ValueKind> getCompatibleValueKind(const DataTypePtr & ch_type, const String & es_type, const Predicate & predicate)
{
    ValueKind ch_value_kind = ValueKind::Integer;

    switch (ch_type->getTypeId())
    {
        case TypeIndex::Int8:
        case TypeIndex::Int16:
        case TypeIndex::Int32:
        case TypeIndex::Int64:
        {
            ch_value_kind = ValueKind::Integer;
            break;
        }
        case TypeIndex::UInt8:
        {
            if (!isBool(ch_type))
                return std::nullopt;
            ch_value_kind = ValueKind::Bool;
            break;
        }
        case TypeIndex::String:
        {
            ch_value_kind = ValueKind::String;
            break;
        }
        case TypeIndex::Date:
        case TypeIndex::Date32:
        {
            ch_value_kind = ValueKind::Date;
            break;
        }
        case TypeIndex::DateTime:
        {
            const auto & date_time_type = assert_cast<const DataTypeDateTime &>(*ch_type);
            if (!isUTC(date_time_type.getTimeZone()))
                return std::nullopt;
            ch_value_kind = ValueKind::Date;
            break;
        }
        case TypeIndex::DateTime64:
        {
            const auto & date_time_type64 = assert_cast<const DataTypeDateTime64 &>(*ch_type);
            if (!isUTC(date_time_type64.getTimeZone()) || date_time_type64.getScale() > 3)
                return std::nullopt;
            ch_value_kind = ValueKind::Date;
            break;
        }
        default:
            return std::nullopt;
    }

    auto it = std::ranges::find_if(es_type_lookup_table, [&](const auto & entry) { return entry.first == es_type; });

    if (it == es_type_lookup_table.end() || it->second != ch_value_kind)
        return std::nullopt;

    if (ch_value_kind == ValueKind::Integer && !canBeSafelyCast(elasticsearchIntegerType(es_type), ch_type))
        return std::nullopt;

    const auto * comparison = std::get_if<ComparisonAtom>(&predicate);
    if (comparison && comparison->op != CompareOp::Equal
        && (ch_value_kind == ValueKind::String || ch_value_kind == ValueKind::Bool))
            return std::nullopt;

    return ch_value_kind;
}

Poco::JSON::Object::Ptr wrapWithIgnored(const Poco::JSON::Object::Ptr & query, const String & query_path)
{
    Poco::JSON::Array::Ptr should = new Poco::JSON::Array;
    should->add(query);
    should->add(makeObject("term", makeObject("_ignored", query_path)));
    return makeShouldQuery(should);
}

/// ClickHouse converts a non-string JSON value to `String` by its own rules (`5.0` -> `'5'`),
/// but `keyword` keeps the original JSON text (`"5.0"`). Such text starts with one of these characters.
bool anyValueCanBeConvertedFromNonString(const IColumn & values)
{
    for (size_t i = 0; i < values.size(); ++i)
    {
        std::string_view value = values.getDataAt(i);
        if (!value.empty() && (isNumericASCII(value.front()) || std::string_view("-+.[{(").contains(value.front())))
            return true;
    }
    return false;
}

const ColumnWithTypeAndName * tryGetPredicateValues(const Predicate & predicate, UInt64 max_terms)
{
    const auto * comparison = std::get_if<ComparisonAtom>(&predicate);
    const ColumnWithTypeAndName & values = comparison ? comparison->constant : std::get<InSetAtom>(predicate).values;
    if (values.column->size() > max_terms)
        return nullptr;
    return &values;
}

ColumnPtr castValuesAccurate(const ColumnWithTypeAndName & values, const DataTypePtr & type)
{
    auto converted_to_full_column = ColumnWithTypeAndName(values.column->convertToFullColumnIfConst(), values.type, "");
    auto converted = castColumnAccurateOrNull(converted_to_full_column, type);

    const auto & nullable = assert_cast<const ColumnNullable &>(*converted);
    for (size_t i = 0; i < nullable.size(); ++i)
        if (nullable.isNullAt(i))
            return nullptr;

    auto result = nullable.getNestedColumnPtr();
    if (isInteger(type))
    {
        auto restored = castColumn({result, type, ""}, values.type);
        for (size_t i = 0; i < result->size(); ++i)
            if (restored->compareAt(i, i, *converted_to_full_column.column, 1) != 0)
                return nullptr;
    }
    return result;
}

bool wouldLoseDocumentsWithMissingField(const IColumn & converted, const DataTypePtr & type, const Predicate & predicate)
{
    const auto * comparison = std::get_if<ComparisonAtom>(&predicate);
    CompareOp op = comparison ? comparison->op : CompareOp::Equal;
    auto default_value = type->getDefault();

    auto document_without_a_field_would_be_in_clickhouse_output = [&](const Field & value) -> bool
    {
        switch (op)
        {
            case CompareOp::Equal:          return default_value == value;
            case CompareOp::Less:           return default_value < value;
            case CompareOp::Greater:        return default_value > value;
            case CompareOp::LessOrEqual:    return default_value <= value;
            case CompareOp::GreaterOrEqual: return default_value >= value;
        }
    };

    for (size_t i = 0; i < converted.size(); ++i)
    {
        auto constant = converted[i];

        if (document_without_a_field_would_be_in_clickhouse_output(constant))
            return true;
    }
    return false;
}

bool fitsElasticsearchIntegerType(Int64 value, std::string_view es_type)
{
    if (es_type == "byte")
        return value >= std::numeric_limits<Int8>::min() && value <= std::numeric_limits<Int8>::max();
    if (es_type == "short")
        return value >= std::numeric_limits<Int16>::min() && value <= std::numeric_limits<Int16>::max();
    if (es_type == "integer")
        return value >= std::numeric_limits<Int32>::min() && value <= std::numeric_limits<Int32>::max();
    return es_type == "long";
}

Int64 dateUnitMillis(const IDataType & type)
{
    switch (type.getTypeId())
    {
        case TypeIndex::Date:
        case TypeIndex::Date32:
            return 86'400'000;
        case TypeIndex::DateTime:
            return 1'000;
        case TypeIndex::DateTime64:
            return static_cast<Int64>(intExp10(3 - assert_cast<const DataTypeDateTime64 &>(type).getScale()));
        default:
            UNREACHABLE();
    }
}

std::optional<VectorWithMemoryTracking<Poco::Dynamic::Var>> encodeToElasticsearchValues(
    const IColumn & converted, const DataTypePtr & type, ValueKind kind, const ElasticsearchFieldInfo & field_info)
{
    VectorWithMemoryTracking<Poco::Dynamic::Var> encoded;
    encoded.reserve(converted.size());

    for (size_t i = 0; i < converted.size(); ++i)
    {
        switch (kind)
        {
            case ValueKind::Integer:
            {
                Int64 value = converted.getInt(i);
                if (!fitsElasticsearchIntegerType(value, field_info.es_type))
                    return std::nullopt;
                encoded.emplace_back(value);
                break;
            }
            case ValueKind::String:
            {
                std::string_view value = converted.getDataAt(i);
                if (field_info.ignore_above && value.size() > *field_info.ignore_above)
                    return std::nullopt;
                encoded.emplace_back(String(value));
                break;
            }
            case ValueKind::Bool:
            {
                encoded.emplace_back(converted.getBool(i));
                break;
            }
            case ValueKind::Date:
            {
                encoded.emplace_back(converted.getInt(i) * dateUnitMillis(*type));
                break;
            }
        }
    }

    return encoded;
}

const char * rangeKey(CompareOp op)
{
    switch (op)
    {
        case CompareOp::Less:
            return "lt";
        case CompareOp::LessOrEqual:
            return "lte";
        case CompareOp::Greater:
            return "gt";
        case CompareOp::GreaterOrEqual:
            return "gte";
        case CompareOp::Equal:
            UNREACHABLE();
    }
}

Poco::JSON::Object::Ptr makeTermQuery(const Poco::Dynamic::Var & value, const String & es_query_path)
{
    return makeObject("term", makeObject(es_query_path, value));
}

Poco::JSON::Object::Ptr makeTermsQuery(const VectorWithMemoryTracking<Poco::Dynamic::Var> & values, const String & es_query_path)
{
    Poco::JSON::Array::Ptr array = new Poco::JSON::Array;
    for (const auto & value : values)
        array->add(value);
    return makeObject("terms", makeObject(es_query_path, array));
}

Poco::JSON::Object::Ptr makeRangeQuery(const Poco::JSON::Object::Ptr & bounds, const String & es_query_path)
{
    return makeObject("range", makeObject(es_query_path, bounds));
}

Poco::JSON::Object::Ptr makeDateRangeQuery(std::optional<Int64> gte, std::optional<Int64> lte, const String & es_query_path)
{
    Poco::JSON::Object::Ptr bounds = new Poco::JSON::Object;
    if (gte)
        bounds->set("gte", *gte);
    if (lte)
        bounds->set("lte", *lte);
    bounds->set("format", String("epoch_millis"));
    return makeRangeQuery(bounds, es_query_path);
}

Poco::JSON::Object::Ptr buildValueQuery(const Predicate & predicate, const VectorWithMemoryTracking<Poco::Dynamic::Var> & values, const String & es_query_path)
{
    const auto * comparison = std::get_if<ComparisonAtom>(&predicate);
    Poco::JSON::Object::Ptr query;
    if (comparison)
    {
        if (comparison->op == CompareOp::Equal)
            query = makeTermQuery(values.front(), es_query_path);
        else
            query = makeRangeQuery(makeObject(rangeKey(comparison->op), values.front()), es_query_path);
    }
    else
    {
        if (values.size() == 1)
            query = makeTermQuery(values.front(), es_query_path);
        else
            query = makeTermsQuery(values, es_query_path);
    }

    return query;
}

Poco::JSON::Object::Ptr buildDateQuery(
    const Predicate & predicate, const VectorWithMemoryTracking<Poco::Dynamic::Var> & values, const IDataType & type, const String & es_query_path)
{
    /// See "Date precision" in the comment to `translateFilter`.
    const Int64 unit = dateUnitMillis(type);
    const auto * comparison = std::get_if<ComparisonAtom>(&predicate);

    if (!comparison || comparison->op == CompareOp::Equal)
    {
        if (values.size() == 1)
        {
            Int64 value = values.front().extract<Int64>();
            return makeDateRangeQuery(value - unit, value + unit, es_query_path);
        }

        Poco::JSON::Array::Ptr conditions = new Poco::JSON::Array;
        for (const auto & encoded : values)
        {
            Int64 value = encoded.extract<Int64>();
            conditions->add(makeDateRangeQuery(value - unit, value + unit, es_query_path));
        }
        return makeShouldQuery(conditions);
    }

    Int64 value = values.front().extract<Int64>();
    if (comparison->op == CompareOp::Less || comparison->op == CompareOp::LessOrEqual)
        return makeDateRangeQuery({}, value + unit, es_query_path);
    return makeDateRangeQuery(value - unit, {}, es_query_path);
}

Poco::JSON::Object::Ptr buildQuery(
    const Predicate & predicate, ValueKind kind, const VectorWithMemoryTracking<Poco::Dynamic::Var> & values, const String & es_query_path, const DataTypePtr & type)
{
    if (kind == ValueKind::Date)
        return buildDateQuery(predicate, values, *type, es_query_path);
    return buildValueQuery(predicate, values, es_query_path);
}

TranslatedConjunct translateMetadataFieldAtom(const FieldRef & field_ref, const Predicate & predicate, UInt64 max_terms)
{
    const auto * comparison = std::get_if<ComparisonAtom>(&predicate);
    if (std::holds_alternative<IsNotNullAtom>(predicate) || (comparison && comparison->op != CompareOp::Equal))
        return {.status = TranslatedConjunct::Status::NotAvailable};

    const auto * values = tryGetPredicateValues(predicate, max_terms);
    if (!values)
        return {.status = TranslatedConjunct::Status::NotAvailable};

    auto converted_values = castValuesAccurate(*values, field_ref.type);
    if (!converted_values)
        return {.status = TranslatedConjunct::Status::NotAvailable};

    VectorWithMemoryTracking<Poco::Dynamic::Var> encoded_values;
    encoded_values.reserve(converted_values->size());
    for (size_t i = 0; i < converted_values->size(); ++i)
        encoded_values.emplace_back(String(converted_values->getDataAt(i)));

    if (field_ref.source_path == "_id")
    {
        Poco::JSON::Array::Ptr ids = new Poco::JSON::Array;
        for (const auto & value : encoded_values)
            ids->add(value);
        return {.translation = makeObject("ids", makeObject("values", ids)), .status = TranslatedConjunct::Status::Superset};
    }

    if (encoded_values.size() == 1)
        return {.translation = makeTermQuery(encoded_values.front(), "_index"), .status = TranslatedConjunct::Status::Superset};
    return {.translation = makeTermsQuery(encoded_values, "_index"), .status = TranslatedConjunct::Status::Superset};
}

TranslatedConjunct translateAtom(const ActionsDAG::Node * node, const ElasticsearchFieldCatalog & catalog, const NamesAndTypesList & requested_columns, const ContextPtr & context)
{
    auto canonical_atom = parseAtom(node, requested_columns, context);
    if (!canonical_atom)
        return {.status = TranslatedConjunct::Status::NotAvailable};

    const UInt64 max_terms = context->getSettingsRef()[Setting::elasticsearch_pushdown_max_terms];
    const FieldRef & field_ref = canonical_atom->ref_field;
    if (field_ref.is_metadata)
        return translateMetadataFieldAtom(field_ref, canonical_atom->predicate, max_terms);

    auto it = catalog.find(field_ref.source_path);
    if (it == catalog.end())
        return {.status = TranslatedConjunct::Status::NotAvailable};

    const auto & es_field_info = it->second;
    const Predicate & predicate = canonical_atom->predicate;

    auto kind = getCompatibleValueKind(field_ref.type, es_field_info.es_type, predicate);
    if (!kind || (*kind == ValueKind::Date && !es_field_info.standard_date_format))
        return {.status = TranslatedConjunct::Status::NotAvailable};

    /// See "Time zone" and "Date range" in the comment to `translateFilter`.
    if (*kind == ValueKind::Date && field_ref.read_from_dynamic
        && (!isUTC(DateLUT::instance()) || (!isDateTime64(field_ref.type) && !isDate32(field_ref.type))))
        return {.status = TranslatedConjunct::Status::NotAvailable};

    Poco::JSON::Object::Ptr query;
    if (std::holds_alternative<IsNotNullAtom>(predicate))
    {
        /// See "Missing value", "Conversion" and "Unindexed value" in the comment to `translateFilter`.
        if (field_ref.missing_is_default || !field_ref.read_without_conversion || es_field_info.ignore_above.has_value())
            return {.status = TranslatedConjunct::Status::NotAvailable};

        query = makeObject("exists", makeObject("field", es_field_info.query_path));
    }
    else
    {
        const auto * values = tryGetPredicateValues(predicate, max_terms);
        if (!values)
            return {.status = TranslatedConjunct::Status::NotAvailable};

        auto converted_values = castValuesAccurate(*values, field_ref.type);

        if (!converted_values)
            return {.status = TranslatedConjunct::Status::NotAvailable};

        if (field_ref.missing_is_default && wouldLoseDocumentsWithMissingField(*converted_values, field_ref.type, predicate))
            return {.status = TranslatedConjunct::Status::NotAvailable};

        if (*kind == ValueKind::String && !field_ref.read_without_conversion && anyValueCanBeConvertedFromNonString(*converted_values))
            return {.status = TranslatedConjunct::Status::NotAvailable};

        auto encoded_values = encodeToElasticsearchValues(*converted_values, field_ref.type, *kind, es_field_info);

        if (!encoded_values)
            return {.status = TranslatedConjunct::Status::NotAvailable};

        query = buildQuery(predicate, *kind, *encoded_values, es_field_info.query_path, field_ref.type);
    }

    if (es_field_info.may_have_unindexed_values)
        query = wrapWithIgnored(query, es_field_info.query_path);

    return {.translation = query, .status = TranslatedConjunct::Status::Superset};
}

TranslatedConjunct translate(const ActionsDAG::Node * node, const ElasticsearchFieldCatalog & catalog, const NamesAndTypesList & requested_columns, const ContextPtr & context)
{
    node = node->getWithoutAlias();
    if (node->type != ActionsDAG::ActionType::FUNCTION)
        return {.status = TranslatedConjunct::Status::NotAvailable};

    auto name = node->function_base->getName();

    if (name == "not" || name == "indexHint")
        return {.status = TranslatedConjunct::Status::NotAvailable};

    if (name == "and")
        return translateAnd(node, catalog, requested_columns, context);

    if (name == "or")
        return translateOr(node, catalog, requested_columns, context);

    return translateAtom(node, catalog, requested_columns, context);
}

}

Poco::JSON::Object::Ptr translateFilter(
    const ActionsDAG & filter_actions_dag, const ElasticsearchFieldCatalog & catalog, const NamesAndTypesList & requested_columns, const ContextPtr & context)
{
    ActionsDAGWithInversionPushDown filter_with_pushed_negations(filter_actions_dag.getOutputs().front(), context, /* boolean_context */ true);
    if (!filter_with_pushed_negations.predicate)
        return nullptr;

    return translate(filter_with_pushed_negations.predicate, catalog, requested_columns, context).translation;
}
}
