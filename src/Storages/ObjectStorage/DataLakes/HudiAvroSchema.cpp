#include <Storages/ObjectStorage/DataLakes/HudiAvroSchema.h>

#if USE_AVRO && USE_PARQUET

#include <Formats/ReadSchemaUtils.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Processors/Formats/Impl/Parquet/ThriftUtil.h>
#include <base/scope_guard.h>
#include <Poco/JSON/Parser.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>

#include <algorithm>
#include <unordered_map>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

namespace parq = Parquet::parq;

/// The Parquet schema of an Avro schema as the Avro writer of Hudi writes it, except for a list: it gets the three levels
/// that the row writer of Hudi writes, in which an element can be NULL.
struct ParquetSchemaOfAvro
{
    /// Where the elements of a named type are in `elements`. A record has none while its fields are read.
    struct NamedType
    {
        size_t first_element = 0;
        size_t size = 0;
    };

    const String & table_path;
    std::vector<parq::SchemaElement> elements;
    /// The names of the elements and the full names of the named types.
    size_t bytes_of_names = 0;
    /// The records, enums and fixed types defined so far, by full name. A reference copies the elements of its type, so a
    /// name is bound once, where its type is defined.
    std::unordered_map<String, NamedType> named_types;
};

Exception unsupportedAvroType(const ParquetSchemaOfAvro & schema, const String & description)
{
    return Exception(ErrorCodes::NOT_IMPLEMENTED, "The schema of Hudi table {} has {}, which is not supported", schema.table_path, description);
}

/// Each reference to a named type copies the elements of this type with their names, and each named type keeps its full
/// name with its namespace: a schema of a few kilobytes whose records refer twice to one another asks for hundreds of
/// millions of elements, and for gigabytes of names when one name is long. The schema counts a name here before it keeps
/// a copy of it.
void countName(ParquetSchemaOfAvro & schema, const String & name)
{
    static constexpr size_t max_bytes_of_names = 10000000;
    if (schema.bytes_of_names + name.size() > max_bytes_of_names)
        throw unsupportedAvroType(schema, fmt::format("more than {} bytes of names", max_bytes_of_names));
    schema.bytes_of_names += name.size();
}

/// Every element is added here.
parq::SchemaElement & addElement(
    ParquetSchemaOfAvro & schema, const String & name, parq::FieldRepetitionType::type repetition, parq::SchemaElement element = {})
{
    static constexpr size_t max_elements = 100000;
    if (schema.elements.size() >= max_elements)
        throw unsupportedAvroType(schema, fmt::format("more than {} elements", max_elements));
    countName(schema, name);

    element.__set_name(name);
    element.__set_repetition_type(repetition);
    return schema.elements.emplace_back(std::move(element));
}

/// A copy of an element without its name: `addElement` gives it a name once the limits are checked.
parq::SchemaElement withoutName(parq::SchemaElement & element)
{
    auto name = std::exchange(element.name, {});
    SCOPE_EXIT(element.name = std::move(name));
    return element;
}

/// Every named type is bound to its full name here.
ParquetSchemaOfAvro::NamedType & namedType(ParquetSchemaOfAvro & schema, const String & full_name)
{
    if (!schema.named_types.contains(full_name))
        countName(schema, full_name);
    return schema.named_types[full_name];
}

String fullNameOfAvroType(const Poco::JSON::Object::Ptr & definition, const String & enclosing_namespace)
{
    auto name = definition->getValue<String>("name");
    if (name.contains('.'))
        return name;
    const auto name_space = definition->optValue<String>("namespace", enclosing_namespace);
    return name_space.empty() ? name : name_space + "." + name;
}

String namespaceOfAvroType(const String & full_name)
{
    const auto dot = full_name.rfind('.');
    return dot == String::npos ? String() : full_name.substr(0, dot);
}

parq::TimeUnit millis()
{
    parq::TimeUnit unit;
    unit.__set_MILLIS({});
    return unit;
}

parq::TimeUnit micros()
{
    parq::TimeUnit unit;
    unit.__set_MICROS({});
    return unit;
}

parq::LogicalType timeAnnotation(const parq::TimeUnit & unit)
{
    parq::TimeType time_of_day;
    time_of_day.__set_isAdjustedToUTC(true);
    time_of_day.__set_unit(unit);
    parq::LogicalType annotation;
    annotation.__set_TIME(time_of_day);
    return annotation;
}

parq::LogicalType timestampAnnotation(const parq::TimeUnit & unit, bool is_adjusted_to_utc)
{
    parq::TimestampType timestamp;
    timestamp.__set_isAdjustedToUTC(is_adjusted_to_utc);
    timestamp.__set_unit(unit);
    parq::LogicalType annotation;
    annotation.__set_TIMESTAMP(timestamp);
    return annotation;
}

/// The annotation that parquet-avro writes for an Avro type and its logical type. Nothing if it writes none.
std::optional<parq::LogicalType>
annotationOfAvroType(const ParquetSchemaOfAvro & schema, const String & type, const Poco::JSON::Object::Ptr & definition)
{
    struct Timestamp
    {
        std::string_view logical_type;
        parq::TimeUnit (*unit)();
        bool is_adjusted_to_utc;
    };
    static constexpr Timestamp timestamps[] = {
        {"timestamp-millis", millis, true},
        {"timestamp-micros", micros, true},
        {"local-timestamp-millis", millis, false},
        {"local-timestamp-micros", micros, false},
    };

    parq::LogicalType annotation;
    if (type == "string")
    {
        annotation.__set_STRING({});
        return annotation;
    }
    if (type == "enum")
    {
        annotation.__set_ENUM({});
        return annotation;
    }
    if (!definition)
        return std::nullopt;

    const auto logical_type = definition->optValue<String>("logicalType", "");
    if (logical_type == "decimal" && (type == "bytes" || type == "fixed"))
    {
        parq::DecimalType decimal;
        decimal.__set_precision(definition->getValue<Int32>("precision"));
        decimal.__set_scale(definition->optValue<Int32>("scale", 0));
        annotation.__set_DECIMAL(decimal);
        return annotation;
    }
    if (logical_type == "uuid" && type == "fixed" && definition->getValue<Int32>("size") == 16)
    {
        annotation.__set_UUID({});
        return annotation;
    }
    if (logical_type == "date" && type == "int")
    {
        annotation.__set_DATE({});
        return annotation;
    }
    if (logical_type == "time-millis" && type == "int")
        return timeAnnotation(millis());
    if (logical_type == "time-micros" && type == "long")
        return timeAnnotation(micros());
    for (const auto & timestamp : timestamps)
        if (logical_type == timestamp.logical_type && type == "long")
            return timestampAnnotation(timestamp.unit(), timestamp.is_adjusted_to_utc);
    /// The Avro writer of Hudi 1.2.0 writes no such column, so nothing tells which annotation a base file would have.
    if ((logical_type == "timestamp-nanos" || logical_type == "local-timestamp-nanos") && type == "long")
        throw unsupportedAvroType(schema, fmt::format("the logical type '{}'", logical_type));
    /// Avro ignores a logical type that it does not know and reads the type under it.
    return std::nullopt;
}

void addAvroType(
    ParquetSchemaOfAvro & schema,
    const Poco::Dynamic::Var & type,
    const String & name,
    parq::FieldRepetitionType::type repetition,
    const String & enclosing_namespace);

/// `null` is written as a name or as an object.
bool isAvroNull(const Poco::Dynamic::Var & type)
{
    if (type.isString())
        return type.extract<String>() == "null";
    if (type.type() != typeid(Poco::JSON::Object::Ptr))
        return false;
    const auto inner_type = type.extract<Poco::JSON::Object::Ptr>()->get("type");
    return inner_type.isString() && inner_type.extract<String>() == "null";
}

void addAvroRecord(
    ParquetSchemaOfAvro & schema,
    const Poco::JSON::Object::Ptr & definition,
    const String & name,
    parq::FieldRepetitionType::type repetition,
    const String & enclosing_namespace)
{
    const auto full_name = fullNameOfAvroType(definition, enclosing_namespace);
    const auto fields = definition->getArray("fields");
    if (!fields)
        throw unsupportedAvroType(schema, "a record without fields");

    /// Hudi's Avro writer skips record fields of type `null`.
    const auto is_written
        = [](const Poco::Dynamic::Var & field) { return !isAvroNull(field.extract<Poco::JSON::Object::Ptr>()->get("type")); };
    const auto first_element = schema.elements.size();
    namedType(schema, full_name) = {};
    addElement(schema, name, repetition).__set_num_children(static_cast<Int32>(std::ranges::count_if(*fields, is_written)));
    for (const auto & field : *fields)
    {
        if (!is_written(field))
            continue;
        const auto & field_definition = field.extract<Poco::JSON::Object::Ptr>();
        addAvroType(
            schema,
            field_definition->get("type"),
            field_definition->getValue<String>("name"),
            parq::FieldRepetitionType::REQUIRED,
            namespaceOfAvroType(full_name));
    }
    namedType(schema, full_name) = {first_element, schema.elements.size() - first_element};
}

void addAvroArray(
    ParquetSchemaOfAvro & schema,
    const Poco::JSON::Object::Ptr & definition,
    const String & name,
    parq::FieldRepetitionType::type repetition,
    const String & enclosing_namespace)
{
    parq::LogicalType annotation;
    annotation.__set_LIST({});
    auto & list = addElement(schema, name, repetition);
    list.__set_num_children(1);
    list.__set_logicalType(annotation);
    addElement(schema, "list", parq::FieldRepetitionType::REPEATED).__set_num_children(1);
    addAvroType(schema, definition->get("items"), "element", parq::FieldRepetitionType::REQUIRED, enclosing_namespace);
}

void addAvroMap(
    ParquetSchemaOfAvro & schema,
    const Poco::JSON::Object::Ptr & definition,
    const String & name,
    parq::FieldRepetitionType::type repetition,
    const String & enclosing_namespace)
{
    parq::LogicalType annotation;
    annotation.__set_MAP({});
    auto & map = addElement(schema, name, repetition);
    map.__set_num_children(1);
    map.__set_logicalType(annotation);
    addElement(schema, "key_value", parq::FieldRepetitionType::REPEATED).__set_num_children(2);
    addAvroType(schema, Poco::Dynamic::Var(String("string")), "key", parq::FieldRepetitionType::REQUIRED, enclosing_namespace);
    addAvroType(schema, definition->get("values"), "value", parq::FieldRepetitionType::REQUIRED, enclosing_namespace);
}

/// A union of one type and `null` is this type, optional.
void addAvroUnion(
    ParquetSchemaOfAvro & schema,
    const Poco::JSON::Array::Ptr & branches,
    const String & name,
    parq::FieldRepetitionType::type repetition,
    const String & enclosing_namespace)
{
    std::vector<Poco::Dynamic::Var> types;
    for (const auto & branch : *branches)
        if (!isAvroNull(branch))
            types.push_back(branch);
    if (types.size() != 1)
        throw unsupportedAvroType(schema, fmt::format("a union of {} types", types.size()));

    const bool has_null = types.size() != branches->size();
    if (has_null)
    {
        addAvroType(schema, types.front(), name, parq::FieldRepetitionType::OPTIONAL, enclosing_namespace);
        return;
    }
    /// The Avro writer of Hudi writes a union of one type without `null` as a group that has this type as an optional `member0`.
    addElement(schema, name, repetition).__set_num_children(1);
    addAvroType(schema, types.front(), "member0", parq::FieldRepetitionType::OPTIONAL, enclosing_namespace);
}

void addAvroPrimitive(
    ParquetSchemaOfAvro & schema,
    const String & type,
    parq::Type::type physical_type,
    const Poco::JSON::Object::Ptr & definition,
    const String & name,
    parq::FieldRepetitionType::type repetition)
{
    auto & element = addElement(schema, name, repetition);
    element.__set_type(physical_type);
    if (type == "fixed")
        element.__set_type_length(definition->getValue<Int32>("size"));
    if (auto annotation = annotationOfAvroType(schema, type, definition))
        element.__set_logicalType(*annotation);
}

void addAvroEnum(
    ParquetSchemaOfAvro & schema,
    const Poco::JSON::Object::Ptr & definition,
    const String & name,
    parq::FieldRepetitionType::type repetition,
    const String & enclosing_namespace)
{
    addAvroPrimitive(schema, "enum", parq::Type::BYTE_ARRAY, definition, name, repetition);
    namedType(schema, fullNameOfAvroType(definition, enclosing_namespace)) = {schema.elements.size() - 1, 1};
}

void addAvroFixed(
    ParquetSchemaOfAvro & schema,
    const Poco::JSON::Object::Ptr & definition,
    const String & name,
    parq::FieldRepetitionType::type repetition,
    const String & enclosing_namespace)
{
    addAvroPrimitive(schema, "fixed", parq::Type::FIXED_LEN_BYTE_ARRAY, definition, name, repetition);
    namedType(schema, fullNameOfAvroType(definition, enclosing_namespace)) = {schema.elements.size() - 1, 1};
}

std::optional<parq::Type::type> physicalTypeOfAvroPrimitive(const String & type)
{
    static const std::unordered_map<std::string_view, parq::Type::type> physical_types = {
        {"boolean", parq::Type::BOOLEAN},
        {"int", parq::Type::INT32},
        {"long", parq::Type::INT64},
        {"float", parq::Type::FLOAT},
        {"double", parq::Type::DOUBLE},
        {"bytes", parq::Type::BYTE_ARRAY},
        {"string", parq::Type::BYTE_ARRAY},
    };

    const auto physical_type = physical_types.find(type);
    if (physical_type == physical_types.end())
        return std::nullopt;
    return physical_type->second;
}

/// A name alone is a primitive type or a reference to a record, an enum or a fixed type defined earlier. `map` alone
/// refers to a type named `map`. The Java library of Avro writes the schemas of Hudi, and it looks for a reference in the
/// enclosing namespace, then in the null namespace.
void addAvroTypeByName(
    ParquetSchemaOfAvro & schema,
    const String & type,
    const String & name,
    parq::FieldRepetitionType::type repetition,
    const String & enclosing_namespace)
{
    if (const auto physical_type = physicalTypeOfAvroPrimitive(type))
    {
        addAvroPrimitive(schema, type, *physical_type, nullptr, name, repetition);
        return;
    }
    /// `null` is a primitive type too, so it never refers to a type named `null`. It is supported only in a union and as the
    /// type of a skipped record field.
    if (type == "null")
        throw unsupportedAvroType(schema, "the type 'null'");

    auto referenced = schema.named_types.find(type.contains('.') || enclosing_namespace.empty() ? type : enclosing_namespace + "." + type);
    if (referenced == schema.named_types.end())
        referenced = schema.named_types.find(type);
    if (referenced == schema.named_types.end())
        throw unsupportedAvroType(schema, fmt::format("the type '{}'", type));
    const auto [first_element, size] = referenced->second;
    if (size == 0)
        throw unsupportedAvroType(schema, fmt::format("the recursive type '{}'", type));

    addElement(schema, name, repetition, withoutName(schema.elements[first_element]));
    for (size_t offset = 1; offset < size; ++offset)
    {
        auto & copied = schema.elements[first_element + offset];
        addElement(schema, copied.name, copied.repetition_type, withoutName(copied));
    }
}

void addAvroTypeByDefinition(
    ParquetSchemaOfAvro & schema,
    const Poco::JSON::Object::Ptr & definition,
    const String & name,
    parq::FieldRepetitionType::type repetition,
    const String & enclosing_namespace)
{
    const auto inner_type = definition->get("type");
    if (!inner_type.isString())
    {
        addAvroType(schema, inner_type, name, repetition, enclosing_namespace);
        return;
    }

    const auto & type = inner_type.extract<String>();
    if (type == "record")
    {
        addAvroRecord(schema, definition, name, repetition, enclosing_namespace);
        return;
    }
    if (type == "array")
    {
        addAvroArray(schema, definition, name, repetition, enclosing_namespace);
        return;
    }
    if (type == "map")
    {
        addAvroMap(schema, definition, name, repetition, enclosing_namespace);
        return;
    }
    if (type == "enum")
    {
        addAvroEnum(schema, definition, name, repetition, enclosing_namespace);
        return;
    }
    if (type == "fixed")
    {
        addAvroFixed(schema, definition, name, repetition, enclosing_namespace);
        return;
    }
    if (const auto physical_type = physicalTypeOfAvroPrimitive(type))
    {
        addAvroPrimitive(schema, type, *physical_type, definition, name, repetition);
        return;
    }
    /// The Java library of Avro also reads an object whose `type` is the name of a type defined earlier.
    addAvroTypeByName(schema, type, name, repetition, enclosing_namespace);
}

void addAvroType(
    ParquetSchemaOfAvro & schema,
    const Poco::Dynamic::Var & type,
    const String & name,
    parq::FieldRepetitionType::type repetition,
    const String & enclosing_namespace)
{
    checkStackSize();
    if (type.type() == typeid(Poco::JSON::Array::Ptr))
    {
        addAvroUnion(schema, type.extract<Poco::JSON::Array::Ptr>(), name, repetition, enclosing_namespace);
        return;
    }
    if (type.isString())
    {
        addAvroTypeByName(schema, type.extract<String>(), name, repetition, enclosing_namespace);
        return;
    }
    if (type.type() != typeid(Poco::JSON::Object::Ptr))
        throw unsupportedAvroType(schema, "a type that is neither a name, an object nor a union");
    addAvroTypeByDefinition(schema, type.extract<Poco::JSON::Object::Ptr>(), name, repetition, enclosing_namespace);
}

}

NamesAndTypesList getColumnsOfHudiAvroSchema(
    const String & avro_schema, const String & table_path, const std::optional<FormatSettings> & format_settings, const ContextPtr & context)
{
    ParquetSchemaOfAvro schema{.table_path = table_path, .elements = {}, .bytes_of_names = 0, .named_types = {}};
    try
    {
        const auto root = Poco::JSON::Parser().parse(avro_schema);
        if (root.type() != typeid(Poco::JSON::Object::Ptr) || root.extract<Poco::JSON::Object::Ptr>()->optValue<String>("type", "") != "record")
            throw Exception(ErrorCodes::INCORRECT_DATA, "The Avro schema of Hudi table {} is not a record", table_path);
        addAvroType(schema, root, "schema", parq::FieldRepetitionType::REQUIRED, {});
    }
    catch (const Exception &)
    {
        throw;
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse the Avro schema of Hudi table {}: {}", table_path, e.displayText());
    }

    if (schema.elements.front().num_children == 0)
        return {};

    parq::FileMetaData file_metadata;
    file_metadata.__set_version(1);
    file_metadata.schema = std::move(schema.elements);
    file_metadata.__set_num_rows(0);
    file_metadata.__set_row_groups({});

    WriteBufferFromOwnString file;
    file.write("PAR1", 4);
    const auto footer_size = Parquet::serializeThriftStruct(file_metadata, file);
    writeBinaryLittleEndian(static_cast<UInt32>(footer_size), file);
    file.write("PAR1", 4);

    SingleReadBufferIterator iterator(std::make_unique<ReadBufferFromOwnString>(file.str()));
    return readSchemaFromFormat("Parquet", format_settings, iterator, context).getAll();
}

}

#endif
