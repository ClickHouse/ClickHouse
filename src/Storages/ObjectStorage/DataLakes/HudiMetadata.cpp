#include "config.h"

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ObjectStorage/DataLakes/HudiMetadata.h>
#include <Storages/ObjectStorage/Utils.h>
#include <base/find_symbols.h>
#include <base/scope_guard.h>
#include <Poco/JSON/Parser.h>
#include <Poco/String.h>
#include <Common/FailPoint.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <Common/re2.h>

#if USE_AVRO
#include <GenericDatum.hh>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#endif

#if USE_PARQUET
#include <Core/Block.h>
#include <Core/Defines.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Formats/FormatFactory.h>
#include <Formats/ReadSchemaUtils.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/Impl/Parquet/ThriftUtil.h>
#include <QueryPipeline/QueryPipeline.h>
#endif

#include <map>
#include <unordered_map>
#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace FailPoints
{
    extern const char hudi_pause_before_iterate[];
    extern const char hudi_pause_in_listing_data_files[];
    extern const char hudi_pause_after_listing_timeline[];
}

namespace
{

/// Relative partition path ("" for a non-partitioned table) -> file ids.
using ReplacedFileGroups = std::unordered_map<String, std::unordered_set<String>>;

struct ActiveTimeline
{
    String directory;
    bool layout_2 = false;
    /// The directory of the timeline history (archived instants) in layout 2.
    String history_directory;
};

/// The snapshot pointers listed in a timeline history directory.
struct TimelineHistory
{
    bool has_version_file = false;
    std::optional<UInt64> newest_manifest;
};

bool isNumber(std::string_view s)
{
    return !s.empty() && std::all_of(s.begin(), s.end(), isNumericASCII);
}

/// The directory of `key` relative to the table root `root`, "" for a file directly in `root`.
std::string_view directoryInTable(std::string_view key, std::string_view root)
{
    if (key.starts_with(root))
        key.remove_prefix(root.size());
    size_t slash = key.rfind('/');
    return slash == std::string_view::npos ? "" : key.substr(0, slash);
}

struct CompletedInstant
{
    std::string_view requested;
    std::string_view completion;
    std::string_view action;
};

/// `<digits>.<action>`, and in layout 2 also `<requested time>_<completion time>.<action>`.
std::optional<CompletedInstant> parseCompletedInstantName(std::string_view file_name, bool with_completion_time)
{
    size_t dot = file_name.find('.');
    if (dot == std::string_view::npos)
        return std::nullopt;
    std::string_view time = file_name.substr(0, dot);
    std::string_view action = file_name.substr(dot + 1);
    if (action.empty() || action.contains('.'))
        return std::nullopt;

    size_t separator = time.find('_');
    if (separator == std::string_view::npos)
    {
        if (!isNumber(time))
            return std::nullopt;
        return CompletedInstant{time, time, action};
    }
    std::string_view requested = time.substr(0, separator);
    std::string_view completion = time.substr(separator + 1);
    if (!with_completion_time || !isNumber(requested) || !isNumber(completion))
        return std::nullopt;
    return CompletedInstant{requested, completion, action};
}

/// {file id, instant} of a log file `.<file id>_<instant>.log.<version>[_<write token>]`, CDC logs excluded.
std::optional<std::pair<std::string_view, std::string_view>> parseLogFileName(std::string_view file_name)
{
    static const re2::RE2 pattern(R"(\.([^._]+)_([^.]*)\.log\.\d+(?:_\d+-\d+-\d+)?)");
    std::string_view file_id;
    std::string_view instant;
    if (!re2::RE2::FullMatch(file_name, pattern, &file_id, &instant))
        return std::nullopt;
    return std::pair{file_id, instant};
}

#if USE_PARQUET
/// {minimum, maximum} requested time of the instants in a timeline history file `<min>_<max>_<level>.parquet`.
std::optional<std::pair<std::string_view, std::string_view>> parseHistoryFileName(std::string_view file_name)
{
    static const re2::RE2 pattern(R"((\d+)_(\d+)_\d+\.parquet)");
    std::string_view min_time;
    std::string_view max_time;
    if (!re2::RE2::FullMatch(file_name, pattern, &min_time, &max_time))
        return std::nullopt;
    return std::pair{min_time, max_time};
}
#endif

/// `<version>` of a timeline history manifest `manifest_<version>`.
std::optional<UInt64> parseManifestVersion(std::string_view file_name)
{
    constexpr std::string_view prefix = "manifest_";
    if (!file_name.starts_with(prefix))
        return std::nullopt;
    std::string_view digits = file_name.substr(prefix.size());
    UInt64 version = 0;
    if (!isNumber(digits) || !tryParse(version, digits))
        return std::nullopt;
    return version;
}

/// Parses the Java `Properties.load` format. Returns nothing for a malformed `\uXXXX` escape.
std::optional<std::unordered_map<String, String>> parseJavaProperties(std::string_view content)
{
    auto is_space = [](char c) { return c == ' ' || c == '\t' || c == '\f'; };
    auto skip_spaces = [&](std::string_view s)
    {
        while (!s.empty() && is_space(s.front()))
            s.remove_prefix(1);
        return s;
    };

    /// Bytes are ISO-8859-1, so every byte and every `\uXXXX` unit is one character.
    bool malformed = false;
    auto unescape = [&](std::string_view s)
    {
        String result;
        auto append = [&](int code_point)
        {
            char buf[4];
            result.append(buf, UTF8::convertCodePointToUTF8(code_point, buf, sizeof(buf)));
        };
        for (size_t i = 0; i < s.size(); ++i)
        {
            UInt8 c = s[i];
            if (c == '\\')
            {
                if (++i == s.size())
                    break;
                c = s[i];
                if (c == 'u')
                {
                    if (s.size() - i <= 4 || !std::all_of(s.begin() + i + 1, s.begin() + i + 5, isHexDigit))
                    {
                        malformed = true;
                        return result;
                    }
                    append(unhex4(s.data() + i + 1));
                    i += 4;
                    continue;
                }
                if (size_t escape = std::string_view("tnrf").find(static_cast<char>(c)); escape != std::string_view::npos)
                    c = "\t\n\r\f"[escape];
            }
            append(c);
        }
        return result;
    };

    std::unordered_map<String, String> properties;
    auto parse_logical_line = [&](std::string_view line)
    {
        size_t key_end = 0;
        bool escaped = false;
        for (; key_end < line.size(); ++key_end)
        {
            char c = line[key_end];
            if (!escaped && (c == '=' || c == ':' || is_space(c)))
                break;
            escaped = c == '\\' && !escaped;
        }
        auto value = skip_spaces(line.substr(key_end));
        if (!value.empty() && (value.front() == '=' || value.front() == ':'))
            value.remove_prefix(1);
        auto key = unescape(line.substr(0, key_end));
        properties[std::move(key)] = unescape(skip_spaces(value));
    };

    String logical;
    for (size_t pos = 0; pos <= content.size();)
    {
        size_t end = std::min(content.find_first_of("\r\n", pos), content.size());
        auto line = skip_spaces(content.substr(pos, end - pos));
        pos = end + ((content.substr(end, 2) == "\r\n") ? 2 : 1);

        if (logical.empty() && (line.empty() || line.front() == '#' || line.front() == '!'))
            continue;
        logical += line;
        size_t backslashes = 0;
        while (backslashes < logical.size() && logical[logical.size() - 1 - backslashes] == '\\')
            ++backslashes;
        if (backslashes % 2 == 1)
        {
            logical.pop_back();
            continue;
        }
        parse_logical_line(logical);
        logical.clear();
    }
    if (!logical.empty())
        parse_logical_line(logical);

    if (malformed)
        return std::nullopt;
    return properties;
}

/// `hoodie.properties`, or its backup when it cannot be read. Nothing if neither is readable.
std::optional<std::unordered_map<String, String>> readTableProperties(
    std::optional<RelativePathWithMetadata> & properties_file,
    std::optional<RelativePathWithMetadata> & backup_file,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context,
    const LoggerPtr & log)
{
    for (auto * file : {&properties_file, &backup_file})
    {
        if (!*file)
            continue;
        auto buf = createReadBuffer(**file, object_storage, context, log);
        String content;
        readStringUntilEOF(content, *buf);
        if (auto properties = parseJavaProperties(content))
            return properties;
    }
    return std::nullopt;
}

/// The timeline Hudi reads, chosen by `hoodie.timeline.layout.version`. Nothing if the version is absent.
std::optional<ActiveTimeline> getActiveTimeline(const std::unordered_map<String, String> & properties)
{
    auto layout = properties.find("hoodie.timeline.layout.version");
    if (layout == properties.end())
        return std::nullopt;
    if (layout->second == "0" || layout->second == "1")
        return ActiveTimeline{".hoodie", false, {}};
    if (layout->second != "2")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported Hudi timeline layout version {}", layout->second);

    if (auto path = properties.find("hoodie.timeline.path"); path != properties.end() && path->second != "timeline")
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED, "Reading a Hudi table with a custom hoodie.timeline.path ('{}') is not supported", path->second);
    auto history = properties.find("hoodie.timeline.history.path");
    return ActiveTimeline{".hoodie/timeline", true, ".hoodie/timeline/" + (history == properties.end() ? "history" : history->second)};
}

Poco::JSON::Object::Ptr readJSONInstant(
    RelativePathWithMetadata & instant, const ObjectStoragePtr & object_storage, const ContextPtr & context, const LoggerPtr & log)
{
    auto buf = createReadBuffer(instant, object_storage, context, log);
    String content;
    readStringUntilEOF(content, *buf);
    Poco::JSON::Parser parser;
    auto json = parser.parse(content);
    if (json.type() != typeid(Poco::JSON::Object::Ptr))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Hudi instant {} is not a JSON object", instant.relative_path);
    return json.extract<Poco::JSON::Object::Ptr>();
}

void collectReplacedFileGroups(
    RelativePathWithMetadata & instant,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context,
    const LoggerPtr & log,
    ReplacedFileGroups & replaced)
{
    /// Hudi reads an empty instant as empty metadata.
    if (instant.metadata && instant.metadata->is_size_known && instant.metadata->size_bytes == 0)
        return;

    size_t num_replaced = 0;
    auto add = [&](const String & partition, const String & file_id)
    {
        replaced[partition].insert(file_id);
        ++num_replaced;
    };
    auto incorrect_field = [&]
    {
        return Exception(ErrorCodes::INCORRECT_DATA, "Unexpected type of partitionToReplaceFileIds in Hudi instant {}", instant.relative_path);
    };

    /// Only a layout 2 instant with a completion time is Avro, the others are JSON.
    if (instant.getFileName().contains('_'))
    {
#if USE_AVRO
        /// NOLINTBEGIN(clang-analyzer-core.uninitialized.UndefReturn)
        /// A false positive on the `*std::any_cast` of `avro::GenericDatum::value`.
        Iceberg::forEachAvroEntry(
            instant.relative_path,
            object_storage,
            context,
            "HudiMetadata",
            [&](const avro::GenericDatum & datum)
            {
                const auto & record = datum.value<avro::GenericRecord>();
                if (!record.hasField("partitionToReplaceFileIds"))
                    return;
                const auto & field = record.field("partitionToReplaceFileIds");
                if (field.type() == avro::AVRO_NULL)
                    return;
                if (field.type() != avro::AVRO_MAP)
                    throw incorrect_field();
                for (const auto & [partition, file_ids] : field.value<avro::GenericMap>().value())
                {
                    if (file_ids.type() != avro::AVRO_ARRAY)
                        throw incorrect_field();
                    for (const auto & file_id : file_ids.value<avro::GenericArray>().value())
                    {
                        if (file_id.type() != avro::AVRO_STRING)
                            throw incorrect_field();
                        add(partition, file_id.value<std::string>());
                    }
                }
            });
        /// NOLINTEND(clang-analyzer-core.uninitialized.UndefReturn)
#else
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED, "Cannot read Hudi instant {}: ClickHouse is built without Avro support", instant.relative_path);
#endif
    }
    else
    {
        const auto root = readJSONInstant(instant, object_storage, context, log);
        /// An absent or null field means that nothing is replaced.
        if (root->has("partitionToReplaceFileIds") && !root->isNull("partitionToReplaceFileIds"))
        {
            auto partitions = root->getObject("partitionToReplaceFileIds");
            if (!partitions)
                throw incorrect_field();
            for (const auto & [partition, file_ids] : *partitions)
            {
                if (file_ids.type() != typeid(Poco::JSON::Array::Ptr))
                    throw incorrect_field();
                for (const auto & file_id : *file_ids.extract<Poco::JSON::Array::Ptr>())
                {
                    if (!file_id.isString())
                        throw incorrect_field();
                    add(partition, file_id.extract<String>());
                }
            }
        }
    }

    LOG_TRACE(log, "Hudi instant {} replaces {} file groups", instant.relative_path, num_replaced);
}

#if USE_AVRO && USE_PARQUET
Exception unexpectedExtraMetadata(const RelativePathWithMetadata & instant)
{
    return Exception(ErrorCodes::INCORRECT_DATA, "Unexpected type of extraMetadata in Hudi instant {}", instant.relative_path);
}

String readSchemaOfJSONCommit(
    RelativePathWithMetadata & instant, const ObjectStoragePtr & object_storage, const ContextPtr & context, const LoggerPtr & log)
{
    const auto root = readJSONInstant(instant, object_storage, context, log);
    /// An absent or null field means that the commit has no schema.
    if (!root->has("extraMetadata") || root->isNull("extraMetadata"))
        return {};
    auto extra_metadata = root->getObject("extraMetadata");
    if (!extra_metadata)
        throw unexpectedExtraMetadata(instant);
    return extra_metadata->optValue<String>("schema", {});
}

/// `extraMetadata.schema` of a completed commit: the Avro schema of the table after this commit. Empty without one.
String readSchemaOfCommit(
    RelativePathWithMetadata & instant, const ObjectStoragePtr & object_storage, const ContextPtr & context, const LoggerPtr & log)
{
    /// Hudi reads an empty instant as empty metadata.
    if (instant.metadata && instant.metadata->is_size_known && instant.metadata->size_bytes == 0)
        return {};
    /// Only a layout 2 instant with a completion time is Avro, the others are JSON.
    if (!instant.getFileName().contains('_'))
        return readSchemaOfJSONCommit(instant, object_storage, context, log);

    String schema;
    /// NOLINTBEGIN(clang-analyzer-core.uninitialized.UndefReturn)
    /// A false positive on the `*std::any_cast` of `avro::GenericDatum::value`.
    Iceberg::forEachAvroEntry(
        instant.relative_path,
        object_storage,
        context,
        "HudiMetadata",
        [&](const avro::GenericDatum & datum)
        {
            const auto & record = datum.value<avro::GenericRecord>();
            if (!record.hasField("extraMetadata"))
                return;
            const auto & field = record.field("extraMetadata");
            if (field.type() == avro::AVRO_NULL)
                return;
            if (field.type() != avro::AVRO_MAP)
                throw unexpectedExtraMetadata(instant);
            for (const auto & [key, value] : field.value<avro::GenericMap>().value())
            {
                if (key != "schema")
                    continue;
                if (value.type() != avro::AVRO_STRING)
                    throw unexpectedExtraMetadata(instant);
                schema = value.value<std::string>();
            }
        });
    /// NOLINTEND(clang-analyzer-core.uninitialized.UndefReturn)
    return schema;
}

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

    const auto first_element = schema.elements.size();
    namedType(schema, full_name) = {};
    addElement(schema, name, repetition).__set_num_children(static_cast<Int32>(fields->size()));
    for (const auto & field : *fields)
    {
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
    /// `null` is a primitive type too, so it never refers to a type named `null`. It is not supported outside a union.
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

/// The columns of the Avro schema `avro_schema` of a Hudi table, with the types that the Parquet reader infers from a
/// Parquet file that has this schema and no row group, under the format settings that the table reads its files with.
NamesAndTypesList getColumnsOfAvroSchema(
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

    parq::FileMetaData file_metadata;
    file_metadata.__set_version(1);
    file_metadata.__set_schema(schema.elements);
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

/// As Hudi does, the partition columns that `hoodie.datasource.write.drop.partition.columns` leaves out are added as strings.
/// Only with a hive-style partitioning: once the table has base files, such a column is read from the names of their
/// directories.
void addDroppedPartitionColumns(
    NamesAndTypesList & columns, const std::unordered_map<String, String> & properties, const String & table_path)
{
    auto drop_partition_columns = properties.find("hoodie.datasource.write.drop.partition.columns");
    if (drop_partition_columns == properties.end() || Poco::toLower(drop_partition_columns->second) != "true")
        return;
    auto hive_style_partitioning = properties.find("hoodie.datasource.write.hive_style_partitioning");
    if (hive_style_partitioning == properties.end() || Poco::toLower(hive_style_partitioning->second) != "true")
        return;
    auto partition_fields = properties.find("hoodie.table.partition.fields");
    if (partition_fields == properties.end())
        return;

    Strings fields;
    splitInto<','>(fields, partition_fields->second);
    Names partition_columns;
    for (const auto & field : fields)
        if (!field.empty())
            partition_columns.push_back(field.substr(0, field.find(':')));

    auto missing = std::ranges::count_if(partition_columns, [&](const String & name) { return !columns.contains(name); });
    if (missing == 0)
        return;
    if (missing != std::ssize(partition_columns))
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "Only some of the partition columns of Hudi table {} are in the schema of its commit", table_path);
    for (const auto & name : partition_columns)
        columns.emplace_back(name, std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>()));
}

#endif

/// The files of the latest snapshot of the timeline history: the manifest named by `_version_`, else the newest one, as
/// Hudi reads it. The other files in `history_path` are superseded by a compaction of the history or not committed.
Strings readHistorySnapshot(
    const String & history_path,
    const TimelineHistory & history,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context,
    const LoggerPtr & log)
{
    std::optional<UInt64> version;
    if (history.has_version_file)
    {
        /// Hudi deletes and recreates `_version_` on every archive, so its listed size can be stale and the file can be
        /// gone. Hudi then reads the newest manifest.
        RelativePathWithMetadata version_file(history_path + "_version_");
        try
        {
            auto buf = createReadBuffer(version_file, object_storage, context, log);
            String content;
            readStringUntilEOF(content, *buf);
            if (UInt64 parsed = 0; isNumber(content) && tryParse(parsed, content))
                version = parsed;
        }
        catch (...)
        {
            tryLogCurrentException(
                log, fmt::format("Cannot read {}, using the newest listed manifest", version_file.relative_path), LogsLevel::warning);
        }
    }
    if (!version)
        version = history.newest_manifest;
    if (!version)
        return {};

    RelativePathWithMetadata manifest_file(fmt::format("{}manifest_{}", history_path, *version));
    auto buf = createReadBuffer(manifest_file, object_storage, context, log);
    String content;
    readStringUntilEOF(content, *buf);
    /// Hudi reads an empty manifest as one without files.
    if (content.empty())
        return {};

    auto incorrect_manifest = [&]
    {
        return Exception(
            ErrorCodes::INCORRECT_DATA, "Unexpected format of the Hudi timeline history manifest {}", manifest_file.relative_path);
    };
    Poco::JSON::Parser parser;
    auto json = parser.parse(content);
    if (json.type() != typeid(Poco::JSON::Object::Ptr))
        throw incorrect_manifest();
    const auto & root = json.extract<Poco::JSON::Object::Ptr>();
    if (!root->has("files"))
        return {};
    auto files = root->getArray("files");
    if (!files)
        throw incorrect_manifest();
    Strings file_names;
    for (const auto & file : *files)
    {
        if (file.type() != typeid(Poco::JSON::Object::Ptr))
            throw incorrect_manifest();
        auto file_name = file.extract<Poco::JSON::Object::Ptr>()->get("fileName");
        if (!file_name.isString())
            throw incorrect_manifest();
        file_names.push_back(file_name.extract<String>());
    }
    return file_names;
}

/// Adds the completion times of `instants` recorded in `history_files` of `history_path` to `completion_times`.
void readArchivedCompletionTimes(
    const String & history_path,
    const Strings & history_files,
    const std::unordered_set<UInt64> & instants,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context,
    const LoggerPtr & log,
    std::unordered_map<UInt64, UInt64> & completion_times)
{
#if USE_PARQUET
    auto read_settings = context->getReadSettings();
    read_settings.remote_fs_settings.random_access = FormatFactory::instance().checkIfFormatIsRandomAccessInput("Parquet", context);
    auto format_settings = getFormatSettings(context);
    format_settings.parquet.allow_missing_columns = true;
    const auto type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>());
    const Block header{ColumnWithTypeAndName(type, "instantTime"), ColumnWithTypeAndName(type, "completionTime")};

    for (const auto & file_name : history_files)
    {
        auto range = parseHistoryFileName(file_name);
        UInt64 min_time = 0;
        UInt64 max_time = 0;
        if (!range || !tryParse(min_time, range->first) || !tryParse(max_time, range->second))
            continue;
        if (std::none_of(instants.begin(), instants.end(), [&](UInt64 instant) { return min_time <= instant && instant <= max_time; }))
            continue;

        RelativePathWithMetadata file(history_path + file_name);
        auto buf = createReadBuffer(file, object_storage, context, log, read_settings);
        auto input = FormatFactory::instance().getInput(
            "Parquet",
            *buf,
            header,
            context,
            DEFAULT_BLOCK_SIZE,
            format_settings,
            /*parser_shared_resources=*/nullptr,
            /*format_filter_info=*/nullptr,
            object_storage->isRemote());
        QueryPipeline pipeline(std::move(input));
        PullingPipelineExecutor executor(pipeline);
        Block block;
        while (executor.pull(block))
        {
            const auto & requested_column = *block.getByName("instantTime").column;
            const auto & completion_column = *block.getByName("completionTime").column;
            for (size_t row = 0; row < block.rows(); ++row)
            {
                UInt64 requested = 0;
                UInt64 completion = 0;
                if (!requested_column.isNullAt(row) && !completion_column.isNullAt(row)
                    && tryParse(requested, requested_column.getDataAt(row)) && tryParse(completion, completion_column.getDataAt(row))
                    && instants.contains(requested))
                    completion_times.emplace(requested, completion);
            }
        }
    }
#else
    UNUSED(history_path, history_files, instants, object_storage, context, log, completion_times);
#endif
}

}

/**
    * Useful links:
    * - https://hudi.apache.org/tech-specs/
    * - https://hudi.apache.org/docs/storage_layouts
    */

/**
    * Hudi tables store metadata files and data files.
    * Metadata files are stored in .hoodie/metadata directory. Though unlike DeltaLake and Iceberg,
    * metadata is not required in order to understand which files we need to read, moreover,
    * for Hudi metadata does not always exist.
    *
    * There can be two types of data files
    * 1. base files (columnar file formats like Apache Parquet/Orc)
    * 2. log files
    * Currently we support reading only `base files`, so a table whose latest file slices have log files is refused.
    * Data file name format:
    * [File Id]_[File Write Token]_[Transaction timestamp].[File Extension]
    *
    * To find needed parts we need to find out latest part file for every file group for every partition.
    * Explanation why:
    *    Hudi reads in and overwrites the entire table/partition with each update.
    *    Hudi controls the number of file groups under a single partition according to the
    *    hoodie.parquet.max.file.size option. Once a single Parquet file is too large, Hudi creates a second file group.
    *    Each file group is identified by File Id.
    */
Strings HudiMetadata::getDataFilesImpl(const ContextPtr & local_context) const
{
    auto log = getLogger("HudiMetadata");
    FailPointInjection::pauseFailPoint(FailPoints::hudi_pause_in_listing_data_files);

    /// `table_path` is "" for a table at the root of a bucket, and ends with '/' otherwise.
    const String data_file_suffix = Poco::toLower(format);
    std::optional<RelativePathWithMetadata> properties_file;
    std::optional<RelativePathWithMetadata> backup_file;
    std::vector<RelativePathWithMetadata> instants;
    std::vector<String> timeline_files;
    /// Directory in the table -> its timeline history pointers, as the history directory is known only from the properties.
    std::unordered_map<String, TimelineHistory> histories;
    /// Listed before the data files, so the new files of every instant applied below are listed too.
    listFiles(
        *object_storage,
        table_path,
        ".hoodie/",
        [&](const RelativePathWithMetadata & object)
        {
            const String & key = object.relative_path;
            if (!key.starts_with(table_path))
                return false;
            std::string_view path_in_table = std::string_view(key).substr(table_path.size());
            std::string_view directory = directoryInTable(key, table_path);
            if (directory == ".hoodie/timeline")
                timeline_files.push_back(object.getFileName());
            else if (directory.starts_with(".hoodie/timeline/"))
            {
                const String file_name = object.getFileName();
                if (file_name == "_version_")
                    histories[String(directory)].has_version_file = true;
                else if (auto version = parseManifestVersion(file_name))
                {
                    auto & newest = histories[String(directory)].newest_manifest;
                    newest = std::max(newest.value_or(0), *version);
                }
            }
            if (path_in_table == ".hoodie/hoodie.properties")
                properties_file.emplace(object);
            else if (path_in_table == ".hoodie/hoodie.properties.backup")
                backup_file.emplace(object);
            else if (path_in_table.starts_with(".hoodie/") && path_in_table.ends_with(".replacecommit"))
                instants.push_back(object);
            return false;
        });

    /// A completed `replacecommit` (insert_overwrite, clustering) removes file groups, whose files stay on
    /// storage until the cleaner deletes them.
    std::optional<ActiveTimeline> timeline;
    if (auto properties = readTableProperties(properties_file, backup_file, object_storage, local_context, log))
        timeline = getActiveTimeline(*properties);
    if (!timeline && !instants.empty())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Hudi table {} has timeline instants but no readable hoodie.timeline.layout.version in .hoodie/hoodie.properties",
            table_path);

    ReplacedFileGroups replaced;
    for (auto & instant : instants)
    {
        if (directoryInTable(instant.relative_path, table_path) != timeline->directory)
            continue;
        const String file_name = instant.getFileName();
        auto completed = parseCompletedInstantName(file_name, timeline->layout_2);
        if (completed && completed->action == "replacecommit")
            collectReplacedFileGroups(instant, object_storage, local_context, log, replaced);
    }

    /// Requested time -> completion time of the completed instants of a layout 2 timeline.
    std::unordered_map<UInt64, UInt64> completion_times;
    if (timeline && timeline->layout_2)
    {
        for (const auto & file_name : timeline_files)
        {
            auto completed = parseCompletedInstantName(file_name, true);
            UInt64 requested = 0;
            UInt64 completion = 0;
            if (completed && tryParse(requested, completed->requested) && tryParse(completion, completed->completion))
                completion_times.emplace(requested, completion);
        }
    }

    FailPointInjection::pauseFailPoint(FailPoints::hudi_pause_after_listing_timeline);

    const auto keys = listFiles(
        *object_storage,
        table_path,
        "",
        [&](const RelativePathWithMetadata & object)
        {
            const String & key = object.relative_path;
            /// Nothing under `.hoodie/` is a data file of the table.
            if (key.starts_with(table_path) && std::string_view(key).substr(table_path.size()).starts_with(".hoodie/"))
                return false;
            /// Hudi names the partition metafile `.hoodie_partition_metadata` (`hoodie` is Hudi's original name and is
            /// still part of its on-disk names). With `hoodie.partition.metafile.use.base.format=true` it gets the base
            /// file extension, but it holds no table rows.
            if (object.getFileName().starts_with(".hoodie_partition_metadata"))
                return false;
            return key.ends_with(data_file_suffix) || parseLogFileName(object.getFileName());
        });

    using Partition = std::string;
    using FileID = std::string;
    struct FileInfo
    {
        String key;
        UInt64 timestamp = 0;
    };
    std::unordered_map<Partition, std::unordered_map<FileID, FileInfo>> files;

    struct LogFileInfo
    {
        Partition partition;
        FileID file_id;
        std::optional<UInt64> instant;
        String key;
    };
    std::vector<LogFileInfo> log_files;
    std::unordered_set<UInt64> unknown_completions;

    for (const auto & key : keys)
    {
        auto key_file = std::filesystem::path(key);
        /// Hudi identifies a file group by the partition path relative to the table root and the file id.
        const String partition(directoryInTable(key, table_path));

        const String file_name = key_file.filename();
        if (auto log_file = parseLogFileName(file_name))
        {
            const auto & [log_file_id, instant] = *log_file;
            if (auto it = replaced.find(partition); it != replaced.end() && it->second.contains(String(log_file_id)))
                continue;

            std::optional<UInt64> log_instant;
            if (UInt64 parsed = 0; timeline && tryParse(parsed, instant))
                log_instant = parsed;
            if (timeline && timeline->layout_2 && log_instant && !completion_times.contains(*log_instant))
                unknown_completions.insert(*log_instant);
            log_files.push_back({partition, String(log_file_id), log_instant, key});
            continue;
        }

        Strings file_parts;
        const String stem = key_file.stem();
        splitInto<'_'>(file_parts, stem);
        if (file_parts.size() != 3)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Unexpected format for file: {}. Hudi data files must follow the naming convention "
                "[FileId]_[FileWriteToken]_[Timestamp].[extension]", key);

        const auto & file_id = file_parts[0];
        const auto timestamp = parse<UInt64>(file_parts[2]);
        if (auto it = replaced.find(partition); it != replaced.end() && it->second.contains(file_id))
            continue;

        auto & file_info = files[partition][file_id];
        if (file_info.timestamp == 0 || file_info.timestamp < timestamp)
        {
            file_info.key = key;
            file_info.timestamp = timestamp;
        }
    }

    if (auto history = timeline ? histories.find(timeline->history_directory) : histories.end();
        !unknown_completions.empty() && history != histories.end())
    {
        const String history_path = table_path + history->first + "/";
        const auto history_files = readHistorySnapshot(history_path, history->second, object_storage, local_context, log);
        readArchivedCompletionTimes(history_path, history_files, unknown_completions, object_storage, local_context, log, completion_times);
    }

    for (const auto & log_file : log_files)
    {
        /// The instant of a log is the base instant of its file slice in layout 0 and 1, and the requested time of its
        /// delta commit in layout 2, where the log belongs to the last file slice that started before the commit completed.
        UInt64 time = std::numeric_limits<UInt64>::max();
        if (timeline && log_file.instant)
        {
            if (!timeline->layout_2)
                time = *log_file.instant;
            else if (auto it = completion_times.find(*log_file.instant); it != completion_times.end())
                time = it->second;
        }

        const FileInfo * base_file = nullptr;
        if (auto partition_it = files.find(log_file.partition); partition_it != files.end())
            if (auto it = partition_it->second.find(log_file.file_id); it != partition_it->second.end())
                base_file = &it->second;
        if (!base_file || time >= base_file->timestamp)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Reading a Hudi table with log files that are not compacted is not supported: the changes in '{}' would be "
                "missing from the result, because the log files of Merge-on-Read tables are not read. Compact the table in "
                "Hudi to read it",
                log_file.key);
    }

    Strings result;
    for (auto & [partition, partition_data] : files)
    {
        LOG_TRACE(log, "Adding {} data files from partition {}", partition, partition_data.size());
        for (auto & [file_id, file_data] : partition_data)
            result.push_back(std::move(file_data.key));
    }
    return result;
}

HudiMetadata::HudiMetadata(ObjectStoragePtr object_storage_, StorageObjectStorageConfigurationPtr configuration_, ContextPtr context_)
    : WithContext(context_)
    , object_storage(object_storage_)
    , table_path(configuration_->getPathForRead().path)
    , format(configuration_->format)
{
}

NamesAndTypesList HudiMetadata::getTableSchema(ContextPtr local_context) const
{
    return getTableSchemaForFormatSettings(local_context, std::nullopt);
}

/// The structure of a table that has base files is inferred from one of them, so nothing is returned for it. Without a
/// base file, the schema is the one of the latest completed commit that has one, then `hoodie.table.create.schema`, as in
/// Hudi. A view created before the first base file reads it with the types of this schema. The inference uses
/// `format_settings`, so that the same format settings apply before and after the first base file is written.
NamesAndTypesList
HudiMetadata::getTableSchemaForFormatSettings(ContextPtr local_context, const std::optional<FormatSettings> & format_settings) const
{
#if USE_AVRO && USE_PARQUET
    if (!getDataFiles(nullptr, local_context).empty())
        return {};

    auto log = getLogger("HudiMetadata");
    std::optional<RelativePathWithMetadata> properties_file;
    std::optional<RelativePathWithMetadata> backup_file;
    std::vector<RelativePathWithMetadata> instants;
    listFiles(
        *object_storage,
        table_path,
        ".hoodie/",
        [&](const RelativePathWithMetadata & object)
        {
            const String & key = object.relative_path;
            if (!key.starts_with(table_path))
                return false;
            std::string_view path_in_table = std::string_view(key).substr(table_path.size());
            std::string_view directory = directoryInTable(key, table_path);
            if (path_in_table == ".hoodie/hoodie.properties")
            {
                properties_file.emplace(object);
                return false;
            }
            if (path_in_table == ".hoodie/hoodie.properties.backup")
            {
                backup_file.emplace(object);
                return false;
            }
            if (directory == ".hoodie" || directory == ".hoodie/timeline")
                instants.push_back(object);
            return false;
        });

    auto properties = readTableProperties(properties_file, backup_file, object_storage, local_context, log);
    if (!properties)
        return {};
    auto timeline = getActiveTimeline(*properties);
    if (!timeline)
        return {};
    /// The types are the ones of the Parquet reader, so they are given only to a table whose base files are Parquet files
    /// and that is read as such. Hudi reads the format of the base files from `hoodie.table.base.file.format`, then from its
    /// former name, and Parquet is the default.
    auto declared_format = properties->find("hoodie.table.base.file.format");
    if (declared_format == properties->end())
        declared_format = properties->find("hoodie.table.ro.file.format");
    const String base_file_format = declared_format == properties->end() ? "parquet" : declared_format->second;
    if (Poco::toLower(base_file_format) != "parquet" || Poco::toLower(format) != "parquet")
        return {};

    /// Requested time -> completed commit, the latest first. Hudi compares the requested times as strings. A time has 14
    /// digits, to the second, or 17 digits, to the millisecond.
    std::map<String, RelativePathWithMetadata *, std::greater<>> commits;
    for (auto & instant : instants)
    {
        if (directoryInTable(instant.relative_path, table_path) != timeline->directory)
            continue;
        const String file_name = instant.getFileName();
        auto completed = parseCompletedInstantName(file_name, timeline->layout_2);
        if (!completed || (completed->action != "commit" && completed->action != "deltacommit" && completed->action != "replacecommit"))
            continue;
        commits.emplace(String(completed->requested), &instant);
    }

    String schema;
    for (const auto & [requested, commit] : commits)
    {
        schema = readSchemaOfCommit(*commit, object_storage, local_context, log);
        if (!schema.empty())
            break;
    }
    if (auto created = properties->find("hoodie.table.create.schema"); schema.empty() && created != properties->end())
        schema = created->second;
    if (schema.empty())
        return {};

    /// As Hudi does, the meta fields come first.
    static constexpr std::string_view meta_fields[]
        = {"_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name"};
    NamesAndTypesList columns;
    auto populate_meta_fields = properties->find("hoodie.populate.meta.fields");
    const bool has_meta_fields = populate_meta_fields == properties->end() || Poco::toLower(populate_meta_fields->second) == "true";
    if (has_meta_fields)
        for (const auto & field : meta_fields)
            columns.emplace_back(String(field), std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>()));
    auto data_columns = getColumnsOfAvroSchema(schema, table_path, format_settings, local_context);
    addDroppedPartitionColumns(data_columns, *properties, table_path);
    for (auto & column : data_columns)
        if (!has_meta_fields || !std::ranges::contains(meta_fields, column.name))
            columns.push_back(std::move(column));
    return columns;
#else
    /// A commit can be an Avro file, and the types of a table are the ones of the Parquet reader.
    UNUSED(local_context);
    UNUSED(format_settings);
    return {};
#endif
}

Strings HudiMetadata::getDataFiles(const ActionsDAG *, const ContextPtr & local_context) const
{
    std::lock_guard lock(data_files_mutex);
    if (data_files.empty())
        data_files = getDataFilesImpl(local_context);
    return data_files;
}

void HudiMetadata::pauseBeforeIterate()
{
    FailPointInjection::pauseFailPoint(FailPoints::hudi_pause_before_iterate);
}

Strings HudiMetadata::getDataFilesIfListed() const
{
    std::lock_guard lock(data_files_mutex);
    return data_files;
}

ObjectIterator HudiMetadata::iterate(
    const ActionsDAG * filter_dag,
    FileProgressCallback callback,
    size_t /* list_batch_size */,
    StorageMetadataPtr /* storage_metadata_snapshot*/,
    ContextPtr local_context) const
{
    return createKeysIterator(getDataFiles(filter_dag, local_context), object_storage, callback);
}

}
