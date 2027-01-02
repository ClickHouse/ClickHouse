#include <Databases/DataLake/Common.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/S3/S3PositionalArguments.h>

#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>

#include <IO/ReadHelpers.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>

#include <cctype>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int DATALAKE_DATABASE_ERROR;
}

namespace DataLake
{

String trim(const String & str)
{
    size_t start = str.find_first_not_of(' ');
    size_t end = str.find_last_not_of(' ');
    return (start == String::npos || end == String::npos) ? "" : str.substr(start, end - start + 1);
}

namespace
{

std::string_view trimView(std::string_view str)
{
    size_t start = str.find_first_not_of(' ');
    size_t end = str.find_last_not_of(' ');
    if (start == std::string_view::npos || end == std::string_view::npos)
        return {};
    return str.substr(start, end - start + 1);
}

}

std::vector<std::string_view> splitTypeArguments(std::string_view type_str)
{
    std::vector<std::string_view> args;
    int angle_depth = 0;
    int paren_depth = 0;
    size_t start = 0;

    for (size_t i = 0; i < type_str.size(); ++i)
    {
        char c = type_str[i];
        if (c == '<')
            angle_depth++;
        else if (c == '>')
            angle_depth--;
        else if (c == '(')
            paren_depth++;
        else if (c == ')')
            paren_depth--;
        else if (c == ',' && angle_depth == 0 && paren_depth == 0)
        {
            args.push_back(trimView(type_str.substr(start, i - start)));
            start = i + 1;
        }
    }

    args.push_back(trimView(type_str.substr(start)));
    return args;
}

DB::DataTypePtr getType(std::string_view type_name, bool nullable, const String & prefix, const String & timezone_for_timestamptz)
{
    /// Catalog controls nesting depth of this type string.
    checkStackSize();

    /// Views keep memory linear in nesting depth.
    std::string_view name = trimView(type_name);

    /// Iceberg names this type `list`, Hive names it `array`; Glue passes through whichever spelling
    /// the writer that registered the table used.
    if ((name.starts_with("array<") || name.starts_with("list<")) && name.ends_with(">"))
    {
        const size_t open = name.find('<');
        std::string_view inner = name.substr(open + 1, name.size() - open - 2);
        return make_intrusive<DB::DataTypeArray>(getType(inner, nullable, "", timezone_for_timestamptz));
    }

    if (name.starts_with("map<") && name.ends_with(">"))
    {
        std::string_view inner = name.substr(4, name.size() - 5);
        auto args = splitTypeArguments(inner);

        if (args.size() != 2)
            throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Invalid data type {}", type_name);

        return make_intrusive<DB::DataTypeMap>(
            getType(args[0], false, "", timezone_for_timestamptz), getType(args[1], nullable, "", timezone_for_timestamptz));
    }

    if (name.starts_with("struct<") && name.ends_with(">"))
    {
        std::string_view inner = name.substr(7, name.size() - 8);
        auto args = splitTypeArguments(inner);

        std::vector<String> field_names;
        DB::DataTypes field_types;

        for (const auto & arg : args)
        {
            size_t colon = arg.find(':');
            if (colon == std::string_view::npos)
                throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Invalid data type {}", type_name);

            String field_name(trimView(arg.substr(0, colon)));
            std::string_view field_type = arg.substr(colon + 1);
            String full_field_name = prefix.empty() ? field_name : prefix + "." + field_name;

            field_names.push_back(full_field_name);
            field_types.push_back(getType(field_type, nullable, full_field_name, timezone_for_timestamptz));
        }
        return make_intrusive<DB::DataTypeTuple>(field_types, field_names);
    }

    auto type = DB::Iceberg::IcebergSchemaProcessor::getSimpleType(String(name), /*allow_geo_parser=*/ true, timezone_for_timestamptz);
    return nullable ? DB::makeNullable(type) : type;
}

namespace
{

String icebergPrimitiveTypeToGlueType(const String & type_name_arg)
{
    using namespace DB::Iceberg;

    /// Glue/Hive spell parameterized types without inner whitespace: `decimal(9,2)`.
    String type_name;
    type_name.reserve(type_name_arg.size());
    for (char c : type_name_arg)
        if (!std::isspace(static_cast<unsigned char>(c)))
            type_name += c;

    if (type_name == f_boolean)
        return "boolean";
    if (type_name == f_int)
        return "int";
    if (type_name == f_long)
        return "bigint";
    if (type_name == f_float)
        return "float";
    if (type_name == f_double)
        return "double";
    if (type_name == f_date)
        return "date";
    /// Hive has no time-of-day type; Iceberg's Glue integration stores it as string.
    if (type_name == f_time)
        return "string";
    /// Glue uses `timestamp` for all variants; ClickHouse recovers the exact type from `metadata.json`.
    if (type_name == f_timestamp || type_name == f_timestamptz || type_name == f_timestamp_ns || type_name == f_timestamptz_ns)
        return "timestamp";
    if (type_name == f_string || type_name == f_uuid)
        return "string";
    if (type_name == f_binary || type_name.starts_with("fixed["))
        return "binary";
    if (type_name.starts_with("decimal("))
        return type_name;

    /// Pass unknown Iceberg types through; Glue accepts them even if some consumers cannot.
    return type_name;
}

}

String icebergTypeToGlueType(const Poco::Dynamic::Var & type)
{
    using namespace DB::Iceberg;

    if (type.isString())
        return icebergPrimitiveTypeToGlueType(type.extract<String>());

    Poco::JSON::Object::Ptr type_object;
    if (type.type() == typeid(Poco::JSON::Object::Ptr))
        type_object = type.extract<Poco::JSON::Object::Ptr>();
    else if (type.type() == typeid(Poco::JSON::Object))
        type_object = new Poco::JSON::Object(type.extract<Poco::JSON::Object>());
    else
        throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Unexpected representation of Iceberg type in schema: {}", type.toString());

    const auto type_name = type_object->getValue<String>(f_type);

    if (type_name == f_struct)
    {
        auto fields = type_object->getArray(f_fields);
        String result = "struct<";
        for (size_t i = 0; i < fields->size(); ++i)
        {
            auto field = fields->getObject(static_cast<unsigned>(i));
            if (i != 0)
                result += ",";
            result += field->getValue<String>(f_name);
            result += ":";
            result += icebergTypeToGlueType(field->get(f_type));
        }
        result += ">";
        return result;
    }

    if (type_name == f_list)
        return "array<" + icebergTypeToGlueType(type_object->get(f_element)) + ">";

    if (type_name == f_map)
        return "map<" + icebergTypeToGlueType(type_object->get(f_key)) + "," + icebergTypeToGlueType(type_object->get(f_value)) + ">";

    throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Unknown Iceberg complex type: {}", type_name);
}

std::optional<std::pair<std::string, std::string>> tryParseTableName(const std::string & name)
{
    auto pos = name.rfind('.');
    if (pos == std::string::npos)
        return std::nullopt;

    auto table_name = name.substr(pos + 1);
    auto namespace_name = name.substr(0, pos);
    return std::make_pair(namespace_name, table_name);
}

std::pair<std::string, std::string> parseTableName(const std::string & name)
{
    auto result = tryParseTableName(name);
    if (!result)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Table cannot have empty namespace: {}", name);
    return *result;
}

std::optional<std::chrono::system_clock::time_point> tryGetExpirationTime(const Poco::JSON::Object & object, const String & name)
{
    using namespace std::chrono;

    if (object.isNull(name))
        return std::nullopt;

    /// A string in Iceberg REST catalogs, a number in Unity.
    const auto value = object.get(name).convert<String>();
    static constexpr Int64 max_milliseconds = duration_cast<milliseconds>(system_clock::duration::max()).count();
    Int64 milliseconds_since_epoch = 0;
    if (!DB::tryParse(milliseconds_since_epoch, value) || milliseconds_since_epoch <= 0 || milliseconds_since_epoch > max_milliseconds)
    {
        LOG_WARNING(getLogger("DataLakeCatalog"), "Ignoring the invalid expiration time of the credentials `{}`: '{}'", name, value);
        return std::nullopt;
    }
    return system_clock::time_point(milliseconds(milliseconds_since_epoch));
}

void rewriteS3CredentialArguments(DB::ASTs & engine_args)
{
    /// The S3 arguments read the named arguments, `headers` and `extra_credentials` apart, and choose the form by the
    /// other arguments.
    DB::ASTs credentials;
    DB::ASTs named;
    for (size_t i = 1; i < engine_args.size(); ++i)
    {
        const auto * function = engine_args[i]->as<DB::ASTFunction>();
        if (function && (function->name == "equals" || function->name == "headers" || function->name == "extra_credentials"))
            named.push_back(engine_args[i]);
        else
            credentials.push_back(engine_args[i]);
    }
    if (credentials.size() != 2 && credentials.size() != 3)
        return;
    DB::Strings values;
    for (const auto & credential : credentials)
    {
        const auto * literal = credential->as<DB::ASTLiteral>();
        if (literal && literal->value.getType() == DB::Field::Types::String)
            values.push_back(literal->value.safeGet<String>());
    }

    engine_args.resize(1);
    if (values.size() == credentials.size())
    {
        /// The database takes `user, password[, session_token]`, all secret after the user. Only `'NOSIGN', format` reads
        /// no credential; the short form may read the others as a format or a compression method.
        if (values.size() == 2 && DB::isS3NoSignArgument(values[0]) && DB::isS3FormatArgument(values[1]))
            engine_args.insert(engine_args.end(), credentials.begin(), credentials.end());
        else
            DB::addS3CredentialArguments(engine_args, values[0], values[1], values.size() == 3 ? values[2] : "", /* with_structure= */ false);
    }
    else
    {
        /// The values of expressions are not known yet, so write the form that reads no value.
        engine_args.insert(engine_args.end(), credentials.begin(), credentials.end());
        if (credentials.size() == 2)
            engine_args.push_back(DB::make_intrusive<DB::ASTLiteral>(""));
        engine_args.push_back(DB::make_intrusive<DB::ASTLiteral>("auto"));
        engine_args.push_back(DB::make_intrusive<DB::ASTLiteral>("auto"));
    }
    engine_args.insert(engine_args.end(), named.begin(), named.end());
}

}
