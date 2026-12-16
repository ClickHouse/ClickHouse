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

#include <IO/CompressionMethod.h>
#include <Parsers/ASTLiteral.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/S3/S3PositionalArguments.h>

#include <Common/checkStackSize.h>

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

DB::DataTypePtr getType(std::string_view type_name, bool nullable, const String & prefix)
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
        return make_intrusive<DB::DataTypeArray>(getType(inner, nullable));
    }

    if (name.starts_with("map<") && name.ends_with(">"))
    {
        std::string_view inner = name.substr(4, name.size() - 5);
        auto args = splitTypeArguments(inner);

        if (args.size() != 2)
            throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Invalid data type {}", type_name);

        return make_intrusive<DB::DataTypeMap>(getType(args[0], false), getType(args[1], nullable));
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
            field_types.push_back(getType(field_type, nullable, full_field_name));
        }
        return make_intrusive<DB::DataTypeTuple>(field_types, field_names);
    }

    auto type = DB::Iceberg::IcebergSchemaProcessor::getSimpleType(String(name));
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

void rewriteS3CredentialArguments(DB::ASTs & engine_args)
{
    if (engine_args.size() != 3)
        return;
    const auto * user = engine_args[1]->as<DB::ASTLiteral>();
    const auto * password = engine_args[2]->as<DB::ASTLiteral>();
    if (!user || !password || user->value.getType() != DB::Field::Types::String || password->value.getType() != DB::Field::Types::String)
        return;
    String access_key_id = user->value.safeGet<String>();
    String secret_access_key = password->value.safeGet<String>();

    /// The S3 arguments read `'NOSIGN', format` and `format, compression_method` as such, and these keep working.
    /// Anything else after `NOSIGN` or a format was meant as the password, which the short form would show.
    bool keeps_its_meaning;
    if (DB::isS3NoSignArgument(access_key_id))
        keeps_its_meaning = DB::isS3FormatArgument(secret_access_key);
    else
        keeps_its_meaning = !DB::isS3FormatArgument(access_key_id) || DB::isKnownCompressionMethodHint(secret_access_key);
    if (keeps_its_meaning)
        return;

    engine_args.resize(1);
    DB::addS3CredentialArguments(engine_args, access_key_id, secret_access_key, /* session_token= */ "", /* with_structure= */ false);
}

}
