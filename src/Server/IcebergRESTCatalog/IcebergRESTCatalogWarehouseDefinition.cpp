#include <Server/IcebergRESTCatalog/IcebergRESTCatalogWarehouseDefinition.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogJSON.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogWarehouse.h>

#include <Poco/JSON/Stringifier.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
}

namespace
{

/// Bump on any layout change so data of another layout is refused, not misread.
constexpr Int64 FORMAT_VERSION = 5;

constexpr size_t MAX_WAREHOUSE_NAME_LENGTH = 64;
constexpr auto HIDDEN = "[HIDDEN]";
constexpr std::string_view S3_SCHEME = "s3://";

String getRequiredString(const Poco::JSON::Object & json, const String & key)
{
    IcebergRESTCatalog::validateString(json, key);
    return json.getValue<String>(key);
}

String getOptionalString(const Poco::JSON::Object & json, const String & key)
{
    if (!json.has(key))
        return "";
    return getRequiredString(json, key);
}

}

/// Splits `s3://<bucket>/<key>` as written.
/// Cannot use `S3::URI` because it percent-decodes key, but Iceberg clients do not.
/// For `s3://bucket/a%2Fb`, clients use key `a%2Fb`, but `S3::URI` gives `a/b`.
IcebergRESTCatalogS3Location IcebergRESTCatalogS3Location::parse(const String & location)
{
    /// TODO: support s3a:// and s3n://
    if (!location.starts_with(S3_SCHEME))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Location {} is not an s3:// URI", location);

    const auto bucket_and_key = std::string_view(location).substr(S3_SCHEME.size());
    const auto slash = bucket_and_key.find('/');
    if (slash == std::string_view::npos)
        return {.bucket = String(bucket_and_key), .key = ""};
    return {.bucket = String(bucket_and_key.substr(0, slash)), .key = String(bucket_and_key.substr(slash + 1))};
}

String IcebergRESTCatalogWarehouseCredential::getSessionName() const
{
    return role_session_name.empty() ? "ClickHouseSession" : role_session_name;
}

IcebergRESTCatalogWarehouseCredential IcebergRESTCatalogWarehouseCredential::fromJSON(const Poco::JSON::Object & json)
{
    const auto type = getRequiredString(json, "type");
    IcebergRESTCatalogWarehouseCredential credential;
    if (type == TYPE_SERVER)
    {
        /// Identity comes from environment of server, so a field here would be silently unused.
        for (const auto & [key, value] : json)
        {
            if (key != "type")
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credential type '{}' has no fields, got '{}'", TYPE_SERVER, key);
        }
        credential.type = Type::Server;
        return credential;
    }
    if (type == TYPE_STATIC_KEY)
    {
        static constexpr std::array fields{
            "type", "access_key_id", "secret_access_key", "session_token", "role_arn", "external_id", "role_session_name"};
        for (const auto & [key, value] : json)
        {
            if (std::ranges::find(fields, key) == fields.end())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credential type '{}' has no field '{}'", TYPE_STATIC_KEY, key);
        }
        credential.type = Type::StaticKey;
        credential.access_key_id = getRequiredString(json, "access_key_id");
        credential.secret_access_key = getRequiredString(json, "secret_access_key");
        credential.session_token = getOptionalString(json, "session_token");
        credential.role_arn = getOptionalString(json, "role_arn");
        credential.external_id = getOptionalString(json, "external_id");
        credential.role_session_name = getOptionalString(json, "role_session_name");
        /// These fields would be silently unused.
        if (credential.role_arn.empty() && (!credential.external_id.empty() || !credential.role_session_name.empty()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'external_id' and 'role_session_name' need 'role_arn'");
        return credential;
    }
    if (type != TYPE_AWS_ROLE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Unsupported credential type '{}'. Supported types: {}, {}, {}",
            type,
            TYPE_AWS_ROLE,
            TYPE_SERVER,
            TYPE_STATIC_KEY);

    credential.role_arn = getRequiredString(json, "role_arn");
    credential.external_id = getOptionalString(json, "external_id");
    credential.role_session_name = getOptionalString(json, "role_session_name");
    return credential;
}

Poco::JSON::Object::Ptr IcebergRESTCatalogWarehouseCredential::toJSON(bool hide_secrets) const
{
    Poco::JSON::Object::Ptr json = new Poco::JSON::Object;
    if (type == Type::Server)
    {
        json->set("type", TYPE_SERVER);
        return json;
    }
    if (type == Type::StaticKey)
    {
        json->set("type", TYPE_STATIC_KEY);
        json->set("access_key_id", hide_secrets ? HIDDEN : access_key_id);
        json->set("secret_access_key", hide_secrets ? HIDDEN : secret_access_key);
        if (!session_token.empty())
            json->set("session_token", hide_secrets ? HIDDEN : session_token);
    }
    else
        json->set("type", TYPE_AWS_ROLE);
    if (!role_arn.empty())
        json->set("role_arn", role_arn);
    if (!external_id.empty())
        json->set("external_id", hide_secrets ? HIDDEN : external_id);
    if (!role_session_name.empty())
        json->set("role_session_name", hide_secrets ? HIDDEN : role_session_name);
    return json;
}

IcebergRESTCatalogWarehouseDefinition IcebergRESTCatalogWarehouseDefinition::fromJSON(const Poco::JSON::Object & json)
{
    IcebergRESTCatalogWarehouseDefinition definition;
    definition.base_location = getRequiredString(json, "base_location");

    const auto credential = json.getObject("credential");
    if (!credential)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'credential' must be an object");
    definition.credential = IcebergRESTCatalogWarehouseCredential::fromJSON(*credential);

    definition.validate();
    return definition;
}

void IcebergRESTCatalogWarehouseDefinition::validate()
{
    if (base_location.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'base_location' is required");
    base_location = stripTrailingSlashes(base_location);
    if (!base_location.starts_with("s3://"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'base_location' must be an s3:// URI");

    if (credential.type == IcebergRESTCatalogWarehouseCredential::Type::AwsRole && credential.role_arn.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'role_arn' is required");
}

Poco::JSON::Object::Ptr IcebergRESTCatalogWarehouseDefinition::toJSON(const String & name) const
{
    Poco::JSON::Object::Ptr json = new Poco::JSON::Object;
    json->set("name", name);
    json->set("base_location", base_location);
    json->set("credential", credential.toJSON(/*hide_secrets*/ true));
    return json;
}

String IcebergRESTCatalogWarehouseDefinition::toKeeperData() const
{
    Poco::JSON::Object json;
    json.set("format_version", FORMAT_VERSION);
    json.set("uuid", toString(uuid));
    json.set("base_location", base_location);
    json.set("credential", credential.toJSON(/*hide_secrets*/ false));
    return Poco::JSON::Stringifier::stringify(json);
}

IcebergRESTCatalogWarehouseDefinition IcebergRESTCatalogWarehouseDefinition::fromKeeperData(const String & data, const String & path)
{
    const auto what = fmt::format("Warehouse definition at {}", path);
    const auto json = IcebergRESTCatalog::parseJSONObject(data, what);

    const auto format_version = json->optValue<Int64>("format_version", 0);
    if (format_version != FORMAT_VERSION)
        throw Exception(ErrorCodes::INCORRECT_DATA, "{} has an unsupported format version: expected {}, found {}", what, FORMAT_VERSION, format_version);

    try
    {
        auto definition = fromJSON(*json);
        definition.uuid = parseFromString<UUID>(getRequiredString(*json, "uuid"));
        return definition;
    }
    catch (const Exception & e)
    {
        /// `fromJSON` throws `BAD_ARGUMENTS`, which the handler reports as a client error.
        throw Exception(ErrorCodes::INCORRECT_DATA, "{} is invalid: {}", what, e.message());
    }
}

void IcebergRESTCatalogWarehouseDefinition::validateName(const String & name)
{
    if (name.empty() || name.size() > MAX_WAREHOUSE_NAME_LENGTH)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Warehouse name must be 1 to {} bytes long", MAX_WAREHOUSE_NAME_LENGTH);
    for (const char c : name)
    {
        if (!isAlphaNumericASCII(c) && c != '_' && c != '-')
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Warehouse name '{}' must contain only letters, digits, '_' and '-'", name);
    }
}

}
