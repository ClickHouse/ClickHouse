#include <Storages/BigQuery/BigQueryConfiguration.h>
#include <Storages/BigQuery/StorageBigQuery.h>

#include <IO/HTTPHeaderEntries.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Poco/URI.h>
#include <Common/Exception.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>

#include <algorithm>
#include <array>
#include <unordered_map>
#include <unordered_set>
#include <variant>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

constexpr auto USAGE = "bigquery('project', 'dataset', 'table'[, 'access_token'][, key = value, ...]) "
                       "or bigquery(named_collection[, key = value, ...]). "
                       "Allowed keys: project, dataset, table, access_token, service_account_key, "
                       "client_id, client_secret, refresh_token, billing_project, base_url, storage_api_url, token_url";

void checkIdentifierPart(const String & value, const char * name)
{
    if (value.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "BigQuery {} must not be empty", name);
    if (value.find_first_of("/?#%") != String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "BigQuery {} '{}' contains invalid characters", name, value);
}

/// Checks that the endpoint is an http(s) URL of a host, and normalizes it: no trailing slash, no path, no query.
void normalizeEndpoint(String & url, const char * name)
{
    Poco::URI uri;
    try
    {
        uri = Poco::URI(url);
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid BigQuery {} '{}': {}", name, url, e.displayText());
    }
    if ((uri.getScheme() != "https" && uri.getScheme() != "http") || uri.getHost().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "BigQuery {} '{}' must be an http(s) URL", name, url);
    if ((!uri.getPath().empty() && uri.getPath() != "/") || !uri.getQuery().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "BigQuery {} '{}' must not contain a path or query", name, url);
    uri.setPath("");
    url = uri.toString();
    if (url.ends_with('/'))
        url.pop_back();
}

void validate(BigQueryConfiguration & configuration)
{
    checkIdentifierPart(configuration.project, "project");
    checkIdentifierPart(configuration.dataset, "dataset");
    checkIdentifierPart(configuration.table, "table");

    bool has_adc_part = !configuration.client_id.empty() || !configuration.client_secret.empty() || !configuration.refresh_token.empty();
    bool has_adc = !configuration.client_id.empty() && !configuration.client_secret.empty() && !configuration.refresh_token.empty();
    if (has_adc_part && !has_adc)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "BigQuery credentials 'client_id', 'client_secret' and 'refresh_token' must be specified together");

    size_t credential_methods = !configuration.access_token.empty();
    credential_methods += !configuration.service_account_key.empty();
    credential_methods += has_adc;

    if (credential_methods == 0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "No credentials specified for BigQuery. Provide one of: 'access_token', 'service_account_key' "
            "(the content of a service account key file in JSON format), or 'client_id' + 'client_secret' + 'refresh_token'");
    if (credential_methods > 1)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Multiple credential methods specified for BigQuery, provide exactly one of: 'access_token', "
            "'service_account_key', or 'client_id' + 'client_secret' + 'refresh_token'");

    if (!configuration.access_token.empty())
        configuration.credentials_kind = BigQueryConfiguration::CredentialsKind::AccessToken;
    else if (!configuration.service_account_key.empty())
        configuration.credentials_kind = BigQueryConfiguration::CredentialsKind::ServiceAccountKey;
    else
        configuration.credentials_kind = BigQueryConfiguration::CredentialsKind::RefreshToken;

    normalizeEndpoint(configuration.base_url, "base_url");
    /// An empty `storage_api_url` means the default endpoint (see `BigQueryConfiguration::getStorageApiUrl`).
    if (!configuration.storage_api_url.empty())
    {
        normalizeEndpoint(configuration.storage_api_url, "storage_api_url");
        /// gRPC reads `%` in a target as URI syntax, so only the characters of a host name and an IP address are accepted:
        /// then `remote_url_allow_hosts` checks the host that is dialed.
        const String host = Poco::URI(configuration.storage_api_url).getHost();
        if (!std::ranges::all_of(host, [](char c) { return isAlphaNumericASCII(c) || std::string_view("-._:[]").contains(c); }))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "BigQuery storage_api_url host {} contains characters which gRPC would read as URI syntax. "
                "Specify a plain host name or IP address",
                quoteString(host));
    }
}

using ConfigurationFields = std::unordered_map<std::string_view, std::variant<String BigQueryConfiguration::*, SecretString BigQueryConfiguration::*>>;

const ConfigurationFields & configurationFields()
{
    static const ConfigurationFields fields =
    {
        {"project", &BigQueryConfiguration::project},
        {"dataset", &BigQueryConfiguration::dataset},
        {"table", &BigQueryConfiguration::table},
        {"access_token", &BigQueryConfiguration::access_token},
        {"service_account_key", &BigQueryConfiguration::service_account_key},
        {"client_id", &BigQueryConfiguration::client_id},
        {"client_secret", &BigQueryConfiguration::client_secret},
        {"refresh_token", &BigQueryConfiguration::refresh_token},
        {"billing_project", &BigQueryConfiguration::billing_project},
        {"base_url", &BigQueryConfiguration::base_url},
        {"storage_api_url", &BigQueryConfiguration::storage_api_url},
        {"token_url", &BigQueryConfiguration::token_url},
    };
    return fields;
}

void setField(BigQueryConfiguration & configuration, const ConfigurationFields::mapped_type & member, const String & value)
{
    std::visit([&](auto field) { configuration.*field = value; }, member);
}

BigQueryConfiguration fromNamedCollection(const NamedCollection & collection)
{
    BigQueryConfiguration configuration;
    validateNamedCollection(
        collection,
        {"project", "dataset", "table"},
        {"access_token", "service_account_key", "client_id", "client_secret", "refresh_token", "billing_project", "base_url",
         "storage_api_url", "token_url"});

    for (const auto & [key, member] : configurationFields())
    {
        String name{key};
        if (collection.has(name))
            setField(configuration, member, collection.get<String>(name));
    }
    return configuration;
}

}

BigQueryConfiguration BigQueryConfiguration::fromArguments(ASTs & args, ContextPtr context, const StorageID * table_id)
{
    BigQueryConfiguration configuration;

    /// `tryGetNamedCollectionWithOverrides` applies repeated `key = value` overrides with
    /// last-wins semantics, so without this check `bigquery(collection, table = 'a', table = 'b')`
    /// would silently target `b`, while the plain-argument branch below (and the documentation)
    /// rejects a repeated key. Enforce the same contract for the named-collection form.
    if (!args.empty() && args.front()->as<ASTIdentifier>())
    {
        std::unordered_set<String> override_keys;
        for (auto it = std::next(args.begin()); it != args.end(); ++it)
        {
            const auto * equals_function = (*it)->as<ASTFunction>();
            if (!equals_function || equals_function->name != "equals" || !equals_function->arguments
                || equals_function->arguments->children.size() != 2)
                continue;
            auto literal_key = evaluateConstantExpressionOrIdentifierAsLiteral(equals_function->arguments->children[0], context);
            auto key = checkAndGetLiteralArgument<String>(literal_key, "key");
            if (!override_keys.emplace(key).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "BigQuery argument '{}' is specified more than once", key);
        }
    }

    if (auto named_collection = tryGetNamedCollectionWithOverrides(args, context, bigQuerySecretArguments(), /*throw_unknown_collection=*/ true, nullptr, table_id))
    {
        configuration = fromNamedCollection(*named_collection);
        /// A collection resolved, so the first argument is the collection name identifier.
        configuration.named_collection_name = args.front()->as<ASTIdentifier &>().name();
    }
    else
    {
        if (args.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "BigQuery requires arguments: {}", USAGE);

        const auto & fields = configurationFields();
        std::vector<String> positional;
        std::unordered_set<std::string_view> provided;
        for (auto & arg : args)
        {
            /// Any argument can be given in the key = value form; they can be interleaved
            /// with the positional ones.
            if (const auto * equals_function = arg->as<ASTFunction>(); equals_function && equals_function->name == "equals")
            {
                auto [key, value] = getKeyValueFromAST(arg, context);
                auto it = fields.find(key);
                if (it == fields.end())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown BigQuery argument '{}'. {}", key, USAGE);
                if (value.getType() != Field::Types::String)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "BigQuery argument '{}' must be a string literal", key);
                if (!provided.emplace(it->first).second)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "BigQuery argument '{}' is specified more than once", key);
                setField(configuration, it->second, value.safeGet<String>());
            }
            else
            {
                if (positional.size() >= 4)
                    throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Too many positional arguments for BigQuery: {}", USAGE);
                arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);
                positional.emplace_back(checkAndGetLiteralArgument<String>(arg, "argument"));
            }
        }

        /// Positional arguments fill the 'project', 'dataset', 'table' and 'access_token'
        /// slots in this order; each slot can be filled at most once.
        static constexpr std::array<std::string_view, 4> positional_slots{"project", "dataset", "table", "access_token"};
        for (size_t i = 0; i < positional.size(); ++i)
        {
            if (!provided.emplace(positional_slots[i]).second)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "BigQuery argument '{}' is specified both positionally and in the key = value form", positional_slots[i]);
            setField(configuration, fields.at(positional_slots[i]), positional[i]);
        }

        if (!provided.contains("project") || !provided.contains("dataset") || !provided.contains("table"))
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "BigQuery requires the 'project', 'dataset' and 'table' arguments: {}", USAGE);
    }

    validate(configuration);
    return configuration;
}

String BigQueryConfiguration::getStorageApiUrl() const
{
    if (!storage_api_url.empty())
        return storage_api_url;
    if (base_url == default_base_url)
        return default_storage_api_url;
    return {};
}

void BigQueryConfiguration::checkHeaders(const ContextPtr & context) const
{
    HTTPHeaderEntries headers;
    if (!access_token.empty())
        headers.emplace_back("Authorization", fmt::format("Bearer {}", access_token));
    if (!billing_project.empty())
        headers.emplace_back("X-Goog-User-Project", billing_project);
    context->getHTTPHeaderFilter().checkHeaders(headers);
}

}
