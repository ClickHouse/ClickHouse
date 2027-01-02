#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Poco/Net/HTTPRequest.h>
#include <Common/Exception.h>
#include <Common/RemoteHostFilter.h>
#include <Common/config_version.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <mutex>
#include <chrono>
#include <unordered_set>
#include <Core/SettingsEnums.h>
#include "config.h"

#if USE_AVRO
#include <Databases/DataLake/RestCatalog.h>
#include <Databases/DataLake/Common.h>
#include <Databases/DataLake/DatabaseDataLakeSettings.h>
#include <Databases/DataLake/HTTPBasedCatalogUtils.h>
#include <base/find_symbols.h>
#include <Core/Settings.h>
#include <Common/escapeForFileName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/Base64.h>
#include <Common/checkStackSize.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/CurrentThread.h>
#include <Common/NetException.h>

#include <IO/ConnectionTimeouts.h>
#include <IO/GCPOAuth.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <IO/parseURI.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <base/sleep.h>
#include <filesystem>

#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Server/HTTP/HTMLForm.h>
#include <Formats/FormatFactory.h>

#include <Poco/String.h>
#include <Poco/URI.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/NetException.h>
#include <Poco/Net/HTTPSClientSession.h>
#include <Poco/Net/SSLManager.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/re2.h>
#include <base/scope_guard.h>
#include <Poco/DateTime.h>
#include <Poco/StringTokenizer.h>
#include <Poco/Timestamp.h>
#include <base/pathToString.h>
#include <fmt/ranges.h>


namespace DB::ErrorCodes
{
    extern const int DATALAKE_DATABASE_ERROR;
    extern const int ICEBERG_COMMIT_REJECTED;
    extern const int ICEBERG_COMMIT_STATE_UNKNOWN;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int FAULT_INJECTED;
    extern const int ACCESS_DENIED;
    extern const int TABLE_ALREADY_EXISTS;
}

namespace DB::Setting
{
    extern const SettingsBool allow_geo_types_in_iceberg;
}

namespace DB::FailPoints
{
    extern const char check_database_datalake_negative[];
    extern const char rest_catalog_create_namespace_http_error[];
    extern const char rest_catalog_lose_request_response[];
    extern const char rest_catalog_skip_namespace_existence_check[];
    extern const char rest_catalog_update_schema_http_error[];
}

namespace ProfileEvents
{
    extern const Event DataLakeRestCatalogCredentialsVended;
    extern const Event DataLakeRestCatalogCredentialsCacheHits;
    extern const Event OneLakeAccessTokenRequests;
    extern const Event OneLakeAccessTokenRequestFailures;
    extern const Event OneLakeAccessTokenRequestMicroseconds;
    extern const Event OneLakeAccessTokenExpirations;
}

namespace DB::DatabaseDataLakeSetting
{
    extern const DatabaseDataLakeSettingsSecretString catalog_credential;
    extern const DatabaseDataLakeSettingsSecretString auth_header;
    extern const DatabaseDataLakeSettingsString onelake_tenant_id;
    extern const DatabaseDataLakeSettingsSecretString onelake_bearer_token;
    extern const DatabaseDataLakeSettingsSecretString onelake_refresh_token;
    extern const DatabaseDataLakeSettingsString onelake_client_id;
    extern const DatabaseDataLakeSettingsSecretString onelake_client_secret;
}

namespace DataLake
{

static constexpr auto CONFIG_ENDPOINT = "config";
static constexpr auto NAMESPACES_ENDPOINT = "namespaces";
/// A token without a known expiration is reported to consumers as expiring this soon,
/// so that they ask for a fresh one on the next request.
static constexpr auto UNKNOWN_EXPIRATION_TOKEN_LIFETIME = std::chrono::minutes(1);
static constexpr auto ONELAKE_DFS_HOST_SUFFIX = ".dfs.fabric.microsoft.com";

DB::HTTPHeaderEntry parseAuthHeader(std::string_view auth_header)
{
    /// Parse a string of format "Authorization: <auth_scheme> <auth_token>"
    /// into a key-value header "Authorization", "<auth_scheme> <auth_token>"

    auto pos = auth_header.find(':');
    if (pos == std::string::npos)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Unexpected format of auth header");

    return DB::HTTPHeaderEntry(auth_header.substr(0, pos), auth_header.substr(pos + 1));
}

namespace
{

String parseTableUuid(const Poco::JSON::Object::Ptr & metadata_object)
{
    if (metadata_object && metadata_object->has("table-uuid"))
        return metadata_object->get("table-uuid").extract<String>();
    return {};
}

/// The container (or bucket) and the object path of a location URI, which is all that
/// identifies the object across the scheme and authority spellings the same storage has:
/// ClickHouse writes `azure://container/path`, OneLake reports it back as
/// `abfss://container@account.dfs.fabric.microsoft.com/path`.
std::pair<std::string_view, std::string_view> splitLocationURI(std::string_view uri)
{
    const auto scheme_end = uri.find("://");
    if (scheme_end != std::string_view::npos)
        uri.remove_prefix(scheme_end + std::string_view("://").size());

    const auto authority_end = uri.find('/');
    auto authority = uri.substr(0, authority_end);
    auto path = authority_end == std::string_view::npos ? std::string_view{} : uri.substr(authority_end + 1);

    const auto account_start = authority.find('@');
    if (account_start != std::string_view::npos)
        authority = authority.substr(0, account_start);

    while (!path.empty() && path.back() == '/')
        path.remove_suffix(1);

    return {authority, path};
}

std::pair<std::string, DB::SecretString> parseCatalogCredential(std::string_view catalog_credential)
{
    /// Parse a string of format "<client_id>:<client_secret>"
    /// into separare strings client_id and client_secret.

    std::string client_id;
    DB::SecretString client_secret;
    if (!catalog_credential.empty())
    {
        auto pos = catalog_credential.find(':');
        if (pos == std::string::npos)
        {
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS, "Unexpected format of catalog credential: "
                "expected client_id and client_secret separated by `:`");
        }
        client_id = catalog_credential.substr(0, pos);
        client_secret = catalog_credential.substr(pos + 1);
    }
    return std::pair(client_id, client_secret);
}

std::string correctAPIURI(const std::string & uri)
{
    if (uri.ends_with("v1"))
        return uri;
    return pathToGenericString(std::filesystem::path(uri) / "v1");
}

/// Percent-encodes every byte of a level outside the RFC 3986 unreserved set and joins the levels with `%1F`.
String encodeNamespaceForURI(const String & namespace_name)
{
    String encoded;
    for (const auto & ch : namespace_name)
    {
        if (ch == '.')
            encoded += "%1F";
        else
            Poco::URI::encode(String(1, ch), "#&+/:;=?@", encoded);
    }
    return encoded;
}

/// The levels that `parseNamespaces` joins with a dot. The last one can be empty: `a.` is `["a", ""]`.
std::vector<String> splitNamespaceLevels(const String & namespace_name)
{
    std::vector<String> levels;
    splitInto<'.'>(levels, namespace_name);
    if (namespace_name.ends_with('.'))
        levels.emplace_back();
    return levels;
}

Poco::JSON::Array::Ptr namespaceToJSON(const String & namespace_name)
{
    /// TODO: a level that contains a dot cannot be expressed. The levels are joined with a dot
    /// in `parseNamespaces`, so this split mirrors that join and `encodeNamespaceForURI`.
    Poco::JSON::Array::Ptr result = new Poco::JSON::Array;
    for (const auto & level : splitNamespaceLevels(namespace_name))
        result->add(level);
    return result;
}

/// A 404 status alone does not separate a namespace that is gone from an endpoint the catalog does
/// not serve: both answer the same status. Only the Iceberg REST error `type` names the cause, so a
/// body that is absent, unparseable or typed as anything else is not a vanished namespace.
///
/// Google APIs (BigLake) answer with the `google.rpc.Status` error model instead, whose typed field is
/// `status`, e.g. `{"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND"}}`.
/// The callers only ask about a listing scoped to one namespace, so that entity is the namespace. A route
/// Google does not serve answers with an HTML page instead, which still does not match.
bool isNamespaceNotFound(const DB::HTTPException & e)
{
    if (e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTPStatus::HTTP_NOT_FOUND)
        return false;

    try
    {
        Poco::JSON::Parser parser;
        const auto response = parser.parse(e.getResponseBody()).extract<Poco::JSON::Object::Ptr>();
        const auto error = response->getObject("error");
        if (!error)
            return false;
        if (error->has("type"))
            return error->getValue<String>("type") == "NoSuchNamespaceException";
        return error->has("status") && error->getValue<String>("status") == "NOT_FOUND";
    }
    catch (...) /// Ok: `false` leaves the 404 to be reported by the caller.
    {
        return false;
    }
}

std::unordered_set<std::string> getAllowedBigLakeMetadataServiceHosts(
    const Poco::Util::AbstractConfiguration & config)
{
    static constexpr auto SECTION = "iceberg_biglake_metadata_service_hosts";
    std::unordered_set<std::string> allowed;
    if (!config.has(SECTION))
        return allowed;

    std::vector<std::string> keys;
    config.keys(SECTION, keys);
    for (const auto & key : keys)
        allowed.insert(config.getString(std::string(SECTION) + "." + key));
    return allowed;
}


}

std::string RestCatalog::Config::toString() const
{
    DB::WriteBufferFromOwnString wb;

    if (!prefix.empty())
        wb << "prefix: " << prefix.string() << ", ";

    if (!default_base_location.empty())
        wb << "default_base_location: " << default_base_location << ", ";

    if (!uri.empty())
        wb << "uri: " << uri.string() << ", ";

    if (!storage_endpoint.empty())
        wb << "storage_endpoint: " << storage_endpoint << ", ";

    return wb.str();
}

RestCatalog::RestCatalog(
    const std::string & warehouse_,
    const std::string & base_url_,
    std::string_view catalog_credential_,
    const std::string & auth_scope_,
    std::string_view auth_header_,
    const std::string & oauth_server_uri_,
    bool oauth_server_use_request_body_,
    bool flat_namespaces_,
    DB::ContextPtr context_,
    DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_)
    : ICatalog(warehouse_)
    , DB::WithContext(context_)
    , base_url(correctAPIURI(base_url_))
    , log(getLogger("RestCatalog(" + warehouse_ + ")"))
    , auth_scope(auth_scope_)
    , oauth_server_uri(oauth_server_uri_)
    , oauth_server_use_request_body(oauth_server_use_request_body_)
    , flat_namespaces(flat_namespaces_)
    , snapshot_loading_mode(snapshot_loading_mode_)
{
    CatalogState initial_state;
    if (!catalog_credential_.empty())
    {
        std::tie(initial_state.client_id, initial_state.client_secret) = parseCatalogCredential(catalog_credential_);
        update_token_if_expired = true;
    }
    else if (!auth_header_.empty())
    {
        initial_state.auth_header = parseAuthHeader(auth_header_);
        validateAuthHeaders(initial_state.auth_header.value());
    }
    /// `loadConfig` reaches the virtual `createReadBuffer`, but no catalog constructed through this
    /// ctor (`OneLakeCatalog`, `BigLakeCatalog`) overrides it, so the base implementation is the intended
    /// target. `S3TablesCatalog` overrides it and uses the separate ctor, calling `loadConfig` afterwards.
    /// NOLINTNEXTLINE(clang-analyzer-optin.cplusplus.VirtualCall)
    initial_state.config = loadConfig(initial_state);
    state.set(std::make_unique<const CatalogState>(std::move(initial_state)));
}

RestCatalog::RestCatalog(
    const std::string & warehouse_,
    const std::string & base_url_,
    const std::string & auth_scope_,
    const std::string & oauth_server_uri_,
    bool oauth_server_use_request_body_,
    bool flat_namespaces_,
    DB::ContextPtr context_,
    DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_)
    : ICatalog(warehouse_)
    , DB::WithContext(context_)
    , base_url(correctAPIURI(base_url_))
    , log(getLogger("RestCatalog(" + warehouse_ + ")"))
    , auth_scope(auth_scope_)
    , oauth_server_uri(oauth_server_uri_)
    , oauth_server_use_request_body(oauth_server_use_request_body_)
    , flat_namespaces(flat_namespaces_)
    , snapshot_loading_mode(snapshot_loading_mode_)
{
}


RestCatalog::Config RestCatalog::loadConfig(const CatalogState & catalog_state, const std::optional<DB::HTTPHeaderEntries> & auth_headers)
{
    chassert(catalog_state.config.uri.empty());
    Poco::URI::QueryParameters params = {{"warehouse", warehouse}};
    auto buf = createReadBuffer(catalog_state, CONFIG_ENDPOINT, params, /* headers */ {}, auth_headers);

    std::string json_str;
    readJSONObjectPossiblyInvalid(json_str, *buf);

    LOG_DEBUG(log, "Received catalog configuration settings: {}", json_str);

    Poco::JSON::Parser parser;
    Poco::Dynamic::Var json = parser.parse(json_str);
    const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

    Config result;

    auto defaults_object = object->get("defaults").extract<Poco::JSON::Object::Ptr>();
    parseCatalogConfigurationSettings(defaults_object, result, result.default_snapshot_loading_mode);

    auto overrides_object = object->get("overrides").extract<Poco::JSON::Object::Ptr>();
    parseCatalogConfigurationSettings(overrides_object, result, result.override_snapshot_loading_mode);

    /// A `uri` on another host is ignored: the requests must not go elsewhere than the database URL.
    if (const auto uri = overrides_object ? overrides_object->optValue<String>("uri", "") : ""; !uri.empty())
    {
        const auto override_uri = DB::parseURI(uri);
        const auto database_uri = DB::parseURI(base_url.string());
        if (override_uri.getScheme() == database_uri.getScheme() && override_uri.getHost() == database_uri.getHost()
            && override_uri.getPort() == database_uri.getPort())
        {
            result.uri = correctAPIURI(uri);
        }
        else
        {
            LOG_WARNING(
                log,
                "Ignoring `uri` '{}' in the `overrides` of the catalog configuration: it is not on the scheme, host and port "
                "of the database URL '{}'",
                uri,
                base_url.string());
        }
    }

    auto warn_if_unknown = [&](std::string_view section, const std::string & mode)
    {
        if (!mode.empty() && mode != "all" && mode != "refs")
            LOG_WARNING(
                log,
                "Unknown `snapshot-loading-mode` '{}' in the `{}` of the catalog configuration, it is treated as `all`",
                mode,
                section);
    };
    warn_if_unknown("defaults", result.default_snapshot_loading_mode);
    warn_if_unknown("overrides", result.override_snapshot_loading_mode);

    LOG_DEBUG(log, "Parsed catalog configuration settings: {}", result.toString());
    return result;
}

void RestCatalog::parseCatalogConfigurationSettings(
    const Poco::JSON::Object::Ptr & object, Config & result, std::string & snapshot_loading_mode)
{
    if (!object)
        return;

    if (object->has("prefix"))
        result.prefix = object->get("prefix").extract<String>();

    if (object->has("default-base-location"))
        result.default_base_location = object->get("default-base-location").extract<String>();

    /// An empty or `null` value in `overrides` unsets the endpoint from `defaults`.
    if (object->has("s3.endpoint"))
        result.storage_endpoint = object->optValue<std::string>("s3.endpoint", "");

    snapshot_loading_mode = Poco::toLower(object->optValue<std::string>("snapshot-loading-mode", ""));
}

void RestCatalog::validateAuthHeaders(const DB::HTTPHeaderEntry & header) const
{
    /// `registerDatabaseDataLake` validates `auth_header` on CREATE only, so that a database
    /// persisted with a forbidden or malformed header does not block server startup on ATTACH.
    /// The catalog is built lazily on first use instead; this is where the user-provided
    /// `auth_header` first becomes a header sent to the catalog, so enforce `http_forbid_headers`
    /// here, before `loadConfig` issues any request. Mirrors the CREATE-path check: a copy is
    /// validated and the original parsed header is kept.
    DB::HTTPHeaderEntries header_to_check{header};
    getContext()->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(header_to_check);
}

DB::HTTPHeaderEntries RestCatalog::getAuthHeaders(const CatalogState & catalog_state, bool update_token) const
{
    fiu_do_on(DB::FailPoints::check_database_datalake_negative,
    {
        throw DB::Exception(DB::ErrorCodes::FAULT_INJECTED, "Injecting fault when checking database");
    });

    /// Option 1: user specified auth header manually.
    /// Header has format: 'Authorization: <scheme> <token>'.
    if (catalog_state.auth_header.has_value())
    {
        return DB::HTTPHeaderEntries{catalog_state.auth_header.value()};
    }

    /// Option 2: user provided grant_type and client credentials for OAuthClientCredentialsRequest.
    /// https://github.com/apache/iceberg/blob/3badfe0c1fcf0c0adfc7aa4a10f0b50365c48cf9/open-api/rest-catalog-open-api.yaml#L3498C5-L3498C34
    /// Horizon accepts a secret-only credential (PAT/JWT as `client_secret` with empty `client_id`).
    if (!catalog_state.client_id.empty() || !catalog_state.client_secret.empty())
    {
        /// The cached token may have been minted with other credentials than the ones in
        /// `catalog_state` (e.g. right after `ALTER DATABASE ... MODIFY SETTING`); then the
        /// request fails with 401/403 and is retried with `update_token = true`, fetching
        /// a token with the snapshot's credentials.
        auto current = access_token.get();
        if (!current || update_token || current->isExpired())
        {
            access_token.set(std::make_unique<AccessToken>(retrieveAccessToken(catalog_state.client_id, catalog_state.client_secret)));
            current = access_token.get();
        }

        DB::HTTPHeaderEntries headers;
        headers.emplace_back("Authorization", fmt::format("Bearer {}", current->token));
        return headers;
    }
    return {};
}

OneLakeCatalog::OneLakeCatalog(
    const std::string & warehouse_,
    const std::string & base_url_,
    const std::string & onelake_tenant_id,
    const std::string & onelake_client_id,
    std::string_view onelake_client_secret,
    std::string_view bearer_token_,
    std::string_view refresh_token_,
    const std::string & auth_scope_,
    const std::string & oauth_server_uri_,
    bool oauth_server_use_request_body_,
    bool flat_namespaces_,
    DB::ContextPtr context_,
    DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_)
    : RestCatalog(
        warehouse_, base_url_, auth_scope_, oauth_server_uri_, oauth_server_use_request_body_, flat_namespaces_, context_,
        snapshot_loading_mode_)
{
    CatalogState initial_state;
    initial_state.tenant_id = onelake_tenant_id;
    switch (getAuthMode(bearer_token_, refresh_token_))
    {
        case AuthMode::BearerToken:
        {
            /// Pre-obtained token scoped to https://storage.azure.com. Used for both catalog header
            /// and Azure Blob access. Does not support refresh.
            initial_state.bearer_token = bearer_token_;
            initial_state.auth_header = DB::HTTPHeaderEntry("Authorization", fmt::format("Bearer {}", bearer_token_));
            validateAuthHeaders(initial_state.auth_header.value());
            break;
        }
        case AuthMode::RefreshToken:
        {
            /// Entra ID refresh token: access tokens are obtained with it on demand and
            /// renewed transparently when they expire (see `getValidAccessToken`).
            initial_state.refresh_token = refresh_token_;
            initial_state.client_id = onelake_client_id;
            initial_state.client_secret = onelake_client_secret;
            update_token_if_expired = true;
            break;
        }
        case AuthMode::ClientCredentials:
        {
            initial_state.client_id = onelake_client_id;
            initial_state.client_secret = onelake_client_secret;
            update_token_if_expired = true;
            break;
        }
    }
    initial_state.config = loadConfig(initial_state);
    state.set(std::make_unique<const CatalogState>(std::move(initial_state)));
}

void RestCatalog::validateSettingsChangesImpl(
    const DB::SettingsChanges & changes,
    const std::unordered_set<std::string> & alterable_settings,
    const std::string & auth_mode_description)
{
    for (const auto & change : changes)
    {
        if (alterable_settings.empty())
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS,
                "Setting `{}` cannot be altered for a {}: the database was created without authentication settings",
                change.name,
                auth_mode_description);

        if (!alterable_settings.contains(change.name))
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS,
                "Setting `{}` cannot be altered for a {} "
                "(the authentication mode is fixed when the database is created; "
                "alterable settings are: {})",
                change.name,
                auth_mode_description,
                fmt::join(alterable_settings, ", "));

        if (change.value.getType() != DB::Field::Types::String)
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Setting `{}` must be a string", change.name);

        if (change.value.safeGet<String>().empty())
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Setting `{}` cannot be set to an empty value", change.name);
    }
}

void RestCatalog::validateSettingsChanges(const DB::SettingsChanges & changes, bool credential_mode, bool header_mode)
{
    static const std::unordered_set<std::string> credential_mode_settings = {
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::catalog_credential)};
    static const std::unordered_set<std::string> header_mode_settings = {
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::auth_header)};
    static const std::unordered_set<std::string> no_auth_settings = {};

    if (credential_mode)
        validateSettingsChangesImpl(changes, credential_mode_settings, "REST catalog with catalog credential authentication");
    else if (header_mode)
        validateSettingsChangesImpl(changes, header_mode_settings, "REST catalog with auth header authentication");
    else
        validateSettingsChangesImpl(changes, no_auth_settings, "REST catalog");
}

struct RestCatalog::PreparedAuthChanges : ICatalog::PreparedSettingsChanges
{
    std::unique_ptr<const CatalogState> new_state;
    /// Set only when the OAuth credentials changed.
    std::unique_ptr<AccessToken> new_access_token;
};

ICatalog::PreparedSettingsChangesPtr RestCatalog::prepareSettingsChanges(const DB::SettingsChanges & changes)
{
    const auto old_state = state.get();
    CatalogState new_state = *old_state;

    auto prepared = std::make_unique<PreparedAuthChanges>();
    std::optional<DB::HTTPHeaderEntries> new_auth_headers;
    applySettingsChangesToState(changes, *old_state, new_state, new_auth_headers, prepared->new_access_token);

    /// The config was loaded with the old credentials; the new ones may resolve the
    /// warehouse to a different prefix or base location, so reload it before publishing.
    /// From the `uri` override, Nessie would answer for its default branch instead of the one of `base_url`.
    new_state.config = {};
    new_state.config = loadConfig(new_state, new_auth_headers);
    prepared->new_state = std::make_unique<const CatalogState>(std::move(new_state));
    return prepared;
}

void RestCatalog::commitSettingsChanges(ICatalog::PreparedSettingsChangesPtr prepared)
{
    auto * prepared_auth = dynamic_cast<PreparedAuthChanges *>(prepared.get());
    if (!prepared_auth || !prepared_auth->new_state)
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Settings changes to commit were not prepared by this catalog");

    /// Publish the state and clear the cache atomically, so a cache lookup never sees entries of an older state.
    std::lock_guard lock(credentials_cache_mutex);
    state.set(std::move(prepared_auth->new_state));
    if (prepared_auth->new_access_token)
        access_token.set(std::move(prepared_auth->new_access_token));
    credentials_cache.clear();
}

void RestCatalog::setVendedCredentialsCacheTTL(std::chrono::seconds ttl)
{
    std::lock_guard lock(credentials_cache_mutex);
    if (ttl != vended_credentials_cache_ttl)
    {
        vended_credentials_cache_ttl = ttl;
        credentials_cache.clear();
    }
}

void RestCatalog::applySettingsChangesToState(
    const DB::SettingsChanges & changes,
    const CatalogState & old_state,
    CatalogState & new_state,
    std::optional<DB::HTTPHeaderEntries> & new_auth_headers,
    std::unique_ptr<AccessToken> & new_access_token)
{
    /// Secret-only credentials (Horizon PAT/JWT) also count as credential mode.
    const bool credential_mode = !old_state.client_id.empty() || !old_state.client_secret.empty();
    const bool header_mode = old_state.auth_header.has_value();

    validateSettingsChanges(changes, credential_mode, header_mode);

    for (const auto & change : changes)
    {
        if (change.name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::catalog_credential))
        {
            std::tie(new_state.client_id, new_state.client_secret) = parseCatalogCredential(change.value.safeGet<String>());
        }
        else if (change.name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::auth_header))
        {
            new_state.auth_header = parseAuthHeader(change.value.safeGet<String>());
            validateAuthHeaders(new_state.auth_header.value());
        }
        else
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unexpected setting `{}` after validation", change.name);
    }

    if (credential_mode && (new_state.client_id != old_state.client_id || new_state.client_secret != old_state.client_secret))
    {
        /// Eagerly fetch a token with the not-yet-published credentials: wrong credentials
        /// fail the ALTER right here, and the config reload authenticates with that token
        /// instead of the cached one.
        new_access_token = std::make_unique<AccessToken>(retrieveAccessToken(new_state.client_id, new_state.client_secret));
        new_auth_headers = DB::HTTPHeaderEntries{{"Authorization", fmt::format("Bearer {}", new_access_token->token)}};
    }
}

/// OneLake can report a namespace location without a scheme, as `<workspace>/<path>`. The workspace is the
/// container, and the account is the first label of the catalog host (`onelake` for `onelake.table.fabric.microsoft.com`).
std::optional<std::string> OneLakeCatalog::getDefaultTableLocation(
    const std::string & namespace_name,
    const std::string & table_name) const
{
    auto location = RestCatalog::getDefaultTableLocation(namespace_name, table_name);
    if (!location || location->contains("://"))
        return location;

    std::string_view relative_location = *location;
    while (relative_location.starts_with('/'))
        relative_location.remove_prefix(1);

    const auto container_end = relative_location.find('/');
    if (container_end == std::string_view::npos)
        return std::nullopt;

    const auto catalog_host = DB::parseURI(base_url.string()).getHost();
    const auto account = catalog_host.substr(0, catalog_host.find('.'));
    if (account.empty())
        return std::nullopt;

    return fmt::format(
        "abfss://{}@{}{}/{}",
        relative_location.substr(0, container_end),
        account,
        ONELAKE_DFS_HOST_SUFFIX,
        relative_location.substr(container_end + 1));
}

DB::HTTPHeaderEntries OneLakeCatalog::getAuthHeaders(const CatalogState & catalog_state, bool update_token) const
{
    DB::HTTPHeaderEntries headers;
    if (!catalog_state.refresh_token.empty())
    {
        const auto token = getValidAccessToken(catalog_state, update_token);
        headers.emplace_back("Authorization", fmt::format("Bearer {}", token.token));
    }
    else
    {
        headers = RestCatalog::getAuthHeaders(catalog_state, update_token);
    }
    headers.emplace_back("User-Agent", fmt::format("ClickHouse/{}{} OneLake-Catalog", VERSION_STRING, VERSION_OFFICIAL));
    return headers;
}

AccessToken OneLakeCatalog::getValidAccessToken(const CatalogState & catalog_state, bool force_update) const
{
    auto current = access_token.get();
    if (!current || force_update || current->isExpired())
    {
        if (current && !force_update && current->isExpired())
            ProfileEvents::increment(ProfileEvents::OneLakeAccessTokenExpirations);
        access_token.set(std::make_unique<AccessToken>(retrieveAccessTokenViaRefreshToken(catalog_state)));
        current = access_token.get();
    }
    return *current;
}

std::pair<DB::SecretString, std::chrono::system_clock::time_point> OneLakeCatalog::getCurrentAccessToken() const
{
    const auto state_snapshot = state.get();
    const auto token = getValidAccessToken(*state_snapshot, /* force_update */ false);
    /// A token without a known expiration is reported as expiring shortly, so that the
    /// consumer (the Azure SDK credential cache) asks for a fresh one on the next request.
    const auto expires_on = token.expires_at.value_or(std::chrono::system_clock::now() + UNKNOWN_EXPIRATION_TOKEN_LIFETIME);
    return {token.token, expires_on};
}

void OneLakeCatalog::validateSettingsChanges(const DB::SettingsChanges & changes, AuthMode auth_mode)
{
    static const std::unordered_set<std::string> bearer_mode_settings = {
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_tenant_id),
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_bearer_token)};
    static const std::unordered_set<std::string> refresh_mode_settings = {
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_tenant_id),
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_refresh_token),
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_client_id),
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_client_secret)};
    static const std::unordered_set<std::string> client_mode_settings = {
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_tenant_id),
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_client_id),
        DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_client_secret)};

    const auto & alterable_settings = auth_mode == AuthMode::BearerToken ? bearer_mode_settings
        : auth_mode == AuthMode::RefreshToken ? refresh_mode_settings
                                              : client_mode_settings;
    const auto * auth_mode_description = auth_mode == AuthMode::BearerToken ? "OneLake catalog with bearer token authentication"
        : auth_mode == AuthMode::RefreshToken ? "OneLake catalog with refresh token authentication"
                                              : "OneLake catalog with client credentials authentication";

    RestCatalog::validateSettingsChangesImpl(changes, alterable_settings, auth_mode_description);
}

void OneLakeCatalog::applySettingsChangesToState(
    const DB::SettingsChanges & changes,
    const CatalogState & old_state,
    CatalogState & new_state,
    std::optional<DB::HTTPHeaderEntries> & new_auth_headers,
    std::unique_ptr<AccessToken> & new_access_token)
{
    const auto auth_mode = getAuthMode(old_state.bearer_token, old_state.refresh_token);

    validateSettingsChanges(changes, auth_mode);

    for (const auto & change : changes)
    {
        if (change.name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_tenant_id))
            new_state.tenant_id = change.value.safeGet<String>();
        else if (change.name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_bearer_token))
            new_state.bearer_token = change.value.safeGet<String>();
        else if (change.name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_refresh_token))
            new_state.refresh_token = change.value.safeGet<String>();
        else if (change.name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_client_id))
            new_state.client_id = change.value.safeGet<String>();
        else if (change.name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::onelake_client_secret))
            new_state.client_secret = change.value.safeGet<String>();
        else
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unexpected setting `{}` after validation", change.name);
    }

    if (auth_mode == AuthMode::BearerToken)
    {
        new_state.auth_header = DB::HTTPHeaderEntry("Authorization", fmt::format("Bearer {}", new_state.bearer_token));
        validateAuthHeaders(new_state.auth_header.value());
    }
    else if (auth_mode == AuthMode::RefreshToken)
    {
        /// Eagerly redeem the not-yet-published refresh token: an expired or revoked token
        /// fails the ALTER right here, and the config reload authenticates with the fresh
        /// access token instead of the cached one.
        new_access_token = std::make_unique<AccessToken>(retrieveAccessTokenViaRefreshToken(new_state));
        new_auth_headers = DB::HTTPHeaderEntries{{"Authorization", fmt::format("Bearer {}", new_access_token->token)}};
    }
    else if (new_state.client_id != old_state.client_id || new_state.client_secret != old_state.client_secret)
    {
        /// Eagerly fetch a token with the not-yet-published credentials: wrong credentials
        /// fail the ALTER right here, and the config reload authenticates with that token
        /// instead of the cached one.
        new_access_token = std::make_unique<AccessToken>(retrieveAccessToken(new_state.client_id, new_state.client_secret));
        new_auth_headers = DB::HTTPHeaderEntries{{"Authorization", fmt::format("Bearer {}", new_access_token->token)}};
    }
}

std::pair<std::string, DB::SecretString> HorizonCatalog::parseHorizonCredential(std::string_view catalog_credential)
{
    /// Always secret-only. Snowflake PATs may contain `:`, so we must not split like RestCatalog.
    return {"", DB::SecretString(catalog_credential)};
}

HorizonCatalog::HorizonCatalog(
    const std::string & warehouse_,
    const std::string & base_url_,
    std::string_view catalog_credential_,
    const std::string & auth_scope_,
    std::string_view auth_header_,
    const std::string & oauth_server_uri_,
    bool oauth_server_use_request_body_,
    bool flat_namespaces_,
    DB::ContextPtr context_,
    DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_)
    : RestCatalog(
        warehouse_, base_url_, auth_scope_, oauth_server_uri_, oauth_server_use_request_body_, flat_namespaces_, context_,
        snapshot_loading_mode_)
{
    CatalogState initial_state;
    if (!catalog_credential_.empty())
    {
        std::tie(initial_state.client_id, initial_state.client_secret) = parseHorizonCredential(catalog_credential_);
        if (initial_state.client_id.empty() && initial_state.client_secret.empty())
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Horizon catalog credential is empty");
        update_token_if_expired = true;
    }
    else if (!auth_header_.empty())
    {
        initial_state.auth_header = parseAuthHeader(auth_header_);
        validateAuthHeaders(initial_state.auth_header.value());
    }
    else
    {
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Horizon catalog requires either `catalog_credential` (PAT or key-pair JWT as OAuth client_secret) "
            "or `auth_header` (Authorization: Bearer <token>)");
    }

    initial_state.config = loadConfig(initial_state);
    state.set(std::make_unique<const CatalogState>(std::move(initial_state)));
}

void HorizonCatalog::validateSettingsChanges(const DB::SettingsChanges & changes, bool credential_mode, bool header_mode)
{
    RestCatalog::validateSettingsChanges(changes, credential_mode, header_mode);
}

void HorizonCatalog::applySettingsChangesToState(
    const DB::SettingsChanges & changes,
    const CatalogState & old_state,
    CatalogState & new_state,
    std::optional<DB::HTTPHeaderEntries> & new_auth_headers,
    std::unique_ptr<AccessToken> & new_access_token)
{
    const bool credential_mode = !old_state.client_id.empty() || !old_state.client_secret.empty();
    const bool header_mode = old_state.auth_header.has_value();

    validateSettingsChanges(changes, credential_mode, header_mode);

    for (const auto & change : changes)
    {
        if (change.name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::catalog_credential))
        {
            std::tie(new_state.client_id, new_state.client_secret) = parseHorizonCredential(change.value.safeGet<String>());
        }
        else if (change.name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::auth_header))
        {
            new_state.auth_header = parseAuthHeader(change.value.safeGet<String>());
            validateAuthHeaders(new_state.auth_header.value());
        }
        else
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unexpected setting `{}` after validation", change.name);
    }

    if (credential_mode && (new_state.client_id != old_state.client_id || new_state.client_secret != old_state.client_secret))
    {
        new_access_token = std::make_unique<AccessToken>(retrieveAccessToken(new_state.client_id, new_state.client_secret));
        new_auth_headers = DB::HTTPHeaderEntries{{"Authorization", fmt::format("Bearer {}", new_access_token->token)}};
    }
}

namespace
{

[[maybe_unused]] const bool rest_settings_alter_validator_registered = []
{
    CatalogSettingsAlterValidatorFactory::instance().registerValidator(
        DB::DatabaseDataLakeCatalogType::ICEBERG_REST,
        [](const DB::DatabaseDataLakeSettings & current_settings, const DB::SettingsChanges & changes)
        {
            const bool credential_mode = !current_settings[DB::DatabaseDataLakeSetting::catalog_credential].value.empty();
            const bool header_mode = !current_settings[DB::DatabaseDataLakeSetting::auth_header].value.empty();
            RestCatalog::validateSettingsChanges(changes, credential_mode, header_mode);
        });
    return true;
}();

[[maybe_unused]] const bool onelake_settings_alter_validator_registered = []
{
    CatalogSettingsAlterValidatorFactory::instance().registerValidator(
        DB::DatabaseDataLakeCatalogType::ICEBERG_ONELAKE,
        [](const DB::DatabaseDataLakeSettings & current_settings, const DB::SettingsChanges & changes)
        {
            const auto auth_mode = OneLakeCatalog::getAuthMode(
                current_settings[DB::DatabaseDataLakeSetting::onelake_bearer_token].value,
                current_settings[DB::DatabaseDataLakeSetting::onelake_refresh_token].value);
            OneLakeCatalog::validateSettingsChanges(changes, auth_mode);
        });
    return true;
}();

[[maybe_unused]] const bool horizon_settings_alter_validator_registered = []
{
    CatalogSettingsAlterValidatorFactory::instance().registerValidator(
        DB::DatabaseDataLakeCatalogType::ICEBERG_HORIZON,
        [](const DB::DatabaseDataLakeSettings & current_settings, const DB::SettingsChanges & changes)
        {
            const bool credential_mode = !current_settings[DB::DatabaseDataLakeSetting::catalog_credential].value.empty();
            const bool header_mode = !current_settings[DB::DatabaseDataLakeSetting::auth_header].value.empty();
            HorizonCatalog::validateSettingsChanges(changes, credential_mode, header_mode);
        });
    return true;
}();

}

AccessToken RestCatalog::retrieveAccessToken(const std::string & client_id, std::string_view client_secret) const
{
    static constexpr auto oauth_tokens_endpoint = "oauth/tokens";

    /// TODO:
    /// 1. support oauth2-server-uri
    /// https://github.com/apache/iceberg/blob/918f81f3c3f498f46afcea17c1ac9cdc6913cb5c/open-api/rest-catalog-open-api.yaml#L183C82-L183C99

    Poco::URI url;
    String body;

    if (oauth_server_uri.empty() && !oauth_server_use_request_body)
    {
        url = DB::parseURI(pathToGenericString(base_url / oauth_tokens_endpoint));

        Poco::URI::QueryParameters params = {
            {"grant_type", "client_credentials"},
            {"scope", auth_scope},
            {"client_secret", String(client_secret)},
        };
        /// Snowflake Horizon OAuth uses secret-only credentials (PAT/JWT); omit empty client_id.
        if (!client_id.empty())
            params.emplace_back("client_id", client_id);
        url.setQueryParameters(params);
    }
    else
    {
        String encoded_auth_scope;
        String encoded_client_secret;
        Poco::URI::encode(auth_scope, auth_scope, encoded_auth_scope);
        Poco::URI::encode(client_secret, client_secret, encoded_client_secret);

        body = fmt::format(
            "grant_type=client_credentials&scope={}&client_secret={}",
            encoded_auth_scope, encoded_client_secret);
        if (!client_id.empty())
        {
            String encoded_client_id;
            Poco::URI::encode(client_id, client_id, encoded_client_id);
            body += "&client_id=" + encoded_client_id;
        }

        if (oauth_server_uri.empty())
            url = DB::parseURI(pathToGenericString(base_url / oauth_tokens_endpoint));
        else
            url = DB::parseURI(oauth_server_uri);
    }

    return requestOAuthToken(getContext(), url, body);
}

AccessToken OneLakeCatalog::retrieveAccessTokenViaRefreshToken(const CatalogState & catalog_state) const
{
    ProfileEvents::increment(ProfileEvents::OneLakeAccessTokenRequests);
    Stopwatch watch;
    bool success = false;
    SCOPE_EXIT({
        ProfileEvents::increment(ProfileEvents::OneLakeAccessTokenRequestMicroseconds, watch.elapsedMicroseconds());
        if (!success)
            ProfileEvents::increment(ProfileEvents::OneLakeAccessTokenRequestFailures);
    });

    /// https://learn.microsoft.com/en-us/entra/identity-platform/v2-oauth2-auth-code-flow#refresh-the-access-token
    /// Unlike `retrieveAccessToken`, `oauth_server_use_request_body` is not consulted here:
    /// the refresh token grant always sends parameters in the request body, whether it goes
    /// to the default Entra ID token endpoint (which accepts nothing else) or to a custom
    /// `oauth_server_uri`. The query-parameter flavor is not implemented for this grant, so
    /// `oauth_server_use_request_body = 0` is rejected for refresh-token databases when they
    /// are created.
    Poco::URI url;
    if (!oauth_server_uri.empty())
        url = DB::parseURI(oauth_server_uri);
    else
        url = DB::parseURI(fmt::format("https://login.microsoftonline.com/{}/oauth2/v2.0/token", catalog_state.tenant_id));

    String encoded_auth_scope;
    String encoded_client_id;
    String encoded_client_secret;
    String encoded_refresh_token;
    Poco::URI::encode(auth_scope, auth_scope, encoded_auth_scope);
    Poco::URI::encode(catalog_state.client_id, catalog_state.client_id, encoded_client_id);
    Poco::URI::encode(catalog_state.client_secret, catalog_state.client_secret, encoded_client_secret);
    Poco::URI::encode(catalog_state.refresh_token, catalog_state.refresh_token, encoded_refresh_token);

    String body = fmt::format(
        "grant_type=refresh_token&scope={}&client_id={}&refresh_token={}",
        encoded_auth_scope, encoded_client_id, encoded_refresh_token);
    /// Only confidential app registrations have a secret; public clients must not send one.
    if (!catalog_state.client_secret.empty())
        body += "&client_secret=" + encoded_client_secret;

    const auto & context = getContext();
    context->getRemoteHostFilter().checkHostAndPort(url.getHost(), std::to_string(url.getPort()));
    auto timeouts = DB::ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings());
    auto session = makeHTTPSession(DB::HTTPConnectionGroupType::HTTP, url, timeouts, {});

    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_POST, url.getPathAndQuery(),
                                Poco::Net::HTTPMessage::HTTP_1_1);
    request.setContentType("application/x-www-form-urlencoded");
    request.setContentLength(body.size());
    request.set("Accept", "application/json");

    auto request_body = DB::sendHTTPRequest(*session, request);
    DB::writeString(body, *request_body);
    request_body->finalize();

    Poco::Net::HTTPResponse response;
    auto response_body = DB::receiveHTTPResponse(*session, response);

    std::string json_str;
    DB::readStringUntilEOF(json_str, *response_body);

    if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
    {
        String error;
        String error_description;
        try
        {
            Poco::JSON::Parser parser;
            Poco::Dynamic::Var res_json = parser.parse(json_str);
            const Poco::JSON::Object::Ptr & object = res_json.extract<Poco::JSON::Object::Ptr>();
            if (object->has("error"))
                error = object->getValue<String>("error");
            if (object->has("error_description"))
                error_description = object->getValue<String>("error_description");
        }
        catch (...)
        {
            error_description = json_str;
            LOG_ERROR(log, "Received broken json in access token response from rest catalog (url: {})", url.toString());
        }

        if (error == "invalid_grant")
            throw DB::Exception(
                DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
                "OneLake refresh token is expired or revoked: {}. "
                "Provide a fresh token with ALTER DATABASE ... MODIFY SETTING onelake_refresh_token = '<token>'",
                error_description);

        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Failed to redeem OneLake refresh token (HTTP status {}, error '{}'): {}",
            static_cast<int>(response.getStatus()), error, error_description);
    }

    Poco::JSON::Parser parser;
    Poco::Dynamic::Var res_json = parser.parse(json_str);
    const Poco::JSON::Object::Ptr & object = res_json.extract<Poco::JSON::Object::Ptr>();

    AccessToken token;
    token.token = object->get("access_token").extract<String>();

    if (object->has("expires_in"))
    {
        Int64 expires_in = object->getValue<Int64>("expires_in");
        token.expires_at = std::chrono::system_clock::now() + std::chrono::seconds(expires_in * 9 / 10);
    }

    /// The response also carries a rotated `refresh_token`. It is deliberately ignored:
    /// only the token provided in CREATE/ALTER is stored and persisted, and Entra ID does
    /// not revoke it on use, so it stays valid for its full lifetime (90 days by default).
    /// Once it expires, the user rotates it with `ALTER DATABASE ... MODIFY SETTING`.
    success = true;
    return token;
}

BigLakeCatalog::BigLakeCatalog(
    const std::string & warehouse_,
    const std::string & base_url_,
    const std::string & google_project_id_,
    const std::string & google_service_account_,
    const std::string & google_metadata_service_,
    const std::string & google_adc_client_id_,
    std::string_view google_adc_client_secret_,
    std::string_view google_adc_refresh_token_,
    const std::string & google_adc_quota_project_id_,
    std::string_view google_service_account_key_,
    DB::ContextPtr context_,
    bool allow_server_credentials_in_user_queries_,
    DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_)
    : RestCatalog(warehouse_, base_url_, "", "", false, /* flat_namespaces */false, context_, snapshot_loading_mode_)
    , google_project_id(google_project_id_)
    , google_service_account(google_service_account_)
    , google_metadata_service(google_metadata_service_)
    , google_adc_client_id(google_adc_client_id_)
    , google_adc_client_secret(google_adc_client_secret_)
    , google_adc_refresh_token(google_adc_refresh_token_)
    , google_adc_quota_project_id(google_adc_quota_project_id_)
    , google_service_account_key(google_service_account_key_)
    , allow_server_credentials_in_user_queries(allow_server_credentials_in_user_queries_)
{
    if (!google_service_account_key.empty()
        && (!google_adc_client_id.empty() || !google_adc_client_secret.empty() || !google_adc_refresh_token.empty()))
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "BigLake credentials are ambiguous: specify either google_service_account_key or the ADC credentials "
            "(google_adc_client_id, google_adc_client_secret, google_adc_refresh_token), not both");

    update_token_if_expired = true;
    // Get token before loading config so getAuthHeaders() can work
    if (usesGoogleOAuth())
    {
        access_token.set(std::make_unique<AccessToken>(retrieveGoogleCloudAccessToken()));
    }
    CatalogState initial_state;
    initial_state.config = loadConfig(initial_state);
    state.set(std::make_unique<const CatalogState>(std::move(initial_state)));
}

DB::HTTPHeaderEntries BigLakeCatalog::getAuthHeaders(const CatalogState & catalog_state, bool update_token) const
{
    /// Google Cloud OAuth2 for BigLake.
    /// Uses GCP metadata service or Application Default Credentials to get access token.
    /// Only use Google OAuth if explicitly configured (`google_project_id`, `google_adc_client_id` or `google_service_account_key`).
    /// https://developers.google.com/identity/protocols/oauth2
    if (usesGoogleOAuth())
    {
        auto current = access_token.get();
        if (!current || update_token || current->isExpired())
        {
            access_token.set(std::make_unique<AccessToken>(retrieveGoogleCloudAccessToken()));
            current = access_token.get();
        }

        DB::HTTPHeaderEntries headers;
        headers.emplace_back("Authorization", fmt::format("Bearer {}", current->token));

        std::string project_id = google_project_id;
        if (project_id.empty() && !google_adc_quota_project_id.empty())
        {
            project_id = google_adc_quota_project_id;
        }

        if (!project_id.empty())
        {
            headers.emplace_back("x-goog-user-project", project_id);
        }

        return headers;
    }

    return RestCatalog::getAuthHeaders(catalog_state, update_token);
}

AccessToken BigLakeCatalog::retrieveGoogleCloudAccessTokenFromRefreshToken() const
{
    if (google_adc_client_id.empty() || google_adc_client_secret.empty() || google_adc_refresh_token.empty())
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Invalid ADC credentials: client_id, client_secret, and refresh_token are required");

    const auto & context = getContext();
    auto timeouts = DB::ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings());
    auto result = fetchGCPOAuthToken(google_adc_client_id, google_adc_client_secret, google_adc_refresh_token, timeouts);

    AccessToken token;
    token.token = std::move(result.access_token);
    token.expires_at = std::chrono::system_clock::now() + std::chrono::seconds(result.expires_in * 9 / 10);
    return token;
}

AccessToken BigLakeCatalog::retrieveGoogleCloudAccessTokenFromServiceAccountKey() const
{
    const auto & context = getContext();
    auto [assertion, token_endpoint] = DB::makeGCPServiceAccountAssertion(google_service_account_key, DB::GCP_CLOUD_PLATFORM_OAUTH_SCOPE);
    /// The token endpoint comes from the user-provided key, validate it against the allowed hosts.
    context->getRemoteHostFilter().checkURL(DB::parseURI(token_endpoint));

    auto timeouts = DB::ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings());
    auto result = DB::fetchGCPOAuthTokenWithJWTAssertion(assertion, token_endpoint, timeouts);

    AccessToken token;
    token.token = std::move(result.access_token);
    token.expires_at = std::chrono::system_clock::now() + std::chrono::seconds(result.expires_in * 9 / 10);
    return token;
}

AccessToken BigLakeCatalog::retrieveGoogleCloudAccessToken() const
{
    const auto & context = getContext();

    /// An explicit Application Default Credentials triple or a service account key is a user-supplied credential,
    /// so it is honored. Fail closed if it does not work: do not fall back to the server's GCP metadata service,
    /// which would mint a token with the server's own identity.
    if (!google_adc_client_id.empty() && !google_adc_client_secret.empty() && !google_adc_refresh_token.empty())
        return retrieveGoogleCloudAccessTokenFromRefreshToken();

    if (!google_service_account_key.empty())
        return retrieveGoogleCloudAccessTokenFromServiceAccountKey();

    /// Otherwise the token comes from the GCP metadata service, i.e. the server's own (ambient) identity.
    /// S3/GCS access that originates from user SQL must not use it (see shouldRestrictUserQueryS3Credentials),
    /// unless that was allowed when the database was created. The context here is the global one, whose live
    /// setting never reflects the creating session, so pass the value captured at CREATE time.
    if (context->shouldRestrictUserQueryS3Credentials(allow_server_credentials_in_user_queries))
        throw DB::Exception(
            DB::ErrorCodes::ACCESS_DENIED,
            "BigLake catalog access from user queries is not allowed to mint a token from the server's GCP "
            "metadata service. Provide google_service_account_key or an explicit Google ADC triple "
            "(google_adc_client_id, google_adc_client_secret, google_adc_refresh_token)"
#if CLICKHOUSE_CLOUD
            ".");
#else
            ", or enable the setting `s3_allow_server_credentials_in_user_queries`.");
#endif

    /// GCP metadata service (works inside GCP infrastructure)
    /// https://cloud.google.com/compute/docs/metadata/overview
    static constexpr auto DEFAULT_REQUEST_TOKEN_PATH = "/computeMetadata/v1/instance/service-accounts";

    const auto allowed_metadata_hosts = getAllowedBigLakeMetadataServiceHosts(context->getConfigRefSlow());
    if (allowed_metadata_hosts.empty())
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "BigLake metadata service requests are disabled. To enable, configure "
            "<iceberg_biglake_metadata_service_hosts> in server config with the allowed metadata "
            "hosts (typically `metadata.google.internal` and `169.254.169.254`).");

    if (!allowed_metadata_hosts.contains(google_metadata_service))
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "google_metadata_service host `{}` is not in the server-side allow-list "
            "<iceberg_biglake_metadata_service_hosts>",
            google_metadata_service);

    Poco::URI url;
    url.setScheme("http");
    url.setHost(google_metadata_service);
    url.setPath(fmt::format("{}/{}/token", DEFAULT_REQUEST_TOKEN_PATH, google_service_account));

    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, url.toString(), Poco::Net::HTTPRequest::HTTP_1_1);
    request.add("metadata-flavor", "Google");

    LOG_DEBUG(log, "Requesting Google Cloud access token from metadata service: {}", url.toString());

    context->getRemoteHostFilter().checkHostAndPort(url.getHost(), std::to_string(url.getPort()));
    auto timeouts = DB::ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings());
    auto session = makeHTTPSession(DB::HTTPConnectionGroupType::HTTP, url, timeouts, {});

    if (!session)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Can not create HTTP session");
    DB::sendHTTPRequest(*session, request)->finalize();

    Poco::Net::HTTPResponse response;
    auto in = DB::receiveHTTPResponse(*session, response);

    if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
    {
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Failed to request Google Cloud bearer token from metadata service: {} (status: {})",
            response.getReason(),
            static_cast<int>(response.getStatus()));
    }

    String token_json_raw;
    DB::readStringUntilEOF(token_json_raw, *in);

    LOG_DEBUG(log, "Received Google Cloud token response from metadata service");

    Poco::JSON::Parser parser;
    auto object = parser.parse(token_json_raw).extract<Poco::JSON::Object::Ptr>();

    if (!object->has("access_token") || !object->has("expires_in") || !object->has("token_type"))
    {
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Unexpected structure of Google Cloud token response. Response should have fields: 'access_token', 'expires_in', 'token_type'");
    }

    auto token_type = object->getValue<String>("token_type");
    if (token_type != "Bearer")
    {
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Unexpected token type in Google Cloud response. Expected Bearer token, got {}",
            token_type);
    }

    AccessToken token;
    token.token = object->getValue<String>("access_token");

    if (object->has("expires_in"))
    {
        Int64 expires_in = object->getValue<Int64>("expires_in");
        token.expires_at = std::chrono::system_clock::now() + std::chrono::seconds(expires_in * 9 / 10);
    }

    return token;
}

std::optional<StorageType> RestCatalog::getStorageType() const
{
    const auto state_snapshot = state.get();
    if (state_snapshot->config.default_base_location.empty())
        return std::nullopt;
    return parseStorageTypeFromLocation(state_snapshot->config.default_base_location);
}

std::string RestCatalog::getStorageEndpoint() const
{
    return state.get()->config.storage_endpoint;
}

std::unique_ptr<DB::ReadBuffer> RestCatalog::createReadBuffer(
    const CatalogState & catalog_state,
    const std::string & endpoint,
    const Poco::URI::QueryParameters & params,
    const DB::HTTPHeaderEntries & headers,
    const std::optional<DB::HTTPHeaderEntries> & auth_headers) const
{
    const auto & context = getContext();

    /// enable_url_encoding=false to allow using tables with encoded sequences in names like 'foo%2Fbar'
    Poco::URI url = DB::parseURI(pathToGenericString(getBaseURL(catalog_state) / endpoint), /* enable_url_encoding */ false);
    if (!params.empty())
        url.setQueryParameters(params);

    auto create_buffer = [&](bool force_refresh)
    {
        auto result_headers = auth_headers ? *auth_headers : getAuthHeaders(catalog_state, force_refresh);
        std::move(headers.begin(), headers.end(), std::back_inserter(result_headers));
        /// The auth headers may carry a token from the OAuth server or values from the database settings.
        context->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(result_headers);

        return DB::BuilderRWBufferFromHTTP(url)
            .withConnectionGroup(DB::HTTPConnectionGroupType::HTTP)
            .withSettings(getContext()->getReadSettings())
            .withTimeouts(DB::ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings()))
            .withHostFilter(&getContext()->getRemoteHostFilter())
            .withHeaders(result_headers)
            .withDelayInit(false)
            .withSkipNotFound(false)
            .create(credentials);
    };

    LOG_DEBUG(log, "Requesting: {}", url.toString());

    return requestWithTokenRefresh(update_token_if_expired, create_buffer);
}

bool RestCatalog::empty() const
{
    bool found_table = false;
    auto stop_condition = [&](const std::string & namespace_name) -> bool
    {
        if (found_table)
            return true;
        const auto tables = listTablesInNamespace(namespace_name, /* limit */1);
        if (!tables.empty())
            found_table = true;
        return found_table;
    };

    Namespaces namespaces;
    getNamespacesRecursive("", namespaces, stop_condition, /* execute_func */{});

    return !found_table;
}

CatalogTables RestCatalog::getTables() const
{
    auto & pool = getContext()->getIcebergCatalogThreadpool();
    DB::Names tables;
    std::mutex mutex;

    {
        /// Ensure tables and mutex (capture by reference) outlive runner
        DB::ThreadPoolCallbackRunnerLocal<void> runner(pool, DB::ThreadName::DATALAKE_REST_CATALOG);

        auto execute_for_each_namespace = [&](const std::string & current_namespace)
        {
            runner.enqueueAndKeepTrack(
            [=, &tables, &mutex, this]
            {
                auto tables_in_namespace = listTablesInNamespace(current_namespace);
                std::lock_guard lock(mutex);
                std::move(tables_in_namespace.begin(), tables_in_namespace.end(), std::back_inserter(tables));
            });
        };

        Namespaces namespaces;
        getNamespacesRecursive(
            /* base_namespace */"", /// Empty base namespace means starting from root.
            namespaces,
            /* stop_condition */{},
            /* execute_func */execute_for_each_namespace);

        runner.waitForAllToFinishAndRethrowFirstError();
    }

    /// A REST catalog is Iceberg-only, so every listed table is readable.
    CatalogTables result;
    result.reserve(tables.size());
    for (auto & name : tables)
        result.push_back(CatalogTable{.name = std::move(name)});
    return result;
}

RestCatalog::Namespaces RestCatalog::getNamespaces() const
{
    /// Enumerate the whole namespace tree (every node at every level). Used by
    /// the `getTables(const TableNameFilter &)` namespace push-down.
    Namespaces namespaces;
    getNamespacesRecursive(
        /* base_namespace */"", /// Empty base namespace means starting from root.
        namespaces,
        /* stop_condition */{},
        /* execute_func */{});
    return namespaces;
}

CatalogTables RestCatalog::listTablesInNamespaceDirect(const std::string & namespace_name) const
{
    /// A REST catalog is Iceberg-only, so every listed table is readable.
    CatalogTables result;
    auto names = listTablesInNamespace(namespace_name);
    result.reserve(names.size());
    for (auto & name : names)
        result.push_back(CatalogTable{.name = std::move(name)});
    return result;
}

void RestCatalog::getNamespacesRecursive(
    const std::string & base_namespace,
    Namespaces & result,
    StopCondition stop_condition,
    ExecuteFunc func) const
{
    checkStackSize();

    auto namespaces = listChildNamespaces(base_namespace);
    /// A namespace whose own child listing has since vanished stays in the result: an empty listing
    /// is indistinguishable from a genuinely childless namespace, so dropping it here would also
    /// drop leaf namespaces. Listing its tables yields nothing either way.
    result.reserve(result.size() + namespaces.size());
    result.insert(result.end(), namespaces.begin(), namespaces.end());

    for (const auto & current_namespace : namespaces)
    {
        chassert(current_namespace.starts_with(base_namespace));

        if (stop_condition && stop_condition(current_namespace))
            break;

        if (func)
            func(current_namespace);

        if (!hasFlatNamespaces())
            getNamespacesRecursive(current_namespace, result, stop_condition, func);
    }
}

Poco::URI::QueryParameters RestCatalog::createParentNamespaceParams(const std::string & base_namespace) const
{
    /// 0x1F is a unit separator
    /// https://github.com/apache/iceberg/blob/70d87f1750627b14b3b25a0216a97db86a786992/open-api/rest-catalog-open-api.yaml#L264
    return {{"parent", fmt::format("{}", fmt::join(splitNamespaceLevels(base_namespace), "\x1F"))}};
}

Poco::URI::QueryParameters RestCatalog::getLoadTableParams(const Config & config) const
{
    /// The REST spec merge order: server overrides, then the client configuration, then server defaults.
    std::string mode = config.override_snapshot_loading_mode;
    if (mode.empty() && snapshot_loading_mode != DB::DatabaseDataLakeSnapshotLoadingMode::AUTO)
        mode = DB::SettingFieldDatabaseDataLakeSnapshotLoadingModeTraits::toString(snapshot_loading_mode);
    if (mode.empty())
        mode = config.default_snapshot_loading_mode;

    if (mode == "refs")
        return {{"snapshots", "refs"}};
    return {};
}

bool RestCatalog::hasFlatNamespaces() const
{
    /// Catalogs whose namespaces are single-level and which ignore or reject the `parent` filter when
    /// listing namespaces. For these, sub-namespace listing is skipped so that an echo of the parent is
    /// not turned into a fake child, which would otherwise recurse without bound.
    if (flat_namespaces)
        return true;

    const auto type = getCatalogType();
    return type == DB::DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE
        || type == DB::DatabaseDataLakeCatalogType::ICEBERG_DELTA_SHARING
        || type == DB::DatabaseDataLakeCatalogType::S3_TABLES;
}

RestCatalog::Namespaces RestCatalog::listChildNamespaces(const std::string & base_namespace) const
{
    const auto state_snapshot = state.get();

    Poco::URI::QueryParameters base_params;
    if (!base_namespace.empty())
        base_params = createParentNamespaceParams(base_namespace);

    Namespaces all_namespaces;
    String page_token;
    /// Cycle-detection guard: tracks every non-empty `next-page-token` we have seen on this
    /// request so we can refuse to loop when a malformed catalog repeats a token. Covers both
    /// the immediate-repeat case (`A -> A`) and longer cycles (`A -> B -> A -> ...`), since
    /// any revisit triggers a duplicate `insert`.
    std::unordered_set<String> seen_tokens;

    try
    {
        while (true)
        {
            /// The Iceberg REST OpenAPI spec uses `pageToken` (request) / `next-page-token` (response)
            /// for paginating the list-namespaces endpoint. Without this loop we silently return
            /// only the first page when the catalog server (e.g. OneLake / BigLake / Microsoft Fabric)
            /// caps the page size.
            Poco::URI::QueryParameters params = base_params;
            if (!page_token.empty())
                params.push_back({"pageToken", page_token});

            auto buf = createReadBuffer(
                *state_snapshot, pathToGenericString(state_snapshot->config.prefix / NAMESPACES_ENDPOINT), params, /* headers */ {}, /* auth_headers */ std::nullopt);
            String next_page_token;
            auto page_namespaces = parseNamespaces(*buf, base_namespace, next_page_token);
            LOG_DEBUG(
                log,
                "Loaded {} namespaces in base namespace `{}` (page_token=`{}`, next_page_token=`{}`)",
                page_namespaces.size(), base_namespace, page_token, next_page_token);

            all_namespaces.insert(
                all_namespaces.end(),
                std::make_move_iterator(page_namespaces.begin()),
                std::make_move_iterator(page_namespaces.end()));

            if (next_page_token.empty())
                break;
            /// Cycle guard: if the catalog returns a `next-page-token` we have already seen
            /// on this request, iterating further would loop forever. Treat it as a malformed
            /// catalog response rather than hanging `SHOW TABLES` / `system.tables`. This
            /// covers immediate repeats (`A -> A`) and longer cycles (`A -> B -> A`, etc.).
            if (!seen_tokens.insert(next_page_token).second)
                throw DB::Exception(
                    DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
                    "Iceberg REST catalog returned a `next-page-token` (`{}`) already seen on this "
                    "request while listing namespaces under `{}` — refusing to loop.",
                    next_page_token, base_namespace);
            page_token = std::move(next_page_token);
        }
        return all_namespaces;
    }
    catch (const DB::HTTPException & e)
    {
        /// A namespace listed by its parent a moment ago may already be dropped, and then has no
        /// children. Only a descent can race: the root listing names no namespace, so nothing it
        /// reports as missing was dropped from under this call.
        if (!base_namespace.empty() && isNamespaceNotFound(e))
        {
            LOG_DEBUG(log, "Namespace `{}` disappeared while listing its children: {}", base_namespace, e.displayText());
            return {};
        }

        std::string message = fmt::format(
            "Received error while fetching list of namespaces from iceberg catalog `{}`. ",
            warehouse);

        if (!base_namespace.empty() && e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_NOT_FOUND)
            message += fmt::format(
                "The catalog returned 404 without a `NoSuchNamespaceException` error body, so either the "
                "namespace `{}` provided in the `parent` query parameter is gone, or the sub-namespace "
                "listing endpoint is not served at this route (for example by a proxy). ",
                base_namespace);

        if (!base_namespace.empty()
            && (e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_BAD_REQUEST
                || e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_NOT_IMPLEMENTED))
            message += fmt::format(
                "The catalog refused to list sub-namespaces of `{}`. If it supports only single-level "
                "namespaces, recreate the database with `SETTINGS flat_namespaces = 1` so that only "
                "top-level namespaces are listed. ",
                base_namespace);

        message += fmt::format(
            "Code: {}, HTTP status: {}, message: {}",
            e.code(), static_cast<int>(e.getHTTPStatus()), e.displayText());

        throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "{}", message);
    }
}

RestCatalog::Namespaces RestCatalog::parseNamespaces(DB::ReadBuffer & buf, const std::string & base_namespace, String & next_page_token) const
{
    next_page_token.clear();

    if (buf.eof())
        return {};

    String json_str;
    readJSONObjectPossiblyInvalid(json_str, buf);

    LOG_DEBUG(log, "Received response: {}", json_str);

    try
    {
        Poco::JSON::Parser parser;
        Poco::Dynamic::Var json = parser.parse(json_str);
        if (json.type() == typeid(Poco::JSON::Object::Ptr))
        {
            const Poco::JSON::Object::Ptr & obj = json.extract<Poco::JSON::Object::Ptr>();
            if (obj->size() == 0)
                return {};
        }
        const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

        auto namespaces_object = object->get("namespaces").extract<Poco::JSON::Array::Ptr>();
        if (!namespaces_object)
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot parse result");

        Namespaces namespaces;
        for (size_t i = 0; i < namespaces_object->size(); ++i)
        {
            auto current_namespace_array = namespaces_object->get(static_cast<int>(i)).extract<Poco::JSON::Array::Ptr>();
            if (current_namespace_array->size() == 0)
                throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Iceberg REST catalog listed an empty namespace");

            const int idx = static_cast<int>(current_namespace_array->size()) - 1;
            const auto current_namespace = current_namespace_array->get(idx).extract<String>();
            /// An empty name at the root would denote the root itself.
            if (base_namespace.empty() && idx == 0 && current_namespace.empty())
                throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Iceberg REST catalog listed a top-level namespace with an empty name");

            /// Some catalogs have flat (single-level) namespaces and do not support multi-level ones:
            /// BigLake, and Databricks Delta Sharing (share -> namespace/schema -> table). When asked
            /// for sub-namespaces of a non-empty parent (via ?parent=X) they ignore the filter and
            /// return other top-level namespaces instead. Skip all sub-namespace results to avoid
            /// constructing fake multi-level paths like "ns1.ns2" (and, for BigLake, an HTTP 400) and,
            /// in turn, the unbounded recursion that fake children would cause in getNamespacesRecursive.
            if (hasFlatNamespaces() && !base_namespace.empty())
            {
                continue;
            }
            /// A child repeats the levels sent as `parent` and adds one.
            if (!base_namespace.empty())
            {
                const auto parent_levels = splitNamespaceLevels(base_namespace);
                bool is_child = parent_levels.size() == static_cast<size_t>(idx);
                for (int level = 0; is_child && level < idx; ++level)
                    is_child = current_namespace_array->get(level).extract<String>() == parent_levels[level];
                if (!is_child)
                {
                    std::vector<String> listed_levels;
                    for (int level = 0; level <= idx; ++level)
                        listed_levels.push_back(current_namespace_array->get(level).extract<String>());
                    throw DB::Exception(
                        DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
                        "Iceberg REST catalog listed the namespace `{}` among the children of `{}`. If the catalog ignores "
                        "the `parent` query parameter, recreate the database with `SETTINGS flat_namespaces = 1`",
                        fmt::join(listed_levels, "."),
                        base_namespace);
                }
            }
            /// A root entry may have several levels: keep all of them, including empty ones.
            String full_namespace = base_namespace;
            if (base_namespace.empty())
            {
                for (int level = 0; level <= idx; ++level)
                {
                    if (level > 0)
                        full_namespace += ".";
                    full_namespace += current_namespace_array->get(level).extract<String>();
                }
            }
            else
                full_namespace += "." + current_namespace;

            namespaces.push_back(full_namespace);
        }

        /// Iceberg REST OpenAPI spec: response carries `next-page-token` (kebab-case).
        /// Empty / null / missing token all mean "no more pages".
        ///
        /// Flat-namespace short-circuit: when the skip above drops every returned entry (because a
        /// flat-namespace catalog ignores `parent` and returns unrelated top-level namespaces),
        /// continuing pagination just burns O(pages) REST calls per parent namespace without ever
        /// contributing to the result. Treat the first page as terminal by leaving `next_page_token`
        /// empty (already cleared at function entry) so the outer `listChildNamespaces` loop returns immediately.
        const bool flat_namespace_drops_all_entries = hasFlatNamespaces() && !base_namespace.empty();
        if (!flat_namespace_drops_all_entries
            && object->has("next-page-token")
            && !object->isNull("next-page-token"))
        {
            next_page_token = object->get("next-page-token").extract<String>();
        }

        return namespaces;
    }
    catch (DB::Exception & e)
    {
        e.addMessage("while parsing JSON: " + json_str);
        throw;
    }
}

DB::Names RestCatalog::listTablesInNamespace(const std::string & base_namespace, size_t limit) const
{
    const auto state_snapshot = state.get();

    auto encoded_namespace = encodeNamespaceForURI(base_namespace);
    const std::string endpoint = pathToGenericString(std::filesystem::path(NAMESPACES_ENDPOINT) / encoded_namespace / "tables");

    DB::Names tables;
    String page_token;
    /// Cycle-detection guard: tracks every non-empty `next-page-token` we have seen on this
    /// request so we can refuse to loop when a malformed catalog repeats a token. Covers both
    /// the immediate-repeat case (`A -> A`) and longer cycles (`A -> B -> A -> ...`), since
    /// any revisit triggers a duplicate `insert`.
    std::unordered_set<String> seen_tokens;

    try
    {
        while (true)
        {
            /// The Iceberg REST OpenAPI spec uses `pageToken` (request) / `next-page-token` (response)
            /// for paginating the list-tables endpoint. Without this loop we silently return only the
            /// first page when the catalog server (e.g. OneLake / BigLake / Microsoft Fabric) caps the
            /// page size — making tables on later pages invisible to `SHOW TABLES` and `system.tables`.
            Poco::URI::QueryParameters params;
            if (!page_token.empty())
                params.push_back({"pageToken", page_token});

            auto buf = createReadBuffer(
                *state_snapshot, pathToGenericString(state_snapshot->config.prefix / endpoint), params, /* headers */ {}, /* auth_headers */ std::nullopt);

            /// Pass through the remaining limit so that single-page short-circuiting still works
            /// when the caller is in `empty()` (limit=1) and the first page already contains a row.
            const size_t remaining_limit = (limit == 0) ? 0 : (limit > tables.size() ? limit - tables.size() : 0);
            String next_page_token;
            auto page_tables = parseTables(*buf, base_namespace, remaining_limit, next_page_token);

            tables.insert(
                tables.end(),
                std::make_move_iterator(page_tables.begin()),
                std::make_move_iterator(page_tables.end()));

            if (limit && tables.size() >= limit)
                break;
            if (next_page_token.empty())
                break;
            /// Cycle guard: if the catalog returns a `next-page-token` we have already seen
            /// on this request, iterating further would loop forever. Treat it as a malformed
            /// catalog response rather than hanging `SHOW TABLES` / `system.tables`. This
            /// covers immediate repeats (`A -> A`) and longer cycles (`A -> B -> A`, etc.).
            if (!seen_tokens.insert(next_page_token).second)
                throw DB::Exception(
                    DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
                    "Iceberg REST catalog returned a `next-page-token` (`{}`) already seen on this "
                    "request while listing tables in namespace `{}` — refusing to loop.",
                    next_page_token, base_namespace);
            page_token = std::move(next_page_token);
        }
    }
    catch (const DB::HTTPException & e)
    {
        /// The namespace was dropped between being listed and being read; it has no tables. The
        /// error names the namespace, so no page collected so far is trustworthy: report none.
        if (isNamespaceNotFound(e))
        {
            LOG_DEBUG(log, "Namespace `{}` disappeared while listing its tables: {}", base_namespace, e.displayText());
            return {};
        }
        throw;
    }

    return tables;
}

DB::Names RestCatalog::parseTables(DB::ReadBuffer & buf, const std::string & base_namespace, size_t limit, String & next_page_token) const
{
    next_page_token.clear();

    if (buf.eof())
        return {};

    String json_str;
    readJSONObjectPossiblyInvalid(json_str, buf);

    LOG_DEBUG(log, "Received tables response for namespace: {}", base_namespace);

    try
    {
        Poco::JSON::Parser parser;
        Poco::Dynamic::Var json = parser.parse(json_str);
        const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

        auto identifiers_object = object->get("identifiers").extract<Poco::JSON::Array::Ptr>();
        if (!identifiers_object)
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot parse result");

        DB::Names tables;
        for (size_t i = 0; i < identifiers_object->size(); ++i)
        {
            const auto current_table_json = identifiers_object->get(static_cast<int>(i)).extract<Poco::JSON::Object::Ptr>();
            /// If table has encoded sequence (like 'foo%2Fbar')
            /// catalog returns decoded character instead of sequence ('foo/bar')
            /// Here name encoded back to 'foo%2Fbar' format
            const auto table_name_raw = current_table_json->get("name").extract<String>();
            std::string table_name;
            Poco::URI::encode(table_name_raw, "/?#", table_name);

            if (const auto table_namespace_array = current_table_json->getArray("namespace"))
            {
                std::vector<String> table_namespace_levels;
                for (size_t level = 0; level < table_namespace_array->size(); ++level)
                    table_namespace_levels.push_back(table_namespace_array->get(static_cast<int>(level)).extract<String>());
                const auto table_namespace = fmt::format("{}", fmt::join(table_namespace_levels, "."));
                if (table_namespace_levels != splitNamespaceLevels(base_namespace))
                    throw DB::Exception(
                        DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
                        "Iceberg REST catalog listed the table `{}` of the namespace `{}` among the tables of `{}`",
                        table_name_raw,
                        table_namespace,
                        base_namespace);
            }

            tables.push_back(base_namespace + "." + table_name);
            if (limit && tables.size() >= limit)
                break;
        }

        /// Iceberg REST OpenAPI spec: response carries `next-page-token` (kebab-case).
        /// Empty / null / missing token all mean "no more pages".
        if (object->has("next-page-token") && !object->isNull("next-page-token"))
            next_page_token = object->get("next-page-token").extract<String>();

        return tables;
    }
    catch (DB::Exception & e)
    {
        e.addMessage("while parsing JSON: " + json_str);
        throw;
    }
}

bool RestCatalog::existsTable(const std::string & namespace_name, const std::string & table_name) const
{
    TableMetadata table_metadata;
    return tryGetTableMetadata(namespace_name, table_name, table_metadata);
}

bool RestCatalog::tryGetTableMetadata(
    const std::string & namespace_name,
    const std::string & table_name,
    TableMetadata & result) const
{
    try
    {
        return getTableMetadataImpl(namespace_name, table_name, result);
    }
    catch (const DB::HTTPException & ex)
    {
        /// Only HTTP 404 from the catalog means "table does not exist". Anything else —
        /// 401/403 (expired or revoked credentials), 5xx, and so on — must propagate:
        /// swallowing it would make an existing table silently disappear (`UNKNOWN_TABLE`
        /// on SELECT, `EXISTS TABLE` returning 0) instead of surfacing the real error.
        if (ex.getHTTPStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_NOT_FOUND)
        {
            LOG_DEBUG(log, "Table {}.{} does not exist: {}", namespace_name, table_name, ex.displayText());
            return false;
        }
        throw;
    }
}

void RestCatalog::getTableMetadata(
    const std::string & namespace_name,
    const std::string & table_name,
    TableMetadata & result) const
{
    if (!getTableMetadataImpl(namespace_name, table_name, result))
        throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "No response from iceberg catalog");
}

namespace
{

/// Key prefixes of the credential types usable for the storage of `location`, most preferred first.
std::vector<std::string_view> credentialKeyPrefixes(const std::string & location)
{
    /// `gs://` maps to `StorageType::S3`, and is read with a GCS token or with S3 credentials.
    if (location.starts_with("gs://"))
        return {"gcs.", "s3."};

    const auto scheme_end = location.find("://");
    if (scheme_end == std::string::npos)
        return {};
    const auto storage_type = tryParseStorageTypeFromString(location.substr(0, scheme_end));
    if (storage_type == StorageType::S3)
        return {"s3."};
    if (storage_type == StorageType::Azure)
        return {"adls."};
    return {};
}

/// Keys under which a vended Azure SAS token for `location` can be stored, most specific first:
/// `adls.sas-token.<account_host>` and `adls.sas-token.<account_name>` for `abfss://container@account.dfs.core.windows.net/path`.
/// Returns `std::nullopt` when the location names no account (`azure://container/path`): any SAS token can be used then.
std::optional<std::vector<std::string>> azureSasTokenKeysForLocation(const std::string & location)
{
    const auto scheme_end = location.find("://");
    if (scheme_end == std::string::npos)
        return std::nullopt;
    const auto authority_start = scheme_end + std::strlen("://");
    const auto authority = location.substr(authority_start, location.find('/', authority_start) - authority_start);
    const auto at_pos = authority.find('@');
    if (at_pos == std::string::npos)
        return std::nullopt;
    const auto account_host = authority.substr(at_pos + 1);
    const auto account_name = account_host.substr(0, account_host.find('.'));
    return std::vector<std::string>{"adls.sas-token." + account_host, "adls.sas-token." + account_name};
}

bool hasNonEmptyString(const Poco::JSON::Object::Ptr & object, const std::string & key)
{
    if (!object->has(key))
        return false;
    const auto value = object->get(key);
    return value.isString() && !value.extract<String>().empty();
}

/// Whether `entry_config` contains credentials of the type `key_prefix` that `getCredentialsAndEndpoint` can use for `location`.
bool suppliesUsableCredentials(const Poco::JSON::Object::Ptr & entry_config, std::string_view key_prefix, const std::string & location)
{
    if (key_prefix == "s3.")
        return hasNonEmptyString(entry_config, "s3.access-key-id") && hasNonEmptyString(entry_config, "s3.secret-access-key");
    if (key_prefix == "gcs.")
        return hasNonEmptyString(entry_config, "gcs.oauth2.token");
    if (key_prefix == "adls.")
    {
        if (const auto keys = azureSasTokenKeysForLocation(location))
            return std::any_of(keys->begin(), keys->end(), [&](const auto & key) { return hasNonEmptyString(entry_config, key); });
        return std::any_of(
            entry_config->begin(),
            entry_config->end(),
            [&](const auto & key_value) { return key_value.first.starts_with("adls.sas-token.") && hasNonEmptyString(entry_config, key_value.first); });
    }
    return false;
}

/// Overlay `config` with the `storage-credentials` entry whose prefix best matches the table location
/// among the entries of the most preferred credential type available.
Poco::JSON::Object::Ptr effectiveVendedConfig(const Poco::JSON::Object::Ptr & load_table_result, const std::string & location)
{
    static constexpr auto storage_credentials_str = "storage-credentials";

    Poco::JSON::Object::Ptr config_object;
    if (load_table_result->has("config"))
    {
        config_object = load_table_result->getObject("config");
        if (!config_object)
            throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Cannot parse config result");
    }

    const auto entries
        = load_table_result->isArray(storage_credentials_str) ? load_table_result->getArray(storage_credentials_str) : nullptr;

    Poco::JSON::Object::Ptr best_config;
    size_t best_prefix_size = 0;
    for (const auto key_prefix : credentialKeyPrefixes(location))
    {
        for (size_t i = 0; entries && i < entries->size(); ++i)
        {
            const auto entry = entries->getObject(static_cast<unsigned>(i));
            if (!entry)
                continue;
            const auto prefix_var = entry->get("prefix");
            if (!prefix_var.isString())
                continue;
            const auto & prefix = prefix_var.extract<String>();
            if (!location.starts_with(prefix))
                continue;
            const auto entry_config = entry->getObject("config");
            if (!entry_config)
                continue;
            /// Rank only entries that can actually supply credentials for this location: an entry with, e.g., only an expiry
            /// or a SAS token for another account must not displace complete credentials from `config`.
            if (!suppliesUsableCredentials(entry_config, key_prefix, location))
                continue;
            if (!best_config || prefix.size() > best_prefix_size)
            {
                best_config = entry_config;
                best_prefix_size = prefix.size();
            }
        }
        if (best_config)
            break;
    }

    if (!best_config)
        return config_object;
    if (!config_object)
        config_object = new Poco::JSON::Object();

    Poco::JSON::Object::Ptr merged = new Poco::JSON::Object(*config_object);
    std::vector<std::string> names;
    best_config->getNames(names);

    /// An entry that supplies any key of a credential group replaces that whole group.
    static const std::vector<std::vector<std::string>> credential_groups = {
        {"s3.access-key-id", "s3.secret-access-key", "s3.session-token", "s3.session-token-expires-at-ms"},
        {"gcs.oauth2.token", "gcs.oauth2.token-expires-at"},
    };
    for (const auto & group : credential_groups)
        if (std::any_of(group.begin(), group.end(), [&](const auto & key) { return best_config->has(key); }))
            for (const auto & key : group)
                merged->remove(key);

    /// Azure SAS tokens form one group across all `adls.sas-token.*` keys.
    static constexpr auto sas_prefix = "adls.sas-token.";
    if (std::any_of(names.begin(), names.end(), [](const auto & name) { return name.starts_with(sas_prefix); }))
    {
        std::vector<std::string> base_names;
        merged->getNames(base_names);
        for (const auto & name : base_names)
            if (name.starts_with(sas_prefix))
                merged->remove(name);
    }

    for (const auto & name : names)
        merged->set(name, best_config->get(name));

    return merged;
}

}

/// Keeps the catalog alive while a storage uses the credentials.
class RestCatalog::VendedCredentialsSource final : public DB::ICredentialsSource
{
public:
    VendedCredentialsSource(
        std::shared_ptr<const RestCatalog> catalog_,
        String namespace_name_,
        String table_name_,
        std::optional<String> expected_table_uuid_,
        std::optional<String> expected_location_)
        : catalog(std::move(catalog_))
        , namespace_name(std::move(namespace_name_))
        , table_name(std::move(table_name_))
        , expected_table_uuid(std::move(expected_table_uuid_))
        , expected_location(std::move(expected_location_))
    {
    }

    std::optional<DB::StorageCredentials> fetch() override
    {
        return catalog->fetchVendedCredentials(namespace_name, table_name, expected_table_uuid, expected_location);
    }

private:
    const std::shared_ptr<const RestCatalog> catalog;
    const String namespace_name;
    const String table_name;
    /// The storage is pinned to the table's data location, so a refresh must not return credentials of another table
    /// or scoped to another location.
    const std::optional<String> expected_table_uuid;
    const std::optional<String> expected_location;
};

bool RestCatalog::getTableMetadataImpl(
    const std::string & namespace_name,
    const std::string & table_name,
    TableMetadata & result,
    bool allow_credentials_cache) const
{
    LOG_DEBUG(log, "Checking table {} in namespace {}", table_name, namespace_name);

    DB::HTTPHeaderEntries headers;

    const bool want_credentials = result.requiresCredentials();
    const auto state_snapshot = state.get();

    std::optional<VendedStorageCredentials> cached_credentials;
    /// The request as passed by the caller, for a retry that bypasses the credentials cache: the retry must not see fields
    /// filled from the rejected response (e.g. the Azure account of a previous location).
    std::optional<TableMetadata> original_request;
    if (want_credentials)
    {
        if (allow_credentials_cache)
            cached_credentials = tryGetCachedCredentials(namespace_name, table_name, state_snapshot);
        if (cached_credentials)
            original_request = result;

        /// Header `X-Iceberg-Access-Delegation` tells catalog to include storage credentials in LoadTableResponse.
        /// Value can be one of the two:
        /// 1. `vended-credentials`
        /// 2. `remote-signing`
        /// Currently we support only the first.
        /// https://github.com/apache/iceberg/blob/3badfe0c1fcf0c0adfc7aa4a10f0b50365c48cf9/open-api/rest-catalog-open-api.yaml#L1832
        if (!cached_credentials)
        {
            ProfileEvents::increment(ProfileEvents::DataLakeRestCatalogCredentialsVended);
            headers.emplace_back("X-Iceberg-Access-Delegation", "vended-credentials");
        }
    }

    const std::string endpoint = pathToGenericString(std::filesystem::path(NAMESPACES_ENDPOINT) / encodeNamespaceForURI(namespace_name) / "tables" / table_name);
    auto buf = createReadBuffer(*state_snapshot, pathToGenericString(state_snapshot->config.prefix / endpoint), getLoadTableParams(state_snapshot->config), headers, /* auth_headers */ std::nullopt);

    if (buf->eof())
    {
        LOG_DEBUG(log, "Table doesn't exist (endpoint: {})", endpoint);
        return false;
    }

    String json_str;
    readJSONObjectPossiblyInvalid(json_str, *buf);

#ifdef DEBUG_OR_SANITIZER_BUILD
    /// This log message might contain credentials,
    /// so log it only for debugging.
    LOG_DEBUG(log, "Received metadata for table {}: {}", table_name, json_str);
#endif

    Poco::JSON::Parser parser;
    Poco::Dynamic::Var json = parser.parse(json_str);
    const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

    auto metadata_object = object->get("metadata").extract<Poco::JSON::Object::Ptr>();
    if (!metadata_object)
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot parse result");

    const std::string table_uuid = parseTableUuid(metadata_object);

    std::string location;
    if (metadata_object->has("location"))
    {
        location = metadata_object->get("location").extract<String>();
        if (result.requiresLocation())
            result.setLocation(location);
        LOG_DEBUG(log, "Location for table {}: {}", table_name, location);
    }
    else if (result.requiresLocation())
        result.setTableIsNotReadable(fmt::format("Cannot read table {}, because no 'location' in response", table_name));

    if (result.requiresSchema())
    {
        const bool allow_geo_parser
            = getContext()->getSettingsRef()[DB::Setting::allow_geo_types_in_iceberg].value;
        auto schema_processor = DB::Iceberg::IcebergSchemaProcessor(allow_geo_parser);
        DB::Iceberg::IcebergSchemaProcessor::checkTableSchemas(*metadata_object);
        auto id = DB::IcebergMetadata::parseTableSchema(metadata_object, schema_processor);
        auto schema = schema_processor.getClickHouseTableSchemaById(id);
        result.setSchema(*schema);
    }

    if (want_credentials && result.isDefaultReadableTable())
    {
        auto make_credentials_source = [&]
        {
            return std::make_shared<VendedCredentialsSource>(
                std::static_pointer_cast<const RestCatalog>(shared_from_this()),
                namespace_name,
                table_name,
                table_uuid.empty() ? std::nullopt : std::optional<String>(table_uuid),
                location.empty() ? std::nullopt : std::optional<String>(location));
        };

        if (cached_credentials)
        {
            /// If the response explicitly names another endpoint, vend again so that the endpoint and the credentials
            /// come from the same response. An omitted endpoint keeps the cached one.
            bool endpoint_changed = false;
            if (parseStorageTypeFromLocation(location) == StorageType::S3)
            {
                if (const auto config_object = effectiveVendedConfig(object, location))
                {
                    const auto response_endpoint = getCredentialsAndEndpoint(config_object, location).endpoint;
                    endpoint_changed = !response_endpoint.empty() && response_endpoint != cached_credentials->endpoint;
                }
            }

            /// The cache deadline may have passed while the metadata was being loaded.
            if (table_uuid.empty() || cached_credentials->table_uuid != table_uuid || cached_credentials->location != location
                || endpoint_changed || std::chrono::system_clock::now() >= cached_credentials->expires_at.value())
            {
                {
                    std::lock_guard lock(credentials_cache_mutex);
                    credentials_cache.erase({namespace_name, table_name});
                }
                TableMetadata retry_result = *original_request;
                if (!getTableMetadataImpl(namespace_name, table_name, retry_result, /* allow_credentials_cache */ false))
                    return false;
                result = std::move(retry_result);
                return true;
            }
            ProfileEvents::increment(ProfileEvents::DataLakeRestCatalogCredentialsCacheHits);
            result.setStorageCredentials(*cached_credentials->credentials, make_credentials_source());
            if (!cached_credentials->endpoint.empty())
                result.setEndpoint(cached_credentials->endpoint);
        }
        else if (const auto config_object = effectiveVendedConfig(object, location))
        {
            auto parsed = getCredentialsAndEndpoint(config_object, location);
            parsed.table_uuid = table_uuid;
            parsed.location = location;
            if (parsed.credentials)
            {
                result.setStorageCredentials(*parsed.credentials, make_credentials_source());
                cacheCredentials(namespace_name, table_name, parsed, state_snapshot);
            }
            if (!parsed.endpoint.empty())
                result.setEndpoint(parsed.endpoint);
        }
    }

    if (result.requiresDataLakeSpecificProperties())
    {
        if (object->has("metadata-location") && !object->get("metadata-location").isEmpty())
        {
            auto metadata_location = object->get("metadata-location").extract<String>();
            result.setDataLakeSpecificProperties(DataLakeSpecificProperties{ .iceberg_metadata_file_location = metadata_location });
        }
    }

    if (!table_uuid.empty())
        result.setTableUUID(table_uuid);

    return true;
}

String RestCatalog::sendRequest(const CatalogState & catalog_state, const String & endpoint, Poco::JSON::Object::Ptr request_body, const String & method, bool ignore_result, bool allow_retries) const
{
    const std::string body_str = request_body ? DB::removeEscapedSlashes(request_body->stringify()) : std::string{};

    LOG_TEST(log, "REST catalog {} {} body ({} bytes): {}", method, endpoint, body_str.size(), body_str);

    DB::HTTPHeaderEntries headers = getAuthHeaders(catalog_state, /* update_token = */ true);
    headers.emplace_back("Content-Type", "application/json");
    if (vended_credentials)
        headers.emplace_back("X-Iceberg-Access-Delegation", "vended-credentials");

    const auto & context = getContext();
    context->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(headers);

    DB::ReadWriteBufferFromHTTP::OutStreamCallback out_stream_callback;
    if (!body_str.empty())
    {
        out_stream_callback = [body_str](DB::WriteBuffer & out)
        {
            DB::writeString(body_str, out);

            /// The connection breaks after the catalog has received the request, but before the response arrives.
            fiu_do_on(DB::FailPoints::rest_catalog_lose_request_response,
            {
                out.finalize();
                throw Poco::Net::NetException("Injected connection failure after sending the REST catalog request");
            });
        };
    }

    /// enable_url_encoding=false to allow using tables with encoded sequences in names like 'foo%2Fbar'
    Poco::URI url(endpoint, /* enable_url_encoding */ false);

    auto read_settings = context->getReadSettings();
    if (!allow_retries)
        read_settings.http_settings.max_tries = 1;

    auto wb = DB::BuilderRWBufferFromHTTP(url)
        .withConnectionGroup(DB::HTTPConnectionGroupType::HTTP)
        .withMethod(method)
        .withSettings(read_settings)
        .withTimeouts(DB::ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings()))
        .withHostFilter(&context->getRemoteHostFilter())
        .withHeaders(headers)
        .withOutCallback(out_stream_callback)
        /// Send the JSON body with an explicit Content-Length: Snowflake Horizon rejects
        /// chunked transfer encoding on catalog commits with HTTP 500 and an empty body.
        .withOutCallbackFixedContentLength(body_str.size())
        .withSkipNotFound(false)
        .create(credentials);

    String response_str;
    if (!ignore_result)
        readJSONObjectPossiblyInvalid(response_str, *wb);
    else
        wb->ignoreAll();
    return response_str;
}

void RestCatalog::createNamespaceIfNotExists(const String & namespace_name) const
{
    const auto state_snapshot = state.get();

    /// Check existence first: creation may be denied to a principal that is still
    /// allowed to use a pre-provisioned namespace.
    const std::string check_endpoint
        = (getBaseURL(*state_snapshot) / state_snapshot->config.prefix / NAMESPACES_ENDPOINT / encodeNamespaceForURI(namespace_name)).generic_string();
    try
    {
        /// Lets a test reach the "create" request below for a namespace that is already there,
        /// which is otherwise only possible by losing a race against a concurrent creator.
        fiu_do_on(DB::FailPoints::rest_catalog_skip_namespace_existence_check,
        {
            throw DB::HTTPException(
                DB::ErrorCodes::FAULT_INJECTED,
                check_endpoint,
                Poco::Net::HTTPResponse::HTTP_NOT_FOUND,
                "Injecting fault when checking namespace existence",
                "");
        });

        sendRequest(*state_snapshot, check_endpoint, /* request_body */ nullptr, Poco::Net::HTTPRequest::HTTP_GET, /* ignore_result */ true, /* allow_retries */ true);
        return;
    }
    catch (const DB::HTTPException & e)
    {
        if (e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTPStatus::HTTP_NOT_FOUND)
            throw;
    }

    const std::string endpoint = (getBaseURL(*state_snapshot) / state_snapshot->config.prefix / NAMESPACES_ENDPOINT).generic_string();

    /// The request body takes the namespace as a list of levels, unlike the URL form above.
    /// No `location` property is sent. The catalog applies its warehouse default instead.
    Poco::JSON::Object::Ptr request_body = new Poco::JSON::Object;
    request_body->set("namespace", namespaceToJSON(namespace_name));

    try
    {
        fiu_do_on(DB::FailPoints::rest_catalog_create_namespace_http_error,
        {
            throw DB::HTTPException(
                DB::ErrorCodes::FAULT_INJECTED,
                endpoint,
                Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR,
                "Injecting fault when creating namespace",
                "");
        });

        sendRequest(*state_snapshot, endpoint, request_body, Poco::Net::HTTPRequest::HTTP_POST, /* ignore_result */ false, /* allow_retries */ true);
    }
    catch (const DB::HTTPException & e)
    {
        /// `HTTP_CONFLICT` is how the REST catalog reports that the namespace is already there,
        /// which is exactly the outcome this method asks for, so it is the only consumed error.
        /// Any other failure means the namespace may not exist and must not be hidden behind
        /// whatever the subsequent "create table" request happens to answer.
        if (e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTPStatus::HTTP_CONFLICT)
            throw;

        LOG_DEBUG(log, "Namespace '{}' already exists, skipping creation", namespace_name);
    }
}

std::optional<std::string> RestCatalog::getNamespaceLocation(const std::string & namespace_name) const
{
    const auto state_snapshot = state.get();
    const std::string endpoint = pathToGenericString(std::filesystem::path(NAMESPACES_ENDPOINT) / encodeNamespaceForURI(namespace_name));

    String json_str;
    try
    {
        auto buf = createReadBuffer(
            *state_snapshot, pathToGenericString(state_snapshot->config.prefix / endpoint), /* params */ {}, /* headers */ {}, /* auth_headers */ std::nullopt);
        readJSONObjectPossiblyInvalid(json_str, *buf);
    }
    catch (const DB::HTTPException & ex)
    {
        if (ex.getHTTPStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_NOT_FOUND)
        {
            LOG_DEBUG(log, "Namespace {} does not exist: {}", namespace_name, ex.displayText());
            return std::nullopt;
        }
        throw;
    }

    Poco::JSON::Parser parser;
    Poco::Dynamic::Var json = parser.parse(json_str);
    const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

    auto properties = object->getObject("properties");
    if (!properties || properties->isNull("location"))
        return std::nullopt;

    return properties->getValue<String>("location");
}

std::optional<std::string> RestCatalog::getDefaultTableLocation(
    const std::string & namespace_name,
    const std::string & table_name) const
{
    auto namespace_location = getNamespaceLocation(namespace_name);
    if (!namespace_location)
        return std::nullopt;

    return pathToGenericString(std::filesystem::path(*namespace_location) / table_name);
}

std::string RestCatalog::getCreateTableEndpoint(const CatalogState & catalog_state, const String & namespace_name) const
{
    return (getBaseURL(catalog_state) / catalog_state.config.prefix / NAMESPACES_ENDPOINT / encodeNamespaceForURI(namespace_name) / "tables").generic_string();
}

Poco::JSON::Object::Ptr RestCatalog::buildCreateTableRequestBody(
    const String & table_name, const std::optional<String> & location, Poco::JSON::Object::Ptr metadata_content) const
{
    Poco::JSON::Object::Ptr request_body = new Poco::JSON::Object;
    request_body->set("name", table_name);
    if (location)
        request_body->set("location", *location);
    {
        Poco::JSON::Object::Ptr initial_schema = metadata_content->getArray("schemas")->getObject(0);
        Poco::JSON::Array::Ptr identifier_fields = new Poco::JSON::Array;
        initial_schema->set("identifier-field-ids", identifier_fields);
        request_body->set("schema", initial_schema);
    }
    request_body->set("partition-spec", metadata_content->getArray("partition-specs")->get(0));

    /// The local metadata serializes ORDER BY into sort-orders[0].
    request_body->set("write-order", metadata_content->getArray("sort-orders")->get(0));
    request_body->set("stage-create", false);
    Poco::JSON::Object::Ptr properties = new Poco::JSON::Object;

    if (metadata_content->has("format-version"))
        properties->set("format-version", std::to_string(metadata_content->getValue<int>("format-version")));

    /// Forward the table properties, such as the metadata compression codec.
    if (metadata_content->has("properties"))
    {
        Poco::JSON::Object::Ptr table_properties = metadata_content->getObject("properties");
        for (const auto & [key, value] : *table_properties)
            properties->set(key, value);
    }

    request_body->set("properties", properties);
    return request_body;
}

void RestCatalog::createTable(const String & namespace_name, const String & table_name, const String & new_metadata_path, Poco::JSON::Object::Ptr metadata_content) const
{
    const auto state_snapshot = state.get();
    const std::string endpoint = getCreateTableEndpoint(*state_snapshot, namespace_name);

    std::optional<String> location;
    if (!managesTableLocation())
        location = metadata_content->getValue<String>("location");
    auto request_body = buildCreateTableRequestBody(table_name, location, metadata_content);

    try
    {
        sendRequest(*state_snapshot, endpoint, request_body, Poco::Net::HTTPRequest::HTTP_POST, /* ignore_result */ false, /* allow_retries */ true);
    }
    catch (const DB::HTTPException & ex)
    {
        if (ex.getHTTPStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_CONFLICT
            && getCatalogType() == DB::DatabaseDataLakeCatalogType::ICEBERG_ONELAKE)
        {
            TableMetadata existing_table;
            existing_table.withDataLakeSpecificProperties();
            const bool exists = tryGetTableMetadata(namespace_name, table_name, existing_table);
            const auto existing_properties = existing_table.getDataLakeSpecificProperties();
            const std::string registered_metadata_path
                = existing_properties ? existing_properties->iceberg_metadata_file_location : std::string{};

            if (!exists || splitLocationURI(registered_metadata_path) != splitLocationURI(new_metadata_path))
            {
                throw DB::Exception(
                    DB::ErrorCodes::TABLE_ALREADY_EXISTS,
                    "Table {}.{} already exists in the catalog and points at {}, not at the metadata file {} "
                    "written for this table: {}",
                    namespace_name, table_name,
                    registered_metadata_path.empty() ? std::string("an unknown metadata file") : registered_metadata_path,
                    new_metadata_path, ex.displayText());
            }

            LOG_DEBUG(
                log, "Table {}.{} is already registered in the catalog with the metadata file {}: {}",
                namespace_name, table_name, registered_metadata_path, ex.displayText());
            return;
        }
        throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Failed to create table {}", ex.displayText());
    }
}

void RestCatalog::createTableAtDefaultLocation(const String & namespace_name, const String & table_name, Poco::JSON::Object::Ptr metadata_content) const
{
    const auto state_snapshot = state.get();
    const std::string endpoint = getCreateTableEndpoint(*state_snapshot, namespace_name);
    auto request_body = buildCreateTableRequestBody(table_name, /* location */ std::nullopt, metadata_content);

    try
    {
        sendRequest(*state_snapshot, endpoint, request_body, Poco::Net::HTTPRequest::HTTP_POST, /* ignore_result */ false, /* allow_retries */ false);
    }
    catch (const DB::HTTPException & ex)
    {
        if (ex.getHTTPStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_CONFLICT)
            throw DB::Exception(
                DB::ErrorCodes::TABLE_ALREADY_EXISTS, "Table {}.{} already exists in the catalog: {}", namespace_name, table_name, ex.displayText());
        throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Failed to create table {}.{}: {}", namespace_name, table_name, ex.displayText());
    }
}


bool RestCatalog::isSnapshotCommitted(const CatalogState & catalog_state, const String & endpoint, const Poco::JSON::Object::Ptr & snapshot) const
{
    try
    {
        /// Load all snapshots directly from the catalog: another writer may already have advanced `main`.
        const auto response = sendRequest(
            catalog_state, endpoint, nullptr, Poco::Net::HTTPRequest::HTTP_GET, /* ignore_result */ false, /* allow_retries */ true);
        Poco::JSON::Parser parser;
        const auto object = parser.parse(response).extract<Poco::JSON::Object::Ptr>();
        const auto metadata = object ? object->getObject("metadata") : nullptr;
        const auto snapshots = metadata ? metadata->getArray("snapshots") : nullptr;
        if (!snapshots)
            return false;

        for (size_t i = 0; i < snapshots->size(); ++i)
        {
            const auto committed = snapshots->getObject(static_cast<UInt32>(i));
            if (committed && committed->getValue<Int64>("snapshot-id") == snapshot->getValue<Int64>("snapshot-id")
                && committed->getValue<String>("manifest-list") == snapshot->getValue<String>("manifest-list"))
                return true;
        }
    }
    catch (...)
    {
        DB::tryLogCurrentException(log, "Cannot establish whether the Iceberg snapshot was committed");
    }
    /// Absence or a failed read cannot prove that the commit did not land.
    return false;
}

bool RestCatalog::updateMetadata(const String & namespace_name, const String & table_name, const String & /*new_metadata_path*/, const String & /*base_catalog_metadata_location*/, Poco::JSON::Object::Ptr new_snapshot, Poco::JSON::Object::Ptr /*new_metadata*/) const
{
    const auto state_snapshot = state.get();
    const std::string endpoint = (getBaseURL(*state_snapshot) / state_snapshot->config.prefix / NAMESPACES_ENDPOINT / encodeNamespaceForURI(namespace_name) / "tables" / table_name).generic_string();

    Poco::JSON::Object::Ptr request_body = new Poco::JSON::Object;
    {
        Poco::JSON::Object::Ptr identifier = new Poco::JSON::Object;
        identifier->set("name", table_name);
        identifier->set("namespace", namespaceToJSON(namespace_name));

        request_body->set("identifier", identifier);
    }

    {
        /// TODO: carry the table UUID from the start of the insert and send `assert-table-uuid`, so a dropped and recreated table rejects the stale commit.
        Poco::JSON::Object::Ptr requirement = new Poco::JSON::Object;
        requirement->set("type", "assert-ref-snapshot-id");
        requirement->set("ref", "main");

        /// `snapshot-id` is required; `null` asserts that `main` does not exist yet.
        Poco::Dynamic::Var expected_main_snapshot_id;
        if (new_snapshot->has("parent-snapshot-id"))
        {
            auto parent_snapshot_id = new_snapshot->getValue<Int64>("parent-snapshot-id");
            if (parent_snapshot_id != -1)
                expected_main_snapshot_id = parent_snapshot_id;
        }
        requirement->set("snapshot-id", expected_main_snapshot_id);

        Poco::JSON::Array::Ptr requirements = new Poco::JSON::Array;
        requirements->add(requirement);

        request_body->set("requirements", requirements);
    }

    {
        Poco::JSON::Array::Ptr updates = new Poco::JSON::Array;

        {
            Poco::JSON::Object::Ptr add_snapshot = new Poco::JSON::Object;
            add_snapshot->set("action", "add-snapshot");
            add_snapshot->set("snapshot", new_snapshot);
            updates->add(add_snapshot);
        }

        {
            Poco::JSON::Object::Ptr set_snapshot = new Poco::JSON::Object;
            set_snapshot->set("action", "set-snapshot-ref");
            set_snapshot->set("ref-name", "main");
            set_snapshot->set("type", "branch");
            set_snapshot->set("snapshot-id", new_snapshot->getValue<Int64>("snapshot-id"));

            updates->add(set_snapshot);
        }
        request_body->set("updates", updates);
    }

    const auto http_settings = getContext()->getReadSettings().http_settings;
    const size_t max_tries = std::max(size_t{1}, http_settings.max_tries);
    size_t backoff_ms = http_settings.retry_initial_backoff_ms;
    bool uncertain = false;
    String error;
    for (size_t attempt = 0; attempt < max_tries; ++attempt)
    {
        bool retry = false;
        bool conflict = false;
        bool rejected = false;
        try
        {
            if (attempt)
            {
                for (size_t remaining_ms = backoff_ms; remaining_ms;)
                {
                    /// The catalog context is global; check the executing query instead.
                    DB::CurrentThread::checkIfNotCancelled();
                    if (auto query_context = DB::CurrentThread::tryGetQueryContext())
                        if (auto process = query_context->getProcessListElementSafe())
                            process->checkTimeLimit();
                    const size_t slice_ms = std::min(remaining_ms, size_t{100});
                    sleepForMilliseconds(slice_ms);
                    remaining_ms -= slice_ms;
                }
            }
            /// Retry here so a later rejection cannot hide an earlier ambiguous attempt.
            sendRequest(*state_snapshot, endpoint, request_body, Poco::Net::HTTPRequest::HTTP_POST, /* ignore_result */ false, /* allow_retries */ false);
            return true;
        }
        catch (const DB::HTTPException & ex)
        {
            const auto status = ex.getHTTPStatus();
            conflict = status == Poco::Net::HTTPResponse::HTTP_CONFLICT;
            rejected = status == Poco::Net::HTTPResponse::HTTP_BAD_REQUEST
                || status == Poco::Net::HTTPResponse::HTTP_UNAUTHORIZED
                || status == Poco::Net::HTTPResponse::HTTP_FORBIDDEN
                || status == Poco::Net::HTTPResponse::HTTP_NOT_FOUND
                || status == Poco::Net::HTTPResponse::HTTP_UNPROCESSABLE_ENTITY;
            retry = DB::isRetriableHTTPError(status);
            error = ex.displayText();
        }
        catch (const DB::NetException & ex)
        {
            retry = true;
            error = ex.displayText();
        }
        catch (const Poco::Net::NetException & ex)
        {
            retry = true;
            error = ex.displayText();
        }
        catch (const Poco::TimeoutException & ex)
        {
            retry = true;
            error = ex.displayText();
        }
        catch (...)
        {
            error = DB::getCurrentExceptionMessage(/* with_stacktrace */ false);
        }

        /// A replay may return `409` after our commit succeeded but its response was lost.
        if ((!rejected || uncertain) && isSnapshotCommitted(*state_snapshot, endpoint, new_snapshot))
            return true;

        /// A rejection proves nothing about an earlier ambiguous attempt.
        if (!uncertain)
        {
            if (conflict)
            {
                LOG_DEBUG(log, "updateMetadata conflict for {}/{}: {}", namespace_name, table_name, error);
                return false;
            }
            if (rejected)
                throw DB::Exception(
                    DB::ErrorCodes::ICEBERG_COMMIT_REJECTED,
                    "Iceberg catalog rejected commit for table {}.{}: {}",
                    namespace_name, table_name, error);
        }

        /// A missing snapshot or a failed refresh cannot prove that the commit did not land.
        uncertain = true;
        if (!retry || attempt + 1 == max_tries)
            break;

        LOG_DEBUG(log, "Retrying Iceberg commit for {}.{} after attempt {}/{}: {}", namespace_name, table_name, attempt + 1, max_tries, error);
        if (attempt)
            backoff_ms = std::min(backoff_ms * 2, http_settings.retry_max_backoff_ms);
    }
    throw DB::Exception(
        DB::ErrorCodes::ICEBERG_COMMIT_STATE_UNKNOWN,
        "Iceberg catalog commit outcome is unknown for table {}.{}, the data may have been committed: {}",
        namespace_name, table_name, error);
}

Poco::JSON::Object::Ptr RestCatalog::removeSnapshots(
    const String & namespace_name,
    const String & table_name,
    Poco::JSON::Object::Ptr base_metadata,
    const std::vector<Int64> & snapshot_ids,
    const std::vector<String> & ref_names) const
{
    const auto state_snapshot = state.get();
    const std::string endpoint = (getBaseURL(*state_snapshot) / state_snapshot->config.prefix / NAMESPACES_ENDPOINT / encodeNamespaceForURI(namespace_name) / "tables" / table_name).generic_string();

    Poco::JSON::Object::Ptr request_body = new Poco::JSON::Object;
    {
        Poco::JSON::Object::Ptr identifier = new Poco::JSON::Object;
        identifier->set("name", table_name);
        identifier->set("namespace", namespaceToJSON(namespace_name));

        request_body->set("identifier", identifier);
    }

    {
        Poco::JSON::Array::Ptr requirements = new Poco::JSON::Array;

        if (base_metadata->has("table-uuid"))
        {
            Poco::JSON::Object::Ptr requirement = new Poco::JSON::Object;
            requirement->set("type", "assert-table-uuid");
            requirement->set("uuid", base_metadata->getValue<String>("table-uuid"));
            requirements->add(requirement);
        }

        /// The snapshots to remove are chosen by the references: a concurrent commit that moves one, e.g. an insert
        /// that advances `main` or a new tag on a snapshot being removed, must make the removal be decided again.
        /// A metadata without `refs` has only `main`, at the current snapshot.
        auto add_ref_requirement = [&](const String & ref_name, Int64 snapshot_id)
        {
            Poco::JSON::Object::Ptr requirement = new Poco::JSON::Object;
            requirement->set("type", "assert-ref-snapshot-id");
            requirement->set("ref", ref_name);
            requirement->set("snapshot-id", snapshot_id);
            requirements->add(requirement);
        };
        if (base_metadata->has("refs"))
        {
            auto refs = base_metadata->getObject("refs");
            for (const auto & ref_name : refs->getNames())
                add_ref_requirement(ref_name, refs->getObject(ref_name)->getValue<Int64>("snapshot-id"));
        }
        else if (base_metadata->has("current-snapshot-id") && !base_metadata->isNull("current-snapshot-id"))
        {
            Int64 current_snapshot_id = base_metadata->getValue<Int64>("current-snapshot-id");
            if (current_snapshot_id >= 0)
                add_ref_requirement("main", current_snapshot_id);
        }

        request_body->set("requirements", requirements);
    }

    {
        Poco::JSON::Array::Ptr updates = new Poco::JSON::Array;

        for (const auto & ref_name : ref_names)
        {
            Poco::JSON::Object::Ptr remove_ref = new Poco::JSON::Object;
            remove_ref->set("action", "remove-snapshot-ref");
            remove_ref->set("ref-name", ref_name);
            updates->add(remove_ref);
        }

        /// One snapshot per update, as the Java client does: catalogs built on older Iceberg versions reject
        /// `remove-snapshots` with more than one id.
        for (Int64 snapshot_id : snapshot_ids)
        {
            Poco::JSON::Object::Ptr remove_snapshots = new Poco::JSON::Object;
            remove_snapshots->set("action", "remove-snapshots");
            Poco::JSON::Array::Ptr ids = new Poco::JSON::Array;
            ids->add(snapshot_id);
            remove_snapshots->set("snapshot-ids", ids);
            updates->add(remove_snapshots);
        }

        request_body->set("updates", updates);
    }

    String response;
    try
    {
        response = sendRequest(*state_snapshot, endpoint, request_body, Poco::Net::HTTPRequest::HTTP_POST, /* ignore_result */ false, /* allow_retries */ true);
    }
    catch (const DB::HTTPException & ex)
    {
        /// 409 Conflict: a requirement failed, the caller retries after re-reading the latest metadata.
        if (ex.getHTTPStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_CONFLICT)
        {
            LOG_DEBUG(log, "removeSnapshots conflict for {}/{}: {}", namespace_name, table_name, ex.displayText());
            return nullptr;
        }
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Iceberg catalog commit of the snapshot removal failed for table {}.{}: {}",
            namespace_name,
            table_name,
            ex.displayText());
    }

    /// `CommitTableResponse`: the metadata the catalog has committed. The caller needs it to tell the files
    /// still referenced by the table from the files that only the removed snapshots referenced.
    Poco::JSON::Parser parser;
    auto response_object = parser.parse(response).extract<Poco::JSON::Object::Ptr>();
    if (!response_object || !response_object->has("metadata"))
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Iceberg catalog response to the snapshot removal for table {}.{} has no metadata",
            namespace_name,
            table_name);
    return response_object->getObject("metadata");
}

bool RestCatalog::updateSchema(
    const String & namespace_name,
    const String & table_name,
    const String & /*new_metadata_path*/,
    const String & /*base_catalog_metadata_location*/,
    Poco::JSON::Object::Ptr new_schema,
    Int32 previous_schema_id) const
{
    const auto state_snapshot = state.get();
    const std::string endpoint = (getBaseURL(*state_snapshot) / state_snapshot->config.prefix / NAMESPACES_ENDPOINT / encodeNamespaceForURI(namespace_name) / "tables" / table_name).generic_string();

    Poco::JSON::Object::Ptr request_body = new Poco::JSON::Object;
    {
        Poco::JSON::Object::Ptr identifier = new Poco::JSON::Object;
        identifier->set("name", table_name);
        identifier->set("namespace", namespaceToJSON(namespace_name));

        request_body->set("identifier", identifier);
    }

    {
        Poco::JSON::Object::Ptr requirement = new Poco::JSON::Object;
        requirement->set("type", "assert-current-schema-id");
        requirement->set("current-schema-id", previous_schema_id);

        Poco::JSON::Array::Ptr requirements = new Poco::JSON::Array;
        requirements->add(requirement);
        request_body->set("requirements", requirements);
    }

    {
        Poco::JSON::Array::Ptr updates = new Poco::JSON::Array;

        {
            Poco::JSON::Object::Ptr add_schema = new Poco::JSON::Object;
            add_schema->set("action", "add-schema");
            add_schema->set("schema", new_schema);
            updates->add(add_schema);
        }

        {
            Poco::JSON::Object::Ptr set_current_schema = new Poco::JSON::Object;
            set_current_schema->set("action", "set-current-schema");
            set_current_schema->set("schema-id", -1);
            updates->add(set_current_schema);
        }

        request_body->set("updates", updates);
    }

    try
    {
        fiu_do_on(DB::FailPoints::rest_catalog_update_schema_http_error,
        {
            throw DB::HTTPException(
                DB::ErrorCodes::FAULT_INJECTED,
                endpoint,
                Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR,
                "Injecting fault when updating schema",
                "");
        });

        /// The schema commit is not replayed at the HTTP layer: if the catalog has applied it but the response
        /// was lost, a replay fails with `409 Conflict`, which the caller takes for a concurrent schema change
        /// and retries against the updated schema, e.g. `ALTER TABLE ADD COLUMN` then fails because the column
        /// already exists. The original error is reported instead.
        sendRequest(*state_snapshot, endpoint, request_body, Poco::Net::HTTPRequest::HTTP_POST, /* ignore_result */ false, /* allow_retries */ false);
    }
    catch (const DB::HTTPException & ex)
    {
        /// 409 Conflict: the `assert-current-schema-id` requirement failed because of a concurrent
        /// schema change, and the caller retries with the current schema.
        if (ex.getHTTPStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_CONFLICT)
        {
            LOG_DEBUG(log, "updateSchema conflict for {}/{}: {}", namespace_name, table_name, ex.displayText());
            return false;
        }
        /// Anything else is not something a retry with the current schema can fix, so report it as is
        /// instead of letting the caller retry until it gives up with an unrelated error.
        LOG_ERROR(log, "updateSchema failed for {}/{}: {}", namespace_name, table_name, ex.displayText());
        throw;
    }
    return true;
}

void RestCatalog::dropTable(const String & namespace_name, const String & table_name, bool delete_data) const
{
    const auto state_snapshot = state.get();
    const std::string endpoint
        = (getBaseURL(*state_snapshot) / state_snapshot->config.prefix / NAMESPACES_ENDPOINT / encodeNamespaceForURI(namespace_name) / "tables" / table_name).generic_string()
        + "?purgeRequested=" + (delete_data ? "true" : "false");

    Poco::JSON::Object::Ptr request_body = nullptr;
    try
    {
        sendRequest(*state_snapshot, endpoint, request_body, Poco::Net::HTTPRequest::HTTP_DELETE, /* ignore_result */ true, /* allow_retries */ true);
        LOG_INFO(log, "Dropped table {}.{} from the catalog (purgeRequested={})", namespace_name, table_name, delete_data);
    }
    catch (const DB::HTTPException & ex)
    {
        throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Failed to drop table {}", ex.displayText());
    }
}

namespace
{

std::chrono::system_clock::time_point parseSasTokenExpiry(const std::string & sas_token)
{
    std::string token = sas_token;
    if (!token.empty() && token.front() == '?')
        token.erase(0, 1);

    Poco::StringTokenizer params(token, "&", Poco::StringTokenizer::TOK_IGNORE_EMPTY | Poco::StringTokenizer::TOK_TRIM);
    for (const auto & param : params)
    {
        if (!param.starts_with("se="))
            continue;

        std::string decoded;
        Poco::URI::decode(param.substr(3), decoded);

        /// Azure accepts `YYYY-MM-DD`, `YYYY-MM-DDThh:mm[<TZD>]` and `YYYY-MM-DDThh:mm:ss[.f{1,7}][<TZD>]`,
        /// where `<TZD>` is `Z` or `+hh:mm` / `-hh:mm`. The `<TZD>` is optional and defaults to UTC.
        static const re2::RE2 expiry_pattern(
            R"((\d{4})-(\d{2})-(\d{2})(?:T(\d{2}):(\d{2})(?::(\d{2})(?:\.\d{1,7})?)?(?:Z|([+-])(\d{2}):(\d{2}))?)?)");
        int year = 0;
        int month = 0;
        int day = 0;
        std::optional<int> hour;
        std::optional<int> minute;
        std::optional<int> second;
        std::optional<std::string> tzd_sign;
        std::optional<int> tzd_hours;
        std::optional<int> tzd_minutes;
        if (!RE2::FullMatch(decoded, expiry_pattern, &year, &month, &day, &hour, &minute, &second, &tzd_sign, &tzd_hours, &tzd_minutes)
            || !Poco::DateTime::isValid(year, month, day, hour.value_or(0), minute.value_or(0), second.value_or(0))
            || tzd_hours.value_or(0) > 23 || tzd_minutes.value_or(0) > 59)
            throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Cannot parse Azure SAS token expiration `{}`", decoded);

        Poco::DateTime date_time(year, month, day, hour.value_or(0), minute.value_or(0), second.value_or(0));
        date_time.makeUTC((tzd_sign == "-" ? -1 : 1) * (tzd_hours.value_or(0) * 3600 + tzd_minutes.value_or(0) * 60));
        return std::chrono::system_clock::from_time_t(date_time.timestamp().epochTime());
    }

    return std::chrono::system_clock::time_point{};
}
}

VendedStorageCredentials RestCatalog::getCredentialsAndEndpoint(Poco::JSON::Object::Ptr object, const String & location) const
{
    auto storage_type = parseStorageTypeFromLocation(location);
    switch (storage_type)
    {
        case StorageType::S3:
        {
            static constexpr auto gcs_token_str = "gcs.oauth2.token";
            static constexpr auto gcs_token_expires_at_str = "gcs.oauth2.token-expires-at";
            static constexpr auto access_key_id_str = "s3.access-key-id";
            static constexpr auto secret_access_key_str = "s3.secret-access-key";
            static constexpr auto session_token_str = "s3.session-token";
            static constexpr auto session_token_expires_at_str = "s3.session-token-expires-at-ms";
            static constexpr auto storage_endpoint_str = "s3.endpoint";

            /// `gs://` also maps to `StorageType::S3`; the merged config may contain both GCS and S3 credentials.
            /// An empty GCS token is skipped, as `suppliesUsableCredentials` does, so that S3 credentials selected from a
            /// `storage-credentials` entry are used instead. For other locations, S3 credentials are preferred if present.
            const bool has_s3_keys = hasNonEmptyString(object, access_key_id_str) && hasNonEmptyString(object, secret_access_key_str);
            if (hasNonEmptyString(object, gcs_token_str) && (location.starts_with("gs://") || !has_s3_keys))
            {
                auto gcs_token = object->get(gcs_token_str).extract<String>();
                LOG_DEBUG(log, "Using GCS OAuth2 token for location {}", location);
                const auto expires_at = tryGetExpirationTime(*object, gcs_token_expires_at_str);
                return {
                    DB::StorageCredentials{.value = DB::BearerToken{DB::SecretString(gcs_token)}, .expires_at = expires_at},
                    "",
                    expires_at.value_or(std::chrono::system_clock::time_point{})};
            }

            std::string access_key_id;
            std::string secret_access_key;
            std::string session_token;
            std::string storage_endpoint;
            if (object->has(access_key_id_str))
                access_key_id = object->get(access_key_id_str).extract<String>();
            if (object->has(secret_access_key_str))
                secret_access_key = object->get(secret_access_key_str).extract<String>();
            if (object->has(session_token_str))
                session_token = object->get(session_token_str).extract<String>();
            if (object->has(storage_endpoint_str))
                storage_endpoint = object->get(storage_endpoint_str).extract<String>();

            const auto expires_at = tryGetExpirationTime(*object, session_token_expires_at_str);
            /// Temporary credentials with an unknown expiration are not cached.
            auto cache_expires_at = expires_at;
            if (!cache_expires_at && !session_token.empty())
                cache_expires_at = std::chrono::system_clock::time_point{};

            LOG_DEBUG(log, "get tokens for location {}", location);
            return {
                DB::StorageCredentials{
                    .value = DB::AWSKeys{
                        .access_key_id = access_key_id,
                        .secret_access_key = DB::SecretString(secret_access_key),
                        .session_token = DB::SecretString(session_token)},
                    .expires_at = expires_at},
                storage_endpoint,
                cache_expires_at};
        }
        case StorageType::Azure:
        {
            /// Azure ADLS Gen2 vended credentials use SAS tokens.
            /// The config keys follow the pattern: adls.sas-token.<account_name>
            /// or adls.sas-token.<account_name>.dfs.core.windows.net
            /// Select the key matching the account of `location` (abfss://container@account.dfs.core.windows.net/path).
            String sas_token;
            if (const auto keys = azureSasTokenKeysForLocation(location))
            {
                /// Skip empty values, as `suppliesUsableCredentials` does when it ranks the `storage-credentials` entries.
                for (const auto & key : *keys)
                {
                    if (hasNonEmptyString(object, key))
                    {
                        sas_token = object->get(key).extract<String>();
                        LOG_DEBUG(log, "Found Azure SAS token with key: {}", key);
                        break;
                    }
                }
            }
            else
            {
                /// `azure://container/path` names no account: use the first vended SAS token.
                std::vector<std::string> names;
                object->getNames(names);
                for (const auto & name : names)
                {
                    if (name.starts_with("adls.sas-token.") && hasNonEmptyString(object, name))
                    {
                        sas_token = object->get(name).extract<String>();
                        LOG_DEBUG(log, "Found Azure SAS token with key: {}", name);
                        break;
                    }
                }
            }

            if (!sas_token.empty())
            {
                const auto cache_expires_at = parseSasTokenExpiry(sas_token);
                return {DB::StorageCredentials{DB::AzureSASToken{DB::SecretString(sas_token)}}, "", cache_expires_at};
            }
            break;
        }
        default:
            break;
    }
    return {std::nullopt, "", std::nullopt};
}

std::optional<VendedStorageCredentials> RestCatalog::tryGetCachedCredentials(
    const std::string & namespace_name, const std::string & table_name, const CatalogStateVersion & state_snapshot) const
{
    std::lock_guard lock(credentials_cache_mutex);
    if (vended_credentials_cache_ttl <= std::chrono::seconds::zero() || state.get() != state_snapshot)
        return std::nullopt;

    auto it = credentials_cache.find({namespace_name, table_name});
    if (it == credentials_cache.end())
        return std::nullopt;
    if (std::chrono::system_clock::now() >= it->second.expires_at.value())
    {
        credentials_cache.erase(it);
        return std::nullopt;
    }

    return it->second;
}

void RestCatalog::cacheCredentials(
    const std::string & namespace_name,
    const std::string & table_name,
    const VendedStorageCredentials & parsed,
    const CatalogStateVersion & state_snapshot) const
{
    if (!parsed.credentials || DB::isEmpty(*parsed.credentials))
        return;

    /// A cache hit is only accepted when the table UUID matches (see `getTableMetadataImpl`), so an entry for a table
    /// without `table-uuid` (allowed in Iceberg v1) could never be used and would only cost an extra load-table request.
    if (parsed.table_uuid.empty())
        return;

    const auto now = std::chrono::system_clock::now();

    std::lock_guard lock(credentials_cache_mutex);
    if (vended_credentials_cache_ttl <= std::chrono::seconds::zero() || state.get() != state_snapshot)
        return;

    /// Saturate: a TTL this large would overflow the clock's duration.
    const auto max_ttl = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::time_point::max() - now);
    auto refresh_after
        = vended_credentials_cache_ttl < max_ttl ? now + vended_credentials_cache_ttl : std::chrono::system_clock::time_point::max();
    if (parsed.expires_at)
    {
        const auto safe_expiry = parsed.expires_at.value() - credentials_expiry_safety_window;
        if (safe_expiry < refresh_after)
            refresh_after = safe_expiry;
    }
    if (refresh_after <= now)
        return;

    if (credentials_cache.size() >= credentials_cache_next_cleanup_size)
    {
        std::erase_if(credentials_cache, [&now](const auto & entry) { return now >= entry.second.expires_at.value(); });
        credentials_cache_next_cleanup_size = std::max(credentials_cache_cleanup_threshold, 2 * credentials_cache.size());
    }
    credentials_cache[{namespace_name, table_name}]
        = VendedStorageCredentials{parsed.credentials, parsed.endpoint, refresh_after, parsed.table_uuid, parsed.location};
}

std::optional<DB::StorageCredentials> RestCatalog::fetchVendedCredentials(
    const String & namespace_name,
    const String & table_name,
    const std::optional<String> & expected_table_uuid,
    const std::optional<String> & expected_location) const
{
    LOG_DEBUG(log, "Update credentials in the catalog");

    DB::HTTPHeaderEntries headers;
    ProfileEvents::increment(ProfileEvents::DataLakeRestCatalogCredentialsVended);
    headers.emplace_back("X-Iceberg-Access-Delegation", "vended-credentials");

    const auto state_snapshot = state.get();
    const std::string endpoint = pathToGenericString(std::filesystem::path(NAMESPACES_ENDPOINT) / encodeNamespaceForURI(namespace_name) / "tables" / table_name);
    auto buf = createReadBuffer(*state_snapshot, pathToGenericString(state_snapshot->config.prefix / endpoint), getLoadTableParams(state_snapshot->config), headers, /* auth_headers */ std::nullopt);

    if (buf->eof())
    {
        LOG_DEBUG(log, "Table doesn't exist (endpoint: {})", endpoint);
        return std::nullopt;
    }

    String json_str;
    readJSONObjectPossiblyInvalid(json_str, *buf);

    Poco::JSON::Parser parser;
    Poco::Dynamic::Var json = parser.parse(json_str);
    const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

    Poco::JSON::Object::Ptr metadata_object;
    if (object->has("metadata"))
        metadata_object = object->get("metadata").extract<Poco::JSON::Object::Ptr>();

    /// Prefix matching uses the table location; metadata may live outside it with a custom `write.metadata.path`.
    std::string location;
    if (metadata_object && metadata_object->has("location"))
        location = metadata_object->get("location").extract<String>();
    else if (object->has("metadata-location"))
        location = object->get("metadata-location").extract<String>();
    else
        throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Cannot read table {}, because no location in response", table_name);
    LOG_DEBUG(log, "Location for table {}: {}", table_name, location);

    const auto table_uuid = parseTableUuid(metadata_object);
    if (expected_table_uuid && table_uuid != *expected_table_uuid)
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Cannot refresh credentials for table {} because its identity changed",
            table_name);

    auto without_trailing_slash = [](std::string_view path)
    {
        while (path.ends_with('/'))
            path.remove_suffix(1);
        return path;
    };
    if (expected_location && without_trailing_slash(location) != without_trailing_slash(*expected_location))
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Cannot refresh credentials for table {} because its location changed from {} to {}",
            table_name, *expected_location, location);

    const auto config_object = effectiveVendedConfig(object, location);
    if (!config_object)
    {
        LOG_DEBUG(log, "No credentials in response for table {} – catalog does not support credential vending", table_name);
        return std::nullopt;
    }

    auto parsed = getCredentialsAndEndpoint(config_object, location);
    parsed.table_uuid = table_uuid;
    parsed.location = location;
    cacheCredentials(namespace_name, table_name, parsed, state_snapshot);
    return parsed.credentials;
}

}

#endif
