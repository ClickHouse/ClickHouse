#pragma once
#include "config.h"

#if USE_AVRO
#include <Databases/DataLake/ICatalog.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Common/MultiVersion.h>
#include <Common/SecretString.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/HTTPHeaderEntries.h>
#include <Databases/DataLake/HTTPBasedCatalogUtils.h>
#include <Interpreters/Context_fwd.h>
#include <base/defines.h>
#include <chrono>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <unordered_set>
#include <Poco/JSON/Object.h>

namespace DB
{
class ReadBuffer;
}

namespace DataLake
{

/// Parses "Name: value" into a header entry.
DB::HTTPHeaderEntry parseAuthHeader(std::string_view auth_header);

/// Vended credentials of a table as they are parsed from a response of the catalog, and kept in the cache.
struct VendedStorageCredentials
{
    std::optional<DB::StorageCredentials> credentials;
    std::string endpoint;
    /// Until when the credentials may be reused from the cache. Unlike `StorageCredentials::expires_at`, the epoch if
    /// the credentials are temporary but their expiration is not known, so that they are not cached.
    std::optional<std::chrono::system_clock::time_point> expires_at;
    std::string table_uuid{};
    std::string location{};
};

class RestCatalog : public ICatalog, public DB::WithContext
{
public:
    explicit RestCatalog(
        const std::string & warehouse_,
        const std::string & base_url_,
        std::string_view catalog_credential_,
        const std::string & auth_scope_,
        std::string_view auth_header_,
        const std::string & oauth_server_uri_,
        bool oauth_server_use_request_body_,
        bool flat_namespaces_,
        DB::ContextPtr context_,
        DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_);

    ~RestCatalog() override = default;

    bool empty() const override;

    CatalogTables getTables() const override;

    Namespaces getNamespaces() const override;

    bool existsTable(const std::string & namespace_name, const std::string & table_name) const override;

    void getTableMetadata(
        const std::string & namespace_name,
        const std::string & table_name,
        TableMetadata & result) const override;

    bool tryGetTableMetadata(
        const std::string & namespace_name,
        const std::string & table_name,
        TableMetadata & result) const override;

    std::optional<StorageType> getStorageType() const override;

    std::string getStorageEndpoint() const override;

    DB::DatabaseDataLakeCatalogType getCatalogType() const override
    {
        return DB::DatabaseDataLakeCatalogType::ICEBERG_REST;
    }

    /// Inherited by every catalog based on the Iceberg REST protocol.
    DataLakeTableFormat getTableFormat(const TableMetadata &) const override { return DataLakeTableFormat::ICEBERG; }

    std::optional<std::string> getDefaultTableLocation(
        const std::string & namespace_name,
        const std::string & table_name) const override;

    bool assignsLocationToNewNamespaces() const override { return true; }

    void createTable(const String & namespace_name, const String & table_name, const String & new_metadata_path, Poco::JSON::Object::Ptr metadata_content) const override;

    void createTableAtDefaultLocation(const String & namespace_name, const String & table_name, Poco::JSON::Object::Ptr metadata_content) const override;

    [[nodiscard]] bool supportsMetadataUpdates() const override { return true; }

    bool updateMetadata(const String & namespace_name, const String & table_name, const String & new_metadata_path, const String & base_catalog_metadata_location, Poco::JSON::Object::Ptr new_snapshot, Poco::JSON::Object::Ptr new_metadata) const override;

    bool updateSchema(
        const String & namespace_name,
        const String & table_name,
        const String & new_metadata_path,
        const String & base_catalog_metadata_location,
        Poco::JSON::Object::Ptr new_schema,
        Int32 previous_schema_id) const override;

    Poco::JSON::Object::Ptr removeSnapshots(
        const String & namespace_name,
        const String & table_name,
        Poco::JSON::Object::Ptr base_metadata,
        const std::vector<Int64> & snapshot_ids,
        const std::vector<String> & ref_names) const override;

    bool isTransactional() const override { return true; }

    /// The Iceberg REST spec makes the server write the metadata file on create.
    bool writesInitialMetadata() const override { return true; }

    void dropTable(const String & namespace_name, const String & table_name, bool delete_data) const override;

    /// Loads the table again to get new vended credentials. `std::nullopt` if the catalog gives none.
    /// Throws if the table UUID or its location are not the expected ones, if they are given.
    std::optional<DB::StorageCredentials> fetchVendedCredentials(
        const String & namespace_name,
        const String & table_name,
        const std::optional<String> & expected_table_uuid = std::nullopt,
        const std::optional<String> & expected_location = std::nullopt) const;

    void setVendedCredentialsCacheTTL(std::chrono::seconds ttl) override;
    void setVendedCredentials(bool vended_credentials_) { vended_credentials = vended_credentials_; }

    struct Config
    {
        /// Prefix is a path of the catalog endpoint,
        /// e.g. /v1/{prefix}/namespaces/{namespace}/tables/{table}
        std::filesystem::path prefix;
        /// Base location is location of data in storage
        /// (in filesystem or object storage).
        std::string default_base_location;
        /// `snapshot-loading-mode` from `defaults` and from `overrides`, empty if absent.
        std::string default_snapshot_loading_mode;
        std::string override_snapshot_loading_mode;
        /// `uri` of the `overrides` with `v1` appended, if it is on the scheme, host and port of `base_url`.
        std::filesystem::path uri;
        /// `s3.endpoint`, the one from `overrides` takes precedence over the one from `defaults`.
        std::string storage_endpoint;

        [[nodiscard]] std::string toString() const;
    };

    /// Credentials together with the catalog configuration they resolve to
    /// (the /v1/config response depends on the credentials), published as one
    /// atomic snapshot so readers never see a torn combination of them.
    struct CatalogState
    {
        std::optional<DB::HTTPHeaderEntry> auth_header;
        std::string client_id;
        DB::SecretString client_secret;
        std::string tenant_id;
        DB::SecretString bearer_token;
        DB::SecretString refresh_token;
        Config config;
    };
    using CatalogStateVersion = MultiVersion<CatalogState>::Version;

    CatalogStateVersion getStateSnapshot() const { return state.get(); }

    ICatalog::PreparedSettingsChangesPtr prepareSettingsChanges(const DB::SettingsChanges & changes) override;

    void commitSettingsChanges(ICatalog::PreparedSettingsChangesPtr prepared) override;

    /// Check that we actually support these settings alter
    static void validateSettingsChangesImpl(
        const DB::SettingsChanges & changes,
        const std::unordered_set<std::string> & alterable_settings,
        const std::string & auth_mode_description);

    /// `credential_mode` means the catalog authenticates with `catalog_credential`,
    /// `header_mode` with `auth_header`. The mode is fixed when the database is created.
    static void validateSettingsChanges(const DB::SettingsChanges & changes, bool credential_mode, bool header_mode);

protected:
    RestCatalog(
        const std::string & warehouse_,
        const std::string & base_url_,
        const std::string & auth_scope_,
        const std::string & oauth_server_uri_,
        bool oauth_server_use_request_body_,
        bool flat_namespaces_,
        DB::ContextPtr context_,
        DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_);

    void createNamespaceIfNotExists(const String & namespace_name) const override;

    std::optional<std::string> getNamespaceLocation(const std::string & namespace_name) const;

    const std::filesystem::path base_url;

    std::filesystem::path getBaseURL(const CatalogState & catalog_state) const
    {
        return catalog_state.config.uri.empty() ? base_url : catalog_state.config.uri;
    }

    const LoggerPtr log;

    MultiVersion<CatalogState> state{std::make_unique<const CatalogState>()};

    /// Parameters for OAuth (common for REST catalog).
    bool update_token_if_expired = false;
    std::string auth_scope;
    std::string oauth_server_uri;
    bool oauth_server_use_request_body;
    bool flat_namespaces = false;
    bool vended_credentials = true;
    const DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode;
    mutable MultiVersion<AccessToken> access_token;

    static constexpr size_t credentials_cache_cleanup_threshold = 1000;

    static constexpr std::chrono::seconds credentials_expiry_safety_window{60};
    mutable std::mutex credentials_cache_mutex;
    std::chrono::seconds vended_credentials_cache_ttl TSA_GUARDED_BY(credentials_cache_mutex){std::chrono::seconds::zero()};

    mutable std::map<std::pair<std::string, std::string>, VendedStorageCredentials> credentials_cache
        TSA_GUARDED_BY(credentials_cache_mutex);
    /// Cache size at which expired entries are purged; doubles with the live size to keep insertion amortized O(log n).
    mutable size_t credentials_cache_next_cleanup_size TSA_GUARDED_BY(credentials_cache_mutex) = credentials_cache_cleanup_threshold;

    Poco::Net::HTTPBasicCredentials credentials{};

    /// `catalog_state` is the snapshot the caller derived the endpoint from, so that one
    /// request never mixes the endpoint of one state version with the auth of another.
    /// Virtual so `S3TablesCatalog` can override the network primitive for SigV4 signing;
    /// default arguments are therefore omitted (clang-tidy `google-default-arguments`).
    virtual std::unique_ptr<DB::ReadBuffer> createReadBuffer(
        const CatalogState & catalog_state,
        const std::string & endpoint,
        const Poco::URI::QueryParameters & params,
        const DB::HTTPHeaderEntries & headers,
        const std::optional<DB::HTTPHeaderEntries> & auth_headers) const;

    Poco::URI::QueryParameters createParentNamespaceParams(const std::string & base_namespace) const;

    /// ClickHouse reads snapshots from the metadata file, so the load-table response needs only the referenced ones.
    Poco::URI::QueryParameters getLoadTableParams(const Config & config) const;

    using StopCondition = std::function<bool(const std::string & namespace_name)>;
    using ExecuteFunc = std::function<void(const std::string & namespace_name)>;

    void getNamespacesRecursive(
        const std::string & base_namespace,
        Namespaces & result,
        StopCondition stop_condition,
        ExecuteFunc func) const;

    /// Whether this catalog has flat (single-level) namespaces, either because its type is always flat
    /// (BigLake, Databricks Delta Sharing, S3 Tables) or because of the `flat_namespaces` database
    /// setting. Such catalogs are never asked for sub-namespaces (see `getNamespacesRecursive`): they
    /// either echo the parent back for any `parent` (which would recurse without bound) or reject it.
    bool hasFlatNamespaces() const;

    /// List the immediate child namespaces directly under `base_namespace`
    /// (single level, not recursive). An empty base lists the root namespaces.
    Namespaces listChildNamespaces(const std::string & base_namespace) const;

    Namespaces parseNamespaces(DB::ReadBuffer & buf, const std::string & base_namespace, String & next_page_token) const;

    /// Non-recursive list of tables directly in `base_namespace` (not in sub-namespaces).
    /// `limit` is a soft cap on the number of returned names; 0 means no limit.
    DB::Names listTablesInNamespace(const std::string & base_namespace, size_t limit = 0) const;

    CatalogTables listTablesInNamespaceDirect(const std::string & namespace_name) const override;

    DB::Names parseTables(DB::ReadBuffer & buf, const std::string & base_namespace, size_t limit, String & next_page_token) const;

    bool getTableMetadataImpl(
        const std::string & namespace_name,
        const std::string & table_name,
        TableMetadata & result,
        bool allow_credentials_cache = true) const;

    /// Load catalog config (special http handler) utilizing information from catalog_state and auth_headers.
    /// `catalog_state.config` must not have a `uri`: the config is always requested from `base_url`.
    Config loadConfig(const CatalogState & catalog_state, const std::optional<DB::HTTPHeaderEntries> & auth_headers = std::nullopt);
    virtual DB::HTTPHeaderEntries getAuthHeaders(const CatalogState & catalog_state, bool update_token) const;

    void validateAuthHeaders(const DB::HTTPHeaderEntry & header) const;
    static void parseCatalogConfigurationSettings(
        const Poco::JSON::Object::Ptr & object, Config & result, std::string & snapshot_loading_mode);

    /// Returns the body of the response, empty with `ignore_result`.
    virtual String sendRequest(
        const CatalogState & catalog_state,
        const String & endpoint,
        Poco::JSON::Object::Ptr request_body,
        const String & method,
        bool ignore_result,
        bool allow_retries) const;

    class VendedCredentialsSource;

    VendedStorageCredentials getCredentialsAndEndpoint(Poco::JSON::Object::Ptr object, const String & location) const;

    /// Returns nothing if `state_snapshot` is no longer the current state.
    std::optional<VendedStorageCredentials> tryGetCachedCredentials(
        const std::string & namespace_name, const std::string & table_name, const CatalogStateVersion & state_snapshot) const;

    void cacheCredentials(
        const std::string & namespace_name,
        const std::string & table_name,
        const VendedStorageCredentials & parsed,
        const CatalogStateVersion & state_snapshot) const;

    AccessToken retrieveAccessToken(const std::string & client_id, std::string_view client_secret) const;

    struct PreparedAuthChanges;

    /// Hook for `prepareSettingsChanges`: validate `changes` and apply them to `new_state`,
    /// building the new auth artifacts, without publishing anything. When the OAuth
    /// credentials change, the eagerly fetched token goes into `new_access_token` and
    /// `new_auth_headers`, so that wrong credentials fail the ALTER right here and the
    /// config reload authenticates with the new token instead of the cached one.
    virtual void applySettingsChangesToState(
        const DB::SettingsChanges & changes,
        const CatalogState & old_state,
        CatalogState & new_state,
        std::optional<DB::HTTPHeaderEntries> & new_auth_headers,
        std::unique_ptr<AccessToken> & new_access_token);

private:
    [[nodiscard]] bool isSnapshotCommitted(const CatalogState & catalog_state, const String & endpoint, const Poco::JSON::Object::Ptr & snapshot) const;

    /// Builds the body of the `POST /tables` request. If there is no `location`, the catalog uses its default location.
    Poco::JSON::Object::Ptr buildCreateTableRequestBody(
        const String & table_name, const std::optional<String> & location, Poco::JSON::Object::Ptr metadata_content) const;

    std::string getCreateTableEndpoint(const CatalogState & catalog_state, const String & namespace_name) const;
};

class OneLakeCatalog : public RestCatalog
{
public:
    /// The authentication mode, fixed when the database is created:
    /// exactly one of `onelake_bearer_token`, `onelake_refresh_token` (+ client id)
    /// or the `onelake_client_id` + `onelake_client_secret` pair is provided.
    enum class AuthMode
    {
        BearerToken,
        RefreshToken,
        ClientCredentials,
    };

    static AuthMode getAuthMode(std::string_view bearer_token, std::string_view refresh_token)
    {
        if (!bearer_token.empty())
            return AuthMode::BearerToken;
        if (!refresh_token.empty())
            return AuthMode::RefreshToken;
        return AuthMode::ClientCredentials;
    }

    explicit OneLakeCatalog(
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
        DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_);

    DB::DatabaseDataLakeCatalogType getCatalogType() const override
    {
        return DB::DatabaseDataLakeCatalogType::ICEBERG_ONELAKE;
    }

    std::optional<std::string> getDefaultTableLocation(
        const std::string & namespace_name,
        const std::string & table_name) const override;

    DB::HTTPHeaderEntries getAuthHeaders(const CatalogState & catalog_state, bool update_token) const override;

    static void validateSettingsChanges(const DB::SettingsChanges & changes, AuthMode auth_mode);

    /// A currently valid access token together with its expiration time, for object storage
    /// access in refresh-token mode. Renews the token transparently when it is expired.
    std::pair<DB::SecretString, std::chrono::system_clock::time_point> getCurrentAccessToken() const;

protected:
    void applySettingsChangesToState(
        const DB::SettingsChanges & changes,
        const CatalogState & old_state,
        CatalogState & new_state,
        std::optional<DB::HTTPHeaderEntries> & new_auth_headers,
        std::unique_ptr<AccessToken> & new_access_token) override;

private:
    /// Cached access token for refresh-token mode; renews it via the refresh token grant
    /// when it is missing, expired, or `force_update` is set.
    AccessToken getValidAccessToken(const CatalogState & catalog_state, bool force_update) const;

    /// Redeems the refresh token from `catalog_state` for an access token
    /// (`grant_type=refresh_token` against the Entra ID token endpoint).
    AccessToken retrieveAccessTokenViaRefreshToken(const CatalogState & catalog_state) const;
};

class BigLakeCatalog : public RestCatalog
{
public:
    explicit BigLakeCatalog(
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
        DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_);

    DB::DatabaseDataLakeCatalogType getCatalogType() const override
    {
        return DB::DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE;
    }

    DB::HTTPHeaderEntries getAuthHeaders(const CatalogState & catalog_state, bool update_token) const override;

    const std::string & getGoogleADCClientId() const { return google_adc_client_id; }
    std::string_view getGoogleADCClientSecret() const { return google_adc_client_secret; }
    std::string_view getGoogleADCRefreshToken() const { return google_adc_refresh_token; }
    std::string_view getGoogleServiceAccountKey() const { return google_service_account_key; }

private:
    /// Parameters for Google Cloud OAuth2 (BigLake).
    const std::string google_project_id;
    const std::string google_service_account;
    const std::string google_metadata_service;
    const std::string google_adc_client_id;
    const DB::SecretString google_adc_client_secret;
    const DB::SecretString google_adc_refresh_token;
    const std::string google_adc_quota_project_id;
    const DB::SecretString google_service_account_key;
    /// Effective `s3_allow_server_credentials_in_user_queries` captured when the database was created; the
    /// catalog is cached and holds the global context, whose settings never reflect the creating session.
    const bool allow_server_credentials_in_user_queries;

    AccessToken retrieveGoogleCloudAccessToken() const;
    AccessToken retrieveGoogleCloudAccessTokenFromRefreshToken() const;
    AccessToken retrieveGoogleCloudAccessTokenFromServiceAccountKey() const;

    /// Whether Google OAuth is explicitly configured; otherwise the generic REST catalog auth is used.
    bool usesGoogleOAuth() const
    {
        return !google_project_id.empty() || !google_adc_client_id.empty() || !google_service_account_key.empty();
    }
};

/// Databricks Delta Sharing exposes an Iceberg REST catalog with a flat, single-level namespace model
/// (share -> namespace/schema -> table) and ignores the `parent` filter when listing namespaces. It is
/// otherwise a plain REST catalog, so it reuses RestCatalog's behaviour and only reports a distinct type
/// so `hasFlatNamespaces()` applies the same top-level-only listing used for BigLake.
class DeltaSharingCatalog : public RestCatalog
{
public:
    using RestCatalog::RestCatalog;

    DB::DatabaseDataLakeCatalogType getCatalogType() const override
    {
        return DB::DatabaseDataLakeCatalogType::ICEBERG_DELTA_SHARING;
    }
};

/// Snowflake Horizon Catalog embeds Apache Polaris and exposes the Iceberg REST API at
/// `https://<account>.snowflakecomputing.com/polaris/api/catalog`.
///
/// Horizon auth differs from Open Catalog / self-hosted Polaris in two ways:
/// 1. Programmatic Access Tokens (PAT) and key-pair JWTs are passed as OAuth `client_secret` only
///    (no `client_id`), with scope `session:role:<ROLE>`.
/// 2. External OAuth / pre-exchanged access tokens can be supplied as a bearer `auth_header`.
///
/// `catalog_credential` is always the OAuth `client_secret` (PAT or key-pair JWT). Unlike
/// `catalog_type = 'rest'`, it is not split on `:`, because Snowflake PATs may contain colons.
/// For a pre-exchanged access token, use `auth_header` instead.
class HorizonCatalog : public RestCatalog
{
public:
    explicit HorizonCatalog(
        const std::string & warehouse_,
        const std::string & base_url_,
        std::string_view catalog_credential_,
        const std::string & auth_scope_,
        std::string_view auth_header_,
        const std::string & oauth_server_uri_,
        bool oauth_server_use_request_body_,
        bool flat_namespaces_,
        DB::ContextPtr context_,
        DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_);

    DB::DatabaseDataLakeCatalogType getCatalogType() const override
    {
        return DB::DatabaseDataLakeCatalogType::ICEBERG_HORIZON;
    }

    static void validateSettingsChanges(const DB::SettingsChanges & changes, bool credential_mode, bool header_mode);

    /// Horizon credentials are secret-only: the whole string is the OAuth client_secret.
    static std::pair<std::string, DB::SecretString> parseHorizonCredential(std::string_view catalog_credential);

protected:
    void applySettingsChangesToState(
        const DB::SettingsChanges & changes,
        const CatalogState & old_state,
        CatalogState & new_state,
        std::optional<DB::HTTPHeaderEntries> & new_auth_headers,
        std::unique_ptr<AccessToken> & new_access_token) override;
};

}

#endif
