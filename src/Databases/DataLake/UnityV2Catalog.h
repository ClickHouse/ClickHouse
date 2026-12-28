#pragma once
#include "config.h"

#if USE_AVRO && USE_PARQUET

#include <Databases/DataLake/ICatalog.h>
#include <Databases/DataLake/HTTPBasedCatalogUtils.h>
#include <Databases/DataLake/RestCatalog.h>
#include <Databases/DataLake/UnityCatalogUtils.h>
#include <IO/HTTPHeaderEntries.h>
#include <Interpreters/Context_fwd.h>
#include <filesystem>
#include <chrono>
#include <mutex>

namespace DataLake
{

/// Unified Unity Catalog that supports both Delta and Iceberg tables
/// in a single database, with auto-detection of table format.
/// Supports PAT, OAuth (client_id:client_secret) and `auth_header`.
class UnityV2Catalog final : public ICatalog, private DB::WithContext
{
public:
    /// catalog_credential_ is either a bearer token or "client_id:client_secret".
    UnityV2Catalog(
        const std::string & catalog_,
        const std::string & base_url_,
        std::string_view catalog_credential_,
        const std::string & auth_scope_,
        std::string_view auth_header_,
        const std::string & oauth_server_uri_,
        DB::ContextPtr context_,
        DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_);

    ~UnityV2Catalog() override;

    /// Forwarded to the inner Iceberg REST catalog, including the ones rebuilt after a token refresh.
    /// Call it right after construction, before the catalog is shared.
    void setVendedCredentials(bool vended_credentials_) { vended_credentials = vended_credentials_; }

    bool empty() const override;
    CatalogTables getTables() const override;
    Namespaces getNamespaces() const override;
    CatalogTables listTablesInNamespaceDirect(const std::string & namespace_name) const override;
    bool existsTable(const std::string & schema_name, const std::string & table_name) const override;

    /// TODO: Managed Iceberg tables could be created through the inner Iceberg REST catalog without a location.
    /// Override `writesInitialMetadata` and `createTableAtDefaultLocation` and forward them to `getIcebergRestCatalog`.
    void createTable(
        const String & namespace_name,
        const String & table_name,
        const String & table_location,
        Poco::JSON::Object::Ptr metadata_content) const override;

    std::optional<std::string> getDefaultTableLocation(
        const std::string & namespace_name,
        const std::string & table_name) const override;

    /// Only checks that the schema exists. Unity schemas carry ownership and grants, so `CREATE TABLE` must not create them.
    void createNamespaceIfNotExists(const String & namespace_name) const override;

    void dropTable(const String & namespace_name, const String & table_name, bool delete_data) const override;

    void getTableMetadata(
        const std::string & namespace_name,
        const std::string & table_name,
        TableMetadata & result) const override;

    bool tryGetTableMetadata(
        const std::string & schema_name,
        const std::string & table_name,
        TableMetadata & result) const override;

    std::optional<StorageType> getStorageType() const override { return std::nullopt; }

    DB::DatabaseDataLakeCatalogType getCatalogType() const override
    {
        return DB::DatabaseDataLakeCatalogType::UNITY;
    }

    /// Serves both Delta and Iceberg tables, so the format is detected per table.
    DataLakeTableFormat getTableFormat(const TableMetadata & table_metadata) const override
    {
        return table_metadata.getTableFormat();
    }

    ICatalog::CredentialsRefreshCallback getCredentialsConfigurationCallback(
        const DB::StorageID & table_id, const TableMetadata & table_metadata) override;

    /// Catalog-managed Delta tables only: the provider asks the Unity Delta-Tables API for the
    /// commits that the catalog ratified but has not published to `_delta_log` yet.
    DeltaCatalogCommitsProvider getDeltaCatalogCommitsProvider(
        const std::string & schema_name, const std::string & table_name, const TableMetadata & table_metadata) const override;

    /// Reads `delta/v1/catalogs/{warehouse}/schemas/{schema}/tables/{table}`.
    DeltaCatalogCommits getDeltaCatalogCommits(const std::string & schema_name, const std::string & table_name) const;

    /// Delta tables only: Iceberg tables get write credentials from the Iceberg REST catalog.
    ICatalog::CredentialsRefreshCallback getWriteCredentialsConfigurationCallback(const DB::StorageID & table_id) override;

    /// Iceberg tables go through the Iceberg REST endpoint, which commits atomically.
    /// Without this, a write would leave metadata files in the table location before failing.
    bool isTransactional() const override { return true; }

    [[nodiscard]] bool supportsMetadataUpdates() const override { return true; }

    /// Iceberg commits are forwarded to the Iceberg REST endpoint. Delta writes commit through `_delta_log` and never get here.
    bool updateMetadata(
        const String & namespace_name,
        const String & table_name,
        const String & new_metadata_path,
        const String & base_catalog_metadata_location,
        Poco::JSON::Object::Ptr new_snapshot,
        Poco::JSON::Object::Ptr new_metadata) const override;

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

private:
    const std::string base_url_str;
    const std::filesystem::path base_url;
    const LoggerPtr log;

    /// Auth state: a user-supplied header, or a Bearer token (static or minted via OAuth).
    std::optional<DB::HTTPHeaderEntry> auth_header;
    std::string client_id;
    DB::SecretString client_secret;
    std::string auth_scope;
    std::string oauth_server_uri;
    bool use_oauth = false;
    const DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode;
    bool vended_credentials = true;

    /// Guards the token and everything derived from it, because `iceberg_rest_catalog` embeds the token in its auth header.
    mutable std::mutex token_mutex;
    mutable std::optional<AccessToken> access_token TSA_GUARDED_BY(token_mutex);

    /// Lazy-initialized RestCatalog for Iceberg table metadata,
    /// pointing to {base_url}/iceberg-rest.
    mutable std::shared_ptr<RestCatalog> iceberg_rest_catalog TSA_GUARDED_BY(token_mutex);

    /// Retries `make_request` once with a fresh token when the catalog rejects the cached one.
    template <typename Func>
    auto requestWithRetry(Func && make_request) const;

    std::pair<Poco::Dynamic::Var, std::string> getJSONRequest(
        const std::string & route,
        const Poco::URI::QueryParameters & params = {}) const;

    std::pair<Poco::Dynamic::Var, std::string> postJSONRequest(
        const std::string & route,
        std::function<void(DB::WriteBuffer &)> out_stream_callback) const;

    void deleteRequest(const std::string & route) const;

    /// The `table_type` field of the table, such as `MANAGED` or `EXTERNAL`.
    String getTableType(const String & full_table_name) const;

    DB::SecretString getBearerToken(bool force_refresh = false) const;

    /// `auth_header` when set, otherwise the Bearer token.
    DB::HTTPHeaderEntries getAuthHeaders(bool force_refresh) const;

    /// Uses `auth_header_` only when `catalog_credential_` is empty, as in `RestCatalog`.
    void maybeSetAuthHeader(std::string_view catalog_credential_, std::string_view auth_header_);

    void checkNamespaceExists(const std::string & schema_name) const;

    /// Whether the catalog `warehouse` has the schema `schema_name`; any error other than 404 propagates.
    [[nodiscard]] bool schemaExists(const std::string & schema_name) const;

    /// Fetches a token from the OAuth server.
    AccessToken retrieveAccessToken() const;

    /// URL-encoded client-credentials grant parameters.
    std::string getOAuthRequestParams() const;

    /// `force_refresh` mints a new token even when the cached one has not expired yet.
    void ensureBearerToken(bool force_refresh = false) const TSA_REQUIRES(token_mutex);

    ICatalog::Namespaces getSchemas(const std::string & base_prefix, size_t limit = 0) const;
    CatalogTables getTablesForSchema(const std::string & schema, size_t limit = 0) const;

    /// Like `getTablesForSchema`, but a schema that does not exist (for example, dropped after it was
    /// listed) has no tables instead of being an error.
    [[nodiscard]] CatalogTables getTablesForSchemaIfExists(const std::string & schema, size_t limit = 0) const;

    DataLakeTableFormat detectTableFormat(const Poco::JSON::Object::Ptr & table_json) const;

    bool tryGetDeltaTableMetadata(
        const std::string & full_table_name,
        const Poco::JSON::Object::Ptr & table_json,
        TableMetadata & result) const;

    /// Asks the catalog for temporary credentials for Delta tables, `operation` is `READ` or `READ_WRITE`.
    std::shared_ptr<IStorageCredentials> getDeltaCredentials(
        const std::string & table_id, StorageType storage_type, const std::string & operation) const;

    ICatalog::CredentialsRefreshCallback getDeltaCredentialsCallback(const std::string & unity_table_id, const std::string & operation);

    /// Return `nullptr` when the response carries no credentials of that kind.
    std::shared_ptr<IStorageCredentials> parseS3Credentials(const Poco::JSON::Object::Ptr & response) const;
    std::shared_ptr<IStorageCredentials> parseAzureCredentials(const Poco::JSON::Object::Ptr & response) const;

    /// `force_refresh` rebuilds the catalog around a freshly minted token.
    std::shared_ptr<RestCatalog> getIcebergRestCatalog(bool force_refresh = false) const;
};

}

#endif
