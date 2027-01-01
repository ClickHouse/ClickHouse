#pragma once
#include <Parsers/StorageID.h>
#include "config.h"

#if USE_PARQUET

#include <Databases/DataLake/ICatalog.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <IO/HTTPHeaderEntries.h>
#include <Interpreters/Context_fwd.h>
#include <filesystem>
#include <Poco/JSON/Object.h>
#include <Databases/DataLake/HTTPBasedCatalogUtils.h>

namespace DataLake
{

class UnityCatalog final : public ICatalog, private DB::WithContext
{
public:
    UnityCatalog(
        const std::string & catalog_,
        const std::string & base_url_,
        std::string_view catalog_credential_,
        DB::ContextPtr context_);

    ~UnityCatalog() override = default;

    [[nodiscard]] bool empty() const override;

    [[nodiscard]] CatalogTables getTables() const override;

    [[nodiscard]] Namespaces getNamespaces() const override;

    [[nodiscard]] bool existsTable(const std::string & schema_name, const std::string & table_name) const override;

    void getTableMetadata(
        const std::string & namespace_name,
        const std::string & table_name,
        TableMetadata & result) const override;

    bool tryGetTableMetadata(
        const std::string & schema_name,
        const std::string & table_name,
        TableMetadata & result) const override;

    [[nodiscard]] std::optional<StorageType> getStorageType() const override { return std::nullopt; }

    [[nodiscard]] DB::DatabaseDataLakeCatalogType getCatalogType() const override
    {
        return DB::DatabaseDataLakeCatalogType::UNITY;
    }

    [[nodiscard]] DataLakeTableFormat getTableFormat(const TableMetadata &) const override { return DataLakeTableFormat::DELTA; }

    void checkDirectCommitIsAllowed(const std::string & schema_name, const std::string & table_name, const DB::UUID & table_uuid) const override;

    [[nodiscard]] std::optional<std::string> getDefaultTableLocation(
        const std::string & namespace_name,
        const std::string & table_name) const override;

    void createNamespaceIfNotExists(const String & namespace_name) const override;

    /// Register a freshly created external DELTA table with Unity; `metadata_content` holds the Delta schema from `createInitial`.
    /// The shared `ICatalog` parameter (a `vN.metadata.json` path for Iceberg) is the table's storage location for DeltaLake/Unity.
    void createTable(
        const String & namespace_name,
        const String & table_name,
        const String & table_location,
        Poco::JSON::Object::Ptr metadata_content) const override;

    DB::StorageCredentialsProviderPtr getWriteCredentialsProvider(const DB::StorageID & table_id) const override;

    /// Asks the catalog for temporary credentials of a Delta table. `operation` is `READ` or `READ_WRITE`.
    /// `std::nullopt` if the catalog gives none, or does not vend credentials for this storage.
    std::optional<DB::StorageCredentials> requestTableCredentials(
        const String & unity_table_id, StorageType storage_type, const String & operation) const;

private:
    const std::filesystem::path base_url;
    const LoggerPtr log;

    const DB::SecretString bearer_token;

    [[nodiscard]] std::pair<Poco::Dynamic::Var, std::string> getJSONRequest(const std::string & route, const Poco::URI::QueryParameters & params = {}) const;
    std::pair<Poco::Dynamic::Var, std::string> postJSONRequest(const std::string & route, std::function<void(DB::WriteBuffer &)> out_stream_callaback) const;

    [[nodiscard]] DataLake::ICatalog::Namespaces getSchemas(const std::string & base_prefix, size_t limit = 0) const;

    /// Throw if the catalog `warehouse` has no schema `schema_name` (or the catalog itself does not exist), so
    /// a misconfigured namespace stays an error instead of being reported as an absent table by `existsTable`.
    void checkNamespaceExists(const std::string & schema_name) const;

    /// Whether the catalog `warehouse` has the schema `schema_name`; any error other than 404 propagates.
    [[nodiscard]] bool schemaExists(const std::string & schema_name) const;

    [[nodiscard]] CatalogTables getTablesForSchema(const std::string & schema, size_t limit = 0) const;

    /// Like `getTablesForSchema`, but a schema that does not exist (for example, dropped after it was
    /// listed) has no tables instead of being an error.
    [[nodiscard]] CatalogTables getTablesForSchemaIfExists(const std::string & schema, size_t limit = 0) const;
    [[nodiscard]] CatalogTables listTablesInNamespaceDirect(const std::string & namespace_name) const override;

    DB::CredentialsSourcePtr createTableCredentialsSource(
        const String & unity_table_id, StorageType storage_type, const String & operation) const;

    bool getTableMetadataImpl(
        const std::string & namespace_name,
        const std::string & table_name,
        TableMetadata & result) const;
};

}

#endif
