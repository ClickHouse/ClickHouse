#pragma once
#include <optional>
#include <Core/Types.h>
#include <Core/NamesAndTypes.h>
#include <Core/SettingsEnums.h>
#include <Common/SettingsChanges.h>
#include <Common/SecretString.h>
#include <Parsers/StorageID.h>
#include <Databases/DataLake/StorageCredentials.h>
#include <Storages/ObjectStorage/StorageObjectStorageSettings.h>
#include <Databases/DataLake/DatabaseDataLakeStorageType.h>
#include <Poco/JSON/Object.h>

#include <functional>
#include <memory>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace DB
{
struct DatabaseDataLakeSettings;
}

namespace DataLake
{

using StorageType = DB::DatabaseDataLakeStorageType;
StorageType parseStorageTypeFromLocation(const std::string & location);
StorageType parseStorageTypeFromString(const std::string &type);
std::optional<StorageType> tryParseStorageTypeFromString(const std::string & type);

/// Percent-encodes the bytes a URI cannot carry raw (controls, space, DEL, non-ASCII, `?`, `#`) and every `%` that
/// `S3::URI` would read literally: one that does not start an escape, or any `%` when the URL has a raw `?`.
std::string encodeLocationForURI(std::string_view location);

/// Registry of `ALTER DATABASE ... MODIFY SETTING` validators. Each catalog that
/// supports altering settings registers its own validator; catalog types without
/// a registered validator do not support altering settings and get `NOT_IMPLEMENTED`.
class CatalogSettingsAlterValidatorFactory
{
public:
    using Validator = std::function<void(const DB::DatabaseDataLakeSettings & current_settings, const DB::SettingsChanges & changes)>;

    static CatalogSettingsAlterValidatorFactory & instance();

    void registerValidator(DB::DatabaseDataLakeCatalogType catalog_type, Validator validator);

    void validate(const DB::DatabaseDataLakeSettings & current_settings, const DB::SettingsChanges & changes) const;

private:
    std::unordered_map<DB::DatabaseDataLakeCatalogType, Validator> validators;
};

enum class DataLakeTableFormat : uint8_t
{
    UNKNOWN,
    DELTA,
    ICEBERG,
    PAIMON,
};

struct DataLakeSpecificProperties
{
    std::string iceberg_metadata_file_location;
};

/// A class representing table metadata,
/// which was received from Catalog.
class TableMetadata
{
public:
    TableMetadata() = default;

    TableMetadata & withLocation() { with_location = true; return *this; }
    TableMetadata & withSchema() { with_schema = true; return *this; }
    TableMetadata & withStorageCredentials() { with_storage_credentials = true; return *this; }
    TableMetadata & withDataLakeSpecificProperties() { with_datalake_specific_metadata = true; return *this; }
    TableMetadata & withForceAddBucket() { force_add_bucket = true; return *this; }

    [[nodiscard]] bool hasLocation() const;
    [[nodiscard]] bool hasSchema() const;
    [[nodiscard]] bool hasStorageCredentials() const;
    [[nodiscard]] bool hasDataLakeSpecificProperties() const;

    void setLocation(std::string_view location_);
    [[nodiscard]] std::string getLocation() const;
    [[nodiscard]] std::string getLocationWithEndpoint(const std::string & endpoint_, DB::S3UriStyle uri_style = DB::S3UriStyle::AUTO) const;
    [[nodiscard]] std::string getMetadataLocation(const std::string & iceberg_metadata_file_location) const;

    void setEndpoint(const std::string & endpoint_);
    [[nodiscard]] std::string getEndpoint() const { return endpoint; }

    void setSchema(const DB::NamesAndTypesList & schema_);
    [[nodiscard]] const DB::NamesAndTypesList & getSchema() const;

    void setStorageCredentials(std::shared_ptr<IStorageCredentials> credentials_);
    [[nodiscard]] std::shared_ptr<IStorageCredentials> getStorageCredentials() const;

    void setDataLakeSpecificProperties(std::optional<DataLakeSpecificProperties> && metadata);
    [[nodiscard]] std::optional<DataLakeSpecificProperties> getDataLakeSpecificProperties() const;

    void setTableUUID(const std::string & uuid_) { table_uuid = uuid_; }
    [[nodiscard]] std::optional<std::string> getTableUUID() const { return table_uuid; }
    void setTableFormat(DataLakeTableFormat format) { table_format = format; }
    [[nodiscard]] DataLakeTableFormat getTableFormat() const { return table_format; }

    [[nodiscard]] bool requiresLocation() const { return with_location; }
    [[nodiscard]] bool requiresSchema() const { return with_schema; }
    [[nodiscard]] bool requiresCredentials() const { return with_storage_credentials; }
    [[nodiscard]] bool requiresDataLakeSpecificProperties() const { return with_datalake_specific_metadata; }

    [[nodiscard]] StorageType getStorageType() const;
    [[nodiscard]] std::optional<StorageType> tryGetStorageType() const;
    [[nodiscard]] bool isS3Location() const;

    /// Some catalogs (Unity or Glue) may store not only Iceberg/DeltaLake tables but other kinds of "tables"
    /// as simple files or some in-memory tables, or even DataLake tables but in some private storages.
    /// ClickHouse can see these tables via catalog, but obviously cannot read them.
    /// We use these methods to hide such tables from listings (SHOW TABLES, system.tables);
    /// SHOW CREATE TABLE can still describe them (with engine `Other`).
    void setTableIsNotReadable(const std::string & reason)
    {
        if (is_default_readable_table)
        {
            is_default_readable_table = false;
            reason_why_table_is_not_readable = reason;
        }
    }
    [[nodiscard]] bool isDefaultReadableTable() const { return is_default_readable_table; }
    [[nodiscard]] std::string getReasonWhyTableIsUnreadable() const { return reason_why_table_is_not_readable; }

private:
    /// Starts with s3://, file://, etc.
    /// For example, `s3://bucket/`
    std::string location_without_path;
    /// Path to table's data: `/path/to/table/data/`
    std::string path;
    DB::NamesAndTypesList schema;
    // Type of storage
    std::string storage_type_str;

    std::string bucket;
    /// For Azure ABFSS URLs: stores the account with suffix (e.g., "account.dfs.core.windows.net")
    /// This is extracted from URLs like: abfss://container@account.dfs.core.windows.net/path
    std::string azure_account_with_suffix;
    bool force_add_bucket = false;
    /// Endpoint is set and used in case we have non-AWS storage implementation, for example, Minio.
    /// Also not all catalogs support non-AWS storages.
    std::string endpoint;

    /// Storage credentials, which are called "vended credentials".
    std::shared_ptr<IStorageCredentials> storage_credentials;

    /// Specific settings for iceberg and datalake
    std::optional<DataLakeSpecificProperties> data_lake_specific_metadata;

    std::string reason_why_table_is_not_readable;
    std::optional<std::string> table_uuid;

    bool is_default_readable_table = true;
    DataLakeTableFormat table_format = DataLakeTableFormat::UNKNOWN;

    bool with_location = false;
    bool with_schema = false;
    bool with_storage_credentials = false;
    bool with_datalake_specific_metadata = false;

    [[nodiscard]] std::string constructLocation(const std::string & endpoint_, DB::S3UriStyle uri_style) const;
};


/// A table as returned by a catalog's bulk listing, without a per-table metadata fetch.
struct CatalogTable
{
    /// Full name including namespace, e.g. "namespace.table".
    std::string name;

    /// Whether ClickHouse can read this table (Iceberg for Glue/REST/Hive, Delta for Unity).
    /// Mixed catalogs set it from the bulk listing so SHOW TABLES can hide unreadable tables.
    bool is_readable = true;
};

using CatalogTables = std::vector<CatalogTable>;

/// Catalog-layer view of the `name` predicate (translated from `DB::TablesFilter`
/// by `DatabaseDataLake`) so the catalog can restrict which namespaces it lists.
struct TableNameFilter
{
    /// In (`name = 'ns.table'` or `name IN ('ns.a', 'other.b')`) and Like
    /// (`name LIKE 'ns.%'`) prune to specific namespaces; All lists the whole catalog
    /// (fallback when we can't prune).
    enum class Kind
    {
        All,
        In,
        Like,
    };

    Kind kind = Kind::All;
    /// `Like`: the pattern (e.g. `ns.%`).
    std::string value;
    /// `In`: the full table names the query can ask for (e.g. `ns.a`, `other.b`).
    std::vector<std::string> values;
};


struct CatalogSettings
{
    String storage_endpoint;
    String aws_access_key_id;
    DB::SecretString aws_secret_access_key;
    String region;
    String aws_role_arn;
    String aws_role_session_name;
    String aws_external_id;

    [[nodiscard]] DB::SettingsChanges allChanged() const;
};

/// Base class for catalog implementation.
/// Used for communication with the catalog.
class ICatalog : public std::enable_shared_from_this<ICatalog>
{
public:
    using Namespaces = std::vector<std::string>;
    using CredentialsRefreshCallback = std::optional<std::function<std::shared_ptr<DataLake::IStorageCredentials>()>>;

    explicit ICatalog(const std::string & warehouse_) : warehouse(warehouse_) {}

    [[nodiscard]] virtual DB::DatabaseDataLakeCatalogType getCatalogType() const = 0;
    [[nodiscard]] virtual DataLakeTableFormat getTableFormat(const TableMetadata & table_metadata) const = 0;
    [[nodiscard]] std::string_view getTableEngineName(const TableMetadata & table_metadata) const;

    virtual ~ICatalog() = default;

    /// Does catalog have any tables?
    [[nodiscard]] virtual bool empty() const = 0;

    /// Fetch the list of tables (names contain full namespaces). Each entry carries an
    /// `is_readable` flag so listings can drop unreadable tables without a metadata fetch.
    [[nodiscard]] virtual CatalogTables getTables() const = 0;

    /// Enumerate every namespace as a full dot-separated path (hierarchical catalogs
    /// return every nested level; flat catalogs their single-level names).
    [[nodiscard]] virtual Namespaces getNamespaces() const = 0;

    /// Fetch the list of tables restricted by the `name` predicate (see `TableNameFilter`);
    /// each entry carries an `is_readable` flag like getTables(). Default impl prunes
    /// namespaces via `getNamespaces()`.
    [[nodiscard]] virtual CatalogTables getTables(const TableNameFilter & filter) const;

    /// Split a composite table name, as produced by listing (`namespace.table`), back into
    /// (namespace, table). The split convention is defined by the catalog: the default splits at
    /// the last dot, which suits catalogs with nested namespaces (e.g. Iceberg REST). Catalogs
    /// whose table names may contain dots override it (e.g. Glue, where Confluent Tableflow
    /// names tables after Kafka topics, so a table named `a.b` in database `db` is listed as
    /// `db.a.b`) and may resolve an ambiguous name against the catalog, so the override may
    /// throw on a name that matches several existing tables.
    /// Returns nothing if `name` has no namespace part.
    [[nodiscard]] virtual std::optional<std::pair<std::string, std::string>> tryParseTableName(const std::string & name) const;

    /// Same as tryParseTableName, but throws if `name` has no namespace part.
    [[nodiscard]] std::pair<std::string, std::string> parseTableName(const std::string & name) const;

    /// Candidate namespaces that can hold a table listed under the composite `name`: a cheap,
    /// network-free superset used to prune listing for a `name` equality/IN predicate, where an
    /// ambiguous name must yield the rows of every interpretation rather than resolve to one.
    /// The default is the namespace of the default split; catalogs with ambiguous composite
    /// names return every candidate. Empty if `name` has no namespace part.
    [[nodiscard]] virtual Namespaces namespaceCandidatesForTableName(const std::string & name) const;

    /// listTablesInNamespaceDirect for a namespace that is one of several candidates from
    /// namespaceCandidatesForTableName. Such a candidate set is a speculative superset, so a
    /// candidate the current role is not allowed to see contributes no rows instead of failing
    /// the listing; the real namespace of the filtered name stays covered. The sole
    /// interpretation of a name is never listed through this, so its errors surface.
    [[nodiscard]] virtual CatalogTables listTablesInNamespaceCandidate(const std::string & namespace_name) const;

    /// Check that a table exists in a given namespace.
    [[nodiscard]] virtual bool existsTable(
        const std::string & namespace_naem,
        const std::string & table_name) const = 0;

    /// Get table metadata in the given namespace.
    /// Throw exception if table does not exist.
    virtual void getTableMetadata(
        const std::string & namespace_name,
        const std::string & table_name,
        TableMetadata & result) const = 0;

    /// Get table metadata in the given namespace.
    /// Return `false` if table does not exist, `true` otherwise.
    virtual bool tryGetTableMetadata(
        const std::string & namespace_name,
        const std::string & table_name,
        TableMetadata & result) const = 0;

    /// Get storage type, where Iceberg tables' data is stored.
    /// E.g. one of S3, Azure, Local, HDFS.
    [[nodiscard]] virtual std::optional<StorageType> getStorageType() const = 0;

    /// The S3 endpoint that the catalog sets for all its tables, empty if it sets none.
    [[nodiscard]] virtual std::string getStorageEndpoint() const { return ""; }

    [[nodiscard]] virtual std::optional<std::string> getDefaultTableLocation(
        const std::string & namespace_name,
        const std::string & table_name) const;

    /// Creates new table in catalog. Callers must ensure the namespace exists before
    /// writing any table files to storage: a catalog that shares its storage view with
    /// the data refuses to create a namespace over a plain directory those files create.
    virtual void createTable(const String & namespace_name, const String & table_name, const String & new_metadata_path, Poco::JSON::Object::Ptr metadata_content) const;

    /// Creates a table at the default location of the catalog. The catalog writes the first metadata file.
    /// Requires `writesInitialMetadata`.
    virtual void createTableAtDefaultLocation(const String & namespace_name, const String & table_name, Poco::JSON::Object::Ptr metadata_content) const;

    /// Creates the namespace unless it already exists.
    virtual void createNamespaceIfNotExists(const String & namespace_name) const;

    [[nodiscard]] virtual bool managesTableLocation() const { return false; }

    [[nodiscard]] virtual bool assignsLocationToNewNamespaces() const { return false; }

    /// True when the catalog writes the first metadata file itself on create. The client must not prewrite it.
    [[nodiscard]] virtual bool writesInitialMetadata() const { return false; }

    /// Whether `updateMetadata` is implemented. Check before staging files for a catalog commit.
    [[nodiscard]] virtual bool supportsMetadataUpdates() const { return false; }

    /// Updates metadata in catalog.
    /// Returns `true` on success and `false` only on a confirmed conflict that permits cleanup and retry.
    /// Throws `ICEBERG_COMMIT_REJECTED` on a definite rejection that permits cleanup, or `ICEBERG_COMMIT_STATE_UNKNOWN`
    /// when the outcome cannot be established. Other exceptions must also conservatively preserve the written files.
    /// Internal retries must not turn an applied commit with a lost response into a reported conflict.
    /// `base_catalog_metadata_location` is the metadata pointer the commit was built on, exactly as the catalog returned it.
    /// Catalogs that only store a pointer (e.g. Glue) reject the commit unless the pointer still names it.
    [[nodiscard]] virtual bool updateMetadata(
        const String & namespace_name,
        const String & table_name,
        const String & new_metadata_path,
        const String & base_catalog_metadata_location,
        Poco::JSON::Object::Ptr new_snapshot,
        Poco::JSON::Object::Ptr new_metadata) const;

    /// Commit a schema evolution (ADD/DROP/MODIFY/RENAME COLUMN) to the catalog.
    /// `new_metadata_path` is the path of the freshly written `vN.metadata.json`; it is used by
    /// non-transactional catalogs (e.g. Glue) that only store a pointer to the metadata file.
    /// `new_schema` is the full new schema object and `previous_schema_id` is the schema id that the
    /// catalog is expected to currently have - used to build the optimistic-concurrency requirement
    /// (`assert-current-schema-id`) on transactional catalogs (e.g. Iceberg REST).
    /// Returns `false` on a recoverable conflict so the caller can retry, throws otherwise.
    [[nodiscard]] virtual bool updateSchema(
        const String & namespace_name,
        const String & table_name,
        const String & new_metadata_path,
        const String & base_catalog_metadata_location,
        Poco::JSON::Object::Ptr new_schema,
        Int32 previous_schema_id) const;

    /// Commit the removal of the snapshots `snapshot_ids` and the snapshot references `ref_names` to a
    /// transactional catalog, which writes the new metadata itself. The files of the removed snapshots are
    /// not deleted, it is up to the caller. `base_metadata` is the table metadata the removal was decided on:
    /// the commit is rejected if the table or any of its references has changed since.
    /// Returns the committed table metadata, or `nullptr` on a recoverable conflict so the caller can retry,
    /// throws otherwise.
    [[nodiscard]] virtual Poco::JSON::Object::Ptr removeSnapshots(
        const String & namespace_name,
        const String & table_name,
        Poco::JSON::Object::Ptr base_metadata,
        const std::vector<Int64> & snapshot_ids,
        const std::vector<String> & ref_names) const;

    /// Drop table from catalog.
    virtual void dropTable(const String & namespace_name, const String & table_name, bool delete_data) const;

    /// Does the catalog support transactions or anything like that?
    /// For example, the Iceberg REST catalog supports atomic operations "compare if snapshot X is equal to" and "add new snapshot Y".
    /// So the REST catalog is transactional.
    /// The Glue catalog does not support such operation.
    [[nodiscard]] virtual bool isTransactional() const { return false; }

    virtual CredentialsRefreshCallback getCredentialsConfigurationCallback(
        const DB::StorageID & /*storage_id*/, const TableMetadata & /*table_metadata*/)
    {
        return std::nullopt;
    }

    virtual CredentialsRefreshCallback getWriteCredentialsConfigurationCallback(const DB::StorageID & /*storage_id*/)
    {
        return std::nullopt;
    }

    /// Result of `prepareSettingsChanges`: the new catalog state built off to the side,
    /// ready to be published by `commitSettingsChanges`.
    struct PreparedSettingsChanges
    {
        virtual ~PreparedSettingsChanges() = default;
    };
    using PreparedSettingsChangesPtr = std::unique_ptr<PreparedSettingsChanges>;

    /// Validate `ALTER DATABASE ... MODIFY SETTING` changes and build the new catalog
    /// state without publishing anything (may throw, may do network I/O). The state
    /// becomes visible only after `commitSettingsChanges`, so the caller can persist
    /// the changes in between and abandon the prepared state on failure.
    virtual PreparedSettingsChangesPtr prepareSettingsChanges(const DB::SettingsChanges & changes);

    /// Publish the state built by `prepareSettingsChanges`. Must not fail.
    virtual void commitSettingsChanges(PreparedSettingsChangesPtr prepared);

    void applySettingsChanges(const DB::SettingsChanges & changes)
    {
        commitSettingsChanges(prepareSettingsChanges(changes));
    }

protected:
    /// List tables directly in `namespace_name` (non-recursive), as fully-qualified
    /// `namespace.table` entries carrying an `is_readable` flag like getTables().
    [[nodiscard]] virtual CatalogTables listTablesInNamespaceDirect(const std::string & namespace_name) const = 0;

    /// Name of the warehouse,
    /// which is sometimes also called "catalog name".
    const std::string warehouse;
};


}
