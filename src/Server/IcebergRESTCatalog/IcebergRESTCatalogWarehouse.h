#pragma once

#include <base/types.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogCredentialVendor.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogKeeperConfig.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogWarehouseDefinition.h>
#include <Server/IcebergRESTCatalog/KeeperIcebergRESTCatalogStore.h>

#include <memory>

namespace DB
{

/// One warehouse of the Iceberg REST catalog (RFC: issue #114697).
class IcebergRESTCatalogWarehouse
{
public:
    using S3Location = IcebergRESTCatalogS3Location;

    IcebergRESTCatalogWarehouse(
        String name_,
        String base_location_,
        KeeperIcebergRESTCatalogStorePtr store_,
        ObjectStoragePtr object_storage_,
        /// Null if the credential of the warehouse does not support vending.
        IcebergRESTCatalog::CredentialVendorPtr credential_vendor_);

    /// Also the REST `prefix`.
    const String name;
    /// Default storage prefix for tables.
    const String base_location;
    const ObjectStoragePtr object_storage;

    /// `<namespace location or base location>/__clickhouse_tables/<uuid>`.
    /// Names are not in the path, so a namespace or table name cannot point inside the directory of another table.
    [[nodiscard]] String assignTableLocation(const std::map<String, String> & namespace_properties, const String & uuid) const;
    /// A path with `RESERVED_TABLES_DIRECTORY` belongs to catalog, so a client cannot pick it.
    void validateNamespaceLocation(const String & location) const;
    /// Same rule. A client can also send back the directory that catalog assigned to the table with `uuid`.
    void validateTableLocation(const String & location, const String & uuid) const;
    /// Location must be inside `base_location`.
    void validateLocation(const String & location) const;
    [[nodiscard]] String objectKey(const String & location) const;

    /// Catalog state. See `KeeperIcebergRESTCatalogStore` for the contracts.
    using CreateNamespaceResult = KeeperIcebergRESTCatalogStore::CreateNamespaceResult;
    [[nodiscard]] CreateNamespaceResult createNamespace(const IcebergNamespaceName & ns, const std::map<String, String> & properties) const;
    [[nodiscard]] bool namespaceExists(const IcebergNamespaceName & ns) const;
    using DropNamespaceResult = KeeperIcebergRESTCatalogStore::DropNamespaceResult;
    [[nodiscard]] DropNamespaceResult dropNamespace(const IcebergNamespaceName & ns) const;
    [[nodiscard]] std::optional<IcebergNamespaceState> getNamespace(const IcebergNamespaceName & ns) const;
    [[nodiscard]] std::optional<UpdateNamespacePropertiesResult> updateNamespaceProperties(
        const IcebergNamespaceName & ns, const std::map<String, String> & updates, const std::set<String> & removals) const;
    [[nodiscard]] std::vector<IcebergNamespaceName> listNamespaces(const IcebergNamespaceName & parent) const;

    using CreateTableResult = KeeperIcebergRESTCatalogStore::CreateTableResult;
    using CreateTableOutcome = KeeperIcebergRESTCatalogStore::CreateTableOutcome;
    [[nodiscard]] CreateTableOutcome createTable(
        const IcebergNamespaceName & ns,
        const String & namespace_uuid,
        const String & table,
        const IcebergTablePointer & pointer,
        const String & table_root) const;
    [[nodiscard]] std::optional<CreateTableOutcome>
    checkForLocationConflict(const IcebergNamespaceName & ns, const String & table, const String & table_root) const;
    [[nodiscard]] std::optional<IcebergTablePointer> getTable(const IcebergNamespaceName & ns, const String & table) const;
    [[nodiscard]] bool tableExists(const IcebergNamespaceName & ns, const String & table) const;
    [[nodiscard]] std::optional<Strings> listTables(const IcebergNamespaceName & ns) const;
    [[nodiscard]] bool dropTable(const IcebergNamespaceName & ns, const String & table) const;
    using RemoveTableResult = KeeperIcebergRESTCatalogStore::RemoveTableResult;
    [[nodiscard]] RemoveTableResult
    unregisterTable(const IcebergNamespaceName & ns, const String & table, const IcebergTablePointer & expected) const;
    using RenameTableResult = KeeperIcebergRESTCatalogStore::RenameTableResult;
    [[nodiscard]] RenameTableResult renameTable(
        const IcebergNamespaceName & source_ns, const String & source, const IcebergNamespaceName & dest_ns, const String & dest) const;
    using UpdateTableResult = KeeperIcebergRESTCatalogStore::UpdateTableResult;
    using TableUpdate = KeeperIcebergRESTCatalogStore::TableUpdate;
    using UpdateTablesResult = KeeperIcebergRESTCatalogStore::UpdateTablesResult;
    [[nodiscard]] UpdateTablesResult updateTables(const std::vector<TableUpdate> & updates) const;

    [[nodiscard]] bool canVendCredentials() const { return credential_vendor != nullptr; }
    /// Temporary S3 credentials for the table at `location`.
    [[nodiscard]] IcebergRESTCatalog::VendedCredentials vendCredentials(const String & location, IcebergRESTCatalog::VendedAccessLevel access) const;

    /// Checks that there are credentials (for a role, that it was assumed), then lists one key under `base_location`.
    /// This proves that the credentials can read the location.
    void checkStorageAccess() const;

private:
    void validateLocation(const S3Location & location) const;

    const KeeperIcebergRESTCatalogStorePtr store;
    const IcebergRESTCatalog::CredentialVendorPtr credential_vendor;
};

using IcebergRESTCatalogWarehousePtr = std::shared_ptr<const IcebergRESTCatalogWarehouse>;

String stripTrailingSlashes(String location);

/// Path component of table directories that catalog assigns.
inline constexpr std::string_view RESERVED_TABLES_DIRECTORY = "__clickhouse_tables";

/// Builds the Keeper store and the S3 client of the warehouse.
IcebergRESTCatalogWarehousePtr createIcebergRESTCatalogWarehouse(
    ContextPtr context, const String & name, const IcebergRESTCatalogWarehouseDefinition & definition, const IcebergRESTCatalogKeeperConfig & keeper_config);

}
