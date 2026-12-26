#pragma once

#include <base/types.h>

#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>

#include <Databases/IDatabase.h>
#include <Databases/DatabaseOrdinary.h>

#include <Common/SecretString.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class Context;
class IBackup;
class ASTStorage;
class ASTCreateQuery;

/// DatabaseBackup provides access to backup tables for specified database.
class DatabaseBackup final : public DatabaseOrdinary
{
public:
    struct Configuration
    {
        std::string database_name;
        SecretString backup_info;
        bool has_selectors = false;
        UInt64 shard_num_in_backup = 0;
        UInt64 replica_num_in_backup = 0;
        /// The SHA-256 of the metadata of the backup and of its base backups, the backup first, as they were authorized
        /// when the definition was introduced (setting `backup_metadata_sha256`). Empty for a definition stored before
        /// the pin existed.
        VectorWithMemoryTracking<String> pinned_backup_chain;
    };

    DatabaseBackup(const String & name, const String & metadata_path, const Configuration & config, ContextPtr context);

    /// Opens the backup and its base backups as the user of `query_context`, which checks the rights on their locators,
    /// and refuses a definition that pins another chain. A preflight before an `ON CLUSTER` query is distributed or a
    /// definition found in a backup is created. Returns the authorized chain.
    [[nodiscard]] static VectorWithMemoryTracking<String> parseAndAuthorizeLocator(const ASTStorage & storage, ContextPtr query_context);
    /// Opens the backup and its base backups with the context of the query, which checks the rights on their locators,
    /// and refuses them if `config` pins other ones. Returns the SHA-256 of their metadata, the backup first.
    [[nodiscard]] static VectorWithMemoryTracking<String> authorizeBackup(const Configuration & config, ContextPtr query_context);
    /// Writes `chain` into the definition, so that every later open of the database reads only that chain.
    static void pinBackupChain(ASTStorage & storage, const VectorWithMemoryTracking<String> & chain);
    /// Removes the pin from the definition of a `Backup` database; returns whether there was one.
    [[nodiscard]] static bool tryRemovePinnedBackupChain(ASTCreateQuery & create);
    [[nodiscard]] static bool hasBuiltinSetting(std::string_view name);
    /// A storage policy with a `DiskBackup` reads the backup of a `Backup` database, so only the tables of the database
    /// that registered it may use it. Throws for any other table.
    static void checkStoragePolicyOwner(const IStoragePolicy & storage_policy, const StorageID & table_id);

    String getEngineName() const override { return "Backup"; }

    bool shouldBeEmptyOnDetach() const override { return false; }

    void createTable(
        ContextPtr context,
        const String & table_name,
        const StoragePtr & table,
        const ASTPtr & query) override;

    StoragePtr detachTable(ContextPtr context, const String & name) override;

    void detachTablePermanently(ContextPtr context, const String & table_name) override;

    void dropTable(
        ContextPtr context,
        const String & table_name,
        bool sync) override;

    void renameTable(
        ContextPtr context,
        const String & table_name,
        IDatabase & to_database,
        const String & to_table_name,
        bool exchange,
        bool dictionary) override;

    void alterTable(ContextPtr context, const StorageID & table_id, const StorageInMemoryMetadata & metadata, bool validate_new_create_query) override;

    bool isReadOnly() const override { return true; }

    void beforeLoadingMetadata(ContextMutablePtr local_context, LoadingStrictnessLevel mode) override;

    void loadTablesMetadata(ContextPtr local_context, ParsedTablesMetadata & metadata, bool is_startup) override;

    ASTPtr getCreateQueryFromMetadata(const String & table_name, bool throw_on_error) const override;

    std::vector<std::pair<ASTPtr, StoragePtr>> getTablesForBackup(const FilterByNameFunction &, const ContextPtr &) const override;

protected:
    ASTPtr getCreateDatabaseQueryImpl() const override TSA_REQUIRES(mutex);

private:
    void readTablesMetadata(ContextPtr local_context, ParsedTablesMetadata & database_metadata) const;

    const Configuration config;

    std::shared_ptr<IBackup> backup;
    Strings roots;

    /// The storage policies this database registered, one per selected root. Tables of other databases check them
    /// (see `checkStoragePolicyOwner`), possibly while this database is being loaded.
    mutable std::mutex registered_storage_policies_mutex;
    UnorderedSetWithMemoryTracking<String> registered_storage_policies TSA_GUARDED_BY(registered_storage_policies_mutex);

    bool hasRegisteredStoragePolicy(const String & storage_policy_name) const;

    mutable std::mutex table_name_to_create_query_mutex;
    std::unordered_map<String, ASTPtr> table_name_to_create_query TSA_GUARDED_BY(table_name_to_create_query_mutex);
};

}
