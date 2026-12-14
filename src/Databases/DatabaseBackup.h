#pragma once

#include <base/types.h>

#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>

#include <Databases/IDatabase.h>
#include <Databases/DatabaseOrdinary.h>

#include <Common/SecretString.h>

namespace DB
{

class Context;
class IBackup;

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
    };

    DatabaseBackup(const String & name, const String & metadata_path, const Configuration & config, ContextPtr context);

    /// Authorizes reading this engine's backup destination against `context`'s SOURCES grants, and
    /// does nothing for a destination that cannot decode (creation rejects it anyway). Performs no
    /// I/O, so it also serves as a preflight before an `ON CLUSTER` query is distributed or a
    /// definition found in a backup is created.
    static void parseAndAuthorizeLocator(const ASTs & engine_args, ContextPtr query_context);
    /// Opens the backup and its base backups with the context of the query, which checks the rights on their locators.
    static void authorizeBackup(const SecretString & backup_info, ContextPtr query_context);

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
    const Configuration config;

    std::shared_ptr<IBackup> backup;
    Strings roots;

    mutable std::mutex table_name_to_create_query_mutex;
    std::unordered_map<String, ASTPtr> table_name_to_create_query TSA_GUARDED_BY(table_name_to_create_query_mutex);
};

}
