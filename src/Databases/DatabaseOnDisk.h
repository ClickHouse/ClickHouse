#pragma once

#include <atomic>

#include <base/pathToString.h>
#include <Databases/DatabasesCommon.h>
#include <Disks/IDisk.h>
#include <Parsers/ASTCreateQuery.h>
#include <Storages/IStorage.h>
#include <Common/escapeForFileName.h>
#include <Common/quoteString.h>


namespace DB
{

class Context;
struct AlterCommand;

std::pair<String, StoragePtr> createTableFromAST(
    ASTCreateQuery ast_create_query,
    const String & database_name,
    const String & table_data_path_relative,
    ContextMutablePtr context,
    LoadingStrictnessLevel mode,
    bool set_attach_flag = true);

/** Get the string with the table definition based on the CREATE query.
  * It is an ATTACH query that you can execute to create a table from the correspondent database.
  * See the implementation.
  */
String getObjectDefinitionFromCreateQuery(const ASTPtr & query);


/* Class to provide basic operations with tables when metadata is stored on disk in .sql files.
 */
class DatabaseOnDisk : public DatabaseWithOwnTablesBase
{
public:
    DatabaseOnDisk(const String & name, const String & metadata_path_, const String & data_path_, const String & logger, ContextPtr context);

    void shutdown() override;

    void createTable(
        ContextPtr context,
        const String & table_name,
        const StoragePtr & table,
        const ASTPtr & query) override;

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

    void drop(ContextPtr context) override;

    String getObjectMetadataPath(const String & object_name) const override;

    time_t getObjectMetadataModificationTime(const String & object_name) const override;

    String getDataPath() const override { return data_path; }
    String getTableDataPath(const String & table_name) const override { return pathToGenericString(pathFromString(data_path) / escapeForFileName(table_name) / ""); }
    String getTableDataPath(const ASTCreateQuery & query) const override { return getTableDataPath(query.getTable()); }
    String getMetadataPath() const override { return metadata_path; }

    static ASTPtr parseQueryFromMetadata(
        LoggerPtr logger,
        ContextPtr context,
        DiskPtr disk,
        const String & metadata_file_path,
        bool throw_on_error = true,
        bool remove_empty = false);

    static ASTPtr parseQueryFromMetadata(
        LoggerPtr logger, ContextPtr context, const String & metadata_file_path, const String & query, bool throw_on_error = true);

    /// will throw when the table we want to attach already exists (in active / detached / detached permanently form)
    void checkMetadataFilenameAvailability(const String & to_table_name) const override;
    void checkMetadataFilenameAvailabilityUnlocked(const String & to_table_name) const TSA_REQUIRES(mutex);

    void checkTableNameLength(const String & table_name) const override;
    static void checkTableNameLengthUnlocked(const String & database_name_, const String & table_name, ContextPtr context_);

    void modifySettingsMetadata(const SettingsChanges & settings_changes, ContextPtr query_context);

    /// Throws `TOO_MANY_TABLES` if adding `tables_to_add` more table-like objects would exceed the
    /// `max_tables` limit. More than one slot is needed for the engines that create hidden inner
    /// tables (`MaterializedView`, `TimeSeries`): all of them must be accounted for at once,
    /// otherwise the inner tables are created and the outer object is then rejected. The check is
    /// done before an operation starts, so it is best-effort under concurrency.
    void checkTablesLimit(size_t tables_to_add = 1) const;
    void checkTablesLimitUnlocked(size_t tables_to_add = 1) const TSA_REQUIRES(mutex);

    /// Throws `TOO_MANY_ROWS` if adding the rows of `table` (`ATTACH`, `UNDROP`, `RENAME`) would exceed `max_rows`.
    void checkRowsLimit(const StoragePtr & table, const String & table_name) const;
    void checkRowsLimit(UInt64 attaching_rows, const String & table_name) const;

    /// Supports `ALTER DATABASE ... MODIFY SETTING max_tables = ...` for Atomic and Ordinary
    /// databases. Other engines derived from this class reject the query.
    void applySettingsChanges(const SettingsChanges & settings_changes, ContextPtr query_context) override;

protected:
    void createTableImpl(
        ContextPtr context,
        const String & table_name,
        const StoragePtr & table,
        const ASTPtr & query,
        bool check_rows_limit);

    static constexpr const char * create_suffix = ".tmp";
    static constexpr const char * drop_suffix = ".tmp_drop";
    static constexpr const char * detached_suffix = ".detached";

    using IteratingFunction = std::function<void(const String &)>;

    void iterateMetadataFiles(const IteratingFunction & process_metadata_file) const;

    ASTPtr getCreateDatabaseQueryImpl() const override TSA_REQUIRES(mutex);
    ASTPtr getCreateTableQueryImpl(
        const String & table_name,
        ContextPtr context,
        bool throw_on_error) const override;

    virtual ASTPtr getCreateQueryFromMetadata(const String & table_name, bool throw_on_error) const;
    ASTPtr getCreateQueryFromStorage(const String & table_name, const StoragePtr & storage, bool throw_on_error) const;

    /// `table_metadata_tmp_path` is empty when nothing has been written yet: then `statement` is written to `table_metadata_path` at the commit.
    virtual void commitCreateTable(const ASTCreateQuery & query, const StoragePtr & table,
                                   const String & table_metadata_tmp_path, const String & table_metadata_path,
                                   const String & statement, ContextPtr query_context);

    /// Creates the `.detached` flag of a detached table, so it is not loaded at startup, and marks its snapshot as permanent.
    void markTableDetachedPermanently(ContextPtr query_context, const String & table_name);

    virtual void removeDetachedPermanentlyFlag(ContextPtr context, const String & table_name, const String & table_metadata_path, bool attach);

    /// Whether the database keeps a stand-in for a table instead of loading it at startup (the `lazy_load_tables` setting).
    [[nodiscard]] virtual bool loadsTablesLazily() const { return false; }
    virtual void setDetachedTableNotInUseForce(const UUID & /*uuid*/) {}

    void createDirectories();
    void createDirectoriesUnlocked() TSA_REQUIRES(mutex);

    const String metadata_path;
    const String data_path;

    /// Limit on the number of tables in the database (`max_tables` setting). 0 means unlimited.
    std::atomic<UInt64> max_tables = 0;
};

}
