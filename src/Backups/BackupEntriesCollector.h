#pragma once

#include <queue>
#include <Backups/BackupSettings.h>
#include <Core/QualifiedTableName.h>
#include <Databases/DDLRenamingVisitor.h>
#include <Interpreters/StorageID.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/TableLockHolder.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>


namespace DB
{

class IBackupEntry;
using BackupEntryPtr = std::shared_ptr<const IBackupEntry>;
using BackupEntries = std::vector<std::pair<String, BackupEntryPtr>>;
class IBackupCoordination;
class IDatabase;
using DatabasePtr = std::shared_ptr<IDatabase>;
struct IAccessEntity;
using AccessEntityPtr = std::shared_ptr<const IAccessEntity>;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;


/// Collects backup entries for all databases and tables which should be put to a backup.
class BackupEntriesCollector : private boost::noncopyable
{
public:
    BackupEntriesCollector(
        const ASTBackupQuery::Elements & backup_query_elements_,
        const BackupSettings & backup_settings_,
        const String & backup_id_,
        std::shared_ptr<IBackupCoordination> backup_coordination_,
        const ReadSettings & read_settings_,
        const ContextPtr & context_,
        ThreadPool & threadpool_);
    ~BackupEntriesCollector();

    /// Collects backup entries and returns the result.
    /// This function first generates a list of databases and then call IDatabase::getTablesForBackup() for each database from this list.
    /// Then it calls IStorage::backupData() to build a list of backup entries.
    BackupEntries run();

    [[nodiscard]] const BackupSettings & getBackupSettings() const { return backup_settings; }
    [[nodiscard]] const String & getBackupId() const { return backup_id; }
    [[nodiscard]] std::shared_ptr<IBackupCoordination> getBackupCoordination() const { return backup_coordination; }
    [[nodiscard]] const ReadSettings & getReadSettings() const { return read_settings; }
    [[nodiscard]] ContextPtr getContext() const { return context; }
    [[nodiscard]] const ZooKeeperRetriesInfo & getZooKeeperRetriesInfo() const { return zookeeper_retries_info; }

    /// Returns all access entities which can be put into a backup.
    std::unordered_map<UUID, AccessEntityPtr> getAllAccessEntities();

    /// Whether the table's data was asked for by a TABLE element of the BACKUP query, as opposed to
    /// being selected by a DATABASE or ALL element. An explicit element excluding the table's data
    /// (`EXCEPT DATA FROM TABLE`) asks only for the table's definition and does not count. Can be
    /// called by implementations of IStorage::backupData() whose behaviour depends on the data
    /// being backed up explicitly.
    [[nodiscard]] bool isTableDataExplicitlySelectedForBackup(const QualifiedTableName & table_name) const;

    /// Recheck the definition used for the archive before a storage rewrites data using its schema.
    [[nodiscard]] TableLockHolder getLockForUnchangedTable(IStorage & storage) const;

    /// Adds a backup entry which will be later returned by run().
    /// These function can be called by implementations of IStorage::backupData() in inherited storage classes.
    void addBackupEntry(const String & file_name, BackupEntryPtr backup_entry);
    void addBackupEntry(const std::pair<String, BackupEntryPtr> & backup_entry);
    void addBackupEntries(const BackupEntries & backup_entries_);
    void addBackupEntries(BackupEntries && backup_entries_);

    /// Adds a function which must be called after all IStorage::backupData() have finished their work on all hosts.
    /// This function is designed to help making a consistent in some complex cases like
    /// 1) we need to join (in a backup) the data of replicated tables gathered on different hosts.
    void addPostTask(std::function<void()> task);

    /// Counts the backup entries that a table keeps until its post task adds them, so that the memory limit is checked
    /// while the tables are collected, as for the entries added right away.
    void countBackupEntriesHeldByPostTask(size_t num_entries);

private:
    /// Returns true if the table's data is excluded via EXCEPT DATA FROM TABLE. Used internally
    /// while gathering metadata, to decide whether a table's data entries should be collected.
    [[nodiscard]] bool isTableDataExcluded(const QualifiedTableName & table_name) const;

    void calculateRootPathInBackup();

    void gatherMetadataAndCheckConsistency();

    void tryGatherMetadataAndCompareWithPrevious(int attempt_no, std::optional<Exception> & inconsistency_error, bool & need_another_attempt);
    void syncMetadataGatheringWithOtherHosts(int attempt_no, std::optional<Exception> & inconsistency_error, bool & need_another_attempt);

    void gatherDatabasesMetadata();

    void gatherDatabaseMetadata(
        const String & database_name,
        bool throw_if_database_not_found,
        bool backup_create_database_query,
        const std::optional<String> & table_name,
        bool throw_if_table_not_found,
        const std::optional<ASTs> & partitions,
        bool exclude_table_data,
        bool all_tables,
        const SetWithMemoryTracking<DatabaseAndTableName> & except_table_names,
        const SetWithMemoryTracking<DatabaseAndTableName> & except_data_table_names);

    void gatherTablesMetadata();
    [[nodiscard]] std::vector<std::pair<ASTPtr, StoragePtr>> findTablesInDatabase(const String & database_name) const;
    void lockTablesForReading();
    bool compareWithPrevious(String & mismatch_description);

    void makeBackupEntriesForDatabasesDefs();
    void makeBackupEntriesForTablesDefs();
    void makeBackupEntriesForTablesData();
    void makeBackupEntriesForTableData(const QualifiedTableName & table_name);
    [[nodiscard]] bool shouldBackupTableData(
        const QualifiedTableName & table_name,
        const StoragePtr & storage,
        const ASTPtr & create_table_query,
        const std::unordered_set<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> & rmv_replace_target_ids) const;

    void addBackupEntryUnlocked(const String & file_name, BackupEntryPtr backup_entry);

    void runPostTasks();

    Strings setStage(const String & new_stage, const String & message = "");

    /// Throws an exception if the BACKUP query was cancelled.
    void checkIsQueryCancelled() const;

    const ASTBackupQuery::Elements backup_query_elements;
    const BackupSettings backup_settings;
    const String backup_id;
    std::shared_ptr<IBackupCoordination> backup_coordination;
    const ReadSettings read_settings;
    ContextPtr context;
    QueryStatusPtr process_list_element;

    /// The time a BACKUP command will try to collect the metadata of tables & databases.
    const std::chrono::milliseconds collect_metadata_timeout;

    /// The number of attempts to collect the metadata before sleeping.
    const unsigned int attempts_to_collect_metadata_before_sleep;

    /// The minimum time clickhouse will wait after unsuccessful attempt before trying to collect the metadata again.
    const std::chrono::milliseconds min_sleep_before_next_attempt_to_collect_metadata;

    /// The maximum time clickhouse will wait after unsuccessful attempt before trying to collect the metadata again.
    const std::chrono::milliseconds max_sleep_before_next_attempt_to_collect_metadata;

    /// Whether we should collect the metadata after a successful attempt one more time and check that nothing has changed.
    const bool compare_collected_metadata;

    LoggerPtr log;
    /// Unfortunately we can use ZooKeeper for collecting information for backup
    /// and we need to retry...
    ZooKeeperRetriesInfo zookeeper_retries_info;

    Strings all_hosts;
    DDLRenamingMap renaming_map;
    String root_path_in_backup;

    struct DatabaseInfo
    {
        DatabasePtr database;
        ASTPtr create_database_query;
        String metadata_path_in_backup;

        struct TableParams
        {
            bool throw_if_table_not_found = false;

            /// One entry per single-table element (TABLE/DICTIONARY/VIEW/TEMPORARY TABLE) naming this table,
            /// holding that element's own partition scope and whether it excluded the table's data.
            ///
            /// The elements are kept apart rather than merged for the same reason `AllTablesElement` keeps
            /// wide elements apart: both questions asked of them are per element. Merging the partition
            /// scopes let a later element erase what an earlier one asked for, and reducing the exclusions to
            /// one boolean per table left no way to say which partitions an element wanted the data of.
            struct SingleTableElement
            {
                /// Partitions this element asked for; no value means the whole table.
                std::optional<ASTs> partitions;
                /// This element carried EXCEPT DATA FROM TABLE, so it asks for none of the table's data.
                bool except_data = false;
            };
            std::vector<SingleTableElement> elements;

            /// Whether any element named partitions at all. Asked only to validate the query against table
            /// engines that cannot back up partitions, which is a user error worth reporting even when the
            /// data is excluded anyway.
            [[nodiscard]] bool anyElementNamedPartitions() const;

            /// The partitions whose data reaches the backup: the union over the elements that ask for data,
            /// or no value (meaning the whole table) as soon as one of those elements named no partitions.
            /// An element asking for the table without EXCEPT DATA FROM TABLE is asking for its data, and
            /// that request wins - we would rather back up data the user meant to exclude than silently drop
            /// data they asked for.
            [[nodiscard]] std::optional<ASTs> partitionsWithData() const;

            /// No element naming this table asks for any of its data.
            [[nodiscard]] bool isDataExcluded() const;
        };

        /// Tables named explicitly by single-table elements of the BACKUP query.
        std::unordered_map<String, TableParams> tables;

        /// One entry per DATABASE or ALL element of the query covering this database, holding that element's
        /// own EXCEPT TABLES and EXCEPT DATA FROM TABLE/TABLES names. Exclusions written on a single-table
        /// element are not here: those are element-scoped and live in `tables[...].except_data`.
        ///
        /// The elements are kept apart rather than merged into one set of names because both questions asked
        /// of them are per element: a table is selected when *any* element selects it, and its data is dropped
        /// only when *every* element selecting it also excludes the data. Merging erases the elements that
        /// asked for the table or its data, and theirs is the request that must win.
        struct AllTablesElement
        {
            /// Names this element does not select at all, so it has no say about them or their data.
            std::unordered_set<String> except_table_names;
            /// Names this element selects but whose data it excludes.
            std::unordered_set<String> except_data_table_names;
        };
        std::vector<AllTablesElement> all_tables_elements;

        /// Whether at least one element of the query selects this table. Both the selection of tables in
        /// `findTablesInDatabase` and `isTableDataExcluded` ask this, and they must agree: a table dropped
        /// here is never enumerated, so no later decision about its data can bring it back.
        [[nodiscard]] bool isTableSelectedByAnyElement(const String & table_name) const;

        /// The partitions of this table whose data reaches the backup, over *every* kind of element naming
        /// it - the single-table elements in `tables` and the wide elements in `all_tables_elements` alike.
        ///
        /// Asked instead of `TableParams::partitionsWithData` because that one sees only the single-table
        /// elements, while `isTableDataExcluded` already consults both. The two must agree about the same
        /// table: whoever makes the data eligible for backup also decides how much of it is written, and
        /// letting them disagree is what backed up a single partition of a table a DATABASE element had
        /// asked for in full.
        [[nodiscard]] std::optional<ASTs> partitionsWithData(const String & table_name) const;
    };

    struct TableInfo
    {
        DatabasePtr database;
        StoragePtr storage;
        TableLockHolder table_lock;
        ASTPtr create_table_query;
        String metadata_path_in_backup;
        String data_path_in_backup;
        std::optional<String> replicated_table_zk_path;
        std::optional<ASTs> partitions;
        bool should_backup_data = true;
    };

    struct DataOwner
    {
        QualifiedTableName name;
        std::optional<ViewTarget::Kind> inner_kind;
    };

    /// Only for storage names which differ from the collected table name.
    std::unordered_map<StoragePtr, DataOwner> data_owners;
    String current_stage;

    std::chrono::steady_clock::time_point collect_metadata_end_time;

    std::unordered_map<String, DatabaseInfo> database_infos;
    std::unordered_map<QualifiedTableName, TableInfo> table_infos;
    std::vector<std::pair<String, String>> previous_databases_metadata;
    std::vector<std::pair<QualifiedTableName, String>> previous_tables_metadata;

    std::optional<std::unordered_map<UUID, AccessEntityPtr>> all_access_entities;

    BackupEntries backup_entries;
    std::queue<std::function<void()>> post_tasks;
    size_t num_backup_entries_held_by_post_tasks = 0;

    ThreadPool & threadpool;
    std::mutex mutex;
};

}
