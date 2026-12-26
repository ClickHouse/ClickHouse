#pragma once

#include <Storages/PostgreSQL/MaterializedPostgreSQLConsumer.h>
#include <Databases/PostgreSQL/fetchPostgreSQLTableStructure.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/PostgreSQL/Utils.h>
#include <Parsers/ASTCreateQuery.h>

#include <map>
#include <set>


namespace DB
{

struct MaterializedPostgreSQLSettings;
class StorageMaterializedPostgreSQL;
struct SettingChange;
class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

class PostgreSQLReplicationHandler : WithContext
{
friend class TemporaryReplicationSlot;

public:
    using ConsumerPtr = std::shared_ptr<MaterializedPostgreSQLConsumer>;

    PostgreSQLReplicationHandler(
            const String & postgres_database_,
            const String & postgres_table_,
            const String & clickhouse_database_,
            const String & clickhouse_uuid_,
            const postgres::ConnectionInfo & connection_info_,
            ContextPtr context_,
            bool is_attach_,
            bool is_fresh_definition_,
            const MaterializedPostgreSQLSettings & replication_settings,
            bool is_materialized_postgresql_database_);

    ~PostgreSQLReplicationHandler();

    /// Activate task to be run from a separate thread: wait until connection is available and call startReplication().
    void startup(bool delayed);

    /// Stop replication without cleanup.
    void shutdown();

    /// Clean up replication: remove publication and replication slots.
    void shutdownFinal();

    /// Add storage pointer to let handler know which tables it needs to keep in sync.
    void addStorage(const std::string & table_name, StorageMaterializedPostgreSQL * storage);

    /// Fetch list of tables which are going to be replicated. Used for database engine.
    /// `nested_tables_on_disk` are the tables that were already replicated before the restart (their nested tables exist).
    /// `published_but_not_materialized` receives the tables that are in the publication but are not replicated,
    /// because they do not have nested tables (for example, their initial snapshot has failed).
    std::set<String> fetchRequiredTables(const std::set<String> & nested_tables_on_disk, std::set<String> & published_but_not_materialized);

    /// Start replication setup immediately.
    void startSynchronization(bool throw_on_error);

    /// Tables passed to addStorage that startSynchronization does not replicate, because on attach they had
    /// neither a nested table nor a publication entry (see startSynchronization).
    const std::set<String> & getTablesSkippedOnAttach() const { return tables_skipped_on_attach; }

    /// The file where the database engine persists the snapshot positions of the tables that take a snapshot while the
    /// shared replication slot is behind it, and the single-table engine whether its snapshot is being loaded (see
    /// `snapshot_positions_path`). Must be called before startSynchronization.
    void setSnapshotPositionsFile(DiskPtr disk, const String & path);

    /// Called by `ATTACH TABLE` before the nested table is created. The snapshot of the table is marked incomplete, so that
    /// if the server is terminated before the snapshot completes, the next attach does not resume the partially loaded
    /// nested table: it is dropped together with the publication entry if the table is not replicated then, and loaded
    /// again otherwise (it is discovered from `materialized_postgresql_schema_list`). Whether the table is published
    /// already is recorded too, so that the publication entry is kept then, as the rollback of a failed `ATTACH TABLE`
    /// does. The snapshot position is set later by addTableToReplication, when the temporary replication slot is created.
    void markSnapshotIncomplete(const String & table_name) const;

    /// Removes the entry written by markSnapshotIncomplete, if the nested table could not be created.
    void removeSnapshotPosition(const String & table_name) const;

    /// Removes the file set by setSnapshotPositionsFile, when the object is dropped.
    void clearSnapshotPositions() const;

    /// The file where the database engine persists the tables whose `DETACH TABLE ... PERMANENTLY` has started (see
    /// `detaching_tables_path`). Must be called before startSynchronization.
    void setDetachingTablesFile(const String & path);

    /// Called by `DETACH TABLE ... PERMANENTLY` before the table is removed from the persisted table list or from the
    /// publication. If the detach is interrupted after that, the next attach finishes it: drops the nested table and
    /// removes the publication entry of the table.
    void markTableDetaching(const String & table_name) const;

    /// Called once the nested table of a detached table is dropped, if the detach did not reach the point after which
    /// it is finished on attach, or before `ATTACH TABLE` creates a new nested table.
    void removeDetachingTable(const String & table_name) const;

    ASTPtr getCreateNestedTableQuery(StorageMaterializedPostgreSQL * storage, const String & table_name);

    /// Returns true if this call added the table to the publication, and false if the publication already
    /// published it. The caller needs the distinction to roll back only what it created: dropping a
    /// pre-existing publication entry would introduce the publication drift that the attach refuses.
    bool addTableToReplication(StorageMaterializedPostgreSQL * storage, const String & postgres_table_name);

    void removeTableFromReplication(const String & postgres_table_name, bool remove_from_publication);

    void setSetting(const SettingChange & setting);

    Strings getTableAllowedColumns(const std::string & table_name) const;

    void cleanupFunc();

private:
    using MaterializedStorages = std::unordered_map<String, StorageMaterializedPostgreSQL *>;

    /// Methods to manage Publication.

    bool isPublicationExist(pqxx::nontransaction & tx);

    void createPublicationIfNeeded(pqxx::nontransaction & tx);

    std::set<String> fetchTablesFromPublication(pqxx::work & tx);

    /// The (schema, table) pairs the publication currently publishes, to be compared with resolveSchemaAndTableName.
    std::set<std::pair<String, String>> fetchPublishedTablePairs(pqxx::nontransaction & tx) const;

    /// The tables with an explicit entry in the publication (`pg_publication_rel`). Unlike fetchPublishedTablePairs,
    /// this excludes the leaf partitions published only through a published partitioned parent: only an explicit
    /// entry can be removed by `ALTER PUBLICATION ... DROP TABLE ONLY`.
    std::set<std::pair<String, String>> fetchExplicitPublicationMembers(pqxx::nontransaction & tx) const;

    /// An existing publication may only be resumed through when its definition matches what ClickHouse creates:
    /// all operation types are published, no `FOR ALL TABLES`, and, since PostgreSQL 15, no row filter, no schema-level
    /// membership, and no column list on a replicated table other than the ones `materialized_postgresql_tables_list`
    /// requests.
    /// Otherwise the replication stream is silently filtered, and the filtered-out changes cannot be recovered later.
    /// Only the column lists of the replicated tables (the materialized tables, the tables with a requested column
    /// list, and `table_being_added`, if not empty) are checked: the publication may be shared with other replicas.
    /// Returns a human-readable reason when the definition does not match, or an empty string when it does.
    String publicationDefinitionConflict(pqxx::nontransaction & tx, const String & table_being_added = {}) const;

    void logPublishedButNotMaterialized(const std::set<String> & published_but_not_materialized) const;

    void dropPublication(pqxx::nontransaction & ntx);

    /// Returns true if the table was added, and false if the publication already published it.
    bool addTableToPublication(pqxx::nontransaction & ntx, const String & table_name);

    void removeTableFromPublication(pqxx::nontransaction & ntx, const String & table_name);

    /// Methods to manage Replication Slots.

    bool isReplicationSlotExist(pqxx::nontransaction & tx, String & start_lsn, bool temporary = false);

    void createReplicationSlot(pqxx::nontransaction & tx, String & start_lsn, String & snapshot_name, bool temporary = false);

    void dropReplicationSlot(pqxx::nontransaction & tx, bool temporary = false);

    /// Methods to manage replication.

    void adoptLegacyReplicationIdentityIfNeeded(pqxx::nontransaction & tx);

    void checkConnectionAndStart();

    void consumerFunc();

    ConsumerPtr getConsumer();

    StorageInfo loadFromSnapshot(postgres::Connection & connection, std::string & snapshot_name, const String & table_name, StorageMaterializedPostgreSQL * materialized_storage);

    template<typename T>
    PostgreSQLTableStructurePtr fetchTableStructure(T & tx, const String & table_name) const;

    /// The identifier (`pg_class.oid`) of the PostgreSQL relation a table name resolves to now. The name is resolved by
    /// the latest state of the system catalogs even in a transaction with an imported snapshot, the same way as in the
    /// query that loads the table from the snapshot.
    Int32 fetchRelationId(pqxx::transaction_base & tx, const String & table_name) const;

    String doubleQuoteWithSchema(const String & table_name) const;

    std::pair<String, String> getSchemaAndTableName(const String & table_name) const;

    /// getSchemaAndTableName with an unspecified schema resolved through the `search_path` of the connection,
    /// as in `pg_publication_tables`. The schema is left empty for a table that does not exist.
    std::pair<String, String> resolveSchemaAndTableName(pqxx::nontransaction & tx, const String & table_name) const;

    /// In the single-schema modes the replication consumer identifies relations by their bare name, so a published
    /// table from another schema with the same bare name as a replicated table would have its changes applied
    /// to the replicated table. Returns a comma-separated list of such tables, or an empty string.
    String collidingForeignPublishedTables(
        const std::set<std::pair<String, String>> & expected,
        const std::set<std::pair<String, String>> & published) const;

    /// Whether any of the replicated tables already has its nested table, i.e. this replica holds data from
    /// a previous run, which a fresh snapshot into the existing nested tables would make stale.
    bool hasNestedStorage() const;

    /// Checks the existing replication slot and publication on attach. Throws if resuming from them would silently
    /// lose changes. Returns true if the previous run did not materialize any table, so the leftover replication slot
    /// must be dropped and the initial synchronization must run from scratch.
    bool checkReplicationStateOnAttach(pqxx::nontransaction & tx);

    /// Throws if the existing publication reused by a fresh object with a user-managed replication slot does not publish
    /// all replicated tables, publishes same-name tables from other schemas, or has a filtering definition.
    void checkPublicationReusableForUserManagedSnapshot(pqxx::nontransaction & tx);
    /// The rows of the publication in the system catalogs, as seen by `tx`, to compare the publication at the snapshot
    /// supplied for a user-managed replication slot with the current one.
    std::set<String> fetchPublicationCatalogRows(
        pqxx::transaction_base & tx, const std::set<std::pair<String, String>> & source_tables) const;

    /// See `snapshot_positions_path`.
    struct SnapshotPosition
    {
        String start_lsn;
        /// False while the snapshot is being loaded. A nested table whose snapshot did not complete (the server
        /// was terminated while loading it) holds only a part of the rows, so it is dropped and loaded again.
        bool completed = false;
        /// True if the publication entry of the table is removed when the table turns out not to be replicated on
        /// attach (an interrupted `ATTACH TABLE`). False if `ATTACH TABLE` reused a publication entry that existed
        /// before it: then it is kept, as the rollback of a failed `ATTACH TABLE` does.
        bool owns_publication_entry = false;
    };
    /// `table_name` -> its snapshot position.
    using SnapshotPositions = std::map<String, SnapshotPosition>;
    SnapshotPositions loadSnapshotPositions() const;
    void saveSnapshotPositions(const SnapshotPositions & positions) const;
    void markSnapshotCompleted(const String & table_name) const;
    /// Replaces the snapshot positions with an entry without a position for every replicated table, written before the
    /// initial snapshot starts. The entry of a table is removed once its snapshot completes. A nested table left by an
    /// interrupted snapshot (the server was terminated while loading it) holds only a part of the rows, so the next
    /// attach drops it and loads it again instead of resuming it. The single-table engine persists only this.
    void markAllSnapshotsIncomplete() const;
    bool hasIncompleteSingleTableSnapshot() const;

    /// See `detaching_tables_path`.
    std::set<String> loadDetachingTables() const;
    void saveDetachingTables(const std::set<String> & tables) const;

    /// Finishes the `DETACH TABLE ... PERMANENTLY` queries interrupted by a server termination, or forgets the ones
    /// that did not reach the point after which the table is not replicated anymore. Runs on attach before the
    /// replication state is checked: a half-detached table must not be required in the publication.
    void finishInterruptedDetaches(pqxx::nontransaction & tx);

    /// Drops the nested table of a table whose snapshot did not complete.
    void dropNestedTable(StorageMaterializedPostgreSQL * materialized_storage) const;

    void assertInitialized() const;

    void execWithRetryAndFaultInjection(postgres::Connection & connection, const std::function<void(pqxx::nontransaction &)> & exec) const;

    LoggerPtr log;

    /// If it is not attach, i.e. a create query, then if publication already exists - always drop it.
    bool is_attach;

    /// Whether the engine definition is supplied by the user now (a `CREATE`, or an `ATTACH` with a full definition),
    /// as opposed to a replay of the stored definition of an object that already completed its initial synchronization.
    const bool is_fresh_definition;

    String postgres_database;
    String postgres_schema;
    String current_database_name;

    /// Connection string and address for logs.
    postgres::ConnectionInfo connection_info;

    /// max_block_size for replication stream.
    const size_t max_block_size;

    /// To distinguish whether current replication handler belongs to a MaterializedPostgreSQL database engine or single storage.
    bool is_materialized_postgresql_database;

    /// A coma-separated list of tables, which are going to be replicated for database engine. By default, a whole database is replicated.
    String tables_list;

    /// Whether the set of replicated tables is configured explicitly by `tables_list`: always for the single-table
    /// engine, and for the database engine with `materialized_postgresql_tables_list`. Otherwise, the database engine
    /// replicates whole schemas, and its replicated tables are the ones that have nested tables.
    const bool has_configured_tables_list;

    /// The published tables of a whole-schema database that were never materialized, persisted together with `tables_list`
    /// (see the setting `materialized_postgresql_unmaterialized_tables_list`).
    String unmaterialized_tables_list;

    String schema_list;

    /// Schema can be as a part of table name, i.e. as a clickhouse table it is accessed like db.`schema.table`.
    /// This is possible to allow replicating tables from multiple schemas in the same MaterializedPostgreSQL database engine.
    mutable bool schema_as_a_part_of_table_name = false;

    /// Whether to map PostgreSQL `date`/`timestamp` to `Date32`/`DateTime64` (true) or to `Date`/`DateTime` (false).
    const bool use_extended_date_and_time_types;

    const bool user_managed_slot;
    const String user_provided_snapshot;
    /// Not const: adoptLegacyReplicationIdentityIfNeeded() switches these to the legacy names once, on
    /// attach of a deployment created before the generated names became schema-aware. They are never
    /// modified after the replication consumer is created.
    String replication_slot;
    String tmp_replication_slot;
    String publication_name;
    /// The legacy, schema-unaware replication slot and publication names this configuration would have
    /// used before the generated names became schema-aware. Equal to the current names when the engine
    /// targets the default PostgreSQL schema, or (for the slot) when the slot name does not depend on
    /// the schema (a user-managed slot or a unique replication consumer identifier).
    const String legacy_replication_slot;
    const String legacy_publication_name;

    /// The column subsets `materialized_postgresql_tables_list` requests (`table(col1, col2)`), by the table name as
    /// written there (see resolveSchemaAndTableName). The publication is created with exactly these column lists.
    std::map<String, std::set<String>> configured_column_lists;

    /// Replication consumer. Manages decoding of replication stream and syncing into tables.
    ConsumerPtr consumer;

    BackgroundSchedulePoolTaskHolder startup_task;
    BackgroundSchedulePoolTaskHolder consumer_task;
    BackgroundSchedulePoolTaskHolder cleanup_task;

    const UInt64 reschedule_backoff_min_ms;
    const UInt64 reschedule_backoff_max_ms;
    const UInt64 reschedule_backoff_factor;
    UInt64 milliseconds_to_wait;

    std::atomic<bool> stop_synchronization = false;

    /// MaterializedPostgreSQL tables. Used for managing all operations with its internal nested tables.
    MaterializedStorages materialized_storages;

    std::set<String> tables_skipped_on_attach;

    /// A table that takes its snapshot from a temporary replication slot (`ATTACH TABLE`, or the first snapshot of a table
    /// on attach) must not get the changes before the snapshot position applied, but the shared replication slot may be
    /// behind it. The consumer skips them until it reaches that position, and the position is persisted here, so that
    /// it is not lost if the server restarts before the shared replication slot passes it. The entry is written before
    /// the snapshot is loaded and marked completed after it, so that a nested table left by an interrupted snapshot is
    /// loaded again on attach rather than resumed. A completed entry is removed on attach once the shared replication
    /// slot has passed it. The single-table engine does not need the position: its replication slot is moved to the
    /// snapshot position instead, because it does not stream changes of other tables. It only records there that its
    /// snapshot is being loaded. During the initial synchronization, both engines record there the tables whose snapshot
    /// has not completed yet (see markAllSnapshotsIncomplete).
    DiskPtr snapshot_positions_disk;
    String snapshot_positions_path;

    /// The tables whose `DETACH TABLE ... PERMANENTLY` has started and whose nested table is not dropped yet, so that
    /// a detach interrupted by a server termination is finished on attach, rather than leaving a nested table that is
    /// neither replicated nor published (one table per line). Stored on `snapshot_positions_disk`.
    String detaching_tables_path;

    bool replication_handler_initialized = false;

    float fault_injection_probability = 0.;
};

}
