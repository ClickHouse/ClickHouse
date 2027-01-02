#pragma once

#include <Access/Common/SQLSecurityDefs.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/ColumnDependency.h>
#include <Storages/ColumnSize.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ConstraintsDescription.h>
#include <Storages/VirtualColumnsDescription.h>
#include <Storages/IndicesDescription.h>
#include <Storages/KeyDescription.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeTableStateSnapshot.h>
#include <Storages/ProjectionsDescription.h>
#include <Storages/SelectQueryDescription.h>
#include <Storages/TTLDescription.h>

#include <Common/MultiVersion.h>
#include <Common/SecretString.h>

#include <atomic>
#include <mutex>
#include <optional>
#include <unordered_map>

namespace DB
{

class ClientInfo;
class ASTSQLSecurity;
struct StorageID;

/// Common metadata for all storages. Contains all possible parts of CREATE
/// query from all storages, but only some subset used.
struct StorageInMemoryMetadata
{
    /// Columns of table with their names, types,
    /// defaults, comments, etc. All table engines have columns.
    ColumnsDescription columns;
    /// Virtual columns description (e.g. _part, _table, _row_exists).
    /// Not serialized to disk — recomputed by each storage engine.
    VirtualColumnsDescription virtuals;
    /// Table indices. Currently supported for MergeTree only.
    bool add_minmax_index_for_numeric_columns = false;
    bool add_minmax_index_for_string_columns = false;
    bool add_minmax_index_for_temporal_columns = false;
    bool add_minmax_index_for_block_number_column = false;
    bool add_minmax_index_for_block_offset_column = false;
    /// Needed for compatibility
    bool escape_index_filenames = true;
    IndicesDescription secondary_indices;
    /// Table constraints. Currently supported for MergeTree only.
    ConstraintsDescription constraints;
    /// Table projections. Currently supported for MergeTree only.
    ProjectionsDescription projections;
    /// Table minmax_count projection. Currently supported for MergeTree only.
    std::optional<ProjectionDescription> minmax_count_projection;
    /// PARTITION BY expression. Currently supported for MergeTree only.
    KeyDescription partition_key;
    /// PRIMARY KEY expression. If absent, than equal to order_by_ast.
    KeyDescription primary_key;
    /// ORDER BY expression. Required field for all MergeTree tables
    /// even in old syntax MergeTree(partition_key, order_by, ...)
    KeyDescription sorting_key;
    /// SAMPLE BY expression. Supported for MergeTree only.
    KeyDescription sampling_key;
    /// UNIQUE KEY expression. Supported for MergeTree only. Experimental.
    KeyDescription unique_key;

    /// A sorting key together with the primary key that a MergeTree table had before
    /// `ALTER TABLE ... MODIFY ORDER BY` or `MODIFY PRIMARY KEY` replaced them with keys
    /// that the data parts written earlier do not satisfy.
    struct PreviousSortingKey
    {
        KeyDescription sorting_key;
        /// `definition_ast` is nullptr if the primary key was not defined explicitly.
        KeyDescription primary_key;
    };

    /// Previous sorting keys of a MergeTree table, indexed by the version of the sorting key.
    /// Every data part records the version of the sorting key it was written with, and a part
    /// with an older version stays sorted by the key from this list until a merge rewrites it.
    /// The list only grows: an entry whose columns were dropped or altered is replaced by an empty key,
    /// which means that the parts of that version are not sorted by anything known and have no usable primary index.
    std::vector<PreviousSortingKey> previous_sorting_keys;

    /// Separate ttl expressions for columns
    TTLColumnsDescription column_ttls_by_name;
    /// TTL expressions for table (Move and Rows)
    TTLTableDescription table_ttl;
    /// SETTINGS expression. Used by MergeTree, Buffer, Kafka, RabbitMQ.
    /// SecretString instead of an AST, so that credentials in settings do not rest in core-dumpable memory.
    std::optional<SecretString> settings_changes;
    Names settings_changes_names;
    /// SELECT QUERY. Supported for MaterializedView and View.
    SelectQueryDescription select;
    /// Materialized view REFRESH parameters.
    ASTPtr refresh;

    /// DEFINER <user_name>. Allows to specify a definer of the table.
    /// Supported for MaterializedView and View.
    std::optional<String> definer;

    /// SQL SECURITY <DEFINER | INVOKER | NONE>
    /// Supported for MaterializedView and View.
    std::optional<SQLSecurityType> sql_security_type;

    String comment;

    /// Version of metadata. Managed properly by ReplicatedMergeTree only
    /// (zero-initialization is important)
    int32_t metadata_version = 0;

    /// Version of `sorting_key` and `primary_key`.
    /// For the metadata of a table it is equal to the number of the previous sorting keys.
    /// It differs in the metadata returned by `getForSortingKeyVersion`.
    /// (It is here to take the padding: there is an object of this structure for every table and every projection.)
    UInt32 sorting_key_version = 0;

    ///  Current state of a datalake table.
    std::optional<DataLakeTableStateSnapshot> datalake_table_state;

    /// If metadata was cloned we need to extend lifetime of previous metadata.
    std::shared_ptr<const StorageInMemoryMetadata> cloned_from = nullptr;

    /// Cache for `getForSortingKeyVersion`.
    struct SortingKeyVersionsCache
    {
        std::mutex mutex;
        std::unordered_map<UInt32, std::shared_ptr<const StorageInMemoryMetadata>> metadata_by_version TSA_GUARDED_BY(mutex);
    };

    /// The cache is created when it is needed for the first time, which never happens for most tables: it is needed
    /// only if a data part has another version of the sorting key than the table. It belongs to one object:
    /// a copy starts without a cache, and an assignment drops it, because the keys could have changed.
    class SortingKeyVersionsCacheHolder
    {
    public:
        SortingKeyVersionsCacheHolder() = default;
        SortingKeyVersionsCacheHolder(const SortingKeyVersionsCacheHolder &) {} /// NOLINT(google-explicit-constructor)
        SortingKeyVersionsCacheHolder(SortingKeyVersionsCacheHolder &&) noexcept {} /// NOLINT(google-explicit-constructor)
        SortingKeyVersionsCacheHolder & operator=(const SortingKeyVersionsCacheHolder & other);
        SortingKeyVersionsCacheHolder & operator=(SortingKeyVersionsCacheHolder && other) noexcept;
        ~SortingKeyVersionsCacheHolder();

        SortingKeyVersionsCache & get() const;

    private:
        void reset() noexcept;

        mutable std::atomic<SortingKeyVersionsCache *> cache = nullptr;
    };
    SortingKeyVersionsCacheHolder sorting_key_versions_cache;

    StorageInMemoryMetadata() = default;

    StorageInMemoryMetadata(const StorageInMemoryMetadata & other);
    StorageInMemoryMetadata & operator=(const StorageInMemoryMetadata & other);

    StorageInMemoryMetadata(StorageInMemoryMetadata && other) = default; /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
    StorageInMemoryMetadata & operator=(StorageInMemoryMetadata && other) = default; /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)

    /// NOTE: Thread unsafe part. You should not modify same StorageInMemoryMetadata
    /// structure from different threads. It should be used as MultiVersion
    /// object. See example in IStorage.

    /// Sets a user-defined comment for a table
    void setComment(const String & comment_);

    /// Sets only real columns.
    void setColumns(ColumnsDescription columns_);

    /// Sets virtual columns
    void setVirtuals(VirtualColumnsDescription virtuals_);

    /// Sets secondary indices
    void setSecondaryIndices(IndicesDescription secondary_indices_);

    /// Sets constraints
    void setConstraints(ConstraintsDescription constraints_);

    /// Sets projections
    void setProjections(ProjectionsDescription projections_);

    /// Set common table TTLs
    void setTableTTLs(const TTLTableDescription & table_ttl_);

    /// TTLs for separate columns
    void setColumnTTLs(const TTLColumnsDescription & column_ttls_by_name_);

    /// Set settings changes in metadata (some settings exlicetely specified in
    /// CREATE query)
    void setSettingsChanges(const ASTPtr & settings_changes_);

    /// Set SELECT query for (Materialized)View
    void setSelectQuery(const SelectQueryDescription & select_);

    /// Set refresh parameters for materialized view (REFRESH ... [DEPENDS ON ...] [SETTINGS ...]).
    void setRefresh(ASTPtr refresh_);

    /// Set version of metadata.
    void setMetadataVersion(int32_t metadata_version_);
    /// Get copy of current metadata with metadata_version_
    StorageInMemoryMetadata withMetadataVersion(int32_t metadata_version_) const;
    /// Get copy of current metadata with virtual columns
    StorageInMemoryMetadata withVirtuals(VirtualColumnsDescription virtual_columns_) const;

    /// Sets SQL security for the storage.
    void setSQLSecurity(const ASTSQLSecurity & sql_security);

    /// With `SQL SECURITY DEFINER`, makes the definer a dependency of `table_id`, so that the user can't be dropped.
    /// Throws if the definer is a `CURRENT_USER` that was not resolved, as in a stored definition.
    void addDefinerDependency(const StorageID & table_id) const;

    /// The same after an `ALTER`, which also removes the dependency if the table no longer has `SQL SECURITY DEFINER`.
    void updateDefinerDependency(const StorageID & table_id) const;

    /// With `SQL SECURITY DEFINER`, removes the dependency of the dropped `table_id` on the definer.
    void removeDefinerDependency(const StorageID & table_id) const;

    void setDataLakeTableState(const DataLakeTableStateSnapshot & datalake_table_state_);
    UUID getDefinerID(ContextPtr context) const;

    /// Returns a copy of the context with the correct user from SQL security options.
    /// If the SQL security wasn't set, this is equivalent to `Context::createCopy(context)`.
    /// The context from this function must be used every time whenever views execute any read/write operations or subqueries.
    ContextMutablePtr getSQLSecurityOverriddenContext(ContextPtr context, const ClientInfo * client_info = nullptr) const;

    /// Restricts the settings of a context returned by `getSQLSecurityOverriddenContext`. Call it again after replacing them.
    static void restrictSQLSecurityOverriddenSettings(Context & context);

    /// Returns combined set of columns
    const ColumnsDescription & getColumns() const;

    /// Returns secondary indices
    const IndicesDescription & getSecondaryIndices() const;

    /// Has at least one non primary index
    bool hasSecondaryIndices() const;

    /// Return table constraints
    const ConstraintsDescription & getConstraints() const;

    const ProjectionsDescription & getProjections() const;

    /// Has at least one projection
    bool hasProjections() const;

    /// Returns true if there is set table TTL, any column TTL or any move TTL.
    bool hasAnyTTL() const { return hasAnyColumnTTL() || hasAnyTableTTL(); }

    /// Returns true if only rows TTL is set, not even rows where.
    bool hasOnlyRowsTTL() const;

    /// Common tables TTLs (for rows and moves).
    const TTLTableDescription & getTableTTLs() const;
    bool hasAnyTableTTL() const;

    /// Separate TTLs for columns.
    const TTLColumnsDescription & getColumnTTLs() const;
    bool hasAnyColumnTTL() const;

    /// Just wrapper for table TTLs, return rows part of table TTLs.
    const TTLDescription & getRowsTTL() const;
    bool hasRowsTTL() const;

    const TTLDescriptions & getRowsWhereTTLs() const;
    bool hasAnyRowsWhereTTL() const;

    /// Just wrapper for table TTLs, return moves (to disks or volumes) parts of
    /// table TTL.
    const TTLDescriptions & getMoveTTLs() const;
    bool hasAnyMoveTTL() const;

    // Just wrapper for table TTLs, return info about recompression ttl
    const TTLDescriptions & getRecompressionTTLs() const;
    bool hasAnyRecompressionTTL() const;

    // Just wrapper for table TTLs, return info about recompression ttl
    const TTLDescriptions & getGroupByTTLs() const;
    bool hasAnyGroupByTTL() const;

    using HasDependencyCallback = std::function<bool(const String &, ColumnDependency::Kind)>;

    /// Returns columns, which will be needed to calculate dependencies (skip indices, projections,
    /// TTL expressions) if we update @updated_columns set of columns.
    ColumnDependencies getColumnDependencies(
        const NameSet & updated_columns,
        bool include_ttl_target,
        const HasDependencyCallback & has_dependency) const;

    /// Block with ordinary + materialized columns.
    Block getSampleBlock() const;

    /// Block with ordinary + materialized columns + subcolumns.
    Block getSampleBlockWithSubcolumns() const;

    /// Block with ordinary + ephemeral.
    Block getSampleBlockInsertable() const;

    /// Block with ordinary columns.
    Block getSampleBlockNonMaterialized() const;

    /// Block with ordinary + materialized + virtuals.
    Block getSampleBlockWithVirtuals(VirtualsKind kind, VirtualsMaterializationPlace place) const;

    /// All columns (incl. alias/ephemeral) plus virtual columns, a physical column shadowing a
    /// virtual of the same name. Used to resolve implicit indices over virtual columns.
    ColumnsDescription getColumnsWithVirtuals() const;

    /// Returns whether the column is virtual and not shadowed by a real column.
    bool isVirtualColumn(const String & column_name) const;

    /// Returns structure with partition key.
    const KeyDescription & getPartitionKey() const;
    /// Returns ASTExpressionList of partition key expression for storage or nullptr if there is none.
    ASTPtr getPartitionKeyAST() const { return partition_key.definition_ast; }
    /// Storage has user-defined (in CREATE query) partition key.
    bool isPartitionKeyDefined() const;
    /// Storage has partition key.
    bool hasPartitionKey() const;
    /// Returns column names that need to be read to calculate partition key.
    Names getColumnsRequiredForPartitionKey() const;

    /// Returns structure with sorting key.
    const KeyDescription & getSortingKey() const;
    /// Returns ASTExpressionList of sorting key expression for storage or nullptr if there is none.
    ASTPtr getSortingKeyAST() const { return sorting_key.definition_ast; }
    /// Storage has user-defined (in CREATE query) sorting key.
    bool isSortingKeyDefined() const;
    /// Storage has sorting key. It means, that it contains at least one column.
    bool hasSortingKey() const;
    /// Returns column names that need to be read to calculate sorting key.
    Names getColumnsRequiredForSortingKey() const;
    /// Returns columns names in sorting key specified by user in ORDER BY
    /// expression. For example: 'a', 'x * y', 'toStartOfMonth(date)', etc.
    Names getSortingKeyColumns() const;
    /// Returns reverse indicators of columns in sorting key specified by user in ORDER BY
    /// expression. For example: ('a' DESC, 'x * y', 'toStartOfMonth(date)' DESC) -> {1, 0, 1}.
    std::vector<bool> getSortingKeyReverseFlags() const;

    /// Returns column names that need to be read for FINAL to work.
    Names getColumnsRequiredForFinal() const { return getColumnsRequiredForSortingKey(); }

    /// Returns structure with sampling key.
    const KeyDescription & getSamplingKey() const;
    /// Returns sampling expression AST for storage or nullptr if there is none.
    ASTPtr getSamplingKeyAST() const { return sampling_key.definition_ast; }
    /// Storage has user-defined (in CREATE query) sampling key.
    bool isSamplingKeyDefined() const;
    /// Storage has sampling key.
    bool hasSamplingKey() const;
    /// Returns column names that need to be read to calculate sampling key.
    Names getColumnsRequiredForSampling() const;

    /// Returns structure with primary key.
    const KeyDescription & getPrimaryKey() const;
    /// Returns ASTExpressionList of primary key expression for storage or nullptr if there is none.
    ASTPtr getPrimaryKeyAST() const { return primary_key.definition_ast; }
    /// Storage has user-defined (in CREATE query) sorting key.
    bool isPrimaryKeyDefined() const;
    /// Storage has primary key (maybe part of some other key). It means, that
    /// it contains at least one column.
    bool hasPrimaryKey() const;
    /// Returns column names that need to be read to calculate primary key.
    Names getColumnsRequiredForPrimaryKey() const;
    /// Returns columns names in sorting key specified by. For example: 'a', 'x
    /// * y', 'toStartOfMonth(date)', etc.
    Names getPrimaryKeyColumns() const;

    /// Columns of the partition, sorting and primary keys, with a subcolumn replaced by the column it is stored in.
    NameSet getStorageColumnsRequiredForKeys() const;

    /// Version of the sorting key and the primary key, see `previous_sorting_keys`.
    UInt32 getSortingKeyVersion() const { return sorting_key_version; }
    bool hasPreviousSortingKeys() const { return !previous_sorting_keys.empty(); }

    /// The previous sorting keys as they are written in the storage definition (`ASTStorage::previous_keys`):
    /// a list with an element for every key, which is a list of the `ORDER BY` expression optionally followed
    /// by the `PRIMARY KEY` expression. Returns nullptr if there are no previous sorting keys.
    ASTPtr getPreviousSortingKeysAST() const;

    /// Sets `previous_sorting_keys` and `sorting_key_version` from the AST described above (it can be nullptr).
    /// `sorting_key` has to be set already: the previous sorting keys get the same additional columns.
    void setPreviousSortingKeysFromAST(const ASTPtr & previous_keys_ast, const ContextPtr & context);

    /// Returns the metadata of a table as a data part written with another version of the sorting key has to see it:
    /// the same metadata, but with the sorting key and the primary key of that version.
    /// For the version of `metadata` itself, returns `metadata`. For a version that is not known
    /// (it is newer than the metadata, or it does not belong to this table), returns the metadata with empty keys:
    /// nothing can be assumed about the order of such a part or about its primary index.
    /// The result is cached inside `metadata`.
    static std::shared_ptr<const StorageInMemoryMetadata> getForSortingKeyVersion(
        const std::shared_ptr<const StorageInMemoryMetadata> & metadata, UInt32 version);

    /// Returns structure with unique key (UNIQUE KEY clause).
    const KeyDescription & getUniqueKey() const;
    /// Returns AST of unique key expression for storage or nullptr if there is none.
    ASTPtr getUniqueKeyAST() const { return unique_key.definition_ast; }
    /// Storage has user-defined (in CREATE query) unique key.
    bool isUniqueKeyDefined() const;
    /// Storage has unique key (at least one column).
    bool hasUniqueKey() const;
    /// Returns column names from UNIQUE KEY clause.
    Names getUniqueKeyColumns() const;

    /// Storage settings
    ASTPtr getSettingsChanges() const;
    Field getSettingChange(const String & setting_name) const;

    /// Whether the table `SETTINGS` clause contains an explicit override of `setting_name`.
    /// Unlike `getSettingsChanges`, it does not clone the AST, so it is cheap enough for hot paths.
    bool hasSettingChange(const String & setting_name) const;
    bool hasSettingsChanges() const { return settings_changes.has_value(); }

    /// Select query for *View storages.
    const SelectQueryDescription & getSelectQuery() const;
    bool hasSelectQuery() const;

    /// If any of the columns has statistics.
    bool hasStatistics() const;

    /// Get version of metadata
    int32_t getMetadataVersion() const { return metadata_version; }

    /// Check that all the requested names are in the table and have the correct types.
    void check(const NamesAndTypesList & columns) const;

    /// Check that all names from the intersection of `names` and `columns` are in the table and have the same types.
    void check(const NamesAndTypesList & columns, const Names & column_names) const;

    /// Check that the data block contains all the columns of the table with the correct types,
    /// contains only the columns of the table, and all the columns are different.
    /// If |need_all| is set, then checks that all the columns of the table are in the block.
    void check(const Block & block, bool need_all = false) const;

    /// Returns a IStorage::ColumnSizeByName with made up numbers.
    /// Used for making PREWHERE work for Parquet input format.
    /// TODO [parquet]: Propagate real sizes from file metadata instead. We should probably put file
    ///                 metadata into SchemaCache, similar to row count.
    std::unordered_map<std::string, ColumnSize> getFakeColumnSizes() const;

    /// Elements of `columns` that have `default_desc.expression == nullptr`.
    NameSet getColumnsWithoutDefaultExpressions(const NamesAndTypesList & exclude) const;

    void addImplicitIndicesForColumn(const ColumnDescription & column, ContextPtr context);
    void dropImplicitIndicesForColumn(const String & column_name);

    void addImplicitIndicesForVirtualColumns(ContextPtr context);
    void dropImplicitIndicesForVirtualColumns();

    static std::shared_ptr<StorageInMemoryMetadata> clone(std::shared_ptr<const StorageInMemoryMetadata> from);
};

using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;
using MultiVersionStorageMetadataPtr = MultiVersion<StorageInMemoryMetadata>;

/// Lifetime-safe wrapper.
class [[nodiscard]] StorageMetadataHandle
{
public:
    StorageMetadataHandle() = default;
    StorageMetadataHandle(std::nullptr_t) {} /// NOLINT(google-explicit-constructor)
    StorageMetadataHandle(std::shared_ptr<StorageInMemoryMetadata> metadata_); /// NOLINT(google-explicit-constructor)
    StorageMetadataHandle(std::shared_ptr<const StorageInMemoryMetadata> metadata_); /// NOLINT(google-explicit-constructor)

    const StorageInMemoryMetadata * operator->() const &;
    const StorageInMemoryMetadata & operator*() const &;
    const StorageInMemoryMetadata * operator->() const && = delete;
    const StorageInMemoryMetadata & operator*() const && = delete;

    operator StorageMetadataPtr() const &; /// NOLINT(google-explicit-constructor)
    operator StorageMetadataPtr() const && = delete; /// NOLINT(google-explicit-constructor)

    explicit operator bool() const;
    bool operator==(std::nullptr_t) const;

private:
    StorageMetadataPtr metadata;
};

String listOfColumns(const NamesAndTypesList & available_columns);

}
