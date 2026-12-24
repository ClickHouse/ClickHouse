#pragma once

#include <functional>
#include <unordered_map>

#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/IStorage.h>
#include <Storages/SelectQueryInfo.h>
#include <Common/OptimizedRegularExpression.h>
#include <Databases/IDatabase.h>


namespace DB
{

class FutureSetFromSubquery;
using FutureSetFromSubqueryPtr = std::shared_ptr<FutureSetFromSubquery>;

struct QueryPlanResourceHolder;

struct DistributedPlanLocalObject;

class ReadFromMergeTree;

struct RowPolicyFilter;
using RowPolicyFilterPtr = std::shared_ptr<const RowPolicyFilter>;

/** A table that represents the union of an arbitrary number of other tables.
  * All tables must have the same structure.
  */
class StorageMerge final : public IStorage, WithContext
{
public:
    using DBToTableSetMap = std::map<String, std::set<String>>;

    StorageMerge(
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        const String & source_database_name_or_regexp_,
        bool database_is_regexp_,
        const DBToTableSetMap & source_databases_and_tables_,
        const std::optional<String> & table_to_write_,
        bool table_to_write_auto_,
        ContextPtr context_);

    StorageMerge(
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        const String & source_database_name_or_regexp_,
        bool database_is_regexp_,
        const String & source_table_regexp_,
        const std::optional<String> & table_to_write_,
        bool table_to_write_auto_,
        ContextPtr context_,
        bool keep_inferred_source_metadata = false);

    std::string getName() const override { return "Merge"; }

    bool isRemote() const override;
    bool readRequiresAnalyzedQuery() const override { return true; }
    bool readsFromOtherTables() const override { return true; }
    bool supportsTruncate() const override { return false; }

    /// The check is delayed to the read method. It checks the support of the tables used.
    bool supportsSampling() const override { return true; }
    bool supportsFinal() const override { return true; }
    bool supportsSubcolumns() const override { return true; }
    /// Fails closed: a Merge over a child that opts out (e.g. Distributed) must not let the
    /// initiator rewrite functions to subcolumns, or a skip index on the shard would be missed.
    bool supportsOptimizationToSubcolumns() const override;
    bool supportsOptimizationToTupleElementSubcolumns() const override;
    bool hasBucketedMapSerialization() const override;
    bool supportsColumnsWithDynamicStructure() const override { return true; }
    bool supportsQuantizedCodec() const override { return true; }
    bool supportsPrewhere() const override;
    std::optional<NameSet> supportedPrewhereColumns() const override;
    bool supportedPrewhereColumnsIncludeSubcolumns() const override;

    bool canMoveConditionsToPrewhere() const override;

    QueryProcessingStage::Enum
    getQueryProcessingStage(ContextPtr, QueryProcessingStage::Enum, const StorageSnapshotPtr &, SelectQueryInfo &) const override;

    StorageMetadataHandle getInMemoryMetadataPtr(ContextPtr context, bool bypass_metadata_cache) const override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;

    /// you need to add and remove columns in the sub-tables manually
    /// the structure of sub-tables is not checked
    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    /// Evaluate database name or regexp for StorageMerge and TableFunction merge
    static std::tuple<bool /* is_regexp */, ASTPtr> evaluateDatabaseName(const ASTPtr & node, ContextPtr context);

    bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override;

    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;

    using DatabaseTablesIterators = std::vector<DatabaseTablesIteratorPtr>;
    DatabaseTablesIterators getDatabaseIterators(ContextPtr context) const;

    /// True if any of the underlying tables matches `predicate`.
    /// Used by the planner to decide whether filter analysis must be run when
    /// a `Merge` wraps tables that would otherwise trigger it (`Distributed`,
    /// `View`, `ObjectStorageCluster`, etc.) at the top level.
    bool hasChildTable(std::function<bool(const StoragePtr &)> predicate) const;

    const String & getSourceDatabaseNameOrRegexp() const { return database_name_or_regexp.source_database_name_or_regexp; }

    static ColumnsDescription getColumnsDescriptionFromSourceTables(
        const ContextPtr & query_context,
        const String & source_database_name_or_regexp,
        bool database_is_regexp,
        const String & source_table_regexp,
        size_t max_tables_to_look);

    /// Inserts are forwarded into `table_to_write` (the third engine argument) by a nested `INSERT` query,
    /// which applies the defaults and the constraints of that table and pushes the data to its materialized views.
    SinkToStoragePtr write(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr local_context,
        bool async_insert) override;

    /// Checks the grants on the table to write. With asynchronous inserts, the sink is created in a background flush.
    void checkInsertIsAllowed(ContextPtr local_context) const override;

    bool insertsThroughNestedQuery() const override { return table_to_write.has_value() || table_to_write_auto; }
    StoragePtr tryGetNestedInsertTarget() const override;
    bool choosesNestedInsertTargetOnWrite() const override { return table_to_write_auto; }

    /// As for `Alias`, the inserts are as parallel as the table that finally stores them allows. With `auto`, that
    /// table is not known without the query context, so the inserts are written by a single stream.
    bool supportsParallelInsert() const override
    {
        auto target = tryGetFinalInsertTarget();
        return target && target->supportsParallelInsert();
    }
    bool isInsertOrderSensitive() const override
    {
        auto target = tryGetFinalInsertTarget();
        return !target || target->isInsertOrderSensitive();
    }

    /// The table the inserts are written into. With `auto`, it is the table with the greatest name among the tables
    /// of this `Merge` table that the user of `query_context` can see.
    StorageID getTableToWrite(ContextPtr query_context) const;
    /// The same, but returns nothing if inserts are not configured, or no table is found for `auto`.
    std::optional<StorageID> tryGetTableToWrite(ContextPtr query_context) const;

private:
    /// (Database, Table, Lock, TableName, Metadata). The metadata is the snapshot the column-level access check
    /// resolved subcolumns against, so the read uses it too and both see the same schema. It is null when the check
    /// did not need it, then the read takes the snapshot itself.
    using StorageWithLockAndName = std::tuple<String, StoragePtr, TableLockHolder, String, StorageMetadataPtr>;
    using StorageListWithLocks = std::list<StorageWithLockAndName>;

    struct DatabaseNameOrRegexp
    {
        String source_database_name_or_regexp;
        bool database_is_regexp = false;

        std::optional<OptimizedRegularExpression> source_database_regexp;
        std::optional<OptimizedRegularExpression> source_table_regexp;
        std::optional<DBToTableSetMap> source_databases_and_tables;

        DatabaseNameOrRegexp(
            const String & source_database_name_or_regexp_,
            bool database_is_regexp_,
            std::optional<OptimizedRegularExpression> source_database_regexp_,
            std::optional<OptimizedRegularExpression> source_table_regexp_,
            std::optional<DBToTableSetMap> source_databases_and_tables_);

        [[nodiscard]] DatabaseTablesIteratorPtr getDatabaseIterator(const String & database_name, ContextPtr context) const;

        [[nodiscard]] DatabaseTablesIterators getDatabaseIterators(ContextPtr context) const;
    };

    DatabaseNameOrRegexp database_name_or_regexp;

    std::optional<QualifiedTableName> source_table_to_write;
    std::optional<StorageID> table_to_write;
    bool table_to_write_auto = false;

    /// The metadata of each data lake source table as the schema inference of the `merge` table function read it, so
    /// that its read uses the same snapshot instead of refreshing the table again. Keyed by the table, not the storage
    /// object, because a database may build a new object on each lookup (`DataLakeCatalog` does). A table without a UUID
    /// is identified only by its storage object, since its name can be given to another table in the meantime. So a Glue or
    /// Hive catalog table (no UUID, a new object per lookup) is refreshed again by the read, which can see a newer schema.
    struct InferredSourceMetadata
    {
        std::weak_ptr<IStorage> storage;
        StorageMetadataPtr metadata;
    };
    using SourceMetadata = std::unordered_map<
        StorageID, InferredSourceMetadata, StorageID::DatabaseAndTableNameAndUUIDHash, StorageID::DatabaseAndTableNameAndUUIDEqual>;
    SourceMetadata inferred_source_metadata;

    template <typename F>
    StoragePtr traverseTablesUntil(F && predicate) const;

    template <typename F>
    StoragePtr traverseVisibleTablesUntil(const ContextPtr & query_context, F && predicate) const;

    template <typename F>
    void forEachTable(F && func) const;

    template <typename F>
    static StoragePtr traverseTablesUntilImpl(const ContextPtr & query_context, const IStorage * ignore_self, const DatabaseNameOrRegexp & database_name_or_regexp, F && predicate);

    /// Returns a unified column structure among multiple tables.
    static ColumnsDescription getColumnsDescriptionFromSourceTablesImpl(
        const ContextPtr & context,
        const DatabaseNameOrRegexp & database_name_or_regexp,
        size_t max_tables_to_look,
        const IStorage * ignore_self,
        SourceMetadata * source_metadata);

    ColumnSizeByName getColumnSizes() const override;
    ColumnSizeByName getColumnSizes(const Names & columns, bool calculate_subcolumn_sizes) const override;

    std::optional<ColumnSizeByName> tryGetColumnSizes(const ContextPtr & query_context) const override;

    NameSet getUnreadableColumns(const ContextPtr & query_context) const override;

    ColumnsDescription getColumnsDescriptionFromSourceTables(const ContextPtr & context, SourceMetadata * source_metadata) const;

    static VirtualColumnsDescription createVirtuals();

    bool tableSupportsPrewhere() const;

    template <typename F>
    std::optional<UInt64> totalRowsOrBytes(const ContextPtr & query_context, F && func) const;

    struct InsertTarget
    {
        StoragePtr storage;
        /// The columns of the `Merge` table written into the target table.
        Names columns_to_insert;
    };

    /// The first table in the chain of the nested inserts that stores the data itself. Returns nullptr if it cannot be
    /// determined without the query context, or if the chain is a cycle or is too long (the insert fails then).
    StoragePtr tryGetFinalInsertTarget() const;

    /// Resolves the table to write and checks the grants on it, see `write`.
    InsertTarget resolveInsertTarget(const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context) const;

    void setTableToWrite(
        const std::optional<String> & table_to_write_,
        bool table_to_write_auto,
        const String & source_database_name_or_regexp_,
        bool database_is_regexp_);

    friend class ReadFromMerge;
};

class ReadFromMerge final : public SourceStepWithFilter
{
public:
    static constexpr auto name = "ReadFromMerge";
    [[nodiscard]] String getName() const override { return name; }

    using StorageWithLockAndName = std::tuple<String, StoragePtr, TableLockHolder, String, StorageMetadataPtr>;
    using StorageListWithLocks = std::list<StorageWithLockAndName>;
    using DatabaseTablesIterators = std::vector<DatabaseTablesIteratorPtr>;

    ReadFromMerge(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader common_header_,
        size_t max_block_size,
        size_t num_streams,
        StoragePtr storage,
        QueryProcessingStage::Enum processed_stage);

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    const StorageListWithLocks & getSelectedTables();

    /// Returns `false` if requested reading cannot be performed.
    bool requestReadingInOrder(InputOrderInfoPtr order_info_, size_t query_limit = 0);
    /// Whether `requestReadingInOrder` accepts `order_info_`: no child plan runs distributed, and every reading step of every
    /// child plan has to be a `ReadFromMergeTree` that reads in its direction (see `ReadFromMergeTree::canReadInReverseOrder`)
    /// and is sorted like its table on the prefix.
    /// With `allow_shorter_read_key`, a read whose sorting key is shorter than the prefix passes: it refuses the request itself.
    /// Creates the child plans.
    bool canReadInOrder(const InputOrderInfo & order_info_, bool allow_shorter_read_key = false);
    [[nodiscard]] const InputOrderInfoPtr & getInputOrder() const { return order_info; }

    /// Makes every table whose plan gives consecutive ranges of one data part (`givesConsecutiveRangesOfOnePart`)
    /// concatenate its streams. The sorting above then merges one stream of that table. See `useConcatForReadInOrderOfSinglePart`.
    void concatStreamsOfSinglePartReads(size_t max_bytes_to_prefetch, size_t max_bytes_per_stream)
    {
        concat_max_bytes_to_prefetch = max_bytes_to_prefetch;
        concat_max_bytes_per_stream = max_bytes_per_stream;
    }

    /// Whether the child plans have been created (`filterTablesAndCreateChildrenPlans`).
    [[nodiscard]] bool hasChildPlans() const { return child_plans.has_value(); }
    /// Drops the child plans, so that they are created again when they are needed next. For a first-pass
    /// optimization which probes the children before the filters are applied to this step (`applyFilters`):
    /// children created then would miss the filter on `_database` and `_table` (`getSelectedTables`), and
    /// they are created only once. Nothing may hold the child plans when this is called.
    void resetChildPlans();

    void applyFilters(ActionDAGNodes added_filter_nodes) override;
    void updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value) override;

    QueryPlanRawPtrs getChildPlans(bool /*for_explain*/) override;
    QueryPlanRawPtrs getBuiltChildPlans() override;

    /// Returns child plans aligned 1:1 with `getSelectedTables()`. Entries for uninitialized
    /// plans are returned as `nullptr` so that callers can pair tables with their plans.
    std::vector<QueryPlan *> getAllChildPlans();

    /// For parallel replicas only: the tables this `Merge` read would be expanded into, empty when it
    /// cannot be expanded (a child which is not a plain `MergeTree` read, a `FINAL` read, nothing to read,
    /// or a read which `can_ship_read` - the caller's own rule for a read it would distribute - rejects).
    /// Answering this without touching the plan lets the caller decide whether the query is distributed at
    /// all before anything is rewritten. The answer is computed once and lives as long as this step.
    const std::vector<StorageID> & getExpandableReads(const std::function<bool(const ReadFromMergeTree &)> & can_ship_read);

    /// Replace this opaque `Merge` read with a plan-level `UnionStep` over the per-table child plans, so
    /// that the parallel-replicas plan transformation can coordinate the underlying `MergeTree` reads and
    /// distribute the steps above them. Only call it when `getExpandableReads` returned a value; the child
    /// plans are moved out of this step, which the caller then replaces.
    QueryPlan expandForParallelReplicas();

    /// Whether the plan-based parallel replicas may expand this read (see `expandForParallelReplicas`): the
    /// settings allow it and `getExpandableReads` would say yes, without caching its answer. `false` means this
    /// step is still in the plan when the second optimization pass runs; `true` only means it might not be,
    /// because whether anything is distributed also depends on the rest of the plan. Creates the child plans.
    bool mayBeExpandedForParallelReplicas(const std::function<bool(const ReadFromMergeTree &)> & can_ship_read);

    void addFilter(FilterDAGInfo filter);

private:
    const size_t required_max_block_size;
    const size_t requested_num_streams;
    SharedHeader common_header;

    StorageListWithLocks selected_tables;
    Names all_column_names;
    StoragePtr storage_merge;
    StorageSnapshotPtr merge_storage_snapshot;

    QueryProcessingStage::Enum common_processed_stage;

    InputOrderInfoPtr order_info;

    /// See `concatStreamsOfSinglePartReads`. 0 means that the tables do not concatenate their streams.
    size_t concat_max_bytes_to_prefetch = 0;
    size_t concat_max_bytes_per_stream = 0;

    struct AliasData
    {
        String name;       /// "size" in  "size String Alias formatReadableSize(size_bytes)"
        DataTypePtr type;  /// String in "size String Alias formatReadableSize(size_bytes)", or something different came from query
        ASTPtr expression; /// formatReadableSize(size_bytes) in "size String Alias formatReadableSize(size_bytes)"
    };

    using Aliases = std::vector<AliasData>;

    SelectQueryInfo getModifiedQueryInfo(const ContextMutablePtr & modified_context,
        const StorageWithLockAndName & storage_with_lock_and_name,
        const StorageSnapshotPtr & storage_snapshot,
        const Names & required_column_names,
        Names & column_names_as_aliases,
        bool & is_smallest_column_requested,
        Aliases & aliases,
        bool cast_drifted_columns,
        const NameSet & child_dependency_names) const;

    /// An object of this helper class is created
    ///  when processing a Merge table data source (subordinary table)
    ///  that has row policies
    ///  to guarantee that these row policies are applied
    class RowPolicyData
    {
    public:
        RowPolicyData(RowPolicyFilterPtr, StorageMetadataPtr, ContextPtr);

        /// Add to data stream columns that are needed only for row policies
        ///  SELECT x from T  if  T has row policy  y=42
        ///  required y in data pipeline
        void extendNames(Names &) const;

        /// The columns of the source table that the row policy reads.
        [[nodiscard]] Names getRequiredColumnsNames() const;

        /// Use storage facilities to filter data
        ///  optimization
        ///  does not guarantee accuracy, but reduces number of rows
        void addStorageFilter(SourceStepWithFilter *) const;

        /// Create explicit filter transform to exclude
        /// rows that are not conform to row level policy
        void addFilterTransform(QueryPlan &, ContextPtr) const;

        /// The policy AND-ed with `forwarded`, as the row-level filter of the `storage` read; null if it cannot evaluate it.
        [[nodiscard]] FilterDAGInfoPtr makeRowLevelFilter(const IStorage & storage, const FilterDAGInfoPtr & forwarded, ContextPtr) const;

        void addCreatingSetsStep(QueryPlan &, ContextPtr) const;

    private:
        std::string filter_column_name; // complex filter, may contain logic operations
        ActionsDAG actions_dag;
        ExpressionActionsPtr filter_actions;
        StorageMetadataPtr storage_metadata_snapshot;
        /// The policy predicate's IN-subqueries, which stay unbuilt until a set-building step is planted.
        std::vector<FutureSetFromSubqueryPtr> subquery_sets;
    };

    using RowPolicyDataOpt = std::optional<RowPolicyData>;

    struct ChildPlan
    {
        QueryPlan plan;
        QueryProcessingStage::Enum stage;
        /// Set for a child aggregated by keys of other types than the `Merge` table.
        bool forget_aggregation_buckets = false;
        /// Set when the child's plan applies the child's row policy itself (interpreter plan, or the read's row-level filter).
        bool applies_row_policy = false;
        /// The child's own record of the objects of the initiator it resolved, see `getChildPlanOptimizationSettings`.
        std::shared_ptr<const DistributedPlanLocalObject> distributed_plan_local_object = nullptr;
    };

    /// Answer of `getExpandableReads`, unset until it is asked for. The parallel-replicas pass asks first
    /// whether the query would be distributed and then again when it expands, and the child plans it
    /// inspects do not change in between. Assumes the same predicate on every call, which the single
    /// caller satisfies.
    std::optional<std::vector<StorageID>> expandable_reads;

    /// The uncached computation behind `getExpandableReads` and `mayBeExpandedForParallelReplicas`.
    std::vector<StorageID> computeExpandableReads(const std::function<bool(const ReadFromMergeTree &)> & can_ship_read);

    /// Store read plan for each child table.
    /// It's needed to guarantee lifetime for child steps to be the same as for this step (mainly for EXPLAIN PIPELINE).
    std::optional<std::vector<ChildPlan>> child_plans;

    /// Store filters pushed down from query plan optimization. Filters are added on top of child plans.
    std::vector<FilterDAGInfo> pushed_down_filters;

    std::vector<ChildPlan> createChildrenPlans(SelectQueryInfo & query_info_) const;

    void filterTablesAndCreateChildrenPlans();

    ChildPlan createPlanForTable(
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        QueryProcessingStage::Enum processed_stage,
        UInt64 max_block_size,
        const StorageWithLockAndName & storage_with_lock,
        const Names & real_column_names_read_from_the_source_table,
        bool & is_smallest_column_requested,
        const RowPolicyDataOpt & row_policy_data_opt,
        ContextMutablePtr modified_context,
        size_t streams_num) const;

    QueryPipelineBuilderPtr buildPipeline(
        ChildPlan & child,
        QueryProcessingStage::Enum processed_stage) const;

    static void convertAndFilterSourceStream(
        const Block & header,
        const SelectQueryInfo & outer_query_info,
        SelectQueryInfo & modified_query_info,
        const StorageSnapshotPtr & snapshot,
        const ColumnsDescription & merge_columns,
        const Aliases & aliases,
        const RowPolicyDataOpt & row_policy_data_opt,
        ContextPtr context,
        ChildPlan & child,
        bool is_smallest_column_requested,
        const Names & column_names_read,
        QueryProcessingStage::Enum processed_stage);

    [[nodiscard]] StorageMerge::StorageListWithLocks getSelectedTables(
        ContextPtr query_context) const;

    /// The metadata snapshot of a child table to read with. It may refresh the metadata of a data lake child, which can be slow.
    [[nodiscard]] StorageMetadataPtr getChildMetadataSnapshot(const StoragePtr & storage, const ContextPtr & query_context) const;
};

}
