#pragma once

#include <QueryPipeline/BlockIO.h>
#include <IO/ReadBuffer.h>
#include <Interpreters/IInterpreter.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/TableLockHolder.h>
#include <QueryPipeline/QueryPipeline.h>

namespace DB
{

class Chain;
class ReadBuffer;
class InsertDependenciesBuilder;

class ParallelReplicasReadingCoordinator;
using ParallelReplicasReadingCoordinatorPtr = std::shared_ptr<ParallelReplicasReadingCoordinator>;

class IQuerySnapshotStore;
using QuerySnapshotStorePtr = std::shared_ptr<IQuerySnapshotStore>;

class IQuerySnapshotParticipant;
using QuerySnapshotParticipantPtr = std::shared_ptr<IQuerySnapshotParticipant>;

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;

/** Interprets the INSERT query.
  */
class InterpreterInsertQuery : public IInterpreter, WithMutableContext
{
public:
    InterpreterInsertQuery(
        const ASTPtr & query_ptr_,
        ContextMutablePtr context_,
        bool allow_materialized_,
        bool no_squash_,
        bool no_destination,
        bool async_insert_,
        bool is_initial_insert_ = false,
        bool positional_arguments_already_resolved_ = false,
        QuerySnapshotStorePtr query_snapshot_store_ = nullptr,
        QuerySnapshotParticipantPtr query_snapshot_participant_ = nullptr,
        bool is_secondary_query_root_ = false);

    /** Prepare a request for execution. Return block streams
      * - the stream into which you can write data to execute the query, if INSERT;
      * - the stream from which you can read the result of the query, if SELECT and similar;
      * Or nothing if the request INSERT SELECT (self-sufficient query - does not accept the input data, does not return the result).
      */
    BlockIO execute() override;

    [[nodiscard]] StorageID getDatabaseTable() const;

    static void extendQueryLogElemImpl(QueryLogElement & elem, ContextPtr context_);

    void extendQueryLogElemImpl(QueryLogElement & elem, const ASTPtr & ast, ContextPtr context_) const override;

    StoragePtr getTable(ASTInsertQuery & query);

    static Block getSampleBlock(
        const ASTInsertQuery & query,
        const StoragePtr & table,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context_,
        bool no_destination = false,
        bool allow_materialized = false);

    /// Calls `IStorage::checkInsertIsAllowed` before the columns of the insert are expanded by `getSampleBlock`.
    /// If `check_insert_grant` is set and the user cannot insert into any column of the table that the insert can write into
    /// (`MATERIALIZED` columns count only with `allow_materialized`), throws `ACCESS_DENIED` for the table itself instead,
    /// so that neither the storage check nor the column expansion names what the table hides (e.g. the target of an `Alias`
    /// table and its columns). If the user can insert only into some of the columns, the storage check is not done, so that
    /// it runs after the exact columns of the insert are checked. Returns whether the storage check was done.
    static bool checkStorageInsertAccessBeforeColumnExpansion(
        const ASTInsertQuery & query,
        const StoragePtr & table,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context_,
        bool check_insert_grant,
        bool allow_materialized);

    [[nodiscard]] bool supportsTransactions() const override { return true; }

    /// Skip the target-table `INSERT` access check for this query. Used only for the internal populate of
    /// `CREATE TABLE ... AS SELECT` published via `doCreateOrReplaceTable`: the target is a random
    /// `_tmp_replace_*` name that the user neither holds nor needs `INSERT` on, and the final-name `INSERT`
    /// privilege is verified up front by the caller. The source `SELECT` access is still checked as the user.
    /// Never set this for a user-visible target table.
    void setSkipTargetInsertAccessCheck(bool skip) { skip_target_insert_access_check = skip; }

    /// See `InsertDependenciesBuilder::trySkipVirtualColumn`. For an insert with `no_destination`, after `execute`.
    [[nodiscard]] bool trySkipVirtualColumn(const String & virtual_column) const;

    /// The pipeline is built only to be printed by `EXPLAIN PIPELINE` and is not executed.
    void setExplainOnly(bool value) { explain_only = value; }

    static bool shouldAddSquashingForStorage(const StoragePtr & table, ContextPtr context);

    static void setInsertContextValues(ContextMutablePtr context_, const ASTInsertQuery & insert_query, const StoragePtr & table);

    /// Convert SELECT output to the insert schema, without attaching the write sink.
    static Block convertSelectToInsertSchema(
        QueryPipelineBuilder & pipeline,
        const ASTInsertQuery & query,
        const StoragePtr & table,
        const ContextPtr & context_,
        bool no_destination,
        bool allow_materialized);

    /// For `insert_null_as_default`: makes Nullable the columns of `query_sample_block` that are filled from a Nullable
    /// column of `input_columns` (by position), so that their NULLs take the defaults. Returns which columns it changed.
    static std::vector<bool> makeColumnsNullableForNullAsDefault(
        Block & query_sample_block, const ColumnsWithTypeAndName & input_columns, const ColumnsDescription & output_columns);

    /// Whether the analyzed query reads a subquery, including one the analysis folded into a constant or `__getScalar`.
    static bool hasSubqueryAfterAnalysis(const QueryTreeNodePtr & node);

    static bool queryHasOrderByAll(const ASTPtr & select);

    /// Adjust the SELECT context's block-size settings to match the INSERT granularity when the
    /// SELECT is "trivial" (no joins/subqueries). Shared between the sync and async INSERT paths.
    static void applyTrivialInsertSelectOptimization(ASTInsertQuery & query, bool prefer_large_blocks, size_t effective_max_insert_threads, ContextPtr & select_context);

    /// Builds a "push" pipeline (an unconnected input port feeding sinks completed with `EmptySink`)
    /// from an already-built `insert_dependencies`. Shared by a plain `INSERT` and by
    /// `AsyncInsertQueueTransform`'s synchronous fallback, so a lazily-started fallback reuses the
    /// exact sink construction of a plain insert instead of a second, divergent implementation.
    static QueryPipeline buildPushPipelineFromDependencies(
        std::shared_ptr<const InsertDependenciesBuilder> insert_dependencies,
        ContextPtr context_,
        const StoragePtr & table,
        size_t max_threads_,
        bool no_squash_,
        bool async_insert_,
        ProcessorPtr * returning_output = nullptr);

private:
    static Block getSampleBlock(
        const Names & names,
        const StoragePtr & table,
        const StorageMetadataPtr & metadata_snapshot,
        bool allow_virtuals,
        bool allow_materialized);

    LoggerPtr logger;
    ASTPtr query_ptr;
    const bool allow_materialized;
    bool no_squash = false;
    bool no_destination = false;
    const bool async_insert;
    /// True only for the user-initiated INSERT the factory builds; internal inserts stay synchronous.
    const bool is_initial_insert;
    /// See `SelectQueryOptions::positional_arguments_already_resolved`, applies to `query.select`.
    const bool positional_arguments_already_resolved;
    const QuerySnapshotStorePtr query_snapshot_store;
    const QuerySnapshotParticipantPtr query_snapshot_participant;
    /// See `SelectQueryOptions::is_secondary_query_root`, applies to `query.select`.
    const bool is_secondary_query_root;
    bool select_query_sorted = false;
    bool select_ignores_quota = false;
    bool returning_ignores_quota = false;
    bool skip_target_insert_access_check = false;

    size_t max_threads = 0;
    size_t max_insert_threads = 0;

    /// For INSERT ... RETURNING: the processor with the copy of the data written into the table,
    /// and the metadata of the table it has the structure of.
    ProcessorPtr returning_output;
    StorageMetadataPtr returning_metadata;
    /// The insert pushes to dependent materialized views sequentially (`parallel_view_processing = 0`),
    /// so the combined pipeline with the RETURNING query must not widen it.
    bool returning_insert_views_serial = false;
    bool explain_only = false;
    std::shared_ptr<const InsertDependenciesBuilder> streaming_insert_dependencies;
    void addReturning(ASTInsertQuery & query, const StoragePtr & table, BlockIO & res);

    /// `destination_lock` is moved into the async insert queue transform when that route is taken, so the
    /// transform can drop it as soon as the queue has the block; the caller is left with an empty holder.
    QueryPipeline buildInsertSelectPipeline(
        ASTInsertQuery & query, StoragePtr table, bool add_async_insert_queue_transform, TableLockHolder & destination_lock);
    QueryPipeline addInsertToSelectPipeline(
        ASTInsertQuery & query, StoragePtr table, QueryPipelineBuilder & pipeline_builder, bool add_async_insert_queue_transform,
        TableLockHolder * destination_lock);
    QueryPipeline buildInsertPipeline(ASTInsertQuery & query, StoragePtr table);

    std::optional<QueryPipeline> buildInsertSelectPipelineParallelReplicas(ASTInsertQuery & query, StoragePtr table);
    std::optional<std::pair<QueryPipeline, ClusterProxy::LocalPlanParallelReplicasInfo>>
    buildLocalInsertSelectPipelineForParallelReplicas(ASTInsertQuery & query, const StoragePtr & table, ContextPtr select_context);

    // if applicable, build pipeline for replicated MergeTree from cluster storage
    std::optional<QueryPipeline> distributedWriteIntoReplicatedMergeTreeOrDataLakeFromClusterStorage(
        const ASTInsertQuery & query, const ASTPtr & original_select, ContextPtr local_context);
};

}
