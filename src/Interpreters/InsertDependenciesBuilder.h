#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <Interpreters/InsertStartGates.h>
#include <Core/Names.h>
#include <Interpreters/QueryViewsLog.h>
#include <Parsers/StorageID.h>
#include <Interpreters/StorageIDMaybeEmpty.h>
#include <QueryPipeline/Chain.h>
#include <Storages/IStorageWriteSession.h>
#include <Storages/StorageSnapshot.h>

#include <Common/Logger.h>

#include <exception>
#include <memory>
#include <unordered_map>
#include <vector>

class InsertDependenciesSnapshot_TargetSharedByTwoViewsKeepsFirstSnapshot_Test;

namespace DB
{

class ThreadGroup;
using ThreadGroupPtr = std::shared_ptr<ThreadGroup>;

class IStorage;
using StoragePtr = std::shared_ptr<IStorage>;

class IQuerySnapshotStore;
using QuerySnapshotStorePtr = std::shared_ptr<IQuerySnapshotStore>;

struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

class ViewErrorsRegistry;
using ViewErrorsRegistryPtr = std::shared_ptr<ViewErrorsRegistry>;

class DeduplicationInfo;

struct Settings;

class InsertDependenciesBuilder : public std::enable_shared_from_this<InsertDependenciesBuilder>
{
private:
    friend class ViewErrorsRegistry;
    /// White-box unit test: a node observed on several paths must keep its first metadata snapshot.
    friend class ::InsertDependenciesSnapshot_TargetSharedByTwoViewsKeepsFirstSnapshot_Test;

    /// We cannot use std::set, because operator< is inconsistent with operator==
    /// for StorageId and StorageIDPrivate.
    /// Take a look at the detailed comment in StorageID::operator==.
    using StorageIDSet
        = std::unordered_set<StorageIDMaybeEmpty, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;

    class DependencyPath
    {
    private:
        std::vector<StorageIDMaybeEmpty> path;
        StorageIDSet visited;

    public:
        void pushBack(StorageIDMaybeEmpty id);
        void popBack();

        [[nodiscard]] [[maybe_unused]] bool empty() const { return path.empty(); }
        [[nodiscard]] const StorageIDMaybeEmpty & back() const { return path.back(); }
        [[nodiscard]] const StorageIDMaybeEmpty & current() const { return back(); }
        [[nodiscard]] StorageIDMaybeEmpty parent(size_t inheritance) const;
        [[nodiscard]] String debugInfo() const;
    };

    using MapIdManyId = std::unordered_map<
        StorageIDMaybeEmpty,
        std::vector<StorageID>,
        StorageID::DatabaseAndTableNameHash,
        StorageID::DatabaseAndTableNameEqual>;
    using MapIdId = std::
        unordered_map<StorageIDMaybeEmpty, StorageIDMaybeEmpty, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;
    using MapIdStorage
        = std::unordered_map<StorageIDMaybeEmpty, StoragePtr, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;
    using MapIdMetadata = std::
        unordered_map<StorageIDMaybeEmpty, StorageMetadataPtr, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;

    using MapIdAST
        = std::unordered_map<StorageIDMaybeEmpty, ASTPtr, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;
    using MapIdLock = std::
        unordered_map<StorageIDMaybeEmpty, TableLockHolder, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;
    using MapIdContext
        = std::unordered_map<StorageIDMaybeEmpty, ContextPtr, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;
    using MapIdBlock
        = std::unordered_map<StorageIDMaybeEmpty, SharedHeader, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;
    using MapIdThreadGroup = std::
        unordered_map<StorageIDMaybeEmpty, ThreadGroupPtr, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;
    using MapIdWriteSession = std::unordered_map<
        StorageIDMaybeEmpty,
        StorageWriteSessionPtr,
        StorageID::DatabaseAndTableNameHash,
        StorageID::DatabaseAndTableNameEqual>;
    using MapIdViewType = std::unordered_map<
        StorageIDMaybeEmpty,
        QueryViewsLogElement::ViewType,
        StorageID::DatabaseAndTableNameHash,
        StorageID::DatabaseAndTableNameEqual>;

public:
    using ConstPtr = std::shared_ptr<const InsertDependenciesBuilder>;

    template <class... Args>
    static ConstPtr create(Args &&... args)
    {
        struct MakeSharedEnabler : public InsertDependenciesBuilder
        {
            explicit MakeSharedEnabler(Args &&... args)
                : InsertDependenciesBuilder(std::forward<Args>(args)...)
            {
            }
        };
        return std::make_shared<const MakeSharedEnabler>(std::forward<Args>(args)...);
    }

    /// If `returning_output` is not null, a copy of the data written into the destination table
    /// (after the conversion to the table structure with the defaults filled, before the sink) is sent
    /// from every stream into a processor, which is returned in `returning_output`.
    /// Its single output port is not connected. It is used for `INSERT ... RETURNING`.
    VectorWithMemoryTracking<Chain> createChainWithDependenciesForAllStreams(ProcessorPtr * returning_output = nullptr) const;

    Chain createChainWithDependencies(InputPort * returning_input = nullptr) const;
    Chain createChainForDeduplicationRetry(const DeduplicationInfo & info, const std::string & partition_id) const;
    bool isViewsInvolved() const;

    /// Whether the dependent-view branches of this non-parallel quorum insert must be pushed
    /// sequentially: two of them converge on one `ReplicatedMergeTree` table (racing two in-flight
    /// quorum parts of one query against each other), or a hidden write target makes such a
    /// convergence impossible to rule out. See `computeQuorumStreamRequirements`.
    bool quorumRequiresSequentialViews() const { return quorum_sequential_views; }

    /// Returns true if no direct dependent view reads `virtual_column` of the source table. Then the views get the block without it.
    /// Call it before the pipeline runs.
    bool trySkipVirtualColumn(const String & virtual_column) const;

    void logQueryView(StorageID view_id, std::exception_ptr exception, bool before_start = false) const;
    StorageIDMaybeEmpty getRootViewID() const { return root_view; }
    /// The metadata of the destination table the chains are built with.
    StorageMetadataPtr getDestinationMetadata() const { return metadata_snapshots.at(init_table_id); }
    bool destinationSharesNestedOffsets() const;

    const auto & getSquashingProcessors() const { return squashing_processors; }

    size_t getSinkStreamSize() const
    {
        return sink_stream_size;
    }

    /// The sink for the output of all the chains: commits the insert when they have finished, a table before its dependent views.
    /// Call it after all the chains are created: it commits the sessions of their sinks.
    ProcessorPtr createCommitSink(SharedHeader header) const;

    /// Whether a synchronous insert into `storage` would actually deduplicate blocks, i.e. some sink
    /// consults the deduplication block ids. For MergeTree-family engines this mirrors how
    /// `MergeTreeSink` / `ReplicatedMergeTreeSink` compute their own `deduplicate` flag (an enabled
    /// deduplication window); for storages that forward the write into another table
    /// (`MaterializedView`, `Alias`, proxies) the target is followed, and for storages whose ultimate
    /// target is not cheaply known (`Distributed`, `Buffer`) the probe fails closed. It is used to
    /// decide whether the parallel write fan-out is safe: a per-branch block-number collision only
    /// drops rows when some sink actually deduplicates.
    static bool storageDeduplicatesBlocksOnInsert(const StoragePtr & storage, size_t depth = 0);

    /// Whether writing into `storage` forwards the data through a nested `INSERT` that stamps the
    /// deduplication info from scratch (`Distributed`, `Buffer`, or a forwarding chain ending in one).
    /// Such nested inserts restart the source block numbering per sink branch even when this query
    /// stamps the numbers globally before the fan-out, so the fan-out may produce colliding
    /// deduplication ids for identical blocks regardless of `use_strict_insert_block_limits`. An
    /// `Alias` is looked through instead: its nested `INSERT` (`AliasSink`) runs in this query's
    /// context, receives the chunk's deduplication info intact, and does not restamp a chunk that has
    /// already visited a view, so a globally stamped numbering survives the hop - only a per-branch
    /// numbering (`use_strict_insert_block_limits`), which the callers guard separately, is hazardous
    /// there.
    static bool storageRebuildsDeduplicationIdsOnInsert(const StoragePtr & storage, size_t depth = 0);

    /// Whether inserting into a forwarding `storage` (one for which `storageRebuildsDeduplicationIdsOnInsert`
    /// is true) reaches a table that has a dependent materialized view. The forwarded-to table's dependency
    /// graph lives behind the nested `INSERT` the forwarding sink runs and is invisible to the outer
    /// `InsertDependenciesBuilder` (which only expands the dependencies of the immediate target). When the
    /// parallel write fan-out runs one such nested `INSERT` per branch, each restarts the deduplication
    /// numbering from zero, so identical blocks on different branches collide on any deduplicating dependent
    /// materialized view and rows are silently dropped. This resolves the forwarding chain to the concrete
    /// local target and reports whether it has any dependent view; it fails closed (returns true) when the
    /// ultimate target is not cheaply known here (`Distributed`, `Buffer`, unresolvable, or too deep).
    static bool forwardedInsertReachesDependentView(const StoragePtr & storage, ContextPtr context, size_t depth = 0);

    /// Whether inserting into `storage` can reach a dependent materialized view that is *hidden* from
    /// `collectAllDependencies`. An `Alias` executes a full nested `INSERT` into its target per sink
    /// (`AliasSink`), so the target's dependent-view graph is expanded only inside that nested `INSERT`
    /// at execution time - the outer builder never sees it. A strict insert's per-branch source block
    /// number survives that hop (the chunk has already visited a view, so the nested `INSERT` preserves
    /// its deduplication info instead of restamping it), and a deduplicating view target behind the hop
    /// then sees colliding view-level ids for identical blocks on different branches. Unlike
    /// `forwardedInsertReachesDependentView`, a concrete local target reports false here: its dependent
    /// views are visible to `collectAllDependencies` and are checked directly by the hazard scan. It
    /// fails closed (returns true) when the ultimate target is not cheaply known here (`Distributed`,
    /// `Buffer`, unresolvable, or too deep). Besides the strict-mode deduplication hazard, hidden
    /// views also make the write fan-out bypass `parallel_view_processing = 0` (each branch's nested
    /// `INSERT` pushes the hidden views concurrently), so `InterpreterInsertQuery` also keeps the
    /// insert single-stream when this probe reports true and that setting is disabled.
    static bool forwardedInsertHidesDependentView(const StoragePtr & storage, ContextPtr context, size_t depth = 0);

    /// Whether `storage` is a `Buffer` whose writes cannot be affected by the parallel write fan-out of
    /// an `INSERT` into it. Every block a `BufferSink` writes directly, and every flush, is written by its
    /// own nested `INSERT` into the destination, which numbers its source blocks from zero, so the number
    /// of sink streams does not change which deduplication ids those writes produce; and the fan-out can
    /// only push dependent views concurrently if the destination has any. This is true only when the
    /// destination resolves to a `MergeTree`-family table that never deduplicates and has no dependent
    /// views at all - then neither the deduplication guard nor `parallel_view_processing = 0` has anything
    /// to protect, and `max_insert_threads` keeps applying. Anything else fails closed (returns false).
    /// The deduplication and hidden-view probes above treat such a `Buffer` as a plain sink, so this also
    /// applies when it is reached through a forwarding hop (`Alias`, a materialized view `TO` it).
    static bool bufferWriteIsInsensitiveToFanOut(const StoragePtr & storage);

    /// Whether `storage` is a `Distributed` table whose writes cannot be affected by the parallel write
    /// fan-out of an `INSERT` into it, like `bufferWriteIsInsensitiveToFanOut` for a `Buffer`. Every
    /// `DistributedSink` writes into the tables on the shards through its own nested `INSERT`s, which
    /// number their source blocks from zero, so this is only true when nothing is sent to a remote server -
    /// every shard is local and has no remote replicas, and `prefer_localhost_replica` is enabled - and the
    /// local table resolves to a `MergeTree`-family table that never deduplicates and has no dependent
    /// views at all. Anything else fails closed (returns false).
    static bool distributedWriteIsInsensitiveToFanOut(const StoragePtr & storage, ContextPtr context);

    /// Whether `storage` has a dependent materialized view which the nested `INSERT` will execute.
    /// This mirrors the pruning done by `collectAllDependencies` for unavailable views, dropped
    /// targets, stale dependency entries, and errors ignored by `materialized_views_ignore_errors`.
    static bool hasExecutableDependentView(const StoragePtr & storage, ContextPtr context);

    /// Whether the INSERT is a non-parallel quorum insert (`insert_quorum >= 2` or `'auto'`, with
    /// `insert_quorum_parallel = 0`). Such an insert permits a single in-flight quorum part per table:
    /// every `ReplicatedMergeTreeSink` checks in `onStart` that the quorum of all previous writes is
    /// already satisfied (`checkQuorumPrecondition`) and throws `UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE`
    /// otherwise. Concurrent sibling sinks of the same query - the write fan-out to
    /// `max_insert_threads` sink chains as well as the branches of dependent materialized views
    /// converging on one target table - would race against the not-yet-satisfied quorum node of the
    /// part committed by a sibling, so such an insert must keep a single sink stream and push its
    /// dependent views sequentially (a sequential sink blocks in `commitPart` until the quorum of its
    /// part is satisfied, so the next sink starts with the quorum node already gone).
    ///
    /// The settings alone do not tell whether a given insert can actually violate that contract: only
    /// writes reaching a `ReplicatedMergeTree` table are quorum writes, and only two of them racing on
    /// the *same* table conflict. `computeQuorumStreamRequirements` derives the two serialization
    /// requirements from the collected sink graph, so a global quorum profile does not cost the write
    /// fan-out of inserts that never reach a replicated table, nor the view parallelism of branches
    /// that write to distinct replicated tables.
    static bool isSequentialQuorumInsert(const Settings & settings);

    /// Whether an insert into `storage` may create a part in a `ReplicatedMergeTree` table: the storage
    /// is one (directly or behind a `MaterializedView` / proxy target chain), or it forwards the write
    /// through a nested `INSERT` whose destination graph is not visible here (a `Distributed` shard, a
    /// `Buffer` flush, a `WindowView` inner table) - in which case the probe fails closed (returns true),
    /// like it does when a target cannot be resolved or the chain is too deep. An `Alias` target is known
    /// locally, so the probe follows it and its hidden dependent-view graph precisely.
    bool storageMayWriteToReplicatedTable(const StoragePtr & storage, size_t depth = 0) const;
    static bool storageMayWriteToReplicatedTable(const StoragePtr & storage, ContextPtr context, size_t depth = 0);

    /// Whether a dependent-view graph hidden behind an `Alias` may write to a `ReplicatedMergeTree`.
    /// It fails closed when a view or its target cannot be resolved.
    bool dependentViewMayWriteToReplicatedTable(const StoragePtr & storage, size_t depth = 0) const;
    static bool dependentViewMayWriteToReplicatedTable(const StoragePtr & storage, ContextPtr context, size_t depth = 0);

    /// Whether a write into `storage` arriving with `context` may create a part of a non-parallel quorum
    /// insert (see `isSequentialQuorumInsert`). The quorum settings are not necessarily those of `context`
    /// for every write it leads to: a materialized view writes into its target with the context of its
    /// `SQL SECURITY` definer, whose profile may enable the quorum. So for a `context` that is not a
    /// non-parallel quorum insert itself, the writes hidden behind `storage` - the nested `INSERT`s of an
    /// `Alias`, a `Buffer`, a `TimeSeries`, the local shard of a `Distributed`, and the dependent views
    /// these nested `INSERT`s expand - are followed with the contexts they run with. Otherwise it is
    /// `storageMayWriteToReplicatedTable`, which fails closed.
    static bool mayCreateSequentialQuorumPart(const StoragePtr & storage, ContextPtr context, size_t depth = 0);

    /// The same for the dependent materialized views of `storage` which a nested `INSERT` into it running
    /// with `context` expands, each with its own `SQL SECURITY` context.
    static bool dependentViewMayCreateSequentialQuorumPart(const StoragePtr & storage, ContextPtr context, size_t depth = 0);

    /// Whether a quorum writer reached through `storage` cannot be tied to a concrete target in
    /// `computeQuorumStreamRequirements`. Unlike other forwarding storages, an `Alias` can be
    /// resolved locally, so a direct alias to a replicated table is not hidden.
    bool storageHidesQuorumWriteTarget(const StoragePtr & storage, size_t depth = 0) const;

    /// Returns the key of the quorum state the physical target of a visible forwarding chain writes to,
    /// so two `Alias` branches resolving to the same replicated table still participate in the same
    /// convergence check. For a `ReplicatedMergeTree` it is the Keeper cluster and the replication path:
    /// the quorum status node is shared by all the replicas of a table, so two local tables that are
    /// replicas of each other converge on the same quorum state even though their names differ.
    String getVisibleQuorumWriteTargetKey(const StoragePtr & storage) const;

    /// Whether the physical write target behind `storage` is hidden from this builder: the write is
    /// forwarded through a nested `INSERT` (an `Alias`, a `Distributed` shard, a `Buffer` flush, a
    /// `WindowView` inner table), or a `MaterializedView` / proxy target chain cannot be resolved. Two
    /// branches whose targets are hidden cannot be proven to write to distinct tables, so quorum
    /// convergence checks fail closed on them.
    static bool storageHidesWriteTarget(const StoragePtr & storage, size_t depth = 0);

    /// Whether inserting into `storage` reaches a `Buffer` or a `Distributed`, whose final write runs in a
    /// context other than this query's, so this query's deduplication settings (`deduplicate_insert` /
    /// `insert_deduplicate` / `deduplicate_blocks_in_dependent_materialized_views`) never govern it.
    /// A `Buffer` flushes its accumulated data to the destination through a nested `INSERT` built from the
    /// buffer's *own* context (`StorageBuffer::writeBlockToDestination` copies the buffer's context, not
    /// this query's). A `Distributed` forwards the write to a remote shard whose table is not cheaply known
    /// here and may itself be (or forward to) such a `Buffer`, which would then flush in its own context.
    /// Disabling deduplication for this `INSERT` therefore does not make a parallel write fan-out safe: the
    /// downstream flush can still deduplicate on its destination with the source block numbering restarted
    /// per branch. The forwarding chain (`Alias`, `MaterializedView`, proxies) is followed - those sinks
    /// keep running in this query's context, so it is only a `Buffer` or a `Distributed` at the end of the
    /// chain that switches context; it fails closed (returns true) when a forwarded-to target cannot be
    /// resolved or the chain is too deep.
    static bool storageForwardsInsertToSeparateContext(const StoragePtr & storage, size_t depth = 0);

    /// Whether inserting into `storage` can reach - through a dependent-view graph *hidden* behind an
    /// `Alias` hop - a materialized view whose write forwards into a separate context (a `Buffer` or a
    /// `Distributed`, see `storageForwardsInsertToSeparateContext`). The hidden graph is expanded only
    /// inside the nested `INSERT` each `AliasSink` runs, so neither `collectAllDependencies` nor the
    /// per-entry hazard scan sees it. A parallel write fan-out then runs one such nested `INSERT` per
    /// branch; the separate-context sink at the end of the hidden chain (`BufferSink` /
    /// `DistributedSink`) drops the carried deduplication info and its downstream write restamps the
    /// source block numbering from scratch, per branch - so identical blocks on different branches can
    /// collide on the final deduplicating destination and rows are silently dropped, regardless of this
    /// query's deduplication settings (they do not reach the separate-context write). It fails closed
    /// (returns true) when a hop of the chain cannot be resolved or the chain is too deep.
    static bool forwardedInsertHidesDependentViewForwardingToSeparateContext(
        const StoragePtr & storage, ContextPtr context, size_t depth = 0);

    /// Whether the dependent-view graph of `storage` itself (not hidden behind a forwarding hop)
    /// contains a materialized view whose write forwards into a separate context, at any depth -
    /// including further view chains and view graphs hidden behind `Alias` targets. Helper for
    /// `forwardedInsertHidesDependentViewForwardingToSeparateContext`; fails closed (returns true)
    /// when a view or its target cannot be resolved or the graph is too deep.
    static bool dependentViewForwardsInsertToSeparateContext(
        const StoragePtr & storage, ContextPtr context, size_t depth = 0);

    /// Whether inserting into `storage` can reach - through a dependent-view graph *hidden* behind an
    /// `Alias` hop - a destination that requires a single stream for this input. Each `AliasSink` of a write
    /// fan-out runs its own nested `INSERT` into the target, and keeping every nested `INSERT`
    /// single-stream does not order the concurrent nested inserts against one another, so the outer
    /// insert must stay single-stream itself. It fails closed (returns true) when a hop of the chain,
    /// a dependent view or its target cannot be resolved, or the chain is too deep.
    static bool forwardedInsertHidesSerialDestination(
        const StoragePtr & storage, ContextPtr context, bool preserve_input_order, size_t depth = 0);

    /// Whether a nested `INSERT` into `storage` can reach a destination that requires serial writes,
    /// or ordered writes when `preserve_input_order` is true: `storage` itself, its dependent views, and the
    /// tables reached through `Alias`, `MaterializedView` and proxy hops. Helper for
    /// `forwardedInsertHidesSerialDestination`; fails closed like it.
    static bool insertReachesSerialDestination(
        const StoragePtr & storage, ContextPtr context, bool preserve_input_order, size_t depth = 0);

    size_t getViewProcessingNumThreads() const;


protected:
    InsertDependenciesBuilder(
        StoragePtr table,
        ASTPtr query,
        SharedHeader insert_header,
        bool async_insert_,
        bool skip_destination_table_,
        size_t max_insert_threads,
        ContextPtr context,
        InsertStartGatesPtr insert_start_gates_ = nullptr,
        bool preserve_input_order = true,
        QuerySnapshotStorePtr query_snapshot_store_ = nullptr);

private:
    bool isView(const StorageIDMaybeEmpty & id) const;

    std::pair<ContextPtr, ContextPtr> createSelectInsertContext(const DependencyPath & path);
    bool observePath(const DependencyPath & path);
    String debugTree() const;
    String debugPath(const DependencyPath & path) const;
    void collectAllDependencies();

    /// Derives `quorum_single_stream` and `quorum_sequential_views` from the sink graph collected by
    /// `collectAllDependencies` and the contexts of its branches (see `isSequentialQuorumInsert`).
    void computeQuorumStreamRequirements();

    Chain createPreSink(const StorageIDMaybeEmpty & view_id) const;
    Chain createSelect(const StorageIDMaybeEmpty & view_id) const;
    Chain createSink(const StorageIDMaybeEmpty & view_id) const;
    Chain createSinkImpl(const StorageIDMaybeEmpty & view_id) const;
    Chain createPostSink(const StorageIDMaybeEmpty & view_id) const;

    /// The session of the destination table (by `root_view`) or of the target of a view, begun on the first call.
    StorageWriteSessionPtr getWriteSession(const StorageIDMaybeEmpty & view_id) const;

    Chain createRetry(const std::vector<StorageIDMaybeEmpty> & path, StorageIDMaybeEmpty start_from, const std::string & partition) const;

    static QueryViewsLogElement::ViewStatus getQueryViewStatus(const std::exception_ptr & exception, bool before_start);

    String getViewQueryForLog(const StorageID & view_id) const;

    StorageIDMaybeEmpty init_table_id;
    StoragePtr init_storage;
    ASTPtr init_query;
    SharedHeader init_header;
    ContextPtr init_context;

    bool async_insert = false;
    bool skip_destination_table = false;
    /// Graph-derived quorum serialization requirements, see `computeQuorumStreamRequirements`.
    bool quorum_single_stream = false;
    bool quorum_sequential_views = false;

    QuerySnapshotStorePtr query_snapshot_store;
    size_t sink_stream_size = 1;
    /// The sessions of the tables this insert has sinks for, see `getWriteSession`.
    mutable MapIdWriteSession write_sessions;
    /// The tables with `locksTableUntilSinkFinishes` this insert already has a sink for.
    mutable StorageIDSet tables_with_locking_sink;

    /// When the insertion is made into a materialized view, the root_view is the view itself and dependent_views contains its inner table.
    /// When the insertion is made into a regular table (it is init_table_id), the root_view is {} / StorageID::createEmpty() and dependent_views contains init_table_id.
    StorageIDMaybeEmpty root_view;

    MapIdManyId dependent_views;
    MapIdId inner_tables;
    MapIdId source_tables;
    MapIdStorage storages;
    MapIdViewType view_types;
    MapIdLock storage_locks;
    MapIdMetadata metadata_snapshots;
    MapIdAST select_queries;
    MapIdContext insert_contexts;
    MapIdContext select_contexts;
    MapIdBlock input_headers;
    MapIdBlock output_headers;
    MapIdThreadGroup thread_groups;
    /// The gates of this query's destination tables, shared by the sinks of all the parallel streams
    /// writing into them - including the sinks a forwarding destination (an `Alias`) creates inside
    /// its nested INSERT, which receives this registry instead of creating its own.
    InsertStartGatesPtr insert_start_gates;

    using SquashingProcessorsMap = std::unordered_map<
        StorageIDMaybeEmpty,
        std::vector<Processors::const_iterator>,
        StorageID::DatabaseAndTableNameHash,
        StorageID::DatabaseAndTableNameEqual>;

    mutable SquashingProcessorsMap squashing_processors;

    const std::shared_ptr<NameSet> skipped_virtual_columns = std::make_shared<NameSet>();

    ViewErrorsRegistryPtr views_error_registry;

    LoggerPtr logger;

public:
    // expose settings value into public
    bool deduplicate_blocks = false;
    bool deduplicate_blocks_in_dependent_materialized_views = false;
    bool insert_null_as_default = false;
    bool materialized_views_ignore_errors = false;
    bool squash_parallel_inserts = false;
    bool ignore_materialized_views_with_dropped_target_table = false;
};

}
