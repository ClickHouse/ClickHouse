#include <Processors/QueryPlan/Optimizations/optimizeUsePartAggregationCache.h>

#include <Processors/QueryPlan/Optimizations/projectionsCommon.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Interpreters/Cache/PartAggregationCache.h>
#include <Interpreters/Cache/PartAggregationCachePopulator.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/misc.h>
#include <DataTypes/IDataType.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/ColumnsDescription.h>
#include <Core/Names.h>
#include <Common/SipHash.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/Sources/PartAggregationCacheSource.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeSettings.h>

#include <Core/Settings.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_experimental_part_aggregation_cache;
    extern const SettingsBool enable_reads_from_part_aggregation_cache;
    extern const SettingsBool enable_writes_to_part_aggregation_cache;
    extern const SettingsUInt64 max_rows_to_read;
    extern const SettingsUInt64 max_bytes_to_read;
    extern const SettingsUInt64 max_rows_to_read_leaf;
    extern const SettingsUInt64 max_bytes_to_read_leaf;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_concurrent_queries;
}

namespace QueryPlanOptimizations
{

static QueryPlan::Node * findReadingStep(QueryPlan::Node & node)
{
    IQueryPlanStep * step = node.step.get();
    if (typeid_cast<ReadFromMergeTree *>(step))
        return &node;

    if (node.children.size() != 1)
        return nullptr;

    if (typeid_cast<ExpressionStep *>(step) || typeid_cast<FilterStep *>(step))
        return findReadingStep(*node.children.front());

    return nullptr;
}

/// True when `dag` (including lambda bodies) depends on data that is not represented in its hash.
/// `ActionsDAG::updateHash` does not hash the contents of an `IN` set: `ColumnSet` is a dummy column,
/// and a set built from a subquery or a `Set`/`Join` table can change while the query text stays the
/// same. `joinGet` and `dictGet` read external tables and dictionaries in the same way.
static bool dependsOnUnhashedExternalData(const ActionsDAG & dag)
{
    auto reads_external_data = [](const IFunctionBase & function)
    {
        const auto & name = function.getName();
        return functionIsInOrGlobalInOperator(name) || functionIsJoinGet(name) || functionIsDictGet(name);
    };

    for (const auto & node : dag.getNodes())
    {
        if (node.result_type && WhichDataType(node.result_type).isSet())
            return true;
        if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base && reads_external_data(*node.function_base))
            return true;
        if (ActionsDAG::hasUnsafeHiddenLambdaBody(node, reads_external_data))
            return true;
    }

    return false;
}

/// True when `dag` contains a lambda, either as a `FunctionCapture` node or folded into a constant.
/// `ActionsDAG::updateHash` hashes a lambda body only in build-independent mode, and the composed
/// node name that does carry the body text says nothing about the settings captured by the
/// functions inside it (e.g. how `CAST` parses with `cast_string_to_date_time_mode`). Two queries
/// with the same text under different settings would then share a cache key.
static bool hasLambda(const ActionsDAG & dag)
{
    for (const auto & node : dag.getNodes())
        if (node.result_type && WhichDataType(node.result_type).isFunction())
            return true;

    return false;
}

/// Collect all ExpressionStep/FilterStep actions between AggregatingStep and ReadFromMergeTree.
/// Returned in bottom-up order (ReadFromMergeTree → AggregatingStep).
/// The actions are built with the query's `ExpressionActionsSettings` (as `ExpressionStep` and
/// `FilterStep` do when building the pipeline), so the cache population evaluates them the same
/// way as the query itself: short-circuit evaluation, `max_temporary_columns` and the other limits apply.
static VectorWithMemoryTracking<IntermediateStepAction> collectIntermediateActions(QueryPlan::Node & node, const ExpressionActionsSettings & actions_settings)
{
    VectorWithMemoryTracking<IntermediateStepAction> actions;
    QueryPlan::Node * current = &node;

    while (current)
    {
        IQueryPlanStep * step = current->step.get();

        if (typeid_cast<ReadFromMergeTree *>(step))
            break;

        if (auto * expr = typeid_cast<ExpressionStep *>(step))
            actions.push_back({std::make_shared<ExpressionActions>(expr->getExpression().clone(), actions_settings), {}, false});
        else if (auto * filter = typeid_cast<FilterStep *>(step))
            actions.push_back({std::make_shared<ExpressionActions>(filter->getExpression().clone(), actions_settings),
                filter->getFilterColumnName(), filter->removesFilterColumn()});

        if (current->children.size() != 1)
            break;
        current = current->children.front();
    }

    std::reverse(actions.begin(), actions.end());
    return actions;
}

void optimizeUsePartAggregationCache(
    QueryPlan::Node & node,
    QueryPlan::Nodes & nodes,
    bool is_explain)
{
    /// `EXPLAIN` is intended to perform only static planning. This optimization can call
    /// `populatePartAggregationCache`, which reads part data and mutates the global cache while
    /// building the plan, so running it under `EXPLAIN` would scan table data and change the
    /// behavior of subsequent queries. Skip it entirely in that case.
    if (is_explain)
        return;

    auto * aggregating = typeid_cast<AggregatingStep *>(node.step.get());
    if (!aggregating)
        return;

    if (node.children.size() != 1)
        return;

    if (aggregating->isGroupingSets() || aggregating->inOrder())
        return;

    if (!aggregating->getFinal())
        return;

    if (!aggregating->canUseProjection())
        return;

    QueryPlan::Node * reading_node = findReadingStep(*node.children.front());
    if (!reading_node)
        return;

    auto * reading = typeid_cast<ReadFromMergeTree *>(reading_node->step.get());
    if (!reading)
        return;

    auto context = reading->getContext();
    if (!context)
        return;

    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::allow_experimental_part_aggregation_cache])
        return;

    auto cache = context->getPartAggregationCache();
    if (!cache)
        return;

    /// A cache configured with size 0 is disabled (`clickhouse-local` creates such a dummy cache,
    /// and a server can set `part_aggregation_cache.max_size_in_bytes = 0`). In that state every
    /// `set` is rejected, so running the optimization would read and aggregate each uncached part
    /// only to discard the result and produce no cache entries — doubling the work of an eligible
    /// `GROUP BY`. Skip the optimization entirely when the cache is disabled.
    if (!cache->isEnabled())
        return;

    /// Apply the same `ReadFromMergeTree` eligibility gates as aggregate projections. The
    /// populator reads raw per-part rows with `createMergeTreeSequentialSource` and therefore
    /// cannot preserve read semantics such as `FINAL`, `SAMPLE`, read-in-order, or pending
    /// mutations/patch parts. Caching under those modes would store pre-`FINAL` (or otherwise
    /// incomplete) aggregate states and return incorrect results. Parallel-replica reads need a
    /// stronger guard than this helper provides and are rejected separately below.
    if (!canUseProjectionForReadingStep(reading))
        return;

    /// `canUseProjectionForReadingStep` still permits parallel-replica reads when projection support
    /// is enabled (`parallel_replicas_support_projection`). Aggregate projections then rely on the
    /// initiator coordinating part assignment so each part is read by exactly one replica. This cache
    /// path does not preserve that contract: for a warm cache it builds a local
    /// `PartAggregationCacheSource` from every selected part on every replica (see below), so two
    /// replicas would each emit the cached state for the same part and the final merge would
    /// double-count `sum`/`count`. Reject parallel-replica reads (fail-closed).
    if (reading->isParallelReadingEnabled())
        return;

    /// Read limits (`max_rows_to_read`, `max_bytes_to_read`, and their `_leaf` variants) are enforced
    /// by the `ReadFromMergeTree` storage read over raw rows. This optimization replaces that read
    /// with `PartAggregationCacheSource`, which emits already-aggregated state rows, and the
    /// populator's own per-part reads do not feed these limits either. As a result an eligible
    /// `GROUP BY` over a part with more rows than `max_rows_to_read` would silently return a cached
    /// aggregate instead of throwing or honoring `read_overflow_mode`. Skip the optimization when any
    /// read limit is active (fail-closed).
    if (settings[Setting::max_rows_to_read] || settings[Setting::max_bytes_to_read]
        || settings[Setting::max_rows_to_read_leaf] || settings[Setting::max_bytes_to_read_leaf])
        return;

    /// Row-level security filters are not part of the cache key and are not applied by the
    /// populator, while the cache is global. Without this guard a query running under a
    /// permissive row policy could populate entries that a later query under a restrictive
    /// policy reuses, bypassing the policy. Reject such queries (fail-closed).
    if (reading->getRowLevelFilter())
        return;

    /// Masking policies are another user-specific read-time transformation (always disabled in
    /// non-Cloud builds). The normal reader applies them as synthetic `AlterConversions` (see
    /// `MergeTreeData::getAlterConversionsForPart`), while the populator reads each part with an
    /// empty `AlterConversions`, and the cache key is not partitioned by the effective
    /// masking-policy set. Without this guard the first masked query would cache aggregate states
    /// over raw, unmasked values, and queries run under different masking rules would alias to the
    /// same global entries — either way leaking unmasked data through aggregates. Reject such
    /// reads (fail-closed), same as the row-policy guard above and the sparsity optimization in
    /// `MergeTreeDataSelectExecutor`.
    if (reading->getMergeTreeData().hasEnabledMaskingPolicies(context))
        return;

    /// `canUseProjectionForReadingStep` rejects data mutations and patch parts, but not lightweight
    /// deletes or pending `ALTER` (data/metadata) mutations. The cache key is only `{table_id,
    /// part_name}`, and neither the lightweight delete mask version nor pending `ALTER` conversions
    /// are represented in it or applied by the populator (which builds an empty `AlterConversions`).
    /// An entry cached before such a mutation would be reused with a stale mask/schema. Reject these
    /// cases (fail-closed).
    auto mutations_snapshot = reading->getMutationsSnapshot();
    if (mutations_snapshot
        && (mutations_snapshot->hasLightweightDeletedMask()
            || mutations_snapshot->hasAlterMutations()
            || mutations_snapshot->hasMetadataMutations()))
        return;

    /// `UNIQUE KEY` tables carry a per-part delete bitmap that is versioned by `snapshot_csn` and can
    /// change without renaming the part (a later delete/update installs a newer bitmap for the same
    /// part name). The cache key is only `{query_hash, table_id, part_name}` and is not partitioned by
    /// that bitmap version, so an entry populated before a newer bitmap is installed would be reused
    /// and return rows that are deleted in the newer snapshot. The populator reads through
    /// `createMergeTreeSequentialSource(..., apply_deleted_mask = true)`, but that path only wires the
    /// lightweight-delete `_row_exists` filter, not the snapshot-sensitive `UNIQUE KEY` bitmap. The
    /// normal projection read path already fails closed on these tables (see
    /// `MergeTreeDataSelectExecutor`, which throws `NOT_IMPLEMENTED` for reads via projections), so
    /// reject them here too (fail-closed) until the cache key/invalidation is made snapshot-aware.
    if (reading->getStorageMetadata()->hasUniqueKey())
        return;

    /// Run the index analysis before capturing the parts. Without it `getParts` returns the
    /// prepared parts with ranges covering whole parts, so the populator would aggregate every mark
    /// instead of the ranges selected by the primary key, partition pruning and skip indexes. The
    /// analysis also applies read boundaries that are not visible in the prepared parts, such as the
    /// quorum block numbers of `select_sequential_consistency`, so skipping it could aggregate parts
    /// the normal read would exclude.
    if (!reading->getAnalyzedResult())
        reading->setAnalyzedResult(reading->selectRangesToRead());

    auto analyzed_result = reading->getAnalyzedResult();
    if (!analyzed_result)
        return;

    /// When all parts are cached the read step is removed from the plan, and when only some are, it
    /// reads only the uncached ones, so `ReadFromMergeTree::initializePipeline` cannot be relied on
    /// to enforce the admission checks of `AnalysisResult::checkLimits` for the whole read. The
    /// populator also reads the uncached parts before the pipeline is built.
    ///
    /// `max_concurrent_queries` needs a per-table holder that lives as long as the query executes,
    /// which this optimization cannot keep, so skip it in that case (fail-closed). Otherwise run the
    /// checks here on the full analysis, before any warmup: this throws `TOO_MANY_PARTITIONS` for a
    /// read over more than `max_partitions_to_read` partitions on both the cold and the warm path.
    {
        const auto data_settings = reading->getMergeTreeData().getSettings();
        if ((*data_settings)[MergeTreeSetting::max_concurrent_queries] > 0)
            return;

        auto query_id_holder = analyzed_result->checkLimits(*context, reading->getMergeTreeData(), *data_settings);
        chassert(!query_id_holder);
    }

    const auto & parts = analyzed_result->parts_with_ranges;
    if (parts.empty())
        return;

    const auto params = aggregating->makeAggregatorParams();

    /// `group_by_overflow_mode` limits (`max_rows_to_group_by`) and `overflow_row` apply per
    /// aggregation invocation. The populator aggregates each part independently, so the limit would
    /// be applied once per part and then the per-part states merged, producing more keys than the
    /// query limit (or different overflow rows) than the normal single-pass aggregation. Skip the
    /// optimization in that case (fail-closed).
    if (params.max_rows_to_group_by != 0 || params.overflow_row)
        return;

    /// Cached states are shared by every query that reads the entry, and the cache budget charges
    /// only the state columns and the aggregation arenas (see `populatePartAggregationCache`).
    /// A state with a non-trivial destructor owns memory outside the arenas (e.g. the hash set of
    /// `uniqExact` or the heap buffers of `quantile`), which the budget cannot see, so such states
    /// could exceed `part_aggregation_cache.max_size_in_bytes` by orders of magnitude. A function
    /// able to parallelize its merge (`uniqExact`) may also convert its right-hand side state in
    /// place in `parallelizeMergePrepare`, which would race on the shared cached state. Allow only
    /// states that are fully bounded and immutable while merging (fail-closed).
    for (const auto & aggregate : params.aggregates)
        if (!aggregate.function->hasTrivialDestructor() || aggregate.function->isAbleToParallelizeMerge())
            return;

    /// Note: `params.max_bytes_before_external_group_by` cannot be used as a gate here. It defaults
    /// to a non-zero threshold derived from `max_bytes_ratio_before_external_group_by` (a fraction
    /// of available memory) for essentially every query, so gating on it would disable the
    /// optimization entirely. Actual spilling is instead detected per part inside the populator
    /// (see `populatePartAggregationCache`), which skips caching any part that spilled to disk.

    const ExpressionActionsSettings actions_settings(context);
    auto intermediate_actions = collectIntermediateActions(*node.children.front(), actions_settings);

    /// If ReadFromMergeTree has a prewhere/where filter, convert it to an IntermediateStepAction
    /// so the populator applies it when reading data.
    auto prewhere = reading->getPrewhereInfo();
    const ActionsDAG * filter_dag_for_hash = nullptr;
    if (prewhere)
    {
        filter_dag_for_hash = &prewhere->prewhere_actions;
        intermediate_actions.insert(intermediate_actions.begin(), IntermediateStepAction{
            std::make_shared<ExpressionActions>(prewhere->prewhere_actions.clone(), actions_settings),
            prewhere->prewhere_column_name,
            prewhere->remove_prewhere_column});
    }

    /// Skip when any key/filter expression is non-deterministic or stateful across queries (e.g.
    /// `rand`, `now`, `nowInBlock`, `rowNumberInAllBlocks`, `aiEmbed`). The cache hashes only the
    /// function graph, not per-execution values or external state, so the first execution's states
    /// would be cached and incorrectly reused by every later execution that hashes to the same key.
    /// `hasNonDeterministic` uses `IFunction::isDeterministic` (deterministic across queries), but
    /// some deterministic functions are still stateful because they have side effects or depend on
    /// external state. Both properties must therefore be rejected for this cross-query cache.
    ///
    /// Also skip when any key/filter expression uses an `IN` set, `joinGet` or `dictGet`
    /// (see `dependsOnUnhashedExternalData`): `k IN (1)` and `k IN (2)` hash the same, and a set built
    /// from a subquery changes with the data of another table, so the cache key would alias queries
    /// that aggregate different rows.
    for (const auto & action : intermediate_actions)
    {
        const auto & dag = action.actions->getActionsDAG();
        if (dag.hasNonDeterministic() || dag.hasStatefulFunctions() || dependsOnUnhashedExternalData(dag) || hasLambda(dag))
            return;
    }

    const auto & source_filter_dag = reading->getFilterActionsDAG();
    if (source_filter_dag
        && (source_filter_dag->hasNonDeterministic() || source_filter_dag->hasStatefulFunctions()
            || dependsOnUnhashedExternalData(*source_filter_dag) || hasLambda(*source_filter_dag)))
        return;

    /// The populator reads each part's data directly from storage with the storage columns that the
    /// aggregation keys, the aggregate arguments and the intermediate `ExpressionStep`/`FilterStep`
    /// actions are computed from (`collectPartAggregationCacheColumnsToRead`). A key or aggregate
    /// argument is often not a storage column itself: the analyzer addresses every table column
    /// through an alias produced by an intermediate `ExpressionStep` (`__table1.k := k`), and
    /// `GROUP BY toYear(d)` is computed by one as well. Such columns are produced while replaying
    /// the actions in the populator. Whatever remains must be a real storage column, otherwise
    /// `createMergeTreeSequentialSource` would throw inside the populator, which swallows the
    /// exception and silently never caches the part. Verify up-front that every column the
    /// populator would read is present in the storage snapshot, and skip the optimization otherwise
    /// (fail-closed), instead of relying on the populator's catch-all.
    {
        const auto & storage_snapshot = reading->getStorageSnapshot();
        auto column_is_readable = [&](const String & name)
        {
            return storage_snapshot->tryGetColumn(
                GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), name).has_value();
        };

        /// Exactly the columns `populatePartAggregationCache` reads.
        const Names columns_to_read = collectPartAggregationCacheColumnsToRead(params, intermediate_actions);

        bool all_readable = true;
        for (const auto & name : columns_to_read)
            all_readable &= column_is_readable(name);

        if (!all_readable)
            return;

        /// Being readable through the storage snapshot is not enough: a column that a selected part
        /// does not physically store is synthesized at read time by `MergeTreeSequentialSource`
        /// (`fillMissingColumns` / `evaluateMissingDefaults`) from the column's `DEFAULT` expression
        /// in the *current* metadata. That expression is not part of the cache key, and changing it
        /// with `ALTER TABLE ... MODIFY COLUMN x ... DEFAULT ...` is a metadata-only operation: the
        /// part keeps its name, the column keeps its type, so the key is unchanged and a state
        /// aggregated from the old default would be reused. A non-deterministic default such as
        /// `DEFAULT now64()` is wrong for the same reason even without any `ALTER`. Unmaterialized
        /// column renames have the same shape: the part still stores the old name, so the new name
        /// is produced through alter conversions rather than read from the part.
        ///
        /// Fail closed and skip the optimization when any column the populator would read is absent
        /// from any selected part; such queries keep going through the normal aggregation path.
        for (const auto & part : parts)
            for (const auto & name : columns_to_read)
                if (!part.data_part->tryGetColumn(name).has_value())
                    return;

        /// When the populator would read no column at all — a keyless global aggregation over
        /// zero-argument aggregates with no intermediate actions, e.g. `SELECT count() FROM t` —
        /// `createMergeTreeSequentialSource` reads an empty column set, so every block reports
        /// `rows() == 0` and the part's real row count is lost. Skip the optimization in that case
        /// (fail-closed) rather than relying on the populator silently producing nothing, so such
        /// queries keep going through the normal aggregation path.
        if (columns_to_read.empty())
            return;
    }

    /// The aggregator's input header carries the actual key and aggregate-argument column types.
    /// It is hashed into the cache key so that metadata-only `ALTER` (e.g. `MODIFY COLUMN`), which
    /// keeps the same `{table_id, part_name}`, cannot reuse a cached state built for the old type.
    const auto & aggregator_input_header = *aggregating->getInputHeaders().front();

    IASTHash query_hash = PartAggregationCache::calculateQueryHash(
        aggregator_input_header, params.keys, params.aggregates, filter_dag_for_hash);

    /// Include the full intermediate ExpressionStep/FilterStep action DAGs in the hash.
    /// Hashing only output names is not enough: two filters can share output column
    /// names while computing different predicates, which would alias incompatible
    /// queries to the same cache key and return cached states from a different query.
    ///
    /// The read step's own filter DAG is hashed as well. It is the source of truth for primary key,
    /// partition and skip-index analysis, i.e. for which mark ranges of a part were selected — and
    /// the populator aggregates exactly those ranges (`part.ranges`). A predicate that is absorbed
    /// into the read step is not necessarily visible in `intermediate_actions` or in `PrewhereInfo`
    /// (for example a filter supplied through `SelectQueryInfo::filter_actions_dag`), so without this
    /// two queries with different source-level filters could leave identical post-read pipelines and
    /// collide on `{query_hash, table_id, part_name}` while having aggregated different rows.
    {
        SipHash extra_hash;
        extra_hash.update(query_hash.low64);
        extra_hash.update(query_hash.high64);

        /// As in `calculateQueryHash`, every variable-length component needs an explicit
        /// boundary: the action count before the loop and a length prefix before each string.
        /// `SipHash::update(String)` feeds raw bytes only, so without boundaries different
        /// action/filter sequences could concatenate to the same byte stream and alias
        /// incompatible queries to one cache key.
        extra_hash.update(intermediate_actions.size());
        for (const auto & action : intermediate_actions)
        {
            action.actions->getActionsDAG().updateHash(extra_hash);
            extra_hash.update(action.filter_column_name.size());
            extra_hash.update(action.filter_column_name);
            extra_hash.update(action.remove_filter_column);
        }

        extra_hash.update(source_filter_dag != nullptr);
        if (source_filter_dag)
            source_filter_dag->updateHash(extra_hash);

        /// `ActionsDAG::updateHash` does not see the settings that ordinary functions capture at
        /// build time (e.g. `formatdatetime_f_prints_single_zero` for `formatDateTime`,
        /// `function_locate_has_mysql_compatible_argument_order` for `locate`, `session_timezone`).
        /// The cache is shared across sessions, so the same expression evaluated under different
        /// settings must not share a key. This covers keys, aggregate arguments, `WHERE`,
        /// `PREWHERE` and source filters at once, as they all feed into this final hash.
        extra_hash.update(queryConditionCacheSettingsSalt(settings));

        query_hash = getSipHash128AsPair(extra_hash);
    }

    auto storage_id = reading->getMergeTreeData().getStorageID();

    /// Require a stable table identity. `MergeTree` part names restart from `all_1_1_0` after
    /// `DROP TABLE` + `CREATE TABLE`, and this cache is global and not invalidated on drop, so a
    /// recreated table could hit stale states from the previous instance and return incorrect
    /// results. The table `UUID` is stable across drop/recreate; the full table name is not.
    /// Fall back to skipping the optimization (fail-closed) when no `UUID` is available.
    if (!storage_id.hasUUID())
        return;
    String table_id = toString(storage_id.uuid);

    bool enable_reads = settings[Setting::enable_reads_from_part_aggregation_cache];

    RangesInDataParts uncached_parts;
    VectorWithMemoryTracking<PartAggregationCache::EntryPtr> cached_entries;

    for (const auto & part : parts)
    {
        auto key = makePartAggregationCacheKey(query_hash, table_id, part);
        auto entry = enable_reads ? cache->get(key) : nullptr;

        if (entry)
            cached_entries.push_back(std::move(entry));
        else
            uncached_parts.push_back(part);
    }

    bool enable_writes = settings[Setting::enable_writes_to_part_aggregation_cache];

    /// Populate cache for uncached parts (both cold and partially warm cache).
    if (enable_writes && !uncached_parts.empty())
    {
        populatePartAggregationCache(
            cache, query_hash, table_id, uncached_parts, params,
            aggregator_input_header,
            reading->getMergeTreeData(),
            reading->getStorageSnapshot(),
            context,
            intermediate_actions);

        /// Re-check: move newly cached parts from uncached to cached.
        RangesInDataParts still_uncached;
        for (const auto & part : uncached_parts)
        {
            auto key = makePartAggregationCacheKey(query_hash, table_id, part);
            auto entry = enable_reads ? cache->get(key) : nullptr;
            if (entry)
                cached_entries.push_back(std::move(entry));
            else
                still_uncached.push_back(part);
        }
        uncached_parts = std::move(still_uncached);
    }

    if (cached_entries.empty())
        return;

    /// Derive the cached-blocks header from the aggregator's input header, which is
    /// the same header the populator passes into `Aggregator::Params::getHeader` (see
    /// `PartAggregationCachePopulator.cpp`). Using `reading->getOutputHeader()` would
    /// diverge when intermediate `ExpressionStep`s compute GROUP BY keys not present
    /// on the read step (e.g. `toYear(date) AS y`).
    auto intermediate_header = std::make_shared<Block>(
        Aggregator::Params::getHeader(
            aggregator_input_header, params.only_merge, params.keys, params.aggregates, /* final = */ false));

    Pipe cached_pipe(std::make_shared<PartAggregationCacheSource>(
        *intermediate_header, std::move(cached_entries)));

    if (uncached_parts.empty())
    {
        auto & cached_source_node = nodes.emplace_back();
        cached_source_node.step = std::make_unique<ReadFromPreparedSource>(std::move(cached_pipe));
        cached_source_node.children = {};

        node.children.front() = &cached_source_node;
        aggregating->requestOnlyMergeForAggregateProjection(intermediate_header);
    }
    else
    {
        auto & cached_source_node = nodes.emplace_back();
        cached_source_node.step = std::make_unique<ReadFromPreparedSource>(std::move(cached_pipe));
        cached_source_node.children = {};

        auto new_result = std::make_shared<ReadFromMergeTree::AnalysisResult>(*analyzed_result);
        new_result->parts_with_ranges = std::move(uncached_parts);
        new_result->selected_parts = 0;
        new_result->selected_ranges = 0;
        new_result->selected_marks = 0;
        new_result->selected_rows = 0;
        for (const auto & part : new_result->parts_with_ranges)
        {
            new_result->selected_parts += 1;
            new_result->selected_ranges += part.ranges.size();
            new_result->selected_marks += part.getMarksCount();
            new_result->selected_rows += part.getRowsCount();
        }
        reading->setAnalyzedResult(std::move(new_result));

        auto projection_step = aggregating->convertToAggregatingProjection(intermediate_header);
        node.step = std::move(projection_step);
        node.children = {node.children.front(), &cached_source_node};
    }
}

}
}
