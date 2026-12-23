#include <Planner/PlannerJoins.h>

#include <Columns/ColumnString.h>

#include <base/PackedStringRef.h>
#include <base/getL2CacheSize.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>

#include <Storages/IStorage.h>
#include <Storages/StorageJoin.h>
#include <Storages/StorageDictionary.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/getEffectiveRowPolicyFilter.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/Utils.h>

#include <Dictionaries/IDictionary.h>
#include <Interpreters/ArrayJoinAction.h>
#include <Interpreters/Context.h>
#include <Interpreters/ConstantJoin.h>
#include <Interpreters/DirectJoin.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IKeyValueEntity.h>
#include <Interpreters/JoinSwitcher.h>
#include <Interpreters/MergeJoin.h>
#include <Interpreters/PasteJoin.h>
#include <Interpreters/SpillingHashJoin.h>

#include <Planner/Utils.h>

#include <Core/Joins.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_lookup_index;
    extern const SettingsBool collect_hash_table_stats_during_joins;
    extern const SettingsBool join_any_take_last_row;
    extern const SettingsUInt64 max_size_to_preallocate_for_joins;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 parallel_hash_join_threshold;
    extern const SettingsHashJoinLayout hash_join_layout;
    extern const SettingsBool enable_hash_join_row_store;
    extern const SettingsDouble min_rows_ratio_for_hash_join_row_store;
    extern const SettingsUInt64 min_rows_for_packed_string_keys_in_hash_join;
    extern const SettingsUInt64 min_string_column_bytes_for_hash_join_row_store;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsNonZeroUInt64 grace_hash_join_initial_buckets;
    extern const SettingsNonZeroUInt64 grace_hash_join_max_buckets;
    extern const SettingsUInt64 max_bytes_before_external_join;
    extern const SettingsDouble max_bytes_ratio_before_external_join;
    extern const SettingsUInt64 max_rows_in_join;
    extern const SettingsUInt64 max_bytes_in_join;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 max_entries_for_hash_table_stats;
}

namespace ErrorCodes
{
    extern const int INCOMPATIBLE_TYPE_OF_JOIN;
    extern const int INVALID_JOIN_ON_EXPRESSION;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

using TableExpressionSet = std::unordered_set<const IQueryTreeNode *>;

TableExpressionSet extractTableExpressionsSet(const TableExpressionNodePtr & node)
{
    TableExpressionSet res;
    for (const auto & expr : extractTableExpressions(node, true))
        res.insert(expr.get());

    return res;
}

std::set<JoinTableSide> extractJoinTableSidesFromExpression(
    const IQueryTreeNode * expression_root_node,
    const TableExpressionSet & left_table_expressions,
    const TableExpressionSet & right_table_expressions,
    const JoinNode & join_node)
{
    std::set<JoinTableSide> table_sides;
    std::vector<const IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(expression_root_node);

    while (!nodes_to_process.empty())
    {
        const auto * node_to_process = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (const auto * function_node = node_to_process->as<FunctionNode>())
        {
            for (const auto & child : function_node->getArguments())
                nodes_to_process.push_back(child.get());

            continue;
        }

        const auto * column_node = node_to_process->as<ColumnNode>();
        if (!column_node)
            continue;

        const auto & input_name = column_node->getColumnName();
        const auto * column_source = column_node->getColumnSource().get();
        if (!column_source)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "No source for column {} in JOIN {}", input_name, join_node.formatASTForErrorMessage());

        bool is_column_from_left_expr = left_table_expressions.contains(column_source);
        bool is_column_from_right_expr = right_table_expressions.contains(column_source);

        if (!is_column_from_left_expr && !is_column_from_right_expr)
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "JOIN {} actions has column {} that do not exist in left {} or right {} table expression columns",
                join_node.formatASTForErrorMessage(),
                column_source->formatASTForErrorMessage(),
                join_node.getLeftTableExpressionNode()->formatASTForErrorMessage(),
                join_node.getRightTableExpressionNode()->formatASTForErrorMessage());

        auto input_table_side = is_column_from_left_expr ? JoinTableSide::Left : JoinTableSide::Right;
        table_sides.insert(input_table_side);
    }

    return table_sides;
}

PreparedJoinStorage tryGetLookupJoinStorage(
    const Names & right_key_names,
    const QueryTreeNodePtr & table_expression,
    const PlannerContextPtr & planner_context)
{
    const auto & settings = planner_context->getQueryContext()->getSettingsRef();

    if (!settings[Setting::allow_experimental_lookup_index])
        return {};

    auto * table_node = table_expression->as<TableNode>();
    if (!table_node)
        return {};

    if (const auto & table_expression_modifiers = table_node->getTableExpressionModifiers();
        table_expression_modifiers
        && (table_expression_modifiers->hasFinal()
            || table_expression_modifiers->hasSampleSizeRatio()
            || table_expression_modifiers->hasSampleOffsetRatio()
            || table_expression_modifiers->hasStream()))
        return {};

    auto storage = castStorage<MergeTreeData>(table_node->getStorage(), DeferredTable::Load);
    if (!storage)
        return {};

    /// A lazily loaded table is a `StorageTableProxy` whose snapshot carries no `MergeTreeData` parts,
    /// while the lookup entity is built from the parts of the snapshot. Take the regular path for it.
    if (&table_node->getStorageSnapshot()->storage != storage.get())
        return {};

    /// A `SELECT_FILTER` row policy on the right table would be applied during regular
    /// join planning; the filled direct join built from the lookup index bypasses the
    /// right query plan, so reject this optimization to preserve visibility.
    if (getEffectiveRowPolicyFilter(*storage, planner_context->getQueryContext()))
        return {};

    /// `additional_table_filters` are applied by the regular right-side plan; the lookup
    /// direct join replaces that plan with a prebuilt entity and would ignore them.
    if (hasAdditionalTableFilterForStorage(storage, table_expression->getOriginalAlias(), planner_context->getQueryContext()))
        return {};

    /// The regular join build enforces the per-query right-side size limits while constructing the
    /// hash table; the lookup fast path reads and caches the whole right table (and later cache hits
    /// reuse it without re-checking), so it cannot honor `max_rows_in_join` / `max_bytes_in_join`.
    /// Fall back to the regular join path when either limit is active.
    if (settings[Setting::max_rows_in_join] != 0 || settings[Setting::max_bytes_in_join] != 0)
        return {};

    PreparedJoinStorage result;
    if (const auto * table_expression_data = planner_context->getTableExpressionDataOrNull(table_expression))
    {
        /// The lookup-join entity (`MergeTreeTableJoinEntity`) is built from physical columns only
        /// (`getAllPhysicalColumnsForLookupJoin`). If the right table expression reads `ALIAS` columns,
        /// the regular plan computes them from the physical columns, but the direct lookup join would
        /// request them from the physical-only entity and fail with `Cannot find column ... in table
        /// lookup cache`. Fall back to the regular join path so the alias is computed.
        if (!table_expression_data->getAliasColumnExpressions().empty())
            return {};

        const auto & column_identifier_to_column_name = table_expression_data->getColumnIdentifierToColumnName();
        result.column_mapping.insert(column_identifier_to_column_name.begin(), column_identifier_to_column_name.end());

        /// The lookup-join entity (`MergeTreeTableJoinEntity`) only contains the top-level physical
        /// columns (`getAllPhysicalColumnsForLookupJoin`). The analyzer can still map a right-side
        /// column identifier to a subcolumn (e.g. `m.keys`) or a virtual column (e.g. `_part`), which
        /// is neither an alias expression nor present in that set. The regular plan materializes such
        /// a column, but the direct lookup join would request it from the physical-only entity and
        /// fail with `Cannot find column ... in table lookup cache`. Fall back to the regular join
        /// path unless every mapped right-side column is served by the lookup entity.
        NameSet lookup_entity_columns;
        for (const auto & column : table_node->getStorageSnapshot()->getColumns(GetColumnsOptions(GetColumnsOptions::AllPhysical)))
            lookup_entity_columns.insert(column.name);

        for (const auto & [_, storage_column_name] : result.column_mapping)
            if (!lookup_entity_columns.contains(storage_column_name))
                return {};
    }
    else
    {
        for (const auto & column : table_node->getStorageSnapshot()->metadata->getColumns().getOrdinary())
            result.column_mapping.emplace(column.name, column.name);
    }

    Names storage_key_names;
    storage_key_names.reserve(right_key_names.size());
    for (const auto & right_key_name : right_key_names)
    {
        auto table_column_name_it = result.column_mapping.find(right_key_name);
        if (table_column_name_it == result.column_mapping.end())
            return {};

        storage_key_names.push_back(table_column_name_it->second);
    }

    /// `tryGetLookupJoin` reads and caches *every* physical column of the right table
    /// (`getAllPhysicalColumnsForLookupJoin`), a superset of the columns this query requests. It
    /// verifies `SELECT` access on that full physical column set - computed from the same snapshot
    /// it reads - and falls back (returns an empty entity) when the grant is missing, so the lookup
    /// fast path never reads or caches a column outside the user's grants. The check lives there,
    /// not here, to avoid a window where a concurrent `ALTER ... ADD COLUMN` widens the column set
    /// between a planner-side check and the actual read.
    ///
    /// Pass the snapshot the analyzer froze on the `TableNode` - the one `result.column_mapping`
    /// and the direct-join header above were derived from - so the lookup entity is built from the
    /// same snapshot and cannot diverge from the header under a concurrent `ALTER`.
    result.storage_key_value = storage->tryGetLookupJoin(
        storage_key_names, table_node->getStorageSnapshot(), planner_context->getQueryContext());
    if (!result.storage_key_value)
        return {};

    return result;
}

static std::shared_ptr<DirectKeyValueJoin> tryDirectJoin(const std::shared_ptr<TableJoin> & table_join,
    const PreparedJoinStorage & right_table_expression,
    SharedHeader & right_table_expression_header)
{
    if (!table_join->isEnabledAlgorithm(JoinAlgorithm::DIRECT))
        return {};

    auto storage = table_join->getStorageKeyValue();
    if (!storage)
        return {};

    bool allowed_inner = isInner(table_join->kind()) && table_join->strictness() == JoinStrictness::All;
    bool allowed_left = isLeft(table_join->kind()) && (table_join->strictness() == JoinStrictness::Any ||
                                                          table_join->strictness() == JoinStrictness::All ||
                                                          table_join->strictness() == JoinStrictness::Semi ||
                                                          table_join->strictness() == JoinStrictness::Anti);
    if (!allowed_inner && !allowed_left)
        return {};

    /// `DirectKeyValueJoin` looks rows up by the equality key only and never evaluates a mixed
    /// (cross-side non-equi) `ON` condition, so accepting one here would silently drop it.
    if (table_join->getMixedJoinExpression())
        return {};

    const auto & clauses = table_join->getClauses();
    bool only_lookup_keys = clauses.size() == 1 &&
        !clauses[0].key_names_left.empty() &&
        clauses[0].key_names_left.size() == clauses[0].key_names_right.size() &&
        !clauses[0].on_filter_condition_left &&
        !clauses[0].on_filter_condition_right &&
        clauses[0].analyzer_left_filter_condition_column_name.empty() &&
        clauses[0].analyzer_right_filter_condition_column_name.empty();

    if (!only_lookup_keys)
        return {};

    Names storage_key_names;
    storage_key_names.reserve(clauses[0].key_names_right.size());
    for (const auto & key_name : clauses[0].key_names_right)
    {
        auto table_column_name_it = right_table_expression.column_mapping.find(key_name);
        if (table_column_name_it == right_table_expression.column_mapping.end())
            return {};

        storage_key_names.push_back(table_column_name_it->second);
    }

    if (storage->getPrimaryKey() != storage_key_names)
        return {};

    /// Verify each right join key type matches the corresponding storage primary key type.
    ///
    /// `tryDirectJoin` chooses `DirectKeyValueJoin` based on the right key NAME matching the
    /// storage's primary key name. The legacy `JOIN ... USING` planner path
    /// (`buildQueryPlanForJoinNodeLegacy`) inserts a "Cast JOIN USING columns" plan step
    /// that casts the right side to the join's common supertype while preserving the column
    /// name. The name match then succeeds even though the type changed, and we would pass a
    /// supertype-cast key to `IKeyValueEntity::getByKeys`, which checks the type against
    /// the storage's primary key and throws `LOGICAL_ERROR` "Primary key type mismatch" on
    /// mismatch. Decline `DirectKeyValueJoin` here so `chooseJoinAlgorithm` falls back to
    /// `HashJoin`, which handles the type conversion correctly.
    ///
    /// We strip `Nullable` and `LowCardinality` wrappers on both sides to match the
    /// equivalence semantics used by `getByKeys` itself (e.g. `StorageEmbeddedRocksDB::getByKeys`).
    const auto storage_sample_block = storage->getSampleBlock({});
    for (size_t i = 0; i < clauses[0].key_names_right.size(); ++i)
    {
        const String & key_name = clauses[0].key_names_right[i];
        const String & storage_column_name = storage_key_names[i];

        if (!right_table_expression_header->has(key_name))
            return {};
        if (!storage_sample_block.has(storage_column_name))
            return {};

        auto right_key_type = removeNullable(recursiveRemoveLowCardinality(
            right_table_expression_header->getByName(key_name).type));
        auto storage_primary_key_type = removeNullable(recursiveRemoveLowCardinality(
            storage_sample_block.getByName(storage_column_name).type));

        if (!right_key_type->equals(*storage_primary_key_type))
            return {};
    }

    /** For right table expression during execution columns have unique name.
      * Direct key value join implementation during storage querying must use storage column names.
      *
      * Example:
      * CREATE DICTIONARY test_dictionary (id UInt64, value String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'test_dictionary_table')) LIFETIME(0);
      * SELECT t1.id FROM test_table AS t1 INNER JOIN test_dictionary AS t2 ON t1.id = t2.id;
      *
      * Unique execution name for `id` column from right table expression `test_dictionary AS t2` for example can be `t2.id_0`.
      * Storage column name is `id`.
      *
      * Here we create header for right table expression with original storage column names.
      */
    Block right_table_expression_header_with_storage_column_names;

    Block right_table_expression_header_ = *right_table_expression_header;

    for (const auto & right_table_expression_column : right_table_expression_header_)
    {
        auto column_mapping_it = right_table_expression.column_mapping.find(right_table_expression_column.name);
        if (column_mapping_it == right_table_expression.column_mapping.end())
            return {};

        /// `getByKeys` cannot return a column absent from the storage sample block, and its result is
        /// re-indexed against this header by position, so that column's slot would get another's data.
        if (!storage_sample_block.has(column_mapping_it->second))
            return {};

        auto right_table_expression_column_with_storage_column_name = right_table_expression_column;
        right_table_expression_column_with_storage_column_name.name = column_mapping_it->second;
        right_table_expression_header_with_storage_column_names.insert(right_table_expression_column_with_storage_column_name);
    }

    return std::make_shared<DirectKeyValueJoin>(table_join, right_table_expression_header_, storage, right_table_expression_header_with_storage_column_names);
}

QueryTreeNodePtr getJoinExpressionFromNode(const JoinNode & join_node)
{
    /** It is possible to have constant value in JOIN ON section, that we need to ignore during DAG construction.
      * If we do not ignore it, this function will be replaced by underlying constant.
      * For example ASOF JOIN does not support JOIN with constants, and we should process it like ordinary JOIN.
      *
      * Example: SELECT * FROM (SELECT 1 AS id, 1 AS value) AS t1 ASOF LEFT JOIN (SELECT 1 AS id, 1 AS value) AS t2
      * ON (t1.id = t2.id) AND 1 != 1 AND (t1.value >= t1.value);
      */
    const auto & join_expression = join_node.getJoinExpression();
    if (!join_expression)
        return nullptr;
    const auto * constant_join_expression = join_expression->as<ConstantNode>();
    if (constant_join_expression && constant_join_expression->hasSourceExpression())
        return constant_join_expression->getSourceExpression();
    return join_expression;
}

/// Whether a hash join on a single `String` key packs the keys, see `enable_packed_string_keys_in_hash_join`.
/// Exact keys are cheaper while their hash table fits in the L2 cache of this host, so each host decides for itself.
/// A packed key of more than 15 bytes is hashed for every probe row, which the table size does not account for. A runtime
/// filter leaves only the probe rows that hit, so without one the join also needs `min_rows_for_packed_string_keys_in_hash_join`
/// rows. The same holds for a key of unknown length: `right_key_avg_bytes` is `ColumnStats::avg_bytes` of the right key,
/// 0 if unknown. The rows are the optimizer's estimate, else this host's estimate of its read. With neither, the keys are
/// packed unless the sender of the plan estimated the right side small. A minimum of 0 packs every join.
static bool shouldPackStringJoinKeys(const JoinAlgorithmParams & params, Float64 right_key_avg_bytes)
{
    if (params.min_rows_for_packed_string_keys_in_hash_join == 0)
        return true;

    const auto rows = params.rhs_size_estimation ? params.rhs_size_estimation : params.local_rhs_rows_estimation;
    if (!rows)
        return !params.sender_estimated_small_right_side;

    /// A cell holds the key, its saved hash and the row reference. The map is never full, so the real table is larger.
    constexpr size_t exact_key_cell_bytes = sizeof(HashJoin::JoinHashMapWithSavedHash<std::string_view, RowRefList>::cell_type);
    const bool key_length_known = right_key_avg_bytes > 0;
    const Float64 avg_key_length = std::max<Float64>(right_key_avg_bytes - sizeof(ColumnString::Offset), 0);
    const Float64 exact_table_bytes = static_cast<Float64>(*rows) * (exact_key_cell_bytes + avg_key_length);
    const bool keys_are_hashed
        = (!key_length_known || avg_key_length > UnhashedPackedStringRef::MAX_SMALL_LEN) && !params.runtime_filter_keeps_matching_rows;

    return exact_table_bytes > static_cast<Float64>(getL2CacheSize())
        && (!keys_are_hashed || *rows >= params.min_rows_for_packed_string_keys_in_hash_join);
}

static std::shared_ptr<IJoin> tryCreateJoin(
    JoinAlgorithm algorithm,
    std::shared_ptr<TableJoin> & table_join,
    const PreparedJoinStorage & right_table_expression,
    SharedHeader & left_table_expression_header,
    SharedHeader & right_table_expression_header,
    const JoinAlgorithmParams & params)
{
    const HashJoinStatsCollectingParams stats_collecting_params{
        .build = {
            params.hash_table_key_hash,
            params.collect_hash_table_stats_during_joins,
            params.max_entries_for_hash_table_stats,
            params.max_size_to_preallocate_for_joins},
        .match = {
            params.join_output_key_hash,
            params.collect_hash_table_stats_during_joins,
            params.max_entries_for_hash_table_stats,
            params.max_size_to_preallocate_for_joins}};

    /// Only enable hash table payload row-major transformation if the join produces more rows than row_store_ratio * build_size.
    /// Prefer the number of hash table matches observed on a previous run over the optimizer's output estimate.
    const double row_store_ratio = params.min_rows_ratio_for_hash_join_row_store;
    const std::optional<UInt64> row_store_output = params.previous_run && params.previous_run->matches
        ? std::optional<UInt64>(*params.previous_run->matches)
        : params.result_rows_estimation;
    /// With both inputs sorted by a join key, the probe reads the build side in order, where columns are as cache friendly as
    /// rows: the row store would only add the cost of building it.
    const bool enable_row_store = params.enable_hash_join_row_store && !params.inputs_sorted_by_join_key
        && (row_store_ratio == 0.0
            || (params.rhs_size_estimation && row_store_output
                && static_cast<double>(*row_store_output) >= static_cast<double>(*params.rhs_size_estimation) * row_store_ratio));
    if (enable_row_store)
        table_join->setRowStoreCandidateColumns(
            computeRowStoreCandidateColumns(
                *table_join, *right_table_expression_header, params.rhs_size_estimation.value_or(0),
                params.min_string_column_bytes_for_hash_join_row_store));

    if (!shouldPackStringJoinKeys(params, table_join->getRightHashKeyAvgBytes()))
        table_join->setPackedStringKeysInHashJoinEnabled(false);

    const bool parallel_layout
        = table_join->preferParallelHashLayout(params.hash_join_layout, params.rhs_size_estimation, params.parallel_hash_join_threshold);
    auto build_layout = parallel_layout ? HashJoinBuildLayout::twoLevel(params.max_threads) : HashJoinBuildLayout::oneBucket(1);

    /// `PARALLEL` tells the kinds that can have a parallel layout from the ones that always build one part.
    if (!parallel_layout && params.hash_join_layout == HashJoinLayout::AUTO
        && table_join->preferParallelHashLayout(HashJoinLayout::PARALLEL, params.rhs_size_estimation, params.parallel_hash_join_threshold))
        build_layout = build_layout.withProbeStreamsCutoff(params.probe_streams_cutoff);

    if (table_join->kind() == JoinKind::Paste)
        return std::make_shared<PasteJoin>(table_join, right_table_expression_header);
    /// Direct JOIN with special storages that support key value access. For example JOIN with Dictionary
    if (algorithm == JoinAlgorithm::DIRECT || algorithm == JoinAlgorithm::DEFAULT)
    {
        JoinPtr direct_join = tryDirectJoin(table_join, right_table_expression, right_table_expression_header);
        if (direct_join)
            return direct_join;
    }

    if (algorithm == JoinAlgorithm::PARTIAL_MERGE ||
        algorithm == JoinAlgorithm::PREFER_PARTIAL_MERGE)
    {
        if (MergeJoin::isSupported(table_join))
            return std::make_shared<MergeJoin>(table_join, right_table_expression_header);
    }

    if (algorithm == JoinAlgorithm::HASH ||
        /// partial_merge is preferred, but can't be used for specified kind of join, fallback to hash
        algorithm == JoinAlgorithm::PREFER_PARTIAL_MERGE ||
        algorithm == JoinAlgorithm::DEFAULT)
    {
        if (params.max_bytes_before_external_join > 0 && table_join->getTempDataOnDisk() && GraceHashJoin::isSupported(table_join))
        {
            return std::make_shared<SpillingHashJoin>(
                table_join,
                left_table_expression_header,
                right_table_expression_header,
                table_join->getTempDataOnDisk(),
                params.grace_hash_join_initial_buckets,
                params.grace_hash_join_max_buckets,
                build_layout,
                stats_collecting_params,
                params.join_any_take_last_row);
        }

        return HashJoin::create(
            table_join, right_table_expression_header, build_layout, params.join_any_take_last_row, stats_collecting_params);
    }

    /// `parallel_full_sorting_merge` uses the same `FullSortingMergeJoin`; the optimizer turns it into a
    /// hash-sharded set of independent per-shard merge joins (see `optimizeJoinByShards`).
    if (algorithm == JoinAlgorithm::FULL_SORTING_MERGE || algorithm == JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE)
    {
        if (FullSortingMergeJoin::isSupported(table_join))
            return std::make_shared<FullSortingMergeJoin>(
                table_join, right_table_expression_header, /*null_direction_=*/1,
                /*is_parallel_=*/algorithm == JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE);
    }

    if (algorithm == JoinAlgorithm::GRACE_HASH)
    {
        /// Without a spill threshold `grace_hash` cannot run, but `join_algorithm` is a preference list:
        /// leave it to the next algorithm. Listed alone, the constructor says what to set.
        if (!table_join->legacyJoinSizeLimitsTriggerSpilling() && params.max_bytes_before_external_join == 0
            && table_join->getEnabledJoinAlgorithms().size() > 1)
            return {};

        if (!table_join->getTempDataOnDisk())
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Grace hash join requires temporary storage. Set `tmp_path` or `tmp_policy` in server configuration");

        if (GraceHashJoin::isSupported(table_join))
        {
            /// Same spill threshold as `hash` uses, `grace_hash` just starts partitioned right away.
            /// Legacy mode gets 0, which is what standalone `grace_hash` was built with before the
            /// threshold applied to it, so the size limits stay its only spill trigger.
            return std::make_shared<GraceHashJoin>(
                params.grace_hash_join_initial_buckets,
                params.grace_hash_join_max_buckets,
                table_join,
                left_table_expression_header,
                right_table_expression_header,
                table_join->getTempDataOnDisk(),
                params.join_any_take_last_row,
                table_join->legacyJoinSizeLimitsTriggerSpilling() ? 0 : params.max_bytes_before_external_join,
                params.max_threads);
        }
    }

    if (algorithm == JoinAlgorithm::AUTO)
    {
        if (params.max_bytes_before_external_join > 0 && table_join->getTempDataOnDisk() && GraceHashJoin::isSupported(table_join))
        {
            return std::make_shared<SpillingHashJoin>(
                table_join,
                left_table_expression_header,
                right_table_expression_header,
                table_join->getTempDataOnDisk(),
                params.grace_hash_join_initial_buckets,
                params.grace_hash_join_max_buckets,
                build_layout,
                stats_collecting_params,
                params.join_any_take_last_row);
        }

        if (MergeJoin::isSupported(table_join))
            return std::make_shared<JoinSwitcher>(
                table_join, right_table_expression_header, params.join_any_take_last_row, stats_collecting_params);
        return HashJoin::create(
            table_join, right_table_expression_header, build_layout, params.join_any_take_last_row, stats_collecting_params);
    }

    return nullptr;
}

JoinAlgorithmParams::JoinAlgorithmParams(const Context & context)
{
    const auto & settings = context.getSettingsRef();

    join_any_take_last_row = settings[Setting::join_any_take_last_row];

    collect_hash_table_stats_during_joins = settings[Setting::collect_hash_table_stats_during_joins];
    max_entries_for_hash_table_stats = context.getServerSettings()[ServerSetting::max_entries_for_hash_table_stats];
    hash_table_key_hash = 0;
    join_output_key_hash = 0;
    parallel_hash_join_threshold = settings[Setting::parallel_hash_join_threshold];
    hash_join_layout = settings[Setting::hash_join_layout];
    enable_hash_join_row_store = settings[Setting::enable_hash_join_row_store];
    min_rows_ratio_for_hash_join_row_store = settings[Setting::min_rows_ratio_for_hash_join_row_store];
    min_rows_for_packed_string_keys_in_hash_join = settings[Setting::min_rows_for_packed_string_keys_in_hash_join];
    min_string_column_bytes_for_hash_join_row_store = settings[Setting::min_string_column_bytes_for_hash_join_row_store];

    grace_hash_join_initial_buckets = settings[Setting::grace_hash_join_initial_buckets];
    grace_hash_join_max_buckets = settings[Setting::grace_hash_join_max_buckets];

    max_size_to_preallocate_for_joins = settings[Setting::max_size_to_preallocate_for_joins];
    max_threads = settings[Setting::max_threads];

    max_bytes_before_external_join = JoinSettings::getMaxBytesBeforeExternalJoin(
        settings[Setting::max_bytes_before_external_join],
        settings[Setting::max_bytes_ratio_before_external_join]);

    initial_query_id = context.getInitialQueryId();
    lock_acquire_timeout = std::chrono::milliseconds(settings[Setting::lock_acquire_timeout].totalMilliseconds());
}

JoinAlgorithmParams::JoinAlgorithmParams(
    const JoinSettings & join_settings,
    UInt64 max_threads_,
    UInt64 hash_table_key_hash_,
    UInt64 join_output_key_hash_,
    UInt64 max_entries_for_hash_table_stats_,
    String initial_query_id_,
    std::chrono::milliseconds lock_acquire_timeout_)
{
    join_any_take_last_row = join_settings.join_any_take_last_row;

    collect_hash_table_stats_during_joins = join_settings.collect_hash_table_stats_during_joins;
    max_entries_for_hash_table_stats = max_entries_for_hash_table_stats_;
    hash_table_key_hash = hash_table_key_hash_;
    join_output_key_hash = join_output_key_hash_;
    parallel_hash_join_threshold = join_settings.parallel_hash_join_threshold;
    hash_join_layout = join_settings.hash_join_layout;
    enable_hash_join_row_store = join_settings.enable_hash_join_row_store;
    min_rows_ratio_for_hash_join_row_store = join_settings.min_rows_ratio_for_hash_join_row_store;
    min_rows_for_packed_string_keys_in_hash_join = join_settings.min_rows_for_packed_string_keys_in_hash_join;
    min_string_column_bytes_for_hash_join_row_store = join_settings.min_string_column_bytes_for_hash_join_row_store;

    grace_hash_join_initial_buckets = join_settings.grace_hash_join_initial_buckets;
    grace_hash_join_max_buckets = join_settings.grace_hash_join_max_buckets;

    max_size_to_preallocate_for_joins = join_settings.max_size_to_preallocate_for_joins;
    max_threads = max_threads_;

    max_bytes_before_external_join = join_settings.getEffectiveMaxBytesBeforeExternalJoin();

    initial_query_id = std::move(initial_query_id_);
    lock_acquire_timeout = lock_acquire_timeout_;
}

std::shared_ptr<IJoin> chooseJoinAlgorithm(
    std::shared_ptr<TableJoin> & table_join,
    const PreparedJoinStorage & right_table_expression,
    SharedHeader left_table_expression_header,
    SharedHeader right_table_expression_header,
    const JoinAlgorithmParams & params)
{
    if (table_join->getMixedJoinExpression()
        && !table_join->isEnabledAlgorithm(JoinAlgorithm::HASH)
        && !table_join->isEnabledAlgorithm(JoinAlgorithm::GRACE_HASH))
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "JOIN with mixed conditions supports only hash join or grace hash join");
    }

    /// JOIN with Join engine.
    if (auto storage = table_join->getStorageJoin())
    {
        Names required_column_names;
        NameSet required_column_names_set;

        for (const auto & result_column : *right_table_expression_header)
        {
            auto source_column_name_it = right_table_expression.column_mapping.find(result_column.name);
            if (source_column_name_it == right_table_expression.column_mapping.end())

                throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN,
                    "JOIN with 'Join' table engine should be performed by storage keys [{}], but column '{}' was found",
                    fmt::join(storage->getKeyNames(), ", "), result_column.name);

            table_join->setRename(source_column_name_it->second, result_column.name);
            if (required_column_names_set.insert(source_column_name_it->second).second)
                required_column_names.push_back(source_column_name_it->second);
        }

        return storage->getJoinLocked(table_join, params.initial_query_id, params.lock_acquire_timeout, required_column_names);
    }

    /** We have only one way to execute a CROSS JOIN and joins with constant predicate - with `ConstantJoin`.
      * Therefore, for a query with an explicit CROSS JOIN or constant predicate, it should not fail because
      * of the `join_algorithm` setting.
      */
    if (isCrossOrComma(table_join->kind()) || table_join->isJoinWithConstant())
        return std::make_shared<ConstantJoin>(table_join, right_table_expression_header, params.join_any_take_last_row);

    if (!table_join->oneDisjunct() && !table_join->isEnabledAlgorithm(JoinAlgorithm::HASH) && !table_join->isEnabledAlgorithm(JoinAlgorithm::AUTO))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only `hash` join supports multiple ORs for keys in JOIN ON section");

    for (auto algorithm : table_join->getEnabledJoinAlgorithms())
    {
        auto join = tryCreateJoin(
            algorithm,
            table_join,
            right_table_expression,
            left_table_expression_header,
            right_table_expression_header,
            params);
        if (join)
            return join;
    }

    /// Print the names the way they are spelled in the `join_algorithm` setting, so that they can be
    /// pasted straight back into it. `toString(JoinAlgorithm)` returns the uppercase enum spelling,
    /// which the setting parser rejects.
    std::vector<String> enabled_algorithm_names;
    enabled_algorithm_names.reserve(table_join->getEnabledJoinAlgorithms().size());
    for (auto algorithm : table_join->getEnabledJoinAlgorithms())
        enabled_algorithm_names.emplace_back(SettingFieldJoinAlgorithmTraits::toString(algorithm));

    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "None of the algorithms enabled by the 'join_algorithm' setting [{}] can execute this {} {} JOIN "
                    "with the given right table storage type",
                    fmt::join(enabled_algorithm_names, ", "),
                    toString(table_join->strictness()),
                    toString(table_join->kind()));
}

}
