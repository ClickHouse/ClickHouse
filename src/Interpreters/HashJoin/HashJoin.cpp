#include <limits>
#include <memory>
#include <optional>
#include <vector>
#include <Columns/ColumnIndex.h>
#include <Core/Block.h>

#include <base/getL2CacheSize.h>
#include <base/scope_guard.h>
#include <base/sanitizer_defs.h>

#include <Columns/ColumnConst.h>
#include <Columns/replaceNegativeZeros.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/StackTrace.h>
#include <Common/logger_useful.h>


#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/hasNullable.h>

#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/MatchedRowsStats.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/JoinUtils.h>
#include <DataTypes/NullableUtils.h>
#include <Interpreters/RowDataStore.h>
#include <Interpreters/RowRefs.h>
#include <Interpreters/JoinParameters.h>
#include <Interpreters/joinDispatch.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/assert_cast.h>
#include <Common/formatReadable.h>
#include <Common/typeid_cast.h>
#include <Common/iota.h>
#include <Interpreters/IJoin.h>

#include <Interpreters/HashJoin/HashJoinMethods.h>
#include <Interpreters/HashJoin/HashJoinResult.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/JoinBloomFilterBuild.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/HashJoin/LeftBlockState.h>
#include <Interpreters/HashJoin/gatherJoinOutputColumns.h>

#include <numeric>

#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>

namespace ProfileEvents
{
    extern const Event HashJoinBuiltWithParallelLayout;
    extern const Event HashJoinBuiltWithSerialLayout;
    extern const Event JoinRobinHoodHalvedBuckets;
}

namespace CurrentMetrics
{
extern const Metric HashJoinDestroyThreads;
extern const Metric HashJoinDestroyThreadsActive;
extern const Metric HashJoinDestroyThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
extern const int NO_SUCH_COLUMN_IN_TABLE;
extern const int INCOMPATIBLE_TYPE_OF_JOIN;
extern const int LOGICAL_ERROR;
extern const int SET_SIZE_LIMIT_EXCEEDED;
extern const int TYPE_MISMATCH;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int INVALID_JOIN_ON_EXPRESSION;
extern const int FAULT_INJECTED;
}

namespace FailPoints
{
extern const char hash_join_throw_after_data_release[];
}

size_t getMinBytesForPrefetchInJoin()
{
    /// Enable prefetch once the hash table no longer fits in L2; below that it
    /// is cache resident and prefetching is pure overhead. Cached after first call.
    static const size_t result = getL2CacheSize();
    return result;
}

namespace
{

/// With zero-copy approach we won't copy the source columns, but will store them as they are.
/// This is not beneficial when the whole set of columns is e.g. a single small column.
/// The threshold is the size of one selector index. `ConcurrentHashJoin` chose it because its zero-copy approach stored an index per row.
bool useZeroCopyApproach(const Block & from_block)
{
    constexpr auto threshold = sizeof(IColumn::Selector::value_type);
    const auto & data_types = from_block.getDataTypes();
    return std::accumulate(
              data_types.begin(),
              data_types.end(),
              0u,
              [](size_t sum, const DataTypePtr & type)
              { return sum + (type->haveMaximumSizeOfValue() ? type->getMaximumSizeOfValueInMemory() : threshold + 1); })
        > threshold;
}

/// A reserve is an estimate, so cap it at the spill budget. The maps of all disjuncts have one type, so any of them gives `cell_size`.
size_t capReserveAtSpillBudget(size_t keys, size_t max_reserve_bytes, size_t cell_size)
{
    /// `HashTableGrowerWithPrecalculation::set` keeps a buffer at most half full and rounds its size up to a power of two.
    static constexpr size_t max_cells_per_key = 4;

    if (!keys || !max_reserve_bytes)
        return keys;
    return std::min(keys, max_reserve_bytes / (JoinGrowthBudget::SPILL_THRESHOLD_DIVISOR * max_cells_per_key * cell_size));
}

RobinHoodMode robinHoodMode(const JoinParameters & parameters)
{
    if (parameters.settings.enable_robin_hood_hash_for_joins)
        return RobinHoodMode::Always;
    return parameters.settings.enable_robin_hood_hash_under_memory_pressure ? RobinHoodMode::OnMemoryPressure : RobinHoodMode::Never;
}

Block selectColumns(const Block & block, const VectorWithMemoryTracking<size_t> & positions)
{
    Block selected_block;
    for (size_t position : positions)
        selected_block.insert(block.getByPosition(position));
    return selected_block;
}

std::pair<Columns, Columns> extractRowStoreColumns(const Block & block, const ColumnAccessIndexes & access_indexes)
{
    Columns row_store_columns;
    Columns remaining_columns;
    for (size_t i = 0; i < block.columns(); ++i)
    {
        const auto & column = block.getByPosition(i);
        if (access_indexes[i].type == ColumnAccessIndex::Type::RowStore)
            row_store_columns.push_back(column.column);
        else
            remaining_columns.push_back(column.column);
    }

    return {row_store_columns, remaining_columns};
}

Columns materializeStoredBlock(StoredBlock & stored_block, const ColumnAccessIndexes & access_indexes)
{
    const auto & stored_columns = stored_block.columns;
    const auto & selector = stored_block.selector;

    MutableColumns row_store_columns;
    if (stored_block.hasRowStore())
    {
        if (selector.isContinuousRange())
        {
            auto [start, end] = selector.getRange();
            row_store_columns = stored_block.row_store->scatterRows(start, end - start);
        }
        else
            row_store_columns = stored_block.row_store->scatterRows(selector.getIndexes().getData());
        stored_block.row_store.reset();
    }

    Columns columnar_columns;
    columnar_columns.reserve(stored_block.columns.size());
    if (selector.size() == stored_block.blockRows())
        columnar_columns = stored_block.columns;
    else if (selector.isContinuousRange())
    {
        auto [start, end] = selector.getRange();
        for (const auto & c : stored_columns)
            columnar_columns.push_back(c->cut(start, end - start));
    }
    else
    {
        const auto & indexes = selector.getIndexes();
        for (const auto & c : stored_columns)
            columnar_columns.push_back(c->index(indexes, /*limit*/ 0));
    }

    if (access_indexes.empty())
        return columnar_columns;

    Columns result(access_indexes.size());
    for (size_t i = 0; i < access_indexes.size(); ++i)
    {
        const auto & access_index = access_indexes[i];
        if (access_index.type == ColumnAccessIndex::Type::RowStore)
            result[i] = std::move(row_store_columns[access_index.index]);
        else
            result[i] = std::move(columnar_columns[access_index.index]);
    }
    return result;
}

}

static void correctNullabilityInplace(ColumnWithTypeAndName & column, bool nullable)
{
    if (nullable)
    {
        JoinCommon::convertColumnToNullable(column);
    }
    else
    {
        /// We have to replace values masked by NULLs with defaults.
        if (column.column)
            if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&*column.column); nullable_column && nullable_column->hasNullMap())
                column.column = JoinCommon::filterWithBlanks(column.column, *nullable_column->tryGetNullMapData(), true);

        JoinCommon::removeColumnNullability(column);
    }
}

static HashJoin::Type chooseMethod(const ColumnRawPtrs & key_columns, Sizes & key_sizes);
static std::optional<HashJoin::Type> tryGetLowCardinalityMethod(const ColumnPtr & column);

/// A multi-disjunct (OR) join shares a single key type across all disjuncts. When the disjuncts
/// pick different packed fixed-key maps (e.g. keys32 for a (UInt16, UInt16) clause and keys64 for a
/// (UInt32, UInt32) clause), use the widest packed map that can hold all of them instead of
/// downgrading the whole join to the generic `hashed` map: a narrower packing always fits into a
/// wider fixed-key map. Only genuinely different key kinds fall back to `hashed`.
static HashJoin::Type mergeJoinMethods(HashJoin::Type lhs, HashJoin::Type rhs)
{
    using Type = HashJoin::Type;

    /// Rank within a packing family (single-level and two-level are ranked separately); 0 = not a
    /// packed fixed-key map. Within one join all disjuncts are the same level, so two packed types
    /// being merged always belong to the same family.
    auto packed_rank = [](Type type) -> int
    {
        switch (type)
        {
            case Type::keys32: case Type::two_level_keys32:   return 1;
            case Type::keys64: case Type::two_level_keys64:   return 2;
            case Type::keys128: case Type::two_level_keys128: return 3;
            case Type::keys256: case Type::two_level_keys256: return 4;
            default:                                          return 0;
        }
    };

    const int lhs_rank = packed_rank(lhs);
    const int rhs_rank = packed_rank(rhs);
    if (lhs_rank != 0 && rhs_rank != 0)
        return lhs_rank >= rhs_rank ? lhs : rhs;

    return Type::hashed;
}

/// The right columns a join with several disjuncts adds to the result. Every right key is read to build
/// the maps, but only the keys the query asks for belong in the result.
static Block rightColumnsToAddWithSeveralDisjuncts(
    const HashJoinClauses & clauses, const Block & right_columns, const VectorWithMemoryTracking<bool> & is_result_column,
    VectorWithMemoryTracking<size_t> & columns_to_add_positions)
{
    VectorWithMemoryTracking<bool> is_key(right_columns.columns(), false);
    for (const auto & clause : clauses)
        for (size_t position : clause.right_keys)
            is_key[position] = true;

    Block columns_to_add;
    for (size_t position = 0; position < right_columns.columns(); ++position)
    {
        if (!is_key[position] || is_result_column[position])
        {
            columns_to_add.insert(right_columns.getByPosition(position));
            columns_to_add_positions.push_back(position);
        }
    }
    return columns_to_add;
}

/// The columns of an input that the result of the join has. The build of a table of the `Join` engine has no result.
static VectorWithMemoryTracking<bool> getColumnsOfResult(const JoinSpec & spec, JoinTableSide side)
{
    VectorWithMemoryTracking<bool> is_result_column(spec.getHeader(side).columns(), false);
    for (const auto & output : spec.outputs)
        if (output.side == side)
            is_result_column[output.position] = true;
    return is_result_column;
}

static HashJoinClauses getClausesOfSpecification(const JoinSpec & spec)
{
    HashJoinClauses clauses;
    clauses.reserve(spec.clauses.size());
    for (const auto & clause_spec : spec.clauses)
    {
        auto & clause = clauses.emplace_back();
        for (const auto & key : clause_spec.keys)
        {
            clause.left_keys.push_back(key.left);
            clause.right_keys.push_back(key.right);
        }
        clause.left_condition = clause_spec.left_condition;
        clause.right_condition = clause_spec.right_condition;
    }
    return clauses;
}

HashJoin::HashJoin(
    JoinParametersPtr parameters_,
    SharedHeader right_sample_block_,
    bool any_take_last_row_,
    size_t reserve_num_,
    const String & instance_id_,
    HashJoinBuildLayout build_layout_,
    const HashJoinStatsCollectingParams & stats_collecting_params_)
    : parameters(std::move(parameters_))
    , kind(parameters->spec->kind)
    , strictness(parameters->spec->strictness)
    , clauses(getClausesOfSpecification(*parameters->spec))
    , any_take_last_row(any_take_last_row_)
    , reserve_num(reserve_num_)
    , instance_id(instance_id_)
    , build_layout(build_layout_)
    , asof_inequality(parameters->spec->asof)
    , data(std::make_shared<RightTableData>(build_layout))
    , right_sample_block(*right_sample_block_)
    , max_joined_block_rows(parameters->settings.max_joined_block_size_rows)
    , max_joined_block_bytes(parameters->settings.max_joined_block_size_bytes)
    , joined_block_split_single_row(parameters->settings.joined_block_split_single_row)
    , enable_lazy_columns_replication(parameters->settings.enable_lazy_columns_replication)
    , enable_prefetch(parameters->settings.enable_software_prefetch_in_join)
    , stats_collecting_params(stats_collecting_params_)
    , instance_log_id(!instance_id_.empty() ? "(" + instance_id_ + ") " : "")
    , log(getLogger("HashJoin"))
{
    if (isCrossOrComma(kind))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "HashJoin cannot execute {}", kind);

    if (clauses.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "HashJoin cannot execute JOIN without keys or with constant keys");

    if (joined_block_split_single_row && max_joined_block_rows == 0)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Setting `joined_block_split_single_row` is set to true, but `max_joined_block_size_rows` is 0 (no limit). "
            "Set max_joined_block_size_rows > 0 or use `max_joined_block_size_bytes` with default `max_joined_block_size_rows` (by default equals to block size).");
    }

    for (auto & column : right_sample_block)
    {
        if (!column.column)
            column.column = column.type->createColumn();
    }

    if (parameters->spec->mixed)
        validateAdditionalFilterExpression(parameters->spec->mixed->actions);

    used_flags = std::make_unique<JoinStuff::JoinUsedFlags>();
    used_flags->setNumBuildStreams(data->build_streams.size());

    if (parameters->collectAnalyzeStats())
        matched_rows_stats = std::make_unique<MatchedRowsStats>(kind, strictness, parameters->settings.join_analyze_mode);

    const auto & join_spec = *parameters->spec;
    if (join_spec.right_header->columns() != right_sample_block.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The right header [{}] of a hash join does not have the columns of its specification [{}]",
            right_sample_block.dumpNames(), join_spec.right_header->dumpNames());

    is_left_column_of_result = getColumnsOfResult(join_spec, JoinTableSide::Left);
    const auto is_right_column_of_result = getColumnsOfResult(join_spec, JoinTableSide::Right);

    if (clauses.size() == 1)
    {
        JoinCommon::splitAdditionalColumns(
            clauses.front().right_keys, right_sample_block,
            right_table_keys, right_table_keys_positions,
            sample_block_with_columns_to_add, columns_to_add_positions);
        initRequiredRightKeys(is_right_column_of_result);
        /// The blocks of a `Join` engine table do not keep the keys of an INNER or LEFT join.
        if (!parameters->storage_join)
            moveKeysThatCannotBeRestoredFromLeft();
    }
    else
    {
        /// With several disjuncts a right key can differ from the left key it matched - the match may
        /// have come from another clause - so it cannot be restored from the left column the way
        /// `required_right_keys` does it, and a key the query asks for stays a column the join adds.
        /// The keys nobody asks for are needed to build the maps and for nothing else.
        right_table_keys = materializeBlock(right_sample_block);
        for (size_t position = 0; position < right_table_keys.columns(); ++position)
            right_table_keys_positions.push_back(position);
        sample_block_with_columns_to_add = rightColumnsToAddWithSeveralDisjuncts(
            clauses, right_table_keys, is_right_column_of_result, columns_to_add_positions);
    }

    /// For each clause, the positions of its keys in `right_table_keys`.
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> keys_in_right_table_keys;
    for (const auto & clause : clauses)
    {
        auto & positions = keys_in_right_table_keys.emplace_back();
        for (size_t right_key : clause.right_keys)
            positions.push_back(std::ranges::find(right_table_keys_positions, right_key) - right_table_keys_positions.begin());
    }

    /// Detect a single non-nullable LowCardinality key before the keys are materialized below, so it
    /// can use a dictionary-aware map. Restricted to a single disjunct and non-two-level maps for now.
    std::optional<Type> low_cardinality_method;
    if (clauses.size() == 1 && !build_layout.two_level && strictness != JoinStrictness::Asof)
    {
        const auto & only_clause_keys = keys_in_right_table_keys.front();
        if (only_clause_keys.size() == 1)
            low_cardinality_method = tryGetLowCardinalityMethod(right_table_keys.getByPosition(only_clause_keys[0]).column);
    }

    materializeBlockInplace(right_table_keys);
    initRightBlockStructure(data->sample_block, data->saved_columns_positions);
    {
        /// The sample of the saved columns has their layout already; it gets their representation.
        VectorWithMemoryTracking<size_t> identity(data->sample_block.columns());
        iota(identity.data(), identity.size(), size_t(0));
        data->sample_block = prepareRightBlock(data->sample_block, data->sample_block, identity);
    }
    {
        VectorWithMemoryTracking<size_t> own_positions(right_sample_block.columns());
        iota(own_positions.data(), own_positions.size(), size_t(0));
        bindSavedColumns(own_positions);
    }

    if (!parameters->isRowStoreEnabled() || data->sample_block.columns() == 0)
        data->row_store_state = RowStoreState::Disabled;

    JoinCommon::createMissedColumns(sample_block_with_columns_to_add);

    size_t disjuncts_num = clauses.size();
    /// Publish the row store layout before any `FillingRightJoinSide` thread can call `addBlockToJoin`.
    initRowStore(data->sample_block);
    std::vector<Sizes> key_sizes;
    key_sizes.reserve(disjuncts_num);

    std::optional<Type> selected_join_method;
    auto set_join_method = [&](Type current_join_method)
    {
        if (!selected_join_method)
            selected_join_method = current_join_method;
        else if (*selected_join_method != current_join_method)
            selected_join_method = mergeJoinMethods(*selected_join_method, current_join_method);
    };

    for (const auto & clause_keys : keys_in_right_table_keys)
    {
        ColumnRawPtrs key_columns = JoinCommon::extractKeysForJoin(right_table_keys, clause_keys);

        if (strictness == JoinStrictness::Asof)
        {
            chassert(disjuncts_num == 1);

            /// @note ASOF JOIN is not INNER. It's better avoid use of 'INNER ASOF' combination in messages.
            /// In fact INNER means 'LEFT SEMI ASOF' while LEFT means 'LEFT OUTER ASOF'.
            if (!isLeft(kind) && !isInner(kind))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Wrong ASOF JOIN type. Only ASOF and LEFT ASOF joins are supported");

            if (key_columns.size() <= 1)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ASOF join with hash algorithm needs at least one equi-join column");

            size_t asof_size = 0;
            asof_type = SortedLookupVectorBase::getTypeSize(*key_columns.back(), asof_size);
            key_columns.pop_back();

            /// this is going to set up the appropriate hash table for the direct lookup part of the join
            /// However, this does not depend on the size of the asof join key (as that goes into the BST)
            /// Therefore, add it back in such that it can be extracted appropriately from the full stored
            /// key_columns and key_sizes
            auto & asof_key_sizes = key_sizes.emplace_back();
            selected_join_method = chooseMethod(key_columns, asof_key_sizes);
            asof_key_sizes.push_back(asof_size);
        }
        else
        {
            /// Choose data structure to use for JOIN.
            auto current_join_method = chooseMethod(key_columns, key_sizes.emplace_back());
            if (low_cardinality_method)
            {
                current_join_method = *low_cardinality_method;
                LOG_TRACE(log, "Using a dictionary-aware hash map for the single LowCardinality join key");
            }
            set_join_method(current_join_method);
        }
    }

    if (!selected_join_method)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "HashJoin cannot choose JOIN method without keys");

    use_set_maps = canUseSetMaps();
    if (parameters->settings.enable_packed_string_keys_in_hash_join && *selected_join_method == Type::key_string)
    {
        selected_join_method = Type::key_packed_string;
        LOG_TRACE(log, "{}Using packed keys for the single String join key", instance_log_id);
    }

    const auto maps_kind = getMapsKind();
    data->tables.reserve(disjuncts_num);
    for (auto & clause_key_sizes : key_sizes)
    {
        auto & table_budget = data->growth_budget.addTable();
        data->tables.push_back(
            std::make_unique<HashJoinTable>(
                *selected_join_method,
                std::move(clause_key_sizes),
                kind,
                strictness,
                maps_kind,
                build_layout,
                robinHoodMode(*parameters),
                &table_budget));
    }
    chassert(std::ranges::all_of(data->tables, [&](const auto & table) { return table->type() == keyType(); }));

    LOG_TRACE(log, "{}Join hash table type: {}", instance_log_id, keyType());
    LOG_TEST(
        log,
        "{}Keys: {}, datatype: {}, kind: {}, strictness: {}, right header: {}",
        instance_log_id,
        join_spec.formatClauses(),
        keyType(),
        kind,
        strictness,
        right_sample_block.dumpStructure());

    if (use_set_maps)
        LOG_TRACE(log, "Using key-only hash tables: the join never reads a right row");

    /// A 256-bucket map is sized from the estimate, or every bucket rehashes its way up from 256 cells. A serial map
    /// is not: sized from the estimate, it lands on a worse load factor than the grower picks. The cached size counts
    /// the keys of all maps, while each map reserves the whole hint, so a join with several disjuncts does not use it.
    size_t size_hint = reserve_num;
    size_t expected_right_rows = 0;
    if (!size_hint && build_layout.two_level && parameters->spec->hasOneClause())
    {
        if (const auto hint = getSizeHint(stats_collecting_params.build))
        {
            size_hint = hint->ht_size;
            expected_right_rows = hint->source_rows;
        }
    }
    data->growth_budget.configure(
        data->total_bytes, expected_right_rows, data->tables.front()->cellSize(), NUM_HASH_TABLE_BUCKETS, build_layout.num_slots);
    const size_t keys_to_reserve
        = capReserveAtSpillBudget(size_hint, parameters->max_bytes_before_external_join, data->tables.front()->cellSize());
    for (auto & table : data->tables)
        table->reserve(keys_to_reserve);

    /// `bucket_bytes` only accumulates insert deltas, so seed it with what `create` allocated.
    recomputeBucketBytes();

    if (join_spec.mixed)
    {
        const auto & predicate = *join_spec.mixed;
        auto & condition = mixed_condition.emplace();
        condition.actions = predicate.actions;

        ActionsDAG::InputPositions identity_positions;
        auto predicate_input = predicate.inputs.begin();
        for (const auto & required_column : predicate.actions->getRequiredColumnsWithTypes())
        {
            JoinColumnSource source = *predicate_input;
            ++predicate_input;

            if (source.side == JoinTableSide::Right)
            {
                source.position = getSavedPosition(source.position);
                /// `buildAdditionalFilter` copies the stored column into a column of the required type,
                /// so a stored column of another type would be read through a mismatched `IColumn` interface.
                const auto & stored = data->sample_block.getByPosition(source.position);
                if (!stored.type->equals(*required_column.type))
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Column {} required by the mixed JOIN ON condition has type {}, "
                        "but the stored right column {} has type {}",
                        required_column.name,
                        required_column.type->getName(),
                        stored.name,
                        stored.type->getName());
            }

            condition.sources.push_back(source);
            identity_positions.emplace_back(condition.input_header.columns());
            condition.input_header.insert(ColumnWithTypeAndName(nullptr, required_column.type, required_column.name));
        }
        condition.input_positions = predicate.actions->getInputPositions(condition.input_header, identity_positions);
    }

    checkTypesOfClauseColumns(*join_spec.left_header, /*check_conditions=*/ false);

    /// The thread passes allocations to the query only past `max_untracked_memory`, so the small allocations of the
    /// tables may not be charged yet. Flush them so the query's limit applies now.
    CurrentThread::flushUntrackedMemory();
    CurrentMemoryTracker::check();
}

size_t HashJoin::NullMapHolder::allocatedBytes() const
{
    if (!column)
        return 0;
    size_t rows = column->size();
    if (rows == 0)
        return 0;
    if (rows < selector_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The column size is smaller than the cached size");
    return column->allocatedBytes() * selector_rows / rows;
}

static HashJoin::Type chooseMethod(const ColumnRawPtrs & key_columns, Sizes & key_sizes)
{
    using Type = HashJoin::Type;

    size_t keys_size = key_columns.size();

    if (keys_size == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "HashJoin cannot choose JOIN method without keys");

    bool all_fixed = true;
    size_t keys_bytes = 0;
    key_sizes.resize(keys_size);
    for (size_t j = 0; j < keys_size; ++j)
    {
        if (!key_columns[j]->isFixedAndContiguous())
        {
            all_fixed = false;
            break;
        }
        key_sizes[j] = key_columns[j]->sizeOfValueIfFixed();
        keys_bytes += key_sizes[j];
    }

    /// If there is one numeric key that fits in 64 bits
    if (keys_size == 1 && key_columns[0]->isNumeric())
    {
        size_t size_of_field = key_columns[0]->sizeOfValueIfFixed();
        /// The loop above bails out before assigning `key_sizes` for a `LowCardinality` column.
        key_sizes[0] = size_of_field;
        if (size_of_field == 1)
            return Type::key8;
        if (size_of_field == 2)
            return Type::key16;
        if (size_of_field == 4)
            return Type::key32;
        if (size_of_field == 8)
            return Type::key64;
        if (size_of_field == 16)
            return Type::keys128;
        if (size_of_field == 32)
            return Type::keys256;
        /// The 512-bit numbers have no method of their own.
        if (size_of_field == 64)
            return Type::hashed;
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Numeric column has sizeOfField not in 1, 2, 4, 8, 16, 32, 64.");
    }

    /// If the keys fit in N bits, we will use a hash table for N-bit-packed keys
    if (all_fixed && keys_bytes <= 4)
        return Type::keys32;
    if (all_fixed && keys_bytes <= 8)
        return Type::keys64;
    if (all_fixed && keys_bytes <= 16)
        return Type::keys128;
    if (all_fixed && keys_bytes <= HashJoin::max_packed_keys_bytes)
        return Type::keys256;

    /// If there is single string key, use hash table of it's values.
    if (keys_size == 1)
    {
        auto is_string_column = [](const IColumn * column_ptr) -> bool
        {
            if (const auto * lc_column_ptr = typeid_cast<const ColumnLowCardinality *>(column_ptr))
                return typeid_cast<const ColumnString *>(lc_column_ptr->getDictionary().getNestedColumn().get());
            return typeid_cast<const ColumnString *>(column_ptr);
        };

        const auto * key_column = key_columns[0];
        if (is_string_column(key_column)
            || (isColumnConst(*key_column) && is_string_column(assert_cast<const ColumnConst *>(key_column)->getDataColumnPtr().get())))
            return Type::key_string;
    }

    if (keys_size == 1 && typeid_cast<const ColumnFixedString *>(key_columns[0]))
        return Type::key_fixed_string;

    /// Otherwise, will use set of cryptographic hashes of unambiguously serialized values.
    return Type::hashed;
}

/// If the column is a single non-nullable LowCardinality key, return the dictionary-aware map type
/// to use for it. LowCardinality(Nullable(T)) and wide numeric dictionaries fall back to the regular
/// (materialized) path. Mirrors the single-LowCardinality branch of AggregatedDataVariants::chooseMethod.
static std::optional<HashJoin::Type> tryGetLowCardinalityMethod(const ColumnPtr & column)
{
    using Type = HashJoin::Type;

    const auto * low_cardinality_column = typeid_cast<const ColumnLowCardinality *>(column.get());
    if (!low_cardinality_column)
        return {};

    if (low_cardinality_column->getDictionary().nestedColumnIsNullable())
        return {};

    const auto * nested = low_cardinality_column->getDictionary().getNestedNotNullableColumn().get();

    /// Numeric keys are intentionally not routed here. A materialized numeric key uses the key* maps,
    /// which (with `enable_join_fixed_hash_table_conversion`) convert a dense small range to a
    /// `range*_key*` FixedHashMap after build and can publish the shared fixed-hash-table runtime
    /// filter; the dictionary-aware map skips both for no measurable gain. The benefit of the
    /// dictionary-aware map is concentrated on variable-length string keys.
    if (typeid_cast<const ColumnString *>(nested))
        return Type::low_cardinality_key_string;
    if (typeid_cast<const ColumnFixedString *>(nested))
        return Type::low_cardinality_key_fixed_string;

    return {};
}

bool HashJoin::preferUseMapsAll() const
{
    /// RIGHT ANTI emits every row of an unmatched key, except for `EXCEPT DISTINCT`, which emits one.
    const bool right_anti_emits_all_rows = kind == JoinKind::Right && strictness == JoinStrictness::Anti
        && parameters->spec->set_operation != JoinSetOperation::ExceptDistinct;

    return all_join_was_promoted_to_right_any // It means that we built hash tables for ALL strictness, but upon finishing found out that we can switch to RIGHT ANY.
                                              // In this case we still have to use ALL maps.
        || parameters->spec->mixed.has_value()
        || right_anti_emits_all_rows;
}

/// A set map answers whether a key is present and nothing else, so it fits exactly those joins whose
/// result can never contain a value taken from a right row.
bool HashJoin::canUseSetMaps() const
{
    if (!parameters->settings.enable_join_key_only_hash_tables)
        return false;

    /// A mixed join expression is evaluated against the right rows themselves.
    if (preferUseMapsAll() || parameters->spec->mixed)
        return false;

    /// `StorageJoin` reads its rows back out of the maps, both to `SELECT` from the table and for
    /// `joinGet`.
    if (parameters->hasPreparedStorage())
        return false;

    /// INNER ANY emits one left row per key, so it needs only the keys when no right column is selected. With several
    /// disjuncts two left rows can reach the same right row through different keys, so the join marks the row itself.
    if (kind == JoinKind::Inner && strictness == JoinStrictness::Any)
        return parameters->spec->hasOneClause() && sample_block_with_columns_to_add.columns() == 0;

    if (kind != JoinKind::Left)
        return false;

    /// LEFT ANTI emits a left row only when its key is missing, and fills the right columns with
    /// defaults, so no right row is ever read whatever is selected from the right side.
    if (strictness == JoinStrictness::Anti)
        return true;

    /// LEFT SEMI emits the matched left row alone, so it qualifies when nothing of the right side
    /// besides the join keys - which are taken from the left row - is selected.
    return strictness == JoinStrictness::Semi && sample_block_with_columns_to_add.columns() == 0;
}

/// A set map holds no reference into a right block, so the blocks it was built from are not needed - but
/// the algorithm wrapping this join may still take them back out with `releaseJoinedBlocks`, and then
/// they have to be there. Only the wrapper knows, and it says so; `join_algorithm` does not, because it
/// lists what may be chosen rather than what was.
bool HashJoin::mustKeepRightBlocks() const
{
    return right_blocks_may_be_taken;
}

/// The blocks a set map keeps only for another algorithm are needed while that algorithm can still
/// take them - which is until the build phase ends: `JoinSwitcher` and `SpillingHashJoin` both take
/// them out of `addBlockToJoin`, and `GraceHashJoin` while it rebuckets one. Once the wrapper has
/// settled on this join, they are dead weight for the whole probe phase, so it says so and they go.
void HashJoin::dropRightBlocksKeptForAnotherAlgorithm()
{
    if (!data || getMapsKind() != JoinMapsKind::Set)
        return;

    /// A nullmap holds a raw pointer into a stored block, and the non-joined stream reads the block
    /// through it. Both nullmaps are only stored for a RIGHT or FULL join, which never gets a set
    /// map, so this holds today - it is here so that the drop stays honest if that ever changes.
    if (!data->build_streams.front().nullmaps.empty())
        return;

    doDebugAsserts();
    for (auto & stored_columns : data->build_streams.front().columns)
    {
        data->subBytes(data->allocated_size, stored_columns.allocatedBytes());
        /// No cell refers to the block, but null the index entry anyway, so that a stale reference
        /// trips the chassert in `StoredColumnsIndex::at` rather than reading freed memory.
        data->stored_columns_index->clearEntry(stored_columns.block_no);
    }
    data->build_streams.front().columns.clear();
    doDebugAsserts();
}

JoinMapsKind HashJoin::getMapsKind() const
{
    if (preferUseMapsAll())
        return JoinMapsKind::All;
    if (use_set_maps)
        return JoinMapsKind::Set;
    return JoinMapsKind::Default;
}

HashJoin::Type HashJoin::keyType() const
{
    return data->tables.front()->type();
}

bool HashJoin::alwaysReturnsEmptySet() const
{
    return isEmptyForEmptyRightSide(getKind(), getStrictness()) && data->rows_to_join == 0;
}

size_t HashJoin::getTotalRowCount() const
{
    if (!data)
        return 0;

    return data->keys();
}

void HashJoin::recomputeBucketBytes()
{
    size_t res = 0;
    for (const auto & table : data->tables)
        res += table->arenaBytes() + table->bufferBytes();

    data->setBytes(data->bucket_bytes, res);
}

void HashJoin::doDebugAsserts() const
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    /// Build streams append to their own lists with no shared lock. Walking every
    /// build stream here races with those pushes (TSan) and can disagree with the atomics.
    if (data->build_streams.size() > 1 && !build_phase_finished)
        return;

    size_t debug_allocated_size = 0;
    for (const auto & build_stream : data->build_streams)
        for (const auto & columns : build_stream.columns)
            debug_allocated_size += columns.allocatedBytes();

    if (data->allocated_size != debug_allocated_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "data->allocated_size != debug_allocated_size ({} != {})",
            data->allocated_size.load(std::memory_order_relaxed),
            debug_allocated_size);

    size_t debug_nullmaps_allocated_size = 0;
    for (const auto & build_stream : data->build_streams)
        for (const auto & nullmap : build_stream.nullmaps)
            debug_nullmaps_allocated_size += nullmap.allocatedBytes();

    if (data->nullmaps_allocated_size != debug_nullmaps_allocated_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "data->nullmaps_allocated_size != debug_nullmaps_allocated_size ({} != {})",
            data->nullmaps_allocated_size.load(std::memory_order_relaxed),
            debug_nullmaps_allocated_size);
#endif
}

size_t HashJoin::getTotalByteCount() const
{
    if (!data)
        return 0;

    doDebugAsserts();
    return data->total_bytes.load(std::memory_order_relaxed);
}

void HashJoin::setTotals(Chunk chunk)
{
    /// The `FillingRightJoinSideTransform`s of a parallel build have no totals port, and each calls this concurrently
    /// with a zero-row chunk.
    std::lock_guard lock(totals_mutex);
    IJoin::setTotals(std::move(chunk));
}

StepAnalysisReport HashJoin::getAnalysisReport() const
{
    StepAnalysisReport report;

    if (matched_rows_stats)
    {
        UInt64 right_rows_total = getRightTableRowCount();
        report = buildMatchedRowsReport({
            .left_rows = matched_rows_stats->getInputLeft(),
            .matched_left = matched_rows_stats->getMatchedLeft(),
            .right_rows = right_rows_total,
            .matched_right = matched_rows_stats->getMatchedRight(right_rows_total)});
    }
    else
    {
        MetricList right_metrics;
        right_metrics.emplace_back(MetricKey::Rows, getRightTableRowCount());
        report.push_back({MetricGroupKey::Right, std::move(right_metrics)});
    }

    MetricList hash_table_metrics;
    hash_table_metrics.emplace_back(MetricKey::UniqueKeys, getTotalRowCount());
    hash_table_metrics.emplace_back(MetricKey::Memory, getPeakBuildBytes());
    report.push_back({MetricGroupKey::HashTable, std::move(hash_table_metrics)});

    return report;
}

bool HashJoin::isUsedByAnotherAlgorithm() const
{
    return parameters->settings.isAlgorithmEnabled(JoinAlgorithm::AUTO)
        || parameters->settings.isAlgorithmEnabled(JoinAlgorithm::GRACE_HASH)
        || parameters->max_bytes_before_external_join > 0;
}
bool HashJoin::canRemoveColumnsFromLeftBlock(const JoinParameters & parameters)
{
    return parameters.spec->strictness != JoinStrictness::RightAny;
}

bool HashJoin::canRemoveColumnsFromLeftBlock() const
{
    return canRemoveColumnsFromLeftBlock(*parameters);
}

/// The left columns, the added columns, the right key of an `ASOF` join, and the other required right keys.
VectorWithMemoryTracking<JoinColumnSource> HashJoin::getResultSources() const
{
    VectorWithMemoryTracking<JoinColumnSource> sources;

    const bool removes_left_columns = canRemoveColumnsFromLeftBlock();
    for (size_t position = 0; position < is_left_column_of_result.size(); ++position)
        if (!removes_left_columns || is_left_column_of_result[position])
            sources.push_back({JoinTableSide::Left, position});

    for (size_t position : columns_to_add_positions)
        sources.push_back({JoinTableSide::Right, position});

    const auto asof_key = rightAsofKey();
    if (asof_key)
        sources.push_back({JoinTableSide::Right, *asof_key});

    for (size_t position : required_right_keys_positions)
        if (position != asof_key)
            sources.push_back({JoinTableSide::Right, position});

    return sources;
}

void HashJoin::initRightBlockStructure(Block & saved_block_sample, VectorWithMemoryTracking<size_t> & saved_columns_positions)
{
    bool multiple_disjuncts = !parameters->spec->hasOneClause();
    /// We could remove key columns for LEFT | INNER HashJoin but we should keep them for JoinSwitcher (if any).
    bool save_key_columns = isUsedByAnotherAlgorithm() ||
                            isRightOrFull(kind) ||
                            multiple_disjuncts ||
                            parameters->spec->mixed.has_value();

    if (save_key_columns)
    {
        saved_block_sample = right_table_keys.cloneEmpty();
        saved_columns_positions = right_table_keys_positions;
    }
    else if (const auto asof_key = rightAsofKey())
    {
        /// Save the ASOF key. It is not the last column of `right_table_keys` when an equality reads it too.
        const size_t key = std::ranges::find(right_table_keys_positions, *asof_key) - right_table_keys_positions.begin();
        saved_block_sample.insert(right_table_keys.safeGetByPosition(key));
        saved_columns_positions.push_back(*asof_key);
    }

    /// Save non key columns
    for (size_t i = 0; i < sample_block_with_columns_to_add.columns(); ++i)
    {
        const auto & column = sample_block_with_columns_to_add.getByPosition(i);
        const auto saved = std::ranges::find(saved_columns_positions, columns_to_add_positions[i]);
        if (saved != saved_columns_positions.end())
        {
            saved_block_sample.getByPosition(saved - saved_columns_positions.begin()) = column;
        }
        else
        {
            saved_block_sample.insert(column);
            saved_columns_positions.push_back(columns_to_add_positions[i]);
        }
    }
}

void HashJoin::initRequiredRightKeys(const VectorWithMemoryTracking<bool> & is_right_column_of_result)
{
    const auto & join_spec = parameters->spec;
    const auto & clause = clauses.front();
    for (size_t i = 0; i < clause.right_keys.size(); ++i)
    {
        const size_t right_key = clause.right_keys[i];
        if (!is_right_column_of_result[right_key] || std::ranges::contains(required_right_keys_positions, right_key))
            continue;

        auto key = right_sample_block.getByPosition(right_key);
        /// A key of a table of the `Join` engine that `USING` promotes is `Nullable` in the result.
        const auto & result_type = join_spec->right_header->getByPosition(right_key).type;
        if (!key.type->equals(*result_type))
        {
            key.type = result_type;
            key.column = nullptr;
        }

        required_right_keys.insert(std::move(key));
        required_right_keys_positions.push_back(right_key);
        required_right_keys_sources.push_back(clause.left_keys[i]);
    }
}

/// A float key also matches a left key with the other sign of zero, so it is read from the right row. The other keys move
/// with it to keep the key order that `MergeJoin` emits, which `JoinSwitcher` can switch to.
void HashJoin::moveKeysThatCannotBeRestoredFromLeft()
{
    const auto is_asof_key = [&](size_t i) { return required_right_keys_positions[i] == rightAsofKey(); };

    bool has_float_key = false;
    for (size_t i = 0; i < required_right_keys.columns(); ++i)
        has_float_key |= !is_asof_key(i) && hasTypeThatCanContainFloat(required_right_keys.getByPosition(i).type);
    if (!has_float_key)
        return;

    Block restorable_keys;
    VectorWithMemoryTracking<size_t> restorable_keys_positions;
    VectorWithMemoryTracking<size_t> restorable_keys_sources;
    for (size_t i = 0; i < required_right_keys.columns(); ++i)
    {
        const size_t right_key = required_right_keys_positions[i];
        if (is_asof_key(i))
        {
            restorable_keys.insert(required_right_keys.getByPosition(i));
            restorable_keys_positions.push_back(right_key);
            restorable_keys_sources.push_back(required_right_keys_sources[i]);
        }
        else if (!std::ranges::contains(columns_to_add_positions, right_key))
        {
            sample_block_with_columns_to_add.insert(right_sample_block.getByPosition(right_key));
            columns_to_add_positions.push_back(right_key);
        }
    }

    required_right_keys = std::move(restorable_keys);
    required_right_keys_positions = std::move(restorable_keys_positions);
    required_right_keys_sources = std::move(restorable_keys_sources);
}

std::optional<size_t> HashJoin::rightAsofKey() const
{
    if (strictness != JoinStrictness::Asof)
        return {};
    return clauses.front().right_keys.back();
}

std::optional<size_t> HashJoin::requiredAsofKey() const
{
    const auto asof_key = rightAsofKey();
    if (!asof_key)
        return {};
    const auto required = std::ranges::find(required_right_keys_positions, *asof_key);
    if (required == required_right_keys_positions.end())
        return {};
    return required - required_right_keys_positions.begin();
}

void HashJoin::bindSavedColumns(const VectorWithMemoryTracking<size_t> & build_positions)
{
    const auto & positions = data->saved_columns_positions;
    saved_positions.assign(right_sample_block.columns(), std::nullopt);
    for (size_t right_position = 0; right_position < right_sample_block.columns(); ++right_position)
    {
        const auto saved = std::ranges::find(positions, build_positions[right_position]);
        if (saved != positions.end())
            saved_positions[right_position] = saved - positions.begin();
    }

    columns_to_add_saved_positions.clear();
    for (size_t right_position : columns_to_add_positions)
        columns_to_add_saved_positions.push_back(getSavedPosition(right_position));
}

size_t HashJoin::getSavedPosition(size_t right_position) const
{
    const auto & saved = saved_positions[right_position];
    if (!saved)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The join does not save column {} of the right header [{}]", right_position, right_sample_block.dumpNames());
    return *saved;
}

void HashJoin::materializeColumnsFromLeftBlock(Block & block) const
{
    /** If you use FULL or RIGHT JOIN, then the columns from the "left" table must be materialized.
      * Because if they are constants, then in the "not joined" rows, they may have different values
      *  - default values, which can differ from the values of these constants.
      */
    if (kind == JoinKind::Right || kind == JoinKind::Full)
    {
        materializeBlockInplace(block);
    }
}

/// A row store is worth building when reading one output row's payload from it takes at least this
/// many fewer cache misses than reading it column by column.
static constexpr size_t MIN_CACHE_MISSES_SAVED_BY_ROW_STORE = 2;

void HashJoin::initRowStore(const Block & block)
{
    /// Skip initializing if it's already initialized or disabled.
    if (data->row_store_state != RowStoreState::Enabled)
        return;

    /// Skip using row store when the right table rerange optimization could get triggered.
    /// TODO: allow row store when right table could get reranged and build the reranged table
    /// based on the row store instead.
    if (isRightTableRerangeEnabled())
    {
        data->row_store_state = RowStoreState::Disabled;
        return;
    }

    /// Extract columns suitable for row store.
    const Block & block_to_save = block;
    const auto & columns = block_to_save.getColumns();
    const auto types = block_to_save.getDataTypes();
    const auto & saved_columns_positions = data->saved_columns_positions;
    const std::optional<size_t> asof_key = rightAsofKey();
    ColumnAccessIndexes access_indexes;
    access_indexes.reserve(columns.size());
    Columns row_store_columns;
    DataTypes row_store_types;
    size_t remaining_columns = 0;

    /// A candidate chosen at planning goes to the row store if it arrives as a plain column
    /// and is later reconstructed in the output. A tuple is plain only if every element is.
    auto is_wrapped = [&](const IColumn & column)
    {
        bool has_wrapped_subcolumn = false;
        column.forEachSubcolumnRecursively([&](const IColumn & subcolumn)
        {
            if (typeid_cast<const ColumnReplicated *>(&subcolumn) || subcolumn.isSparse())
                has_wrapped_subcolumn = true;
        });
        return has_wrapped_subcolumn || typeid_cast<const ColumnReplicated *>(&column) || column.isSparse();
    };
    auto can_be_in_row_store = [&](size_t saved_position)
    {
        const size_t right_position = saved_columns_positions[saved_position];
        return std::ranges::binary_search(parameters->row_store_candidate_columns, right_position)
            && !is_wrapped(*columns[saved_position])
            && (std::ranges::contains(columns_to_add_positions, right_position) || right_position == asof_key);
    };

    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (can_be_in_row_store(i))
        {
            access_indexes.push_back({ColumnAccessIndex::Type::RowStore, row_store_columns.size()});
            row_store_columns.push_back(columns[i]);
            row_store_types.push_back(types[i]);
        }
        else
        {
            access_indexes.push_back({ColumnAccessIndex::Type::Columns, remaining_columns});
            ++remaining_columns;
        }
    }

    RowDataStore::RowLayoutPtr layout = RowDataStore::computeLayout(row_store_columns, row_store_types);

    if (RowDataStore::cacheMissReduction(*layout) < MIN_CACHE_MISSES_SAVED_BY_ROW_STORE)
    {
        data->row_store_state = RowStoreState::Disabled;
        return;
    }

    data->row_store_state = RowStoreState::Initialized;
    data->row_store_layout = std::move(layout);
    data->column_access_indexes = std::move(access_indexes);

    LOG_DEBUG(log, "{}Initialized Row store with {} columns", instance_log_id, row_store_columns.size());
}

Block HashJoin::prepareRightBlock(
    const Block & block, const Block & saved_block_sample_, const VectorWithMemoryTracking<size_t> & saved_columns_positions)
{
    Block prepared_block = JoinCommon::materializeColumnsFromRightBlock(block, saved_block_sample_, saved_columns_positions);
    return selectColumns(prepared_block, saved_columns_positions);
}

bool HashJoin::addChunk(Chunk chunk, JoinBuildContext context)
{
    return addBlockToJoin(makeRightBlock(std::move(chunk)), context);
}

bool HashJoin::addBlockToJoin(const Block & source_block, JoinBuildContext context)
{
    return addBlockToJoinImpl(source_block, context, /*is_saved_block=*/ false);
}

bool HashJoin::addSavedBlockToJoin(const Block & saved_block, JoinBuildContext context)
{
    return addBlockToJoinImpl(saved_block, context, /*is_saved_block=*/ true);
}

bool HashJoin::addBlockToJoinImpl(const Block & source_block, JoinBuildContext context, bool is_saved_block)
{
    if (!data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Join data was released");

    const auto & saved_columns_positions = data->saved_columns_positions;
    const size_t expected_columns = is_saved_block ? saved_columns_positions.size() : right_sample_block.columns();
    if (source_block.columns() != expected_columns)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A right block of a hash join has columns [{}], expected {} columns of [{}]",
            source_block.dumpNames(), expected_columns, (is_saved_block ? data->sample_block : right_sample_block).dumpNames());

    /// The position in `source_block` of a column of the right header.
    const auto source_position = [&](size_t right_position)
    {
        return is_saved_block ? getSavedPosition(right_position) : right_position;
    };

    VectorWithMemoryTracking<size_t> saved_columns_in_source;
    saved_columns_in_source.reserve(saved_columns_positions.size());
    for (size_t saved_position = 0; saved_position < saved_columns_positions.size(); ++saved_position)
        saved_columns_in_source.push_back(is_saved_block ? saved_position : saved_columns_positions[saved_position]);

    const Block block = JoinCommon::materializeColumnsFromRightBlock(source_block, data->sample_block, saved_columns_in_source);
    ScatteredBlock::Selector selector(block.rows());

    /// RowRef::row_no is UInt32 (not size_t) for hash table Cell memory efficiency.
    /// It's possible to split bigger blocks and insert them by parts here. But it would be a dead code.
    if (unlikely(selector.size() > std::numeric_limits<decltype(RowRef::row_no)>::max()))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Too many rows in right table block for HashJoin: {}", selector.size());

    /** We do not allocate memory for stored blocks inside HashJoin, only for hash table.
      * In case when we have all the blocks allocated before the first `addBlockToJoin` call, will already be quite high.
      * In that case memory consumed by stored blocks will be underestimated.
      * The first build thread takes the sample; a later one would include the blocks stored before it.
      */
    if (Int64 unset = 0; !memory_usage_before_adding_blocks.load(std::memory_order_relaxed))
        memory_usage_before_adding_blocks.compare_exchange_strong(unset, JoinCommon::getCurrentQueryMemoryUsage(), std::memory_order_relaxed);

    /// The prepared key columns by their positions in the right header. A key of several clauses is prepared once.
    Columns all_key_columns(right_sample_block.columns());
    for (const auto & clause : clauses)
    {
        for (size_t right_key : clause.right_keys)
        {
            if (all_key_columns[right_key])
                continue;

            const auto & column = block.getByPosition(source_position(right_key)).column;
            auto prepared_key_column = removeSpecialRepresentations(column->convertToFullColumnIfConst());
            /// Keep the dictionary for the single-LowCardinality-column maps; their key getter needs it.
            if (!isLowCardinalityType(keyType()))
                prepared_key_column = prepared_key_column->convertToFullColumnIfLowCardinality();
            /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
            all_key_columns[right_key] = replaceNegativeZeros(prepared_key_column);
        }
    }

    if (strictness == JoinStrictness::Asof)
    {
        chassert(kind == JoinKind::Left || kind == JoinKind::Inner);

        /// Filter out rows with NULLs in ASOF key, nulls are not joined with anything since they are not comparable
        /// We support only INNER/LEFT ASOF join, so rows with NULLs never return from the right joined table.
        /// So filter them out here not to handle in implementation.
        const size_t asof_key = clauses.front().right_keys.back();
        const auto & asof_column = block.getByPosition(source_position(asof_key));

        if (asof_column.type->isNullable())
        {
            /// filter rows with nulls in asof key
            if (const auto * asof_const_column = typeid_cast<const ColumnConst *>(asof_column.column.get()))
            {
                if (asof_const_column->isNullAt(0))
                    return false;
            }
            else if (auto asof_null_map = assert_cast<const ColumnNullable &>(*all_key_columns[asof_key]).tryGetNullMapData())
            {
                /// A column without a null map has no NULLs.
                const auto & asof_column_nullable = *asof_null_map;

                auto new_selector = ScatteredBlock::Indexes::create();
                auto & new_selector_data = new_selector->getData();

                /// Intersect with the original selector to keep only rows that
                /// both belong to this partition and have a non-NULL ASOF key
                for (size_t r : selector)
                    if (!asof_column_nullable[r])
                        new_selector_data.push_back(r);

                selector = ScatteredBlock::Selector(std::move(new_selector));
            }
        }
    }

    const size_t rows = selector.size();

    Block block_to_save = selectColumns(block, saved_columns_in_source);
    /// A parallel build stores copies of narrow rows, made here on a build stream (`shrinkToFit` copies every column).
    /// The producer then reuses its memory instead of faulting in fresh memory for every block.
    if ((build_layout.num_slots > 1 && !useZeroCopyApproach(block)) || shrink_blocks.load(std::memory_order_relaxed))
        block_to_save = block_to_save.shrinkToFit();

    const auto maps_kind = getMapsKind();
    if (context.getNumStreams() > data->build_streams.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Too many HashJoin build streams: {}, capacity {}",
            context.getNumStreams(),
            data->build_streams.size());
    auto & build_stream = data->build_streams[context.getStream()];

    size_t total_rows = 0;
    size_t total_bytes = 0;
    {
        if (storage_join_lock)
            throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "addBlockToJoin called when HashJoin locked to prevent updates");

        assertBlocksHaveEqualStructureAllowReplicated(data->sample_block, block_to_save, "joined block");

        Columns columns;
        RowDataStorePtr row_store;
        if (data->row_store_state == RowStoreState::Initialized)
        {
            auto [row_store_columns, remaining_columns] = extractRowStoreColumns(block_to_save, data->column_access_indexes);
            columns = std::move(remaining_columns);
            row_store = RowDataStore::create(data->row_store_layout, row_store_columns);
        }
        else
            columns = block_to_save.getColumns();

        doDebugAsserts();
        /// Register the block and account for it while a local list still owns it: `splice` cannot throw,
        /// so the build stream's list, `data->allocated_size` and `data->rows_to_join` always describe the same set
        /// of stored blocks. Same ordering as `tryRerangeRightTableDataImpl`; a list node keeps its address.
        StoredBlocksList new_block;
        new_block.emplace_back(std::move(columns), std::move(selector), std::move(row_store));
        auto * stored_columns = &new_block.back();
        size_t data_allocated_bytes = stored_columns->allocatedBytes();
        stored_columns->block_no = data->stored_columns_index->add(stored_columns);
        data->addBytes(data->allocated_size, data_allocated_bytes);
        data->rows_to_join.fetch_add(rows, std::memory_order_relaxed);
        data->growth_budget.addStoredBlock(rows, data_allocated_bytes);
        build_stream.columns.splice(build_stream.columns.end(), new_block);
        doDebugAsserts();

        bool flag_per_row = needUsedFlagsForPerRightTableRow();

        /// NullMapHolder stores a raw pointer to stored_columns. If any clause stores a nullmap
        /// referencing this block we must not pop the block later
        bool nullmap_stored_for_block = false;

        /// The per-row used flags of the stored block are initialized on the first clause only:
        /// their content does not depend on the inserts, and JoinUsedFlags expects one entry per block.
        bool per_row_flags_initialized = false;

        for (size_t onexpr_idx = 0; onexpr_idx < clauses.size(); ++onexpr_idx)
        {
            const auto & clause = clauses[onexpr_idx];
            ColumnRawPtrs key_columns;
            for (size_t right_key : clause.right_keys)
                key_columns.push_back(all_key_columns[right_key].get());

            /// We will insert to the map only keys, where all components are not NULL.
            std::optional<NullMapView> null_map;
            ColumnPtr null_map_holder = extractNestedColumnsAndNullMap(key_columns, null_map);

            /// If RIGHT or FULL save blocks with nulls for NotJoinedBlocks
            UInt8 save_nullmap = 0;
            if (isRightOrFull(kind) && null_map)
            {
                /// Only check rows belonging to this partition's selector
                for (size_t r : stored_columns->selector)
                {
                    if ((*null_map)[r])
                    {
                        save_nullmap = 1;
                        break;
                    }
                }
            }

            auto join_mask_col = JoinCommon::getColumnAsMask(
                block, clause.right_condition ? std::optional(source_position(*clause.right_condition)) : std::nullopt);
            /// Save blocks that do not hold conditions in ON section
            ColumnUInt8::MutablePtr not_joined_map = nullptr;
            bool has_right_not_joined = false;
            if (!flag_per_row && isRightOrFull(kind) && join_mask_col.getKind() != JoinCommon::JoinMask::Kind::AllTrue)
            {
                ///  - build mask in the source block row space
                ///  - set bits only for rows that belong to THIS slot (by selector)
                not_joined_map = ColumnUInt8::create(block.rows(), static_cast<UInt8>(0));
                const auto & sel = stored_columns->selector;

                auto mark_if_needed = [&](size_t row)
                {
                    if (!join_mask_col.isRowFiltered(row))
                        return; // ON condition passed -> not "non-joined"
                    if (save_nullmap && (*null_map)[row])
                        return; // already covered by null-keys map
                    not_joined_map->getData()[row] = 1;
                    has_right_not_joined = true;
                };

                for (size_t r : sel)
                    mark_if_needed(r);
            }

            bool is_inserted = false;

            dispatchJoinShape(
                kind,
                strictness,
                maps_kind,
                [&]<JoinKind kind_, JoinStrictness strictness_, typename Maps>()
                {
                    static_assert((strictness_ == JoinStrictness::Asof) == std::is_same_v<Maps, HashJoin::MapsAsof>);
                    const HashJoinTable::InsertSettings settings{
                        .any_take_last_row = anyTakeLastRow(),
                        .enable_software_prefetch = enableSoftwarePrefetch(),
                        .must_keep_right_blocks = mustKeepRightBlocks(),
                        .asof_type = getAsofType(),
                        .asof_inequality = getAsofInequality()};
                    const BuildResult result = data->tables[onexpr_idx]->insert<Maps>(
                        settings,
                        {key_columns, stored_columns->selector, stored_columns->block_no, null_map, join_mask_col},
                        context.getStream(),
                        [&](size_t bytes) { data->addBytes(data->bucket_bytes, bytes); });
                    is_inserted = result.is_inserted;
                    if (!result.all_values_unique)
                        all_values_unique.store(false, std::memory_order_relaxed);

                    if (flag_per_row && !per_row_flags_initialized)
                    {
                        used_flags->reinit<kind_, strictness_, mapsKindOf<Maps>()>(
                            context.getStream(), stored_columns->block_no, stored_columns->blockRows());
                        per_row_flags_initialized = true;
                    }
                });

            if (!flag_per_row && save_nullmap && is_inserted)
            {
                auto & h = build_stream.nullmaps.emplace_back(stored_columns, null_map_holder);
                data->addBytes(data->nullmaps_allocated_size, h.allocatedBytes());
                nullmap_stored_for_block = true;
            }

            if (!flag_per_row && not_joined_map && has_right_not_joined)
            {
                auto & h = build_stream.nullmaps.emplace_back(stored_columns, std::move(not_joined_map));
                data->addBytes(data->nullmaps_allocated_size, h.allocatedBytes());
                nullmap_stored_for_block = true;
            }

            /// Whether anything that outlives the build phase still points into the block. Per-row used
            /// flags are keyed by the stored block, so they keep it alive - except on a set map, which is
            /// never `flagged` (see `MapGetter`), so there are no such flags to begin with.
            const bool block_is_referenced
                = is_inserted || nullmap_stored_for_block || (flag_per_row && maps_kind != JoinMapsKind::Set);
            /// Every clause reads its keys out of the block before it goes. Only a set map gets here with
            /// more than one clause: several clauses always mean `flag_per_row`.
            const bool last_clause = onexpr_idx + 1 == clauses.size();

            if (!block_is_referenced && last_clause)
            {
                doDebugAsserts();
                LOG_TRACE(log, "Skipping inserting block with {} rows", rows);
                data->subBytes(data->allocated_size, data_allocated_bytes);
                /// A set map references no block at all, so every block is dropped here even though its
                /// rows did take part in the join and must stay counted.
                if (maps_kind != JoinMapsKind::Set)
                    data->rows_to_join.fetch_sub(rows, std::memory_order_relaxed);
                data->growth_budget.removeStoredBlock(maps_kind != JoinMapsKind::Set ? rows : 0, data_allocated_bytes);
                /// Nothing was inserted, so no refs to this block exist; null the index entry so
                /// that a stale ref trips the chassert in `StoredColumnsIndex::at` in debug builds
                /// (and dereferences nullptr deterministically in release builds) instead of
                /// silently reading freed memory.
                data->stored_columns_index->clearEntry(stored_columns->block_no);
                build_stream.columns.pop_back();
                doDebugAsserts();
            }

            if (context.joinChecksLimits())
            {
                total_rows = getTotalRowCount();
                total_bytes = getTotalByteCount();
                /// total_bytes here is the pre-shrink size (shrink happens below), so this captures the
                /// build high-water mark for free on the path where a shrink can lower it.
                updatePeakBuildBytes(total_bytes);
            }
        }
    }
    if (!context.joinChecksLimits())
        return true;
    shrinkStoredBlocksToFit(total_bytes, /*force_optimize=*/false, context.getStream());
    return parameters->getSizeLimits().check(total_rows, total_bytes, "JOIN", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED);
}

void HashJoin::shrinkStoredBlocksToFit(size_t & total_bytes_in_join, bool force_optimize, size_t stream)
{
    /// The CAS decides once for the whole join; each build stream then rewrites only its own list.
    const auto max_total_bytes_in_join = parameters->getSizeLimits().max_bytes;

    const Int64 current_memory_usage = JoinCommon::getCurrentQueryMemoryUsage();
    const Int64 memory_usage_before = memory_usage_before_adding_blocks.load(std::memory_order_relaxed);
    const Int64 query_memory_usage_delta = current_memory_usage - memory_usage_before;

    if (!force_optimize)
    {
        if (shrink_blocks.load(std::memory_order_relaxed))
        {
            /// Another thread already decided to shrink; catch this build stream up.
            shrinkBuildStreamBlocks(data->build_streams[stream]);
            total_bytes_in_join = getTotalByteCount();
            return;
        }

        const bool should_shrink = max_total_bytes_in_join && total_bytes_in_join > max_total_bytes_in_join / 2;
        if (!should_shrink)
            return;

        bool expected = false;
        if (!shrink_blocks.compare_exchange_strong(expected, true, std::memory_order_relaxed))
        {
            shrinkBuildStreamBlocks(data->build_streams[stream]);
            total_bytes_in_join = getTotalByteCount();
            return;
        }
    }
    else
        data->build_streams[stream].shrink_done = false; /// Only `StorageJoin` forces, and its join has one build stream.

    LOG_DEBUG(
        log,
        "Shrinking stored blocks, memory consumption is {} {} calculated by join, {} by memory tracker",
        ReadableSize(total_bytes_in_join),
        max_total_bytes_in_join ? fmt::format("/ {}", ReadableSize(max_total_bytes_in_join)) : "",
        ReadableSize(query_memory_usage_delta));

    /// The other build streams catch up on their next call.
    shrinkBuildStreamBlocks(data->build_streams[stream]);
    /// A forced shrink leaves the build stream not done, so a shrink that the limits decide later still rewrites
    /// the blocks stored until then.
    if (force_optimize)
        data->build_streams[stream].shrink_done = false;

    auto new_total_bytes_in_join = getTotalByteCount();
    Int64 new_current_memory_usage = JoinCommon::getCurrentQueryMemoryUsage();

    LOG_DEBUG(
        log,
        "Shrunk stored blocks {} freed ({} by memory tracker), new memory consumption is {} ({} by memory tracker)",
        /// The shrink can also grow the byte count, e.g. when it rewrites blocks into new allocations.
        ReadableSize(static_cast<double>(total_bytes_in_join) - static_cast<double>(new_total_bytes_in_join)),
        ReadableSize(current_memory_usage - new_current_memory_usage),
        ReadableSize(new_total_bytes_in_join),
        ReadableSize(new_current_memory_usage));

    total_bytes_in_join = new_total_bytes_in_join;
}

void HashJoin::shrinkBuildStreamBlocks(BuildStreamData & build_stream)
{
    if (build_stream.shrink_done)
        return;

    /// Each cloneResized below replaces a stored column object in place, so any emit table built by a
    /// prior query (a persistent StorageJoin builds one per SELECT, then OPTIMIZE/insert runs this) is
    /// left with dangling `const IColumn *`. Bump the generation on every exit - including the exception
    /// paths, where some columns were already replaced - so the next probe rebuilds it against the new
    /// columns. invalidateEmitTable only takes a mutex and increments a counter, so it is unwind-safe.
    SCOPE_EXIT({ data->stored_columns_index->invalidateEmitTable(); });

    for (auto & stored_columns : build_stream.columns)
    {
        doDebugAsserts();

        size_t old_size = stored_columns.allocatedBytes();

        try
        {
            for (auto & column : stored_columns.columns)
                column = column->cloneResized(column->size());

            /// `cloneResized` replaces each column with a new object.
            /// The raw pointers in `replicated_columns` pointed at the old objects and are now dangling.
            stored_columns.rebuildReplicatedColumns();
        }
        catch (...)
        {
            /// If cloneResized throws (e.g., due to memory allocation failure or fault injection),
            /// some columns may have already been replaced with shrunk copies while
            /// data->allocated_size still reflects the old sizes. Recalculate to stay consistent.
            /// Also rebuild replicated_columns for columns that were already replaced, to avoid dangling pointers.
            stored_columns.rebuildReplicatedColumns();
            size_t partial_new_size = stored_columns.allocatedBytes();
            if (old_size >= partial_new_size)
                data->subBytes(data->allocated_size, old_size - partial_new_size);
            else
                data->addBytes(data->allocated_size, partial_new_size - old_size);
            data->growth_budget.resizeStoredBlock(old_size, partial_new_size);
            throw;
        }

        size_t new_size = stored_columns.allocatedBytes();

        if (old_size >= new_size)
        {
            if (data->allocated_size.load(std::memory_order_relaxed) < old_size - new_size)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Blocks allocated size value is broken: "
                    "blocks_allocated_size = {}, old_size = {}, new_size = {}",
                    data->allocated_size.load(std::memory_order_relaxed),
                    old_size,
                    new_size);

            data->subBytes(data->allocated_size, old_size - new_size);
        }
        else
            /// Sometimes after clone resized block can be bigger than original
            data->addBytes(data->allocated_size, new_size - old_size);
        data->growth_budget.resizeStoredBlock(old_size, new_size);

        doDebugAsserts();
    }

    build_stream.shrink_done = true;
}

DataTypePtr HashJoin::joinGetCheckAndGetReturnType(const DataTypes & data_types, const String & column_name, bool or_null) const
{
    size_t num_keys = data_types.size();
    if (right_table_keys.columns() != num_keys)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Number of join_keys and number of right table key columns for function joinGet{} don't match: passed {}, should be equal to {}",
            toString(or_null ? "OrNull" : ""),
            toString(num_keys),
            toString(right_table_keys.columns()));

    for (size_t i = 0; i < num_keys; ++i)
    {
        const auto & left_type_origin = data_types[i];
        const auto & [c2, right_type_origin, right_name] = right_table_keys.safeGetByPosition(i);
        auto left_type = removeNullable(recursiveRemoveLowCardinality(left_type_origin));
        auto right_type = removeNullable(recursiveRemoveLowCardinality(right_type_origin));
        if (!left_type->equals(*right_type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Type mismatch in joinGet key {}: "
                "found type {}, while the needed type is {}",
                i,
                left_type->getName(),
                right_type->getName());
    }

    if (!sample_block_with_columns_to_add.has(column_name))
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "StorageJoin doesn't contain column {}", column_name);

    auto elem = sample_block_with_columns_to_add.getByName(column_name);
    if (or_null && JoinCommon::canBecomeNullable(elem.type))
        elem.type = JoinCommon::convertTypeToNullable(elem.type);
    return elem.type;
}

/// TODO: return multiple columns as named tuple
/// TODO: return array of values when strictness == JoinStrictness::All
ColumnWithTypeAndName HashJoin::joinGet(const Block & block, const Block & block_with_columns_to_add) const
{
    bool is_valid = (strictness == JoinStrictness::Any || strictness == JoinStrictness::RightAny) && kind == JoinKind::Left;
    if (!is_valid)
        throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN, "joinGet only supports StorageJoin of type Left Any");
    if (block.columns() != right_table_keys.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "joinGet got {} key arguments for {} keys of the table", block.columns(), right_table_keys.columns());

    /// Two arguments can have one name and two types, so the keys get the names of the table.
    Block keys;
    for (size_t i = 0; i < block.columns(); ++i)
    {
        auto key = block.getByPosition(i);
        key.name = right_table_keys.getByPosition(i).name;
        keys.insert(std::move(key));
    }

    static_assert(
        !MapGetter<JoinKind::Left, JoinStrictness::Any, JoinMapsKind::Default>::flagged,
        "joinGet are not protected from hash table changes between block processing");

    const size_t attribute = sample_block_with_columns_to_add.getPositionByName(block_with_columns_to_add.getByPosition(0).name);
    const VectorWithMemoryTracking<size_t> attribute_saved_position{columns_to_add_saved_positions[attribute]};

    JoinProbe::LeftBlockState left_block_state;
    auto res = HashJoinMethods<JoinKind::Left, JoinStrictness::Any, MapsOne>::joinBlockImpl(
        *this, ScatteredBlock{std::move(keys)}, block_with_columns_to_add, attribute_saved_position, left_block_state,
        /* is_join_get = */ true)->next();
    chassert(res.is_last);
    return res.block.getByPosition(res.block.columns() - 1);
}

void HashJoin::checkTypesOfClauseColumns(const Block & left_block, bool check_conditions) const
{
    const auto check_condition = [](const Block & block, std::optional<size_t> position)
    {
        if (!position)
            return;

        const auto & condition = block.safeGetByPosition(*position);
        if (!condition.type->canBeUsedInBooleanContext())
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "Expected logical expression in JOIN ON section, got unexpected column '{}' of type '{}'",
                condition.name, condition.type->getName());
    };

    for (const auto & clause : clauses)
    {
        for (size_t i = 0; i < clause.left_keys.size(); ++i)
        {
            const auto & left = left_block.safeGetByPosition(clause.left_keys[i]);
            const auto & right = right_sample_block.safeGetByPosition(clause.right_keys[i]);
            const auto left_type = JoinCommon::getComparisonTypeOfKey(left.type);
            const auto right_type = JoinCommon::getComparisonTypeOfKey(right.type);
            if (!left_type->equals(*right_type))
                throw Exception(ErrorCodes::TYPE_MISMATCH,
                    "Type mismatch of columns to JOIN by: {} :: {} at left, {} :: {} at right",
                    left.name, left_type->getName(), right.name, right_type->getName());
        }

        if (check_conditions)
        {
            check_condition(left_block, clause.left_condition);
            check_condition(right_sample_block, clause.right_condition);
        }
    }
}

/// Keeps selector-backed probe continuations inside HashJoin so an unprocessed left suffix
/// is not materialized and resubmitted while preserving the joined-block size limit.
/// It owns the `LeftBlockState` that all the probe calls of its left block share.
class HashJoin::ContinuationResult final : public IJoinResult
{
public:
    ContinuationResult(HashJoin & join_, ScatteredBlock block)
        : join(join_)
    {
        current_result = probe(std::move(block));
    }

    std::optional<Chunk> next() override
    {
        if (!current_result)
            return {};

        auto result = current_result->next();

        if (result.is_last)
        {
            addMatchedRightRows(matched_right_rows, current_result->getMatchedRightRows());

            if (result.next_block)
                current_result = probe(std::move(*result.next_block));
            else
                current_result.reset();
        }

        return Chunk(result.block.getColumns(), result.block.rows());
    }

    [[nodiscard]] std::optional<size_t> getMatchedRightRows() const override
    {
        return matched_right_rows;
    }

private:
    std::unique_ptr<HashJoinResult> probe(ScatteredBlock block)
    {
        auto * filter = join.join_bloom_filter.get();
        left_block_state.probe_hit_rate_sink = filter && filter->isDeciding() ? filter : nullptr;

        std::unique_ptr<HashJoinResult> res;
        const bool joined = dispatchJoinShape(
            join.kind,
            join.strictness,
            join.getMapsKind(),
            [&]<JoinKind kind_, JoinStrictness strictness_, typename Maps>()
            {
                res = HashJoinMethods<kind_, strictness_, Maps>::joinBlockImpl(
                    join, std::move(block), join.sample_block_with_columns_to_add, join.columns_to_add_saved_positions,
                    left_block_state);
            });

        if (!joined)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong JOIN combination: {} {}", join.strictness, join.kind);

        if (filter)
            filter->onProbedBlock();
        return res;
    }

    HashJoin & join;
    JoinProbe::LeftBlockState left_block_state;
    std::unique_ptr<HashJoinResult> current_result;
    std::optional<size_t> matched_right_rows = 0;
};

JoinResultPtr HashJoin::joinChunk(Chunk chunk)
{
    return joinBlock(makeLeftBlock(std::move(chunk)));
}

JoinResultPtr HashJoin::joinBlock(Block block)
{
    if (!data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot join after data has been released");

    countProbeBlock(block.rows());

    checkTypesOfClauseColumns(block, /*check_conditions=*/ true);

    materializeColumnsFromLeftBlock(block);

    return std::make_unique<ContinuationResult>(*this, ScatteredBlock(std::move(block)));
}

void HashJoin::countProbeBlock(size_t rows)
{
    if (stats_collecting_params.match.isCollectionAndUseEnabled() && rows != 0)
    {
        probe_rows.fetch_add(rows, std::memory_order_relaxed);
        probe_blocks.fetch_add(1, std::memory_order_relaxed);
    }
}

void HashJoin::onProbePhaseFinish(std::optional<size_t> matched_right_rows)
{
    if (!stats_collecting_params.match.isCollectionAndUseEnabled())
        return;

    /// A hint for the next run must not fail this one.
    try
    {
        getHashTablesStatistics<HashJoinMatchEntry>().update(
            {.matches = matched_right_rows,
             .probe_rows = probe_rows.load(std::memory_order_relaxed),
             .probe_blocks = probe_blocks.load(std::memory_order_relaxed)},
            stats_collecting_params.match);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

HashJoin::~HashJoin()
{
    if (!data)
    {
        LOG_TEST(log, "{}Join data has been already released", instance_log_id);
        return;
    }

    try
    {
        if (build_phase_finished)
        {
            /// Like `ConcurrentHashJoin`, a parallel build of a fixed-key map leaves no entry: it has nothing to preallocate.
            if (stats_collecting_params.build.isCollectionAndUseEnabled() && keyType() != Type::two_level_key8
                && keyType() != Type::two_level_key16)
            {
                if (const auto ht_size = getTotalRowCount())
                    getHashTablesStatistics<HashJoinEntry>().update(
                        {.ht_size = ht_size, .source_rows = data->rows_to_join}, stats_collecting_params.build);
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    LOG_TEST(
        log,
        "{}Join data is being destroyed, {} bytes and {} rows in hash table",
        instance_log_id,
        getTotalByteCount(),
        getTotalRowCount());
}

HashJoin::RightTableData::RightTableData(const HashJoinBuildLayout & layout)
    : build_streams(layout.num_build_streams)
{
}

size_t HashJoin::RightTableData::keys() const
{
    size_t res = 0;
    for (const auto & table : tables)
        res += table->keys();
    return res;
}

HashJoin::RightTableData::~RightTableData()
{
    /// Freeing takes time per heap allocation more than per byte, and starting the pool takes a fixed time. So the pool
    /// frees only a table of many objects: stored columns, null maps, `ASOF` lookups. Arena chunks double, so arenas are not counted.
    static constexpr size_t PARALLEL_DESTROY_THRESHOLD_OBJECTS = 2000;

    try
    {
        /// A cancelled build never reached `onBuildPhaseFinish`, so its lists may still be per build stream.
        spliceBuildStreamLists();
        auto & stored = build_streams.front();
        const size_t num_blocks = stored.columns.size();
        size_t num_asof_buckets = 0;
        size_t num_asof_keys = 0;
        for (const auto & table : tables)
        {
            const auto work = table->parallelClearWork();
            num_asof_buckets += work.buckets;
            num_asof_keys += work.keys;
        }
        /// Every stored block has the columns of `sample_block`, though a row store keeps several of them in one buffer.
        const size_t num_objects = num_blocks * sample_block.columns() + stored.nullmaps.size() + num_asof_keys;
        /// The planner gives one build stream to a join with the serial layout or with one thread, so its table is freed serially.
        const size_t num_threads = std::min(build_streams.size(), num_blocks + num_asof_buckets);
        if (num_threads <= 1 || num_objects < PARALLEL_DESTROY_THRESHOLD_OBJECTS)
            return;

        /// The jobs refer to these containers. The pool comes after them, so its destructor waits for the jobs first.
        std::vector<StoredBlocksList> sublists(std::min(num_threads, num_blocks));
        for (size_t block = 0; !stored.columns.empty(); ++block)
        {
            auto & sublist = sublists[block % sublists.size()];
            sublist.splice(sublist.end(), stored.columns, stored.columns.begin());
        }
        NullmapList nullmaps = std::move(stored.nullmaps);
        std::vector<std::unique_ptr<Arena>> released_arenas;
        for (auto & table : tables)
            std::ranges::move(table->releaseArenas(), std::back_inserter(released_arenas));

        ThreadPool pool(
            CurrentMetrics::HashJoinDestroyThreads,
            CurrentMetrics::HashJoinDestroyThreadsActive,
            CurrentMetrics::HashJoinDestroyThreadsScheduled,
            num_threads);

        auto schedule = [&pool](auto job) { pool.scheduleOrThrowOnError(attachedJob(ThreadName::HASH_JOIN_DTOR, std::move(job))); };
        auto schedule_destroy = [&schedule](auto & container) { schedule([&container] { auto destroyed = std::move(container); }); };

        for (auto & sublist : sublists)
            schedule_destroy(sublist);
        if (!nullmaps.empty())
            schedule_destroy(nullmaps);
        for (auto & arena : released_arenas)
            schedule_destroy(arena);
        for (auto & table : tables)
            table->clearInParallel(num_threads, schedule);
        pool.wait();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

HashJoin::Halving HashJoin::estimateHalvingHashTables() const
{
    Halving halving;
    for (const auto & table : data->tables)
    {
        for (size_t bucket = 0; bucket < NUM_HASH_TABLE_BUCKETS; ++bucket)
        {
            /// The new buffer has half the cells, so it is as large as the bytes freed.
            const size_t freed = table->bytesFreedByHalvingBucket(bucket);
            halving.freed_bytes += freed;
            halving.peak_bytes = std::max(halving.peak_bytes, freed);
        }
    }
    return halving;
}

void HashJoin::halveHashTables(std::atomic<size_t> & next_bucket)
{
    data->growth_budget.latch();
    const size_t num_buckets = data->tables.size() * NUM_HASH_TABLE_BUCKETS;
    for (size_t bucket = next_bucket.fetch_add(1); bucket < num_buckets; bucket = next_bucket.fetch_add(1))
    {
        if (const size_t freed = data->tables[bucket / NUM_HASH_TABLE_BUCKETS]->halveBucket(bucket % NUM_HASH_TABLE_BUCKETS))
        {
            data->subBytes(data->bucket_bytes, freed);
            ProfileEvents::increment(ProfileEvents::JoinRobinHoodHalvedBuckets);
        }
    }
}

void HashJoin::RightTableData::spliceBuildStreamLists()
{
    auto & stored = build_streams.front();
    for (auto & build_stream : build_streams | std::views::drop(1))
    {
        stored.columns.splice(stored.columns.end(), build_stream.columns);
        std::ranges::move(build_stream.nullmaps, std::back_inserter(stored.nullmaps));
        build_stream.nullmaps.clear();
    }
}

/// Stream from not joined earlier rows of the right table.
/// Based on:
///   - map offsetInternal saved in used_flags for single disjuncts
///   - flags in BlockWithFlags for multiple disjuncts
///
/// For parallel iteration over two-level hash maps, bucket_idx and num_buckets
/// can be specified to process only buckets where (bucket % num_buckets == bucket_idx)
class NotJoinedHash final : public NotJoinedBlocks::RightColumnsFiller
{
public:
    NotJoinedHash(const HashJoin & parent_, UInt64 max_block_size_, bool flag_per_row_)
        : NotJoinedHash(parent_, max_block_size_, flag_per_row_, 0, 1)
    {
    }

    NotJoinedHash(const HashJoin & parent_, UInt64 max_block_size_, bool flag_per_row_,
                  size_t bucket_idx_, size_t num_buckets_)
        : parent(parent_)
        , max_block_size(max_block_size_)
        , flag_per_row(flag_per_row_)
        , bucket_idx(bucket_idx_)
        , num_buckets(num_buckets_)
    {
        if (parent.data == nullptr)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot join after data has been released");

        const Block & saved_block_sample = parent.savedBlockSample();

        NamesAndTypes type_name;
        type_name.reserve(saved_block_sample.columns());
        for (const auto & column : saved_block_sample)
            type_name.emplace_back(column.name, column.type);

        std::vector<size_t> positions(saved_block_sample.columns());
        iota(positions.data(), positions.size(), size_t{0});
        EmitPlan plan = planJoinEmit(*parent.data, positions, type_name, /*with_gather=*/true);
        emit_gather = std::move(plan.gather);
        emit_row_store_row_length = plan.row_store_row_length;
    }

    Block getEmptyBlock() override { return parent.savedBlockSample().cloneEmpty(); }

    size_t fillColumns(MutableColumns & columns_right) override
    {
        size_t rows_added = 0;
        auto fill_callback = [&]<JoinKind, JoinStrictness, typename Maps>()
        {
            /// Only RIGHT and FULL joins have non-joined rows, and those never run on a set map.
            if constexpr (SetJoinMaps<Maps>)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Non-joined right rows cannot be produced from a set map");
            else
                rows_added = fillColumns<Maps>(columns_right);
        };

        const auto maps_kind = parent.getMapsKind();
        if (!dispatchJoinShape(parent.kind, parent.strictness, maps_kind, fill_callback))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unknown JOIN strictness '{}' (must be one of: ANY, ALL, ASOF)", parent.strictness);

        if (!flag_per_row)
            fillNullsFromBlocks(columns_right, rows_added);

        if (auto * stats = parent.matched_rows_stats.get())
        {
            stats->collectNonJoined(rows_added);
            /// `IChunksStream::next` never fills again after an empty fill, so each stream reports its end once
            if (rows_added == 0)
                stats->finishNonJoinedStream(num_buckets);
        }

        return rows_added;
    }

private:
    const HashJoin & parent;
    UInt64 max_block_size;
    bool flag_per_row;
    size_t bucket_idx;
    size_t num_buckets;

    HashJoinTable::Cursor position;
    std::optional<size_t> nulls_position;
    std::optional<HashJoin::StoredBlocksList::const_iterator> used_position;
    size_t used_row = 0;

    std::vector<GatherColumn> emit_gather;
    std::optional<size_t> emit_row_store_row_length;

    [[nodiscard]] bool isBlockInRange(size_t block_no) const
    {
        return num_buckets <= 1 || (block_no % num_buckets) == bucket_idx;
    }

    /// Flat here: a not-joined row is always one inline ref, never a list and never a default.
    void emitOutputs(MutableColumns & columns_right, PaddedSpan<const UInt64> words) const
    {
        const RefWordSelection selection{
            .begin = words.data(), .end = words.data() + words.size(), .rows = words.size(), .shape = RefWordShape::Flat};
        gatherJoinOutputColumns(columns_right, emit_gather, selection, emit_row_store_row_length);
    }

    template <typename Maps>
    size_t fillColumns(MutableColumns & columns_right)
    {
        size_t rows_added = 0;

        PaddedPODArray<UInt64> words;
        words.reserve(max_block_size);

        if (flag_per_row)
        {
            /// parent.data->columns is not partitioned by hash bucket, so distribute the stored
            /// right blocks across streams by their globally unique block_no instead
            if (!used_position.has_value())
                used_position = parent.data->build_streams.front().columns.begin();

            auto end = parent.data->build_streams.front().columns.end();

            for (auto & it = *used_position; it != end && rows_added < max_block_size;)
            {
                const auto & mapped_block = *it;
                if (!isBlockInRange(mapped_block.block_no))
                {
                    ++it;
                    continue;
                }

                const size_t rows = mapped_block.blockRows();
                for (; used_row < rows && rows_added < max_block_size; ++used_row)
                {
                    if (!parent.isUsed(mapped_block.block_no, used_row))
                    {
                        ++rows_added;
                        words.push_back(RowRef(mapped_block.block_no, used_row).encode());
                    }
                }

                if (used_row == rows)
                {
                    used_row = 0;
                    ++it;
                }
            }
        }
        else
            rows_added = parent.data->tables.front()->scanNotJoined<Maps>(
                position, bucket_idx, num_buckets, *parent.used_flags, max_block_size, words);

        emitOutputs(columns_right, words);
        return rows_added;
    }

    void fillNullsFromBlocks(MutableColumns & columns_right, size_t & rows_added)
    {
        /// For parallel iteration, stream bucket_idx takes holders bucket_idx, bucket_idx + num_buckets, ...
        if (!nulls_position.has_value())
            nulls_position = bucket_idx;

        const auto & nullmaps = parent.data->build_streams.front().nullmaps;
        const size_t step = std::max<size_t>(num_buckets, 1);

        size_t nulls_added = 0;

        PaddedPODArray<UInt64> words;
        words.reserve(max_block_size);

        for (size_t & i = *nulls_position; i < nullmaps.size() && rows_added + nulls_added < max_block_size; i += step)
        {
            const auto & holder = nullmaps[i];
            const auto * columns = holder.columns;
            std::optional<NullMapView> nullmap;
            if (holder.column)
                nullmap = assert_cast<const ColumnUInt8 &>(*holder.column).getData();

            /// Iterate only the selector's rows to avoid emitting rows outside this partition.
            for (size_t row : columns->selector)
            {
                if (nullmap && (*nullmap)[row])
                {
                    ++nulls_added;
                    words.push_back(RowRef(columns->block_no, row).encode());
                }
            }
        }

        emitOutputs(columns_right, words);
        rows_added += nulls_added;
    }
};

ChunksStreamPtr HashJoin::getNonJoinedChunks(UInt64 max_block_size) const
{
    return getNonJoinedChunks(max_block_size, 0, 1);
}

bool HashJoin::supportParallelNonJoinedBlocksProcessing() const
{
    return supportParallelJoin() && parameters->settings.parallel_non_joined_rows_processing
        && JoinCommon::hasNonJoinedBlocks(kind, strictness);
}

ChunksStreamPtr HashJoin::getNonJoinedChunks(UInt64 max_block_size, size_t bucket_idx, size_t num_buckets) const
{
    if (!JoinCommon::hasNonJoinedBlocks(kind, strictness) || !data || data->rows_to_join == 0)
        return {};

    const Block result_sample_block = getResultHeader();

    size_t left_columns_count = is_left_column_of_result.size();
    if (canRemoveColumnsFromLeftBlock())
        left_columns_count = std::ranges::count(is_left_column_of_result, true);

    size_t expected_columns_count = left_columns_count + required_right_keys.columns() + sample_block_with_columns_to_add.columns();
    if (expected_columns_count != result_sample_block.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Unexpected number of columns in result sample block: {} expected {} ([{}] = {} left columns + [{}] + [{}])",
                        result_sample_block.columns(), expected_columns_count,
                        result_sample_block.dumpNames(), left_columns_count,
                        sample_block_with_columns_to_add.dumpNames(), required_right_keys.dumpNames());

    bool flag_per_row = needUsedFlagsForPerRightTableRow();

    /// The right columns of the result: the columns to add, then the required keys.
    VectorWithMemoryTracking<size_t> right_positions = columns_to_add_saved_positions;
    for (size_t right_key : required_right_keys_positions)
        right_positions.push_back(getSavedPosition(right_key));

    auto non_joined = std::make_unique<NotJoinedHash>(*this, max_block_size, flag_per_row, bucket_idx, num_buckets);
    return std::make_unique<NotJoinedBlocks>(std::move(non_joined), result_sample_block, left_columns_count, right_positions);
}

void HashJoin::reuseJoinedData(const HashJoin & join, const VectorWithMemoryTracking<size_t> & build_positions)
{
    data = join.data;
    bindSavedColumns(build_positions);
    peak_build_bytes.store(join.peak_build_bytes.load(std::memory_order_relaxed), std::memory_order_relaxed);
    from_storage_join = true;

    bool flag_per_row = needUsedFlagsForPerRightTableRow();
    if (flag_per_row)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "StorageJoin with ORs is not supported");

    dispatchJoinShape(
        kind,
        strictness,
        getMapsKind(),
        [this]<JoinKind kind_, JoinStrictness strictness_, typename Maps>()
        { used_flags->reinit<kind_, strictness_, mapsKindOf<Maps>()>(data->tables.front()->bufferSizeInCells() + 1); });

    if (matched_rows_stats)
        matched_rows_stats->prepareRightFlagsIfNeeded(data->build_streams.front().columns);
}

BlocksList HashJoin::releaseJoinedBlocks(bool restructure)
{
    /// A set map stores the right blocks only for the algorithm that says it may take them. Asking
    /// for them without having said so would hand back an empty list and silently lose the right
    /// side, so say plainly that the join was built for a different contract.
    if (getMapsKind() == JoinMapsKind::Set && !right_blocks_may_be_taken)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Right blocks of a key-only join were asked for, but no algorithm said it would take them");

    LOG_TRACE(
        log, "{}Join data is being released, {} bytes and {} rows in hash table", instance_log_id, getTotalByteCount(), getTotalRowCount());

    if (!data)
        return {};

    const auto column_access_indexes = data->column_access_indexes;

    auto extract_source_blocks = [&](StoredBlocksList && columns_list, const Block & sample_block)
    {
        BlocksList result;
        for (auto & columns : columns_list)
            result.emplace_back(sample_block.cloneWithColumns(materializeStoredBlock(columns, column_access_indexes)));
        return result;
    };

    data->spliceBuildStreamLists();

    VectorWithMemoryTracking<size_t> positions;
    if (restructure && !data->build_streams.front().columns.empty())
        positions = getSavedPositionsOfRightHeader();

    StoredBlocksList right_columns = std::move(data->build_streams.front().columns);
    auto sample_block = std::move(data->sample_block);
    data.reset();
    /// Materializing the blocks below allocates, so it can throw here with `data` already gone.
    fiu_do_on(FailPoints::hash_join_throw_after_data_release,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the join data was released");
    });

    if (!restructure)
        return extract_source_blocks(std::move(right_columns), sample_block);

    BlocksList restored_blocks;
    for (auto & saved_columns : right_columns)
        restored_blocks.emplace_back(
            restoreRightBlock(sample_block, materializeStoredBlock(saved_columns, column_access_indexes), positions));
    return restored_blocks;
}

VectorWithMemoryTracking<size_t> HashJoin::getSavedPositionsOfRightHeader() const
{
    VectorWithMemoryTracking<size_t> positions;
    positions.reserve(right_sample_block.columns());
    for (size_t right_position = 0; right_position < right_sample_block.columns(); ++right_position)
        positions.push_back(getSavedPosition(right_position));
    return positions;
}

Block HashJoin::restoreRightBlock(
    const Block & saved_sample, const Columns & saved_columns, const VectorWithMemoryTracking<size_t> & positions) const
{
    Block restored_block;
    for (size_t right_position = 0; right_position < positions.size(); ++right_position)
    {
        auto column = saved_sample.getByPosition(positions[right_position]);
        column.column = saved_columns[positions[right_position]];
        correctNullabilityInplace(column, isNullableOrLowCardinalityNullable(right_sample_block.getByPosition(right_position).type));
        restored_block.insert(column);
    }
    return restored_block;
}

BlocksList HashJoin::releaseBuildStreamBlocks(size_t stream)
{
    auto & build_stream = data->build_streams[stream];
    StoredBlocksList right_columns = std::move(build_stream.columns);
    /// Other threads may still be draining the lists of other build streams, and the sample block is shared, so `data`
    /// stays alive. Its byte counts drop with the released blocks.
    for (const auto & columns : right_columns)
        data->subBytes(data->allocated_size, columns.allocatedBytes());
    for (const auto & nullmap : build_stream.nullmaps)
        data->subBytes(data->nullmaps_allocated_size, nullmap.allocatedBytes());
    build_stream.nullmaps.clear();

    /// The external algorithm gets these blocks and the later blocks of the right input, so they get the same layout.
    const auto positions = getSavedPositionsOfRightHeader();
    BlocksList result;
    for (auto & columns : right_columns)
        result.emplace_back(
            restoreRightBlock(data->sample_block, materializeStoredBlock(columns, data->column_access_indexes), positions));
    return result;
}

void HashJoin::releaseJoinMaps()
{
    for (auto & table : data->tables)
    {
        table->releaseMaps();
        table->releaseArenas();
    }
    data->setBytes(data->bucket_bytes, 0);
}

const ColumnWithTypeAndName & HashJoin::rightAsofKeyColumn() const
{
    /// It should be nullable when right side is nullable
    return savedBlockSample().getByPosition(rightAsofKeySavedPosition());
}

void HashJoin::validateAdditionalFilterExpression(ExpressionActionsPtr additional_filter_expression)
{
    Block expression_sample_block = additional_filter_expression->getSampleBlock();

    if (expression_sample_block.columns() != 1)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Unexpected expression in JOIN ON section. Expected single column, got '{}', expression:\n{}",
            expression_sample_block.dumpStructure(),
            additional_filter_expression->dumpActions());
    }

    auto type = removeNullable(expression_sample_block.getByPosition(0).type);
    if (!type->equals(*make_intrusive<DataTypeUInt8>()))
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Unexpected expression in JOIN ON section. Expected boolean (UInt8), got '{}'. expression:\n{}",
            expression_sample_block.getByPosition(0).type->getName(),
            additional_filter_expression->dumpActions());
    }

    bool is_supported = ((strictness == JoinStrictness::All) && (isInnerOrLeft(kind) || isRightOrFull(kind)))
        || ((strictness == JoinStrictness::Semi || strictness == JoinStrictness::Any || strictness == JoinStrictness::Anti)
            && (isLeft(kind) || isRight(kind)))
        || (strictness == JoinStrictness::Any && (isInner(kind)));

    if (!is_supported)
    {
        throw Exception(
            ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
            "Non equi condition '{}' from JOIN ON section is supported only for ALL INNER/LEFT/FULL/RIGHT JOINs",
            expression_sample_block.getByPosition(0).name);
    }

    /// `arrayJoin` changes the number of rows, but `buildAdditionalFilter` evaluates this expression
    /// per probe batch and `JoinProbe::addMatchesWithAdditionalFilter` indexes the result by row position,
    /// so the expression must preserve the number of rows.
    if (additional_filter_expression->hasArrayJoin())
    {
        throw Exception(
            ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
            "Non equi condition '{}' from JOIN ON section contains 'arrayJoin', which changes the number of rows. "
            "If the expansion depends on one side only, use ARRAY JOIN in a subquery before the JOIN",
            expression_sample_block.getByPosition(0).name);
    }
}

bool HashJoin::isUsed(UInt32 block_no, size_t row_idx) const
{
    return used_flags->getUsedSafe(block_no, row_idx);
}

bool HashJoin::needUsedFlagsForPerRightTableRow() const
{
    if (all_join_was_promoted_to_right_any && isRightOrFull(kind))
        return true;
    if (!parameters->spec->hasOneClause())
        return true;
    /// If it'a a all right join with inequal conditions, we need to mark each row
    if (parameters->spec->mixed && isRightOrFull(kind))
        return true;
    return false;
}

template <JoinKind KIND, typename Maps, JoinStrictness STRICTNESS>
void HashJoin::tryRerangeRightTableDataImpl()
{
    constexpr JoinFeatures<KIND, STRICTNESS, Maps> join_features;
    if constexpr (!join_features.is_all_join || (!join_features.left && !join_features.inner))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Only left or inner join table can be reranged.");
    else
    {
        const StoredBlock * const * stored_columns = data->stored_columns_index->blocksData();
        HashJoinTable & table = *data->tables.front();

        auto merge_rows_into_one_block = [&](StoredBlocksList & columns_list, RowRefList & rows_ref)
        {
            auto it = rows_ref.begin();
            if (!it.ok())
                return;

            const StoredBlock * head_block = stored_columns[refWordBlockNo(*it)];

            if (columns_list.empty() || columns_list.back().columns.at(0)->size() >= DEFAULT_BLOCK_SIZE)
            {
                Columns columns;
                columns.reserve(head_block->columns.size());
                for (const auto & col : head_block->columns)
                    columns.push_back(col->cloneEmpty());
                columns_list.emplace_back(std::move(columns), ScatteredBlock::Selector());
                columns_list.back().block_no = data->stored_columns_index->add(&columns_list.back());
                /// The index storage might have been reallocated by the append.
                stored_columns = data->stored_columns_index->blocksData();
            }

            auto & merged = columns_list.back();
            size_t start_row = merged.columns.at(0)->size();

            /// Detach all destination columns once (COW-safe: clones only if shared) and append through the
            /// mutable handles, then move them back. This keeps the per-row append loop free of COW plumbing.
            MutableColumns mutable_columns;
            mutable_columns.reserve(merged.columns.size());
            for (auto & column : merged.columns)
                mutable_columns.push_back(IColumn::mutate(std::move(column)));

            for (; it.ok(); ++it)
            {
                const UInt64 ref_word = *it;
                const StoredBlock * src_block = stored_columns[refWordBlockNo(ref_word)];
                const size_t src_row = refWordRowNo(ref_word);
                for (size_t i = 0; i < mutable_columns.size(); ++i)
                {
                    auto & col = *mutable_columns[i];
                    /// Check if we insert into non replicated column from a replicated column.
                    if (!merged.replicated_columns[i] && src_block->replicated_columns[i])
                    {
                        const auto * src_replicated_column = src_block->replicated_columns[i];
                        col.insertFrom(*src_replicated_column->getNestedColumn(), src_replicated_column->getIndexes().getIndexAt(src_row));
                    }
                    else
                    {
                        col.insertFrom(*(src_block->columns[i]), src_row);
                    }
                }
            }

            for (size_t i = 0; i < mutable_columns.size(); ++i)
                merged.columns[i] = std::move(mutable_columns[i]);

            size_t new_rows = merged.columns.at(0)->size();
            if (new_rows > start_row)
            {
                const size_t merged_rows = new_rows - start_row;
                /// The rerange runs on one thread after the build, so no other call uses `arena(0)`.
                rows_ref.setRange(RowRef(merged.block_no, start_row).encode(), merged_rows, table.arena(0));
            }
        };

        StoredBlocksList sorted_columns;
        table.forEachMapped<MapsAll>([&](RowRefList & rows_ref) { merge_rows_into_one_block(sorted_columns, rows_ref); });
        doDebugAsserts();
        data->build_streams.front().columns.swap(sorted_columns);
        /// The replaced blocks are destroyed below; null their index entries so that any stale
        /// ref fails loudly instead of reading freed memory. All live cells were rewritten above.
        for (const auto & old_columns : sorted_columns)
            data->stored_columns_index->clearEntry(old_columns.block_no);
        size_t new_blocks_allocated_size = 0;
        for (auto & columns : data->build_streams.front().columns)
        {
            columns.selector = ScatteredBlock::Selector(columns.columns.at(0)->size());
            new_blocks_allocated_size += columns.allocatedBytes();
        }
        data->setBytes(data->allocated_size, new_blocks_allocated_size);

        /// Every stored block was replaced by a merged one with a fresh block_no, so the flags
        /// keyed by the old numbers are stale. Nothing has been marked yet - the probe runs later.
        if (matched_rows_stats && matched_rows_stats->hasRightFlags())
            matched_rows_stats->prepareRightFlags(data->build_streams.front().columns);

        doDebugAsserts();
    }
}

bool HashJoin::isRightTableRerangeEnabled() const
{
    return parameters->settings.allow_experimental_join_right_table_sorting && !parameters->spec->mixed && isInnerOrLeft(kind)
        && strictness == JoinStrictness::All && data && !data->sorted && parameters->spec->hasOneClause();
}

/// We should not rerange the right table on such conditions:
/// 1. The right table is already reranged by key, or it is empty.
/// 2. The join clauses size is greater than 1, for example:
///    `...join on a.key1=b.key1 or a.key2=b.key2`.
///    We cannot rerange the right table on different sets of keys.
/// 3. The number of right table rows exceeds the threshold, which may
///    results in a significant cost for reranging and performance degradation.
/// 4. The keys of the right table are very sparse, which may result in
///    insignificant performance improvement after reranging by key.
bool HashJoin::rightTableCanBeReranged() const
{
    return isRightTableRerangeEnabled() && !data->build_streams.front().columns.empty()
        && data->rows_to_join <= parameters->settings.join_to_sort_maximum_table_rows
        && data->avgPerKeyRows() >= parameters->settings.join_to_sort_minimum_perkey_rows;
}

void HashJoin::tryRerangeRightTableData()
{
    if (!rightTableCanBeReranged())
        return;

    /// If the there is no columns to add, means no columns to output, then the rerange would not improve performance by using column's `insertRangeFrom`
    /// to replace column's `insertFrom` to make the output.
    if (sample_block_with_columns_to_add.columns() == 0)
    {
        LOG_DEBUG(
            log,
            "The joined right table total rows :{}, total keys :{}",
            data->rows_to_join.load(std::memory_order_relaxed),
            getTotalRowCount());
        return;
    }
    [[maybe_unused]] bool result = dispatchJoinShape(
        kind,
        strictness,
        getMapsKind(),
        [&]<JoinKind kind_, JoinStrictness strictness_, typename Maps>() { tryRerangeRightTableDataImpl<kind_, Maps, strictness_>(); });
    chassert(result);
    data->sorted = true;
}

bool HashJoin::canConvertToFixedHashMap() const
{
    return !conversion_to_fixed_hash_map_attempted && data && data->rows_to_join && parameters->settings.enable_join_fixed_hash_table_conversion
        && (keyType() == Type::key32 || keyType() == Type::key64) && parameters->spec->hasOneClause() && strictness != JoinStrictness::Asof;
}

/// The build leaves two things unset that probing reads: cell prefix sums, and the min/max
/// bounds a direct-addressed map keeps off while concurrent inserts could race. Call after the last insert.
void HashJoin::freezeMapsForProbing()
{
    for (auto & table : data->tables)
        table->freezeForProbing();
}

void HashJoin::reinitUsedFlags()
{
    if (needUsedFlagsForPerRightTableRow())
        return;

    dispatchJoinShape(
        kind,
        strictness,
        getMapsKind(),
        [this]<JoinKind kind_, JoinStrictness strictness_, typename Maps>()
        { used_flags->reinitAllowShrinking<kind_, strictness_, mapsKindOf<Maps>()>(data->tables.front()->bufferSizeInCells() + 1); });
}

void HashJoin::publishSharedRuntimeFilters()
{
    if (shared_runtime_filters_publish_attempted)
        return;
    shared_runtime_filters_publish_attempted = true;

    if (!parameters->settings.join_runtime_filter_from_fixed_hash_table)
        return;

    if (parameters->runtime_filters.empty())
        return;

    if (!parameters->spec->hasOneClause())
        return;

    if (!HashJoinTable::isDirectAddressed(keyType()))
        return;

    /// For a single distinct build key, the existing `== const` runtime filter specialization
    /// is faster than any hash table probe; leave it active.
    if (getTotalRowCount() <= 1)
        return;

    auto query_context = CurrentThread::get().tryGetQueryContext();
    if (!query_context)
        return;
    auto lookup = query_context->getRuntimeFilterLookup();
    if (!lookup)
        return;

    if (right_table_keys.columns() != 1)
        return;
    const auto & filter_column_type = right_table_keys.getByPosition(0).type;

    /// Only integer-backed build types have meaningful min/max for the bounds check.
    /// Float, Decimal and DateTime64 (scale) drop out via isValueRepresentedByInteger.
    const auto build_type = removeNullable(filter_column_type);
    if (!build_type->isValueRepresentedByInteger())
        return;
    const bool build_signed = !build_type->isValueRepresentedByUnsignedInteger();

    auto probe_fn = data->tables.front()->makeSharedRuntimeFilter(build_signed);
    if (!probe_fn)
        return;

    /// Replace any Set/BloomFilter that BuildRuntimeFilterStep installed earlier. The descriptor's
    /// `filter_key` is the rendezvous key (the same key `BuildRuntimeFilterTransform` registered the
    /// filter under and the probe-side `__applyFilter` looks it up by), not the stable display name.
    for (const auto & [descriptor, right_key] : parameters->runtime_filters)
    {
        if (right_key != right_table_keys_positions.front())
            continue;

        auto existing = lookup->find(descriptor.filter_key);
        if (!existing)
            continue;

        /// When common_type is wide (e.g. Int64 = UInt64 promotes to Int128), per-row wide-integer
        /// arithmetic on the probe side can be slower than the existing BloomFilter; skip.
        const auto target_type = removeNullable(descriptor.common_type);
        WhichDataType target_which(target_type);
        if (!target_type->isValueRepresentedByInteger()
            || target_which.isInt128() || target_which.isUInt128()
            || target_which.isInt256() || target_which.isUInt256()
            || target_which.isInt512() || target_which.isUInt512()
            || target_which.isIPv4()
            || target_which.isLowCardinality())
            continue;

        /// Metadata accessors expose data only after all stream-local filters have merged. If publication races
        /// a late registration, they return no partial metadata; copied metadata is therefore complete or absent.
        auto filter = std::make_unique<RuntimeFilter>(
            /*filters_to_merge_=*/0,
            existing->getConfig(),
            RuntimeFilter::SharedFixedHashTable(
                existing->getFilterColumnTargetType(),
                probe_fn,
                existing->getRecordedKeyRanges(),
                existing->getRecordedKeyValues()));
        /// `replace` keeps the original registration's display name in the lookup, so stats stay legible.
        LOG_TRACE(getLogger("HashJoin"), "Published shared fixed-hash-table runtime filter under key '{}'", descriptor.filter_key);
        lookup->replace(descriptor.filter_key, std::move(filter));
    }
}

void HashJoin::tryConvertToFixedHashMap()
{
    if (!canConvertToFixedHashMap())
        return;

    conversion_to_fixed_hash_map_attempted = true;
    const bool is_signed = !right_table_keys.getByPosition(0).type->isValueRepresentedByUnsignedInteger();
    HashJoinTable & table = *data->tables.front();
    if (!table.tryConvertToFixedHashMap(is_signed))
        return;

    LOG_DEBUG(
        log,
        "{}Converted join hash map to fixed hash map (range: {}, keys: {}, type: {})",
        instance_log_id,
        table.keyRange().size,
        table.keys(),
        keyType());

    reinitUsedFlags();
    recomputeBucketBytes();
}

bool HashJoin::recordsRowRefsForStats() const
{
    return parameters->collectExactMatches() && !parameters->spec->mixed;
}

void HashJoin::onBuildPhaseFinish()
{
    freezeMapsForProbing();
    reinitUsedFlags();

    used_flags->finalizePerRowFlags(data->stored_columns_index->size());
    data->spliceBuildStreamLists();

    if (all_values_unique && strictness == JoinStrictness::All && isInnerOrLeft(kind) && parameters->spec->hasOneClause())
    {
        strictness = JoinStrictness::RightAny;
        all_join_was_promoted_to_right_any = true;
        LOG_DEBUG(log, "Promoting join strictness to RightAny, because all values in the right table are unique");
    }
    else if (all_values_unique && strictness == JoinStrictness::All && isRightOrFull(kind) && parameters->spec->hasOneClause()
             && !parameters->spec->mixed && !parameters->hasPreparedStorage()
             && std::ranges::all_of(
                 data->build_streams.front().columns,
                 [&](const auto & stored)
                 {
                     /// The scan after the probe emits every unmarked row of a stored block, so it must hold only rows of this join.
                     return stored.block_no < data->stored_columns_index->size() && stored.selector.size() == stored.blockRows();
                 }))
    {
        /// With unique right keys a left row matches at most one right row, so the used flags can be kept per row.
        std::vector<size_t> rows_per_block(data->stored_columns_index->size());
        for (const auto & stored : data->build_streams.front().columns)
            rows_per_block[stored.block_no] = stored.blockRows();
        used_flags->reinitPerRowFlags(rows_per_block);
        std::vector<UInt8>().swap(used_flags->per_offset_flags);
        used_flags->marks_rows_of_keys = true;
        strictness = JoinStrictness::RightAny;
        all_join_was_promoted_to_right_any = true;
        LOG_DEBUG(log, "Promoting join strictness to RightAny and marking the used right rows, because all values in the right table are unique");
    }

    build_phase_finished = true;

    /// The plan prints `HashJoin` for both layouts, so record which one this join built on.
    ProfileEvents::increment(
        build_layout.two_level ? ProfileEvents::HashJoinBuiltWithParallelLayout : ProfileEvents::HashJoinBuiltWithSerialLayout);

    /// In case addBlockToJoin is returning early
    /// we take a peak snapshot
    size_t total_bytes = getTotalByteCount();
    updatePeakBuildBytes(total_bytes);

    recomputeBucketBytes();

    if (matched_rows_stats)
        matched_rows_stats->prepareRightFlagsIfNeeded(data->build_streams.front().columns);
    LOG_TRACE(
        log,
        "{}Join data is built, {} and {} rows in hash table",
        instance_log_id,
        ReadableSize(getTotalByteCount()),
        getTotalRowCount());
}

bool HashJoin::hasPostBuildPhase() const
{
    /// key8/key16 are already FixedHashMap, so they don't go through tryConvertToFixedHashMap,
    /// but publishSharedRuntimeFilters still needs to run for them when the feature is on.
    const bool needs_shared_filter_publish =
        data && data->rows_to_join && parameters->spec->hasOneClause()
        && (keyType() == Type::key8 || keyType() == Type::key16)
        && parameters->settings.join_runtime_filter_from_fixed_hash_table
        && !parameters->runtime_filters.empty();

    const bool needs_join_bloom_filter = data && data->rows_to_join && !join_bloom_filter_candidates.empty();

    return rightTableCanBeReranged() || canConvertToFixedHashMap() || needs_shared_filter_publish || needs_join_bloom_filter;
}

void HashJoin::runPostBuildPhase()
{
    tryRerangeRightTableData();
    tryConvertToFixedHashMap();
    publishSharedRuntimeFilters();
    if (!join_bloom_filter_candidates.empty() && data && data->rows_to_join)
        join_bloom_filter = HashJoinBloomFilter::create(*data->tables.front(), takeJoinBloomFilterCandidates());
}

void HashJoin::takeOverJoinBloomFilters()
{
    /// For a table that the Bloom filter build cannot read, the build streams keep their filters. A `key32` or `key64` table that
    /// `tryConvertToFixedHashMap` makes direct-addressed after the build is declined in `HashJoinBloomFilter::create`.
    const Type key_type = keyType();
    if (!HashJoinTable::canWriteRuntimeBloomFilterHashes(key_type))
    {
        if (!parameters->runtime_filters.empty())
            LOG_TRACE(
                log,
                "{}The join does not take over runtime filters: its hash table {}",
                instance_log_id,
                HashJoinTable::isDirectAddressed(key_type) ? "is direct-addressed" : "keeps only key hashes");
        return;
    }
    join_bloom_filter_candidates = leaveBloomFiltersToJoin(*parameters, /*decides_from_probed_rows=*/true);
}

VectorWithMemoryTracking<JoinBloomFilterCandidate> HashJoin::takeJoinBloomFilterCandidates()
{
    return std::exchange(join_bloom_filter_candidates, {});
}

namespace JoinProbe
{
void reportProbeHits(HashJoinBloomFilter & sink, size_t rows, size_t found_keys)
{
    sink.onProbedRows(rows, found_keys);
}
}
}
