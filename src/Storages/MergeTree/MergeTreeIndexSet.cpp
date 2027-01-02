#include <Storages/MergeTree/MergeTreeIndexSet.h>

#include <Columns/ColumnConst.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/quoteString.h>
#include <Common/VectorWithMemoryTracking.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/hasNullable.h>

#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/PreparedSets.h>


#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/indexHint.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Storages/VirtualColumnUtils.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_QUERY;
    extern const int CORRUPTED_DATA;
}

/// 0b11 -- can be true and false at the same time
[[clang::no_destroy]] static const Field UNKNOWN_FIELD(3u);

/// 0b10 -- can be false only
[[clang::no_destroy]] static const Field FALSE_FIELD(2u);

/// The range of the values in rows [begin, end) of an index column that is not LowCardinality.
static Range getIndexColumnRange(const IDataType & type, const IColumn & column, size_t begin, size_t end)
{
    if (!hasMeaningfulFieldExtremes(type))
        return Range::createWholeUniverse();

    Field min_val;
    Field max_val;
    if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(&column))
        column_nullable->getExtremesNullLast(min_val, max_val, begin, end);
    else
        column.getExtremes(min_val, max_val, begin, end);

    return Range(min_val, true, max_val, true);
}


MergeTreeIndexGranuleSet::MergeTreeIndexGranuleSet(
    const String & index_name_,
    const Block & index_sample_block_,
    size_t max_rows_)
    : index_name(index_name_)
    , max_rows(max_rows_)
    , block(index_sample_block_.cloneEmpty())
{
    size_t num_columns = block.columns();
    serializations.resize(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        serializations[i] = block.getByPosition(i).type->getDefaultSerialization();
}

MergeTreeIndexGranuleSet::MergeTreeIndexGranuleSet(
    const String & index_name_,
    const Block & index_sample_block_,
    size_t max_rows_,
    MutableColumns && mutable_columns_,
    Ranges && set_hyperrectangle_)
    : index_name(index_name_)
    , max_rows(max_rows_)
    , block(index_sample_block_.cloneWithColumns(std::move(mutable_columns_)))
    , set_hyperrectangle(std::move(set_hyperrectangle_))
{
    size_t num_columns = block.columns();
    serializations.resize(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        serializations[i] = block.getByPosition(i).type->getDefaultSerialization();
}

void MergeTreeIndexGranuleSet::serializeBinary(WriteBuffer & ostr) const
{
    if (empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to write empty set index {}.", backQuote(index_name));

    if (max_rows != 0 && size() > max_rows)
    {
        UInt64 rows = 0;
        writeBinaryLittleEndian(rows, ostr);
        return;
    }

    UInt64 rows = size();
    writeBinaryLittleEndian(rows, ostr);
    size_t num_columns = block.columns();

    for (size_t i = 0; i < num_columns; ++i)
    {
        const auto & elem = block.getByPosition(i);

        ISerialization::SerializeBinaryBulkSettings settings;
        settings.getter = [&ostr](const ISerialization::SubstreamPath &) -> WriteBuffer * { return &ostr; };
        settings.position_independent_encoding = false;
        settings.low_cardinality_max_dictionary_size = 0;

        ISerialization::SerializeBinaryBulkStatePtr state;

        const auto & column = *elem.column;
        serializations[i]->serializeBinaryBulkStatePrefix(column, settings, state);
        serializations[i]->serializeBinaryBulkWithMultipleStreams(column, 0, rows, settings, state);
        serializations[i]->serializeBinaryBulkStateSuffix(settings, state);
    }
}

/// The columns allocate memory for all rows of a granule before they read them.
static UInt64 readNumberOfRows(ReadBuffer & istr)
{
    /// The same limit as for the total number of elements in the arrays of a stored column.
    static constexpr UInt64 max_rows_in_granule = 1ULL << 40;

    UInt64 rows = 0;
    readBinaryLittleEndian(rows, istr);
    if (rows > max_rows_in_granule)
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Too many rows in a granule of a skip index of type `set`: {} (maximum: {})", rows, max_rows_in_granule);
    return rows;
}

void MergeTreeIndexGranuleSet::deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version)
{
    if (version != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown index version {}.", version);

    const UInt64 rows_to_read = readNumberOfRows(istr);
    if (rows_to_read == 0)
    {
        /// Keep the columns: the reader reuses this object for the next granule of the part.
        block = block.cloneEmpty();
        set_hyperrectangle.clear();
        return;
    }

    ISerialization::DeserializeBinaryBulkSettings settings;
    settings.getter = [&](const ISerialization::SubstreamPath &) -> ReadBuffer * { return &istr; };
    settings.position_independent_encoding = false;

    size_t num_columns = block.columns();
    set_hyperrectangle.clear();

    for (size_t i = 0; i < num_columns; ++i)
    {
        auto & elem = block.getByPosition(i);
        auto mutable_col = elem.column->cloneEmpty();

        ISerialization::DeserializeBinaryBulkStatePtr state;

        serializations[i]->deserializeBinaryBulkStatePrefix(settings, state, nullptr);
        serializations[i]->deserializeBinaryBulkWithMultipleStreams(*mutable_col, rows_to_read, settings, state, nullptr);
        if (mutable_col->size() != rows_to_read)
            throw Exception(
                ErrorCodes::CANNOT_READ_ALL_DATA,
                "Cannot read all data of a granule of skip index {}: rows read: {}, expected: {}",
                index_name,
                mutable_col->size(),
                rows_to_read);
        elem.column = std::move(mutable_col);

        /// Only LowCardinality needs unwrapping to expose a nested Nullable; gate the call so other
        /// columns are untouched. LC(Nullable(T)) then keeps the NULL sentinel via getExtremesNullLast
        /// (otherwise IS NULL can wrongly prune); getExtremes on LC materializes internally anyway.
        const auto column = elem.column->lowCardinality() ? elem.column->convertToFullColumnIfLowCardinality() : elem.column;
        set_hyperrectangle.push_back(getIndexColumnRange(*elem.type, *column, 0, column->size()));
    }
}


MergeTreeIndexBulkGranulesSet::MergeTreeIndexBulkGranulesSet(
    const Block & index_sample_block_)
    : block(index_sample_block_.cloneEmpty()),
    block_for_reading(index_sample_block_.cloneEmpty())
{
    size_t num_columns = block.columns();
    serializations.resize(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        serializations[i] = block.getByPosition(i).type->getDefaultSerialization();

    String granule_num_name = "_granule_num";
    while (block.has(granule_num_name))
        granule_num_name += '_';

    block.insert(ColumnWithTypeAndName
    {
        ColumnUInt64::create(),
        make_intrusive<DataTypeUInt64>(),
        granule_num_name
    });
}


void MergeTreeIndexBulkGranulesSet::deserializeBinary(size_t granule_num, ReadBuffer & istr, MergeTreeIndexVersion version)
{
    if (version != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown index version {}.", version);

    if (empty)
    {
        min_granule = granule_num;
        empty = false;
    }
    max_granule = granule_num;

    const UInt64 rows_to_read = readNumberOfRows(istr);
    if (rows_to_read == 0)
        return;

    ISerialization::DeserializeBinaryBulkSettings settings;
    settings.getter = [&](const ISerialization::SubstreamPath &) -> ReadBuffer * { return &istr; };
    settings.position_independent_encoding = false;

    size_t num_columns = block.columns() - 1;

    /// Due to using of position-dependent encoding, we have to read into a temporary block and then move to the accumulating block.
    for (size_t i = 0; i < num_columns; ++i)
    {
        /// A reference into the scratch block (not a copy), so it stays uniquely owned and `mutate` is a no-op.
        auto & column = block_for_reading.getByPosition(i).column;
        auto mutable_col = IColumn::mutate(std::move(column));
        ISerialization::DeserializeBinaryBulkStatePtr state;

        serializations[i]->deserializeBinaryBulkStatePrefix(settings, state, nullptr);
        serializations[i]->deserializeBinaryBulkWithMultipleStreams(*mutable_col, rows_to_read, settings, state, nullptr);
        if (mutable_col->size() != rows_to_read)
            throw Exception(
                ErrorCodes::CANNOT_READ_ALL_DATA,
                "Cannot read all data of a granule of a skip index: rows read: {}, expected: {}",
                mutable_col->size(),
                rows_to_read);

        {
            auto mutable_column = IColumn::mutate(std::move(block.getByPosition(i).column));
            mutable_column->insertRangeFrom(*mutable_col, 0, rows_to_read);
            block.getByPosition(i).column = std::move(mutable_column);
        }

        /// Reset the scratch column to empty for the next granule.
        mutable_col->popBack(rows_to_read);
        column = std::move(mutable_col);
    }

    /// The last column is designating the granule
    auto & elem = block.getByPosition(num_columns);
    MutableColumnPtr granule_num_column = IColumn::mutate(std::move(elem.column));

    auto & data = assert_cast<ColumnUInt64 &>(*granule_num_column).getData();
    for (size_t i = 0; i < rows_to_read; ++i)
        data.push_back(granule_num);

    elem.column = std::move(granule_num_column);
}


MergeTreeIndexAggregatorSet::MergeTreeIndexAggregatorSet(const String & index_name_, const Block & index_sample_block_, size_t max_rows_)
    : index_name(index_name_)
    , max_rows(max_rows_)
    , index_sample_block(index_sample_block_)
    , columns(index_sample_block_.cloneEmptyColumns())
{
    ColumnRawPtrs column_ptrs;
    column_ptrs.reserve(index_sample_block.columns());
    Columns materialized_columns;
    for (const auto & column : index_sample_block.getColumns())
    {
        materialized_columns.emplace_back(column->convertToFullColumnIfConst()->convertToFullColumnIfLowCardinality());
        column_ptrs.emplace_back(materialized_columns.back().get());
    }

    data.init(ClearableSetVariants::chooseMethod(column_ptrs, key_sizes));

    columns = index_sample_block.cloneEmptyColumns();
}

void MergeTreeIndexAggregatorSet::update(const Block & block, size_t * pos, size_t limit)
{
    if (*pos >= block.rows())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The provided position is not less than the number of block rows. "
                "Position: {}, Block rows: {}.", *pos, block.rows());

    size_t rows_read = std::min(limit, block.rows() - *pos);

    if (max_rows && size() > max_rows)
    {
        *pos += rows_read;
        return;
    }

    ColumnRawPtrs index_column_ptrs;
    index_column_ptrs.reserve(index_sample_block.columns());
    Columns materialized_columns;
    const Names index_columns = index_sample_block.getNames();
    for (const auto & column_name : index_columns)
    {
        materialized_columns.emplace_back(
                block.getByName(column_name).column->convertToFullColumnIfConst()->convertToFullColumnIfLowCardinality());
        index_column_ptrs.emplace_back(materialized_columns.back().get());
    }

    IColumn::Filter filter(block.rows(), 0);

    const bool has_new_data
        = data.callOnMethod([&](auto & method) { return buildFilter(method, index_column_ptrs, filter, *pos, rows_read, data); });

    if (has_new_data)
    {
        FieldRef field_min;
        FieldRef field_max;
        for (size_t i = 0; i < columns.size(); ++i)
        {
            auto filtered_column = block.getByName(index_columns[i]).column->filter(filter, block.rows());
            columns[i]->insertRangeFrom(*filtered_column, 0, filtered_column->size());

            if (!hasMeaningfulFieldExtremes(*index_sample_block.getByPosition(i).type))
            {
                if (set_hyperrectangle.size() <= i)
                    set_hyperrectangle.push_back(Range::createWholeUniverse());
                continue;
            }

            /// Only LowCardinality needs unwrapping to expose a nested Nullable; gate the call so other
            /// columns are untouched. LC(Nullable(T)) then keeps the NULL sentinel via getExtremesNullLast
            /// (otherwise IS NULL can wrongly prune); getExtremes on LC materializes internally anyway.
            const auto extremes_column = filtered_column->lowCardinality() ? filtered_column->convertToFullColumnIfLowCardinality() : filtered_column;
            if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(extremes_column.get()))
                column_nullable->getExtremesNullLast(field_min, field_max, 0, extremes_column->size());
            else
                extremes_column->getExtremes(field_min, field_max, 0, extremes_column->size());

            if (set_hyperrectangle.size() <= i)
            {
                set_hyperrectangle.emplace_back(field_min, true, field_max, true);
            }
            else
            {
                set_hyperrectangle[i].left
                    = accurateLess(set_hyperrectangle[i].left, field_min) ? set_hyperrectangle[i].left : field_min;
                set_hyperrectangle[i].right
                    = accurateLess(set_hyperrectangle[i].right, field_max) ? field_max : set_hyperrectangle[i].right;
            }
        }
    }

    *pos += rows_read;
}

template <typename Method>
bool MergeTreeIndexAggregatorSet::buildFilter(
    Method & method,
    const ColumnRawPtrs & column_ptrs,
    IColumn::Filter & filter,
    size_t pos,
    size_t limit,
    ClearableSetVariants & variants) const
{
    /// Like DistinctSortedStreamTransform.
    ColumnsHashing::SubRangeState<typename Method::State> state(column_ptrs, key_sizes, nullptr, {pos, pos + limit});

    bool has_new_data = false;
    for (size_t i = 0; i < limit; ++i)
    {
        auto emplace_result = state.emplaceKey(method.data, pos + i, variants.string_pool);
        const bool inserted = emplace_result.isInserted();

        if (inserted)
            has_new_data = true;

        /// Emit the record if there is no such key in the current set yet.
        /// Skip it otherwise.
        filter[pos + i] = inserted;

        /// `set(N)` granules with more than `N` values are serialized as empty.
        /// Keeping more rows only wastes CPU and memory.
        if (inserted && max_rows && variants.getTotalRowCount() > max_rows)
            break;
    }
    return has_new_data;
}

MergeTreeIndexGranulePtr MergeTreeIndexAggregatorSet::getGranuleAndReset()
{
    auto granule = std::make_shared<MergeTreeIndexGranuleSet>(index_name, index_sample_block, max_rows, std::move(columns), std::move(set_hyperrectangle));

    data.callOnMethod([](auto & method) { method.data.clear(); });

    columns = index_sample_block.cloneEmptyColumns();

    return granule;
}

static KeyCondition buildCondition(const IndexDescription & index, const ActionsDAGWithInversionPushDown & filter_dag, ContextPtr context)
{
    return KeyCondition{filter_dag, context, index.column_names, index.expression};
}

MergeTreeIndexConditionSet::MergeTreeIndexConditionSet(
    size_t max_rows_,
    const ActionsDAGWithInversionPushDown & filter_dag,
    ContextPtr context,
    const IndexDescription & index_description)
    : index_name(index_description.name)
    , max_rows(max_rows_)
    , index_data_types(index_description.data_types)
    , condition(buildCondition(index_description, filter_dag, context))
{
    /// `set_hyperrectangle` comes from `getExtremes`/`getExtremesNullLast`, which skip NaN, and
    /// `mayBeTrueOnGranule` uses it as a pre-check before the exact per-value evaluation.
    condition.relaxAtomsOverNaNHidingColumns(index_data_types);

    /// The same name of such an index expression does not give the same value, so no condition can use it.
    const NameSet name_dependent_columns = getNamesDependingOnArgumentNames(index_description.expression->getActionsDAG());
    for (const auto & column : index_description.sample_block)
        if (!name_dependent_columns.contains(column.name))
            key_columns.emplace(column.name, column.type);

    if (!filter_dag.predicate)
        return;

    std::vector<FutureSetPtr> sets_to_prepare;
    if (checkDAGUseless(*filter_dag.predicate, context, sets_to_prepare))
        return;
    /// Try to run subqueries, don't use index if failed (e.g. if use_index_for_in_with_subqueries is disabled).
    for (auto & set : sets_to_prepare)
        if (!set->buildOrderedSetInplace(context))
            return;

    auto filter_actions_dag = filter_dag.dag->clone();
    const auto * filter_actions_dag_node = filter_actions_dag.getOutputs().at(0);

    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> node_to_result_node;
    std::unordered_map<String, const ActionsDAG::Node *> key_column_inputs;
    const auto & predicate_node = traverseDAG(*filter_actions_dag_node, filter_actions_dag, context, node_to_result_node, key_column_inputs);

    auto sub_dag = ActionsDAG::cloneSubDAG({&predicate_node}, false);

    actions_output_column_name = sub_dag.getOutputs().at(0)->result_name;
    actions = std::make_shared<ExpressionActions>(std::move(sub_dag));
}

bool MergeTreeIndexConditionSet::alwaysUnknownOrTrue() const
{
    return isUseless();
}

/// The condition runs on every stored value, also on those the filter's own guard excludes (`a != 0 AND intDiv(1, a) = 1`),
/// so an error other than an outer guard of the query only means that the index cannot rule the granules out.
static bool tryExecuteCondition(const ExpressionActions & actions, Block & block)
{
    try
    {
        actions.execute(block);
        return true;
    }
    catch (const Exception & e)
    {
        if (isQueryOuterGuardError(e.code()))
            throw;
        return false;
    }
}

/// Whether the condition can be true for a value of `block`.
static bool mayBeTrueOnValues(const ExpressionActions & actions, const String & output_column_name, Block block)
{
    const size_t size = block.rows();
    if (!tryExecuteCondition(actions, block))
        return true;

    const auto & column = block.getByName(output_column_name).column;
    const bool nullable = column->isNullable();

    for (size_t i = 0; i < size; ++i)
        /// The first part of the condition checks if any of them pass the filter.
        /// The second part of the conditions checks if column is nullable, in that case there is no need to check null map since filter function possibly handles null values.
        /// Only in case the column is not nullable, check the null map.
        if ((column->get64(i) & 1) && (nullable || !column->isNullAt(i)))
            return true;

    return false;
}

bool MergeTreeIndexConditionSet::mayBeTrueOnGranule(const MergeTreeIndexGranulePtr & idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const
{
    if (isUseless())
        return true;

    const MergeTreeIndexGranuleSet & granule = assert_cast<const MergeTreeIndexGranuleSet &>(*idx_granule);

    size_t size = granule.size();
    if (size == 0 || (max_rows != 0 && size > max_rows))
        return true;

    if (!condition.checkInHyperrectangle(granule.set_hyperrectangle, index_data_types, {}, update_partial_disjunction_result_fn).can_be_true)
        return false;

    return mayBeTrueOnValues(*actions, actions_output_column_name, granule.block);
}

std::string MergeTreeIndexConditionSet::getDescription() const
{
    return condition.getDescription().condition;
}

bool MergeTreeIndexConditionSet::bulkFilteringPreservesPartialDisjunctions() const
{
    auto is_number = [](const DataTypePtr & type) { return !type->lowCardinality() && removeNullable(type)->isValueRepresentedByNumber(); };
    if (max_rows != 0 || !std::ranges::all_of(index_data_types, is_number))
        return false;

    return isUseless()
        || std::ranges::all_of(
               actions->getActionsDAG().getNodes(),
               [&](const ActionsDAG::Node & node)
               {
                   if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->hasObservableSideEffects())
                       return false;
                   return node.type == ActionsDAG::ActionType::COLUMN || (node.column && isColumnConst(*node.column))
                       || is_number(node.result_type);
               });
}

MergeTreeIndexConditionSet::FilteredGranules MergeTreeIndexConditionSet::getPossibleGranules(
    const MergeTreeIndexBulkGranulesPtr & idx_granules,
    const CreateUpdatePartialDisjunctionResultFn & create_update_partial_disjunction_result_fn) const
{
    FilteredGranules res;
    const MergeTreeIndexBulkGranulesSet & granules = assert_cast<const MergeTreeIndexBulkGranulesSet &>(*idx_granules);

    /// This is the range of granules we will analyze.
    /// We will return a subset of granules from this range.
    size_t total_granules = 1 + granules.max_granule - granules.min_granule;

    /// This block contains values of all set elements of all granules,
    /// along with the corresponding granule number for them.
    /// Some granules may not have any info, so they are not present in the block.
    Block block = granules.block;
    size_t block_size = block.rows();

    /// Sorted. Granules dropped by the hyperrectangle check (their values are removed from `block`) or by their own values.
    VectorWithMemoryTracking<size_t> dropped_granules;

    /// Condition is useless (does not allow using the index)
    /// Or index granules have no set elements.
    auto whole_range = [total_granules, min_granule = granules.min_granule, &dropped_granules]
    {
        FilteredGranules whole;
        whole.reserve(total_granules - dropped_granules.size());
        auto dropped_it = dropped_granules.begin();
        for (size_t i = 0; i < total_granules; ++i)
        {
            if (dropped_it != dropped_granules.end() && *dropped_it == min_granule + i)
                ++dropped_it;
            else
                whole.push_back(min_granule + i);
        }
        return whole;
    };

    if (block_size == 0 || isUseless())
        return whole_range();

    if (create_update_partial_disjunction_result_fn)
    {
        const size_t num_index_columns = block.columns() - 1;
        Columns index_columns(num_index_columns);
        for (size_t i = 0; i < num_index_columns; ++i)
            index_columns[i] = block.getByPosition(i).column->convertToFullColumnIfConst();

        const auto & granule_nums = assert_cast<const ColumnUInt64 &>(*block.getByPosition(num_index_columns).column).getData();
        IColumn::Filter filter(block_size, 1);
        Hyperrectangle hyperrectangle;
        hyperrectangle.reserve(num_index_columns);

        for (size_t begin = 0; begin < block_size;)
        {
            const size_t granule_num = granule_nums[begin];
            size_t end = begin + 1;
            while (end < block_size && granule_nums[end] == granule_num)
                ++end;

            hyperrectangle.clear();
            for (size_t i = 0; i < num_index_columns; ++i)
                hyperrectangle.push_back(getIndexColumnRange(*block.getByPosition(i).type, *index_columns[i], begin, end));

            if (!condition.checkInHyperrectangle(hyperrectangle, index_data_types, {}, create_update_partial_disjunction_result_fn(granule_num)).can_be_true)
            {
                dropped_granules.push_back(granule_num);
                std::fill(filter.begin() + begin, filter.begin() + end, 0);
            }

            begin = end;
        }

        if (!dropped_granules.empty())
        {
            for (size_t i = 0; i < block.columns(); ++i)
            {
                auto & column = block.getByPosition(i).column;
                column = column->filter(filter, -1);
            }

            block_size = block.rows();
            if (block_size == 0)
                return whole_range();
        }
    }

    /// The column containing the corresponding granule nums. We will take the granules where the filter is true.
    /// It is the last column, taken by position because an index column can have the same name.
    const auto & granule_nums = assert_cast<const ColumnUInt64 &>(*block.getByPosition(block.columns() - 1).column).getData();

    /// Calculate the condition expression on top of every element of every set, on a copy: `execute` consumes its input columns.
    Block result = block;
    if (!tryExecuteCondition(*actions, result))
    {
        if (!create_update_partial_disjunction_result_fn)
            return whole_range();

        /// The values of one granule can fail the condition, so every granule is decided on its own values, as per granule.
        const size_t num_dropped = dropped_granules.size();
        for (size_t begin = 0; begin < block_size;)
        {
            size_t end = begin + 1;
            while (end < block_size && granule_nums[end] == granule_nums[begin])
                ++end;

            if (!mayBeTrueOnValues(*actions, actions_output_column_name, block.cloneWithCutColumns(begin, end - begin)))
                dropped_granules.push_back(granule_nums[begin]);

            begin = end;
        }

        std::inplace_merge(dropped_granules.begin(), dropped_granules.begin() + num_dropped, dropped_granules.end());
        return whole_range();
    }

    /// This is the UInt8 mask of elements that passed the condition.
    const auto & column = result.getByName(actions_output_column_name).column->convertToFullColumnIfConst()->convertToFullColumnIfLowCardinality();
    if (column->onlyNull())
        return whole_range();

    const auto * col_uint8 = typeid_cast<const ColumnUInt8 *>(column.get());
    std::optional<NullMapView> null_map;
    bool nullable = false;

    if (const auto * col_nullable = checkAndGetColumn<ColumnNullable>(&*column))
    {
        col_uint8 = typeid_cast<const ColumnUInt8 *>(&col_nullable->getNestedColumn());
        null_map = col_nullable->tryGetNullMapData();
        nullable = true;
    }

    if (!col_uint8)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "ColumnUInt8 is expected as a Set index condition result");

    const auto & filter_result = col_uint8->getData();

    /// We will iterate over the range of granules and check if there is at least one elemnent from the sets passing the filter.
    /// But if there are no set elements at all, it means no info, and the granule will also pass.
    size_t block_pos = 0;
    auto dropped_it = dropped_granules.begin();
    for (size_t i = 0; i < total_granules; ++i)
    {
        size_t current_granule = granules.min_granule + i;
        size_t current_granule_in_block = block_pos < block_size ? granule_nums[block_pos] : 0;

        if (dropped_it != dropped_granules.end() && *dropped_it == current_granule)
        {
            ++dropped_it;
            continue;
        }

        if (block_pos >= block_size || current_granule < current_granule_in_block)
        {
            /// This granule does not have any info in the index - it passes.
            res.push_back(current_granule);
        }
        else
        {
            /// This granule has set elements - check if any of them pass the filter.
            chassert(current_granule == current_granule_in_block);
            for (bool passed = false; block_pos < block_size && current_granule_in_block == granule_nums[block_pos]; ++block_pos)
            {
                if (!passed)
                {
                    /// The first part of the condition checks if any of them pass the filter.
                    /// The second part of the conditions checks if column is nullable, in that case there is no need to check null map since filter function possibly handles null values.
                    /// Only in case the column is not nullable, check the null map.
                    passed = (filter_result[block_pos] & 1) && (nullable || !null_map || !(*null_map)[block_pos]);
                    if (passed)
                        res.push_back(current_granule);
                    /// After we found that it passes, we just iterate over the block to the next granule or the end.
                }
            }
        }
    }

    return res;
}


static const ActionsDAG::NodeRawConstPtrs & getArguments(const ActionsDAG::Node & node, ActionsDAG * result_dag_or_null, ActionsDAG::NodeRawConstPtrs * storage)
{
    chassert(node.type == ActionsDAG::ActionType::FUNCTION);
    if (node.function_base->getName() != "indexHint")
        return node.children;

    /// indexHint arguments are stored inside of `FunctionIndexHint` class.
    const auto & adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor &>(*node.function_base);
    const auto & index_hint = typeid_cast<const FunctionIndexHint &>(*adaptor.getFunction());
    if (!result_dag_or_null)
        return index_hint.getActions().getOutputs();

    /// Nodes are not bound by name: a name in the hint need not denote the same value as in the
    /// filter (an alias can be named like a column). Key columns are bound by `atomFromDAG`.
    auto actions_clone = index_hint.getActions().clone();
    chassert(storage);
    *storage = actions_clone.getOutputs();
    result_dag_or_null->unite(std::move(actions_clone));
    return *storage;
}

const ActionsDAG::Node & MergeTreeIndexConditionSet::traverseDAG(const ActionsDAG::Node & node,
    ActionsDAG & result_dag,
    const ContextPtr & context,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & node_to_result_node,
    std::unordered_map<String, const ActionsDAG::Node *> & key_column_inputs) const
{
    auto result_node_it = node_to_result_node.find(&node);
    if (result_node_it != node_to_result_node.end())
        return *result_node_it->second;

    const ActionsDAG::Node * result_node = nullptr;

    if (const auto * operator_node_ptr = operatorFromDAG(node, result_dag, context, node_to_result_node, key_column_inputs))
    {
        result_node = operator_node_ptr;
    }
    else if (const auto * atom_node_ptr = atomFromDAG(node, result_dag, context, key_column_inputs))
    {
        result_node = atom_node_ptr;

        if (atom_node_ptr->type == ActionsDAG::ActionType::INPUT ||
            atom_node_ptr->type == ActionsDAG::ActionType::FUNCTION ||
            (atom_node_ptr->type == ActionsDAG::ActionType::COLUMN && !WhichDataType(atom_node_ptr->result_type).isSet()))
        {
            /// `__bitWrapperFunc` is defined only for integer arguments. If the atom result type
            /// is not integer (e.g. `Float`, `BFloat16`), wrapping it would throw the internal
            /// "It's a bug!" exception from `__bitWrapperFunc` at execution time. Fall back to
            /// `UNKNOWN_FIELD` so that the index does not prune granules and the query goes
            /// through the regular filter path.
            /// A type with no boolean reading takes the same way out. A wide integer is an integer,
            /// so `__bitWrapperFunc` would read `indexHint(toUInt256(v))` as `v != 0` and prune the
            /// granules holding `v = 0`, while `WHERE toUInt256(v)` is rejected, so no row-level
            /// filter corresponds to what was skipped.
            const auto & atom_result_type = atom_node_ptr->result_type;
            /// `LowCardinality(Nullable(UInt8))` is the type of a comparison of a `LowCardinality(Nullable(...))` column.
            const bool is_integer_atom = WhichDataType(removeLowCardinalityAndNullable(atom_result_type)).isInteger();
            if (is_integer_atom && atom_result_type->canBeUsedInBooleanContext())
            {
                auto bit_wrapper_function = FunctionFactory::instance().get("__bitWrapperFunc", context);
                result_node = &result_dag.addFunction(bit_wrapper_function, {atom_node_ptr}, {});

                /// A NULL atom never makes the condition true, so its NULL mask reads as "can be false" only.
                if (isNullableOrLowCardinalityNullable(result_node->result_type))
                {
                    auto false_name = calculateConstantActionNodeName(FALSE_FIELD);
                    auto false_type = make_intrusive<DataTypeUInt8>();
                    ColumnConstPtr false_column = false_type->createColumnConst(1, FALSE_FIELD);
                    const auto & false_node = result_dag.addColumn(std::move(false_column), std::move(false_type), std::move(false_name));

                    auto if_null_function = FunctionFactory::instance().get("ifNull", context);
                    result_node = &result_dag.addFunction(if_null_function, {result_node, &false_node}, {});
                }
            }
            else
            {
                auto name = calculateConstantActionNodeName(UNKNOWN_FIELD);
                auto type = make_intrusive<DataTypeUInt8>();
                ColumnConstPtr column = type->createColumnConst(1, UNKNOWN_FIELD);
                result_node = &result_dag.addColumn(std::move(column), std::move(type), std::move(name));
            }
        }
    }
    else
    {
        auto unknown_field_type = make_intrusive<DataTypeUInt8>();
        auto unknown_field_column = unknown_field_type->createColumnConst(0, UNKNOWN_FIELD);
        result_node = &result_dag.addColumn(std::move(unknown_field_column), unknown_field_type, calculateConstantActionNodeName(UNKNOWN_FIELD));
    }

    node_to_result_node.emplace(&node, result_node);
    return *result_node;
}

/// The index stores all NULLs of a granule as one entry, but `assumeNotNull` returns the value stored under each one.
static bool readsValueUnderNull(const ActionsDAG::Node & node)
{
    /// a folded lambda still runs on the stored entries, any other constant does not
    if (node.column && !WhichDataType(node.result_type).isFunction())
        return false;
    return QueryPlanOptimizations::nodeFunctionReadsUnspecifiedValueUnderNull(node);
}

const ActionsDAG::Node * MergeTreeIndexConditionSet::atomFromDAG(const ActionsDAG::Node & node, ActionsDAG & result_dag, const ContextPtr & context, std::unordered_map<String, const ActionsDAG::Node *> & key_column_inputs) const
{
    /// Function, literal or column

    const auto * node_to_check = &node;
    while (node_to_check->type == ActionsDAG::ActionType::ALIAS)
        node_to_check = node_to_check->children[0];

    if (node_to_check->column)
    {
        if (readsValueUnderNull(*node_to_check))
            return nullptr;

        /// A function folded to a constant still keeps its argument subtree, which may
        /// reference columns absent from this index's granule block. Re-add it as a leaf
        /// constant so cloneSubDAG does not pull those foreign inputs into `actions`. Reuse the
        /// node's existing constant column (a COW pointer) instead of rebuilding one; addColumn
        /// normalizes its row count.
        if (node_to_check->type == ActionsDAG::ActionType::FUNCTION)
            return &result_dag.addColumn(node_to_check->column, node_to_check->result_type, node_to_check->result_name);
        return &node;
    }

    /// The condition is computed on the values the index stores rather than on the rows, so it cannot use a
    /// function that can return another value on each evaluation, such as `rand`.
    if (node_to_check->type == ActionsDAG::ActionType::FUNCTION && !node_to_check->function_base->isDeterministicInScopeOfQuery())
        return nullptr;

    RPNBuilderTreeNode tree_node(node_to_check, context);

    /// A deterministic function like `plus(blockSize(), 1)` passes the check above, but its name still does not
    /// make it the key column with the same name.
    auto column_name = tree_node.getColumnName();
    if (auto key_column_it = key_columns.find(column_name);
        key_column_it != key_columns.end() && VirtualColumnUtils::isDeterministicInScopeOfQuery(node_to_check))
    {
        /// A name match does not imply a type match: the query-side node can carry a `Nullable` the
        /// granule does not.
        const auto & index_type = key_column_it->second;
        const bool restore_nullable = !node.result_type->equals(*index_type);

        /// INPUT cannot be re-typed: a second input under the same name would be
        /// left unbound, because `ExpressionActions::execute` maps each name to one block column.
        if (restore_nullable && node.type == ActionsDAG::ActionType::INPUT)
            return nullptr;

        /// Only a `Nullable` the query side added is reconcilable: dropping a `Nullable` the granule
        /// holds would substitute values for its NULLs.
        if (restore_nullable && !makeNullableOrLowCardinalityNullable(index_type)->equals(*node.result_type))
            return nullptr;

        const ActionsDAG::Node * result_node = nullptr;

        /// Check if we already created an INPUT for this key column
        auto it = key_column_inputs.find(column_name);
        if (it != key_column_inputs.end())
        {
            result_node = it->second;
        }
        else
        {
            result_node = node_to_check;

            /// Bind to the type the granule block holds, not the query-side type.
            if (node.type != ActionsDAG::ActionType::INPUT)
                result_node = &result_dag.addInput(column_name, index_type);

            key_column_inputs[column_name] = result_node;
        }

        /// Restore the query-side type for the enclosing function. `toNullable` wraps the type
        /// without introducing a NULL, so the mask the granule drives is unchanged.
        if (restore_nullable)
        {
            auto to_nullable_function = FunctionFactory::instance().get("toNullable", context);
            result_node = &result_dag.addFunction(to_nullable_function, {result_node}, {});
        }

        chassert(result_node->result_type->equals(*node.result_type));
        return result_node;
    }

    if (node.type != ActionsDAG::ActionType::FUNCTION || readsValueUnderNull(node))
        return nullptr;

    const auto & arguments = node.children;
    size_t arguments_size = arguments.size();

    ActionsDAG::NodeRawConstPtrs children(arguments_size);

    for (size_t i = 0; i < arguments_size; ++i)
    {
        children[i] = atomFromDAG(*arguments[i], result_dag, context, key_column_inputs);

        if (!children[i])
            return nullptr;
    }

    /// Children carry their query-side types, so `node.function_base` still declares the right type.
    return &result_dag.addFunction(node.function_base, children, {});
}

const ActionsDAG::Node * MergeTreeIndexConditionSet::operatorFromDAG(const ActionsDAG::Node & node,
    ActionsDAG & result_dag,
    const ContextPtr & context,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & node_to_result_node,
    std::unordered_map<String, const ActionsDAG::Node *> & key_column_inputs) const
{
    /// Functions AND, OR, NOT. Replace with bit*.

    const auto * node_to_check = &node;
    while (node_to_check->type == ActionsDAG::ActionType::ALIAS)
        node_to_check = node_to_check->children[0];

    if (node_to_check->column)
        return nullptr;

    if (node_to_check->type != ActionsDAG::ActionType::FUNCTION)
        return nullptr;

    auto function_name = node_to_check->function->getName();
    ActionsDAG::NodeRawConstPtrs temp_ptrs_to_argument;
    const auto & arguments = getArguments(*node_to_check, &result_dag, &temp_ptrs_to_argument);
    size_t arguments_size = arguments.size();

    if (function_name == "not")
    {
        if (arguments_size != 1)
            return nullptr;

        const ActionsDAG::Node * argument = &traverseDAG(*arguments[0], result_dag, context, node_to_result_node, key_column_inputs);

        auto bit_swap_last_two_function = FunctionFactory::instance().get("__bitSwapLastTwo", context);
        return &result_dag.addFunction(bit_swap_last_two_function, {argument}, {});
    }
    if (function_name == "and" || function_name == "indexHint" || function_name == "or")
    {
        if (arguments_size < 1)
            return nullptr;

        ActionsDAG::NodeRawConstPtrs children;
        children.resize(arguments_size);

        for (size_t i = 0; i < arguments_size; ++i)
            children[i] = &traverseDAG(*arguments[i], result_dag, context, node_to_result_node, key_column_inputs);

        FunctionOverloadResolverPtr function;

        if (function_name == "and" || function_name == "indexHint")
            function = FunctionFactory::instance().get("__bitBoolMaskAnd", context);
        else
            function = FunctionFactory::instance().get("__bitBoolMaskOr", context);

        const auto * last_argument = children.back();
        children.pop_back();

        while (!children.empty())
        {
            const auto * before_last_argument = children.back();
            children.pop_back();

            last_argument = &result_dag.addFunction(function, {before_last_argument, last_argument}, {});
        }

        return last_argument;
    }

    return nullptr;
}

/// The truth value of a constant used as a condition. A type with no boolean reading (`String`, a
/// wide integer) only reaches a condition position inside `indexHint`, which never evaluates its
/// arguments, so it states nothing: `getBool` would throw on a `String` and read 256 as false.
static std::optional<bool> tryGetConstantCondition(const ActionsDAG::Node & node)
{
    if (!node.column || !node.result_type->canBeUsedInBooleanContext())
        return {};
    return node.column->getBool(0);
}

bool MergeTreeIndexConditionSet::checkDAGUseless(const ActionsDAG::Node & node, const ContextPtr & context, std::vector<FutureSetPtr> & sets_to_prepare, bool atomic) const
{
    const auto * node_to_check = &node;
    while (node_to_check->type == ActionsDAG::ActionType::ALIAS)
        node_to_check = node_to_check->children[0];

    RPNBuilderTreeNode tree_node(node_to_check, context);

    if (WhichDataType(node.result_type).isSet())
    {
        if (auto set = tree_node.tryGetPreparedSet())
            sets_to_prepare.push_back(set);
        return false;
    }
    if (node.column)
    {
        return readsValueUnderNull(*node_to_check) || (!atomic && tryGetConstantCondition(node).value_or(true));
    }
    if (node_to_check->type == ActionsDAG::ActionType::FUNCTION && !node_to_check->function_base->isDeterministicInScopeOfQuery())
        return true;
    if (node.type == ActionsDAG::ActionType::FUNCTION)
    {
        auto column_name = tree_node.getColumnName();
        if (key_columns.contains(column_name) && VirtualColumnUtils::isDeterministicInScopeOfQuery(node_to_check))
            return false;
        if (readsValueUnderNull(node))
            return true;

        auto function_name = node.function_base->getName();
        const auto & arguments = getArguments(node, nullptr, nullptr);

        if (function_name == "and" || function_name == "or" || function_name == "indexHint")
        {
            /// Can't use std::all_of() because we have to call checkDAGUseless() for all arguments
            /// to populate sets_to_prepare.
            bool all_useless = true;
            for (const auto & arg : arguments)
            {
                /// A constant false child of an OR is its identity element and does not affect
                /// filtering, but the constant check above reports it as not useless, which would
                /// make the whole OR look non-useless even with no indexed column in it.
                if (function_name == "or" && tryGetConstantCondition(*arg) == false)
                    continue;

                bool u = checkDAGUseless(*arg, context, sets_to_prepare, atomic);
                all_useless = all_useless && u;
            }
            return all_useless;
        }
        if (function_name == "not")
            return checkDAGUseless(*arguments.at(0), context, sets_to_prepare, atomic);
        return std::any_of(
            arguments.begin(),
            arguments.end(),
            [&](const auto & arg) { return checkDAGUseless(*arg, context, sets_to_prepare, /*atomic=*/ true); });
    }

    auto column_name = tree_node.getColumnName();
    return !key_columns.contains(column_name);
}


MergeTreeIndexGranulePtr MergeTreeIndexSet::createIndexGranule() const
{
    return std::make_shared<MergeTreeIndexGranuleSet>(index.name, index.sample_block, max_rows);
}

MergeTreeIndexBulkGranulesPtr MergeTreeIndexSet::createIndexBulkGranules() const
{
    return std::make_shared<MergeTreeIndexBulkGranulesSet>(index.sample_block);
}

MergeTreeIndexAggregatorPtr MergeTreeIndexSet::createIndexAggregator() const
{
    return std::make_shared<MergeTreeIndexAggregatorSet>(index.name, index.sample_block, max_rows);
}

MergeTreeIndexConditionPtr MergeTreeIndexSet::createIndexCondition(
    const ActionsDAG::Node * predicate, ContextPtr context) const
{
    ActionsDAGWithInversionPushDown filter_dag(predicate, context, /* boolean_context */ true);
    return std::make_shared<MergeTreeIndexConditionSet>(max_rows, filter_dag, context, index);
}

MergeTreeIndexPtr setIndexCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & /*settings*/)
{
    size_t max_rows = getFieldFromIndexArgumentAST(index.arguments->children[0]).safeGet<size_t>();
    return std::make_shared<MergeTreeIndexSet>(std::move(metadata_snapshot), index, max_rows);
}

void setIndexValidator(const IndexDescription & index, bool /*is_stored_definition*/, const MergeTreeSettings & /*settings*/)
{
    if (!index.arguments || index.arguments->children.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Set index must have exactly one argument");
    if (getFieldFromIndexArgumentAST(index.arguments->children[0]).getType() != Field::Types::UInt64)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Set index argument must be positive integer");
}

}
