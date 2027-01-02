#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/hasNullable.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinSpec.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/PartsSplitter.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/DataTypeNullable.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitRangeStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/Optimizations/optimizeReadInOrder.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/GatherExchangeStep.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/ScatterExchangeStep.h>
#include <Common/logger_useful.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Storages/KeyDescription.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Storages/StorageMerge.h>
#include <Common/typeid_cast.h>

#include <stack>
#include <Common/ListWithMemoryTracking.h>
#include <Common/StackWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB::Setting
{
extern const SettingsBool parallel_replicas_plan_based;
}

namespace DB::QueryPlanOptimizations
{

namespace
{

ISourceStep * checkSupportedReadingStep(IQueryPlanStep * step, bool allow_existing_order)
{
    if (auto * reading = typeid_cast<ReadFromMergeTree *>(step))
    {
        /// Already read-in-order, skip.
        if (!allow_existing_order && reading->getQueryInfo().input_order_info)
            return nullptr;

        const auto & sorting_key = reading->getStorageMetadata()->getSortingKey();
        if (sorting_key.column_names.empty())
            return nullptr;

        return reading;
    }

    if (auto * merge = typeid_cast<ReadFromMerge *>(step))
    {
        if (const auto & order = merge->getInputOrder();
            !allow_existing_order && order && order->used_prefix_of_sorting_key_size)
            return nullptr;

        const auto & tables = merge->getSelectedTables();
        if (tables.empty())
            return nullptr;

        for (const auto & table : tables)
        {
            auto storage = std::get<StoragePtr>(table);
            const auto storage_metadata = storage->getInMemoryMetadataPtr(merge->getContext(), false);
            const auto & sorting_key = storage_metadata->getSortingKey();
            if (sorting_key.column_names.empty())
                return nullptr;
        }

        return merge;
    }

    if (auto * reading = typeid_cast<ReadFromObjectStorageStep *>(step))
    {
        /// Already read-in-order, skip.
        if (!allow_existing_order && reading->getQueryInfo().input_order_info)
        {
            return nullptr;
        }

        const auto & sorting_key = reading->getStorageMetadata()->getSortingKey();
        if (sorting_key.column_names.empty())
        {
            return nullptr;
        }
        return reading;
    }

    return nullptr;
}

using StepStack = VectorWithMemoryTracking<IQueryPlanStep*>;


struct FindReadingStepContext
{
    bool allow_existing_order;
    bool read_in_order_through_join;

    /// Whether an ORDER BY in a distributed plan may read in order at all, i.e. whether the exchange
    /// steps below may be descended. Off by default; see distributed_plan_read_in_order.
    bool distributed_plan_read_in_order = false;

    /// Set while descending a keyless scatter whose pair was verified to collapse, so the gather half
    /// below it may be descended too. A gather reached any other way is a real boundary.
    bool inside_collapsing_exchange_pair = false;

    /// The joins which must be pinned to their order-preserving mode by `keepLeftPipelineInOrder`
    /// when the in-order read is installed. `FilledJoinStep` never appears here: a filled join
    /// preserves the left order unconditionally and needs no pin.
    ListWithMemoryTracking<JoinStep *> joins_to_keep_in_order = {};

    /// Every join the traversal descended through, filled or not. The join-specific guards (the
    /// parallel-replica bailouts and the no-virtual-row INNER check) must see all of them: a
    /// filled INNER join filters rows exactly like a plain one, so judging "went through a join"
    /// by `joins_to_keep_in_order` alone would let filled joins bypass the guards.
    VectorWithMemoryTracking<const IJoin *> traversed_joins = {};

    /// Set when the traversal descends through a step that does per-row CPU work above the reading step:
    /// a `FilterStep`, an `ArrayJoinStep`, a non-trivial `ExpressionStep`, or a preliminary `DistinctStep`.
    bool passed_residual_cpu_step = false;
};

/// Find the gather that tryMakeDistributedRead put directly over a reading step, looking through only
/// the steps findReadingStep itself descends.
GatherExchangeStep * findGatherOverRead(QueryPlan::Node & node, FindReadingStepContext & data)
{
    QueryPlan::Node * current = &node;
    while (current->children.size() == 1)
    {
        current = current->children.front();
        IQueryPlanStep * step = current->step.get();

        if (auto * gather = typeid_cast<GatherExchangeStep *>(step))
        {
            if (!gather->getMaintainSortDescription().has_value() && current->children.size() == 1
                && checkSupportedReadingStep(current->children.front()->step.get(), data.allow_existing_order) != nullptr)
                return gather;
            return nullptr;
        }

        /// Only a step optimizeExchanges lifts the gather through leaves the pair collapsible; anything
        /// else keeps the scatter between the read and the sorting, where it destroys the read's order.
        if (!canHoistGatherThroughStep(*step))
            return nullptr;
    }
    return nullptr;
}

QueryPlan::Node * findReadingStep(QueryPlan::Node & node, FindReadingStepContext & data)
{
    IQueryPlanStep * step = node.step.get();
    if (checkSupportedReadingStep(step, data.allow_existing_order) != nullptr)
        return &node;

    if (node.children.empty())
        return nullptr;

    if (const auto * expression = typeid_cast<ExpressionStep *>(step))
    {
        /// A trivial projection (inputs and aliases only) computes nothing.
        if (!expression->getExpression().trivial())
            data.passed_residual_cpu_step = true;
        return findReadingStep(*node.children.front(), data);
    }

    if (typeid_cast<FilterStep *>(step) || typeid_cast<ArrayJoinStep *>(step))
    {
        data.passed_residual_cpu_step = true;
        return findReadingStep(*node.children.front(), data);
    }

    /// An exchange hands each partition its rows in arrival order, so the read may read in order only if
    /// the scatter/gather pair fuses into an identity shuffle and is dropped, leaving read and sorting together.
    if (auto * scatter = typeid_cast<ScatterExchangeStep *>(step);
        scatter && scatter->getKeys().empty() && data.distributed_plan_read_in_order)
    {
        auto * gather = findGatherOverRead(node, data);
        if (gather && scatter->getResultBucketCount() == gather->getSourceBucketCount())
        {
            data.inside_collapsing_exchange_pair = true;
            return findReadingStep(*node.children.front(), data);
        }
    }

    /// The gather half of a pair the scatter branch above already verified collapses.
    if (auto * gather = typeid_cast<GatherExchangeStep *>(step);
        gather && data.distributed_plan_read_in_order && data.inside_collapsing_exchange_pair
        && node.children.size() == 1
        && checkSupportedReadingStep(node.children.front()->step.get(), data.allow_existing_order) != nullptr)
        return findReadingStep(*node.children.front(), data);

    if (auto * distinct = typeid_cast<DistinctStep *>(step); distinct && distinct->isPreliminary())
    {
        data.passed_residual_cpu_step = true;
        return findReadingStep(*node.children.front(), data);
    }

    if (typeid_cast<CreatingSetsStep *>(step) || typeid_cast<DelayedCreatingSetsStep *>(step))
        return findReadingStep(*node.children.front(), data);

    if (data.read_in_order_through_join)
    {
        const IJoin * join_ptr = nullptr;
        /// A sort column above a join with private labels can have the spelling of a column of the reading step.
        if (const auto * join_step = typeid_cast<const JoinStep *>(step); join_step && !join_step->hasPrivateLabels())
            join_ptr = join_step->getJoin().get();
        if (const auto * join_step = typeid_cast<const FilledJoinStep *>(step); join_step && !join_step->hasPrivateLabels())
        {
            join_ptr = join_step->getJoin().get();
            /// FilledJoinStep is expected to preserve left block order, thus no need to call
            /// keepLeftPipelineInOrder. It also doesn't resize or modify the pipeline.
            chassert(join_ptr->preservesLeftBlockOrder());
        }

        if (join_ptr)
        {
            const auto & join_spec = join_ptr->getJoinSpec();
            auto kind = join_spec.kind;
            auto strictness = join_spec.strictness;
            /// Grace hash join scatters rows into buckets by hash, destroying the input order, so
            /// it never preserves the left stream's order. `MergeJoin` and `SpillingHashJoin`
            /// preserve it only on request: `canPreserveLeftBlockOrder` reports whether the later
            /// `keepLeftPipelineInOrder` call can pin them to an order-preserving mode.
            /// We must not propagate read-in-order through joins that reorder rows.
            if ((strictness == JoinStrictness::Any || strictness == JoinStrictness::All) && isInnerOrLeft(kind)
                && join_ptr->canPreserveLeftBlockOrder())
            {
                auto * reading_step = findReadingStep(*node.children.front(), data);
                if (reading_step)
                {
                    data.traversed_joins.push_back(join_ptr);
                    if (auto * plain_join_step = typeid_cast<JoinStep *>(step))
                        data.joins_to_keep_in_order.push_back(plain_join_step);
                }
                return reading_step;
            }
        }
    }

    return nullptr;
}

/// FixedColumns are columns which values become constants after filtering.
/// In a query "SELECT x, y, z FROM table WHERE x = 1 AND y = 'a' ORDER BY x, y, z"
/// Fixed columns are 'x' and 'y'.
using FixedColumns = UnorderedSetWithMemoryTracking<const ActionsDAG::Node *>;

/// Whether the type is a `Variant` or `Dynamic`, also as an element of a `Tuple` or of a nested `Tuple`: `equals` compares tuples
/// element by element, but `Array` and `Map` values of one type with `compareAt`, which tells apart the types stored in a `Dynamic`.
bool isVariantOrDynamicThroughTuples(const DataTypePtr & type_with_wrappers)
{
    auto type = removeLowCardinalityAndNullable(type_with_wrappers);
    if (isVariant(type) || isDynamic(type))
        return true;
    const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get());
    return tuple && std::ranges::any_of(tuple->getElements(), isVariantOrDynamicThroughTuples);
}

/// Whether `column = constant` holds for several values of the column that sort differently, so it does not fix the column.
/// `equals` pads a `FixedString` with zero bytes against a `String`, so `s = toFixedString('a', 2)` matches `'a'` with any
/// number of trailing zero bytes, also inside `Tuple`, `Variant` and `Dynamic`, but not inside `Array` or `Map` cast to a common type.
bool equalsMatchesSeveralValues(
    const DataTypePtr & column_type_with_wrappers, ColumnPtr constant, const DataTypePtr & constant_type_with_wrappers)
{
    if (const auto * column_const = typeid_cast<const ColumnConst *>(constant.get()))
        constant = column_const->getDataColumnPtr();
    chassert(constant->size() == 1);
    /// NULL is not equal to anything.
    if (constant->isNullAt(0))
        return false;
    constant = removeNullable(constant->convertToFullColumnIfLowCardinality());

    auto column_type = removeLowCardinalityAndNullable(column_type_with_wrappers);
    auto constant_type = removeLowCardinalityAndNullable(constant_type_with_wrappers);

    /// The type of the value that a `Variant` or `Dynamic` constant holds is in the value, not in `constant_type`.
    if (const auto * column_dynamic = typeid_cast<const ColumnDynamic *>(constant.get()))
    {
        /// Inserting into a new column moves the value out of the shared variant.
        auto copy = ColumnDynamic::create();
        copy->insertFrom(*column_dynamic, 0);
        return equalsMatchesSeveralValues(column_type_with_wrappers, copy->getVariantColumnPtr(), copy->getVariantInfo().variant_type);
    }
    if (const auto * column_variant = typeid_cast<const ColumnVariant *>(constant.get()))
    {
        const auto discriminator = column_variant->globalDiscriminatorAt(0);
        return equalsMatchesSeveralValues(
            column_type_with_wrappers,
            column_variant->getVariantPtrByGlobalDiscriminator(discriminator)->cut(column_variant->offsetAt(0), 1),
            assert_cast<const DataTypeVariant &>(*constant_type).getVariant(discriminator));
    }

    if (isString(column_type) && isFixedString(constant_type))
        return true;
    /// A float is compared with a `Decimal`, `DateTime64` or `Time64` in `Float64`, which keeps distinct `Decimal32` values
    /// distinct but not wider ones, so `d = 1.0` matches both `1` and `1.000000000000000001`.
    if (isColumnedAsDecimal(column_type) && !WhichDataType(column_type).isDecimal32() && isFloat(constant_type))
        return true;
    /// Values of several types can be equal to the constant (`'a'` as `String` and `FixedString(1)`) and sort differently.
    if (isVariant(column_type) || isDynamic(column_type))
        return true;
    /// `Array` values without a common type are compared element by element with `equals`, which can match several values.
    /// `equals` looks for the common type without `LowCardinality`, which cannot hold every common type, e.g. `DateTime64`.
    if (isArray(column_type) && isArray(constant_type)
        && !tryGetLeastSupertype(DataTypes{recursiveRemoveLowCardinality(column_type), recursiveRemoveLowCardinality(constant_type)}))
        return true;

    const auto * column_tuple = typeid_cast<const DataTypeTuple *>(column_type.get());
    const auto * constant_tuple = typeid_cast<const DataTypeTuple *>(constant_type.get());
    /// `equals` parses a string into the type of the tuple, so only `Variant` and `Dynamic` elements can match several values.
    if (column_tuple && isStringOrFixedString(constant_type))
        return isVariantOrDynamicThroughTuples(column_type);
    if (!column_tuple || !constant_tuple)
        return false;

    const auto & column_elements = column_tuple->getElements();
    const auto & constant_elements = constant_tuple->getElements();
    if (column_elements.size() != constant_elements.size())
        return false;

    const auto & constant_columns = assert_cast<const ColumnTuple &>(*constant);
    for (size_t i = 0; i < column_elements.size(); ++i)
        if (equalsMatchesSeveralValues(column_elements[i], constant_columns.getColumnPtr(i), constant_elements[i]))
            return true;
    return false;
}

/// Whether `probe IN set_node` fixes `probe` to one value: the set is already built with one element (a tuple set, or a subquery
/// set shipped to replicas as its values), and its element type equals the type of `probe`, ignoring `LowCardinality` and `Nullable`.
bool isSingleElementSetForProbe(const ActionsDAG::Node & set_node, const ActionsDAG::Node & probe)
{
    if (set_node.type != ActionsDAG::ActionType::COLUMN || !set_node.column)
        return false;

    const auto * column_set = checkAndGetColumn<const ColumnSet>(&set_node.column->getDataColumn());
    if (!column_set)
        return false;

    const auto & future_set = column_set->getData();
    const auto * tuple_set = typeid_cast<const FutureSetFromTuple *>(future_set.get());
    const auto * subquery_set = typeid_cast<const FutureSetFromSubquery *>(future_set.get());
    if (!tuple_set && !(subquery_set && subquery_set->isShippedAsValues()))
        return false;

    auto set = future_set->get();
    if (!set || !set->isCreated() || set->getTotalRowCount() != 1 || set->getElementsTypes().size() != 1)
        return false;

    auto probe_type = removeNullable(recursiveRemoveLowCardinality(probe.result_type));
    auto set_type = removeNullable(set->getElementsTypes().front());
    /// `IN` casts the probe to a `Bool` key, which turns every non-zero value into `true`.
    if (isBool(set_type) || !isSameType(*probe_type, *set_type))
        return false;

    /// A float zero matches both signs.
    if (!hasTypeThatCanContainFloat(probe_type))
        return true;
    const auto elements = tuple_set ? tuple_set->getKeyColumns() : set->getSetElements();
    return elements.size() == 1 && elements.front()->size() == 1 && !anyFieldSatisfies((*elements.front())[0], isFloatZeroField);
}

void addFixedColumn(const ActionsDAG::Node * fixed_column, FixedColumns & fixed_columns)
{
    fixed_columns.insert(fixed_column);

    /// Support injective functions chain.
    const ActionsDAG::Node * maybe_injective = fixed_column;
    while (maybe_injective->type == ActionsDAG::ActionType::FUNCTION
        && maybe_injective->children.size() == 1
        && maybe_injective->function_base->isInjective(getFunctionArgumentColumns(*maybe_injective)))
    {
        maybe_injective = maybe_injective->children.front();
        fixed_columns.insert(maybe_injective);
    }
}

/// Right now we find only simple cases like 'and(..., and(..., and(column = value, ...), ...'
/// A single-element `IN`, like `column IN (value)`, fixes the column the same way as `column = value`.
/// Injective functions are supported here. For a condition 'injectiveFunction(x) = 5' column 'x' is fixed.
void appendFixedColumnsFromFilterExpression(const ActionsDAG::Node & filter_expression, FixedColumns & fixed_columns)
{
    StackWithMemoryTracking<const ActionsDAG::Node *> stack;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    stack.push(&filter_expression);

    while (!stack.empty())
    {
        const auto * node = stack.top();
        stack.pop();
        if (!visited.insert(node).second)
            continue;
        if (node->type == ActionsDAG::ActionType::ALIAS)
            stack.push(node->children.front());
        else if (node->type == ActionsDAG::ActionType::FUNCTION)
        {
            const auto & name = node->function_base->getName();
            if (name == "and")
            {
                for (const auto * arg : node->children)
                    stack.push(arg);
            }
            else if (name == "equals")
            {
                const ActionsDAG::Node * maybe_fixed_column = nullptr;
                const ActionsDAG::Node * constant = nullptr;
                size_t num_constant_columns = 0;
                for (const auto & child : node->children)
                {
                    if (child->column)
                    {
                        ++num_constant_columns;
                        constant = child;
                    }
                    else
                        maybe_fixed_column = child;
                }

                if (maybe_fixed_column && num_constant_columns + 1 == node->children.size()
                    && !equalsMatchesSeveralValues(maybe_fixed_column->result_type, constant->column, constant->result_type))
                    addFixedColumn(maybe_fixed_column, fixed_columns);
            }
            else if (name == "in" || name == "globalIn" || name == "nullIn" || name == "globalNullIn")
            {
                if (node->children.size() == 2 && !node->children[0]->column
                    && isSingleElementSetForProbe(*node->children[1], *node->children[0]))
                    addFixedColumn(node->children[0], fixed_columns);
            }
        }
    }
}

void appendExpression(std::optional<ActionsDAG> & dag, const ActionsDAG & expression)
{
    if (dag)
        dag->mergeInplace(expression.clone());
    else
        dag = expression.clone();
}

/// This function builds a common DAG which is a merge of DAGs from Filter and Expression steps chain.
/// Additionally, build a set of fixed columns.
/// `has_row_reducing_step` is set when a step that can remove rows *after* the FINAL merge is
/// encountered (preliminary `DISTINCT` or non-left `ARRAY JOIN`). Unlike PREWHERE/row-level
/// filtering (which runs within each part before the merge and only clears `limit`), such steps
/// make FINAL LIMIT pushdown unsafe: stopping the merge after `N` rows can drop keys that would
/// have survived into the top-`N` once the row-reducing step is applied. `FilterStep` and joins
/// are tracked separately (`has_filter_step` and `FindReadingStepContext::traversed_joins`).
void buildSortingDAG(const QueryPlan::Node & node, std::optional<ActionsDAG> & dag, FixedColumns & fixed_columns, size_t & limit, bool & has_filter_step, bool & has_row_reducing_step)
{
    IQueryPlanStep * step = node.step.get();
    if (const auto * reading = typeid_cast<const ReadFromMergeTree *>(step))
    {
        if (const auto prewhere_info = reading->getPrewhereInfo())
        {
            /// Should ignore limit if there is filtering.
            limit = 0;

            appendExpression(dag, prewhere_info->prewhere_actions);
            if (const auto * filter_expression = dag->tryFindInOutputs(prewhere_info->prewhere_column_name))
                appendFixedColumnsFromFilterExpression(*filter_expression, fixed_columns);

        }
        if (const auto row_level_filter = reading->getRowLevelFilter())
        {
            /// Should ignore limit if there is filtering.
            limit = 0;

            appendExpression(dag, row_level_filter->actions);
            if (const auto * filter_expression = dag->tryFindInOutputs(row_level_filter->column_name))
                appendFixedColumnsFromFilterExpression(*filter_expression, fixed_columns);

        }
        return;
    }

    if (typeid_cast<const JoinStep *>(step) || typeid_cast<const FilledJoinStep *>(step))
    {
        limit = 0;
    }

    if (node.children.empty())
        return;

    buildSortingDAG(*node.children.front(), dag, fixed_columns, limit, has_filter_step, has_row_reducing_step);

    if (typeid_cast<const DistinctStep *>(step))
    {
        limit = 0;
        has_row_reducing_step = true;
    }

    if (const auto * expression = typeid_cast<const ExpressionStep *>(step))
    {
        const auto & actions = expression->getExpression();

        /// Should ignore limit because arrayJoin() can reduce the number of rows in case of empty array.
        if (actions.hasArrayJoin())
        {
            limit = 0;
            has_row_reducing_step = true;
        }

        appendExpression(dag, actions);
    }

    if (const auto * filter = typeid_cast<const FilterStep *>(step))
    {
        /// Should ignore limit if there is filtering.
        limit = 0;
        has_filter_step = true;

        appendExpression(dag, filter->getExpression());
        if (const auto * filter_expression = dag->tryFindInOutputs(filter->getFilterColumnName()))
            appendFixedColumnsFromFilterExpression(*filter_expression, fixed_columns);
    }

    if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(step))
    {
        /// Should ignore limit because ARRAY JOIN can reduce the number of rows in case of empty array.
        /// But in case of LEFT ARRAY JOIN the result number of rows is always bigger, unless a fused filter drops them.
        if (!array_join->isLeft() || array_join->hasElementFilter())
        {
            limit = 0;
            has_row_reducing_step = true;
        }

        if (dag)
        {
            /// Remove array joined columns from outputs.
            /// Types are changed after ARRAY JOIN, and we can't use this columns anyway.
            const auto & array_joined_columns = array_join->getColumns();
            dag->removeFromOutputs(NameSet(array_joined_columns.begin(), array_joined_columns.end()));
        }
    }
}

/// Add more functions to fixed columns.
/// Functions result is fixed if all arguments are fixed or constants.
void enrichFixedColumns(const ActionsDAG & dag, FixedColumns & fixed_columns)
{
    /// First, collect names of all fixed INPUT nodes.
    /// This is needed because after DAG merging, there can be multiple INPUT nodes
    /// with the same column name (e.g., one from filter expression and one from SELECT).
    /// If any INPUT node with a given name is fixed, all INPUT nodes with that name should be fixed.
    UnorderedSetWithMemoryTracking<std::string_view> fixed_input_names;
    for (const auto * node : fixed_columns)
    {
        if (node->type == ActionsDAG::ActionType::INPUT)
            fixed_input_names.insert(node->result_name);
    }

    /// Add all INPUT nodes with matching names to fixed_columns.
    for (const auto & node : dag.getNodes())
    {
        if (node.type == ActionsDAG::ActionType::INPUT && fixed_input_names.contains(node.result_name))
            fixed_columns.insert(&node);
    }

    struct Frame
    {
        const ActionsDAG::Node * node;
        size_t next_child = 0;
    };

    StackWithMemoryTracking<Frame> stack;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    for (const auto & node : dag.getNodes())
    {
        if (visited.contains(&node))
            continue;

        stack.push({&node});
        visited.insert(&node);
        while (!stack.empty())
        {
            auto & frame = stack.top();
            for (; frame.next_child < frame.node->children.size(); ++frame.next_child)
                if (!visited.contains(frame.node->children[frame.next_child]))
                    break;

            if (frame.next_child < frame.node->children.size())
            {
                const auto * child = frame.node->children[frame.next_child];
                visited.insert(child);
                stack.push({child});
                ++frame.next_child;
            }
            else
            {
                /// Ignore constants here, will check them separately
                if (!frame.node->column)
                {
                    if (frame.node->type == ActionsDAG::ActionType::ALIAS)
                    {
                        if (fixed_columns.contains(frame.node->children.at(0)))
                            fixed_columns.insert(frame.node);
                    }
                    else if (frame.node->type == ActionsDAG::ActionType::FUNCTION)
                    {
                        if (frame.node->function_base->isDeterministicInScopeOfQuery())
                        {
                            //std::cerr << "*** enrichFixedColumns check " << frame.node->result_name << std::endl;
                            bool all_args_fixed_or_const = true;
                            for (const auto * child : frame.node->children)
                            {
                                if (!child->column && !fixed_columns.contains(child))
                                {
                                    //std::cerr << "*** enrichFixedColumns fail " << child->result_name <<  ' ' << static_cast<const void *>(child) << std::endl;
                                    all_args_fixed_or_const = false;
                                }
                            }

                            if (all_args_fixed_or_const)
                            {
                                //std::cerr << "*** enrichFixedColumns add " << frame.node->result_name << ' ' << static_cast<const void *>(frame.node) << std::endl;
                                fixed_columns.insert(frame.node);
                            }
                        }
                    }
                }

                stack.pop();
            }
        }
    }
}

const ActionsDAG::Node * addMonotonicChain(ActionsDAG & dag, const ActionsDAG::Node * node, const MatchedTrees::Match * match, const std::string & input_name)
{
    if (!match->monotonicity)
        return &dag.addInput(input_name, node->result_type);

    if (node->type == ActionsDAG::ActionType::ALIAS)
        return &dag.addAlias(*addMonotonicChain(dag, node->children.front(), match, input_name), node->result_name);

    ActionsDAG::NodeRawConstPtrs args;
    args.reserve(node->children.size());
    for (const auto * child : node->children)
    {
        if (child == match->monotonicity->child_node)
            args.push_back(addMonotonicChain(dag, match->monotonicity->child_node, match->monotonicity->child_match, input_name));
        else
            args.push_back(&dag.addColumn(child->column, child->result_type, child->result_name));
    }

    return &dag.addFunction(node->function_base, std::move(args), node->result_name);
}

struct SortingInputOrder
{
    InputOrderInfoPtr input_order{};
    /// This is needed for virtual row optimization.
    /// Convert the PR values to ORDER BY key.
    /// If empty, the optimization cannot be applied.
    std::optional<ActionsDAG> virtual_row_conversion{};
};

/// For the case when the order of keys is important (ORDER BY keys).
SortingInputOrder buildInputOrderFromSortDescription(
    const FixedColumns & fixed_columns,
    const std::optional<ActionsDAG> & dag,
    const SortDescription & description,
    const KeyDescription & sorting_key,
    const Names & pk_column_names,
    size_t limit)
{
    //std::cerr << "------- buildInputOrderInfo " << std::endl;
    SortDescription order_key_prefix_descr;
    order_key_prefix_descr.reserve(description.size());

    MatchedTrees::Matches matches;
    FixedColumns fixed_key_columns;

    const auto & sorting_key_dag = sorting_key.expression->getActionsDAG();

    if (dag)
    {
        matches = matchTrees(sorting_key_dag.getOutputs(), *dag);

        for (const auto & [node, match] : matches)
        {
            //std::cerr << "------- matching " << static_cast<const void *>(node) << " " << node->result_name
            //    << " to " << static_cast<const void *>(match.node) << " " << (match.node ? match.node->result_name : "") << std::endl;
            if (!match.monotonicity || match.monotonicity->strict)
            {
                if (match.node && fixed_columns.contains(node))
                    fixed_key_columns.insert(match.node);
            }
        }

        enrichFixedColumns(sorting_key_dag, fixed_key_columns);
    }

    /// This is a result direction we will read from MergeTree
    ///  1 - in same order of keys,
    /// -1 - in reverse order of keys,
    ///  0 - usual read, don't apply optimization
    ///
    /// So far, 0 means any direction is possible. It is ok for constant prefix.
    int read_direction = 0;
    size_t next_description_column = 0;
    size_t next_sort_key = 0;

    /// Count of consecutive fixed (constant) sorting key columns from the start.
    /// Incremented only while all previous columns were also fixed.
    size_t num_leading_fixed = 0;
    bool leading_fixed_streak = true;

    bool can_optimize_virtual_row = true;

    struct MatchInfo
    {
        const ActionsDAG::Node * source = nullptr;
        const ActionsDAG::Node * fixed_column = nullptr;
        const MatchedTrees::Match * monotonic = nullptr;
    };

    VectorWithMemoryTracking<MatchInfo> match_infos;
    match_infos.reserve(description.size());

    /// For every fixed `ORDER BY` column: the read direction in which it is ordered like its key column, 0 if there is none.
    VectorWithMemoryTracking<int> fixed_column_directions;

    while (next_description_column < description.size() && next_sort_key < sorting_key.column_names.size())
    {
        const auto & sorting_key_column = sorting_key.column_names[next_sort_key];
        int reverse_indicator = (!sorting_key.reverse_flags.empty() && sorting_key.reverse_flags[next_sort_key]) ? -1 : 1;
        const auto & sort_column_description = description[next_description_column];

        /// The NULL/NaN placement check below can only run after this iteration consumed the key, so
        /// remember how much was consumed and undo it when the check rejects the key. Otherwise the
        /// rejected key would still widen `next_sort_key`, which becomes
        /// `InputOrderInfo::used_prefix_of_sorting_key_size` - the width the storage actually reads with
        /// and applies a hard `LIMIT` to - and the read would stop on a row the advertised prefix does
        /// not order.
        const size_t prev_sort_key = next_sort_key;
        const size_t prev_match_infos_size = match_infos.size();
        const size_t prev_order_key_prefix_size = order_key_prefix_descr.size();

        /// If required order depend on collation, it cannot be matched with primary key order.
        /// Because primary keys cannot have collations.
        if (sort_column_description.collator)
            break;

        /// A part stores a `Nullable` or `Float` key with its NULLs and NaNs at one physical end - the
        /// forward end for an ordinary key column, the other one for a key column declared `DESC` (a
        /// reverse flag) - and reading the part cannot move them. Whether the requested order is
        /// satisfiable therefore depends on the direction the key is read in, which is known only below,
        /// after the monotonicity of the match is applied: `ORDER BY negate(x)` over an ascending key is
        /// served by a *backward* read, which surfaces the NaNs first while `ASC NULLS LAST` wants them
        /// last. The check is at the end of the iteration; here we only note the column's kind.
        /// `LowCardinality` is unwrapped as well: a `LowCardinality(Float64)` key (allowed with
        /// `allow_suspicious_low_cardinality_types`) holds `NaN`s at a physical end just like a plain one.
        const auto & sorting_key_type = sorting_key.data_types[next_sort_key];
        const auto column_is_nullable
            = isNullableOrLowCardinalityNullable(sorting_key_type) || isFloat(*removeLowCardinalityAndNullable(sorting_key_type));

        /// Direction for current sort key.
        int current_direction = 0;
        bool strict_monotonic = true;

        const ActionsDAG::Node * sort_column_node = sorting_key_dag.tryFindInOutputs(sorting_key_column);
        /// This should not happen.
        if (!sort_column_node)
            break;

        if (!dag)
        {
            /// This is possible if there were no Expression or Filter steps in Plan.
            /// Example: SELECT * FROM tab ORDER BY a, b

            if (sort_column_node->type != ActionsDAG::ActionType::INPUT)
                break;

            if (sort_column_description.column_name != sorting_key_column)
                break;

            current_direction = sort_column_description.direction * reverse_indicator;

            //std::cerr << "====== (no dag) Found direct match" << std::endl;

            match_infos.push_back({.source = sort_column_node});
            ++next_description_column;
            ++next_sort_key;
            leading_fixed_streak = false;
        }
        else
        {
            const ActionsDAG::Node * sort_node = dag->tryFindInOutputs(sort_column_description.column_name);
             /// It is possible when e.g. sort by array joined column.
            if (!sort_node)
                break;

            const auto & match = matches[sort_node];

            //std::cerr << "====== Finding match for " << sort_column_node->result_name << ' ' << static_cast<const void *>(sort_column_node) << std::endl;

            if (match.node && match.node == sort_column_node)
            {
                //std::cerr << "====== Found direct match" << std::endl;

                /// If the ORDER BY column is fixed (constant due to WHERE clause),
                /// don't let it determine read direction - skip to next columns.
                /// Example: ORDER BY tenant, event_time DESC with WHERE tenant='42'
                /// tenant is constant, so read direction should come from event_time DESC.
                /// The key column has to be fixed as well: `toDate(ts) = '2024-01-01'` fixes `toDate(ts)` but not the key column `ts`.
                if (fixed_columns.contains(sort_node) && fixed_key_columns.contains(sort_column_node))
                {
                    int direction = sort_column_description.direction * reverse_indicator;
                    if (match.monotonicity)
                        direction = match.monotonicity->strict ? direction * match.monotonicity->direction : 0;
                    const bool requests_nulls_last = sort_column_description.direction == sort_column_description.nulls_direction;
                    if (column_is_nullable && (direction * reverse_indicator == 1) != requests_nulls_last)
                        direction = 0;
                    fixed_column_directions.push_back(direction);

                    /// Still add the fixed column to the sort description (required for sort matching)
                    /// but don't set current_direction so it won't influence read_direction.
                    match_infos.push_back({.source = sort_node, .monotonic = match.monotonicity ? &match : nullptr});
                    order_key_prefix_descr.push_back(sort_column_description);
                    ++next_description_column;
                    ++next_sort_key;
                    if (leading_fixed_streak)
                        ++num_leading_fixed;
                    continue;
                }

                /// We try to find the match first even if column is fixed. In this case, potentially more keys will match.
                /// Example: 'table (x Int32, y Int32) ORDER BY x + 1, y + 1'
                ///          'SELECT x, y FROM table WHERE x = 42 ORDER BY x + 1, y + 1'
                /// Here, 'x + 1' would be a fixed point. But it is reasonable to read-in-order.

                current_direction = sort_column_description.direction * reverse_indicator;
                if (match.monotonicity)
                {
                    current_direction *= match.monotonicity->direction;
                    strict_monotonic = match.monotonicity->strict;
                    match_infos.push_back({.source = sort_node, .monotonic = &match});
                }
                else
                    match_infos.push_back({.source = sort_node});

                ++next_description_column;
                ++next_sort_key;
                leading_fixed_streak = false;
            }
            else if (fixed_key_columns.contains(sort_column_node))
            {
                // A key column fixed by WHERE is skipped here without emitting a MatchInfo, so the
                // matched columns after it become non-contiguous in the key. The virtual row builder
                // and pk_header both assume the required key columns are a contiguous prefix and index
                // them densely, so a skipped key shifts every later column onto the wrong key column
                // (wrong value -> boundary violation, wrong type -> "Virtual row has different type").
                // Disable virtual rows whenever a key column is skipped, e.g. pk (a,b) a=1 order by b:
                // 1st part (0, 100), (1, 2), (1, 3), (1, 4)
                // 2nd part (0, 100), (1, 2), (1, 3), (1, 4).
                can_optimize_virtual_row = false;

                //std::cerr << "+++++++++ Found fixed key by match" << std::endl;
                ++next_sort_key;
                if (leading_fixed_streak)
                    ++num_leading_fixed;
            }
            else
            {
                //std::cerr << "====== Check for fixed const : " << bool(sort_node->column) << " fixed : " << fixed_columns.contains(sort_node) << std::endl;
                bool is_fixed_column = sort_node->column || fixed_columns.contains(sort_node);
                if (!is_fixed_column)
                    break;

                if (!sort_node->column)
                    /// Virtual row for fixed column from order by is not supported now.
                    /// TODO: we can do it for the simple case,
                    /// But it's better to remove fixed columns from ORDER BY completely, e.g:
                    /// WHERE x = 42 ORDER BY x, y    =>    WHERE x = 42 ORDER BY y
                    can_optimize_virtual_row = false;

                match_infos.push_back({.source = sort_node, .fixed_column = sort_node});
                order_key_prefix_descr.push_back(sort_column_description);
                ++next_description_column;
            }
        }

        /** The NULLs and NaNs of this key column come out at the end of the stream when the part is read
          * in the direction that has them last, and at its beginning otherwise; `nulls_direction` asks for
          * them last exactly when it agrees with `direction` (`ASC NULLS LAST`, `DESC NULLS FIRST`). A
          * mismatch cannot be repaired downstream - the sort is elided, which is the point of this
          * optimization - so the match ends here.
          *
          * `current_direction` is the direction the key is read in, with the monotonicity of the match
          * already applied, and `reverse_indicator` says which physical end holds the NULLs and NaNs.
          */
        if (column_is_nullable && current_direction != 0)
        {
            const bool produces_nulls_last = current_direction * reverse_indicator == 1;
            const bool requests_nulls_last = sort_column_description.direction == sort_column_description.nulls_direction;
            if (produces_nulls_last != requests_nulls_last)
            {
                /// `next_description_column` is not read after the loop, so it is left alone.
                next_sort_key = prev_sort_key;
                match_infos.resize(prev_match_infos_size);
                order_key_prefix_descr.resize(prev_order_key_prefix_size);
                break;
            }
        }

        /// read_direction == 0 means we can choose any global direction.
        /// current_direction == 0 means current key if fixed and any direction is possible for it.
        if (current_direction && read_direction && current_direction != read_direction)
            break;

        if (read_direction == 0)
            read_direction = current_direction;

        if (current_direction)
            order_key_prefix_descr.push_back(sort_column_description);

        if (current_direction && !strict_monotonic)
            break;
    }

    if (order_key_prefix_descr.empty())
        return {};

    /// If all ORDER BY columns were fixed (constant), read_direction is still 0.
    /// Default to ascending (1) since the data is trivially sorted when all columns are constant.
    /// But only if we actually matched some key columns (next_sort_key > 0).
    /// If next_sort_key == 0, the ORDER BY doesn't match the key prefix at all.
    if (read_direction == 0)
    {
        if (next_sort_key > 0)
            read_direction = 1;
        else
            return {};
    }

    /// If the prefix description is used, we can't restore the full description from PK value.
    if (pk_column_names.size() < next_sort_key)
        can_optimize_virtual_row = false;

    /// The virtual row takes a fixed `ORDER BY` column from the index like any other key column.
    /// It bounds the rows only if the read goes in the direction of the column, as if the column was not fixed.
    if (std::ranges::any_of(fixed_column_directions, [&](int direction) { return direction != read_direction; }))
        can_optimize_virtual_row = false;

    auto order_info = std::make_shared<InputOrderInfo>(order_key_prefix_descr, next_sort_key, read_direction, limit, num_leading_fixed);

    std::optional<ActionsDAG> virtual_row_conversion;
    if (can_optimize_virtual_row)
    {
        ActionsDAG virtual_row_dag;
        virtual_row_dag.getOutputs().reserve(match_infos.size());
        size_t next_pk_name = 0;
        for (const auto & info : match_infos)
        {
            const ActionsDAG::Node * output = nullptr;
            if (info.fixed_column)
                output = &virtual_row_dag.addColumn(info.fixed_column->column, info.fixed_column->result_type, info.fixed_column->result_name);
            else
            {
                if (info.monotonic)
                    output = addMonotonicChain(virtual_row_dag, info.source, info.monotonic, pk_column_names[next_pk_name]);
                else
                {
                    output = &virtual_row_dag.addInput(pk_column_names[next_pk_name], info.source->result_type);
                    if (pk_column_names[next_pk_name] != info.source->result_name)
                        output = &virtual_row_dag.addAlias(*output, info.source->result_name);
                }

                ++next_pk_name;
            }

            virtual_row_dag.getOutputs().push_back(output);
        }
        virtual_row_conversion = std::move(virtual_row_dag);
    }

    return {std::move(order_info), std::move(virtual_row_conversion)};
}

/// We may need a few different sort descriptions here.
/// For example:
///
///   create table tab (a Int32, b Int32, c Int32, d Int32) engine = MergeTree order by (a, b, c);
///   select a, any(b), c, d from tab where b = 1 group by a, c, d order by c, d;
///
/// We would like to have:
/// (a, b, c) - a sort description for reading from table (it's into input_order)
/// (a, c) - a sort description for merging (an input of AggregatingInOrderTransfrom is sorted by this GROUP BY keys)
/// (a, c, d) - a group by sort description (an input of FinishAggregatingInOrderTransform is sorted by all GROUP BY keys)
///
/// The group by sort description is filled in optimizeAggregationInOrder now.
///
/// Sort description from input_order is not actually used. ReadFromMergeTree reads only PK prefix size.
/// We should remove it later.
struct InputOrder
{
    InputOrderInfoPtr input_order;
    SortDescription sort_description;
    /// False when a Merge table's children read the matched prefix in opposite physical directions,
    /// so that a single sort_description cannot describe all of them.
    bool children_directions_agree = true;
    /// Whether a key matched a sorting key column through a monotonic function rather than directly.
    bool has_monotonic_match = false;
};

/// For the case when the order of keys is not important (GROUP BY / DISTINCT)
InputOrder buildInputOrderFromUnorderedKeys(
    const FixedColumns & fixed_columns,
    const std::optional<ActionsDAG> & dag,
    const Names & unordered_keys,
    const ActionsDAG & sorting_key_dag,
    const Names & sorting_key_columns,
    const std::vector<bool> & sorting_key_reverse_flags) // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `KeyDescription::reverse_flags` is std::vector
{
    MatchedTrees::Matches matches;
    FixedColumns fixed_key_columns;

    /// For every column in PK find any match from GROUP BY key.
    using ReverseMatches = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, MatchedTrees::Matches::const_iterator>;
    ReverseMatches reverse_matches;
    UnorderedSetWithMemoryTracking<std::string_view> not_matched_keys(unordered_keys.begin(), unordered_keys.end());

    if (dag)
    {
        matches = matchTrees(sorting_key_dag.getOutputs(), *dag);

        for (const auto & [node, match] : matches)
        {
            if (!match.monotonicity || match.monotonicity->strict)
            {
                if (match.node && fixed_columns.contains(node))
                    fixed_key_columns.insert(match.node);
            }
        }

        enrichFixedColumns(sorting_key_dag, fixed_key_columns);

        for (const auto * output : dag->getOutputs())
        {
            auto it = matches.find(output);
            const MatchedTrees::Match * match = &it->second;
            if (match->node)
            {
                // ensure that output is in aggregation keys (not_matched_keys at this point just a set of aggregation keys)
                // the output can be removed for filters, so it'll not be present in corresponding header,
                // and parent aggregation step will have no such column/expr in keys
                if (!not_matched_keys.contains(output->result_name))
                    continue;

                auto [jt, inserted] = reverse_matches.emplace(match->node, it);
                if (!inserted)
                {
                    /// Find the best match for PK node.
                    /// Direct match > strict monotonic > monotonic.
                    const MatchedTrees::Match * prev_match = &jt->second->second;
                    bool is_better = prev_match->monotonicity && !match->monotonicity;
                    if (!is_better)
                    {
                        bool both_monotionic = prev_match->monotonicity && match->monotonicity;
                        is_better = both_monotionic && match->monotonicity->strict && !prev_match->monotonicity->strict;
                    }

                    if (is_better)
                        jt->second = it;
                }
            }
        }
    }

    /// This is a result direction we will read from MergeTree
    ///  1 - in order,
    /// -1 - in reverse order,
    ///  0 - usual read, don't apply optimization
    ///
    /// So far, 0 means any direction is possible. It is ok for constant prefix.
    int read_direction = 0;
    size_t next_sort_key = 0;
    bool has_monotonic_match = false;

    SortDescription sort_description;
    sort_description.reserve(unordered_keys.size());

    SortDescription order_key_prefix_descr;
    order_key_prefix_descr.reserve(sorting_key_columns.size());

    while (!not_matched_keys.empty() && next_sort_key < sorting_key_columns.size())
    {
        const auto & sorting_key_column = sorting_key_columns[next_sort_key];
        /// A reverse (DESC) sorting-key column is read in the opposite physical direction,
        /// so sort_description must carry that sign (same as buildInputOrderFromSortDescription does).
        const int reverse_indicator
            = (!sorting_key_reverse_flags.empty() && sorting_key_reverse_flags[next_sort_key]) ? -1 : 1;

        /// Direction for current sort key.
        int current_direction = 0;
        bool strict_monotonic = true;
        UnorderedSetWithMemoryTracking<std::string_view>::iterator group_by_key_it;

        const ActionsDAG::Node * sort_column_node = sorting_key_dag.tryFindInOutputs(sorting_key_column);
        /// This should not happen.
        if (!sort_column_node)
            break;

        if (!dag)
        {
            /// This is possible if there were no Expression or Filter steps in Plan.
            /// Example: SELECT * FROM tab GROUP BY a, b

            if (sort_column_node->type != ActionsDAG::ActionType::INPUT)
                break;

            group_by_key_it = not_matched_keys.find(sorting_key_column);
            if (group_by_key_it == not_matched_keys.end())
                break;

            current_direction = 1;

            //std::cerr << "====== (no dag) Found direct match" << std::endl;
            ++next_sort_key;
        }
        else
        {
            const MatchedTrees::Match * match = nullptr;
            const ActionsDAG::Node * group_by_key_node = nullptr;
            if (const auto match_it = reverse_matches.find(sort_column_node); match_it != reverse_matches.end())
            {
                group_by_key_node = match_it->second->first;
                match = &match_it->second->second;
            }

            //std::cerr << "====== Finding match for " << sort_column_node->result_name << ' ' << static_cast<const void *>(sort_column_node) << std::endl;

            if (match && match->node)
                group_by_key_it = not_matched_keys.find(group_by_key_node->result_name);

            if (match && match->node && group_by_key_it != not_matched_keys.end())
            {
                //std::cerr << "====== Found direct match" << std::endl;

                current_direction = 1;
                if (match->monotonicity)
                {
                    has_monotonic_match = true;
                    current_direction *= match->monotonicity->direction;
                    strict_monotonic = match->monotonicity->strict;
                }

                ++next_sort_key;
            }
            else if (fixed_key_columns.contains(sort_column_node))
            {
                //std::cerr << "+++++++++ Found fixed key by match" << std::endl;
                ++next_sort_key;
            }
            else
                break;
        }

        /// read_direction == 0 means we can choose any global direction.
        /// current_direction == 0 means current key if fixed and any direction is possible for it.
        if (current_direction && read_direction && current_direction != read_direction)
            break;

        if (read_direction == 0 && current_direction != 0)
            read_direction = current_direction;

        if (current_direction)
        {
            /// Aggregation in order will always read in table order.
            /// Here, current_direction is a direction which will be applied to every key.
            /// Example:
            ///   CREATE TABLE t (x, y, z) ENGINE = MergeTree ORDER BY (x, y)
            ///   SELECT ... FROM t GROUP BY negate(y), negate(x), z
            /// Here, current_direction will be -1 cause negate() is negative montonic,
            /// Prefix sort description for reading will be (negate(y) DESC, negate(x) DESC),
            /// Sort description for GROUP BY will be (negate(y) DESC, negate(x) DESC, z).
            //std::cerr << "---- adding " << std::string(*group_by_key_it) << std::endl;
            /// A sorting-key column is stored ASC NULLS LAST forward and DESC NULLS FIRST reversed,
            /// and NULL/NaN are fixed points of a monotonic match, so relative to the advertised
            /// direction the nulls are last exactly when reverse_indicator is 1.
            sort_description.emplace_back(SortColumnDescription(
                std::string(*group_by_key_it), current_direction * reverse_indicator, current_direction));
            order_key_prefix_descr.emplace_back(SortColumnDescription(std::string(*group_by_key_it), current_direction));
            not_matched_keys.erase(group_by_key_it);
        }
        else
        {
            /// If column is fixed, will read it in table order as well.
            //std::cerr << "---- adding " << sorting_key_column << std::endl;
            order_key_prefix_descr.emplace_back(SortColumnDescription(sorting_key_column, 1));
        }

        if (current_direction && !strict_monotonic)
            break;
    }

    if (read_direction == 0 || sort_description.empty())
        return {};

    auto input_order = std::make_shared<InputOrderInfo>(order_key_prefix_descr, next_sort_key, /*read_direction*/ 1, /* limit */ 0);
    return {.input_order = std::move(input_order), .sort_description = std::move(sort_description), .has_monotonic_match = has_monotonic_match};
}

SortingInputOrder buildInputOrderFromSortDescription(
    const ReadFromMergeTree * reading,
    const FixedColumns & fixed_columns,
    const std::optional<ActionsDAG> & dag,
    const SortDescription & description,
    size_t limit)
{
    const auto & sorting_key = reading->getStorageMetadata()->getSortingKey();
    const auto & pk_column_names = reading->getStorageMetadata()->getPrimaryKey().column_names;

    return buildInputOrderFromSortDescription(
        fixed_columns,
        dag, description,
        sorting_key,
        pk_column_names,
        limit);
}

SortingInputOrder buildInputOrderFromSortDescription(
    const ReadFromObjectStorageStep * reading,
    const FixedColumns & fixed_columns,
    const std::optional<ActionsDAG> & dag,
    const SortDescription & description,
    size_t limit)
{
    const auto & sorting_key = reading->getStorageMetadata()->getSortingKey();
    const auto & pk_column_names = sorting_key.column_names;

    return buildInputOrderFromSortDescription(
        fixed_columns,
        dag, description,
        sorting_key,
        pk_column_names,
        limit);
}


/// Build a per-child-plan DAG suitable for matching sort columns against a `MergeTree`'s
/// sorting key. The inner plan (the child plan of `ReadFromMerge`) executes first and feeds
/// into the outer plan; this function builds them in that order:
///
/// 1. Walk the child plan to collect its prewhere/expression/filter chain into `combined_dag`.
///    After filter push-down moves the WHERE condition into the inner `MergeTree`'s prewhere,
///    the renaming and `materialize` aliasing performed by `convertAndFilterSourceStream`
///    lives entirely inside the merge node — this is the chain we recover here.
/// 2. Clone the outer DAG (which originally lives in the caller and outlives this call) and
///    merge it on top using `mergeInplace`, recording the input remapping it performs.
/// 3. Remap the original `outer_fixed_columns` through the clone mapping plus the
///    `mergeInplace` input remapping, so the resulting `FixedColumns` point at the right
///    nodes in the combined DAG.
///
/// `matchTrees` itself looks through `materialize`/`identity` wrappers, so we do not need
/// to mutate the DAG to strip them.
void buildCombinedDAGForMergeChildPlan(
    QueryPlan * child_plan,
    const std::optional<ActionsDAG> & outer_dag,
    const FixedColumns & outer_fixed_columns,
    std::optional<ActionsDAG> & combined_dag,
    FixedColumns & combined_fixed_columns,
    size_t & limit)
{
    if (child_plan && child_plan->isInitialized())
    {
        /// The FINAL limit pushdown gate is checked only on the `ReadFromMergeTree` path, not on
        /// the `ReadFromMerge` child-plan path handled here, so the filter-step flag is unused.
        bool has_filter_step_unused = false;
        bool has_row_reducing_step_unused = false;
        buildSortingDAG(*child_plan->getRootNode(), combined_dag, combined_fixed_columns, limit, has_filter_step_unused, has_row_reducing_step_unused);
    }

    if (outer_dag)
    {
        ActionsDAG::NodeMapping clone_mapping;
        ActionsDAG outer_clone = outer_dag->clone(clone_mapping);

        if (!combined_dag)
        {
            combined_dag.emplace(std::move(outer_clone));

            for (const auto * outer_node : outer_fixed_columns)
            {
                auto it = clone_mapping.find(outer_node);
                if (it != clone_mapping.end())
                    combined_fixed_columns.insert(it->second);
            }
        }
        else
        {
            ActionsDAG::NodeMapping inputs_map;
            combined_dag->mergeInplace(std::move(outer_clone), inputs_map, /*remove_dangling_inputs=*/ false);

            for (const auto * outer_node : outer_fixed_columns)
            {
                auto it = clone_mapping.find(outer_node);
                if (it == clone_mapping.end())
                    continue;
                const auto * mapped = it->second;
                if (auto remap_it = inputs_map.find(mapped); remap_it != inputs_map.end())
                    mapped = remap_it->second;
                combined_fixed_columns.insert(mapped);
            }
        }
    }

    if (combined_dag && !combined_fixed_columns.empty())
        enrichFixedColumns(*combined_dag, combined_fixed_columns);
}

SortingInputOrder buildInputOrderFromSortDescription(
    ReadFromMerge * merge,
    const FixedColumns & outer_fixed_columns,
    const std::optional<ActionsDAG> & outer_dag,
    const SortDescription & description,
    size_t outer_limit)
{
    const auto & tables = merge->getSelectedTables();
    auto child_plans = merge->getAllChildPlans();

    SortingInputOrder order_info;
    size_t table_idx = 0;
    for (const auto & table : tables)
    {
        auto storage = std::get<StoragePtr>(table);
        auto metadata = storage->getInMemoryMetadataPtr(merge->getContext(), false);
        const auto & sorting_key = metadata->getSortingKey();

        if (sorting_key.column_names.empty())
            return {};

        std::optional<ActionsDAG> combined_dag;
        FixedColumns combined_fixed_columns;
        size_t combined_limit = outer_limit;
        QueryPlan * child_plan = (table_idx < child_plans.size()) ? child_plans[table_idx] : nullptr;
        buildCombinedDAGForMergeChildPlan(
            child_plan, outer_dag, outer_fixed_columns, combined_dag, combined_fixed_columns, combined_limit);

        auto table_order_info = buildInputOrderFromSortDescription(
            combined_fixed_columns,
            combined_dag, description,
            sorting_key,
            {},
            combined_limit);

        if (!table_order_info.input_order)
            return {};

        if (!order_info.input_order)
            order_info = std::move(table_order_info);
        else if (*order_info.input_order != *table_order_info.input_order)
            return {};

        ++table_idx;
    }

    return order_info;
}

InputOrder buildInputOrderFromUnorderedKeys(
    ReadFromMergeTree * reading,
    const FixedColumns & fixed_columns,
    const std::optional<ActionsDAG> & dag,
    const Names & unordered_keys)
{
    const auto & sorting_key = reading->getStorageMetadata()->getSortingKey();
    const auto & sorting_key_columns = sorting_key.column_names;

    return buildInputOrderFromUnorderedKeys(
        fixed_columns,
        dag, unordered_keys,
        sorting_key.expression->getActionsDAG(), sorting_key_columns, sorting_key.reverse_flags);
}

InputOrder buildInputOrderFromUnorderedKeys(
    ReadFromObjectStorageStep * reading,
    const FixedColumns & fixed_columns,
    const std::optional<ActionsDAG> & dag,
    const Names & unordered_keys)
{
    const auto & sorting_key = reading->getStorageMetadata()->getSortingKey();
    const auto & sorting_key_columns = sorting_key.column_names;

    return buildInputOrderFromUnorderedKeys(
        fixed_columns,
        dag, unordered_keys,
        sorting_key.expression->getActionsDAG(), sorting_key_columns, sorting_key.reverse_flags);
}

InputOrder buildInputOrderFromUnorderedKeys(
    ReadFromMerge * merge,
    const FixedColumns & outer_fixed_columns,
    const std::optional<ActionsDAG> & outer_dag,
    const Names & unordered_keys)
{
    const auto & tables = merge->getSelectedTables();
    auto child_plans = merge->getAllChildPlans();

    InputOrder order_info;
    size_t table_idx = 0;
    for (const auto & table : tables)
    {
        auto storage = std::get<StoragePtr>(table);
        const auto storage_metadata = storage->getInMemoryMetadataPtr(merge->getContext(), false);
        const auto & sorting_key = storage_metadata->getSortingKey();
        const auto & sorting_key_columns = sorting_key.column_names;

        if (sorting_key_columns.empty())
            return {};

        std::optional<ActionsDAG> combined_dag;
        FixedColumns combined_fixed_columns;
        size_t unused_limit = 0;
        QueryPlan * child_plan = (table_idx < child_plans.size()) ? child_plans[table_idx] : nullptr;
        buildCombinedDAGForMergeChildPlan(
            child_plan, outer_dag, outer_fixed_columns, combined_dag, combined_fixed_columns, unused_limit);

        auto table_order_info = buildInputOrderFromUnorderedKeys(
            combined_fixed_columns,
            combined_dag, unordered_keys,
            sorting_key.expression->getActionsDAG(), sorting_key_columns, sorting_key.reverse_flags);

        if (!table_order_info.input_order)
            return {};

        if (!order_info.input_order)
            order_info = table_order_info;
        else if (*order_info.input_order != *table_order_info.input_order)
            return {};
        else if (order_info.sort_description != table_order_info.sort_description)
            order_info.children_directions_agree = false;

        ++table_idx;
    }

    return order_info;
}

/// With `only_whole_description`, an order that leaves a part of the sort description to the sorting is declined,
/// and the read is not asked for it.
InputOrderInfoPtr buildInputOrderInfo(
    SortingStep & sorting,
    bool & apply_virtual_row,
    ReadFromMergeTree *& virtual_row_reader,
    QueryPlan::Node & node,
    const QueryPlanOptimizationSettings & optimization_settings,
    bool only_whole_description = false)
{
    FindReadingStepContext find_reading_ctx{
        .allow_existing_order = false,
        .read_in_order_through_join = optimization_settings.read_in_order_through_join != 0,
        .distributed_plan_read_in_order = optimization_settings.distributed_plan_read_in_order,
    };
    QueryPlan::Node * reading_node = findReadingStep(node, find_reading_ctx);
    if (!reading_node)
        return nullptr;

    const auto is_declined = [&](const InputOrderInfoPtr & input_order)
    {
        return only_whole_description
            && (!input_order || input_order->sort_description_for_merging.size() < sorting.getSortDescription().size());
    };

    SortDescription description = sorting.getSortDescription();
    size_t limit = sorting.getLimit();
    const size_t query_limit = limit;

    std::optional<ActionsDAG> dag;
    FixedColumns fixed_columns;
    bool has_filter_step = false;
    bool has_row_reducing_step = false;
    buildSortingDAG(node, dag, fixed_columns, limit, has_filter_step, has_row_reducing_step);

    /// A function of the query is matched with a function of the sorting key by its name, arguments and type, which
    /// does not compare the settings captured by the function: `formatDateTime(dt, '%M')` is a month name or minutes
    /// depending on `formatdatetime_parsedatetime_m_is_month_name`, so the stored key could be another calculation.
    /// A window sorting matches only the columns of the table: the description stops at the first column computed by the
    /// query, and only columns of the table fixed by the filter are taken into account.
    if ((sorting.isWindowSorting() || sorting.hasPartitions()) && dag)
    {
        auto is_table_column = [](const ActionsDAG::Node * column_node)
        {
            while (column_node && column_node->type == ActionsDAG::ActionType::ALIAS)
                column_node = column_node->children.front();
            return column_node && column_node->type == ActionsDAG::ActionType::INPUT;
        };

        size_t table_columns_prefix = 0;
        while (table_columns_prefix < description.size()
               && is_table_column(dag->tryFindInOutputs(description[table_columns_prefix].column_name)))
            ++table_columns_prefix;
        description.resize(table_columns_prefix);
        if (description.empty())
            return nullptr;

        std::erase_if(fixed_columns, [](const ActionsDAG::Node * fixed_node) { return fixed_node->type != ActionsDAG::ActionType::INPUT; });
    }

    if (dag && !fixed_columns.empty())
        enrichFixedColumns(*dag, fixed_columns);

    if (auto * reading = typeid_cast<ReadFromMergeTree *>(reading_node->step.get()))
    {
        /// With parallel replicas, the read-in-order-through-join optimization can produce
        /// different results on the initiator and remote replicas (due to differences in plan
        /// construction such as AST optimizations), leading to coordination mode mismatch
        /// ("Replica decided to read in Default mode, not in WithOrder").
        /// Skip this optimization for parallel replicas when it goes through a JOIN,
        /// similar to the existing check for parallel replicas in the Union case.
        if (reading->isParallelReadingFromReplicas() && !find_reading_ctx.traversed_joins.empty())
            return nullptr;

        /// With classic parallel replicas each replica plans the joins itself, so a merge join input that one replica sorts
        /// may be a hash join input on another one: the coordinated read must be read the same way by all of them.
        if (reading->isParallelReadingFromReplicas() && sorting.isSortingForMergeJoin()
            && !reading->getContext()->getSettingsRef()[Setting::parallel_replicas_plan_based])
            return nullptr;

        auto order_info = buildInputOrderFromSortDescription(
            reading,
            fixed_columns,
            dag, description,
            limit);

        if (is_declined(order_info.input_order))
            return nullptr;

        if (order_info.input_order)
        {
            apply_virtual_row = apply_virtual_row && order_info.virtual_row_conversion != std::nullopt;

            bool uses_virtual_row = false;
            if (order_info.virtual_row_conversion)
            {
                uses_virtual_row = reading->setVirtualRowConversions(std::move(*order_info.virtual_row_conversion));
                virtual_row_reader = reading;
            }

            /// Joins that can discard left rows (`INNER`, including a `FilledJoinStep` over `StorageJoin` / Dictionary)
            /// need virtual rows from every selected part to avoid excessive reading by the merge after the join.
            /// `LEFT ALL` and `LEFT ANY` preserve left rows.
            /// `query_plan_read_in_order_through_join = 'force'` accepts the over-read.
            /// This holds for filled joins (`FilledJoinStep`) just the same - an INNER Join-engine
            /// table filters the ordered streams exactly like a plain INNER join - so the check
            /// runs over every traversed join, not only the ones that need the in-order pin.
            const bool join_requires_virtual_rows = std::ranges::any_of(
                find_reading_ctx.traversed_joins,
                [](const IJoin * join)
                {
                    const auto & join_spec = join->getJoinSpec();
                    const auto strictness = join_spec.strictness;
                    return join_spec.kind != JoinKind::Left
                        || (strictness != JoinStrictness::All && strictness != JoinStrictness::Any);
                });
            if (join_requires_virtual_rows && optimization_settings.read_in_order_through_join != 2
                && (!uses_virtual_row || !reading->everyPartHasVirtualRowBound(order_info.input_order->direction < 0)))
            {
                LOG_DEBUG(getLogger("optimizeReadInOrder"), "Skip using read in order for inner join without virtual row optimization");
                reading->resetVirtualRowConversions();
                return nullptr;
            }

            bool can_read = reading->requestReadingInOrder(
                order_info.input_order->used_prefix_of_sorting_key_size,
                order_info.input_order->direction,
                order_info.input_order->limit,
                order_info.input_order->num_leading_fixed_sort_key_columns,
                query_limit);

            if (!can_read)
            {
                /// E.g. a reverse `FINAL` read the engine does not support: the read stays as it was.
                reading->resetVirtualRowConversions();
                return nullptr;
            }

            /// For FINAL queries, set the limit for merge algorithms separately.
            /// buildSortingDAG clears input_order_info->limit when there are
            /// filters/prewhere (to prevent storage-level TopN from reading too
            /// few rows), but the FINAL merge can still use the limit safely
            /// when filtering is done only via PREWHERE (which runs within each
            /// part before the merge). When a FilterStep exists in the plan,
            /// the filter runs AFTER the merge, so limit pushdown is not safe.
            ///
            /// Likewise, `deferFiltersAfterFinalIfNeeded` may move a row-level
            /// policy or PREWHERE to run AFTER the merge (when
            /// `apply_row_policy_after_final` or `apply_prewhere_after_final`
            /// is enabled). In that case the merge sees unfiltered rows, so
            /// stopping after LIMIT would truncate candidates that would
            /// otherwise survive deferred filtering. The check on the deferred
            /// filter pointers is reliable here because
            /// `optimizePrimaryKeyConditionAndLimit` (which calls
            /// `applyFilters` -> `deferFiltersAfterFinalIfNeeded`) runs before
            /// `optimizeReadInOrder` in the optimization pipeline.
            ///
            /// Additionally, the limit may only be pushed down when the sorting
            /// key fully covers the ORDER BY columns. If the ORDER BY extends
            /// beyond or diverges from the sorting key (e.g. ORDER BY a, c with
            /// key (a, b)), the SortingStep above will re-sort by the extra
            /// columns. Pushing limit into the merge would discard rows that
            /// might appear in the correct top-N after the full re-sort.
            ///
            /// sort_description_for_merging is a subsequence of description
            /// (ORDER BY) built by the matching loop, so equality of sizes
            /// means every ORDER BY column was successfully matched.
            ///
            /// Likewise, the limit must not be pushed below a join: `buildSortingDAG`
            /// already clears the local `limit` when it encounters a `JoinStep`/`FilledJoinStep`
            /// for exactly this reason, but here we use `sorting.getLimit` (to bypass the
            /// filter-related clearing). When read-in-order traverses a join, the context
            /// list `traversed_joins` records both `JoinStep` and `FilledJoinStep`; use
            /// that as the authoritative signal — `joins_to_keep_in_order` alone is not
            /// enough because it intentionally records only `JoinStep` for downstream
            /// `keepLeftPipelineInOrder` calls.
            ///
            /// Similarly, a row-reducing step that runs *after* the FINAL merge (preliminary
            /// `DISTINCT` or non-left `ARRAY JOIN`) makes pushdown unsafe: stopping the merge
            /// after `N` rows can drop keys that would have survived into the top-`N` once the
            /// step is applied. `buildSortingDAG` clears the local `limit` for these too, but
            /// since we bypass that cleared `limit`, we gate on the dedicated
            /// `has_row_reducing_step` flag instead.
            ///
            /// `SAMPLE` is also a row-reducing predicate invisible to `buildSortingDAG`: the
            /// sampling `FilterTransform` is appended to the pipe after the `FINAL` merge
            /// (see `ReadFromMergeTree::initializePipeline`), so stopping the merge after `N`
            /// pre-sample groups can drop later sampled keys that should fill the top-`N`.
            bool sorting_key_covers_order_by = order_info.input_order->sort_description_for_merging.size() == description.size();
            bool has_deferred_filters = reading->getDeferredRowLevelFilter() || reading->getDeferredPrewhereInfo();
            if (reading->isQueryWithFinal() && sorting.getLimit() > 0 && !has_filter_step && !has_row_reducing_step
                && !has_deferred_filters && find_reading_ctx.traversed_joins.empty() && sorting_key_covers_order_by
                && !reading->isQueryWithSampling())
                reading->setFinalLimit(sorting.getLimit());

            for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
                join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        }

        return order_info.input_order;
    }
    if (auto * merge = typeid_cast<ReadFromMerge *>(reading_node->step.get()))
    {
        /// Note: `optimize_final_limit_pushdown` is deliberately NOT propagated through
        /// `ReadFromMerge` (a `Merge` table or the `merge` table function over
        /// `AggregatingMergeTree` / `SummingMergeTree` / `CoalescingMergeTree` children).
        /// The child reading steps are built inside `StorageMerge` per child table, and
        /// forwarding `final_limit` there safely would require re-checking the whole gate
        /// (filters, joins, row-reducing steps, `SAMPLE`, deferred filters) against each
        /// child plan. Such queries stay correct but perform full FINAL merges in the
        /// children without early termination. This is a documented limitation of the
        /// setting, see its description in `Settings.cpp`.
        auto order_info = buildInputOrderFromSortDescription(
            merge,
            fixed_columns,
            dag, description,
            limit);

        if (is_declined(order_info.input_order))
            return nullptr;

        if (order_info.input_order)
        {
            bool can_read = merge->requestReadingInOrder(order_info.input_order, query_limit);
            if (!can_read)
                return nullptr;

            for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
                join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        }

        return order_info.input_order;
    }
    if (auto * object_storage_step = typeid_cast<ReadFromObjectStorageStep *>(reading_node->step.get()))
    {
        auto order_info = buildInputOrderFromSortDescription(
            object_storage_step,
            fixed_columns,
            dag, description,
            limit);

        if (is_declined(order_info.input_order))
            return nullptr;

        if (order_info.input_order)
        {
            bool can_read = object_storage_step->requestReadingInOrder(
                order_info.input_order->direction, optimization_settings);
            if (!can_read)
                return nullptr;

            for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
                join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        }

        return order_info.input_order;
    }

    return nullptr;
}

/// With `request_reading = false`, only matches the order of a `ReadFromMergeTree` without asking it to read in that order.
InputOrder buildInputOrderInfo(
    AggregatingStep & aggregating,
    const Names & keys,
    QueryPlan::Node & node,
    const QueryPlanOptimizationSettings & optimization_settings,
    bool request_reading = true)
{
    FindReadingStepContext find_reading_ctx {
        .allow_existing_order = false,
        .read_in_order_through_join = optimization_settings.read_in_order_through_join != 0,
        .distributed_plan_read_in_order = optimization_settings.distributed_plan_read_in_order,
    };
    QueryPlan::Node * reading_node = findReadingStep(node, find_reading_ctx);
    if (!reading_node)
        return {};

    if (!request_reading && !typeid_cast<ReadFromMergeTree *>(reading_node->step.get()))
        return {};

    size_t limit = 0;

    std::optional<ActionsDAG> dag;
    FixedColumns fixed_columns;
    bool has_filter_step_unused = false;
    bool has_row_reducing_step_unused = false;
    buildSortingDAG(node, dag, fixed_columns, limit, has_filter_step_unused, has_row_reducing_step_unused);

    if (dag && !fixed_columns.empty())
        enrichFixedColumns(*dag, fixed_columns);

    if (auto * reading = typeid_cast<ReadFromMergeTree *>(reading_node->step.get()))
    {
        /// Same as above: skip aggregation-in-order through JOIN for parallel replicas
        /// to avoid coordination mode mismatch.
        if (reading->isParallelReadingFromReplicas() && !find_reading_ctx.traversed_joins.empty())
            return {};

        /// A follower forced to aggregate in order cannot use an aggregate projection and would read the base table.
        if (reading->isParallelReadingFromReplicas() && aggregating.getDescription().only_merge)
            return {};

        auto order_info = buildInputOrderFromUnorderedKeys(
            reading,
            fixed_columns,
            dag, keys);

        if (order_info.input_order && request_reading)
        {
            bool can_read = reading->requestReadingInOrder(
                order_info.input_order->used_prefix_of_sorting_key_size,
                order_info.input_order->direction,
                order_info.input_order->limit,
                order_info.input_order->num_leading_fixed_sort_key_columns);
            if (!can_read)
                return {};

            for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
                join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        }

        return order_info;
    }
    if (auto * merge = typeid_cast<ReadFromMerge *>(reading_node->step.get()))
    {
        auto order_info = buildInputOrderFromUnorderedKeys(
            merge,
            fixed_columns,
            dag, keys);

        /// Aggregation in order merges the children's streams with a single direction-aware
        /// comparator, which cannot serve children sorted in opposite physical directions.
        if (!order_info.children_directions_agree)
            return {};

        if (order_info.input_order)
        {
            bool can_read = merge->requestReadingInOrder(order_info.input_order);
            if (!can_read)
                return {};
        }

        for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
            join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        return order_info;
    }

    if (auto * object_storage_step = typeid_cast<ReadFromObjectStorageStep *>(reading_node->step.get()))
    {
        auto order_info = buildInputOrderFromUnorderedKeys(
            object_storage_step,
            fixed_columns,
            dag, keys);

        if (order_info.input_order)
        {
            bool can_read = object_storage_step->requestReadingInOrder(
                order_info.input_order->direction, optimization_settings);
            if (!can_read)
                return {};
        }

        for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
            join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        return order_info;
    }

    return {};
}

bool canImproveOrderForDistinct(InputOrder & required_order, const InputOrderInfoPtr & existing_order)
{
    if (!required_order.input_order)
        return false;

    if (!existing_order)
        return true;

    /// We only allow improving existing order.
    /// In order to reuse previous order, applySorting.cpp is used.
    if (required_order.input_order->used_prefix_of_sorting_key_size <= existing_order->used_prefix_of_sorting_key_size)
        return false;

    if (existing_order && required_order.input_order->direction != existing_order->direction)
    {
        /// Take read direction from existing order.
        for (auto & column : required_order.sort_description)
            column.direction *= -1;

        required_order.input_order = std::make_shared<InputOrderInfo>(
            required_order.input_order->sort_description_for_merging,
            required_order.input_order->used_prefix_of_sorting_key_size,
            existing_order->direction,
            existing_order->limit);
    }

    return true;
}

/// The groups of the in-order `DISTINCT` come from comparison - a group is a range of rows that
/// compare equal - while the hash variant, the one that agrees with `GROUP BY`, groups by value.
/// For a float-like key the two disagree (`-0.0` against `0.0`, the `NaN` payloads), so a key that
/// comparison cannot tell apart must not enter the sort prefix, otherwise the answer would depend on
/// which variant the plan happens to pick. `getCollationAwareSortPrefixInColumns` drops such a key,
/// and the whole description has to survive, because a key left out of the prefix would be grouped by
/// comparison all the same by the sorted-stream transform.
bool sortPrefixCanGroupDistinctKeys(const InputOrder & order_info, const Names & keys, const Block & header)
{
    return getCollationAwareSortPrefixInColumns(order_info.sort_description, keys, header).size() == order_info.sort_description.size();
}

/// Whether a `LIMIT` above the step at the top of `stack` can stop reading early, i.e. no step in between reads its input till the end.
bool canStopReadingEarly(const Stack & stack)
{
    for (size_t i = stack.size(); i > 0;)
    {
        --i;
        const QueryPlan::Node & node = *stack[i].node;
        const IQueryPlanStep * step = node.step.get();
        if (const auto * limit = typeid_cast<const LimitStep *>(step))
            return !limit->alwaysReadTillEnd();
        if (const auto * limit_range = typeid_cast<const LimitRangeStep *>(step); limit_range && limit_range->canStopReadingEarly())
            return true;
        if (const auto * distinct = typeid_cast<const DistinctStep *>(step); distinct && distinct->getLimitHint())
            return true;
        if (typeid_cast<const SortingStep *>(step) || typeid_cast<const AggregatingStep *>(step)
            || typeid_cast<const CreatingSetStep *>(step))
            return false;
        /// A join reads the input it builds its table from till the end, and which input that is is known only for a `JoinStep`.
        if (typeid_cast<const JoinStepLogical *>(step))
            return false;
        const auto * join = typeid_cast<const JoinStep *>(step);
        if (join && join->getJoin()->pipelineType() == JoinPipelineType::FillRightFirst
            && stack[i + 1].node != node.children[0])
            return false;
    }
    return false;
}

InputOrder buildInputOrderInfo(
    DistinctStep & distinct, QueryPlan::Node & node, const QueryPlanOptimizationSettings & optimization_settings, bool can_stop_early)
{
    /// Here we allow improving existing in-order optimization.
    /// Example: SELECT DISTINCT a, b FROM t ORDER BY a; -- sorting key: a, b
    /// If read in order for ORDER BY is already applied, then output sort description will contain only column `a`,
    /// but we need columns `a, b`, applying read in order for distinct will still benefit `order by`

    FindReadingStepContext find_reading_ctx {
        .allow_existing_order = true,
        .read_in_order_through_join = optimization_settings.read_in_order_through_join != 0,
        .distributed_plan_read_in_order = optimization_settings.distributed_plan_read_in_order,
    };
    QueryPlan::Node * reading_node = findReadingStep(node, find_reading_ctx);
    if (!reading_node)
        return {};

    const auto keys = distinct.getColumnNames();
    const auto & header = *distinct.getInputHeaders().front();
    size_t limit = 0;

    std::optional<ActionsDAG> dag;
    FixedColumns fixed_columns;
    bool has_filter_step_unused = false;
    bool has_row_reducing_step_unused = false;
    buildSortingDAG(node, dag, fixed_columns, limit, has_filter_step_unused, has_row_reducing_step_unused);

    if (dag && !fixed_columns.empty())
        enrichFixedColumns(*dag, fixed_columns);

    if (auto * reading = typeid_cast<ReadFromMergeTree *>(reading_node->step.get()))
    {
        /// Same as above: skip distinct-in-order through JOIN for parallel replicas
        /// to avoid coordination mode mismatch.
        if (reading->isParallelReadingFromReplicas() && !find_reading_ctx.traversed_joins.empty())
            return {};

        /// Reading in order turns vertical `FINAL` off, which pays off only when the `DISTINCT` can stop reading early.
        if (reading->getEnableVerticalFinal() && !can_stop_early)
            return {};

        auto order_info = buildInputOrderFromUnorderedKeys(
            reading,
            fixed_columns,
            dag, keys);

        /// Decline before the in-order read is requested, so that no needless in-order read is left behind.
        if (!sortPrefixCanGroupDistinctKeys(order_info, keys, header))
            return {};

        if (!canImproveOrderForDistinct(order_info, reading->getInputOrder()))
            return {};

        if (!reading->requestReadingInOrder(
            order_info.input_order->used_prefix_of_sorting_key_size,
            order_info.input_order->direction,
            order_info.input_order->limit,
            order_info.input_order->num_leading_fixed_sort_key_columns))
            return {};

        for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
            join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        return order_info;
    }
    if (auto * merge = typeid_cast<ReadFromMerge *>(reading_node->step.get()))
    {
        auto order_info = buildInputOrderFromUnorderedKeys(
            merge,
            fixed_columns,
            dag, keys);

        /// Decline before the in-order read is requested, so that no needless in-order read is left behind.
        if (!sortPrefixCanGroupDistinctKeys(order_info, keys, header))
            return {};

        if (!canImproveOrderForDistinct(order_info, merge->getInputOrder()))
            return {};

        if (!merge->requestReadingInOrder(order_info.input_order))
            return {};

        for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
            join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        return order_info;
    }

    if (auto * object_storage_step = typeid_cast<ReadFromObjectStorageStep *>(reading_node->step.get()))
    {
        auto order_info = buildInputOrderFromUnorderedKeys(
            object_storage_step,
            fixed_columns,
            dag, keys);

        /// Decline before the in-order read is requested, so that no needless in-order read is left behind.
        if (!sortPrefixCanGroupDistinctKeys(order_info, keys, header))
            return {};

        if (!canImproveOrderForDistinct(order_info, object_storage_step->getDataOrder()))
            return {};

        if (!object_storage_step->requestReadingInOrder(
                order_info.input_order->direction, optimization_settings))
            return {};

        for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
            join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        return order_info;
    }

    return {};
}

InputOrder buildInputOrderInfo(LimitByStep & limit_by, QueryPlan::Node & node, const QueryPlanOptimizationSettings & optimization_settings)
{
    /// Here we allow LimitByStep to drive read-in-order.
    /// Example: SELECT * FROM t LIMIT 1 BY a; -- sorting key: a, b
    /// Without an ORDER BY there is no SortingStep, so the LimitByStep::applyOrder propagation
    /// in applyOrder.cpp does not fire; this pass installs the order request itself so
    /// that LimitByTransform runs in streaming (InOrder) mode which is much more efficient in both
    /// time and memory.

    FindReadingStepContext find_reading_ctx{
        .allow_existing_order = true,
        .read_in_order_through_join = optimization_settings.read_in_order_through_join != 0,
        .distributed_plan_read_in_order = optimization_settings.distributed_plan_read_in_order,
    };
    QueryPlan::Node * reading_node = findReadingStep(node, find_reading_ctx);
    if (!reading_node)
        return {};

    const auto keys = limit_by.getColumns();
    size_t limit = 0;

    std::optional<ActionsDAG> dag;
    FixedColumns fixed_columns;
    bool has_filter_step_unused = false;
    bool has_row_reducing_step_unused = false;
    buildSortingDAG(node, dag, fixed_columns, limit, has_filter_step_unused, has_row_reducing_step_unused);

    if (dag && !fixed_columns.empty())
        enrichFixedColumns(*dag, fixed_columns);

    if (auto * reading = typeid_cast<ReadFromMergeTree *>(reading_node->step.get()))
    {
        /// TODO: Skip for parallel replicas for now to avoid coordination mode mismatch.
        if (reading->isParallelReadingFromReplicas())
            return {};

        auto order_info = buildInputOrderFromUnorderedKeys(reading, fixed_columns, dag, keys);

        /// The order of BY columns does not matter for LIMIT BY
        if (getCollationAwareSortPrefixInColumns(order_info.sort_description, keys, *limit_by.getInputHeaders().front()).size()
            != keys.size())
            return {};

        if (!canImproveOrderForDistinct(order_info, reading->getInputOrder()))
            return {};

        if (!reading->requestReadingInOrder(
                order_info.input_order->used_prefix_of_sorting_key_size, order_info.input_order->direction, order_info.input_order->limit))
            return {};

        for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
            join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        return order_info;
    }

    if (auto * merge = typeid_cast<ReadFromMerge *>(reading_node->step.get()))
    {
        auto order_info = buildInputOrderFromUnorderedKeys(merge, fixed_columns, dag, keys);

        /// The order of BY columns does not matter for LIMIT BY
        if (getCollationAwareSortPrefixInColumns(order_info.sort_description, keys, *limit_by.getInputHeaders().front()).size()
            != keys.size())
            return {};

        if (!canImproveOrderForDistinct(order_info, merge->getInputOrder()))
            return {};

        if (!merge->requestReadingInOrder(order_info.input_order))
            return {};

        for (auto * join_step : find_reading_ctx.joins_to_keep_in_order)
            join_step->keepLeftPipelineInOrder(/* disable_squashing */ true);
        return order_info;
    }

    /// TODO: Consider adding optimization for ReadFromObjectStorageStep after proper testing.
    return {};
}

bool readingFromParallelReplicas(const QueryPlan::Node * node)
{
    IQueryPlanStep * step = node->step.get();
    while (!node->children.empty())
    {
        step = node->children.front()->step.get();
        node = node->children.front();
    }

    return typeid_cast<const ReadFromParallelRemoteReplicasStep *>(step);
}

}

QueryPlan::Node * findReadingStepForReadInOrder(QueryPlan::Node & node, bool read_in_order_through_join)
{
    FindReadingStepContext find_reading_ctx{
        .allow_existing_order = false,
        .read_in_order_through_join = read_in_order_through_join,
    };
    return findReadingStep(node, find_reading_ctx);
}

InputOrderInfoPtr getInputOrderIfReadInOrderIsUseful(
    const SortingStep & sorting,
    const KeyDescription & sorting_key,
    const QueryPlan::Node & subtree_above_reading)
{
    if (sorting.getType() != SortingStep::Type::Full)
        return nullptr;
    if (sorting_key.column_names.empty())
        return nullptr;

    std::optional<ActionsDAG> dag;
    FixedColumns fixed_columns;
    size_t limit = sorting.getLimit();
    bool has_filter_step_unused = false;
    bool has_row_reducing_step_unused = false;
    buildSortingDAG(subtree_above_reading, dag, fixed_columns, limit, has_filter_step_unused, has_row_reducing_step_unused);

    if (dag && !fixed_columns.empty())
        enrichFixedColumns(*dag, fixed_columns);

    auto order_info = buildInputOrderFromSortDescription(
        fixed_columns,
        dag,
        sorting.getSortDescription(),
        sorting_key,
        sorting_key.column_names,
        limit);

    return order_info.input_order;
}

InputOrderInfoPtr getInputOrderIfReadInOrderIsUseful(
    const SortingStep & sorting,
    ReadFromMerge & merge,
    const QueryPlan::Node & subtree_above_reading)
{
    if (sorting.getType() != SortingStep::Type::Full)
        return nullptr;

    std::optional<ActionsDAG> dag;
    FixedColumns fixed_columns;
    size_t limit = sorting.getLimit();
    bool has_filter_step_unused = false;
    bool has_row_reducing_step_unused = false;
    buildSortingDAG(subtree_above_reading, dag, fixed_columns, limit, has_filter_step_unused, has_row_reducing_step_unused);

    if (dag && !fixed_columns.empty())
        enrichFixedColumns(*dag, fixed_columns);

    /// The same matching as in `optimizeReadInOrder` itself: every child's sorting key against the sort
    /// description, through the renaming that the child plan performs on top of the child table.
    auto order_info = buildInputOrderFromSortDescription(
        &merge,
        fixed_columns,
        dag,
        sorting.getSortDescription(),
        limit);

    return order_info.input_order;
}

void optimizeReadInOrder(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings)
{
    if (node.children.size() != 1)
        return;

    auto * sorting = typeid_cast<SortingStep *>(node.step.get());
    if (!sorting)
        return;

    //std::cerr << "---- optimizeReadInOrder found sorting" << std::endl;

    if (sorting->getType() != SortingStep::Type::Full)
        return;

    if (sorting->hasPartitions() && !optimization_settings.reuse_storage_ordering_for_window_functions)
        return;

    /// Processing every table partition by its own window needs neither a scatter nor a merge, which is
    /// cheaper than merging the streams read in order and scattering them again.
    if (sorting->hasPartitions() && optimization_settings.window_partitions_independently && canOptimizeWindowPerPartition(node))
        return;

    bool apply_virtual_row = true;
    ReadFromMergeTree * virtual_row_reader = nullptr;

    if (auto * union_step = typeid_cast<UnionStep *>(node.children.front()->step.get()))
    {
        auto & union_node = node.children.front();

        bool use_buffering = false;
        const SortDescription * max_sort_descr = nullptr;

        VectorWithMemoryTracking<InputOrderInfoPtr> infos;
        infos.reserve(node.children.size());

        for (const auto * child : union_node->children)
        {
            /// in case of parallel replicas
            /// avoid applying read-in-order optimization for local replica
            /// since it will lead to different parallel replicas modes
            /// between local and remote nodes
            if (readingFromParallelReplicas(child))
                return;
        }

        VectorWithMemoryTracking<ReadFromMergeTree *> virtual_row_readers;
        for (auto * child : union_node->children)
        {
            ReadFromMergeTree * child_virtual_row_reader = nullptr;
            infos.push_back(buildInputOrderInfo(*sorting, apply_virtual_row, child_virtual_row_reader, *child, optimization_settings));
            if (child_virtual_row_reader)
                virtual_row_readers.push_back(child_virtual_row_reader);

            if (infos.back())
            {
                if (!max_sort_descr || max_sort_descr->size() < infos.back()->sort_description_for_merging.size())
                    max_sort_descr = &infos.back()->sort_description_for_merging;

                use_buffering |= infos.back()->limit == 0;
            }
        }

        if (!max_sort_descr || max_sort_descr->empty())
            return;

        for (size_t i = 0; i < infos.size(); ++i)
        {
            const auto & info = infos[i];
            auto & child = union_node->children[i];

            QueryPlanStepPtr additional_sorting;

            if (!info)
            {
                auto limit = sorting->getLimit();
                /// If we have limit, it's better to sort up to full description and apply limit.
                /// We cannot sort up to partial read-in-order description with limit cause result set can be wrong.
                const auto & descr = limit ? sorting->getSortDescription() : *max_sort_descr;
                additional_sorting = std::make_unique<SortingStep>(
                    child->step->getOutputHeader(),
                    descr,
                    limit, /// TODO: support limit with ties
                    sorting->getSettings());
            }
            else if (info->sort_description_for_merging.size() < max_sort_descr->size())
            {
                additional_sorting = std::make_unique<SortingStep>(
                    child->step->getOutputHeader(),
                    info->sort_description_for_merging,
                    *max_sort_descr,
                    sorting->getSettings(),
                    0); /// TODO: support limit with ties
            }

            if (additional_sorting)
            {
                /// The helper sorting feeds the window sorting, so it is read in order with the same restrictions.
                if (sorting->isWindowSorting() || sorting->hasPartitions())
                    typeid_cast<SortingStep &>(*additional_sorting).setWindowSorting();

                auto & sort_node = nodes.emplace_back();
                sort_node.step = std::move(additional_sorting);
                sort_node.children.push_back(child);
                child = &sort_node;
                apply_virtual_row = false;
            }
        }

        /// Virtual rows were enabled per child before the union-wide decision, undo them if the merge cannot use them.
        if (!apply_virtual_row)
        {
            for (auto * reader : virtual_row_readers)
                reader->resetVirtualRowConversions();
        }

        /// FinishSorting's `MergingSortedTransform` requires every input stream of the union
        /// to be sorted by `max_sort_descr`; the union must not concatenate (narrow) them.
        union_step->disableNarrowing();
        sorting->convertToFinishSorting(*max_sort_descr, use_buffering, apply_virtual_row);
    }
    else if (auto order_info = buildInputOrderInfo(*sorting, apply_virtual_row, virtual_row_reader, *node.children.front(), optimization_settings))
    {
        /// Use buffering only if have filter or don't have limit.
        bool use_buffering = order_info->limit == 0;
        sorting->convertToFinishSorting(order_info->sort_description_for_merging, use_buffering, apply_virtual_row);
    }
}

bool tryReadInOrderOfSortDescription(
    QueryPlan & query_plan,
    std::optional<ActionsDAG> sorting_expression,
    const SortDescription & description,
    const Settings & settings,
    const QueryPlanOptimizationSettings & optimization_settings)
{
    /// The steps of a distributed plan are sent to the workers, which decide on reading in order by themselves.
    if (!optimization_settings.read_in_order || optimization_settings.make_distributed_plan || description.empty())
        return false;

    const SharedHeader header = query_plan.getCurrentHeader();

    FindReadingStepContext find_reading_ctx{
        .allow_existing_order = false,
        .read_in_order_through_join = optimization_settings.read_in_order_through_join != 0,
    };
    const QueryPlan::Node * reading_node = findReadingStep(*query_plan.getRootNode(), find_reading_ctx);
    if (!reading_node)
        return false;

    /// The merge of the streams that are read in order often takes the rows of one stream at a time (the streams of one part
    /// do not overlap, and neither do parts that were written one after another), while the other streams wait with a few
    /// blocks read ahead. Reading itself is cheap enough for that, but the work of the steps above it (a filter, functions,
    /// a join) would be done by one thread instead of all of them.
    if (find_reading_ctx.passed_residual_cpu_step || !find_reading_ctx.traversed_joins.empty())
        return false;

    /// Replicas that read one table together have to agree on the order, and this request is not known to the other ones.
    if (const auto * reading = typeid_cast<const ReadFromMergeTree *>(reading_node->step.get());
        reading && reading->isParallelReadingFromReplicas())
        return false;

    /// The steps go to the plan only if it can return the rows in this order, so the expression stays outside of it for now.
    QueryPlan::Node expression_node;
    QueryPlan::Node * input_node = query_plan.getRootNode();
    if (sorting_expression)
    {
        expression_node.step = std::make_unique<ExpressionStep>(header, std::move(*sorting_expression));
        expression_node.children.push_back(input_node);
        input_node = &expression_node;
    }

    auto sorting = std::make_unique<SortingStep>(
        input_node->step->getOutputHeader(), description, /*limit_=*/ 0, SortingStep::Settings(settings));

    bool apply_virtual_row = true;
    ReadFromMergeTree * virtual_row_reader = nullptr;
    const auto order_info = buildInputOrderInfo(
        *sorting, apply_virtual_row, virtual_row_reader, *input_node, optimization_settings, /*only_whole_description=*/ true);
    if (!order_info)
        return false;

    /// The whole description is read in order, so this sorting only merges the streams.
    sorting->convertToFinishSorting(order_info->sort_description_for_merging, /*use_buffering_=*/ true, apply_virtual_row);

    if (!expression_node.step)
    {
        query_plan.addStep(std::move(sorting));
        return true;
    }

    query_plan.addStep(std::move(expression_node.step));
    query_plan.addStep(std::move(sorting));

    /// The expression has appended the columns of the description to the header; they are not a part of the result.
    ActionsDAG remove_sorting_columns(query_plan.getCurrentHeader()->getColumnsWithTypeAndName());
    remove_sorting_columns.getOutputs().resize(header->columns());
    query_plan.addStep(std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(remove_sorting_columns)));
    return true;
}

void disableSpreadingSmallReadUnderFullSorting(QueryPlan::Node & node)
{
    const auto * sorting = typeid_cast<const SortingStep *>(node.step.get());
    if (!sorting || sorting->getType() != SortingStep::Type::Full || sorting->getLimit() != 0 || sorting->hasPartitions()
        || node.children.size() != 1)
        return;

    /// Nodes all of whose output streams reach the sorting.
    VectorWithMemoryTracking<QueryPlan::Node *> stack{node.children.front()};
    while (!stack.empty())
    {
        QueryPlan::Node * child = stack.back();
        stack.pop_back();
        IQueryPlanStep * step = child->step.get();

        if (auto * reading = typeid_cast<ReadFromMergeTree *>(step))
        {
            reading->disableSpreadingSmallRead();
        }
        else if (typeid_cast<UnionStep *>(step))
        {
            stack.insert(stack.end(), child->children.begin(), child->children.end());
        }
        else if (const auto * join_step = typeid_cast<const JoinStep *>(step))
        {
            /// A parallel join resizes its probe side to `max_streams`.
            const auto & join = join_step->getJoin();
            if (child->children.size() == 2 && join->pipelineType() == JoinPipelineType::FillRightFirst && !join->supportParallelJoin())
                stack.push_back(child->children[0]);
        }
        else if (!child->children.empty()
                 && (typeid_cast<ExpressionStep *>(step) || typeid_cast<FilterStep *>(step) || typeid_cast<ArrayJoinStep *>(step)
                     || typeid_cast<FilledJoinStep *>(step) || typeid_cast<DelayedCreatingSetsStep *>(step)
                     || typeid_cast<CreatingSetsStep *>(step)))
        {
            stack.push_back(child->children.front());
        }
    }
}

/// Whether the statistics of the first `prefix` key columns show more than `min_rows_per_group` rows per group on average.
static bool hasManyRowsPerGroup(const ReadFromMergeTree & reading, size_t prefix, const RangesInDataParts & parts)
{
    static constexpr UInt64 min_rows_per_group = 1000;

    const auto & key_columns = reading.getStorageMetadata()->getPrimaryKey().column_names;
    const Names columns(key_columns.begin(), key_columns.begin() + prefix);
    auto estimator = reading.getConditionSelectivityEstimator(columns, parts);
    if (!estimator)
        return false;

    const auto profile = estimator->estimateRelationProfile(reading.getStorageMetadata());
    UInt64 max_groups = 1;
    for (const auto & name : columns)
    {
        const auto it = profile.column_stats.find(name);
        const auto distinct = it == profile.column_stats.end() ? std::nullopt : it->second.distinctCount(DistinctCountGuarantee::Exact);
        if (!distinct || *distinct == 0)
            return false;
        max_groups = max_groups > profile.rows / *distinct ? profile.rows : max_groups * *distinct;
    }
    return max_groups < profile.rows / min_rows_per_group;
}

/// Whether the layers read the parts like the streams of a plain read in order: one per stream, balanced, parts not overlapping.
static bool layersReadLikeStreams(const SplitPartsByRanges & split, const RangesInDataParts & parts_with_ranges, size_t num_streams)
{
    if (split.layers.size() < num_streams)
        return false;

    const size_t max_rows_in_layer = 2 * parts_with_ranges.getRowsCountAllParts() / split.layers.size();
    size_t ranges_of_parts = 0;
    for (const auto & layer : split.layers)
    {
        if (layer.getRowsCountAllParts() > max_rows_in_layer)
            return false;
        ranges_of_parts += layer.size();
    }
    return ranges_of_parts <= split.layers.size() + parts_with_ranges.size();
}

/// Splits the read into layers by the first `prefix` sorting key columns, so that no value of the prefix is in two
/// layers (see `ReadFromMergeTree::readByLayers`). With `apply = false`, only checks that the split succeeds.
static bool splitReadInOrderIntoLayers(size_t prefix, ReadFromMergeTree & reading, bool apply, bool like_streams = false)
{
    if (prefix == 0 || reading.isQueryWithFinal() || reading.isParallelReadingFromReplicas() || reading.getNumStreams() <= 1)
        return false;

    const auto & metadata = reading.getStorageMetadata();
    const auto & primary_key = metadata->getPrimaryKey();
    if (prefix > primary_key.column_names.size())
        return false;
    for (size_t i = 0; i < prefix; ++i)
    {
        if (!isSafePrimaryDataKeyType(*primary_key.data_types[i]))
            return false;
    }

    const auto in_reverse_order = deriveReverseOrder(primary_key, metadata->getSortingKey());
    if (!in_reverse_order)
        return false;

    auto analysis = reading.getAnalyzedResult();
    const bool analyzed = analysis != nullptr;
    if (!analyzed)
        analysis = reading.selectRangesToRead();
    if (!analysis->split_parts.layers.empty())
        return false;

    if (like_streams
        && (analysis->parts_with_ranges.size() > 2 * reading.getNumStreams()
            || !canSplitIntoLayersLikeStreams(analysis->parts_with_ranges, reading.getNumStreams(), prefix, *in_reverse_order)
            || hasManyRowsPerGroup(reading, prefix, analysis->parts_with_ranges)))
        return false;

    auto split = splitIntersectingPartsRangesIntoLayers(
        analysis->parts_with_ranges, reading.getNumStreams(), prefix, *in_reverse_order, getLogger("optimizeAggregationInOrderLayers"));
    if (split.layers.size() <= 1)
        return false;

    if (like_streams && !layersReadLikeStreams(split, analysis->parts_with_ranges, reading.getNumStreams()))
        return false;

    if (apply)
    {
        if (!analyzed)
            reading.setAnalyzedResult(analysis);
        split.in_reverse_order = *in_reverse_order;
        analysis->split_parts = std::move(split);
    }
    return true;
}

static bool splitUniqExactInOrderIntoLayers(AggregatingStep & aggregating, size_t prefix, ReadFromMergeTree & reading, bool apply)
{
    if (!aggregating.canUseRadixUniqExact() || !splitReadInOrderIntoLayers(prefix, reading, apply))
        return false;

    if (apply)
        aggregating.setUniqExactInOrderDisjointStreams();
    return true;
}

static bool readsWithParallelReplicas(QueryPlan::Node & node, const QueryPlanOptimizationSettings & optimization_settings)
{
    FindReadingStepContext find_reading_ctx{
        .allow_existing_order = true,
        .read_in_order_through_join = optimization_settings.read_in_order_through_join != 0,
        .distributed_plan_read_in_order = optimization_settings.distributed_plan_read_in_order,
    };
    const auto * reading_node = findReadingStep(node, find_reading_ctx);
    const auto * reading = reading_node ? typeid_cast<const ReadFromMergeTree *>(reading_node->step.get()) : nullptr;
    return reading && reading->isParallelReadingFromReplicas();
}

void optimizeAggregationInOrder(
    QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings & optimization_settings, bool before_projections)
{
    if (node.children.size() != 1)
        return;

    auto * aggregating = typeid_cast<AggregatingStep *>(node.step.get());
    if (!aggregating)
        return;

    /// Parallel replicas have to read in the same order, but a replica can read the table where another one uses a
    /// projection, so their order is decided once, from the table, before the projections. The step is visited again
    /// above the read of a chosen projection. Otherwise the order is decided after the projections, as a read in order
    /// rules them out.
    if (aggregating->isOrderDecidedBeforeProjections())
        return;
    if (before_projections)
    {
        if (!readsWithParallelReplicas(*node.children.front(), optimization_settings))
            return;
        aggregating->setOrderDecidedBeforeProjections();
    }

    if ((aggregating->inOrder() && !aggregating->explicitSortingRequired()) || aggregating->isGroupingSets())
        return;

    /// It just does not work, see 02515_projections_with_totals
    if (aggregating->getDescription().overflow_row)
        return;

    /// A single `uniqExact(x)` without `GROUP BY` over input sorted by `x` counts the changes of `x`.
    if (aggregating->getDescription().keys.empty())
    {
        if (aggregating->hasUniqExactInOrder() || !aggregating->canUseRadixUniqExact())
            return;

        /// Sorting compares floats by value and `uniqExact` by bits; only top-level floats are counted by bits.
        const auto argument_type = removeNullable(aggregating->getDescription().aggregates[0].function->getArgumentTypes()[0]);
        if (!isFloat(argument_type) && anyInTypeTree(*argument_type, [](const IDataType & type) { return isFloat(type); }))
            return;

        const Names argument_names = aggregating->getAggregateDescriptions()[0].argument_names;
        auto matches_argument = [&](const InputOrder & order_info)
        {
            return order_info.input_order && order_info.sort_description.size() == 1
                && order_info.sort_description[0].column_name == argument_names[0];
        };

        /// Match the order first without asking the read for it: a read in order is slower when nothing counts in order.
        auto order_info = buildInputOrderInfo(*aggregating, argument_names, *node.children.front(), optimization_settings, /*request_reading=*/false);
        if (!matches_argument(order_info))
            return;

        /// The read can be split into layers by the key prefix ending at the argument (see `optimizeAggregationInOrderLayers`)
        /// only if equal arguments have equal prefixes: no function of the key, and no float, compared by bits.
        const size_t layer_prefix
            = order_info.has_monotonic_match || isFloat(argument_type) ? 0 : order_info.input_order->used_prefix_of_sorting_key_size;

        /// Several streams that are not split into layers would be merged into one on a single thread, which is many times
        /// slower than the radix partitioned `uniqExact` (e.g. 164 ms instead of 17 ms for 8 million floats in 8 parts on 8 threads).
        FindReadingStepContext find_reading_ctx{.allow_existing_order = false, .read_in_order_through_join = false};
        QueryPlan::Node * reading_node = findReadingStep(*node.children.front(), find_reading_ctx);
        auto * reading = reading_node ? typeid_cast<ReadFromMergeTree *>(reading_node->step.get()) : nullptr;
        if (!reading
            || (reading->getNumStreams() > 1 && !splitUniqExactInOrderIntoLayers(*aggregating, layer_prefix, *reading, /*apply=*/false)))
            return;

        order_info = buildInputOrderInfo(*aggregating, argument_names, *node.children.front(), optimization_settings);
        if (matches_argument(order_info))
            aggregating->applyUniqExactInOrder(order_info.sort_description[0], layer_prefix);
        return;
    }

    /// TODO: maybe add support for UNION later.
    const Names keys = aggregating->getKeyNames();
    auto order_info = buildInputOrderInfo(*aggregating, keys, *node.children.front(), optimization_settings);
    if (order_info.input_order)
    {
        UnorderedSetWithMemoryTracking<std::string_view> used_keys;
        for (const auto & desc : order_info.sort_description)
            used_keys.insert(desc.column_name);

        /// Append other GROUP BY keys to sort description.
        SortDescription group_by_sort_description = order_info.sort_description;
        for (const auto & key : keys)
            if (used_keys.emplace(key).second)
                group_by_sort_description.push_back(SortColumnDescription(std::string(key)));

        aggregating->applyOrder(order_info.sort_description, group_by_sort_description);
    }
}

/// `FinishAggregatingInOrderTransform` takes the smallest keys of all streams on one thread, so streams of disjoint key ranges
/// run one after another. Layers by a primary key prefix that the keys determine share no group and need no merge.
static void splitGroupByInOrderIntoLayers(AggregatingStep & aggregating, QueryPlan::Node & node)
{
    const auto & aggregation_settings = aggregating.getSettings();
    /// With a pushed-down limit the merged streams stop after the first keys, while every layer would aggregate its own.
    const size_t limit_hint = aggregating.getLimitHint();
    /// `max_rows_to_group_by` limits the groups of the whole query, not of a stream (see `applyStreamDisjointness`).
    if (!aggregating.inOrder() || aggregating.explicitSortingRequired() || aggregating.isMergingSkipped()
        || aggregating.isGroupingSets() || aggregating.memoryBoundMergingWillBeUsed() || aggregation_settings.max_rows_to_group_by != 0
        || (limit_hint != 0 && limit_hint <= aggregation_settings.max_block_size))
        return;

    std::optional<ActionsDAG> dag;
    auto * reading = findReading(*node.children.front(), dag);
    /// Every layer reads its parts in the stored order of the key (see `ReadFromMergeTree::readByLayers`).
    if (!reading || !reading->getInputOrder() || reading->getInputOrder()->direction != 1)
        return;

    if (reading->isParallelReadingEnabled() || reading->getDistributedReadBucketCount() > 0
        || reading->willOutputEachPartitionThroughSeparatePort() || dag->hasStatefulFunctions() || dag->hasNonDeterministic())
        return;

    /// A masking policy rewrites the key columns inside the reader, so the layers by the stored key would not hold the read values.
    if (reading->getMergeTreeData().hasEnabledMaskingPolicies(reading->getContext()))
        return;

    /// Only table columns: a key computed by the query can differ from the stored one, as functions can depend on settings.
    NameSet table_column_keys;
    for (const auto & name : aggregating.getKeyNames())
    {
        const auto * key_node = dag->tryFindInOutputs(name);
        while (key_node && key_node->type == ActionsDAG::ActionType::ALIAS)
            key_node = key_node->children.front();
        if (key_node && key_node->type == ActionsDAG::ActionType::INPUT)
            table_column_keys.insert(key_node->result_name);
    }

    const auto & primary_key = reading->getStorageMetadata()->getPrimaryKey();
    if (!primary_key.expression)
        return;

    const auto & primary_key_actions = primary_key.expression->getActionsDAG();
    size_t prefix = 0;
    for (; prefix < primary_key.column_names.size(); ++prefix)
    {
        const auto * key_node = primary_key_actions.tryFindInOutputs(primary_key.column_names[prefix]);
        while (key_node && key_node->type == ActionsDAG::ActionType::ALIAS)
            key_node = key_node->children.front();
        if (!key_node || key_node->type != ActionsDAG::ActionType::INPUT || !table_column_keys.contains(key_node->result_name))
            break;
    }

    /// The range filter of a layer needs its merged stream sorted by every column it compares, so only the prefix read in order.
    prefix = std::min(prefix, reading->getInputOrder()->used_prefix_of_sorting_key_size);
    if (prefix > 0 && splitReadInOrderIntoLayers(prefix, *reading, /*apply=*/true, /*like_streams=*/true))
        aggregating.skipMerging();
}

void optimizeAggregationInOrderLayers(QueryPlan::Node & node)
{
    auto * aggregating = typeid_cast<AggregatingStep *>(node.step.get());
    if (!aggregating || node.children.size() != 1)
        return;

    if (!aggregating->hasUniqExactInOrder())
    {
        splitGroupByInOrderIntoLayers(*aggregating, node);
        return;
    }

    FindReadingStepContext find_reading_ctx{.allow_existing_order = true, .read_in_order_through_join = false};
    QueryPlan::Node * reading_node = findReadingStep(*node.children.front(), find_reading_ctx);
    auto * reading = reading_node ? typeid_cast<ReadFromMergeTree *>(reading_node->step.get()) : nullptr;
    if (reading && reading->getInputOrder()
        && splitUniqExactInOrderIntoLayers(*aggregating, aggregating->getUniqExactInOrderLayerPrefix(), *reading, /*apply=*/true))
        return;

    /// The read changed since `optimizeAggregationInOrder` checked the split: avoid merging several streams into one.
    if (!reading || reading->getNumStreams() > 1)
        aggregating->clearUniqExactInOrder();
}

void optimizeDistinctInOrder(const Stack & stack, QueryPlan::Nodes &, const QueryPlanOptimizationSettings & optimization_settings)
{
    auto & node = *stack.back().node;
    if (node.children.size() != 1)
        return;

    auto * distinct = typeid_cast<DistinctStep *>(node.step.get());
    if (!distinct)
        return;

    if (!distinct->isPreliminary())
        return;

    if (!distinct->getSortDescription().empty())
        return;

    auto order_info = buildInputOrderInfo(*distinct, *node.children.front(), optimization_settings, canStopReadingEarly(stack));
    if (order_info.input_order)
        distinct->applyOrder(order_info.sort_description);
}

void optimizeLimitByInOrder(QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings & optimization_settings)
{
    if (node.children.size() != 1)
        return;

    auto * limit_by = typeid_cast<LimitByStep *>(node.step.get());
    if (!limit_by)
        return;

    auto order_info = buildInputOrderInfo(*limit_by, *node.children.front(), optimization_settings);
    if (!order_info.input_order)
        return;

    /// The sorted-stream transform needs every key in the sort prefix (and in that order); otherwise a
    /// key not covered by the prefix would be dropped from grouping.
    auto sort_prefix
        = getCollationAwareSortPrefixInColumns(order_info.sort_description, limit_by->getColumns(), *limit_by->getInputHeaders().front());
    if (sort_prefix.size() != limit_by->getColumnPositions().size())
        return;

    limit_by->applyOrder(sort_prefix);
}

/// The steps whose `transformPipeline` only adds a transform to every stream, so they keep the number and the order of
/// the streams. A step that does more than that must not be in this list: the streams would be concatenated in a wrong order.
static bool keepsEveryStream(const IQueryPlanStep & step)
{
    if (typeid_cast<const ExpressionStep *>(&step) || typeid_cast<const FilterStep *>(&step)
        || typeid_cast<const ArrayJoinStep *>(&step) || typeid_cast<const FilledJoinStep *>(&step))
        return true;

    const auto * distinct = typeid_cast<const DistinctStep *>(&step);
    return distinct && distinct->isPreliminary() && !distinct->isDeduplicationSkipped();
}

/// The first child of a step that builds sets is the main stream, and `DelayedPortsProcessor` keeps its ports as they are.
static bool keepsEveryStream(const QueryPlan::Node & node)
{
    const auto * step = node.step.get();
    return typeid_cast<const CreatingSetsStep *>(step) || typeid_cast<const DelayedCreatingSetsStep *>(step)
        || (node.children.size() == 1 && keepsEveryStream(*step));
}

/// Whether the streams of the read, in their order, are consecutive ranges of one data part.
/// It repeats the choices of `ReadFromMergeTree::spreadMarkRanges` on the index analysis, which the read keeps for the pipeline.
static bool readsConsecutiveRangesOfOnePart(const ReadFromMergeTree & reading)
{
    const auto & input_order = reading.getInputOrder();
    if (!input_order || input_order->direction != 1)
        return false;

    /// These reads do not split one part among the streams, or a coordinator gives them the ranges.
    if (reading.isQueryWithFinal() || reading.getQueryInfo().isStream() || reading.willOutputEachPartitionThroughSeparatePort()
        || reading.isParallelReadingFromReplicas() || reading.getDistributedReadBucketCount() > 0)
        return false;

    /// Only a read with per-chunk work (`PREWHERE` or a row policy) is worth it: for a plain read the merge is as fast,
    /// see the filter-less query in `tests/performance/read_in_order_single_part.xml`.
    if (!reading.getPrewhereInfo() && !reading.getRowLevelFilter())
        return false;

    /// These virtual rows have no bytes, so the concatenation would buffer them without a limit.
    /// The reader and the sorting can have different settings: the reader can be in a subquery.
    if (reading.emitsVirtualRowPerBlock())
        return false;

    /// It does not hold for several parts: the index has only the first row of a granule, which does not bound the rows of another part.
    const auto analysis = reading.getOrCreateAnalyzedResult();
    return analysis->split_parts.layers.empty() && analysis->parts_with_ranges.size() == 1;
}

bool givesConsecutiveRangesOfOnePart(const QueryPlan::Node & node)
{
    const auto * source = &node;
    while (keepsEveryStream(*source))
        source = source->children.front();

    const auto * reading = typeid_cast<const ReadFromMergeTree *>(source->step.get());
    return reading && readsConsecutiveRangesOfOnePart(*reading);
}

void useConcatForReadInOrderOfSinglePart(QueryPlan::Node & node)
{
    /// A union has the flags by the position of the input, so it must not keep the flags of an earlier run of this pass.
    for (auto * input : node.children)
        if (auto * union_step = typeid_cast<UnionStep *>(input->step.get()))
            union_step->concatStreamsOfInputs({}, 0, 0);

    auto * sorting = typeid_cast<SortingStep *>(node.step.get());
    if (!sorting || sorting->getType() == SortingStep::Type::Full || node.children.size() != 1)
        return;

    const auto * child = node.children.front();
    sorting->setInputStreamsAreConsecutiveRanges(givesConsecutiveRangesOfOnePart(*child));

    /// Below, the sorting merges the streams of several reads. Each read of one part concatenates its streams where
    /// they are united, so the sorting gets one stream from it. The conditions on buffering, the budget and the limit
    /// are those of the concatenation in `SortingStep::mergingSorted`. The pre-filter of `LIMIT BY` needs every stream.
    const auto & sort_settings = sorting->getSettings();
    const bool can_concat = sorting->getUseBuffering() && sort_settings.read_in_order_use_buffering
        && sort_settings.read_in_order_max_bytes_to_prefetch && !sorting->getLimit();
    if (sorting->getType() != SortingStep::Type::FinishSorting || !can_concat || sorting->hasLimitByHint())
        return;

    const size_t max_bytes_to_prefetch = sort_settings.read_in_order_max_bytes_to_prefetch;
    const size_t max_bytes_per_stream = sort_settings.max_block_bytes;

    /// The tables of a `Merge` table are separate plans, so its reading step concatenates their streams itself.
    /// Only steps that compute nothing can be between it and the sorting: they get one stream of a table.
    auto concat_in_merge_table = [&](const QueryPlan::Node * input)
    {
        while (const auto * expression = typeid_cast<const ExpressionStep *>(input->step.get()))
        {
            if (!expression->getExpression().trivial())
                return;
            input = input->children.front();
        }

        if (auto * merge = typeid_cast<ReadFromMerge *>(input->step.get()))
            merge->concatStreamsOfSinglePartReads(max_bytes_to_prefetch, max_bytes_per_stream);
    };

    auto * union_step = typeid_cast<UnionStep *>(child->step.get());
    if (!union_step)
    {
        concat_in_merge_table(child);
        return;
    }

    VectorWithMemoryTracking<bool> inputs_to_concat;
    inputs_to_concat.reserve(child->children.size());
    for (const auto * branch : child->children)
    {
        inputs_to_concat.push_back(givesConsecutiveRangesOfOnePart(*branch));
        if (!inputs_to_concat.back())
            concat_in_merge_table(branch);
    }

    union_step->concatStreamsOfInputs(std::move(inputs_to_concat), max_bytes_to_prefetch, max_bytes_per_stream);
}

}
