#include <algorithm>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnSet.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/TypeTree.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/extractStringValueFilters.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/Cascades/CascadesParams.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSplitPrewhereIntoReadSteps.h>
#include <Storages/MergeTree/MergeTreeWhereOptimizer.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/StringUtils.h>
#include <Common/typeid_cast.h>
#include <base/defines.h>

#include <ranges>
#include <fmt/ranges.h>

namespace ProfileEvents
{
    extern const Event PrewhereOrderPinsApplied;
    extern const Event PrewhereOrderPinsNotApplied;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}
namespace Setting
{
    extern const SettingsBool move_all_conditions_to_prewhere;
    extern const SettingsBool move_primary_key_columns_to_end_of_prewhere;
    extern const SettingsBool allow_reorder_prewhere_conditions;
    extern const SettingsBool use_statistics;
    extern const SettingsBool apply_string_filters_during_scan;
    extern const SettingsShortCircuitFunctionEvaluation short_circuit_function_evaluation;
    extern const SettingsBool enable_multiple_prewhere_read_steps;
    extern const SettingsBool optimize_move_to_prewhere_respect_short_circuit;
}

namespace
{

/// Conditions like "x = N" are considered good if abs(N) > threshold.
/// This is used to assume that condition is likely to have good selectivity.
constexpr auto threshold = 2;

NameToIndexMap fillNamesPositions(const Names & names)
{
    NameToIndexMap names_positions;

    for (size_t position = 0; position < names.size(); ++position)
    {
        const auto & name = names[position];
        names_positions[name] = position;
    }

    return names_positions;
}

constexpr double default_bytes_per_string_value = 64;
constexpr double default_bytes_per_complex_value = 128;

/// Uncompressed, unlike the stored column sizes, so it over-charges - the safe direction for a
/// column whose real cost is unknown.
double approximateBytesPerValueForType(const IDataType & type)
{
    if (type.haveMaximumSizeOfValue())
        return static_cast<double>(type.getMaximumSizeOfValueInMemory());
    if (WhichDataType(type).isString())
        return default_bytes_per_string_value;
    return default_bytes_per_complex_value;
}

/// Find minimal position of any of the column in primary key.
Int64 findMinPosition(const NameSet & condition_table_columns, const NameToIndexMap & primary_key_positions)
{
    Int64 min_position = std::numeric_limits<Int64>::max() - 1;

    for (const auto & column : condition_table_columns)
    {
        auto it = primary_key_positions.find(column);
        if (it != primary_key_positions.end())
            min_position = std::min(min_position, static_cast<Int64>(it->second));
    }

    return min_position;
}

/// A condition reads only the columns the step returns, so only the queried columns are resolved.
NameSet getTableColumns(const StorageSnapshotPtr & storage_snapshot, const Names & queried_columns)
{
    GetColumnsOptions options(GetColumnsOptions::All);
    options.withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader);
    options.withSubcolumns();

    NameSet table_columns;
    table_columns.reserve(queried_columns.size());
    for (const auto & column : queried_columns)
    {
        if (storage_snapshot->tryGetColumn(options, column))
            table_columns.insert(column);
    }

    return table_columns;
}

bool typeContainsFloat(const DataTypePtr & type)
{
    return anyInTypeTree(*type, [](const IDataType & node) { return isFloat(node); });
}

}

/// -0.0 compares equal to 0.0 and NaN payloads compare equal to each other, so a condition
/// over a float sorting key column can tell apart rows of one dedup group and drop its winner
NameSet getSortingKeyNamesSafeBeforeFinal(const StorageSnapshotPtr & storage_snapshot)
{
    const auto & sorting_key = storage_snapshot->metadata->getSortingKey();

    /// `Graphite` merges adjacent rows of one path into one row with a rounded time.
    /// A path filter can make rows adjacent unless the path is the first sorting key column.
    const auto * data = dynamic_cast<const MergeTreeData *>(&storage_snapshot->storage);
    if (data && data->merging_params.mode == MergeTreeData::MergingParams::Graphite)
    {
        const auto & path = data->merging_params.graphite_params.path_column_name;
        if (sorting_key.column_names.empty() || sorting_key.column_names.front() != path)
            return {};
        return {path};
    }

    NameSet names;
    for (size_t i = 0; i < sorting_key.column_names.size(); ++i)
        if (!typeContainsFloat(sorting_key.data_types[i]))
            names.insert(sorting_key.column_names[i]);
    return names;
}

bool isSetMutableDuringQuery(const IColumn & column)
{
    const IColumn * data = &column;
    if (const auto * column_const = typeid_cast<const ColumnConst *>(data))
        data = &column_const->getDataColumn();

    if (const auto * column_set = typeid_cast<const ColumnSet *>(data))
        return !column_set->getData() || column_set->getData()->isMutableDuringQuery();

    if (const auto * column_function = typeid_cast<const ColumnFunction *>(data))
        for (const auto & captured : column_function->getCapturedColumns())
            if (captured.column && isSetMutableDuringQuery(*captured.column))
                return true;

    return false;
}

namespace
{

bool isReadByTopKFilterOnly(const RPNBuilderTreeNode & conjunct, const NameSet & columns, const String & top_k_filter_column)
{
    return !top_k_filter_column.empty() && columns.size() == 1 && *columns.begin() == top_k_filter_column
        && conjunct.getDAGNode() && canBeMovedToTheFrontOfAndChain(conjunct.getDAGNode());
}

}

/// The column name of a condition with the ids of the runtime filters removed, `__applyFilter(_runtime_filter_, l_suppkey)`.
/// The id is a hash of the join that builds the filter, so it changes when a pinned join order changes the joins, while
/// the filter of the read still filters the same column.
static String withoutRuntimeFilterIds(String name)
{
    static constexpr std::string_view runtime_filter_prefix = "_runtime_filter_";
    for (size_t pos = name.find(runtime_filter_prefix); pos != String::npos; pos = name.find(runtime_filter_prefix, pos + 1))
    {
        const size_t digits = pos + runtime_filter_prefix.size();
        size_t digits_end = digits;
        while (digits_end < name.size() && isNumericASCII(name[digits_end]))
            ++digits_end;
        name.erase(digits, digits_end - digits);
    }
    return name;
}

/// The orders of `_internal_prewhere_order` for the table. Each line of the value is `[{"table": "db.t", "prewhere":
/// ["<condition>", ...]}, ...]`, or a line of the bundle of `EXPLAIN cascades_choices = 3`, which has such an array in
/// `prewhere_orders`. A condition is named as in the PREWHERE expression of `EXPLAIN`.
static VectorWithMemoryTracking<VectorWithMemoryTracking<String>> parsePinnedPrewhereOrders(const String & value, const String & table)
{
    VectorWithMemoryTracking<VectorWithMemoryTracking<String>> result;
    auto add_orders = [&](const Poco::JSON::Array::Ptr & entries)
    {
        for (size_t i = 0; entries && i < entries->size(); ++i)
        {
            auto entry = entries->getObject(static_cast<unsigned>(i));
            if (!entry || entry->getValue<String>("table") != table)
                continue;
            auto conditions = entry->getArray("prewhere");
            auto & order = result.emplace_back();
            for (size_t j = 0; conditions && j < conditions->size(); ++j)
                order.push_back(conditions->getElement<String>(static_cast<unsigned>(j)));
        }
    };
    try
    {
        std::string_view rest = value;
        while (!rest.empty())
        {
            const size_t end = rest.find('\n');
            const std::string_view line = rest.substr(0, end);
            rest = end == std::string_view::npos ? std::string_view{} : rest.substr(end + 1);
            if (line.find_first_not_of(" \t\r") == std::string_view::npos)
                continue;
            Poco::JSON::Parser parser;
            const auto parsed = parser.parse(String(line));
            if (parsed.type() == typeid(Poco::JSON::Array::Ptr))
                add_orders(parsed.extract<Poco::JSON::Array::Ptr>());
            else
                add_orders(parsed.extract<Poco::JSON::Object::Ptr>()->getArray("prewhere_orders"));
        }
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse the query parameter `{}`: {}", CascadesParams::PREWHERE_ORDER, e.displayText());
    }
    return result;
}

MergeTreeWhereOptimizer::MergeTreeWhereOptimizer(
    UnorderedMapWithMemoryTracking<std::string, UInt64> column_sizes_,
    UnorderedMapWithMemoryTracking<std::string, UInt64> column_uncompressed_sizes_,
    const StorageSnapshotPtr & storage_snapshot,
    ConditionSelectivityEstimatorPtr estimator_,
    const Names & queried_columns_,
    const std::optional<NameSet> & supported_columns_,
    bool supported_columns_include_subcolumns_,
    LoggerPtr log_)
    : estimator(estimator_)
    , table_columns(getTableColumns(storage_snapshot, queried_columns_))
    , queried_columns{queried_columns_}
    , supported_columns{supported_columns_}
    , supported_columns_include_subcolumns{supported_columns_include_subcolumns_}
    , sorting_key_names{getSortingKeyNamesSafeBeforeFinal(storage_snapshot)}
    , primary_key_names_positions(fillNamesPositions(storage_snapshot->metadata->getPrimaryKey().column_names))
    , storage_metadata(storage_snapshot->metadata)
    , table_name(storage_snapshot->storage.getStorageID().getFullTableName())
    , log{log_}
    , column_sizes{std::move(column_sizes_)}
    , column_uncompressed_sizes{std::move(column_uncompressed_sizes_)}
{
    for (const auto & name : queried_columns)
    {
        auto it = column_sizes.find(name);
        if (it != column_sizes.end())
            total_size_of_queried_columns += it->second;
    }

    if (estimator)
        total_rows = estimator->getTotalRows();
}

/// The nodes needed by more than one conjunct of the filter or by another output of the DAG.
static std::unordered_set<const ActionsDAG::Node *> findSharedNodes(const ActionsDAG & dag, const ActionsDAG::Node & filter_node)
{
    auto roots = ActionsDAG::extractConjunctionAtoms(&filter_node);
    for (const auto * output : dag.getOutputs())
        if (output != &filter_node)
            roots.push_back(output);

    std::unordered_map<const ActionsDAG::Node *, size_t> root_of;
    std::unordered_set<const ActionsDAG::Node *> shared;
    for (size_t i = 0; i < roots.size(); ++i)
    {
        std::vector<const ActionsDAG::Node *> stack{roots[i]};
        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();
            auto [it, inserted] = root_of.emplace(node, i);
            if (!inserted && (it->second == i || !shared.insert(node).second))
                continue;
            for (const auto * child : node->children)
                stack.push_back(child);
        }
    }
    return shared;
}

MergeTreeWhereOptimizer::FilterActionsOptimizeResult MergeTreeWhereOptimizer::optimize(const ActionsDAG & filter_dag,
    const std::string & filter_column_name,
    const ContextPtr & context,
    bool is_final,
    const NameSet & columns_read_before_filter,
    const String & top_k_filter_column,
    const ActionsDAG * existing_prewhere_actions)
{
    const auto & settings = context->getSettingsRef();
    WhereOptimizerContext where_optimizer_context;
    where_optimizer_context.context = context;
    where_optimizer_context.array_joined_names = {};
    where_optimizer_context.move_all_conditions_to_prewhere = context->getSettingsRef()[Setting::move_all_conditions_to_prewhere];
    where_optimizer_context.move_primary_key_columns_to_end_of_prewhere
        = context->getSettingsRef()[Setting::move_primary_key_columns_to_end_of_prewhere];
    where_optimizer_context.allow_reorder_prewhere_conditions = context->getSettingsRef()[Setting::allow_reorder_prewhere_conditions];
    where_optimizer_context.is_final = is_final;
    where_optimizer_context.use_statistics = context->getSettingsRef()[Setting::use_statistics] && estimator != nullptr;
    where_optimizer_context.short_circuit_function_evaluation = settings[Setting::optimize_move_to_prewhere_respect_short_circuit]
        ? settings[Setting::short_circuit_function_evaluation].value
        : ShortCircuitFunctionEvaluation::DISABLE;
    where_optimizer_context.has_existing_prewhere = existing_prewhere_actions != nullptr;
    /// The decision does not depend on the columns cache: whether a column is served from the cache, written to it
    /// or read as usual is known only to the reader. The reader does not apply the string filter to a column it writes
    /// to the cache (the cache must not keep the substituted values), but the condition is still worth moving to PREWHERE:
    /// a column served from the cache is filtered by the reader then, and the next read is likely to be served from it.
    where_optimizer_context.apply_string_filters_during_scan = settings[Setting::apply_string_filters_during_scan];
    /// Resolve the columns to their storage columns: the reader disables the scan filter for a storage column
    /// when anything reads it before the filter, including its subcolumns (e.g. `payload.size0` for `payload`).
    NameSet storage_columns_read_before_filter;
    const auto & columns_description = storage_metadata->getColumns();
    for (const auto & column_name : columns_read_before_filter)
    {
        if (auto column = columns_description.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name))
            storage_columns_read_before_filter.insert(column->getNameInStorage());
        else
            storage_columns_read_before_filter.insert(column_name);
    }
    where_optimizer_context.columns_read_before_filter = &storage_columns_read_before_filter;
    where_optimizer_context.top_k_filter_column = top_k_filter_column;

    const auto & query_parameters = context->getQueryParameters();
    if (auto it = query_parameters.find(CascadesParams::PREWHERE_ORDER); it != query_parameters.end())
        where_optimizer_context.pinned_prewhere_orders = parsePinnedPrewhereOrders(it->second, table_name);

    const auto & filter_node = filter_dag.findInOutputs(filter_column_name);
    /// PREWHERE evaluated in one step computes the nodes it passes on for all rows. Besides the setting,
    /// Memory evaluates it in one step when it, including the existing PREWHERE, has non-deterministic or stateful functions.
    std::unordered_set<const ActionsDAG::Node *> shared_nodes;
    if (!settings[Setting::enable_multiple_prewhere_read_steps] || filter_dag.hasNonDeterministicOrStatefulFunctions()
        || (existing_prewhere_actions && existing_prewhere_actions->hasNonDeterministicOrStatefulFunctions()))
        shared_nodes = findSharedNodes(filter_dag, filter_node);
    where_optimizer_context.shared_nodes = &shared_nodes;

    RPNBuilderTreeNode node(&filter_node, context);

    auto optimize_result = optimizeImpl(node, where_optimizer_context);
    if (!optimize_result)
        return {};

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> prewhere_conditions;
    ListWithMemoryTracking<const ActionsDAG::Node *> prewhere_conditions_list;
    for (const auto & condition : optimize_result->prewhere_conditions)
    {
        for (const auto & n : condition.nodes)
        {
            const ActionsDAG::Node * condition_node = n.getDAGNode();
            if (prewhere_conditions.insert(condition_node).second)
                prewhere_conditions_list.push_back(condition_node);
        }
    }

    return {
        .prewhere_nodes = std::move(prewhere_conditions),
        .prewhere_nodes_list = std::move(prewhere_conditions_list),
        .fully_moved_to_prewhere = optimize_result->where_conditions.empty()};
}

static void collectColumns(
    const RPNBuilderTreeNode & node,
    const RPNBuilderTreeNode * parent,
    const NameSet & columns_names,
    NameSet & result_set,
    bool & has_invalid_column,
    bool & may_use_primary_index)
{
    if (node.isConstant())
        return;

    if (node.isSubqueryOrSet())
        return;

    if (!node.isFunction())
    {
        auto column_name = node.getColumnName();
        if (!columns_names.contains(column_name))
        {
            has_invalid_column = true;
            return;
        }

        result_set.insert(column_name);
        return;
    }

    auto function_node = node.toFunctionNode();
    size_t arguments_size = function_node.getArgumentsSize();

    /// Do not account arguments of function "indexHint"
    /// because they won't be read from table.
    const auto function_name = function_node.getFunctionName();
    if (function_name == "indexHint")
        return;

    if (!KeyCondition::atom_map.contains(function_name))
    {
        if (!parent)
        {
            /// Root function node must be contained in atom_map if we want to utilize primary index.
            may_use_primary_index = false;
        }
        else
        {
            /// Non-root function node must be monotonic and deterministic in scope of query if we want to utilize primary index.
            auto function_base = function_node.getFunctionBase();
            if (arguments_size > 2 || arguments_size == 0
                || (function_base
                    && (!function_base->isDeterministicInScopeOfQuery() || !function_base->hasInformationAboutMonotonicity())))
            {
                may_use_primary_index = false;
            }
        }
    }


    for (size_t i = 0; i < arguments_size; ++i)
    {
        auto function_argument = function_node.getArgumentAt(i);
        collectColumns(function_argument, &node, columns_names, result_set, has_invalid_column, may_use_primary_index);
    }
}

static bool isConditionGood(const RPNBuilderTreeNode & condition, const NameSet & columns_names)
{
    if (!condition.isFunction())
        return false;

    auto function_node = condition.toFunctionNode();

    /** We are only considering conditions of form `equals(one, another)` or `one = another`,
      * especially if either `one` or `another` is ASTIdentifier
      */
    if (function_node.getFunctionName() != "equals" || function_node.getArgumentsSize() != 2)
        return false;

    auto lhs_argument = function_node.getArgumentAt(0);
    auto rhs_argument = function_node.getArgumentAt(1);

    auto lhs_argument_column_name = lhs_argument.getColumnName();
    auto rhs_argument_column_name = rhs_argument.getColumnName();

    bool lhs_argument_is_column = columns_names.contains(lhs_argument_column_name);
    bool rhs_argument_is_column = columns_names.contains(rhs_argument_column_name);

    bool lhs_argument_is_constant = lhs_argument.isConstant();
    bool rhs_argument_is_constant = rhs_argument.isConstant();

    RPNBuilderTreeNode * constant_node = nullptr;

    if (lhs_argument_is_column && rhs_argument_is_constant)
        constant_node = &rhs_argument;
    else if (lhs_argument_is_constant && rhs_argument_is_column)
        constant_node = &lhs_argument;
    else
        return false;

    Field output_value;
    DataTypePtr output_type;
    if (!constant_node->tryGetConstant(output_value, output_type))
        return false;

    const auto type = output_value.getType();

    /// check the value with respect to threshold
    if (type == Field::Types::UInt64)
    {
        const auto value = output_value.safeGet<UInt64>();
        return value > threshold;
    }
    if (type == Field::Types::Int64)
    {
        const auto value = output_value.safeGet<Int64>();
        return value < -threshold || threshold < value;
    }
    if (type == Field::Types::Float64)
    {
        const auto value = output_value.safeGet<Float64>();
        return value < -threshold || threshold < value;
    }

    return false;
}

/// A join runtime filter, alone or in the `OR isNull(key)` that an ANTI join adds.
static bool isJoinRuntimeFilter(const RPNBuilderTreeNode & node)
{
    auto function_node = node.toFunctionNodeOrNull();
    if (!function_node)
        return false;

    const auto function_name = function_node->getFunctionName();
    if (function_name == "__applyFilter")
        return true;

    if (function_name == "or")
    {
        for (size_t i = 0; i < function_node->getArgumentsSize(); ++i)
            if (isJoinRuntimeFilter(function_node->getArgumentAt(i)))
                return true;
    }

    return false;
}

static bool isPlainColumn(const RPNBuilderTreeNode & node)
{
    return !node.isConstant() && !node.isSubqueryOrSet() && !node.isFunction();
}

/// A column, or `CAST(column, T)` where `T` is its type without `LowCardinality` (not `Bool`): the key analysis matches it as the column.
static bool isColumn(const RPNBuilderTreeNode & node)
{
    if (isPlainColumn(node))
        return true;

    auto cast = node.toFunctionNodeOrNull();
    if (!cast || (cast->getFunctionName() != "CAST" && cast->getFunctionName() != "_CAST") || cast->getArgumentsSize() != 2)
        return false;

    auto argument = cast->getArgumentAt(0);
    if (!isPlainColumn(argument))
        return false;

    const auto & argument_type = argument.getDAGNode()->result_type;
    const auto values_type = removeLowCardinalityAndNullable(argument_type);
    return argument_type->lowCardinality() && !isBool(values_type) && !isSimpleAggregateFunctionOfBool(*values_type)
        && removeLowCardinality(argument_type)->getName() == node.getDAGNode()->result_type->getName();
}

/// Whether the condition keeps only a finite set of values of its column: `column = constant` or `column IN set`.
static bool keepsFiniteSetOfValues(const RPNBuilderTreeNode & node)
{
    auto function_node = node.toFunctionNodeOrNull();
    if (!function_node)
        return false;

    const auto function_name = function_node->getFunctionName();
    /// `column = ''` is rewritten to `empty(column)`.
    if (function_name == "empty")
        return function_node->getArgumentsSize() == 1 && isColumn(function_node->getArgumentAt(0));
    if (function_node->getArgumentsSize() != 2)
        return false;

    auto lhs = function_node->getArgumentAt(0);
    auto rhs = function_node->getArgumentAt(1);
    if (function_name == "equals" || function_name == "isNotDistinctFrom")
        return (isColumn(lhs) && rhs.isConstant()) || (lhs.isConstant() && isColumn(rhs));
    if (function_name == "in" || function_name == "globalIn" || function_name == "nullIn" || function_name == "globalNullIn")
        return isColumn(lhs) && (rhs.isConstant() || rhs.isSubqueryOrSet());
    if (function_name == "has")
        return lhs.isConstant() && isColumn(rhs);
    return false;
}

/// Same test as `findLazyExecutedNodes` and `canBeExecutedOnMoreRows` in ExpressionActions.cpp.
static bool mustFollowPrecedingConditions(const RPNBuilderTreeNode & node, ShortCircuitFunctionEvaluation short_circuit_function_evaluation)
{
    if (short_circuit_function_evaluation == ShortCircuitFunctionEvaluation::DISABLE)
        return false;
    const bool force_lazy_execution = short_circuit_function_evaluation == ShortCircuitFunctionEvaluation::FORCE_ENABLE;

    const auto * root = node.getDAGNode();
    if (!root)
        return true;

    std::unordered_map<const ActionsDAG::Node *, bool> is_lazy;
    bool result = false;

    auto visit = [&](this auto && self, const ActionsDAG::Node * dag_node) -> bool
    {
        if (auto it = is_lazy.find(dag_node); it != is_lazy.end())
            return it->second;

        bool has_lazy_child = false;
        for (const auto * child : dag_node->children)
            has_lazy_child |= self(child);

        bool lazy = false;
        if (dag_node->type == ActionsDAG::ActionType::ALIAS)
        {
            lazy = has_lazy_child;
        }
        else if (dag_node->type == ActionsDAG::ActionType::FUNCTION)
        {
            /// The constant columns are passed as well: with them `canThrow` knows, for example, that `LIKE` with
            /// a constant pattern cannot throw, as in `prewhereConditionCannotThrow`.
            DataTypesWithConstInfo arguments;
            arguments.reserve(dag_node->children.size());
            for (const auto * child : dag_node->children)
                arguments.push_back({child->result_type, child->column != nullptr, child->column.get()});

            const auto & function = *dag_node->function_base;
            lazy = force_lazy_execution || has_lazy_child || function.isSuitableForShortCircuitArgumentsExecution(arguments);
            if (lazy && !dag_node->column
                && (function.isStateful() || function.hasObservableSideEffects() || !function.isDeterministicInScopeOfQuery()
                    || function.canThrow(arguments)))
                result = true;
        }

        is_lazy.emplace(dag_node, lazy);
        return lazy;
    };

    visit(root);
    return result;
}

static bool computesSharedNode(const RPNBuilderTreeNode & node, const std::unordered_set<const ActionsDAG::Node *> * shared_nodes)
{
    if (!shared_nodes || shared_nodes->empty())
        return false;

    const auto * root = node.getDAGNode();
    if (!root)
        return true;

    std::unordered_set<const ActionsDAG::Node *> visited;
    std::vector<const ActionsDAG::Node *> stack{root};
    while (!stack.empty())
    {
        const auto * dag_node = stack.back();
        stack.pop_back();
        if (!visited.insert(dag_node).second)
            continue;
        if (dag_node->type == ActionsDAG::ActionType::FUNCTION && !dag_node->column && shared_nodes->contains(dag_node))
            return true;
        for (const auto * child : dag_node->children)
            stack.push_back(child);
    }
    return false;
}

static void collectConjuncts(
    const RPNBuilderTreeNode & node,
    std::vector<RPNBuilderTreeNode> & conjuncts,
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & expanded)
{
    auto fn = node.toFunctionNodeOrNull();
    if (fn.has_value() && fn->getFunctionName() == "and")
    {
        if (!expanded.insert(fn->getDAGNode()).second)
            return;
        for (size_t i = 0; i < fn->getArgumentsSize(); ++i)
            collectConjuncts(fn->getArgumentAt(i), conjuncts, expanded);
    }
    else
        conjuncts.push_back(node);
}

/// True if evaluating the condition may throw on rows that a preceding condition rejects.
/// Uses the same predicate as `tryBuildPrewhereSteps` (MergeTreeSplitPrewhereIntoReadSteps.cpp),
/// which splits such a condition into a step that runs on the rows filtered by the previous step.
static bool conditionMayThrow(const ActionsDAG::Node * node)
{
    if (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base)
    {
        DataTypesWithConstInfo argument_types;
        argument_types.reserve(node->children.size());
        for (const auto * child : node->children)
            argument_types.push_back({child->result_type, child->column != nullptr});
        if (node->function_base->isSuitableForShortCircuitArgumentsExecution(argument_types))
            return true;
    }

    return std::ranges::any_of(node->children, [](const auto * child) { return conditionMayThrow(child); });
}

/// Analyze the WHERE expression and populate `res` with one `Condition` per conjunct group.
/// Algorithm:
///   1. Flatten the top-level AND chain into individual conjuncts with `collectConjuncts`.
///   2. Build a temporary `ConjunctInfo` for each conjunct: collect referenced columns,
///      check primary-index usability, and determine whether the conjunct is viable
///      (i.e., eligible to be moved to PREWHERE).
///   3. Group viable conjuncts by their exact `NameSet` of referenced columns and by whether they can use
///      the primary key, so that conditions on the same column set are scored together (better selectivity estimate).
///      Conjuncts over physical columns where a condition that may throw follows another condition
///      are grouped by these physical columns instead, so that the throwing one is not moved ahead.
///   4. Emit non-viable conjuncts individually as single-node `Condition` objects (viable=false).
///   5. Emit each viable group as a single multi-node `Condition`, computing `good`,
///      `estimated_row_count`, and `min_position_in_primary_key` for the whole group;
///      `pk_positions` gets the key position of each member that can use the primary key,
///      and whether some member keeps only a finite set of values of that key column.
void MergeTreeWhereOptimizer::analyzeImpl(Conditions & res, const RPNBuilderTreeNode & node, const WhereOptimizerContext & where_optimizer_context, MapWithMemoryTracking<Int64, bool> & pk_positions) const
{
    /// Flatten the top-level AND chain into individual conjuncts.
    std::vector<RPNBuilderTreeNode> conjuncts;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> expanded;
    collectConjuncts(node, conjuncts, expanded);

    struct ConjunctInfo
    {
        RPNBuilderTreeNode node;
        NameSet columns;
        /// `columns` resolved to the physical columns they are read from (subcolumn suffix stripped).
        NameSet storage_columns;
        bool has_invalid_column = false;
        bool may_use_primary_index = true;
        bool viable = false;
        bool expensive = false;
        bool must_follow_preceding_conditions = false;
        bool must_be_first_in_prewhere = false;
    };

    std::vector<ConjunctInfo> infos;
    infos.reserve(conjuncts.size());

    const auto & storage_columns_description = storage_metadata->getColumns();
    for (const auto & conjunct : conjuncts)
    {
        ConjunctInfo info{conjunct, {}, {}, false, true, false, false};
        collectColumns(conjunct, nullptr, table_columns, info.columns, info.has_invalid_column, info.may_use_primary_index);

        for (const auto & column : info.columns)
        {
            if (auto resolved = storage_columns_description.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column))
                info.storage_columns.insert(resolved->getNameInStorage());
            else
                info.storage_columns.insert(column);
        }

        /// Is it possible to use primary index for this condition? For conditions like `lower(country) = 'xx'`, may_use_primary_index will be false.
        info.viable =
            !info.has_invalid_column
            /// Condition depends on some column. Constant expressions are not moved.
            && !info.columns.empty()
            && !cannotBeMoved(conjunct, where_optimizer_context)
            /// When use final, do not take into consideration the conditions with non-sorting keys. Because final select
            /// need to use all sorting keys, it will cause correctness issues if we filter other columns before final merge.
            && (!where_optimizer_context.is_final || isDeterministicExpressionOverSortingKey(conjunct, where_optimizer_context.context))
            /// Some identifiers can unable to support PREWHERE (usually because of different types in Merge engine)
            && columnsSupportPrewhere(info.columns)
            /// Do not move conditions involving all queried columns,
            /// unless the condition can be used as a string filter during the scan:
            /// then it is beneficial on its own, because the reader skips copying the non-matching values,
            /// or `__topKFilter` reads its only column in PREWHERE anyway, where the query condition cache records each emptied granule.
            && (info.columns.size() < queried_columns.size()
                || isReadByTopKFilterOnly(conjunct, info.columns, where_optimizer_context.top_k_filter_column)
                || (where_optimizer_context.apply_string_filters_during_scan && isConditionSuitableForStringValueFilter(conjunct, where_optimizer_context)));

        info.expensive = isExpensiveExpression(conjunct);
        info.must_follow_preceding_conditions = mustFollowPrecedingConditions(conjunct, where_optimizer_context.short_circuit_function_evaluation);
        info.must_be_first_in_prewhere
            = info.must_follow_preceding_conditions && computesSharedNode(conjunct, where_optimizer_context.shared_nodes);

        infos.push_back(std::move(info));
    }

    /// Group viable conjuncts by their required column set so same-column conditions
    /// are treated as a single unit and their combined selectivity can be estimated.
    /// Non-viable conjuncts stay as individual Conditions.
    /// 'expensive' conjuncts each get their own group.
    ///
    /// A condition that may throw is guarded by the conditions written before it (`and` evaluates it only on
    /// the rows they pass), but separate groups are reordered by cost. So when such a condition reads the same
    /// physical columns as an earlier condition, e.g. `t.safe != '' AND toUInt64(t.val) > 50` on subcolumns
    /// of one `Tuple`, all conditions over these physical columns are grouped by them instead of by the
    /// exact columns. The group keeps the written order, and `tryBuildPrewhereSteps` splits it into steps
    /// so that the throwing condition runs only on the rows the guard passes.
    ///
    /// We use a simple linear search to find groups (WHERE clauses are short).
    std::vector<NameSet> storage_columns_guarding_throwing_condition;
    for (size_t i = 0; i < infos.size(); ++i)
    {
        const auto * dag_node = infos[i].node.getDAGNode();
        if (!infos[i].viable || infos[i].expensive || !conditionMayThrow(dag_node) || prewhereConditionCannotThrow(dag_node))
            continue;
        for (size_t j = 0; j < i; ++j)
        {
            if (infos[j].viable && !infos[j].expensive && infos[j].storage_columns == infos[i].storage_columns)
            {
                storage_columns_guarding_throwing_condition.push_back(infos[i].storage_columns);
                break;
            }
        }
    }

    auto is_guarded = [&](const ConjunctInfo & info)
    {
        return std::ranges::find(storage_columns_guarding_throwing_condition, info.storage_columns)
            != storage_columns_guarding_throwing_condition.end();
    };

    auto group_key = [&](const ConjunctInfo & info) -> const NameSet &
    {
        if (is_guarded(info))
            return info.storage_columns;
        return info.columns;
    };

    /// The end of PREWHERE is chosen per group, so a conjunct that cannot use the primary key must not share a group with one that can.
    auto uses_primary_key = [&](const ConjunctInfo & info)
    {
        return where_optimizer_context.move_primary_key_columns_to_end_of_prewhere && !is_guarded(info) && info.may_use_primary_index
            && findMinPosition(info.columns, primary_key_names_positions) != std::numeric_limits<Int64>::max() - 1;
    };

    struct Group
    {
        NameSet columns;
        bool uses_primary_key = false;
        std::vector<size_t> indices;
    };
    std::vector<Group> groups;

    auto find_group_idx = [&](const NameSet & cols, bool uses_pk) -> std::optional<size_t>
    {
        for (size_t g = 0; g < groups.size(); ++g)
            if (groups[g].columns == cols && groups[g].uses_primary_key == uses_pk && !infos[groups[g].indices.front()].expensive)
                return g;
        return std::nullopt;
    };

    /// Index of the group of each viable conjunct.
    std::vector<size_t> group_of(infos.size());

    for (size_t i = 0; i < infos.size(); ++i)
    {
        if (!infos[i].viable)
            continue;
        const auto & key = group_key(infos[i]);
        const bool uses_pk = uses_primary_key(infos[i]);
        auto g = infos[i].expensive ? std::nullopt : find_group_idx(key, uses_pk);
        /// The group is emitted at its first conjunct, so do not join it across conjuncts that are not in it.
        if (g.has_value() && infos[i].must_follow_preceding_conditions)
        {
            bool keep_apart = infos[i].must_be_first_in_prewhere;
            for (size_t j = groups[*g].indices.front() + 1; j < i && !keep_apart; ++j)
                keep_apart = !infos[j].viable || group_of[j] != *g;
            if (keep_apart)
                g.reset();
        }
        if (!g.has_value())
        {
            group_of[i] = groups.size();
            groups.push_back({key, uses_pk, {i}});
        }
        else
        {
            group_of[i] = *g;
            groups[*g].indices.push_back(i);
        }
    }

    /// Emit Conditions in the original AND-chain order:
    ///   - non-viable conjuncts are emitted individually at their original position
    ///   - viable column-set groups are emitted at the position of their first conjunct
    std::vector<bool> emitted(infos.size(), false);

    for (size_t i = 0; i < infos.size(); ++i)
    {
        if (emitted[i])
            continue;

        const auto & info = infos[i];

        if (!info.viable)
        {
            /// Non-viable conditions cannot be moved to PREWHERE; just record them as-is.
            Condition cond({info.node});
            cond.table_columns = info.columns;
            cond.columns_size = getColumnsSize(info.columns);
            cond.viable = false;
            cond.good = false;
            emitted[i] = true;
            res.emplace_back(std::move(cond));
        }
        else
        {
            /// Emit the whole column-set group at the position of the first conjunct.
            const auto & group = groups[group_of[i]];

            for (size_t idx : group.indices)
                emitted[idx] = true;

            std::vector<RPNBuilderTreeNode> group_nodes;
            NameSet group_columns;
            bool group_may_use_primary_index = true;
            bool group_good = false;
            bool group_is_runtime_filter = true;
            bool group_must_follow_preceding_conditions = false;

            for (size_t idx : group.indices)
            {
                group_nodes.push_back(infos[idx].node);
                group_columns.insert(infos[idx].columns.begin(), infos[idx].columns.end());
                group_may_use_primary_index = group_may_use_primary_index && infos[idx].may_use_primary_index;
                if (!where_optimizer_context.use_statistics && !where_optimizer_context.move_primary_key_columns_to_end_of_prewhere)
                    group_good = group_good || isConditionGood(infos[idx].node, table_columns);
                group_is_runtime_filter = group_is_runtime_filter && isJoinRuntimeFilter(infos[idx].node);
                group_must_follow_preceding_conditions = group_must_follow_preceding_conditions || infos[idx].must_follow_preceding_conditions;
            }

            Condition cond(std::move(group_nodes));
            cond.table_columns = group_columns;
            cond.columns_size = getColumnsSize(group_columns);
            cond.viable = true;
            cond.good = group_good;
            cond.expensive = info.expensive;
            cond.is_runtime_filter = group_is_runtime_filter;
            cond.must_follow_preceding_conditions = group_must_follow_preceding_conditions;
            cond.must_be_first_in_prewhere = info.must_be_first_in_prewhere;

            if (where_optimizer_context.use_statistics)
            {
                cond.good = true;
                cond.estimated_row_count = estimator->estimateRelationProfile(storage_metadata, cond.nodes).rows;
                LOG_DEBUG(log, "Condition group ({}) has estimated row count {}", cond.toString(), cond.estimated_row_count);
            }

            if (where_optimizer_context.move_primary_key_columns_to_end_of_prewhere)
            {
                cond.good = true;
                cond.min_position_in_primary_key = findMinPosition(group_columns, primary_key_names_positions);
                if (!group_may_use_primary_index)
                    cond.min_position_in_primary_key = std::numeric_limits<Int64>::max() - 1;
                /// A guard group cannot be split by key usability, so the prefix of the key counts each of its members that can use the key.
                for (size_t idx : group.indices)
                {
                    const bool keeps_finite_set = keepsFiniteSetOfValues(infos[idx].node);
                    cond.keeps_finite_set_of_values = cond.keeps_finite_set_of_values || keeps_finite_set;
                    const Int64 pk_pos = findMinPosition(infos[idx].columns, primary_key_names_positions);
                    /// A condition that reads no key column has no position in the key.
                    if (infos[idx].may_use_primary_index && pk_pos != std::numeric_limits<Int64>::max() - 1)
                    {
                        bool & position_keeps_finite_set = pk_positions[pk_pos];
                        position_keeps_finite_set = position_keeps_finite_set || keeps_finite_set;
                    }
                }
            }

            cond.bytes_per_rejected_row = estimateBytesPerRejectedRow(cond, /* use_uncompressed_size_of_wide_columns = */ false);

            res.emplace_back(std::move(cond));
        }
    }
}

/// Transform conjunctions chain in WHERE expression to Conditions list.
MergeTreeWhereOptimizer::Conditions MergeTreeWhereOptimizer::analyze(const RPNBuilderTreeNode & node,
    const WhereOptimizerContext & where_optimizer_context) const
{
    Conditions res;

    if (!where_optimizer_context.allow_reorder_prewhere_conditions)
    {
        std::vector<RPNBuilderTreeNode> conjuncts;
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> expanded;
        collectConjuncts(node, conjuncts, expanded);
        for (const auto & conjunct : conjuncts)
        {
            NameSet columns;
            bool has_invalid_column = false;
            bool may_use_primary_index = true;
            collectColumns(conjunct, nullptr, table_columns, columns, has_invalid_column, may_use_primary_index);

            Condition cond({conjunct});
            cond.table_columns = columns;
            cond.columns_size = getColumnsSize(columns);
            cond.bytes_per_rejected_row = static_cast<double>(cond.columns_size);
            cond.is_runtime_filter = isJoinRuntimeFilter(conjunct);
            cond.must_follow_preceding_conditions = mustFollowPrecedingConditions(conjunct, where_optimizer_context.short_circuit_function_evaluation);
            cond.must_be_first_in_prewhere
                = cond.must_follow_preceding_conditions && computesSharedNode(conjunct, where_optimizer_context.shared_nodes);
            cond.viable =
                !has_invalid_column
                && !columns.empty()
                && !cannotBeMoved(conjunct, where_optimizer_context)
                && (!where_optimizer_context.is_final || isDeterministicExpressionOverSortingKey(conjunct, where_optimizer_context.context))
                && columnsSupportPrewhere(columns)
                && (columns.size() < queried_columns.size()
                    || isReadByTopKFilterOnly(conjunct, columns, where_optimizer_context.top_k_filter_column)
                    || (where_optimizer_context.apply_string_filters_during_scan && isConditionSuitableForStringValueFilter(conjunct, where_optimizer_context)));
            res.emplace_back(std::move(cond));
        }
        return res;
    }

    MapWithMemoryTracking<Int64, bool> pk_positions;
    analyzeImpl(res, node, where_optimizer_context, pk_positions);

    /// E.g., if the primary key is (a, b, c) but the condition is a = 1 and c = 1,
    /// we should only put (a = 1) to the tail of PREWHERE,
    /// and treat (c = 1) as a normal column.
    /// Likewise, for a > 1 and b = 1 only (a > 1) goes to the tail of PREWHERE.
    if (where_optimizer_context.move_primary_key_columns_to_end_of_prewhere)
    {
        Int64 min_valid_pk_pos = -1;
        bool prefix_ends_with_range = false;
        for (const auto & [pk_pos, keeps_finite_set] : pk_positions)
        {
            if (pk_pos != min_valid_pk_pos + 1)
                break;
            min_valid_pk_pos = pk_pos;
            /// The rows that pass a range on a key column are in general not sorted by the next key columns, so the key analysis usually cannot filter by them.
            prefix_ends_with_range = !keeps_finite_set;
            if (prefix_ends_with_range)
                break;
        }
        /// The key columns between the range and the last one with a condition can lack conditions.
        const Int64 last_pk_pos = pk_positions.empty() ? -1 : pk_positions.rbegin()->first;
        const bool has_key_columns_behind_range = prefix_ends_with_range && last_pk_pos > min_valid_pk_pos;

        /// A sorted key column can compress to almost nothing, but reading it still means decompressing and comparing all its values, which is expensive when they are wide.
        /// The costs must be comparable, so if a condition reads such a key column, all wide columns count with their uncompressed size, the ones outside the key too.
        /// The other columns are as cheap to read as their compressed size tells.
        const bool use_uncompressed_size_of_wide_columns = has_key_columns_behind_range && std::ranges::any_of(res, [&](const Condition & cond)
        {
            return cond.min_position_in_primary_key > min_valid_pk_pos && std::ranges::any_of(cond.table_columns, [&](const String & column)
            {
                return primary_key_names_positions.contains(column) && canHaveWideValues(column);
            });
        });

        for (auto & cond : res)
        {
            const Int64 pk_pos = cond.min_position_in_primary_key;
            if (pk_pos <= min_valid_pk_pos)
                continue;
            cond.min_position_in_primary_key = std::numeric_limits<Int64>::max() - 1;

            if (!has_key_columns_behind_range)
                continue;
            if (use_uncompressed_size_of_wide_columns)
                cond.bytes_per_rejected_row = estimateBytesPerRejectedRow(cond, /* use_uncompressed_size_of_wide_columns = */ true);

            /// The sizes can be equal or unknown (compact parts). Then `=` and `IN` on the other columns run first,
            /// then `=` and `IN` on the key columns from the last one, usually the most selective, to the first one, then the rest.
            if (!cond.keeps_finite_set_of_values)
                cond.order_behind_key_range = last_pk_pos + 2;
            else if (pk_pos <= last_pk_pos)
                cond.order_behind_key_range = 1 + last_pk_pos - pk_pos;
        }
        LOG_TRACE(log, "The min valid primary key position for moving to the tail of PREWHERE is {}", min_valid_pk_pos);
    }

    return res;
}

String MergeTreeWhereOptimizer::conditionName(const Condition & condition)
{
    return condition.nodes.front().getColumnName();
}

bool MergeTreeWhereOptimizer::isPinnedName(const String & pinned, const String & column_name, bool ignore_runtime_filter_ids)
{
    return ignore_runtime_filter_ids ? withoutRuntimeFilterIds(pinned) == withoutRuntimeFilterIds(column_name) : pinned == column_name;
}

std::optional<MergeTreeWhereOptimizer::ConditionIterators> MergeTreeWhereOptimizer::findPinnedConditions(
    Conditions & conditions, const VectorWithMemoryTracking<String> & order, bool ignore_runtime_filter_ids)
{
    /// Without the ids, two runtime filters of a read on the same column have the same name: the k-th use of a name is
    /// the k-th condition with this name.
    UnorderedMapWithMemoryTracking<String, size_t> uses_of_name;
    ConditionIterators result;
    for (const auto & name : order)
    {
        size_t skip = uses_of_name[ignore_runtime_filter_ids ? withoutRuntimeFilterIds(name) : name]++;
        auto it = std::ranges::find_if(conditions, [&](const Condition & condition)
        {
            for (const auto & node : condition.nodes)
            {
                if (!isPinnedName(name, node.getColumnName(), ignore_runtime_filter_ids))
                    continue;
                if (skip == 0)
                    return true;
                --skip;
            }
            return false;
        });
        if (it == conditions.end())
            return std::nullopt;
        /// The conditions on the same columns are one condition with several names.
        if (std::ranges::find(result, it) == result.end())
            result.push_back(it);
    }
    return result;
}

void MergeTreeWhereOptimizer::checkPinnedPrewhereOrder(
    const Conditions & conditions, const ConditionIterators & moved, const VectorWithMemoryTracking<String> & order,
    bool ignore_runtime_filter_ids, const WhereOptimizerContext & where_optimizer_context) const
{
    size_t name_index = 0;
    for (size_t position = 0; position < moved.size(); ++position)
    {
        const auto & condition = *moved[position];
        auto fail = [&](std::string_view reason)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot move `{}` of {} to PREWHERE in the order of `{}`: {}",
                conditionName(condition), table_name, CascadesParams::PREWHERE_ORDER, reason);
        };
        /// Conditions on the same columns are one step of PREWHERE in the order of the query, so the order must name
        /// each of them, together and in this order; otherwise PREWHERE would not have the order of the pin.
        for (const auto & node : condition.nodes)
        {
            if (name_index >= order.size() || !isPinnedName(order[name_index], node.getColumnName(), ignore_runtime_filter_ids))
                fail(fmt::format("the conditions on the same columns are one step of PREWHERE; name all of them together, in this "
                    "order: {}", fmt::join(condition.nodes | std::views::transform([](const auto & group_node) { return group_node.getColumnName(); }), ", ")));
            ++name_index;
        }
        if (!condition.viable)
            fail("the condition cannot be in PREWHERE");
        if (condition.must_be_first_in_prewhere
            && (position != 0 || where_optimizer_context.has_existing_prewhere || moved[0] != conditions.begin()))
            fail("the condition must be the first condition of the query and of PREWHERE");
        if (condition.must_follow_preceding_conditions)
            for (auto it = conditions.begin(); it != moved[position]; ++it)
                if (std::ranges::find(moved.begin(), moved.begin() + position, it) == moved.begin() + position)
                    fail(fmt::format("the condition can throw, so it must follow `{}`, which is before it in the query", conditionName(*it)));
    }
}

std::optional<MergeTreeWhereOptimizer::OptimizeResult> MergeTreeWhereOptimizer::tryApplyPinnedPrewhereOrder(
    Conditions & conditions, const WhereOptimizerContext & where_optimizer_context) const
{
    if (where_optimizer_context.pinned_prewhere_orders.empty())
        return {};

    /// Two reads of a table can have orders: a read takes the longest order whose conditions all are its conditions.
    /// The names are compared as they are first. Only when no order matches, they are compared without the ids of the
    /// runtime filters, as after a change of the join order. Otherwise the filters of two reads on the same column would
    /// look the same, and a read could take the order of the other read.
    VectorWithMemoryTracking<std::pair<ConditionIterators, const VectorWithMemoryTracking<String> *>> candidates;
    bool ignore_runtime_filter_ids = false;
    for (bool ignore_ids : {false, true})
    {
        ignore_runtime_filter_ids = ignore_ids;
        for (const auto & order : where_optimizer_context.pinned_prewhere_orders)
            if (auto candidate = findPinnedConditions(conditions, order, ignore_ids); candidate && !candidate->empty())
                candidates.emplace_back(std::move(*candidate), &order);
        if (!candidates.empty())
            break;
    }
    std::optional<ConditionIterators> moved;
    const VectorWithMemoryTracking<String> * moved_order = nullptr;
    /// In names, not in conditions: several names can be one condition on the same columns.
    size_t longest = 0;
    for (const auto & candidate : candidates)
        longest = std::max(longest, candidate.second->size());
    for (auto & [candidate, candidate_order] : candidates)
    {
        if (candidate_order->size() != longest)
            continue;
        if (moved && candidate != *moved)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot choose the PREWHERE order of {} in `{}`: two different orders of the same length match its conditions",
                table_name, CascadesParams::PREWHERE_ORDER);
        moved = std::move(candidate);
        moved_order = candidate_order;
    }
    if (!moved)
    {
        ProfileEvents::increment(ProfileEvents::PrewhereOrderPinsNotApplied);
        LOG_WARNING(log, "No order of `{}` for {} names only conditions of this read, so the optimizer chooses its PREWHERE",
            CascadesParams::PREWHERE_ORDER, table_name);
        return {};
    }
    checkPinnedPrewhereOrder(conditions, *moved, *moved_order, ignore_runtime_filter_ids, where_optimizer_context);

    OptimizeResult result;
    for (auto it : *moved)
        result.prewhere_conditions.splice(result.prewhere_conditions.end(), conditions, it);
    result.where_conditions = std::move(conditions);
    ProfileEvents::increment(ProfileEvents::PrewhereOrderPinsApplied);
    LOG_DEBUG(log, "PREWHERE of {} from `{}`: {} conditions", table_name, CascadesParams::PREWHERE_ORDER, result.prewhere_conditions.size());
    return result;
}

std::optional<MergeTreeWhereOptimizer::OptimizeResult> MergeTreeWhereOptimizer::optimizeImpl(const RPNBuilderTreeNode & node,
    const WhereOptimizerContext & where_optimizer_context) const
{
    Conditions where_conditions = analyze(node, where_optimizer_context);
    if (auto pinned = tryApplyPinnedPrewhereOrder(where_conditions, where_optimizer_context))
        return pinned;
    Conditions prewhere_conditions;

    UInt64 total_size_of_moved_conditions = 0;
    UInt64 total_number_of_moved_columns = 0;

    /// Remember positions of conditions in where_conditions list
    /// to keep original order of conditions in prewhere_conditions while moving.
    std::unordered_map<const Condition *, size_t> condition_positions;
    size_t position= 0;
    for (const auto & condition : where_conditions)
    {
        condition_positions[&condition] = position;
        ++position;
    }

    size_t moved_conditions_count = 0;
    auto move_to_prewhere_conditions = [&](Conditions::iterator cond_it)
    {
        moved_conditions_count++;
        LOG_TEST(log, "Condition {} moved to PREWHERE", cond_it->toString());
        if (where_optimizer_context.allow_reorder_prewhere_conditions)
        {
            prewhere_conditions.splice(prewhere_conditions.end(), where_conditions, cond_it);
        }
        else
        {
            /// Keep the original order of conditions in prewhere_conditions.
            position = condition_positions[&(*cond_it)];
            auto prewhere_it = prewhere_conditions.begin();
            while (prewhere_it != prewhere_conditions.end() && condition_positions[&(*prewhere_it)] < position)
                ++prewhere_it;
            prewhere_conditions.splice(prewhere_it, where_conditions, cond_it);
        }
    };

    /// Move conditions unless the ratio of total_size_of_moved_conditions to the total_size_of_queried_columns is less than some threshold.
    while (!where_conditions.empty())
    {
        /// Move the best condition to PREWHERE if it is viable. One that must follow the preceding ones is moved only
        /// after all of them, so while it is the best one, the best of them is moved instead.
        const bool prewhere_is_empty = prewhere_conditions.empty() && !where_optimizer_context.has_existing_prewhere;
        auto it = where_conditions.end();
        bool preceding_can_move = true;
        bool preceding_has_expensive = false;
        for (auto candidate = where_conditions.begin(); candidate != where_conditions.end(); ++candidate)
        {
            const bool can_move = candidate->viable
                && (!candidate->must_follow_preceding_conditions
                    || (preceding_can_move && (candidate->expensive || !preceding_has_expensive)))
                && (!candidate->must_be_first_in_prewhere || (prewhere_is_empty && candidate == where_conditions.begin()));
            if (can_move && (it == where_conditions.end() || *candidate < *it))
                it = candidate;
            preceding_can_move = preceding_can_move && can_move;
            preceding_has_expensive = preceding_has_expensive || candidate->expensive;
        }
        while (it != where_conditions.end() && it != where_conditions.begin() && it->must_follow_preceding_conditions)
            it = std::min_element(where_conditions.begin(), it);

        if (it == where_conditions.end())
            break;

        /// If any non-expensive conditions stay in WHERE then don't move expensive conditions to PREWHERE
        if (it->expensive && std::ranges::any_of(where_conditions, [](const Condition & cond) { return !cond.expensive; }))
            break;

        if (!where_optimizer_context.move_all_conditions_to_prewhere)
        {
            bool moved_enough = false;
            if (total_size_of_queried_columns > 0)
            {
                /// If we know size of queried columns use it as threshold. 10% ratio is just a guess.
                moved_enough = total_size_of_moved_conditions > 0
                    && (total_size_of_moved_conditions + it->columns_size) * 10 > total_size_of_queried_columns;
            }
            else
            {
                /// Otherwise, use number of moved columns as a fallback.
                /// It can happen, if table has only compact parts. 25% ratio is just a guess.
                moved_enough = total_number_of_moved_columns > 0
                    && (total_number_of_moved_columns + it->table_columns.size()) * 4 > queried_columns.size();
            }

            if (moved_enough)
                break;
        }

        total_size_of_moved_conditions += it->columns_size;
        total_number_of_moved_columns += it->table_columns.size();
        move_to_prewhere_conditions(it);
    }

    /// Nothing was moved.
    if (prewhere_conditions.empty())
        return {};
    LOG_TRACE(log, "Moved {} conditions to PREWHERE", moved_conditions_count);

    OptimizeResult result = {std::move(where_conditions), std::move(prewhere_conditions)};
    return result;
}


UInt64 MergeTreeWhereOptimizer::getColumnsSize(const NameSet & columns) const
{
    UInt64 size = 0;

    for (const auto & column : columns)
        if (column_sizes.contains(column))
            size += column_sizes.at(column);

    return size;
}

bool MergeTreeWhereOptimizer::canHaveWideValues(const String & column) const
{
    constexpr size_t max_narrow_value_size = 32;
    const auto name_and_type = storage_metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::All, column);
    /// The rows of a `LowCardinality` column are small indexes of the dictionary.
    if (!name_and_type || name_and_type->type->lowCardinality())
        return false;
    const auto & type = *name_and_type->type;
    return !type.haveMaximumSizeOfValue() || type.getMaximumSizeOfValueInMemory() > max_narrow_value_size;
}

double MergeTreeWhereOptimizer::estimateBytesPerRejectedRow(const Condition & condition, bool use_uncompressed_size_of_wide_columns) const
{
    double extra_bytes = 0;
    if (use_uncompressed_size_of_wide_columns)
    {
        for (const auto & column : condition.table_columns)
        {
            auto compressed = column_sizes.find(column);
            auto uncompressed = column_uncompressed_sizes.find(column);
            if (compressed != column_sizes.end() && compressed->second != 0
                && uncompressed != column_uncompressed_sizes.end() && uncompressed->second > compressed->second
                && canHaveWideValues(column))
                extra_bytes += static_cast<double>(uncompressed->second - compressed->second);
        }
    }

    /// No statistics: fall back to pure I/O cost.
    if (total_rows == 0)
        return static_cast<double>(condition.columns_size) + extra_bytes;

    /// Combine I/O cost with selectivity using the classic conjunctive filter ordering rule:
    /// sort by cost / (1 - selectivity), i.e. cost per rejected row.
    const double rejected_rows = static_cast<double>(total_rows) - static_cast<double>(condition.estimated_row_count);

    /// Rejects no rows, so it is useless in PREWHERE regardless of its cost: schedule it last.
    if (rejected_rows <= 0)
        return std::numeric_limits<double>::infinity();

    /// Nothing measured (compact parts): the type estimate is too coarse to outrank
    /// selectivity, e.g. `Nullable(Int64)` would beat `Int64` on the null byte.
    if (total_size_of_queried_columns == 0)
        return static_cast<double>(condition.estimated_row_count);

    return (approximateBytesPerRow(condition.table_columns) * static_cast<double>(total_rows) + extra_bytes) / rejected_rows;
}

double MergeTreeWhereOptimizer::approximateBytesPerRow(const NameSet & columns) const
{
    double bytes_per_row = 0;

    for (const auto & column : columns)
        bytes_per_row += approximateBytesPerRowAndColumn(column);

    return bytes_per_row;
}

double MergeTreeWhereOptimizer::approximateBytesPerRowAndColumn(const String & column) const
{
    chassert(total_rows > 0);

    if (auto it = column_sizes.find(column); it != column_sizes.end() && it->second != 0)
        return static_cast<double>(it->second) / static_cast<double>(total_rows);

    const auto * virtual_column
        = storage_metadata->virtuals.tryGetDescription(column, VirtualsKind::All, VirtualsMaterializationPlace::All);

    /// `_part`, `_partition_id` and the like come from part metadata, so nothing is read for them.
    /// A virtual column with a default expression (`__text_index_*`) may have to be computed.
    if (virtual_column && virtual_column->isEphemeral() && !virtual_column->default_desc.expression)
        return 0;

    if (virtual_column)
        return approximateBytesPerValueForType(*virtual_column->type);

    if (auto column_in_storage = storage_metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::All, column))
        return approximateBytesPerValueForType(*column_in_storage->type);

    /// Not resolvable through the metadata. Charge the widest estimate rather than 0, which would
    /// schedule it first.
    return default_bytes_per_complex_value;
}

bool MergeTreeWhereOptimizer::columnsSupportPrewhere(const NameSet & columns) const
{
    if (!supported_columns.has_value())
        return true;

    /// The contract lists top-level names; a subcolumn is admitted through its origin column.
    const auto & columns_description = storage_metadata->getColumns();
    for (const auto & column : columns)
        if (!prewhereSupportedColumnsContain(*supported_columns, supported_columns_include_subcolumns, columns_description, column))
            return false;

    return true;
}

bool MergeTreeWhereOptimizer::isConditionSuitableForStringValueFilter(
    const RPNBuilderTreeNode & node, const WhereOptimizerContext & where_optimizer_context) const
{
    if (!node.isFunction())
        return false;

    auto function_node = node.toFunctionNode();
    auto function_name = function_node.getFunctionName();

    if (function_node.getArgumentsSize() != 2)
        return false;

    /// A full String or Nullable(String) column (the scan filter does not support subcolumns),
    /// which is not read by the existing PREWHERE or the row policy (then the scan filter is not applied).
    auto is_string_column = [&](const RPNBuilderTreeNode & argument)
    {
        if (argument.isFunction() || argument.isConstant() || argument.isSubqueryOrSet())
            return false;

        auto column = storage_metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, argument.getColumnName());
        if (!column || column->isSubcolumn() || !isString(removeNullable(column->type)))
            return false;

        return !where_optimizer_context.columns_read_before_filter
            || !where_optimizer_context.columns_read_before_filter->contains(column->getNameInStorage());
    };

    auto get_constant_string = [](const RPNBuilderTreeNode & argument) -> std::optional<String>
    {
        Field value;
        DataTypePtr type;
        if (!argument.tryGetConstant(value, type) || value.getType() != Field::Types::String)
            return {};
        /// Only a `String` constant, the same restriction as in `extractStringValueFilters`:
        /// a `FixedString` one carries its zero padding in the `Field`, so no filter is extracted for it.
        if (!isString(removeLowCardinality(removeNullable(type))))
            return {};
        return value.safeGet<String>();
    };

    /// `position(column, 'needle')` with a non-empty needle.
    auto is_position = [&](const RPNBuilderTreeNode & argument)
    {
        if (!argument.isFunction())
            return false;

        auto position_node = argument.toFunctionNode();
        if (position_node.getFunctionName() != "position" || position_node.getArgumentsSize() != 2)
            return false;

        auto needle = get_constant_string(position_node.getArgumentAt(1));
        return needle && !needle->empty() && is_string_column(position_node.getArgumentAt(0));
    };

    if (function_name == "like")
    {
        auto pattern = get_constant_string(function_node.getArgumentAt(1));
        return pattern && likePatternHasStringValueFilterConditions(*pattern) && is_string_column(function_node.getArgumentAt(0));
    }

    if (function_name == "startsWith" || function_name == "endsWith")
    {
        auto needle = get_constant_string(function_node.getArgumentAt(1));
        return needle && !needle->empty() && is_string_column(function_node.getArgumentAt(0));
    }

    /// Note: equality with a constant string is not accepted here on purpose, although the scan
    /// filter supports it. Plain equality is too common: relaxing the rule for it would change
    /// the plans of too many queries where the primary key index does the job anyway.

    if (function_name == "equals" || function_name == "notEquals" || function_name == "greater" || function_name == "less"
        || function_name == "greaterOrEquals" || function_name == "lessOrEquals")
    {
        /// A comparison of `position(column, 'needle')` with a constant that rejects the zero result.
        for (size_t position_position : {0, 1})
        {
            if (!is_position(function_node.getArgumentAt(position_position)))
                continue;

            Field constant;
            DataTypePtr type;
            if (!function_node.getArgumentAt(1 - position_position).tryGetConstant(constant, type))
                return false;

            auto result_at_zero = evaluatePositionComparisonAtZero(function_name, constant, position_position == 0);
            return result_at_zero && !*result_at_zero;
        }

        return false;
    }

    /// A `position` result used directly as a condition means it must be non-zero.
    if (function_name == "position")
        return is_position(node);

    return false;
}

/// Constant folding turns a lambda whose captured columns are all constants into a constant
/// ColumnFunction: a function object, not a value, so its body still has to be checked
static bool isConstantDeterministicInScopeOfQuery(const RPNBuilderTreeNode & node)
{
    const auto * dag_node = node.getDAGNode();
    if (!dag_node)
        return true; /// AST constants are scalar literals, lambdas are not folded into them

    while (dag_node->type == ActionsDAG::ActionType::ALIAS)
        dag_node = dag_node->children.front();

    if (!dag_node->column)
        return true;

    if (isSetMutableDuringQuery(*dag_node->column))
        return false;

    return allColumnFunctions(*dag_node->column, [](const IFunctionBase & function) { return function.isDeterministicInScopeOfQuery(); });
}

static bool isFunctionDeterministicInScopeOfQuery(const RPNBuilderFunctionTreeNode & function_node, const ContextPtr & context)
{
    if (auto function_base = function_node.getFunctionBase())
        return function_base->isDeterministicInScopeOfQuery();

    /// For an AST-based tree there is no resolved function, mirror the legacy analyzer's lookup order
    const auto function_name = function_node.getFunctionName();

    /// executable UDFs are never stable within a query
    if (UserDefinedExecutableFunctionFactory::has(function_name, context))
        return false;

    /// WASM UDFs are stable only when declared deterministic, plain SQL UDFs are inlined before this point
    if (auto create_function_query = UserDefinedSQLFunctionFactory::instance().tryGet(function_name))
    {
        const auto * create_wasm_function_query = create_function_query->as<ASTCreateWasmFunctionQuery>();
        return create_wasm_function_query && create_wasm_function_query->is_deterministic;
    }

    auto function_resolver = FunctionFactory::instance().tryGet(function_name, context);
    return function_resolver && function_resolver->isDeterministicInScopeOfQuery();
}

bool MergeTreeWhereOptimizer::isDeterministicExpressionOverSortingKey(const RPNBuilderTreeNode & node, const ContextPtr & context) const
{
    if (node.isFunction())
    {
        auto function_node = node.toFunctionNode();

        /// functions like rand can give different results for row versions of the same key,
        /// query-scoped-stable ones (e.g. runtime filters) are fine to evaluate before the merge
        if (!isFunctionDeterministicInScopeOfQuery(function_node, context))
            return false;

        size_t arguments_size = function_node.getArgumentsSize();

        for (size_t i = 0; i < arguments_size; ++i)
        {
            auto argument = function_node.getArgumentAt(i);
            auto argument_column_name = argument.getColumnName();

            if (argument.isConstant())
            {
                /// a folded lambda hides its body behind a constant
                if (!isConstantDeterministicInScopeOfQuery(argument))
                    return false;
                continue;
            }

            if (sorting_key_names.contains(argument_column_name)
                && VirtualColumnUtils::isDeterministicInScopeOfQuery(argument.getDAGNode()))
                continue;

            if (!isDeterministicExpressionOverSortingKey(argument, context))
                return false;
        }

        return true;
    }

    return node.isConstant() || sorting_key_names.contains(node.getColumnName());
}

bool MergeTreeWhereOptimizer::isSortingKey(const String & column_name) const
{
    return sorting_key_names.contains(column_name);
}

bool MergeTreeWhereOptimizer::isSubsetOfTableColumns(const NameSet & columns) const
{
    for (const auto & column : columns)
        if (!table_columns.contains(column))
            return false;

    return true;
}

bool MergeTreeWhereOptimizer::cannotBeMoved(const RPNBuilderTreeNode & node, const WhereOptimizerContext & where_optimizer_context) const
{
    /// disallow arrayJoin expressions to be moved to PREWHERE
    /// PREWHERE must give exactly one filter value per row read
    if (node.getArrayJoinArgument())
        return true;

    if (node.isFunction())
    {
        auto function_node = node.toFunctionNode();
        auto function_name = function_node.getFunctionName();

        /// Disallow GLOBAL IN conditions from being moved to PREWHERE.
        /// GLOBAL IN sets are populated via external tables attached by `ReadFromRemote`;
        /// they cannot be built synchronously during PREWHERE evaluation, which runs
        /// before the pipeline-level `CreatingSetsStep` has a chance to execute.
        if (functionIsGlobalInOperator(function_name))
            return true;

        size_t arguments_size = function_node.getArgumentsSize();
        for (size_t i = 0; i < arguments_size; ++i)
        {
            auto argument = function_node.getArgumentAt(i);
            if (cannotBeMoved(argument, where_optimizer_context))
                return true;
        }
    }
    else
    {
        auto column_name = node.getColumnName();

        /// disallow moving result of ARRAY JOIN to PREWHERE
        if (where_optimizer_context.array_joined_names.contains(column_name) ||
            where_optimizer_context.array_joined_names.contains(Nested::extractTableName(column_name)) ||
            (table_columns.contains(column_name) && where_optimizer_context.is_final && !isSortingKey(column_name)))
            return true;
    }

    return false;
}

bool MergeTreeWhereOptimizer::isExpensiveExpression(const RPNBuilderTreeNode & node)
{
    if (!node.isFunction())
        return false;

    auto function_node = node.toFunctionNode();
    if (auto function_base = function_node.getFunctionBase(); function_base && function_base->isExpensive())
        return true;

    size_t arguments_size = function_node.getArgumentsSize();
    for (size_t i = 0; i < arguments_size; ++i)
    {
        if (isExpensiveExpression(function_node.getArgumentAt(i)))
            return true;
    }

    return false;
}

}
