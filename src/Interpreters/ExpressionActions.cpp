#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/Set.h>
#include <Common/StackWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentThread.h>
#include <Interpreters/ArrayJoinAction.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Context.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/validateColumnType.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <unordered_set>
#include <Functions/IFunction.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <optional>
#include <Columns/ColumnConst.h>
#include <queue>
#include <stack>
#include <base/scope_guard.h>
#include <base/sort.h>
#include <Common/JSONBuilder.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <Common/SensitiveDataMasker.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Storages/ColumnSize.h>


#if defined(MEMORY_SANITIZER)
    #include <sanitizer/msan_interface.h>
#endif

#if defined(ADDRESS_SANITIZER)
    #include <sanitizer/asan_interface.h>
#endif

namespace ProfileEvents
{
    extern const Event FunctionExecute;
    extern const Event CompiledFunctionExecute;
    extern const Event AdaptiveShortCircuitEagerExecutions;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int TOO_MANY_TEMPORARY_COLUMNS;
    extern const int TOO_MANY_TEMPORARY_NON_CONST_COLUMNS;
    extern const int TYPE_MISMATCH;
}

static UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> processShortCircuitFunctions(
    const ActionsDAG & actions_dag,
    ShortCircuitFunctionEvaluation short_circuit_function_evaluation,
    bool reorder_arguments,
    std::unordered_map<const ActionsDAG::Node *, size_t> & short_circuit_eager_arguments);

static UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> findReorderableShortCircuitArguments(
    const ActionsDAG & actions_dag, const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes);

ExpressionActions::ExpressionActions(
    ActionsDAG actions_dag_,
    const ExpressionActionsSettings & settings_,
    bool project_inputs_,
    std::shared_ptr<const ActionsDAG> * uncompiled_actions_dag)
    : actions_dag(std::move(actions_dag_))
    , project_inputs(project_inputs_)
    , settings(settings_)
{
    if (uncompiled_actions_dag)
        uncompiled_actions_dag->reset();

    /// It's important to determine lazy executed nodes before compiling expressions.
    std::unordered_map<const ActionsDAG::Node *, size_t> short_circuit_eager_arguments;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> lazy_executed_nodes = processShortCircuitFunctions(
        actions_dag,
        settings.short_circuit_function_evaluation,
        settings.short_circuit_function_evaluation_reorder_arguments,
        short_circuit_eager_arguments);

#if USE_EMBEDDED_COMPILER
    if (settings.can_compile_expressions && settings.compile_expressions == CompileExpressions::yes)
        actions_dag.compileExpressions(settings.min_count_to_compile_expression, lazy_executed_nodes, uncompiled_actions_dag);
#endif

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> reorderable_short_circuit_arguments;
    if (settings.short_circuit_function_evaluation_reorder_arguments && !lazy_executed_nodes.empty())
        reorderable_short_circuit_arguments = findReorderableShortCircuitArguments(actions_dag, lazy_executed_nodes);

    linearizeActions(lazy_executed_nodes, reorderable_short_circuit_arguments, short_circuit_eager_arguments);

    if (settings.max_temporary_columns && num_columns > settings.max_temporary_columns)
        throw Exception(ErrorCodes::TOO_MANY_TEMPORARY_COLUMNS,
                        "Too many temporary columns: {}. Maximum: {}",
                        actions_dag.dumpNames(), settings.max_temporary_columns);
}

ExpressionActionsPtr ExpressionActions::clone() const
{
    auto copy = std::make_shared<ExpressionActions>(ExpressionActions());

    ActionsDAG::NodeMapping copy_map;
    copy->actions_dag = actions_dag.clone(copy_map);
    copy->actions = actions;
    for (auto & action : copy->actions)
        action.node = copy_map[action.node];

    for (const auto * input : copy->actions_dag.getInputs())
        copy->input_positions.emplace(input->result_name, input_positions.at(input->result_name));

    copy->num_columns = num_columns;

    copy->required_columns = required_columns;
    copy->result_positions = result_positions;
    copy->result_position_is_last_use = result_position_is_last_use;
    copy->sample_block = sample_block;

    copy->project_inputs = project_inputs;
    copy->settings = settings;

    return copy;
}

namespace
{
    struct ActionsDAGReverseInfo
    {
        struct NodeInfo
        {
            std::vector<const ActionsDAG::Node *> parents;
            bool used_in_result = false;
        };

        using ReverseIndex = std::unordered_map<const ActionsDAG::Node *, size_t>;
        std::vector<NodeInfo> nodes_info;
        ReverseIndex reverse_index;
    };
}

static ActionsDAGReverseInfo getActionsDAGReverseInfo(const ActionsDAG::Nodes & nodes, const ActionsDAG::NodeRawConstPtrs & index)
{
    ActionsDAGReverseInfo result_info;
    result_info.nodes_info.resize(nodes.size());

    for (const auto & node : nodes)
    {
        size_t id = result_info.reverse_index.size();
        result_info.reverse_index[&node] = id;
    }

    for (const auto * node : index)
        result_info.nodes_info[result_info.reverse_index[node]].used_in_result = true;

    for (const auto & node : nodes)
    {
        for (const auto & child : node.children)
            result_info.nodes_info[result_info.reverse_index[child]].parents.emplace_back(&node);
    }

    return result_info;
}

static DataTypesWithConstInfo getDataTypesWithConstInfoFromNodes(const ActionsDAG::NodeRawConstPtrs & nodes)
{
    DataTypesWithConstInfo types;
    types.reserve(nodes.size());
    for (const auto & child : nodes)
    {
        bool is_const = child->column != nullptr;
        /// The value of a constant is needed by `canThrowIfKnown` of some functions, for example to check the pattern of `LIKE`.
        types.push_back({child->result_type, is_const, typeid_cast<const ColumnConst *>(child->column.get())});
    }
    return types;
}

namespace
{
    /// Information about the node that helps to determine if it can be executed lazily.
    struct LazyExecutionInfo
    {
        bool can_be_lazy_executed{};
        /// For each node we need to know its ancestors that are short-circuit functions, except the ones that reach it
        /// only through a lazily executed argument of another short-circuit function.
        /// Also we need to know which arguments of this short-circuit functions are ancestors for the node
        /// (we will store the set of indexes of arguments), because for some short-circuit function we shouldn't
        /// enable lazy execution for nodes that are common descendants of different function arguments.
        /// Example: if(cond, expr1(..., expr, ...), expr2(..., expr, ...))).
        std::unordered_map<const ActionsDAG::Node *, std::unordered_set<size_t>> short_circuit_ancestors_info;
    };
}

/// Create lazy execution info for node.
static void setLazyExecutionInfo(
    const ActionsDAG::Node * node,
    const ActionsDAGReverseInfo & reverse_info,
    const std::unordered_map<const ActionsDAG::Node *, IFunctionBase::ShortCircuitSettings> & short_circuit_nodes,
    std::unordered_map<const ActionsDAG::Node *, LazyExecutionInfo> & lazy_execution_infos)
{
    /// If we already created info about this node, just do nothing.
    if (lazy_execution_infos.contains(node))
        return;

    LazyExecutionInfo & lazy_execution_info = lazy_execution_infos[node];
    lazy_execution_info.can_be_lazy_executed = true;

    const ActionsDAGReverseInfo::NodeInfo & node_info = reverse_info.nodes_info[reverse_info.reverse_index.at(node)];

    /// If node is used in result or it doesn't have parents, we can't enable lazy execution.
    /// arrayJoin is never lazy: a mask cannot go through a change of the number of rows
    if (node_info.used_in_result || node_info.parents.empty() || node->isArrayJoin()
        || (node->type != ActionsDAG::ActionType::FUNCTION && node->type != ActionsDAG::ActionType::ALIAS))
    {
        lazy_execution_info.can_be_lazy_executed = false;
        return;
    }

    /// To fill lazy execution info for current node we need to create it for all it's parents.
    for (const auto & parent : node_info.parents)
    {
        setLazyExecutionInfo(parent, reverse_info, short_circuit_nodes, lazy_execution_infos);
        bool is_executed_on_all_rows_of_parent = true;
        /// Update current node info according to parent info.
        if (short_circuit_nodes.contains(parent))
        {
            /// Use set, because one node can be more than one argument.
            /// Example: expr1 AND expr2 AND expr1.
            std::unordered_set<size_t> indexes;
            for (size_t i = 0; i != parent->children.size(); ++i)
            {
                if (node == parent->children[i])
                    indexes.insert(i);
            }

            /// Only the arguments with disabled lazy execution are executed on all rows of the function.
            is_executed_on_all_rows_of_parent = false;
            for (auto idx : short_circuit_nodes.at(parent).arguments_with_disabled_lazy_execution)
            {
                if (idx < parent->children.size() && node == parent->children[idx])
                {
                    is_executed_on_all_rows_of_parent = true;
                    /// We shouldn't add this index in node info in this case.
                    indexes.erase(idx);
                    /// Disable lazy execution for current node only if it's disabled for short-circuit node,
                    /// because we can have nested short-circuit nodes.
                    if (!lazy_execution_infos[parent].can_be_lazy_executed)
                        lazy_execution_info.can_be_lazy_executed = false;
                }
            }

            lazy_execution_info.short_circuit_ancestors_info[parent].insert(indexes.begin(), indexes.end());
        }
        else
            /// If lazy execution is disabled for one of parents, we should disable it for current node.
            lazy_execution_info.can_be_lazy_executed &= lazy_execution_infos[parent].can_be_lazy_executed;

        /// Example: if(cond1, expr, if(cond2, expr, 0)), expr is not a common descendant of the outer if arguments.
        if (!is_executed_on_all_rows_of_parent)
            continue;

        /// Update info about short-circuit ancestors according to parent info.
        for (const auto & [short_circuit_node, indexes] : lazy_execution_infos[parent].short_circuit_ancestors_info)
            lazy_execution_info.short_circuit_ancestors_info[short_circuit_node].insert(indexes.begin(), indexes.end());
    }

    if (!lazy_execution_info.can_be_lazy_executed)
        return;

    /// Check if current node is common descendant of different function arguments of
    /// short-circuit function that disables lazy execution on this case.
    for (const auto & [short_circuit_node, indexes] : lazy_execution_info.short_circuit_ancestors_info)
    {
        /// If lazy execution is enabled for this short-circuit node,
        /// we shouldn't disable it for current node.
        if (lazy_execution_infos[short_circuit_node].can_be_lazy_executed)
            continue;

        if (!short_circuit_nodes.at(short_circuit_node).enable_lazy_execution_for_common_descendants_of_arguments && indexes.size() > 1)
        {
            lazy_execution_info.can_be_lazy_executed = false;
            return;
        }
    }
}


/// Enable lazy execution for short-circuit function arguments.
static bool findLazyExecutedNodes(
    const ActionsDAG::NodeRawConstPtrs & children,
    std::unordered_map<const ActionsDAG::Node *, LazyExecutionInfo> & lazy_execution_infos,
    bool force_enable_lazy_execution,
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes_out,
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & not_lazy_executed_nodes)
{
    bool has_lazy_node = false;
    for (const auto * child : children)
    {
        /// Skip node that have already been found as lazy executed.
        if (lazy_executed_nodes_out.contains(child))
        {
            has_lazy_node = true;
            continue;
        }

        /// Skip nodes that cannot be lazy executed or were already found not lazy executed.
        if (!lazy_execution_infos[child].can_be_lazy_executed || not_lazy_executed_nodes.contains(child))
            continue;

        /// We cannot propagate lazy execution through arrayJoin, because when we execute
        /// arrayJoin we need to know the exact offset of it's argument to replicate the other arguments.
        /// We cannot determine the exact offset without it's argument execution, because the offset
        /// can depend on on it.
        /// Example: arrayJoin(range(number)), we use lazy execution for masked function execution,
        /// but if we filter column number by mask and then execute function range() and arrayJoin, we will get
        /// the offset that is differ from what we would get without filtering.
        switch (child->type)
        {
            case ActionsDAG::ActionType::FUNCTION:
            {
                /// Propagate lazy execution through function arguments.
                bool has_lazy_child = findLazyExecutedNodes(
                    child->children, lazy_execution_infos, force_enable_lazy_execution, lazy_executed_nodes_out, not_lazy_executed_nodes);

                /// Use lazy execution when:
                ///  - It's force enabled.
                ///  - Function is suitable for lazy execution.
                ///  - Function has lazy executed arguments.
                if (force_enable_lazy_execution || has_lazy_child || child->function_base->isSuitableForShortCircuitArgumentsExecution(getDataTypesWithConstInfoFromNodes(child->children)))
                {
                    has_lazy_node = true;
                    lazy_executed_nodes_out.insert(child);
                }
                else
                    not_lazy_executed_nodes.insert(child);
                break;
            }
            case ActionsDAG::ActionType::ALIAS:
                /// Propagate lazy execution through alias.
                if (findLazyExecutedNodes(
                        child->children, lazy_execution_infos, force_enable_lazy_execution, lazy_executed_nodes_out, not_lazy_executed_nodes))
                    has_lazy_node = true;
                else
                    not_lazy_executed_nodes.insert(child);
                break;
            default:
                break;
        }
    }
    return has_lazy_node;
}

/// Will the node be executed on all rows (not lazily) in the `enable` mode of short-circuit function evaluation?
/// This is the case if it doesn't contain functions that are suitable for short-circuit arguments execution.
static bool isCheapForShortCircuitEvaluation(const ActionsDAG::Node * node, std::unordered_map<const ActionsDAG::Node *, bool> & cache)
{
    if (auto it = cache.find(node); it != cache.end())
        return it->second;

    bool res = false;
    switch (node->type)
    {
        case ActionsDAG::ActionType::INPUT:
        case ActionsDAG::ActionType::COLUMN:
            res = true;
            break;
        case ActionsDAG::ActionType::ALIAS:
            res = isCheapForShortCircuitEvaluation(node->children.front(), cache);
            break;
        case ActionsDAG::ActionType::FUNCTION:
            res = !node->isArrayJoin()
                && !node->function_base->isSuitableForShortCircuitArgumentsExecution(getDataTypesWithConstInfoFromNodes(node->children))
                && std::ranges::all_of(node->children, [&](const auto * child) { return isCheapForShortCircuitEvaluation(child, cache); });
            break;
        default:
            break;
    }

    cache[node] = res;
    return res;
}

/// Does the node contain functions that are stateful, have observable side effects (like `sleep`),
/// or are not deterministic in the scope of the query (like `rand` or `rowNumberInBlock`)?
/// Such a node must not be executed on fewer rows than in the original order.
static bool hasOrderSensitiveFunctions(const ActionsDAG::Node * node, std::unordered_map<const ActionsDAG::Node *, bool> & cache)
{
    if (auto it = cache.find(node); it != cache.end())
        return it->second;

    bool res = false;
    if (node->type == ActionsDAG::ActionType::FUNCTION && !node->isArrayJoin()
        && (node->function_base->isStateful()
            || node->function_base->hasObservableSideEffects()
            || !node->function_base->isDeterministicInScopeOfQuery()))
        res = true;
    else
        res = std::ranges::any_of(node->children, [&](const auto * child) { return hasOrderSensitiveFunctions(child, cache); });

    cache[node] = res;
    return res;
}

/// The column of a lazily executed function is passed through aliases as is, so the uses of an alias count instead of the alias.
static size_t countConsumers(const ActionsDAG::Node * node, const ActionsDAGReverseInfo & reverse_info)
{
    size_t res = 0;
    for (const auto * parent : reverse_info.nodes_info[reverse_info.reverse_index.at(node)].parents)
        res += parent->type == ActionsDAG::ActionType::ALIAS ? countConsumers(parent, reverse_info) : 1;
    return res;
}

static bool isLazilyExecuted(const ActionsDAG::Node * node, const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes)
{
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();
    return lazy_executed_nodes.contains(node);
}

static bool hasLazilyExecutedNodesUsedOutside(
    const ActionsDAG::Node * argument,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes,
    const ActionsDAGReverseInfo & reverse_info)
{
    auto get_parents = [&](const ActionsDAG::Node * node) -> const auto &
    {
        return reverse_info.nodes_info[reverse_info.reverse_index.at(node)].parents;
    };

    if (!isLazilyExecuted(argument, lazy_executed_nodes))
        return false;
    if (get_parents(argument).size() != 1)
        return true;

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> part;
    part.insert(argument);
    StackWithMemoryTracking<const ActionsDAG::Node *> nodes;
    nodes.push(argument);
    while (!nodes.empty())
    {
        const auto * node = nodes.top();
        nodes.pop();
        for (const auto * child : node->children)
            if (isLazilyExecuted(child, lazy_executed_nodes) && part.insert(child).second)
                nodes.push(child);
    }

    for (const auto * node : part)
        if (node != argument)
            for (const auto * parent : get_parents(node))
                if (!part.contains(parent))
                    return true;
    return false;
}

static UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> processShortCircuitFunctions(
    const ActionsDAG & actions_dag,
    ShortCircuitFunctionEvaluation short_circuit_function_evaluation,
    bool reorder_arguments,
    std::unordered_map<const ActionsDAG::Node *, size_t> & short_circuit_eager_arguments)
{
    if (short_circuit_function_evaluation == ShortCircuitFunctionEvaluation::DISABLE)
        return {};

    const auto & nodes = actions_dag.getNodes();

    /// Firstly, find all short-circuit functions and get their settings.
    std::unordered_map<const ActionsDAG::Node *, IFunctionBase::ShortCircuitSettings> short_circuit_nodes;
    std::unordered_map<const ActionsDAG::Node *, bool> is_cheap_cache;
    std::unordered_map<const ActionsDAG::Node *, bool> has_order_sensitive_functions_cache;
    for (const auto & node : nodes)
    {
        IFunctionBase::ShortCircuitSettings short_circuit_settings;
        if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->isShortCircuit(short_circuit_settings, node.children.size()) && !node.children.empty())
        {
            /// The argument with disabled lazy execution is executed on all rows. If it is heavy, while another argument
            /// is cheap, and the function allows it, execute the cheap argument on all rows instead, so that the heavy one
            /// is executed lazily, only on the rows that passed the cheap one. Example: `heavy(x) AND y > 0`.
            /// It is safe: the cheap argument is executed on all rows anyway (it is not lazy), and the heavy one is
            /// executed on a subset of the rows it was executed on before.
            /// In the `force_enable` mode all arguments are lazy, so there is no cheap argument that is executed anyway.
            /// The heavy argument must not contain stateful functions, functions with observable side effects (like `sleep`)
            /// or functions that are not deterministic in the scope of the query (like `rand`),
            /// because executing them on fewer rows changes what an observer sees.
            /// For the same reason, the cheap argument is not moved in front of the arguments between the first one
            /// and itself that contain such functions: they would be executed on fewer rows as well.
            /// The arguments after the cheap one are executed on the same rows as before.
            if (reorder_arguments
                && short_circuit_function_evaluation == ShortCircuitFunctionEvaluation::ENABLE
                && short_circuit_settings.arguments_are_commutative
                && short_circuit_settings.arguments_with_disabled_lazy_execution.size() == 1
                && short_circuit_settings.arguments_with_disabled_lazy_execution.contains(0)
                && !isCheapForShortCircuitEvaluation(node.children[0], is_cheap_cache)
                && !hasOrderSensitiveFunctions(node.children[0], has_order_sensitive_functions_cache))
            {
                for (size_t i = 1; i < node.children.size(); ++i)
                {
                    if (isCheapForShortCircuitEvaluation(node.children[i], is_cheap_cache))
                    {
                        short_circuit_settings.arguments_with_disabled_lazy_execution = {i};
                        /// If the function itself is executed lazily, it executes this argument first as well.
                        short_circuit_eager_arguments[&node] = i;
                        break;
                    }

                    if (hasOrderSensitiveFunctions(node.children[i], has_order_sensitive_functions_cache))
                        break;
                }
            }

            short_circuit_nodes[&node] = short_circuit_settings;
        }
    }

    /// If there are no short-circuit functions, no need to do anything.
    if (short_circuit_nodes.empty())
        return {};

    auto reverse_info = getActionsDAGReverseInfo(nodes, actions_dag.getOutputs());

    auto find_lazy_executed_nodes = [&]
    {
        /// For each node we fill LazyExecutionInfo.
        std::unordered_map<const ActionsDAG::Node *, LazyExecutionInfo> lazy_execution_infos;
        for (const auto & node : nodes)
            setLazyExecutionInfo(&node, reverse_info, short_circuit_nodes, lazy_execution_infos);

        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> lazy_executed_nodes;
        for (const auto & [node, settings] : short_circuit_nodes)
        {
            /// `force_enable_lazy_execution` can differ between functions, so the nodes found not lazy executed are not shared.
            UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> not_lazy_executed_nodes;
            /// Recursively find nodes that should be lazy executed.
            findLazyExecutedNodes(
                node->children,
                lazy_execution_infos,
                settings.force_enable_lazy_execution || short_circuit_function_evaluation == ShortCircuitFunctionEvaluation::FORCE_ENABLE,
                lazy_executed_nodes,
                not_lazy_executed_nodes);
        }
        return lazy_executed_nodes;
    };

    auto lazy_executed_nodes = find_lazy_executed_nodes();

    /// A lazily executed node of a reordered argument that is also used outside it is executed again by each use, so such an argument
    /// is executed first again. This only shrinks the lazy set.
    /// A lazily executed function keeps its `short_circuit_eager_arguments` entry: its heavy argument is lazy in either order.
    bool order_restored = false;
    for (const auto & [node, _] : short_circuit_eager_arguments)
    {
        if (hasLazilyExecutedNodesUsedOutside(node->children.front(), lazy_executed_nodes, reverse_info))
        {
            short_circuit_nodes.at(node).arguments_with_disabled_lazy_execution = {0};
            order_restored = true;
        }
    }

    if (order_restored)
        lazy_executed_nodes = find_lazy_executed_nodes();

    return lazy_executed_nodes;
}

/// Can the node be executed on more rows than it is executed on now, with no difference but the time?
/// The nodes that are not executed lazily are executed on all rows already. For a lazily executed node,
/// all functions that are executed lazily must be unable to throw, be stateless, have no observable side effects
/// and be deterministic in the scope of the query.
static bool canBeExecutedOnMoreRows(
    const ActionsDAG::Node * node,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes,
    std::unordered_map<const ActionsDAG::Node *, bool> & cache)
{
    if (auto it = cache.find(node); it != cache.end())
        return it->second;

    bool res = false;
    switch (node->type)
    {
        case ActionsDAG::ActionType::INPUT:
        case ActionsDAG::ActionType::COLUMN:
            res = true;
            break;
        case ActionsDAG::ActionType::ALIAS:
            res = canBeExecutedOnMoreRows(node->children.front(), lazy_executed_nodes, cache);
            break;
        case ActionsDAG::ActionType::FUNCTION:
            if (!lazy_executed_nodes.contains(node))
                res = !node->isArrayJoin();
            else
                res = !node->function_base->isStateful()
                    && !node->function_base->hasObservableSideEffects()
                    && node->function_base->isDeterministicInScopeOfQuery()
                    && !node->function_base->canThrow(getDataTypesWithConstInfoFromNodes(node->children))
                    && std::ranges::all_of(node->children, [&](const auto * child) { return canBeExecutedOnMoreRows(child, lazy_executed_nodes, cache); });
            break;
        default:
            break;
    }

    cache[node] = res;
    return res;
}

/// Can the short-circuit function be executed on any values of its arguments without an exception? `and` and `or` cannot
/// throw (`canThrow`). The functions that select one of their arguments (`if`, `multiIf`, `coalesce`, `ifNull`, `CASE`)
/// do not promise it in general, because they convert the selected arguments to their common type, which can throw
/// (for example, `Decimal` overflow), but when all the arguments and the result are native numbers, they only compare
/// and select numbers (or skip `NULL` literals), and widening a native number to another one cannot throw.
static bool shortCircuitParentAcceptsAnyArgumentValues(const ActionsDAG::Node * parent)
{
    if (!parent->function_base->canThrow(getDataTypesWithConstInfoFromNodes(parent->children)))
        return true;

    static const std::unordered_set<std::string_view> selecting_functions = {"if", "multiIf", "coalesce", "ifNull", "caseWithExpression"};
    if (!selecting_functions.contains(parent->function_base->getName()))
        return false;

    /// A `NULL` literal (`Nullable(Nothing)`) is skipped by `coalesce` and has nothing to convert.
    auto is_native_number = [](const DataTypePtr & type)
    {
        const auto nested = removeNullable(recursiveRemoveLowCardinality(type));
        return isNativeNumber(nested) || isNothing(nested);
    };
    return is_native_number(parent->result_type)
        && std::ranges::all_of(parent->children, [&](const auto * child) { return is_native_number(child->result_type); });
}

/// Does a short-circuit function that takes the node as an argument (directly or through aliases) forbid switching the
/// node to eager execution? The short-circuit function then sees all the rows of the argument, so:
/// - It must not throw for any values of its arguments (see `shortCircuitParentAcceptsAnyArgumentValues`). With the lazy
///   execution, it sees valid default values instead of the values of the rows that the short circuit excludes; executed
///   eagerly, the argument provides the real values of these rows, and, for example, the conversion of the branches of
///   `if` to their common type can throw on them (`Decimal` overflow).
/// - It executes its eager arguments first, so the lazy arguments preceding the node would be executed only on the rows
///   that passed the node, although they precede it in the query: a stateful or non-deterministic one would see other
///   rows, and a throwing one could skip the row it throws on. So all of them must be executable on another set of rows
///   with no difference but the time (`canBeExecutedOnMoreRows`, the property of the arguments that
///   `orderArgumentsByStatistics` may move). The arguments that follow the node are executed on the same rows either
///   way: those passed by all preceding arguments.
/// The answer for a parent does not depend on the argument, except for its position, so it is computed once per parent
/// (`ShortCircuitParentEagerExecutionInfo`): otherwise, checking every argument of a wide `and` or `or` would rescan the
/// preceding arguments and the planning would be quadratic.
struct ShortCircuitParentEagerExecutionInfo
{
    /// Is the parent not a short-circuit function, or does it accept any values of its arguments?
    bool accepts_any_argument_values = true;
    /// The arguments up to and including the first one that cannot be executed on more rows (all of them if there is none).
    /// An argument can be switched to eager execution if its first occurrence is among them.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> arguments_up_to_first_unsafe;
};

using ShortCircuitParentEagerExecutionCache = std::unordered_map<const ActionsDAG::Node *, ShortCircuitParentEagerExecutionInfo>;

static bool shortCircuitParentForbidsEagerExecution(
    const ActionsDAG::Node * node,
    const ActionsDAGReverseInfo & reverse_info,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes,
    std::unordered_map<const ActionsDAG::Node *, bool> & can_be_executed_on_more_rows_cache,
    ShortCircuitParentEagerExecutionCache & short_circuit_parent_cache)
{
    for (const auto * parent : reverse_info.nodes_info[reverse_info.reverse_index.at(node)].parents)
    {
        if (parent->type == ActionsDAG::ActionType::ALIAS)
        {
            if (shortCircuitParentForbidsEagerExecution(
                    parent, reverse_info, lazy_executed_nodes, can_be_executed_on_more_rows_cache, short_circuit_parent_cache))
                return true;
            continue;
        }

        IFunctionBase::ShortCircuitSettings short_circuit_settings;
        if (parent->type != ActionsDAG::ActionType::FUNCTION
            || !parent->function_base->isShortCircuit(short_circuit_settings, parent->children.size()))
            continue;

        auto [it, inserted] = short_circuit_parent_cache.try_emplace(parent);
        auto & info = it->second;
        if (inserted)
        {
            info.accepts_any_argument_values = shortCircuitParentAcceptsAnyArgumentValues(parent);
            if (info.accepts_any_argument_values)
            {
                for (const auto * argument : parent->children)
                {
                    info.arguments_up_to_first_unsafe.insert(argument);
                    if (!canBeExecutedOnMoreRows(argument, lazy_executed_nodes, can_be_executed_on_more_rows_cache))
                        break;
                }
            }
        }

        if (!info.accepts_any_argument_values || !info.arguments_up_to_first_unsafe.contains(node))
            return true;
    }
    return false;
}

/** Find the lazily executed arguments of short-circuit functions with commutative arguments (`and`, `or`) that can be
  * executed before the arguments that precede them. Such an argument is executed on more rows than in the original
  * order, so it is allowed only if this changes nothing but the time, see `canBeExecutedOnMoreRows`.
  * The other lazy arguments, for example `intDiv(1, x)` in `x != 0 AND intDiv(1, x) > 0`, keep all the arguments that
  * precede them in front of them.
  * The function chooses the order of these arguments by the statistics collected during the execution,
  * see `ShortCircuitArgumentStatistics`.
  */
static UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> findReorderableShortCircuitArguments(
    const ActionsDAG & actions_dag, const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> res;
    std::unordered_map<const ActionsDAG::Node *, bool> cache;

    for (const auto & node : actions_dag.getNodes())
    {
        IFunctionBase::ShortCircuitSettings short_circuit_settings;
        if (node.type != ActionsDAG::ActionType::FUNCTION
            || !node.function_base->isShortCircuit(short_circuit_settings, node.children.size())
            || !short_circuit_settings.arguments_are_commutative)
            continue;

        for (const auto * child : node.children)
        {
            /// The column of a lazily executed function is passed through aliases as is.
            while (child->type == ActionsDAG::ActionType::ALIAS)
                child = child->children.front();

            if (lazy_executed_nodes.contains(child) && canBeExecutedOnMoreRows(child, lazy_executed_nodes, cache))
                res.insert(child);
        }
    }

    return res;
}

UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> ExpressionActions::findLazyExecutedNodesThatCannotBeExecutedOnMoreRows(
    const ActionsDAG & actions_dag, const ExpressionActionsSettings & settings)
{
    std::unordered_map<const ActionsDAG::Node *, size_t> short_circuit_eager_arguments;
    auto lazy_executed_nodes = processShortCircuitFunctions(
        actions_dag,
        settings.short_circuit_function_evaluation,
        settings.short_circuit_function_evaluation_reorder_arguments,
        short_circuit_eager_arguments);

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> res;
    if (lazy_executed_nodes.empty())
        return res;

    std::unordered_map<const ActionsDAG::Node *, bool> cache;
    for (const auto & node : actions_dag.getNodes())
    {
        /// The column of a lazily executed function is passed through aliases as is.
        const auto * function = &node;
        while (function->type == ActionsDAG::ActionType::ALIAS)
            function = function->children.front();

        if (lazy_executed_nodes.contains(function) && !canBeExecutedOnMoreRows(function, lazy_executed_nodes, cache))
            res.insert(&node);
    }

    return res;
}

void ExpressionActions::linearizeActions(
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & reorderable_short_circuit_arguments,
    const std::unordered_map<const ActionsDAG::Node *, size_t> & short_circuit_eager_arguments)
{
    /// This function does the topological sort on DAG and fills all the fields of ExpressionActions.
    /// Algorithm traverses DAG starting from nodes without children.
    /// For every node we support the number of created children, and if all children are created, put node into queue.
    struct Data
    {
        const Node * node = nullptr;
        size_t num_created_children = 0;
        ssize_t position = -1;
        size_t num_created_parents = 0;
    };

    const auto & nodes = getNodes();
    const auto & outputs = actions_dag.getOutputs();
    const auto & inputs = actions_dag.getInputs();

    auto reverse_info = getActionsDAGReverseInfo(nodes, outputs);
    std::vector<Data> data;
    for (const auto & node : nodes)
        data.push_back({.node = &node});

    std::unordered_map<const Node *, bool> has_order_sensitive_functions_cache;
    std::unordered_map<const Node *, bool> can_be_executed_on_more_rows_cache;
    ShortCircuitParentEagerExecutionCache short_circuit_parent_cache;

    /// There are independent queues for arrayJoin and other actions.
    /// We delay creation of arrayJoin as long as we can, so that they will be executed closer to end.
    std::queue<const Node *> ready_nodes;
    std::queue<const Node *> ready_array_joins;

    for (const auto & node : nodes)
    {
        if (node.children.empty())
            ready_nodes.emplace(&node);
    }

    /// Every argument will have fixed position in columns list.
    /// If argument is removed, it's position may be reused by other action.
    std::stack<size_t> free_positions;
    std::unordered_map<const Node *, size_t> node_to_action_pos;

    while (!ready_nodes.empty() || !ready_array_joins.empty())
    {
        auto & stack = ready_nodes.empty() ? ready_array_joins : ready_nodes;
        const Node * node = stack.front();
        stack.pop();

        auto cur_index = reverse_info.reverse_index[node];
        auto & cur = data[cur_index];
        auto & cur_info = reverse_info.nodes_info[cur_index];

        /// Select position for action result.
        size_t free_position = num_columns;
        if (free_positions.empty())
            ++num_columns;
        else
        {
            free_position = free_positions.top();
            free_positions.pop();
        }

        cur.position = free_position;

        ExpressionActions::Arguments arguments;
        arguments.reserve(cur.node->children.size());
        for (const auto * child : cur.node->children)
        {
            auto arg_index = reverse_info.reverse_index[child];
            auto & arg = data[arg_index];
            auto arg_info = reverse_info.nodes_info[arg_index];

            if (arg.position < 0)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Argument was not calculated for {}", child->result_name);

            ++arg.num_created_parents;

            ExpressionActions::Argument argument;
            argument.pos = arg.position;
            argument.needed_later = arg_info.used_in_result || arg.num_created_parents != arg_info.parents.size();
            argument.actions_pos = node_to_action_pos.at(arg.node);

            if (!argument.needed_later)
                free_positions.push(argument.pos);

            arguments.emplace_back(argument);
        }

        UnorderedMapWithMemoryTracking<size_t, size_t> arguments_per_position;
        for (const auto & argument : arguments)
            ++arguments_per_position[argument.pos];
        for (auto & argument : arguments)
            argument.unique_in_action = arguments_per_position[argument.pos] == 1;

        if (node->type == ActionsDAG::ActionType::INPUT)
        {
            /// Argument for input is special. It contains the position from required columns.
            ExpressionActions::Argument argument;
            argument.needed_later = !cur_info.parents.empty();
            arguments.emplace_back(argument);
        }

        node_to_action_pos[node] = actions.size();
        auto & action = actions.emplace_back(Action{node, arguments, free_position, lazy_executed_nodes.contains(node), false, {}});
        /// `can_be_executed_eagerly` is only used by AdaptiveExpressionActions, so do not pay for it when the adaptive mode
        /// is disabled. The cache is shared by all nodes, so every node is checked once, even if it is shared by many parents.
        action.can_be_executed_eagerly = settings.enable_adaptive_short_circuit_lazy_execution
            && canBeExecutedOnMoreRows(node, lazy_executed_nodes, can_be_executed_on_more_rows_cache)
            && !(action.is_lazy_executed
                 && shortCircuitParentForbidsEagerExecution(
                     node, reverse_info, lazy_executed_nodes, can_be_executed_on_more_rows_cache, short_circuit_parent_cache));
        if (reorderable_short_circuit_arguments.contains(node))
            action.short_circuit_argument_statistics = std::make_shared<ShortCircuitArgumentStatistics>();
        if (auto it = short_circuit_eager_arguments.find(node); it != short_circuit_eager_arguments.end())
            action.short_circuit_eager_argument = it->second;
        /// A shared node is executed once for all its consumers, which must not change its values or side effects.
        if (action.is_lazy_executed && countConsumers(node, reverse_info) >= 2
            && !hasOrderSensitiveFunctions(node, has_order_sensitive_functions_cache))
            action.is_shared_lazy_executed = true;

        for (const auto & parent : cur_info.parents)
        {
            auto & parent_data = data[reverse_info.reverse_index[parent]];
            ++parent_data.num_created_children;

            if (parent_data.num_created_children == parent->children.size())
            {
                auto & push_stack = parent->type == ActionsDAG::ActionType::ARRAY_JOIN ? ready_array_joins : ready_nodes;
                push_stack.push(parent);
            }
        }
    }

    result_positions.reserve(outputs.size());

    for (const auto & node : outputs)
    {
        auto pos = data[reverse_info.reverse_index[node]].position;

        if (pos < 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Action for {} was not calculated", node->result_name);

        result_positions.push_back(pos);

        ColumnWithTypeAndName col{node->column, node->result_type, node->result_name};
        sample_block.insert(std::move(col));
    }

    result_position_is_last_use.resize(result_positions.size());
    UnorderedSetWithMemoryTracking<size_t> used_later;
    for (size_t i = result_positions.size(); i > 0; --i)
        result_position_is_last_use[i - 1] = used_later.insert(result_positions[i - 1]).second;

    for (const auto * input : inputs)
    {
        const auto & cur = data[reverse_info.reverse_index[input]];
        auto pos = required_columns.size();
        actions[cur.position].arguments.front().pos = pos;
        required_columns.push_back({input->result_name, input->result_type});
        input_positions[input->result_name].emplace_back(pos);
    }

    for (size_t i = 0; i < actions.size(); ++i)
        for (const auto & argument : actions[i].arguments)
            actions[argument.actions_pos].parents_actions_pos.push_back(i);

    /// An action can be used more than once by the same parent. Keep only one edge here, because adaptive
    /// profiling propagates an eagerly executed descendant's cost to every ancestor.
    for (auto & action : actions)
    {
        auto & parents = action.parents_actions_pos;
        std::sort(parents.begin(), parents.end());
        parents.erase(std::unique(parents.begin(), parents.end()), parents.end());
    }
}


static WriteBuffer & operator << (WriteBuffer & out, const ExpressionActions::Argument & argument)
{
    return out << (argument.needed_later ? ": " : ":: ") << argument.pos;
}

std::string ExpressionActions::Action::toString() const
{
    WriteBufferFromOwnString out;

    auto display_preview = [&](std::string_view name)
    {
        static constexpr size_t max_length_to_display = 100;
        if (name.size() <= max_length_to_display)
        {
            out << name;
            return;
        }
        /// Masked before it is cut: the masking of the whole message does not find a cut secret.
        String masked(name);
        maskMessageText(masked);
        std::string_view shown = masked;
        if (shown.size() <= max_length_to_display)
            out << shown;
        else
            out << shown.substr(0, max_length_to_display) << "...";
        /// Note: it will cut UTF-8 strings incorrectly, but it's acceptable here.
    };

    switch (node->type)
    {
        case ActionsDAG::ActionType::COLUMN:
            out << "COLUMN ";

            if (!node->column)
                out << "(no column)";
            else
                display_preview(node->column->getName());
            break;

        case ActionsDAG::ActionType::ALIAS:
            out << "ALIAS " << node->children.front()->result_name << " " << arguments.front();
            break;

        case ActionsDAG::ActionType::FUNCTION:
            out << "FUNCTION ";
            if (node->is_function_compiled)
                out << "[compiled] ";

            if (node->function_base)
                out << node->function_base->getName();
            else
                out << "(no function)";

            out << "(";
            for (size_t i = 0; i < node->children.size(); ++i)
            {
                if (i)
                    out << ", ";
                display_preview(node->children[i]->result_name);
                out << " " << arguments[i];
            }
            out << ")";
            break;

        case ActionsDAG::ActionType::ARRAY_JOIN:
            out << "ARRAY JOIN ";
            display_preview(node->children.front()->result_name);
            out << " " << arguments.front();
            break;

        case ActionsDAG::ActionType::INPUT:
            out << "INPUT " << arguments.front();
            break;

        case ActionsDAG::ActionType::PLACEHOLDER:
            out << "PLACEHOLDER ";
            display_preview(node->result_name);
            break;

    }

    out << " -> ";
    display_preview(node->result_name);
    out << " " << (node->result_type ? node->result_type->getName() : "(no type)") << " : " << result_position;
    return out.str();
}

JSONBuilder::ItemPtr ExpressionActions::Action::toTree() const
{
    auto map = std::make_unique<JSONBuilder::JSONMap>();

    if (node)
        node->toTree(*map);

    auto args = std::make_unique<JSONBuilder::JSONArray>();
    auto dropped_args = std::make_unique<JSONBuilder::JSONArray>();
    for (auto arg : arguments)
    {
        args->add(arg.pos);
        if (!arg.needed_later)
            dropped_args->add(arg.pos);
    }

    map->add("Arguments", std::move(args));
    map->add("Removed Arguments", std::move(dropped_args));
    map->add("Result", result_position);

    return map;
}

void ExpressionActions::checkLimits(const ColumnsWithTypeAndName & columns) const
{
    if (settings.max_temporary_non_const_columns)
    {
        size_t non_const_columns = 0;
        for (const auto & column : columns)
            if (column.column && !isColumnConst(*column.column))
                ++non_const_columns;

        if (non_const_columns > settings.max_temporary_non_const_columns)
        {
            WriteBufferFromOwnString list_of_non_const_columns;
            for (const auto & column : columns)
                if (column.column && !isColumnConst(*column.column))
                    list_of_non_const_columns << "\n" << column.name;

            throw Exception(ErrorCodes::TOO_MANY_TEMPORARY_NON_CONST_COLUMNS,
                "Too many temporary non-const columns:{}. Maximum: {}",
                list_of_non_const_columns.str(), settings.max_temporary_non_const_columns);
        }
    }
}

static void replicateColumns(ColumnsWithTypeAndName & columns, IColumn::OffsetsView offsets)
{
    for (auto & column : columns)
        if (column.column)
            column.column = column.column->replicate(offsets);
}

static void replicateColumnsLazily(ColumnsWithTypeAndName & columns, IColumn::OffsetsView offsets, const ColumnPtr & indexes)
{
    for (auto & column : columns)
    {
        if (column.column)
        {
            if (isLazyReplicationUseful(column.column))
                column.column = ColumnReplicated::create(column.column, indexes);
            else
                column.column = column.column->replicate(offsets);
        }
    }
}


ColumnPtr ExpressionActions::executeFunction(
    size_t action_index,
    ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    size_t num_rows,
    bool dry_run) const
{
    return actions[action_index].node->function->execute(arguments, result_type, num_rows, dry_run);
}

void ExpressionActions::executeAction(
    size_t action_index, ExecutionContext & execution_context, bool dry_run, bool allow_duplicates_in_input) const
{
    const auto & action = actions[action_index];
    const bool enable_lazy_columns_replication = settings.enable_lazy_columns_replication;
    auto & inputs = execution_context.inputs;
    auto & columns = execution_context.columns;
    auto & num_rows = execution_context.num_rows;

    switch (action.node->type)
    {
        case ActionsDAG::ActionType::FUNCTION:
        {
            auto & res_column = columns[action.result_position];
            if (res_column.type || res_column.column)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Result column is not empty");

            res_column.type = action.node->result_type;
            res_column.name = action.node->result_name;

            if (action.node->column)
            {
                /// Do not execute function if it's result is already known.
                res_column.column = action.node->column->cloneResized(num_rows);
                /// But still need to remove unused arguments.
                for (const auto & argument : action.arguments)
                {
                    if (!argument.needed_later)
                        columns[argument.pos] = {};
                }
                break;
            }

            /// A column that is needed later is moved to the arguments and back after the function is executed, unless
            /// the arguments are kept by a lazy `ColumnFunction` or the column is passed to the function more than once.
            auto is_borrowed = [&](const ExpressionActions::Argument & argument)
            {
                return argument.needed_later && argument.unique_in_action && !action.is_lazy_executed;
            };

            ColumnsWithTypeAndName arguments(action.arguments.size());
            for (size_t i = 0; i < arguments.size(); ++i)
            {
                if (!action.arguments[i].needed_later || is_borrowed(action.arguments[i]))
                    arguments[i] = std::move(columns[action.arguments[i].pos]);
                else
                    arguments[i] = columns[action.arguments[i].pos];
            }

            if (has_execution_hooks ? shouldExecuteLazily(action_index) : action.is_lazy_executed)
            {
                if (has_execution_hooks)
                    onLazyExecution(action_index, num_rows, dry_run);
                res_column.column = ColumnFunction::create(
                    num_rows,
                    action.node->function_base,
                    std::move(arguments),
                    /*is_short_circuit_argument_=*/ true,
                    action.node->is_function_compiled,
                    /*recursively_convert_result_to_full_column_if_low_cardinality_=*/ false,
                    /*allow_lazy_replicated_captures_=*/ false,
                    action.short_circuit_argument_statistics,
                    action.short_circuit_eager_argument,
                    action.is_shared_lazy_executed ? action.node : nullptr);
            }
            else
            {
                ProfileEvents::increment(ProfileEvents::FunctionExecute);
                if (action.node->is_function_compiled)
                    ProfileEvents::increment(ProfileEvents::CompiledFunctionExecute);

                if (has_execution_hooks)
                    res_column.column = executeFunction(action_index, arguments, res_column.type, num_rows, dry_run);
                else
                    res_column.column = action.node->function->execute(arguments, res_column.type, num_rows, dry_run);
                if (!columnMatchesType(*res_column.column, *res_column.type))
                {
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Unexpected return type from {}. Expected {}. Got {}. Action:\n{},\ninput block structure:{}",
                        action.node->function->getName(),
                        res_column.type->getName(),
                        res_column.column->getName(),
                        action.toString(),
                        Block(arguments).dumpStructure());
                }

                for (size_t i = 0; i < arguments.size(); ++i)
                {
                    if (is_borrowed(action.arguments[i]))
                        columns[action.arguments[i].pos] = std::move(arguments[i]);
                }
            }
            break;
        }

        case ActionsDAG::ActionType::ARRAY_JOIN:
        {
            size_t array_join_key_pos = action.arguments.front().pos;
            auto array_join_key = columns[array_join_key_pos];

            /// Remove array join argument in advance if it is not needed.
            if (!action.arguments.front().needed_later)
                columns[array_join_key_pos] = {};

            array_join_key.column = array_join_key.column->convertToFullColumnIfConst()->convertToFullColumnIfReplicated();

            const auto * array = getArrayJoinColumnRawPtr(array_join_key.column);
            if (!array)
                throw Exception(ErrorCodes::TYPE_MISMATCH, "ARRAY JOIN of not array nor map: {}", action.node->result_name);

            if (enable_lazy_columns_replication)
            {
                ColumnPtr indexes = convertOffsetsToIndexes(array->getOffsets());
                replicateColumnsLazily(columns, array->getOffsets(), indexes);
                replicateColumnsLazily(inputs, array->getOffsets(), indexes);
            }
            else
            {
                replicateColumns(columns, array->getOffsets());
                replicateColumns(inputs, array->getOffsets());
            }

            auto & res_column = columns[action.result_position];

            res_column.column = array->getDataPtr();
            res_column.type = getArrayJoinDataType(array_join_key.type)->getNestedType();
            res_column.name = action.node->result_name;

            num_rows = res_column.column->size();
            break;
        }

        case ActionsDAG::ActionType::COLUMN:
        {
            auto & res_column = columns[action.result_position];
            res_column.column = action.node->column->cloneResized(num_rows);
            res_column.type = action.node->result_type;
            res_column.name = action.node->result_name;
            break;
        }

        case ActionsDAG::ActionType::ALIAS:
        {
            const auto & arg = action.arguments.front();
            if (action.result_position != arg.pos)
            {
                columns[action.result_position].column = columns[arg.pos].column;
                columns[action.result_position].type = columns[arg.pos].type;

                if (!arg.needed_later)
                    columns[arg.pos] = {};
            }

            columns[action.result_position].name = action.node->result_name;

            break;
        }

        case ActionsDAG::ActionType::INPUT:
        {
            auto pos = execution_context.inputs_pos[action.arguments.front().pos];
            if (pos < 0)
            {
                /// Here we allow to skip input if it is not in block (in case it is not needed).
                /// It may be unusual, but some code depend on such behaviour.
                if (action.arguments.front().needed_later)
                    throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
                                    "Not found column {} in block",
                                    action.node->result_name);
            }
            else
            {
                if (allow_duplicates_in_input)
                    columns[action.result_position] = inputs[pos];
                else
                    columns[action.result_position] = std::move(inputs[pos]);
            }

            break;
        }

        case ActionsDAG::ActionType::PLACEHOLDER:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to execute PLACEHOLDER action");
        }
    }
}

static thread_local bool query_cancellation_check_enabled = false;

void ExpressionActions::checkQueryCancellationIfRequested()
{
    if (query_cancellation_check_enabled)
        CurrentThread::checkIfNotCancelled();
}

void ExpressionActions::execute(
    Block & block,
    size_t & num_rows,
    bool dry_run,
    bool allow_duplicates_in_input,
    const std::atomic<bool> * is_cancelled,
    bool check_query_cancellation) const
{
    /// Lambda bodies are executed by nested `execute` calls, so the check has to reach them too.
    const bool reset_query_cancellation_check = check_query_cancellation && !query_cancellation_check_enabled;
    if (reset_query_cancellation_check)
        query_cancellation_check_enabled = true;
    SCOPE_EXIT({ if (reset_query_cancellation_check) query_cancellation_check_enabled = false; });

    /// Row-multiplying actions (`ARRAY JOIN`) change `execution_context.num_rows` in place, so the final
    /// value is not the size of the block the actions were executed on. Remember the input size for profiling.
    const size_t input_num_rows = num_rows;

    ExecutionContext execution_context
    {
        .inputs = block.data,
        .num_rows = num_rows,
    };

    execution_context.inputs_pos.assign(required_columns.size(), -1);

    for (size_t pos = 0; pos < block.columns(); ++pos)
    {
        const auto & col = block.getByPosition(pos);
        auto it = input_positions.find(col.name);
        if (it != input_positions.end())
        {
            for (auto input_pos : it->second)
            {
                if (execution_context.inputs_pos[input_pos] < 0)
                {
                    execution_context.inputs_pos[input_pos] = pos;
                    if (!allow_duplicates_in_input)
                        break;
                }
            }
        }
    }

    execution_context.columns.resize(num_columns);

    for (size_t action_index = 0; action_index < actions.size(); ++action_index)
    {
        try
        {
            executeAction(action_index, execution_context, dry_run, allow_duplicates_in_input);
            checkLimits(execution_context.columns);
        }
        catch (Exception & e)
        {
            e.addMessage(fmt::format("while executing '{}'", actions[action_index].toString()));
            throw;
        }

        checkQueryCancellationIfRequested();

        if (is_cancelled && is_cancelled->load(std::memory_order_acquire))
        {
            /// Return an empty block with the names and types of result columns
            block = sample_block.cloneWithColumns(sample_block.cloneEmptyColumns());
            num_rows = 0;
            return;
        }
    }

    Block res;
    res.reserve(result_positions.size() + block.columns());

    /// `result_positions` may reference the same column position more than once (e.g. when an output node is
    /// requested twice), so the column is moved only at its last use.
    for (size_t i = 0; i < result_positions.size(); ++i)
    {
        auto & column = execution_context.columns[result_positions[i]];
        if (!column.column)
            continue;
        if (result_position_is_last_use[i])
            res.insert(std::move(column));
        else
            res.insert(column);
    }

    /// Carry through the input columns that were not consumed as action inputs.
    /// `project_inputs`/`allow_duplicates_in_input` drop all inputs; otherwise keep the ones whose
    /// block position was not bound to a required input (i.e. is not present in `inputs_pos`).
    ///
    /// Previously the consumed inputs were removed with `Block::erase` one by one. Each such erase is
    /// O(columns) (a vector shift plus a full rescan of `index_by_name` to fix up positions), so the
    /// loop was O(columns^2) overall — pathological for very wide inputs, e.g. the hundreds of QBit
    /// bit-plane sub-columns fed into a single `*DistanceTransposed` call. Build the surviving columns
    /// in a single pass instead, without ever mutating `block`'s name index.
    if (!project_inputs && !allow_duplicates_in_input)
    {
        std::vector<bool> consumed(block.columns(), false);
        for (auto input : execution_context.inputs_pos)
            if (input >= 0)
                consumed[input] = true;

        size_t pos = 0;
        for (auto && item : block)
        {
            if (!consumed[pos])
                res.insert(std::move(item));
            ++pos;
        }
    }

    block.swap(res);

    num_rows = execution_context.num_rows;
    if (has_execution_hooks)
        finalizeBlockExecution(input_num_rows, dry_run);
}

VectorWithMemoryTracking<ssize_t> ExpressionActions::getInputPositions(const Block & header) const
{
    VectorWithMemoryTracking<ssize_t> inputs_pos(required_columns.size(), -1);

    for (size_t pos = 0; pos < header.columns(); ++pos)
    {
        auto it = input_positions.find(header.getByPosition(pos).name);
        if (it != input_positions.end())
        {
            for (auto input_pos : it->second)
            {
                if (inputs_pos[input_pos] < 0)
                {
                    inputs_pos[input_pos] = pos;
                    break;
                }
            }
        }
    }

    return inputs_pos;
}

VectorWithMemoryTracking<ssize_t> ExpressionActions::getInputPositions(
    const Block & header, const ActionsDAG::InputPositions & bound_positions) const
{
    /// `required_columns` are the inputs of the DAG, in their order.
    if (bound_positions.size() != required_columns.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "There are {} positions for the {} inputs of the expression", bound_positions.size(), required_columns.size());

    /// The execution moves a column to the input that reads it, so two inputs cannot read one column.
    VectorWithMemoryTracking<bool> is_read(header.columns(), false);
    VectorWithMemoryTracking<ssize_t> inputs_pos;
    inputs_pos.reserve(bound_positions.size());
    auto required_column = required_columns.begin();
    for (const auto & position : bound_positions)
    {
        if (position)
        {
            if (*position >= header.columns() || is_read[*position])
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Input {} of the expression cannot read position {} of the header [{}]",
                    required_column->name, *position, header.dumpNames());
            is_read[*position] = true;
        }

        inputs_pos.push_back(position ? static_cast<ssize_t>(*position) : -1);
        ++required_column;
    }

    return inputs_pos;
}

Columns ExpressionActions::executeOnColumns(
    Columns columns,
    const Block & header,
    const VectorWithMemoryTracking<ssize_t> & input_positions_for_header,
    size_t & num_rows,
    bool dry_run,
    const std::atomic<bool> * is_cancelled) const
{
    /// The chunk must match the fixed input header positionally. The block-based path validated this
    /// implicitly via `Block::cloneWithColumns`; keep the same guard here, because both `header.getByPosition`
    /// and the cached `input_positions_for_header` index the inputs by position without bounds checks.
    if (columns.size() != header.columns())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot execute expression on columns positionally: the input header [{}] has {} columns, "
            "but {} columns were given",
            header.dumpStructure(), header.columns(), columns.size());

    /// Build the inputs positionally from the fixed header; no `Block` (and hence no name index) is created.
    ColumnsWithTypeAndName inputs;
    inputs.reserve(columns.size());
    for (size_t i = 0; i < columns.size(); ++i)
    {
        const auto & structure = header.getByPosition(i);
        inputs.emplace_back(std::move(columns[i]), structure.type, structure.name);
    }

    /// See the note in the `Block`-based `execute` above: keep the pre-`ARRAY JOIN` size for profiling.
    const size_t input_num_rows = num_rows;

    ExecutionContext execution_context
    {
        .inputs = inputs,
        .num_rows = num_rows,
    };
    /// Fixed header => the input mapping is the same for every chunk and is precomputed by the caller.
    execution_context.inputs_pos = input_positions_for_header;
    execution_context.columns.resize(num_columns);

    for (size_t action_index = 0; action_index < actions.size(); ++action_index)
    {
        try
        {
            executeAction(action_index, execution_context, dry_run, /*allow_duplicates_in_input=*/false);
            checkLimits(execution_context.columns);
        }
        catch (Exception & e)
        {
            e.addMessage(fmt::format("while executing '{}'", actions[action_index].toString()));
            throw;
        }

        if (is_cancelled && is_cancelled->load(std::memory_order_acquire))
        {
            num_rows = 0;
            auto empty = sample_block.cloneEmptyColumns();
            return Columns(std::make_move_iterator(empty.begin()), std::make_move_iterator(empty.end()));
        }
    }

    Columns res;
    res.reserve(result_positions.size() + inputs.size());

    /// Result columns first, in `sample_block`/`result_positions` order (a position may repeat, so the column is
    /// moved only at its last use).
    for (size_t i = 0; i < result_positions.size(); ++i)
    {
        auto & column = execution_context.columns[result_positions[i]].column;
        if (!column)
            continue;
        if (result_position_is_last_use[i])
            res.push_back(std::move(column));
        else
            res.push_back(column);
    }

    /// Then the input columns that were not consumed as action inputs (unless the inputs are projected away).
    if (!project_inputs)
    {
        std::vector<bool> consumed(inputs.size(), false);
        for (auto input : execution_context.inputs_pos)
            if (input >= 0)
                consumed[input] = true;

        for (size_t i = 0; i < inputs.size(); ++i)
            if (!consumed[i])
                res.push_back(inputs[i].column);
    }

    num_rows = execution_context.num_rows;
    if (has_execution_hooks)
        finalizeBlockExecution(input_num_rows, dry_run);
    return res;
}

void ExpressionActions::execute(
    Block & block, bool dry_run, bool allow_duplicates_in_input, const std::atomic<bool> * is_cancelled, bool check_query_cancellation) const
{
    size_t num_rows = block.rows();

    execute(block, num_rows, dry_run, allow_duplicates_in_input, is_cancelled, check_query_cancellation);

    if (block.empty())
        block.insert({DataTypeUInt8().createColumnConst(num_rows, 0), make_intrusive<DataTypeUInt8>(), "_dummy"});
}

Names ExpressionActions::getRequiredColumns() const
{
    Names names;
    for (const auto & input : required_columns)
        names.push_back(input.name);
    return names;
}

bool ExpressionActions::hasArrayJoin() const
{
    return getActionsDAG().hasArrayJoin();
}

void ExpressionActions::assertDeterministic() const
{
    getActionsDAG().assertDeterministic();
}


NameAndTypePair ExpressionActions::getSmallestColumn(const NamesAndTypesList & columns, bool skip_subcolumns)
{
    std::optional<size_t> min_size;
    NameAndTypePair result;

    for (const auto & column : columns)
    {
        /// Skip .sizeX and similar meta information for storage column lists.
        /// For subquery projections, all entries are valid query-level outputs,
        /// so skip_subcolumns should be false.
        if (skip_subcolumns && column.isSubcolumn())
            continue;

        /// @todo resolve evil constant
        size_t size = column.type->haveMaximumSizeOfValue() ? column.type->getMaximumSizeOfValueInMemory() : 100;

        if (!min_size || size < *min_size)
        {
            min_size = size;
            result = column;
        }
    }

    if (!min_size)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No available columns");

    return result;
}

NameAndTypePair ExpressionActions::getCheapestColumnToRead(
    const NamesAndTypesList & columns, const std::unordered_map<std::string, ColumnSize> & column_sizes, bool skip_subcolumns)
{
    std::optional<std::tuple<size_t, size_t, size_t>> min_cost;
    NameAndTypePair result;

    for (const auto & column : columns)
    {
        auto it = column_sizes.find(column.name);
        if (it == column_sizes.end())
            continue;

        size_t type_size = column.type->haveMaximumSizeOfValue() ? column.type->getMaximumSizeOfValueInMemory() : 100;
        std::tuple<size_t, size_t, size_t> cost{it->second.data_compressed, type_size, it->second.data_uncompressed};

        if (!min_cost || cost < *min_cost)
        {
            min_cost = cost;
            result = column;
        }
    }

    if (!min_cost)
        return getSmallestColumn(columns, skip_subcolumns);

    return result;
}

std::string ExpressionActions::dumpActions() const
{
    WriteBufferFromOwnString ss;

    ss << "input:\n";
    for (const auto & input_column : required_columns)
        ss << input_column.name << " " << input_column.type->getName() << "\n";

    ss << "\nactions:\n";
    for (const auto & action : actions)
        ss << action.toString() << '\n';

    ss << "\noutput:\n";
    NamesAndTypesList output_columns = sample_block.getNamesAndTypesList();
    for (const auto & output_column : output_columns)
        ss << output_column.name << " " << output_column.type->getName() << "\n";

    ss << "\noutput positions:";
    for (auto pos : result_positions)
        ss << " " << pos;
    ss << "\n";

    return ss.str();
}

void ExpressionActions::describeActions(WriteBuffer & out, std::string_view prefix) const
{
    bool first = true;

    for (const auto & action : actions)
    {
        out << prefix << (first ? "Actions: " : "         ");
        out << action.toString() << '\n';
        first = false;
    }

    out << prefix << "Positions:";
    for (const auto & pos : result_positions)
        out << ' ' << pos;
    out << '\n';
}

JSONBuilder::ItemPtr ExpressionActions::toTree() const
{
    auto inputs_array = std::make_unique<JSONBuilder::JSONArray>();

    for (const auto & input_column : required_columns)
    {
        auto map = std::make_unique<JSONBuilder::JSONMap>();
        map->add("Name", input_column.name);
        if (input_column.type)
            map->add("Type", input_column.type->getName());

        inputs_array->add(std::move(map));
    }

    auto outputs_array = std::make_unique<JSONBuilder::JSONArray>();

    for (const auto & output_column : sample_block)
    {
        auto map = std::make_unique<JSONBuilder::JSONMap>();
        map->add("Name", output_column.name);
        if (output_column.type)
            map->add("Type", output_column.type->getName());

        outputs_array->add(std::move(map));
    }

    auto actions_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & action : actions)
        actions_array->add(action.toTree());

    auto positions_array = std::make_unique<JSONBuilder::JSONArray>();
    for (auto pos : result_positions)
        positions_array->add(pos);

    auto map = std::make_unique<JSONBuilder::JSONMap>();
    map->add("Inputs", std::move(inputs_array));
    map->add("Actions", std::move(actions_array));
    map->add("Outputs", std::move(outputs_array));
    map->add("Positions", std::move(positions_array));

    return map;
}


ExpressionActionsPtr ExpressionActions::create(
    ActionsDAG actions_dag_,
    const ExpressionActionsSettings & settings_,
    bool project_inputs_,
    std::shared_ptr<const ActionsDAG> * uncompiled_actions_dag)
{
    ExpressionActions actions(std::move(actions_dag_), settings_, project_inputs_, uncompiled_actions_dag);
    /// `can_be_executed_eagerly` is computed only when the adaptive mode is enabled, so this is false otherwise. Without such
    /// an action the adaptive instance can never change the schedule, and profiling the functions would be a pure loss.
    if (actions.hasSwitchableLazyActions())
        return std::make_shared<AdaptiveExpressionActions>(std::move(actions));

    return std::make_shared<ExpressionActions>(std::move(actions));
}

bool ExpressionActions::hasSwitchableLazyActions() const
{
    return std::ranges::any_of(actions, [](const Action & action) { return action.is_lazy_executed && action.can_be_executed_eagerly; });
}


ExpressionActionsPool::ExpressionActionsPool(ExpressionActionsPtr prototype_)
    : prototype(std::move(prototype_))
    , is_adaptive(prototype && prototype->isAdaptive())
{
}

ExpressionActionsPool::Lease ExpressionActionsPool::acquire() const
{
    /// A plain instance is stateless, so it can be shared by every caller.
    if (!is_adaptive)
        return Lease(nullptr, prototype);

    {
        std::lock_guard lock(mutex);
        if (!free_instances.empty())
        {
            auto instance = std::move(free_instances.back());
            free_instances.pop_back();
            return Lease(this, std::move(instance));
        }
    }

    /// All the instances are busy: this execution runs concurrently with them, so it needs its own one.
    auto instance = prototype->clone();

    {
        std::lock_guard lock(mutex);
        /// Reserve the slot the instance will be returned to while an exception can still propagate,
        /// so that `release` never allocates.
        free_instances.reserve(num_instances + 1);
        ++num_instances;
    }

    return Lease(this, std::move(instance));
}

void ExpressionActionsPool::release(ExpressionActionsPtr instance) const
{
    std::lock_guard lock(mutex);
    chassert(free_instances.size() < free_instances.capacity());
    free_instances.push_back(std::move(instance));
}

void ExpressionActionsPool::Lease::reset()
{
    if (pool)
        pool->release(std::move(instance));

    pool = nullptr;
    instance = nullptr;
}


AdaptiveExpressionActions::AdaptiveExpressionActions(
    ActionsDAG actions_dag_,
    const ExpressionActionsSettings & settings_,
    bool project_inputs_,
    std::shared_ptr<const ActionsDAG> * uncompiled_actions_dag)
    : ExpressionActions(std::move(actions_dag_), settings_, project_inputs_, uncompiled_actions_dag)
{
    has_execution_hooks = true;
    initActionStates();
}

AdaptiveExpressionActions::AdaptiveExpressionActions(ExpressionActions && base)
    : ExpressionActions(std::move(base))
{
    has_execution_hooks = true;
    initActionStates();
}

void AdaptiveExpressionActions::initActionStates()
{
    action_states.resize(actions.size());
    for (size_t i = 0; i < actions.size(); ++i)
    {
        const auto & action = actions[i];
        IFunctionBase::ShortCircuitSettings short_circuit_settings;
        action_states[i].is_short_circuit_function
            = action.node->type == ActionsDAG::ActionType::FUNCTION && !action.node->children.empty()
            && action.node->function_base->isShortCircuit(short_circuit_settings, action.node->children.size());
        /// Start from the static decision: an action which may be executed lazily is executed lazily, and a
        /// short circuit function itself is always "efficient" - it is never wrapped into a ColumnFunction.
        action_states[i].is_lazy_execution_efficient = action.is_lazy_executed || action_states[i].is_short_circuit_function;
    }
}

ExpressionActionsPtr AdaptiveExpressionActions::clone() const
{
    /// Copy the already analyzed actions instead of building a new instance from `actions_dag`: the DAG may
    /// already contain JIT-compiled functions, and the short-circuit analysis of the constructor is meant to run
    /// only before the compilation (a compiled function cannot describe the arguments of its nested functions).
    ExpressionActionsPtr plain_copy = ExpressionActions::clone();
    return std::make_shared<AdaptiveExpressionActions>(std::move(*plain_copy));
}

bool AdaptiveExpressionActions::shouldExecuteLazily(size_t action_index) const
{
    return actions[action_index].is_lazy_executed && action_states[action_index].is_lazy_execution_efficient;
}

ColumnPtr AdaptiveExpressionActions::executeFunction(
    size_t action_index,
    ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    size_t num_rows,
    bool dry_run) const
{
    const auto & action = actions[action_index];

    FunctionExecutionProfile profile;
    size_t lazy_arguments_elapsed = 0;
    /// An action which could have been executed lazily, but is executed eagerly now, may still have lazily
    /// executed arguments. Reduce them here to measure how much they cost.
    if (action.is_lazy_executed)
    {
        /// Reaching this point means the adaptive decision replaced the lazy execution of this action with
        /// an eager one - the static schedule would have wrapped it into a `ColumnFunction` instead.
        ProfileEvents::increment(ProfileEvents::AdaptiveShortCircuitEagerExecutions);

        auto reduce_argument = [&](size_t i)
        {
            auto & argument = arguments[i];
            if (const auto * column_function = checkAndGetShortCircuitArgument(argument.column))
            {
                profile.argument_profiles.emplace_back(i, FunctionExecutionProfile());
                auto & argument_profile = profile.argument_profiles.back().second;
                argument.column = column_function->reduce(dry_run, &argument_profile).column;
                lazy_arguments_elapsed += argument_profile.execution_elapsed;
            }
        };

        /// A nested short circuit function (e.g. `if` inside `and`) handles its lazily executed arguments by itself
        /// and profiles them, the same as `ColumnFunction::reduce` does. Reducing all of them here would execute
        /// its branches eagerly on all the rows and break their own adaptive decisions.
        IFunctionBase::ShortCircuitSettings short_circuit_settings;
        if (action_states[action_index].is_short_circuit_function
            && action.node->function_base->isShortCircuit(short_circuit_settings, arguments.size()))
        {
            /// The static schedule may have chosen another argument to be executed first (a cheap one in front of
            /// a heavy one, see `processShortCircuitFunctions`), the same as `ColumnFunction::reduce` respects it.
            /// Reducing the original first argument instead would execute the heavy one on all the rows.
            if (action.short_circuit_eager_argument)
                short_circuit_settings.arguments_with_disabled_lazy_execution = {*action.short_circuit_eager_argument};

            for (size_t i : short_circuit_settings.arguments_with_disabled_lazy_execution)
                reduce_argument(i);
        }
        else
        {
            for (size_t i = 0; i < arguments.size(); ++i)
                reduce_argument(i);
        }
    }

    /// `IExecutableFunction::execute` profiles only the implementation, while the lazy path profiles the whole call.
    /// Time the eager call here as well, so the adaptive decision compares the same end-to-end cost.
    Stopwatch watch;
    auto res = action.node->function->execute(arguments, result_type, num_rows, dry_run, &profile);
    profile.execution_elapsed = watch.elapsed();
    /// Add the time spent reducing lazy arguments afterwards.
    profile.execution_elapsed += lazy_arguments_elapsed;
    /// The timings of a dry run do not reflect the real execution, they must not affect the adaptive decisions.
    if (!dry_run)
        accumulateProfile(action_index, profile);
    return res;
}

void AdaptiveExpressionActions::accumulateProfile(size_t action_index, const FunctionExecutionProfile & profile) const
{
    /// We need to eliminate aliases and access the true function node, taking into account the potential
    /// presence of nested aliases.
    while (actions[action_index].node->type == ActionsDAG::ActionType::ALIAS)
        action_index = actions[action_index].arguments.front().actions_pos;

    const auto & action = actions[action_index];
    if (action.node->type != ActionsDAG::ActionType::FUNCTION)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Function node is expected, but got\n{}. The actions DAG is\n{}",
            action.toString(),
            actions_dag.dumpDAG());

    auto accumulate = [](FunctionExecutionProfile & dst, const FunctionExecutionProfile & src)
    {
        dst.executed_rows += src.executed_rows;
        dst.execution_elapsed += src.execution_elapsed;
        dst.lazy_executed_additional_elapsed += src.lazy_executed_additional_elapsed;
    };

    auto & state = action_states[action_index];
    accumulate(state.current_round_profile, profile);
    accumulate(state.total_profile, profile);

    /// Update the profiles of the lazily executed arguments.
    for (const auto & [argument_index, argument_profile] : profile.argument_profiles)
    {
        if (argument_index >= action.arguments.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Argument index ({}) is out of bounds, the action has {} arguments. Action:\n{}\nThe actions DAG is\n{}",
                argument_index,
                action.arguments.size(),
                action.toString(),
                actions_dag.dumpDAG());

        accumulateProfile(action.arguments[argument_index].actions_pos, argument_profile);
    }
}

void AdaptiveExpressionActions::onLazyExecution(size_t action_index, size_t num_rows, bool dry_run) const
{
    if (!dry_run)
        action_states[action_index].current_round_block_rows += num_rows;
}

void AdaptiveExpressionActions::finalizeBlockExecution(size_t input_num_rows, bool dry_run) const
{
    /// A dry run (e.g. of a lambda body during the analysis) is not a real execution: do not count its rows.
    if (dry_run)
        return;

    /// Revisit the decisions only after enough rows were processed, otherwise the measurements are too noisy.
    static constexpr size_t update_on_every_rows = 20000;

    current_round_input_rows += input_num_rows;
    if (current_round_input_rows < update_on_every_rows)
        return;

    updateActionsParentsProfile();
    identifyNonBeneficialLazyActions();

    for (auto & state : action_states)
    {
        state.current_round_profile = FunctionExecutionProfile();
        state.current_round_block_rows = 0;
    }
    current_round_input_rows = 0;
}

void AdaptiveExpressionActions::updateActionsParentsProfile() const
{
    /// The parent should take into account the execution time of the children which it no longer
    /// executes lazily, otherwise turning the lazy execution off would look free. Take a snapshot of the
    /// measured costs first: the propagation modifies the profiles of the intermediate actions, and an
    /// eager intermediate action must propagate only its own measured cost, not the contributions of its
    /// descendants which were already charged to every ancestor.
    std::vector<std::pair<size_t, size_t>> eager_actions_elapsed;
    for (size_t i = 0; i < actions.size(); ++i)
    {
        if (actions[i].is_lazy_executed && !shouldExecuteLazily(i))
            eager_actions_elapsed.emplace_back(i, action_states[i].current_round_profile.execution_elapsed);
    }

    for (const auto & [action_index, elapsed] : eager_actions_elapsed)
        updateActionParentProfile(action_index, elapsed);
}

void AdaptiveExpressionActions::updateActionParentProfile(size_t action_index, size_t extra_elapsed) const
{
    if (!extra_elapsed)
        return;

    /// An action can have several lazy parents that share an ancestor. The action is materialized
    /// only once, so charge every ancestor only once as well.
    std::vector<bool> visited(actions.size());
    visited[action_index] = true;

    auto update_parent_profile = [&] (auto && self, size_t current_action_index) -> void
    {
        for (auto parent_action_index : actions[current_action_index].parents_actions_pos)
        {
            if (visited[parent_action_index])
                continue;

            visited[parent_action_index] = true;
            /// Update the long-term baseline as well: while the descendant was lazy, its cost was a part of
            /// the parent's own measurements, so the re-enable check must compare the current round against
            /// a history built on the same cost model.
            action_states[parent_action_index].current_round_profile.execution_elapsed += extra_elapsed;
            action_states[parent_action_index].total_profile.execution_elapsed += extra_elapsed;
            /// `ALIAS` actions and short-circuit functions such as `and`, `or`, `if` and `multiIf` never
            /// execute lazily themselves, but they are transparent wrappers in the actions DAG: the cost of
            /// an eager descendant is paid by whoever executes them. Continue through them, otherwise a lazy
            /// ancestor above such a wrapper keeps comparing against an underestimated eager cost.
            /// Continue through a statically lazy parent even if it was switched to the eager execution:
            /// its own cost is propagated from the snapshot, which does not include this descendant.
            const bool is_transparent_wrapper
                = actions[parent_action_index].node->type == ActionsDAG::ActionType::ALIAS
                || action_states[parent_action_index].is_short_circuit_function;
            if (actions[parent_action_index].is_lazy_executed || is_transparent_wrapper)
                self(self, parent_action_index);
        }
    };

    update_parent_profile(update_parent_profile, action_index);
}

void AdaptiveExpressionActions::identifyNonBeneficialLazyActions() const
{
    /// An eager round executes the action on all rows, so it cannot see that the short circuit would now skip more
    /// of them: the selectivity of the preceding arguments is measured only by the lazy execution. So the lazy
    /// execution is probed again after a number of eager rounds, which doubles while the probes keep confirming the
    /// eager execution, so that the cost of the probes vanishes for a stable workload.
    static constexpr size_t initial_eager_rounds_before_probe = 4;
    static constexpr size_t max_eager_rounds_before_probe = 64;

    for (size_t i = 0; i < actions.size(); ++i)
    {
        const auto & action = actions[i];
        if (!action.is_lazy_executed)
            continue;

        /// We leave the action unchanged if executing it on more rows can change anything but the time, for
        /// example if it can throw an exception: the rows filtered out by the short circuit may contain exactly such inputs.
        if (!action.can_be_executed_eagerly)
            continue;

        auto & state = action_states[i];
        const auto & round_profile = state.current_round_profile;
        if (!round_profile.executed_rows)
            continue;

        /// Only the action's own filtering and expanding disappears when it is executed eagerly. The same
        /// overhead of its lazily executed descendants is a part of `execution_elapsed` and is kept here:
        /// they stay lazy under an eager parent (see `executeFunction`) and filter the whole block then.
        auto round_execution_elapsed = round_profile.execution_elapsed - round_profile.lazy_executed_additional_elapsed;
        auto round_per_row_elapsed = static_cast<double>(round_execution_elapsed) / static_cast<double>(round_profile.executed_rows);

        if (!state.is_lazy_execution_efficient)
        {
            /// Compare against the baseline of the previous rounds only. `total_profile` already includes the
            /// current round, and an eager round executes the action on many more rows than the preceding lazy
            /// rounds did, so its own cost would dominate the baseline and hide any increase of the cost.
            const auto & total_profile = state.total_profile;
            auto baseline_rows = total_profile.executed_rows - round_profile.executed_rows;
            if (!baseline_rows)
                continue;

            auto baseline_execution_elapsed = (total_profile.execution_elapsed - round_profile.execution_elapsed)
                - (total_profile.lazy_executed_additional_elapsed - round_profile.lazy_executed_additional_elapsed);
            auto per_row_elapsed = static_cast<double>(baseline_execution_elapsed) / static_cast<double>(baseline_rows);
            /// If the execution time of this action increases significantly during the current round,
            /// mark it as eligible for lazy evaluation again.
            if (round_per_row_elapsed > per_row_elapsed * 1.5)
            {
                LOG_TRACE(getLogger("AdaptiveExpressionActions"), "Enable lazy execution again: {}", action.node->result_name);
                state.is_lazy_execution_efficient = true;
                state.eager_rounds = 0;
                state.eager_rounds_before_probe = initial_eager_rounds_before_probe;
                continue;
            }

            ++state.eager_rounds;
            if (state.eager_rounds >= state.eager_rounds_before_probe)
            {
                LOG_TRACE(
                    getLogger("AdaptiveExpressionActions"),
                    "Probe lazy execution again after {} eager rounds: {}",
                    state.eager_rounds,
                    action.node->result_name);
                state.is_lazy_execution_efficient = true;
                state.non_beneficial_rounds = 0;
                state.eager_rounds = 0;
                state.eager_rounds_before_probe = std::min(state.eager_rounds_before_probe * 2, max_eager_rounds_before_probe);
            }
        }
        else
        {
            /// The eager execution runs on the whole block at the position of the action (after any
            /// `ARRAY JOIN` before it), regardless of the masks of its lazy ancestors, which are applied
            /// only afterwards. So cost it over the rows of the blocks it was wrapped into `ColumnFunction`s for.
            auto input_rows = state.current_round_block_rows;
            auto estimated_full_execution_elapsed = round_per_row_elapsed * static_cast<double>(input_rows);
            /// Require the eager execution to save a noticeable part of the time. Without a margin, an action whose
            /// lazy execution skips no rows and has no measurable overhead is estimated to cost the same eagerly,
            /// and the rounding of the floating point estimate decides the switch at random.
            static constexpr double min_relative_gain_to_switch = 0.05;
            if (estimated_full_execution_elapsed
                >= static_cast<double>(round_profile.execution_elapsed) * (1.0 - min_relative_gain_to_switch))
            {
                state.non_beneficial_rounds = 0;
                /// The lazy execution is beneficial again (the workload has changed), so after a future switch to
                /// the eager execution, probe the lazy one soon again.
                state.eager_rounds_before_probe = initial_eager_rounds_before_probe;
                continue;
            }

            /// The time is measured by the wall clock and a round may consist of just a few measurements,
            /// so a single preemption of the thread can make the lazy execution look expensive. A wrong
            /// switch to the eager execution is hard to undo: the check above compares the per-row costs,
            /// which do not reflect the rows saved by the short circuit. Require two rounds in a row.
            static constexpr size_t non_beneficial_rounds_to_switch = 2;
            ++state.non_beneficial_rounds;
            if (state.non_beneficial_rounds >= non_beneficial_rounds_to_switch)
            {
                state.non_beneficial_rounds = 0;
                LOG_TRACE(
                    getLogger("AdaptiveExpressionActions"),
                    "Lazy execution is not beneficial for {}: round input rows {}, executed rows {}, "
                    "round execution elapsed {}, additional elapsed {}, estimated full execution elapsed {}",
                    action.node->result_name,
                    input_rows,
                    round_profile.executed_rows,
                    round_profile.execution_elapsed,
                    round_profile.lazy_executed_additional_elapsed,
                    estimated_full_execution_elapsed);
                state.is_lazy_execution_efficient = false;
                state.eager_rounds = 0;
                if (!state.eager_rounds_before_probe)
                    state.eager_rounds_before_probe = initial_eager_rounds_before_probe;
            }
        }
    }
}


void ExpressionActionsChain::addStep(const NameSet & non_constant_inputs)
{
    if (steps.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add action to empty ExpressionActionsChain");

    ColumnsWithTypeAndName columns = steps.back()->getResultColumns();
    for (auto & column : columns)
        if (column.column && isColumnConst(*column.column) && non_constant_inputs.contains(column.name))
            column.column = nullptr;

    steps.push_back(std::make_unique<ExpressionActionsChainSteps::ExpressionActionsStep>(
        std::make_shared<ActionsAndProjectInputsFlag>(ActionsDAG(columns), false)));
}

void ExpressionActionsChain::finalize()
{
    /// Finalize all steps. Right to left to define unnecessary input columns.
    for (int i = static_cast<int>(steps.size()) - 1; i >= 0; --i)
    {
        auto & required_output = steps[i]->required_output;
        NameSet required_names;
        for (const auto & output : required_output)
            required_names.insert(output.first);

        if (i + 1 < static_cast<int>(steps.size()))
        {
            const NameSet & additional_input = steps[i + 1]->additional_input;
            for (const auto & it : steps[i + 1]->getRequiredColumns())
            {
                if (!additional_input.contains(it.name))
                {
                    auto iter = required_output.find(it.name);
                    if (iter == required_output.end())
                        required_names.insert(it.name);
                    else
                        iter->second = false;
                }
            }
        }
        steps[i]->finalize(required_names);
    }

    /// Adding the ejection of unnecessary columns to the beginning of each step.
    for (size_t i = 1; i < steps.size(); ++i)
    {
        size_t columns_from_previous = steps[i - 1]->getResultColumns().size();

        /// If unnecessary columns are formed at the output of the previous step, we'll add them to the beginning of this step.
        /// Except when we drop all the columns and lose the number of rows in the block.
        if (!steps[i]->getResultColumns().empty()
            && columns_from_previous > steps[i]->getRequiredColumns().size())
            steps[i]->prependProjectInput();
    }
}

ExpressionActionsChainSteps::ExpressionActionsStep * ExpressionActionsChain::getLastExpressionStep(bool allow_empty)
{
    if (steps.empty())
    {
        if (allow_empty)
            return {};
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty ExpressionActionsChain");
    }

    return typeid_cast<ExpressionActionsChainSteps::ExpressionActionsStep *>(steps.back().get());
}

std::string ExpressionActionsChain::dumpChain() const
{
    WriteBufferFromOwnString ss;

    for (size_t i = 0; i < steps.size(); ++i)
    {
        ss << "step " << i << "\n";
        ss << "required output:\n";
        for (const auto & it : steps[i]->required_output)
            ss << it.first << "\n";
        ss << "\n" << steps[i]->dump() << "\n";
    }

    return ss.str();
}

ExpressionActionsChainSteps::ArrayJoinStep::ArrayJoinStep(const Names & array_join_columns_, ColumnsWithTypeAndName required_columns_)
    : Step({})
    , array_join_columns(array_join_columns_.begin(), array_join_columns_.end())
    , result_columns(std::move(required_columns_))
{
    for (auto & column : result_columns)
    {
        required_columns.emplace_back(NameAndTypePair(column.name, column.type));

        if (array_join_columns.contains(column.name))
        {
            const auto & array = getArrayJoinDataType(column.type);
            column.type = array->getNestedType();
            /// Arrays are materialized
            column.column = nullptr;
        }
    }
}

void ExpressionActionsChainSteps::ArrayJoinStep::finalize(const NameSet & required_output_)
{
    NamesAndTypesList new_required_columns;
    ColumnsWithTypeAndName new_result_columns;

    for (const auto & column : result_columns)
    {
        if (array_join_columns.contains(column.name) || required_output_.contains(column.name))
            new_result_columns.emplace_back(column);
    }
    for (const auto & column : required_columns)
    {
        if (array_join_columns.contains(column.name) || required_output_.contains(column.name))
            new_required_columns.emplace_back(column);
    }

    std::swap(required_columns, new_required_columns);
    std::swap(result_columns, new_result_columns);
}

ActionsAndProjectInputsFlagPtr & ExpressionActionsChainSteps::Step::actions()
{
    return typeid_cast<ExpressionActionsStep &>(*this).actions_and_flags;
}

const ActionsAndProjectInputsFlagPtr & ExpressionActionsChainSteps::Step::actions() const
{
    return typeid_cast<const ExpressionActionsStep &>(*this).actions_and_flags;
}

}
