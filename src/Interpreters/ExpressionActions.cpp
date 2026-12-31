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
#include <Columns/ColumnsNumber.h>
#include <Columns/validateColumnType.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <optional>
#include <Columns/ColumnConst.h>
#include <queue>
#include <stack>
#include <base/scope_guard.h>
#include <base/sort.h>
#include <Common/JSONBuilder.h>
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
        types.push_back({child->result_type, is_const});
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
    if (node_info.used_in_result || node_info.parents.empty() || (node->type != ActionsDAG::ActionType::FUNCTION && node->type != ActionsDAG::ActionType::ALIAS))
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
            res = !node->function_base->isSuitableForShortCircuitArgumentsExecution(getDataTypesWithConstInfoFromNodes(node->children))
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
    if (node->type == ActionsDAG::ActionType::FUNCTION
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

/// Can the function return another value for the same row when it is executed again, like `arrayShuffle`?
static bool canReturnAnotherValue(const ActionsDAG::Node * node)
{
    /// The value of a stateful function depends on all rows it is executed for, so it is not a value of the row.
    /// An expensive function like `aiGenerate` is stateful only to count its calls.
    auto is_excluded = [](const IFunctionBase & function)
    {
        return function.isDeterministicInScopeOfQuery() || (function.isStateful() && !function.isExpensive());
    };

    if (node->type != ActionsDAG::ActionType::FUNCTION || WhichDataType(node->result_type).isFunction())
        return false;
    return !is_excluded(*node->function_base) || std::ranges::any_of(node->children, [&](const auto * child)
        { return WhichDataType(child->result_type).isFunction() && !allNodeFunctions(*child, is_excluded); });
}

/// A node with one consumer is executed again each time this consumer is.
static bool canBeExecutedSeveralTimes(
    const ActionsDAG::Node * node,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes,
    const ActionsDAGReverseInfo & reverse_info)
{
    const auto & parents = reverse_info.nodes_info[reverse_info.reverse_index.at(node)].parents;
    return isLazilyExecuted(node, lazy_executed_nodes)
        && (parents.size() > 1 || canBeExecutedSeveralTimes(parents.front(), lazy_executed_nodes, reverse_info));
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
                res = true;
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

        auto & action = actions.emplace_back(Action{node, arguments, free_position, lazy_executed_nodes.contains(node)});
        if (reorderable_short_circuit_arguments.contains(node))
            action.short_circuit_argument_statistics = std::make_shared<ShortCircuitArgumentStatistics>();
        if (auto it = short_circuit_eager_arguments.find(node); it != short_circuit_eager_arguments.end())
            action.short_circuit_eager_argument = it->second;
        /// A shared node is executed once for all its consumers, which must not change its values or side effects.
        if (action.is_lazy_executed && countConsumers(node, reverse_info) >= 2
            && !hasOrderSensitiveFunctions(node, has_order_sensitive_functions_cache))
            action.is_shared_lazy_executed = true;
        action.is_executed_once_per_row = canReturnAnotherValue(node) && canBeExecutedSeveralTimes(node, lazy_executed_nodes, reverse_info);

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

namespace
{
    /// This struct stores context needed to execute actions.
    ///
    /// Execution model is following:
    ///   * execution is performed over list of columns (with fixed size = ExpressionActions::num_columns)
    ///   * every argument has fixed position in columns list, every action has fixed position for result
    ///   * if argument is not needed anymore (Argument::needed_later == false), it is removed from list
    ///   * argument for INPUT is in inputs[inputs_pos[argument.pos]]
    ///
    /// Columns on positions `ExpressionActions::result_positions` are inserted back into block.
    struct ExecutionContext
    {
        ColumnsWithTypeAndName & inputs;
        ColumnsWithTypeAndName columns = {};
        VectorWithMemoryTracking<ssize_t> inputs_pos = {};
        size_t num_rows = 0;
    };

    /// Remembers the values of a function for the rows of one block, so a row that is requested again gets the same value.
    /// The first argument is the number of the row in the block.
    class FunctionExecutedOncePerRow final : public IFunction
    {
    public:
        FunctionExecutedOncePerRow(FunctionBasePtr function_, size_t num_rows, bool dry_run_)
            : function(std::move(function_))
            , dry_run(dry_run_)
            , value_positions(num_rows, NOT_EXECUTED)
        {
        }

        String getName() const override { return function->getName(); }
        size_t getNumberOfArguments() const override { return function->getArgumentTypes().size() + 1; }
        bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }
        bool useDefaultImplementationForNulls() const override { return false; }
        bool useDefaultImplementationForNothing() const override { return false; }
        bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

        ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t num_rows) const override
        {
            const auto & row_numbers = assert_cast<const ColumnUInt64 &>(*arguments[0].column).getData();
            auto positions = ColumnUInt64::create(num_rows);
            IColumn::Filter is_new_row(num_rows);
            size_t num_values = values->size();
            bool is_same_order = true;
            for (size_t i = 0; i < num_rows; ++i)
            {
                auto & position = value_positions[row_numbers[i]];
                is_new_row[i] = position == NOT_EXECUTED;
                position = is_new_row[i] ? num_values++ : position;
                positions->getData()[i] = position;
                is_same_order &= position == i;
            }

            if (size_t num_new_rows = num_values - values->size())
            {
                ColumnsWithTypeAndName new_arguments(arguments.begin() + 1, arguments.end());
                if (num_new_rows != num_rows)
                    for (auto & argument : new_arguments)
                        argument.column = argument.column->filter(is_new_row, num_new_rows);
                auto new_values = function->execute(new_arguments, function->getResultType(), num_new_rows, dry_run)->convertToFullIfWrapped();
                if (values->empty())
                    values = new_values;
                else
                {
                    /// A column that was returned before can share data with `values`.
                    auto mutable_values = IColumn::mutate(std::move(values));
                    mutable_values->insertRangeFrom(*new_values, 0, num_new_rows);
                    values = std::move(mutable_values);
                }
                if (num_new_rows == num_rows)
                    return new_values;
            }
            return is_same_order && num_rows == num_values ? values : values->index(*positions, 0);
        }

    private:
        static constexpr UInt64 NOT_EXECUTED = std::numeric_limits<UInt64>::max();

        FunctionBasePtr function;
        bool dry_run;
        /// Only one thread executes the actions for a block.
        mutable PaddedPODArray<UInt64> value_positions;
        mutable ColumnPtr values = function->getResultType()->createColumn();
    };
}

/// Turns the function and its arguments into the ones for `ColumnFunction` that execute it once for each row.
static FunctionBasePtr executeOncePerRow(const FunctionBasePtr & function, ColumnsWithTypeAndName & arguments, size_t num_rows, bool dry_run)
{
    auto row_numbers = ColumnUInt64::create(num_rows);
    iota(row_numbers->getData().data(), num_rows, UInt64(0));
    arguments.insert(arguments.begin(), ColumnWithTypeAndName(std::move(row_numbers), make_intrusive<DataTypeUInt64>(), ""));

    DataTypes argument_types = function->getArgumentTypes();
    argument_types.insert(argument_types.begin(), arguments.front().type);
    return std::make_shared<FunctionToFunctionBaseAdaptor>(
        std::make_shared<FunctionExecutedOncePerRow>(function, num_rows, dry_run), std::move(argument_types), function->getResultType());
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


static void executeAction(const ExpressionActions::Action & action, ExecutionContext & execution_context, bool dry_run, bool allow_duplicates_in_input, bool enable_lazy_columns_replication)
{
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

            if (action.is_lazy_executed)
            {
                auto function = action.node->function_base;
                if (action.is_executed_once_per_row)
                    function = executeOncePerRow(function, arguments, num_rows, dry_run);
                res_column.column = ColumnFunction::create(
                    num_rows,
                    std::move(function),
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

    for (const auto & action : actions)
    {
        try
        {
            executeAction(action, execution_context, dry_run, allow_duplicates_in_input, settings.enable_lazy_columns_replication);
            checkLimits(execution_context.columns);
        }
        catch (Exception & e)
        {
            e.addMessage(fmt::format("while executing '{}'", action.toString()));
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

    ExecutionContext execution_context
    {
        .inputs = inputs,
        .num_rows = num_rows,
    };
    /// Fixed header => the input mapping is the same for every chunk and is precomputed by the caller.
    execution_context.inputs_pos = input_positions_for_header;
    execution_context.columns.resize(num_columns);

    for (const auto & action : actions)
    {
        try
        {
            executeAction(action, execution_context, dry_run, /*allow_duplicates_in_input=*/false, settings.enable_lazy_columns_replication);
            checkLimits(execution_context.columns);
        }
        catch (Exception & e)
        {
            e.addMessage(fmt::format("while executing '{}'", action.toString()));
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
