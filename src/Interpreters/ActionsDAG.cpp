#include <Interpreters/ActionsDAG.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Interpreters/ActionsDAGTraversal.h>

#include <Analyzer/TableQualifiers.h>

#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryFoldedConstantsCache.h>
#include <Columns/ColumnAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/Utils.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/hasNullable.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Columns/validateColumnType.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/materialize.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/indexHint.h>
#include <Functions/UserDefined/getOrdinaryFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/ArrayJoinAction.h>
#include <Interpreters/SetSerialization.h>
#include <IO/SipHashingWriteBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Core/SortDescription.h>
#include <Planner/PlannerActionsVisitor.h>

#include <algorithm>
#include <stack>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <base/sort.h>
#include <Common/JSONBuilder.h>
#include <Common/Logger.h>
#include <Common/SipHash.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <DataTypes/DataTypeSet.h>

#include <Common/AbslFlatHashMap.h>
#include <Common/AbslFlatHashSet.h>
#include <Common/InlinedVectorWithMemoryTracking.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool cast_fixed_string_to_string_strip_trailing_zeros;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int TYPE_MISMATCH;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int THERE_IS_NO_COLUMN;
    extern const int ILLEGAL_COLUMN;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int TOO_DEEP_RECURSION;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{

template <typename ReplacementLookup>
std::optional<ActionsDAG> buildFilterActionsDAGImpl(
    const ActionsDAG::NodeRawConstPtrs & filter_nodes,
    ReplacementLookup && replacement_lookup,
    bool single_output_condition_node);

std::pair<ColumnsWithTypeAndName, bool> getFunctionArguments(const ActionsDAG::NodeRawConstPtrs & children)
{
    size_t num_arguments = children.size();

    bool all_const = true;
    ColumnsWithTypeAndName arguments(num_arguments);

    for (size_t i = 0; i < num_arguments; ++i)
    {
        const auto & child = *children[i];

        ColumnWithTypeAndName argument;
        argument.column = child.column;
        argument.type = child.result_type;
        argument.name = child.result_name;

        /// PLACEHOLDER nodes are never const-folded: `addPlaceholder` leaves `node.column`
        /// unset, so the `column_const == nullptr` branch below catches them.
        if (const auto * column_const = typeid_cast<const ColumnConst *>(argument.column.get()))
        {
            if (const auto * column_set = typeid_cast<const ColumnSet *>(&column_const->getDataColumn()))
            {
                /// A ColumnSet with an unready set should not be constant-folded,
                /// because the set will be built later during execution.
                auto future_set = column_set->getData();
                if (!future_set || !future_set->get())
                    all_const = false;
            }

            /// Not every function is implemented correctly for size-0 constant arguments
            /// (e.g. `moduloOrNull`). Resize to size 1 here so each function sees a
            /// properly-shaped constant input.
            if (column_const->empty())
                argument.column = ColumnConst::create(column_const->getDataColumnPtr(), 1);
        }
        else
        {
            all_const = false;
        }

        arguments[i] = std::move(argument);
    }
    return { std::move(arguments), all_const };
}

/// A short value is kept even without a fixed size: a build-independent key has no names, so the value is all that tells
/// `trimBoth(s, 'x')` from `trimBoth(s, 'y')`. `byteSize` can understate an aggregate state, so one is never kept, even
/// inside a `Dynamic` value.
bool isConstantValueInCacheKey(const IColumn & column, const IDataType & type)
{
    if (column.valuesHaveFixedSize())
        return true;
    WhichDataType which(type);
    if (which.isSet() || which.isFunction() || column.byteSize() > 1024)
        return false;
    bool has_aggregate_state = false;
    column.forEachSubcolumnRecursively(
        [&](const IColumn & subcolumn) { has_aggregate_state |= typeid_cast<const ColumnAggregateFunction *>(&subcolumn) != nullptr; });
    return !has_aggregate_state;
}

bool isConstantValueInCacheKey(const ActionsDAG::Node & node)
{
    return isConstantValueInCacheKey(*node.column, *node.result_type);
}

void updateHashWithString(SipHash & hash_state, std::string_view value)
{
    hash_state.update(value.size());
    hash_state.update(value);
}

/// A lambda's body is not in its name in build-independent mode, nor in a DAG built by `buildFilterActionsDAG`, so hash
/// the capture and the body, mirroring what `serialize` writes.
void updateHashWithLambda(
    SipHash & hash_state,
    const LambdaCapture & capture,
    const ActionsDAG & lambda_dag,
    bool build_independent,
    const Block * input_header,
    bool with_variable_size_constant_values,
    bool for_autopr_plan_matching,
    const QueryFoldedConstantsCache * folded_constants = nullptr)
{
    /// A capture refers to its body by names composed from the body's nodes, which spell the values of its constants.
    /// With `folded_constants` they are left out: the body, hashed below, has the result as its only output and the
    /// captured columns as its inputs. An input of the body is still named by its expression, so a filter the planner
    /// hoisted out of the body and captured, such as `ts > now() - 1`, gets a new key in every execution.
    if (!folded_constants)
        updateHashWithString(hash_state, normalizeGeneratedTableQualifiers(capture.return_name));
    updateHashWithString(hash_state, capture.return_type->getName());
    hash_state.update(capture.captured_names.size());
    if (!folded_constants)
        for (const auto & captured_name : capture.captured_names)
            updateHashWithString(hash_state, normalizeGeneratedTableQualifiers(captured_name));
    for (const auto & captured_type : capture.captured_types)
        updateHashWithString(hash_state, captured_type->getName());
    /// The lambda's own argument names are written by the user, so they are the same in every build.
    hash_state.update(capture.lambda_arguments.size());
    for (const auto & argument : capture.lambda_arguments)
    {
        updateHashWithString(hash_state, argument.name);
        updateHashWithString(hash_state, argument.type->getName());
    }
    lambda_dag.updateHash(
        hash_state, build_independent, input_header, with_variable_size_constant_values, for_autopr_plan_matching, folded_constants);
}

/// For matching the two plans of automatic parallel replicas (see `for_autopr_plan_matching` of `ActionsDAG::updateHash`):
/// identifies a constant that `isConstantValueInCacheKey` leaves out by the column holding its value, without reading
/// the value. A set is identified by its hash. A lambda
/// is identified by its body and by what it captures, each captured value in the same way as a constant: each analysis
/// builds its own lambda, so the column holding it says nothing.
void updateHashWithConstantIdentity(const IColumn & column, const IDataType & type, SipHash & hash_state)
{
    const IColumn * data = &column;
    if (const auto * column_const = typeid_cast<const ColumnConst *>(data))
        data = &column_const->getDataColumn();

    const WhichDataType which(type);
    if (which.isSet())
    {
        const auto * column_set = typeid_cast<const ColumnSet *>(data);
        if (!column_set)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnSet is expected for DataTypeSet. Got {}", data->getName());
        hash_state.update(column_set->getData()->getHash());
        return;
    }

    if (which.isFunction())
    {
        const auto * column_function = typeid_cast<const ColumnFunction *>(data);
        const auto * function_expression
            = column_function ? typeid_cast<const FunctionExpression *>(column_function->getFunction().get()) : nullptr;
        if (!function_expression)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A lambda is expected for DataTypeFunction. Got {}", data->getName());

        updateHashWithLambda(
            hash_state,
            function_expression->getCapture(),
            function_expression->getActionsDAGForSemanticAnalysis(),
            /*build_independent=*/true,
            /*input_header=*/nullptr,
            /*with_variable_size_constant_values=*/false,
            /*for_autopr_plan_matching=*/true);
        for (const auto & captured : column_function->getCapturedColumns())
        {
            if (isConstantValueInCacheKey(*captured.column, *captured.type))
                captured.column->updateHashWithValue(0, hash_state);
            else
                updateHashWithConstantIdentity(*captured.column, *captured.type, hash_state);
        }
        return;
    }

    hash_state.update(reinterpret_cast<uintptr_t>(data));
}

void updateHashWithConstantIdentity(const ActionsDAG::Node & node, SipHash & hash_state)
{
    updateHashWithConstantIdentity(*node.column, *node.result_type, hash_state);
}

void tryFoldFunctionToConstant(
    ActionsDAG::Node & node,
    const ColumnsWithTypeAndName & arguments,
    bool all_const,
    bool best_effort)
{
    /// If all arguments are constants, and function is suitable to be executed in 'prepare' stage - execute function.
    if (!node.function_base->isSuitableForConstantFolding())
        return;

    /// The function is executed with its own result type: `node.result_type` may be wrapped in `Nullable`, see below.
    const auto & base_result_type = node.function_base->getResultType();
    ColumnPtr column;
    try
    {
        if (all_const)
        {
            size_t num_rows = arguments.empty() ? 0 : arguments.front().column->size();
            column = node.function->execute(arguments, base_result_type, num_rows, true);
        }
        else
        {
            column = node.function_base->getConstantResultForNonConstArguments(arguments, base_result_type);
        }
    }
    catch (const Exception &)
    {
        if (!best_effort)
            throw;
        return;
    }

    if (column && !columnMatchesType(*column, *node.result_type))
    {
        /// group_by_use_nulls promotes a FunctionNode's declared result type to Nullable via
        /// FunctionNode::wrap_with_nullable, while the un-wrapped base function used for constant
        /// folding still returns the non-Nullable type. Reconcile the folded constant to the
        /// declared type in exactly this case instead of failing the check.
        /// Require the folded column to actually match the base type (including decimal/DateTime64
        /// scale) before casting, so this stays scoped to the wrapped/non-wrapped mismatch and any
        /// other wrong type, including a divergent-scale one, still hits the check below.
        if (columnMatchesType(*column, *base_result_type, /*strict_decimal_scale=*/ true)
            && node.result_type->equals(*makeNullableOrLowCardinalityNullableSafe(base_result_type)))
            column = castColumn({column, base_result_type, {}}, node.result_type);
    }

    if (column && !columnMatchesType(*column, *node.result_type))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Unexpected return type from {}. Expected {}. Got {}",
            node.function->getName(),
            node.result_type->getName(),
            column->getName());

    /// If the result is not a constant, just in case, we will consider the result as unknown.
    if (const auto * column_const = column ? typeid_cast<const ColumnConst *>(column.get()) : nullptr)
    {
        /// Functions may produce a ColumnConst sized to match the input block; in DAG nodes
        /// the size is meaningless and we keep them at zero.
        if (!column_const->empty())
            node.column = ColumnConst::create(column_const->getDataColumnPtr(), 0);
        else
            node.column = column_const->getPtr();
    }
}

bool isConstantFromScalarSubquery(const ActionsDAG::Node * node)
{
    std::stack<const ActionsDAG::Node *> stack;
    std::unordered_set<const ActionsDAG::Node *> visited{node};
    stack.push(node);
    while (!stack.empty())
    {
        const auto * arg = stack.top();
        stack.pop();

        if (arg->column)
            continue;

        while (arg->type == ActionsDAG::ActionType::ALIAS)
            arg = arg->children.at(0);

        if (arg->type != ActionsDAG::ActionType::FUNCTION)
            return false;

        if (arg->function_base->getName() == "__scalarSubqueryResult")
            continue;

        if (arg->children.empty() || !arg->function_base->isSuitableForConstantFolding())
            return false;

        for (const auto * child : arg->children)
            if (visited.insert(child).second)
                stack.push(child);
    }

    return true;
}

/// Returns the constant a `__scalarSubqueryResult` chain stands for, or nullptr if unavailable.
/// Unwraps only value-preserving nodes and takes that node's own already-folded constant: never
/// searches the subtree (an enclosing expression's value is not its descendant's), never executes
/// (a non-foldable child has no folded column) and never casts (a type mismatch rejects).
ColumnPtr tryGetScalarSubqueryPayload(const ActionsDAG::Node * node, const DataTypePtr & expected_type)
{
    bool unwrapped_scalar_subquery = false;
    while (true)
    {
        while (node->type == ActionsDAG::ActionType::ALIAS)
            node = node->children.at(0);

        if (node->type != ActionsDAG::ActionType::FUNCTION || node->function_base->getName() != "__scalarSubqueryResult")
            break;

        unwrapped_scalar_subquery = true;
        node = node->children.at(0);
    }

    /// Requiring the wrapper keeps this a no-op for every chain the check above does not already
    /// accept, in particular a plain `identity`, which is not whitelisted there.
    if (!unwrapped_scalar_subquery || !node->column || !isColumnConst(*node->column))
        return nullptr;

    if (!node->result_type->equals(*expected_type))
        return nullptr;

    return node->column;
}

}

std::unordered_set<const ActionsDAG::Node *> findReachableNodes(
    const ActionsDAG::NodeRawConstPtrs & roots, const std::function<bool(const ActionsDAG::Node *)> & is_barrier)
{
    std::unordered_set<const ActionsDAG::Node *> visited;
    std::stack<const ActionsDAG::Node *> stack;
    for (const auto * root : roots)
        if (visited.insert(root).second)
            stack.push(root);

    while (!stack.empty())
    {
        const auto * current = stack.top();
        stack.pop();

        if (is_barrier && is_barrier(current))
            continue;

        for (const auto * child : current->children)
            if (visited.insert(child).second)
                stack.push(child);
    }

    return visited;
}

ActionsDAG::ActionsDAG() = default;
ActionsDAG::ActionsDAG(ActionsDAG &&) noexcept = default;
ActionsDAG & ActionsDAG::operator=(ActionsDAG &&) noexcept = default;
ActionsDAG::~ActionsDAG() = default;

ActionsDAG::Nodes ActionsDAG::detachNodes(ActionsDAG && dag) { return std::move(dag.nodes); }

bool ActionsDAG::Node::isDeterministic() const
{
    bool deterministic_if_func = type != ActionType::FUNCTION || function_base->isDeterministic();
    bool deterministic_if_const = type != ActionType::COLUMN || is_deterministic_constant;
    return deterministic_if_func && deterministic_if_const;
}

bool ActionsDAG::Node::isArrayJoin() const
{
    return type == ActionType::ARRAY_JOIN || (type == ActionType::FUNCTION && function_base->getName() == "arrayJoin");
}

const ActionsDAG::Node * ActionsDAG::Node::getWithoutAlias() const
{
    const auto * node = this;
    while (node->type == ActionType::ALIAS)
    {
        chassert(node->children.size() == 1);
        node = node->children.front();
    }
    return node;
}

void ActionsDAG::Node::toTree(JSONBuilder::JSONMap & map) const
{
    map.add("Node Type", magic_enum::enum_name(type));

    if (result_type)
        map.add("Result Type", result_type->getName());

    if (!result_name.empty())
        map.add("Result Name", result_name);

    if (column)
        map.add("Column", column->getName());

    if (function_base)
        map.add("Function", function_base->getName());

    if (type == ActionType::FUNCTION)
        map.add("Compiled", is_function_compiled);
}

UInt64 ActionsDAG::Node::getHash() const
{
    SipHash hash_state;
    updateHash(hash_state);
    return hash_state.get64();
}

namespace
{

UInt128 getSubtreeHash(
    const ActionsDAG::Node * root,
    std::unordered_map<const ActionsDAG::Node *, UInt128> & hashes,
    bool build_independent,
    const Block * input_header,
    bool with_variable_size_constant_values,
    bool for_autopr_plan_matching,
    const QueryFoldedConstantsCache * folded_constants)
{
    computeForNodes({root}, hashes, [&](const ActionsDAG::Node * node)
    {
        SipHash hash_state;
        node->updateOwnHash(
            hash_state, build_independent, input_header, with_variable_size_constant_values, for_autopr_plan_matching, folded_constants);
        hash_state.update(node->children.size());
        for (const auto * child : node->children)
            hash_state.update(hashes.at(child));
        return hash_state.get128();
    });
    return hashes.at(root);
}

}

void ActionsDAG::Node::updateHash(
    SipHash & hash_state,
    bool build_independent,
    const Block * input_header,
    bool with_variable_size_constant_values,
    bool for_autopr_plan_matching,
    const QueryFoldedConstantsCache * folded_constants) const
{
    std::unordered_map<const Node *, UInt128> hashes;
    hash_state.update(getSubtreeHash(
        this, hashes, build_independent, input_header, with_variable_size_constant_values, for_autopr_plan_matching, folded_constants));
}

void ActionsDAG::Node::updateOwnHash(
    SipHash & hash_state,
    bool build_independent,
    const Block * input_header,
    bool with_variable_size_constant_values,
    bool for_autopr_plan_matching,
    const QueryFoldedConstantsCache * folded_constants) const
{
    chassert(!folded_constants || build_independent);
    hash_state.update(type);

    /// A derived node's name is a label this build chose, not part of what the node computes - the type,
    /// the function and the children already say that - and it is branch-local: a query tree numbers its
    /// tables independently, so a composed name reads `in(__table1.x, ...)` in a shipped fragment and
    /// `in(__table2.x, ...)` in the plan enclosing it, which makes two identical reads hash differently
    /// and costs Auto-PR the query. A caller asking for a build-independent key gets those names dropped.
    ///
    /// An INPUT keeps its name, because the name is the only thing telling two same-typed inputs apart:
    /// drop it and `HAVING sum(a) > 5` and `HAVING sum(b) > 5` share a key, which then serves one
    /// predicate's row estimate to an unrelated one. The branch-local part of that name is exactly the
    /// index of the analyzer-generated table qualifier (`__table1.x` here, `__table2.x` there), so it is
    /// normalized away rather than dropped - see `normalizeGeneratedTableQualifiers`. There is no query
    /// tree at hand to tell a genuine qualifier from user text that looks like one, and none is needed:
    /// the type and (for a constant) the value are hashed too, so two nodes whose names normalize
    /// together stay apart on everything else.
    /// When the header it reads from is known, an INPUT found in it is identified by where it sits there and
    /// not by its name, as in `writeCacheKeyColumnName`: a position tells apart two inputs whose names
    /// normalize together (`__table1.id` and `__table2.id`, one column from each side of a join), and the
    /// name can spell a folded constant: a condition moved to PREWHERE reaches the step above the read as
    /// `greater(__table1.ts, 1798384111_DateTime)`. A name the header lacks is normalized.
    ///
    /// With no header the DAG sits at a read, where an INPUT is a physical column and its name is
    /// already the same in every build. Normalizing there would be all cost and no benefit: a column
    /// genuinely named `__table1.id` would be merged with one named `__table2.id`, and two different
    /// PREWHERE predicates would share a statistics entry.
    /// A lambda names a captured constant after its value: hashing that name would make the hash differ between executions.
    const bool name_spells_constant = folded_constants && type == ActionType::INPUT && column;
    const bool position_identifies = build_independent && type == ActionType::INPUT && input_header && input_header->has(result_name);
    if (!result_name.empty() && (!build_independent || type == ActionType::INPUT) && !name_spells_constant && !position_identifies)
    {
        const bool normalize = build_independent && !(type == ActionType::INPUT && !input_header);
        updateHashWithString(hash_state, normalize ? normalizeGeneratedTableQualifiers(result_name) : result_name);
    }

    if (build_independent && type == ActionType::INPUT && input_header)
        hash_state.update(position_identifies ? input_header->getPositionByName(result_name) : input_header->columns());

    if (result_type)
        updateHashWithString(hash_state, result_type->getName());

    if (function_base)
    {
        updateHashWithString(hash_state, function_base->getName());
        /// The name says nothing about the settings a function captured when it was built (a
        /// conversion captures how it parses), and two expressions that differ only in those are not
        /// the same expression.
        function_base->updateHash(hash_state);

        /// An index hint's predicate is in its own DAG, not in its name or children. Index analysis reads it, so it is
        /// part of what the node computes, also for a build-independent hash: two hints with other predicates select
        /// other granules.
        if (const auto * index_hint = FunctionIndexHint::tryGet(function_base))
            index_hint->getActions().updateHash(
                hash_state,
                build_independent,
                input_header,
                with_variable_size_constant_values,
                for_autopr_plan_matching,
                folded_constants);
    }

    if (function)
        updateHashWithString(hash_state, function->getName());

    /// A lambda's body is not in this node: `function_base->getName()` is only its signature, and the
    /// composed `result_name` that does carry it - `arrayExists(lambda(tuple(v), greater(v, 5)), a)` -
    /// is dropped in build-independent mode and replaced by that signature in a DAG built by
    /// `buildFilterActionsDAG`. Without this, `v -> v > 5` and `v -> v < 5` hash alike and one predicate's
    /// statistics or query condition cache entry is served to the other. So hash the capture and the body,
    /// mirroring what `serialize` writes.
    if (const auto * function_capture = typeid_cast<const FunctionCapture *>(function_base.get()))
        updateHashWithLambda(
            hash_state,
            function_capture->getCapture(),
            function_capture->getActionsDAGForSemanticAnalysis(),
            build_independent,
            input_header,
            with_variable_size_constant_values,
            for_autopr_plan_matching,
            folded_constants);

    /// The same lambda can arrive as the value of a constant column instead of as the node's function.
    if (column && result_type && WhichDataType(result_type).isFunction())
    {
        const IColumn * inner = column.get();
        if (const auto * column_const = typeid_cast<const ColumnConst *>(inner))
            inner = &column_const->getDataColumn();
        if (const auto * column_function = typeid_cast<const ColumnFunction *>(inner))
        {
            if (const auto * function_expression = typeid_cast<const FunctionExpression *>(column_function->getFunction().get()))
                updateHashWithLambda(
                    hash_state,
                    function_expression->getCapture(),
                    function_expression->getActionsDAGForSemanticAnalysis(),
                    build_independent,
                    input_header,
                    with_variable_size_constant_values,
                    for_autopr_plan_matching,
                    folded_constants);
        }
    }

    hash_state.update(is_deterministic_constant);

    if (column)
    {
        updateHashWithString(hash_state, column->getName());

        /// We must also hash the actual constant value, not just the column type name.
        /// Otherwise, two different constants with the same type and the same expression-based
        /// result_name (e.g. from CTE constant folding, or a folded `now()` / `randConstant`) would
        /// produce identical hashes, leading to query-condition-cache collisions and stale Auto-PR
        /// statistics reuse.
        ///
        /// The one exception is the join runtime-filter id carrier: its value is a per-plan-build
        /// rendezvous key (never a stable hash component), while its identity is the structural
        /// `_runtime_filter_<hash>` in `result_name` - hashed above in an exact hash, and dropped with
        /// every other derived name in a build-independent one, which leaves two carriers told apart by
        /// the DAG around them. Skipping only its value keeps the single-replica and parallel-replicas
        /// plan builds matching without dropping any other constant's value (it still serializes
        /// normally for distributed propagation).
        /// A folded constant is hashed as its source expression instead of its value, which changes between executions.
        if (auto source = folded_constants ? folded_constants->tryGetSource(*column) : 0)
            hash_state.update(source);
        else if (!is_runtime_filter_id && (with_variable_size_constant_values || isConstantValueInCacheKey(*this)))
            column->updateHashWithValue(0, hash_state);
        else if (!is_runtime_filter_id && for_autopr_plan_matching)
            updateHashWithConstantIdentity(*this, hash_state);

        /// A `Const(Set)` needs its identity added rather than its value skipped: `ColumnSet` is a dummy
        /// column, so the call above hashes nothing for it, and in build-independent mode its
        /// `__set_<hash>_<hash>` name is dropped along with every other derived name. Left at that, every
        /// `IN` over the same type shares one key and `a IN (SELECT k FROM t1)` is served the row estimate
        /// of `a IN (SELECT k FROM t2)`. `FutureSet::getHash` is the set's content-derived identity and is
        /// equal across builds by construction (`FutureSetFromSubquery` is moved between plans keeping
        /// it), so it discriminates two sets of the same type without depending on this build.
        if (build_independent && result_type && WhichDataType(result_type).isSet())
        {
            const IColumn * inner = column.get();
            if (const auto * column_const = typeid_cast<const ColumnConst *>(inner))
                inner = &column_const->getDataColumn();
            if (const auto * column_set = typeid_cast<const ColumnSet *>(inner))
            {
                if (const auto & future_set = column_set->getData())
                {
                    const auto set_hash = future_set->getHash();
                    hash_state.update(set_hash.low64);
                    hash_state.update(set_hash.high64);
                }
            }
        }
    }
}

UInt64 ActionsDAG::getOutputIdentity(
    const std::string & name,
    const Block * input_header,
    bool for_autopr_plan_matching,
    const QueryFoldedConstantsCache * folded_constants) const
{
    const auto * node = tryFindInOutputs(name);
    /// Every caller names an output of its own DAG - a filter column, an array-joined column - so a
    /// miss is a broken invariant, not a shape to support.
    chassert(node, fmt::format("No output named {} in the DAG", name));

    SipHash hash;
    if (node)
    {
        node->updateHash(
            hash,
            /*build_independent=*/true,
            input_header,
            /*with_variable_size_constant_values=*/false,
            for_autopr_plan_matching,
            folded_constants);
    }
    else
    {
        /// Do not return the hash of an empty state: it is one value shared by every DAG that misses,
        /// so unrelated plans would collapse onto a single cache key and be served each other's
        /// statistics. Mixing in a marker and the (normalized) name keeps a miss distinguishable.
        hash.update("<no such output>");
        hash.update(normalizeGeneratedTableQualifiers(name));
    }
    return hash.get64();
}

UInt64 ActionsDAG::getComputedOutputsHash(
    const Block & input_header, bool for_autopr_plan_matching, const QueryFoldedConstantsCache * folded_constants) const
{
    std::unordered_map<const Node *, UInt64> node_hashes;
    computeForNodes(outputs, node_hashes, [&](const Node * node) -> UInt64
    {
        if (node->type == ActionType::ALIAS)
        {
            chassert(node->children.size() == 1);
            return node_hashes.at(node->children.front());
        }
        else if (node->type == ActionType::INPUT)
        {
            SipHash hash;
            hash.update(node->type);
            char window[64];
            SipHashingWriteBuffer out(hash, sizeof(window), window);
            writeCacheKeyColumnName(node->result_name, &input_header, out);
            out.finalize();
            return hash.get64();
        }
        else
        {
            SipHash hash;
            node->updateOwnHash(
                hash,
                /*build_independent=*/true,
                &input_header,
                /*with_variable_size_constant_values=*/false,
                for_autopr_plan_matching,
                folded_constants);
            for (const auto * child : node->children)
                hash.update(node_hashes.at(child));
            return hash.get64();
        }
    });

    SipHash hash;
    hash.update(outputs.size());
    for (const auto * output : outputs)
        hash.update(node_hashes.at(output));
    return hash.get64();
}

UInt64 ActionsDAG::getHash() const
{
    SipHash hash;
    updateHash(hash);
    return hash.get64();
}

void ActionsDAG::updateHash(
    SipHash & hash_state,
    bool build_independent,
    const Block * input_header,
    bool with_variable_size_constant_values,
    bool for_autopr_plan_matching,
    const QueryFoldedConstantsCache * folded_constants) const
{
    std::unordered_map<const Node *, UInt128> hashes;
    hash_state.update(outputs.size());
    for (const auto * output : outputs)
        hash_state.update(getSubtreeHash(
            output,
            hashes,
            build_independent,
            input_header,
            with_variable_size_constant_values,
            for_autopr_plan_matching,
            folded_constants));
}

ActionsDAG::ActionsDAG(const NamesAndTypesList & inputs_)
{
    for (const auto & input : inputs_)
        outputs.push_back(&addInput(input.name, input.type));
}

ActionsDAG::ActionsDAG(const ColumnsWithTypeAndName & inputs_, bool duplicate_const_columns)
{
    for (const auto & input : inputs_)
    {
        const auto * input_const = input.column ? typeid_cast<const ColumnConst *>(input.column.get()) : nullptr;
        if (input_const && duplicate_const_columns)
        {
            addInput(input);

            /// Here we also add column.
            /// It will allow to remove input which is actually constant (after projection).
            /// Also, some transforms from query pipeline may randomly materialize constants,
            ///   without any respect to header structure. So, it is a way to drop materialized column and use
            ///   constant value from header.
            /// We cannot remove such input right now cause inputs positions are important in some cases.
            outputs.push_back(&addColumn(input_const->getPtr(), input.type, input.name));
        }
        else
            outputs.push_back(&addInput(input.name, input.type));
    }
}

ActionsDAG::Node ActionsDAG::createAlias(const Node & child, std::string alias)
{
    Node node;
    node.type = ActionType::ALIAS;
    node.result_type = child.result_type;
    node.result_name = std::move(alias);
    node.column = child.column;
    node.children.emplace_back(&child);

    return node;
}

ActionsDAG::Node & ActionsDAG::addNode(Node node)
{
    auto & res = nodes.emplace_back(std::move(node));
    if (res.type == ActionType::INPUT)
        inputs.emplace_back(&res);

    return res;
}

const ActionsDAG::Node & ActionsDAG::addInput(std::string name, DataTypePtr type)
{
    Node node;
    node.type = ActionType::INPUT;
    node.result_type = std::move(type);
    node.result_name = std::move(name);

    return addNode(std::move(node));
}

const ActionsDAG::Node & ActionsDAG::addInput(ColumnWithTypeAndName column)
{
    Node node;
    node.type = ActionType::INPUT;
    node.result_type = std::move(column.type);
    node.result_name = std::move(column.name);

    /// Only keep the column if it is a propagated constant.
    /// Non-const columns from block headers must not be stored in DAG nodes.
    if (const auto * column_const = column.column ? typeid_cast<const ColumnConst *>(column.column.get()) : nullptr)
        node.column = column_const->getPtr();

    return addNode(std::move(node));
}

const ActionsDAG::Node & ActionsDAG::addColumn(
    ColumnConstPtr column,
    DataTypePtr type,
    std::string name,
    bool is_deterministic_constant,
    bool is_masked_secret,
    bool is_runtime_filter_id)
{
    if (!column)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add column {} because it is nullptr", name);

    /// ColumnConst stored in ActionsDAG::Node carries the value but not the row count;
    /// the size is recomputed at execution. Normalize to size 0 here.
    if (!column->empty())
        column = ColumnConst::create(column->getDataColumnPtr(), 0);

    Node node;
    node.type = ActionType::COLUMN;
    node.result_type = std::move(type);
    node.result_name = std::move(name);
    node.column = std::move(column);
    node.is_deterministic_constant = is_deterministic_constant;
    node.is_masked_secret = is_masked_secret;
    node.is_runtime_filter_id = is_runtime_filter_id;

    return addNode(std::move(node));
}

const ActionsDAG::Node & ActionsDAG::addAlias(const Node & child, std::string alias)
{
    return addNode(createAlias(child, std::move(alias)));
}

const ActionsDAG::Node & ActionsDAG::addArrayJoin(const Node & child, std::string result_name)
{
    const auto & array_type = getArrayJoinDataType(child.result_type);
    if (!array_type)
        throw Exception(ErrorCodes::TYPE_MISMATCH, "ARRAY JOIN requires array argument");

    if (result_name.empty())
        result_name = "arrayJoin(" + child.result_name + ")";

    Node node;
    node.type = ActionType::ARRAY_JOIN;
    node.result_type = array_type->getNestedType();
    node.result_name = std::move(result_name);
    node.children.emplace_back(&child);

    return addNode(std::move(node));
}

const ActionsDAG::Node & ActionsDAG::addFunction(
    const FunctionOverloadResolverPtr & function,
    NodeRawConstPtrs children,
    std::string result_name)
{
    auto [arguments, all_const] = getFunctionArguments(children);

    auto constant_args = function->getArgumentsThatAreAlwaysConstant();
    for (size_t pos : constant_args)
    {
        if (pos >= children.size())
            continue;

        if (arguments[pos].column && isColumnConst(*arguments[pos].column))
            continue;

        /// Prefer the value the scalar subquery stands for: `build` below derives the result type
        /// from this column, so a default here declares a type that disagrees with the value
        /// execution will use (wrong scale/timezone, or a LOGICAL_ERROR on the type mismatch).
        if (auto column = tryGetScalarSubqueryPayload(children[pos], arguments[pos].type))
            arguments[pos].column = std::move(column);
        else if (isConstantFromScalarSubquery(children[pos]))
            arguments[pos].column = arguments[pos].type->createColumnConstWithDefaultValue(0);
    }

    auto function_base = function->build(arguments);
    return addFunctionImpl(
        function_base,
        std::move(children),
        std::move(arguments),
        std::move(result_name),
        function_base->getResultType(),
        all_const);
}

const ActionsDAG::Node & ActionsDAG::addFunction(
    const FunctionNode & function,
    NodeRawConstPtrs children,
    std::string result_name)
{
    auto [arguments, all_const] = getFunctionArguments(children);

    return addFunctionImpl(
        function.getFunction(),
        std::move(children),
        std::move(arguments),
        std::move(result_name),
        function.getResultType(),
        all_const);
}

const ActionsDAG::Node & ActionsDAG::addFunction(
    const FunctionBasePtr & function_base,
    NodeRawConstPtrs children,
    std::string result_name)
{
    auto [arguments, all_const] = getFunctionArguments(children);

    return addFunctionImpl(
        function_base,
        std::move(children),
        std::move(arguments),
        std::move(result_name),
        function_base->getResultType(),
        all_const);
}

static const ActionsDAG::Node & addCastImpl(
    ActionsDAG & dag,
    const ActionsDAG::Node & node_to_cast,
    const DataTypePtr & cast_type,
    std::string result_name,
    ContextPtr context,
    CastType cast_kind,
    std::optional<bool> fixed_string_to_string_strip_trailing_zeros = {})
{
    Field cast_type_constant_value(cast_type->getName());

    auto type = make_intrusive<DataTypeString>();
    ColumnConstPtr column = type->createColumnConst(0, cast_type_constant_value);
    auto name = calculateConstantActionNodeName(cast_type_constant_value);

    const auto * cast_type_constant_node = &dag.addColumn(std::move(column), std::move(type), std::move(name));
    ActionsDAG::NodeRawConstPtrs children = {&node_to_cast, cast_type_constant_node};
    auto func_base_cast = createInternalCast(
        ColumnWithTypeAndName{node_to_cast.result_type, node_to_cast.result_name},
        cast_type,
        cast_kind,
        {},
        context,
        InternalCastSettings{.fixed_string_to_string_strip_trailing_zeros = fixed_string_to_string_strip_trailing_zeros});

    return dag.addFunction(func_base_cast, std::move(children), std::move(result_name));
}

const ActionsDAG::Node & ActionsDAG::addCast(
    const Node & node_to_cast,
    const DataTypePtr & cast_type,
    std::string result_name,
    ContextPtr context,
    std::optional<bool> fixed_string_to_string_strip_trailing_zeros)
{
    return addCastImpl(
        *this,
        node_to_cast,
        cast_type,
        std::move(result_name),
        std::move(context),
        CastType::nonAccurate,
        fixed_string_to_string_strip_trailing_zeros);
}

const ActionsDAG::Node & ActionsDAG::addBooleanCondition(const Node & node, const DataTypePtr & result_type, ContextPtr context)
{
    const Node * res = &node;

    /// Only `Bool` is known to hold normalized values; a plain `UInt8` column can hold e.g. 2.
    /// `Nothing` has no values to normalize.
    auto nested_type = removeLowCardinalityAndNullable(node.result_type);
    if (!isBool(nested_type) && !isNothing(nested_type))
    {
        if (node.column)
        {
            /// A constant is normalized by a cast, which folds it here and adds no node to the plan.
            /// `and` cannot do it: it reads a constant through `FieldVisitorConvertToNumber`, which
            /// throws on a value like -0.5. Through `Bool`, because `CAST(256, 'UInt8')` is 0.
            DataTypePtr bool_type = DataTypeFactory::instance().get("Bool");
            if (isNullableOrLowCardinalityNullable(node.result_type))
                bool_type = makeNullable(bool_type);
            res = &addCast(*res, bool_type, {}, context);
        }
        else
        {
            /// `and(x, true)` for an expression: the optimizer reads a condition through the functions
            /// it knows, and a `_CAST` around one hides it from selectivity estimation.
            auto uint8_type = make_intrusive<DataTypeUInt8>();
            const auto & true_node = addColumn(uint8_type->createColumnConst(0, 1), uint8_type, "true");
            FunctionOverloadResolverPtr func_builder_and
                = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
            res = &addFunction(func_builder_and, {res, &true_node}, {});
        }
    }

    /// A NULL condition is not true, and casting a NULL to a non-Nullable type would throw.
    if (isNullableOrLowCardinalityNullable(res->result_type) && !canContainNull(*result_type))
    {
        if (!context)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Context is required to convert a Nullable condition to {}", result_type->getName());

        auto uint8_type = make_intrusive<DataTypeUInt8>();
        const auto & false_node = addColumn(uint8_type->createColumnConst(0, 0), uint8_type, "false");
        res = &addFunction(FunctionFactory::instance().get("ifNull", context), {res, &false_node}, {});
    }

    /// An already normalized condition is returned untouched: an extra `_CAST` around it hides the
    /// predicate from selectivity estimation. Once a node has been added, match `result_type` by name
    /// as well, because `Bool` compares equal to `UInt8` but prints `true` rather than 1.
    const bool converted = res != &node;
    if (converted ? res->result_type->getName() != result_type->getName() : !res->result_type->equals(*result_type))
        res = &addCast(*res, result_type, {}, context);

    return *res;
}

const ActionsDAG::Node & ActionsDAG::addAccurateCastOrNull(const Node & node_to_cast, const DataTypePtr & cast_type, std::string result_name, ContextPtr context)
{
    return addCastImpl(*this, node_to_cast, cast_type, std::move(result_name), std::move(context), CastType::accurateOrNull);
}

const ActionsDAG::Node & ActionsDAG::addFunctionImpl(
    const FunctionBasePtr & function_base,
    NodeRawConstPtrs children,
    ColumnsWithTypeAndName arguments,
    std::string result_name,
    DataTypePtr result_type,
    bool all_const)
{
    size_t num_arguments = children.size();

    Node node;
    node.type = ActionType::FUNCTION;
    node.children = std::move(children);

    node.function_base = function_base;
    node.result_type = result_type;
    node.function = node.function_base->prepare(arguments);

    tryFoldFunctionToConstant(node, arguments, all_const, /*best_effort=*/false);

    if (result_name.empty())
    {
        result_name = function_base->getName() + "(";
        for (size_t i = 0; i < num_arguments; ++i)
        {
            if (i)
                result_name += ", ";
            result_name += node.children[i]->result_name;
        }
        result_name += ")";
    }

    node.result_name = std::move(result_name);

    return addNode(std::move(node));
}

const ActionsDAG::Node & ActionsDAG::addPlaceholder(std::string name, DataTypePtr type)
{
    Node node;
    node.type = ActionType::PLACEHOLDER;
    node.result_type = std::move(type);
    node.result_name = std::move(name);
    /// Do NOT set node.column. PLACEHOLDER is a marker for a correlated column that will be
    /// rewritten to an INPUT by decorrelate(); its value is unknown at DAG construction time.
    /// Setting a synthetic default-valued ColumnConst would make functions over the
    /// placeholder eligible for constant folding (via getConstantResultForNonConstArguments
    /// and the all-arguments-constant path in evaluatePartialResult / updateHeader), baking
    /// the placeholder's default value (0 for UInt64, NULL for Nullable, ...) into headers
    /// and ActionsDAG nodes — silently producing wrong results for correlated subqueries.
    return addNode(std::move(node));
}

const ActionsDAG::Node & ActionsDAG::findInOutputs(const std::string & name) const
{
    if (const auto * node = tryFindInOutputs(name))
        return *node;

    throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Unknown identifier: '{}'", name);
}

const ActionsDAG::Node * ActionsDAG::tryFindInOutputs(const std::string & name) const
{
    for (const auto & node : outputs)
        if (node->result_name == name)
            return node;

    return nullptr;
}

ActionsDAG::NodeRawConstPtrs ActionsDAG::findInOutputs(const Names & names) const
{
    NodeRawConstPtrs required_nodes;
    required_nodes.reserve(names.size());

    std::unordered_map<std::string_view, const Node *> names_map;
    for (const auto * node : outputs)
        names_map[node->result_name] = node;

    for (const auto & name : names)
    {
        auto it = names_map.find(name);
        if (it == names_map.end())
            throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
                            "Unknown column: {}, there are only columns {}", name, dumpDAG());

        required_nodes.push_back(it->second);
    }

    return required_nodes;
}

void ActionsDAG::addOrReplaceInOutputs(const Node & node)
{
    bool replaced = false;
    for (auto & output_node : outputs)
    {
        if (output_node->result_name == node.result_name)
        {
            output_node = &node;
            replaced = true;
        }
    }

    if (!replaced)
        outputs.push_back(&node);
}

ActionsDAG::NodeRawConstPtrs ActionsDAG::getNodesPointers() const
{
    NodeRawConstPtrs result;
    result.reserve(nodes.size());
    for (const auto & node : nodes)
        result.push_back(&node);
    return result;
}

NamesAndTypesList ActionsDAG::getRequiredColumns() const
{
    NamesAndTypesList result;
    for (const auto & input_node : inputs)
        result.emplace_back(input_node->result_name, input_node->result_type);

    return result;
}

Names ActionsDAG::getRequiredColumnsNames() const
{
    Names result;
    result.reserve(inputs.size());

    for (const auto & input_node : inputs)
        result.emplace_back(input_node->result_name);

    return result;
}

ColumnsWithTypeAndName ActionsDAG::getResultColumns() const
{
    ColumnsWithTypeAndName result;
    result.reserve(outputs.size());

    for (const auto & node : outputs)
        result.emplace_back(node->column, node->result_type, node->result_name);

    return result;
}

NamesAndTypesList ActionsDAG::getNamesAndTypesList() const
{
    NamesAndTypesList result;
    for (const auto & node : outputs)
        result.emplace_back(node->result_name, node->result_type);

    return result;
}

Names ActionsDAG::getNames() const
{
    Names names;
    names.reserve(outputs.size());

    for (const auto & node : outputs)
        names.emplace_back(node->result_name);

    return names;
}

std::string ActionsDAG::dumpNames() const
{
    WriteBufferFromOwnString out;
    for (auto it = nodes.begin(); it != nodes.end(); ++it)
    {
        if (it != nodes.begin())
            out << ", ";
        out << it->result_name;
    }
    return out.str();
}

bool ActionsDAG::removeUnusedActions(const NameSet & required_names, bool allow_remove_inputs, bool allow_constant_folding)
{
    NodeRawConstPtrs required_nodes;
    required_nodes.reserve(required_names.size());

    NameSet added;
    for (const auto & node : outputs)
    {
        if (required_names.contains(node->result_name) && !added.contains(node->result_name))
        {
            required_nodes.push_back(node);
            added.insert(node->result_name);
        }
    }

    if (added.size() < required_names.size())
    {
        for (const auto & name : required_names)
            if (!added.contains(name))
                throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
                                "Unknown column: {}, there are only columns {}", name, dumpNames());
    }

    outputs.swap(required_nodes);

    if (removeUnusedActions(allow_remove_inputs, allow_constant_folding))
        return true;

    if (required_nodes.size() != outputs.size())
        return true;

    for (auto old_it = required_nodes.begin(), new_it = outputs.begin(); new_it != outputs.end(); ++old_it, ++new_it)
        if (*old_it != *new_it)
            return true;

    return false;
}

bool ActionsDAG::removeUnusedActions(const Names & required_names, bool allow_remove_inputs, bool allow_constant_folding)
{
    auto required_nodes = findInOutputs(required_names);
    outputs.swap(required_nodes);
    if (removeUnusedActions(allow_remove_inputs, allow_constant_folding))
        return true;

    if (required_nodes.size() != outputs.size())
        return true;

    for (auto old_it = required_nodes.begin(), new_it = outputs.begin(); new_it != outputs.end(); ++old_it, ++new_it)
        if (*old_it != *new_it)
            return true;

    return false;
}

namespace
{

/// Removes the nodes that are not reachable from `roots`, folding constants on the way.
bool removeUnreachableNodes(
    ActionsDAG::Nodes & nodes,
    ActionsDAG::NodeRawConstPtrs & inputs,
    const ActionsDAG::NodeRawConstPtrs & roots,
    bool allow_constant_folding,
    bool evaluate_constants)
{
    using Node = ActionsDAG::Node;
    using ActionType = ActionsDAG::ActionType;

    UnorderedSetWithMemoryTracking<const Node *> non_deterministic_nodes;
    AbslFlatHashSet<const Node *> required_nodes;
    required_nodes.reserve(nodes.size());
    bool has_folded_nodes = false;

    visitNodesPostOrder(roots, required_nodes, [&](const Node * visited_node)
    {
        auto * node = const_cast<Node *>(visited_node);

        if (!node->isDeterministic())
            non_deterministic_nodes.insert(node);
        else
        {
            for (const auto * child : node->children)
            {
                if (non_deterministic_nodes.contains(child))
                {
                    non_deterministic_nodes.insert(node);
                    break;
                }
            }
        }

        /// Best-effort evaluation of functions whose children have become constant.
        if (evaluate_constants && node->type == ActionType::FUNCTION && !node->column)
        {
            auto [arguments, all_const] = getFunctionArguments(node->children);
            node->function = node->function_base->prepare(arguments);
            tryFoldFunctionToConstant(*node, arguments, all_const, /*best_effort=*/true);
        }

        /// Constant folding. A lambda that captures nothing has no children, but its folded value is a
        /// constant like any other, and a FUNCTION node left behind would cross plan steps as a column.
        /// An INPUT is never folded: `ExpressionActions` binds each entry of `inputs` to a required column as an INPUT.
        if (allow_constant_folding && node->column
            && (!node->children.empty()
                || (node->type == ActionType::FUNCTION && WhichDataType(node->result_type).isFunction())))
        {
            node->type = ActionType::COLUMN;
            node->children.clear();
            node->is_deterministic_constant = !non_deterministic_nodes.contains(node);
            has_folded_nodes = true;
        }
    }, [](const Node *) { return false; });

    /// Folding cut some edges, so what is required is collected again after it.
    if (has_folded_nodes)
    {
        required_nodes.clear();
        required_nodes.reserve(nodes.size());
        visitNodesPostOrder(roots, required_nodes, [](const Node *) {}, [](const Node *) { return false; });
    }

    const auto erased_count = std::erase_if(nodes, [&](const Node & node) { return !required_nodes.contains(&node); });
    std::erase_if(inputs, [&](const Node * node) { return !required_nodes.contains(node); });

    return erased_count != 0;
}

}

bool ActionsDAG::removeUnusedActions(bool allow_remove_inputs, bool allow_constant_folding, bool evaluate_constants)
{
    NodeRawConstPtrs roots;
    roots.reserve(outputs.size() + (allow_remove_inputs ? 0 : inputs.size()));
    roots = outputs;

    /// We cannot remove arrayJoin because it changes the number of rows.
    for (auto & node : nodes)
        if (node.isArrayJoin())
            roots.push_back(&node);

    if (!allow_remove_inputs)
        for (const auto * input : inputs)
            if (input->type == ActionType::INPUT)
                roots.push_back(input);

    return removeUnreachableNodes(nodes, inputs, roots, allow_constant_folding, evaluate_constants);
}

bool ActionsDAG::removeUnusedActions(const UnorderedSetWithMemoryTracking<const Node *> & used_inputs, bool allow_constant_folding, bool evaluate_constants)
{
    NodeRawConstPtrs roots;
    roots.reserve(outputs.size() + used_inputs.size());
    roots = outputs;

    for (auto & node : nodes)
    {
        /// We cannot remove arrayJoin because it changes the number of rows.
        if (node.isArrayJoin())
            roots.push_back(&node);

        if (node.type == ActionType::INPUT && used_inputs.contains(&node))
            roots.push_back(&node);
    }

    return removeUnreachableNodes(nodes, inputs, roots, allow_constant_folding, evaluate_constants);
}


size_t ActionsDAG::removeNodes(const UnorderedSetWithMemoryTracking<const Node *> & to_remove)
{
    if (to_remove.empty())
        return 0;

    const auto required = findReachableNodes(outputs);

    size_t removed = std::erase_if(nodes, [&](const Node & n)
    {
        return to_remove.contains(&n) && !required.contains(&n);
    });
    if (removed > 0)
        removeUnusedActions(/*allow_remove_inputs=*/false);
    return removed;
}


void ActionsDAG::removeAliasesForFilter(const Node & filter_node)
{
    std::stack<Node *> stack;
    stack.push(const_cast<Node *>(&filter_node));

    UnorderedSetWithMemoryTracking<const Node *> visited;
    visited.insert(stack.top());

    while (!stack.empty())
    {
        auto * node = stack.top();
        stack.pop();
        for (auto & child : node->children)
        {
            while (child->type == ActionType::ALIAS)
                child = child->children.front();

            if (!visited.contains(child))
            {
                stack.push(const_cast<Node *>(child));
                visited.insert(child);
            }
        }
    }
}

namespace
{

/// dummy columns (ColumnSet for IN, ColumnFunction for lambdas) don't have a Field-representable value
bool hasDummyInside(const ColumnConstPtr & col)
{
    return col && col->getDataColumn().isDummy();
}

struct FoldResult
{
    ColumnConstPtr column;
    bool deterministic;
    /// A descendant `materialize` was stripped while producing this const. It must not be
    /// passed to an argument that the function requires to remain a `ColumnConst` at runtime.
    bool through_materialize;
    /// The fold result must render as `[HIDDEN]` when any folded constant is a masked secret,
    /// so the flag survives into the rebuilt COLUMN node (see `formatConstant`)
    bool masked_secret;
};

/// The DAG is deduplicated before folding (`tryMergeExpressions` calls `deduplicateSubtrees`), so a
/// node can be shared by many parents. Without memoization the walk would cost one visit per
/// incoming edge, which is exponential for a chain such as `x1 = and(x0, x0)`, `x2 = and(x1, x1)`, ...
using FoldCache = std::unordered_map<const ActionsDAG::Node *, std::optional<FoldResult>>;

/// These operators depend only on their argument values, rather than whether an argument is a
/// `ColumnConst` or a full column. Keep this list deliberately narrow: the generic constant-folding
/// contract does not cover functions that impose their own const-only requirement in `executeImpl`.
const std::unordered_set<std::string> & foldablePredicateFunctions()
{
    static const std::unordered_set<std::string> functions{
        "equals", "notEquals", "less", "greater", "lessOrEquals", "greaterOrEquals", "and", "or", "not",
        /// `xor` never short-circuits and reads its arguments by value only, the same shape as `not`
        "xor",
        /// `isNull` / `isNotNull` only look at the null map of their argument, so a `ColumnConst`
        /// and the materialized column it wraps give the same answer
        "isNull", "isNotNull"};
    return functions;
}

/// Fold a predicate: const COLUMN leaves, walk past alias/materialize, evaluate functions
/// over the folded constant arguments for the value-only predicate operators above.
///
/// This is ordinary constant folding, just performed after stripping `materialize`, so the same
/// contract applies: the function must be deterministic and `isSuitableForConstantFolding`.
/// If the evaluation throws, the predicate is left unfolded and runtime keeps its exact behavior,
/// including `short_circuit_function_evaluation` semantics for `and` / `or` arguments.
std::optional<FoldResult> tryFoldPredicate(const ActionsDAG::Node * node, FoldCache & cache);

std::optional<FoldResult> tryFoldPredicateImpl(const ActionsDAG::Node * node, FoldCache & cache)
{
    bool through_materialize = false;
    while (node)
    {
        if (node->type == ActionsDAG::ActionType::ALIAS && !node->children.empty())
        {
            node = node->children.front();
            continue;
        }
        if (node->type == ActionsDAG::ActionType::FUNCTION
            && node->function_base
            && node->function_base->getName() == "materialize"
            && node->children.size() == 1)
        {
            node = node->children.front();
            through_materialize = true;
            continue;
        }
        break;
    }
    if (!node)
        return std::nullopt;

    if (node->type == ActionsDAG::ActionType::COLUMN && node->column && !hasDummyInside(node->column))
        return FoldResult{node->column, node->is_deterministic_constant, through_materialize, node->is_masked_secret};

    if (node->type != ActionsDAG::ActionType::FUNCTION
        || !node->function_base
        || !node->function
        || !node->function_base->isDeterministic()
        || !node->function_base->isSuitableForConstantFolding()
        || !foldablePredicateFunctions().contains(node->function_base->getName()))
        return std::nullopt;

    try
    {
        ColumnsWithTypeAndName args;
        args.reserve(node->children.size());
        bool all_det = true;
        bool any_through_materialize = through_materialize;
        bool any_masked = false;
        const auto constant_arguments = node->function->getArgumentsThatAreAlwaysConstant();
        for (size_t i = 0; i != node->children.size(); ++i)
        {
            const auto * child = node->children[i];
            auto folded = tryFoldPredicate(child, cache);
            if (!folded)
                return std::nullopt;
            if (folded->through_materialize && std::ranges::find(constant_arguments, i) != constant_arguments.end())
                return std::nullopt;
            all_det = all_det && folded->deterministic;
            any_through_materialize = any_through_materialize || folded->through_materialize;
            any_masked = any_masked || folded->masked_secret;

            ColumnConstPtr col = folded->column;
            /// DAG consts are size 0, resize to 1 for `execute` (matches `getFunctionArguments`)
            if (col->empty())
                col = ColumnConst::create(col->getDataColumnPtr(), 1);
            args.push_back({col, child->result_type, child->result_name});
        }

        ColumnPtr result = node->function->execute(args, node->result_type, 1, true);
        const auto * column_const = result ? typeid_cast<const ColumnConst *>(result.get()) : nullptr;
        if (!column_const)
            return std::nullopt;

        /// keep the DAG convention of size-0 consts
        ColumnConstPtr canonical;
        if (column_const->empty())
            canonical = column_const->getPtr();
        else
            canonical = ColumnConst::create(column_const->getDataColumnPtr(), 0);
        return FoldResult{std::move(canonical), all_det, any_through_materialize, any_masked};
    }
    catch (...)
    {
        /// Swallowing the exception is Ok: the predicate is left unfolded, and evaluating it
        /// at runtime reproduces the exception (or not, under short-circuit evaluation)
        /// exactly as the query dictates
        return std::nullopt;
    }
}

std::optional<FoldResult> tryFoldPredicate(const ActionsDAG::Node * node, FoldCache & cache)
{
    if (auto it = cache.find(node); it != cache.end())
        return it->second;

    auto result = tryFoldPredicateImpl(node, cache);
    cache.emplace(node, result);
    return result;
}

/// same scalar can show up as different ColumnConst objects after merge
bool constColumnsEqual(const ColumnConstPtr & a, const ColumnConstPtr & b)
{
    if (a.get() == b.get())
        return true;
    if (!a || !b)
        return false;
    if (hasDummyInside(a) || hasDummyInside(b))
        return false;
    const IColumn & a_inner = a->getDataColumn();
    const IColumn & b_inner = b->getDataColumn();
    if (!typeidEquals(typeid(a_inner), typeid(b_inner)))
        return false;
    return a_inner.compareAt(0, 0, b_inner, /* nan_direction_hint */ 1) == 0;
}

bool isConstant(const ActionsDAG::Node & n)
{
    return n.column && !hasDummyInside(n.column);
}

class EquivalenceClasses
{
public:
    const ActionsDAG::Node * find(const ActionsDAG::Node * n) const
    {
        auto it = classes.find(n);
        if (it == classes.end())
            return n;
        if (it->second.representative == n)
            return n;
        const auto * root = find(it->second.representative);
        it->second.representative = root; /// path compression
        return root;
    }

    void unite(const ActionsDAG::Node * a, const ActionsDAG::Node * b)
    {
        const auto * ra = find(a);
        const auto * rb = find(b);
        if (ra == rb)
            return;

        auto & ca = ensure(ra);
        auto & cb = ensure(rb);

        /// alias should not be representative, rewriting alias.children through find would self-cycle
        const bool ra_alias = ra->type == ActionsDAG::ActionType::ALIAS;
        const bool rb_alias = rb->type == ActionsDAG::ActionType::ALIAS;

        const bool a_wins = (ra_alias != rb_alias) ? !ra_alias : ca.size >= cb.size;

        if (a_wins)
        {
            cb.representative = ra;
            ca.size += cb.size;
        }
        else
        {
            ca.representative = rb;
            cb.size += ca.size;
        }
    }

private:
    struct Class
    {
        const ActionsDAG::Node * representative;
        size_t size;
    };

    Class & ensure(const ActionsDAG::Node * n)
    {
        auto it = classes.find(n);
        if (it == classes.end())
            it = classes.emplace(n, Class{.representative = n, .size = 1}).first;
        return it->second;
    }

    mutable std::unordered_map<const ActionsDAG::Node *, Class> classes;
};

struct ConstantKey
{
    const ActionsDAG::Node * sample;
};

struct ConstantKeyHash
{
    size_t operator()(const ConstantKey & k) const
    {
        SipHash h;
        updateHashWithString(h, k.sample->result_type->getName());
        k.sample->column->updateHashWithValue(0, h);
        h.update(k.sample->is_masked_secret);
        return h.get64();
    }
};

struct ConstantKeyEqual
{
    bool operator()(const ConstantKey & a, const ConstantKey & b) const
    {
        /// a masked secret must not be collapsed onto an equal plain constant: the class
        /// representative would render the value instead of `[HIDDEN]` in plan dumps
        return a.sample->is_masked_secret == b.sample->is_masked_secret
            && isSameType(*a.sample->result_type, *b.sample->result_type)
            && constColumnsEqual(a.sample->column, b.sample->column);
    }
};

struct FunctionCandidate
{
    const ActionsDAG::Node * representative;
    std::vector<const ActionsDAG::Node *> arg_classes;
    UInt128 captured_hash;
};

EquivalenceClasses buildStructuralEquivalenceClasses(const ActionsDAG & dag)
{
    using ActionType = ActionsDAG::ActionType;
    using Node = ActionsDAG::Node;

    EquivalenceClasses ec;
    std::unordered_map<ConstantKey, const Node *, ConstantKeyHash, ConstantKeyEqual> constants;
    std::unordered_map<const FunctionCreator *, std::vector<FunctionCandidate>> functions_by_creator;

    for (const auto & node : dag.getNodes())
    {
        /// INPUT / PLACEHOLDER are positional, ARRAY_JOIN changes row count
        if (node.type == ActionType::INPUT
            || node.type == ActionType::PLACEHOLDER
            || node.isArrayJoin())
            continue;

        if (node.type == ActionType::ALIAS)
        {
            if (!node.children.empty())
                ec.unite(&node, node.children.front());
            continue;
        }

        /// `rand()` / `randConstant` and similar give different values per call
        if (!node.isDeterministic())
            continue;
        /// TODO (yariks5s): compare inner DAGs
        /// Lambda-typed values (like results of FunctionCapture) carry inner DAG we don't see
        if (node.result_type && WhichDataType(node.result_type).isFunction())
            continue;

        if (isConstant(node))
        {
            auto [it, inserted] = constants.try_emplace(ConstantKey{&node}, &node);
            if (!inserted)
                ec.unite(it->second, &node);
            continue;
        }

        if (node.type != ActionType::FUNCTION || !node.function_base)
            continue;

        const auto * factory_handle = node.function_base->getFactoryHandle();
        if (!factory_handle)
            continue;

        /// Calls built under different values of a setting they capture compute different values, see `IFunctionBase::updateHash`
        SipHash captured;
        node.function_base->updateHash(captured);
        const UInt128 captured_hash = captured.get128();

        /// for name-sensitive functions keep raw children so siblings already merged by ec
        /// do not drag the parent into the same class
        const bool look_through_aliases = node.function_base->isNameInsensitive();
        std::vector<const Node *> arg_classes;
        arg_classes.reserve(node.children.size());
        for (const auto * c : node.children)
        {
            if (look_through_aliases)
                arg_classes.push_back(ec.find(c));
            else
                arg_classes.push_back(c);
        }

        auto & candidates = functions_by_creator[factory_handle];

        /// don't rely on traversal order because some classes can be stale
        auto same_arg_classes = [&](const std::vector<const Node *> & lhs)
        {
            if (lhs.size() != arg_classes.size())
                return false;
            if (look_through_aliases)
            {
                for (size_t i = 0; i < lhs.size(); ++i)
                    if (ec.find(lhs[i]) != ec.find(arg_classes[i]))
                        return false;
            }
            else
            {
                for (size_t i = 0; i < lhs.size(); ++i)
                    if (lhs[i] != arg_classes[i])
                        return false;
            }
            return true;
        };

        bool merged = false;
        for (const auto & cand : candidates)
        {
            if (!cand.representative->result_type->equals(*node.result_type))
                continue;
            if (cand.captured_hash != captured_hash)
                continue;
            if (!same_arg_classes(cand.arg_classes))
                continue;
            ec.unite(cand.representative, &node);
            merged = true;
            break;
        }
        if (!merged)
            candidates.push_back({&node, std::move(arg_classes), captured_hash});
    }

    return ec;
}

}

void ActionsDAG::foldFilterPredicateThroughMaterialize(size_t & filter_output, bool & remove_filter_column, const Block & input_header)
{
    const auto it = outputs.begin() + filter_output;
    const Node * filter_node = *it;
    const auto & filter_column_name = filter_node->result_name;

    /// A prior optimizer pass may already have folded this filter. Replacing an
    /// existing const output with another const output makes the pass report a
    /// change on every iteration, exhausting the query-plan optimization limit.
    if (filter_node->type == ActionType::COLUMN && filter_node->column && isColumnConst(*filter_node->column))
        return;

    FoldCache fold_cache;
    auto folded = tryFoldPredicate(filter_node, fold_cache);
    if (!folded || !folded->column)
        return;

    /// Add a fresh const COLUMN and re-route the filter to it, leave the original predicate subtree intact so other
    /// parents that may share parts of it are unaffected - `removeUnusedActions` prunes the now-orphan subtree later.
    if (remove_filter_column)
    {
        const Node & new_const = addColumn(
            std::move(folded->column), filter_node->result_type,
            filter_node->result_name, folded->deterministic, folded->masked_secret);
        *it = &new_const;
        return;
    }

    const auto is_taken = [&](const std::string & name)
    {
        return input_header.has(name) || std::ranges::any_of(outputs, [&](const Node * output) { return output->result_name == name; });
    };

    std::string folded_name = filter_column_name + "_folded";
    for (size_t suffix = 1; is_taken(folded_name); ++suffix)
        folded_name = fmt::format("{}_folded_{}", filter_column_name, suffix);

    const Node & new_const = addColumn(
        std::move(folded->column), filter_node->result_type, folded_name, folded->deterministic, folded->masked_secret);
    filter_output = outputs.size();
    outputs.push_back(&new_const);
    remove_filter_column = true;
}

ColumnConstPtr ActionsDAG::tryFoldPredicateThroughMaterialize(const Node * node)
{
    FoldCache fold_cache;
    auto folded = tryFoldPredicate(node, fold_cache);
    return folded ? folded->column : nullptr;
}

void ActionsDAG::deduplicateSubtrees()
{
    auto ec = buildStructuralEquivalenceClasses(*this);

    for (auto & node : nodes)
    {
        /// name-sensitive functions read child names, so any rewrite has to keep the original name visible
        const bool preserve_arg_names =
            node.type == ActionType::FUNCTION
            && node.function_base
            && !node.function_base->isNameInsensitive();

        for (auto & child : node.children)
        {
            if (!preserve_arg_names)
            {
                child = ec.find(child);
                continue;
            }
            /// alias children already carry their own name, leave them as is
            if (child->type == ActionType::ALIAS)
                continue;
            const Node * canon = ec.find(child);
            if (canon == child)
                continue;
            /// when the canonical has a different name, wrap it so the function still sees the original
            if (canon->result_name == child->result_name)
                child = canon;
            else
                child = &addAlias(*canon, child->result_name);
        }
    }

    /// preserve output names with alias when canonical representative has a different name
    for (auto & out : outputs)
    {
        const Node * canon = ec.find(out);
        if (canon == out)
            continue;
        if (canon->result_name == out->result_name)
            out = canon;
        else
            out = &addAlias(*canon, out->result_name);
    }

    /// drop non-representative nodes and any orphans they leave behind
    removeUnusedActions(/*allow_remove_inputs=*/false);
}

ActionsDAG ActionsDAG::cloneSubDAG(const NodeRawConstPtrs & outputs, bool remove_aliases)
{
    UnorderedMapWithMemoryTracking<const Node *, const Node *> copy_map;
    return cloneSubDAG(outputs, copy_map, remove_aliases);
}

ActionsDAG ActionsDAG::cloneSubDAG(const NodeRawConstPtrs & outputs, NodeMapping & copy_map, bool remove_aliases)
{
    ActionsDAG actions;

    visitNodesPostOrder(
        outputs,
        [&](const Node * node)
        {
            auto & copy_node = copy_map[node];

            if (remove_aliases && node->type == ActionType::ALIAS)
                copy_node = copy_map[node->children.front()];
            else
                copy_node = &actions.nodes.emplace_back(*node);

            if (node->type == ActionType::INPUT)
                actions.inputs.push_back(copy_node);
        },
        [&](const Node * node) { return copy_map.contains(node); });

    for (auto & node : actions.nodes)
        for (auto & child : node.children)
            child = copy_map[child];

    for (const auto * output : outputs)
        actions.outputs.push_back(copy_map[output]);

    return actions;
}

void ActionsDAG::substitute(const std::unordered_map<const Node *, ColumnWithTypeAndName> & substitutions)
{
    if (substitutions.empty())
        return;

    /// Replace each matched node in-place with a constant COLUMN node.
    for (auto & node : nodes)
    {
        auto it = substitutions.find(&node);
        if (it == substitutions.end())
            continue;

        const auto & replacement = it->second;
        chassert(replacement.column && isColumnConst(*replacement.column));
        chassert(replacement.type->equals(*node.result_type));

        node.type = ActionType::COLUMN;
        node.column = typeid_cast<const ColumnConst *>(replacement.column.get())->getPtr();
        node.result_type = replacement.type;
        node.children.clear();
        node.function = nullptr;
        node.function_base = nullptr;
        node.is_deterministic_constant = true;
    }
}

void ActionsDAG::replaceWithAlias(const Node * node, const Node & source)
{
    auto & replaced = const_cast<Node &>(*node);
    replaced = createAlias(source, std::move(replaced.result_name));
}

void ActionsDAG::substituteInputForConsumersOnly(const std::string & input_name, const ColumnWithTypeAndName & replacement)
{
    auto it = std::ranges::find_if(inputs, [&](const Node * node) { return node->result_name == input_name; });
    if (it == inputs.end())
        return;

    const Node * input = *it;

    if (!replacement.column || !isColumnConst(*replacement.column))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Replacement for input {} must be a constant column", input_name);
    if (!replacement.type->equals(*input->result_type))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Replacement for input {} has type {} but the input has type {}",
            input_name,
            replacement.type->getName(),
            input->result_type->getName());

    const auto & constant = addColumn(
        typeid_cast<const ColumnConst *>(replacement.column.get())->getPtr(), replacement.type, replacement.name);

    for (auto & node : nodes)
    {
        for (auto & child : node.children)
        {
            if (child == input)
                child = &constant;
        }
    }
}

static ColumnWithTypeAndName executeActionForPartialResult(
    const ActionsDAG::Node * node,
    ColumnsWithTypeAndName arguments,
    size_t input_rows_count,
    bool only_constant_arguments)
{
    ColumnWithTypeAndName res_column;
    res_column.type = node->result_type;
    res_column.name = node->result_name;

    switch (node->type)
    {
        case ActionsDAG::ActionType::FUNCTION:
        {
            /// one row has no single array element
            if (input_rows_count && node->isArrayJoin())
                break;

            try
            {
                /// Do not fold when an argument's type differs from the type this node was resolved
                /// for. The comparison is exact, not wrapper-stripped: `isNullable` derives its value
                /// from the argument type alone, so a wrapper-only difference would give a wrong value
                /// with an unchanged result type.
                bool argument_types_drifted = false;
                const auto & expected_argument_types = node->function_base->getArgumentTypes();
                if (expected_argument_types.size() == arguments.size())
                {
                    for (size_t i = 0; i < arguments.size(); ++i)
                    {
                        if (!arguments[i].type || !expected_argument_types[i])
                            continue;
                        if (!arguments[i].type->equals(*expected_argument_types[i]))
                        {
                            argument_types_drifted = true;
                            break;
                        }
                    }
                }

                if (argument_types_drifted)
                {
                    /// An empty column of the declared type keeps header computation going; with one row
                    /// the column stays null, because callers read any non-null output as definitive.
                    /// `DataTypeFunction` (a captured lambda) is the one type here that cannot be
                    /// instantiated - it inherits `IDataTypeDummy::createColumn`, which throws
                    /// `NOT_IMPLEMENTED` - so it is left null too. (`DataTypeNothing` and `DataTypeSet`
                    /// share that base but do override `createColumn`.)
                    if (input_rows_count == 0 && !typeid_cast<const DataTypeFunction *>(res_column.type.get()))
                        res_column.column = res_column.type->createColumn();
                    break;
                }

                if (only_constant_arguments)
                    res_column.column = node->function->execute(arguments, res_column.type, input_rows_count, true);
                else
                    res_column.column = node->function_base->getConstantResultForNonConstArguments(arguments, res_column.type);

                /// Arguments did not drift (checked above), so a result-type mismatch here is a genuine
                /// function contract violation rather than an EXCHANGE TABLES race.
                if (res_column.column && !columnMatchesType(*res_column.column, *res_column.type))
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Unexpected return type from {}. Expected {}. Got {}",
                        node->function->getName(),
                        res_column.type->getName(),
                        res_column.column->getName());
            }
            catch (Exception & e)
            {
                std::string arguments_description;
                for (const auto & arg : arguments)
                {
                    if (!arguments_description.empty())
                        arguments_description += ", ";
                    arguments_description += arg.dumpStructure();
                }
                e.addMessage("while executing function {} on arguments {}", node->function->getName(), arguments_description);
                throw;
            }
            break;
        }

        case ActionsDAG::ActionType::ARRAY_JOIN:
        {
            auto key = arguments.at(0);

            /// Carry the ACTUAL nested type, as the `ALIAS` case below does and as
            /// `ExpressionActions::executeAction` does here: the declared `result_type` is stale, and
            /// keeping it would hide the difference from the `FUNCTION` check above. Runs before the
            /// early exits, which leave the column null but still hand the TYPE to the parent.
            if (const auto & key_array_type = getArrayJoinDataType(key.type))
                res_column.type = key_array_type->getNestedType();

            if (!key.column)
                break;

            /// arrayJoin changes the number of rows, which would break partial evaluation
            /// where other columns maintain input_rows_count. Skip it for non-header evaluation.
            if (input_rows_count > 0)
                break;

            key.column = key.column->convertToFullColumnIfConst();

            const auto * array = getArrayJoinColumnRawPtr(key.column);
            if (!array)
                throw Exception(ErrorCodes::TYPE_MISMATCH,
                                "ARRAY JOIN of not array nor map: {}", node->result_name);

            ColumnPtr data;
            if (input_rows_count < array->size())
                data = array->getDataInRange(0, input_rows_count);
            else
                data = array->getDataPtr();

            res_column.column = data;
            break;
        }

        case ActionsDAG::ActionType::COLUMN:
        {
            ColumnPtr column = node->column;
            if (input_rows_count != column->size())
                column = column->cloneResized(input_rows_count);

            res_column.column = std::move(column);
            break;
        }

        case ActionsDAG::ActionType::ALIAS:
        {
            /// Carry the argument's ACTUAL type, not just its column, as
            /// `ExpressionActions::executeAction` does: an alias never changes a value, so copying a
            /// drifted column under the stale declared type would hide the difference from the
            /// `FUNCTION` check above and a function behind the alias would still be executed on it.
            res_column.column = arguments.at(0).column;
            if (arguments.at(0).type)
                res_column.type = arguments.at(0).type;
            break;
        }

        case ActionsDAG::ActionType::INPUT:
        {
            break;
        }

        case ActionsDAG::ActionType::PLACEHOLDER:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to execute PLACEHOLDER action");
        }
    }

    return res_column;
}

Block ActionsDAG::updateHeader(const Block & header) const
{
    return updateHeader(header, bindInputsByNames(header));
}

ActionsDAG::InputPositions ActionsDAG::bindInputsByNames(const NodeRawConstPtrs & inputs, const Block & header)
{
    using inline_vector = InlinedVectorWithMemoryTracking<size_t, 7>; // 64B, holding max 7 size_t elements inlined
    AbslFlatHashMap<std::string_view, inline_vector> inputs_by_name;
    inputs_by_name.reserve(inputs.size());

    /// From the last to the first, so that the back of each list is the next input of the name.
    for (size_t index = inputs.size(); index != 0; --index)
        inputs_by_name[inputs[index - 1]->result_name].emplace_back(index - 1);

    InputPositions input_positions(inputs.size());
    for (size_t position = 0; position < header.columns(); ++position)
    {
        auto it = inputs_by_name.find(header.getByPosition(position).name);
        if (it == inputs_by_name.end() || it->second.empty())
            continue;

        input_positions[it->second.back()] = position;
        it->second.pop_back();
    }

    return input_positions;
}

Block ActionsDAG::updateHeader(const Block & header, const InputPositions & input_positions) const
{
    if (input_positions.size() != inputs.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "There are {} positions for the {} inputs of the DAG", input_positions.size(), inputs.size());

    IntermediateExecutionResult node_to_column;
    node_to_column.reserve(nodes.size());
    VectorWithMemoryTracking<bool> is_read(header.columns(), false);
    size_t num_read_positions = 0;
    for (size_t index = 0; index < inputs.size(); ++index)
    {
        if (!input_positions[index])
            continue;

        const size_t position = *input_positions[index];
        if (position >= header.columns() || is_read[position])
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Input {} of the DAG cannot read position {} of the header [{}]",
                inputs[index]->result_name, position, header.dumpNames());

        is_read[position] = true;
        ++num_read_positions;
        node_to_column[inputs[index]] = header.getByPosition(position);
    }

    ColumnsWithTypeAndName result_columns;
    try
    {
        result_columns = evaluatePartialResult(node_to_column, outputs, /* input_rows_count= */ 0, { .throw_on_error = true });
    }
    catch (Exception & e)
    {
        if (e.code() == ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK)
            e.addMessage("in block {}", header.dumpStructure());

        throw;
    }

    Block res;
    res.reserve(result_columns.size() + header.columns() - num_read_positions);
    for (auto & column : result_columns)
        res.insert(std::move(column));

    for (size_t position = 0; position < header.columns(); ++position)
        if (!is_read[position])
            res.insert(header.getByPosition(position));

    return res;
}

ActionsDAG::MatchedInputPositions ActionsDAG::matchInputNodesToHeader(const NodeRawConstPtrs & input_nodes, const Block & header)
{
    MatchedInputPositions result;

    using inline_vector = InlinedVectorWithMemoryTracking<size_t, 7>;
    AbslFlatHashMap<std::string_view, inline_vector> input_positions;

    for (size_t pos = input_nodes.size(); pos != 0; pos--)
        input_positions[input_nodes[pos - 1]->result_name].emplace_back(pos - 1);

    for (size_t pos = 0; pos < header.columns(); ++pos)
    {
        const auto & col = header.getByPosition(pos);
        auto it = input_positions.find(col.name);
        if (it != input_positions.end() && !it->second.empty())
        {
            result.matched.push_back(pos);
            it->second.pop_back();
        }
        else
        {
            result.passthrough.push_back(pos);
        }
    }

    return result;
}

ActionsDAG::MatchedInputPositions ActionsDAG::matchInputPositionsToHeader(const Block & header) const
{
    return matchInputNodesToHeader(inputs, header);
}

ColumnsWithTypeAndName ActionsDAG::evaluatePartialResult(
    IntermediateExecutionResult & node_to_column,
    const NodeRawConstPtrs & outputs,
    size_t input_rows_count,
    PartialEvaluationParameters params
)
{
    chassert(input_rows_count <= 1); /// evaluatePartialResult() should be used only to evaluate headers or constants

    ColumnsWithTypeAndName result_columns;
    result_columns.reserve(outputs.size());

    AbslFlatHashSet<const Node *> visited;
    visitNodesPostOrder(
        outputs,
        visited,
        [&](const Node * node)
        {
            if (node->type == ActionsDAG::ActionType::PLACEHOLDER)
            {
                /// PLACEHOLDER has no column (it stands for an unknown correlated value);
                /// produce a non-const empty/default column of the right type so that
                /// header computation can proceed, but downstream functions will not
                /// constant-fold against it (the column is not a ColumnConst).
                auto column = node->result_type->createColumn();
                if (input_rows_count != 0)
                    column = column->cloneResized(input_rows_count);
                node_to_column[node] = ColumnWithTypeAndName(
                    std::move(column),
                    node->result_type,
                    node->result_name);
                return;
            }

            ColumnsWithTypeAndName arguments(node->children.size());
            bool has_all_arguments = true;
            for (size_t i = 0; i < arguments.size(); ++i)
            {
                const auto * child = node->children[i];
                if (auto it = node_to_column.find(child); it != node_to_column.end())
                    arguments[i] = it->second;
                else
                    arguments[i] = ColumnWithTypeAndName{nullptr, child->result_type, child->result_name};

                if (!arguments[i].column)
                    has_all_arguments = false;
                if (!has_all_arguments && params.throw_on_error)
                    throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK, "Not found column {}", child->result_name);
            }

            if (node->type == ActionsDAG::ActionType::INPUT && params.throw_on_error)
                throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
                                "Not found column {}",
                                node->result_name);

            if (node->type != ActionsDAG::ActionType::INPUT)
            {
                if (node->type == ActionType::FUNCTION && params.skip_materialize && node->function_base->getName() == "materialize")
                {
                    node_to_column[node] = arguments.at(0);
                }

                if (has_all_arguments)
                    node_to_column[node] = executeActionForPartialResult(node, std::move(arguments), input_rows_count, true);
                else if (params.allow_unknown_function_arguments)
                    node_to_column[node] = executeActionForPartialResult(node, std::move(arguments), input_rows_count, false);
                else /// Recorded as unknown: a column-less entry.
                    node_to_column.try_emplace(node, ColumnWithTypeAndName{nullptr, node->result_type, node->result_name});
            }
        },
        [&](const Node * node) { return node_to_column.contains(node); });

    for (const auto * output_node : outputs)
    {
        auto it = node_to_column.find(output_node);
        if (it != node_to_column.end())
            result_columns.push_back(it->second);
        else
            result_columns.emplace_back(nullptr, output_node->result_type, output_node->result_name);
    }

    return result_columns;
}

ActionsDAG ActionsDAG::foldActionsByProjection(
    const UnorderedMapWithMemoryTracking<const Node *, const Node *> & new_inputs,
    const NodeRawConstPtrs & required_outputs,
    const UnorderedMapWithMemoryTracking<const Node *, const Node *> & substitutions,
    UnorderedMapWithMemoryTracking<const Node *, const Node *> * folded_inputs)
{
    ActionsDAG dag;
    UnorderedMapWithMemoryTracking<const Node *, const Node *> inputs_mapping;
    UnorderedMapWithMemoryTracking<const Node *, const Node *> mapping;
    struct Frame
    {
        const Node * node;
        size_t next_child = 0;
    };

    std::vector<Frame> stack;
    for (const auto * output : required_outputs)
    {
        if (mapping.contains(output))
            continue;

        stack.push_back({.node = output});
        while (!stack.empty())
        {
            auto & frame = stack.back();

            if (frame.next_child == 0)
            {
                auto it = new_inputs.find(frame.node);
                if (it != new_inputs.end())
                {
                    const auto & [new_input, rename] = *it;

                    auto & node = mapping[frame.node];

                    if (!node)
                    {
                        /// It is possible to have a few aliases on the same column.
                        /// We may want to replace all the aliases,
                        /// in this case they should have a single input as a child.
                        auto & mapped_input = inputs_mapping[rename];

                        if (!mapped_input)
                        {
                            bool should_rename = new_input->result_name != rename->result_name;
                            const auto & input_name = should_rename ? rename->result_name : new_input->result_name;
                            /// Use the projection node's type for the INPUT since the actual data
                            /// comes from the projection and has projection types. Using the query
                            /// node's type would create a mismatch between the header and the data.
                            /// For example, removeTrivialWrappers may strip materialize() from the
                            /// query, causing a match with a projection column that has different
                            /// LowCardinality wrapping.
                            mapped_input = &dag.addInput(input_name, rename->result_type);
                            if (folded_inputs)
                                folded_inputs->emplace(mapped_input, rename);
                            if (should_rename)
                                mapped_input = &dag.addAlias(*mapped_input, new_input->result_name);
                        }

                        node = mapped_input;
                    }

                    stack.pop_back();
                    continue;
                }

                if (auto substitution = substitutions.find(frame.node); substitution != substitutions.end())
                {
                    /// The node is computed as its substitute: fold the substitute first, then take its result.
                    const auto * substitute = substitution->second;
                    auto [folded_substitute, is_new] = mapping.emplace(substitute, nullptr);
                    if (is_new)
                    {
                        stack.push_back({.node = substitute});
                        continue;
                    }

                    const auto * folded = folded_substitute->second;
                    mapping[frame.node] = folded;
                    stack.pop_back();
                    continue;
                }
            }

            const auto & children = frame.node->children;

            while (frame.next_child < children.size() && !mapping.emplace(children[frame.next_child], nullptr).second)
                ++frame.next_child;

            if (frame.next_child < children.size())
            {
                const auto * child = children[frame.next_child];
                ++frame.next_child;
                stack.push_back({.node = child});
                continue;
            }

            if (frame.node->type == ActionType::INPUT)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Cannot fold actions for projection. Node {} requires input {} which does not belong to projection",
                    stack.front().node->result_name, frame.node->result_name);

            auto & node = dag.nodes.emplace_back(*frame.node);
            for (auto & child : node.children)
                child = mapping[child];

            mapping[frame.node] = &node;
            stack.pop_back();
        }
    }

    for (const auto * output : required_outputs)
    {
        /// Keep the names for outputs.
        /// Add an alias if the mapped node has a different result name.
        const auto * mapped_output = mapping[output];
        if (output->result_name != mapped_output->result_name)
            mapped_output = &dag.addAlias(*mapped_output, output->result_name);
        dag.outputs.push_back(mapped_output);
    }

    return dag;
}

void ActionsDAG::addAliases(const NamesWithAliases & aliases)
{
    std::unordered_map<std::string_view, size_t> names_map;
    size_t output_nodes_size = outputs.size();

    for (size_t i = 0; i < output_nodes_size; ++i)
        names_map[outputs[i]->result_name] = i;

    size_t aliases_size = aliases.size();

    NodeRawConstPtrs required_nodes;
    required_nodes.reserve(aliases_size);

    for (const auto & item : aliases)
    {
        auto it = names_map.find(item.first);
        if (it == names_map.end())
            throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
                            "Unknown column: {}, there are only columns {}", item.first, dumpNames());

        required_nodes.push_back(outputs[it->second]);
    }

    for (size_t i = 0; i < aliases_size; ++i)
    {
        const auto & item = aliases[i];
        const auto * child = required_nodes[i];

        if (!item.second.empty() && item.first != item.second)
        {
            Node node;
            node.type = ActionType::ALIAS;
            node.result_type = child->result_type;
            node.result_name = item.second;
            node.column = child->column;
            node.children.emplace_back(child);

            child = &addNode(std::move(node));
        }

        auto it = names_map.find(child->result_name);
        if (it == names_map.end())
        {
            names_map[child->result_name] = outputs.size();
            outputs.push_back(child);
        }
        else
            outputs[it->second] = child;
    }
}

void ActionsDAG::project(const NamesWithAliases & projection, const UnorderedSetWithMemoryTracking<const Node *> & keep_inputs)
{
    std::unordered_map<std::string_view, const Node *> names_map;
    for (const auto * output_node : outputs)
        names_map.emplace(output_node->result_name, output_node);

    outputs.clear();

    size_t projection_size = projection.size();
    outputs.reserve(projection_size);

    for (const auto & item : projection)
    {
        auto it = names_map.find(item.first);
        if (it == names_map.end())
            throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
                            "Unknown column: {}, there are only columns {}", item.first, dumpNames());

        outputs.push_back(it->second);
    }

    for (size_t i = 0; i < projection_size; ++i)
    {
        const auto & item = projection[i];
        auto & child = outputs[i];

        if (!item.second.empty() && item.first != item.second)
        {
            Node node;
            node.type = ActionType::ALIAS;
            node.result_type = child->result_type;
            node.result_name = item.second;
            node.column = child->column;
            node.children.emplace_back(child);

            child = &addNode(std::move(node));
        }
    }

    /// Forward keep_inputs as used_inputs so a constant input re-created as a free-standing COLUMN
    /// output by constant folding is not erased here: it must keep flowing as a required input.
    removeUnusedActions(keep_inputs);
}

ActionsDAG::InputPositions ActionsDAG::appendInputsForUnusedColumns(const Block & sample_block)
{
    std::unordered_map<std::string_view, std::list<size_t>> names_map;
    size_t num_columns = sample_block.columns();
    for (size_t pos = 0; pos < num_columns; ++pos)
        names_map[sample_block.getByPosition(pos).name].push_back(pos);

    InputPositions input_positions;
    input_positions.reserve(num_columns);
    for (const auto * input : inputs)
    {
        auto & positions = names_map[input->result_name];
        if (positions.empty())
            throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
                            "Not found column {} in block {}", input->result_name, sample_block.dumpStructure());

        input_positions.push_back(positions.front());
        positions.pop_front();
    }

    /// Append in `sample_block` order rather than in `names_map` traversal order. The latter depends on
    /// the hash of the column names, so the same DAG built over `__table1.*` and over `__table2.*` can
    /// order these inputs differently, and that order is observable: `serialize` writes node ids and the
    /// input list, which feeds the plan cache key (see `Node::updateHash`).
    std::vector<size_t> positions_to_append;
    for (const auto & [_, positions] : names_map)
        positions_to_append.insert(positions_to_append.end(), positions.begin(), positions.end());
    std::sort(positions_to_append.begin(), positions_to_append.end());

    for (auto pos : positions_to_append)
    {
        const auto & col = sample_block.getByPosition(pos);
        addInput(col.name, col.type);
        input_positions.push_back(pos);
    }

    return input_positions;
}

bool ActionsDAG::tryRestoreColumn(const std::string & column_name)
{
    for (const auto * output_node : outputs)
        if (output_node->result_name == column_name)
            return true;

    for (auto it = nodes.rbegin(); it != nodes.rend(); ++it)
    {
        auto & node = *it;
        if (node.result_name == column_name)
        {
            outputs.push_back(&node);
            return true;
        }
    }

    return false;
}

bool ActionsDAG::removeUnusedResult(const std::string & column_name)
{
    auto output_it = std::ranges::find_if(outputs, [&](const Node * node) { return node->result_name == column_name; });
    if (output_it == outputs.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Not found result {} in ActionsDAG\n{}", column_name, dumpDAG());

    /// The nodes the result is computed by, each the only child of the one before, down to an input or a column.
    std::vector<const Node *> chain;
    for (const Node * node = *output_it;; node = node->children.front())
    {
        if (node->children.size() > 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Result {} is not a chain of nodes down to an input or a column: {} has {} children\n{}",
                column_name, node->result_name, node->children.size(), dumpDAG());

        chain.push_back(node);
        if (node->children.empty())
            break;
    }

    outputs.erase(output_it);

    std::unordered_map<const Node *, size_t> uses;
    for (const auto & node : nodes)
        for (const auto * child : node.children)
            ++uses[child];
    for (const auto * output : outputs)
        ++uses[output];

    /// Remove the chain from the top while nothing else uses a node: another node, or an output of the same name or of
    /// another one.
    for (const auto * node : chain)
    {
        if (uses[node] != 0)
            return false;

        if (!node->children.empty())
            --uses[node->children.front()];

        if (node->type == ActionType::INPUT)
            std::erase(inputs, node);

        nodes.remove_if([&](const Node & candidate) { return &candidate == node; });
    }

    return true;
}

void ActionsDAG::removeFromOutputs(const std::string & node_name)
{
    auto it = std::find_if(
        outputs.begin(),
        outputs.end(),
        [&node_name](const Node * node)
        {
            return node->result_name == node_name;
        });

    if (it == outputs.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Not found node with {} in the outputs of ActionsDAG\n{}", node_name, dumpDAG());
    outputs.erase(it);

    removeUnusedActions(/*allow_remove_inputs=*/false);
}

void ActionsDAG::removeFromOutputs(const NameSet & node_names)
{
    NodeRawConstPtrs new_outputs;
    new_outputs.reserve(outputs.size());

    for (const auto * output : outputs)
        if (!node_names.contains(output->result_name))
            new_outputs.push_back(output);

    outputs = std::move(new_outputs);
}

ActionsDAG ActionsDAG::clone() const
{
    UnorderedMapWithMemoryTracking<const Node *, const Node *> old_to_new_nodes;
    return clone(old_to_new_nodes);
}

ActionsDAG ActionsDAG::clone(UnorderedMapWithMemoryTracking<const Node *, const Node *> & old_to_new_nodes) const
{
    ActionsDAG actions;

    for (const auto & node : nodes)
    {
        auto & copy_node = actions.nodes.emplace_back(node);
        old_to_new_nodes[&node] = &copy_node;
    }

    for (auto & node : actions.nodes)
        for (auto & child : node.children)
            child = old_to_new_nodes[child];

    for (const auto & output_node : outputs)
        actions.outputs.push_back(old_to_new_nodes[output_node]);

    for (const auto & input_node : inputs)
        actions.inputs.push_back(old_to_new_nodes[input_node]);

    return actions;
}

#if USE_EMBEDDED_COMPILER
void ActionsDAG::compileExpressions(
    size_t min_count_to_compile_expression,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & lazy_executed_nodes,
    std::shared_ptr<const ActionsDAG> * uncompiled_actions_dag)
{
    if (uncompiled_actions_dag)
        uncompiled_actions_dag->reset();

    compileFunctions(min_count_to_compile_expression, lazy_executed_nodes, uncompiled_actions_dag);
    removeUnusedActions(/*allow_remove_inputs = */ false);
}
#endif

std::string ActionsDAG::dumpDAG() const
{
    UnorderedMapWithMemoryTracking<const Node *, size_t> map;
    for (const auto & node : nodes)
    {
        size_t idx = map.size();
        map[&node] = idx;
    }

    WriteBufferFromOwnString out;
    for (const auto & node : nodes)
    {
        out << map[&node] << " : ";
        switch (node.type)
        {
            case ActionsDAG::ActionType::COLUMN:
                out << "COLUMN ";
                break;

            case ActionsDAG::ActionType::ALIAS:
                out << "ALIAS ";
                break;

            case ActionsDAG::ActionType::FUNCTION:
                out << "FUNCTION ";
                break;

            case ActionsDAG::ActionType::ARRAY_JOIN:
                out << "ARRAY JOIN ";
                break;

            case ActionsDAG::ActionType::INPUT:
                out << "INPUT ";
                break;

            case ActionsDAG::ActionType::PLACEHOLDER:
                out << "PLACEHOLDER ";
                break;
        }

        out << "(";
        for (size_t i = 0; i < node.children.size(); ++i)
        {
            if (i)
                out << ", ";
            out << map[node.children[i]];
        }
        out << ")";

        out << " " << (node.column ? node.column->getName() : "(no column)");
        out << " " << (node.result_type ? node.result_type->getName() : "(no type)");
        out << " " << (!node.result_name.empty() ? node.result_name : "(no name)");

        if (node.function_base)
            out << " [" << node.function_base->getName() << "]";

        if (node.is_function_compiled)
            out << " [compiled]";

        out << "\n";
    }

    out << "Output nodes:";
    for (const auto * node : outputs)
        out << ' ' << map[node];
    out << '\n';

    return out.str();
}

bool ActionsDAG::hasCorrelatedColumns() const noexcept
{
    for (const auto & node : nodes)
        if (node.type == ActionType::PLACEHOLDER)
            return true;

    return false;
}

bool ActionsDAG::hasArrayJoin() const noexcept
{
    return std::ranges::any_of(nodes, &Node::isArrayJoin);
}

/// Whether the node is not deterministic within the query (`rand`) or is stateful (`rowNumberInAllBlocks`),
/// so that evaluating it a different number of times changes the result. A lambda counts as such when its
/// body has such a function.
static bool isNonDeterministicOrStateful(const ActionsDAG::Node & node)
{
    return !allNodeFunctions(
        node, [](const IFunctionBase & function) { return function.isDeterministicInScopeOfQuery() && !function.isStateful(); });
}

bool ActionsDAG::hasStatefulFunctions() const
{
    for (const auto & node : nodes)
        if (!allNodeFunctions(node, [](const IFunctionBase & function) { return !function.isStateful(); }))
            return true;

    return false;
}

bool ActionsDAG::hasNonDeterministicOrStatefulFunctions() const
{
    return std::ranges::any_of(nodes, isNonDeterministicOrStateful);
}

bool ActionsDAG::hasBlockDependentFunctions() const
{
    for (const auto & node : nodes)
        if (!allNodeFunctions(node, [](const IFunctionBase & function) { return !function.isBlockDependent(); }))
            return true;

    return false;
}

bool ActionsDAG::trivial() const noexcept
{
    for (const auto & node : nodes)
        if (node.type == ActionType::FUNCTION || node.type == ActionType::ARRAY_JOIN)
            return false;

    return true;
}

void ActionsDAG::assertDeterministic() const
{
    for (const auto & node : nodes)
        if (!node.isDeterministic())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Expression must be deterministic but it contains non-deterministic part `{}`", node.result_name);
}

bool ActionsDAG::hasNonDeterministic() const
{
    for (const auto & node : nodes)
        if (!node.isDeterministic())
            return true;
    return false;
}

bool ActionsDAG::hasNodesToFold() const
{
    return std::ranges::any_of(nodes, [](const Node & node) { return node.column && !node.children.empty(); });
}

namespace
{

bool dagHasUnsafeFunction(const ActionsDAG & dag, const std::function<bool(const IFunctionBase &)> & is_unsafe)
{
    for (const auto & node : dag.getNodes())
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION && is_unsafe(*node.function_base))
            return true;
        if (ActionsDAG::hasUnsafeHiddenLambdaBody(node, is_unsafe))
            return true;
    }

    return false;
}

/// A lambda that captures only constants is itself folded to a constant, which holds the lambda object
/// rather than a computed value: the body still runs, and its captures can hold further lambdas.
bool foldedLambdaHasUnsafeFunction(const IColumn & column, const std::function<bool(const IFunctionBase &)> & is_unsafe)
{
    const auto * column_function = typeid_cast<const ColumnFunction *>(&column);
    if (!column_function)
        return false;

    const auto * expression = typeid_cast<const FunctionExpression *>(column_function->getFunction().get());
    if (expression && dagHasUnsafeFunction(expression->getAcionsDAG(), is_unsafe))
        return true;

    for (const auto & captured : column_function->getCapturedColumns())
        if (const auto * captured_constant = typeid_cast<const ColumnConst *>(captured.column.get()))
            if (foldedLambdaHasUnsafeFunction(captured_constant->getDataColumn(), is_unsafe))
                return true;

    return false;
}

}

bool ActionsDAG::hasUnsafeHiddenLambdaBody(const Node & node, const std::function<bool(const IFunctionBase &)> & is_unsafe)
{
    const Node * lambda = &node;
    while (lambda->type == ActionType::ALIAS)
        lambda = lambda->children.front();

    if (lambda->type == ActionType::FUNCTION)
    {
        const auto * function_capture = typeid_cast<const FunctionCapture *>(lambda->function_base.get());
        return function_capture && dagHasUnsafeFunction(function_capture->getAcionsDAG(), is_unsafe);
    }

    if (lambda->type == ActionType::COLUMN && lambda->column)
        return foldedLambdaHasUnsafeFunction(lambda->column->getDataColumn(), is_unsafe);

    return false;
}

UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> ActionsDAG::getInputsReadByRepresentation(
    const Node & root, NodeRawConstPtrs * outermost_readers, bool runtime_filters_read_value)
{
    return getInputsReadByRepresentation(NodeRawConstPtrs{&root}, outermost_readers, runtime_filters_read_value);
}

UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> ActionsDAG::getInputsReadByRepresentation(
    const NodeRawConstPtrs & roots, NodeRawConstPtrs * outermost_readers, bool runtime_filters_read_value)
{
    /// A lambda body reads the call's arguments too: the ones it does not capture arrive as formal parameters.
    static constexpr auto is_representation_read = [](const IFunctionBase & function) { return !function.isDeterministic(); };
    auto call_reads_representation = [](const Node * node)
    {
        if (hasUnsafeHiddenLambdaBody(*node, is_representation_read))
            return true;
        for (const auto * argument : node->children)
            if (hasUnsafeHiddenLambdaBody(*argument, is_representation_read))
                return true;
        return false;
    };

    UnorderedSetWithMemoryTracking<const Node *> result;
    std::vector<std::pair<const Node *, bool>> to_visit;
    for (const auto * root : roots)
        to_visit.emplace_back(root, false);
    std::unordered_set<const Node *> visited_reading_value;
    std::unordered_set<const Node *> visited_reading_representation;
    std::unordered_set<const Node *> readers_seen;
    while (!to_visit.empty())
    {
        auto [node, reads_representation] = to_visit.back();
        to_visit.pop_back();

        /// The lookup itself reads the value of the key; the functions that compute the key are checked as usual.
        const bool is_runtime_filter_reading_value = runtime_filters_read_value
            && node->type == ActionType::FUNCTION && node->function_base->getName() == "__applyFilter";

        if (!reads_representation && ((!node->isDeterministic() && !is_runtime_filter_reading_value) || call_reads_representation(node)))
        {
            reads_representation = true;
            if (outermost_readers && readers_seen.insert(node).second)
                outermost_readers->push_back(node);
        }
        auto & visited = reads_representation ? visited_reading_representation : visited_reading_value;
        if (!visited.insert(node).second)
            continue;

        if (reads_representation && node->type == ActionType::INPUT)
            result.insert(node);

        for (const auto * child : node->children)
            to_visit.emplace_back(child, reads_representation);
    }
    return result;
}

bool ActionsDAG::hasInputNameShadowedByComputedNode() const
{
    std::unordered_set<std::string_view> input_names;
    for (const auto * input : inputs)
        input_names.insert(input->result_name);

    for (const auto & node : nodes)
        if (node.type != ActionType::INPUT && input_names.contains(node.result_name))
            return true;

    return false;
}

void ActionsDAG::decorrelate()
{
    for (auto & node : nodes)
    {
        if (node.type == ActionType::PLACEHOLDER)
        {
            node.type = ActionType::INPUT;
            node.column = nullptr;
            inputs.emplace_back(&node);
        }
    }
}

void ActionsDAG::addMaterializingOutputActions(bool materialize_sparse)
{
    for (auto & output_node : outputs)
        output_node = &materializeNode(*output_node, materialize_sparse);
}

const ActionsDAG::Node & ActionsDAG::materializeNodeWithoutRename(const Node & node, bool materialize_sparse)
{
    FunctionPtr func_materialize;
    if (materialize_sparse)
        func_materialize = std::make_shared<FunctionMaterialize<true>>();
    else
        func_materialize = std::make_shared<FunctionMaterialize<false>>();

    FunctionOverloadResolverPtr func_builder_materialize = std::make_unique<FunctionToOverloadResolverAdaptor>(std::move(func_materialize));

    return addFunction(func_builder_materialize, {&node}, {});
}

const ActionsDAG::Node & ActionsDAG::materializeNode(const Node & node, bool materialize_sparse)
{
    const auto & func = materializeNodeWithoutRename(node, materialize_sparse);
    return addAlias(func, node.result_name);
}

void ActionsDAG::removeTrivialWrappers()
{
    auto is_trivial_wrapper = [](const Node * node)
    {
        return node->type == ActionType::FUNCTION && node->children.size() == 1
            && (node->function_base->getName() == "materialize" || node->function_base->getName() == "identity");
    };

    for (auto & node : nodes)
        for (auto & child : node.children)
            while (is_trivial_wrapper(child))
                child = child->children[0];

    for (auto *& output : outputs)
    {
        if (is_trivial_wrapper(output))
        {
            auto original_name = output->result_name;
            while (is_trivial_wrapper(output))
                output = output->children[0];

            if (output->result_name != original_name)
                output = &addAlias(*output, original_name);
        }
    }

    removeUnusedActions();
}

/// Whether the constants `lhs` and `rhs` of the same type are the same value. When `tryIsSameValue` does not know, e.g. for a
/// decoded `DateTime` in `Dynamic`, `compareAt` decides: the constants come from the same query, and the check only finds a
/// constant of the result that does not come from the source.
static bool isSameConstantValue(const IColumn & lhs, const IDataType & lhs_type, const IColumn & rhs, const IDataType & rhs_type)
{
    if (const auto is_same_value = tryIsSameValue(lhs, lhs_type, 0, rhs, rhs_type, 0))
        return *is_same_value;
    const auto & lhs_data = isColumnConst(lhs) ? assert_cast<const ColumnConst &>(lhs).getDataColumn() : lhs;
    const auto & rhs_data = isColumnConst(rhs) ? assert_cast<const ColumnConst &>(rhs).getDataColumn() : rhs;
    return lhs_type.equals(rhs_type) && lhs_data.compareAt(0, 0, rhs_data, /*nan_direction_hint=*/1) == 0;
}

ActionsDAG ActionsDAG::makeConvertingActions(
    const ColumnsWithTypeAndName & source,
    const ColumnsWithTypeAndName & result,
    MatchColumnsMode mode,
    ContextPtr context,
    bool ignore_constant_values,
    bool add_cast_columns,
    NameToNameMap * new_names,
    NameSet * columns_contain_compiled_function,
    bool materialize_constants,
    const std::vector<bool> * nulls_from_source_only,
    std::optional<bool> fixed_string_to_string_strip_trailing_zeros)
{
    size_t num_input_columns = source.size();
    size_t num_result_columns = result.size();
    chassert(!nulls_from_source_only || nulls_from_source_only->size() == num_result_columns);

    if (mode == MatchColumnsMode::Position && num_input_columns != num_result_columns)
        throw Exception(ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH, "Number of columns doesn't match (source: {} and result: {})", num_input_columns, num_result_columns);

    if (add_cast_columns && mode != MatchColumnsMode::Name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Converting with add_cast_columns supported only for MatchColumnsMode::Name");

    ActionsDAG actions_dag(source);
    NodeRawConstPtrs projection(num_result_columns);

    FunctionOverloadResolverPtr func_builder_materialize = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionMaterialize<false>>());

    std::unordered_map<std::string_view, std::list<size_t>> inputs;
    if (mode == MatchColumnsMode::Name)
    {
        size_t input_nodes_size = actions_dag.inputs.size();
        for (size_t pos = 0; pos < input_nodes_size; ++pos)
            inputs[actions_dag.inputs[pos]->result_name].push_back(pos);
    }

    for (size_t result_col_num = 0; result_col_num < num_result_columns; ++result_col_num)
    {
        const auto & res_elem = result[result_col_num];
        const Node * src_node = nullptr;
        const Node * dst_node = nullptr;

        switch (mode)
        {
            case MatchColumnsMode::Position:
            {
                src_node = dst_node = actions_dag.inputs[result_col_num];
                break;
            }

            case MatchColumnsMode::Name:
            {
                auto & input = inputs[res_elem.name];
                if (input.empty())
                {
                    const auto * res_const = typeid_cast<const ColumnConst *>(res_elem.column.get());
                    if (ignore_constant_values && res_const)
                        src_node = dst_node = &actions_dag.addColumn(res_const->getPtr(), res_elem.type, res_elem.name);
                    else
                        throw Exception(ErrorCodes::THERE_IS_NO_COLUMN,
                                        "Cannot find column `{}` in source stream, there are only columns: [{}]",
                                        res_elem.name, Block(source).dumpNames());
                }
                else
                {
                    src_node = dst_node = actions_dag.inputs[input.front()];
                    input.pop_front();
                }
                break;
            }
        }

        /// Check constants.
        const auto * res_const = typeid_cast<const ColumnConst *>(res_elem.column.get());
        bool check_constant_value = false;
        if (res_const)
        {
            if (dst_node->column)
            {
                if (ignore_constant_values)
                    dst_node = &actions_dag.addColumn(res_const->getPtr(), res_elem.type, res_elem.name);
                else
                    check_constant_value = true;
            }
            else if (columns_contain_compiled_function && columns_contain_compiled_function->contains(res_elem.name))
            {
                /// It may happen when JIT compilation is enabled that source column is constant and destination column is not constant.
                /// e.g. expression "and(equals(materialize(null::Nullable(UInt64)), null::Nullable(UInt64)), equals(null::Nullable(UInt64), null::Nullable(UInt64)))"
                /// compiled expression is "and(equals(input: Nullable(UInt64), null), null). Partial evaluation of the compiled expression isn't able to infer that the result column is constant.
                /// It causes inconsistency between pipeline header(source column is not constant) and output header of ExpressionStep(destination column is constant).
                /// So we need to convert non-constant column to constant column under this condition.
                dst_node = &actions_dag.addColumn(res_const->getPtr(), res_elem.type, res_elem.name);
            }
            else
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot convert column `{}` because it is non constant in source stream but must be constant in result",
                    res_elem.name);
        }

        /// Add CAST function to convert into result type if needed.
        if (!res_elem.type->equals(*dst_node->result_type))
        {
            auto string_type = make_intrusive<DataTypeString>();
            auto type_name = res_elem.type->getName();
            auto type_const = string_type->createColumnConst(0, type_name);

            const auto * right_arg = &actions_dag.addColumn(std::move(type_const), std::move(string_type), std::move(type_name));
            const auto * left_arg = dst_node;

            CastDiagnostic diagnostic = {dst_node->result_name, res_elem.name};
            ColumnWithTypeAndName left_column{nullptr, dst_node->result_type, {}};
            auto func_base_cast = createInternalCast(
                std::move(left_column),
                res_elem.type,
                CastType::nonAccurate,
                std::move(diagnostic),
                context,
                InternalCastSettings{.fixed_string_to_string_strip_trailing_zeros = fixed_string_to_string_strip_trailing_zeros},
                nulls_from_source_only && (*nulls_from_source_only)[result_col_num]);

            NodeRawConstPtrs children = { left_arg, right_arg };
            dst_node = &actions_dag.addFunction(func_base_cast, std::move(children), {});
        }

        /// The constant of the source is converted to the type of the result: the `CAST` of a constant is folded to a constant.
        /// It must be the same value as the constant of the result, which the next steps can use instead of the column.
        if (check_constant_value
            && (!dst_node->column || !isSameConstantValue(*res_const, *res_elem.type, *dst_node->column, *dst_node->result_type)))
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Cannot convert column `{}` because it is constant but values of constants are different in source and result",
                res_elem.name);

        if (materialize_constants && dst_node->column && !(res_elem.column && isColumnConst(*res_elem.column)))
        {
            NodeRawConstPtrs children = {dst_node};
            dst_node = &actions_dag.addFunction(func_builder_materialize, std::move(children), {});
        }

        if (dst_node->result_name != res_elem.name)
        {
            if (add_cast_columns)
            {
                if (inputs.contains(dst_node->result_name))
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot convert column `{}` to `{}` because other column have same name",
                                    res_elem.name, dst_node->result_name);
                if (new_names)
                    new_names->emplace(res_elem.name, dst_node->result_name);

                /// Leave current column on same place, add converted to back
                projection[result_col_num] = src_node;
                projection.push_back(dst_node);
            }
            else
            {
                dst_node = &actions_dag.addAlias(*dst_node, res_elem.name);
                projection[result_col_num] = dst_node;
            }
        }
        else
        {
            projection[result_col_num] = dst_node;
        }
    }

    actions_dag.outputs.swap(projection);
    actions_dag.removeUnusedActions(false);

    return actions_dag;
}

ActionsDAG ActionsDAG::makeAddingColumnActions(ColumnConstPtr column, DataTypePtr type, std::string name)
{
    ActionsDAG adding_column_action;
    FunctionOverloadResolverPtr func_builder_materialize
        = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionMaterialize<true>>());

    const auto * column_node = &adding_column_action.addColumn(std::move(column), std::move(type), name);
    NodeRawConstPtrs inputs = {column_node};
    const auto & function_node = adding_column_action.addFunction(func_builder_materialize, std::move(inputs), {});
    const auto & alias_node = adding_column_action.addAlias(function_node, std::move(name));

    adding_column_action.outputs.push_back(&alias_node);
    return adding_column_action;
}

ActionsDAG ActionsDAG::makeAddingConstantColumnActions(const std::string & name, const DataTypePtr & type, const Field & value)
{
    return makeAddingColumnActions(type->createColumnConst(0, value), type, name);
}

ActionsDAG ActionsDAG::merge(ActionsDAG && first, ActionsDAG && second)
{
    first.mergeInplace(std::move(second));

    /// Some actions could become unused. Do not drop inputs to preserve the header.
    first.removeUnusedActions(false);

    return std::move(first);
}

void ActionsDAG::mergeInplace(ActionsDAG && second)
{
    UnorderedMapWithMemoryTracking<const Node *, const Node *> inputs_map;
    mergeInplace(std::move(second), inputs_map, false);
}

/// An implied hint in `second_nodes` reads the outputs of the first DAG by name, like the inputs of the second DAG:
/// rebind it to what computes them, or drop it if a name has another type there.
static void rebindImpliedIndexHints(ActionsDAG::Nodes & second_nodes, const ActionsDAG::NodeRawConstPtrs & first_outputs)
{
    std::unordered_map<std::string_view, const ActionsDAG::Node *> first_output_by_name;
    for (auto & node : second_nodes)
    {
        if (node.type != ActionsDAG::ActionType::FUNCTION)
            continue;
        const auto * index_hint = FunctionIndexHint::tryGet(node.function_base);
        if (!index_hint || !index_hint->isImplied())
            continue;

        if (first_output_by_name.empty())
            for (const auto * output_node : first_outputs)
                first_output_by_name.emplace(output_node->result_name, output_node);

        ActionsDAG::NodeRawConstPtrs sources;
        bool renamed = false;
        bool retyped = false;
        for (const auto * hint_input : index_hint->getActions().getInputs())
        {
            auto it = first_output_by_name.find(hint_input->result_name);
            if (it == first_output_by_name.end())
                continue;
            sources.push_back(it->second);
            renamed |= it->second->type != ActionsDAG::ActionType::INPUT;
            retyped |= !it->second->result_type->equals(*hint_input->result_type);
        }
        if (!renamed && !retyped)
            continue;

        ActionsDAG rebound_actions;
        if (!retyped)
        {
            auto prefix = ActionsDAG::cloneSubDAG(sources, /*remove_aliases=*/ false);
            if (!prefix.hasArrayJoin() && !prefix.hasNonDeterministic())
                rebound_actions = ActionsDAG::merge(std::move(prefix), index_hint->getActions().clone());
        }

        auto rebound = std::make_shared<FunctionIndexHint>();
        rebound->setActions(std::move(rebound_actions));
        rebound->setImplied(true);
        node.function_base = FunctionToOverloadResolverAdaptor(std::move(rebound)).build({});
        node.function = node.function_base->prepare({});
    }
}

void ActionsDAG::mergeInplace(ActionsDAG && second, UnorderedMapWithMemoryTracking<const Node *, const Node *> & inputs_map, bool remove_dangling_inputs)
{
    auto & first = *this;
    /// first: x (1), x (2), y ==> x (2), z, x (3)
    /// second: x (1), x (2), x (3) ==> x (3), x (2), x (1)
    /// merge: x (1), x (2), x (3), y =(first)=> x (2), z, x (4), x (3) =(second)=> x (3), x (4), x (2), z

    rebindImpliedIndexHints(second.nodes, first.outputs);

    /// Will store merged result in `first`.

    /// This map contains nodes which should be removed from `first` outputs, cause they are used as inputs for `second`.
    /// The second element is the number of removes (cause one node may be repeated several times in result).
    UnorderedMapWithMemoryTracking<const Node *, size_t> removed_first_result;
    /// Map inputs of `second` to nodes of `first`.

    /// Update inputs list.
    {
        /// Outputs may have multiple columns with same name. They also may be used by `second`. Order is important.
        std::unordered_map<std::string_view, std::list<const Node *>> first_result;
        for (const auto & output_node : first.outputs)
            first_result[output_node->result_name].push_back(output_node);

        for (const auto & input_node : second.inputs)
        {
            auto it = first_result.find(input_node->result_name);
            if (it == first_result.end() || it->second.empty())
            {
                first.inputs.push_back(input_node);
            }
            else
            {
                inputs_map[input_node] = it->second.front();
                removed_first_result[it->second.front()] += 1;
                it->second.pop_front();
            }
        }
    }

    /// Replace inputs from `second` to nodes from `first` result.
    for (auto & node : second.nodes)
    {
        for (auto & child : node.children)
        {
            if (child->type == ActionType::INPUT)
            {
                auto it = inputs_map.find(child);
                if (it != inputs_map.end())
                    child = it->second;
            }
        }
    }

    for (auto & output_node : second.outputs)
    {
        if (output_node->type == ActionType::INPUT)
        {
            auto it = inputs_map.find(output_node);
            if (it != inputs_map.end())
                output_node = it->second;
        }
    }

    {
        /// Add not removed result from first actions.
        for (const auto * output_node : first.outputs)
        {
            auto it = removed_first_result.find(output_node);
            if (it != removed_first_result.end() && it->second > 0)
                --it->second;
            else
                second.outputs.push_back(output_node);
        }

        first.outputs.swap(second.outputs);
    }

    if (remove_dangling_inputs)
        std::erase_if(second.nodes, [&inputs_map](const auto & node)
        {
            auto mapit = inputs_map.find(&node);
            return mapit != inputs_map.end() && mapit->second != &node;
        });

    first.nodes.splice(first.nodes.end(), std::move(second.nodes));
}

void ActionsDAG::splice(ActionsDAG && second, const NodeMapping & substitutions, NodeRawConstPtrs new_outputs)
{
    NodeRawConstPtrs imported_inputs;
    for (const auto * input : second.inputs)
        if (!substitutions.contains(input))
            imported_inputs.push_back(input);

    const size_t replaced_inputs = second.inputs.size() - imported_inputs.size();
    if (replaced_inputs != substitutions.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot splice actions: {} of {} substitutions replace an input of the second DAG", replaced_inputs, substitutions.size());

#ifndef NDEBUG
    {
        std::unordered_set<const Node *> own_nodes;
        for (const auto & node : nodes)
            own_nodes.insert(&node);
        for (const auto & [input, replacement] : substitutions)
            chassert(own_nodes.contains(replacement));
    }
#endif

    rebindImpliedIndexHints(second.nodes, outputs);
    inputs.reserve(inputs.size() + imported_inputs.size());

    /// Nothing below throws, so this DAG never refers to a node that `second` still owns.
    inputs.insert(inputs.end(), imported_inputs.begin(), imported_inputs.end());

    for (auto & node : second.nodes)
    {
        for (auto & child : node.children)
        {
            if (auto it = substitutions.find(child); it != substitutions.end())
                child = it->second;
        }
    }

    for (auto & output : new_outputs)
    {
        if (auto it = substitutions.find(output); it != substitutions.end())
            output = it->second;
    }

    std::erase_if(second.nodes, [&](const Node & node) { return substitutions.contains(&node); });
    nodes.splice(nodes.end(), std::move(second.nodes));
    outputs = std::move(new_outputs);
}

void ActionsDAG::mergeNodes(ActionsDAG && second, NodeRawConstPtrs * out_outputs, const NodeMapping * inputs_map)
{
    NodeNameToNode node_name_to_node;
    mergeNodes(std::move(second), node_name_to_node, out_outputs, inputs_map);
}

void ActionsDAG::mergeNodes(
    ActionsDAG && second, NodeNameToNode & node_name_to_node, NodeRawConstPtrs * out_outputs, const NodeMapping * inputs_map)
{
    if (node_name_to_node.empty())
    {
        for (auto & node : nodes)
            node_name_to_node.emplace(node.result_name, &node);
    }

    struct Frame
    {
        ActionsDAG::Node * node = nullptr;
        bool visited_children = false;
    };

    std::unordered_map<const ActionsDAG::Node *, ActionsDAG::Node *> const_node_to_node;
    for (auto & node : second.nodes)
        const_node_to_node.emplace(&node, &node);

    std::vector<Frame> nodes_to_process;
    nodes_to_process.reserve(second.getOutputs().size());
    for (auto & node : second.getOutputs())
        nodes_to_process.push_back({const_node_to_node.at(node), false /*visited_children*/});

    std::unordered_set<const ActionsDAG::Node *> nodes_to_move_from_second_dag;
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> second_node_to_result;
    std::unordered_map<std::string, const ActionsDAG::Node *> second_input_name_to_node;

    while (!nodes_to_process.empty())
    {
        auto & node_to_process = nodes_to_process.back();
        auto * node = node_to_process.node;

        if (second_node_to_result.contains(node))
        {
            nodes_to_process.pop_back();
            continue;
        }

        if (inputs_map)
        {
            if (auto it = inputs_map->find(node); it != inputs_map->end())
            {
                second_node_to_result.emplace(node, it->second);
                nodes_to_process.pop_back();
                continue;
            }
        }

        auto node_it = node_name_to_node.find(node->result_name);
        if (node_it != node_name_to_node.end())
        {
            second_node_to_result.emplace(node, node_it->second);
            nodes_to_process.pop_back();
            continue;
        }

        /// Names bind a node of `second` only to an existing node of this DAG, or an input to an input of `second`.
        if (node->type == ActionType::INPUT)
        {
            auto [input_it, inserted] = second_input_name_to_node.emplace(node->result_name, node);
            if (!inserted)
            {
                second_node_to_result.emplace(node, input_it->second);
                nodes_to_process.pop_back();
                continue;
            }
        }

        if (!node_to_process.visited_children)
        {
            node_to_process.visited_children = true;

            for (auto & child : node->children)
                nodes_to_process.push_back({const_node_to_node.at(child), false /*visited_children*/});

            /// If node has children process them first
            if (!node->children.empty())
                continue;
        }

        for (auto & child : node->children)
            child = second_node_to_result.at(child);

        second_node_to_result.emplace(node, node);
        nodes_to_move_from_second_dag.insert(node);

        nodes_to_process.pop_back();
    }

    if (out_outputs)
    {
        for (auto & node : second.getOutputs())
            out_outputs->push_back(second_node_to_result.at(node));
    }

    if (nodes_to_move_from_second_dag.empty())
        return;

    auto second_nodes_end = second.nodes.end();
    for (auto second_node_it = second.nodes.begin(); second_node_it != second_nodes_end;)
    {
        if (!nodes_to_move_from_second_dag.contains(&(*second_node_it)))
        {
            ++second_node_it;
            continue;
        }

        auto node_to_move_it = second_node_it;
        ++second_node_it;
        nodes.splice(nodes.end(), second.nodes, node_to_move_it);
        node_name_to_node.emplace(node_to_move_it->result_name, &*node_to_move_it);

        if (node_to_move_it->type == ActionType::INPUT)
            inputs.push_back(&(*node_to_move_it));
    }
}

void ActionsDAG::unite(ActionsDAG && second)
{
    nodes.splice(nodes.end(), std::move(second.nodes));
    inputs.append_range(second.inputs);
    outputs.append_range(second.outputs);
}

ActionsDAG::SplitResult ActionsDAG::split(const UnorderedSetWithMemoryTracking<const Node *> & split_nodes, bool create_split_nodes_mapping, bool avoid_duplicate_inputs) const
{
    /// Split DAG into two parts.
    /// (first_nodes, first_outputs) is a part which will have split_nodes in result.
    /// (second_nodes, second_outputs) is a part which will have same outputs as current actions.
    Nodes first_nodes;
    NodeRawConstPtrs first_outputs;

    Nodes second_nodes;
    NodeRawConstPtrs second_outputs;

    /// List of nodes from current actions which are not inputs, but will be in second part.
    NodeRawConstPtrs new_inputs;

    /// Avoid new inputs to have the same name as existing inputs.
    /// It's allowed for DAG but may break Block invariant 'columns with identical name must have identical structure'.
    std::unordered_set<std::string_view> duplicate_inputs;
    size_t duplicate_counter = 0;
    if (avoid_duplicate_inputs)
        for (const auto * input : inputs)
            duplicate_inputs.insert(input->result_name);

    struct Frame
    {
        const Node * node = nullptr;
        size_t next_child_to_visit = 0;
    };

    struct Data
    {
        bool needed_by_split_node = false;
        bool visited = false;
        bool used_in_result = false;

        /// Copies of node in one of the DAGs.
        /// For COLUMN and INPUT both copies may exist.
        Node * to_second = nullptr;
        Node * to_first = nullptr;
    };

    std::stack<Frame> stack;
    std::unordered_map<const Node *, Data> data;

    for (const auto & output_node : outputs)
        data[output_node].used_in_result = true;

    /// DFS. Decide if node is needed by split.
    NodeRawConstPtrs split_roots;
    for (const auto & node : nodes)
        if (split_nodes.contains(&node))
            split_roots.push_back(&node);

    visitReachableNodes(split_roots, [&](const Node * node)
    {
        data[node].needed_by_split_node = true;
        return VisitResult::Continue;
    });

    /// DFS. Move nodes to one of the DAGs.
    for (const auto & node : nodes)
    {
        if (!data[&node].visited)
            stack.push({.node = &node});

        while (!stack.empty())
        {
            /// Copying top frame is important, because we might access it after executing pop().
            auto cur = stack.top();
            auto & cur_data = data[cur.node];

            /// At first, visit all children.
            while (cur.next_child_to_visit < cur.node->children.size())
            {
                const auto * child = cur.node->children[cur.next_child_to_visit];
                auto & child_data = data[child];

                if (!child_data.visited)
                {
                    stack.push({.node = child});
                    break;
                }

                ++cur.next_child_to_visit;
            }

            /// Make a copy part.
            if (cur.next_child_to_visit == cur.node->children.size())
            {
                cur_data.visited = true;
                stack.pop();

                if (!cur_data.needed_by_split_node)
                {
                    auto & copy = second_nodes.emplace_back(*cur.node);
                    cur_data.to_second = &copy;

                    /// Replace children to newly created nodes.
                    for (auto & child : copy.children)
                    {
                        auto & child_data = data[child];

                        /// If children is not created, it may be from split part.
                        if (!child_data.to_second)
                        {
                            if (child->type == ActionType::COLUMN) /// Just create new node for COLUMN action.
                            {
                                child_data.to_second = &second_nodes.emplace_back(*child);
                            }
                            else
                            {
                                /// Node from first part is added as new input.
                                Node input_node;
                                input_node.type = ActionType::INPUT;
                                input_node.result_type = child->result_type;
                                input_node.result_name = child->result_name;
                                child_data.to_second = &second_nodes.emplace_back(std::move(input_node));

                                if (child->type != ActionType::INPUT)
                                    new_inputs.push_back(child);
                            }
                        }

                        child = child_data.to_second;
                    }
                }
                else
                {
                    auto & copy = first_nodes.emplace_back(*cur.node);
                    cur_data.to_first = &copy;

                    /// Replace children to newly created nodes.
                    for (auto & child : copy.children)
                    {
                        child = data[child].to_first;
                        chassert(child != nullptr);
                    }

                    if (cur_data.used_in_result)
                    {
                        /// If this node is needed in result, add it as input.
                        Node input_node;
                        input_node.type = ActionType::INPUT;
                        input_node.result_type = cur.node->result_type;
                        input_node.result_name = cur.node->result_name;
                        cur_data.to_second = &second_nodes.emplace_back(std::move(input_node));

                        if (cur.node->type != ActionType::INPUT)
                            new_inputs.push_back(cur.node);
                    }
                }
            }
        }
    }

    for (const auto * output_node : outputs)
        second_outputs.push_back(data[output_node].to_second);

    NodeRawConstPtrs second_inputs;
    NodeRawConstPtrs first_inputs;

    VectorWithMemoryTracking<size_t> first_input_origins;
    VectorWithMemoryTracking<SplitResult::SecondInputOrigin> second_input_origins;
    /// For an input that both parts read: the output of the first part that returns it.
    UnorderedMapWithMemoryTracking<const Node *, size_t> first_output_of_input;

    for (size_t index = 0; index < inputs.size(); ++index)
    {
        const auto & cur = data[inputs[index]];
        if (cur.to_first)
        {
            first_inputs.push_back(cur.to_first);
            first_input_origins.push_back(index);

            if (cur.to_second)
            {
                first_output_of_input.emplace(inputs[index], first_outputs.size());
                first_outputs.push_back(cur.to_first);
            }
        }
    }

    for (const auto * input : new_inputs)
    {
        auto & cur = data[input];

        if (avoid_duplicate_inputs)
        {
            bool is_name_updated = false;
            while (!duplicate_inputs.insert(cur.to_first->result_name).second)
            {
                is_name_updated = true;
                cur.to_first->result_name = fmt::format("{}_{}", input->result_name, duplicate_counter);
                ++duplicate_counter;
            }

            if (is_name_updated)
            {
                Node input_node;
                input_node.type = ActionType::INPUT;
                input_node.result_type = cur.to_first->result_type;
                input_node.result_name = cur.to_first->result_name;

                auto * new_input = &second_nodes.emplace_back(std::move(input_node));
                cur.to_second->type = ActionType::ALIAS;
                cur.to_second->children = {new_input};
                cur.to_second = new_input;
            }
        }

        second_inputs.push_back(cur.to_second);
        second_input_origins.push_back({.is_first_output = true, .index = first_outputs.size()});
        first_outputs.push_back(cur.to_first);
    }

    for (size_t index = 0; index < inputs.size(); ++index)
    {
        const auto & cur = data[inputs[index]];
        if (!cur.to_second)
            continue;

        second_inputs.push_back(cur.to_second);
        if (const auto it = first_output_of_input.find(inputs[index]); it != first_output_of_input.end())
            second_input_origins.push_back({.is_first_output = true, .index = it->second});
        else
            second_input_origins.push_back({.is_first_output = false, .index = index});
    }

    ActionsDAG first_actions;
    first_actions.nodes.swap(first_nodes);
    first_actions.outputs.swap(first_outputs);
    first_actions.inputs.swap(first_inputs);

    ActionsDAG second_actions;
    second_actions.nodes.swap(second_nodes);
    second_actions.outputs.swap(second_outputs);
    second_actions.inputs.swap(second_inputs);

    UnorderedMapWithMemoryTracking<const Node *, const Node *> split_nodes_mapping;
    if (create_split_nodes_mapping)
    {
        for (const auto * node : split_nodes)
            split_nodes_mapping[node] = data[node].to_first;
    }

    return {
        std::move(first_actions), std::move(second_actions), std::move(split_nodes_mapping),
        std::move(first_input_origins), std::move(second_input_origins)};
}

std::optional<ActionsDAG::SplitArrayJoinResult> ActionsDAG::extractFirstArrayJoin() const
{
    const auto it = std::ranges::find_if(nodes, &Node::isArrayJoin);
    if (it == nodes.end())
        return {};
    const Node * array_join = &*it;

    /// ARRAY_JOIN and its argument go to `before`, the rest to `after`; the crossing columns get unique names.
    auto split_res = split({array_join}, /*create_split_nodes_mapping=*/true, /*avoid_duplicate_inputs=*/true);
    ActionsDAG before = std::move(split_res.first);
    ActionsDAG after = std::move(split_res.second);
    const Node * aj_before = split_res.split_nodes_mapping.at(array_join);
    const Node * arg_before = aj_before->children.at(0);
    std::string name = aj_before->result_name;

    /// Nobody reads the result, but the rows are still multiplied: pass the element under a name no passenger has.
    bool used = std::ranges::contains(outputs, array_join);
    for (const auto & node : nodes)
        used = used || std::ranges::contains(node.children, array_join);
    if (!used)
    {
        auto taken = [&](const std::string & candidate)
        { return std::ranges::any_of(after.inputs, [&](const Node * input) { return input->result_name == candidate; }); };
        for (size_t i = 0; taken(name); ++i)
            name = fmt::format("{}_{}", aj_before->result_name, i);
        after.addInput(name, array_join->result_type);
    }
    /// This input reads the output that is appended below.
    const bool reads_appended_output = !used;

    /// The step gets the array under the join's name. Erase the node by hand, removeUnusedActions keeps array joins.
    const Node * arg_out = arg_before->result_name == name ? arg_before : &before.addAlias(*arg_before, name);
    bool replaced = false;
    for (auto & output : before.outputs)
    {
        if (output == aj_before)
        {
            output = arg_out;
            replaced = true;
        }
    }
    if (!replaced)
        before.outputs.push_back(arg_out);
    if (reads_appended_output)
        split_res.second_input_origins.push_back({.is_first_output = true, .index = before.outputs.size() - 1});
    before.nodes.remove_if([&](const Node & node) { return &node == aj_before; });
    before.removeUnusedActions(/*allow_remove_inputs=*/false);

    return SplitArrayJoinResult{
        std::move(before), std::move(after), name,
        std::move(split_res.first_input_origins), std::move(split_res.second_input_origins)};
}

ActionsDAG::SplitResult ActionsDAG::splitActionsBeforeArrayJoin(const Names & array_joined_columns) const
{
    std::unordered_set<std::string_view> array_joined_columns_set(array_joined_columns.begin(), array_joined_columns.end());

    UnorderedSetWithMemoryTracking<const Node *> split_nodes;

    /// DFS. Decide if node depends on ARRAY JOIN. We depend on ARRAY JOIN if any child does.
    visitNodesPostOrder(getNodesPointers(), [&](const Node * node)
    {
        /// An arrayJoin moved below another one would swap their nesting and change the row order, so it stays put.
        bool depend_on_array_join = node->isArrayJoin();
        if (node->type == ActionType::INPUT && array_joined_columns_set.contains(node->result_name))
            depend_on_array_join = true;

        /// `ARRAY JOIN` multiplies the rows, so an expression that is not deterministic within the
        /// query is drawn once per source row when it is evaluated below it, instead of once per
        /// expanded row. Keep such an expression on the side of the `ARRAY JOIN` where it was written.
        if (isNonDeterministicOrStateful(*node))
            depend_on_array_join = true;

        for (const auto * child : node->children)
        {
            if (!split_nodes.contains(child))
                depend_on_array_join = true;
        }

        if (!depend_on_array_join)
            split_nodes.insert(node);
    });

    /// A node moved before ARRAY JOIN may have the name of a joined input, for example when the query and a view
    /// it reads each generate `__array_join_exp_1`. Both columns would then reach ARRAY JOIN under one name.
    auto res = split(split_nodes, /*create_split_nodes_mapping=*/ false, /*avoid_duplicate_inputs=*/ true);
    return res;
}

ActionsDAG::NodeRawConstPtrs ActionsDAG::getParents(const Node * target) const
{
    NodeRawConstPtrs parents;
    for (const auto & node : getNodes())
    {
        for (const auto & child : node.children)
        {
            if (child == target)
            {
                parents.push_back(&node);
                break;
            }
        }
    }
    return parents;
}

ActionsDAG::SplitResult ActionsDAG::splitActionsBySortingDescription(
    const NameSet & sort_columns,
    UnorderedSetWithMemoryTracking<const Node *> additional_split_nodes) const
{
    UnorderedSetWithMemoryTracking<const Node *> split_nodes = std::move(additional_split_nodes);
    for (const auto & sort_column : sort_columns)
        if (const auto * node = tryFindInOutputs(sort_column))
        {
            split_nodes.insert(node);
            /// Sorting can materialize const columns, so if we have const expression used in sorting,
            /// we should also add all it's parents, otherwise, we can break the header
            /// (function can expect const column, but will get materialized).
            if (node->column)
            {
                auto parents = getParents(node);
                split_nodes.insert(parents.begin(), parents.end());
            }
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Sorting column {} wasn't found in the ActionsDAG's outputs. DAG:\n{}",
                sort_column,
                dumpDAG());

    auto res = split(split_nodes);
    return res;
}

bool ActionsDAG::isFilterAlwaysFalseForDefaultValueInputs(const std::string & filter_name, const Block & input_stream_header) const
{
    const auto * filter_node = tryFindInOutputs(filter_name);
    if (!filter_node)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Outputs for ActionsDAG does not contain filter column name {}. DAG:\n{}",
                        filter_name,
                        dumpDAG());

    UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> input_node_name_to_default_input_column;

    for (const auto * input : inputs)
    {
        if (!input_stream_header.has(input->result_name))
            continue;

        if (input->column)
            continue;

        /// A not-matched row holds the column's own default (`Date32`: 1970-01-01, not `getDefault`'s
        /// 1900-01-01), and where default insertion is not trivial no probe is guaranteed faithful.
        if (!input->result_type->isDefaultInsertTrivial())
            continue;

        auto constant_column = createColumnConstWithDefaultValue(input->result_type->createColumn());
        auto constant_column_with_type_and_name = ColumnWithTypeAndName{std::move(constant_column), input->result_type, input->result_name};
        input_node_name_to_default_input_column.emplace(input->result_name, std::move(constant_column_with_type_and_name));
    }

    std::optional<ActionsDAG> filter_with_default_value_inputs;

    try
    {
        filter_with_default_value_inputs = buildFilterActionsDAG({filter_node}, input_node_name_to_default_input_column);
    }
    catch (const Exception &)
    {
        /** It is possible that duing DAG construction, some functions cannot be executed for constant default value inputs
          * and exception will be thrown.
          */
        return false;
    }

    if (!filter_with_default_value_inputs)
        return false;

    const auto * filter_with_default_value_inputs_filter_node = filter_with_default_value_inputs->getOutputs()[0];
    if (!filter_with_default_value_inputs_filter_node->column)
        return false;

    const auto & constant_type = filter_with_default_value_inputs_filter_node->result_type;
    if (!constant_type->canBeUsedInBooleanContext())
        return false;

    Field value;
    filter_with_default_value_inputs_filter_node->column->get(0, value);

    if (value.isNull())
        return true;

    /// The filter expression may evaluate to any numeric type, not just UInt8,
    /// e.g. when WHERE uses a Float64 expression like sin(col) or radians(col).
    if (value.getType() == Field::Types::UInt64)
        return value.safeGet<UInt64>() == 0;
    if (value.getType() == Field::Types::Int64)
        return value.safeGet<Int64>() == 0;
    if (value.getType() == Field::Types::Float64)
        return value.safeGet<Float64>() == 0;

    /// For any other type, conservatively assume the filter is not always false.
    return false;
}

ActionsDAG::SplitResult ActionsDAG::splitActionsForFilter(
    const std::string & column_name,
    UnorderedSetWithMemoryTracking<const Node *> additional_split_nodes) const
{
    const auto * node = tryFindInOutputs(column_name);
    if (!node)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Outputs for ActionsDAG does not contain filter column name {}. DAG:\n{}",
                        column_name,
                        dumpDAG());

    UnorderedSetWithMemoryTracking<const Node *> split_nodes = std::move(additional_split_nodes);
    split_nodes.insert(node);
    /// The filter name may also be an input name. Two same-named outputs of different structure in the
    /// first half would break the Block invariant, so let split() rename the promoted node and repair
    /// the second half. The mapping carries the final name of the filter node.
    auto res = split(split_nodes, /*create_split_nodes_mapping=*/ true, /*avoid_duplicate_inputs=*/ true);
    return res;
}

namespace
{

struct ConjunctionNodes
{
    ActionsDAG::NodeRawConstPtrs allowed;
    ActionsDAG::NodeRawConstPtrs rejected;
};

/// indexHint keeps its arguments in its own dag, so they are not children of the node, and hints may nest
template <typename Predicate>
bool allIndexHintsAllowed(const ActionsDAG::Node & node, ActionsDAG::PushDownIndexHints index_hints, const Predicate & is_input_allowed)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.function_base->getName() != "indexHint")
        return true;

    const auto & adaptor = assert_cast<const FunctionToFunctionBaseAdaptor &>(*node.function_base);
    const auto & index_hint = assert_cast<const FunctionIndexHint &>(*adaptor.getFunction());
    if (index_hints == ActionsDAG::PushDownIndexHints::None
        || (index_hints == ActionsDAG::PushDownIndexHints::Implied && !index_hint.isImplied()))
        return false;

    const auto & dag = index_hint.getActions();
    return std::ranges::all_of(dag.getInputs(), is_input_allowed)
        && std::ranges::all_of(
            dag.getNodes(), [&](const auto & inner) { return allIndexHintsAllowed(inner, index_hints, is_input_allowed); });
}

/// Take a node which result is a predicate.
/// Assuming predicate is a conjunction (probably, trivial).
/// Find separate conjunctions nodes. Split nodes into allowed and rejected sets.
/// Allowed predicate is a predicate which can be calculated using only nodes from the allowed_nodes set.
ConjunctionNodes getConjunctionNodes(
    ActionsDAG::Node * predicate,
    const ActionsDAG::NodeRawConstPtrs & inputs,
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> allowed_nodes,
    bool allow_non_deterministic_functions,
    ActionsDAG::PushDownIndexHints index_hints = ActionsDAG::PushDownIndexHints::All)
{
    ConjunctionNodes conjunction;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> allowed;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> rejected;

    std::unordered_set<std::string_view> rejected_input_names;
    for (const auto * input : inputs)
        if (!allowed_nodes.contains(input))
            rejected_input_names.insert(input->result_name);

    auto is_index_hint_input_allowed = [&](const ActionsDAG::Node * input)
    {
        return !rejected_input_names.contains(input->result_name);
    };

    /// Parts of predicate in case predicate is conjunction (or just predicate itself).
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> predicates;
    visitReachableNodes({predicate}, [&](const ActionsDAG::Node * node)
    {
        bool is_conjunction = node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->getName() == "and";
        if (is_conjunction)
            return VisitResult::Continue;
        predicates.insert(node);
        return VisitResult::SkipChildren;
    });

    visitNodesPostOrder({predicate}, [&](const ActionsDAG::Node * node)
    {
        if (std::ranges::all_of(node->children, [&](const auto * child) { return allowed_nodes.contains(child); }))
        {
            bool is_deprecated_function = !allow_non_deterministic_functions
                && !allNodeFunctions(
                    *node, [](const IFunctionBase & function) { return function.isDeterministicInScopeOfQuery(); });

            if (!node->isArrayJoin()
                && node->type != ActionsDAG::ActionType::INPUT
                && !is_deprecated_function
                && allIndexHintsAllowed(*node, index_hints, is_index_hint_input_allowed))
                allowed_nodes.emplace(node);
        }

        if (predicates.contains(node))
        {
            if (allowed_nodes.contains(node))
            {
                if (allowed.insert(node).second)
                    conjunction.allowed.push_back(node);

            }
            else
            {
                if (rejected.insert(node).second)
                    conjunction.rejected.push_back(node);
            }
        }
    });

    return conjunction;
}

/// Returns true if the conjunct's sub-DAG reaches at least one node from allowed_nodes.
/// Used to detect a conjunct that depends on no allowed input of a JOIN side (e.g. a pure
/// constant like `1` or a folded `NULL`). Such a conjunct must not be pushed to a disabled
/// (non-preserved) side: it would be evaluated on that side's input before the join, and the
/// non-matched rows the OUTER join fabricates would not be constrained by it.
bool conjunctDependsOnAllowedInput(const ActionsDAG::Node * conjunct, const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & allowed_nodes)
{
    return anyReachableNode({conjunct}, [&](const ActionsDAG::Node * node) { return allowed_nodes.contains(node); });
}

}

std::optional<ActionsDAG::ActionsForFilterPushDown> ActionsDAG::createActionsForConjunction(
    NodeRawConstPtrs conjunction,
    const ColumnsWithTypeAndName & all_inputs,
    UnorderedMapWithMemoryTracking<const Node *, const Node *> * cloned_nodes_mapping,
    const NodeRawConstPtrs * source_inputs)
{
    if (conjunction.empty())
        return {};

    ActionsDAG actions;
    bool remove_filter = true;

    FunctionOverloadResolverPtr func_builder_and = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> nodes_mapping;
    std::unordered_map<std::string, std::list<const Node *>> required_inputs;

    /// DFS. Clone actions.
    visitNodesPostOrder(
        conjunction,
        [&](const Node * original)
        {
            auto & node = actions.nodes.emplace_back(*original);
            nodes_mapping[original] = &node;

            for (auto & child : node.children)
                child = nodes_mapping[child];

            if (node.type == ActionType::INPUT && !source_inputs)
                required_inputs[node.result_name].push_back(&node);
        },
        [&](const Node * node) { return nodes_mapping.contains(node); });

    /// The n-th input of a name reads the n-th column of that name. So the copy of an input takes the column of
    /// the same rank in `all_inputs`. An empty entry stands for an input that the conjunction does not read.
    size_t unplaced_inputs = 0;
    if (source_inputs)
    {
        for (const auto * input : *source_inputs)
        {
            const auto it = nodes_mapping.find(input);
            const bool is_read = it != nodes_mapping.end();
            required_inputs[input->result_name].push_back(is_read ? it->second : nullptr);
            unplaced_inputs += is_read;
        }
    }

    const Node * result_predicate = nodes_mapping[*conjunction.begin()];

    if (conjunction.size() > 1)
    {
        NodeRawConstPtrs args;
        args.reserve(conjunction.size());
        for (const auto * predicate : conjunction)
            args.emplace_back(nodes_mapping[predicate]);

        result_predicate = &actions.addFunction(func_builder_and, std::move(args), {});
    }

    size_t filter_pos = 0;
    bool has_input_name_collision = false;

    for (const auto & col : all_inputs)
    {
        const Node * input = nullptr;
        auto & list = required_inputs[col.name];
        if (!list.empty())
        {
            input = list.front();
            list.pop_front();
        }

        if (input)
        {
            actions.inputs.push_back(input);
            unplaced_inputs -= source_inputs != nullptr;
        }
        else
            input = &actions.addInput(col);

        /// We should not add result_predicate into the outputs for the second time.
        /// If the predicate is an input, do not remove it.
        if (input == result_predicate)
        {
            remove_filter = false;
            filter_pos = actions.outputs.size();
        }
        /// Predicate name has a collision with another node. Need to rename it.
        else if (input->result_name == result_predicate->result_name)
            has_input_name_collision = true;

        actions.outputs.push_back(input);
    }

    if (has_input_name_collision)
    {
        for (size_t idx = 0;; ++idx)
        {
            std::string rename = fmt::format("_filter_{}_{}", result_predicate->result_name, idx);
            if (required_inputs.contains(rename))
                continue;

            result_predicate = &actions.addAlias(*result_predicate, std::move(rename));
            break;
        }
    }

    if (remove_filter)
        actions.outputs.insert(actions.outputs.begin(), result_predicate);

    if (result_predicate->type == ActionType::COLUMN)
    {
        /// If result is a column, it means that predicate is constant. Let's not push it further.
        return {};
    }

    /// `all_inputs` has no column of the rank of an input that the conjunction reads.
    if (unplaced_inputs)
        return {};

    /// The callers find the filter column by its name, so a column that is the filter must be the first of its name.
    if (!remove_filter)
    {
        const auto & filter_name = actions.outputs[filter_pos]->result_name;
        for (size_t i = 0; i < filter_pos; ++i)
            if (actions.outputs[i]->result_name == filter_name)
                return {};
    }

    if (cloned_nodes_mapping)
        *cloned_nodes_mapping = std::move(nodes_mapping);

    return ActionsForFilterPushDown{std::move(actions), filter_pos, remove_filter, false};
}

std::optional<ActionsDAG::ActionsForFilterPushDown> ActionsDAG::splitActionsForFilterPushDown(
    size_t filter_output,
    bool removes_filter,
    const Names & available_inputs,
    const ColumnsWithTypeAndName & all_inputs,
    bool allow_non_deterministic_functions,
    PushDownIndexHints index_hints)
{
    Node * predicate = const_cast<Node *>(outputs.at(filter_output));

    /// If condition is constant let's do nothing.
    /// It means there is nothing to push down or optimization was already applied.
    if (predicate->type == ActionType::COLUMN)
        return {};

    UnorderedSetWithMemoryTracking<const Node *> allowed_nodes;

    /// Get input nodes from available_inputs names.
    {
        std::unordered_map<std::string_view, std::list<const Node *>> inputs_map;
        for (const auto & input_node : inputs)
            inputs_map[input_node->result_name].emplace_back(input_node);

        for (const auto & name : available_inputs)
        {
            auto & inputs_list = inputs_map[name];
            if (inputs_list.empty())
                continue;

            allowed_nodes.emplace(inputs_list.front());
            inputs_list.pop_front();
        }
    }

    auto conjunction = getConjunctionNodes(predicate, inputs, allowed_nodes, allow_non_deterministic_functions, index_hints);

    if (conjunction.allowed.empty())
        return {};

    chassert(predicate->result_type);

    auto actions = createActionsForConjunction(conjunction.allowed, all_inputs, nullptr, &inputs);
    if (!actions)
        return {};

    /// Now, when actions are created, update the current DAG.
    actions->is_filter_const_after_push_down = removeUnusedConjunctions(std::move(conjunction.rejected), predicate, removes_filter);

    return actions;
}

std::optional<ActionsDAG::ActionsForFilterPushDown> ActionsDAG::splitActionsForFilterPushDown(
    size_t filter_output,
    bool removes_filter,
    const NodeRawConstPtrs & conjunctions_to_push,
    const ColumnsWithTypeAndName & all_inputs)
{
    Node * predicate = const_cast<Node *>(outputs.at(filter_output));

    if (predicate->type == ActionType::COLUMN || conjunctions_to_push.empty())
        return {};

    /// the filter column can be an alias of the conjunction
    const auto * conjunction = predicate->getWithoutAlias();
    if (conjunction->type != ActionType::FUNCTION || conjunction->function_base->getName() != "and")
        conjunction = predicate;

    NodeRawConstPtrs rejected;
    for (const auto * atom : extractConjunctionAtomsInWrittenOrder(conjunction))
        if (std::ranges::find(conjunctions_to_push, atom) == conjunctions_to_push.end())
            rejected.push_back(atom);

    auto actions = createActionsForConjunction(conjunctions_to_push, all_inputs, nullptr, &inputs);
    if (!actions)
        return {};

    actions->is_filter_const_after_push_down = removeUnusedConjunctions(std::move(rejected), predicate, removes_filter);

    return actions;
}

/// a condition copied across a join also runs on null keys that match nothing, so check the key before an atom that can throw
static void skipNullKeysBeforeThrowingAtoms(ActionsDAG & filter, const NameSet & keys)
{
    if (keys.empty())
        return;

    auto can_throw = [](const ActionsDAG::Node * node)
    {
        if (node->type != ActionsDAG::ActionType::FUNCTION || node->column)
            return false;

        DataTypesWithConstInfo arguments;
        arguments.reserve(node->children.size());
        for (const auto * child : node->children)
            arguments.push_back({child->result_type, child->column != nullptr, child->column.get()});
        return node->function_base->canThrow(arguments);
    };

    auto & predicate = filter.getOutputs()[0];
    auto is_not_null = FunctionFactory::instance().get("isNotNull", nullptr);

    ActionsDAG::NodeRawConstPtrs atoms;
    std::unordered_set<const ActionsDAG::Node *> checked_keys;
    for (const auto * atom : ActionsDAG::extractConjunctionAtomsInWrittenOrder(predicate))
    {
        if (anyReachableNode({atom}, can_throw))
        {
            visitReachableNodes({atom}, [&](const ActionsDAG::Node * node)
            {
                if (node->type == ActionsDAG::ActionType::INPUT && keys.contains(node->result_name) && checked_keys.insert(node).second)
                    atoms.push_back(&filter.addFunction(is_not_null, {node}, {}));
                return VisitResult::Continue;
            });
        }
        atoms.push_back(atom);
    }

    if (checked_keys.empty())
        return;

    FunctionOverloadResolverPtr func_builder_and = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
    predicate = &filter.addFunction(func_builder_and, std::move(atoms), {});
}

ActionsDAG::ActionsForJOINFilterPushDown ActionsDAG::splitActionsForJOINFilterPushDown(
    size_t filter_output,
    bool removes_filter,
    const Names & left_stream_available_columns_to_push_down,
    const Block & left_stream_header,
    const Names & right_stream_available_columns_to_push_down,
    const Block & right_stream_header,
    const Names & equivalent_columns_to_push_down,
    const UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> & equivalent_left_stream_column_to_right_stream_column,
    const UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> & equivalent_right_stream_column_to_left_stream_column,
    const NameSet & cross_type_equivalent_columns,
    const NameSet & null_rejecting_equivalent_columns,
    const UnorderedMapWithMemoryTracking<const Node *, String> & equivalent_expression_nodes,
    bool keep_runtime_filters_out_of_left_stream,
    bool keep_runtime_filters_out_of_right_stream,
    bool filter_is_always_false)
{
    Node * predicate = const_cast<Node *>(outputs.at(filter_output));

    /// If condition is constant let's do nothing.
    /// It means there is nothing to push down or optimization was already applied.
    if (predicate->type == ActionType::COLUMN)
        return {};

    auto get_input_nodes = [this](const Names & inputs_names)
    {
        UnorderedSetWithMemoryTracking<const Node *> allowed_nodes;

        std::unordered_map<std::string_view, std::list<const Node *>> inputs_map;
        for (const auto & input_node : inputs)
            inputs_map[input_node->result_name].emplace_back(input_node);

        for (const auto & name : inputs_names)
        {
            auto & inputs_list = inputs_map[name];
            if (inputs_list.empty())
                continue;

            allowed_nodes.emplace(inputs_list.front());
            inputs_list.pop_front();
        }

        return allowed_nodes;
    };

    auto left_stream_allowed_nodes = get_input_nodes(left_stream_available_columns_to_push_down);
    auto right_stream_allowed_nodes = get_input_nodes(right_stream_available_columns_to_push_down);
    auto both_streams_allowed_nodes = get_input_nodes(equivalent_columns_to_push_down);
    for (const auto & [node, _] : equivalent_expression_nodes)
        both_streams_allowed_nodes.insert(node);

    auto left_stream_push_down_conjunctions = getConjunctionNodes(predicate, inputs, left_stream_allowed_nodes, false);
    auto right_stream_push_down_conjunctions = getConjunctionNodes(predicate, inputs, right_stream_allowed_nodes, false);
    auto both_streams_push_down_conjunctions = getConjunctionNodes(predicate, inputs, both_streams_allowed_nodes, false);

    /// A cross-type equivalent input is replaced below by a cast of the opposite side's key rather than
    /// renamed to an equal-typed column, so it can be constant where the input is not and is computed a
    /// second time: a conjunct reading one must read only its value, the same way in both evaluations.
    UnorderedSetWithMemoryTracking<const Node *> cross_type_allowed_nodes;
    for (const auto * node : both_streams_allowed_nodes)
        if (cross_type_equivalent_columns.contains(node->result_name))
            cross_type_allowed_nodes.insert(node);

    if (!cross_type_allowed_nodes.empty())
    {
        auto reads_replaced_input_representation = [&](const Node * conjunct)
        {
            /// A runtime filter is applied to the cast of the opposite side's key, which has the type and the values of the
            /// key the filter was built for, so its copy passes every row that can match. Being not deterministic, it must
            /// not be taken for a function that tells the cast from the key (`isConstant`, `toColumnTypeName`).
            for (const auto * input : getInputsReadByRepresentation(*conjunct, nullptr, /*runtime_filters_read_value=*/ true))
                if (cross_type_allowed_nodes.contains(input))
                    return true;
            return false;
        };

        /// `getConjunctionNodes` asserts stability within the query over the visible functions only.
        static constexpr auto is_unstable_within_query = [](const IFunctionBase & function)
        { return function.isStateful() || !function.isDeterministicInScopeOfQuery(); };
        auto hides_unstable_lambda_body_over_replaced_input = [&](const Node * conjunct)
        {
            bool hides_unstable_body = false;
            bool reads_replaced_input = false;
            visitReachableNodes({conjunct}, [&](const Node * node)
            {
                hides_unstable_body |= hasUnsafeHiddenLambdaBody(*node, is_unstable_within_query);
                reads_replaced_input |= cross_type_allowed_nodes.contains(node);
                return VisitResult::Continue;
            });
            return hides_unstable_body && reads_replaced_input;
        };

        NodeRawConstPtrs both_streams_value_only_conjunctions;
        for (const auto * conjunct : both_streams_push_down_conjunctions.allowed)
        {
            if (reads_replaced_input_representation(conjunct) || hides_unstable_lambda_body_over_replaced_input(conjunct))
                both_streams_push_down_conjunctions.rejected.push_back(conjunct);
            else
                both_streams_value_only_conjunctions.push_back(conjunct);
        }
        both_streams_push_down_conjunctions.allowed = std::move(both_streams_value_only_conjunctions);
    }

    /// A copy also runs on the other side's rows that cannot match, among them the rows with a NULL key or a NULL in it.
    /// A function is executed on the value behind a NULL as well, so the conjunct is not copied if a function in it that
    /// reads a value computed from such a key can throw.
    /// A NULL key of a plain equality is skipped by the copy itself (see `skipNullKeysBeforeThrowingAtoms`),
    /// so only a NULL key of `<=>` and a NULL inside a `Tuple`, `Array` or `Map` key are considered here.
    auto may_throw_on_null_key = [&](const Node * conjunct)
    {
        if (dependsOnJoinRuntimeFilter(conjunct))
            return false;

        std::unordered_map<const Node *, bool> reads_null_key;
        for (const auto * leaf : both_streams_allowed_nodes)
        {
            const auto expression_it = equivalent_expression_nodes.find(leaf);
            const auto & key_name = expression_it != equivalent_expression_nodes.end() ? expression_it->second : leaf->result_name;
            reads_null_key.emplace(
                leaf,
                hasTypeThatCanContainNulls(removeLowCardinalityAndNullable(leaf->result_type))
                    || (isNullableOrLowCardinalityNullable(leaf->result_type) && !null_rejecting_equivalent_columns.contains(key_name)));
        }

        bool may_throw = false;
        computeForNodes<bool>({conjunct}, reads_null_key, [&](const Node * node)
        {
            if (node->type == ActionType::ALIAS)
                return reads_null_key.at(node->children.front());
            if (node->type != ActionType::FUNCTION || node->column)
                return false;

            bool reads = false;
            DataTypesWithConstInfo arguments;
            arguments.reserve(node->children.size());
            for (const auto * child : node->children)
            {
                arguments.push_back({child->result_type, child->column != nullptr, child->column.get()});
                reads |= reads_null_key.at(child);
            }
            if (!reads)
                return false;
            may_throw |= node->function_base->canThrow(arguments);
            return true;
        });
        return may_throw;
    };

    NodeRawConstPtrs both_streams_null_safe_conjunctions;
    for (const auto * conjunct : both_streams_push_down_conjunctions.allowed)
    {
        if (may_throw_on_null_key(conjunct))
            both_streams_push_down_conjunctions.rejected.push_back(conjunct);
        else
            both_streams_null_safe_conjunctions.push_back(conjunct);
    }
    both_streams_push_down_conjunctions.allowed = std::move(both_streams_null_safe_conjunctions);

    /// getConjunctionNodes() classifies a conjunct as pushable to a side when all of its inputs are
    /// allowed inputs of that side. A conjunct with no inputs (a pure constant such as a literal `1`
    /// or a folded `NULL`) satisfies this trivially, so it is classified as pushable to EVERY side,
    /// including a side that is disabled for push-down. A side is disabled exactly when its allowed
    /// input set is empty, which is how the non-preserved side of an OUTER join is modeled. Pushing a
    /// constant to a non-preserved side and dropping it from the post-join filter is wrong: a falsy or
    /// NULL constant filters out that side's input, the OUTER join then fabricates non-matched rows
    /// with the side's columns defaulted, and those rows escape the now constant-free post-join filter.
    /// Move such no-input conjuncts back to the post-join filter, where they correctly constrain every
    /// output row. This is applied only to a disabled side: pushing a constant to an enabled (preserved)
    /// side is equivalent to keeping it in the post-join filter and is the intended push-down behaviour,
    /// so the classification for enabled sides is left intact.
    auto keep_conjuncts_depending_on_allowed_input = [](ConjunctionNodes & conjunctions, const UnorderedSetWithMemoryTracking<const Node *> & allowed_nodes)
    {
        NodeRawConstPtrs kept;
        for (const auto * conjunct : conjunctions.allowed)
        {
            if (conjunctDependsOnAllowedInput(conjunct, allowed_nodes))
                kept.push_back(conjunct);
            else
                conjunctions.rejected.push_back(conjunct);
        }
        conjunctions.allowed = std::move(kept);
    };

    const bool left_stream_push_down_enabled = !left_stream_allowed_nodes.empty();
    const bool right_stream_push_down_enabled = !right_stream_allowed_nodes.empty();

    /// If no row passes the filter, the join output is already empty once a side that may be filtered
    /// receives it, so a disabled side can receive the no-input conjuncts too and is not read in vain.
    if (!filter_is_always_false)
    {
        if (!left_stream_push_down_enabled)
            keep_conjuncts_depending_on_allowed_input(left_stream_push_down_conjunctions, left_stream_allowed_nodes);
        if (!right_stream_push_down_enabled)
            keep_conjuncts_depending_on_allowed_input(right_stream_push_down_conjunctions, right_stream_allowed_nodes);
        /// A both-streams conjunct is pushed to BOTH sides, so a no-input conjunct here is unsafe if
        /// EITHER side is disabled.
        if (!left_stream_push_down_enabled || !right_stream_push_down_enabled)
            keep_conjuncts_depending_on_allowed_input(both_streams_push_down_conjunctions, both_streams_allowed_nodes);
    }

    auto conjunction_atoms = extractConjunctionAtomsInWrittenOrder(predicate);

    /// Two copies of a runtime filter may pass different rows, and a match removed from the side an OUTER or ANTI
    /// join only matches against makes that join emit a row it would not, so no equivalent copy is pushed there.
    auto collect_side_conjunctions_in_written_order = [&](const NodeRawConstPtrs & side_allowed_conjunctions, bool keep_runtime_filters_out)
    {
        std::unordered_set<const Node *> remaining(side_allowed_conjunctions.begin(), side_allowed_conjunctions.end());
        for (const auto * conjunct : both_streams_push_down_conjunctions.allowed)
            if (!keep_runtime_filters_out || !dependsOnJoinRuntimeFilter(conjunct))
                remaining.insert(conjunct);

        NodeRawConstPtrs ordered;
        ordered.reserve(remaining.size());
        for (const auto * atom : conjunction_atoms)
            if (remaining.erase(atom) != 0)
                ordered.push_back(atom);
        chassert(remaining.empty());
        return ordered;
    };

    NodeRawConstPtrs left_stream_allowed_conjunctions = collect_side_conjunctions_in_written_order(
        left_stream_push_down_conjunctions.allowed, keep_runtime_filters_out_of_left_stream);
    NodeRawConstPtrs right_stream_allowed_conjunctions = collect_side_conjunctions_in_written_order(
        right_stream_push_down_conjunctions.allowed, keep_runtime_filters_out_of_right_stream);

    UnorderedSetWithMemoryTracking<const Node *> rejected_conjunctions_set;
    rejected_conjunctions_set.insert(left_stream_push_down_conjunctions.rejected.begin(), left_stream_push_down_conjunctions.rejected.end());
    rejected_conjunctions_set.insert(right_stream_push_down_conjunctions.rejected.begin(), right_stream_push_down_conjunctions.rejected.end());
    rejected_conjunctions_set.insert(both_streams_push_down_conjunctions.rejected.begin(), both_streams_push_down_conjunctions.rejected.end());
    rejected_conjunctions_set.insert(both_streams_push_down_conjunctions.allowed.begin(), both_streams_push_down_conjunctions.allowed.end());

    for (const auto & left_stream_allowed_conjunction : left_stream_allowed_conjunctions)
        rejected_conjunctions_set.erase(left_stream_allowed_conjunction);

    for (const auto & right_stream_allowed_conjunction : right_stream_allowed_conjunctions)
        rejected_conjunctions_set.erase(right_stream_allowed_conjunction);

    const size_t rejected_count = rejected_conjunctions_set.size();
    NodeRawConstPtrs rejected_conjunctions;
    rejected_conjunctions.reserve(rejected_count);
    for (const auto * atom : conjunction_atoms)
        if (rejected_conjunctions_set.erase(atom) != 0)
            rejected_conjunctions.push_back(atom);
    chassert(rejected_conjunctions.size() == rejected_count);

    UnorderedMapWithMemoryTracking<const Node *, const Node *> left_stream_cloned_nodes_mapping;
    UnorderedMapWithMemoryTracking<const Node *, const Node *> right_stream_cloned_nodes_mapping;
    auto left_stream_filter_to_push_down = createActionsForConjunction(
        left_stream_allowed_conjunctions, left_stream_header.getColumnsWithTypeAndName(), &left_stream_cloned_nodes_mapping);
    auto right_stream_filter_to_push_down = createActionsForConjunction(
        right_stream_allowed_conjunctions, right_stream_header.getColumnsWithTypeAndName(), &right_stream_cloned_nodes_mapping);

    auto replace_equivalent_columns_in_filter = [&equivalent_expression_nodes, &null_rejecting_equivalent_columns](
        const ActionsDAG & filter,
        size_t filter_pos,
        const Block & stream_header,
        const UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> & columns_to_replace,
        const UnorderedMapWithMemoryTracking<const Node *, const Node *> & cloned_nodes_mapping)
    {
        std::unordered_map<const ActionsDAG::Node *, ColumnWithTypeAndName> input_nodes_to_replace;
        /// replacements that are never null in a matched row
        NameSet null_rejecting_keys;

        auto replace = [&](const ActionsDAG::Node * node, const auto & replacement)
        {
            const auto & [replaced_name, column] = replacement;
            input_nodes_to_replace.insert_or_assign(node, column);
            if (null_rejecting_equivalent_columns.contains(replaced_name) && isNullableOrLowCardinalityNullable(column.type))
                null_rejecting_keys.insert(column.name);
        };

        /// A key that is an expression is replaced as a whole. Its name tells nothing about its inputs,
        /// so the rules below, which go by the name, do not apply to it.
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> expression_nodes;
        for (const auto & [node, name] : equivalent_expression_nodes)
        {
            auto cloned_it = cloned_nodes_mapping.find(node);
            if (cloned_it == cloned_nodes_mapping.end())
                continue;

            expression_nodes.insert(cloned_it->second);
            if (auto it = columns_to_replace.find(name); it != columns_to_replace.end())
                replace(cloned_it->second, *it);
        }

        for (const auto & node : filter.getNodes())
        {
            if (expression_nodes.contains(&node))
                continue;

            auto it = columns_to_replace.find(node.result_name);
            if (it == columns_to_replace.end())
                continue;

            std::vector<const ActionsDAG::Node *> input_nodes;
            visitReachableNodes({&node}, [&](const ActionsDAG::Node * current)
            {
                if (current->type == ActionsDAG::ActionType::INPUT)
                    input_nodes.push_back(current);
                return VisitResult::Continue;
            });

            /// `Cast JOIN USING columns` preserves the original result name on derived nodes.
            /// Replacing such nodes directly would drop the cast. Rebind the unique source input
            /// of the equivalent expression instead, so the conversion chain is preserved.
            if (input_nodes.size() != 1)
                continue;

            /// An input that is a key itself keeps that key's replacement, or an expression over it would be applied twice.
            if (&node != input_nodes.front() && columns_to_replace.contains(input_nodes.front()->result_name))
                continue;

            replace(input_nodes.front(), *it);
        }

        auto updated_filter = *buildFilterActionsDAGImpl(
            {filter.getOutputs()[filter_pos]},
            [&](const ActionsDAG::Node * node) -> const ColumnWithTypeAndName *
            {
                auto it = input_nodes_to_replace.find(node);
                if (it == input_nodes_to_replace.end())
                    return nullptr;
                return &it->second;
            },
            true /* single_output_condition_node */);
        chassert(updated_filter.getOutputs().size() == 1);

        skipNullKeysBeforeThrowingAtoms(updated_filter, null_rejecting_keys);

        /** If result filter to left or right stream has column that is one of the stream inputs, we need distinguish filter column from
          * actual input column. It is necessary because after filter step, filter column became constant column with value 1, and
          * not all JOIN algorithms properly work with constants.
          *
          * Example: SELECT key FROM ( SELECT key FROM t1 ) AS t1 JOIN ( SELECT key FROM t1 ) AS t2 ON t1.key = t2.key WHERE key;
          */
        const auto * stream_filter_node = updated_filter.getOutputs()[0];
        if (stream_header.has(stream_filter_node->result_name))
        {
            const auto & alias_node = updated_filter.addAlias(*stream_filter_node, "__filter" + stream_filter_node->result_name);
            updated_filter.getOutputs()[0] = &alias_node;
        }

        std::unordered_map<std::string, std::list<const Node *>> updated_filter_inputs;

        for (const auto & input : updated_filter.getInputs())
            updated_filter_inputs[input->result_name].push_back(input);

        for (const auto & input : filter.getInputs())
        {
            if (updated_filter_inputs.contains(input->result_name))
                continue;

            const Node * updated_filter_input_node = nullptr;

            auto it = columns_to_replace.find(input->result_name);
            if (it != columns_to_replace.end())
                updated_filter_input_node = &updated_filter.addInput(it->second);
            else
                updated_filter_input_node = &updated_filter.addInput({input->column, input->result_type, input->result_name});

            updated_filter_inputs[input->result_name].push_back(updated_filter_input_node);
        }

        for (const auto & input_column : stream_header.getColumnsWithTypeAndName())
        {
            const Node * input = nullptr;
            auto & list = updated_filter_inputs[input_column.name];
            if (list.empty())
            {
                input = &updated_filter.addInput(input_column);
            }
            else
            {
                input = list.front();
                list.pop_front();
            }

            if (input != updated_filter.getOutputs()[0])
                updated_filter.outputs.push_back(input);
        }

        return updated_filter;
    };

    if (left_stream_filter_to_push_down)
        left_stream_filter_to_push_down->dag = replace_equivalent_columns_in_filter(left_stream_filter_to_push_down->dag,
            left_stream_filter_to_push_down->filter_pos,
            left_stream_header,
            equivalent_right_stream_column_to_left_stream_column,
            left_stream_cloned_nodes_mapping);

    if (right_stream_filter_to_push_down)
        right_stream_filter_to_push_down->dag = replace_equivalent_columns_in_filter(right_stream_filter_to_push_down->dag,
            right_stream_filter_to_push_down->filter_pos,
            right_stream_header,
            equivalent_left_stream_column_to_right_stream_column,
            right_stream_cloned_nodes_mapping);

    /*
     * We should check the presence of a split filter column name in stream columns to avoid removing the required column.
     *
     * Example:
     * A filter expression is `a AND b = c`, but `b` and `c` belong to another side of the join and not in allowed columns to push down,
     * so the final split filter is just `a`.
     * In this case `a` can be in stream columns but not `and(a, equals(b, c))`.
     */

    bool left_stream_filter_removes_filter = true;
    bool right_stream_filter_removes_filter = true;
    std::optional<ActionsDAG> left_stream_filter_to_push_down_dag;
    std::optional<ActionsDAG> right_stream_filter_to_push_down_dag;

    if (left_stream_filter_to_push_down)
    {
        const auto & left_stream_filter_column_name = left_stream_filter_to_push_down->dag.getOutputs()[0]->result_name;
        left_stream_filter_removes_filter = !left_stream_header.has(left_stream_filter_column_name);
        left_stream_filter_to_push_down_dag = std::move(left_stream_filter_to_push_down->dag);
    }

    if (right_stream_filter_to_push_down)
    {
        const auto & right_stream_filter_column_name = right_stream_filter_to_push_down->dag.getOutputs()[0]->result_name;
        right_stream_filter_removes_filter = !right_stream_header.has(right_stream_filter_column_name);
        right_stream_filter_to_push_down_dag = std::move(right_stream_filter_to_push_down->dag);
    }

    ActionsDAG::ActionsForJOINFilterPushDown result{
        .left_stream_filter_to_push_down = std::move(left_stream_filter_to_push_down_dag),
        .left_stream_filter_removes_filter = left_stream_filter_removes_filter,
        .right_stream_filter_to_push_down = std::move(right_stream_filter_to_push_down_dag),
        .right_stream_filter_removes_filter = right_stream_filter_removes_filter,
        .is_filter_const_after_all_push_downs = false};

    if (!result.left_stream_filter_to_push_down && !result.right_stream_filter_to_push_down)
        return result;

    /// Now, when actions are created, update the current DAG.
    result.is_filter_const_after_all_push_downs = removeUnusedConjunctions(std::move(rejected_conjunctions), predicate, removes_filter);

    return result;
}

bool ActionsDAG::dependsOnJoinRuntimeFilter(const Node * condition)
{
    return anyReachableNode({condition}, [](const Node * node) { return node->is_runtime_filter_id; });
}

bool ActionsDAG::removeJoinRuntimeFilterConditions(size_t filter_output, bool removes_filter)
{
    Node * predicate = const_cast<Node *>(outputs.at(filter_output));
    if (!dependsOnJoinRuntimeFilter(predicate))
        return false;

    /// The filter column can be an alias of the conjunction.
    auto conditions = extractConjunctionAtomsInWrittenOrder(predicate->getWithoutAlias());
    std::erase_if(conditions, dependsOnJoinRuntimeFilter);

    return removeUnusedConjunctions(std::move(conditions), predicate, removes_filter);
}

bool ActionsDAG::removeUnusedConjunctions(NodeRawConstPtrs rejected_conjunctions, Node * predicate, bool removes_filter)
{
    /// When the whole predicate was split, it stays an output: the caller knows whether its filter removes it.
    const bool is_whole_predicate_split = rejected_conjunctions.empty();
    if (!is_whole_predicate_split)
    {
        /// Predicate is conjunction, where both allowed and rejected sets are not empty.

        NodeRawConstPtrs new_children = std::move(rejected_conjunctions);

        FunctionOverloadResolverPtr func_builder_and
            = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());

        const Node * rejected = nullptr;
        bool rejected_is_surviving_and = false;
        if (new_children.size() == 1)
            rejected = new_children.front();
        else
        {
            rejected = &addFunction(func_builder_and, new_children, {});
            rejected_is_surviving_and = true;
        }

        /// A surviving `and` already yields 0 or 1, so only a declared type it does not already
        /// carry needs restoring; by name, because `Bool` equals `UInt8` but prints `true`.
        const bool needs_type_restoration = !rejected_is_surviving_and
            || rejected->result_type->getName() != predicate->result_type->getName();
        DataTypePtr declared_type;
        if (!removes_filter && needs_type_restoration)
        {
            if (rejected_is_surviving_and && predicate->result_type->isNullable() && !rejected->result_type->isNullable())
            {
                /// A carrier is picked by name, because that makes the choice stable for unordered rejected conjuncts.
                /// An `equals` is picked last: wrapped, it is no longer read as a JOIN key.
                auto carrier_key = [](const Node * node)
                {
                    bool is_equals = node->type == ActionType::FUNCTION && node->function_base->getName() == "equals";
                    return std::pair<bool, std::string_view>(!is_equals, node->result_name);
                };

                size_t carrier = 0;
                for (size_t i = 1; i < new_children.size(); ++i)
                    if (carrier_key(new_children[i]) > carrier_key(new_children[carrier]))
                        carrier = i;

                NodeRawConstPtrs retyped_children = new_children;
                retyped_children[carrier] = &addBooleanCondition(*retyped_children[carrier], predicate->result_type, nullptr);
                rejected = &addFunction(func_builder_and, std::move(retyped_children), {});
            }

            /// `and` reports `Bool` only for an argument that is exactly `Bool`, not `Nullable(Bool)`,
            /// but `Bool` equals `UInt8`, so the surviving `and` can declare that name itself.
            if (rejected_is_surviving_and && rejected->result_type->equals(*predicate->result_type))
                declared_type = predicate->result_type;
            else
            {
                const auto * converted = &addBooleanCondition(*rejected, predicate->result_type, nullptr);
                rejected_is_surviving_and &= converted == rejected;
                rejected = converted;
            }
        }

        Node node;
        if (rejected_is_surviving_and)
        {
            /// `getConjunctionNodes` descends only through a node that is itself a function `and`, so an
            /// alias here would hide the whole remainder from a later split of this filter.
            node = *rejected;
            node.result_name = predicate->result_name;
            if (declared_type)
                node.result_type = declared_type;
        }
        else
        {
            node.type = ActionType::ALIAS;
            node.result_name = predicate->result_name;
            node.result_type = rejected->result_type;
            node.children = {rejected};
        }
        *predicate = std::move(node);
    }

    UnorderedSetWithMemoryTracking<const Node *> used_inputs;
    for (const auto * input : inputs)
        used_inputs.insert(input);

    removeUnusedActions(used_inputs);

    return is_whole_predicate_split;
}
namespace
{

template <typename ReplacementLookup>
std::optional<ActionsDAG> buildFilterActionsDAGImpl(
    const ActionsDAG::NodeRawConstPtrs & filter_nodes,
    ReplacementLookup && replacement_lookup,
    bool single_output_condition_node)
{
    if (filter_nodes.empty())
        return {};

    struct Frame
    {
        const ActionsDAG::Node * node = nullptr;
        bool visited_children = false;
    };

    ActionsDAG result_dag;
    std::unordered_map<std::string, const ActionsDAG::Node *> result_inputs;
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> node_to_result_node;

    size_t filter_nodes_size = filter_nodes.size();

    std::vector<Frame> nodes_to_process;
    nodes_to_process.reserve(filter_nodes_size);

    for (const auto & node : filter_nodes)
        nodes_to_process.push_back({node, false /*visited_children*/});

    while (!nodes_to_process.empty())
    {
        auto & node_to_process = nodes_to_process.back();
        const auto * node = node_to_process.node;

        /// Already visited node
        if (node_to_result_node.contains(node))
        {
            nodes_to_process.pop_back();
            continue;
        }

        const ActionsDAG::Node * result_node = nullptr;

        if (const auto * replacement = replacement_lookup(node))
        {
            auto & result_input = result_inputs[replacement->name];
            if (!result_input)
                result_input = &result_dag.addInput(*replacement);

            node_to_result_node.emplace(node, result_input);
            nodes_to_process.pop_back();
            continue;
        }

        if (!node_to_process.visited_children)
        {
            node_to_process.visited_children = true;

            for (const auto & child : node->children)
                nodes_to_process.push_back({child, false /*visited_children*/});

            /// If node has children process them first
            if (!node->children.empty())
                continue;
        }

        auto node_type = node->type;

        switch (node_type)
        {
            case ActionsDAG::ActionType::INPUT:
            {
                auto & result_input = result_inputs[node->result_name];
                if (!result_input)
                    result_input = &result_dag.addInput({node->column, node->result_type, node->result_name});
                result_node = result_input;
                break;
            }
            case ActionsDAG::ActionType::COLUMN:
            {
                /// Propagate `is_runtime_filter_id` too: this rebuilds COLUMN nodes from scratch (unlike
                /// the whole-node copies in clone/split/merge), and filter pushdown/merge is re-run after
                /// `tryAddJoinRuntimeFilter`, so without this a rebuilt runtime-filter carrier would lose
                /// its mark and hash its volatile value again.
                result_node = &result_dag.addColumn(
                    node->column, node->result_type, node->result_name,
                    node->is_deterministic_constant, node->is_masked_secret, node->is_runtime_filter_id);
                break;
            }
            case ActionsDAG::ActionType::ALIAS:
            {
                const auto * child = node->children.front();
                result_node = &result_dag.addAlias(*(node_to_result_node.find(child)->second), node->result_name);
                break;
            }
            case ActionsDAG::ActionType::ARRAY_JOIN:
            {
                const auto * child = node->children.front();
                result_node = &result_dag.addArrayJoin(*(node_to_result_node.find(child)->second), {});
                break;
            }
            case ActionsDAG::ActionType::FUNCTION:
            {
                ActionsDAG::NodeRawConstPtrs function_children;
                function_children.reserve(node->children.size());

                FunctionOverloadResolverPtr function_overload_resolver;

                String result_name;
                if (node->function_base->getName() == "indexHint")
                {
                    ActionsDAG::NodeRawConstPtrs children;
                    if (const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(node->function_base.get()))
                    {
                        if (const auto * index_hint = typeid_cast<const FunctionIndexHint *>(adaptor->getFunction().get()))
                        {
                            ActionsDAG index_hint_filter_dag;
                            const auto & index_hint_args = index_hint->getActions().getOutputs();

                            if (!index_hint_args.empty())
                                index_hint_filter_dag = *buildFilterActionsDAGImpl(index_hint_args,
                                    replacement_lookup,
                                    false /*single_output_condition_node*/);

                            auto index_hint_function_clone = std::make_shared<FunctionIndexHint>();
                            index_hint_function_clone->setActions(std::move(index_hint_filter_dag));
                            index_hint_function_clone->setImplied(index_hint->isImplied());
                            function_overload_resolver = std::make_shared<FunctionToOverloadResolverAdaptor>(std::move(index_hint_function_clone));
                            /// Keep the unique name like "indexHint(foo)" instead of replacing it
                            /// with "indexHint()". Otherwise index analysis (which does look at
                            /// indexHint arguments that we're hiding here) will get confused by the
                            /// multiple substantially different nodes with the same result name.
                            result_name = node->result_name;
                        }
                    }
                }

                for (const auto & child : node->children)
                    function_children.push_back(node_to_result_node.find(child)->second);

                auto function_arguments = getFunctionArguments(function_children);
                auto function_base = function_overload_resolver ? function_overload_resolver->build(function_arguments.first) : node->function_base;

                result_node = &result_dag.addFunction(
                    function_base,
                    std::move(function_children),
                    result_name);
                break;
            }
            case ActionsDAG::ActionType::PLACEHOLDER:
            {
                /// TODO: check if it's correct
                result_node = &result_dag.addPlaceholder(node->result_name, node->result_type);
                break;
            }
        }

        node_to_result_node.emplace(node, result_node);
        nodes_to_process.pop_back();
    }

    auto & result_dag_outputs = result_dag.getOutputs();
    result_dag_outputs.reserve(filter_nodes_size);

    for (const auto & node : filter_nodes)
        result_dag_outputs.push_back(node_to_result_node.find(node)->second);

    if (result_dag_outputs.size() > 1 && single_output_condition_node)
    {
        FunctionOverloadResolverPtr func_builder_and = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
        result_dag_outputs = { &result_dag.addFunction(func_builder_and, result_dag_outputs, {}) };
    }

    return result_dag;
}

}

std::optional<ActionsDAG> ActionsDAG::buildFilterActionsDAG(
    const NodeRawConstPtrs & filter_nodes,
    const UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> & node_name_to_input_node_column,
    bool single_output_condition_node)
{
    /// Only INPUT nodes should be replaced from the map.  Non-INPUT nodes (ALIAS,
    /// FUNCTION, etc.) represent computed values — replacing them with a raw INPUT
    /// would discard the computation chain (e.g. a CAST inserted by an
    /// ExpressionStep when a MaterializedView maps one column type to another).
    /// Discarding the chain leads to incorrect key extraction in storage filter
    /// push-down and therefore to wrong query results (see #83894).
    auto replacement_lookup = [&](const ActionsDAG::Node * node) -> const ColumnWithTypeAndName *
    {
        if (node->type != ActionsDAG::ActionType::INPUT)
            return nullptr;
        auto it = node_name_to_input_node_column.find(node->result_name);
        if (it == node_name_to_input_node_column.end())
            return nullptr;
        /// The replacement must not change the type: the parent FUNCTION nodes are rebuilt with
        /// their existing function_base, so a differently-typed input makes the DAG inconsistent
        /// (the declared result type no longer matches what the function returns for the new
        /// argument types). This happens when a predicate typed against a view header is pushed
        /// down to the underlying storage where a column of the same name has another type, e.g.
        /// `engine` is `Nullable(String)` in the `information_schema.tables` view but `String` in
        /// `system.tables`. Keeping the original input is safe: the subtree is then just not
        /// evaluated over the storage columns, and the filter is still applied upstream.
        if (!it->second.type->equals(*node->result_type))
            return nullptr;
        return &it->second;
    };

    return buildFilterActionsDAGImpl(filter_nodes, replacement_lookup, single_output_condition_node);
}

namespace
{

/// An `and` with several parents is expanded once, at its first use in the order of the result.
ActionsDAG::NodeRawConstPtrs extractConjunctionAtomsImpl(const ActionsDAG::Node * predicate, bool written_order)
{
    ActionsDAG::NodeRawConstPtrs atoms;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> expanded;
    std::stack<const ActionsDAG::Node *> stack;
    stack.push(predicate);

    while (!stack.empty())
    {
        const auto * node = stack.top();
        stack.pop();
        if (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->getName() == "and")
        {
            if (expanded.insert(node).second)
            {
                if (written_order)
                {
                    for (auto it = node->children.rbegin(); it != node->children.rend(); ++it)
                        stack.push(*it);
                }
                else
                {
                    for (const auto * arg : node->children)
                        stack.push(arg);
                }
            }
            continue;
        }

        atoms.push_back(node);
    }

    return atoms;
}

}

ActionsDAG::NodeRawConstPtrs ActionsDAG::extractConjunctionAtoms(const Node * predicate)
{
    return extractConjunctionAtomsImpl(predicate, /*written_order=*/ false);
}

ActionsDAG::NodeRawConstPtrs ActionsDAG::extractConjunctionAtomsInWrittenOrder(const Node * predicate)
{
    return extractConjunctionAtomsImpl(predicate, /*written_order=*/ true);
}

ActionsDAG ActionsDAG::restrictFilterDAGToInputs(const ActionsDAG::Node * filter_node, const NameSet & available_inputs) const
{
    /// The projection evaluates the filter on rows the main read may skip, and a weakened `AND` evaluates its later
    /// operands on more rows, so the `OR` walk is kept only if no `OR` it weakened can throw or change on re-evaluation.
    /// Outside such an `OR` the restriction is the same as without the walk.
    std::unordered_set<const Node *> substitutes;
    auto restricted = restrictFilterDAGToInputsImpl(filter_node, available_inputs, /*walk_or=*/true, &substitutes);

    auto is_number = [](const Node * node) { return isNativeNumber(removeLowCardinalityAndNullable(node->result_type)); };
    auto is_total = [&](const Node & node)
    {
        if (node.type == ActionType::INPUT || node.type == ActionType::COLUMN || node.type == ActionType::ALIAS)
            return true;
        if (node.type != ActionType::FUNCTION || !node.function_base)
            return false;
        const auto & name = node.function_base->getName();
        if (name == "and" || name == "or")
            return true;
        if (name == "equals" || name == "notEquals" || name == "less" || name == "greater" || name == "lessOrEquals"
            || name == "greaterOrEquals")
            return std::ranges::all_of(node.children, is_number);
        if (name == "in" || name == "notIn")
            return is_number(node.children.front());
        return false;
    };

    auto is_safe = [&](const Node & or_node)
    {
        bool weakened = false;
        bool total = true;
        visitReachableNodes({&or_node}, [&](const Node * node)
        {
            weakened |= substitutes.contains(node);
            total &= is_total(*node);
            return VisitResult::Continue;
        });
        return !weakened || total;
    };

    for (const auto & node : restricted.nodes)
        if (node.type == ActionType::FUNCTION && node.function_base && node.function_base->getName() == "or" && !is_safe(node))
            return restrictFilterDAGToInputsImpl(filter_node, available_inputs, /*walk_or=*/false);
    return restricted;
}

ActionsDAG ActionsDAG::restrictFilterDAGToInputsImpl(
    const ActionsDAG::Node * filter_node,
    const NameSet & available_inputs,
    bool walk_or,
    std::unordered_set<const Node *> * substitutes) const
{
    ActionsDAG actions;
    UnorderedMapWithMemoryTracking<const Node *, const Node *> copy_map;
    std::unordered_map<const ActionsDAG::Node *, bool> can_compute;

    /** Substituting a true constant for a non-computable conjunct weakens an `AND`, which is only sound
      * where the predicate is used with positive polarity. Under a `NOT`, a comparison or a conditional's
      * branch condition the weakened `AND` makes the whole predicate stronger - `NOT (a AND b)` becomes
      * `NOT (a)` - and rows that do match the filter are then pruned away.
      *
      * So collect the `AND`s reached from the filter through `AND`s (and `OR`s with `walk_or`) only, which is where the
      * polarity is known to be positive. A node with more than one parent may also be reachable through
      * some other function, so require a single parent while descending. The substitution is recorded
      * against the child, so the child must have a single parent too.
      */
    std::unordered_map<const Node *, size_t> num_parents;
    std::unordered_set<const Node *> conjuncts_safe_to_drop;
    {
        /// Count parents within the `filter_node` subgraph, not in `nodes`: the caller may pass a node of
        /// another DAG of which this one is a clone. Only a parent inside the subgraph can observe a
        /// substitution anyway, because that is all Phase 2 copies.
        visitReachableNodes({filter_node}, [&](const Node * node)
        {
            for (const auto * child : node->children)
                ++num_parents[child];
            return VisitResult::Continue;
        });

        auto is_function = [](const Node * candidate, std::string_view name)
        {
            return candidate->type == ActionType::FUNCTION && candidate->function_base
                && candidate->function_base->getName() == name;
        };

        /// `OR` is monotone in each operand like `AND`, also with NULLs, so an `AND` under it keeps the polarity.
        auto is_and_or_or = [&](const Node * candidate)
        {
            return is_function(candidate, "and") || (walk_or && is_function(candidate, "or"));
        };

        /// An alias is the same value under a new name, so it keeps the polarity of what it wraps. A filter
        /// often arrives wrapped in one, and an `AND` behind it is just as safe as an unwrapped one.
        auto skip_aliases = [&](const Node * node)
        {
            while (node->type == ActionType::ALIAS && num_parents[node->children.front()] == 1)
                node = node->children.front();
            return node;
        };

        std::stack<const Node *> to_visit;
        if (const auto * root = skip_aliases(filter_node); is_and_or_or(root))
            to_visit.push(root);

        while (!to_visit.empty())
        {
            const auto * node = to_visit.top();
            to_visit.pop();

            if (is_function(node, "and"))
                conjuncts_safe_to_drop.insert(node);

            for (const auto * child : node->children)
                if (num_parents[child] == 1)
                    if (const auto * nested = skip_aliases(child); is_and_or_or(nested))
                        to_visit.push(nested);
        }
    }

    /// Phase 1: Traverse the DAG and determine which nodes can be computed
    {
        struct Frame
        {
            const ActionsDAG::Node * node;
            size_t next_child_to_visit = 0;
            bool can_compute_all_children = true;
        };

        std::stack<Frame> stack;
        stack.push({filter_node});
        while (!stack.empty())
        {
            auto & frame = stack.top();
            bool need_visit_child = false;

            while (frame.next_child_to_visit < frame.node->children.size())
            {
                const auto * child = frame.node->children[frame.next_child_to_visit];
                auto it = can_compute.find(child);
                if (it == can_compute.end())
                {
                    stack.push({child});
                    need_visit_child = true;
                    break;
                }

                /// If child is not computable, attempt to substitute it with a constant.
                /// Currently, only "and" function is supported.
                if (!it->second)
                {
                    if (frame.node->type == ActionsDAG::ActionType::FUNCTION)
                    {
                        const auto & name = frame.node->function_base->getName();

                        /// Replace non-computable child in "and" with constant true. `Nullable(Nothing)` has no true value.
                        if (name == "and" && conjuncts_safe_to_drop.contains(frame.node) && num_parents[child] == 1)
                        {
                            Field true_value = convertFieldToType(Field(static_cast<UInt64>(1)), *child->result_type);
                            if (!true_value.isNull())
                            {
                                auto const_column = child->result_type->createColumnConst(0, true_value);
                                copy_map[child] = &actions.addColumn(std::move(const_column), child->result_type, child->result_name);
                                if (substitutes)
                                    substitutes->insert(copy_map[child]);

                                /// Mark as now computable (since we substituted it)
                                it->second = true;
                            }
                        }
                    }
                }

                frame.can_compute_all_children &= it->second;
                ++frame.next_child_to_visit;
            }

            if (need_visit_child)
                continue;

            if (frame.node->type == ActionsDAG::ActionType::INPUT)
                can_compute[frame.node] = available_inputs.contains(frame.node->result_name);
            else
            {
                /// The filter is computed again on the table rows, so a function that can return another value on each
                /// evaluation, such as `rand`, cannot be computed here.
                can_compute[frame.node] = frame.can_compute_all_children
                    && allNodeFunctions(*frame.node, [](const IFunctionBase & function) { return function.isDeterministicInScopeOfQuery(); });
            }

            stack.pop();
        }
    }

    /// A non-computable conjunct was left in place, so the filter cannot be expressed over
    /// `available_inputs`. An always-true filter keeps the contract that the result only widens the
    /// original; reconstructing this one would reference an input that is not available.
    if (auto it = can_compute.find(filter_node); it == can_compute.end() || !it->second)
    {
        ActionsDAG all_true;
        auto uint8_type = make_intrusive<DataTypeUInt8>();
        all_true.outputs.push_back(&all_true.addColumn(uint8_type->createColumnConst(0, 1), uint8_type, "true"));
        return all_true;
    }

    /// Phase 2: Reconstruct the DAG using copy_map
    visitNodesPostOrder(
        {filter_node},
        [&](const Node * node)
        {
            auto & copy_node = copy_map[node];
            copy_node = &actions.nodes.emplace_back(*node);

            if (node->type == ActionType::INPUT)
                actions.inputs.push_back(copy_node);
        },
        [&](const Node * node) { return copy_map.contains(node); });

    for (auto & node : actions.nodes)
        for (auto & child : node.children)
            child = copy_map[child];

    actions.outputs.push_back(copy_map[filter_node]);

    return actions;
}

FindOriginalNodeForOutputName::FindOriginalNodeForOutputName(const ActionsDAG & actions_)
{
    const auto & actions_outputs = actions_.getOutputs();
    for (const auto * output_node : actions_outputs)
    {
        /// find input node which refers to the output node
        /// consider only aliases on the path
        const auto * node = output_node;
        while (node)
        {
            if (node->type == ActionsDAG::ActionType::ALIAS)
            {
                node = node->children.front();
            }
            /// materiailze() function can occur when dealing with views
            /// TODO: not sure if it should be done here, looks too generic place
            else if (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->getName() == "materialize")
            {
                chassert(node->children.size() == 1);
                node = node->children.front();
            }
            else
                break;
        }
        if (node && node->type == ActionsDAG::ActionType::INPUT)
            index.emplace(output_node->result_name, node);
    }
}

const ActionsDAG::Node * FindOriginalNodeForOutputName::find(const String & output_name)
{
    const auto it = index.find(output_name);
    if (it == index.end())
        return nullptr;

    return it->second;
}


static void serializeCapture(
    const LambdaCapture & capture,
    WriteBuffer & out,
    DataTypeBinaryEncodingVersion type_encoding_version,
    const SerializedSetsRegistry & registry,
    const Block * input_header)
{
    /// `return_name` and the captured names are composed by `calculateActionNodeName`, so they carry the
    /// analyzer's table qualifiers: a lambda capturing `__table1.a` in one plan build captures
    /// `__table2.a` in the other. The lambda's own argument names below are written by the user and are
    /// the same in every build, so they are left alone. See `writeCacheKeyColumnName`.
    /// With `registry.folded_constants` they are left out, see `Node::updateHash`.
    const auto write_name = [&](const String & name)
    {
        if (registry.folded_constants)
            writeStringBinary(String{}, out);
        else if (registry.for_cache_key)
            writeCacheKeyColumnName(name, input_header, out);
        else
            writeStringBinary(name, out);
    };

    write_name(capture.return_name);
    encodeDataType(capture.return_type, out, type_encoding_version);

    writeVarUInt(capture.captured_names.size(), out);
    for (const auto & name : capture.captured_names)
        write_name(name);

    writeVarUInt(capture.captured_types.size(), out);
    for (const auto & type : capture.captured_types)
        encodeDataType(type, out, type_encoding_version);

    writeVarUInt(capture.lambda_arguments.size(), out);
    for (const auto & item : capture.lambda_arguments)
    {
        writeStringBinary(item.name, out);
        encodeDataType(item.type, out, type_encoding_version);
    }
}

/// `function_type` is the type of the lambda: of the `FunctionCapture` node, or of the constant holding the lambda.
/// It is decoded before the lambda itself.
static void deserializeCapture(LambdaCapture & capture, ReadBuffer & in, const IDataType & function_type, size_t max_type_complexity)
{
    const auto * lambda_type = typeid_cast<const DataTypeFunction *>(&function_type);
    if (!lambda_type)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Deserialized lambda has type {}, which is not a Function type", function_type.getName());

    readStringBinary(capture.return_name, in);
    capture.return_type = decodeDataType(in, max_type_complexity);

    UInt64 num_names = 0;
    readVarUInt(num_names, in);
    if (num_names > DEFAULT_NATIVE_BINARY_MAX_NUM_COLUMNS)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Suspiciously many captured names ({}) in a serialized lambda (maximum: {})",
            num_names, DEFAULT_NATIVE_BINARY_MAX_NUM_COLUMNS);
    VectorWithMemoryTracking<String> names(num_names);
    for (auto & name : names)
        readStringBinary(name, in);
    capture.captured_names.assign(std::make_move_iterator(names.begin()), std::make_move_iterator(names.end()));

    UInt64 num_types = 0;
    readVarUInt(num_types, in);
    /// The names and the types are written in lock-step; a mismatch would later make
    /// `FunctionExpression` index past `argument_names` when the lambda is executed.
    if (num_types != num_names)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Serialized lambda capture has {} captured types but {} captured names",
            num_types, num_names);
    VectorWithMemoryTracking<DataTypePtr> types(num_types);
    for (auto & type : types)
        type = decodeDataType(in, max_type_complexity);
    capture.captured_types.assign(std::make_move_iterator(types.begin()), std::make_move_iterator(types.end()));

    UInt64 num_args = 0;
    readVarUInt(num_args, in);
    /// The lambda has the type `Function(types of the lambda arguments) -> return_type`, and the decoder of the type
    /// has bounded its size. So the number of the lambda arguments is known before they are read, and the serialized
    /// data cannot make this loop any longer than that. `checkDeserializedLambda` compares the types themselves.
    const size_t num_argument_types = lambda_type->getArgumentTypes().size();
    if (num_args != num_argument_types)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Serialized lambda capture has {} lambda arguments, but the type of the lambda has {}",
            num_args, num_argument_types);
    capture.lambda_arguments.clear();
    for (size_t i = 0; i < num_args; ++i)
    {
        NameAndTypePair name_and_type;
        readStringBinary(name_and_type.name, in);
        name_and_type.type = decodeDataType(in, max_type_complexity);
        capture.lambda_arguments.push_back(std::move(name_and_type));
    }
}

static void serializeConstant(
    const IDataType & type,
    const IColumn & value,
    WriteBuffer & out,
    ActionsDAGSerializationVersion version,
    SerializedSetsRegistry & registry,
    const Block * input_header)
{
    if (WhichDataType(type).isSet())
    {
        /// Apparently, it is important whether the set is inside constant column or not.
        /// If the set was made from tuple, we can apply constant folding.
        /// Also, constants affect function return type (e.g. for LowCardinality).
        /// However, we cannot always use constant columns because the sets from subquery are not ready yet.
        /// So, here we keep this information in the flag.
        ///
        /// Technically, this information can be restored from the set type.
        /// For now, only sets from subqueries are not constants.
        /// But we cannot get the set type before we deserialize it (this is done after the main plan).
        /// Also, we cannot serialize sets before the main plan, because they are registered lazily on serialization.
        bool is_constant = false;

        const IColumn * maybe_set = &value;
        if (const auto * column_const = typeid_cast<const ColumnConst *>(maybe_set))
        {
            is_constant = true;
            maybe_set = &column_const->getDataColumn();
        }

        const auto * column_set = typeid_cast<const ColumnSet *>(maybe_set);
        if (!column_set)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "ColumnSet is expected for DataTypeSet. Got {}", value.getName());

        UInt8 flags = 0;
        if (is_constant)
            flags |= 1;

        writeBinary(flags, out);

        auto hash = column_set->getData()->getHash();
        writeBinary(hash, out);
        registry.sets.emplace(hash, column_set->getData());
        return;
    }

    if (WhichDataType(type).isFunction())
    {
        const IColumn * maybe_function = &value;
        if (const auto * column_const = typeid_cast<const ColumnConst *>(maybe_function))
            maybe_function = &column_const->getDataColumn();

        const auto * column_function = typeid_cast<const ColumnFunction *>(maybe_function);
        if (!column_function)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "ColumnSet is expected for DataTypeSet. Got {}", value.getName());

        auto function = column_function->getFunction();
        const auto * function_expression = typeid_cast<const FunctionExpression *>(function.get());
        if (!function_expression)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Expected FunctionExpression for ColumnFunction. Got {}", function->getName());

        /// A captured lambda held in a constant column: its names are composed the same way, and it reads
        /// the same header as the step whose payload this constant belongs to, so it is identified the same
        /// way too. Without the header a capture of `__table1.id` and one of `__table2.id` normalize onto
        /// one name and two different higher-order filters share a statistics entry.
        serializeCapture(function_expression->getCapture(), out, version.dataTypeEncodingVersion(), registry, input_header);
        function_expression->getActionsDAGForSemanticAnalysis().serializeNodes(out, version, registry, input_header);

        const auto & captured_columns = column_function->getCapturedColumns();
        writeVarUInt(captured_columns.size(), out);
        for (const auto & captured_column : captured_columns)
        {
            encodeDataType(captured_column.type, out, version.dataTypeEncodingVersion());
            serializeConstant(*captured_column.type, *captured_column.column, out, version, registry, input_header);
        }

        return;
    }

    const auto * const_column = typeid_cast<const ColumnConst *>(&value);
    if (!const_column)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot serialize non-constant column {} as constant", value.getName());

    /// See `Node::updateHash`.
    if (auto source = registry.folded_constants ? registry.folded_constants->tryGetSource(*const_column) : 0)
    {
        writeBinaryLittleEndian(source, out);
        return;
    }

    const auto & data = const_column->getDataColumn();
    type.getDefaultSerialization()->serializeBinary(data, 0, out, getDefaultFormatSettings());
}

/// Check that a deserialized lambda is what `FunctionCaptureOverloadResolver` would have built.
///
/// It refuses to capture an expression with `ARRAY JOIN`: `FunctionExpression` expects its body to keep
/// the number of rows.
///
/// It also takes the types of the captured columns from the inputs of the body, and the planner creates
/// the inputs for the lambda arguments with the types of the arguments. `FunctionExpression` checks the columns
/// it is called with against the signature in `LambdaCapture`, and then passes them to the body by name, so
/// every input of the body must be a captured column or a lambda argument with exactly the declared type.
/// Otherwise the body (which may be JIT-compiled for the types of its inputs) would read a column of another type.
///
/// The body has a single output, the expression of the lambda. `FunctionExpression` finds its result by
/// `return_name` and declares it with `return_type`, and the type of the lambda itself, from which a higher-order
/// function derives its own result type, is `Function(types of the lambda arguments) -> return_type`.
/// So the output of the body must have the declared name and type, and `function_type` (the type of the
/// `FunctionCapture` node, or of the constant holding the lambda) must be the one of the signature. Otherwise
/// a higher-order function would return a column of another type than it declares, which the checks of the
/// result column catch only as far as the columns of the two types differ, and with a `LOGICAL_ERROR`.
///
/// A deserialized lambda is built directly as `FunctionCapture` or `FunctionExpression`, so check the same here,
/// before the body is compiled. Lambdas nested in the body are checked when they are deserialized themselves.
static void checkDeserializedLambda(const ActionsDAG & capture_dag, const LambdaCapture & capture, const IDataType & function_type)
{
    if (capture_dag.hasArrayJoin())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Deserialized lambda body must not contain ARRAY JOIN");

    /// `deserializeCapture` has checked that there are as many captured types as captured names.
    ///
    /// The names must be distinct, as the planner makes them: it refuses a lambda with a repeated argument name,
    /// the captured columns are the inputs of the body that are not lambda arguments, and the body has one input
    /// per name. `FunctionExpression` puts the captured columns and then the lambda arguments into one block under
    /// these names, where a repeated name stands for the first of its columns, so a captured column would silently
    /// replace a lambda argument, or another captured column, of the same name.
    std::unordered_map<std::string_view, const IDataType *> declared_types;
    auto declare = [&](const String & name, const DataTypePtr & type)
    {
        if (!declared_types.emplace(name, type.get()).second)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Deserialized lambda declares more than one captured column or lambda argument with the name {}", name);
    };

    for (size_t i = 0; i < capture.captured_names.size(); ++i)
        declare(capture.captured_names[i], capture.captured_types[i]);

    for (const auto & lambda_argument : capture.lambda_arguments)
        declare(lambda_argument.name, lambda_argument.type);

    std::unordered_set<std::string_view> input_names;
    for (const auto * input : capture_dag.getInputs())
    {
        auto declared = declared_types.find(input->result_name);
        if (declared == declared_types.end())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Deserialized lambda body has input {} of type {}, which is neither a captured column nor a lambda argument",
                input->result_name, input->result_type->getName());

        if (!input->result_type->equals(*declared->second))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Deserialized lambda body has input {} of type {}, but the lambda declares it with type {}",
                input->result_name, input->result_type->getName(), declared->second->getName());

        if (!input_names.emplace(input->result_name).second)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Deserialized lambda body has more than one input with the name {}", input->result_name);
    }

    const auto & outputs = capture_dag.getOutputs();
    if (outputs.size() != 1 || outputs.front()->result_name != capture.return_name)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Deserialized lambda body must have the single output {}, which the lambda returns", capture.return_name);

    const auto & body_type = outputs.front()->result_type;
    if (!body_type->equals(*capture.return_type))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Deserialized lambda body has output {} of type {}, but the lambda declares the return type {}",
            capture.return_name, body_type->getName(), capture.return_type->getName());

    DataTypes argument_types;
    argument_types.reserve(capture.lambda_arguments.size());
    for (const auto & lambda_argument : capture.lambda_arguments)
        argument_types.push_back(lambda_argument.type);

    const DataTypeFunction signature_type(argument_types, capture.return_type);
    if (!function_type.equals(signature_type))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Deserialized lambda has type {}, but its signature is {}", function_type.getName(), signature_type.getName());
}

/// `FunctionCapture` is called with the captured columns, and a lambda folded into a constant holds them:
/// they are the first arguments of `FunctionExpression`, which declares them with `captured_types`. The planner
/// passes exactly the columns named in `captured_names`, so there must be as many of them, with the same types.
/// `ColumnFunction` would refuse other columns only with a `LOGICAL_ERROR`, when the lambda is created or called.
static void checkDeserializedLambdaCapturedColumnsCount(const LambdaCapture & capture, size_t num_columns)
{
    if (num_columns != capture.captured_types.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Deserialized lambda declares {} captured columns, but it is created with {}",
            capture.captured_types.size(), num_columns);
}

static void checkDeserializedLambdaCapturedColumnType(const LambdaCapture & capture, size_t index, const IDataType & type)
{
    if (!type.equals(*capture.captured_types[index]))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Deserialized lambda declares the captured column {} with type {}, but it is created with a column of type {}",
            capture.captured_names[index], capture.captured_types[index]->getName(), type.getName());
}

/// The maximum nesting depth of lambda captures in a deserialized `ActionsDAG`.
/// The serialized data may come from a client, and the deserialization is recursive.
static constexpr size_t MAX_ACTIONS_DAG_DESERIALIZATION_DEPTH = 1000;

/// The maximum number of nodes in a deserialized `ActionsDAG`. The nodes are preallocated,
/// so the declared count must be bounded before it sizes the allocation.
static constexpr size_t MAX_ACTIONS_DAG_DESERIALIZATION_NODES = 1'000'000;

static void checkActionsDAGDeserializationDepth(size_t nesting_depth)
{
    checkStackSize();

    if (nesting_depth > MAX_ACTIONS_DAG_DESERIALIZATION_DEPTH)
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "Too deep nesting of lambda captures in deserialized ActionsDAG (more than {} levels)",
            MAX_ACTIONS_DAG_DESERIALIZATION_DEPTH);
}

static ColumnConst::Ptr deserializeConstant(
    const IDataType & type,
    ReadBuffer & in,
    ActionsDAGSerializationVersion version,
    DeserializedSetsRegistry & registry,
    const ContextPtr & context,
    size_t max_type_complexity,
    size_t nesting_depth)
{
    if (WhichDataType(type).isSet())
    {
        UInt8 flags = 0;
        readBinary(flags, in);

        /// is_constant flag is read for backward compatibility but no longer used;
        /// ColumnSet is now always wrapped in ColumnConst.

        FutureSet::Hash hash;
        readBinary(hash, in);

        auto column_set = ColumnSet::create(1, nullptr);
        auto column_const = ColumnConst::create(column_set->getPtr(), 0);
        registry.sets[hash].push_back(std::move(column_set));
        return column_const;
    }

    if (WhichDataType(type).isFunction())
    {
        LambdaCapture capture;
        deserializeCapture(capture, in, type, max_type_complexity);
        auto capture_dag = ActionsDAG::deserializeNodes(in, version, registry, context, max_type_complexity, nesting_depth + 1);
        checkDeserializedLambda(capture_dag, capture, type);

        UInt64 num_captured_columns = 0;
        readVarUInt(num_captured_columns, in);
        /// This also bounds the allocation below: the count comes from the serialized data.
        checkDeserializedLambdaCapturedColumnsCount(capture, num_captured_columns);
        ColumnsWithTypeAndName captured_columns(num_captured_columns);

        for (size_t i = 0; i < num_captured_columns; ++i)
        {
            auto & captured_column = captured_columns[i];
            captured_column.type = decodeDataType(in, max_type_complexity);
            checkDeserializedLambdaCapturedColumnType(capture, i, *captured_column.type);
            captured_column.column
                = deserializeConstant(*captured_column.type, in, version, registry, context, max_type_complexity, nesting_depth + 1);
            /// `deserializeConstant` returns size-0 ColumnConsts to match the DAG node invariant,
            /// but a `ColumnFunction` requires its captured columns to share its `elements_size`
            /// (1 below) — `ColumnFunction::replicate` calls `replicate(offsets)` on each capture,
            /// and `ColumnConst::replicate` throws when `s != offsets.size()`. Resize the captures
            /// to size 1 here, mirroring `FunctionCaptureOverloadResolver::executeImpl`'s
            /// constant-folding branch where the captures are `cloneResized(1)`-ed before the
            /// `ColumnFunction` is created.
            captured_column.column = captured_column.column->cloneResized(1);
        }

        auto capture_ptr = std::make_shared<LambdaCapture>(std::move(capture));
        auto expression_actions = createLambdaExpressionActions(
            std::move(capture_dag), ExpressionActionsSettings(context, CompileExpressions::yes), *capture_ptr);
        auto function_expression = std::make_shared<FunctionExpression>(std::move(capture_ptr), std::move(expression_actions));

        return ColumnConst::create(ColumnFunction::create(1, std::move(function_expression), std::move(captured_columns)), 0);
    }

    auto column = type.createColumn();
    /// Default-constructed FormatSettings would apply its own default type-complexity limit; carry the
    /// caller-resolved limit so types embedded in Dynamic/JSON constants honor the same guard as the rest of the plan.
    FormatSettings format_settings;
    format_settings.binary.max_binary_type_complexity = max_type_complexity;
    type.getDefaultSerialization()->deserializeBinary(*column, in, format_settings);
    return ColumnConst::create(std::move(column), 0);
}

/// The nodes in the order of the serialized form: each node after its children.
static std::vector<const ActionsDAG::Node *> getNodesInSerializedOrder(const ActionsDAG & dag)
{
    std::vector<const ActionsDAG::Node *> ordered_nodes;
    visitNodesPostOrder(dag.getNodesPointers(), [&](const ActionsDAG::Node * node) { ordered_nodes.push_back(node); });
    return ordered_nodes;
}

UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> ActionsDAG::getNodeToIdMap() const
{
    UnorderedMapWithMemoryTracking<const Node *, size_t> node_to_id;
    for (const auto * node : getNodesInSerializedOrder(*this))
        node_to_id.emplace(node, node_to_id.size());

    if (nodes.size() != node_to_id.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Duplicate nodes in ActionsDAG");

    return node_to_id;
}

std::vector<const ActionsDAG::Node *> ActionsDAG::getIdToNode() const
{
    return std::ranges::to<std::vector>(nodes | std::views::transform([](const auto & node) { return &node; }));
}

/// A layout change bumps `DBMS_ACTIONS_DAG_SERIALIZATION_VERSION`, and each container that can carry the new layout chooses
/// it from its own version: for a query plan, from a new `DBMS_QUERY_PLAN_SERIALIZATION_VERSION` (see
/// `QueryPlanSerializationVersion::actionsDAGVersion`). Many steps write a DAG, so no step version covers it.
void ActionsDAG::serialize(
    WriteBuffer & out, ActionsDAGSerializationVersion version, SerializedSetsRegistry & registry, const Block * input_header) const
{
    if (version.get() > ActionsDAGSerializationVersion::max)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "ActionsDAG serialization version {} is not supported. The last supported version is {}",
            version, ActionsDAGSerializationVersion::max);

    if (version.isVersioned())
        writeVarUInt(version.get(), out);

    serializeNodes(out, version, registry, input_header);
}

void ActionsDAG::serializeNodes(
    WriteBuffer & out, ActionsDAGSerializationVersion version, SerializedSetsRegistry & registry, const Block * input_header) const
{
    size_t nodes_size = nodes.size();
    writeVarUInt(nodes_size, out);

    /// Reorder nodes so that children are serialized before parents. Otherwise deserialization will be more complicated.
    const auto reordered_nodes = getNodesInSerializedOrder(*this);

    UnorderedMapWithMemoryTracking<const Node *, size_t> node_to_id;
    for (const auto * node : reordered_nodes)
        node_to_id.emplace(node, node_to_id.size());

    if (nodes.size() != node_to_id.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Duplicate nodes in ActionsDAG");

    for (size_t node_id = 0; node_id < reordered_nodes.size(); ++node_id)
    {
        const auto & node = *reordered_nodes[node_id];
        /// `__getScalar` reads the sender's query scalars, which a receiver may not have, so ship its value.
        const bool write_as_column = !registry.for_cache_key && node.type == ActionType::FUNCTION && node.column
            && node.function_base->getName() == "__getScalar";
        ActionType type = node.type;
        if (write_as_column)
            type = ActionType::COLUMN;
        /// an older server knows arrayJoin only as this action
        else if (node.isArrayJoin())
            type = ActionType::ARRAY_JOIN;
        writeIntBinary(static_cast<UInt8>(type), out);
        /// A cache key must not depend on branch-local column names, and must still tell two same-typed
        /// inputs apart - see `Node::updateHash`, which this mirrors.
        if (registry.for_cache_key)
        {
            /// See `Node::updateHash` for the name of an INPUT holding a constant.
            if (node.type == ActionType::INPUT && !(registry.folded_constants && node.column))
                writeCacheKeyColumnName(node.result_name, input_header, out);
            else
                writeStringBinary(String{}, out);
        }
        else
            writeStringBinary(node.result_name, out);
        encodeDataType(node.result_type, out, version.dataTypeEncodingVersion());

        if (write_as_column)
            writeVarUInt(0, out);
        else
        {
            writeVarUInt(node.children.size(), out);
            for (const auto * child : node.children)
            {
                auto child_id = node_to_id.at(child);
                chassert(child_id < node_id, fmt::format("Node {} references child node {} that has not been serialized yet", node_id, child_id));
                writeVarUInt(child_id, out);
            }
        }

        /// Serialize column if it is present.
        /// INPUT nodes can carry a constant column too: lambda capture DAGs reference
        /// constants from the enclosing DAG as inputs with a pre-set constant column
        /// (see `addInputConstantColumnIfNecessary`). Without the column, functions that
        /// require constant arguments (e.g. `tupleElement`) cannot be re-resolved on
        /// deserialization.
        const bool has_column = (node.column != nullptr);
        UInt8 column_flags = 0;
        if (has_column)
        {
            column_flags |= 1;
            if (node.is_deterministic_constant)
                column_flags |= 2;
        }

        const auto * function_capture = typeid_cast<const FunctionCapture *>(node.function_base.get());
        if (function_capture)
            column_flags |= 4;

        /// A cast can remove the trailing zero bytes of a `FixedString` converted to `String` regardless of the
        /// setting `cast_fixed_string_to_string_strip_trailing_zeros` (the `JOIN` keys do it), and the other functions
        /// that depend on it (`toString`, `multiIf`, `transform`, ...) capture it from the scope where they were built,
        /// such as a subquery with its own `SETTINGS`. So the receiver cannot rebuild them from its own settings.
        /// Older receivers ignore these bits.
        if (node.type == ActionType::FUNCTION)
        {
            if (auto strip_trailing_zeros = getFixedStringToStringStripTrailingZeros(*node.function_base))
            {
                column_flags |= 8;
                if (*strip_trailing_zeros)
                    column_flags |= 16;
            }
        }

        writeIntBinary(column_flags, out);

        /// A cache key (`registry.for_cache_key`) leaves out a large constant value (`isConstantValueInCacheKey`),
        /// with the same contract as `updateHash` with `with_variable_size_constant_values = false`:
        /// such a value can be arbitrarily large (a folded scalar subquery), and hashing it on every
        /// execution costs more than the rest of planning. It also leaves out the value of the
        /// runtime-filter id carrier, a volatile per-plan-build rendezvous key whose `result_name` is its
        /// stable identity. This output is hash-only and never deserialized; the transmission path
        /// (`for_cache_key == false`) always writes the value.
        ///
        /// A set is the exception: `isConstantValueInCacheKey` leaves it out, but what `serializeConstant`
        /// writes for it is only the set's hash, and a cache key writes no names, so without it nothing would tell
        /// `x IN (SELECT a FROM t1)` from `x IN (SELECT a FROM t2)` - see `Node::updateHash`, which keeps
        /// it for the same reason.
        if (has_column)
        {
            const bool serialize_constant
                = !node.is_runtime_filter_id && (isConstantValueInCacheKey(node) || WhichDataType(node.result_type).isSet());
            if (!registry.for_cache_key || serialize_constant)
            {
                serializeConstant(*node.result_type, *node.column, out, version, registry, input_header);
            }
            else if (!node.is_runtime_filter_id && registry.for_autopr_plan_matching)
            {
                SipHash identity;
                updateHashWithConstantIdentity(node, identity);
                writeBinaryLittleEndian(identity.get64(), out);
            }
        }

        if (type == ActionType::INPUT)
        {
            /// nothing to serialize
        }
        else if (type == ActionType::COLUMN)
        {
            /// nothing to serialize, column is already serialized
        }
        else if (type == ActionType::ALIAS)
        {
            /// nothing to serialize
        }
        else if (type == ActionType::FUNCTION)
        {
            writeStringBinary(node.function_base->getName(), out);
            /// A cache key has to tell apart two functions of one name that captured different settings
            /// (see `Node::updateHash`), so it also carries the hash of what the function captured. The
            /// transmission path leaves it out: the receiver rebuilds the function from its own settings.
            if (registry.for_cache_key)
            {
                SipHash function_state;
                node.function_base->updateHash(function_state);
                writeBinaryLittleEndian(function_state.get128(), out);
            }
            if (function_capture)
            {
                serializeCapture(function_capture->getCapture(), out, version.dataTypeEncodingVersion(), registry, input_header);
                function_capture->getActionsDAGForSemanticAnalysis().serializeNodes(out, version, registry, input_header);
            }
        }
        else if (type == ActionType::ARRAY_JOIN)
        {
            /// nothing to serialize
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown node type {}", static_cast<size_t>(type));
        }
    }

    writeVarUInt(inputs.size(), out);
    for (const auto * input : inputs)
        writeVarUInt(node_to_id.at(input), out);

    writeVarUInt(outputs.size(), out);
    for (const auto * output : outputs)
        writeVarUInt(node_to_id.at(output), out);
}

ActionsDAG ActionsDAG::deserialize(
    ReadBuffer & in,
    ActionsDAGSerializationVersion version,
    DeserializedSetsRegistry & registry,
    const ContextPtr & context,
    size_t max_type_complexity)
{
    if (version.get() > ActionsDAGSerializationVersion::max)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "ActionsDAG serialization version {} is not supported. The last supported version is {}",
            version, ActionsDAGSerializationVersion::max);

    if (!version.isVersioned())
        return deserializeNodes(in, version, registry, context, max_type_complexity, 0);

    UInt64 stream_version = 0;
    readVarUInt(stream_version, in);
    if (stream_version == 0 || stream_version > version.get())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Serialized ActionsDAG has version {}, but its container allows versions from 1 to {}",
            stream_version, version);

    return deserializeNodes(in, ActionsDAGSerializationVersion(stream_version), registry, context, max_type_complexity, 0);
}

ActionsDAG ActionsDAG::deserializeNodes(
    ReadBuffer & in,
    ActionsDAGSerializationVersion version,
    DeserializedSetsRegistry & registry,
    const ContextPtr & context,
    size_t max_type_complexity,
    size_t nesting_depth)
{
    /// max_type_complexity is the type-complexity guard resolved once by the caller: the effective setting for
    /// client-reachable packets (QueryPlan, read task responses of cluster functions), or unlimited (0) for trusted data.

    checkActionsDAGDeserializationDepth(nesting_depth);

    size_t nodes_size = 0;
    readVarUInt(nodes_size, in);

    if (nodes_size > MAX_ACTIONS_DAG_DESERIALIZATION_NODES)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Suspiciously many nodes ({}) in a serialized ActionsDAG (maximum: {})",
            nodes_size, MAX_ACTIONS_DAG_DESERIALIZATION_NODES);

    Nodes nodes;
    VectorWithMemoryTracking<Node *> id_to_node;
    id_to_node.reserve(nodes_size);
    for (size_t i = 0; i < nodes_size; ++i)
        id_to_node.push_back(&nodes.emplace_back());

    auto get_node = [&](size_t id, size_t limit)
    {
        if (id >= limit)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Node id {} is out of range, must be less than {}", id, limit);
        return id_to_node[id];
    };

    /// Copies of `context` with the other value of `cast_fixed_string_to_string_strip_trailing_zeros`, see below.
    ContextPtr context_with_stripping_cast;
    ContextPtr context_with_preserving_cast;

    for (size_t i = 0; i < nodes_size; ++i)
    {
        Node & node = *id_to_node.at(i);

        UInt8 action_type{0};
        readIntBinary(action_type, in);
        if (action_type > static_cast<UInt8>(ActionType::FUNCTION))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown action type {}", size_t(action_type));
        node.type = static_cast<ActionType>(action_type);

        readStringBinary(node.result_name, in);
        node.result_type = decodeDataType(in, max_type_complexity);

        size_t children_size = 0;
        readVarUInt(children_size, in);
        if (children_size > MAX_ACTIONS_DAG_DESERIALIZATION_NODES)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Suspiciously many children ({}) of a serialized ActionsDAG node (maximum: {})",
                children_size, MAX_ACTIONS_DAG_DESERIALIZATION_NODES);
        /// Children may repeat a node, so the count is not bounded by the number of nodes.
        VectorWithMemoryTracking<const Node *> children;
        for (size_t j = 0; j < children_size; ++j)
        {
            size_t child_id = 0;
            readVarUInt(child_id, in);
            /// `serialize` writes every node after its children.
            children.push_back(get_node(child_id, i));
        }
        node.children.assign(children.begin(), children.end());

        UInt8 column_flags = 0;
        readIntBinary(column_flags, in);

        /// Deserialize column if it is present
        if (column_flags & 1)
        {
            if ((column_flags & 2) == 0)
                node.is_deterministic_constant = false;

            node.column = deserializeConstant(*node.result_type, in, version, registry, context, max_type_complexity, nesting_depth);
        }

        if (node.type == ActionType::INPUT)
        {
            /// nothing to deserialize
            if (!node.children.empty())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Deserialized input can't have children");
        }
        else if (node.type == ActionType::COLUMN)
        {
            /// Column is already deserialized
            if (!node.children.empty())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Deserialized column can't have children");
            /// A constant node is evaluated by reading its column (e.g. when a step builds its header),
            /// so a serialized plan without the value is malformed.
            if (!node.column)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Deserialized column {} has no value", node.result_name);
        }
        else if (node.type == ActionType::ALIAS)
        {
            /// nothing to deserialize
            if (node.children.size() != 1)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Deserialized alias must have one children");

            /// `ExpressionActions` passes the child's column and type through an alias, so the declared type
            /// must be the child's: the consumers of the DAG check only the declared types of its outputs.
            const auto & child_type = node.children.front()->result_type;
            if (!node.result_type->equals(*child_type))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Deserialized alias {} has invalid type. Expected {}, deserialized {}.",
                    node.result_name, child_type->getName(), node.result_type->getName());
        }
        else if (node.type == ActionType::FUNCTION)
        {
            String function_name;
            readStringBinary(function_name, in);

            ColumnsWithTypeAndName arguments;
            arguments.reserve(node.children.size());
            for (const auto * child : node.children)
            {
                ColumnWithTypeAndName argument;
                argument.column = child->column;
                argument.type = child->result_type;
                argument.name = child->result_name;

                arguments.emplace_back(std::move(argument));
            }

            if (column_flags & 4)
            {
                LambdaCapture capture;
                deserializeCapture(capture, in, *node.result_type, max_type_complexity);
                auto capture_dag = ActionsDAG::deserializeNodes(in, version, registry, context, max_type_complexity, nesting_depth + 1);
                checkDeserializedLambda(capture_dag, capture, *node.result_type);

                checkDeserializedLambdaCapturedColumnsCount(capture, arguments.size());
                for (size_t argument_index = 0; argument_index < arguments.size(); ++argument_index)
                    checkDeserializedLambdaCapturedColumnType(capture, argument_index, *arguments[argument_index].type);

                auto capture_ptr = std::make_shared<LambdaCapture>(std::move(capture));
                auto expression_actions = createLambdaExpressionActions(
                    std::move(capture_dag), ExpressionActionsSettings(context, CompileExpressions::yes), *capture_ptr);
                /// `function_name` is not used for a lambda: `FunctionCapture` composes its name of its signature,
                /// as the planner does. Functions are told apart by name (a function with the name `indexHint` is
                /// cast to `FunctionIndexHint`), so the serialized data must not give a lambda the name of another one.
                node.function_base = std::make_shared<FunctionCapture>(
                    std::move(expression_actions), std::move(capture_ptr), node.result_type);

                node.function = node.function_base->prepare(arguments);
                node.is_function_compiled = false;
            }
            else
            {
                ContextPtr function_context = context;
                if (column_flags & 8)
                {
                    /// A function that keeps the mode of the conversion of `FixedString` to `String` it was built with.
                    const bool strip_trailing_zeros = (column_flags & 16) != 0;
                    if (!context || context->getSettingsRef()[Setting::cast_fixed_string_to_string_strip_trailing_zeros] != strip_trailing_zeros)
                    {
                        auto & context_with_cast_mode = strip_trailing_zeros ? context_with_stripping_cast : context_with_preserving_cast;
                        if (!context_with_cast_mode)
                        {
                            auto context_copy = Context::createCopy(context ? context : Context::getGlobalContextInstance());
                            context_copy->setSetting("cast_fixed_string_to_string_strip_trailing_zeros", Field(strip_trailing_zeros));
                            context_with_cast_mode = std::move(context_copy);
                        }
                        function_context = context_with_cast_mode;
                    }
                }

                auto function = getOrdinaryFunction(function_name, function_context);

                node.function_base = function->build(arguments);
                node.function = node.function_base->prepare(arguments);
                node.is_function_compiled = false;

                auto lhs_type = node.result_type;
                if (const auto * lhs_tuple = typeid_cast<const DataTypeTuple *>(lhs_type.get()))
                    lhs_type = make_intrusive<DataTypeTuple>(lhs_tuple->getElements());

                auto rhs_type = node.function_base->getResultType();
                if (const auto * rhs_tuple = typeid_cast<const DataTypeTuple *>(rhs_type.get()))
                    rhs_type = make_intrusive<DataTypeTuple>(rhs_tuple->getElements());

                if (!lhs_type->equals(*rhs_type))
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Deserialized function {} has invalid type. Expected {}, deserialized {}.",
                        function_name,
                        rhs_type->getName(),
                        lhs_type->getName());
            }
        }
        else if (node.type == ActionType::ARRAY_JOIN)
        {
            /// nothing to deserialize
            if (node.children.size() != 1)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Deserialized array join must have one children");

            /// `ExpressionActions` replaces the result with the nested column of the argument and its type,
            /// so the declared type must be that one, the same as in `addArrayJoin`.
            const auto & child_type = node.children.front()->result_type;
            const auto array_type = getArrayJoinDataType(child_type);
            if (!array_type)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Deserialized array join {} has argument of type {}, which is not an array nor map",
                    node.result_name, child_type->getName());

            const auto & nested_type = array_type->getNestedType();
            if (!node.result_type->equals(*nested_type))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Deserialized array join {} has invalid type. Expected {}, deserialized {}.",
                    node.result_name, nested_type->getName(), node.result_type->getName());
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown node type {}", static_cast<size_t>(node.type));
        }
    }

    size_t inputs_size = 0;
    readVarUInt(inputs_size, in);

    if (inputs_size > nodes_size)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Serialized ActionsDAG has more inputs ({}) than nodes ({})", inputs_size, nodes_size);

    std::vector<const Node *> inputs;
    UnorderedSetWithMemoryTracking<const Node *> inputs_set;
    inputs.reserve(inputs_size);
    for (size_t i = 0; i < inputs_size; ++i)
    {
        size_t input_id = 0;
        readVarUInt(input_id, in);
        const auto * input = get_node(input_id, nodes_size);

        if (input->type != ActionType::INPUT)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Deserialized input {} has type {}",
                input->result_name, magic_enum::enum_name(input->type));

        if (!inputs_set.emplace(input).second)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Duplicate input {}", input->result_name);

        inputs.push_back(input);
    }

    size_t outputs_size = 0;
    readVarUInt(outputs_size, in);
    if (outputs_size > MAX_ACTIONS_DAG_DESERIALIZATION_NODES)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Suspiciously many outputs ({}) in a serialized ActionsDAG (maximum: {})",
            outputs_size, MAX_ACTIONS_DAG_DESERIALIZATION_NODES);
    /// Outputs may repeat a node, so the count is not bounded by the number of nodes.
    VectorWithMemoryTracking<const Node *> outputs;
    outputs.reserve(outputs_size);
    for (size_t i = 0; i < outputs_size; ++i)
    {
        size_t output_id = 0;
        readVarUInt(output_id, in);
        outputs.push_back(get_node(output_id, nodes_size));
    }

    for (const auto & node : nodes)
        if (node.type == ActionType::INPUT && !inputs_set.contains(&node))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Deserialized input {} is not in the inputs list",
                node.result_name);

    ActionsDAG dag;
    dag.nodes = std::move(nodes);
    dag.inputs = std::move(inputs);
    dag.outputs.assign(outputs.begin(), outputs.end());

    return dag;
}

}
