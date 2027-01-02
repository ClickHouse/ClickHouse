#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <DataTypes/DataTypeString.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Analyzer/Resolve/IdentifierResolveScope.h>
#include <Analyzer/Resolve/QueryExpressionsAliasVisitor.h>
#include <Analyzer/Resolve/TypoCorrection.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/ColumnTransformers.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/MatcherNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/QueryFoldedConstantsCache.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/WindowNode.h>

#include <Analyzer/FunctionSecretArgumentsFinderTreeNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/SetUtils.h>
#include <Analyzer/StreamColumnsUtils.h>

#include <Storages/getEffectiveRowPolicyFilter.h>

#include <Common/StringUtils.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/HiddenSecret.h>
#include <Common/checkStackSize.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionGroupConcat.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <WindowFunctions/WindowFunctionFactory.h>

#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/exists.h>
#include <Columns/validateColumnType.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Storages/StorageSet.h>
#include <Interpreters/misc.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStreamColumnAccessor.h>
#include <Functions/grouping.h>
#include <Storages/StorageJoin.h>
#include <Storages/StorageProxy.h>

#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedWebAssembly.h>
#include <Functions/UserDefined/getOrdinaryFunction.h>

#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>

#include <base/scope_guard.h>

#include <algorithm>
#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_IDENTIFIER;
    extern const int SYNTAX_ERROR;
    extern const int ILLEGAL_STREAM;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
    extern const int FUNCTION_CANNOT_HAVE_PARAMETERS;
    extern const int UNKNOWN_FUNCTION;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int TYPE_MISMATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int UNSUPPORTED_METHOD;
    extern const int SEMI_ANTI_JOIN_COLUMN_ACCESS_DENIED;
}

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsBool enable_function_early_short_circuit;
    extern const SettingsShortCircuitFunctionEvaluation short_circuit_function_evaluation;
    extern const SettingsBool execute_exists_as_scalar_subquery;
    extern const SettingsBool exact_rows_before_limit;
    extern const SettingsBool transform_null_in;
    extern const SettingsBool force_grouping_standard_compatibility;
    extern const SettingsBool validate_enum_literals_in_operators;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsUInt64 max_rows_in_set;
    extern const SettingsUInt64 max_bytes_in_set;
    extern const SettingsOverflowMode set_overflow_mode;
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool prefer_column_name_to_alias;
    extern const SettingsBool analyzer_compatibility_prefer_alias_over_subcolumn;
    extern const SettingsBool enable_named_columns_in_function_tuple;
}

namespace
{
void checkFunctionNodeHasEmptyNullsAction(FunctionNode const & node)
{
    if (node.getNullsAction() != NullsAction::EMPTY)
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "Function with name {} cannot use {} NULLS",
            backQuote(node.getFunctionName()),
            node.getNullsAction() == NullsAction::IGNORE_NULLS ? "IGNORE" : "RESPECT");
}

/** The number of arguments of `function_name` when it is a `groupConcat` alias, possibly with combinators,
  * called with the separator as its second argument. Nothing for any other name.
  * `STRING_AGG(DISTINCT x, sep) FILTER (WHERE cond)` is parsed as `STRING_AGGDistinctIf(x, sep, cond)`.
  * Only combinators that keep the separator as the second argument are matched, `-If` appends the condition and `-ArgMin`/`-ArgMax` the key.
  */
std::optional<size_t> getGroupConcatArgumentsCountWithSeparator(const String & function_name)
{
    const auto & aliases = GroupConcatImpl<false>::getNameAndAliases();
    if (std::none_of(aliases.begin(), aliases.end(), [&](const auto & alias) { return equalsCaseInsensitive(alias, std::string_view(function_name).substr(0, alias.size())); }))
        return {};

    String nested_name = function_name;
    size_t arguments_count = 2;
    while (true)
    {
        if (std::any_of(aliases.begin(), aliases.end(), [&](const auto & alias) { return equalsCaseInsensitive(alias, nested_name); }))
            return arguments_count;

        auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(nested_name);
        if (!combinator)
            return {};

        const auto suffix = combinator->getName();
        if (suffix == "If" || suffix == "ArgMin" || suffix == "ArgMax")
            ++arguments_count;
        else if (suffix != "Distinct" && suffix != "OrNull" && suffix != "OrDefault" && suffix != "State" && suffix != "Array")
            return {};

        nested_name.resize(nested_name.size() - suffix.size());
    }
}

/// Whether `exists_node` is reached from the WHERE, HAVING or QUALIFY of the scope's query through unaliased builtin `and`, `or`, `not` only.
bool isOnlyRowFilter(
    const IdentifierResolveScope & scope, const IQueryTreeNode * exists_node, const std::function<bool(const String &)> & is_builtin_function)
{
    const auto * query_node = scope.scope_node->as<QueryNode>();
    if (!query_node)
        return false;

    const auto & stack = scope.expressions_in_resolve_process_stack;
    if (stack.empty() || stack.getTop().get() != exists_node)
        return false;

    const auto * root = stack.getRoot().get();
    if (root != query_node->getWhere().get() && root != query_node->getHaving().get() && root != query_node->getQualify().get())
        return false;

    for (size_t i = 0; i < stack.size(); ++i)
    {
        const auto & node = stack[static_cast<int32_t>(i)];
        if (node->hasAlias())
            return false;

        if (i + 1 == stack.size())
            break;

        const auto * function_node = node->as<FunctionNode>();
        if (!function_node)
            return false;

        const auto & name = function_node->getFunctionName();
        if ((name != "and" && name != "or" && name != "not") || !is_builtin_function(name))
            return false;
    }

    return true;
}

bool hasLimitZero(const QueryNode & query_node)
{
    if (!query_node.hasLimit())
        return false;

    const auto * limit_node = query_node.getLimit()->as<ConstantNode>();
    if (!limit_node)
        return false;

    const auto value = limit_node->getValue();
    return (value.getType() == Field::Types::UInt64 && value.safeGet<UInt64>() == 0)
        || (value.getType() == Field::Types::Int64 && value.safeGet<Int64>() == 0);
}

bool readsRowsTillEnd(const IdentifierResolveScope & scope)
{
    const auto * query_node = scope.scope_node->as<QueryNode>();
    return (query_node && query_node->isGroupByWithTotals()) || scope.context->getSettingsRef()[Setting::exact_rows_before_limit];
}

bool usesParallelReplicas(const IdentifierResolveScope & scope)
{
    return scope.context->getSettingsRef()[Setting::allow_experimental_parallel_reading_from_replicas] != 0;
}

bool readsRemoteSource(const IQueryTreeNode & node)
{
    if (const auto * table_node = node.as<TableNode>())
        return table_node->getStorage()->isRemote();
    if (const auto * table_function_node = node.as<TableFunctionNode>())
        return table_function_node->getStorage() && table_function_node->getStorage()->isRemote();

    for (const auto & child : node.getChildren())
        if (child && readsRemoteSource(*child))
            return true;

    return false;
}

/// Whether the rows the `exists_node` filter selects reach no output: its query is a table expression, at any depth, of a `LIMIT 0` query that reads no remote table, with parallel replicas off on the way.
bool isExistsResultDiscardedByLimitZero(
    const IdentifierResolveScope & scope, const IQueryTreeNode * exists_node, const std::function<bool(const String &)> & is_builtin_function)
{
    if (!isOnlyRowFilter(scope, exists_node, is_builtin_function))
        return false;

    for (const auto * current = &scope; current->parent_scope; current = current->parent_scope)
    {
        if (readsRowsTillEnd(*current) || usesParallelReplicas(*current))
            return false;

        const auto & parent = *current->parent_scope;
        const auto * child = current->scope_node.get();
        if (const auto * union_node = parent.scope_node->as<UnionNode>())
        {
            const auto & branches = union_node->getQueries().getNodes();
            if (std::ranges::none_of(branches, [child](const auto & branch) { return branch.get() == child; }))
                return false;
        }
        else if (const auto * parent_query_node = parent.scope_node->as<QueryNode>())
        {
            if (!parent.table_expressions_in_resolve_process.contains(child))
                return false;

            if (hasLimitZero(*parent_query_node))
            {
                const auto & join_tree = parent_query_node->getJoinTreeNode();
                return !readsRowsTillEnd(parent) && !usesParallelReplicas(parent) && !(join_tree && readsRemoteSource(*join_tree));
            }
        }
        else
        {
            return false;
        }
    }

    return false;
}

}

bool isGroupConcatWithSeparatorArgument(const FunctionNode & function_node, const ContextPtr & context)
{
    if (function_node.getArguments().getNodes().size() < 2)
        return false;

    const auto & function_name = function_node.getFunctionName();
    String aggregate_function_name = function_name;
    if (context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        if (auto registered_name = AggregateFunctionFactory::instance().tryGetNameWithCombinatorsIgnoringCase(function_name))
            aggregate_function_name = std::move(*registered_name);

    auto arguments_count = getGroupConcatArgumentsCountWithSeparator(aggregate_function_name);
    return arguments_count && function_node.getArguments().getNodes().size() == *arguments_count
        && (function_node.isWindowCall()
            || (!UserDefinedSQLFunctionFactory::instance().tryGet(function_name)
                && !UserDefinedExecutableFunctionFactory::has(function_name, context))); /// NOLINT(readability-static-accessed-through-instance)
}

namespace
{

bool isUserDefinedFunctionName(const String & name, const ContextPtr & context)
{
    return UserDefinedSQLFunctionFactory::instance().has(name)
        || UserDefinedExecutableFunctionFactory::has(name, context) /// NOLINT(readability-static-accessed-through-instance)
        || UserDefinedWebAssemblyFunctionFactory::instance().has(name);
}

/// The arity of a registered function name, or nothing when no function with this name is
/// registered. Used by the rewrites that turn a function name into a lambda (the bare function
/// name in a higher-order function and the operands of the function composition operator).
struct RegisteredFunctionArity
{
    size_t fixed_arity = 0;
    bool is_variadic = false;
};

/** Determine the arity of a registered function without resolving it.
  *
  * Built-in, executable, and WebAssembly UDFs are all `IFunction` implementations exposed as
  * regular `FunctionOverloadResolverPtr`s, just stored in different factories — so they share
  * the resolver-arity path. SQL UDFs are not `IFunction`s; their body is an arbitrary SQL
  * expression inlined at analysis time by `UserDefinedSQLFunctionVisitor`, not evaluated by a
  * runtime resolver, so their arity is read from the stored `CREATE FUNCTION` AST.
  *
  * These checks don't create tree nodes, so they don't affect node ID numbering. This probe
  * must stay strictly non-throwing — it runs before column/alias resolution, so a throw would
  * break the documented "column/alias names take priority" contract and would also be
  * disruptive for queries run with `terminate_on_any_exception` enabled.
  *
  * With `Case::Insensitive` a built-in function is found ignoring case, after the UDFs of exactly this name.
  */
std::optional<RegisteredFunctionArity> tryGetRegisteredFunctionArity(
    const String & function_name, const ContextPtr & context, FunctionFactory::Case case_sensitiveness)
{
    /// A probe is not a use: the factories must not record the function for `query_log` or `make_distributed_plan`.
    Context::SuppressQueryFactoriesInfoScope suppress_factories_info;

    if (ASTPtr stored_udf_ast = UserDefinedSQLFunctionFactory::instance().tryGet(function_name))
    {
        /// A `CREATE FUNCTION ... LANGUAGE WASM` definition is kept in the same storage and
        /// outlives the engine that runs it: after a restart with
        /// `allow_experimental_webassembly_udf` turned off, or on a build without a WebAssembly
        /// engine at all, the definition is still stored while the registry of the engine is
        /// empty. Take the arity from the stored definition anyway, so that resolving the
        /// rewritten call reports that WebAssembly support is unavailable instead of failing as
        /// an unknown identifier. A WebAssembly UDF declares its arguments in the statement.
        /// An executable UDF of the same name, which a configuration file can add later, wins in the call.
        const auto * wasm_function_query = stored_udf_ast->as<ASTCreateWasmFunctionQuery>();
        if (wasm_function_query && !UserDefinedExecutableFunctionFactory::has(function_name, context)) /// NOLINT(readability-static-accessed-through-instance)
            return RegisteredFunctionArity{wasm_function_query->getNumberOfArguments(), false};

        if (const auto * create_function_query = stored_udf_ast->as<ASTCreateSQLFunctionQuery>())
        {
            if (create_function_query->function_core)
            {
                if (const auto * lambda_expr = create_function_query->function_core->as<ASTFunction>())
                {
                    if (lambda_expr->name == "lambda" && lambda_expr->arguments
                        && lambda_expr->arguments->children.size() >= 2)
                    {
                        const auto * tuple_ast = lambda_expr->arguments->children[0]->as<ASTFunction>();
                        if (tuple_ast && tuple_ast->arguments)
                            return RegisteredFunctionArity{tuple_ast->arguments->children.size(), false};
                    }
                }
            }
        }
    }

    /// An executable UDF with command parameters throws `BAD_ARGUMENTS` without them. It cannot be turned into a lambda anyway.
    try
    {
        if (auto resolver = tryGetOrdinaryFunction(function_name, context))
            return RegisteredFunctionArity{resolver->getNumberOfArguments(), resolver->isVariadic()};
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::BAD_ARGUMENTS)
            throw;
    }

    if (case_sensitiveness == FunctionFactory::Case::Insensitive && !isUserDefinedFunctionName(function_name, context))
        if (auto function = FunctionFactory::instance().tryGet(function_name, context, case_sensitiveness))
            return RegisteredFunctionArity{function->getNumberOfArguments(), function->isVariadic()};

    return {};
}

/** Finds a decisive constant in the direct prefix of an AND/OR expression before its
  * arguments are analyzed. Nested calls are resolved independently so scoped lambdas and UDFs
  * cannot be mistaken for builtin logical functions. False decides AND, true decides OR.
  */
std::optional<bool> getEarlyShortCircuitResultForAndOr(
    const QueryTreeNodePtr & node,
    const String & function_name_to_fold)
{
    const auto * function_node = node->as<FunctionNode>();
    if (!function_node
        || function_node->getFunctionName() != function_name_to_fold
        || !function_node->getParameters().getNodes().empty()
        || function_node->getNullsAction() != NullsAction::EMPTY
        || function_node->isWindowCall())
        return {};

    const bool decisive_value = function_name_to_fold == "or";
    for (const auto & argument : function_node->getArguments().getNodes())
    {
        std::optional<bool> argument_value;
        if (const auto * constant_node = argument->as<ConstantNode>())
        {
            const auto & type = constant_node->getResultType();
            const auto value = constant_node->getValue();
            if (isNativeNumber(removeNullable(type)) && !value.isNull())
                argument_value = applyVisitor(FieldVisitorConvertToNumber<bool>(), value);
        }

        /// Short-circuiting is prefix-based. An unresolved argument before the decisive constant
        /// is live and must be analyzed/executed, so this optimization cannot cross it.
        if (!argument_value)
            return {};

        if (*argument_value == decisive_value)
            return decisive_value;
    }

    return {};
}

bool hasNestedQueryOrUnion(const IQueryTreeNode & node)
{
    for (const auto & child : node.getChildren())
    {
        if (!child)
            continue;

        const auto child_type = child->getNodeType();
        if (child_type == QueryTreeNodeType::QUERY || child_type == QueryTreeNodeType::UNION)
            return true;

        if (hasNestedQueryOrUnion(*child))
            return true;
    }

    return false;
}

bool isFunctionAliasInScope(const String & name, const IdentifierResolveScope & scope)
{
    for (const auto * current_scope = &scope; current_scope; current_scope = current_scope->parent_scope)
    {
        if (current_scope->aliases.alias_name_to_lambda_node.contains(name)
            || current_scope->global_with_aliases.alias_name_to_lambda_node.contains(name))
            return true;
    }

    return false;
}

bool isSafeCountScalarSubqueryForEarlyShortCircuit(
    const QueryNode & query,
    const IdentifierResolveScope & scope);

bool hasUnsafeFunctionForEarlyShortCircuit(
    const QueryTreeNodePtr & node,
    const ContextPtr & context,
    const IdentifierResolveScope & scope,
    bool inside_safe_count_scalar_subquery = false)
{
    if (const auto * query = node->as<QueryNode>())
        inside_safe_count_scalar_subquery = isSafeCountScalarSubqueryForEarlyShortCircuit(*query, scope);

    if (const auto * function = node->as<FunctionNode>())
    {
        if (isFunctionAliasInScope(function->getFunctionName(), scope))
            return true;

        /// throwIf is eligible for runtime lazy execution itself, but when it is inside a
        /// non-lazy comparison the comparison evaluates it eagerly. Never erase it speculatively.
        if (function->getFunctionName() == "throwIf")
            return true;

        auto resolver = FunctionFactory::instance().tryGet(function->getFunctionName(), context);
        if (!resolver)
        {
            /// An aggregate count is only safe inside a scalar subquery that has already passed
            /// the strict count-subquery preflight. Any other unknown name may be a
            /// SQL/executable UDF whose body is not visible here.
            if (function->getFunctionName() != "count" || !inside_safe_count_scalar_subquery)
                return true;
        }
        else if (!resolver->isDeterministic() || !resolver->isDeterministicInScopeOfQuery())
            return true;
    }

    for (const auto & child : node->getChildren())
        if (child && hasUnsafeFunctionForEarlyShortCircuit(child, context, scope, inside_safe_count_scalar_subquery))
            return true;

    return false;
}

bool isEarlyShortCircuitScalarPlaceholder(const QueryTreeNodePtr & node)
{
    const auto * column = node->as<ColumnNode>();
    return column && column->getColumnName().starts_with("_subquery_");
}

bool isComparisonOfEarlyShortCircuitScalar(const FunctionNode & function)
{
    const auto & name = function.getFunctionName();
    const bool is_comparison = name == "equals" || name == "notEquals"
        || name == "less" || name == "greater"
        || name == "lessOrEquals" || name == "greaterOrEquals";
    if (!is_comparison)
        return false;

    const auto & arguments = function.getArguments().getNodes();
    if (arguments.size() != 2)
        return false;

    const bool first_is_scalar = isEarlyShortCircuitScalarPlaceholder(arguments[0]);
    const bool second_is_scalar = isEarlyShortCircuitScalarPlaceholder(arguments[1]);
    if (first_is_scalar == second_is_scalar)
        return false;

    const auto & other_argument = arguments[first_is_scalar ? 1 : 0];
    const auto * other_constant = other_argument->as<ConstantNode>();
    return other_constant && other_constant->isDeterministic() && !other_constant->hasSourceExpression();
}

bool hasUnsafeEarlyShortCircuitScalarUsage(const QueryTreeNodePtr & node, bool placeholder_is_allowed = false)
{
    checkStackSize();

    if (isEarlyShortCircuitScalarPlaceholder(node))
        return !placeholder_is_allowed;

    if (const auto * constant = node->as<ConstantNode>(); constant && constant->hasSourceExpression())
        return hasUnsafeEarlyShortCircuitScalarUsage(constant->getSourceExpression());

    const auto * function = node->as<FunctionNode>();
    const bool is_safe_comparison = function && isComparisonOfEarlyShortCircuitScalar(*function);
    for (const auto & child : node->getChildren())
        if (child && hasUnsafeEarlyShortCircuitScalarUsage(child, is_safe_comparison))
            return true;

    return false;
}

bool hasFunctionNotSuitableForEarlyShortCircuit(const QueryTreeNodePtr & node, bool is_root = true)
{
    checkStackSize();

    if (const auto * constant = node->as<ConstantNode>(); constant && constant->hasSourceExpression())
        return hasFunctionNotSuitableForEarlyShortCircuit(constant->getSourceExpression(), is_root);

    if (const auto * function = node->as<FunctionNode>())
    {
        /// The root is the logical function being folded. It is short-circuit by definition,
        /// although it deliberately reports false for lazy execution of itself.
        const auto & function_name = function->getFunctionName();
        const bool is_nested_logical = function_name == "and" || function_name == "or";
        if (!is_root && !is_nested_logical)
        {
            if (auto function_base = function->getFunction())
            {
                DataTypesWithConstInfo arguments;
                const auto & argument_nodes = function->getArguments().getNodes();
                arguments.reserve(argument_nodes.size());

                for (const auto & argument : argument_nodes)
                {
                    /// IN-family functions keep their set subquery as a QueryNode/UnionNode
                    /// argument. Such nodes have no expression result type, and the speculative
                    /// early-fold check must fall back instead of trying to inspect one.
                    if (argument->getNodeType() == QueryTreeNodeType::QUERY
                        || argument->getNodeType() == QueryTreeNodeType::UNION)
                        return true;

                    arguments.push_back({argument->getResultType(), argument->as<ConstantNode>() != nullptr});
                }

                if (!function_base->isSuitableForShortCircuitArgumentsExecution(arguments)
                    && !isComparisonOfEarlyShortCircuitScalar(*function))
                    return true;
            }
        }
    }

    for (const auto & child : node->getChildren())
        if (child && hasFunctionNotSuitableForEarlyShortCircuit(child, false))
            return true;

    return false;
}

void copySecretMasksByPosition(
    QueryTreeNodePtr resolved_node,
    const QueryTreeNodePtr & source_node,
    std::map<IQueryTreeNode::Hash, size_t> & projection_mask_map)
{
    const auto mask_source_subtree = [&projection_mask_map](const auto & self, const QueryTreeNodePtr & node) -> void
    {
        if (auto * constant = node->as<ConstantNode>())
        {
            const auto hash = constant->getTreeHash();
            const auto mask = projection_mask_map.insert({hash, projection_mask_map.size() + 1}).first->second;
            constant->setMaskId(mask);
        }

        for (const auto & child : node->getChildren())
            if (child)
                self(self, child);
    };

    while (resolved_node->getNodeType() != source_node->getNodeType())
    {
        const auto * resolved_constant = resolved_node->as<ConstantNode>();
        if (!resolved_constant || !resolved_constant->hasSourceExpression())
            return;

        if (resolved_constant->isMasked())
        {
            /// A folded masked constant can keep a non-constant source expression. Once it is
            /// unwrapped to align the node types, all constants in that source expression must
            /// stay hidden as well.
            mask_source_subtree(mask_source_subtree, source_node);
            return;
        }

        resolved_node = resolved_constant->getSourceExpression();
    }

    if (const auto * resolved_constant = resolved_node->as<ConstantNode>(); resolved_constant && resolved_constant->isMasked())
    {
        if (auto * source_constant = source_node->as<ConstantNode>())
        {
            const auto hash = source_constant->getTreeHash();
            const auto mask = projection_mask_map.insert({hash, projection_mask_map.size() + 1}).first->second;
            source_constant->setMaskId(mask);
        }
    }

    const auto & resolved_children = resolved_node->getChildren();
    const auto & source_children = source_node->getChildren();
    if (resolved_children.size() != source_children.size())
        return;

    for (size_t i = 0; i < resolved_children.size(); ++i)
        if (resolved_children[i] && source_children[i])
            copySecretMasksByPosition(resolved_children[i], source_children[i], projection_mask_map);
}

bool isTableIdentifierShadowedInScope(const IdentifierNode & identifier_node, const IdentifierResolveScope & scope)
{
    const auto & identifier = identifier_node.getIdentifier();
    const auto & full_name = identifier.getFullName();
    const auto & first_name = identifier.front();

    for (const auto * current_scope = &scope; current_scope; current_scope = current_scope->parent_scope)
    {
        if (current_scope->cte_name_to_query_node.contains(full_name)
            || current_scope->cte_name_to_query_node.contains(first_name)
            || current_scope->aliases.alias_name_to_table_expression_node.contains(full_name)
            || current_scope->aliases.alias_name_to_table_expression_node.contains(first_name)
            || current_scope->global_with_aliases.alias_name_to_table_expression_node.contains(full_name)
            || current_scope->global_with_aliases.alias_name_to_table_expression_node.contains(first_name))
            return true;
    }

    return false;
}

bool isUnsafeCountScalarSource(const QueryTreeNodePtr & join_tree, const IdentifierResolveScope & scope)
{
    QueryTreeNodePtr resolved_table = join_tree;
    if (const auto * identifier = join_tree->as<IdentifierNode>())
    {
        auto resolve_result = IdentifierResolver::tryResolveTableIdentifierFromDatabaseCatalog(
            identifier->getIdentifier(), scope.context, scope.allow_compound_table_identifier_qualification,
            scope.isCaseInsensitiveSyntaxEnabled());
        resolved_table = std::move(resolve_result.resolved_identifier);
    }

    const auto * table = resolved_table ? resolved_table->as<TableNode>() : nullptr;
    if (!table || !table->getStorage())
        return true;

    const auto & storage = table->getStorage();
    /// The speculative pass cannot inspect fan-out or forwarding storage children. In particular,
    /// Merge applies each matching child's view and row-policy behavior later, while Alias does
    /// not forward isView() and evaluates policies on its target. Remote storages can likewise
    /// apply shard-local policies and filters not visible in initiator-side metadata.
    ///
    /// Keep the opt-in fast path limited to local physical tables: Memory and MergeTree-family
    /// engines. All other storages fail closed rather than requiring per-engine semantic proofs.
    const bool is_local_physical_table = storage->getName() == "Memory" || storage->isMergeTree();
    return !is_local_physical_table || storage->isView() || storage->isRemote() || storage->getName() == "Alias";
}

bool hasLateAttachedTableFilter(
    const QueryTreeNodePtr & join_tree,
    const ContextPtr & query_context,
    const IdentifierResolveScope & scope)
{
    /// Additional filters are parsed only by the planner, after the speculative type-only
    /// analysis. They can be configured by either the outer query or the scalar subquery.
    /// Any configured filter may affect the selected table, so fail closed.
    if (!scope.context->getSettingsRef()[Setting::additional_table_filters].value.empty()
        || !query_context->getSettingsRef()[Setting::additional_table_filters].value.empty())
        return true;

    QueryTreeNodePtr resolved_table = join_tree;
    if (const auto * identifier = join_tree->as<IdentifierNode>())
    {
        auto resolve_result = IdentifierResolver::tryResolveTableIdentifierFromDatabaseCatalog(
            identifier->getIdentifier(), scope.context, scope.allow_compound_table_identifier_qualification,
            scope.isCaseInsensitiveSyntaxEnabled());
        resolved_table = std::move(resolve_result.resolved_identifier);
    }

    const auto * table = resolved_table ? resolved_table->as<TableNode>() : nullptr;
    if (!table || !table->getStorage())
        return true;

    const auto & storage_id = table->getStorage()->getStorageID();
    if (!storage_id.hasDatabase())
        return true;

    const auto has_nontrivial_row_policy = [&](const ContextPtr & context)
    {
        return getEffectiveRowPolicyFilter(*table->getStorage(), context) != nullptr;
    };

    /// A scalar query can have its own context. Check both contexts even though they normally
    /// share access rights, because an inherited setting/profile can change the effective policy.
    return has_nontrivial_row_policy(scope.context)
        || (query_context != scope.context && has_nontrivial_row_policy(query_context));
}

bool isSafeCountScalarSubqueryForEarlyShortCircuit(
    const QueryNode & query,
    const IdentifierResolveScope & scope)
{
    const auto & join_tree = query.getJoinTreeNode();
    if (!join_tree
        || (join_tree->getNodeType() != QueryTreeNodeType::TABLE
            && join_tree->getNodeType() != QueryTreeNodeType::IDENTIFIER)
        || (join_tree->getNodeType() == QueryTreeNodeType::IDENTIFIER
            && isTableIdentifierShadowedInScope(join_tree->as<IdentifierNode &>(), scope))
        || isUnsafeCountScalarSource(join_tree, scope)
        || hasLateAttachedTableFilter(join_tree, query.getContext(), scope)
        || hasNestedQueryOrUnion(query)
        || query.hasWith()
        || query.hasPrewhere()
        || query.hasWhere()
        || query.hasGroupBy()
        || query.hasHaving()
        || query.hasWindow()
        || query.hasQualify()
        || query.hasOrderBy()
        || query.hasLimitBy()
        || query.hasLimit()
        || query.hasLimitAfter()
        || query.hasLimitUntil()
        || query.hasOffset())
        return false;

    const auto & projection = query.getProjection().getNodes();
    if (projection.size() != 1)
        return false;

    const auto * function = projection.front()->as<FunctionNode>();
    if (!function
        || function->getFunctionName() != "count"
        || !function->getParameters().getNodes().empty())
        return false;

    const auto & arguments = function->getArguments().getNodes();
    if (arguments.empty())
        return true;

    if (arguments.size() != 1)
        return false;

    const auto * matcher = arguments.front()->as<MatcherNode>();
    return matcher && matcher->isUnqualified();
}

bool containsQueryOrUnion(const QueryTreeNodePtr & node)
{
    checkStackSize();

    const auto type = node->getNodeType();
    if (type == QueryTreeNodeType::QUERY || type == QueryTreeNodeType::UNION)
        return true;

    for (const auto & child : node->getChildren())
        if (child && containsQueryOrUnion(child))
            return true;

    return false;
}

bool containsCountFunction(const QueryTreeNodePtr & node)
{
    checkStackSize();

    if (const auto * function = node->as<FunctionNode>(); function && function->getFunctionName() == "count")
        return true;

    if (const auto * constant = node->as<ConstantNode>(); constant && constant->hasSourceExpression())
        if (containsCountFunction(constant->getSourceExpression()))
            return true;

    for (const auto & child : node->getChildren())
        if (child && containsCountFunction(child))
            return true;

    return false;
}

bool comparisonWithScalarHasNonLiteralOtherSide(const FunctionNode & function)
{
    const auto & name = function.getFunctionName();
    const bool is_comparison = name == "equals" || name == "notEquals"
        || name == "less" || name == "greater"
        || name == "lessOrEquals" || name == "greaterOrEquals";
    if (!is_comparison)
        return false;

    const auto & arguments = function.getArguments().getNodes();
    if (arguments.size() != 2)
        return false;

    const bool first_is_scalar = containsQueryOrUnion(arguments[0]) || containsCountFunction(arguments[0]);
    const bool second_is_scalar = containsQueryOrUnion(arguments[1]) || containsCountFunction(arguments[1]);
    if (first_is_scalar == second_is_scalar)
        return false;

    const auto * other_constant = arguments[first_is_scalar ? 1 : 0]->as<ConstantNode>();
    return !other_constant || !other_constant->isDeterministic() || other_constant->hasSourceExpression();
}

bool isStrictSafeLogicalTree(
    const QueryTreeNodePtr & node,
    const IdentifierResolveScope & scope)
{
    if (const auto * constant = node->as<ConstantNode>())
        return constant->isDeterministic() && !constant->hasSourceExpression()
            && isNativeNumber(removeNullable(constant->getResultType()));

    const auto * function = node->as<FunctionNode>();
    if (!function)
        return false;

    const auto & name = function->getFunctionName();
    if (name == "and" || name == "or")
    {
        for (const auto & argument : function->getArguments().getNodes())
            if (!isStrictSafeLogicalTree(argument, scope))
                return false;
        return true;
    }

    const bool is_comparison = name == "equals" || name == "notEquals"
        || name == "less" || name == "greater"
        || name == "lessOrEquals" || name == "greaterOrEquals";
    if (!is_comparison)
        return false;

    const auto & arguments = function->getArguments().getNodes();
    if (arguments.size() != 2)
        return false;

    const auto * first_query = arguments[0]->as<QueryNode>();
    const auto * second_query = arguments[1]->as<QueryNode>();
    if ((first_query != nullptr) == (second_query != nullptr))
        return false;

    const auto * scalar_query = first_query ? first_query : second_query;
    const auto & other_argument = arguments[first_query ? 1 : 0];
    const auto * other_constant = other_argument->as<ConstantNode>();
    return isSafeCountScalarSubqueryForEarlyShortCircuit(*scalar_query, scope)
        && other_constant && other_constant->isDeterministic() && !other_constant->hasSourceExpression();
}

bool hasScopeDependentNodesForEarlyShortCircuit(
    const QueryTreeNodePtr & node,
    const IdentifierResolveScope & scope)
{
    checkStackSize();

    const auto node_type = node->getNodeType();
    if (node_type == QueryTreeNodeType::QUERY)
        return !isSafeCountScalarSubqueryForEarlyShortCircuit(node->as<QueryNode &>(), scope);
    if (node_type == QueryTreeNodeType::UNION)
        return true;

    if (node_type != QueryTreeNodeType::FUNCTION
        && node_type != QueryTreeNodeType::CONSTANT
        && node_type != QueryTreeNodeType::LIST)
        return true;

    if (const auto * function = node->as<FunctionNode>();
        function && comparisonWithScalarHasNonLiteralOtherSide(*function))
        return true;

    for (const auto & child : node->getChildren())
        if (child && hasScopeDependentNodesForEarlyShortCircuit(child, scope))
            return true;

    return false;
}

FunctionOverloadResolverPtr bindStreamColumnAccessor(const FunctionOverloadResolverPtr & function, const IdentifierResolveScope & scope)
{
    const auto * resolver_adaptor = typeid_cast<const FunctionToOverloadResolverAdaptor *>(function.get());
    const auto * accessor = resolver_adaptor ? typeid_cast<const FunctionStreamColumnAccessor *>(resolver_adaptor->getFunction()) : nullptr;
    if (!accessor)
        return function;

    const auto stream_column = accessor->getStreamColumn();
    const auto * query_scope = scope.getNearestQueryScope();
    const QueryTreeNodePtr join_tree = query_scope ? query_scope->scope_node->as<QueryNode &>().getJoinTreeNode() : nullptr;
    const auto time_attribute = join_tree ? tryGetStreamColumnSource(std::static_pointer_cast<ITableExpressionNode>(join_tree), StreamColumn::TimeAttribute) : std::nullopt;

    if (!time_attribute)
        throw Exception(ErrorCodes::ILLEGAL_STREAM,
            "Function {} reads the column {} of a stream and can be used only in a query that reads a table as a stream with WATERMARK or PROCTIME. In scope {}",
            getStreamColumnAccessorName(stream_column),
            getStreamColumnName(stream_column),
            scope.scope_node->formatASTForErrorMessage());

    return std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionStreamColumnAccessor>(stream_column, time_attribute->type));
}

/// The planner identifies actions by name, so it cannot tell a lambda argument from a stream column of the same name.
void validateLambdaArgumentNames(const LambdaNode & lambda, const IdentifierResolveScope & scope)
{
    const auto & names = lambda.getArguments().getNames();
    const auto it = std::ranges::find_if(names, isStreamColumnName);
    const auto * query_scope = scope.getNearestQueryScope();
    if (it == names.end() || !query_scope)
        return;

    /// The table expressions resolved so far: the join tree cannot be asked while a table function in it is not resolved.
    const auto reads_stream = [](const auto & table_expression_and_data)
    {
        return tryGetStreamColumnSource(table_expression_and_data.first, StreamColumn::TimeAttribute).has_value();
    };

    if (std::ranges::any_of(query_scope->table_expression_node_to_data, reads_stream))
        throw Exception(ErrorCodes::ILLEGAL_STREAM,
            "Lambda {} is in a query that reads a table as a stream with WATERMARK or PROCTIME, so it cannot have an argument named '{}': this is the name of a stream column. In scope {}",
            lambda.formatASTForErrorMessage(),
            *it,
            scope.scope_node->formatASTForErrorMessage());
}
}

/// Checks if node is a NULL constant
static bool isNullConstant(const QueryTreeNodePtr & node)
{
    if (const auto * const_node = node->as<ConstantNode>())
        return const_node->getValue().isNull();
    return false;
}

/// Use the supertype of the LHS and all tuple elements, to support cases like
/// `toUInt8(232) IN (1000, number)`. A NULL literal has type `Nullable(Nothing)`
/// and should not narrow the array element type.
static DataTypePtr getLeastSupertypeForInArrayElements(
    const QueryTreeNodes & array_elements,
    const QueryTreeNodePtr & in_first_argument,
    bool left_is_null)
{
    DataTypes arg_types;
    arg_types.reserve(array_elements.size() + 1);

    if (!left_is_null)
        arg_types.push_back(in_first_argument->getResultType());

    for (const auto & arg : array_elements)
        arg_types.push_back(arg->getResultType());

    auto common_type = tryGetLeastSupertype(arg_types);
    if (!common_type)
        return nullptr;

    return promoteBoolForComparison(std::move(common_type), arg_types);
}

template <typename CastNodeToType>
static std::shared_ptr<ListNode> makeInArrayArgumentsList(
    const QueryTreeNodes & array_elements,
    DataTypePtr common_type,
    bool rhs_has_null,
    bool compare_nulls,
    IdentifierResolveScope & scope,
    CastNodeToType && cast_node_to_type)
{
    auto array_arguments_list = std::make_shared<ListNode>();
    if (!common_type)
    {
        for (const auto & arg : array_elements)
            array_arguments_list->getNodes().push_back(arg);
        return array_arguments_list;
    }

    /// `has` compares the array elements against the left-hand side value, so the element type has
    /// to be able to hold `NULL` when the right-hand side can contain `NULL` values or when `NULL`
    /// values must not match. Whether `NULL` values match is a property of the resolved function
    /// (`nullIn` compares `NULL`s, `in` does not), not of the `transform_null_in` setting, which
    /// only renames `in` to `nullIn` before this rewrite. Types that cannot be inside `Nullable`,
    /// such as `Array(...)` or `Map(...)`, are left as they are - the `Nullable` wrapper would be
    /// rejected when the column is created. `Tuple(...)` is left as it is as well: a tuple array
    /// that contains `NULL` already has `Nullable(Tuple(...))` elements, and the tuple comparison
    /// gives the same results as the scalar one without the wrapper. A `SimpleAggregateFunction` is
    /// replaced with its storage type for the element it converts, which has the same column.
    const bool make_nullable = (rhs_has_null || !compare_nulls)
        && !isTuple(common_type) && !isNullableOrLowCardinalityNullable(common_type);

    for (const auto & arg : array_elements)
    {
        const auto target_type = make_nullable
            ? makeNullableOrLowCardinalityNullableSafe(removeSimpleAggregateFunction(common_type, arg->getResultType()))
            : common_type;
        array_arguments_list->getNodes().push_back(cast_node_to_type(arg, target_type, scope));
    }

    return array_arguments_list;
}

/// Creates a NOT function node wrapping the given node (caller must resolve it)
static QueryTreeNodePtr createNotWrapper(QueryTreeNodePtr node)
{
    auto not_fn = std::make_shared<FunctionNode>("not");
    not_fn->getArguments().getNodes().push_back(node);
    return not_fn;
}

static bool isNegativeInFunctionName(std::string_view function_name)
{
    return function_name == "notIn" || function_name == "globalNotIn" || function_name == "notNullIn" || function_name == "globalNotNullIn";
}

static bool inFunctionComparesNulls(std::string_view function_name)
{
    return function_name == "nullIn" || function_name == "globalNullIn" || function_name == "notNullIn"
        || function_name == "globalNotNullIn";
}

static QueryTreeNodePtr makeTupleHasNoNullElementsPredicate(const QueryTreeNodePtr & tuple_value, const DataTypes & key_types)
{
    QueryTreeNodePtr result;
    for (size_t i = 0; i != key_types.size(); ++i)
    {
        if (inKeyKeepsNullAsValue(key_types[i]))
            continue;

        auto tuple_element_function = std::make_shared<FunctionNode>("tupleElement");
        tuple_element_function->getArguments().getNodes().push_back(tuple_value->clone());
        tuple_element_function->getArguments().getNodes().push_back(std::make_shared<ConstantNode>(static_cast<UInt64>(i + 1)));

        auto is_null_function = std::make_shared<FunctionNode>("isNull");
        is_null_function->getArguments().getNodes().push_back(tuple_element_function);

        auto element_is_not_null = std::make_shared<FunctionNode>("not");
        element_is_not_null->getArguments().getNodes().push_back(is_null_function);

        if (result)
        {
            auto and_function = std::make_shared<FunctionNode>("and");
            and_function->getArguments().getNodes() = {std::move(result), std::move(element_is_not_null)};
            result = std::move(and_function);
        }
        else
        {
            result = std::move(element_is_not_null);
        }
    }

    return result;
}

/// A subquery on the right of IN whose single result column is an Array exactly one dimension
/// deeper than the left argument is the set of the elements of those arrays, exactly like an
/// array literal or an array-returning function on the right of IN (e.g.
/// `x IN (SELECT groupArray(x) ...)` means `x` is tested against the set `{groupArray(x)...}`).
/// If the second argument of IN is such a subquery, wrap its column with arrayJoin so its elements
/// become the set elements: `SELECT arrayJoin(<column>) FROM (<subquery>)`; otherwise leave it
/// unchanged. Without this the whole array is treated as a single opaque set value and the left
/// argument is coerced into the array type, giving a confusing "Array does not start with '['
/// character" or type-mismatch error.
/// `in_second_argument` must be a resolved QueryNode/UnionNode and `in_first_argument` resolved.
static void flattenArraySubqueryOnRightOfIn(
    QueryTreeNodePtr & in_second_argument,
    const QueryTreeNodePtr & in_first_argument,
    const ContextPtr & context)
{
    if (!(in_second_argument->as<QueryNode>() || in_second_argument->as<UnionNode>())
        || in_first_argument->getNodeType() == QueryTreeNodeType::LAMBDA)
        return;

    const auto * subquery_query_node = in_second_argument->as<QueryNode>();
    NamesAndTypes subquery_projection_columns = subquery_query_node
        ? subquery_query_node->getProjectionColumns()
        : in_second_argument->as<UnionNode>()->computeProjectionColumns();

    const auto * rhs_array_type = subquery_projection_columns.size() == 1
        ? typeid_cast<const DataTypeArray *>(subquery_projection_columns.front().type.get())
        : nullptr;
    if (!rhs_array_type)
        return;

    const auto & lhs_type = in_first_argument->getResultType();
    const auto * lhs_array_type = typeid_cast<const DataTypeArray *>(lhs_type.get());
    const size_t lhs_depth = lhs_array_type ? lhs_array_type->getNumberOfDimensions() : 0;

    if (rhs_array_type->getNumberOfDimensions() != lhs_depth + 1)
        return;

    /// Wrap the subquery in `SELECT arrayJoin(<column>) FROM (<subquery>)`.
    auto array_column_node = std::make_shared<ColumnNode>(subquery_projection_columns.front(), static_pointer_cast<ITableExpressionNode>(in_second_argument));

    auto array_join_function = std::make_shared<FunctionNode>("arrayJoin");
    array_join_function->getArguments().getNodes().push_back(std::move(array_column_node));
    resolveOrdinaryFunctionNodeByName(*array_join_function, "arrayJoin", context);

    auto element_type = array_join_function->getResultType();
    auto element_name = "arrayJoin(" + subquery_projection_columns.front().name + ")";

    auto projection_list = std::make_shared<ListNode>();
    projection_list->getNodes().push_back(std::move(array_join_function));

    auto flattened_subquery = std::make_shared<QueryNode>(Context::createCopy(context));
    flattened_subquery->setIsSubquery(true);
    flattened_subquery->getProjectionNode() = std::move(projection_list);
    flattened_subquery->getJoinTreeNode() = std::move(in_second_argument);
    flattened_subquery->resolveProjectionColumns(NamesAndTypes{{element_name, element_type}});

    in_second_argument = std::move(flattened_subquery);
}

/// Same as `flattenArraySubqueryOnRightOfIn`, but for a table expression on the right of IN whose
/// columns are described by a storage snapshot instead of a subquery's projection (a `TableNode`,
/// e.g. `x IN some_array_table`). If the table has a single Array column exactly one dimension
/// deeper than the left argument, wrap it as a `SELECT column FROM table` subquery and flatten it,
/// so its elements become the set elements — consistent with an array subquery, an array literal, or an
/// array-returning function. Tables with a non-Array column, a wrong depth, or more than one column
/// are left untouched, so the common `x IN table` path (and any `StorageSet` fast path) is unchanged.
static void flattenArrayTableExpressionOnRightOfIn(
    QueryTreeNodePtr & in_second_argument,
    const QueryTreeNodePtr & in_first_argument,
    const StorageSnapshotPtr & storage_snapshot,
    const ContextPtr & context)
{
    if (in_first_argument->getNodeType() == QueryTreeNodeType::LAMBDA)
        return;

    auto columns = storage_snapshot->getColumns(GetColumnsOptions(GetColumnsOptions::Ordinary));
    if (columns.size() != 1)
        return;

    const auto & column = columns.front();
    const auto * rhs_array_type = typeid_cast<const DataTypeArray *>(column.type.get());
    if (!rhs_array_type)
        return;

    const auto & lhs_type = in_first_argument->getResultType();
    const auto * lhs_array_type = typeid_cast<const DataTypeArray *>(lhs_type.get());
    const size_t lhs_depth = lhs_array_type ? lhs_array_type->getNumberOfDimensions() : 0;

    if (rhs_array_type->getNumberOfDimensions() != lhs_depth + 1)
        return;

    /// Wrap the table as a `SELECT column FROM table` subquery, then flatten it like an array subquery.
    auto column_node = std::make_shared<ColumnNode>(column, static_pointer_cast<ITableExpressionNode>(in_second_argument));

    auto projection_list = std::make_shared<ListNode>();
    projection_list->getNodes().push_back(std::move(column_node));

    auto subquery = std::make_shared<QueryNode>(Context::createCopy(context));
    subquery->setIsSubquery(true);
    subquery->getProjectionNode() = std::move(projection_list);
    subquery->getJoinTreeNode() = in_second_argument;
    subquery->resolveProjectionColumns(NamesAndTypes{column});

    in_second_argument = std::move(subquery);

    flattenArraySubqueryOnRightOfIn(in_second_argument, in_first_argument, context);
}

/// Validate that the number of columns on the left side of IN matches the number of columns
/// in the subquery (or table) on the right side. This must happen during analysis, before
/// constant folding can optimize away the IN expression and silently hide the mismatch.
/// Both arguments must already be resolved (and the right side already flattened by the
/// `flattenArray*OnRightOfIn` helpers where applicable).
static void validateInColumnsCountMatch(const QueryTreeNodePtr & in_first_argument, const QueryTreeNodePtr & in_second_argument)
{
    auto in_second_argument_type = in_second_argument->getNodeType();
    auto in_first_argument_result_type = in_first_argument->getResultType();
    if ((in_second_argument_type == QueryTreeNodeType::QUERY
            || in_second_argument_type == QueryTreeNodeType::UNION
            || in_second_argument_type == QueryTreeNodeType::TABLE)
        && in_first_argument_result_type)
    {
        /// `FunctionIn::getReturnTypeImpl` rejects every left operand whose type has a dynamic
        /// structure with `ILLEGAL_TYPE_OF_ARGUMENT` before it ever looks at the set arity, and it
        /// does so at analysis time too, so constant folding cannot hide that error. This includes
        /// types whose dynamic structure comes from a nested member, such as
        /// `Tuple(Dynamic, UInt8)`. Report nothing here for them: otherwise the arity check below
        /// would win and replace the existing unsupported-type contract with
        /// `NUMBER_OF_COLUMNS_DOESNT_MATCH`.
        if (in_first_argument_result_type->hasDynamicStructure())
            return;

        /// `getResultType` may be null for unresolved nodes (e.g. a lambda used as the left side of IN).
        /// Such cases are rejected later with a more informative error, so skip the column-count check here.
        /// Count tuple elements only for a top-level `DataTypeTuple`, matching how `FunctionIn`
        /// unpacks the left operand at runtime: it inspects the raw left column/type and unpacks
        /// only a top-level `ColumnTuple`/`DataTypeTuple`. A `Nullable(Tuple(...))` (or a
        /// `LowCardinality(...)` wrapper) is kept as a single key column, so we must count it as one
        /// here as well - otherwise a real mismatch like
        /// `CAST((1, 1), 'Nullable(Tuple(UInt8, UInt8))') IN (SELECT 1, 1)` would slip through.
        size_t left_columns_count = 1;
        const auto * left_tuple_type = typeid_cast<const DataTypeTuple *>(in_first_argument_result_type.get());
        if (left_tuple_type)
            left_columns_count = left_tuple_type->getElements().size();

        NamesAndTypes right_projection_columns;
        /// Whether we could determine the right-side column set at all. An empty
        /// `right_projection_columns` means "no columns" only when this is true; otherwise the
        /// shape is simply unknown here (e.g. a `TableNode` whose set is built later in the
        /// Planner and has no storage snapshot yet) and the check must be skipped.
        bool right_columns_determined = false;
        if (const auto * query_node = in_second_argument->as<QueryNode>())
        {
            right_projection_columns = query_node->getProjectionColumns();
            right_columns_determined = true;
        }
        else if (const auto * union_node = in_second_argument->as<UnionNode>())
        {
            right_projection_columns = union_node->computeProjectionColumns();
            right_columns_determined = true;
        }
        else if (const auto * in_table_node = in_second_argument->as<TableNode>())
        {
            /// `x IN table` is a documented equivalent of `x IN (SELECT * FROM table)`: the set is
            /// built from the table's ordinary columns (the key of a `StorageSet` also has the `MATERIALIZED`
            /// columns, other tables build the set in the Planner). The `TableNode` is left intact above
            /// rather than rewritten into a subquery, so derive the right-side columns from the
            /// storage snapshot here - the same columns the table-function rewrite selects. Without
            /// this, an empty one-column table lets `(1, 1) IN table` reach `FunctionIn`'s empty-set
            /// fast path and silently return `0` instead of throwing `NUMBER_OF_COLUMNS_DOESNT_MATCH`.
            if (const auto & storage_snapshot = in_table_node->getStorageSnapshot())
            {
                const auto columns_kind
                    = getSetStorageFromTable(in_table_node->getStorage()) ? GetColumnsOptions::AllPhysical : GetColumnsOptions::Ordinary;
                auto table_columns = storage_snapshot->getColumns(GetColumnsOptions(columns_kind));
                right_projection_columns = NamesAndTypes(table_columns.begin(), table_columns.end());
                right_columns_determined = true;
            }
        }

        /// A right-hand side that resolves to no columns (a table whose only columns are special
        /// ones, a parameterized view carrying empty metadata, or an already-normalized
        /// zero-projection query) is turned into a single synthesized `UInt64` constant column by
        /// the set builder / `buildQueryToReadColumnsFromTableExpression` (which appends a constant
        /// `1` to preserve the row count). Mirror that here so the arity check runs against the same
        /// single column the executor will see - otherwise a multi-column left side would skip the
        /// check and reach `FunctionIn`'s empty-set fast path, silently returning `0` instead of
        /// throwing `NUMBER_OF_COLUMNS_DOESNT_MATCH`.
        if (right_columns_determined && right_projection_columns.empty())
            right_projection_columns.emplace_back("1", make_intrusive<DataTypeUInt64>());

        size_t right_columns_count = right_projection_columns.size();

        /// A scalar is not a one-element tuple. Both sides have one physical column in
        /// this shape, so the ordinary column-count check below cannot detect it. The
        /// set builder also rejects this conversion, but it must be reported here before
        /// constant folding can remove the `IN` expression from an unreachable predicate.
        if (right_columns_count == 1 && !left_tuple_type
            && !isNothing(removeNullable(in_first_argument_result_type)))
        {
            /// Compare the types the set actually uses as keys, i.e. after stripping the wrappers
            /// that `Set::getElementTypes` removes (`LowCardinality` recursively and a top-level
            /// `Nullable`). A `Nullable(Tuple(...))` (or `LowCardinality(...)`) left side is a tuple
            /// key, not a scalar: `FunctionIn` keeps it as one key and `Set::execute` compares it
            /// element by element against a single right `Tuple` column, which is a perfectly valid
            /// one-key comparison and must not be rejected here.
            const auto left_single_key_type = removeNullable(recursiveRemoveLowCardinality(in_first_argument_result_type));
            const auto right_single_key_type = removeNullable(recursiveRemoveLowCardinality(right_projection_columns.front().type));
            if (typeid_cast<const DataTypeTuple *>(right_single_key_type.get())
                && !typeid_cast<const DataTypeTuple *>(left_single_key_type.get()))
            {
                /// Not every non-tuple left type is a mismatch either: `Set::execute` casts the whole
                /// left value to the single right key type, and that cast is defined for some
                /// non-tuple sources - `String`, for instance, is parsed into the tuple by
                /// `FunctionCast::createTupleWrapper`. So reject only when no cast path exists at
                /// all, probing at the type level with an *empty* column exactly like the
                /// column-count probe below (the cast wrapper is built before any row is touched,
                /// and a fabricated row could fail a per-value check the real rows would pass).
                bool left_castable_to_single_key = false;
                try
                {
                    castColumnAccurate({left_single_key_type->createColumn(), left_single_key_type, "left"}, right_single_key_type);
                    left_castable_to_single_key = true;
                }
                catch (const Exception &)  /// NOLINT(bugprone-empty-catch)
                {
                    /// No cast path exists - report the mismatch below.
                }

                if (!left_castable_to_single_key)
                    throw Exception(
                        ErrorCodes::TYPE_MISMATCH,
                        "Cannot cast {} to {} in IN",
                        in_first_argument_result_type->getName(),
                        right_projection_columns.front().type->getName());
            }
        }

        if (right_columns_count > 0 && left_columns_count != right_columns_count)
        {
            /// When the right side returns a single column, `FunctionIn` does not unpack the
            /// left tuple: it compares the whole left-side value against that one column as a
            /// single key (see `FunctionIn::executeImpl`, which unpacks only when the set has
            /// more than one key column whose count equals the left tuple size). Such a
            /// comparison is valid whenever the left value can be cast to the right column type:
            /// a single `Tuple` of the same arity, but also `String`, `Dynamic`, or a
            /// `Variant`/`Nullable`/`LowCardinality` that can hold the whole tuple. So we reject
            /// the query only when that cast is impossible, which is exactly when the runtime
            /// would throw (e.g. `(1, 1) IN (SELECT 1)`, where a `Tuple` cannot be cast to
            /// `UInt8`). Mirroring the runtime here avoids false positives while still catching
            /// the genuine mismatch before constant folding can optimize the IN away and hide it.
            bool left_comparable_as_single_key = false;
            if (right_columns_count == 1)
            {
                const auto & right_single_type = right_projection_columns.front().type;

                /// A single right `Tuple` column of the same arity as a top-level left tuple is
                /// always an arity match: the whole left tuple is compared against it as one key,
                /// element by element. Whether the element types are compatible is a runtime
                /// question - an incompatible pair (e.g. `(id1, id2) IN (SELECT tuple(id2, id1))` where the
                /// elements are `Decimal` vs `Date`) surfaces at runtime as `ILLEGAL_COLUMN` /
                /// `ILLEGAL_TYPE_OF_ARGUMENT`, not as a column-count mismatch. The structural probe
                /// below would instead reject such a same-arity tuple whenever an element cast is
                /// impossible (e.g. a nested-tuple element that cannot be cast to the corresponding
                /// right element), misreporting it as a column-count mismatch, so short-circuit on
                /// matching arity here rather than running the probe.
                /// Detect the arity on the set key type, i.e. after stripping the wrappers that
                /// `Set::getElementTypes` removes (`LowCardinality` recursively, and a top-level
                /// `Nullable` with the default `transform_null_in = 0`); otherwise a single right
                /// column typed as `Nullable(Tuple(...))` would not be recognized as a tuple and
                /// would fall through to the probe, which then misreports a `NULL`-element default
                /// cast failure as a column-count mismatch.
                auto right_single_key_type = removeNullable(recursiveRemoveLowCardinality(right_single_type));
                const auto * right_tuple_type = typeid_cast<const DataTypeTuple *>(right_single_key_type.get());
                if (left_tuple_type && right_tuple_type && right_tuple_type->getElements().size() == left_columns_count)
                {
                    left_comparable_as_single_key = true;
                }
                else
                {
                    /// The right side is a single non-tuple column (or a tuple of a different
                    /// arity). The whole left tuple is compared against it as one key, so this is a
                    /// genuine column-count mismatch only when the left type cannot be cast to the
                    /// right type at all - i.e. no cast path exists between the two types, as for a
                    /// `Tuple` to a plain number (`(1, 1) IN (SELECT 1)`). It is *not* a mismatch
                    /// when the left type can be held as one key by the right type (`String`,
                    /// `Dynamic`, a `Variant` that lists the tuple type, ...); any per-value
                    /// incompatibility of such a cast (a `NULL` in a nullable element, a number out
                    /// of range, a string too long for a `FixedString`) is a runtime question that
                    /// surfaces at execution as its own error, not a column-count mismatch.
                    ///
                    /// So probe castability at the type level only, with an *empty* left column:
                    /// `castColumnAccurate` builds the cast wrapper before touching any row
                    /// (`FunctionCast::prepare` -> `createFunctionAdaptor(...).build()`), and that
                    /// build throws for a structurally impossible cast regardless of the row count,
                    /// so zero rows are enough to tell "a cast path exists" from "cannot be cast".
                    /// A populated probe row must be avoided: inserting a default fabricates data
                    /// the runtime never sees (e.g. a `NULL` for a nullable element) that can fail a
                    /// per-value check the actual rows would pass, turning a runtime concern into a
                    /// spurious analysis-time column-count error.
                    auto left_probe_column = in_first_argument_result_type->createColumn();
                    try
                    {
                        /// Use a plain accurate cast (not `accurateOrNull`): the latter casts to
                        /// `Nullable(target)`, which is itself invalid for targets that cannot be
                        /// wrapped in `Nullable` (e.g. `Dynamic`, `Variant`), so it would spuriously
                        /// fail for valid right column types. `Set::execute` likewise uses the plain
                        /// accurate cast for such types.
                        castColumnAccurate(
                            {ColumnPtr(std::move(left_probe_column)), in_first_argument_result_type, "left"},
                            right_single_type);
                        left_comparable_as_single_key = true;
                    }
                    catch (const Exception &)  /// NOLINT(bugprone-empty-catch)
                    {
                        /// No cast path exists - fall through and report the mismatch below.
                    }
                }
            }

            if (!left_comparable_as_single_key)
                throw Exception(ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH,
                    "Number of columns in section IN doesn't match. {} at left, {} at right.",
                    left_columns_count, right_columns_count);
        }
    }
}

/// Builds and resolves `IF(isNull(element), NULL, has(array, element))`
QueryTreeNodePtr QueryAnalyzer::makeNullSafeHas(
    QueryTreeNodePtr array_arg,    // [1,2,number]
    QueryTreeNodePtr element_arg,  // x (e.g. NULL)
    IdentifierResolveScope & scope)
{
    auto is_null_fn = std::make_shared<FunctionNode>("isNull");
    is_null_fn->getArguments().getNodes().push_back(element_arg);

    auto has_fn = std::make_shared<FunctionNode>("has");
    has_fn->getArguments().getNodes().push_back(array_arg);
    has_fn->getArguments().getNodes().push_back(element_arg);

    QueryTreeNodePtr in_result = has_fn;
    /// `IN` compares the columns of a multi-column key separately, and with `transform_null_in = 0` a NULL element of a
    /// nullable key column never matches, while `has` compares the tuples as values, where equal NULL elements match.
    /// Guard those elements to preserve the `IN` semantics; a `Variant` or `Dynamic` NULL is a value (see
    /// `inKeyKeepsNullAsValue`), and a single key needs no guard, its NULL fields are values.
    const DataTypes key_types = getInKeyColumnTypes(element_arg->getResultType());
    if (key_types.size() > 1)
    {
        if (auto elements_are_not_null = makeTupleHasNoNullElementsPredicate(element_arg, key_types))
        {
            auto and_fn = std::make_shared<FunctionNode>("and");
            and_fn->getArguments().getNodes() =
            {
                std::move(elements_are_not_null),
                std::move(in_result),
            };
            in_result = std::move(and_fn);
        }
    }

    auto null_const = std::make_shared<ConstantNode>(
        Field{},
        make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt8>()));

    auto raw_if = std::make_shared<FunctionNode>("if");
    raw_if->getArguments().getNodes() = {is_null_fn, null_const, in_result};

    QueryTreeNodePtr if_node = raw_if;
    resolveFunction(if_node, scope);

    return if_node;
}

/// Builds has() expression with proper null handling and NOT wrapping for IN rewrites
ProjectionNames QueryAnalyzer::buildHasExpression(
    QueryTreeNodePtr & node,
    QueryTreeNodePtr array_arg,
    QueryTreeNodePtr element_arg,
    bool is_not_in,
    bool compare_nulls,
    const ProjectionNames & arguments_projection_names,
    const ProjectionNames & parameters_projection_names,
    IdentifierResolveScope & scope)
{
    auto proj = calculateFunctionProjectionName(node, parameters_projection_names, arguments_projection_names);

    if (!compare_nulls)
    {
        QueryTreeNodePtr result_node = makeNullSafeHas(array_arg, element_arg, scope);
        if (is_not_in)
        {
            result_node = createNotWrapper(result_node);
            resolveFunction(result_node, scope);
        }
        node = result_node;
        return ProjectionNames{proj};
    }

    auto has_fn = std::make_shared<FunctionNode>("has");
    has_fn->getArguments().getNodes() = {array_arg, element_arg};
    QueryTreeNodePtr result_node = has_fn;
    resolveFunction(result_node, scope);

    if (is_not_in)
    {
        result_node = createNotWrapper(result_node);
        resolveFunction(result_node, scope);
    }
    node = result_node;
    return ProjectionNames{proj};
}

QueryTreeNodes QueryAnalyzer::getArrayElementsForInTupleArguments(
    const QueryTreeNodes & tuple_args,
    const QueryTreeNodePtr & in_first_argument,
    IdentifierResolveScope & scope,
    bool expand_single_tuple_value)
{
    if (!expand_single_tuple_value
        || tuple_args.size() != 1
        || isTuple(removeNullable(in_first_argument->getResultType()))
        || !isTuple(removeNullable(tuple_args[0]->getResultType())))
        return tuple_args;

    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(tuple_args[0]->getResultType()).get());
    QueryTreeNodes array_elements;
    array_elements.reserve(tuple_type->getElements().size());

    for (size_t i = 0; i != tuple_type->getElements().size(); ++i)
    {
        auto tuple_element_function = std::make_shared<FunctionNode>("tupleElement");
        tuple_element_function->getArguments().getNodes().push_back(tuple_args[0]);
        tuple_element_function->getArguments().getNodes().push_back(std::make_shared<ConstantNode>(static_cast<UInt64>(i + 1)));

        QueryTreeNodePtr tuple_element = tuple_element_function;
        resolveFunction(tuple_element, scope);
        array_elements.push_back(std::move(tuple_element));
    }

    return array_elements;
}

/// Builds the row-wise comparison for a one-element IN set: the compare-nulls functions
/// (`nullIn`, `notNullIn`) map to isDistinctFrom/isNotDistinctFrom, the others map to
/// ifNull(equals/notEquals(...), default), with a NULL result for a NULL LHS value.
/// The caller must resolve the returned node.
static QueryTreeNodePtr buildScalarInComparison(
    const QueryTreeNodePtr & left_argument,
    const QueryTreeNodePtr & right_argument,
    bool is_not_in,
    bool compare_nulls)
{
    if (compare_nulls)
    {
        auto comparison_fn = std::make_shared<FunctionNode>(is_not_in ? "isDistinctFrom" : "isNotDistinctFrom");
        comparison_fn->getArguments().getNodes() = {left_argument, right_argument};
        return comparison_fn;
    }

    auto eq_fn = std::make_shared<FunctionNode>(is_not_in ? "notEquals" : "equals");
    eq_fn->getArguments().getNodes() = {left_argument, right_argument};

    auto default_val = std::make_shared<ConstantNode>(is_not_in ? Field{1u} : Field{0u});
    auto ifnull_fn = std::make_shared<FunctionNode>("ifNull");
    ifnull_fn->getArguments().getNodes() = {eq_fn, default_val};

    if (!isNullableOrLowCardinalityNullable(left_argument->getResultType()))
        return ifnull_fn;

    auto is_null_fn = std::make_shared<FunctionNode>("isNull");
    is_null_fn->getArguments().getNodes().push_back(left_argument);

    auto null_const = std::make_shared<ConstantNode>(
        Field{},
        make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt8>()));

    auto raw_if = std::make_shared<FunctionNode>("if");
    raw_if->getArguments().getNodes() = {is_null_fn, null_const, ifnull_fn};
    return raw_if;
}

/// converts tuple to array with proper type handling
QueryTreeNodePtr QueryAnalyzer::convertTupleToArray(
    const QueryTreeNodes & tuple_args,
    const QueryTreeNodePtr & in_first_argument,
    IdentifierResolveScope & scope,
    bool expand_single_tuple_value,
    bool compare_nulls)
{
    QueryTreeNodes array_elements = getArrayElementsForInTupleArguments(tuple_args, in_first_argument, scope, expand_single_tuple_value);

    bool left_is_null = isNullConstant(in_first_argument);

    bool rhs_has_null = std::any_of(array_elements.begin(), array_elements.end(),
        [](const auto & arg)
        { return isNullConstant(arg) || isNullableOrLowCardinalityNullable(arg->getResultType()); });

    DataTypePtr common_type = getLeastSupertypeForInArrayElements(array_elements, in_first_argument, left_is_null);
    /// If no supertype exists, keep the old behaviour for non-NULL left-hand side
    /// values and let per-element `CAST` handle or reject the mismatch. For NULL
    /// left-hand side values, let `array` infer the right-hand side type on its own.
    if (!common_type && !left_is_null)
        common_type = in_first_argument->getResultType();

    auto array_arguments_list = makeInArrayArgumentsList(array_elements, common_type, rhs_has_null, compare_nulls, scope,
        [this](const QueryTreeNodePtr & node, const DataTypePtr & target_type, IdentifierResolveScope & function_scope)
        {
            return castNodeToType(node, target_type, function_scope);
        });
    auto array_function_node = std::make_shared<FunctionNode>("array");
    array_function_node->getArgumentsNode() = array_arguments_list;
    QueryTreeNodePtr array_node = array_function_node;
    resolveExpressionNode(array_node, scope, false /*allow_lambda_expression*/, true /*allow_table_expression*/);

    return array_node;
}

/// casts node to target type with appropriate method (toString for strings, CAST for others)
QueryTreeNodePtr QueryAnalyzer::castNodeToType(
    const QueryTreeNodePtr & node,
    const DataTypePtr & target_type,
    IdentifierResolveScope & scope)
{
    /// `equals` does not tell `Bool` from `UInt8`, so a cast of a `Bool` to an `UInt8` is kept: a function that infers its
    /// type from the arguments, such as `array`, would otherwise take the `Bool` back.
    const auto & node_type = node->getResultType();
    if (node_type->equals(*target_type) && promoteBoolForComparison(node_type, {target_type}) == node_type)
        return node;

    auto cast_node = std::make_shared<FunctionNode>("CAST");
    auto cast_args = std::make_shared<ListNode>();
    cast_args->getNodes().push_back(node);
    cast_args->getNodes().push_back(
        std::make_shared<ConstantNode>(target_type->getName(), make_intrusive<DataTypeString>()));
    cast_node->getArgumentsNode() = cast_args;

    QueryTreeNodePtr result = cast_node;
    resolveFunction(result, scope);
    return result;
}

/** The arguments of a call of a lambda as they are written in the query. The body of the lambda can use an argument
  * before the aggregation, and then the argument is resolved once more from here,
  * see `QueryAnalyzer::tryResolveExpressionArgumentBeforeAggregation`.
  */
struct QueryAnalyzer::ArgumentsAsWritten
{
    explicit ArgumentsAsWritten(QueryTreeNodePtr list_)
        : list(std::move(list_))
    {
    }

    /// A copy of the list of the arguments that is made before they are resolved.
    QueryTreeNodePtr list;

    /// For every argument as it is written, the number of nodes it is resolved into:
    /// it can be several arguments of the lambda, for example `f(*)`.
    VectorWithMemoryTracking<size_t> expanded_sizes;

    /// For every argument as it is written that is a matcher, the index of the matched column that every node
    /// it is resolved into is made of. It is empty for the other arguments.
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> matched_columns;
};

NO_INLINE bool QueryAnalyzer::isLambdaCall(const FunctionNode & function_node, IdentifierResolveScope & scope)
{
    if (function_node.isWindowCall())
        return false;

    return isLambdaName(function_node.getFunctionName(), scope);
}

NO_INLINE bool QueryAnalyzer::isLambdaName(const std::string & name, IdentifierResolveScope & scope)
{
    if (tryResolveIdentifier({Identifier{name}, IdentifierLookupContext::FUNCTION}, scope).resolved_identifier)
        return true;

    return typeid_cast<const ASTCreateSQLFunctionQuery *>(UserDefinedSQLFunctionFactory::instance().tryGet(name).get()) != nullptr;
}

namespace
{

/// The expression with this alias in the scope or in its parent scopes, or nullptr if there is no such alias,
/// or an argument of a lambda hides it. If `found_scope` is not nullptr, it is set to the scope of the alias.
const IQueryTreeNode * findAliasInScopes(
    const std::string & name, IdentifierLookupContext lookup_context, IdentifierResolveScope & scope,
    IdentifierResolveScope ** found_scope = nullptr)
{
    for (auto * alias_scope = &scope; alias_scope; alias_scope = alias_scope->parent_scope)
    {
        /// An argument of the lambda of the scope hides the aliases of the outer scopes.
        if (const auto * scope_lambda = alias_scope->scope_node->as<LambdaNode>();
            scope_lambda && std::ranges::contains(scope_lambda->getArguments().getNames(), name))
            return nullptr;

        const auto & aliases = alias_scope->aliases.getAliasMap(lookup_context);
        if (auto it = aliases.find(name); it != aliases.end())
        {
            if (found_scope)
                *found_scope = alias_scope;
            return it->second.get();
        }
    }
    return nullptr;
}

/** Whether the name is an argument of a lambda in the scope or in its parent scopes (and no alias with this name
  * is found before it), which is a lambda or can be one. The body of such a lambda is not known from the query as
  * it is written: it is passed to the enclosing lambda where that one is called.
  */
bool isLambdaArgumentThatCanBeLambda(const std::string & name, IdentifierResolveScope & scope)
{
    for (auto * argument_scope = &scope; argument_scope; argument_scope = argument_scope->parent_scope)
    {
        if (const auto * scope_lambda = argument_scope->scope_node->as<LambdaNode>();
            scope_lambda && std::ranges::contains(scope_lambda->getArguments().getNames(), name))
        {
            auto it = argument_scope->expression_argument_name_to_node.find(name);
            return it == argument_scope->expression_argument_name_to_node.end()
                || it->second->getNodeType() == QueryTreeNodeType::LAMBDA;
        }

        if (argument_scope->aliases.getAliasMap(IdentifierLookupContext::FUNCTION).contains(name))
            return false;
    }
    return false;
}

/// Whether `outer_scope` is `scope` or one of its parent scopes.
bool isSameOrOuterScope(const IdentifierResolveScope * outer_scope, const IdentifierResolveScope * scope)
{
    for (; scope; scope = scope->parent_scope)
        if (scope == outer_scope)
            return true;
    return false;
}

/** Whether an expression written in `alias_scope` means the same when it is resolved in `scope`, a scope inside of it.
  * The scopes between them must not bind any name that the expression uses: an argument of a lambda or an alias
  * there would capture an identifier of the expression, which in `alias_scope` refers to something else:
  *
  * WITH 10 AS v, tuple(v) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f SELECT g(number)
  * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
  *
  * The names that the expression uses include the free names of the bodies of the lambdas that it calls, because
  * they are resolved in the scope where the lambda is called:
  *
  * WITH 10 AS v, (x -> v) AS h, tuple(h(number)) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f SELECT g(number)
  * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
  *
  * Only the scopes of lambdas are supported between them: a query or a table function there has columns,
  * which can capture an identifier as well.
  */
bool isExpressionResolvedTheSameInInnerScope(
    const QueryTreeNodePtr & expression, const IdentifierResolveScope & scope, IdentifierResolveScope & alias_scope)
{
    std::unordered_set<std::string> bound_names;
    for (const auto * inner_scope = &scope; inner_scope != &alias_scope; inner_scope = inner_scope->parent_scope)
    {
        if (!inner_scope)
            return false;

        const auto * scope_lambda = inner_scope->scope_node->as<LambdaNode>();
        if (!scope_lambda)
            return false;

        for (const auto & argument_name : scope_lambda->getArguments().getNames())
            bound_names.insert(argument_name);

        for (const auto * aliases : {&inner_scope->aliases.alias_name_to_expression_node,
                 &inner_scope->aliases.alias_name_to_lambda_node, &inner_scope->aliases.alias_name_to_table_expression_node})
            for (const auto & [alias_name, _] : *aliases)
                bound_names.insert(alias_name);
    }

    if (bound_names.empty())
        return true;

    /// A node and the names that are hidden in it by the arguments of the lambdas that it is inside of.
    using HiddenNames = std::shared_ptr<const std::unordered_set<std::string>>;
    const auto no_hidden_names = std::make_shared<const std::unordered_set<std::string>>();
    std::vector<std::pair<const IQueryTreeNode *, HiddenNames>> nodes_to_check{{expression.get(), no_hidden_names}};

    /// The lambdas that the expression calls, which are checked. They can call each other in a cycle
    /// (it is an error found later), so they are checked once, and their number is limited.
    static constexpr size_t max_followed_lambdas = 100;
    std::unordered_set<const IQueryTreeNode *> followed_lambdas;

    /// Follows a lambda with this name (or an alias of it) in the scope of the alias, so that its body is checked too.
    /// Returns false if the name refers to something that cannot be checked.
    auto follow_lambda = [&](const std::string & name)
    {
        const std::string * lambda_name = &name;
        const auto * lambda = findAliasInScopes(name, IdentifierLookupContext::FUNCTION, alias_scope);
        for (size_t followed_aliases = 0; lambda && followed_aliases < max_followed_lambdas; ++followed_aliases)
        {
            const auto * lambda_identifier = lambda->as<IdentifierNode>();
            if (!lambda_identifier)
                break;
            if (!lambda_identifier->getIdentifier().isShort())
                return false;
            lambda_name = &lambda_identifier->getIdentifier().getFullName();
            if (bound_names.contains(*lambda_name))
                return false;
            lambda = findAliasInScopes(*lambda_name, IdentifierLookupContext::FUNCTION, alias_scope);
        }

        /** The body of a SQL user defined function is resolved where it is called, like the body of a lambda, and it can
          * call the lambdas of that scope by their names. It is not followed: the expression is resolved in its own scope.
          *
          * CREATE FUNCTION h_udf AS x -> h(x);
          * WITH 10 AS v, (x -> v) AS h, tuple(h_udf(number)) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f SELECT g(number)
          * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
          *
          * An argument of an enclosing lambda can be a lambda as well, and its body is not known here:
          *
          * WITH 10 AS v, (x -> sum(x)) AS f, (v -> f(t.*)) AS inner_f,
          *     (h -> tuple(tuple(arrayMap(h, [number])[1]) AS t, inner_f(number)).2) AS g
          * SELECT g(x -> v) FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
          */
        if (!lambda)
            return !isLambdaArgumentThatCanBeLambda(*lambda_name, alias_scope)
                && !typeid_cast<const ASTCreateSQLFunctionQuery *>(UserDefinedSQLFunctionFactory::instance().tryGet(*lambda_name).get());

        if (lambda->getNodeType() != QueryTreeNodeType::LAMBDA)
            return false;

        if (!followed_lambdas.contains(lambda))
        {
            if (followed_lambdas.size() >= max_followed_lambdas)
                return false;
            followed_lambdas.insert(lambda);
            /// The free names of the body are resolved where the lambda is called, so nothing is hidden there yet.
            nodes_to_check.emplace_back(lambda, no_hidden_names);
        }
        return true;
    };

    while (!nodes_to_check.empty())
    {
        auto [node, hidden_names] = std::move(nodes_to_check.back());
        nodes_to_check.pop_back();

        /// A matcher can match the names bound in the inner scopes too.
        if (node->getNodeType() == QueryTreeNodeType::MATCHER)
            return false;

        if (const auto * lambda_node = node->as<LambdaNode>())
        {
            auto lambda_hidden_names = std::make_shared<std::unordered_set<std::string>>(*hidden_names);
            for (const auto & argument_name : lambda_node->getArguments().getNames())
                lambda_hidden_names->insert(argument_name);
            nodes_to_check.emplace_back(lambda_node->getExpression().get(), std::move(lambda_hidden_names));
            continue;
        }

        if (const auto * identifier_node = node->as<IdentifierNode>())
        {
            const auto & name = identifier_node->getIdentifier().at(0);
            if (!hidden_names->contains(name))
            {
                if (bound_names.contains(name))
                    return false;

                /** An identifier can name a lambda, which is passed to a higher-order function and called there:
                  *
                  * WITH 10 AS v, (x -> v) AS h, tuple(arrayMap(h, [number])[1]) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
                  * SELECT g(number) FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
                  */
                if (identifier_node->getIdentifier().isShort() && !follow_lambda(name))
                    return false;
            }
        }

        if (const auto * function_node = node->as<FunctionNode>())
        {
            const auto & function_name = function_node->getFunctionName();
            if (bound_names.contains(function_name))
                return false;

            if (!follow_lambda(function_name))
                return false;
        }

        for (const auto & child : node->getChildren())
            if (child)
                nodes_to_check.emplace_back(child.get(), hidden_names);
    }

    return true;
}

}

NO_INLINE bool QueryAnalyzer::columnTransformerDiscardsColumn(const QueryTreeNodePtr & transformer, IdentifierResolveScope & scope)
{
    if (transformer->as<ReplaceColumnTransformerNode>())
        return true;

    const auto * apply_transformer = transformer->as<ApplyColumnTransformerNode>();
    if (!apply_transformer)
        return false;

    const LambdaNode * lambda = nullptr;
    if (apply_transformer->getApplyTransformerType() == ApplyColumnTransformerType::LAMBDA)
    {
        lambda = &apply_transformer->getExpressionNode()->as<LambdaNode &>();
    }
    else
    {
        /** A lambda can be applied by the name of its alias, then the column is the argument of its body:
          *
          * WITH (x -> number) AS h, tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* APPLY h APPLY sum
          * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
          */
        const auto * function = apply_transformer->getExpressionNode()->as<FunctionNode>();
        if (!function || !function->getArguments().getNodes().empty() || !function->getParameters().getNodes().empty()
            || function->hasWindow() || !isLambdaName(function->getFunctionName(), scope))
            return false;

        /// The alias can name another alias of the lambda: WITH (x -> number) AS h0, h0 AS h.
        static constexpr size_t max_followed_aliases = 100;
        IdentifierResolveScope * alias_scope = &scope;
        const IQueryTreeNode * alias_node = findAliasInScopes(function->getFunctionName(), IdentifierLookupContext::FUNCTION, scope, &alias_scope);
        for (size_t followed_aliases = 0; alias_node && followed_aliases < max_followed_aliases; ++followed_aliases)
        {
            const auto * identifier_node = alias_node->as<IdentifierNode>();
            if (!identifier_node || !identifier_node->getIdentifier().isShort())
                break;
            auto * found_scope = alias_scope;
            alias_node = findAliasInScopes(identifier_node->getIdentifier().getFullName(), IdentifierLookupContext::FUNCTION, *found_scope, &alias_scope);
        }

        lambda = alias_node ? alias_node->as<LambdaNode>() : nullptr;
        if (!lambda)
            return false;
    }

    const auto & argument_names = lambda->getArguments().getNames();
    if (argument_names.size() != 1)
        return false;
    const auto & argument_name = argument_names.front();

    /** The argument is used if its name is in the body anywhere, even where a nested lambda hides it. A matcher can match it,
      * and a lambda that is called or passed by its name can use it as a free name of its body:
      *
      * WITH (y -> x) AS h SELECT * APPLY (x -> h(1)) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
      *
      * A lambda passed by its name can also be an argument of an enclosing lambda, or a SQL user defined function:
      *
      * WITH (h -> (* APPLY (x -> arrayMap(h, [toUInt64(1)])[1]) APPLY sum)) AS g SELECT g(y -> x)
      * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
      */
    std::vector<const IQueryTreeNode *> nodes_to_check{lambda->getExpression().get()};
    while (!nodes_to_check.empty())
    {
        const auto * node = nodes_to_check.back();
        nodes_to_check.pop_back();

        if (node->getNodeType() == QueryTreeNodeType::MATCHER)
            return false;

        if (node->hasAlias() && node->getAlias() == argument_name)
            return false;

        if (const auto * identifier_node = node->as<IdentifierNode>())
        {
            const auto & name = identifier_node->getIdentifier().at(0);
            /// An alias of an expression can use the argument: WITH x + 1 AS z SELECT * APPLY (x -> z) APPLY sum.
            if (name == argument_name
                || findAliasInScopes(name, IdentifierLookupContext::FUNCTION, scope)
                || findAliasInScopes(name, IdentifierLookupContext::EXPRESSION, scope)
                || isLambdaName(name, scope))
                return false;
        }

        if (const auto * function_node = node->as<FunctionNode>())
        {
            if (function_node->getFunctionName() == argument_name || isLambdaCall(*function_node, scope))
                return false;
        }

        for (const auto & child : node->getChildren())
            if (child)
                nodes_to_check.push_back(child.get());
    }

    return true;
}

NO_INLINE QueryTreeNodePtr QueryAnalyzer::tryGetUntupledElementAsWritten(
    const QueryTreeNodePtr & expression, size_t element_index, size_t expanded_size, IdentifierResolveScope & scope)
{
    /** The functions are the builtin `untuple` and `tuple` only if they are not lambdas with these names:
      *
      * WITH (t -> t.* APPLY (a -> a + 1)) AS untuple, (x -> sum(x)) AS f SELECT f(untuple(tuple(number)))
      * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
      */
    const auto * untuple_function = expression->as<FunctionNode>();
    if (!untuple_function || untuple_function->getFunctionName() != "untuple" || untuple_function->getArguments().getNodes().size() != 1
        || untuple_function->hasWindow() || !untuple_function->getParameters().getNodes().empty() || isLambdaCall(*untuple_function, scope))
        return {};

    const auto & untuple_argument = untuple_function->getArguments().getNodes().front();
    const auto * tuple_function = untuple_argument->as<FunctionNode>();
    if (!tuple_function || tuple_function->getFunctionName() != "tuple" || tuple_function->hasAlias()
        || !tuple_function->getParameters().getNodes().empty() || tuple_function->hasWindow() || isLambdaCall(*tuple_function, scope))
        return {};

    const auto & elements = tuple_function->getArguments().getNodes();
    if (elements.size() != expanded_size)
        return {};

    /** Every element must be resolved into exactly one node. A matcher can be resolved into any number of them,
      * and so can `untuple`, a lambda that returns it, and an alias of any of them:
      *
      * WITH ((a, b) -> sum(b)) AS f SELECT f(untuple(tuple(untuple(tuple(number, number + 1)), untuple(tuple()))))
      * FROM numbers(3) GROUP BY ROLLUP(number) SETTINGS group_by_use_nulls = 1;
      *
      * WITH untuple((number, number + 1)) AS u, untuple(tuple()) AS v, ((a, b) -> sum(b)) AS f SELECT f(untuple(tuple(u, v)))
      * FROM numbers(3) GROUP BY ROLLUP(number) SETTINGS group_by_use_nulls = 1;
      */
    for (const auto & element : elements)
        if (!isResolvedIntoOneNode(element, scope))
            return {};

    return elements.at(element_index)->clone();
}

NO_INLINE QueryTreeNodePtr QueryAnalyzer::tryGetQualifiedMatcherElementAsWritten(
    const MatcherNode & matcher_node, size_t element_index, IdentifierResolveScope & scope)
{
    /** `t.*`, where `t` is an alias of `tuple(e_1, ..., e_n)`, is resolved into `e_1`, ..., `e_n`, so the matched column
      * with index `k` is `e_k`. Only the asterisk is supported: it matches every element, and the names of the elements
      * are not needed to find which of them are matched.
      *
      * The qualifier can also name a column or a table, so the settings that make them preferred over an alias,
      * and the named elements of a tuple, which depend on all of its elements, are not supported.
      */
    if (!matcher_node.isQualified() || matcher_node.getMatcherType() != MatcherNodeType::ASTERISK)
        return {};

    const auto & qualifier = matcher_node.getQualifiedIdentifier();
    if (!qualifier.isShort())
        return {};

    const auto & settings = scope.context->getSettingsRef();
    if (settings[Setting::prefer_column_name_to_alias] || settings[Setting::analyzer_compatibility_prefer_alias_over_subcolumn]
        || settings[Setting::enable_named_columns_in_function_tuple])
        return {};

    static constexpr size_t max_followed_aliases = 100;

    /// The scope of the last followed alias: its expression is written there.
    IdentifierResolveScope * alias_scope = nullptr;
    const auto * expression = findAliasInScopes(qualifier.getFullName(), IdentifierLookupContext::EXPRESSION, scope, &alias_scope);
    for (size_t followed_aliases = 0; expression && followed_aliases < max_followed_aliases; ++followed_aliases)
    {
        const auto * identifier_node = expression->as<IdentifierNode>();
        if (!identifier_node || !identifier_node->getIdentifier().isShort())
            break;

        /// The identifier is written in the scope of the previous alias, so an alias found in a scope inside of it
        /// is not the one it refers to.
        IdentifierResolveScope * next_alias_scope = nullptr;
        expression = findAliasInScopes(identifier_node->getIdentifier().getFullName(), IdentifierLookupContext::EXPRESSION, scope, &next_alias_scope);
        if (expression && !isSameOrOuterScope(next_alias_scope, alias_scope))
            return {};
        alias_scope = next_alias_scope;
    }

    const auto * tuple_function = expression ? expression->as<FunctionNode>() : nullptr;
    if (!tuple_function || tuple_function->getFunctionName() != "tuple" || !tuple_function->getParameters().getNodes().empty()
        || tuple_function->hasWindow() || isLambdaCall(*tuple_function, scope))
        return {};

    const auto & elements = tuple_function->getArguments().getNodes();
    if (element_index >= elements.size())
        return {};

    /** The tuple is resolved in the scope of the alias where it is written, so it is there that every element must be
      * resolved into exactly one node. Only the needed element is resolved in the scope of the matcher instead, so only
      * it must mean the same there; a sibling can use a name that is bound in between, and it is not resolved here:
      *
      * WITH 10 AS v, tuple(number, toUInt64(if(isNullable(number), '1', 'invalid')) + v) AS t, (v -> f(t.*)) AS g,
      * ((x, y) -> sum(x) + y) AS f SELECT g(number) FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
      */
    for (const auto & element : elements)
        if (!isResolvedIntoOneNode(element, *alias_scope))
            return {};

    const auto & element = elements[element_index];
    if (!isExpressionResolvedTheSameInInnerScope(element, scope, *alias_scope))
        return {};

    return element->clone();
}

NO_INLINE bool QueryAnalyzer::isResolvedIntoOneNode(const QueryTreeNodePtr & expression, IdentifierResolveScope & scope)
{
    /** An alias of a single-node expression is a single node too, and it is followed to the expression it names:
      *
      * WITH number AS n, ((x, y) -> sum(x) + y) AS f SELECT f(untuple((n, toUInt64(if(isNullable(number), '1', 'invalid')))))
      * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
      *
      * A call of a lambda is followed to the body of the lambda, where an argument of the lambda is a single node:
      *
      * WITH (x -> x) AS g, ((x, y) -> sum(x) + y) AS f SELECT f(untuple((g(number), toUInt64(if(isNullable(number), '1', 'invalid')))))
      * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
      *
      * The aliases and the lambdas can refer to each other in a cycle (it is an error found later), so the number of
      * followed ones is limited.
      */
    static constexpr size_t max_followed_nodes = 100;

    const IQueryTreeNode * node = expression.get();
    /// The arguments of the lambda whose body is `node`.
    const LambdaArgumentsNode * lambda_arguments = nullptr;

    auto find_alias = [&](const std::string & name, IdentifierLookupContext lookup_context)
    {
        return findAliasInScopes(name, lookup_context, scope);
    };

    for (size_t followed_nodes = 0; followed_nodes <= max_followed_nodes; ++followed_nodes)
    {
        if (node->getNodeType() == QueryTreeNodeType::MATCHER)
            return false;

        if (const auto * function = node->as<FunctionNode>())
        {
            if (function->getFunctionName() == "untuple")
                return false;

            if (!isLambdaCall(*function, scope))
                return true;

            /** An alias of a lambda is followed to the lambda:
              *
              * WITH (x -> x) AS g, g AS h, ((x, y) -> sum(x) + y) AS f SELECT f(untuple((h(number), toUInt64(if(isNullable(number), '1', 'invalid')))))
              * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
              */
            const auto & function_name = function->getFunctionName();
            const auto * lambda = find_alias(function_name, IdentifierLookupContext::FUNCTION);
            while (lambda && followed_nodes < max_followed_nodes)
            {
                const auto * lambda_identifier = lambda->as<IdentifierNode>();
                if (!lambda_identifier || !lambda_identifier->getIdentifier().isShort())
                    break;
                lambda = find_alias(lambda_identifier->getIdentifier().getFullName(), IdentifierLookupContext::FUNCTION);
                ++followed_nodes;
            }

            /** A SQL user defined function is followed to its lambda, if there is no lambda with this name in the scope,
              * the same as `resolveFunction` does:
              *
              * CREATE FUNCTION g AS x -> x;
              * WITH ((x, y) -> sum(x) + y) AS f SELECT f(untuple((g(number), toUInt64(if(isNullable(number), '1', 'invalid')))))
              * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
              */
            if (!lambda && !tryResolveIdentifier({Identifier{function_name}, IdentifierLookupContext::FUNCTION}, scope).resolved_identifier)
                lambda = tryGetLambdaFromUserDefinedSQLFunctions(UserDefinedSQLFunctionFactory::instance().tryGet(function_name), scope.context).get();

            const auto * lambda_node = lambda ? lambda->as<LambdaNode>() : nullptr;
            if (!lambda_node)
                return false;

            lambda_arguments = &lambda_node->getArguments();
            node = lambda_node->getExpression().get();
            continue;
        }

        const auto * identifier_node = node->as<IdentifierNode>();
        if (!identifier_node)
            return true;

        const auto & identifier = identifier_node->getIdentifier();
        if (lambda_arguments && std::ranges::contains(lambda_arguments->getNames(), identifier.at(0)))
            return true;

        const auto * alias_expression = find_alias(identifier.at(0), IdentifierLookupContext::EXPRESSION);
        if (!alias_expression)
            return true;

        /// A compound identifier is an element of what the alias names, which can be anything.
        if (identifier.getPartsSize() != 1)
            return false;

        lambda_arguments = nullptr;
        node = alias_expression;
    }

    return false;
}

/** The functions below are not parts of `resolveFunction` to keep its stack frame small: `resolveFunction` calls itself
  * for every level of nesting of the functions, so every local variable of it takes the stack as many times
  * as the functions are nested.
  */
NO_INLINE std::shared_ptr<QueryAnalyzer::ArgumentsAsWritten> QueryAnalyzer::keepArgumentsAsWritten(const FunctionNode & function_node)
{
    return std::make_shared<ArgumentsAsWritten>(function_node.getArgumentsNode()->clone());
}

/// Gives the scope of a lambda the way to resolve an argument of the lambda once more, as it is before the aggregation:
/// the one of the caller if the caller resolved the arguments, otherwise from the arguments as they are written.
NO_INLINE void QueryAnalyzer::setExpressionArgumentResolver(
    IdentifierResolveScope & lambda_scope,
    const ExpressionArgumentResolver * resolve_argument_before_aggregation,
    const std::shared_ptr<ArgumentsAsWritten> & arguments_as_written,
    IdentifierResolveScope & scope,
    bool allow_niladic_functions)
{
    if (resolve_argument_before_aggregation)
    {
        lambda_scope.resolve_expression_argument_before_aggregation = *resolve_argument_before_aggregation;
        return;
    }

    if (!arguments_as_written)
        return;

    /** The argument is resolved where the function is called, where neither the called lambda nor the lambdas that its body
      * calls are resolved yet. So the check of recursive lambdas sees the lambdas that are resolved at the call. Otherwise a nested
      * call of the same lambda would be taken for a recursion:
      *
      * WITH ((h, x) -> h(x)) AS f SELECT f(x -> sum(x), f(x -> x, number))
      * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
      *
      * A real recursion is still found: the call is in the body of the lambda, and the lambda is resolved at the call.
      */
    auto lambdas_in_resolve_process_at_call = std::make_shared<const QueryTreeNodePtrWithHashSet>(lambdas_in_resolve_process);

    lambda_scope.resolve_expression_argument_before_aggregation
        = [this, &scope, allow_niladic_functions, arguments_as_written, lambdas_in_resolve_process_at_call](size_t argument_index)
    {
        auto saved_lambdas_in_resolve_process = std::exchange(lambdas_in_resolve_process, *lambdas_in_resolve_process_at_call);
        SCOPE_EXIT({ lambdas_in_resolve_process = std::move(saved_lambdas_in_resolve_process); });

        /// The argument of the lambda is one of the nodes that an argument as it is written is resolved into.
        const auto & written_arguments = arguments_as_written->list->as<ListNode &>().getNodes();
        const auto & expanded_sizes = arguments_as_written->expanded_sizes;

        size_t written_index = 0;
        size_t expanded_index = argument_index;
        while (written_index < expanded_sizes.size() && expanded_index >= expanded_sizes[written_index])
        {
            expanded_index -= expanded_sizes[written_index];
            ++written_index;
        }

        /** Only what the argument is made of is resolved, not the whole argument as it is written: the other arguments
          * that it is resolved into can be valid only after the aggregation.
          *
          * WITH ((x, y) -> sum(x) + y) AS f SELECT f(untuple((number, toUInt64(if(isNullable(number), '1', 'invalid')))))
          * FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
          */
        const auto & written_argument = written_arguments.at(written_index);
        const auto & matched_columns = arguments_as_written->matched_columns.at(written_index);
        QueryTreeNodePtr argument_to_resolve;
        std::optional<MatchedNodeToResolve> matched_node;

        if (!matched_columns.empty())
        {
            /// The nodes made of a matched column are next to each other.
            matched_node.emplace();
            matched_node->column = matched_columns.at(expanded_index);
            auto first_node = std::ranges::find(matched_columns, matched_node->column);
            matched_node->node = expanded_index - static_cast<size_t>(first_node - matched_columns.begin());
            matched_node->nodes_count = static_cast<size_t>(std::count(first_node, matched_columns.end(), matched_node->column));
        }
        else if (auto element = tryGetUntupledElementAsWritten(written_argument, expanded_index, expanded_sizes.at(written_index), scope))
        {
            argument_to_resolve = std::move(element);
            expanded_index = 0;
        }

        if (!argument_to_resolve)
            argument_to_resolve = written_argument->clone();

        BeforeAggregationGuard guard(scope);

        /// The argument already has its projection name, so this does not take `_subquery_N` names.
        auto saved_subquery_counter = subquery_counter;
        SCOPE_EXIT({ subquery_counter = saved_subquery_counter; });

        matched_node_to_resolve = matched_node ? &*matched_node : nullptr;
        SCOPE_EXIT({ matched_node_to_resolve = nullptr; });

        QueryTreeNodePtr argument_list = std::make_shared<ListNode>(QueryTreeNodes{std::move(argument_to_resolve)});
        resolveExpressionNodeList(argument_list, scope, true /*allow_lambda_expression*/, false /*allow_table_expression*/, allow_niladic_functions);

        if (matched_node)
            expanded_index = matched_node->only_needed_node_is_resolved ? 0 : matched_node->node;

        return argument_list->as<ListNode &>().getNodes().at(expanded_index);
    };
}

NO_INLINE void QueryAnalyzer::replaceArgumentsWithResolvedBeforeAggregation(
    FunctionNode & function_node, const ExpressionArgumentResolver & resolve_argument_before_aggregation)
{
    auto & arguments = function_node.getArguments().getNodes();
    for (size_t argument_index = 0; argument_index < arguments.size(); ++argument_index)
        arguments[argument_index] = resolve_argument_before_aggregation(argument_index);
}

/** Tries to replace `and` / `or` with a constant if its result is known from its constant arguments, see the
  * `enable_function_early_short_circuit` setting. Returns the projection names if the function is replaced.
  *
  * The copy of the scope and the analyzer for the type inference are large, and they are on the stack of this function.
  */
NO_INLINE std::optional<ProjectionNames> QueryAnalyzer::tryResolveLogicalFunctionWithEarlyShortCircuit(
    QueryTreeNodePtr & node, const String & function_name, IdentifierResolveScope & scope, bool allow_niladic_functions)
{
    auto short_circuit_result = getEarlyShortCircuitResultForAndOr(node, function_name);
    const bool is_strict_safe_logical_tree = isStrictSafeLogicalTree(node, scope);
    if (short_circuit_result
        && !hasScopeDependentNodesForEarlyShortCircuit(node, scope)
        && !hasUnsafeFunctionForEarlyShortCircuit(node, scope.context, scope))
    {
        /// Resolve a clone in type-only mode. Scalar subqueries are analyzed but not executed,
        /// which gives the logical expression its real Nullable/Bool result type. It also
        /// discovers aggregates and arrayJoin before they can be erased by the early fold.
        auto source_expression = node->clone();
        auto node_for_type_inference = node->clone();

        /// Speculative resolution must not cache placeholders or leave in-progress stack
        /// entries in the live analyzer when it falls back. Use a dedicated QueryAnalyzer and
        /// an isolated cache-disabled scope; parent-scope dependencies fall back immediately.
        IdentifierResolveScope type_inference_scope = scope;
        type_inference_scope.parent_scope = nullptr;
        type_inference_scope.identifier_in_lookup_process.clear();
        type_inference_scope.clearIdentifierCache();
        type_inference_scope.disableIdentifierCachePermanently();
        type_inference_scope.expression_argument_name_to_node.clear();
        type_inference_scope.aliases = {};
        type_inference_scope.global_with_aliases = {};
        type_inference_scope.cte_name_to_query_node.clear();
        type_inference_scope.table_expression_data_for_alias_resolution = nullptr;
        type_inference_scope.join_using_columns.clear();
        type_inference_scope.table_expression_node_to_data.clear();
        type_inference_scope.registered_table_expression_nodes.clear();
        type_inference_scope.expression_join_tree_node.reset();
        type_inference_scope.projection_mask_map
            = std::make_shared<std::map<IQueryTreeNode::Hash, size_t>>(*scope.projection_mask_map);

        QueryAnalyzer type_inference_analyzer(
            /*only_analyze_=*/ false,
            /*positional_arguments_already_resolved_=*/ false,
            replaced_storage,
            view_source_in_subqueries);
        type_inference_analyzer.early_short_circuit_type_inference_in_process = true;
        type_inference_analyzer.subquery_counter = subquery_counter;

        bool type_inference_succeeded = false;
        bool post_resolution_is_safe = false;
        ProjectionNames type_inference_projection_names;
        try
        {
            type_inference_projection_names = type_inference_analyzer.resolveExpressionNode(
                node_for_type_inference,
                type_inference_scope,
                false /*allow_lambda_expression*/,
                false /*allow_table_expression*/,
                false /*ignore_alias*/,
                allow_niladic_functions);
            type_inference_succeeded = !type_inference_analyzer.early_short_circuit_type_inference_failed;

            /// Post-resolution safety is also speculative: an unfamiliar non-expression
            /// argument must decline the optimization, never make the original query fail.
            if (type_inference_succeeded)
                post_resolution_is_safe = !hasFunctionNode(node_for_type_inference, "arrayJoin")
                    && !hasUnsafeEarlyShortCircuitScalarUsage(node_for_type_inference)
                    && !hasFunctionNotSuitableForEarlyShortCircuit(node_for_type_inference);
        }
        catch (...)
        {
            /// Ok. Some functions require the value of a constant argument to infer or validate
            /// their result (for example, tupleElement's index). A type-only scalar placeholder
            /// cannot provide it, so fall back to the regular path which evaluates the scalar.
            type_inference_succeeded = false;
        }
        if (type_inference_succeeded && (is_strict_safe_logical_tree || post_resolution_is_safe))
        {
            auto result_type = node_for_type_inference->getResultType();
            auto result_column = result_type->createColumnConst(1, static_cast<UInt8>(*short_circuit_result));
            copySecretMasksByPosition(node_for_type_inference, source_expression, *scope.projection_mask_map);

            ConstantValue constant_value{ std::move(result_column), std::move(result_type) };
            node = std::make_shared<ConstantNode>(
                std::move(constant_value), std::move(source_expression), true /*is_deterministic*/);
            subquery_counter = type_inference_analyzer.subquery_counter;
            return type_inference_projection_names;
        }
    }

    return {};
}

ProjectionName QueryAnalyzer::calculateInlinedCallProjectionName(
    const QueryTreeNodePtr & call_node, ProjectionNames arguments_projection_names, const IdentifierResolveScope & scope)
{
    /// A lambda argument is resolved only inside the body, so unlike a lambda of a built-in higher-order function it has no
    /// query tree name. Its text names it: the AST column name drops aliases, which can change the result, as in `x -> tuple(x AS a)`.
    /// The text is not used when hiding secrets changes it: `hasSecretParts` misses parts the formatter hides, like an `APPLY` lambda.
    const auto & arguments = call_node->as<FunctionNode &>().getArguments().getNodes();
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        if (arguments_projection_names[i] != PROJECTION_NAME_PLACEHOLDER)
            continue;
        auto lambda_ast = arguments[i]->toAST();
        auto text = lambda_ast->formatWithSecretsOneLine();
        if (canDisplaySecrets(scope.context) || text == lambda_ast->formatForErrorMessage())
        {
            arguments_projection_names[i] = std::move(text);
            continue;
        }
        auto & mask_map = *scope.projection_mask_map;
        auto mask = mask_map.insert({arguments[i]->getTreeHash(), mask_map.size() + 1}).first->second;
        arguments_projection_names[i] = "[HIDDEN id: " + std::to_string(mask) + "]";
    }

    return calculateFunctionProjectionName(call_node, {}, arguments_projection_names);
}

/** Resolve function node in scope.
  * During function node resolve, function node can be replaced with another expression (if it match lambda or sql user defined function),
  * with constant (if it allow constant folding), or with expression list. It is caller responsibility to handle such cases appropriately.
  *
  * Steps:
  * 1. Try to lookup function as lambda in current scope. If it is lambda we can skip `in` and `count` special handling.
  * 2. Resolve function parameters. Validate that each function parameter must be constant node.
  * 3. If function is count function, that take unqualified ASTERISK matcher, remove it from its arguments. Example: SELECT count(*) FROM test_table;
  * 4. If function is `IN` function, then right part of `IN` function is replaced as subquery.
  * 5. Resolve function arguments list, lambda expressions are allowed as function arguments.
  * For `IN` function table expressions are allowed as function arguments.
  * 6. Initialize argument_columns, argument_types, function_lambda_arguments_indexes arrays from function arguments.
  * 7. If function name identifier was not resolved as function in current scope, try to lookup lambda from sql user defined functions factory.
  * 8. If function was resolve as lambda from step 1 or 7, then resolve lambda using function arguments and replace function node with lambda result.
  * After than function node is resolved.
  * 9. If function was not resolved during step 6 as lambda, then try to resolve function as window function or executable user defined function
  * or ordinary function or aggregate function.
  *
  * If function is resolved as window function or executable user defined function or aggregate function, function node is resolved
  * no additional special handling is required.
  *
  * 8. If function was resolved as non aggregate function. Then if some of function arguments are lambda expressions, their result types need to be initialized and
  * they must be resolved.
  * 9. If function is suitable for constant folding, try to perform constant folding for function node.
  */
ProjectionNames QueryAnalyzer::resolveFunction(
    QueryTreeNodePtr & node,
    IdentifierResolveScope & scope,
    bool allow_niladic_functions,
    const ExpressionArgumentResolver * resolve_argument_before_aggregation)
{
    FunctionNodePtr function_node_ptr = std::static_pointer_cast<FunctionNode>(node);
    auto function_name = function_node_ptr->getFunctionName();

    /// The parser cannot distinguish the single element array constructor `ARRAY[x]` from subscripting
    /// a column named `ARRAY`, and parses it as a subscript. If there is no such column, it is the constructor.
    /// Only the bracket syntax is rewritten, not an explicit `arrayElement(array, x)` call.
    if (equalsCaseInsensitive(function_name, "arrayElement")
        && function_node_ptr->isOperator()
        && !function_node_ptr->isWindowCall()
        && function_node_ptr->getParameters().getNodes().empty()
        && function_node_ptr->getArguments().getNodes().size() == 2)
    {
        const auto & arguments = function_node_ptr->getArguments().getNodes();
        const auto * array_identifier = arguments[0]->as<IdentifierNode>();
        if (array_identifier
            && array_identifier->getIdentifier().isShort()
            && equalsCaseInsensitive(array_identifier->getIdentifier().getFullName(), "array")
            && !tryResolveIdentifier({array_identifier->getIdentifier(), IdentifierLookupContext::EXPRESSION}, scope).resolved_identifier)
        {
            auto array_function_node = std::make_shared<FunctionNode>("array");
            array_function_node->getArguments().getNodes().push_back(arguments[1]);
            array_function_node->setAlias(node->getAlias());
            array_function_node->setOriginalAST(node->getOriginalAST());
            node = std::move(array_function_node);
            return resolveFunction(node, scope, allow_niladic_functions);
        }
    }

    /** The `f | g` operator parses into `__compose(f, g)`, which is not a function but a rewrite
      * to a lambda (see FunctionCompositionRewrite.h), applied by the parent function when its
      * argument is a composition. A composition being resolved by itself denotes a function,
      * not a value, so explain the operator instead of resolving further. Only a node the parser
      * marked as operator syntax is a composition, so no name is reserved: an ordinary call to a
      * function named `__compose` (or `compose`) resolves as usual. The check runs before the
      * function name is looked up in the scope, so that a lambda bound in the query under the
      * name `__compose` (`WITH (x, y) -> x + y AS __compose`) applies to an ordinary call only
      * and cannot change the meaning of the operator syntax.
      */
    if (isFunctionComposition(*function_node_ptr))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The function composition `f | g` can be used only where a function is expected: "
            "as an argument of a higher-order function such as arrayMap. "
            "For bitwise OR, use the function bitOr. In scope {}",
            scope.scope_node->formatASTForErrorMessage());

    //// If function node is not window function try to lookup function node name as lambda identifier.
    /// A resolved function is not a call of a lambda, its name must not be looked up again.
    QueryTreeNodePtr lambda_expression_untyped;
    ASTPtr user_defined_function;
    if (!function_node_ptr->isWindowCall() && !function_node_ptr->isResolved())
    {
        auto function_lookup_result = tryResolveIdentifier({Identifier{function_name}, IdentifierLookupContext::FUNCTION}, scope, { .allow_to_resolve_niladic_functions =  allow_niladic_functions });
        lambda_expression_untyped = function_lookup_result.resolved_identifier;
        user_defined_function = UserDefinedSQLFunctionFactory::instance().tryGet(function_name);
    }

    /// The function is replaced with the body of a lambda: of a lambda with this name in the scope, or of a SQL user defined function.
    const bool is_lambda_call = lambda_expression_untyped || typeid_cast<const ASTCreateSQLFunctionQuery *>(user_defined_function.get());

    /// `enable_case_insensitive_syntax`: the call is lower-cased, so find the function ignoring case and use its registered
    /// name below. The node keeps the lower-cased name for the result column. A UDF of exactly this name wins.
    bool is_user_defined_function = false;
    if (!lambda_expression_untyped && scope.isCaseInsensitiveSyntaxEnabled())
    {
        const bool is_window_call = function_node_ptr->isWindowCall();
        is_user_defined_function = isUserDefinedFunctionName(function_name, scope.context);
        if (!is_user_defined_function)
        {
            std::optional<String> registered_name;
            if (is_window_call)
                registered_name = WindowFunctionFactory::instance().tryGetNameIgnoringCase(function_name);
            else if (auto function = FunctionFactory::instance().tryGet(function_name, scope.context, FunctionFactory::Case::Insensitive))
                registered_name = function->getName();

            if (!registered_name)
                registered_name = AggregateFunctionFactory::instance().tryGetNameWithCombinatorsIgnoringCase(function_name);
            /// Only for the error about a missing OVER clause.
            if (!registered_name && !is_window_call)
                registered_name = WindowFunctionFactory::instance().tryGetNameIgnoringCase(function_name);

            if (registered_name)
                function_name = std::move(*registered_name);
        }
    }

    /** The parameters and the arguments of an aggregate function and the arguments of the `grouping` function are calculated
      * before the aggregation, see `IdentifierResolveScope::before_aggregation_depth`.
      *
      * A window function is calculated after the aggregation: `isWindowCall` tests only the window child, so it holds
      * before the function is resolved. A lambda with the name of an aggregate function is not an aggregate function:
      *
      * WITH (x -> x + 1) AS sum SELECT sum(number) FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
      *
      * Neither is a user defined function with the name of an aggregate function, found by `enable_case_insensitive_syntax`.
      * The parser always lowercases the name of the `grouping` function (see `getFunctionLayer` in `ExpressionListParsers.cpp`),
      * so the exact comparison is enough.
      */
    std::optional<BeforeAggregationGuard> before_aggregation_guard;
    if (!is_lambda_call
        && !is_user_defined_function
        && (function_name == "grouping"
            || (!function_node_ptr->isWindowCall() && AggregateFunctionFactory::instance().isAggregateFunctionName(function_name))))
        before_aggregation_guard.emplace(scope);

    /// `groupConcat(x, sep)` is `groupConcat(sep)(x)`. A scoped lambda, a SQL UDF or an executable UDF
    /// with this name keeps its arguments.
    if (isGroupConcatWithSeparatorArgument(*function_node_ptr, scope.context)
        && (function_node_ptr->isWindowCall() || !lambda_expression_untyped))
    {
        auto & arguments_nodes = function_node_ptr->getArguments().getNodes();
        const auto * separator_node = arguments_nodes[1]->as<ConstantNode>();
        if (!separator_node || separator_node->getValue().getType() != Field::Types::String)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "If groupConcat is used with a separator argument, the separator must be a constant String");

        /// The separator replaces the raw delimiter parameter and keeps the optional limit. This happens
        /// before the parameters are resolved, so an overridden delimiter expression is never evaluated.
        auto & raw_parameters_nodes = function_node_ptr->getParameters().getNodes();
        if (raw_parameters_nodes.empty())
            raw_parameters_nodes.push_back(arguments_nodes[1]);
        else
            raw_parameters_nodes[0] = arguments_nodes[1];
        arguments_nodes.erase(arguments_nodes.begin() + 1);
    }

    /// Resolve function parameters

    auto parameters_projection_names = resolveExpressionNodeList(
        function_node_ptr->getParametersNode(),
        scope,
        false /*allow_lambda_expression*/,
        false /*allow_table_expression*/,
        allow_niladic_functions);

    /// Convert function parameters into constant parameters array

    Array parameters;

    auto & parameters_nodes = function_node_ptr->getParameters().getNodes();
    parameters.reserve(parameters_nodes.size());

    for (auto & parameter_node : parameters_nodes)
    {
        const auto * constant_node = parameter_node->as<ConstantNode>();
        if (!constant_node)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Parameter for function '{}' expected to have constant value. Actual: {}. In scope {}",
            function_name,
            parameter_node->formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());

        parameters.push_back(constant_node->getValue());
    }

    /** Early short-circuit optimization for ordinary builtin AND/OR functions. Perform this
      * only after checking scoped lambdas and registered UDFs, so a builtin cannot bypass a
      * user-defined function with the same name.
      */
    if (!early_short_circuit_type_inference_in_process
        && scope.context->getSettingsRef()[Setting::enable_function_early_short_circuit]
        && scope.context->getSettingsRef()[Setting::short_circuit_function_evaluation] != ShortCircuitFunctionEvaluation::DISABLE
        && (function_name == "and" || function_name == "or")
        && parameters.empty()
        && function_node_ptr->getNullsAction() == NullsAction::EMPTY
        && !function_node_ptr->isWindowCall()
        /// JOIN planning unwraps root constant source expressions. Keep JOIN ON expressions on
        /// the regular path so a preserved scalar-subquery source is never sent to the planner.
        && !(scope.resolving_join_on_expression && scope.resolving_join_on_expression->getNodeType() == QueryTreeNodeType::JOIN)
        && !lambda_expression_untyped
        && !UserDefinedSQLFunctionFactory::instance().tryGet(function_name)
        && !UserDefinedExecutableFunctionFactory::instance().tryGet(function_name, scope.context, parameters)) /// NOLINT(readability-static-accessed-through-instance)
    {
        if (auto projection_names = tryResolveLogicalFunctionWithEarlyShortCircuit(node, function_name, scope, allow_niladic_functions))
            return std::move(*projection_names);
    }

    bool is_special_function_in = false;
    bool is_special_function_dict_get = false;
    bool is_special_function_assign_centroid = false;
    bool is_special_function_join_get = false;
    bool is_special_function_exists = false;
    bool is_special_function_if = false;
    bool is_special_function_multi_if = false;

    if (!lambda_expression_untyped)
    {
        is_special_function_in = isNameOfInFunction(function_name);
        is_special_function_dict_get = functionIsDictGet(function_name);
        is_special_function_assign_centroid = function_name == "assignCentroid";
        is_special_function_join_get = functionIsJoinGet(function_name);
        is_special_function_exists = function_name == "exists";
        is_special_function_if = function_name == "if";
        is_special_function_multi_if = function_name == "multiIf";

        /** Special handling for count and countState functions (including with combinators like countIf, countIfState, etc.).
          *
          * Example: SELECT count(*) FROM test_table
          * Example: SELECT countState(*) FROM test_table;
          *
          * To determine if it's safe to remove the asterisk, we check the transformsArgumentTypes() method
          * of each combinator. If any combinator transforms argument types (returns true), it's not safe to remove the asterisk.
          */
        String base_function_name = function_name;
        bool safe_to_remove_asterisk = true;

        while (AggregateFunctionCombinatorPtr combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(base_function_name))
        {
            if (combinator->transformsArgumentTypes())
            {
                safe_to_remove_asterisk = false;
                break;
            }

            base_function_name = base_function_name.substr(0, base_function_name.size() - combinator->getName().size());
        }

        auto base_function_name_lowercase = Poco::toLower(base_function_name);
        auto function_name_lowercase = Poco::toLower(function_name);

        /// Only remove asterisks for exactly "count" or "countstate" (possibly with combinators),
        /// not for other functions like "countDistinct" which is a separate function
        /// countDistinct gets transformed to uniqExact and requires arguments
        bool is_count_function = (base_function_name_lowercase == "count" || base_function_name_lowercase == "countstate");
        bool is_count_variant = is_count_function && function_name_lowercase.starts_with(base_function_name_lowercase);
        bool is_not_count_distinct = function_name_lowercase != "countdistinct";

        if (safe_to_remove_asterisk && is_count_variant && is_not_count_distinct)
        {
            auto & arguments = function_node_ptr->getArguments().getNodes();

            std::erase_if(arguments, [](const QueryTreeNodePtr & argument)
            {
                auto * matcher_node = argument->as<MatcherNode>();
                return matcher_node && matcher_node->isUnqualified();
            });
        }
    }

    /** Special functions dictGet and its variations and joinGet can be executed when first argument is identifier.
      * Example: SELECT dictGet(identifier, 'value', toUInt64(0));
      *
      * Try to resolve identifier as expression identifier and if it is resolved use it.
      * Example: WITH 'dict_name' AS identifier SELECT dictGet(identifier, 'value', toUInt64(0));
      *
      * Otherwise replace identifier with identifier full name constant.
      * Validation that dictionary exists or table exists will be performed during function `getReturnType` method call.
      */
    if ((is_special_function_dict_get || is_special_function_join_get) &&
        !function_node_ptr->getArguments().getNodes().empty() &&
        function_node_ptr->getArguments().getNodes()[0]->getNodeType() == QueryTreeNodeType::IDENTIFIER)
    {
        auto & first_argument = function_node_ptr->getArguments().getNodes()[0];
        auto & first_argument_identifier = first_argument->as<IdentifierNode &>();
        auto identifier = first_argument_identifier.getIdentifier();

        IdentifierLookup identifier_lookup{identifier, IdentifierLookupContext::EXPRESSION};
        auto resolve_result = tryResolveIdentifier(identifier_lookup, scope, { .allow_to_resolve_niladic_functions =  allow_niladic_functions });

        if (resolve_result.isResolved())
        {
            first_argument = std::move(resolve_result.resolved_identifier);
        }
        else
        {
            size_t parts_size = identifier.getPartsSize();
            if (parts_size < 1 || parts_size > 2)
                throw Exception(ErrorCodes::INVALID_IDENTIFIER,
                    "Expected {} function first argument identifier to contain 1 or 2 parts. Actual '{}'. In scope {}",
                    function_name,
                    identifier.getFullName(),
                    scope.scope_node->formatASTForErrorMessage());

            String first_argument_name = identifier.getFullName();
            if (is_special_function_dict_get)
            {
                /// Check access before reading the dictionary definition, so that a user without access learns nothing
                /// about the dictionary.
                const auto & external_loader = scope.context->getExternalDictionariesLoader();
                (void)external_loader.getDictionaryStructure(external_loader.resolveDictionaryCheckingAccess(identifier.getFullName(), scope.context));
            }
            else
            {
                auto table_node = IdentifierResolver::tryResolveTableIdentifierFromDatabaseCatalog(
                    identifier, scope.context, scope.allow_compound_table_identifier_qualification,
                    scope.isCaseInsensitiveSyntaxEnabled(), replaced_storage).resolved_identifier;
                if (!table_node)
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function {} first argument expected table identifier '{}'. In scope {}",
                        function_name,
                        identifier.getFullName(),
                        scope.scope_node->formatASTForErrorMessage());

                auto & table_node_typed = table_node->as<TableNode &>();
                if (!castStorage<StorageJoin>(table_node_typed.getStorage(), DeferredTable::Load))
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function {} table '{}' should have engine StorageJoin. In scope {}",
                        function_name,
                        identifier.getFullName(),
                        scope.scope_node->formatASTForErrorMessage());

                /// `joinGet` finds the table by this name again: pass the real one, for a temporary table the session name.
                if (scope.isCaseInsensitiveSyntaxEnabled())
                    first_argument_name = table_node_typed.isTemporaryTable()
                        ? table_node_typed.getTemporaryTableName()
                        : table_node_typed.getStorageID().getFullTableName();
            }

            first_argument = std::make_shared<ConstantNode>(first_argument_name);
        }
    }

    if (is_special_function_if && !function_node_ptr->getArguments().getNodes().empty())
    {
        checkFunctionNodeHasEmptyNullsAction(*function_node_ptr);
        /** Handle special case with constant If function, even if some of the arguments are invalid.
          *
          * SELECT if(hasColumnInTable('system', 'numbers', 'not_existing_column'), not_existing_column, 5) FROM system.numbers;
          */
        auto & if_function_arguments = function_node_ptr->getArguments().getNodes();
        auto if_function_condition = if_function_arguments[0];
        resolveExpressionNode(if_function_condition, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/, allow_niladic_functions);

        auto constant_condition = tryExtractConstantFromConditionNode(if_function_condition);

        if (constant_condition.has_value() && if_function_arguments.size() == 3)
        {
            QueryTreeNodePtr constant_if_result_node;
            QueryTreeNodePtr possibly_invalid_argument_node;

            if (*constant_condition)
            {
                possibly_invalid_argument_node = if_function_arguments[2];
                constant_if_result_node = if_function_arguments[1];
            }
            else
            {
                possibly_invalid_argument_node = if_function_arguments[1];
                constant_if_result_node = if_function_arguments[2];
            }

            bool apply_constant_if_optimization = false;

            try
            {
                resolveExpressionNode(possibly_invalid_argument_node,
                    scope,
                    false /*allow_lambda_expression*/,
                    false /*allow_table_expression*/,
                    allow_niladic_functions);
            }
            catch (const Exception & e)
            {
                /// SEMI/ANTI JOIN column access violations must not be masked by dead-branch
                /// folding: they are compile-time access-control errors, not "unknown column"
                /// lookups. Rethrow so the query is rejected even when the offending reference
                /// sits in a statically unreachable branch of `if`.
                if (e.code() == ErrorCodes::SEMI_ANTI_JOIN_COLUMN_ACCESS_DENIED)
                    throw;
                apply_constant_if_optimization = true;
            }

            if (apply_constant_if_optimization)
            {
                auto result_projection_names = resolveExpressionNode(constant_if_result_node,
                    scope,
                    false /*allow_lambda_expression*/,
                    false /*allow_table_expression*/,
                    allow_niladic_functions);
                node = std::move(constant_if_result_node);
                return result_projection_names;
            }
        }
    }

    /** Handle multiIf analogously to the `if` special-case above: when every condition up to
      * the selected branch is a compile-time constant and resolving the statically unreachable
      * branches throws, replace the whole multiIf node with its live branch. Mirrors the `if`
      * special-case: the fall-through path leaves the node intact so that
      * `FunctionMultiIf::build` performs normal common-supertype unification — replacing
      * unconditionally would bypass it (e.g. `toTypeName(multiIf(1, toUInt8(1), toUInt16(2)))`
      * must stay `UInt16`, not collapse to `UInt8`).
      *
      * multiIf(cond1, val1, cond2, val2, ..., condN, valN, else): arity is odd and >= 3.
      * Walk conditions left to right. When a condition is a true constant the corresponding
      * value becomes the live branch; when a condition is a false constant the paired value is
      * dead. If every condition is a false constant the else branch is live. Once a
      * non-constant condition is seen we fall through to the generic path.
      */
    if (is_special_function_multi_if && !function_node_ptr->getArguments().getNodes().empty())
    {
        auto & multi_if_args = function_node_ptr->getArguments().getNodes();
        const size_t arg_count = multi_if_args.size();

        /// If arity is malformed let the generic path report the error as usual.
        if (arg_count >= 3 && (arg_count % 2) == 1)
        {
            checkFunctionNodeHasEmptyNullsAction(*function_node_ptr);

            const size_t num_pairs = arg_count / 2;
            const size_t else_index = arg_count - 1;

            bool found_true_branch = false;
            size_t winner_index = else_index;
            bool stopped_on_nonconstant = false;

            for (size_t pair = 0; pair < num_pairs; ++pair)
            {
                /// Snapshot, not reference: `resolveExpressionNode` rebinds matchers in place.
                QueryTreeNodePtr cond_node = multi_if_args[2 * pair];
                resolveExpressionNode(cond_node,
                    scope,
                    false /*allow_lambda_expression*/,
                    false /*allow_table_expression*/,
                    allow_niladic_functions);

                auto constant_condition = tryExtractConstantFromConditionNode(cond_node);
                if (!constant_condition.has_value())
                {
                    stopped_on_nonconstant = true;
                    break;
                }

                if (*constant_condition)
                {
                    found_true_branch = true;
                    winner_index = 2 * pair + 1;
                    break;
                }
                /// Constant false: the paired value is unreachable at run time.
            }

            /// Only fold when the winner is statically determined. Otherwise fall through to
            /// the generic path which resolves the remaining arguments and lets
            /// `FunctionMultiIf::build` run normal type unification.
            if (!stopped_on_nonconstant)
            {
                /// Snapshot the live branch and every dead branch into local shared_ptr
                /// copies before calling `resolveExpressionNode` on them. Mirrors the `if`
                /// special case above: we must not index back into `multi_if_args` after
                /// nested resolution, because resolving a branch may rewrite neighbouring
                /// slots (matcher expansion, sub-node replacement, etc.) and leave a stale
                /// pointer in the original vector slot.
                QueryTreeNodePtr live_branch_copy = multi_if_args[winner_index];
                std::vector<QueryTreeNodePtr> dead_branch_copies;
                dead_branch_copies.reserve(arg_count);

                for (size_t pair = 0; pair < num_pairs; ++pair)
                {
                    const size_t cond_idx = 2 * pair;
                    const size_t val_idx = cond_idx + 1;

                    /// The winner's own slot is resolved separately below.
                    if (val_idx == winner_index)
                        continue;

                    /// Earlier pairs already had their condition resolved (constant false);
                    /// only the paired value is dead.
                    if (val_idx < winner_index)
                    {
                        dead_branch_copies.push_back(multi_if_args[val_idx]);
                        continue;
                    }

                    /// Pairs after the winner: both the condition and the value are
                    /// unreachable and have not been resolved yet.
                    dead_branch_copies.push_back(multi_if_args[cond_idx]);
                    dead_branch_copies.push_back(multi_if_args[val_idx]);
                }

                /// When a true condition wins, the else slot is dead too.
                if (found_true_branch)
                    dead_branch_copies.push_back(multi_if_args[else_index]);

                /// Try to resolve every dead branch. If any throws we apply the fold,
                /// mirroring the `if` special case: only then do we replace the node and
                /// swallow the analysis error in the unreachable branch. If every dead
                /// branch resolves cleanly we fall through so that normal type inference
                /// (common-supertype unification) still runs on the full `multiIf`.
                bool apply_constant_multi_if_optimization = false;
                for (auto & dead_branch : dead_branch_copies)
                {
                    try
                    {
                        resolveExpressionNode(dead_branch,
                            scope,
                            false /*allow_lambda_expression*/,
                            false /*allow_table_expression*/,
                            allow_niladic_functions);
                    }
                    catch (const Exception & e)
                    {
                        /// See the `if` special case above: SEMI/ANTI JOIN access violations
                        /// must not be swallowed by dead-branch folding.
                        if (e.code() == ErrorCodes::SEMI_ANTI_JOIN_COLUMN_ACCESS_DENIED)
                            throw;
                        apply_constant_multi_if_optimization = true;
                    }
                }

                if (apply_constant_multi_if_optimization)
                {
                    /// Resolve the live branch via the local copy and replace the whole
                    /// multiIf node with it.
                    auto result_projection_names = resolveExpressionNode(live_branch_copy,
                        scope,
                        false /*allow_lambda_expression*/,
                        false /*allow_table_expression*/,
                        allow_niladic_functions);
                    node = std::move(live_branch_copy);
                    return result_projection_names;
                }
                /// All dead branches resolved cleanly: fall through to the generic path so that
                /// `FunctionMultiIf::build` can perform common-supertype unification.
            }
        }
    }

    if (is_special_function_exists)
    {
        checkFunctionNodeHasEmptyNullsAction(*function_node_ptr);

        /// Rewrite EXISTS (subquery) into EXISTS (SELECT 1 FROM (subquery) LIMIT 1).
        const auto & exists_subquery_argument = function_node_ptr->getArguments().getNodes().at(0);

        auto exists_subquery_argument_node_type = exists_subquery_argument->getNodeType();
        if (exists_subquery_argument_node_type != QueryTreeNodeType::QUERY
            && exists_subquery_argument_node_type != QueryTreeNodeType::UNION)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Function 'exists' expects a subquery argument. Actual: {}. In scope {}",
                exists_subquery_argument->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());
        }

        auto constant_data_type = make_intrusive<DataTypeUInt64>();
        auto new_exists_subquery = std::make_shared<QueryNode>(Context::createCopy(scope.context));

        new_exists_subquery->setIsSubquery(true);
        new_exists_subquery->getProjection().getNodes().push_back(std::make_shared<ConstantNode>(1UL, constant_data_type));
        new_exists_subquery->getJoinTreeNode() = exists_subquery_argument;
        new_exists_subquery->getLimit() = std::make_shared<ConstantNode>(1UL, constant_data_type);

        QueryTreeNodePtr new_exists_argument = new_exists_subquery;

        auto exists_arguments_projection_names = resolveExpressionNode(
            new_exists_argument,
            scope,
            true /*allow_lambda_expression*/,
            true /*allow_table_expression*/,
            allow_niladic_functions
        );

        if (new_exists_subquery->isCorrelated())
        {
            function_node_ptr->getArguments().getNodes() = {
                std::move(new_exists_argument)
            };

            /// Subquery is correlated and EXISTS can not be replaced by IN function.
            /// EXISTS function will be replated by JOIN during query planning.
            auto function_exists = std::make_shared<FunctionExists>();
            function_node_ptr->resolveAsFunction(
                std::make_shared<FunctionToFunctionBaseAdaptor>(
                    function_exists, DataTypes{}, function_exists->getReturnTypeImpl(DataTypes{})
                )
            );

            return { calculateFunctionProjectionName(node, parameters_projection_names, exists_arguments_projection_names) };
        }
        else
        {
            auto is_builtin_function = [&](const String & name)
            {
                return !tryResolveIdentifier({Identifier{name}, IdentifierLookupContext::FUNCTION}, scope).resolved_identifier
                    && !UserDefinedSQLFunctionFactory::instance().tryGet(name)
                    && !UserDefinedExecutableFunctionFactory::has(name, scope.context);
            };

            /// Under a local outer `LIMIT 0` the IN set is never built, while the scalar subquery would run during analysis.
            if (only_analyze || !scope.context->getSettingsRef()[Setting::execute_exists_as_scalar_subquery]
                || isExistsResultDiscardedByLimitZero(scope, function_node_ptr.get(), is_builtin_function))
            {
                /// Rewrite EXISTS (subquery) into 1 IN (SELECT 1 FROM (subquery) LIMIT 1).
                QueryTreeNodePtr constant = std::make_shared<ConstantNode>(1UL, constant_data_type);

                function_node_ptr = std::make_shared<FunctionNode>("in");
                function_node_ptr->getArguments().getNodes() = {
                    constant,
                    std::move(new_exists_argument)
                };

                node = function_node_ptr;
                function_name = "in";
                is_special_function_in = true;
            }
            else
            {
                IdentifierResolveScope & exists_subquery_scope = createIdentifierResolveScope(new_exists_argument, &scope /*parent_scope*/);
                exists_subquery_scope.subquery_depth = scope.subquery_depth + 1;

                evaluateScalarSubqueryIfNeeded(new_exists_argument, exists_subquery_scope, true);
                auto res_col = ColumnUInt8::create();
                const auto * const_node = new_exists_argument->as<ConstantNode>();
                res_col->getData().push_back(static_cast<UInt8>(const_node->getColumn()->isNullAt(0) ? 0 : 1));
                ConstantValue const_value(ColumnConst::create(std::move(res_col), 1), make_intrusive<DataTypeUInt8>());
                auto tme_const_node = std::make_shared<ConstantNode>(std::move(const_value), std::move(node));
                auto res = tme_const_node->getValueStringRepresentation();
                node = std::move(tme_const_node);
                return {std::move(res)};
            }
        }
    }

    /** Convert a bare function name in the first argument position to a lambda expression,
      * but only when the parent function is a higher-order function that accepts lambdas.
      * Example: arrayMap(toUpper, arr) is converted to arrayMap(x -> toUpper(x), arr).
      *
      * The transformation is gated by `isHigherOrderFunction`, a non-throwing capability
      * check. This avoids relying on `getLambdaArgumentTypes` to throw on non-higher-order
      * functions, which would terminate the process under `CLICKHOUSE_TERMINATE_ON_ANY_EXCEPTION`
      * even though the exception is caught (the exception constructor itself terminates).
      *
      * The lambda arity is taken from the inner function:
      * - Built-in, executable, and WebAssembly UDFs: `getNumberOfArguments` of the
      *   resolver (zero means variadic; WebAssembly UDFs are always fixed-arity).
      * - SQL UDFs: the number of lambda parameters in the `CREATE FUNCTION` AST.
      * For variadic inner functions (e.g. `concat`), fall back to the number of array
      * arguments (`argument_nodes_size - 1`). This works for the common higher-order
      * functions (`arrayMap`, `arrayFilter`, `arrayFold`, …) where the lambda arity
      * equals the number of arrays. For higher-order functions with fixed non-array
      * parameters (e.g. `arrayPartialSort`), variadic inner functions may need an
      * explicit lambda.
      */
    const auto name_case
        = scope.isCaseInsensitiveSyntaxEnabled() ? FunctionFactory::Case::Insensitive : FunctionFactory::Case::Sensitive;
    {
        auto & argument_nodes = function_node_ptr->getArguments().getNodes();
        size_t argument_nodes_size = argument_nodes.size();

        /// Higher-order functions always expect the lambda as the first argument.
        if (argument_nodes_size >= 2)
        {
            auto * identifier_node = argument_nodes[0]->as<IdentifierNode>();
            if (identifier_node)
            {
                const auto & identifier = identifier_node->getIdentifier();
                if (identifier.getPartsSize() == 1)
                {
                    /// Check the parent first. This avoids probing UDF registries (which take
                    /// the external UDF loader mutex) on every ordinary call like `plus(a, b)`
                    /// where the first argument happens to be an identifier.
                    auto parent_resolver = FunctionFactory::instance().tryGet(function_name, scope.context);

                    if (parent_resolver && parent_resolver->isHigherOrderFunction())
                    {
                        const auto & identifier_name = identifier.getFullName();

                        if (auto inner_arity = tryGetRegisteredFunctionArity(identifier_name, scope.context, name_case))
                        {
                            /// Determine the lambda arity:
                            /// - Inner function with fixed arity: use it directly. This handles
                            ///   cases like `arrayMap(plus, arr1, arr2)` where `plus` has a
                            ///   fixed arity of 2, regardless of how many array args are passed.
                            /// - Variadic inner function (e.g. `concat`): fall back to the
                            ///   number of array arguments, which is correct for the common
                            ///   higher-order functions (`arrayMap`, `arrayFilter`, `arrayFold`).
                            ///   Note: this fallback does not auto-unpack tuples — for variadic
                            ///   inner functions with a single `Array(Tuple(...))` argument
                            ///   (e.g. `arrayMap(concat, [('a','b'), ('c','d')])`) the rewrite
                            ///   produces a unary lambda, which is not equivalent to the binary
                            ///   `(x, y) -> concat(x, y)` an explicit lambda would yield after
                            ///   tuple destructuring. Use an explicit lambda for that case.
                            /// - Fixed-arity zero-argument inner function (e.g. `UTCTimestamp`):
                            ///   the rewrite makes no sense — a zero-arg function can't be
                            ///   applied to lambda arguments — leave the call unchanged.
                            size_t lambda_arity = 0;
                            if (inner_arity->fixed_arity > 0)
                                lambda_arity = inner_arity->fixed_arity;
                            else if (inner_arity->is_variadic)
                                lambda_arity = argument_nodes_size - 1;

                            if (lambda_arity > 0)
                            {
                                /// Now check if the identifier resolves as a column or alias.
                                /// This is deferred to here because tryResolveIdentifier may allocate
                                /// tree nodes that affect node ID numbering.
                                auto expression_resolve_result = tryResolveIdentifier(
                                    {identifier, IdentifierLookupContext::EXPRESSION}, scope, {});

                                if (!expression_resolve_result.isResolved())
                                {
                                    auto function_resolve_result = tryResolveIdentifier(
                                        {identifier, IdentifierLookupContext::FUNCTION}, scope, {});

                                    if (!function_resolve_result.isResolved())
                                    {
                                        Names lambda_arg_names;
                                        lambda_arg_names.reserve(lambda_arity);

                                        auto func_call = std::make_shared<FunctionNode>(identifier_name);
                                        auto & func_call_args = func_call->getArguments().getNodes();
                                        func_call_args.reserve(lambda_arity);

                                        for (size_t j = 0; j < lambda_arity; ++j)
                                        {
                                            String arg_name = "__function_ref_arg_" + std::to_string(j);
                                            lambda_arg_names.push_back(arg_name);
                                            func_call_args.push_back(
                                                std::make_shared<IdentifierNode>(Identifier{arg_name}));
                                        }

                                        auto lambda_args_node = std::make_shared<LambdaArgumentsNode>(std::move(lambda_arg_names));
                                        argument_nodes[0] = std::make_shared<LambdaNode>(
                                            std::move(lambda_args_node), std::move(func_call), false /*is_operator*/);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /** The function composition operator `f | g` and the argument placeholders `_`, `_1`, `_2`, ...
      * (see FunctionCompositionRewrite.h). Both are pure rewrites to ordinary lambdas performed
      * before the arguments are resolved, so downstream only the standard lambda machinery is
      * involved and no runtime support is needed.
      */
    {
        auto & argument_nodes = function_node_ptr->getArguments().getNodes();

        IsHigherOrderFunction is_higher_order_function = [&](const String & name)
        {
            const bool ignore_case = name_case == FunctionFactory::Case::Insensitive && !isUserDefinedFunctionName(name, scope.context);
            auto resolver = FunctionFactory::instance().tryGet(
                name, scope.context, ignore_case ? FunctionFactory::Case::Insensitive : FunctionFactory::Case::Sensitive);
            return resolver && resolver->isHigherOrderFunction();
        };

        CountLambdaCopy count_lambda_copy = [&](const QueryTreeNodePtr & tree, size_t created_nodes)
        {
            countLambdaCopy(tree, scope, created_nodes);
        };

        /// Resolves an identifier operand of a composition: a lambda bound to the name in an
        /// enclosing scope (WITH (x -> x + 1) AS f SELECT arrayMap(f | f, ...)) or the name of
        /// a registered function, for which (x1, ..., xn) -> name(x1, ..., xn) is synthesized.
        auto resolve_identifier_operand = [&](const IdentifierNode & operand, std::optional<size_t> required_arity) -> QueryTreeNodePtr
        {
            const auto & operand_identifier = operand.getIdentifier();
            if (!operand_identifier.isShort())
                return nullptr;

            auto function_lookup = tryResolveIdentifier({operand_identifier, IdentifierLookupContext::FUNCTION}, scope, {});
            if (function_lookup.resolved_identifier && function_lookup.resolved_identifier->getNodeType() == QueryTreeNodeType::LAMBDA)
            {
                countLambdaCopy(function_lookup.resolved_identifier, scope);
                return function_lookup.resolved_identifier->clone();
            }

            /// Mirroring the bare-function-name rewrite above, a column or an alias with the same
            /// name keeps priority over a registered function (and over the placeholder syntax):
            /// `WITH 10 AS negate SELECT arrayMap(negate | toString, [7])` is an error rather
            /// than a composition of the function `negate`.
            auto expression_lookup = tryResolveIdentifier({operand_identifier, IdentifierLookupContext::EXPRESSION}, scope, {});
            if (expression_lookup.isResolved())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Each operand of the function composition operator `|` must be a function, but the identifier {} "
                    "resolves to an expression. In scope {}",
                    backQuote(operand_identifier.getFullName()),
                    scope.scope_node->formatASTForErrorMessage());

            const auto & operand_name = operand_identifier.getFullName();
            auto operand_arity = tryGetRegisteredFunctionArity(operand_name, scope.context, name_case);
            if (!operand_arity)
                return nullptr;

            size_t lambda_arity = operand_arity->fixed_arity;
            if (lambda_arity == 0 && operand_arity->is_variadic)
            {
                if (!required_arity)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot compose the variadic function {}: its number of arguments is not known. "
                        "Use argument placeholders: {}(_1, ..., _N). In scope {}",
                        backQuote(operand_name),
                        operand_name,
                        scope.scope_node->formatASTForErrorMessage());
                lambda_arity = *required_arity;
            }

            /// A fixed-arity zero-argument function: composing it makes no sense.
            if (lambda_arity == 0)
                return nullptr;

            Names lambda_argument_names;
            lambda_argument_names.reserve(lambda_arity);

            auto function_call = std::make_shared<FunctionNode>(operand_name);
            auto & function_call_arguments = function_call->getArguments().getNodes();
            function_call_arguments.reserve(lambda_arity);

            for (size_t i = 0; i < lambda_arity; ++i)
            {
                String argument_name = "__function_ref_arg_" + std::to_string(i);
                lambda_argument_names.push_back(argument_name);
                function_call_arguments.push_back(std::make_shared<IdentifierNode>(Identifier{argument_name}));
            }

            auto lambda_arguments_node = std::make_shared<LambdaArgumentsNode>(std::move(lambda_argument_names));
            return std::make_shared<LambdaNode>(std::move(lambda_arguments_node), std::move(function_call), false /*is_operator*/);
        };

        /// A composition in any argument position is fused into a single lambda. The composition
        /// has no other possible meaning, so this needs no gating; where a lambda is not allowed
        /// the standard diagnostics apply.
        for (auto & argument_node : argument_nodes)
        {
            if (isFunctionComposition(*argument_node))
                argument_node = fuseCompositionToLambda(
                    argument_node->as<FunctionNode &>(), resolve_identifier_operand, is_higher_order_function, count_lambda_copy);
        }

        /// Free placeholders in the lambda position of a higher-order function lift the
        /// expression to a lambda: arrayMap(plus(_1, 1), x) is resolved as
        /// arrayMap(_1 -> plus(_1, 1), x). This applies to any expression, including a bare
        /// placeholder: arrayMap(_1, x) is the identity lambda. An argument that is already a
        /// lambda is left alone: a free placeholder in its body is an ordinary identifier, and
        /// lifting it would produce a lambda returning a lambda.
        ///
        /// Mirroring the bare-function-name rewrite above, the lift applies only when the parent
        /// is a higher-order function, and only when none of the placeholder names resolves to
        /// anything in scope, so columns and aliases keep priority (a higher-order function like
        /// arrayPartialSort can legitimately take a non-lambda first argument). Every query the
        /// lift activates on is an error without it, so no previously valid query changes meaning.
        if (argument_nodes.size() >= 2 && argument_nodes[0]->getNodeType() != QueryTreeNodeType::LAMBDA)
        {
            if (is_higher_order_function(function_name))
            {
                auto placeholder_names = collectFreePlaceholderNames(argument_nodes[0], is_higher_order_function);

                /// A name bound in the query keeps priority, whether it is bound as an
                /// expression (a column or an alias) or as a function (a lambda bound with
                /// `WITH (x -> x + 10) AS _1`), which lives in a separate lookup.
                bool any_placeholder_resolves = false;
                for (const auto & placeholder_name : placeholder_names)
                {
                    if (isFunctionAliasInScope(placeholder_name, scope)
                        || tryResolveIdentifier({Identifier{placeholder_name}, IdentifierLookupContext::EXPRESSION}, scope, {}).isResolved())
                    {
                        any_placeholder_resolves = true;
                        break;
                    }
                }

                if (!placeholder_names.empty() && !any_placeholder_resolves)
                    argument_nodes[0] = liftPlaceholdersToLambda(argument_nodes[0], is_higher_order_function);
            }
        }
    }

    /// Resolve function arguments
    bool allow_table_expressions = is_special_function_in || is_special_function_exists;

    /// The body of a lambda can use its arguments before the aggregation, where they have other types,
    /// see `tryResolveExpressionArgumentBeforeAggregation`. So keep the arguments as they are written in the query.
    std::shared_ptr<ArgumentsAsWritten> arguments_as_written;
    if (is_lambda_call && !resolve_argument_before_aggregation && scope.canHaveOtherTypesBeforeAggregation())
        arguments_as_written = keepArgumentsAsWritten(*function_node_ptr);

    auto arguments_projection_names = resolveExpressionNodeList(
        function_node_ptr->getArgumentsNode(),
        scope,
        true /*allow_lambda_expression*/,
        allow_table_expressions /*allow_table_expression*/,
        allow_niladic_functions,
        false /*is_top_level_projection*/,
        arguments_as_written ? &arguments_as_written->expanded_sizes : nullptr,
        arguments_as_written ? &arguments_as_written->matched_columns : nullptr);

    /// An aggregate function applied by a column transformer: its argument was resolved by the caller,
    /// as it is after the aggregation.
    if (before_aggregation_guard && resolve_argument_before_aggregation)
        replaceArgumentsWithResolvedBeforeAggregation(*function_node_ptr, *resolve_argument_before_aggregation);

    /// Mask arguments if needed
    if (!canDisplaySecrets(scope.context))
    {
        if (SecretArgumentsResult secret_arguments = findSecretArguments(*function_node_ptr, function_name); secret_arguments.hasSecrets())
        {
            auto & argument_nodes = function_node_ptr->getArgumentsNode()->as<ListNode &>().getNodes();

            /// This tree is used for execution, so the value itself cannot be rewritten; only the
            /// display mask of its constants can be set. `setMaskId` is a display flag, so it hides
            /// the literal in projection names, `EXPLAIN QUERY TREE` and the `EXPLAIN actions = 1`
            /// ActionsDAG (see PlannerActionsVisitor) without changing what is executed.
            auto assign_mask = [&](ConstantNode & constant)
            {
                auto mask = scope.projection_mask_map->insert({constant.getTreeHash(), scope.projection_mask_map->size() + 1}).first->second;
                constant.setMaskId(mask);
                return mask;
            };
            /// A secret value can be an expression, not a bare literal (e.g. an `encrypt` key built as
            /// `leftPad('...', 16, '*')`, including one inlined from a SQL UDF body). Hide every
            /// constant inside it so no fragment of the secret leaks; returns whether any literal was
            /// hidden. A slot that carries no literal (a plaintext like `toString(number)` or a key
            /// held in a column) exposes nothing in the query text, so it is left as is.
            auto mask_secret_constants = [&](this const auto& self, const QueryTreeNodePtr & subtree)
            {
                if (auto * constant = subtree->as<ConstantNode>())
                {
                    assign_mask(*constant);
                    return true;
                }
                bool masked_any = false;
                for (const auto & child : subtree->getChildren())
                    if (child)
                        masked_any |= self(child);
                return masked_any;
            };

            forEachSecretArgumentNode(
                argument_nodes,
                secret_arguments,
                [&](size_t n, QueryTreeNodePtr & secret_node)
                {
                    if (auto * constant = secret_node->as<ConstantNode>())
                        arguments_projection_names[n] = "[HIDDEN id: " + std::to_string(assign_mask(*constant)) + "]";
                    else if (mask_secret_constants(secret_node))
                        arguments_projection_names[n] = HIDDEN_SECRET;
                });
        }
    }

    /** Bind an unqualified dictionary or `Join` table name to the current database.
      *
      * The dictionary name of `dictGet` and its variations and of `assignCentroid`, and the table name of `joinGet`, is resolved against
      * the current database of the server that evaluates the function. A shard of a `Distributed` table evaluates it in a session
      * whose current database comes from the cluster configuration - `default` unless `<default_database>`
      * is set - and not from the initiator, so an unqualified name shipped to a shard either fails to
      * resolve or, worse, silently resolves to a different dictionary that happens to have the same name.
      * Bind the name here, while the current database of the initiator is still known. The old analyzer
      * does the same in `AddDefaultDatabaseVisitor` for the query it sends to the shards.
      *
      * `arguments_projection_names` is already calculated at this point, so the column name of the
      * expression stays exactly as it was written by the user.
      *
      * `qualifyDictionaryNameWithDatabase` and `StorageJoin::qualifyTableNameWithDatabase` leave the name alone when it
      * is already qualified, when it belongs to an XML dictionary or a temporary table, and when no such dictionary or
      * table exists in the current database - in the last case the name may still be meant for one that only exists
      * on the shards.
      */
    /// Not on a secondary query for `joinGet`: its column and set names must match the sender's, which can be an older server.
    const bool bind_join_get_name = is_special_function_join_get && (function_name == "joinGet" || function_name == "joinGetOrNull")
        && scope.context->getClientInfo().query_kind != ClientInfo::QueryKind::SECONDARY_QUERY;
    if (is_special_function_dict_get || is_special_function_assign_centroid || bind_join_get_name)
    {
        const size_t name_position = is_special_function_assign_centroid ? 1 : 0;
        auto & arguments = function_node_ptr->getArguments().getNodes();
        if (name_position < arguments.size())
        {
            auto & name_argument = arguments[name_position];
            const auto * name_node = name_argument->as<ConstantNode>();
            if (name_node && name_node->getValue().getType() == Field::Types::String)
            {
                const auto & name = name_node->getValue().safeGet<String>();
                const auto qualified_name = bind_join_get_name
                    ? StorageJoin::qualifyTableNameWithDatabase(name, scope.context).getFullName()
                    : scope.context->getExternalDictionariesLoader().qualifyDictionaryNameWithDatabase(name, scope.context).getFullName();

                /// `assignCentroid` also takes a Nullable or LowCardinality name and its result type follows it.
                if (qualified_name != name)
                    name_argument = is_special_function_dict_get
                        ? std::make_shared<ConstantNode>(qualified_name)
                        : std::make_shared<ConstantNode>(qualified_name, name_node->getResultType());
            }
        }
    }

    auto & function_node = *function_node_ptr;

    /// Replace right IN function argument if it is table or table function with subquery that read ordinary columns
    if (is_special_function_in)
    {
        checkFunctionNodeHasEmptyNullsAction(function_node);
        if (scope.context->getSettingsRef()[Setting::transform_null_in])
            function_name = getNullInFunctionName(function_name);

        auto & function_in_arguments_nodes = function_node.getArguments().getNodes();
        if (function_in_arguments_nodes.size() != 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function '{}' expects 2 arguments", function_name);

        auto & in_first_argument = function_in_arguments_nodes[0];
        auto & in_second_argument = function_in_arguments_nodes[1];
        if (isCorrelatedQueryOrUnionNode(function_in_arguments_nodes[0]) || isCorrelatedQueryOrUnionNode(function_in_arguments_nodes[1]))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Correlated subqueries are not supported as IN function arguments yet, but found in expression: {}",
                node->formatASTForErrorMessage());

        /// Table expressions are only allowed as the second (right) argument of IN.
        /// A table on the left side is not a value expression, so reject it with a clear
        /// error instead of failing later when getResultType is called on the table node.
        auto first_argument_type = in_first_argument->getNodeType();
        if (first_argument_type == QueryTreeNodeType::TABLE || first_argument_type == QueryTreeNodeType::TABLE_FUNCTION)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The first argument of function '{}' is a table expression '{}', but it must be a value expression. In scope {}",
                function_name,
                in_first_argument->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());

        /// Edge case when the first argument of IN is scalar subquery.
        if (first_argument_type == QueryTreeNodeType::QUERY || first_argument_type == QueryTreeNodeType::UNION)
        {
            IdentifierResolveScope & subquery_scope = createIdentifierResolveScope(in_first_argument, &scope /*parent_scope*/);
            subquery_scope.subquery_depth = scope.subquery_depth + 1;

            evaluateScalarSubqueryIfNeeded(in_first_argument, subquery_scope);
        }

        /// Replace storage with values storage of insertion block.
        /// The inner query of an ordinary view referenced by the view query reads the table itself.
        if (StoragePtr storage = getViewSourceIfRead(scope.context, view_source_in_subqueries);
            storage && !in_second_argument->as<TableFunctionNode>())
            replaceStorageInQueryTree(in_second_argument, scope.context, storage);

        auto * table_node = in_second_argument->as<TableNode>();
        auto * table_function_node = in_second_argument->as<TableFunctionNode>();

        if (table_node)
        {
            /// If table is already prepared set, we do not replace it with subquery.
            /// If table is not a StorageSet, we'll create plan to build set in the Planner.
            ///
            /// If its single column is an Array one dimension deeper than the left argument,
            /// interpret it as the set of the array's elements, exactly like an array subquery,
            /// an array literal, or an array-returning function on the right side of IN.
            /// A set-backed table, also behind a `StorageAlias`, cannot be read, so it is never flattened.
            if (!getSetStorageFromTable(table_node->getStorage(), scope.context))
                flattenArrayTableExpressionOnRightOfIn(in_second_argument, in_first_argument, table_node->getStorageSnapshot(), scope.context);
        }
        else if (table_function_node)
        {
            const auto & storage_snapshot = table_function_node->getStorageSnapshot();
            auto columns_to_select = storage_snapshot->getColumns(GetColumnsOptions(GetColumnsOptions::Ordinary));

            size_t columns_to_select_size = columns_to_select.size();

            auto column_nodes_to_select = std::make_shared<ListNode>();
            column_nodes_to_select->getNodes().reserve(columns_to_select_size);

            NamesAndTypes projection_columns;
            projection_columns.reserve(columns_to_select_size);

            for (auto & column : columns_to_select)
            {
                column_nodes_to_select->getNodes().emplace_back(std::make_shared<ColumnNode>(column, static_pointer_cast<ITableExpressionNode>(in_second_argument)));
                projection_columns.emplace_back(column.name, column.type);
            }

            /// A table function whose storage exposes no ordinary columns (for example `cluster()` /
            /// `remote()` against a parameterized view, whose metadata carries no stored columns) would
            /// otherwise be rewritten into a subquery with an empty projection. `buildQueryToReadColumnsFromTableExpression`
            /// - the helper the `TableNode` right-hand side goes through - appends a single constant `1`
            /// column in that case to preserve the row count, so mirror it here. This keeps the rewritten
            /// subquery well-formed (a single-column set the executor can build) and, crucially, makes the
            /// analysis-time IN column-count check below see exactly the one-column shape the executor will,
            /// so `(1, 1) IN table_function(...)` is rejected with `NUMBER_OF_COLUMNS_DOESNT_MATCH` instead
            /// of diverging into `FunctionIn`'s empty-set fast path.
            if (column_nodes_to_select->getNodes().empty())
            {
                auto constant_data_type = make_intrusive<DataTypeUInt64>();
                column_nodes_to_select->getNodes().emplace_back(std::make_shared<ConstantNode>(1UL, constant_data_type));
                projection_columns.emplace_back("1", std::move(constant_data_type));
            }

            auto in_second_argument_query_node = std::make_shared<QueryNode>(Context::createCopy(scope.context));
            in_second_argument_query_node->setIsSubquery(true);
            in_second_argument_query_node->getProjectionNode() = std::move(column_nodes_to_select);
            in_second_argument_query_node->getJoinTreeNode() = std::move(in_second_argument);
            in_second_argument_query_node->resolveProjectionColumns(std::move(projection_columns));

            in_second_argument = std::move(in_second_argument_query_node);

            /// If the wrapped subquery's single column is an Array one dimension deeper than the left
            /// argument, interpret it as the set of the array's elements, exactly like an array
            /// subquery, an array literal, or an array-returning function on the right side of IN.
            flattenArraySubqueryOnRightOfIn(in_second_argument, in_first_argument, scope.context);
        }
        else
        {
            /// If the subquery's single column is an Array one dimension deeper than the left
            /// argument, flatten it with arrayJoin so its elements become the set elements.
            flattenArraySubqueryOnRightOfIn(in_second_argument, in_first_argument, scope.context);

            const bool is_not_in = isNegativeInFunctionName(function_name);
            const bool compare_nulls = inFunctionComparesNulls(function_name);
            auto & fn_args = function_node.getArguments().getNodes();

            /// A lambda on the left of IN has no result type until `getLambdaArgumentTypes` rejects it
            /// with a proper error further below, so none of the row-wise rewrites here may inspect it.
            const bool left_argument_is_lambda = in_first_argument->getNodeType() == QueryTreeNodeType::LAMBDA;

            bool expand_single_tuple_value = false;
            bool wrapped_column_rhs = false;

            /// If the second argument of IN is a bare column reference (e.g. from `IN (col)` where the
            /// parentheses were stripped by the parser), decide how to treat it by its type.
            if (auto * in_second_argument_column = in_second_argument->as<ColumnNode>())
            {
                if (!left_argument_is_lambda)
                {
                    /// An Array-typed column on the right of IN is the set of its elements, exactly like an
                    /// array literal or an array-returning function, so rewrite `x IN arr` to `has(arr, x)` -
                    /// but only when the array is exactly one dimension deeper than the left argument, so that
                    /// the element type of `has` matches the left argument (e.g. a scalar and `Array(scalar)`,
                    /// or `Array(T)` and `Array(Array(T))`). When the depths are equal (e.g. `Array(T) IN
                    /// Array(T)`), the column is a single set element and must be handled as `x = col` below.
                    /// Without this, the column would be wrapped in tuple() and treated as a single set element,
                    /// giving a wrong (always-false) result for stringifiable elements or an error otherwise.
                    const auto * rhs_array_type = typeid_cast<const DataTypeArray *>(in_second_argument_column->getColumnType().get());
                    if (rhs_array_type)
                    {
                        const auto & lhs_type = in_first_argument->getResultType();
                        const auto * lhs_array_type = typeid_cast<const DataTypeArray *>(lhs_type.get());
                        const size_t lhs_depth = lhs_array_type ? lhs_array_type->getNumberOfDimensions() : 0;

                        if (rhs_array_type->getNumberOfDimensions() == lhs_depth + 1)
                            return buildHasExpression(
                                node,
                                in_second_argument,
                                in_first_argument,
                                is_not_in,
                                compare_nulls,
                                arguments_projection_names,
                                parameters_projection_names,
                                scope);
                    }

                    const bool left_is_tuple = isTuple(removeNullable(in_first_argument->getResultType()));
                    const bool right_is_tuple = isTuple(removeNullable(in_second_argument_column->getColumnType()));
                    expand_single_tuple_value = !left_is_tuple && right_is_tuple;

                    /// A scalar column with a tuple LHS is a one-element set whose only execution
                    /// strategy is the direct row-wise comparison, like the scalar function RHS of
                    /// Case 3 below. Wrapping it in tuple() would send it through the tuple-set
                    /// rewrite, where the least supertype of the tuple LHS and a NULL column becomes
                    /// `Nullable(Tuple(...))` and fails, while the function-node analog
                    /// `(1, 2) IN (materialize(NULL))` returns 0. A string RHS is compared with the
                    /// text of the tuple, like in `(1, 2) IN (SELECT '(1,2)')`, where the set casts
                    /// the whole left value to its single `String` key.
                    if (left_is_tuple && !right_is_tuple)
                    {
                        auto proj = calculateFunctionProjectionName(node, parameters_projection_names, arguments_projection_names);
                        QueryTreeNodePtr left_argument = fn_args[0];
                        QueryTreeNodePtr right_argument = in_second_argument;
                        const auto & left_type = in_first_argument->getResultType();
                        const auto & right_type = in_second_argument_column->getColumnType();
                        if (isString(removeNullable(removeLowCardinality(right_type)))
                            && !tryGetLeastSupertype(DataTypes{left_type, right_type}))
                        {
                            DataTypePtr left_text_type = make_intrusive<DataTypeString>();
                            if (isNullableOrLowCardinalityNullable(left_type))
                                left_text_type = makeNullable(left_text_type);
                            left_argument = castNodeToType(left_argument, left_text_type, scope);
                            /// `IN` returns `UInt8`, not the `LowCardinality(UInt8)` of a comparison with a `LowCardinality` column.
                            if (right_type->lowCardinality())
                                right_argument = castNodeToType(right_argument, removeLowCardinality(right_type), scope);
                        }
                        node = buildScalarInComparison(left_argument, right_argument, is_not_in, compare_nulls);
                        resolveFunction(node, scope);
                        return ProjectionNames{proj};
                    }
                }

                /// Any other single column value is a one-element set; wrap it in tuple() so it can be
                /// handled by the tuple → has() rewrite below.
                wrapped_column_rhs = true;
                auto tuple_function = std::make_shared<FunctionNode>("tuple");
                tuple_function->getArguments().getNodes().push_back(std::move(in_second_argument));
                in_second_argument = std::move(tuple_function);
                resolveFunction(in_second_argument, scope);
            }

            /// If it's a function node like array(..) or tuple(..), consider rewriting them to 'has':
            if (auto * non_const_set_candidate = in_second_argument->as<FunctionNode>())
            {
                const auto & candidate_name = non_const_set_candidate->getFunctionName();

                /// the type of the second argument
                bool is_array_type = (candidate_name == "array") ||
                    (non_const_set_candidate->isResolved() && isArray(non_const_set_candidate->getResultType()));
                bool is_tuple_function = (candidate_name == "tuple");
                bool is_tuple_type = is_tuple_function ||
                    (non_const_set_candidate->isResolved() && isTuple(removeNullable(non_const_set_candidate->getResultType())));
                bool is_not_array_or_tuple_type = non_const_set_candidate->isResolved() &&
                    !isArray(non_const_set_candidate->getResultType()) &&
                    !isTuple(non_const_set_candidate->getResultType());
                if (!is_tuple_function
                    && is_tuple_type
                    && !left_argument_is_lambda
                    && !isTuple(removeNullable(in_first_argument->getResultType())))
                    expand_single_tuple_value = true;

                /// None of the rewrites below may run for a lambda on the left-hand side, because they all
                /// inspect its result type, which an unresolved lambda does not have. Fall through instead
                /// and let getLambdaArgumentTypes() reject the lambda with a proper error.

                /// Case 1: array(..) or any function returning Array type -> rewrite to has()
                if (is_array_type && !left_argument_is_lambda)
                    return buildHasExpression(
                        node,
                        fn_args[1],
                        fn_args[0],
                        is_not_in,
                        compare_nulls,
                        arguments_projection_names,
                        parameters_projection_names,
                        scope);

                /// Case 2: tuple(..) -> convert to array, then rewrite to has()
                if (is_tuple_type && !left_argument_is_lambda)
                {
                    QueryTreeNodes tuple_args;
                    if (is_tuple_function)
                    {
                        const auto & left_type = in_first_argument->getResultType();
                        const bool left_is_tuple = isTuple(removeNullable(left_type));
                        const auto & candidate_arguments = non_const_set_candidate->getArguments().getNodes();
                        const auto * nullable_left_type = typeid_cast<const DataTypeNullable *>(left_type.get());
                        const auto * nullable_left_tuple_type = nullable_left_type
                            ? typeid_cast<const DataTypeTuple *>(nullable_left_type->getNestedType().get())
                            : nullptr;
                        const bool rhs_tuple_all_null = nullable_left_tuple_type
                            && !wrapped_column_rhs
                            && !candidate_arguments.empty()
                            && std::all_of(candidate_arguments.begin(), candidate_arguments.end(),
                                [](const auto & arg) { return arg->getResultType()->onlyNull(); });
                        const bool tuple_function_is_set = wrapped_column_rhs
                            || !left_is_tuple
                            || rhs_tuple_all_null
                            || std::any_of(candidate_arguments.begin(), candidate_arguments.end(),
                                [](const auto & arg) { return isTuple(removeNullable(arg->getResultType())); });

                        if (tuple_function_is_set)
                        {
                            tuple_args = candidate_arguments;
                            /// An explicit all-`NULL` RHS tuple, such as `(NULL, NULL)`, is read as in the
                            /// constant `Set` path: as top-level `NULL` set elements and, when the key can
                            /// hold it, as the tuple value too (see `nullableTupleKeyCanHoldAllNullTuple`).
                            if (rhs_tuple_all_null && nullableTupleKeyCanHoldAllNullTuple(
                                    *nullable_left_tuple_type, candidate_arguments.size()))
                                tuple_args.push_back(fn_args[1]);
                        }
                        else
                            tuple_args = {fn_args[1]};
                    }
                    else
                        tuple_args = {fn_args[1]};
                    /// A left-hand side of type `Nullable(Nothing)`, such as `materialize(NULL)`,
                    /// is `NULL` in every row, so it follows the same rewrites as a literal `NULL`.
                    const bool left_is_null = isNullConstant(in_first_argument) || in_first_argument->getResultType()->onlyNull();

                    /// Preserve NULL result for NULL IN (tuple) when NULLs are not compared.
                    /// When NULLs are compared, fall through to the regular `has` rewrite
                    /// so tuple-valued RHS expressions are expanded before NULL matching.
                    if (left_is_null && !compare_nulls)
                    {
                        auto proj = calculateFunctionProjectionName(node, parameters_projection_names, arguments_projection_names);
                        node = std::make_shared<ConstantNode>(Field{},
                            make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt8>()));
                        return ProjectionNames{proj};
                    }

                    if (left_is_null && compare_nulls && std::any_of(tuple_args.begin(), tuple_args.end(), isNullConstant))
                    {
                        auto proj = calculateFunctionProjectionName(node, parameters_projection_names, arguments_projection_names);
                        node = std::make_shared<ConstantNode>(is_not_in ? Field{0u} : Field{1u}, make_intrusive<DataTypeUInt8>());
                        return ProjectionNames{proj};
                    }

                    /// The constant `Set` path decides `NULL IN (...)` under compare-nulls semantics
                    /// purely by `NULL` presence among the set elements, without requiring a common
                    /// element type. Mirror it row-wise as `or(isNull(e1), ..., isNull(en))` instead
                    /// of building an `array(...)` of the elements, which could fail with
                    /// `NO_COMMON_TYPE` for a heterogeneous RHS.
                    if (left_is_null && compare_nulls)
                    {
                        auto proj = calculateFunctionProjectionName(node, parameters_projection_names, arguments_projection_names);

                        QueryTreeNodes set_elements = getArrayElementsForInTupleArguments(tuple_args, in_first_argument, scope, expand_single_tuple_value);

                        if (set_elements.empty())
                        {
                            node = std::make_shared<ConstantNode>(is_not_in ? Field{1u} : Field{0u}, make_intrusive<DataTypeUInt8>());
                            return ProjectionNames{proj};
                        }

                        QueryTreeNodePtr null_presence;
                        for (auto & element : set_elements)
                        {
                            auto is_null_fn = std::make_shared<FunctionNode>("isNull");
                            is_null_fn->getArguments().getNodes().push_back(element);

                            if (null_presence)
                            {
                                auto or_fn = std::make_shared<FunctionNode>("or");
                                or_fn->getArguments().getNodes() = {std::move(null_presence), std::move(is_null_fn)};
                                null_presence = std::move(or_fn);
                            }
                            else
                            {
                                null_presence = std::move(is_null_fn);
                            }
                        }

                        if (is_not_in)
                        {
                            auto not_fn = std::make_shared<FunctionNode>("not");
                            not_fn->getArguments().getNodes().push_back(std::move(null_presence));
                            null_presence = std::move(not_fn);
                        }

                        node = std::move(null_presence);
                        resolveFunction(node, scope);
                        return ProjectionNames{proj};
                    }

                    /// convert tuple to array and rewrite to has()
                    QueryTreeNodePtr array_arg = convertTupleToArray(tuple_args, in_first_argument, scope, expand_single_tuple_value, compare_nulls);
                    return buildHasExpression(
                        node,
                        array_arg,
                        in_first_argument,
                        is_not_in,
                        compare_nulls,
                        arguments_projection_names,
                        parameters_projection_names,
                        scope);
                }

                /// Case 3: scalar-returning function -> rewrite to a row-wise comparison.
                if (is_not_array_or_tuple_type && !left_argument_is_lambda)
                {
                    auto proj = calculateFunctionProjectionName(node, parameters_projection_names, arguments_projection_names);

                    /// The comparison functions below need a common supertype of both sides. When none
                    /// exists, the RHS is still a one-element set, so mirror the cast-to-LHS-type
                    /// fallback of the tuple/array rewrite (a failed `CAST` to a `Nullable` target
                    /// produces `NULL`, like the constant `Set` path skipping unrepresentable
                    /// elements). The `Nullable` target is used when the RHS can be `NULL` or when
                    /// `NULL` values must not match - a property of the resolved function (`nullIn`
                    /// compares `NULL`s, `in` does not), not of the `transform_null_in` setting. A
                    /// tuple LHS keeps the direct comparison, matching the scalar rewrite of the
                    /// old analyzer. A pair of numbers without a lossless supertype, such as `Int64`
                    /// and `Float64`, keeps the direct comparison too: the comparison functions
                    /// compare numbers accurately, while a `CAST` of the RHS to the LHS type would
                    /// truncate the value (`CAST(-0.6 AS Int64)` is `0`) and break the `Set` contract
                    /// of the constant path.
                    QueryTreeNodePtr right_argument = fn_args[1];
                    const auto & left_type = in_first_argument->getResultType();
                    if (!left_type->onlyNull() && !isTuple(removeNullable(left_type)))
                    {
                        const auto & right_type = non_const_set_candidate->getResultType();
                        const bool is_number_comparison = isNumber(removeNullable(removeLowCardinality(left_type)))
                            && isNumber(removeNullable(removeLowCardinality(right_type)));
                        if (!is_number_comparison && !tryGetLeastSupertype(DataTypes{left_type, right_type}))
                        {
                            DataTypePtr cast_elements_to = left_type;
                            if ((isNullableOrLowCardinalityNullable(right_type) || !compare_nulls)
                                && !isNullableOrLowCardinalityNullable(left_type))
                                cast_elements_to = makeNullableOrLowCardinalityNullableSafe(removeSimpleAggregateFunction(left_type, right_type));
                            right_argument = castNodeToType(right_argument, cast_elements_to, scope);
                        }
                    }

                    node = buildScalarInComparison(fn_args[0], right_argument, is_not_in, compare_nulls);
                    resolveFunction(node, scope);
                    return ProjectionNames{proj};
                }
            }
        }

        validateInColumnsCountMatch(in_first_argument, in_second_argument);
    }

    /// Initialize function argument columns

    ColumnsWithTypeAndName argument_columns;
    DataTypes argument_types;
    bool all_arguments_constants = true;
    bool all_arguments_are_deterministic = true;
    std::vector<size_t> function_lambda_arguments_indexes;

    auto & function_arguments = function_node.getArguments().getNodes();
    size_t function_arguments_size = function_arguments.size();

    for (size_t function_argument_index = 0; function_argument_index < function_arguments_size; ++function_argument_index)
    {
        auto & function_argument = function_arguments[function_argument_index];

        ColumnWithTypeAndName argument_column;
        argument_column.name = arguments_projection_names[function_argument_index];

        /** If function argument is lambda, save lambda argument index and initialize argument type as DataTypeFunction
          * where function argument types are initialized with empty arrays of lambda arguments size.
          */
        const auto * lambda_node = function_argument->as<const LambdaNode>();
        if (lambda_node)
        {
            size_t lambda_arguments_size = lambda_node->getArguments().getNames().size();
            argument_column.type = make_intrusive<DataTypeFunction>(DataTypes(lambda_arguments_size, nullptr), nullptr);
            function_lambda_arguments_indexes.push_back(function_argument_index);
        }
        else if (is_special_function_in && function_argument_index == 1)
        {
            argument_column.type = make_intrusive<DataTypeSet>();
        }
        else
        {
            argument_column.type = function_argument->getResultType();
        }

        if (!argument_column.type)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Function '{}' argument is not resolved. In scope {}",
                function_name,
                scope.scope_node->formatASTForErrorMessage());

        bool argument_is_constant = false;
        bool argument_is_deterministic = true;
        const auto * constant_node = function_argument->as<ConstantNode>();
        if (constant_node)
        {
            /// A deferred right side of `IN` needs no column: it becomes a set, unless the call is folded with a constant left side.
            if (!(is_special_function_in && function_argument_index == 1 && !all_arguments_constants
                  && constant_node->tryGetDeferredValues()))
                argument_column.column = constant_node->getColumn();
            argument_column.type = constant_node->getResultType();
            argument_is_deterministic = constant_node->isDeterministic();
            argument_is_constant = true;
        }
        else if (auto scalar_column = tryGetScalarConstantColumn(function_argument, scope.context))
        {
            /// Allow constant folding through getScalar
            argument_column.column = std::move(scalar_column);
            argument_column.type = function_argument->getResultType();
            argument_is_constant = true;
        }

        all_arguments_constants &= argument_is_constant;
        all_arguments_are_deterministic &= argument_is_deterministic;

        argument_types.push_back(argument_column.type);
        argument_columns.emplace_back(std::move(argument_column));
    }

    /// Calculate function projection name
    ProjectionNames result_projection_names = { calculateFunctionProjectionName(node, parameters_projection_names, arguments_projection_names) };

    /** Try to resolve function as
      * 1. Lambda function in current scope. Example: WITH (x -> x + 1) AS lambda SELECT lambda(1);
      * 2. Lambda function from sql user defined functions.
      * 3. Special `untuple` function.
      * 4. Special `grouping` function.
      * 5. Window function.
      * 6. Ordinary function, see `tryGetOrdinaryFunction`.
      * 7. Aggregate function.
      *
      * TODO: Provide better error hints.
      */
    if (!function_node.isWindowCall())
    {
        bool inlines_sql_udf = false;
        bool inlines_sql_udf_by_name = false;
        bool is_sql_user_defined_function = false;
        if (!lambda_expression_untyped && user_defined_function)
        {
            /// Try to substitute user defined SQL expression
            lambda_expression_untyped = tryGetLambdaFromUserDefinedSQLFunctions(user_defined_function, scope.context);
            is_sql_user_defined_function = lambda_expression_untyped != nullptr;
            /// Only a call written in the query has an AST. A call without one is built during analysis from a function passed
            /// by name (a bare name in a higher-order function, an operand of `f | g`, `APPLY(f)`), which `CREATE` keeps as written.
            inlines_sql_udf_by_name = lambda_expression_untyped && !function_node.hasOriginalAST();
            inlines_sql_udf = lambda_expression_untyped && !inlines_sql_udf_by_name;
            for (auto * current_scope = &scope; inlines_sql_udf && current_scope; current_scope = current_scope->parent_scope)
                inlines_sql_udf = !current_scope->sql_udf_calls_not_substituted;
            for (auto * current_scope = &scope; inlines_sql_udf && current_scope; current_scope = current_scope->parent_scope)
                if (current_scope->inlined_call_arguments_projection_names)
                    current_scope->inlines_sql_udf = true;
        }

        /** If function is resolved as lambda.
          * Clone lambda before resolve.
          * Initialize lambda arguments as function arguments.
          * Resolve lambda and then replace function node with resolved lambda expression body.
          * Example: WITH (x -> x + 1) AS lambda SELECT lambda(value) FROM test_table;
          * Result: SELECT value + 1 FROM test_table;
          */
        if (lambda_expression_untyped)
        {
            auto * lambda_expression = lambda_expression_untyped->as<LambdaNode>();
            if (!lambda_expression)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Function identifier '{}' must be resolved as lambda. Actual: {}. In scope {}",
                    function_node.getFunctionName(),
                    lambda_expression_untyped->formatASTForErrorMessage(),
                    scope.scope_node->formatASTForErrorMessage());

            checkFunctionNodeHasEmptyNullsAction(function_node);

            if (!parameters.empty())
            {
                throw Exception(
                    ErrorCodes::FUNCTION_CANNOT_HAVE_PARAMETERS, "Function {} is not parametric", function_node.formatASTForErrorMessage());
            }

            auto lambda_expression_clone = lambda_expression_untyped->clone();

            IdentifierResolveScope & lambda_scope = createIdentifierResolveScope(lambda_expression_clone, &scope /*parent_scope*/);
            lambda_scope.inlined_call_arguments_projection_names = arguments_projection_names;
            lambda_scope.inlines_sql_udf = inlines_sql_udf;
            lambda_scope.sql_udf_calls_not_substituted = inlines_sql_udf_by_name;
            /// The body of a SQL function is stored SQL: read table names in it as written.
            if (is_sql_user_defined_function)
                lambda_scope.allow_compound_table_identifier_qualification = false;

            setExpressionArgumentResolver(
                lambda_scope, resolve_argument_before_aggregation, arguments_as_written, scope, allow_niladic_functions);

            ProjectionNames lambda_projection_names = resolveLambda(lambda_expression_untyped, lambda_expression_clone, function_arguments, lambda_scope);

            /// Stored view definitions keep `WITH` lambdas and SQL UDF names, and their columns depend on these names. SQL UDF
            /// calls are substituted at `CREATE`, so an inlined call that inlines a SQL UDF call may be renamed.
            if (lambda_scope.inlines_sql_udf)
                result_projection_names = { calculateInlinedCallProjectionName(node, arguments_projection_names, scope) };

            auto & resolved_lambda = lambda_expression_clone->as<LambdaNode &>();
            node = resolved_lambda.getExpression();

            if (node->getNodeType() == QueryTreeNodeType::LIST)
                result_projection_names = std::move(lambda_projection_names);

            return result_projection_names;
        }

        if (function_name == "untuple")
        {
            /// Special handling of `untuple` function

            if (function_arguments.size() != 1)
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "Function 'untuple' must have 1 argument. In scope {}",
                    scope.scope_node->formatASTForErrorMessage());

            checkFunctionNodeHasEmptyNullsAction(function_node);

            const auto & untuple_argument = function_arguments[0];
            /// Handle this special case first as `getResultType()` might return nullptr
            if (untuple_argument->as<LambdaNode>())
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function untuple can't have lambda-expressions as arguments");

            auto result_type = untuple_argument->getResultType();
            DataTypePtr result_type_without_nullable = removeNullable(result_type);
            const auto * tuple_data_type = typeid_cast<const DataTypeTuple *>(result_type_without_nullable.get());
            if (!tuple_data_type)
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "Function 'untuple' argument must have compound type. Actual type {}. In scope {}",
                    result_type->getName(),
                    scope.scope_node->formatASTForErrorMessage());

            const auto & element_names = tuple_data_type->getElementNames();

            auto result_list = std::make_shared<ListNode>();
            result_list->getNodes().reserve(element_names.size());

            for (const auto & element_name : element_names)
            {
                auto tuple_element_function = std::make_shared<FunctionNode>("tupleElement");
                tuple_element_function->getArguments().getNodes().push_back(untuple_argument);
                tuple_element_function->getArguments().getNodes().push_back(std::make_shared<ConstantNode>(element_name));

                QueryTreeNodePtr function_query_node = tuple_element_function;
                resolveFunction(function_query_node, scope);

                result_list->getNodes().push_back(std::move(function_query_node));
            }

            const auto & untuple_argument_projection_name = arguments_projection_names.at(0);
            result_projection_names.clear();

            /// When `untuple` is the body of an inlined lambda (SQL UDF), the alias of the call it replaces applies to it
            /// and takes priority over an alias inside the body, as in the old analyzer. The call is the top of the parent
            /// scope's expression stack; nested calls are walked the same way, so the outermost alias wins.
            /// Without an alias, the outermost call of the contiguous chain of inlined calls is used instead if it inlines
            /// a SQL UDF call, which no stored view definition has.
            String untuple_alias = node->getAlias();
            QueryTreeNodePtr outermost_inlined_call;
            const IdentifierResolveScope * outermost_inlined_call_scope = nullptr;
            bool through_inlined_calls = true;
            const auto * current_scope = &scope;
            const auto * current_node = node.get();
            while (current_scope->parent_scope)
            {
                const auto * lambda_scope_node = current_scope->scope_node->as<LambdaNode>();
                if (!lambda_scope_node || lambda_scope_node->getExpression().get() != current_node)
                    break;

                const auto & parent_expressions_stack = current_scope->parent_scope->expressions_in_resolve_process_stack;
                if (parent_expressions_stack.empty())
                    break;

                /// Only a call is inlined; the lambda of an `APPLY` transformer sits under the matcher it expands.
                const auto & call_node = parent_expressions_stack.getTop();
                if (call_node->getNodeType() != QueryTreeNodeType::FUNCTION)
                    break;

                if (call_node->hasAlias())
                    untuple_alias = call_node->getAlias();
                through_inlined_calls = through_inlined_calls && current_scope->inlined_call_arguments_projection_names.has_value();
                if (through_inlined_calls)
                {
                    outermost_inlined_call = call_node;
                    outermost_inlined_call_scope = current_scope;
                }
                current_node = call_node.get();
                current_scope = current_scope->parent_scope;
            }

            if (untuple_alias.empty() && outermost_inlined_call_scope && outermost_inlined_call_scope->inlines_sql_udf)
                untuple_alias = calculateInlinedCallProjectionName(
                    outermost_inlined_call,
                    *outermost_inlined_call_scope->inlined_call_arguments_projection_names,
                    *outermost_inlined_call_scope->parent_scope);

            for (const auto & element_name : element_names)
            {
                if (!untuple_alias.empty())
                    result_projection_names.push_back(untuple_alias + '.' + element_name);
                else
                    result_projection_names.push_back(fmt::format("tupleElement({}, '{}')", untuple_argument_projection_name, element_name));
            }

            node = std::move(result_list);
            return result_projection_names;
        }
        if (function_name == "grouping")
        {
            /// It is responsibility of planner to perform additional handling of grouping function
            if (function_arguments_size == 0)
                throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION, "Function GROUPING expects at least one argument");
            if (function_arguments_size > 64)
                throw Exception(
                    ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION,
                    "Function GROUPING can have up to 64 arguments, but {} provided",
                    function_arguments_size);
            checkFunctionNodeHasEmptyNullsAction(function_node);

            bool force_grouping_standard_compatibility = scope.context->getSettingsRef()[Setting::force_grouping_standard_compatibility];
            auto grouping_function = std::make_shared<FunctionGrouping>(force_grouping_standard_compatibility);
            auto grouping_function_adaptor = std::make_shared<FunctionToOverloadResolverAdaptor>(std::move(grouping_function));
            function_node.resolveAsFunction(grouping_function_adaptor->build(argument_columns));

            return result_projection_names;
        }
    }

    if (function_node.isWindowCall())
    {
        const auto & window_function_factory = WindowFunctionFactory::instance();
        const auto & aggregate_function_factory = AggregateFunctionFactory::instance();
        const bool is_window_function = window_function_factory.isWindowFunctionName(function_name);
        const bool is_aggregate_function = aggregate_function_factory.isAggregateFunctionName(function_name);

        if (!is_window_function && !is_aggregate_function)
        {
            VectorWithMemoryTracking<String> possible_function_names;
            possible_function_names.append_range(window_function_factory.getAllRegisteredNames());
            possible_function_names.append_range(aggregate_function_factory.getAllRegisteredNames());

            auto hints = NamePrompter<2>::getHints(function_name, possible_function_names);

            throw Exception(ErrorCodes::UNKNOWN_FUNCTION,
                "Window function or aggregate function with name {} does not exist{}. In scope {}",
                backQuote(function_name),
                getHintsErrorMessageSuffix(hints),
                scope.scope_node->formatASTForErrorMessage());
        }

        if (!function_lambda_arguments_indexes.empty())
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Window function '{}' does not support lambda arguments",
                function_name);

        auto action = function_node_ptr->getNullsAction();

        if (is_window_function)
        {
            argument_types = window_function_factory.bindArgumentTypes(function_name, std::move(argument_types), scope.context->getSettingsRef());
            for (size_t i = 0; i < function_arguments.size(); ++i)
                if (!function_arguments[i]->getResultType()->equals(*argument_types[i]))
                    function_arguments[i] = createCastFunction(function_arguments[i], argument_types[i], scope.context);

            function_node.resolveAsWindowFunction(window_function_factory.get(function_name, action, argument_types, parameters));
        }
        else
        {
            std::string aggregate_function_name = rewriteAggregateFunctionNameIfNeeded(function_name, action, argument_types, parameters, scope.context);

            AggregateFunctionProperties properties;
            auto aggregate_function = aggregate_function_factory.get(aggregate_function_name, action, argument_types, parameters, properties);
            /// Stored definitions (projections) were checked when defined, see `Context::shouldCheckAggregateFunctionsAgainstSettings`.
            if (scope.context->shouldCheckAggregateFunctionsAgainstSettings())
                aggregate_function->checkAllowedBySettings(scope.context->getSettingsRef());
            function_node.resolveAsAggregateFunction(std::move(aggregate_function));
        }

        bool window_node_is_identifier = function_node.getWindowNode()->getNodeType() == QueryTreeNodeType::IDENTIFIER;
        ProjectionName window_projection_name = resolveWindow(function_node.getWindowNode(), scope);

        if (window_node_is_identifier)
            result_projection_names[0] += " OVER " + window_projection_name;
        else
            result_projection_names[0] += " OVER (" + window_projection_name + ')';

        return result_projection_names;
    }

    FunctionOverloadResolverPtr function = tryGetOrdinaryFunction(function_name, scope.context, parameters);

    FunctionBasePtr * function_base_cache = nullptr;
    std::optional<std::pair<IQueryTreeNode::Hash, bool>> function_cache_key;

    if (function)
    {
        /// This is a hack to allow a query like `select randConstant(), randConstant(), randConstant()`.
        /// A non-deterministic function like `randConstant` returns a different value on every `build`,
        /// so syntactically-identical calls must share the same built `FunctionBase` to fold to the same
        /// constant. We deduplicate by tree hash to achieve that.
        ///
        /// Deterministic functions never need this (same arguments always produce the same result), and
        /// `getTreeHash` walks the whole argument subtree, dominating analysis of deeply nested expressions.
        /// So the hash and the cache are computed only for non-deterministic functions.
        ///
        /// The cache is global across the whole query, so only a function that is stable inside a query
        /// may be shared. A function that is not deterministic in the scope of a query (`getSetting`,
        /// `getSettingOrDefault`, `blockNumber`, `rowNumberInAllBlocks`, ...) must NOT be shared: its
        /// result depends on the scope it is evaluated in - e.g. `SETTINGS` can change what `getSetting`
        /// returns for every scope - and a stateful function keeps counting inside the single instance
        /// the cache hands out.
        ///
        /// The hash ignores aliases. An alias renames an expression and never changes the value the
        /// `FunctionBase` captures, so `randConstant() AS x, randConstant() AS y` must share what
        /// `randConstant(), randConstant()` shares. What separates two calls is their arguments, which
        /// the hash still covers: `randConstant(1)` and `randConstant(2)` keep their own values, and that
        /// is the documented way to ask for two different constants in one query.
        ///
        /// Server-constant functions (`hostName`, `tcpPort`, `serverUUID`, ...) capture
        /// `context->isDistributed()` when they are built, and it decides whether they are folded to a
        /// constant (see `FunctionConstantBase::isSuitableForConstantFolding`). A sub-SELECT over
        /// `clusterAllReplicas` and the outer query disagree on it, so a base shared between them makes
        /// the shard query and the local plan disagree on the header. Hence for them the flag is a part
        /// of the key. Other functions (`randConstant`, `now64`, ...) do not depend on it and must keep
        /// a single value for the whole query, so they are shared regardless of the flag.
        if (!function->isDeterministic() && !function->isStateful()
            && function->isDeterministicInScopeOfQuery())
        {
            bool distributed = function->isServerConstant() && scope.context->isDistributed();
            function_cache_key.emplace(function_node_ptr->getTreeHash({ .compare_aliases = false }), distributed);
            function_base_cache = &functions_cache[*function_cache_key];
        }

        checkFunctionNodeHasEmptyNullsAction(function_node);
        function = bindStreamColumnAccessor(function, scope);
    }
    else
    {
        if (WindowFunctionFactory::instance().isWindowFunctionName(function_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} is a window function and requires an OVER clause", function_name);

        if (!AggregateFunctionFactory::instance().isAggregateFunctionName(function_name))
        {
            auto possible_function_names = TypoCorrection::collectFunctionNames(scope.context);

            for (auto & [name, lambda_node] : scope.aliases.alias_name_to_lambda_node)
            {
                if (lambda_node->getNodeType() == QueryTreeNodeType::LAMBDA)
                    possible_function_names.push_back(name);
            }

            auto hints = NamePrompter<2>::getHints(function_name, possible_function_names);

            throw Exception(ErrorCodes::UNKNOWN_FUNCTION,
                "Function with name {} does not exist{}. In scope {}",
                backQuote(function_name),
                getHintsErrorMessageSuffix(hints),
                scope.scope_node->formatASTForErrorMessage());
        }

        if (!function_lambda_arguments_indexes.empty())
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Aggregate function {} does not support lambda arguments",
                backQuote(function_name));

        auto action = function_node_ptr->getNullsAction();
        std::string aggregate_function_name
            = rewriteAggregateFunctionNameIfNeeded(function_name, action, argument_types, parameters, scope.context);

        AggregateFunctionProperties properties;
        auto aggregate_function
            = AggregateFunctionFactory::instance().get(aggregate_function_name, action, argument_types, parameters, properties);
        /// Stored definitions (projections) were checked when defined, see `Context::shouldCheckAggregateFunctionsAgainstSettings`.
        if (scope.context->shouldCheckAggregateFunctionsAgainstSettings())
            aggregate_function->checkAllowedBySettings(scope.context->getSettingsRef());

        function_node.resolveAsAggregateFunction(std::move(aggregate_function));

        return result_projection_names;
    }

    /** For lambda arguments we need to initialize lambda argument types DataTypeFunction using `getLambdaArgumentTypes` function.
      * Then each lambda arguments are initialized with columns, where column source is lambda.
      * This information is important for later steps of query processing.
      * Example: SELECT arrayMap(x -> x + 1, [1, 2, 3]).
      * lambda node x -> x + 1 identifier x is resolved as column where source is lambda node.
      */
    bool has_lambda_arguments = !function_lambda_arguments_indexes.empty();
    if (has_lambda_arguments)
    {
        function->getLambdaArgumentTypes(argument_types);

        /** Validate every lambda argument BEFORE resolving any lambda body. getLambdaArgumentTypes
          * only fills in the placeholder argument types for positions that actually expect a lambda;
          * where it does not (e.g. arrayFold's accumulator: arrayFold(lambda, arr, another_lambda)),
          * the placeholder DataTypeFunction keeps null argument types. Those nulls must be rejected up
          * front: a later lambda that stays unresolved can be copied into an earlier lambda's argument
          * type, so resolving the earlier lambda's body first would take the non-lambda path and
          * dereference the null return type (FunctionArrayMapped::getReturnTypeImpl).
          */
        for (auto & function_lambda_argument_index : function_lambda_arguments_indexes)
        {
            const auto * function_data_type = typeid_cast<const DataTypeFunction *>(argument_types[function_lambda_argument_index].get());
            if (!function_data_type)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Function '{}' expected function data type for lambda argument with index {}. Actual: {}. In scope {}",
                    function_name,
                    function_lambda_argument_index,
                    argument_types[function_lambda_argument_index]->getName(),
                    scope.scope_node->formatASTForErrorMessage());

            for (const auto & lambda_argument_type : function_data_type->getArgumentTypes())
                if (!lambda_argument_type)
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function '{}' does not expect a lambda expression as argument {}. In scope {}",
                        function_name,
                        function_lambda_argument_index + 1,
                        scope.scope_node->formatASTForErrorMessage());
        }

        ProjectionNames lambda_projection_names;
        for (auto & function_lambda_argument_index : function_lambda_arguments_indexes)
        {
            auto & lambda_argument = function_arguments[function_lambda_argument_index];
            auto lambda_to_resolve = lambda_argument->clone();
            auto & lambda_to_resolve_typed = lambda_to_resolve->as<LambdaNode &>();
            validateLambdaArgumentNames(lambda_to_resolve_typed, scope);

            const auto & lambda_argument_names = lambda_to_resolve_typed.getArguments().getNames();
            size_t lambda_arguments_size = lambda_argument_names.size();

            const auto * function_data_type = typeid_cast<const DataTypeFunction *>(argument_types[function_lambda_argument_index].get());
            if (!function_data_type)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Function '{}' expected function data type for lambda argument with index {}. Actual: {}. In scope {}",
                    function_name,
                    function_lambda_argument_index,
                    argument_types[function_lambda_argument_index]->getName(),
                    scope.scope_node->formatASTForErrorMessage());

            const auto & function_data_type_argument_types = function_data_type->getArgumentTypes();
            size_t function_data_type_arguments_size = function_data_type_argument_types.size();
            if (function_data_type_arguments_size != lambda_arguments_size)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Function '{}"
                                "' function data type for lambda argument with index {} arguments size mismatch. "
                                "Actual: {}. Expected {}. In scope {}",
                                function_name,
                                function_data_type_arguments_size,
                                lambda_arguments_size,
                                argument_types[function_lambda_argument_index]->getName(),
                                scope.scope_node->formatASTForErrorMessage());

            /** Check that getLambdaArgumentTypes actually resolved the types for this lambda.
              * If the argument types are still null, the function did not expect a lambda at this position.
              * This can happen when a lambda is passed where a concrete value is expected,
              * e.g. arrayFold(lambda, array, another_lambda_instead_of_initial_value).
              */
            for (size_t i = 0; i < function_data_type_arguments_size; ++i)
            {
                if (!function_data_type_argument_types[i])
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function '{}' does not expect a lambda expression as argument {}. In scope {}",
                        function_name,
                        function_lambda_argument_index + 1,
                        scope.scope_node->formatASTForErrorMessage());
            }

            QueryTreeNodes lambda_arguments;
            lambda_arguments.reserve(lambda_arguments_size);

            IdentifierResolveScope & lambda_scope = createIdentifierResolveScope(lambda_to_resolve, &scope /*parent_scope*/);
            for (size_t i = 0; i < lambda_arguments_size; ++i)
            {
                const auto & argument_type = function_data_type_argument_types[i];
                auto column_name_and_type = NameAndTypePair{lambda_argument_names[i], argument_type};
                lambda_arguments.push_back(std::make_shared<ColumnNode>(std::move(column_name_and_type), lambda_to_resolve_typed.getArgumentsTyped()));
            }

            /// Record the resolved argument types on the lambda arguments node so the planner
            /// can reconstruct (name, type) pairs without the per-argument column list.
            lambda_to_resolve_typed.getArguments().resolve(function_data_type_argument_types);

            lambda_projection_names = resolveLambda(lambda_argument, lambda_to_resolve, lambda_arguments, lambda_scope);

            if (auto * lambda_list_node_result = lambda_to_resolve_typed.getExpression()->as<ListNode>())
            {
                size_t lambda_list_node_result_nodes_size = lambda_list_node_result->getNodes().size();

                if (lambda_list_node_result_nodes_size != 1)
                    throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                        "Lambda as function argument resolved as list node with size {}. Expected 1. In scope {}",
                        lambda_list_node_result_nodes_size,
                        lambda_to_resolve->formatASTForErrorMessage());

                lambda_to_resolve_typed.getExpression() = lambda_list_node_result->getNodes().front();
            }

            if (arguments_projection_names.at(function_lambda_argument_index) == PROJECTION_NAME_PLACEHOLDER)
            {
                size_t lambda_projection_names_size =lambda_projection_names.size();
                if (lambda_projection_names_size != 1)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Lambda argument inside function expected to have 1 projection name. Actual: {}",
                        lambda_projection_names_size);

                WriteBufferFromOwnString lambda_argument_projection_name_buffer;
                lambda_argument_projection_name_buffer << "lambda(";
                lambda_argument_projection_name_buffer << "tuple(";

                size_t lambda_argument_names_size = lambda_argument_names.size();

                for (size_t i = 0; i < lambda_argument_names_size; ++i)
                {
                    const auto & lambda_argument_name = lambda_argument_names[i];
                    lambda_argument_projection_name_buffer << lambda_argument_name;

                    if (i + 1 != lambda_argument_names_size)
                        lambda_argument_projection_name_buffer << ", ";
                }

                lambda_argument_projection_name_buffer << "), ";
                lambda_argument_projection_name_buffer << lambda_projection_names[0];
                lambda_argument_projection_name_buffer << ")";

                lambda_projection_names.clear();

                arguments_projection_names[function_lambda_argument_index] = lambda_argument_projection_name_buffer.str();
            }

            auto lambda_resolved_type = make_intrusive<DataTypeFunction>(function_data_type_argument_types, lambda_to_resolve_typed.getExpression()->getResultType());
            lambda_to_resolve_typed.resolve(lambda_resolved_type);

            argument_types[function_lambda_argument_index] = lambda_resolved_type;
            argument_columns[function_lambda_argument_index].type = lambda_resolved_type;
            function_arguments[function_lambda_argument_index] = std::move(lambda_to_resolve);
        }

        /// Recalculate function projection name after lambda resolution
        result_projection_names = { calculateFunctionProjectionName(node, parameters_projection_names, arguments_projection_names) };
    }

    /** Create SET column for special function IN to allow constant folding
      * if left and right arguments are constants.
      *
      * Example: SELECT * FROM test_table LIMIT 1 IN 1;
      */
    if (is_special_function_in)
    {
        const auto * first_argument_constant_node = function_arguments[0]->as<ConstantNode>();
        const auto * second_argument_constant_node = function_arguments[1]->as<ConstantNode>();

        if (first_argument_constant_node && second_argument_constant_node)
        {
            const auto & first_argument_constant_type = first_argument_constant_node->getResultType();
            const auto & second_argument_constant_column = second_argument_constant_node->getColumn();
            const auto & second_argument_constant_type = second_argument_constant_node->getResultType();

            const auto & settings = scope.context->getSettingsRef();

            auto result_block = getSetElementsForConstantValue(
                first_argument_constant_type, second_argument_constant_column, second_argument_constant_type,
                GetSetElementParams{
                    .transform_null_in = settings[Setting::transform_null_in],
                    .forbid_unknown_enum_values = settings[Setting::validate_enum_literals_in_operators],
                });


            SizeLimits size_limits_for_set = {settings[Setting::max_rows_in_set], settings[Setting::max_bytes_in_set], settings[Setting::set_overflow_mode]};

            auto hash = function_arguments[1]->getTreeHash({ .ignore_cte = true });
            auto ast = function_arguments[1]->toAST();
            auto future_set = std::make_shared<FutureSetFromTuple>(hash, std::move(ast), std::move(result_block), settings[Setting::transform_null_in], size_limits_for_set);

            /// Create constant set column for constant folding

            auto column_set = ColumnSet::create(1, std::move(future_set));
            argument_columns[1].column = ColumnConst::create(std::move(column_set), 1);
        }

        argument_columns[1].type = make_intrusive<DataTypeSet>();
    }

    ConstantNodePtr constant_node;

    try
    {
        FunctionBasePtr function_base;
        /** Do not use cache for functions with lambda arguments.
          * The cache key (tree hash) is computed before lambdas are resolved,
          * so the same AST structure with different resolved lambda types
          * would incorrectly share the cached function base.
          */
        if (function_base_cache && !has_lambda_arguments)
        {
            auto & cached_function = *function_base_cache;
            if (!cached_function)
                cached_function = function->build(argument_columns);
            else
            {
                /// The cache is shared by all scopes of the query, but the access rights depend on the settings
                /// of the scope (for example, `allow_introspection_functions` in the `SETTINGS` of a subquery).
                /// `build` checks them, so check them also when the cached function is reused.
                function->checkAccessOnBuild();
                function->checkArgumentsAccessOnBuild(argument_columns);
            }

            function_base = cached_function;
        }
        else
            function_base = function->build(argument_columns);

        /// Disable constant folding for ASOF JOIN ON expressions.
        /// In ASOF JOIN, comparison functions like >= or <= are not evaluated normally.
        /// They instead indicate which columns should be used for finding the closest matching rows.
        /// Even though whole expression is constant, code handling ASOF JOIN may expect presence of comparison function,
        /// and consider query as malformed if we replace it to constant.
        bool allow_constant_folding = !scope.isResolvingAsofJoinExpression();

        /** If function is suitable for constant folding try to convert it to constant.
          * Example: SELECT plus(1, 1);
          * Result: SELECT 2;
          */
        if (allow_constant_folding && function_base->isSuitableForConstantFolding())
        {
            auto result_type = function_base->getResultType();
            auto executable_function = function_base->prepare(argument_columns);

            ColumnPtr column;

            if (all_arguments_constants)
            {
                size_t num_rows = 1;
                if (!argument_columns.empty())
                    num_rows = argument_columns.front().column->size();
                column = executable_function->execute(argument_columns, result_type, num_rows, true);

                /// All constant (literal) columns in block are added with size 1.
                /// But if there was no columns in block before executing a function, the result has size 0.
                /// Change the size to 1.
                if (column && column->empty() && isColumnConst(*column))
                    column = column->cloneResized(1);
            }
            else
            {
                column = function_base->getConstantResultForNonConstArguments(argument_columns, result_type);
            }

            if (column && !columnMatchesType(*column, *result_type))
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Unexpected return type from {}. Expected {}. Got {}",
                    function->getName(),
                    result_type->getName(),
                    column->getName());

            const bool is_deterministic = all_arguments_are_deterministic && function->isDeterministic();

            /** Do not perform constant folding if there are aggregate or arrayJoin functions inside function.
              * Example: SELECT toTypeName(sum(number)) FROM numbers(10);
              */
            const auto * column_const = column ? typeid_cast<const ColumnConst *>(column.get()) : nullptr;
            if (column_const && !column_const->getDataColumn().isDummy() &&
                !hasAggregateFunctionNodes(node) && !hasFunctionNode(node, "arrayJoin") &&
                /// Sanity check: do not convert large columns to constants
                column->byteSize() < 1_MiB)
            {
                ColumnConstPtr value = column_const->getPtr();
                /// Null unless automatic parallel replicas consider the query.
                if (const auto & folded_constants = scope.context->getQueryFoldedConstantsCache())
                {
                    /// A call shared within an analysis (see `functions_cache`) is shared with the analysis of the
                    /// plan with parallel replicas as well, by its value: each analysis builds its own function.
                    if (function_cache_key && !has_lambda_arguments)
                        value = folded_constants->shareValue(*function_cache_key, std::move(value));

                    /// The call itself is the expression: the plan has only the outermost constant of
                    /// `now() - INTERVAL 1 DAY`, and its arguments are resolved to values by now.
                    const auto has_source = [&](const auto & argument) { return argument.column && folded_constants->tryGetSource(*argument.column); };
                    if (node->hasOriginalAST() && (!is_deterministic || std::ranges::any_of(argument_columns, has_source)))
                        folded_constants->recordSource(*value, *node->getOriginalAST(), *node);
                }

                /// Replace function node with result constant node
                constant_node = std::make_shared<ConstantNode>(ConstantValue{ std::move(value), std::move(result_type) }, node, is_deterministic);
            }
        }

        function_node.resolveAsFunction(std::move(function_base));
    }
    catch (Exception & e)
    {
        e.addMessage("In scope {}", scope.scope_node->formatASTForErrorMessage());
        throw;
    }

    if (constant_node)
        node = std::move(constant_node);

    /// A resolved FunctionNode must produce exactly one projection name. Surface any violation here
    /// instead of letting it cascade into a generic LOGICAL_ERROR in the expression-list resolver.
    chassert(result_projection_names.size() == 1);

    return result_projection_names;
}
}
