#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ColumnTransformers.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/inlineMaterializedCTEIfNeeded.h>
#include <Analyzer/moveNonAggregateHavingConjunctsToWhere.h>
#include <Interpreters/MaterializedCTE.h>
#include <Analyzer/InterpolateNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/MatcherNode.h>
#include <Analyzer/Passes/IfConstantConditionPass.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/RecursiveCTE.h>
#include <Analyzer/SetUtils.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/StreamColumnsUtils.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/traverseQueryTree.h>
#include <Analyzer/ValidationUtils.h>
#include <Analyzer/WindowFunctionsUtils.h>
#include <Analyzer/WindowNode.h>

#include <Analyzer/Resolve/CaseInsensitiveResolution.h>
#include <Analyzer/Resolve/CorrelatedColumnsCollector.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Analyzer/Resolve/IdentifierResolver.h>
#include <Analyzer/Resolve/IdentifierResolveScope.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/Resolve/QueryExpressionsAliasVisitor.h>
#include <Analyzer/Resolve/ReplaceColumnsVisitor.h>
#include <Analyzer/Resolve/TableExpressionsAliasVisitor.h>
#include <Analyzer/Resolve/TableFunctionsWithClusterAlternativesVisitor.h>
#include <Analyzer/Resolve/TypoCorrection.h>

#include <Common/CurrentMemoryTracker.h>
#include <Common/FieldVisitorToString.h>
#include <Common/logger_useful.h>
#include <Common/NamePrompter.h>
#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/iota.h>

#include <Core/Settings.h>
#include <Core/Streaming/Time/PaneGrid.h>
#include <Core/Streaming/StreamColumns.h>

#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>

#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/validateGroupByKeyType.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>

#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Formats/FormatFactory.h>
#include <Columns/IColumn.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/Streaming/Utils.h>
#include <Interpreters/convertColumnToType.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Storages/IStorage.h>
#include <Storages/StorageDummy.h>
#include <Storages/StorageMerge.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageView.h>
#include <Storages/ColumnsDescription.h>

#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Storages/getEffectiveRowPolicyFilter.h>

#include <base/scope_guard.h>
#include <base/Decimal_fwd.h>
#include <base/types.h>
#include <base/sanitizer_defs.h>

#include <boost/algorithm/string/predicate.hpp>
#include <map>
#include <memory>
#include <ranges>
#include <set>

namespace DB
{
namespace Setting
{
    extern const SettingsBool aggregate_functions_null_for_empty;
    extern const SettingsBool implicit_merge_of_aggregate_function_states;
    extern const SettingsBool analyzer_compatibility_allow_non_aggregate_in_having;
    extern const SettingsBool analyzer_compatibility_prefer_alias_over_subcolumn;
    extern const SettingsBool analyzer_compatibility_allow_cte_redefinition;
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsBool enable_streaming_queries;
    extern const SettingsBool group_by_unwrap_nested_tuples;
    extern const SettingsBool analyzer_compatibility_join_using_top_level_identifier;
    extern const SettingsBool analyzer_compatibility_multiple_joins_qualify_column_names;
    extern const SettingsBool analyzer_inline_views;
    extern const SettingsBool asterisk_include_alias_columns;
    extern const SettingsBool asterisk_include_materialized_columns;
    extern const SettingsBool asterisk_include_virtual_columns;
    extern const SettingsString count_distinct_implementation;
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsBool enable_materialized_cte;
    extern const SettingsBool enable_scopes_for_with_statement;
    extern const SettingsBool enable_order_by_all;
    extern const SettingsBool enable_positional_arguments;
    extern const SettingsBool joined_subquery_requires_alias;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsUInt64 max_subquery_depth;
    extern const SettingsBool optimize_redundant_distinct_in_aggregate_functions;
    extern const SettingsUInt64 recursive_cte_max_steps_in_type_inference;
    extern const SettingsBool prefer_column_name_to_alias;
    extern const SettingsBool rewrite_count_distinct_if_with_count_distinct_implementation;
    extern const SettingsBool single_join_prefer_left_table;
    extern const SettingsUInt64 use_structure_from_insertion_table_in_table_functions;
    extern const SettingsBool allow_suspicious_types_in_group_by;
    extern const SettingsBool allow_suspicious_types_in_order_by;
    extern const SettingsBool validate_group_by_all_key_types;
    extern const SettingsBool allow_correlated_subqueries;
    extern const SettingsBool enable_lateral_join;
    extern const SettingsString implicit_table_at_top_level;
    extern const SettingsBool parallel_replicas_for_cluster_engines;
    extern const SettingsBool enable_identifier_resolve_cache;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
}


namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int UNKNOWN_FUNCTION;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int MULTIPLE_EXPRESSIONS_FOR_ALIAS;
    extern const int TYPE_MISMATCH;
    extern const int INVALID_WITH_FILL_EXPRESSION;
    extern const int INVALID_LIMIT_EXPRESSION;
    extern const int EMPTY_LIST_OF_COLUMNS_QUERIED;
    extern const int TOO_DEEP_SUBQUERIES;
    extern const int ILLEGAL_FINAL;
    extern const int ILLEGAL_STREAM;
    extern const int SAMPLING_NOT_SUPPORTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int NO_COMMON_TYPE;
    extern const int NOT_IMPLEMENTED;
    extern const int ALIAS_REQUIRED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int UNKNOWN_TABLE;
    extern const int ILLEGAL_COLUMN;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int UNEXPECTED_EXPRESSION;
    extern const int SYNTAX_ERROR;
}

namespace
{

/// Whether `IColumn::compareAt` establishes equality for every value of the type. `isComparableForEquality`
/// alone is not enough: `Variant` reports itself comparable regardless of its variants, also when it is
/// nested in a container type, and `Dynamic` and `JSON` hold values of types that are only known at run
/// time, aggregate function states included. Walk the declared type tree and reject those.
bool canCompareValuesForEquality(const DataTypePtr & type)
{
    return !anyInTypeTree(*type, [](const IDataType & nested_type)
    {
        WhichDataType which(nested_type);
        return which.isDynamic() || which.isObject() || !nested_type.isComparableForEquality();
    });
}

/// A `MATERIALIZED` CTE is materialized once, so its body cannot be correlated.
/// Must run for every reference: clones of one body can resolve differently.
void checkMaterializedCTESubqueryIsNotCorrelated(
    const QueryTreeNodePtr & subquery,
    const std::string & cte_name,
    const QueryTreeNodePtr & scope_node)
{
    const bool is_correlated = subquery->as<QueryNode>()
        ? subquery->as<QueryNode>()->isCorrelated()
        : subquery->as<UnionNode>()->isCorrelated();
    if (is_correlated)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Materialized CTE '{}' cannot be correlated. In scope {}",
            cte_name,
            scope_node->formatASTForErrorMessage());
}

/// Whether `resolveQuery` disabled `parallel_replicas_for_cluster_engines` for the query of `scope` or an enclosing query.
bool isClusterVariantDisabledForQuery(const IdentifierResolveScope & scope)
{
    const IdentifierResolveScope * scope_to_check = scope.getNearestQueryScope();
    while (scope_to_check)
    {
        const auto & query_context = scope_to_check->scope_node->as<QueryNode &>().getMutableContext();
        if (!query_context->getSettingsRef()[Setting::parallel_replicas_for_cluster_engines])
            return true;
        scope_to_check = scope_to_check->parent_scope ? scope_to_check->parent_scope->getNearestQueryScope() : nullptr;
    }
    return false;
}

/// A named `APPLY (x -> untuple(x), 'prefix')` resolves to a list of `tupleElement(arg, name)`
/// calls (see `untuple` handling in resolveFunction). Recognize that shape so the matcher can
/// expand it into one prefixed projection column per element, matching the legacy analyzer.
bool isUntupleExpansion(const QueryTreeNodes & nodes)
{
    for (const auto & element : nodes)
    {
        const auto * function = element->as<FunctionNode>();
        if (!function || function->getFunctionName() != "tupleElement")
            return false;

        const auto & arguments = function->getArguments().getNodes();
        if (arguments.size() != 2 || !arguments[1]->as<ConstantNode>())
            return false;
    }
    return !nodes.empty();
}

/// The tuple field name a `tupleElement(arg, name)` node projects. The legacy path names an
/// untupled element `<prefix><column>.<field>` (`f_a.1`, `f_a.id`); the field comes from the
/// constant second argument.
String getTupleElementName(const QueryTreeNodePtr & tuple_element_node)
{
    const auto & arguments = tuple_element_node->as<FunctionNode &>().getArguments().getNodes();
    return arguments[1]->as<ConstantNode &>().getValue().safeGet<String>();
}

/// True for a `WITH` element declared `AS MATERIALIZED`, before or after its replacement by a `TableNode`.
bool isMaterializedCTEDefinition(const QueryTreeNodePtr & node)
{
    if (const auto * query_node = node->as<QueryNode>())
        return query_node->isMaterialized();
    if (const auto * union_node = node->as<UnionNode>())
        return union_node->isMaterialized();
    if (const auto * table_node = node->as<TableNode>())
        return table_node->isMaterializedCTE();
    return false;
}

/// Hides lambda argument names in the scopes they belong to and restores them on destruction.
struct HiddenExpressionArguments
{
    HiddenExpressionArguments() = default;
    HiddenExpressionArguments(const HiddenExpressionArguments &) = delete;
    HiddenExpressionArguments & operator=(const HiddenExpressionArguments &) = delete;

    void hide(IdentifierResolveScope & scope, const std::string & argument_name)
    {
        /// A name already hidden by an enclosing alias resolution must be restored by that
        /// resolution, not by this one.
        if (scope.hidden_expression_arguments.insert(argument_name).second)
            hidden_arguments.emplace_back(&scope, argument_name);
    }

    ~HiddenExpressionArguments()
    {
        for (const auto & [scope, argument_name] : hidden_arguments)
            scope->hidden_expression_arguments.erase(argument_name);
    }

    std::vector<std::pair<IdentifierResolveScope *, std::string>> hidden_arguments;
};

/// Returns true if `name` binds to something other than a lambda argument in `scope` itself.
/// A non-lambda scope owning `name` as an expression argument counts as such a binding.
bool canBindNameInScope(const std::string & name, IdentifierResolveScope & scope, bool allow_to_check_aliases)
{
    IdentifierLookup lookup{Identifier{name}, IdentifierLookupContext::EXPRESSION};

    /// An alias whose expression is being resolved right now is not a usable binding:
    /// `tryResolveIdentifierFromAliases` rejects it to break the alias cycle, so it must not
    /// count as evidence that the lambda argument shadows something outer either.
    if (scope.expressions_in_resolve_process_stack.getExpressionWithAlias(name) != nullptr)
        allow_to_check_aliases = false;

    /// `expression_argument_name_to_node` is not lambda-only: the synthetic column of an `INTERPOLATE`
    /// expression is registered there as well, and it is a real binding written outside of any lambda.
    /// Mirror `tryResolveIdentifierFromExpressionArguments`: entries which an expression lookup cannot
    /// use, such as the table of a recursive CTE, do not count.
    bool binds_to_expression_argument = false;
    if (scope.scope_node->getNodeType() != QueryTreeNodeType::LAMBDA)
    {
        auto it = scope.expression_argument_name_to_node.find(name);
        binds_to_expression_argument = it != scope.expression_argument_name_to_node.end()
            && isExpressionNodeType(it->second->getNodeType());
    }

    return binds_to_expression_argument
        || (allow_to_check_aliases && IdentifierResolver::tryBindIdentifierToAliases(lookup, scope))
        || IdentifierResolver::tryBindIdentifierToTableExpressions(lookup, {} /*table_expression_node_to_ignore*/, scope)
        || IdentifierResolver::tryBindIdentifierToArrayJoinExpressions(lookup, scope)
        || IdentifierResolver::tryBindIdentifierToJoinUsingColumn(lookup, scope);
}

/** Returns true if `name` is bound to an alias visible from `scope`, without resolving the aliased expression.
  * The scopes are walked as in `tryResolveIdentifierInParentScopes`: the aliases above a query boundary are
  * visible only with `enable_global_with_statement`. An alias whose expression is being resolved right now is
  * not a usable binding, see `canBindNameInScope`.
  */
bool isNameBoundToVisibleAlias(const std::string & name, IdentifierResolveScope & scope)
{
    IdentifierLookup lookup{Identifier{name}, IdentifierLookupContext::EXPRESSION};
    for (auto * current_scope = &scope; current_scope != nullptr; current_scope = current_scope->parent_scope)
    {
        if (current_scope->expressions_in_resolve_process_stack.getExpressionWithAlias(name) == nullptr
            && IdentifierResolver::tryBindIdentifierToAliases(lookup, *current_scope))
            return true;

        if (current_scope->scope_node->getNodeType() == QueryTreeNodeType::QUERY
            && !current_scope->context->getSettingsRef()[Setting::enable_global_with_statement])
            return false;
    }
    return false;
}

/** Returns true if the argument named `name` has to be hidden in the lambdas of `lambda_scopes_to_hide`
  * while an expression bound to an alias is resolved starting from `referencing_scope`.
  *
  * The walk repeats the one of `tryResolveIdentifier`: every scope from the referencing one up to the
  * root is asked for `name`, then the niladic-function fallback is tried, and the arguments of the
  * lambdas that are about to be hidden are skipped. If nothing else provides the name, the argument
  * is the only thing it can refer to, so it stays visible.
  */
bool hasToHideLambdaArgument(
    const std::string & name,
    IdentifierResolveScope & referencing_scope,
    const std::unordered_set<IdentifierResolveScope *> & lambda_scopes_to_hide,
    bool allow_to_resolve_niladic_functions)
{
    bool allow_to_check_aliases = true;
    for (auto * current_scope = &referencing_scope; current_scope != nullptr; current_scope = current_scope->parent_scope)
    {
        /** An argument of a lambda that stays visible - the one owning the alias, or one above it. Hiding the
          * inner argument would bind the aliased expression to this one, and the planner cannot tell the two
          * apart, because both are named after `name`. Keep the inner argument visible instead.
          *
          * An argument that an enclosing alias resolution already hid is not visible either: the resolution
          * walk skips it, so it cannot be what the aliased expression refers to.
          *
          * Only lambda scopes own arguments. Other scopes with entries in `expression_argument_name_to_node`,
          * such as the one of an `INTERPOLATE` expression, provide ordinary outer bindings, which
          * `canBindNameInScope` accounts for.
          */
        if (current_scope->scope_node->getNodeType() == QueryTreeNodeType::LAMBDA
            && current_scope->expression_argument_name_to_node.contains(name)
            && !lambda_scopes_to_hide.contains(current_scope)
            && !current_scope->hidden_expression_arguments.contains(name))
            return false;

        if (canBindNameInScope(name, *current_scope, allow_to_check_aliases))
            return true;

        /// `tryResolveIdentifierInParentScopes` does not look at aliases above a query boundary
        /// when `enable_global_with_statement` is disabled, so a binding there must not count either.
        if (current_scope->scope_node->getNodeType() == QueryTreeNodeType::QUERY
            && !current_scope->context->getSettingsRef()[Setting::enable_global_with_statement])
            allow_to_check_aliases = false;
    }

    /// When no scope provides the name, `tryResolveIdentifier` falls back to resolving a bare
    /// identifier as a niladic function (`SELECT currentDatabase`), so it binds outside of the
    /// lambdas as well.
    if (allow_to_resolve_niladic_functions)
    {
        auto function_resolver = FunctionFactory::instance().tryGet(name, referencing_scope.context,
            referencing_scope.isCaseInsensitiveSyntaxEnabled() ? FunctionFactory::Case::Insensitive : FunctionFactory::Case::Sensitive);
        if (function_resolver && function_resolver->allowsOmittingParentheses())
            return true;
    }

    return false;
}

/** An expression bound to an alias is written in the scope that owns the alias, so it cannot reference
  * arguments of lambdas nested inside that scope. It is nevertheless resolved in the scope where the
  * alias is referenced, which is how an alias of an outer query picks up the table expressions of the
  * inner one. When the alias is referenced from a lambda body, that makes the lambda arguments visible
  * to an expression written outside of the lambda, and an argument captures an identifier of it:
  *
  * SELECT number + 1 AS n, arrayMap(number -> number + n, [1, 2]) FROM numbers(2);
  *
  * Here `number` inside `n` must be the table column, not the argument of the lambda that uses `n`.
  *
  * Hide the arguments of every lambda between the referencing scope and the scope owning the alias,
  * but only those that can be resolved outside of the lambdas anyway. An argument that shadows nothing
  * stays visible, because naming the lambda argument after a name that the aliased expression uses is
  * the only way to write a predicate outside of the lambda it belongs to:
  *
  * WITH t LIKE '%_1%' AS issue SELECT arrayFilter((t, t2) -> NOT issue, col_1, col_2) FROM test;
  *
  * The lambda that owns the alias, if there is one, keeps its own arguments: the aliased expression is
  * written inside of it and does reference them.
  */
void hideLambdaArgumentsShadowingAliasExpression(
    IdentifierResolveScope & referencing_scope,
    IdentifierResolveScope & alias_scope,
    HiddenExpressionArguments & hidden_arguments,
    bool allow_to_resolve_niladic_functions)
{
    std::unordered_set<IdentifierResolveScope *> lambda_scopes;
    for (auto * current_scope = &referencing_scope;
         current_scope != nullptr && current_scope != &alias_scope;
         current_scope = current_scope->parent_scope)
    {
        if (current_scope->scope_node->getNodeType() == QueryTreeNodeType::LAMBDA)
            lambda_scopes.insert(current_scope);
    }

    for (auto * lambda_scope : lambda_scopes)
    {
        for (const auto & [argument_name, _] : lambda_scope->expression_argument_name_to_node)
        {
            if (hasToHideLambdaArgument(argument_name, referencing_scope, lambda_scopes, allow_to_resolve_niladic_functions))
                hidden_arguments.hide(*lambda_scope, argument_name);
        }
    }
}

/** Replaces the matchers qualified by `name`, as `x.*` in `tuple(x.*, COLUMNS('c'))`, with the identifier `name`.
  * Used for the body of a deferred `APPLY` lambda whose argument is not known yet: the other matchers of the body
  * are expanded, and the ones that depend on the argument are not.
  *
  * The expressions of the `APPLY` and `REPLACE` transformers of such a matcher may contain matchers that do not depend
  * on the argument, as `COLUMNS('c')` in `x.* APPLY (y -> max(COLUMNS('c') REPLACE (1 AS c)))`. These expressions are kept
  * next to the identifier, as the arguments of a function, so that their matchers are expanded as well. The function is
  * never resolved: the body is a copy to discard.
  */
void replaceMatchersQualifiedByIdentifier(QueryTreeNodePtr & node, const std::string & name)
{
    if (const auto * matcher_node = node->as<MatcherNode>())
    {
        if (!matcher_node->isUnqualified() && matcher_node->getQualifiedIdentifier().front() == name)
        {
            QueryTreeNodes transformer_expressions;

            for (const auto & transformer : matcher_node->getColumnTransformers().getNodes())
            {
                if (const auto * apply_transformer = transformer->as<ApplyColumnTransformerNode>())
                {
                    auto expression = apply_transformer->getExpressionNode()->clone();
                    auto * lambda_node = expression->as<LambdaNode>();
                    if (!lambda_node)
                    {
                        replaceMatchersQualifiedByIdentifier(expression, name);
                        transformer_expressions.push_back(std::move(expression));
                        continue;
                    }

                    /// The argument of this lambda is a column of the postponed matcher, so it is not known either.
                    auto & lambda_body = lambda_node->getExpression();
                    const auto & lambda_argument_names = lambda_node->getArguments().getNames();
                    const bool shadows_name = std::ranges::find(lambda_argument_names, name) != lambda_argument_names.end();
                    for (const auto & lambda_argument_name : lambda_argument_names)
                        replaceMatchersQualifiedByIdentifier(lambda_body, lambda_argument_name);
                    if (!shadows_name)
                        replaceMatchersQualifiedByIdentifier(lambda_body, name);
                    transformer_expressions.push_back(lambda_body);
                }
                else if (const auto * replace_transformer = transformer->as<ReplaceColumnTransformerNode>())
                {
                    for (const auto & replacement : replace_transformer->getReplacements().getNodes())
                    {
                        auto expression = replacement->clone();
                        replaceMatchersQualifiedByIdentifier(expression, name);
                        transformer_expressions.push_back(std::move(expression));
                    }
                }
            }

            QueryTreeNodePtr identifier_node = std::make_shared<IdentifierNode>(Identifier(name));
            if (transformer_expressions.empty())
            {
                node = std::move(identifier_node);
                return;
            }

            auto function_node = std::make_shared<FunctionNode>("tuple");
            auto & arguments = function_node->getArguments().getNodes();
            arguments.push_back(std::move(identifier_node));
            arguments.insert(arguments.end(), transformer_expressions.begin(), transformer_expressions.end());
            node = std::move(function_node);
            return;
        }
    }

    for (auto & child : node->getChildren())
    {
        if (child)
            replaceMatchersQualifiedByIdentifier(child, name);
    }
}

}

QueryAnalyzer::QueryAnalyzer(
    bool only_analyze_,
    bool positional_arguments_already_resolved_,
    StoragePtr replaced_storage_,
    bool view_source_in_subqueries_,
    bool allow_compound_table_identifier_qualification_,
    std::optional<Names> identifier_typo_hint_columns_,
    const NamesAndTypesList * typo_correction_columns_)
    : identifier_resolver(node_to_projection_name)
    , only_analyze(only_analyze_)
    , identifier_typo_hint_columns(std::move(identifier_typo_hint_columns_))
    , typo_correction_columns(typo_correction_columns_)
    , positional_arguments_already_resolved(positional_arguments_already_resolved_)
    , replaced_storage(std::move(replaced_storage_))
    , view_source_in_subqueries(view_source_in_subqueries_)
    , allow_compound_table_identifier_qualification(allow_compound_table_identifier_qualification_)
{}

QueryAnalyzer::~QueryAnalyzer() = default;

void QueryAnalyzer::applyRootScopeRestrictions(const QueryTreeNodePtr & node, IdentifierResolveScope & scope) const
{
    if (allow_compound_table_identifier_qualification)
        return;

    scope.allow_compound_table_identifier_qualification = false;
    if (auto * query_node = node->as<QueryNode>())
        query_node->getMutableContext()->setAllowCompoundTableIdentifierQualification(false);
    else if (auto * union_node = node->as<UnionNode>())
        union_node->getMutableContext()->setAllowCompoundTableIdentifierQualification(false);
}

void QueryAnalyzer::resolve(QueryTreeNodePtr & node, const TableExpressionNodePtr & table_expression, ContextPtr context)
{
    IdentifierResolveScope & scope = createIdentifierResolveScope(node, /*parent_scope=*/ nullptr);

    applyRootScopeRestrictions(node, scope);

    if (!scope.context)
        scope.context = context;

    if (!scope.context->getSettingsRef()[Setting::enable_identifier_resolve_cache])
        scope.disableIdentifierCachePermanently();

    auto node_type = node->getNodeType();

    switch (node_type)
    {
        case QueryTreeNodeType::QUERY:
        {
            if (table_expression)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "For query analysis table expression must be empty");

            resolveQuery(node, scope);
            break;
        }
        case QueryTreeNodeType::UNION:
        {
            if (table_expression)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "For union analysis table expression must be empty");

            resolveUnion(node, scope);
            break;
        }
        case QueryTreeNodeType::IDENTIFIER:
            [[fallthrough]];
        case QueryTreeNodeType::CONSTANT:
            [[fallthrough]];
        case QueryTreeNodeType::COLUMN:
            [[fallthrough]];
        case QueryTreeNodeType::FUNCTION:
            [[fallthrough]];
        case QueryTreeNodeType::LIST:
        {
            if (table_expression)
            {
                scope.expression_join_tree_node = table_expression;
                scope.registered_table_expression_nodes.insert(table_expression);
                /// Mark table expression as being in resolve process to prevent
                /// premature access during ALIAS column resolution in
                /// initializeTableExpressionData (e.g. dictGet ALIAS columns).
                scope.table_expressions_in_resolve_process.insert(table_expression.get());
                validateTableExpressionModifiers(scope.expression_join_tree_node, scope);
                initializeTableExpressionData(scope.expression_join_tree_node, scope);
                scope.table_expressions_in_resolve_process.erase(table_expression.get());
            }

            /// Collect aliases defined inside the expression (e.g. `f(...) AS a, ..., a`) into the scope
            /// before resolution, so that later references to them can be resolved. This must be done for
            /// a single expression node too, not only for a list: otherwise an alias defined and later
            /// referenced within a standalone expression (such as a column DEFAULT expression checked
            /// during `ALTER TABLE ... DROP COLUMN`) is not found and resolution fails with UNKNOWN_IDENTIFIER.
            QueryExpressionsAliasVisitor visitor(scope.aliases, scope.context);
            visitor.visit(node);

            if (node_type == QueryTreeNodeType::LIST)
                resolveExpressionNodeList(node, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
            else
                resolveExpressionNode(node, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

            break;
        }
        case QueryTreeNodeType::TABLE_FUNCTION:
        {
            QueryExpressionsAliasVisitor expressions_alias_visitor(scope.aliases, scope.context);
            resolveTableFunction(node, scope, expressions_alias_visitor, false /*nested_table_function*/);
            break;
        }
        default:
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Node {} with type {} is not supported by query analyzer. "
                            "Supported nodes are query, union, identifier, constant, column, function, list.",
                            node->formatASTForErrorMessage(),
                            node->getNodeTypeName());
        }
    }

    restoreReplacedTableStoragesIfNeeded(node);
    validateCorrelatedSubqueries(node, scope.context);
    inlineMaterializedCTEIfNeeded(node, context);
}

void QueryAnalyzer::resolveConstantExpression(QueryTreeNodePtr & node, const TableExpressionNodePtr & table_expression, ContextPtr context)
{
    IdentifierResolveScope & scope = createIdentifierResolveScope(node, /*parent_scope=*/ nullptr);

    applyRootScopeRestrictions(node, scope);

    if (!scope.context)
        scope.context = context;

    if (!scope.context->getSettingsRef()[Setting::enable_identifier_resolve_cache])
        scope.disableIdentifierCachePermanently();

    auto node_type = node->getNodeType();
    if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
    {
        evaluateScalarSubqueryIfNeeded(node, scope);
        return;
    }

    if (table_expression)
    {
        scope.expression_join_tree_node = table_expression;
        scope.registered_table_expression_nodes.insert(table_expression);
        /// Mark table expression as being in resolve process to prevent
        /// premature access during ALIAS column resolution in
        /// initializeTableExpressionData (e.g. dictGet ALIAS columns).
        scope.table_expressions_in_resolve_process.insert(table_expression.get());
        validateTableExpressionModifiers(scope.expression_join_tree_node, scope);
        initializeTableExpressionData(scope.expression_join_tree_node, scope);
        scope.table_expressions_in_resolve_process.erase(table_expression.get());
    }

    /// Collect aliases defined inside the expression (e.g. `f(...) AS a, ..., a`) into the scope
    /// before resolution, so that later references to them can be resolved. This mirrors `resolve`
    /// above and is needed for a single expression node too, not only for a list: otherwise an alias
    /// defined and later referenced within a standalone constant expression (such as a user predicate
    /// passed to `mergeTreeAnalyzeIndexes`) is not found and resolution fails with UNKNOWN_IDENTIFIER.
    QueryExpressionsAliasVisitor visitor(scope.aliases, scope.context);
    visitor.visit(node);

    if (node_type == QueryTreeNodeType::LIST)
        resolveExpressionNodeList(node, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
    else
        resolveExpressionNode(node, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

    restoreReplacedTableStoragesIfNeeded(node);
    validateCorrelatedSubqueries(node, scope.context);
}

/** Append the immediate child table expressions of a join-tree internal node to `children`.
  * Internal nodes are `JOIN` (left, right), `CROSS JOIN` (all operands) and `ARRAY JOIN` (its
  * wrapped table expression). Leaf table expressions (table, table function, subquery, ...) add
  * nothing. This is the single place that enumerates join-tree node types, so that every traversal
  * (subtree membership, SEMI/ANTI side checks, ...) stays consistent when a new node type appears.
  * Keep in sync with the join-tree node types handled by `initializeQueryJoinTreeNode`.
  */
static void collectJoinTreeChildTableExpressions(const IQueryTreeNode * node, std::vector<const IQueryTreeNode *> & children)
{
    if (const auto * join_node = node->as<JoinNode>())
    {
        children.push_back(join_node->getLeftTableExpressionNode().get());
        children.push_back(join_node->getRightTableExpressionNode().get());
    }
    else if (const auto * cross_join_node = node->as<CrossJoinNode>())
    {
        for (const auto & table_expression : cross_join_node->getTableExpressions())
            children.push_back(table_expression.get());
    }
    else if (const auto * array_join_node = node->as<ArrayJoinNode>())
    {
        children.push_back(array_join_node->getTableExpressionNode().get());
    }
}

static bool isFromJoinTree(const IQueryTreeNode * node_source, const IQueryTreeNode * tree_node)
{
    if (node_source == tree_node)
        return true;

    std::stack<const IQueryTreeNode *> stack;
    stack.push(tree_node);

    while (!stack.empty())
    {
        const auto * current = stack.top();
        stack.pop();

        if (node_source == current)
            return true;

        std::vector<const IQueryTreeNode *> children;
        collectJoinTreeChildTableExpressions(current, children);
        for (const auto * child : children)
            stack.push(child);
    }
    return false;
}

std::optional<JoinTableSide> QueryAnalyzer::getColumnSideFromJoinTree(const QueryTreeNodePtr & resolved_identifier, const JoinNode & join_node)
{
    if (resolved_identifier->getNodeType() == QueryTreeNodeType::CONSTANT)
        return {};

    if (resolved_identifier->getNodeType() == QueryTreeNodeType::FUNCTION)
    {
        const auto & resolved_function = resolved_identifier->as<FunctionNode &>();

        const auto & argument_nodes = resolved_function.getArguments().getNodes();

        std::optional<JoinTableSide> result;
        for (const auto & argument_node : argument_nodes)
        {
            auto table_side = getColumnSideFromJoinTree(argument_node, join_node);
            if (table_side && result && *table_side != *result)
                return {};
            result = table_side;
        }
        return result;
    }

    /// A lambda, or the subquery or table of IN, has no side.
    const auto * column_node = resolved_identifier->as<ColumnNode>();
    if (!column_node)
        return {};

    const auto column_source = column_node->getColumnSource();

    if (isFromJoinTree(column_source.get(), join_node.getLeftTableExpressionNode().get()))
        return JoinTableSide::Left;
    if (isFromJoinTree(column_source.get(), join_node.getRightTableExpressionNode().get()))
        return JoinTableSide::Right;
    return {};
}

IdentifierResolveScope & QueryAnalyzer::createIdentifierResolveScope(const QueryTreeNodePtr & scope_node, IdentifierResolveScope * parent_scope)
{
    auto [it, _] = node_to_scope_map.emplace(scope_node, IdentifierResolveScope{scope_node, parent_scope});
    return it->second;
}

ProjectionName QueryAnalyzer::calculateFunctionProjectionName(const QueryTreeNodePtr & function_node, const ProjectionNames & parameters_projection_names,
    const ProjectionNames & arguments_projection_names)
{
    const auto & function_node_typed = function_node->as<FunctionNode &>();
    const auto & function_node_name = function_node_typed.getFunctionName();

    bool is_array_function = function_node_name == "array";
    bool is_tuple_function = function_node_name == "tuple";

    WriteBufferFromOwnString buffer;

    if (!is_array_function && !is_tuple_function)
        buffer << function_node_name;

    if (!parameters_projection_names.empty())
    {
        buffer << '(';

        size_t function_parameters_projection_names_size = parameters_projection_names.size();
        for (size_t i = 0; i < function_parameters_projection_names_size; ++i)
        {
            buffer << parameters_projection_names[i];

            if (i + 1 != function_parameters_projection_names_size)
                buffer << ", ";
        }

        buffer << ')';
    }

    char open_bracket = '(';
    char close_bracket = ')';

    if (is_array_function)
    {
        open_bracket = '[';
        close_bracket = ']';
    }

    buffer << open_bracket;

    size_t function_arguments_projection_names_size = arguments_projection_names.size();
    for (size_t i = 0; i < function_arguments_projection_names_size; ++i)
    {
        buffer << arguments_projection_names[i];

        if (i + 1 != function_arguments_projection_names_size)
            buffer << ", ";
    }

    buffer << close_bracket;

    if (function_node_typed.getNullsAction() == NullsAction::RESPECT_NULLS)
        buffer << " RESPECT NULLS";
    else if (function_node_typed.getNullsAction() == NullsAction::IGNORE_NULLS)
        buffer << " IGNORE NULLS";

    return buffer.str();
}

ProjectionName QueryAnalyzer::calculateWindowProjectionName(const QueryTreeNodePtr & window_node,
    const QueryTreeNodePtr & parent_window_node,
    const String & parent_window_name,
    const ProjectionNames & partition_by_projection_names,
    const ProjectionNames & order_by_projection_names,
    const ProjectionName & frame_begin_offset_projection_name,
    const ProjectionName & frame_end_offset_projection_name)
{
    const auto & window_node_typed = window_node->as<WindowNode &>();
    const auto & window_frame = window_node_typed.getWindowFrame();

    bool parent_window_node_has_partition_by = false;
    bool parent_window_node_has_order_by = false;

    if (parent_window_node)
    {
        const auto & parent_window_node_typed = parent_window_node->as<WindowNode &>();
        parent_window_node_has_partition_by = parent_window_node_typed.hasPartitionBy();
        parent_window_node_has_order_by = parent_window_node_typed.hasOrderBy();
    }

    WriteBufferFromOwnString buffer;

    if (!parent_window_name.empty())
        buffer << parent_window_name;

    if (!partition_by_projection_names.empty() && !parent_window_node_has_partition_by)
    {
        if (!parent_window_name.empty())
            buffer << ' ';

        buffer << "PARTITION BY ";

        size_t partition_by_projection_names_size = partition_by_projection_names.size();
        for (size_t i = 0; i < partition_by_projection_names_size; ++i)
        {
            buffer << partition_by_projection_names[i];
            if (i + 1 != partition_by_projection_names_size)
                buffer << ", ";
        }
    }

    if (!order_by_projection_names.empty() && !parent_window_node_has_order_by)
    {
        if (!partition_by_projection_names.empty() || !parent_window_name.empty())
            buffer << ' ';

        buffer << "ORDER BY ";

        size_t order_by_projection_names_size = order_by_projection_names.size();
        for (size_t i = 0; i < order_by_projection_names_size; ++i)
        {
            buffer << order_by_projection_names[i];
            if (i + 1 != order_by_projection_names_size)
                buffer << ", ";
        }
    }

    if (!window_frame.is_default)
    {
        if (!partition_by_projection_names.empty() || !order_by_projection_names.empty() || !parent_window_name.empty())
            buffer << ' ';

        buffer << window_frame.type << " BETWEEN ";
        if (window_frame.begin_type == WindowFrame::BoundaryType::Current)
        {
            buffer << "CURRENT ROW";
        }
        else if (window_frame.begin_type == WindowFrame::BoundaryType::Unbounded)
        {
            buffer << "UNBOUNDED";
            buffer << " " << (window_frame.begin_preceding ? "PRECEDING" : "FOLLOWING");
        }
        else
        {
            buffer << frame_begin_offset_projection_name;
            buffer << " " << (window_frame.begin_preceding ? "PRECEDING" : "FOLLOWING");
        }

        buffer << " AND ";

        if (window_frame.end_type == WindowFrame::BoundaryType::Current)
        {
            buffer << "CURRENT ROW";
        }
        else if (window_frame.end_type == WindowFrame::BoundaryType::Unbounded)
        {
            buffer << "UNBOUNDED";
            buffer << " " << (window_frame.end_preceding ? "PRECEDING" : "FOLLOWING");
        }
        else
        {
            buffer << frame_end_offset_projection_name;
            buffer << " " << (window_frame.end_preceding ? "PRECEDING" : "FOLLOWING");
        }
    }

    return buffer.str();
}

ProjectionName QueryAnalyzer::calculateSortColumnProjectionName(
    const QueryTreeNodePtr & sort_column_node,
    const ProjectionName & sort_expression_projection_name,
    const ProjectionName & fill_from_expression_projection_name,
    const ProjectionName & fill_to_expression_projection_name,
    const ProjectionName & fill_step_expression_projection_name,
    const ProjectionName & fill_staleness_expression_projection_name)
{
    auto & sort_node_typed = sort_column_node->as<SortNode &>();

    WriteBufferFromOwnString sort_column_projection_name_buffer;
    sort_column_projection_name_buffer << sort_expression_projection_name;

    auto sort_direction = sort_node_typed.getSortDirection();
    sort_column_projection_name_buffer << (sort_direction == SortDirection::ASCENDING ? " ASC" : " DESC");

    auto nulls_sort_direction = sort_node_typed.getNullsSortDirection();

    if (nulls_sort_direction)
        sort_column_projection_name_buffer << " NULLS " << (nulls_sort_direction == sort_direction ? "LAST" : "FIRST");

    if (auto collator = sort_node_typed.getCollator())
        sort_column_projection_name_buffer << " COLLATE " << collator->getLocale();

    if (sort_node_typed.withFill())
    {
        sort_column_projection_name_buffer << " WITH FILL";

        if (sort_node_typed.hasFillFrom())
            sort_column_projection_name_buffer << " FROM " << fill_from_expression_projection_name;

        if (sort_node_typed.hasFillTo())
            sort_column_projection_name_buffer << " TO " << fill_to_expression_projection_name;

        if (sort_node_typed.hasFillStep())
            sort_column_projection_name_buffer << " STEP " << fill_step_expression_projection_name;

        if (sort_node_typed.hasFillStaleness())
            sort_column_projection_name_buffer << " STALENESS " << fill_staleness_expression_projection_name;
    }

    return sort_column_projection_name_buffer.str();
}

/** Try to get lambda node from sql user defined functions if sql user defined function with function name exists.
  * Returns lambda node if function exists, nullptr otherwise.
  */
QueryTreeNodePtr QueryAnalyzer::tryGetLambdaFromUserDefinedSQLFunctions(const ASTPtr & create_function_ast, ContextPtr context)
{
    const auto * create_function_query = typeid_cast<const ASTCreateSQLFunctionQuery *>(create_function_ast.get());
    if (!create_function_query)
        return nullptr;

    const auto & function_name = create_function_query->getFunctionName();
    auto it = function_name_to_user_defined_lambda.find(function_name);
    if (it != function_name_to_user_defined_lambda.end())
        return it->second;

    auto result_node = buildQueryTree(create_function_query->function_core, context);
    if (result_node->getNodeType() != QueryTreeNodeType::LAMBDA)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "SQL user defined function {} must represent lambda expression. Actual: {}",
            function_name,
            create_function_query->function_core->formatForErrorMessage());

    function_name_to_user_defined_lambda.emplace(function_name, result_node);

    return result_node;
}


void QueryAnalyzer::mergeWindowWithParentWindow(const QueryTreeNodePtr & window_node, const QueryTreeNodePtr & parent_window_node, IdentifierResolveScope & scope)
{
    auto & window_node_typed = window_node->as<WindowNode &>();
    auto parent_window_name = window_node_typed.getParentWindowName();

    auto & parent_window_node_typed = parent_window_node->as<WindowNode &>();

    /** If an existing_window_name is specified it must refer to an earlier
      * entry in the WINDOW list; the new window copies its partitioning clause
      * from that entry, as well as its ordering clause if any. In this case
      * the new window cannot specify its own PARTITION BY clause, and it can
      * specify ORDER BY only if the copied window does not have one. The new
      * window always uses its own frame clause; the copied window must not
      * specify a frame clause.
      * https://www.postgresql.org/docs/current/sql-select.html
      */
    if (window_node_typed.hasPartitionBy())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Derived window definition '{}' is not allowed to override PARTITION BY. In scope {}",
            window_node_typed.formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());
    }

    if (window_node_typed.hasOrderBy() && parent_window_node_typed.hasOrderBy())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Derived window definition '{}' is not allowed to override a non-empty ORDER BY. In scope {}",
            window_node_typed.formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());
    }

    if (!parent_window_node_typed.getWindowFrame().is_default)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Parent window '{}' is not allowed to define a frame: while processing derived window definition '{}'. In scope {}",
            parent_window_name,
            window_node_typed.formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());
    }

    window_node_typed.getPartitionByNode() = parent_window_node_typed.getPartitionBy().clone();

    if (parent_window_node_typed.hasOrderBy())
        window_node_typed.getOrderByNode() = parent_window_node_typed.getOrderBy().clone();
}

/** Give the window nodes of a clone of a projection item the snapshots of the named windows taken
  * for the corresponding window nodes of the original, see `expandMatchersInsideProjectionExpression`.
  * Returns true if some snapshot was copied.
  */
bool QueryAnalyzer::copyNamedWindowSnapshots(const QueryTreeNodePtr & original_node, const QueryTreeNodePtr & cloned_node)
{
    bool copied = false;
    if (auto snapshot_it = named_window_snapshots.find(original_node); snapshot_it != named_window_snapshots.end())
    {
        named_window_snapshots[cloned_node] = snapshot_it->second->clone();
        copied = true;
    }
    if (auto snapshots_it = lambda_call_window_snapshots.find(original_node); snapshots_it != lambda_call_window_snapshots.end())
    {
        lambda_call_window_snapshots[cloned_node] = snapshots_it->second;
        copied = true;
    }

    const auto & original_children = original_node->getChildren();
    const auto & cloned_children = cloned_node->getChildren();
    chassert(original_children.size() == cloned_children.size());

    for (size_t i = 0; i < original_children.size(); ++i)
    {
        if (original_children[i] && cloned_children[i])
            copied |= copyNamedWindowSnapshots(original_children[i], cloned_children[i]);
    }

    return copied;
}

/** Give the window functions in the copy of the body of a called lambda the snapshots of the named windows
  * taken for the call, see `lambda_call_window_snapshots`. The calls in the body may call lambdas as well,
  * as `g()` in `WITH (() -> count() OVER w) AS g, (() -> g()) AS f`, and they take the same snapshots.
  */
void QueryAnalyzer::takeLambdaCallWindowSnapshots(const QueryTreeNodePtr & lambda_body, const std::shared_ptr<const NamedWindowSnapshotsByName> & snapshots)
{
    std::vector<const QueryTreeNodePtr *> nodes_to_visit{&lambda_body};
    while (!nodes_to_visit.empty())
    {
        const auto & node = *nodes_to_visit.back();
        nodes_to_visit.pop_back();

        /// The named windows of a subquery are its own.
        auto node_type = node->getNodeType();
        if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
            continue;

        if (const auto * function_node = node->as<FunctionNode>())
        {
            if (function_node->hasWindow())
            {
                const auto & window_node = function_node->getWindowNode();
                String window_name;
                if (const auto * identifier_node = window_node->as<IdentifierNode>())
                    window_name = identifier_node->getIdentifier().getFullName();
                else if (const auto * window_node_typed = window_node->as<WindowNode>())
                    window_name = window_node_typed->getParentWindowName();

                auto snapshot_it = window_name.empty() ? snapshots->end() : snapshots->find(window_name);
                if (snapshot_it != snapshots->end() && !named_window_snapshots.contains(window_node))
                    named_window_snapshots[window_node] = snapshot_it->second->clone();
            }
            else if (!lambda_call_window_snapshots.contains(node))
            {
                lambda_call_window_snapshots[node] = snapshots;
            }
        }
        /** A lambda passed to a higher-order function is resolved from its copy, see `resolveFunction`. The same for an identifier
          * of a lambda alias passed to it, as `f` in `arrayMap(f, arr)`: `resolveFunction` passes the snapshots of the argument
          * to the lambda it becomes.
          */
        else if ((node_type == QueryTreeNodeType::LAMBDA || node_type == QueryTreeNodeType::IDENTIFIER)
            && !lambda_call_window_snapshots.contains(node))
        {
            lambda_call_window_snapshots[node] = snapshots;
        }

        for (const auto & child : node->getChildren())
        {
            if (child)
                nodes_to_visit.push_back(&child);
        }
    }
}

/** Replace nodes in node list with positional arguments.
  *
  * Example: SELECT id, value FROM test_table GROUP BY 1, 2;
  * Example: SELECT id, value FROM test_table ORDER BY 1, 2;
  * Example: SELECT id, value FROM test_table LIMIT 5 BY 1, 2;
  */
NO_SANITIZE_UNSIGNED_OVERFLOW
void QueryAnalyzer::replaceNodesWithPositionalArguments(QueryTreeNodePtr & node_list, const QueryTreeNodes & projection_nodes, IdentifierResolveScope & scope)
{
    const auto & settings = scope.context->getSettingsRef();
    if (!settings[Setting::enable_positional_arguments])
        return;
    if (positional_arguments_already_resolved)
        return;

    auto & node_list_typed = node_list->as<ListNode &>();

    for (auto & node : node_list_typed.getNodes())
    {
        auto * node_to_replace = &node;

        if (auto * sort_node = node->as<SortNode>())
            node_to_replace = &sort_node->getExpression();

        auto * constant_node = (*node_to_replace)->as<ConstantNode>();

        /// Only integer literals are positions. A `Bool` constant also materializes as a `UInt64` `Field`.
        if (!constant_node
            || !isNativeInteger(constant_node->getResultType())
            || isBool(constant_node->getResultType())
            || (constant_node->getValue().getType() != Field::Types::UInt64
                && constant_node->getValue().getType() != Field::Types::Int64))
            continue;

        UInt64 pos = 0;
        if (constant_node->getValue().getType() == Field::Types::UInt64)
        {
            pos = constant_node->getValue().safeGet<UInt64>();
        }
        else // Int64
        {
            auto value = constant_node->getValue().safeGet<Int64>();
            if (value > 0)
                pos = value;
            else
            {
                if (value < -static_cast<Int64>(projection_nodes.size()))
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Negative positional argument number {} is out of bounds. Expected in range [-{}, -1]. In scope {}",
                        value,
                        projection_nodes.size(),
                        scope.scope_node->formatASTForErrorMessage());
                pos = projection_nodes.size() + value + 1;
            }
        }

        if (!pos || pos > projection_nodes.size())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Positional argument number {} is out of bounds. Expected in range [1, {}]. In scope {}",
                pos,
                projection_nodes.size(),
                scope.scope_node->formatASTForErrorMessage());

        --pos;
        *node_to_replace = projection_nodes[pos]->clone();
        if (auto it = resolved_expressions.find(projection_nodes[pos]); it != resolved_expressions.end())
        {
            resolved_expressions[*node_to_replace] = it->second;
        }

        /// The clone must resolve its named windows from the same definitions as the projection item it is made from.
        if (hasNamedWindowSnapshots())
            copyNamedWindowSnapshots(projection_nodes[pos], *node_to_replace);
    }
}

void QueryAnalyzer::convertLimitOffsetExpression(QueryTreeNodePtr & expression_node, const String & expression_description, IdentifierResolveScope & scope)
{
    const auto * limit_offset_constant_node = expression_node->as<ConstantNode>();
    if (!limit_offset_constant_node || !isNativeNumber(removeNullable(limit_offset_constant_node->getResultType())))
        throw Exception(ErrorCodes::INVALID_LIMIT_EXPRESSION,
            "{} expression must be constant with numeric type. Actual: {}. In scope {}",
            expression_description,
            expression_node->formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());


    /// Convert the constant column-natively (no `Field`) and rebuild the `ConstantNode` from the
    /// resulting column.
    const IColumn & value = *limit_offset_constant_node->getColumn();
    const DataTypePtr & value_type = limit_offset_constant_node->getResultType();

    auto make_result = [&](const ColumnPtr & converted, const DataTypePtr & result_type)
    {
        auto result_constant_node = std::make_shared<ConstantNode>(
            ConstantValue(ConstantValue::wrapToColumnConst(converted), result_type));
        result_constant_node->getSourceExpression() = limit_offset_constant_node->getSourceExpression();
        expression_node = std::move(result_constant_node);
    };

    // We support limit in the range [INT64_MIN, UINT64_MAX] for integral limit or (0, 1) for fractional limit
    // Consider the nonnegative limit case first as they are more common
    {
        auto uint_type = make_intrusive<DataTypeUInt64>();
        if (ColumnPtr converted = convertColumnToTypeOrNull(value, value_type, uint_type))
        {
            make_result(converted, uint_type);
            return;
        }
    }

    // If we are here, then the number is either negative or outside the supported range or float
    // Consider the negative limit value case
    {
        auto int_type = make_intrusive<DataTypeInt64>();
        if (ColumnPtr converted = convertColumnToTypeOrNull(value, value_type, int_type))
        {
            make_result(converted, int_type);
            return;
        }
    }

    {
        auto float_type = make_intrusive<DataTypeFloat64>();
        if (ColumnPtr converted = convertColumnToTypeOrNull(value, value_type, float_type))
        {
            if (auto value_float = converted->getFloat64(0); value_float < 1 && value_float > 0)
            {
                make_result(converted, float_type);
                return;
            }
        }
    }

    throw Exception(ErrorCodes::INVALID_LIMIT_EXPRESSION,
        "The value {} of {} expression is not representable as UInt64 or Int64 or Float64 in the range (0, 1)",
        applyVisitor(FieldVisitorToString(), limit_offset_constant_node->getValue()) , expression_description);
}

static bool hasTableExpressionNode(const QueryTreeNodePtr & node)
{
    if (isTableExpressionNodeType(node->getNodeType()))
        return true;

    /// The analysis replaces a scalar subquery with a constant whose source expression is the subquery.
    if (const auto * constant = node->as<ConstantNode>(); constant && constant->hasSourceExpression()
        && hasTableExpressionNode(constant->getSourceExpression()))
        return true;

    for (const auto & child : node->getChildren())
        if (child && hasTableExpressionNode(child))
            return true;

    return false;
}

static void validateStreamColumnNamesOfTable(const StorageSnapshotPtr & storage_snapshot)
{
    /// Table should not contain stream columns in schema.
    for (const auto & table_column : storage_snapshot->metadata->getColumns())
        if (isStreamColumnName(table_column.name))
            throw Exception(ErrorCodes::ILLEGAL_STREAM,
                "Table {} has a column '{}', which is the name of a stream column, so it cannot be read with WATERMARK or PROCTIME",
                storage_snapshot->storage.getStorageID().getFullNameNotQuoted(),
                table_column.name);
}

static void validateWatermarkClause(
    const TimeSettings & time_settings,
    const StorageSnapshotPtr & storage_snapshot,
    IdentifierResolveScope & scope)
{
    const auto & columns = storage_snapshot->metadata->getColumns();

    /// Watermark target column must exist in table.
    const auto column = columns.tryGetColumn(GetColumnsOptions::AllPhysical, time_settings.event_time_column);
    if (!column)
        throw Exception(ErrorCodes::ILLEGAL_STREAM, "WATERMARK column '{}' not found in table {}", time_settings.event_time_column, storage_snapshot->storage.getStorageID().getFullNameNotQuoted());

    if (!isDateOrDate32OrDateTimeOrDateTime64(column->type))
        throw Exception(ErrorCodes::ILLEGAL_STREAM, "WATERMARK column '{}' must be of Date, Date32, DateTime or DateTime64 type, got {}", time_settings.event_time_column, column->type->getName());

    /// Watermark expression's result type must match the column type.
    auto dummy_storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, storage_snapshot->metadata->getColumns());
    auto dummy_table_node = std::make_shared<TableNode>(std::move(dummy_storage), scope.context);
    auto expression_node = buildQueryTree(time_settings.watermark_expression, scope.context);
    if (hasTableExpressionNode(expression_node))
        throw Exception(ErrorCodes::ILLEGAL_STREAM, "WATERMARK expression cannot contain a subquery or a table");
    QueryAnalyzer(/*only_analyze=*/true).resolve(expression_node, dummy_table_node, scope.context);

    auto expression_type = expression_node->getResultType();
    if (!expression_type->equals(*column->type))
        throw Exception(ErrorCodes::ILLEGAL_STREAM, "WATERMARK expression result type {} does not match column '{}' type {}", expression_type->getName(), time_settings.event_time_column, column->type->getName());

    /// A SQL UDF is inlined, and a table on the right side of `IN` is resolved, only by the analysis.
    if (hasTableExpressionNode(expression_node))
        throw Exception(ErrorCodes::ILLEGAL_STREAM, "WATERMARK expression cannot contain a subquery or a table");

    /// After the analysis, the `unnest` alias is named `arrayJoin`.
    if (hasAggregateFunctionNodes(expression_node) || hasWindowFunctionNodes(expression_node)
        || hasFunctionNode(expression_node, "arrayJoin"))
        throw Exception(ErrorCodes::ILLEGAL_STREAM,
            "WATERMARK expression is computed for each row, so it cannot contain aggregate functions, window functions or arrayJoin");
}

static void validateStreamIsUnboundedAndOrdered(const StreamSettings & stream_settings, std::string_view clauses)
{
    if (!stream_settings.subscribe_for_updates)
        throw Exception(ErrorCodes::ILLEGAL_STREAM, "{} are not supported for a BOUNDED stream", clauses);

    if (stream_settings.unordered)
        throw Exception(ErrorCodes::ILLEGAL_STREAM, "{} are not supported for an UNORDERED stream", clauses);
}

static void validateWindowSettings(
    const StreamSettings & stream_settings,
    const StorageSnapshotPtr & storage_snapshot)
{
    const auto time_attribute_type = tryGetTimeAttributeType(stream_settings, storage_snapshot);
    if (!time_attribute_type)
        throw Exception(ErrorCodes::ILLEGAL_STREAM, "TUMBLE and HOP are supported only for a stream with WATERMARK or PROCTIME");

    PaneGrid::create(*stream_settings.window, *time_attribute_type);
}

void QueryAnalyzer::validateTableExpressionModifiers(const QueryTreeNodePtr & table_expression_node, IdentifierResolveScope & scope)
{
    auto * table_node = table_expression_node->as<TableNode>();
    auto * table_function_node = table_expression_node->as<TableFunctionNode>();
    auto * query_node = table_expression_node->as<QueryNode>();
    auto * union_node = table_expression_node->as<UnionNode>();

    if (!table_node && !table_function_node && !query_node && !union_node)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
        "Unexpected table expression. Expected table, table function, query or union node. Table node: {}, scope node: {}",
        table_expression_node->formatASTForErrorMessage(),
        scope.scope_node->formatASTForErrorMessage());

    if (table_node || table_function_node)
    {
        auto table_expression_modifiers = table_node ? table_node->getTableExpressionModifiers() : table_function_node->getTableExpressionModifiers();

        if (table_expression_modifiers.has_value())
        {
            const auto & storage = table_node ? table_node->getStorage() : table_function_node->getStorage();
            if (table_expression_modifiers->hasFinal() && !storage->supportsFinal())
                throw Exception(ErrorCodes::ILLEGAL_FINAL,
                    "Storage {} doesn't support FINAL",
                    storage->getName());

            if (table_expression_modifiers->hasSampleSizeRatio() && !storage->supportsSampling())
                throw Exception(ErrorCodes::SAMPLING_NOT_SUPPORTED,
                    "Storage {} doesn't support sampling",
                    storage->getStorageID().getFullNameNotQuoted());

            if (table_expression_modifiers->hasStream())
            {
                if (table_expression_modifiers->hasFinal() || table_expression_modifiers->hasSampleSizeRatio() || table_expression_modifiers->hasSampleOffsetRatio())
                    throw Exception(ErrorCodes::SYNTAX_ERROR, "STREAM is not compatible with other table expression modifiers (FINAL or SAMPLE)");

                if (scope.context && !scope.context->getSettingsRef()[Setting::enable_streaming_queries])
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Streaming Queries are an experimental feature. Set `enable_streaming_queries = 1` to enable");

                if (!storage->supportsStreaming())
                    throw Exception(ErrorCodes::ILLEGAL_STREAM, "Storage {} doesn't support STREAM", storage->getName());

                const auto & stream_settings = table_expression_modifiers->getStreamSettings();
                const auto & storage_snapshot = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();

                if (stream_settings->time)
                {
                    validateStreamIsUnboundedAndOrdered(*stream_settings, "WATERMARK and PROCTIME");
                    validateStreamColumnNamesOfTable(storage_snapshot);

                    if (isEventTimeStream(*stream_settings))
                        validateWatermarkClause(*stream_settings->time, storage_snapshot, scope);
                }

                if (stream_settings->window)
                {
                    validateStreamIsUnboundedAndOrdered(*stream_settings, "TUMBLE and HOP");
                    validateWindowSettings(*stream_settings, storage_snapshot);
                }
            }
        }
    }
}

QueryAnalyzer::MaxOrdinaryExpressionsResult QueryAnalyzer::recursivelyCollectMaxOrdinaryExpressions(QueryTreeNodePtr & node, QueryTreeNodes & into)
{
    checkStackSize();

    if (const auto * column_node = node->as<ColumnNode>())
    {
        /// A lambda parameter is not a valid GROUP BY key: report its binding lambda instead.
        if (auto column_source = column_node->getColumnSourceOrNull();
            column_source && column_source->getNodeType() == QueryTreeNodeType::LAMBDA_ARGS)
            return {false, {column_source.get()}, 0};

        into.push_back(node);
        return {false, {}, 1};
    }

    /// A lambda is never a key itself: keys come from its body, where its own parameters are bound.
    if (auto * lambda_node = node->as<LambdaNode>())
    {
        auto body_result = recursivelyCollectMaxOrdinaryExpressions(lambda_node->getExpression(), into);
        body_result.referenced_lambda_arguments.erase(&lambda_node->getArguments());
        return body_result;
    }

    auto * function = node->as<FunctionNode>();

    if (!function)
        return {false, {}, 0};

    // We don't need to have GROUPING under GROUP BY ALL, so we treat GROUPING
    // as an aggregate function for GROUP BY ALL expansion
    if (function->isAggregationCall() || function->isWindowCall() || Poco::icompare(function->getFunctionName(), "grouping") == 0 || tryGetStreamColumnOfFunctionNode(node))
        return {true, {}, 0};

    UInt64 pushed_children = 0;
    bool has_aggregate = false;
    std::unordered_set<const IQueryTreeNode *> referenced_lambda_arguments;

    for (auto & child : function->getArguments().getNodes())
    {
        auto child_result = recursivelyCollectMaxOrdinaryExpressions(child, into);
        has_aggregate |= child_result.has_aggregate;
        pushed_children += child_result.pushed_children;
        referenced_lambda_arguments.merge(child_result.referenced_lambda_arguments);
    }

    /// Without aggregates or unbound lambda parameters below it, the current function replaces its
    /// arguments as a single key.
    if (!has_aggregate && referenced_lambda_arguments.empty())
    {
        for (UInt64 i = 0; i < pushed_children; i++)
            into.pop_back();

        into.push_back(node);
        pushed_children = 1;
    }

    return {has_aggregate, std::move(referenced_lambda_arguments), pushed_children};
}

/** Expand GROUP BY ALL by extracting all the SELECT-ed expressions that are not aggregate functions.
  *
  * For a special case that if there is a function having both aggregate functions and other fields as its arguments,
  * the `GROUP BY` keys will contain the maximum non-aggregate fields we can extract from it.
  *
  * Example:
  * SELECT substring(a, 4, 2), substring(substring(a, 1, 2), 1, count(b)) FROM t GROUP BY ALL
  * will expand as
  * SELECT substring(a, 4, 2), substring(substring(a, 1, 2), 1, count(b)) FROM t GROUP BY substring(a, 4, 2), substring(a, 1, 2)
  */
void QueryAnalyzer::expandGroupByAll(QueryNode & query_tree_node_typed)
{
    if (!query_tree_node_typed.isGroupByAll())
        return;

    auto & group_by_nodes = query_tree_node_typed.getGroupBy().getNodes();
    auto & projection_list = query_tree_node_typed.getProjection();

    for (auto & node : projection_list.getNodes())
        recursivelyCollectMaxOrdinaryExpressions(node, group_by_nodes);
    query_tree_node_typed.setIsGroupByAll(false);
}

void QueryAnalyzer::expandOrderByAll(QueryNode & query_tree_node_typed, const QueryTreeNodes & projection_nodes, const Settings & settings)
{
    if (!settings[Setting::enable_order_by_all] || !query_tree_node_typed.isOrderByAll())
        return;

    auto * all_node = query_tree_node_typed.getOrderBy().getNodes()[0]->as<SortNode>();
    if (!all_node)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Select analyze for not sort node.");

    auto list_node = std::make_shared<ListNode>();
    list_node->getNodes().reserve(projection_nodes.size());

    for (const auto & node : projection_nodes)
    {
        /// Detect and reject ambiguous statements:
        /// E.g. for a table with columns "all", "a", "b":
        /// - SELECT all, a, b ORDER BY all;        -- should we sort by all columns in SELECT or by column "all"?
        /// - SELECT a, b AS all ORDER BY all;      -- like before but "all" as alias
        /// - SELECT func(...) AS all ORDER BY all; -- like before but "all" as function
        /// - SELECT a, b ORDER BY all;             -- tricky in other way: does the user want to sort by columns in SELECT clause or by not SELECTed column "all"?

        auto resolved_expression_it = resolved_expressions.find(node);
        if (resolved_expression_it != resolved_expressions.end())
        {
            auto projection_names = resolved_expression_it->second;
            if (projection_names.size() != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Expression nodes list expected 1 projection names. Actual: {}",
                                projection_names.size());
            if (boost::iequals(projection_names[0], "all"))
                throw Exception(ErrorCodes::UNEXPECTED_EXPRESSION,
                                "Cannot use ORDER BY ALL to sort a column with name 'all', please disable setting `enable_order_by_all` and try again");
        }

        auto sort_node = std::make_shared<SortNode>(node, all_node->getSortDirection(), all_node->getNullsSortDirection());
        list_node->getNodes().push_back(sort_node);
    }

    query_tree_node_typed.getOrderByNode() = list_node;
    query_tree_node_typed.setIsOrderByAll(false);
}

void QueryAnalyzer::expandLimitByAll(QueryNode & query_tree_node_typed, const QueryTreeNodes & projection_nodes)
{
    if (!query_tree_node_typed.isLimitByAll())
        return;

    if (!query_tree_node_typed.hasLimitByLimit())
    {
        throw Exception(ErrorCodes::SYNTAX_ERROR,
            "LIMIT BY ALL requires a limit expression. Use LIMIT n BY ALL");
    }

    auto & limit_by_nodes = query_tree_node_typed.getLimitBy().getNodes();

    limit_by_nodes.clear();
    limit_by_nodes.reserve(projection_nodes.size());

    for (const auto & projection_node : projection_nodes)
    {
        if (hasAggregateFunctionNodes(projection_node))
            continue;

        limit_by_nodes.push_back(projection_node->clone());

        /// The clone must resolve its named windows from the same definitions as the projection item it is made from.
        if (hasNamedWindowSnapshots())
            copyNamedWindowSnapshots(projection_node, limit_by_nodes.back());
    }

    if (limit_by_nodes.empty())
    {
        throw Exception(ErrorCodes::SYNTAX_ERROR,
            "LIMIT BY ALL requires at least one non-aggregate expression in SELECT");
    }

    query_tree_node_typed.setIsLimitByAll(false);
}

namespace
{

bool isStateOf(const DataTypes & argument_types, const String & name, NullsAction action, const Array & parameters)
{
    if (argument_types.size() != 1)
        return false;
    const auto * state_type = typeid_cast<const DataTypeAggregateFunction *>(argument_types[0].get());
    if (!state_type)
        return false;

    AggregateFunctionProperties properties;
    auto function = AggregateFunctionFactory::instance().get(name, action, state_type->getArgumentsDataTypes(), parameters, properties);
    return function->haveSameStateRepresentation(*state_type->getFunction());
}

}

std::string QueryAnalyzer::rewriteAggregateFunctionNameIfNeeded(
    const std::string & aggregate_function_name,
    NullsAction action,
    const DataTypes & argument_types,
    const Array & parameters,
    const ContextPtr & context)
{
    std::string result_aggregate_function_name = aggregate_function_name;
    auto aggregate_function_name_lowercase = Poco::toLower(aggregate_function_name);

    const auto & settings = context->getSettingsRef();

    if (aggregate_function_name_lowercase == "countdistinct")
    {
        result_aggregate_function_name = settings[Setting::count_distinct_implementation];
    }
    else if (
        aggregate_function_name_lowercase == "countifdistinct"
        || (settings[Setting::rewrite_count_distinct_if_with_count_distinct_implementation]
            && aggregate_function_name_lowercase == "countdistinctif"))
    {
        result_aggregate_function_name = settings[Setting::count_distinct_implementation];
        result_aggregate_function_name += "If";
    }
    else
    {
        /// A function called with a state of itself as the single argument merges the states: `sum(state)` is `sumMerge(state)`,
        /// and `sumIf(state, cond)` is `sumMergeIf(state, cond)`. It is decided by the name written in the query, and the rest
        /// is done for the name with the combinator, so the result is the same as if the combinator was written in the query.
        /// The node gets the name of the created function, so the passes, the shards of a distributed query and
        /// the repeated analysis see the name with the combinator, for which nothing is done here.
        /// `count(DISTINCT state)` above is another function, not `count` with the -Distinct combinator.
        if (settings[Setting::implicit_merge_of_aggregate_function_states])
            if (auto name_with_merge
                = AggregateFunctionFactory::instance().tryGetNameWithMergeOfStates(aggregate_function_name, action, argument_types))
                result_aggregate_function_name = std::move(*name_with_merge);

        if (Poco::toLower(result_aggregate_function_name).ends_with("ifdistinct"))
        {
            /// Replace aggregateFunctionIfDistinct into aggregateFunctionDistinctIf to make execution more optimal
            size_t prefix_length = result_aggregate_function_name.size() - strlen("ifdistinct");
            result_aggregate_function_name = result_aggregate_function_name.substr(0, prefix_length) + "DistinctIf";
        }
    }

    /// Drop -Distinct when duplicates do not change the result, so there is no need to build a set of distinct values.
    /// Only -Distinct and -DistinctIf at the end are dropped: `minDistinctState` keeps its state format.
    /// A `LowCardinality` argument is kept with -Distinct: it adds each used dictionary value once,
    /// while the function without -Distinct would make a full copy of the column without `LowCardinality`.
    /// Secondary queries keep the names chosen by the initiator, which can be an older server expecting -Distinct states.
    bool has_low_cardinality_argument = std::ranges::any_of(argument_types, [](const DataTypePtr & type) { return type->lowCardinality(); });
    bool is_secondary_query = context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY;
    if (settings[Setting::optimize_redundant_distinct_in_aggregate_functions] && !has_low_cardinality_argument && !is_secondary_query)
    {
        for (std::string_view suffix : {"DistinctIf", "Distinct"})
        {
            if (!result_aggregate_function_name.ends_with(suffix))
                continue;

            /// The properties of the function without -Distinct. They depend on the arguments for the function `merge`:
            /// `mergeDistinct(state)` is rewritten as `uniqMergeDistinct(state)` for a state of `uniq`.
            String name_without_distinct = result_aggregate_function_name;
            name_without_distinct.erase(result_aggregate_function_name.size() - suffix.size(), strlen("Distinct"));
            auto properties = AggregateFunctionFactory::instance().tryGetProperties(name_without_distinct, action, argument_types);
            if (properties && properties->ignores_identical_values)
                result_aggregate_function_name = std::move(name_without_distinct);
            break;
        }
    }

    static constexpr std::array<std::string_view, 4> suffixes_to_replace = {"MergeState", "Merge", "State", "If"};

    /// Must be idempotent: shards and parallel replicas resolve the rewritten names (`sumOrNullIf`) again.
    auto is_already_rewritten = [&](std::string_view suffix)
    {
        if (!result_aggregate_function_name.ends_with("OrNull" + String(suffix)))
            return false;
        if (suffix != "MergeState" && suffix != "Merge")
            return true;
        /// `-Merge` over states of another function (e.g. stored `sumOrNullOrNull` states) is still rewritten.
        auto nested_name = result_aggregate_function_name.substr(0, result_aggregate_function_name.size() - suffix.size());
        return isStateOf(argument_types, nested_name, action, parameters);
    };
    bool need_add_or_null = settings[Setting::aggregate_functions_null_for_empty] && !result_aggregate_function_name.ends_with("OrNull")
        && std::ranges::none_of(suffixes_to_replace, is_already_rewritten);
    if (need_add_or_null)
    {
        /// The properties depend on the arguments for the function `merge`: `merge(state)` is rewritten as `countMerge(state)`
        /// for a state of `count`, and as `sumMerge(state)` for a state of `sum`.
        auto properties = AggregateFunctionFactory::instance().tryGetProperties(result_aggregate_function_name, action, argument_types);
        if (!properties || !properties->returns_default_when_only_null)
            result_aggregate_function_name += "OrNull";
    }

    /** Move -OrNull suffix ahead, this should execute after add -OrNull suffix.
      * Used to rewrite aggregate functions with -OrNull suffix in some cases.
      * Example: sumIfOrNull.
      * Result: sumOrNullIf.
      */
    if (result_aggregate_function_name.ends_with("OrNull"))
    {
        auto function_properies
            = AggregateFunctionFactory::instance().tryGetProperties(result_aggregate_function_name, action, argument_types);
        if (function_properies && !function_properies->returns_default_when_only_null)
        {
            size_t function_name_size = result_aggregate_function_name.size();

            for (const auto & suffix : suffixes_to_replace)
            {
                auto suffix_string_value = String(suffix);
                auto suffix_to_check = suffix_string_value + "OrNull";

                if (!result_aggregate_function_name.ends_with(suffix_to_check))
                    continue;

                auto base_name = result_aggregate_function_name.substr(0, function_name_size - suffix_to_check.size());

                /// sumMergeOrNull consumes sum states, sumOrNullMerge consumes sumOrNull states
                if ((suffix == "MergeState" || suffix == "Merge") && isStateOf(argument_types, base_name, action, parameters))
                    break;

                /// The function `merge` consumes states as the -Merge combinator: `mergeStateOrNull` is `sumMergeStateOrNull`.
                if (suffix == "State" && base_name == "merge")
                    break;

                result_aggregate_function_name = std::move(base_name);
                result_aggregate_function_name += "OrNull";
                result_aggregate_function_name += suffix_string_value;

                break;
            }
        }
    }

    /// The function can become a function of the state only after it is rewritten above: `count(DISTINCT state)` is
    /// `uniqExact(state)`, and `any(state)` is `anyOrNull(state)` with `aggregate_functions_null_for_empty`.
    /// The states are merged in this case as well: the function is resolved again by its new name (see above),
    /// which is the name written in the query then, and the result must not differ.
    /// The name with the combinator is rewritten the same way as if it was written in the query.
    if (settings[Setting::implicit_merge_of_aggregate_function_states])
        if (auto name_with_merge
            = AggregateFunctionFactory::instance().tryGetNameWithMergeOfStates(result_aggregate_function_name, action, argument_types))
            return rewriteAggregateFunctionNameIfNeeded(*name_with_merge, action, argument_types, parameters, context);

    return result_aggregate_function_name;
}

/** Resolve identifier from scope aliases.
  *
  * Resolve strategy:
  * 1. Try to find identifier first part in the corresponding alias table.
  * 2. If alias is registered in current expressions that are in resolve process and if top expression is not part of bottom expression with the same alias subtree
  * it may be cyclic aliases.
  * In that case return nullptr and allow to continue identifier resolution in other places.
  * TODO: If following identifier resolution fails throw an CYCLIC_ALIASES exception.
  *
  * This is special scenario where identifier has name the same as alias name in one of its parent expressions including itself.
  * In such case we cannot resolve identifier from aliases because of recursion. It is client responsibility to register and deregister alias
  * names during expressions resolve.
  *
  * Below cases should work:
  * Example:
  * SELECT id AS id FROM test_table;
  * SELECT value.value1 AS value FROM test_table;
  * SELECT (id + 1) AS id FROM test_table;
  * SELECT (1 + (1 + id)) AS id FROM test_table;
  *
  * Below cases should throw cyclic aliases exception:
  * SELECT (id + b) AS id, id as b FROM test_table;
  * SELECT (1 + b + 1 + id) AS id, b as c, id as b FROM test_table;
  *
  * 3. Depending on IdentifierLookupContext select IdentifierResolveScope to resolve aliased expression.
  * 4. Clone query tree of aliased expression (do not clone table expression from join tree).
  * 5. Resolve the node. It is important in case of compound expressions.
  * Example: SELECT value.a, cast('(1)', 'Tuple(a UInt64)') AS value;
  *
  * Special case if node is identifier node.
  * Example: SELECT value, id AS value FROM test_table;
  *
  * Add node in current scope expressions in resolve process stack.
  * Try to resolve identifier.
  * If identifier is resolved, depending on lookup context, erase entry from expression or lambda map. Check QueryExpressionsAliasVisitor documentation.
  * Pop node from current scope expressions in resolve process stack.
  *
  * 6. Save aliased expression result type for typo correction.
  * 7. If identifier is compound and identifier lookup is in expression context, use `tryResolveIdentifierFromCompoundExpression`.
  */
IdentifierResolveResult QueryAnalyzer::tryResolveIdentifierFromAliases(const IdentifierLookup & identifier_lookup,
    IdentifierResolveScope & scope,
    IdentifierResolveContext identifier_resolve_context)
{
    const auto & identifier_bind_part = identifier_lookup.identifier.front();

    /// Table aliases are single-part names, so a compound table identifier can only be `database.table`.
    if (identifier_lookup.isTableExpressionLookup() && identifier_lookup.identifier.isCompound())
        return {};

    auto * it = scope.aliases.find(identifier_lookup, ScopeAliases::FindOption::FIRST_NAME);
    if (it == nullptr)
        return {};

    auto * scope_to_resolve_alias_expression = &scope;
    HiddenExpressionArguments hidden_lambda_arguments;
    if (identifier_resolve_context.scope_to_resolve_alias_expression)
    {
        scope_to_resolve_alias_expression = identifier_resolve_context.scope_to_resolve_alias_expression;
        hideLambdaArgumentsShadowingAliasExpression(
            *scope_to_resolve_alias_expression,
            scope,
            hidden_lambda_arguments,
            identifier_resolve_context.allow_to_resolve_niladic_functions);
    }

    QueryTreeNodePtr alias_node = *it;

    if (!alias_node)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Node with alias {} is not valid. In scope {}",
            identifier_bind_part,
            scope.scope_node->formatASTForErrorMessage());


    auto node_type = alias_node->getNodeType();

    if (!identifier_lookup.isTableExpressionLookup())
    {
        alias_node = alias_node->clone();
        scope_to_resolve_alias_expression->aliases.node_to_remove_aliases.push_back(alias_node);

        /// The clone must resolve its named windows from the same definitions as the aliased expression, see `resolveQuery`.
        if (hasNamedWindowSnapshots())
            copyNamedWindowSnapshots(*it, alias_node);
    }

    /* Do not use alias to resolve identifier when it's part of aliased expression. This is required to support queries like:
     * 1. SELECT dummy + 1 AS dummy
     * 2. SELECT avg(a) OVER () AS a, id FROM test
     */
    if (scope.expressions_in_resolve_process_stack.getExpressionWithAlias(identifier_bind_part) != nullptr)
    {
        /* This is an important fallback in the identifier resolution. In the case of transitive aliases,
         * we may end up in the situation when we try to resolve the same expression, but it's not a cycle.
         * Example: WITH path('clickhouse.com/a/b/c') AS x SELECT x AS path;
         * Here, identifier `x` would be resolved one time as a projection column and one time during `path`
         * function lookup. The second lookup must fail here to break the alias cycle.
         */
        return {};
    }

    /// Resolve expression if necessary
    if (node_type == QueryTreeNodeType::IDENTIFIER)
    {
        auto & alias_identifier_node = alias_node->as<IdentifierNode &>();
        auto identifier = alias_identifier_node.getIdentifier();
        IdentifierLookup alias_identifier_lookup{identifier, identifier_lookup.lookup_context};
        if (alias_node->hasOriginalAST())
            alias_identifier_lookup.original_ast_node = alias_node->getOriginalAST();

        IdentifierResolveResult lookup_result;
        {
            scope_to_resolve_alias_expression->pushExpressionNode(alias_node);
            SCOPE_EXIT({ scope_to_resolve_alias_expression->popExpressionNode(); });
            lookup_result = tryResolveIdentifier(alias_identifier_lookup, *scope_to_resolve_alias_expression, identifier_resolve_context);
        }

        /** The niladic-function fallback of `tryResolveIdentifier` is gated on the initial context, so that
          * it stays the last resort of the whole scope walk instead of firing at every parent scope. Here the
          * walk for the alias body is over, so the fallback applies: a bare identifier bound to an alias
          * resolves the same way the identifier itself would (`WITH currentDatabase AS n SELECT n`), matching
          * the resolution of identifiers inside `FUNCTION` alias bodies.
          */
        if (!lookup_result.resolved_identifier
            && alias_identifier_lookup.isExpressionLookup()
            && identifier_resolve_context.allow_to_resolve_niladic_functions)
        {
            const auto & function_name = alias_identifier_lookup.identifier.getFullName();
            auto function_resolver = FunctionFactory::instance().tryGet(function_name, scope_to_resolve_alias_expression->context,
                scope_to_resolve_alias_expression->isCaseInsensitiveSyntaxEnabled() ? FunctionFactory::Case::Insensitive : FunctionFactory::Case::Sensitive);
            if (function_resolver && function_resolver->allowsOmittingParentheses())
            {
                lookup_result.resolved_identifier = resolveNiladicFunction(function_name, function_resolver, *scope_to_resolve_alias_expression);
                lookup_result.resolve_place = IdentifierResolvePlace::NILADIC_FUNCTION;
            }
        }

        if (!lookup_result.resolved_identifier)
        {
            // Resolve may succeed in another place or scope
            return {};
        }

        alias_node = lookup_result.resolved_identifier;
    }
    else if (node_type == QueryTreeNodeType::FUNCTION)
    {
        resolveExpressionNode(alias_node, *scope_to_resolve_alias_expression, false /*allow_lambda_expression*/, false /*allow_table_expression*/, false /*ignore_alias*/, identifier_resolve_context.allow_to_resolve_niladic_functions);
    }
    else if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
    {
        if (identifier_resolve_context.allow_to_resolve_subquery_during_identifier_resolution)
            resolveExpressionNode(alias_node, *scope_to_resolve_alias_expression, false /*allow_lambda_expression*/, identifier_lookup.isTableExpressionLookup() /*allow_table_expression*/);
    }

    if (identifier_lookup.isExpressionLookup() && alias_node)
    {
        // Do not collect result rype in case of untuple() expression
        if (alias_node->getNodeType() != QueryTreeNodeType::LIST)
        {
            // Remember resolved type for typo correction
            scope_to_resolve_alias_expression->aliases.alias_name_to_expression_type[identifier_bind_part] = alias_node->getResultType();
        }
    }

    if (identifier_lookup.identifier.isCompound() && alias_node)
    {
        if (identifier_lookup.isExpressionLookup())
        {
            if (auto resolved_identifier = identifier_resolver.tryResolveIdentifierFromCompoundExpression(
                identifier_lookup,
                1 /*identifier_bind_size*/,
                alias_node,
                {} /* compound_expression_source */,
                scope,
                identifier_resolve_context.allow_to_check_join_tree /* can_be_not_found */))
            {
                scope.used_alias_names.insert(identifier_bind_part);
                return { .resolved_identifier = resolved_identifier, .resolve_place = IdentifierResolvePlace::ALIASES };
            }
            return {};
        }
        if (identifier_lookup.isFunctionLookup())
        {
            throw Exception(
                ErrorCodes::UNKNOWN_IDENTIFIER,
                "Compound identifier '{}' cannot be resolved as function. In scope {}",
                identifier_lookup.identifier.getFullName(),
                scope.scope_node->formatASTForErrorMessage());
        }
    }

    /// Record that some identifier was actually resolved through this alias
    /// (used by the check for multiple expressions with the same alias, see resolveQuery).
    /// Tentative lookups that fall back to another resolution path return earlier and are not recorded.
    if (alias_node)
        scope.used_alias_names.insert(identifier_bind_part);

    return { .resolved_identifier = alias_node, .resolve_place = IdentifierResolvePlace::ALIASES };
}

/* Try to resolve identifier as Common Table Expression (CTE)
 *
 * CTE is set to be MATERIALIZED, the corresponding CTE subquery is resolved and
 * replaced with table node in the CTE map.
 */
IdentifierResolveResult QueryAnalyzer::tryResolveIdentifierFromCTE(
    const IdentifierLookup & identifier_lookup,
    IdentifierResolveScope & scope
)
{
    auto full_name = identifier_lookup.identifier.getFullName();
    auto cte_nodes_it = scope.cte_name_to_query_node.find(full_name);
    if (cte_nodes_it == scope.cte_name_to_query_node.end())
        return {};

    /// CTE may reference table expressions with the same name, e.g.:
    ///
    /// WITH test1 AS (SELECT * FROM test1) SELECT * FROM test1;
    ///
    /// Since recursive CTEs are handled in different place, `test1` identifier inside of CTE
    /// references to table <default database name>.test1.
    /// This means that the example above is equivalent to the following query:
    ///
    /// SELECT * FROM test1;
    ///
    /// To accomplish this behaviour it's not allowed to resolve identifiers to
    /// CTE that is being resolved.
    ///
    /// With `analyzer_compatibility_allow_cte_redefinition` a name can have several definitions; the latest one
    /// not being resolved wins, so a redefinition reads the previous definition and the query body the last one.
    auto & cte_nodes = cte_nodes_it->second;
    /// Every site that marks a scope-map CTE node as being resolved updates both sets. With one definition the check is
    /// structural, so a definition equal to one being resolved in another scope is skipped too.
    const bool several_definitions = cte_nodes.size() > 1;
    auto cte_node_it = std::find_if(cte_nodes.rbegin(), cte_nodes.rend(), [this, several_definitions](const QueryTreeNodePtr & node)
    {
        if (several_definitions)
            return !cte_definitions_in_resolve_process.contains(node.get());
        return !ctes_in_resolve_process.contains(node);
    });
    if (cte_node_it == cte_nodes.rend())
        return {};

    auto & cte_node = *cte_node_it;
    auto * query_node = cte_node->as<QueryNode>();
    auto * union_node = cte_node->as<UnionNode>();

    bool is_materialized_cte = (query_node && query_node->isMaterialized()) || (union_node && union_node->isMaterialized());
    if (is_materialized_cte)
    {
        if (scope.context->getSettingsRef()[Setting::enable_materialized_cte])
        {
            /// Create a TableNode with StorageDummy as placeholder. The subquery stays unresolved.
            /// Resolution and real storage creation happen later in resolveQueryJoinTreeNode.
            auto table_node = std::make_shared<TableNode>(full_name, cte_node, scope.context);
            table_node->setAlias(full_name);

            cte_node = table_node;
        }
        else
        {
            LOG_WARNING(
                getLogger("QueryAnalyzer"),
                "CTE '{}' is declared as MATERIALIZED, but the setting 'enable_materialized_cte' is disabled: "
                "the MATERIALIZED keyword is ignored and the CTE is inlined at each reference",
                full_name);
        }
    }

    return { .resolved_identifier = cte_node, .resolve_place = IdentifierResolvePlace::CTE };
}

/** Try to resolve identifier recursively in parent scopes.
  *
  * If identifier is resolved to expression it must be resolved in the context of the current scope.
  */
IdentifierResolveResult QueryAnalyzer::tryResolveIdentifierInParentScopes(const IdentifierLookup & identifier_lookup, IdentifierResolveScope & scope, IdentifierResolveContext identifier_resolve_context)
{
    /// An `ALIAS` expression is stored SQL: the names of the query that reads the column are not visible in it.
    if (!scope.parent_scope || scope.table_expression_data_for_alias_resolution)
        return {};

    bool initial_scope_is_query = scope.scope_node->getNodeType() == QueryTreeNodeType::QUERY;

    identifier_resolve_context.resolveAliasesAt(&scope);

    /** 1. Nested subqueries cannot access outer subqueries table expressions from JOIN tree because
      * that can prevent resolution of table expression from CTE.
      *
      * Example: WITH a AS (SELECT number FROM numbers(1)), b AS (SELECT number FROM a) SELECT * FROM a as l, b as r;
      *
      * 2. Allow to check join tree and aliases when resolving lambda body.
      *
      * Example: SELECT arrayMap(x -> test_table.* EXCEPT value, [1,2,3]) FROM test_table;
      */
    if (initial_scope_is_query)
    {
        if (identifier_lookup.isTableExpressionLookup())
        {
            identifier_resolve_context.allow_to_check_join_tree = false;

            /** From parent scopes we can resolve table identifiers only as CTE.
                * Example: SELECT (SELECT 1 FROM a) FROM test_table AS a;
                *
                * During child scope table identifier resolve a, table node test_table with alias a from parent scope
                * is invalid.
                */
            identifier_resolve_context.allow_to_check_aliases = false;
        }

        if (!scope.context->getSettingsRef()[Setting::enable_global_with_statement])
        {
            identifier_resolve_context.allow_to_check_aliases = false;
            identifier_resolve_context.allow_to_check_cte = false;
        }
    }

    identifier_resolve_context.allow_to_check_database_catalog = false;

    auto resolve_result = tryResolveIdentifier(identifier_lookup, *scope.parent_scope, identifier_resolve_context);
    auto & resolved_identifier = resolve_result.resolved_identifier;

    if (!resolved_identifier)
        return {};

    /** From parent scopes we can resolve table identifiers only as CTE (except the case when initial scope is not query).
        * Example: SELECT (SELECT 1 FROM a) FROM test_table AS a;
        *
        * During table identifier resolution `a` in (SELECT 1 FROM a) scope, table node test_table with alias a from parent scope
        * is invalid.
        * Table identifier can be resolved from aliases or join tree in the parent scope
        * inside of lambda body expression. Example:
        *
        * SELECT map(x > x in a, [1, 2]) FROM numbers(3) as a;
        */
    if (identifier_lookup.isTableExpressionLookup())
    {
        auto * subquery_node = resolved_identifier->as<QueryNode>();
        auto * union_node = resolved_identifier->as<UnionNode>();
        auto * table_node = resolved_identifier->as<TableNode>();

        /// Resolved to CTE in parent scope.
        bool is_cte = (subquery_node && subquery_node->isCTE()) || (union_node && union_node->isCTE()) || (table_node && table_node->isMaterializedCTE());
        /// Resolved to lambda argument.
        bool is_table_from_expression_arguments = resolve_result.isResolvedFromExpressionArguments() &&
            resolved_identifier->getNodeType() == QueryTreeNodeType::TABLE;
        /// Resolved from alias or join tree in the parent scope when initial scope is not query.
        bool is_from_join_tree_or_aliases = !initial_scope_is_query && (resolve_result.isResolvedFromJoinTree() || resolve_result.isResolvedFromAliases());
        bool is_valid_table_expression = is_cte || is_table_from_expression_arguments || is_from_join_tree_or_aliases;

        if (!is_valid_table_expression)
            return {};
        return resolve_result;
    }
    if (identifier_lookup.isFunctionLookup())
        return resolve_result;

    CorrelatedColumnsCollector correlated_columns_collector{resolved_identifier, identifier_resolve_context.scope_to_resolve_alias_expression, node_to_scope_map};
    if (correlated_columns_collector.has() && !scope.context->getSettingsRef()[Setting::allow_correlated_subqueries])
    {
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Resolved identifier '{}' in parent scope to expression '{}' with correlated columns '{}'"
            " (Enable 'allow_correlated_subqueries' setting to allow correlated subqueries execution). In scope {}",
            identifier_lookup.identifier.getFullName(),
            resolved_identifier->formatASTForErrorMessage(),
            fmt::join(correlated_columns_collector.get() | std::views::transform([](const auto & e) { return e->template as<ColumnNode>()->getColumnName(); }), "', '"),
            scope.scope_node->formatASTForErrorMessage());
    }

    return resolve_result;
}

static void correctColumnExpressionType(ColumnNode & column_node, const ContextPtr & context)
{
    if (!column_node.hasExpression())
        return;
    auto & column_expression = column_node.getExpression();
    /// Use getName() comparison instead of equals() because equals() ignores
    /// timezone for DateTime/DateTime64 types, but ALIAS columns with a different
    /// timezone must still be cast to the declared type.
    if (column_node.getColumnType()->getName() == column_expression->getResultType()->getName())
        return;
    column_expression = buildCastFunction(column_expression, column_node.getColumnType(), context, true);
}

QueryTreeNodePtr QueryAnalyzer::resolveNiladicFunction(
    const std::string & function_name, const FunctionOverloadResolverPtr & function_resolver, const IdentifierResolveScope & scope)
{
    FunctionBasePtr function_base;
    if (!function_resolver->isDeterministic() && !function_resolver->isStateful() && function_resolver->isDeterministicInScopeOfQuery())
    {
        /// The key `resolveFunction` uses for the call `<name>()`, so that `NOW`, `CURRENT_TIMESTAMP` and `now()` share one value.
        auto hash = std::make_shared<FunctionNode>(function_resolver->getName())->getTreeHash({ .compare_aliases = false });
        bool distributed = function_resolver->isServerConstant() && scope.context->isDistributed();
        auto & cached_function = functions_cache[{hash, distributed}];
        if (!cached_function)
            cached_function = function_resolver->build({});
        else
            function_resolver->checkAccessOnBuild();
        function_base = cached_function;
    }
    else
        function_base = function_resolver->build({});

    auto function_node = std::make_shared<FunctionNode>(function_name);
    function_node->resolveAsFunction(std::move(function_base));
    if (scope.isResolvingAsofJoinExpression())
        return function_node;
    return foldConstantCast(function_node);
}

/** Resolve identifier in scope.
  *
  * If identifier was resolved resolve identified lookup status will be updated.
  *
  * Steps:
  * 1. Register identifier lookup in scope identifier lookup to resolve status table.
  * If entry is already registered and is not resolved, that means that we have cyclic aliases for identifier.
  * Example: SELECT a AS b, b AS a;
  * Try resolve identifier in current scope:
  * 3. Try resolve identifier from expression arguments.
  *
  * If prefer_column_name_to_alias = true.
  * 4. Try to resolve identifier from join tree.
  * 5. Try to resolve identifier from aliases.
  * Otherwise.
  * 4. Try to resolve identifier from aliases.
  * 5. Try to resolve identifier from join tree.
  *
  * 6. If it is table identifier lookup try to lookup identifier in current scope CTEs.
  *
  * 7. If identifier is not resolved in current scope, try to resolve it in parent scopes.
  * 8. If identifier is not resolved from parent scopes and it is table identifier lookup try to lookup identifier
  * in database catalog.
  *
  * Same is not done for functions because function resolution is more complex, and in case of aggregate functions requires not only name
  * but also argument types, it is responsibility of resolve function method to handle resolution of function name.
  *
  * 9. If identifier was not resolved, or identifier caching was disabled remove it from identifier lookup to resolve status table.
  *
  * It is okay for identifier to be not resolved, in case we want first try to lookup identifier in one context,
  * then if there is no identifier in this context, try to lookup in another context.
  * Example: Try to lookup identifier as expression, if it is not found, lookup as function.
  * Example: Try to lookup identifier as expression, if it is not found, lookup as table.
  */
IdentifierResolveResult QueryAnalyzer::tryResolveIdentifier(const IdentifierLookup & identifier_lookup,
    IdentifierResolveScope & scope,
    IdentifierResolveContext identifier_resolve_context)
{
    auto it = scope.identifier_in_lookup_process.find(identifier_lookup);

    bool already_in_resolve_process = false;
    if (it != scope.identifier_in_lookup_process.end())
    {
        it->second.count++;
        already_in_resolve_process = true;
    }
    else
    {
        auto cached_result = scope.findCachedIdentifier(identifier_lookup, identifier_resolve_context);
        if (cached_result)
        {
            validateSubqueryDepth(cached_result->resolved_identifier, scope.subquery_depth, scope.context->getSettingsRef()[Setting::max_subquery_depth]);
            return *cached_result;
        }

        auto [insert_it, _] = scope.identifier_in_lookup_process.insert({identifier_lookup, IdentifierResolveState()});
        it = insert_it;
    }

    /// The registration is removed also on exception, so that a failed speculative resolution
    /// (see `expandMatchersInsideProjectionExpression`) does not make a later lookup of the identifier look recursive.
    bool lookup_finished = false;
    SCOPE_EXIT({
        if (!lookup_finished)
        {
            auto lookup_it = scope.identifier_in_lookup_process.find(identifier_lookup);
            if (lookup_it != scope.identifier_in_lookup_process.end())
            {
                --lookup_it->second.count;
                if (lookup_it->second.count == 0)
                    scope.identifier_in_lookup_process.erase(lookup_it);
            }
        }
    });

    /// Resolve identifier from current scope

    IdentifierResolveResult resolve_result;
    resolve_result = identifier_resolver.tryResolveIdentifierFromExpressionArguments(identifier_lookup, scope);

    if (!resolve_result.resolved_identifier)
    {
        bool prefer_column_name_to_alias = scope.context->getSettingsRef()[Setting::prefer_column_name_to_alias];

        if (identifier_lookup.isExpressionLookup())
        {
            /* For aliases from ARRAY JOIN we prefer column from join tree:
             * SELECT id FROM ( SELECT ... ) AS subquery ARRAY JOIN [0] AS id INNER JOIN second_table USING (id)
             * In the example, identifier `id` should be resolved into one from USING (id) column.
             */

            auto * alias_it = scope.aliases.find(identifier_lookup, ScopeAliases::FindOption::FULL_NAME);
            if (alias_it && (*alias_it)->getNodeType() == QueryTreeNodeType::COLUMN)
            {
                const auto & column_node = (*alias_it)->as<ColumnNode &>();
                if (column_node.getColumnSource()->getNodeType() == QueryTreeNodeType::ARRAY_JOIN)
                    prefer_column_name_to_alias = true;
            }
        }

        if (unlikely(prefer_column_name_to_alias))
        {
            bool can_check_aliases = identifier_resolve_context.allow_to_check_aliases && !already_in_resolve_process;
            bool ambiguous_in_join_tree = false;

            if (identifier_resolve_context.allow_to_check_join_tree)
            {
                /** A column name that is ambiguous between joined tables but also names an alias resolves to the alias,
                  * as the old analyzer did (`JoinToSubqueryTransformVisitor`, `allow_ambiguous = got_alias`).
                  * Example: SELECT t1.x AS x FROM t1, t2, t3 WHERE ... ORDER BY x
                  */
                bool alias_can_take_over = can_check_aliases
                    && identifier_lookup.isExpressionLookup()
                    && scope.aliases.find(identifier_lookup, ScopeAliases::FindOption::FULL_NAME) != nullptr;

                if (alias_can_take_over)
                {
                    auto tolerant_lookup = identifier_lookup;
                    tolerant_lookup.allow_ambiguous_join_tree_identifier = true;
                    resolve_result = identifier_resolver.tryResolveIdentifierFromJoinTree(tolerant_lookup, scope);
                    ambiguous_in_join_tree = resolve_result.ambiguous_in_join_tree;
                }
                else
                {
                    resolve_result = identifier_resolver.tryResolveIdentifierFromJoinTree(identifier_lookup, scope);
                }
            }

            if (can_check_aliases && !resolve_result.resolved_identifier)
            {
                resolve_result = tryResolveIdentifierFromAliases(identifier_lookup, scope, identifier_resolve_context);
            }

            /// No alias took over: resolve from the join tree again to throw the original `AMBIGUOUS_IDENTIFIER`.
            if (ambiguous_in_join_tree && !resolve_result.resolved_identifier)
                resolve_result = identifier_resolver.tryResolveIdentifierFromJoinTree(identifier_lookup, scope);
        }
        else
        {
            if (identifier_resolve_context.allow_to_check_aliases && !already_in_resolve_process)
                resolve_result = tryResolveIdentifierFromAliases(identifier_lookup, scope, identifier_resolve_context);

            if (!resolve_result.resolved_identifier && identifier_resolve_context.allow_to_check_join_tree)
            {
                resolve_result = identifier_resolver.tryResolveIdentifierFromJoinTree(identifier_lookup, scope);
            }
        }

        if (resolve_result.resolve_place == IdentifierResolvePlace::JOIN_TREE)
        {
            std::stack<IQueryTreeNode *> stack;
            stack.push(resolve_result.resolved_identifier.get());
            while (!stack.empty())
            {
                auto * node = stack.top();
                stack.pop();

                if (auto * column_node = typeid_cast<ColumnNode *>(node))
                    if (column_node->hasExpression())
                    {
                        resolveExpressionNode(column_node->getExpression(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
                        correctColumnExpressionType(*column_node, scope.context);
                    }
            }
        }
    }

    /// Try to resolve identifier from Common Table Expressions (CTE)
    if (!resolve_result.resolved_identifier && identifier_resolve_context.allow_to_check_cte && identifier_lookup.isTableExpressionLookup())
    {
        resolve_result = tryResolveIdentifierFromCTE(identifier_lookup, scope);
    }

    /// Try to resolve identifier from parent scopes
    if (!resolve_result.resolved_identifier)
    {
        resolve_result = tryResolveIdentifierInParentScopes(identifier_lookup, scope, identifier_resolve_context);
    }

    /// Try to resolve table identifier from database catalog
    if (!resolve_result.resolved_identifier && identifier_resolve_context.allow_to_check_database_catalog && identifier_lookup.isTableExpressionLookup())
    {
        resolve_result = IdentifierResolver::tryResolveTableIdentifierFromDatabaseCatalog(
            identifier_lookup.identifier, scope.context, scope.allow_compound_table_identifier_qualification,
            scope.isCaseInsensitiveSyntaxEnabled(), replaced_storage);
    }

    /// Try to resolve identifier as a niladic function (SQL standard functions that allow omitting parentheses)
    if (!resolve_result.resolved_identifier
        && identifier_lookup.isExpressionLookup()
        && identifier_resolve_context.isInitialContext()
        && identifier_resolve_context.allow_to_resolve_niladic_functions)
    {
        const auto & function_factory = FunctionFactory::instance();
        const auto & identifier_name = identifier_lookup.identifier.getFullName();

        auto function_resolver = function_factory.tryGet(identifier_name, scope.context,
            scope.isCaseInsensitiveSyntaxEnabled() ? FunctionFactory::Case::Insensitive : FunctionFactory::Case::Sensitive);

        if (function_resolver && function_resolver->allowsOmittingParentheses())
        {
            resolve_result.resolved_identifier = resolveNiladicFunction(identifier_name, function_resolver, scope);
            resolve_result.resolve_place = IdentifierResolvePlace::NILADIC_FUNCTION;
        }
    }

    lookup_finished = true;
    it->second.count--;
    if (it->second.count == 0)
    {
        scope.identifier_in_lookup_process.erase(it);
        if (resolve_result.resolved_identifier)
            scope.tryCacheIdentifier(identifier_lookup, resolve_result, identifier_resolve_context);
    }

    return resolve_result;
}

/// Resolve query tree nodes functions implementation

/** Qualify column nodes with projection names.
  *
  * Example: SELECT * FROM test_table AS t1, test_table AS t2;
  */
void QueryAnalyzer::qualifyColumnNodesWithProjectionNames(const QueryTreeNodes & column_nodes,
    const TableExpressionNodePtr & table_expression_node,
    const IdentifierResolveScope & scope)
{
    /// Build additional column qualification parts array
    std::vector<std::string> additional_column_qualification_parts;

    if (table_expression_node->hasAlias())
        additional_column_qualification_parts = {table_expression_node->getAlias()};
    else if (const auto * inlined_view_name = getInlinedViewName(table_expression_node.get()))
        additional_column_qualification_parts = {inlined_view_name->getDatabaseName(), inlined_view_name->getTableName()};
    else if (auto * table_node = table_expression_node->as<TableNode>())
    {
        additional_column_qualification_parts = {table_node->getStorageID().getDatabaseName(), table_node->getStorageID().getTableName()};
        if (!table_node->getTemporaryTableName().empty())
            additional_column_qualification_parts = {table_node->getTemporaryTableName()};
        /** A materialized CTE is stored under a randomly generated internal temporary table name.
          * The user refers to it by its visible name, so qualify the columns with that name -
          * otherwise the result header would leak an unstable implementation detail.
          */
        if (table_node->isMaterializedCTE())
            additional_column_qualification_parts = {table_node->getMaterializedCTE()->cte_name};
    }
    else if (auto * table_function_node = table_expression_node->as<TableFunctionNode>();
        table_function_node && table_function_node->isParameterizedView())
    {
        /// A parameterized view has a name of its own, qualify with it exactly like for a `TableNode`.
        const auto & table_storage_id = table_function_node->getStorageID();
        additional_column_qualification_parts = {table_storage_id.getDatabaseName(), table_storage_id.getTableName()};
    }
    else if (auto * query_node = table_expression_node->as<QueryNode>(); query_node && query_node->isCTE())
        additional_column_qualification_parts = {query_node->getCTEName()};
    else if (auto * union_node = table_expression_node->as<UnionNode>(); union_node && union_node->isCTE())
        additional_column_qualification_parts = {union_node->getCTEName()};

    size_t additional_column_qualification_parts_size = additional_column_qualification_parts.size();
    const auto & table_expression_data = scope.getTableExpressionDataOrThrow(table_expression_node);

    /** Compatibility mode that mimics the old analyzer's multiple-joins rewrite
      * (`JoinToSubqueryTransformVisitor` with `multiple_joins_try_to_keep_original_names = false`):
      * when there are two or more JOINs, every matcher-expanded column is unconditionally
      * qualified with a single-part prefix (`<qualifier>.<column>`) regardless of whether the
      * bare name would be ambiguous. The qualifier is the table expression alias, a temporary
      * table name, the bare table name (without database), or a CTE name; if none is available
      * (e.g. an unaliased joined subquery) the column keeps its unqualified name.
      */
    bool force_qualification = scope.joins_count >= 2
        && scope.context->getSettingsRef()[Setting::analyzer_compatibility_multiple_joins_qualify_column_names];

    if (force_qualification)
    {
        std::string forced_qualifier;
        if (table_expression_node->hasAlias())
            forced_qualifier = table_expression_node->getAlias();
        else if (const auto * inlined_view_name = getInlinedViewName(table_expression_node.get()))
            forced_qualifier = inlined_view_name->getTableName();
        else if (auto * table_node = table_expression_node->as<TableNode>())
        {
            /// Same as above: a materialized CTE must be qualified with its visible name,
            /// not the internal temporary table name it is stored under.
            if (table_node->isMaterializedCTE())
                forced_qualifier = table_node->getMaterializedCTE()->cte_name;
            else if (!table_node->getTemporaryTableName().empty())
                forced_qualifier = table_node->getTemporaryTableName();
            else
                forced_qualifier = table_node->getStorageID().getTableName();
        }
        else if (auto * table_function_node = table_expression_node->as<TableFunctionNode>();
            table_function_node && table_function_node->isParameterizedView())
            forced_qualifier = table_function_node->getStorageID().getTableName();
        else if (auto * query_node = table_expression_node->as<QueryNode>(); query_node && query_node->isCTE())
            forced_qualifier = query_node->getCTEName();
        else if (auto * union_node = table_expression_node->as<UnionNode>(); union_node && union_node->isCTE())
            forced_qualifier = union_node->getCTEName();

        for (const auto & column_node : column_nodes)
        {
            const auto & column_name = column_node->as<ColumnNode &>().getColumnName();
            if (forced_qualifier.empty())
                node_to_projection_name.emplace(column_node, column_name);
            else
                node_to_projection_name.emplace(column_node, forced_qualifier + '.' + column_name);
        }

        return;
    }

    /** For each matched column node iterate over additional column qualifications and apply them if column needs to be qualified.
      * To check if column needs to be qualified we check if column name can bind to any other table expression in scope or to scope aliases.
      */
    std::vector<std::string> column_qualified_identifier_parts;

    for (const auto & column_node : column_nodes)
    {
        const auto & column_name = column_node->as<ColumnNode &>().getColumnName();
        column_qualified_identifier_parts = Identifier(column_name).getParts();

        /// Iterate over additional column qualifications and apply them if needed
        for (size_t i = 0; i < additional_column_qualification_parts_size; ++i)
        {
            auto identifier_to_check = Identifier(column_qualified_identifier_parts);
            /// The names of the other table expressions and the aliases are compared lower-cased.
            if (table_expression_data.lower_case_column_keys)
                identifier_to_check.toLowerASCII();
            IdentifierLookup identifier_lookup{identifier_to_check, IdentifierLookupContext::EXPRESSION};
            bool need_to_qualify = table_expression_data.should_qualify_columns;
            if (need_to_qualify)
                need_to_qualify = IdentifierResolver::tryBindIdentifierToTableExpressions(identifier_lookup, table_expression_node, scope);

            if (IdentifierResolver::tryBindIdentifierToAliases(identifier_lookup, scope) || IdentifierResolver::tryBindIdentifierToArrayJoinExpressions(identifier_lookup, scope))
                need_to_qualify = true;

            if (need_to_qualify)
            {
                /** Add last qualification part that was not used into column qualified identifier.
                  * If additional column qualification parts consists from [database_name, table_name].
                  * On first iteration if column is needed to be qualified to qualify it with table_name.
                  * On second iteration if column is needed to be qualified to qualify it with database_name.
                  */
                size_t part_index_to_use_for_qualification = additional_column_qualification_parts_size - i - 1;
                const auto & part_to_use = additional_column_qualification_parts[part_index_to_use_for_qualification];
                column_qualified_identifier_parts.insert(column_qualified_identifier_parts.begin(), part_to_use);
            }
            else
            {
                break;
            }
        }

        auto qualified_node_name = Identifier(column_qualified_identifier_parts).getFullName();
        node_to_projection_name.emplace(column_node, qualified_node_name);
    }
}

/// Build get columns options for matcher
GetColumnsOptions QueryAnalyzer::buildGetColumnsOptions(const MatcherNode & matcher_node_typed, const ContextPtr & context)
{
    UInt8 get_columns_options_kind = GetColumnsOptions::AllPhysicalAndAliases;
    VirtualsKind virtuals_kind = VirtualsKind::None;

    if (matcher_node_typed.isAsteriskMatcher())
    {
        get_columns_options_kind = GetColumnsOptions::Ordinary;

        const auto & settings = context->getSettingsRef();

        if (settings[Setting::asterisk_include_alias_columns])
            get_columns_options_kind |= GetColumnsOptions::Kind::Aliases;

        if (settings[Setting::asterisk_include_materialized_columns])
            get_columns_options_kind |= GetColumnsOptions::Kind::Materialized;

        if (settings[Setting::asterisk_include_virtual_columns])
            virtuals_kind = VirtualsKind::All;
    }

    return GetColumnsOptions(static_cast<GetColumnsOptions::Kind>(get_columns_options_kind)).withVirtuals(virtuals_kind, VirtualsMaterializationPlace::All);
}

/// With `enable_case_insensitive_syntax`: throws `AMBIGUOUS_IDENTIFIER` if a name listed in `COLUMNS`, `EXCEPT` or `REPLACE`
/// matches several columns of one source.
static void checkNamesListedInMatcherAreUnambiguous(
    const MatcherNode & matcher_node, const auto & matched_nodes_with_names, const IdentifierResolveScope & scope)
{
    if (!scope.isCaseInsensitiveSyntaxEnabled())
        return;

    auto check_name = [&](const String & listed_name)
    {
        CaseInsensitiveResolution::findUniqueNameIgnoringCase(
            listed_name, matched_nodes_with_names, scope, [](const auto & node_with_name) -> const String & { return node_with_name.second; });
    };

    for (const auto & identifier : matcher_node.getColumnsIdentifiers())
        check_name(identifier.getFullName());

    for (const auto & transformer : matcher_node.getColumnTransformers().getNodes())
    {
        if (const auto * except_transformer = transformer->as<ExceptColumnTransformerNode>())
            std::ranges::for_each(except_transformer->getExceptColumnNames(), check_name);
        else if (const auto * replace_transformer = transformer->as<ReplaceColumnTransformerNode>())
            std::ranges::for_each(replace_transformer->getReplacementsNames(), check_name);
    }
}

QueryAnalyzer::QueryTreeNodesWithNames QueryAnalyzer::getMatchedColumnNodesWithNames(const QueryTreeNodePtr & matcher_node,
    const TableExpressionNodePtr & table_expression_node,
    const NamesAndTypes & matched_columns,
    IdentifierResolveScope & scope)
{
    auto & matcher_node_typed = matcher_node->as<MatcherNode &>();

    /** Use resolved columns from table expression data in nearest query scope if available.
      * It is important for ALIAS columns to use column nodes with resolved ALIAS expression.
      */
    const AnalysisTableExpressionData * table_expression_data = nullptr;
    const auto * nearest_query_scope = scope.getNearestQueryScope();
    if (nearest_query_scope)
        table_expression_data = &nearest_query_scope->getTableExpressionDataOrThrow(table_expression_node);

    QueryTreeNodes matched_column_nodes;

    for (const auto & column : matched_columns)
    {
        const auto & column_name = column.name;
        const String name_key = CaseInsensitiveResolution::getNameKey(column_name, scope);
        if (!matcher_node_typed.isMatchingColumn(column_name, name_key))
            continue;

        /** A column that `EXCEPT` removes or `REPLACE` substitutes in `resolveMatcher` does not need to be resolved,
          * so the expression of an ALIAS column is not analyzed for `SELECT * EXCEPT (alias_column)`.
          */
        if (table_expression_data && !matcher_node_typed.isColumnDiscardedByTransformers(column_name, name_key))
        {
            if (auto column_node = table_expression_data->tryGetColumnNodeByRealName(column_name))
            {
                matched_column_nodes.emplace_back(std::move(column_node));
                continue;
            }
        }

        matched_column_nodes.emplace_back(std::make_shared<ColumnNode>(column, table_expression_node));
    }

    const auto & qualify_matched_column_nodes_scope = nearest_query_scope ? *nearest_query_scope : scope;
    qualifyColumnNodesWithProjectionNames(matched_column_nodes, table_expression_node, qualify_matched_column_nodes_scope);

    QueryAnalyzer::QueryTreeNodesWithNames matched_column_nodes_with_names;
    matched_column_nodes_with_names.reserve(matched_column_nodes.size());

    for (auto && matched_column_node : matched_column_nodes)
    {
        auto column_name = matched_column_node->as<ColumnNode &>().getColumnName();
        matched_column_nodes_with_names.emplace_back(std::move(matched_column_node), std::move(column_name));
    }

    /// Columns of a table that a SEMI/ANTI JOIN hides are not returned, so they cannot make a name ambiguous.
    if (!IdentifierResolver::isTableExpressionHiddenBySemiAntiJoin(table_expression_node.get(), scope))
        checkNamesListedInMatcherAreUnambiguous(matcher_node_typed, matched_column_nodes_with_names, scope);

    return matched_column_nodes_with_names;
}


/// Columns resolved from a matcher can also be JOIN USING keys, whose type the join changes
/// (the supertype of both sides, and Nullable when an OUTER side makes the data Nullable).
///
/// Unqualified matcher (`*`): the matched column IS the merged USING key of the top join, so it
/// takes that key's type directly.
///
/// Qualified matcher (`t.*`): the matched column is `t`'s own column, so its type must equal what
/// the explicit reference `t.col` resolves to. Rather than inspect the USING joins here, resolve
/// `t.col` through the normal identifier flow and adopt its type. That flow
/// (IdentifierResolver::tryResolveIdentifierFromJoin) follows only the joins `t` participates in,
/// wherever the USING join sits in the tree, applies the same type correction, and registers the
/// changed type in `scope.join_columns_with_changed_types`. So a USING key that `t.col` matches
/// only by name in a join `t` does not take part in is naturally not applied, and no separate
/// participation check or registration is needed.
void QueryAnalyzer::updateMatchedColumnsFromJoinUsing(
    QueryTreeNodesWithNames & result_matched_column_nodes_with_names,
    bool is_qualified_matcher,
    const Identifier & matched_qualified_identifier,
    IdentifierResolveScope & scope)
{
    auto * nearest_query_scope = scope.getNearestQueryScope();
    auto * nearest_query_scope_query_node = nearest_query_scope ? nearest_query_scope->scope_node->as<QueryNode>() : nullptr;

    /// If there are no parent query scope or query scope does not have join tree
    if (!nearest_query_scope_query_node || !nearest_query_scope_query_node->getJoinTreeNode())
    {
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "There are no table sources. In scope {}",
            scope.scope_node->formatASTForErrorMessage());
    }

    if (is_qualified_matcher)
    {
        /// Only a JOIN USING key can change a matched column's type here; `join_use_nulls`
        /// nullability for the matcher is applied later in resolveMatcher. With no USING join in
        /// scope there is nothing to correct, so skip the per-column identifier resolution.
        /// The count lives on the query scope whose join tree is inspected above, not on the
        /// current scope: a matcher in a lambda body (`arrayMap(x -> t.*, ...)`) resolves through
        /// a fresh child scope whose counter is zero, but still expands `t.*` from the parent query.
        if (nearest_query_scope->using_joins_count == 0)
            return;

        const bool case_insensitive = nearest_query_scope->isCaseInsensitiveSyntaxEnabled();
        for (auto & [matched_column_node, _] : result_matched_column_nodes_with_names)
        {
            auto & matched_column_node_typed = matched_column_node->as<ColumnNode &>();

            Identifier explicit_identifier = matched_qualified_identifier;
            explicit_identifier.push_back(matched_column_node_typed.getColumnName());
            auto explicit_lookup = IdentifierLookup{explicit_identifier, IdentifierLookupContext::EXPRESSION};

            /// The column is looked up as an identifier of the query is: lower-cased. One of several that differ only in case is skipped.
            if (case_insensitive)
            {
                auto column_source_data_it = nearest_query_scope->table_expression_node_to_data.find(matched_column_node_typed.getColumnSourceOrNull());
                if (column_source_data_it != nearest_query_scope->table_expression_node_to_data.end() && column_source_data_it->second.lower_case_column_keys)
                {
                    explicit_lookup.identifier.toLowerASCII();
                    explicit_lookup.allow_ambiguous_join_tree_identifier = true;
                }
            }

            /// The qualifier is a table expression (the matcher already resolved it to one), so any
            /// type change can only come from the join tree. Resolve against the nearest query scope's
            /// join tree directly rather than through tryResolveIdentifier: the latter first consults
            /// expression arguments and aliases, and a non-compound entry sharing the qualifier's name
            /// throws there before the join tree is ever tried. For a scalar alias (`WITH 0 AS b`) that
            /// throw is suppressed (the alias path passes can_be_not_found = allow_to_check_join_tree),
            /// but a lambda argument goes through tryResolveIdentifierFromExpressionArguments, which does
            /// not, so `arrayMap(b -> b.*, ...) FROM l JOIN r AS b USING (id)` used to fail here.
            auto explicit_resolve_result = identifier_resolver.tryResolveIdentifierFromJoinTree(explicit_lookup, *nearest_query_scope);
            if (!explicit_resolve_result.resolved_identifier)
                continue;

            auto resolved_type = explicit_resolve_result.resolved_identifier->getResultType();
            if (resolved_type->equals(*matched_column_node_typed.getColumnType()))
                continue;

            auto it = node_to_projection_name.find(matched_column_node);
            matched_column_node = matched_column_node->clone();
            if (it != node_to_projection_name.end())
                node_to_projection_name.emplace(matched_column_node, it->second);

            matched_column_node->as<ColumnNode &>().setColumnType(resolved_type);
            correctColumnExpressionType(matched_column_node->as<ColumnNode &>(), scope.context);
        }

        return;
    }

    const auto & join_tree = nearest_query_scope_query_node->getJoinTreeNode();

    const auto * join_node = join_tree->as<JoinNode>();
    bool join_node_in_resolve_process = nearest_query_scope->table_expressions_in_resolve_process.contains(join_node);
    if (!join_node_in_resolve_process && join_node && join_node->isUsingJoinExpression())
    {
        /** When a disabled `semi_join_include_columns_from_both_sides` / `anti_join_include_columns_from_both_sides` hides one side of the JOIN, only the
          * preserved side is part of the result, so its `USING` key must keep its own type rather than be
          * widened to the `USING` supertype - which is derived from the hidden side as well.
          */
        SemiAntiJoinSideChecker semi_anti_using_checker(
            *join_node,
            join_node->getStrictness(),
            join_node->getKind(),
            scope.context,
            scope.resolving_join_on_expression);

        if (semi_anti_using_checker.preservedSideOrNone())
            return;

        const auto & join_using_list = join_node->getJoinExpression()->as<ListNode &>();
        const auto & join_using_nodes = join_using_list.getNodes();

        for (auto & [matched_column_node, _] : result_matched_column_nodes_with_names)
        {
            auto & matched_column_node_typed = matched_column_node->as<ColumnNode &>();
            const String matched_name_key = CaseInsensitiveResolution::getNameKey(matched_column_node_typed.getColumnName(), scope);

            for (const auto & join_using_node : join_using_nodes)
            {
                auto & join_using_column_node = join_using_node->as<ColumnNode &>();

                if (matched_name_key != CaseInsensitiveResolution::getNameKey(join_using_column_node.getColumnName(), scope))
                    continue;

                const auto & join_using_column_nodes_list = join_using_column_node.getExpressionOrThrow()->as<ListNode &>();
                const auto & join_using_column_nodes = join_using_column_nodes_list.getNodes();
                for (const auto & join_using_column_inner_node : join_using_column_nodes)
                {
                    const auto * join_using_column_inner_column_node = join_using_column_inner_node->as<ColumnNode>();
                    if (!join_using_column_inner_column_node || !join_using_column_inner_column_node->hasExpression())
                        continue;
                    if (matched_column_node_typed.getColumnSource().get() == join_using_column_inner_column_node->getColumnSource().get())
                    {
                        /// If the USING key was taken from the SELECT projection (`analyzer_compatibility_join_using_top_level_identifier`),
                        /// do not override the matched column type, keep one based on table columns in this case.
                        return;
                    }
                }

                auto using_column_type = join_using_column_node.getResultType();

                auto it = node_to_projection_name.find(matched_column_node);
                matched_column_node = matched_column_node->clone();
                if (it != node_to_projection_name.end())
                    node_to_projection_name.emplace(matched_column_node, it->second);

                matched_column_node->as<ColumnNode &>().setColumnType(using_column_type);
                correctColumnExpressionType(matched_column_node->as<ColumnNode &>(), scope.context);
                /// The PREWHERE rollback reads the query scope's map, while a lambda body resolves in a child scope.
                if (!matched_column_node->isEqual(*join_using_column_nodes.at(0)))
                    nearest_query_scope->join_columns_with_changed_types[matched_column_node] = join_using_column_nodes.at(0);
            }
        }
    }
}

/** Check if a table expression is from the non-preserved side of a SEMI or ANTI JOIN.
  * Throws an exception if access is not allowed.
  *
  * We must check ALL SEMI/ANTI JOIN nodes on the path from the root to the table expression,
  * not just the first one found. Consider: (t1 LEFT SEMI JOIN t2) LEFT SEMI JOIN t3
  * For t2.*, the outer join sees t2 on its left side (preserved) and would allow access,
  * but the inner join sees t2 on its right side (non-preserved) and must deny access.
  * Stopping at the first match would incorrectly allow t2.*.
  */
static void checkSemiAntiJoinTableAccess(
    const QueryTreeNodePtr & table_expression_node,
    const IdentifierResolveScope & scope,
    const QueryTreeNodePtr & node_for_error_message)
{
    const auto * nearest_query_scope = scope.getNearestQueryScope();
    if (!nearest_query_scope)
        return;
    auto * query_node = nearest_query_scope->scope_node->as<QueryNode>();
    if (!query_node || !query_node->getJoinTreeNode())
        return;

    /// Follow the path from the root join down to the table expression, checking every
    /// SEMI/ANTI JOIN node along the way. Access is denied if any containing join denies it.
    std::stack<const IQueryTreeNode *> stack;
    stack.push(query_node->getJoinTreeNode().get());

    while (!stack.empty())
    {
        const auto * current = stack.top();
        stack.pop();

        /// A JOIN node imposes a per-side restriction: determine which side contains the table
        /// expression, check access if it is a SEMI/ANTI JOIN, then descend only into that side.
        if (const auto * join_node = current->as<JoinNode>())
        {
            bool is_from_left = isFromJoinTree(table_expression_node.get(), join_node->getLeftTableExpressionNode().get());
            bool is_from_right = !is_from_left && isFromJoinTree(table_expression_node.get(), join_node->getRightTableExpressionNode().get());

            if (!is_from_left && !is_from_right)
                continue;

            if (join_node->getStrictness() == JoinStrictness::Semi || join_node->getStrictness() == JoinStrictness::Anti)
            {
                SemiAntiJoinSideChecker checker(
                    *join_node,
                    join_node->getStrictness(),
                    join_node->getKind(),
                    scope.context,
                    scope.resolving_join_on_expression);
                JoinTableSide side = is_from_left ? JoinTableSide::Left : JoinTableSide::Right;
                checker.throwIfTableAccessDenied(side, *node_for_error_message, *scope.scope_node);
            }

            stack.push(is_from_left ? join_node->getLeftTableExpressionNode().get() : join_node->getRightTableExpressionNode().get());
            continue;
        }

        /// Other join-tree nodes (CROSS JOIN, ARRAY JOIN, ...) impose no per-side restriction on
        /// their own; descend into whichever children contain the table expression so that any
        /// SEMI/ANTI JOIN nested below (e.g. wrapped by ARRAY JOIN) is still reached and checked.
        std::vector<const IQueryTreeNode *> children;
        collectJoinTreeChildTableExpressions(current, children);
        for (const auto * child : children)
        {
            if (isFromJoinTree(table_expression_node.get(), child))
                stack.push(child);
        }
    }
}

/** Resolve qualified tree matcher.
  *
  * First try to match qualified identifier to expression. If qualified identifier matched a compound expression node then
  * match its column names using matcher `isMatchingColumn` method. If the matched expression is not compound, or the
  * qualified identifier did not match any expression in the query tree, try to lookup qualified identifier in table context.
  * Only if neither a compound expression nor a table expression matches, throw an exception.
  */
QueryAnalyzer::QueryTreeNodesWithNames QueryAnalyzer::resolveQualifiedMatcher(QueryTreeNodePtr & matcher_node, IdentifierResolveScope & scope)
{
    auto & matcher_node_typed = matcher_node->as<MatcherNode &>();
    chassert(matcher_node_typed.isQualified());

    auto expression_identifier_lookup = IdentifierLookup{matcher_node_typed.getQualifiedIdentifier(), IdentifierLookupContext::EXPRESSION};
    auto expression_identifier_resolve_result = tryResolveIdentifier(expression_identifier_lookup, scope);
    auto expression_query_tree_node = expression_identifier_resolve_result.resolved_identifier;

    /// Try to resolve unqualified matcher for query expression.

    QueryTreeNodePtr non_compound_expression_node;

    if (expression_query_tree_node)
    {
        auto result_type = expression_query_tree_node->getResultType();

        while (true)
        {
            if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(result_type.get()))
                result_type = nullable_type->getNestedType();
            else if (const auto * array_type = typeid_cast<const DataTypeArray *>(result_type.get()))
                result_type = array_type->getNestedType();
            else if (const auto * map_type = typeid_cast<const DataTypeMap *>(result_type.get()))
                result_type = map_type->getNestedType();
            else
                break;
        }

        const auto * tuple_data_type = typeid_cast<const DataTypeTuple *>(result_type.get());
        if (!tuple_data_type)
        {
            /// The qualifier resolved to a non-compound column and cannot be expanded by a matcher.
            /// Fall through to table-expression resolution, since the same name may also be a table alias.
            non_compound_expression_node = expression_query_tree_node;
        }
        else
        {
            /// `analyzer_compatibility_prefer_alias_over_subcolumn` also applies to a qualified
            /// matcher. If its qualifier names a table, prefer that table over a same-named Tuple
            /// column: skip the Tuple expansion and fall through to table-expression resolution,
            /// which also runs the SEMI/ANTI access check.
            bool prefer_table_expression = false;
            if (scope.context->getSettingsRef()[Setting::analyzer_compatibility_prefer_alias_over_subcolumn])
            {
                IdentifierResolveContext identifier_resolve_settings;
                identifier_resolve_settings.allow_to_check_cte = false;
                identifier_resolve_settings.allow_to_check_database_catalog = false;

                auto table_identifier_lookup = IdentifierLookup{matcher_node_typed.getQualifiedIdentifier(), IdentifierLookupContext::TABLE_EXPRESSION};
                prefer_table_expression = tryResolveIdentifier(table_identifier_lookup, scope, identifier_resolve_settings).resolved_identifier != nullptr;
            }

            if (!prefer_table_expression)
            {
                const auto & element_names = tuple_data_type->getElementNames();
                QueryTreeNodesWithNames matched_expression_nodes_with_column_names;

                auto qualified_matcher_element_identifier = matcher_node_typed.getQualifiedIdentifier();
                for (const auto & element_name : element_names)
                {
                    const String name_key = CaseInsensitiveResolution::getNameKey(element_name, scope);
                    if (!matcher_node_typed.isMatchingColumn(element_name, name_key))
                        continue;

                    auto get_subcolumn_function = std::make_shared<FunctionNode>("getSubcolumn");
                    get_subcolumn_function->getArguments().getNodes().push_back(expression_query_tree_node);
                    get_subcolumn_function->getArguments().getNodes().push_back(std::make_shared<ConstantNode>(element_name));

                    QueryTreeNodePtr function_query_node = get_subcolumn_function;
                    resolveFunction(function_query_node, scope);

                    qualified_matcher_element_identifier.push_back(element_name);
                    node_to_projection_name.emplace(function_query_node, qualified_matcher_element_identifier.getFullName());
                    qualified_matcher_element_identifier.pop_back();

                    matched_expression_nodes_with_column_names.emplace_back(std::move(function_query_node), element_name);
                }

                checkNamesListedInMatcherAreUnambiguous(matcher_node_typed, matched_expression_nodes_with_column_names, scope);
                return matched_expression_nodes_with_column_names;
            }
        }
    }

    /// Try to resolve qualified matcher for table expression

    IdentifierResolveContext identifier_resolve_settings;
    identifier_resolve_settings.allow_to_check_cte = false;
    identifier_resolve_settings.allow_to_check_database_catalog = false;

    auto table_identifier_lookup = IdentifierLookup{matcher_node_typed.getQualifiedIdentifier(), IdentifierLookupContext::TABLE_EXPRESSION};
    auto table_identifier_resolve_result = tryResolveIdentifier(table_identifier_lookup, scope, identifier_resolve_settings);
    auto table_expression_node = table_identifier_resolve_result.resolved_identifier;

    if (!table_expression_node)
    {
        /// The qualifier bound to a non-compound column and there is no table with this name either.
        /// Emit the precise diagnostic about the non-compound expression rather than "does not find table".
        if (non_compound_expression_node)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Qualified matcher {} found a non-compound expression {} with type {}. Expected a tuple or an array of tuples. In scope {}",
                matcher_node->formatASTForErrorMessage(),
                non_compound_expression_node->formatASTForErrorMessage(),
                non_compound_expression_node->getResultType()->getName(),
                scope.scope_node->formatASTForErrorMessage());

        throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
            "Qualified matcher {} does not find table. In scope {}",
            matcher_node->formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());
    }

    /// In the recursive term of a recursive CTE the qualifier names the CTE itself (e.g. `x.*` in
    /// `WITH RECURSIVE x AS (... UNION ALL SELECT x.* FROM x ...)`). The qualifier resolves through
    /// expression arguments to the synthetic self-reference table node registered in
    /// expression_argument_name_to_node, whose AnalysisTableExpressionData is never populated in the nearest
    /// query scope. A qualified column (`x.a`) or an unqualified matcher (`*`) instead binds to the initialized
    /// join-tree table expression (the `FROM x` clone). Remap the matcher to that initialized join-tree node so
    /// `x.*` expands the same columns, matching the column/unqualified-matcher behavior and avoiding the
    /// uninitialized-data path.
    ///
    /// The remap must happen BEFORE checkSemiAntiJoinTableAccess: that check uses raw pointer identity
    /// via isFromJoinTree, so a synthetic self-reference node - which never appears in the join tree -
    /// would silently bypass the SEMI/ANTI side restriction. Running the remap first lets the check
    /// inspect the actual join-tree node.
    auto * nearest_query_scope = scope.getNearestQueryScope();
    if (const auto * table_expression_typed = table_expression_node->asTableExpression();
        nearest_query_scope && table_expression_typed
        && table_identifier_resolve_result.isResolvedFromExpressionArguments()
        && !nearest_query_scope->table_expression_node_to_data.contains(static_pointer_cast<ITableExpressionNode>(table_expression_node)))
    {
        QueryTreeNodePtr remapped_table_expression_node;
        if (auto * nearest_query_node = nearest_query_scope->scope_node->as<QueryNode>();
            nearest_query_node && nearest_query_node->getJoinTreeNode())
        {
            auto join_tree_resolve_result = identifier_resolver.tryResolveIdentifierFromJoinTreeNode(
                table_identifier_lookup, nearest_query_node->getJoinTreeNodeTyped(), *nearest_query_scope);
            if (join_tree_resolve_result.resolved_identifier)
            {
                join_tree_resolve_result.resolved_identifier->assertTableExpression();
                auto ptr = static_pointer_cast<ITableExpressionNode>(join_tree_resolve_result.resolved_identifier);
                if (nearest_query_scope->table_expression_node_to_data.contains(ptr))
                    remapped_table_expression_node = join_tree_resolve_result.resolved_identifier;
            }
        }

        if (!remapped_table_expression_node)
            throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
                "Qualified matcher {} cannot be resolved against an in-progress table expression. In scope {}",
                matcher_node->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());

        table_expression_node = std::move(remapped_table_expression_node);
    }

    /// Check if the table is from the non-preserved side of a SEMI or ANTI JOIN
    checkSemiAntiJoinTableAccess(table_expression_node, scope, matcher_node);

    NamesAndTypes matched_columns;

    auto * table_expression_query_node = table_expression_node->as<QueryNode>();
    auto * table_expression_union_node = table_expression_node->as<UnionNode>();
    auto * table_expression_table_node = table_expression_node->as<TableNode>();
    auto * table_expression_table_function_node = table_expression_node->as<TableFunctionNode>();

    if (table_expression_query_node || table_expression_union_node)
    {
        matched_columns = table_expression_query_node ? table_expression_query_node->getProjectionColumns()
                                                              : table_expression_union_node->computeProjectionColumns();
    }
    else if (table_expression_table_node || table_expression_table_function_node)
    {
        const auto & storage_snapshot = table_expression_table_node ? table_expression_table_node->getStorageSnapshot()
                                                                    : table_expression_table_function_node->getStorageSnapshot();
        auto get_columns_options = buildGetColumnsOptions(matcher_node->as<MatcherNode &>(), scope.context);
        auto storage_columns_list = storage_snapshot->getColumns(get_columns_options);
        matched_columns = NamesAndTypes(storage_columns_list.begin(), storage_columns_list.end());
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Invalid table expression node {}. In scope {}",
            table_expression_node->formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());
    }

    auto result_matched_column_nodes_with_names = getMatchedColumnNodesWithNames(matcher_node,
        static_pointer_cast<ITableExpressionNode>(table_expression_node),
        matched_columns,
        scope);

    updateMatchedColumnsFromJoinUsing(
        result_matched_column_nodes_with_names, /*is_qualified_matcher=*/ true, matcher_node_typed.getQualifiedIdentifier(), scope);

    return result_matched_column_nodes_with_names;
}

QueryTreeNodePtr createProjectionForUsing(const ColumnNode & using_column_node, JoinKind join_kind, IdentifierResolveScope & scope, std::optional<JoinTableSide> preserved_side);

/// Resolve non qualified matcher, using scope join tree node.
QueryAnalyzer::QueryTreeNodesWithNames QueryAnalyzer::resolveUnqualifiedMatcher(QueryTreeNodePtr & matcher_node, IdentifierResolveScope & scope)
{
    auto & matcher_node_typed = matcher_node->as<MatcherNode &>();
    chassert(matcher_node_typed.isUnqualified());

    /** There can be edge case if matcher is inside lambda expression.
      * Try to find parent query expression using parent scopes.
      */
    auto * nearest_query_scope = scope.getNearestQueryScope();
    auto * nearest_query_scope_query_node = nearest_query_scope ? nearest_query_scope->scope_node->as<QueryNode>() : nullptr;

    /// If there are no parent query scope or query scope does not have join tree
    if (!nearest_query_scope_query_node || !nearest_query_scope_query_node->getJoinTreeNode())
    {
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Unqualified matcher {} cannot be resolved. There are no table sources. In scope {}",
            matcher_node->formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());
    }

    /** For unqualifited matcher resolve we build table expressions stack from JOIN tree and then process it.
      * For table, table function, query, union table expressions add matched columns into table expressions columns stack.
      * For array join continue processing.
      * For join node combine last left and right table expressions columns on stack together. It is important that if JOIN has USING
      * we must add USING columns before combining left and right table expressions columns. Columns from left and right table
      * expressions that have same names as columns in USING clause must be skipped.
      */

    auto table_expressions_stack = buildTableExpressionsStack(nearest_query_scope_query_node->getJoinTreeNode());
    std::vector<QueryTreeNodesWithNames> table_expressions_column_nodes_with_names_stack;

    std::unordered_set<std::string> table_expression_column_names_to_skip;

    QueryTreeNodesWithNames result;

    if (matcher_node_typed.getMatcherType() == MatcherNodeType::COLUMNS_LIST)
    {
        auto identifiers = matcher_node_typed.getColumnsIdentifiers();
        result.reserve(identifiers.size());

        /// Old-analyzer parity: under two or more JOINs a list-form `COLUMNS` item keeps the written
        /// identifier. Recorded on a clone, so the shared resolved node keeps its own name.
        bool keep_written_names = nearest_query_scope->joins_count >= 2
            && scope.context->getSettingsRef()[Setting::analyzer_compatibility_multiple_joins_qualify_column_names];

        for (const auto & identifier : identifiers)
        {
            auto resolve_result = tryResolveIdentifier(IdentifierLookup{identifier, IdentifierLookupContext::EXPRESSION}, scope);
            if (!resolve_result.isResolved())
                throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
                        "Unknown identifier '{}' inside COLUMNS matcher. In scope {}",
                        identifier.getFullName(), scope.dump());

            // TODO: Introduce IdentifierLookupContext::COLUMN and get rid of this check
            auto * resolved_column = resolve_result.resolved_identifier->as<ColumnNode>();
            if (!resolved_column)
                throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
                        "Identifier '{}' inside COLUMNS matcher must resolve into a column, but got {}. In scope {}",
                        identifier.getFullName(),
                        resolve_result.resolved_identifier->getNodeTypeName(),
                        scope.scope_node->formatASTForErrorMessage());

            auto column_node = resolve_result.resolved_identifier;
            if (keep_written_names)
            {
                column_node = column_node->clone();
                node_to_projection_name.emplace(column_node, identifier.getFullName());
            }

            result.emplace_back(column_node, resolved_column->getColumnName());
        }
        return result;
    }

    result.resize(matcher_node_typed.getColumnsIdentifiers().size());

    for (auto & table_expression : table_expressions_stack)
    {
        bool table_expression_in_resolve_process = nearest_query_scope->table_expressions_in_resolve_process.contains(table_expression.get());

        if (table_expression->as<ArrayJoinNode>())
        {
            if (table_expressions_column_nodes_with_names_stack.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Expected at least 1 table expressions on stack before ARRAY JOIN processing");

            if (table_expression_in_resolve_process)
                continue;

            auto & table_expression_column_nodes_with_names = table_expressions_column_nodes_with_names_stack.back();

            for (auto & [table_expression_column_node, _] : table_expression_column_nodes_with_names)
            {
                auto array_join_resolved_expression = identifier_resolver.tryResolveExpressionFromArrayJoinExpressions(table_expression_column_node,
                        table_expression,
                        scope);
                if (array_join_resolved_expression)
                    table_expression_column_node = std::move(array_join_resolved_expression);
            }

            continue;
        }

        auto * cross_join_node = table_expression->as<CrossJoinNode>();

        if (cross_join_node)
        {
            size_t stack_size = table_expressions_column_nodes_with_names_stack.size();
            size_t num_tables = cross_join_node->getTableExpressions().size();
            if (stack_size < cross_join_node->getTableExpressions().size())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Expected at least {} table expressions on stack before CROSS_JOIN processing. Actual: {}",
                    num_tables,
                    stack_size);

            QueryTreeNodesWithNames matched_expression_nodes_with_column_names;
            for (size_t i = stack_size - num_tables; i < stack_size; ++i)
            {
                for (auto && table_column_with_name : table_expressions_column_nodes_with_names_stack[i])
                    matched_expression_nodes_with_column_names.push_back(std::move(table_column_with_name));
            }

            table_expressions_column_nodes_with_names_stack.resize(stack_size - num_tables);
            table_expressions_column_nodes_with_names_stack.push_back(std::move(matched_expression_nodes_with_column_names));
            continue;
        }

        auto * join_node = table_expression->as<JoinNode>();

        if (join_node)
        {
            size_t table_expressions_column_nodes_with_names_stack_size = table_expressions_column_nodes_with_names_stack.size();
            if (table_expressions_column_nodes_with_names_stack_size < 2)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Expected at least 2 table expressions on stack before JOIN processing. Actual: {}",
                    table_expressions_column_nodes_with_names_stack_size);

            auto right_table_expression_columns = std::move(table_expressions_column_nodes_with_names_stack.back());
            table_expressions_column_nodes_with_names_stack.pop_back();

            auto left_table_expression_columns = std::move(table_expressions_column_nodes_with_names_stack.back());
            table_expressions_column_nodes_with_names_stack.pop_back();

            table_expression_column_names_to_skip.clear();

            QueryTreeNodesWithNames matched_expression_nodes_with_column_names;

            /** For SEMI/ANTI JOIN, SELECT * should only return columns from one side per SQL standard:
              * - LEFT SEMI/ANTI JOIN: only left table columns
              * - RIGHT SEMI/ANTI JOIN: only right table columns
              * Controlled by `semi_join_include_columns_from_both_sides` and `anti_join_include_columns_from_both_sides` (see `SemiAntiJoinSideChecker`).
              */
            SemiAntiJoinSideChecker semi_anti_star_checker(
                *join_node,
                join_node->getStrictness(),
                join_node->getKind(),
                scope.context,
                scope.resolving_join_on_expression);

            /** If there is JOIN with USING we need to match only single USING column and do not use left table expression
              * and right table expression column with same name.
              *
              * Example: SELECT id FROM test_table_1 AS t1 INNER JOIN test_table_2 AS t2 USING (id);
              */
            /// A lambda body resolves in a child scope that does not inherit the flag, so read it from the query scope.
            if (nearest_query_scope->allow_resolve_from_using && !table_expression_in_resolve_process && join_node->isUsingJoinExpression())
            {
                auto & join_using_list = join_node->getJoinExpression()->as<ListNode &>();

                for (auto & join_using_node : join_using_list.getNodes())
                {
                    auto & join_using_column_node = join_using_node->as<ColumnNode &>();
                    const auto & join_using_column_name = join_using_column_node.getColumnName();

                    const String name_key = CaseInsensitiveResolution::getNameKey(join_using_column_name, scope);
                    if (!matcher_node_typed.isMatchingColumn(join_using_column_name, name_key))
                        continue;

                    const auto & join_using_column_nodes_list = join_using_column_node.getExpressionOrThrow()->as<ListNode &>();
                    const auto & join_using_column_nodes = join_using_column_nodes_list.getNodes();

                    /** If column doesn't exists in the table, then do not match column from USING clause.
                      * Example: SELECT a + 1 AS id, * FROM (SELECT 1 AS a) AS t1 JOIN (SELECT 2 AS id) AS t2 USING (id);
                      * In this case `id` is not present in the left table expression,
                      * so asterisk should return `id` from the right table expression.
                      */
                    /// `table_expression_node_to_data` is populated only on the join-owning scope.
                    auto is_column_from_parent_scope = [&nearest_query_scope](const QueryTreeNodePtr & using_node_from_table)
                    {
                        if (using_node_from_table->getNodeType() != QueryTreeNodeType::COLUMN)
                            return false;
                        const auto & using_column_from_table = using_node_from_table->as<ColumnNode &>();
                        const auto & table_expression_node_to_data = nearest_query_scope->table_expression_node_to_data;
                        auto table_expression_data_it = table_expression_node_to_data.find(using_column_from_table.getColumnSource());
                        if (table_expression_data_it != table_expression_node_to_data.end())
                        {
                            const auto & table_expression_data = table_expression_data_it->second;
                            const auto & column_name = using_column_from_table.getColumnName();
                            /// Use `column_names` (cheap to populate) rather than forcing the
                            /// `column_name_to_column_node` map to be built just for a `contains` check.
                            table_expression_data.ensureColumnMembershipSetsArePopulated();
                            if (table_expression_data.lower_case_column_keys)
                                return !table_expression_data.column_names.contains(toLowerCopyASCII(column_name));
                            return !table_expression_data.column_names.contains(column_name);
                        }
                        return false;
                    };

                    if (is_column_from_parent_scope(join_using_column_nodes.at(0)) ||
                        is_column_from_parent_scope(join_using_column_nodes.at(1)))
                        continue;

                    /// `join_use_nulls` and the PREWHERE rollback map `join_columns_with_changed_types` live on the query scope.
                    QueryTreeNodePtr matched_column_node = createProjectionForUsing(
                        join_using_column_node, join_node->getKind(), *nearest_query_scope, semi_anti_star_checker.preservedSideOrNone());
                    matched_column_node->setAlias(join_using_column_name);

                    table_expression_column_names_to_skip.insert(name_key);
                    matched_expression_nodes_with_column_names.emplace_back(std::move(matched_column_node), join_using_column_name);
                }
            }

            if (!semi_anti_star_checker.shouldSkipSide(JoinTableSide::Left))
            {
                for (auto && left_table_column_with_name : left_table_expression_columns)
                {
                    if (table_expression_column_names_to_skip.contains(
                            CaseInsensitiveResolution::getNameKey(left_table_column_with_name.second, scope)))
                        continue;

                    matched_expression_nodes_with_column_names.push_back(std::move(left_table_column_with_name));
                }
            }

            if (!semi_anti_star_checker.shouldSkipSide(JoinTableSide::Right))
            {
                for (auto && right_table_column_with_name : right_table_expression_columns)
                {
                    if (table_expression_column_names_to_skip.contains(
                            CaseInsensitiveResolution::getNameKey(right_table_column_with_name.second, scope)))
                        continue;

                    matched_expression_nodes_with_column_names.push_back(std::move(right_table_column_with_name));
                }
            }

            table_expressions_column_nodes_with_names_stack.push_back(std::move(matched_expression_nodes_with_column_names));
            continue;
        }

        if (table_expression_in_resolve_process)
        {
            table_expressions_column_nodes_with_names_stack.emplace_back();
            continue;
        }

        auto * table_node = table_expression->as<TableNode>();
        auto * table_function_node = table_expression->as<TableFunctionNode>();
        auto * query_node = table_expression->as<QueryNode>();
        auto * union_node = table_expression->as<UnionNode>();

        NamesAndTypes table_expression_columns;

        if (query_node || union_node)
        {
            table_expression_columns = query_node ? query_node->getProjectionColumns() : union_node->computeProjectionColumns();
        }
        else if (table_node || table_function_node)
        {
            const auto & storage_snapshot
                = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();
            auto get_columns_options = buildGetColumnsOptions(matcher_node->as<MatcherNode &>(), scope.context);
            auto storage_columns_list = storage_snapshot->getColumns(get_columns_options);
            table_expression_columns = NamesAndTypes(storage_columns_list.begin(), storage_columns_list.end());
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Unqualified matcher {} resolve unexpected table expression. In scope {}",
                matcher_node_typed.formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());
        }

        auto matched_column_nodes_with_names = getMatchedColumnNodesWithNames(matcher_node,
            table_expression,
            table_expression_columns,
            scope);

        updateMatchedColumnsFromJoinUsing(matched_column_nodes_with_names, /*is_qualified_matcher=*/ false, {}, scope);

        table_expressions_column_nodes_with_names_stack.push_back(std::move(matched_column_nodes_with_names));
    }

    for (auto & table_expression_column_nodes_with_names : table_expressions_column_nodes_with_names_stack)
    {
        for (auto && table_expression_column_node_with_name : table_expression_column_nodes_with_names)
            result.push_back(std::move(table_expression_column_node_with_name));
    }

    return result;
}


/// Whether the join tree `join_tree_node` has `table_expression` somewhere below it.
static bool joinTreeContainsTableExpression(const QueryTreeNodePtr & join_tree_node, const IQueryTreeNode * table_expression)
{
    if (!join_tree_node)
        return false;

    if (join_tree_node.get() == table_expression)
        return true;

    switch (join_tree_node->getNodeType())
    {
        case QueryTreeNodeType::JOIN:
        {
            const auto & join_node = join_tree_node->as<const JoinNode &>();
            return joinTreeContainsTableExpression(join_node.getLeftTableExpressionNode(), table_expression)
                || joinTreeContainsTableExpression(join_node.getRightTableExpressionNode(), table_expression);
        }
        case QueryTreeNodeType::CROSS_JOIN:
        {
            for (const auto & operand : join_tree_node->as<const CrossJoinNode &>().getTableExpressions())
            {
                if (joinTreeContainsTableExpression(operand, table_expression))
                    return true;
            }
            return false;
        }
        case QueryTreeNodeType::ARRAY_JOIN:
            return joinTreeContainsTableExpression(join_tree_node->as<const ArrayJoinNode &>().getTableExpressionNode(), table_expression);
        default:
            return false;
    }
}

/** The innermost join of `join_tree_node` that has the two table expressions in different operands - the join whose kind
  * decides whether their equally named columns may coexist. Returns nullptr when the join tree does not contain both.
  */
static const IQueryTreeNode * findInnermostJoinCombiningTableExpressions(
    const QueryTreeNodePtr & join_tree_node,
    const IQueryTreeNode * first_table_expression,
    const IQueryTreeNode * second_table_expression)
{
    if (!joinTreeContainsTableExpression(join_tree_node, first_table_expression)
        || !joinTreeContainsTableExpression(join_tree_node, second_table_expression))
        return nullptr;

    QueryTreeNodes operands;

    switch (join_tree_node->getNodeType())
    {
        case QueryTreeNodeType::JOIN:
        {
            const auto & join_node = join_tree_node->as<const JoinNode &>();
            operands = {join_node.getLeftTableExpressionNode(), join_node.getRightTableExpressionNode()};
            break;
        }
        case QueryTreeNodeType::CROSS_JOIN:
            operands = join_tree_node->as<const CrossJoinNode &>().getTableExpressions();
            break;
        case QueryTreeNodeType::ARRAY_JOIN:
            return findInnermostJoinCombiningTableExpressions(
                join_tree_node->as<const ArrayJoinNode &>().getTableExpressionNode(), first_table_expression, second_table_expression);
        default:
            return nullptr;
    }

    for (const auto & operand : operands)
    {
        if (joinTreeContainsTableExpression(operand, first_table_expression)
            && joinTreeContainsTableExpression(operand, second_table_expression))
            return findInnermostJoinCombiningTableExpressions(operand, first_table_expression, second_table_expression);
    }

    return join_tree_node.get();
}

/// The table expression a matched node originates from. Subcolumns and `Nested` columns are resolved into functions
/// (`getSubcolumn`, `nested`) over the actual columns, and the column is not necessarily the first argument.
/// The column source of an array-joined column is the `ArrayJoinNode` itself, while the other columns of the same table
/// expression keep the wrapped table expression as their source, hence the unwrapping.
static QueryTreeNodePtr getMatchedColumnSource(const QueryTreeNodePtr & node)
{
    if (const auto * column_node = node->as<ColumnNode>())
    {
        QueryTreeNodePtr column_source = column_node->getColumnSourceOrNull();
        while (const auto * array_join_node = column_source ? column_source->as<ArrayJoinNode>() : nullptr)
            column_source = array_join_node->getTableExpressionNode();
        return column_source;
    }

    if (const auto * function_node = node->as<FunctionNode>())
    {
        for (const auto & argument : function_node->getArguments().getNodes())
        {
            if (auto column_source = getMatchedColumnSource(argument))
                return column_source;
        }
    }

    return nullptr;
}

/** Whether the unresolved lambda body `node` may use the lambda argument `argument_name`. Columns captured from the
  * table expressions (`x -> b + c`) do not count: they do not carry the name of the matched column. A nested lambda
  * that shadows the argument or a matcher in the body is conservatively treated as a use. An explicitly aliased
  * subexpression is named by its alias (`x -> (x AS z)` names the result `z`), so it does not carry the argument name.
  */
static bool lambdaBodyMayUseArgument(const QueryTreeNodePtr & node, const std::string & argument_name)
{
    if (!node || node->hasAlias())
        return false;

    if (const auto * identifier_node = node->as<IdentifierNode>())
        return identifier_node->getIdentifier().front() == argument_name;

    if (node->as<MatcherNode>())
        return true;

    for (const auto & child : node->getChildren())
    {
        if (lambdaBodyMayUseArgument(child, argument_name))
            return true;
    }

    return false;
}

/** Whether the name the resolved expression `node` is formatted by may contain the name of the matched column `matched_node`.
  * A named lambda or a SQL UDF is replaced by its resolved body, and a following transformer reads the name of that body
  * rather than the name of the call: `WITH (y -> 0) AS f SELECT * APPLY f APPLY toString` produces `toString(0)`.
  * The source expressions of folded constants are looked into. An explicitly aliased subexpression is named by its alias,
  * so it does not carry the column name (`WITH (y -> (y + 1 AS z)) AS f ... APPLY f` names the resolved body `z`).
  * A column is compared together with its source: an equally named column of another table expression is not the matched one.
  */
static bool resolvedExpressionNameMayContainMatchedColumn(const QueryTreeNodePtr & node, const QueryTreeNodePtr & matched_node)
{
    checkStackSize();

    if (!node || node->hasAlias())
        return false;

    if (const auto * column_node = node->as<ColumnNode>())
    {
        const auto * matched_column_node = matched_node->as<ColumnNode>();
        if (matched_column_node && column_node->getColumnName() == matched_column_node->getColumnName()
            && column_node->getColumnSourceOrNull() == matched_column_node->getColumnSourceOrNull())
            return true;
    }
    else if (!matched_node->as<ColumnNode>() && node->isEqual(*matched_node, {.compare_aliases = false}))
    {
        return true;
    }

    if (const auto * constant_node = node->as<ConstantNode>())
        return resolvedExpressionNameMayContainMatchedColumn(constant_node->getSourceExpression(), matched_node);

    for (const auto & child : node->getChildren())
    {
        if (resolvedExpressionNameMayContainMatchedColumn(child, matched_node))
            return true;
    }

    return false;
}

/** Whether the projection name `name` may contain the name of the matched column `column_name` as an identifier.
  * The name of a resolved expression keeps the names of nested calls of named lambdas and SQL UDFs even when their bodies
  * ignore the argument: `WITH (y -> 0) AS f, (y -> f(y) + 1) AS g SELECT * APPLY g` caches `plus(f(a), 1)`, while the
  * resolved expression is the folded constant `plus(0, 1)`. Only the name tells whether it depends on the column.
  * The check may report false positives (a string literal or another identifier spelled like the column), which only
  * makes the alias requirement stricter.
  */
static bool projectionNameMayContainColumnName(std::string_view name, std::string_view column_name)
{
    if (column_name.empty())
        return false;

    for (size_t pos = name.find(column_name); pos != std::string_view::npos; pos = name.find(column_name, pos + 1))
    {
        size_t end = pos + column_name.size();
        bool starts_at_boundary = pos == 0 || !isWordCharASCII(name[pos - 1]) || !isWordCharASCII(column_name.front());
        bool ends_at_boundary = end == name.size() || !isWordCharASCII(name[end]) || !isWordCharASCII(column_name.back());
        if (starts_at_boundary && ends_at_boundary)
            return true;
    }

    return false;
}

/** Nearest scope, up to the enclosing QUERY/UNION scope, whose `member` is not empty.
  * `registered_table_expression_nodes` and `nullable_group_by_keys` are populated only on the scope
  * that owns the join tree, never on a lambda's child scope.
  */
template <typename Member>
static IdentifierResolveScope * findNearestScopeWithNonEmpty(IdentifierResolveScope & scope, Member IdentifierResolveScope::* member)
{
    for (auto * scope_ptr = &scope; scope_ptr; scope_ptr = scope_ptr->parent_scope)
    {
        if (!(scope_ptr->*member).empty())
            return scope_ptr;

        if (isQueryOrUnionNode(scope_ptr->scope_node))
            break;
    }

    return nullptr;
}

/** Columns matched from different table expressions of a join that end up with the same projection name can be told apart
  * only when the matcher qualifies them with the name or alias of their table expression (see qualifyColumnNodesWithProjectionNames).
  * A subquery, union or table function without an alias has no such name, so with `joined_subquery_requires_alias` enabled
  * a duplicate projection name coming from it is reported as a missing alias.
  *
  * Example: SELECT * FROM test_table, (SELECT 1 AS id);
  *
  * `matched_columns` are the matched columns before the column transformers replaced them: a transformed node no longer
  * carries the source of the column its projection name is derived from (`SELECT * APPLY (x -> 1 + x)`).
  * Only a collision that qualification can resolve is reported: the matched columns themselves must be equally named,
  * and the final projection names must be derived from them. Columns `a` and `b` that a transformer ignoring its argument
  * turns into equally named results (`SELECT * APPLY (x -> 0)`) collide no matter how the inputs are qualified.
  */
void QueryAnalyzer::validateMatchedColumnsFromJoinCanBeQualified(
    const QueryTreeNodePtr & matcher_node,
    const std::vector<MatchedColumnBeforeTransformers> & matched_columns,
    const ProjectionNames & matched_projection_names,
    const IdentifierResolveScope & scope)
{
    if (matched_columns.size() < 2 || !scope.context->getSettingsRef()[Setting::joined_subquery_requires_alias])
        return;

    const auto * nearest_query_scope = scope.getNearestQueryScope();
    const auto * nearest_query_node = nearest_query_scope ? nearest_query_scope->scope_node->as<QueryNode>() : nullptr;
    if (!nearest_query_node)
        return;

    const auto & join_tree_node = nearest_query_node->getJoinTreeNode();
    if (!join_tree_node)
        return;

    /// Only equally named columns of different table expressions matter. A single table expression is allowed to expose
    /// equally named columns (SELECT * FROM (SELECT x, x FROM t)), and they do not need a qualification.
    std::map<std::pair<std::string_view, std::string_view>, size_t> names_to_first_node_index;
    size_t matched_columns_size = matched_columns.size();
    for (size_t i = 0; i < matched_columns_size; ++i)
    {
        if (!matched_columns[i].projection_name_derived_from_column)
            continue;

        auto [it, inserted] = names_to_first_node_index.emplace(std::pair{std::string_view(matched_columns[i].name), std::string_view(matched_projection_names[i])}, i);
        if (inserted)
            continue;

        const auto & first_node = matched_columns[it->second].node;
        const auto & second_node = matched_columns[i].node;
        const auto first_column_source = getMatchedColumnSource(first_node);
        const auto second_column_source = getMatchedColumnSource(second_node);
        if (first_column_source == second_column_source)
            continue;

        /// `PASTE JOIN` concatenates its operands positionally and allows equally named columns of unaliased subqueries (see
        /// IdentifierResolver::getUnaliasedTableExpressionRequiringAlias). Only the join that actually combines these two
        /// columns matters: a `PASTE JOIN` elsewhere in the tree says nothing about them.
        const auto * combining_join = findInnermostJoinCombiningTableExpressions(join_tree_node, first_column_source.get(), second_column_source.get());
        const auto * combining_join_node = combining_join ? combining_join->as<JoinNode>() : nullptr;

        auto unaliased_table_expression = IdentifierResolver::getUnaliasedTableExpressionRequiringAlias(
            first_node, second_node, combining_join_node, scope);
        if (!unaliased_table_expression)
            continue;

        throw Exception(ErrorCodes::ALIAS_REQUIRED,
            "Matcher {} produces several columns named '{}' and they cannot be qualified: no alias for subquery or table function {}. "
            "In scope {} (set joined_subquery_requires_alias = 0 to disable restriction)",
            matcher_node->formatASTForErrorMessage(),
            matched_projection_names[i],
            unaliased_table_expression->formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());
    }
}

/// `ExpressionsStack` is per-scope, so an aggregate enclosing a lambda sits on a parent scope's stack.
static bool isInAggregateOrGroupingFunctionScope(const IdentifierResolveScope & scope)
{
    for (const auto * scope_ptr = &scope; scope_ptr; scope_ptr = scope_ptr->parent_scope)
    {
        if (scope_ptr->expressions_in_resolve_process_stack.hasAggregateOrGroupingFunction())
            return true;

        if (scope_ptr->scope_node->getNodeType() == QueryTreeNodeType::QUERY)
            break;
    }

    return false;
}

/** Replace the identifiers in the expression by the expressions of the `REPLACE` transformers of a matcher,
  * see `resolveMatcher`. The nodes from `nodes_to_skip` are not rewritten. Returns true if an identifier was replaced.
  */
static bool replaceIdentifiersWithTransformerMappings(
    QueryTreeNodePtr & node,
    const std::unordered_map<std::string, QueryTreeNodePtr> & mappings,
    const std::unordered_set<const IQueryTreeNode *> & nodes_to_skip)
{
    bool replaced = false;
    [&](this const auto & self, QueryTreeNodePtr & current) -> void
    {
        if (!current) return;

        /// See `expandProjectionMatchers`.
        if (nodes_to_skip.contains(current.get()))
            return;

        if (auto * identifier = current->as<IdentifierNode>())
        {
            auto it = mappings.find(identifier->getIdentifier().getFullName());
            if (it != mappings.end())
            {
                current = it->second->clone();
                replaced = true;
                return;
            }
        }

        if (!current->as<LambdaNode>() && !current->as<MatcherNode>()
            && !isTableExpressionNodeType(current->getNodeType()))   /// table, table function, query, union
        {
            for (auto & child : current->getChildren())
                self(child);
        }
    }(node);
    return replaced;
}

/** Resolve query tree matcher. Check MatcherNode.h for detailed matcher description. Check ColumnTransformers.h for detailed transformers description.
  *
  * 1. Populate matched expression nodes resolving qualified or unqualified matcher.
  * 2. Apply column transformers to matched expression nodes. For strict column transformers save used column names.
  * 3. Validate strict column transformers.
  */
ProjectionNames QueryAnalyzer::resolveMatcher(QueryTreeNodePtr & matcher_node, IdentifierResolveScope & scope)
{
    auto & matcher_node_typed = matcher_node->as<MatcherNode &>();

    std::unordered_map<std::string, QueryTreeNodePtr> replace_transformer_mappings;

    QueryTreeNodesWithNames matched_expression_nodes_with_names;

    if (matcher_node_typed.isQualified())
        matched_expression_nodes_with_names = resolveQualifiedMatcher(matcher_node, scope);
    else
        matched_expression_nodes_with_names = resolveUnqualifiedMatcher(matcher_node, scope);

    auto * join_tree_scope = findNearestScopeWithNonEmpty(scope, &IdentifierResolveScope::registered_table_expression_nodes);

    if (join_tree_scope && join_tree_scope->join_use_nulls)
    {
        /** If we are resolving matcher came from the result of JOIN and `join_use_nulls` is set,
          * we need to convert joined column type to Nullable.
          * We are checking all registered_table_expression_nodes which contains all table expressions that are used to resolve matcher.
          * If it's on null side, we need to convert column type to Nullable.
          */
        for (const auto & table_expression : join_tree_scope->registered_table_expression_nodes)
        {
            const JoinNode * nearest_scope_join_node = table_expression->as<JoinNode>();
            if (!nearest_scope_join_node)
                continue;

            for (auto & [node, node_name] : matched_expression_nodes_with_names)
            {
                auto join_identifier_side = getColumnSideFromJoinTree(node, *nearest_scope_join_node);
                if (!join_identifier_side)
                    continue;
                auto projection_name_it = node_to_projection_name.find(node);
                /// Records the type change in the given scope's `join_columns_with_changed_types`.
                auto nullable_node = IdentifierResolver::convertJoinedColumnTypeToNullIfNeeded(node, node->getResultType(), nearest_scope_join_node->getKind(), join_identifier_side, *join_tree_scope);
                if (nullable_node)
                {
                    node = nullable_node;
                    /// Set the same projection name for new nullable node
                    if (projection_name_it != node_to_projection_name.end())
                    {
                        node_to_projection_name.emplace(node, projection_name_it->second);
                    }
                }
            }
        }
    }

    /// When an APPLY transformer creates an aggregate function (e.g. `* APPLY x -> argMax(x, number)`
    /// or `* APPLY x -> toString(argMax(x, number))`), the matched columns must NOT be converted to
    /// Nullable here. Aggregate function arguments use pre-aggregation types (non-Nullable); the Nullable
    /// wrapping is handled post-aggregation by Rollup/Cube/GroupingSets transforms. Converting here would
    /// create a type mismatch: the aggregate function would expect Nullable input columns, but the actual
    /// columns in the Aggregating step are non-Nullable.
    /// This causes a crash in AggregateFunctionNullVariadic::addBatchSinglePlace.
    ///
    /// We traverse the APPLY expression tree because the aggregate function may be nested
    /// inside other function calls (e.g. `toString(argMax(x, number))`), not just at the top level.
    /// We use `AggregateFunctionFactory` name lookup (not `FunctionNode::isAggregationCall`) because
    /// APPLY expressions have not been resolved yet at this point — `FunctionNode::kind` is still `UNKNOWN`.
    auto has_aggregate_function_in_tree = [this, &scope](const IQueryTreeNode * root) -> bool
    {
        if (!root)
            return false;

        std::vector<const IQueryTreeNode *> nodes_to_process;
        nodes_to_process.push_back(root);

        while (!nodes_to_process.empty())
        {
            const auto * subtree_node = nodes_to_process.back();
            nodes_to_process.pop_back();

            if (const auto * func = subtree_node->as<FunctionNode>())
            {
                /// The arguments of `grouping` are compared with the GROUP BY keys in their original form as well,
                /// unless the name is bound to a lambda by an alias, which `resolveFunction` calls instead.
                if (AggregateFunctionFactory::instance().isAggregateFunctionName(func->getFunctionName())
                    || (scope.isCaseInsensitiveSyntaxEnabled()
                        && AggregateFunctionFactory::instance().tryGetNameWithCombinatorsIgnoringCase(func->getFunctionName()))
                    || (func->getFunctionName() == "grouping" && !isLambdaCall(*func, scope)))
                    return true;
            }

            for (const auto & child : subtree_node->getChildren())
            {
                if (child)
                    nodes_to_process.push_back(child.get());
            }
        }

        return false;
    };

    bool has_aggregate_apply_transformer = false;
    /// The last `APPLY` transformer with an aggregate function. The results of the preceding transformers may be its arguments.
    const IQueryTreeNode * last_aggregate_apply_transformer = nullptr;
    for (const auto & transformer : matcher_node_typed.getColumnTransformers().getNodes())
    {
        if (auto * apply = transformer->as<ApplyColumnTransformerNode>())
        {
            const IQueryTreeNode * expr_to_check = nullptr;
            if (apply->getApplyTransformerType() == ApplyColumnTransformerType::LAMBDA)
            {
                if (const auto * lambda = apply->getExpressionNode()->as<LambdaNode>())
                    expr_to_check = lambda->getExpression().get();
            }
            else if (apply->getApplyTransformerType() == ApplyColumnTransformerType::FUNCTION)
            {
                expr_to_check = apply->getExpressionNode().get();
            }
            if (expr_to_check && has_aggregate_function_in_tree(expr_to_check))
            {
                has_aggregate_apply_transformer = true;
                last_aggregate_apply_transformer = transformer.get();
            }
        }
    }

    auto * group_by_keys_scope = findNearestScopeWithNonEmpty(scope, &IdentifierResolveScope::nullable_group_by_keys);

    if (group_by_keys_scope && !isInAggregateOrGroupingFunctionScope(scope) && !has_aggregate_apply_transformer)
    {
        for (auto & [node, _] : matched_expression_nodes_with_names)
        {
            const auto * group_by_key = group_by_keys_scope->findNullableGroupByKey(node);
            if (group_by_key)
            {
                /// Look up the projection name before the clone replaces the node: the map is keyed
                /// by node identity, so afterwards the original key is unreachable.
                auto projection_name_it = node_to_projection_name.find(node);

                /// See resolveExpressionNode: for a constant keep the matched node's own source
                /// expression instead of the stored key, which may be a different colliding constant.
                node = (node->getNodeType() == QueryTreeNodeType::CONSTANT ? node : *group_by_key)->clone();
                node->convertToNullable();

                /// Keep the projection name computed for the original node, e.g. the qualified
                /// `t.x` a matcher assigned to disambiguate columns of joined table expressions.
                if (projection_name_it != node_to_projection_name.end())
                    node_to_projection_name.emplace(node, projection_name_it->second);
            }
        }
    }

    std::unordered_map<const IColumnTransformerNode *, std::unordered_set<std::string>> strict_transformer_to_used_column_names;
    for (const auto & transformer : matcher_node_typed.getColumnTransformers().getNodes())
    {
        auto * except_transformer = transformer->as<ExceptColumnTransformerNode>();
        auto * replace_transformer = transformer->as<ReplaceColumnTransformerNode>();

        if (except_transformer && except_transformer->isStrict())
            strict_transformer_to_used_column_names.emplace(except_transformer, std::unordered_set<std::string>());
        else if (replace_transformer && replace_transformer->isStrict())
            strict_transformer_to_used_column_names.emplace(replace_transformer, std::unordered_set<std::string>());
    }

    /// See `query_with_deferred_transformer_expressions`.
    const auto * nearest_query_scope = scope.getNearestQueryScope();
    const bool defer_transformer_expressions = query_with_deferred_transformer_expressions
        && nearest_query_scope && nearest_query_scope->scope_node.get() == query_with_deferred_transformer_expressions;

    /** The result of a transformer followed by an `APPLY` transformer with an aggregate function can be used both inside
      * and outside of that aggregate function, as in `* APPLY toInt64 APPLY (x -> tuple(sum(x), x))`. With `group_by_use_nulls`,
      * the GROUP BY keys inside it are Nullable in the second case and keep their types in the first one, so such a transformer
      * is resolved twice, see `transformer_results_before_aggregation`.
      */
    const bool keep_transformer_results_before_aggregation
        = group_by_keys_scope && last_aggregate_apply_transformer && !isInAggregateOrGroupingFunctionScope(scope);

    auto is_aggregate_or_grouping_function = [&](const FunctionNode & function_node)
    {
        const auto & function_name = function_node.getFunctionName();
        return (AggregateFunctionFactory::instance().isAggregateFunctionName(function_name) || function_name == "grouping")
            && !function_node.isWindowCall() && !isLambdaCall(function_node, scope);
    };

    ListNodePtr list = std::make_shared<ListNode>();
    ProjectionNames result_projection_names;
    ProjectionNames node_projection_names;

    /** The matched columns before the transformers replaced them, in the same order as `result_projection_names`.
      * A transformer turns the matched column into an arbitrary expression over it (`APPLY`) or into an unrelated
      * expression (`REPLACE`), but the projection name of the result is usually still derived from the matched column, so
      * the table expression that has to be qualified is the source of the matched column, not of the transformed node.
      */
    std::vector<MatchedColumnBeforeTransformers> matched_columns_before_transformers;

    for (auto & [node, column_name] : matched_expression_nodes_with_names)
    {
        const String name_key = CaseInsensitiveResolution::getNameKey(column_name, scope);

        /// The input of the next transformer, resolved as an argument of an aggregate function.
        QueryTreeNodePtr node_before_aggregation = node;
        bool is_before_last_aggregate_apply_transformer = keep_transformer_results_before_aggregation;
        /** A transformer may be valid only for the Nullable GROUP BY keys, as `x -> getSubcolumn(x, 'null')`, and its result
          * may be used only outside of the aggregate functions of the following transformers, as in `x -> tuple(x, count())`.
          * So if it cannot be resolved as an argument of an aggregate function, the error is reported only when an aggregate
          * function does take its result, see `transformer_results_failed_before_aggregation`.
          */
        std::exception_ptr exception_before_aggregation;
        bool apply_transformer_was_used = false;
        bool replace_transformer_was_used = false;
        bool execute_apply_transformer = false;
        bool execute_replace_transformer = false;
        /// A preceding transformer of the chain was deferred, so `node` is not the input of the following one.
        bool transformer_input_is_deferred = false;
        /// The result of the deferred transformers of the chain, resolved speculatively, or nullptr if it is not known.
        /// See `resolve_deferred_transformer_speculatively`.
        QueryTreeNodePtr deferred_transformer_result = node;

        auto projection_name_it = node_to_projection_name.find(node);
        if (projection_name_it != node_to_projection_name.end())
            result_projection_names.push_back(projection_name_it->second);
        else
            result_projection_names.push_back(column_name);

        matched_columns_before_transformers.push_back({node, result_projection_names.back(), /*projection_name_derived_from_column=*/ true});

        String apply_column_name_prefix;
        /// Prefix the projection name: it carries the qualifier (`f_t2.a`) that tells same-named columns apart.
        String apply_prefixed_projection_name = result_projection_names.back();
        /// Whether the name the next transformer sees for its argument depends on the matched column. It can differ from
        /// whether the display name does: `APPLY (x -> 0, 'f')` names the result `fa`, but a following unprefixed
        /// `APPLY toString` formats the fresh constant by its own name, `toString(0)`, for every column.
        bool argument_name_derived_from_column = true;
        /// The name the next transformer reads for its argument. It may differ from the matched column's name after an
        /// earlier transformer (`p_a` after `APPLY (x -> x, 'p_')`, `plus(a, 1)` after `APPLY (x -> x + 1)`).
        String argument_name = result_projection_names.back();

        const auto & column_transformers = matcher_node_typed.getColumnTransformers().getNodes();
        for (const auto & transformer : column_transformers)
        {
            /// The node this transformer starts from. After resolution we compare against it to
            /// tell an identity lambda (`x -> x` resolves back to this same node) from a freshly
            /// created node (a function/lambda that wraps it). Only a reused node may overwrite
            /// its cached projection name.
            const IQueryTreeNode * input_node_before_transformer = node.get();
            /// The name this matched column carries into the transformer. A name the transformer
            /// changes belongs to this chain alone and may not be published on a shared node.
            const String projection_name_before_transformer = result_projection_names.back();
            /// The name this transformer reads for its argument.
            const String argument_name_before_transformer = argument_name;
            const bool is_last_transformer = transformer.get() == column_transformers.back().get();
            /// Whether the natural name of the node this transformer produces depends on the matched column.
            bool natural_name_derived_from_column = argument_name_derived_from_column;

            if (transformer.get() == last_aggregate_apply_transformer)
                is_before_last_aggregate_apply_transformer = false;

            /// The result of this transformer, resolved as an argument of an aggregate function.
            QueryTreeNodePtr result_before_aggregation;

            /** The matchers qualified by the argument of a deferred `APPLY` lambda, as `x.*` in `x -> tuple(x.* REPLACE (... AS a))`,
              * expand to the fields of its value, and only the transformers applicable to these fields are executed, once per field.
              * So the result of a deferred transformer followed by an `APPLY` lambda is resolved here as well, the same way as
              * without `group_by_use_nulls`, to bind the argument of that lambda in the expanded copy. The `REPLACE` mappings
              * of the matchers inside it are already registered by the expansion of the deferred transformer, so they are not
              * registered again. If the transformer is valid only for the Nullable GROUP BY keys, the result is not known,
              * and the matchers qualified by the argument are not expanded, see `replaceMatchersQualifiedByIdentifier`.
              */
            auto resolve_deferred_transformer_speculatively = [&](auto && resolve)
            {
                if (!deferred_transformer_result)
                    return;

                auto following_transformer_it = std::ranges::find(column_transformers, transformer);
                const bool is_followed_by_lambda = std::any_of(std::next(following_transformer_it), column_transformers.end(), [](const auto & following_transformer)
                {
                    const auto * following_apply_transformer = following_transformer->template as<ApplyColumnTransformerNode>();
                    return following_apply_transformer && following_apply_transformer->getApplyTransformerType() == ApplyColumnTransformerType::LAMBDA;
                });

                if (!is_followed_by_lambda)
                {
                    deferred_transformer_result = nullptr;
                    return;
                }

                const auto * previous_query_with_deferred_transformer_expressions = query_with_deferred_transformer_expressions;
                query_with_deferred_transformer_expressions = nullptr;
                queries_with_suppressed_replace_mappings_registration.push_back(scope.getNearestQueryScope() ? scope.getNearestQueryScope()->scope_node.get() : nullptr);
                const size_t saved_insertions_size = projection_nodes_before_matcher_insertions.size();
                const size_t saved_expressions_stack_size = scope.expressions_in_resolve_process_stack.size();
                SCOPE_EXIT({
                    query_with_deferred_transformer_expressions = previous_query_with_deferred_transformer_expressions;
                    queries_with_suppressed_replace_mappings_registration.pop_back();
                    rollbackProjectionNodesBeforeMatcher(saved_insertions_size);
                });

                try
                {
                    QueryTreeNodePtr result = resolve();
                    if (const auto * result_list = result->as<ListNode>())
                        result = result_list->getNodes().size() == 1 ? result_list->getNodes().front() : nullptr;
                    deferred_transformer_result = std::move(result);
                }
                catch (const Exception &)
                {
                    while (scope.expressions_in_resolve_process_stack.size() > saved_expressions_stack_size)
                        scope.popExpressionNode();

                    deferred_transformer_result = nullptr;
                }
            };
            /// `depends_on_input` is false if the transformer does not use its input, as `APPLY (x -> 0)`. Then the result
            /// is known even if the preceding transformer cannot be resolved as an argument of an aggregate function.
            auto resolve_before_aggregation = [&](bool depends_on_input, auto && resolve)
            {
                if (!is_before_last_aggregate_apply_transformer)
                    return;

                if (exception_before_aggregation)
                {
                    if (depends_on_input)
                        return;
                    exception_before_aggregation = nullptr;

                    /** The input is the result that failed to resolve as an argument of an aggregate function, and resolving it
                      * there rethrows the error, as `x` in `f(x)` with `(y -> 0) AS f`. The value of the input is not used,
                      * so a constant of its type is passed instead.
                      */
                    const auto & input_type = node_before_aggregation->getResultType();
                    node_before_aggregation = std::make_shared<ConstantNode>(input_type->getDefault(), input_type);
                }

                const size_t saved_expressions_stack_size = scope.expressions_in_resolve_process_stack.size();
                scope.expressions_in_resolve_process_stack.enterAggregateFunctionArguments();
                /// The transformer is resolved in the usual way right after this, and that resolution registers the `REPLACE`
                /// mappings of the matchers inside it. Registering them here as well would apply them twice.
                queries_with_suppressed_replace_mappings_registration.push_back(scope.getNearestQueryScope() ? scope.getNearestQueryScope()->scope_node.get() : nullptr);
                SCOPE_EXIT({
                    scope.expressions_in_resolve_process_stack.leaveAggregateFunctionArguments();
                    queries_with_suppressed_replace_mappings_registration.pop_back();
                });

                try
                {
                    result_before_aggregation = resolve();
                }
                catch (const Exception &)
                {
                    while (scope.expressions_in_resolve_process_stack.size() > saved_expressions_stack_size)
                        scope.popExpressionNode();

                    exception_before_aggregation = std::current_exception();
                }
            };

            if (auto * apply_transformer = transformer->as<ApplyColumnTransformerNode>())
            {
                /// Whether the natural name of the transformed result contains the name of its argument.
                bool transformer_name_uses_argument = true;
                const auto & expression_node = apply_transformer->getExpressionNode();
                apply_transformer_was_used = true;

                if (defer_transformer_expressions)
                {
                    /** As for a deferred `REPLACE` below: the expression is not resolved, but the matchers inside it,
                      * in the body of a lambda or in the parameters and arguments of a function, register their `REPLACE`
                      * mappings in the other clauses now, as when it is resolved. The expanded copy is discarded.
                      */
                    const size_t saved_insertions_size = projection_nodes_before_matcher_insertions.size();
                    auto expression_copy = expression_node->clone();
                    if (auto * lambda_copy = expression_copy->as<LambdaNode>())
                    {
                        /** As in `resolveLambda`. A wrong number of arguments is reported by the second expansion.
                          * If a preceding transformer of the chain was deferred, its result, which is the argument of the lambda,
                          * is not known yet. The matchers qualified by the argument, as `x.*` in `x -> tuple(x.*, COLUMNS('c'))`,
                          * are not expanded then: binding the argument to the original column would expand them for a wrong type.
                          * The other matchers of the body, as `COLUMNS('c')`, do not depend on the argument and are expanded.
                          */
                        const auto & lambda_argument_names = lambda_copy->getArguments().getNames();
                        auto & lambda_body = lambda_copy->getExpression();
                        const auto & lambda_argument = transformer_input_is_deferred ? deferred_transformer_result : node;
                        if (lambda_argument_names.size() == 1 && !lambda_argument)
                            replaceMatchersQualifiedByIdentifier(lambda_body, lambda_argument_names.front());

                        if (lambda_argument_names.size() == 1)
                        {
                            auto & lambda_scope = createIdentifierResolveScope(expression_copy, /*parent_scope=*/&scope);
                            QueryExpressionsAliasVisitor visitor(lambda_scope.aliases, lambda_scope.context);
                            visitor.visit(lambda_body);
                            lambda_scope.expression_argument_name_to_node.emplace(lambda_argument_names.front(), lambda_argument ? lambda_argument : node);
                            /// A matcher at the root of the body, as in `x -> COLUMNS('c') REPLACE (1 AS c)`, is expanded as well.
                            if (lambda_body->as<MatcherNode>())
                                resolveExpressionNode(lambda_body, lambda_scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
                            else
                                expandMatchersInsideProjectionExpression(lambda_body, lambda_scope);
                        }
                    }
                    else
                    {
                        /// The matched column is not among the arguments of the copy, so the result of the preceding transformers is not needed.
                        expandMatchersInsideProjectionExpression(expression_copy, scope);
                    }
                    rollbackProjectionNodesBeforeMatcher(saved_insertions_size);

                    resolve_deferred_transformer_speculatively([&]() -> QueryTreeNodePtr
                    {
                        if (apply_transformer->getApplyTransformerType() == ApplyColumnTransformerType::LAMBDA)
                        {
                            auto lambda_expression = expression_node->clone();
                            auto & lambda_scope = createIdentifierResolveScope(lambda_expression, /*parent_scope=*/&scope);
                            resolveLambda(expression_node, lambda_expression, {deferred_transformer_result}, lambda_scope);
                            return lambda_expression->as<LambdaNode &>().getExpression();
                        }

                        auto function_expression = expression_node->clone();
                        function_expression->as<FunctionNode &>().getArguments().getNodes().push_back(deferred_transformer_result);
                        scope.pushExpressionNode(function_expression);
                        SCOPE_EXIT({ scope.popExpressionNode(); });
                        resolveFunction(function_expression, scope);
                        return function_expression;
                    });

                    transformer_input_is_deferred = true;
                    continue;
                }

                apply_column_name_prefix = apply_transformer->getColumnNamePrefix();

                if (apply_transformer->getApplyTransformerType() == ApplyColumnTransformerType::LAMBDA)
                {
                    /// A named `APPLY (x -> <matcher>, 'prefix')` whose lambda body is itself a
                    /// bare matcher/asterisk (`*`, `t.*`, `COLUMNS(...)`) has no column to attach
                    /// the prefix to. The legacy path rejects this with BAD_ARGUMENTS (it calls
                    /// setAlias on a non-aliasable asterisk node); reject it here too, before the
                    /// matcher is expanded into a column list and the reused column is silently
                    /// renamed. A matcher nested inside a function (`x -> tuple(*)`) is not a bare
                    /// matcher and stays allowed, matching the legacy path.
                    if (!apply_column_name_prefix.empty()
                        && expression_node->as<LambdaNode &>().getExpression()->getNodeType() == QueryTreeNodeType::MATCHER)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "APPLY transformer {} sets a name prefix on an asterisk or COLUMNS matcher, "
                            "which does not name a single column. In scope {}",
                            transformer->formatASTForErrorMessage(),
                            scope.scope_node->formatASTForErrorMessage());

                    /// A lambda body can only learn a matched column's name from this map; the FUNCTION branch below also reads its alias.
                    node_to_projection_name.emplace(node, result_projection_names.back());

                    const auto & lambda_before_aggregation = expression_node->as<LambdaNode &>();
                    /// Only matters if the preceding transformer failed, see `resolve_before_aggregation`.
                    const bool lambda_may_depend_on_argument = !exception_before_aggregation || lambdaBodyMayDependOnArgument(
                        lambda_before_aggregation.getExpression(), lambda_before_aggregation.getArguments().getNames().front(), scope,
                        lambda_before_aggregation.getArguments().getNames());

                    resolve_before_aggregation(lambda_may_depend_on_argument, [&]
                    {
                        auto lambda_expression_before_aggregation = expression_node->clone();
                        auto & lambda_scope_before_aggregation = createIdentifierResolveScope(lambda_expression_before_aggregation, /*parent_scope=*/&scope);
                        resolveLambda(expression_node, lambda_expression_before_aggregation, {node_before_aggregation}, lambda_scope_before_aggregation);
                        return lambda_expression_before_aggregation->as<LambdaNode &>().getExpression();
                    });

                    auto lambda_expression_to_resolve = expression_node->clone();
                    auto & lambda_scope = createIdentifierResolveScope(lambda_expression_to_resolve, /*parent_scope=*/&scope);
                    lambda_scope.sql_udf_calls_not_substituted = true;
                    node_projection_names = resolveLambda(expression_node, lambda_expression_to_resolve, {node}, lambda_scope);
                    auto & lambda_expression_to_resolve_typed = lambda_expression_to_resolve->as<LambdaNode &>();
                    node = lambda_expression_to_resolve_typed.getExpression();

                    /// A lambda that ignores its argument (`x -> 0`, `x -> b + c`) names the result after its body alone, so
                    /// qualifying the matched column would not change that name.
                    const auto & unresolved_lambda = expression_node->as<LambdaNode &>();
                    transformer_name_uses_argument = lambdaBodyMayUseArgument(
                        unresolved_lambda.getExpression(), unresolved_lambda.getArguments().getNames().front());
                }
                else if (apply_transformer->getApplyTransformerType() == ApplyColumnTransformerType::FUNCTION)
                {
                    /** A function that is a lambda alias or a SQL user defined function may ignore its input as well,
                      * as `f` in `WITH (y -> 0) AS f SELECT * APPLY f`. The input is its last argument.
                      */
                    bool function_may_depend_on_input = true;
                    if (exception_before_aggregation)
                    {
                        const auto & apply_function = expression_node->as<FunctionNode &>();
                        QueryTreeNodePtr function_lambda;
                        if (!apply_function.isWindowCall())
                        {
                            function_lambda = tryResolveIdentifier({Identifier{apply_function.getFunctionName()}, IdentifierLookupContext::FUNCTION}, scope).resolved_identifier;
                            if (!function_lambda)
                            {
                                if (auto user_defined_function = UserDefinedSQLFunctionFactory::instance().tryGet(apply_function.getFunctionName()))
                                    function_lambda = tryGetLambdaFromUserDefinedSQLFunctions(user_defined_function, scope.context);
                            }
                        }

                        if (const auto * lambda_node = function_lambda ? function_lambda->as<LambdaNode>() : nullptr)
                        {
                            const auto & lambda_argument_names = lambda_node->getArguments().getNames();
                            const size_t input_position = apply_function.getArguments().getNodes().size();
                            if (input_position < lambda_argument_names.size())
                                function_may_depend_on_input = lambdaBodyMayDependOnArgument(
                                    lambda_node->getExpression(), lambda_argument_names[input_position], scope, lambda_argument_names);
                        }
                    }

                    resolve_before_aggregation(function_may_depend_on_input, [&]
                    {
                        auto function_before_aggregation = expression_node->clone();
                        function_before_aggregation->as<FunctionNode &>().getArguments().getNodes().push_back(node_before_aggregation);
                        scope.pushExpressionNode(function_before_aggregation);
                        SCOPE_EXIT({ scope.popExpressionNode(); });
                        resolveFunction(function_before_aggregation, scope);
                        return function_before_aggregation;
                    });

                    auto function_to_resolve_untyped = expression_node->clone();
                    auto & function_to_resolve_typed = function_to_resolve_untyped->as<FunctionNode &>();
                    /// An aggregate function gets the result of the preceding transformers with the GROUP BY keys in their original types.
                    const bool is_aggregate_function = is_aggregate_or_grouping_function(function_to_resolve_typed);
                    if (is_aggregate_function && exception_before_aggregation)
                        std::rethrow_exception(exception_before_aggregation);
                    function_to_resolve_typed.getArguments().getNodes().push_back(is_aggregate_function ? node_before_aggregation : node);
                    /// Push the function onto the resolve stack so that argument resolution
                    /// sees this scope as being inside the function. This matters for aggregate
                    /// functions: without it, matched columns appended as arguments would be
                    /// converted to Nullable in resolveExpressionNode (when group_by_use_nulls=1
                    /// and the column is a GROUP BY key), causing a type mismatch with the
                    /// non-Nullable aggregation input. The lambda branch is unaffected because
                    /// resolveLambda resolves the body via resolveExpressionNode, which itself
                    /// pushes the aggregate function before resolving its arguments.
                    {
                        scope.pushExpressionNode(function_to_resolve_untyped);
                        SCOPE_EXIT({ scope.popExpressionNode(); });
                        const bool previous_sql_udf_calls_not_substituted = scope.sql_udf_calls_not_substituted;
                        scope.sql_udf_calls_not_substituted = true;
                        SCOPE_EXIT({ scope.sql_udf_calls_not_substituted = previous_sql_udf_calls_not_substituted; });
                        node_projection_names = resolveFunction(function_to_resolve_untyped, scope);
                    }
                    node = function_to_resolve_untyped;
                }
                else
                {
                    throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                        "Unsupported apply matcher expression type. Expected lambda or function apply transformer. Actual: {}. In scope {}",
                        transformer->formatASTForErrorMessage(),
                        scope.scope_node->formatASTForErrorMessage());
                }

                /// The natural name of the result depends on the matched column only if it contains the argument name and
                /// that name does. A prefix keeps the display name the transformer received, which is derived from the
                /// column only if no earlier transformer has discarded it (`APPLY (x -> 0) APPLY (x -> x, 'f')` produces
                /// `f0` for every column); otherwise the display name is the natural one.
                /// This is the name of the call (`f(a)` for `WITH (y -> 0) AS f SELECT * APPLY f`), which still depends on the
                /// column even if the call is replaced by a body ignoring its argument. The name a following transformer reads
                /// can differ from it; it is handled below.
                auto & matched_column = matched_columns_before_transformers.back();
                natural_name_derived_from_column = argument_name_derived_from_column && transformer_name_uses_argument;
                if (apply_column_name_prefix.empty())
                    matched_column.projection_name_derived_from_column = natural_name_derived_from_column;

                execute_apply_transformer = true;
            }
            else if (auto * except_transformer = transformer->as<ExceptColumnTransformerNode>())
            {
                if (apply_transformer_was_used || replace_transformer_was_used)
                    continue;

                if (except_transformer->isColumnMatching(column_name, name_key))
                {
                    if (except_transformer->isStrict())
                        strict_transformer_to_used_column_names[except_transformer].insert(name_key);

                    node = {};
                    break;
                }
            }
            else if (auto * replace_transformer = transformer->as<ReplaceColumnTransformerNode>())
            {
                if (apply_transformer_was_used || replace_transformer_was_used)
                    continue;

                auto replace_expression = replace_transformer->findReplacementExpression(name_key);
                if (!replace_expression)
                    continue;

                /// `REPLACE (<matcher> AS a)` renames the matched column to the replacement's
                /// name, but a bare matcher/asterisk replacement (`COLUMNS('a')`, `*`, `t.*`)
                /// has no single name to carry. The legacy path rejects this with BAD_ARGUMENTS
                /// (setAlias on a non-aliasable asterisk node); reject it here too instead of
                /// expanding the matcher and renaming the reused column.
                if (replace_expression->getNodeType() == QueryTreeNodeType::MATCHER)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "REPLACE transformer {} uses an asterisk or COLUMNS matcher as the replacement "
                        "for column '{}', which does not name a single column. In scope {}",
                        transformer->formatASTForErrorMessage(),
                        column_name,
                        scope.scope_node->formatASTForErrorMessage());

                replace_transformer_was_used = true;
                apply_prefixed_projection_name = column_name;
                /// The result is displayed under the name of the replaced column, but the replacement node keeps its own
                /// name, which a following transformer uses for its argument: `REPLACE (0 AS a) APPLY toString` produces
                /// `toString(0)` for every column.
                natural_name_derived_from_column = false;
                matched_columns_before_transformers.back().projection_name_derived_from_column = true;

                if (replace_transformer->isStrict())
                    strict_transformer_to_used_column_names[replace_transformer].insert(name_key);

                replace_transformer_mappings[name_key] = replace_expression;

                if (defer_transformer_expressions)
                {
                    /** The expression is not resolved, but the matchers inside it register their `REPLACE` mappings
                      * in the other clauses now, before the mappings of this matcher, as when it is resolved.
                      * The expanded copy is discarded, and the second expansion does not rewrite the other clauses again.
                      */
                    auto replace_expression_copy = replace_expression->clone();
                    const size_t saved_insertions_size = projection_nodes_before_matcher_insertions.size();
                    expandMatchersInsideProjectionExpression(replace_expression_copy, scope);
                    rollbackProjectionNodesBeforeMatcher(saved_insertions_size);

                    resolve_deferred_transformer_speculatively([&]() -> QueryTreeNodePtr
                    {
                        auto replacement = replace_expression->clone();
                        resolveExpressionNode(replacement, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
                        return replacement;
                    });

                    transformer_input_is_deferred = true;
                    continue;
                }

                resolve_before_aggregation(/*depends_on_input=*/ true, [&]
                {
                    auto replace_expression_before_aggregation = replace_expression->clone();
                    resolveExpressionNode(replace_expression_before_aggregation, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
                    return replace_expression_before_aggregation;
                });

                node = replace_expression->clone();
                node_projection_names = resolveExpressionNode(node, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

                /** If replace expression resolved as single node, we want to use replace column name as result projection name, instead
                  * of using replace expression projection name.
                  *
                  * Example: SELECT * REPLACE id + 5 AS id FROM test_table;
                  */
                if (node_projection_names.size() == 1)
                    node_projection_names[0] = column_name;

                execute_replace_transformer = true;
            }

            if (execute_apply_transformer || execute_replace_transformer)
            {
                if (auto * node_list = node->as<ListNode>())
                {
                    auto & node_list_nodes = node_list->getNodes();
                    size_t node_list_nodes_size = node_list_nodes.size();

                    /// A named `APPLY (x -> untuple(x), 'prefix')` or a `REPLACE (untuple(a) AS a)`
                    /// resolves to a list of `tupleElement` calls, one per tuple field. The legacy
                    /// path expands each element (`f_a.1`/`f_a.id` for APPLY, `a.1`/`a.id` for
                    /// REPLACE), so expand the whole list here as sibling projection columns.
                    /// This also fires for a single-field tuple (a size-1 list): the legacy path
                    /// keeps the field suffix there too (`f_a.id`, `a.1`), so we must not fall
                    /// through to the generic single-node path that would drop it. Only when this
                    /// is the terminal transformer: a transformer chained after `untuple` is
                    /// rejected by both analyzers, so leave it to the throw below.
                    const bool expand_named_untuple = is_last_transformer
                        && isUntupleExpansion(node_list_nodes)
                        && ((execute_apply_transformer && !apply_column_name_prefix.empty())
                            || execute_replace_transformer);
                    if (expand_named_untuple)
                    {
                        for (size_t i = 0; i < node_list_nodes_size; ++i)
                        {
                            /// Base each element on the display name feeding untuple. For APPLY that
                            /// is the accumulated prefixed name (a direct untuple keeps `f_a.1`, a
                            /// chained one follows the prior transformer: `q_p_a.1`, `q_identity(a).1`).
                            /// For REPLACE the prefix is empty and the accumulator is the replaced
                            /// column name, so this yields `a.1` (matching `ActionsVisitor::doUntuple`,
                            /// which aliases the untuple to the REPLACE target name).
                            String element_projection_name = apply_column_name_prefix + apply_prefixed_projection_name
                                + '.' + getTupleElementName(node_list_nodes[i]);

                            /// The first element reuses the name slot already pushed for this
                            /// matched column; the rest add new sibling slots.
                            if (i != 0)
                            {
                                result_projection_names.push_back({});
                                /// Every element derives its name from the same matched column.
                                matched_columns_before_transformers.push_back(matched_columns_before_transformers.back());
                            }
                            result_projection_names.back() = element_projection_name;

                            node_to_projection_name.emplace(node_list_nodes[i], element_projection_name);

                            /// Push all but the last element now; the last stays in `node` so
                            /// the loop tail pushes it, keeping the node/name counts in sync.
                            if (i + 1 < node_list_nodes_size)
                                list->getNodes().push_back(node_list_nodes[i]);
                        }
                        node = node_list_nodes.back();
                        node_projection_names.clear();
                        break;
                    }

                    if (node_list_nodes_size != 1)
                        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                            "{} transformer {} resolved as list node with size {}. Expected 1. In scope {}",
                            execute_apply_transformer ? "APPLY" : "REPLACE",
                            transformer->formatASTForErrorMessage(),
                            node_list_nodes_size,
                            scope.scope_node->formatASTForErrorMessage());

                    node = node_list_nodes[0];
                }

                if (node_projection_names.size() != 1)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Matcher node expected 1 projection name. Actual: {}", node_projection_names.size());

                /// The natural resolved name of `node` after this transformer (e.g. `toString(a)`,
                /// `identity(a)`). A later chained transformer must see this as its argument name,
                /// so this is what a freshly created node stores in node_to_projection_name.
                String natural_projection_name = node_projection_names[0];

                if (execute_apply_transformer && !apply_column_name_prefix.empty())
                {
                    /// `APPLY (expr, 'prefix')` names the result `prefix` + the column's name before this
                    /// transformer, so chained prefixes accumulate: `q_` + `p_` + `a`.
                    apply_prefixed_projection_name = apply_column_name_prefix + apply_prefixed_projection_name;
                    result_projection_names.back() = apply_prefixed_projection_name;
                }
                else
                {
                    result_projection_names.back() = natural_projection_name;
                    apply_prefixed_projection_name = natural_projection_name;
                }
                /// Whether the transformer resolved back to the very node it started from
                /// (an identity lambda `x -> x`). A function/lambda that wraps the input is a
                /// fresh node instead.
                const bool node_pointer_reused = node.get() == input_node_before_transformer;
                if (node_pointer_reused)
                {
                    /// The reused node is this column's canonical node, shared with every other
                    /// expression in the query, so a name only this chain sees (an APPLY prefix, or
                    /// an alias inside the lambda body) goes on a private copy, never on it.
                    const bool node_is_private_copy = execute_apply_transformer
                        && result_projection_names.back() != projection_name_before_transformer;
                    if (node_is_private_copy)
                        node = node->clone();

                    /// Reused node: the legacy AST path has no equivalent (an identity lambda
                    /// cannot be expressed there), so we carry the accumulated (prefixed) name.
                    /// Overwrite, not emplace: the node may already be in the map, so a chained
                    /// transformer must observe the updated name (`APPLY (identity, 'p_') APPLY toString`
                    /// -> `toString(p_a)`).
                    node_to_projection_name.insert_or_assign(node, result_projection_names.back());
                    argument_name = result_projection_names.back();
                    argument_name_derived_from_column = matched_columns_before_transformers.back().projection_name_derived_from_column;
                    /// resolveExpressionNode reads resolved_expressions before node_to_projection_name,
                    /// so the name must reach that cache too. A private copy has no entry yet.
                    if (execute_apply_transformer)
                    {
                        if (node_is_private_copy)
                            resolved_expressions.emplace(node, ProjectionNames{result_projection_names.back()});
                        else if (auto resolved_it = resolved_expressions.find(node); resolved_it != resolved_expressions.end())
                            resolved_it->second = {result_projection_names.back()};
                    }
                }
                else
                {
                    /// Freshly created node: store its natural name, not the prefix alias, so a
                    /// later unprefixed `APPLY f` formats its argument from the real expression
                    /// (`toString(identity(a))`, `upper(toString(a))`), matching the legacy path.
                    /// The prefix only affects this column's terminal display name above.
                    node_to_projection_name.emplace(node, natural_projection_name);
                    argument_name = natural_projection_name;
                    argument_name_derived_from_column = natural_name_derived_from_column;

                    /// A following transformer reads the cached name of the node rather than `natural_projection_name` when
                    /// the node already has one (see resolveExpressionNode). A named lambda or a SQL UDF is replaced by its
                    /// resolved body, which is cached under its own name: `0` for `WITH (y -> 0) AS f ... APPLY f`, `z` for
                    /// `WITH (y -> (y + 1 AS z)) AS f ... APPLY f`. Then the dependence is that of the name actually read.
                    if (execute_apply_transformer && argument_name_derived_from_column)
                    {
                        String argument_name_for_next_transformer = natural_projection_name;
                        if (auto resolved_it = resolved_expressions.find(node);
                            resolved_it != resolved_expressions.end() && resolved_it->second.size() == 1)
                            argument_name_for_next_transformer = resolved_it->second.front();
                        else if (node->hasAlias())
                            argument_name_for_next_transformer = node->getAlias();
                        else if (auto name_it = node_to_projection_name.find(node); name_it != node_to_projection_name.end())
                            argument_name_for_next_transformer = name_it->second;

                        /// The cached name keeps the names of nested calls (`plus(f(a), 1)`) even if their resolved bodies
                        /// no longer contain the column (`plus(0, 1)`), so the name itself is checked as well. The argument
                        /// may already be renamed by an earlier transformer (`plus(f(p_a), 1)` after `APPLY (x -> x, 'p_')`),
                        /// so look for the name this transformer read for its argument, not only for the column's name.
                        if (argument_name_for_next_transformer != natural_projection_name)
                            argument_name_derived_from_column = resolvedExpressionNameMayContainMatchedColumn(
                                    node, matched_columns_before_transformers.back().node)
                                || projectionNameMayContainColumnName(argument_name_for_next_transformer, argument_name_before_transformer)
                                || projectionNameMayContainColumnName(
                                    argument_name_for_next_transformer, matched_columns_before_transformers.back().name);
                        argument_name = argument_name_for_next_transformer;
                    }
                }
                node_projection_names.clear();

                /// A list is not a valid input of a following transformer, see above.
                if (result_before_aggregation)
                {
                    if (const auto * list_before_aggregation = result_before_aggregation->as<ListNode>())
                        result_before_aggregation = list_before_aggregation->getNodes().size() == 1 ? list_before_aggregation->getNodes().front() : nullptr;
                }

                if (result_before_aggregation && result_before_aggregation != node)
                    transformer_results_before_aggregation[node] = result_before_aggregation;
                else if (exception_before_aggregation && is_before_last_aggregate_apply_transformer && node.get() != input_node_before_transformer)
                    transformer_results_failed_before_aggregation[node] = exception_before_aggregation;

                node_before_aggregation = result_before_aggregation ? result_before_aggregation : node;
            }
        }

        if (node)
        {
            list->getNodes().push_back(node);
        }
        else
        {
            result_projection_names.pop_back();
            matched_columns_before_transformers.pop_back();
        }
    }

    validateMatchedColumnsFromJoinCanBeQualified(matcher_node, matched_columns_before_transformers, result_projection_names, scope);

    for (auto & [strict_transformer, used_column_names] : strict_transformer_to_used_column_names)
    {
        auto strict_transformer_type = strict_transformer->getTransformerType();
        const Names * strict_transformer_column_names = nullptr;

        switch (strict_transformer_type)
        {
            case ColumnTransfomerType::EXCEPT:
            {
                const auto * except_transformer = static_cast<const ExceptColumnTransformerNode *>(strict_transformer);
                const auto & except_names = except_transformer->getExceptColumnNames();

                if (except_names.size() != used_column_names.size())
                    strict_transformer_column_names = &except_transformer->getExceptColumnNames();

                break;
            }
            case ColumnTransfomerType::REPLACE:
            {
                const auto * replace_transformer = static_cast<const ReplaceColumnTransformerNode *>(strict_transformer);
                const auto & replacement_names = replace_transformer->getReplacementsNames();

                if (replacement_names.size() != used_column_names.size())
                    strict_transformer_column_names = &replace_transformer->getReplacementsNames();

                break;
            }
            default:
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Expected strict EXCEPT or REPLACE column transformer. Actual: type {}. In scope {}",
                    toString(strict_transformer_type),
                    scope.scope_node->formatASTForErrorMessage());
            }
        }

        if (!strict_transformer_column_names)
            continue;

        Names non_matched_column_names;
        size_t strict_transformer_column_names_size = strict_transformer_column_names->size();
        for (size_t i = 0; i < strict_transformer_column_names_size; ++i)
        {
            const auto & column_name = (*strict_transformer_column_names)[i];
            if (!used_column_names.contains(column_name))
                non_matched_column_names.push_back(column_name);
        }

        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Strict {} column transformer {} expects following column(s) : {}. In scope {}",
            toString(strict_transformer_type),
            strict_transformer->formatASTForErrorMessage(),
            fmt::join(non_matched_column_names, ", "),
            scope.scope_node->formatASTForErrorMessage());
    }

    auto original_ast = matcher_node->getOriginalAST();
    matcher_node = std::move(list);
    if (original_ast)
        matcher_node->setOriginalAST(original_ast);

    /// Apply REPLACE transformer mappings to the other clauses of the query the matcher is resolved in.
    /// A matcher in a lambda body is resolved in a child scope and does not change the outer query.
    /// A speculative resolution does not apply them, see `queries_with_suppressed_replace_mappings_registration`.
    if (!replace_transformer_mappings.empty())
    {
        auto * query_scope = scope.getNearestQueryScope();
        if (query_scope == &scope && query_scope->scope_node
            && std::ranges::find(queries_with_suppressed_replace_mappings_registration, query_scope->scope_node.get())
                == queries_with_suppressed_replace_mappings_registration.end())
        {
            auto * query_node = query_scope->scope_node->as<QueryNode>();
            if (query_node)
            {
                /// Returns true if an identifier was replaced.
                auto replace_identifiers_in_node = [&](QueryTreeNodePtr & node) -> bool
                {
                    if (!node)
                        return false;

                    /// The other clauses of a query with the projection matchers expanded for the second time
                    /// were already rewritten by the first expansion, see `resolveQuery`. The projection and
                    /// the `WINDOW` clause are restored to their state before the first expansion, so they are rewritten again.
                    if (query_node == query_with_replaced_clauses
                        && node != query_node->getProjectionNode()
                        && node != query_node->getWindowNode())
                        return false;

                    /// Without `group_by_use_nulls` the projection is already resolved when the other clauses are,
                    /// so their matchers do not rewrite it, see `queries_with_deferred_projection`.
                    if (node == query_node->getProjectionNode() && queries_with_deferred_projection.contains(query_node))
                        return false;

                    return replaceIdentifiersWithTransformerMappings(node, replace_transformer_mappings, projection_nodes_before_matcher);
                };

                if (query_node->getWhere())
                {
                    auto where_node = query_node->getWhere();
                    replace_identifiers_in_node(where_node);
                    query_node->getWhere() = where_node;
                }

                if (query_node->hasHaving())
                {
                    auto having_node = query_node->getHaving();
                    replace_identifiers_in_node(having_node);
                    query_node->getHaving() = having_node;
                }

                if (query_node->getPrewhere())
                {
                    auto prewhere_node = query_node->getPrewhere();
                    replace_identifiers_in_node(prewhere_node);
                    query_node->getPrewhere() = prewhere_node;
                }

                if (query_node->hasOrderBy())
                {
                    auto order_by_node = query_node->getOrderByNode();
                    replace_identifiers_in_node(order_by_node);
                    query_node->getOrderByNode() = order_by_node;
                }

                if (query_node->hasGroupBy())
                {
                    auto group_by_node = query_node->getGroupByNode();
                    replace_identifiers_in_node(group_by_node);
                    query_node->getGroupByNode() = group_by_node;
                }

                if (query_node->hasLimitBy())
                {
                    auto limit_by_node = query_node->getLimitByNode();
                    replace_identifiers_in_node(limit_by_node);
                    query_node->getLimitByNode() = limit_by_node;
                }

                if (query_node->hasLimitAfter())
                {
                    auto limit_after_node = query_node->getLimitAfter();
                    replace_identifiers_in_node(limit_after_node);
                    query_node->getLimitAfter() = limit_after_node;
                }

                if (query_node->hasLimitUntil())
                {
                    auto limit_until_node = query_node->getLimitUntil();
                    replace_identifiers_in_node(limit_until_node);
                    query_node->getLimitUntil() = limit_until_node;
                }

                if (query_node->hasWindow())
                {
                    auto window_node = query_node->getWindowNode();
                    /// The snapshots of the named windows stay shared if no definition refers to a replaced name.
                    if (replace_identifiers_in_node(window_node))
                        ++named_windows_generation;
                    query_node->getWindowNode() = window_node;

                    /// The `WINDOW` clause will be restored before the second expansion of the projection matchers,
                    /// so the rewrite is replayed on it afterwards, see `resolveQuery`.
                    if (auto replay_it = window_rewrites_to_replay.find(query_node); replay_it != window_rewrites_to_replay.end())
                        replay_it->second.push_back(replace_transformer_mappings);
                }

                if (query_node->hasQualify())
                {
                    auto qualify_node = query_node->getQualify();
                    replace_identifiers_in_node(qualify_node);
                    query_node->getQualify() = qualify_node;
                }

                {
                    auto projection_node = query_node->getProjectionNode();
                    replace_identifiers_in_node(projection_node);
                    query_node->getProjectionNode() = projection_node;
                }
            }
        }
    }

    return result_projection_names;
}

namespace
{

/** Replace the short identifiers with the given names by the copies of the given nodes, in place.
  * A nested lambda with an equally named argument shadows the name, and the subqueries are not looked into.
  */
void bindShortIdentifiers(QueryTreeNodePtr & node, const std::unordered_map<std::string, QueryTreeNodePtr> & bindings)
{
    if (!node || bindings.empty())
        return;

    if (const auto * identifier_node = node->as<IdentifierNode>())
    {
        const auto & identifier = identifier_node->getIdentifier();
        if (identifier.isShort())
        {
            if (auto binding_it = bindings.find(identifier.getFullName()); binding_it != bindings.end())
                node = binding_it->second->clone();
        }
        return;
    }

    if (node->as<QueryNode>() || node->as<UnionNode>())
        return;

    if (auto * lambda_node = node->as<LambdaNode>())
    {
        auto unshadowed_bindings = bindings;
        for (const auto & argument_name : lambda_node->getArguments().getNames())
            unshadowed_bindings.erase(argument_name);
        bindShortIdentifiers(lambda_node->getExpression(), unshadowed_bindings);
        return;
    }

    for (auto & child : node->getChildren())
        bindShortIdentifiers(child, bindings);
}

/// Whether the expression contains a matcher of its own query, outside of the subqueries.
bool containsMatcherNode(const QueryTreeNodePtr & node)
{
    if (!node)
        return false;

    if (node->as<MatcherNode>())
        return true;

    if (node->as<QueryNode>() || node->as<UnionNode>())
        return false;

    for (const auto & child : node->getChildren())
    {
        if (containsMatcherNode(child))
            return true;
    }

    return false;
}

/// The results of `isSelfContainedConstantExpression` for the bodies of the called lambdas, by the name of the called function.
/// The name is looked up in the same way everywhere in one expression, so each body is checked once, and a chain of lambdas
/// calling each other several times is not checked exponentially many times. A body being checked is not self-contained,
/// so a recursive lambda is not.
using CalledLambdaBodiesSelfContained = std::unordered_map<std::string, bool>;

bool isSelfContainedConstantExpressionImpl(
    const QueryTreeNodePtr & node,
    const std::function<QueryTreeNodePtr(const FunctionNode &)> & try_get_called_lambda,
    const std::unordered_set<std::string> & lambda_arguments,
    CalledLambdaBodiesSelfContained & called_lambda_bodies)
{
    if (node->getNodeType() == QueryTreeNodeType::CONSTANT)
        return true;

    if (const auto * identifier_node = node->as<IdentifierNode>())
    {
        const auto & identifier = identifier_node->getIdentifier();
        return identifier.isShort() && lambda_arguments.contains(identifier.getFullName());
    }

    /// The body of an already resolved lambda refers to its arguments by columns with the lambda as the source.
    if (const auto * column_node = node->as<ColumnNode>())
    {
        auto column_source = column_node->getColumnSourceOrNull();
        return column_source && column_source->getNodeType() == QueryTreeNodeType::LAMBDA;
    }

    const auto * function_node = node->as<FunctionNode>();
    if (!function_node || function_node->isWindowCall())
        return false;

    auto is_self_contained = [&](const QueryTreeNodePtr & child)
    {
        return isSelfContainedConstantExpressionImpl(child, try_get_called_lambda, lambda_arguments, called_lambda_bodies);
    };
    if (!std::ranges::all_of(function_node->getParameters().getNodes(), is_self_contained)
        || !std::ranges::all_of(function_node->getArguments().getNodes(), is_self_contained))
        return false;

    const auto & function_name = function_node->getFunctionName();
    if (auto it = called_lambda_bodies.find(function_name); it != called_lambda_bodies.end())
        return it->second;

    auto lambda = try_get_called_lambda(*function_node);
    if (!lambda)
        return true;

    const auto * lambda_node = lambda->as<LambdaNode>();
    if (!lambda_node)
        return false;

    called_lambda_bodies.emplace(function_name, false);

    /// The body of the lambda sees only its own arguments.
    const auto & argument_names = lambda_node->getArguments().getNames();
    std::unordered_set<std::string> body_arguments(argument_names.begin(), argument_names.end());
    bool result = isSelfContainedConstantExpressionImpl(lambda_node->getExpression(), try_get_called_lambda, body_arguments, called_lambda_bodies);
    called_lambda_bodies[function_name] = result;
    return result;
}

/** Whether the expression consists only of constants and functions, as `1 = 1`.
  * Such an expression does not depend on the GROUP BY keys and can be resolved before them.
  * `try_get_called_lambda` returns the lambda that `resolveFunction` calls instead of the function with this name,
  * or nothing if the name refers to a function. A call of a lambda is self-contained if the body of the lambda is,
  * where the identifiers of the lambda arguments are allowed. `lambda_arguments` are the arguments visible at `node`.
  * There is no limit on the depth: the expression is resolved anyway, and its depth is limited by the parser.
  */
bool isSelfContainedConstantExpression(
    const QueryTreeNodePtr & node,
    const std::function<QueryTreeNodePtr(const FunctionNode &)> & try_get_called_lambda,
    const std::unordered_set<std::string> & lambda_arguments)
{
    CalledLambdaBodiesSelfContained called_lambda_bodies;
    return isSelfContainedConstantExpressionImpl(node, try_get_called_lambda, lambda_arguments, called_lambda_bodies);
}

/** The order in which `resolveFunction` resolves the arguments of `if` or `multiIf` with constant conditions,
  * and whether each argument is in an unreachable branch (and may fail to resolve without an error).
  * The arguments are not resolved yet, so the value of a condition is obtained by `try_extract_constant_condition`.
  * Returns nothing if the conditions are not constant: then the arguments are resolved from left to right.
  */
std::optional<std::pair<std::vector<size_t>, std::vector<bool>>> getConstantConditionalResolutionOrder(
    const FunctionNode & function_node,
    const std::function<std::optional<bool>(const QueryTreeNodePtr &)> & try_extract_constant_condition)
{
    const auto & arguments = function_node.getArguments().getNodes();
    const size_t arguments_size = arguments.size();

    std::vector<size_t> order;
    order.reserve(arguments_size);
    std::vector<bool> unreachable(arguments_size, false);

    if (function_node.getFunctionName() == "if")
    {
        if (arguments_size != 3)
            return {};

        auto constant_condition = try_extract_constant_condition(arguments[0]);
        if (!constant_condition)
            return {};

        const size_t live_index = *constant_condition ? 1 : 2;
        const size_t dead_index = *constant_condition ? 2 : 1;
        unreachable[dead_index] = true;
        order = {0, dead_index, live_index};
        return std::make_pair(std::move(order), std::move(unreachable));
    }

    if (function_node.getFunctionName() != "multiIf" || arguments_size < 3 || arguments_size % 2 == 0)
        return {};

    /// See the handling of `multiIf` in `resolveFunction`.
    const size_t pairs_count = arguments_size / 2;
    const size_t else_index = arguments_size - 1;
    size_t live_index = else_index;

    for (size_t pair = 0; pair < pairs_count; ++pair)
    {
        auto constant_condition = try_extract_constant_condition(arguments[2 * pair]);
        if (!constant_condition)
            return {};

        order.push_back(2 * pair);
        if (*constant_condition)
        {
            live_index = 2 * pair + 1;
            break;
        }
    }

    for (size_t pair = 0; pair < pairs_count; ++pair)
    {
        const size_t condition_index = 2 * pair;
        const size_t value_index = condition_index + 1;

        if (value_index == live_index)
            continue;

        /// The conditions after the selected one are unreachable as well.
        if (value_index > live_index)
        {
            order.push_back(condition_index);
            unreachable[condition_index] = true;
        }

        order.push_back(value_index);
        unreachable[value_index] = true;
    }

    if (live_index != else_index)
    {
        order.push_back(else_index);
        unreachable[else_index] = true;
    }

    order.push_back(live_index);
    return std::make_pair(std::move(order), std::move(unreachable));
}

}

/** The definitions of all named windows of the nearest query, by name, as of now, see `lambda_call_window_snapshots`.
  * The snapshots are shared until the definitions change, so many calls of lambdas do not copy all windows each.
  * Nothing if the query has no named windows.
  */
std::shared_ptr<const QueryAnalyzer::NamedWindowSnapshotsByName> QueryAnalyzer::getNamedWindowSnapshots(IdentifierResolveScope & scope)
{
    auto * query_scope = scope.getNearestQueryScope();
    if (!query_scope || query_scope->window_name_to_window_node.empty())
        return {};

    auto & cache = named_window_snapshots_cache;
    if (cache.snapshots && cache.query_node == query_scope->scope_node && cache.generation == named_windows_generation)
        return cache.snapshots;

    auto snapshots = std::make_shared<NamedWindowSnapshotsByName>();
    for (const auto & [window_name, named_window_node] : query_scope->window_name_to_window_node)
        snapshots->emplace(window_name, named_window_node->clone());

    cache = {query_scope->scope_node, named_windows_generation, snapshots};
    return snapshots;
}

/** Whether `resolveFunction` calls a lambda bound to the name of the function, instead of the function itself.
  * The name is looked up exactly as in `resolveFunction`: the provisional map of the lambda aliases holds the aliases
  * of short identifiers as well (`SELECT a AS count, count(*)`), and some aliases of the outer scopes are not visible.
  */
bool QueryAnalyzer::isLambdaCall(const FunctionNode & function_node, IdentifierResolveScope & scope)
{
    if (function_node.isWindowCall())
        return false;

    return tryResolveIdentifier({Identifier{function_node.getFunctionName()}, IdentifierLookupContext::FUNCTION}, scope).isResolved();
}

/** The lambda that `resolveFunction` calls instead of the function with the name `function_name`: a lambda bound to the name
  * by an alias, or the body of a SQL user defined function, as `() -> getSubcolumn(number, 'null')` in `CREATE FUNCTION f AS ...`.
  * Nothing if the name refers to an ordinary function. A non-lambda node is returned if the function is called in another way,
  * so that the call is treated conservatively.
  */
QueryTreeNodePtr QueryAnalyzer::tryGetCalledLambdaBeforeResolution(const std::string & function_name, IdentifierResolveScope & scope)
{
    /// As in `resolveFunction`, a lambda alias shadows a SQL user defined function.
    if (auto called = tryResolveIdentifier({Identifier{function_name}, IdentifierLookupContext::FUNCTION}, scope).resolved_identifier)
        return called;

    auto user_defined_function = UserDefinedSQLFunctionFactory::instance().tryGet(function_name);
    if (!user_defined_function)
        return {};

    if (auto user_defined_lambda = tryGetLambdaFromUserDefinedSQLFunctions(user_defined_function, scope.context))
        return user_defined_lambda;

    return std::make_shared<IdentifierNode>(Identifier{function_name});
}

/** The value of a condition of `if` or `multiIf` that `resolveFunction` folds, obtained before the condition is resolved.
  * A condition that is not a literal, as `1 = 1`, is resolved in a copy if it consists only of constants.
  */
std::optional<bool> QueryAnalyzer::tryExtractConstantConditionBeforeResolution(const QueryTreeNodePtr & condition, IdentifierResolveScope & scope)
{
    if (auto constant_condition = tryExtractConstantFromConditionNode(condition))
        return constant_condition;

    /// The name of a function is looked up as in `resolveFunction`, so a condition that calls a lambda alias,
    /// as `1 = 1` with `(x, y) -> x AS equals`, is folded as well if the lambda is self-contained.
    auto try_get_called_lambda = [&](const FunctionNode & condition_function) -> QueryTreeNodePtr
    {
        return tryGetCalledLambdaBeforeResolution(condition_function.getFunctionName(), scope);
    };
    if (!isSelfContainedConstantExpression(condition, try_get_called_lambda, {}))
        return {};

    auto condition_copy = condition->clone();
    resolveExpressionNode(condition_copy, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
    return tryExtractConstantFromConditionNode(condition_copy);
}

namespace
{

/** Call `callback` for the scopes whose aliases are visible from `scope`, from the nearest one, until it returns true.
  * As in `tryResolveIdentifierInParentScopes`, the aliases of the scopes outside a subquery are not visible
  * with `enable_global_with_statement = 0`.
  */
template <typename Callback>
void forEachScopeWithVisibleAliases(IdentifierResolveScope & scope, Callback && callback)
{
    for (auto * alias_scope = &scope; alias_scope; alias_scope = alias_scope->parent_scope)
    {
        if (callback(*alias_scope))
            return;
        if (alias_scope->scope_node->getNodeType() == QueryTreeNodeType::QUERY
            && !alias_scope->context->getSettingsRef()[Setting::enable_global_with_statement])
            return;
    }
}

}

/** Whether the value of the unresolved lambda body `node` may depend on the lambda argument `argument_name`.
  * Unlike `lambdaBodyMayUseArgument`, the aliased subexpressions are looked into. A matcher is conservatively treated as a use.
  * A nested lambda with an equally named argument shadows it, as the inner `x` in `x -> arrayMap(x -> x, [0])`.
  * The unreachable branches of `if` and `multiIf` with constant conditions are not looked into, as `x` in `if(1, 0, x)`,
  * and neither are the arguments of a called lambda or SQL user defined function that its body does not depend on,
  * as `x` in `f(x)` with `(y -> 0) AS f`. The expressions of the aliases are looked into, as `v` in `WITH x + 1 AS v`,
  * including the aliases defined inside the body itself, as `z` in `if(1, z, (x AS z))`. The aliases defined inside
  * a nested or a called lambda are visible only inside it, and a lambda argument shadows an alias of the scope.
  * A condition or an argument of a called lambda that refers to a constant alias is constant as well, as `b` in `WITH 1 AS b`
  * or in `if(b, 0, x + (1 AS b))`, unless a column of the same name takes precedence with `prefer_column_name_to_alias`.
  * `bound_names` are the other arguments of the lambda: they shadow the aliases of the scope.
  */
bool QueryAnalyzer::lambdaBodyMayDependOnArgument(
    const QueryTreeNodePtr & node, const std::string & argument_name, IdentifierResolveScope & scope, const Names & bound_names)
{
    /// The depth of the aliases and of the called lambdas looked into: recursive ones are treated conservatively.
    static constexpr size_t max_depth = 32;
    /** The nesting of the expressions themselves is not limited by `max_depth`, only by the stack size, as in the rest
      * of the analyzer: an expression without aliases and calls of lambdas, as `abs(abs(...(0)))`, is looked into fully.
      * The number of the nodes looked into is limited instead, because an alias is looked into at each of its uses.
      */
    static constexpr size_t max_visited_nodes = 100000;
    size_t visited_nodes = 0;

    /** The lambdas whose bodies are looked into, from the outermost one: the lambda itself, the nested lambdas
      * and the called lambdas. As in `QueryExpressionsAliasVisitor`, the aliases defined inside a lambda body are collected
      * from all its branches, but not from the nested lambdas, which have scopes of their own.
      * An identifier refers to the argument or to the alias of the nearest lambda that defines it, and the arguments
      * shadow the aliases of the same lambda, as in `tryResolveIdentifier`.
      */
    struct LambdaFrame
    {
        /// Unique for each pushed frame: the frames below it stay the same while it is on the stack.
        size_t id = 0;
        Names arguments;
        std::unordered_map<std::string, QueryTreeNodes> aliases;
    };
    std::vector<LambdaFrame> frames;
    size_t next_frame_id = 0;
    auto push_frame = [&](const Names & arguments, const QueryTreeNodePtr & body)
    {
        auto & frame = frames.emplace_back();
        frame.id = next_frame_id++;
        frame.arguments = arguments;
        auto collect_aliases = [&](this auto && self, const QueryTreeNodePtr & current) -> void
        {
            if (!current)
                return;
            if (current->hasAlias())
                frame.aliases[current->getAlias()].push_back(current);
            if (current->as<QueryNode>() || current->as<UnionNode>() || current->as<LambdaNode>())
                return;
            for (const auto & child : current->getChildren())
                self(child);
        };
        if (body && body->hasAlias())
            frame.aliases[body->getAlias()].push_back(body);
        if (body && !body->as<QueryNode>() && !body->as<UnionNode>() && !body->as<LambdaNode>())
        {
            for (const auto & child : body->getChildren())
                collect_aliases(child);
        }
    };
    Names outer_arguments = bound_names;
    outer_arguments.push_back(argument_name);
    push_frame(outer_arguments, node);

    /// The scope that defines an alias visible from `scope`, as in `tryResolveIdentifierInParentScopes`.
    auto find_scope_alias = [&](const std::string & alias_name) -> std::pair<QueryTreeNodePtr, IdentifierResolveScope *>
    {
        QueryTreeNodePtr result;
        IdentifierResolveScope * defining_scope = nullptr;
        forEachScopeWithVisibleAliases(scope, [&](IdentifierResolveScope & alias_scope)
        {
            for (const auto * aliases : {&alias_scope.aliases, &alias_scope.global_with_aliases})
            {
                auto alias_it = aliases->alias_name_to_expression_node.find(alias_name);
                if (alias_it != aliases->alias_name_to_expression_node.end())
                {
                    result = alias_it->second;
                    defining_scope = &alias_scope;
                    return true;
                }
            }
            return false;
        });
        return {result, defining_scope};
    };

    /** What the short identifier `identifier_name` refers to: the expressions of the alias if it is an alias,
      * or nothing if it is a lambda argument or a column. `is_scope_alias` is set for an alias of the scope.
      */
    /** `argument_frame` is set if the identifier is a lambda argument: to the index of the frame, or to 0 for an argument
      * of a lambda of the scope. Inside the expression of an alias of the scope, such an argument may be hidden
      * by `hideLambdaArgumentsShadowingAliasExpression`, see `may_depend`.
      */
    auto lookup_identifier_impl = [&](const std::string & identifier_name, bool & is_scope_alias, std::optional<size_t> & argument_frame) -> QueryTreeNodes
    {
        is_scope_alias = false;
        argument_frame.reset();
        for (auto frame_it = frames.rbegin(); frame_it != frames.rend(); ++frame_it)
        {
            if (std::ranges::find(frame_it->arguments, identifier_name) != frame_it->arguments.end())
            {
                argument_frame = static_cast<size_t>(frames.rend() - frame_it - 1);
                return {};
            }
            if (auto alias_it = frame_it->aliases.find(identifier_name); alias_it != frame_it->aliases.end())
                return alias_it->second;
        }
        for (const auto * argument_scope = &scope; argument_scope; argument_scope = argument_scope->parent_scope)
        {
            if (argument_scope->expression_argument_name_to_node.contains(identifier_name))
            {
                argument_frame = 0;
                return {};
            }
        }
        if (auto alias_expression = find_scope_alias(identifier_name).first)
        {
            is_scope_alias = true;
            return {alias_expression};
        }
        return {};
    };
    auto lookup_identifier = [&](const std::string & identifier_name, bool & is_scope_alias) -> QueryTreeNodes
    {
        std::optional<size_t> argument_frame;
        return lookup_identifier_impl(identifier_name, is_scope_alias, argument_frame);
    };

    /** Whether the identifier may refer to a column of the scope that defines its alias or of the scopes in between,
      * which takes precedence over the alias with `prefer_column_name_to_alias`.
      */
    const bool prefer_column_name_to_alias = scope.context->getSettingsRef()[Setting::prefer_column_name_to_alias];
    auto may_refer_to_column = [&](const std::string & identifier_name)
    {
        auto * defining_scope = find_scope_alias(identifier_name).second;
        IdentifierLookup column_lookup{Identifier{identifier_name}, IdentifierLookupContext::EXPRESSION};
        column_lookup.allow_ambiguous_join_tree_identifier = true;
        for (auto * column_scope = &scope; column_scope; column_scope = column_scope->parent_scope)
        {
            /** A column that is ambiguous between joined tables does not take precedence: an alias of the same name
              * takes over in the scope that defines it, as `v` in `WITH x AS v ... FROM t CROSS JOIN u` with `v` in both,
              * and in any other scope the identifier is not resolved at all.
              */
            auto column = identifier_resolver.tryResolveIdentifierFromJoinTree(column_lookup, *column_scope);
            if (column.resolved_identifier)
                return true;
            if (column_scope == defining_scope)
                break;
        }
        return false;
    };

    /** The lambda that a call refers to. The aliases defined inside the lambdas whose bodies are looked into take precedence
      * over the ones of the scope, as the identity `f` in `x -> f(x) + arraySum(arrayMap((y -> y) AS f, [0]))`
      * with `WITH (y -> 0) AS f`. A name bound by such a lambda to something other than a single lambda is unknown here,
      * and a non-lambda node is returned for it, so that the call is treated conservatively.
      */
    QueryTreeNodePtr unknown_called_function = std::make_shared<IdentifierNode>(Identifier{"_"});
    auto try_get_called_lambda = [&](const FunctionNode & called_function) -> QueryTreeNodePtr
    {
        const auto & function_name = called_function.getFunctionName();
        for (auto frame_it = frames.rbegin(); frame_it != frames.rend(); ++frame_it)
        {
            if (std::ranges::find(frame_it->arguments, function_name) != frame_it->arguments.end())
                return unknown_called_function;
            if (auto alias_it = frame_it->aliases.find(function_name); alias_it != frame_it->aliases.end())
            {
                if (alias_it->second.size() == 1 && alias_it->second.front()->as<LambdaNode>())
                    return alias_it->second.front();
                return unknown_called_function;
            }
        }
        return tryGetCalledLambdaBeforeResolution(function_name, scope);
    };

    /** Whether the expression calls a function whose name is bound by the lambdas whose bodies are looked into,
      * as the local `abs` in `x -> if(abs(1), 0, x) + arraySum(arrayMap((y -> 0) AS abs, [0]))`.
      * `tryExtractConstantConditionBeforeResolution` resolves the calls in `scope`, where such a name refers to something else.
      */
    auto calls_function_bound_by_frames = [&](this auto && self, const QueryTreeNodePtr & current) -> bool
    {
        if (!current)
            return false;
        checkStackSize();
        if (const auto * function_node = current->as<FunctionNode>())
        {
            const auto & function_name = function_node->getFunctionName();
            for (const auto & frame : frames)
            {
                if (std::ranges::find(frame.arguments, function_name) != frame.arguments.end() || frame.aliases.contains(function_name))
                    return true;
            }
        }
        for (const auto & child : current->getChildren())
        {
            if (self(child))
                return true;
        }
        return false;
    };

    /** Replace the identifiers of the aliases by the copies of their expressions, in place, so that `b` in `if(b, 0, x)`
      * with `WITH 1 AS b` or in `if(b, 0, x + (1 AS b))` is known to be constant. An alias is resolved where it is used,
      * so the identifiers in its expression are replaced in the same way.
      *
      * Each use of an alias gets its own copy, so the size of the result could grow exponentially with the nesting of aliases,
      * as in `WITH 1 AS a0, greatest(a0, a0) AS a1, greatest(a1, a1) AS a2, ...`, which the depth limit does not bound.
      * So the expression of each alias is bound once per call of `bind_scope_aliases`, and if it is a self-contained constant
      * expression, it is replaced by its value, as the analyzer does when it resolves the alias. The number of copied
      * nodes is limited as well: an expression that the analyzer has already resolved, even partially, shares the nodes
      * of the aliases it refers to, and its copy does not. If the limit is exceeded, `bind_scope_aliases` returns false,
      * and the value of the expression is unknown.
      */
    static constexpr size_t max_bound_nodes = 10000;
    size_t bound_nodes_left = 0;
    bool bound_aliases_exceeded = false;
    /// Copy `node_to_clone` if the number of the nodes of the copy is within the limit.
    auto clone_bound_node = [&](const IQueryTreeNode & node_to_clone) -> QueryTreeNodePtr
    {
        size_t nodes_count = 0;
        std::vector<const IQueryTreeNode *> nodes_to_count{&node_to_clone};
        while (!nodes_to_count.empty())
        {
            const auto * node_to_count = nodes_to_count.back();
            nodes_to_count.pop_back();
            ++nodes_count;
            if (nodes_count > bound_nodes_left)
            {
                bound_aliases_exceeded = true;
                return {};
            }
            for (const auto & child : node_to_count->getChildren())
            {
                if (child)
                    nodes_to_count.push_back(child.get());
            }
        }
        bound_nodes_left -= nodes_count;
        return node_to_clone.clone();
    };
    std::unordered_map<const IQueryTreeNode *, QueryTreeNodePtr> bound_alias_expressions;
    auto bind_scope_aliases_impl = [&](this auto && self, QueryTreeNodePtr & current, size_t depth) -> void
    {
        checkStackSize();
        if (!current || depth > max_depth || bound_aliases_exceeded)
            return;

        if (const auto * identifier_node = current->as<IdentifierNode>())
        {
            const auto & identifier = identifier_node->getIdentifier();
            if (!identifier.isShort())
                return;
            bool is_scope_alias = false;
            auto alias_expressions = lookup_identifier(identifier.getFullName(), is_scope_alias);
            if (alias_expressions.size() != 1 || !alias_expressions.front())
                return;
            if (is_scope_alias && prefer_column_name_to_alias && may_refer_to_column(identifier.getFullName()))
                return;
            const auto * alias_expression = alias_expressions.front().get();
            if (auto it = bound_alias_expressions.find(alias_expression); it != bound_alias_expressions.end())
            {
                if (auto bound_copy = clone_bound_node(*it->second))
                    current = std::move(bound_copy);
                return;
            }

            auto alias_expression_copy = clone_bound_node(*alias_expression);
            if (!alias_expression_copy)
                return;
            alias_expression_copy->removeAlias();
            self(alias_expression_copy, depth + 1);
            if (bound_aliases_exceeded)
                return;

            /// As in `try_extract_constant_condition`: a function bound by the frames refers to something else in `scope`.
            if (isSelfContainedConstantExpression(alias_expression_copy, try_get_called_lambda, {})
                && !calls_function_bound_by_frames(alias_expression_copy))
            {
                /** The alias may be used only in an unreachable branch, as `a` in `if(1, 1, a)` with `WITH toUInt8('bad') AS a`.
                  * `resolveFunction` accepts an invalid expression there, see `expandMatchersInsideProjectionExpression`,
                  * so an expression that fails to resolve by itself is not folded. Its copy is kept, and the resolution
                  * of the whole condition either drops it or reports the same error.
                  */
                const size_t saved_expressions_stack_size = scope.expressions_in_resolve_process_stack.size();
                auto resolved_copy = alias_expression_copy->clone();
                bool resolved = true;
                try
                {
                    resolveExpressionNode(resolved_copy, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
                }
                catch (const Exception &)
                {
                    while (scope.expressions_in_resolve_process_stack.size() > saved_expressions_stack_size)
                        scope.popExpressionNode();
                    resolved = false;
                }
                if (const auto * constant_node = resolved ? resolved_copy->as<ConstantNode>() : nullptr)
                    alias_expression_copy = std::make_shared<ConstantNode>(constant_node->getValue(), constant_node->getResultType());
            }

            bound_alias_expressions.emplace(alias_expression, alias_expression_copy);
            if (auto bound_copy = clone_bound_node(*alias_expression_copy))
                current = std::move(bound_copy);
            return;
        }

        if (current->as<QueryNode>() || current->as<UnionNode>() || current->as<LambdaNode>())
            return;

        for (auto & child : current->getChildren())
            self(child, depth);
    };
    auto bind_scope_aliases = [&](QueryTreeNodePtr & current) -> bool
    {
        bound_nodes_left = max_bound_nodes;
        bound_aliases_exceeded = false;
        bound_alias_expressions.clear();
        bind_scope_aliases_impl(current, 0);
        return !bound_aliases_exceeded;
    };

    auto try_extract_constant_condition = [&](const QueryTreeNodePtr & condition) -> std::optional<bool>
    {
        auto condition_copy = condition->clone();
        if (!bind_scope_aliases(condition_copy))
            return {};
        /// The value of such a condition is unknown here, and both branches are looked into.
        if (calls_function_bound_by_frames(condition_copy))
            return {};
        return tryExtractConstantConditionBeforeResolution(condition_copy, scope);
    };

    /// A copy of the argument of a call if it is constant before resolution, as `equals(1, 1)` or `b` with `WITH 1 AS b`.
    auto try_get_constant_argument = [&](const QueryTreeNodePtr & argument) -> QueryTreeNodePtr
    {
        auto argument_copy = argument->clone();
        if (!bind_scope_aliases(argument_copy))
            return {};
        if (isSelfContainedConstantExpression(argument_copy, try_get_called_lambda, {}))
            return argument_copy;
        return {};
    };

    /// For each expression of an alias of the scope that `may_depend` is looking into, the number of frames when it was entered.
    std::vector<size_t> scope_alias_frames;

    /** The results of `may_depend` for the expressions of the aliases, so that an alias used many times is looked into once,
      * as `a1` in `WITH 1 AS a0, greatest(a0, a0) AS a1, greatest(a1, a1) AS a2, ...`, instead of exponentially many times.
      * The result depends on the frames, identified by the top one, and on `scope_alias_frames`, of which only the last
      * element is used. A result of a walk cut by `max_depth` or `max_visited_nodes` is true, which is conservative anywhere.
      */
    using AliasExpressionResultKey = std::tuple<const IQueryTreeNode *, std::string, size_t, size_t>;
    std::map<AliasExpressionResultKey, bool> alias_expression_results;

    auto may_depend = [&](this auto && self, const QueryTreeNodePtr & current, const std::string & name, size_t depth) -> bool
    {
        checkStackSize();
        if (depth > max_depth || ++visited_nodes > max_visited_nodes)
            return true;

        if (!current)
            return false;

        if (const auto * identifier_node = current->as<IdentifierNode>())
        {
            const auto & identifier_name = identifier_node->getIdentifier().front();
            if (identifier_name == name)
                return true;

            /** An alias is resolved where it is used, so its expression may refer to the argument, as `v` in
              * `WITH x + 1 AS v SELECT * APPLY (x -> v)`, or `z` in `x -> if(1, z, (x AS z))`.
              * Another lambda argument does not, as the inner `y` in `WITH x AS y ... x -> arrayMap(y -> y, [1])`.
              */
            bool is_scope_alias = false;
            std::optional<size_t> argument_frame;
            auto alias_expressions = lookup_identifier_impl(identifier_name, is_scope_alias, argument_frame);

            /** The expression of an alias of the scope is resolved with the arguments of the lambdas in between hidden
              * if the name binds to something else, see `hideLambdaArgumentsShadowingAliasExpression`. So inside it,
              * a lambda argument named as an alias of the scope may refer to that alias, as `v` in `z` in
              * `WITH x AS v, v AS z SELECT arrayMap(v -> tuple(* APPLY (x -> z)), [1])`, and the alias is looked into.
              * The arguments of the lambdas inside the expression of the alias, the frames from `scope_alias_frames.back()` on,
              * are not hidden.
              */
            if (argument_frame && !scope_alias_frames.empty() && *argument_frame < scope_alias_frames.back())
            {
                if (auto alias_expression = find_scope_alias(identifier_name).first)
                {
                    alias_expressions = {alias_expression};
                    is_scope_alias = true;
                }
            }

            /// As in `bind_scope_aliases`: a column of the same name takes precedence over the alias of the scope.
            if (is_scope_alias && prefer_column_name_to_alias && may_refer_to_column(identifier_name))
                return false;

            if (is_scope_alias)
                scope_alias_frames.push_back(frames.size());
            SCOPE_EXIT({
                if (is_scope_alias)
                    scope_alias_frames.pop_back();
            });
            for (const auto & alias_expression : alias_expressions)
            {
                AliasExpressionResultKey key{
                    alias_expression.get(), name, frames.back().id,
                    scope_alias_frames.empty() ? std::numeric_limits<size_t>::max() : scope_alias_frames.back()};
                bool result;
                if (auto result_it = alias_expression_results.find(key); result_it != alias_expression_results.end())
                {
                    result = result_it->second;
                }
                else
                {
                    result = self(alias_expression, name, depth + 1);
                    alias_expression_results.emplace(std::move(key), result);
                }
                if (result)
                    return true;
            }
            return false;
        }

        /// The body of an already resolved lambda refers to its arguments by columns with the lambda as the source.
        if (const auto * column_node = current->as<ColumnNode>())
            return column_node->getColumnName() == name;

        if (current->as<MatcherNode>())
            return true;

        /** The columns of the `FROM` of a subquery take precedence over the lambda arguments of the outer scopes,
          * as `x` in `x -> (SELECT x FROM (SELECT 1 AS x))`, so only the `FROM` itself may refer to the argument then.
          * The columns are known here only for a subquery in `FROM` with explicitly named projection items.
          */
        if (const auto * subquery_node = current->as<QueryNode>())
        {
            const auto & join_tree = subquery_node->getJoinTreeNode();
            const auto * join_tree_query = join_tree ? join_tree->as<QueryNode>() : nullptr;
            if (join_tree_query && !join_tree_query->getProjection().getNodes().empty())
            {
                /// The names of the aliases defined in the subquery in `FROM`, as the lambda `g` in `SELECT (y -> untuple(y)) AS g, ...`.
                std::unordered_set<std::string> join_tree_aliases;
                auto collect_join_tree_aliases = [&](this auto && collect, const QueryTreeNodePtr & join_tree_node, size_t alias_depth) -> void
                {
                    if (!join_tree_node || alias_depth > max_depth)
                        return;
                    if (join_tree_node->hasAlias())
                        join_tree_aliases.insert(join_tree_node->getAlias());
                    for (const auto & child : join_tree_node->getChildren())
                        collect(child, alias_depth + 1);
                };
                collect_join_tree_aliases(join_tree, 0);

                /** Whether the projection item may produce a list of columns, so that its alias is not the name of a column,
                  * as `x` in `untuple((1, 2)) AS x`, which produces `x.1` and `x.2`. It is so for `untuple` anywhere in it,
                  * as in `if(1, untuple(t), ...)`, and for a call that is not a known function, as of a lambda `f((1, 2))`
                  * with `WITH (y -> untuple(y)) AS f` (also if it is named as a known function) or of a user-defined function, which may expand to `untuple`.
                  */
                auto may_produce_list = [&](this auto && produces, const QueryTreeNodePtr & projection_part, size_t part_depth) -> bool
                {
                    if (!projection_part)
                        return false;
                    if (part_depth > max_depth || projection_part->as<MatcherNode>())
                        return true;
                    if (projection_part->as<QueryNode>() || projection_part->as<UnionNode>())
                        return false;
                    /** An identifier naming an alias stands for the expression of the alias, which may produce a list,
                      * as `vals` in `WITH untuple((1, 2)) AS vals SELECT vals AS x`, so its columns are not known.
                      */
                    if (const auto * part_identifier = projection_part->as<IdentifierNode>())
                    {
                        const auto & identifier = part_identifier->getIdentifier();
                        for (const auto & identifier_name : {identifier.getFullName(), identifier.empty() ? String{} : identifier.front()})
                        {
                            if (!identifier_name.empty()
                                && (join_tree_aliases.contains(identifier_name) || find_scope_alias(identifier_name).first))
                                return true;
                        }
                        return false;
                    }
                    if (const auto * part_function = projection_part->as<FunctionNode>())
                    {
                        const auto & part_function_name = part_function->getFunctionName();
                        if (part_function_name == "untuple"
                            || try_get_called_lambda(*part_function)
                            || join_tree_aliases.contains(part_function_name)
                            || (!FunctionFactory::instance().hasNameOrAlias(part_function_name)
                                && !AggregateFunctionFactory::instance().isAggregateFunctionName(part_function_name)))
                            return true;
                    }
                    for (const auto & child : projection_part->getChildren())
                    {
                        if (produces(child, part_depth + 1))
                            return true;
                    }
                    return false;
                };

                bool join_tree_has_column = false;
                for (const auto & projection_node : join_tree_query->getProjection().getNodes())
                {
                    /// The columns of a matcher are not known, and neither are the columns of an item producing a list.
                    if (may_produce_list(projection_node, 0))
                    {
                        join_tree_has_column = false;
                        break;
                    }
                    if (projection_node->hasAlias())
                    {
                        join_tree_has_column |= projection_node->getAlias() == name;
                    }
                    else if (const auto * projection_identifier = projection_node->as<IdentifierNode>())
                    {
                        /** With `analyzer_compatibility_multiple_joins_qualify_column_names`, a qualified identifier,
                          * as `t.x`, may produce a column named `t.x` instead of `x`, so the columns are not known.
                          * The setting may be changed by the `SETTINGS` clause of either query.
                          */
                        const auto & identifier = projection_identifier->getIdentifier();
                        if (identifier.isCompound()
                            && (scope.context->getSettingsRef()[Setting::analyzer_compatibility_multiple_joins_qualify_column_names]
                                || subquery_node->hasSettingsChanges() || join_tree_query->hasSettingsChanges()))
                        {
                            join_tree_has_column = false;
                            break;
                        }
                        join_tree_has_column |= !identifier.empty() && identifier.back() == name;
                    }
                }
                if (join_tree_has_column)
                    return self(join_tree, name, depth);
            }
        }

        if (const auto * lambda_node = current->as<LambdaNode>())
        {
            const auto & nested_argument_names = lambda_node->getArguments().getNames();
            if (std::ranges::find(nested_argument_names, name) != nested_argument_names.end())
                return false;
            push_frame(nested_argument_names, lambda_node->getExpression());
            SCOPE_EXIT({ frames.pop_back(); });
            return self(lambda_node->getExpression(), name, depth);
        }

        auto any_child_may_depend = [&]
        {
            for (const auto & child : current->getChildren())
            {
                if (self(child, name, depth))
                    return true;
            }
            return false;
        };

        const auto * function_node = current->as<FunctionNode>();
        if (!function_node || function_node->isWindowCall() || function_node->getFunctionName() == name)
            return any_child_may_depend();

        const auto & arguments = function_node->getArguments().getNodes();
        for (const auto & parameter : function_node->getParameters().getNodes())
        {
            if (self(parameter, name, depth))
                return true;
        }

        /// As in `resolveFunction`, a lambda alias shadows a SQL user defined function.
        auto called = try_get_called_lambda(*function_node);
        if (!called)
        {
            if (auto user_defined_function = UserDefinedSQLFunctionFactory::instance().tryGet(function_node->getFunctionName()))
                called = tryGetLambdaFromUserDefinedSQLFunctions(user_defined_function, scope.context);
        }
        if (called)
        {
            const auto * called_lambda = called->as<LambdaNode>();
            if (!called_lambda)
                return any_child_may_depend();

            /// The body of the called lambda may depend on the arguments of the call, or on `name` itself if it is not shadowed.
            const auto & called_argument_names = called_lambda->getArguments().getNames();
            if (called_argument_names.size() != arguments.size())
                return any_child_may_depend();

            /** The constant arguments of the call are bound in the body, so that the conditions of `if` and `multiIf`
              * over them are known, as `b` in `f(1, x)` or `f(equals(1, 1), x)` with `((b, y) -> if(b, 0, y)) AS f`.
              */
            QueryTreeNodePtr called_body = called_lambda->getExpression();
            std::unordered_map<std::string, QueryTreeNodePtr> constant_arguments;
            for (size_t i = 0; i < arguments.size(); ++i)
            {
                if (auto constant_argument = try_get_constant_argument(arguments[i]))
                    constant_arguments.emplace(called_argument_names[i], std::move(constant_argument));
            }
            if (!constant_arguments.empty())
            {
                called_body = called_body->clone();
                bindShortIdentifiers(called_body, constant_arguments);
            }

            /// The arguments of the call are in the scope of the caller, unlike the body of the called lambda.
            std::vector<bool> argument_may_depend(arguments.size());
            for (size_t i = 0; i < arguments.size(); ++i)
                argument_may_depend[i] = self(arguments[i], name, depth);

            /// The aliases defined inside the body of the called lambda are visible only inside it.
            push_frame(called_argument_names, called_body);
            SCOPE_EXIT({ frames.pop_back(); });

            for (size_t i = 0; i < arguments.size(); ++i)
            {
                if (argument_may_depend[i] && self(called_body, called_argument_names[i], depth + 1))
                    return true;
            }

            if (std::ranges::find(called_argument_names, name) != called_argument_names.end())
                return false;
            return self(called_body, name, depth + 1);
        }

        if (function_node->getFunctionName() == "if" || function_node->getFunctionName() == "multiIf")
        {
            if (auto order = getConstantConditionalResolutionOrder(*function_node, try_extract_constant_condition))
            {
                const auto & [arguments_order, unreachable] = *order;
                for (size_t i : arguments_order)
                {
                    if (!unreachable[i] && self(arguments[i], name, depth))
                        return true;
                }
                return false;
            }
        }

        for (const auto & argument : arguments)
        {
            if (self(argument, name, depth))
                return true;
        }
        return false;
    };

    return may_depend(node, argument_name, 0);
}

/** Expand the matchers nested inside a projection expression, in place.
  *
  * A matcher does not have to be the root of a projection item: its output can be consumed by a
  * function producing a list of columns, as in `SELECT untuple((* REPLACE (-c AS c),))`, or it can
  * appear in the window definition written in place, as in
  * `SELECT row_number() OVER (PARTITION BY max(* REPLACE (-c AS c)))`, or in the definition of a named
  * window referenced by the expression.
  * Resolving a matcher registers the `REPLACE` mappings in the sibling clauses of the query, so with
  * `group_by_use_nulls`, where the projection is resolved after them, the nested matchers have to be
  * expanded in advance, exactly as the ones at the root of a projection item.
  *
  * Only the parameters and the arguments of ordinary functions and the window definitions are visited:
  * matchers of lambdas and of subqueries belong to a different scope.
  *
  * Returns true if a matcher was expanded.
  */
/** `resolveFunction` rewrites some arguments to lambdas before resolving them, see `FunctionCompositionRewrite.h`:
  * a composition `f | g` in any position, and the first argument of a higher-order function with free placeholders,
  * as `tuple(_1, _1.*)` in `arrayMap(tuple(_1, _1.*), arr)`. The conditions are the same as in `resolveFunction`.
  */
std::vector<bool> QueryAnalyzer::getArgumentsLiftedToLambdas(const FunctionNode & function_node, IdentifierResolveScope & scope)
{
    const auto & arguments = function_node.getArguments().getNodes();
    std::vector<bool> becomes_lambda(arguments.size(), false);
    for (size_t i = 0; i < arguments.size(); ++i)
        becomes_lambda[i] = isFunctionComposition(*arguments[i]);

    if (arguments.size() >= 2 && arguments[0]->getNodeType() != QueryTreeNodeType::LAMBDA && !becomes_lambda[0])
    {
        IsHigherOrderFunction is_higher_order_function = [&](const String & name)
        {
            auto resolver = FunctionFactory::instance().tryGet(name, scope.context);
            return resolver && resolver->isHigherOrderFunction();
        };

        if (is_higher_order_function(function_node.getFunctionName()))
        {
            auto placeholder_names = collectFreePlaceholderNames(arguments[0], is_higher_order_function);
            bool any_placeholder_resolves = false;
            for (const auto & placeholder_name : placeholder_names)
            {
                /// This runs before the projection is resolved, so with `group_by_use_nulls` the grouping keys are
                /// not registered yet, and resolving an aliased expression here would evaluate it against the
                /// original types of the keys rather than the `Nullable` ones, as `getSubcolumn(number, 'null') AS _1`.
                /// A name bound to an alias keeps priority in `resolveFunction` anyway, so it is enough to bind it.
                if (scope.hasFunctionAlias(placeholder_name)
                    || isNameBoundToVisibleAlias(placeholder_name, scope)
                    || tryResolveIdentifier({Identifier{placeholder_name}, IdentifierLookupContext::EXPRESSION}, scope, {}).isResolved())
                {
                    any_placeholder_resolves = true;
                    break;
                }
            }
            becomes_lambda[0] = !placeholder_names.empty() && !any_placeholder_resolves;
        }
    }

    return becomes_lambda;
}

bool QueryAnalyzer::expandMatchersInsideProjectionExpression(QueryTreeNodePtr & node, IdentifierResolveScope & scope)
{
    auto * function_node = node->as<FunctionNode>();
    if (!function_node)
        return false;

    bool expanded = false;

    /// As in `resolveFunction`: the matchers in the arguments of an aggregate or `grouping` function
    /// must see the GROUP BY keys in their original form.
    scope.pushExpressionNode(node);
    SCOPE_EXIT({ scope.popExpressionNode(); });

    /** `count` and `countState` (possibly with combinators) drop an unqualified matcher argument instead of
      * expanding it, see `resolveFunction`. Such an argument is left untouched here, otherwise `count(*)`
      * would turn into `count(a, b)`. A qualified matcher stays a real argument and is expanded as usual.
      */
    /// As in `resolveFunction`: a lambda bound to the function name by an alias disables the special handling
    /// of the builtin functions, and its arguments are resolved from left to right.
    const bool is_lambda_call = isLambdaCall(*function_node, scope);

    /// As in `resolveFunction`: the arguments of a lambda named as an aggregate or the `grouping` function,
    /// as `sum` in `WITH (x -> x) AS sum SELECT sum(t.* APPLY isNull)`, are not the arguments of an aggregate function.
    if (is_lambda_call)
        scope.expressions_in_resolve_process_stack.setTopIsAggregateOrGroupingFunction(false);

    const bool drops_unqualified_matchers = !is_lambda_call && functionDropsUnqualifiedMatcherArgument(function_node->getFunctionName());

    /** `resolveFunction` accepts an invalid expression in a statically unreachable branch of `if` and `multiIf`:
      * it tries to resolve the branch, and if that throws, it replaces the function with its live branch.
      * An argument that may be unreachable and fails to expand is left as it is, and `resolveFunction` decides
      * about it. It either drops the argument or reports the same error.
      */
    const auto & arguments = function_node->getArguments().getNodes();
    std::vector<size_t> arguments_order(arguments.size());
    iota(arguments_order.data(), arguments_order.size(), static_cast<size_t>(0));
    std::vector<bool> arguments_may_be_unreachable(arguments.size(), false);

    const bool is_conditional = !is_lambda_call && (function_node->getFunctionName() == "if" || function_node->getFunctionName() == "multiIf");
    if (is_conditional)
    {
        /// The conditions are not known here in general, so any argument other than the first one may be unreachable.
        for (size_t i = 1; i < arguments.size(); ++i)
            arguments_may_be_unreachable[i] = true;

        /** With constant conditions, `resolveFunction` resolves the conditions up to the selected one,
          * then the unreachable branches, and the selected branch last. The arguments are visited in the
          * same order, so that a `REPLACE` transformer in an unreachable branch rewrites the selected one,
          * as without `group_by_use_nulls`.
          * A condition that is not a literal, as `1 = 1`, is folded by `resolveFunction` as well, see `tryExtractConstantConditionBeforeResolution`.
          */
        auto try_extract_constant_condition = [&](const QueryTreeNodePtr & condition)
        {
            return tryExtractConstantConditionBeforeResolution(condition, scope);
        };

        if (auto order = getConstantConditionalResolutionOrder(*function_node, try_extract_constant_condition))
        {
            arguments_order = std::move(order->first);
            arguments_may_be_unreachable = std::move(order->second);
        }
    }

    /** The matchers of an argument that `resolveFunction` rewrites to a lambda belong to the body of the lambda,
      * as for an explicit lambda, so the argument is kept as it is, see `getArgumentsLiftedToLambdas`.
      */
    /** The window functions and the calls of lambdas in the body of a lambda argument, as `x -> f()` in `arrayMap(x -> f(), arr)`,
      * are resolved later as well, and they get the definitions of the named windows as of now, as the calls below.
      * The same for an argument that becomes a lambda in `resolveFunction`: an identifier of a lambda alias, as `f` in `arrayMap(f, arr)`,
      * and an argument lifted to a lambda, as `tuple(_1, count() OVER w)` in `arrayMap(tuple(_1, count() OVER w), arr)`.
      * `resolveFunction` passes the snapshots of such an argument to the lambda it becomes.
      */
    auto take_lambda_argument_window_snapshots = [&](const QueryTreeNodePtr & argument)
    {
        if (lambda_call_window_snapshots.contains(argument))
            return;
        if (auto snapshots = getNamedWindowSnapshots(scope))
            lambda_call_window_snapshots[argument] = std::move(snapshots);
    };

    {
        const auto becomes_lambda = getArgumentsLiftedToLambdas(*function_node, scope);
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            if (becomes_lambda[i])
                take_lambda_argument_window_snapshots(arguments[i]);
        }
        std::erase_if(arguments_order, [&](size_t i) { return becomes_lambda[i]; });
    }

    const bool is_higher_order_function = !is_lambda_call && [&]
    {
        auto resolver = FunctionFactory::instance().tryGet(function_node->getFunctionName(), scope.context);
        return resolver && resolver->isHigherOrderFunction();
    }();

    auto expand_matchers_in_node = [&](QueryTreeNodePtr & list_node, bool drops_unqualified, QueryTreeNodes & expanded_nodes)
    {
        const auto * matcher_node = list_node->as<MatcherNode>();

        if (list_node->getNodeType() == QueryTreeNodeType::LAMBDA
            || (is_higher_order_function && list_node->getNodeType() == QueryTreeNodeType::IDENTIFIER))
            take_lambda_argument_window_snapshots(list_node);

        if (matcher_node && !(drops_unqualified && matcher_node->isUnqualified()))
        {
            auto matched_names = resolveExpressionNode(list_node, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
            const auto & matched_nodes = list_node->as<ListNode &>().getNodes();
            /// The nodes produced by the matcher are passed as well, see below.
            for (const auto & matched_node : matched_nodes)
                markProjectionNodeBeforeMatcher(matched_node.get());
            /// The names the matcher gave to the nodes, as `p_c` in `tuple(COLUMNS('c') APPLY (x -> toString(x), 'p_'))`,
            /// see `projection_names_of_expanded_matcher_nodes`.
            recordProjectionNamesOfExpandedMatcherNodes(matched_nodes, matched_names);
            /** The arguments of `if` and `multiIf` keep their positions until `resolveFunction` chooses how to resolve them:
              * it drops an invalid unreachable branch only with the expected number of arguments, as `no_such` in
              * `if(1, t.*, no_such)`. The list of the matched nodes is spliced into the arguments when they are resolved.
              */
            if (is_conditional)
                expanded_nodes.push_back(list_node);
            else
                expanded_nodes.insert(expanded_nodes.end(), matched_nodes.begin(), matched_nodes.end());
            expanded = true;
            return;
        }

        if (!matcher_node)
            expanded |= expandMatchersInsideProjectionExpression(list_node, scope);

        /// The nodes are resolved in order, so the following matchers must not rewrite this one.
        markProjectionNodeBeforeMatcher(list_node.get());
        expanded_nodes.push_back(list_node);
    };

    /// The nodes are visited in `order`, and the expanded ones are put in their original positions.
    /// The nodes not in `order` are kept as they are.
    auto expand_matchers_in_list = [&](QueryTreeNodes & nodes, bool drops_unqualified, const std::vector<size_t> & order, const std::vector<bool> & may_be_unreachable)
    {
        std::vector<QueryTreeNodes> expanded_nodes_by_position(nodes.size());
        /// A bitmap instead of a search in `order` for each node: the number of arguments can be large.
        std::vector<bool> is_in_order(nodes.size(), false);
        for (size_t i : order)
            is_in_order[i] = true;
        for (size_t i = 0; i < nodes.size(); ++i)
        {
            if (!is_in_order[i])
                expanded_nodes_by_position[i].push_back(nodes[i]);
        }

        for (size_t i : order)
        {
            auto & list_node = nodes[i];
            auto & expanded_nodes = expanded_nodes_by_position[i];

            if (!may_be_unreachable[i])
            {
                expand_matchers_in_node(list_node, drops_unqualified, expanded_nodes);
                continue;
            }

            /// The argument is expanded in a copy, so that a failed attempt leaves neither the argument
            /// nor the guard of the preceding nodes half-rewritten.
            const size_t saved_insertions_size = projection_nodes_before_matcher_insertions.size();
            const bool saved_expanded = expanded;
            /// The failed resolution may leave its expressions on the stack, and an aggregate function among them
            /// would keep the following GROUP BY keys from being converted to Nullable.
            const size_t saved_expressions_stack_size = scope.expressions_in_resolve_process_stack.size();
            auto list_node_copy = list_node->clone();

            /** An unreachable branch is valid only if `resolveFunction` can resolve it, and only then does it register
              * the `REPLACE` mappings of its matchers, as without `group_by_use_nulls`. So the expressions produced by
              * the transformers are resolved here, and an invalid branch throws before its mappings rewrite the other clauses.
              * This is done also when the conditions are not known here (a condition given by an alias, or one that becomes
              * constant only after GROUP BY): the mappings must not be published before the branch is known to be valid.
              * A branch that is valid only for the Nullable GROUP BY keys fails here as well. It is kept as it is and resolved
              * after GROUP BY, but its `REPLACE` mappings do not rewrite the other clauses then.
              */
            const auto * previous_query_with_deferred_transformer_expressions = query_with_deferred_transformer_expressions;
            query_with_deferred_transformer_expressions = nullptr;
            SCOPE_EXIT({ query_with_deferred_transformer_expressions = previous_query_with_deferred_transformer_expressions; });

            try
            {
                /** The matchers are expanded and resolved before the rest of the branch, so a branch that `resolveFunction`
                  * fails to resolve before it reaches a matcher, as `no_such` in `plus(no_such, COLUMNS('c') REPLACE (0 AS c))`,
                  * would publish the mappings of the matcher. So the whole branch is resolved first in another copy, in the
                  * order of `resolveFunction`, with the registration of the mappings suppressed.
                  */
                if (containsMatcherNode(list_node))
                {
                    auto * nearest_query_scope = scope.getNearestQueryScope();
                    queries_with_suppressed_replace_mappings_registration.push_back(nearest_query_scope ? nearest_query_scope->scope_node.get() : nullptr);
                    SCOPE_EXIT({ queries_with_suppressed_replace_mappings_registration.pop_back(); });

                    /// The discarded resolution must not consume the `_subquery_N` projection names.
                    const auto saved_subquery_counter = subquery_counter;
                    SCOPE_EXIT({ subquery_counter = saved_subquery_counter; });

                    auto validated_copy = list_node->clone();
                    resolveExpressionNode(validated_copy, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
                    rollbackProjectionNodesBeforeMatcher(saved_insertions_size);
                }

                expand_matchers_in_node(list_node_copy, drops_unqualified, expanded_nodes);
            }
            catch (const Exception &)
            {
                while (scope.expressions_in_resolve_process_stack.size() > saved_expressions_stack_size)
                    scope.popExpressionNode();

                rollbackProjectionNodesBeforeMatcher(saved_insertions_size);
                expanded = saved_expanded;
                expanded_nodes.clear();
                markProjectionNodeBeforeMatcher(list_node.get());
                expanded_nodes.push_back(list_node);
            }
        }

        QueryTreeNodes result_nodes;
        result_nodes.reserve(nodes.size());
        for (auto & expanded_nodes : expanded_nodes_by_position)
            result_nodes.insert(result_nodes.end(), expanded_nodes.begin(), expanded_nodes.end());

        nodes = std::move(result_nodes);
    };

    /// The parameters are resolved before the arguments, see `resolveFunction`.
    auto & parameters = function_node->getParameters().getNodes();
    std::vector<size_t> parameters_order(parameters.size());
    iota(parameters_order.data(), parameters_order.size(), static_cast<size_t>(0));

    /** `groupConcat(x, sep)` is `groupConcat(sep)(x)`: `resolveFunction` replaces the delimiter parameter with the separator
      * argument before the parameters are resolved, so the overridden parameter is never resolved, and its matchers
      * must not register their `REPLACE` mappings. The conditions are the same as in `resolveFunction`.
      */
    if (!parameters.empty() && !is_lambda_call && isGroupConcatWithSeparatorArgument(*function_node, scope.context))
        parameters_order.erase(parameters_order.begin());

    expand_matchers_in_list(parameters, false /*drops_unqualified*/, parameters_order, std::vector<bool>(parameters.size(), false));
    expand_matchers_in_list(function_node->getArguments().getNodes(), drops_unqualified_matchers, arguments_order, arguments_may_be_unreachable);

    /** A call of a lambda, as `f()` with `WITH (() -> count() OVER w) AS f`, resolves the window functions of its body
      * when it is resolved, which happens later here. As for a window function written in place, see below,
      * they get the definitions of the named windows as of now.
      */
    /// The same for a call of a SQL user defined function, whose body is resolved in the same way.
    const auto * nearest_query_scope_with_windows = scope.getNearestQueryScope();
    if (nearest_query_scope_with_windows && !nearest_query_scope_with_windows->window_name_to_window_node.empty()
        && !function_node->hasWindow() && !lambda_call_window_snapshots.contains(node)
        && (is_lambda_call || UserDefinedSQLFunctionFactory::instance().tryGet(function_node->getFunctionName())))
    {
        if (auto snapshots = getNamedWindowSnapshots(scope))
            lambda_call_window_snapshots[node] = std::move(snapshots);
    }

    if (!function_node->hasWindow())
        return expanded;

    auto & window_node = function_node->getWindowNode();

    /** A named window (`OVER w` or `OVER (w ORDER BY ...)`) is resolved from a copy of its definition
      * in the `WINDOW` clause, and without `group_by_use_nulls` that happens while the projection is
      * resolved, before WHERE, GROUP BY and HAVING. So the matchers of the referenced definition are
      * expanded here as well, in the definition itself, which is what the copy is made from.
      */
    String parent_window_name;
    if (const auto * identifier_node = window_node->as<IdentifierNode>())
        parent_window_name = identifier_node->getIdentifier().getFullName();
    else if (const auto * window_node_typed = window_node->as<WindowNode>())
        parent_window_name = window_node_typed->getParentWindowName();

    /// As in `resolveWindow`, the window is looked up in the nearest query scope, also from the body of a lambda,
    /// as `x -> count() OVER w` in `SELECT * APPLY (x -> count() OVER w) ... WINDOW w AS (...)`.
    auto * nearest_query_scope = scope.getNearestQueryScope();
    if (!parent_window_name.empty() && nearest_query_scope)
    {
        /// A missing or recursive window is reported by `resolveWindow`.
        auto & window_name_to_window_node = nearest_query_scope->window_name_to_window_node;
        auto parent_window_it = window_name_to_window_node.find(parent_window_name);
        if (parent_window_it != window_name_to_window_node.end()
            && windows_in_resolve_process.emplace(parent_window_it->second.get()).second)
        {
            auto parent_window_node = parent_window_it->second;
            {
                SCOPE_EXIT({ windows_in_resolve_process.erase(parent_window_node.get()); });
                expanded |= expandMatchersInsideWindowDefinition(parent_window_node, scope, true /*is_named_window_definition*/);
            }

            /** Without `group_by_use_nulls` the window function copies the definition when it is resolved,
              * so the `REPLACE` transformers of the following projection items, which rewrite the `WINDOW` clause,
              * do not affect it. Here it is resolved later, so it gets a copy of the definition as of now.
              */
            named_window_snapshots[window_node] = parent_window_node->clone();
        }
    }

    expanded |= expandMatchersInsideWindowDefinition(window_node, scope, false /*is_named_window_definition*/);
    return expanded;
}

/** Expand the matchers of a window definition written in place, in place.
  *
  * `PARTITION BY` and `ORDER BY` of such a definition are resolved in the scope of the query, exactly as
  * the projection expression carrying it, so their matchers have to be expanded together with it.
  * The definition of a named window from the `WINDOW` clause is expanded in the same way, see
  * `expandMatchersInsideProjectionExpression`.
  *
  * Returns true if a matcher was expanded.
  */
bool QueryAnalyzer::expandMatchersInsideWindowDefinition(QueryTreeNodePtr & node, IdentifierResolveScope & scope, bool is_named_window_definition)
{
    auto * window_node = node->as<WindowNode>();
    if (!window_node)
        return false;

    bool expanded = false;

    /** The definition may be a named window of the `WINDOW` clause, see `named_window_snapshots_cache`. The snapshots
      * are invalidated only when such a definition changes, so that an unchanged window, as `OVER ()`, and a window written
      * in place, as `OVER (PARTITION BY COLUMNS('x'))`, keep them shared. The `REPLACE` transformers invalidate them
      * by themselves, see `resolveMatcher`, and so do the named windows referenced inside the definition.
      */
    auto note_expanded = [&](bool expanded_now)
    {
        if (!expanded_now)
            return;
        expanded = true;
        if (is_named_window_definition)
            ++named_windows_generation;
    };
    /// A part of the definition may be changed before an exception.
    bool completed = false;
    SCOPE_EXIT({
        if (!completed && is_named_window_definition)
            ++named_windows_generation;
    });

    /** As with the projection items, the entries of the definition are resolved in order, `PARTITION BY` before `ORDER BY`,
      * so the following matchers must not rewrite the entries already passed. The guard is scoped to this definition:
      * the following projection items may still rewrite a named window in the `WINDOW` clause, as without `group_by_use_nulls`.
      * All the entries added while walking the definition are removed, including the nested function arguments,
      * and the ones that existed before are kept.
      */
    const size_t insertions_size_before_window_definition = projection_nodes_before_matcher_insertions.size();
    SCOPE_EXIT({ rollbackProjectionNodesBeforeMatcher(insertions_size_before_window_definition); });

    auto mark_passed = [&](const QueryTreeNodePtr & passed_node)
    {
        markProjectionNodeBeforeMatcher(passed_node.get());
    };

    if (window_node->hasPartitionBy())
    {
        auto & partition_by_nodes = window_node->getPartitionBy().getNodes();
        QueryTreeNodes expanded_partition_by_nodes;
        expanded_partition_by_nodes.reserve(partition_by_nodes.size());

        for (auto & partition_by_node : partition_by_nodes)
        {
            if (partition_by_node->getNodeType() == QueryTreeNodeType::MATCHER)
            {
                auto matched_names = resolveExpressionNode(partition_by_node, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
                const auto & matched_nodes = partition_by_node->as<ListNode &>().getNodes();
                /// The names the matcher gave to the entries, as `p_c` in `PARTITION BY COLUMNS('c') APPLY (x -> toString(x), 'p_')`,
                /// are used in the name of the window, see `projection_names_of_expanded_matcher_nodes`.
                recordProjectionNamesOfExpandedMatcherNodes(matched_nodes, matched_names);
                /// The entries produced by the matcher are passed as well.
                for (const auto & matched_node : matched_nodes)
                    mark_passed(matched_node);
                expanded_partition_by_nodes.insert(expanded_partition_by_nodes.end(), matched_nodes.begin(), matched_nodes.end());
                note_expanded(true);
                continue;
            }

            note_expanded(expandMatchersInsideProjectionExpression(partition_by_node, scope));
            mark_passed(partition_by_node);
            expanded_partition_by_nodes.push_back(partition_by_node);
        }

        partition_by_nodes = std::move(expanded_partition_by_nodes);
    }

    for (auto & order_by_node : window_node->getOrderBy().getNodes())
    {
        auto & sort_node = order_by_node->as<SortNode &>();
        auto & sort_expression = sort_node.getExpression();

        if (sort_expression->getNodeType() != QueryTreeNodeType::MATCHER)
        {
            note_expanded(expandMatchersInsideProjectionExpression(sort_expression, scope));
        }
        else
        {
            auto matched_names = resolveExpressionNode(sort_expression, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
            const auto & matched_nodes = sort_expression->as<ListNode &>().getNodes();
            /// As for `PARTITION BY` above: `resolveSortNodeList` names the sort expression with this name.
            recordProjectionNamesOfExpandedMatcherNodes(matched_nodes, matched_names);

            /// The same restriction as in `resolveSortNodeList`, which resolves the matchers not expanded here.
            if (matched_nodes.size() != 1)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Expression ORDER BY {} is not supported, matcher expression can only contain single column",
                    sort_expression->formatASTForErrorMessage());

            sort_expression = matched_nodes.front();
            note_expanded(true);
        }

        mark_passed(order_by_node);

        /** `resolveSortNodeList` resolves the `WITH FILL` expressions after the sort expression, in this order.
          * They are not rewritten by the `REPLACE` transformers, so the sort node is already marked as passed.
          * A matcher at the root of such an expression is not a valid constant and is reported by `resolveSortNodeList`.
          */
        for (auto * fill_expression : {&sort_node.getFillFrom(), &sort_node.getFillTo(), &sort_node.getFillStep(), &sort_node.getFillStaleness()})
        {
            if (*fill_expression)
                note_expanded(expandMatchersInsideProjectionExpression(*fill_expression, scope));
        }
    }

    /// The frame offsets are resolved after `PARTITION BY` and `ORDER BY`, see `resolveWindow`.
    if (window_node->hasFrameBeginOffset())
    {
        auto & frame_begin_offset_node = window_node->getFrameBeginOffsetNode();
        note_expanded(expandMatchersInsideProjectionExpression(frame_begin_offset_node, scope));
        mark_passed(frame_begin_offset_node);
    }

    if (window_node->hasFrameEndOffset())
    {
        auto & frame_end_offset_node = window_node->getFrameEndOffsetNode();
        note_expanded(expandMatchersInsideProjectionExpression(frame_end_offset_node, scope));
        mark_passed(frame_end_offset_node);
    }

    completed = true;
    return expanded;
}

void QueryAnalyzer::recordProjectionNamesOfExpandedMatcherNodes(const QueryTreeNodes & matched_nodes, ProjectionNames & matched_names)
{
    if (matched_names.size() != matched_nodes.size())
        return;

    for (size_t i = 0; i < matched_nodes.size(); ++i)
        projection_names_of_expanded_matcher_nodes.insert_or_assign(matched_nodes[i], std::move(matched_names[i]));
}

void QueryAnalyzer::markProjectionNodeBeforeMatcher(const IQueryTreeNode * node)
{
    if (projection_nodes_before_matcher.insert(node).second)
        projection_nodes_before_matcher_insertions.push_back(node);
}

/// Remove the entries inserted after the insertion log had the given size, keeping the ones that existed before.
void QueryAnalyzer::rollbackProjectionNodesBeforeMatcher(size_t insertions_size)
{
    while (projection_nodes_before_matcher_insertions.size() > insertions_size)
    {
        projection_nodes_before_matcher.erase(projection_nodes_before_matcher_insertions.back());
        projection_nodes_before_matcher_insertions.pop_back();
    }
}

/** Expand the matchers of the projection of the query, at the root of the projection items and nested inside them,
  * without resolving the rest of the projection. Used with `group_by_use_nulls`, see `resolveQuery`.
  *
  * Without `group_by_use_nulls` the projection items are resolved in order, so the `REPLACE` transformer of a matcher
  * rewrites only the items following it: the preceding ones are already resolved and stay bound to the source columns.
  * Here the preceding items are not resolved yet, so they are remembered in `projection_nodes_before_matcher`
  * and `resolveMatcher` does not rewrite them.
  *
  * If `defer_transformer_expressions_at_position` is given, it is called with the 0-based position of each projection item
  * in the expanded projection and whether the item is a matcher, and returns whether the expressions produced by the transformers
  * of its matchers are not resolved, see `query_with_deferred_transformer_expressions`.
  *
  * Returns true if a matcher was expanded.
  */
bool QueryAnalyzer::expandProjectionMatchers(
    QueryNode & query_node,
    IdentifierResolveScope & scope,
    const std::function<bool(size_t, bool)> & defer_transformer_expressions_at_position)
{
    /// The named windows may be changed or restored, see `named_window_snapshots_cache`.
    ++named_windows_generation;

    /// A subquery resolved while expanding a matcher has its own projection.
    auto saved_projection_nodes_before_matcher = std::exchange(projection_nodes_before_matcher, {});
    auto saved_projection_nodes_before_matcher_insertions = std::exchange(projection_nodes_before_matcher_insertions, {});
    SCOPE_EXIT({
        projection_nodes_before_matcher = std::move(saved_projection_nodes_before_matcher);
        projection_nodes_before_matcher_insertions = std::move(saved_projection_nodes_before_matcher_insertions);
    });

    auto & projection_nodes = query_node.getProjection().getNodes();
    QueryTreeNodes expanded_projection_nodes;
    bool expanded = false;

    for (const auto & projection_node : projection_nodes)
    {
        auto node_to_resolve = projection_node;
        const bool is_matcher = node_to_resolve->getNodeType() == QueryTreeNodeType::MATCHER;

        const auto * previous_query_with_deferred_transformer_expressions = query_with_deferred_transformer_expressions;
        if (defer_transformer_expressions_at_position)
            query_with_deferred_transformer_expressions
                = defer_transformer_expressions_at_position(expanded_projection_nodes.size(), is_matcher) ? &query_node : nullptr;
        SCOPE_EXIT({ query_with_deferred_transformer_expressions = previous_query_with_deferred_transformer_expressions; });

        if (!is_matcher)
        {
            expanded |= expandMatchersInsideProjectionExpression(node_to_resolve, scope);
            markProjectionNodeBeforeMatcher(node_to_resolve.get());
            expanded_projection_nodes.push_back(std::move(node_to_resolve));
            continue;
        }

        auto matched_names = resolveExpressionNode(node_to_resolve, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/, false /*ignore_alias*/, true /*allow_niladic_functions*/, true /*is_top_level_projection*/);
        const auto & matched_nodes = node_to_resolve->as<ListNode &>().getNodes();
        recordProjectionNamesOfExpandedMatcherNodes(matched_nodes, matched_names);
        expanded_projection_nodes.insert(expanded_projection_nodes.end(), matched_nodes.begin(), matched_nodes.end());
        expanded = true;
    }

    projection_nodes = std::move(expanded_projection_nodes);
    return expanded;
}

/** Resolve window function window node.
  *
  * Node can be identifier or window node.
  * Example: SELECT count(*) OVER w FROM test_table WINDOW w AS (PARTITION BY id);
  * Example: SELECT count(*) OVER (PARTITION BY id);
  *
  * If node has parent window name specified, then parent window definition is searched in nearest query scope WINDOW section.
  * If node is identifier, than node is replaced with window definition.
  * If node is window, that window node is merged with parent window node.
  *
  * Window node PARTITION BY and ORDER BY parts are resolved.
  * If window node has frame begin OFFSET or frame end OFFSET specified, they are resolved, and window node frame constants are updated.
  * Window node frame is validated.
  */
ProjectionName QueryAnalyzer::resolveWindow(QueryTreeNodePtr & node, IdentifierResolveScope & scope)
{
    std::string parent_window_name;
    auto * identifier_node = node->as<IdentifierNode>();

    ProjectionName result_projection_name;
    QueryTreeNodePtr parent_window_node;

    /// The registration is removed also on exception, so that a failed speculative resolution
    /// (see `expandMatchersInsideProjectionExpression`) does not make a later resolution of the window recursive.
    IQueryTreeNode * window_in_resolve_process = nullptr;
    SCOPE_EXIT({
        if (window_in_resolve_process)
            windows_in_resolve_process.erase(window_in_resolve_process);
    });

    if (identifier_node)
        parent_window_name = identifier_node->getIdentifier().getFullName();
    else if (auto * window_node = node->as<WindowNode>())
        parent_window_name = window_node->getParentWindowName();

    if (!parent_window_name.empty())
    {
        auto * nearest_query_scope = scope.getNearestQueryScope();

        if (!nearest_query_scope)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Window '{}' does not exist.", parent_window_name);

        auto & scope_window_name_to_window_node = nearest_query_scope->window_name_to_window_node;

        auto window_node_it = scope_window_name_to_window_node.find(parent_window_name);
        if (window_node_it == scope_window_name_to_window_node.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Window '{}' does not exist. In scope {}",
                parent_window_name,
                nearest_query_scope->scope_node->formatASTForErrorMessage());

        parent_window_node = window_node_it->second;

        /// See `expandMatchersInsideProjectionExpression`.
        if (auto snapshot_it = named_window_snapshots.find(node); snapshot_it != named_window_snapshots.end())
        {
            parent_window_node = snapshot_it->second;
            named_window_snapshots.erase(snapshot_it);
        }

        auto [_, inserted] = windows_in_resolve_process.emplace(parent_window_node.get());
        if (!inserted)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Recursive window {}. In scope {}",
                node->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());
        window_in_resolve_process = parent_window_node.get();

        if (identifier_node)
        {
            node = parent_window_node->clone();
            node->removeAlias();
            result_projection_name = parent_window_name;
        }
        else
        {
            mergeWindowWithParentWindow(node, parent_window_node, scope);
        }
    }

    auto & window_node = node->as<WindowNode &>();
    window_node.setParentWindowName({});

    ProjectionNames partition_by_projection_names = resolveExpressionNodeList(
        window_node.getPartitionByNode(),
        scope,
        false /*allow_lambda_expression*/,
        false /*allow_table_expression*/);

    for (const auto & partition_by_node : window_node.getPartitionBy().getNodes())
    {
        validateGroupByKeyType(partition_by_node->getResultType(), scope);
        validateWindowKeyType(partition_by_node->getResultType(), "PARTITION BY");
    }

    ProjectionNames order_by_projection_names = resolveSortNodeList(window_node.getOrderByNode(), scope);

    ProjectionNames frame_begin_offset_projection_names;
    ProjectionNames frame_end_offset_projection_names;

    if (window_node.hasFrameBeginOffset())
    {
        frame_begin_offset_projection_names = resolveExpressionNode(window_node.getFrameBeginOffsetNode(),
            scope,
            false /*allow_lambda_expression*/,
            false /*allow_table_expression*/);

        const auto * window_frame_begin_constant_node = window_node.getFrameBeginOffsetNode()->as<ConstantNode>();
        const auto window_frame_begin_offset_type = window_frame_begin_constant_node
            ? removeNullable(window_frame_begin_constant_node->getResultType())
            : nullptr;
        if (!window_frame_begin_constant_node
            || !(isNativeNumber(window_frame_begin_offset_type) || isInterval(window_frame_begin_offset_type)))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Window frame begin OFFSET expression must be constant with numeric or interval type. Actual: {}. In scope {}",
                window_node.getFrameBeginOffsetNode()->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());

        window_node.getWindowFrame().begin_offset = window_frame_begin_constant_node->getValue();
        if (const auto * interval_type = typeid_cast<const DataTypeInterval *>(window_frame_begin_offset_type.get()))
            window_node.getWindowFrame().begin_offset_interval_kind = interval_type->getKind();
        if (frame_begin_offset_projection_names.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Window FRAME begin offset expected 1 projection name. Actual: {}",
                frame_begin_offset_projection_names.size());
    }

    if (window_node.hasFrameEndOffset())
    {
        frame_end_offset_projection_names = resolveExpressionNode(window_node.getFrameEndOffsetNode(),
            scope,
            false /*allow_lambda_expression*/,
            false /*allow_table_expression*/);

        const auto * window_frame_end_constant_node = window_node.getFrameEndOffsetNode()->as<ConstantNode>();
        const auto window_frame_end_offset_type = window_frame_end_constant_node
            ? removeNullable(window_frame_end_constant_node->getResultType())
            : nullptr;
        if (!window_frame_end_constant_node
            || !(isNativeNumber(window_frame_end_offset_type) || isInterval(window_frame_end_offset_type)))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Window frame end OFFSET expression must be constant with numeric or interval type. Actual: {}. In scope {}",
                window_node.getFrameEndOffsetNode()->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());

        window_node.getWindowFrame().end_offset = window_frame_end_constant_node->getValue();
        if (const auto * interval_type = typeid_cast<const DataTypeInterval *>(window_frame_end_offset_type.get()))
            window_node.getWindowFrame().end_offset_interval_kind = interval_type->getKind();
        if (frame_end_offset_projection_names.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Window FRAME begin offset expected 1 projection name. Actual: {}",
                frame_end_offset_projection_names.size());
    }

    assertWindowFrameIsValid(window_node, scope.context);

    if (result_projection_name.empty())
    {
        result_projection_name = calculateWindowProjectionName(node,
            parent_window_node,
            parent_window_name,
            partition_by_projection_names,
            order_by_projection_names,
            frame_begin_offset_projection_names.empty() ? "" : frame_begin_offset_projection_names.front(),
            frame_end_offset_projection_names.empty() ? "" : frame_end_offset_projection_names.front());
    }

    return result_projection_name;
}

void QueryAnalyzer::countLambdaCopy(const QueryTreeNodePtr & node, IdentifierResolveScope & scope, size_t created_nodes)
{
    const auto * root_scope = &scope;
    while (root_scope->parent_scope)
        root_scope = root_scope->parent_scope;

    lambda_copies_tree_size += created_nodes;
    validateTreeTraversalSize(node, root_scope->context->getSettingsRef()[Setting::max_expanded_ast_elements], lambda_copies_tree_size);

    /// The copies are small allocations, which the memory tracker counts but does not refuse.
    CurrentMemoryTracker::check();
}

/** Resolve lambda function.
  * This function modified lambda_node during resolve. It is caller responsibility to clone lambda before resolve
  * if it is needed for later use.
  *
  * Lambda body expression result projection names is used as lambda projection names.
  *
  * Lambda expression can be resolved into list node. It is caller responsibility to handle it properly.
  *
  * lambda_node - node that must have LambdaNode type.
  * lambda_node_to_resolve - lambda node to resolve that must have LambdaNode type.
  * arguments - lambda arguments.
  * scope - lambda scope. It is client responsibility to create it.
  *
  * Resolve steps:
  * 1. Validate arguments.
  * 2. Register lambda node in lambdas in resolve process. This is necessary to prevent recursive lambda resolving.
  * 3. Initialize scope with lambda aliases.
  * 4. Validate lambda argument names, and scope expressions.
  * 5. Resolve lambda body expression.
  * 6. Deregister lambda node from lambdas in resolve process.
  */
ProjectionNames QueryAnalyzer::resolveLambda(const QueryTreeNodePtr & lambda_node,
    const QueryTreeNodePtr & lambda_node_to_resolve,
    const QueryTreeNodes & lambda_arguments,
    IdentifierResolveScope & scope)
{
    auto & lambda_to_resolve = lambda_node_to_resolve->as<LambdaNode &>();
    const auto & lambda_argument_names = lambda_to_resolve.getArguments().getNames();
    size_t lambda_arguments_nodes_size = lambda_argument_names.size();

    /** Register lambda as being resolved, to prevent recursive lambdas resolution.
      * Example: WITH (x -> x + lambda_2(x)) AS lambda_1, (x -> x + lambda_1(x)) AS lambda_2 SELECT 1;
      *
      * A recursive reference resolves to a fresh clone of the alias node, so re-entry must be
      * detected by structure (tree hash), not by pointer identity. Compute that hash once here and
      * reuse it for the contains/insert/erase below, instead of letting each operation recompute the
      * lambda body's full getTreeHash (this guard is on the hot path for queries with large lambdas).
      */
    const QueryTreeNodePtrWithHash lambda_with_hash{lambda_node};
    if (lambdas_in_resolve_process.contains(lambda_with_hash))
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Recursive lambda {}. In scope {}",
            lambda_node->formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());
    lambdas_in_resolve_process.insert(lambda_with_hash);
    /// The registration is removed also on exception: a failed speculative resolution
    /// (see `expandMatchersInsideProjectionExpression`) may resolve the same lambda again later.
    SCOPE_EXIT({ lambdas_in_resolve_process.erase(lambda_with_hash); });

    size_t arguments_size = lambda_arguments.size();
    if (lambda_arguments_nodes_size != arguments_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Lambda {} expect {} arguments. Actual: {}. In scope {}",
            lambda_to_resolve.formatASTForErrorMessage(),
            lambda_arguments_nodes_size,
            arguments_size,
            scope.scope_node->formatASTForErrorMessage());

    /// A lambda can ignore its arguments or return one of them, so the result does not show how big the expansion is.
    /// Count the nodes of every copy of a lambda against the limit of the whole query.
    countLambdaCopy(lambda_node_to_resolve, scope);

    /// Initialize aliases in lambda scope
    QueryExpressionsAliasVisitor visitor(scope.aliases, scope.context);
    visitor.visit(lambda_to_resolve.getExpression());

    /** Bind lambda arguments to the provided argument nodes.
      * Additionally validate that there are no aliases with same name as lambda arguments.
      * Arguments are registered in current scope expression_argument_name_to_node map.
      */
    for (size_t i = 0; i < lambda_arguments_nodes_size; ++i)
    {
        const auto & lambda_argument_name = lambda_argument_names[i];

        bool has_expression_node = scope.aliases.alias_name_to_expression_node.contains(lambda_argument_name);
        bool has_alias_node = scope.aliases.alias_name_to_lambda_node.contains(lambda_argument_name);

        if (has_expression_node || has_alias_node)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Alias name '{}' inside lambda {} cannot have same name as lambda argument. In scope {}",
                lambda_argument_name,
                lambda_to_resolve.formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());
        }

        scope.expression_argument_name_to_node.emplace(lambda_argument_name, lambda_arguments[i]);
    }

    /// Lambda body expression is resolved as standard query expression node.
    return resolveExpressionNode(lambda_to_resolve.getExpression(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
}

/** Resolve expression node.
  * Argument node can be replaced with different node, or even with list node in case of matcher resolution.
  * Example: SELECT * FROM test_table;
  * * - is matcher node, and it can be resolved into ListNode.
  *
  * Steps:
  * 1. If node has alias, replace node with its value in scope alias map. Register alias in expression_aliases_in_resolve_process, to prevent resolving identifier
  * which can bind to expression alias name. Check tryResolveIdentifierFromAliases documentation for additional explanation.
  * Example:
  * SELECT id AS id FROM test_table;
  * SELECT value.value1 AS value FROM test_table;
  *
  * 2. Call specific resolve method depending on node type.
  *
  * If allow_table_expression = true and node is query node, then it is not evaluated as scalar subquery.
  * Although if node is identifier that is resolved into query node that query is evaluated as scalar subquery.
  * SELECT id, (SELECT 1) AS c FROM test_table WHERE a IN c;
  * SELECT id, FROM test_table WHERE a IN (SELECT 1);
  *
  * 3. Special case identifier node.
  * Try resolve it as expression identifier.
  * Then if allow_lambda_expression = true try to resolve it as function.
  * Then if allow_table_expression = true try to resolve it as table expression.
  *
  * 4. If node has alias, update its value in scope alias map. Deregister alias from expression_aliases_in_resolve_process.
  */
ProjectionNames QueryAnalyzer::resolveExpressionNode(
    QueryTreeNodePtr & node,
    IdentifierResolveScope & scope,
    bool allow_lambda_expression,
    bool allow_table_expression,
    bool ignore_alias,
    bool allow_niladic_functions,
    bool is_top_level_projection)
{
    checkStackSize();

    auto resolved_expression_it = resolved_expressions.find(node);
    if (resolved_expression_it != resolved_expressions.end())
    {
        /** There can be edge case, when subquery for IN function is resolved multiple times in different context.
          * SELECT id IN (subquery AS value), value FROM test_table;
          * When we start to resolve `value` identifier, subquery is already resolved but constant folding is not performed.
          */
        auto node_type = node->getNodeType();
        if (!allow_table_expression && (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION))
        {
            /// A correlated subquery is no scalar the analyzer can evaluate - the planner decorrelates
            /// it - so it is left alone where it is resolved for the first time, and it has to be left
            /// alone here as well. Otherwise one that appears twice in an expression, such as
            /// `if(1 = 1, sub, sub)` whose second occurrence is resolved from this cache, is rejected
            /// with "Cannot evaluate correlated scalar subquery".
            const bool is_correlated_subquery = node_type == QueryTreeNodeType::QUERY
                ? node->as<QueryNode>()->isCorrelated()
                : node->as<UnionNode>()->isCorrelated();

            if (!is_correlated_subquery)
            {
                IdentifierResolveScope & subquery_scope = createIdentifierResolveScope(node, &scope /*parent_scope*/);
                subquery_scope.subquery_depth = scope.subquery_depth + 1;

                evaluateScalarSubqueryIfNeeded(node, subquery_scope);
            }
        }

        return resolved_expression_it->second;
    }

    String node_alias = node->getAlias();
    ProjectionNames result_projection_names;

    if (node_alias.empty())
    {
        auto projection_name_it = node_to_projection_name.find(node);
        if (projection_name_it != node_to_projection_name.end())
            result_projection_names.push_back(projection_name_it->second);
    }
    else
    {
        result_projection_names.push_back(node_alias);
        /// Remove alias later. This needed to produce the same query tree subtree
        /// for expressions with aliaes to subexpression. Example:
        /// SELECT f(a as b) as c FROM t GROUP BY c
        if (!ignore_alias)
            scope.aliases.node_to_remove_aliases.push_back(node);
    }

    /// The expression has to leave the stack when its resolution throws as well. The exception can be caught:
    /// `if` and `multiIf` with a constant condition try to resolve the argument that is not chosen, and it can be invalid.
    /// Otherwise the alias of every expression around it stays "in resolve process" and cannot be referenced anymore:
    ///
    /// SELECT if(1, 1, non_existing_column) AS a, a + 1;
    scope.pushExpressionNode(node);
    SCOPE_EXIT({ scope.popExpressionNode(); });

    auto node_type = node->getNodeType();

    /// The node is an argument of a lambda, or a matcher that can expand one. The argument was resolved where the lambda is called.
    bool is_resolved_from_expression_arguments = false;

    switch (node_type)
    {
        case QueryTreeNodeType::IDENTIFIER:
        {
            auto & identifier_node = node->as<IdentifierNode &>();
            auto unresolved_identifier = identifier_node.getIdentifier();
            IdentifierLookup identifier_lookup{unresolved_identifier, IdentifierLookupContext::EXPRESSION};
            if (node->hasOriginalAST())
                identifier_lookup.original_ast_node = node->getOriginalAST();
            auto resolve_identifier_expression_result = tryResolveIdentifier(identifier_lookup, scope, { .allow_to_resolve_niladic_functions =  allow_niladic_functions });

            auto resolved_identifier_node = resolve_identifier_expression_result.resolved_identifier;
            is_resolved_from_expression_arguments = resolve_identifier_expression_result.isResolvedFromExpressionArguments();

            if (resolved_identifier_node && result_projection_names.empty() &&
                (resolve_identifier_expression_result.isResolvedFromJoinTree() || resolve_identifier_expression_result.isResolvedFromExpressionArguments()))
            {
                auto projection_name_it = node_to_projection_name.find(resolved_identifier_node);
                if (projection_name_it != node_to_projection_name.end())
                    result_projection_names.push_back(projection_name_it->second);
            }

            /// Old-analyzer parity: under multiple JOINs a top-level unaliased public identifier
            /// resolved into a plain column keeps its projection name exactly as written (`a.x` -> `a.x`).
            if (is_top_level_projection
                && resolved_identifier_node
                && node_alias.empty()
                && resolve_identifier_expression_result.isResolvedFromJoinTree()
                && resolved_identifier_node->as<ColumnNode>())
            {
                const auto * nearest_query_scope = scope.getNearestQueryScope();
                if (nearest_query_scope && nearest_query_scope->joins_count >= 2
                    && scope.context->getSettingsRef()[Setting::analyzer_compatibility_multiple_joins_qualify_column_names])
                {
                    result_projection_names.clear();
                    result_projection_names.push_back(unresolved_identifier.getFullName());
                }
            }

            if (!resolved_identifier_node && allow_lambda_expression)
                resolved_identifier_node = tryResolveIdentifier({unresolved_identifier, IdentifierLookupContext::FUNCTION}, scope, { .allow_to_resolve_niladic_functions =  allow_niladic_functions }).resolved_identifier;

            if (!resolved_identifier_node && allow_table_expression)
            {
                resolved_identifier_node = tryResolveIdentifier({unresolved_identifier, IdentifierLookupContext::TABLE_EXPRESSION}, scope, { .allow_to_resolve_niladic_functions =  allow_niladic_functions }).resolved_identifier;

                if (resolved_identifier_node)
                {
                    /// If table identifier is resolved as CTE clone it and resolve
                    auto * subquery_node = resolved_identifier_node->as<QueryNode>();
                    auto * union_node = resolved_identifier_node->as<UnionNode>();
                    auto * table_node = resolved_identifier_node->as<TableNode>();
                    bool resolved_as_cte = (subquery_node && subquery_node->isCTE()) || (union_node && union_node->isCTE());

                    /// Non-materialized CTEs must be resolved here
                    if (resolved_as_cte)
                    {
                        auto original_cte_node = resolved_identifier_node;
                        resolved_identifier_node = resolved_identifier_node->clone();
                        subquery_node = resolved_identifier_node->as<QueryNode>();
                        union_node = resolved_identifier_node->as<UnionNode>();

                        IdentifierResolveScope & subquery_scope = createIdentifierResolveScope(resolved_identifier_node, &scope /*parent_scope*/);
                        subquery_scope.subquery_depth = scope.subquery_depth + 1;

                        /// CTE is being resolved, it's required to forbid to resolve to it again
                        /// because recursive CTEs are not supported, e.g.:
                        ///
                        /// WITH test1 AS (SELECT i + 1, j + 1 FROM test1) SELECT toInt64(4) i, toInt64(5) j FROM numbers(3) WHERE (i, j) IN test1;
                        ///
                        /// In this example argument of function `in` is being resolve here. If CTE `test1` is not forbidden,
                        /// `test1` is resolved to CTE (not to the table) in `initializeQueryJoinTreeNode` function.
                        /// The registration is removed also on exception: a speculative resolution under `group_by_use_nulls`
                        /// may fail and be retried later, and a stale registration would hide the CTE as recursive.
                        ctes_in_resolve_process.insert(original_cte_node);
                        cte_definitions_in_resolve_process.insert(original_cte_node.get());
                        SCOPE_EXIT({
                            ctes_in_resolve_process.erase(original_cte_node);
                            cte_definitions_in_resolve_process.erase(original_cte_node.get());
                        });

                        if (subquery_node)
                            resolveQuery(resolved_identifier_node, subquery_scope);
                        else
                            resolveUnion(resolved_identifier_node, subquery_scope);

                        /// Resolved as a CTE, so that a recursive one binds its self-reference, then used as a plain subquery.
                        if (subquery_node)
                            subquery_node->setIsCTE(false);
                        else
                            union_node->setIsCTE(false);
                    }
                    else if (table_node != nullptr && table_node->isMaterializedCTE())
                    {
                        resolved_identifier_node = resolved_identifier_node->clone();
                        auto * mat_table_node = resolved_identifier_node->as<TableNode>();
                        auto materialized_cte_ptr = mat_table_node->getMaterializedCTE();

                        auto & mat_subquery = mat_table_node->getMaterializedCTESubquery();

                        /// Resolve the subquery if this clone's copy hasn't been resolved yet.
                        bool mat_subquery_is_resolved = mat_subquery->as<QueryNode>()
                            ? mat_subquery->as<QueryNode>()->isResolved()
                            : mat_subquery->as<UnionNode>()->isResolved();

                        if (!mat_subquery_is_resolved)
                        {
                            /// Not `resolved_identifier_node`: the guard only sees the map nodes.
                            auto cte_definition = findCTEDefinitionInScopes(materialized_cte_ptr->cte_name, scope);
                            if (cte_definition)
                            {
                                ctes_in_resolve_process.insert(cte_definition);
                                cte_definitions_in_resolve_process.insert(cte_definition.get());
                            }

                            /// Also on exception: `if` and `multiIf` resolve the live branch after the dead one throws.
                            SCOPE_EXIT({
                                if (cte_definition)
                                {
                                    ctes_in_resolve_process.erase(cte_definition);
                                    cte_definitions_in_resolve_process.erase(cte_definition.get());
                                }
                            });

                            IdentifierResolveScope & mat_subquery_scope = createIdentifierResolveScope(mat_subquery, &scope);
                            mat_subquery_scope.subquery_depth = scope.subquery_depth + 1;

                            if (mat_subquery->getNodeType() == QueryTreeNodeType::QUERY)
                                resolveQuery(mat_subquery, mat_subquery_scope);
                            else
                                resolveUnion(mat_subquery, mat_subquery_scope);

                            checkMaterializedCTESubqueryIsNotCorrelated(mat_subquery, materialized_cte_ptr->cte_name, scope.scope_node);
                        }

                        /// Create temp table only if no other clone has done it yet.
                        if (!materialized_cte_ptr->isStorageInitialized())
                        {
                            const auto & proj_cols = mat_subquery->as<QueryNode>()
                                ? mat_subquery->as<QueryNode>()->getProjectionColumns()
                                : mat_subquery->as<UnionNode>()->computeProjectionColumns();


                            NamesAndTypesList columns;
                            for (const auto & col : proj_cols)
                                columns.emplace_back(col.name, col.type);

                            auto query_context = scope.context->getQueryContext();
                            auto storage_holder = TemporaryTableHolder(
                                query_context,
                                ColumnsDescription(std::move(columns), false),
                                ConstraintsDescription{},
                                nullptr /*query*/,
                                true /*create_for_global_subquery*/);

                            mat_table_node->finalizeMaterializedCTE(std::move(storage_holder), scope.context);
                        }
                        else
                        {
                            mat_table_node->updateStorage(materialized_cte_ptr->storage, scope.context);
                            verifyMaterializedCTESubqueryMatchesStorage(
                                mat_subquery,
                                materialized_cte_ptr->storage,
                                scope.context,
                                materialized_cte_ptr->cte_name,
                                scope.scope_node,
                                /*throw_on_mismatch=*/ true);
                        }
                    }
                    else if (isTableExpressionNodeType(resolved_identifier_node->getNodeType()))
                    {
                        /// A table expression that also appears in an enclosing query's join tree must
                        /// not be shared with this argument: later stages rewrite each argument instance
                        /// in place (`createUniqueAliasesIfNecessary`, `GLOBAL IN` external tables,
                        /// `rewrite_in_to_join`), and with a shared node those edits land in the join tree.
                        for (const auto * scope_to_check = &scope; scope_to_check != nullptr;
                             scope_to_check = scope_to_check->parent_scope)
                        {
                            if (scope_to_check->registered_table_expression_nodes.contains(resolved_identifier_node))
                            {
                                resolved_identifier_node = resolved_identifier_node->clone();
                                break;
                            }
                        }
                    }
                }
            }

            if (!resolved_identifier_node)
            {
                /** If the identifier could not be resolved and there is an expression with the same alias
                  * currently being resolved (cycle prevention returned {}), check if this alias is duplicated.
                  * If so, report MULTIPLE_EXPRESSIONS_FOR_ALIAS instead of UNKNOWN_IDENTIFIER,
                  * which is a much more helpful error message.
                  * Example: SELECT number AS num, num * 1 AS num FROM numbers(10)
                  */
                if (scope.expressions_in_resolve_process_stack.getExpressionWithAlias(unresolved_identifier.getFullName()) != nullptr)
                {
                    for (const auto & node_with_duplicated_alias : scope.aliases.nodes_with_duplicated_aliases)
                    {
                        if (node_with_duplicated_alias->getAlias() == unresolved_identifier.getFullName())
                        {
                            throw Exception(ErrorCodes::MULTIPLE_EXPRESSIONS_FOR_ALIAS,
                                "Multiple expressions with the same alias {}. In scope {}",
                                backQuote(unresolved_identifier.getFullName()),
                                scope.scope_node->formatASTForErrorMessage());
                        }
                    }
                }

                std::string message_clarification;
                if (allow_lambda_expression)
                    message_clarification = std::string(" or ") + toStringLowercase(IdentifierLookupContext::FUNCTION);

                if (allow_table_expression)
                    message_clarification = std::string(" or ") + toStringLowercase(IdentifierLookupContext::TABLE_EXPRESSION);

                std::unordered_set<Identifier> valid_identifiers;
                TypoCorrection::collectScopeWithParentScopesValidIdentifiers(
                    unresolved_identifier,
                    scope,
                    true,
                    allow_lambda_expression,
                    allow_table_expression,
                    valid_identifiers);

                if (typo_correction_columns)
                {
                    for (const auto & column : *typo_correction_columns)
                    {
                        Identifier column_identifier(column.name);
                        if (unresolved_identifier.getPartsSize() == column_identifier.getPartsSize())
                            valid_identifiers.insert(column_identifier);

                        TypoCorrection::collectCompoundExpressionValidIdentifiers(
                            unresolved_identifier, column.type, column_identifier, valid_identifiers);
                    }
                }

                auto hints = TypoCorrection::collectIdentifierTypoHints(unresolved_identifier, valid_identifiers);
                hints.append_range(TypoCorrection::collectFunctionCallHints(unresolved_identifier, scope.context));

                /// The caller may accept only a part of the columns the expression is resolved over,
                /// in which case suggesting any other one sends the user down a dead end: the name
                /// would resolve and then be rejected by that caller's own check.
                if (identifier_typo_hint_columns)
                {
                    VectorWithMemoryTracking<String> prompting_strings;
                    prompting_strings.reserve(identifier_typo_hint_columns->size());
                    for (const auto & name : *identifier_typo_hint_columns)
                        prompting_strings.push_back(name);
                    hints = NamePrompter<2>::getHints(unresolved_identifier.getFullName(), prompting_strings);
                }

                std::string from_clause_hint;
                if (auto * query_node = scope.scope_node->as<QueryNode>())
                {
                    /// The original AST may be the bare `ASTSelectQuery` or, for an expression-level
                    /// subquery, an `ASTSubquery` wrapping `ASTSelectWithUnionQuery` over a single
                    /// `ASTSelectQuery`. Unwrap to find the user-written `SELECT`.
                    const IAST * original_ast = query_node->getOriginalAST().get();
                    if (const auto * subquery = original_ast ? original_ast->as<ASTSubquery>() : nullptr)
                    {
                        if (!subquery->children.empty())
                            original_ast = subquery->children[0].get();
                    }
                    if (const auto * union_query = original_ast ? original_ast->as<ASTSelectWithUnionQuery>() : nullptr)
                    {
                        if (union_query->list_of_selects && union_query->list_of_selects->children.size() == 1)
                            original_ast = union_query->list_of_selects->children[0].get();
                    }

                    if (const auto * select_query = original_ast ? original_ast->as<ASTSelectQuery>() : nullptr;
                        select_query && !select_query->tables())
                    {
                        /// The analyzer falls back to `system.one` when there is no `FROM`,
                        /// unless this is a top-level `SELECT` and `implicit_table_at_top_level` is set
                        /// (see `QueryTreeBuilder::buildJoinTree`). The hint only makes sense in the
                        /// `system.one` fallback case.
                        const String & implicit_table = scope.context->getSettingsRef()[Setting::implicit_table_at_top_level];
                        const bool falls_back_to_system_one = query_node->isSubquery() || implicit_table.empty();
                        if (falls_back_to_system_one)
                            from_clause_hint = "Note: the query does not have the FROM clause. Did you forget to add it?";
                    }
                }

                /// A qualifier that matches a table expression names it, see `tryResolveIdentifierFromTableExpression`.
                if (from_clause_hint.empty())
                {
                    if (auto qualifying = IdentifierResolver::tryFindTableExpressionByQualifier(unresolved_identifier, scope); qualifying.node)
                        throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Identifier '{}' cannot be resolved from {}{}. In scope {}",
                            unresolved_identifier.getFullName(),
                            IdentifierResolver::describeTableExpressionForErrorMessage(qualifying.node, *qualifying.data),
                            getHintsErrorMessageSuffix(hints),
                            scope.scope_node->formatASTForErrorMessage());
                }

                /// The typo hint goes before the formatted query, which can be many kilobytes long, so that
                /// the actionable part of the message does not end up behind it. The optional `FROM`-clause
                /// hint is still attached via `addMessage` to keep the number of placeholders in
                /// `message_format_string` for `text_log` at five
                /// (see `03096_text_log_format_string_args_not_empty`).
                Exception exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Unknown {}{} identifier {}{}. In scope {}",
                    toStringLowercase(IdentifierLookupContext::EXPRESSION),
                    message_clarification,
                    backQuote(unresolved_identifier.getFullName()),
                    getHintsErrorMessageSuffix(hints),
                    scope.scope_node->formatASTForErrorMessage());
                if (!from_clause_hint.empty())
                    exception.addMessage(from_clause_hint);
                throw exception; /// NOLINT(hicpp-exception-baseclass,cert-err09-cpp,cert-err61-cpp,misc-throw-by-value-catch-by-reference)
            }

            node = std::move(resolved_identifier_node);

            if (node->getNodeType() == QueryTreeNodeType::LIST)
            {
                result_projection_names.clear();
                resolved_expression_it = resolved_expressions.find(node);
                if (resolved_expression_it != resolved_expressions.end())
                    return resolved_expression_it->second;
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Identifier '{}' resolve into list node and list node projection names are not initialized. In scope {}",
                    unresolved_identifier.getFullName(),
                    scope.scope_node->formatASTForErrorMessage());
            }

            if (result_projection_names.empty())
                result_projection_names.push_back(unresolved_identifier.getFullName());

            break;
        }
        case QueryTreeNodeType::MATCHER:
        {
            result_projection_names = resolveMatcher(node, scope);
            is_resolved_from_expression_arguments = true;
            break;
        }
        case QueryTreeNodeType::LIST:
        {
            /** Edge case if list expression has alias.
              * Matchers cannot have aliases, but `untuple` function can.
              * Example: SELECT a, untuple(CAST(('hello', 1) AS Tuple(name String, count UInt32))) AS a;
              * During resolveFunction `untuple` function is replaced by list of 2 constants 'hello', 1.
              */
            result_projection_names = resolveExpressionNodeList(node, scope, allow_lambda_expression, allow_lambda_expression);
            break;
        }
        case QueryTreeNodeType::CONSTANT:
        {
            if (result_projection_names.empty())
            {
                const auto & constant_node = node->as<ConstantNode &>();
                result_projection_names.push_back(constant_node.getValueStringRepresentation());
            }

            /// Already resolved
            break;
        }
        case QueryTreeNodeType::COLUMN:
        {
            auto & column_node = node->as<ColumnNode &>();
            if (column_node.hasExpression())
            {
                resolveExpressionNode(column_node.getExpression(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
                correctColumnExpressionType(column_node, scope.context);
            }

            if (result_projection_names.empty())
                result_projection_names.push_back(column_node.getColumnName());

            break;
        }
        case QueryTreeNodeType::FUNCTION:
        {
            auto function_projection_names = resolveFunction(node, scope, allow_niladic_functions);

            if (result_projection_names.empty() || node->getNodeType() == QueryTreeNodeType::LIST)
                result_projection_names = std::move(function_projection_names);

            break;
        }
        case QueryTreeNodeType::LAMBDA:
        {
            if (!allow_lambda_expression)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Lambda {} is not allowed in expression context. In scope {}",
                    node->formatASTForErrorMessage(),
                    scope.scope_node->formatASTForErrorMessage());

            if (result_projection_names.empty())
                result_projection_names.push_back(PROJECTION_NAME_PLACEHOLDER);

            /// Lambda must be resolved by caller
            break;
        }
        case QueryTreeNodeType::QUERY:
            [[fallthrough]];
        case QueryTreeNodeType::UNION:
        {
            IdentifierResolveScope & subquery_scope = createIdentifierResolveScope(node, &scope /*parent_scope*/);
            subquery_scope.subquery_depth = scope.subquery_depth + 1;

            std::string projection_name = "_subquery_" + std::to_string(subquery_counter);
            ++subquery_counter;

            if (node_type == QueryTreeNodeType::QUERY)
                resolveQuery(node, subquery_scope);
            else
                resolveUnion(node, subquery_scope);

            bool is_correlated_subquery = node_type == QueryTreeNodeType::QUERY
                ? node->as<QueryNode>()->isCorrelated()
                : node->as<UnionNode>()->isCorrelated();

            if (!allow_table_expression && !is_correlated_subquery)
                evaluateScalarSubqueryIfNeeded(node, subquery_scope);

            if (result_projection_names.empty())
                result_projection_names.push_back(std::move(projection_name));

            break;
        }
        case QueryTreeNodeType::TABLE:
        {
            if (!allow_table_expression)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Table {} is not allowed in expression context. In scope {}",
                    node->formatASTForErrorMessage(),
                    scope.scope_node->formatASTForErrorMessage());

            auto & table_node = node->as<TableNode &>();
            if (result_projection_names.empty())
                result_projection_names.push_back(table_node.getStorageID().getFullNameNotQuoted());

            break;
        }
        case QueryTreeNodeType::TRANSFORMER:
            [[fallthrough]];
        case QueryTreeNodeType::SORT:
            [[fallthrough]];
        case QueryTreeNodeType::INTERPOLATE:
            [[fallthrough]];
        case QueryTreeNodeType::WINDOW:
            [[fallthrough]];
        case QueryTreeNodeType::TABLE_FUNCTION:
            [[fallthrough]];
        case QueryTreeNodeType::ARRAY_JOIN:
            [[fallthrough]];
        case QueryTreeNodeType::CROSS_JOIN:
            [[fallthrough]];
        case QueryTreeNodeType::LAMBDA_ARGS:
            [[fallthrough]];
        case QueryTreeNodeType::JOIN:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "{} {} is not allowed in expression context. In scope {}",
                node->getNodeType(),
                node->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());
        }
    }

    validateTreeSize(node, scope.context->getSettingsRef()[Setting::max_expanded_ast_elements], node_to_tree_size);

    /// Lambda can be inside the aggregate function, so we should check parent scopes.
    /// Most likely only the root scope can have an aggregate function, but let's check all just in case.
    bool in_aggregate_or_grouping_function_scope = false;
    for (const auto * scope_ptr = &scope; scope_ptr; scope_ptr = scope_ptr->parent_scope)
    {
        in_aggregate_or_grouping_function_scope
            = in_aggregate_or_grouping_function_scope || scope_ptr->expressions_in_resolve_process_stack.hasAggregateOrGroupingFunction();

        /// Check parent scopes until find current query scope.
        if (scope_ptr->scope_node->getNodeType() == QueryTreeNodeType::QUERY)
            break;
    }

    /// The result of a transformer of a matcher, used inside an aggregate function of a following transformer.
    if (in_aggregate_or_grouping_function_scope && !transformer_results_before_aggregation.empty())
    {
        auto result_before_aggregation_it = transformer_results_before_aggregation.find(node);
        if (result_before_aggregation_it != transformer_results_before_aggregation.end())
            node = result_before_aggregation_it->second;
    }

    if (in_aggregate_or_grouping_function_scope && !transformer_results_failed_before_aggregation.empty())
    {
        auto failed_it = transformer_results_failed_before_aggregation.find(node);
        if (failed_it != transformer_results_failed_before_aggregation.end())
            std::rethrow_exception(failed_it->second);
    }

    /// For correlated column references, the relevant `nullable_group_by_keys`
    /// live in the ancestor scope where the column is actually defined.
    /// During decorrelation a CROSS JOIN feeds those columns from the outer
    /// scope, where they have already been wrapped to `Nullable` due to
    /// `group_by_use_nulls` + ROLLUP/CUBE. If we stopped the lookup at the
    /// inner QUERY scope (the standard behavior for non-correlated references),
    /// the inner expression DAG, function bindings, and aggregate function
    /// bindings would all be built with the pre-Nullable type and later fail
    /// with a type mismatch at runtime.
    ///
    /// The `in_aggregate_or_grouping_function_scope` guard is also bypassed for correlated
    /// columns: a `local` aggregate computes over pre-aggregation rows, but an
    /// aggregate inside an inner correlated subquery operates on rows produced
    /// by the outer post-aggregation step, where the correlated column has
    /// already become `Nullable`.
    bool is_correlated_column_node = false;
    QueryTreeNodePtr correlated_column_source;
    if (auto * column_node = node->as<ColumnNode>())
    {
        auto column_source = column_node->getColumnSourceOrNull();
        if (column_source)
        {
            auto source_type = column_source->getNodeType();
            if (source_type != QueryTreeNodeType::LAMBDA && source_type != QueryTreeNodeType::INTERPOLATE)
            {
                for (const auto * sp = &scope; sp; sp = sp->parent_scope)
                {
                    if (sp->registered_table_expression_nodes.contains(column_source)
                        || sp->table_expressions_in_resolve_process.contains(column_source.get()))
                        break;
                    if (isQueryOrUnionNode(sp->scope_node))
                    {
                        is_correlated_column_node = true;
                        correlated_column_source = column_source;
                        break;
                    }
                }
            }
        }
    }

    /// Inside an aggregate or `grouping` function a GROUP BY key keeps its type. The same node may be shared
    /// with an expression outside of them (`SELECT * APPLY x -> tuple(sum(x), x)`), where it has to become
    /// Nullable, so it must not be remembered as resolved.
    bool is_nullable_group_by_key_in_aggregate_function = false;

    if (in_aggregate_or_grouping_function_scope && !is_correlated_column_node)
    {
        for (const auto * scope_ptr = &scope; scope_ptr; scope_ptr = scope_ptr->parent_scope)
        {
            if (scope_ptr->findNullableGroupByKey(node))
            {
                is_nullable_group_by_key_in_aggregate_function = true;
                break;
            }

            if (scope_ptr->scope_node->getNodeType() == QueryTreeNodeType::QUERY)
                break;
        }

        if (is_resolved_from_expression_arguments)
        {
            /// An argument of a lambda is used inside an aggregate function, but it was resolved where the lambda is called,
            /// where the keys are Nullable. The rest of the expression has to be resolved with the keys as they are here.
            restoreNullableGroupByKeysInAggregateFunctionArgument(node, scope);
        }
    }
    else
    {
        for (const auto * scope_ptr = &scope; scope_ptr; scope_ptr = scope_ptr->parent_scope)
        {
            /// `nullable_group_by_keys` compares the column sources by identity
            /// (see `IQueryTreeNode::isEqualLocal`), so a same-shaped key in an
            /// intermediate ancestor scope does not match a correlated column whose
            /// real source lives further out. For correlated columns we
            /// still consult `nullable_group_by_keys` only at the scope
            /// that owns the column source: that is the only scope whose
            /// `group_by_use_nulls` actually applied to this column.
            const bool at_source_scope = is_correlated_column_node && correlated_column_source
                && (scope_ptr->registered_table_expression_nodes.contains(correlated_column_source)
                    || scope_ptr->table_expressions_in_resolve_process.contains(correlated_column_source.get()));

            if ((!is_correlated_column_node || at_source_scope) && !scope_ptr->nullable_group_by_keys.empty())
            {
                const auto * group_by_key = scope_ptr->findNullableGroupByKey(node);
                if (group_by_key)
                {
                    if (is_correlated_column_node)
                    {
                        /// Modify the correlated column in place so the same pointer
                        /// stored in the outer `QueryNode::correlated_columns_list`
                        /// (added by `checkCorrelatedColumn`) and the planner's
                        /// `correlated_columns_set` (which hashes by column type)
                        /// remains consistent with the inner expression's reference.
                        /// Cloning here would yield a distinct ColumnNode that the
                        /// planner would no longer recognize as correlated.
                        /// A correlated column is always a `ColumnNode`, never a
                        /// constant, so the constant special-casing below does not apply.
                        node->convertToNullable();
                    }
                    else
                    {
                        /// Clone the GROUP BY key and convert it to Nullable. For a constant we clone the
                        /// matched node itself rather than the stored key: two constants equal
                        /// in value and type but with different source expressions share a single map entry,
                        /// and the source expression determines the action node name (hence which aggregation
                        /// key column the projection reads), so the matched node's own one must be preserved.
                        node = (node->getNodeType() == QueryTreeNodeType::CONSTANT ? node : *group_by_key)->clone();
                        node->convertToNullable();
                    }
                    break;
                }

                if (is_correlated_column_node && scope_ptr->nullable_collapsed_group_by_key_columns.contains(node))
                {
                    node->convertToNullable();
                    break;
                }
            }

            /// For local references stop at the first surrounding QUERY scope.
            if (scope_ptr->scope_node->getNodeType() == QueryTreeNodeType::QUERY && !is_correlated_column_node)
                break;

            /// For correlated references stop once we reach the source-owning scope.
            if (at_source_scope)
                break;
        }
    }

    /** A function producing a list of columns, as `untuple(tuple(a, b))`, creates its columns while it is resolved,
      * so they are not compared with the GROUP BY keys above. Compare each of them, as the projection item
      * it stands for without `untuple`, so that `GROUP BY tupleElement(tuple(a, b), '1')` (or `GROUP BY 1`) matches.
      */
    if (!in_aggregate_or_grouping_function_scope)
    {
        if (auto * list_node = node->as<ListNode>())
        {
            for (auto & element : list_node->getNodes())
            {
                for (const auto * scope_ptr = &scope; scope_ptr; scope_ptr = scope_ptr->parent_scope)
                {
                    if (const auto * group_by_key = scope_ptr->findNullableGroupByKey(element))
                    {
                        element = (element->getNodeType() == QueryTreeNodeType::CONSTANT ? element : *group_by_key)->clone();
                        element->convertToNullable();
                        break;
                    }

                    if (scope_ptr->scope_node->getNodeType() == QueryTreeNodeType::QUERY)
                        break;
                }
            }
        }
    }

    if (!is_nullable_group_by_key_in_aggregate_function)
        resolved_expressions.emplace(node, result_projection_names);

    return result_projection_names;
}

/** Resolve expression node list.
  * If expression is CTE subquery node it is skipped.
  * If expression is resolved in list, it is flattened into initial node list.
  *
  * Such examples must work:
  * Example: CREATE TABLE test_table (id UInt64, value UInt64) ENGINE=TinyLog; SELECT plus(*) FROM test_table;
  * Example: SELECT *** FROM system.one;
  */
ProjectionNames QueryAnalyzer::resolveExpressionNodeList(
    QueryTreeNodePtr & node_list,
    IdentifierResolveScope & scope,
    bool allow_lambda_expression,
    bool allow_table_expression,
    bool allow_niladic_functions,
    bool is_top_level_projection,
    std::vector<size_t> * resolved_sizes
)
{
    auto & node_list_typed = node_list->as<ListNode &>();
    size_t node_list_size = node_list_typed.getNodes().size();

    if (resolved_sizes)
    {
        resolved_sizes->clear();
        resolved_sizes->reserve(node_list_size);
    }

    QueryTreeNodes result_nodes;
    result_nodes.reserve(node_list_size);

    ProjectionNames result_projection_names;

    for (auto & node : node_list_typed.getNodes())
    {
        auto node_to_resolve = node;
        auto expression_node_projection_names = resolveExpressionNode(node_to_resolve, scope, allow_lambda_expression, allow_table_expression, false /*ignore_alias*/, allow_niladic_functions, is_top_level_projection);
        size_t expected_projection_names_size = 1;
        if (auto * expression_list = node_to_resolve->as<ListNode>())
        {
            expected_projection_names_size = expression_list->getNodes().size();
            for (auto & expression_list_node : expression_list->getNodes())
                result_nodes.push_back(expression_list_node);
        }
        else
        {
            result_nodes.push_back(std::move(node_to_resolve));
        }

        if (expression_node_projection_names.size() != expected_projection_names_size)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Expression nodes list expected {} projection names. Actual: {}",
                expected_projection_names_size,
                expression_node_projection_names.size());

        /** A node produced by a matcher nested in a projection expression and expanded in advance under `group_by_use_nulls`
          * keeps the name the matcher gave it, so that the name of the enclosing expression is the same as without the setting.
          * The projection items themselves are handled by `resolveProjectionExpressionNodeList`.
          */
        if (!is_top_level_projection && expected_projection_names_size == 1 && !projection_names_of_expanded_matcher_nodes.empty())
        {
            auto name_it = projection_names_of_expanded_matcher_nodes.find(node);
            if (name_it != projection_names_of_expanded_matcher_nodes.end())
                expression_node_projection_names.front() = name_it->second;
        }

        if (resolved_sizes)
            resolved_sizes->push_back(expected_projection_names_size);

        result_projection_names.insert(result_projection_names.end(), expression_node_projection_names.begin(), expression_node_projection_names.end());
        expression_node_projection_names.clear();
    }

    node_list_typed.getNodes() = std::move(result_nodes);

    return result_projection_names;
}

/** Resolve sort columns nodes list.
  */
ProjectionNames QueryAnalyzer::resolveSortNodeList(QueryTreeNodePtr & sort_node_list, IdentifierResolveScope & scope)
{
    ProjectionNames result_projection_names;
    ProjectionNames sort_expression_projection_names;
    ProjectionNames fill_from_expression_projection_names;
    ProjectionNames fill_to_expression_projection_names;
    ProjectionNames fill_step_expression_projection_names;
    ProjectionNames fill_staleness_expression_projection_names;

    auto & sort_node_list_typed = sort_node_list->as<ListNode &>();
    for (auto & node : sort_node_list_typed.getNodes())
    {
        auto & sort_node = node->as<SortNode &>();
        auto & sort_expression = sort_node.getExpression();
        bool is_order_by_asterisk = sort_expression->getNodeType() == QueryTreeNodeType::MATCHER;

        /// The sort expression of a window may be produced by a matcher expanded in advance under `group_by_use_nulls`,
        /// see `expandMatchersInsideWindowDefinition`. It keeps the name the matcher gave it.
        /// The name is copied: resolving the expression may add entries to the map and invalidate its iterators.
        std::optional<ProjectionName> expanded_matcher_name;
        if (!projection_names_of_expanded_matcher_nodes.empty())
        {
            if (auto name_it = projection_names_of_expanded_matcher_nodes.find(sort_expression); name_it != projection_names_of_expanded_matcher_nodes.end())
                expanded_matcher_name = name_it->second;
        }

        sort_expression_projection_names = resolveExpressionNode(sort_expression, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

        if (expanded_matcher_name && sort_expression_projection_names.size() == 1)
            sort_expression_projection_names.front() = std::move(*expanded_matcher_name);

        if (auto * sort_column_list_node = sort_expression->as<ListNode>())
        {
            size_t sort_column_list_node_size = sort_column_list_node->getNodes().size();
            if (sort_column_list_node_size != 1 && is_order_by_asterisk)
            {
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Expression ORDER BY {} is not supported, matcher expression can only contain single column",
                    sort_expression->formatASTForErrorMessage());
            }
            if (sort_column_list_node_size != 1)
            {
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "Sort column node expression resolved into list with size {}. Expected 1. In scope {}",
                    sort_column_list_node_size,
                    scope.scope_node->formatASTForErrorMessage());
            }

            sort_node.getExpression() = sort_column_list_node->getNodes().front();
        }

        validateSortingKeyType(sort_node.getExpression()->getResultType(), scope);

        size_t sort_expression_projection_names_size = sort_expression_projection_names.size();
        if (sort_expression_projection_names_size != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Sort expression expected 1 projection name. Actual: {}",
                sort_expression_projection_names_size);

        if (sort_node.hasFillFrom())
        {
            fill_from_expression_projection_names = resolveExpressionNode(sort_node.getFillFrom(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

            const auto * constant_node = sort_node.getFillFrom()->as<ConstantNode>();
            if (!constant_node || !isColumnedAsNumber(constant_node->getResultType()))
                throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                    "Sort FILL FROM expression must be constant with numeric type. Actual: {}. In scope {}",
                    sort_node.getFillFrom()->formatASTForErrorMessage(),
                    scope.scope_node->formatASTForErrorMessage());

            size_t fill_from_expression_projection_names_size = fill_from_expression_projection_names.size();
            if (fill_from_expression_projection_names_size != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Sort node FILL FROM expression expected 1 projection name. Actual: {}",
                    fill_from_expression_projection_names_size);
        }

        if (sort_node.hasFillTo())
        {
            fill_to_expression_projection_names = resolveExpressionNode(sort_node.getFillTo(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

            const auto * constant_node = sort_node.getFillTo()->as<ConstantNode>();
            if (!constant_node || !isColumnedAsNumber(constant_node->getResultType()))
                throw Exception(
                    ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                    "Sort FILL TO expression must be constant with numeric type. Actual: {}. In scope {}",
                    sort_node.getFillTo()->formatASTForErrorMessage(),
                    scope.scope_node->formatASTForErrorMessage());

            size_t fill_to_expression_projection_names_size = fill_to_expression_projection_names.size();
            if (fill_to_expression_projection_names_size != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Sort node FILL TO expression expected 1 projection name. Actual: {}",
                    fill_to_expression_projection_names_size);
        }

        if (sort_node.hasFillStep())
        {
            fill_step_expression_projection_names = resolveExpressionNode(sort_node.getFillStep(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

            const auto * constant_node = sort_node.getFillStep()->as<ConstantNode>();
            if (!constant_node)
                throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                    "Sort FILL STEP expression must be constant with numeric or interval type. Actual: {}. In scope {}",
                    sort_node.getFillStep()->formatASTForErrorMessage(),
                    scope.scope_node->formatASTForErrorMessage());

            bool is_number = isColumnedAsNumber(constant_node->getResultType());
            bool is_interval = WhichDataType(constant_node->getResultType()).isInterval();
            if (!is_number && !is_interval)
                throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                    "Sort FILL STEP expression must be constant with numeric or interval type. Actual: {}. In scope {}",
                    sort_node.getFillStep()->formatASTForErrorMessage(),
                    scope.scope_node->formatASTForErrorMessage());

            size_t fill_step_expression_projection_names_size = fill_step_expression_projection_names.size();
            if (fill_step_expression_projection_names_size != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Sort FILL STEP expression expected 1 projection name. Actual: {}",
                    fill_step_expression_projection_names_size);
        }

        if (sort_node.hasFillStaleness())
        {
            fill_staleness_expression_projection_names = resolveExpressionNode(sort_node.getFillStaleness(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

            const auto * constant_node = sort_node.getFillStaleness()->as<ConstantNode>();
            if (!constant_node)
                throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                    "Sort FILL STALENESS expression must be constant with numeric or interval type. Actual: {}. In scope {}",
                    sort_node.getFillStaleness()->formatASTForErrorMessage(),
                    scope.scope_node->formatASTForErrorMessage());

            bool is_number = isColumnedAsNumber(constant_node->getResultType());
            bool is_interval = WhichDataType(constant_node->getResultType()).isInterval();
            if (!is_number && !is_interval)
                throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                    "Sort FILL STALENESS expression must be constant with numeric or interval type. Actual: {}. In scope {}",
                    sort_node.getFillStaleness()->formatASTForErrorMessage(),
                    scope.scope_node->formatASTForErrorMessage());

            size_t fill_staleness_expression_projection_names_size = fill_staleness_expression_projection_names.size();
            if (fill_staleness_expression_projection_names_size != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Sort FILL STALENESS expression expected 1 projection name. Actual: {}",
                    fill_staleness_expression_projection_names_size);
        }

        auto sort_column_projection_name = calculateSortColumnProjectionName(node,
            sort_expression_projection_names[0],
            fill_from_expression_projection_names.empty() ? "" : fill_from_expression_projection_names.front(),
            fill_to_expression_projection_names.empty() ? "" : fill_to_expression_projection_names.front(),
            fill_step_expression_projection_names.empty() ? "" : fill_step_expression_projection_names.front(),
            fill_staleness_expression_projection_names.empty() ? "" : fill_staleness_expression_projection_names.front());

        result_projection_names.push_back(std::move(sort_column_projection_name));

        sort_expression_projection_names.clear();
        fill_from_expression_projection_names.clear();
        fill_to_expression_projection_names.clear();
        fill_step_expression_projection_names.clear();
        fill_staleness_expression_projection_names.clear();
    }

    return result_projection_names;
}

void QueryAnalyzer::validateSortingKeyType(const DataTypePtr & sorting_key_type, const IdentifierResolveScope & scope) const
{
    auto check = [&](const IDataType & type)
    {
        if (!scope.context->getSettingsRef()[Setting::allow_suspicious_types_in_order_by] && (isDynamic(type) || isVariant(type)))
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Data types Variant/Dynamic are not allowed in ORDER BY keys, because it can lead to unexpected results. "
                "Consider using a subcolumn with a specific data type instead (for example 'column.Int64' or 'json.some.path.:Int64' if "
                "its a JSON path subcolumn) or casting this column to a specific data type. "
                "Set setting allow_suspicious_types_in_order_by = 1 in order to allow it");

        if (!type.isComparable())
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Data type {} is not allowed in ORDER BY keys, because its values are not comparable", type.getName());
    };

    forEachInTypeTree(*sorting_key_type, check);
}

namespace
{

void expandTupleKey(const QueryTreeNodePtr & key, bool unwrap_nested, QueryTreeNodes & expanded_keys)
{
    const auto * function = key->as<FunctionNode>();
    /// a `tuple` that the query does not write is folded into a constant when its arguments are constants
    if (const auto * constant = key->as<ConstantNode>(); constant && constant->hasSourceExpression() && !constant->getSourceExpression()->hasOriginalAST())
        function = constant->getSourceExpression()->as<FunctionNode>();

    if (function == nullptr || function->getFunctionName() != "tuple")
    {
        expanded_keys.push_back(key);
        return;
    }

    /// The element of a one-element tuple stays one key, so wrapping a key in `tuple(...)` keeps it whole.
    const auto & arguments = function->getArguments().getNodes();
    if (!unwrap_nested || arguments.size() == 1)
    {
        expanded_keys.insert(expanded_keys.end(), arguments.begin(), arguments.end());
        return;
    }

    for (const auto & argument : arguments)
        expandTupleKey(argument, unwrap_nested, expanded_keys);
}

void expandTuplesInList(QueryTreeNodes & key_list, bool unwrap_nested)
{
    QueryTreeNodes expanded_keys;
    expanded_keys.reserve(key_list.size());
    for (const auto & key : key_list)
        expandTupleKey(key, unwrap_nested, expanded_keys);
    key_list = std::move(expanded_keys);
}

/// With `ROLLUP`, `CUBE` and `GROUPING SETS` a nested tuple stays one key, because there the keys define the subtotals.
bool unwrapNestedTupleKeys(const QueryNode & query_node, const ContextPtr & context)
{
    return context->getSettingsRef()[Setting::group_by_unwrap_nested_tuples] && !query_node.isGroupByWithRollup()
        && !query_node.isGroupByWithCube() && !query_node.isGroupByWithGroupingSets();
}

bool nodeSupportsConvertToNullable(const QueryTreeNodePtr & node)
{
    auto node_type = node->getNodeType();
    return node_type == QueryTreeNodeType::COLUMN || node_type == QueryTreeNodeType::CONSTANT || node_type == QueryTreeNodeType::FUNCTION;
}

/** Convert maximal subtrees that are GROUP BY keys to Nullable and recompute the types of all
  * nodes above them. This mirrors what resolveExpressionNode does during bottom-up resolution
  * of an expression containing GROUP BY keys as subexpressions: a subexpression equal to a key
  * is replaced with a clone of the key converted to Nullable, and the functions above it are
  * resolved with the new argument types.
  * Returns true if any key was converted inside the given subtree.
  */
bool convertNestedGroupByKeysToNullable(
    QueryTreeNodePtr & node,
    const QueryTreeNodePtrWithLocalHashIgnoreAliasesMap<QueryTreeNodePtr> & nullable_group_by_keys,
    const ContextPtr & context)
{
    /// The identifier resolve cache can make several references one node: change it in place only through its own copy.
    if (node.use_count() > 1)
        node = node->clone();

    if (nodeSupportsConvertToNullable(node) && nullable_group_by_keys.contains(node))
    {
        node->convertToNullable();
        return true;
    }

    auto node_type = node->getNodeType();
    if (node_type != QueryTreeNodeType::FUNCTION && node_type != QueryTreeNodeType::LAMBDA && node_type != QueryTreeNodeType::LIST)
        return false;

    bool converted = false;
    for (auto & child : node->getChildren())
    {
        if (child && convertNestedGroupByKeysToNullable(child, nullable_group_by_keys, context))
            converted = true;
    }

    if (!converted)
        return false;

    if (auto * function_node = node->as<FunctionNode>())
    {
        rerunFunctionResolve(function_node, context);
    }
    else if (auto * lambda_node = node->as<LambdaNode>())
    {
        const auto lambda_result_type = lambda_node->getResultType();
        const auto * lambda_type = typeid_cast<const DataTypeFunction *>(lambda_result_type.get());
        if (!lambda_type)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Lambda node {} result type is not a function type",
                lambda_node->formatASTForErrorMessage());

        lambda_node->resolve(make_intrusive<DataTypeFunction>(lambda_type->getArgumentTypes(), lambda_node->getExpression()->getResultType()));
    }

    return true;
}

/** Whether two equal expressions read the same columns, that is, every column in them that belongs to a table expression
  * outside of the expressions has the same source in both.
  *
  * Expressions are also equal when they read equal columns of different table expressions, such as the two sides of
  * a self-join, or a table of an outer query that a subquery reads again. A column whose source is inside of the expressions
  * (an argument of a lambda, a column of a subquery) has corresponding sources in both.
  */
bool expressionsReadSameColumns(const QueryTreeNodePtr & lhs, const QueryTreeNodePtr & rhs)
{
    using NodePair = std::pair<const IQueryTreeNode *, const IQueryTreeNode *>;

    /// A node can be used in several places of an expression, and the other expression can have different nodes there.
    /// So the pairs of the nodes are remembered, not the nodes.
    SetWithMemoryTracking<NodePair> visited_pairs;
    VectorWithMemoryTracking<NodePair> column_sources;
    VectorWithMemoryTracking<NodePair> nodes_to_process;
    nodes_to_process.emplace_back(lhs.get(), rhs.get());

    while (!nodes_to_process.empty())
    {
        auto node_pair = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (!visited_pairs.insert(node_pair).second)
            continue;

        auto [lhs_node, rhs_node] = node_pair;

        const auto * lhs_column_node = lhs_node->as<ColumnNode>();
        const auto * rhs_column_node = rhs_node->as<ColumnNode>();
        if (static_cast<bool>(lhs_column_node) != static_cast<bool>(rhs_column_node))
            return false;

        if (lhs_column_node)
            column_sources.emplace_back(lhs_column_node->getColumnSourceOrNull().get(), rhs_column_node->getColumnSourceOrNull().get());

        const auto & lhs_children = lhs_node->getChildren();
        const auto & rhs_children = rhs_node->getChildren();
        if (lhs_children.size() != rhs_children.size())
            return false;

        for (size_t i = 0; i < lhs_children.size(); ++i)
        {
            if (static_cast<bool>(lhs_children[i]) != static_cast<bool>(rhs_children[i]))
                return false;

            if (lhs_children[i])
                nodes_to_process.emplace_back(lhs_children[i].get(), rhs_children[i].get());
        }
    }

    for (const auto & sources : column_sources)
    {
        /// The same table expression, or the sources are inside of the expressions, at the same place.
        if (sources.first != sources.second && !visited_pairs.contains(sources))
            return false;
    }

    return true;
}

/** If the node is a GROUP BY key that was converted to Nullable, entirely or in its parts, returns the original key.
  * Otherwise returns nullptr.
  */
const QueryTreeNodePtr * tryGetOriginalOfNullableGroupByKey(
    const QueryTreeNodePtr & node,
    const QueryTreeNodePtrWithLocalHashIgnoreAliasesMap<QueryTreeNodePtr> & nullable_group_by_keys)
{
    /// A constant key is not restored: a constant has a value of its own type, whichever it is.
    auto node_type = node->getNodeType();
    if (node_type != QueryTreeNodeType::COLUMN && node_type != QueryTreeNodeType::FUNCTION)
        return nullptr;

    /// The lookup compares structure only, so make sure that the node is the key of this query, and not, for example,
    /// a Nullable column of the other side of a self-join that looks like a converted key.
    auto it = nullable_group_by_keys.find(node);
    if (it == nullable_group_by_keys.end() || !expressionsReadSameColumns(node, it->second))
        return nullptr;

    /// The key as it is written in GROUP BY.
    if (node->isEqual(*it->second, {.compare_aliases = false}))
        return nullptr;

    return &it->second;
}

/// Whether there is a GROUP BY key converted to Nullable inside the given expression.
bool hasNullableGroupByKeys(
    const QueryTreeNodePtr & node,
    const QueryTreeNodePtrWithLocalHashIgnoreAliasesMap<QueryTreeNodePtr> & nullable_group_by_keys)
{
    /// A node can be used in several places of the expression.
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> visited_nodes;
    VectorWithMemoryTracking<const QueryTreeNodePtr *> nodes_to_process;
    nodes_to_process.push_back(&node);

    while (!nodes_to_process.empty())
    {
        const auto & current_node = *nodes_to_process.back();
        nodes_to_process.pop_back();

        if (!visited_nodes.insert(current_node.get()).second)
            continue;

        /// The child of a column is the expression of an `ALIAS` column, which is calculated when the table is read.
        auto node_type = current_node->getNodeType();
        if (node_type != QueryTreeNodeType::COLUMN && node_type != QueryTreeNodeType::FUNCTION
            && node_type != QueryTreeNodeType::LAMBDA && node_type != QueryTreeNodeType::LIST)
            continue;

        /// The lookup calculates the hash of the whole subtree, so it is done only where it can succeed: a key that was
        /// converted has a Nullable type, and a key with converted keys inside has such a key below.
        /// A function that is not resolved yet, like the ones in the body of a lambda, is not a converted key.
        bool can_be_converted_key = false;
        if (node_type == QueryTreeNodeType::COLUMN)
            can_be_converted_key = true;
        else if (const auto * function_node = current_node->as<FunctionNode>())
            can_be_converted_key = function_node->isResolved();

        if (can_be_converted_key
            && isNullableOrLowCardinalityNullable(current_node->getResultType())
            && tryGetOriginalOfNullableGroupByKey(current_node, nullable_group_by_keys))
            return true;

        for (const auto & child : current_node->getChildren())
        {
            if (child)
                nodes_to_process.push_back(&child);
        }
    }

    return false;
}

/// The state of `restoreNullableGroupByKeys` for one expression.
struct RestoreNullableGroupByKeysState
{
    /// A node can be used in several places of the expression, and it is changed in place. So everything that uses it
    /// has to know that it is changed, although it is processed only once.
    UnorderedMapWithMemoryTracking<const IQueryTreeNode *, bool> node_is_changed;

    /// The arguments of the lambdas that got other types, see `updateLambdaArgumentTypes`.
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> retyped_lambda_arguments;
};

/** The types of the arguments of a lambda are derived from the other arguments of the function that the lambda
  * is passed to, for example, from the type of the array in `arrayMap(x -> x + 1, array)`.
  * Recalculate them after the types of the other arguments changed.
  */
void updateLambdaArgumentTypes(FunctionNode & function_node, const ContextPtr & context, RestoreNullableGroupByKeysState & state)
{
    if (!function_node.isOrdinaryCall())
        return;

    auto & arguments = function_node.getArguments().getNodes();

    /// Not every argument of a function without lambdas has a type, for example, the subquery of the `in` function.
    bool has_lambda_arguments = false;
    for (const auto & argument : arguments)
    {
        if (argument->getNodeType() == QueryTreeNodeType::LAMBDA)
        {
            has_lambda_arguments = true;
            break;
        }
    }

    if (!has_lambda_arguments)
        return;

    /// The same initial types as when the function is resolved.
    DataTypes argument_types;
    argument_types.reserve(arguments.size());

    for (const auto & argument : arguments)
    {
        if (const auto * lambda_node = argument->as<LambdaNode>())
            argument_types.push_back(make_intrusive<DataTypeFunction>(DataTypes(lambda_node->getArguments().getNames().size(), nullptr), nullptr));
        else
            argument_types.push_back(argument->getResultType());
    }

    FunctionFactory::instance().get(function_node.getFunctionName(), context)->getLambdaArgumentTypes(argument_types);

    for (size_t i = 0; i < arguments.size(); ++i)
    {
        auto * lambda_node = arguments[i]->as<LambdaNode>();
        if (!lambda_node)
            continue;

        const auto * new_lambda_type = typeid_cast<const DataTypeFunction *>(argument_types[i].get());
        const auto old_lambda_result_type = lambda_node->getResultType();
        const auto * old_lambda_type = typeid_cast<const DataTypeFunction *>(old_lambda_result_type.get());
        if (!new_lambda_type || !old_lambda_type || new_lambda_type->getArgumentTypes().size() != old_lambda_type->getArgumentTypes().size())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Cannot recalculate the types of the arguments of lambda {} of function {}",
                lambda_node->formatASTForErrorMessage(),
                function_node.getFunctionName());

        const auto & new_types = new_lambda_type->getArgumentTypes();
        const auto & old_types = old_lambda_type->getArgumentTypes();

        bool same_types = true;
        for (size_t j = 0; j < new_types.size(); ++j)
        {
            if (!new_types[j])
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Function {} does not provide the type of argument {} of lambda {}",
                    function_node.getFunctionName(),
                    j + 1,
                    lambda_node->formatASTForErrorMessage());

            if (!new_types[j]->equals(*old_types[j]))
                same_types = false;
        }

        if (same_types)
            continue;

        lambda_node->getArguments().resolve(new_types);
        lambda_node->resolve(make_intrusive<DataTypeFunction>(new_types, old_lambda_type->getReturnType()));
        state.retyped_lambda_arguments.insert(&lambda_node->getArguments());
    }
}

bool restoreNullableGroupByKeysImpl(
    QueryTreeNodePtr & node,
    const QueryTreeNodePtrWithLocalHashIgnoreAliasesMap<QueryTreeNodePtr> & nullable_group_by_keys,
    const ContextPtr & context,
    RestoreNullableGroupByKeysState & state);

/** The inverse of the conversion of GROUP BY keys to Nullable: replace every key that was converted to Nullable
  * inside the given expression with the original key, and recalculate the types of everything that depends on it.
  * Returns true if the expression is changed. The expression must not be used in any other place of the query tree.
  */
bool restoreNullableGroupByKeys(
    QueryTreeNodePtr & node,
    const QueryTreeNodePtrWithLocalHashIgnoreAliasesMap<QueryTreeNodePtr> & nullable_group_by_keys,
    const ContextPtr & context,
    RestoreNullableGroupByKeysState & state)
{
    checkStackSize();

    /// A converted key is replaced where it is used, it is not changed in place.
    if (const auto * original_key = tryGetOriginalOfNullableGroupByKey(node, nullable_group_by_keys))
    {
        node = (*original_key)->clone();
        return true;
    }

    auto it = state.node_is_changed.find(node.get());
    if (it != state.node_is_changed.end())
        return it->second;

    const auto * node_before = node.get();
    bool is_changed = restoreNullableGroupByKeysImpl(node, nullable_group_by_keys, context, state);
    chassert(node.get() == node_before);

    state.node_is_changed.emplace(node_before, is_changed);
    return is_changed;
}

bool restoreNullableGroupByKeysImpl(
    QueryTreeNodePtr & node,
    const QueryTreeNodePtrWithLocalHashIgnoreAliasesMap<QueryTreeNodePtr> & nullable_group_by_keys,
    const ContextPtr & context,
    RestoreNullableGroupByKeysState & state)
{
    switch (node->getNodeType())
    {
        case QueryTreeNodeType::COLUMN:
        {
            auto & column_node = node->as<ColumnNode &>();

            /// An argument of a lambda.
            auto column_source = column_node.getColumnSourceOrNull();
            if (column_source && state.retyped_lambda_arguments.contains(column_source.get()))
            {
                const auto & lambda_arguments = column_source->as<LambdaArgumentsNode &>();
                const auto & names = lambda_arguments.getNames();
                auto name_it = std::find(names.begin(), names.end(), column_node.getColumnName());
                if (name_it == names.end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Column {} is not an argument of the lambda it belongs to",
                        column_node.getColumnName());

                column_node.setColumnType(lambda_arguments.getTypes()[name_it - names.begin()]);
                return true;
            }

            /// The expression of an `ALIAS` column, which is calculated when the table is read.
            if (!column_node.hasExpression()
                || !restoreNullableGroupByKeys(column_node.getExpression(), nullable_group_by_keys, context, state))
                return false;

            correctColumnExpressionType(column_node, context);
            return true;
        }
        case QueryTreeNodeType::LIST:
        {
            bool is_changed = false;
            for (auto & child : node->getChildren())
            {
                if (child && restoreNullableGroupByKeys(child, nullable_group_by_keys, context, state))
                    is_changed = true;
            }

            return is_changed;
        }
        case QueryTreeNodeType::LAMBDA:
        {
            auto & lambda_node = node->as<LambdaNode &>();
            bool is_changed = state.retyped_lambda_arguments.contains(&lambda_node.getArguments());

            if (restoreNullableGroupByKeys(lambda_node.getExpression(), nullable_group_by_keys, context, state))
                is_changed = true;

            if (!is_changed)
                return false;

            const auto lambda_result_type = lambda_node.getResultType();
            const auto * lambda_type = typeid_cast<const DataTypeFunction *>(lambda_result_type.get());
            if (!lambda_type)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Lambda node {} result type is not a function type",
                    lambda_node.formatASTForErrorMessage());

            lambda_node.resolve(make_intrusive<DataTypeFunction>(lambda_type->getArgumentTypes(), lambda_node.getExpression()->getResultType()));
            return true;
        }
        case QueryTreeNodeType::FUNCTION:
        {
            auto & function_node = node->as<FunctionNode &>();
            auto & arguments = function_node.getArguments().getNodes();
            bool is_changed = false;

            /// The lambdas go after the other arguments, because the types of their arguments depend on these.
            for (auto & argument : arguments)
            {
                if (argument->getNodeType() != QueryTreeNodeType::LAMBDA
                    && restoreNullableGroupByKeys(argument, nullable_group_by_keys, context, state))
                    is_changed = true;
            }

            if (is_changed)
                updateLambdaArgumentTypes(function_node, context, state);

            for (auto & argument : arguments)
            {
                if (argument->getNodeType() == QueryTreeNodeType::LAMBDA
                    && restoreNullableGroupByKeys(argument, nullable_group_by_keys, context, state))
                    is_changed = true;
            }

            if (!is_changed)
                return false;

            rerunFunctionResolve(&function_node, context);
            return true;
        }
        default:
            return false;
    }
}

/** Register GROUP BY keys in scope.nullable_group_by_keys in every shape in which an expression
  * equal to a key can arrive at the lookup in resolveExpressionNode, so that the lookup can use
  * exact comparison (including types):
  * - the original form, for keys resolved from scratch;
  * - the form with every maximal proper sub-key already converted to Nullable and the types of
  *   the nodes above recomputed, for keys that contain other keys as subexpressions;
  * - the form converted to Nullable itself, for already converted expressions resolved again
  *   (for example, reused through an alias).
  * All shapes are mapped to the original key node.
  */
void registerNullableGroupByKeys(const QueryTreeNodes & group_by_keys, IdentifierResolveScope & scope)
{
    for (const auto & key : group_by_keys)
        scope.addNullableGroupByKey(key, key);

    for (const auto & key : group_by_keys)
    {
        if (key->as<FunctionNode>())
        {
            auto key_with_converted_sub_keys = key->clone();
            bool converted = false;

            for (auto & child : key_with_converted_sub_keys->getChildren())
            {
                if (child && convertNestedGroupByKeysToNullable(child, scope.nullable_group_by_keys, scope.context))
                    converted = true;
            }

            if (converted)
            {
                rerunFunctionResolve(key_with_converted_sub_keys->as<FunctionNode>(), scope.context);
                scope.addNullableGroupByKey(std::move(key_with_converted_sub_keys), key);
            }
        }

        if (nodeSupportsConvertToNullable(key))
        {
            auto converted_key = key->clone();
            converted_key->convertToNullable();
            scope.addNullableGroupByKey(std::move(converted_key), key);
        }
    }
}

/// The columns `IfConstantConditionPass` may collapse `node` to: the branches of nested `if`/`multiIf`, whatever their conditions.
void registerConstantConditionBranchColumns(const QueryTreeNodePtr & node, IdentifierResolveScope & scope)
{
    const auto * function_node = node->as<FunctionNode>();
    if (!function_node || (function_node->getFunctionName() != "if" && function_node->getFunctionName() != "multiIf"))
        return;

    const auto & arguments = function_node->getArguments().getNodes();
    if (arguments.size() != 3)
        return;

    for (size_t i = 1; i < 3; ++i)
    {
        if (arguments[i]->getNodeType() == QueryTreeNodeType::COLUMN)
            scope.nullable_collapsed_group_by_key_columns.insert(arguments[i]->clone());
        else
            registerConstantConditionBranchColumns(arguments[i], scope);
    }
}

void registerCollapsedGroupByKeyColumns(const QueryTreeNodes & group_by_keys, IdentifierResolveScope & scope)
{
    for (const auto & key : group_by_keys)
        registerConstantConditionBranchColumns(key, scope);
}

}

/** With `group_by_use_nulls`, an expression equal to a GROUP BY key is converted to Nullable everywhere except
  * in the arguments of an aggregate function and of the `grouping` function: these are calculated before
  * the aggregation, from the keys as they are in the source.
  *
  * An expression written inside such a function is resolved knowing that, see `ExpressionsStack`.
  * But a part of an argument can also be resolved in another place of the query, where the keys are Nullable,
  * and get into the argument afterwards. An argument of a lambda or of a SQL user defined function is resolved
  * where the function is called, and is substituted into the body of the function after that:
  *
  * WITH (x -> sum(x)) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
  *
  * Here `x` is bound to `number` of type Nullable(UInt64), so `sum` would be resolved for a Nullable argument
  * and would read a column that is not Nullable. The columns of a matcher are another example.
  *
  * So an expression that gets into such an argument has the keys inside it brought back to their original types.
  */
void QueryAnalyzer::restoreNullableGroupByKeysInAggregateFunctionArgument(QueryTreeNodePtr & node, IdentifierResolveScope & scope)
{
    auto * query_scope = scope.getNearestQueryScope();
    if (!query_scope || query_scope->nullable_group_by_keys.empty())
        return;

    if (!hasNullableGroupByKeys(node, query_scope->nullable_group_by_keys))
        return;

    /// The expression is used in other places of the query, where the keys have to stay Nullable.
    node = node->clone();

    RestoreNullableGroupByKeysState state;
    restoreNullableGroupByKeys(node, query_scope->nullable_group_by_keys, scope.context, state);

    /// The aliases inside the copy are removed along with the ones of the nodes it is made from.
    query_scope->aliases.node_to_remove_aliases.push_back(node);
}

/** The number of columns of an unresolved `untuple(tuple(...))` that is known without resolving it: each argument of `tuple`
  * is one column if it is a constant or a call of a known function other than `untuple`. Otherwise, as for a matcher,
  * an identifier that may name an alias of a list, or a call of a lambda or of a user-defined function, which may expand
  * to `untuple`, the number is not known. The argument of `untuple` may be wrapped into `materialize`, `identity` or
  * `assumeNotNull`, which keep the elements of the tuple, as in `untuple(materialize(tuple(...)))`. It may also be an alias
  * of the scope for such an expression, as `v` in `WITH tuple(...) AS v SELECT untuple(v)`, unless a column of the join tree
  * with the same name takes precedence with `prefer_column_name_to_alias`. A constant or an already resolved expression of a `Tuple` type
  * has as many columns as the elements of the type.
  *
  * A call of a known function is one column even if its arguments are lists, because they are spliced into its arguments.
  * The exceptions are `if` and `multiIf` with constant conditions: `resolveFunction` replaces them with the live branch,
  * which may be a list, as `untuple(tuple(c, c + 1))` in `if(1, untuple(tuple(c, c + 1)), no_such)`. So their branches
  * have to be one column as well.
  */
std::optional<size_t> QueryAnalyzer::tryGetUntupleColumnsCountWithoutResolution(const FunctionNode & untuple_node, IdentifierResolveScope & scope)
{
    const auto & untuple_arguments = untuple_node.getArguments().getNodes();
    if (untuple_arguments.size() != 1 || !untuple_node.getParameters().getNodes().empty())
        return {};

    auto is_plain_call = [&](const FunctionNode & function_node)
    {
        return !function_node.isResolved() && function_node.getParameters().getNodes().empty() && !function_node.hasWindow()
            && !isLambdaCall(function_node, scope);
    };

    /// The `tuple` function the argument of `untuple` stands for, following the wrappers and the aliases.
    const bool prefer_column_name_to_alias = scope.context->getSettingsRef()[Setting::prefer_column_name_to_alias];
    QueryTreeNodePtr untuple_argument = untuple_arguments.front();
    const FunctionNode * tuple_node = nullptr;
    static constexpr size_t max_alias_depth = 100;
    size_t alias_depth = 0;
    while (true)
    {
        if (untuple_argument->getNodeType() == QueryTreeNodeType::CONSTANT
            || (untuple_argument->as<FunctionNode>() && untuple_argument->as<FunctionNode>()->isResolved()))
        {
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(untuple_argument->getResultType().get());
            if (!tuple_type || tuple_type->getElements().empty())
                return {};
            return tuple_type->getElements().size();
        }

        if (const auto * identifier_node = untuple_argument->as<IdentifierNode>())
        {
            const auto & identifier = identifier_node->getIdentifier();
            ++alias_depth;
            if (!identifier.isShort() || alias_depth > max_alias_depth
                || scope.expressions_in_resolve_process_stack.getExpressionWithAlias(identifier.getFullName()) != nullptr)
                return {};

            /// As in `lambdaBodyMayDependOnArgument`: a column of the join tree, even an ambiguous one, takes precedence.
            if (prefer_column_name_to_alias)
            {
                IdentifierLookup column_lookup{identifier, IdentifierLookupContext::EXPRESSION};
                column_lookup.allow_ambiguous_join_tree_identifier = true;
                if (identifier_resolver.tryResolveIdentifierFromJoinTree(column_lookup, scope).resolved_identifier)
                    return {};
            }

            auto alias_it = scope.aliases.alias_name_to_expression_node.find(identifier.getFullName());
            if (alias_it == scope.aliases.alias_name_to_expression_node.end())
                return {};

            untuple_argument = alias_it->second;
            continue;
        }

        const auto * function_node = untuple_argument->as<FunctionNode>();
        if (!function_node || !is_plain_call(*function_node))
            return {};

        const auto & function_name = function_node->getFunctionName();
        if (function_name == "tuple")
        {
            tuple_node = function_node;
            break;
        }

        if ((function_name != "materialize" && function_name != "identity" && function_name != "assumeNotNull")
            || function_node->getArguments().getNodes().size() != 1)
            return {};

        untuple_argument = function_node->getArguments().getNodes().front();
    }

    const auto & tuple_arguments = tuple_node->getArguments().getNodes();
    if (tuple_arguments.empty())
        return {};

    /// Whether the argument is one column.
    auto is_single_column = [&](this auto && self, const QueryTreeNodePtr & argument, size_t depth) -> bool
    {
        static constexpr size_t max_depth = 100;
        if (depth > max_depth)
            return false;

        if (argument->as<ConstantNode>())
            return true;

        const auto * argument_function = argument->as<FunctionNode>();
        if (!argument_function || argument_function->isResolved())
            return false;

        const auto & function_name = argument_function->getFunctionName();
        if (function_name == "untuple"
            || isLambdaCall(*argument_function, scope)
            || (!FunctionFactory::instance().hasNameOrAlias(function_name)
                && !AggregateFunctionFactory::instance().isAggregateFunctionName(function_name)))
            return false;

        if (argument_function->hasWindow() || (function_name != "if" && function_name != "multiIf"))
            return true;

        /// Any branch may be the live one: the conditions are not known here.
        const auto & branches = argument_function->getArguments().getNodes();
        for (size_t i = 1; i < branches.size(); ++i)
        {
            const bool is_condition = function_name == "multiIf" && i % 2 == 0 && i + 1 < branches.size();
            if (!is_condition && !self(branches[i], depth + 1))
                return false;
        }
        return true;
    };

    for (const auto & tuple_argument : tuple_arguments)
    {
        if (!is_single_column(tuple_argument, 0))
            return {};
    }

    return tuple_arguments.size();
}

/** The projection items that the positional arguments and `ALL` of GROUP BY, ORDER BY and LIMIT BY refer to.
  *
  * With `group_by_use_nulls` the projection is resolved after these clauses, so an item producing a list of columns,
  * as `untuple(tuple(* APPLY toInt64))`, is still a single node, while the positions count each of its columns,
  * as without the setting. Such an item is resolved in a copy, and its columns take its place.
  * Only the items up to the `references.required_columns`-th column are resolved: an item after it may need the Nullable keys
  * that are not registered yet, as `untuple(tuple(getSubcolumn(c, 'null')))` in `SELECT c, ... GROUP BY 1`.
  * For the same reason, an item before it whose columns are not referenced is not resolved if the number of its columns
  * is known without that, as in `SELECT untuple(tuple(getSubcolumn(c, 'null'))), c ... GROUP BY 2`. Its unresolved node
  * stands for each of its columns then, and is never used.
  */
QueryTreeNodes QueryAnalyzer::getProjectionNodesForPositionalArguments(
    QueryNode & query_node_typed, IdentifierResolveScope & scope, const PositionalArgumentsReferences & references)
{
    const auto & projection_nodes = query_node_typed.getProjection().getNodes();
    if (!scope.group_by_use_nulls)
        return projection_nodes;

    /// A lambda bound to the name `untuple` by an alias is called instead of the function, see `resolveFunction`,
    /// and its result is a single column, as in `WITH (x -> x) AS untuple SELECT untuple(tuple(1, 2))`.
    auto is_untuple = [&](const QueryTreeNodePtr & node)
    {
        const auto * function_node = node->as<FunctionNode>();
        return function_node && !function_node->isResolved() && function_node->getFunctionName() == "untuple"
            && !isLambdaCall(*function_node, scope);
    };

    if (!std::ranges::any_of(projection_nodes, is_untuple))
        return projection_nodes;

    QueryTreeNodes result;
    result.reserve(projection_nodes.size());
    for (const auto & projection_node : projection_nodes)
    {
        if (result.size() >= references.required_columns || !is_untuple(projection_node))
        {
            result.push_back(projection_node);
            continue;
        }

        if (!references.all)
        {
            /// The positions are counted from 1.
            auto columns_count = tryGetUntupleColumnsCountWithoutResolution(projection_node->as<const FunctionNode &>(), scope);
            if (columns_count)
            {
                auto first_referenced = references.positions.upper_bound(result.size());
                if (first_referenced == references.positions.end() || *first_referenced > result.size() + *columns_count)
                {
                    result.insert(result.end(), *columns_count, projection_node);
                    continue;
                }
            }
        }

        auto node_copy = projection_node->clone();
        if (hasNamedWindowSnapshots())
            copyNamedWindowSnapshots(projection_node, node_copy);

        resolveExpressionNode(node_copy, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

        if (auto * list_node = node_copy->as<ListNode>())
            result.insert(result.end(), list_node->getNodes().begin(), list_node->getNodes().end());
        else
            result.push_back(projection_node);
    }

    return result;
}

/** The projection columns that the nodes of the list that `replaceNodesWithPositionalArguments` may replace refer to:
  * the positions, and all columns for a negative or a zero position, which are counted from the end or reported
  * with the number of columns. No columns if there are no such nodes.
  */
static void collectPositionalArgumentsReferences(
    const QueryTreeNodePtr & node_list, const IdentifierResolveScope & scope, QueryAnalyzer::PositionalArgumentsReferences & references)
{
    /// As in `replaceNodesWithPositionalArguments`: the literals are ordinary constants without `enable_positional_arguments`.
    if (!scope.context->getSettingsRef()[Setting::enable_positional_arguments])
        return;

    for (const auto & node : node_list->as<const ListNode &>().getNodes())
    {
        const auto * sort_node = node->as<SortNode>();
        const auto & expression = sort_node ? sort_node->getExpression() : node;
        const auto * constant_node = expression->as<ConstantNode>();
        /// The same literals as in `replaceNodesWithPositionalArguments`.
        if (!constant_node
            || !isNativeInteger(constant_node->getResultType())
            || isBool(constant_node->getResultType()))
            continue;

        const auto & value = constant_node->getValue();
        size_t position = 0;
        if (value.getType() == Field::Types::UInt64 && value.safeGet<UInt64>() > 0)
            position = static_cast<size_t>(value.safeGet<UInt64>());
        else if (value.getType() == Field::Types::Int64 && value.safeGet<Int64>() > 0)
            position = static_cast<size_t>(value.safeGet<Int64>());
        else if (value.getType() == Field::Types::UInt64 || value.getType() == Field::Types::Int64)
        {
            references.setAll();
            return;
        }
        else
            continue;

        if (references.all)
            return;
        references.positions.insert(position);
        references.required_columns = std::max(references.required_columns, position);
    }
}

static QueryAnalyzer::PositionalArgumentsReferences getPositionalArgumentsReferences(const QueryTreeNodePtr & node_list, const IdentifierResolveScope & scope)
{
    QueryAnalyzer::PositionalArgumentsReferences references;
    collectPositionalArgumentsReferences(node_list, scope, references);
    return references;
}

/** Resolve GROUP BY clause.
  */
void QueryAnalyzer::resolveGroupByNode(QueryNode & query_node_typed, IdentifierResolveScope & scope, bool validate_key_types)
{
    QueryTreeNodes nullable_group_by_keys;
    const bool unwrap_nested = unwrapNestedTupleKeys(query_node_typed, scope.context);

    /** The projection items the positional arguments refer to, see `getProjectionNodesForPositionalArguments`.
      * The grouping sets are resolved in order, and a `REPLACE` transformer of a matcher in a grouping set rewrites
      * the following ones, as `c` into `2` in `GROUPING SETS ((COLUMNS('c') REPLACE (2 AS c)), (c))`. So the positional
      * arguments of each grouping set are known only when the preceding ones are resolved, and the projection items
      * are resolved again if a following grouping set refers to more of them.
      */
    QueryTreeNodes positional_projection_nodes = query_node_typed.getProjection().getNodes();
    PositionalArgumentsReferences positional_references;
    auto update_positional_projection_nodes = [&](const QueryTreeNodePtr & keys_list_node)
    {
        auto previous_references = positional_references;
        collectPositionalArgumentsReferences(keys_list_node, scope, positional_references);
        if (positional_references == previous_references)
            return;

        positional_projection_nodes = getProjectionNodesForPositionalArguments(query_node_typed, scope, positional_references);
    };

    if (query_node_typed.isGroupByWithGroupingSets())
    {
        for (auto & grouping_sets_keys_list_node : query_node_typed.getGroupBy().getNodes())
        {
            update_positional_projection_nodes(grouping_sets_keys_list_node);
            replaceNodesWithPositionalArguments(grouping_sets_keys_list_node, positional_projection_nodes, scope);

            resolveExpressionNodeList(grouping_sets_keys_list_node, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

            // Remove redundant calls to `tuple` function. It simplifies checking if expression is an aggregation key.
            // It's required to support queries like: SELECT number FROM numbers(3) GROUP BY (number, number % 2)
            auto & group_by_list = grouping_sets_keys_list_node->as<ListNode &>().getNodes();
            expandTuplesInList(group_by_list, unwrap_nested);
        }

        for (const auto & grouping_set : query_node_typed.getGroupBy().getNodes())
        {
            for (const auto & group_by_elem : grouping_set->as<ListNode>()->getNodes())
            {
                if (validate_key_types)
                    validateGroupByKeyType(group_by_elem->getResultType(), scope);
                /// Outside the guard: the promotion to Nullable is what `group_by_use_nulls` asks for,
                /// independently of whether the key types are validated.
                if (scope.group_by_use_nulls)
                    nullable_group_by_keys.push_back(group_by_elem);
            }
        }
    }
    else
    {
        update_positional_projection_nodes(query_node_typed.getGroupByNode());
        replaceNodesWithPositionalArguments(query_node_typed.getGroupByNode(), positional_projection_nodes, scope);

        resolveExpressionNodeList(query_node_typed.getGroupByNode(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

        // Remove redundant calls to `tuple` function. It simplifies checking if expression is an aggregation key.
        // It's required to support queries like: SELECT number FROM numbers(3) GROUP BY (number, number % 2)
        auto & group_by_list = query_node_typed.getGroupBy().getNodes();
        expandTuplesInList(group_by_list, unwrap_nested);

        for (const auto & group_by_elem : query_node_typed.getGroupBy().getNodes())
        {
            if (validate_key_types)
                validateGroupByKeyType(group_by_elem->getResultType(), scope);
            /// Outside the guard, for the same reason as in the grouping-sets branch above.
            if (scope.group_by_use_nulls)
                nullable_group_by_keys.push_back(group_by_elem);
        }
    }

    if (!nullable_group_by_keys.empty())
    {
        registerNullableGroupByKeys(nullable_group_by_keys, scope);
        /// Only if `IfConstantConditionPass` folds the keys of this query, so that the collapsed columns exist after aggregation.
        if (!ifConstantConditionFoldingMergesGroupingKeys(query_node_typed, scope.context))
            registerCollapsedGroupByKeyColumns(nullable_group_by_keys, scope);
    }

    /// With group_by_use_nulls the projection (and the other clauses) are re-resolved after GROUP BY
    /// so that expressions equal to a key become Nullable via the scope.nullable_group_by_keys
    /// lookup. Clear the resolution caches so that this re-resolution actually re-runs instead of
    /// reusing the non-Nullable results cached during the first resolution.
    if (!scope.nullable_group_by_keys.empty())
    {
        resolved_expressions.clear();
        scope.clearIdentifierCache();
    }
}

/** Validate data types of GROUP BY key.
  */
void QueryAnalyzer::validateGroupByKeyType(const DataTypePtr & group_by_key_type, const IdentifierResolveScope & scope) const
{
    DB::validateGroupByKeyType(group_by_key_type, scope.context->getSettingsRef()[Setting::allow_suspicious_types_in_group_by]);
}

/** Resolve interpolate columns nodes list.
  */
void QueryAnalyzer::resolveInterpolateColumnsNodeList(QueryTreeNodePtr & interpolate_node_list, IdentifierResolveScope & scope)
{
    auto & interpolate_node_list_typed = interpolate_node_list->as<ListNode &>();

    /// the fill reads the projection and the sort keys, computed before it
    auto & query_node_typed = scope.scope_node->as<QueryNode &>();
    QueryTreeNodes ready_columns = query_node_typed.getProjection().getNodes();
    for (const auto & sort_node : query_node_typed.getOrderBy().getNodes())
        ready_columns.push_back(sort_node->as<SortNode &>().getExpression());

    /// `FillingTransform` pairs each executed `INTERPOLATE` output with one destination column of its
    /// input header, by position, so a column may be an `INTERPOLATE` output at most once.
    NameSet interpolate_column_names;

    for (auto & interpolate_node : interpolate_node_list_typed.getNodes())
    {
        auto & interpolate_node_typed = interpolate_node->as<InterpolateNode &>();

        auto column_to_interpolate_name = interpolate_node_typed.getExpressionName();

        if (!interpolate_column_names.emplace(column_to_interpolate_name).second)
            throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                "Column '{}' can't be an INTERPOLATE output more than once. In scope {}",
                column_to_interpolate_name,
                scope.scope_node->formatASTForErrorMessage());

        resolveExpressionNode(interpolate_node_typed.getExpression(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

        auto & interpolation_to_resolve = interpolate_node_typed.getInterpolateExpression();
        IdentifierResolveScope & interpolate_scope = createIdentifierResolveScope(interpolation_to_resolve, &scope /*parent_scope*/);

        auto fake_column_node = std::make_shared<ColumnNode>(NameAndTypePair(column_to_interpolate_name, interpolate_node_typed.getExpression()->getResultType()), static_pointer_cast<ITableExpressionNode>(interpolate_node));
        interpolate_scope.expression_argument_name_to_node.emplace(column_to_interpolate_name, fake_column_node);

        resolveExpressionNode(interpolation_to_resolve, interpolate_scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

        /// a fill row is computed from one previous row, it cannot multiply rows
        assertNoArrayJoinOutside(interpolation_to_resolve, ready_columns, ErrorCodes::UNSUPPORTED_METHOD, "in INTERPOLATE");
    }
}

/** Resolve window nodes list.
  */
void QueryAnalyzer::resolveWindowNodeList(QueryTreeNodePtr & window_node_list, IdentifierResolveScope & scope)
{
    auto & window_node_list_typed = window_node_list->as<ListNode &>();
    for (auto & node : window_node_list_typed.getNodes())
        resolveWindow(node, scope);
}

NamesAndTypes QueryAnalyzer::resolveProjectionExpressionNodeList(QueryTreeNodePtr & projection_node_list, IdentifierResolveScope & scope)
{
    /// See `projection_names_of_expanded_matcher_nodes`.
    std::vector<std::optional<ProjectionName>> names_of_expanded_matcher_nodes;
    if (!projection_names_of_expanded_matcher_nodes.empty())
    {
        const auto & unresolved_nodes = projection_node_list->as<ListNode &>().getNodes();
        names_of_expanded_matcher_nodes.resize(unresolved_nodes.size());
        for (size_t i = 0; i < unresolved_nodes.size(); ++i)
        {
            auto name_it = projection_names_of_expanded_matcher_nodes.find(unresolved_nodes[i]);
            if (name_it != projection_names_of_expanded_matcher_nodes.end())
                names_of_expanded_matcher_nodes[i] = name_it->second;
        }
    }

    std::vector<size_t> resolved_sizes;
    ProjectionNames projection_names = resolveExpressionNodeList(projection_node_list, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/, true /*allow_niladic_functions*/, true /*is_top_level_projection*/, &resolved_sizes);

    auto projection_nodes = projection_node_list->as<ListNode &>().getNodes();
    size_t projection_nodes_size = projection_nodes.size();

    /** A projection item resolved to a list of nodes, as `untuple(tuple(1, 2))`, shifts the positions of the following items.
      * The name is taken only for an item resolved to a single node.
      */
    if (!names_of_expanded_matcher_nodes.empty() && resolved_sizes.size() == names_of_expanded_matcher_nodes.size()
        && projection_names.size() == projection_nodes_size)
    {
        size_t position = 0;
        for (size_t i = 0; i < resolved_sizes.size(); ++i)
        {
            if (names_of_expanded_matcher_nodes[i] && resolved_sizes[i] == 1)
                projection_names[position] = *names_of_expanded_matcher_nodes[i];
            position += resolved_sizes[i];
        }
    }

    NamesAndTypes projection_columns;
    projection_columns.reserve(projection_nodes_size);

    for (size_t i = 0; i < projection_nodes_size; ++i)
    {
        const auto & projection_node = projection_nodes[i];

        if (!isExpressionNodeType(projection_node->getNodeType()))
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Projection node must be constant, function, column, query or union");

        projection_columns.emplace_back(projection_names[i], projection_node->getResultType());
    }

    return projection_columns;
}

void QueryAnalyzer::replaceTableStorageForParallelReplicasReadIfNeeded(const TableNodePtr & table_node, IdentifierResolveScope & scope)
{
    if (table_node->isTemporaryTable() || !scope.context->canReplaceClusterEngineWithClusterVariant())
        return;

    /// The cluster read does not support `PREWHERE`.
    const auto * query_node = scope.scope_node->as<QueryNode>();
    if (!query_node || query_node->hasPrewhere() || isClusterVariantDisabledForQuery(scope))
        return;

    /// As in a distributed query, a subquery of a query with a replaced table reads its tables itself.
    for (const auto * current_scope = scope.parent_scope; current_scope; current_scope = current_scope->parent_scope)
        if (std::ranges::any_of(replaced_table_storages, [&](const auto & replaced) { return replaced.query_node == current_scope->scope_node; }))
            return;

    StoragePtr storage = table_node->getStorage();
    StorageSnapshotPtr storage_snapshot = table_node->getStorageSnapshot();
    if (auto nested = resolveStorageProxy(storage); nested != storage)
    {
        /// Before the table is loaded, a lazy stand-in forwards neither its metadata nor the refresh of it.
        if (!nested->isObjectStorage())
            return;
        storage = nested;
        storage->updateExternalDynamicMetadataIfExists(scope.context);
        auto metadata = storage->getInMemoryMetadataPtr(scope.context, false);
        storage_snapshot = storage->getStorageSnapshot(metadata, scope.context);
    }

    if (!storage->isObjectStorage())
        return;

    auto cluster_storage = storage->getStorageForParallelReplicasRead(storage_snapshot, scope.context);
    if (!cluster_storage)
        return;

    replaced_table_storages.push_back({cluster_storage, storage, storage_snapshot, scope.scope_node});
    table_node->replaceStorage(cluster_storage, cluster_storage->getStorageSnapshot(storage_snapshot->metadata, scope.context));
}

const QueryAnalyzer::ReplacedTableStorage * QueryAnalyzer::findReplacedTableStorage(const StoragePtr & replacement) const
{
    auto it = std::ranges::find_if(replaced_table_storages, [&](const auto & replaced) { return replaced.replacement == replacement; });
    return it == replaced_table_storages.end() ? nullptr : &*it;
}

void QueryAnalyzer::restoreReplacedTableStoragesIfNeeded(const QueryTreeNodePtr & node)
{
    if (replaced_table_storages.empty())
        return;

    /// A remote read does not support correlated subqueries, and on a replica any other source of the query may take this
    /// table's read tasks, so such a query reads the tables itself.
    bool is_correlated = false;
    bool reads_other_source = false;
    std::vector<TableNode *> table_nodes;
    traverseQueryTree(
        node,
        [](const QueryTreeNodePtr &, const QueryTreeNodePtr &) { return true; },
        [&](const QueryTreeNodePtr & current_node)
        {
            if (const auto * subquery = current_node->as<QueryNode>(); subquery && subquery->isCorrelated())
                is_correlated = true;
            else if (const auto * union_node = current_node->as<UnionNode>(); union_node && union_node->isCorrelated())
                is_correlated = true;
            else if (auto * table_node = current_node->as<TableNode>())
            {
                table_nodes.push_back(table_node);
                if (!findReplacedTableStorage(table_node->getStorage()))
                    reads_other_source = true;
            }
            else if (current_node->as<TableFunctionNode>())
                reads_other_source = true;
        });

    if (!is_correlated && !reads_other_source)
        return;

    for (auto * table_node : table_nodes)
        if (const auto * replaced = findReplacedTableStorage(table_node->getStorage()))
            table_node->replaceStorage(replaced->storage, replaced->storage_snapshot);
}

/** Initialize query join tree node.
  *
  * 1. Resolve identifiers.
  * 2. Register table, table function, query, union, join, array join nodes in scope table expressions in resolve process.
  */
void QueryAnalyzer::initializeQueryJoinTreeNode(QueryTreeNodePtr & join_tree_node, IdentifierResolveScope & scope)
{
    struct JoinTreeNodeToProcess
    {
        QueryTreeNodePtr * node_ptr;
        bool is_single_table_expression;
    };

    std::deque<JoinTreeNodeToProcess> join_tree_node_ptrs_to_process_queue;
    join_tree_node_ptrs_to_process_queue.push_back({&join_tree_node, true});

    while (!join_tree_node_ptrs_to_process_queue.empty())
    {
        auto [current_join_tree_node_ptr, is_single_table_expression] = join_tree_node_ptrs_to_process_queue.front();
        join_tree_node_ptrs_to_process_queue.pop_front();

        auto & current_join_tree_node = *current_join_tree_node_ptr;
        auto current_join_tree_node_type = current_join_tree_node->getNodeType();

        switch (current_join_tree_node_type)
        {
            case QueryTreeNodeType::IDENTIFIER:
            {
                auto & from_table_identifier = current_join_tree_node->as<IdentifierNode &>();
                auto table_identifier_lookup = IdentifierLookup{from_table_identifier.getIdentifier(), IdentifierLookupContext::TABLE_EXPRESSION};
                if (current_join_tree_node->hasOriginalAST())
                    table_identifier_lookup.original_ast_node = current_join_tree_node->getOriginalAST();

                auto from_table_identifier_alias = from_table_identifier.getAlias();

                IdentifierResolveContext resolve_settings;
                /// In join tree initialization ignore join tree as identifier lookup source
                resolve_settings.allow_to_check_join_tree = false;
                /** Disable resolve of subquery during identifier resolution.
                  * Example: SELECT * FROM (SELECT 1) AS t1, t1;
                  * During `t1` identifier resolution we resolve it into subquery SELECT 1, but we want to disable
                  * subquery resolution at this stage, because JOIN TREE of parent query is not resolved.
                  */
                resolve_settings.allow_to_resolve_subquery_during_identifier_resolution = false;

                IdentifierResolveResult table_identifier_resolve_result;
                {
                    scope.pushExpressionNode(current_join_tree_node);
                    SCOPE_EXIT({ scope.popExpressionNode(); });
                    table_identifier_resolve_result = tryResolveIdentifier(table_identifier_lookup, scope, resolve_settings);
                }

                auto resolved_identifier = table_identifier_resolve_result.resolved_identifier;

                if (!resolved_identifier)
                {
                    /// Suggest a similar table name, possibly from another database (e.g.
                    /// `system.functions` for a bare `functions`), matching the old analyzer's hint.
                    auto [hint_database_name, hint_table_name]
                        = IdentifierResolver::tryGetTableNameHint(from_table_identifier.getIdentifier(), scope.context);
                    if (!hint_database_name.empty())
                        throw Exception(ErrorCodes::UNKNOWN_TABLE,
                            "Unknown table expression identifier '{}'. Maybe you meant {}.{}? In scope {}",
                            from_table_identifier.getIdentifier().getFullName(),
                            backQuoteIfNeed(hint_database_name),
                            backQuoteIfNeed(hint_table_name),
                            scope.scope_node->formatASTForErrorMessage());
                    throw Exception(ErrorCodes::UNKNOWN_TABLE,
                        "Unknown table expression identifier '{}'. In scope {}",
                        from_table_identifier.getIdentifier().getFullName(),
                        scope.scope_node->formatASTForErrorMessage());
                }

                resolved_identifier = resolved_identifier->clone();
                if (table_identifier_lookup.original_ast_node)
                    resolved_identifier->setOriginalAST(table_identifier_lookup.original_ast_node);

                /// Update alias name to table expression map
                auto table_expression_it = scope.aliases.alias_name_to_table_expression_node.find(from_table_identifier_alias);
                if (table_expression_it != scope.aliases.alias_name_to_table_expression_node.end())
                    table_expression_it->second = resolved_identifier;

                auto table_expression_modifiers = from_table_identifier.getTableExpressionModifiers();

                auto * resolved_identifier_query_node = resolved_identifier->as<QueryNode>();
                auto * resolved_identifier_union_node = resolved_identifier->as<UnionNode>();

                if (resolved_identifier_query_node || resolved_identifier_union_node)
                {
                    bool is_cte = (resolved_identifier_query_node != nullptr && resolved_identifier_query_node->isCTE())
                                || (resolved_identifier_union_node != nullptr && resolved_identifier_union_node->isCTE());
                    if (is_cte)
                        cte_copy_to_original_map.emplace(resolved_identifier.get(), table_identifier_resolve_result.resolved_identifier);

                    if (table_expression_modifiers.has_value())
                    {
                        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                            "Table expression modifiers {} are not supported for subquery {}",
                            table_expression_modifiers->formatForErrorMessage(),
                            resolved_identifier->formatASTForErrorMessage());
                    }
                }
                else if (auto * resolved_identifier_table_node = resolved_identifier->as<TableNode>())
                {
                    if (table_expression_modifiers.has_value())
                        resolved_identifier_table_node->setTableExpressionModifiers(*table_expression_modifiers);
                }
                else if (auto * resolved_identifier_table_function_node = resolved_identifier->as<TableFunctionNode>())
                {
                    if (table_expression_modifiers.has_value())
                        resolved_identifier_table_function_node->setTableExpressionModifiers(*table_expression_modifiers);
                }
                else
                {
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Identifier in JOIN TREE '{}' resolved into unexpected table expression. In scope {}",
                        from_table_identifier.getIdentifier().getFullName(),
                        scope.scope_node->formatASTForErrorMessage());
                }

                auto current_join_tree_node_alias = current_join_tree_node->getAlias();
                resolved_identifier->setAlias(current_join_tree_node_alias);
                current_join_tree_node = resolved_identifier;

                if (is_single_table_expression && !table_expression_modifiers.has_value())
                    if (auto table_node = std::dynamic_pointer_cast<TableNode>(resolved_identifier))
                        replaceTableStorageForParallelReplicasReadIfNeeded(table_node, scope);

                scope.table_expressions_in_resolve_process.insert(current_join_tree_node.get());
                break;
            }
            case QueryTreeNodeType::QUERY:
            {
                scope.table_expressions_in_resolve_process.insert(current_join_tree_node.get());
                break;
            }
            case QueryTreeNodeType::UNION:
            {
                scope.table_expressions_in_resolve_process.insert(current_join_tree_node.get());
                break;
            }
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                scope.table_expressions_in_resolve_process.insert(current_join_tree_node.get());
                break;
            }
            case QueryTreeNodeType::TABLE:
            {
                scope.table_expressions_in_resolve_process.insert(current_join_tree_node.get());
                break;
            }
            case QueryTreeNodeType::ARRAY_JOIN:
            {
                auto & array_join = current_join_tree_node->as<ArrayJoinNode &>();
                join_tree_node_ptrs_to_process_queue.push_back({&array_join.getTableExpressionNode(), is_single_table_expression});
                scope.table_expressions_in_resolve_process.insert(current_join_tree_node.get());
                break;
            }
            case QueryTreeNodeType::CROSS_JOIN:
            {
                auto & join = current_join_tree_node->as<CrossJoinNode &>();
                for (auto & expr : join.getTableExpressions())
                    join_tree_node_ptrs_to_process_queue.push_back({&expr, false});

                scope.table_expressions_in_resolve_process.insert(current_join_tree_node.get());
                scope.joins_count += join.getTableExpressions().size() - 1;
                break;
            }
            case QueryTreeNodeType::JOIN:
            {
                auto & join = current_join_tree_node->as<JoinNode &>();
                join_tree_node_ptrs_to_process_queue.push_back({&join.getLeftTableExpressionNode(), false});
                join_tree_node_ptrs_to_process_queue.push_back({&join.getRightTableExpressionNode(), false});
                scope.table_expressions_in_resolve_process.insert(current_join_tree_node.get());
                ++scope.joins_count;
                if (join.isUsingJoinExpression())
                    ++scope.using_joins_count;
                break;
            }
            default:
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Query FROM section expected table, table function, query, UNION, ARRAY JOIN or JOIN. Actual: {} {}. In scope {}",
                    current_join_tree_node->getNodeTypeName(),
                    current_join_tree_node->formatASTForErrorMessage(),
                    scope.scope_node->formatASTForErrorMessage());
            }
        }
    }
}

/// Initialize table expression data for table expression node
void QueryAnalyzer::initializeTableExpressionData(const TableExpressionNodePtr & table_expression_node, IdentifierResolveScope & scope)
{
    auto * table_node = table_expression_node->as<TableNode>();
    auto * query_node = table_expression_node->as<QueryNode>();
    auto * union_node = table_expression_node->as<UnionNode>();
    auto * table_function_node = table_expression_node->as<TableFunctionNode>();

    if (!table_node && !table_function_node && !query_node && !union_node)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
        "Unexpected table expression. Expected table, table function, query or union node. Actual: {}. In scope {}",
        table_expression_node->formatASTForErrorMessage(),
        scope.scope_node->formatASTForErrorMessage());

    auto table_expression_data_it = scope.table_expression_node_to_data.find(table_expression_node);
    if (table_expression_data_it != scope.table_expression_node_to_data.end())
        return;

    AnalysisTableExpressionData table_expression_data;
    table_expression_data.lower_case_column_keys = scope.isCaseInsensitiveSyntaxEnabled();

    if (table_node)
    {
        if (!table_node->getTemporaryTableName().empty())
        {
            table_expression_data.table_name = table_node->getTemporaryTableName();
            table_expression_data.table_expression_name = table_node->getTemporaryTableName();
        }
        else
        {
            const auto & table_storage_id = table_node->getStorageID();
            table_expression_data.database_name = table_storage_id.database_name;
            table_expression_data.table_name = table_storage_id.table_name;
            table_expression_data.table_expression_name = table_storage_id.getFullNameNotQuoted();
        }

        table_expression_data.table_expression_description = "table";
    }
    else if (query_node || union_node)
    {
        table_expression_data.table_name = query_node ? query_node->getCTEName() : union_node->getCTEName();
        table_expression_data.table_expression_description = "subquery";

        /** An inlined view keeps the name it had as a table expression, so that references qualified by
          * the view name, with or without the database name, resolve the way they do without inlining -
          * where a table name qualifies references even when the table expression also has an alias.
          * Example: `SELECT default.v.b FROM t JOIN default.v USING (k)`.
          */
        if (const auto * inlined_view_name = getInlinedViewName(table_expression_node.get()))
        {
            table_expression_data.database_name = inlined_view_name->database_name;
            table_expression_data.table_name = inlined_view_name->table_name;
            table_expression_data.table_expression_name = inlined_view_name->getFullNameNotQuoted();
        }
    }
    else if (table_function_node)
    {
        table_expression_data.table_expression_description = "table_function";

        /// A parameterized view has a name of its own, expose it exactly like a `TableNode` does.
        if (table_function_node->isParameterizedView())
        {
            const auto & table_storage_id = table_function_node->getStorageID();
            table_expression_data.database_name = table_storage_id.database_name;
            table_expression_data.table_name = table_storage_id.table_name;
            table_expression_data.table_expression_name = table_storage_id.getFullNameNotQuoted();
        }
    }

    if (table_expression_node->hasAlias())
        table_expression_data.table_expression_name = table_expression_node->getAlias();

    /// Identifiers are lower-cased, so the names they are compared with are too.
    if (table_expression_data.lower_case_column_keys)
    {
        toLowerASCII(table_expression_data.database_name);
        toLowerASCII(table_expression_data.table_name);
        toLowerASCII(table_expression_data.table_expression_name);
    }

    StorageSnapshotPtr storage_snapshot;
    if (table_node || table_function_node)
    {
        storage_snapshot = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();

        auto get_column_options = GetColumnsOptions(GetColumnsOptions::All).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);
        if (storage_snapshot->storage.supportsSubcolumns())
        {
            get_column_options.withSubcolumns();
            table_expression_data.supports_subcolumns = true;
        }

        auto column_names_and_types = storage_snapshot->getColumns(get_column_options);
        table_expression_data.column_names_and_types = NamesAndTypes(column_names_and_types.begin(), column_names_and_types.end());

        /// Eager: only the cheap things we need for membership / first-part checks.
        /// Building `ColumnNode`s for every regular table column is deferred to the
        /// populator installed via `setColumnNodeMapPopulator` below and runs only if some
        /// identifier resolution actually requires the map. Wide tables with no referenced columns
        /// (for example `SELECT count() FROM t`) skip ~100 `ColumnNode` allocations.
        const auto & columns_description = storage_snapshot->metadata->getColumns();
        for (const auto & column_name_and_type : table_expression_data.column_names_and_types)
            for (const auto & subcolumn : columns_description.getSubcolumns(column_name_and_type.name))
                table_expression_data.subcolumn_names.insert(subcolumn.name);
    }
    else if (query_node || union_node)
    {
        table_expression_data.column_names_and_types = query_node ? query_node->getProjectionColumns() : union_node->computeProjectionColumns();
        validateStreamColumnNamesOfSubquery(table_expression_node, table_expression_data.column_names_and_types);

        /// Subquery / union projection lists are typically small; populate eagerly so the
        /// lazy populator is never installed. Emplacing the optional marks the map populated.
        auto & node_map = table_expression_data.emplaceColumnNodeMap();
        node_map.reserve(table_expression_data.column_names_and_types.size());
        for (const auto & column_name_and_type : table_expression_data.column_names_and_types)
            table_expression_data.addColumnNode(node_map, std::make_shared<ColumnNode>(column_name_and_type, table_expression_node));
    }

    /// `column_names` and `column_identifier_first_parts` are populated lazily by
    /// `ensureColumnMembershipSetsArePopulated()`; they're only consulted when a
    /// query references columns from this table (skipped for `SELECT count() FROM t`).

    if (auto * scope_query_node = scope.scope_node->as<QueryNode>())
    {
        auto left_table_expression = extractLeftTableExpression(scope_query_node->getJoinTreeNodeTyped());
        if (table_expression_node.get() == left_table_expression.get() && scope.joins_count == 1
            && scope.context->getSettingsRef()[Setting::single_join_prefer_left_table])
            table_expression_data.should_qualify_columns = false;
    }

    auto [data_it, inserted] = scope.table_expression_node_to_data.emplace(table_expression_node, std::move(table_expression_data));
    if (!inserted)
        return;

    /// For the table / table-function path, install a populator that materialises
    /// the column-node map on first use, and a resolver of ALIAS column expressions,
    /// which is called for each ALIAS column only if the query uses it.
    /// They capture the in-map `data` (its address is stable across
    /// `unordered_map` rehashes) and a kept-alive `storage_snapshot`.
    if (table_node || table_function_node)
    {
        auto & data = data_it->second;
        auto populator = [&data, table_expression_node, captured_storage_snapshot = storage_snapshot]
            (const AnalysisTableExpressionData & map_owner, ColumnNameToColumnNodeMap & node_map)
        {
            const auto & columns_description = captured_storage_snapshot->metadata->getColumns();

            std::vector<std::string> alias_columns;

            /** For ALIAS columns in table we must additionally analyze ALIAS expressions.
              * Example: CREATE TABLE test_table (id UInt64, alias_value_1 ALIAS id + 5);
              *
              * Here we only collect the ALIAS columns, and their expressions are built and resolved
              * by the resolver below when the column is requested.
              */
            node_map.reserve(data.column_names_and_types.size());
            for (const auto & column_name_and_type : data.column_names_and_types)
            {
                const auto & column_default = columns_description.getDefault(column_name_and_type.name);
                if (column_default && column_default->kind == ColumnDefaultKind::Alias)
                    alias_columns.push_back(column_name_and_type.name);

                map_owner.addColumnNode(node_map, std::make_shared<ColumnNode>(column_name_and_type, table_expression_node));
            }

            return alias_columns;
        };

        /** An ALIAS column can reference other ALIAS columns.
          * Example: CREATE TABLE test_table (id UInt64, alias_value_1 ALIAS id + alias_value_2, alias_value_2 ALIAS id + 5) ENGINE=TinyLog;
          *
          * During resolve of alias_value_1, alias_value_2 column will be resolved.
          */
        auto alias_column_resolver = [this, &data, &scope, captured_storage_snapshot = std::move(storage_snapshot)](const ColumnNodePtr & alias_column_to_resolve)
        {
            const auto & column_default = captured_storage_snapshot->metadata->getColumns().getDefault(alias_column_to_resolve->getColumnName());
            if (!column_default || column_default->kind != ColumnDefaultKind::Alias)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} is not an ALIAS column", alias_column_to_resolve->getColumnName());

            data.alias_columns_in_resolution.push_back(alias_column_to_resolve->getColumnName());
            bool alias_column_resolved = false;
            SCOPE_EXIT({
                data.alias_columns_in_resolution.pop_back();
                if (!alias_column_resolved)
                    alias_column_to_resolve->setExpression(nullptr);
            });

            alias_column_to_resolve->setExpression(buildQueryTree(column_default->expression, scope.context));

            auto [scope_it, scope_inserted] = node_to_scope_map.try_emplace(alias_column_to_resolve, alias_column_to_resolve, &scope /*parent_scope*/);
            /// The scope exists only if an earlier resolution of this column threw, and holds the state of that attempt.
            if (!scope_inserted)
                scope_it->second = IdentifierResolveScope(alias_column_to_resolve, &scope /*parent_scope*/);
            IdentifierResolveScope & alias_column_resolve_scope = scope_it->second;
            alias_column_resolve_scope.table_expression_data_for_alias_resolution = &data;
            alias_column_resolve_scope.global_with_aliases = {};
            /// `ALIAS` expressions are stored SQL: read table names in them as written.
            alias_column_resolve_scope.allow_compound_table_identifier_qualification = false;

            /// Initialize aliases in alias column scope
            QueryExpressionsAliasVisitor visitor(alias_column_resolve_scope.aliases, alias_column_resolve_scope.context);
            visitor.visit(alias_column_to_resolve->getExpression());

            resolveExpressionNode(alias_column_resolve_scope.scope_node,
                alias_column_resolve_scope,
                false /*allow_lambda_expression*/,
                false /*allow_table_expression*/);
            auto & resolved_expression = alias_column_to_resolve->getExpression();
            if (resolved_expression->getResultType()->getName() != alias_column_to_resolve->getResultType()->getName())
                resolved_expression = buildCastFunction(resolved_expression, alias_column_to_resolve->getResultType(), scope.context, true);
            alias_column_resolved = true;
        };

        data.setColumnNodeMapPopulator(std::move(populator), std::move(alias_column_resolver));
    }
}

static bool findIdentifier(const FunctionNode & function)
{
    for (const auto & argument : function.getArguments())
    {
        if (argument->as<IdentifierNode>())
            return true;
        if (const auto * f = argument->as<FunctionNode>(); f && findIdentifier(*f))
            return true;
    }
    return false;
}

/// Resolve table function node in scope
/** Resolve the first argument of a special wrapper argument of a table function (for example, `body` of `url`)
  * in the enclosing scope, keeping the wrapper itself unresolved. A subquery is resolved as a table expression,
  * so it is not evaluated as a scalar. After resolution, references to `WITH` aliases and CTEs are replaced by
  * their definitions, so the argument is self-contained. A resolved subquery is handed over to the table function,
  * which plans it later directly, see `ITableFunction::setResolvedSubqueryOfWrapper`.
  */
void QueryAnalyzer::resolveFirstArgumentOfTableFunctionWrapper(FunctionNode & wrapper_function, ITableFunction & table_function, IdentifierResolveScope & scope)
{
    const auto & table_function_name = table_function.getName();
    auto & argument = wrapper_function.getArguments().getNodes().front();
    const auto argument_node_type = argument->getNodeType();
    const bool is_subquery = argument_node_type == QueryTreeNodeType::QUERY || argument_node_type == QueryTreeNodeType::UNION;

    /// The argument is resolved as a separate expression, so the diagnostics of the analyzer print it (e.g. the scope
    /// of an unknown identifier) without the enclosing wrapper, and the masking of secret arguments of the table function
    /// does not apply to them. The argument may contain secrets (e.g. the request body of `url`), so hide the message,
    /// keeping the error code.
    try
    {
        resolveExpressionNode(argument, scope, false /*allow_lambda_expression*/, is_subquery /*allow_table_expression*/);
    }
    catch (const Exception & e)
    {
        throw Exception(e.code(),
            "Cannot analyze the first argument of `{}` in table function {}. The error message is hidden, because the argument "
            "may contain secrets. Run the expression separately to see the error",
            wrapper_function.getFunctionName(), table_function_name);
    }

    if (is_subquery)
    {
        bool is_correlated = argument_node_type == QueryTreeNodeType::QUERY
            ? argument->as<QueryNode &>().isCorrelated()
            : argument->as<UnionNode &>().isCorrelated();
        if (is_correlated)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The subquery in the argument `{}` of table function {} cannot reference columns of the enclosing query",
                wrapper_function.getFunctionName(), table_function_name);

        /// The subquery is executed later, as a standalone pipeline. A `MATERIALIZED` CTE is materialized by the gate
        /// that the planner of the enclosing query adds for the CTEs it sees, but the traversals of the enclosing query
        /// do not descend into the unresolved wrapper, and a CTE shared with the enclosing query cannot be materialized
        /// separately for the subquery either.
        traverseQueryTree(argument, Everything{}, [&](const QueryTreeNodePtr & node)
        {
            if (const auto * table_node = node->as<TableNode>(); table_node && table_node->getMaterializedCTE())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "`MATERIALIZED` CTEs are not supported in the subquery in the argument `{}` of table function {}",
                    wrapper_function.getFunctionName(), table_function_name);
        });

        table_function.setResolvedSubqueryOfWrapper(wrapper_function.getFunctionName(), argument);
        return;
    }

    /// Do not print the argument: it may contain secrets (e.g. the request body of `url` is masked in logs).
    if (argument->getNodeType() != QueryTreeNodeType::CONSTANT)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The first argument of `{}` in table function {} must be a constant expression or a subquery",
            wrapper_function.getFunctionName(), table_function_name);
}

void QueryAnalyzer::resolveTableFunction(QueryTreeNodePtr & table_function_node,
    IdentifierResolveScope & scope,
    QueryExpressionsAliasVisitor & expressions_visitor,
    bool nested_table_function)
{
    auto & table_function_node_typed = table_function_node->as<TableFunctionNode &>();

    if (!nested_table_function)
        expressions_visitor.visit(table_function_node_typed.getArgumentsNode());

    const auto & table_function_name = table_function_node_typed.getTableFunctionName();

    /// The `eval` table function executes its argument at analysis time and generates a new query.
    /// Inside arguments of other table functions (e.g. `remote('host', eval(...))`) the argument
    /// would have to be resolved on the initiator while the wrapper is resolved on the remote
    /// server, which requires special handling, so it is disallowed for simplicity.
    if (nested_table_function && table_function_name == "eval")
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Table function `eval` cannot be used as an argument of another table function");

    auto & scope_context = scope.context;

    /// Always use getQueryContext() for table function result caching (shared across all subqueries).
    /// The execution context is used for the actual table function execution and its settings
    /// are incorporated into the cache key (so identical settings still reuse the cache,
    /// while different settings get separate entries).
    /// The same execution context is used to infer the structure of a parameterized view, because the view
    /// is read with the settings of its scope.
    /// If a parent *subquery* has per-subquery SETTINGS, use the nearest query scope's
    /// context (which has accumulated settings applied). We only consider subqueries
    /// (not the outermost query) because the outermost query's SETTINGS are already on
    /// the query context, and switching to the QueryNode's own context copy could change
    /// non-settings state (e.g. isDistributed) and break table function execution
    /// (for example, causing s3 to create a remote StorageObjectStorageCluster).
    /// A subquery customizes its settings context when it has either `SETTINGS x = value` changes or
    /// `SETTINGS x = DEFAULT` resets. Both are persisted on the `QueryNode`, so the context follows the
    /// query tree through cloning and conversion back to AST for distributed execution.
    /// A subquery customizes its settings when it is a `QueryNode` with its own `SETTINGS` clause, or a
    /// `UnionNode` with a query-level `SETTINGS` clause of the union. In the latter case every arm was
    /// built from the union's context, so the nearest query scope below it already carries the settings.
    /// An operand of a set operation is not a subquery, but it customizes its settings as well when it has
    /// a `SETTINGS` clause of its own: `SELECT ... UNION ALL (SELECT ... FROM view(...) SETTINGS x = 1)`.
    /// The clause of the parenthesized operand applies only to it (see `ParserUnionQueryElement`), so it is
    /// not on the query context even when the set operation is the outermost query. The only clause an operand
    /// shares with the set operation is the trailing clause of the last operand, which `QueryTreeBuilder`
    /// appends to the clauses of the set operation, so that one is a suffix of them.
    auto has_own_settings = [](const auto & node, const UnionNode & parent_union)
    {
        auto is_suffix = [](const auto & suffix, const auto & whole)
        {
            return suffix.size() <= whole.size() && std::equal(suffix.begin(), suffix.end(), whole.end() - suffix.size());
        };

        const auto & operands = parent_union.getQueries().getNodes();
        bool is_last_operand = !operands.empty() && operands.back().get() == &node;
        return !(is_last_operand
            && is_suffix(node.getSettingsChanges(), parent_union.getSettingsChanges())
            && is_suffix(node.getDefaultSettings(), parent_union.getDefaultSettings())
            && is_suffix(node.getQueryParameters(), parent_union.getQueryParameters()));
    };

    auto scope_customizes_settings = [&](const IdentifierResolveScope & scope_to_check) -> bool
    {
        const auto * parent_union = scope_to_check.parent_scope && scope_to_check.parent_scope->scope_node
            ? scope_to_check.parent_scope->scope_node->as<UnionNode>()
            : nullptr;
        if (const auto * query_node = scope_to_check.scope_node->as<QueryNode>())
            return query_node->hasSettingsChanges()
                && (query_node->isSubquery() || (parent_union && has_own_settings(*query_node, *parent_union)));
        if (const auto * union_node = scope_to_check.scope_node->as<UnionNode>())
            return union_node->hasSettingsChanges()
                && (union_node->isSubquery() || (parent_union && has_own_settings(*union_node, *parent_union)));
        return false;
    };

    ContextPtr execution_context = scope_context->getQueryContext();
    {
        const IdentifierResolveScope * scope_to_check = &scope;
        while (scope_to_check != nullptr)
        {
            if (scope_customizes_settings(*scope_to_check))
            {
                auto * nearest_query_scope = scope.getNearestQueryScope();
                if (nearest_query_scope)
                    execution_context = nearest_query_scope->scope_node->as<QueryNode &>().getMutableContext();
                break;
            }
            scope_to_check = scope_to_check->parent_scope;
        }
    }

    /// A stored body (the setting is off) resolves the tables of its table functions, including a `view(...)` subquery,
    /// as written too, but the table function is resolved with the query context, which may still have the setting on.
    if (!scope_context->getSettingsRef()[Setting::enable_case_insensitive_syntax]
        && execution_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
    {
        auto read_as_written_context = Context::createCopy(execution_context);
        read_as_written_context->setSetting("enable_case_insensitive_syntax", false);
        execution_context = std::move(read_as_written_context);
    }

    TableFunctionPtr table_function_ptr = TableFunctionFactory::instance().tryGet(table_function_name, scope_context);
    if (!table_function_ptr)
    {
        auto [database_name, table_name] = extractDatabaseAndTableNameForParameterizedView(
            table_function_name, table_function_node_typed.isCompoundName(), scope_context);

        /// Collect parameterized view arguments
        NameToNameMap view_params;
        for (const auto & argument : table_function_node_typed.getArguments())
        {
            if (auto * arg_func = argument->as<FunctionNode>())
            {
                if (arg_func->getFunctionName() != "equals")
                    continue;

                auto nodes = arg_func->getArguments().getNodes();
                if (nodes.size() != 2)
                    continue;

                if (auto * identifier_node = nodes[0]->as<IdentifierNode>())
                {
                    bool previous_parameterized_view_arguments_in_resolve_process = parameterized_view_arguments_in_resolve_process;
                    parameterized_view_arguments_in_resolve_process = true;
                    SCOPE_EXIT({ parameterized_view_arguments_in_resolve_process = previous_parameterized_view_arguments_in_resolve_process; });

                    resolveExpressionNode(nodes[1], scope, /* allow_lambda_expression */false, /* allow_table_function */false);
                    if (auto * constant = nodes[1]->as<ConstantNode>())
                    {
                        /// Serialize the constant with its own data type, straight from its column, to match the
                        /// deserialization in `ReplaceQueryParameterVisitor`. Same as `analyzeFunctionParamValues`
                        /// does for the other entrypoints of a parameterized view (`DESCRIBE`, `EXPLAIN SYNTAX`).
                        WriteBufferFromOwnString buf;
                        constant->getResultType()->getDefaultSerialization()->serializeTextEscaped(
                            constant->getColumn()->getDataColumn(), 0, buf, {});
                        view_params[identifier_node->getIdentifier().getFullName()] = buf.str();
                    }
                }
            }
        }

        auto parameterized_view_storage = execution_context->buildParameterizedViewStorage(
            database_name,
            table_name,
            view_params);

        /// Gate first (no catalog work when off), then fall back to a view found only ignoring case, but only in a known database so an unknown name stays `UNKNOWN_FUNCTION`.
        if (!parameterized_view_storage && scope.isCaseInsensitiveSyntaxEnabled()
            && (!table_function_node_typed.isCompoundName()
                || DatabaseCatalog::instance().isDatabaseExist(database_name)
                || !DatabaseCatalog::instance().getDatabaseNamesCaseInsensitive(database_name).empty()))
        {
            auto view_identifier = table_function_node_typed.isCompoundName()
                ? Identifier(std::vector<std::string>{database_name, table_name})
                : Identifier(std::vector<std::string>{table_function_name});

            if (auto view_node = IdentifierResolver::tryResolveTableIdentifier(view_identifier, scope_context, false, true))
            {
                auto view_id = view_node->getStorageID();
                parameterized_view_storage = execution_context->buildParameterizedViewStorage(view_id.database_name, view_id.table_name, view_params);
            }
        }

        if (parameterized_view_storage)
        {
            VectorWithMemoryTracking<size_t> skip_analysis_arguments_indexes(table_function_node_typed.getArguments().getNodes().size());
            iota(skip_analysis_arguments_indexes.data(), skip_analysis_arguments_indexes.size(), size_t{0});
            table_function_node_typed.resolve({}, parameterized_view_storage, scope_context, std::move(skip_analysis_arguments_indexes));
            IdentifierResolver::checkAccessToTableMetadata(
                table_function_node_typed.getStorage(), table_function_node_typed.getStorageID(),
                table_function_node_typed.getStorageSnapshot(), scope_context);
            return;
        }

        auto hints = TableFunctionFactory::instance().getHints(table_function_name);
        if (!hints.empty())
            throw Exception(ErrorCodes::UNKNOWN_FUNCTION,
                "Unknown table function {}. Maybe you meant: {}",
                table_function_name,
                DB::toString(hints));
        throw Exception(ErrorCodes::UNKNOWN_FUNCTION, "Unknown table function {}", table_function_name);
    }

    /// The key of a `key = value` argument does not resolve, so the argument stays unresolved, or a table function skips
    /// its analysis: fold a constant value as positional arguments are, otherwise other servers re-evaluate it in their own context.
    auto fold_key_value_argument = [&](QueryTreeNodePtr & table_function_argument)
    {
        auto * key_value_argument = table_function_argument->as<FunctionNode>();
        if (!positional_arguments_already_resolved && key_value_argument && key_value_argument->getFunctionName() == "equals")
        {
            auto & key_and_value = key_value_argument->getArguments().getNodes();
            const auto * value_function = key_and_value.size() == 2 && key_and_value[0]->as<IdentifierNode>()
                ? key_and_value[1]->as<FunctionNode>() : nullptr;

            auto refers_to_scope = [](const QueryTreeNodePtr & root)
            {
                std::vector<const IQueryTreeNode *> nodes_to_process{root.get()};
                while (!nodes_to_process.empty())
                {
                    const auto * node = nodes_to_process.back();
                    nodes_to_process.pop_back();
                    auto node_type = node->getNodeType();
                    if (node_type == QueryTreeNodeType::IDENTIFIER || node_type == QueryTreeNodeType::MATCHER
                        || node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION
                        || node_type == QueryTreeNodeType::LAMBDA)
                        return true;
                    for (const auto & child : node->getChildren())
                    {
                        if (child)
                            nodes_to_process.push_back(child.get());
                    }
                }
                return false;
            };

            if (value_function && !TableFunctionFactory::instance().isTableFunctionName(value_function->getFunctionName())
                && !refers_to_scope(key_and_value[1]))
            {
                auto value = key_and_value[1]->clone();
                resolveExpressionNode(value, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/, false /*ignore_alias*/, false /*allow_niladic_functions*/);
                if (const auto * constant = value->as<ConstantNode>())
                {
                    /// Other servers parse the printed value and `IN` set names hash the tree, so build it the same way.
                    auto value_text = std::make_shared<ConstantNode>(constant->getColumn(), constant->getResultType())
                                          ->toAST()->formatWithSecretsOneLine();
                    ParserExpression value_parser;
                    auto printed_value = buildQueryTree(
                        parseQuery(value_parser, value_text, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS),
                        scope.context);

                    /// Keep the value as written if it prints as another constant, e.g. an aggregate state prints as a `String`.
                    auto printed_constant = printed_value->clone();
                    resolveExpressionNode(printed_constant, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/, false /*ignore_alias*/, false /*allow_niladic_functions*/);
                    const auto * reparsed = printed_constant->as<ConstantNode>();
                    if (reparsed && reparsed->getResultType()->equals(*constant->getResultType())
                        && reparsed->getValue() == constant->getValue())
                        key_and_value[1] = std::move(printed_value);
                }
            }
        }
    };

    QueryTreeNodes result_table_function_arguments;

    auto skip_analysis_arguments_indexes = table_function_ptr->skipAnalysisForArguments(table_function_node, scope_context);

    bool previous_table_function_arguments_in_resolve_process = table_function_arguments_in_resolve_process;
    table_function_arguments_in_resolve_process = true;
    SCOPE_EXIT({ table_function_arguments_in_resolve_process = previous_table_function_arguments_in_resolve_process; });


    auto & table_function_arguments = table_function_node_typed.getArguments().getNodes();
    size_t table_function_arguments_size = table_function_arguments.size();

    for (size_t table_function_argument_index = 0; table_function_argument_index < table_function_arguments_size; ++table_function_argument_index)
    {
        auto & table_function_argument = table_function_arguments[table_function_argument_index];

        auto skip_argument_index_it = std::find(skip_analysis_arguments_indexes.begin(),
            skip_analysis_arguments_indexes.end(),
            table_function_argument_index);
        if (skip_argument_index_it != skip_analysis_arguments_indexes.end())
        {
            auto * wrapper_function = table_function_argument->as<FunctionNode>();
            if (wrapper_function && table_function_ptr->isWrapperWithResolvedFirstArgument(wrapper_function->getFunctionName())
                && !wrapper_function->getArguments().getNodes().empty())
            {
                resolveFirstArgumentOfTableFunctionWrapper(*wrapper_function, *table_function_ptr, scope);
            }
            else
            {
                try
                {
                    fold_key_value_argument(table_function_argument);
                }
                catch (const Exception & exception)
                {
                    if (exception.code() != ErrorCodes::UNKNOWN_IDENTIFIER)
                        throw;
                }
            }

            result_table_function_arguments.push_back(table_function_argument);
            continue;
        }

        if (auto * identifier_node = table_function_argument->as<IdentifierNode>())
        {
            auto unresolved_identifier = identifier_node->getIdentifier();
            auto identifier_resolve_result = tryResolveIdentifier({unresolved_identifier, IdentifierLookupContext::EXPRESSION}, scope, { .allow_to_resolve_niladic_functions = false });
            auto resolved_identifier = std::move(identifier_resolve_result.resolved_identifier);

            if (resolved_identifier && resolved_identifier->getNodeType() == QueryTreeNodeType::CONSTANT)
                result_table_function_arguments.push_back(std::move(resolved_identifier));
            else
                result_table_function_arguments.push_back(table_function_argument);

            continue;
        }
        /// Argument is already a resolved TableFunctionNode (e.g. when the parent table function node
        /// is re-analyzed in a synthetic subquery created by `analyzer_compatibility_join_using_top_level_identifier`).
        if (table_function_argument->as<TableFunctionNode>())
        {
            /// An argument already marked unresolved must stay marked: `resolve` below overwrites the whole
            /// index set, and traversal helpers rely on it to not descend into a not-fully-resolved subtree.
            const auto & previous_unresolved_indexes = table_function_node_typed.getUnresolvedArgumentIndexes();
            if (std::find(previous_unresolved_indexes.begin(), previous_unresolved_indexes.end(), table_function_argument_index)
                != previous_unresolved_indexes.end())
                skip_analysis_arguments_indexes.push_back(table_function_argument_index);

            result_table_function_arguments.push_back(table_function_argument);
            continue;
        }

        if (auto * table_function_argument_function = table_function_argument->as<FunctionNode>())
        {
            const auto & table_function_argument_function_name = table_function_argument_function->getFunctionName();
            if (TableFunctionFactory::instance().isTableFunctionName(table_function_argument_function_name))
            {
                auto table_function_node_to_resolve_typed = std::make_shared<TableFunctionNode>(table_function_argument_function_name);
                table_function_node_to_resolve_typed->getArgumentsNode() = table_function_argument_function->getArgumentsNode();

                QueryTreeNodePtr table_function_node_to_resolve = std::move(table_function_node_to_resolve_typed);
                if (table_function_argument_function_name == "view"
                    || (table_function_argument_function_name == "merge"
                        && (table_function_name == "remote" || table_function_name == "remoteSecure"
                            || table_function_name == "cluster" || table_function_name == "clusterAllReplicas")))
                {
                    /// The `view` table function contains a subquery that may reference tables
                    /// not available on the initiator.
                    /// The `merge` table function inside remote/cluster should not be resolved
                    /// on the initiator, because it pattern-matches tables that may only exist
                    /// on the remote server.
                    /// For example: SELECT count() FROM remote('host', merge(currentDatabase(), '^test'))
                    skip_analysis_arguments_indexes.push_back(table_function_argument_index);
                }
                else
                {
                    resolveTableFunction(table_function_node_to_resolve, scope, expressions_visitor, true /*nested_table_function*/);
                }

                result_table_function_arguments.push_back(std::move(table_function_node_to_resolve));
                continue;
            }
        }

        /** If the argument is already a TableFunctionNode (e.g. from a previous resolution of this
          * table function node, which can happen when the same node is reused in a synthetic subquery
          * such as during USING resolution with analyzer_compatibility_join_using_top_level_identifier),
          * just pass it through without trying to resolve it as an expression.
          */
        if (table_function_argument->getNodeType() == QueryTreeNodeType::TABLE_FUNCTION)
        {
            result_table_function_arguments.push_back(table_function_argument);
            continue;
        }

        /** Table functions arguments can contain expressions with invalid identifiers.
          * We cannot skip analysis for such arguments, because some table functions cannot provide
          * information if analysis for argument should be skipped until other arguments will be resolved.
          *
          * Example: SELECT key from remote('127.0.0.{1,2}', view(select number AS key from numbers(2)), cityHash64(key));
          * Example: SELECT id from remote('127.0.0.{1,2}', 'default', 'test_table', cityHash64(id));
          */
        try
        {
            fold_key_value_argument(table_function_argument);
            resolveExpressionNode(table_function_argument, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/, false /*ignore_alias*/, false /*allow_niladic_functions*/);
        }
        catch (const Exception & exception)
        {
            if (exception.code() == ErrorCodes::UNKNOWN_IDENTIFIER)
            {
                /** If resolution failed, the argument's subexpressions (e.g. scalar subqueries)
                  * may be in an unresolved state. Mark the argument as unresolved so that
                  * query tree passes (via traverseQueryTree) do not traverse into it and
                  * encounter unresolved nodes like IDENTIFIER in join trees.
                  *
                  * Example: SELECT * FROM remote('localhost', view(SELECT 2 AS x), concat(x, (SELECT 1)))
                  * Here concat(x, (SELECT 1)) fails on 'x', but the inner (SELECT 1) subquery
                  * may not have been resolved yet, leaving its join tree as IdentifierNode("system.one").
                  */
                skip_analysis_arguments_indexes.push_back(table_function_argument_index);
                result_table_function_arguments.push_back(table_function_argument);
                continue;
            }

            throw;
        }

        if (auto * expression_list = table_function_argument->as<ListNode>())
        {
            if (expression_list->getNodes().empty())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Table function {} argument at position {} resolved to an empty expression list (parsed as: {})",
                    table_function_name,
                    table_function_argument_index + 1,
                    table_function_argument->formatASTForErrorMessage());

            for (auto & expression_list_node : expression_list->getNodes())
                result_table_function_arguments.push_back(expression_list_node);
        }
        else
        {
            result_table_function_arguments.push_back(table_function_argument);
        }
    }

    table_function_node_typed.getArguments().getNodes() = std::move(result_table_function_arguments);

    auto table_function_ast = table_function_node_typed.toAST();
    table_function_ptr->parseArguments(table_function_ast, scope_context);

    uint64_t use_structure_from_insertion_table_in_table_functions
        = scope_context->getSettingsRef()[Setting::use_structure_from_insertion_table_in_table_functions];
    if (!nested_table_function && !scope.subquery_depth && use_structure_from_insertion_table_in_table_functions && scope_context->hasInsertionTableColumnsDescription()
        && table_function_ptr->needStructureHint()
        && scope.scope_node->getNodeType() == QueryTreeNodeType::QUERY)
    {
        const auto & insert_columns = *scope_context->getInsertionTableColumnsDescription();
        const auto & insert_column_names = scope_context->hasInsertionTableColumnNames() ? *scope_context->getInsertionTableColumnNames() : insert_columns.getOrdinary().getNames();
        DB::ColumnsDescription structure_hint;
        NameToNameSetMap insertion_columns_by_hint_column;

        bool use_columns_from_insert_query = true;

        /// Insert table matches columns against SELECT expression by position, so we want to map
        /// insert table columns to table function columns through names from SELECT expression.

        auto insert_column_name_it = insert_column_names.begin();
        auto insert_column_names_end = insert_column_names.end();  /// end iterator of the range covered by possible asterisk
        auto virtual_column_names = table_function_ptr->getVirtualsToCheckBeforeUsingStructureHint();
        bool asterisk = false;
        const auto & expression_list = scope.scope_node->as<QueryNode &>().getProjection();
        auto expression = expression_list.begin();

        /// We want to go through SELECT expression list and correspond each expression to column in insert table
        /// which type will be used as a hint for the file structure inference.
        for (; expression != expression_list.end() && insert_column_name_it != insert_column_names_end; ++expression)
        {
            if (auto * identifier_node = (*expression)->as<IdentifierNode>())
            {

                if (!virtual_column_names.contains(identifier_node->getIdentifier().getFullName()))
                {
                    if (asterisk)
                    {
                        if (use_structure_from_insertion_table_in_table_functions == 1)
                            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Asterisk cannot be mixed with column list in INSERT SELECT query.");

                        use_columns_from_insert_query = false;
                        break;
                    }

                    ColumnDescription column = insert_columns.get(*insert_column_name_it);
                    column.name = identifier_node->getIdentifier().getFullName();
                    /// Change ephemeral columns to default columns.
                    column.default_desc.kind = ColumnDefaultKind::Default;

                    /** The same column of the table function can be selected more than once,
                      * as in `INSERT INTO t (x, y) SELECT c, c FROM file(...)`.
                      * A source column has a single type, so the hint is usable only if all the
                      * insert table columns that it is mapped to agree on the type.
                      */
                    insertion_columns_by_hint_column[column.name].insert(*insert_column_name_it);
                    if (const auto * already_hinted = structure_hint.tryGet(column.name))
                    {
                        if (!already_hinted->type->equals(*column.type))
                        {
                            if (use_structure_from_insertion_table_in_table_functions == 1)
                                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                                    "Column {} is selected more than once in INSERT SELECT query, "
                                    "but the corresponding columns of the insert table have different types: {} and {}.",
                                    backQuote(column.name), already_hinted->type->getName(), column.type->getName());

                            use_columns_from_insert_query = false;
                            break;
                        }
                    }
                    else
                        structure_hint.add(std::move(column));
                }

                /// Once we hit asterisk we want to find end of the range covered by asterisk
                /// contributing every further SELECT expression to the tail of insert structure
                if (asterisk)
                    --insert_column_names_end;
                else
                    ++insert_column_name_it;
            }
            else if (auto * matcher_node = (*expression)->as<MatcherNode>(); matcher_node && matcher_node->getMatcherType() == MatcherNodeType::ASTERISK)
            {
                if (asterisk)
                {
                    if (use_structure_from_insertion_table_in_table_functions == 1)
                        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Only one asterisk can be used in INSERT SELECT query.");

                    use_columns_from_insert_query = false;
                    break;
                }
                if (!structure_hint.empty())
                {
                    if (use_structure_from_insertion_table_in_table_functions == 1)
                        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Asterisk cannot be mixed with column list in INSERT SELECT query.");

                    use_columns_from_insert_query = false;
                    break;
                }

                asterisk = true;
            }
            else if (auto * function = (*expression)->as<FunctionNode>())
            {
                if (use_structure_from_insertion_table_in_table_functions == 2 && findIdentifier(*function))
                {
                    use_columns_from_insert_query = false;
                    break;
                }

                /// Once we hit asterisk we want to find end of the range covered by asterisk
                /// contributing every further SELECT expression to the tail of insert structure
                if (asterisk)
                    --insert_column_names_end;
                else
                    ++insert_column_name_it;
            }
            else
            {
                /// Once we hit asterisk we want to find end of the range covered by asterisk
                /// contributing every further SELECT expression to the tail of insert structure
                if (asterisk)
                    --insert_column_names_end;
                else
                    ++insert_column_name_it;
            }
        }

        if (use_structure_from_insertion_table_in_table_functions == 2 && !asterisk)
        {
            /// For input function we should check if input format supports reading subset of columns.
            if (table_function_ptr->getName() == "input")
                use_columns_from_insert_query = FormatFactory::instance().checkIfFormatSupportsSubsetOfColumns(scope.context->getInsertFormat(), scope.context);
            else
                use_columns_from_insert_query = table_function_ptr->supportsReadingSubsetOfColumns(scope.context);
        }

        if (use_columns_from_insert_query)
        {
            if (expression == expression_list.end())
            {
                /// Append tail of insert structure to the hint
                if (asterisk)
                {
                    for (; insert_column_name_it != insert_column_names_end; ++insert_column_name_it)
                    {
                        ColumnDescription column = insert_columns.get(*insert_column_name_it);
                        /// Change ephemeral columns to default columns.
                        column.default_desc.kind = ColumnDefaultKind::Default;
                        insertion_columns_by_hint_column[column.name].insert(column.name);
                        structure_hint.add(std::move(column));
                    }
                }

                if (!structure_hint.empty())
                {
                    removeMisboundDefaultsFromStructureHint(structure_hint, insertion_columns_by_hint_column, insert_columns);
                    table_function_ptr->setStructureHint(structure_hint);
                }
            }
            else if (use_structure_from_insertion_table_in_table_functions == 1)
                throw Exception(ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH, "Number of columns in insert table less than required by SELECT expression.");
        }
    }


    /// The `parallel_replicas_for_cluster_engines` setting may have been disabled on
    /// a query node's local context (in resolveQuery, when cluster alternatives are
    /// not applicable). We must propagate this override to the execution context.
    /// We cannot set it on the shared query context because that would be a data race
    /// when multiple views are processed in parallel from the same INSERT.
    /// Walk up all ancestor query scopes because the decision may have been made by
    /// an outer query (e.g. when a table function is inside a subquery in a JOIN).
    if (execution_context->getSettingsRef()[Setting::parallel_replicas_for_cluster_engines] && isClusterVariantDisabledForQuery(scope))
    {
        auto overridden_context = Context::createCopy(execution_context);
        overridden_context->setSetting("parallel_replicas_for_cluster_engines", false);
        execution_context = overridden_context;
    }
    auto table_function_storage = scope_context->getQueryContext()->executeTableFunction(table_function_ast, table_function_ptr, execution_context);

    /// `merge` with one argument or with a database that evaluates to '' reads the current database, which the servers this query
    /// is sent to do not share, so the database it resolved replaces any database argument except a `REGEXP`, which is not analyzed.
    /// A secondary query is left as sent: its `IN` set names are hashed from the query tree and must match the sender's.
    if (const auto * merge_storage = typeid_cast<const StorageMerge *>(table_function_storage.get());
        merge_storage && scope_context->getClientInfo().query_kind != ClientInfo::QueryKind::SECONDARY_QUERY)
    {
        auto & argument_nodes = table_function_node_typed.getArguments().getNodes();
        auto database_node = std::make_shared<ConstantNode>(merge_storage->getSourceDatabaseNameOrRegexp());
        if (argument_nodes.size() == 1)
            argument_nodes.insert(argument_nodes.begin(), std::move(database_node));
        else if (!std::ranges::contains(skip_analysis_arguments_indexes, 0))
            argument_nodes[0] = std::move(database_node);
    }

    table_function_node_typed.resolve(std::move(table_function_ptr), std::move(table_function_storage), scope_context, std::move(skip_analysis_arguments_indexes));
}

/// Resolve array join node in scope
void QueryAnalyzer::resolveArrayJoin(QueryTreeNodePtr & array_join_node, IdentifierResolveScope & scope, QueryExpressionsAliasVisitor & expressions_visitor)
{
    auto & array_join_node_typed = array_join_node->as<ArrayJoinNode &>();
    resolveQueryJoinTreeNode(array_join_node_typed.getTableExpressionNode(), scope, expressions_visitor);

    std::unordered_set<String> array_join_column_names;

    /// Wrap array join expressions into column nodes, where array join expression is inner expression

    auto & array_join_nodes = array_join_node_typed.getJoinExpressions().getNodes();
    size_t array_join_nodes_size = array_join_nodes.size();

    if (array_join_nodes_size == 0)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "ARRAY JOIN requires at least single expression");

    /// Register expression aliases in the scope
    for (const auto & elem : array_join_nodes)
    {
        for (auto & child : elem->getChildren())
        {
            if (child)
                expressions_visitor.visit(child);
        }
    }

    std::vector<QueryTreeNodePtr> array_join_column_expressions;
    array_join_column_expressions.reserve(array_join_nodes_size);

    /// ARRAY JOIN expressions read the columns of their own input, even if that input is on the hidden side of
    /// an enclosing SEMI/ANTI JOIN, so treat them as an ON expression of this node (see `SemiAntiJoinSideChecker`).
    const auto * previous_resolving_join_on_expression = scope.resolving_join_on_expression;
    scope.resolving_join_on_expression = array_join_node.get();
    SCOPE_EXIT(scope.resolving_join_on_expression = previous_resolving_join_on_expression);

    for (auto & array_join_expression : array_join_nodes)
    {
        auto array_join_expression_alias = array_join_expression->getAlias();

        std::string identifier_full_name;

        if (auto * identifier_node = array_join_expression->as<IdentifierNode>())
            identifier_full_name = identifier_node->getIdentifier().getFullName();

        resolveExpressionNode(array_join_expression, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

        /// If the identifier resolved to a same-named column of a table that participates
        /// in the ARRAY JOIN's input join tree (e.g. an `ALIAS` column shadowing a Nested
        /// prefix like `loc` vs `loc.x`/`loc.y`) and the resulting type is not Array/Map,
        /// retry by expanding the identifier as a Nested prefix over the per-field columns
        /// of that same source table. This restores the legacy analyzer's behavior for
        /// `ARRAY JOIN <nested_prefix>` when an `ALIAS` column occupies the same name.
        if (auto * resolved_column_node = array_join_expression->as<ColumnNode>())
        {
            auto current_result_type = resolved_column_node->getResultType();
            if (current_result_type && !isArray(current_result_type) && !isMap(current_result_type))
            {
                auto column_source = resolved_column_node->getColumnSourceOrNull();
                if (column_source && column_source->getNodeType() == QueryTreeNodeType::TABLE)
                {
                    auto data_it = scope.table_expression_node_to_data.find(column_source);
                    if (data_it != scope.table_expression_node_to_data.end())
                    {
                        Identifier column_identifier(resolved_column_node->getColumnName());
                        if (auto nested_function_node = IdentifierResolver::tryResolveIdentifierAsNestedPrefix(
                                column_identifier, data_it->second, scope.context))
                        {
                            /// The regular identifier-resolver path would call
                            /// `convertJoinedColumnTypeToNullIfNeeded` on the `nested(...)`
                            /// produced from storage. We don't replicate that here because
                            /// the join-side nullability transform is a no-op for the
                            /// per-field columns of a Nested prefix: a Nested prefix only
                            /// matches when every per-field column is `Array(...)`, and
                            /// `Nullable(Array(...))` is not allowed, so
                            /// `canBecomeNullable` returns false and the conversion exits
                            /// at its `need_nullable` check.
                            array_join_expression = std::move(nested_function_node);
                        }
                    }
                }
            }
        }

        auto process_array_join_expression = [&](const QueryTreeNodePtr & expression)
        {
            auto result_type = expression->getResultType();
            bool is_array_type = isArray(result_type);
            bool is_map_type = isMap(result_type);

            if (!is_array_type && !is_map_type)
                throw Exception(ErrorCodes::TYPE_MISMATCH,
                    "{} requires expression {} with Array or Map type. Actual: {}. In scope {}",
                    array_join_node_typed.formatASTForErrorMessage(),
                    expression->formatASTForErrorMessage(),
                    result_type->getName(),
                    scope.scope_node->formatASTForErrorMessage());

            if (is_map_type)
                result_type = assert_cast<const DataTypeMap &>(*result_type).getNestedType();

            result_type = assert_cast<const DataTypeArray &>(*result_type).getNestedType();

            String array_join_column_name;

            if (!array_join_expression_alias.empty())
            {
                array_join_column_name = array_join_expression_alias;
            }
            else if (auto * array_join_expression_inner_column = array_join_expression->as<ColumnNode>())
            {
                array_join_column_name = array_join_expression_inner_column->getColumnName();
            }
            else if (!identifier_full_name.empty())
            {
                array_join_column_name = identifier_full_name;
            }
            else
            {
                array_join_column_name = "__array_join_expression_" + std::to_string(array_join_expressions_counter);
                ++array_join_expressions_counter;
            }

            if (array_join_column_names.contains(array_join_column_name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "{} multiple columns with name {}. In scope {}",
                    array_join_node_typed.formatASTForErrorMessage(),
                    array_join_column_name,
                    scope.scope_node->formatASTForErrorMessage());
            array_join_column_names.emplace(array_join_column_name);

            NameAndTypePair array_join_column(array_join_column_name, result_type);
            auto array_join_column_node = std::make_shared<ColumnNode>(std::move(array_join_column), expression, static_pointer_cast<ITableExpressionNode>(array_join_node));
            array_join_column_node->setAlias(array_join_expression_alias);
            array_join_column_expressions.push_back(std::move(array_join_column_node));
        };

        // Support ARRAY JOIN COLUMNS(...). COLUMNS transformer is resolved to list of columns.
        if (auto * columns_list = array_join_expression->as<ListNode>())
        {
            for (auto & array_join_subexpression : columns_list->getNodes())
                process_array_join_expression(array_join_subexpression);
        }
        else
        {
            process_array_join_expression(array_join_expression);
        }
    }

    if (array_join_column_expressions.empty())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "ARRAY JOIN requires at least one expression after resolving COLUMNS");

    array_join_nodes = std::move(array_join_column_expressions);
}

QueryTreeNodePtr QueryAnalyzer::findCTEDefinitionInScopes(const std::string & cte_name, IdentifierResolveScope & scope) const
{
    for (auto * current_scope = &scope; current_scope; current_scope = current_scope->parent_scope)
    {
        auto it = current_scope->cte_name_to_query_node.find(cte_name);
        if (it == current_scope->cte_name_to_query_node.end())
            continue;

        for (auto node_it = it->second.rbegin(); node_it != it->second.rend(); ++node_it)
            if (!ctes_in_resolve_process.contains(*node_it))
                return *node_it;
    }

    return {};
}

void QueryAnalyzer::checkDuplicateTableNamesOrAliasForPasteJoin(const JoinNode & join_node, IdentifierResolveScope & scope) const
{
    Names column_names;
    if (!scope.context->getSettingsRef()[Setting::joined_subquery_requires_alias])
        return;

    if (join_node.getKind() != JoinKind::Paste)
        return;

    /// An inlined view is a table by name and takes no part in this check, as it does not without inlining.
    /// A CTE is named as well: its name qualifies its columns just like an alias.
    auto as_unnamed_subquery = [&](const QueryTreeNodePtr & table_expression_node) -> QueryNode *
    {
        if (getInlinedViewName(table_expression_node.get()))
            return nullptr;
        auto * query_node = table_expression_node->as<QueryNode>();
        if (query_node && !query_node->getCTEName().empty())
            return nullptr;
        return query_node;
    };

    auto * left_node = as_unnamed_subquery(join_node.getLeftTableExpressionNode());
    auto * right_node = as_unnamed_subquery(join_node.getRightTableExpressionNode());

    if (!left_node && !right_node)
        return;

    if (left_node)
        for (const auto & name_and_type : left_node->getProjectionColumns())
            column_names.push_back(name_and_type.name);
    if (right_node)
        for (const auto & name_and_type : right_node->getProjectionColumns())
            column_names.push_back(name_and_type.name);

    if (column_names.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Names of projection columns cannot be empty");

    std::sort(column_names.begin(), column_names.end());
    for (size_t i = 0; i < column_names.size() - 1; i++) // Check if there is no any duplicates because it will lead to broken result
        if (column_names[i] == column_names[i+1])
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Name of columns and aliases should be unique for this query (you can add/change aliases to avoid duplication) "
                            "While processing '{}'", join_node.formatASTForErrorMessage());
}

/// Resolve join node in scope
void QueryAnalyzer::resolveCrossJoin(QueryTreeNodePtr & cross_join_node, IdentifierResolveScope & scope, QueryExpressionsAliasVisitor & expressions_visitor)
{
    auto & cross_join_node_typed = cross_join_node->as<CrossJoinNode &>();
    auto & expressions = cross_join_node_typed.getTableExpressions();

    for (auto & expr : expressions)
        resolveQueryJoinTreeNode(expr, scope, expressions_visitor);
}

static bool getColumnsFromTableExpression(
    const QueryTreeNodePtr & root_table_expression,
    NameSet & existing_columns,
    GetColumnsOptions::Kind kind,
    VirtualsKind virtuals_kind = VirtualsKind::None)
{
    std::stack<const IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push(root_table_expression.get());

    while (!nodes_to_process.empty())
    {
        const auto * table_expression = nodes_to_process.top();
        nodes_to_process.pop();

        switch (table_expression->getNodeType())
        {
            case QueryTreeNodeType::TABLE:
            {
                const auto * table_node = table_expression->as<TableNode>();
                chassert(table_node);

                auto get_column_options = GetColumnsOptions(kind)
                                              .withSubcolumns()
                                              .withVirtuals(virtuals_kind, VirtualsMaterializationPlace::All);
                for (const auto & column : table_node->getStorageSnapshot()->getColumns(get_column_options))
                    existing_columns.insert(column.name);

                break;
            }
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                const auto * table_function_node = table_expression->as<TableFunctionNode>();
                chassert(table_function_node);

                auto get_column_options = GetColumnsOptions(kind)
                                              .withSubcolumns()
                                              .withVirtuals(virtuals_kind, VirtualsMaterializationPlace::All);
                for (const auto & column : table_function_node->getStorageSnapshot()->getColumns(get_column_options))
                    existing_columns.insert(column.name);

                break;
            }
            case QueryTreeNodeType::QUERY:
            {
                const auto * query_node = table_expression->as<QueryNode>();
                chassert(query_node);

                for (const auto & column : query_node->getProjectionColumns())
                    existing_columns.insert(column.name);

                break;
            }
            case QueryTreeNodeType::UNION:
            {
                const auto * union_node = table_expression->as<UnionNode>();
                chassert(union_node);

                for (const auto & column : union_node->computeProjectionColumns())
                    existing_columns.insert(column.name);
                break;
            }
            case QueryTreeNodeType::JOIN:
            {
                const auto * join_node = table_expression->as<JoinNode>();
                chassert(join_node);

                nodes_to_process.push(join_node->getLeftTableExpressionNode().get());
                nodes_to_process.push(join_node->getRightTableExpressionNode().get());
                break;
            }
            case QueryTreeNodeType::CROSS_JOIN:
            {
                const auto * cross_join_node = table_expression->as<CrossJoinNode>();
                chassert(cross_join_node);
                for (const auto & table_expr : cross_join_node->getTableExpressions())
                    nodes_to_process.push(table_expr.get());
                break;
            }
            default:
            {
                return false;
            }
        }
    }
    return true;
}

/// `ColumnsDescription::get` returns `ALIAS` columns after all physical ones, so censusing `kind`
/// directly is not in schema order. `All` is in schema order: census it and keep what `kind` admits.
/// The order comes from the metadata, because `StorageSnapshot::getColumns` excludes `EPHEMERAL` columns,
/// and without them `All` is not in schema order either.
static void appendColumnNamesInSchemaOrder(
    const StorageSnapshotPtr & storage_snapshot, GetColumnsOptions::Kind kind, Names & result_columns)
{
    NameSet admitted;
    for (const auto & column : storage_snapshot->getColumns(GetColumnsOptions(kind).withSubcolumns()))
        admitted.insert(column.name);

    for (const auto & column : storage_snapshot->metadata->getColumns().get(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns()))
        if (admitted.contains(column.name))
            result_columns.push_back(column.name);
}

/// Get ordered column names from a table expression, preserving left-to-right order.
/// Returns false if the table expression type is not supported.
static bool getOrderedColumnsFromTableExpression(
    const QueryTreeNodePtr & root_table_expression, Names & result_columns, GetColumnsOptions::Kind kind)
{
    std::vector<const IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(root_table_expression.get());

    while (!nodes_to_process.empty())
    {
        const auto * table_expression = nodes_to_process.back();
        nodes_to_process.pop_back();

        switch (table_expression->getNodeType())
        {
            case QueryTreeNodeType::TABLE:
            {
                const auto * table_node = table_expression->as<TableNode>();
                chassert(table_node);
                appendColumnNamesInSchemaOrder(table_node->getStorageSnapshot(), kind, result_columns);
                break;
            }
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                const auto * table_function_node = table_expression->as<TableFunctionNode>();
                chassert(table_function_node);
                appendColumnNamesInSchemaOrder(table_function_node->getStorageSnapshot(), kind, result_columns);
                break;
            }
            case QueryTreeNodeType::QUERY:
            {
                const auto * query_node = table_expression->as<QueryNode>();
                chassert(query_node);
                for (const auto & column : query_node->getProjectionColumns())
                    result_columns.push_back(column.name);
                break;
            }
            case QueryTreeNodeType::UNION:
            {
                const auto * union_node = table_expression->as<UnionNode>();
                chassert(union_node);
                for (const auto & column : union_node->computeProjectionColumns())
                    result_columns.push_back(column.name);
                break;
            }
            case QueryTreeNodeType::JOIN:
            {
                const auto * join_node = table_expression->as<JoinNode>();
                chassert(join_node);
                nodes_to_process.push_back(join_node->getRightTableExpressionNode().get());
                nodes_to_process.push_back(join_node->getLeftTableExpressionNode().get());
                break;
            }
            case QueryTreeNodeType::CROSS_JOIN:
            {
                const auto * cross_join_node = table_expression->as<CrossJoinNode>();
                chassert(cross_join_node);
                const auto & exprs = cross_join_node->getTableExpressions();
                for (auto it = exprs.rbegin(); it != exprs.rend(); ++it)
                    nodes_to_process.push_back(it->get());
                break;
            }
            default:
            {
                return false;
            }
        }
    }
    return true;
}

/// Resolve join node in scope
void QueryAnalyzer::resolveJoin(QueryTreeNodePtr & join_node, IdentifierResolveScope & scope, QueryExpressionsAliasVisitor & expressions_visitor)
{
    checkStackSize();

    auto & join_node_typed = join_node->as<JoinNode &>();

    resolveQueryJoinTreeNode(join_node_typed.getLeftTableExpressionNode(), scope, expressions_visitor);
    resolveQueryJoinTreeNode(join_node_typed.getRightTableExpressionNode(), scope, expressions_visitor);

    if (isCorrelatedQueryOrUnionNode(join_node_typed.getLeftTableExpressionNode()))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Correlated subqueries are not supported in the left side of JOINs, but found in expression: {}",
            join_node_typed.getLeftTableExpressionNode()->formatASTForErrorMessage());

    /// Check the experimental setting for any LATERAL JOIN, regardless of whether the subquery is correlated
    if (join_node_typed.isLateral())
    {
        if (!scope.context->getSettingsRef()[Setting::enable_lateral_join])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "LATERAL JOIN is experimental. Set 'enable_lateral_join = 1' to enable it");
    }

    if (isCorrelatedQueryOrUnionNode(join_node_typed.getRightTableExpressionNode()))
    {
        if (!join_node_typed.isLateral())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Correlated subqueries are not supported in JOINs. Use LATERAL JOIN to allow "
                "the right side of a JOIN to reference columns from the left side. "
                "Found in expression: {}",
                join_node_typed.getRightTableExpressionNode()->formatASTForErrorMessage());
    }

    if (!join_node_typed.getLeftTableExpressionNode()->hasAlias() && !join_node_typed.getRightTableExpressionNode()->hasAlias())
        checkDuplicateTableNamesOrAliasForPasteJoin(join_node_typed, scope);

    if (join_node_typed.isNaturalJoin())
    {
        /// Synthesize a USING expression from the intersection of left and right column names.
        Names left_cols;
        NameSet right_cols;

        /// A join key must be readable, so `EPHEMERAL` columns are not `NATURAL JOIN` keys.
        if (!getOrderedColumnsFromTableExpression(
                join_node_typed.getLeftTableExpressionNode(), left_cols, GetColumnsOptions::AllPhysicalAndAliases))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "NATURAL JOIN: cannot determine columns of left table expression in {}",
                join_node_typed.formatASTForErrorMessage());

        if (!getColumnsFromTableExpression(
                join_node_typed.getRightTableExpressionNode(), right_cols, GetColumnsOptions::AllPhysicalAndAliases))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "NATURAL JOIN: cannot determine columns of right table expression in {}",
                join_node_typed.formatASTForErrorMessage());

        QueryTreeNodes using_nodes;
        NameSet seen;
        for (const auto & col_name : left_cols)
        {
            /// Skip sub-columns (e.g. name.size) — NATURAL JOIN only matches top-level columns.
            if (col_name.contains('.'))
                continue;

            if (right_cols.contains(col_name) && !seen.contains(col_name))
            {
                seen.insert(col_name);
                using_nodes.push_back(std::make_shared<IdentifierNode>(Identifier(col_name)));
            }
        }

        if (using_nodes.empty())
        {
            /// No common columns — degrade to CROSS JOIN (standard SQL behavior).
            join_node_typed.setKind(JoinKind::Cross);
            join_node_typed.setNatural(false);
            return;
        }

        join_node_typed.getJoinExpression() = std::make_shared<ListNode>(std::move(using_nodes));
        join_node_typed.setUsingJoinExpression();

        /// initializeQueryJoinTreeNode counts USING joins before this NATURAL -> USING conversion,
        /// when the join still has no USING expression. Count it here so the qualified-matcher guard
        /// in updateMatchedColumnsFromJoinUsing sees the synthesized key and corrects the matched type.
        ++scope.using_joins_count;
    }

    if (join_node_typed.isOnJoinExpression())
    {
        expressions_visitor.visit(join_node_typed.getJoinExpression());
        auto join_expression = join_node_typed.getJoinExpression();

        /// Set pointer to current JOIN node to allow access to both sides in its ON expression
        const auto * previous_resolving_join_on_expression = scope.resolving_join_on_expression;
        scope.resolving_join_on_expression = join_node.get();
        SCOPE_EXIT(scope.resolving_join_on_expression = previous_resolving_join_on_expression);
        resolveExpressionNode(join_expression, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

        join_node_typed.getJoinExpression() = std::move(join_expression);
    }
    else if (join_node_typed.isUsingJoinExpression())
    {
        auto & join_using_list = join_node_typed.getJoinExpression()->as<ListNode &>();
        std::unordered_set<std::string> join_using_identifiers;

        /// Set below when the identifier matched an alias other than a top-level projection alias
        /// (in WITH, nested in a SELECT-list expression, or in another clause); reset per identifier.
        bool non_top_level_alias_matched = false;

        /// Find a node aliased as the USING identifier: top-level projection aliases first (pick-first, kept for compatibility),
        /// then any other alias of the query.
        auto find_aliased_node_in_query = [&scope, &non_top_level_alias_matched](const QueryNode * query_node_,
                                              const String & identifier_full_name_) -> QueryTreeNodePtr
        {
            for (const auto & projection_node : query_node_->getProjection().getNodes())
            {
                if (projection_node->hasAlias() && identifier_full_name_ == projection_node->getAlias())
                    return projection_node;
            }

            /// The scope holds an unresolved clone of every aliased expression of the query, including the WITH section,
            /// which is removed from the query node before the join tree is resolved. Identifiers are resolved through
            /// fresh clones of these entries (see tryResolveIdentifierFromAliases), so they stay unresolved here.
            /// A lambda alias must not become a USING column.
            const auto & aliases = scope.aliases;
            auto it = aliases.alias_name_to_expression_node.find(identifier_full_name_);
            if (it == aliases.alias_name_to_expression_node.end())
                return nullptr;

            /// Do not pick an arbitrary expression among duplicated aliases, unless all of them are the same expression.
            for (const auto & duplicated_node : aliases.nodes_with_duplicated_aliases)
            {
                if (duplicated_node->hasAlias() && duplicated_node->getAlias() == identifier_full_name_ && !duplicated_node->isEqual(*it->second))
                    return nullptr;
            }

            non_top_level_alias_matched = true;
            return it->second;
        };

        /** While resolving JOIN USING identifier, try to resolve identifier from parent subquery projection.
          * Example: SELECT a + 1 AS b FROM (SELECT 1 AS a) t1 JOIN (SELECT 2 AS b) USING b
          * In this case `b` is not in the left table expression, but it is in the parent subquery projection.
          */
        auto try_resolve_identifier_from_query_projection = [this, &find_aliased_node_in_query](
                                                                   const String & identifier_full_name_,
                                                                   const TableExpressionNodePtr & left_table_expression,
                                                                   const IdentifierResolveScope & scope_) -> QueryTreeNodePtr
        {
            const QueryNode * query_node = scope_.scope_node ? scope_.scope_node->as<QueryNode>() : nullptr;
            if (!query_node)
                return nullptr;

            auto matched_node = find_aliased_node_in_query(query_node, identifier_full_name_);
            if (!matched_node)
                return nullptr;

            /// The query node only scopes the resolution: identifier lookups and matchers inside the expression reach the left
            /// side through its join tree, and it names the scope in error messages.
            auto left_subquery = std::make_shared<QueryNode>(query_node->getMutableContext());
            left_subquery->getProjection().getNodes().push_back(matched_node->clone());
            auto subquery_join_tree = left_table_expression;
            if (subquery_join_tree->getNodeType() == QueryTreeNodeType::ARRAY_JOIN)
                subquery_join_tree = subquery_join_tree->as<ArrayJoinNode &>().getTableExpressionNodeTyped();
            left_subquery->getJoinTreeNode() = subquery_join_tree;

            IdentifierResolveScope & left_subquery_scope = createIdentifierResolveScope(left_subquery, nullptr /*parent_scope*/);
            /// We are using alias column mechanism for USING column from projection.
            /// It will be calculated right after reading, so column will be not nullable there, and a column of a USING key
            /// inside the left side keeps the type it is read with rather than the key's supertype, the same way as in PREWHERE.
            left_subquery_scope.join_use_nulls = false;
            left_subquery_scope.allow_resolve_from_using = false;

            /// The left side is already resolved (a USING list inside it holds columns, not identifiers), so it must not be
            /// resolved again; the scope takes over what resolveQuery builds for a join tree: the table expression data of
            /// the leaves, their aliases (a qualified matcher such as `t1.*` finds its table only through them) and the
            /// join counters.
            for (const auto & table_expression : extractTableExpressions(subquery_join_tree, true /*add_array_join*/))
            {
                left_subquery_scope.registered_table_expression_nodes.insert(table_expression);
                if (table_expression->hasAlias())
                    left_subquery_scope.aliases.alias_name_to_table_expression_node.emplace(table_expression->getAlias(), table_expression);
                if (table_expression->getNodeType() != QueryTreeNodeType::ARRAY_JOIN)
                    left_subquery_scope.table_expression_node_to_data.emplace(table_expression, scope_.getTableExpressionDataOrThrow(table_expression));
            }

            for (std::vector<const IQueryTreeNode *> join_tree_nodes{subquery_join_tree.get()}; !join_tree_nodes.empty();)
            {
                const auto * join_tree_node = join_tree_nodes.back();
                join_tree_nodes.pop_back();

                if (const auto * join = join_tree_node->as<JoinNode>())
                {
                    ++left_subquery_scope.joins_count;
                    if (join->isUsingJoinExpression())
                        ++left_subquery_scope.using_joins_count;
                    join_tree_nodes.push_back(join->getLeftTableExpressionNode().get());
                    join_tree_nodes.push_back(join->getRightTableExpressionNode().get());
                }
                else if (const auto * cross_join = join_tree_node->as<CrossJoinNode>())
                {
                    left_subquery_scope.joins_count += cross_join->getTableExpressions().size() - 1;
                    for (const auto & cross_join_table_expression : cross_join->getTableExpressions())
                        join_tree_nodes.push_back(cross_join_table_expression.get());
                }
                else if (const auto * array_join = join_tree_node->as<ArrayJoinNode>())
                    join_tree_nodes.push_back(array_join->getTableExpressionNode().get());
            }

            auto & projection_node = left_subquery->getProjection().getNodes().front();
            QueryExpressionsAliasVisitor alias_visitor(left_subquery_scope.aliases, left_subquery_scope.context);
            alias_visitor.visit(projection_node);
            resolveExpressionNode(projection_node, left_subquery_scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

            /// A matcher resolves into a list of columns.
            if (projection_node->getNodeType() != QueryTreeNodeType::LIST)
            {
                /// Added column should not conflict with existing column names
                /// Virtual columns are resolvable names for this source too, so the new name must avoid them as well
                NameSet existing_columns;
                if (!getColumnsFromTableExpression(
                        left_table_expression, existing_columns, GetColumnsOptions::All, VirtualsKind::All))
                    return nullptr;

                NameAndTypePair column_name_type(identifier_full_name_, projection_node->getResultType());
                while (existing_columns.contains(column_name_type.name))
                    column_name_type.name = "_" + column_name_type.name;

                auto [expression_source, is_single_source] = getExpressionSource(projection_node);
                /// Do not support `SELECT t1.a + t2.a AS id ... USING id`
                if (!is_single_source)
                    return nullptr;

                /// When expression has no table source (e.g. a constant like `concat('_1', 2, 2) AS id`),
                /// and left_table_expression is a JOIN or CROSS_JOIN node, we must not assign the JOIN
                /// as the column source. That would create a ColumnNode with a JOIN/CROSS_JOIN source
                /// and non-ListNode expression, which CollectSourceColumnsVisitor doesn't expect.
                if (!expression_source
                    && (left_table_expression->getNodeType() == QueryTreeNodeType::JOIN
                        || left_table_expression->getNodeType() == QueryTreeNodeType::CROSS_JOIN))
                    return nullptr;

                /// Create ColumnNode with expression from parent projection
                return std::make_shared<ColumnNode>(std::move(column_name_type), projection_node,
                    expression_source ? expression_source : left_table_expression);
            }
            return nullptr;
        };

        /// The old analyzer rewrote a query with several JOINs into nested subqueries, so an inner JOIN never saw an alias
        /// of the query and resolved its key from the left table. Only the outermost JOIN keeps the alias lookup.
        auto is_outermost_join = [&join_node, &scope]() -> bool
        {
            const auto * scope_query_node = scope.scope_node ? scope.scope_node->as<QueryNode>() : nullptr;
            if (!scope_query_node)
                return false;

            IQueryTreeNode * join_tree_root = scope_query_node->getJoinTreeNode().get();
            while (join_tree_root->getNodeType() == QueryTreeNodeType::ARRAY_JOIN)
                join_tree_root = join_tree_root->as<ArrayJoinNode &>().getTableExpressionNode().get();
            return join_tree_root == join_node.get();
        };

        for (auto & join_using_node : join_using_list.getNodes())
        {
            non_top_level_alias_matched = false;

            auto * identifier_node = join_using_node->as<IdentifierNode>();
            if (!identifier_node)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "{} USING clause expected identifier. Actual: {}",
                    join_node_typed.formatASTForErrorMessage(),
                    join_using_node->formatASTForErrorMessage());

            const auto & identifier_full_name = identifier_node->getIdentifier().getFullName();

            if (join_using_identifiers.contains(identifier_full_name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "{} identifier '{}' appears more than once in USING clause",
                    join_node_typed.formatASTForErrorMessage(),
                    identifier_full_name);

            join_using_identifiers.insert(identifier_full_name);

            const auto & settings = scope.context->getSettingsRef();

            QueryTreeNodes result_table_expressions;

            QueryTreeNodePtr result_left_table_expression = nullptr;
            /** With `analyzer_compatibility_join_using_top_level_identifier` alias in projection has higher priority than column from left table.
              * But if aliased expression cannot be resolved from left table, we get UNKNOW_IDENTIFIER error,
              * despite the fact that column from USING could be resolved from left table.
              * It's compatible with a default behavior for old analyzer, which also never used an alias for an inner JOIN.
              */
            if (settings[Setting::analyzer_compatibility_join_using_top_level_identifier] && is_outermost_join())
                result_left_table_expression = try_resolve_identifier_from_query_projection(identifier_full_name, join_node_typed.getLeftTableExpressionNodeTyped(), scope);

            /// Such a USING key cannot ship to a remote server (a remote server re-resolves the key only from a top-level
            /// projection alias), so disable parallel replicas for such a query.
            if (result_left_table_expression && non_top_level_alias_matched)
            {
                /// Independently-planned subqueries (`IN`/`FROM`/`JOIN`-right-side) are planned from their own context copies,
                /// so disable on every `QueryNode`/`UnionNode` on the scope chain that contains this JOIN, not just the root.
                bool disabled_any = false;
                for (const IdentifierResolveScope * chain_scope = &scope; chain_scope; chain_scope = chain_scope->parent_scope)
                {
                    ContextMutablePtr chain_context;
                    if (!chain_scope->scope_node)
                        continue;
                    if (auto * chain_query_node = chain_scope->scope_node->as<QueryNode>())
                        chain_context = chain_query_node->getMutableContext();
                    else if (auto * chain_union_node = chain_scope->scope_node->as<UnionNode>())
                        chain_context = chain_union_node->getMutableContext();
                    else
                        continue; /// expression/lambda scope - skip, keep walking

                    /// Skip secondary (replica-side) queries to not corrupt task-based reading. The `canUseTaskBasedParallelReplicas`
                    /// gate (mirroring the planner's FINAL precedent) acts only when parallel replicas would actually run, leaving
                    /// custom-key modes to ship full SQL and fail loudly. Checked per node: subquery `SETTINGS` produce distinct contexts.
                    if (chain_context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY
                        || !chain_context->canUseTaskBasedParallelReplicas())
                        continue;

                    if (chain_context->getSettingsRef()[Setting::allow_experimental_parallel_reading_from_replicas] >= 2)
                        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "JOIN USING identifier '{}' is resolved from an alias that is not a top-level alias of the SELECT list, "
                            "which is not supported with parallel replicas",
                            identifier_full_name);

                    chain_context->setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
                    disabled_any = true;
                }

                if (disabled_any)
                    LOG_DEBUG(getLogger("QueryAnalyzer"),
                        "JOIN USING identifier '{}' is resolved from an alias that is not a top-level alias of the SELECT list; "
                        "parallel replicas are disabled because the query sent to a remote server would not contain the alias",
                        identifier_full_name);
            }

            if (!result_left_table_expression)
            {
                IdentifierLookup identifier_lookup{identifier_node->getIdentifier(), IdentifierLookupContext::EXPRESSION};
                result_left_table_expression = identifier_resolver.tryResolveIdentifierFromJoinTreeNode(identifier_lookup, join_node_typed.getLeftTableExpressionNodeTyped(), scope).resolved_identifier;
            }

            if (!result_left_table_expression)
            {
                String extra_message;
                const QueryNode * query_node = scope.scope_node ? scope.scope_node->as<QueryNode>() : nullptr;
                if (!settings[Setting::analyzer_compatibility_join_using_top_level_identifier] && query_node && is_outermost_join())
                {
                    if (auto matched_node = find_aliased_node_in_query(query_node, identifier_full_name))
                        extra_message = fmt::format(
                            ", but alias '{}' is defined in the query."
                            " You may try to SET analyzer_compatibility_join_using_top_level_identifier = 1, to allow to use it in USING clause",
                            matched_node->formatASTForErrorMessage());
                }

                throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
                    "{} using identifier '{}' cannot be resolved from left table expression{}. In scope {}",
                    join_node_typed.formatASTForErrorMessage(),
                    identifier_full_name,
                    extra_message,
                    scope.scope_node->formatASTForErrorMessage());
            }

            if (result_left_table_expression->getNodeType() != QueryTreeNodeType::COLUMN)
            {
                if (result_left_table_expression->getNodeType() == QueryTreeNodeType::FUNCTION)
                {
                    const auto & function_node = result_left_table_expression->as<FunctionNode &>();
                    auto is_column_node = [](const auto & argument) { return argument->getNodeType() == QueryTreeNodeType::COLUMN; };
                    if (function_node.getFunctionName() == "firstNonDefault" && std::ranges::all_of(function_node.getArguments().getNodes(), is_column_node))
                    {
                        for (const auto & argument : function_node.getArguments().getNodes())
                        {
                            result_table_expressions.push_back(argument);
                        }
                    }
                }
            }
            else
            {
                result_table_expressions.push_back(result_left_table_expression);
            }

            if (result_table_expressions.empty())
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "{} using identifier '{}' must be resolved into column node from left table expression. In scope {}",
                    join_node_typed.formatASTForErrorMessage(),
                    identifier_full_name,
                    scope.scope_node->formatASTForErrorMessage());


            /// Here we allow syntax 'USING (a AS b)' which means that 'a' is taken from left and 'b' is taken from right.
            /// See 03449_join_using_allow_alias.sql and the comment in JoinNode.cpp
            const auto & right_name = identifier_node->hasAlias() ? identifier_node->getAlias() : identifier_full_name;
            IdentifierLookup identifier_lookup{Identifier(right_name), IdentifierLookupContext::EXPRESSION};
            auto result_right_table_expression = identifier_resolver.tryResolveIdentifierFromJoinTreeNode(identifier_lookup, join_node_typed.getRightTableExpressionNodeTyped(), scope).resolved_identifier;
            if (!result_right_table_expression)
                throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
                    "{} using identifier '{}' cannot be resolved from right table expression. In scope {}",
                    join_node_typed.formatASTForErrorMessage(),
                    right_name,
                    scope.scope_node->formatASTForErrorMessage());

            if (result_right_table_expression->getNodeType() != QueryTreeNodeType::COLUMN)
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "{} using identifier '{}' must be resolved into column node from right table expression. In scope {}",
                    join_node_typed.formatASTForErrorMessage(),
                    right_name,
                    scope.scope_node->formatASTForErrorMessage());

            auto expression_types = DataTypes{result_left_table_expression->getResultType(), result_right_table_expression->getResultType()};
            DataTypePtr common_type = tryGetLeastSupertype(expression_types);

            /** There can be no type that is able to hold all the values of both keys, for example, for `UInt64` and `Int64`.
              * The result of an INNER JOIN contains only the values that both of the keys have in common,
              * and the type of these values is enough. See `JoinCommon::tryGetCommonSubtypeForJoinKeys`.
              * For the other kinds of JOIN the result also contains the unmatched values, which may be out of this range.
              * SEMI JOIN is fine as well: only the matched rows of the preserved side survive, and the result of USING
              * takes the key of the preserved side. ANTI JOIN, on the contrary, keeps exactly the unmatched rows.
              * For ASOF JOIN the last column in the USING list is compared by the order of the values, not by equality,
              * so the fallback does not apply to it; the preceding columns are ordinary equality keys.
              */
            bool is_asof_inequality_key = join_node_typed.getStrictness() == JoinStrictness::Asof
                && join_using_node == join_using_list.getNodes().back();
            bool is_inner_or_semi = join_node_typed.getKind() == JoinKind::Inner
                || join_node_typed.getStrictness() == JoinStrictness::Semi;
            if (!common_type
                && is_inner_or_semi
                && !is_asof_inequality_key)
            {
                /// A conversion of the whole key column into this type runs before the join, so it must
                /// hold every source value: `is_nullable` at the top level, the flag inside a Tuple.
                if (auto subtype = JoinCommon::tryGetCommonSubtypeForJoinKeys(
                        expression_types[0], expression_types[1], /* force_support_conversion= */ true))
                {
                    bool is_nullable = isNullableOrLowCardinalityNullable(expression_types[0]) || isNullableOrLowCardinalityNullable(expression_types[1]);
                    common_type = is_nullable ? makeNullable(subtype) : subtype;
                }
            }

            if (!common_type)
                throw Exception(ErrorCodes::NO_COMMON_TYPE,
                    "{} cannot infer common type for {} and {} in USING for identifier '{}'. In scope {}",
                    join_node_typed.formatASTForErrorMessage(),
                    result_left_table_expression->getResultType()->getName(),
                    result_right_table_expression->getResultType()->getName(),
                    right_name,
                    scope.scope_node->formatASTForErrorMessage());

            result_table_expressions.push_back(result_right_table_expression);

            /// The identifier can be lower-cased: name the key as its left column.
            const auto & left_column_name = result_table_expressions.front()->as<ColumnNode &>().getColumnName();
            const bool is_left_column_name = CaseInsensitiveResolution::getNameKey(left_column_name, scope) == identifier_full_name;
            NameAndTypePair join_using_column(is_left_column_name ? left_column_name : identifier_full_name, common_type);
            ListNodePtr join_using_expression = std::make_shared<ListNode>(result_table_expressions);
            auto join_using_column_node = std::make_shared<ColumnNode>(std::move(join_using_column), std::move(join_using_expression), static_pointer_cast<ITableExpressionNode>(join_node));
            join_using_node = std::move(join_using_column_node);
        }
    }
}

/** Try to expand an ordinary (non-materialized, non-parameterized) VIEW into an inline subquery.
  * This replaces the TableNode wrapping a StorageView with a QueryNode/UnionNode built from the
  * view's inner query AST, making the view transparent to the analyzer and all optimization passes.
  */
void QueryAnalyzer::inlineViewSubqueryIfNeeded(QueryTreeNodePtr & join_tree_node, IdentifierResolveScope & scope)
{
    const auto & settings = scope.context->getSettingsRef();
    /// Parallel replicas get an inlined view as query text: they would read its stored body and its row policy ignoring case.
    if (!settings[Setting::analyzer_inline_views] || settings[Setting::enable_case_insensitive_syntax])
        return;

    auto * table_node = join_tree_node->as<TableNode>();
    if (!table_node)
        return;

    const auto & storage = table_node->getStorage();
    const auto * view = typeid_cast<const StorageView *>(storage.get());
    if (!view || view->isParameterizedView())
        return;

    /// Do not inline views with FINAL/SAMPLE modifiers for now.
    if (table_node->hasTableExpressionModifiers())
        return;

    /// A subquery does not support `PREWHERE`, and the `PREWHERE` of a view is moved to the table of the view by the planner.
    if (const auto * query_node = scope.scope_node->as<QueryNode>(); query_node && query_node->hasPrewhere())
        return;

    /// Get the view's inner query AST.
    const auto & storage_snapshot = table_node->getStorageSnapshot();

    /// An inlined `DEFINER` / `NONE` body could be shipped to parallel replicas, and its own query context would have no owner.
    /// Inlining would also make a sealed view transparent to all optimizations, and only such views can be sealed
    /// (see `StorageView::isSealed`).
    const auto & view_metadata = *storage_snapshot->metadata;
    if (view_metadata.sql_security_type == SQLSecurityType::DEFINER || view_metadata.sql_security_type == SQLSecurityType::NONE)
        return;

    /// Such a body is read without the invoker's filters and custom key, which then apply to the columns of the view.
    if (StorageView::readsTableFunctionWithStoredCredentials(view_metadata))
        return;

    auto storage_id = storage->getStorageID();

    /// Inlining replaces the view's TableNode with the view body, so the SELECT check the planner
    /// performs for a TableNode never runs for the view, and for a SQL SECURITY DEFINER view the
    /// body is subsequently resolved and planned under the definer's identity - meaning the caller
    /// is never checked against the view or against the tables behind it. Only inline when the
    /// caller may already read the whole view, so that inlining cannot change the access decision;
    /// otherwise leave the TableNode in place and let the planner apply its normal column-aware check.
    /// Use getAll() rather than getOrdinary(): a view can expose ALIAS (and MATERIALIZED) columns,
    /// which the planner's per-column SELECT check treats as separate privileges, so they must be
    /// covered here too - otherwise a caller lacking SELECT on an ALIAS column would still inline.
    const auto & columns = storage_snapshot->metadata->getColumns();
    if (!scope.context->getAccess()->isGranted(
            AccessType::SELECT,
            storage_id.getDatabaseName(),
            storage_id.getTableName(),
            columns.getColumnNamesForSelectAccessCheck(columns.getAll().getNames(), scope.context, storage_id)))
        return;

    auto view_context = StorageView::getViewSubqueryContext(scope.context, storage_snapshot);

    /// Check for row policies on the view itself.
    auto row_policy_filter = getEffectiveRowPolicyFilter(*storage, scope.context);
    bool has_row_policy = row_policy_filter != nullptr;

    /// Build the query tree from the view's inner query AST.
    ASTPtr view_ast = storage_snapshot->metadata->getSelectQuery().inner_query->clone();
    /// The query of the `view` table function is query text; the body of a stored view is marked in `view_context`.
    auto view_query_tree = buildQueryTree(view_ast, view_context);
    QueryAnalyzer view_analyzer(this->only_analyze);
    view_analyzer.resolve(view_query_tree, {}, view_context);

    /// Mark the inlined query as a subquery so it is wrapped in parentheses when serialized to AST
    /// (e.g. for sending to parallel replicas). Without this, it produces `FROM SELECT ...` instead
    /// of `FROM (SELECT ...)`.
    if (auto * query_node = view_query_tree->as<QueryNode>())
        query_node->setIsSubquery(true);
    else if (auto * union_node = view_query_tree->as<UnionNode>())
        union_node->setIsSubquery(true);

    /// The VIEW's declared column types may differ from what the inner subquery actually produces
    /// (e.g. the view was created with explicit column types, or implicit conversions apply).
    /// Normally StorageView adds a converting step in the query pipeline. When inlining, we must
    /// reproduce that by wrapping the subquery in SELECT CAST(col, 'ViewType') ... FROM (subquery).
    auto view_columns_list = storage_snapshot->metadata->getColumns().getOrdinary();
    NamesAndTypes view_columns(view_columns_list.begin(), view_columns_list.end());

    NamesAndTypes subquery_columns;
    if (const auto * query_node = view_query_tree->as<QueryNode>())
        subquery_columns = query_node->getProjectionColumns();
    else if (const auto * union_node = view_query_tree->as<UnionNode>())
        subquery_columns = union_node->computeProjectionColumns();

    bool needs_type_conversion = false;
    if (view_columns.size() == subquery_columns.size())
    {
        for (size_t i = 0; i < view_columns.size(); ++i)
        {
            if (!view_columns[i].type->equals(*subquery_columns[i].type))
            {
                needs_type_conversion = true;
                break;
            }
        }
    }

    TableExpressionNodePtr result_node;

    if (needs_type_conversion)
    {
        /// Build a wrapping query: SELECT CAST(col1, 'Type1') AS col1, ... FROM (view_subquery)
        QueryTreeNodes projection_nodes;
        NamesAndTypes projection_columns;
        projection_nodes.reserve(view_columns.size());
        projection_columns.reserve(view_columns.size());

        for (size_t i = 0; i < view_columns.size(); ++i)
        {
            auto column_node = std::make_shared<ColumnNode>(subquery_columns[i], static_pointer_cast<ITableExpressionNode>(view_query_tree));
            QueryTreeNodePtr projection_node;

            if (!view_columns[i].type->equals(*subquery_columns[i].type))
            {
                projection_node = buildCastFunction(column_node, view_columns[i].type, scope.context);
                projection_node->setAlias(view_columns[i].name);
            }
            else
            {
                projection_node = std::move(column_node);
            }

            projection_nodes.push_back(std::move(projection_node));
            projection_columns.push_back(view_columns[i]);
        }

        auto wrapper_context = Context::createCopy(scope.context);
        auto wrapper_query = std::make_shared<QueryNode>(std::move(wrapper_context));
        wrapper_query->getProjection().getNodes() = std::move(projection_nodes);
        wrapper_query->resolveProjectionColumns(std::move(projection_columns));
        wrapper_query->getJoinTreeNode() = view_query_tree;
        wrapper_query->setIsSubquery(true);

        result_node = std::move(wrapper_query);
    }
    else
    {
        result_node = static_pointer_cast<ITableExpressionNode>(std::move(view_query_tree));
    }

    /// If the view has a row policy, wrap result_node with a filter:
    ///   SELECT <cols> FROM (result_node) WHERE <row_policy_filter>
    /// Applied after type conversion so the filter sees view column names and types,
    /// matching the non-inlined path where the Planner applies the filter after `StorageView::read`.
    if (has_row_policy)
    {
        /// Without a type-conversion wrapper, result_node still has the inner query's column names.
        /// The row policy filter references the view's declared column names.
        /// If they don't match, we cannot inline.
        if (!needs_type_conversion)
        {
            if (view_columns.size() != subquery_columns.size())
                return;

            for (size_t i = 0; i < view_columns.size(); ++i)
                if (view_columns[i].name != subquery_columns[i].name)
                    return;
        }

        /// Resolve the row policy filter expression against result_node's columns.
        /// A row policy is a stored definition: read table names in it as written.
        auto filter_node = buildQueryTree(row_policy_filter->expression->clone(), scope.context);
        QueryAnalyzer filter_analyzer(
            this->only_analyze,
            /*positional_arguments_already_resolved_=*/ false,
            replaced_storage,
            view_source_in_subqueries,
            /*allow_compound_table_identifier_qualification_=*/ false);
        filter_analyzer.resolve(filter_node, result_node, scope.context);

        /// Build wrapper: SELECT <cols> FROM (result_node) WHERE <resolved_filter>
        auto result_columns = result_node->as<QueryNode>()
            ? result_node->as<QueryNode>()->getProjectionColumns()
            : result_node->as<UnionNode>()->computeProjectionColumns();

        QueryTreeNodes projection_nodes;
        NamesAndTypes projection_columns;
        projection_nodes.reserve(result_columns.size());
        projection_columns.reserve(result_columns.size());

        for (const auto & col : result_columns)
        {
            projection_nodes.push_back(std::make_shared<ColumnNode>(col, result_node));
            projection_columns.push_back(col);
        }

        auto wrapper_context = Context::createCopy(scope.context);
        auto wrapper_query = std::make_shared<QueryNode>(std::move(wrapper_context));
        wrapper_query->getProjection().getNodes() = std::move(projection_nodes);
        wrapper_query->resolveProjectionColumns(std::move(projection_columns));
        wrapper_query->getJoinTreeNode() = result_node;
        wrapper_query->getWhere() = std::move(filter_node);
        wrapper_query->setIsSubquery(true);

        result_node = std::move(wrapper_query);
    }

    /// Preserve the user-provided alias, if any: the outer query references columns via it.
    result_node->setAlias(table_node->getAlias());

    /// Fix scope tracking: the old TableNode pointer was inserted during initializeQueryJoinTreeNode.
    auto * old_ptr = join_tree_node.get();
    scope.table_expressions_in_resolve_process.erase(old_ptr);

    join_tree_node = std::move(result_node);
    scope.table_expressions_in_resolve_process.insert(join_tree_node.get());

    /** The inlined subquery keeps the view's name as a table expression, see `table_expression_to_inlined_view_name`.
      * In particular, the subquery carries no name of its own, and `joined_subquery_requires_alias` (on by
      * default) rejects a join with an unnamed subquery, so joining a view by its name used to fail with
      * `ALIAS_REQUIRED` under inlining while the same query runs without it.
      */
    table_expression_to_inlined_view_name.emplace(join_tree_node.get(), storage_id);
}

/** Resolve query join tree.
  *
  * Query join tree must be initialized before calling this function.
  */
void QueryAnalyzer::resolveQueryJoinTreeNode(QueryTreeNodePtr & join_tree_node, IdentifierResolveScope & scope, QueryExpressionsAliasVisitor & expressions_visitor)
{
    checkStackSize();

    auto from_node_type = join_tree_node->getNodeType();

    auto try_get_original_cte_node = [this](const QueryTreeNodePtr & node) -> QueryTreeNodePtr
    {
        auto cte_it = cte_copy_to_original_map.find(node.get());
        return cte_it != cte_copy_to_original_map.end() ? cte_it->second : QueryTreeNodePtr{};
    };

    switch (from_node_type)
    {
        case QueryTreeNodeType::QUERY:
            [[fallthrough]];
        case QueryTreeNodeType::UNION:
        {
            QueryTreeNodePtr original_cte_node = try_get_original_cte_node(join_tree_node);

            /// The registration is removed also on exception: a failed speculative resolution under `group_by_use_nulls` is retried later.
            if (original_cte_node)
            {
                ctes_in_resolve_process.insert(original_cte_node);
                cte_definitions_in_resolve_process.insert(original_cte_node.get());
            }
            SCOPE_EXIT({
                if (original_cte_node)
                {
                    ctes_in_resolve_process.erase(original_cte_node);
                    cte_definitions_in_resolve_process.erase(original_cte_node.get());
                }
            });

            resolveExpressionNode(join_tree_node, scope, false /*allow_lambda_expression*/, true /*allow_table_expression*/, true /*ignore_alias=*/);
            break;
        }
        case QueryTreeNodeType::TABLE_FUNCTION:
        {
            resolveTableFunction(join_tree_node, scope, expressions_visitor, false /*nested_table_function*/);
            break;
        }
        case QueryTreeNodeType::TABLE:
        {
            auto * table_node = join_tree_node->as<TableNode>();
            if (table_node->isMaterializedCTE())
            {
                auto materialized_cte_ptr = table_node->getMaterializedCTE();

                /// Prevent recursive CTE references during subquery resolution: inside the body of the CTE its own
                /// name refers to a table of that name, not to the CTE. The body is resolved at every reference
                /// site (each clone gets its own copy), so the CTE is hidden at every site.
                const auto & cte_name = materialized_cte_ptr->cte_name;
                auto cte_definition = findCTEDefinitionInScopes(cte_name, scope);
                if (cte_definition)
                {
                    ctes_in_resolve_process.insert(cte_definition);
                    cte_definitions_in_resolve_process.insert(cte_definition.get());
                }

                SCOPE_EXIT({
                    if (cte_definition)
                    {
                        ctes_in_resolve_process.erase(cte_definition);
                        cte_definitions_in_resolve_process.erase(cte_definition.get());
                    }
                });

                /// Each clone gets a deep-cloned subquery (IQueryTreeNode::clone deep-clones children).
                /// Use materialized_cte->storage (shared across clones) to distinguish first vs subsequent.
                if (!materialized_cte_ptr->isStorageInitialized())
                {
                    auto & subquery = table_node->getMaterializedCTESubquery();

                    IdentifierResolveScope & subquery_scope = createIdentifierResolveScope(subquery, &scope);
                    subquery_scope.subquery_depth = scope.subquery_depth + 1;

                    if (subquery->getNodeType() == QueryTreeNodeType::QUERY)
                        resolveQuery(subquery, subquery_scope);
                    else
                        resolveUnion(subquery, subquery_scope);

                    checkMaterializedCTESubqueryIsNotCorrelated(subquery, cte_name, scope.scope_node);

                    const auto & projection_columns = subquery->as<QueryNode>()
                        ? subquery->as<QueryNode>()->getProjectionColumns()
                        : subquery->as<UnionNode>()->computeProjectionColumns();

                    NamesAndTypesList columns;
                    for (const auto & col : projection_columns)
                        columns.emplace_back(col.name, col.type);

                    auto query_context = scope.context->getQueryContext();
                    auto storage_holder = TemporaryTableHolder(
                        query_context,
                        ColumnsDescription(std::move(columns), false),
                        ConstraintsDescription{},
                        nullptr /*query*/,
                        true /*create_for_global_subquery*/);

                    table_node->finalizeMaterializedCTE(std::move(storage_holder), scope.context);
                }
                else
                {
                    /// Subsequent reference: another clone already resolved and created the storage.
                    /// Resolve this clone's own subquery copy for correct EXPLAIN output,
                    /// then reuse the existing storage.
                    auto & subquery = table_node->getMaterializedCTESubquery();

                    resolveExpressionNode(subquery, scope, false /*allow_lambda_expression*/, true /*allow_table_expression*/, true /*ignore_alias=*/);

                    /// A clone can resolve correlated even when the storage-initializing clone did not
                    /// (identifiers may bind to outer scope here). The first-reference branch above
                    /// already rejects correlation; this branch must do the same.
                    checkMaterializedCTESubqueryIsNotCorrelated(subquery, materialized_cte_ptr->cte_name, scope.scope_node);

                    table_node->updateStorage(materialized_cte_ptr->storage, scope.context);
                    verifyMaterializedCTESubqueryMatchesStorage(
                        subquery,
                        materialized_cte_ptr->storage,
                        scope.context,
                        materialized_cte_ptr->cte_name,
                        scope.scope_node,
                        /*throw_on_mismatch=*/ true);
                }
            }

            inlineViewSubqueryIfNeeded(join_tree_node, scope);
            break;
        }
        case QueryTreeNodeType::ARRAY_JOIN:
        {
            resolveArrayJoin(join_tree_node, scope, expressions_visitor);
            break;
        }
        case QueryTreeNodeType::CROSS_JOIN:
        {
            resolveCrossJoin(join_tree_node, scope, expressions_visitor);
            break;
        }
        case QueryTreeNodeType::JOIN:
        {
            resolveJoin(join_tree_node, scope, expressions_visitor);
            break;
        }
        case QueryTreeNodeType::IDENTIFIER:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Identifiers in FROM section must be already resolved. Node {}, scope {}",
                join_tree_node->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());
        }
        default:
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Query FROM section expected table, table function, query, ARRAY JOIN or JOIN. Actual: {}. In scope {}",
                join_tree_node->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());
        }
    }

    auto join_tree_node_type = join_tree_node->getNodeType();
    if (isTableExpressionNodeType(join_tree_node_type))
    {
        validateTableExpressionModifiers(join_tree_node, scope);
        initializeTableExpressionData(static_pointer_cast<ITableExpressionNode>(join_tree_node), scope);

        auto & query_node = scope.scope_node->as<QueryNode &>();
        auto & mutable_context = query_node.getMutableContext();

        if (!mutable_context->isDistributed())
        {
            bool is_distributed = false;

            /// A replaced table is read like the table itself, so the other sources of the query keep their own cluster read.
            if (auto * table_node = join_tree_node->as<TableNode>())
                is_distributed = table_node->getStorage()->isRemote() && !findReplacedTableStorage(table_node->getStorage());
            else if (auto * table_function_node = join_tree_node->as<TableFunctionNode>())
                is_distributed = table_function_node->getStorage()->isRemote();

            mutable_context->setDistributed(is_distributed);
        }
    }

    auto add_table_expression_alias_into_scope = [&](const QueryTreeNodePtr & table_expression_node)
    {
        const auto & alias_name = table_expression_node->getAlias();
        if (alias_name.empty())
            return;

        auto [it, inserted] = scope.aliases.alias_name_to_table_expression_node.emplace(alias_name, table_expression_node);
        if (!inserted)
        {
            /** An identifier node can get here only from QueryExpressionsAliasVisitor, which speculatively registers
              * aliased identifiers from expression sections (e.g. the projection `number AS x`) as potential transitive
              * table expression aliases. An actual table expression from the FROM section owns the alias in the table
              * expression namespace, so it replaces the speculative entry (example: SELECT number AS x FROM (SELECT 1) AS x).
              * Genuine duplicate aliases between table expressions are rejected earlier by TableExpressionsAliasVisitor.
              */
            if (it->second->getNodeType() == QueryTreeNodeType::IDENTIFIER)
                it->second = table_expression_node;
            else
                throw Exception(ErrorCodes::MULTIPLE_EXPRESSIONS_FOR_ALIAS,
                    "Duplicate aliases {} for table expressions in FROM section are not allowed. Try to register {}. Already registered {}.",
                    alias_name,
                    table_expression_node->formatASTForErrorMessage(),
                    it->second->formatASTForErrorMessage());
        }
    };

    add_table_expression_alias_into_scope(join_tree_node);
    scope.registered_table_expression_nodes.insert(join_tree_node);
    scope.table_expressions_in_resolve_process.erase(join_tree_node.get());
}

namespace
{

/** Mimic the legacy `tryMovePredicatesFromHavingToWhere` rewrite at the QueryTree level.
  * See `moveNonAggregateHavingConjunctsToWhere` for the conjuncts that are moved.
  *
  * Gated behind `analyzer_compatibility_allow_non_aggregate_in_having`.
  */
void tryMoveNonAggregateHavingPredicatesToWhere(const QueryTreeNodePtr & query_node, const IdentifierResolveScope & scope)
{
    auto & query_node_typed = query_node->as<QueryNode &>();
    if (!query_node_typed.hasHaving())
        return;

    if (!scope.context->getSettingsRef()[Setting::analyzer_compatibility_allow_non_aggregate_in_having])
        return;

    if (scope.group_by_use_nulls)
        return;

    /// HAVING without aggregation is handled by other validation paths; do not interfere.
    QueryTreeNodes aggregate_function_nodes;
    collectAggregateFunctionNodes(query_node, aggregate_function_nodes);
    if (!query_node_typed.hasGroupBy() && aggregate_function_nodes.empty())
        return;

    moveNonAggregateHavingConjunctsToWhere(
        query_node_typed, scope.context, /*keep_server_dependent_conjuncts=*/ false, /*keep_index_hint_conjuncts=*/ false,
        /*keep_pre_aggregation_expressions=*/ false);
}

}

/** Resolve query.
  * This function modifies query node during resolve. It is caller responsibility to clone query node before resolve
  * if it is needed for later use.
  *
  * query_node - query_tree_node that must have QueryNode type.
  * scope - query scope. It is caller responsibility to create it.
  *
  * Resolve steps:
  * 1. Validate subqueries depth, perform GROUP BY validation that does not depend on information about aggregate functions.
  * 2. Initialize query scope with aliases.
  * 3. Register CTE subqueries from WITH section in scope and remove them from WITH section.
  * 4. Resolve JOIN TREE.
  * 5. Resolve projection columns.
  * 6. Resolve expressions in other query parts.
  * 7. Validate nodes with duplicate aliases.
  * 8. Validate aggregate functions, GROUPING function, window functions.
  * 9. Remove WITH and WINDOW sections from query.
  * 10. Remove aliases from expression and lambda nodes.
  * 11. Resolve query tree node with projection columns.
  */
void QueryAnalyzer::resolveQuery(const QueryTreeNodePtr & query_node, IdentifierResolveScope & scope)
{
    size_t max_subquery_depth = scope.context->getSettingsRef()[Setting::max_subquery_depth];
    if (max_subquery_depth && scope.subquery_depth > max_subquery_depth)
        throw Exception(ErrorCodes::TOO_DEEP_SUBQUERIES, "Too deep subqueries. Maximum: {}", max_subquery_depth);

    auto & query_node_typed = query_node->as<QueryNode &>();

    /** It is unsafe to call resolveQuery on already resolved query node, because during identifier resolution process
      * we replace identifiers with expressions without aliases, also at the end of resolveQuery all aliases from all nodes will be removed.
      * For subsequent resolveQuery executions it is possible to have wrong projection header, because for nodes
      * with aliases projection name is alias.
      *
      * If for client it is necessary to resolve query node after clone, client must clear projection columns from query node before resolve.
      */
    if (query_node_typed.isResolved())
        return;

    bool is_rollup_or_cube = query_node_typed.isGroupByWithRollup() || query_node_typed.isGroupByWithCube();

    if (query_node_typed.isGroupByWithGroupingSets()
        && query_node_typed.isGroupByWithTotals()
        && query_node_typed.getGroupBy().getNodes().size() != 1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "WITH TOTALS and GROUPING SETS are not supported together");

    if (query_node_typed.isGroupByWithGroupingSets() && is_rollup_or_cube)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "GROUPING SETS are not supported together with ROLLUP and CUBE");

    if (query_node_typed.isGroupByWithRollup() && (query_node_typed.isGroupByWithGroupingSets() || query_node_typed.isGroupByWithCube()))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ROLLUP is not supported together with GROUPING SETS and CUBE");

    if (query_node_typed.isGroupByWithCube() && (query_node_typed.isGroupByWithGroupingSets() || query_node_typed.isGroupByWithRollup()))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CUBE is not supported together with GROUPING SETS and ROLLUP");

    if (query_node_typed.hasHaving() && query_node_typed.isGroupByWithTotals() && is_rollup_or_cube)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "WITH TOTALS and WITH ROLLUP or CUBE are not supported together in presence of HAVING");

    if (query_node_typed.hasQualify() && query_node_typed.isGroupByWithTotals() && is_rollup_or_cube)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "WITH TOTALS and WITH ROLLUP or CUBE are not supported together in presence of QUALIFY");

    /// The alias names of the top level projection nodes become the column names of the result.
    /// They are collected before resolution: resolution can replace a projection node
    /// with a folded constant that does not keep the alias.
    std::unordered_set<std::string> projection_alias_names;
    for (const auto & projection_node : query_node_typed.getProjection().getNodes())
        if (projection_node->hasAlias())
            projection_alias_names.insert(projection_node->getAlias());

    /// Initialize aliases in query node scope
    QueryExpressionsAliasVisitor visitor(scope.aliases, scope.context);

    if (scope.context->getSettingsRef()[Setting::enable_scopes_for_with_statement])
    {
        visitor.visit(query_node_typed.getWithNode());
    }
    else
    {
        QueryExpressionsAliasVisitor alias_collector(scope.global_with_aliases, scope.context);
        alias_collector.visit(query_node_typed.getWithNode());

        scope.aliases = scope.global_with_aliases;
    }

    if (!query_node_typed.getProjection().getNodes().empty())
        visitor.visit(query_node_typed.getProjectionNode());

    if (query_node_typed.getPrewhere())
        visitor.visit(query_node_typed.getPrewhere());

    if (query_node_typed.getWhere())
        visitor.visit(query_node_typed.getWhere());

    if (query_node_typed.hasGroupBy())
        visitor.visit(query_node_typed.getGroupByNode());

    if (query_node_typed.hasHaving())
        visitor.visit(query_node_typed.getHaving());

    if (query_node_typed.hasWindow())
        visitor.visit(query_node_typed.getWindowNode());

    if (query_node_typed.hasQualify())
        visitor.visit(query_node_typed.getQualify());

    if (query_node_typed.hasOrderBy())
        visitor.visit(query_node_typed.getOrderByNode());

    if (query_node_typed.hasInterpolate())
        visitor.visit(query_node_typed.getInterpolate());

    if (query_node_typed.hasLimitByLimit())
        visitor.visit(query_node_typed.getLimitByLimit());

    if (query_node_typed.hasLimitByOffset())
        visitor.visit(query_node_typed.getLimitByOffset());

    if (query_node_typed.hasLimitBy())
        visitor.visit(query_node_typed.getLimitByNode());

    if (query_node_typed.hasLimit())
        visitor.visit(query_node_typed.getLimit());

    if (query_node_typed.hasLimitAfter())
        visitor.visit(query_node_typed.getLimitAfter());

    if (query_node_typed.hasLimitUntil())
        visitor.visit(query_node_typed.getLimitUntil());

    if (query_node_typed.hasOffset())
        visitor.visit(query_node_typed.getOffset());

    /// Register CTE subqueries and remove them from WITH section

    auto & with_nodes = query_node_typed.getWith().getNodes();

    for (auto & node : with_nodes)
    {
        auto * subquery_node = node->as<QueryNode>();
        auto * union_node = node->as<UnionNode>();

        bool subquery_is_cte = (subquery_node && subquery_node->isCTE()) || (union_node && union_node->isCTE());
        if (!subquery_is_cte)
            continue;
        const auto & cte_name = subquery_node ? subquery_node->getCTEName() : union_node->getCTEName();

        auto & cte_nodes = scope.cte_name_to_query_node[cte_name];
        if (!cte_nodes.empty())
        {
            if (query_node_typed.isRecursiveWith())
                throw Exception(ErrorCodes::MULTIPLE_EXPRESSIONS_FOR_ALIAS,
                    "CTE with name {} already exists and cannot be redefined in a recursive WITH clause. In scope {}",
                    cte_name,
                    scope.scope_node->formatASTForErrorMessage());

            /// A redefinition is rejected on its second registration, so only the first node can be materialized.
            if (isMaterializedCTEDefinition(node) || isMaterializedCTEDefinition(cte_nodes.front()))
                throw Exception(ErrorCodes::MULTIPLE_EXPRESSIONS_FOR_ALIAS,
                    "CTE with name {} already exists and cannot be redefined because it is declared as MATERIALIZED. In scope {}",
                    cte_name,
                    scope.scope_node->formatASTForErrorMessage());

            /// Checked last, so the hint is given only when enabling the setting would help.
            if (!scope.context->getSettingsRef()[Setting::analyzer_compatibility_allow_cte_redefinition])
                throw Exception(ErrorCodes::MULTIPLE_EXPRESSIONS_FOR_ALIAS,
                    "CTE with name {} already exists. Enable the setting analyzer_compatibility_allow_cte_redefinition "
                    "to let a later definition shadow the earlier one. In scope {}",
                    cte_name,
                    scope.scope_node->formatASTForErrorMessage());
        }

        cte_nodes.push_back(node);
    }

    /** WITH section can be safely removed, because WITH section only can provide aliases to query expressions
      * and CTE for other sections to use.
      *
      * Example: WITH 1 AS constant, (x -> x + 1) AS lambda, a AS (SELECT * FROM test_table);
      */
    query_node_typed.getWith().getNodes().clear();

    for (auto & window_node : query_node_typed.getWindow().getNodes())
    {
        auto & window_node_typed = window_node->as<WindowNode &>();
        auto parent_window_name = window_node_typed.getParentWindowName();
        if (!parent_window_name.empty())
        {
            auto window_node_it = scope.window_name_to_window_node.find(parent_window_name);
            if (window_node_it == scope.window_name_to_window_node.end())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Window '{}' does not exist. In scope {}",
                    parent_window_name,
                    scope.scope_node->formatASTForErrorMessage());

            mergeWindowWithParentWindow(window_node, window_node_it->second, scope);
            window_node_typed.setParentWindowName({});
        }

        auto [_, inserted] = scope.window_name_to_window_node.emplace(window_node_typed.getAlias(), window_node);
        if (!inserted)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Window '{}' is already defined. In scope {}",
                window_node_typed.getAlias(),
                scope.scope_node->formatASTForErrorMessage());
    }

    auto transitive_aliases = std::move(scope.aliases.alias_name_to_table_expression_node);

    TableExpressionsAliasVisitor table_expressions_visitor(scope);
    table_expressions_visitor.visit(query_node_typed.getJoinTreeNode());

    TableFunctionsWithClusterAlternativesVisitor table_function_visitor;
    table_function_visitor.visit(query_node);
    if (!table_function_visitor.shouldReplaceWithClusterAlternatives())
        query_node_typed.getMutableContext()->setSetting("parallel_replicas_for_cluster_engines", false);

    /// Disable cache during join tree resolution - table expressions aren't fully initialized yet,
    /// and with join_use_nulls column types change after join resolution.
    scope.disableIdentifierCache();

    initializeQueryJoinTreeNode(query_node_typed.getJoinTreeNode(), scope);
    scope.aliases.alias_name_to_table_expression_node = std::move(transitive_aliases);

    resolveQueryJoinTreeNode(query_node_typed.getJoinTreeNode(), scope, visitor);

    /// Enable cache after join tree is resolved and all table expressions are registered.
    /// group_by_use_nulls is handled by not caching nodes in nullable_group_by_keys.
    scope.enableIdentifierCache();

    /// Resolve query node sections.

    NamesAndTypes projection_columns;

    /// With `group_by_use_nulls`, the projection and the `WINDOW` clause before the matchers of the projection
    /// were expanded, see below.
    QueryTreeNodePtr projection_with_unexpanded_matchers;
    QueryTreeNodePtr window_with_unexpanded_matchers;

    /// `expandGroupByAll` clears the flag, and under `group_by_use_nulls` it runs before the grouping keys
    /// are resolved, so the ALL-ness has to be remembered here to still be known at either validation site.
    const bool query_is_group_by_all = query_node_typed.isGroupByAll();

    const IQueryTreeNode * query_node_ptr = query_node.get();
    SCOPE_EXIT({
        queries_with_deferred_projection.erase(query_node_ptr);
        window_rewrites_to_replay.erase(query_node_ptr);
    });

    /** The aliases whose definition in the scope is a projection expression, and not a different expression of another
      * clause, as `cnt` in `WITH 42 AS cnt SELECT count() OVER w AS cnt`. Only these definitions are replaced with
      * the copies of the projection items, see `rebind_projection_aliases` below, so that the check of the duplicated
      * aliases still compares the projection expression with the conflicting definition.
      */
    std::unordered_set<std::string> projection_alias_definitions;
    /** The indices in `scope.aliases.nodes_with_duplicated_aliases` of the expressions equal to an aliased node
      * of the projection before the matchers are expanded, as `count(t.*) OVER w AS cnt`, by the corresponding
      * node of the unexpanded copy of the projection, which is restored and expanded for the second time.
      * Each expression is assigned to the first equal node. They are replaced with the copies of the expanded node,
      * see `rebind_projection_aliases`, because the copies of the expressions keep their matchers unexpanded.
      */
    std::unordered_map<QueryTreeNodePtr, std::vector<size_t>> duplicated_aliases_by_unexpanded_projection_node;

    if (!scope.group_by_use_nulls)
    {
        projection_columns = resolveProjectionExpressionNodeList(query_node_typed.getProjectionNode(), scope);
        if (query_node_typed.getProjection().getNodes().empty())
            throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_QUERIED,
                "Empty list of columns in projection. In scope {}",
                scope.scope_node->formatASTForErrorMessage());
    }
    else
    {
        /** With `group_by_use_nulls` the projection is resolved after GROUP BY (see below), so that
          * the expressions equal to a GROUP BY key become Nullable. Matchers are nevertheless expanded
          * right away, as without the setting: `SELECT * REPLACE (expr AS c)` rewrites `c` in the other
          * clauses while they are still unresolved identifiers, and positional arguments refer to the
          * expanded columns. The same holds for the matchers nested inside a projection expression,
          * as in `SELECT untuple((* REPLACE (-c AS c),))`.
          *
          * The `APPLY` and `REPLACE` transformers resolve the expressions they produce, before the GROUP BY keys
          * are known: `* APPLY isNull` would be folded into `0`. So the unexpanded projection is kept, and after
          * GROUP BY its matchers are expanded for the second time, see below. The same applies to the named
          * windows referenced by the projection, whose matchers are expanded in place in the `WINDOW` clause.
          */
        auto unexpanded_projection = query_node_typed.getProjectionNode()->clone();
        auto unexpanded_window = query_node_typed.hasWindow() ? query_node_typed.getWindowNode()->clone() : nullptr;

        /// The scope aliases hold copies of the expressions made before anything is resolved, so they are compared
        /// with the projection expressions now. As `QueryExpressionsAliasVisitor`, do not go into lambdas and subqueries.
        /// Each alias definition is processed once, and the duplicates are looked up by their hash, so that
        /// many identical aliased projection items do not take a quadratic time.
        const auto & nodes_with_duplicated_aliases = scope.aliases.nodes_with_duplicated_aliases;
        std::unordered_set<std::string_view> duplicated_aliases;
        std::unordered_map<QueryTreeNodeConstRawPtrWithHash, std::vector<size_t>> duplicated_aliases_by_expression;
        for (size_t i = 0; i < nodes_with_duplicated_aliases.size(); ++i)
        {
            duplicated_aliases.insert(nodes_with_duplicated_aliases[i]->getAlias());
            duplicated_aliases_by_expression[nodes_with_duplicated_aliases[i].get()].push_back(i);
        }

        /// The nodes are visited in their order in the query, together with the corresponding nodes of the unexpanded copy.
        std::vector<std::pair<const IQueryTreeNode *, QueryTreeNodePtr>> aliased_nodes_to_process{
            {query_node_typed.getProjectionNode().get(), unexpanded_projection}};
        while (!aliased_nodes_to_process.empty())
        {
            auto [aliased_node, unexpanded_node] = std::move(aliased_nodes_to_process.back());
            aliased_nodes_to_process.pop_back();

            if (aliased_node->hasAlias() && !projection_alias_definitions.contains(aliased_node->getAlias()))
            {
                auto it = scope.aliases.alias_name_to_expression_node.find(aliased_node->getAlias());
                if (it != scope.aliases.alias_name_to_expression_node.end() && it->second->isEqual(*aliased_node))
                    projection_alias_definitions.insert(aliased_node->getAlias());
            }

            if (aliased_node->hasAlias() && duplicated_aliases.contains(aliased_node->getAlias()))
            {
                auto duplicates_it = duplicated_aliases_by_expression.find(aliased_node);
                if (duplicates_it != duplicated_aliases_by_expression.end())
                {
                    duplicated_aliases_by_unexpanded_projection_node[unexpanded_node] = std::move(duplicates_it->second);
                    duplicated_aliases_by_expression.erase(duplicates_it);
                }
            }

            auto node_type = aliased_node->getNodeType();
            if (node_type == QueryTreeNodeType::LAMBDA || node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
                continue;

            const auto & children = aliased_node->getChildren();
            const auto & unexpanded_children = unexpanded_node->getChildren();
            chassert(children.size() == unexpanded_children.size());
            for (size_t i = children.size(); i > 0; --i)
                if (children[i - 1] && unexpanded_children[i - 1])
                    aliased_nodes_to_process.emplace_back(children[i - 1].get(), unexpanded_children[i - 1]);
        }

        /** The expressions produced by the transformers in the first expansion are discarded, unless GROUP BY ALL
          * or a positional argument of GROUP BY refers to them: they are GROUP BY keys and have to be resolved
          * against the source columns. Otherwise they are not resolved at all, because the types of the source
          * columns may differ from the Nullable keys they are resolved against in the second expansion:
          * `* APPLY (x -> getSubcolumn(x, 'null'))` is valid only for the latter.
          * Only the projection items a positional argument may refer to are resolved. A matcher at the root of a projection
          * item produces an unknown number of items, so the items following it are positioned only after it is expanded,
          * and it is resolved if a positional argument refers to it or to any following item.
          * A key that is an identifier may become a positional argument when a `REPLACE` transformer rewrites it
          * into a constant, as `c` in `SELECT * REPLACE (1 AS c) ... GROUP BY c`, and then it refers to the position
          * given by the constant. A negative position, which is counted from the end, may refer to any projection item.
          */
        bool group_by_may_refer_to_any_projection_item = query_is_group_by_all;
        std::unordered_set<UInt64> group_by_positions;
        UInt64 max_group_by_position = 0;

        if (!group_by_may_refer_to_any_projection_item && query_node_typed.hasGroupBy()
            && scope.context->getSettingsRef()[Setting::enable_positional_arguments])
        {
            /** A matcher produces only the columns of the table expressions of this query, or, if it is qualified,
              * the elements of a compound expression. So, without ARRAY JOIN, a name that is not a column of any table
              * expression is not produced by an unqualified matcher, and a name that is not a column of the table expression
              * named by the qualifier is not produced by a qualified matcher whose qualifier can refer neither to a column
              * nor to an alias.
              * A matcher inside a lambda can be qualified by a lambda argument, so it is not checked.
              */
            const bool has_array_join = std::ranges::any_of(
                buildTableExpressionsStack(query_node_typed.getJoinTreeNode()),
                [](const QueryTreeNodePtr & table_expression) { return table_expression->as<ArrayJoinNode>() != nullptr; });

            /// As in `resolveQualifiedMatcher` and `resolveUnqualifiedMatcher`: for a table, only the kinds of columns
            /// the matcher selects (`*` skips `MATERIALIZED` and `ALIAS` columns by default).
            auto table_expression_may_produce_column = [&](const QueryTreeNodePtr & table_expression,
                const AnalysisTableExpressionData & table_expression_data,
                const MatcherNode & matcher_node,
                const std::string & column_name)
            {
                const auto * table_node = table_expression->as<TableNode>();
                const auto * table_function_node = table_expression->as<TableFunctionNode>();
                if (table_node || table_function_node)
                {
                    const auto & storage_snapshot = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();
                    return storage_snapshot->tryGetColumn(buildGetColumnsOptions(matcher_node, scope.context), column_name).has_value();
                }

                return std::ranges::any_of(table_expression_data.column_names_and_types,
                    [&](const auto & column) { return column.name == column_name; });
            };

            auto matcher_may_produce_column = [&](const MatcherNode & matcher_node, bool is_inside_lambda, const std::string & column_name)
            {
                if (has_array_join)
                    return true;

                if (matcher_node.isUnqualified())
                    return std::ranges::any_of(scope.table_expression_node_to_data, [&](const auto & table_expression_with_data)
                        { return !IdentifierResolver::isTableExpressionHiddenBySemiAntiJoin(table_expression_with_data.first.get(), scope)
                            && table_expression_may_produce_column(
                                table_expression_with_data.first, table_expression_with_data.second, matcher_node, column_name); });

                if (is_inside_lambda)
                    return true;

                const auto & qualifier = matcher_node.getQualifiedIdentifier();
                if (scope.aliases.alias_name_to_expression_node.contains(qualifier.front())
                    || scope.aliases.alias_name_to_lambda_node.contains(qualifier.front()))
                    return true;

                bool qualifier_names_table_expression = false;
                for (const auto & [table_expression, table_expression_data] : scope.table_expression_node_to_data)
                {
                    if (table_expression_data.canBindIdentifier(IdentifierView(qualifier)))
                        return true;

                    if (table_expression_data.table_expression_name == qualifier.getFullName()
                        || table_expression_data.table_name == qualifier.getFullName())
                    {
                        /// Only the columns of the table expression the qualifier names are produced.
                        if (table_expression_may_produce_column(table_expression, table_expression_data, matcher_node, column_name))
                            return true;
                        qualifier_names_table_expression = true;
                    }
                }

                return !qualifier_names_table_expression;
            };

            /** A `COLUMNS` list produces the names of the columns its identifiers resolve to, which differ from the written
              * identifiers if they are compound, as `t.c`, or refer to aliases, as `d` in `WITH t.c AS d`. Such a list may
              * produce any column, and the other lists produce only the written names.
              */
            auto matcher_may_match_column = [&](const MatcherNode & matcher_node, bool is_inside_lambda, const std::string & column_name)
            {
                if (matcher_node.isMatchingColumn(column_name, CaseInsensitiveResolution::getNameKey(column_name, scope)))
                    return true;

                if (matcher_node.getMatcherType() != MatcherNodeType::COLUMNS_LIST)
                    return false;

                /// The identifiers inside a lambda may refer to its arguments.
                if (is_inside_lambda)
                    return true;

                return std::ranges::any_of(matcher_node.getColumnsIdentifiers(), [&](const Identifier & identifier)
                {
                    for (const auto * current_scope = &scope; current_scope; current_scope = current_scope->parent_scope)
                    {
                        if (current_scope->aliases.alias_name_to_expression_node.contains(identifier.front())
                            || current_scope->global_with_aliases.alias_name_to_expression_node.contains(identifier.front()))
                            return true;
                    }

                    if (!identifier.isCompound())
                        return false;

                    /** A compound identifier that does not start with an alias refers to a column, possibly qualified by
                      * the names of a database and a table expression, as `t.c` or `db.t.c`, and the name of the column
                      * is the rest of the identifier after the qualifier, as `c`, or `n.c` for a subcolumn.
                      * With ARRAY JOIN it may refer to an element of an array joined under an alias.
                      */
                    if (has_array_join)
                        return true;

                    const auto & parts = identifier.getParts();
                    for (size_t i = 0; i < parts.size(); ++i)
                    {
                        if (Identifier(std::vector<String>(parts.begin() + i, parts.end())).getFullName() == column_name)
                            return true;
                    }

                    return false;
                });
            };

            /** The names of all columns a matcher may produce, or nothing if they cannot be listed: with ARRAY JOIN,
              * for a `COLUMNS` list (see `matcher_may_match_column`), and for a qualified matcher whose qualifier
              * may refer to something other than a table expression of this query (see `matcher_may_produce_column`).
              */
            auto matcher_columns_if_known = [&](const MatcherNode & matcher_node, bool is_inside_lambda) -> std::optional<Names>
            {
                if (has_array_join || matcher_node.getMatcherType() == MatcherNodeType::COLUMNS_LIST)
                    return {};

                Names column_names;
                auto add_table_expression_columns = [&](const QueryTreeNodePtr & table_expression,
                    const AnalysisTableExpressionData & table_expression_data)
                {
                    const auto * table_node = table_expression->as<TableNode>();
                    const auto * table_function_node = table_expression->as<TableFunctionNode>();
                    if (table_node || table_function_node)
                    {
                        const auto & storage_snapshot = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();
                        for (const auto & column : storage_snapshot->getColumns(buildGetColumnsOptions(matcher_node, scope.context)))
                            column_names.push_back(column.name);
                        return;
                    }

                    for (const auto & column : table_expression_data.column_names_and_types)
                        column_names.push_back(column.name);
                };

                if (matcher_node.isUnqualified())
                {
                    for (const auto & [table_expression, table_expression_data] : scope.table_expression_node_to_data)
                    {
                        /// As in `resolveUnqualifiedMatcher`, the side of a SEMI/ANTI JOIN hidden by the compatibility settings
                        /// (`semi_join_include_columns_from_both_sides`, `anti_join_include_columns_from_both_sides`) is skipped.
                        if (!IdentifierResolver::isTableExpressionHiddenBySemiAntiJoin(table_expression.get(), scope))
                            add_table_expression_columns(table_expression, table_expression_data);
                    }
                    return column_names;
                }

                if (is_inside_lambda)
                    return {};

                const auto & qualifier = matcher_node.getQualifiedIdentifier();
                if (scope.aliases.alias_name_to_expression_node.contains(qualifier.front())
                    || scope.aliases.alias_name_to_lambda_node.contains(qualifier.front()))
                    return {};

                bool qualifier_names_table_expression = false;
                for (const auto & [table_expression, table_expression_data] : scope.table_expression_node_to_data)
                {
                    if (table_expression_data.canBindIdentifier(IdentifierView(qualifier)))
                        return {};

                    if (table_expression_data.table_expression_name == qualifier.getFullName()
                        || table_expression_data.table_name == qualifier.getFullName())
                    {
                        add_table_expression_columns(table_expression, table_expression_data);
                        qualifier_names_table_expression = true;
                    }
                }

                if (!qualifier_names_table_expression)
                    return {};

                return column_names;
            };

            /** The replacement expressions of the columns that a `REPLACE` transformer may replace. They rewrite the identifiers
              * of `GROUP BY` before the positional arguments are replaced, see `replaceNodesWithPositionalArguments`.
              * Each one is stored together with its matcher.
              */
            struct ColumnReplacement
            {
                const IQueryTreeNode * matcher;
                const IQueryTreeNode * expression;
            };
            std::unordered_map<std::string, std::vector<ColumnReplacement>> replaced_column_names;
            /** The unqualified matcher arguments of `count` and similar functions are removed by `resolveFunction`,
              * and so is the delimiter parameter of `groupConcat` overridden by the separator argument.
              */
            std::unordered_set<const IQueryTreeNode *> dropped_matchers;
            struct NodeToProcess
            {
                const IQueryTreeNode * node;
                bool is_inside_lambda;
                /// Inside the transformers of a matcher, which are resolved when the matcher is expanded,
                /// or inside a clause resolved before `GROUP BY`. The lambdas there are resolved before `GROUP BY` too.
                bool is_inside_matcher;
                /// The arguments of the enclosing lambdas. An identifier with such a name refers to the argument, not to an alias,
                /// as `x` in `WITH ... AS x SELECT * APPLY (x -> getSubcolumn(x, 'null'))`.
                std::shared_ptr<const std::unordered_set<std::string>> lambda_arguments = {};
                /** The aliases defined inside the bodies of the enclosing lambdas. They shadow the aliases of the scope both as
                  * identifiers and as function names, as `f` in `WITH (y -> ...) AS f SELECT * APPLY (x -> f(0) + arraySum(arrayMap((y -> 1) AS f, [0])))`.
                  * Their expressions are visited as parts of the lambda bodies.
                  */
                std::shared_ptr<const std::unordered_set<std::string>> lambda_aliases = {};
            };
            std::vector<NodeToProcess> nodes_to_process{{query_node_typed.getProjectionNode().get(), false, false}};
            /** The matchers of `PREWHERE` and `WHERE` are expanded before `GROUP BY` as well, and their `REPLACE` transformers
              * rewrite it, as `c` in `WHERE identity(* REPLACE (1 AS c)) GROUP BY c`.
              */
            for (const auto & clause : {query_node_typed.getPrewhere(), query_node_typed.getWhere()})
            {
                if (clause)
                    nodes_to_process.push_back({clause.get(), false, true});
            }
            /** The matchers of `GROUP BY` are resolved together with it, and the keys are resolved in order, so a matcher of
              * a key rewrites the following keys, as `c` in `GROUP BY GROUPING SETS ((COLUMNS('c') REPLACE (1 AS c)), (c))`.
              */
            if (query_node_typed.hasGroupBy())
                nodes_to_process.push_back({query_node_typed.getGroupByNode().get(), false, true});
            /** An identifier resolved before `GROUP BY` that refers to an alias resolves the aliased expression at that point,
              * with its matchers, as `cond` in `WITH identity(* REPLACE (1 AS c)) AS cond ... WHERE cond GROUP BY c`.
              * So does a call of a lambda alias, as `cond(1)` in `WITH (x -> identity(* REPLACE (1 AS c))) AS cond ... WHERE cond(1)`.
              * An identifier inside a lambda is followed as well, unless it is an argument of an enclosing lambda.
              */
            /** The aliases of the parent scopes are followed as well, as `cond` in
              * `WITH (x -> identity(* REPLACE (1 AS c))) AS cond SELECT * FROM (SELECT ... WHERE cond(1) GROUP BY c)`,
              * unless they are not visible from the subquery with `enable_global_with_statement = 0`.
              * A function name refers only to a lambda alias or to a SQL user defined function, and never to an expression alias:
              * `abs(1)` calls the builtin function even with `WITH ... AS abs`.
              * The nearest scope that defines the name shadows the definitions of the parent scopes, which are not followed,
              * and a lambda alias shadows a SQL user defined function, as in `resolveFunction`.
              * The provisional map of the lambda aliases holds the aliases of short identifiers as well, as `v AS abs`:
              * such an identifier is looked up as a function name too, so `abs(1)` calls the builtin function if `v`
              * is an expression alias. Only the scope aliases are followed through it: a SQL user defined function is looked up
              * under the name of the call, so `abs(1)` calls the builtin function with `WITH udf AS abs` as well.
              */
            std::unordered_set<const IQueryTreeNode *> processed_alias_expressions;
            /** With `prefer_column_name_to_alias` a column of the scope that defines the alias or of the scopes in between
              * takes precedence over the alias, as `cond` in `WITH identity(* REPLACE (1 AS c)) AS cond SELECT ...
              * FROM (SELECT 1 AS cond, ...) WHERE cond`, so the aliased expression is not resolved and its matchers do not
              * rewrite `GROUP BY`. A column name that is ambiguous between the joined tables resolves to the alias.
              */
            const bool prefer_column_name_to_alias = scope.context->getSettingsRef()[Setting::prefer_column_name_to_alias];
            auto column_takes_precedence_over_alias = [&](const std::string & name, const IdentifierResolveScope & alias_scope)
            {
                if (!prefer_column_name_to_alias)
                    return false;

                IdentifierLookup column_lookup{Identifier{name}, IdentifierLookupContext::EXPRESSION};
                column_lookup.allow_ambiguous_join_tree_identifier = true;
                for (auto * column_scope = &scope; column_scope; column_scope = column_scope->parent_scope)
                {
                    if (identifier_resolver.tryResolveIdentifierFromJoinTree(column_lookup, *column_scope).resolved_identifier)
                        return true;
                    if (column_scope == &alias_scope)
                        break;
                }
                return false;
            };
            auto process_alias = [&](this auto && self, const std::string & alias_name, bool is_function_name, bool is_followed_identifier_alias = false) -> void
            {
                bool is_defined = false;
                forEachScopeWithVisibleAliases(scope, [&](IdentifierResolveScope & visible_scope)
                {
                    const auto * alias_scope = &visible_scope;
                    bool is_defined_in_scope = false;
                    if (!is_function_name
                        && (alias_scope->aliases.alias_name_to_expression_node.contains(alias_name)
                            || alias_scope->aliases.alias_name_to_lambda_node.contains(alias_name))
                        && column_takes_precedence_over_alias(alias_name, *alias_scope))
                    {
                        is_defined = true;
                        return true;
                    }

                    if (!is_function_name)
                    {
                        auto alias_it = alias_scope->aliases.alias_name_to_expression_node.find(alias_name);
                        if (alias_it != alias_scope->aliases.alias_name_to_expression_node.end() && alias_it->second)
                        {
                            is_defined_in_scope = true;
                            if (processed_alias_expressions.insert(alias_it->second.get()).second)
                                nodes_to_process.push_back({alias_it->second.get(), false, true});
                        }
                    }

                    auto lambda_alias_it = alias_scope->aliases.alias_name_to_lambda_node.find(alias_name);
                    if (lambda_alias_it != alias_scope->aliases.alias_name_to_lambda_node.end() && lambda_alias_it->second)
                    {
                        is_defined_in_scope = true;
                        if (processed_alias_expressions.insert(lambda_alias_it->second.get()).second)
                        {
                            const auto * aliased_identifier = lambda_alias_it->second->as<IdentifierNode>();
                            if (is_function_name && aliased_identifier && aliased_identifier->getIdentifier().isShort())
                                self(aliased_identifier->getIdentifier().getFullName(), /*is_function_name=*/ true, /*is_followed_identifier_alias=*/ true);
                            else
                                nodes_to_process.push_back({lambda_alias_it->second.get(), false, true});
                        }
                    }

                    is_defined = is_defined_in_scope;
                    return is_defined_in_scope;
                });
                if (is_defined)
                    return;

                if (is_function_name && !is_followed_identifier_alias)
                {
                    if (auto user_defined_function = UserDefinedSQLFunctionFactory::instance().tryGet(alias_name))
                    {
                        /// The lambda is cached by `tryGetLambdaFromUserDefinedSQLFunctions`, so the pointer stays valid.
                        auto user_defined_lambda = tryGetLambdaFromUserDefinedSQLFunctions(user_defined_function, scope.context);
                        if (user_defined_lambda && processed_alias_expressions.insert(user_defined_lambda.get()).second)
                            nodes_to_process.push_back({user_defined_lambda.get(), false, true});
                    }
                }
            };
            /** The matchers of a named window are expanded together with the projection expressions that refer to it,
              * as `w` in `count() OVER w ... WINDOW w AS (PARTITION BY * REPLACE (1 AS c))`, including the windows it inherits
              * from, as `w` in `WINDOW w AS (...), w2 AS (w ORDER BY ...)`. The windows that are not referred to are not expanded
              * with the projection, so their `REPLACE` transformers do not rewrite `GROUP BY`.
              */
            std::unordered_set<const IQueryTreeNode *> processed_named_windows;
            auto process_named_window = [&](const String & window_name)
            {
                if (window_name.empty())
                    return;

                auto window_it = scope.window_name_to_window_node.find(window_name);
                if (window_it != scope.window_name_to_window_node.end() && processed_named_windows.insert(window_it->second.get()).second)
                    nodes_to_process.push_back({window_it->second.get(), false, false});
            };

            while (!nodes_to_process.empty())
            {
                const auto [node, is_inside_lambda, is_inside_matcher, lambda_arguments, lambda_aliases] = nodes_to_process.back();
                nodes_to_process.pop_back();

                /// A dropped matcher is removed together with the matchers nested in its transformers.
                if (dropped_matchers.contains(node))
                    continue;

                if (const auto * window_node = node->as<WindowNode>())
                    process_named_window(window_node->getParentWindowName());

                if (const auto * identifier_node = node->as<IdentifierNode>(); identifier_node && is_inside_matcher
                    && !identifier_node->getIdentifier().empty()
                    && !(lambda_arguments && lambda_arguments->contains(identifier_node->getIdentifier().front()))
                    && !(lambda_aliases && lambda_aliases->contains(identifier_node->getIdentifier().front())))
                    process_alias(identifier_node->getIdentifier().front(), /*is_function_name=*/ false);

                if (const auto * function_node = node->as<FunctionNode>())
                {
                    if (is_inside_matcher && !(lambda_aliases && lambda_aliases->contains(function_node->getFunctionName())))
                        process_alias(function_node->getFunctionName(), /*is_function_name=*/ true);

                    if (function_node->hasWindow())
                    {
                        if (const auto * window_identifier = function_node->getWindowNode()->as<IdentifierNode>())
                            process_named_window(window_identifier->getIdentifier().getFullName());
                    }

                    if (functionDropsUnqualifiedMatcherArgument(function_node->getFunctionName()) && !isLambdaCall(*function_node, scope))
                    {
                        for (const auto & argument : function_node->getArguments().getNodes())
                        {
                            const auto * argument_matcher = argument->as<MatcherNode>();
                            if (argument_matcher && argument_matcher->isUnqualified())
                                dropped_matchers.insert(argument.get());
                        }
                    }

                    /// As in `expandMatchersInsideProjectionExpression`.
                    const auto & parameters = function_node->getParameters().getNodes();
                    if (!parameters.empty() && isGroupConcatWithSeparatorArgument(*function_node, scope.context) && !isLambdaCall(*function_node, scope))
                        dropped_matchers.insert(parameters.front().get());
                }

                /** Only the replacements that may apply to a column produced by the matcher: as in `resolveMatcher`,
                  * a column has to match the matcher itself, a `REPLACE` after an `APPLY` is ignored, and a column
                  * removed by a preceding `EXCEPT` is not replaced, as `c` in `* EXCEPT (c) REPLACE (1 AS c)`.
                  * A matcher inside a lambda, as in `* APPLY (x -> identity(COLUMNS('c') REPLACE (1 AS c)))`, is resolved
                  * in the scope of the lambda, and `resolveMatcher` does not apply its replacements to the clauses of the query.
                  * Its transformers are still looked into for the aliases and the named windows they refer to.
                  */
                const auto * matcher_node = node->as<MatcherNode>();
                /** The expressions of the transformers that are resolved for some column produced by the matcher,
                  * if the columns are known. As in `resolveMatcher`, each column goes through the transformers in order:
                  * every `APPLY` is executed, and an `EXCEPT` or a `REPLACE` is ignored after an `APPLY` or a `REPLACE`
                  * was used for the column. The other transformer expressions are discarded, together with the matchers
                  * inside them, as `COLUMNS('c') REPLACE (1 AS c)` in `* EXCEPT (c) REPLACE (identity(COLUMNS('c') REPLACE (1 AS c)) AS c)`.
                  */
                std::optional<std::unordered_set<const IQueryTreeNode *>> executed_transformer_expressions;
                if (matcher_node)
                {
                    if (auto matcher_columns = matcher_columns_if_known(*matcher_node, is_inside_lambda))
                    {
                        executed_transformer_expressions.emplace();
                        const auto & transformers = matcher_node->getColumnTransformers().getNodes();
                        for (const auto & column_name : *matcher_columns)
                        {
                            const String name_key = CaseInsensitiveResolution::getNameKey(column_name, scope);
                            if (!matcher_node->isMatchingColumn(column_name, name_key))
                                continue;

                            bool transformer_was_used = false;
                            for (const auto & transformer : transformers)
                            {
                                if (const auto * apply_transformer = transformer->as<ApplyColumnTransformerNode>())
                                {
                                    executed_transformer_expressions->insert(apply_transformer->getExpressionNode().get());
                                    transformer_was_used = true;
                                }
                                else if (transformer_was_used)
                                {
                                    continue;
                                }
                                else if (const auto * except_transformer = transformer->as<ExceptColumnTransformerNode>())
                                {
                                    if (except_transformer->isColumnMatching(column_name, name_key))
                                        break;
                                }
                                else if (const auto * replace_transformer = transformer->as<ReplaceColumnTransformerNode>())
                                {
                                    const auto & replacements_names = replace_transformer->getReplacementsNames();
                                    auto replacement_it = std::ranges::find(replacements_names, name_key);
                                    if (replacement_it == replacements_names.end())
                                        continue;

                                    const auto & replacement_expressions = replace_transformer->getReplacements().getNodes();
                                    const auto * replacement_expression = replacement_expressions[replacement_it - replacements_names.begin()].get();
                                    executed_transformer_expressions->insert(replacement_expression);
                                    if (!is_inside_lambda)
                                        replaced_column_names[column_name].push_back({matcher_node, replacement_expression});
                                    transformer_was_used = true;
                                }
                            }
                        }
                    }
                }

                if (matcher_node && !executed_transformer_expressions && !is_inside_lambda)
                {
                    std::vector<const ExceptColumnTransformerNode *> preceding_except_transformers;
                    for (const auto & transformer : matcher_node->getColumnTransformers().getNodes())
                    {
                        if (transformer->as<ApplyColumnTransformerNode>())
                            break;

                        if (const auto * except_transformer = transformer->as<ExceptColumnTransformerNode>())
                        {
                            preceding_except_transformers.push_back(except_transformer);
                        }
                        else if (const auto * replace_transformer = transformer->as<ReplaceColumnTransformerNode>())
                        {
                            const auto & replacements_names = replace_transformer->getReplacementsNames();
                            const auto & replacement_expressions = replace_transformer->getReplacements().getNodes();
                            for (size_t i = 0; i < replacements_names.size(); ++i)
                            {
                                const auto & replaced_column_name = replacements_names[i];
                                if (matcher_may_match_column(*matcher_node, is_inside_lambda, replaced_column_name)
                                    && matcher_may_produce_column(*matcher_node, is_inside_lambda, replaced_column_name)
                                    && std::ranges::none_of(preceding_except_transformers, [&](const auto * except)
                                        { return except->isColumnMatching(replaced_column_name, replaced_column_name); }))
                                    replaced_column_names[replaced_column_name].push_back({matcher_node, replacement_expressions[i].get()});
                            }
                        }
                    }
                }

                /** The `REPLACE` transformers of a subquery do not rewrite the `GROUP BY` of this query.
                  * Neither do the ones in the body of a lambda that is not inside the transformers of a matcher, as in
                  * `arrayMap(x -> COLUMNS('c') REPLACE (1 AS c), [1])`: `expandMatchersInsideProjectionExpression` does not
                  * go into lambdas, so such a lambda is resolved with the rest of the projection, after `GROUP BY`,
                  * regardless of whether the transformers are deferred. A lambda inside the transformers of a matcher,
                  * as in `* APPLY (x -> ...)`, is resolved when the matcher is expanded, so it is visited.
                  */
                const bool children_are_inside_matcher = is_inside_matcher || matcher_node;
                if (executed_transformer_expressions)
                {
                    for (const auto & transformer : matcher_node->getColumnTransformers().getNodes())
                    {
                        QueryTreeNodes transformer_expressions;
                        if (const auto * apply_transformer = transformer->as<ApplyColumnTransformerNode>())
                            transformer_expressions.push_back(apply_transformer->getExpressionNode());
                        else if (const auto * replace_transformer = transformer->as<ReplaceColumnTransformerNode>())
                            transformer_expressions = replace_transformer->getReplacements().getNodes();

                        for (const auto & transformer_expression : transformer_expressions)
                        {
                            if (executed_transformer_expressions->contains(transformer_expression.get()))
                                nodes_to_process.push_back({transformer_expression.get(), is_inside_lambda, true, lambda_arguments, lambda_aliases});
                        }
                    }
                    continue;
                }

                auto children_lambda_arguments = lambda_arguments;
                auto children_lambda_aliases = lambda_aliases;
                if (const auto * lambda_node = node->as<LambdaNode>())
                {
                    auto arguments = lambda_arguments ? std::make_shared<std::unordered_set<std::string>>(*lambda_arguments)
                                                      : std::make_shared<std::unordered_set<std::string>>();
                    for (const auto & argument_name : lambda_node->getArguments().getNames())
                        arguments->insert(argument_name);
                    children_lambda_arguments = std::move(arguments);

                    /// As in `QueryExpressionsAliasVisitor`: the aliases of the nested lambdas and subqueries belong to their own scopes.
                    auto aliases = lambda_aliases ? std::make_shared<std::unordered_set<std::string>>(*lambda_aliases)
                                                  : std::make_shared<std::unordered_set<std::string>>();
                    auto collect_aliases = [&](this auto && self, const QueryTreeNodePtr & current) -> void
                    {
                        if (!current)
                            return;
                        if (current->hasAlias())
                            aliases->insert(current->getAlias());
                        if (current->as<QueryNode>() || current->as<UnionNode>() || current->as<LambdaNode>())
                            return;
                        for (const auto & child : current->getChildren())
                            self(child);
                    };
                    collect_aliases(lambda_node->getExpression());
                    children_lambda_aliases = std::move(aliases);
                }

                /// An argument that `resolveFunction` lifts to a lambda, as the first argument of `arrayMap(tuple(_1, COLUMNS('c') REPLACE (1 AS c)), arr)`,
                /// is resolved with the rest of the projection, as an explicit lambda, see `getArgumentsLiftedToLambdas`.
                const auto * function_with_lifted_arguments = node->as<FunctionNode>();
                std::vector<bool> argument_is_lifted_to_lambda;
                if (function_with_lifted_arguments && !children_are_inside_matcher)
                    argument_is_lifted_to_lambda = getArgumentsLiftedToLambdas(*function_with_lifted_arguments, scope);

                auto push_child = [&](const QueryTreeNodePtr & child)
                {
                    if (!child || child->as<QueryNode>() || child->as<UnionNode>())
                        return;

                    if (child->as<LambdaNode>() && !children_are_inside_matcher)
                        return;

                    nodes_to_process.push_back({child.get(), is_inside_lambda || node->as<LambdaNode>() != nullptr, children_are_inside_matcher, children_lambda_arguments, children_lambda_aliases});
                };

                if (std::ranges::find(argument_is_lifted_to_lambda, true) != argument_is_lifted_to_lambda.end())
                {
                    push_child(function_with_lifted_arguments->getParametersNode());
                    const auto & arguments = function_with_lifted_arguments->getArguments().getNodes();
                    for (size_t i = 0; i < arguments.size(); ++i)
                        if (!argument_is_lifted_to_lambda[i])
                            push_child(arguments[i]);
                }
                else
                {
                    for (const auto & child : node->getChildren())
                        push_child(child);
                }
            }

            auto collect_positional_argument = [&](const ConstantNode & constant_node)
            {
                /// As in `replaceNodesWithPositionalArguments`: only integer literals are positions, and a `Bool` constant,
                /// as `true` in `GROUP BY number, true`, is an ordinary key, although its `Field` is `UInt64`.
                if (!isNativeInteger(constant_node.getResultType()) || isBool(constant_node.getResultType()))
                    return;

                const auto & value = constant_node.getValue();
                if (value.getType() == Field::Types::UInt64
                    || (value.getType() == Field::Types::Int64 && value.safeGet<Int64>() >= 0))
                {
                    UInt64 position = value.getType() == Field::Types::UInt64 ? value.safeGet<UInt64>() : static_cast<UInt64>(value.safeGet<Int64>());
                    group_by_positions.insert(position);
                    max_group_by_position = std::max(max_group_by_position, position);
                }
                else if (value.getType() == Field::Types::Int64)
                {
                    group_by_may_refer_to_any_projection_item = true;
                }
            };

            /** A key that is an identifier becomes a positional argument only if a `REPLACE` transformer rewrites it
              * into a constant, as `c` in `SELECT * REPLACE (1 AS c) ... GROUP BY c`, possibly through another identifier
              * that a following matcher replaces, as in `SELECT * REPLACE (d AS c), * REPLACE (1 AS d) ... GROUP BY c`.
              * Other replacements, as `t.c` in `* REPLACE (t.c AS c)`, are not positional arguments.
              * A matcher replaces an identifier at most once (see `replaceIdentifiersWithTransformerMappings`), so the chain
              * continues only through the replacements of another matcher: in `* REPLACE (d AS c, 1 AS d)`, `c` becomes `d`, not `1`.
              * The order of the matchers is not tracked, so a chain through the matchers in the reverse order is counted as well.
              */
            auto collect_replaced_identifier = [&](const std::string & identifier_name)
            {
                /** The name together with the matcher whose replacement produced it.
                  * The replacements of a name are followed at most twice: the first time all of them except the ones
                  * of the matcher that produced the name, and if the name is reached again through another matcher,
                  * the ones skipped the first time. `nullptr` marks a name whose replacements were all followed.
                  * So the walk is linear in the number of replacements, even when many matchers replace a name with itself.
                  */
                using NameWithMatcher = std::pair<std::string, const IQueryTreeNode *>;
                std::unordered_map<std::string, const IQueryTreeNode *> skipped_matcher_by_name;
                std::vector<NameWithMatcher> names_to_process{{identifier_name, nullptr}};
                while (!names_to_process.empty())
                {
                    auto [name, producing_matcher] = std::move(names_to_process.back());
                    names_to_process.pop_back();

                    auto replaced_it = replaced_column_names.find(name);
                    if (replaced_it == replaced_column_names.end())
                        continue;

                    auto [skipped_it, inserted] = skipped_matcher_by_name.try_emplace(name, producing_matcher);
                    /// Only the replacements of this matcher are followed.
                    const IQueryTreeNode * only_matcher = nullptr;
                    if (!inserted)
                    {
                        if (!skipped_it->second || skipped_it->second == producing_matcher)
                            continue;

                        only_matcher = skipped_it->second;
                        skipped_it->second = nullptr;
                    }

                    for (const auto & [matcher, replacement_expression] : replaced_it->second)
                    {
                        if (only_matcher ? matcher != only_matcher : matcher == producing_matcher)
                            continue;

                        if (const auto * constant_node = replacement_expression->as<ConstantNode>())
                            collect_positional_argument(*constant_node);
                        else if (const auto * identifier_node = replacement_expression->as<IdentifierNode>())
                            names_to_process.emplace_back(identifier_node->getIdentifier().getFullName(), matcher);
                    }
                }
            };

            std::function<void(const QueryTreeNodePtr &)> collect_positional_arguments = [&](const QueryTreeNodePtr & node)
            {
                if (const auto * list_node = node->as<ListNode>())
                {
                    for (const auto & child : list_node->getNodes())
                        collect_positional_arguments(child);
                }
                else if (const auto * identifier_node = node->as<IdentifierNode>())
                {
                    collect_replaced_identifier(identifier_node->getIdentifier().getFullName());
                }
                else if (const auto * constant_node = node->as<ConstantNode>())
                {
                    collect_positional_argument(*constant_node);
                }
            };
            collect_positional_arguments(query_node_typed.getGroupByNode());
        }

        /// The positions of the projection items are 0-based, and the positional arguments are 1-based.
        auto defer_transformer_expressions_at_position = [&](size_t position, bool is_matcher)
        {
            if (group_by_may_refer_to_any_projection_item)
                return false;

            if (is_matcher)
                return max_group_by_position <= position;

            return !group_by_positions.contains(position + 1);
        };

        bool projection_matchers_expanded = expandProjectionMatchers(query_node_typed, scope, defer_transformer_expressions_at_position);

        if (projection_matchers_expanded)
        {
            projection_with_unexpanded_matchers = std::move(unexpanded_projection);
            window_with_unexpanded_matchers = std::move(unexpanded_window);

            /// The matchers of the other clauses rewrite the `WINDOW` clause before it is restored, see below.
            if (window_with_unexpanded_matchers)
                window_rewrites_to_replay[query_node_ptr];
        }
        else
        {
            /// The copy is not restored, and without matchers the expressions are compared after the expansion as well.
            duplicated_aliases_by_unexpanded_projection_node.clear();
        }

        queries_with_deferred_projection.insert(query_node_ptr);

        if (query_node_typed.isGroupByAll())
        {
            /// GROUP BY ALL keys must be registered as nullable_group_by_keys before the projection is resolved: expand
            /// them from a throwaway resolution, then restore the unresolved projection so it is resolved once below,
            /// after registration. Re-resolving in place would keep the subqueries, which resolveQuery skips as resolved.
            auto unresolved_projection = query_node_typed.getProjectionNode()->clone();
            auto saved_subquery_counter = subquery_counter;
            resolveProjectionExpressionNodeList(query_node_typed.getProjectionNode(), scope);
            expandGroupByAll(query_node_typed);
            query_node_typed.getProjectionNode() = std::move(unresolved_projection);
            /// The discarded resolution must not consume _subquery_N projection names.
            subquery_counter = saved_subquery_counter;

            /** The discarded resolution also consumed the snapshots of the named windows, which are keyed by the
              * window nodes of the discarded projection. Take them again for the restored one, before the `WINDOW`
              * clause is resolved and rewritten by its own `REPLACE` transformers. The projection has no matchers
              * left, so this only takes the snapshots. With matchers, the second expansion below takes them anyway.
              */
            if (!projection_with_unexpanded_matchers)
                expandProjectionMatchers(query_node_typed, scope);
        }
    }

    if (auto & prewhere_node = query_node_typed.getPrewhere())
    {
        // allow_resolve_from_using is disabled during prewhere which changes the identifier resolution behavior.
        // Just disable cache during prewhere instead of having a separate cache namespace for prewhere.
        scope.disableIdentifierCache();

        bool allow_resolve_from_using = scope.allow_resolve_from_using;
        scope.allow_resolve_from_using = false;
        /// PREWHERE columns keep their pre-join types, so they are not promoted to Nullable here.
        bool join_use_nulls = scope.join_use_nulls;
        scope.join_use_nulls = false;
        resolveExpressionNode(prewhere_node, scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
        scope.join_use_nulls = join_use_nulls;
        scope.allow_resolve_from_using = allow_resolve_from_using;

        /** Expressions in PREWHERE with JOIN should not change their type.
          * Example: SELECT * FROM t1 JOIN t2 USING (a) PREWHERE a = 1
          * Column `a` in PREWHERE should be resolved from the left table
          * and should not change its type to Nullable or to the supertype of `a` from t1 and t2.
          * Here's a more complicated example where the column is somewhere inside an expression:
          * SELECT a + 1 as b FROM t1 JOIN t2 USING (id) PREWHERE b = 1
          * The expression `a + 1 as b` in the projection and in PREWHERE should have different `a`.
          */
        prewhere_node = prewhere_node->clone();
        ReplaceColumnsVisitor replace_visitor(scope.join_columns_with_changed_types, scope.context);
        replace_visitor.visit(prewhere_node);

        /// `prewhere_node` was registered for alias removal at line ~1135 when the
        /// identifier was resolved, but the registered pointer is the pre-clone tree
        /// — it is no longer in the query after the clone above. Register the new
        /// clone so the recursive alias removal below reaches its inner aliases.
        /// Without this, `PREWHERE cond` (where `cond` is a projection alias built
        /// from inner aliases like `cond1`, `cond2`) emits an AST where the
        /// projection has `cond1`/`cond2` aliases stripped but `PREWHERE`'s body
        /// retains them — the same alias appearing on two different bodies trips
        /// `MULTIPLE_EXPRESSIONS_FOR_ALIAS` on the remote replica's re-analysis when
        /// the tree is dispatched via `parallel_replicas_local_plan = 0`.
        /// See https://github.com/ClickHouse/ClickHouse/issues/74324.
        scope.aliases.node_to_remove_aliases.push_back(prewhere_node);

        scope.enableIdentifierCache();
    }

    if (query_node_typed.getWhere())
        resolveExpressionNode(query_node_typed.getWhere(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

    if (query_node_typed.hasGroupBy())
        resolveGroupByNode(
            query_node_typed,
            scope,
            /* validate_key_types */ !query_is_group_by_all
                || scope.context->getSettingsRef()[Setting::validate_group_by_all_key_types]);

    /** Now that the GROUP BY keys are registered, expand the matchers of the projection for the second time,
      * so that the expressions produced by their transformers see the Nullable keys. The positional arguments
      * of the following clauses refer to the result. The other clauses were already rewritten by the `REPLACE`
      * transformers in the first expansion and must not be rewritten again.
      */
    if (projection_with_unexpanded_matchers)
    {
        query_node_typed.getProjectionNode() = std::move(projection_with_unexpanded_matchers);

        /** The `REPLACE` transformers of the matchers in `WHERE` and `GROUP BY` rewrote the `WINDOW` clause after
          * the copy was made. They are replayed on the restored clause after the second expansion, so that the window
          * functions of the projection take their snapshots without them, as without `group_by_use_nulls`.
          */
        std::vector<std::unordered_map<std::string, QueryTreeNodePtr>> window_rewrites;
        if (auto replay_it = window_rewrites_to_replay.find(query_node_ptr); replay_it != window_rewrites_to_replay.end())
        {
            window_rewrites = std::move(replay_it->second);
            window_rewrites_to_replay.erase(replay_it);
        }

        /// The named windows are looked up by name, so the mapping has to point to the restored definitions.
        if (window_with_unexpanded_matchers)
        {
            query_node_typed.getWindowNode() = std::move(window_with_unexpanded_matchers);
            scope.window_name_to_window_node.clear();
            for (const auto & window_node : query_node_typed.getWindow().getNodes())
                scope.window_name_to_window_node.emplace(window_node->getAlias(), window_node);
        }

        const auto * previous_query_with_replaced_clauses = query_with_replaced_clauses;
        query_with_replaced_clauses = query_node.get();
        SCOPE_EXIT({ query_with_replaced_clauses = previous_query_with_replaced_clauses; });

        /// The matchers of the projection itself rewrite its following items.
        queries_with_deferred_projection.erase(query_node_ptr);
        expandProjectionMatchers(query_node_typed, scope);
        queries_with_deferred_projection.insert(query_node_ptr);

        for (const auto & window_rewrite : window_rewrites)
            replaceIdentifiersWithTransformerMappings(query_node_typed.getWindowNode(), window_rewrite, {} /*nodes_to_skip*/);
        ++named_windows_generation;
    }

    /** The scope aliases hold copies of the projection expressions made before the first expansion, which resolve
      * their named windows from the `WINDOW` clause as rewritten by the `REPLACE` transformers. Replace the copies
      * of the expressions that carry snapshots of the named windows with copies of the projection items (restored
      * and expanded for the second time, if they had matchers), so that an alias referred to from the following
      * clauses (`QUALIFY`, `ORDER BY`, `LIMIT BY`) resolves to the same expression as the projection item.
      * The snapshots are taken by the first expansion even if the projection has no matchers, when a matcher
      * of another named window rewrites the referenced one. The other aliases are kept as they are.
      * The copies of the expressions with duplicated aliases are compared with the alias definition after the
      * projection is resolved, so they take the snapshots of their projection items too: identical definitions
      * of the alias must stay identical. The copies with matchers are replaced with the copies of the expanded
      * projection items, see `duplicated_aliases_by_unexpanded_projection_node`, and the other copies equal to
      * a projection item take its snapshots.
      */
    std::unordered_set<std::string> visited_alias_names;
    std::vector<bool> replaced_duplicated_aliases;
    /// The expressions with duplicated aliases that are not replaced, by their hash, with the last projection node equal to them.
    std::unordered_map<QueryTreeNodeConstRawPtrWithHash, std::pair<std::vector<size_t>, QueryTreeNodePtr>> duplicated_aliases_by_expression;

    auto for_each_aliased_projection_node = [&](const std::function<void(const QueryTreeNodePtr &)> & callback)
    {
        std::function<void(const QueryTreeNodePtr &)> visit = [&](const QueryTreeNodePtr & node)
        {
            if (node->hasAlias())
                callback(node);

            /// As `QueryExpressionsAliasVisitor`, do not go into lambdas and subqueries.
            auto node_type = node->getNodeType();
            if (node_type == QueryTreeNodeType::LAMBDA || node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
                return;

            for (const auto & child : node->getChildren())
                if (child)
                    visit(child);
        };
        visit(query_node_typed.getProjectionNode());
    };

    auto rebind_projection_aliases = [&](const QueryTreeNodePtr & node)
    {
        if (!projection_alias_definitions.contains(node->getAlias()))
            return;

        if (visited_alias_names.insert(node->getAlias()).second)
        {
            auto it = scope.aliases.alias_name_to_expression_node.find(node->getAlias());
            if (it != scope.aliases.alias_name_to_expression_node.end())
            {
                auto cloned_node = node->clone();
                if (copyNamedWindowSnapshots(node, cloned_node))
                    it->second = std::move(cloned_node);
            }
        }

        auto duplicates_it = duplicated_aliases_by_unexpanded_projection_node.find(node);
        if (duplicates_it == duplicated_aliases_by_unexpanded_projection_node.end())
            return;

        auto & nodes_with_duplicated_aliases = scope.aliases.nodes_with_duplicated_aliases;
        for (size_t index : duplicates_it->second)
        {
            auto cloned_node = node->clone();
            if (copyNamedWindowSnapshots(node, cloned_node))
            {
                nodes_with_duplicated_aliases[index] = std::move(cloned_node);
                replaced_duplicated_aliases[index] = true;
            }
        }
    };

    if (scope.group_by_use_nulls && hasNamedWindowSnapshots())
    {
        const auto & nodes_with_duplicated_aliases = scope.aliases.nodes_with_duplicated_aliases;
        replaced_duplicated_aliases.assign(nodes_with_duplicated_aliases.size(), false);
        for_each_aliased_projection_node(rebind_projection_aliases);

        for (size_t i = 0; i < nodes_with_duplicated_aliases.size(); ++i)
            if (!replaced_duplicated_aliases[i])
                duplicated_aliases_by_expression[nodes_with_duplicated_aliases[i].get()].first.push_back(i);

        if (!duplicated_aliases_by_expression.empty())
        {
            /** Only the projection nodes that carry snapshots are looked up: hashing every aliased node would take
              * a quadratic time for many matcher-expanded expressions, because the hash of a column includes its source.
              * Returns true if the subtree has a node with a snapshot.
              */
            std::function<bool(const QueryTreeNodePtr &, bool)> find_projection_nodes_with_snapshots
                = [&](const QueryTreeNodePtr & node, bool look_up_aliased_nodes)
            {
                bool has_snapshots = named_window_snapshots.contains(node) || lambda_call_window_snapshots.contains(node);

                /// As `for_each_aliased_projection_node`, the aliased nodes inside lambdas and subqueries are not looked up,
                /// but their snapshots are copied by `copyNamedWindowSnapshots` as well.
                auto node_type = node->getNodeType();
                const bool look_up_aliased_children = look_up_aliased_nodes
                    && node_type != QueryTreeNodeType::LAMBDA && node_type != QueryTreeNodeType::QUERY && node_type != QueryTreeNodeType::UNION;

                for (const auto & child : node->getChildren())
                    if (child)
                        has_snapshots |= find_projection_nodes_with_snapshots(child, look_up_aliased_children);

                if (look_up_aliased_nodes && has_snapshots && node->hasAlias())
                {
                    auto it = duplicated_aliases_by_expression.find(node.get());
                    if (it != duplicated_aliases_by_expression.end())
                        it->second.second = node;
                }

                return has_snapshots;
            };
            find_projection_nodes_with_snapshots(query_node_typed.getProjectionNode(), true);

            for (const auto & [_, duplicates] : duplicated_aliases_by_expression)
            {
                const auto & [indices, projection_node] = duplicates;
                if (projection_node)
                    for (size_t index : indices)
                        copyNamedWindowSnapshots(projection_node, nodes_with_duplicated_aliases[index]);
            }
        }

        /** The alias of a projection item may be defined first by a different expression of another clause, which is equal
          * to the item only after it is resolved, as in `WITH count(t.c) OVER w AS cnt SELECT count(t.*) OVER w AS cnt`.
          * The following clauses resolve the alias from that definition, and it has to resolve its named windows
          * as the projection item does. Such expressions cannot be compared node by node, so the definitions of the alias
          * take the snapshots by the names of the windows, unless the projection item refers to a window with different snapshots.
          */
        std::unordered_set<std::string> duplicated_alias_names;
        /// The indices of the expressions with duplicated aliases that are not replaced, by alias.
        std::unordered_map<std::string, std::vector<size_t>> unreplaced_duplicated_aliases_by_name;
        for (size_t i = 0; i < nodes_with_duplicated_aliases.size(); ++i)
        {
            const auto & node_with_duplicated_alias = nodes_with_duplicated_aliases[i];
            if (!node_with_duplicated_alias->hasAlias())
                continue;

            duplicated_alias_names.insert(node_with_duplicated_alias->getAlias());
            if (!replaced_duplicated_aliases[i])
                unreplaced_duplicated_aliases_by_name[node_with_duplicated_alias->getAlias()].push_back(i);
        }

        /// Calls `callback` with the window node and the name of the named window for every window function referring to one.
        std::function<void(const QueryTreeNodePtr &, const std::function<void(const QueryTreeNodePtr &, const String &)> &)> for_each_named_window_reference
            = [&](const QueryTreeNodePtr & node, const std::function<void(const QueryTreeNodePtr &, const String &)> & callback)
        {
            /// The named windows of a subquery are its own.
            auto node_type = node->getNodeType();
            if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
                return;

            if (const auto * function_node = node->as<FunctionNode>(); function_node && function_node->hasWindow())
            {
                const auto & window_node = function_node->getWindowNode();
                String window_name;
                if (const auto * identifier_node = window_node->as<IdentifierNode>())
                    window_name = identifier_node->getIdentifier().getFullName();
                else if (const auto * window_node_typed = window_node->as<WindowNode>())
                    window_name = window_node_typed->getParentWindowName();

                if (!window_name.empty())
                    callback(window_node, window_name);
            }

            for (const auto & child : node->getChildren())
                if (child)
                    for_each_named_window_reference(child, callback);
        };

        std::unordered_set<std::string> aliases_with_copied_snapshots;
        for_each_aliased_projection_node([&](const QueryTreeNodePtr & node)
        {
            const auto & alias = node->getAlias();
            if (projection_alias_definitions.contains(alias) || !duplicated_alias_names.contains(alias) || aliases_with_copied_snapshots.contains(alias))
                return;

            /// An empty snapshot marks a window with different snapshots.
            NamedWindowSnapshotsByName snapshots;
            for_each_named_window_reference(node, [&](const QueryTreeNodePtr & window_node, const String & window_name)
            {
                auto snapshot_it = named_window_snapshots.find(window_node);
                if (snapshot_it == named_window_snapshots.end())
                    return;

                auto [it, inserted] = snapshots.emplace(window_name, snapshot_it->second);
                if (!inserted && it->second && !it->second->isEqual(*snapshot_it->second))
                    it->second = nullptr;
            });

            if (snapshots.empty())
                return;

            aliases_with_copied_snapshots.insert(alias);

            auto take_snapshots = [&](const QueryTreeNodePtr & alias_definition)
            {
                for_each_named_window_reference(alias_definition, [&](const QueryTreeNodePtr & window_node, const String & window_name)
                {
                    auto it = snapshots.find(window_name);
                    if (it != snapshots.end() && it->second && !named_window_snapshots.contains(window_node))
                        named_window_snapshots[window_node] = it->second->clone();
                });
            };

            auto definition_it = scope.aliases.alias_name_to_expression_node.find(alias);
            if (definition_it != scope.aliases.alias_name_to_expression_node.end())
                take_snapshots(definition_it->second);

            if (auto unreplaced_it = unreplaced_duplicated_aliases_by_name.find(alias); unreplaced_it != unreplaced_duplicated_aliases_by_name.end())
                for (size_t index : unreplaced_it->second)
                    take_snapshots(nodes_with_duplicated_aliases[index]);
        });
    }

    if (query_node_typed.hasHaving())
        resolveExpressionNode(query_node_typed.getHaving(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

    if (query_node_typed.hasWindow())
        resolveWindowNodeList(query_node_typed.getWindowNode(), scope);

    if (query_node_typed.hasQualify())
        resolveExpressionNode(query_node_typed.getQualify(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

    if (query_node_typed.hasOrderBy())
    {
        const auto & settings = scope.context->getSettingsRef();

        auto positional_references = getPositionalArgumentsReferences(query_node_typed.getOrderByNode(), scope);
        if (query_node_typed.isOrderByAll())
            positional_references.setAll();
        const QueryTreeNodes positional_projection_nodes = positional_references.required_columns
            ? getProjectionNodesForPositionalArguments(query_node_typed, scope, positional_references)
            : query_node_typed.getProjection().getNodes();

        replaceNodesWithPositionalArguments(query_node_typed.getOrderByNode(), positional_projection_nodes, scope);

        expandOrderByAll(query_node_typed, positional_projection_nodes, settings);
        resolveSortNodeList(query_node_typed.getOrderByNode(), scope);
    }

    if (query_node_typed.hasInterpolate())
    {
        resolveInterpolateColumnsNodeList(query_node_typed.getInterpolate(), scope);

        /// A column of `ORDER BY ... WITH FILL` must not also be an `INTERPOLATE` output: the fill
        /// rows would overwrite the very column they are ordered by. The filling transform checks
        /// this too, but its sort description carries the written name of the column only on some
        /// read paths - over a `Distributed` table the query used to run and answer with the fill
        /// column replaced by the interpolated expression.
        if (query_node_typed.hasOrderBy())
        {
            const auto & interpolate_nodes = query_node_typed.getInterpolate()->as<const ListNode &>().getNodes();

            for (const auto & sort_node : query_node_typed.getOrderBy().getNodes())
            {
                const auto & sort_node_typed = sort_node->as<const SortNode &>();
                if (!sort_node_typed.withFill())
                    continue;

                /// The name of the fill column as it is written in the query. `SortNode::column_name` holds it when
                /// the fill key is written as an identifier, as in `ORDER BY x WITH FILL ... INTERPOLATE (x AS ...)`.
                /// For a positional fill key, as in `ORDER BY 1 WITH FILL ... INTERPOLATE (x AS ...)`, that name is
                /// empty: `replaceNodesWithPositionalArguments` put a clone of the projection expression into the sort
                /// key, along with the projection name of that expression - which is the output name of the column
                /// at that position, its alias if it has one. Node equality is not usable here: an alias to another
                /// column, as `a AS b`, resolves to the same expression as `a` and is still a distinct output column.
                String fill_column_name = sort_node_typed.getColumnName();
                if (fill_column_name.empty())
                {
                    auto sort_expression_it = resolved_expressions.find(sort_node_typed.getExpression());
                    if (sort_expression_it != resolved_expressions.end() && sort_expression_it->second.size() == 1)
                        fill_column_name = sort_expression_it->second.front();

                    /// A projection column of `*` keeps its real name.
                    if (scope.isCaseInsensitiveSyntaxEnabled())
                        fill_column_name = toLowerCopyASCII(fill_column_name);
                }

                if (fill_column_name.empty())
                    continue;

                for (const auto & interpolate_node : interpolate_nodes)
                {
                    const auto & interpolate_node_typed = interpolate_node->as<const InterpolateNode &>();
                    if (fill_column_name == interpolate_node_typed.getExpressionName())
                        throw Exception(
                            ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                            "Column '{}' is participating in ORDER BY expression and can't be INTERPOLATE output",
                            interpolate_node_typed.getExpressionName());
                }
            }
        }
    }

    if (query_node_typed.hasLimitByLimit())
    {
        resolveExpressionNode(query_node_typed.getLimitByLimit(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
        convertLimitOffsetExpression(query_node_typed.getLimitByLimit(), "LIMIT BY LIMIT", scope);
    }

    if (query_node_typed.hasLimitByOffset())
    {
        resolveExpressionNode(query_node_typed.getLimitByOffset(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
        convertLimitOffsetExpression(query_node_typed.getLimitByOffset(), "LIMIT BY OFFSET", scope);
    }

    if (query_node_typed.hasLimitBy())
    {
        auto positional_references = getPositionalArgumentsReferences(query_node_typed.getLimitByNode(), scope);
        if (query_node_typed.isLimitByAll())
            positional_references.setAll();
        const QueryTreeNodes positional_projection_nodes = positional_references.required_columns
            ? getProjectionNodesForPositionalArguments(query_node_typed, scope, positional_references)
            : query_node_typed.getProjection().getNodes();

        replaceNodesWithPositionalArguments(query_node_typed.getLimitByNode(), positional_projection_nodes, scope);

        /// After the positional arguments: the projection expressions `ALL` expands to are not positions.
        expandLimitByAll(query_node_typed, positional_projection_nodes);
    }
    else
    {
        expandLimitByAll(query_node_typed, query_node_typed.getProjection().getNodes());
    }

    if (query_node_typed.hasLimitBy())
        resolveExpressionNodeList(query_node_typed.getLimitByNode(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

    if (query_node_typed.hasLimit())
    {
        resolveExpressionNode(query_node_typed.getLimit(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
        convertLimitOffsetExpression(query_node_typed.getLimit(), "LIMIT", scope);
    }

    if (query_node_typed.hasLimitAfter())
        resolveExpressionNode(query_node_typed.getLimitAfter(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

    if (query_node_typed.hasLimitUntil())
        resolveExpressionNode(query_node_typed.getLimitUntil(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);

    if (query_node_typed.hasOffset())
    {
        resolveExpressionNode(query_node_typed.getOffset(), scope, false /*allow_lambda_expression*/, false /*allow_table_expression*/);
        convertLimitOffsetExpression(query_node_typed.getOffset(), "OFFSET", scope);
    }

    if (scope.group_by_use_nulls)
    {
        queries_with_deferred_projection.erase(query_node_ptr);
        projection_columns = resolveProjectionExpressionNodeList(query_node_typed.getProjectionNode(), scope);
        if (query_node_typed.getProjection().getNodes().empty())
            throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_QUERIED,
                "Empty list of columns in projection. In scope {}",
                scope.scope_node->formatASTForErrorMessage());
    }

    /** Resolve nodes with duplicate aliases.
      * Table expressions cannot have duplicate aliases.
      *
      * Such nodes during scope aliases collection are placed into duplicated array.
      * After scope nodes are resolved, we can compare node with duplicate alias with
      * node from scope alias table.
      */
    /// Whether some alias with conflicting definitions was allowed because it is not used.
    /// Only in that case can two different projection expressions end up with the same column name,
    /// see the renaming of colliding projection columns below.
    bool has_unused_duplicated_aliases = false;

    for (const auto & node_with_duplicated_alias : scope.aliases.nodes_with_duplicated_aliases)
    {
        auto node = node_with_duplicated_alias;
        auto node_alias = node->getAlias();

        /** The alias might have already been removed by another scope's duplicate processing.
          * This happens because when global_with_aliases is copied between scopes,
          * the QueryTreeNodePtr smart pointers reference the same underlying nodes.
          * If a child scope processes a duplicate and removes its alias, the parent scope's
          * reference to the same node will also see the empty alias.
          */
        if (node_alias.empty())
            continue;

        /** Conflicting expressions for an alias are an error only if the alias is actually used:
          * either it was looked up to resolve some identifier, or it names a projection column
          * (and therefore becomes a column name of the result). An alias can also just give a name
          * to a nested expression without being referenced anywhere, e.g. a name of a tuple element in
          * SELECT tuple(1 AS x), tuple(2 AS x)
          * (see the setting enable_named_columns_in_function_tuple), and such queries are valid.
          * If the alias is used, the check below is preserved: whichever expression a reference
          * resolved to, conflicting definitions make the reference ambiguous.
          */
        if (!scope.used_alias_names.contains(node_alias) && !projection_alias_names.contains(node_alias))
        {
            has_unused_duplicated_aliases = true;
            continue;
        }

        resolveExpressionNode(node, scope, true /*allow_lambda_expression*/, true /*allow_table_expression*/);

        bool has_node_in_alias_table = false;

        auto it = scope.aliases.alias_name_to_expression_node.find(node_alias);
        if (it != scope.aliases.alias_name_to_expression_node.end())
        {
            has_node_in_alias_table = true;

            auto original_node = it->second;
            resolveExpressionNode(original_node, scope, true /*allow_lambda_expression*/, true /*allow_table_expression*/);

            bool matched = original_node->isEqual(*node);
            if (!matched)
                /// Table expression could be resolved as scalar subquery,
                /// but for duplicating alias we allow table expression to be returned.
                /// So, check constant node source expression as well.
                if (const auto * constant_node = original_node->as<ConstantNode>())
                    if (const auto & source_expression = constant_node->getSourceExpression())
                        matched = source_expression->isEqual(*node);

            if (!matched)
                throw Exception(ErrorCodes::MULTIPLE_EXPRESSIONS_FOR_ALIAS,
                    "Multiple expressions {} and {} for alias {}. In scope {}",
                    node->formatASTForErrorMessage(),
                    original_node->formatASTForErrorMessage(),
                    node_alias,
                    scope.scope_node->formatASTForErrorMessage());
        }

        it = scope.aliases.alias_name_to_lambda_node.find(node_alias);
        if (it != scope.aliases.alias_name_to_lambda_node.end())
        {
            has_node_in_alias_table = true;

            auto original_node = it->second;
            resolveExpressionNode(original_node, scope, true /*allow_lambda_expression*/, true /*allow_table_expression*/);

            if (!original_node->isEqual(*node))
                throw Exception(ErrorCodes::MULTIPLE_EXPRESSIONS_FOR_ALIAS,
                    "Multiple expressions {} and {} for alias {}. In scope {}",
                    node->formatASTForErrorMessage(),
                    original_node->formatASTForErrorMessage(),
                    node_alias,
                    scope.scope_node->formatASTForErrorMessage());
        }

        if (!has_node_in_alias_table)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Node {} with duplicate alias {} does not exist in alias table. In scope {}",
                node->formatASTForErrorMessage(),
                node_alias,
                scope.scope_node->formatASTForErrorMessage());

        node->removeAlias();
    }

    const bool was_group_by_all = query_node_typed.isGroupByAll();
    expandGroupByAll(query_node_typed);

    /// `GROUP BY ALL` adds the SELECT expressions as grouping keys only here, after
    /// `resolveGroupByNode` already ran its tuple unwrapping and key type validation. So a key like
    /// `tuple(a, b)` is kept as a single key, unlike an explicit `GROUP BY tuple(a, b)` which
    /// `expandTuplesInList` turns into the separate keys `a` and `b`, and none of the expanded keys go
    /// through `validateGroupByKeyType`. Redo both here: otherwise the tuple elements are not
    /// individually available after aggregation, and a later pass such as `OrderByTupleEliminationPass`
    /// (which rewrites `ORDER BY tuple(a, b)` into `ORDER BY a, b`) would reference columns missing from
    /// the aggregated block; and a suspicious key type such as `Variant`/`Dynamic`, which explicit
    /// `GROUP BY` rejects, would be silently accepted. See https://github.com/ClickHouse/ClickHouse/issues/83433.
    if (was_group_by_all)
    {
        expandTuplesInList(query_node_typed.getGroupBy().getNodes(), unwrapNestedTupleKeys(query_node_typed, scope.context));

        /// Only the acceptance check is optional; the tuple expansion above is not.
        if (scope.context->getSettingsRef()[Setting::validate_group_by_all_key_types])
        {
            for (const auto & group_by_elem : query_node_typed.getGroupBy().getNodes())
                validateGroupByKeyType(group_by_elem->getResultType(), scope);
        }
    }

    tryMoveNonAggregateHavingPredicatesToWhere(query_node, scope);

    validateFromClause(query_node);
    validateFilters(query_node);
    validateAggregates(query_node, {.group_by_use_nulls = scope.group_by_use_nulls});

    for (const auto & column : projection_columns)
    {
        if (isNotCreatable(column.type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Invalid projection column with type {}. In scope {}",
                column.type->getName(),
                scope.scope_node->formatASTForErrorMessage());
    }

    /** WINDOW section can be safely removed, because WINDOW section can only provide window definition to window functions.
      *
      * Example: SELECT count(*) OVER w FROM test_table WINDOW w AS (PARTITION BY id);
      */
    query_node_typed.getWindow().getNodes().clear();

    /// Remove aliases from expression and lambda nodes.
    ///
    /// `node_to_remove_aliases` holds nodes that were registered during identifier
    /// resolution as alias references (deep clones of alias bodies) plus nodes that
    /// directly carry aliases. The recursive walk clears aliases on the descendants
    /// of clones too — those descendants are themselves clones of nested alias
    /// references and are not separately registered.

    for (auto & node : scope.aliases.node_to_remove_aliases)
        removeAliasesRecursive(node);

    for (auto & [_, node] : scope.aliases.alias_name_to_expression_node)
        node->removeAlias();

    for (auto & [_, node] : scope.aliases.alias_name_to_lambda_node)
        node->removeAlias();

    /// Nested aliases can repeat between different projection expressions
    /// (SELECT tuple(1 AS x), tuple(2 AS x) -- see the check for duplicated aliases above),
    /// and the column name of an expression is built using the aliases of its subexpressions,
    /// so different constant projection expressions can end up with the same column name.
    /// Columns with identical names must have identical structure in a Block, so such columns
    /// are renamed by appending a numeric suffix. The renaming applies only to a query that has
    /// repeated aliases of nested expressions, and only to collisions between unequal constants,
    /// so no previously working query changes its column names, and a collision that was an error
    /// before (e.g. WITH 3 AS "1" SELECT 1, "1") still throws AMBIGUOUS_COLUMN_NAME.
    /// Other collisions (e.g. same-named columns of joined tables) keep the historical behavior.
    if (has_unused_duplicated_aliases)
    {
        const auto & projection_nodes = query_node_typed.getProjection().getNodes();
        if (projection_nodes.size() == projection_columns.size())
        {
            std::unordered_map<std::string, size_t> name_to_first_position;
            std::unordered_set<std::string> projection_column_names;
            for (const auto & projection_column : projection_columns)
                projection_column_names.insert(projection_column.name);

            for (size_t i = 0; i < projection_columns.size(); ++i)
            {
                auto [it, inserted] = name_to_first_position.emplace(projection_columns[i].name, i);
                if (inserted)
                    continue;

                const auto & first_column = projection_columns[it->second];
                const auto * first_constant = projection_nodes[it->second]->as<ConstantNode>();
                const auto * current_constant = projection_nodes[i]->as<ConstantNode>();

                bool need_rename = false;
                if (first_constant && current_constant)
                {
                    need_rename = !projection_columns[i].type->equals(*first_column.type)
                        || first_constant->getValue() != current_constant->getValue();
                }
                else if (projection_nodes[it->second]->getNodeType() != QueryTreeNodeType::COLUMN
                    || projection_nodes[i]->getNodeType() != QueryTreeNodeType::COLUMN)
                {
                    /// Unequal non-constant expressions can also collide on the column name when the name
                    /// is built from repeated element names, e.g. SELECT tuple(a AS x), tuple(b AS x).
                    /// They can become constants of different values during planning (e.g. when the source
                    /// columns are constant), and columns with identical names must have identical structure
                    /// in a Block. Collisions between two plain columns (e.g. same-named columns of joined
                    /// tables) keep the historical behavior and are not renamed.
                    need_rename = !projection_nodes[it->second]->isEqual(
                        *projection_nodes[i], IQueryTreeNode::CompareOptions{.compare_aliases = false});
                }

                if (!need_rename)
                    continue;

                size_t suffix = 1;
                std::string new_name;
                do
                {
                    new_name = fmt::format("{}_{}", projection_columns[i].name, suffix);
                    ++suffix;
                } while (!projection_column_names.emplace(new_name).second);

                projection_columns[i].name = std::move(new_name);
            }
        }
    }

    query_node_typed.resolveProjectionColumns(std::move(projection_columns));
}

void QueryAnalyzer::resolveUnion(const QueryTreeNodePtr & union_node, IdentifierResolveScope & scope)
{
    auto & union_node_typed = union_node->as<UnionNode &>();

    if (union_node_typed.isResolved())
        return;

    auto & queries_nodes = union_node_typed.getQueries().getNodes();

    auto reads_working_table = [](const QueryTreeNodePtr & query_node, const StoragePtr & storage, const StoragePtr & settled_storage)
    {
        return isStorageUsedInTree(storage, query_node.get()) || (settled_storage && isStorageUsedInTree(settled_storage, query_node.get()));
    };

    std::optional<RecursiveCTETable> recursive_cte_table;
    TableNodePtr recursive_cte_table_node;
    std::optional<String> duplicate_column_name;

    if (union_node_typed.isCTE() && union_node_typed.isRecursiveCTE())
    {
        auto & non_recursive_query = queries_nodes[0];
        bool non_recursive_query_is_query_node = non_recursive_query->getNodeType() == QueryTreeNodeType::QUERY;
        auto & non_recursive_query_mutable_context = non_recursive_query_is_query_node ? non_recursive_query->as<QueryNode &>().getMutableContext()
            :  non_recursive_query->as<UnionNode &>().getMutableContext();

        IdentifierResolveScope & non_recursive_subquery_scope = createIdentifierResolveScope(non_recursive_query, &scope /*parent_scope*/);
        non_recursive_subquery_scope.subquery_depth = scope.subquery_depth + 1;

        if (non_recursive_query_is_query_node)
            resolveQuery(non_recursive_query, non_recursive_subquery_scope);
        else
            resolveUnion(non_recursive_query, non_recursive_subquery_scope);

        /// The seed (non-recursive) term of a recursive CTE cannot be correlated to an outer
        /// scope either: the whole union is lowered to ReadFromRecursiveCTEStep and re-run with
        /// only the temporary CTE table injected, so there is no mechanism to supply an outer-scope
        /// binding to the seed. Reject it here for the same reason as a correlated recursive member.
        bool non_recursive_query_is_correlated = non_recursive_query_is_query_node
            ? non_recursive_query->as<QueryNode &>().isCorrelated()
            : non_recursive_query->as<UnionNode &>().isCorrelated();
        if (non_recursive_query_is_correlated)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Recursive CTE '{}' cannot be correlated. In scope {}",
                union_node_typed.getCTEName(),
                scope.scope_node->formatASTForErrorMessage());

        auto temporary_table_columns = non_recursive_query_is_query_node
            ? non_recursive_query->as<QueryNode &>().getProjectionColumns()
            : non_recursive_query->as<UnionNode &>().computeProjectionColumns();

        /// Every union in WITH RECURSIVE gets here, also one that does not read itself and repeats a column name.
        /// The working table needs unique names, so repeated ones are renamed, and rejected below if it is read.
        UnorderedSetWithMemoryTracking<String> temporary_table_column_names;
        UnorderedMapWithMemoryTracking<String, size_t> last_suffix_by_name;
        for (auto & column : temporary_table_columns)
        {
            if (temporary_table_column_names.insert(column.name).second)
                continue;

            if (!duplicate_column_name)
                duplicate_column_name = column.name;

            String unique_name;
            size_t & suffix = last_suffix_by_name[column.name];
            do
            {
                ++suffix;
                unique_name = fmt::format("{}_{}", column.name, suffix);
            } while (!temporary_table_column_names.insert(unique_name).second);
            column.name = std::move(unique_name);
        }

        /// USING KEY: key columns must be a subset of the CTE projection columns.
        auto throw_key_not_in_projection = [&](const String & key_column_name)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Recursive CTE {} USING KEY column {} is not present in the non-recursive subquery projection",
                union_node_typed.getCTEName(),
                key_column_name);
        };

        if (!scope.isCaseInsensitiveSyntaxEnabled())
        {
            for (const auto & key_column_name : union_node_typed.getRecursiveCTEKeyColumns())
                if (!std::ranges::contains(temporary_table_columns, key_column_name, &NameAndTypePair::name))
                    throw_key_not_in_projection(key_column_name);
        }
        else
        {
            /// A key is lower-cased and a projection column from `*` has its real name: use the real name.
            Names corrected_key_columns = union_node_typed.getRecursiveCTEKeyColumns();
            bool key_columns_corrected = false;
            for (auto & key_column_name : corrected_key_columns)
            {
                auto real_name = CaseInsensitiveResolution::findUniqueNameIgnoringCase(
                    key_column_name, temporary_table_columns, scope, &NameAndTypePair::name);
                if (!real_name)
                    throw_key_not_in_projection(key_column_name);

                key_column_name = std::move(*real_name);
                key_columns_corrected = true;
            }

            if (key_columns_corrected)
                union_node_typed.setRecursiveCTEKeyColumns(std::move(corrected_key_columns));
        }

        /// Column types are determined by iteratively applying `getLeastSupertype` across the non-recursive
        /// and recursive sides until the types stabilize (or until the configured limit of widening steps).
        /// Each widening step requires re-resolving the recursive queries with the new column types,
        /// so we save clones of the unresolved recursive queries up-front and reuse them on each pass.
        const size_t max_widening_steps = non_recursive_query_mutable_context->getSettingsRef()[Setting::recursive_cte_max_steps_in_type_inference];

        std::vector<QueryTreeNodePtr> original_recursive_queries;
        for (size_t i = 1; i < queries_nodes.size(); ++i)
            original_recursive_queries.push_back(queries_nodes[i]->clone());

        TemporaryTableHolderPtr final_temporary_table_holder;
        StoragePtr final_temporary_table_storage;
        TemporaryTableHolderPtr final_settled_table_holder;
        StoragePtr final_settled_table_storage;

        auto resolve_recursive_queries_with_current_types = [&]
        {
            auto temporary_table_holder = std::make_shared<TemporaryTableHolder>(
                non_recursive_query_mutable_context,
                ColumnsDescription{NamesAndTypesList{temporary_table_columns.begin(), temporary_table_columns.end()}},
                ConstraintsDescription{},
                nullptr /*query*/,
                true /*create_for_global_subquery*/);
            auto temporary_table_storage = temporary_table_holder->getTable();

            recursive_cte_table_node = std::make_shared<TableNode>(temporary_table_storage, non_recursive_query_mutable_context);
            recursive_cte_table_node->setTemporaryTableName(union_node_typed.getCTEName());
            recursive_cte_table_node->setIsRecursiveCTETable(true);

            /// USING KEY: additionally expose the accumulated keyed state (one row per key)
            /// to the recursive members as the `<cte_name>_settled` table.
            TemporaryTableHolderPtr settled_table_holder;
            StoragePtr settled_table_storage;
            TableNodePtr settled_table_node;
            if (union_node_typed.hasRecursiveCTEKeyColumns())
            {
                settled_table_holder = std::make_shared<TemporaryTableHolder>(
                    non_recursive_query_mutable_context,
                    ColumnsDescription{NamesAndTypesList{temporary_table_columns.begin(), temporary_table_columns.end()}},
                    ConstraintsDescription{},
                    nullptr /*query*/,
                    true /*create_for_global_subquery*/);
                settled_table_storage = settled_table_holder->getTable();

                settled_table_node = std::make_shared<TableNode>(settled_table_storage, non_recursive_query_mutable_context);
                settled_table_node->setTemporaryTableName(union_node_typed.getCTEName() + "_settled");
                /// The accumulated state changes on every step of the recursion, as the working table does.
                settled_table_node->setIsRecursiveCTETable(true);
            }

            /// Scalar subqueries and `EXISTS` reading these tables cannot be folded during analysis.
            size_t previous_keyed_recursive_cte_tables_size = keyed_recursive_cte_tables_in_resolve_process.size();
            SCOPE_EXIT({ keyed_recursive_cte_tables_in_resolve_process.resize(previous_keyed_recursive_cte_tables_size); });
            if (settled_table_storage)
            {
                keyed_recursive_cte_tables_in_resolve_process.emplace_back(temporary_table_storage, union_node_typed.getCTEName());
                keyed_recursive_cte_tables_in_resolve_process.emplace_back(settled_table_storage, union_node_typed.getCTEName() + "_settled");
            }

            for (size_t i = 1; i < queries_nodes.size(); ++i)
            {
                auto & query_node = queries_nodes[i];

                IdentifierResolveScope & subquery_scope = createIdentifierResolveScope(query_node, &scope /*parent_scope*/);
                subquery_scope.expression_argument_name_to_node[union_node_typed.getCTEName()] = recursive_cte_table_node;
                if (settled_table_node)
                    subquery_scope.expression_argument_name_to_node[union_node_typed.getCTEName() + "_settled"] = settled_table_node;

                auto query_node_type = query_node->getNodeType();
                if (query_node_type == QueryTreeNodeType::QUERY)
                    resolveQuery(query_node, subquery_scope);
                else if (query_node_type == QueryTreeNodeType::UNION)
                    resolveUnion(query_node, subquery_scope);
                else
                    throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                        "UNION unsupported node {}. In scope {}",
                        query_node->formatASTForErrorMessage(),
                        scope.scope_node->formatASTForErrorMessage());

                /// A recursive CTE is planned as a fixed-point over a temporary table, so it has no
                /// per-call-site substitution mechanism and cannot be correlated to an outer scope.
                /// If resolution bound an identifier to an outer table expression, the resulting
                /// ColumnNode's source is not part of this subquery and produces a dangling source
                /// node later during planning (LOGICAL_ERROR in ColumnNode::getColumnSource).
                bool is_correlated = query_node->as<QueryNode>()
                    ? query_node->as<QueryNode>()->isCorrelated()
                    : query_node->as<UnionNode>()->isCorrelated();
                if (is_correlated)
                    throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                        "Recursive CTE '{}' cannot be correlated. In scope {}",
                        union_node_typed.getCTEName(),
                        scope.scope_node->formatASTForErrorMessage());

                /// A materialized CTE referenced from a recursive member is materialized once, before the recursion
                /// starts, while the working table (and the `<cte_name>_settled` table of `USING KEY`) of this
                /// recursive CTE is still empty, so it cannot read either of them: fail instead of snapshotting an
                /// empty table. Checked after every widening pass, because a later pass would otherwise report a
                /// schema mismatch of the materialized CTE instead.
                traverseQueryTree(query_node, Everything{}, [&](const QueryTreeNodePtr & node)
                {
                    auto * table_node = node->as<TableNode>();
                    if (!table_node || !table_node->isMaterializedCTE())
                        return;

                    const auto * materialized_subquery = table_node->getMaterializedCTESubquery().get();
                    if (isStorageUsedInTree(temporary_table_storage, materialized_subquery)
                        || (settled_table_storage && isStorageUsedInTree(settled_table_storage, materialized_subquery)))
                        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                            "Materialized CTE '{}' cannot read recursive CTE '{}' from its recursive member. In scope {}",
                            table_node->getMaterializedCTE()->cte_name,
                            union_node_typed.getCTEName(),
                            scope.scope_node->formatASTForErrorMessage());
                });
            }

            final_temporary_table_holder = std::move(temporary_table_holder);
            final_temporary_table_storage = std::move(temporary_table_storage);
            final_settled_table_holder = std::move(settled_table_holder);
            final_settled_table_storage = std::move(settled_table_storage);
        };

        auto merge_into_working_table_types = [&](const QueryTreeNodePtr & query_node)
        {
            NamesAndTypes projection;
            if (auto * qn = query_node->as<QueryNode>())
                projection = qn->getProjectionColumns();
            else if (auto * un = query_node->as<UnionNode>())
                projection = un->computeProjectionColumns();

            bool types_changed = false;
            for (size_t col = 0; col < temporary_table_columns.size() && col < projection.size(); ++col)
            {
                DataTypes types_to_merge = {temporary_table_columns[col].type, projection[col].type};
                auto merged_type = getLeastSupertype(types_to_merge);
                if (!merged_type->equals(*temporary_table_columns[col].type))
                {
                    temporary_table_columns[col].type = merged_type;
                    types_changed = true;
                }
            }
            return types_changed;
        };

        /// Initial resolve with column types from the non-recursive query.
        resolve_recursive_queries_with_current_types();

        /// A union that does not read itself keeps the column types of an ordinary union.
        bool reads_itself = false;
        for (size_t i = 1; i < queries_nodes.size() && !reads_itself; ++i)
            reads_itself = reads_working_table(queries_nodes[i], final_temporary_table_storage, final_settled_table_storage);

        /// The queries that do not read the working table run once with the first one, so they also set its types.
        bool seed_types_changed = false;
        if (reads_itself)
        {
            for (size_t i = 1; i < queries_nodes.size(); ++i)
                if (!reads_working_table(queries_nodes[i], final_temporary_table_storage, final_settled_table_storage)
                    && merge_into_working_table_types(queries_nodes[i]))
                    seed_types_changed = true;
        }

        if (seed_types_changed)
        {
            for (size_t i = 1; i < queries_nodes.size(); ++i)
                queries_nodes[i] = original_recursive_queries[i - 1]->clone();

            resolve_recursive_queries_with_current_types();
        }

        /// Iteratively widen column types via getLeastSupertype, re-resolving the recursive queries each time.
        for (size_t step = 0; reads_itself && step < max_widening_steps; ++step)
        {
            bool types_changed = false;
            for (size_t i = 1; i < queries_nodes.size(); ++i)
                if (merge_into_working_table_types(queries_nodes[i]))
                    types_changed = true;

            if (!types_changed)
                break;

            for (size_t i = 1; i < queries_nodes.size(); ++i)
                queries_nodes[i] = original_recursive_queries[i - 1]->clone();

            resolve_recursive_queries_with_current_types();
        }

        recursive_cte_table.emplace(std::move(final_temporary_table_holder), std::move(final_temporary_table_storage), std::move(temporary_table_columns));
        recursive_cte_table->key_columns = union_node_typed.getRecursiveCTEKeyColumns();
        recursive_cte_table->settled_holder = std::move(final_settled_table_holder);
        recursive_cte_table->settled_storage = std::move(final_settled_table_storage);
    }

    size_t queries_nodes_size = queries_nodes.size();
    for (size_t i = recursive_cte_table.has_value() ? queries_nodes_size : 0; i < queries_nodes_size; ++i)
    {
        auto & query_node = queries_nodes[i];

        IdentifierResolveScope & subquery_scope = createIdentifierResolveScope(query_node, &scope /*parent_scope*/);

        auto query_node_type = query_node->getNodeType();

        if (query_node_type == QueryTreeNodeType::QUERY)
        {
            resolveQuery(query_node, subquery_scope);
        }
        else if (query_node_type == QueryTreeNodeType::UNION)
        {
            resolveUnion(query_node, subquery_scope);
        }
        else
        {
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "UNION unsupported node {}. In scope {}",
                query_node->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());
        }
    }

    /// With USING KEY, reading the accumulated state `<cte_name>_settled` from a recursive member
    /// is a self-reference too, even if the working table itself is not read.
    bool is_recursive_cte = recursive_cte_table
        && (isStorageUsedInTree(recursive_cte_table->storage, union_node.get())
            || (recursive_cte_table->settled_storage && isStorageUsedInTree(recursive_cte_table->settled_storage, union_node.get())));

    if (is_recursive_cte)
    {
        if (duplicate_column_name)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Recursive CTE '{}' has more than one column named '{}'. In scope {}",
                union_node_typed.getCTEName(),
                *duplicate_column_name,
                scope.scope_node->formatASTForErrorMessage());

        if (union_node_typed.getUnionMode() != SelectUnionMode::UNION_ALL)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Recursive CTE subquery {} with {} union mode is unsupported, only UNION ALL union mode is supported",
            union_node_typed.formatASTForErrorMessage(),
            toString(union_node_typed.getUnionMode()));

        /// The recursive evaluation itself cannot be materialized.
        if (union_node_typed.isMaterialized())
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "MATERIALIZED is not supported for the recursive CTE '{}' itself in recursive WITH. In scope {}",
                union_node_typed.getCTEName(),
                scope.scope_node->formatASTForErrorMessage());

        auto & is_recursive_query = recursive_cte_table->is_recursive_query;
        is_recursive_query.assign(queries_nodes_size, false);
        for (size_t i = 1; i < queries_nodes_size; ++i)
            is_recursive_query[i] = reads_working_table(queries_nodes[i], recursive_cte_table->storage, recursive_cte_table->settled_storage);

        /// Materialized CTEs referenced from the recursive members are read once per recursion step, so they
        /// must stay materialized even with a single reference site; otherwise `inlineMaterializedCTEIfNeeded`
        /// would inline them and the subquery would be re-executed on every step. The non-recursive term is
        /// executed once, so a materialized CTE referenced only from it is not affected.
        for (size_t i = 1; i < queries_nodes_size; ++i)
        {
            if (!is_recursive_query[i])
                continue;

            traverseQueryTree(queries_nodes[i], Everything{}, [&](const QueryTreeNodePtr & node)
            {
                auto * table_node = node->as<TableNode>();
                if (table_node && table_node->isMaterializedCTE())
                    table_node->getMaterializedCTE()->is_referenced_from_recursive_cte_member = true;
            });
        }

        /// With USING KEY, a produced row is propagated only when it differs from the accumulated row of its
        /// key, and the comparison is `IColumn::compareAt`, which cannot establish equality for every type:
        /// `ColumnAggregateFunction::compareAt` reports every pair of states as equal, so a row whose aggregate
        /// state changed would be dropped and the recursion would stop early with a wrong result. Reject such
        /// column types, including when nested in a container type or possible at run time in `Dynamic` or `JSON`.
        if (!recursive_cte_table->key_columns.empty())
        {
            for (const auto & column : recursive_cte_table->columns)
            {
                if (!canCompareValuesForEquality(column.type))
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Column {} of recursive CTE {} with USING KEY has type {}, whose values cannot be compared for "
                        "equality, so changes to them would not be detected. Keep a comparable value instead, "
                        "for example the result of `finalizeAggregation`. In scope {}",
                        column.name,
                        union_node_typed.getCTEName(),
                        column.type->getName(),
                        scope.scope_node->formatASTForErrorMessage());
            }
        }

        union_node_typed.setRecursiveCTETable(std::move(*recursive_cte_table));
    }
    else if (union_node_typed.hasRecursiveCTEKeyColumns())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "USING KEY is specified for CTE {} but the CTE is not recursive (it does not reference itself)",
            union_node_typed.getCTEName());
    }
}

}
