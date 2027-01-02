#include <Planner/Utils.h>

#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>

#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/TimezoneMixin.h>
#include <DataTypes/transformTypesRecursively.h>
#include <DataTypes/TypeTree.h>

#include <Columns/getLeastSuperColumn.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>

#include <IO/WriteBufferFromString.h>

#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/indexHint.h>

#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>

#include <Storages/StorageAlias.h>
#include <Storages/StorageDummy.h>

#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionContainsColumnMatcher.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>

#include <Analyzer/Utils.h>
#include <Analyzer/traverseQueryTree.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Passes/QueryAnalysisPass.h>
#include <Analyzer/Passes/LogicalExpressionOptimizerPass.h>

#include <Common/DateLUTImpl.h>
#include <Core/Settings.h>

#include <Planner/CollectSets.h>
#include <Planner/CollectTableExpressionData.h>
#include <Planner/PlannerActionsVisitor.h>

#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <deque>
#include <unordered_map>

namespace DB
{
namespace Setting
{
    extern const SettingsString additional_result_filter;
    extern const SettingsBool analyzer_compatibility_apply_final_to_all_joined_tables;
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsUInt64 max_bytes_to_read;
    extern const SettingsUInt64 max_bytes_to_read_leaf;
    extern const SettingsSeconds max_estimated_execution_time;
    extern const SettingsUInt64 max_execution_speed;
    extern const SettingsUInt64 max_execution_speed_bytes;
    extern const SettingsSeconds max_execution_time;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_rows_to_read;
    extern const SettingsUInt64 max_rows_to_read_leaf;
    extern const SettingsUInt64 min_execution_speed;
    extern const SettingsUInt64 min_execution_speed_bytes;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsOverflowMode read_overflow_mode;
    extern const SettingsOverflowMode read_overflow_mode_leaf;
    extern const SettingsSeconds timeout_before_checking_execution_speed;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsBool use_variant_as_common_type;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int UNION_ALL_RESULT_STRUCTURES_MISMATCH;
    extern const int INTERSECT_OR_EXCEPT_RESULT_STRUCTURES_MISMATCH;
}

String dumpQueryPlan(const QueryPlan & query_plan)
{
    WriteBufferFromOwnString query_plan_buffer;
    query_plan.explainPlan(query_plan_buffer, ExplainPlanOptions{true, true, true, true});

    return query_plan_buffer.str();
}

String dumpQueryPipeline(const QueryPlan & query_plan)
{
    QueryPlan::ExplainPipelineOptions explain_pipeline;
    WriteBufferFromOwnString query_pipeline_buffer;
    query_plan.explainPipeline(query_pipeline_buffer, explain_pipeline);

    return query_pipeline_buffer.str();
}

Block buildCommonHeaderForUnion(
    const SharedHeaders & queries_headers,
    SelectUnionMode union_mode,
    bool use_variant_as_common_type,
    const UnionNode * union_node)
{
    size_t num_selects = queries_headers.size();
    Block common_header = *queries_headers.front();
    size_t columns_size = common_header.columns();

    for (size_t query_number = 1; query_number < num_selects; ++query_number)
    {
        int error_code = 0;

        if (union_mode == SelectUnionMode::UNION_DEFAULT ||
            union_mode == SelectUnionMode::UNION_ALL ||
            union_mode == SelectUnionMode::UNION_DISTINCT)
            error_code = ErrorCodes::UNION_ALL_RESULT_STRUCTURES_MISMATCH;
        else
            error_code = ErrorCodes::INTERSECT_OR_EXCEPT_RESULT_STRUCTURES_MISMATCH;

        if (queries_headers.at(query_number)->columns() != columns_size)
            throw Exception(error_code,
                            "Different number of columns in {} elements: {} and {}",
                            toString(union_mode),
                            common_header.dumpNames(),
                            queries_headers[query_number]->dumpNames());
    }

    NamesAndTypes declared_columns;
    if (union_node)
    {
        declared_columns = union_node->computeProjectionColumns();
        if (declared_columns.size() != columns_size)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "The plan of {} has {} columns, but the query tree has {}",
                            toString(union_mode),
                            columns_size,
                            declared_columns.size());
    }

    VectorWithMemoryTracking<const ColumnWithTypeAndName *> columns(num_selects);

    for (size_t column_number = 0; column_number < columns_size; ++column_number)
    {
        for (size_t i = 0; i < num_selects; ++i)
            columns[i] = &queries_headers[i]->getByPosition(column_number);

        ColumnWithTypeAndName & result_element = common_header.getByPosition(column_number);
        result_element = union_node ? getSuperColumn(columns, declared_columns[column_number].type)
                                    : getLeastSuperColumn(columns, use_variant_as_common_type);
    }

    return common_header;
}

namespace
{

/// `equals` ignores a `Decimal` precision and a captured time zone, which a CAST between `equals` types only relabels;
/// a leaf that differs in anything else, `JSON` included (its CAST can re-parse the values), keeps the branch's type
/// for the whole column.
DataTypePtr adoptCommonLeaf(const DataTypePtr & left, const DataTypePtr & right)
{
    if (WhichDataType(left).isDateTimeOrDateTime64())
    {
        const auto * left_zone = dynamic_cast<const TimezoneMixin *>(left.get());
        const auto * right_zone = dynamic_cast<const TimezoneMixin *>(right.get());
        if (left->getName() == right->getName() && left_zone && right_zone
            && left_zone->getTimeZone().getTimeZone() == right_zone->getTimeZone().getTimeZone())
            return left;
        return right->equals(*left) ? right : nullptr;
    }
    if (isDecimal(left))
        return left->getName() == right->getName() ? left : (right->equals(*left) ? right : nullptr);
    return left->getName() == right->getName() ? left : nullptr;
}

/// A CAST between two `Variant` types matches their alternatives by name.
bool changesVariant(const DataTypePtr & branch_type, const DataTypePtr & target_type)
{
    if (branch_type.get() == target_type.get())
        return false;
    if (isVariant(branch_type))
        return true;
    for (size_t i = 0; i < branch_type->getNumberOfChildren(); ++i)
        if (changesVariant(branch_type->getChild(i), target_type->getChild(i)))
            return true;
    return false;
}

DataTypePtr getBranchTargetType(const DataTypePtr & branch_type, const DataTypePtr & common_type)
{
    auto target = replaceNestedTypesInPair(branch_type, common_type, adoptCommonLeaf);
    return target && !changesVariant(branch_type, target) ? target : branch_type;
}

/// Collect a type together with all its nested types, in pre-order.
DataTypes flattenTypeTree(const DataTypePtr & type)
{
    DataTypes result;
    forEachInTypeTree(*type, [&](const IDataType & node) { result.push_back(node.getPtr()); });
    return result;
}

/// IDataType::equals() ignores the canUnsignedBeSigned flag of DataTypeUInt64. A CAST converts a whole
/// column, so it cannot drop the flag on one nested type and add it on another.
bool convertingToCommonHeaderOnlyStripsSupertypeFlags(const DataTypePtr & branch_type, const DataTypePtr & target_type)
{
    /// Anything equals() can see is already converted by makeConvertingActions.
    if (!branch_type->equals(*target_type))
        return false;

    DataTypes branch_types = flattenTypeTree(branch_type);
    DataTypes target_types = flattenTypeTree(target_type);
    if (branch_types.size() != target_types.size())
        return false;

    bool strips = false;
    bool adds = false;
    for (size_t i = 0; i < branch_types.size(); ++i)
    {
        const bool branch_flagged = isUInt64ThatCanBeInt64(branch_types[i]);
        const bool target_flagged = isUInt64ThatCanBeInt64(target_types[i]);
        strips |= branch_flagged && !target_flagged;
        adds |= target_flagged && !branch_flagged;
    }

    return strips && !adds;
}

}

void addConvertingToCommonHeaderActionsIfNeeded(
    VectorWithMemoryTracking<std::unique_ptr<QueryPlan>> & query_plans,
    const Block & union_common_header,
    SharedHeaders & query_plans_headers,
    ContextPtr context)
{
    size_t queries_size = query_plans.size();
    for (size_t i = 0; i < queries_size; ++i)
    {
        auto & query_node_plan = query_plans[i];
        const auto & plan_header = *query_node_plan->getCurrentHeader();

        Block target_header = union_common_header;
        VectorWithMemoryTracking<size_t> positions_to_cast;
        if (plan_header.columns() == target_header.columns())
        {
            for (size_t position = 0; position < target_header.columns(); ++position)
            {
                const auto & branch = plan_header.getByPosition(position);
                auto & target = target_header.getByPosition(position);
                if (branch.type.get() == target.type.get() || !branch.type->equals(*target.type))
                    continue;

                /// `blocksHaveEqualStructure` and `makeConvertingActions` do not see the canUnsignedBeSigned flag.
                if (convertingToCommonHeaderOnlyStripsSupertypeFlags(branch.type, target.type))
                {
                    positions_to_cast.push_back(position);
                    continue;
                }

                auto adopted = getBranchTargetType(branch.type, target.type);
                if (adopted.get() != branch.type.get())
                {
                    target.type = adopted;
                    positions_to_cast.push_back(position);
                }
                else
                {
                    target.type = branch.type;
                }
            }
        }

        if (blocksHaveEqualStructure(plan_header, target_header) && positions_to_cast.empty())
            continue;

        auto actions_dag = ActionsDAG::makeConvertingActions(
            plan_header.getColumnsWithTypeAndName(),
            target_header.getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Position,
            context,
            false /*ignore_constant_values*/,
            false /*add_cast_columns*/,
            nullptr /*new_names*/);

        auto & outputs = actions_dag.getOutputs();
        for (size_t position : positions_to_cast)
        {
            const auto & target = target_header.getByPosition(position);
            if (outputs[position]->result_type.get() == target.type.get())
                continue;
            const auto & cast_node = actions_dag.addCast(*outputs[position], target.type, {}, context);
            outputs[position] = &actions_dag.addAlias(cast_node, target.name);
        }

        auto converting_step = std::make_unique<ExpressionStep>(query_node_plan->getCurrentHeader(), std::move(actions_dag));
        converting_step->setStepDescription("Conversion before UNION");
        query_node_plan->addStep(std::move(converting_step));

        query_plans_headers[i] = query_node_plan->getCurrentHeader();
    }
}

ASTPtr queryNodeToSelectQuery(
    const QueryTreeNodePtr & query_node, bool set_subquery_cte_name, ArgumentNameAliases * argument_name_aliases)
{
    auto & query_node_typed = query_node->as<QueryNode &>();

    // In case of cross-replication we don't know what database is used for the table.
    // Each shard will use the default database (in the case of cross-replication shards may have different defaults).
    auto result_ast = query_node_typed.toAST({
        .qualify_indentifiers_with_database = false,
        .set_subquery_cte_name = set_subquery_cte_name,
        .argument_name_aliases = argument_name_aliases
    });

    while (true)
    {
        if (auto * /*select_query*/ _ = result_ast->as<ASTSelectQuery>())
            break;
        if (auto * select_with_union = result_ast->as<ASTSelectWithUnionQuery>())
            result_ast = select_with_union->list_of_selects->children.at(0);
        else if (auto * subquery = result_ast->as<ASTSubquery>())
            result_ast = subquery->children.at(0);
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Query node invalid conversion to select query");
    }

    if (result_ast == nullptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query node invalid conversion to select query");

    return result_ast;
}

namespace
{

/// Within a single `SELECT`'s projection list, strip the alias from any element
/// whose alias duplicates an earlier element's alias but with a different body.
///
/// `SELECT *` over joined subqueries with overlapping column names and
/// `joined_subquery_requires_alias = 0` produces projections like
/// `__table1.name AS name, __table3.name AS name` — the same alias bound to
/// different bodies. The self-shadowing shape `SELECT *, day + 365 AS day`
/// produces `__table3.day AS day, __table3.day + 365 AS day` likewise. Re-resolving
/// the dispatched AST on a remote replica trips `MULTIPLE_EXPRESSIONS_FOR_ALIAS`.
/// Stripping the alias on the later occurrence is safe because the user-visible
/// column names come from the coordinator's projection metadata, not the AST sent
/// to the receiver, and an outer reference to the alias binds to the first
/// occurrence anyway.
///
/// Same-alias-same-body duplicates (e.g. three identical `__table1.v AS v`
/// projections produced by `SELECT td.v, td.k, td.v, tl.v, tl.k, td.v` over a
/// JOIN) are kept intact: stripping their aliases would rename them to
/// `__table1.v` and break position-by-name lookup of the source stream on the
/// receiver, which manifests as `THERE_IS_NO_COLUMN`.
///
/// See https://github.com/ClickHouse/ClickHouse/issues/74324.
void deduplicateProjectionAliases(ASTSelectQuery & select_query)
{
    auto projection_ast = select_query.select();
    if (!projection_ast)
        return;

    std::unordered_map<String, IASTHash> alias_to_first_body_hash;
    for (auto & child : projection_ast->children)
    {
        auto * with_alias = dynamic_cast<ASTWithAlias *>(child.get());
        if (!with_alias)
            continue;
        const auto & alias = with_alias->alias;
        if (alias.empty())
            continue;

        /// `getTreeHash(ignore_aliases=true)` ignores aliases at every level of the
        /// subtree, so it is a body-only hash regardless of what alias is currently
        /// set on this node.
        const auto body_hash = child->getTreeHash(/*ignore_aliases=*/true);
        auto [it, inserted] = alias_to_first_body_hash.emplace(alias, body_hash);
        if (!inserted && it->second != body_hash)
            with_alias->setAlias(String());
    }
}

/// Apply `deduplicateProjectionAliases` to every `SELECT` in the AST, including
/// nested subqueries. Each subquery is its own alias scope and the whole AST is
/// re-analyzed on the remote replica, so the duplicate-alias conflict can occur at
/// any nesting level — not just the top-level `SELECT` that is dispatched.
void deduplicateProjectionAliasesRecursive(const ASTPtr & ast)
{
    if (!ast)
        return;

    if (auto * select_query = ast->as<ASTSelectQuery>())
        deduplicateProjectionAliases(*select_query);

    for (const auto & child : ast->children)
        deduplicateProjectionAliasesRecursive(child);
}

/// Calls of lambdas are already replaced by their bodies, so a call named like a lambda alias visible there is a call of the real
/// function, but the receiver would take it for the lambda. Strips such aliases, returns the functions called in the scope.
NameSet stripAliasesOfLambdasNamedLikeFunctions(const ASTs & scope_nodes, const ContextPtr & context)
{
    NameSet called_functions;
    std::vector<ASTFunction *> aliased_lambdas;

    ASTs nodes_to_visit = scope_nodes;
    while (!nodes_to_visit.empty())
    {
        auto node = std::move(nodes_to_visit.back());
        nodes_to_visit.pop_back();
        if (!node)
            continue;

        if (const auto * table_expression = node->as<ASTTableExpression>())
        {
            /// The text inside a table function can be unresolved, e.g. a query in `view` that calls its own lambda.
            nodes_to_visit.push_back(table_expression->subquery);
            continue;
        }

        if (const auto * select_with_union = node->as<ASTSelectWithUnionQuery>())
        {
            auto operands_context = ApplyWithSubqueryVisitor::getSetOperationContext(
                select_with_union->list_of_selects->children, select_with_union->settings_ast, context);
            called_functions.merge(stripAliasesOfLambdasNamedLikeFunctions(select_with_union->children, operands_context));
            continue;
        }

        if (const auto * select = node->as<ASTSelectQuery>())
        {
            auto select_context = ApplyWithSubqueryVisitor::getSubqueryContext(select->settings(), context);
            auto functions_called_in_select = stripAliasesOfLambdasNamedLikeFunctions(select->children, select_context);
            if (select_context->getSettingsRef()[Setting::enable_global_with_statement])
                called_functions.merge(functions_called_in_select);
            continue;
        }

        if (auto * function = node->as<ASTFunction>())
        {
            if (function->isLambdaFunction())
            {
                if (!function->alias.empty())
                    aliased_lambdas.push_back(function);

                /// The first argument is the list of parameters in the form `tuple(x)`, it is not a call.
                called_functions.merge(stripAliasesOfLambdasNamedLikeFunctions({function->arguments->children.back()}, context));
                continue;
            }

            /// Window functions are not looked up among lambdas.
            if (!function->isWindowFunction())
                called_functions.insert(function->name);
        }

        nodes_to_visit.insert(nodes_to_visit.end(), node->children.begin(), node->children.end());
    }

    for (auto * lambda : aliased_lambdas)
        if (called_functions.contains(lambda->alias))
            lambda->setAlias({});

    return called_functions;
}

struct InjectedAliases
{
    /// Arguments with an alias from `ConvertToASTOptions::argument_name_aliases`, and their functions.
    UnorderedMapWithMemoryTracking<const IAST *, const ASTFunction *> functions;
    /// The `SELECT`s whose names the receiver lower-cases. A nested `SELECT` has its own entry.
    UnorderedSetWithMemoryTracking<const IAST *> case_insensitive_selects;

    bool contains(const IAST * argument) const { return functions.contains(argument); }
    bool isCaseInsensitive(const IAST * select_query) const { return case_insensitive_selects.contains(select_query); }
};

String getReceivedName(const String & name, bool ignore_case)
{
    return ignore_case ? toLowerCopyASCII(name) : name;
}

/// A named `Tuple` is cast by element names if at least one of them matches, and the other elements get default values, so a
/// `tuple` keeps all its aliases or none of them. A column whose name becomes the alias in the receiver does not need it.
void removeInjectedAlias(ASTWithAlias & argument, const InjectedAliases & injected, bool ignore_case)
{
    const auto * function = injected.functions.at(&argument);
    const auto * identifier = dynamic_cast<const ASTIdentifier *>(&argument);
    const bool is_named_after_column = identifier && getReceivedName(identifier->name_parts.back(), ignore_case) == argument.alias;
    argument.setAlias(String());

    if (function->name == "tuple" && !is_named_after_column)
        for (const auto & element : function->arguments->children)
            if (injected.contains(element.get()))
                element->setAlias(String());
}

/// An identifier named after a parameter of an enclosing lambda binds to it before any alias outside that lambda, and an
/// argument name alias inside the lambda with such a name could hide it, so it is removed.
/// `column_names`, if set, gets the column name of each qualified identifier outside nested `SELECT`s.
void collectIdentifierNames(
    const ASTPtr & ast,
    const InjectedAliases & injected,
    bool ignore_case,
    UnorderedSetWithMemoryTracking<String> & names,
    UnorderedSetWithMemoryTracking<String> * column_names,
    const UnorderedSetWithMemoryTracking<String> * lambda_parameters)
{
    if (ast->as<ASTSelectQuery>())
        ignore_case = injected.isCaseInsensitive(ast.get());

    if (const auto * function = ast->as<ASTFunction>();
        function && function->name == "lambda" && function->arguments && function->arguments->children.size() == 2)
    {
        const auto * parameters_tuple = function->arguments->children[0]->as<ASTFunction>();
        if (parameters_tuple && parameters_tuple->name == "tuple" && parameters_tuple->arguments)
        {
            UnorderedSetWithMemoryTracking<String> parameters;
            if (lambda_parameters)
                parameters = *lambda_parameters;
            for (const auto & parameter : parameters_tuple->arguments->children)
                if (const auto * parameter_identifier = parameter->as<ASTIdentifier>())
                    parameters.insert(getReceivedName(parameter_identifier->name(), ignore_case));

            collectIdentifierNames(function->arguments->children[1], injected, ignore_case, names, column_names, &parameters);
            return;
        }
    }

    if (lambda_parameters && injected.contains(ast.get()))
    {
        auto * with_alias = dynamic_cast<ASTWithAlias *>(ast.get());
        if (with_alias && lambda_parameters->contains(getReceivedName(with_alias->alias, ignore_case)))
            removeInjectedAlias(*with_alias, injected, ignore_case);
    }

    if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(ast.get());
        identifier && !(lambda_parameters && lambda_parameters->contains(getReceivedName(identifier->name_parts.front(), ignore_case))))
    {
        names.insert(getReceivedName(identifier->name(), ignore_case));
        if (identifier->compound())
        {
            names.insert(getReceivedName(identifier->name_parts.front(), ignore_case));
            if (column_names)
                column_names->insert(getReceivedName(identifier->name_parts.back(), ignore_case));
        }
    }

    for (const auto & child : ast->children)
    {
        const bool nested_select = child->as<ASTSelectWithUnionQuery>() || child->as<ASTSelectQuery>();
        collectIdentifierNames(child, injected, ignore_case, names, nested_select ? nullptr : column_names, lambda_parameters);
    }
}

/// The nodes of one `SELECT` that have an alias: a subquery's alias is in this scope, the subquery's body is not.
void collectAliasedNodes(
    const ASTPtr & ast,
    bool ignore_case,
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<ASTWithAlias *>> & alias_to_nodes)
{
    if (ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTSelectQuery>())
        return;

    if (auto * with_alias = dynamic_cast<ASTWithAlias *>(ast.get()); with_alias && !with_alias->alias.empty())
        alias_to_nodes[getReceivedName(with_alias->alias, ignore_case)].push_back(with_alias);

    for (const auto & child : ast->children)
        collectAliasedNodes(child, ignore_case, alias_to_nodes);
}

/// Drops an alias written by `ConvertToASTOptions::argument_name_aliases` if the receiver could bind its name to something else: an
/// identifier of the query, a column name read by the top-level `SELECT` (filters pushed into it later drop the table), or another
/// expression of the same `SELECT` with that alias.
void removeConflictingArgumentNameAliases(
    ASTSelectQuery & select_query,
    const InjectedAliases & injected,
    const UnorderedSetWithMemoryTracking<String> & identifier_names)
{
    const bool ignore_case = injected.isCaseInsensitive(&select_query);

    /// Removing an alias changes the hashes of the expressions that contain it, so repeat until nothing is removed.
    while (true)
    {
        UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<ASTWithAlias *>> alias_to_nodes;
        for (const auto & child : select_query.children)
            collectAliasedNodes(child, ignore_case, alias_to_nodes);

        VectorWithMemoryTracking<ASTWithAlias *> to_remove;
        for (const auto & [alias, nodes] : alias_to_nodes)
        {
            auto is_injected = [&](const ASTWithAlias * node) { return injected.contains(node); };
            if (!std::ranges::any_of(nodes, is_injected))
                continue;

            const auto hash = nodes.front()->getTreeHash(/*ignore_aliases=*/false);
            bool conflict = identifier_names.contains(alias)
                || std::ranges::any_of(nodes, [&](const ASTWithAlias * node) { return node->getTreeHash(/*ignore_aliases=*/false) != hash; });
            if (conflict)
                std::ranges::copy_if(nodes, std::back_inserter(to_remove), is_injected);
        }

        if (to_remove.empty())
            break;

        for (auto * node : to_remove)
            removeInjectedAlias(*node, injected, ignore_case);
    }
}

void removeConflictingArgumentNameAliasesRecursive(
    const ASTPtr & ast,
    const InjectedAliases & injected,
    const UnorderedSetWithMemoryTracking<String> & identifier_names)
{
    for (const auto & child : ast->children)
        removeConflictingArgumentNameAliasesRecursive(child, injected, identifier_names);

    if (auto * select_query = ast->as<ASTSelectQuery>())
        removeConflictingArgumentNameAliases(*select_query, injected, identifier_names);
}

}

ASTPtr queryNodeToDistributedSelectQuery(
    const QueryTreeNodePtr & query_node, const std::function<ASTPtr(uint64_t)> & shard_filter_generator)
{
    ArgumentNameAliases argument_name_aliases;

    /// Remove CTEs information from distributed queries.
    /// Now, if cte_name is set for subquery node, AST -> String serialization will only print cte name.
    /// But CTE is defined only for top-level query part, so may not be sent.
    /// Removing cte_name forces subquery to be always printed.
    auto ast = queryNodeToSelectQuery(query_node, /*set_subquery_cte_name=*/false, &argument_name_aliases);

    deduplicateProjectionAliasesRecursive(ast);
    stripAliasesOfLambdasNamedLikeFunctions(ast->children, query_node->as<QueryNode &>().getContext());

    if (!argument_name_aliases.arguments.empty())
    {
        InjectedAliases injected;
        for (const auto & [argument, function] : argument_name_aliases.arguments)
            injected.functions.emplace(argument.get(), function->as<ASTFunction>());
        for (const auto & select_query : argument_name_aliases.case_insensitive_selects)
            injected.case_insensitive_selects.insert(select_query.get());
        const bool ignore_case = injected.isCaseInsensitive(ast.get());

        UnorderedSetWithMemoryTracking<String> identifier_names;
        UnorderedSetWithMemoryTracking<String> top_level_names;
        collectIdentifierNames(ast, injected, ignore_case, identifier_names, &top_level_names, /*lambda_parameters=*/nullptr);
        /// Added to the top-level `WHERE` after this check; the filter of every replica has the same identifiers.
        if (shard_filter_generator)
            if (auto shard_filter = shard_filter_generator(1))
                collectIdentifierNames(shard_filter, injected, ignore_case, top_level_names, &top_level_names, /*lambda_parameters=*/nullptr);

        for (const auto & child : ast->children)
            removeConflictingArgumentNameAliasesRecursive(child, injected, identifier_names);
        top_level_names.insert(identifier_names.begin(), identifier_names.end());
        removeConflictingArgumentNameAliases(ast->as<ASTSelectQuery &>(), injected, top_level_names);
    }

    return ast;
}

namespace
{

StreamLocalLimits getLimitsForStorage(const Settings & settings, const SelectQueryOptions & options)
{
    StreamLocalLimits limits;
    limits.mode = LimitsMode::LIMITS_TOTAL;
    limits.size_limits = SizeLimits(settings[Setting::max_rows_to_read], settings[Setting::max_bytes_to_read], settings[Setting::read_overflow_mode]);
    limits.speed_limits.max_execution_time = settings[Setting::max_execution_time];
    limits.timeout_overflow_mode = settings[Setting::timeout_overflow_mode];

    /** Quota and minimal speed restrictions are checked on the initiating server of the request, and not on remote servers,
      *  because the initiating server has a summary of the execution of the request on all servers.
      *
      * But limits on data size to read and maximum execution time are reasonable to check both on initiator and
      *  additionally on each remote server, because these limits are checked per block of data processed,
      *  and remote servers may process way more blocks of data than are received by initiator.
      *
      * The limits to throttle maximum execution speed is also checked on all servers.
      */
    if (options.to_stage == QueryProcessingStage::Complete)
    {
        limits.speed_limits.min_execution_rps = settings[Setting::min_execution_speed];
        limits.speed_limits.min_execution_bps = settings[Setting::min_execution_speed_bytes];
    }

    limits.speed_limits.max_execution_rps = settings[Setting::max_execution_speed];
    limits.speed_limits.max_execution_bps = settings[Setting::max_execution_speed_bytes];
    limits.speed_limits.timeout_before_checking_execution_speed = settings[Setting::timeout_before_checking_execution_speed];
    limits.speed_limits.max_estimated_execution_time = settings[Setting::max_estimated_execution_time];

    return limits;
}

}

StorageLimits buildStorageLimits(const Context & context, const SelectQueryOptions & options)
{
    const auto & settings = context.getSettingsRef();

    StreamLocalLimits limits;
    SizeLimits leaf_limits;

    /// Set the limits and quota for reading data, the speed and time of the query.
    if (!options.ignore_limits)
    {
        limits = getLimitsForStorage(settings, options);
        if (context.getClientInfo().distributed_depth > 0)
            leaf_limits = SizeLimits(settings[Setting::max_rows_to_read_leaf], settings[Setting::max_bytes_to_read_leaf], settings[Setting::read_overflow_mode_leaf]);
    }

    return {limits, leaf_limits};
}

std::pair<ActionsDAG, CorrelatedSubtrees> buildActionsDAGFromExpressionNode(
    const QueryTreeNodePtr & expression_node,
    const ColumnsWithTypeAndName & input_columns,
    const PlannerContextPtr & planner_context,
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set,
    bool use_column_identifier_as_action_node_name)
{
    ActionsDAG action_dag(input_columns);
    PlannerActionsVisitor actions_visitor(planner_context, correlated_columns_set, use_column_identifier_as_action_node_name);
    auto [expression_dag_index_nodes, correlated_subtrees] = actions_visitor.visit(action_dag, expression_node);
    action_dag.getOutputs() = std::move(expression_dag_index_nodes);

    return std::make_pair(std::move(action_dag), std::move(correlated_subtrees));
}

bool sortDescriptionIsPrefix(const SortDescription & prefix, const SortDescription & full)
{
    size_t prefix_size = prefix.size();
    if (prefix_size > full.size())
        return false;

    for (size_t i = 0; i < prefix_size; ++i)
    {
        if (full[i] != prefix[i])
            return false;
    }

    return true;
}

bool queryHasArrayJoinInJoinTree(const QueryTreeNodePtr & query_node)
{
    const auto & query_node_typed = query_node->as<const QueryNode &>();

    std::vector<QueryTreeNodePtr> join_tree_nodes_to_process;
    join_tree_nodes_to_process.push_back(query_node_typed.getJoinTreeNode());

    while (!join_tree_nodes_to_process.empty())
    {
        auto join_tree_node_to_process = join_tree_nodes_to_process.back();
        join_tree_nodes_to_process.pop_back();

        auto join_tree_node_type = join_tree_node_to_process->getNodeType();

        switch (join_tree_node_type)
        {
            case QueryTreeNodeType::TABLE:
                [[fallthrough]];
            case QueryTreeNodeType::QUERY:
                [[fallthrough]];
            case QueryTreeNodeType::UNION:
                [[fallthrough]];
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                break;
            }
            case QueryTreeNodeType::ARRAY_JOIN:
            {
                return true;
            }
            case QueryTreeNodeType::CROSS_JOIN:
            {
                auto & cross_join_node = join_tree_node_to_process->as<CrossJoinNode &>();
                for (const auto & expr : cross_join_node.getTableExpressions())
                    join_tree_nodes_to_process.push_back(expr);

                break;
            }
            case QueryTreeNodeType::JOIN:
            {
                auto & join_node = join_tree_node_to_process->as<JoinNode &>();
                join_tree_nodes_to_process.push_back(join_node.getLeftTableExpressionNode());
                join_tree_nodes_to_process.push_back(join_node.getRightTableExpressionNode());
                break;
            }
            default:
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Unexpected node type for table expression. "
                                "Expected table, table function, query, union, join or array join. Actual {}",
                                join_tree_node_to_process->getNodeTypeName());
            }
        }
    }

    return false;
}

bool queryTreeHasWithTotalsInAnySubqueryInJoinTree(const IQueryTreeNode * node)
{
    std::vector<const IQueryTreeNode *> join_tree_nodes_to_process;
    join_tree_nodes_to_process.push_back(node);

    while (!join_tree_nodes_to_process.empty())
    {
        const auto * join_tree_node_to_process = join_tree_nodes_to_process.back();
        join_tree_nodes_to_process.pop_back();

        auto join_tree_node_type = join_tree_node_to_process->getNodeType();

        switch (join_tree_node_type)
        {
            case QueryTreeNodeType::TABLE:
                [[fallthrough]];
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                break;
            }
            case QueryTreeNodeType::QUERY:
            {
                const auto & query_node_to_process = join_tree_node_to_process->as<QueryNode &>();
                if (query_node_to_process.isGroupByWithTotals())
                    return true;

                join_tree_nodes_to_process.push_back(query_node_to_process.getJoinTreeNode().get());
                break;
            }
            case QueryTreeNodeType::UNION:
            {
                const auto & union_node = join_tree_node_to_process->as<UnionNode &>();
                const auto & union_queries = union_node.getQueries().getNodes();

                for (const auto & union_query : union_queries)
                    join_tree_nodes_to_process.push_back(union_query.get());
                break;
            }
            case QueryTreeNodeType::ARRAY_JOIN:
            {
                const auto & array_join_node = join_tree_node_to_process->as<ArrayJoinNode &>();
                join_tree_nodes_to_process.push_back(array_join_node.getTableExpressionNode().get());
                break;
            }
            case QueryTreeNodeType::CROSS_JOIN:
            {
                const auto & cross_join_node = join_tree_node_to_process->as<CrossJoinNode &>();
                for (const auto & expr : cross_join_node.getTableExpressions())
                    join_tree_nodes_to_process.push_back(expr.get());

                break;
            }
            case QueryTreeNodeType::JOIN:
            {
                const auto & join_node = join_tree_node_to_process->as<JoinNode &>();
                join_tree_nodes_to_process.push_back(join_node.getLeftTableExpressionNode().get());
                join_tree_nodes_to_process.push_back(join_node.getRightTableExpressionNode().get());
                break;
            }
            default:
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Unexpected node type for table expression. "
                                "Expected table, table function, query, union, join or array join. Actual {}",
                                join_tree_node_to_process->getNodeTypeName());
            }
        }
    }

    return false;
}

bool queryHasWithTotalsInAnySubqueryInJoinTree(const QueryTreeNodePtr & query_node)
{
    const auto & query_node_typed = query_node->as<const QueryNode &>();
    return queryTreeHasWithTotalsInAnySubqueryInJoinTree(query_node_typed.getJoinTreeNode().get());
}


QueryTreeNodePtr mergeConditionNodes(const QueryTreeNodes & condition_nodes, const ContextPtr & context)
{
    auto function_node = std::make_shared<FunctionNode>("and");
    function_node->markAsOperator();
    auto and_function = FunctionFactory::instance().get("and", context);
    function_node->getArguments().getNodes() = condition_nodes;
    function_node->resolveAsFunction(and_function->build(function_node->getArgumentColumns()));

    return function_node;
}

QueryTreeNodePtr replaceTableExpressionsWithDummyTables(
    const QueryTreeNodePtr & query_node,
    const TableExpressionNodes & table_nodes,
    const ContextPtr & context,
    ResultReplacementMap * result_replacement_map)
{
    IQueryTreeNode::ReplacementMap replacement_map;

    for (const auto & table_expression : table_nodes)
    {
        auto * table_node = table_expression->as<TableNode>();
        auto * table_function_node = table_expression->as<TableFunctionNode>();

        if (table_node || table_function_node)
        {
            const auto & storage_snapshot = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();
            const auto & storage = storage_snapshot->storage;

            auto storage_dummy = std::make_shared<StorageDummy>(
                storage.getStorageID(),
                /// To preserve information about alias columns, column description must be extracted directly from storage metadata.
                storage_snapshot->metadata->getColumns(),
                storage_snapshot,
                storage.supportsReplication());

            auto dummy_table_node = std::make_shared<TableNode>(std::move(storage_dummy), context);
            dummy_table_node->getTableExpressionModifiers()
                = table_node ? table_node->getTableExpressionModifiers() : table_function_node->getTableExpressionModifiers();

            if (result_replacement_map)
                result_replacement_map->emplace(table_expression, dummy_table_node);

            dummy_table_node->setAlias(table_expression->getAlias());
            if (table_node)
                replacement_map.emplace(table_node, std::move(dummy_table_node));
            else
                replacement_map.emplace(table_function_node, std::move(dummy_table_node));
        }
    }

    return query_node->cloneAndReplace(replacement_map);
}

SelectQueryInfo buildSelectQueryInfo(const QueryTreeNodePtr & query_tree, const PlannerContextPtr & planner_context)
{
    SelectQueryInfo select_query_info;
    select_query_info.query = queryNodeToSelectQuery(query_tree);
    select_query_info.query_tree = query_tree;
    select_query_info.planner_context = planner_context;
    select_query_info.apply_query_level_final_if_no_modifiers
        = planner_context->getQueryContext()->getSettingsRef()[Setting::analyzer_compatibility_apply_final_to_all_joined_tables];
    return select_query_info;
}

NameSet getColumnsSelectableByTrivialQuery(
    const StoragePtr & storage,
    const StorageID & storage_id,
    const ColumnsDescription & columns,
    const ContextPtr & query_context)
{
    auto access = query_context->getAccess();
    /// A grant on the exact name of a subcolumn (e.g. ``GRANT SELECT(`json.a`)``) takes precedence over its column
    /// in the `SELECT` check (see `ColumnsDescription::getColumnNamesForSelectAccessCheck`), so such a subcolumn is
    /// readable even without a grant on its column, and it is enough for a trivial query too.
    /// Probe the raw rights so that probing does not pollute `used_privileges` of the query log.
    const auto access_rights = access->getAccessRightsWithImplicit();
    const auto * alias = storage ? storage->as<StorageAlias>() : nullptr;

    /// Through an `Alias` the exact subcolumn grant can also be on a table of its chain, while the alias grants
    /// its column or the whole table, so candidates are collected from every table of the chain.
    std::vector<std::pair<String, String>> tables_to_probe{{storage_id.database_name, storage_id.table_name}};
    if (alias)
    {
        auto chain = alias->getTargetChain();
        tables_to_probe.insert(tables_to_probe.end(), chain.begin(), chain.end());
    }

    Names candidates;
    NameSet seen;
    for (const auto & column : columns)
    {
        if (seen.insert(column.name).second)
            candidates.push_back(column.name);
        for (const auto & [database, table] : tables_to_probe)
            for (auto & subcolumn : columns.getSubcolumnsWithExplicitGrant(
                     *access_rights, AccessType::SELECT, database, table, column.name))
                if (seen.insert(subcolumn).second)
                    candidates.push_back(std::move(subcolumn));
    }

    /// A candidate must be readable on the table itself, checked like a query that reads it, and an `Alias` also requires
    /// it to be readable on every table of its chain, decided separately on each hop like `StorageAlias::read` does.
    NameSet selectable;
    for (const auto & name : candidates)
        if (access->isGranted(
                AccessType::SELECT,
                storage_id.database_name,
                storage_id.table_name,
                columns.getColumnNamesForSelectAccessCheck({name}, query_context, storage_id).front()))
            selectable.insert(name);

    if (alias && !selectable.empty())
        selectable = alias->filterColumnsSelectableThroughChain(query_context, columns, Names(selectable.begin(), selectable.end()));

    return selectable;
}

NameSet checkAccessRights(
    const StoragePtr & storage,
    const StorageID & storage_id,
    const StorageSnapshotPtr & storage_snapshot,
    const Names & column_names,
    const ContextPtr & query_context)
{
    /// StorageDummy is created on preliminary stage, ignore access check for it.
    if (typeid_cast<const StorageDummy *>(storage.get()))
        return {};

    if (isInsertedDataOfTableFunction(storage, storage_id, query_context))
        return {};

    if (column_names.empty())
    {
        /** For a trivial queries like "SELECT count() FROM table", "SELECT 1 FROM table" access is granted if at least
          * one table column is accessible.
          */
        auto accessible_columns = getColumnsSelectableByTrivialQuery(
            storage, storage_id, storage_snapshot->metadata->getColumns(), query_context);

        if (accessible_columns.empty())
        {
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "{}: Not enough privileges. To execute this query, it's necessary to have the grant SELECT for at least one column on {}",
                query_context->getUserName(),
                storage_id.getFullTableName());
        }
        return accessible_columns;
    }

    // In case of cross-replication we don't know what database is used for the table.
    // `storage_id.hasDatabase()` can return false only on the initiator node.
    // Each shard will use the default database (in the case of cross-replication shards may have different defaults).
    if (storage_id.hasDatabase())
    {
        /// A query referencing a subcolumn (e.g. `t.a` for a `Tuple` column `t`) resolves to
        /// the subcolumn name at the analyzer stage. Column-level grants, however, are stored
        /// and checked against top-level storage column names only. Map each subcolumn name to
        /// its parent storage column so that `GRANT SELECT(t)` implicitly covers `t.a`, `t.b`, etc.
        query_context->checkAccess(
            AccessType::SELECT,
            storage_id,
            storage_snapshot->getColumnNamesForSelectAccessCheck(column_names, query_context, storage_id));
    }

    return {};
}

NameSet collectReferencedColumnNames(const QueryTreeNodePtr & node, const QueryTreeNodePtr & table_expression)
{
    NameSet column_names;
    traverseQueryTree(
        node,
        [](const QueryTreeNodePtr & parent, const QueryTreeNodePtr &)
        {
            /// Don't go inside an ALIAS column expression: a grant on the alias name is sufficient.
            const auto * column_node = parent->as<ColumnNode>();
            if (!column_node || !column_node->hasExpression())
                return true;
            const auto & column_source = column_node->getColumnSourceOrNull();
            return !(column_source && column_source->getNodeType() == QueryTreeNodeType::TABLE);
        },
        [&](const QueryTreeNodePtr & current)
        {
            const auto * column_node = current->as<ColumnNode>();
            if (column_node && column_node->getColumnSourceOrNull().get() == table_expression.get())
                column_names.insert(column_node->getColumnName());
        });
    return column_names;
}

static void checkAccessRightsForFilter(const QueryTreeNodePtr & filter_query_tree,
    const QueryTreeNodePtr & table_expression,
    const ContextPtr & query_context)
{
    StoragePtr storage;
    StorageID storage_id = StorageID::createEmpty();
    StorageSnapshotPtr storage_snapshot;

    if (const auto * table_node = table_expression->as<TableNode>())
    {
        storage = table_node->getStorage();
        storage_id = table_node->getStorageID();
        storage_snapshot = table_node->getStorageSnapshot();
    }
    else if (const auto * table_function_node = table_expression->as<TableFunctionNode>())
    {
        /// A parameterized view is resolved as a `TableFunctionNode` wrapping a real `StorageView`, see
        /// `prepareBuildQueryPlanForTableExpression`. Regular table functions are checked in `ITableFunction::execute`.
        if (!table_function_node->isParameterizedView())
            return;

        storage = table_function_node->getStorage();
        storage_id = table_function_node->getStorageID();
        storage_snapshot = table_function_node->getStorageSnapshot();
    }
    else
    {
        return;
    }

    NameSet column_names = collectReferencedColumnNames(filter_query_tree, table_expression);
    if (column_names.empty())
        return;

    checkAccessRights(storage, storage_id, storage_snapshot, Names(column_names.begin(), column_names.end()), query_context);
}

QueryTreeNodePtr buildFilterQueryTree(ASTPtr filter_expression,
        const TableExpressionNodePtr & table_expression,
        const ContextPtr & query_context,
        bool view_source_in_subqueries,
        bool check_access_rights,
        bool allow_compound_table_identifier_qualification)
{
    /// If the filter expression is a standalone subquery (e.g. ROW POLICY
    /// USING (SELECT 1)), wrap it with notEquals(<subquery>, 0) so that
    /// buildQueryTree produces a FunctionNode at the top level instead of
    /// a bare QueryNode/UnionNode.  QueryAnalyzer::resolve() requires
    /// table_expression to be empty for top-level QUERY/UNION nodes;
    /// wrapping turns the subquery into a function argument that is
    /// resolved through the normal scalar-subquery evaluation path.
    /// We use notEquals(x, 0) rather than equals(1, x) to preserve
    /// boolean semantics: any non-zero value is truthy (e.g. USING (SELECT 2)
    /// should allow rows, not deny them).
    if (filter_expression->as<ASTSubquery>()
        || filter_expression->as<ASTSelectWithUnionQuery>())
    {
        filter_expression = makeASTFunction("notEquals",
            filter_expression,
            make_intrusive<ASTLiteral>(Field(UInt8(0))));
    }

    /// The expression is a predicate (or, for `parallel_replicas_custom_key`, a key) over the rows of a single table
    /// expression, not a projection, so a column matcher (`*`, `t.*`, `COLUMNS(...)`) has no meaning in it: it would
    /// only ever expand into the argument list of a function such as `ignore(*)`. Reject it deliberately, with a
    /// clear diagnostic, instead of letting the analyzer fail on the missing table sources of such a scope. The
    /// check descends into SQL UDF bodies, and skips subqueries, e.g. `x IN (SELECT * FROM allowed)`, which resolve
    /// against their own tables.
    if (const auto * matcher = findColumnMatcherInExpression(*filter_expression))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Column matcher {} is not allowed in an expression over a single table (a row policy, `additional_table_filters`, "
            "`additional_result_filter` or `parallel_replicas_custom_key`); list the columns explicitly. In expression {}",
            matcher->formatForErrorMessage(),
            filter_expression->formatForErrorMessage());

    /// Whether the names of the filter are lower-cased is decided by `query_context`: for a row policy the setting is off in it.
    auto filter_query_tree = buildQueryTree(filter_expression, query_context);

    /// The filter reads the source table only in its subqueries, which read the view source iff `view_source_in_subqueries`.
    auto view_source = getViewSourceIfRead(query_context, view_source_in_subqueries);
    QueryAnalysisPass query_analysis_pass(
        table_expression, /*only_analyze_=*/ false, view_source, view_source_in_subqueries, allow_compound_table_identifier_qualification);
    query_analysis_pass.run(filter_query_tree, query_context);

    if (check_access_rights)
        checkAccessRightsForFilter(filter_query_tree, table_expression, query_context);

    /// The inner query of an ordinary view reads the table itself, not the inserted block.
    if (view_source)
        replaceStorageInQueryTree(filter_query_tree, query_context, view_source);

    return filter_query_tree;
}

FilterDAGInfo buildFilterInfo(ASTPtr filter_expression,
        const TableExpressionNodePtr & table_expression,
        PlannerContextPtr & planner_context,
        NameSet table_expression_required_names_without_filter,
        bool check_access_rights)
{
    const auto & query_context = planner_context->getQueryContext();
    auto filter_query_tree = buildFilterQueryTree(
        std::move(filter_expression), table_expression, query_context, planner_context->isViewSourceInSubqueries(), check_access_rights);

    return buildFilterInfo(
        std::move(filter_query_tree),
        table_expression,
        planner_context,
        std::move(table_expression_required_names_without_filter));
}

FilterDAGInfo buildFilterInfo(QueryTreeNodePtr filter_query_tree,
        const TableExpressionNodePtr & table_expression,
        PlannerContextPtr & planner_context,
        NameSet table_expression_required_names_without_filter)
{
    const auto & query_context = planner_context->getQueryContext();

    /// Optimize logical expressions in the filter, e.g. convert OR-chains of
    /// equalities into IN (important for row policies that produce many
    /// permissive conditions like `x = 1 OR x = 2 OR ... OR x = N`).
    LogicalExpressionOptimizerPass logical_expression_optimizer_pass;
    logical_expression_optimizer_pass.run(filter_query_tree, query_context);

    if (table_expression_required_names_without_filter.empty())
    {
        auto & table_expression_data = planner_context->getTableExpressionDataOrThrow(table_expression);
        const auto & table_expression_names = table_expression_data.getColumnNames();
        table_expression_required_names_without_filter.insert(table_expression_names.begin(), table_expression_names.end());
    }

    collectSourceColumns(filter_query_tree, planner_context, /*keep_alias_columns=*/ false, /*select_added_columns=*/ false);
    collectSets(filter_query_tree, *planner_context);

    ActionsDAG filter_actions_dag;

    ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
    PlannerActionsVisitor actions_visitor(planner_context, empty_correlated_columns_set, false /*use_column_identifier_as_action_node_name*/);
    auto [expression_nodes, correlated_subtrees] = actions_visitor.visit(filter_actions_dag, filter_query_tree);
    correlated_subtrees.assertEmpty("in row-policy and additional table filters");
    if (expression_nodes.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Filter actions must return single output node. Actual {}",
            expression_nodes.size());

    auto & filter_actions_outputs = filter_actions_dag.getOutputs();
    filter_actions_outputs = std::move(expression_nodes);

    std::string filter_node_name = filter_actions_outputs[0]->result_name;
    bool remove_filter_column = true;

    for (const auto & filter_input_node : filter_actions_dag.getInputs())
        if (table_expression_required_names_without_filter.contains(filter_input_node->result_name))
            filter_actions_outputs.push_back(filter_input_node);

    return {std::move(filter_actions_dag), std::move(filter_node_name), remove_filter_column};
}

ASTPtr parseAdditionalResultFilter(const Settings & settings)
{
    const String & additional_result_filter = settings[Setting::additional_result_filter];
    if (additional_result_filter.empty())
        return {};

    ParserExpression parser;
    auto additional_result_filter_ast = parseQuery(
        parser,
        additional_result_filter.data(),
        additional_result_filter.data() + additional_result_filter.size(),
        "additional result filter",
        settings[Setting::max_query_size],
        settings[Setting::max_parser_depth],
        settings[Setting::max_parser_backtracks]);
    return additional_result_filter_ast;
}

bool makeFilterKeepHeader(ActionsDAG & dag, const Block & header, const ActionsDAG::Node * filter_node, String & filter_column_name)
{
    /// Inputs are matched to the header columns by name and position, as `ActionsDAG::updateHeader` does,
    /// so a header with duplicate names gets one input per column.
    std::unordered_map<std::string_view, std::deque<const ActionsDAG::Node *>> inputs_by_name;
    for (const auto * input : dag.getInputs())
        inputs_by_name[input->result_name].push_back(input);

    ActionsDAG::NodeRawConstPtrs outputs;
    outputs.reserve(header.columns() + 1);
    bool filter_node_is_header_column = false;
    for (const auto & column : header)
    {
        auto & inputs = inputs_by_name[column.name];
        const ActionsDAG::Node * input = nullptr;
        if (inputs.empty())
        {
            input = &dag.addInput(column.name, column.type);
        }
        else
        {
            input = inputs.front();
            inputs.pop_front();
        }

        filter_node_is_header_column |= input == filter_node;
        outputs.push_back(input);
    }

    if (!filter_node_is_header_column)
    {
        /// `FilterStep` finds the filter column by name, so a computed filter must not share its name
        /// with a header column, e.g. a column aliased `greater(a, b)` next to the filter `a > b`.
        if (header.has(filter_node->result_name))
        {
            size_t suffix = 0;
            String unique_name = "__filter_0";
            while (header.has(unique_name))
            {
                ++suffix;
                unique_name = "__filter_" + std::to_string(suffix);
            }
            filter_node = &dag.addAlias(*filter_node, std::move(unique_name));
        }
        outputs.push_back(filter_node);
    }

    filter_column_name = filter_node->result_name;
    dag.getOutputs() = std::move(outputs);
    return !filter_node_is_header_column;
}

void appendSetsFromActionsDAG(const ActionsDAG & dag, UsefulSets & useful_sets)
{
    for (const auto & node : dag.getNodes())
    {
        if (node.column)
        {
            const IColumn * column = &node.column->getDataColumn();
            if (const auto * column_set = typeid_cast<const ColumnSet *>(column))
                useful_sets.insert(column_set->getData());
        }

        if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == "indexHint")
        {
            ActionsDAG::NodeRawConstPtrs children;
            if (const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(node.function_base.get()))
            {
                if (const auto * index_hint = typeid_cast<const FunctionIndexHint *>(adaptor->getFunction().get()))
                {
                    appendSetsFromActionsDAG(index_hint->getActions(), useful_sets);
                }
            }
        }
    }
}

ActionsDAG::NodeRawConstPtrs getConjunctsList(ActionsDAG::Node * predicate)
{
    /// Parts of predicate in case predicate is conjunction (or just predicate itself).
    ActionsDAG::NodeRawConstPtrs conjuncts;
    {
        std::vector<const ActionsDAG::Node *> stack;
        std::unordered_set<const ActionsDAG::Node *> visited_nodes;
        stack.push_back(predicate);
        visited_nodes.insert(predicate);
        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();
            bool is_conjunction = node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->getName() == "and";
            if (is_conjunction)
            {
                for (const auto & child : node->children)
                {
                    if (!visited_nodes.contains(child))
                    {
                        visited_nodes.insert(child);
                        stack.push_back(child);
                    }
                }
            }
            else if (node->type == ActionsDAG::ActionType::ALIAS)
                stack.push_back(node->children.front());
            else
                conjuncts.push_back(node);
        }
    }
    return conjuncts;
}

bool optimizePlanForExists(QueryPlan & query_plan, bool is_correlated)
{
    auto * node = query_plan.getRootNode();
    /// `arrayJoin` can make the result empty, so the plan is kept from the topmost such step.
    QueryPlan::Node * changes_number_of_rows = nullptr;
    bool ignored_changes_number_of_rows = false;
    while (true)
    {
        if (auto * expression = typeid_cast<ExpressionStep *>(node->step.get()))
        {
            if (!changes_number_of_rows && !expression->getTransformTraits().preserves_number_of_rows)
                changes_number_of_rows = node;
            node = node->children[0];
            continue;
        }
        if (auto * aggregation = typeid_cast<AggregatingStep *>(node->step.get()))
        {
            const auto & aggregation_settings = aggregation->getSettings();
            bool keyless_one_row = aggregation->getDescription().keys.empty() && !aggregation_settings.empty_result_for_aggregation_by_empty_set;
            /// Decorrelation loses the row of an empty input of a keyless aggregate and applies `max_rows_to_group_by`
            /// to all outer rows at once, so for a correlated subquery the steps above such an aggregate are ignored.
            if (is_correlated && (keyless_one_row || aggregation_settings.max_rows_to_group_by != 0))
            {
                ignored_changes_number_of_rows |= changes_number_of_rows != nullptr;
                changes_number_of_rows = nullptr;
            }
            /// A grouping set without keys returns a row for an empty input, like an aggregation without keys,
            /// but an ignored step above could have removed that row.
            bool always_one_row = keyless_one_row
                || (!aggregation_settings.empty_result_for_aggregation_by_empty_set && !ignored_changes_number_of_rows
                    && std::ranges::any_of(
                        aggregation->getGroupingSetsParamsList(),
                        [](const GroupingSetsParams & grouping_set) { return grouping_set.used_keys.empty(); }));
            if (always_one_row)
            {
                /// Subquery will always produce at least one row.
                if (!changes_number_of_rows)
                    return true;
                break;
            }
            node = node->children[0];
            continue;
        }
        if (auto * limit_step = typeid_cast<LimitStep *>(node->step.get()))
        {
            if (limit_step->getOffset() == 0 && limit_step->getLimit() > 0)
            {
                /// TODO: Support LimitStep in decorrelation process.
                /// For now, we just remove it, because it only increases the number of rows in the result.
                /// It doesn't affect the result of correlated subquery.
                node = node->children[0];
                continue;
            }
            break;
        }
        break;
    }

    if (changes_number_of_rows)
        node = changes_number_of_rows;

    if (node != query_plan.getRootNode())
    {
        query_plan = query_plan.extractSubplan(node);
    }
    return false;
}

QueryPlanStepPtr projectOnlyUsedColumns(
    const SharedHeader & stream_header,
    const ColumnIdentifiers & used_column_identifiers)
{
    ActionsDAG project_only_used_columns_actions;

    /// The projection must reproduce the header this subplan was referenced with: one output per used
    /// identifier, in identifier order, resolved to the first same-named column (exactly how
    /// `CommonSubplanReferenceStep`'s header is built, with `getByName` per identifier). In particular,
    /// when the stream carries the same name more than once (e.g. `SELECT number, *` projects the same
    /// identifier twice), the surplus duplicates must not leak into the output: the plan above the
    /// reference was built against the deduplicated header. All stream columns become inputs, so the
    /// unused ones are consumed and dropped.
    std::unordered_map<std::string_view, const ActionsDAG::Node *> first_input_by_name;
    for (const auto & column : stream_header->getColumnsWithTypeAndName())
    {
        const auto * input_node = &project_only_used_columns_actions.addInput(column);
        first_input_by_name.emplace(column.name, input_node);
    }

    auto & outputs = project_only_used_columns_actions.getOutputs();
    for (const auto & identifier : used_column_identifiers)
    {
        auto it = first_input_by_name.find(identifier);
        if (it == first_input_by_name.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Used column {} is missing from the common subplan header: [{}]",
                identifier,
                stream_header->dumpNames());
        outputs.push_back(it->second);
    }

    auto step = std::make_unique<ExpressionStep>(stream_header, std::move(project_only_used_columns_actions));
    step->setStepDescription("Project only used columns");
    return step;
}

}
