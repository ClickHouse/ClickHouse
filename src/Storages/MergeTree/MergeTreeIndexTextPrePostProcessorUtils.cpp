#include <Storages/MergeTree/MergeTreeIndexTextPrePostProcessorUtils.h>

#include <Columns/ColumnSet.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExecuteScalarSubqueriesVisitor.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/TreeOptimizer.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Planner/AnalyzeExpression.h>
#include <Storages/IndicesDescription.h>

#include <fmt/ranges.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_if_chain_to_multiif;
    extern const SettingsBool optimize_if_transform_const_strings_to_lowcardinality;
    extern const SettingsBool optimize_if_transform_strings_to_enum;
}

namespace ErrorCodes
{
    extern const int INCORRECT_QUERY;
}

void replaceExpressionToIdentifier(ASTPtr & ast, const String & expression_name, const String & identifier_name)
{
    if (!ast)
        return;

    if ((ast->as<ASTIdentifier>() || ast->as<ASTFunction>()) && ast->getColumnName() == expression_name)
    {
        ast = make_intrusive<ASTIdentifier>(identifier_name);
        return;
    }

    for (auto & child : ast->children)
        replaceExpressionToIdentifier(child, expression_name, identifier_name);
}

void replaceExpressionToIdentifier(ASTPtr & ast, const Names & expression_names, const String & identifier_name)
{
    for (const auto & expression_name : expression_names)
        replaceExpressionToIdentifier(ast, expression_name, identifier_name);
}

Names getIndexExpressionNames(const IndexDescription & index_description)
{
    chassert(index_description.column_names.size() == 1);
    Names names{index_description.column_names.front()};

    if (!index_description.expression_list_ast)
        return names;

    /// Reproduce the only name-changing rewrite `TreeRewriter::analyze` applied to an index expression
    /// list, with the same condition for the `if` chain rewrite.
    ASTPtr legacy_expression_list = index_description.expression_list_ast->clone();
    const auto & settings = Context::getGlobalContextInstance()->getSettingsRef();
    const bool if_chain_to_multiif = settings[Setting::optimize_if_chain_to_multiif]
        && !(settings[Setting::optimize_if_transform_const_strings_to_lowcardinality]
             && !settings[Setting::optimize_if_transform_strings_to_enum]);
    Aliases aliases;
    TreeOptimizer::optimizeIf(legacy_expression_list, aliases, if_chain_to_multiif, false);

    if (legacy_expression_list->children.size() == 1)
    {
        String legacy_name = legacy_expression_list->children.front()->getColumnName();
        if (legacy_name != names.front())
            names.push_back(std::move(legacy_name));
    }

    return names;
}

ActionsDAG buildActionsDAGFromAST(ASTPtr expression_ast, const NamesAndTypesList & source_columns)
{
    auto context = Context::getGlobalContextInstance();

    /// An `if` with a constant condition is replaced with its branch before the analysis, as `TreeRewriter`
    /// always did. An index that is already stored must keep loading: e.g. `if(toInt8(1), lower(s), upper(s))`
    /// is `lower(s)` here, while the analyzer rejects the condition of type `Int8`.
    /// As in `TreeRewriter`, the SQL UDFs are inlined and the scalar subqueries are executed before, because the condition
    /// may come from them: a stored `if(toInt8((SELECT 1)), lower(s), upper(s))` is `lower(s)` as well.
    ASTPtr folded_ast = expression_ast->clone();
    if (!UserDefinedSQLFunctionFactory::instance().empty())
        UserDefinedSQLFunctionVisitor::visit(folded_ast, context);
    {
        Scalars scalars;
        Scalars local_scalars;
        ExecuteScalarSubqueriesVisitor::Data scalar_subqueries_data{
            WithContext{context}, /*subquery_depth=*/ 0, scalars, local_scalars, /*only_analyze=*/ false,
            /*is_create_parameterized_view=*/ false, /*replace_only_to_literals=*/ true, /*max_literal_size=*/ std::nullopt};
        ExecuteScalarSubqueriesVisitor(scalar_subqueries_data).visit(folded_ast);
    }
    TreeOptimizer::foldIfWithConstantCondition(folded_ast);

    /// The expression is analyzed with the global context, also when a table is loaded, so the sets of `IN (subquery)` are not built here.
    auto actions_dag = analyzeExpressionToActionsDAG(
        folded_ast, source_columns, context, /*add_aliases=*/ false, /*project_result=*/ true, /*build_subquery_sets=*/ false);

    /// The output has the name of the folded expression, as with `TreeRewriter`, which folded the AST in place.
    auto expression_name = folded_ast->getColumnName();
    actions_dag.project({{expression_name, expression_name}});
    actions_dag.removeUnusedActions();

    /// Every capture is named `__lambda` and every literal set `__set`, and `ActionsDAG::mergeNodes` matches by name,
    /// so name them by content.
    for (const auto & node : actions_dag.getNodes())
    {
        auto & result_name = const_cast<ActionsDAG::Node &>(node).result_name;
        if (const auto * function_capture = dynamic_cast<const FunctionCapture *>(node.function_base.get()))
        {
            const auto & capture = function_capture->getCapture();
            result_name = fmt::format(
                "__text_index_lambda({} -> {} | {})", capture.lambda_arguments.toString(), capture.return_name, fmt::join(capture.captured_names, ", "));
        }
        else if (const auto * column_set = checkAndGetColumnConstData<ColumnSet>(node.column.get()))
        {
            result_name = PreparedSets::toString(column_set->getData()->getHash(), {});
        }
    }

    return actions_dag;
}

void validateTransformActionsDAG(const ActionsDAG & actions_dag, const String & transform_name, const String & source_name)
{
    const ActionsDAG::NodeRawConstPtrs & outputs = actions_dag.getOutputs();
    if (outputs.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "The {} expression must return a single column. Got {} output columns", transform_name, outputs.size());

    if (outputs.front()->type != ActionsDAG::ActionType::FUNCTION)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "The {} expression must be a function. Got '{}' action type", transform_name, outputs.front()->type);

    if (outputs.front()->result_name == source_name)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "The {} must have at least one expression on top of the source column. Got '{}'", transform_name, outputs.front()->result_name);

    if (actions_dag.hasNonDeterministic())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "The {} expression must not contain non-deterministic functions", transform_name);

    if (actions_dag.hasArrayJoin())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "The {} expression must not contain arrayJoin", transform_name);
}

ColumnPtr executeUnaryExpressionActions(
    const ExpressionActions & actions,
    ColumnPtr column,
    const DataTypePtr & type,
    const String & column_name,
    size_t n_rows)
{
    Block block({ColumnWithTypeAndName(column, type, column_name)});
    actions.execute(block, n_rows);
    return block.safeGetByPosition(0).column;
}

}
