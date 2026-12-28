#include <Storages/MergeTree/MergeTreeIndexTextPreprocessor.h>

#include <Core/ColumnWithTypeAndName.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Columns/IColumn_fwd.h>
#include <Columns/IColumn.h>
#include <Common/FailPoint.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ExpressionListParsers.h>
#include <Storages/IndicesDescription.h>
#include <Planner/AnalyzeExpression.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeIndexTextPrePostProcessorUtils.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_QUERY;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char text_index_preprocessor_analysis_throw[];
}

namespace
{

constexpr char preprocessor_lambda_arg[] = "__text_index_x";
constexpr char preprocessor_column_name[] = "__text_index_column";

/// A null `index_expression` reads the index column through a placeholder identifier.
ASTPtr convertASTForIndexColumn(const IndexDescription & index, const ASTPtr & expression_ast, const ASTPtr & index_expression)
{
    chassert(index.column_names.size() == 1);
    chassert(index.data_types.size() == 1);
    chassert(index.expression_list_ast != nullptr);
    chassert(index.expression_list_ast->children.size() == 1);

    if (expression_ast == nullptr)
        return nullptr;

    /// Transform a preprocessor AST like `lower(val)` into `arrayMap(x -> lower(x), val)`.
    /// This is done at the AST level so that ActionsVisitor can build the DAG naturally.
    if (isArray(index.data_types.front()))
    {
        /// Firstly replace the index expression with lambda argument.
        ASTPtr new_expression = expression_ast->clone();
        replaceExpressionToIdentifier(new_expression, getIndexExpressionNames(index), preprocessor_lambda_arg);

        /// Create the array argument of arrayMap function.
        ASTPtr array_map_arg = index_expression ? index_expression : make_intrusive<ASTIdentifier>(preprocessor_column_name);

        /// Pack preprocessor expression into lambda.
        return makeASTFunction("arrayMap",
            makeASTLambda({preprocessor_lambda_arg}, std::move(new_expression)),
            array_map_arg);
    }

    if (!index_expression)
    {
        ASTPtr new_expression = expression_ast->clone();
        replaceExpressionToIdentifier(new_expression, getIndexExpressionNames(index), preprocessor_column_name);
        return new_expression;
    }

    return expression_ast->clone();
}

ASTPtr convertASTForConstant(const IndexDescription & index, const ASTPtr & expression_ast)
{
    chassert(index.column_names.size() == 1);
    chassert(index.data_types.size() == 1);

    if (expression_ast == nullptr)
        return nullptr;

    ASTPtr body = expression_ast->clone();
    replaceExpressionToIdentifier(body, getIndexExpressionNames(index), preprocessor_column_name);
    return body;
}

/// Creates and validates an ActionsDAG for a preprocessor expression.
ActionsDAG createActionsDAGForPreprocessor(
    const NamesAndTypesList & source_columns,
    const String & source_name,
    const DataTypePtr & source_type,
    ASTPtr expression_ast)
{
    if (expression_ast == nullptr)
        return ActionsDAG();

    fiu_do_on(FailPoints::text_index_preprocessor_analysis_throw,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while analyzing a text index preprocessor");
    });

    auto context = Context::getGlobalContextInstance();
    auto actions_dag = analyzeExpressionToActionsDAG(expression_ast, source_columns, context);

    auto expression_name = expression_ast->getColumnName();
    actions_dag.project({{expression_name, expression_name}});
    actions_dag.removeUnusedActions();

    validateTransformActionsDAG(actions_dag, "preprocessor", source_name);

    const ActionsDAG::NodeRawConstPtrs & outputs = actions_dag.getOutputs();
    auto output_type = outputs.front()->result_type;
    auto nested_type = MergeTreeIndexText::getNestedDataType(output_type);
    WhichDataType which_data_type(nested_type);

    if (!which_data_type.isString() && !which_data_type.isFixedString())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "The preprocessor expression should return a column of type with base type of String or FixedString, got: {}", output_type->getName());

    auto get_array_dimensions = [](const DataTypePtr & type) -> size_t
    {
        if (const auto * array_type = typeid_cast<const DataTypeArray *>(type.get()))
            return array_type->getNumberOfDimensions();
        return 0;
    };

    if (get_array_dimensions(source_type) != get_array_dimensions(output_type))
        throw Exception(ErrorCodes::INCORRECT_QUERY, "The preprocessor expression must not change the array dimensions of the source column. Source type: '{}', preprocessor result type: '{}'", source_type->getName(), output_type->getName());

    return actions_dag;
}

/// Whether the output of the actions over a non-Nullable input can be NULL.
/// `toNullable` and `CAST` only widen the type: a failed `CAST` throws.
bool outputCanBeNull(const ActionsDAG::Node & output)
{
    const auto * node = &output;
    while (!node->children.empty()
        && (node->type == ActionsDAG::ActionType::ALIAS
            || (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base
                && (node->function_base->getName() == "toNullable" || node->function_base->getName() == "CAST"
                    || node->function_base->getName() == "_CAST"))))
    {
        node = node->children.front();
    }

    return canContainNull(*node->result_type);
}

/// Whether the actions map a NULL of the input to NULL. Unknown, so false, if they throw on NULL, as in `mayBeTrueOnDefaultValue`
/// of `MergeTreeIndexConditionText`. Then the index build throws on a NULL row too.
bool mapsNullToNull(const ExpressionActions & actions, const DataTypePtr & input_type)
{
    ColumnPtr output_column;
    try
    {
        output_column = executeUnaryExpressionActions(
            actions, input_type->createColumnConstWithDefaultValue(1), input_type, preprocessor_column_name, 1);
    }
    catch (const Exception &)
    {
        return false;
    }

    return output_column->isNullAt(0);
}

}

MergeTreeIndexTextPreprocessor::MergeTreeIndexTextPreprocessor(ASTPtr expression_ast, const IndexDescription & index_description)
    : index_column_type(index_description.data_types.front())
    , expression_ast_for_index_column(convertASTForIndexColumn(index_description, expression_ast, nullptr))
    , index_expression_ast(index_description.expression_list_ast->children.front()->clone())
    /// Use source index columns to execute index and preprocessor expressions.
    , original_actions(createActionsDAGForPreprocessor(
        index_description.expression->getRequiredColumnsWithTypes(),
        index_description.column_names.front(),
        index_column_type,
        convertASTForIndexColumn(index_description, expression_ast, index_expression_ast)))
    /// Assume that index expression is already executed and use a placeholder column to execute preprocessor expression.
    , actions_for_index_column(createActionsDAGForPreprocessor(
        {{preprocessor_column_name, index_column_type}},
        preprocessor_column_name,
        index_column_type,
        convertASTForIndexColumn(index_description, expression_ast, nullptr)))
    /// Take constant string and execute preprocessor expression.
    , actions_for_constant(createActionsDAGForPreprocessor(
        {{preprocessor_column_name, make_intrusive<DataTypeString>()}},
        preprocessor_column_name,
        make_intrusive<DataTypeString>(),
        convertASTForConstant(index_description, expression_ast)))
{
    /// The actions for a constant take a non-Nullable `String`, so only the expression can make a NULL.
    if (!actions_for_constant.getActions().empty())
        can_produce_null = outputCanBeNull(*actions_for_constant.getActionsDAG().getOutputs().front());

    /// The default value of a `Nullable` column is NULL. An `Array` or `Map` column has no NULL rows.
    if (!actions_for_index_column.getActions().empty() && canContainNull(*index_column_type))
        keeps_null = mapsNullToNull(actions_for_index_column, index_column_type);

    if (expression_ast)
    {
        /// Only ASCII lower/upper applied directly to the index column maps 1:1 by byte, so a token contains
        /// the same substrings as the original string and an ILIKE served from the dictionary agrees with
        /// ILIKE on the column. Nested expressions and lowerUTF8/upperUTF8 do not: ICU full case mapping turns
        /// non-ASCII characters into ASCII letters (`ß` into `SS`), inventing tokens that contain a needle
        /// which ILIKE never finds in the row, so the index would report rows the predicate rejects.
        const auto * func = expression_ast->as<ASTFunction>();
        if (func && func->arguments && func->arguments->children.size() == 1)
        {
            const auto & name = getFunctionCanonicalNameIfAny(func->name);
            if (name == "lower" || name == "upper")
            {
                const auto & arg = func->arguments->children.front();
                const auto index_expression_names = getIndexExpressionNames(index_description);
                is_ascii_lower_or_upper = std::ranges::find(index_expression_names, arg->getColumnName()) != index_expression_names.end();
            }
        }
    }
}

std::pair<ColumnPtr, size_t> MergeTreeIndexTextPreprocessor::processColumn(const ColumnWithTypeAndName & column, size_t start_row, size_t n_rows) const
{
    ColumnPtr index_column = column.column;
    if (actions_for_index_column.getActions().empty())
        return {index_column, start_row};

    chassert(column.type->equals(*index_column_type));
    chassert(index_column->getDataType() == column.type->getTypeId());

    /// Only copy if needed
    if (start_row != 0 || n_rows != index_column->size())
        index_column = index_column->cut(start_row, n_rows);

    return {executeUnaryExpressionActions(actions_for_index_column, index_column, index_column_type, preprocessor_column_name, n_rows), 0};
}

ASTPtr MergeTreeIndexTextPreprocessor::getExpressionAST(const String & col_name) const
{
    if (!expression_ast_for_index_column)
        return nullptr;

    ASTPtr result = expression_ast_for_index_column->clone();
    replaceExpressionToIdentifier(result, preprocessor_column_name, col_name);
    return result;
}

ActionsDAG MergeTreeIndexTextPreprocessor::getActionsDAGForColumn(const String & col_name, const DataTypePtr & col_type) const
{
    return buildActionsDAGFromAST(getExpressionAST(col_name), {{col_name, col_type}});
}

std::optional<String> MergeTreeIndexTextPreprocessor::processConstant(const String & input) const
{
    if (actions_for_constant.getActions().empty())
        return input;

    auto input_type = make_intrusive<DataTypeString>();
    ColumnPtr input_column = input_type->createColumnConst(1, Field(input));
    ColumnPtr output_column = executeUnaryExpressionActions(actions_for_constant, input_column, input_type, preprocessor_column_name, 1);
    if (output_column->isNullAt(0))
        return std::nullopt;

    return String{output_column->getDataAt(0)};
}

}
