#include <AggregateFunctions/parseAggregateFunctionParameters.h>

#include <Parsers/ASTLiteral.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>

#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/convertFieldToType.h>
#include <Analyzer/Utils.h>
#include <Core/ConstantValue.h>
#include <Analyzer/ConstantNode.h>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int PARAMETERS_TO_AGGREGATE_FUNCTIONS_MUST_BE_LITERALS;
}

Array getAggregateFunctionParametersArray(
    const ASTPtr & expression_list, const std::string & error_context, ContextPtr context, QueryTreeNodes * constant_nodes)
{
    const ASTs & parameters = expression_list->children;
    if (parameters.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameters list to aggregate functions cannot be empty");

    Array params_row(parameters.size());

    for (size_t i = 0; i < parameters.size(); ++i)
    {
        ASTPtr literal;
        try
        {
            /// A `Field` has no type, so the value of a `FixedString(N, 'representation')` is given as its text, which the function parameter parses.
            if (!parameters[i]->as<ASTLiteral>())
            {
                const auto value = evaluateConstantExpressionAsColumn(parameters[i], context);
                if (constant_nodes)
                    constant_nodes->push_back(std::make_shared<ConstantNode>(value));
                if (columnHoldsRepresentedFixedString(*value.getColumn(), value.getType()))
                {
                    params_row[i] = getFieldFromColumnForFunctionParameter(value.getColumn(), 0, value.getType());
                    continue;
                }
            }
            literal = evaluateConstantExpressionAsLiteral(parameters[i], context);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::BAD_ARGUMENTS)
                throw Exception(
                    ErrorCodes::PARAMETERS_TO_AGGREGATE_FUNCTIONS_MUST_BE_LITERALS,
                    "Parameters to aggregate functions must be literals. "
                    "Got parameter '{}'{}",
                    parameters[i]->formatForErrorMessage(),
                    (error_context.empty() ? "" : " (in " + error_context +")"));

            throw;
        }

        params_row[i] = literal->as<ASTLiteral>()->value;
        if (constant_nodes && constant_nodes->size() == i)
            constant_nodes->push_back(std::make_shared<ConstantNode>(params_row[i]));
    }

    return params_row;
}


void getAggregateFunctionNameAndParametersArray(
    const std::string & aggregate_function_name_with_params,
    std::string & aggregate_function_name,
    Array & aggregate_function_parameters,
    const std::string & error_context,
    ContextPtr context,
    const DataTypes * argument_types)
{
    if (aggregate_function_name_with_params.back() != ')')
    {
        aggregate_function_name = aggregate_function_name_with_params;
        aggregate_function_parameters = Array();
        return;
    }

    size_t pos = aggregate_function_name_with_params.find('(');
    if (pos == std::string::npos || pos + 2 >= aggregate_function_name_with_params.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} doesn't look like aggregate function name in {}.",
                        aggregate_function_name_with_params, error_context);

    aggregate_function_name = aggregate_function_name_with_params.substr(0, pos);
    std::string parameters_str = aggregate_function_name_with_params.substr(pos + 1, aggregate_function_name_with_params.size() - pos - 2);

    if (aggregate_function_name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} doesn't look like aggregate function name in {}.",
                        aggregate_function_name_with_params, error_context);

    ParserExpressionList params_parser(false);
    ASTPtr args_ast = parseQuery(params_parser,
        parameters_str.data(), parameters_str.data() + parameters_str.size(),
        "parameters of aggregate function in " + error_context,
        0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    if (args_ast->children.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect list of parameters to aggregate function {}",
            aggregate_function_name);

    QueryTreeNodes constant_nodes;
    aggregate_function_parameters = getAggregateFunctionParametersArray(args_ast, error_context, context, argument_types ? &constant_nodes : nullptr);

    /// A parameter that holds a `FixedString` is read through the type of the arguments, as the parameters of a direct call of the function are.
    if (argument_types)
        adaptFunctionParametersToArgumentTypes(aggregate_function_name, *argument_types, constant_nodes, aggregate_function_parameters);
}

}
