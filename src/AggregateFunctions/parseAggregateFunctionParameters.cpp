#include <AggregateFunctions/parseAggregateFunctionParameters.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Common/FieldVisitorHash.h>
#include <Common/SipHash.h>

#include <Parsers/ASTLiteral.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>

#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int PARAMETERS_TO_AGGREGATE_FUNCTIONS_MUST_BE_LITERALS;
}

Array getAggregateFunctionParametersArray(const ASTPtr & expression_list, const std::string & error_context, ContextPtr context)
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
    }

    return params_row;
}


void getAggregateFunctionNameAndParametersArray(
    const std::string & aggregate_function_name_with_params,
    std::string & aggregate_function_name,
    Array & aggregate_function_parameters,
    const std::string & error_context,
    ContextPtr context)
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

    aggregate_function_parameters = getAggregateFunctionParametersArray(args_ast, error_context, context);
}


void CachedAggregateFunctionNameAndParameters::get(
    const std::string & aggregate_function_name_with_params,
    std::string & aggregate_function_name,
    Array & aggregate_function_parameters,
    const std::string & error_context,
    const std::function<ContextPtr()> & get_context) const
{
    {
        std::lock_guard lock(mutex);
        if (parsed && parsed->name_with_params == aggregate_function_name_with_params)
        {
            aggregate_function_name = parsed->name;
            aggregate_function_parameters = parsed->parameters;
            return;
        }
    }

    getAggregateFunctionNameAndParametersArray(
        aggregate_function_name_with_params, aggregate_function_name, aggregate_function_parameters, error_context, get_context());

    std::lock_guard lock(mutex);
    parsed = Parsed{aggregate_function_name_with_params, aggregate_function_name, aggregate_function_parameters};
}


void CachedAggregateFunctionNameAndParameters::checkAllowedBySettings(
    const std::string & aggregate_function_name_with_params,
    const IAggregateFunction & aggregate_function,
    const std::function<ContextPtr()> & get_context) const
{
    {
        std::lock_guard lock(mutex);
        if (parsed && parsed->name_with_params == aggregate_function_name_with_params && parsed->checked_against_settings)
            return;
    }

    ContextPtr context = get_context();
    if (context->shouldCheckAggregateFunctionsAgainstSettings())
        aggregate_function.checkAllowedBySettings(context->getSettingsRef());

    std::lock_guard lock(mutex);
    if (parsed && parsed->name_with_params == aggregate_function_name_with_params)
        parsed->checked_against_settings = true;
}


void updateHashOfAggregateFunctionWithParameters(SipHash & hash, const IAggregateFunction & aggregate_function)
{
    hash.update(aggregate_function.getName());
    const Array & parameters = aggregate_function.getParameters();
    hash.update(parameters.size());
    for (const auto & parameter : parameters)
        applyVisitor(FieldVisitorHash(hash), parameter);
    aggregate_function.updateHash(hash);
}

}
