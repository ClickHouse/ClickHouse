#include <Functions/UserDefined/FunctionProperties.h>

#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/getOrdinaryFunction.h>
#include <Parsers/ASTFunction.h>


namespace DB
{

namespace
{

/// If no function has this name, either returns `std::nullopt` or throws `UNKNOWN_FUNCTION`, depending on `throw_if_unknown`.
std::optional<FunctionProperties> getFunctionPropertiesImpl(
    const String & function_name, const ContextPtr & context, bool throw_if_unknown, bool can_be_user_defined_sql_function_call)
{
    /// An `EXECUTABLE` UDF is not stateful, so only its `deterministic` flag matters. Read it from the
    /// configuration instead of instantiating the function: `UserDefinedExecutableFunctionFactory::tryGet`
    /// builds a `UserDefinedFunction` with an empty `parameters` array, and that constructor throws
    /// `BAD_ARGUMENTS` for a parametric UDF such as `test_function_parameter_python(1)(k)`, which would
    /// turn a mere check of the properties into a query failure.
    if (const auto is_deterministic = UserDefinedExecutableFunctionFactory::tryGetIsDeterministic(function_name, context))
        return FunctionProperties{
            .name = function_name,
            .is_deterministic = *is_deterministic,
            .is_deterministic_in_scope_of_query = *is_deterministic,
            .is_stateful = false,
            .depends_on_evaluated_rows = false,
            .is_higher_order = false};

    const auto function = can_be_user_defined_sql_function_call
        ? tryGetOrdinaryFunction(function_name, context)
        : FunctionFactory::instance().tryGet(function_name, context);

    if (!function)
    {
        if (throw_if_unknown)
            FunctionFactory::instance().throwUnknownFunction(function_name);
        return std::nullopt;
    }

    return FunctionProperties{
        .name = function->getName(),
        .is_deterministic = function->isDeterministic(),
        .is_deterministic_in_scope_of_query = function->isDeterministicInScopeOfQuery(),
        .is_stateful = function->isStateful(),
        .depends_on_evaluated_rows = function->isBlockDependent({}) || function->hasObservableSideEffects(),
        .is_higher_order = function->isHigherOrderFunction()};
}

}

std::optional<FunctionProperties> tryGetFunctionProperties(const String & function_name, const ContextPtr & context)
{
    return getFunctionPropertiesImpl(function_name, context, /*throw_if_unknown=*/ false, /*can_be_user_defined_sql_function_call=*/ true);
}

std::optional<FunctionProperties> tryGetFunctionProperties(const ASTFunction & function, const ContextPtr & context)
{
    return getFunctionPropertiesImpl(function.name, context, /*throw_if_unknown=*/ false, canBeUserDefinedSQLFunctionCall(function));
}

FunctionProperties getFunctionProperties(const String & function_name, const ContextPtr & context)
{
    /// The result is never empty here: an unknown name throws.
    return *getFunctionPropertiesImpl(function_name, context, /*throw_if_unknown=*/ true, /*can_be_user_defined_sql_function_call=*/ true);
}

}
