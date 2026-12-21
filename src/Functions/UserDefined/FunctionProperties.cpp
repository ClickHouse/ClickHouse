#include <Functions/UserDefined/FunctionProperties.h>

#include <Functions/FunctionFactory.h>
#include <Functions/UnregisteredFunction.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedWebAssembly.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/ASTFunction.h>


namespace DB
{

namespace
{

/// If no function has this name, either returns `std::nullopt` or throws `UNKNOWN_FUNCTION`, depending on `throw_if_unknown`.
std::optional<FunctionProperties> getFunctionPropertiesImpl(
    const String & function_name, const ContextPtr & context, bool throw_if_unknown, bool can_be_user_defined_sql_function_call)
{
    if (tryGetUnregisteredFunction(function_name))
        return FunctionProperties{.name = function_name};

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
            .is_stateful = false};

    FunctionOverloadResolverPtr function;

    /// `WASM` functions are stored together with the SQL user-defined ones. A SQL one is skipped: it is replaced by its body
    /// before an expression gets here.
    const auto user_defined_function
        = can_be_user_defined_sql_function_call ? UserDefinedSQLFunctionFactory::instance().tryGet(function_name) : nullptr;
    if (user_defined_function && user_defined_function->as<ASTCreateWasmFunctionQuery>())
    {
        UserDefinedWebAssemblyFunctionFactory::checkWebAssemblyIsAvailable(context);
        function = UserDefinedWebAssemblyFunctionFactory::instance().tryGet(function_name, context);
    }

    if (!function)
    {
        /// `get` throws `UNKNOWN_FUNCTION` with hints, and with a note if the name belongs to an aggregate function.
        const auto & factory = FunctionFactory::instance();
        function = throw_if_unknown ? factory.get(function_name, context) : factory.tryGet(function_name, context);
    }

    if (!function)
        return std::nullopt;

    return FunctionProperties{
        .name = function->getName(),
        .is_deterministic = function->isDeterministic(),
        .is_deterministic_in_scope_of_query = function->isDeterministicInScopeOfQuery(),
        .is_stateful = function->isStateful()};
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
