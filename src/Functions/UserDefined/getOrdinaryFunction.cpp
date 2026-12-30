#include <Functions/UserDefined/getOrdinaryFunction.h>

#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedWebAssembly.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int FUNCTION_CANNOT_HAVE_PARAMETERS;
}

FunctionOverloadResolverPtr tryGetOrdinaryFunction(const String & name, const ContextPtr & context, const Array & parameters)
{
    const auto check_not_parametric = [&]
    {
        if (!parameters.empty())
            throw Exception(ErrorCodes::FUNCTION_CANNOT_HAVE_PARAMETERS, "Function {} is not parametric", name);
    };

    /// A user defined function cannot have the name of a function of `FunctionFactory`, so the order does not matter.
    if (auto function = FunctionFactory::instance().tryGet(name, context))
    {
        check_not_parametric();
        return function;
    }

    if (auto function = UserDefinedExecutableFunctionFactory::tryGet(name, context, parameters))
        return function;

    /// The stored definition of a WebAssembly function outlives the engine that runs it.
    const auto stored_definition = UserDefinedSQLFunctionFactory::instance().tryGet(name);
    if (!stored_definition || !stored_definition->as<ASTCreateWasmFunctionQuery>())
        return nullptr;

    UserDefinedWebAssemblyFunctionFactory::checkWebAssemblyIsAvailable(context);
    auto function = UserDefinedWebAssemblyFunctionFactory::instance().tryGet(name, context);
    if (function)
        check_not_parametric();
    return function;
}

FunctionOverloadResolverPtr getOrdinaryFunction(const String & name, const ContextPtr & context, const Array & parameters)
{
    if (auto function = tryGetOrdinaryFunction(name, context, parameters))
        return function;

    FunctionFactory::instance().throwUnknownFunction(name);
}

}
