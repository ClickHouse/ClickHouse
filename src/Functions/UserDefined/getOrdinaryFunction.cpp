#include <Functions/UserDefined/getOrdinaryFunction.h>

#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedWebAssembly.h>


namespace DB
{

FunctionOverloadResolverPtr tryGetOrdinaryFunction(const String & name, const ContextPtr & context, const Array & parameters)
{
    /// A user defined function cannot have the name of a function of `FunctionFactory`, so the order does not matter.
    if (auto function = FunctionFactory::instance().tryGet(name, context))
        return function;

    if (auto function = UserDefinedExecutableFunctionFactory::tryGet(name, context, parameters))
        return function;

    return UserDefinedWebAssemblyFunctionFactory::instance().tryGet(name, context);
}

FunctionOverloadResolverPtr getOrdinaryFunction(const String & name, const ContextPtr & context, const Array & parameters)
{
    if (auto function = tryGetOrdinaryFunction(name, context, parameters))
        return function;

    FunctionFactory::instance().throwUnknownFunction(name);
}

}
