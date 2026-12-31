#pragma once

#include <Core/Field.h>
#include <Interpreters/Context_fwd.h>

#include <memory>


namespace DB
{

class IFunctionOverloadResolver;
using FunctionOverloadResolverPtr = std::shared_ptr<IFunctionOverloadResolver>;

/// An ordinary function by name: a function of `FunctionFactory`, an executable user defined function or a WebAssembly
/// user defined function. Returns nullptr if none has this name. `parameters` go to an executable user defined function.
/// The others throw `FUNCTION_CANNOT_HAVE_PARAMETERS` on them. A stored WebAssembly one without the engine throws `SUPPORT_IS_DISABLED`.
FunctionOverloadResolverPtr tryGetOrdinaryFunction(const String & name, const ContextPtr & context, const Array & parameters = {});

/// The same, but throws `UNKNOWN_FUNCTION` with the hints of `FunctionFactory`.
FunctionOverloadResolverPtr getOrdinaryFunction(const String & name, const ContextPtr & context, const Array & parameters = {});

}
