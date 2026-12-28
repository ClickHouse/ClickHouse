#pragma once

#include <Core/Field.h>
#include <Interpreters/Context_fwd.h>

#include <memory>


namespace DB
{

class IFunctionOverloadResolver;
using FunctionOverloadResolverPtr = std::shared_ptr<IFunctionOverloadResolver>;

/// An ordinary function by name: a function of `FunctionFactory`, an executable user defined function or a WebAssembly
/// user defined function. Returns nullptr if none has this name. `parameters` go to an executable user defined function;
/// the other ones throw `FUNCTION_CANNOT_HAVE_PARAMETERS` if there are any. Throws `SUPPORT_IS_DISABLED` for a stored
/// WebAssembly user defined function on a server without the engine.
FunctionOverloadResolverPtr tryGetOrdinaryFunction(const String & name, const ContextPtr & context, const Array & parameters = {});

/// The same, but throws `UNKNOWN_FUNCTION` with the hints of `FunctionFactory`.
FunctionOverloadResolverPtr getOrdinaryFunction(const String & name, const ContextPtr & context, const Array & parameters = {});

}
