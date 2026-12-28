#pragma once

#include <Interpreters/Context_fwd.h>
#include <base/types.h>


namespace DB
{

class IFunctionOverloadResolver;

/// `GRANT FUNCTION ON <name>` is required for the functions listed in `access_control_improvements.functions_requiring_grant`.
/// Both functions below do nothing when that list is empty, which is the default, so the callers pay a single relaxed
/// atomic load. Aggregate function names are rejected when the configuration is loaded, so only ordinary and user
/// defined functions get here.
///
/// The grant is checked when a listed function is built for a query, like the privileges of `demangle`, `getMacro`
/// and the other functions which require one (see `IFunctionOverloadResolver::checkAccessOnBuild`): functions are also
/// created only to look at their properties, which needs no grant. So `FunctionFactory` passes every function it
/// creates to `requireFunctionGrantIfListed`.
///
/// What `FunctionFactory` does not create is checked by name with `checkFunctionAccess` where a call is resolved:
/// user defined functions and calls which are handled without building their function, in
/// `QueryAnalyzer::resolveFunction`, `ActionsVisitor` and `UserDefinedSQLFunctionVisitor`. The functions which the
/// optimizations of the query tree build themselves are checked by name in `PlannerActionsVisitor`.
void requireFunctionGrantIfListed(IFunctionOverloadResolver & resolver, const ContextPtr & context, const String & function_name);
void checkFunctionAccess(const ContextPtr & context, const String & function_name);

}
