#pragma once

#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>

#include <optional>


namespace DB
{

class ASTFunction;

/// The properties of a function that checks and optimizations need before the function is applied to arguments.
struct FunctionProperties
{
    /// For a function of `FunctionFactory` it is the canonical name, which can differ in case from the given one.
    String name;
    /// The same arguments give the same result in every query, unlike e.g. `rand`.
    bool is_deterministic = true;
    /// The same arguments give the same result within one query, e.g. `now`.
    bool is_deterministic_in_scope_of_query = true;
    /// The result depends on other rows or on their order, e.g. `runningDifference`.
    bool is_stateful = false;
    /// The result depends on the block, e.g. `JSONDynamicPaths`, or evaluating it is observable, e.g. `sleep`.
    bool depends_on_evaluated_rows = false;
    bool is_higher_order = false;
};

/// The properties of the function with this name: an `EXECUTABLE` or `WASM` user-defined function, or a function of
/// `FunctionFactory`. Returns `std::nullopt` if no function has this name, e.g. for `exists` or an aggregate function.
/// Throws if the name belongs to a `WASM` function, but WebAssembly is not available.
std::optional<FunctionProperties> tryGetFunctionProperties(const String & function_name, const ContextPtr & context);

/// The same for the function that this node calls. A node written with operator syntax is never a call
/// of a function of the SQL-object storage.
std::optional<FunctionProperties> tryGetFunctionProperties(const ASTFunction & function, const ContextPtr & context);

/// The same, but throws `UNKNOWN_FUNCTION` if no function has this name.
FunctionProperties getFunctionProperties(const String & function_name, const ContextPtr & context);

}
