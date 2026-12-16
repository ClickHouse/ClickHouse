#pragma once

#include <Core/Field.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

#include <functional>
#include <mutex>
#include <optional>

class SipHash;

namespace DB
{

struct Array;
class IAggregateFunction;

Array getAggregateFunctionParametersArray(
    const ASTPtr & expression_list,
    const std::string & error_context,
    ContextPtr context);

void getAggregateFunctionNameAndParametersArray(
    const std::string & aggregate_function_name_with_params,
    std::string & aggregate_function_name,
    Array & aggregate_function_parameters,
    const std::string & error_context,
    ContextPtr context);

/// Hashes an aggregate created by a function that takes its name with the parameters as a constant argument
/// (`arrayReduce`, `arrayReduceInRanges`, `initializeAggregation`): its name, the evaluated parameters and the settings
/// it captured (see `IAggregateFunction::updateHash`). The parameters are evaluated with the settings of the scope
/// that parsed the name, e.g. the delimiter `toString(toFixedString('x', 2))` of `groupConcat` depends on
/// `cast_fixed_string_to_string_strip_trailing_zeros`, while the constant argument is the same text.
void updateHashOfAggregateFunctionWithParameters(SipHash & hash, const IAggregateFunction & aggregate_function);

/// Remembers the result of `getAggregateFunctionNameAndParametersArray` for the functions that take the name of an
/// aggregate as a constant argument (`arrayReduce` and the like). Their resolver can be asked to build the function
/// again during the execution (by the adaptors for `Dynamic` and `Variant` arguments), when the context of the scope
/// it was created in may have expired. The name is parsed during the analysis, while the context is alive, and the
/// later builds with the same name reuse the result.
class CachedAggregateFunctionNameAndParameters
{
public:
    void get(
        const std::string & aggregate_function_name_with_params,
        std::string & aggregate_function_name,
        Array & aggregate_function_parameters,
        const std::string & error_context,
        const std::function<ContextPtr()> & get_context) const;

    /// Checks the aggregate built from the name against the settings of the scope (`IAggregateFunction::checkAllowedBySettings`,
    /// not for stored definitions, see `Context::shouldCheckAggregateFunctionsAgainstSettings`). The check is made once per
    /// name, while the context is alive: the later builds with the same name, which may happen after the context expired,
    /// skip it. It depends only on the name and the parameters.
    void checkAllowedBySettings(
        const std::string & aggregate_function_name_with_params,
        const IAggregateFunction & aggregate_function,
        const std::function<ContextPtr()> & get_context) const;

private:
    struct Parsed
    {
        std::string name_with_params;
        std::string name;
        Array parameters;
        bool checked_against_settings = false;
    };

    mutable std::mutex mutex;
    mutable std::optional<Parsed> parsed;
};

}
