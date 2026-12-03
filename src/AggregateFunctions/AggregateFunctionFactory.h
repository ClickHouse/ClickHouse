#pragma once

#include <AggregateFunctions/IAggregateFunction.h>
#include <Parsers/NullsAction.h>
#include <Common/FunctionDocumentation.h>
#include <Common/IFactoryWithAliases.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Names.h>

#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>
#include <optional>


namespace DB
{
struct Settings;

class Context;
class IDataType;

using DataTypePtr = std::shared_ptr<const IDataType>;
using DataTypes = VectorWithMemoryTracking<DataTypePtr>;

class ASTFunction;

/**
 * The invoker has arguments: name of aggregate function, types of arguments, values of parameters.
 * Parameters are for "parametric" aggregate functions.
 * For example, in quantileWeighted(0.9)(x, weight), 0.9 is "parameter" and x, weight are "arguments".
 * `Settings` is null when the function is constructed outside a query, e.g. while a background
 * thread parses an `AggregateFunction(...)` type name.
 */
using AggregateFunctionCreator = std::function<AggregateFunctionPtr(const String &, const DataTypes &, const Array &, const Settings *)>;

struct AggregateFunctionWithProperties
{
    AggregateFunctionCreator creator;
    FunctionDocumentation documentation;
    AggregateFunctionProperties properties;

    AggregateFunctionWithProperties() = default;
    AggregateFunctionWithProperties(const AggregateFunctionWithProperties &) = default;
    AggregateFunctionWithProperties & operator = (const AggregateFunctionWithProperties &) = default;

    template <typename Creator>
    requires (!std::is_same_v<Creator, AggregateFunctionWithProperties>)
    AggregateFunctionWithProperties(Creator creator_, FunctionDocumentation documentation_, AggregateFunctionProperties properties_ = {}) /// NOLINT
        : creator(std::forward<Creator>(creator_)), documentation(std::move(documentation_)), properties(std::move(properties_))
    {
    }
};


/** Creates an aggregate function by name.
  */
class AggregateFunctionFactory final : private boost::noncopyable, public IFactoryWithAliases<AggregateFunctionWithProperties>
{
public:
    static AggregateFunctionFactory & instance();

    /// Register a function by its name.
    /// No locking, you must register all functions before usage of get.
    void registerFunction(
        const String & name,
        Value creator,
        Case case_sensitiveness = Case::Sensitive);

    /// Register how to transform from one aggregate function to other based on NullsAction
    /// Registers them both ways:
    /// SOURCE + RESPECT NULLS will be transformed to TARGET
    /// TARGET + IGNORE NULLS will be transformed to SOURCE
    void registerNullsActionTransformation(const String & source_ignores_nulls, const String & target_respect_nulls);

    /// Throws an exception if not found.
    ///
    /// If `implicit_merge_of_states` is true, a function called with a single argument that is a state of the same function
    /// (`AggregateFunction(...)`) merges the states, as with the -Merge combinator: `sum(state)` is created as `sumMerge(state)`,
    /// and `sumIf(state, cond)` as `sumMergeIf(state, cond)`. The created function has the name with the explicit combinator,
    /// so it is created the same way from its name without this flag, for example, from the name of the type of its intermediate states.
    /// The flag is for the functions written in a query. It must not be set for the functions in the names of data types:
    /// `AggregateFunction(any, AggregateFunction(any, String))` is the function `any` of states, with the states as the values.
    AggregateFunctionPtr
    get(const String & name,
        NullsAction action,
        const DataTypes & argument_types,
        const Array & parameters,
        AggregateFunctionProperties & out_properties,
        bool implicit_merge_of_states = false) const;

    /// Get properties if the aggregate function exists.
    [[nodiscard]] std::optional<AggregateFunctionProperties> tryGetProperties(String name, NullsAction action) const;

    [[nodiscard]] bool isAggregateFunctionName(const String & name) const;

    [[nodiscard]] FunctionDocumentation getDocumentation(const String & name) const;

private:
    /// The argument types after the conversion of the `Variant` arguments that the function, or the outermost combinator,
    /// does not support according to `AggregateFunctionProperties::variant_arguments_conversion` and `VariantArgumentsOfNestedFunction`.
    /// Every such argument is converted to `Nullable` of the least common supertype of its alternatives by `AggregateFunctionVariantAdapter`,
    /// also inside an argument of a combinator like -ForEach (`Array(Variant(...))`). Returns an empty vector if nothing is converted.
    /// If `including_nested` is true, the arguments that are converted by the nested function of a combinator
    /// with `VariantArgumentsOfNestedFunction::Forwarded` are included as well.
    [[nodiscard]] DataTypes getVariantArgumentsConversion(
        const String & name, NullsAction action, const DataTypes & argument_types, bool including_nested) const;

    AggregateFunctionPtr getImpl(
        const String & name,
        NullsAction action,
        const DataTypes & argument_types,
        const Array & parameters,
        AggregateFunctionProperties & out_properties,
        bool has_null_arguments,
        bool implicit_merge_of_states) const;

    /// If the function `name` is called with a single argument that is a state of the same function, returns the function
    /// that merges the states, the same as the function with the -Merge combinator. Otherwise, returns nullptr.
    /// See `implicit_merge_of_states` in `get`.
    AggregateFunctionPtr tryGetMergeOfStates(
        const String & name,
        NullsAction action,
        const DataTypes & argument_types,
        const Array & parameters,
        AggregateFunctionProperties & out_properties) const;

    /// The name under which the function `name` with `action` is registered, with the aliases resolved and the case normalized,
    /// also under the combinator suffixes. It is the name that the created function returns from `IAggregateFunction::getName`,
    /// if the function follows this convention. Returns the name as is if the function is unknown.
    [[nodiscard]] String getCanonicalName(const String & name, NullsAction action) const;

    using AggregateFunctions = std::unordered_map<String, Value>; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    using ActionMap = NameToNameMap;

    AggregateFunctions aggregate_functions;
    /// Mapping from functions with `RESPECT NULLS` modifier to actual aggregate function names
    /// Example: `any(x) RESPECT NULLS` should be executed as function `any_respect_nulls`
    ActionMap respect_nulls;
    /// Same as above for `IGNORE NULLS` modifier
    ActionMap ignore_nulls;
    [[nodiscard]] const AggregateFunctionWithProperties * getAssociatedFunctionByNullsAction(const String & name, NullsAction action) const;
    /// Name-only variant: the registered name that `name` resolves to under `action` (see the definition).
    [[nodiscard]] String getAssociatedNameByNullsAction(const String & name, NullsAction action) const;
    /// Helper for the above: adjusts a name that still carries combinator suffixes (strip the suffix,
    /// adjust the nested name for `action`, re-append). Returns nothing for base function names.
    [[nodiscard]] std::optional<String> getAssociatedNameUnderCombinatorSuffix(const String & name, NullsAction action) const;

    /// Case insensitive aggregate functions will be additionally added here with lowercased name.
    AggregateFunctions case_insensitive_aggregate_functions;

    [[nodiscard]] const AggregateFunctions & getMap() const override { return aggregate_functions; }

    [[nodiscard]] const AggregateFunctions & getCaseInsensitiveMap() const override { return case_insensitive_aggregate_functions; }

    [[nodiscard]] String getFactoryName() const override { return "AggregateFunctionFactory"; }

};

struct AggregateUtils
{
    static bool isAggregateFunction(const ASTFunction & node);
};

const String & getAggregateFunctionCanonicalNameIfAny(const String & name);

}
