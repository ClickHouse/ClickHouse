#pragma once

#include <AggregateFunctions/IAggregateFunction.h>
#include <DataTypes/DataTypePtr_fwd.h>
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
    AggregateFunctionPtr
    get(const String & name,
        NullsAction action,
        const DataTypes & argument_types,
        const Array & parameters,
        AggregateFunctionProperties & out_properties) const;

    /// Get properties if the aggregate function exists.
    [[nodiscard]] std::optional<AggregateFunctionProperties> tryGetProperties(String name, NullsAction action) const;

    /// The properties of the function called with the arguments of these types, the same as `get` returns for it.
    /// They differ from the properties by the name for the function `merge`, also under combinators: it has the properties
    /// of the function of the states that it merges, or of all such functions under a combinator with several nested
    /// functions (`mergeTuple`).
    [[nodiscard]] std::optional<AggregateFunctionProperties>
    tryGetProperties(const String & name, NullsAction action, const DataTypes & argument_types) const;

    /// If the function is called with a single argument that is a state of the same function (`AggregateFunction(...)`),
    /// returns the name of the function that merges the states, which is the name with the -Merge combinator:
    /// `sumMerge` for `sum(state)`, and `sumMergeIf` for `sumIf(state, cond)`, where the nested function gets the state.
    /// Under a combinator with several nested functions, every nested function must get a state of the function:
    /// `sumMergeTuple` for `sumTuple((state1, state2))`.
    /// Otherwise, returns nothing: the function is not called with a state, or it is a state of another function.
    ///
    /// It is for the functions written in a query, if the states are merged implicitly there. It is not for the functions
    /// in the names of data types: `AggregateFunction(any, AggregateFunction(any, String))` is the function `any` of states.
    [[nodiscard]] std::optional<String>
    tryGetNameWithMergeOfStates(const String & name, NullsAction action, const DataTypes & argument_types) const;

    [[nodiscard]] bool isAggregateFunctionName(const String & name) const;

    /// The registered spelling of an aggregate function name written in any case, combinator suffixes
    /// included (`uniqexactif` -> `uniqExactIf`), or `nullopt` when nothing matches.
    [[nodiscard]] std::optional<String> tryGetNameWithCombinatorsIgnoringCase(const String & name) const;

    [[nodiscard]] FunctionDocumentation getDocumentation(const String & name) const;

    /// The name of the function for `f(x ORDER BY k)`: `f` with the `OrderBy` combinator applied as the outermost combinator,
    /// except the outermost `State` and `SimpleState` combinators, which stay outside of it, e.g. `sumOrderByState` for `sumState`.
    /// Otherwise a state would be produced from the rows ordered and limited in each part of the data separately,
    /// and merging such states would give a result different from the result of the function over all the rows.
    /// The outermost `If` combinators stay outside as well, e.g. `groupArrayOrderByIf` for `groupArrayIf`, so the rows
    /// are filtered before they are ordered and limited, as for `FILTER (WHERE ...)`, which is parsed as the `If` combinator.
    /// `outer_trailing_arguments` is set to the number of the trailing arguments of these combinators (the conditions):
    /// the sort keys must be passed before them.
    /// Throws if `State` or `SimpleState` is under another combinator, e.g. in `sumStateArray`, because `OrderBy`
    /// cannot be applied inside it without moving the arguments of the outer combinators.
    [[nodiscard]] String getNameWithOrderByCombinator(const String & name, size_t & outer_trailing_arguments) const;

private:
    /// The argument types after the conversion of the `Variant` arguments that the function, or the outermost combinator,
    /// does not support according to `AggregateFunctionProperties::variant_arguments_conversion` and `VariantArgumentsOfNestedFunction`.
    /// Every such argument is converted to `Nullable` of the least common supertype of its alternatives by `AggregateFunctionVariantAdapter`,
    /// also inside an argument of a combinator like -ForEach (`Array(Variant(...))`). Returns an empty vector if nothing is converted.
    /// If `including_nested` is true, the arguments that are converted by the nested function of a combinator
    /// with `VariantArgumentsOfNestedFunction::Forwarded` are included as well.
    [[nodiscard]] DataTypes getVariantArgumentsConversion(
        const String & name, NullsAction action, const DataTypes & argument_types, bool including_nested) const;

    /// Whether there is the `OrderBy` combinator among the combinators of the function, e.g. in `groupArrayOrderByIf`.
    [[nodiscard]] bool hasOrderByCombinator(const String & name) const;

    /// For a function with the `OrderBy` combinator under a combinator with trailing arguments of its own,
    /// e.g. `groupArrayOrderByArgMin('0 ASC')(v, k, m)`: skips the rows where an argument other than a sort key of `OrderBy`
    /// is NULL, e.g. `v` or `m`. Returns nullptr if it is not the case, or if there are no such Nullable arguments.
    [[nodiscard]] AggregateFunctionPtr tryGetWithNullableOwnArgumentsOfOuterCombinator(
        const String & name,
        NullsAction action,
        const DataTypes & argument_types,
        const Array & parameters,
        AggregateFunctionProperties & out_properties) const;

    AggregateFunctionPtr getImpl(
        const String & name,
        NullsAction action,
        const DataTypes & argument_types,
        const Array & parameters,
        AggregateFunctionProperties & out_properties,
        bool has_null_arguments) const;

    /// An aggregate function that gets a state as its single argument: the function itself, or the function nested in it
    /// under combinators, such as `sum` in `sumIf(state, cond)`.
    struct FunctionOfState
    {
        /// The name of the function without the combinators below.
        String name;
        /// The combinators applied to the function, as they are written in the name.
        String combinators;
        /// The types of the states, `DataTypeAggregateFunction`. There is one state, or one state for every nested function
        /// of a combinator with several nested functions (ex: the elements of the tuple of -Tuple).
        DataTypes state_types;
    };

    /// Goes from the function `name` to the functions nested in it under combinators, and returns the first function
    /// that gets a state as its single argument and for which `predicate(name, state_type)` is true.
    /// Under a combinator with several nested functions (-Tuple), every nested function must be such a function.
    /// The function nested in -Merge is called with the arguments of the function of the state instead of the arguments
    /// of the function `name`, and the search continues into it only if `through_merge`.
    template <typename Predicate>
    std::optional<FunctionOfState> tryFindFunctionOfState(
        const String & name, NullsAction action, const DataTypes & argument_types, bool through_merge, Predicate && predicate) const;

    template <typename Predicate>
    std::optional<FunctionOfState> tryFindFunctionOfStateImpl(
        const String & name, NullsAction action, DataTypes types, bool through_merge, Predicate & predicate) const;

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
