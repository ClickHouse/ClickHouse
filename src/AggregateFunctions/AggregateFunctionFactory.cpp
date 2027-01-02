#include <AggregateFunctions/AggregateFunctionNothing.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionVariantAdapter.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionNull.h>
#include <AggregateFunctions/Combinators/AggregateFunctionSimpleState.h>
#include <AggregateFunctions/Combinators/AggregateFunctionState.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/GatherFunctionQuantileVisitor.h>
#include <Parsers/ASTFunction.h>
#include <Common/assert_cast.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/quoteString.h>

static constexpr size_t MAX_AGGREGATE_FUNCTION_NAME_LENGTH = 1000;


namespace DB
{
struct Settings;
namespace Setting
{
    extern const SettingsBool log_queries;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_AGGREGATION;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int UNKNOWN_AGGREGATE_FUNCTION;
}

const String & getAggregateFunctionCanonicalNameIfAny(const String & name)
{
    return AggregateFunctionFactory::instance().getCanonicalNameIfAny(name);
}

void AggregateFunctionFactory::registerFunction(const String & name, Value creator_with_properties, Case case_sensitiveness)
{
    if (creator_with_properties.creator == nullptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AggregateFunctionFactory: "
            "the aggregate function {} has been provided a null constructor", name);

    if (!aggregate_functions.emplace(name, creator_with_properties).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AggregateFunctionFactory: the aggregate function name '{}' is not unique",
            name);

    registerNameIgnoringCase(name);

    if (case_sensitiveness == Case::Insensitive)
    {
        auto key = Poco::toLower(name);
        if (!case_insensitive_aggregate_functions.emplace(key, creator_with_properties).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "AggregateFunctionFactory: "
                "the case insensitive aggregate function name '{}' is not unique", name);
        case_insensitive_name_mapping[key] = name;
    }
}

void AggregateFunctionFactory::registerNullsActionTransformation(const String & source_ignores_nulls, const String & target_respect_nulls)
{
    if (!aggregate_functions.contains(source_ignores_nulls))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "registerNullsActionTransformation: Source aggregation '{}' not found", source_ignores_nulls);

    if (!aggregate_functions.contains(target_respect_nulls))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "registerNullsActionTransformation: Target aggregation '{}' not found", target_respect_nulls);

    if (!respect_nulls.emplace(source_ignores_nulls, target_respect_nulls).second)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "registerNullsActionTransformation: Assignment from '{}' is not unique", source_ignores_nulls);

    if (!ignore_nulls.emplace(target_respect_nulls, source_ignores_nulls).second)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "registerNullsActionTransformation: Assignment from '{}' is not unique", target_respect_nulls);
}

static DataTypes convertLowCardinalityTypesToNested(const DataTypes & types)
{
    DataTypes res_types;
    res_types.reserve(types.size());
    for (const auto & type : types)
        res_types.emplace_back(recursiveRemoveLowCardinality(type));

    return res_types;
}

/// Whether the type is `Variant` or contains `Variant` inside, as the arguments of combinators like -ForEach and -Map,
/// including `Nullable(Tuple(...))`.
static bool containsVariant(const DataTypePtr & type)
{
    if (isVariant(type))
        return true;
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type.get()))
        return containsVariant(nullable->getNestedType());
    if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
        return containsVariant(array->getNestedType());
    if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
        return containsVariant(map->getKeyType()) || containsVariant(map->getValueType());
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
        return std::any_of(tuple->getElements().begin(), tuple->getElements().end(), [](const auto & element) { return containsVariant(element); });
    return false;
}

/// Nullable of the least common supertype of the alternatives of the Variant argument.
static DataTypePtr convertVariantArgument(const DataTypePtr & type, const String & name)
{
    const auto & variant = assert_cast<const DataTypeVariant &>(*type);
    auto supertype = tryGetLeastSupertype(variant.getVariants());
    if (!supertype || !supertype->canBeInsideNullable())
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of argument for aggregate function {}: "
            "the alternatives of the Variant don't have a common supertype that can be inside Nullable{}",
            type->getName(), name, getNumericVariantSupertypeHint(type));
    return makeNullable(removeSimpleAggregateFunction(supertype));
}

bool AggregateFunctionFactory::hasOrderByCombinator(const String & name) const
{
    /// The same order of lookup as in `getImpl`: a function name takes precedence over a combinator suffix.
    String nested_name = getAliasToOrName(name);
    while (!aggregate_functions.contains(nested_name) && !case_insensitive_aggregate_functions.contains(Poco::toLower(nested_name)))
    {
        auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(nested_name);
        if (!combinator)
            return false;

        const auto & combinator_name = combinator->getName();
        if (combinator_name == "OrderBy")
            return true;

        nested_name = getAliasToOrName(nested_name.substr(0, nested_name.size() - combinator_name.size()));
    }
    return false;
}

String AggregateFunctionFactory::getNameWithOrderByCombinator(const String & name, size_t & outer_trailing_arguments) const
{
    auto is_registered = [this](const String & function_name)
    {
        if (aggregate_functions.contains(function_name) || isAlias(function_name))
            return true;
        String function_name_lowercase = Poco::toLower(function_name);
        return case_insensitive_aggregate_functions.contains(function_name_lowercase) || isAlias(function_name_lowercase);
    };

    auto is_state_combinator = [](const String & combinator_name)
    {
        return combinator_name == "State" || combinator_name == "SimpleState";
    };

    /// The combinators from the outermost one, e.g. `State`, `If` for `sumIfState`.
    VectorWithMemoryTracking<String> combinator_names;
    String nested_name = name;
    while (!is_registered(nested_name))
    {
        auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(nested_name);
        if (!combinator)
            break;
        combinator_names.push_back(combinator->getName());
        nested_name.resize(nested_name.size() - combinator_names.back().size());
    }

    /// The outermost `If` combinators also stay outside, so the rows that do not satisfy the condition are filtered out
    /// before they are ordered and limited, e.g. for `groupArray(v ORDER BY k LIMIT 2) FILTER (WHERE c)`,
    /// which is parsed as `groupArrayIf(v, c ORDER BY k LIMIT 2)` and becomes `groupArrayOrderByIf('0 ASC LIMIT 2')(v, k, c)`.
    auto is_outer_combinator = [&](const String & combinator_name)
    {
        return is_state_combinator(combinator_name) || combinator_name == "If";
    };

    size_t outer_combinators = 0;
    while (outer_combinators < combinator_names.size() && is_outer_combinator(combinator_names[outer_combinators]))
        ++outer_combinators;

    for (size_t i = outer_combinators; i < combinator_names.size(); ++i)
        if (is_state_combinator(combinator_names[i]))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "ORDER BY inside the arguments of aggregate function {} is not supported, because the {} combinator "
                "is applied under another combinator. Use the {} combinator directly instead",
                backQuote(name), backQuote(combinator_names[i]), backQuote("OrderBy"));

    String suffix;
    outer_trailing_arguments = 0;
    for (size_t i = outer_combinators; i > 0; --i)
    {
        suffix += combinator_names[i - 1];
        if (combinator_names[i - 1] == "If")
            ++outer_trailing_arguments;
    }

    return name.substr(0, name.size() - suffix.size()) + "OrderBy" + suffix;
}

AggregateFunctionPtr AggregateFunctionFactory::tryGetWithNullableOwnArgumentsOfOuterCombinator(
    const String & name,
    NullsAction action,
    const DataTypes & argument_types,
    const Array & parameters,
    AggregateFunctionProperties & out_properties) const
{
    /// `hasOrderByCombinator` is true, so the name is not a registered function and ends with a combinator suffix.
    auto outer_combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(getAliasToOrName(name));
    if (!outer_combinator || outer_combinator->getName() == "OrderBy")
        return nullptr;

    auto null_combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix("Null");
    if (!null_combinator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find aggregate function combinator "
                        "to apply a function to Nullable arguments.");

    /// Find the positions of the sort keys of `OrderBy` among the arguments. The combinators above it that do not
    /// transform the types of the arguments pass a prefix of them to the nested function, and the rest are their own
    /// arguments, e.g. the condition of `-If` or the key of `-ArgMin`. Otherwise, the adapter is not applied.
    String nested_name = getAliasToOrName(name);
    DataTypes nested_types = null_combinator->transformArguments(argument_types);
    Array nested_parameters = parameters;
    size_t sort_keys_begin = 0;
    size_t sort_keys_end = 0;
    bool is_outermost = true;
    while (true)
    {
        auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(nested_name);
        if (!combinator)
            return nullptr;

        if (combinator->getName() == "OrderBy")
        {
            sort_keys_begin = combinator->getNumberOfNestedArguments(nested_types, nested_parameters);
            sort_keys_end = nested_types.size();
            break;
        }

        if (combinator->transformsArgumentTypes() || combinator->transformsMultipleNestedFunctions())
            return nullptr;

        DataTypes transformed_types = combinator->transformArguments(nested_types);
        if (transformed_types.size() > nested_types.size())
            return nullptr;

        /// If the outermost combinator has no arguments of its own, e.g. `-State` or `-Distinct`, the function
        /// nested in it is created by a recursive call with the same arguments, which applies this adapter if needed.
        if (is_outermost && transformed_types.size() == nested_types.size())
            return nullptr;
        is_outermost = false;

        nested_types = std::move(transformed_types);
        nested_parameters = combinator->transformParameters(nested_parameters);
        nested_name = getAliasToOrName(nested_name.substr(0, nested_name.size() - combinator->getName().size()));
    }

    /// The rows where an argument other than a sort key is NULL are skipped, as for the same combinators over
    /// a function without `OrderBy`: the payload of the nested function as well as the own arguments of the outer combinators.
    /// Then the result is the same as of the equivalent `groupArrayArgMinOrderBy('0 ASC')(v, m, k)`,
    /// where the `Null` adapter is applied to the function under `OrderBy` with the arguments `v` and `m`.
    bool has_nullable_checked_arguments = false;
    bool has_null_checked_arguments = false;
    UInt64 unchecked_arguments_mask = 0;
    for (size_t i = 0; i < argument_types.size(); ++i)
    {
        if (i >= sort_keys_begin && i < sort_keys_end)
        {
            if (i < 64)
                unchecked_arguments_mask |= (1ULL << i);
            continue;
        }
        has_nullable_checked_arguments |= argument_types[i]->isNullable();
        has_null_checked_arguments |= argument_types[i]->onlyNull();
    }

    if (!has_nullable_checked_arguments)
        return nullptr;

    /// An argument of the type `Nullable(Nothing)` is processed by the `Null` combinator as usual,
    /// so the result is `NULL` or a default value, e.g. for `groupArrayOrderByArgMin('0 ASC')(v, k, NULL)`.
    if (has_null_checked_arguments)
    {
        AggregateFunctionPtr nested_function = getImpl(
            name, action, null_combinator->transformArguments(argument_types), null_combinator->transformParameters(parameters),
            out_properties, /* has_null_arguments = */ true);
        return null_combinator->transformAggregateFunction(nested_function, out_properties, argument_types, parameters);
    }

    DataTypes checked_types = argument_types;
    for (size_t i = 0; i < checked_types.size(); ++i)
        if (i < sort_keys_begin || i >= sort_keys_end)
            checked_types[i] = removeNullable(checked_types[i]);

    auto nested_function = getImpl(name, action, checked_types, parameters, out_properties, false);
    if (!nested_function)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AggregateFunctionFactory returned nullptr");

    bool return_type_is_nullable = !out_properties.returns_default_when_only_null && nested_function->getResultType()->canBeInsideNullable();
    if (return_type_is_nullable)
        return std::make_shared<AggregateFunctionNullVariadic<true, true>>(nested_function, argument_types, parameters, unchecked_arguments_mask);
    return std::make_shared<AggregateFunctionNullVariadic<false, true>>(nested_function, argument_types, parameters, unchecked_arguments_mask);
}

/// Whether the function is `nothing`, `nothingNull` or `nothingUInt64`, possibly with combinators, e.g. `nothingNullArray`.
static bool isNothingPlaceholder(String name)
{
    while (true)
    {
        if (name == NameAggregateFunctionNothing::name || name == NameAggregateFunctionNothingNull::name
            || name == NameAggregateFunctionNothingUInt64::name)
            return true;
        auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name);
        if (!combinator)
            return false;
        name.resize(name.size() - combinator->getName().size());
    }
}

/// Keep the state combinators outside the adapter, so `Aggregator` can unwrap them and call the
/// adapter's batch methods instead of the per-row methods inherited by the state combinators.
static AggregateFunctionPtr wrapInternalNulls(
    const AggregateFunctionPtr & function, const DataTypes & arguments, const Array & parameters)
{
    if (const auto * state = typeid_cast<const AggregateFunctionState *>(function.get()))
    {
        auto nested = wrapInternalNulls(state->getNestedFunction(), arguments, parameters);
        return std::make_shared<AggregateFunctionState>(nested, function->getArgumentTypes(), function->getParameters());
    }

    if (const auto * simple_state = typeid_cast<const AggregateFunctionSimpleState *>(function.get()))
    {
        auto nested = wrapInternalNulls(simple_state->getNestedFunction(), arguments, parameters);
        return std::make_shared<AggregateFunctionSimpleState>(nested, function->getArgumentTypes(), function->getParameters());
    }

    return std::make_shared<AggregateFunctionInternalNulls>(function, arguments, parameters);
}

AggregateFunctionPtr AggregateFunctionFactory::get(
    const String & name,
    NullsAction action,
    const DataTypes & argument_types,
    const Array & parameters,
    AggregateFunctionProperties & out_properties) const
{
    /// This to prevent costly string manipulation in parsing the aggregate function combinators.
    /// Example: avgArrayArrayArrayArray...(1000 times)...Array
    if (name.size() > MAX_AGGREGATE_FUNCTION_NAME_LENGTH)
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too long name of aggregate function, maximum: {}", MAX_AGGREGATE_FUNCTION_NAME_LENGTH);

    auto types_without_low_cardinality = convertLowCardinalityTypesToNested(argument_types);

    if (std::any_of(types_without_low_cardinality.begin(), types_without_low_cardinality.end(),
            [](const auto & type) { return containsVariant(type); }))
    {
        /// Apply the function to Nullable of the least common supertype of the alternatives of every Variant argument
        /// that is not supported. Other arguments, including other Variant arguments, are passed as is.
        auto nested_types = getVariantArgumentsConversion(name, action, types_without_low_cardinality, /* including_nested = */ false);
        if (!nested_types.empty())
        {
            auto nested_function = get(name, action, nested_types, parameters, out_properties);

            /// The `Null` combinator replaces the function with `nothingNull` or `nothingUInt64` if an argument is
            /// only `NULL`, also under other combinators, such as `nothingNullArray` for `avgArgMaxArray([v], [NULL])`.
            /// The state type of the result refers to the function by its name with the original arguments, and it is
            /// parsed this way, e.g. in the header received from a remote shard. If the function with that name does
            /// not convert the original arguments, as the placeholders accept any arguments, build it in the same way.
            /// Otherwise the functions of the same state type differ.
            String nested_name = nested_function->getName();
            if (nested_name != name && isNothingPlaceholder(nested_name)
                && getVariantArgumentsConversion(nested_name, NullsAction::EMPTY, types_without_low_cardinality, /* including_nested = */ false).empty())
                return get(nested_name, NullsAction::EMPTY, types_without_low_cardinality, nested_function->getParameters(), out_properties);

            return std::make_shared<AggregateFunctionVariantAdapter>(nested_function, types_without_low_cardinality, nested_types, parameters);
        }
    }

    /// If one of the types is Nullable, we apply aggregate function combinator "Null", unless the function
    /// handles the nullability itself, such as any_value_respect_nulls. The function `merge` handles it
    /// if the function of the states that it merges does, so the properties are found by the arguments.
    auto properties = tryGetProperties(name, action, types_without_low_cardinality);
    bool is_window_function = properties.has_value() && properties->is_window_function;

    /// The `OrderBy` combinator handles Nullable arguments itself: the `Null` wrapper is not applied on top of it,
    /// because that would drop the rows where only a sort key is NULL (they must be ordered according to
    /// NULLS FIRST/LAST instead). This also holds when `OrderBy` is not the outermost combinator,
    /// e.g. `groupArrayOrderByIf('0 ASC NULLS FIRST')(v, k, cond)` or `groupArrayOrderByState('0 ASC')(v, k)`:
    /// the outer combinators cannot tell the sort keys from the other arguments. Every nested function is created
    /// by a recursive call with its own arguments only, and the call for the function under `OrderBy`
    /// applies the `Null` wrapper to it. So the state under `-State` is the same as the state of the function without it.
    bool is_order_by_combinator = hasOrderByCombinator(name);

    /// But the outermost combinator may consume trailing arguments of its own, which do not reach `OrderBy`,
    /// e.g. the key of `-ArgMin` in `groupArrayOrderByArgMin('0 ASC')(v, k, m)` or the condition of `-If`.
    /// Then the rows where an argument other than a sort key is NULL are skipped, as for the same combinator over
    /// a function without `OrderBy`, so the result is the same as of the equivalent `groupArrayArgMinOrderBy('0 ASC')(v, m, k)`.
    if (is_order_by_combinator && !is_window_function)
    {
        if (auto function = tryGetWithNullableOwnArgumentsOfOuterCombinator(name, action, types_without_low_cardinality, parameters, out_properties))
            return function;
    }

    /// The same applies to the adapter for `Variant` and `Dynamic` arguments, which store `NULL` as one of their values.
    auto wrap_internal_nulls = [&](AggregateFunctionPtr function, const DataTypes & types, const Array & params)
    {
        if (function && !is_window_function && !is_order_by_combinator && std::any_of(types.begin(), types.end(),
                [](const auto & type) { return canContainNull(*type) && !type->isNullable(); }))
            function = wrapInternalNulls(function, types, params);
        return function;
    };

    if (!is_window_function && !is_order_by_combinator && std::any_of(types_without_low_cardinality.begin(), types_without_low_cardinality.end(),
        [](const auto & type) { return type->isNullable(); }))
    {
        AggregateFunctionCombinatorPtr combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix("Null");
        if (!combinator)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find aggregate function combinator "
                            "to apply a function to Nullable arguments.");

        DataTypes nested_types = combinator->transformArguments(types_without_low_cardinality);
        Array nested_parameters = combinator->transformParameters(parameters);

        bool has_null_arguments = std::any_of(types_without_low_cardinality.begin(), types_without_low_cardinality.end(),
            [](const auto & type) { return type->onlyNull(); });

        AggregateFunctionPtr nested_function = getImpl(
            name, action, nested_types, nested_parameters, out_properties, has_null_arguments);

        /// Functions from `Nothing` can return nullptr.
        auto function = combinator->transformAggregateFunction(
            nested_function, out_properties, types_without_low_cardinality, parameters);
        return wrap_internal_nulls(std::move(function), types_without_low_cardinality, parameters);
    }

    auto with_original_arguments = getImpl(
        name, action, types_without_low_cardinality, parameters, out_properties, false);

    if (!with_original_arguments)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AggregateFunctionFactory returned nullptr");
    return wrap_internal_nulls(std::move(with_original_arguments), types_without_low_cardinality, parameters);
}

const AggregateFunctionWithProperties *
AggregateFunctionFactory::getAssociatedFunctionByNullsAction(const String & name, NullsAction action) const
{
    if (action == NullsAction::RESPECT_NULLS)
    {
        auto it = respect_nulls.find(name);
        if (it == respect_nulls.end())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Function {} does not support RESPECT NULLS", name);
        if (auto associated_it = aggregate_functions.find(it->second); associated_it != aggregate_functions.end())
            return &associated_it->second;
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unable to find the function {} (equivalent to '{} RESPECT NULLS')", it->second, name);
    }

    if (action == NullsAction::IGNORE_NULLS)
    {
        if (auto it = ignore_nulls.find(name); it != ignore_nulls.end())
        {
            if (auto associated_it = aggregate_functions.find(it->second); associated_it != aggregate_functions.end())
                return &associated_it->second;
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unable to find the function {} (equivalent to '{} IGNORE NULLS')", it->second, name);
        }
        /// We don't throw for IGNORE NULLS of other functions because that's the default in CH
    }

    return nullptr;
}

String AggregateFunctionFactory::getAssociatedNameByNullsAction(const String & name, NullsAction action) const
{
    /// Name-only counterpart of getAssociatedFunctionByNullsAction: it returns the registered name of
    /// the function `name` resolves to under `action`, reading the same maps. It exists so the -Tuple
    /// combinator can name the shared tuple state after the action-adjusted base aggregate without
    /// instantiating a specific element. `name` is expected to be already alias-resolved by the caller;
    /// the lowercase fallbacks mirror how getImpl() looks up case-insensitive functions.
    ///
    /// The maps hold only base aggregate names, but the -Tuple combinator's nested name can itself
    /// carry further combinator suffixes (e.g. anyRespectNullsStateTuple nests anyRespectNullsState).
    /// getImpl() applies `action` at the base of that chain when it instantiates the elements, so the
    /// shared name must be adjusted at the base of the chain too: strip combinator suffixes, adjust,
    /// and re-append. Otherwise the name would identify a different state than the elements actually
    /// hold, and a -State type-name round-trip (e.g. via a distributed query) would reconstruct a
    /// mismatched function.
    if (action == NullsAction::RESPECT_NULLS)
    {
        if (auto it = respect_nulls.find(name); it != respect_nulls.end())
            return it->second;
        if (auto it = respect_nulls.find(Poco::toLower(name)); it != respect_nulls.end())
            return it->second;
        if (auto adjusted = getAssociatedNameUnderCombinatorSuffix(name, action))
            return *adjusted;
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Function {} does not support RESPECT NULLS", name);
    }

    if (action == NullsAction::IGNORE_NULLS)
    {
        if (auto it = ignore_nulls.find(name); it != ignore_nulls.end())
            return it->second;
        if (auto it = ignore_nulls.find(Poco::toLower(name)); it != ignore_nulls.end())
            return it->second;
        if (auto adjusted = getAssociatedNameUnderCombinatorSuffix(name, action))
            return *adjusted;
        /// IGNORE NULLS is the default for functions without an explicit transform.
    }

    return name;
}

std::optional<String> AggregateFunctionFactory::getAssociatedNameUnderCombinatorSuffix(const String & name, NullsAction action) const
{
    /// A name that is a registered function (or alias) is a base name: `action` applies to it directly,
    /// so its combinator-looking tail (e.g. sumMap) must not be stripped.
    const String resolved = getAliasToOrName(name);
    if (aggregate_functions.contains(resolved) || case_insensitive_aggregate_functions.contains(Poco::toLower(resolved)))
        return {};

    AggregateFunctionCombinatorPtr combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name);
    if (!combinator)
        return {};

    const String & suffix = combinator->getName();
    String nested_name = name.substr(0, name.size() - suffix.size());
    if (nested_name.empty())
        return {};

    return getAssociatedNameByNullsAction(getAliasToOrName(nested_name), action) + suffix;
}


String AggregateFunctionFactory::getCanonicalName(const String & name_param, NullsAction action) const
{
    String name = getAliasToOrName(name_param);

    /// The exact match has priority, as in `getImpl`.
    bool is_registered = aggregate_functions.contains(name);
    if (!is_registered && case_insensitive_aggregate_functions.contains(Poco::toLower(name)))
    {
        name = getCanonicalNameIfAny(name);
        is_registered = true;
    }

    if (is_registered)
    {
        const auto & associated_names = action == NullsAction::RESPECT_NULLS ? respect_nulls : ignore_nulls;
        if (action != NullsAction::EMPTY)
            if (auto it = associated_names.find(name); it != associated_names.end())
                return it->second;
        return name;
    }

    if (AggregateFunctionCombinatorPtr combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name))
    {
        const String & suffix = combinator->getName();
        return getCanonicalName(name.substr(0, name.size() - suffix.size()), action) + suffix;
    }

    return name;
}

namespace
{

/// The states can be passed to an aggregate function inside the containers that the combinators unwrap
/// (-Array, -ForEach, -Map, -Tuple), and a tuple can be `Nullable`.
bool containsAggregateFunctionState(const DataTypePtr & type_param)
{
    DataTypePtr type = removeNullable(type_param);
    if (typeid_cast<const DataTypeAggregateFunction *>(type.get()))
        return true;
    if (const auto * array_type = typeid_cast<const DataTypeArray *>(type.get()))
        return containsAggregateFunctionState(array_type->getNestedType());
    if (const auto * map_type = typeid_cast<const DataTypeMap *>(type.get()))
        return containsAggregateFunctionState(map_type->getValueType());
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
        return std::ranges::any_of(tuple_type->getElements(), containsAggregateFunctionState);
    return false;
}

/// The properties of several functions computed as one function (ex: the nested functions of -Tuple, which differ
/// for the function `merge` of the states of different functions). The result has a property if every function has it,
/// and depends on the order of rows if any function does.
void combineProperties(AggregateFunctionProperties & res, const AggregateFunctionProperties & other)
{
    res.returns_default_when_only_null = res.returns_default_when_only_null && other.returns_default_when_only_null;
    res.ignores_identical_values = res.ignores_identical_values && other.ignores_identical_values;
    res.is_window_function = res.is_window_function && other.is_window_function;
    res.is_order_dependent = res.is_order_dependent || other.is_order_dependent;
    res.requires_ordered_rows_per_state = res.requires_ordered_rows_per_state || other.requires_ordered_rows_per_state;
}

}

template <typename Predicate>
std::optional<AggregateFunctionFactory::FunctionOfState> AggregateFunctionFactory::tryFindFunctionOfState(
    const String & name, NullsAction action, const DataTypes & argument_types, bool through_merge, Predicate && predicate) const
{
    /// Most of the aggregate functions are not called with states, and nothing else is done for them.
    if (!std::ranges::any_of(argument_types, containsAggregateFunctionState))
        return {};

    /// The name is too long, and `get` throws an exception about it.
    if (name.size() > MAX_AGGREGATE_FUNCTION_NAME_LENGTH)
        return {};

    return tryFindFunctionOfStateImpl(name, action, argument_types, through_merge, predicate);
}

template <typename Predicate>
std::optional<AggregateFunctionFactory::FunctionOfState> AggregateFunctionFactory::tryFindFunctionOfStateImpl(
    const String & name_param, NullsAction action, DataTypes types, bool through_merge, Predicate & predicate) const
{
    /// The nested functions are found the same way as `get` creates them: every combinator gets the arguments as `get` passes them,
    /// after the same checks. If a function cannot be created, either nothing is found here, and `get` throws an exception,
    /// or the exception of `get` is thrown here.

    /// `LowCardinality` arguments are processed outside of an aggregate function.
    types = convertLowCardinalityTypesToNested(types);

    /// `Variant` arguments that the function does not support are converted around it.
    if (std::ranges::any_of(types, containsVariant))
        if (auto converted_types = getVariantArgumentsConversion(name_param, action, types, /* including_nested = */ false);
            !converted_types.empty())
            types = std::move(converted_types);

    /// `Nullable` arguments are processed by the `Null` combinator.
    for (auto & type : types)
        if (!type->onlyNull())
            type = removeNullable(type);

    if (types.size() == 1)
        if (const auto * state_type = typeid_cast<const DataTypeAggregateFunction *>(types[0].get()))
            if (predicate(name_param, *state_type))
                return FunctionOfState{.name = name_param, .combinators = {}, .state_types = {types[0]}};

    String name = getAliasToOrName(name_param);
    if (aggregate_functions.contains(name) || case_insensitive_aggregate_functions.contains(Poco::toLower(name)))
        return {};

    AggregateFunctionCombinatorPtr combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name);
    if (!combinator || combinator->isForInternalUsageOnly())
        return {};

    /// The nested function of -Merge gets the arguments of the function of the state instead of the arguments of the query.
    if (combinator->consumesStatesOfNestedFunction() && !through_merge)
        return {};

    const String & combinator_name = combinator->getName();
    String nested_name = name.substr(0, name.size() - combinator_name.size());

    /// Nested identical combinators are not supported.
    if (!combinator->supportsNesting() && nested_name.ends_with(combinator_name))
        return {};

    std::optional<FunctionOfState> res;
    if (combinator->transformsMultipleNestedFunctions())
    {
        /// The nested functions share the name, while their arguments differ (ex: the elements of the tuple of -Tuple).
        /// So all of them must be the same function of states under the same combinators.
        for (auto & nested_types : combinator->transformArgumentsForMultipleNestedFunctions(types))
        {
            auto nested_res = tryFindFunctionOfStateImpl(nested_name, action, std::move(nested_types), through_merge, predicate);
            if (!nested_res)
                return {};

            if (!res)
                res = std::move(nested_res);
            else if (nested_res->name == res->name && nested_res->combinators == res->combinators)
                res->state_types.insert(res->state_types.end(), nested_res->state_types.begin(), nested_res->state_types.end());
            else
                return {};
        }
    }
    else
    {
        res = tryFindFunctionOfStateImpl(nested_name, action, combinator->transformArguments(types), through_merge, predicate);
    }

    if (res)
        res->combinators += combinator_name;
    return res;
}

std::optional<String> AggregateFunctionFactory::tryGetNameWithMergeOfStates(
    const String & name, NullsAction action, const DataTypes & argument_types) const
{
    /// The states are merged if the function of the state is this function, possibly with other parameters. It is checked
    /// by the names, because a function cannot be created with the arguments of an unrelated function to compare them:
    /// `any(state)` selects one of the states of `argMax(x, y)`, while there is no function `any(x, y)`.
    /// The functions `quantile*` and `quantiles*` have the same states, see `AggregateFunctionQuantile::haveSameStateRepresentationImpl`.
    /// Whether the state is compatible (ex: `uniqCombined(12)` and `uniqCombined(17)` are not) is checked by the -Merge combinator.
    auto is_function_of_state = [&](const String & function_name, const DataTypeAggregateFunction & state_type)
    {
        String canonical_name = GatherFunctionQuantileData::toFusedNameOrSelf(getCanonicalName(function_name, action));

        /// The function `merge` and a function with the -Merge combinator merge the states already.
        if (canonical_name == "merge" || canonical_name.ends_with("Merge"))
            return false;

        return canonical_name
            == GatherFunctionQuantileData::toFusedNameOrSelf(getCanonicalName(state_type.getFunctionName(), NullsAction::EMPTY));
    };

    /// The function nested in -Merge is not called with the arguments of the query: `uniqMerge(state)` merges the states
    /// of the function `uniq` whatever its arguments are, including the states of `uniq`.
    auto function = tryFindFunctionOfState(name, action, argument_types, /* through_merge = */ false, is_function_of_state);
    if (!function)
        return {};

    return function->name + "Merge" + function->combinators;
}

std::optional<AggregateFunctionProperties> AggregateFunctionFactory::tryGetProperties(
    const String & name, NullsAction action, const DataTypes & argument_types) const
{
    auto is_function_merge = [&](const String & function_name, const DataTypeAggregateFunction &)
    {
        return getAliasToOrName(function_name) == "merge";
    };

    /// The function `merge` is searched the same way as `get` creates it, so also in the function nested in -Merge,
    /// which is called with the arguments of the function of the state: `mergeMerge(mergeState(state))`.
    auto function = tryFindFunctionOfState(name, action, argument_types, /* through_merge = */ true, is_function_merge);
    if (!function)
        return tryGetProperties(name, action);

    /// Under a combinator with several nested functions, every nested `merge` has its own function of states:
    /// `mergeTuple((count_state, sum_state))`.
    std::optional<AggregateFunctionProperties> res;
    for (const auto & state_type_ptr : function->state_types)
    {
        /// The function of the states is called with its own arguments, and it can be the function `merge` as well:
        /// `merge(mergeState(state))`.
        const auto & state_type = assert_cast<const DataTypeAggregateFunction &>(*state_type_ptr);
        auto properties = tryGetProperties(state_type.getFunctionName(), NullsAction::EMPTY, state_type.getArgumentsDataTypes());
        if (!properties)
            return {};

        if (res)
            combineProperties(*res, *properties);
        else
            res = properties;
    }
    return res;
}

AggregateFunctionPtr AggregateFunctionFactory::getImpl(
    const String & name_param,
    NullsAction action,
    const DataTypes & argument_types,
    const Array & parameters,
    AggregateFunctionProperties & out_properties,
    bool has_null_arguments) const
{
    String name = getAliasToOrName(name_param);
    String case_insensitive_name;
    bool is_case_insensitive = false;
    const Value * found = nullptr;

    /// Find by exact match.
    if (auto it = aggregate_functions.find(name); it != aggregate_functions.end())
        found = &it->second;

    if (!found)
    {
        case_insensitive_name = Poco::toLower(name);
        if (auto jt = case_insensitive_aggregate_functions.find(case_insensitive_name); jt != case_insensitive_aggregate_functions.end())
        {
            found = &jt->second;
            is_case_insensitive = true;
        }
    }

    ContextPtr query_context;
    if (CurrentThread::isInitialized())
        query_context = CurrentThread::get().tryGetQueryContext();

    if (found)
    {
        if (const auto * associated = getAssociatedFunctionByNullsAction(is_case_insensitive ? case_insensitive_name : name, action))
            found = associated;

        out_properties = found->properties;

        /// The function `merge` has the properties of the function of the states that it merges, as the function with
        /// the -Merge combinator has. For example, they tell if the result is `Nullable` when a combinator applied to it
        /// has `Nullable` arguments: `mergeArgMin(state, key)` is `countMergeArgMin(state, key)` for a state of `count`.
        /// If the function of the states is not found by its name, the function `merge` keeps the properties
        /// that are correct for the states of any function.
        if (name == "merge" && argument_types.size() == 1)
            if (const auto * state_type = typeid_cast<const DataTypeAggregateFunction *>(argument_types[0].get()))
                if (auto properties_of_state_function
                    = tryGetProperties(state_type->getFunctionName(), NullsAction::EMPTY, state_type->getArgumentsDataTypes()))
                    out_properties = *properties_of_state_function;

        if (query_context && query_context->getSettingsRef()[Setting::log_queries])
            query_context->addQueryFactoriesInfo(
                Context::QueryLogFactories::AggregateFunction, is_case_insensitive ? case_insensitive_name : name);

        /// The case when aggregate function should return NULL on NULL arguments. This case is handled in "get" method.
        if (!out_properties.returns_default_when_only_null && has_null_arguments)
            return nullptr;

        const Settings * settings = query_context ? &query_context->getSettingsRef() : nullptr;

        AggregateFunctionPtr function = found->creator(name, argument_types, parameters, settings);

        /// Invariant: For any aggregation function IAggregateFunction::getParameters() should return exactly
        /// the parameters used to create the aggregation function. Aggregation functions are not allowed to change
        /// or normalize these parameters.
        /// (Otherwise it would become a different DataTypeAggregateFunction (see DataTypeAggregateFunction::strictEquals),
        /// and could fail to reattach a table because decodeDataType() would reconstruct a type different from the one
        /// recorded in the column metadata; or fail on parallel replicas under serialize_query_plan=1 because the replica's
        /// decodeDataType() would reconstruct a type different from the one the coordinator sent in the plan.)
        ///
        /// TODO: Some aggregation functions (at least `kolmogorovSmirnovTest`, `mannWhitneyUTest`, `groupArrayMovingSum`, `groupArrayMovingAvg`)
        /// drop their parameters completely, so the check below has to tolerate `function->getParameters().empty()`.
        /// They should be fixed to preserve their parameters like every other aggregation function.
        chassert(function && (function->getParameters().empty() || function->getParameters() == parameters),
            "function->getParameters() must equal the parameters passed to the factory");

        return function;
    }

    /// Combinators of aggregate functions.
    /// For every aggregate function 'agg' and combiner '-Comb' there is a combined aggregate function with the name 'aggComb',
    ///  that can have different number and/or types of arguments, different result type and different behaviour.

    if (AggregateFunctionCombinatorPtr combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name))
    {
        const std::string & combinator_name = combinator->getName();

        if (combinator->isForInternalUsageOnly())
            throw Exception(ErrorCodes::UNKNOWN_AGGREGATE_FUNCTION,
                "Aggregate function combinator '{}' is only for internal usage",
                combinator_name);

        if (query_context && query_context->getSettingsRef()[Setting::log_queries])
            query_context->addQueryFactoriesInfo(Context::QueryLogFactories::AggregateFunctionCombinator, combinator_name);

        String nested_name = name.substr(0, name.size() - combinator_name.size());
        /// Nested identical combinators (i.e. uniqCombinedIfIf) is not
        /// supported (since they don't work -- silently).
        ///
        /// But non-identical is supported and works. For example,
        /// uniqCombinedIfMergeIf is useful in cases when the underlying
        /// storage stores AggregateFunction(uniqCombinedIf) and in SELECT you
        /// need to filter aggregation result based on another column.

        if (!combinator->supportsNesting() && nested_name.ends_with(combinator_name))
        {
            throw Exception(ErrorCodes::ILLEGAL_AGGREGATION,
                "Nested identical combinator '{}' is not supported",
                combinator_name);
        }

        Array nested_parameters = combinator->transformParameters(parameters);

        AggregateFunctionPtr combined_function;
        if (combinator->transformsMultipleNestedFunctions())
        {
            /// A combinator that wraps one nested function per argument list (e.g. -Tuple: one per
            /// tuple element).
            auto nested_arguments_list = combinator->transformArgumentsForMultipleNestedFunctions(argument_types);

            VectorWithMemoryTracking<AggregateFunctionPtr> nested_functions;
            nested_functions.reserve(nested_arguments_list.size());
            bool is_first_nested_function = true;
            for (const auto & nested_arguments : nested_arguments_list)
            {
                AggregateFunctionProperties nested_properties;
                nested_functions.push_back(get(nested_name, action, nested_arguments, nested_parameters, nested_properties));

                if (std::exchange(is_first_nested_function, false))
                    out_properties = nested_properties;
                else
                    combineProperties(out_properties, nested_properties);
            }

            /// A `-State` round-trip reconstructs every element from this one shared name, so it must be
            /// the action-adjusted base aggregate name, not one element's instantiation (which can collapse
            /// to a placeholder for only-null elements and drop the other elements' state).
            String adjusted_nested_name = getAssociatedNameByNullsAction(getAliasToOrName(nested_name), action);
            combined_function = combinator->transformAggregateFunctionFromMultipleNestedFunctions(
                adjusted_nested_name, std::move(nested_functions), out_properties, argument_types, parameters);
        }
        else
        {
            size_t nested_args_count = combinator->getNumberOfNestedArguments(argument_types, parameters);
            DataTypes types_for_nested(argument_types.begin(), argument_types.begin() + nested_args_count);
            DataTypes nested_types = combinator->transformArguments(types_for_nested);

            AggregateFunctionPtr nested_function = get(nested_name, action, nested_types, nested_parameters, out_properties);
            combined_function = combinator->transformAggregateFunction(nested_function, out_properties, argument_types, parameters);
        }

        /// Same invariant as above.
        chassert(combined_function && (combined_function->getParameters().empty() || combined_function->getParameters() == parameters),
            "function->getParameters() must equal the parameters passed to the factory");
        return combined_function;
    }


    String extra_info;
    if (FunctionFactory::instance().hasNameOrAlias(name))
        extra_info = ". There is an ordinary function with the same name, but aggregate function is expected here";

    auto hints = this->getHints(name);
    if (!hints.empty())
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATE_FUNCTION,
                        "Unknown aggregate function {}{}. Maybe you meant: {}", name, extra_info, toString(hints));
    throw Exception(ErrorCodes::UNKNOWN_AGGREGATE_FUNCTION, "Unknown aggregate function {}{}", name, extra_info);
}

std::optional<AggregateFunctionProperties> AggregateFunctionFactory::tryGetProperties(String name, NullsAction action) const
{
    if (name.size() > MAX_AGGREGATE_FUNCTION_NAME_LENGTH)
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too long name of aggregate function, maximum: {}", MAX_AGGREGATE_FUNCTION_NAME_LENGTH);

    /// The `OrderBy` combinator with `LIMIT` passes only a part of the rows to the nested function,
    /// and duplicate rows take the places of other rows, so the function does not ignore identical values anymore,
    /// e.g. `minOrderByDistinct('0 ASC LIMIT 2')(v, k)` differs from `minOrderBy('0 ASC LIMIT 2')(v, k)`.
    bool has_order_by_combinator = false;

    while (true)
    {
        name = getAliasToOrName(name);
        const Value * found = nullptr;
        String lower_case_name;
        bool is_case_insensitive = false;

        /// Find by exact match.
        if (auto it = aggregate_functions.find(name); it != aggregate_functions.end())
            found = &it->second;

        if (!found)
        {
            lower_case_name = Poco::toLower(name);
            if (auto jt = case_insensitive_aggregate_functions.find(lower_case_name); jt != case_insensitive_aggregate_functions.end())
            {
                is_case_insensitive = true;
                found = &jt->second;
            }
        }

        if (found)
        {
            AggregateFunctionProperties properties = found->properties;
            if (const auto * associated = getAssociatedFunctionByNullsAction(is_case_insensitive ? lower_case_name : name, action))
                properties = associated->properties;
            if (has_order_by_combinator)
                properties.ignores_identical_values = false;
            return properties;
        }

        /// Combinators of aggregate functions.
        /// For every aggregate function 'agg' and combiner '-Comb' there is a combined aggregate function with the name 'aggComb',
        ///  that can have different number and/or types of arguments, different result type and different behaviour.

        if (AggregateFunctionCombinatorPtr combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name))
        {
            if (combinator->isForInternalUsageOnly())
                return {};

            has_order_by_combinator |= combinator->getName() == "OrderBy";

            /// NOTE: It's reasonable to also allow to transform properties by combinator.
            name = name.substr(0, name.size() - combinator->getName().size());
        }
        else
            return {};
    }
}


DataTypes AggregateFunctionFactory::getVariantArgumentsConversion(
    const String & name_param, NullsAction action, const DataTypes & argument_types, bool including_nested) const
{
    String name = getAliasToOrName(name_param);
    String lower_case_name;
    bool is_case_insensitive = false;
    const Value * found = nullptr;

    /// Find by exact match.
    if (auto it = aggregate_functions.find(name); it != aggregate_functions.end())
        found = &it->second;

    if (!found)
    {
        lower_case_name = Poco::toLower(name);
        if (auto jt = case_insensitive_aggregate_functions.find(lower_case_name); jt != case_insensitive_aggregate_functions.end())
        {
            is_case_insensitive = true;
            found = &jt->second;
        }
    }

    if (found)
    {
        if (const auto * associated = getAssociatedFunctionByNullsAction(is_case_insensitive ? lower_case_name : name, action))
            found = associated;

        size_t first_converted_argument = 0;
        switch (found->properties.variant_arguments_conversion)
        {
            case VariantArgumentsConversion::None:
                return {};
            case VariantArgumentsConversion::All:
                first_converted_argument = 0;
                break;
            case VariantArgumentsConversion::AllExceptFirst:
                first_converted_argument = 1;
                break;
        }

        DataTypes res;
        for (size_t i = first_converted_argument; i < argument_types.size(); ++i)
        {
            if (!isVariant(argument_types[i]))
                continue;
            if (res.empty())
                res = argument_types;
            res[i] = convertVariantArgument(argument_types[i], name_param);
        }
        return res;
    }

    /// The arguments that the combinator itself does not support are converted around it (ex: the key of -ArgMin).
    /// The arguments passed to the nested function are converted by the adapter applied to the nested function,
    /// which is created by `get` as well. This way the combinator sees the original values: for example, -Distinct
    /// distinguishes equal values of different alternatives, and the payload of -ArgMin keeps its type.
    /// But some combinators must not see the NULL values that the nested function skips, and some combinators pass
    /// the arguments to the nested function row by row or element by element, see `VariantArgumentsOfNestedFunction`.
    /// Unknown functions don't need the conversion, the exception is thrown by `getImpl`.
    AggregateFunctionCombinatorPtr combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name);
    if (!combinator || combinator->isForInternalUsageOnly())
        return {};

    DataTypes res;
    for (size_t i : combinator->getVariantArgumentsToConvert(argument_types))
    {
        if (res.empty())
            res = argument_types;
        res[i] = convertVariantArgument(argument_types[i], name);
    }

    auto nested_conversion = combinator->getVariantArgumentsOfNestedFunction();
    if (nested_conversion == VariantArgumentsOfNestedFunction::ConvertedAround
        || (including_nested && nested_conversion == VariantArgumentsOfNestedFunction::Forwarded))
    {
        /// `Nullable` arguments are passed to the combinator without `Nullable` by the `Null` combinator.
        DataTypes types_without_nullable;
        types_without_nullable.reserve(argument_types.size());
        for (const auto & type : argument_types)
            types_without_nullable.push_back(type->onlyNull() ? type : removeNullable(type));

        String nested_name = name.substr(0, name.size() - combinator->getName().size());
        DataTypes converted_types;
        if (combinator->transformsMultipleNestedFunctions())
        {
            /// Every nested function is probed independently (ex: one per element for -Tuple).
            auto converted_nested_types_list = combinator->transformArgumentsForMultipleNestedFunctions(types_without_nullable);
            bool converted = false;
            for (auto & nested_types : converted_nested_types_list)
            {
                DataTypes converted_nested_types = getVariantArgumentsConversion(nested_name, action, nested_types, /* including_nested = */ true);
                if (converted_nested_types.empty())
                    continue;
                nested_types = std::move(converted_nested_types);
                converted = true;
            }

            if (converted)
            {
                converted_types = types_without_nullable;
                combinator->convertVariantArgumentsAroundMultipleNestedFunctions(converted_types, converted_nested_types_list);
            }
        }
        else
        {
            DataTypes nested_types = combinator->transformArgumentsForVariantConversion(types_without_nullable);
            DataTypes converted_nested_types = getVariantArgumentsConversion(nested_name, action, nested_types, /* including_nested = */ true);
            if (!converted_nested_types.empty())
            {
                converted_types = types_without_nullable;
                combinator->convertVariantArgumentsAround(converted_types, nested_types, converted_nested_types);
            }
        }

        /// The combinator has converted the arguments without `Nullable`, so the `Nullable` wrapper is restored:
        /// the rows with NULL values are skipped by the `Null` combinator, as for the explicitly converted arguments.
        for (size_t i = 0; i < converted_types.size(); ++i)
        {
            if (converted_types[i]->equals(*types_without_nullable[i]))
                continue;
            if (res.empty())
                res = argument_types;
            res[i] = argument_types[i]->isNullable() ? makeNullable(converted_types[i]) : converted_types[i];
        }
    }

    return res;
}

bool AggregateFunctionFactory::isAggregateFunctionName(const String & name_) const
{
    if (name_.size() > MAX_AGGREGATE_FUNCTION_NAME_LENGTH)
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too long name of aggregate function, maximum: {}", MAX_AGGREGATE_FUNCTION_NAME_LENGTH);

    if (aggregate_functions.contains(name_) || isAlias(name_) || isCaseInsensitive(name_))
        return true;

    String name = name_;
    while (AggregateFunctionCombinatorPtr combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name))
    {
        name = name.substr(0, name.size() - combinator->getName().size());

        if (aggregate_functions.contains(name) || isAlias(name) || isCaseInsensitive(name))
            return true;
    }
    return false;
}

std::optional<String> AggregateFunctionFactory::tryGetNameWithCombinatorsIgnoringCase(const String & name) const
{
    /// The function recurses once per combinator suffix, and not every caller checks the length of the name before.
    if (name.size() > MAX_AGGREGATE_FUNCTION_NAME_LENGTH)
        return {};

    if (auto registered = tryGetNameIgnoringCase(name))
        return registered;

    /// Peel a combinator suffix and resolve the remaining prefix ignoring case. Every matching suffix
    /// is tried, in the factory's longest-first order, and the internal `Null` combinator is skipped.
    const String name_lowercase = Poco::toLower(name);
    for (const auto & combinator : AggregateFunctionCombinatorFactory::instance().getAllAggregateFunctionCombinators())
    {
        if (combinator.combinator_ptr->isForInternalUsageOnly())
            continue;

        const String suffix_lowercase = Poco::toLower(combinator.name);
        if (!name_lowercase.ends_with(suffix_lowercase))
            continue;

        if (auto nested = tryGetNameWithCombinatorsIgnoringCase(name.substr(0, name.size() - combinator.name.size())))
            return *nested + combinator.name;
    }

    return {};
}

AggregateFunctionFactory & AggregateFunctionFactory::instance()
{
    static AggregateFunctionFactory ret;
    return ret;
}


FunctionDocumentation AggregateFunctionFactory::getDocumentation(const String & name) const
{
    String canonical_name = getAliasToOrName(name);

    if (auto it = aggregate_functions.find(canonical_name); it != aggregate_functions.end())
        return it->second.documentation;

    String name_lowercase = Poco::toLower(canonical_name);
    if (auto it = case_insensitive_aggregate_functions.find(name_lowercase); it != case_insensitive_aggregate_functions.end())
        return it->second.documentation;

    return {};
}

bool AggregateUtils::isAggregateFunction(const ASTFunction & node)
{
    return AggregateFunctionFactory::instance().isAggregateFunctionName(node.name);
}
}
