#include <Storages/MergeTree/KeyCondition.h>
#include <base/scope_guard.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/BoolMask.h>
#include <Storages/VirtualColumnUtils.h>
#include <Columns/ColumnLowCardinality.h>
#include <Core/AccurateComparison.h>
#include <Core/PlainRanges.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <unordered_set>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/FieldToDataType.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/hasNullable.h>
#include <DataTypes/Utils.h>
#include <Interpreters/Context.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/misc.h>
#include <Functions/FunctionFactory.h>
#include <Functions/indexHint.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/IFunctionDateOrDateTime.h>
#include <Functions/geometryConverters.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/FieldVisitorToString.h>
#include <Common/HashTable/HashTable.h>
#include <Common/RegexpUtils.h>
#include <Common/HilbertUtils.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/MortonUtils.h>
#include <Common/likePatternToRegexp.h>
#include <Common/typeid_cast.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/transformTypesRecursively.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsCommon.h>
#include <Core/Settings.h>
#include <Core/ConstantValue.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <base/itoa.h>

#include <algorithm>
#include <ranges>
#include <span>
#include <stack>

#include <Common/InlinedVectorWithMemoryTracking.h>

#include <Common/Geometry/BoxPredicates.h>
#include <Common/Geometry/Envelope.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/Validity.h>
#include <boost/smart_ptr/make_shared_object.hpp>


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_key_condition_coalesce_rewrite;
    extern const SettingsBool analyze_index_with_multiple_key_columns_per_condition;
    extern const SettingsBool analyze_index_match_key_by_structure;
    extern const SettingsBool analyze_index_with_space_filling_curves;
    extern const SettingsBool cast_fixed_string_to_string_strip_trailing_zeros;
    extern const SettingsDateTimeOverflowBehavior date_time_overflow_behavior;
    extern const SettingsBool optimize_idempotent_and_involutive_functions;
    extern const SettingsTimezone session_timezone;
    extern const SettingsBool validate_enum_literals_in_operators;
}

namespace ErrorCodes
{
extern const int ABORTED;
extern const int BAD_ARGUMENTS;
extern const int CANNOT_ALLOCATE_MEMORY;
extern const int LOGICAL_ERROR;
extern const int MEMORY_LIMIT_EXCEEDED;
extern const int QUERY_WAS_CANCELLED;
extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
extern const int TIMEOUT_EXCEEDED;
extern const int TOO_SLOW;
}

namespace
{

/// A strict comparison does not survive a relaxed constant: after the constant has been
/// transformed by a non-injective monotonic key function, only the non-strict bound is
/// implied. For example, `x > 5` implies `round(x) >= round(5)`, but it does not imply
/// `round(x) > round(5)`.
void makeComparisonNonStrict(std::string & func_name)
{
    if (func_name == "less")
        func_name = "lessOrEquals";
    else if (func_name == "greater")
        func_name = "greaterOrEquals";
}

/// The elements with every atom group replaced by its atoms, for walks that treat each atom on its own.
template <std::ranges::viewable_range Elements>
auto expandAtomGroups(Elements && elements)
{
    const auto atoms_of = []<typename Element>(Element & element)
    {
        if (element.function == KeyCondition::RPNElement::FUNCTION_ATOM_GROUP)
            return std::span<Element>(element.group_atoms);
        return std::span<Element>(&element, 1);
    };
    return std::views::all(std::forward<Elements>(elements)) | std::views::transform(atoms_of) | std::views::join;
}

/// Calls `apply(atom, positive)` for every atom of `rpn`; `positive` is false for an atom under an odd number of `NOT`s.
template <typename Elements, typename Apply>
void forEachAtomWithPolarity(Elements & rpn, Apply && apply)
{
    /// The reversed RPN lists every operator before its operands, so the stack holds the polarities of the pending operands.
    std::vector<bool> positive_stack = {true};
    for (auto it = rpn.rbegin(); it != rpn.rend(); ++it)
    {
        auto & element = *it;
        chassert(!positive_stack.empty());
        bool positive = positive_stack.back();
        positive_stack.pop_back();

        if (element.function == KeyCondition::RPNElement::FUNCTION_NOT)
            positive_stack.push_back(!positive);
        else if (element.function == KeyCondition::RPNElement::FUNCTION_AND || element.function == KeyCondition::RPNElement::FUNCTION_OR)
            positive_stack.insert(positive_stack.end(), {positive, positive});
        else
        {
            /// Every atom in a group bounds the same predicate leaf and inherits its polarity.
            for (auto & atom : expandAtomGroups(std::span(&element, 1)))
                apply(atom, positive);
        }
    }

    chassert(positive_stack.empty());
}

/// Shared by the `match` and `fullMatch` atoms: builds a key range from the fixed prefix of a regular expression.
bool regexpPrefixToRange(const RegexpFixedPrefix & prefix, KeyCondition::RPNElement & out)
{
    /// A pattern that matches a single string is equivalent to an equality, so use an exact point range.
    /// This must come before the empty-prefix bailout below: "^$" is equivalent to `value = ''`.
    if (prefix.is_exact)
    {
        out.function = KeyCondition::RPNElement::FUNCTION_IN_RANGE;
        out.range = Range(prefix.prefix);
        return true;
    }

    if (prefix.prefix.empty())
        return false;

    if (!prefix.is_perfect)
        out.relaxed = true;

    String right_bound = firstStringThatIsGreaterThanAllStringsWithPrefix(prefix.prefix);

    out.function = KeyCondition::RPNElement::FUNCTION_IN_RANGE;
    out.range = !right_bound.empty()
        ? Range(prefix.prefix, true, right_bound, false)
        : Range::createLeftBounded(prefix.prefix, true);

    return true;
}

}


const KeyCondition::AtomMap KeyCondition::atom_map
{
        {
            "notEquals",
            [] (RPNElement & out, const Field & value)
            {
                out.function = RPNElement::FUNCTION_NOT_IN_RANGE;
                out.range = Range(value);
                return true;
            }
        },
        {
            "equals",
            [] (RPNElement & out, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.range = Range(value);
                return true;
            }
        },
        {
            /// For a non-NULL constant `c`, `key <=> c` matches the same rows as `key = c`.
            /// The NULL-constant case (`<=>` meaning "is NULL") is rejected earlier, before the atom is built.
            "isNotDistinctFrom",
            [] (RPNElement & out, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.range = Range(value);
                return true;
            }
        },
        {
            "less",
            [] (RPNElement & out, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.range = Range::createRightBounded(value, false);
                return true;
            }
        },
        {
            "greater",
            [] (RPNElement & out, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.range = Range::createLeftBounded(value, false);
                return true;
            }
        },
        {
            "lessOrEquals",
            [] (RPNElement & out, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.range = Range::createRightBounded(value, true);
                return true;
            }
        },
        {
            "greaterOrEquals",
            [] (RPNElement & out, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.range = Range::createLeftBounded(value, true);
                return true;
            }
        },
        {
            "in",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_IN_SET;
                return true;
            }
        },
        {
            "notIn",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_NOT_IN_SET;
                return true;
            }
        },
        {
            "globalIn",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_IN_SET;
                return true;
            }
        },
        {
            "globalNotIn",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_NOT_IN_SET;
                return true;
            }
        },
        {
            "has",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_IN_SET;
                out.null_is_ordinary_value = true;
                return true;
            }
        },
        {
            "notHas",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_NOT_IN_SET;
                out.null_is_ordinary_value = true;
                return true;
            }
        },
        {
            "nullIn",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_IN_SET;
                out.null_is_ordinary_value = true;
                return true;
            }
        },
        {
            "notNullIn",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_NOT_IN_SET;
                out.null_is_ordinary_value = true;
                return true;
            }
        },
        {
            "globalNullIn",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_IN_SET;
                out.null_is_ordinary_value = true;
                return true;
            }
        },
        {
            "globalNotNullIn",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_NOT_IN_SET;
                out.null_is_ordinary_value = true;
                return true;
            }
        },
        {
            "empty",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.range = Range(String{});
                return true;
            }
        },
        {
            "notEmpty",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_NOT_IN_RANGE;
                out.range = Range(String{});
                return true;
            }
        },
        {
            "like",
            [] (RPNElement & out, const Field & value)
            {
                if (value.getType() != Field::Types::String)
                    return false;

                auto prefix = extractFixedPrefixFromLikePattern(value.safeGet<String>(), /*requires_perfect_prefix*/ false);

                /// A pattern without wildcards is equivalent to an equality, so use an exact point range.
                /// This must come before the empty-prefix bailout below: the empty pattern is wildcard-free
                /// and equivalent to `value = ''`, so it needs the exact empty-string point range too.
                if (prefix.is_exact)
                {
                    out.function = RPNElement::FUNCTION_IN_RANGE;
                    out.range = Range(prefix.prefix);
                    return true;
                }

                /// A non-exact pattern with an empty prefix (e.g. '%' or '_foo') gives no usable bound.
                if (prefix.prefix.empty())
                    return false;

                if (!prefix.is_perfect)
                    out.relaxed = true;

                String right_bound = firstStringThatIsGreaterThanAllStringsWithPrefix(prefix.prefix);

                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.range = !right_bound.empty()
                    ? Range(prefix.prefix, true, right_bound, false)
                    : Range::createLeftBounded(prefix.prefix, true);

                return true;
            }
        },
        {
            "notLike",
            [] (RPNElement & out, const Field & value)
            {
                if (value.getType() != Field::Types::String)
                    return false;

                auto prefix = extractFixedPrefixFromLikePattern(value.safeGet<String>(), /*requires_perfect_prefix*/ true);

                /// A pattern without wildcards is equivalent to an inequality, so exclude an exact point range.
                /// This must come before the empty-prefix bailout below: the empty pattern is wildcard-free
                /// and equivalent to `value != ''`, so it needs the exact empty-string point exclusion too.
                if (prefix.is_exact)
                {
                    out.function = RPNElement::FUNCTION_NOT_IN_RANGE;
                    out.range = Range(prefix.prefix);
                    return true;
                }

                /// A non-exact pattern with an empty prefix (e.g. '%' or '_foo') gives no usable bound.
                if (prefix.prefix.empty())
                    return false;

                chassert(prefix.is_perfect);

                String right_bound = firstStringThatIsGreaterThanAllStringsWithPrefix(prefix.prefix);

                out.function = RPNElement::FUNCTION_NOT_IN_RANGE;
                out.range = !right_bound.empty()
                    ? Range(prefix.prefix, true, right_bound, false)
                    : Range::createLeftBounded(prefix.prefix, true);

                return true;
            }
        },
        {
            "startsWith",
            [] (RPNElement & out, const Field & value)
            {
                if (value.getType() != Field::Types::String)
                    return false;

                String prefix = value.safeGet<String>();
                if (prefix.empty())
                    return false;

                String right_bound = firstStringThatIsGreaterThanAllStringsWithPrefix(prefix);

                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.range = !right_bound.empty()
                    ? Range(prefix, true, right_bound, false)
                    : Range::createLeftBounded(prefix, true);

                return true;
            }
        },
        {
            "startsWithUTF8",
            [] (RPNElement & out, const Field & value)
            {
                if (value.getType() != Field::Types::String)
                    return false;

                String prefix = value.safeGet<String>();
                if (prefix.empty())
                    return false;

                const bool is_ascii = isAllASCII(reinterpret_cast<const UInt8 *>(prefix.data()), prefix.size());
                if (is_ascii == false)
                    return false;

                String right_bound = firstStringThatIsGreaterThanAllStringsWithPrefix(prefix);

                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.range = !right_bound.empty()
                    ? Range(prefix, true, right_bound, false)
                    : Range::createLeftBounded(prefix, true);

                return true;
            }
        },
        {
            "match",
            [] (RPNElement & out, const Field & value)
            {
                if (value.getType() != Field::Types::String)
                    return false;

                const String & expression = value.safeGet<String>();

                auto prefix = extractFixedPrefixFromRegularExpression(expression, /*requires_perfect_prefix*/ false);
                return regexpPrefixToRange(prefix, out);
            }
        },
        {
            "fullMatch",
            [] (RPNElement & out, const Field & value)
            {
                if (value.getType() != Field::Types::String)
                    return false;

                /// `fullMatch` is `match` with the pattern anchored at both ends, which is exactly
                /// what the prefix extraction needs: `fullMatch(key, 'abc.*')` prunes by the prefix 'abc',
                /// and `fullMatch(key, 'abc')` is an equality.
                const String anchored_expression = anchorRegexpToMatchWholeString(value.safeGet<String>());

                auto prefix = extractFixedPrefixFromRegularExpression(anchored_expression, /*requires_perfect_prefix*/ false);
                return regexpPrefixToRange(prefix, out);
            }
        },
        {
            "isNotNull",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_IS_NOT_NULL;
                // isNotNull means (-Inf, +Inf)
                out.range = Range::createWholeUniverseWithoutNull();
                return true;
            }
        },
        {
            "isNull",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_IS_NULL;
                // isNull means +Inf (NULLS_LAST) or -Inf (NULLS_FIRST), We don't support discrete
                // ranges, instead will use the inverse of (-Inf, +Inf). The inversion happens in
                // checkInHyperrectangle.
                out.range = Range::createWholeUniverseWithoutNull();
                return true;
            }
        },
        {
            "pointInPolygon",
            [] (RPNElement & out, const Field &)
            {
                out.function = RPNElement::FUNCTION_POINT_IN_POLYGON;
                out.relaxed = true;
                return true;
            }
        }
};

/// The `isNull`/`isNotNull` atoms (and the `key IS NOT DISTINCT FROM NULL` branch that reuses them)
/// deliberately ignore the key monotonic-functions chain ("nulls are kept"): they narrow a Nullable
/// index to the NULL granule as if the wrapper were absent. That is only sound for a BARE key. A
/// monotonic wrapper can change which rows are NULL or whether the predicate is even defined:
///   - `ifNull(k, 0)` / `coalesce(k, 0)` / `assumeNotNull(k)` map NULL to a non-NULL value, so
///     `isNull(wrapper(k))` is actually always false;
///   - `CAST(k, 'UInt32')` throws on a NULL row;
///   - `toDateTime(k)` on a `Date32` key or `intDiv(k, c)` throw on out-of-range / illegal non-NULL
///     values, so the predicate should raise on some granules rather than be pruned.
/// Reusing the bare `isNull` atom in any of these cases would match the NULL granule and mark it
/// exact-true, so exact-count / implicit-projection paths return wrong results. We therefore reuse the
/// null atom only when the key is not wrapped at all; a wrapped key falls back to a full scan, which is
/// always correct.
///
/// The one exception is outer NULL-transparent identity casts, which `classifyNullAtomOverChain` peels
/// first. The analyzer emits them when a non-Nullable sort-key expression is read through a
/// `UNION ALL` view whose other arm has NULLs (`_CAST(toStartOfHour(ts), 'Nullable(DateTime)')`), and
/// declining them loses all pruning for `(range) OR col IS NULL`.
enum class NullAtomOverChain : uint8_t
{
    BareKey,        /// `isNull(chain(k))` is exactly `isNull(k)`: use the bare-key atom.
    NeverNull,      /// `chain(k)` cannot be NULL: `isNull` is constantly false, `isNotNull` constantly true.
    Decline,        /// Anything else: no atom, full scan (the behaviour before this exception).
};

/// `f` is a NULL-transparent identity cast when it is `CAST`, `_CAST` or `toNullable`, keeps the value
/// domain (`removeNullable(result) == removeNullable(argument)`, after stripping `LowCardinality`), and
/// does not drop nullability (a Nullable argument needs a Nullable result: `CAST(k, 'UInt32')` on a
/// `Nullable(UInt32)` key throws on a NULL row). Then `f(NULL) = NULL`, `f(x) = x` for every non-NULL
/// `x`, and `f` cannot throw.
static bool isNullTransparentIdentityCast(const IFunctionBase & func)
{
    const auto & name = func.getName();
    const auto & argument_types = func.getArgumentTypes();

    if (name == "toNullable")
    {
        if (argument_types.size() != 1)
            return false;
    }
    else if (name == "CAST" || name == "_CAST")
    {
        /// `CAST(x, 'T')`: the wrapped expression is the first argument, the constant type name the second.
        if (argument_types.size() != 2 || !argument_types[1] || !isString(removeNullable(argument_types[1])))
            return false;
    }
    else
        return false;

    const auto & argument_type = argument_types[0];
    const auto & result_type = func.getResultType();
    if (!argument_type || !result_type)
        return false;

    if (canContainNull(*argument_type) && !isNullableOrLowCardinalityNullable(result_type))
        return false;

    return removeNullable(recursiveRemoveLowCardinality(result_type))
        ->equals(*removeNullable(recursiveRemoveLowCardinality(argument_type)));
}

/// A date-truncation function that is total for the argument and result types checked here: its per-row
/// transform has no throw path, so evaluating it on any key value yields a value. Verified against
/// `src/Functions/DateTimeTransforms.h` (`ToStartOfMinuteImpl`, `ToStartOfHourImpl`, `ToStartOfDayImpl`,
/// `ToStartOfMonthImpl`) and `TransformDateTime64.h`:
///   - the `DateTime` / `DateTime64` overloads of the sub-day functions are a time-zone lookup, clamped to the
///     `UInt32` range for `DateTime64`; their `Date` / `Date32` / `Time` overloads throw, so those argument
///     types are not accepted;
///   - `toStartOfMonth` is a clamped day-number lookup for all four date types;
///   - only the default result type (`DateTime`, resp. `Date`) is accepted: the
///     `enable_extended_results_for_datetime_functions` path re-assembles a `DateTime64` and can throw
///     `DECIMAL_OVERFLOW`.
/// Keep this list small; a function goes on it only after its every accepted overload is checked.
static bool isTotalDateTruncation(const IFunctionBase & func)
{
    static const std::unordered_set<std::string_view> to_date_time_functions = {"toStartOfMinute", "toStartOfHour", "toStartOfDay"};
    static const std::unordered_set<std::string_view> to_date_functions = {"toStartOfMonth"};

    const String name = func.getName();
    const bool returns_date_time = to_date_time_functions.contains(name);
    if (!returns_date_time && !to_date_functions.contains(name))
        return false;

    /// `f(x)` or `f(x, 'time_zone')`; the time zone is a constant validated when the function is built.
    const auto & argument_types = func.getArgumentTypes();
    if (argument_types.empty() || argument_types.size() > 2 || !argument_types[0])
        return false;
    if (argument_types.size() == 2 && (!argument_types[1] || !isString(removeNullable(argument_types[1]))))
        return false;

    const auto & result_type = func.getResultType();
    if (!result_type)
        return false;

    const WhichDataType argument(removeNullable(recursiveRemoveLowCardinality(argument_types[0])));
    const WhichDataType result(removeNullable(recursiveRemoveLowCardinality(result_type)));
    if (returns_date_time)
        return (argument.isDateTime() || argument.isDateTime64()) && result.isDateTime();
    return (argument.isDate() || argument.isDate32() || argument.isDateTime() || argument.isDateTime64()) && result.isDate();
}

/// The chain is ordered from the key outwards, so the outermost wrapper is `chain.back()`.
///   - BareKey: the chain is empty or only identity casts.
///   - NeverNull: at least one outer identity cast was peeled, every remaining inner element is TOTAL
///     (an identity cast or `isTotalDateTruncation`), and the rest of the chain returns a type that cannot
///     hold NULL (`canContainNull`, the test `FunctionIsNull` folds a non-Nullable argument by). Then
///     `isNull(cast(x))` is constantly 0 and `isNotNull(cast(x))` constantly 1, and no row could raise
///     while computing `x`, so constant atoms change neither the result nor whether the query throws.
///     Constant atoms, not the bare-key atom, because the inner functions (e.g. `toStartOfHour`) are not
///     identities and the key's own NULL-ness says nothing here.
///   - Decline: no outer identity cast (every pre-existing wrapped case: `ifNull`, `coalesce`,
///     `assumeNotNull`, `CAST(k, 'UInt32')`, `toUInt32`, `toDateTime(date32_k)`, `intDiv`, ...), the rest of
///     the chain can return NULL, or an inner element is partial: `toDateTime(date32_k)` under
///     `date_time_overflow_behavior = 'throw'`, `intDiv(k, 0)` or `CAST(nullable_k, 'UInt32')` raise on
///     some rows, and the row-level `isNull` does evaluate them because its argument (the outer cast) is
///     Nullable. Folding those to a constant would turn an exception into a result; the scan keeps it.
static NullAtomOverChain classifyNullAtomOverChain(const KeyCondition::MonotonicFunctionsChain & chain)
{
    size_t remaining = chain.size();
    while (remaining > 0 && chain[remaining - 1] && isNullTransparentIdentityCast(*chain[remaining - 1]))
        --remaining;

    if (remaining == 0)
        return NullAtomOverChain::BareKey;

    if (remaining == chain.size())
        return NullAtomOverChain::Decline;

    for (size_t i = 0; i < remaining; ++i)
        if (!chain[i] || !(isNullTransparentIdentityCast(*chain[i]) || isTotalDateTruncation(*chain[i])))
            return NullAtomOverChain::Decline;

    const auto & inner = chain[remaining - 1];
    if (inner && inner->getResultType() && !canContainNull(*inner->getResultType()))
        return NullAtomOverChain::NeverNull;

    return NullAtomOverChain::Decline;
}

/// Functions with range inversion cannot be relaxed. It will become stricter instead.
/// For example:
/// create table test(d Date, k Int64, s String) Engine=MergeTree order by toYYYYMM(d);
/// insert into test values ('2020-01-01', 1, '');
/// insert into test values ('2020-01-02', 1, '');
/// select * from test where d != '2020-01-01'; -- If relaxed, no record will return
[[clang::no_destroy]] static const std::set<std::string_view> no_relaxed_atom_functions
    = {"notLike", "notIn", "globalNotIn", "notNullIn", "globalNotNullIn", "notEquals", "notEmpty", "notHas"};

[[clang::no_destroy]] static const std::map<std::string, std::string> inverse_relations =
{
    {"equals", "notEquals"},
    {"notEquals", "equals"},
    {"less", "greaterOrEquals"},
    {"greaterOrEquals", "less"},
    {"greater", "lessOrEquals"},
    {"lessOrEquals", "greater"},
    {"in", "notIn"},
    {"notIn", "in"},
    {"globalIn", "globalNotIn"},
    {"globalNotIn", "globalIn"},
    {"nullIn", "notNullIn"},
    {"notNullIn", "nullIn"},
    {"globalNullIn", "globalNotNullIn"},
    {"globalNotNullIn", "globalNullIn"},
    {"isNull", "isNotNull"},
    {"isNotNull", "isNull"},
    {"like", "notLike"},
    {"notLike", "like"},
    {"ilike", "notILike"},
    {"notILike", "ilike"},
    {"empty", "notEmpty"},
    {"notEmpty", "empty"},
    {"has", "notHas"},
    {"notHas", "has"},
};

/// `KeyCondition` can only build a set atom out of `has(constant_array, key)`, so that is the only shape where
/// folding `NOT has(...)` into the single `notHas` leaf buys anything. `has(column, needle)` is deliberately left
/// as `not(has(...))`: the text index and the bloom filter index analyzers recognize `has` but not `notHas`, so
/// folding would turn the atom into `FUNCTION_UNKNOWN` for them. Their granule filtering does not suffer from that
/// - a negated containment atom can never prune those indexes - but the condition becomes always unknown or true,
/// which drops the index from the useful ones and, for a text index, takes the direct read from it down as well.
static bool canFoldToInverseRelation(const std::string & name, const ActionsDAG::NodeRawConstPtrs & children)
{
    if (name != "has")
        return true;

    if (children.size() != 2)
        return false;

    /// The haystack must be constant, which is what `prepareSetAtomsForHas` requires of it. This mirrors
    /// `RPNBuilderTreeNode::isConstant`; aliases need no unwrapping because `cloneDAGWithInversionPushDown`
    /// elides them while cloning the arguments.
    return children[0]->column != nullptr;
}

/// Returns the comparison operator after reversing comparison direction.
///
/// This is needed when normalizing `const op key` into `key op const`, and when
/// pushing a comparison through a monotonic function chain with negative direction.
/// For example, `a < b` becomes `b > a`, and for decreasing `f`,
/// `f(a) < f(b)` is checked as `a > b`.
///
/// Symmetric operators, such as `equals` and `notEquals`, are returned unchanged.
/// Returns an empty view for operators that are not order comparisons, such as
/// `like` and `startsWith`.
static std::string_view reverseComparisonOperator(std::string_view op)
{
    if (op == "equals") return "equals";
    if (op == "notEquals") return "notEquals";
    if (op == "isNotDistinctFrom") return "isNotDistinctFrom";
    if (op == "less") return "greater";
    if (op == "greater") return "less";
    if (op == "lessOrEquals") return "greaterOrEquals";
    if (op == "greaterOrEquals") return "lessOrEquals";
    return {};
}


static std::optional<KeyCondition::RPNElement::DirectComparison::Operator> directComparisonOperator(
    std::string_view comparison)
{
    using Operator = KeyCondition::RPNElement::DirectComparison::Operator;
    if (comparison == "equals" || comparison == "isNotDistinctFrom") return Operator::Equals;
    if (comparison == "notEquals") return Operator::NotEquals;
    if (comparison == "less") return Operator::Less;
    if (comparison == "lessOrEquals") return Operator::LessOrEquals;
    if (comparison == "greater") return Operator::Greater;
    if (comparison == "greaterOrEquals") return Operator::GreaterOrEquals;
    return std::nullopt;
}

static void setDirectComparison(
    KeyCondition::RPNElement & element,
    std::string_view comparison,
    const Field & value,
    const DataTypePtr & type)
{
    const auto op = directComparisonOperator(comparison);
    if (!op || !type)
        return;

    /// `tryBuildComparisonAtom` does not build an atom from a NULL constant, so the constant needs
    /// neither Nullable nor LowCardinality wrappers.
    chassert(!value.isNull());
    element.direct_comparison = KeyCondition::RPNElement::DirectComparison{
        *op,
        std::make_shared<ConstantValue>(value, removeLowCardinalityAndNullable(type)),
    };
}

static bool isLogicalOperator(const String & func_name)
{
    return (func_name == "and" || func_name == "or" || func_name == "not" || func_name == "indexHint");
}

/// The node can be one of:
///   - Logical operator (AND, OR, NOT and indexHint() - logical NOOP)
///   - An "atom" (relational operator, constant, expression)
///   - A logical constant expression
///   - Any other function
static ASTPtr cloneASTWithInversionPushDown(const ASTPtr & node, const bool need_inversion = false)
{
    const ASTFunction * func = node->as<ASTFunction>();

    if (func && isLogicalOperator(func->name))
    {
        if (func->name == "not")
        {
            return cloneASTWithInversionPushDown(func->arguments->children.front(), !need_inversion);
        }

        const auto result_node = makeASTFunction(func->name);

        /// indexHint() is a special case - logical NOOP function
        if (result_node->name != "indexHint" && need_inversion)
        {
            result_node->name = (result_node->name == "and") ? "or" : "and";
        }

        if (func->arguments)
        {
            for (const auto & child : func->arguments->children)
            {
                result_node->arguments->children.push_back(cloneASTWithInversionPushDown(child, need_inversion));
            }
        }

        return result_node;
    }

    auto cloned_node = node->clone();

    if (func && inverse_relations.find(func->name) != inverse_relations.cend())
    {
        if (need_inversion)
        {
            cloned_node->as<ASTFunction>()->name = inverse_relations.at(func->name);
        }

        return cloned_node;
    }

    return need_inversion ? makeASTOperator("not", cloned_node) : cloned_node;
}

/// Comparison ops whose `not(op)` rewrite via `inverse_relations` is invalid when an operand can be NaN:
/// `not(NaN > c)` is true while `NaN <= c` is false. `=` / `!=` do stay complements under NaN and are
/// covered only to keep one rule for every comparison. A finite float constant is safe.
static bool isFloatComparison(const String & name, const ActionsDAG::NodeRawConstPtrs & children)
{
    if (name != "equals" && name != "notEquals"
        && name != "less" && name != "greater"
        && name != "lessOrEquals" && name != "greaterOrEquals")
        return false;

    for (const auto * child : children)
    {
        if (!KeyCondition::typeMayHideNaN(child->result_type))
            continue;

        /// Non-constant: could be NaN at runtime, must not invert.
        if (child->type != ActionsDAG::ActionType::COLUMN || !child->column || !isColumnConst(*child->column))
            return true;

        /// Constant: only a NaN blocks the rewrite.
        const Field field = (*child->column)[0];
        if (field.isNaN())
            return true;
    }
    return false;
}

/// `value_is_truth_tested` tells whether the consumer of this node only truth-tests its value
/// (`boolean_context`), so neither the value itself nor its type is observed. It gates the
/// `Nullable`-widening case below, which is the only one that changes the node's result type.
static bool isTrivialCast(const ActionsDAG::Node & node, bool value_is_truth_tested)
{
    /// Recognize both the user-facing `CAST` and the analyzer-internal `_CAST` here; they
    /// produce the same node shape and our caller treats them identically. Without `_CAST`
    /// in this check, scalar subquery results wrapped by the analyzer (e.g. `_CAST(Const,
    /// 'Nullable(Type)')` with matching source/target types) survive into `KeyCondition`
    /// as un-stripped FUNCTION nodes and block partition pruning (issue #105291).
    const auto & name = node.function_base->getName();
    if ((name != "CAST" && name != "_CAST") || node.children.size() != 2 || node.children[1]->type != ActionsDAG::ActionType::COLUMN)
        return false;

    if (!node.children[1]->column)
        return false;

    Field field = node.children[1]->column->getField();
    if (field.getType() != Field::Types::String)
        return false;

    auto type_name = field.safeGet<String>();
    const auto & source_type = node.children[0]->result_type;
    if (source_type->getName() == type_name)
        return true;

    /// A CAST that only wraps a non-nullable type into `Nullable` of that very same underlying
    /// type can never turn a non-NULL value into NULL, so it preserves every row's value.
    /// Such casts are inserted by query rewrites (e.g. `optimize_extract_common_expressions`)
    /// that must keep a WHERE/PREWHERE/JOIN ON expression's static result type unchanged, even
    /// though only the expression's truthiness matters there.
    ///
    /// Unlike a same-type cast, it is value-preserving but NOT type-preserving, so it may only be
    /// dropped where the consumer merely truth-tests the result. In a value position the enclosing
    /// function would be re-resolved over the narrower argument type, and a function whose constant
    /// result is derived from the argument's type alone (`isNullable`, `toTypeName`, ... - see
    /// `IFunctionBase::getConstantResultForNonConstArguments`) would then fold to a different
    /// constant than the original DAG did. For `isNullable(_CAST(k, 'Nullable(UInt32)')) = 1` that
    /// turns an always-true predicate into `equals(0, 1)`, i.e. an always-false `KeyCondition` that
    /// prunes every granule.
    if (value_is_truth_tested && !source_type->isNullable() && node.result_type->isNullable()
        && removeNullable(node.result_type)->equals(*source_type))
        return true;

    return false;
}

static const ActionsDAG::Node & cloneDAGWithInversionPushDown(
    const ActionsDAG::Node & node,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context,
    bool need_inversion,
    bool boolean_context);

static const ActionsDAG::Node * tryRewriteBooleanCondition(
    const ActionsDAG::Node & condition,
    const String & condition_name,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context);

static const ActionsDAG::Node * rewriteClonedCondition(
    const ActionsDAG::Node * condition,
    const String & condition_name,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context);

/// Rewrite `<op>(coalesce(a_1, ..., a_N), const)` (or with `ifNull`, or with the constant on the
/// left) into
///     `(y_1 <op> const)`
///     `OR (isNull(y_1) AND y_2 <op> const)`
///     `OR (isNull(y_1) AND isNull(y_2) AND y_3 <op> const)`
///     `...`
///     `OR (isNull(y_1) AND ... AND isNull(y_{M-1}) AND y_M <op> const)`
///     `[OR (isNull(y_1) AND ... AND isNull(y_M) AND (c <op> const))]`
/// so per-column primary-key and skip indexes on each `y_i` can prune granules through the
/// existing `use_skip_indexes_for_disjunctions` path in
/// `MergeTreeDataSelectExecutor::mergePartialResultsForDisjunctions`.
///
/// The `a_i` list is normalized mirroring `FunctionCoalesce::getReturnTypeImpl`: NULL-literal
/// args are dropped, and args after the first non-Nullable one are unreachable by short-circuit
/// and dropped. If that terminator is a non-null constant it is captured as `c` and emitted as
/// the final branch; if it is a non-constant column, it becomes `y_M` with no separate `c` -
/// reaching that branch implies `y_M` is the `coalesce` result regardless of its nullability.
///
/// The rewritten disjunction is only truthiness-preserving, not value-preserving: when an earlier
/// argument is `NULL`, a branch can evaluate to `NULL` where the original `coalesce` comparison was
/// `false` (cf. the `notEquals` exclusion below). Like `tryRewriteCoalesceCondition`, the caller
/// therefore applies it only in truth-tested (`boolean_context`) position, where `false` and `NULL`
/// both reject the row; in a value position it could change an enclosing result.
/// Returns `nullptr` if the pattern does not match.
static const ActionsDAG::Node * tryRewriteCoalesceComparison(
    const ActionsDAG::Node & node,
    const String & op_name,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context)
{
    if (node.children.size() != 2)
        return nullptr;

    /// Do not rewrite `notEquals`: if an earlier `coalesce` argument is `NULL`, the branch-wise `OR`
    /// can produce `NULL` where the original predicate is `false`. For example, `coalesce(NULL, 5) != 5`
    /// is `false`, but the rewritten form `(NULL != 5) OR (isNull(NULL) AND 5 != 5)` is `NULL`.
    if (op_name == "notEquals")
        return nullptr;

    /// `less(const, x)` becomes `greater(x, const)`; also the allowlist of ops we rewrite at all.
    const std::string_view mirrored = reverseComparisonOperator(op_name);
    if (mirrored.empty())
        return nullptr;

    auto is_const = [](const ActionsDAG::Node & n)
    {
        return n.type == ActionsDAG::ActionType::COLUMN;
    };

    const bool c0 = is_const(*node.children[0]);
    const bool c1 = is_const(*node.children[1]);
    if (c0 == c1)
        return nullptr;

    const ActionsDAG::Node * coalesce_node = node.children[c0 ? 1 : 0];
    const ActionsDAG::Node * const_node = node.children[c0 ? 0 : 1];
    const std::string_view canonical_op = c0 ? mirrored : std::string_view{op_name};

    /// A NULL constant only reaches here through `isNotDistinctFrom` (`= NULL` is folded away).
    /// `coalesce(k, 0) <=> NULL` is always false because `coalesce(k, 0)` is never NULL, but the
    /// branch decomposition below would emit `(y_0 <=> NULL) OR ...` = `isNull(k) OR ...`, wrongly
    /// narrowing a Nullable index to the NULL granule. Decline so `extractAtomFromTree` handles it
    /// (its `isNotDistinctFrom` NULL branch declines NULL-erasing wrappers, giving a full scan).
    if (const_node->column && const_node->column->isNullAt(0))
        return nullptr;

    if (coalesce_node->type != ActionsDAG::ActionType::FUNCTION)
        return nullptr;

    const auto & coalesce_name = coalesce_node->function_base->getName();
    if (coalesce_name != "coalesce" && coalesce_name != "ifNull")
        return nullptr;

    if (coalesce_node->children.size() < 2)
        return nullptr;

    /// Normalize the argument list mirroring `FunctionCoalesce::getReturnTypeImpl`, so the
    /// rewritten DAG is always semantically equivalent to the original `coalesce`.
    std::vector<const ActionsDAG::Node *> normalized_args;
    const ActionsDAG::Node * trailing_const = nullptr;
    normalized_args.reserve(coalesce_node->children.size());
    for (const auto * child : coalesce_node->children)
    {
        if (child->result_type->onlyNull())
            continue;

        if (!canContainNull(*child->result_type))
        {
            /// Non-Nullable terminator: a non-constant column folds into `y_M` (no separate
            /// trailing branch); a constant becomes `c` in the trailing branch.
            if (is_const(*child))
                trailing_const = child;
            else
                normalized_args.push_back(child);
            break;
        }

        normalized_args.push_back(child);
    }

    /// The branches are compared with the constant as they are, not converted to the result type of `coalesce`.
    /// This is wrong when the conversion changes the comparison: a `FixedString` is compared with a `String`
    /// zero-padded, but its conversion to `String` keeps the padding (unless `cast_fixed_string_to_string_strip_trailing_zeros`),
    /// so `toFixedString('a', 2) > 'a'` is false while `coalesce(toFixedString('a', 2), 'x') > 'a'` is true.
    const DataTypePtr result_type = removeNullable(removeLowCardinality(coalesce_node->result_type));
    auto converts_fixed_string = [&](const ActionsDAG::Node * arg)
    {
        const DataTypePtr arg_type = removeNullable(removeLowCardinality(arg->result_type));
        return !arg_type->equals(*result_type) && anyInTypeTree(*arg_type, [](const IDataType & t) { return isFixedString(t); });
    };
    if (std::ranges::any_of(normalized_args, converts_fixed_string) || (trailing_const && converts_fixed_string(trailing_const)))
        return nullptr;

    const size_t m = normalized_args.size();
    const bool has_trailing_const = trailing_const != nullptr;

    /// Degenerate: all args were NULL literals. `coalesce(...) <op> const` is NULL (FALSE in
    /// WHERE). Let the default path clone the node; not worth special-casing.
    if (m == 0 && !has_trailing_const)
        return nullptr;

    std::vector<const ActionsDAG::Node *> cloned_args;
    cloned_args.reserve(m + (has_trailing_const ? 1 : 0));
    for (const auto * y : normalized_args)
        cloned_args.push_back(&cloneDAGWithInversionPushDown(*y, inverted_dag, inputs_mapping, context, false, /* boolean_context */ false));
    if (has_trailing_const)
        cloned_args.push_back(&cloneDAGWithInversionPushDown(*trailing_const, inverted_dag, inputs_mapping, context, false, /* boolean_context */ false));
    const auto & const_cloned = cloneDAGWithInversionPushDown(*const_node, inverted_dag, inputs_mapping, context, false, /* boolean_context */ false);

    const String canonical_op_str{canonical_op};
    auto op_func = FunctionFactory::instance().get(canonical_op_str, context);
    auto make_cmp = [&](const ActionsDAG::Node * lhs) -> const ActionsDAG::Node &
    {
        const auto & cmp_node = inverted_dag.addFunction(op_func, {lhs, &const_cloned}, "");
        /// The built comparison goes through the whole rewrite chain too, so a later pass keeps the template's RPN layout.
        return *rewriteClonedCondition(&cmp_node, canonical_op_str, inverted_dag, inputs_mapping, context);
    };

    const size_t total = cloned_args.size();
    if (total == 1)
        return &make_cmp(cloned_args[0]);

    auto is_null_func = FunctionFactory::instance().get("isNull", context);
    auto and_func = FunctionFactory::instance().get("and", context);
    auto or_func = FunctionFactory::instance().get("or", context);

    /// isNull(y_i) is consumed by branches with index > i, so we need it for i in [0, total - 1).
    /// The trailing const (if present) only appears as the last branch's `<op> const` node, never
    /// as an isNull argument - so isNull is built only on the Nullable prefix.
    std::vector<const ActionsDAG::Node *> is_null_nodes;
    is_null_nodes.reserve(total - 1);
    for (size_t i = 0; i + 1 < total; ++i)
        is_null_nodes.push_back(&inverted_dag.addFunction(is_null_func, {cloned_args[i]}, ""));

    ActionsDAG::NodeRawConstPtrs or_children;
    or_children.reserve(total);
    or_children.push_back(&make_cmp(cloned_args[0]));
    for (size_t i = 1; i < total; ++i)
    {
        ActionsDAG::NodeRawConstPtrs and_children;
        and_children.reserve(i + 1);
        for (size_t j = 0; j < i; ++j)
            and_children.push_back(is_null_nodes[j]);
        and_children.push_back(&make_cmp(cloned_args[i]));
        or_children.push_back(&inverted_dag.addFunction(and_func, std::move(and_children), ""));
    }

    return &inverted_dag.addFunction(or_func, std::move(or_children), "");
}

/// True if `node` is a two-argument `ifNull(X, 0)` / `coalesce(X, 0)` with a falsy numeric-zero
/// constant fallback - the exact shape `tryRewriteCoalesceCondition` peels to its inner predicate `X`
/// in boolean context. Shared with `predicateIsBooleanResult` so the boolean-result gate and the
/// actual peel stay in sync.
static bool isFalsyZeroCoalesceCondition(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION)
        return false;

    const auto & name = node.function_base->getName();
    if (name != "coalesce" && name != "ifNull")
        return false;

    if (node.children.size() != 2)
        return false;

    const ActionsDAG::Node * fallback = node.children[1];
    if (fallback->type != ActionsDAG::ActionType::COLUMN || !fallback->column || !isColumnConst(*fallback->column))
        return false;

    const Field fallback_value = (*fallback->column)[0];
    switch (fallback_value.getType())
    {
        case Field::Types::UInt64:  return fallback_value.safeGet<UInt64>() == 0;
        case Field::Types::Int64:   return fallback_value.safeGet<Int64>() == 0;
        case Field::Types::Float64: return fallback_value.safeGet<Float64>() == 0.0;
        default: return false;
    }
}

/// Rewrite an `ifNull(X, 0)` / `coalesce(X, 0)` used as a condition to `X` for key analysis, so the wrapped
/// predicate becomes a prunable key atom. `ifNull(X, 0)` is truthy exactly when `X` is truthy, for any
/// `X`, so no whitelist of inner functions is needed; but its value differs from `X` on NULL rows, so
/// the caller restricts this to non-inverted (`need_inversion == false`) boolean position
/// (`boolean_context == true`); under `NOT` or as a value argument like `equals(ifNull(X, 0), 0)` the
/// rewrite would change the result. Also requires a falsy (numeric zero) constant fallback; returns
/// nullptr otherwise. Two-argument form only. Complements `tryRewriteCoalesceComparison`.
static const ActionsDAG::Node * tryRewriteCoalesceCondition(
    const ActionsDAG::Node & node,
    const String & name,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context)
{
    if (name != "coalesce" && name != "ifNull")
        return nullptr;

    if (!isFalsyZeroCoalesceCondition(node))
        return nullptr;

    /// The unwrapped predicate replaces the boolean wrapper, so it stays in boolean context.
    return &cloneDAGWithInversionPushDown(*node.children[0], inverted_dag, inputs_mapping, context, false, /* boolean_context */ true);
}

/// Boolean-valued functions (result in {0, 1, NULL}) that are NOT `atom_map` atoms: the logical
/// connectives (handled structurally by `cloneDAGWithInversionPushDown`) and boolean comparisons
/// `KeyCondition` does not prune (`isDistinctFrom`, `ilike`, `notILike`). The prunable boolean atoms
/// are taken directly from `atom_map` (see `predicateIsBooleanResult`), so this only holds the extras.
[[clang::no_destroy]] static const std::unordered_set<std::string_view> extra_boolean_result_functions
{
    "not", "and", "or", "isDistinctFrom", "ilike", "notILike",
};

/// A positive boolean wrapper `wrapper(X, ...)` is truth-equivalent to bare `X` ONLY IF `X` is
/// boolean-valued (in {0, 1, NULL}). Otherwise, e.g. for `k` UInt32, `k <=> true` / `k != false` /
/// `k IN (true)` mean `k = 1` / `k != 0` / `k = 1`, NOT "k is truthy", so peeling the wrapper would
/// be wrong. This checks the boolean-result-ness of the predicate after peeling the non-semantic
/// wrappers that `cloneDAGWithInversionPushDown` strips transparently (alias, `materialize`, trivial
/// `CAST`). Peeling here keeps equivalent wrapped forms (`CAST(k = 42, 'UInt8') IS TRUE`,
/// `materialize(k = 42) IS TRUE`) from diverging: otherwise the wrapped predicate reaches the gate as
/// `CAST` / `materialize` (not boolean-valued), the rewrite declines, and the later clone strips the
/// wrapper anyway, leaving the un-prunable `isNotDistinctFrom(equals(k, 42), true)` in the DAG. The
/// caller still clones the ORIGINAL `predicate`, so the recursion strips the same wrappers under
/// boolean context.
///
/// The allowlist is derived from `KeyCondition::atom_map` (the single source of truth for the atoms
/// `KeyCondition` can actually prune: comparisons, `in`/`notIn`, `has`, `empty`/`notEmpty`, `like`,
/// `startsWith`/`startsWithUTF8`, `match`/`fullMatch`, `isNull`/`isNotNull`, `pointInPolygon`), plus the boolean
/// connectives and boolean comparisons that are not atoms (`extra_boolean_result_functions`). This
/// way `startsWith(s, 'ab') IS TRUE` and `has([1, 10], id) IS TRUE` peel to the prunable atom instead
/// of being left behind.
///
/// When `allow_coalesce_rewrite` is set, an inner falsy-zero `ifNull(Y, 0)` / `coalesce(Y, 0)` is
/// itself boolean-valued exactly when `Y` is (`ifNull(Y, 0)` is in {0, 1, NULL} iff `Y` is), so the
/// gate recurses into `Y`. This composes the outer positive-boolean-wrapper peel with the existing
/// `tryRewriteCoalesceCondition`: `ifNull(k = 42, 0) IS TRUE` passes the gate, the outer peel enters
/// boolean context, and the recursion in `cloneDAGWithInversionPushDown` then unwraps the `ifNull`
/// to the prunable `k = 42`. Without this the gate rejects `ifNull` (not an atom / extra), the outer
/// peel declines, and the fallback clone with `boolean_context = false` denies the coalesce rewrite
/// its chance too, leaving `isNotDistinctFrom(ifNull(equals(k, 42), 0), true)` at `Condition: true`.
static bool predicateIsBooleanResult(const ActionsDAG::Node * predicate, bool allow_coalesce_rewrite)
{
    const ActionsDAG::Node * unwrapped = predicate;
    while (unwrapped->type == ActionsDAG::ActionType::ALIAS
           || (unwrapped->type == ActionsDAG::ActionType::FUNCTION
               && (unwrapped->function_base->getName() == "materialize"
                   || isTrivialCast(*unwrapped, /* value_is_truth_tested */ true))))
    {
        if (unwrapped->children.empty())
            return false;
        unwrapped = unwrapped->children.front();
    }

    if (unwrapped->type != ActionsDAG::ActionType::FUNCTION)
        return false;

    /// `ifNull(Y, 0)` / `coalesce(Y, 0)` is boolean-valued iff `Y` is - recurse so the outer peel
    /// composes with the coalesce rewrite (only when that rewrite is enabled).
    if (allow_coalesce_rewrite && isFalsyZeroCoalesceCondition(*unwrapped))
        return predicateIsBooleanResult(unwrapped->children[0], allow_coalesce_rewrite);

    const auto & unwrapped_name = unwrapped->function_base->getName();
    return KeyCondition::atom_map.contains(unwrapped_name)
        || extra_boolean_result_functions.contains(unwrapped_name);
}

/// Rewrite a positive boolean wrapper around a predicate `X` to bare `X` for key analysis, so a
/// wrapped predicate like `(k = 42) IS TRUE` or `(k = 42) != false` becomes a prunable key atom on
/// `k`. Two truth-equivalent wrapper forms the analyzer produces are handled:
///   - `X IS TRUE`, lowered to `isNotDistinctFrom(X, true)`  (const `true` == numeric 1)
///   - `X != false`, i.e. `notEquals(X, false)`               (const `false` == numeric 0)
/// Both are truth-equivalent to `X` ONLY IF `X` is boolean-valued (see `predicateIsBooleanResult`):
/// for such `X`, `X <=> true` equals `X` on non-NULL values and is `false` (not NULL) on NULL, and
/// `X != false` equals `X` on all values including NULL; in a truth-tested position both `false` and
/// `NULL` reject the row, matching bare `X`. Like `tryRewriteCoalesceCondition`, it changes the value
/// on NULL rows (for the `IS TRUE` form), so the caller restricts it to non-inverted boolean position.
/// Returns nullptr if the pattern does not match.
static const ActionsDAG::Node * tryRewriteIsTrueCondition(
    const ActionsDAG::Node & node,
    const String & name,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context)
{
    /// `X IS TRUE` -> `X <=> true` (const 1); `X != false` -> `X != 0` (const 0).
    UInt64 expected_const = 0;
    if (name == "isNotDistinctFrom")
        expected_const = 1;
    else if (name == "notEquals")
        expected_const = 0;
    else
        return nullptr;

    if (node.children.size() != 2)
        return nullptr;

    auto is_const = [](const ActionsDAG::Node & n)
    {
        return n.type == ActionsDAG::ActionType::COLUMN && n.column && isColumnConst(*n.column);
    };

    /// Find the `X <op> const` shape. `isNotDistinctFrom` and `notEquals` are both symmetric, so the
    /// constant may be on either side.
    const bool c0 = is_const(*node.children[0]);
    const bool c1 = is_const(*node.children[1]);
    if (c0 == c1)
        return nullptr;

    const ActionsDAG::Node * predicate = node.children[c0 ? 1 : 0];
    const ActionsDAG::Node * const_node = node.children[c0 ? 0 : 1];

    /// The constant must be exactly `true` (numeric 1) for `<=>` or `false` (numeric 0) for `!=`.
    /// `X IS FALSE` (`X <=> false`) and `X != true` (`X != 1`) are NOT truth-equivalent to `X`, so
    /// they are not rewritten here.
    const Field const_value = (*const_node->column)[0];
    if (const_value.getType() != Field::Types::UInt64 || const_value.safeGet<UInt64>() != expected_const)
        return nullptr;

    if (!predicateIsBooleanResult(predicate, context->getSettingsRef()[Setting::allow_key_condition_coalesce_rewrite]))
        return nullptr;

    /// The unwrapped predicate replaces the boolean wrapper, so it stays in boolean context.
    return &cloneDAGWithInversionPushDown(*predicate, inverted_dag, inputs_mapping, context, false, /* boolean_context */ true);
}

/// Rewrite `X IN (<all-true const set>)`, e.g. `(k = 42) IN (true)`, to bare `X` for key analysis,
/// so the inner `k = 42` becomes a prunable key atom. For a boolean-valued `X`, `X IN (true)` matches
/// exactly the rows where `X` is true, i.e. it is truth-equivalent to `X`. This is only sound when
/// EVERY element of the set is exactly `true` (numeric 1) and non-NULL:
///   - `X IN (false)` matches `NOT X` (declined), `X IN (true, false)` matches "X is 0 or 1"
///     (always-true for non-NULL boolean, declined), and a NULL element changes NULL handling.
///   - the `X` boolean-result gate is the same as `tryRewriteIsTrueCondition`: `k IN (true)` for a
///     non-boolean `k` means `k = 1`, not "k truthy".
/// Only literal sets are handled; any other set declines (returns nullptr) and falls back to the existing behavior.
/// Returns nullptr if the pattern does not match.
static const ActionsDAG::Node * tryRewriteInTruthyCondition(
    const ActionsDAG::Node & node,
    const String & name,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context)
{
    /// Only the plain `in`; `notIn` is negation and `globalIn`/`nullIn` have different NULL semantics.
    if (name != "in")
        return nullptr;

    if (node.children.size() != 2)
        return nullptr;

    const ActionsDAG::Node * predicate = node.children[0];
    const ActionsDAG::Node * set_node = node.children[1];

    /// The right argument must be a constant column wrapping a prepared set.
    if (set_node->type != ActionsDAG::ActionType::COLUMN || !set_node->column)
        return nullptr;

    const auto * column_set = checkAndGetColumn<const ColumnSet>(&set_node->column->getDataColumn());
    if (!column_set)
        return nullptr;

    auto future_set = column_set->getData();
    if (!future_set)
        return nullptr;

    /// Only single-column sets: `X` is a scalar predicate, so a tuple/multi-column set is not this shape.
    if (future_set->getTypes().size() != 1)
        return nullptr;

    /// Gate on the (cheap) boolean-result check of the left-hand side BEFORE materializing the set.
    /// The rewrite only applies when `X` is boolean-valued, which is a property of the predicate alone
    /// and independent of the set. Checking it first avoids the `O(set size)` ordered-set
    /// materialization (`buildOrderedSetInplace` + `getSetElements`) for common large non-boolean
    /// filters like `user_id IN (1, 2, ... huge literal list)`, which would otherwise be built and
    /// iterated only to be discarded here. This mirrors the discipline in `prepareSetAtomsForIn`
    /// where ordered-set materialization happens only for `IN` predicates usable for key analysis.
    if (!predicateIsBooleanResult(predicate, context->getSettingsRef()[Setting::allow_key_condition_coalesce_rewrite]))
        return nullptr;

    /// Only a literal set: a subquery set is built between index-analysis passes, which would then disagree on the rewrite.
    if (!typeid_cast<const FutureSetFromTuple *>(future_set.get()))
        return nullptr;

    auto prepared_set = future_set->buildOrderedSetInplace(context);
    if (!prepared_set || !prepared_set->hasExplicitSetElements())
        return nullptr;

    const Columns set_elements = prepared_set->getSetElements();
    if (set_elements.size() != 1)
        return nullptr;

    const IColumn & elements = *set_elements.front();
    const size_t num_elements = elements.size();
    /// Empty set: `X IN ()` is always false, not equivalent to `X`. Decline.
    if (num_elements == 0)
        return nullptr;

    /// Every element must be exactly `true` (non-NULL numeric 1).
    for (size_t i = 0; i < num_elements; ++i)
    {
        const Field element = elements[i];
        if (element.getType() != Field::Types::UInt64 || element.safeGet<UInt64>() != 1)
            return nullptr;
    }

    /// The unwrapped predicate replaces the `IN` wrapper, so it stays in boolean context.
    return &cloneDAGWithInversionPushDown(*predicate, inverted_dag, inputs_mapping, context, false, /* boolean_context */ true);
}

static const ActionsDAG::Node * tryRewriteNullIfComparison(
    const ActionsDAG::Node & node,
    const String & op_name,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context)
{
    if (node.children.size() != 2)
        return nullptr;

    auto mirrored_op = [](std::string_view op) -> std::string_view
    {
        if (op == "equals") return "equals";
        if (op == "notEquals") return "notEquals";
        if (op == "less") return "greater";
        if (op == "greater") return "less";
        if (op == "lessOrEquals") return "greaterOrEquals";
        if (op == "greaterOrEquals") return "lessOrEquals";
        return {};
    };

    const std::string_view mirrored = mirrored_op(op_name);
    if (mirrored.empty())
        return nullptr;

    auto is_const = [](const ActionsDAG::Node & n)
    {
        return n.column && isColumnConst(*n.column);
    };

    const bool c0 = is_const(*node.children[0]);
    const bool c1 = is_const(*node.children[1]);
    if (c0 == c1)
        return nullptr;

    const ActionsDAG::Node * nullif_node = node.children[c0 ? 1 : 0];
    const ActionsDAG::Node * const_node = node.children[c0 ? 0 : 1];
    const std::string_view canonical_op = c0 ? mirrored : std::string_view{op_name};

    if (nullif_node->type != ActionsDAG::ActionType::FUNCTION)
        return nullptr;

    const auto & function_name = nullif_node->function_base->getName();
    if (function_name != "nullIf")
        return nullptr;

    if (nullif_node->children.size() != 2)
        return nullptr;

    if (canonical_op != "equals")
        return nullptr;

    const auto * col_node = nullif_node->children[0];
    const auto * sentinel_node = nullif_node->children[1];

    if (!is_const(*sentinel_node))
        return nullptr;

    Field sentinel_field;
    Field const_field;
    sentinel_node->column->get(0, sentinel_field);
    const_node->column->get(0, const_field);

    if (!sentinel_node->result_type->equals(*const_node->result_type) || !col_node->result_type->equals(*const_node->result_type) || sentinel_field == const_field)
        return nullptr;

    auto function_builder = FunctionFactory::instance().get(String(canonical_op), context);
    if (!function_builder)
        return nullptr;

    const auto & cloned_col = cloneDAGWithInversionPushDown(*col_node, inverted_dag, inputs_mapping, context, false, false);
    const auto & cloned_const = cloneDAGWithInversionPushDown(*const_node, inverted_dag, inputs_mapping, context, false, false);

    ActionsDAG::NodeRawConstPtrs args = {&cloned_col, &cloned_const};
    const auto & cmp_node = inverted_dag.addFunction(function_builder, args, "");
    /// Normalize the generated comparison through rewriteClonedCondition so that
    /// the template KeyCondition and each skip-index KeyCondition produce the same RPN atoms.
    /// Without this, nullIf(coalesce(a, b), sentinel) = const can expand coalesce differently
    /// across passes, causing filterMarksUsingIndex to misalign atom positions and drop granules.
    return rewriteClonedCondition(&cmp_node, String(canonical_op), inverted_dag, inputs_mapping, context);
}

/// Rewrites that are valid only for a non-inverted condition in a boolean context.
/// They are tried in order and lazily, since each of them may add nodes to `inverted_dag`.
static const ActionsDAG::Node * tryRewriteBooleanCondition(
    const ActionsDAG::Node & condition,
    const String & condition_name,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context)
{
    if (const auto * rewritten = tryRewriteIsTrueCondition(condition, condition_name, inverted_dag, inputs_mapping, context))
        return rewritten;
    if (const auto * rewritten = tryRewriteInTruthyCondition(condition, condition_name, inverted_dag, inputs_mapping, context))
        return rewritten;

    if (!context->getSettingsRef()[Setting::allow_key_condition_coalesce_rewrite])
        return nullptr;

    if (const auto * rewritten = tryRewriteCoalesceComparison(condition, condition_name, inverted_dag, inputs_mapping, context))
        return rewritten;
    if (const auto * rewritten = tryRewriteCoalesceCondition(condition, condition_name, inverted_dag, inputs_mapping, context))
        return rewritten;
    if (const auto * rewritten = tryRewriteNullIfComparison(condition, condition_name, inverted_dag, inputs_mapping, context))
        return rewritten;

    return nullptr;
}

static bool castColumnWithoutNulls(
    ColumnPtr & column, DataTypePtr & type, const DataTypePtr & target_type, bool & out_is_exact);
static bool columnHoldsNull(const IColumn & column, const IDataType & type);

/// Uses the properties of `f` for a comparison of `f(x, ...)` with constants, if the result has the type of `x`:
///   - an involution: `f(x) = c` is `x = f(c)`. Both are returned, joined with `and`, because an index can be on `f(x)` or on `x`;
///   - an idempotent function: `f(x) = c` is false for every `x` if `f(c)` is not `c`.
/// `node` is a non-inverted condition of `inverted_dag` in a boolean context.
static const ActionsDAG::Node * tryRewriteIdempotentOrInvolutiveComparison(
    const ActionsDAG::Node & node,
    const String & name,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context)
{
    /// The rewrite runs before it is known which indexes exist, so it has to be cheap compared to the index analysis.
    static constexpr size_t max_constants_bytes = 1024 * 1024;
    static constexpr size_t max_set_rows = 1000;

    const bool is_set = name == "in" || name == "notIn";
    const bool is_negative = name == "notEquals" || name == "notIn";
    if ((!is_set && !is_negative && name != "equals") || node.children.size() != 2)
        return nullptr;

    const auto * call = node.children[0];
    const auto * constant = node.children[1];
    if (!is_set && call->column)
        std::swap(call, constant);

    if (call->type != ActionsDAG::ActionType::FUNCTION || call->column || call->children.empty() || !constant->column)
        return nullptr;

    const auto & x = *call->children.front();
    if (!isSameTypeWithTimeZones(*x.result_type, *call->result_type))
        return nullptr;

    ColumnsWithTypeAndName arguments;
    for (const auto * child : call->children)
        arguments.emplace_back(child->column, child->result_type, child->result_name);

    const bool is_involution = call->function_base->isInvolution(arguments);
    if (!is_involution && (is_negative || !call->function_base->isIdempotent(arguments)))
        return nullptr;

    if (!context->getSettingsRef()[Setting::optimize_idempotent_and_involutive_functions])
        return nullptr;

    ColumnPtr constants;
    DataTypePtr constants_type;
    FutureSet::Hash set_hash{};
    if (is_set)
    {
        const auto * column_set = checkAndGetColumn<const ColumnSet>(&constant->column->getDataColumn());
        const auto future_set = column_set ? column_set->getData() : nullptr;
        const auto * literal_set = typeid_cast<const FutureSetFromTuple *>(future_set.get());
        if (!literal_set || literal_set->getTypes().size() != 1 || literal_set->getInputRowCount() > max_set_rows)
            return nullptr;

        const auto set = future_set->buildOrderedSetInplace(context);
        if (!set || !set->hasExplicitSetElements())
            return nullptr;

        constants = set->getSetElements().front();
        constants_type = set->getElementsTypes().front();
        set_hash = literal_set->getHash();
    }
    else
    {
        constants = constant->column->getDataColumnPtr();
        constants_type = constant->result_type;
    }

    const size_t rows = constants->size();
    if (rows == 0 || constants->byteSize() > max_constants_bytes)
        return nullptr;

    /// Numbers are compared by value. For other types, a constant can be equal to several values of the type of `x`,
    /// e.g. a `FixedString` to a `String` with or without the trailing zero bytes.
    const auto type = removeLowCardinalityAndNullable(x.result_type);
    const auto type_of_constants = removeLowCardinalityAndNullable(constants_type);
    const auto is_number = [](const DataTypePtr & number_type) { return isInteger(number_type) || isFloat(number_type); };
    if (!type->equals(*type_of_constants) && (is_set || !is_number(type) || !is_number(type_of_constants)))
        return nullptr;

    bool is_exact = false;
    if (!castColumnWithoutNulls(constants, constants_type, x.result_type, is_exact) || !is_exact
        || columnHoldsNull(*constants, *constants_type))
        return nullptr;

    /// `0.` and `-0.` are equal, but `f` and the hash functions of the indexes distinguish them. NaN is not equal to itself, but a set finds it.
    if (hasTypeThatCanContainFloat(type))
    {
        for (size_t i = 0; i < rows; ++i)
        {
            const Field value = (*constants)[i];
            if (anyFieldSatisfies(value, isFloatZeroField) || anyFieldSatisfies(value, isNaNField))
                return nullptr;
        }
    }

    arguments.front().column = constants;
    for (size_t i = 1; i < arguments.size(); ++i)
        arguments[i].column = arguments[i].column->cloneResized(rows);

    const auto calculate = [&]
    {
        return call->function_base->execute(arguments, call->result_type, rows, /* dry_run = */ false)->convertToFullColumnIfConst();
    };

    const auto add_comparison = [&](const ActionsDAG::Node & argument, const ColumnPtr & values) -> const ActionsDAG::Node &
    {
        const ColumnPtr column = castColumn({values, x.result_type, ""}, type);
        const ActionsDAG::Node * values_node = nullptr;
        if (is_set)
        {
            /// A set is identified by its hash and its name, so they must differ from those of the original set.
            const auto hash = CityHash_v1_0_2::CityHash128WithSeed(call->result_name.data(), call->result_name.size(), set_hash);
            auto set = std::make_shared<FutureSetFromTuple>(
                hash, ASTPtr{}, ColumnsWithTypeAndName{{column, type, ""}}, /* transform_null_in = */ false, SizeLimits{});
            values_node = &inverted_dag.addColumn(
                ColumnConst::create(ColumnSet::create(1, std::move(set)), 0),
                make_intrusive<DataTypeSet>(),
                fmt::format("{}_{}", constant->result_name, call->result_name));
        }
        else
        {
            values_node = &inverted_dag.addColumn(
                ColumnConst::create(column, 0),
                type,
                getConstantNameForIndexAnalysis(*column, type, /*remove_nullable_and_low_cardinality=*/ false));
        }
        return inverted_dag.addFunction(FunctionFactory::instance().get(name, context), {&argument, values_node}, "");
    };

    if (is_involution)
    {
        const auto * comparison = rewriteClonedCondition(&add_comparison(x, calculate()), name, inverted_dag, inputs_mapping, context);
        if (comparison->type == ActionsDAG::ActionType::COLUMN)
            return comparison;
        return &inverted_dag.addFunction(FunctionFactory::instance().get("and", context), {&node, comparison}, "");
    }

    IColumn::Filter possible(rows);
    if (const auto possible_results = call->function_base->getPossibleResults(arguments, rows))
    {
        for (size_t i = 0; i < rows; ++i)
            possible[i] = possible_results->getBool(i);
    }
    else
    {
        const auto results = calculate();
        for (size_t i = 0; i < rows; ++i)
            possible[i] = results->compareAt(i, i, *constants, /* nan_direction_hint = */ 1) == 0;
    }

    const size_t num_possible = countBytesInFilter(possible);
    if (num_possible == rows)
        return nullptr;

    if (num_possible == 0)
    {
        const DataTypePtr uint8_type = make_intrusive<DataTypeUInt8>();
        const ColumnConstPtr column = uint8_type->createColumnConst(0, 0);
        return &inverted_dag.addColumn(
            column, uint8_type, getConstantNameForIndexAnalysis(*column, uint8_type, /*remove_nullable_and_low_cardinality=*/ false));
    }

    return &add_comparison(*call, constants->filter(possible, num_possible));
}

/// The rewrites of a non-inverted condition in a boolean context that is already a node of `inverted_dag`.
static const ActionsDAG::Node * rewriteClonedCondition(
    const ActionsDAG::Node * condition,
    const String & condition_name,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context)
{
    if (const auto * rewritten = tryRewriteBooleanCondition(*condition, condition_name, inverted_dag, inputs_mapping, context))
        return rewritten;
    if (const auto * rewritten
        = tryRewriteIdempotentOrInvolutiveComparison(*condition, condition_name, inverted_dag, inputs_mapping, context))
        return rewritten;
    return condition;
}

/// Returns `and(a, b)` for the arguments of `and(and(a, b), b)`, otherwise nullptr.
/// `tryRewriteIdempotentOrInvolutiveComparison` adds `b` to `a` in every pass, and all passes have to give the same RPN layout.
static const ActionsDAG::Node * tryRemoveRepeatedConjunct(const ActionsDAG::NodeRawConstPtrs & conjuncts)
{
    if (conjuncts.size() != 2 || conjuncts[0]->type != ActionsDAG::ActionType::FUNCTION
        || conjuncts[1]->type != ActionsDAG::ActionType::FUNCTION)
        return nullptr;

    const auto & nested = *conjuncts[0];
    if (nested.function_base->getName() != "and" || nested.children.size() != 2
        || nested.children[1]->result_name != conjuncts[1]->result_name)
        return nullptr;

    return &nested;
}

static const ActionsDAG::Node & cloneDAGWithInversionPushDown(
    const ActionsDAG::Node & node,
    ActionsDAG & inverted_dag,
    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & inputs_mapping,
    const ContextPtr & context,
    const bool need_inversion,
    const bool boolean_context)
{
    const ActionsDAG::Node * res = nullptr;
    bool handled_inversion = false;

    /// An inversion may only be pushed onto a node whose negation equals its two-valued complement.
    /// `NOT NULL` is `NULL`, so absorb the inversion at an all-NULL node. That substitutes the
    /// operand's type for the `not()` result type, so it is only valid where the value is discarded.
    if (need_inversion && boolean_context
        && ((node.column && node.column->onlyNull()) || node.result_type->onlyNull()))
        return cloneDAGWithInversionPushDown(node, inverted_dag, inputs_mapping, context, false, boolean_context);

    switch (node.type)
    {
        case ActionsDAG::ActionType::INPUT:
        {
            auto & input = inputs_mapping[&node];
            if (input == nullptr)
                /// Note: inputs order is not important here. Will match columns by names.
                input = &inverted_dag.addInput({node.column, node.result_type, node.result_name});

            res = input;
            break;
        }
        case ActionsDAG::ActionType::COLUMN:
        {
            String name;
            /// A set or a lambda has no value to spell: keep its name. A set is found by its column, not by its name.
            if (node.column && node.column->getDataType() != TypeIndex::Function && node.column->getDataType() != TypeIndex::Set)
            {
                /// Re-generate column name for constant.
                /// DAG from the query (with enabled analyzer) uses suffixes for constants, like 1_UInt8.
                /// DAG from the PK does not use it. This breaks matching by column name sometimes.
                /// Ideally, we should not compare names, but DAG subtrees instead.
                /// The name keeps the type of the constant when the spelling alone does not identify it, the same as
                /// for the key subexpressions, otherwise e.g. `cityHash64(x, toUInt128(1))` matches the key `cityHash64(x, '1')`.
                /// The types of `Nullable` and `LowCardinality` constants are removed later where it is correct, see `RPNBuilderTreeNode::getColumnName`.
                name = getConstantNameForIndexAnalysis(*node.column, node.result_type, /*remove_nullable_and_low_cardinality=*/ false);
            }
            else
                name = node.result_name;

            res = &inverted_dag.addColumn(node.column, node.result_type, name);
            break;
        }
        case ActionsDAG::ActionType::ALIAS:
        {
            /// Ignore aliases
            res = &cloneDAGWithInversionPushDown(*node.children.front(), inverted_dag, inputs_mapping, context, need_inversion, boolean_context);
            handled_inversion = true;
            break;
        }
        case ActionsDAG::ActionType::ARRAY_JOIN:
        {
            const auto & arg = cloneDAGWithInversionPushDown(*node.children.front(), inverted_dag, inputs_mapping, context, false, /* boolean_context */ false);
            res = &inverted_dag.addArrayJoin(arg, {});
            break;
        }
        case ActionsDAG::ActionType::FUNCTION:
        {
            auto name = node.function_base->getName();

            /// A `not` that receives an inversion cancels against it and substitutes its argument for
            /// the result. That is only truthiness-preserving: `not(not(x))` is `x != 0` (a `UInt8`),
            /// not `x`. Where the value is merely truth-tested (`boolean_context`) that is exactly what
            /// index analysis wants, but in a value position - say the first argument of
            /// `greater(not(not(x)), -0.5)` - it changes what the enclosing function is applied to, and
            /// the resulting condition can prune granules that do match. Keep such a `not` as an
            /// ordinary function there; the atom then stays opaque to index analysis, which is sound.
            /// A `not` that merely *sends* an inversion into its child (`need_inversion == false`) is
            /// value-preserving in any position: the child either absorbs it into an equivalent
            /// two-valued complement (`notHas` becomes `has`, De Morgan on `and`/`or`) or gets an
            /// explicit `not()` wrapper, so the result is the same `UInt8` the original `not` produced.
            if (name == "not" && (boolean_context || !need_inversion))
            {
                res = &cloneDAGWithInversionPushDown(*node.children.front(), inverted_dag, inputs_mapping, context, !need_inversion, boolean_context);
                handled_inversion = true;
            }
            else if (name == "indexHint" && need_inversion)
            {
                /// `indexHint` returns 1 for every row, so an inverted hint is 0 for every row. Index
                /// analysis re-reads a hint's arguments from the `FunctionIndexHint` object, not from the
                /// cloned children, so an inverted hint node would contribute its condition un-inverted.
                auto uint8_type = make_intrusive<DataTypeUInt8>();
                res = &inverted_dag.addColumn(uint8_type->createColumnConst(0, 0), uint8_type, "false");
                handled_inversion = true;
            }
            else if (name == "indexHint")
            {
                ActionsDAG::NodeRawConstPtrs children;
                FunctionOverloadResolverPtr index_hint_resolver;
                if (const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(node.function_base.get()))
                {
                    if (const auto * index_hint = typeid_cast<const FunctionIndexHint *>(adaptor->getFunction().get()))
                    {
                        const auto & index_hint_dag = index_hint->getActions();
                        children = index_hint_dag.getOutputs();

                        for (auto & arg : children)
                            arg = &cloneDAGWithInversionPushDown(
                                *arg, inverted_dag, inputs_mapping, context, /* need_inversion */ false, boolean_context);

                        /// `node.function_base` is built for no arguments; the copy gets the hint's arguments as children.
                        index_hint_resolver = std::make_shared<FunctionToOverloadResolverAdaptor>(adaptor->getFunction());
                    }
                }

                if (index_hint_resolver)
                    res = &inverted_dag.addFunction(index_hint_resolver, children, "");
                else
                    res = &inverted_dag.addFunction(node.function_base, children, "");
                handled_inversion = true;
            }
            else if (name == "materialize" && !isNothing(removeNullable(node.result_type)))
            {
                /// Remove "materialize" from index analysis.
                ///
                /// Except over a `Nothing`, where removing it turns a non-constant argument into a
                /// constant one and a function above it - `assumeNotNull(materialize(NULL))` - then
                /// folds and throws while trying to build a non-empty `Nothing` column. Index analysis
                /// learns nothing from such an argument anyway.
                res = &cloneDAGWithInversionPushDown(*node.children.front(), inverted_dag, inputs_mapping, context, need_inversion, boolean_context);

                /// `need_inversion` was already pushed into the child; avoid adding an extra `not()` wrapper
                /// Without this, we could add an extra `not()` here (double inversion), e.g. `NOT materialize(x = 0)` -> `not(notEquals(x, 0))`.
                handled_inversion = true;
            }
            else if (isTrivialCast(node, /* value_is_truth_tested */ boolean_context))
            {
                /// Remove trivial cast and keep its first argument.
                res = &cloneDAGWithInversionPushDown(*node.children.front(), inverted_dag, inputs_mapping, context, need_inversion, boolean_context);

                /// `need_inversion` was already pushed into the child; avoid adding an extra `not()` wrapper
                /// Without this, we could add an extra `not()` here (double inversion), e.g. `NOT CAST(x = 0, 'UInt8')` -> `not(notEquals(x, 0))`.
                handled_inversion = true;
            }
            else if (need_inversion && (name == "and" || name == "or"))
            {
                ActionsDAG::NodeRawConstPtrs children(node.children);

                for (auto & arg : children)
                    arg = &cloneDAGWithInversionPushDown(*arg, inverted_dag, inputs_mapping, context, need_inversion, boolean_context);

                FunctionOverloadResolverPtr function_builder;

                if (name == "and")
                    function_builder = FunctionFactory::instance().get("or", context);
                else if (name == "or")
                    function_builder = FunctionFactory::instance().get("and", context);

                chassert(function_builder);

                if (boolean_context && name == "or")
                    res = tryRemoveRepeatedConjunct(children);

                /// We match columns by name, so it is important to fill name correctly.
                /// So, use empty string to make it automatically.
                if (!res)
                    res = &inverted_dag.addFunction(function_builder, children, "");
                handled_inversion = true;
            }
            else if (const auto * rewritten = !need_inversion && boolean_context
                         ? tryRewriteBooleanCondition(node, name, inverted_dag, inputs_mapping, context)
                         : nullptr)
            {
                res = rewritten;
                handled_inversion = true;
            }
            else
            {
                ActionsDAG::NodeRawConstPtrs children(node.children);

                /// Children of `and`/`or` are still conditions (boolean context); arguments of any other
                /// function are values, where dropping an ifNull/coalesce wrapper is not value-preserving
                /// and must be left alone.
                const bool child_boolean_context = boolean_context && (name == "and" || name == "or");
                for (auto & arg : children)
                    arg = &cloneDAGWithInversionPushDown(*arg, inverted_dag, inputs_mapping, context, false, child_boolean_context);

                if (boolean_context && name == "and")
                {
                    if (const auto * nested = tryRemoveRepeatedConjunct(children))
                    {
                        res = nested;
                        break;
                    }
                }

                auto it = inverse_relations.find(name);
                /// Only an inversion needs another function; otherwise the relation is cloned below like any other function.
                if (need_inversion
                    && it != inverse_relations.end()
                    && canFoldToInverseRelation(name, children)
                    && !isFloatComparison(name, children))
                {
                    const auto & func_name = it->second;
                    auto function_builder = FunctionFactory::instance().get(func_name, context);
                    res = &inverted_dag.addFunction(function_builder, children, "");
                    /// `res` is a non-inverted condition over wrapper-free arguments; rewrite it so a later pass keeps the same RPN layout.
                    if (boolean_context)
                        res = rewriteClonedCondition(res, func_name, inverted_dag, inputs_mapping, context);
                    handled_inversion = true;
                }
                else
                {
                    /// Argument types could change slightly because of our transformations, e.g.
                    /// LowCardinality can be added because some subexpressions became constant
                    /// (in particular, sets). If that happens, re-run function overload resolver.
                    /// Otherwise don't re-run it because some functions may not be available
                    /// through FunctionFactory::get(), e.g. FunctionCapture.
                    bool types_changed = false;
                    for (size_t i = 0; i < children.size(); ++i)
                    {
                        if (!node.children[i]->result_type->equals(*children[i]->result_type))
                        {
                            types_changed = true;
                            break;
                        }
                    }

                    if (types_changed)
                    {
                        auto function_builder = FunctionFactory::instance().get(name, context);
                        res = &inverted_dag.addFunction(function_builder, children, "");
                    }
                    else
                    {
                        res = &inverted_dag.addFunction(node.function_base, children, "");
                    }

                    if (!need_inversion && boolean_context)
                        res = rewriteClonedCondition(res, name, inverted_dag, inputs_mapping, context);
                }
            }
            break;
        }
        case ActionsDAG::ActionType::PLACEHOLDER:
        {
            /// I guess it should work as INPUT.
            res = &inverted_dag.addPlaceholder(node.result_name, node.result_type);
            break;
        }
    }

    if (!handled_inversion && need_inversion)
        res = &inverted_dag.addFunction(FunctionFactory::instance().get("not", context), {res}, "");

    return *res;
}

static ActionsDAG cloneDAGWithInversionPushDown(const ActionsDAG::Node * predicate, const ContextPtr & context, bool boolean_context)
{
    ActionsDAG res;

    std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> inputs_mapping;

    predicate = &DB::cloneDAGWithInversionPushDown(*predicate, res, inputs_mapping, context, false, boolean_context);

    res.getOutputs() = {predicate};

    return res;
}

[[clang::no_destroy]] const std::unordered_map<String, KeyCondition::SpaceFillingCurveType> KeyCondition::space_filling_curve_name_to_type {
        {"mortonEncode", SpaceFillingCurveType::Morton},
        {"hilbertEncode", SpaceFillingCurveType::Hilbert}
};

static bool mayExistOnBloomFilter(const KeyCondition::BloomFilterData & condition_bloom_filter_data,
                           const KeyCondition::ColumnIndexToBloomFilter & column_index_to_column_bf)
{
    chassert(condition_bloom_filter_data.hashes_per_column.size() == condition_bloom_filter_data.key_columns.size());

    for (auto column_index = 0u; column_index < condition_bloom_filter_data.hashes_per_column.size(); column_index++)
    {
        // In case bloom filter is missing for parts of the data
        // (e.g. for some Parquet row groups: https://github.com/ClickHouse/ClickHouse/pull/62966#discussion_r1722361237).
        if (!column_index_to_column_bf.contains(condition_bloom_filter_data.key_columns[column_index]))
        {
            continue;
        }

        const auto & column_bf = column_index_to_column_bf.at(condition_bloom_filter_data.key_columns[column_index]);
        const auto & hashes = condition_bloom_filter_data.hashes_per_column[column_index];

        if (!column_bf->findAnyHash(*hashes))
        {
            return false;
        }
    }

    return true;
}

/** Calculate expressions, that depend only on constants.
  * For index to work when something like "WHERE Date = toDate(now())" is written.
  */
Block KeyCondition::getBlockWithConstants(
    const ASTPtr & query, const TreeRewriterResultPtr & syntax_analyzer_result, ContextPtr context)
{
    Block result
    {
            { DataTypeUInt8().createColumnConstWithDefaultValue(1), make_intrusive<DataTypeUInt8>(), "_dummy" }
    };

    if (syntax_analyzer_result)
    {
        auto actions = ExpressionAnalyzer(query, syntax_analyzer_result, context).getConstActionsDAG();
        for (const auto & action_node : actions.getOutputs())
        {
            if (action_node->column)
                result.insert(ColumnWithTypeAndName{action_node->column, action_node->result_type, action_node->result_name});
        }
    }

    return result;
}

/// The nodes of the key DAG by their names for index analysis. A node whose value depends on the names of its arguments
/// (see `getNamesDependingOnArgumentNames`) is left out: the same name does not give the same value.
/// Several nodes can have the same name, e.g. an alias and its argument. They compute the same value, and a key column is preferred.
static std::unordered_map<String, const ActionsDAG::Node *> getKeyNodesByIndexName(
    const ActionsDAG & key_dag, const KeyCondition::ColumnIndices & key_columns, const NameSet & excluded_names, const ContextPtr & context)
{
    std::unordered_map<String, const ActionsDAG::Node *> result;
    for (const auto & node : key_dag.getNodes())
    {
        if (excluded_names.contains(node.result_name))
            continue;

        auto [it, inserted] = result.emplace(getKeyNodeNameForIndexAnalysis(node, context), &node);
        if (!inserted && !key_columns.contains(it->second->result_name) && key_columns.contains(node.result_name))
            it->second = &node;
    }

    return result;
}

std::shared_ptr<KeyCondition::KeyStructure> KeyCondition::makeKeyStructure(const ExpressionActions & key_expr, const ColumnIndices & key_columns)
{
    auto result = std::make_shared<KeyStructure>();
    /// A partition key of the old format has `moduloLegacy` where the predicate has `modulo`, see `MergeTreePartition::adjustPartitionKey`.
    result->classes = std::make_unique<ActionsDAGStructuralClasses>(
        ActionsDAGStructuralClasses::Options{.function_substitutions = {{"modulo", "moduloLegacy"}}, .compare_function_state = false, .match_inputs_by_name = true});

    const auto & key_dag = key_expr.getActionsDAG();
    result->classes->addNodes(key_dag);
    /// The nodes of one class can have other `Nullable` and `LowCardinality` wrappers. A key subexpression is replaced by one
    /// input of the type of its first node (see `collectKeyWrappingDags`), so it has only the nodes of that type.
    for (const auto & node : key_dag.getNodes())
    {
        auto & nodes = result->key_nodes_by_class[*result->classes->tryGetClass(&node)];
        if (nodes.empty() || isSameType(*nodes.front()->result_type, *node.result_type))
            nodes.push_back(&node);
    }

    for (const auto * output : key_dag.getOutputs())
        if (key_columns.contains(output->result_name))
            result->key_column_by_class.try_emplace(*result->classes->tryGetClass(output), output->result_name);

    return result;
}

/// A filter names a column by its raw name and a key node by its expression, so a column
/// named `f(x)` and the key node computing `f(x)` look the same.
static NameSet getColumnsNamedLikeKeyExpressions(
    const ActionsDAGWithInversionPushDown & filter_dag, const std::unordered_map<String, const ActionsDAG::Node *> & key_nodes_by_index_name)
{
    if (!filter_dag.dag)
        return {};

    NameSet result;
    for (const auto * input : filter_dag.dag->getInputs())
    {
        auto it = key_nodes_by_index_name.find(input->result_name);
        if (it != key_nodes_by_index_name.end()
            && it->second->type != ActionsDAG::ActionType::INPUT && it->second->type != ActionsDAG::ActionType::COLUMN)
            result.insert(input->result_name);
    }

    return result;
}

String KeyCondition::findKeyName(const BuildInfo & info, const String & index_name)
{
    auto it = info.key_nodes_by_index_name.find(index_name);
    if (it == info.key_nodes_by_index_name.end())
        return {};
    return it->second->result_name;
}

static bool readsInputNamedIn(const ActionsDAG::Node & root, const NameSet & names)
{
    std::unordered_set<const ActionsDAG::Node *> visited;
    std::vector<const ActionsDAG::Node *> stack{&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (!visited.insert(node).second)
            continue;

        if (node->type == ActionsDAG::ActionType::INPUT && names.contains(node->result_name))
            return true;

        for (const auto * child : node->children)
            stack.push_back(child);
    }

    return false;
}

void KeyCondition::getAllSpaceFillingCurves(const BuildInfo & info)
{
    /// So far the only supported function is mortonEncode and hilbertEncode (Morton and Hilbert curves).

    for (const auto & action : info.key_expr->getActions())
    {
        if (action.node->type == ActionsDAG::ActionType::FUNCTION
            && action.node->children.size() >= 2
            && space_filling_curve_name_to_type.contains(action.node->function_base->getName()))
        {
            /// A curve is only usable here through its key column position, so a curve that is
            /// an intermediate value of the key expression rather than a key column is skipped.
            auto it = key_columns.find(action.node->result_name);
            if (it == key_columns.end())
                continue;

            SpaceFillingCurveDescription curve;
            curve.function_name = action.node->function_base->getName();
            curve.type = space_filling_curve_name_to_type.at(curve.function_name);
            curve.key_column_pos = it->second;
            for (const auto & child : action.node->children)
            {
                /// All arguments should be regular input columns.
                if (child->type == ActionsDAG::ActionType::INPUT)
                {
                    std::optional<size_t> structural_class;
                    if (info.key_structure)
                        structural_class = info.key_structure->classes->tryGetClass(child);
                    curve.arguments.push_back({child->result_name, child->result_type, structural_class});
                }
                else
                {
                    curve.arguments.clear();
                    break;
                }
            }

            /// So far we only support the case of two arguments, both `UInt8`, `UInt16` or `UInt32` coordinates.
            /// This rejects a range mask (`Tuple`) as the first argument, which makes the curve one-dimensional over
            /// the second argument, and `UInt64`, `Dynamic` and `Variant` arguments, whose values can exceed 32 bits.
            auto is_supported_coordinate = [](const DataTypePtr & type)
            {
                WhichDataType which(removeNullable(removeLowCardinality(type)));
                return which.isNativeUInt() && !which.isUInt64();
            };

            if (2 == curve.arguments.size()
                && is_supported_coordinate(curve.arguments[0].type)
                && is_supported_coordinate(curve.arguments[1].type))
                key_space_filling_curves.push_back(std::move(curve));
        }
    }
}

ActionsDAGWithInversionPushDown::ActionsDAGWithInversionPushDown(const ActionsDAG::Node * predicate_, const ContextPtr & context, bool boolean_context)
{
    if (!predicate_)
        return;

    /** When non-strictly monotonic functions are employed in functional index (e.g. ORDER BY toStartOfHour(dateTime)),
    * the use of NOT operator in predicate will result in the indexing algorithm leave out some data.
    * This is caused by rewriting in KeyCondition::tryParseAtomFromAST of relational operators to less strict
    * when parsing the AST into internal RPN representation.
    * To overcome the problem, before parsing the AST we transform it to its semantically equivalent form where all NOT's
    * are pushed down and applied (when possible) to leaf nodes.
    */
    dag = cloneDAGWithInversionPushDown(predicate_, context, boolean_context);

    predicate = dag->getOutputs()[0];
}


KeyCondition::KeyCondition(
    const ActionsDAGWithInversionPushDown & filter_dag,
    ContextPtr context,
    const Names & key_column_names_,
    const ExpressionActionsPtr & key_expr_,
    bool single_point_,
    bool skip_analysis_,
    bool require_ready_sets_,
    bool require_ready_sets_for_not_in_,
    bool preserve_direct_comparisons_)
    : num_key_columns(key_column_names_.size())
    , single_point(single_point_)
    , preserve_direct_comparisons(preserve_direct_comparisons_)
    , date_time_overflow_behavior_ignore(
          context->getSettingsRef()[Setting::date_time_overflow_behavior] == FormatSettings::DateTimeOverflowBehavior::Ignore)
    , validate_enum_literals_in_operators(context->getSettingsRef()[Setting::validate_enum_literals_in_operators])
    , multiple_key_columns_per_condition(context->getSettingsRef()[Setting::analyze_index_with_multiple_key_columns_per_condition])
{
    size_t key_index = 0;
    for (const auto & name : key_column_names_)
    {
        key_columns.try_emplace(name, key_index);
        ++key_index;
    }

    /// Skip any analysis. Toggled by the `use_primary_key` setting. This is useful for catching bugs
    /// in the index condition analysis logic. It is better to skip analysis in the constructor rather than in
    /// `checkInHyperrectangle` or elsewhere, because bugs during `extractAtomsFromTree` calls can lead to
    /// unexpected exceptions.
    /// This will lead to reading all granules with no primary key skipping.
    if (skip_analysis_)
    {
        has_filter = (filter_dag.predicate != nullptr);
        rpn.emplace_back(RPNElement::FUNCTION_UNKNOWN);
        return;
    }

    /// The same name of such a key expression does not give the same value, so no condition can use it.
    const NameSet names_depending_on_argument_names = getNamesDependingOnArgumentNames(key_expr_->getActionsDAG());
    for (const auto & name : names_depending_on_argument_names)
        key_columns.erase(name);

    const bool match_by_structure = context->getSettingsRef()[Setting::analyze_index_match_key_by_structure]
        || usesOtherImplicitTimeZone(key_expr_->getActionsDAG());
    /// The names are used only to match the filter by names (`findKeyName`). Building them is expensive: the name of each node is
    /// built again from its children, and a large constant is hashed again for each node above it.
    auto key_nodes_by_index_name = match_by_structure || !filter_dag.predicate
        ? std::unordered_map<String, const ActionsDAG::Node *>{}
        : getKeyNodesByIndexName(key_expr_->getActionsDAG(), key_columns, names_depending_on_argument_names, context);
    /// A filter column matches only a key column with its name when the nodes match by structure.
    /// It is computed before `key_nodes_by_index_name` is moved into `info`.
    auto columns_named_like_key_expressions
        = match_by_structure ? NameSet{} : getColumnsNamedLikeKeyExpressions(filter_dag, key_nodes_by_index_name);
    auto info = BuildInfo {
        .key_expr = key_expr_,
        .key_nodes_by_index_name = std::move(key_nodes_by_index_name),
        .key_structure = match_by_structure ? makeKeyStructure(*key_expr_, key_columns) : nullptr,
        .columns_named_like_key_expressions = std::move(columns_named_like_key_expressions),
        .require_ready_sets = require_ready_sets_,
        .require_ready_sets_for_not_in = require_ready_sets_for_not_in_};

    if (context->getSettingsRef()[Setting::analyze_index_with_space_filling_curves])
        getAllSpaceFillingCurves(info);

    if (!filter_dag.predicate)
    {
        has_filter = false;
        rpn.emplace_back(RPNElement::FUNCTION_UNKNOWN);
        return;
    }

    has_filter = true;

    RPNBuilder<RPNElement> builder(filter_dag.predicate, context, [&](const RPNBuilderTreeNode & node, RPNElement & out)
    {
        return extractAtomFromTree(node, info, out);
    });

    rpn = std::move(builder).extractRPN();

    for (size_t i = 0; i < rpn.size(); ++i)
        rpn[i].position_in_filter_rpn = i;

    findHyperrectanglesForArgumentsOfSpaceFillingCurves();

    size_t next_function_number = 0;
    for (auto & element : expandAtomGroups(rpn))
    {
        /// A set atom applies only the chains of its set index (see `tryPrepareSetAtom`).
        chassert(element.monotonic_functions_chain.empty() || !element.set_index);
        element.first_function_number = next_function_number;
        next_function_number += element.monotonic_functions_chain.size();
        if (element.set_index)
            for (const auto & mapping : element.set_index->getIndexesMapping())
                next_function_number += mapping.functions.size();
    }

    forEachAtomWithPolarity(rpn, [](RPNElement & element, bool positive) { element.under_not = !positive; });
}

KeyCondition::KeyCondition(
    const ActionsDAGWithInversionPushDown & filter_dag,
    ContextPtr context,
    const KeyDescription & key_description,
    bool single_point_,
    bool skip_analysis_)
    : KeyCondition(filter_dag, context, key_description.column_names, key_description.expression, single_point_, skip_analysis_)
{
    key_order = KeyOrder(key_description.reverse_flags);

    /// A NaN inside a `Tuple` orders above only the values that share its prefix, so it can sit strictly
    /// between two granule bounds that hold none, while every row comparison against it is false, and the
    /// bounds therefore cannot answer `can_be_false` for a range atom over such a key column. Only a range
    /// that reaches the top of the order can hold such a value: one bounded above by an ordinary value
    /// excludes it, because a row whose first differing position holds a NaN compares greater than the
    /// constant. `can_be_true` is left alone, so every pruning decision is unchanged.
    chassert(key_description.data_types.size() == num_key_columns);
    for (auto & element : expandAtomGroups(rpn))
    {
        if (element.function != RPNElement::FUNCTION_IN_RANGE || !element.range.right.isPositiveInfinity())
            continue;

        const auto key_type = removeLowCardinalityAndNullable(key_description.data_types[element.getKeyColumn()]);
        if (isTuple(key_type) && typeMayHideNaN(key_type))
            element.relaxed = true;
    }
}

KeyCondition::KeyCondition(
    ThisIsPrivate, ColumnIndices key_columns_, size_t num_key_columns_, bool single_point_,
    bool date_time_overflow_behavior_ignore_)
    : has_filter(true)
    , key_columns(std::move(key_columns_))
    , num_key_columns(num_key_columns_)
    , single_point(single_point_)
    , date_time_overflow_behavior_ignore(date_time_overflow_behavior_ignore_)
{}

bool KeyCondition::isRelaxed() const
{
    const auto is_relaxed_atom = [](const RPNElement & elem)
    {
        return elem.relaxed
            || elem.function == RPNElement::FUNCTION_UNKNOWN
            || ((elem.function == RPNElement::FUNCTION_IN_SET || elem.function == RPNElement::FUNCTION_NOT_IN_SET)
                && elem.set_index->size() > 1);
    };

    return std::any_of(rpn.begin(), rpn.end(), [&](const RPNElement & elem)
    {
        if (elem.function == RPNElement::FUNCTION_ATOM_GROUP)
            return std::all_of(elem.group_atoms.begin(), elem.group_atoms.end(), is_relaxed_atom);
        return is_relaxed_atom(elem);
    });
}

bool KeyCondition::typeMayHideNaN(const DataTypePtr & type)
{
    if (!type)
        return false;

    const auto unwrapped = removeLowCardinalityAndNullable(type);
    if (isFloat(unwrapped))
        return true;

    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(unwrapped.get()))
    {
        for (const auto & element : tuple->getElements())
            if (typeMayHideNaN(element))
                return true;
    }

    return false;
}

void KeyCondition::relaxAtomsOverNaNHidingColumns(const DataTypes & key_types)
{
    auto column_may_hide_nan = [&key_types](size_t key_column)
    {
        return key_column < key_types.size() && typeMayHideNaN(key_types[key_column]);
    };

    /// A packed `Tuple` key keeps the mapped set column as a `ColumnTuple`, so an element can carry the
    /// NaN nested rather than at the top level.
    auto set_column_contains_nan = [](const IColumn & column)
    {
        Field field;
        for (size_t i = 0, size = column.size(); i < size; ++i)
        {
            column.get(i, field);
            if (anyFieldSatisfies(field, isNaNField))
                return true;
        }
        return false;
    };

    for (auto & element : expandAtomGroups(rpn))
    {
        switch (element.function)
        {
            case RPNElement::FUNCTION_IN_RANGE:
            case RPNElement::FUNCTION_NOT_IN_RANGE:
            {
                if (element.key_columns.size() != 1 || !column_may_hide_nan(element.getKeyColumn()))
                    break;

                if (element.monotonic_functions_chain.empty())
                    element.relaxed = true;
                else
                    element.function = RPNElement::FUNCTION_UNKNOWN;
                break;
            }
            case RPNElement::FUNCTION_IN_SET:
            case RPNElement::FUNCTION_NOT_IN_SET:
            {
                if (std::none_of(element.key_columns.begin(), element.key_columns.end(), column_may_hide_nan))
                    break;

                /// Without a prepared set there is nothing to inspect: assume the worst rather than
                /// keep an unverified `can_be_true`.
                if (!element.set_index)
                {
                    element.function = RPNElement::FUNCTION_UNKNOWN;
                    break;
                }

                const auto & ordered_set = element.set_index->getOrderedSet();
                const auto & mapping = element.set_index->getIndexesMapping();

                bool relax = false;
                for (size_t i = 0; i < mapping.size(); ++i)
                {
                    if (!column_may_hide_nan(mapping[i].key_index))
                        continue;

                    /// `ordered_set[i]` belongs to `mapping[i]`: the constructor sorts `indexes_mapping`
                    /// and then indexes the set elements through it, so `tuple_index` is not a position here.
                    if (!mapping[i].functions.empty() || set_column_contains_nan(*ordered_set[i]))
                    {
                        element.function = RPNElement::FUNCTION_UNKNOWN;
                        relax = false;
                        break;
                    }
                    relax = true;
                }
                if (relax)
                    element.relaxed = true;
                break;
            }
            default:
                break;
        }
    }
}

bool KeyCondition::addCondition(const String & column, const Range & range)
{
    if (!key_columns.contains(column))
        return false;
    rpn.emplace_back(RPNElement::FUNCTION_IN_RANGE, std::vector<size_t>{key_columns[column]}, range);
    rpn.emplace_back(RPNElement::FUNCTION_AND);
    return true;
}

bool KeyCondition::hasUnknownAtoms() const
{
    return std::ranges::any_of(expandAtomGroups(rpn), [](const RPNElement & element)
    {
        return element.function == RPNElement::FUNCTION_UNKNOWN;
    });
}

KeyCondition KeyCondition::createWithUnknownAtomsAssumedTrue() const
{
    KeyCondition result = *this;
    forEachAtomWithPolarity(result.rpn, [](RPNElement & atom, bool positive)
    {
        if (atom.function == RPNElement::FUNCTION_UNKNOWN)
            atom = RPNElement(positive ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE);
    });
    return result;
}

bool KeyCondition::hasOnlyConjunctions() const
{
    return std::ranges::none_of(rpn, [](const RPNElement & element) { return element.function == RPNElement::FUNCTION_OR; });
}

namespace
{

/// Whether the scalar evaluator may report `false` for this leaf into the partial-disjunction bitset.
/// `FUNCTION_UNKNOWN` is reported as unknown and `ALWAYS_TRUE` reports the default, so neither is owned.
/// `ALWAYS_FALSE` is owned: an atom of the filter folded to a constant for this index (e.g. `a = 0.5`
/// with `a UInt8`) is still `FUNCTION_UNKNOWN` in the template RPN, so its reported `false` is what lets
/// the final merge prune the disjunction.
bool isOwnedLeaf(const KeyCondition::RPNElement & element)
{
    switch (element.function)
    {
        case KeyCondition::RPNElement::FUNCTION_UNKNOWN:
        case KeyCondition::RPNElement::ALWAYS_TRUE:
        case KeyCondition::RPNElement::FUNCTION_NOT:
        case KeyCondition::RPNElement::FUNCTION_AND:
        case KeyCondition::RPNElement::FUNCTION_OR:
            return false;
        default:
            /// An atom leaf (`FUNCTION_IN_RANGE`, `FUNCTION_IN_SET`, polygon, etc.) or `ALWAYS_FALSE`.
            return true;
    }
}

}

bool KeyCondition::everyOwnedLeafIsUnderConjunctionsOnly() const
{
    /// Walk the postfix RPN keeping, per pending subexpression, whether it contains a leaf owned by this condition.
    std::vector<bool> owns_leaf;
    owns_leaf.reserve(rpn.size());

    for (const auto & element : rpn)
    {
        switch (element.function)
        {
            case RPNElement::FUNCTION_NOT:
                /// `mergePartialResultsForDisjunctions` evaluates every `NOT` to `true`, so a `false` reported
                /// for a leaf below it could not exclude the mark.
                if (owns_leaf.empty() || owns_leaf.back())
                    return false;
                break;

            case RPNElement::FUNCTION_AND:
            {
                if (owns_leaf.size() < 2)
                    return false;
                const bool a = owns_leaf.back();
                owns_leaf.pop_back();
                const bool b = owns_leaf.back();
                owns_leaf.back() = a || b;
                break;
            }

            case RPNElement::FUNCTION_OR:
            {
                if (owns_leaf.size() < 2)
                    return false;
                const bool a = owns_leaf.back();
                owns_leaf.pop_back();
                const bool b = owns_leaf.back();
                if (a || b)
                    return false; /// A disjunction crosses an owned leaf.
                owns_leaf.back() = false;
                break;
            }

            default:
                owns_leaf.push_back(isOwnedLeaf(element));
                break;
        }
    }

    return owns_leaf.size() == 1;
}

void KeyCondition::reportOwnedLeavesAsFalse(const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const
{
    for (const auto & element : rpn)
        if (element.position_in_filter_rpn && isOwnedLeaf(element))
            update_partial_disjunction_result_fn(*element.position_in_filter_rpn, false, false);
}


DataTypePtr getArgumentTypeOfMonotonicFunction(const IFunctionBase & func);

static Field applyFunctionForField(
    const FunctionBasePtr & func,
    const DataTypePtr & arg_type,
    const Field & arg_value)
{
    ColumnsWithTypeAndName columns
    {
            { arg_type->createColumnConst(1, arg_value), arg_type, "x" },
        };

    auto col = func->execute(columns, func->getResultType(), 1, /* dry_run = */ false);
    return (*col)[0];
}

/// applyFunction will execute the function with one `field` or the column which `field` refers to.
///
/// Returns `std::nullopt` when an earlier call already failed to evaluate the same (function, column)
/// pair: the cache remembers the failure, so the caller can answer "unknown" for the range at once
/// instead of re-running the throwing expression over the whole column.
static std::optional<FieldRef> applyFunction(const FunctionBasePtr & func, size_t function_number, const DataTypePtr & current_type, const FieldRef & field)
{
    chassert(func != nullptr);
    /// Fallback for fields without block reference.
    if (field.isExplicit())
        return FieldRef(applyFunctionForField(func, current_type, field));

    /// We will cache the function result inside `field.columns`, because this function will call many times
    /// from many fields from same column. When the column is huge, for example there are thousands of marks, we need a cache.
    /// The cache key is `_[function_number]_[param_column_id]`. It is unique because the block serves one condition
    /// (and its copies), and the columns the caller put into the block are unnamed.
    char key_buf[2 * (1 + std::numeric_limits<size_t>::digits10 + 1)];
    char * key_end = key_buf;
    *key_end = '_';
    ++key_end;
    key_end = itoa(function_number, key_end);
    *key_end = '_';
    ++key_end;
    key_end = itoa(field.column_idx, key_end);
    const std::string_view result_name(key_buf, key_end - key_buf);
    const auto & columns = field.columns;
    size_t result_idx = columns->size();

    for (size_t i = 0; i < result_idx; ++i)
    {
        if ((*columns)[i].name == result_name)
            result_idx = i;
    }

    if (result_idx < columns->size())
    {
        /// The entry is a failure sentinel: a previous evaluation of this pair threw, and the cache is
        /// shared by every range of the part, so every later range asking about it gets the same
        /// "unknown" without paying for the whole-column execution and the exception again.
        if (!(*columns)[result_idx].column)
            return std::nullopt;
    }
    else
    {
        /// When cache is missed, we calculate the whole column where the field comes from. This will avoid repeated calculation.
        ColumnsWithTypeAndName args{(*columns)[field.column_idx]};
        /// Normalize the chain's input only: the incoming index column may still be `LowCardinality`
        /// while the chain was built against a stripped key type. Interior links need nothing, because
        /// each is built against the previous function's result type, which the cache below preserves.
        if (args[0].column && args[0].column->lowCardinality() && !getArgumentTypeOfMonotonicFunction(*func)->lowCardinality())
        {
            args[0].column = args[0].column->convertToFullColumnIfLowCardinality();
            args[0].type = removeLowCardinality(args[0].type);
        }
        /// Invariant: every function receives the argument type it was built for, so the cached result
        /// keeps this function's own result type and representation.
        ///
        /// Compute before publishing the cache entry. The function is evaluated on values the analysis
        /// substitutes, so it can fail for one of them - `intDiv(1, a - 1)` divides by zero at `a = 1`.
        /// A throw publishes a sentinel entry with a null column instead of the result, so that the
        /// lookup above short-circuits every later call for the same (function, column) pair. The
        /// caller decides which exceptions it may swallow; the ones it rethrows abort the query, and
        /// the sentinel they leave behind is never consulted.
        ColumnPtr result_column;
        try
        {
            result_column = func->execute(args, func->getResultType(), args.front().column->size(), /* dry_run = */ false);
        }
        catch (...)
        {
            field.columns->emplace_back(ColumnWithTypeAndName{nullptr, func->getResultType(), String(result_name)});
            throw;
        }
        field.columns->emplace_back(ColumnWithTypeAndName{result_column, func->getResultType(), String(result_name)});
    }

    return FieldRef(field.columns, field.row_idx, result_idx);
}

/// Whether `CAST` from `from_type` to `to_type` may pair the elements of two named tuples, at any depth, by name in
/// another order than by position, as a comparison pairs them: the converted constant of `Tuple(b String, a String)`
/// is no longer the value compared with a key `Tuple(a String, b String)`. A `Dynamic` or `Variant` may hold any
/// named tuple.
static bool castMayReorderTupleElements(const DataTypePtr & from_type, const DataTypePtr & to_type)
{
    const auto from = removeLowCardinalityAndNullable(from_type);
    const auto to = removeLowCardinalityAndNullable(to_type);
    if (from->equals(*to))
        return false;

    if (isDynamic(from) || isVariant(from))
        return anyInTypeTree(*to, [](const IDataType & type)
        {
            const auto * tuple = typeid_cast<const DataTypeTuple *>(&type);
            return tuple && tuple->hasExplicitNames();
        });

    const auto * from_array = typeid_cast<const DataTypeArray *>(from.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to.get());
    if (from_array && to_array)
        return castMayReorderTupleElements(from_array->getNestedType(), to_array->getNestedType());

    const auto * from_map = typeid_cast<const DataTypeMap *>(from.get());
    const auto * to_map = typeid_cast<const DataTypeMap *>(to.get());
    if (from_map && to_map)
        return castMayReorderTupleElements(from_map->getNestedType(), to_map->getNestedType());

    const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from.get());
    const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to.get());
    if (!from_tuple || !to_tuple)
        return false;

    if (from_tuple->hasExplicitNames() && to_tuple->hasExplicitNames() && from_tuple->getElementNames() != to_tuple->getElementNames())
        return true;

    const auto & from_elements = from_tuple->getElements();
    const auto & to_elements = to_tuple->getElements();
    if (from_elements.size() != to_elements.size())
        return true;

    for (size_t i = 0; i < from_elements.size(); ++i)
        if (castMayReorderTupleElements(from_elements[i], to_elements[i]))
            return true;
    return false;
}

/// Sequentially applies functions to the column, returns `true`
/// if all function arguments are compatible with functions
/// signatures, and none of the functions produce `NULL` output.
///
/// After functions chain execution, fills result column and its type.
static bool applyFunctionChainToColumn(
    const ColumnPtr & in_column,
    const DataTypePtr & in_data_type,
    const std::vector<FunctionBasePtr> & functions,
    ColumnPtr & out_column,
    DataTypePtr & out_data_type)
{
    auto result_column = in_column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    auto result_type = removeLowCardinality(in_data_type);

    /// In case function sequence is empty, return full non-LowCardinality column
    if (functions.empty())
    {
        out_column = result_column;
        out_data_type = result_type;
        return true;
    }

    /// If first function arguments are empty, cannot transform input column
    if (functions[0]->getArgumentTypes().empty())
    {
        return false;
    }

    /// And cast it to the argument type of the first function in the chain
    auto in_argument_type = removeLowCardinality(getArgumentTypeOfMonotonicFunction(*functions[0]));
    if (castMayReorderTupleElements(result_type, in_argument_type))
        return false;

    if (canBeSafelyCast(result_type, in_argument_type))
    {
        result_column = castColumnAccurate({result_column, result_type, ""}, in_argument_type);
        result_type = in_argument_type;
    }
    else if ((!in_argument_type->isNullable() && !in_argument_type->canBeInsideNullable())
             || !canBeAccurateCastOrNullTarget(in_argument_type))
    {
        /// We cannot apply castColumnAccurateOrNull() because it will throw exception
        return false;
    }
    /// If column cannot be cast accurate, casting with OrNull, and in case all
    /// values has been cast (no nulls), unpacking nested column from nullable.
    /// In case any further functions require Nullable input, they'll be able
    /// to cast it.
    else
    {
        result_column = castColumnAccurateOrNull({result_column, result_type, ""}, in_argument_type);
        /// `castColumnAccurateOrNull` is implemented on top of `FunctionCast` whose wrappers can
        /// return `ColumnConst` for a 1-row input — same hazard as the post-`func->execute` case
        /// below. Unwrap defensively so the `assert_cast<const ColumnNullable &>` always sees a
        /// plain `ColumnNullable`.
        result_column = result_column->convertToFullColumnIfConst();
        const auto & result_column_nullable = assert_cast<const ColumnNullable &>(*result_column);
        if (auto null_map_data = result_column_nullable.tryGetNullMapData())
        {
            for (char8_t i : *null_map_data)
            {
                if (i != 0)
                    return false;
            }
        }
        result_column = result_column_nullable.getNestedColumnPtr();
        result_type = removeNullable(in_argument_type);
    }

    for (const auto & func : functions)
    {
        if (func->getArgumentTypes().empty())
            return false;

        auto argument_type = removeLowCardinality(getArgumentTypeOfMonotonicFunction(*func));
        if (!canBeSafelyCast(result_type, argument_type))
            return false;

        result_column = castColumnAccurate({result_column, result_type, ""}, argument_type);
        auto func_result_type = func->getResultType();

        /// DateTime64/Date32 are signed and wider than Date, DateTime, and the narrow integer types,
        /// so converting values outside the target range wraps around (`Date`/`DateTime`) or throws
        /// a `DECIMAL_OVERFLOW` exception (integer targets, see `DecimalUtils::convertTo`).
        ///
        /// we check the constant BEFORE execution to catch obvious out-of-range inputs,
        /// and AFTER execution to catch boundary values where the next value would wrap
        /// (toDate returns day 65535 — the next day overflows to 0)
        auto result_type_inner = removeLowCardinality(removeNullable(func_result_type));
        auto arg_type_inner = removeLowCardinality(removeNullable(argument_type));
        if (isDateTime64(arg_type_inner) || isTime64(arg_type_inner))
        {
            Int64 value = 0;
            if (isDateTime64(arg_type_inner))
                value = (*result_column)[0].safeGet<DateTime64>().getValue();
            else
                value = (*result_column)[0].safeGet<Time64>().getValue();

            UInt32 scale = isDateTime64(arg_type_inner)
                ? assert_cast<const DataTypeDateTime64 &>(*arg_type_inner).getScale()
                : assert_cast<const DataTypeTime64 &>(*arg_type_inner).getScale();

            /// The whole number of seconds, truncated toward zero - the same value the conversion
            /// to an integer produces (see `DecimalUtils::getWholePart`).
            Int64 seconds = value / intExp10OfSize<Int64>(scale);

            WhichDataType which_result(*result_type_inner);
            if (which_result.isInt())
            {
                /// A signed target accommodates negative timestamps, but a narrow one throws
                /// a `DECIMAL_OVERFLOW` exception outside of its range.
                if (which_result.isInt8() && (seconds < std::numeric_limits<Int8>::min() || seconds > std::numeric_limits<Int8>::max()))
                    return false;
                if (which_result.isInt16() && (seconds < std::numeric_limits<Int16>::min() || seconds > std::numeric_limits<Int16>::max()))
                    return false;
                if (which_result.isInt32() && (seconds < std::numeric_limits<Int32>::min() || seconds > std::numeric_limits<Int32>::max()))
                    return false;
                /// Int64 and wider signed targets fit the whole number of seconds of any DateTime64/Time64.
            }
            else if (which_result.isUInt())
            {
                /// negative timestamps -> DECIMAL_OVERFLOW for an unsigned target.
                /// The conversion rejects a value by its whole part, not by the raw tick value
                /// (see `DecimalUtils::convertToImpl`), so a pre-epoch sub-second value such as
                /// `1969-12-31 23:59:59.500` is defined and converts to `0`.
                if (seconds < 0)
                    return false;
                if (which_result.isUInt8() && seconds > std::numeric_limits<UInt8>::max())
                    return false;
                if (which_result.isUInt16() && seconds > std::numeric_limits<UInt16>::max())
                    return false;
                if (which_result.isUInt32() && seconds > static_cast<Int64>(std::numeric_limits<UInt32>::max()))
                    return false;
                /// UInt64 and wider unsigned targets fit any non-negative number of seconds.
            }
            else
            {
                /// negative timestamps after cast -> large unsigned values
                if (value < 0)
                    return false;

                /// timestamps beyond the target range -> small values
                if (isDate(result_type_inner) && seconds >= static_cast<Int64>(DATE_LUT_MAX_DAY_NUM) * 86400)
                    return false;
                if (isDateTime(result_type_inner) && seconds >= DATE_LUT_MAX)
                    return false;
            }
        }
        else if (isDate32(arg_type_inner) && (isDate(result_type_inner) || isDateTime(result_type_inner) || isUInt32(result_type_inner)))
        {
            /// day numbers as Int32 -> Date only fits [0, 65535],
            /// DateTime only fits seconds up to DATE_LUT_MAX
            auto value = (*result_column)[0].safeGet<Int32>();
            if (value < 0)
                return false;
            if (isDate(result_type_inner) && value > DATE_LUT_MAX_DAY_NUM)
                return false;
            if (isDateTime(result_type_inner) && value * 86400LL >= DATE_LUT_MAX)
                return false;
            if (isUInt32(result_type_inner) && value * 86400LL > static_cast<Int64>(std::numeric_limits<UInt32>::max()))
                return false;
        }

        /// The function may have been built with LowCardinality argument types (from the key expression),
        /// but we stripped LowCardinality from the column at the top of this function.
        /// Functions like FunctionCast handle LowCardinality internally (useDefaultImplementationForLowCardinalityColumns = false)
        /// and their wrappers expect the column type to match the declared argument type.
        /// We must pass the original (non-stripped) argument type and re-wrap the column in LowCardinality if needed.
        auto original_argument_type = getArgumentTypeOfMonotonicFunction(*func);
        ColumnPtr exec_column = result_column;
        if (original_argument_type->lowCardinality() && !result_column->lowCardinality())
        {
            auto lc_col = original_argument_type->createColumn();
            assert_cast<ColumnLowCardinality &>(*lc_col).insertRangeFromFullColumn(*result_column, 0, result_column->size());
            exec_column = std::move(lc_col);
        }
        result_column = func->execute({{exec_column, original_argument_type, ""}}, func_result_type, exec_column->size(), /* dry_run = */ false);
        result_column = result_column->convertToFullColumnIfLowCardinality();
        /// `func->execute` may return `ColumnConst(ColumnNullable(...))` when the function collapses
        /// a 1-row input to a single constant value — e.g. `floor(NULL, x)` always yields NULL.
        /// `ColumnConst::isNullable` reports the wrapped column's nullability, so the
        /// `isNullable()` check below would succeed while `assert_cast<const ColumnNullable &>`
        /// fails on the outer `ColumnConst`. Strip the outer `Const` here to keep the column
        /// shape in sync with `result_type` and with the post-strip invariant established at the
        /// top of this function.
        result_column = result_column->convertToFullColumnIfConst();
        result_type = removeLowCardinality(func_result_type);

        // Transforming nullable columns to the nested ones, in case no nulls found.
        // This must be done before calling getUInt/get64 below.
        if (result_column->isNullable())
        {
            const auto & result_column_nullable = assert_cast<const ColumnNullable &>(*result_column);
            if (auto null_map_data = result_column_nullable.tryGetNullMapData())
            {
                for (char8_t i : *null_map_data)
                {
                    if (i != 0)
                        return false;
                }
            }
            result_column = result_column_nullable.getNestedColumnPtr();
            result_type = removeNullable(result_type);
        }

        /// the result itself sits at the type's max — next value wraps so any >= / <= condition on
        /// it would give wrong partition ranges -> this catches timezone edge cases that pre-execution check might miss
        if (isDate(result_type_inner))
        {
            if (result_column->getUInt(0) >= DATE_LUT_MAX_DAY_NUM)
                return false;
        }
        else if (isDateTime(result_type_inner))
        {
            if (result_column->get64(0) >= DATE_LUT_MAX)
                return false;
        }
    }
    out_column = result_column;
    out_data_type = result_type;

    return true;
}

bool KeyCondition::isFunctionReallyMonotonic(const IFunctionBase & func, const IDataType & arg_type) const
{
    if (date_time_overflow_behavior_ignore && func.getName() == "toDateTime")
    {
        const IDataType * type = &arg_type;
        if (const auto * lowcard_type = typeid_cast<const DataTypeLowCardinality *>(type))
            type = lowcard_type->getDictionaryType().get();
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type))
            type = nullable_type->getNestedType().get();

        /// toDateTime(date) may overflow, breaking monotonicity.
        if (isDateOrDate32(*type))
            return false;
    }

    return true;
}

/// Tuple comparisons and `has` match elements by position. A cast between two named tuples
/// matches by name, fills missing elements with defaults and ignores extra ones (see
/// `04056_tuple_inside_nullable_casting`). It preserves positions only if the names agree
/// in order. With an unnamed tuple on either side, the cast always matches by position.
static bool tupleCastIsPositional(const DataTypeTuple & source, const DataTypeTuple & target)
{
    return source.getElements().size() == target.getElements().size()
        && (!source.hasExplicitNames() || !target.hasExplicitNames() || source.getElementNames() == target.getElementNames());
}

/// Converts a text constant into a `DateTime` or `DateTime64` transform input with no explicit time zone.
/// Such a type stores its construction-time zone, while comparison parses text through its serialization
/// using the session's zone. Tuple elements are converted by position, as the comparison pairs them.
/// Other values keep their original columns: a `Dynamic` or `Variant` rebuilt from a `Field` loses its type.
static bool tryNormalizeTextConstantForZonelessDateTimeInput(
    const DataTypePtr & transform_input_type, ColumnWithTypeAndName & constant)
{
    const auto input_type = removeLowCardinalityAndNullable(transform_input_type);
    const auto constant_type = removeLowCardinalityAndNullable(constant.type);
    if (isStringOrFixedString(constant_type))
    {
        bool input_time_zone_is_implicit = false;
        if (const auto * date_time = typeid_cast<const DataTypeDateTime *>(input_type.get()))
            input_time_zone_is_implicit = !date_time->hasExplicitTimeZone();
        else if (const auto * date_time64 = typeid_cast<const DataTypeDateTime64 *>(input_type.get()))
            input_time_zone_is_implicit = !date_time64->hasExplicitTimeZone();

        if (!input_time_zone_is_implicit)
            return true;

        Field converted = tryConvertFieldToType((*constant.column)[0], *input_type);
        if (converted.isNull())
            return false;

        auto converted_column = input_type->createColumn();
        converted_column->insert(converted);
        constant.column = std::move(converted_column);
        constant.type = input_type;
        return true;
    }

    const auto * constant_tuple = typeid_cast<const DataTypeTuple *>(constant_type.get());
    const auto * input_tuple = typeid_cast<const DataTypeTuple *>(input_type.get());
    const auto nested_column = removeNullable(constant.column);
    const auto * column_tuple = typeid_cast<const ColumnTuple *>(nested_column.get());
    if (!constant_tuple || !input_tuple || !column_tuple || constant.column->isNullAt(0)
        || constant_tuple->getElements().size() != input_tuple->getElements().size())
        return true;

    Columns element_columns = column_tuple->getColumnsCopy();
    DataTypes element_types = constant_tuple->getElements();

    bool changed = false;
    for (size_t i = 0; i < element_types.size(); ++i)
    {
        ColumnWithTypeAndName element{element_columns[i], element_types[i], {}};
        if (!tryNormalizeTextConstantForZonelessDateTimeInput(input_tuple->getElements()[i], element))
            return false;
        changed |= element.type != element_types[i];
        element_columns[i] = std::move(element.column);
        element_types[i] = std::move(element.type);
    }

    if (!changed)
        return true;

    if (!tupleCastIsPositional(*constant_tuple, *input_tuple))
        return false;

    constant.column = ColumnTuple::create(element_columns);
    constant.type = constant_tuple->hasExplicitNames()
        ? make_intrusive<DataTypeTuple>(element_types, constant_tuple->getElementNames())
        : make_intrusive<DataTypeTuple>(element_types);
    return true;
}

/// Identifies a `FixedString` constant, including an active `Variant` or `Dynamic` member.
/// The column holds the constant's single data row, without a `ColumnConst` wrapper. A string `Field`
/// is non-NULL, so an erased constant must have an active member type. `ColumnDynamic::getTypeAt` also
/// resolves types stored in the shared variant. Other value types do not use padded string comparison.
static bool isFixedStringConstant(
    const Field & value, const IColumn & column, const DataTypePtr & type)
{
    if (value.getType() != Field::Types::String)
        return false;

    DataTypePtr value_type = type;
    if (isDynamic(type))
    {
        value_type = assert_cast<const ColumnDynamic &>(column).getTypeAt(0);
        chassert(value_type);
    }
    else if (isVariant(type))
    {
        const auto & variant_column = assert_cast<const ColumnVariant &>(column);
        const auto & variant_type = assert_cast<const DataTypeVariant &>(*type);
        const auto discriminator = variant_column.globalDiscriminatorAt(0);
        chassert(discriminator < variant_type.getVariants().size());
        value_type = variant_type.getVariant(discriminator);
    }

    value_type = removeLowCardinalityAndNullable(value_type);
    if (const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(value_type.get()))
    {
        chassert(value.safeGet<String>().size() == fixed_string_type->getN());
        return true;
    }

    return false;
}

/// Whether casting a key of `from_type` to `to_type` changes how it compares with a constant of `to_type`.
/// A `Dynamic` value keeps its type, and values of different types inside a `Tuple`, `Array` or `Map` compare by
/// the type rather than by the value, unlike the original key: `([1], 1) = CAST(([1::Int64], 1) AS Dynamic)` is true.
/// A tuple comparison compares a `FixedString` element zero-padded with a `String` one, but the cast to `String`
/// drops the trailing zero bytes: `(toFixedString('ab', 4), 1) = ('ab\0', 1)` is true. It compares an `Enum` element
/// with a `String` one by the value of the element, but the cast to `String` orders the names. An `Array` or a `Map`
/// is compared after a cast to the common type, as the key.
static bool castChangesKeyComparison(const DataTypePtr & from_type, const DataTypePtr & to_type)
{
    const auto from = removeLowCardinalityAndNullable(from_type);
    const auto to = removeLowCardinalityAndNullable(to_type);
    if (from->equals(*to))
        return false;

    if ((isTuple(from) || isArray(from) || isMap(from)) && anyInTypeTree(*to, [](const IDataType & type) { return isDynamic(type); }))
        return true;

    const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from.get());
    const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to.get());
    if (!from_tuple || !to_tuple)
        return false;

    /// The least supertype of tuples is built position by position, as a comparison pairs them.
    const auto & from_elements = from_tuple->getElements();
    const auto & to_elements = to_tuple->getElements();
    if (from_elements.size() != to_elements.size())
        return true;

    for (size_t i = 0; i < from_elements.size(); ++i)
    {
        const auto from_element = removeLowCardinalityAndNullable(from_elements[i]);
        const auto to_element = removeLowCardinalityAndNullable(to_elements[i]);
        if ((isFixedString(from_element) && !isFixedString(to_element)) || (isEnum(from_element) && !isEnum(to_element))
            || castChangesKeyComparison(from_element, to_element))
            return true;
    }
    return false;
}

/// A `FixedString(N)` constant is stored as a `String` `Field` of exactly N bytes, right-padded with
/// '\0', and is compared zero-padded, so it can match a whole family of values rather than a single
/// one: `toFixedString('abc', 257) = p` is true for a `String` `p` equal
/// to `'abc'`, `'abc\0'`, `'abc\0\0'`, ...
///
/// Pushing such a constant through a key expression first converts it into the expression input
/// type, and a `String` (or narrower `FixedString`) input drops the padding: the transformed
/// constant then stands for one member of the family only, so the resulting atom prunes granules
/// holding the other members. That is a different match set rather than a superset, so the `relaxed`
/// flag cannot repair it and the candidate has to be dropped. An input `FixedString` at least as
/// wide as the constant keeps the padded bytes, so the transform stays sound there.
/// Even a constant that fills its declared width can match longer `String` values ending in zero
/// bytes. The same holds for an `Enum` input, whose names are compared zero-padded. `Variant` and `Dynamic` retain the comparison semantics of their active member type.
static bool fixedStringConstantLosesPadding(
    const Field & value, bool is_fixed_string, const DataTypePtr & key_expression_input_type)
{
    if (!is_fixed_string)
        return false;

    const auto & constant_bytes = value.safeGet<String>();
    const auto input_type = removeLowCardinalityAndNullable(key_expression_input_type);

    /// An `Enum` is compared with a `FixedString` by its name zero-padded, so the constant can match several
    /// enum values (`'a'` and `'a\0'`), while its conversion to the `Enum` gives one of them.
    if (isEnum(input_type))
        return true;

    /// Even without stored padding, a string input can match additional trailing zero bytes.
    if (!isStringOrFixedString(input_type) && (constant_bytes.empty() || constant_bytes.back() != '\0'))
        return false;

    const auto * fixed_string_input_type = typeid_cast<const DataTypeFixedString *>(input_type.get());
    return !fixed_string_input_type || fixed_string_input_type->getN() < constant_bytes.size();
}

/// Whether `name` is exactly the name of an element of the `Enum` type `type`, not a number.
static bool isEnumElementName(const IDataType & type, std::string_view name)
{
    auto has_name = [&]<typename T>(const DataTypeEnum<T> * enum_type)
    {
        return enum_type && std::ranges::any_of(enum_type->getValues(), [&](const auto & element) { return element.first == name; });
    };
    return has_name(typeid_cast<const DataTypeEnum8 *>(&type)) || has_name(typeid_cast<const DataTypeEnum16 *>(&type));
}

/// An `Enum` constant is compared with a `FixedString` by its name, with the trailing zero bytes of the `FixedString`
/// removed, while its conversion to a `FixedString` pads the name. The padded value agrees with the comparison unless the
/// name ends with a zero byte itself: `k != CAST('a\0' AS Enum8('a\0' = 1))` is true for the key `'a\0'` of
/// `FixedString(2)`, to which the constant is converted.
static bool enumConstantNameLosesZeroBytes(const Field & value, const DataTypePtr & value_type, const DataTypePtr & key_expression_input_type)
{
    const auto enum_type = removeLowCardinalityAndNullable(value_type);
    if (!isEnum(enum_type) || !isFixedString(removeLowCardinalityAndNullable(key_expression_input_type)))
        return false;

    Field name = tryConvertFieldToType(value, DataTypeString(), enum_type.get(), {});
    return name.isNull() || (!name.safeGet<String>().empty() && name.safeGet<String>().back() == '\0');
}

/// Whether a value of `type` (without `Nullable` and `LowCardinality`) can have a `FixedString` nested in a composite
/// type. `Dynamic` and `JSON` do not show the types of their values, so `CAST(tuple(toFixedString('a', 2)) AS Dynamic)`
/// and `tuple(CAST(toFixedString('a', 2) AS Dynamic))` are such values as well. A top-level `Dynamic` holding a scalar,
/// known from `value` if it is given, is handled by the callers like a top-level `FixedString` (see `isFixedStringConstant`).
static bool valueMayHaveNestedFixedString(const DataTypePtr & type, const Field * value)
{
    if (isFixedString(type))
        return false;

    if (isDynamic(type) && value && value->getType() != Field::Types::Array && value->getType() != Field::Types::Tuple
        && value->getType() != Field::Types::Map && value->getType() != Field::Types::Object)
        return false;

    return anyInTypeTree(*type, [](const IDataType & t) { return isFixedString(t) || isDynamic(t) || isObject(t); });
}

/// Whether a conversion of a value of `from` to `to` (without `Nullable` and `LowCardinality` at every level) changes an
/// aligned pair of leaves for which `leaf_changes(from_leaf, to_leaf, nested)` is true. Tuples that the cast matches by
/// position (see `tupleCastIsPositional`), arrays and maps are compared element by element, so that a `FixedString` element that stays the same does not make an
/// unrelated element that is only widened (e.g. `UInt8` to `UInt64` in `Tuple(FixedString(2), UInt64)`) count as a change
/// of the string bytes. A pair of different types that are not aligned this way is a leaf. `nested` is true for a leaf
/// inside a composite type.
template <typename LeafChanges>
static bool conversionChangesAlignedLeaves(const DataTypePtr & from, const DataTypePtr & to, bool nested, LeafChanges && leaf_changes)
{
    const auto from_not_null = removeNullable(recursiveRemoveLowCardinality(from));
    const auto to_not_null = removeNullable(recursiveRemoveLowCardinality(to));
    if (from_not_null->equals(*to_not_null))
        return false;

    const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from_not_null.get());
    const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to_not_null.get());
    if (from_tuple && to_tuple && tupleCastIsPositional(*from_tuple, *to_tuple))
    {
        for (size_t i = 0; i < from_tuple->getElements().size(); ++i)
            if (conversionChangesAlignedLeaves(from_tuple->getElement(i), to_tuple->getElement(i), true, leaf_changes))
                return true;
        return false;
    }

    const auto * from_array = typeid_cast<const DataTypeArray *>(from_not_null.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to_not_null.get());
    if (from_array && to_array)
        return conversionChangesAlignedLeaves(from_array->getNestedType(), to_array->getNestedType(), true, leaf_changes);

    const auto * from_map = typeid_cast<const DataTypeMap *>(from_not_null.get());
    const auto * to_map = typeid_cast<const DataTypeMap *>(to_not_null.get());
    if (from_map && to_map)
        return conversionChangesAlignedLeaves(from_map->getKeyType(), to_map->getKeyType(), true, leaf_changes)
            || conversionChangesAlignedLeaves(from_map->getValueType(), to_map->getValueType(), true, leaf_changes);

    return leaf_changes(from_not_null, to_not_null, nested);
}

/// A `FixedString` inside a composite type, such as `Array(FixedString(N))`, is compared with a `String` element of the
/// other side zero-padded (`[toFixedString('a', 2)] = ['a']`), but the conversion of a value to another type keeps its
/// padding (unless `cast_fixed_string_to_string_strip_trailing_zeros`). So a constant or a set element of such a type
/// converted to the input type of a key expression names other key values than the ones that match it. A top-level
/// `FixedString` is handled by the callers (see `fixedStringConstantLosesPadding`).
/// The padding matters only where the other side can hold a string: a `FixedString` converted to a number is parsed
/// both by the conversion and by the comparison, so `(toFixedString('123', 3), 5)` over `Tuple(UInt64, UInt64)` is safe.
/// `Dynamic` and `JSON` can hold a string without showing it in the type. An `Enum` is compared with a `FixedString` by
/// its name, with the trailing zero bytes of the `FixedString` removed, while the conversion of a `FixedString` to an
/// `Enum` keeps them, and the conversion of an `Enum` to a `FixedString` pads the name: `tuple(toFixedString('a', 2))`
/// equals `tuple('a')` of `Tuple(Enum8('a' = 1, 'a\0' = 2))`, but is converted to `tuple('a\0')`.
/// Only the aligned elements that differ are checked (see `conversionChangesAlignedLeaves`): inside a composite type, a
/// `FixedString` leaf counts as nested itself.
static bool nestedFixedStringConversionChangesValues(const DataTypePtr & value_type, const DataTypePtr & input_type, const Field * value)
{
    auto can_hold_string = [](const DataTypePtr & type)
    {
        return anyInTypeTree(
            *type, [](const IDataType & t) { return isStringOrFixedString(t) || isEnum(t) || isDynamic(t) || isObject(t); });
    };

    return conversionChangesAlignedLeaves(value_type, input_type, /*nested=*/ false,
        [&](const DataTypePtr & value_leaf, const DataTypePtr & input_leaf, bool nested)
        {
            const bool value_may_have_fixed_string = nested
                ? anyInTypeTree(*value_leaf, [](const IDataType & t) { return isFixedString(t) || isDynamic(t) || isObject(t); })
                : valueMayHaveNestedFixedString(value_leaf, value);
            const bool input_has_fixed_string = anyInTypeTree(*input_leaf, [](const IDataType & t) { return isFixedString(t); })
                && (nested || !isFixedString(input_leaf));
            return (value_may_have_fixed_string && can_hold_string(input_leaf))
                || (input_has_fixed_string && can_hold_string(value_leaf));
        });
}

static ColumnPtr tryCastColumnAccurateOrNull(const ColumnWithTypeAndName & column, const DataTypePtr & target_type);

/// The values one step below and one step above each value of a `Decimal32` or `Decimal64` column, or nothing if a value is
/// the smallest or the largest one of the storage type.
template <typename T>
static std::optional<std::pair<ColumnPtr, ColumnPtr>> neighbouringDecimalValues(const IColumn & column)
{
    using NativeType = typename T::NativeType;
    const auto & values = assert_cast<const ColumnDecimal<T> &>(column).getData();
    const UInt32 scale = assert_cast<const ColumnDecimal<T> &>(column).getScale();
    auto below = ColumnDecimal<T>::create(values.size(), scale);
    auto above = ColumnDecimal<T>::create(values.size(), scale);
    for (size_t i = 0; i < values.size(); ++i)
    {
        const NativeType value = values[i].value;
        if (value == std::numeric_limits<NativeType>::min() || value == std::numeric_limits<NativeType>::max())
            return {};
        below->getData()[i] = T(value - 1);
        above->getData()[i] = T(value + 1);
    }
    return std::pair<ColumnPtr, ColumnPtr>{std::move(below), std::move(above)};
}

/// Whether the converted cast values have the bits of the floats they were cast from, and the converted neighbours of each
/// cast value have other bits, all as `Float`. The bits are compared (`bitEquals`) to stay conservative: the cast of `-0.0`
/// is `0`, which converts back to `0.0`, so a set holding `-0.0` is not used by the index, although a `Set` matches `-0.0`
/// with `0.0`. A comparison sees no other difference: a cast value never converts to `-0.0` or a NaN.
template <typename Float>
static bool castValuesAreTheOnlyMatches(const IColumn & floats, const IColumn & cast_values, const IColumn & below, const IColumn & above)
{
    const auto & float_data = assert_cast<const ColumnVector<Float> &>(floats).getData();
    const auto & cast_data = assert_cast<const ColumnVector<Float> &>(cast_values).getData();
    const auto & below_data = assert_cast<const ColumnVector<Float> &>(below).getData();
    const auto & above_data = assert_cast<const ColumnVector<Float> &>(above).getData();
    for (size_t i = 0; i < float_data.size(); ++i)
        if (!bitEquals(cast_data[i], float_data[i]) || bitEquals(below_data[i], float_data[i]) || bitEquals(above_data[i], float_data[i]))
            return false;
    return true;
}

/// A float and a `Decimal`, `DateTime64` or `Time64` value are compared as `Float64` (see `FunctionsComparison.h`), and `IN`
/// converts such a value to the type of the set elements (see `Set::execute`). Many values of such a type can convert to the
/// same float, and the cast of a float to such a type can be inexact: `toFloat32(1)` becomes `0.99999998430674944` in
/// `Decimal(38, 18)`, and `0.29` becomes `0.28` in `Decimal(9, 2)`. Casting the float to such a key expression input then
/// names a key point that misses matching values.
///
/// Over a `Decimal32` or `Decimal64` input, the cast is exact if the cast value converts back to the float in
/// `comparison_type`, bit for bit, and both of its neighbours in the storage type, one step below and one step above it,
/// convert to other floats. The conversion (`DecimalUtils::convertTo`) rounds the stored integer to `Float64` in one step,
/// divides it by a power of 10 and rounds the quotient to `comparison_type`, so it never decreases as the value grows: every
/// smaller value converts to at most the float of the lower neighbour, which is smaller than the float, and every greater
/// value to at least the float of the upper neighbour, which is greater. The cast value is then the only value that equals
/// the float, and it compares with the others as the float does. The precision of the type does not bound the stored values:
/// `INSERT SELECT toDecimal64(x, 0)` stores 16 digits in a `Decimal(15, 0)` column. So `d = 20.00` still uses the index over
/// `d Decimal(10, 2)`, but `d IN (SELECT toFloat32(1000000))` does not, because `999999.99` is the same `Float32`.
///
/// A wider `Decimal` converts its integer to `Float64` in several rounding steps, so any float is reported for it, and so is
/// any other float, also a `BFloat16` or one inside a `Dynamic` value: `Float32` is stored as `Float64` in a `Field` as well.
bool floatValuesMissKeyValues(
    ColumnPtr column, DataTypePtr type, const DataTypePtr & key_expression_input_type, const DataTypePtr & comparison_type)
{
    if (!anyInTypeTree(*key_expression_input_type, [](const IDataType & input_type) { return isColumnedAsDecimal(input_type); }))
        return false;

    /// Only a float, or a `Dynamic`, `Variant` or `JSON` value, can be a float, so the values of another type are not looked
    /// at: index analysis would read a large `IN` set of `DateTime64` values over a `DateTime64` key value by value.
    if (!anyInTypeTree(*type, [](const IDataType & node) { return isFloat(node) || isDynamic(node) || isVariant(node) || isObject(node); }))
        return false;

    column = column->convertToFullColumnIfConst()->convertToFullColumnIfLowCardinality();
    type = removeLowCardinality(type);
    /// A NULL value holds the default value of the nested column, which converts exactly.
    if (const auto * nullable_column = typeid_cast<const ColumnNullable *>(column.get()))
    {
        column = nullable_column->getNestedColumnPtr();
        type = removeNullable(type);
    }

    const DataTypePtr decimal_type = removeLowCardinalityAndNullable(key_expression_input_type);
    const WhichDataType decimal_which(*decimal_type);
    if (!WhichDataType(*type).isNativeFloat() || !WhichDataType(*comparison_type).isNativeFloat()
        || !(decimal_which.isDecimal32() || decimal_which.isDecimal64()))
    {
        for (size_t i = 0, size = column->size(); i < size; ++i)
            if (anyFieldSatisfies((*column)[i], [](const Field & field) { return field.getType() == Field::Types::Float64; }))
                return true;
        return false;
    }

    /// The same cast as the key analysis applies.
    const ColumnPtr cast_column = tryCastColumnAccurateOrNull({column, type, ""}, decimal_type);
    if (!cast_column)
        return true;

    const ColumnPtr full_cast_column = cast_column->convertToFullColumnIfConst();
    const auto & cast_nullable_column = assert_cast<const ColumnNullable &>(*full_cast_column);
    for (size_t i = 0, size = column->size(); i < size; ++i)
        if (cast_nullable_column.isNullAt(i))
            return true;

    const ColumnPtr & cast_values = cast_nullable_column.getNestedColumnPtr();
    const auto neighbours = decimal_which.isDecimal32() ? neighbouringDecimalValues<Decimal32>(*cast_values)
                                                        : neighbouringDecimalValues<Decimal64>(*cast_values);
    if (!neighbours)
        return true;

    /// The same conversions as the comparison.
    const ColumnPtr compared_floats = castColumn({column, type, ""}, comparison_type);
    const ColumnPtr converted_cast_values = castColumn({cast_values, decimal_type, ""}, comparison_type);
    const ColumnPtr converted_below = castColumn({neighbours->first, decimal_type, ""}, comparison_type);
    const ColumnPtr converted_above = castColumn({neighbours->second, decimal_type, ""}, comparison_type);
    if (WhichDataType(*comparison_type).isFloat32())
        return !castValuesAreTheOnlyMatches<Float32>(*compared_floats, *converted_cast_values, *converted_below, *converted_above);
    return !castValuesAreTheOnlyMatches<Float64>(*compared_floats, *converted_cast_values, *converted_below, *converted_above);
}

/// Over a type of consecutive integers (the integers, `Date`, `Date32` and `DateTime`), the strict
/// comparison `x < c` matches the same rows as `x <= c - 1`, and `x > c` the same as `x >= c + 1`. This
/// replaces the constant `c` of such a comparison with that inclusive bound, where `x` has the type
/// `transform_input_type`. An atom built from a transformed constant is relaxed and compares non-strictly,
/// so only the inclusive bound leaves out a key bucket that `c` starts, for `x < c`, or ends, for `x > c`:
/// for `ts < '2026-01-11 00:00:00'`, the bound `'2026-01-10 23:59:59'` gives `toDate(ts) <= '2026-01-10'`,
/// while `c` gives `toDate(ts) <= '2026-01-11'` and keeps a whole day without matches.
///
/// The bound is exact only for a constant that is a value of the type of `x`. The comparison converts a
/// text constant to that type with `convertFieldToType`, so the converted text is the value it compares
/// against. Any other constant must convert without loss: `d < toDateTime('2026-01-11 12:00:00')` holds
/// for the `Date` `d = '2026-01-11'`, which the bound next to the truncated `'2026-01-11'` would exclude.
/// A constant without a neighbour in the type, as in `x < 0` for an unsigned `x`, stays unchanged.
static void makeStrictBoundInclusive(
    const std::string & func_name, const DataTypePtr & transform_input_type, ColumnWithTypeAndName & constant)
{
    const bool is_upper_bound = func_name == "less";
    if (!is_upper_bound && func_name != "greater")
        return;

    const auto input_type = removeLowCardinalityAndNullable(transform_input_type);
    if (!isNativeInteger(input_type) && !isDateOrDate32(input_type) && !isDateTime(input_type))
        return;

    const Field value = (*constant.column)[0];
    const auto constant_type = removeLowCardinalityAndNullable(constant.type);
    const Field converted = tryConvertFieldToType(value, *input_type, constant_type.get());
    if (converted.isNull())
        return;

    if (!isStringOrFixedString(constant_type)
        && !accurateEquals(tryConvertFieldToType(converted, *constant_type, input_type.get()), value))
        return;

    /// `Range` closes an open integer bound on its neighbour, where the `Field` type has one.
    const Range range = is_upper_bound
        ? Range::createRightBounded(converted, /*right_included*/ false)
        : Range::createLeftBounded(converted, /*left_included*/ false);
    if (!(is_upper_bound ? range.right_included : range.left_included))
        return;

    /// The bound must be a value of the input type. A column of the type stores exactly such a value and
    /// truncates any other, such as the neighbour of the smallest or the largest value of a narrow type.
    const Field & bound = is_upper_bound ? range.right : range.left;
    auto bound_column = input_type->createColumnConst(1, bound);
    if (!accurateEquals((*bound_column)[0], bound))
        return;

    constant.column = std::move(bound_column);
    constant.type = input_type;
}

std::optional<KeyCondition::KeySubexpression>
KeyCondition::findKeySubexpression(const RPNBuilderTreeNode & node, const BuildInfo & info, bool allow_modulo_legacy)
{
    /// A partition key stored with `moduloLegacy` can match a predicate written with `modulo`.
    /// Deterministic transforms look up that spelling as well. Monotonic constant transforms
    /// do not use this substitution; a surrounding monotonic function of `modulo` is rarely useful
    /// for such a match. For negative values, the substitution can filter more partitions than needed.
    if (!info.key_structure)
    {
        String expr_name = findKeyName(info, node.getColumnName());
        if (!expr_name.empty())
            return KeySubexpression{.name = std::move(expr_name), .nodes = {}};

        if (!allow_modulo_legacy)
            return {};

        expr_name = findKeyName(info, node.getColumnNameWithModuloLegacy());
        if (!expr_name.empty())
            return KeySubexpression{.name = std::move(expr_name), .nodes = {}};

        return {};
    }

    auto & key_structure = *info.key_structure;
    auto find_key_nodes = [&](std::optional<size_t> node_class) -> std::optional<KeySubexpression>
    {
        if (!node_class)
            return {};

        auto it = key_structure.key_nodes_by_class.find(*node_class);
        if (it == key_structure.key_nodes_by_class.end())
            return {};

        return KeySubexpression{.name = it->second.front()->result_name, .nodes = it->second};
    };

    const auto * dag_node = node.getDAGNode();
    if (auto result = find_key_nodes(key_structure.classes->addSubtree(dag_node)))
        return result;

    if (!allow_modulo_legacy)
        return {};

    return find_key_nodes(key_structure.classes->tryGetSubstituteClass(dag_node));
}

String KeyCondition::findKeyColumnName(const RPNBuilderTreeNode & node, const BuildInfo & info) const
{
    if (!info.key_structure)
    {
        String name = findKeyName(info, node.getColumnName());
        return key_columns.contains(name) ? name : String{};
    }

    auto & key_structure = *info.key_structure;
    auto it = key_structure.key_column_by_class.find(key_structure.classes->addSubtree(node.getDAGNode()));
    return it == key_structure.key_column_by_class.end() ? String{} : it->second;
}

std::vector<KeyCondition::TransformedConstant> KeyCondition::transformConstantByMonotonicKeyFunctions(
    const RPNBuilderTreeNode & node,
    const BuildInfo & info,
    const std::string & func_name,
    const ColumnWithTypeAndName & constant,
    std::function<bool(const IFunctionBase &, const IDataType &)> allow_key_function) const
{
    /// Unlike the deterministic transforms, this does not try the `moduloLegacy`
    /// replacement: the case `f(modulo(...))` for totally monotonic `f` is considered
    /// to be rare.
    auto key_subexpression = findKeySubexpression(node, info, /*allow_modulo_legacy=*/ false);
    if (!key_subexpression)
        return {};

    /// With the multiple-key-columns analysis disabled, only the first key-wrapping chain is even
    /// collected; if pushing the constant through it fails, no candidate is produced.
    const bool first_match_only = !multiple_key_columns_per_condition;

    auto chains = collectKeyWrappingChains(
        node.getContext(), *key_subexpression, info, first_match_only, std::move(allow_key_function));

    if (chains.empty())
        return {};

    std::vector<TransformedConstant> result;
    result.reserve(chains.size());

    const Field value = (*constant.column)[0];
    const bool is_fixed_string = isFixedStringConstant(value, *constant.column, constant.type);

    for (const auto & chain : chains)
    {
        auto normalized_constant = constant;
        if (!chain.functions_chain.empty())
        {
            /// The chain casts the constant to the argument type of its first function.
            const auto transform_input_type = getArgumentTypeOfMonotonicFunction(*chain.functions_chain.front());
            if (fixedStringConstantLosesPadding(value, is_fixed_string, transform_input_type)
                || enumConstantNameLosesZeroBytes(value, constant.type, transform_input_type)
                || nestedFixedStringConversionChangesValues(constant.type, transform_input_type, &value)
                || floatValuesMissKeyValues(constant.column, constant.type, transform_input_type, make_intrusive<DataTypeFloat64>())
                || !tryNormalizeTextConstantForZonelessDateTimeInput(transform_input_type, normalized_constant))
                continue;
            makeStrictBoundInclusive(func_name, transform_input_type, normalized_constant);
        }

        ColumnPtr transformed_const_column;
        DataTypePtr transformed_const_type;
        if (!applyFunctionChainToColumn(
                normalized_constant.column, normalized_constant.type, chain.functions_chain,
                transformed_const_column, transformed_const_type))
            continue;

        Field transformed_value = (*transformed_const_column)[0];
        const bool transformed_is_fixed_string
            = isFixedStringConstant(transformed_value, *transformed_const_column, transformed_const_type);
        result.push_back(
            TransformedConstant{
                .key_column_num = chain.key_column_num,
                .key_column_type = chain.key_column_type,
                .value = std::move(transformed_value),
                .type = transformed_const_type,
                .is_fixed_string = transformed_is_fixed_string,
                .requires_relaxed_atom = true,
                .reverse_comparison = !chain.chain_is_positive});
    }

    return result;
}

/// Whether `type` holds a `Dynamic`, a `Variant` or a `JSON` anywhere, i.e. whether a value of it carries
/// a type of its own that hashing and comparison look at before the value. `hasDynamicSubcolumns` is not
/// the question: a `Map` answers it to expose its `key_*` subcolumns, but its values carry no type of
/// their own and are hashed and compared as the nested `Array`.
static bool typeHasValueCarriers(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & node) { return isDynamic(node) || isVariant(node) || isObject(node); });
}

/// Returns deterministic sub-DAGs that can be extracted to compute key columns
/// from a single key subexpression (`key_subexpression`), without depending on any other inputs.
/// This is used to "push" a constant/IN-set through deterministic key functions so that index
/// analysis can be done in key space.
/// For example, for `ORDER BY cityHash64(p)` and predicate `p = 'abc'`, we can extract a DAG
/// `p -> cityHash64(p)` and apply it to the constant `'abc'` to get `cityHash64('abc')` for key analysis.
/// Then all key marks can be compared against the computed and stored `cityHash64('abc')` directly.
/// This is not limited to a linear function chain; the extracted sub-DAG can represent any
/// deterministic expression over the key subexpression (e.g. nested functions or tuples), as long as it does
/// not depend on other inputs. For example, for `ORDER BY left(key, length(key) - length(substringIndex(key, '-', -1)) - 1)`
std::vector<KeyCondition::DeterministicKeyDag> KeyCondition::collectKeyWrappingDags(
    const KeySubexpression & key_subexpression,
    const BuildInfo & info,
    bool first_match_only) const
{
    const auto & dag = info.key_expr->getActionsDAG();
    const auto & sample_block = info.key_expr->getSampleBlock();

    std::vector<const ActionsDAG::Node *> expr_nodes;
    for (const auto & node : dag.getNodes())
        if (key_subexpression.contains(node))
            expr_nodes.push_back(&node);

    if (expr_nodes.empty())
        return {};

    const ActionsDAG::Node * rename_node = expr_nodes.front();
    const String & expr_name = rename_node->result_name;

    /// A comparison with a `Dynamic`, `Variant` or `JSON` value runs per stored type and converts the
    /// other operand to it, so `d = '2024-1-5'` matches a stored `Date` `2024-01-05`, and
    /// `d = toDate('2024-01-05')` matches a stored `DateTime` `2024-01-05 00:00:00`. A key transform
    /// renders each value from its own type instead - `CAST(d, 'String')` gives `'2024-01-05'` and
    /// `'2024-01-05 00:00:00'` - so no single transformed constant stands for all the values the
    /// comparison matches. Every sub-DAG reads `expr_name` with this type.
    if (typeHasValueCarriers(*rename_node->result_type))
        return {};

    std::unordered_set<const ActionsDAG::Node *> expr_set;
    expr_set.reserve(expr_nodes.size());
    for (const auto * node : expr_nodes)
        expr_set.insert(node);

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> projection_inputs;
    projection_inputs.reserve(expr_nodes.size());
    for (const auto * node : expr_nodes)
        projection_inputs.emplace(node, rename_node);

    auto can_fold_from_expr_only = [&](const ActionsDAG::Node * key_node) -> bool
    {
        bool uses_expr = false;
        std::unordered_set<const ActionsDAG::Node *> visited;
        std::vector<const ActionsDAG::Node *> stack{key_node};

        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();

            if (!visited.insert(node).second)
                continue;

            if (expr_set.contains(node))
            {
                uses_expr = true;
                continue;
            }

            if (node->type == ActionsDAG::ActionType::INPUT)
                return false;

            if (node->isArrayJoin() || node->type == ActionsDAG::ActionType::PLACEHOLDER)
                return false;

            for (const auto * child : node->children)
                stack.push_back(child);
        }

        return uses_expr;
    };

    std::vector<DeterministicKeyDag> result;

    for (const auto & key_node : dag.getNodes())
    {
        /// An input depends only on itself. Reject unrelated inputs before allocating traversal
        /// state, which otherwise adds one dependency walk per key column for every predicate.
        if (key_node.type == ActionsDAG::ActionType::INPUT && !expr_set.contains(&key_node))
            continue;

        auto it = key_columns.find(key_node.result_name);
        if (it == key_columns.end())
            continue;

        if (!can_fold_from_expr_only(&key_node))
            continue;

        ActionsDAG sub = ActionsDAG::foldActionsByProjection(projection_inputs, {&key_node});

        const auto required = sub.getRequiredColumns();
        if (required.size() != 1 || required.front().name != expr_name)
            continue;

        if (sub.hasNonDeterministic() || sub.hasStatefulFunctions() || sub.hasArrayJoin())
            continue;

        DeterministicKeyTransformDag transform_dag;
        transform_dag.actions = std::make_shared<ExpressionActions>(std::move(sub));
        transform_dag.output_name = key_node.result_name;
        transform_dag.input_type = required.front().type;
        transform_dag.input_name = required.front().name;

        result.push_back(DeterministicKeyDag{
            .key_column_num = it->second,
            .key_column_type = sample_block.getByName(key_node.result_name).type,
            .dag = std::move(transform_dag)});

        if (first_match_only)
            break;
    }

    return result;
}


/// Returns a copy of `elem_type` with every `DateTime`/`DateTime64` leaf replaced by the corresponding
/// leaf of `dag_type`, or nullptr if the two do not describe the same shape. Keeps `elem_type`'s own
/// structure, so only what `equals` ignores moves: the DAG reads those off the type it is handed.
static DataTypePtr adoptDateTimeLeafTimezones(const DataTypePtr & elem_type, const DataTypePtr & dag_type)
{
    return replaceNestedTypesInPair(elem_type, dag_type, [](const DataTypePtr & elem_leaf, const DataTypePtr & dag_leaf) -> DataTypePtr
    {
        /// Adopting is unconditional here: two `DateTime` types can both report the bare name `DateTime` and
        /// still have captured different zones, so the name cannot say whether the leaf needs to move.
        if (WhichDataType(elem_leaf).isDateTimeOrDateTime64())
            return dag_leaf->equals(*elem_leaf) ? dag_leaf : nullptr;

        /// A custom name on a leaf changes what the transform computes on it (`Bool` renders every nonzero
        /// `UInt8` as `true`), so a pair whose names disagree is not interchangeable.
        if ((elem_leaf->hasCustomName() || dag_leaf->hasCustomName()) && elem_leaf->getName() != dag_leaf->getName())
            return nullptr;

        /// Every other leaf carries no timezone, so there is nothing to adopt.
        return elem_leaf->equals(*dag_leaf) ? elem_leaf : nullptr;
    });
}


/// Materializes a transformed column and rejects a transformation that produced NULLs:
/// - materialize output column (Const/LowCardinality)
/// - reject if any NULLs were created as a result of transformation
/// - strip Nullable/LowCardinality wrappers to get the actual column
static bool finalizeTransformedColumn(ColumnPtr & column, DataTypePtr & type)
{
    column = column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    type = removeLowCardinality(type);

    if (column->isNullable())
    {
        const auto & n = assert_cast<const ColumnNullable &>(*column);
        if (auto null_map = n.tryGetNullMapData())
            for (char8_t b : *null_map)
                if (b)
                    return false;
        column = n.getNestedColumnPtr();
        type = removeNullable(type);
    }
    return true;
}


/// A broken invariant, a memory limit, a deadline or a cancellation is not something the index analysis
/// may decide to ignore: these are the outer guards of the query, and swallowing one would let the query
/// go on, for example to a full scan, instead of aborting. The analysis runs functions on query constants
/// and on whole boundary columns (`applyFunction`): a key expression can exceed the memory limit on a
/// constant, and a conversion with a cancellation budget can hit `max_execution_time`.
/// The cancellation exception stored by `checkTimeLimit` may carry `QUERY_WAS_CANCELLED_BY_CLIENT`,
/// and an allocation failure below the memory tracker surfaces as `CANNOT_ALLOCATE_MEMORY`.
bool isQueryOuterGuardError(int code)
{
    return code == ErrorCodes::LOGICAL_ERROR
        || code == ErrorCodes::MEMORY_LIMIT_EXCEEDED
        || code == ErrorCodes::CANNOT_ALLOCATE_MEMORY
        || code == ErrorCodes::QUERY_WAS_CANCELLED
        || code == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT
        || code == ErrorCodes::TIMEOUT_EXCEEDED
        || code == ErrorCodes::TOO_SLOW
        || code == ErrorCodes::ABORTED;
}


/// Casts `column` into `target_type` with `accurateOrNull`, which writes NULL for a value that does not fit,
/// or returns nullptr when the conversion between the two types does not exist. The OrNull contract applies
/// per value, but the conversion itself must exist. When it is not implemented at all (for example, casting
/// `IPv6` into `FixedString(16)`, or a number into `FixedString`), building the cast throws before any value
/// is seen. There is no single error code for such type pairs (`NOT_IMPLEMENTED`, `CANNOT_CONVERT_TYPE`,
/// `TYPE_MISMATCH`, ... depending on the target type), so any error other than an outer guard of the query
/// (see `isQueryOuterGuardError`) means that the conversion does not exist.
static ColumnPtr tryCastColumnAccurateOrNull(const ColumnWithTypeAndName & column, const DataTypePtr & target_type)
{
    try
    {
        return castColumnAccurateOrNull(column, target_type);
    }
    catch (const Exception & e)
    {
        if (isQueryOuterGuardError(e.code()))
            throw;
        return nullptr;
    }
}


/// Where `CAST` has no conversion (`Int128` into a `Decimal`, an `Enum` or `IPv4`), `accurateOrNull` writes NULL for
/// every value instead of throwing; an accurate cast of no rows throws only then.
static bool castConversionExists(const DataTypePtr & from_type, const DataTypePtr & to_type)
{
    try
    {
        castColumnAccurate({from_type->createColumn(), from_type, ""}, to_type);
        return true;
    }
    catch (const Exception & e)
    {
        if (isQueryOuterGuardError(e.code()))
            throw;
        return false;
    }
}


/// Whether two `Field`s stand for the same value. `Field::operator==` answers only for values carried
/// the same way, which is what the round trip below needs everywhere except inside a `Dynamic`: a
/// `Dynamic` keeps the type each value was inserted with, so a value that went to the key column's
/// type and back comes back under another carrier - `UInt64(2)` returns as `Int64(2)` - and the strict
/// comparison would call an exact cast lossy. Two numbers are therefore compared the way the
/// comparison functions compare them, across carriers. Any other pair of carriers is left to the
/// strict answer: `accurateEquals` cannot compare them at all and would throw.
static bool fieldsHoldTheSameValue(const Field & left, const Field & right)
{
    if (left == right)
        return true;

    auto is_number = [](Field::Types::Which which)
    {
        switch (which)
        {
            case Field::Types::UInt64:
            case Field::Types::Int64:
            case Field::Types::Float64:
            case Field::Types::UInt128:
            case Field::Types::Int128:
            case Field::Types::UInt256:
            case Field::Types::Int256:
            case Field::Types::UInt512:
            case Field::Types::Int512:
            case Field::Types::Decimal32:
            case Field::Types::Decimal64:
            case Field::Types::Decimal128:
            case Field::Types::Decimal256:
            case Field::Types::Decimal512:
            case Field::Types::Bool:
                return true;
            default:
                return false;
        }
    };

    if (!is_number(left.getType()) || !is_number(right.getType()))
        return false;

    return accurateEquals(left, right);
}


/// Reports whether a cast into `cast_type` kept every value of `column`. A value that fits the target
/// can still lose information on the way - `DateTime64(6)` truncated to `DateTime64(3)` - and no NULL
/// marks that, so the only way to see it is to cast back and compare. `cast_column` is the result of
/// that cast, already computed by the caller. A source type the reverse cast cannot represent answers
/// `false`, the same as a value that does not come back unchanged. Positions where `kept` is zero hold
/// values that have already left the set and are not examined.
static bool castKeptEveryValue(
    const ColumnPtr & column,
    const DataTypePtr & type,
    const ColumnPtr & cast_column,
    const DataTypePtr & cast_type,
    const IColumn::Filter * kept = nullptr)
{
    const DataTypePtr source_type = removeLowCardinality(type);

    /// The reverse cast has to be able to say that a value did not come back, which `accurateOrNull`
    /// does by wrapping its target in `Nullable`; a target it cannot wrap (an `Array`, or a `Tuple`
    /// holding one) leaves the question unanswered. A `Dynamic` cannot be wrapped either, because it
    /// carries its own NULLs, but it also cannot refuse a value: every value fits a `Dynamic`, so there
    /// the plain accurate cast is total and its result answers the question directly. A reverse
    /// conversion that does not exist although the forward one does leaves the question unanswered as
    /// well: `FixedString` accepts only a string-ish source, so a `FixedString` value cast into a number
    /// has no way back.
    ColumnPtr back_column;
    if (WhichDataType(*source_type).isDynamic())
        back_column = castColumnAccurate({cast_column, cast_type, ""}, source_type);
    else if (canBeAccurateCastOrNullTarget(source_type))
        back_column = tryCastColumnAccurateOrNull({cast_column, cast_type, ""}, source_type);

    if (!back_column)
        return false;

    for (size_t i = 0, size = column->size(); i < size; ++i)
    {
        if (kept && !(*kept)[i])
            continue;

        if (!fieldsHoldTheSameValue((*back_column)[i], (*column)[i]))
            return false;
    }

    return true;
}


/// Cast column to target_type and fail if the cast introduces NULLs.
///
/// `out_is_exact` reports whether every value also survived the cast unchanged. A value that fits the
/// target but loses information on the way - `DateTime64(6)` truncated to `DateTime64(3)` - is not a
/// NULL, so the probe below cannot see it, and a constant normalized that way stands for a different
/// value than the query asked for. Whoever relies on the cast for an equality atom has to treat such
/// an atom as relaxed: the key point it names has more than one preimage, so `notEquals` must not
/// exclude it.
static bool castColumnWithoutNulls(
    ColumnPtr & column, DataTypePtr & type, const DataTypePtr & target_type, bool & out_is_exact)
{
    out_is_exact = true;

    if (canBeSafelyCast(type, target_type))
    {
        column = castColumnAccurate({column, type, ""}, target_type);
        type = target_type;
        return true;
    }

    /// `castColumnAccurateOrNull` needs a target that can represent NULLs so a lossy cast is
    /// observable. `LowCardinality` is only an encoding and is not itself nullable-able, so run
    /// the accuracy probe against the `LowCardinality`-stripped target; otherwise a key column of
    /// type `LowCardinality(FixedString)` (and similar) is wrongly rejected here, which silently
    /// disables partition/key pruning. The requested `target_type` is re-applied afterwards so the
    /// transform DAG still receives the type it was built against.
    const DataTypePtr probe_type = removeLowCardinality(target_type);

    /// `canBeInsideNullable` answers for the outer type only, so a `Tuple` holding an `Array`
    /// passes it and then throws in the cast below.
    if ((!probe_type->isNullable() && !probe_type->canBeInsideNullable())
        || !canBeAccurateCastOrNullTarget(probe_type))
    {
        /// We cannot apply castColumnAccurateOrNull() because it will throw exception
        return false;
    }

    /// Without a conversion between the two types, the column cannot be transformed into the key space,
    /// and the caller skips this candidate.
    const ColumnPtr probe_column = tryCastColumnAccurateOrNull({column, type, ""}, probe_type);
    if (!probe_column)
        return false;

    const auto & n = assert_cast<const ColumnNullable &>(*probe_column);

    /// If we have any NULLs after cast, that means cast could not be applied accurately for all values
    if (auto null_map = n.tryGetNullMapData())
        for (char8_t b : *null_map)
            if (b)
                return false;

    /// Every value fits, so ask the reverse cast whether anything was lost on the way. The probe above
    /// is the forward cast, so it is read back instead of being computed again - as its nested column,
    /// whose type is the probe target with the `Nullable` that carried the failures removed. An inexact
    /// cast costs only the `can_be_false` half of the analysis.
    out_is_exact = castKeptEveryValue(column, type, n.getNestedColumnPtr(), removeNullable(probe_type));

    /// No NULLs were introduced, so every value fits and the probe already holds the converted
    /// values; reuse them instead of casting the source again. A Nullable target is exactly the
    /// probe column, a plain target is its nested column.
    if (probe_type->isNullable())
        column = probe_column;
    else
        column = n.getNestedColumnPtr();
    type = probe_type;

    /// Only the `LowCardinality` wrapper stripped before the probe may remain; adding it back
    /// is a lossless dictionary encoding of the already-converted values.
    if (!probe_type->equals(*target_type))
    {
        column = castColumn({column, type, ""}, target_type);
        type = target_type;
    }

    return true;
}


/// Whether `column` holds a NULL, at the top level or inside a `Tuple`, `Array` or `Map`.
static bool columnHoldsNull(const IColumn & column, const IDataType & type)
{
    if (!anyInTypeTree(type, [](const IDataType & node) { return canContainNull(node); }))
        return false;

    /// A `Null` field also carries the `-inf`/`+inf` stand-ins of a key range, so ask for a real NULL.
    auto is_null = [](const Field & field) { return field.isNull() && !field.isPositiveInfinity() && !field.isNegativeInfinity(); };
    for (size_t i = 0; i < column.size(); ++i)
        if (anyFieldSatisfies(column[i], is_null))
            return true;
    return false;
}


/// Converts `in_column` to the type the transform DAG consumes and writes it to `out_column`/`out_type`,
/// so the value the transform will see is observable before the transform runs.
/// Returns false when the conversion cannot be applied accurately to every value in `in_column`, or when
/// `in_column` holds a NULL and the transform reads the value stored under a NULL.
static bool convertColumnForDeterministicDag(
    const ColumnPtr & in_column,
    const DataTypePtr & in_type,
    const DeterministicKeyTransformDag & dag,
    ColumnPtr & out_column,
    DataTypePtr & out_type,
    bool & out_cast_is_exact)
{
    out_cast_is_exact = true;

    /// A NULL stands for every NULL row, while a key expression such as `assumeNotNull` gives each such row the
    /// value stored under its own NULL.
    if (QueryPlanOptimizations::dagReadsUnspecifiedValueUnderNull(dag.actions->getActionsDAG())
        && columnHoldsNull(*in_column, *in_type))
        return false;

    ColumnPtr input_column = in_column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    DataTypePtr input_type = removeLowCardinality(in_type);

    /// Hand the DAG the timezone it was built against; `equals` cannot see it, so the pair is
    /// interchangeable everywhere except inside the transform. Relabel, never convert.
    if (auto adopted = adoptDateTimeLeafTimezones(input_type, dag.input_type))
        input_type = std::move(adopted);
    /// A refusal on an otherwise equal pair means it is not interchangeable, so the DAG cannot be
    /// given either type. A refusal on an unequal pair leaves the cast below to reconcile it.
    else if (input_type->equals(*dag.input_type))
        return false;

    /// The constant is normalized through the key column's type first: applying the transform to the
    /// constant's own type renders it from a different type space. A `DateTime64(6)` constant casts to a
    /// `String` with six fractional digits, while the key space of `ORDER BY d::String` over a
    /// `DateTime64(3)` column holds three of them, and the range check then misses the value and prunes
    /// the part that holds it.
    ///
    /// When the constant is not representable in the key column's type, or the cast cannot be probed at
    /// all (`Array`, `Tuple`), decline - this helper also transforms whole set columns, where one such
    /// element would drag the representable ones along. The caller then reads more instead of pruning by
    /// a value the key space does not hold.
    if (!input_type->equals(*dag.input_type) && !castColumnWithoutNulls(input_column, input_type, dag.input_type, out_cast_is_exact))
        return false;

    out_column = input_column;
    out_type = input_type;
    return true;
}


/// Executes the transform DAG on a column already converted by `convertColumnForDeterministicDag` and
/// writes the transformed column/type to `out_column`/`out_type`.
static bool executeDeterministicDag(
    const DeterministicKeyTransformDag & dag,
    const ColumnPtr & in_column,
    const DataTypePtr & in_type,
    const String & input_name,
    ColumnPtr & out_column,
    DataTypePtr & out_type)
{
    Block block;
    block.insert({in_column, in_type, input_name});

    /// This can throw. For example, `ORDER BY toUUID(p)` where p is String.
    /// Then,`WHERE p = 'not-a-uuid'` will throw. Maybe `CAST` function arguments could be checked earlier;
    /// however, there could be other functions that can throw on some inputs.
    try
    {
        dag.actions->execute(block, false, true, nullptr, true);
    }
    catch (const Exception & e)
    {
        /// Any error other than an outer guard of the query means that the constant cannot be transformed.
        if (isQueryOuterGuardError(e.code()))
            throw;
        return false;
    }

    const auto & res = block.getByName(dag.output_name);
    out_column = res.column;
    out_type = res.type;
    return finalizeTransformedColumn(out_column, out_type);
}


/// Applies a deterministic key-transform DAG to `in_column` and writes the transformed column/type to
/// `out_column`/`out_type`.
/// Intended for transforming constants (or IN-set elements) into "key space", so that the transformed
/// values can be compared against key marks directly.
///
/// The function is intentionally conservative and returns false if the transformation cannot be proven
/// safe for all values in `in_column`. In particular, it will fail if:
/// - A required type conversion cannot be applied accurately for all values (casts that would produce NULLs).
/// - Executing the DAG throws for some value from `in_column`.
/// - The output contains NULLs (Nullable output is allowed only if it contains no NULLs; it is then unwrapped).
///
/// If `in_type` differs from `dag.input_type`, `in_column` is cast to `dag.input_type` (without introducing
/// NULLs) before the DAG is executed.
///
/// Examples:
/// - DAG `p -> cityHash64(p)`:
///   input:  `['abc']`  type `String`
///   output: `[cityHash64('abc')]`  type `UInt64`
/// - DAG `p -> CAST(p, 'UInt8')`:
///   input:  `['123']`  type `String`
///   output: `[123]`  type `UInt8`
static bool applyDeterministicDagToColumn(
    const ColumnPtr & in_column,
    const DataTypePtr & in_type,
    const String & input_name,
    const DeterministicKeyTransformDag & dag,
    ColumnPtr & out_column,
    DataTypePtr & out_type,
    bool & out_cast_is_exact)
{
    ColumnPtr transform_input_column;
    DataTypePtr transform_input_type;

    if (!convertColumnForDeterministicDag(
            in_column, in_type, dag, transform_input_column, transform_input_type, out_cast_is_exact))
        return false;

    return executeDeterministicDag(dag, transform_input_column, transform_input_type, input_name, out_column, out_type);
}


/// Whether a value of `input_type`, the column a deterministic key expression consumes, may hold a `NULL`
/// that the key value of `key_type` no longer reveals: a top-level `NULL` mapped to a non-`Nullable` key,
/// or a `NULL` nested in a `Tuple`. `toString` of a `Tuple(Nullable(Int32), Int32)` turns `(NULL, 1)`
/// into the ordinary string `'(NULL,1)'`. Only `Tuple` elements are descended: an `Array` or a `Map`
/// comparison is `compareAt`-based and answers a definite value for a nested `NULL`.
static bool tupleTypeMayHoldNestedNull(const DataTypePtr & type)
{
    const auto * tuple = typeid_cast<const DataTypeTuple *>(&removeNullable(removeLowCardinality(*type)));
    if (!tuple)
        return false;

    for (const auto & element : tuple->getElements())
        if (isNullableOrLowCardinalityNullable(element) || tupleTypeMayHoldNestedNull(element))
            return true;
    return false;
}

static bool deterministicTransformMayHideNull(
    const DataTypePtr & input_type, const DataTypePtr & key_type, bool nested_null_is_ordinary_value)
{
    if (!input_type || !key_type)
        return true;

    if (isNullableOrLowCardinalityNullable(input_type) && !isNullableOrLowCardinalityNullable(key_type))
        return true;

    return !nested_null_is_ordinary_value && tupleTypeMayHoldNestedNull(input_type);
}

/// Returns true if `output_name` depends on `input_name` and the whole sub-DAG is injective w.r.t. that input
/// Assumes this sub-DAG depends only on `input_name` (checked by the caller)
/// May not catch all cases, but should be sufficient for most practical cases
/// For example, ORDER BY (intDiv(x, 2), x % 2) is injective w.r.t. x, but this function will return false
/// because both children of tuple are not injective individually
static bool isDeterministicTransformInjective(const ActionsDAG & dag, const String & input_name, const String & output_name)
{
    const ActionsDAG::Node * output_node = nullptr;
    for (const auto * node : dag.getOutputs())
    {
        if (node->result_name == output_name)
        {
            output_node = node;
            break;
        }
    }

    if (!output_node)
        return false;

    struct InjectiveInfo
    {
        bool depends_on_input = false;
        bool injective = false;
    };

    /// Memoization to avoid re-computation
    std::unordered_map<const ActionsDAG::Node *, InjectiveInfo> memo;
    memo.reserve(dag.getNodes().size());

    auto dfs = [&](const ActionsDAG::Node * node, const auto & self) -> InjectiveInfo
    {
        if (auto it = memo.find(node); it != memo.end())
            return it->second;

        InjectiveInfo res;

        switch (node->type)
        {
            case ActionsDAG::ActionType::INPUT: {
                res.depends_on_input = (node->result_name == input_name);
                res.injective = res.depends_on_input;
                break;
            }
            case ActionsDAG::ActionType::COLUMN: {
                res.depends_on_input = false;
                res.injective = false;
                break;
            }
            case ActionsDAG::ActionType::ALIAS: {
                if (node->children.size() != 1)
                    break;
                res = self(node->children.front(), self);
                break;
            }
            case ActionsDAG::ActionType::FUNCTION: {
                if (!node->function_base)
                    break;

                bool depends_on_input = false;
                bool has_injective_argument = false;

                ColumnsWithTypeAndName sample_args;
                sample_args.reserve(node->children.size());

                for (const auto * child : node->children)
                {
                    sample_args.push_back({child->column, child->result_type, child->result_name});

                    const auto child_info = self(child, self);
                    depends_on_input |= child_info.depends_on_input;
                    has_injective_argument |= child_info.injective;
                }

                res.depends_on_input = depends_on_input;
                res.injective = depends_on_input && has_injective_argument && node->function_base->isInjective(sample_args);
                break;
            }
            default:
                break;
        }

        memo.emplace(node, res);
        return res;
    };

    return dfs(output_node, dfs).injective;
}

namespace
{


/// Whether `normalized`, the conversion of `constant` into `column_type`, is the value that a comparison of
/// such a column with a `String` constant compares with. A `String` constant does not name a value in its own
/// domain: the comparison converts the spelling into the type of the other side and compares there
/// (`executeWithConstString` in `FunctionsComparison.h`), so it is that conversion, not the spelling, that
/// the predicate is about. Rendering the normalized constant back into a string judges the spelling instead:
/// `'2023-02-01 12:00:00'` comes back as `'2023-02-01 12:00:00.000'` while naming exactly the same key point.
/// So ask the conversion the comparison itself uses whether the normalization is the value the predicate
/// names. A string-ish column is left to the round trip: two string-ish types are compared as bytes
/// (`executeString`), where the padding a `FixedString` adds really does change the compared value. Any other
/// constant answers `false`.
bool comparisonConvertsStringConstantTo(
    const ColumnWithTypeAndName & constant, const DataTypePtr & column_type, const Field & normalized)
{
    const DataTypePtr comparison_type = removeLowCardinalityAndNullable(column_type);
    if (!isStringOrFixedString(removeLowCardinalityAndNullable(constant.type)) || isStringOrFixedString(comparison_type))
        return false;

    /// Both sides are values of `comparison_type`: the conversion produces one, the normalization the other.
    /// So they share a carrier and the strict `Field` comparison is the right relation here; the
    /// cross-carrier fallback of `fieldsHoldTheSameValue` is needed only when a round trip passes through a
    /// `Dynamic`.
    const Field compared_value = tryConvertFieldToType((*constant.column)[0], *comparison_type, constant.type.get(), {});
    return !compared_value.isNull() && compared_value == normalized;
}

/// Whether `dag` maps both float zeros to one key value. A key function can tell the two signs apart:
/// `toString(-0.0)` is `'-0'`, and `cityHash64` differs. The zeros are built in `input_type`, the type the
/// constant was converted to, so the DAG consumes them the same way it consumes the constant. A zero nested
/// in a container, such as `(0.0, 1.0)` or `[0.0, 1.0]`, would require probing every combination of signs, so
/// a non-float `input_type` answers `false`, and so does a DAG that cannot be applied to the zeros.
bool deterministicTransformMapsFloatZerosAlike(
    const DeterministicKeyTransformDag & dag, const DataTypePtr & input_type, const String & input_name)
{
    if (!isFloat(removeLowCardinalityAndNullable(input_type)))
        return false;

    auto zeros_column = input_type->createColumn();
    zeros_column->insert(Float64(0.0));
    zeros_column->insert(Float64(-0.0));

    ColumnPtr transformed_zeros_column;
    DataTypePtr transformed_zeros_type;
    if (!executeDeterministicDag(
            dag, std::move(zeros_column), input_type, input_name, transformed_zeros_column, transformed_zeros_type))
        return false;

    return (*transformed_zeros_column)[0] == (*transformed_zeros_column)[1];
}

/// Whether an element of a set, converted to the input type of `dag`, holds a float zero of any sign at any depth.
/// An element that cannot be converted answers `true`, so that the caller stays conservative.
bool setElementsHaveFloatZero(const ColumnPtr & set_column, const DataTypePtr & set_element_type, const DeterministicKeyTransformDag & dag)
{
    if (!anyInTypeTree(*dag.input_type, [](const IDataType & type) { return isFloat(type); }))
        return false;

    ColumnPtr input_column;
    DataTypePtr input_type;
    bool cast_is_exact = true;
    if (!convertColumnForDeterministicDag(set_column, set_element_type, dag, input_column, input_type, cast_is_exact))
        return true;

    for (size_t i = 0; i < input_column->size(); ++i)
        if (anyFieldSatisfies((*input_column)[i], isFloatZeroField))
            return true;
    return false;
}

}

std::vector<KeyCondition::TransformedConstant> KeyCondition::transformConstantByDeterministicKeyFunctions(
    const RPNBuilderTreeNode & node,
    const BuildInfo & info,
    const ColumnWithTypeAndName & constant,
    bool nested_null_is_ordinary_value) const
{
    const auto key_subexpression = findKeySubexpression(node, info, /*allow_modulo_legacy=*/ true);
    if (!key_subexpression)
        return {};

    /// With the multiple-key-columns analysis disabled, only the first key-wrapping sub-DAG is
    /// even extracted; if pushing the constant through it fails, no candidate is produced.
    const bool first_match_only = !multiple_key_columns_per_condition;

    auto dags = collectKeyWrappingDags(*key_subexpression, info, first_match_only);
    if (dags.empty())
        return {};

    /// The input of every sub-DAG.
    const String & expr_name = key_subexpression->name;

    std::vector<TransformedConstant> result;
    result.reserve(dags.size());

    const Field value = (*constant.column)[0];
    const bool is_fixed_string = isFixedStringConstant(value, *constant.column, constant.type);

    for (auto & candidate : dags)
    {
        /// The DAG casts the constant to its input type.
        if (fixedStringConstantLosesPadding(value, is_fixed_string, candidate.dag.input_type)
            || enumConstantNameLosesZeroBytes(value, constant.type, candidate.dag.input_type)
            || nestedFixedStringConversionChangesValues(constant.type, candidate.dag.input_type, &value)
            || floatValuesMissKeyValues(constant.column, constant.type, candidate.dag.input_type, make_intrusive<DataTypeFloat64>()))
            continue;

        auto normalized_constant = constant;
        if (!tryNormalizeTextConstantForZonelessDateTimeInput(candidate.dag.input_type, normalized_constant)
            || castMayReorderTupleElements(normalized_constant.type, candidate.dag.input_type))
            continue;

        /// Conversion to the transform's input type can turn a `String` constant into a NaN.
        /// Inspect that value before applying the key expression.
        ColumnPtr transform_input_column;
        DataTypePtr transform_input_type;
        bool cast_is_exact = true;
        if (!convertColumnForDeterministicDag(
                normalized_constant.column, normalized_constant.type, candidate.dag,
                transform_input_column, transform_input_type, cast_is_exact))
            continue;

        const Field transform_input = (*transform_input_column)[0];
        const bool transform_input_has_nan = anyFieldSatisfies(transform_input, isNaNField);
        const bool normalization_is_exact = cast_is_exact
            || comparisonConvertsStringConstantTo(normalized_constant, candidate.dag.input_type, transform_input);

        /// A float zero equals the zero of the other sign. When the transform tells the two apart, the
        /// transformed constant describes only one of them, so `x = 0` does not imply `f(x) = f(0)`, and not
        /// even a relaxed atom would be a superset of the matching rows. Such a candidate cannot constrain
        /// the key column.
        if (anyFieldSatisfies(transform_input, isFloatZeroField)
            && !deterministicTransformMapsFloatZerosAlike(candidate.dag, transform_input_type, expr_name))
            continue;

        ColumnPtr transformed_const_column;
        DataTypePtr transformed_const_type;
        if (!executeDeterministicDag(
                candidate.dag, transform_input_column, transform_input_type, expr_name,
                transformed_const_column, transformed_const_type))
            continue;

        /// Besides a non-injective transform, three cases make the atom stricter than the predicate, so
        /// its `can_be_false` is not usable:
        /// - The transform input holds a NaN. The comparison reads the constant in the domain of the
        ///   column the key expression consumes, where a NaN equals no value, not even itself. The
        ///   transform maps it to an ordinary key value that the index compares as equal.
        /// - A value of that column may hold a `NULL`, which makes the comparison `NULL` at row level,
        ///   and `WHERE` rejects the row. When the transform maps such a value to an ordinary key value,
        ///   the index compares it as unequal to the constant, so a negated atom claims the row as
        ///   matching, and `mayReadNullKeyValue` cannot see it from the key type. A null-safe comparison
        ///   never answers `NULL`, so a `NULL` nested in a `Tuple` does not matter for it.
        /// - The normalization of the constant lost information. The key point then has more than one
        ///   preimage, as for a non-injective transform.
        const bool requires_relaxed_atom = transform_input_has_nan
            || deterministicTransformMayHideNull(candidate.dag.input_type, candidate.key_column_type, nested_null_is_ordinary_value)
            || !normalization_is_exact
            || !isDeterministicTransformInjective(candidate.dag.actions->getActionsDAG(), expr_name, candidate.dag.output_name);

        Field transformed_value = (*transformed_const_column)[0];

        /// If the key transform produces NaN for the constant, the index cannot answer this predicate;
        /// skip this candidate so the caller scans the granules.
        if (transformed_value.isNaN())
            continue;

        const bool transformed_is_fixed_string
            = isFixedStringConstant(transformed_value, *transformed_const_column, transformed_const_type);
        result.push_back(TransformedConstant{
            .key_column_num = candidate.key_column_num,
            .key_column_type = std::move(candidate.key_column_type),
            .value = std::move(transformed_value),
            .type = transformed_const_type,
            .is_fixed_string = transformed_is_fixed_string,
            .requires_relaxed_atom = requires_relaxed_atom});
    }

    return result;
}


std::vector<KeyCondition::SetTransformSource> KeyCondition::collectSetTransformSources(
    const RPNBuilderTreeNode & key_arg,
    const BuildInfo & info,
    size_t args_count) const
{
    std::vector<SetTransformSource> result;

    /// An expression can appear among the key subexpressions without any key column being computable from
    /// it alone: with `ORDER BY tuple(x, y)`, `x` is a subexpression, but the key column also reads `y`.
    auto add_source = [&](const RPNBuilderTreeNode & node, size_t component, bool is_whole_tuple)
    {
        const auto key_subexpression = findKeySubexpression(node, info, /*allow_modulo_legacy=*/ true);
        if (!key_subexpression)
            return;

        auto key_dags = collectKeyWrappingDags(*key_subexpression, info, /*first_match_only*/ false);
        if (!key_dags.empty())
            result.push_back({.component = component, .is_whole_tuple = is_whole_tuple, .key_dags = std::move(key_dags)});
    };

    if (args_count == 1)
    {
        add_source(key_arg, 0, /*is_whole_tuple*/ false);
        return result;
    }

    /// `args_count > 1` means the predicate expression is the function `tuple` with that many
    /// arguments (see `tryAnalyzePredicateExpressionForSetIndex`).
    chassert(args_count > 1);
    auto tuple_node = key_arg.toFunctionNode();
    chassert(tuple_node.getFunctionName() == "tuple" && tuple_node.getArgumentsSize() == args_count);
    for (size_t i = 0; i < args_count; ++i)
        add_source(tuple_node.getArgumentAt(i), i, /*is_whole_tuple*/ false);

    /// A key column can be a deterministic function of the packed tuple itself, such as
    /// `cityHash64(tuple(s, x))` for the predicate `(s, x) IN (...)`. Such a key column is not a
    /// function of any single component, so it is reachable only from the whole tuple.
    add_source(key_arg, 0, /*is_whole_tuple*/ true);

    return result;
}

std::optional<KeyCondition::SetIndexAnalysisResult> KeyCondition::tryAnalyzePredicateExpressionForSetIndex(
    const RPNBuilderTreeNode & arg, const BuildInfo & info)
{
    SetIndexAnalysisResult result;

    auto add_key_mapping = [&](const RPNBuilderTreeNode & node, size_t tuple_index, SetAtomCandidate & candidate)
    {
        MergeTreeSetIndex::KeyTuplePositionMapping index_mapping;
        index_mapping.tuple_index = tuple_index;
        DataTypePtr data_type;
        std::optional<size_t> key_space_filling_curve_argument_pos;
        if (tryMatchKeyColumnThroughMonotonicChain(
                node, info, index_mapping.key_index, key_space_filling_curve_argument_pos, data_type, index_mapping.functions)
            && !key_space_filling_curve_argument_pos) /// We don't support the analysis of space-filling curves and IN set.
        {
            candidate.column_mappings.push_back({
                .index_mapping = std::move(index_mapping),
                .set_transform = std::nullopt,
                .key_expr_type = std::move(data_type)});
        }
        else if (auto transform = tryGetDeterministicKeyTransform(node, info))
        {
            const auto & dag = transform->dag;
            if (!isDeterministicTransformInjective(dag.actions->getActionsDAG(), dag.input_name, dag.output_name))
                candidate.is_relaxed = true;

            candidate.column_mappings.push_back({
                .index_mapping = {.tuple_index = tuple_index, .key_index = transform->key_column_num, .functions = {}},
                .set_transform = std::move(transform->dag),
                .key_expr_type = std::move(transform->key_column_type)});
        }
    };

    if (arg.isFunction())
    {
        /// Note: in case of ActionsDAG, tuple may be a constant.
        /// In this case, there is no keys in tuple. So, we don't have to check it.
        auto arg_tuple = arg.toFunctionNode();
        if (arg_tuple.getFunctionName() == "tuple" && arg_tuple.getArgumentsSize() > 1)
        {
            result.componentwise_candidate.args_count = arg_tuple.getArgumentsSize();
            /// Keep the packed tuple mapping in addition to the per-component mappings. The
            /// former can use a key such as `tuple(a, b)`, while the latter can use `a` and `b`.
            add_key_mapping(arg, 0, result.packed_tuple_candidate.emplace());
            if (result.packed_tuple_candidate->column_mappings.empty())
                result.packed_tuple_candidate.reset();
            for (size_t i = 0; i < result.componentwise_candidate.args_count; ++i)
                add_key_mapping(arg_tuple.getArgumentAt(i), i, result.componentwise_candidate);

            /// The two mappings produce two atoms for the same leaf, so with
            /// `analyze_index_with_multiple_key_columns_per_condition` disabled only one of them is
            /// kept. The per-component mapping has priority, because it is the one that was always
            /// built; the packed mapping is kept when there is no component mapping at all, so that
            /// a Tuple-typed key column keeps being used for such a leaf.
            if (!multiple_key_columns_per_condition && !result.componentwise_candidate.column_mappings.empty())
                result.packed_tuple_candidate.reset();
        }
        else
        {
            add_key_mapping(arg, 0, result.componentwise_candidate);
        }
    }
    else
    {
        add_key_mapping(arg, 0, result.componentwise_candidate);
    }

    /// Collect the key transforms of additional wrapped-set atoms when multiple-key-column analysis is
    /// enabled. `appendSetAtoms` checks the exactness of each atom built from them.
    if (multiple_key_columns_per_condition)
        result.transform_sources = collectSetTransformSources(arg, info, result.componentwise_candidate.args_count);

    /// Decline unusable predicates before the caller obtains or materializes their set columns. A
    /// subquery set would otherwise be executed for nothing, even by `EXPLAIN`.
    if (result.componentwise_candidate.column_mappings.empty() && !result.packed_tuple_candidate && result.transform_sources.empty())
        return std::nullopt;

    return result;
}

/// Whether the chain ends by rendering a native integer, `Date`, or a supported `DateTime` as text that the cast into
/// `element_type` parses back to the same value, as an element renders. A custom serialization (`Bool`, also in
/// `SimpleAggregateFunction`) breaks that.
static bool isTextOfElementValues(const std::vector<FunctionBasePtr> & chain, const DataTypePtr & element_type)
{
    if (chain.empty())
        return false;

    const IFunctionBase & conversion = *chain.back();
    const String name = conversion.getName();
    if ((name != "toString" && name != "CAST" && name != "_CAST")
        || (name == "toString" && conversion.getArgumentTypes().size() != 1)
        || !isString(removeLowCardinalityAndNullable(conversion.getResultType())))
        return false;

    const DataTypePtr source_type = removeLowCardinalityAndNullable(getArgumentTypeOfMonotonicFunction(conversion));
    if (source_type->getCustomSerialization() || element_type->getCustomSerialization())
        return false;

    if ((isNativeInteger(source_type) && isNativeInteger(element_type)) || (isDate(source_type) && isDate(element_type)))
        return true;

    if (name != "toString")
        return false;

    /// For a plain `DateTime`, both `toString` and the index-side cast use `writeDateTimeText` regardless of
    /// `date_time_output_format`. Require matching explicit fixed-offset zones for an unambiguous round trip,
    /// since `DataTypeDateTime::equals` ignores the time zone.
    const auto * source_date_time = typeid_cast<const DataTypeDateTime *>(source_type.get());
    const auto * element_date_time = typeid_cast<const DataTypeDateTime *>(element_type.get());
    return source_date_time && element_date_time
        && source_date_time->hasExplicitTimeZone() && element_date_time->hasExplicitTimeZone()
        && source_date_time->getTimeZone().getTimeZone() == element_date_time->getTimeZone().getTimeZone()
        && source_date_time->getTimeZone().hasFixedOffset();
}

/// `IN` casts a `String` key into the `FixedString` element type, padding a shorter value with zero bytes and refusing a
/// longer one, so an element that does not end in a zero byte is matched by exactly its own bytes.
static bool fixedStringElementsMatchOneString(const ColumnPtr & set_column)
{
    const ColumnPtr full_column = set_column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    const IColumn * column = full_column.get();
    std::optional<NullMapView> null_map;
    if (const auto * nullable_column = typeid_cast<const ColumnNullable *>(column))
    {
        null_map = nullable_column->tryGetNullMapData();
        column = &nullable_column->getNestedColumn();
    }

    const auto * fixed_string_column = typeid_cast<const ColumnFixedString *>(column);
    if (!fixed_string_column || fixed_string_column->getN() == 0)
        return false;

    const size_t n = fixed_string_column->getN();
    const auto & chars = fixed_string_column->getChars();
    for (size_t i = 0; i < fixed_string_column->size(); ++i)
        if ((!null_map || !(*null_map)[i]) && chars[i * n + n - 1] == 0)
            return false;

    return true;
}

/// Whether `IN` parses a `String` part of the key: `Set::execute` casts the key into the element type of the set,
/// and a `String` or `FixedString` cast into another type is parsed, so many spellings match one element.
static bool keyToSetCastParsesString(DataTypePtr key, DataTypePtr element)
{
    key = removeLowCardinalityAndNullable(key);
    element = removeLowCardinalityAndNullable(element);
    if (isNothing(element) || isString(element) || element->equals(*key))
        return false;
    if (isStringOrFixedString(key))
        return true;

    /// A `Map` is cast as the array of key-value tuples it is stored as.
    if (const auto * map = typeid_cast<const DataTypeMap *>(key.get()))
        key = map->getNestedType();
    if (const auto * map = typeid_cast<const DataTypeMap *>(element.get()))
        element = map->getNestedType();

    const auto * key_array = typeid_cast<const DataTypeArray *>(key.get());
    const auto * element_array = typeid_cast<const DataTypeArray *>(element.get());
    if (key_array && element_array)
        return keyToSetCastParsesString(key_array->getNestedType(), element_array->getNestedType());

    const auto * key_tuple = typeid_cast<const DataTypeTuple *>(key.get());
    const auto * element_tuple = typeid_cast<const DataTypeTuple *>(element.get());
    if (!key_tuple || !element_tuple)
        return false;

    /// Named tuples are cast by name, so a position pairs the elements only when the names agree.
    const auto & key_elements = key_tuple->getElements();
    const auto & element_elements = element_tuple->getElements();
    if (key_elements.size() != element_elements.size()
        || (key_tuple->hasExplicitNames() && element_tuple->hasExplicitNames()
            && key_tuple->getElementNames() != element_tuple->getElementNames()))
        return anyInTypeTree(*key, [](const IDataType & type) { return isStringOrFixedString(type); });

    for (size_t i = 0; i < key_elements.size(); ++i)
        if (keyToSetCastParsesString(key_elements[i], element_elements[i]))
            return true;
    return false;
}

bool KeyCondition::tryPrepareSetColumnsForIndex(
    Columns & set_columns,
    DataTypes & set_types,
    const SetAtomCandidate & candidate,
    bool membership_compares_carriers,
    bool & out_is_exact)
{
    out_is_exact = true;

    Columns new_columns;
    DataTypes new_types;
    while (set_columns.size() < candidate.args_count) /// If we have a packed tuple inside, we unpack it
    {
        bool has_tuple = false;
        for (size_t i = 0; i < set_columns.size(); ++i)
        {
            if (isTuple(set_types[i]))
            {
                has_tuple = true;
                auto columns_tuple = assert_cast<const ColumnTuple*>(set_columns[i].get())->getColumns();
                auto subtypes = assert_cast<const DataTypeTuple&>(*set_types[i]).getElements();
                new_columns.insert(new_columns.end(), columns_tuple.begin(), columns_tuple.end());
                new_types.insert(new_types.end(), subtypes.begin(), subtypes.end());
            }
            else
            {
                new_columns.push_back(set_columns[i]);
                new_types.push_back(set_types[i]);
            }
        }
        if (!has_tuple)
            return false;

        set_columns.swap(new_columns);
        set_types.swap(new_types);
        new_columns.clear();
        new_types.clear();
    }
    chassert(set_types.size() == set_columns.size());

    Columns transformed_set_columns = set_columns;

    IColumn::Filter filter(transformed_set_columns.front()->size(), 1);
    bool filter_used = false;

    for (const auto & mapping : candidate.column_mappings)
    {
        chassert(!mapping.set_transform || mapping.index_mapping.functions.empty());

        /// Recursively strip LowCardinality from the key column type (including inside Tuples).
        /// When castColumnAccurateOrNull targets a LowCardinality type and the source value
        /// is out-of-range (e.g. Int64 → LowCardinality(UInt32)), accurateOrNull produces nulls
        /// that get inserted into the non-nullable ColumnUnique dictionary, crashing the server.
        auto key_column_type = recursiveRemoveLowCardinality(mapping.key_expr_type);
        size_t set_element_index = mapping.index_mapping.tuple_index;
        auto set_element_type = set_types[set_element_index];
        ColumnPtr set_column = set_columns[set_element_index];

        /// `IN` asks the `Set`, and a `Set` over a `Dynamic` or a `Variant` element is carrier-sensitive:
        /// it hashes and compares the type (the discriminator) each value was inserted with before the
        /// value itself, and `Set::execute` casts the key into the set's type, where it takes the key
        /// column's type as its carrier. So `k IN (SELECT CAST(toUInt8(2), 'Dynamic'))` over `k Int64`
        /// matches no row, while the element normalized into the key type is `Int64(2)`. A `Field`
        /// cannot see the difference - a `UInt8` and a `UInt64` are both carried as `UInt64` - so the
        /// round trip below cannot either. A `Variant` element mostly fails the round trip anyway,
        /// because it cannot be inside `Nullable`, but `canBeSafelyCast` takes it to a `Nullable(String)`
        /// key without one: `k IN (SELECT CAST(toUInt8(2), 'Variant(UInt8, String)'))` matches no row,
        /// since the key is cast into the `String` alternative, while the element renders as `'2'`.
        /// Such a set is reported as inexact. `has` compares by value, which is where the round trip is
        /// the right question (`05055_not_has_tuple_layout_and_variant_key_condition`).
        if (membership_compares_carriers && typeHasValueCarriers(*set_element_type)
            && !recursiveRemoveLowCardinality(set_element_type)->equals(*key_column_type))
            out_is_exact = false;

        /// The same cast of the key into the set's type decides membership for a string-ish column the
        /// predicate reads, and there it is a parse: many spellings map to one value, so
        /// `s IN (SELECT toUInt8(2))` matches both `'2'` and `'02'`, and `s IN (SELECT toDateTime64(...))`
        /// matches `'2023-02-01 12:00:00'` as well as `'2023-02-01 12:00:00.000'`. The index renders the
        /// element into a single spelling instead and would read every other one as certainly not in the
        /// set - a pruned row that the predicate keeps, which relaxing the atom cannot repair, because a
        /// relaxed atom still prunes on the points it holds. The index is not used for such a set.
        /// A `String` inside a `Tuple`, an `Array` or a `Map` key is parsed the same way, element by element. A
        /// `String` element is cast the other way only by padding a `FixedString` key, which keeps the
        /// atom a superset. A `Dynamic`, `Variant` or `JSON` element gets no exemption either, top-level or
        /// inside a composite such as `Map(String, Dynamic)`: the key is cast into it by parsing as well -
        /// `JSON` accepts only objects, a `Variant` infers an alternative from the spelling (`CAST('42',
        /// 'Variant(Date)')` throws), and a `Dynamic` does so under `cast_string_to_dynamic_use_inference` -
        /// so the full scan may match another spelling or raise a conversion error that pruning would hide.
        const bool fixed_string_set_matches_string_key = membership_compares_carriers && !mapping.set_transform
            && mapping.index_mapping.functions.empty()
            && isString(removeLowCardinalityAndNullable(key_column_type))
            && isFixedString(removeLowCardinalityAndNullable(set_element_type))
            && fixedStringElementsMatchOneString(set_column);
        if (membership_compares_carriers && !fixed_string_set_matches_string_key)
        {
            const DataTypePtr predicate_column_type
                = removeLowCardinalityAndNullable(mapping.set_transform ? mapping.set_transform->input_type : key_column_type);
            const DataTypePtr element_type = removeLowCardinalityAndNullable(set_element_type);

            if (keyToSetCastParsesString(predicate_column_type, element_type)
                && !(!mapping.set_transform && isTextOfElementValues(mapping.index_mapping.functions, element_type)))
                return false;
        }

        /// The membership of a value in a set with a `FixedString` nested in a composite type compares the `FixedString`
        /// zero-padded, but the conversion of the elements keeps the padding. A top-level `Dynamic` element is checked by
        /// its values: one holding only scalars, such as `has(CAST(['a', NULL], 'Array(Dynamic)'), k)`, has no nested
        /// `FixedString`.
        {
            const DataTypePtr set_input_type = mapping.set_transform ? mapping.set_transform->input_type : key_column_type;
            if (isDynamic(removeLowCardinalityAndNullable(set_element_type)))
            {
                for (size_t row = 0; row < set_column->size(); ++row)
                {
                    const Field value = (*set_column)[row];
                    if (nestedFixedStringConversionChangesValues(set_element_type, set_input_type, &value))
                        return false;
                }
            }
            else if (nestedFixedStringConversionChangesValues(set_element_type, set_input_type, /*value=*/ nullptr))
                return false;
        }

        /// A float element over a `Decimal`, `DateTime64` or `Time64` input names a key point that misses matching values,
        /// as a float constant does, unless the cast is exact (see `floatValuesMissKeyValues`). `IN` compares the value
        /// with the elements in their own type (see `Set::execute`).
        if (floatValuesMissKeyValues(
                set_column,
                set_element_type,
                mapping.set_transform ? mapping.set_transform->input_type : key_column_type,
                removeLowCardinalityAndNullable(set_element_type)))
            return false;

        if (mapping.set_transform)
        {
            ColumnPtr transformed_set_column;
            DataTypePtr transformed_set_type;
            const auto & set_transforming_dag = *mapping.set_transform;

            /// A `Set` matches a float zero with the zero of the other sign. When the transform tells the two apart
            /// (`toString(-0.0)` is `'-0'`), the transformed element describes only one of them, and the index would
            /// prune the rows holding the other one, as for a constant in `transformConstantByDeterministicKeyFunctions`.
            if (setElementsHaveFloatZero(set_column, set_element_type, set_transforming_dag)
                && !deterministicTransformMapsFloatZerosAlike(set_transforming_dag, set_transforming_dag.input_type, set_transforming_dag.input_name))
                return false;

            bool dag_cast_is_exact = true;
            if (!applyDeterministicDagToColumn(
                    set_column,
                    set_element_type,
                    set_transforming_dag.input_name,
                    set_transforming_dag,
                    transformed_set_column,
                    transformed_set_type,
                    dag_cast_is_exact))
                return false;

            if (!dag_cast_is_exact)
                out_is_exact = false;

            set_column = transformed_set_column;
            set_element_type = transformed_set_type;
        }

        if (canBeSafelyCast(set_element_type, key_column_type))
        {
            transformed_set_columns[set_element_index] = castColumn({set_column, set_element_type, {}}, key_column_type);
            continue;
        }

        /// `canBeInsideNullable` answers for the outer type only, so a `Tuple` holding an `Array`
        /// passes it and then throws in `castColumnAccurateOrNull` below.
        if (!key_column_type->canBeInsideNullable() || !canBeAccurateCastOrNullTarget(key_column_type))
            return false;

        /// Marks the elements that are NULL in the set itself, e.g. the NULL in `notHas([1, NULL], x)`
        /// or a NULL row of a subquery set. Stays nullptr when the set element type is not Nullable.
        /// `Nothing` is another representation of an all-NULL literal array and is handled below.
        std::optional<NullMapView> source_null_map;
        bool source_is_nullable = false;
        const bool source_is_nothing = WhichDataType(*set_element_type).isNothing();

        if (isNullableOrLowCardinalityNullable(set_element_type))
        {
            if (WhichDataType(set_element_type).isLowCardinality())
            {
                set_element_type = removeLowCardinality(set_element_type);
                transformed_set_columns[set_element_index] = set_column->convertToFullColumnIfLowCardinality();
            }

            set_element_type = removeNullable(set_element_type);

            const auto * source_nullable_column = typeid_cast<const ColumnNullable *>(transformed_set_columns[set_element_index].get());
            if (!source_nullable_column)
                return false;

            source_null_map = source_nullable_column->tryGetNullMapData();
            source_is_nullable = true;
            set_column = source_nullable_column->getNestedColumnPtr();
        }

        /// Cast to the key column type, writing NULL where the value cannot be represented in it
        /// (e.g. 256 for a UInt8 key), so the null map of the result marks the cast failures.
        ColumnPtr cast_column = castColumnAccurateOrNull({set_column, set_element_type, {}}, key_column_type);
        const auto * cast_nullable_column = typeid_cast<const ColumnNullable *>(cast_column.get());
        if (!cast_nullable_column)
            return false;

        std::optional<NullMapView> cast_failure_null_map = cast_nullable_column->tryGetNullMapData();
        size_t set_size = cast_nullable_column->size();

        /// `Set::execute` casts the key into the set's type, so an element the cast above leaves NULL matches no key
        /// only if a conversion between the two types exists: without one, every element is NULL.
        bool cast_failed = false;
        for (size_t i = 0; i < set_size && !cast_failed; ++i)
            cast_failed = cast_failure_null_map && (*cast_failure_null_map)[i] && !(source_null_map && (*source_null_map)[i]);
        if (cast_failed && !source_is_nothing && !castConversionExists(set_element_type, key_column_type))
            return false;

        const bool key_is_nullable = key_column_type->isNullable();

        /// A NULL set element can match a Nullable key, so preserve it in that case. Otherwise it
        /// cannot match any key value - under regular `IN`, `nullIn` and `has` semantics alike.
        for (size_t i = 0; i < set_size; ++i)
        {
            const bool null_in_source = source_null_map && (*source_null_map)[i];
            if ((!key_is_nullable && null_in_source) || (cast_failure_null_map && (*cast_failure_null_map)[i] && !source_is_nothing))
                filter[i] = 0;
        }

        /// An element that fits the key type can still lose information on the way - a `DateTime64(6)`
        /// element truncated to a `DateTime64(3)` key - which no NULL marks. The element then names a key
        /// point the predicate does not, so the set is reported as inexact and the atom is relaxed: both
        /// `notIn` excluding that point and `in` reading the atom as certainly true over a single-point
        /// range are then wrong. The element itself stays - a relaxed atom is a superset of the predicate,
        /// so the points it does exclude still prune for `in`. An all-NULL element (`Nothing`) names no
        /// value and loses nothing.
        if (!source_is_nothing
            && !castKeptEveryValue(
                set_column, set_element_type, cast_nullable_column->getNestedColumnPtr(),
                removeNullable(key_column_type), &filter))
            out_is_exact = false;

        if (key_is_nullable && (source_is_nullable || source_is_nothing))
        {
            MutableColumnPtr null_map;
            if (cast_failure_null_map)
            {
                auto cast_failure_null_map_copy = ColumnUInt8::create();
                cast_failure_null_map_copy->getData().assign(cast_failure_null_map->begin(), cast_failure_null_map->end());
                null_map = std::move(cast_failure_null_map_copy);
            }
            auto nullable_set_column = ColumnNullable::create(cast_nullable_column->getNestedColumn().cloneResized(set_size), std::move(null_map));
            if (source_null_map)
                nullable_set_column->applyNullMap(*source_null_map);
            set_column = std::move(nullable_set_column);
        }
        else
        {
            set_column = cast_nullable_column->getNestedColumnPtr();
        }
        filter_used = true;

        transformed_set_columns[set_element_index] = std::move(set_column);
    }

    if (filter_used)
    {
        for (size_t set_element_index = 0; set_element_index < transformed_set_columns.size(); ++set_element_index)
            set_columns[set_element_index] = transformed_set_columns[set_element_index]->filter(filter, 0);
    }
    else
    {
        set_columns = std::move(transformed_set_columns);
    }
    return true;
}

namespace
{

bool typeContainsFloat(const DataTypePtr & type)
{
    if (!type)
        return false;

    return anyInTypeTree(*type, [](const IDataType & subtype) { return isFloat(subtype); });
}

}

/** `IN` matches `NaN` bit-exactly - `SELECT nan IN (nan)` is `1` - but every range-based index check
  * works with ranges produced by `IColumn::getExtremes`, which deliberately skips `NaN`. A part or
  * granule that holds `NaN` next to finite values therefore gets a `NaN`-free range, the set-vs-range
  * intersection finds no overlap, and it is pruned even though row-wise evaluation of the same filter
  * matches the `NaN` rows. The set atom serves every index at once, so it has to be declined outright;
  * `has` declines floating-point arrays for a closely related mismatch.
  */
bool KeyCondition::setElementsContainNaN(const Columns & set_columns, const SetAtomCandidate & candidate)
{
    if (std::ranges::none_of(candidate.column_mappings, [](const SetColumnMapping & mapping)
        {
            return typeContainsFloat(mapping.key_expr_type);
        }))
        return false;

    for (const auto & column : set_columns)
    {
        const size_t size = column->size();
        for (size_t i = 0; i < size; ++i)
        {
            if (anyFieldSatisfies((*column)[i], isNaNField))
                return true;
        }
    }

    return false;
}

/// `has` compares array elements with the key values as raw `Field`s, whereas `MergeTreeSetIndex`
/// converts the elements to the key type with an accurate cast. The two agree only when the raw
/// representation of the set element type carries the same semantics as the key type. Counter-examples
/// (see `03916_has_to_in`): `DateTime` stores seconds while `Date` stores days, so
/// `has([toDateTime(...)], date_key)` is false at runtime while the cast maps the element onto the
/// matching `Date`; the cast pads a `FixedString` with zero bytes. An exact set atom built from such a pair
/// prunes rows that satisfy the predicate under `notHas`. Allow only pairs where the raw comparison
/// provably matches the cast:
///   - identical types (after stripping `Nullable` and `LowCardinality`);
///   - two native integers: both the `Field` comparison and the cast are numeric across widths and
///     signs (floats never get here - `prepareSetAtomsForHas` rejects them earlier, because the
///     set index considers two NaNs equal while `has` does not);
///   - an `Enum` next to a native integer: `has` compares enums numerically (see
///     `00674_has_array_enum`) and the cast accepts the codes of declared values;
///   - `DateTime` next to `DateTime64`, `Date` next to `Date32`: `has` compares them by value, an element the cast
///     changes relaxes the atom, and the cast rejects only elements that no `DateTime` or `Date` value equals. Two
///     `DateTime64` scales and `Time`/`Time64` are declined: their columns can hold values the cast rejects;
///   - `Nothing` on the element side: an all-NULL element never equals a non-NULL key value under
///     `has`, and the accurate-or-null cast likewise keeps it NULL, dropping it from the set;
///   - `Tuple` / `Array` / `Map` pairs require a stricter element-wise check (see `tupleCastIsPositional`
///     for tuples). Inside a container the runtime comparison is no longer accurate. `accurateEquals`
///     takes the same-type fast path for two container `Field`s and compares their children with the plain
///     `Field::operator==`, which requires the same carrier type (an `UInt64` child never equals an
///     `Int64` child even for the same value). So a nested pair is admissible only when both raw
///     `Field`s use the same integer carrier: two native integers of the same signedness, or an
///     `Enum` next to a *signed* native integer (both are carried as `Int64`);
///   - a `Variant` element is admissible when every contained alternative is, because the raw
///     `Field` of a `Variant` is its underlying value. Neither a `Variant` nor a `Dynamic` element
///     describes at the type level what the constant actually holds, so the caller narrows both to
///     the alternatives the constant column occupies before calling here; a bare `Dynamic` reaching
///     this check is declined.
/// `only_permuting_casts` restricts the rule to the casts that make the set element stand for a
/// *different* value than the one `has` compares at runtime - the by-name mappings, which make the
/// transformed set miss a matching row. Everything else it rejects is about the set being an exact
/// image of the predicate rather than an over-approximation of it, which a relaxed atom does not
/// need: it only reports `can_be_true`, and for that an over-approximation is sound.
static bool areTypesCompatibleForHasSetIndex(
    const DataTypePtr & set_element_type,
    const DataTypePtr & key_column_type,
    bool within_container = false,
    bool only_permuting_casts = false)
{
    const auto set_type = removeNullable(recursiveRemoveLowCardinality(set_element_type));
    const auto key_type = removeNullable(recursiveRemoveLowCardinality(key_column_type));

    if (isNothing(set_type))
        return true;

    if (set_type->equals(*key_type))
        return true;

    /// The cast between two `Enum` types maps by name while the raw comparison compares the codes, so
    /// the set element can stand for another code than the row the predicate matches holds.
    if (isEnum(set_type) && isEnum(key_type))
        return false;

    const bool set_is_native_integer = isNativeInteger(set_type);
    const bool key_is_native_integer = isNativeInteger(key_type);

    if (within_container)
    {
        /// Children of a container are compared with the plain `Field::operator==`, so the raw
        /// `Field` carriers must match: native integers of the same signedness, or an `Enum`
        /// (carried as `Int64`) next to a signed native integer.
        const bool set_is_signed_carrier = isNativeInt(set_type) || isEnum(set_type);
        const bool key_is_signed_carrier = isNativeInt(key_type) || isEnum(key_type);

        if (isNativeUInt(set_type) && isNativeUInt(key_type))
            return true;

        /// Two different `Enum` types never agree: the cast between them maps by name, while the
        /// raw comparison compares the codes.
        if (set_is_signed_carrier && key_is_signed_carrier && !(isEnum(set_type) && isEnum(key_type)))
            return true;
    }
    else
    {
        if (set_is_native_integer && key_is_native_integer)
            return true;

        if ((isEnum(set_type) && key_is_native_integer) || (set_is_native_integer && isEnum(key_type)))
            return true;

        if ((isDateTime(set_type) && isDateTime64(key_type)) || (isDateTime64(set_type) && isDateTime(key_type))
            || (isDateOrDate32(set_type) && isDateOrDate32(key_type)))
            return true;
    }

    if (const auto * set_variant_type = typeid_cast<const DataTypeVariant *>(set_type.get()))
    {
        for (const auto & alternative : set_variant_type->getVariants())
        {
            if (!areTypesCompatibleForHasSetIndex(alternative, key_type, within_container, only_permuting_casts))
                return false;
        }
        return true;
    }

    const auto * set_tuple_type = typeid_cast<const DataTypeTuple *>(set_type.get());
    const auto * key_tuple_type = typeid_cast<const DataTypeTuple *>(key_type.get());
    if (set_tuple_type && key_tuple_type)
    {
        const auto & set_elements = set_tuple_type->getElements();
        const auto & key_elements = key_tuple_type->getElements();

        if (!tupleCastIsPositional(*set_tuple_type, *key_tuple_type))
            return false;

        for (size_t i = 0; i < set_elements.size(); ++i)
        {
            if (!areTypesCompatibleForHasSetIndex(set_elements[i], key_elements[i], /*within_container=*/ true, only_permuting_casts))
                return false;
        }
        return true;
    }

    const auto * set_array_type = typeid_cast<const DataTypeArray *>(set_type.get());
    const auto * key_array_type = typeid_cast<const DataTypeArray *>(key_type.get());
    if (set_array_type && key_array_type)
        return areTypesCompatibleForHasSetIndex(
            set_array_type->getNestedType(), key_array_type->getNestedType(), /*within_container=*/ true, only_permuting_casts);

    const auto * set_map_type = typeid_cast<const DataTypeMap *>(set_type.get());
    const auto * key_map_type = typeid_cast<const DataTypeMap *>(key_type.get());
    if (set_map_type && key_map_type)
        return areTypesCompatibleForHasSetIndex(
                   set_map_type->getKeyType(), key_map_type->getKeyType(), /*within_container=*/ true, only_permuting_casts)
            && areTypesCompatibleForHasSetIndex(
                   set_map_type->getValueType(), key_map_type->getValueType(), /*within_container=*/ true, only_permuting_casts);

    /** A pair the rule does not describe is accepted for a relaxed atom only when the key side is a
      * `Dynamic`, which carries the element's value as it is, so the transformed set still
      * over-approximates what `has` compares at runtime.
      *
      * Anything else is declined even for a relaxed atom: relaxing permits false positives in
      * `can_be_true`, not turning a comparison that raises at runtime - `has([toIPv4('1.2.3.4')], x)`
      * over a `UInt32` column reports `Cannot compare DB::IPv4 with unsigned long` once a granule
      * reaches the filter - into an empty result.
      */
    if (only_permuting_casts && WhichDataType(key_type).isDynamic())
        return true;

    return false;
}

bool KeyCondition::areSetAndKeyTypesCompatibleForHas(DataTypes set_types, const SetAtomCandidate & candidate)
{
    while (set_types.size() < candidate.args_count)
    {
        DataTypes unpacked_set_types;
        bool has_tuple = false;

        for (const auto & set_type : set_types)
        {
            if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(set_type.get()))
            {
                has_tuple = true;
                const auto & tuple_elements = tuple_type->getElements();
                unpacked_set_types.insert(unpacked_set_types.end(), tuple_elements.begin(), tuple_elements.end());
            }
            else
            {
                unpacked_set_types.push_back(set_type);
            }
        }

        if (!has_tuple)
            return true;

        set_types = std::move(unpacked_set_types);
    }

    for (const auto & mapping : candidate.column_mappings)
    {
        const auto set_element_index = mapping.index_mapping.tuple_index;
        if (set_element_index >= set_types.size())
            return true;

        /// When the key is a chain of deterministic functions, the set element is pushed through the
        /// same chain before the comparison, so it is the chain's input - the column `has` compares
        /// against - whose equality semantics must match, not the key expression result.
        const auto & compared_type
            = mapping.set_transform ? mapping.set_transform->input_type : mapping.key_expr_type;

        /// With multiple key arguments the right-hand side of `has` is a tuple of key columns, so the
        /// per-index comparison happens between the children of two `Tuple` `Field`s - with the plain
        /// `Field::operator==`, not the accurate one.
        if (!areTypesCompatibleForHasSetIndex(
                set_types[set_element_index], compared_type, /*within_container=*/ candidate.args_count > 1,
                /*only_permuting_casts=*/ candidate.is_relaxed))
            return false;
    }

    return true;
}

std::optional<KeyCondition::RPNElement> KeyCondition::tryPrepareSetAtom(
    const Columns & set_columns,
    const DataTypes & set_types,
    SetAtomCandidate candidate,
    const DataTypePtr & has_element_type,
    const Set * source_set)
{
    chassert(set_types.size() == set_columns.size());
    if (candidate.column_mappings.empty())
        return std::nullopt;

    auto atom_set_columns = set_columns;
    auto atom_set_types = set_types;

    /// Special case: a single key expression computed from the whole predicate tuple, such as
    /// ORDER BY key_tuple (a single Tuple-typed key column) with predicate
    /// `key_tuple IN ((a, b), (c, d), ...)`, or a key-side transform of the tuple, such as
    /// `ORDER BY toString(tuple(a, b))`.
    if (candidate.args_count == 1 && candidate.column_mappings.size() == 1)
    {
        const auto & mapping = candidate.column_mappings.front();
        /// The transformed set must match the key expression's input layout.
        const bool key_is_transformed = mapping.set_transform.has_value();
        DataTypePtr key_type = removeNullable(
            key_is_transformed ? mapping.set_transform->input_type : mapping.key_expr_type);
        if (const auto * key_tuple_type = typeid_cast<const DataTypeTuple *>(key_type.get()))
        {
            const size_t tuple_size = key_tuple_type->getElements().size();

            /// The prepared set for `IN` can come as "unpacked" columns (one column per tuple element),
            /// but for a packed tuple key we must keep it as a single ColumnTuple so it can be cast to
            /// the key column type when preparing index conditions.
            if (atom_set_columns.size() > 1 && tuple_size == atom_set_types.size())
            {
                atom_set_columns = {ColumnTuple::create(atom_set_columns)};
                atom_set_types = {make_intrusive<DataTypeTuple>(atom_set_types)};
            }
        }
    }

    /// A relaxed `has` atom still needs a sound positive condition. Casts that permute
    /// named tuple fields or enum codes can otherwise remove matching values from the set.
    /// Validate each mapping, including the packed-tuple and additional wrapped atoms.
    if (has_element_type && !areSetAndKeyTypesCompatibleForHas({has_element_type}, candidate))
        return std::nullopt;

    /// `IN` asks the `Set`, which compares value carriers, while `has` compares values.
    const bool membership_compares_carriers = !has_element_type;
    bool set_is_exact = true;
    if (!tryPrepareSetColumnsForIndex(atom_set_columns, atom_set_types, candidate, membership_compares_carriers, set_is_exact))
        return std::nullopt;

    if (setElementsContainNaN(atom_set_columns, candidate))
        return std::nullopt;

    RPNElement element;
    element.relaxed = candidate.is_relaxed;
    std::vector<MergeTreeSetIndex::KeyTuplePositionMapping> indexes_mapping;
    indexes_mapping.reserve(candidate.column_mappings.size());
    for (auto & mapping : candidate.column_mappings)
        indexes_mapping.push_back(std::move(mapping.index_mapping));
    element.set_index = std::make_shared<MergeTreeSetIndex>(atom_set_columns, std::move(indexes_mapping), source_set);

    /// MergeTreeSetIndex constructor can sort and deduplicate the indexes mapping.
    const auto & adjusted_indexes_mapping = element.set_index->getIndexesMapping();
    for (const auto & index_mapping : adjusted_indexes_mapping)
        element.key_columns.push_back(index_mapping.key_index);

    /// Dropping tuple components or deduplicating mappings to the same key column prevents a 1:1
    /// set check. Positive membership becomes weaker, so its negation becomes stronger: for example,
    /// `tuple(i, i) NOT IN (tuple(1, 2))` would become `i NOT IN (1)`, and
    /// `NOT has([(1, 2)], tuple(i, i))` would become `NOT has([1], i)`. Both would reject `i = 1`,
    /// although it satisfies the original predicate. Mark the atom relaxed so single-point
    /// partition and minmax pruning cannot rely on its `can_be_false` or negate it as an exact check.
    ///
    /// A set that `tryPrepareSetColumnsForIndex` reports as inexact names key points that the predicate
    /// does not, for example through an element whose normalization into the key type lost information.
    /// Neither the negated atom excluding such a point nor the atom being certainly true over it can be
    /// relied on. The positive atom keeps the pruning it gets from the points the set does not hold.
    if (adjusted_indexes_mapping.size() < atom_set_types.size() || !set_is_exact)
        element.relaxed = true;

    return element;
}

void KeyCondition::appendSetAtoms(
    const Columns & set_columns,
    const DataTypes & set_types,
    SetIndexAnalysisResult analysis,
    bool allow_relaxed_pruning,
    AtomGroup & group,
    const DataTypePtr & has_element_type,
    const Set * source_set) const
{
    const size_t args_count = analysis.componentwise_candidate.args_count;

    /// Component and packed-tuple mappings can coexist even when they constrain the same key column.
    /// Key coverage only limits the additional wrapped-set candidates below.
    if (auto atom = tryPrepareSetAtom(
            set_columns, set_types, std::move(analysis.componentwise_candidate), has_element_type, source_set))
        group.atoms.emplace_back(std::move(*atom));

    if (analysis.packed_tuple_candidate)
        if (auto atom = tryPrepareSetAtom(
                set_columns, set_types, std::move(*analysis.packed_tuple_candidate), has_element_type, source_set))
            group.atoms.emplace_back(std::move(*atom));

    /// Atoms for the predicate's components and whole tuple take priority over additional
    /// wrapped-set candidates for the same key columns.
    std::vector<bool> has_atom_for_key_column(num_key_columns, false);
    for (const auto & atom : group.atoms)
    {
        for (size_t column_idx : atom.key_columns)
        {
            chassert(column_idx < num_key_columns);
            has_atom_for_key_column[column_idx] = true;
        }
    }

    /// Also add set-wrapping atoms for key columns that are deterministic functions of a predicate
    /// component, a scalar expression, or the packed tuple as a whole, by transforming the corresponding
    /// set values.
    for (auto & source : analysis.transform_sources)
    {
        for (auto & candidate : source.key_dags)
        {
            chassert(candidate.key_column_num < num_key_columns);
            if (has_atom_for_key_column[candidate.key_column_num])
                continue;

            MergeTreeSetIndex::KeyTuplePositionMapping mapping;
            mapping.tuple_index = source.component;
            mapping.key_index = candidate.key_column_num;

            const bool is_injective = isDeterministicTransformInjective(
                candidate.dag.actions->getActionsDAG(), candidate.dag.input_name, candidate.dag.output_name);
            /// A non-injective transform supplies only a necessary membership condition, whose
            /// complement cannot prune.
            if (!allow_relaxed_pruning && !is_injective)
                continue;

            SetAtomCandidate set_candidate;
            set_candidate.column_mappings.push_back({
                .index_mapping = std::move(mapping),
                .set_transform = std::move(candidate.dag),
                .key_expr_type = std::move(candidate.key_column_type)});
            /// A whole-tuple candidate consumes one packed set column, like `packed_tuple_candidate`.
            /// `tryPrepareSetAtom` repacks an unpacked set for the transform's tuple input.
            set_candidate.args_count = source.is_whole_tuple ? 1 : args_count;
            set_candidate.is_relaxed = !is_injective;

            auto candidate_atom = tryPrepareSetAtom(
                set_columns, set_types, std::move(set_candidate), has_element_type, source_set);

            /// Additional atoms for complement predicates must be exact. `tryPrepareSetAtom` can relax
            /// even an injective transform when its mapping covers only some tuple components.
            if (!candidate_atom || (!allow_relaxed_pruning && candidate_atom->relaxed))
                continue;

            for (size_t column_idx : candidate_atom->key_columns)
            {
                chassert(column_idx < num_key_columns);
                has_atom_for_key_column[column_idx] = true;
            }

            group.atoms.emplace_back(std::move(*candidate_atom));
        }
    }
}

void KeyCondition::prepareSetAtomsForIn(
    const RPNBuilderFunctionTreeNode & func,
    const BuildInfo & info,
    AtomGroup & group,
    bool allow_relaxed_pruning)
{
    if (func.getArgumentsSize() != 2)
        return;

    const RPNBuilderTreeNode & left_arg = func.getArgumentAt(0);

    auto analysis = tryAnalyzePredicateExpressionForSetIndex(left_arg, info);
    if (!analysis)
        return;

    const RPNBuilderTreeNode & right_arg = func.getArgumentAt(1);
    auto future_set = right_arg.tryGetPreparedSet();
    if (!future_set)
        return;

    const auto func_name = func.getFunctionName();
    const bool is_not_in = func_name == "notIn" || func_name == "globalNotIn" || func_name == "notNullIn" || func_name == "globalNotNullIn";

    /// `buildOrderedSetInplace` executes the subquery and consumes its plan.
    auto prepared_set = info.require_ready_sets || (info.require_ready_sets_for_not_in && is_not_in)
        ? future_set->getOrderedSetIfAlreadyBuilt(right_arg.getContext())
        : future_set->buildOrderedSetInplace(right_arg.getContext());
    if (!prepared_set)
        return;

    /// The index can be prepared if the elements of the set were saved in advance.
    if (!prepared_set->hasExplicitSetElements())
        return;

    /** Try to convert set columns to primary key columns.
      * Example: SELECT id FROM test_table WHERE id IN (SELECT 1);
      * In this example table `id` column has type UInt64, Set column has type UInt8. To use index
      * we need to convert set column to primary key column.
      */
    const auto set_columns = prepared_set->getSetElements();
    const auto set_types = future_set->getTypes();

    appendSetAtoms(set_columns, set_types, std::move(*analysis), allow_relaxed_pruning, group, /*has_element_type=*/ nullptr, prepared_set.get());
}

/// A `Variant` column describes at the type level every alternative it *may* hold, but a constant
/// array usually occupies only some of them. Judging such a constant by its declared alternatives
/// would decline exact pruning because of branches that carry no value at all, so narrow the type
/// down to the alternatives that are actually occupied. `ignored_discriminator` skips the shared
/// variant of a `Dynamic` column, which is handled by the caller.
static DataTypePtr narrowVariantToOccupiedAlternatives(
    const ColumnVariant & variant_column, const DataTypes & alternatives, std::optional<size_t> ignored_discriminator = {})
{
    DataTypes occupied_types;
    for (size_t i = 0; i < alternatives.size(); ++i)
    {
        if (ignored_discriminator && i == *ignored_discriminator)
            continue;
        if (!variant_column.getVariantByGlobalDiscriminator(i).empty())
            occupied_types.push_back(alternatives[i]);
    }

    /// A column with no occupied alternative holds nothing but NULLs, which never poison the set:
    /// they are either dropped by the accurate-or-null conversion or match the NULL of a `Nullable`
    /// key.
    if (occupied_types.empty())
        return make_intrusive<DataTypeNothing>();

    if (occupied_types.size() == 1)
        return occupied_types.front();

    return make_intrusive<DataTypeVariant>(occupied_types);
}

/// With `optimize_rewrite_has_to_in = 1`, the analyzer rewrites eligible `has(const_array, x)` calls
/// into `x IN ...`. This path also handles calls whose types prevent that rewrite, such as a
/// `Tuple` element or a `Nullable` needle.
/// A negated `has` over a constant haystack is folded into the complement leaf `notHas` (see
/// `canFoldToInverseRelation`), for which additional wrapped-set atoms must be exact, just as for
/// `notIn`. A negated `has` over a non-constant haystack keeps its `NOT` operator, but cannot produce
/// set atoms because this analysis requires a constant haystack.
void KeyCondition::prepareSetAtomsForHas(
    const RPNBuilderFunctionTreeNode & func,
    const BuildInfo & info,
    AtomGroup & group,
    bool allow_relaxed_pruning)
{
    chassert(func.getFunctionName() == "has" || func.getFunctionName() == "notHas");

    chassert(func.getArgumentsSize() == 2);

    /// Check if key usable
    const RPNBuilderTreeNode & key_arg = func.getArgumentAt(1);

    auto analysis = tryAnalyzePredicateExpressionForSetIndex(key_arg, info);
    if (!analysis)
        return;

    /// Check if array argument is usable
    const RPNBuilderTreeNode & array_arg = func.getArgumentAt(0);

    /// First argument of has() must be a constant array
    if (!array_arg.isConstant())
        return;

    auto column = array_arg.getConstantColumn();

    const auto * array_data_type = typeid_cast<const DataTypeArray *>(column.type.get());
    if (!array_data_type)
        return;

    const auto * const_column = assert_cast<const ColumnConst *>(column.column.get());
    const auto * array_col = assert_cast<const ColumnArray *>(const_column->getDataColumnPtr().get());

    const DataTypePtr & array_nested_type = array_data_type->getNestedType();

    /// `has` uses accurate equality for array elements, while MergeTreeSetIndex compares floating-point
    /// keys with ColumnVector::compareAt. In particular, `has([nan], nan)` is false but the set index
    /// considers the two NaNs equal. Do not build a set atom for arrays with floating-point elements,
    /// including nested tuple elements: using it under `notHas` could otherwise prune rows that satisfy
    /// the predicate.
    /// `Variant` and `Dynamic` elements are judged by the alternatives the constant column actually
    /// holds rather than by the declared ones, which is only known below, once the column data is at
    /// hand.
    const bool element_type_is_from_column
        = WhichDataType(*array_nested_type).isDynamic() || WhichDataType(*array_nested_type).isVariant();

    if (!element_type_is_from_column && typeContainsFloat(array_nested_type))
        return;

    const auto array_elements = array_col->getDataPtr();
    if (array_elements->empty())
    {
        /// has([], x) is always false and notHas([], x) is always true - we can fold the condition
        /// to a constant.
        group.atoms.emplace_back(func.getFunctionName() == "has" ? RPNElement::ALWAYS_FALSE : RPNElement::ALWAYS_TRUE);
        return;
    }

    /// Neither a `Dynamic` element nor an unoccupied `Variant` alternative describes what the
    /// constant actually holds, so derive the checked type from the column instead of the declared
    /// one. The narrowed type is what both the floating-point guard and the compatibility rule
    /// below are applied to.
    DataTypePtr checked_element_type = array_nested_type;
    if (WhichDataType(*array_nested_type).isDynamic())
    {
        const auto & dynamic_column = assert_cast<const ColumnDynamic &>(*array_elements);

        /// Values that overflowed into the shared variant are stored serialized and carry no
        /// type-level description, so their compatibility cannot be established.
        if (!dynamic_column.getSharedVariant().empty())
            return;

        checked_element_type = narrowVariantToOccupiedAlternatives(
            dynamic_column.getVariantColumn(),
            assert_cast<const DataTypeVariant &>(*dynamic_column.getVariantInfo().variant_type).getVariants(),
            dynamic_column.getSharedVariantDiscriminator());
    }
    else if (const auto * variant_element_type = typeid_cast<const DataTypeVariant *>(array_nested_type.get()))
    {
        checked_element_type = narrowVariantToOccupiedAlternatives(
            assert_cast<const ColumnVariant &>(*array_elements), variant_element_type->getVariants());
    }

    if (element_type_is_from_column && typeContainsFloat(checked_element_type))
        return;

    /// We do not need to unpack tuples inside, because `tryPrepareSetColumnsForIndex` will do it
    Columns set_columns = {array_elements};
    DataTypes set_types = {array_nested_type};

    appendSetAtoms(set_columns, set_types, std::move(*analysis), allow_relaxed_pruning, group, checked_element_type);
}


/** Allow to use two argument function with constant argument to be analyzed as a single argument function.
  * In other words, it performs "currying" (binding of arguments).
  * This is needed, for example, to support correct analysis of `toDate(time, 'UTC')`.
  */
class FunctionWithOptionalConstArg : public IFunctionBase
{
public:
    enum Kind
    {
        NO_CONST = 0,
        LEFT_CONST,
        RIGHT_CONST,
    };

    explicit FunctionWithOptionalConstArg(const FunctionBasePtr & func_) : func(func_) {}
    FunctionWithOptionalConstArg(const FunctionBasePtr & func_, const ColumnWithTypeAndName & const_arg_, Kind kind_)
        : func(func_), const_arg(const_arg_), kind(kind_)
    {
    }

    String getName() const override { return func->getName(); }

    const DataTypes & getArgumentTypes() const override { return func->getArgumentTypes(); }

    const DataTypePtr & getResultType() const override { return func->getResultType(); }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName & arguments) const override { return func->prepare(arguments); }

    ColumnPtr
    execute(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, bool dry_run) const override
    {
        if (kind == Kind::LEFT_CONST)
        {
            ColumnsWithTypeAndName new_arguments;
            new_arguments.reserve(arguments.size() + 1);
            new_arguments.push_back(const_arg);
            new_arguments.front().column = new_arguments.front().column->cloneResized(input_rows_count);
            for (const auto & arg : arguments)
                new_arguments.push_back(arg);
            return func->prepare(new_arguments)->execute(new_arguments, result_type, input_rows_count, dry_run);
        }
        if (kind == Kind::RIGHT_CONST)
        {
            auto new_arguments = arguments;
            new_arguments.push_back(const_arg);
            new_arguments.back().column = new_arguments.back().column->cloneResized(input_rows_count);
            return func->prepare(new_arguments)->execute(new_arguments, result_type, input_rows_count, dry_run);
        }
        return func->prepare(arguments)->execute(arguments, result_type, input_rows_count, dry_run);
    }

    bool isDeterministic() const override { return func->isDeterministic(); }

    bool isDeterministicInScopeOfQuery() const override { return func->isDeterministicInScopeOfQuery(); }

    bool hasInformationAboutMonotonicity() const override { return func->hasInformationAboutMonotonicity(); }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override { return func->isSuitableForShortCircuitArgumentsExecution(arguments); }

    IFunctionBase::Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        if (const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(func.get()))
        {
            if (dynamic_cast<FunctionDateOrDateTimeBase *>(adaptor->getFunction().get()) && kind == Kind::RIGHT_CONST)
            {
                auto time_zone = extractTimeZoneNameFromColumn(const_arg.column.get(), const_arg.name);

                const IDataType * type_ptr = &type;
                if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type_ptr))
                    type_ptr = low_cardinality_type->getDictionaryType().get();

                if (type_ptr->isNullable())
                    type_ptr = static_cast<const DataTypeNullable &>(*type_ptr).getNestedType().get();

                DataTypePtr type_with_time_zone;
                if (typeid_cast<const DataTypeDateTime *>(type_ptr))
                    type_with_time_zone = make_intrusive<DataTypeDateTime>(time_zone);
                else if (const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(type_ptr))
                    type_with_time_zone = make_intrusive<DataTypeDateTime64>(dt64->getScale(), time_zone);
                else
                    return {}; /// In case we will have other types with time zone

                return func->getMonotonicityForRange(*type_with_time_zone, left, right);
            }
        }
        return func->getMonotonicityForRange(type, left, right);
    }

    Kind getKind() const { return kind; }
    const ColumnWithTypeAndName & getConstArg() const { return const_arg; }

private:
    FunctionBasePtr func;
    ColumnWithTypeAndName const_arg;
    Kind kind = Kind::NO_CONST;
};

DataTypePtr getArgumentTypeOfMonotonicFunction(const IFunctionBase & func)
{
    const auto & arg_types = func.getArgumentTypes();
    if (const auto * func_ptr = typeid_cast<const FunctionWithOptionalConstArg *>(&func))
    {
        if (func_ptr->getKind() == FunctionWithOptionalConstArg::Kind::LEFT_CONST)
            return arg_types.at(1);
    }

    return arg_types.at(0);
}


bool KeyCondition::tryMatchKeyColumnThroughMonotonicChain(
    const RPNBuilderTreeNode & node,
    const BuildInfo & info,
    size_t & out_key_column_num,
    std::optional<size_t> & out_argument_num_of_space_filling_curve,
    DataTypePtr & out_key_res_column_type,
    MonotonicFunctionsChain & out_functions_chain,
    bool assume_function_monotonicity)
{
    std::vector<RPNBuilderFunctionTreeNode> chain_not_tested_for_monotonicity;
    DataTypePtr key_column_type;

    if (!tryMatchKeyColumnThroughMonotonicChainImpl(
        node, info, out_key_column_num, out_argument_num_of_space_filling_curve, key_column_type, chain_not_tested_for_monotonicity))
        return false;

    /// Build every chain function against a `LowCardinality`-stripped key type so the chain
    /// is later applied to a stripped column/type in `applyMonotonicFunctionsChainToRange`.
    /// Otherwise an explicit wrapper such as `CAST(lc_col, 'Int32')` would capture the
    /// `LowCardinality` type here and its `FunctionCast` dictionary-unpack wrapper would hit a
    /// `Bad cast` when fed the stripped column. Reachable via statistics part pruning, whose
    /// key columns keep their raw `LowCardinality` type.
    key_column_type = recursiveRemoveLowCardinality(key_column_type);

    for (auto it = chain_not_tested_for_monotonicity.rbegin(); it != chain_not_tested_for_monotonicity.rend(); ++it)
    {
        const auto & function = *it;

        /// A cast may be created with a conversion mode other than the one from the query context: the join key
        /// conversion and the runtime filters always remove the trailing zero bytes of a `FixedString` converted
        /// to `String`. Rebuilding such a cast by name would lose it, so keep the cast of the expression.
        const auto * dag_node = function.getDAGNode();
        FunctionBasePtr cast_of_expression;
        if (dag_node && dag_node->function_base && dag_node->children.size() == 2 && dag_node->children[1]->column
            && isColumnConst(*dag_node->children[1]->column)
            && (function.getFunctionName() == "CAST" || function.getFunctionName() == "_CAST"))
        {
            const auto & captured_cast = dag_node->function_base;
            const auto & captured_argument_type = captured_cast->getArgumentTypes()[0];
            if (captured_argument_type->equals(*key_column_type))
            {
                cast_of_expression = captured_cast;
            }
            else if (recursiveRemoveLowCardinality(captured_argument_type)->equals(*key_column_type)
                && anyInTypeTree(*key_column_type, [](const IDataType & t) { return isFixedString(t); }))
            {
                /// The key type has `LowCardinality` removed (see above), so create the same cast for it, with the
                /// conversion mode of the cast of the expression.
                if (auto strip_trailing_zeros = getCastFixedStringToStringStripTrailingZeros(*captured_cast))
                    cast_of_expression = createInternalCast(
                        {nullptr, key_column_type, ""}, captured_cast->getResultType(), CastType::nonAccurate, {},
                        node.getContext(), InternalCastSettings{.fixed_string_to_string_strip_trailing_zeros = strip_trailing_zeros});
            }
        }

        if (cast_of_expression)
        {
            const auto & func = cast_of_expression;
            if (!func->isDeterministicInScopeOfQuery() || (!assume_function_monotonicity && !func->hasInformationAboutMonotonicity()))
                return false;

            if (!assume_function_monotonicity && !isFunctionReallyMonotonic(*func, *key_column_type))
                return false;

            key_column_type = func->getResultType();
            ColumnWithTypeAndName const_arg{dag_node->children[1]->column, dag_node->children[1]->result_type, dag_node->children[1]->result_name};
            out_functions_chain.push_back(
                std::make_shared<FunctionWithOptionalConstArg>(func, const_arg, FunctionWithOptionalConstArg::Kind::RIGHT_CONST));
            continue;
        }

        /// Other functions, such as `toString`, capture the conversion mode from the scope where they were built, such as
        /// a subquery with its own `SETTINGS`, which may differ from the context of the read. Rebuild them with that mode.
        ContextPtr function_context = node.getContext();
        if (dag_node && dag_node->function_base)
        {
            if (auto strip_trailing_zeros = getFixedStringToStringStripTrailingZeros(*dag_node->function_base);
                strip_trailing_zeros
                && (!function_context
                    || function_context->getSettingsRef()[Setting::cast_fixed_string_to_string_strip_trailing_zeros] != *strip_trailing_zeros))
            {
                auto context_copy = Context::createCopy(function_context ? function_context : Context::getGlobalContextInstance());
                context_copy->setSetting("cast_fixed_string_to_string_strip_trailing_zeros", Field(*strip_trailing_zeros));
                function_context = std::move(context_copy);
            }
        }

        auto func_builder = FunctionFactory::instance().tryGet(function.getFunctionName(), function_context);
        if (!func_builder)
            return false;
        ColumnsWithTypeAndName arguments;
        ColumnWithTypeAndName const_arg;
        FunctionWithOptionalConstArg::Kind kind = FunctionWithOptionalConstArg::Kind::NO_CONST;
        if (function.getArgumentsSize() == 2)
        {
            if (function.getArgumentAt(0).isConstant())
            {
                const_arg = function.getArgumentAt(0).getConstantColumn();
                arguments.push_back(const_arg);
                arguments.push_back({ nullptr, key_column_type, "" });
                kind = FunctionWithOptionalConstArg::Kind::LEFT_CONST;
            }
            else if (function.getArgumentAt(1).isConstant())
            {
                arguments.push_back({ nullptr, key_column_type, "" });
                const_arg = function.getArgumentAt(1).getConstantColumn();
                arguments.push_back(const_arg);
                kind = FunctionWithOptionalConstArg::Kind::RIGHT_CONST;
            }

            /// If constant arg of binary operator is NULL, there will be no monotonicity.
            if (const_arg.column->isNullAt(0))
                return false;
        }
        else
            arguments.push_back({ nullptr, key_column_type, "" });
        auto func = func_builder->build(arguments);

        if (!func || !func->isDeterministicInScopeOfQuery() || (!assume_function_monotonicity && !func->hasInformationAboutMonotonicity()))
            return false;

        if (!assume_function_monotonicity && !isFunctionReallyMonotonic(*func, *key_column_type))
            return false;

        key_column_type = func->getResultType();
        if (kind == FunctionWithOptionalConstArg::Kind::NO_CONST)
            out_functions_chain.push_back(func);
        else
            out_functions_chain.push_back(std::make_shared<FunctionWithOptionalConstArg>(func, const_arg, kind));
    }

    out_key_res_column_type = key_column_type;

    return true;
}

/// Whether the node is `CAST(x, T)` where `T` is the type of `x` without `LowCardinality`, which keeps every value.
/// `optimize_rewrite_has_to_in` adds such a cast to a `LowCardinality` needle. `Bool` and `SimpleAggregateFunction(f, Bool)`
/// are excluded: the cast normalizes a raw byte other than 0 or 1 (e.g. from `reinterpret`) to 1.
static bool isCastDroppingLowCardinality(const RPNBuilderFunctionTreeNode & node)
{
    const auto function_name = node.getFunctionName();
    if ((function_name != "CAST" && function_name != "_CAST") || node.getArgumentsSize() != 2)
        return false;

    const auto & argument_type = node.getArgumentAt(0).getDAGNode()->result_type;
    if (!argument_type->lowCardinality())
        return false;

    const auto values_type = removeLowCardinalityAndNullable(argument_type);
    if (isBool(values_type) || isSimpleAggregateFunctionOfBool(*values_type))
        return false;

    return removeLowCardinality(argument_type)->getName() == node.getDAGNode()->result_type->getName();
}

bool KeyCondition::tryMatchKeyColumnThroughMonotonicChainImpl(
    const RPNBuilderTreeNode & node,
    const BuildInfo & info,
    size_t & out_key_column_num,
    std::optional<size_t> & out_argument_num_of_space_filling_curve,
    DataTypePtr & out_key_column_type,
    std::vector<RPNBuilderFunctionTreeNode> & out_functions_chain)
{
    /** By itself, the key column can be a functional expression. for example, `intHash32(UserID)`.
      * Therefore, use the full name of the expression for search.
      */
    const auto & sample_block = info.key_expr->getSampleBlock();

    String name = findKeyColumnName(node, info);

    auto it = name.empty() ? key_columns.end() : key_columns.find(name);
    if (key_columns.end() != it)
    {
        out_key_column_num = it->second;
        out_key_column_type = sample_block.getByName(name).type;
        return true;
    }

    /** The case of space-filling curves.
      * When the node is not a key column (e.g. mortonEncode(x, y))
      * but one of the arguments of a key column (e.g. x or y).
      *
      * For example, the table has ORDER BY mortonEncode(x, y)
      * and query has WHERE x >= 10 AND x < 15 AND y > 20 AND y <= 25
      *
      * We currently don't support such columns being wrapped in monotonic function chain,
      * e.g. WHERE x+1 = 101.
      */
    if (out_functions_chain.empty() && !key_space_filling_curves.empty())
    {
        /// The arguments of a curve are inputs of the key expression, not key columns, so `name` does not identify them.
        auto is_curve_argument = [&](const SpaceFillingCurveArgument & argument)
        {
            if (!info.key_structure)
                return argument.name == node.getColumnName();
            return argument.structural_class
                && *argument.structural_class == info.key_structure->classes->addSubtree(node.getDAGNode());
        };

        for (const auto & curve : key_space_filling_curves)
        {
            for (size_t i = 0, size = curve.arguments.size(); i < size; ++i)
            {
                if (is_curve_argument(curve.arguments[i]))
                {
                    out_key_column_num = curve.key_column_pos;
                    out_argument_num_of_space_filling_curve = i;
                    out_key_column_type = curve.arguments[i].type;
                    return true;
                }
            }
        }
    }

    if (node.isFunction())
    {
        auto function_node = node.toFunctionNode();

        /// A top-level `IN` atom builds its set via `prepareSetAtomsForIn`, but an `IN` wrapped in a
        /// larger expression reaches here as a chain link. Its set is not built for this analysis
        /// (and GLOBAL IN sets are filled later by ReadFromRemote), so keep all IN operators out of
        /// the monotonic function chain or pruning would execute them against an unbuilt set
        /// ("Not-ready Set").
        if (functionIsInOrGlobalInOperator(function_node.getFunctionName()))
            return false;

        /// The key column under such a cast is matched as the key column itself: the monotonicity of the cast
        /// is not known for every type, e.g. for `FixedString`, `UUID` or `Nullable(String)`.
        if (isCastDroppingLowCardinality(function_node) && !findKeyColumnName(function_node.getArgumentAt(0), info).empty())
            return tryMatchKeyColumnThroughMonotonicChainImpl(
                function_node.getArgumentAt(0),
                info,
                out_key_column_num,
                out_argument_num_of_space_filling_curve,
                out_key_column_type,
                out_functions_chain);

        size_t arguments_size = function_node.getArgumentsSize();
        if (arguments_size > 2 || arguments_size == 0)
            return false;

        out_functions_chain.push_back(function_node);

        bool result = false;
        if (arguments_size == 2)
        {
            if (function_node.getArgumentAt(0).isConstant())
            {
                result = tryMatchKeyColumnThroughMonotonicChainImpl(
                    function_node.getArgumentAt(1),
                    info,
                    out_key_column_num,
                    out_argument_num_of_space_filling_curve,
                    out_key_column_type,
                    out_functions_chain);
            }
            else if (function_node.getArgumentAt(1).isConstant())
            {
                result = tryMatchKeyColumnThroughMonotonicChainImpl(
                    function_node.getArgumentAt(0),
                    info,
                    out_key_column_num,
                    out_argument_num_of_space_filling_curve,
                    out_key_column_type,
                    out_functions_chain);
            }
        }
        else
        {
            result = tryMatchKeyColumnThroughMonotonicChainImpl(
                function_node.getArgumentAt(0),
                info,
                out_key_column_num,
                out_argument_num_of_space_filling_curve,
                out_key_column_type,
                out_functions_chain);
        }

        return result;
    }

    return false;
}

/** When table's key has expression with these functions from a column,
  * and when a column in a query is compared with a constant, such as:
  * CREATE TABLE (x String) ORDER BY toDate(x)
  * SELECT ... WHERE x LIKE 'Hello%'
  * we want to apply the function to the constant for index analysis,
  * but should modify it to pass on un-parsable values.
  */
[[clang::no_destroy]] static std::set<std::string_view> date_time_parsing_functions = {
    "toDate",
    "toDate32",
    "toTime",
    "toTime64",
    "toDateTime",
    "toDateTime64",
    "parseDateTimeBestEffort",
    "parseDateTimeBestEffortUS",
    "parseDateTime32BestEffort",
    "parseDateTime64BestEffort",
    "parseDateTime",
    "parseDateTimeInJodaSyntax",
};

/** The key functional expression constraint may be inferred from a plain column in the expression.
  * For example, if the key contains `toStartOfHour(Timestamp)` and query contains `WHERE Timestamp >= now()`,
  * it can be assumed that if `toStartOfHour()` is monotonic on [now(), inf), the `toStartOfHour(Timestamp) >= toStartOfHour(now())`
  * condition also holds, so the index may be used to select only parts satisfying this condition.
  *
  * To check the assumption, we'd need to assert that the inverse function to this transformation is also monotonic, however the
  * inversion isn't exported (or even viable for not strictly monotonic functions such as `toStartOfHour()`).
  * Instead, we can qualify only functions that do not transform the range (for example rounding),
  * which while not strictly monotonic, are monotonic everywhere on the input range.
  */
std::vector<KeyCondition::KeyWrappingChain> KeyCondition::collectKeyWrappingChains(
    ContextPtr context,
    const KeySubexpression & key_subexpression,
    const BuildInfo & info,
    bool first_match_only,
    std::function<bool(const IFunctionBase &, const IDataType &)> allow_key_function) const
{
    const auto & sample_block = info.key_expr->getSampleBlock();

    std::vector<KeyWrappingChain> result;

    for (const auto & node : info.key_expr->getNodes())
    {
        auto it = key_columns.find(node.result_name);
        if (it != key_columns.end())
        {
            std::stack<const ActionsDAG::Node *> chain;

            const auto * cur_node = &node;
            bool is_valid_chain = true;

            while (is_valid_chain)
            {
                if (key_subexpression.contains(*cur_node))
                    break;

                chain.push(cur_node);

                if (cur_node->type == ActionsDAG::ActionType::FUNCTION && cur_node->children.size() <= 2)
                {
                    const ActionsDAG::Node * next_node = nullptr;
                    for (const auto * arg : cur_node->children)
                    {
                        if (arg->column)
                            continue;

                        if (next_node)
                            is_valid_chain = false;

                        next_node = arg;
                    }

                    if (!next_node)
                        is_valid_chain = false;

                    /// next_node is the non-constant child of cur_node, so next_node->result_type
                    /// is the child's output type, which is the input type to cur_node's function.
                    if (is_valid_chain)
                        is_valid_chain = allow_key_function(*cur_node->function_base, *next_node->result_type);

                    cur_node = next_node;
                }
                else if (cur_node->type == ActionsDAG::ActionType::ALIAS)
                    cur_node = cur_node->children.front();
                else
                    is_valid_chain = false;
            }

            if (is_valid_chain && key_subexpression.contains(*cur_node))
            {
                KeyWrappingChain candidate;
                candidate.key_column_num = it->second;
                candidate.key_column_type = sample_block.getByName(it->first).type;

                bool candidate_valid = true;
                bool chain_is_positive = true;

                while (!chain.empty())
                {
                    const auto * func = chain.top();
                    chain.pop();

                    if (func->type != ActionsDAG::ActionType::FUNCTION)
                        continue;

                    auto func_name = func->function_base->getName();
                    auto func_base = func->function_base;

                    /// Monotonicity is asked over the function's argument type, which is the output
                    /// type of the node's single non-constant child (the descent loop above has
                    /// already established that exactly one such child exists).
                    const auto * input_child = func->children.front()->column ? func->children.back() : func->children.front();

                    /// If its cumulative monotonicity direction is negative, applying it to the constant
                    /// reverses range comparisons. For example, with `ORDER BY (intDiv(c0, 5) / -7)`,
                    /// `c0 < 0` becomes `divide(intDiv(c0, 5), -7) > divide(intDiv(0, 5), -7)`.
                    ///
                    /// Directions compose by parity: each non-increasing function reverses the current
                    /// direction, so two non-increasing functions preserve the original comparison.
                    auto monotonicity = func_base->getMonotonicityForRange(*input_child->result_type, Field(), Field());
                    if (!monotonicity.is_positive)
                        chain_is_positive = !chain_is_positive;

                    ColumnWithTypeAndName const_arg;
                    FunctionWithOptionalConstArg::Kind kind = FunctionWithOptionalConstArg::Kind::NO_CONST;

                    if (date_time_parsing_functions.contains(func_name))
                    {
                        const auto & func_arg_types = func_base->getArgumentTypes();

                        const bool has_string_argument = !func_arg_types.empty() && isStringOrFixedString(func_arg_types[0]);
                        const bool has_session_timezone = !context->getSettingsRef()[Setting::session_timezone].value.empty();

                        // Skipping analysis in case when it requires parsing datetime from string
                        // with `session_timezone` specified
                        if (has_string_argument && has_session_timezone)
                        {
                            candidate_valid = false;
                            break;
                        }

                        // Otherwise, in case when datetime parsing is required, rebuilding the function,
                        // to get its "-OrNull" version required for safe parsing, and not failing on
                        // values with incorrect format
                        if (has_string_argument)
                        {
                            ColumnsWithTypeAndName new_args;
                            for (const auto & type : func->function_base->getArgumentTypes())
                                new_args.push_back({nullptr, type, ""});

                            const auto func_builder = FunctionFactory::instance().tryGet(func_name + "OrNull", context);
                            if (!func_builder)
                            {
                                candidate_valid = false;
                                break;
                            }

                            func_base = func_builder->build(new_args);
                        }
                    }

                    // For single argument functions, the input may be used as-is, for binary functions,
                    // we'll produce a partially applied version of `func` with the reduced arity
                    if (func->children.size() == 2)
                    {
                        const auto * left = func->children[0];
                        const auto * right = func->children[1];
                        if (left->column)
                        {
                            const_arg = {left->result_type->createColumnConst(0, (*left->column)[0]), left->result_type, ""};
                            kind = FunctionWithOptionalConstArg::Kind::LEFT_CONST;
                        }
                        else
                        {
                            const_arg = {right->result_type->createColumnConst(0, (*right->column)[0]), right->result_type, ""};
                            kind = FunctionWithOptionalConstArg::Kind::RIGHT_CONST;
                        }
                    }

                    if (kind == FunctionWithOptionalConstArg::Kind::NO_CONST)
                        candidate.functions_chain.push_back(func_base);
                    else
                        candidate.functions_chain.push_back(std::make_shared<FunctionWithOptionalConstArg>(func_base, const_arg, kind));
                }

                if (candidate_valid)
                {
                    candidate.chain_is_positive = chain_is_positive;
                    result.push_back(std::move(candidate));

                    if (first_match_only)
                        return result;
                }
            }
        }
    }

    return result;
}

std::optional<KeyCondition::DeterministicKeyDag> KeyCondition::tryGetDeterministicKeyTransform(
    const RPNBuilderTreeNode & node, const BuildInfo & info) const
{
    const auto key_subexpression = findKeySubexpression(node, info, /*allow_modulo_legacy=*/ true);
    if (!key_subexpression)
        return std::nullopt;

    /// The set-tuple mapping needs exactly one key column per tuple component, so only
    /// the first match is collected.
    auto dags = collectKeyWrappingDags(*key_subexpression, info, /*first_match_only*/ true);
    if (dags.empty())
        return std::nullopt;
    return std::move(dags.front());
}

struct KeyCondition::RPNElement::Polygon
{
    using PointT = Geo::Point;
    using RingT = Geo::Ring;
    using BoxT = Geo::Box;

    /// Outer ring of the polygon. We do not store holes; index analysis only
    /// uses the outer boundary
    RingT ring;

    /// Bounding box of the ring, precomputed once when the RPN element is built
    /// Useful for quick rejection to avoid costly `intersects` checks
    BoxT bbox{};
};

KeyCondition::RPNElement::RPNElement()
    : polygon(std::make_shared<Polygon>())
{
}

KeyCondition::RPNElement::RPNElement(Function function_)
    : function(function_)
    , polygon(std::make_shared<Polygon>())
{
}

KeyCondition::RPNElement::RPNElement(Function function_, std::vector<size_t> key_columns_)
    : function(function_)
    , key_columns(std::move(key_columns_))
    , polygon(std::make_shared<Polygon>())
{
}

KeyCondition::RPNElement::RPNElement(Function function_, std::vector<size_t> key_columns_, const Range & range_)
    : function(function_)
    , range(range_)
    , key_columns(std::move(key_columns_))
    , polygon(std::make_shared<Polygon>())
{
}


/// Whether `shell` plus the hole rings in arguments 2..num_args-1 of `pointInPolygon` assemble into
/// a valid polygon. A hole argument that is not a constant ring of two-element numeric tuples
/// yields false, so an unrecognized shape is never taken for a hole-free polygon.
static bool holesAreValidForShell(
    const RPNBuilderFunctionTreeNode & func, size_t num_args, const KeyCondition::RPNElement::Polygon::RingT & shell)
{
    Geo::Polygon polygon;
    polygon.outer.assign(shell.begin(), shell.end());

    for (size_t i = 2; i < num_args; ++i)
    {
        Field hole_value;
        DataTypePtr hole_type;
        if (!func.getArgumentAt(i).tryGetConstant(hole_value, hole_type) || !WhichDataType(hole_type).isArray())
            return false;

        auto & hole = polygon.inners.emplace_back();
        for (const auto & elem : hole_value.safeGet<Array>())
        {
            if (elem.getType() != Field::Types::Tuple)
                return false;

            const auto & elem_tuple = elem.safeGet<Tuple>();
            if (elem_tuple.size() != 2)
                return false;

            auto x = applyVisitor(FieldVisitorConvertToNumber<Float64>(), elem_tuple[0]);
            auto y = applyVisitor(FieldVisitorConvertToNumber<Float64>(), elem_tuple[1]);
            hole.emplace_back(x, y);
        }
    }

    Geo::correct<Geo::Cartesian>(polygon);
    return Geo::isValid(Geo::GeometryParts(polygon), Geo::RingOrder::Clockwise);
}


/** This helper rewrites comparisons of the form "integer_key <op> Float64_literal" into semantically equivalent
  * integer-key predicates so that pruning can stay exact.
  *
  * Typical rewrites are:
  *   integral_col < 100000.5   => integral_col <= 100000
  *   integral_col > 100000.5   => integral_col >= 100001
  *   integral_col = 100000.5   => ALWAYS_FALSE
  *   integral_col != 100000.5  => ALWAYS_TRUE
  *
  * Additionally, if the literal is outside the representable range of the integer key, we can fold the predicate to a constant:
  *   UInt8_col < -0.5          => ALWAYS_FALSE
  *   UInt8_col >= -0.5         => ALWAYS_TRUE
  *   UInt8_col < 256.0         => ALWAYS_TRUE
  *   UInt8_col >= 256.0        => ALWAYS_FALSE
  *
  * Returns true when we rewrote const_value/const_type/func_name, or set out.function to ALWAYS_TRUE/FALSE.
  * Returns false when this comparison is not handled by this helper
  * (for example, non-integer key, non-Float64 literal, NULL/NaN literal, or unsupported operator).
  */
static bool tryRewriteFloatLiteralForIntKeyComparison(
    const DataTypePtr & key_type, Field & const_value, DataTypePtr & const_type, std::string & func_name, KeyCondition::RPNElement & out)
{
    if (const_value.isNull() || const_value.isNaN())
        return false;

    /// `isNativeInteger` types: Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64.
    if (!isNativeInteger(key_type) || const_value.getType() != Field::Types::Float64)
        return false;

    const Float64 float_val = const_value.safeGet<Float64>();

    const bool is_unsigned = key_type->isValueRepresentedByUnsignedInteger();
    const size_t type_size = key_type->getSizeOfValueInMemory();
    const bool is_supported_operator
        = (func_name == "less" || func_name == "lessOrEquals" || func_name == "greater" || func_name == "greaterOrEquals"
           || func_name == "equals" || func_name == "notEquals");

    if (!is_supported_operator)
        return false;

    const auto set_integer_constant = [&](Float64 value)
    {
        if (is_unsigned)
        {
            const_value = static_cast<UInt64>(value);
            const_type = make_intrusive<DataTypeUInt64>();
        }
        else
        {
            const_value = static_cast<Int64>(value);
            const_type = make_intrusive<DataTypeInt64>();
        }
    };

    /// We first classify whether the literal lies outside the representable key domain.
    bool above_max = false;
    bool below_min = false;
    if (is_unsigned)
    {
        /// Unsigned keys are always non-negative, so any negative literal is below the domain minimum.
        /// For example, key_type = UInt32 and literal = -0.5 means below_min = true.
        below_min = accurate::lessOp(float_val, UInt64{0});
        switch (type_size)
        {
            case sizeof(UInt8):
                above_max = accurate::greaterOp(float_val, std::numeric_limits<UInt8>::max());
                break;
            case sizeof(UInt16):
                above_max = accurate::greaterOp(float_val, std::numeric_limits<UInt16>::max());
                break;
            case sizeof(UInt32):
                above_max = accurate::greaterOp(float_val, std::numeric_limits<UInt32>::max());
                break;
            case sizeof(UInt64):
                above_max = accurate::greaterOp(float_val, std::numeric_limits<UInt64>::max());
                break;
            default:
                UNREACHABLE();
        }
    }
    else
    {
        /// For signed key types (Int8/16/32/64), we compare the Float64 literal against that type's min/max.
        /// For example, key_type = Int16 and literal = -40000.0 means below_min = true.
        switch (type_size)
        {
            case sizeof(Int8):
                above_max = accurate::greaterOp(float_val, std::numeric_limits<Int8>::max());
                below_min = accurate::lessOp(float_val, std::numeric_limits<Int8>::min());
                break;
            case sizeof(Int16):
                above_max = accurate::greaterOp(float_val, std::numeric_limits<Int16>::max());
                below_min = accurate::lessOp(float_val, std::numeric_limits<Int16>::min());
                break;
            case sizeof(Int32):
                above_max = accurate::greaterOp(float_val, std::numeric_limits<Int32>::max());
                below_min = accurate::lessOp(float_val, std::numeric_limits<Int32>::min());
                break;
            case sizeof(Int64):
                above_max = accurate::greaterOp(float_val, std::numeric_limits<Int64>::max());
                below_min = accurate::lessOp(float_val, std::numeric_limits<Int64>::min());
                break;
            default:
                UNREACHABLE();
        }
    }

    if (above_max)
    {
        /// The literal is above the key domain.
        /// For example, key_type = Int8 (key domain is [-128, 127]) and literal = 200.5.
        /// If the literal is above the key domain, we can fold the predicate to a constant.
        /// For example, Int8 key with literal 200.5 gives ALWAYS_TRUE for "<" and ALWAYS_FALSE for ">=".
        /// key <= literal; key < literal; key != literal
        /// Every key value is less than the literal, so the predicate is always true.
        if (func_name == "less" || func_name == "lessOrEquals" || func_name == "notEquals")
        {
            out.function = KeyCondition::RPNElement::ALWAYS_TRUE;
            return true;
        }

        /// key >= literal; key > literal; key = literal
        /// Every key value is less than the literal, so the predicate is always false.
        if (func_name == "greater" || func_name == "greaterOrEquals" || func_name == "equals")
        {
            out.function = KeyCondition::RPNElement::ALWAYS_FALSE;
            return true;
        }

        UNREACHABLE();
    }

    if (below_min)
    {
        /// The literal is below the key domain.
        /// For example, key_type = UInt16 (key domain is [0, 65535]) and literal = -0.5.
        /// If the literal is below the key domain, we can fold the predicate to a constant.
        /// For example, UInt8 key with literal -1.5 gives ALWAYS_TRUE for ">=" and ALWAYS_FALSE for "<=".
        /// key >= literal; key > literal; key != literal
        /// Every key value is greater than the literal, so the predicate is always true.
        if (func_name == "greater" || func_name == "greaterOrEquals" || func_name == "notEquals")
        {
            out.function = KeyCondition::RPNElement::ALWAYS_TRUE;
            return true;
        }

        /// key <= literal; key < literal; key = literal
        /// Every key value is greater than the literal, so the predicate is always false.
        if (func_name == "less" || func_name == "lessOrEquals" || func_name == "equals")
        {
            out.function = KeyCondition::RPNElement::ALWAYS_FALSE;
            return true;
        }

        UNREACHABLE();
    }

    const Float64 floored = std::floor(float_val);
    const bool is_exact = (float_val == floored);

    if (is_exact)
    {
        /// When the parsed Float64 value is already an integer, it can be represented directly in integer form
        /// with no semantic change for integer-key comparison.
        /// For example, key_type = Int64 and parsed literal value = 100000.0 keeps the operator and only rewrites literal type.
        set_integer_constant(floored);
        /// We intentionally keep the operator unchanged in this branch.
        return true;
    }

    /// Non-integer literals have no exact integer equality match, and strict/non-strict bounds can be normalized.
    /// For example, key_type = Int64 and literal = 100000.5 cannot satisfy equality for any integer key.
    if (func_name == "equals")
    {
        out.function = KeyCondition::RPNElement::ALWAYS_FALSE;
        return true;
    }

    if (func_name == "notEquals")
    {
        out.function = KeyCondition::RPNElement::ALWAYS_TRUE;
        return true;
    }

    if (func_name == "less" || func_name == "lessOrEquals")
    {
        /// For upper-bound predicates, floor(x) is the greatest integer that can still satisfy the predicate.
        /// For example, Int64 key and literal 100000.5 rewrites both "<" and "<=" to "<= 100000".
        func_name = "lessOrEquals";
        set_integer_constant(floored);
        return true;
    }

    if (func_name == "greater" || func_name == "greaterOrEquals")
    {
        /// For lower-bound predicates, ceil(x) is the smallest integer that can still satisfy the predicate.
        /// For example, Int64 key and literal 100000.5 rewrites both ">" and ">=" to ">= 100001".
        const Float64 ceiled = std::ceil(float_val);
        func_name = "greaterOrEquals";
        set_integer_constant(ceiled);
        return true;
    }

    UNREACHABLE();
}

namespace
{

/// A real NULL or a NaN. A `Null` field also carries the `-inf`/`+inf` stand-ins of a key range,
/// which neither a constant nor a key value ever is, so ask for a real NULL.
bool isRealNullOrNaN(const Field & field)
{
    const bool is_real_null = field.isNull() && !field.isPositiveInfinity() && !field.isNegativeInfinity();
    return is_real_null || field.isNaN();
}

/// Whether `field`, or a value inside it below a chain of `Tuple`s, satisfies `predicate` -
/// for `hasNullOrNaNInside`, whether it is a `NULL` or a `NaN`.
/// `Field::isNull` and `Field::isNaN` only look at the top level, while a whole-tuple comparison carries
/// its `NULL`s and `NaN`s inside a `Tuple`. An `Array` or a `Map` is not descended: its comparison is
/// `compareAt`-based, so it answers a definite value for a nested `NULL` and orders a nested `NaN`
/// exactly where the index does.
///
/// In a constant either makes the comparison against it "not true" for every row - `NULL` for a `NULL`
/// element and false for a `NaN` one - whatever the key values are. In key order both have a definite
/// position instead, so the range built from such a constant covers granules whose rows the predicate
/// rejects.
///
/// In a key bound it is the mirror case: a granule whose bound holds one cannot be proven wholly inside
/// a comparison range, because the row-level comparison of such a value is false (for a `NaN`) or
/// `NULL` (for a `NULL`), and `WHERE` rejects both, while key order gives the value a definite position.
///
/// A bound comes from stored key data, so the walk uses an explicit worklist that keeps the nesting
/// depth of the value off the native stack.
bool anyFieldBelowTuplesSatisfies(const Field & field, bool (*predicate)(const Field &))
{
    InlinedVectorWithMemoryTracking<const Field *, 16> pending{&field};

    while (!pending.empty())
    {
        const Field * current = pending.back();
        pending.pop_back();

        if (predicate(*current))
            return true;

        if (current->getType() == Field::Types::Tuple)
            for (const Field & element : current->safeGet<Tuple>())
                pending.push_back(&element);
    }

    return false;
}

bool hasNullOrNaNInside(const Field & field)
{
    if (field.getType() != Field::Types::Tuple)
        return isRealNullOrNaN(field);
    return anyFieldBelowTuplesSatisfies(field, isRealNullOrNaN);
}

/// Like `hasNullOrNaNInside`, but for a `NaN` only.
bool hasNaNInside(const Field & field)
{
    return anyFieldBelowTuplesSatisfies(field, isNaNField);
}

/// `ifNull(x, ...)` or `coalesce(x, ...)` that returns `x` as is: `x` cannot be NULL and has the result type.
bool isRedundantIfNullOrCoalesce(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.children.empty())
        return false;

    const auto & name = node.function_base->getName();
    if (name != "ifNull" && name != "coalesce")
        return false;

    const auto & first_argument = *node.children.front();
    return !canContainNull(*first_argument.result_type) && node.result_type->equals(*first_argument.result_type);
}

bool hasRedundantIfNullOrCoalesceBelow(const ActionsDAG::Node & node)
{
    std::unordered_set<const ActionsDAG::Node *> visited;
    std::vector<const ActionsDAG::Node *> stack(node.children.begin(), node.children.end());
    while (!stack.empty())
    {
        const auto * current = stack.back();
        stack.pop_back();
        if (!visited.insert(current).second)
            continue;

        if (isRedundantIfNullOrCoalesce(*current))
            return true;

        stack.insert(stack.end(), current->children.begin(), current->children.end());
    }
    return false;
}

using CopiedNodes = std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *>;

/// Copies `node` to `dag`, replacing every function below it that `isRedundantIfNullOrCoalesce` accepts with its first argument.
const ActionsDAG::Node & copyWithoutRedundantIfNullOrCoalesce(
    const ActionsDAG::Node & node, ActionsDAG & dag, CopiedNodes & copies, bool keep_node = false)
{
    if (!keep_node)
    {
        if (auto it = copies.find(&node); it != copies.end())
            return *it->second;

        if (isRedundantIfNullOrCoalesce(node))
        {
            const auto & copy = copyWithoutRedundantIfNullOrCoalesce(*node.children.front(), dag, copies);
            copies.emplace(&node, &copy);
            return copy;
        }
    }

    ActionsDAG::NodeRawConstPtrs children;
    children.reserve(node.children.size());
    for (const auto * child : node.children)
        children.push_back(&copyWithoutRedundantIfNullOrCoalesce(*child, dag, copies));

    const ActionsDAG::Node * copy = nullptr;
    switch (node.type)
    {
        case ActionsDAG::ActionType::INPUT:
            copy = &dag.addInput({node.column, node.result_type, node.result_name});
            break;
        case ActionsDAG::ActionType::COLUMN:
            copy = &dag.addColumn(node.column, node.result_type, node.result_name);
            break;
        case ActionsDAG::ActionType::ALIAS:
            copy = &dag.addAlias(*children.front(), node.result_name);
            break;
        case ActionsDAG::ActionType::ARRAY_JOIN:
            copy = &dag.addArrayJoin(*children.front(), {});
            break;
        case ActionsDAG::ActionType::FUNCTION:
            copy = &dag.addFunction(node.function_base, std::move(children), {});
            break;
        case ActionsDAG::ActionType::PLACEHOLDER:
            copy = &dag.addPlaceholder(node.result_name, node.result_type);
            break;
    }

    copies.emplace(&node, copy);
    return *copy;
}

}

bool KeyCondition::extractAtomFromTree(const RPNBuilderTreeNode & node, const BuildInfo & info, RPNElement & out)
{
    /// The structural classes of the nodes of the leaf are not kept, because the leaf can be in a temporary DAG (see below).
    SCOPE_EXIT({
        if (info.key_structure)
            info.key_structure->classes->clearTemporaryNodes();
    });

    AtomGroup group;
    extractAtomsFromTree(node, info, group);

    /// A leaf that does not match the key as it is can match it without `ifNull` and `coalesce` that return their first
    /// argument as is, e.g. `sipHash64(ifNull(p, 0)) = c` and the key `sipHash64(p)`.
    if (group.atoms.empty() && node.getContext()->getSettingsRef()[Setting::allow_key_condition_coalesce_rewrite]
        && hasRedundantIfNullOrCoalesceBelow(*node.getDAGNode()))
    {
        ActionsDAG dag;
        CopiedNodes copies;
        const auto & leaf = copyWithoutRedundantIfNullOrCoalesce(*node.getDAGNode(), dag, copies, /* keep_node */ true);
        extractAtomsFromTree(RPNBuilderTreeNode(&leaf, node.getContext()), info, group);
    }

    if (group.atoms.empty())
        return false;

    if (group.atoms.size() == 1)
    {
        out = std::move(group.atoms.front());
        return true;
    }

    /// A group intersects the masks of its atoms (see `pushAtomGroupMask`), so each of them must be an atom
    /// or a constant.
    chassert(std::ranges::none_of(group.atoms, [](const RPNElement & atom)
    {
        return atom.function == RPNElement::FUNCTION_AND || atom.function == RPNElement::FUNCTION_OR
            || atom.function == RPNElement::FUNCTION_NOT || atom.function == RPNElement::FUNCTION_ATOM_GROUP;
    }));
    out.function = RPNElement::FUNCTION_ATOM_GROUP;
    out.group_atoms = std::move(group.atoms);
    return true;
}

/// This function is called once for every leaf of the predicate tree, through `extractAtomFromTree`, the
/// callback of `RPNBuilder`. `RPNBuilder` walks the `WHERE` expression and handles the logical operators
/// itself, so only the nodes between them reach this function. For example, `WHERE a = 1 AND (b < 2 OR
/// c IN (1, 2))` has three leaves, and this function is called separately for `a = 1`, for `b < 2` and for
/// `c IN (1, 2)`.
///
/// For each leaf, it tries to build the atoms for all key columns that the leaf can constrain, one after
/// another. For example, for a table with `ORDER BY (toYYYYMM(ts), toDate(ts), ts)` and the simple
/// condition `WHERE ts >= X`, this call fills `group` with three atoms: `toYYYYMM(ts) >= toYYYYMM(X)`,
/// `toDate(ts) >= toDate(X)` and `ts >= X`.
///
/// `extractAtomFromTree` then makes the leaf one element of the RPN: its only atom, or a
/// `FUNCTION_ATOM_GROUP` of several. An empty group means that the leaf could not be analyzed, and
/// `RPNBuilder` turns it into `FUNCTION_UNKNOWN`.
void KeyCondition::extractAtomsFromTree(const RPNBuilderTreeNode & node, const BuildInfo & info, AtomGroup & group)
{
    chassert(group.atoms.empty());

    const auto * node_dag = node.getDAGNode();
    if (node_dag && node_dag->result_type->equals(DataTypeNullable(make_intrusive<DataTypeNothing>())))
    {
        /// If the inferred result type is Nullable(Nothing) at the query analysis stage,
        /// we don't analyze this node further as its condition will always be false.
        group.atoms.emplace_back(RPNElement::ALWAYS_FALSE);
        return;
    }

    if (node_dag && !info.columns_named_like_key_expressions.empty()
        && readsInputNamedIn(*node_dag, info.columns_named_like_key_expressions))
        return;

    /// A key expression is never non-deterministic, so a predicate that calls `rand` or `blockSize` (also inside a
    /// lambda body) is not computed by a key column with the same name.
    if (node_dag && !VirtualColumnUtils::isDeterministicInScopeOfQuery(node_dag))
        return;

    /// For example, `ORDER BY a` and `WHERE a = 1`. Here, the function is "equals".
    if (node.isFunction())
    {
        extractAtomsFromFunction(node, info, group);

        if ((group.atoms.empty() || multiple_key_columns_per_condition) && findKeySubexpression(node, info, /*allow_modulo_legacy=*/ false)
            && node.toFunctionNode().getFunctionBase()->isBooleanValued())
            extractBareColumnAtoms(node, info, group);
    }
    else
    {
        /// For example, `ORDER BY a` and `WHERE 0 AND a = 1`, where this leaf is the constant `0`.
        extractAtomsFromConstant(node, group);

        /// For example, `ORDER BY flag` and `WHERE flag`, where this leaf is the bare column `flag`.
        if (group.atoms.empty())
            extractBareColumnAtoms(node, info, group);
    }
}

void KeyCondition::extractAtomsFromFunction(const RPNBuilderTreeNode & node, const BuildInfo & info, AtomGroup & group)
{
    /** This function routes one predicate-leaf function to the matching extraction path. The supported
      * functions are the comparisons (< > = != <= >=, the `like` family, `match`, `startsWith`), the IN
      * family and `has`, the unary checks (`isNull`, `isNotNull`, `empty`, `notEmpty`), and
      * `pointInPolygon`. For binary functions one argument must be a constant, and the other must reach
      * key columns in one of the following ways.
      *
      * 1. The wrapping functions are in the predicate: the predicate expression is a key column wrapped
      *    in a chain of possibly-monotonic functions. For example, if the table has `ORDER BY time`,
      *    conditions like `toDate(time) = '2023-10-14'` or `toMonth(time) = 12` are analyzed. The
      *    discovered chain (`toDate`, `toMonth`) is stored in the atom and is applied to the granule
      *    key ranges at evaluation time.
      *
      * 2. The wrapping functions are in the table's key, the other way around: a key column is computed
      *    from the predicate column. For example, if the table has `ORDER BY toDate(time)`, the
      *    condition `time >= '2023-10-14 00:00:00'` is analyzed by applying `toDate` to the constant
      *    once, here at build time, which produces the relaxed atom
      *    `toDate(time) >= toDate('2023-10-14 00:00:00')`. Nothing is stored in the atom in this case
      *    (see the candidate sources in `extractComparisonAtomsForKeyArgument`).
      *
      * 3. The predicate expression is an argument of a space-filling curve in the key. For example, if
      *    the table has `ORDER BY mortonEncode(x, y)`, conditions like `x > c` and `y <= c` are
      *    analyzed.
      */
    auto func = node.toFunctionNode();
    const size_t num_args = func.getArgumentsSize();

    const std::string func_name = func.getFunctionName();

    const auto atom_it = atom_map.find(func_name);
    if (atom_it == atom_map.end())
        return;

    /// Complement predicates cannot prune through relaxed transformations. They can still produce
    /// relaxed deterministic atoms, which evaluation treats as unknown instead of using for pruning.
    const bool allow_relaxed_pruning = !no_relaxed_atom_functions.contains(func_name);

    /// This fills the function kind and the range/set of every prepared element in `group` via the
    /// `atom_map` builder. The set, unary and polygon builders reached from here always succeed and
    /// ignore the value argument; comparison atoms pass the real constant in
    /// `extractBinaryComparisonAtoms` instead.
    auto finalize_atoms = [&]
    {
        Field unused_value;
        for (auto & element : group.atoms)
        {
            /// Constant-folded elements (e.g. `has([], x)` folds to ALWAYS_FALSE) are already complete;
            /// the builder would overwrite their function kind.
            if (element.function == RPNElement::ALWAYS_TRUE || element.function == RPNElement::ALWAYS_FALSE)
                continue;

            [[maybe_unused]] const bool built = atom_it->second(element, unused_value);
            chassert(built);
        }
    };


    /// Only one atom is ever created for `pointInPolygon`.
    /// pointInPolygon((x, y), [(0, 0), (8, 4), (5, 8), (0, 2)])
    if (func_name == "pointInPolygon")
    {
        extractPointInPolygonAtom(func, info, group);
        finalize_atoms();
        return;
    }

    /// IN / NOT IN
    if (functionIsInOrGlobalInOperator(func_name))
    {
        prepareSetAtomsForIn(func, info, group, allow_relaxed_pruning);
        finalize_atoms();
        return;
    }

    /// has(const_array, key) / notHas(const_array, key)
    if (func_name == "has" || func_name == "notHas")
    {
        prepareSetAtomsForHas(func, info, group, allow_relaxed_pruning);
        finalize_atoms();
        return;
    }

    /// `empty(s)` and `notEmpty(s)` of a string are the same as `s = ''` and `s != ''`
    /// (`ConvertEmptyStringComparisonToFunctionPass` rewrites the latter to the former).
    /// Analyze them as these comparisons, so that keys computed from the string, like `cityHash64(s)`, are used as well.
    if (num_args == 1 && (func_name == "empty" || func_name == "notEmpty"))
    {
        const auto * arg_dag_node = func.getArgumentAt(0).getDAGNode();
        if (arg_dag_node && isString(removeNullable(removeLowCardinality(arg_dag_node->result_type))))
        {
            const auto string_type = make_intrusive<DataTypeString>();
            const ColumnWithTypeAndName empty_string{string_type->createColumnConst(1, Field(String())), string_type, {}};
            extractComparisonAtomsForKeyArgument(
                func.getArgumentAt(0),
                info,
                func_name == "empty" ? "equals" : "notEquals",
                empty_string,
                allow_relaxed_pruning,
                group);
            return;
        }
    }

    /// Unary functions over a key expression, like isNull(key), empty(key), etc.
    if (num_args == 1)
    {
        /// Type of expression containing key column
        DataTypePtr key_expr_type;

        /// Number of a key column (inside key_column_names array)
        size_t key_column_num = size_t(-1);

        /// For example, if the key is mortonEncode(x, y), and the atom is x, then the argument num is 0.
        std::optional<size_t> argument_num_of_space_filling_curve;

        MonotonicFunctionsChain chain;
        if (!tryMatchKeyColumnThroughMonotonicChain(
                func.getArgumentAt(0), info, key_column_num, argument_num_of_space_filling_curve, key_expr_type, chain))
            return;

        if (key_column_num == static_cast<size_t>(-1))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "`key_column_num` wasn't initialized. It is a bug.");

        /// empty/notEmpty produce a meaningful range only for String key columns.
        /// Usually, they are analyzed as the comparisons with an empty string above.
        if ((func_name == "empty" || func_name == "notEmpty") && !isString(removeNullable(key_expr_type)))
            return;

        /// The `isNull`/`isNotNull` atoms ignore the monotonic-functions chain (nulls are kept), so
        /// they are sound only for a bare key. A wrapped key (`isNull(ifNull(k, 0))`,
        /// `isNull(toDateTime(date32_k))`, ...) would otherwise be analyzed like `isNull(k)` and
        /// wrongly prune a granule the predicate does not cover; decline and fall back to a scan.
        /// Outer NULL-transparent identity casts are peeled first, see `classifyNullAtomOverChain`.
        if (func_name == "isNull" || func_name == "isNotNull")
        {
            switch (classifyNullAtomOverChain(chain))
            {
                case NullAtomOverChain::BareKey:
                    chain.clear();
                    break;
                case NullAtomOverChain::NeverNull:
                    group.atoms.emplace_back(func_name == "isNull" ? RPNElement::ALWAYS_FALSE : RPNElement::ALWAYS_TRUE);
                    return;
                case NullAtomOverChain::Decline:
                    return;
            }
        }

        RPNElement element;
        element.key_columns.push_back(key_column_num);
        element.monotonic_functions_chain = std::move(chain);
        element.argument_num_of_space_filling_curve = argument_num_of_space_filling_curve;

        group.atoms.emplace_back(std::move(element));
        finalize_atoms();
        return;
    }
    /// Binary comparisons of a key expression with a constant.
    else if (num_args == 2)
    {
        extractBinaryComparisonAtoms(func, info, func_name, allow_relaxed_pruning, group);
    }
    /// `LIKE pattern ESCAPE 'c'` and `NOT LIKE pattern ESCAPE 'c'` arrive here as a
    /// 3-argument function call `like(col, pattern, escape_char)`. Fold the escape
    /// character into the pattern and dispatch through the ordinary 2-argument handler.
    /// `ilike`/`notILike` are not in `atom_map` and were already rejected above.
    else if (num_args == 3 && (func_name == "like" || func_name == "notLike"))
    {
        Field pattern_field;
        DataTypePtr pattern_type;
        Field escape_field;
        DataTypePtr escape_type;
        if (!func.getArgumentAt(1).tryGetConstant(pattern_field, pattern_type)
            || !func.getArgumentAt(2).tryGetConstant(escape_field, escape_type)
            || pattern_field.getType() != Field::Types::String
            || escape_field.getType() != Field::Types::String)
            return;

        const String & escape_str = escape_field.safeGet<String>();
        /// Mirror the execution-layer validation in `FunctionsStringSearch::executeImpl`
        /// so a query with an invalid ESCAPE byte fails at planning time even if a
        /// downstream optimization would otherwise drop the original predicate.
        if (escape_str.size() != 1 || static_cast<unsigned char>(escape_str[0]) > 0x7F)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The ESCAPE argument of function {} must be a single ASCII character, got '{}'",
                func_name, escape_str);

        const ColumnWithTypeAndName rewritten_constant{
            pattern_type->createColumnConst(
                1, Field(likePatternWithCustomEscapeToLikePattern(pattern_field.safeGet<String>(), escape_str[0]))),
            pattern_type,
            {}};

        extractBinaryComparisonAtoms(
            func, info, func_name, allow_relaxed_pruning, group, &rewritten_constant);
    }
}

void KeyCondition::extractPointInPolygonAtom(const RPNBuilderFunctionTreeNode & func, const BuildInfo & info, AtomGroup & group)
{
    /// pointInPolygon((x, y), [(0, 0), (8, 4), (5, 8), (0, 2)])
    /// For polygons with holes, we will ignore the holes for the index analysis.
    /// (The additional polygon arguments are ignored as well.)

    const size_t num_args = func.getArgumentsSize();
    if (num_args < 2)
        return;

    Field point_field;
    DataTypePtr point_type;
    if (func.getArgumentAt(0).tryGetConstant(point_field, point_type))
        return;

    Field polygon_field;
    DataTypePtr polygon_type;
    if (!func.getArgumentAt(1).tryGetConstant(polygon_field, polygon_type))
        return;

    RPNElement element;

    /// Analyze the point argument. It is either a `tuple` function of two key columns,
    /// as in pointInPolygon((x, y), ...), or a single key column of type `Point`
    /// (or another Tuple of two numeric elements), as in pointInPolygon(coord, ...).

    auto point_argument = func.getArgumentAt(0);
    if (point_argument.isFunction()
        && point_argument.toFunctionNode().getFunctionName() == "tuple"
        && point_argument.toFunctionNode().getArgumentsSize() == 2)
    {
        auto first_argument = point_argument.toFunctionNode();
        for (size_t i = 0; i < 2; ++i)
        {
            auto name = findKeyColumnName(first_argument.getArgumentAt(i), info);
            auto it = name.empty() ? key_columns.end() : key_columns.find(name);
            if (it == key_columns.end())
            {
                element.key_columns.clear();
                break;
            }
            element.key_columns.push_back(it->second);
        }
    }

    if (element.key_columns.empty())
    {
        /// A whole key column (or key expression) of type Tuple of two coordinates,
        /// e.g. a `Point` column. Tuple values are ordered lexicographically, so the range
        /// of such key column constrains the coordinates of the point - see the evaluation
        /// in `checkInHyperrectangle`.
        auto name = findKeyColumnName(point_argument, info);
        auto it = name.empty() ? key_columns.end() : key_columns.find(name);
        if (it == key_columns.end())
            return;

        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(
            info.key_expr->getSampleBlock().getByName(name).type.get());
        if (!tuple_type || tuple_type->getElements().size() != 2
            || !isNativeNumber(tuple_type->getElements()[0])
            || !isNativeNumber(tuple_type->getElements()[1]))
            return;

        element.key_columns.push_back(it->second);
    }

    /// Analyze [(0, 0), (8, 4), (5, 8), (0, 2)]
    /// The polygon argument may be a constant of a wrapper type (Variant, Dynamic, ...)
    /// holding an array; only a plain Array constant can be turned into a skip-index atom.
    if (!WhichDataType(polygon_type).isArray())
        return;
    for (const auto & elem : polygon_field.safeGet<Array>())
    {
        if (elem.getType() != Field::Types::Tuple)
            return;

        const auto & elem_tuple = elem.safeGet<Tuple>();
        if (elem_tuple.size() != 2)
            return;

        auto x = applyVisitor(FieldVisitorConvertToNumber<Float64>(), elem_tuple[0]);
        auto y = applyVisitor(FieldVisitorConvertToNumber<Float64>(), elem_tuple[1]);
        element.polygon->ring.emplace_back(x, y);
    }

    Geo::correct<Geo::Cartesian>(element.polygon->ring);

    /// `correct` does not make a ring valid, and `intersects` at evaluation time only agrees with
    /// the algorithm the function evaluates for a ring that is. Prune only from a valid one.
    if (!Geo::isValid(Geo::GeometryParts(element.polygon->ring), Geo::RingOrder::Clockwise))
        return;

    /// Holes are not stored, so the evaluation tests the shell alone. That over-approximates the
    /// function only while the assembled shape is valid: for an invalid one the function can
    /// report a point the shell excludes.
    if (num_args > 2 && !holesAreValidForShell(func, num_args, element.polygon->ring))
        return;

    /// Store bounding box of the polygon so that we can quickly reject blocks/parts and avoid
    /// costly `intersects` checks
    element.polygon->bbox = Geo::envelope(Geo::PointsView(element.polygon->ring));

    group.atoms.emplace_back(std::move(element));
}

/// Return the prefix if the equality means exactly `startsWith(s, prefix)`.
static std::optional<ColumnWithTypeAndName> getBytePrefixForEquality(
    const RPNBuilderFunctionTreeNode & func, const RPNBuilderTreeNode & rhs)
{
    const auto name = func.getFunctionName();
    const auto num_args = func.getArgumentsSize();
    auto prefix = rhs;
    std::optional<RPNBuilderTreeNode> start;
    std::optional<RPNBuilderTreeNode> slice_length;

    if (name == "left" && num_args == 2)
    {
        /// `left(s, n) = 'ab'`
        slice_length = func.getArgumentAt(1);
    }
    else if (name == "substring" && num_args == 3)
    {
        /// `substring(s, start, n) = 'ab'`
        start = func.getArgumentAt(1);
        slice_length = func.getArgumentAt(2);
    }
    else if (name == "position" && num_args == 2)
    {
        /// `position(s, 'ab') = start`
        prefix = func.getArgumentAt(1);
        start = rhs;
    }
    else
        return {};

    const auto * input = func.getArgumentAt(0).getDAGNode()->getWithoutAlias();
    if (input->type != ActionsDAG::ActionType::INPUT || !isString(removeLowCardinalityAndNullable(input->result_type)))
        return {};

    Field value;
    DataTypePtr type;

    /// Both `substring` and `position` count bytes from one.
    if (start && (!start->tryGetConstant(value, type) || !isNativeInteger(type) || !accurateEquals(value, 1)))
        return {};

    /// `FixedString` equality can match a shorter string through zero padding.
    if (!prefix.tryGetConstant(value, type) || !isString(type))
        return {};

    const auto prefix_bytes = value.safeGet<String>().size();
    if (prefix_bytes == 0)
        return {};

    /// The slice must be exactly as long as the prefix. For example, `left('abc', 3) = 'ab'` is false.
    if (slice_length && (!slice_length->tryGetConstant(value, type) || !isNativeInteger(type) || !accurateEquals(value, prefix_bytes)))
        return {};

    return prefix.getConstantColumn();
}

/// A float and a `Decimal`, `DateTime64` or `Time64` value are compared as `Float64` (see `FunctionsComparison.h`), also as
/// elements of tuples, which the comparison pairs by position. Returns the type that `constant_type` takes when each such value
/// compared with a float key value is converted to `Float64`, which a key transform cannot round to the key type, and the
/// existing analysis of a `Float64` constant applies. Returns `nullptr` if a float element compared with a `Decimal` key element
/// does not name a single key value (the scalar case is checked by the key transforms). `constant_column` holds the single row.
/// Records the pairs and the non-positional tuple casts: they can occur in different elements.
static DataTypePtr getFloatComparisonTypeOfConstant(
    const DataTypePtr & key_type,
    const DataTypePtr & constant_type,
    const ColumnPtr & constant_column,
    bool is_tuple_element,
    bool & has_float_decimal_pair,
    bool & has_non_positional_cast)
{
    const auto key = removeLowCardinalityAndNullable(key_type);
    const auto value_type = removeLowCardinalityAndNullable(constant_type);
    if (isFloat(key) && isColumnedAsDecimal(value_type))
    {
        has_float_decimal_pair = true;
        const DataTypePtr comparison_type = make_intrusive<DataTypeFloat64>();
        return constant_type->isNullable() ? makeNullable(comparison_type) : comparison_type;
    }

    if (isColumnedAsDecimal(key) && isFloat(value_type))
    {
        if (!is_tuple_element)
            return constant_type;
        has_float_decimal_pair = true;
        if (floatValuesMissKeyValues(constant_column, constant_type, key, make_intrusive<DataTypeFloat64>()))
            return nullptr;
        return constant_type;
    }

    const auto * key_tuple = typeid_cast<const DataTypeTuple *>(key.get());
    const auto * value_tuple = typeid_cast<const DataTypeTuple *>(value_type.get());
    if (!key_tuple || !value_tuple)
        return constant_type;

    const auto nested_column = removeNullable(constant_column);
    const auto * column_tuple = typeid_cast<const ColumnTuple *>(nested_column.get());
    if (!column_tuple)
        return nullptr;

    if (!tupleCastIsPositional(*value_tuple, *key_tuple))
        has_non_positional_cast = true;

    DataTypes element_types = value_tuple->getElements();
    bool changed = false;
    const size_t size = std::min(key_tuple->getElements().size(), element_types.size());
    for (size_t i = 0; i < size; ++i)
    {
        auto element_type = getFloatComparisonTypeOfConstant(
            key_tuple->getElement(i), element_types[i], column_tuple->getColumnPtr(i),
            /*is_tuple_element*/ true, has_float_decimal_pair, has_non_positional_cast);
        if (!element_type)
            return nullptr;
        changed |= element_type != element_types[i];
        element_types[i] = std::move(element_type);
    }

    if (!changed)
        return constant_type;

    const DataTypePtr comparison_type = value_tuple->hasExplicitNames()
        ? make_intrusive<DataTypeTuple>(element_types, value_tuple->getElementNames())
        : make_intrusive<DataTypeTuple>(element_types);
    return constant_type->isNullable() ? makeNullable(comparison_type) : comparison_type;
}

void KeyCondition::extractBinaryComparisonAtoms(
    const RPNBuilderFunctionTreeNode & func,
    const BuildInfo & info,
    const std::string & func_name,
    bool allow_relaxed_pruning,
    AtomGroup & group,
    const ColumnWithTypeAndName * rewritten_constant)
{
    ColumnWithTypeAndName constant;

    /// Looking for func(key, const) or func(const, key).
    size_t const_arg_pos = 0;
    if (rewritten_constant)
    {
        /// `like(col, pattern, escape)` rewritten to `like(col, rewritten_pattern)` by the caller:
        /// the key is at position 0, the rewritten pattern is the constant.
        constant = *rewritten_constant;
        const_arg_pos = 1;
    }
    else if (func.getArgumentAt(1).isConstant())
    {
        constant = func.getArgumentAt(1).getConstantColumn();
        const_arg_pos = 1;
    }
    else if (func.getArgumentAt(0).isConstant())
    {
        constant = func.getArgumentAt(0).getConstantColumn();
        const_arg_pos = 0;
    }
    else
        return;

    const Field const_value = (*constant.column)[0];

    /// If the const operand is NULL, the atom will be always false.
    if (const_value.isNull())
    {
        /// `key <=> NULL` means "key IS NULL", not "key = NULL". Reuse the existing `isNull`
        /// atom (same handling as bare `key IS NULL`) so a Nullable PK / minmax index prunes
        /// to the NULL granule exactly, instead of declining and scanning every granule.
        if (func_name == "isNotDistinctFrom")
        {
            extractIsNullAtomForNotDistinctFrom(func.getArgumentAt(1 - const_arg_pos), info, group);
            return;
        }

        /// The native `Variant` comparison (`use_variant_default_implementation_for_comparisons = 0`)
        /// compares NULL as a value, and its result cannot be NULL.
        if (!canContainNull(*func.getDAGNode()->result_type))
            return;

        group.atoms.emplace_back(RPNElement::ALWAYS_FALSE);
        return;
    }

    const size_t key_arg_pos = 1 - const_arg_pos;
    const auto & key_arg = func.getArgumentAt(key_arg_pos);

    /// Comparisons with NaN are special:
    ///  - `x = NaN` is always false for non-NULL x (including NaN itself).
    ///  - `x != NaN` is always true for non-NULL x.
    /// For Nullable keys we must not fold to ALWAYS_TRUE/ALWAYS_FALSE because `NULL <op> NaN` is NULL.
    if (const_value.isNaN())
    {
        if (key_arg.isNullable())
            return;

        if (func_name == "notEquals")
        {
            group.atoms.emplace_back(RPNElement::ALWAYS_TRUE);
            return;
        }

        if (func_name == "equals")
        {
            group.atoms.emplace_back(RPNElement::ALWAYS_FALSE);
            return;
        }

        /// For other comparison operators, skip building the atom.
        return;
    }

    /// The two checks above only look at the top level of the constant. A `NULL` or a `NaN` nested in
    /// a `Tuple` - what a whole-tuple comparison carries - slips past them, and it makes an atom built
    /// from that constant unsound: at row level the comparison is `NULL` or false for every row, while
    /// in key order the constant has a definite position, so the range covers granules whose rows the
    /// predicate rejects. Nothing is pruned by such a range anyway, and the exact-count optimization
    /// would count those rows without ever evaluating the filter. The same holds once a key transform
    /// maps the constant into key space, which is where the nested value stops being visible at all.
    ///
    /// `isNotDistinctFrom` is the exception for a `NULL`: it compares a `Tuple` element-wise in the
    /// null-safe way, so a nested `NULL` is an ordinary value that matches only a `NULL` at the same
    /// position, and key order puts it in the same place for the key and the constant. A `NaN` nested
    /// in a `Tuple` is still rejected for it: `(nan, 1) <=> (nan, 1)` is false. One inside an `Array`
    /// or a `Map` is not: `[nan] <=> [nan]` is true, as in key order.
    const bool nested_null_is_ordinary_value = func_name == "isNotDistinctFrom";
    if (nested_null_is_ordinary_value ? hasNaNInside(const_value) : hasNullOrNaNInside(const_value))
        return;

    /// Normalize `const <op> key` to `key <op'> const`. Pattern functions cannot swap their operands:
    /// for example, `'p' LIKE key` cannot describe a key range, because the constant is the haystack.
    std::string normalized_func_name = func_name;
    if (key_arg_pos == 1)
    {
        const auto reversed = reverseComparisonOperator(normalized_func_name);
        if (reversed.empty())
            return;
        normalized_func_name = reversed;
    }

    /// Normalize the constant to the values the comparison uses before key transforms can round it to the key type.
    /// A `ColumnConst` wrapper can have zero rows in the filter DAG.
    const ColumnPtr constant_row = constant.column->cloneResized(1);
    bool has_float_decimal_pair = false;
    bool has_non_positional_cast = false;
    const auto comparison_type = getFloatComparisonTypeOfConstant(
        key_arg.getDAGNode()->result_type, constant.type, constant_row->convertToFullColumnIfConst(),
        /*is_tuple_element*/ false, has_float_decimal_pair, has_non_positional_cast);
    if (!comparison_type || (has_float_decimal_pair && has_non_positional_cast))
        return;

    if (comparison_type != constant.type)
    {
        constant.column = castColumn({constant_row, constant.type, constant.name}, comparison_type);
        constant.type = comparison_type;
    }

    extractComparisonAtomsForKeyArgument(key_arg, info, normalized_func_name, constant, allow_relaxed_pruning, group);

    /// Prefer a key on the full expression. Otherwise use the `startsWith` range for pruning only.
    if (group.atoms.empty() && normalized_func_name == "equals" && key_arg.isFunction())
    {
        const auto inner = key_arg.toFunctionNode();
        if (auto prefix = getBytePrefixForEquality(inner, func.getArgumentAt(const_arg_pos)))
            extractComparisonAtomsForKeyArgument(inner.getArgumentAt(0), info, "startsWith", *prefix, /*allow_relaxed_pruning*/ false, group);
    }
}

/// `key <=> NULL` is "key IS NULL", so it is analyzed with the `isNull` atom. That atom
/// ignores the monotonic-functions chain (nulls are kept), which is sound only for a BARE
/// key: a wrapped key (`ifNull(k, 0) IS NOT DISTINCT FROM NULL` is always false;
/// `toDateTime(date32_k) IS NOT DISTINCT FROM NULL` may raise) would be analyzed like
/// `isNull(k)` and prune a granule the predicate does not cover (wrong results). Such a key
/// gets no atom at all, which falls back to a scan and is always correct.
void KeyCondition::extractIsNullAtomForNotDistinctFrom(
    const RPNBuilderTreeNode & key_arg, const BuildInfo & info, AtomGroup & group)
{
    DataTypePtr key_expr_type;
    size_t key_column_num = size_t(-1);
    std::optional<size_t> argument_num_of_space_filling_curve;
    MonotonicFunctionsChain chain;

    if (!tryMatchKeyColumnThroughMonotonicChain(
            key_arg, info, key_column_num, argument_num_of_space_filling_curve, key_expr_type, chain))
        return;

    if (key_column_num == static_cast<size_t>(-1))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "`key_column_num` wasn't initialized. It is a bug.");

    switch (classifyNullAtomOverChain(chain))
    {
        case NullAtomOverChain::BareKey:
            chain.clear();
            break;
        case NullAtomOverChain::NeverNull:
            group.atoms.emplace_back(RPNElement::ALWAYS_FALSE);
            return;
        case NullAtomOverChain::Decline:
            return;
    }

    RPNElement element;
    element.key_columns.push_back(key_column_num);
    element.monotonic_functions_chain = std::move(chain);
    element.argument_num_of_space_filling_curve = argument_num_of_space_filling_curve;

    const auto atom_it = atom_map.find("isNull");
    [[maybe_unused]] const bool built = atom_it->second(element, {});
    chassert(built);

    group.atoms.emplace_back(std::move(element));
}

/// This is the shared core of comparison-atom extraction: the comparison is already in
/// `key_expr <op> const` form (`func_name` is the key-side operator, the constant is not
/// NULL or NaN). Besides `extractBinaryComparisonAtoms`, it also serves predicates that
/// only imply a comparison, such as a bare boolean column (`WHERE flag` implies
/// `flag != 0`, see `extractBareColumnAtoms`).
void KeyCondition::extractComparisonAtomsForKeyArgument(
    const RPNBuilderTreeNode & key_arg,
    const BuildInfo & info,
    const std::string & func_name,
    const ColumnWithTypeAndName & constant,
    bool allow_relaxed_pruning,
    AtomGroup & group)
{
    const auto candidates = collectComparisonAtomCandidates(key_arg, info, func_name, constant, allow_relaxed_pruning);
    if (candidates.empty())
        return;

    /// Candidates not yet marked relaxed are considered before already-relaxed ones.
    /// Source order alone is not a precision order: one key column can be reachable both
    /// through a relaxed monotonic transform and through an exact deterministic transform.
    /// For `ORDER BY negate(x)` and `WHERE x = 5`, the monotonic transform proposes the relaxed
    /// `negate(x) = -5` before the deterministic transform proposes the exact candidate for the
    /// same key column. Keeping the relaxed one would make the whole key condition relaxed
    /// (`isRelaxed`) and disable exact-range consumers such as `markRangesFromPKRange`.
    /// So emission runs in two passes: first candidates that can still produce an exact atom,
    /// including exact transformed candidates, then already-relaxed candidates for uncovered key columns.
    /// Within a pass, candidates keep the source priority order. Atom construction may further relax a
    /// candidate; selection does not rank completed atoms by final precision.
    std::vector<bool> has_atom_for_key_column(num_key_columns, false);

    for (bool relaxed_candidates_pass : {false, true})
    {
        for (const auto & candidate : candidates)
        {
            if (candidate.is_relaxed != relaxed_candidates_pass)
                continue;

            chassert(candidate.key_column_num < num_key_columns);
            if (has_atom_for_key_column[candidate.key_column_num])
                continue;

            auto atom = tryBuildComparisonAtom(candidate, func_name, key_arg.getContext());
            if (!atom)
                continue;

            group.atoms.emplace_back(std::move(*atom));
            has_atom_for_key_column[candidate.key_column_num] = true;
        }
    }
}

std::vector<KeyCondition::ComparisonAtomCandidate> KeyCondition::collectComparisonAtomCandidates(
    const RPNBuilderTreeNode & key_arg,
    const BuildInfo & info,
    const std::string & func_name,
    const ColumnWithTypeAndName & constant,
    bool allow_relaxed_pruning)
{
    const Field const_value = (*constant.column)[0];
    const DataTypePtr const_type = removeNullable(constant.type);
    chassert(!const_value.isNull() && !const_value.isNaN());

    /// Keep the original column: rebuilding a `Dynamic` or `Variant` from its `Field` loses the
    /// active alternative, such as an enum whose stored number differs from its string label.
    /// A constant column can have a zero-sized wrapper, so give transforms its single data row.
    ColumnWithTypeAndName constant_for_transform = constant;
    constant_for_transform.column = assert_cast<const ColumnConst &>(*constant.column).getDataColumnPtr();

    std::vector<ComparisonAtomCandidate> candidates;

    /// The constant was already pushed through a key-side recipe, so it compares
    /// against the key column directly and the check-time chain is empty.
    auto add_transformed_constant_candidate = [&](const TransformedConstant & transformed, bool is_relaxed)
    {
        candidates.push_back(ComparisonAtomCandidate{
            .key_column_num = transformed.key_column_num,
            .key_expr_type = transformed.key_column_type,
            .monotonic_functions_chain = {},
            .argument_num_of_space_filling_curve = std::nullopt,
            .const_value = transformed.value,
            .const_type = transformed.type,
            .const_is_fixed_string = transformed.is_fixed_string,
            .is_relaxed = is_relaxed,
            .reverse_comparison = transformed.reverse_comparison});
    };

    /// Candidates are collected from three sources in priority order. Atom selection preserves
    /// this order within each relaxation pass and keeps the first usable atom per key column.
    ///
    /// When `analyze_index_with_multiple_key_columns_per_condition` is disabled, the leaf keeps at
    /// most one candidate: the sources are consulted in the same priority order, but only until
    /// one of them contributes, and the transform sources collect only their first key-wrapping
    /// recipe (see `transformConstantByMonotonicKeyFunctions` and
    /// `transformConstantByDeterministicKeyFunctions`), so no discarded candidates are ever
    /// computed. A failed transform leaves that source empty, so a later source may still
    /// contribute. Once a candidate is collected, its failure during atom construction leaves
    /// the leaf without an atom; other sources are not consulted again.
    const auto source_may_contribute = [&] { return multiple_key_columns_per_condition || candidates.empty(); };

    /// 1. The direct key match handles `func(key_expr, const)` where `key_expr` is a
    /// (possibly monotonic) wrapping of a key column.
    {
        DataTypePtr key_expr_type;
        size_t key_column_num = size_t(-1);
        std::optional<size_t> argument_num_of_space_filling_curve;
        MonotonicFunctionsChain chain;

        /// Monotonicity is required because `checkInRange` does not inspect every value in the mark.
        /// It only inspects the left and right bounds and decides from those bounds whether the mark
        /// can satisfy the predicate. This is correct only when the function is monotonic on that range,
        /// because then all intermediate values stay between the transformed bounds (up to direction).
        /// If the function is not monotonic, intermediate values can behave differently from both bounds,
        /// and pruning based only on bounds can drop rows that actually match.
        /// For example, suppose the sorting key is `x`, the current mark covers values from `-2` to `3`,
        /// and the predicate is `x*x < 1`. At the two bounds, `x*x` is `4` and `9`, which do not satisfy
        /// the predicate, but inside the same mark at `x = 0`, `x*x` is `0`, which does satisfy it.
        /// So if we looked only at the bounds, we would incorrectly skip this mark.
        /// If `single_point` is true (`left mark == right mark`), `f` can be any deterministic function,
        /// because we evaluate only one value. In that case, monotonicity direction does not matter.
        const bool assume_function_monotonicity = single_point;
        if (tryMatchKeyColumnThroughMonotonicChain(
                key_arg,
                info,
                key_column_num,
                argument_num_of_space_filling_curve,
                key_expr_type,
                chain,
                assume_function_monotonicity))
        {
            if (key_column_num == static_cast<size_t>(-1))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "`key_column_num` wasn't initialized. It is a bug.");

            /// The predicate expression itself reaches a key column. The discovered chain stays
            /// in the atom, and the constant is used as-is.
            candidates.push_back(ComparisonAtomCandidate{
                .key_column_num = key_column_num,
                .key_expr_type = std::move(key_expr_type),
                .monotonic_functions_chain = std::move(chain),
                .argument_num_of_space_filling_curve = argument_num_of_space_filling_curve,
                .const_value = const_value,
                .const_type = const_type,
                .const_is_fixed_string = isFixedStringConstant(const_value, *constant_for_transform.column, const_type),
                .is_relaxed = false});
        }
    }

    /// A `Tuple` compares a `Dynamic` or `Variant` element as its active member, with that member's own conversion,
    /// which the cast of the constant into a key expression's input type in the sources below does not reproduce.
    if (isTuple(const_type) && typeHasValueCarriers(*const_type))
        return candidates;

    /// 2. The monotonic constant transform infers key constraints by transforming the
    /// constant with key functions. Such candidates are always relaxed, because the
    /// transformed range is a superset of the exact matches. A relaxed atom under a
    /// complement-producing function (see `no_relaxed_atom_functions`) would become
    /// stricter instead and could prune matching rows, which is why this source is
    /// gated.
    if (allow_relaxed_pruning && source_may_contribute())
    {
        auto transformed_candidates = transformConstantByMonotonicKeyFunctions(
            key_arg,
            info,
            func_name,
            constant_for_transform,
            [this](const IFunctionBase & func_base, const IDataType & type) -> bool
            {
                if (!func_base.hasInformationAboutMonotonicity())
                    return false;

                if (!isFunctionReallyMonotonic(func_base, type))
                    return false;

                /// `assumeNotNull` is not always monotonic on `Nullable` input:
                /// `NULL` sorts after every non-`NULL` value, but `assumeNotNull` maps a `NULL` row
                /// to an ordinary nested value, which then sorts among non-`NULL` keys instead of at
                /// the end.
                ///
                /// That would be unsafe if we were transforming a key range. Here we are doing
                /// something weaker: we only push the constant side of the predicate through the key
                /// expression, then build a relaxed atom from the transformed constant.
                ///
                /// Example:
                ///   key: `ORDER BY assumeNotNull(d)`, where `d` is `Nullable(Date)`
                ///   predicate: `d < '2015-01-01'`
                ///
                /// `NULL` constants are rejected before we get here, so the constant side is unchanged:
                /// `assumeNotNull('2015-01-01') = '2015-01-01'`.
                ///
                /// The relaxed rewrite is:
                ///   `d < '2015-01-01'` -> `assumeNotNull(d) <= '2015-01-01'`
                ///
                /// At pruning time, `checkInHyperrectangle` sees only the key range of the granule,
                /// `[k_min, k_max]`, where the key is `assumeNotNull(d)`.
                ///
                /// Suppose the granule values of `d` were `['2014-12-31', '2015-01-02']`.
                /// Then the key-sorted range is the same: `['2014-12-31', '2015-01-02']`.
                /// This range intersects `(-Inf, '2015-01-01']`, so we keep the granule.
                /// That is correct, because it contains a matching row.
                ///
                /// Suppose the granule values of `d` were `[NULL, '2016-01-01', '2035-01-01']`.
                /// The non-`NULL` rows are all to the right of the bound, but the `NULL` row may
                /// contribute some ordinary key value through `assumeNotNull`.
                /// If that key is `<= '2015-01-01'`, then the key range intersects
                /// `(-Inf, '2015-01-01']` and we keep the granule as a false positive.
                /// If that key is `> '2015-01-01'`, then pruning is still correct, because the
                /// original predicate is false for both the non-`NULL` rows and the `NULL` row.
                ///
                /// Suppose the relaxed atom does prune the granule.
                /// Then the key-sorted range is entirely to the right of the bound, for example
                /// `['2015-01-02', '2016-01-01']`.
                /// In that case the granule cannot contain any non-`NULL` row with
                /// `d < '2015-01-01'`, because such a row would contribute a key
                /// `<= '2015-01-01'` inside the same range.
                ///
                /// So the rewrite may over-read, but it does not incorrectly prune matching rows.
                ///
                /// The same argument applies to `>`, `>=`, `<=`, and `=`.
                /// It does not apply to `!=`: `notEquals` is in `no_relaxed_atom_functions`, so if
                /// analysis would need to push the constant through a monotonic function chain, we do
                /// not create a relaxed atom for `!=` on this path.
                if (func_base.getName() == "assumeNotNull")
                    return true;

                /// Range is irrelevant in this case.
                /// Monotonicity on defined values only is enough here: stored key values always
                /// belong to the subset on which the key expression evaluates (computing the sorting
                /// key at insert time would have thrown otherwise), and a constant outside of that
                /// subset is rejected by the guards in `applyFunctionChainToColumn`.
                auto monotonicity = func_base.getMonotonicityForRange(type, Field(), Field());
                return monotonicity.is_always_monotonic || monotonicity.is_always_monotonic_where_defined;
            });

        for (const auto & transformed : transformed_candidates)
            add_transformed_constant_candidate(transformed, /*is_relaxed*/ true);
    }

    /// 3. The deterministic constant transform contributes candidates for the key columns
    /// that the sources above did not reach. For example, with `ORDER BY (concat(s, '_x'), s)`
    /// and `WHERE s = 'b'`, the direct match covers only `s`, and this source adds the
    /// leading key column `concat(s, '_x')`. Duplicate candidates, including the trivial identity
    /// transform of a plain key column, are dropped during atom selection. An exact injective
    /// candidate from this source is considered before a relaxed monotonic one from source 2.
    /// Equality (in both polarities) is the only comparison that an arbitrary
    /// deterministic `f` translates: `x = c` implies `f(x) = f(c)`, but order
    /// comparisons are not preserved. A float zero `c` is the exception to the
    /// implication (see `transformConstantByDeterministicKeyFunctions`). `notEquals`
    /// is tolerable even though the transform may relax the atom (when the transform
    /// is not injective), because evaluation forces `can_be_false = true` for relaxed
    /// elements, so such an atom never prunes.
    /// `isNotDistinctFrom` with a non-NULL constant (the NULL constant case never reaches here)
    /// matches only values identical to the constant, so it translates the same way. A `NULL` nested
    /// in a `Tuple` constant is such a value for it: it matches only a `NULL` at the same position.
    if ((func_name == "equals" || func_name == "notEquals" || func_name == "isNotDistinctFrom")
        && source_may_contribute())
    {
        auto transformed_candidates = transformConstantByDeterministicKeyFunctions(
            key_arg, info, constant_for_transform, /*nested_null_is_ordinary_value*/ func_name == "isNotDistinctFrom");

        for (const auto & transformed : transformed_candidates)
            add_transformed_constant_candidate(transformed, /*is_relaxed*/ transformed.requires_relaxed_atom);
    }

    return candidates;
}

std::optional<KeyCondition::RPNElement> KeyCondition::tryBuildComparisonAtom(
    const ComparisonAtomCandidate & candidate, std::string func_name, const ContextPtr & context) const
{
    /// Atom construction proceeds in three stages.
    ///  1. It resolves the type mismatch between the matched key expression and the
    ///     constant, either by an exact `String` conversion (pattern constants are kept
    ///     as-is), or by the float-literal rewrite for integer keys (which may fold the
    ///     comparison to a constant), or by a conversion to the least supertype with
    ///     the corresponding cast appended to the check-time chain.
    ///  2. It weakens the comparison if the constant got relaxed anywhere: for example,
    ///     `x > 5` must weaken to `round(x) >= 5`.
    ///  3. It accounts for the transform's direction and builds the atom's range, retaining
    ///     the key column, check-time chain and relaxation flag.
    /// It returns `std::nullopt` when no sound comparison can be built for this candidate.
    bool is_relaxed = candidate.is_relaxed;

    DataTypePtr key_expr_type = candidate.key_expr_type;
    Field const_value = candidate.const_value;
    DataTypePtr const_type = candidate.const_type;
    MonotonicFunctionsChain chain = candidate.monotonic_functions_chain;

    /// What the chain actually produces, which is what any cast appended below will be fed. This
    /// stays unstripped: only the copy used to choose the comparison supertype is stripped.
    DataTypePtr chain_result_type
        = chain.empty() ? recursiveRemoveLowCardinality(key_expr_type) : chain.back()->getResultType();

    key_expr_type = recursiveRemoveLowCardinality(key_expr_type);

    DataTypePtr key_expr_type_not_null;
    bool key_expr_type_is_nullable = false;
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(key_expr_type.get()))
    {
        key_expr_type_is_nullable = true;
        key_expr_type_not_null = nullable_type->getNestedType();
    }
    else
        key_expr_type_not_null = key_expr_type;

    /// Native integers and `DateTime`/`DateTime64` are accurately compared without a cast.
    bool cast_not_needed
        = (isNativeInteger(key_expr_type_not_null) || isDateTimeOrDateTime64(key_expr_type_not_null))
        && (isNativeInteger(const_type) || isDateTimeOrDateTime64(const_type));

    /// The constant for the direct comparison, which must match `const_type`. The rewrite below changes
    /// only the `Range` bound, so the SQL comparison of the bulk minmax filtering keeps the original constant.
    Field direct_comparison_value;

    /// `Range` closes the open integer bound of a strict comparison by stepping it by 1, a whole second here;
    /// a scale-0 decimal compares the same and is not stepped.
    if (cast_not_needed && (func_name == "less" || func_name == "greater") && isDateTime64(key_expr_type_not_null)
        && assert_cast<const DataTypeDateTime64 &>(*key_expr_type_not_null).getScale() > 0)
    {
        direct_comparison_value = const_value;
        if (const_value.getType() == Field::Types::Int64)
            const_value = DecimalField<Decimal256>(Decimal256(const_value.safeGet<Int64>()), 0);
        else if (const_value.getType() == Field::Types::UInt64 || const_value.getType() == Field::Types::Bool)
            const_value = DecimalField<Decimal256>(Decimal256(const_value.safeGet<UInt64>()), 0);
    }

    if (!cast_not_needed && !key_expr_type_not_null->equals(*const_type))
    {
        if (const_value.getType() == Field::Types::String)
        {
            /// With `allow_implicit_string_conversion_in_like`, the haystack of a LIKE-family function
            /// over a non-string key is cast to `String` at execution time. There is no monotonic mapping
            /// from the key domain to the textual pattern, so such a condition is not analyzed.
            if (!isStringOrFixedString(key_expr_type_not_null)
                && (func_name == "like" || func_name == "notLike" || func_name == "ilike" || func_name == "notILike"))
                return std::nullopt;

            /// These functions use the constant as a string pattern or prefix.
            /// For example, if column is `FixedString` type, then in `startsWith(column, 'ab')`
            /// and `column LIKE 'ab%'`, `'ab'` is used to build the prefix range `['ab', 'ac')`.
            /// The literal must not be converted to the column type which is `FixedString`. If we
            /// first convert it to `FixedString(N)`, it becomes `'ab\0...'`, and the range is built from
            /// the padded value instead of from `'ab'`. This can lead to the upper bound being set to the
            /// next padded value, for example `['ab\0...', 'ab\0...\1')`, instead of to the next prefix
            /// range `['ab', 'ac')`. The padded range is too small and can miss values such as `'abc...'`
            /// that still satisfy `startsWith(column, 'ab')` and `column LIKE 'ab%'`.
            /// New functions should be added to this list only if their constant argument is used as a
            /// pattern or prefix in the same way.
            const bool should_keep_original_string_constant
                = isStringOrFixedString(key_expr_type_not_null)
                && (func_name == "like"
                || func_name == "notLike"
                || func_name == "startsWith"
                || func_name == "startsWithUTF8"
                || func_name == "match"
                || func_name == "fullMatch");

            if (!should_keep_original_string_constant)
            {
                /// A `FixedString(N)` constant is stored as a `String` `Field` of N bytes,
                /// right-padded with '\0', and compared zero-padded, so it can match more than
                /// the single padded value while `convertFieldToType` below builds a point
                /// range from the padding:
                ///   - against a `String` key it matches the family `value` + trailing '\0'*
                ///     (`'abc'`, `'abc\0'`, ...), not a point;
                ///   - against a narrower `FixedString(M)` key (N > M) it keeps the N padded
                ///     bytes, which no longer map into the key domain.
                /// Either way the point range is unsound and prunes matching granules, so
                /// decline this candidate. A wider-or-equal `FixedString(M)` key (`M >= N`) pads
                /// the constant into exactly one key value, so a point range is sound.
                /// `isFixedStringConstant` strips `LowCardinality` and `Nullable`: a wrapped constant such as
                /// `toFixedString(x, N)` with a non-literal length (`LowCardinality(FixedString(N))`)
                /// or `CAST(... AS LowCardinality(Nullable(FixedString(N))))` carries the same padded
                /// bytes and comparison semantics. Direct candidates only peel an outer `Nullable`, so
                /// a `LowCardinality(Nullable(FixedString(N)))` constant reaches here with the inner
                /// `Nullable` intact. Stripping both wrappers when identifying the constant's type prevents
                /// these forms from escaping the guard (the key type has both wrappers stripped above).
                /// The candidate identifies its own constant's type, resolving any active `Variant`
                /// or `Dynamic` member while its source column is still available.
                if (candidate.const_is_fixed_string && isStringOrFixedString(key_expr_type_not_null))
                {
                    const auto * fixed_key = typeid_cast<const DataTypeFixedString *>(key_expr_type_not_null.get());
                    if (!fixed_key || fixed_key->getN() < const_value.safeGet<String>().size())
                        return std::nullopt;
                }

                /// An `Enum` is compared with a `FixedString` by its name, with the trailing zero bytes of the `FixedString`
                /// removed (see `FunctionComparison::executeGeneric`), so the constant equals at most the one element whose
                /// name is exactly the constant without the trailing zero bytes. The order of the names is not the order
                /// of the key, so only the equality is analyzed. The conversion below would also accept a number as a name.
                if (candidate.const_is_fixed_string && isEnum(key_expr_type_not_null))
                {
                    if (func_name != "equals" && func_name != "notEquals")
                        return std::nullopt;

                    std::string_view name = const_value.safeGet<String>();
                    while (!name.empty() && name.back() == '\0')
                        name.remove_suffix(1);
                    if (!isEnumElementName(*key_expr_type_not_null, name))
                        return std::nullopt;
                    const_value = String(name);
                }

                /// With validation off, `equals`/`notEquals` fold an unknown enum literal to a
                /// constant instead of throwing, so the index must do the same instead of converting.
                /// Nullable keys are declined, as for NaN above: `NULL <op> 'x'` is NULL, not a constant.
                if (!validate_enum_literals_in_operators && isUnknownEnumElement(*key_expr_type_not_null, const_value))
                {
                    if (key_expr_type_is_nullable)
                        return std::nullopt;

                    if (func_name == "equals")
                        return RPNElement(RPNElement::ALWAYS_FALSE);
                    if (func_name == "notEquals")
                        return RPNElement(RPNElement::ALWAYS_TRUE);
                    return std::nullopt;
                }

                if (const auto * fixed_key = typeid_cast<const DataTypeFixedString *>(key_expr_type_not_null.get()))
                {
                    auto & bytes = const_value.safeGet<String>();
                    /// With a `Nullable` operand, `isNotDistinctFrom` compares a `FixedString` without its trailing zero bytes.
                    if (func_name == "isNotDistinctFrom" && !candidate.const_is_fixed_string && bytes.ends_with('\0'))
                        return std::nullopt;

                    /// `FixedString(N)` compares with a longer string as if zero-padded: zero bytes past N do not change the result.
                    const size_t n = fixed_key->getN();
                    if (bytes.size() > n && bytes.find_first_not_of('\0', n) == String::npos)
                        bytes.resize(n);
                }

                /// A string that does not parse as the key type, such as `'2026-07-16T12:30:45.123Z'` for a
                /// `DateTime64` key, cannot supply a comparison bound. The comparison itself may still accept
                /// it (for example, with `cast_string_to_date_time_mode = 'best_effort'`), so the index
                /// declines the candidate instead of failing the query.
                const_value = tryConvertFieldToType(const_value, *key_expr_type_not_null);
                if (const_value.isNull())
                    return std::nullopt;
                const_type = key_expr_type_not_null;
                /// `tryConvertFieldToType` keeps a string longer than `FixedString(N)` as is (its tail is
                /// not all zero bytes, see above). Such a bound is not a value of the key type, so label it
                /// as `String`: the comparison of `FixedString` with `String` zero-pads the shorter operand.
                if (const auto * fixed_key = typeid_cast<const DataTypeFixedString *>(key_expr_type_not_null.get());
                    fixed_key && const_value.safeGet<String>().size() > fixed_key->getN())
                    const_type = make_intrusive<DataTypeString>();
                /// This exact conversion preserves the candidate's relaxation state.
            }
        }
        else
        {
            /// Convert a float constant to exact integer bounds: no integer exists between
            /// `floor(x)` and `ceil(x)` for non-integer `x`. For example, `id < 100000.5`
            /// is equivalent to `id <= 100000` for an integer key column.
            RPNElement float_rewrite_element;
            const bool float_literal_was_rewritten = tryRewriteFloatLiteralForIntKeyComparison(
                key_expr_type_not_null, const_value, const_type, func_name, float_rewrite_element);
            if (float_literal_was_rewritten
                && (float_rewrite_element.function == RPNElement::ALWAYS_TRUE || float_rewrite_element.function == RPNElement::ALWAYS_FALSE))
            {
                /// Only a constant that describes the predicate exactly can fold here. A transformed constant
                /// usually has the type of its key column, but not always: with the key
                /// `if(isNotNull(1), b, toStringCutToZero(1))` for `b UInt64`, the analyzer folds the key to `b`,
                /// while the same expression applied to `b = 1e20` gives a `Float64`. A relaxed candidate
                /// only implies the predicate, so a fold of it to a constant is not sound: decline it.
                if (is_relaxed)
                    return std::nullopt;

                /// The comparison folded to a constant. Return it directly so `atom_map` does not
                /// overwrite its `ALWAYS_TRUE` or `ALWAYS_FALSE` function.
                float_rewrite_element.key_columns.push_back(candidate.key_column_num);
                return float_rewrite_element;
            }

            if (!float_literal_was_rewritten)
            {
                DataTypePtr common_type = tryGetLeastSupertype(DataTypes{key_expr_type_not_null, const_type});
                if (!common_type)
                    return std::nullopt;

                /// A `FixedString` key is compared with a value of another string-like type, such as
                /// an `Enum`, zero-padded, while the cast of the key to `String` keeps its padding.
                /// A range over the cast key would prune matching granules. A value that fits into
                /// the key width compares with the key as the value padded to the key width does,
                /// both for equality and for the order, so use the padded value instead, as for a
                /// `String` constant above. The functions that use the constant as a pattern or
                /// prefix are declined: padding would change the pattern.
                if (isFixedString(key_expr_type_not_null) && isString(common_type))
                {
                    if (func_name == "like" || func_name == "notLike" || func_name == "startsWith"
                        || func_name == "startsWithUTF8" || func_name == "match")
                        return std::nullopt;

                    /// The comparison removes the trailing zero bytes of the key (see `FunctionComparison::executeGeneric`),
                    /// so it agrees with the padded value only when the value does not end with a zero byte itself:
                    /// `toFixedString('a', 2) < CAST('a\0' AS Enum8('a\0' = 1))` is true, but the key `'a\0'` is not less
                    /// than the value padded to `'a\0'`.
                    Field as_string = tryConvertFieldToType(const_value, *common_type, const_type.get(), {});
                    if (as_string.isNull()
                        || as_string.safeGet<String>().size() > assert_cast<const DataTypeFixedString &>(*key_expr_type_not_null).getN()
                        || (!as_string.safeGet<String>().empty() && as_string.safeGet<String>().back() == '\0'))
                        return std::nullopt;

                    const_value = convertFieldToType(as_string, *key_expr_type_not_null);
                    if (const_value.isNull())
                        return std::nullopt;
                    common_type = key_expr_type_not_null;
                    const_type = key_expr_type_not_null;
                }

                /// A `FixedString` inside a composite type, such as `Array(FixedString(N))`, is compared with
                /// a `String` element of the other side zero-padded (`[toFixedString('a', 2)] = ['a']`), but
                /// the conversion to the common type keeps its padding, so neither the key nor the constant
                /// can be converted for a range: decline. Only the aligned elements that the conversion changes
                /// matter: in `Tuple(FixedString(2), UInt64)` compared with `tuple(toFixedString('a', 2), toUInt8(1))`,
                /// only the number is widened.
                /// The key and the constant are aligned with each other rather than with the common type: a pair of
                /// equal elements is converted to the same type on both sides, and a pair of different ones is
                /// compared with the semantics of the comparison, e.g. a `Tuple(String)` key converted to the `Dynamic`
                /// common type of a constant that holds `tuple(toFixedString('a', 2))`.
                if (conversionChangesAlignedLeaves(
                        key_expr_type_not_null, const_type, /*nested=*/ false,
                        [&](const DataTypePtr & key_leaf, const DataTypePtr & const_leaf, bool nested)
                        {
                            const bool key_has_fixed_string = anyInTypeTree(*key_leaf, [](const IDataType & t) { return isFixedString(t); })
                                && (nested || !isFixedString(key_leaf));
                            const bool const_may_have_fixed_string = nested
                                ? anyInTypeTree(*const_leaf, [](const IDataType & t) { return isFixedString(t) || isDynamic(t) || isObject(t); })
                                : valueMayHaveNestedFixedString(const_leaf, &const_value);
                            return key_has_fixed_string || const_may_have_fixed_string;
                        }))
                    return std::nullopt;

                if (!const_type->equals(*common_type))
                {
                    /// An unrepresentable constant cannot supply a comparison bound.
                    Field converted = tryConvertFieldToType(const_value, *common_type, const_type.get(), {});
                    if (converted.isNull())
                        return std::nullopt;

                    const_value = converted;
                    const_type = common_type;

                    /// Only an exact conversion preserves the candidate's precision. An `Enum` is compared with
                    /// a number by its value, which an integer supertype holds exactly.
                    if (!key_expr_type_not_null->equals(*common_type)
                        && !(isEnum(key_expr_type_not_null) && isNativeInteger(common_type)))
                        is_relaxed = true;
                }
                if (!key_expr_type_not_null->equals(*common_type))
                {
                    /// The single point case below accepts any cast, assuming that it keeps the comparison, which
                    /// does not hold for some casts of a `Tuple`, `Array` or `Map` key. Decline: another candidate may
                    /// convert the constant to the key type instead.
                    if (castChangesKeyComparison(key_expr_type_not_null, common_type))
                        return std::nullopt;

                    auto common_type_maybe_nullable = (key_expr_type_is_nullable && !common_type->isNullable())
                        ? DataTypePtr(make_intrusive<DataTypeNullable>(removeSimpleAggregateFunction(common_type, chain_result_type)))
                        : common_type;

                    /// Declared against the type this cast is actually given, not the stripped
                    /// `key_expr_type` used to pick the supertype.
                    auto func_cast = createInternalCast(
                        {chain_result_type, {}}, common_type_maybe_nullable, CastType::nonAccurate, {}, context);

                    /// A range containing a single value treats every function as positive monotonic.
                    if (!single_point && !func_cast->hasInformationAboutMonotonicity())
                        return std::nullopt;

                    chain.push_back(func_cast);
                }
            }
        }
    }

    /// The range endpoint must follow SQL comparison semantics, which do not order NaNs
    /// after finite values as the `Field` total order does.
    if (anyFieldSatisfies(const_value, isNaNField))
        return std::nullopt;

    /// A transformed constant must weaken the condition, for example `x > 5` becomes `round(x) >= 5`.
    /// For a strict bound over consecutive integers, the monotonic transform has pushed the inclusive bound
    /// next to the constant instead (see `transformConstantByMonotonicKeyFunctions`), which this non-strict
    /// comparison needs: `ts < '2026-01-11 00:00:00'` becomes `toDate(ts) <= '2026-01-10'`.
    if (is_relaxed)
        makeComparisonNonStrict(func_name);

    /// The constant has been transformed into the key-expression domain. If that
    /// transformation reverses order, reverse the comparison operator too.
    /// Symmetric operators such as `equals` and `notEquals` are unchanged.
    if (candidate.reverse_comparison)
    {
        if (auto reversed = reverseComparisonOperator(func_name); !reversed.empty())
            func_name = String(reversed);
    }

    RPNElement element;
    element.key_columns.push_back(candidate.key_column_num);
    element.monotonic_functions_chain = std::move(chain);
    element.argument_num_of_space_filling_curve = candidate.argument_num_of_space_filling_curve;
    element.relaxed = is_relaxed;

    const auto atom_it = atom_map.find(func_name);
    chassert(atom_it != atom_map.end());

    /// Outside an `Object` the key side carries the `UInt64` form of a boolean that `IColumn::get`
    /// produces. `Field` comparison inside a container reads the tag before the value, so a
    /// `Bool`-tagged element would order against the whole key domain, not against the booleans it holds.
    normalizeBoolFields(const_value);

    if (!atom_it->second(element, const_value))
        return std::nullopt;

    /// Only preserve exact comparisons. `relaxAtomsOverNaNHidingColumns` can later mark even an
    /// exact comparison as relaxed, which the bulk minmax expression handles separately.
    if (preserve_direct_comparisons && !element.relaxed)
        setDirectComparison(
            element, func_name, direct_comparison_value.isNull() ? const_value : direct_comparison_value, const_type);

    return element;
}

void KeyCondition::extractAtomsFromConstant(const RPNBuilderTreeNode & node, AtomGroup & group)
{
    Field const_value;
    DataTypePtr const_type;
    /// Constants without a boolean reading can occur inside `indexHint`, whose arguments
    /// are never evaluated. Such constants provide no information about matching rows.
    if (!node.tryGetConstant(const_value, const_type) || !const_type->canBeUsedInBooleanContext())
        return;

    /// For cases where it says, for example, `WHERE 0 AND something`.
    if (const_value.isNull())
        group.atoms.emplace_back(RPNElement::ALWAYS_FALSE);
    else if (const_value.getType() == Field::Types::UInt64)
        group.atoms.emplace_back(const_value.safeGet<UInt64>() ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE);
    else if (const_value.getType() == Field::Types::Int64)
        group.atoms.emplace_back(const_value.safeGet<Int64>() ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE);
    else if (const_value.getType() == Field::Types::Float64)
        group.atoms.emplace_back(const_value.safeGet<Float64>() != 0.0 ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE);
}

void KeyCondition::extractBareColumnAtoms(const RPNBuilderTreeNode & node, const BuildInfo & info, AtomGroup & group)
{
    /// A bare numeric column, or a 0/1 function that is itself a key expression, used directly as a boolean condition, for
    /// example `WHERE flag`, or `WHERE has(arr, 'x')` with `ORDER BY has(arr, 'x')`. We reach this point only for a leaf of
    /// the predicate tree, so this matches exactly the boolean-predicate positions that `RPNBuilder::traverseTree` descends to
    /// through `and` / `or` / `not` / `indexHint`. Treat the column as `key != 0` and hand it to the
    /// shared comparison machinery, so that every key column the column can constrain produces an
    /// atom, exactly as the explicit predicate `flag != 0` would (including multiple atoms per leaf).
    /// The negated form `WHERE NOT key` is covered for free: the surrounding `not` inverts the atoms.
    /// `LowCardinality` is handled through the nested type. See #89222.
    const auto * dag_node = node.getDAGNode();
    if (!dag_node)
        return;

    const DataTypePtr node_type = removeLowCardinality(dag_node->result_type);

    /// Skip a `Nullable` (or `LowCardinality(Nullable)`) column. Primary-key analysis maps a NULL
    /// key value to `+Inf` (for `NULLS LAST` ordering), so a granule that holds only NULL looks
    /// definitely outside `[0, 0]` and the `key != 0` atom would report it as an exact, definite
    /// match. But `WHERE nullable_key` is NULL for those rows and filters them out. Ordinary
    /// pruning only ever over-reads, so it stays correct, but the exact-count / implicit-projection
    /// optimization (`SELECT count() ... WHERE nullable_key`) would count such NULL-only granules
    /// without reading them and return a wrong result. Leaving the atom unset (`FUNCTION_UNKNOWN`)
    /// reverts to reading and filtering those rows, which is correct.
    /// Wide integers and `BFloat16` have no boolean reading, so treating them as `key != 0`
    /// would allow pruning rows for a predicate the row-level filter rejects.
    if (node_type->isNullable() || !node_type->canBeUsedInBooleanContext())
        return;

    /// `notEquals` is in `no_relaxed_atom_functions`, so the relaxed monotonic constant
    /// transform must stay disabled, same as for the explicit predicate.
    const auto zero_type = make_intrusive<DataTypeUInt8>();
    const ColumnWithTypeAndName zero{zero_type->createColumnConst(1, Field(UInt64(0))), zero_type, {}};
    extractComparisonAtomsForKeyArgument(
        node,
        info,
        "notEquals",
        zero,
        /*allow_relaxed_pruning=*/ false,
        group);
}


namespace
{

/// Intersects the hyperrectangles that bound each conjunction of `rpn` and writes the intersection back into
/// every hyperrectangle atom of the conjunction. `findHyperrectanglesForArgumentsOfSpaceFillingCurves`
/// collapses two bare hyperrectangle atoms joined by `AND` into one, but a predicate leaf with several atoms
/// keeps its hyperrectangle as an atom of its group, and other atoms can stand between the hyperrectangles of
/// a conjunction. The conjunction reads each of its hyperrectangle atoms only through its `AND`, so bounding
/// the whole conjunction is enough, and a hyperrectangle atom is relaxed, so a tighter one changes only
/// `can_be_true`. With `ORDER BY (mortonEncode(x, y), x + 1, y + 1)`, both leaves of `x = 0 AND y = 0` then
/// check [0, 0] × [0, 0] instead of a strip each.
void intersectHyperrectanglesOfConjunctions(KeyCondition::RPN & rpn)
{
    using RPNElement = KeyCondition::RPNElement;

    /// The hyperrectangle atoms that bound an operand on the evaluation stack, by the key column of their
    /// curve. All atoms of one curve hold the same hyperrectangle. Only a conjunction of leaves has them: the
    /// hyperrectangle of an operand of `OR` or `NOT` does not bound the result.
    using CurveAtoms = std::map<size_t, std::vector<RPNElement *>>;
    std::vector<CurveAtoms> operand_atoms;

    /// Intersects the hyperrectangles of the same curve and writes the result into all their atoms.
    /// Applies to both operands of a conjunction, and to the atoms of one leaf, which all bound that leaf.
    auto merge = [](CurveAtoms & into, CurveAtoms from)
    {
        for (auto & [curve_key_column, atoms] : from)
        {
            auto [it, inserted] = into.try_emplace(curve_key_column, std::move(atoms));
            if (inserted)
                continue;

            auto & merged = it->second;
            const Hyperrectangle hyperrectangle = intersect(
                merged.front()->space_filling_curve_args_hyperrectangle, atoms.front()->space_filling_curve_args_hyperrectangle);
            merged.insert(merged.end(), atoms.begin(), atoms.end());
            for (auto * atom : merged)
                atom->space_filling_curve_args_hyperrectangle = hyperrectangle;
        }
    };

    for (auto & element : rpn)
    {
        if (element.function == RPNElement::FUNCTION_AND)
        {
            chassert(operand_atoms.size() >= 2);
            CurveAtoms right = std::move(operand_atoms.back());
            operand_atoms.pop_back();
            merge(operand_atoms.back(), std::move(right));
        }
        else if (element.function == RPNElement::FUNCTION_OR)
        {
            chassert(operand_atoms.size() >= 2);
            operand_atoms.pop_back();
            operand_atoms.back().clear();
        }
        else if (element.function == RPNElement::FUNCTION_NOT)
        {
            chassert(!operand_atoms.empty());
            operand_atoms.back().clear();
        }
        else if (element.function == RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE)
        {
            operand_atoms.push_back(CurveAtoms{{element.getKeyColumn(), {&element}}});
        }
        else if (element.function == RPNElement::FUNCTION_ATOM_GROUP)
        {
            auto & atoms = operand_atoms.emplace_back();
            for (auto & atom : element.group_atoms)
                if (atom.function == RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE)
                    merge(atoms, CurveAtoms{{atom.getKeyColumn(), {&atom}}});
        }
        else
        {
            operand_atoms.emplace_back();
        }
    }
}

}

void KeyCondition::findHyperrectanglesForArgumentsOfSpaceFillingCurves()
{
    /// Traverse chains of AND with conditions on arguments of a space filling curve, and construct hyperrectangles from them.
    /// For example, a chain:
    ///   x >= 10 AND x <= 20 AND y >= 20 AND y <= 30
    /// will be transformed to a single atom:
    ///   args in [10, 20] × [20, 30]

    RPN new_rpn;
    new_rpn.reserve(rpn.size());

    auto num_arguments_of_a_curve = [&](size_t key_column_pos)
    {
        for (const auto & curve : key_space_filling_curves)
            if (curve.key_column_pos == key_column_pos)
                return curve.arguments.size();
        return 0uz;
    };

    auto is_range_of_curve_argument = [](const RPNElement & elem)
    {
        return elem.function == RPNElement::FUNCTION_IN_RANGE && elem.argument_num_of_space_filling_curve.has_value();
    };

    /// A range of an argument of a space-filling curve
    auto collapse_range_of_curve_argument = [&](const RPNElement & elem)
    {
        size_t arg_num = *elem.argument_num_of_space_filling_curve;
        size_t curve_total_args = num_arguments_of_a_curve(elem.getKeyColumn());

        /// If we didn't find a space-filling curve - replace the condition to unknown.
        if (!curve_total_args)
            return RPNElement();

        chassert(arg_num < curve_total_args);

        /// Replace the condition to a hyperrectangle

        Hyperrectangle hyperrectangle(curve_total_args, Range::createWholeUniverseWithoutNull());
        hyperrectangle[arg_num] = elem.range;

        RPNElement collapsed_elem;
        collapsed_elem.function = RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE;
        collapsed_elem.relaxed = true;
        collapsed_elem.key_columns = elem.key_columns;
        collapsed_elem.space_filling_curve_args_hyperrectangle = std::move(hyperrectangle);
        collapsed_elem.position_in_filter_rpn = elem.position_in_filter_rpn;
        return collapsed_elem;
    };

    for (const auto & elem : rpn)
    {
        if (is_range_of_curve_argument(elem))
        {
            new_rpn.push_back(collapse_range_of_curve_argument(elem));
            continue;
        }
        if (elem.function == RPNElement::FUNCTION_ATOM_GROUP)
        {
            /// The hyperrectangle stays an atom of its group and is not collapsed with the conditions of
            /// other leaves below; `intersectHyperrectanglesOfConjunctions` intersects it with them.
            auto & group = new_rpn.emplace_back(elem);
            for (auto & atom : group.group_atoms)
                if (is_range_of_curve_argument(atom))
                    atom = collapse_range_of_curve_argument(atom);
            continue;
        }
        if (elem.function == RPNElement::FUNCTION_AND && new_rpn.size() >= 2)
        {
            /// AND of two conditions

            const auto & cond1 = new_rpn[new_rpn.size() - 2];
            const auto & cond2 = new_rpn[new_rpn.size() - 1];

            /// Related to the same column of the key, represented by a space-filling curve

            if (cond1.key_columns == cond2.key_columns && cond1.function == RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE
                && cond2.function == RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE)
            {
                /// Intersect these two conditions (applying AND)

                RPNElement collapsed_elem;
                collapsed_elem.function = RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE;
                collapsed_elem.relaxed = true;
                collapsed_elem.key_columns = cond1.key_columns;
                collapsed_elem.space_filling_curve_args_hyperrectangle
                    = intersect(cond1.space_filling_curve_args_hyperrectangle, cond2.space_filling_curve_args_hyperrectangle);
                collapsed_elem.position_in_filter_rpn = cond1.position_in_filter_rpn;

                /// Replace the AND operation with its arguments to the collapsed condition

                new_rpn.pop_back();
                new_rpn.pop_back();
                new_rpn.push_back(std::move(collapsed_elem));
                continue;
            }
        }

        new_rpn.push_back(elem);
    }

    rpn = std::move(new_rpn);
    intersectHyperrectanglesOfConjunctions(rpn);
}


String KeyCondition::toString() const
{
    String res;
    for (size_t i = 0; i < rpn.size(); ++i)
    {
        if (i)
            res += ", ";
        res += rpn[i].toString();
    }
    return res;
}

KeyCondition::Description KeyCondition::getDescription() const
{
    /// This code may seem to be too difficult.
    /// Here we want to convert RPN back to tree, and also simplify some logical expressions like `and(x, true) -> x`.
    Description description;

    /// That's a binary tree. Explicit.
    /// Build and optimize it simultaneously.
    struct Node
    {
        enum class Type : uint8_t
        {
            /// Leaf, which is RPNElement.
            Leaf,
            /// Leafs, which are logical constants.
            True,
            False,
            /// Binary operators.
            And,
            Or,
        };

        Type type{};

        /// Only for Leaf
        const RPNElement * element = nullptr;
        /// This means that logical NOT is applied to leaf.
        bool negate = false;

        std::unique_ptr<Node> left = nullptr;
        std::unique_ptr<Node> right = nullptr;
    };

    /// The algorithm is the same as in KeyCondition::checkInHyperrectangle
    /// We build a pair of trees on stack. For checking if key condition may be true, and if it may be false.
    /// We need only `can_be_true` in result.
    struct Frame
    {
        std::unique_ptr<Node> can_be_true;
        std::unique_ptr<Node> can_be_false;
    };

    /// Combine two subtrees using logical operator.
    auto combine = [](std::unique_ptr<Node> left, std::unique_ptr<Node> right, Node::Type type)
    {
        /// Simplify operators with for one constant condition.

        if (type == Node::Type::And)
        {
            /// false AND right
            if (left->type == Node::Type::False)
                return left;

            /// left AND false
            if (right->type == Node::Type::False)
                return right;

            /// true AND right
            if (left->type == Node::Type::True)
                return right;

            /// left AND true
            if (right->type == Node::Type::True)
                return left;
        }

        if (type == Node::Type::Or)
        {
            /// false OR right
            if (left->type == Node::Type::False)
                return right;

            /// left OR false
            if (right->type == Node::Type::False)
                return left;

            /// true OR right
            if (left->type == Node::Type::True)
                return left;

            /// left OR true
            if (right->type == Node::Type::True)
                return right;
        }

        return std::make_unique<Node>(Node{
                .type = type,
                .left = std::move(left),
                .right = std::move(right)
            });
    };

    std::vector<Frame> rpn_stack;
    const auto apply_element = [&](const RPNElement & element)
    {
        switch (element.function)
        {
            case RPNElement::FUNCTION_UNKNOWN:
            {
                auto can_be_true = std::make_unique<Node>(Node{.type = Node::Type::True});
                auto can_be_false = std::make_unique<Node>(Node{.type = Node::Type::True});
                rpn_stack.emplace_back(Frame{.can_be_true = std::move(can_be_true), .can_be_false = std::move(can_be_false)});
                break;
            }
            case RPNElement::FUNCTION_IN_RANGE:
            case RPNElement::FUNCTION_NOT_IN_RANGE:
            case RPNElement::FUNCTION_IS_NULL:
            case RPNElement::FUNCTION_IS_NOT_NULL:
            case RPNElement::FUNCTION_IN_SET:
            case RPNElement::FUNCTION_NOT_IN_SET:
            case RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE:
            case RPNElement::FUNCTION_POINT_IN_POLYGON:
            {
                auto can_be_true = std::make_unique<Node>(Node{.type = Node::Type::Leaf, .element = &element, .negate = false});
                auto can_be_false = std::make_unique<Node>(Node{.type = Node::Type::Leaf, .element = &element, .negate = true});
                rpn_stack.emplace_back(Frame{.can_be_true = std::move(can_be_true), .can_be_false = std::move(can_be_false)});
                break;
            }
            case RPNElement::FUNCTION_NOT:
                chassert(!rpn_stack.empty());

                std::swap(rpn_stack.back().can_be_true, rpn_stack.back().can_be_false);
                break;
            case RPNElement::FUNCTION_AND:
            {
                chassert(!rpn_stack.empty());
                auto arg1 = std::move(rpn_stack.back());

                rpn_stack.pop_back();

                chassert(!rpn_stack.empty());
                auto arg2 = std::move(rpn_stack.back());

                Frame frame;
                frame.can_be_true = combine(std::move(arg1.can_be_true), std::move(arg2.can_be_true), Node::Type::And);
                frame.can_be_false = combine(std::move(arg1.can_be_false), std::move(arg2.can_be_false), Node::Type::Or);

                rpn_stack.back() = std::move(frame);
                break;
            }
            case RPNElement::FUNCTION_OR:
            {
                chassert(!rpn_stack.empty());
                auto arg1 = std::move(rpn_stack.back());

                rpn_stack.pop_back();

                chassert(!rpn_stack.empty());
                auto arg2 = std::move(rpn_stack.back());

                Frame frame;
                frame.can_be_true = combine(std::move(arg1.can_be_true), std::move(arg2.can_be_true), Node::Type::Or);
                frame.can_be_false = combine(std::move(arg1.can_be_false), std::move(arg2.can_be_false), Node::Type::And);

                rpn_stack.back() = std::move(frame);
                break;
            }
            case RPNElement::ALWAYS_FALSE:
            {
                auto can_be_true = std::make_unique<Node>(Node{.type = Node::Type::False});
                auto can_be_false = std::make_unique<Node>(Node{.type = Node::Type::True});

                rpn_stack.emplace_back(Frame{.can_be_true = std::move(can_be_true), .can_be_false = std::move(can_be_false)});
                break;
            }
            case RPNElement::ALWAYS_TRUE:
            {
                auto can_be_true = std::make_unique<Node>(Node{.type = Node::Type::True});
                auto can_be_false = std::make_unique<Node>(Node{.type = Node::Type::False});
                rpn_stack.emplace_back(Frame{.can_be_true = std::move(can_be_true), .can_be_false = std::move(can_be_false)});
                break;
            }
            case RPNElement::FUNCTION_ATOM_GROUP:
                /// Groups are handled separately and contain only atoms and constants.
                UNREACHABLE();
            /// No `default:` to make the compiler warn if not all enum values are handled.
        }
    };

    for (const auto & element : rpn)
    {
        if (element.function != RPNElement::FUNCTION_ATOM_GROUP)
        {
            apply_element(element);
            continue;
        }

        /// Each atom bounds the whole predicate leaf. Intersect both components, as in
        /// `pushAtomGroupMask`, so negation uses the same group semantics as evaluation.
        for (size_t i = 0; i < element.group_atoms.size(); ++i)
        {
            const auto & atom = element.group_atoms[i];
            apply_element(atom);

            /// An unavailable curve-argument check constrains neither component. A relaxed check
            /// constrains only its positive form, before any complement or surrounding negation.
            auto & atom_frame = rpn_stack.back();
            if (atom.argument_num_of_space_filling_curve)
            {
                atom_frame.can_be_true = std::make_unique<Node>(Node{.type = Node::Type::True});
                atom_frame.can_be_false = std::make_unique<Node>(Node{.type = Node::Type::True});
            }
            else if (atom.relaxed)
            {
                const bool is_complement = atom.function == RPNElement::FUNCTION_NOT_IN_RANGE
                    || atom.function == RPNElement::FUNCTION_NOT_IN_SET;
                auto & unconstrained = is_complement ? atom_frame.can_be_true : atom_frame.can_be_false;
                unconstrained = std::make_unique<Node>(Node{.type = Node::Type::True});
            }

            if (i)
            {
                auto atom_mask = std::move(rpn_stack.back());
                rpn_stack.pop_back();
                auto & group = rpn_stack.back();
                group.can_be_true = combine(std::move(atom_mask.can_be_true), std::move(group.can_be_true), Node::Type::And);
                group.can_be_false = combine(std::move(atom_mask.can_be_false), std::move(group.can_be_false), Node::Type::And);
            }
        }
    }

    if (rpn_stack.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size in KeyCondition::getDescription");

    std::vector<String> key_names(num_key_columns);
    std::vector<bool> is_key_used(num_key_columns, false);

    for (const auto & key : key_columns)
        key_names[key.second] = key.first;

    WriteBufferFromOwnString buf;

    std::function<void(const Node *)> describe;
    describe = [&describe, &key_names, &is_key_used, &buf](const Node * node)
    {
        switch (node->type)
        {
            case Node::Type::Leaf:
            {
                for (size_t idx : node->element->key_columns)
                    is_key_used[idx] = true;

                /// Note: for condition with double negation, like `not(x not in set)`,
                /// we can replace it to `x in set` here.
                /// But I won't do it, because `cloneASTWithInversionPushDown` already push down `not`.
                /// So, this seem to be impossible for `can_be_true` tree.
                if (node->negate)
                    buf << "not(";
                buf << node->element->toString(key_names);
                if (node->negate)
                    buf << ")";
                break;
            }
            case Node::Type::True:
                buf << "true";
                break;
            case Node::Type::False:
                buf << "false";
                break;
            case Node::Type::And:
                buf << "and(";
                describe(node->left.get());
                buf << ", ";
                describe(node->right.get());
                buf << ")";
                break;
            case Node::Type::Or:
                buf << "or(";
                describe(node->left.get());
                buf << ", ";
                describe(node->right.get());
                buf << ")";
                break;
        }
    };

    describe(rpn_stack.front().can_be_true.get());
    description.condition = std::move(buf.str());

    for (size_t i = 0; i < key_names.size(); ++i)
        if (is_key_used[i])
            description.used_keys.emplace_back(key_names[i]);

    return description;
}

/** Index is the value of key every `index_granularity` rows.
  * This value is called a "mark". That is, the index consists of marks.
  *
  * The key is the tuple.
  * The data is sorted by key in the sense of lexicographic order over tuples.
  *
  * A pair of marks specifies a segment with respect to the order over the tuples.
  * Denote it like this: [ x1 y1 z1 .. x2 y2 z2 ],
  *  where x1 y1 z1 - tuple - value of key in left border of segment;
  *        x2 y2 z2 - tuple - value of key in right boundary of segment.
  * In this section there are data between these marks.
  *
  * Or, the last mark specifies the range open on the right: [ a b c .. + inf )
  *
  * The set of all possible tuples can be considered as an n-dimensional space, where n is the size of the tuple.
  * A range of tuples specifies some subset of this space.
  *
  * Hyperrectangles will be the subrange of an n-dimensional space that is a direct product of one-dimensional ranges.
  * In this case, the one-dimensional range can be:
  * a point, a segment, an open interval, a half-open interval;
  * unlimited on the left, unlimited on the right ...
  *
  * The range of tuples can always be represented as a combination (union) of hyperrectangles.
  * For example, the range [ x1 y1 .. x2 y2 ] given x1 != x2 is equal to the union of the following three hyperrectangles:
  * [x1]       × [y1 .. +inf)
  * (x1 .. x2) × (-inf .. +inf)
  * [x2]       × (-inf .. y2]
  *
  * Or, for example, the range [ x1 y1 .. +inf ] is equal to the union of the following two hyperrectangles:
  * [x1]         × [y1 .. +inf)
  * (x1 .. +inf) × (-inf .. +inf)
  * It's easy to see that this is a special case of the variant above.
  *
  * This is important because it is easy for us to check the feasibility of the condition over the hyperrectangle,
  *  and therefore, feasibility of condition on the range of tuples will be checked by feasibility of condition
  *  over at least one hyperrectangle from which this range consists.
  *
  * A key column may be sorted in reverse (`ORDER BY (x, y DESC)`, see KeyOrder). The boundary
  * tuples are still the physical values at the marks, and the decomposition produces the same three
  * groups of rows; what changes is the y-interval covering the first and the last group. To see how,
  * revisit why the ascending decomposition above is correct:
  *
  * - The rows with x == x1 lie between the left boundary (x1, y1) and the end of the x1 group. Within
  *   the group they are ordered by y, so their y values start at y1 and move in y's sort direction:
  *   upward for ascending y, giving [x1] × [y1 .. +inf), but downward for descending y, giving
  *   [x1] × (-inf .. y1].
  * - Symmetrically, the rows with x == x2 lie before the right boundary (x2, y2), so their y values
  *   approach y2 from the opposite side: [x2] × (-inf .. y2] for ascending y, but [x2] × [y2 .. +inf)
  *   for descending y.
  * - The middle rectangle is unchanged: it covers rows whose x lies strictly between x1 and x2 with
  *   any y, and whether a value lies strictly between two others does not depend on sort direction.
  *
  * So for descending y, the same range [ x1 y1 .. x2 y2 ] given x1 != x2 is the union of:
  * [x1]       × (-inf .. y1]
  * (x1 .. x2) × (-inf .. +inf)
  * [x2]       × [y2 .. +inf)
  *
  * The same rule covers a descending column in any position. At the first column where the boundaries
  * differ, the two boundary values delimit that column's interval, and on a descending column the left
  * boundary holds the larger value, so the operands swap: with x descending, the middle rectangle is
  * (x2 .. x1); and when the boundaries agree on x and differ first at a descending last column y, the
  * interval is the closed [y2 .. y1]. This is why every Range built from boundary values below picks
  * its operands and its bounded side through KeyOrder (see values_between, values_after_left_boundary
  * and values_before_right_boundary): a boundary value stays attached to its physical boundary, and
  * the column's direction decides which side of the value interval it bounds.
  */

/** For the range between tuples, determined by left_keys, left_bounded, right_keys, right_bounded,
  * invoke the callback on every hyperrectangle composing this range (see the description above),
  * and returns the OR of the callback results (meaning if callback returned true on any part of the range).
  */
template <typename F>
static BoolMask forAnyHyperrectangle(
    size_t key_size,
    const FieldRef * left_keys,
    const FieldRef * right_keys,
    bool left_bounded,
    bool right_bounded,
    Hyperrectangle & hyperrectangle, /// This argument is modified in-place for the callback
    const DataTypes & data_types,
    const KeyOrder & key_order,
    size_t prefix_size,
    BoolMask initial_mask,
    const Hyperrectangle * key_bounds,
    F && callback)
{
    auto universe = [&](size_t i) -> Range
    {
        return key_bounds ? (*key_bounds)[i] : Range::createWholeUniverseTypeAware(data_types[i]);
    };

    auto values_between = [&](size_t col, bool included) -> Range
    {
        return key_order.isReversed(col) ? Range(right_keys[col], included, left_keys[col], included)
                                         : Range(left_keys[col], included, right_keys[col], included);
    };

    auto values_after_left_boundary = [&](size_t col, bool included) -> Range
    {
        return key_order.isReversed(col) ? Range::createRightBounded(left_keys[col], included, universe(col))
                                         : Range::createLeftBounded(left_keys[col], included, universe(col));
    };

    auto values_before_right_boundary = [&](size_t col, bool included) -> Range
    {
        return key_order.isReversed(col) ? Range::createLeftBounded(right_keys[col], included, universe(col))
                                         : Range::createRightBounded(right_keys[col], included, universe(col));
    };

    if (!left_bounded && !right_bounded)
        return callback(hyperrectangle);

    if (left_bounded && right_bounded)
    {
        /// Let's go through the matching elements of the key.
        while (prefix_size < key_size)
        {
            if (left_keys[prefix_size] == right_keys[prefix_size])
            {
                /// Point ranges.
                hyperrectangle[prefix_size] = Range(left_keys[prefix_size]);
                ++prefix_size;
            }
            else
                break;
        }
    }

    if (prefix_size == key_size)
        return callback(hyperrectangle);

    if (prefix_size + 1 == key_size)
    {
        if (left_bounded && right_bounded)
            hyperrectangle[prefix_size] = values_between(prefix_size, true);
        else if (left_bounded)
            hyperrectangle[prefix_size] = values_after_left_boundary(prefix_size, true);
        else if (right_bounded)
            hyperrectangle[prefix_size] = values_before_right_boundary(prefix_size, true);

        return callback(hyperrectangle);
    }

    /// (x1 .. x2) × (-inf .. +inf)

    if (left_bounded && right_bounded)
        hyperrectangle[prefix_size] = values_between(prefix_size, false);
    else if (left_bounded)
        hyperrectangle[prefix_size] = values_after_left_boundary(prefix_size, false);
    else if (right_bounded)
        hyperrectangle[prefix_size] = values_before_right_boundary(prefix_size, false);

    for (size_t i = prefix_size + 1; i < key_size; ++i)
        hyperrectangle[i] = universe(i);

    auto result = BoolMask::combine(initial_mask, callback(hyperrectangle));

    /// There are several early-exit conditions (like the one below) hereinafter.
    /// They provide significant speedup, which may be observed on merge_tree_huge_pk performance test.
    if (result.isComplete())
        return result;

    /// [x1]       × [y1 .. +inf)

    if (left_bounded)
    {
        hyperrectangle[prefix_size] = Range(left_keys[prefix_size]);
        result = BoolMask::combine(
            result,
            forAnyHyperrectangle(
                key_size, left_keys, right_keys, true, false, hyperrectangle, data_types, key_order,
                prefix_size + 1, initial_mask, key_bounds, callback));

        if (result.isComplete())
            return result;
    }

    /// [x2]       × (-inf .. y2]

    if (right_bounded)
    {
        hyperrectangle[prefix_size] = Range(right_keys[prefix_size]);
        result = BoolMask::combine(
            result,
            forAnyHyperrectangle(
                key_size, left_keys, right_keys, false, true, hyperrectangle, data_types, key_order,
                prefix_size + 1, initial_mask, key_bounds, callback));
    }

    return result;
}

/** For the range between tuples, determined by sparse_left_keys, left_bounded, sparse_right_keys, right_bounded,
  * invoke the callback on every hyperrectangle composing this range (see the description above),
  * and returns the OR of the callback results (meaning if callback returned true on any part of the range).
  *
  * In the above implementation, notice that we will need to create `Range` objects many many times, especially for suffix of the
  * hyperrectangle. However, this is a problem if PK is very long but filter only uses few key columns only because creating
  * and doing operations with `Range` object is very slow.
  * That's why we use sparse representation of hyperrectangle by only storing and processing
  * information about key columns that are used by some RPNElement (and whose marks were also loaded in memory,
  * or that are constant coordinates whose range is known from `key_bounds`, e.g. from the part's partition minmax).
  *
  * It is important to note that even if we only have sparse representation of hyperrectangle, we actually enumerate
  * over all possible hyperrectangles by iterating using `prefix_size`. `prefix_size` goes from 0 till `equal_boundaries_mask.size() - 1`.
  * `equal_boundaries_mask` is not sparse, rather it covers contiguous prefix of PK. Why `equal_boundaries_mask` does not cover
  * the entire PK? Because if filter uses only first three columns of the PK, then there is no need to even consider columns after
  * the third column. This truncation happens in `MergeTreeDataSelectExecutor::markRangesFromPKRange()`.
  *
  * This enumeration over prefix of PK columns is convenient and extremely fast because no `Range` object is being created for the
  * intermediate columns that are not useful in KeyCondition. Maybe it is also possible to enumerate sparsely but that would require
  * other information about intermediate columns and different approach. It is not possible to guarantee correctness by only using
  * sparse key column information.
  */
template <typename F>
static BoolMask forAnySparseHyperrectangle(
    const std::vector<size_t> & sparse_key_indices,
    const std::vector<int> & key_col_to_sparse_pos,
    const FieldRef * sparse_left_keys,
    const FieldRef * sparse_right_keys,
    const std::vector<UInt8> & equal_boundaries_mask,
    size_t full_key_size,
    bool left_bounded,
    bool right_bounded,
    Hyperrectangle & sparse_hyperrectangle,
    const DataTypes & sparse_data_types,
    const KeyOrder & key_order,
    size_t prefix_size,
    BoolMask initial_mask,
    const Hyperrectangle * key_bounds,
    F && callback)
{
    /// The enumeration walks only the leading key columns that have per-range boundary values (the prefix
    /// covered by `equal_boundaries_mask`). Sparse columns beyond it are constant coordinates: their range
    /// is fixed for the whole call and never touched here.
    const size_t enumerated_key_prefix_size = equal_boundaries_mask.size();

    /// Returns the bound that a used key column (full position `key_index`, sparse position `sparse_pos`)
    /// is known to lie within. The whole universe when unbounded.
    auto universe = [&](size_t sparse_pos, size_t key_index) -> Range
    {
        return key_bounds ? (*key_bounds)[key_index] : Range::createWholeUniverseTypeAware(sparse_data_types[sparse_pos]);
    };

    auto values_between = [&](size_t key_index, size_t sparse_pos, bool included) -> Range
    {
        return key_order.isReversed(key_index) ? Range(sparse_right_keys[sparse_pos], included, sparse_left_keys[sparse_pos], included)
                                               : Range(sparse_left_keys[sparse_pos], included, sparse_right_keys[sparse_pos], included);
    };

    auto values_after_left_boundary = [&](size_t key_index, size_t sparse_pos, bool included) -> Range
    {
        return key_order.isReversed(key_index)
            ? Range::createRightBounded(sparse_left_keys[sparse_pos], included, universe(sparse_pos, key_index))
            : Range::createLeftBounded(sparse_left_keys[sparse_pos], included, universe(sparse_pos, key_index));
    };

    auto values_before_right_boundary = [&](size_t key_index, size_t sparse_pos, bool included) -> Range
    {
        return key_order.isReversed(key_index)
            ? Range::createLeftBounded(sparse_right_keys[sparse_pos], included, universe(sparse_pos, key_index))
            : Range::createRightBounded(sparse_right_keys[sparse_pos], included, universe(sparse_pos, key_index));
    };

#ifndef NDEBUG
    const size_t sparse_keys_size = sparse_key_indices.size();

    chassert(enumerated_key_prefix_size <= key_col_to_sparse_pos.size());
    chassert(full_key_size >= enumerated_key_prefix_size);
    chassert(sparse_key_indices.size() <= sparse_data_types.size());
    chassert(prefix_size <= enumerated_key_prefix_size);

    for (size_t i = 1; i < sparse_keys_size; ++i)
        chassert(sparse_key_indices[i - 1] < sparse_key_indices[i]);
    for (size_t i = 0; i < sparse_keys_size; ++i)
        chassert(sparse_key_indices[i] < key_col_to_sparse_pos.size());

    for (size_t sparse_pos = 0; sparse_pos < sparse_keys_size; ++sparse_pos)
        chassert(key_col_to_sparse_pos[sparse_key_indices[sparse_pos]] == static_cast<int>(sparse_pos));
#endif

    if (!left_bounded && !right_bounded)
        return callback(sparse_hyperrectangle);

    /// Extend common prefix in full key space (not sparse)
    if (left_bounded && right_bounded)
    {
        while (prefix_size < enumerated_key_prefix_size && equal_boundaries_mask[prefix_size])
        {
            bool is_key_col_used = (key_col_to_sparse_pos[prefix_size] != -1);
            size_t sparse_pos = static_cast<size_t>(key_col_to_sparse_pos[prefix_size]);
            if (is_key_col_used)
                sparse_hyperrectangle[sparse_pos] = Range(sparse_left_keys[sparse_pos]); /// point range

            ++prefix_size;
        }
    }

    if (prefix_size == enumerated_key_prefix_size)
        return callback(sparse_hyperrectangle);

    const bool is_key_col_used = (key_col_to_sparse_pos[prefix_size] != -1);

    /// Only one key component left in the whole primary key (not just in the used prefix).
    if (prefix_size + 1 == full_key_size)
    {
        if (is_key_col_used)
        {
            const size_t sparse_pos = static_cast<size_t>(key_col_to_sparse_pos[prefix_size]);
            if (left_bounded && right_bounded)
            {
                sparse_hyperrectangle[sparse_pos] = values_between(prefix_size, sparse_pos, true);
            }
            else if (left_bounded)
            {
                sparse_hyperrectangle[sparse_pos] = values_after_left_boundary(prefix_size, sparse_pos, true);
            }
            else if (right_bounded)
            {
                sparse_hyperrectangle[sparse_pos] = values_before_right_boundary(prefix_size, sparse_pos, true);
            }
        }

        return callback(sparse_hyperrectangle);
    }

    /// General case:
    /// (x1 .. x2) × (-inf .. +inf) × ...
    if (is_key_col_used)
    {
        const size_t sparse_pos = static_cast<size_t>(key_col_to_sparse_pos[prefix_size]);
        if (left_bounded && right_bounded)
        {
            sparse_hyperrectangle[sparse_pos] = values_between(prefix_size, sparse_pos, false);
        }
        else if (left_bounded)
        {
            sparse_hyperrectangle[sparse_pos] = values_after_left_boundary(prefix_size, sparse_pos, false);
        }
        else if (right_bounded)
        {
            sparse_hyperrectangle[sparse_pos] = values_before_right_boundary(prefix_size, sparse_pos, false);
        }
    }

    /// Tail coordinates in (prefix_size, enumerated_key_prefix_size) for sparse columns become their known bound (whole universe
    /// by default). Sparse coordinates >= enumerated_key_prefix_size are constant: they are set once at initialization and are
    /// never touched by the enumeration.
    auto it = std::upper_bound(sparse_key_indices.begin(), sparse_key_indices.end(), prefix_size);
    for (; it != sparse_key_indices.end() && *it < enumerated_key_prefix_size; ++it)
    {
        size_t key_index = *it;
        chassert(key_col_to_sparse_pos[key_index] >= 0);
        size_t sparse_pos = static_cast<size_t>(key_col_to_sparse_pos[key_index]);

        sparse_hyperrectangle[sparse_pos] = universe(sparse_pos, key_index);
    }

    auto result = BoolMask::combine(initial_mask, callback(sparse_hyperrectangle));

    /// isComplete() means that both `can_be_true` = true and ``can_be_false` = true. No `result = BoolMask::combine(result, ...)`
    /// can change `result` anymore. So, there is no need to continue.
    if (result.isComplete())
        return result;

    /// [x1]       × [y1 .. +inf)
    if (left_bounded)
    {
        if (is_key_col_used)
        {
            const size_t sparse_pos = static_cast<size_t>(key_col_to_sparse_pos[prefix_size]);
            sparse_hyperrectangle[sparse_pos] = Range(sparse_left_keys[sparse_pos]);
        }

        result = BoolMask::combine(
            result,
            forAnySparseHyperrectangle(
                sparse_key_indices,
                key_col_to_sparse_pos,
                sparse_left_keys,
                sparse_right_keys,
                equal_boundaries_mask,
                full_key_size,
                true,
                false,
                sparse_hyperrectangle,
                sparse_data_types,
                key_order,
                prefix_size + 1,
                initial_mask,
                key_bounds,
                callback));

        if (result.isComplete())
            return result;
    }

    /// [x2]       × (-inf .. y2]
    if (right_bounded)
    {
        if (is_key_col_used)
        {
            const size_t sparse_pos = static_cast<size_t>(key_col_to_sparse_pos[prefix_size]);
            sparse_hyperrectangle[sparse_pos] = Range(sparse_right_keys[sparse_pos]);
        }

        result = BoolMask::combine(
            result,
            forAnySparseHyperrectangle(
                sparse_key_indices,
                key_col_to_sparse_pos,
                sparse_left_keys,
                sparse_right_keys,
                equal_boundaries_mask,
                full_key_size,
                false,
                true,
                sparse_hyperrectangle,
                sparse_data_types,
                key_order,
                prefix_size + 1,
                initial_mask,
                key_bounds,
                callback));
    }

    return result;
}

BoolMask KeyCondition::checkInRange(
    size_t used_key_size,
    const FieldRef * left_keys,
    const FieldRef * right_keys,
    const DataTypes & data_types,
    BoolMask initial_mask,
    const Hyperrectangle * key_bounds) const
{
    chassert(key_order.compareTuples(left_keys, right_keys, used_key_size) <= 0);

    Hyperrectangle key_ranges;
    key_ranges.reserve(used_key_size);
    for (size_t i = 0; i < used_key_size; ++i)
        key_ranges.push_back(Range::createWholeUniverseTypeAware(data_types[i]));

    return forAnyHyperrectangle(used_key_size, left_keys, right_keys, true, true, key_ranges, data_types, key_order, 0, initial_mask, key_bounds,
        [&] (const Hyperrectangle & key_ranges_hyperrectangle)
    {
        return checkInHyperrectangle(key_ranges_hyperrectangle, data_types);
    });
}

/// Optimized overload for sparse key columns
BoolMask KeyCondition::checkInRange(
    const std::vector<size_t> & sparse_key_indices,
    const FieldRef * sparse_left_keys,
    const FieldRef * sparse_right_keys,
    const DataTypes & sparse_data_types,
    const DataTypes & key_types,
    const std::vector<UInt8> & equal_boundaries_mask,
    BoolMask initial_mask,
    const Hyperrectangle * key_bounds) const
{
    const size_t sparse_keys_size = sparse_key_indices.size();

#ifndef NDEBUG
    chassert(sparse_keys_size <= sparse_data_types.size());
    chassert(key_types.size() == num_key_columns);

    for (size_t i = 1; i < sparse_keys_size; ++i)
        chassert(sparse_key_indices[i - 1] < sparse_key_indices[i]);
#endif

    const size_t enumerated_key_prefix_size = equal_boundaries_mask.size();

    /// Sparse columns at indices >= enumerated_key_prefix_size are constant coordinates: they take their range from `key_bounds`
    /// here, once per call, and do not participate in the hyperrectangle enumeration. The enumerated columns
    /// are overwritten by `forAnySparseHyperrectangle` before every callback.
    const size_t mapping_size = sparse_keys_size > 0 ? std::max(enumerated_key_prefix_size, sparse_key_indices.back() + 1) : enumerated_key_prefix_size;
    chassert(!key_bounds || key_bounds->size() >= mapping_size);
    chassert(key_bounds || mapping_size == enumerated_key_prefix_size);

    Hyperrectangle sparse_key_ranges;
    sparse_key_ranges.reserve(sparse_keys_size);
    for (size_t sparse_pos = 0; sparse_pos < sparse_keys_size; ++sparse_pos)
    {
        chassert(sparse_pos < sparse_data_types.size());
        size_t key_index = sparse_key_indices[sparse_pos];
        if (key_index >= enumerated_key_prefix_size)
            sparse_key_ranges.emplace_back((*key_bounds)[key_index]);
        else
            sparse_key_ranges.emplace_back(Range::createWholeUniverseTypeAware(sparse_data_types[sparse_pos]));
    }

    /// Mapping: full key index -> position in sparse hyperrectangle, or -1 if not tracked.
    std::vector<int> key_col_to_sparse_pos(mapping_size, -1);
    for (size_t sparse_pos = 0; sparse_pos < sparse_keys_size; ++sparse_pos)
    {
        size_t key_index = sparse_key_indices[sparse_pos];
        chassert(key_index < mapping_size);
        chassert(key_col_to_sparse_pos[key_index] == -1 && "sparse_key_indices contains duplicate entries");

        key_col_to_sparse_pos[key_index] = static_cast<int>(sparse_pos);
    }

    return forAnySparseHyperrectangle(
        sparse_key_indices,
        key_col_to_sparse_pos,
        sparse_left_keys,
        sparse_right_keys,
        equal_boundaries_mask,
        /*full_key_size*/ num_key_columns,
        /*left_bounded*/ true,
        /*right_bounded*/ true,
        sparse_key_ranges,
        sparse_data_types,
        key_order,
        /*prefix_size*/ 0,
        initial_mask,
        key_bounds,
        [&](const Hyperrectangle & key_ranges_hyperrectangle)
        {
            return checkInHyperrectangle(key_col_to_sparse_pos, key_ranges_hyperrectangle, sparse_data_types, key_types);
        });
}

/// A type conversion between native integers, applied to a Field directly, without executing the function.
/// UInt8/16/32/64 are stored as UInt64 in Field, Int8/16/32/64 as Int64, and `DateTime` (seconds, as UInt32) as UInt64.
/// The conversion of a column keeps the low `result_size` bytes and extends them with the sign of the result type,
/// except one with a `max_kept_value`: it keeps only the values from 0 to `max_kept_value` and is applied only to those.
struct IntegerCastOnField
{
    size_t from_size = 0;
    size_t result_size = 0;
    bool from_signed = false;
    bool result_signed = false;
    std::optional<UInt64> max_kept_value;

    [[nodiscard]] bool keepsValue() const
    {
        return !max_kept_value && from_signed == result_signed && result_size >= from_size;
    }

    /// Whether `apply` handles the Field: a conversion that changes it needs the representation of the source family.
    [[nodiscard]] bool canApply(const Field & value) const
    {
        if (keepsValue())
            return true;
        if (value.getType() != (from_signed ? Field::Types::Int64 : Field::Types::UInt64))
            return false;
        if (!max_kept_value)
            return true;
        if (from_signed)
        {
            const Int64 v = value.safeGet<Int64>();
            return v >= 0 && static_cast<UInt64>(v) <= *max_kept_value;
        }
        return value.safeGet<UInt64>() <= *max_kept_value;
    }

    /// Converts the value as the conversion of a column does, giving it the Field type of the result.
    void apply(Field & value) const
    {
        if (keepsValue())
            return;

        const UInt64 bits = from_signed ? static_cast<UInt64>(value.safeGet<Int64>()) : value.safeGet<UInt64>();
        const size_t shift = 64 - result_size * 8;
        if (result_signed)
            value = static_cast<Int64>(bits << shift) >> shift;
        else
            value = bits << shift >> shift;
    }
};

/// Check if a type conversion function can be applied to the Field value directly (see `IntegerCastOnField`).
/// In such cases we can skip the expensive function application (which creates columns and executes the function via the full
/// column execution machinery for every range, e.g. for every granule of a skip index).
///
/// IMPORTANT: This must only return a value for pure type conversion functions (see `is_cast`),
/// NOT for arithmetic or other functions that happen to have compatible integer types on input/output.
static std::optional<IntegerCastOnField> getIntegerCastOnField(
    const FunctionBasePtr & func, const DataTypePtr & from_type, const DataTypePtr & to_type)
{
    /// This is called for every range (e.g. for every granule of a skip index), so the cheap checks go first.
    /// A `Nullable` type converts a value as its nested type does, and a `NULL` bound is never converted (see the caller).
    const IDataType * from_nested = from_type.get();
    WhichDataType from(*from_nested);
    if (from.isNullable())
    {
        from_nested = static_cast<const DataTypeNullable &>(*from_type).getNestedType().get();
        from = WhichDataType(*from_nested);
    }
    const DataTypePtr * to_nested = &to_type;
    WhichDataType to(**to_nested);
    if (to.isNullable())
    {
        to_nested = &static_cast<const DataTypeNullable &>(*to_type).getNestedType();
        to = WhichDataType(**to_nested);
    }

    /// `Date`, `Date32` and `DateTime64` must not be added here: `toDateTime(Date)`, `toUnixTimestamp(Date)`
    /// and `toUnixTimestamp(DateTime64)` change the value, and this check only looks at the name and the types.
    /// `LowCardinality` types are not in either family, so they are rejected here too.
    auto is_uint_or_datetime = [](WhichDataType which) { return which.isNativeUInt() || which.isDateTime(); };

    /// Check that both types are integers before calling
    /// getSizeOfValueInMemory, which throws for variable-length types like String.
    const bool from_signed = from.isNativeInt();
    const bool result_signed = to.isNativeInt();
    if ((!from_signed && !is_uint_or_datetime(from)) || (!result_signed && !is_uint_or_datetime(to)))
        return {};

    IntegerCastOnField cast{
        .from_size = from_nested->getSizeOfValueInMemory(),
        .result_size = (*to_nested)->getSizeOfValueInMemory(),
        .from_signed = from_signed,
        .result_signed = result_signed,
        .max_kept_value = std::nullopt};

    /// `Bool` and `SimpleAggregateFunction(f, Bool)` are stored as `UInt8`, yet a cast into them maps every nonzero value to 1.
    if (to.isUInt8() && (isBool(*to_nested) || isSimpleAggregateFunctionOfBool(**to_nested)))
        cast.max_kept_value = 1;
    /// A conversion of a signed or wider integer to `DateTime` saturates (or throws) instead of wrapping around.
    else if (to.isDateTime() && !cast.keepsValue())
        cast.max_kept_value = std::numeric_limits<UInt32>::max();

    /// Only type conversion functions preserve Field values across integer type boundaries.
    /// Arithmetic functions like plus/minus change the value even with same-family types.
    const auto & name = func->getName();
    bool is_cast = (name == "_CAST" || name == "CAST"
        || name == "toUInt8" || name == "toUInt16" || name == "toUInt32" || name == "toUInt64"
        || name == "toInt8" || name == "toInt16" || name == "toInt32" || name == "toInt64"
        || name == "toDateTime" || name == "toDateTime32" || name == "toUnixTimestamp");

    if (!is_cast)
        return {};

    return cast;
}

namespace
{

thread_local size_t num_unevaluable_chain_applications = 0;

}

size_t KeyCondition::getNumUnevaluableChainApplications()
{
    return num_unevaluable_chain_applications;
}

std::optional<Range> KeyCondition::applyMonotonicFunctionsChainToRange(
    Range key_range,
    const MonotonicFunctionsChain & functions,
    size_t first_function_number,
    const DataTypePtr & key_type,
    bool single_point)
{
    if (functions.empty())
        return key_range;

    /// A bound where `isNull()` holds stands in for NULL or for an infinity, and is left untransformed below,
    /// so no transformed value would remain to compare against an atom in the function's result domain.
    if (single_point && (key_range.left.isNull() || key_range.right.isNull()))
        return {};

    /// The chain was built against a recursively `LowCardinality`-stripped key type, so seed it with the
    /// stripped type here rather than in each caller: several of them pass the key column's raw type.
    const DataTypePtr stripped_key_type = recursiveRemoveLowCardinality(key_type);
    /// Points to the type of the current link's argument: the result types belong to the functions of the chain,
    /// so they are not copied for every range.
    const DataTypePtr * current_type = &stripped_key_type;

    /// The functions are evaluated on the endpoints of a key range, which are values the analysis
    /// substitutes rather than values the query asked about, so they can fail for an endpoint the
    /// predicate itself excludes: `intDiv(1, p - 1)` divides by zero on the boundary `p = 1`
    /// even under `WHERE p != 1`. This applies both to the application of a function and to its
    /// monotonicity probe: some `getMonotonicityForRange` implementations execute the function on the
    /// endpoints themselves (e.g. `plus` and `minus` in `FunctionBinaryArithmetic`), so an overflow
    /// checked with `decimal_check_overflow` or `date_time_overflow_behavior = 'throw'` can throw there.
    /// Index analysis is an approximation, and its answer for a range it cannot evaluate is "unknown" -
    /// the same answer it already gives for a function that is not monotonic on the range - which
    /// leaves the range unpruned. Letting the error escape instead turns a valid query into an
    /// exception, or makes it depend on whether another index happened to prune the range first.
    try
    {
        for (size_t i = 0; i < functions.size(); ++i)
        {
            const auto & func = functions[i];
            const size_t function_number = first_function_number + i;

            /// We check the monotonicity of each function on a specific range.
            /// If we know the given range only contains one value, then we treat all functions as positive monotonic.
            IFunction::Monotonicity monotonicity = single_point
                ? IFunction::Monotonicity{true}
                : func->getMonotonicityForRange(**current_type, key_range.left, key_range.right);

            if (!monotonicity.is_monotonic)
            {
                return {};
            }

            const DataTypePtr & result_type = func->getResultType();

            /// For functions like CAST between integer types that share the same Field representation
            /// (e.g., UInt16 and UInt64 both use UInt64 in Field), the result is computed on the Field
            /// directly, as the conversion of a column does (see `IntegerCastOnField`).
            /// We can skip the expensive function application that creates columns and executes the function.
            /// A bound referencing a column in the index block is advanced by the application itself:
            /// skipping would leave it on the previous column while `current_type` moves on.
            std::optional<IntegerCastOnField> integer_cast;
            if (key_range.left.isExplicit() && key_range.right.isExplicit())
                integer_cast = getIntegerCastOnField(func, *current_type, result_type);
            if (integer_cast
                && ((!key_range.left.isNull() && !integer_cast->canApply(key_range.left))
                    || (!key_range.right.isNull() && !integer_cast->canApply(key_range.right))))
                integer_cast.reset();

            if (!integer_cast)
            {
                ColumnsWithTypeAndName * left_input_columns = nullptr;
                size_t left_input_column_idx = 0;

                /// If we apply function to open interval, we can get empty intervals in result.
                /// E.g. for ('2020-01-03', '2020-01-20') after applying 'toYYYYMM' we will get ('202001', '202001').
                /// To avoid this we make range left and right included.
                /// A NULL bound is an -inf/+inf stand-in and is left as is. A function that returns NULL for a non-NULL
                /// argument leaves a bound with no position in the `Range` order, so the range cannot be analyzed.
                if (!key_range.left.isNull())
                {
                    left_input_columns = key_range.left.columns;
                    left_input_column_idx = key_range.left.column_idx;
                    auto transformed = applyFunction(func, function_number, *current_type, key_range.left);
                    if (!transformed || transformed->isNull())
                    {
                        ++num_unevaluable_chain_applications;
                        return {};
                    }
                    key_range.left = std::move(*transformed);
                    key_range.left_included = true;
                }

                if (!key_range.right.isNull())
                {
                    /// A bound in the same index column as the left one has its result in the column just found for the left one.
                    std::optional<FieldRef> transformed;
                    if (left_input_columns && key_range.right.columns == left_input_columns
                        && key_range.right.column_idx == left_input_column_idx)
                        transformed.emplace(key_range.left.columns, key_range.right.row_idx, key_range.left.column_idx);
                    else
                        transformed = applyFunction(func, function_number, *current_type, key_range.right);
                    if (!transformed || transformed->isNull())
                    {
                        ++num_unevaluable_chain_applications;
                        return {};
                    }
                    key_range.right = std::move(*transformed);
                    key_range.right_included = true;
                }
            }
            else
            {
                /// Even though we skip the function application, we still need to make bounds included
                /// (the function could map open bounds to the same point).
                if (!key_range.left.isNull())
                {
                    integer_cast->apply(key_range.left);
                    key_range.left_included = true;
                }
                if (!key_range.right.isNull())
                {
                    integer_cast->apply(key_range.right);
                    key_range.right_included = true;
                }
            }

            const bool range_may_hold_null = key_range.right.isPositiveInfinity() && isNullableOrLowCardinalityNullable(*current_type);
            current_type = &result_type;

            if (!monotonicity.is_positive)
            {
                /// NULL (`+inf`) stays NULL while the values flip, so a range holding both has no one-interval image:
                /// take the whole universe. A range of only NULL is kept as is.
                if (!range_may_hold_null)
                    key_range.invert();
                else if (!key_range.left.isPositiveInfinity())
                    key_range = Range::createWholeUniverse();
            }
        }
    }
    catch (const Exception & e)
    {
        if (isQueryOuterGuardError(e.code()))
            throw;

        ++num_unevaluable_chain_applications;
        return {};
    }

    return key_range;
}

// Returns whether the condition is one continuous range of the primary key,
// where every field is matched by range or a single element set.
// This allows to use a more efficient lookup with no extra reads.
bool KeyCondition::matchesExactContinuousRange() const
{
    const Field field{};
    auto check_monotonicity_of_chain = [&field](const std::vector<FunctionBasePtr> & chain) -> std::pair<bool, bool>
    {
        bool all_always_monotonic = true;
        bool all_strict = true;

        for (const auto & func : chain)
        {
            if (!func || !func->hasInformationAboutMonotonicity())
                return {false, false};

            auto arg_type = getArgumentTypeOfMonotonicFunction(*func);
            if (!arg_type)
                return {false, false};

            const auto monotonicity = func->getMonotonicityForRange(*arg_type, field, field);
            /// A decreasing step maps a range holding NULL to more than one interval.
            if (!monotonicity.is_positive && isNullableOrLowCardinalityNullable(arg_type))
                return {false, false};

            all_always_monotonic &= monotonicity.is_always_monotonic;
            all_strict &= monotonicity.is_strict;

            if (!all_always_monotonic && !all_strict)
                break;
        }

        return {all_always_monotonic, all_strict};
    };

    enum Constraint
    {
        POINT,
        RANGE,
        UNKNOWN,
    };

    std::vector<Constraint> column_constraints(num_key_columns, Constraint::UNKNOWN);

    for (const auto & element : expandAtomGroups(rpn))
    {
        if (element.function == RPNElement::Function::FUNCTION_AND || element.function == RPNElement::Function::FUNCTION_UNKNOWN
            || element.function == RPNElement::Function::ALWAYS_TRUE)
        {
            continue;
        }

        if (element.function == RPNElement::Function::FUNCTION_IN_SET && element.set_index && element.set_index->size() == 1)
        {
            const auto & indexes_mapping = element.set_index->getIndexesMapping();
            const auto & ordered_set = element.set_index->getOrderedSet();
            for (size_t i = 0; i < indexes_mapping.size(); ++i)
            {
                /// The NULL granules a NULL element matches may still be reported as not wholly matching (`mayReadNullKeyValue`).
                if (ordered_set[i]->isNullAt(0))
                    return false;

                const auto & mapping = indexes_mapping[i];

                auto [is_chain_always_monotonic, is_chain_strict] = check_monotonicity_of_chain(mapping.functions);
                if (!is_chain_always_monotonic)
                    return false;

                Constraint & constraint = column_constraints.at(mapping.key_index);
                /// For Constraint::POINT, we need to check if the function chain is strict.
                /// For example, `toDate(event_time) in ('2025-06-03')` means a range of `event_time`: ['2025-06-03 00:00:00','2025-06-04 00:00:00')
                /// So, POINT needs to be converted to a RANGE.
                /// Only an empty chain yields an exact point. A non-empty chain (e.g. a widening CAST for
                /// a wider-typed constant) is applied to granule bounds with forced-closed bounds, so it
                /// cannot promise exact continuity across a boundary granule; treat it as a RANGE (#90461).
                if (is_chain_strict && mapping.functions.empty())
                    constraint = Constraint::POINT;
                else
                {
                    /// If this key is contained by multiple elements and has been set to POINT, do not convert it to RANGE.
                    if (constraint != Constraint::POINT)
                        constraint = Constraint::RANGE;
                }
            }

            continue;
        }

        if (element.function == RPNElement::Function::FUNCTION_IN_RANGE)
        {
            auto [is_chain_always_monotonic, is_chain_strict] = check_monotonicity_of_chain(element.monotonic_functions_chain);
            if (!is_chain_always_monotonic)
                return false;

            auto & constraint = column_constraints.at(element.getKeyColumn());
            if (element.range.left == element.range.right)
            {
                /// For Constraint::POINT, we need to check if the function chain is strict.
                /// For example, `toDate(event_time) = '2025-06-03'` means a range of `event_time`: ['2025-06-03 00:00:00','2025-06-04 00:00:00')
                /// So, POINT needs to be converted to a RANGE.
                /// Only an empty chain yields an exact point. A non-empty chain (e.g. a widening CAST for
                /// a wider-typed constant) is applied to granule bounds with forced-closed bounds, so it
                /// cannot promise exact continuity across a boundary granule; treat it as a RANGE (#90461).
                if (is_chain_strict && element.monotonic_functions_chain.empty())
                    constraint = Constraint::POINT;
            }

            if (constraint != Constraint::POINT)
                constraint = Constraint::RANGE;

            continue;
        }

        return false;
    }

    auto min_constraint = column_constraints[0];

    if (min_constraint > Constraint::RANGE)
    {
        return false;
    }

    for (size_t i = 1; i < num_key_columns; ++i)
    {
        if (column_constraints[i] < min_constraint)
        {
            return false;
        }

        if (column_constraints[i] == Constraint::RANGE && min_constraint == Constraint::RANGE)
        {
            return false;
        }

        min_constraint = column_constraints[i];
    }

    return true;
}

bool KeyCondition::extractPlainRanges(Ranges & ranges) const
{
    if (key_columns.size() != 1)
        return false;

    if (hasMonotonicFunctionsChain())
        return false;

    /// All Ranges in rpn_stack is plain.
    std::stack<PlainRanges> rpn_stack;

    for (const auto & element : rpn)
    {
        /// `extractPlainRanges` produces a range set that consumers (e.g. `ReadFromSystemNumbersStep`,
        /// `ReadFromSystemPrimesStep`, `LIMIT` pushdown) treat as the exact set of matching key values.
        /// A relaxed atom by definition does not yield exact ranges: depending on the source it may be
        /// a strict superset of true matches (e.g. `LIKE` without a perfect prefix, monotonic-constant
        /// wrapping) or, after complement, a strict subset that incorrectly skips matching rows
        /// (e.g. `tuple(i, i) NOT IN (tuple(1, 2))` deduplicates the set to `i NOT IN (1)` and builds
        /// `(-inf, 1) U (1, +inf)`, skipping `i = 1` even though `tuple(1, 1) != tuple(1, 2)`).
        ///
        /// Bail out for any relaxed atom and let the caller fall back to a conservative bound. This
        /// guard is positioned at the top of the loop intentionally, so it covers all current atom
        /// kinds (`FUNCTION_IN_SET`, `FUNCTION_NOT_IN_SET`, `FUNCTION_IN_RANGE`, `FUNCTION_NOT_IN_RANGE`,
        /// `FUNCTION_IS_NULL`, `FUNCTION_IS_NOT_NULL`, ...) and any future atom that introduces
        /// relaxation handling. Operator elements (`FUNCTION_AND`, `FUNCTION_OR`, `FUNCTION_NOT`,
        /// `ALWAYS_TRUE`, `ALWAYS_FALSE`) are never set as relaxed; relaxation propagates through them
        /// via their child atoms (see the comment on `KeyCondition::isRelaxed` in `KeyCondition.h`).
        if (element.relaxed)
            return false;

        if (element.function == RPNElement::FUNCTION_AND)
        {
            auto right_ranges = rpn_stack.top();
            rpn_stack.pop();

            auto left_ranges = rpn_stack.top();
            rpn_stack.pop();

            auto new_range = left_ranges.intersectWith(right_ranges);
            rpn_stack.emplace(std::move(new_range));
        }
        else if (element.function == RPNElement::FUNCTION_OR)
        {
            auto right_ranges = rpn_stack.top();
            rpn_stack.pop();

            auto left_ranges = rpn_stack.top();
            rpn_stack.pop();

            auto new_range = left_ranges.unionWith(right_ranges);
            rpn_stack.emplace(std::move(new_range));
        }
        else if (element.function == RPNElement::FUNCTION_NOT)
        {
            auto to_invert_ranges = rpn_stack.top();
            rpn_stack.pop();

            auto reverted_ranges = PlainRanges::invert(to_invert_ranges.ranges);

            if (reverted_ranges.size() == 1)
                rpn_stack.emplace(std::move(reverted_ranges[0]));
            else
            {
                /// intersect reverted ranges
                PlainRanges intersected_ranges(reverted_ranges[0]);
                for (size_t i = 1; i < reverted_ranges.size(); i++)
                {
                    intersected_ranges = intersected_ranges.intersectWith(PlainRanges(reverted_ranges[i]));
                }
                rpn_stack.emplace(std::move(intersected_ranges));
            }
        }
        else /// atom relational expression or constants
        {
            if (element.function == RPNElement::FUNCTION_IN_RANGE)
            {
                rpn_stack.push(PlainRanges(element.range));
            }
            else if (element.function == RPNElement::FUNCTION_NOT_IN_RANGE)
            {
                rpn_stack.push(PlainRanges(element.range.invertRange()));
            }
            else if (element.function == RPNElement::FUNCTION_IN_SET)
            {
                if (element.set_index->hasMonotonicFunctionsChain())
                    return false;

                if (element.set_index->size() == 0)
                {
                    rpn_stack.push(PlainRanges::makeBlank()); /// skip blank range
                    continue;
                }

                const auto & values = element.set_index->getOrderedSet();
                Ranges points_range;

                /// values in set_index are ordered and no duplication
                for (size_t i = 0; i < element.set_index->size(); i++)
                {
                    FieldRef f;
                    values[0]->get(i, f);
                    if (f.isNull())
                        return false;
                    points_range.push_back({f});
                }
                rpn_stack.push(PlainRanges(points_range));
            }
            else if (element.function == RPNElement::FUNCTION_NOT_IN_SET)
            {
                if (element.set_index->hasMonotonicFunctionsChain())
                    return false;

                if (element.set_index->size() == 0)
                {
                    rpn_stack.push(PlainRanges::makeUniverse());
                    continue;
                }

                const auto & values = element.set_index->getOrderedSet();
                Ranges points_range;

                std::optional<FieldRef> pre;
                for (size_t i=0; i<element.set_index->size(); i++)
                {
                    FieldRef cur;
                    values[0]->get(i, cur);

                    if (cur.isNull())
                        return false;
                    if (pre)
                    {
                        Range r(*pre, false, cur, false);
                        /// skip blank range
                        if (!(r.left > r.right || (r.left == r.right && !r.left_included && !r.right_included)))
                            points_range.push_back(r);
                    }
                    else
                    {
                        points_range.push_back(Range::createRightBounded(cur, false));
                    }
                    pre = cur;
                }

                points_range.push_back(Range::createLeftBounded(*pre, false));
                rpn_stack.push(PlainRanges(points_range));
            }
            else if (element.function == RPNElement::ALWAYS_FALSE)
            {
                /// skip blank range
                rpn_stack.push(PlainRanges::makeBlank());
            }
            else if (element.function == RPNElement::ALWAYS_TRUE)
            {
                rpn_stack.push(PlainRanges::makeUniverse());
            }
            else if (element.function == RPNElement::FUNCTION_IS_NULL)
            {
                /// key values can not be null, so isNull will get blank range.
                rpn_stack.push(PlainRanges::makeBlank());
            }
            else if (element.function == RPNElement::FUNCTION_IS_NOT_NULL)
            {
                rpn_stack.push(PlainRanges::makeUniverse());
            }
            else
            {
                /// FUNCTION_UNKNOWN or functions not supported by this method
                /// (FUNCTION_ARGS_IN_HYPERRECTANGLE, FUNCTION_POINT_IN_POLYGON, FUNCTION_ATOM_GROUP)
                if (!has_filter)
                    rpn_stack.push(PlainRanges::makeUniverse());
                else
                    return false;
            }
        }
    }

    if (rpn_stack.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size in KeyCondition::extractPlainRanges");

    ranges = std::move(rpn_stack.top().ranges);
    return true;
}

/// Extract a conservative union of ranges implied by this condition for the only key column.
///
/// We want to extract useful bounds even when the whole predicate cannot be represented as "plain ranges".
/// Example: `x % 2 = 0 AND x < 100` is not fully plain due to `%`, but the conjunct `x < 100` still provides
/// a finite upper bound. To support this, we:
///  - split the condition into top-level conjuncts (A AND B AND ...),
///  - run `extractPlainRanges()` on each conjunct independently,
///  - intersect all successfully extracted conjunct ranges (because the whole condition is AND),
///  - ignore conjuncts that cannot be converted to plain ranges.
///
/// We return `Ranges` (a union of intervals), because bounds may be disjoint:
/// `x != 5` => (-Inf, 4] OR [6, +Inf). See `KeyCondition::extractBounds()` docs in `KeyCondition.h` for examples.
Ranges KeyCondition::extractBounds() const
{
    /// We only support single column
    if (key_columns.size() != 1)
        return {Range::createWholeUniverseWithoutNull()};

    if (!has_filter)
        return {Range::createWholeUniverseWithoutNull()};

    PlainRanges bounds = PlainRanges::makeUniverse();

    /// Track whether we extracted at least one conjunct into plain ranges.
    bool extracted_any = false;

    for (const auto & [start, end] : topLevelConjunction())
    {
        /// Evaluate a single top-level conjunct in isolation, because `extractPlainRanges()` requires
        /// the whole RPN to be representable by plain range operations.
        KeyCondition one_conjunct(ThisIsPrivate{}, key_columns, num_key_columns, single_point, date_time_overflow_behavior_ignore);
        one_conjunct.rpn.assign(rpn.begin() + start, rpn.begin() + end);

        Ranges conjunct_ranges;

        /// Unsupported conjunct: ignore it (it provides no safely extractable bounds).
        if (!one_conjunct.extractPlainRanges(conjunct_ranges))
            continue;

        extracted_any = true;

        /// If any conjunct is unsatisfiable, the whole AND is unsatisfiable.
        if (conjunct_ranges.empty())
            return {};

        bounds = bounds.intersectWith(PlainRanges(conjunct_ranges));

        /// Contradictory bounds between conjuncts (e.g. `x < 5 AND x > 10`).
        if (bounds.ranges.empty())
            return {};
    }

    /// No useful information could be extracted from any conjunct.
    if (!extracted_any)
        return {Range::createWholeUniverseWithoutNull()};

    return std::move(bounds.ranges);
}

/// `FieldVisitorConvertToNumber` cannot handle if `Field` is `Null`
/// (an unbounded side of a `Range` is represented by a null-like Field), so map it to infinity.
static Float64 coordinateBoundToFloat64(const Field & field, bool is_left_bound)
{
    if (field.isNull())
        return is_left_bound ? -std::numeric_limits<Float64>::infinity() : std::numeric_limits<Float64>::infinity();

    return applyVisitor(FieldVisitorConvertToNumber<Float64>(), field);
}

/// For pointInPolygon over a single key column of type Tuple of two coordinates (e.g. `Point`):
/// derive the bounding box of the coordinates from the range of tuple values. Tuples are ordered
/// lexicographically: the range [(x1, y1), (x2, y2)] constrains the first coordinate to [x1, x2]
/// and constrains the second coordinate only if the first coordinate is fixed (x1 = x2).
static void tupleRangeToBoundingBox(const Range & tuple_range, Float64 & x_min, Float64 & x_max, Float64 & y_min, Float64 & y_max)
{
    x_min = -std::numeric_limits<Float64>::infinity();
    x_max = std::numeric_limits<Float64>::infinity();
    y_min = -std::numeric_limits<Float64>::infinity();
    y_max = std::numeric_limits<Float64>::infinity();

    const Tuple * left = tuple_range.left.getType() == Field::Types::Tuple ? &tuple_range.left.safeGet<Tuple>() : nullptr;
    const Tuple * right = tuple_range.right.getType() == Field::Types::Tuple ? &tuple_range.right.safeGet<Tuple>() : nullptr;

    if (left && !left->empty())
        x_min = coordinateBoundToFloat64((*left)[0], /*is_left_bound*/ true);
    if (right && !right->empty())
        x_max = coordinateBoundToFloat64((*right)[0], /*is_left_bound*/ false);

    if (left && right && left->size() == 2 && right->size() == 2 && (*left)[0] == (*right)[0])
    {
        y_min = coordinateBoundToFloat64((*left)[1], /*is_left_bound*/ true);
        y_max = coordinateBoundToFloat64((*right)[1], /*is_left_bound*/ false);
    }
}

namespace
{

/// Whether a value of a `Tuple` key type may carry a `NULL` or a `NaN` below its top level. Such a value
/// compares as `NULL` or false at row level, while key order gives it a definite position, and nothing in
/// a key range reveals it: a granule of `Tuple(Int32, Nullable(Int32))` values `(2, 1), (2, NULL), (3, 0)`
/// has the ordinary bounds `[(2, 1), (3, 0)]`. The top level itself is analysed from the range, see below.
/// Only `Tuple` elements are descended: an `Array` or a `Map` comparison is `compareAt`-based, so it
/// answers a definite value for a nested `NULL` and orders a nested `NaN` exactly where the index does.
bool keyTypeMayHoldNestedNullOrNaN(const DataTypePtr & key_type)
{
    const auto * tuple = typeid_cast<const DataTypeTuple *>(&removeNullable(removeLowCardinality(*key_type)));
    if (!tuple)
        return false;

    for (const auto & element : tuple->getElements())
    {
        const IDataType & unwrapped = removeLowCardinality(*element);
        if (unwrapped.isNullable() || WhichDataType(removeNullable(unwrapped)).isFloat()
            || keyTypeMayHoldNestedNullOrNaN(element))
            return true;
    }
    return false;
}

/// Whether a range atom can be wrong about a key value that carries a nested `NULL` or `NaN`. Key order
/// puts such a value above every value that shares its prefix, and a row whose first differing position
/// holds one compares greater than the constant at row level too, or is `NULL`, which `WHERE` rejects
/// as well. So a range bounded above by an ordinary value excludes it on both sides, and only a range
/// that reaches `+inf` can claim it as matching, while `FUNCTION_NOT_IN_RANGE` or a range under `NOT`
/// may claim it either way. A set atom is not affected: both the set index and the row-level `IN`
/// compare whole tuples by hash, so a nested `NULL` or `NaN` matches only its identical copy on both sides.
bool atomMayClaimNestedNullOrNaN(const KeyCondition::RPNElement & element)
{
    return element.function == KeyCondition::RPNElement::FUNCTION_NOT_IN_RANGE
        || (element.function == KeyCondition::RPNElement::FUNCTION_IN_RANGE
            && (element.under_not || element.range.right.isPositiveInfinity()));
}

/// Whether the analysed range of a key column, read by `element`, may hold a NULL value. A NULL key
/// value is analysed as the `+inf` stand-in of the `NULLS LAST` order, so every range that reaches
/// `+inf` may hold one. A `NULL` or a `NaN` nested in a composite key value may sit anywhere inside the
/// range, see `atomMayClaimNestedNullOrNaN` for which atoms that matters for.
bool rangeOfKeyColumnMayHoldNull(
    const KeyCondition::RPNElement & element, const Range & key_range, const DataTypes & key_types, size_t key_position)
{
    if (key_position >= key_types.size() || !key_types[key_position])
        return false;

    const auto & key_type = key_types[key_position];
    return (key_range.right.isPositiveInfinity() && isNullableOrLowCardinalityNullable(key_type))
        || (atomMayClaimNestedNullOrNaN(element) && keyTypeMayHoldNestedNullOrNaN(key_type));
}

/// Pushes the mask of an atom group, given `apply_element`, which pushes the mask of one atom. Each atom
/// bounds the mask of the whole predicate leaf, so the group's mask is their intersection (see
/// `KeyCondition::RPNElement::group_atoms`).
template <typename ApplyElement, typename Stack>
void pushAtomGroupMask(const KeyCondition::RPNElement & group, const ApplyElement & apply_element, Stack & rpn_stack)
{
    BoolMask group_mask(true, true);
    for (const auto & atom : group.group_atoms)
    {
        apply_element(atom);
        group_mask = BoolMask::intersect(group_mask, rpn_stack.back());
        rpn_stack.pop_back();
    }
    rpn_stack.push_back(group_mask);
}

/// Whether the atom answers NULL - and hence "not true" to `WHERE` - for a NULL argument, instead of
/// answering true or false as `IS NULL` and `IS NOT NULL` do.
bool atomIsNullForNullArgument(const KeyCondition::RPNElement & element)
{
    /// Only for a bare key. A monotonic wrapper is not applied to the NULL stand-in bound, so the
    /// range algebra cannot see that the wrapper redefines the predicate for a NULL row - or refuses
    /// it, as a `CAST` to a non-Nullable type does.
    if (element.null_is_ordinary_value && element.set_index && !element.set_index->hasMonotonicFunctionsChain())
        return false;

    switch (element.function)
    {
        case KeyCondition::RPNElement::FUNCTION_IN_RANGE:
        case KeyCondition::RPNElement::FUNCTION_NOT_IN_RANGE:
        case KeyCondition::RPNElement::FUNCTION_IN_SET:
        case KeyCondition::RPNElement::FUNCTION_NOT_IN_SET:
        case KeyCondition::RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE:
        case KeyCondition::RPNElement::FUNCTION_POINT_IN_POLYGON:
            return true;
        case KeyCondition::RPNElement::FUNCTION_IS_NULL:
        case KeyCondition::RPNElement::FUNCTION_IS_NOT_NULL:
        case KeyCondition::RPNElement::FUNCTION_ATOM_GROUP:
        case KeyCondition::RPNElement::FUNCTION_UNKNOWN:
        case KeyCondition::RPNElement::FUNCTION_NOT:
        case KeyCondition::RPNElement::FUNCTION_AND:
        case KeyCondition::RPNElement::FUNCTION_OR:
        case KeyCondition::RPNElement::ALWAYS_FALSE:
        case KeyCondition::RPNElement::ALWAYS_TRUE:
            return false;
    }
}

}

/// `WHERE` rejects a row whose comparison is NULL, so a NULL key value satisfies neither a comparison
/// nor its negation. The two-valued range algebra of `checkInHyperrectangle` cannot express that: "no
/// NULL row lies inside the range" turns, under negation, into "every row lies outside it", which
/// reports a granule of NULLs as wholly matching a negated comparison - and the exact-count
/// optimization then counts the very rows the `WHERE` throws away. So the exactness of the whole
/// analysis is gone as soon as one such atom reads a `Nullable` key column whose range may hold a
/// NULL, or a composite key column whose values may carry a nested `NULL` or `NaN`, which is the same
/// "neither true nor false" at row level. `IS NULL` and `IS NOT NULL` are excluded: they answer true or false for a NULL as well, so
/// the algebra describes them exactly. A set-membership atom that compares a NULL as an ordinary
/// element - `nullIn`, `has` and their siblings - answers definitely too, and is excluded for the
/// same reason even though it shares an RPN function with `in`, but only over a bare key. Only
/// `can_be_false` is affected; `can_be_true`, and with it every pruning decision, is left alone.
bool KeyCondition::mayReadNullKeyValue(const Hyperrectangle & hyperrectangle, const DataTypes & key_types) const
{
    for (const auto & element : expandAtomGroups(rpn))
    {
        if (!atomIsNullForNullArgument(element))
            continue;

        for (size_t key_column : element.key_columns)
            if (key_column < hyperrectangle.size() && rangeOfKeyColumnMayHoldNull(element, hyperrectangle[key_column], key_types, key_column))
                return true;
    }

    return false;
}

bool KeyCondition::mayClaimNestedNullOrNaN(const DataTypes & key_types) const
{
    for (const auto & element : expandAtomGroups(rpn))
    {
        if (!atomIsNullForNullArgument(element) || !atomMayClaimNestedNullOrNaN(element))
            continue;

        for (size_t key_column : element.key_columns)
            if (key_column < key_types.size() && key_types[key_column] && keyTypeMayHoldNestedNullOrNaN(key_types[key_column]))
                return true;
    }

    return false;
}

/// The same over the sparse representation of the primary index, where a key column is addressed by
/// its position among the columns the index resolves. A key column it does not resolve is checked as the
/// whole universe, except by a range atom, which answers `(true, true)` for such a column.
bool KeyCondition::mayReadNullKeyValue(
    const std::vector<int> & key_col_to_sparse_pos, const Hyperrectangle & sparse_hyperrectangle, const DataTypes & key_types) const
{
    for (const auto & element : expandAtomGroups(rpn))
    {
        if (!atomIsNullForNullArgument(element))
            continue;

        for (size_t key_column : element.key_columns)
        {
            if (key_column >= key_col_to_sparse_pos.size() || key_col_to_sparse_pos[key_column] == -1)
            {
                if (element.function != RPNElement::FUNCTION_IN_RANGE && element.function != RPNElement::FUNCTION_NOT_IN_RANGE
                    && rangeOfKeyColumnMayHoldNull(element, Range::createWholeUniverse(), key_types, key_column))
                    return true;
                continue;
            }

            const size_t sparse_pos = static_cast<size_t>(key_col_to_sparse_pos[key_column]);
            if (sparse_pos < sparse_hyperrectangle.size()
                && rangeOfKeyColumnMayHoldNull(element, sparse_hyperrectangle[sparse_pos], key_types, key_column))
                return true;
        }
    }

    return false;
}

/// Whether a set can contain an element equal to NaN, for a column whose bounds hide one.
/// `ordered_set` is sorted, NaN sorts after every finite value and NULL sorts after NaN,
/// so for a single-column set this is the last non-NULL element.
static bool setMayMatchHiddenNaN(const MergeTreeSetIndex & set_index, const VectorWithMemoryTracking<UInt8> & bounds_may_hide_nan)
{
    const auto & mapping = set_index.getIndexesMapping();
    const auto & columns = set_index.getOrderedSet();
    for (size_t i = 0; i < mapping.size(); ++i)
    {
        const size_t key_column = mapping[i].key_index;
        if (key_column >= bounds_may_hide_nan.size() || !bounds_may_hide_nan[key_column])
            continue;

        /// The last-element test below is valid only for a lone column storing the set's own values:
        /// lexicographic tuple order can place a NaN anywhere, and a chain can map any element to NaN.
        if (mapping.size() != 1 || !mapping[i].functions.empty())
            return true;

        const IColumn & column = *columns[i];
        size_t size = column.size();
        while (size > 0 && column.isNullAt(size - 1))
            --size;
        if (size > 0 && column[size - 1].isNaN())
            return true;
    }
    return false;
}

static bool anyBoundsMayHideNaN(const std::vector<size_t> & key_columns, const VectorWithMemoryTracking<UInt8> * bounds_may_hide_nan)
{
    if (!bounds_may_hide_nan)
        return false;
    return std::any_of(
        key_columns.begin(),
        key_columns.end(),
        [&](size_t c) { return c < bounds_may_hide_nan->size() && (*bounds_may_hide_nan)[c]; });
}

bool KeyCondition::fieldHasNullInside(const Field & field)
{
    switch (field.getType())
    {
        case Field::Types::Null:
            return !field.isPositiveInfinity() && !field.isNegativeInfinity();
        case Field::Types::Tuple:
        {
            for (const auto & element : field.safeGet<Tuple>())
                if (fieldHasNullInside(element))
                    return true;
            return false;
        }
        case Field::Types::Array:
        {
            for (const auto & element : field.safeGet<Array>())
                if (fieldHasNullInside(element))
                    return true;
            return false;
        }
        case Field::Types::Map:
        {
            for (const auto & element : field.safeGet<Map>())
                if (fieldHasNullInside(element))
                    return true;
            return false;
        }
        default:
            return false;
    }
}

BoolMask KeyCondition::checkInHyperrectangle(
    const Hyperrectangle & hyperrectangle,
    const DataTypes & data_types,
    const ColumnIndexToBloomFilter & column_index_to_column_bf,
    const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn,
    const VectorWithMemoryTracking<UInt8> * bounds_may_hide_nan) const
{
    InlinedVectorWithMemoryTracking<BoolMask, 16> rpn_stack;

    auto curve_type = [&](size_t key_column_pos)
    {
        for (const auto & curve : key_space_filling_curves)
            if (curve.key_column_pos == key_column_pos)
                return curve.type;
        return SpaceFillingCurveType::Unknown;
    };

    /// Pushes the mask of an atom or a constant onto `rpn_stack`, or applies a logical operator to it.
    /// Returns false when the element cannot be evaluated on the hyperrectangle. The pushed mask
    /// `(true, true)` then claims nothing, and the element is reported as unknown, so it does not replace
    /// the result that another index reported for it.
    const auto apply_element = [&](const RPNElement & element) -> bool
    {
        if (element.argument_num_of_space_filling_curve.has_value())
        {
            /// If a condition on argument of a space filling curve wasn't collapsed into FUNCTION_ARGS_IN_HYPERRECTANGLE,
            /// we cannot process it.
            rpn_stack.emplace_back(true, true);
            return false;
        }
        if (element.function == RPNElement::FUNCTION_UNKNOWN)
        {
            rpn_stack.emplace_back(true, true);
            return false;
        }

        if (element.function == RPNElement::FUNCTION_IN_RANGE
            || element.function == RPNElement::FUNCTION_NOT_IN_RANGE)
        {
            size_t key_column = element.getKeyColumn();
            if (key_column >= hyperrectangle.size())
            {
                rpn_stack.emplace_back(true, true);
                return false;
            }

            /// Avoid copying Range when there is no monotonic function chain (the common case).
            const Range * key_range_ptr = &hyperrectangle[key_column];
            std::optional<Range> key_range_storage;

            /// A NULL nested in a `Tuple` key value is stored above every value of its element, while
            /// `Field` order puts it below them, so the upper bound comes out in `Field` order below
            /// rows the key stores under it: `(2, 3)` is above `(2, NULL)`. The upper bound is widened to
            /// `+inf`, which claims nothing about the column. A lower bound holding such a NULL only
            /// comes out lower and needs no widening.
            const bool upper_bound_widened = fieldHasNullInside(key_range_ptr->right);
            if (unlikely(upper_bound_widened))
            {
                key_range_storage = *key_range_ptr;
                key_range_storage->right = POSITIVE_INFINITY;
                key_range_storage->right_included = true;
                key_range_ptr = &*key_range_storage;
            }

            /// The case when the column is wrapped in a chain of possibly monotonic functions.
            if (!element.monotonic_functions_chain.empty())
            {
                std::optional<Range> new_range = applyMonotonicFunctionsChainToRange(
                    *key_range_ptr,
                    element.monotonic_functions_chain,
                    element.first_function_number,
                    data_types[key_column],
                    single_point
                );

                if (!new_range)
                {
                    rpn_stack.emplace_back(true, true);
                    return false;
                }
                key_range_storage = *new_range;
                key_range_ptr = &*key_range_storage;
            }

            const Range & key_range = *key_range_ptr;

            bool intersects = element.range.intersectsRange(key_range);
            bool contains = element.range.containsRange(key_range);

            /// NaN doesn't satisfy any comparison condition in SQL (e.g., NaN > 0 is false/NULL).
            /// In ClickHouse sort order, NaN has a defined position (after +inf), so Range-based
            /// analysis may incorrectly include NaN values.
            /// - If left bound is NaN: all values in the range are NaN (NaN sorts last),
            ///   so no comparison condition can be true.
            /// - If only right bound is NaN: the range extends into NaN territory,
            ///   so it cannot be fully contained (NaN values don't satisfy the condition).
            /// - A NaN or a NULL nested in a Tuple bound - the bound of a whole-tuple key comparison - is
            ///   invisible to `Field::isNaN` and `Field::isNull`, and key order does not reproduce the
            ///   row-level comparison for it either, so the containment claim is dropped.
            ///   `intersects` is left alone: keeping the granule is the safe direction.
            /// - If the bounds were computed from non-NaN values only, a NaN row may sit outside them,
            ///   so containing them is not containing every row, and a monotonic chain can map that
            ///   row to a value outside the image of the bounds, so the atom can also be true.
            if (unlikely(key_range.left.isNaN()))
            {
                intersects = false;
                contains = false;
            }
            else if (unlikely(key_range.right.isNaN() || upper_bound_widened))
            {
                contains = false;
            }
            else if (unlikely(hasNullOrNaNInside(key_range.left) || hasNullOrNaNInside(key_range.right)))
            {
                contains = false;
            }

            if (bounds_may_hide_nan && key_column < bounds_may_hide_nan->size() && (*bounds_may_hide_nan)[key_column])
            {
                contains = false;
                if (!element.monotonic_functions_chain.empty())
                    intersects = true;
            }

            rpn_stack.emplace_back(intersects, !contains);

            // we don't create bloom_filter_data if monotonic_functions_chain is present
            if (rpn_stack.back().can_be_true && element.bloom_filter_data && element.monotonic_functions_chain.empty())
            {
                rpn_stack.back().can_be_true = mayExistOnBloomFilter(*element.bloom_filter_data, column_index_to_column_bf);
            }

            /// If the condition is relaxed, the `can_be_false` branch is no longer reliable; it may have false negatives.
            /// If `element.range` is relaxed (and thus wider) and contains `key_range`, then `can_be_false` becomes false.
            /// However, in reality `can_be_false` may be true, because the actual range of element may be stricter than `element.range`.
            /// For example, for `match(...)`, a false negative here (i.e. `can_be_false` is false) would make
            /// `not match(...)` set `can_be_true = false`, causing us to skip the granule, which would be incorrect.
            /// Therefore, we must set `can_be_false = true` to be safe.
            /// Additionally, when `KeyCondition::isRelaxed()` is true, the caller should ignore `can_be_false` anyway.
            if (element.relaxed)
                rpn_stack.back().can_be_false = true;

            if (element.function == RPNElement::FUNCTION_NOT_IN_RANGE)
                rpn_stack.back() = !rpn_stack.back();
        }
        else if (element.function == RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE)
        {
            /** The case of space-filling curves.
              * We unpack the range of a space filling curve into hyperrectangles of their arguments,
              * and then check the intersection of them with the given hyperrectangle from the key condition.
              *
              * Note: you might find this code hard to understand,
              * because there are three different hyperrectangles involved:
              *
              * 1. A hyperrectangle derived from the range of the table's sparse index (marks granule): `hyperrectangle`
              *    We analyze its dimension `key_range`, corresponding to the `key_column`.
              *    For example, the table's key is a single column `mortonEncode(x, y)`,
              *    the current granule is [500, 600], and it means that
              *    mortonEncode(x, y) in [500, 600]
              *
              * 2. A hyperrectangle derived from the key condition, e.g.
              *    `x >= 10 AND x <= 20 AND y >= 20 AND y <= 30` defines: (x, y) in [10, 20] × [20, 30]
              *
              * 3. A set of hyperrectangles that we obtain by inverting the space-filling curve on the range:
              *    From mortonEncode(x, y) in [500, 600]
              *    We get (x, y) in [30, 31] × [12, 13]
              *        or (x, y) in [28, 31] × [14, 15];
              *        or (x, y) in [0, 7] × [16, 23];
              *        or (x, y) in [8, 11] × [16, 19];
              *        or (x, y) in [12, 15] × [16, 17];
              *        or (x, y) in [12, 12] × [18, 18];
              *
              *  And we analyze the intersection of (2) and (3).
              */

            size_t key_column = element.getKeyColumn();
            if (key_column >= hyperrectangle.size())
            {
                rpn_stack.emplace_back(true, true);
                return false;
            }

            Range key_range = hyperrectangle[key_column];

            /// The only possible result type of a space filling curve is UInt64.
            /// We also only check bounded ranges.
            if (key_range.left.getType() == Field::Types::UInt64
                && key_range.right.getType() == Field::Types::UInt64)
            {
                key_range.shrinkToIncludedIfPossible();

                size_t num_dimensions = element.space_filling_curve_args_hyperrectangle.size();

                /// Let's support only the case of 2d, because I'm not confident in other cases.
                if (num_dimensions == 2)
                {
                    UInt64 left = key_range.left.safeGet<UInt64>();
                    UInt64 right = key_range.right.safeGet<UInt64>();

                    BoolMask mask(false, true);
                    auto hyperrectangle_intersection_callback = [&](std::array<std::pair<UInt64, UInt64>, 2> curve_hyperrectangle)
                    {
                        BoolMask current_intersection(true, false);
                        for (size_t dim = 0; dim < num_dimensions; ++dim)
                        {
                            const Range & condition_arg_range = element.space_filling_curve_args_hyperrectangle[dim];

                            const Range curve_arg_range(
                                curve_hyperrectangle[dim].first, true,
                                curve_hyperrectangle[dim].second, true);

                            bool intersects = condition_arg_range.intersectsRange(curve_arg_range);
                            bool contains = condition_arg_range.containsRange(curve_arg_range);

                            current_intersection = current_intersection & BoolMask(intersects, !contains);
                        }

                        mask = BoolMask::combine(mask, current_intersection);
                    };

                    /// After `shrinkToIncludedIfPossible`, an empty range, such as `(5, 6)`, has `left > right`.
                    /// It contains no values, so the condition cannot be true in it, which is the initial value of `mask`.
                    if (left <= right)
                    {
                        switch (curve_type(key_column))
                        {
                            case SpaceFillingCurveType::Hilbert:
                            {
                                hilbertIntervalToHyperrectangles2D(left, right, hyperrectangle_intersection_callback);
                                break;
                            }
                            case SpaceFillingCurveType::Morton:
                            {
                                mortonIntervalToHyperrectangles<2>(left, right, hyperrectangle_intersection_callback);
                                break;
                            }
                            case SpaceFillingCurveType::Unknown:
                            {
                                throw Exception(ErrorCodes::LOGICAL_ERROR, "curve_type is `Unknown`. It is a bug.");
                            }
                        }
                    }

                    rpn_stack.emplace_back(mask);
                }
                else
                {
                    rpn_stack.emplace_back(true, true);
                    return false;
                }
            }
            else
            {
                rpn_stack.emplace_back(true, true);
                return false;
            }

            /** Note: we can consider implementing a simpler solution, based on "hidden keys".
              * It means, when we have a table's key like (a, b, mortonCurve(x, y))
              * we extract the arguments from the curves, and append them to the key,
              * imagining that we have the key (a, b, mortonCurve(x, y), x, y)
              *
              * Then while we analyze the granule's range between (a, b, mortonCurve(x, y))
              * and decompose it to the series of hyperrectangles,
              * we can construct a series of hyperrectangles of the extended key (a, b, mortonCurve(x, y), x, y),
              * and then do everything as usual.
              *
              * This approach is generalizable to any functions, that have preimage of interval
              * represented by a set of hyperrectangles.
              */
        }
        else if (element.function == RPNElement::FUNCTION_POINT_IN_POLYGON)
        {
            /** There are 2 kinds of polygons:
              *   1. Polygon by minmax index or primary key index
              *   2. Polygons which is provided by user
              *
              * Polygon by minmax index:
              *   For hyperrectangle [1, 2] × [3, 4] we can create a polygon with 4 points: (1, 3), (1, 4), (2, 4), (2, 3)
              *
              * Algorithm:
              *   Check whether there is any intersection of the 2 polygons. If true return {true, true}, else return {false, true}.
              */

            Float64 x_min = std::numeric_limits<Float64>::quiet_NaN();
            Float64 x_max = std::numeric_limits<Float64>::quiet_NaN();
            Float64 y_min = std::numeric_limits<Float64>::quiet_NaN();
            Float64 y_max = std::numeric_limits<Float64>::quiet_NaN();

            if (element.key_columns.size() == 1)
            {
                /// The point is a whole key column of type Tuple of two coordinates (e.g. `Point`).
                if (element.key_columns[0] >= hyperrectangle.size())
                {
                    rpn_stack.emplace_back(true, true);
                    return false;
                }

                tupleRangeToBoundingBox(hyperrectangle[element.key_columns[0]], x_min, x_max, y_min, y_max);
            }
            else
            {
                if (element.key_columns[0] >= hyperrectangle.size() || element.key_columns[1] >= hyperrectangle.size())
                {
                    rpn_stack.emplace_back(true, true);
                    return false;
                }

                const auto & range_x = hyperrectangle[element.key_columns[0]];
                const auto & range_y = hyperrectangle[element.key_columns[1]];

                x_min = coordinateBoundToFloat64(range_x.left, /*is_left_bound*/ true);
                x_max = coordinateBoundToFloat64(range_x.right, /*is_left_bound*/ false);
                y_min = coordinateBoundToFloat64(range_y.left, /*is_left_bound*/ true);
                y_max = coordinateBoundToFloat64(range_y.right, /*is_left_bound*/ false);
            }

            if (unlikely(std::isnan(x_min) || std::isnan(x_max) || std::isnan(y_min) || std::isnan(y_max)))
            {
                rpn_stack.emplace_back(true, true);
                return false;
            }

            using Point = KeyCondition::RPNElement::Polygon::PointT;
            using Box   = Geo::Box;

            Box index_box(Point(x_min, y_min), Point(x_max, y_max));

            // Very cheap bbox vs bbox check
            const auto & poly_bbox = element.polygon->bbox;
            const auto & poly_min = poly_bbox.min_corner;
            const auto & poly_max = poly_bbox.max_corner;
            const auto & index_min = index_box.min_corner;
            const auto & index_max = index_box.max_corner;

            bool disjoint
                = index_max.x < poly_min.x || index_min.x > poly_max.x || index_max.y < poly_min.y || index_min.y > poly_max.y;

            if (disjoint)
            {
                // Indices box does not overlap with polygon bbox. So we can skip the expensive `intersects` call
                rpn_stack.emplace_back(false, true);
                return true;
            }

            /// Because the polygon may have a hole so the "can_be_false" should always be true.
            bool intersects = Geo::intersects(index_box, element.polygon->ring);
            rpn_stack.emplace_back(intersects, true);
        }
        else if (
            element.function == RPNElement::FUNCTION_IS_NULL
            || element.function == RPNElement::FUNCTION_IS_NOT_NULL)
        {
            size_t key_column = element.getKeyColumn();
            if (key_column >= hyperrectangle.size())
            {
                rpn_stack.emplace_back(true, true);
                return false;
            }

            const Range * key_range = &hyperrectangle[key_column];

            /// No need to apply monotonic functions as nulls are kept.
            bool intersects = element.range.intersectsRange(*key_range);
            bool contains = element.range.containsRange(*key_range);

            rpn_stack.emplace_back(intersects, !contains);

            if (element.relaxed)
                rpn_stack.back().can_be_false = true;

            if (element.function == RPNElement::FUNCTION_IS_NULL)
                rpn_stack.back() = !rpn_stack.back();
        }
        else if (
            element.function == RPNElement::FUNCTION_IN_SET
            || element.function == RPNElement::FUNCTION_NOT_IN_SET)
        {
            if (!element.set_index)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Set for IN is not created yet");

            /// We call set_index->checkInRange.
            /// In theory this should be a checkInHyperrectangle rather than checkInRange.
            /// checkInRange may produce false positives if some set element is in range but not in
            /// hyperrectangle. But for MergeTreeSetIndex, range lookup is more efficient than
            /// hyperrectangle lookup: range lookup is a binary search in O(log n) time, while
            /// hyperrectangle lookup requires an O(n) scan in the worst case.
            /// So we use checkInRange as an approximation of checkInHyperrectangle. This doesn't
            /// break correctness because it can't produce false negatives, because the range is
            /// a superset of the hyperrectangle.
            ///
            /// Moreover, when this KeyCondition::checkInHyperrectangle is called from
            /// forAnyHyperrectangle, this checkInRange is equivalent to a checkInHyperrectangle,
            /// no false positives.
            /// Proof: Recall how forAnyHyperrectangle produces its hyperrectangles:
            ///  > For example, the range [ x1 y1 .. x2 y2 ] given x1 != x2 is equal to the union of
            ///  > the following three hyperrectangles:
            ///  > [x1]       × [y1 .. +inf)
            ///  > (x1 .. x2) × (-inf .. +inf)
            ///  > [x2]       × (-inf .. y2]
            /// (The above is applied recursively, i.e. y1 and y2 are tails of the tuple,
            ///  not necessarily individual tuple elements.)
            /// Suppose the MergeTreeSetIndex contains a set element that's inside the range but not
            /// inside the hyperrectangle. It's a tuple (..., x, ..., y, ...), where y is outside
            /// the corresponding hyperrectangle range, and x corresponds to a hyperrectangle range
            /// that is not a single element. So x must come from the `(x1 .. x2) × (-inf .. +inf)`
            /// case. But then y's range is (-inf, +inf), so y can't be outside its range. Contradiction.
            ///
            /// It may make sense to implement proper MergeTreeSetIndex::checkInHyperrectangle too,
            /// for cases when KeyCondition::checkInHyperrectangle is called directly, e.g. based on
            /// min/max index in MergeTree or Parquet file metadata.

            /// But if set_index->checkInRange exists, can't KeyCondition::checkInRange call it
            /// once for the initial key range instead of going through forAnyHyperrectangle?
            /// No, that would be incorrect if the set's tuple doesn't include all key columns.
            /// For example,
            ///   (x, y, z) BETWEEN (10, 100, 1000) AND (20, 200, 2000)
            /// is neither necessary nor sufficient for
            ///   (x, z) BETWEEN (10, 1000) AND (20, 2000)
            /// E.g. (20, 300, 1500) satisfies the second condition but not the first,
            /// but  (20, 150, 3000) satisfies the first condition but not the second.

            rpn_stack.emplace_back(element.set_index->checkInRange(hyperrectangle, data_types, element.first_function_number, single_point));

            if (rpn_stack.back().can_be_true && element.bloom_filter_data)
            {
                rpn_stack.back().can_be_true = mayExistOnBloomFilter(*element.bloom_filter_data, column_index_to_column_bf);
            }

            /// If the condition is relaxed, the `can_be_false` branch is no longer reliable; it may have false negatives.
            /// Additionally, when `KeyCondition::isRelaxed()` is true, the caller should ignore `can_be_false` anyway.
            /// Therefore, we must set `can_be_false = true` to be safe.
            if (element.relaxed)
                rpn_stack.back().can_be_false = true;

            /// A row outside bounds computed from non-NaN values only is not covered by the lookup above:
            /// it does not have to satisfy the set, and set membership treats NaN as equal to NaN, so it
            /// may also match a set holding a NaN.
            if (anyBoundsMayHideNaN(element.key_columns, bounds_may_hide_nan))
            {
                rpn_stack.back().can_be_false = true;
                if (setMayMatchHiddenNaN(*element.set_index, *bounds_may_hide_nan))
                    rpn_stack.back().can_be_true = true;
            }

            if (element.function == RPNElement::FUNCTION_NOT_IN_SET)
                rpn_stack.back() = !rpn_stack.back();
        }
        else if (element.function == RPNElement::FUNCTION_NOT)
        {
            chassert(!rpn_stack.empty());

            rpn_stack.back() = !rpn_stack.back();
        }
        else if (element.function == RPNElement::FUNCTION_AND)
        {
            chassert(!rpn_stack.empty());

            auto arg1 = rpn_stack.back();
            rpn_stack.pop_back();
            auto arg2 = rpn_stack.back();
            rpn_stack.back() = arg1 & arg2;
        }
        else if (element.function == RPNElement::FUNCTION_OR)
        {
            chassert(!rpn_stack.empty());

            auto arg1 = rpn_stack.back();
            rpn_stack.pop_back();
            auto arg2 = rpn_stack.back();
            rpn_stack.back() = arg1 | arg2;
        }
        else if (element.function == RPNElement::ALWAYS_FALSE)
        {
            rpn_stack.emplace_back(false, true);
        }
        else if (element.function == RPNElement::ALWAYS_TRUE)
        {
            rpn_stack.emplace_back(true, false);
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected function type in KeyCondition::RPNElement");

        return true;
    };

    /// The reported position is the element's position in the RPN built from the filter, which is the layout
    /// the disjunction bitset is read against. A position that is never reported keeps the bitset's all-true default.
    for (const auto & element : rpn)
    {
        bool evaluated = false;
        if (element.function == RPNElement::FUNCTION_ATOM_GROUP)
        {
            /// The mask of a group intersects the masks of its atoms, so it claims something as soon as
            /// one atom is evaluated.
            const auto apply_atom = [&](const RPNElement & atom)
            {
                if (apply_element(atom))
                    evaluated = true;
            };
            pushAtomGroupMask(element, apply_atom, rpn_stack);
        }
        else
        {
            evaluated = apply_element(element);
        }

        if (update_partial_disjunction_result_fn && element.position_in_filter_rpn)
            update_partial_disjunction_result_fn(*element.position_in_filter_rpn, rpn_stack.back().can_be_true, !evaluated);
    }

    if (rpn_stack.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size in KeyCondition::checkInHyperrectangle");

    if (unlikely(!rpn_stack[0].can_be_false && mayReadNullKeyValue(hyperrectangle, data_types)))
        rpn_stack[0].can_be_false = true;

    return rpn_stack[0];
}

BoolMask KeyCondition::checkInHyperrectangle(
    const std::vector<int> & key_col_to_sparse_pos,
    const Hyperrectangle & sparse_hyperrectangle,
    const DataTypes & sparse_data_types,
    const DataTypes & key_types) const
{
    InlinedVectorWithMemoryTracking<BoolMask, 16> rpn_stack;

    auto get_sparse_info = [&](size_t key_column) -> std::pair<bool, size_t>
    {
        bool is_key_col_present = (key_column < key_col_to_sparse_pos.size() && key_col_to_sparse_pos[key_column] != -1);
        const size_t sparse_pos = is_key_col_present ? static_cast<size_t>(key_col_to_sparse_pos[key_column]) : 0;
        return {is_key_col_present, sparse_pos};
    };

    auto curve_type = [&](size_t key_column_pos)
    {
        for (const auto & curve : key_space_filling_curves)
            if (curve.key_column_pos == key_column_pos)
                return curve.type;
        return SpaceFillingCurveType::Unknown;
    };

    /// Pushes the mask of an atom or a constant onto `rpn_stack`, or applies a logical operator to it.
    const auto apply_element = [&](const RPNElement & element)
    {
        if (element.argument_num_of_space_filling_curve.has_value())
        {
            /// If a condition on argument of a space filling curve wasn't collapsed into FUNCTION_ARGS_IN_HYPERRECTANGLE,
            /// we cannot process it.
            rpn_stack.emplace_back(true, true);
        }
        else if (element.function == RPNElement::FUNCTION_UNKNOWN)
        {
            rpn_stack.emplace_back(true, true);
        }
        else if (element.function == RPNElement::FUNCTION_IN_RANGE
              || element.function == RPNElement::FUNCTION_NOT_IN_RANGE)
        {
            size_t key_column = element.getKeyColumn();
            auto [is_key_col_present, sparse_pos] = get_sparse_info(key_column);

            if (!is_key_col_present)
            {
                /// Column not represented – treat as unknown for index pruning.
                rpn_stack.emplace_back(true, true);
            }
            else
            {
                /// The upper bound is widened when it holds a nested NULL, as in the overload above.
                const Range * key_range_ptr = &sparse_hyperrectangle[sparse_pos];
                std::optional<Range> key_range_storage;
                const bool upper_bound_widened = fieldHasNullInside(key_range_ptr->right);
                if (unlikely(upper_bound_widened))
                {
                    key_range_storage = *key_range_ptr;
                    key_range_storage->right = POSITIVE_INFINITY;
                    key_range_storage->right_included = true;
                    key_range_ptr = &*key_range_storage;
                }

                /// The column may be wrapped in a chain of possibly monotonic functions.
                if (!element.monotonic_functions_chain.empty())
                {
                    key_range_storage = applyMonotonicFunctionsChainToRange(
                        *key_range_ptr,
                        element.monotonic_functions_chain,
                        element.first_function_number,
                        sparse_data_types[sparse_pos],
                        single_point);
                    key_range_ptr = key_range_storage ? &*key_range_storage : nullptr;
                }

                if (!key_range_ptr)
                {
                    /// Cannot determine monotonicity on this range – unknown.
                    rpn_stack.emplace_back(true, true);
                }
                else
                {
                    const Range & key_range = *key_range_ptr;

                    bool intersects = element.range.intersectsRange(key_range);
                    bool contains = element.range.containsRange(key_range);

                    /// NaN doesn't satisfy any comparison condition in SQL (e.g., NaN > 0 is false/NULL).
                    /// In ClickHouse sort order, NaN has a defined position (after +inf), so Range-based
                    /// analysis may incorrectly include NaN values.
                    /// - If left bound is NaN: all values in the range are NaN (NaN sorts last),
                    ///   so no comparison condition can be true.
                    /// - If only right bound is NaN: the range extends into NaN territory,
                    ///   so it cannot be fully contained (NaN values don't satisfy the condition).
                    /// - A NaN or a NULL nested in a Tuple bound is invisible to `Field::isNaN` and
                    ///   `Field::isNull`, so only the containment claim is dropped.
                    if (unlikely(key_range.left.isNaN()))
                    {
                        intersects = false;
                        contains = false;
                    }
                    else if (unlikely(key_range.right.isNaN() || upper_bound_widened))
                    {
                        contains = false;
                    }
                    else if (unlikely(hasNullOrNaNInside(key_range.left) || hasNullOrNaNInside(key_range.right)))
                    {
                        contains = false;
                    }

                    rpn_stack.emplace_back(intersects, !contains);
                }
            }

            /// If the condition is relaxed, the `can_be_false` branch is no longer reliable; it may have false negatives.
            /// If `element.range` is relaxed (and thus wider) and contains `key_range`, then `can_be_false` becomes false.
            /// However, in reality `can_be_false` may be true, because the actual range of element may be stricter than `element.range`.
            /// For example, for `match(...)`, a false negative here (i.e. `can_be_false` is false) would make
            /// `not match(...)` set `can_be_true = false`, causing us to skip the granule, which would be incorrect.
            /// Therefore, we must set `can_be_false = true` to be safe.
            /// Additionally, when `KeyCondition::isRelaxed()` is true, the caller should ignore `can_be_false` anyway.
            if (element.relaxed)
                rpn_stack.back().can_be_false = true;

            if (element.function == RPNElement::FUNCTION_NOT_IN_RANGE)
                rpn_stack.back() = !rpn_stack.back();
        }
        else if (element.function == RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE)
        {
            /** The case of space-filling curves.
              * We unpack the range of a space filling curve into hyperrectangles of their arguments,
              * and then check the intersection of them with the given hyperrectangle from the key condition.
              *
              * Note: you might find this code hard to understand,
              * because there are three different hyperrectangles involved:
              *
              * 1. A hyperrectangle derived from the range of the table's sparse index (marks granule): `hyperrectangle`
              *    We analyze its dimension `key_range`, corresponding to the `key_column`.
              *    For example, the table's key is a single column `mortonEncode(x, y)`,
              *    the current granule is [500, 600], and it means that
              *    mortonEncode(x, y) in [500, 600]
              *
              * 2. A hyperrectangle derived from the key condition, e.g.
              *    `x >= 10 AND x <= 20 AND y >= 20 AND y <= 30` defines: (x, y) in [10, 20] × [20, 30]
              *
              * 3. A set of hyperrectangles that we obtain by inverting the space-filling curve on the range:
              *    From mortonEncode(x, y) in [500, 600]
              *    We get (x, y) in [30, 31] × [12, 13]
              *        or (x, y) in [28, 31] × [14, 15];
              *        or (x, y) in [0, 7] × [16, 23];
              *        or (x, y) in [8, 11] × [16, 19];
              *        or (x, y) in [12, 15] × [16, 17];
              *        or (x, y) in [12, 12] × [18, 18];
              *
              *  And we analyze the intersection of (2) and (3).
              */

            size_t key_column = element.getKeyColumn();
            auto [is_key_col_present, sparse_pos] = get_sparse_info(key_column);

            if (!is_key_col_present)
            {
                rpn_stack.emplace_back(true, true);
            }
            else
            {
                Range key_range = sparse_hyperrectangle[sparse_pos];

                /// The only possible result type of a space filling curve is UInt64.
                /// We also only check bounded ranges.
                if (key_range.left.getType() == Field::Types::UInt64
                    && key_range.right.getType() == Field::Types::UInt64)
                {
                    key_range.shrinkToIncludedIfPossible();

                    size_t num_dimensions = element.space_filling_curve_args_hyperrectangle.size();

                    /// Let's support only the case of 2d, because I'm not confident in other cases.
                    if (num_dimensions == 2)
                    {
                        UInt64 left = key_range.left.safeGet<UInt64>();
                        UInt64 right = key_range.right.safeGet<UInt64>();

                        BoolMask mask(false, true);
                        auto hyperrectangle_intersection_callback = [&](std::array<std::pair<UInt64, UInt64>, 2> curve_hyperrectangle)
                        {
                            BoolMask current_intersection(true, false);
                            for (size_t dim = 0; dim < num_dimensions; ++dim)
                            {
                                const Range & condition_arg_range = element.space_filling_curve_args_hyperrectangle[dim];

                                const Range curve_arg_range(
                                    curve_hyperrectangle[dim].first, true,
                                    curve_hyperrectangle[dim].second, true);

                                bool intersects = condition_arg_range.intersectsRange(curve_arg_range);
                                bool contains = condition_arg_range.containsRange(curve_arg_range);

                                current_intersection = current_intersection & BoolMask(intersects, !contains);
                            }

                            mask = BoolMask::combine(mask, current_intersection);
                        };

                        /// After `shrinkToIncludedIfPossible`, an empty range, such as `(5, 6)`, has `left > right`.
                        /// It contains no values, so the condition cannot be true in it, which is the initial value of `mask`.
                        if (left <= right)
                        {
                            switch (curve_type(key_column))
                            {
                                case SpaceFillingCurveType::Hilbert:
                                {
                                    hilbertIntervalToHyperrectangles2D(left, right, hyperrectangle_intersection_callback);
                                    break;
                                }
                                case SpaceFillingCurveType::Morton:
                                {
                                    mortonIntervalToHyperrectangles<2>(left, right, hyperrectangle_intersection_callback);
                                    break;
                                }
                                case SpaceFillingCurveType::Unknown:
                                {
                                    throw Exception(ErrorCodes::LOGICAL_ERROR, "curve_type is `Unknown`. It is a bug.");
                                }
                            }
                        }

                        rpn_stack.emplace_back(mask);
                    }
                    else
                    {
                        rpn_stack.emplace_back(true, true);
                    }
                }
                else
                {
                    rpn_stack.emplace_back(true, true);
                }
            }

            /** Note: we can consider implementing a simpler solution, based on "hidden keys".
              * It means, when we have a table's key like (a, b, mortonCurve(x, y))
              * we extract the arguments from the curves, and append them to the key,
              * imagining that we have the key (a, b, mortonCurve(x, y), x, y)
              *
              * Then while we analyze the granule's range between (a, b, mortonCurve(x, y))
              * and decompose it to the series of hyperrectangles,
              * we can construct a series of hyperrectangles of the extended key (a, b, mortonCurve(x, y), x, y),
              * and then do everything as usual.
              *
              * This approach is generalizable to any functions, that have preimage of interval
              * represented by a set of hyperrectangles.
              */
        }
        else if (element.function == RPNElement::FUNCTION_POINT_IN_POLYGON)
        {
            /** There are 2 kinds of polygons:
              *   1. Polygon by minmax index or primary key index
              *   2. Polygons which is provided by user
              *
              * Polygon by minmax index:
              *   For hyperrectangle [1, 2] × [3, 4] we can create a polygon with 4 points: (1, 3), (1, 4), (2, 4), (2, 3)
              *
              * Algorithm:
              *   Check whether there is any intersection of the 2 polygons. If true return {true, true}, else return {false, true}.
              */

            Float64 x_min = std::numeric_limits<Float64>::quiet_NaN();
            Float64 x_max = std::numeric_limits<Float64>::quiet_NaN();
            Float64 y_min = std::numeric_limits<Float64>::quiet_NaN();
            Float64 y_max = std::numeric_limits<Float64>::quiet_NaN();

            if (element.key_columns.size() == 1)
            {
                /// The point is a whole key column of type Tuple of two coordinates (e.g. `Point`).
                auto [is_key_col_present, sparse_pos] = get_sparse_info(element.key_columns[0]);

                if (!is_key_col_present)
                {
                    rpn_stack.emplace_back(true, true);
                    return;
                }

                tupleRangeToBoundingBox(sparse_hyperrectangle[sparse_pos], x_min, x_max, y_min, y_max);
            }
            else
            {
                size_t x_key_column = element.key_columns[0];
                size_t y_key_column = element.key_columns[1];

                auto [is_x_key_col_present, x_sparse_pos] = get_sparse_info(x_key_column);
                auto [is_y_key_col_present, y_sparse_pos] = get_sparse_info(y_key_column);

                if (!is_x_key_col_present && !is_y_key_col_present)
                {
                    /// Neither coordinate is available — nothing to prune on.
                    rpn_stack.emplace_back(true, true);
                    return;
                }

                /// For missing coordinates, assume (-inf, +inf) — we can still prune on the available coordinate.
                if (is_x_key_col_present)
                {
                    const auto & range_x = sparse_hyperrectangle[x_sparse_pos];
                    x_min = coordinateBoundToFloat64(range_x.left, /*is_left_bound*/ true);
                    x_max = coordinateBoundToFloat64(range_x.right, /*is_left_bound*/ false);
                }
                else
                {
                    x_min = -std::numeric_limits<Float64>::infinity();
                    x_max = std::numeric_limits<Float64>::infinity();
                }
                if (is_y_key_col_present)
                {
                    const auto & range_y = sparse_hyperrectangle[y_sparse_pos];
                    y_min = coordinateBoundToFloat64(range_y.left, /*is_left_bound*/ true);
                    y_max = coordinateBoundToFloat64(range_y.right, /*is_left_bound*/ false);
                }
                else
                {
                    y_min = -std::numeric_limits<Float64>::infinity();
                    y_max = std::numeric_limits<Float64>::infinity();
                }
            }

            if (unlikely(std::isnan(x_min) || std::isnan(x_max) || std::isnan(y_min) || std::isnan(y_max)))
            {
                rpn_stack.emplace_back(true, true);
                return;
            }

            using Point = KeyCondition::RPNElement::Polygon::PointT;
            using Box   = Geo::Box;

            Box index_box(Point(x_min, y_min), Point(x_max, y_max));

            // Very cheap bbox vs bbox check
            const auto & poly_bbox = element.polygon->bbox;
            const auto & poly_min = poly_bbox.min_corner;
            const auto & poly_max = poly_bbox.max_corner;
            const auto & index_min = index_box.min_corner;
            const auto & index_max = index_box.max_corner;

            bool disjoint
                = index_max.x < poly_min.x || index_min.x > poly_max.x || index_max.y < poly_min.y || index_min.y > poly_max.y;

            if (disjoint)
            {
                // Index box does not overlap with polygon bbox. So we can skip the expensive `intersects` call
                rpn_stack.emplace_back(false, true);
                return;
            }

            /// Because the polygon may have a hole so the "can_be_false" should always be true.
            bool intersects = Geo::intersects(index_box, element.polygon->ring);
            rpn_stack.emplace_back(intersects, true);
        }
        else if (element.function == RPNElement::FUNCTION_IS_NULL
              || element.function == RPNElement::FUNCTION_IS_NOT_NULL)
        {
            size_t key_column = element.getKeyColumn();
            auto [is_key_col_present, sparse_pos] = get_sparse_info(key_column);

            if (!is_key_col_present)
            {
                rpn_stack.emplace_back(true, true);
            }
            else
            {
                const Range * key_range = &sparse_hyperrectangle[sparse_pos];

                /// No need to apply monotonic functions as nulls are kept.
                bool intersects = element.range.intersectsRange(*key_range);
                bool contains   = element.range.containsRange(*key_range);

                rpn_stack.emplace_back(intersects, !contains);

                if (element.relaxed)
                    rpn_stack.back().can_be_false = true;

                if (element.function == RPNElement::FUNCTION_IS_NULL)
                    rpn_stack.back() = !rpn_stack.back();
            }
        }
        else if (element.function == RPNElement::FUNCTION_IN_SET
              || element.function == RPNElement::FUNCTION_NOT_IN_SET)
        {
            if (!element.set_index)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Set for IN is not created yet");

            /// We call set_index->checkInRange.
            /// In theory this should be a checkInHyperrectangle rather than checkInRange.
            /// checkInRange may produce false positives if some set element is in range but not in
            /// hyperrectangle. But for MergeTreeSetIndex, range lookup is more efficient than
            /// hyperrectangle lookup: range lookup is a binary search in O(log n) time, while
            /// hyperrectangle lookup requires an O(n) scan in the worst case.
            /// So we use checkInRange as an approximation of checkInHyperrectangle. This doesn't
            /// break correctness because it can't produce false negatives, because the range is
            /// a superset of the hyperrectangle.
            ///
            /// Moreover, when this KeyCondition::checkInHyperrectangle is called from
            /// forAnySparseHyperrectangle, this checkInRange is equivalent to a checkInHyperrectangle,
            /// no false positives.
            /// Proof: Recall how forAnySparseHyperrectangle produces its hyperrectangles:
            ///  > For example, the range [ x1 y1 .. x2 y2 ] given x1 != x2 is equal to the union of
            ///  > the following three hyperrectangles:
            ///  > [x1]       × [y1 .. +inf)
            ///  > (x1 .. x2) × (-inf .. +inf)
            ///  > [x2]       × (-inf .. y2]
            /// (The above is applied recursively, i.e. y1 and y2 are tails of the tuple,
            ///  not necessarily individual tuple elements.)
            /// Suppose the MergeTreeSetIndex contains a set element that's inside the range but not
            /// inside the hyperrectangle. It's a tuple (..., x, ..., y, ...), where y is outside
            /// the corresponding hyperrectangle range, and x corresponds to a hyperrectangle range
            /// that is not a single element. So x must come from the `(x1 .. x2) × (-inf .. +inf)`
            /// case. But then y's range is (-inf, +inf), so y can't be outside its range. Contradiction.
            ///
            /// It may make sense to implement proper MergeTreeSetIndex::checkInHyperrectangle too,
            /// for cases when KeyCondition::checkInHyperrectangle is called directly, e.g. based on
            /// min/max index in MergeTree or Parquet file metadata.

            /// But if set_index->checkInRange exists, can't KeyCondition::checkInRange call it
            /// once for the initial key range instead of going through forAnySparseHyperrectangle?
            /// No, that would be incorrect if the set's tuple doesn't include all key columns.
            /// For example,
            ///   (x, y, z) BETWEEN (10, 100, 1000) AND (20, 200, 2000)
            /// is neither necessary nor sufficient for
            ///   (x, z) BETWEEN (10, 1000) AND (20, 2000)
            /// E.g. (20, 300, 1500) satisfies the second condition but not the first,
            /// but  (20, 150, 3000) satisfies the first condition but not the second.

            rpn_stack.emplace_back(element.set_index->checkInRange(
                key_col_to_sparse_pos, sparse_hyperrectangle, sparse_data_types, element.first_function_number, single_point));

            /// If the condition is relaxed, the `can_be_false` branch is no longer reliable; it may have false negatives.
            /// Additionally, when `KeyCondition::isRelaxed()` is true, the caller should ignore `can_be_false` anyway.
            /// Therefore, we must set `can_be_false = true` to be safe.
            if (element.relaxed)
                rpn_stack.back().can_be_false = true;

            if (element.function == RPNElement::FUNCTION_NOT_IN_SET)
                rpn_stack.back() = !rpn_stack.back();
        }
        else if (element.function == RPNElement::FUNCTION_NOT)
        {
            chassert(!rpn_stack.empty());
            rpn_stack.back() = !rpn_stack.back();
        }
        else if (element.function == RPNElement::FUNCTION_AND)
        {
            chassert(!rpn_stack.empty());

            auto arg1 = rpn_stack.back();
            rpn_stack.pop_back();

            chassert(!rpn_stack.empty());
            auto arg2 = rpn_stack.back();
            rpn_stack.back() = arg1 & arg2;
        }
        else if (element.function == RPNElement::FUNCTION_OR)
        {
            chassert(!rpn_stack.empty());
            auto arg1 = rpn_stack.back();
            rpn_stack.pop_back();

            chassert(!rpn_stack.empty());
            auto arg2 = rpn_stack.back();
            rpn_stack.back() = arg1 | arg2;
        }
        else if (element.function == RPNElement::ALWAYS_FALSE)
        {
            rpn_stack.emplace_back(false, true);
        }
        else if (element.function == RPNElement::ALWAYS_TRUE)
        {
            rpn_stack.emplace_back(true, false);
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected function type in KeyCondition::RPNElement");
        }
    };

    for (const auto & element : rpn)
    {
        if (element.function == RPNElement::FUNCTION_ATOM_GROUP)
            pushAtomGroupMask(element, apply_element, rpn_stack);
        else
            apply_element(element);
    }

    if (rpn_stack.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size in KeyCondition::checkInHyperrectangle");

    if (unlikely(!rpn_stack[0].can_be_false && mayReadNullKeyValue(key_col_to_sparse_pos, sparse_hyperrectangle, key_types)))
        rpn_stack[0].can_be_false = true;

    return rpn_stack[0];
}

KeyCondition::BloomFilterData::Hashes KeyCondition::BloomFilterData::makeHashes(VectorWithMemoryTracking<uint64_t> hashes)
{
    std::sort(hashes.begin(), hashes.end());
    hashes.erase(std::unique(hashes.begin(), hashes.end()), hashes.end());
    if (hashes.size() < hashes.capacity() / 2)
        hashes.shrink_to_fit();
    return std::make_shared<const VectorWithMemoryTracking<uint64_t>>(std::move(hashes));
}

void KeyCondition::prepareBloomFilterData(std::function<std::optional<uint64_t>(size_t column_idx, const Field &)> hash_one,
                                          std::function<BloomFilterData::Hashes(size_t column_idx, const ColumnPtr &)> hash_many)
{
    forEachAtomWithPolarity(rpn, [&](RPNElement & rpn_element, bool positive)
    {
        /// A lookup can only rule out the positive form of an atom (`x = c` of `x != c`), and a row group is skipped
        /// only when the whole condition cannot be true, so it is useless for an atom whose positive form ends up inverted.
        const bool negated = rpn_element.function == RPNElement::FUNCTION_NOT_IN_RANGE
            || rpn_element.function == RPNElement::FUNCTION_NOT_IN_SET;
        if (negated == positive)
            return;

        if (!rpn_element.monotonic_functions_chain.empty())
        {
            /// We could apply the inverse functions to get the key value when possible.
            /// This is currently not implemented.
            return;
        }

        KeyCondition::BloomFilterData::HashesForColumns hashes;

        if (rpn_element.function == RPNElement::FUNCTION_IN_RANGE
            || rpn_element.function == RPNElement::FUNCTION_NOT_IN_RANGE)
        {
            // Only FUNCTION_EQUALS is supported and for that extremes need to be the same
            if (rpn_element.range.left != rpn_element.range.right)
            {
                return;
            }

            auto hashed_value = hash_one(rpn_element.getKeyColumn(), rpn_element.range.left);

            if (!hashed_value)
            {
                return;
            }

            hashes.emplace_back(BloomFilterData::makeHashes({*hashed_value}));

            std::vector<std::size_t> key_columns_for_element;
            key_columns_for_element.emplace_back(rpn_element.getKeyColumn());

            rpn_element.bloom_filter_data = KeyCondition::BloomFilterData {std::move(hashes), std::move(key_columns_for_element)};
        }
        else if (rpn_element.function == RPNElement::FUNCTION_IN_SET
                 || rpn_element.function == RPNElement::FUNCTION_NOT_IN_SET)
        {
            const auto & set_index = rpn_element.set_index;
            const auto & ordered_set = set_index->getOrderedSet();
            const auto & indexes_mapping = set_index->getIndexesMapping();

            std::vector<std::size_t> key_columns_for_element;

            for (auto i = 0u; i < ordered_set.size(); i++)
            {
                if (!indexes_mapping[i].functions.empty())
                {
                    continue;
                }

                const auto & set_column = ordered_set[i];

                auto hashes_for_column = hash_many(indexes_mapping[i].key_index, set_column);

                if (!hashes_for_column || hashes_for_column->empty())
                {
                    continue;
                }

                chassert(std::adjacent_find(hashes_for_column->begin(), hashes_for_column->end(), std::greater_equal<>())
                    == hashes_for_column->end());

                hashes.emplace_back(std::move(hashes_for_column));

                key_columns_for_element.push_back(indexes_mapping[i].key_index);
            }

            if (hashes.empty())
            {
                return;
            }

            rpn_element.bloom_filter_data = {std::move(hashes), std::move(key_columns_for_element)};
        }
    });
}

bool KeyCondition::mayBeTrueInRange(
    size_t used_key_size,
    const FieldRef * left_keys,
    const FieldRef * right_keys,
    const DataTypes & data_types) const
{
    return checkInRange(used_key_size, left_keys, right_keys, data_types, BoolMask::consider_only_can_be_true).can_be_true;
}

String KeyCondition::RPNElement::toString(const std::vector<String> & key_names) const
{
    WriteBufferFromOwnString buf;

    auto print_functions_chain_start = [&](const MonotonicFunctionsChain & chain)
    {
        for (auto it = chain.rbegin(); it != chain.rend(); ++it)
        {
            buf << (*it)->getName() << "(";
            if (const auto * func = typeid_cast<const FunctionWithOptionalConstArg *>(it->get()))
            {
                if (func->getKind() == FunctionWithOptionalConstArg::Kind::LEFT_CONST)
                    buf << applyVisitor(FieldVisitorToString(), (*func->getConstArg().column)[0]) << ", ";
            }
        }
    };

    auto print_functions_chain_end = [&](const MonotonicFunctionsChain & chain)
    {
        for (const auto & f : chain)
        {
            if (const auto * func = typeid_cast<const FunctionWithOptionalConstArg *>(f.get()))
            {
                if (func->getKind() == FunctionWithOptionalConstArg::Kind::RIGHT_CONST)
                    buf << ", " << applyVisitor(FieldVisitorToString(), (*func->getConstArg().column)[0]);
            }
            buf << ")";
        }
    };

    auto print_column_name = [&](size_t key_column)
    {
        if (argument_num_of_space_filling_curve)
            buf << "argument " << *argument_num_of_space_filling_curve << " of ";

        if (key_names.empty())
            buf << "column " << key_column;
        else
            buf << key_names.at(key_column);
    };

    auto print_wrapped_columns = [&]()
    {
        print_functions_chain_start(monotonic_functions_chain);

        if (key_columns.size() > 1)
            buf << "(";

        for (size_t i = 0; i < key_columns.size(); ++i)
        {
            if (i > 0)
                buf << ", ";

            if (set_index)
            {
                chassert(set_index->getIndexesMapping().at(i).key_index == key_columns[i]);
                /// Each tuple element may have its own functions chain.
                print_functions_chain_start(set_index->getIndexesMapping().at(i).functions);
            }

            print_column_name(key_columns[i]);

            if (set_index)
                print_functions_chain_end(set_index->getIndexesMapping().at(i).functions);
        }

        if (key_columns.size() > 1)
            buf << ")";

        print_functions_chain_end(monotonic_functions_chain);
    };

    switch (function)
    {
        case FUNCTION_AND:
            return "and";
        case FUNCTION_OR:
            return "or";
        case FUNCTION_NOT:
            return "not";
        case FUNCTION_UNKNOWN:
            return "unknown";
        case FUNCTION_ATOM_GROUP:
        {
            buf << "atom_group(";
            for (size_t i = 0; i < group_atoms.size(); ++i)
            {
                if (i)
                    buf << ", ";
                buf << group_atoms[i].toString(key_names);
            }
            buf << ")";
            return buf.str();
        }
        case FUNCTION_NOT_IN_SET:
        case FUNCTION_IN_SET:
        {
            buf << "(";
            print_wrapped_columns();
            buf << (function == FUNCTION_IN_SET ? " in " : " notIn ");
            if (!set_index)
                buf << "unknown size set";
            else
                buf << set_index->size() << "-element set";
            buf << ")";
            return buf.str();
        }
        case FUNCTION_IN_RANGE:
        case FUNCTION_NOT_IN_RANGE:
        {
            buf << "(";
            print_wrapped_columns();
            buf << (function == FUNCTION_NOT_IN_RANGE ? " not" : "") << " in " << range.toString();
            buf << ")";
            return buf.str();
        }
        case FUNCTION_ARGS_IN_HYPERRECTANGLE:
        {
            buf << "(";
            print_wrapped_columns();
            buf << " has args in ";
            buf << DB::toString(space_filling_curve_args_hyperrectangle);
            buf << ")";
            return buf.str();
        }
        case FUNCTION_POINT_IN_POLYGON:
        {
            const auto & ring = polygon->ring;
            buf << "pointInPolygon(";
            print_wrapped_columns();
            buf << ", ";
            buf << "[";
            for (size_t i = 0; i < ring.size(); ++i)
            {
                if (i != 0)
                    buf << ", ";
                buf << "(" << ring[i].x << ", " << ring[i].y << ")";
            }
            buf << "]";
            buf << ")";
            return buf.str();
        }
        case FUNCTION_IS_NULL:
        case FUNCTION_IS_NOT_NULL:
        {
            buf << "(";
            print_wrapped_columns();
            buf << (function == FUNCTION_IS_NULL ? " isNull" : " isNotNull");
            buf << ")";
            return buf.str();
        }
        case ALWAYS_FALSE:
            return "false";
        case ALWAYS_TRUE:
            return "true";
    }
}


bool KeyCondition::alwaysUnknownOrTrue() const
{
    return unknownOrAlwaysTrue(false);
}

bool KeyCondition::anyUnknownOrAlwaysTrue() const
{
    return unknownOrAlwaysTrue(true);
}

bool KeyCondition::unknownOrAlwaysTrue(bool unknown_any) const
{
    std::vector<UInt8> rpn_stack;

    for (const auto & element : rpn)
    {
        switch (element.function)
        {
            case RPNElement::FUNCTION_UNKNOWN:
                /// If unknown_any is true, return instantly,
                /// to avoid processing it with FUNCTION_AND, and change the outcome.
                if (unknown_any)
                    return true;
                /// Otherwise, it may be AND'ed via FUNCTION_AND
                rpn_stack.push_back(true);
                break;
            case RPNElement::ALWAYS_TRUE:
                rpn_stack.push_back(true);
                break;
            case RPNElement::FUNCTION_NOT_IN_RANGE:
            case RPNElement::FUNCTION_IN_RANGE:
            case RPNElement::FUNCTION_IN_SET:
            case RPNElement::FUNCTION_NOT_IN_SET:
            case RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE:
            case RPNElement::FUNCTION_POINT_IN_POLYGON:
            case RPNElement::FUNCTION_IS_NULL:
            case RPNElement::FUNCTION_IS_NOT_NULL:
            case RPNElement::ALWAYS_FALSE:
                rpn_stack.push_back(false);
                break;
            case RPNElement::FUNCTION_ATOM_GROUP:
            {
                /// A group can be used unless all its atoms are unknown or always true.
                bool all_atoms_unknown_or_always_true = true;
                for (const auto & atom : element.group_atoms)
                {
                    if (atom.function == RPNElement::FUNCTION_UNKNOWN && unknown_any)
                        return true;
                    if (atom.function != RPNElement::FUNCTION_UNKNOWN && atom.function != RPNElement::ALWAYS_TRUE)
                        all_atoms_unknown_or_always_true = false;
                }
                rpn_stack.push_back(all_atoms_unknown_or_always_true);
                break;
            }
            case RPNElement::FUNCTION_NOT:
                break;
            case RPNElement::FUNCTION_AND:
            {
                chassert(!rpn_stack.empty());

                auto arg1 = rpn_stack.back();
                rpn_stack.pop_back();
                auto arg2 = rpn_stack.back();
                rpn_stack.back() = arg1 & arg2;
                break;
            }
            case RPNElement::FUNCTION_OR:
            {
                chassert(!rpn_stack.empty());

                auto arg1 = rpn_stack.back();
                rpn_stack.pop_back();
                auto arg2 = rpn_stack.back();
                rpn_stack.back() = arg1 | arg2;
                break;
            }
            /// No `default:` to make the compiler warn if not all enum values are handled.
        }
    }

    if (rpn_stack.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size in KeyCondition::unknownOrAlwaysTrue");

    return rpn_stack[0];
}

bool KeyCondition::alwaysFalse() const
{
    /// 0: always_false, 1: always_true, 2: non_const
    std::vector<UInt8> rpn_stack;

    for (const auto & element : rpn)
    {
        switch (element.function)
        {
            case RPNElement::ALWAYS_TRUE:
                rpn_stack.push_back(1);
                break;
            case RPNElement::ALWAYS_FALSE:
                rpn_stack.push_back(0);
                break;
            case RPNElement::FUNCTION_NOT_IN_RANGE:
            case RPNElement::FUNCTION_IN_RANGE:
            case RPNElement::FUNCTION_IN_SET:
            case RPNElement::FUNCTION_NOT_IN_SET:
            case RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE:
            case RPNElement::FUNCTION_POINT_IN_POLYGON:
            case RPNElement::FUNCTION_IS_NULL:
            case RPNElement::FUNCTION_IS_NOT_NULL:
            case RPNElement::FUNCTION_UNKNOWN:
                rpn_stack.push_back(2);
                break;
            case RPNElement::FUNCTION_ATOM_GROUP:
            {
                /// A group is always false if one of its atoms is, and always true if all of them are.
                const auto & atoms = element.group_atoms;
                if (std::ranges::any_of(atoms, [](const auto & atom) { return atom.function == RPNElement::ALWAYS_FALSE; }))
                    rpn_stack.push_back(0);
                else if (std::ranges::all_of(atoms, [](const auto & atom) { return atom.function == RPNElement::ALWAYS_TRUE; }))
                    rpn_stack.push_back(1);
                else
                    rpn_stack.push_back(2);
                break;
            }
            case RPNElement::FUNCTION_NOT:
            {
                auto & arg = rpn_stack.back();
                if (arg == 0)
                    arg = 1;
                else if (arg == 1)
                    arg = 0;
                break;
            }
            case RPNElement::FUNCTION_AND:
            {
                chassert(!rpn_stack.empty());

                auto arg1 = rpn_stack.back();
                rpn_stack.pop_back();
                auto arg2 = rpn_stack.back();

                if (arg1 == 0 || arg2 == 0)
                    rpn_stack.back() = 0;
                else if (arg1 == 1 && arg2 == 1)
                    rpn_stack.back() = 1;
                else
                    rpn_stack.back() = 2;
                break;
            }
            case RPNElement::FUNCTION_OR:
            {
                chassert(!rpn_stack.empty());

                auto arg1 = rpn_stack.back();
                rpn_stack.pop_back();
                auto arg2 = rpn_stack.back();

                if (arg1 == 1 || arg2 == 1)
                    rpn_stack.back() = 1;
                else if (arg1 == 0 && arg2 == 0)
                    rpn_stack.back() = 0;
                else
                    rpn_stack.back() = 2;
                break;
            }
            /// No `default:` to make the compiler warn if not all enum values are handled.
        }
    }

    if (rpn_stack.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size in KeyCondition::alwaysFalse");

    return rpn_stack[0] == 0;
}

bool KeyCondition::hasMonotonicFunctionsChain() const
{
    for (const auto & element : expandAtomGroups(rpn))
        if (!element.monotonic_functions_chain.empty()
            || (element.set_index && element.set_index->hasMonotonicFunctionsChain()))
            return true;
    return false;
}

std::vector<std::pair</*start*/ size_t, /*end*/ size_t>> KeyCondition::topLevelConjunction() const
{
    struct ValueInfo
    {
        std::vector<std::pair<size_t, size_t>> conjuncts; // not necessarily sorted
        size_t start = 0;
    };

    std::vector<ValueInfo> stack;
    for (size_t i = 0; i < rpn.size(); ++i)
    {
        const RPNElement & elem = rpn[i];
        switch (elem.function)
        {
            case RPNElement::FUNCTION_IN_RANGE:
            case RPNElement::FUNCTION_NOT_IN_RANGE:
            case RPNElement::FUNCTION_IN_SET:
            case RPNElement::FUNCTION_NOT_IN_SET:
            case RPNElement::FUNCTION_IS_NULL:
            case RPNElement::FUNCTION_IS_NOT_NULL:
            case RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE:
            case RPNElement::FUNCTION_POINT_IN_POLYGON:
            case RPNElement::FUNCTION_ATOM_GROUP:
            case RPNElement::FUNCTION_UNKNOWN:
            case RPNElement::ALWAYS_FALSE:
            case RPNElement::ALWAYS_TRUE:
                stack.push_back(ValueInfo {.conjuncts = {{i, i + 1}}, .start = i});
                break;
            case RPNElement::FUNCTION_NOT:
            {
                /// E.g. `x AND y AND z` is 3 conjuncts, but
                /// `NOT (x AND y AND z)` glues them together into one.
                ///
                /// We could De-Morgan things like `NOT (x OR y)` into `(NOT x) AND (NOT y)`,
                /// but there's no need because negation is pushed down into leaves at
                /// KeyCondition construction time.
                size_t start = stack.back().start;
                stack.back().conjuncts = {{start, i + 1}};
                break;
            }
            case RPNElement::FUNCTION_AND:
            {
                /// Merge the smaller vector into the bigger one.
                /// (It would be more convenient to merge the right vector into the left one - then
                ///  it would remain sorted. But that would take O(n^2) time for expression like
                ///  `x AND (y AND (z AND (...)))`. Smaller-into-bigger has O(n log n) worst case.)
                auto & left = stack[stack.size() - 2];
                auto & right = stack[stack.size() - 1];
                if (left.conjuncts.size() < right.conjuncts.size())
                    std::swap(left.conjuncts, right.conjuncts);
                left.conjuncts.insert(left.conjuncts.end(), right.conjuncts.begin(), right.conjuncts.end());
                stack.pop_back();
                break;
            }
            case RPNElement::FUNCTION_OR:
            {
                /// Similar to NOT, merge the ranges (which must be adjacent) into one.
                auto & left = stack[stack.size() - 2];
                size_t start = left.start;
                left.conjuncts = {{start, i + 1}};
                stack.pop_back();
                break;
            }
        }
    }
    chassert(stack.size() == 1);
    return std::move(stack[0].conjuncts);
}

void KeyCondition::extractSingleColumnConditions(VectorWithMemoryTracking<std::pair<size_t, std::shared_ptr<KeyCondition>>> & out_column_conditions, std::shared_ptr<KeyCondition> * out_complex_condition) const
{
    using RPNRanges = std::vector<std::pair<size_t, size_t>>;
    RPNRanges conjuncts = topLevelConjunction();
    std::vector<RPNRanges> conjuncts_by_key_column;
    RPNRanges complex_conjuncts;
    bool all_complex = true;
    for (auto range : conjuncts)
    {
        std::optional<size_t> key_column;
        bool is_complex = false;
        for (const RPNElement & element : expandAtomGroups(std::span(rpn).subspan(range.first, range.second - range.first)))
        {
            if (element.key_columns.size() > 1)
                is_complex = true;

            if (element.key_columns.size() == 1)
            {
                if (!key_column.has_value())
                    key_column = element.key_columns[0];
                else if (*key_column != element.key_columns[0])
                    is_complex = true;
            }

            if (is_complex)
                break;
        }

        if (!key_column.has_value())
            is_complex = true;

        if (is_complex)
            complex_conjuncts.push_back(range);
        else
        {
            if (conjuncts_by_key_column.size() <= *key_column)
                conjuncts_by_key_column.resize(*key_column + 1);
            conjuncts_by_key_column.at(*key_column).push_back(range);
            all_complex = false;
        }
    }

    auto add_rpn_ranges = [](KeyCondition & target, const KeyCondition & source, const RPNRanges & ranges)
    {
        for (size_t j = 0; j < ranges.size(); ++j)
        {
            const auto & range = ranges[j];
            target.rpn.insert(target.rpn.end(), source.rpn.begin() + range.first, source.rpn.begin() + range.second);
            if (j > 0)
                target.rpn.emplace_back(RPNElement::FUNCTION_AND);
        }
    };

    if (!all_complex)
    {
        std::vector<const String *> key_column_names(num_key_columns);
        for (const auto & [name, index] : key_columns)
            key_column_names[index] = &name;

        for (size_t i = 0; i < conjuncts_by_key_column.size(); ++i)
        {
            const RPNRanges & ranges = conjuncts_by_key_column[i];
            if (ranges.empty())
                continue;

            ColumnIndices one_key_column = {{*key_column_names[i], i}};
            auto condition = std::make_shared<KeyCondition>(ThisIsPrivate(), std::move(one_key_column), num_key_columns, single_point, date_time_overflow_behavior_ignore);

            /// The split conditions keep the original key column positions, so the key order carries over.
            condition->key_order = key_order;
            add_rpn_ranges(*condition, *this, ranges);
            out_column_conditions.emplace_back(i, std::move(condition));
        }
    }

    if (out_complex_condition && !complex_conjuncts.empty())
    {
        /// Copy including key_space_filling_curves.
        auto copy = std::make_shared<KeyCondition>(*this);
        if (!all_complex)
        {
            copy->rpn.clear();
            add_rpn_ranges(*copy, *this, complex_conjuncts);
        }
    }
}

std::unordered_set<size_t> KeyCondition::getUsedColumns() const
{
    std::unordered_set<size_t> res;
    for (const RPNElement & element : expandAtomGroups(rpn))
        res.insert(element.key_columns.begin(), element.key_columns.end());
    return res;
}

size_t KeyCondition::getUsedKeyPrefixSize() const
{
    size_t res = 0;
    for (const RPNElement & element : expandAtomGroups(rpn))
        for (size_t key_column : element.key_columns)
            res = std::max(res, key_column + 1);
    return res;
}

std::vector<size_t> KeyCondition::getUsedColumnsInOrder() const
{
    auto used_columns_set = getUsedColumns();
    std::vector<size_t> res(used_columns_set.begin(), used_columns_set.end());
    std::sort(res.begin(), res.end());
    return res;
}

}
