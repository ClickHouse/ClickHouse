#pragma once

#include <limits>
#include <tuple>
#include <type_traits>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnVector.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/LikeOverElements.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Common/assert_cast.h>
#include <Common/likePatternToRegexp.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool function_locate_has_mysql_compatible_argument_order;
    extern const SettingsBool allow_implicit_string_conversion_in_like;
    extern const SettingsBool compile_regular_expressions;
    extern const SettingsUInt64 min_count_to_compile_regular_expression;
    extern const SettingsBool compile_regular_expressions_to_bitstreams;
}

/** Search and replace functions in strings:
  * position(haystack, needle)     - the normal search for a substring in a string, returns the position (in bytes) of the found substring starting with 1, or 0 if no substring is found.
  * positionUTF8(haystack, needle) - the same, but the position is calculated at code points, provided that the string is encoded in UTF-8.
  * positionCaseInsensitive(haystack, needle)
  * positionCaseInsensitiveUTF8(haystack, needle)
  *
  * like(haystack, needle)        - search by the regular expression LIKE; Returns 0 or 1. Case-insensitive, but only for Latin.
  * notLike(haystack, needle)
  *
  * ilike(haystack, needle) - like 'like' but case-insensitive
  * notIlike(haystack, needle)
  *
  * match(haystack, needle)       - search by regular expression re2; Returns 0 or 1.
  *
  * countSubstrings(haystack, needle) -- count number of occurrences of needle in haystack.
  * countSubstringsCaseInsensitive(haystack, needle)
  * countSubstringsCaseInsensitiveUTF8(haystack, needle)
  *
  * hasToken()
  * hasTokenCaseInsensitive()
  *
  * JSON stuff:
  * visitParamExtractBool()
  * simpleJSONExtractBool()
  * visitParamExtractFloat()
  * simpleJSONExtractFloat()
  * visitParamExtractInt()
  * simpleJSONExtractInt()
  * visitParamExtractUInt()
  * simpleJSONExtractUInt()
  * visitParamHas()
  * simpleJSONHas()
  *
  * Applies regexp re2 and pulls:
  * - the first subpattern, if the regexp has a subpattern;
  * - the zero subpattern (the match part, otherwise);
  * - if not match - an empty string.
  * extract(haystack, needle)
  */

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

enum class ExecutionErrorPolicy : uint8_t
{
    Null,
    Throw
};

enum class HaystackNeedleOrderIsConfigurable : uint8_t
{
    No,     /// function arguments are always: (haystack, needle[, position])
    Yes     /// depending on a setting, the function arguments are (haystack, needle[, position]) or (needle, haystack[, position])
};

/// Detects whether `Impl` is a LIKE-style search implementation.
/// Uses a trait detection on `Impl::is_like` rather than a partial specialization on `MatchImpl`,
/// so this header does not need to pull in the heavy `MatchImpl` machinery.
template <typename T, typename = void>
struct ImplIsLike : std::false_type {};

template <typename T>
struct ImplIsLike<T, std::void_t<decltype(T::is_like)>> : std::bool_constant<T::is_like> {};

/// Detects whether `Impl` is a SIMILAR TO-style search implementation (same trait-detection approach).
template <typename T, typename = void>
struct ImplIsSimilarTo : std::false_type {};

template <typename T>
struct ImplIsSimilarTo<T, std::void_t<decltype(T::is_similar_to)>> : std::bool_constant<T::is_similar_to> {};

/// Both LIKE and SIMILAR TO accept an optional trailing ESCAPE character argument.
template <typename T>
struct ImplSupportsEscape : std::bool_constant<ImplIsLike<T>::value || ImplIsSimilarTo<T>::value> {};

/// Maps the results of a search over the distinct names of an `Enum` back to the rows of the column
/// (see `buildEnumHaystackDictionary`): row `i` gets the result for the name of `enum_data[i]`, and the flag of that
/// result too, if there are null maps. The stored codes are valid, they are checked when the dictionary is built.
///
/// It is a function of its own that is not inlined, and what it reads is passed by value. As a part of `executeImpl`,
/// which is large, the loop had its counter of rows in a stack slot, with a load and a store for every row, each
/// waiting for the previous one: `iLIKE` over an `Enum8` was one and a half times slower on AArch64.
template <typename EnumValue, typename Result>
NO_INLINE void expandResultsOfEnumHaystack(
    const EnumValue * enum_data,
    size_t rows,
    const UInt32 * value_to_index,
    Int64 min_value,
    const Result * distinct_res,
    Result * res,
    const UInt8 * distinct_null_map,
    UInt8 * null_map)
{
    if (null_map)
    {
        for (size_t i = 0; i < rows; ++i)
        {
            const UInt32 idx = value_to_index[static_cast<size_t>(static_cast<Int64>(enum_data[i]) - min_value)];
            res[i] = distinct_res[idx];
            null_map[i] = distinct_null_map[idx];
        }
    }
    else
    {
        for (size_t i = 0; i < rows; ++i)
            res[i] = distinct_res[value_to_index[static_cast<size_t>(static_cast<Int64>(enum_data[i]) - min_value)]];
    }
}

/// Returns the number of the first row whose stored code of an `Enum` has no name: the code is outside of
/// `value_to_index` or its slot holds `undefined_index` (see `buildEnumHaystackDictionary`; its last slot must
/// hold `undefined_index`). Returns `rows` if every code has a name.
///
/// It is a function of its own that is not inlined, and what it reads is passed by value, for the same reason as
/// `expandResultsOfEnumHaystack`. As a part of `executeImpl`, next to the call that reports the code, the loop had
/// the pointer to the codes and the number of rows in stack slots, with two loads for every row: `NOT LIKE` over
/// an `Enum8` was 15% slower on x86-64.
template <typename EnumValue>
NO_INLINE size_t findEnumCodeWithoutName(
    const EnumValue * enum_data,
    size_t rows,
    const UInt32 * value_to_index,
    size_t value_to_index_size,
    Int64 min_value,
    UInt32 undefined_index)
{
    const size_t last_slot = value_to_index_size - 1;
    const auto index_of = [&](EnumValue value)
    {
        /// A code below `min_value` wraps around to a value above `last_slot`.
        const size_t shifted = static_cast<size_t>(static_cast<Int64>(value) - min_value);
        return value_to_index[std::min(shifted, last_slot)];
    };

    /// The indices of the names are below 65536, so the bitwise OR of all of them is
    /// `undefined_index` only if one of them is. This loop has no branches.
    UInt32 all_indices = 0;
    for (size_t i = 0; i < rows; ++i)
        all_indices |= index_of(enum_data[i]);

    if (all_indices == undefined_index)
    {
        for (size_t i = 0; i < rows; ++i)
        {
            if (index_of(enum_data[i]) == undefined_index)
                return i;
        }
    }
    return rows;
}

template <typename Impl,
         ExecutionErrorPolicy execution_error_policy = ExecutionErrorPolicy::Throw,
         HaystackNeedleOrderIsConfigurable haystack_needle_order_is_configurable = HaystackNeedleOrderIsConfigurable::No>
class FunctionsStringSearch final : public IFunction
{
private:
    enum class ArgumentOrder : uint8_t
    {
        HaystackNeedle,
        NeedleHaystack
    };

    ArgumentOrder argument_order = ArgumentOrder::HaystackNeedle;
    bool allow_implicit_string_conversion = false;

    /// Compile-count threshold for JIT-compiling regular expressions, or `size_t(-1)` to disable.
    size_t regexp_jit_min_count = std::numeric_limits<size_t>::max();
    /// Whether `match` may use the bit stream matcher, see `getRegexpBitstreamMatcher`.
    bool regexp_jit_bitstream = false;

    /// The signature of `LIKE` accepts `Any` regardless of the setting. Enforce strict mode during type analysis.
    void checkHaystackType(const DataTypePtr & type) const
    {
        if constexpr (ImplIsLike<Impl>::value)
        {
            if (!allow_implicit_string_conversion && !isStringOrFixedString(type) && !isEnum(type))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of first argument of function {} with allow_implicit_string_conversion_in_like = 0. "
                    "Expected String, FixedString or Enum", type->getName(), getName());
        }
    }

    /// Not inlined, to keep this case out of the code of the search.
    NO_INLINE ColumnPtr executeOverElements(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        /// A value can have no elements. The other arguments are then checked as for a column of strings without rows.
        ColumnsWithTypeAndName no_strings = arguments;
        no_strings[0] = {ColumnString::create(), make_intrusive<DataTypeString>(), ""};
        for (size_t i = 1; i < no_strings.size(); ++i)
            no_strings[i].column = arguments[i].column->cloneResized(0);
        std::ignore = executeImpl(no_strings, result_type, 0);

        return executeLikeOverElements(std::make_shared<FunctionsStringSearch>(*this), Impl::negate, arguments, input_rows_count);
    }

public:
    static constexpr auto name = Impl::name;

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionsStringSearch>(context); }

    explicit FunctionsStringSearch(ContextPtr context)
    {
        if constexpr (haystack_needle_order_is_configurable == HaystackNeedleOrderIsConfigurable::Yes)
        {
            if (context->getSettingsRef()[Setting::function_locate_has_mysql_compatible_argument_order])
                argument_order = ArgumentOrder::NeedleHaystack;
        }
        if constexpr (ImplIsLike<Impl>::value)
            allow_implicit_string_conversion = context && context->getSettingsRef()[Setting::allow_implicit_string_conversion_in_like];

        /// When JIT compilation of simple regular expressions is enabled, the impl receives the
        /// compile-count threshold; otherwise it gets a sentinel that disables the JIT path.
        if (context && context->getSettingsRef()[Setting::compile_regular_expressions])
        {
            regexp_jit_min_count = context->getSettingsRef()[Setting::min_count_to_compile_regular_expression];
            regexp_jit_bitstream = context->getSettingsRef()[Setting::compile_regular_expressions_to_bitstreams];
        }
    }

    /// The implicit one is deprecated, because `IFunction` declares a destructor.
    FunctionsStringSearch(const FunctionsStringSearch & other)
        : IFunction()
        , argument_order(other.argument_order)
        , allow_implicit_string_conversion(other.allow_implicit_string_conversion)
        , regexp_jit_min_count(other.regexp_jit_min_count)
        , regexp_jit_bitstream(other.regexp_jit_bitstream)
    {
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return Impl::supports_start_pos || ImplSupportsEscape<Impl>::value; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] bool isBooleanValued() const override
    {
        if constexpr (requires { Impl::is_boolean_valued; })
            return Impl::is_boolean_valued;
        return false;
    }

    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments) const override
    {
        if constexpr (requires(const DataTypesWithConstInfo & a) { Impl::canThrowIfKnown(a); })
            return Impl::canThrowIfKnown(arguments);
        return {};
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        if (Impl::supports_start_pos || ImplSupportsEscape<Impl>::value)
            return 0;
        return 2;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return Impl::use_default_implementation_for_constants; }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override
    {
        return Impl::getArgumentsThatAreAlwaysConstant();
    }

    [[nodiscard]] String getSignatureString() const override
    {
        const String elem = DataTypeNumber<typename Impl::ResultType>{}.getName();
        const String ret = (execution_error_policy == ExecutionErrorPolicy::Null)
            ? ("Nullable(" + elem + ")")
            : elem;
        const String haystack_types = ImplIsLike<Impl>::value ? "Any" : "StringOrFixedString | Enum";
        const String haystack = (argument_order == ArgumentOrder::HaystackNeedle)
            ? haystack_types + ", String"
            : "String, " + haystack_types;
        if constexpr (ImplSupportsEscape<Impl>::value)
            /// The optional 3rd argument for LIKE / SIMILAR TO is the ESCAPE character. `executeImpl`
            /// requires it to be a `ColumnConst`, so it is a constant option.
            return "(" + haystack + ", [const String]) -> " + ret;
        else if constexpr (Impl::supports_start_pos)
            return "(" + haystack + ", [UInt]) -> " + ret;
        else
            return "(" + haystack + ") -> " + ret;
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        auto result_type = IFunction::getReturnTypeImpl(arguments);
        checkHaystackType(arguments[0]);
        return result_type;
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        auto result_type = IFunction::getReturnTypeImpl(arguments);
        checkHaystackType(arguments[0].type);
        return result_type;
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeNumber<typename Impl::ResultType>>();
    }

    /// A value in `value_to_index` (see `buildEnumHaystackDictionary`) that marks a slot which does
    /// not correspond to any declared enum value - either a hole inside `[min_value, max_value]`, or
    /// (conceptually) a value outside that range. Undefined enum codes can still reach the column
    /// through binary deserialization (`SerializationEnum` inherits its binary format from
    /// `SerializationNumber`, which stores the raw code without validation), so such codes must be
    /// detected and rejected, exactly as the `castColumn(..., String)` path does via `getNameForValue`.
    static constexpr UInt32 enum_undefined_index = std::numeric_limits<UInt32>::max();

    /// Builds a deduplicated haystack for an `Enum` column, as requested in issue #73114:
    /// a `String` column holding the distinct enum names (in numeric-value order) and a plain
    /// array `value_to_index`, indexed by `enum_value - min_value`, that maps each enum value to
    /// the row of its name in the deduplicated column. `min_value` receives the smallest enum value.
    /// Slots for undefined codes are filled with `enum_undefined_index` so the caller can reject them.
    /// One more slot after the slot of `max_value` is also `enum_undefined_index`: indexing with
    /// `min(enum_value - min_value, value_to_index.size() - 1)` maps the codes outside the range to it.
    /// A plain array is used instead of a hash map because `Enum` values are at most `Int16`.
    template <typename EnumType>
    static ColumnPtr buildEnumHaystackDictionary(
        const EnumType & enum_type, PaddedPODArray<UInt32> & value_to_index, Int64 & min_value)
    {
        const auto & values = enum_type.getValues();

        /// `values` is sorted by numeric value, so the first and last elements give the min and max.
        min_value = static_cast<Int64>(values.front().second);
        const Int64 max_value = static_cast<Int64>(values.back().second);

        value_to_index.resize_fill(static_cast<size_t>(max_value - min_value) + 2, enum_undefined_index);

        auto distinct_names = ColumnString::create();
        distinct_names->reserve(values.size());
        for (UInt32 i = 0; i < values.size(); ++i)
        {
            const auto & enum_name = values[i].first;
            distinct_names->insertData(enum_name.data(), enum_name.size());
            value_to_index[static_cast<size_t>(static_cast<Int64>(values[i].second) - min_value)] = i;
        }
        return distinct_names;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if constexpr (ImplIsLike<Impl>::value)
        {
            if (isLikeMatchedByElements(*arguments[0].type))
                return executeOverElements(arguments, result_type, input_rows_count);
        }

        auto & haystack_argument = (argument_order == ArgumentOrder::HaystackNeedle) ? arguments[0] : arguments[1];
        ColumnPtr column_haystack = haystack_argument.column;
        const ColumnPtr & column_needle = (argument_order == ArgumentOrder::HaystackNeedle) ? arguments[1].column : arguments[0].column;

        ColumnPtr column_start_pos = nullptr;
        /// For the implementations that accept an ESCAPE character, the third argument is that character,
        /// not a start position - it is consumed by the needle rewrite below.
        if constexpr (!ImplSupportsEscape<Impl>::value)
        {
            if (arguments.size() >= 3)
                column_start_pos = clampUnsignedIntegerColumnToUInt64(arguments[2].column);
        }

        /// Optimization for `Enum` haystacks (https://github.com/ClickHouse/ClickHouse/issues/73114):
        /// when the needle and the start position are the same for every row, run the search only over
        /// the distinct enum names and map the results back per row through a plain array indexed by the
        /// enum value, instead of materializing and searching the whole column row by row.
        /// This block sits at the top of the function, where the non-optimized path calls
        /// `castColumn(..., String)`, so that undefined stored enum codes are reported eagerly, before
        /// any needle validation (ESCAPE arguments, token separators, ...) - preserving the exception
        /// ordering of the non-optimized path when a query has several errors at once.
        const size_t origin_input_rows_count = input_rows_count;
        bool enum_needs_transform = false;
        Int64 enum_min_value = 0;
        PaddedPODArray<UInt32> enum_value_to_index;
        ColumnPtr enum_source_column;

        const WhichDataType haystack_type(haystack_argument.type);
        if (haystack_type.isEnum())
        {
            /// The ESCAPE rewrite below preserves the constness of the needle,
            /// so the decision can be made on the original needle column.
            const bool needle_is_const = isColumnConst(*column_needle);
            const bool start_pos_is_const = !column_start_pos || isColumnConst(*column_start_pos);

            if (needle_is_const && start_pos_is_const && !isColumnConst(*column_haystack))
            {
                const auto try_transform = [&](const auto & enum_type, const auto & enum_data)
                {
                    const auto & values = enum_type.getValues();

                    /// `values` is sorted by numeric value, so the first and last elements give the min and max.
                    const Int64 min_value = static_cast<Int64>(values.front().second);
                    const Int64 max_value = static_cast<Int64>(values.back().second);
                    /// `buildEnumHaystackDictionary` fills a dense `value_to_index` array of this many slots plus one.
                    const size_t span = static_cast<size_t>(max_value - min_value) + 1;
                    const size_t num_names = values.size();
                    const size_t num_rows = column_haystack->size();

                    /// The fast path searches `num_names` distinct names instead of `num_rows` rows, but it first
                    /// pays an `O(span)` dense-array fill (`span == max_value - min_value + 1`), which can dwarf
                    /// `num_names` for a sparse wide `Enum16` such as `Enum16('a' = -30000, 'b' = 30000)` (span
                    /// 60001, 2 names). Take the fast path only when it actually saves work: there must be more
                    /// rows than distinct names (otherwise fewer searches are not fewer), and the dense-array
                    /// setup must not exceed the per-row work the `castColumn` path would do anyway
                    /// (`span <= num_rows`). This keeps a small block over a wide sparse enum on the unchanged
                    /// `castColumn` path instead of clearing a huge array to search a handful of rows. The
                    /// decision is per-block, so a wide enum still takes the fast path once a block is large
                    /// enough for the amortized search savings to cover the fill.
                    if (num_rows <= num_names || span > num_rows)
                        return;

                    ColumnPtr distinct_names = buildEnumHaystackDictionary(enum_type, enum_value_to_index, enum_min_value);

                    /// Validate the stored codes eagerly, exactly where `castColumn(..., String)` would
                    /// have validated them (undefined codes can arrive through binary deserialization,
                    /// see `enum_undefined_index`).
                    const size_t first_without_name = findEnumCodeWithoutName(
                        enum_data.data(), enum_data.size(), enum_value_to_index.data(), enum_value_to_index.size(),
                        enum_min_value, enum_undefined_index);
                    if (first_without_name != enum_data.size())
                    {
                        /// Throws `UNKNOWN_ELEMENT_OF_ENUM`, matching the `castColumn` behavior.
                        (void)enum_type.getNameForValue(enum_data[first_without_name]);
                    }

                    enum_source_column = column_haystack;
                    column_haystack = std::move(distinct_names);
                    input_rows_count = column_haystack->size();
                    enum_needs_transform = true;
                };

                if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(haystack_argument.type.get()))
                {
                    if (const auto * col_enum8 = checkAndGetColumn<ColumnVector<Int8>>(column_haystack.get()))
                        try_transform(*enum8, col_enum8->getData());
                }
                else if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(haystack_argument.type.get()))
                {
                    if (const auto * col_enum16 = checkAndGetColumn<ColumnVector<Int16>>(column_haystack.get()))
                        try_transform(*enum16, col_enum16->getData());
                }
            }
        }

        if (!enum_needs_transform && !haystack_type.isStringOrFixedString())
            column_haystack = castColumn(haystack_argument, make_intrusive<DataTypeString>());

        ColumnPtr column_needle_rewritten;

        if constexpr (ImplSupportsEscape<Impl>::value)
        {
            /// Rewrite the needle from its custom escape character to the standard backslash escape,
            /// so the downstream translator (LIKE or SIMILAR TO) only ever sees the standard escape.
            const auto rewrite_needle = [](std::string_view needle, char escape_char) -> String
            {
                if constexpr (ImplIsSimilarTo<Impl>::value)
                    return similarToPatternWithCustomEscapeToSimilarToPattern(needle, escape_char);
                else
                    return likePatternWithCustomEscapeToLikePattern(needle, escape_char);
            };

            /// Is there an ESCAPE argument? Rewrite the needle with escape character into one without escape character.
            if (arguments.size() >= 3)
            {
                /// Extract escape character
                const auto * col_escape = typeid_cast<const ColumnConst *>(arguments[2].column.get());
                if (!col_escape)
                    throw Exception(
                        ErrorCodes::ILLEGAL_COLUMN,
                        "The ESCAPE argument of function {} must be constant",
                        getName());
                const String escape_str = col_escape->getValue<String>();
                if (escape_str.size() != 1 || static_cast<unsigned char>(escape_str[0]) > 0x7F)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The ESCAPE argument of function {} must be a single ASCII character, got '{}'",
                        getName(), escape_str);
                char escape_char = escape_str[0];

                /// Rewrite the needle from custom escape to standard backslash escape
                if (const auto * col_needle_const = typeid_cast<const ColumnConst *>(column_needle.get()))
                {
                    String rewritten_needle = rewrite_needle(col_needle_const->getValue<String>(), escape_char);
                    auto rewritten_needle_col = ColumnString::create();
                    rewritten_needle_col->insertData(rewritten_needle.data(), rewritten_needle.size());
                    column_needle_rewritten = ColumnConst::create(std::move(rewritten_needle_col), col_needle_const->size());
                }
                else if (const auto * col_needle_nonconst = typeid_cast<const ColumnString *>(column_needle.get()))
                {
                    auto rewritten_needle_col = ColumnString::create();
                    for (size_t i = 0; i < col_needle_nonconst->size(); ++i)
                    {
                        auto needle = col_needle_nonconst->getDataAt(i);
                        String rewritten = rewrite_needle({needle.data(), needle.size()}, escape_char);
                        rewritten_needle_col->insertData(rewritten.data(), rewritten.size());
                    }
                    column_needle_rewritten = std::move(rewritten_needle_col);
                }
            }
        }

        const ColumnPtr & effective_needle = column_needle_rewritten ? column_needle_rewritten : column_needle;

        const ColumnConst * col_haystack_const = typeid_cast<const ColumnConst *>(&*column_haystack);
        const ColumnConst * col_needle_const = typeid_cast<const ColumnConst *>(&*effective_needle);

        using ResultType = typename Impl::ResultType;
        auto col_res = ColumnVector<ResultType>::create();
        auto & vec_res = col_res->getData();

        const auto create_null_map = [&]() -> ColumnUInt8::MutablePtr
        {
            if constexpr (execution_error_policy == ExecutionErrorPolicy::Null)
                return ColumnUInt8::create(vec_res.size());

            return {};
        };

        /// The default implementation for constants needs all arguments constant, so a column start_pos still reaches here.
        if constexpr (!Impl::use_default_implementation_for_constants || Impl::supports_start_pos)
        {
            if (col_haystack_const && col_needle_const)
            {
                auto column_start_position_arg = column_start_pos;
                bool is_col_start_pos_const = false;
                if (column_start_pos)
                {
                    if (const ColumnConst * const_column_start_pos = typeid_cast<const ColumnConst *>(&*column_start_pos))
                    {
                        is_col_start_pos_const = true;
                        column_start_position_arg = const_column_start_pos->getDataColumnPtr();
                    }
                }
                else
                    is_col_start_pos_const = true;

                vec_res.resize(is_col_start_pos_const ? 1 : column_start_pos->size());
                const auto null_map = create_null_map();

                Impl::constantConstant(
                    col_haystack_const->getValue<String>(),
                    col_needle_const->getValue<String>(),
                    column_start_position_arg,
                    vec_res,
                    null_map.get());

                if (is_col_start_pos_const)
                    return result_type->createColumnConst(col_haystack_const->size(), toField(vec_res[0]));
                return col_res;
            }
        }

        vec_res.resize(column_haystack->size());
        auto null_map = create_null_map();

        const ColumnString * col_haystack_vector = checkAndGetColumn<ColumnString>(&*column_haystack);
        const ColumnFixedString * col_haystack_vector_fixed = checkAndGetColumn<ColumnFixedString>(&*column_haystack);
        const ColumnString * col_needle_vector = checkAndGetColumn<ColumnString>(&*effective_needle);

        if (col_haystack_vector && col_needle_vector)
            Impl::vectorVector(
                col_haystack_vector->getChars(),
                col_haystack_vector->getOffsets(),
                col_needle_vector->getChars(),
                col_needle_vector->getOffsets(),
                column_start_pos,
                vec_res,
                null_map.get(),
                input_rows_count);
        else if (col_haystack_vector && col_needle_const)
        {
            const String needle = col_needle_const->getValue<String>();
            const auto & haystack_chars = col_haystack_vector->getChars();
            const auto & haystack_offsets = col_haystack_vector->getOffsets();
            /// Only impls that opt in (currently `MatchImpl`) take the JIT compile-count threshold;
            /// all others keep their original signature.
            if constexpr (requires { Impl::vectorConstant(haystack_chars, haystack_offsets, needle, column_start_pos, vec_res, null_map.get(), input_rows_count, regexp_jit_min_count, regexp_jit_bitstream); })
                Impl::vectorConstant(
                    haystack_chars, haystack_offsets, needle, column_start_pos,
                    vec_res, null_map.get(), input_rows_count, regexp_jit_min_count, regexp_jit_bitstream);
            else if constexpr (requires { Impl::vectorConstant(haystack_chars, haystack_offsets, needle, column_start_pos, vec_res, null_map.get(), input_rows_count, regexp_jit_min_count); })
                Impl::vectorConstant(
                    haystack_chars, haystack_offsets, needle, column_start_pos,
                    vec_res, null_map.get(), input_rows_count, regexp_jit_min_count);
            else
                Impl::vectorConstant(
                    haystack_chars, haystack_offsets, needle, column_start_pos,
                    vec_res, null_map.get(), input_rows_count);
        }
        else if (col_haystack_vector_fixed && col_needle_vector)
            Impl::vectorFixedVector(
                col_haystack_vector_fixed->getChars(),
                col_haystack_vector_fixed->getN(),
                col_needle_vector->getChars(),
                col_needle_vector->getOffsets(),
                column_start_pos,
                vec_res,
                null_map.get(),
                input_rows_count);
        else if (col_haystack_vector_fixed && col_needle_const)
            Impl::vectorFixedConstant(
                col_haystack_vector_fixed->getChars(),
                col_haystack_vector_fixed->getN(),
                col_needle_const->getValue<String>(),
                vec_res,
                null_map.get(),
                input_rows_count);
        else if (col_haystack_const && col_needle_vector)
            Impl::constantVector(
                col_haystack_const->getValue<String>(),
                col_needle_vector->getChars(),
                col_needle_vector->getOffsets(),
                column_start_pos,
                vec_res,
                null_map.get(),
                input_rows_count);
        else
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Illegal columns {} and {} of arguments of function {}",
                arguments[0].column->getName(),
                arguments[1].column->getName(),
                getName());

        /// Map the per-distinct-name results back to the original rows of the `Enum` column.
        if (enum_needs_transform)
        {
            auto final_res = ColumnVector<ResultType>::create();
            auto & final_vec_res = final_res->getData();
            final_vec_res.resize(origin_input_rows_count);

            ColumnUInt8::MutablePtr final_null_map;
            if constexpr (execution_error_policy == ExecutionErrorPolicy::Null)
                final_null_map = ColumnUInt8::create(origin_input_rows_count);

            /// All stored codes were validated eagerly when the dictionary was built,
            /// so plain indexing is safe here.
            const auto expand = [&](auto enum_data)
            {
                const UInt8 * distinct_null_map_data = nullptr;
                UInt8 * final_null_map_data = nullptr;
                if constexpr (execution_error_policy == ExecutionErrorPolicy::Null)
                {
                    distinct_null_map_data = null_map->getData().data();
                    final_null_map_data = final_null_map->getData().data();
                }

                expandResultsOfEnumHaystack(
                    enum_data.data(), origin_input_rows_count, enum_value_to_index.data(), enum_min_value,
                    vec_res.data(), final_vec_res.data(), distinct_null_map_data, final_null_map_data);
            };

            if (const auto * col_enum8 = typeid_cast<const ColumnVector<Int8> *>(enum_source_column.get()))
                expand(col_enum8->getData());
            else
                expand(assert_cast<const ColumnVector<Int16> &>(*enum_source_column).getData());

            col_res = std::move(final_res);
            if constexpr (execution_error_policy == ExecutionErrorPolicy::Null)
                null_map = std::move(final_null_map);
        }

        if constexpr (execution_error_policy == ExecutionErrorPolicy::Null)
            return ColumnNullable::create(std::move(col_res), std::move(null_map));

        return col_res;
    }
};

}
