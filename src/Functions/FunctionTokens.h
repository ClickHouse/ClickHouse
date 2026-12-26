#pragma once

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionResultSetting.h>
#include <Functions/IFunction.h>
#include <Functions/Regexps.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <limits>


namespace DB
{
namespace Setting
{
    extern const SettingsBool splitby_max_substrings_includes_remaining_string;
    extern const SettingsBool compile_regular_expressions;
    extern const SettingsUInt64 min_count_to_compile_regular_expression;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}


/** Functions that split strings into an array of strings or vice versa.
  *
  * splitByChar(sep, s[, max_substrings])
  * splitByString(sep, s[, max_substrings])
  * splitByRegexp(regexp, s[, max_substrings])
  *
  * splitByWhitespace(s[, max_substrings])      - split the string by whitespace characters
  * splitByNonAlpha(s[, max_substrings])        - split the string by whitespace and punctuation characters
  *
  * extractAll(s, regexp)     - select from the string the subsequences corresponding to the regexp.
  * - first subpattern, if regexp has subpattern;
  * - zero subpattern (the match part, otherwise);
  * - otherwise, an empty array
  *
  * alphaTokens(s[, max_substrings])            - select from the string subsequence `[a-zA-Z]+`.
  * sparseGrams(s[, min_length])                - find all substrings where border ngrams hashes are bigger than internal.
  *
  * URL functions are located separately.
  */


/// A function that takes a string, and returns an array of substrings created by some generator.
template <typename Generator>
class FunctionTokens final : public IFunction
{
private:
    using Pos = const char *;
    bool max_substrings_includes_remaining_string;
    /// Compile-count threshold for JIT-compiling regular expressions, or `size_t(-1)` to disable.
    size_t regexp_jit_min_count = std::numeric_limits<size_t>::max();

public:
    static constexpr auto name = Generator::name;
    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionTokens>(context); }

    explicit FunctionTokens<Generator>(ContextPtr context)
    {
        const Settings & settings = context->getSettingsRef();
        max_substrings_includes_remaining_string = settings[Setting::splitby_max_substrings_includes_remaining_string];
        if (settings[Setting::compile_regular_expressions])
            regexp_jit_min_count = settings[Setting::min_count_to_compile_regular_expression];
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments) const override
    {
        if constexpr (requires(const DataTypesWithConstInfo & a) { Generator::canThrowIfKnown(a); })
            return Generator::canThrowIfKnown(arguments);
        else
            return {};
    }

    [[nodiscard]] bool isVariadic() const override { return Generator::isVariadic(); }

    [[nodiscard]] size_t getNumberOfArguments() const override { return Generator::getNumberOfArguments(); }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return Generator::getArgumentsThatAreAlwaysConstant(); }

    /// `splitby_max_substrings_includes_remaining_string` applies only with the optional `max_substrings` after the string, which
    /// is no limit when it is 0.
    [[nodiscard]] bool resultSettingsDependOnConstants() const override { return true; }

    [[nodiscard]] bool resultDependsOnSettingOfConstants(
        const FunctionResultSetting & setting, const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/) const override
    {
        constexpr size_t max_substrings_position = Generator::strings_argument_position + 1;
        if (setting != FunctionResultSetting(Setting::splitby_max_substrings_includes_remaining_string))
            return true;
        if (arguments.size() <= max_substrings_position)
            return false;
        const auto & max_substrings = arguments[max_substrings_position].column;
        if (!max_substrings || !isNativeInteger(arguments[max_substrings_position].type))
            return true;
        /// A negative limit is read as one no `String` reaches.
        return static_cast<Int64>(max_substrings->getUInt(0)) > 0;
    }

    /// Per-Generator opt-in to declarative signatures: when the Generator defines a
    /// `signature` static member the framework uses it for type checking and return-type
    /// resolution; otherwise we fall back to the legacy `Generator::checkArguments` path
    /// which always returns `Array(String)`.
    [[nodiscard]] String getSignatureString() const override
    {
        if constexpr (requires { Generator::signature; })
            return Generator::signature;
        else
            return {};
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        Generator::checkArguments(*this, arguments);

        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        Generator generator{};
        /// Only generators that opt in (currently `ExtractAllImpl`) take the JIT compile-count threshold.
        if constexpr (requires { generator.init(arguments, max_substrings_includes_remaining_string, regexp_jit_min_count); })
            generator.init(arguments, max_substrings_includes_remaining_string, regexp_jit_min_count);
        else
            generator.init(arguments, max_substrings_includes_remaining_string);

        const std::function<void()> check_cancellation = makeCancellationCheck(name);
        CancellationBudget budget(check_cancellation);

        /// One unit per token plus its bytes. A regexp search can also read past the token it returns, up to the
        /// end of the value (e.g. `.*q|a` reads the whole rest of the value to rule out `.*q`), so generators that
        /// search with a regexp report those bytes too. They are capped per token, so that a long value with many
        /// short tokens runs the check at most once per 64 tokens instead of on every token.
        constexpr size_t max_read_ahead_units = CancellationBudget::units_per_check / 64;
        auto charge_token = [&](size_t token_size)
        {
            size_t units = 1 + token_size / CancellationBudget::bytes_per_unit;
            if constexpr (requires { generator.bytesAfterLastSearch(); })
                units += std::min(generator.bytesAfterLastSearch() / CancellationBudget::bytes_per_unit, max_read_ahead_units);
            budget.chargeUnits(units);
        };

        const auto & array_argument = arguments[generator.strings_argument_position];

        const ColumnString * col_str = checkAndGetColumn<ColumnString>(array_argument.column.get());
        const ColumnConst * col_str_const = checkAndGetColumnConstStringOrFixedString(array_argument.column.get());

        auto res_strings_column = ColumnString::create();
        auto res_offsets_column = ColumnArray::ColumnOffsets::create();

        ColumnString & res_strings = *res_strings_column;
        ColumnString::Chars & res_strings_chars = res_strings.getChars();
        ColumnString::Offsets & res_strings_offsets = res_strings.getOffsets();

        ColumnArray::Offsets & res_offsets = res_offsets_column->getData();

        if (col_str)
        {
            ColumnString::CharsView src_chars = col_str->getChars();
            ColumnString::OffsetsView src_offsets = col_str->getOffsets();

            res_offsets.reserve(input_rows_count);
            res_strings_offsets.reserve(input_rows_count * 5);    /// Constant 5 - at random.
            res_strings_chars.reserve(src_chars.size());

            Pos token_begin = nullptr;
            Pos token_end = nullptr;

            ColumnString::Offset current_src_offset = 0;
            ColumnArray::Offset current_dst_offset = 0;
            ColumnString::Offset current_dst_strings_offset = 0;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                Pos pos = reinterpret_cast<Pos>(&src_chars[current_src_offset]);
                current_src_offset = src_offsets[i];
                Pos end = reinterpret_cast<Pos>(&src_chars[current_src_offset]);

                generator.set(pos, end);
                size_t j = 0;
                while (generator.get(token_begin, token_end))
                {
                    chassert(token_begin >= pos && token_end >= token_begin);
                    chassert(token_end <= end);
                    size_t token_size = token_end - token_begin;

                    res_strings_chars.resize(res_strings_chars.size() + token_size);
                    memcpySmallAllowReadWriteOverflow15(&res_strings_chars[current_dst_strings_offset], token_begin, token_size);

                    current_dst_strings_offset += token_size;
                    res_strings_offsets.push_back(current_dst_strings_offset);
                    ++j;
                    charge_token(token_size);
                }

                current_dst_offset += j;
                res_offsets.push_back(current_dst_offset);
            }

            return ColumnArray::create(std::move(res_strings_column), std::move(res_offsets_column));
        }
        if (col_str_const)
        {
            String src = col_str_const->getValue<String>();

            generator.set(src.data(), src.data() + src.size());
            Pos token_begin = nullptr;
            Pos token_end = nullptr;

            while (generator.get(token_begin, token_end))
            {
                res_strings.insertData(token_begin, token_end - token_begin);
                charge_token(token_end - token_begin);
            }
            res_offsets.push_back(res_strings.size());

            return ColumnConst::create(
                ColumnArray::create(std::move(res_strings_column), std::move(res_offsets_column)), col_str_const->size());
        }
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Illegal columns {}, {} of arguments of function {}",
            array_argument.column->getName(),
            array_argument.column->getName(),
            getName());
    }
};


/// Helper functions for implementations
static inline std::optional<size_t> extractMaxSplits(
    const ColumnsWithTypeAndName & arguments, size_t max_substrings_argument_position)
{
    if (max_substrings_argument_position >= arguments.size())
        return std::nullopt;

    if (const ColumnConst * column = checkAndGetColumn<ColumnConst>(arguments[max_substrings_argument_position].column.get()))
    {
        size_t res = column->getUInt(0);
        if (res)
            return res;
    }

    return std::nullopt;
}

static inline void checkArgumentsWithSeparatorAndOptionalMaxSubstrings(
    const IFunction & func, const ColumnsWithTypeAndName & arguments)
{
    FunctionArgumentDescriptors mandatory_args{
        {"separator", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), &isConstArgumentColumn, "const String"},
        {"s", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), nullptr, "String"}
    };

    FunctionArgumentDescriptors optional_args{
        {"max_substrings", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isNativeInteger), &isConstArgumentColumn, "const Number"},
    };

    validateFunctionArguments(func, arguments, mandatory_args, optional_args);
}

static inline void checkArgumentsWithOptionalMaxSubstrings(const IFunction & func, const ColumnsWithTypeAndName & arguments)
{
    FunctionArgumentDescriptors mandatory_args{
        {"s", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), nullptr, "String"},
    };

    FunctionArgumentDescriptors optional_args{
        {"max_substrings", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isNativeInteger), &isConstArgumentColumn, "const Number"},
    };

    validateFunctionArguments(func, arguments, mandatory_args, optional_args);
}

}
