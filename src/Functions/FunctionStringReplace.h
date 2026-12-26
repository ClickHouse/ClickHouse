#pragma once

#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnConst.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/CancellationBudget.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/ReplaceRegexpModeController.h>
#include <Interpreters/Context.h>

#include <functional>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace Setting
{
    extern const SettingsBool compile_regular_expressions;
    extern const SettingsUInt64 min_count_to_compile_regular_expression;
}

template <typename Impl, typename Name>
class FunctionStringReplace final : public IFunction
{
public:
    static constexpr auto name = Name::name;

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionStringReplace>(context); }

    explicit FunctionStringReplace(ContextPtr context)
    {
        if (context && context->getSettingsRef()[Setting::compile_regular_expressions])
            regexp_jit_min_count = context->getSettingsRef()[Setting::min_count_to_compile_regular_expression];
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(StringOrFixedString, String, String) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        std::function<void()> check_cancellation = makeCancellationCheck(name);

        /// Before materialization: expanding a constant into a full column is itself unbounded.
        if (check_cancellation)
            check_cancellation();

        const ColumnPtr column_needle = arguments[1].column;
        const ColumnPtr column_replacement = arguments[2].column;

        ColumnPtr column_haystack = arguments[0].column;
        column_haystack = column_haystack->convertToFullColumnIfConst();

        /// Rows keep all `n` bytes, zero padding included, as in `vectorFixedConstantConstant`.
        if (const auto * col_haystack_fixed_full = checkAndGetColumn<ColumnFixedString>(column_haystack.get());
            col_haystack_fixed_full && !(isColumnConst(*column_needle) && isColumnConst(*column_replacement)))
        {
            chassert(col_haystack_fixed_full->size() == input_rows_count);
            const size_t n = col_haystack_fixed_full->getN();
            auto col_haystack_string = ColumnString::create();
            col_haystack_string->getChars().assign(col_haystack_fixed_full->getChars().begin(), col_haystack_fixed_full->getChars().end());
            auto & offsets = col_haystack_string->getOffsets();
            offsets.resize(input_rows_count);
            for (size_t i = 0; i < input_rows_count; ++i)
                offsets[i] = (i + 1) * n;
            column_haystack = std::move(col_haystack_string);
        }

        /// After materialization, so that a deadline crossed by the expansion above is observed too.
        if (check_cancellation)
            check_cancellation();

        const ColumnString * col_haystack = checkAndGetColumn<ColumnString>(column_haystack.get());
        const ColumnFixedString * col_haystack_fixed = checkAndGetColumn<ColumnFixedString>(column_haystack.get());

        const ColumnString * col_needle_vector = checkAndGetColumn<ColumnString>(column_needle.get());
        const ColumnConst * col_needle_const = checkAndGetColumn<ColumnConst>(column_needle.get());

        const ColumnString * col_replacement_vector = checkAndGetColumn<ColumnString>(column_replacement.get());
        const ColumnConst * col_replacement_const = checkAndGetColumn<ColumnConst>(column_replacement.get());

        auto col_res = ColumnString::create();

        if (col_haystack && col_needle_const && col_replacement_const)
        {
            const String needle = col_needle_const->getValue<String>();
            const String replacement = col_replacement_const->getValue<String>();
            auto & res_chars = col_res->getChars();
            auto & res_offsets = col_res->getOffsets();
            /// Only impls that opt in (currently `ReplaceRegexpImpl`) take the JIT compile-count threshold
            /// and the mode hint.
            if constexpr (has_mode_hint)
                Impl::vectorConstantConstant(
                    col_haystack->getChars(), col_haystack->getOffsets(), needle, replacement,
                    res_chars, res_offsets, input_rows_count, regexp_jit_min_count, &regexp_mode_hint, check_cancellation);
            else
                Impl::vectorConstantConstant(
                    col_haystack->getChars(), col_haystack->getOffsets(), needle, replacement,
                    res_chars, res_offsets, input_rows_count, check_cancellation);
        }
        else if (col_haystack && col_needle_vector && col_replacement_const)
        {
            Impl::vectorVectorConstant(
                col_haystack->getChars(),
                col_haystack->getOffsets(),
                col_needle_vector->getChars(),
                col_needle_vector->getOffsets(),
                col_replacement_const->getValue<String>(),
                col_res->getChars(),
                col_res->getOffsets(),
                input_rows_count,
                check_cancellation);
        }
        else if (col_haystack && col_needle_const && col_replacement_vector)
        {
            Impl::vectorConstantVector(
                col_haystack->getChars(),
                col_haystack->getOffsets(),
                col_needle_const->getValue<String>(),
                col_replacement_vector->getChars(),
                col_replacement_vector->getOffsets(),
                col_res->getChars(),
                col_res->getOffsets(),
                input_rows_count,
                check_cancellation);
        }
        else if (col_haystack && col_needle_vector && col_replacement_vector)
        {
            Impl::vectorVectorVector(
                col_haystack->getChars(),
                col_haystack->getOffsets(),
                col_needle_vector->getChars(),
                col_needle_vector->getOffsets(),
                col_replacement_vector->getChars(),
                col_replacement_vector->getOffsets(),
                col_res->getChars(),
                col_res->getOffsets(),
                input_rows_count,
                check_cancellation);
        }
        else if (col_haystack_fixed && col_needle_const && col_replacement_const)
        {
            const String needle = col_needle_const->getValue<String>();
            const String replacement = col_replacement_const->getValue<String>();
            const auto & chars = col_haystack_fixed->getChars();
            const size_t n = col_haystack_fixed->getN();
            if constexpr (has_mode_hint)
                Impl::vectorFixedConstantConstant(
                    chars, n, needle, replacement, col_res->getChars(), col_res->getOffsets(), input_rows_count,
                    &regexp_mode_hint, check_cancellation);
            else
                Impl::vectorFixedConstantConstant(
                    chars, n, needle, replacement, col_res->getChars(), col_res->getOffsets(), input_rows_count,
                    check_cancellation);
        }
        else
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}", arguments[0].column->getName(), getName());

        /// One check on the single exit path, covering every fast path that copies the column in one bulk
        /// operation and returns without reaching a throttled loop, including any added later.
        if (check_cancellation)
            check_cancellation();

        return col_res;
    }

private:
    /// Compile-count threshold for JIT-compiling regular expressions, or `size_t(-1)` to disable.
    size_t regexp_jit_min_count = std::numeric_limits<size_t>::max();
    static constexpr bool has_mode_hint = requires { typename Impl::ModeHint; };
    /// Carries the per-block decisions of `ReplaceRegexpImpl` over to the next block.
    mutable ReplaceRegexpModeController::Hint regexp_mode_hint;
};

}
