#pragma once

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/QueryTimeLimitBreakException.h>
#include <fmt/format.h>
#include <Common/Base58.h>
#include <Common/CurrentThread.h>

#include <functional>


namespace DB
{

namespace Setting
{
extern const SettingsUInt64 function_base58_max_input_size;
}

namespace ErrorCodes
{
extern const int ILLEGAL_COLUMN;
extern const int INCORRECT_DATA;
extern const int TOO_LARGE_STRING_SIZE;
}

template <typename Traits, typename Name>
struct BaseXXEncode
{
    static constexpr auto name = Name::name;
    /// Traits that convert a whole column in one call, which is dispatched once instead of per row.
    static constexpr bool has_rows_kernel = requires { &Traits::performRows; };
    static constexpr bool has_size_optimization = false;
    static constexpr bool can_be_executed_on_default_arguments = true;
    /// Compile-time default input-size limit (0 means "no limit"). Only base58 sets a non-zero value;
    /// the actual limit is configurable at runtime, see FunctionBaseXXConversion.
    static constexpr size_t default_max_input_size = Traits::max_input_size;

    template <bool /* with_size_optimization */>
    static void processString(const ColumnString & src_column, ColumnString::MutablePtr & dst_column, size_t input_rows_count, size_t, size_t max_input_size, const std::function<void()> & check_cancellation, size_t & work_since_check)
    {
        ColumnString::OffsetsView src_offsets = src_column.getOffsets();

        /// Validate the input sizes before allocating the result buffer. getBufferSize() reserves roughly
        /// twice the whole input, so an oversized block must be rejected with TOO_LARGE_STRING_SIZE before
        /// the large allocation, otherwise a limit violation could surface as MEMORY_LIMIT_EXCEEDED instead.
        if constexpr (Traits::max_input_size != 0)
            if (max_input_size != 0)
            {
                size_t prev_src_offset = 0;
                for (size_t row = 0; row < input_rows_count; ++row)
                {
                    size_t src_length = src_offsets[row] - prev_src_offset;
                    if (src_length > max_input_size)
                        throw Exception(
                            ErrorCodes::TOO_LARGE_STRING_SIZE,
                            "Too large input for function {}: {} bytes, maximum is {} bytes",
                            name, src_length, max_input_size);
                    prev_src_offset = src_offsets[row];
                }
            }

        auto & dst_data = dst_column->getChars();
        auto & dst_offsets = dst_column->getOffsets();
        size_t const max_result_size = Traits::getBufferSize(src_column);

        dst_data.resize(max_result_size);
        dst_offsets.resize(input_rows_count);

        if constexpr (has_rows_kernel)
        {
            Traits::performRows(src_column.getChars().data(), src_offsets.data(), 0, input_rows_count, dst_data.data(), dst_offsets.data());
            dst_data.resize(input_rows_count ? dst_offsets[input_rows_count - 1] : 0);
            return;
        }

        const auto * src = reinterpret_cast<const char *>(src_column.getChars().data());
        auto * dst = dst_data.data();

        size_t prev_src_offset = 0;
        size_t current_dst_offset = 0;

        for (size_t row = 0; row < input_rows_count; ++row)
        {
            size_t current_src_offset = src_offsets[row];
            size_t src_length = current_src_offset - prev_src_offset;
            size_t encoded_size = Traits::perform({&src[prev_src_offset], src_length}, &dst[current_dst_offset], check_cancellation, work_since_check);
            prev_src_offset = current_src_offset;
            current_dst_offset += encoded_size;
            dst_offsets[row] = current_dst_offset;
        }

        dst_data.resize(current_dst_offset);
    }

    template <bool /* with_size_optimization */>
    static void processFixedString(const ColumnFixedString & src_column, ColumnString::MutablePtr & dst_column, size_t input_rows_count, size_t, size_t max_input_size, const std::function<void()> & check_cancellation, size_t & work_since_check)
    {
        size_t const N = src_column.getN();

        /// Validate the input size before allocating the result buffer (see processString above).
        if constexpr (Traits::max_input_size != 0)
            if (max_input_size != 0 && N > max_input_size)
                throw Exception(
                    ErrorCodes::TOO_LARGE_STRING_SIZE,
                    "Too large input for function {}: {} bytes, maximum is {} bytes",
                    name, N, max_input_size);

        auto & dst_data = dst_column->getChars();
        auto & dst_offsets = dst_column->getOffsets();
        size_t const max_result_size = Traits::getBufferSize(src_column);

        dst_data.resize(max_result_size);
        dst_offsets.resize(input_rows_count);

        if constexpr (has_rows_kernel)
        {
            Traits::performRows(src_column.getChars().data(), nullptr, N, input_rows_count, dst_data.data(), dst_offsets.data());
            dst_data.resize(input_rows_count ? dst_offsets[input_rows_count - 1] : 0);
            return;
        }

        const auto * src = reinterpret_cast<const char *>(src_column.getChars().data());
        auto * dst = dst_data.data();

        size_t current_dst_offset = 0;

        for (size_t row = 0; row < input_rows_count; ++row)
        {
            size_t encoded_size = Traits::perform({&src[row * N], N}, &dst[current_dst_offset], check_cancellation, work_since_check);
            current_dst_offset += encoded_size;
            dst_offsets[row] = current_dst_offset;
        }

        dst_data.resize(current_dst_offset);
    }
};

enum class BaseXXDecodeErrorHandling : uint8_t
{
    ThrowException,
    ReturnEmptyString
};

template <typename Traits, typename Name, BaseXXDecodeErrorHandling ErrorHandling>
struct BaseXXDecode
{
    static constexpr auto name = Name::name;
    /// Traits that convert a whole column in one call, which is dispatched once instead of per row.
    static constexpr bool has_rows_kernel = requires { &Traits::performRows; };
    static constexpr bool empty_on_invalid = ErrorHandling == BaseXXDecodeErrorHandling::ReturnEmptyString;
    static constexpr bool has_size_optimization = Traits::has_size_optimization;
    /// The zero bytes of a default `FixedString`, and an empty string when an expected size is given, do not decode.
    static constexpr bool can_be_executed_on_default_arguments = ErrorHandling != BaseXXDecodeErrorHandling::ThrowException;
    /// Compile-time default input-size limit (0 means "no limit"). Only base58 sets a non-zero value;
    /// the actual limit is configurable at runtime, see FunctionBaseXXConversion.
    static constexpr size_t default_max_input_size = Traits::max_input_size;

    template <bool with_size_optimization>
    static void processString(const ColumnString & src_column, ColumnString::MutablePtr & dst_column, size_t input_rows_count, size_t expected_size, size_t max_input_size, const std::function<void()> & check_cancellation, size_t & work_since_check)
    {
        ColumnString::OffsetsView src_offsets = src_column.getOffsets();

        auto & dst_data = dst_column->getChars();
        auto & dst_offsets = dst_column->getOffsets();

        /// Size the result buffer before allocating it. getBufferSize() reserves roughly the whole input, so
        /// when a size limit is in effect we must not allocate for oversized rows: that could turn a limit
        /// violation into MEMORY_LIMIT_EXCEEDED. The throwing decoder rejects an oversized row outright; the
        /// empty-string decoder skips it. base58 output never exceeds the input length, so the buffer can be
        /// sized from the in-limit rows alone (which, when none are oversized, equals getBufferSize()).
        size_t max_result_size = 0;
        if constexpr (Traits::max_input_size != 0)
        {
            if (max_input_size != 0)
            {
                size_t in_limit_input_size = 0;
                size_t prev_src_offset = 0;
                for (size_t row = 0; row < input_rows_count; ++row)
                {
                    size_t src_length = src_offsets[row] - prev_src_offset;
                    if (src_length > max_input_size)
                    {
                        if constexpr (ErrorHandling == BaseXXDecodeErrorHandling::ThrowException)
                            throw Exception(
                                ErrorCodes::TOO_LARGE_STRING_SIZE,
                                "Too large input for function {}: {} bytes, maximum is {} bytes",
                                name, src_length, max_input_size);
                    }
                    else
                        in_limit_input_size += src_length;
                    prev_src_offset = src_offsets[row];
                }
                max_result_size = in_limit_input_size;
            }
            else
                max_result_size = Traits::getBufferSize(src_column);
        }
        else
            max_result_size = Traits::getBufferSize(src_column);

        dst_data.resize(max_result_size);
        dst_offsets.resize(input_rows_count);

        if constexpr (has_rows_kernel)
        {
            const size_t invalid_row = Traits::performRows(
                src_column.getChars().data(), src_offsets.data(), 0, input_rows_count, dst_data.data(), dst_offsets.data(), empty_on_invalid);
            if (invalid_row != input_rows_count)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid {} value ({}), cannot be decoded", name, src_column.getDataAt(invalid_row));
            dst_data.resize(input_rows_count ? dst_offsets[input_rows_count - 1] : 0);
            return;
        }

        const auto * src = reinterpret_cast<const char *>(src_column.getChars().data());
        auto * dst = dst_data.data();

        size_t prev_src_offset = 0;
        size_t current_dst_offset = 0;

        for (size_t row = 0; row < input_rows_count; ++row)
        {
            size_t current_src_offset = src_offsets[row];
            size_t src_length = current_src_offset - prev_src_offset;
            if constexpr (Traits::max_input_size != 0)
            {
                /// Oversized rows were already rejected above for the throwing decoder; only the
                /// empty-string decoder reaches here, emitting an empty result for them.
                if (max_input_size != 0 && src_length > max_input_size)
                {
                    prev_src_offset = current_src_offset;
                    dst_offsets[row] = current_dst_offset;
                    continue;
                }
            }
            std::optional<size_t> decoded_size = [&]{
                if constexpr (with_size_optimization)
                    return Traits::performWithSizeHint({&src[prev_src_offset], src_length}, &dst[current_dst_offset], expected_size, check_cancellation, work_since_check);
                return Traits::perform({&src[prev_src_offset], src_length}, &dst[current_dst_offset], check_cancellation, work_since_check);
            }();
            if (!decoded_size)
            {
                if constexpr (ErrorHandling == BaseXXDecodeErrorHandling::ThrowException)
                    throw Exception(
                        ErrorCodes::INCORRECT_DATA,
                        "Invalid {} value ({}), cannot be decoded",
                        name,
                        String(&src[prev_src_offset], src_length));
                else
                    decoded_size = 0;
            }

            prev_src_offset = current_src_offset;
            current_dst_offset += *decoded_size;
            dst_offsets[row] = current_dst_offset;
        }

        dst_data.resize(current_dst_offset);
    }

    template <bool with_size_optimization>
    static void processFixedString(const ColumnFixedString & src_column, ColumnString::MutablePtr & dst_column, size_t input_rows_count, size_t expected_size, size_t max_input_size, const std::function<void()> & check_cancellation, size_t & work_since_check)
    {
        auto & dst_data = dst_column->getChars();
        auto & dst_offsets = dst_column->getOffsets();

        size_t N = src_column.getN();

        /// Validate the input size before allocating the result buffer (see processString above).
        if constexpr (Traits::max_input_size != 0)
        {
            if (max_input_size != 0 && N > max_input_size)
            {
                if constexpr (ErrorHandling == BaseXXDecodeErrorHandling::ThrowException)
                    throw Exception(
                        ErrorCodes::TOO_LARGE_STRING_SIZE,
                        "Too large input for function {}: {} bytes, maximum is {} bytes",
                        name, N, max_input_size);
                /// ReturnEmptyString: every row decodes to an empty result.
                dst_offsets.resize(input_rows_count);
                for (size_t row = 0; row < input_rows_count; ++row)
                    dst_offsets[row] = 0;
                dst_data.resize(0);
                return;
            }
        }

        size_t max_result_size = Traits::getBufferSize(src_column);

        dst_data.resize(max_result_size);
        dst_offsets.resize(input_rows_count);

        if constexpr (has_rows_kernel)
        {
            const size_t invalid_row = Traits::performRows(
                src_column.getChars().data(), nullptr, N, input_rows_count, dst_data.data(), dst_offsets.data(), empty_on_invalid);
            if (invalid_row != input_rows_count)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid {} value ({}), cannot be decoded", name, src_column.getDataAt(invalid_row));
            dst_data.resize(input_rows_count ? dst_offsets[input_rows_count - 1] : 0);
            return;
        }

        const auto * src = reinterpret_cast<const char *>(src_column.getChars().data());
        auto * dst = dst_data.data();

        size_t current_dst_offset = 0;

        for (size_t row = 0; row < input_rows_count; ++row)
        {
            std::optional<size_t> decoded_size = [&]{
                if constexpr (with_size_optimization)
                    return Traits::performWithSizeHint({&src[row * N], N}, &dst[current_dst_offset], expected_size, check_cancellation, work_since_check);
                return Traits::perform({&src[row * N], N}, &dst[current_dst_offset], check_cancellation, work_since_check);
            }();
            if (!decoded_size)
            {
                if constexpr (ErrorHandling == BaseXXDecodeErrorHandling::ThrowException)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid {} value ({}), cannot be decoded", name, String(&src[row * N], N));
                else
                    decoded_size = 0;
            }

            current_dst_offset += *decoded_size;
            dst_offsets[row] = current_dst_offset;
        }

        dst_data.resize(current_dst_offset);
    }
};

template <typename Func>
class FunctionBaseXXConversion final : public IFunction
{
    static constexpr bool has_size_optimization = Func::has_size_optimization;

public:
    static constexpr auto name = Func::name;

    explicit FunctionBaseXXConversion(size_t max_input_size_)
        : max_input_size(max_input_size_) {}

    static FunctionPtr create(ContextPtr context)
    {
        /// The input-size limit is only meaningful for the quadratic base58 conversion (the only function whose
        /// compile-time default is non-zero); for the linear base32/base64 it stays disabled regardless of the setting.
        size_t max_input_size = Func::default_max_input_size;
        if (max_input_size != 0)
            max_input_size = context->getSettingsRef()[Setting::function_base58_max_input_size];
        return std::make_shared<FunctionBaseXXConversion>(max_input_size);
    }
    [[nodiscard]] String getName() const override { return Func::name; }
    [[nodiscard]] bool isVariadic() const override { return has_size_optimization; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return has_size_optimization ? 0 : 1; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return Func::can_be_executed_on_default_arguments; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override
    {
        if constexpr (has_size_optimization)
            return {1};
        return {};
    }

    [[nodiscard]] String getSignatureString() const override
    {
        if constexpr (has_size_optimization)
            return "(StringOrFixedString, [const NativeUInt]) -> String";
        else
            return "(StringOrFixedString) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override { return make_intrusive<DataTypeString>(); }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        /// The generic (variable-length) Base58 conversion is quadratic in the input length and can run
        /// for a long time on a single large value, ignoring the query's time limit (which is only checked
        /// between pipeline blocks). Pass a callback so the conversion can periodically check for cancellation.
        /// `checkTimeLimit` throws for `KILL QUERY` and for the `throw` overflow mode; for the `break` overflow
        /// mode it returns `false` instead. There is no meaningful partial result for a single scalar value, so
        /// a `break` request is turned into a hard stop here as well.
        /// Resolved from the executing thread rather than captured: this instance can be stored in table
        /// metadata and then run by any later query.
        QueryStatusPtr query_status;
        if (auto query_context = CurrentThread::tryGetQueryContext())
            query_status = query_context->getProcessListElementSafe();

        std::function<void()> check_cancellation;
        if (query_status)
            check_cancellation = [&query_status]
            {
                if (!query_status->checkTimeLimit())
                    throw QueryTimeLimitBreakException("Timeout exceeded: elapsed time limit reached in function {}", name);
            };

        /// One count for the whole block: it spans every value converted below, so values individually
        /// too small to reach a check still add up to one.
        size_t work_since_check = 0;

        size_t expected_size = 0;
        if constexpr (has_size_optimization)
        {
            if (arguments.size() > 1)
            {
                Field val;
                arguments[1].column->get(0, val);
                expected_size = val.safeGet<UInt64>();
            }
        }

        const ColumnPtr col = arguments[0].column;

        if (const ColumnString * col_string = checkAndGetColumn<ColumnString>(col.get()))
        {
            auto col_res = ColumnString::create();
            if constexpr (has_size_optimization)
            {
                if (expected_size > 0)
                    Func::template processString<true>(*col_string, col_res, input_rows_count, expected_size, max_input_size, check_cancellation, work_since_check);
                else
                    Func::template processString<false>(*col_string, col_res, input_rows_count, expected_size, max_input_size, check_cancellation, work_since_check);
            }
            else
            {
                Func::template processString<false>(*col_string, col_res, input_rows_count, expected_size, max_input_size, check_cancellation, work_since_check);
            }
            return col_res;
        }
        else if (const ColumnFixedString * col_fixed_string = checkAndGetColumn<ColumnFixedString>(col.get()))
        {
            auto col_res = ColumnString::create();
            if constexpr (has_size_optimization)
            {
                if (expected_size > 0)
                    Func::template processFixedString<true>(*col_fixed_string, col_res, input_rows_count, expected_size, max_input_size, check_cancellation, work_since_check);
                else
                    Func::template processFixedString<false>(*col_fixed_string, col_res, input_rows_count, expected_size, max_input_size, check_cancellation, work_since_check);
            }
            else
            {
                Func::template processFixedString<false>(*col_fixed_string, col_res, input_rows_count, expected_size, max_input_size, check_cancellation, work_since_check);
            }
            return col_res;
        }

        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Illegal column {} of first argument of function {}, must be String or FixedString",
            arguments[0].column->getName(),
            getName());
    }

private:
    size_t max_input_size;
};

}
