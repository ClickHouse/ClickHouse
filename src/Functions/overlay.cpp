#include <base/arithmeticOverflow.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Common/UTF8Helpers.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/GatherUtils/Sources.h>
#include <Functions/IFunction.h>

namespace DB
{

namespace
{

/// If 'is_utf8' - measure offset and length in code points instead of bytes.
/// Syntax:
/// - overlay(s, replace, offset[, length])
/// - overlayUTF8(s, replace, offset[, length]) - measure offset and length in code points instead of bytes
class FunctionOverlay final : public IFunction
{
public:
    FunctionOverlay(const char * name_, bool is_utf8_) : function_name(name_), is_utf8(is_utf8_) {}

    static FunctionPtr create(const char * name, bool is_utf8) { return std::make_shared<FunctionOverlay>(name, is_utf8); }
    [[nodiscard]] String getName() const override { return function_name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    /// A row whose result is NULL, or an unused dictionary entry of a `LowCardinality` argument, may hold a UInt64 that
    /// does not fit Int64, and `executeImpl` would throw for it
    [[nodiscard]] bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & arguments) const override
    {
        return !integerArgumentMayHoldUnusedValuesOutsideInt64(arguments);
    }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(String, String, NativeInteger, [NativeInteger]) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return ColumnString::create();

        bool has_four_args = (arguments.size() == 4);

        /// The offset and the length are read with IColumn::getInt() below, so a UInt64 value that
        /// does not fit Int64 must be rejected here rather than read as a negative number.
        checkIntegerArgumentFitsInt64(*arguments[2].column, function_name, "offset");
        if (has_four_args)
            checkIntegerArgumentFitsInt64(*arguments[3].column, function_name, "length");

        ColumnPtr col_input = arguments[0].column;
        const auto * col_input_const = checkAndGetColumn<ColumnConst>(col_input.get());
        const auto * col_input_string = checkAndGetColumn<ColumnString>(col_input.get());
        bool input_is_const = (col_input_const != nullptr);

        ColumnPtr col_replace = arguments[1].column;
        const auto * col_replace_const = checkAndGetColumn<ColumnConst>(col_replace.get());
        const auto * col_replace_string = checkAndGetColumn<ColumnString>(col_replace.get());
        bool replace_is_const = (col_replace_const != nullptr);

        ColumnPtr col_offset = arguments[2].column;
        const ColumnConst * col_offset_const = checkAndGetColumn<ColumnConst>(col_offset.get());
        bool offset_is_const = false;
        Int64 offset = -1;
        if (col_offset_const)
        {
            offset = col_offset_const->getInt(0);
            offset_is_const = true;
        }

        ColumnPtr col_length = has_four_args ? arguments[3].column : nullptr;
        const ColumnConst * col_length_const = has_four_args ? checkAndGetColumn<ColumnConst>(col_length.get()) : nullptr;
        bool length_is_const = false;
        Int64 length = -1;
        if (col_length_const)
        {
            length = col_length_const->getInt(0);
            length_is_const = true;
        }

        auto res_col = ColumnString::create();
        auto & res_data = res_col->getChars();
        auto & res_offsets = res_col->getOffsets();

        res_offsets.resize_exact(input_rows_count);
        if (col_input_const)
        {
            std::string_view input = col_input_const->getDataAt(0);
            res_data.reserve(input.size() * input_rows_count);
        }
        else
        {
            res_data.reserve(col_input_string->getChars().size());
        }

#define OVERLAY_EXECUTE_CASE(IS_UTF8, HAS_FOUR_ARGS, OFFSET_IS_CONST, LENGTH_IS_CONST) \
    if (input_is_const && replace_is_const) \
        constantConstant<IS_UTF8, HAS_FOUR_ARGS, OFFSET_IS_CONST, LENGTH_IS_CONST>( \
            input_rows_count, \
            col_input_const->getDataAt(0), \
            col_replace_const->getDataAt(0), \
            col_offset, \
            col_length, \
            offset, \
            length, \
            res_data, \
            res_offsets); \
    else if (input_is_const && !replace_is_const) \
        constantVector<IS_UTF8, HAS_FOUR_ARGS, OFFSET_IS_CONST, LENGTH_IS_CONST>( \
            input_rows_count, \
            col_input_const->getDataAt(0), \
            col_replace_string->getChars(), \
            col_replace_string->getOffsets(), \
            col_offset, \
            col_length, \
            offset, \
            length, \
            res_data, \
            res_offsets); \
    else if (!input_is_const && replace_is_const) \
        vectorConstant<IS_UTF8, HAS_FOUR_ARGS, OFFSET_IS_CONST, LENGTH_IS_CONST>( \
            input_rows_count, \
            col_input_string->getChars(), \
            col_input_string->getOffsets(), \
            col_replace_const->getDataAt(0), \
            col_offset, \
            col_length, \
            offset, \
            length, \
            res_data, \
            res_offsets); \
    else \
        vectorVector<IS_UTF8, HAS_FOUR_ARGS, OFFSET_IS_CONST, LENGTH_IS_CONST>( \
            input_rows_count, \
            col_input_string->getChars(), \
            col_input_string->getOffsets(), \
            col_replace_string->getChars(), \
            col_replace_string->getOffsets(), \
            col_offset, \
            col_length, \
            offset, \
            length, \
            res_data, \
            res_offsets);

/// Dispatch is_utf8 to compile-time, then dispatch the other parameters
#define OVERLAY_DISPATCH_ARGS(IS_UTF8) \
        if (!has_four_args) \
        { \
            if (offset_is_const) \
            { \
                OVERLAY_EXECUTE_CASE(IS_UTF8, false, true, false) \
            } \
            else \
            { \
                OVERLAY_EXECUTE_CASE(IS_UTF8, false, false, false) \
            } \
        } \
        else \
        { \
            if (offset_is_const && length_is_const) \
            { \
                OVERLAY_EXECUTE_CASE(IS_UTF8, true, true, true) \
            } \
            else if (offset_is_const && !length_is_const) \
            { \
                OVERLAY_EXECUTE_CASE(IS_UTF8, true, true, false) \
            } \
            else if (!offset_is_const && length_is_const) \
            { \
                OVERLAY_EXECUTE_CASE(IS_UTF8, true, false, true) \
            } \
            else \
            { \
                OVERLAY_EXECUTE_CASE(IS_UTF8, true, false, false) \
            } \
        }

        if (is_utf8)
        {
            OVERLAY_DISPATCH_ARGS(true)
        }
        else
        {
            OVERLAY_DISPATCH_ARGS(false)
        }
#undef OVERLAY_DISPATCH_ARGS
#undef OVERLAY_EXECUTE_CASE

        return res_col;
    }

private:
    /// input offset is 1-based, maybe negative
    /// output result is 0-based valid offset, within [0, input_size]
    static size_t getValidOffset(Int64 offset, size_t input_size)
    {
        if (offset > 0)
        {
            if (static_cast<size_t>(offset) > input_size + 1)
                return input_size;
            return offset - 1;
        }

        /// Both the comparison and the sum below used to be computed on the wrapped-around
        /// magnitude of a negative offset; taking the magnitude once keeps them ordinary.
        const size_t magnitude = common::negateIgnoreOverflow(static_cast<size_t>(offset));
        if (input_size < magnitude)
            return 0;
        return input_size - magnitude;
    }

    /// get character count of a slice [data, data+bytes)
    template <bool is_utf8_>
    static size_t getSliceSize(const UInt8 * data, size_t bytes)
    {
        if constexpr (is_utf8_)
            return UTF8::countCodePoints(data, bytes);
        else
            return bytes;
    }

    template <bool is_utf8_, bool has_four_args, bool offset_is_const, bool length_is_const>
    void constantConstant(
        size_t rows,
        const std::string_view & input,
        const std::string_view & replace,
        const ColumnPtr & column_offset,
        const ColumnPtr & column_length,
        Int64 const_offset,
        Int64 const_length,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets) const
    {
        /// Free us from handling negative length in the code below
        if (has_four_args && length_is_const && const_length < 0)
        {
            constantConstant<is_utf8_, true, offset_is_const, false>(
                rows, input, replace, column_offset, column_length, const_offset, -1, res_data, res_offsets);
            return;
        }

        size_t input_size = getSliceSize<is_utf8_>(reinterpret_cast<const UInt8 *>(input.data()), input.size());
        size_t valid_offset = 0; // start from 0, not negative
        if constexpr (offset_is_const)
            valid_offset = getValidOffset(const_offset, input_size);

        size_t replace_size = getSliceSize<is_utf8_>(reinterpret_cast<const UInt8 *>(replace.data()), replace.size());
        size_t valid_length = 0; // not negative
        if constexpr (has_four_args && length_is_const)
        {
            chassert(const_length >= 0);
            valid_length = const_length;
        }
        else if constexpr (!has_four_args)
        {
            valid_length = replace_size;
        }

        Int64 offset = 0; // start from 1, maybe negative
        Int64 length = 0; // maybe negative
        const UInt8 * input_begin = reinterpret_cast<const UInt8 *>(input.data());
        const UInt8 * input_end = reinterpret_cast<const UInt8 *>(input.data() + input.size());
        size_t res_offset = 0;
        for (size_t i = 0; i < rows; ++i)
        {
            if constexpr (!offset_is_const)
            {
                offset = column_offset->getInt(i);
                valid_offset = getValidOffset(offset, input_size);
            }

            if constexpr (has_four_args && !length_is_const)
            {
                length = column_length->getInt(i);
                valid_length = length >= 0 ? length : replace_size;
            }

            size_t prefix_size = valid_offset;
            size_t suffix_size = (prefix_size + valid_length > input_size) ? 0 : (input_size - prefix_size - valid_length);

            if constexpr (!is_utf8_)
            {
                size_t new_res_size = res_data.size() + prefix_size + replace_size + suffix_size;
                res_data.resize(new_res_size);

                /// copy prefix before replaced region
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], input.data(), prefix_size);
                res_offset += prefix_size;

                /// copy replace
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], replace.data(), replace_size);
                res_offset += replace_size;

                /// copy suffix after replaced region. It is not necessary to copy if suffix_size is zero.
                if (suffix_size)
                {
                    memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], input.data() + prefix_size + valid_length, suffix_size);
                    res_offset += suffix_size;
                }
            }
            else
            {
                const auto * prefix_end = GatherUtils::UTF8StringSource::skipCodePointsForward(input_begin, prefix_size, input_end);
                size_t prefix_bytes = prefix_end > input_end ? input.size() : prefix_end - input_begin;

                const auto * suffix_begin = GatherUtils::UTF8StringSource::skipCodePointsBackward(input_end, suffix_size, input_begin);
                size_t suffix_bytes = input_end - suffix_begin;

                size_t new_res_size = res_data.size() + prefix_bytes + replace.size() + suffix_bytes;
                res_data.resize(new_res_size);

                /// copy prefix before replaced region
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], input_begin, prefix_bytes);
                res_offset += prefix_bytes;

                /// copy replace
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], replace.data(), replace.size());
                res_offset += replace.size();

                /// copy suffix after replaced region. It is not necessary to copy if suffix_bytes is zero.
                if (suffix_bytes)
                {
                    memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], suffix_begin, suffix_bytes);
                    res_offset += suffix_bytes;
                }
            }

            res_offsets[i] = res_offset;
        }
    }

    template <bool is_utf8_, bool has_four_args, bool offset_is_const, bool length_is_const>
    void vectorConstant(
        size_t rows,
        ColumnString::CharsView input_data,
        ColumnString::OffsetsView input_offsets,
        const std::string_view & replace,
        const ColumnPtr & column_offset,
        const ColumnPtr & column_length,
        Int64 const_offset,
        Int64 const_length,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets) const
    {
        /// Free us from handling negative length in the code below
        if (has_four_args && length_is_const && const_length < 0)
        {
            vectorConstant<is_utf8_, true, offset_is_const, false>(
                rows, input_data, input_offsets, replace, column_offset, column_length, const_offset, -1, res_data, res_offsets);
            return;
        }

        size_t replace_size = getSliceSize<is_utf8_>(reinterpret_cast<const UInt8 *>(replace.data()), replace.size());
        Int64 length = 0; // maybe negative
        size_t valid_length = 0; // not negative
        if constexpr (has_four_args && length_is_const)
        {
            chassert(const_length >= 0);
            valid_length = const_length;
        }
        else if constexpr (!has_four_args)
        {
            valid_length = replace_size;
        }

        Int64 offset = 0; // start from 1, maybe negative
        size_t valid_offset = 0; // start from 0, not negative
        size_t res_offset = 0;
        for (size_t i = 0; i < rows; ++i)
        {
            size_t input_offset = input_offsets[static_cast<ssize_t>(i) - 1];
            size_t input_bytes = input_offsets[i] - input_offsets[static_cast<ssize_t>(i) - 1];
            size_t input_size = getSliceSize<is_utf8_>(&input_data[input_offset], input_bytes);

            if constexpr (offset_is_const)
            {
                valid_offset = getValidOffset(const_offset, input_size);
            }
            else
            {
                offset = column_offset->getInt(i);
                valid_offset = getValidOffset(offset, input_size);
            }

            if constexpr (has_four_args && !length_is_const)
            {
                length = column_length->getInt(i);
                valid_length = length >= 0 ? length : replace_size;
            }

            size_t prefix_size = valid_offset;
            size_t suffix_size = (prefix_size + valid_length > input_size) ? 0 : (input_size - prefix_size - valid_length);

            if constexpr (!is_utf8_)
            {
                size_t new_res_size = res_data.size() + prefix_size + replace_size + suffix_size;
                res_data.resize(new_res_size);

                /// copy prefix before replaced region
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], &input_data[input_offset], prefix_size);
                res_offset += prefix_size;

                /// copy replace
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], replace.data(), replace_size);
                res_offset += replace_size;

                /// copy suffix after replaced region. It is not necessary to copy if suffix_size is zero.
                if (suffix_size)
                {
                    memcpySmallAllowReadWriteOverflow15(
                        &res_data[res_offset], &input_data[input_offset + prefix_size + valid_length], suffix_size);
                    res_offset += suffix_size;
                }
            }
            else
            {
                const auto * input_begin = &input_data[input_offset];
                const auto * input_end = &input_data[input_offset + input_bytes];
                const auto * prefix_end = GatherUtils::UTF8StringSource::skipCodePointsForward(input_begin, prefix_size, input_end);
                size_t prefix_bytes = prefix_end > input_end ? input_bytes : prefix_end - input_begin;
                const auto * suffix_begin = GatherUtils::UTF8StringSource::skipCodePointsBackward(input_end, suffix_size, input_begin);
                size_t suffix_bytes = input_end - suffix_begin;

                size_t new_res_size = res_data.size() + prefix_bytes + replace.size() + suffix_bytes;
                res_data.resize(new_res_size);

                /// copy prefix before replaced region
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], &input_data[input_offset], prefix_bytes);
                res_offset += prefix_bytes;

                /// copy replace
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], replace.data(), replace.size());
                res_offset += replace.size();

                /// copy suffix after replaced region. It is not necessary to copy if suffix_bytes is zero.
                if (suffix_bytes)
                {
                    memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], suffix_begin, suffix_bytes);
                    res_offset += suffix_bytes;
                }
            }

            res_offsets[i] = res_offset;
        }
    }

    template <bool is_utf8_, bool has_four_args, bool offset_is_const, bool length_is_const>
    void constantVector(
        size_t rows,
        const std::string_view & input,
        ColumnString::CharsView replace_data,
        ColumnString::OffsetsView replace_offsets,
        const ColumnPtr & column_offset,
        const ColumnPtr & column_length,
        Int64 const_offset,
        Int64 const_length,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets) const
    {
        /// Free us from handling negative length in the code below
        if (has_four_args && length_is_const && const_length < 0)
        {
            constantVector<is_utf8_, true, offset_is_const, false>(
                rows, input, replace_data, replace_offsets, column_offset, column_length, const_offset, -1, res_data, res_offsets);
            return;
        }

        size_t input_size = getSliceSize<is_utf8_>(reinterpret_cast<const UInt8 *>(input.data()), input.size());
        size_t valid_offset = 0; // start from 0, not negative
        if constexpr (offset_is_const)
            valid_offset = getValidOffset(const_offset, input_size);

        Int64 length = 0; // maybe negative
        size_t valid_length = 0; // not negative
        if constexpr (has_four_args && length_is_const)
        {
            chassert(const_length >= 0);
            valid_length = const_length;
        }

        const auto * input_begin = reinterpret_cast<const UInt8 *>(input.data());
        const auto * input_end = reinterpret_cast<const UInt8 *>(input.data() + input.size());
        Int64 offset = 0; // start from 1, maybe negative
        size_t res_offset = 0;
        for (size_t i = 0; i < rows; ++i)
        {
            size_t replace_offset = replace_offsets[static_cast<ssize_t>(i) - 1];
            size_t replace_bytes = replace_offsets[i] - replace_offsets[static_cast<ssize_t>(i) - 1];
            size_t replace_size = getSliceSize<is_utf8_>(&replace_data[replace_offset], replace_bytes);

            if constexpr (!offset_is_const)
            {
                offset = column_offset->getInt(i);
                valid_offset = getValidOffset(offset, input_size);
            }

            if constexpr (!has_four_args)
            {
                valid_length = replace_size;
            }
            else if constexpr (!length_is_const)
            {
                length = column_length->getInt(i);
                valid_length = length >= 0 ? length : replace_size;
            }

            size_t prefix_size = valid_offset;
            size_t suffix_size = (prefix_size + valid_length > input_size) ? 0 : (input_size - prefix_size - valid_length);

            if constexpr (!is_utf8_)
            {
                size_t new_res_size = res_data.size() + prefix_size + replace_size + suffix_size;
                res_data.resize(new_res_size);

                /// copy prefix before replaced region
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], input.data(), prefix_size);
                res_offset += prefix_size;

                /// copy replace
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], &replace_data[replace_offset], replace_size);
                res_offset += replace_size;

                /// copy suffix after replaced region. It is not necessary to copy if suffix_size is zero.
                if (suffix_size)
                {
                    memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], input.data() + prefix_size + valid_length, suffix_size);
                    res_offset += suffix_size;
                }
            }
            else
            {
                const auto * prefix_end = GatherUtils::UTF8StringSource::skipCodePointsForward(input_begin, prefix_size, input_end);
                size_t prefix_bytes = prefix_end > input_end ? input.size() : prefix_end - input_begin;
                const auto * suffix_begin = GatherUtils::UTF8StringSource::skipCodePointsBackward(input_end, suffix_size, input_begin);
                size_t suffix_bytes = input_end - suffix_begin;
                size_t new_res_size = res_data.size() + prefix_bytes + replace_bytes + suffix_bytes;
                res_data.resize(new_res_size);

                /// copy prefix before replaced region
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], input_begin, prefix_bytes);
                res_offset += prefix_bytes;

                /// copy replace
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], &replace_data[replace_offset], replace_bytes);
                res_offset += replace_bytes;

                /// copy suffix after replaced region. It is not necessary to copy if suffix_bytes is zero
                if (suffix_bytes)
                {
                    memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], suffix_begin, suffix_bytes);
                    res_offset += suffix_bytes;
                }
            }

            res_offsets[i] = res_offset;
        }
    }

    template <bool is_utf8_, bool has_four_args, bool offset_is_const, bool length_is_const>
    void vectorVector(
        size_t rows,
        ColumnString::CharsView input_data,
        ColumnString::OffsetsView input_offsets,
        ColumnString::CharsView replace_data,
        ColumnString::OffsetsView replace_offsets,
        const ColumnPtr & column_offset,
        const ColumnPtr & column_length,
        Int64 const_offset,
        Int64 const_length,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets) const
    {
        /// Free us from handling negative length in the code below
        if (has_four_args && length_is_const && const_length < 0)
        {
            vectorVector<is_utf8_, true, offset_is_const, false>(
                rows,
                input_data,
                input_offsets,
                replace_data,
                replace_offsets,
                column_offset,
                column_length,
                const_offset,
                -1,
                res_data,
                res_offsets);
            return;
        }

        Int64 length = 0; // maybe negative
        size_t valid_length = 0; // not negative
        if constexpr (has_four_args && length_is_const)
        {
            chassert(const_length >= 0);
            valid_length = const_length;
        }

        Int64 offset = 0; // start from 1, maybe negative
        size_t valid_offset = 0; // start from 0, not negative
        size_t res_offset = 0;
        for (size_t i = 0; i < rows; ++i)
        {
            size_t input_offset = input_offsets[static_cast<ssize_t>(i) - 1];
            size_t input_bytes = input_offsets[i] - input_offsets[static_cast<ssize_t>(i) - 1];
            size_t input_size = getSliceSize<is_utf8_>(&input_data[input_offset], input_bytes);

            size_t replace_offset = replace_offsets[static_cast<ssize_t>(i) - 1];
            size_t replace_bytes = replace_offsets[i] - replace_offsets[static_cast<ssize_t>(i) - 1];
            size_t replace_size = getSliceSize<is_utf8_>(&replace_data[replace_offset], replace_bytes);

            if constexpr (offset_is_const)
            {
                valid_offset = getValidOffset(const_offset, input_size);
            }
            else
            {
                offset = column_offset->getInt(i);
                valid_offset = getValidOffset(offset, input_size);
            }

            if constexpr (!has_four_args)
            {
                valid_length = replace_size;
            }
            else if constexpr (!length_is_const)
            {
                length = column_length->getInt(i);
                valid_length = length >= 0 ? length : replace_size;
            }

            size_t prefix_size = valid_offset;
            size_t suffix_size = (prefix_size + valid_length > input_size) ? 0 : (input_size - prefix_size - valid_length);

            if constexpr (!is_utf8_)
            {
                size_t new_res_size = res_data.size() + prefix_size + replace_size + suffix_size;
                res_data.resize(new_res_size);

                /// copy prefix before replaced region
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], &input_data[input_offset], prefix_size);
                res_offset += prefix_size;

                /// copy replace
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], &replace_data[replace_offset], replace_size);
                res_offset += replace_size;

                /// copy suffix after replaced region. It is not necessary to copy if suffix_size is zero.
                if (suffix_size)
                {
                    memcpySmallAllowReadWriteOverflow15(
                        &res_data[res_offset], &input_data[input_offset + prefix_size + valid_length], suffix_size);
                    res_offset += suffix_size;
                }
            }
            else
            {
                const auto * input_begin = &input_data[input_offset];
                const auto * input_end = &input_data[input_offset + input_bytes];
                const auto * prefix_end = GatherUtils::UTF8StringSource::skipCodePointsForward(input_begin, prefix_size, input_end);
                size_t prefix_bytes = prefix_end > input_end ? input_bytes : prefix_end - input_begin;
                const auto * suffix_begin = GatherUtils::UTF8StringSource::skipCodePointsBackward(input_end, suffix_size, input_begin);
                size_t suffix_bytes = input_end - suffix_begin;
                size_t new_res_size = res_data.size() + prefix_bytes + replace_bytes + suffix_bytes;
                res_data.resize(new_res_size);

                /// copy prefix before replaced region
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], input_begin, prefix_bytes);
                res_offset += prefix_bytes;

                /// copy replace
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], &replace_data[replace_offset], replace_bytes);
                res_offset += replace_bytes;

                /// copy suffix after replaced region. It is not necessary to copy if suffix_bytes is zero.
                if (suffix_bytes)
                {
                    memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], suffix_begin, suffix_bytes);
                    res_offset += suffix_bytes;
                }
            }

            res_offsets[i] = res_offset;
        }
    }

    const char * const function_name;
    const bool is_utf8;
};

}

REGISTER_FUNCTION(Overlay)
{
    FunctionDocumentation::Description description = R"(
Replaces part of the string `input` with another string `replace`, starting at the 1-based index `offset`.
)";
    FunctionDocumentation::Syntax syntax = "overlay(s, replace, offset[, length])";
    FunctionDocumentation::Arguments arguments = {
        {"s", "The input string.", {"String"}},
        {"replace", "The replacement string", {"const String"}},
        {"offset", "An integer type `Int` (1-based). If `offset` is negative, it is counted from the end of the string `s`.", {"Int"}},
        {"length", "Optional. An integer type `Int`. `length` specifies the length of the snippet within the input string `s` to be replaced. If `length` is not specified, the number of bytes removed from `s` equals the length of `replace`; otherwise `length` bytes are removed.", {"Int"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a string with replacement.", {"String"}};
    FunctionDocumentation::Examples examples = {
    {
        "Basic replacement",
        "SELECT overlay('My father is from Mexico.', 'mother', 4) AS res;",
        R"(
┌─res───────────────────────┐
│ My mother is from Mexico. │
└───────────────────────────┘
        )"
    },
    {
        "Replacement with length",
        "SELECT overlay('My father is from Mexico.', 'dad', 4, 6) AS res;",
        R"(
┌─res────────────────────┐
│ My dad is from Mexico. │
└────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {24, 9};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::StringReplacement;
    FunctionDocumentation overlay_documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction("overlay",
        [](ContextPtr){ return FunctionOverlay::create("overlay", false); },
        overlay_documentation, FunctionFactory::Case::Insensitive);

    FunctionDocumentation::Description utf8_description = R"(
Replace part of the string `s` with another string `replace`, starting at the 1-based index `offset`.
Assumes that the string contains valid UTF-8 encoded text.
If this assumption is violated, no exception is thrown and the result is undefined.
)";
    FunctionDocumentation::Syntax utf8_syntax = "overlayUTF8(s, replace, offset[, length])";
    FunctionDocumentation::Arguments utf8_arguments = {
        {"s", "The input string.", {"String"}},
        {"replace", "The replacement string.", {"const String"}},
        {"offset", "An integer type `Int` (1-based). If `offset` is negative, it is counted from the end of the input string `s`.", {"(U)Int*"}},
        {"length", "Optional. Specifies the length of the snippet within the input string `s` to be replaced. If `length` is not specified, the number of characters removed from `s` equals the length of `replace`, otherwise `length` characters are removed.", {"(U)Int*"}}
    };
    FunctionDocumentation::ReturnedValue utf8_returned_value = {"Returns a string with replacement.", {"String"}};
    FunctionDocumentation::Examples utf8_examples = {
    {
        "UTF-8 replacement",
        "SELECT overlayUTF8('Mein Vater ist aus Österreich.', 'der Türkei', 20) AS res;",
        R"(
┌─res────────────────────────────┐
│ Mein Vater ist aus der Türkei. │
└────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation overlayutf8_documentation = {utf8_description, utf8_syntax, utf8_arguments, {}, utf8_returned_value, utf8_examples, introduced_in, category};

    factory.registerFunction("overlayUTF8",
        [](ContextPtr){ return FunctionOverlay::create("overlayUTF8", true); },
        overlayutf8_documentation, FunctionFactory::Case::Sensitive);
}
}
