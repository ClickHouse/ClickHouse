#include <memory>
#include <type_traits>
#include <Columns/ColumnFixedString.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/memcpySmall.h>
#include <Columns/ColumnString.h>
#include <Core/AccurateComparison.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/GatherUtils/Algorithms.h>
#include <Functions/GatherUtils/Sinks.h>
#include <Functions/GatherUtils/Sources.h>
#include <IO/WriteHelpers.h>

namespace DB
{
using namespace GatherUtils;

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE;
}

namespace
{
    /// The maximum new padded length.
    constexpr ssize_t MAX_NEW_LENGTH = 1'000'000;

    template <typename T>
    ssize_t checkPaddedLength(const T & length)
    {
        if constexpr (is_signed_v<T>)
        {
            if (length < 0)
                throw Exception(ErrorCodes::INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE,
                    "New padded length ({}) is negative", DB::toString(length));
        }
        if (accurate::greaterOp(length, MAX_NEW_LENGTH))
            throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE,
                "New padded length ({}) is too big, maximum is: {}", DB::toString(length), MAX_NEW_LENGTH);

        return static_cast<ssize_t>(length);
    }

    ssize_t getPaddedLength(const IColumn & column, size_t row)
    {
        WhichDataType which(column.getDataType());
        if (which.isNativeUInt())
            return checkPaddedLength(column.getUInt(row));
        if (which.isNativeInt())
            return checkPaddedLength(column.getInt(row));

        return Field::dispatch([]<typename T>(const T & length) -> ssize_t
        {
            if constexpr (is_integer<T>)
                return checkPaddedLength(length);
            else
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Expected an integer column for the new padded length");
        }, column[row]);
    }

    /// Appends padding characters to a sink based on a pad string.
    /// Depending on how many padding characters are required to add
    /// the pad string can be copied only partly or be repeated multiple times.
    template <bool is_utf8>
    class PaddingChars
    {
    public:
        explicit PaddingChars(const String & pad_string_)
        {
            /// Copy pad string data into PaddedPODArray which provides 15 extra bytes of read padding beyond its size.
            /// This is a requirement of `memcpySmallAllowReadWriteOverflow15` which is called by `writeSlice` in `appendTo`.
            pad_string.insert(pad_string_.begin(), pad_string_.end());

            if constexpr (is_utf8)
            {
                size_t offset = 0;
                utf8_offsets.reserve(pad_string.size() + 1);
                while (true)
                {
                    utf8_offsets.push_back(offset);
                    if (offset == pad_string.size())
                        break;
                    offset += UTF8::seqLength(pad_string[offset]);
                    offset = std::min(offset, pad_string.size());
                }
            }

            /// Not necessary, but good for performance.
            /// We repeat `pad_string` multiple times until it's length becomes 16 or more.
            /// It speeds up the function appendTo() because it allows to copy padding characters by portions of at least
            /// 16 bytes instead of single bytes.
            while (numCharsInPadString() < 16)
            {
                pad_string.insertFromItself(pad_string.begin(), pad_string.end());
                if constexpr (is_utf8)
                {
                    size_t old_size = utf8_offsets.size();
                    utf8_offsets.reserve((old_size - 1) * 2);
                    size_t base = utf8_offsets.back();
                    for (size_t i = 1; i != old_size; ++i)
                        utf8_offsets.push_back(utf8_offsets[i] + base);
                }
            }
        }

        [[nodiscard]] ALWAYS_INLINE size_t numCharsInPadString() const
        {
            if constexpr (is_utf8)
                return utf8_offsets.size() - 1;
            else
                return pad_string.size();
        }

        [[nodiscard]] ALWAYS_INLINE size_t numCharsToNumBytes(size_t count) const
        {
            if constexpr (is_utf8)
                return utf8_offsets[count];
            else
                return count;
        }

        ALWAYS_INLINE void appendTo(StringSink & res_sink, size_t num_chars) const
        {
            if (num_chars == 0)
                return;

            if (num_chars <= numCharsInPadString())
            {
                writeSlice(StringSource::Slice{pad_string.data(), numCharsToNumBytes(num_chars)}, res_sink);
                return;
            }

            res_sink.current_offset = appendRepeatedTo(res_sink.elements, res_sink.current_offset, num_chars);
        }

    private:
        [[nodiscard]] NO_INLINE ColumnString::Offset appendRepeatedTo(ColumnString::Chars & chars, ColumnString::Offset offset, size_t num_chars) const
        {
            const size_t step = numCharsInPadString();
            const size_t step_bytes = numCharsToNumBytes(step);
            while (num_chars > step)
            {
                chars.resize(offset + step_bytes);
                memcpySmallAllowReadWriteOverflow15(&chars[offset], pad_string.data(), step_bytes);
                offset += step_bytes;
                num_chars -= step;
            }

            const size_t tail_bytes = numCharsToNumBytes(num_chars);
            chars.resize(offset + tail_bytes);
            memcpySmallAllowReadWriteOverflow15(&chars[offset], pad_string.data(), tail_bytes);
            return offset + tail_bytes;
        }

        /// Padded copy of the pad string (pun intended).
        PaddedPODArray<UInt8> pad_string;

        /// Offsets of code points in `pad_string`:
        /// utf8_offsets[0] is the offset of the first code point in `pad_string`, it's always 0;
        /// utf8_offsets[1] is the offset of the second code point in `pad_string`;
        /// utf8_offsets[2] is the offset of the third code point in `pad_string`;
        /// ...
        VectorWithMemoryTracking<size_t> utf8_offsets;
    };

    /// Returns the number of characters in a slice.
    template <bool is_utf8>
    inline ALWAYS_INLINE size_t getLengthOfSlice(const StringSource::Slice & slice)
    {
        if constexpr (is_utf8)
            return UTF8::countCodePoints(slice.data, slice.size);
        else
            return slice.size;
    }

    /// Moves the end of a slice back by n characters.
    template <bool is_utf8>
    inline ALWAYS_INLINE StringSource::Slice removeSuffixFromSlice(const StringSource::Slice & slice, size_t suffix_length)
    {
        StringSource::Slice res = slice;
        if constexpr (is_utf8)
            res.size = UTF8StringSource::skipCodePointsBackward(slice.data + slice.size, suffix_length, slice.data) - res.data;
        else
            res.size -= std::min(suffix_length, res.size);
        return res;
    }

    /// If `is_right_pad` - it's the rightPad() function instead of leftPad().
    /// If `is_utf8` - lengths are measured in code points instead of bytes.
    class FunctionPadString final : public IFunction
    {
    public:
        FunctionPadString(const char * name_, bool is_right_pad_, bool is_utf8_)
            : function_name(name_)
            , is_right_pad(is_right_pad_)
            , is_utf8(is_utf8_)
        {}

        static FunctionPtr create(const char * name, bool is_right_pad, bool is_utf8)
        {
            return std::make_shared<FunctionPadString>(name, is_right_pad, is_utf8);
        }

        [[nodiscard]] String getName() const override { return function_name; }

        [[nodiscard]] bool isVariadic() const override { return true; }
        [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

        [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

        [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }

        [[nodiscard]] String getSignatureString() const override
        {
            return "(StringOrFixedString, Integer, [const String]) -> String";
        }

        [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
        {
            return make_intrusive<DataTypeString>();
        }

        [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
        {
            auto column_string = arguments[0].column;
            auto column_length = arguments[1].column;

            String pad_string;
            if (arguments.size() == 3)
            {
                auto column_pad = arguments[2].column;
                const ColumnConst * column_pad_const = checkAndGetColumnConst<ColumnString>(column_pad.get());
                chassert(column_pad_const);
                pad_string = column_pad_const->getValue<String>();
            }
            if (pad_string.empty())
                pad_string = " ";

            auto col_res = ColumnString::create();
            StringSink res_sink{*col_res, input_rows_count};

            if (const ColumnString * col = checkAndGetColumn<ColumnString>(column_string.get()))
                executeForSource(StringSource{*col}, column_length, pad_string, res_sink);
            else if (const ColumnFixedString * col_fixed = checkAndGetColumn<ColumnFixedString>(column_string.get()))
                executeForSource(FixedStringSource{*col_fixed}, column_length, pad_string, res_sink);
            else if (const ColumnConst * col_const = checkAndGetColumnConst<ColumnString>(column_string.get()))
                executeForSource(ConstSource<StringSource>{*col_const}, column_length, pad_string, res_sink);
            else if (const ColumnConst * col_const_fixed = checkAndGetColumnConst<ColumnFixedString>(column_string.get()))
                executeForSource(ConstSource<FixedStringSource>{*col_const_fixed}, column_length, pad_string, res_sink);
            else
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Illegal column {}, first argument of function {} must be a String or FixedString",
                    arguments[0].column->getName(),
                    getName());

            return col_res;
        }

    private:
        template <typename SourceStrings>
        ALWAYS_INLINE void executeForSource(SourceStrings && strings, const ColumnPtr & column_length, const String & pad_string, StringSink & res_sink) const
        {
            const auto & chars = strings.getElements();
            bool is_actually_utf8 = is_utf8
                && !(isAllASCII(reinterpret_cast<const UInt8 *>(pad_string.data()), pad_string.size())
                    && isAllASCII(chars.data(), chars.size()));

            if (!is_actually_utf8)
            {
                PaddingChars<false> padding_chars{pad_string};
                if (const auto * col_const = checkAndGetColumn<ColumnConst>(column_length.get()))
                    executeForSourceAndLength<false>(std::forward<SourceStrings>(strings), ConstSource<GenericValueSource>{*col_const}, padding_chars, res_sink);
                else
                    executeForSourceAndLength<false>(std::forward<SourceStrings>(strings), GenericValueSource{*column_length}, padding_chars, res_sink);
            }
            else
            {
                PaddingChars<true> padding_chars{pad_string};
                if (const auto * col_const = checkAndGetColumn<ColumnConst>(column_length.get()))
                    executeForSourceAndLength<true>(std::forward<SourceStrings>(strings), ConstSource<GenericValueSource>{*col_const}, padding_chars, res_sink);
                else
                    executeForSourceAndLength<true>(std::forward<SourceStrings>(strings), GenericValueSource{*column_length}, padding_chars, res_sink);
            }
        }

        template <bool is_actually_utf8, typename SourceStrings, typename SourceLengths>
        void executeForSourceAndLength(
            SourceStrings && strings,
            SourceLengths && lengths,
            const PaddingChars<is_actually_utf8> & padding_chars,
            StringSink & res_sink) const
        {
            if (is_right_pad)
                executePad<true>(std::forward<SourceStrings>(strings), std::forward<SourceLengths>(lengths), padding_chars, res_sink);
            else
                executePad<false>(std::forward<SourceStrings>(strings), std::forward<SourceLengths>(lengths), padding_chars, res_sink);
        }

        template <bool is_right_pad_, bool is_actually_utf8, typename SourceStrings, typename SourceLengths>
        static void executePad(
            SourceStrings && strings,
            SourceLengths && lengths,
            const PaddingChars<is_actually_utf8> & padding_chars,
            StringSink & res_sink)
        {
            bool is_const_new_length = lengths.isConst();
            ssize_t new_length = 0;

            /// Insert padding characters to each string from `strings`, write the result strings into `res_sink`.
            /// If for some input string its current length is greater than the specified new length then that string
            /// will be trimmed to the specified new length instead of padding.
            for (; !res_sink.isEnd(); res_sink.next(), strings.next(), nextLength(lengths))
            {
                auto str = strings.getWhole();
                ssize_t current_length = getLengthOfSlice<is_actually_utf8>(str);

                if (!res_sink.rowNum() || !is_const_new_length)
                {
                    /// If `is_const_new_length` is true we can get and check the new length only once.
                    auto new_length_slice = lengths.getWhole();
                    new_length = getPaddedLength(*new_length_slice.elements, new_length_slice.position);
                    if (is_const_new_length)
                    {
                        size_t rows_count = res_sink.offsets.size();
                        res_sink.reserve(new_length * rows_count);
                    }
                }

                if (new_length == current_length)
                {
                    writeSlice(str, res_sink);
                }
                else if (new_length < current_length)
                {
                    str = removeSuffixFromSlice<is_actually_utf8>(str, current_length - new_length);
                    writeSlice(str, res_sink);
                }
                else if (new_length > current_length)
                {
                    if constexpr (!is_right_pad_)
                        padding_chars.appendTo(res_sink, new_length - current_length);

                    writeSlice(str, res_sink);

                    if constexpr (is_right_pad_)
                        padding_chars.appendTo(res_sink, new_length - current_length);
                }
            }
        }

        template <typename SourceLengths>
        ALWAYS_INLINE static void nextLength(SourceLengths & lengths)
        {
            if constexpr (!std::is_same_v<std::decay_t<SourceLengths>, ConstSource<GenericValueSource>>)
                lengths.next();
        }

        const char * const function_name;
        const bool is_right_pad;
        const bool is_utf8;
    };
}

REGISTER_FUNCTION(PadString)
{
    FunctionDocumentation::Description description_left = R"(
Pads a string from the left with spaces or with a specified string (multiple times, if needed) until the resulting string reaches the specified `length`.
)";
    FunctionDocumentation::Syntax syntax_left = "leftPad(string, length[, pad_string])";
    FunctionDocumentation::Arguments arguments_left = {
        {"string", "Input string that should be padded.", {"String"}},
        {"length", "The length of the resulting string. If the value is smaller than the input string length, then the input string is shortened to `length` characters.", {"(U)Int*"}},
        {"pad_string", "Optional. The string to pad the input string with. If not specified, then the input string is padded with spaces.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_left = {"Returns a left-padded string of the given length.", {"String"}};
    FunctionDocumentation::Examples examples_left = {
    {
        "Usage example",
        "SELECT leftPad('abc', 7, '*'), leftPad('def', 7)",
        R"(
┌─leftPad('abc', 7, '*')─┬─leftPad('def', 7)─┐
│ ****abc                │     def           │
└────────────────────────┴───────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 8};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::String;
    FunctionDocumentation documentation_left = {description_left, syntax_left, arguments_left, {}, returned_value_left, examples_left, introduced_in, category};

    FunctionDocumentation::Description description_left_utf8 = R"(
Pads a UTF8 string from the left with spaces or a specified string (multiple times, if needed) until the resulting string reaches the given length.
Unlike [`leftPad`](#leftPad) which measures the string length in bytes, the string length is measured in code points.
)";
    FunctionDocumentation::Syntax syntax_left_utf8 = "leftPadUTF8(string, length[, pad_string])";
    FunctionDocumentation::Examples examples_left_utf8 = {
    {
        "Usage example",
        "SELECT leftPadUTF8('абвг', 7, '*'), leftPadUTF8('дежз', 7)",
        R"(
┌─leftPadUTF8('абвг', 7, '*')─┬─leftPadUTF8('дежз', 7)─┐
│ ***абвг                     │    дежз                │
└─────────────────────────────┴────────────────────────┘
        )"
    }
    };
    FunctionDocumentation documentation_left_utf8 = {description_left_utf8, syntax_left_utf8, arguments_left, {}, returned_value_left, examples_left_utf8, introduced_in, category};

    FunctionDocumentation::Description description_right = R"(
Pads a string from the right with spaces or with a specified string (multiple times, if needed) until the resulting string reaches the specified `length`.
)";
    FunctionDocumentation::Syntax syntax_right = "rightPad(string, length[, pad_string])";
    FunctionDocumentation::ReturnedValue returned_value_right = {"Returns a right-padded string of the given length.", {"String"}};
    FunctionDocumentation::Examples examples_right = {
    {
        "Usage example",
        "SELECT rightPad('abc', 7, '*'), rightPad('abc', 7)",
        R"(
┌─rightPad('abc', 7, '*')─┬─rightPad('abc', 7)─┐
│ abc****                 │ abc                │
└─────────────────────────┴────────────────────┘
        )"
    }
    };
    FunctionDocumentation documentation_right = {description_right, syntax_right, arguments_left, {}, returned_value_right, examples_right, introduced_in, category};

    FunctionDocumentation::Description description_right_utf8 = R"(
Pads the string from the right with spaces or a specified string (multiple times, if needed) until the resulting string reaches the given length.
Unlike [`rightPad`](#rightPad) which measures the string length in bytes, the string length is measured in code points.
)";
    FunctionDocumentation::Syntax syntax_right_utf8 = "rightPadUTF8(string, length[, pad_string])";
    FunctionDocumentation::ReturnedValue returned_value_right_utf8 = {"Returns a right-padded string of the given length.", {"String"}};
    FunctionDocumentation::Examples examples_right_utf8 = {
    {
        "Usage example",
        "SELECT rightPadUTF8('абвг', 7, '*'), rightPadUTF8('абвг', 7)",
        R"(
┌─rightPadUTF8('абвг', 7, '*')─┬─rightPadUTF8('абвг', 7)─┐
│ абвг***                      │ абвг                    │
└──────────────────────────────┴─────────────────────────┘
        )"}
    };
    FunctionDocumentation documentation_right_utf8 = {description_right_utf8, syntax_right_utf8, arguments_left, {}, returned_value_right_utf8, examples_right_utf8, introduced_in, category};

    factory.registerFunction("leftPad", [](ContextPtr){ return FunctionPadString::create("leftPad", false, false); }, documentation_left);
    factory.registerFunction("leftPadUTF8", [](ContextPtr){ return FunctionPadString::create("leftPadUTF8", false, true); }, documentation_left_utf8);
    factory.registerFunction("rightPad", [](ContextPtr){ return FunctionPadString::create("rightPad", true, false); }, documentation_right);
    factory.registerFunction("rightPadUTF8", [](ContextPtr){ return FunctionPadString::create("rightPadUTF8", true, true); }, documentation_right_utf8);

    factory.registerAlias("lpad", "leftPad", FunctionFactory::Case::Insensitive);
    factory.registerAlias("rpad", "rightPad", FunctionFactory::Case::Insensitive);
}

}
