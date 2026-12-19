#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnStringHelpers.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/memcpySmall.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatSettings.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/formatString.h>
#include <IO/WriteHelpers.h>
#include <base/arithmeticOverflow.h>


namespace DB
{
namespace ErrorCodes
{
extern const int ILLEGAL_COLUMN;
extern const int TOO_LARGE_STRING_SIZE;
}

namespace
{

class ConcatWithSeparatorImpl final : public IFunction
{
public:
    ConcatWithSeparatorImpl(ContextPtr context_, const char * name_, bool is_injective_)
        : context(context_), function_name(name_), injective(is_injective_) {}

    static FunctionPtr create(ContextPtr context, const char * name, bool is_injective)
    {
        return std::make_shared<ConcatWithSeparatorImpl>(context, name, is_injective);
    }

    [[nodiscard]] String getName() const override { return function_name; }

    [[nodiscard]] bool isVariadic() const override { return true; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool isInjective(const ColumnsWithTypeAndName &) const override { return injective; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(StringOrFixedString, [Any], ...) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        chassert(!arguments.empty());
        if (arguments.size() == 1)
            return result_type->createColumnConstWithDefaultValue(input_rows_count);

        auto col_res = ColumnString::create();
        col_res->reserve(input_rows_count);

        const ColumnConst * col_sep = checkAndGetColumnConstStringOrFixedString(arguments[0].column.get());
        if (!col_sep)
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of first argument of function {}. Must be a constant String.",
                arguments[0].column->getName(),
                getName());
        String sep_str = col_sep->getValue<String>();

        const size_t num_exprs = arguments.size() - 1;
        const size_t num_args = 2 * num_exprs - 1;

        VectorWithMemoryTracking<std::optional<ColumnString::CharsView>> data(num_args);
        VectorWithMemoryTracking<std::optional<ColumnString::OffsetsView>> offsets(num_args);
        VectorWithMemoryTracking<size_t> fixed_string_sizes(num_args);
        VectorWithMemoryTracking<std::optional<String>> constant_strings(num_args);
        VectorWithMemoryTracking<ColumnString::MutablePtr> converted_col_ptrs(num_args);

        bool has_column_string = false;
        bool has_column_fixed_string = false;

        for (size_t i = 0; i < num_exprs; ++i)
        {
            if (i != 0)
                constant_strings[2 * i - 1] = sep_str;

            const ColumnPtr & column = arguments[i + 1].column;
            if (const ColumnString * col = checkAndGetColumn<ColumnString>(column.get()))
            {
                chassert(col->size() == input_rows_count);

                has_column_string = true;
                data[2 * i] = col->getChars();
                offsets[2 * i] = col->getOffsets();
            }
            else if (const ColumnFixedString * fixed_col = checkAndGetColumn<ColumnFixedString>(column.get()))
            {
                chassert(fixed_col->size() == input_rows_count);

                has_column_fixed_string = true;
                data[2 * i] = fixed_col->getChars();
                fixed_string_sizes[2 * i] = fixed_col->getN();
            }
            else if (const ColumnConst * const_col = checkAndGetColumnConstStringOrFixedString(column.get()))
            {
                constant_strings[2 * i] = const_col->getValue<String>();
            }
            else if (const auto * const_col_any = checkAndGetColumn<ColumnConst>(column.get()))
            {
                WriteBufferFromOwnString buf;
                FormatSettings format_settings;
                auto serialization = arguments[i + 1].type->getDefaultSerialization();

                const auto & nested = const_col_any->getDataColumn();
                serialization->serializeText(nested, 0, buf, format_settings);

                constant_strings[2 * i] = buf.str();
            }
            else
            {
                /// A non-String/non-FixedString-type argument: use the default serialization to convert it to String.
                auto full_column = column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();

                chassert(full_column->size() == input_rows_count);

                auto serialization = arguments[i +1].type->getDefaultSerialization();
                auto converted_col_str = ColumnString::create();
                ColumnStringHelpers::WriteHelper<ColumnString> write_helper(*converted_col_str, input_rows_count);
                auto & write_buffer = write_helper.getWriteBuffer();
                FormatSettings format_settings;
                for (size_t row = 0; row < input_rows_count; ++row)
                {
                    serialization->serializeText(*full_column, row, write_buffer, format_settings);
                    write_helper.finishRow();
                }
                write_helper.finalize();

                /// Keep the pointer alive
                converted_col_ptrs[i] = std::move(converted_col_str);

                /// Same as the normal `ColumnString` branch
                has_column_string = true;
                data[2 * i] = converted_col_ptrs[i]->getChars();
                offsets[2 * i] = converted_col_ptrs[i]->getOffsets();
            }
        }

        String pattern;
        pattern.reserve(num_args * 2);
        for (size_t i = 0; i < num_args; ++i)
            pattern += "{}";

        FormatStringImpl::formatExecute(
            has_column_string,
            has_column_fixed_string,
            std::move(pattern),
            data,
            offsets,
            fixed_string_sizes,
            constant_strings,
            col_res->getChars(),
            col_res->getOffsets(),
            input_rows_count);
        return std::move(col_res);
    }

private:
    ContextWeakPtr context;
    const char * function_name;
    bool injective;
};

class ConcatWithSeparatorIgnoreNullsImpl final : public IFunction
{
public:
    static constexpr auto name = "concatWithSeparatorIgnoreNulls";

    static FunctionPtr create(ContextPtr) { return std::make_shared<ConcatWithSeparatorIgnoreNullsImpl>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool canBeExecutedOnLowCardinalityDictionary() const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(S : MaybeNullable(StringOrFixedString) | NULL, [Any], ...) -> selectIf(anyNullable(S), Nullable(String), String)";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const auto * separator_column = checkAndGetColumn<ColumnConst>(arguments.front().column.get());
        if (!separator_column)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "The first argument of function {} must be a constant separator", getName());

        if (input_rows_count == 0)
            return result_type->createColumn();

        if (separator_column->isNullAt(0))
            return result_type->createColumnConstWithDefaultValue(input_rows_count);

        const auto separator = separator_column->getDataAt(0);

        const FormatSettings format_settings;
        VectorWithMemoryTracking<PreparedValue> values;
        values.reserve(arguments.size() - 1);
        bool all_constant = true;
        for (size_t i = 1; i < arguments.size(); ++i)
        {
            const auto & argument = arguments[i];
            all_constant &= isColumnConst(*argument.column);
            if (auto value = prepareValue(argument, format_settings))
                values.push_back(std::move(*value));
        }

        const size_t rows_to_write = all_constant ? 1 : input_rows_count;
        const auto expected_chars = exactOutputSize(values, rows_to_write, separator.size());
        auto strings = ColumnString::create();
        if (expected_chars && *expected_chars == 0)
        {
            strings->getOffsets().resize_fill(rows_to_write);
        }
        else if (expected_chars)
        {
            Writer writer(*strings, rows_to_write, *expected_chars);
            writeRows<true>(writer, values, separator, rows_to_write, format_settings);
        }
        else
        {
            Writer writer(*strings, rows_to_write);
            writeRows<false>(writer, values, separator, rows_to_write, format_settings);
        }

        ColumnPtr result = std::move(strings);
        if (result_type->isNullable())
            result = makeNullable(result);
        if (all_constant)
            result = ColumnConst::create(std::move(result), input_rows_count);
        return result;
    }

private:
    struct PreparedValue
    {
        enum class Kind : uint8_t
        {
            Constant,
            SerializedConstant,
            String,
            FixedString,
            Generic,
        };

        Kind kind = Kind::Generic;
        bool use_generic_null_check = false;
        ColumnPtr column;
        SerializationPtr serialization;
        std::optional<NullMapView> null_map;
        const ColumnString * string_column = nullptr;
        const ColumnFixedString * fixed_string_column = nullptr;
        std::string_view constant_bytes;
        StringWithMemoryTracking serialized_constant;

        [[nodiscard]] std::string_view getConstantBytes() const
        {
            chassert(kind == Kind::Constant || kind == Kind::SerializedConstant);
            return kind == Kind::Constant ? constant_bytes : std::string_view(serialized_constant);
        }
    };

    using Writer = ColumnStringHelpers::WriteHelper<ColumnString>;

    template <bool exact>
    static void writePaddedBytes(WriteBuffer & buffer, std::string_view bytes)
    {
        if constexpr (exact)
        {
            if (bytes.size() <= 16)
            {
                /// Both character arrays are padded and the exact size accounts for every value.
                chassert(bytes.size() <= buffer.available());
                memcpySmallAllowReadWriteOverflow15(buffer.position(), bytes.data(), bytes.size());
                buffer.position() += bytes.size();
                return;
            }
        }
        writeString(bytes, buffer);
    }

    template <bool exact>
    static void writeRows(
        Writer & writer,
        const VectorWithMemoryTracking<PreparedValue> & values,
        std::string_view separator,
        size_t rows,
        const FormatSettings & format_settings)
    {
        auto & buffer = writer.getWriteBuffer();
        for (size_t row = 0; row < rows; ++row)
        {
            bool has_value = false;
            for (const auto & value : values)
            {
                if constexpr (!exact)
                {
                    if (value.null_map && (*value.null_map)[row])
                        continue;
                    if (value.use_generic_null_check && value.column->isNullAt(row))
                        continue;
                }

                if (has_value)
                {
                    if (separator.size() == 1)
                        buffer.write(separator.front());
                    else
                        writeString(separator, buffer);
                }
                has_value = true;

                switch (value.kind)
                {
                    case PreparedValue::Kind::Constant:
                    case PreparedValue::Kind::SerializedConstant:
                        writeString(value.getConstantBytes(), buffer);
                        break;
                    case PreparedValue::Kind::String:
                        writePaddedBytes<exact>(buffer, value.string_column->getDataAt(row));
                        break;
                    case PreparedValue::Kind::FixedString:
                        writePaddedBytes<exact>(buffer, value.fixed_string_column->getDataAt(row));
                        break;
                    case PreparedValue::Kind::Generic:
                        if constexpr (!exact)
                        {
                            if (value.serialization)
                                value.serialization->serializeText(*value.column, row, buffer, format_settings);
                            else
                                writeString(value.column->getDataAt(row), buffer);
                        }
                        break;
                }
            }
            writer.finishRow();
        }
        writer.finalize();
    }

    static std::optional<PreparedValue> prepareValue(const ColumnWithTypeAndName & argument, const FormatSettings & format_settings)
    {
        PreparedValue value;
        value.column = argument.column;
        const auto type = removeNullable(argument.type);
        if (const auto * constant = checkAndGetColumn<ColumnConst>(argument.column.get()))
        {
            if (constant->isNullAt(0))
                return std::nullopt;

            if (isStringOrFixedString(type))
            {
                value.kind = PreparedValue::Kind::Constant;
                value.constant_bytes = constant->getDataAt(0);
            }
            else
            {
                value.kind = PreparedValue::Kind::SerializedConstant;
                WriteBufferFromVector<StringWithMemoryTracking> buffer(value.serialized_constant);
                argument.type->getDefaultSerialization()->serializeText(constant->getDataColumn(), 0, buffer, format_settings);
                buffer.finalize();
            }
            return value;
        }

        const IColumn * data = value.column.get();
        const auto * nullable = checkAndGetColumn<ColumnNullable>(data);
        if (nullable)
            data = &nullable->getNestedColumn();

        if (isString(type))
        {
            if (const auto * strings = checkAndGetColumn<ColumnString>(data))
            {
                value.kind = PreparedValue::Kind::String;
                value.string_column = strings;
            }
        }
        else if (isFixedString(type))
        {
            if (const auto * strings = checkAndGetColumn<ColumnFixedString>(data))
            {
                value.kind = PreparedValue::Kind::FixedString;
                value.fixed_string_column = strings;
            }
        }
        else
        {
            value.serialization = argument.type->getDefaultSerialization();
        }

        if (nullable)
            value.null_map = nullable->tryGetNullMapData();
        value.use_generic_null_check = value.kind == PreparedValue::Kind::Generic && !nullable;

        return value;
    }

    static std::optional<size_t> exactOutputSize(
        const VectorWithMemoryTracking<PreparedValue> & values, size_t rows, size_t separator_size)
    {
        size_t column_bytes = 0;
        size_t constant_bytes = 0;
        for (const auto & value : values)
        {
            if (value.null_map || value.kind == PreparedValue::Kind::Generic)
                return std::nullopt;
        }

        for (const auto & value : values)
        {
            if (value.string_column || value.fixed_string_column)
            {
                const size_t size = value.string_column
                    ? value.string_column->getChars().size()
                    : value.fixed_string_column->getChars().size();
                if (common::addOverflow(column_bytes, size, column_bytes))
                    throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string column");
            }
            else
            {
                if (common::addOverflow(constant_bytes, value.getConstantBytes().size(), constant_bytes))
                    throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string column");
            }
        }

        const size_t separator_count = values.empty() ? 0 : values.size() - 1;
        size_t separator_bytes = 0;
        size_t repeated_bytes = 0;
        size_t total_bytes = 0;
        if (common::mulOverflow(separator_count, separator_size, separator_bytes)
            || common::addOverflow(constant_bytes, separator_bytes, repeated_bytes)
            || common::mulOverflow(rows, repeated_bytes, repeated_bytes)
            || common::addOverflow(column_bytes, repeated_bytes, total_bytes))
            throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string column");

        return total_bytes;
    }
};

}

REGISTER_FUNCTION(ConcatWithSeparator)
{
    FunctionDocumentation::Description description = R"(
Concatenates the provided strings, separating them by the specified separator.
)";
    FunctionDocumentation::Syntax syntax = "concatWithSeparator(sep[, exp1, exp2, ...])";
    FunctionDocumentation::Arguments arguments = {
        {"sep", "The separator to use.", {"const String", "const FixedString"}},
        {"exp1, exp2, ...", "Expression to be concatenated. Arguments which are not of type `String` or `FixedString` are converted to strings using their default serialization. As this decreases performance, it is not recommended to use non-String/FixedString arguments.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the String created by concatenating the arguments. If any of the argument values is `NULL`, the function returns `NULL`.",
        {"String"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        "SELECT concatWithSeparator('a', '1', '2', '3', '4')",
        R"(
┌─concatWithSeparator('a', '1', '2', '3', '4')─┐
│ 1a2a3a4                                      │
└──────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {22, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::String;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    FunctionDocumentation::Description description_injective = R"(
Like [`concatWithSeparator`](#concatWithSeparator) but assumes that `concatWithSeparator(sep[,exp1, exp2, ... ]) → result` is injective.
A function is called injective if it returns different results for different arguments.

Can be used for optimization of `GROUP BY`.
)";
    FunctionDocumentation::Syntax syntax_injective = "concatWithSeparatorAssumeInjective(sep[, exp1, exp2, ... ])";
    FunctionDocumentation::Arguments arguments_injective = {
        {"sep", "The separator to use.", {"const String", "const FixedString"}},
        {"exp1, exp2, ...", "Expression to be concatenated. Arguments which are not of type `String` or `FixedString` are converted to strings using their default serialization. As this decreases performance, it is not recommended to use non-String/FixedString arguments.", {"String", "FixedString"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_injective = {
        "Returns the String created by concatenating the arguments. If any of the argument values is `NULL`, the function returns `NULL`.",
        {"String"}
    };
    FunctionDocumentation::Examples examples_injective = {
    {
        "Usage example",
        R"(
CREATE TABLE user_data (
user_id UInt32,
first_name String,
last_name String,
score UInt32
)
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO user_data VALUES
(1, 'John', 'Doe', 100),
(2, 'Jane', 'Smith', 150),
(3, 'John', 'Wilson', 120),
(4, 'Jane', 'Smith', 90);

SELECT
    concatWithSeparatorAssumeInjective('-', first_name, last_name) as full_name,
    sum(score) as total_score
FROM user_data
GROUP BY concatWithSeparatorAssumeInjective('-', first_name, last_name)
ORDER BY full_name;
        )",
        R"(
┌─full_name───┬─total_score─┐
│ Jane-Smith  │         240 │
│ John-Doe    │         100 │
│ John-Wilson │         120 │
└─────────────┴─────────────┘
        )"
    }
    };
    FunctionDocumentation documentation_injective = {description_injective, syntax_injective, arguments_injective, {}, returned_value_injective, examples_injective, introduced_in, category};

    FunctionDocumentation documentation_ignore_nulls = {
        .description = R"(
Concatenates the values in order with a constant separator, skipping top-level `NULL` values.
Empty strings are kept. If no values are supplied or all values are `NULL`, a non-`NULL` separator yields `''`.
Values of types other than `String` and `FixedString` are converted to strings using their default text serialization.
)",
        .syntax = "concatWithSeparatorIgnoreNulls(separator[, value1, value2, ...])",
        .arguments = {
            {"separator", "A constant `String` or `FixedString`, including nullable and low-cardinality forms, or the `NULL` literal.",
                {"String", "FixedString", "Nullable(String)", "Nullable(FixedString)", "LowCardinality", "NULL"}},
            {"value1, value2, ...", "Values to concatenate.", {"Any"}}
        },
        .returned_value = {
            "Returns the concatenated string. The result is `Nullable(String)` if the separator type is nullable, including the `NULL` literal, and `String` otherwise. A `NULL` separator returns `NULL`.",
            {"String", "Nullable(String)"}
        },
        .examples = {
            {"Skip null values", "SELECT concatWithSeparatorIgnoreNulls(',', 'x', NULL, 'y') AS result", "x,y"}
        },
        .introduced_in = {26, 12},
        .category = FunctionDocumentation::Category::String
    };

    factory.registerFunction("concatWithSeparator", [](ContextPtr ctx){ return ConcatWithSeparatorImpl::create(ctx, "concatWithSeparator", false); }, documentation);
    factory.registerFunction("concatWithSeparatorAssumeInjective", [](ContextPtr ctx){ return ConcatWithSeparatorImpl::create(ctx, "concatWithSeparatorAssumeInjective", true); }, documentation_injective);
    factory.registerFunction<ConcatWithSeparatorIgnoreNullsImpl>(documentation_ignore_nulls);

    /// Compatibility with Spark and MySQL:
    factory.registerAlias("concat_ws", "concatWithSeparator", FunctionFactory::Case::Insensitive);
}

}
