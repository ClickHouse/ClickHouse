#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnStringHelpers.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatSettings.h>
#include <Core/Settings.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionResultSetting.h>
#include <Functions/IFunction.h>
#include <Functions/formatString.h>
#include <IO/WriteHelpers.h>


namespace DB
{
namespace Setting
{
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
extern const int ILLEGAL_COLUMN;
}

namespace
{

class ConcatWithSeparatorImpl final : public IFunction
{
public:
    /// `session_timezone`: a time without an explicit time zone is written as text in the time zone of the session.
    static constexpr FunctionResultSetting result_settings[] = {Setting::session_timezone};

    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & /*result_type*/) const override
    {
        return defaultTextResultDependsOnSetting(setting, arguments);
    }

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
    /// `session_timezone`: a time without an explicit time zone is written as text in the time zone of the session.
    static constexpr FunctionResultSetting result_settings[] = {Setting::session_timezone};

    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & /*result_type*/) const override
    {
        return defaultTextResultDependsOnSetting(setting, arguments);
    }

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

        struct Value
        {
            const IColumn * column;
            SerializationPtr serialization;
            bool is_constant;
        };

        VectorWithMemoryTracking<Value> values;
        values.reserve(arguments.size() - 1);
        bool all_constant = true;
        for (size_t i = 1; i < arguments.size(); ++i)
        {
            const auto & argument = arguments[i];
            const auto * constant = checkAndGetColumn<ColumnConst>(argument.column.get());
            const bool is_string = isStringOrFixedString(removeNullable(argument.type));
            values.push_back({
                constant ? &constant->getDataColumn() : argument.column.get(),
                is_string ? nullptr : argument.type->getDefaultSerialization(),
                constant != nullptr});
            all_constant &= constant != nullptr;
        }

        const size_t rows_to_write = all_constant ? 1 : input_rows_count;
        auto strings = ColumnString::create();
        ColumnStringHelpers::WriteHelper<ColumnString> writer(*strings, rows_to_write);
        auto & buffer = writer.getWriteBuffer();
        const FormatSettings format_settings;

        for (size_t row = 0; row < rows_to_write; ++row)
        {
            bool has_value = false;
            for (const auto & value : values)
            {
                const size_t value_row = value.is_constant ? 0 : row;
                if (value.column->isNullAt(value_row))
                    continue;

                if (has_value)
                    writeString(separator, buffer);
                has_value = true;

                if (value.serialization)
                    value.serialization->serializeText(*value.column, value_row, buffer, format_settings);
                else
                    writeString(value.column->getDataAt(value_row), buffer);
            }
            writer.finishRow();
        }
        writer.finalize();

        ColumnPtr result = std::move(strings);
        if (result_type->isNullable())
            result = makeNullable(result);
        if (all_constant)
            result = ColumnConst::create(std::move(result), input_rows_count);
        return result;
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

    factory.registerFunction("concatWithSeparator", [](ContextPtr ctx){ return ConcatWithSeparatorImpl::create(ctx, "concatWithSeparator", false); }, documentation,
        FunctionFactory::Case::Sensitive, ConcatWithSeparatorImpl::result_settings);
    factory.registerFunction("concatWithSeparatorAssumeInjective", [](ContextPtr ctx){ return ConcatWithSeparatorImpl::create(ctx, "concatWithSeparatorAssumeInjective", true); }, documentation_injective,
        FunctionFactory::Case::Sensitive, ConcatWithSeparatorImpl::result_settings);
    factory.registerFunction<ConcatWithSeparatorIgnoreNullsImpl>(documentation_ignore_nulls);

    /// Compatibility with Spark and MySQL:
    factory.registerAlias("concat_ws", "concatWithSeparator", FunctionFactory::Case::Insensitive);
}

}
