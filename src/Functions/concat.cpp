#include <Columns/ColumnString.h>
#include <Formats/FormatSettings.h>
#include <Columns/ColumnStringHelpers.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/GatherUtils/Algorithms.h>
#include <Functions/GatherUtils/Sinks.h>
#include <Functions/GatherUtils/Sources.h>
#include <Functions/IFunction.h>
#include <Functions/extractTimeZoneFromFunctionArguments.h>
#include <Functions/formatString.h>
#include <IO/WriteHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <ranges>

namespace DB
{

using namespace GatherUtils;

namespace
{

class ConcatImpl final : public IFunction
{
public:
    ConcatImpl(const char * name_, bool is_injective_)
        : function_name(name_), injective(is_injective_) {}

    static FunctionPtr create(ContextPtr, const char * name = "concat", bool is_injective = false)
    {
        return std::make_shared<ConcatImpl>(name, is_injective);
    }

    [[nodiscard]] String getName() const override { return function_name; }

    [[nodiscard]] bool isVariadic() const override { return true; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool isInjective(const ColumnsWithTypeAndName &) const override { return injective; }

    /// The arguments that are not strings are written with their default serializations: the text of a point in time
    /// depends on its time zone.
    [[nodiscard]] FunctionStability getStability(const ColumnsWithTypeAndName & arguments) const override
    {
        return getStabilityOfTextOfArguments(arguments);
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        /// Accept zero or at least two arguments, but not exactly one: a single argument hits the
        /// passthrough in `executeImpl` that returns the input column unchanged, which would
        /// contradict the declared `String` result type (legacy rejected it with
        /// `TOO_FEW_ARGUMENTS_FOR_FUNCTION`). The `concat` overload resolver routes a single
        /// argument to `toString` separately, so only the direct `ConcatImpl`
        /// (`concatAssumeInjective`) relies on this.
        return "() -> String OR (Any, Any, ...) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        if (arguments.empty())
        {
            auto res_data = ColumnString::create();
            res_data->insertDefault();
            return ColumnConst::create(std::move(res_data), input_rows_count);
        }
        if (arguments.size() == 1)
            return arguments[0].column;
        /// Format function is not proven to be faster for two arguments.
        /// Actually there is overhead of 2 to 5 extra instructions for each string for checking empty strings in FormatImpl.
        /// Though, benchmarks are really close, for most examples we saw executeBinary is slightly faster (0-3%).
        /// For 3 and more arguments FormatStringImpl is much faster (up to 50-60%).
        if (arguments.size() == 2)
            return executeBinary(arguments, input_rows_count);
        return executeFormatImpl(arguments, input_rows_count);
    }

private:
    const char * function_name;
    bool injective;

    [[nodiscard]] ColumnPtr executeBinary(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
    {
        const IColumn * c0 = arguments[0].column.get();
        const IColumn * c1 = arguments[1].column.get();

        const ColumnString * c0_string = checkAndGetColumn<ColumnString>(c0);
        const ColumnString * c1_string = checkAndGetColumn<ColumnString>(c1);
        const ColumnConst * c0_const_string = checkAndGetColumnConst<ColumnString>(c0);
        const ColumnConst * c1_const_string = checkAndGetColumnConst<ColumnString>(c1);

        auto col_res = ColumnString::create();

        if (c0_string && c1_string)
            concat(StringSource(*c0_string), StringSource(*c1_string), StringSink(*col_res, c0->size()));
        else if (c0_string && c1_const_string)
            concat(StringSource(*c0_string), ConstSource<StringSource>(*c1_const_string), StringSink(*col_res, c0->size()));
        else if (c0_const_string && c1_string)
            concat(ConstSource<StringSource>(*c0_const_string), StringSource(*c1_string), StringSink(*col_res, c0->size()));
        else
        {
            /// Fallback: use generic implementation for not very important cases.
            return executeFormatImpl(arguments, input_rows_count);
        }

        return col_res;
    }

    [[nodiscard]] ColumnPtr executeFormatImpl(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
    {
        const size_t num_arguments = arguments.size();
        chassert(num_arguments >= 2);

        auto col_res = ColumnString::create();
        VectorWithMemoryTracking<std::optional<ColumnString::CharsView>> data(num_arguments);
        VectorWithMemoryTracking<std::optional<ColumnString::OffsetsView>> offsets(num_arguments);
        VectorWithMemoryTracking<size_t> fixed_string_sizes(num_arguments);
        VectorWithMemoryTracking<std::optional<String>> constant_strings(num_arguments);
        VectorWithMemoryTracking<ColumnString::MutablePtr> converted_col_ptrs(num_arguments);
        bool has_column_string = false;
        bool has_column_fixed_string = false;
        for (size_t i = 0; i < num_arguments; ++i)
        {
            const ColumnPtr & column = arguments[i].column;
            if (const ColumnString * col = checkAndGetColumn<ColumnString>(column.get()))
            {
                has_column_string = true;
                data[i] = col->getChars();
                offsets[i] = col->getOffsets();
            }
            else if (const ColumnFixedString * fixed_col = checkAndGetColumn<ColumnFixedString>(column.get()))
            {
                has_column_fixed_string = true;
                data[i] = fixed_col->getChars();
                fixed_string_sizes[i] = fixed_col->getN();
            }
            else if (const ColumnConst * const_col = checkAndGetColumnConstStringOrFixedString(column.get()))
            {
                constant_strings[i] = const_col->getValue<String>();
            }
            else
            {
                /// A non-String/non-FixedString-type argument: use the default serialization to convert it to String.
                auto full_column = column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
                auto serialization = arguments[i].type->getDefaultSerialization();
                auto converted_col_str = ColumnString::create();
                ColumnStringHelpers::WriteHelper<ColumnString> write_helper(*converted_col_str, column->size());
                auto & write_buffer = write_helper.getWriteBuffer();
                FormatSettings format_settings;
                for (size_t row = 0; row < column->size(); ++row)
                {
                    serialization->serializeText(*full_column, row, write_buffer, format_settings);
                    write_helper.finishRow();
                }
                write_helper.finalize();

                /// Keep the pointer alive
                converted_col_ptrs[i] = std::move(converted_col_str);

                /// Same as the normal `ColumnString` branch
                has_column_string = true;
                data[i] = converted_col_ptrs[i]->getChars();
                offsets[i] = converted_col_ptrs[i]->getOffsets();
            }
        }

        String pattern;
        pattern.reserve(2 * num_arguments);

        for (size_t i = 0; i < num_arguments; ++i)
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

        return col_res;
    }
};


/// Works with arrays via `arrayConcat`, maps via `mapConcat`, and tuples via `tupleConcat`.
/// Additionally, allows concatenation of arbitrary types that can be cast to string using the corresponding default serialization.
class ConcatOverloadResolver final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = "concat";
    static FunctionOverloadResolverPtr create(ContextPtr context) { return std::make_unique<ConcatOverloadResolver>(context); }

    explicit ConcatOverloadResolver(ContextPtr context_)
        : to_string(FunctionFactory::instance().getImpl("toString", context_))
        , array_concat(FunctionFactory::instance().getImpl("arrayConcat", context_))
        , map_concat(FunctionFactory::instance().getImpl("mapConcat", context_))
        , tuple_concat(FunctionFactory::instance().getImpl("tupleConcat", context_))
    {
    }

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 0; }
    bool isVariadic() const override { return true; }

    bool isInjective(const ColumnsWithTypeAndName & arguments) const override
    {
        /// When called with a single argument, concat delegates to toString, so the claim has to be
        /// the one toString makes: it depends on the argument type, because rendering a date-time in a
        /// time zone that has a UTC offset transition maps two distinct instants onto one string.
        return arguments.size() == 1 && to_string->isInjective(arguments);
    }

    /// The stability of the function that `buildImpl` chooses for the arguments.
    FunctionStability getStability(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.empty())
            return to_string->getStability({}) | getStabilityOfTextOfArguments({});
        if (arguments.size() == 1)
            return to_string->getStability(arguments);
        if (std::ranges::all_of(arguments, [](const auto & elem) { return isArray(elem.type); }))
            return array_concat->getStability(arguments);
        if (std::ranges::all_of(arguments, [](const auto & elem) { return isMap(elem.type); }))
            return map_concat->getStability(arguments);
        if (std::ranges::all_of(arguments, [](const auto & elem) { return isTuple(elem.type); }))
            return tuple_concat->getStability(arguments);
        return getStabilityOfTextOfArguments(arguments);
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        if (arguments.size() == 1)
            return to_string->build(arguments);
        if (!arguments.empty() && std::ranges::all_of(arguments, [](const auto & elem) { return isArray(elem.type); }))
            return array_concat->build(arguments);
        if (!arguments.empty() && std::ranges::all_of(arguments, [](const auto & elem) { return isMap(elem.type); }))
            return map_concat->build(arguments);
        if (!arguments.empty() && std::ranges::all_of(arguments, [](const auto & elem) { return isTuple(elem.type); }))
            return tuple_concat->build(arguments);
        return std::make_unique<FunctionToFunctionBaseAdaptor>(
            ConcatImpl::create(nullptr),
            DataTypes{std::from_range_t{}, arguments | std::views::transform([](auto & elem) { return elem.type; })},
            return_type);
    }

    String getSignatureString() const override
    {
        /// We always return String from concat, even if arguments were fixed strings.
        return "([Any], ...) -> String";
    }

    DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

private:
    FunctionOverloadResolverPtr to_string;
    FunctionOverloadResolverPtr array_concat;
    FunctionOverloadResolverPtr map_concat;
    FunctionOverloadResolverPtr tuple_concat;
};

}

REGISTER_FUNCTION(Concat)
{
    FunctionDocumentation::Description description = R"(
Concatenates the given arguments.

Arguments which are not of types [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) are converted to strings using their default serialization.
As this decreases performance, it is not recommended to use non-String/FixedString arguments.
)";
    FunctionDocumentation::Syntax syntax = "concat([s1, s2, ...])";
    FunctionDocumentation::Arguments arguments = {
        {"s1, s2, ...", "Any number of values of arbitrary type.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the String created by concatenating the arguments. If any of arguments is `NULL`, the function returns `NULL`. If there are no arguments, it returns an empty string.",
        {"Nullable(String)"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "String concatenation",
        "SELECT concat('Hello, ', 'World!')",
        R"(
┌─concat('Hello, ', 'World!')─┐
│ Hello, World!               │
└─────────────────────────────┘
        )"
    },
    {
        "Number concatenation",
        "SELECT concat(42, 144)",
        R"(
┌─concat(42, 144)─┐
│ 42144           │
└─────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::String;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    FunctionDocumentation::Description description_injective = R"(
Like [`concat`](#concat) but assumes that `concat(s1, s2, ...) → sn` is injective,
i.e, it returns different results for different arguments.

Can be used for optimization of `GROUP BY`.
)";
    FunctionDocumentation::Syntax syntax_injective = "concatAssumeInjective([s1, s2, ...])";
    FunctionDocumentation::Arguments arguments_injective = {
        {"s1, s2, ...", "Any number of values of arbitrary type.", {"String", "FixedString"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_injective = {
        "Returns the string created by concatenating the arguments. If any of argument values is `NULL`, the function returns `NULL`. If no arguments are passed, it returns an empty string.",
        {"String"}
    };
    FunctionDocumentation::Examples examples_injective = {
    {
        "Group by optimization",
        R"(
CREATE TABLE key_val (key1 String, key2 String, value UInt32) ENGINE = Memory;
INSERT INTO key_val VALUES ('Hello, ', 'World!', 1), ('Hello, ', 'World!', 2), ('Hello, ', 'World', 3);

SELECT concatAssumeInjective(key1, key2) AS key, sum(value) FROM key_val GROUP BY key ORDER BY key;
        )",
        R"(
┌─key───────────┬─sum(value)─┐
│ Hello, World  │          3 │
│ Hello, World! │          3 │
└───────────────┴────────────┘
        )"
    }
    };
    FunctionDocumentation documentation_injective = {description_injective, syntax_injective, arguments_injective, {}, returned_value_injective, examples_injective, introduced_in, category};

    factory.registerFunction<ConcatOverloadResolver>(documentation, FunctionFactory::Case::Insensitive);
    factory.registerFunction("concatAssumeInjective", [](ContextPtr ctx){ return ConcatImpl::create(ctx, "concatAssumeInjective", true); }, documentation_injective);
}

}
