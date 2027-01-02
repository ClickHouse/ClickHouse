#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Core/Settings.h>
#include <Formats/FormatSettings.h>
#include <Columns/ColumnStringHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/GatherUtils/Algorithms.h>
#include <Functions/GatherUtils/Sinks.h>
#include <Functions/GatherUtils/Sources.h>
#include <Functions/IFunction.h>
#include <Functions/extractTimeZoneFromFunctionArguments.h>
#include <Functions/formatString.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <optional>
#include <ranges>

namespace DB
{

namespace Setting
{
    extern const SettingsBool function_concat_appends_elements_to_arrays_and_tuples;
}

namespace ErrorCodes
{
    extern const int NO_COMMON_TYPE;
}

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


ColumnWithTypeAndName wrapAsElement(const ColumnWithTypeAndName & arg, bool into_array, size_t input_rows_count)
{
    DataTypePtr type = into_array ? DataTypePtr(make_intrusive<DataTypeArray>(arg.type)) : make_intrusive<DataTypeTuple>(DataTypes{arg.type});
    if (!arg.column)
        return {nullptr, type, arg.name};

    auto wrap = [into_array](const ColumnPtr & column) -> ColumnPtr
    {
        if (!into_array)
            return ColumnTuple::create(Columns{column});
        auto offsets = ColumnArray::ColumnOffsets::create(column->size());
        auto & offsets_data = offsets->getData();
        for (size_t i = 0; i < offsets_data.size(); ++i)
            offsets_data[i] = i + 1;
        return ColumnArray::create(column, std::move(offsets));
    };

    if (const auto * column_const = typeid_cast<const ColumnConst *>(arg.column.get()))
        return {ColumnConst::create(wrap(column_const->getDataColumnPtr()), input_rows_count), type, arg.name};
    return {wrap(arg.column), type, arg.name};
}

/// `concat` with a leading array (tuple): `arrayConcat` (`tupleConcat`) of the arguments, each non-array (non-tuple) one as one element.
class ConcatWithElements final : public IFunction
{
public:
    ConcatWithElements(FunctionBasePtr inner_, VectorWithMemoryTracking<bool> is_element_, bool into_array_)
        : inner(std::move(inner_)), is_element(std::move(is_element_)), into_array(into_array_) {}

    [[nodiscard]] String getName() const override { return "concat"; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// A NULL value is an element of the result, it does not make the result NULL.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    /// `inner` is built for the argument types as they are, `LowCardinality` included.
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & /*arguments*/) const override { return inner->getResultType(); }

    /// `inner` converts the arrays (the tuples) to the result type, e.g. an `Array(Date)` and an added `DateTime` to an `Array(DateTime)`.
    [[nodiscard]] FunctionStability getStability(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.empty())
            return inner->getStability({});

        ColumnsWithTypeAndName wrapped;
        wrapped.reserve(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            wrapped.push_back(is_element[i] ? wrapAsElement({nullptr, arguments[i].type, arguments[i].name}, into_array, 0) : arguments[i]);
        return inner->getStability(wrapped);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        ColumnsWithTypeAndName wrapped;
        wrapped.reserve(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            wrapped.push_back(is_element[i] ? wrapAsElement(arguments[i], into_array, input_rows_count) : arguments[i]);
        return inner->execute(wrapped, result_type, input_rows_count, /* dry_run = */ false);
    }

private:
    FunctionBasePtr inner;
    VectorWithMemoryTracking<bool> is_element;
    bool into_array;
};


/// Works with arrays via `arrayConcat`, maps via `mapConcat`, and tuples via `tupleConcat`.
/// When the first argument is an array (a tuple), the other arguments are added to it as elements.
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
        , appends_elements(context_ && context_->getSettingsRef()[Setting::function_concat_appends_elements_to_arrays_and_tuples])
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
        if (auto into_array = elementMode(arguments))
        {
            /// The arguments that are added as elements keep their values, they are not written as text.
            ColumnsWithTypeAndName wrapped;
            wrapped.reserve(arguments.size());
            for (const auto & arg : arguments)
            {
                bool is_element = *into_array ? !isArray(arg.type) : !isTuple(removeNullable(arg.type));
                wrapped.push_back(is_element ? wrapAsElement({nullptr, arg.type, arg.name}, *into_array, 0) : arg);
            }
            return (*into_array ? array_concat : tuple_concat)->getStability(wrapped);
        }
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
        if (auto into_array = elementMode(arguments))
            return buildWithElements(arguments, *into_array);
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

    /// In the element mode a later `Dynamic` or `Variant` argument is one element as it is, a NULL in it too.
    bool useDefaultImplementationForDynamicOrVariantArgument(const ColumnsWithTypeAndName & arguments, size_t argument_index) const override
    {
        return argument_index == 0 || !elementMode(arguments).has_value();
    }

private:
    /// `true` for the array mode, `false` for the tuple mode, empty when no argument is added as an element.
    std::optional<bool> elementMode(const ColumnsWithTypeAndName & arguments) const
    {
        if (!appends_elements || arguments.size() < 2)
            return {};
        if (std::ranges::all_of(arguments, [](const auto & elem) { return isArray(elem.type); })
            || std::ranges::all_of(arguments, [](const auto & elem) { return isMap(elem.type); })
            || std::ranges::all_of(arguments, [](const auto & elem) { return isTuple(elem.type); })
            || std::ranges::any_of(arguments, [](const auto & elem) { return isNothing(elem.type); }))
            return {};
        if (isArray(arguments[0].type))
            return true;
        if (isTuple(removeNullable(arguments[0].type)))
            return false;
        return {};
    }

    FunctionBasePtr buildWithElements(const ColumnsWithTypeAndName & arguments, bool into_array) const
    {
        VectorWithMemoryTracking<bool> is_element(arguments.size());
        ColumnsWithTypeAndName wrapped;
        wrapped.reserve(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            const auto & arg = arguments[i];
            is_element[i] = into_array ? !isArray(arg.type) : !isTuple(removeNullable(arg.type));
            if (!is_element[i])
                wrapped.push_back(arg);
            else if (arg.column && isColumnConst(*arg.column))
                wrapped.push_back(wrapAsElement(arg, into_array, arg.column->size()));
            else
                wrapped.push_back(wrapAsElement({nullptr, arg.type, arg.name}, into_array, 0));
        }

        FunctionBasePtr inner;
        try
        {
            inner = (into_array ? array_concat : tuple_concat)->build(wrapped);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::NO_COMMON_TYPE)
                e.addMessage(
                    "while adding the arguments of function concat that follow {} to it as its elements; to concatenate all "
                    "arguments as strings, disable the setting function_concat_appends_elements_to_arrays_and_tuples",
                    into_array ? "an array" : "a tuple");
            throw;
        }

        DataTypes argument_types;
        argument_types.reserve(arguments.size());
        for (const auto & arg : arguments)
            argument_types.push_back(arg.type);
        DataTypePtr result_type = inner->getResultType();
        return std::make_unique<FunctionToFunctionBaseAdaptor>(
            std::make_shared<ConcatWithElements>(std::move(inner), std::move(is_element), into_array),
            std::move(argument_types),
            std::move(result_type));
    }

    FunctionOverloadResolverPtr to_string;
    FunctionOverloadResolverPtr array_concat;
    FunctionOverloadResolverPtr map_concat;
    FunctionOverloadResolverPtr tuple_concat;
    bool appends_elements;
};

}

REGISTER_FUNCTION(Concat)
{
    FunctionDocumentation::Description description = R"(
Concatenates the given arguments.

Arguments which are not of types [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) are converted to strings using their default serialization.
As this decreases performance, it is not recommended to use non-String/FixedString arguments.

When there are two or more arguments and all of them are arrays, maps or tuples, they are concatenated as [`arrayConcat`](/reference/functions/regular-functions/array-functions#arrayConcat), [`mapConcat`](/reference/functions/regular-functions/tuple-map-functions#mapConcat) and [`tupleConcat`](/reference/functions/regular-functions/tuple-functions#tupleConcat) do.

Since version 27.1, when the first argument is an array or a tuple, the other arguments are added to it:

- If the first argument is an array, every other array is concatenated to it, and every other value becomes one element.
- If the first argument is a tuple, every other tuple is concatenated to it, and every other value becomes one element.

The elements added to an array must have a common supertype with the elements of the arrays.
With the setting [`function_concat_appends_elements_to_arrays_and_tuples`](/reference/settings/session-settings#function_concat_appends_elements_to_arrays_and_tuples) set to `0`, such arguments are converted to strings, as in earlier versions.
)";
    FunctionDocumentation::Syntax syntax = "concat([s1, s2, ...])";
    FunctionDocumentation::Arguments arguments = {
        {"s1, s2, ...", "Any number of values of arbitrary type.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the String created by concatenating the arguments. If any of arguments is `NULL`, the function returns `NULL`. If there are no arguments, it returns an empty string. Returns an array, a map or a tuple in the cases described above, where a `NULL` that is added as an element does not make the result `NULL`.",
        {"Nullable(String)", "Array(T)", "Map(K, V)", "Tuple(T1, T2, ...)"}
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
    },
    {
        "Adding an element to an array",
        "SELECT [1, 2] || 3",
        R"(
┌─concat([1, 2], 3)─┐
│ [1,2,3]           │
└───────────────────┘
        )"
    },
    {
        "Adding an element to a tuple",
        "SELECT (1, 2) || 3",
        R"(
┌─concat((1, 2), 3)─┐
│ (1,2,3)           │
└───────────────────┘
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
