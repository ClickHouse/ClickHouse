#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/FunctionFactory.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{
template <typename Op>
class FunctionOpDate final : public IFunction
{
public:
    static constexpr auto name = Op::name;

    explicit FunctionOpDate(ContextPtr context_)
        : op(FunctionFactory::instance().get(Op::internal_name, context_))
    {
    }

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionOpDate<Op>>(context); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override
    {
        if (arguments.size() != 2)
            return false;

        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & argument : arguments)
            columns.emplace_back(nullptr, argument.type, String{});
        return op->build(columns)->isSuitableForShortCircuitArgumentsExecution(arguments);
    }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    /// An input that can throw for some rows can throw for the default values too.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypesWithConstInfo types;
        for (const auto & argument : arguments)
            types.push_back({argument.type, argument.column && isColumnConst(*argument.column)});
        return !isSuitableForShortCircuitArgumentsExecution(types);
    }

    /// Documentation-only — the override below is authoritative (it delegates
    /// to plus/minus, whose own resolution determines the exact result type).
    /// String inputs are accepted and parsed as a Date/DateTime by the
    /// underlying operator.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(DateOrDateTime | String, Interval) -> DateOrDateTime";
    }

    /// The declarative signature above is documentation-only: the exact result type is not
    /// expressible in the DSL, so the `ColumnsWithTypeAndName` override below is authoritative.
    /// Route the types-only path to it as well, so the base
    /// `IFunction::getReturnTypeImpl(DataTypes)` never applies the documentation string (which
    /// would reject valid calls or evaluate an uncaptured return-type name).
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});
        return getReturnTypeImpl(columns);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (!isDateOrDate32OrDateTimeOrDateTime64(arguments[0].type) && !isString(arguments[0].type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of 1st argument of function {}. Should be a date, a date with time or a string",
                arguments[0].type->getName(),
                getName());

        if (!isInterval(arguments[1].type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of 2nd argument of function {}. Should be an interval",
                arguments[1].type->getName(),
                getName());

        auto op_build = op->build(arguments);

        return op_build->getResultType();
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        if (!isDateOrDate32OrDateTimeOrDateTime64(arguments[0].type) && !isString(arguments[0].type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of 1st argument of function {}. Should be a date or a date with time",
                arguments[0].type->getName(),
                getName());

        if (!isInterval(arguments[1].type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of 2nd argument of function {}. Should be an interval",
                arguments[1].type->getName(),
                getName());

        auto op_build = op->build(arguments);

        auto res_type = op_build->getResultType();
        return op_build->execute(arguments, res_type, input_rows_count, /* dry_run = */ false);
    }

private:
    FunctionOverloadResolverPtr op;
};

}

struct AddDate
{
    static constexpr auto name = "addDate";
    static constexpr auto internal_name = "plus";
};

struct SubDate
{
    static constexpr auto name = "subDate";
    static constexpr auto internal_name = "minus";
};

using FunctionAddDate = FunctionOpDate<AddDate>;
using FunctionSubDate = FunctionOpDate<SubDate>;

REGISTER_FUNCTION(AddInterval)
{
    FunctionDocumentation::Description description_addDate = R"(
Adds the time interval to the provided date, date with time or string-encoded date or date with time.
If the addition results in a value outside the bounds of the data type, the result is undefined.
    )";
    FunctionDocumentation::Syntax syntax_addDate = R"(
addDate(datetime, interval)
    )";
    FunctionDocumentation::Arguments arguments_addDate = {
        {"datetime", "The date or date with time to which `interval` is added.", {"Date", "Date32", "DateTime", "DateTime64", "String"}},
        {"interval", "Interval to add.", {"Interval"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_addDate = {"Returns date or date with time obtained by adding `interval` to `datetime`.", {"Date", "Date32", "DateTime", "DateTime64"}} ;
    FunctionDocumentation::Examples examples_addDate = {
        {"Add interval to date", R"(
SELECT addDate(toDate('2018-01-01'), INTERVAL 3 YEAR)
        )",
        R"(
┌─addDate(toDate('2018-01-01'), toIntervalYear(3))─┐
│                                       2021-01-01 │
└──────────────────────────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_addDate = {23, 9};
    FunctionDocumentation::Category category_addDate = FunctionDocumentation::Category::DateAndTime;
    FunctionDocumentation documentation_addDate = {description_addDate, syntax_addDate, arguments_addDate, {}, returned_value_addDate, examples_addDate, introduced_in_addDate, category_addDate
    };
    factory.registerFunction<FunctionAddDate>(documentation_addDate, FunctionFactory::Case::Insensitive);

    FunctionDocumentation::Description description_subDate = R"(
Subtracts the time interval from the provided date, date with time or string-encoded date or date with time.
If the subtraction results in a value outside the bounds of the data type, the result is undefined.
    )";
    FunctionDocumentation::Syntax syntax_subDate = R"(
subDate(datetime, interval)
    )";
    FunctionDocumentation::Arguments arguments_subDate = {
        {"datetime", "The date or date with time from which `interval` is subtracted.", {"Date", "Date32", "DateTime", "DateTime64"}},
        {"interval", "Interval to subtract.", {"Interval"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_subDate = {"Returns date or date with time obtained by subtracting `interval` from `datetime`.", {"Date", "Date32", "DateTime", "DateTime64"}};
    FunctionDocumentation::Examples examples_subDate = {
        {"Subtract interval from date", R"(
SELECT subDate(toDate('2018-01-01'), INTERVAL 3 YEAR)
        )",
        R"(
┌─subDate(toDate('2018-01-01'), toIntervalYear(3))─┐
│                                       2015-01-01 │
└──────────────────────────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_subDate = {23, 9};
    FunctionDocumentation::Category category_subDate = FunctionDocumentation::Category::DateAndTime;
    FunctionDocumentation documentation_subDate = {description_subDate, syntax_subDate, arguments_subDate, {}, returned_value_subDate, examples_subDate, introduced_in_subDate, category_subDate};

    factory.registerFunction<FunctionSubDate>(documentation_subDate, FunctionFactory::Case::Insensitive);
}

}
