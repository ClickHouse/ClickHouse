#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>

namespace DB
{

namespace
{

ColumnWithTypeAndName callBinary(
    const String & name,
    const ColumnWithTypeAndName & lhs,
    const ColumnWithTypeAndName & rhs,
    size_t input_rows_count,
    ContextPtr context)
{
    ColumnsWithTypeAndName args = {lhs, rhs};
    auto overloads = FunctionFactory::instance().get(name, context);
    auto func = overloads->build(args);
    return {func->execute(args, func->getResultType(), input_rows_count, /*dry_run=*/ false), func->getResultType(), {}};
}

}

/// Returns whether `x` is between `a` and `b` inclusive, regardless of bound order.
/// Used by the parser for `BETWEEN SYMMETRIC` / `NOT BETWEEN SYMMETRIC` so each
/// operand appears once in the AST and is evaluated once.
class FunctionBetweenSymmetric final : public IFunction
{
public:
    static constexpr auto name = "betweenSymmetric";

    explicit FunctionBetweenSymmetric(ContextPtr context_) : context(std::move(context_)) {}

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionBetweenSymmetric>(context); }

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 3; }
    bool useDefaultImplementationForConstants() const override { return true; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    DataTypePtr getReturnTypeImpl(const DataTypes & /*arguments*/) const override
    {
        return std::make_shared<DataTypeUInt8>();
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        const auto & x = arguments[0];
        const auto & a = arguments[1];
        const auto & b = arguments[2];

        auto forward = callBinary(
            "and",
            callBinary("greaterOrEquals", x, a, input_rows_count, context),
            callBinary("lessOrEquals", x, b, input_rows_count, context),
            input_rows_count,
            context);

        auto reverse = callBinary(
            "and",
            callBinary("greaterOrEquals", x, b, input_rows_count, context),
            callBinary("lessOrEquals", x, a, input_rows_count, context),
            input_rows_count,
            context);

        return callBinary("or", forward, reverse, input_rows_count, context).column;
    }

private:
    ContextPtr context;
};

REGISTER_FUNCTION(BetweenSymmetric)
{
    FunctionDocumentation::Description description = R"(
Returns `1` if `x` is within the inclusive range defined by `a` and `b` regardless of their order, otherwise `0`.
Returns `NULL` if any argument is `NULL`.
    )";
    FunctionDocumentation::Syntax syntax = "betweenSymmetric(x, a, b)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "Value to check."},
        {"a", "First range bound."},
        {"b", "Second range bound."}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"`1` if `x` is in range, `0` otherwise, or `NULL` if any argument is `NULL`.", {"UInt8", "Nullable(UInt8)"}};
    FunctionDocumentation::Examples examples = {
        {"Reversed bounds", "SELECT betweenSymmetric(5, 10, 1);", "1"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Comparison;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionBetweenSymmetric>(documentation);
}

}
