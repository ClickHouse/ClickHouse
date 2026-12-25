#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionsRandom.h>

namespace DB
{

namespace
{

class ExecutableFunctionRandomConstant final : public IExecutableFunction
{
public:
    explicit ExecutableFunctionRandomConstant(UInt32 value_) : value(value_) {}

    [[nodiscard]] String getName() const override { return "randConstant"; }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName &, const DataTypePtr &, size_t input_rows_count) const override
    {
        return DataTypeNumber<UInt32>().createColumnConst(input_rows_count, value);
    }

private:
    UInt32 value;
};

class FunctionBaseRandomConstant final : public IFunctionBase
{
public:
    explicit FunctionBaseRandomConstant(UInt32 value_, DataTypes argument_types_, DataTypePtr return_type_)
        : value(value_)
        , argument_types(std::move(argument_types_))
        , return_type(std::move(return_type_)) {}

    String getName() const override { return "randConstant"; }

    const DataTypes & getArgumentTypes() const override
    {
        return argument_types;
    }

    const DataTypePtr & getResultType() const override
    {
        return return_type;
    }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override
    {
        return std::make_unique<ExecutableFunctionRandomConstant>(value);
    }

    /// The value does not depend on the arguments. Without a constant in the plan, each server that gets a part of a
    /// distributed plan would create the function again and get another value.
    /// The analyzer does not use this value when the argument has `arrayJoin` or an aggregate function: that call can still
    /// have another value on each server.
    ColumnPtr getConstantResultForNonConstArguments(const ColumnsWithTypeAndName &, const DataTypePtr & result_type) const override
    {
        /// The result type is `LowCardinality(UInt32)` for a `LowCardinality` argument.
        return result_type->createColumnConst(1, value);
    }

    bool isDeterministic() const override
    {
        return false;
    }

private:
    UInt32 value;
    DataTypes argument_types;
    DataTypePtr return_type;
};

class RandomConstantOverloadResolver final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = "randConstant";
    String getName() const override { return name; }

    bool isDeterministic() const override { return false; }
    bool useDefaultImplementationForNulls() const override { return false; }
    bool useDefaultImplementationForNothing() const override { return false; }

    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }

    static FunctionOverloadResolverPtr create(ContextPtr)
    {
        return std::make_unique<RandomConstantOverloadResolver>();
    }

    String getSignatureString() const override
    {
        return "([Any]) -> UInt32";
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        DataTypes argument_types;

        if (!arguments.empty())
            argument_types.emplace_back(arguments.back().type);

        ColumnVector<UInt32>::Container vec_to(1);

        RandImpl::execute(reinterpret_cast<char *>(vec_to.data()), sizeof(UInt32));
        UInt32 value = vec_to[0];

        return std::make_unique<FunctionBaseRandomConstant>(value, argument_types, return_type);
    }
};

}

REGISTER_FUNCTION(RandConstant)
{
    FunctionDocumentation::Description description = R"(
Generates a single random value that remains constant across all rows in the current query execution.

This function:
- Returns the same random value for every row within a single query
- Produces different values across separate query executions

It is useful for applying consistent random seeds or identifiers across all rows in a dataset
    )";
    FunctionDocumentation::Syntax syntax = "randConstant([x])";
    FunctionDocumentation::Arguments arguments = {
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a column of type `UInt32` containing the same random value in each row.", {"UInt32"}};
    FunctionDocumentation::Examples examples = {
        {"Basic usage", "SELECT randConstant() AS random_value;", R"(
| random_value |
|--------------|
| 1234567890   |
        )"},
        {"Usage with parameter", "SELECT randConstant(10) AS random_value;", R"(
| random_value |
|--------------|
| 9876543210   |
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<RandomConstantOverloadResolver>(documentation);
}

}
