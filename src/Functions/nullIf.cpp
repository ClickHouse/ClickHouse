#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/convertFieldToType.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <Core/ColumnNumbers.h>
#include <Columns/ColumnNullable.h>


namespace DB
{
namespace
{

/// Implements the function nullIf which takes 2 arguments and returns
/// NULL if both arguments have the same value. Otherwise it returns the
/// value of the first argument.
class FunctionNullIf final : public IFunction
{
public:
    static constexpr auto name = "nullIf";

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionNullIf>(context);
    }

    explicit FunctionNullIf(ContextPtr context)
        : equals_resolver(FunctionFactory::instance().get("equals", context))
        , if_resolver(FunctionFactory::instance().get("if", context))
    {
    }

    [[nodiscard]] std::string getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// The cast of the arguments to their common type parses a `String` that faces a `FixedString(N, 'representation')`. The empty string of a NULL
    /// row or of the default value of a `LowCardinality` dictionary is not a valid text, so the function does not run on them.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & arguments) const override
    {
        return !hasPairStringFacingTextRepresentation(arguments);
    }

    /// The comparison parses a `String` that faces a `FixedString(N, 'representation')`.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments) const override
    {
        if (arguments.size() == 2 && isStringFacingTextRepresentation(arguments[0].type, arguments[1].type))
            return true;
        return {};
    }

    [[nodiscard]] String getSignatureString() const override { return "(T, Any) -> Nullable(T)"; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments.size() == 2 && canContainNull(*arguments[0]))
            return arguments[0];

        return IFunction::getReturnTypeImpl(arguments);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() == 2 && canContainNull(*arguments[0].type))
            return arguments[0].type;

        return IFunction::getReturnTypeImpl(arguments);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        /// nullIf(col1, col2) == if(col1 = col2, NULL, col1)

        auto equals_func = equals_resolver->build(arguments);
        auto eq_res = equals_func->execute(arguments, equals_func->getResultType(), input_rows_count, /* dry_run = */ false);

        ColumnsWithTypeAndName if_columns
        {
            {eq_res, equals_func->getResultType(), ""},
            {result_type->createColumnConstWithDefaultValue(input_rows_count), result_type, "NULL"},
            arguments[0],
        };

        auto func_if = if_resolver->build(if_columns);
        auto if_res = func_if->execute(if_columns, result_type, input_rows_count, /* dry_run = */ false);

        if (canContainNull(*result_type))
            return if_res;

        return makeNullable(if_res);
    }

private:
    FunctionOverloadResolverPtr equals_resolver;
    FunctionOverloadResolverPtr if_resolver;
};

}

REGISTER_FUNCTION(NullIf)
{
    FunctionDocumentation::Description description = R"(
Returns `NULL` if both arguments are equal.
    )";
    FunctionDocumentation::Syntax syntax = "nullIf(x, y)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "The first value.", {"Any"}},
        {"y", "The second value.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns `NULL` if both arguments are equal, otherwise returns the first argument. "
        "For `Variant` and `Dynamic`, which store `NULL` internally, the result keeps the input type.",
        {"NULL", "Nullable(x)", "Variant", "Dynamic"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example",
         R"(
SELECT nullIf(1, 1), nullIf(1, 2);
        )",
         R"(
┌─nullIf(1, 1)─┬─nullIf(1, 2)─┐
│         ᴺᵁᴸᴸ │            1 │
└──────────────┴──────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in{1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Null;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionNullIf>(documentation, FunctionFactory::Case::Insensitive);
}

}
