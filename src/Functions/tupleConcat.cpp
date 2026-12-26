#include <Columns/ColumnTuple.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>

#include <base/range.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int ILLEGAL_COLUMN;
}

/// tupleConcat(tup1, ...) - concatenate tuples.
class FunctionTupleConcat final : public IFunction
{
public:
    static constexpr auto name = "tupleConcat";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionTupleConcat>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    /// Asked for the settings of `concat`, which delegates to it.
    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & /*setting*/, const DataTypes & /*arguments*/, const DataTypePtr & /*result_type*/) const override
    {
        return false;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(T1 : Tuple, ...) -> concatTuples(T1, ...)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        FunctionArgumentDescriptor variadic_args{"tupleN", &isTuple, nullptr, "Tuple"};
        FunctionArgumentDescriptors mandatory_args{variadic_args};

        validateFunctionArgumentsWithVariadics(*this, arguments, mandatory_args, variadic_args);

        DataTypes tuple_arg_types;

        for (const auto & arg : arguments)
        {
            const auto * type = checkAndGetDataType<DataTypeTuple>(arg.type.get());
            for (const auto & elem : type->getElements())
            {
                tuple_arg_types.push_back(elem);
            }
        }

        return make_intrusive<DataTypeTuple>(tuple_arg_types);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const size_t num_arguments = arguments.size();
        Columns columns;

        for (size_t i = 0; i < num_arguments; i++)
        {
            const DataTypeTuple * arg_type = checkAndGetDataType<DataTypeTuple>(arguments[i].type.get());

            if (!arg_type)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument {} of function {}",
                    arguments[i].type->getName(),
                    i + 1,
                    getName());

            ColumnPtr arg_col = arguments[i].column->convertToFullColumnIfConst();
            const ColumnTuple * tuple_col = checkAndGetColumn<ColumnTuple>(arg_col.get());

            if (!tuple_col)
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Illegal column {} of argument of function {}",
                    arguments[i].column->getName(),
                    getName());

            for (const auto & inner_col : tuple_col->getColumns())
                columns.push_back(inner_col);
        }

        if (columns.empty())
            return ColumnTuple::create(input_rows_count);

        return ColumnTuple::create(columns);
    }
};

REGISTER_FUNCTION(TupleConcat)
{
    FunctionDocumentation::Description description = R"(
Combines tuples passed as arguments.
)";
    FunctionDocumentation::Syntax syntax = "tupleConcat(tuple1[, tuple2, [...]])";
    FunctionDocumentation::Arguments arguments = {
        {"tupleN", "Arbitrary number of arguments of Tuple type.", {"Tuple(T)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a tuple containing all elements from the input tuples.", {"Tuple(T)"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example", "SELECT tupleConcat((1, 2), ('a',), (true, false))", "(1,2,'a',true,false)"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {23, 8};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Tuple;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTupleConcat>(documentation);
}

}
