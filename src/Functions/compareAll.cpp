#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/FieldAccurateComparison.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

class FunctionCompareAll final : public IFunction
{
public:
    static constexpr auto name = "compareAll";

    [[nodiscard]] static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionCompareAll>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (!WhichDataType(arguments[0]).isString())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "The comparator for {} must be a constant String", name);

        const auto * tuple_type = checkAndGetDataType<DataTypeTuple>(removeNullable(arguments[2]).get());
        if (!tuple_type || tuple_type->getElements().size() != 3)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "The third argument for {} must be a three-element Tuple", name);

        const auto & elements = tuple_type->getElements();
        if (!isUInt64(elements[1]) || !isUInt64(elements[2]))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The third argument for {} must have type Tuple(Nullable(T), UInt64, UInt64)", name);

        return makeNullable(make_intrusive<DataTypeUInt8>());
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const Field & comparator = (*arguments[0].column)[0];
        if (comparator.safeGet<String>() != "equal")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported comparator '{}' for {}; currently only 'equal' is supported", comparator.safeGet<String>(), name);

        auto values = ColumnUInt8::create();
        auto null_map = ColumnUInt8::create();
        values->reserve(input_rows_count);
        null_map->reserve(input_rows_count);

        for (size_t row = 0; row < input_rows_count; ++row)
        {
            Field tuple_field;
            arguments[2].column->get(row, tuple_field);
            const auto & tuple = tuple_field.safeGet<Tuple>();
            const UInt64 row_count = tuple[1].safeGet<UInt64>();
            const UInt64 null_count = tuple[2].safeGet<UInt64>();

            if (row_count == 0)
            {
                values->insertValue(1);
                null_map->insertValue(0);
                continue;
            }

            if (row_count == null_count)
            {
                values->insertValue(0);
                null_map->insertValue(1);
                continue;
            }

            Field left;
            arguments[1].column->get(row, left);
            if (left.isNull())
            {
                values->insertValue(0);
                null_map->insertValue(1);
                continue;
            }

            const Field & single_value = tuple[0];
            if (single_value.isNull())
            {
                values->insertValue(0);
                null_map->insertValue(0);
                continue;
            }

            if (!accurateEquals(left, single_value))
            {
                values->insertValue(0);
                null_map->insertValue(0);
                continue;
            }

            values->insertValue(null_count > 0 ? 0 : 1);
            null_map->insertValue(null_count > 0 ? 1 : 0);
        }

        return ColumnNullable::create(std::move(values), std::move(null_map));
    }
};

}

REGISTER_FUNCTION(CompareAll)
{
    FunctionDocumentation::Description description = R"(
Implements the semantics of the SQL `ALL` quantifier.
Compares a value with all values summarized by `singleValueOrNull`, `count`, and `countIf(isNull(x))`. The comparator is supplied as a constant argument; currently, only `equal` is supported.
)";
    FunctionDocumentation::Syntax syntax = "compareAll('equal', value, summary)";
    FunctionDocumentation::Arguments arguments = {
        {"value", "Value to compare.", {"Any"}},
        {"summary", "Tuple of the single distinct non-NULL value (or NULL when there are zero or multiple distinct values), total row count, and NULL row count.", {"Tuple(Nullable(T), UInt64, UInt64)"}},
    };
    FunctionDocumentation::Parameters parameters = {{"comparator", "Comparison operator; currently only `equal` is supported.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the result of comparing the value with all summarized values.", {"Nullable(UInt8)"}};
    FunctionDocumentation::Examples examples = {
        {"Compare with all values", "SELECT compareAll('equal', 1, tuple(singleValueOrNull(x), count(), countIf(isNull(x)))) FROM values((1), (1))", "1"},
    };
    FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Comparison;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionCompareAll>(documentation);
}

}
