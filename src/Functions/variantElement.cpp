#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/Serializations/SerializationVariantElement.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnLowCardinality.h>
#include <Common/assert_cast.h>
#include <memory>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

/** Extract element of Variant by variant type name.
  * Also the function looks through Arrays: you can get Array of Variant elements from Array of Variants.
  */
class FunctionVariantElement final : public IFunction
{
public:
    static constexpr auto name = "variantElement";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionVariantElement>(); }
    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Documentation-only — the result type is the requested Variant element
    /// (or array of, when called on Array(Variant)), looked up dynamically from
    /// the const-string type-name in the second argument. The optional third
    /// argument is the default value.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Variant | Array, const String, [Any]) -> Any";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        auto is_variant_or_array_of_variant = [](const IDataType & type)
        {
            const IDataType * current_type = &type;
            while (const DataTypeArray * array = checkAndGetDataType<DataTypeArray>(current_type))
                current_type = array->getNestedType().get();
            return isVariant(current_type);
        };

        FunctionArgumentDescriptors mandatory_args{
            {"variant", is_variant_or_array_of_variant, nullptr, "Variant or Array of Variant"},
            {"name", &isString, &isConstArgumentColumn, "const String"}
        };

        FunctionArgumentDescriptors optional_args{
            {"default", nullptr, nullptr, "Any"}
        };

        validateFunctionArguments(*this, arguments, mandatory_args, optional_args);

        size_t count_arrays = 0;
        const IDataType * input_type = arguments[0].type.get();
        while (const DataTypeArray * array = checkAndGetDataType<DataTypeArray>(input_type))
        {
            input_type = array->getNestedType().get();
            ++count_arrays;
        }

        const DataTypeVariant * variant_type = checkAndGetDataType<DataTypeVariant>(input_type);

        std::optional<size_t> variant_global_discr = getVariantGlobalDiscriminator(arguments[1].column, *variant_type, arguments.size());
        if (variant_global_discr.has_value())
        {
            DataTypePtr return_type = makeExtractedSubcolumnsNullableOrLowCardinalityNullableSafe(variant_type->getVariant(variant_global_discr.value()));

            for (; count_arrays; --count_arrays)
                return_type = std::make_shared<DataTypeArray>(return_type);

            return return_type;
        }
        return arguments[2].type;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto & input_arg = arguments[0];
        const IDataType * input_type = input_arg.type.get();
        const IColumn * input_col = input_arg.column.get();

        bool input_arg_is_const = false;
        if (typeid_cast<const ColumnConst *>(input_col))
        {
            input_col = assert_cast<const ColumnConst *>(input_col)->getDataColumnPtr().get();
            input_arg_is_const = true;
        }

        Columns array_offsets;
        while (const DataTypeArray * array_type = checkAndGetDataType<DataTypeArray>(input_type))
        {
            const ColumnArray * array_col = assert_cast<const ColumnArray *>(input_col);

            input_type = array_type->getNestedType().get();
            input_col = &array_col->getData();
            array_offsets.push_back(array_col->getOffsetsPtr());
        }

        const DataTypeVariant * input_type_as_variant = checkAndGetDataType<DataTypeVariant>(input_type);
        const ColumnVariant * input_col_as_variant = checkAndGetColumn<ColumnVariant>(input_col);
        if (!input_type_as_variant || !input_col_as_variant)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "First argument for function {} must be Variant or array of Variants. Actual {}", getName(), input_arg.type->getName());

        auto variant_discr = getVariantGlobalDiscriminator(arguments[1].column, *input_type_as_variant, arguments.size());

        if (!variant_discr)
            return arguments[2].column;

        auto variant_column = input_type_as_variant->getSubcolumn(input_type_as_variant->getVariant(*variant_discr)->getName(), input_col_as_variant->getPtr());
        return wrapInArraysAndConstIfNeeded(std::move(variant_column), array_offsets, input_arg_is_const, input_rows_count);
    }

private:
    [[nodiscard]] std::optional<size_t> getVariantGlobalDiscriminator(const ColumnPtr & index_column, const DataTypeVariant & variant_type, size_t argument_size) const
    {
        const auto * name_col = checkAndGetColumnConst<ColumnString>(index_column.get());
        if (!name_col)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Second argument to {} with Variant argument must be a constant String",
                            getName());

        auto variant_element_name = name_col->getValue<String>();
        if (auto variant_element_type = DataTypeFactory::instance().tryGet(variant_element_name))
        {
            if (auto discr = variant_type.tryGetVariantDiscriminator(variant_element_type->getName()))
                return discr;
        }

        if (argument_size == 2)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "{} doesn't contain variant with type {}", variant_type.getName(), variant_element_name);

        return std::nullopt;
    }

    [[nodiscard]] ColumnPtr wrapInArraysAndConstIfNeeded(ColumnPtr res, const Columns & array_offsets, bool input_arg_is_const, size_t input_rows_count) const
    {
        for (auto it = array_offsets.rbegin(); it != array_offsets.rend(); ++it)
            res = ColumnArray::create(res, *it);

        if (input_arg_is_const)
            res = ColumnConst::create(res, input_rows_count);

        return res;
    }
};

}

REGISTER_FUNCTION(VariantElement)
{
    FunctionDocumentation::Description description = R"(
Extracts a column with specified type from a `Variant` column.
)";
    FunctionDocumentation::Syntax syntax = "variantElement(variant, type_name[, default_value])";
    FunctionDocumentation::Arguments arguments = {
        {"variant", "Variant column.", {"Variant"}},
        {"type_name", "The name of the variant type to extract.", {"String"}},
        {"default_value", "The default value that will be used if variant doesn't have variant with specified type. Can be any type. Optional.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a column with the specified variant type extracted from the Variant column.", {"Any"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
CREATE TABLE test (v Variant(UInt64, String, Array(UInt64))) ENGINE = Memory;
INSERT INTO test VALUES (NULL), (42), ('Hello, World!'), ([1, 2, 3]);
SELECT v, variantElement(v, 'String'), variantElement(v, 'UInt64'), variantElement(v, 'Array(UInt64)') FROM test;
         )",
         R"(
┌─v─────────────┬─variantElement(v, 'String')─┬─variantElement(v, 'UInt64')─┬─variantElement(v, 'Array(UInt64)')─┐
│ ᴺᵁᴸᴸ          │ ᴺᵁᴸᴸ                        │                        ᴺᵁᴸᴸ │ []                                 │
│ 42            │ ᴺᵁᴸᴸ                        │                          42 │ []                                 │
│ Hello, World! │ Hello, World!               │                        ᴺᵁᴸᴸ │ []                                 │
│ [1,2,3]       │ ᴺᵁᴸᴸ                        │                        ᴺᵁᴸᴸ │ [1,2,3]                            │
└───────────────┴─────────────────────────────┴─────────────────────────────┴────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {25, 2};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionVariantElement>(documentation);
}

}
