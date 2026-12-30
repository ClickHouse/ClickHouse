#include <Functions/getVariantGlobalDiscriminator.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeVariant.h>
#include <Functions/FunctionHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

std::optional<size_t> getVariantGlobalDiscriminator(
    const String & function_name, const ColumnPtr & index_column, const DataTypeVariant & variant_type, size_t argument_size)
{
    const auto * name_col = checkAndGetColumnConst<ColumnString>(index_column.get());
    if (!name_col)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Second argument to {} with Variant argument must be a constant String",
                        function_name);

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

}
