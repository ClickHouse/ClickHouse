#include <Functions/TensorLayout.h>

#include <DataTypes/DataTypeFixedArray.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>

#include <fmt/ranges.h>
#include <base/EnumReflection.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

TensorLayout::TensorLayout(TypeIndex element_type_, VectorWithMemoryTracking<UInt64> shape_)
    : element_type(element_type_)
    , shape(std::move(shape_))
{
    if (!isSupportedElementType(element_type) && !isConvertedElementType(element_type))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "A tensor must have elements of type Float32 or Float64. Got: {}",
            magic_enum::enum_name(element_type));

    if (shape.empty() || shape.size() > MAX_RANK)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The shape of a tensor must have from 1 to {} dimensions. Got: {}", MAX_RANK, shape.size());

    if (isConvertedElementType(element_type))
        element_bytes = sizeof(UInt8);
    else
        element_bytes = element_type == TypeIndex::Float32 ? sizeof(Float32) : sizeof(Float64);

    for (UInt64 dimension : shape)
    {
        if (dimension == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The dimensions of a tensor must be positive. Got: {}", getShapeName());
        if (common::mulOverflow(num_elements, static_cast<size_t>(dimension), num_elements) || num_elements > MAX_VALUE_BYTES / element_bytes)
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "A tensor of shape {} takes more than {} bytes",
                getShapeName(),
                MAX_VALUE_BYTES);
    }

    value_bytes = num_elements * element_bytes;
}

String TensorLayout::getShapeName() const
{
    return fmt::format("[{}]", fmt::join(shape, ", "));
}

TensorLayoutPtr tryGetTensorLayout(const DataTypePtr & type)
{
    VectorWithMemoryTracking<UInt64> shape;
    const IDataType * element_type = type.get();
    while (const auto * array_type = typeid_cast<const DataTypeFixedArray *>(element_type))
    {
        shape.push_back(array_type->getArraySize());
        element_type = array_type->getNestedType().get();
    }
    if (shape.empty())
        return nullptr;
    if (!TensorLayout::isSupportedElementType(element_type->getTypeId()))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "A tensor must have elements of type Float32 or Float64. Got: {}", element_type->getName());
    return std::make_shared<const TensorLayout>(element_type->getTypeId(), std::move(shape));
}

}
