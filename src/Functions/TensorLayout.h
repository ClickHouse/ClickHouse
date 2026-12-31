#pragma once

#include <Core/TypeId.h>
#include <Core/Types.h>
#include <DataTypes/IDataType_fwd.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>

namespace DB
{

/// Element type and shape of the values of a (multidimensional) `FixedArray` type. A value is dense and row-major.
struct TensorLayout
{
    /// Far above any real rank.
    static constexpr size_t MAX_RANK = 32;

    /// Upper bound on the size of one value.
    static constexpr size_t MAX_VALUE_BYTES = 256ULL << 20;

    TypeIndex element_type;
    VectorWithMemoryTracking<UInt64> shape;

    /// Number of elements in one value.
    size_t num_elements = 1;
    size_t element_bytes = 0;
    /// Size of one value.
    size_t value_bytes = 0;

    /// The elements can also be `Int8` or `UInt8`, for the inputs of graphs. Throws if they are of another type or the shape is not valid.
    TensorLayout(TypeIndex element_type_, VectorWithMemoryTracking<UInt64> shape_);

    /// The types that Tensor Engine computes with.
    static bool isSupportedElementType(TypeIndex type) { return type == TypeIndex::Float32 || type == TypeIndex::Float64; }

    /// The types that a graph takes and converts to the one it computes with, which has all their numbers.
    static bool isConvertedElementType(TypeIndex type) { return type == TypeIndex::Int8 || type == TypeIndex::UInt8; }

    size_t getRank() const { return shape.size(); }

    /// For example, `[2, 3]`.
    String getShapeName() const;

    bool operator==(const TensorLayout & rhs) const { return element_type == rhs.element_type && shape == rhs.shape; }

    /// Calls `f` with a value of the C++ type of the elements.
    template <typename F>
    decltype(auto) dispatchByElementType(F && f) const
    {
        if (element_type == TypeIndex::Float32)
            return f(Float32{});
        return f(Float64{});
    }
};

using TensorLayoutPtr = std::shared_ptr<const TensorLayout>;

/// The layout of a (multidimensional) `FixedArray` type. Null if it is another type.
/// Throws if it has elements or a shape that `TensorLayout` does not support.
TensorLayoutPtr tryGetTensorLayout(const DataTypePtr & type);

}
