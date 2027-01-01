#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/IColumn_fwd.h>
#include <Core/TypeId.h>
#include <Functions/EinsumSpec.h>

#include <boost/noncopyable.hpp>

#include <optional>

struct te_model;

namespace DB
{

/// A part of a graph of Tensor Engine that computes the sum of products of the function `einsum`.
struct EinsumGraph
{
    /// The positions of the elements of the diagonal of a tensor with a repeated index, a shared input of `UInt32`.
    struct Diagonal
    {
        String name;
        VectorWithMemoryTracking<UInt32> positions;
    };

    VectorWithMemoryTracking<Diagonal> diagonals;
    /// For `let*`. The names start with the prefix.
    String bindings;
    /// The value with the result. It has the shape `[1]` if the result is a number.
    String output;
    /// Not if the format of graphs cannot express the shapes with the unknown sizes. The other fields are then not valid.
    bool is_supported = true;
};

struct EinsumGraphOptions
{
    /// For each tensor, whether its elements are `Int8`. Then it can only be the matrix on the right of a product. Empty if there are none.
    VectorWithMemoryTracking<bool> is_int8;
    /// Multiply by every matrix of the second tensor, as in `i,eij->ej`, on its own, so that the tensor is not transposed.
    bool broadcast_batch = false;
};

/// Whether Tensor Engine supports the number of dimensions. All `sizes` must be positive or unknown.
bool isEinsumSupported(const EinsumSpec & spec, const EinsumSpec::Indices & sizes);

/** `sizes` are the sizes of the indices, and `input_names` are the values with the tensors.
  *
  * The tensors are contracted pairwise from left to right. The indices of a pair are of four kinds: those of both tensors and
  * of the result, of the first tensor and the result, of the second one and the result, and those to sum over, of both tensors.
  * The indices of a kind are merged into one dimension, so that a pair is a product of matrices, or without indices to sum
  * over, a product of elements. The indices of a single tensor that nothing else needs are summed before.
  */
EinsumGraph makeEinsumGraph(
    const EinsumSpec & spec,
    const EinsumSpec::Indices & sizes,
    const VectorWithMemoryTracking<String> & input_names,
    const String & prefix,
    const EinsumGraphOptions & options = {});

/** The sum of products of the function `einsum`, for tensors of `Float32` or `Float64` of the same sizes in every row,
  * as a graph of Tensor Engine (see `tensor_engine.h` and `makeEinsumGraph`).
  */
class EinsumModel : private boost::noncopyable
{
public:
    struct Operand
    {
        const void * data = nullptr;
        /// One tensor for all rows.
        bool is_constant = false;
    };

    /// `constants` has a column of elements, starting with the tensor, for each tensor that is the same for all executions, and null
    /// for the others. Tensor Engine keeps what it prepares for them, also on the GPU.
    EinsumModel(const EinsumSpec & spec, const EinsumSpec::Indices & sizes_, TypeIndex element_type_, VectorWithMemoryTracking<ColumnPtr> constants_);
    ~EinsumModel();

    /// Writes the results of `rows` rows to `output`. There is an operand for each tensor; those with constants are ignored.
    void execute(const VectorWithMemoryTracking<Operand> & operands, size_t rows, void * output) const;

private:
    struct Input
    {
        VectorWithMemoryTracking<UInt64> shape;
        size_t bytes = 0;
        bool is_shared = false;
    };

    const TypeIndex element_type;
    /// The model refers to them.
    const VectorWithMemoryTracking<ColumnPtr> constants;
    EinsumGraph graph;

    VectorWithMemoryTracking<Input> inputs;
    VectorWithMemoryTracking<UInt64> output_shape;
    size_t output_bytes = 0;
    te_model * model = nullptr;
};

}

#endif
