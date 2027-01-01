#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Functions/TensorGraph.h>
#include <Interpreters/ActionsDAG.h>

#include <optional>


namespace DB
{

/// Functions of tensors as operations of Tensor Engine.
struct TensorFunction
{
    /// The number `i` in an operation is the operand `i`, or the result of the operation `i - number of operands`.
    TensorOperations operations;
    ActionsDAG::NodeRawConstPtrs operands;
    /// The types that the graph takes, if they are asked for: a `FixedArray` for an `Array` whose shape is known.
    DataTypes operand_types;
    /// `arrayFold`, whose operations are the ones of all steps.
    bool is_loop = false;
    /// Only a conversion to a `FixedArray` of the same shape.
    bool is_cast = false;
    /// The shape of the result, and the type of its elements in the graph. A number has no dimensions. The type of the node can be another
    /// one: an `Array`, whose sizes it does not tell, or with elements of `Float64` for a graph of `Float32`.
    TensorShape shape{};
};

/// The function of `node` together with all functions of tensors whose results it uses. The operands are other nodes, without aliases.
/// Null if it is not a function of tensors.
std::optional<TensorFunction> tryGetTensorFunction(const ActionsDAG::Node & node);

}

#endif
