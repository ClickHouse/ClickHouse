#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Functions/TensorGraph.h>
#include <Common/SetWithMemoryTracking.h>

namespace DB
{

/// `arrayFold` with a tuple as the accumulator, as a loop of Tensor Engine. The elements of the tuple are the states of the loop, which stay
/// in the memory of the device from step to step.
struct TensorLoop
{
    struct State
    {
        enum class Kind : uint8_t
        {
            /// `UInt32`
            Number,
            /// A `FixedArray`
            Tensor,
            /// `Array(UInt32)` or an `Array` of tensors or of their elements, to which every step appends.
            Array,
        };

        Kind kind;
        DataTypePtr type;
        /// Numbers are stored in the graph without it, modulo 2^32. For an `Array` of numbers, it is that of the appended ones,
        /// and the graph uses only the size of the array.
        UInt32 offset = 0;
        /// The value in the next step. The same as `current` if no step changes it.
        size_t next = 0;
        /// What a step appends to an `Array`.
        size_t appended = 0;
        /// The operation `state` of this state.
        size_t current = 0;

        bool isChanged() const { return next != current; }
    };

    VectorWithMemoryTracking<State> states;
    /// The arrays whose elements are used. They are of `UInt32`, and the element of the current step is the value `x`, followed by the number
    /// of the array.
    SetWithMemoryTracking<size_t> used_arrays;
    /// The loop ends before a step in which this value is not zero.
    std::optional<size_t> until;
    /// If it is set, the function returns this element of the tuple.
    std::optional<size_t> result_state;
    TypeIndex element_type;
};

/// The operands of the operations are the captured values, which come first among the arguments. They are followed by `num_arrays` arrays,
/// whose size is the number of steps, and the initial accumulator.
FunctionBasePtr createTensorLoopFunction(
    TensorOperations operations, TensorLoop loop, size_t num_arrays, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type);

}

#endif
