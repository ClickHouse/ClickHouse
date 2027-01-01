#pragma once

#include <base/types.h>

#include <string_view>


namespace DB
{

/// A function that Tensor Engine computes as a graph.
class ITensorEngineFunction
{
public:
    virtual ~ITensorEngineFunction() = default;

    /// The graph in the text format of Tensor Engine. The declarations of the inputs can be incomplete.
    virtual String getGraphText() const = 0;
};

/// The operators of a graph in the text format of Tensor Engine, in the order in which they are computed, for example,
/// `slice → mul → reduce_sum → sqrt`. Those of a loop are in `loop(...)`. Repeated operators are written once: `(matmul → add) × 40`.
String describeTensorOperators(std::string_view graph);

}
