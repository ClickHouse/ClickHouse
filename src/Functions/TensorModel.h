#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/IColumn_fwd.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/IDataType_fwd.h>

#include <boost/noncopyable.hpp>

#include <string_view>

struct te_model;

namespace DB
{

struct TensorWeights;

/// A loaded graph in the text format of Tensor Engine. The weights must outlive it, since `te_model_load` does not copy them.
class TensorModel : private boost::noncopyable
{
public:
    /// `function_name` is for messages, and must outlive the model.
    TensorModel(std::string_view function_name_, std::string_view graph, const TensorWeights & weights);
    ~TensorModel();

    const te_model * get() const { return model; }
    std::string_view getFunctionName() const { return function_name; }

private:
    const std::string_view function_name;
    te_model * model = nullptr;
};

/// Computes the outputs of the graph in every row from its inputs: numbers, `FixedArray` and `Array`.
/// `first_argument` is the number of the first input among the arguments of the function, for messages.
Columns runTensorModel(
    const TensorModel & model, const ColumnsWithTypeAndName & inputs, size_t first_argument, const DataTypes & output_types, size_t rows);

}

#endif
