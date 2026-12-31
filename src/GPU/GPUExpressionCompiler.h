#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUExpression.cuh>

#include <Core/NamesAndTypes.h>
#include <Interpreters/ActionsDAG.h>

#include <functional>
#include <memory>
#include <optional>
#include <vector>

namespace DB::GPU
{

struct GPUKernel;

struct CompiledGPUExpression
{
    GPUExpression expression;
    std::vector<NameAndTypePair> columns;
    DataTypePtr result_type;
    /// Keeps `expression.kernel` loaded. Whoever launches it holds this until the streams it was launched on are
    /// synchronized, as the kernel is unloaded without waiting for the device when its last reference goes.
    std::shared_ptr<const GPUKernel> kernel;
};

std::optional<CompiledGPUExpression> compileGPUFilter(const ActionsDAG & dag, const String & filter_column_name, String & refusal);

/// Of a function that does not compile, the column of the device with its values, if a step before the expression computes it.
using GPUComputedInput = std::function<std::optional<NameAndTypePair>(const ActionsDAG::Node &)>;

std::optional<CompiledGPUExpression> compileGPUExpression(
    const ActionsDAG & dag, const String & output_name, String & refusal, const GPUComputedInput & computed_input = {});

}

#endif
