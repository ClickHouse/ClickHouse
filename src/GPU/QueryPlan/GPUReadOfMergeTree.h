#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUExpressionCompiler.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/logger_useful.h>

#include <string_view>
#include <unordered_set>

namespace DB
{

class ReadFromMergeTree;
struct QueryPlanOptimizationSettings;

}

/// Logs why a pass of the plan does not do what `doing` names on the device, and returns.
#define GPU_PLAN_REFUSE(doing, reason) \
    do \
    { \
        LOG_TRACE(getLogger("GPUCompressedColumns"), "Not {} on the device: {}", (doing), (reason)); \
        return {}; \
    } while (false)

/// The read of a `MergeTree` table on the device, which the passes of `GPUOptimizations.h` put in place of `ReadFromMergeTree`.
namespace DB::QueryPlanOptimizations
{

/// A stored column of the table, of the table's type, that the device reads as the compressed blocks of a codec it
/// expands.
bool isDeviceReadableColumn(const ReadFromMergeTree & reading, const NameAndTypePair & column);

/// Whether the device can read the rows `reading` reads, whatever the columns.
bool canReadOnDevice(const ReadFromMergeTree & reading, const QueryPlanOptimizationSettings & settings, std::string_view doing);

/// A predicate the device evaluates, as the plan names it.
struct DeviceFilter
{
    GPU::CompiledGPUExpression compiled;
    String description;
};

/// The `PREWHERE` of a read, split into what the device evaluates and what the CPU does over the rows the device keeps.
struct SplitPrewhere
{
    DeviceFilter device;
    /// The conjuncts the device evaluates: for the rows it keeps, each is true.
    std::unordered_set<const ActionsDAG::Node *> on_device;
    ActionsDAG::NodeRawConstPtrs on_host;
};

/// Of a read with a `PREWHERE`.
std::optional<SplitPrewhere> splitPrewhere(const ReadFromMergeTree & reading, std::string_view doing);

/// Adds to `nodes` the read on the device of the columns `columns` of the parts and the ranges of marks `reading` reads,
/// and over it a `GPUFilterStep` of `filter`, which reads the columns of its own. Returns the top of them, or null if the
/// device does not read the parts. The rows stay on the device, for the steps on the GPU up to a `GPUToHostStep`.
QueryPlan::Node * addGPURead(
    ReadFromMergeTree & reading,
    std::vector<NameAndTypePair> columns,
    std::optional<DeviceFilter> filter,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & settings,
    std::string_view doing);

const ActionsDAG::Node * withoutAliases(const ActionsDAG::Node * node);

}

#endif
