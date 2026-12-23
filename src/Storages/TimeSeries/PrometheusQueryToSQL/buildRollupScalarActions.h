#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/tryExtractRollup.h>
#include <memory>
#include <span>


namespace DB
{
class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;
}


namespace DB::PrometheusQueryToSQL
{

/// Build the actions to apply to rollup values in the order returned by `tryExtractRollup`.
VectorWithMemoryTracking<ExpressionActionsPtr> buildRollupScalarActions(
    std::span<const RollupExpression::ScalarOperation> operations, const ContextPtr & context);

}
