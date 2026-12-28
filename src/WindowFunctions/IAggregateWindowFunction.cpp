#include <WindowFunctions/IAggregateWindowFunction.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionCrossTab.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionPrefix.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionRecalculate.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionSliding.h>
#include <WindowFunctions/Common/WindowBounds.h>
#include <WindowFunctions/Common/WindowFunctionSettings.h>

#include <AggregateFunctions/AggregateFunctionCount.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnsNumber.h>

#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Plain `count` counts every row in the half-open frame, including when the frame spans many blocks.
class AggregateWindowFunctionCount final : public IAggregateWindowFunction
{
public:
    void resetPartition() override {}

    Int64 evaluate(const WindowBounds & bounds, const WindowArguments &, IColumn & result) override
    {
        auto & data = assert_cast<ColumnUInt64 &>(result).getData();
        const size_t offset = data.size();
        data.resize(offset + bounds.rows);
        for (Int64 i = 0; i < bounds.rows; ++i)
            data[offset + i] = bounds.frame_end[i] - bounds.frame_start[i];

        return bounds.row.back() + 1;
    }
};

}

AggregateWindowFunctionPtr createAggregateWindowFunction(AggregateFunctionPtr function, const WindowDescription & window, const WindowFunctionSettings & settings)
{
    /// `count` of a nullable argument has the same name but a different implementation.
    if (typeid_cast<const AggregateFunctionCount *>(function.get()))
        return std::make_shared<AggregateWindowFunctionCount>();

    if (auto cross_tab = tryCreateAggregateWindowFunctionCrossTab(function, window))
        return cross_tab;
    else if (auto prefix = tryCreateAggregateWindowFunctionPrefix(function, window))
        return prefix;
    else if (auto sliding = tryCreateAggregateWindowFunctionSliding(function, window, settings.sliding_aggregation_min_frame_rows))
        return sliding;
    else if (auto recalculate = tryCreateAggregateWindowFunctionRecalculate(function, window))
        return recalculate;
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No aggregate window function for aggregate function {}", function->getName());
}

}
