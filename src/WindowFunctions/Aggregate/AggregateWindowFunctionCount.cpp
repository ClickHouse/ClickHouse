#include <WindowFunctions/Aggregate/AggregateWindowFunctionCount.h>

#include <AggregateFunctions/AggregateFunctionCount.h>
#include <Columns/ColumnsNumber.h>
#include <WindowFunctions/Common/WindowBounds.h>

#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

namespace DB
{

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

AggregateWindowFunctionPtr tryCreateAggregateWindowFunctionCount(const AggregateFunctionPtr & function)
{
    /// `count` of a nullable argument has the same name but a different implementation
    /// (`AggregateFunctionCountNotNullUnary`), which skips NULLs. `countIf`, `countState`
    /// and other combinators are wrapped in their own classes as well.
    if (typeid_cast<const AggregateFunctionCount *>(function.get()))
        return std::make_shared<AggregateWindowFunctionCount>();
    return nullptr;
}

}
