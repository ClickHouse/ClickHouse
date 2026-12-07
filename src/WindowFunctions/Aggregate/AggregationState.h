#pragma once

#include <AggregateFunctions/IAggregateFunction_fwd.h>

#include <Interpreters/CancellationBudget.h>

#include <Columns/IColumn_fwd.h>

#include <Common/AlignedBuffer.h>
#include <Common/PODArray_fwd.h>

#include <base/defines.h>
#include <base/types.h>

#include <functional>
#include <memory>
#include <span>

namespace DB
{

class Arena;
class WindowArguments;

class AggregationState
{
public:
    explicit AggregationState(AggregateFunctionPtr function_);
    ~AggregationState();

    void recreate();
    void add(const WindowArguments & arguments, Int64 begin, Int64 end);
    void merge(ConstAggregateDataPtr rhs);
    void insertResultInto(IColumn & result);

    /// The results of the ranges [row_begins[i], row_ends[i]) of `columns`, each over a fresh state, by one call of the
    /// aggregate function. `rows` is the sum of the lengths. Leaves the state of the last range.
    void insertResultsOfRanges(std::span<const IColumn * const> columns, const PaddedPODArray<UInt64> & row_begins,
        const PaddedPODArray<UInt64> & row_ends, UInt64 rows, IColumn & result);

    [[nodiscard]] ConstAggregateDataPtr getData() const;
    [[nodiscard]] bool isState() const { return is_state; }

private:
    const AggregateFunctionPtr function;
    const bool is_state;

    AlignedBuffer place;
    std::unique_ptr<Arena> arena;
    bool created = false;

    std::function<void()> check_cancellation;
    CancellationBudget budget;
};

}
