#include <WindowFunctions/Aggregate/AggregationState.h>

#include <DataTypes/DataTypeAggregateFunction.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// `IColumn::byteSize` does not count all the memory that an aggregate function state owns.
bool isResultSizeKnown(const IAggregateFunction & function)
{
    /// Such a state owns no memory, e.g. `sumState`.
    if (function.isState() && function.hasTrivialDestructor() && !function.allocatesMemoryInArena())
        return true;

    const DataTypePtr & type = function.getResultType();
    return !hasAggregateFunctionType(type) && !type->hasDynamicStructure();
}

}

AggregationState::AggregationState(AggregateFunctionPtr function_)
    : function(std::move(function_))
    , is_state(function->isState())
    , has_trivial_destructor(function->hasTrivialDestructor())
    , is_result_size_known(isResultSizeKnown(*function))
    , place(function->sizeOfData(), function->alignOfData())
    , check_cancellation(makeCancellationCheck(function->getName()))
    , budget(check_cancellation)
{
    if (function->allocatesMemoryInArena())
        arena = std::make_unique<Arena>();

    function->create(place.data());
    created = true;
}

AggregationState::~AggregationState()
{
    if (created)
        function->destroy(place.data());
}

void AggregationState::throwNotCreated()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Aggregate state of window function is used after a failed creation");
}

void AggregationState::replaceArena()
{
    arena = std::make_unique<Arena>();
}

}
