#include <WindowFunctions/Aggregate/AggregationState.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

AggregationState::AggregationState(AggregateFunctionPtr function_)
    : function(std::move(function_))
    , is_state(function->isState())
    , has_trivial_destructor(function->hasTrivialDestructor())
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
