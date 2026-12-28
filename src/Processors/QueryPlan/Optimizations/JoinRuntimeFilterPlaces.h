#pragma once

#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Which joins of a plan get a runtime filter, and where the filters work.
struct JoinRuntimeFilterPlaces
{
    struct Place
    {
        /// For the error messages.
        String name;
        /// The filter works on the rows that this node returns.
        const QueryPlan::Node * root = nullptr;
        /// When it is set, the place is a read, and the filter goes as near to this step as it can.
        const IQueryPlanStep * source = nullptr;
    };

    struct PlacesOfJoin
    {
        /// For the error messages.
        String join_name;
        /// The filter works at all these places and at no other place. Without places the join gets no filter.
        VectorWithMemoryTracking<Place> places;
    };

    /// By the step of the join. The filters of the other joins go as deep as they can.
    UnorderedMapWithMemoryTracking<const IQueryPlanStep *, PlacesOfJoin> places_of_joins;

    /// Only the joins whose left input comes through an exchange get a filter. The server that runs a task adds the
    /// filters of the other joins when it optimizes the task.
    bool only_below_exchanges = false;
};

}
