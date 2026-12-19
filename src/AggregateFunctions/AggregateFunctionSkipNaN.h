#pragma once

#include <AggregateFunctions/IAggregateFunction_fwd.h>


namespace DB
{

/** The setting `aggregate_functions_skip_nan` makes the aggregate functions of a query skip the rows
  * in which an argument of a floating-point type is NaN, the same way as the rows with NULL are skipped.
  *
  * It is implemented by an adapter around the aggregate function, similar to the adapter for `Nullable` arguments:
  * the adapter has the name, the result type and the state of the function, so the states of a function
  * with and without the adapter are interchangeable, and the adapter is not visible in the types.
  *
  * The adapter is not created by the factory of aggregate functions, because the factory also creates functions
  * for the data types of the states, for table engines and so on, where a setting of a query must not matter.
  * It is added where the aggregate functions of a query are prepared for execution.
  */

/// Whether the function has an argument of a floating-point type, and the rows with NaN in it can be skipped.
bool canAggregateFunctionSkipNaN(const IAggregateFunction & function);

/// Returns the function with the adapter if `canAggregateFunctionSkipNaN`, and the function itself otherwise.
AggregateFunctionPtr makeAggregateFunctionSkippingNaN(const AggregateFunctionPtr & function);

/// Whether the function is returned by `makeAggregateFunctionSkippingNaN` with the adapter.
bool isAggregateFunctionSkippingNaN(const IAggregateFunction & function);

}
