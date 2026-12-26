#pragma once

#include <base/types.h>


namespace DB
{

class ActionsDAG;

/// The limits of one question to the solver. Its work for a filter has to stay small against the work of reading
/// the data that the filter is for, so the caller asks only for a read that is large enough, and within these limits.
struct FilterSatisfiabilityLimits
{
    /// A filter whose DAG has more nodes is not analyzed.
    UInt64 max_nodes = 0;
    /// The limit of the resource counter of the solver for one filter (the `rlimit` of Z3). It counts the steps of
    /// the solver, so, unlike a timeout, the answer for a filter does not depend on the load of the machine.
    UInt64 max_steps = 0;
};

/** Asks an SMT solver (Z3) whether a filter can be true.
  *
  * Returns true if the solver has proved that the single output of `filter_dag` is true for no values of its
  * inputs: `x < y AND y < z AND z < x`, `a + b = 1 AND c = a AND c - b = 0` for integers,
  * `NOT (n > x) AND NOT (n <= x)` also for a `Nullable` column. Such a filter passes no row, so the data
  * it is for need not be read.
  *
  * Returns false in every other case: the filter can be true, the solver did not finish within the limits,
  * the filter is too large, or the build has no solver. The solver is not asked at all about a filter in which
  * no integer value is used in two places: the conditions of such a filter have nothing in common that could
  * make them contradict each other, and most filters are like that.
  *
  * What the solver is told about a filter is true of the filter whatever its columns hold, so that an answer
  * "never true" is a proof:
  * - A value of a native integer type of up to 64 bits is an integer within the range of its type. A sum,
  *   a difference and a product with a constant are exact, and wrap around like the type of the result does.
  * - A comparison is the comparison of the numbers, as the comparison functions compare integers of different
  *   types and an integer with a float constant.
  * - `NULL` is followed with three-valued logic, in a comparison, in `AND`, `OR` and `NOT`.
  * - Everything else is a value that nothing is known about, the same value wherever the same node of the DAG
  *   is used: a function that is not listed above, a column of another type.
  * A filter with a function that is not deterministic in the scope of a query is not analyzed: such a function is
  * calculated anew wherever a part of the filter is evaluated.
  *
  * The answer is about one set of values of the inputs. A filter whose parts are applied to different rows, as
  * `PREWHERE` and `WHERE` of a read with `FINAL` are, is not to be asked about.
  */
bool isFilterNeverTrue(const ActionsDAG & filter_dag, const FilterSatisfiabilityLimits & limits);

}
