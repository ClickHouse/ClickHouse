#pragma once

#include <Columns/IColumn.h>
#include <base/types.h>
#include <Common/PODArray_fwd.h>

namespace DB
{

class Block;
class SortDescription;
using IColumnPermutation = PaddedPODArray<size_t>;

/// Estimates permutation and scratch memory for `sortBlock` and `sortBlockAndLimitGroupRows`.
/// Input columns and their reordered copies are excluded and must be accounted for separately.
size_t estimateSortingWorkspace(size_t rows);

/// Sort one block by `description`. If limit != 0, then the partial sort of the first `limit` rows is produced.
/// with_ties also keeps the rows equal to the last of the first limit rows
void sortBlock(
    Block & block, const SortDescription & description, UInt64 limit = 0,
    IColumn::PermutationSortStability stability = IColumn::PermutationSortStability::Unstable, bool with_ties = false);

/// Same as `sortBlock` without a limit and with an unstable sort, using up to `max_threads` threads for a large block.
/// With `use_concurrency_control` every thread but the calling one starts only on a granted CPU slot.
void sortBlockInParallel(Block & block, const SortDescription & description, size_t max_threads, bool use_concurrency_control);

/// Sorts the block by `description` and keeps the first `group_limit` rows of each sort key, which must be
/// positive. Stable sorting retains the earliest input rows of each key. Dropped rows are removed from the
/// permutation before output columns are materialized. Without a non-constant sort column, all rows compare
/// equal and only the first `group_limit` input rows are retained.
void sortBlockAndLimitGroupRows(
    Block & block, const SortDescription & description, size_t group_limit, IColumn::PermutationSortStability stability);

/** Same as sortBlock, but do not sort the block, but only calculate the permutation of the values,
  *  so that you can rearrange the column values yourself.
  * Sorting is stable. This is important for keeping the order of rows in the CollapsingMergeTree engine
  *  - because based on the order of rows it is determined whether to delete or leave groups of rows when collapsing.
  * Used only in StorageMergeTree to sort the data with INSERT.
  */
void stableGetPermutation(const Block & block, const SortDescription & description, IColumnPermutation & out_permutation);

/** Quickly check whether the block is already sorted. If the block is not sorted - returns false as fast as possible.
  */
bool isAlreadySorted(const Block & block, const SortDescription & description);

/// Check if the permutation is identity (we can skip sorting).
bool isIdentityPermutation(IColumn::PermutationView permutation, size_t limit);
}
