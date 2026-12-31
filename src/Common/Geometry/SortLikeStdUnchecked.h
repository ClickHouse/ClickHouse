#pragma once

#include <base/types.h>

/// The declaration is apart from `SortLikeStd.h`, so that the source that defines the function includes nothing
/// of the geometry kernel: that source is built in another mode of the standard library (see `SortLikeStdUnchecked.cpp`).

namespace DB::Geo::Detail
{

/// The number of an element of a range that is being sorted.
/// It is a structure on purpose. The algorithm of `std::sort` depends on the type of the elements in one place:
/// when it falls back to a heap sort, libc++ builds the heap in another way if the elements are numbers,
/// whatever the comparison is. Boost.Geometry sorts records, so records are sorted here as well.
struct ElementIndex
{
    UInt32 value;
};

/** `std::sort` of `indices[0]` ... `indices[count - 1]` with the comparison `less(left, right, context)`,
  * which can be any deterministic function: the algorithm of the standard library runs without the checks of
  * the library, over iterators that do not let it read or write outside of the array.
  *
  * Returns true if the algorithm has finished: then the array has what `std::sort` of the library makes of it
  * with this comparison. Returns false if the algorithm has tried to leave the array or has made
  * `max_comparisons` comparisons; the contents of the array are unspecified then.
  *
  * The indices stand for the elements of a range (see `tryStdSortOfLongRange` in `SortLikeStd.h`): the algorithm
  * of `std::sort` asks the comparison about pairs of elements and moves the elements, and neither depends on what
  * the elements are (if they are records, see above), so sorting the indices of the elements makes the same
  * comparisons and the same permutation as sorting the elements.
  */
bool stdSortOfIndices(ElementIndex * indices, size_t count, bool (*less)(ElementIndex left, ElementIndex right, void * context), void * context, size_t max_comparisons);

}
