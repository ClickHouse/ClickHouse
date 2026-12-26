/** `std::sort` of the standard library without the checks of the standard library.
  *
  * This is the only source that is built with the hardening of libc++ switched off, and it has nothing but one call
  * of `std::sort`. The mode is changed here, before the first header is included, and not in the build files:
  * what is built this way is in front of the reader.
  *
  * Why. Boost.Geometry sorts with `std::sort` and comparisons that are not always strict weak orderings
  * (see `SortLikeStd.h`). The behaviour of `std::sort` is undefined then, but its algorithm still makes some
  * permutation most of the time, and the results of the geometric functions were made of that permutation. The same
  * results need the same algorithm with the same comparison. The hardened libc++ checks, inside the algorithm, that
  * it is not about to leave the range, and terminates the program if it is; so the hardened algorithm cannot be
  * called with a comparison that is not known to be an ordering. Here the algorithm runs without those checks, and
  * - the iterators check every access to an element: the algorithm cannot read or write outside of the array;
  * - the number of comparisons is limited: the algorithm cannot run forever.
  * Either way the call ends with an exception that is caught here, and the caller sorts in its own way.
  * These two guards replace the checks of the library, whatever the comparison answers. (And the caller makes sure
  * that what the algorithm has left in the array is a permutation of what was there.)
  *
  * The guards rely on one property of the library: a check that is switched off is nothing at all. If it were
  * an assumption given to the compiler instead, an assumption that does not hold could remove the guards.
  * In libc++ the checks that are switched off expand to nothing.
  *
  * Why it can be linked with the rest of the program. libc++ puts the hardening mode into the ABI tag of its inline
  * functions, so that translation units built with different modes get different instantiations of the same
  * templates and can be linked together. Nothing of this source is instantiated anywhere else: the iterator and
  * the comparison are local to it. Nothing of the geometry kernel is included here but the declaration of
  * the function, and nothing else should be added to this source.
  *
  * With libstdc++ the two lines below mean nothing: its `std::sort` has no checks.
  */
#if defined(_LIBCPP_VERSION)
#    error "A header of libc++ has been included before this source has chosen the hardening mode"
#endif
#if defined(__clang__)
#    pragma clang diagnostic push
/// The name of the macro belongs to the library: it is the documented way to choose the mode.
#    pragma clang diagnostic ignored "-Wreserved-macro-identifier"
#endif
#undef _LIBCPP_HARDENING_MODE
/// NOLINTNEXTLINE(bugprone-reserved-identifier, cert-dcl37-c, cert-dcl51-cpp): the macro of the library, as said above.
#define _LIBCPP_HARDENING_MODE _LIBCPP_HARDENING_MODE_NONE
#if defined(__clang__)
#    pragma clang diagnostic pop
#endif

#include <Common/Geometry/SortLikeStdUnchecked.h>

#include <algorithm>
#include <compare>
#include <cstddef>
#include <exception>
#include <iterator>

#if defined(_LIBCPP_VERSION)
#    if _LIBCPP_HARDENING_MODE != _LIBCPP_HARDENING_MODE_NONE
#        error "The hardening of libc++ is expected to be switched off in this source"
#    endif
#    if defined(_LIBCPP_NO_ABI_TAG)
#        error "Without the ABI tags of libc++ this source cannot be linked with sources built with another hardening mode"
#    endif
#endif

namespace DB::Geo::Detail
{

namespace
{

/// The algorithm has tried to leave the array, or has made too many comparisons.
struct SortHasFailed : public std::exception
{
};

/// An iterator over an array that does not let an algorithm read or write outside of the array.
/// It can point anywhere; an access to what it points to is checked.
/// It has all the operations of a random access iterator: which of them `std::sort` uses depends on the library.
#if defined(__clang__)
#    pragma clang diagnostic push
#    pragma clang diagnostic ignored "-Wunused-member-function"
#    pragma clang diagnostic ignored "-Wunused-function"
#endif
class CheckedIndexIterator
{
public:
    using iterator_category = std::random_access_iterator_tag;
    using value_type = ElementIndex;
    using difference_type = std::ptrdiff_t;
    using pointer = ElementIndex *;
    using reference = ElementIndex &;

    CheckedIndexIterator() = default;
    CheckedIndexIterator(ElementIndex * data_, difference_type size_, difference_type position_) : data(data_), size(size_), position(position_) {}

    reference operator*() const
    {
        if (position < 0 || position >= size)
            throw SortHasFailed();
        return data[position];
    }

    pointer operator->() const { return &**this; }
    reference operator[](difference_type offset) const { return *(*this + offset); }

    CheckedIndexIterator & operator++()
    {
        ++position;
        return *this;
    }

    CheckedIndexIterator operator++(int)
    {
        CheckedIndexIterator res = *this;
        ++position;
        return res;
    }

    CheckedIndexIterator & operator--()
    {
        --position;
        return *this;
    }

    CheckedIndexIterator operator--(int)
    {
        CheckedIndexIterator res = *this;
        --position;
        return res;
    }

    CheckedIndexIterator & operator+=(difference_type offset)
    {
        position += offset;
        return *this;
    }

    CheckedIndexIterator & operator-=(difference_type offset)
    {
        position -= offset;
        return *this;
    }

    friend CheckedIndexIterator operator+(CheckedIndexIterator it, difference_type offset) { return it += offset; }
    friend CheckedIndexIterator operator+(difference_type offset, CheckedIndexIterator it) { return it += offset; }
    friend CheckedIndexIterator operator-(CheckedIndexIterator it, difference_type offset) { return it -= offset; }
    friend difference_type operator-(const CheckedIndexIterator & left, const CheckedIndexIterator & right) { return left.position - right.position; }
    friend bool operator==(const CheckedIndexIterator & left, const CheckedIndexIterator & right) { return left.position == right.position; }
    friend auto operator<=>(const CheckedIndexIterator & left, const CheckedIndexIterator & right) { return left.position <=> right.position; }

private:
    ElementIndex * data = nullptr;
    difference_type size = 0;
    difference_type position = 0;
};
#if defined(__clang__)
#    pragma clang diagnostic pop
#endif

}

bool stdSortOfIndices(ElementIndex * indices, size_t count, bool (*less)(ElementIndex left, ElementIndex right, void * context), void * context, size_t max_comparisons)
{
    size_t comparisons_left = max_comparisons;
    try
    {
        /// The algorithm has to be the one that sorts records with any comparison: the libraries have other
        /// algorithms for numbers compared by `std::less`, and other parts of the algorithm for numbers compared
        /// by anything. So the elements are records (`ElementIndex`), and the comparison is a function object of its own.
        const auto size = static_cast<std::ptrdiff_t>(count);
        std::sort(CheckedIndexIterator(indices, size, 0), CheckedIndexIterator(indices, size, size), [&](ElementIndex left, ElementIndex right)
        {
            if (comparisons_left == 0)
                throw SortHasFailed();
            --comparisons_left;
            return less(left, right, context);
        });
        return true;
    }
    catch (const SortHasFailed &)
    {
        return false;
    }
}

}
