#pragma once

#include <Common/PODArray_fwd.h>
#include <base/defines.h>

#include <span>
#include <type_traits>

namespace DB
{

/** A non-owning reference to a contiguous sequence of elements (a pointer and a size),
  * located in a memory region with the same guarantees as `PaddedPODArray` provides:
  * - it is possible to read `PADDING_FOR_SIMD - 1` bytes after the end of the sequence,
  *   which allows optimistic reading with unaligned SIMD instructions;
  * - it is possible to read the element at the index -1, and it is zero,
  *   which allows converting an array of offsets to an array of sizes without a branch for the first element.
  *
  * This is what the code needs to read the data of a column, such as its values, offsets, a filter, or a null map.
  * Such code should take `PaddedSpan<const T>` by value instead of `const PaddedPODArray<T> &`,
  * so it does not depend on what owns the memory and how it was allocated.
  *
  * It is similar to `std::span`, with the following differences:
  * - the guarantees about the padding, so it can be created only from a memory region that has them;
  * - the same interface for reading as `PODArray` has: the index is signed to access the -1th element,
  *   and it is allowed to form a reference to the element past the end (expressions like `&span[span.size()]`);
  * - no bounds checking in release builds, while `std::span` has it in the hardened mode of `libc++`.
  *
  * Same as with `std::span` and `std::string_view`, the object does not extend the lifetime of the memory:
  * it must not outlive the array it refers to, and it becomes invalid when that array is resized.
  */
template <typename T>
class PaddedSpan
{
public:
    using element_type = T;
    using value_type = std::remove_cv_t<T>;
    using iterator = T *;
    using const_iterator = const T *;

    /// The number of bytes that can be read after the end of the sequence, same as in `PaddedPODArray`.
    /// Generic code checks it to know that the memory is padded (see the concept `PaddedBufferStorage`).
    static constexpr size_t pad_right = PADDING_FOR_SIMD - 1;

    /// The implicit conversions from `PaddedPODArray` allow passing an array where a span is expected.
    /// A span of mutable elements can be created only from a mutable array.

    template <size_t initial_bytes, typename TAllocator>
    PaddedSpan(const PaddedPODArray<value_type, initial_bytes, TAllocator> & array) /// NOLINT(google-explicit-constructor)
        requires std::is_const_v<T>
        : start(array.data())
        , count(array.size())
    {
    }

    template <size_t initial_bytes, typename TAllocator>
    PaddedSpan(PaddedPODArray<value_type, initial_bytes, TAllocator> & array) /// NOLINT(google-explicit-constructor)
        requires (!std::is_const_v<T>)
        : start(array.data())
        , count(array.size())
    {
    }

    /// A span of mutable elements can be used as a span of constant elements.
    template <typename U>
    PaddedSpan(PaddedSpan<U> other) /// NOLINT(google-explicit-constructor)
        requires (std::is_const_v<T> && std::is_same_v<U, value_type>)
        : start(other.data())
        , count(other.size())
    {
    }

    [[nodiscard]] bool empty() const { return count == 0; }
    [[nodiscard]] size_t size() const { return count; }

    [[nodiscard]] T * data() const { return start; }

    /// The index is signed to access -1th element without pointer overflow.
    T & operator[](ssize_t n) const
    {
        /// <= size, because taking address of one element past memory range is Ok in C++ (expression like &arr[arr.size()] is perfectly valid).
        chassert(n >= -1 && n <= static_cast<ssize_t>(count));
        return start[n];
    }

    [[nodiscard]] T & front() const { return start[0]; }
    /// Same as in `PODArray`, it is the element at the index -1 if the span is empty.
    [[nodiscard]] T & back() const { return end()[-1]; }

    [[nodiscard]] iterator begin() const { return start; }
    [[nodiscard]] iterator end() const { return start + count; }
    [[nodiscard]] const_iterator cbegin() const { return start; }
    [[nodiscard]] const_iterator cend() const { return start + count; }

    /// Compares the elements, not the pointers, same as the comparison of `PODArray`.
    /// An array can be compared with a span as well, because it converts to the span.
    friend bool operator==(PaddedSpan lhs, PaddedSpan rhs)
    {
        if (lhs.count != rhs.count)
            return false;

        for (size_t i = 0; i < lhs.count; ++i)
            if (lhs.start[i] != rhs.start[i])
                return false;

        return true;
    }

private:
    T * start;
    size_t count;
};

/// `PaddedSpan(array)` is a span of constant elements, whether the array is mutable or not,
/// because this is what the reading code needs. It allows calling a function template
/// that deduces the type of elements from its `PaddedSpan<const T>` argument.
/// For a span of mutable elements, write the type explicitly: `PaddedSpan<T>(array)`.
template <typename T, size_t initial_bytes, typename TAllocator>
PaddedSpan(const PaddedPODArray<T, initial_bytes, TAllocator> &) -> PaddedSpan<const T>;

}

/// Same as for `std::span`: the iterators of a span do not depend on the span object, and the span is cheap to copy.
/// It allows passing the result of a function that returns a span to an algorithm from `std::ranges`
/// and using the iterator it returns.
template <typename T>
inline constexpr bool std::ranges::enable_borrowed_range<DB::PaddedSpan<T>> = true;

template <typename T>
inline constexpr bool std::ranges::enable_view<DB::PaddedSpan<T>> = true;
