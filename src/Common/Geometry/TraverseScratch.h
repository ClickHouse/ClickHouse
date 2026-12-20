#pragma once

#include <Common/Geometry/Types.h>

#include <memory>
#include <type_traits>

namespace DB::Geo::Detail
{

/// Memory for the temporary arrays of one call of an algorithm: they are taken from a buffer inside this object
/// (so, on the stack of the caller) while they fit, and from the heap after that.
/// The overlay of two small polygons, the most frequent case by far, then needs no allocation at all.
/// Everything is released at once, when the object is destroyed.
class Scratch /// NOLINT(cppcoreguidelines-pro-type-member-init, hicpp-member-init): the buffer is not initialized on purpose
{
public:
    Scratch() = default; /// NOLINT(cppcoreguidelines-pro-type-member-init, hicpp-member-init): the buffer is not initialized on purpose
    Scratch(const Scratch &) = delete;
    Scratch & operator=(const Scratch &) = delete;

    /// An array of `count` elements, default-initialized (so, not initialized if the type has no initializers).
    template <typename T>
    T * allocate(size_t count)
    {
        static_assert(std::is_trivially_destructible_v<T> && std::is_trivially_copyable_v<T>);
        static_assert(alignof(T) <= alignof(Word));

        const size_t words = (count * sizeof(T) + sizeof(Word) - 1) / sizeof(Word);
        void * memory = nullptr;
        if (words <= inline_words - used_words)
        {
            memory = inline_storage + used_words * sizeof(Word);
            used_words += words;
        }
        else
        {
            heap_blocks.emplace_back(words);
            memory = heap_blocks.back().data();
        }

        /// The elements are created one by one: a new-expression for an array is allowed to take more memory
        /// than the elements need.
        T * res = static_cast<T *>(memory);
        std::uninitialized_default_construct_n(res, count);
        return res;
    }

    /// An array of `count` copies of `value`.
    template <typename T>
    T * allocateFilled(size_t count, const T & value)
    {
        T * res = allocate<T>(count);
        for (size_t i = 0; i < count; ++i)
            res[i] = value;
        return res;
    }

private:
    using Word = UInt64;
    static constexpr size_t inline_words = 768;

    alignas(Word) unsigned char inline_storage[inline_words * sizeof(Word)];
    size_t used_words = 0;
    Vector<Vector<Word>> heap_blocks;
};

}
