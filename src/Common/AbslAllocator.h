#pragma once

#include <Common/LockMemoryExceptionInThread.h>

#include <memory>
#include <type_traits>

namespace DB
{

/// Abseil hash tables and B-trees are not exception-safe: a throwing allocation or element construction leaves them corrupt.
/// So `MEMORY_LIMIT_EXCEEDED` is blocked in both; the memory is still tracked.
template <typename T>
struct AbslAllocator
{
    using value_type = T;
    using is_always_equal = std::true_type;

    AbslAllocator() = default;

    template <typename U>
    constexpr AbslAllocator(const AbslAllocator<U> &) noexcept /// NOLINT(google-explicit-constructor)
    {
    }

    [[nodiscard]] T * allocate(size_t n)
    {
        LockMemoryExceptionInThread lock(VariableContext::Global);
        return std::allocator<T>().allocate(n);
    }

    void deallocate(T * p, size_t n) noexcept { std::allocator<T>().deallocate(p, n); }

    template <typename U, typename... Args>
    void construct(U * p, Args &&... args)
    {
        if constexpr (std::is_nothrow_constructible_v<U, Args...>)
        {
            std::construct_at(p, std::forward<Args>(args)...);
        }
        else
        {
            LockMemoryExceptionInThread lock(VariableContext::Global);
            std::construct_at(p, std::forward<Args>(args)...);
        }
    }
};

template <typename T, typename U>
constexpr bool operator==(const AbslAllocator<T> &, const AbslAllocator<U> &)
{
    return true;
}

}
