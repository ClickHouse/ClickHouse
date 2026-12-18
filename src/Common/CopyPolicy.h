#pragma once

#include <functional>
#include <utility>

namespace DB
{

/// Members that let their owner keep the default copy operations, so that a member added later is copied unless it is
/// declared with one of these.

/// A member that a copy of its owner does not inherit: the copy is value-initialized (a mutex, a per-query cache).
template <typename T>
struct ResetOnCopy : T
{
    using T::T;
    using T::operator=;

    ResetOnCopy() = default;
    ResetOnCopy(const ResetOnCopy &) : T() {}
    ResetOnCopy & operator=(const ResetOnCopy &) = delete;
};

/// Holds the function instead of being one: `std::function` would take a callable `ResetOnCopy` as the function to wrap,
/// and wrap a copy of it, which is empty. Not callable, so that such a conversion does not compile.
template <typename Result, typename... Arguments>
class ResetOnCopy<std::function<Result(Arguments...)>>
{
public:
    using Function = std::function<Result(Arguments...)>;

    ResetOnCopy() = default;
    ResetOnCopy(const ResetOnCopy &) {}
    ResetOnCopy & operator=(const ResetOnCopy &) = delete;
    ResetOnCopy & operator=(Function function_)
    {
        function = std::move(function_);
        return *this;
    }

    const Function & get() const { return function; }

private:
    Function function;
};

/// A smart pointer that a copy of its owner gets with a copy of the pointed object, not a shared one. The owner keeps
/// both of its defaulted copy operations, since this copies and assigns the pointed object rather than the pointer.
template <typename Pointer>
struct DeepCopyPtr : Pointer
{
    using Pointer::Pointer;
    using Pointer::operator=;

    DeepCopyPtr() = default;
    DeepCopyPtr(Pointer pointer) : Pointer(std::move(pointer)) {} /// NOLINT(google-explicit-constructor)
    DeepCopyPtr(const DeepCopyPtr & other)
        : Pointer(other ? Pointer(new typename Pointer::element_type(*other)) : Pointer())
    {
    }
    DeepCopyPtr(DeepCopyPtr &&) noexcept = default;
    DeepCopyPtr & operator=(const DeepCopyPtr & other)
    {
        /// Copied into a temporary first, so that a throw leaves the pointed object as it was. The self-check also
        /// spares a copy of it, and `cert-oop54-cpp` does not recognize the idiom without one.
        if (this != &other)
            *this = DeepCopyPtr(other);
        return *this;
    }
    DeepCopyPtr & operator=(DeepCopyPtr &&) noexcept = default;
};

}
