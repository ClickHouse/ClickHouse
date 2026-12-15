#pragma once

/// Inherit from it to make a class non-copyable.
/// As with `noncopyable`, the derived class is not movable either, unless it declares the move operations itself.
class noncopyable
{
protected:
    constexpr noncopyable() = default;
    ~noncopyable() = default;

public:
    noncopyable(const noncopyable &) = delete;
    noncopyable & operator=(const noncopyable &) = delete;
};
