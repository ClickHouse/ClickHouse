#pragma once

namespace DB
{

/// While an instance exists in the current thread, the default implementation for Nulls also runs the nested function
/// on a block without rows, so it checks its arguments as it does for non-Nullable ones.
class CheckNullableArgumentsOnEmptyBlock
{
public:
    CheckNullableArgumentsOnEmptyBlock();
    ~CheckNullableArgumentsOnEmptyBlock();
    CheckNullableArgumentsOnEmptyBlock(const CheckNullableArgumentsOnEmptyBlock &) = delete;
    CheckNullableArgumentsOnEmptyBlock & operator=(const CheckNullableArgumentsOnEmptyBlock &) = delete;

    /// Ends the check in the current thread until the instance is destroyed, because an argument may be a placeholder.
    static void stop();

private:
    bool previous;
};

}
