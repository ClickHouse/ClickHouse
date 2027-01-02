#pragma once

namespace DB::S3
{

/// Opt in for the duration of a prefetch or marks-loading operation.
/// Remote I/O jobs copy the opt-in and inherit the submitting query's thread group.
class ReadCancellationScope
{
public:
    explicit ReadCancellationScope(bool enabled);
    ~ReadCancellationScope();

    ReadCancellationScope(const ReadCancellationScope &) = delete;
    ReadCancellationScope & operator=(const ReadCancellationScope &) = delete;

    static bool isEnabled();
    static bool isSelect();
    static bool isCancelled();
    static void check(bool enabled = isEnabled());

private:
    bool previous;
};

}
