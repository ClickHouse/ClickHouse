#include <DataTypes/Serializations/PrefixReadCancellationChecker.h>

#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int QUERY_WAS_CANCELLED;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
    extern const int TIMEOUT_EXCEEDED;
}

/// Opaque to the optimizer: inlined, one thread's address could be reused after a coroutine resumes on another.
__attribute__((noinline)) PrefixReadCancellationChecker::ThrottleState & PrefixReadCancellationChecker::throttleState()
{
    __asm__ __volatile__("" ::: "memory");
    static thread_local ThrottleState state;
    return state;
}

void PrefixReadCancellationChecker::throwIfCancelled()
{
    try
    {
        CurrentThread::checkIfNotCancelled();
    }
    catch (const Exception & e)
    {
        /// Copy-constructs, so `code()` and the message survive; only the dynamic type changes.
        throw PrefixReadCancelledException(e);
    }
    /// A cause that is not a `DB::Exception` propagates untouched: it cannot be copied into one
    /// without losing information, so the readers fall back to `isRetryableException` for it.
}

bool isPrefixReadCancelled(std::exception_ptr exception_ptr)
{
    if (!exception_ptr)
        return false;

    try
    {
        std::rethrow_exception(exception_ptr);
    }
    catch (const PrefixReadCancelledException &)
    {
        return true;
    }
    catch (...) /// NOLINT(bugprone-empty-catch)
    {
        /// Ok: the rethrow is only a type test, so any other type means this was not a cancellation.
    }

    return false;
}

/// True when the current query has been killed (including by the watchdog for `max_execution_time`)
/// or has run past `max_execution_time` with `timeout_overflow_mode = 'throw'`. With `'break'` such a
/// query is neither killed nor throws for its limit.
static bool isCurrentQueryKilledOrTimedOut()
{
    if (!CurrentThread::isInitialized())
        return false;

    if (CurrentThread::get().isQueryCanceled())
        return true;

    if (auto query_context = CurrentThread::tryGetQueryContext())
        if (auto query_status = query_context->getProcessListElementSafe())
            return query_status->isKilled()
                || (query_status->getTimeoutOverflowMode() == OverflowMode::THROW && !query_status->checkTimeLimitSoft());

    return false;
}

/// A query that was killed or hit `max_execution_time` can throw from inside a part read, e.g. from
/// `FileSegment::wait`, from the S3 client or from the marks loader. Such an exception says nothing
/// about the data on disk, so a reader must not report the part as broken because of it.
/// This is deliberately not part of `isRetryableException`: inside `checkDataPart` a retryable
/// exception yields empty checksums, and a cancelled `CHECK TABLE` would then pass an unchecked part.
///
/// `TIMEOUT_EXCEEDED` is not specific to the query's own limit: e.g. `ReadWriteBufferFromHTTP` throws it
/// when a single request misses its deadline, and lock and coordination waits throw it as well. So it
/// counts as a cancellation only while `isCurrentQueryKilledOrTimedOut` holds.
bool isQueryCancellation(std::exception_ptr exception_ptr)
{
    try
    {
        rethrow_exception(exception_ptr);
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::QUERY_WAS_CANCELLED || e.code() == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
            return true;
        if (e.code() == ErrorCodes::TIMEOUT_EXCEEDED)
            return isCurrentQueryKilledOrTimedOut();
        return false;
    }
    catch (...)
    {
        /// Ok: only a `DB::Exception` can carry a cancellation code.
        return false;
    }
}

}
