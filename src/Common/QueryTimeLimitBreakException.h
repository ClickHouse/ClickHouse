#pragma once

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int TIMEOUT_EXCEEDED;
}

/// `TIMEOUT_EXCEEDED` thrown by code that has no partial result to return when `QueryStatus::checkTimeLimit`
/// returns false, i.e. when the query's own deadline passed under `timeout_overflow_mode = 'break'`.
/// The pipeline executor recognizes it by its type and stops the query as its own time check does, so `break`
/// still returns a partial result. A `TIMEOUT_EXCEEDED` from an operation's own timeout (such as
/// `wait_for_async_insert_timeout`) stays a plain `Exception` and keeps failing the query.
class QueryTimeLimitBreakException final : public Exception
{
public:
    template <typename... Args>
    explicit QueryTimeLimitBreakException(FormatStringHelper<Args...> fmt, Args &&... args)
        : Exception(fmt.format(std::forward<Args>(args)...), ErrorCodes::TIMEOUT_EXCEEDED)
    {
    }

    /// Without these overrides `copyMutableException` slices the exception back to a plain `Exception`.
    QueryTimeLimitBreakException * clone() const override { return new QueryTimeLimitBreakException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

private:
    const char * name() const noexcept override { return "DB::QueryTimeLimitBreakException"; }
    const char * className() const noexcept override { return "DB::QueryTimeLimitBreakException"; }
};

}
