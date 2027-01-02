#pragma once

#include <Common/Exception.h>

namespace DB
{

/// Distinguishes a cancelled read from a storage failure with the same error code.
class QueryReadCancellationException final : public Exception
{
public:
    explicit QueryReadCancellationException(const Exception & exception)
        : Exception(exception)
    {
    }

    QueryReadCancellationException * clone() const override
    {
        return new QueryReadCancellationException(*this);
    }

    void rethrow() const override
    {
        throw *this; /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)
    }
};

}
