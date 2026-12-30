#pragma once

#include <atomic>
#include <memory>

namespace DB
{

/// How many rows a `LIMIT` has received, for the steps below it that hold rows back.
struct LimitProgress
{
    explicit LimitProgress(size_t limit_) : limit(limit_) {}

    /// The rows it needs, the `OFFSET` included; zero when not known.
    const size_t limit;
    std::atomic<size_t> received_rows = 0;
};

using LimitProgressPtr = std::shared_ptr<LimitProgress>;

}
