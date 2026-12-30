#pragma once

#include <Interpreters/Context_fwd.h>

#include <QueryPipeline/ReadProgressCallback.h>

#include <Common/Stopwatch.h>
#include <Common/WakeupFd.h>

#include <base/types.h>

#include <memory>
#include <optional>

namespace DB
{

class ReadBudget
{
public:
    ReadBudget(const ContextPtr & context, std::shared_ptr<const StorageLimitsList> limits_, WakeupFdPtr wake);

    /// Adds a part to what the query is going to read. False when the budget is exhausted.
    [[nodiscard]] bool tryAccount(UInt64 rows, UInt64 bytes);

    /// True when a size limit is reached, the time limit has passed or the query is killed.
    [[nodiscard]] bool isExhausted();

    /// Milliseconds left until the time limit of the read: zero when it has passed, none when there is no limit or the budget is exhausted.
    [[nodiscard]] std::optional<Int64> getRemainingTimeMs() const;

private:
    const std::shared_ptr<const StorageLimitsList> limits;
    const std::optional<UInt64> time_limit_us;

    ReadProgressCallback progress;
    Stopwatch watch;
    bool is_exhausted = false;
};

}
