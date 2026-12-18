#pragma once

#include <Interpreters/Context_fwd.h>

#include <QueryPipeline/ReadProgressCallback.h>

#include <base/types.h>

#include <memory>

namespace DB
{

class ReadBudget
{
public:
    ReadBudget(const ContextPtr & context, std::shared_ptr<const StorageLimitsList> limits_);

    [[nodiscard]] bool hasLimits() const;
    [[nodiscard]] bool tryAccount(UInt64 rows, UInt64 bytes);
    [[nodiscard]] bool isExhausted();

private:
    const std::shared_ptr<const StorageLimitsList> limits;
    const bool has_limits;

    ReadProgressCallback progress;
    bool is_exhausted = false;
};

}
