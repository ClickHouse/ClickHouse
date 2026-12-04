#pragma once

#include <Storages/SelectQueryInfo.h>

#include <QueryPipeline/SizeLimits.h>

#include <base/defines.h>
#include <base/types.h>

#include <memory>
#include <mutex>

namespace DB
{

class ReadBudget
{
public:
    ReadBudget(SizeLimits break_limits_, SizeLimits throw_limits_);

    [[nodiscard]] bool canAccount(UInt64 rows, UInt64 bytes) const;
    [[nodiscard]] bool tryAccount(UInt64 rows, UInt64 bytes);

private:
    const SizeLimits break_limits;
    const SizeLimits throw_limits;

    mutable std::mutex mutex;
    UInt64 accounted_rows TSA_GUARDED_BY(mutex) = 0;
    UInt64 accounted_bytes TSA_GUARDED_BY(mutex) = 0;
};

using ReadBudgetPtr = std::shared_ptr<ReadBudget>;

ReadBudgetPtr tryCreateReadBudget(const SelectQueryInfo & query_info);

}
