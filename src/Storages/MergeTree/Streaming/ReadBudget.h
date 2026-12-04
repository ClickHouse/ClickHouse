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
    explicit ReadBudget(SizeLimits limits_);

    [[nodiscard]] bool canAccount(UInt64 rows, UInt64 bytes) const;
    [[nodiscard]] bool tryAccount(UInt64 rows, UInt64 bytes);

private:
    const SizeLimits limits;

    mutable std::mutex mutex;
    UInt64 accounted_rows TSA_GUARDED_BY(mutex) = 0;
    UInt64 accounted_bytes TSA_GUARDED_BY(mutex) = 0;
};

using ReadBudgetPtr = std::shared_ptr<ReadBudget>;

ReadBudgetPtr tryCreateReadBudget(const SelectQueryInfo & query_info);

}
