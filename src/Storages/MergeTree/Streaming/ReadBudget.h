#pragma once

#include <Storages/SelectQueryInfo.h>

#include <Interpreters/Context_fwd.h>

#include <QueryPipeline/ReadProgressCallback.h>

#include <base/defines.h>
#include <base/types.h>

#include <memory>
#include <mutex>

namespace DB
{

class ReadBudget
{
public:
    ReadBudget(const ContextPtr & context, std::shared_ptr<const StorageLimitsList> limits_);

    [[nodiscard]] bool tryAccount(UInt64 rows, UInt64 bytes);
    [[nodiscard]] bool isExhausted();

private:
    const std::shared_ptr<const StorageLimitsList> limits;

    std::mutex mutex;
    ReadProgressCallback progress TSA_GUARDED_BY(mutex);
    bool is_exhausted TSA_GUARDED_BY(mutex) = false;
};

using ReadBudgetPtr = std::shared_ptr<ReadBudget>;

ReadBudgetPtr tryCreateReadBudget(const SelectQueryInfo & query_info, const ContextPtr & context);

}
