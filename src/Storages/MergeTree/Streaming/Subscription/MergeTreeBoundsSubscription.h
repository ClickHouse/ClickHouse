#pragma once

#include <Storages/Streaming/IStreamSubscription.h>

#include <Common/WakeupFd.h>

#include <base/defines.h>
#include <base/types.h>

#include <map>
#include <set>
#include <mutex>

namespace DB
{

/// Per-coordinator subscription holding the per-partition table cursor.
struct MergeTreeBoundsSubscription : public IStreamSubscription
{
    struct Snapshot
    {
        std::map<std::string, Int64> safe_block_numbers;
        bool was_updated = false;
    };

    /// First to last block.
    using BlockRanges = std::map<Int64, Int64>;

public:
    MergeTreeBoundsSubscription(size_t query_subscriptions_count_, size_t current_subscription_index_, bool pins_schema_ = true, bool is_exact_ = false);

    bool pinsSchema() const override { return pins_schema; }

    bool update(std::map<std::string, int64_t> promoted_partitions, std::set<std::string> removed_partitions, std::map<std::string, BlockRanges> new_permanent_gaps = {});
    Snapshot snapshot() const;

    /// Ranges below the safe block that were skipped, because no part can ever appear there. Only if `is_exact`.
    BlockRanges permanentGaps(const std::string & partition_id) const;
    /// A part covers these blocks now, so nobody needs to know about the gaps between them.
    void forgetGaps(const std::string & partition_id, Int64 first, Int64 last);

    /// Disabled subscription will not be updated anymore.
    void disable();
    bool isDisabled() const;

    /// Read end of the wakeup pipe;
    int fd() const { return wake.fd(); }
    void drain() { wake.drain(); }

    const size_t query_subscriptions_count;
    const size_t current_subscription_index;
    const bool pins_schema;
    /// For readers that remember positions: stops before parts that can still be withdrawn, and knows the gaps.
    /// Other streaming reads return such parts at once, like every `SELECT` does.
    const bool is_exact;

private:
    mutable std::mutex mutex;

    /// Local parts information.
    std::map<std::string, Int64> safe_block_numbers TSA_GUARDED_BY(mutex);

    std::map<std::string, BlockRanges> permanent_gaps TSA_GUARDED_BY(mutex);

    /// Runtime information.
    bool is_disabled TSA_GUARDED_BY(mutex) = false;
    bool was_updated TSA_GUARDED_BY(mutex) = false;

    /// Changes notification.
    WakeupFd wake;
};

using MergeTreeBoundsSubscriptionPtr = std::shared_ptr<MergeTreeBoundsSubscription>;

}
