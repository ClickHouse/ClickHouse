#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/types.h>
#include <memory>
#include <mutex>
#include <string_view>

namespace DB
{

/// All readers of one column in a `min` or `max` query share the bounds of complete granules.
/// Once a reader sees ["A...", "Z..."], another can skip ["B...", "Y..."] even if the
/// actual strings extend beyond the stored prefixes. A tie can still depend on the suffix.
class StringAggregateBounds
{
public:
    StringAggregateBounds(bool need_min_, bool need_max_) : need_min(need_min_), need_max(need_max_) {}

    const bool need_min;
    const bool need_max;

    /// Publishes both bounds and returns whether the reader can use them in place of the rows.
    /// The caller guarantees that every row of the granule contributes to the same aggregate.
    bool observe(std::string_view minimum, bool min_truncated, std::string_view maximum, bool max_truncated)
    {
        std::lock_guard lock(mutex);
        const bool know_min = !need_min || !min_truncated || (seen && (low < minimum || (low == minimum && !low_prefix)));
        const bool know_max = !need_max || !max_truncated || (seen && high > maximum);
        if (need_min && (!seen || minimum < low || (minimum == low && !min_truncated && low_prefix)))
        {
            low = minimum;
            low_prefix = min_truncated;
        }
        if (need_max && (!seen || high < maximum))
            high = maximum;
        seen = true;
        return know_min && know_max;
    }

private:
    std::mutex mutex;
    String low;
    String high;
    bool low_prefix = false;
    bool seen = false;
};

using StringAggregateBoundsByColumn = UnorderedMapWithMemoryTracking<String, std::shared_ptr<StringAggregateBounds>>;

}
