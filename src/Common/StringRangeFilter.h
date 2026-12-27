#pragma once

#include <base/types.h>

#include <memory>
#include <string_view>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Tests whether a whole range can be skipped before evaluating expressions on the rows.
/// The range is in byte order. A comparison, a top-K threshold without collation or the exact
/// set of join keys can each prove that no matching value lies in the range.
class IStringRangeFilter
{
public:
    virtual ~IStringRangeFilter() = default;

    /// Rejects the inclusive range from `low` to `high` only if the query needs none of its values.
    /// A truncated upper bound includes every string with that prefix. For example, `"da"` lies
    /// outside `["b", "d"]` when the upper bound is exact, but inside when `"d"` is a prefix.
    [[nodiscard]] virtual bool rejects(std::string_view low, std::string_view high, bool high_is_prefix) const = 0;
};

using StringRangeFilterPtr = std::shared_ptr<const IStringRangeFilter>;

/// Groups filters by column name. Any one filter can reject a range.
using StringRangeFilters = UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<StringRangeFilterPtr>>;
using StringRangeFiltersPtr = std::shared_ptr<const StringRangeFilters>;

}
