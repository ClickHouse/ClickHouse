#pragma once

#include <base/types.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <memory>

namespace DB
{

/// A comparison splits lengths into two classes. For `s.size > 5` they are [0, 5] and [6, ...].
/// The comparison has the same result on any representative of each class, including when
/// reversed or negated. Use only when this comparison is the sole consumer of `s.size`.
struct StringSizePredicate
{
    UInt64 threshold;
    bool equality;
    bool inverted;

    [[nodiscard]] bool classify(UInt64 length) const { return (equality ? length == threshold : length >= threshold) != inverted; }
    [[nodiscard]] bool testsEmptiness() const { return threshold == (equality ? 0 : 1); }

    /// Order the representatives so that the comparison yields [0, 1]. For `s.size <= 5`
    /// use [6, 0], for `s.size > 5` use [0, 6]. The indexes are then the final filter.
    [[nodiscard]] UInt64 representative(bool matches) const
    {
        if (matches != inverted)
            return threshold;
        return threshold == 0 ? 1 : 0;
    }
};

using StringSizePredicates = UnorderedMapWithMemoryTracking<String, StringSizePredicate>;
using StringSizePredicatesPtr = std::shared_ptr<const StringSizePredicates>;

}
