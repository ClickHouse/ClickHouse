#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/types.h>

namespace DB
{

/// The names in the query of the right columns of a join that reads the data of a `Join` table.
/// The blocks of such a join keep the names of the storage columns. A name without a label is the same in both.
class JoinRightColumnLabels
{
public:
    /// A later label replaces an earlier label of the same name.
    void set(const String & name, const String & label) { labels[name] = label; }

    [[nodiscard]] String get(const String & name) const
    {
        auto it = labels.find(name);
        return it == labels.end() ? name : it->second;
    }

private:
    UnorderedMapWithMemoryTracking<String, String> labels;
};

}
