#pragma once

#include <Columns/IColumn.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

/// Two expressions can need the same argument expanded, e.g. when each combines
/// a replicated string with a different plain column. Expand it once and share the
/// result until the last use or a change of rows. Owning the original column as the
/// key prevents a different column from reusing its address.
class ReplicatedColumnCache
{
public:
    [[nodiscard]] ColumnPtr getFull(const ColumnPtr & column)
    {
        chassert(column->isReplicated());
        if (auto it = full_columns.find(column); it != full_columns.end())
            return it->second;
        return full_columns.emplace(column, column->convertToFullColumnIfReplicated()).first->second;
    }

    void erase(const ColumnPtr & column)
    {
        if (!full_columns.empty())
            full_columns.erase(column);
    }

    void clear() { full_columns.clear(); }

private:
    UnorderedMapWithMemoryTracking<ColumnPtr, ColumnPtr, std::hash<boost::intrusive_ptr<const IColumn>>> full_columns;
};

}
