#pragma once

#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <optional>
#include <string_view>

namespace DB
{

/// Reads strings in place. For values `[Paris, Rome]` and indexes `[1, 0, 1]`, rows 0 and 2
/// both read the bytes of Rome at position 1. A plain column uses the row itself as the position.
/// The values and indexes must stay alive and unchanged while the view is in use.
class ColumnStringView
{
public:
    [[nodiscard]] static bool canRead(const IColumn & column)
    {
        const auto * replicated = typeid_cast<const ColumnReplicated *>(&column);
        return typeid_cast<const ColumnString *>(replicated ? replicated->getNestedColumn().get() : &column) != nullptr;
    }

    explicit ColumnStringView(const IColumn & column)
    {
        if (const auto * replicated = typeid_cast<const ColumnReplicated *>(&column))
        {
            values = assert_cast<const ColumnString *>(replicated->getNestedColumn().get());
            positions.emplace(replicated->getIndexes());
        }
        else
            values = assert_cast<const ColumnString *>(&column);
    }

    /// The caller handles nulls separately when supplying dictionary values and indexes.
    ColumnStringView(const ColumnString & values_, const ColumnIndex & indexes)
        : values(&values_), positions(indexes)
    {
    }

    [[nodiscard]] const ColumnString & getValues() const { return *values; }
    [[nodiscard]] bool hasIndexes() const { return positions.has_value(); }
    [[nodiscard]] size_t positionOf(size_t row) const { return positions ? (*positions)[row] : row; }

    [[nodiscard]] std::string_view operator[](size_t row) const
    {
        return values->getDataAt(positionOf(row));
    }

private:
    const ColumnString * values;
    std::optional<ColumnIndexView> positions;
};

}
