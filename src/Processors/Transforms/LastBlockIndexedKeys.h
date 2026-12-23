#pragma once

#include <Columns/ColumnSparse.h>
#include <Columns/IndexedBlockView.h>

#include <algorithm>

namespace DB
{

/// `DISTINCT` and `LIMIT BY` can prepare, estimate and filter the same chunk in separate calls.
/// A checked insertion can even use a clone. Reuse the prepared keys while the key columns
/// are identical. Another chunk can share their dictionary yet have different indexes.
class LastBlockIndexedKeys
{
public:
    /// The returned keys remain valid until `clear` or a change of input.
    [[nodiscard]] const IndexedValues * find(const Columns & columns, std::span<const size_t> positions)
    {
        if (keys && std::ranges::equal(positions, key_columns,
            [&](size_t position, const ColumnPtr & column) { return columns[position] == column; }))
            return &*keys;

        clear();
        auto prepared = IndexedBlockView(columns).findValues(positions);
        if (!prepared)
            return nullptr;

        for (auto & column : prepared->values)
            column = removeSpecialRepresentations(column);
        for (const size_t position : positions)
            key_columns.push_back(columns[position]);
        return &keys.emplace(std::move(*prepared));
    }

    void clear()
    {
        key_columns.clear();
        keys.reset();
    }

private:
    /// Owning the key columns prevents a later block from reusing their addresses.
    Columns key_columns;
    std::optional<IndexedValues> keys;
};

}
