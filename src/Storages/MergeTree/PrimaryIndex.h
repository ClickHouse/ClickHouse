#pragma once

#include <Columns/IColumn_fwd.h>

namespace DB
{

/// The columns of the primary index of a part that are in memory: the key of the first row of every mark.
struct PrimaryIndex : public Columns
{
    PrimaryIndex(Columns columns, size_t filter_columns_) : Columns(std::move(columns)), filter_columns(filter_columns_) {}

    /// The index analysis of a filter uses only the first `filter_columns` columns. The last of them changes in almost
    /// every mark, so the columns after it exclude hardly any granules, but would be compared at every step.
    size_t filter_columns;
};

}
