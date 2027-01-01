#pragma once

#include <Columns/IColumn_fwd.h>
#include <Core/Types.h>
#include <DataTypes/IDataType_fwd.h>
#include <Interpreters/Context_fwd.h>

#include <optional>

namespace DB
{

class IQueryTreeNode;

/// A scalar subquery that reads one tensor from a table of the `MergeTree` family, so that its result depends on nothing but the
/// parts of the table: `SELECT tensor FROM table WHERE key = 1`. A model consists of hundreds of them, and all of its queries read the same.
struct TensorScalar
{
    UInt128 key;
    DataTypePtr type;
    String name;

    /// Null for other subqueries, and if there is no cache. Checks the access of the user, since the subquery is not executed
    /// if its result is in the cache.
    static std::optional<TensorScalar> tryCreate(const IQueryTreeNode & subquery, const ContextPtr & context);

    /// Null if it is not in the cache.
    ColumnPtr tryGet(const ContextPtr & context) const;

    /// Returns the column in the cache, a copy of `column`, whose memory belongs to the query.
    ColumnPtr add(const IColumn & column, const ContextPtr & context) const;
};

}
