#pragma once

#include "config.h"

#if USE_EXPRESSION_JIT

#include <Columns/IColumn_fwd.h>

#include <cstddef>


namespace DB
{

/** ColumnData structure to pass into compiled function.
  * data is raw column data.
  * null_data is null map column raw data.
  */
struct ColumnData
{
    const char * data = nullptr;
    const char * null_data = nullptr;
    const char * offset_data = nullptr; // For String type, points to offsets data
};

/** Returns ColumnData for column.
  * If constant column is passed, LOGICAL_ERROR will be thrown.
  */
ColumnData getColumnData(const IColumn * column, size_t skip_rows = 0);

/** Returns ColumnData for the column the compiled code writes to.
  * Unlike `getColumnData`, it creates the null map of a `Nullable` column if it is absent.
  */
ColumnData getMutableColumnData(IColumn * column, size_t skip_rows = 0);

using ColumnDataRowsSize = size_t;

/// A compiled expression: computes the last column of `columns` from the others, for `rows` rows.
using JITCompiledFunction = void (*)(ColumnDataRowsSize, ColumnData *);

}

#endif
