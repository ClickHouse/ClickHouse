#pragma once

#include <base/types.h>

#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

/// The total rows to read of the progress bar, counted by all sources of a read of files (`file`, `url`). A Parquet file knows
/// its rows only once it is opened and its footer is read, and the sources open the files a few at a time. The total is
/// reported once, when every file is counted, so that it is never higher than the rows of the files: besides the progress
/// bar, `max_rows_to_read` and `max_estimated_execution_time` check the total of the whole query, and a total can't be
/// lowered once it is reported. Estimating the files not opened yet from their size could make it far too high, since a file
/// of a single repeated value holds many more rows per byte than one of values that don't compress. For the same reason the
/// total is at most the `LIMIT` of a query that reads only up to it (`SelectQueryInfo::trivial_limit`), as in `MergeTree`.
/// No total is reported if the format of a file can't tell its rows.
class RowsToReadTotal
{
public:
    /// `limit_`: the most rows the query reads, 0 if not bounded.
    explicit RowsToReadTotal(size_t num_files_, size_t limit_ = 0);

    /// Counts a file, or a bucket of a split file, with `rows` rows to read (`std::nullopt` if unknown).
    /// Returns the total once every file is counted.
    std::optional<size_t> addFile(std::optional<size_t> rows);

private:
    const size_t num_files;
    const size_t limit;

    std::mutex mutex;
    size_t files_counted = 0;
    size_t rows_counted = 0;
    bool unknown = false;
};

using RowsToReadTotalPtr = std::shared_ptr<RowsToReadTotal>;

}
