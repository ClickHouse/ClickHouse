#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

class ISource;

/// The total rows to read of the progress bar, shared by all sources of a read of files. The rows of a file are known once
/// it is opened, so the total is reported when every file is counted, and never if a format can't tell its rows. It must not
/// be an estimate that is too high: it can't be lowered later, and `max_rows_to_read` checks it.
class RowsToReadTotal
{
public:
    /// `limit_`: the most rows the query reads (`SelectQueryInfo::trivial_limit`), 0 if not bounded.
    explicit RowsToReadTotal(size_t num_files_, size_t limit_ = 0);

    /// Counts a file, or a bucket of a split file, with `rows` rows to read (`std::nullopt` if unknown).
    /// Returns the total once every file is counted.
    std::optional<size_t> addFile(std::optional<size_t> rows);

private:
    const size_t num_files;
    const size_t limit;

    std::mutex mutex;
    size_t files_counted TSA_GUARDED_BY(mutex) = 0;
    size_t rows_counted TSA_GUARDED_BY(mutex) = 0;
    bool unknown TSA_GUARDED_BY(mutex) = false;
};

using RowsToReadTotalPtr = std::shared_ptr<RowsToReadTotal>;

/// Counts the files that one source takes in the shared `RowsToReadTotal`, each of them once.
class RowsToReadCounter
{
public:
    /// `total_` is unset if the total is not counted, e.g. for an archive or `urlCluster`.
    RowsToReadCounter(ISource & source_, RowsToReadTotalPtr total_);

    /// The source has taken its next file, if `has_file`. The previous one, if not counted yet, was skipped without being read.
    void nextFile(bool has_file);

    /// Counts the current file if it is not counted yet. The source of the last file reports the total.
    void countFile(std::optional<size_t> rows);

private:
    ISource & source;
    const RowsToReadTotalPtr total;
    bool pending = false;
};

}
