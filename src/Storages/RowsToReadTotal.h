#pragma once

#include <base/types.h>

#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>

namespace DB
{

/// The total rows to read of the progress bar, counted by all sources of a read of files (`file`, `url`). A Parquet file knows
/// its rows only once it is opened and its footer is read, and the sources open the files a few at a time. Until every file is
/// counted, the files not counted yet are estimated from their size, at the rows per byte of the files counted so far. A total
/// can only grow, so a newly counted file reports only the increase of the estimate, if any; the last file makes it exact. If
/// the sizes of the files are unknown (the buckets of a split file, a read with a filter, or URLs, whose sizes are known only
/// once they are opened), the total is reported once, when every file is counted. No total is reported if the format of a file
/// can't tell its rows.
///
/// An estimate that is too high can't be taken back. A filter may prune some files and not others, which the files counted so
/// far can't tell, so the files of a read with a filter are not estimated. Otherwise the files are estimated only while the
/// files counted so far (at least `min_agreeing_files`) agree on their rows per byte. Once two disagree, e.g. files of other
/// writers, the total waits for the last file. The more files must agree first, the less likely they all differ from the
/// others by chance.
class RowsToReadTotal
{
public:
    /// `file_sizes_`: the size of each file to read, by path; empty if unknown.
    explicit RowsToReadTotal(size_t num_files_, std::unordered_map<String, size_t> file_sizes_ = {});

    /// Counts the file at `path`, or a bucket of a split file, with `rows` rows to read (`std::nullopt` if unknown).
    /// Returns by how much the total grows, if it does.
    std::optional<size_t> addFile(const String & path, std::optional<size_t> rows);

private:
    /// The files counted so far must be at least this many, and agree: the highest rows per byte among them must be at most
    /// `max_rows_per_byte_ratio` times the lowest. If half of the files differ from the others, all of the first 4 files
    /// counted look alike with a chance of 1 in 8, if they are counted in a random order.
    static constexpr size_t min_agreeing_files = 4;
    static constexpr double max_rows_per_byte_ratio = 1.25;

    const size_t num_files;
    const std::unordered_map<String, size_t> file_sizes;
    size_t total_bytes = 0;

    std::mutex mutex;
    size_t files_counted = 0;
    size_t rows_counted = 0;
    size_t bytes_counted = 0;
    size_t reported = 0;
    bool unknown = false;
    /// Over the files counted so far that are not empty.
    size_t files_with_bytes = 0;
    double min_rows_per_byte = 0;
    double max_rows_per_byte = 0;
    bool files_disagree = false;
};

using RowsToReadTotalPtr = std::shared_ptr<RowsToReadTotal>;

}
