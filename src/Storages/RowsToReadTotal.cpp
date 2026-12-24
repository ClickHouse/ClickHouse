#include <Storages/RowsToReadTotal.h>

#include <Processors/ISource.h>

#include <algorithm>
#include <utility>

namespace DB
{

RowsToReadTotal::RowsToReadTotal(size_t num_files_, size_t limit_)
    : num_files(num_files_), limit(limit_)
{
}

std::optional<size_t> RowsToReadTotal::addFile(std::optional<size_t> rows)
{
    std::lock_guard lock(mutex);
    ++files_counted;
    if (!rows)
        unknown = true;
    if (unknown)
        return std::nullopt;

    rows_counted += *rows;
    if (files_counted != num_files || rows_counted == 0)
        return std::nullopt;
    return limit ? std::min(rows_counted, limit) : rows_counted;
}

RowsToReadCounter::RowsToReadCounter(ISource & source_, RowsToReadTotalPtr total_)
    : source(source_), total(std::move(total_))
{
}

void RowsToReadCounter::nextFile(bool has_file)
{
    countFile(0);
    pending = has_file;
}

void RowsToReadCounter::countFile(std::optional<size_t> rows)
{
    if (!total || !std::exchange(pending, false))
        return;
    if (auto total_rows = total->addFile(rows))
        source.addTotalRowsApprox(*total_rows);
}

}
