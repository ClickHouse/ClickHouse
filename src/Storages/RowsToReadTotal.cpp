#include <Storages/RowsToReadTotal.h>

#include <Processors/ISource.h>

#include <algorithm>
#include <utility>

namespace DB
{

RowsToReadTotal::RowsToReadTotal(std::optional<size_t> num_files_, size_t limit_)
    : limit(limit_), files_started(num_files_.value_or(0)), all_files_started(num_files_.has_value())
{
}

void RowsToReadTotal::startFile()
{
    std::lock_guard lock(mutex);
    ++files_started;
}

void RowsToReadTotal::takeBackStartFileAtEnd()
{
    std::lock_guard lock(mutex);
    --files_started;
    all_files_started = true;
}

void RowsToReadTotal::addFile(std::optional<size_t> rows)
{
    std::lock_guard lock(mutex);
    ++files_counted;
    if (rows)
        rows_counted += *rows;
    else
        unknown = true;
}

void RowsToReadTotal::setTotal(size_t rows)
{
    std::lock_guard lock(mutex);
    known_total = rows;
}

std::optional<size_t> RowsToReadTotal::takeTotal()
{
    std::lock_guard lock(mutex);
    if (!known_total && all_files_started && files_counted == files_started && !unknown)
        known_total = rows_counted;
    if (!known_total || *known_total == 0 || std::exchange(taken, true))
        return std::nullopt;
    return limit ? std::min(*known_total, limit) : *known_total;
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
    total->addFile(rows);
    reportTotal();
}

void RowsToReadCounter::reportTotal()
{
    if (!total)
        return;
    if (auto total_rows = total->takeTotal())
        source.addTotalRowsApprox(*total_rows);
}

}
