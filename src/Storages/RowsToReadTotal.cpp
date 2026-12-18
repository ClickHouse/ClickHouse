#include <Storages/RowsToReadTotal.h>

#include <algorithm>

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

}
