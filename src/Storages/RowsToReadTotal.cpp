#include <Storages/RowsToReadTotal.h>

#include <algorithm>

namespace DB
{

RowsToReadTotal::RowsToReadTotal(size_t num_files_, std::unordered_map<String, size_t> file_sizes_)
    : num_files(num_files_), file_sizes(std::move(file_sizes_))
{
    for (const auto & [_, size] : file_sizes)
        total_bytes += size;
}

std::optional<size_t> RowsToReadTotal::addFile(const String & path, std::optional<size_t> rows)
{
    std::lock_guard lock(mutex);
    ++files_counted;
    if (!rows)
        unknown = true;
    if (unknown)
        return std::nullopt;

    rows_counted += *rows;
    size_t file_bytes = 0;
    if (auto it = file_sizes.find(path); it != file_sizes.end())
        file_bytes = it->second;
    bytes_counted += file_bytes;

    if (file_bytes)
    {
        const double rows_per_byte = static_cast<double>(*rows) / static_cast<double>(file_bytes);
        if (files_with_bytes++ == 0)
        {
            min_rows_per_byte = rows_per_byte;
            max_rows_per_byte = rows_per_byte;
        }
        else
        {
            min_rows_per_byte = std::min(min_rows_per_byte, rows_per_byte);
            max_rows_per_byte = std::max(max_rows_per_byte, rows_per_byte);
        }
        /// A file without rows to read against one with some disagrees too.
        if (max_rows_per_byte > min_rows_per_byte * max_rows_per_byte_ratio)
            files_disagree = true;
    }

    size_t total = rows_counted;
    if (files_counted < num_files)
    {
        /// The files not counted yet, at the rows per byte of those counted so far.
        if (bytes_counted == 0 || bytes_counted >= total_bytes)
            return std::nullopt;
        if (files_with_bytes < min_agreeing_files || files_disagree)
            return std::nullopt;
        const double rows_per_byte = static_cast<double>(rows_counted) / static_cast<double>(bytes_counted);
        total += static_cast<size_t>(rows_per_byte * static_cast<double>(total_bytes - bytes_counted));
    }

    if (total <= reported)
        return std::nullopt;
    const size_t increase = total - reported;
    reported = total;
    return increase;
}

}
