#include <Storages/Statistics/DistinctValuesFromCompressedSize.h>

#include <algorithm>
#include <cmath>

namespace DB
{

namespace
{

/// See the comment in the header.
constexpr double max_compressed_bits_per_row = 10;

}

std::optional<UInt64> estimateDistinctValuesFromCompressedSize(UInt64 rows, UInt64 compressed_bytes, UInt64 rows_without_size)
{
    if (rows == 0)
        return std::nullopt;

    const double bits_per_row = 8.0 * static_cast<double>(compressed_bytes) / static_cast<double>(rows);
    if (!(bits_per_row < max_compressed_bits_per_row))
        return std::nullopt;

    const double rows_with_size = static_cast<double>(rows);
    double distinct_values = std::min(std::exp2(bits_per_row), rows_with_size);
    if (rows_without_size == 0)
        return std::clamp<UInt64>(static_cast<UInt64>(std::llround(distinct_values)), 1, rows);

    /// See the comment in the header: the rows without a size count as a value each.
    const UInt64 all = rows + rows_without_size;
    const double all_rows = static_cast<double>(all);
    const double fraction_with_size = rows_with_size / all_rows;
    const double equal_probability
        = fraction_with_size * fraction_with_size / distinct_values + static_cast<double>(rows_without_size) / (all_rows * all_rows);
    distinct_values = 1.0 / equal_probability;

    /// `equal_probability` is at least `1 / all_rows`, so the estimate is at most `all`; the comparison guards against
    /// the rounding of the divisions.
    if (!(distinct_values < all_rows))
        return all;
    return std::max<UInt64>(static_cast<UInt64>(std::llround(distinct_values)), 1);
}

}
