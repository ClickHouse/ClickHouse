#pragma once

#include <base/types.h>

#include <optional>

namespace DB
{

/// Estimates the number of distinct values of a column from its compressed size, see the setting
/// `estimate_distinct_values_from_metadata`: `rows` rows of the column take `compressed_bytes` compressed by a general
/// purpose codec (LZ4, ZSTD), and `rows_without_size` more rows are stored in a way whose size tells nothing.
///
/// The compressed size bounds the entropy H of the values: no codec stores them in less than H bits per row. So
/// `2^(compressed bits per row)` is about `2^H`, the effective number of distinct values (the number of equally
/// frequent values with the same entropy). It is the number of distinct values when they are equally frequent, and
/// less when a few of them make up most of the rows, which also makes rows with equal values more likely.
///
/// Measured on the ClickBench `hits` table, against the effective number of distinct values `1 / sum(p^2)` of each
/// column with less than 10 compressed bits per row: the median error is a factor of 1.9 and the 90th percentile 13.
/// At 10 bits per row and above, the codec sees only a block of the values at a time: a column of IP addresses
/// with 10 million distinct values takes 11 bits per row, as its values repeat within a block. Then there is no
/// estimate.
///
/// The size describes only the rows it was measured on, and the other rows can hold any values, so each of them
/// counts as a value of its own. With `D` the estimate for the `rows` rows and `all = rows + rows_without_size`, two
/// rows of the column have equal values with a probability of at least `(rows / all)^2 / D + rows_without_size / all^2`:
/// both among the rows with the size and equal, or the same row without it. The estimate for all rows is the
/// reciprocal. It is close to `D` when a few rows have no size, and close to `all` when most of them have none: a
/// constant in 1000 rows next to 100000 rows without a size gives about 9000 rather than 1.
///
/// Returns nullopt for no rows with a size or 10 compressed bits per row or more; otherwise a number in `[1, all]`.
std::optional<UInt64> estimateDistinctValuesFromCompressedSize(UInt64 rows, UInt64 compressed_bytes, UInt64 rows_without_size);

}
