#pragma once

#include "config.h"

#if USE_PARQUET

#include <Core/Field.h>
#include <Core/Names.h>
#include <Core/TypeId.h>
#include <Interpreters/Context_fwd.h>
#include <base/types.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>
#include <string_view>

namespace DB
{

class ReadBuffer;
struct FormatSettings;

/// The order in which the `min_value` / `max_value` statistics of a column are defined (parquet.thrift, `TYPE_ORDER`).
enum class ParquetValueOrder : uint8_t
{
    SignedInt32,
    UnsignedInt32,
    SignedInt64,
    UnsignedInt64,
    Float,
    Double,
    Boolean,
    /// Strings and other byte arrays.
    UnsignedBytes,
    /// Decimals stored in byte arrays: big-endian two's complement.
    SignedBigEndianBytes,
};

/// Compares two statistics values of a column in its order: negative, zero or positive; nullopt if a value is malformed
/// (a wrong size, `nan`).
std::optional<int> compareParquetStatisticsValues(ParquetValueOrder order, std::string_view lhs, std::string_view rhs);

/// What the metadata of a Parquet file says about a column in one row group.
struct ParquetRowGroupColumnSummary
{
    /// The rows of the row group without the NULLs of the column (all rows when the NULL count is unknown).
    UInt64 non_null_rows = 0;
    /// `min_value` and `max_value` of the column chunk, which bound its non-NULL values; nullopt if it has none.
    std::optional<std::pair<String, String>> bounds;
    /// The number of distinct non-NULL values of the row group: `statistics.distinct_count` of the column chunk when it
    /// is set and positive (some writers write 0 for an unknown count), otherwise the number of values of its dictionary
    /// page, if its header was read.
    std::optional<UInt64> distinct_values;
};

/// What the metadata of a Parquet file says about one top-level column, without reading its data.
struct ParquetColumnSummary
{
    /// The rows of the row groups that have the column.
    UInt64 rows = 0;
    /// The sum of `null_count` of its column chunks; nullopt if a chunk does not have it.
    std::optional<UInt64> nulls = 0;
    /// Every column chunk has `statistics.distinct_count`, or is dictionary-encoded in all its data pages (by
    /// `encoding_stats`), so that its dictionary page has all its distinct values.
    bool has_distinct_values = true;
    /// The order of the bounds of the row groups; nullopt if they are not usable.
    std::optional<ParquetValueOrder> order;
    /// The physical integer has no logical conversion, such as a timestamp or a decimal.
    bool is_integer = false;
    /// By the row groups that have the column.
    VectorWithMemoryTracking<ParquetRowGroupColumnSummary> row_groups;

    /// Bounds for estimating range predicates, only when the file and requested integer types agree.
    [[nodiscard]] std::pair<Field, Field> getIntegerBounds(TypeIndex type) const;
};

/// The number of equally frequent values `D` of a column of `population_rows` rows of which a random sample of
/// `sample_rows` rows (without replacement) has `sample_distinct_values` distinct values: the solution of
/// `D * (1 - (1 - sample_rows / population_rows) ^ (population_rows / D)) = sample_distinct_values`, which is about
/// `D * (1 - exp(-sample_rows / D))` for a small sample, and `sample_distinct_values` for the whole population.
/// A sample without repeated values has no solution, then the result is the `D` at which `sample_rows` rows have no
/// repeats with a probability of 1/2, `sample_rows * (sample_rows - 1) / (2 * ln 2)`: a row group of a single row
/// tells nothing, and a large row group without repeats tells that the column is about unique.
/// Clamped to `[sample_distinct_values, population_rows]`.
UInt64 estimateDistinctValuesFromSample(UInt64 sample_rows, UInt64 sample_distinct_values, UInt64 population_rows);

struct ParquetFileSummary
{
    UInt64 rows = 0;
    /// By the column name, for the requested columns that are top-level primitive columns of the file.
    UnorderedMapWithMemoryTracking<String, ParquetColumnSummary> columns;
};

/// The number of distinct values of a column from the distinct values of some of its row groups, see
/// `ParquetRowGroupColumnSummary`. A row group is a contiguous part of a file, not a random sample of it: when the rows
/// are sorted, it has few of the values of the column. So each row group with a known number of distinct values is
/// taken as a random sample only of the rows of the row groups whose bounds overlap its bounds, as the values of the
/// other row groups cannot be in it; the estimate for these rows is shared among them, and the shares of the sampled
/// row groups are extrapolated to all rows.
/// For rows in random order, all bounds overlap and it is the estimate from a random sample; for sorted rows, the bounds
/// do not overlap and it is the sum of the distinct values, extrapolated. Nullopt if no row group has the number, or a
/// row group with non-NULL values has no bounds, as then the overlaps are unknown.
std::optional<UInt64> estimateDistinctValuesFromDictionaries(ParquetValueOrder order, const VectorWithMemoryTracking<ParquetRowGroupColumnSummary> & row_groups);

/// Reads the footer of the Parquet file in `buf` (through `ParquetMetadataCache` when enabled, keyed as the reader
/// keys it, so the read reuses it) and summarizes the columns `column_names`. For column chunks without
/// `statistics.distinct_count`, reads the headers of the dictionary pages of at most `max_dictionary_pages_to_read`
/// fully dictionary-encoded column chunks per column, spread over the file, one small read each. Nullopt if the file
/// cannot be read by ranges: `input_format_allow_seeks` is disabled, or the source is not seekable or has no known
/// size (e.g. an HTTP response without `Content-Length`); the read itself then reads the whole file sequentially, and
/// doing that at planning only for an estimate is not worth it.
std::optional<ParquetFileSummary> summarizeParquetFile(
    ReadBuffer & buf,
    const String & path,
    const std::optional<String> & cache_token,
    const FormatSettings & format_settings,
    const ContextPtr & context,
    const Names & column_names,
    size_t max_dictionary_pages_to_read);

}

#endif
