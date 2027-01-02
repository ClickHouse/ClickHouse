#include <Processors/Formats/Impl/Parquet/FileStatistics.h>

#if USE_PARQUET

#include <Core/Settings.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBuffer.h>
#include <IO/WithFileSize.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/Parquet/Prefetcher.h>
#include <Processors/Formats/Impl/Parquet/Reader.h>
#include <Processors/Formats/Impl/Parquet/ThriftUtil.h>
#include <Processors/Formats/Impl/ParquetMetadataCache.h>

#include <Poco/String.h>

#include <base/unaligned.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <numbers>
#include <type_traits>

namespace DB
{

namespace Setting
{
    extern const SettingsBool use_parquet_metadata_cache;
}

namespace
{

namespace parq = parquet::format;

/// The value of a Thrift enum read from a file, which may be out of the range of the enum.
template <typename E>
Int32 thriftEnumValue(const E & e)
{
    static_assert(sizeof(E) == sizeof(Int32));
    Int32 value = 0;
    std::memcpy(&value, &e, sizeof(value));
    return value;
}

/// All data pages of the column chunk are dictionary-encoded, as `Reader::columnChunkCanUseDictionaryFilter` checks.
bool isFullyDictionaryEncoded(const parq::ColumnMetaData & meta)
{
    if (!meta.__isset.dictionary_page_offset || !meta.__isset.encoding_stats || meta.data_page_offset <= meta.dictionary_page_offset)
        return false;

    bool has_dictionary_data_page = false;
    for (const auto & stats : meta.encoding_stats)
    {
        if (stats.count < 0)
            return false;
        if (stats.count == 0)
            continue;
        const Int32 page_type = thriftEnumValue(stats.page_type);
        if (page_type != parq::PageType::DATA_PAGE && page_type != parq::PageType::DATA_PAGE_V2)
            continue;
        const Int32 encoding = thriftEnumValue(stats.encoding);
        if (encoding != parq::Encoding::PLAIN_DICTIONARY && encoding != parq::Encoding::RLE_DICTIONARY)
            return false;
        has_dictionary_data_page = true;
    }
    return has_dictionary_data_page;
}

/// The number of values of the dictionary page of a column chunk, from its header; nullopt if it is not a dictionary page.
std::optional<UInt64> readDictionaryPageValues(Parquet::Prefetcher & prefetcher, const parq::ColumnMetaData & meta, size_t file_size)
{
    /// A page header without statistics takes a few dozen bytes.
    constexpr size_t max_header_size = 4096;
    const size_t offset = static_cast<size_t>(meta.dictionary_page_offset);
    const size_t size = std::min({static_cast<size_t>(meta.data_page_offset) - offset, max_header_size, file_size - std::min(offset, file_size)});
    if (size == 0)
        return std::nullopt;

    std::string bytes(size, '\0');
    prefetcher.readSync(bytes.data(), size, offset);

    parq::PageHeader header;
    Parquet::deserializeThriftStruct(header, bytes.data(), size);
    if (thriftEnumValue(header.type) != parq::PageType::DICTIONARY_PAGE || !header.__isset.dictionary_page_header
        || header.dictionary_page_header.num_values < 0)
        return std::nullopt;
    return static_cast<UInt64>(header.dictionary_page_header.num_values);
}

/// The indices of the column chunks of the top-level primitive columns by their names. The schema is a tree flattened
/// in pre-order, and column chunks are its leaves in this order.
struct LeafColumn
{
    size_t index = 0;
    /// A `REQUIRED` column has no NULLs, and writers may omit its NULL count.
    bool required = false;
    bool is_integer = false;
    /// The order of `min_value` / `max_value`; nullopt if they have no defined order.
    std::optional<ParquetValueOrder> order;
};

/// The order of `min_value` / `max_value` of a leaf column, by the sort order of its type (parquet.thrift).
std::optional<ParquetValueOrder> getValueOrder(const parq::FileMetaData & metadata, const parq::SchemaElement & element, size_t leaf_index)
{
    /// Without the `TYPE_ORDER` column order, `min_value` / `max_value` have no defined meaning.
    if (!metadata.__isset.column_orders || leaf_index >= metadata.column_orders.size()
        || !metadata.column_orders[leaf_index].__isset.TYPE_ORDER)
        return std::nullopt;

    const bool has_logical = element.__isset.logicalType;
    const auto & logical = element.logicalType;
    const Int32 converted = element.__isset.converted_type ? thriftEnumValue(element.converted_type) : -1;
    const bool is_unsigned = has_logical ? (logical.__isset.INTEGER && !logical.INTEGER.isSigned)
                                         : (converted >= parq::ConvertedType::UINT_8 && converted <= parq::ConvertedType::UINT_64);
    const bool is_decimal = has_logical ? logical.__isset.DECIMAL : converted == parq::ConvertedType::DECIMAL;

    switch (thriftEnumValue(element.type))
    {
        case parq::Type::BOOLEAN:
            return ParquetValueOrder::Boolean;
        case parq::Type::INT32:
            return is_unsigned ? ParquetValueOrder::UnsignedInt32 : ParquetValueOrder::SignedInt32;
        case parq::Type::INT64:
            return is_unsigned ? ParquetValueOrder::UnsignedInt64 : ParquetValueOrder::SignedInt64;
        case parq::Type::FLOAT:
            return ParquetValueOrder::Float;
        case parq::Type::DOUBLE:
            return ParquetValueOrder::Double;
        case parq::Type::BYTE_ARRAY:
        case parq::Type::FIXED_LEN_BYTE_ARRAY:
            /// The order of these is not bytewise, or undefined.
            if (converted == parq::ConvertedType::INTERVAL
                || (has_logical && (logical.__isset.FLOAT16 || logical.__isset.GEOMETRY || logical.__isset.GEOGRAPHY)))
                return std::nullopt;
            return is_decimal ? ParquetValueOrder::SignedBigEndianBytes : ParquetValueOrder::UnsignedBytes;
        default:
            /// `INT96` has no defined order.
            return std::nullopt;
    }
}

template <typename T>
std::optional<T> readStatisticsValue(std::string_view value)
{
    if (value.size() != sizeof(T))
        return std::nullopt;
    /// Parquet stores numeric statistics in the plain encoding, which is little-endian.
    const T result = unalignedLoadLittleEndian<T>(value.data());
    if constexpr (std::is_floating_point_v<T>)
        if (std::isnan(result))
            return std::nullopt;
    return result;
}

template <typename T>
std::optional<int> compareStatisticsValues(std::string_view lhs, std::string_view rhs)
{
    const auto l = readStatisticsValue<T>(lhs);
    const auto r = readStatisticsValue<T>(rhs);
    if (!l || !r)
        return std::nullopt;
    return (*l > *r) - (*l < *r);
}

int compareBytes(std::string_view lhs, std::string_view rhs)
{
    /// `std::string_view::compare` compares `char`, which may be signed.
    const int result = std::memcmp(lhs.data(), rhs.data(), std::min(lhs.size(), rhs.size()));
    if (result != 0)
        return result < 0 ? -1 : 1;
    return (lhs.size() > rhs.size()) - (lhs.size() < rhs.size());
}

/// Big-endian two's complement integers of any lengths.
int compareSignedBigEndian(std::string_view lhs, std::string_view rhs)
{
    const bool lhs_negative = !lhs.empty() && (static_cast<UInt8>(lhs[0]) & 0x80);
    const bool rhs_negative = !rhs.empty() && (static_cast<UInt8>(rhs[0]) & 0x80);
    if (lhs_negative != rhs_negative)
        return lhs_negative ? -1 : 1;

    /// Sign-extended to the same length, they compare bytewise.
    const size_t size = std::max(lhs.size(), rhs.size());
    const UInt8 extension = lhs_negative ? 0xFF : 0;
    for (size_t i = 0; i < size; ++i)
    {
        const size_t lhs_padding = size - lhs.size();
        const size_t rhs_padding = size - rhs.size();
        const UInt8 l = i < lhs_padding ? extension : static_cast<UInt8>(lhs[i - lhs_padding]);
        const UInt8 r = i < rhs_padding ? extension : static_cast<UInt8>(rhs[i - rhs_padding]);
        if (l != r)
            return l < r ? -1 : 1;
    }
    return 0;
}

UnorderedMapWithMemoryTracking<String, LeafColumn> getTopLevelLeafColumns(const parq::FileMetaData & metadata, bool case_insensitive)
{
    UnorderedMapWithMemoryTracking<String, LeafColumn> result;
    if (metadata.schema.empty())
        return result;

    /// The numbers of children left to visit of the elements on the path from the root.
    VectorWithMemoryTracking<Int64> remaining_children{metadata.schema[0].num_children};
    size_t leaf_index = 0;
    for (size_t i = 1; i < metadata.schema.size() && !remaining_children.empty(); ++i)
    {
        const auto & element = metadata.schema[i];
        const bool is_top_level = remaining_children.size() == 1;
        const bool is_leaf = !element.__isset.num_children || element.num_children == 0;
        --remaining_children.back();

        if (is_leaf)
        {
            const Int32 repetition = element.__isset.repetition_type ? thriftEnumValue(element.repetition_type) : -1;
            if (is_top_level && element.__isset.type && repetition != parq::FieldRepetitionType::REPEATED)
            {
                const Int32 converted = element.__isset.converted_type ? thriftEnumValue(element.converted_type) : -1;
                const bool is_integer = element.__isset.logicalType
                    ? element.logicalType.__isset.INTEGER
                    : !element.__isset.converted_type || (converted >= parq::ConvertedType::UINT_8 && converted <= parq::ConvertedType::INT_64);
                result.emplace(
                    case_insensitive ? Poco::toLower(element.name) : element.name,
                    LeafColumn{
                        .index = leaf_index,
                        .required = repetition == parq::FieldRepetitionType::REQUIRED,
                        .is_integer = is_integer,
                        .order = getValueOrder(metadata, element, leaf_index)});
            }
            ++leaf_index;
        }
        else
        {
            remaining_children.push_back(element.num_children);
        }

        while (!remaining_children.empty() && remaining_children.back() <= 0)
            remaining_children.pop_back();
    }
    return result;
}

}

std::pair<Field, Field> ParquetColumnSummary::getIntegerBounds(TypeIndex type) const
{
    if (!is_integer || !order)
        return {};

    auto bounds = [this]<typename T>() -> std::pair<Field, Field>
    {
        T minimum = std::numeric_limits<T>::max();
        T maximum = std::numeric_limits<T>::lowest();
        for (const auto & group : row_groups)
        {
            if (!group.non_null_rows)
                continue;
            if (!group.bounds)
                return {};
            const auto lower = readStatisticsValue<T>(group.bounds->first);
            const auto upper = readStatisticsValue<T>(group.bounds->second);
            if (!lower || !upper || *lower > *upper)
                return {};
            minimum = std::min(minimum, *lower);
            maximum = std::max(maximum, *upper);
        }
        if (minimum > maximum)
            return {};
        return {minimum, maximum};
    };

    if (*order == ParquetValueOrder::UnsignedInt64 && type == TypeIndex::UInt64)
        return bounds.operator()<UInt64>();
    if (*order == ParquetValueOrder::SignedInt64 && type == TypeIndex::Int64)
        return bounds.operator()<Int64>();
    if (*order == ParquetValueOrder::UnsignedInt32 && type == TypeIndex::UInt32)
        return bounds.operator()<UInt32>();
    if (*order == ParquetValueOrder::SignedInt32 && type == TypeIndex::Int32)
        return bounds.operator()<Int32>();
    return {};
}

std::optional<int> compareParquetStatisticsValues(ParquetValueOrder order, std::string_view lhs, std::string_view rhs)
{
    switch (order)
    {
        case ParquetValueOrder::SignedInt32:
            return compareStatisticsValues<Int32>(lhs, rhs);
        case ParquetValueOrder::UnsignedInt32:
            return compareStatisticsValues<UInt32>(lhs, rhs);
        case ParquetValueOrder::SignedInt64:
            return compareStatisticsValues<Int64>(lhs, rhs);
        case ParquetValueOrder::UnsignedInt64:
            return compareStatisticsValues<UInt64>(lhs, rhs);
        case ParquetValueOrder::Float:
            return compareStatisticsValues<Float32>(lhs, rhs);
        case ParquetValueOrder::Double:
            return compareStatisticsValues<Float64>(lhs, rhs);
        case ParquetValueOrder::Boolean:
            return compareStatisticsValues<UInt8>(lhs, rhs);
        case ParquetValueOrder::UnsignedBytes:
            return compareBytes(lhs, rhs);
        case ParquetValueOrder::SignedBigEndianBytes:
            return compareSignedBigEndian(lhs, rhs);
    }
    return std::nullopt;
}

std::optional<UInt64> estimateDistinctValuesFromDictionaries(ParquetValueOrder order, const VectorWithMemoryTracking<ParquetRowGroupColumnSummary> & row_groups)
{
    UInt64 total_rows = 0;
    UInt64 max_distinct_values = 0;
    bool has_distinct_values = false;
    for (const auto & row_group : row_groups)
    {
        total_rows += row_group.non_null_rows;
        if (row_group.distinct_values)
        {
            has_distinct_values = true;
            max_distinct_values = std::max(max_distinct_values, *row_group.distinct_values);
        }
        if (row_group.non_null_rows == 0)
            continue;
        /// Without the bounds of a row group, it may have the values of any other.
        if (!row_group.bounds)
            return std::nullopt;
        const auto min_max = compareParquetStatisticsValues(order, row_group.bounds->first, row_group.bounds->second);
        if (!min_max || *min_max > 0)
            return std::nullopt;
    }
    if (!has_distinct_values)
        return std::nullopt;

    /// The row groups with values, by their maximums and by their minimums, with the running sums of their rows, so that
    /// the rows that overlap a sampled row group are found by binary search rather than by a scan of all row groups:
    /// with `statistics.distinct_count`, every row group is sampled, and a scan for each would take quadratic time.
    /// The bounds were checked above, so `malformed` is not expected; as above, it would make the overlaps unknown.
    struct Bound
    {
        const String * value;
        UInt64 rows;
    };
    VectorWithMemoryTracking<Bound> maximums;
    VectorWithMemoryTracking<Bound> minimums;
    for (const auto & row_group : row_groups)
    {
        if (row_group.non_null_rows == 0)
            continue;
        maximums.push_back({&row_group.bounds->second, row_group.non_null_rows});
        minimums.push_back({&row_group.bounds->first, row_group.non_null_rows});
    }
    bool malformed = false;
    auto less = [&](const String & lhs, const String & rhs)
    {
        const auto result = compareParquetStatisticsValues(order, lhs, rhs);
        if (!result)
            malformed = true;
        return result && *result < 0;
    };
    auto by_value = [&](const Bound & lhs, const Bound & rhs) { return less(*lhs.value, *rhs.value); };
    std::sort(maximums.begin(), maximums.end(), by_value);
    std::sort(minimums.begin(), minimums.end(), by_value);
    if (malformed)
        return std::nullopt;
    /// The element `i` is the sum of the rows of the first `i` bounds.
    auto running_sums = [](const VectorWithMemoryTracking<Bound> & bounds)
    {
        VectorWithMemoryTracking<UInt64> result(bounds.size() + 1);
        for (size_t i = 0; i < bounds.size(); ++i)
            result[i + 1] = result[i] + bounds[i].rows;
        return result;
    };
    const auto rows_by_maximums = running_sums(maximums);
    const auto rows_by_minimums = running_sums(minimums);

    /// The sum of the shares of the sampled row groups of the distinct values of the rows that overlap them.
    double shares = 0;
    UInt64 sampled_rows = 0;
    for (const auto & sample : row_groups)
    {
        if (!sample.distinct_values || sample.non_null_rows == 0)
            continue;
        /// Touching bounds overlap: the row groups may share the value. The overlapping row groups are those that begin
        /// not after the sample ends, except those that end before it begins (all of which begin before it ends).
        const size_t ending_before = std::partition_point(
            maximums.begin(), maximums.end(), [&](const Bound & other) { return less(*other.value, sample.bounds->first); }) - maximums.begin();
        const size_t beginning_not_after = std::partition_point(
            minimums.begin(), minimums.end(), [&](const Bound & other) { return !less(sample.bounds->second, *other.value); }) - minimums.begin();
        if (malformed)
            return std::nullopt;
        /// At least the rows of the sample itself.
        const UInt64 overlapping_rows = rows_by_minimums[beginning_not_after] - rows_by_maximums[ending_before];
        const UInt64 distinct_values = estimateDistinctValuesFromSample(sample.non_null_rows, *sample.distinct_values, overlapping_rows);
        shares += static_cast<double>(distinct_values) * static_cast<double>(sample.non_null_rows) / static_cast<double>(overlapping_rows);
        sampled_rows += sample.non_null_rows;
    }
    if (sampled_rows == 0)
        return max_distinct_values;

    const double estimate = shares * static_cast<double>(total_rows) / static_cast<double>(sampled_rows);
    return std::clamp<UInt64>(static_cast<UInt64>(std::llround(estimate)), max_distinct_values, std::max(total_rows, max_distinct_values));
}

UInt64 estimateDistinctValuesFromSample(UInt64 sample_rows, UInt64 sample_distinct_values, UInt64 population_rows)
{
    const UInt64 max_distinct_values = std::max(population_rows, sample_distinct_values);
    if (sample_distinct_values == 0 || sample_rows == 0)
        return std::max<UInt64>(sample_distinct_values, 1);
    /// The sample is the whole population.
    if (sample_rows >= population_rows)
        return sample_distinct_values;

    const double n = static_cast<double>(sample_rows);
    const double d = static_cast<double>(sample_distinct_values);
    const double population = static_cast<double>(population_rows);

    /// No value repeats in the sample, so there is no solution. `n` rows of `D` equally frequent values have no repeats
    /// with a probability of about `exp(-n * (n - 1) / (2 * D))`; take the `D` at which it is 1/2. A small sample, such
    /// as the last row group of a file with a single row, says little this way, and a large one says that the column
    /// is about unique.
    if (sample_distinct_values >= sample_rows)
    {
        const double no_repeats_median = n * (n - 1) / (2 * std::numbers::ln2);
        const double bounded = std::min(no_repeats_median, static_cast<double>(max_distinct_values));
        return std::clamp<UInt64>(static_cast<UInt64>(bounded), sample_distinct_values, max_distinct_values);
    }
    /// Each of `D` values has `population / D` rows, and a sampled fraction of the rows misses all of them with a
    /// probability of `(1 - n / population) ^ (population / D)`.
    const double log_missed_row = std::log1p(-n / population);
    auto expected_distinct_values = [&](double values) { return values * -std::expm1(population / values * log_missed_row); };

    /// The expected number of distinct values of the sample grows with `D` towards `n`.
    double high = static_cast<double>(max_distinct_values);
    if (expected_distinct_values(high) <= d)
        return max_distinct_values;
    double low = d;
    for (size_t i = 0; i < 100 && high - low > 0.5; ++i)
    {
        const double middle = (low + high) / 2;
        if (expected_distinct_values(middle) < d)
            low = middle;
        else
            high = middle;
    }
    return std::clamp<UInt64>(static_cast<UInt64>(std::llround(high)), sample_distinct_values, max_distinct_values);
}

std::optional<ParquetFileSummary> summarizeParquetFile(
    ReadBuffer & buf,
    const String & path,
    const std::optional<String> & cache_token,
    const FormatSettings & format_settings,
    const ContextPtr & context,
    const Names & column_names,
    size_t max_dictionary_pages_to_read)
{
    Parquet::ReadOptions read_options;
    read_options.format = format_settings;
    /// As the reader decides it, so that this does not read a file by ranges that the read itself reads sequentially.
    if (!Parquet::Prefetcher::supportsRandomAccess(buf, read_options) || !tryGetFileSizeFromReadBuffer(buf))
        return std::nullopt;

    Parquet::Prefetcher prefetcher;
    prefetcher.init(&buf, read_options, /*parser_shared_resources_=*/ nullptr);
    auto read_footer = [&] { return Parquet::Reader::readFileFooter(prefetcher, read_options.format.parquet.footer_read_size); };

    /// The same key as the reader's, so that the read reuses the footer.
    ParquetMetadataCachePtr metadata_cache;
    if (context->getSettingsRef()[Setting::use_parquet_metadata_cache])
        metadata_cache = context->tryGetParquetMetadataCache();
    std::shared_ptr<const Parquet::FileFooter> footer;
    if (metadata_cache && cache_token)
        footer = metadata_cache->getOrSetMetadata(ParquetMetadataCache::createKey(path, *cache_token), read_footer).first->footer;
    else
        footer = read_footer();

    const auto & metadata = footer->metadata;
    ParquetFileSummary result;
    for (const auto & row_group : metadata.row_groups)
        result.rows += static_cast<UInt64>(std::max<Int64>(row_group.num_rows, 0));

    const bool case_insensitive = format_settings.parquet.case_insensitive_column_matching;
    const auto leaves = getTopLevelLeafColumns(metadata, case_insensitive);

    /// The requested columns by their column chunk index, sorted, as `deserializeColumnChunks` needs.
    MapWithMemoryTracking<size_t, std::pair<String, const LeafColumn *>> columns_by_index;
    for (const auto & column_name : column_names)
        if (auto it = leaves.find(case_insensitive ? Poco::toLower(column_name) : column_name); it != leaves.end())
            columns_by_index.emplace(it->second.index, std::pair{column_name, &it->second});
    if (columns_by_index.empty())
        return result;

    Parquet::ColumnIndices column_indices;
    for (const auto & [index, _] : columns_by_index)
        column_indices.push_back(index);
    VectorWithMemoryTracking<Parquet::FileColumnChunks> parsed;
    Parquet::deserializeColumnChunks(footer->serialized.data(), footer->serialized.size(), footer->column_chunk_offsets, column_indices, parsed);

    const bool written_by_old_duckdb = metadata.created_by == "DuckDB";
    const size_t file_size = prefetcher.getFileSize();
    size_t k = 0;
    for (const auto & [index, column] : columns_by_index)
    {
        const auto & [column_name, leaf] = column;
        auto & summary = result.columns[column_name];
        summary.order = leaf->order;
        summary.is_integer = leaf->is_integer;
        auto & chunks = parsed[k].chunks;
        ++k;
        /// The column chunks without `statistics.distinct_count` with their positions in `summary.row_groups`.
        VectorWithMemoryTracking<std::pair<size_t, const parq::ColumnMetaData *>> chunks_meta;
        for (size_t row_group = 0; row_group < chunks.size() && row_group < metadata.row_groups.size(); ++row_group)
        {
            auto & chunk = chunks[row_group];
            Parquet::Reader::fixUpColumnChunk(chunk, written_by_old_duckdb);
            if (!chunk.__isset.meta_data)
            {
                /// The values of the row group are unknown, so are the overlaps of the others with it.
                summary.order.reset();
                continue;
            }
            const auto & meta = chunk.meta_data;

            const UInt64 row_group_rows = static_cast<UInt64>(std::max<Int64>(metadata.row_groups[row_group].num_rows, 0));
            summary.rows += row_group_rows;
            auto & row_group_summary = summary.row_groups.emplace_back();
            row_group_summary.non_null_rows = row_group_rows;
            const bool has_null_count = meta.__isset.statistics && meta.statistics.__isset.null_count && meta.statistics.null_count >= 0;
            if (!leaf->required)
            {
                if (summary.nulls && has_null_count)
                    *summary.nulls += static_cast<UInt64>(meta.statistics.null_count);
                else
                    summary.nulls.reset();
                if (has_null_count)
                    row_group_summary.non_null_rows -= std::min(row_group_rows, static_cast<UInt64>(meta.statistics.null_count));
            }
            if (meta.__isset.statistics && meta.statistics.__isset.min_value && meta.statistics.__isset.max_value)
                row_group_summary.bounds.emplace(meta.statistics.min_value, meta.statistics.max_value);

            /// Some writers write 0 for an unknown count, and a row group with values has at least one.
            if (meta.__isset.statistics && meta.statistics.__isset.distinct_count && meta.statistics.distinct_count > 0)
                row_group_summary.distinct_values = static_cast<UInt64>(meta.statistics.distinct_count);
            else
            {
                chunks_meta.emplace_back(summary.row_groups.size() - 1, &meta);
                if (summary.has_distinct_values && !isFullyDictionaryEncoded(meta))
                    summary.has_distinct_values = false;
            }
        }

        if (!summary.has_distinct_values || chunks_meta.empty() || max_dictionary_pages_to_read == 0)
            continue;
        /// The dictionaries of row groups spread over the file, as its parts may differ.
        const size_t count = chunks_meta.size();
        const size_t to_read = std::min(count, max_dictionary_pages_to_read);
        for (size_t i = 0; i < to_read; ++i)
        {
            const auto & [position, chunk_meta] = chunks_meta[to_read == 1 ? 0 : i * (count - 1) / (to_read - 1)];
            summary.row_groups[position].distinct_values = readDictionaryPageValues(prefetcher, *chunk_meta, file_size);
        }
    }
    return result;
}

}

#endif
