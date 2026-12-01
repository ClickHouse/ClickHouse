#include <Storages/Statistics/StatisticsHistogram.h>

#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Common/Exception.h>
#include <base/sort.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ILLEGAL_STATISTICS;
extern const int LOGICAL_ERROR;
}

namespace
{

constexpr UInt8 HISTOGRAM_PAYLOAD_VERSION = 1;
/// Row counts are kept in the `Float64` counts of the residual t-digest, which are exact up to 2^53.
constexpr UInt64 MAX_FINITE_ROWS = 1ULL << 53;

Float64 clampCount(Float64 value, Float64 upper_bound)
{
    if (!std::isfinite(value))
        return value > 0 ? upper_bound : 0.0;
    return std::clamp(value, 0.0, upper_bound);
}

bool isNegativeZero(Float64 value)
{
    return value == 0 && std::signbit(value);
}

bool isCanonicalFinite(Float64 value)
{
    return std::isfinite(value) && !isNegativeZero(value);
}

/// Grows `spill` geometrically, so that repeated purges while merging do not reallocate every time.
void reserveSpill(HistogramFrequentValues::Spill & spill, size_t additional)
{
    const size_t required = spill.size() + additional;
    if (spill.capacity() < required)
        spill.reserve(std::max(required, 2 * spill.capacity()));
}

/// The position of `value` between `lower` < `value` < `upper` as a fraction in [0, 1].
Float64 interpolationFraction(Float64 value, Float64 lower, Float64 upper)
{
    const Float64 width = upper - lower;
    /// Halving keeps the differences finite for the whole range of `Float64`.
    Float64 fraction = std::isfinite(width) ? (value - lower) / width : (value / 2 - lower / 2) / (upper / 2 - lower / 2);
    if (!(fraction >= 0))
        fraction = 0;
    return std::min(fraction, 1.0);
}

/// The centroids of the residual t-digest of `StatisticsHistogram`.
using ResidualCentroid = HistogramCumulativeCentroids::Centroid;

/// Takes `purged_rows[i]` rows of the residual for each of the strictly increasing tracked `values` out of the sorted
/// `centroids`, see `StatisticsHistogram::Model`. A centroid whose whole weight is taken is left with a count of zero.
///
/// A purge spills the rows that it subtracts from a counter into the t-digest at exactly the value, so the purged rows of a
/// value are in the centroids whose mean is exactly the value, unless the t-digest merged them with the rows of other
/// values: then they are in the centroids next to those, whose means are the nearest to the value. So the rows of a value
/// are taken from the centroids at exactly the value first, and then from the neighbouring centroids one at a time, from
/// the side whose mean is nearer to the value, the lower side on a tie. The centroids at exactly another tracked value are
/// skipped, because what is left there is counted with that value as its estimated forgotten rows. Only if the other
/// centroids do not hold enough rows, the rest is taken from them too, in the same order, after every value took what it
/// could. The values take their rows in their order. The counts must be integers whose sum is at least the sum of
/// `purged_rows`, so every value gets exactly its purged rows, and the counts that are left are integers that are not
/// negative.
void takePurgedRows(std::span<ResidualCentroid> centroids, std::span<const Float64> values, std::span<const UInt64> purged_rows)
{
    auto mean_less = [](const ResidualCentroid & centroid, Float64 value) { return centroid.mean < value; };
    auto value_less = [](Float64 value, const ResidualCentroid & centroid) { return value < centroid.mean; };

    VectorWithMemoryTracking<Float64> rows_to_take;
    rows_to_take.reserve(purged_rows.size());
    for (UInt64 rows : purged_rows)
        rows_to_take.push_back(static_cast<Float64>(rows));

    for (const bool take_from_other_values : {false, true})
    {
        for (size_t i = 0; i < values.size(); ++i)
        {
            Float64 & rows = rows_to_take[i];
            if (rows == 0)
                continue;
            const Float64 value = values[i];
            auto take = [&](ResidualCentroid & centroid)
            {
                const Float64 taken = std::min(centroid.count, rows);
                centroid.count -= taken;
                rows -= taken;
            };
            auto is_skipped = [&](const ResidualCentroid & centroid)
            {
                if (centroid.count == 0)
                    return true;
                return !take_from_other_values && centroid.mean != value
                    && std::binary_search(values.begin(), values.end(), centroid.mean);
            };

            /// The centroids at exactly the value are [lower, upper).
            size_t lower = std::lower_bound(centroids.begin(), centroids.end(), value, mean_less) - centroids.begin();
            size_t upper = std::upper_bound(centroids.begin(), centroids.end(), value, value_less) - centroids.begin();
            for (size_t index = lower; index < upper && rows > 0; ++index)
                take(centroids[index]);

            while (rows > 0)
            {
                while (lower > 0 && is_skipped(centroids[lower - 1]))
                    --lower;
                while (upper < centroids.size() && is_skipped(centroids[upper]))
                    ++upper;
                const bool has_lower = lower > 0;
                const bool has_upper = upper < centroids.size();
                if (!has_lower && !has_upper)
                    break;
                /// Halving keeps the distances finite for the whole range of `Float64`.
                const bool take_lower = !has_upper
                    || (has_lower && value / 2 - centroids[lower - 1].mean / 2 <= centroids[upper].mean / 2 - value / 2);
                take(take_lower ? centroids[--lower] : centroids[upper++]);
            }
        }
    }

    for (Float64 rows : rows_to_take)
        if (rows != 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Histogram has more purged rows than residual rows");
}

/// Takes the weight of the sorted `centroids` whose mean is exactly `value`, at most `limit`, from those centroids in their
/// order and returns it. A centroid whose whole weight is taken is left with a count of zero.
UInt64 takeWeightAt(std::span<ResidualCentroid> centroids, Float64 value, UInt64 limit)
{
    const auto [begin, end] = std::equal_range(centroids.begin(), centroids.end(), ResidualCentroid(value, 0));
    /// The counts are integers with a sum of at most 2^53, so the sums are exact.
    Float64 weight = 0;
    for (auto it = begin; it != end; ++it)
        weight += it->count;
    const Float64 taken = std::min(weight, static_cast<Float64>(limit));

    Float64 remaining = taken;
    for (auto it = begin; it != end && remaining > 0; ++it)
    {
        const Float64 removed = std::min(it->count, remaining);
        it->count -= removed;
        remaining -= removed;
    }
    return static_cast<UInt64>(taken);
}

}

UInt64 HistogramFrequentValues::getCapacityFor(UInt64 requested_values)
{
    UInt64 result = 6;
    while (result < requested_values)
        result *= 2;
    return result;
}

HistogramFrequentValues::HistogramFrequentValues(UInt64 requested_values_)
    : HistogramFrequentValues(requested_values_, getCapacityFor(requested_values_))
{
}

HistogramFrequentValues::HistogramFrequentValues(UInt64 requested_values_, UInt64 capacity_)
    : requested_values(requested_values_)
    , capacity(capacity_)
{
    if (requested_values < MIN_VALUES || requested_values > MAX_VALUES)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid number of histogram frequent values: {}", requested_values);
    if (capacity < requested_values || capacity > MAX_VALUES)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Invalid size {} of the summary of {} histogram frequent values", capacity, requested_values);
}

void HistogramFrequentValues::update(Float64 finite_value, Spill & spill)
{
    chassert(isCanonicalFinite(finite_value));
    add(finite_value, 1, 0, spill);
}

void HistogramFrequentValues::add(Float64 value, UInt64 weight, UInt64 purged_rows, Spill & spill)
{
    /// The counters change, so they are no longer the items that were read.
    sorted_items.clear();
    Counters::LookupResult it = nullptr;
    bool inserted = false;
    counters.emplace(value, it, inserted);
    total_weight += weight;
    retained_weight += weight;
    if (!inserted)
    {
        it->getMapped().count += weight;
        it->getMapped().purged_rows += purged_rows;
        return;
    }

    it->getMapped() = Counter{.count = weight, .purged_rows = purged_rows};
    if (counters.size() > capacity)
        purge(spill);
}

void HistogramFrequentValues::purge(Spill & spill)
{
    /// Allocate everything before the counters are modified. A purge happens with capacity + 1 counters.
    reserveSpill(spill, counters.size());
    purge_items.reserve(counters.size());
    purge_counts.reserve(counters.size());
    purge_items.clear();
    purge_counts.clear();
    for (const auto & cell : counters)
    {
        purge_items.push_back({cell.getKey(), cell.getMapped().count, cell.getMapped().purged_rows});
        purge_counts.push_back(cell.getMapped().count);
    }

    /// The median is an order statistic of the counters, so it does not depend on the order of `counters`. The counters
    /// at or above it (at least half of them, rounded up) each lose the full median, so each purge removes at least
    /// `median * (capacity / 2 + 1)`, and the counters at or below it are deleted.
    const size_t middle = purge_counts.size() / 2;
    ::nth_element(purge_counts.begin(), purge_counts.begin() + middle, purge_counts.end());
    const UInt64 median = purge_counts[middle];

    /// Rebuilding a cleared table with fewer elements does not allocate. A surviving counter loses the full median, which
    /// it adds to its purged rows. A deleted counter forgets its purged rows, which stay in the spilled weight.
    counters.clear();
    for (const auto & item : purge_items)
    {
        const UInt64 removed = std::min(item.count, median);
        spill.emplace_back(item.value, removed);
        retained_weight -= removed;
        if (item.count > median)
            counters[item.value] = Counter{.count = item.count - median, .purged_rows = item.purged_rows + median};
    }
    maximum_error += median;
}

void HistogramFrequentValues::merge(const HistogramFrequentValues & other, Spill & spill)
{
    /// A summary whose counters were all purged still carries its total weight and maximum error.
    const UInt64 merged_total_weight = total_weight + other.total_weight;
    const UInt64 other_maximum_error = other.maximum_error;

    if (&other != this && counters.size() + other.counters.size() <= capacity)
    {
        /// Nothing can be purged, so the order in which the counters are added cannot be observed.
        for (const auto & cell : other.counters)
            add(cell.getKey(), cell.getMapped().count, cell.getMapped().purged_rows, spill);
    }
    else if (&other != this && other.hasSortedItems())
    {
        /// In value order, so the result depends only on the counters of `other` and not on its hash table.
        for (const auto & item : other.sorted_items)
            add(item.value, item.count, item.purged_rows, spill);
    }
    else
    {
        /// The same order. Copy first, which also makes merging a summary into itself safe.
        const auto other_items = other.getSortedItems();
        for (const auto & item : other_items)
            add(item.value, item.count, item.purged_rows, spill);
    }

    /// `add` counted the counters of `other` as weight, but `other` also saw the rows it already evicted.
    total_weight = merged_total_weight;
    maximum_error += other_maximum_error;
}

HistogramFrequentValues::Items HistogramFrequentValues::getSortedItems() const
{
    if (hasSortedItems())
        return sorted_items;

    Items items;
    items.reserve(counters.size());
    for (const auto & cell : counters)
        items.push_back({cell.getKey(), cell.getMapped().count, cell.getMapped().purged_rows});
    std::sort(items.begin(), items.end(), [](const Item & lhs, const Item & rhs) { return lhs.value < rhs.value; });
    return items;
}

size_t HistogramFrequentValues::allocatedBytes() const
{
    return counters.getBufferSizeInBytes() + sorted_items.capacity() * sizeof(Item) + purge_items.capacity() * sizeof(Item)
        + purge_counts.capacity() * sizeof(UInt64);
}

void HistogramFrequentValues::serialize(WriteBuffer & buf) const
{
    const auto items = getSortedItems();
    writeVarUInt(maximum_error, buf);
    writeVarUInt(items.size(), buf);
    for (const auto & item : items)
    {
        writeBinaryLittleEndian(item.value, buf);
        writeVarUInt(item.count, buf);
        writeVarUInt(item.purged_rows, buf);
    }
}

void HistogramFrequentValues::deserialize(ReadBuffer & buf, UInt64 finite_rows, Float64 finite_min, Float64 finite_max)
{
    UInt64 stored_maximum_error = 0;
    readVarUInt(stored_maximum_error, buf);

    UInt64 item_count = 0;
    readVarUInt(item_count, buf);
    if (item_count > capacity || item_count > finite_rows)
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "Histogram has {} frequent values, but at most {} are possible for {} finite rows",
            item_count,
            capacity,
            finite_rows);

    Counters restored;
    Items restored_items;
    restored_items.reserve(item_count);
    UInt64 sum = 0;
    UInt64 purged_rows_sum = 0;
    Float64 previous_value = 0;
    for (UInt64 i = 0; i < item_count; ++i)
    {
        Float64 value = 0;
        UInt64 count = 0;
        UInt64 purged_rows = 0;
        readBinaryLittleEndian(value, buf);
        readVarUInt(count, buf);
        readVarUInt(purged_rows, buf);

        if (!isCanonicalFinite(value))
            throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Histogram frequent value {} is not finite or not canonical", value);
        /// Strictly increasing values are also unique.
        if (i > 0 && !(previous_value < value))
            throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Histogram frequent values are not strictly increasing");
        if (value < finite_min || value > finite_max)
            throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Histogram frequent value {} is outside of the finite bounds", value);
        if (count == 0 || count > finite_rows - sum)
            throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Histogram frequent value {} has an invalid count {}", value, count);
        /// Purges subtract at most the maximum error from a counter. The sum of the purged rows is checked against the
        /// residual rows below, and it does not overflow before.
        if (purged_rows > stored_maximum_error || purged_rows > finite_rows - purged_rows_sum)
            throw Exception(
                ErrorCodes::ILLEGAL_STATISTICS,
                "Histogram frequent value {} has an invalid number of purged rows {} for the maximum error {}",
                value,
                purged_rows,
                stored_maximum_error);

        restored[value] = Counter{.count = count, .purged_rows = purged_rows};
        restored_items.push_back({value, count, purged_rows});
        sum += count;
        purged_rows_sum += purged_rows;
        previous_value = value;
    }

    /// The residual rows are F - sum(c): delta <= residual rows, and delta = 0 <=> no residual rows.
    if (stored_maximum_error > finite_rows - sum || (stored_maximum_error == 0) != (sum == finite_rows))
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "Histogram frequent values have an inconsistent maximum error {} for {} retained of {} finite rows",
            stored_maximum_error,
            sum,
            finite_rows);
    /// The purged rows are residual rows of their values.
    if (purged_rows_sum > finite_rows - sum)
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "Histogram frequent values have {} purged rows, but only {} of {} finite rows are residual rows",
            purged_rows_sum,
            finite_rows - sum,
            finite_rows);

    counters = std::move(restored);
    sorted_items = std::move(restored_items);
    total_weight = finite_rows;
    retained_weight = sum;
    maximum_error = stored_maximum_error;
}

HistogramCumulativeCentroids::HistogramCumulativeCentroids(std::span<const Centroid> centroids)
{
    means.reserve(centroids.size());
    counts_less.reserve(centroids.size());
    counts_less_or_equal.reserve(centroids.size());
    for (const auto & centroid : centroids)
        total_count += centroid.count;

    /// The rows of the centroids before the current one.
    Float64 count_before = 0;
    for (size_t begin = 0; begin < centroids.size();)
    {
        const Float64 mean = centroids[begin].mean;
        /// Rows less than the mean: the centroids before, and the lower half of the first centroid with this mean unless it
        /// has one row, which is at the mean. Nothing is below the first mean.
        const Float64 less = begin == 0 ? 0.0 : count_before + (centroids[begin].count == 1 ? 0.0 : centroids[begin].count / 2);
        size_t end = begin;
        while (end + 1 < centroids.size() && centroids[end + 1].mean == mean)
        {
            count_before += centroids[end].count;
            ++end;
        }
        /// Rows less than or equal to the mean: the same with the upper half of the last centroid with this mean, or the
        /// whole centroid if it has one row. Nothing is above the last mean.
        const Float64 less_or_equal = end + 1 == centroids.size()
            ? total_count
            : count_before + (centroids[end].count == 1 ? 1.0 : centroids[end].count / 2);
        count_before += centroids[end].count;
        chassert(counts_less_or_equal.empty() || counts_less_or_equal.back() <= less);

        means.push_back(mean);
        counts_less.push_back(less);
        counts_less_or_equal.push_back(less_or_equal);
        begin = end + 1;
    }
}

Float64 HistogramCumulativeCentroids::getCountBelow(Float64 value, bool inclusive) const
{
    chassert(!std::isnan(value));
    /// The first mean that is at least `value`.
    const auto upper = std::lower_bound(means.begin(), means.end(), value);
    const size_t upper_index = upper - means.begin();
    if (upper != means.end() && *upper == value)
        return inclusive ? counts_less_or_equal[upper_index] : counts_less[upper_index];
    if (upper_index == 0)
        return 0;
    if (upper == means.end())
        return total_count;

    /// Between two means, from the rows up to the lower one to the rows below the upper one. They do not decrease, and the
    /// fraction is monotone in `value`, so the interpolation is monotone too.
    const size_t lower_index = upper_index - 1;
    const Float64 lower_count = counts_less_or_equal[lower_index];
    const Float64 upper_count = counts_less[upper_index];
    return lower_count + interpolationFraction(value, means[lower_index], means[upper_index]) * (upper_count - lower_count);
}

size_t HistogramCumulativeCentroids::allocatedBytes(size_t mean_count) const
{
    return (std::max(means.capacity(), mean_count) + std::max(counts_less.capacity(), mean_count)
            + std::max(counts_less_or_equal.capacity(), mean_count))
        * sizeof(Float64);
}

namespace
{

std::optional<StatisticsHistogram::Parameters>
parseHistogramParameters(const SingleStatisticsDescription & description, bool require_parameters, String & error)
{
    if (!description.ast || description.ast->as<ASTIdentifier>())
    {
        if (require_parameters)
        {
            error = "Statistics histogram requires syntax histogram(M)";
            return std::nullopt;
        }
        return StatisticsHistogram::Parameters{StatisticsHistogram::DEFAULT_MCV_VALUES_FOR_DESERIALIZATION};
    }

    const auto * function = description.ast->as<ASTFunction>();
    if (!function)
    {
        error = "Statistics histogram requires syntax histogram(M)";
        return std::nullopt;
    }

    if (!function->arguments || function->arguments->children.size() != 1)
    {
        error = "Statistics histogram requires exactly one parameter: histogram(M), where M is the number of most common values";
        return std::nullopt;
    }

    const auto * literal = function->arguments->children.front()->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::UInt64)
    {
        error = "Statistics histogram(M): the number of most common values M must be an unsigned integer literal";
        return std::nullopt;
    }
    const UInt64 mcv_values = literal->value.safeGet<UInt64>();
    if (mcv_values < StatisticsHistogram::MIN_MCV_VALUES || mcv_values > StatisticsHistogram::MAX_MCV_VALUES)
    {
        error = fmt::format(
            "Statistics histogram(M): the number of most common values M must be between {} and {}, got {}",
            StatisticsHistogram::MIN_MCV_VALUES,
            StatisticsHistogram::MAX_MCV_VALUES,
            mcv_values);
        return std::nullopt;
    }
    return StatisticsHistogram::Parameters{mcv_values};
}

}

StatisticsHistogram::Parameters
StatisticsHistogram::getParametersFromDescription(const SingleStatisticsDescription & description, bool require_parameters)
{
    String error;
    if (auto parameters = parseHistogramParameters(description, require_parameters, error))
        return *parameters;
    throw Exception::createDeprecated(error, ErrorCodes::BAD_ARGUMENTS);
}

std::optional<StatisticsHistogram::Parameters>
StatisticsHistogram::tryGetParametersFromDescription(const SingleStatisticsDescription & description)
{
    String error;
    return parseHistogramParameters(description, false, error);
}

StatisticsHistogram::StatisticsHistogram(const SingleStatisticsDescription & description, const DataTypePtr & data_type_)
    : IStatistics(description)
    , data_type(removeLowCardinalityAndNullable(data_type_))
    , data_type_name(data_type_->getName())
    , frequent_values(getParametersFromDescription(description, false).mcv_values)
{
}

void StatisticsHistogram::invalidateModel()
{
    std::lock_guard lock(model_mutex);
    model.reset();
}

Float64 StatisticsHistogram::projectToFloat64(const IColumn & column, size_t row) const
{
    /// All supported types are projected to Float64. IPv4 columns do not implement `getFloat64`.
    if (isIPv4(data_type))
    {
        auto converted = StatisticsUtils::tryConvertToFloat64(column[row], data_type);
        if (!converted)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot convert IPv4 value while building histogram statistics");
        return *converted;
    }
    return column.getFloat64(row);
}

void StatisticsHistogram::combineSpill()
{
    /// Canonical input: sorted by value, with the weights of a value spilled by several purges combined.
    std::sort(spill_buffer.begin(), spill_buffer.end(), [](const auto & lhs, const auto & rhs) { return lhs.first < rhs.first; });
    size_t last = 0;
    for (size_t i = 1; i < spill_buffer.size(); ++i)
    {
        if (spill_buffer[i].first == spill_buffer[last].first)
            spill_buffer[last].second += spill_buffer[i].second;
        else
            spill_buffer[++last] = spill_buffer[i];
    }
    spill_buffer.resize(last + 1);

    for (const auto & [value, weight] : spill_buffer)
    {
        residual_min = residual_rows == 0 ? value : std::min(residual_min, value);
        residual_max = residual_rows == 0 ? value : std::max(residual_max, value);
        residual_rows += weight;
    }
}

void StatisticsHistogram::flushSpill()
{
    if (spill_buffer.empty())
        return;

    combineSpill();
    for (const auto & [value, weight] : spill_buffer)
        residual.add(value, weight);
    residual_is_canonical = false;
    spill_buffer.clear();
}

void StatisticsHistogram::mergeSpill()
{
    if (spill_buffer.empty())
        return;

    Residual::Centroids spilled;
    spilled.reserve_exact(spill_buffer.size());
    combineSpill();
    for (const auto & [value, weight] : spill_buffer)
        spilled.emplace_back(value, static_cast<Float64>(weight));
    residual.mergeSortedCentroids({spilled.data(), spilled.size()});
    residual_is_canonical = false;
    spill_buffer.clear();
}

StatisticsHistogram::Residual::Centroids StatisticsHistogram::getCanonicalResidualCentroids() const
{
    auto centroids = residual.getCompressedCentroids();
    Float64 previous_mean = residual_min;
    for (auto & centroid : centroids)
    {
        Float64 mean = centroid.mean;
        if (!(mean >= previous_mean))
            mean = previous_mean;
        if (mean > residual_max)
            mean = residual_max;
        /// -0.0 and +0.0 are the same value.
        if (mean == 0)
            mean = 0.0;
        centroid.mean = mean;
        previous_mean = mean;
    }
    return centroids;
}

void StatisticsHistogram::canonicalizeResidual()
{
    if (residual_is_canonical)
        return;
    const auto centroids = getCanonicalResidualCentroids();
    residual.restoreCompressed({centroids.data(), centroids.size()});
    residual_is_canonical = true;
}

void StatisticsHistogram::assertInvariants() const
{
#ifndef NDEBUG
    const UInt64 finite_rows = getFiniteCount();
    const UInt64 maximum_error = frequent_values.getMaximumError();
    chassert(frequent_values.getTotalWeight() == finite_rows);
    chassert(frequent_values.getRetainedWeight() + residual_rows == finite_rows);
    chassert(residual_rows >= maximum_error);
    chassert((maximum_error == 0) == (residual_rows == 0));
    chassert(residual_rows == 0 || (residual_min <= residual_max && *finite_min <= residual_min && residual_max <= *finite_max));
    chassert(spill_buffer.empty());
    UInt64 purged_rows = 0;
    for (const auto & item : frequent_values.getSortedItems())
    {
        chassert(item.purged_rows <= maximum_error);
        chassert(item.purged_rows == 0 || (residual_min <= item.value && item.value <= residual_max));
        purged_rows += item.purged_rows;
    }
    chassert(purged_rows <= residual_rows);
#endif
}

void StatisticsHistogram::build(const ColumnPtr & column)
{
    for (size_t row = 0; row < column->size(); ++row)
    {
        if (column->isNullAt(row))
            continue;

        ++non_null_count;
        Float64 value = projectToFloat64(*column, row);

        if (std::isnan(value))
            ++nan_count;
        else if (value == -std::numeric_limits<Float64>::infinity())
            ++negative_inf_count;
        else if (value == std::numeric_limits<Float64>::infinity())
            ++positive_inf_count;
        else
        {
            /// -0.0 and +0.0 are the same value.
            if (value == 0)
                value = 0.0;
            finite_min = finite_min ? std::min(*finite_min, value) : value;
            finite_max = finite_max ? std::max(*finite_max, value) : value;

            /// Flush at every purge, not at the end of the block, so the result does not depend on block boundaries.
            frequent_values.update(value, spill_buffer);
            if (!spill_buffer.empty())
                flushSpill();
        }
    }
    assertInvariants();
    invalidateModel();
}

void StatisticsHistogram::merge(const StatisticsPtr & other_stats)
{
    const auto * other = typeid_cast<const StatisticsHistogram *>(other_stats.get());
    if (!other || data_type_name != other->data_type_name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot merge incompatible histogram statistics");

    /// Both residuals are used in their canonical form, so the result does not depend on whether a statistic was just
    /// built or read from a part. This statistic can be `other`, which is then canonical as well.
    canonicalizeResidual();
    /// Read `other` before modifying this statistic. The centroids of a canonical `other` are used in place, unless
    /// `other` is this statistic.
    Residual::Centroids other_centroids_copy;
    std::span<const Residual::Centroid> other_centroids = other->residual.getCentroids();
    if (!other->residual_is_canonical || other == this)
    {
        other_centroids_copy = other->getCanonicalResidualCentroids();
        other_centroids = {other_centroids_copy.data(), other_centroids_copy.size()};
    }
    const UInt64 other_residual_rows = other->residual_rows;
    const Float64 other_residual_min = other->residual_min;
    const Float64 other_residual_max = other->residual_max;

    /// This (accumulating) statistic keeps its parameter: the frequent values keep the size of this summary.
    non_null_count += other->non_null_count;
    nan_count += other->nan_count;
    negative_inf_count += other->negative_inf_count;
    positive_inf_count += other->positive_inf_count;
    if (other->finite_min)
        finite_min = finite_min ? std::min(*finite_min, *other->finite_min) : other->finite_min;
    if (other->finite_max)
        finite_max = finite_max ? std::max(*finite_max, *other->finite_max) : other->finite_max;

    /// Merge the residuals first; purges while merging the frequent values spill into the merged residual.
    if (other_residual_rows != 0)
    {
        residual_min = residual_rows == 0 ? other_residual_min : std::min(residual_min, other_residual_min);
        residual_max = residual_rows == 0 ? other_residual_max : std::max(residual_max, other_residual_max);
        residual_rows += other_residual_rows;
        residual.mergeSortedCentroids(other_centroids);
        residual_is_canonical = false;
    }
    frequent_values.merge(other->frequent_values, spill_buffer);
    mergeSpill();
    /// The merged residual is compressed, so only its means are left to clamp.
    canonicalizeResidual();

    assertInvariants();
    invalidateModel();
}

void StatisticsHistogram::serialize(WriteBuffer & buf, StatisticsFileVersion /*version*/)
{
    writeBinary(HISTOGRAM_PAYLOAD_VERSION, buf);
    writeVarUInt(frequent_values.getRequestedValues(), buf);
    /// The summary size is stored beside `M`, so a payload does not depend on how `M` is rounded up.
    writeVarUInt(frequent_values.getCapacity(), buf);
    writeVarUInt(non_null_count, buf);
    writeVarUInt(nan_count, buf);
    writeVarUInt(negative_inf_count, buf);
    writeVarUInt(positive_inf_count, buf);

    const UInt8 has_finite_values = finite_min && finite_max ? 1 : 0;
    writeBinary(has_finite_values, buf);
    if (has_finite_values)
    {
        writeBinaryLittleEndian(*finite_min, buf);
        writeBinaryLittleEndian(*finite_max, buf);
    }

    frequent_values.serialize(buf);

    writeVarUInt(residual_rows, buf);
    if (residual_rows != 0)
    {
        writeBinaryLittleEndian(residual_min, buf);
        writeBinaryLittleEndian(residual_max, buf);
    }

    const auto centroids = getCanonicalResidualCentroids();
    writeVarUInt(centroids.size(), buf);
    for (const auto & centroid : centroids)
    {
        writeBinaryLittleEndian(centroid.mean, buf);
        writeVarUInt(static_cast<UInt64>(centroid.count), buf);
    }
}

void StatisticsHistogram::deserialize(ReadBuffer & buf, StatisticsFileVersion /*version*/)
{
    UInt8 payload_version = 0;
    readBinary(payload_version, buf);
    if (payload_version != HISTOGRAM_PAYLOAD_VERSION)
    {
        /// A payload of a newer version cannot be interpreted. Skip it instead of failing:
        /// `ColumnStatistics::deserialize` drops the statistic, and it is built again by a merge.
        unusable = true;
        return;
    }

    UInt64 stored_mcv_values = 0;
    readVarUInt(stored_mcv_values, buf);
    if (stored_mcv_values < MIN_MCV_VALUES || stored_mcv_values > MAX_MCV_VALUES)
        throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Invalid histogram number of most common values {}", stored_mcv_values);

    UInt64 stored_summary_size = 0;
    readVarUInt(stored_summary_size, buf);
    if (stored_summary_size < stored_mcv_values || stored_summary_size > HistogramFrequentValues::MAX_VALUES)
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "Invalid histogram summary size {} for {} most common values",
            stored_summary_size,
            stored_mcv_values);

    UInt64 stored_non_null_count = 0;
    UInt64 stored_nan_count = 0;
    UInt64 stored_negative_inf_count = 0;
    UInt64 stored_positive_inf_count = 0;
    readVarUInt(stored_non_null_count, buf);
    readVarUInt(stored_nan_count, buf);
    readVarUInt(stored_negative_inf_count, buf);
    readVarUInt(stored_positive_inf_count, buf);
    if (stored_nan_count > stored_non_null_count || stored_negative_inf_count > stored_non_null_count - stored_nan_count
        || stored_positive_inf_count > stored_non_null_count - stored_nan_count - stored_negative_inf_count)
        throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Histogram row-count invariant is violated");
    const UInt64 finite_rows = stored_non_null_count - stored_nan_count - stored_negative_inf_count - stored_positive_inf_count;
    if (finite_rows > MAX_FINITE_ROWS)
        throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Histogram finite row count is too large: {}", finite_rows);

    UInt8 has_finite_values = 0;
    readBinary(has_finite_values, buf);
    if (has_finite_values > 1)
        throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Invalid finite-value flag in histogram payload");
    if ((finite_rows != 0) != static_cast<bool>(has_finite_values))
        throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Histogram finite bounds do not match its row count");
    Float64 stored_finite_min = 0;
    Float64 stored_finite_max = 0;
    if (has_finite_values)
    {
        readBinaryLittleEndian(stored_finite_min, buf);
        readBinaryLittleEndian(stored_finite_max, buf);
        if (!isCanonicalFinite(stored_finite_min) || !isCanonicalFinite(stored_finite_max) || stored_finite_min > stored_finite_max)
            throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Invalid finite bounds in histogram payload");
    }

    HistogramFrequentValues restored_frequent_values(stored_mcv_values, stored_summary_size);
    restored_frequent_values.deserialize(buf, finite_rows, stored_finite_min, stored_finite_max);

    UInt64 stored_residual_rows = 0;
    readVarUInt(stored_residual_rows, buf);
    if (stored_residual_rows != finite_rows - restored_frequent_values.getRetainedWeight())
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "Histogram row-count invariant is violated: expected {} residual rows, got {}",
            finite_rows - restored_frequent_values.getRetainedWeight(),
            stored_residual_rows);

    Float64 stored_residual_min = 0;
    Float64 stored_residual_max = 0;
    if (stored_residual_rows != 0)
    {
        readBinaryLittleEndian(stored_residual_min, buf);
        readBinaryLittleEndian(stored_residual_max, buf);
        if (!isCanonicalFinite(stored_residual_min) || !isCanonicalFinite(stored_residual_max)
            || stored_residual_min > stored_residual_max || stored_residual_min < stored_finite_min
            || stored_residual_max > stored_finite_max)
            throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Invalid residual bounds in histogram payload");
        /// The purged rows of a value are residual rows of that value. Without residual rows, the maximum error is 0, and so
        /// are the purged rows.
        for (const auto & item : restored_frequent_values.getSortedItems())
            if (item.purged_rows != 0 && (item.value < stored_residual_min || item.value > stored_residual_max))
                throw Exception(
                    ErrorCodes::ILLEGAL_STATISTICS,
                    "Histogram frequent value {} with purged rows is outside of the residual bounds",
                    item.value);
    }

    UInt64 centroid_count = 0;
    readVarUInt(centroid_count, buf);
    if (centroid_count > Residual::getMaxCentroids() || centroid_count > stored_residual_rows
        || (centroid_count == 0) != (stored_residual_rows == 0))
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "Histogram has {} residual centroids for {} residual rows, at most {} are possible",
            centroid_count,
            stored_residual_rows,
            Residual::getMaxCentroids());

    Residual::Centroids centroids;
    centroids.reserve_exact(centroid_count);
    UInt64 centroid_rows = 0;
    for (UInt64 i = 0; i < centroid_count; ++i)
    {
        Float64 mean = 0;
        UInt64 count = 0;
        readBinaryLittleEndian(mean, buf);
        readVarUInt(count, buf);
        if (!isCanonicalFinite(mean) || mean < stored_residual_min || mean > stored_residual_max
            || (i > 0 && mean < centroids.back().mean))
            throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Histogram residual centroid {} is invalid or out of order", mean);
        if (count == 0 || count > stored_residual_rows - centroid_rows)
            throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Histogram residual centroid {} has an invalid count {}", mean, count);
        centroids.emplace_back(mean, static_cast<Float64>(count));
        centroid_rows += count;
    }
    if (centroid_rows != stored_residual_rows)
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "Histogram residual centroids have {} rows, expected {}",
            centroid_rows,
            stored_residual_rows);

    /// The validated centroids are canonical: `compress` and clamping their means do not change them.
    residual.restoreCompressed({centroids.data(), centroids.size()});
    residual_is_canonical = true;
    frequent_values = std::move(restored_frequent_values);
    non_null_count = stored_non_null_count;
    nan_count = stored_nan_count;
    negative_inf_count = stored_negative_inf_count;
    positive_inf_count = stored_positive_inf_count;
    finite_min = has_finite_values ? std::optional<Float64>(stored_finite_min) : std::nullopt;
    finite_max = has_finite_values ? std::optional<Float64>(stored_finite_max) : std::nullopt;
    residual_rows = stored_residual_rows;
    residual_min = stored_residual_min;
    residual_max = stored_residual_max;
    unusable = false;
    assertInvariants();
    invalidateModel();
}

UInt64 StatisticsHistogram::Model::frequentCountBelow(Float64 value, bool inclusive) const
{
    auto it = inclusive ? std::upper_bound(mcv_values.begin(), mcv_values.end(), value)
                        : std::lower_bound(mcv_values.begin(), mcv_values.end(), value);
    return mcv_prefix[it - mcv_values.begin()];
}

const StatisticsHistogram::Model & StatisticsHistogram::getModel() const
{
    std::lock_guard lock(model_mutex);
    if (model)
        return *model;

    /// The vectors are reserved with at most the sizes that `allocatedBytes` counts.
    Model result;

    /// The purged rows of the tracked values are taken out of the centroids first, then the estimated forgotten rows at
    /// exactly each value, and both are counted with the values, see `Model`.
    const auto items = frequent_values.getSortedItems();
    result.mcv_values.reserve(items.size());
    result.mcv_counts.reserve(items.size());
    result.mcv_purged_rows.reserve(items.size());
    result.mcv_estimated_forgotten_rows.reserve(items.size());
    result.mcv_prefix.reserve(items.size() + 1);
    result.mcv_prefix.push_back(0);
    UInt64 rows_taken = 0;
    for (const auto & item : items)
    {
        rows_taken += item.purged_rows;
        result.mcv_values.push_back(item.value);
        result.mcv_counts.push_back(item.count);
        result.mcv_purged_rows.push_back(item.purged_rows);
    }

    auto centroids = getCanonicalResidualCentroids();
    if (rows_taken != 0)
        takePurgedRows({centroids.data(), centroids.size()}, result.mcv_values, result.mcv_purged_rows);
    /// The values are distinct, so each centroid is reduced for at most one of them. The purged rows are at most the
    /// maximum error.
    const UInt64 maximum_error = frequent_values.getMaximumError();
    for (const auto & item : items)
    {
        const UInt64 forgotten_rows
            = takeWeightAt({centroids.data(), centroids.size()}, item.value, maximum_error - item.purged_rows);
        rows_taken += forgotten_rows;
        result.mcv_estimated_forgotten_rows.push_back(forgotten_rows);
        result.mcv_prefix.push_back(result.mcv_prefix.back() + item.count + item.purged_rows + forgotten_rows);
    }
    centroids.erase(
        std::remove_if(centroids.begin(), centroids.end(), [](const ResidualCentroid & centroid) { return centroid.count == 0; }),
        centroids.end());
    /// The counts that are left are positive integers, and they are the residual rows that are not counted with the MCVs.
    result.residual_centroids = HistogramCumulativeCentroids({centroids.data(), centroids.size()});
    chassert(result.residual_centroids.getTotalCount() == static_cast<Float64>(residual_rows - rows_taken));

    model = std::move(result);
    return *model;
}

Float64 StatisticsHistogram::estimateFiniteBelow(Float64 value, bool inclusive) const
{
    const UInt64 finite_rows = getFiniteCount();
    if (finite_rows == 0)
        return 0.0;

    const auto & current_model = getModel();
    const Float64 frequent = static_cast<Float64>(current_model.frequentCountBelow(value, inclusive));
    const Float64 residual_below = current_model.residual_centroids.getCountBelow(value, inclusive);
    return clampCount(frequent + residual_below, static_cast<Float64>(finite_rows));
}

std::optional<Float64> StatisticsHistogram::estimateEqual(const Field & val) const
{
    return estimateEqualWithBounds(val).rows;
}

StatisticsHistogram::EqualEstimate StatisticsHistogram::estimateEqualWithBounds(const Field & val) const
{
    auto answer = [](Float64 rows) { return EqualEstimate{.rows = rows, .bounds = std::nullopt}; };
    auto bounds = [](Float64 lower, Float64 upper) { return EqualEstimate{.rows = std::nullopt, .bounds = EqualBounds{lower, upper}}; };

    auto converted = StatisticsUtils::tryConvertToFloat64(val, data_type);
    if (!converted)
        return {.rows = std::nullopt, .bounds = std::nullopt};
    if (std::isnan(*converted))
        return answer(0.0);
    if (*converted == -std::numeric_limits<Float64>::infinity())
        return answer(static_cast<Float64>(negative_inf_count));
    if (*converted == std::numeric_limits<Float64>::infinity())
        return answer(static_cast<Float64>(positive_inf_count));

    if (getFiniteCount() == 0)
        return answer(0.0);

    const Float64 value = *converted == 0 ? 0.0 : *converted;
    const auto & current_model = getModel();
    const UInt64 maximum_error = frequent_values.getMaximumError();

    /// A tracked value: its counter plus its purged rows are a lower bound, and its counter plus delta an upper bound.
    auto mcv = std::lower_bound(current_model.mcv_values.begin(), current_model.mcv_values.end(), value);
    if (mcv != current_model.mcv_values.end() && *mcv == value)
    {
        const size_t index = mcv - current_model.mcv_values.begin();
        const UInt64 counter = current_model.mcv_counts[index];
        const UInt64 guaranteed_rows = counter + current_model.mcv_purged_rows[index];
        const Float64 counted_rows = static_cast<Float64>(guaranteed_rows + current_model.mcv_estimated_forgotten_rows[index]);
        /// A value with more than delta guaranteed rows is certainly frequent (see `getNonFrequentSummary`).
        if (guaranteed_rows > maximum_error)
            return answer(counted_rows);
        /// Otherwise the value can have entered the summary shortly before the end and have up to delta more rows, so the
        /// counted rows do not estimate it.
        return bounds(counted_rows, static_cast<Float64>(counter + maximum_error));
    }

    /// The rows of an untracked value were all evicted, so it occurs only within the bounds of the residual.
    if (residual_rows == 0 || value < residual_min || value > residual_max)
        return answer(0.0);

    /// Otherwise it occurs at most delta times, and the t-digest cannot tell more.
    return bounds(0.0, static_cast<Float64>(maximum_error));
}

StatisticsHistogram::NonFrequentSummary StatisticsHistogram::getNonFrequentSummary() const
{
    NonFrequentSummary summary;
    summary.finite_rows = static_cast<Float64>(getFiniteCount());
    summary.maximum_error = frequent_values.getMaximumError();
    const auto & current_model = getModel();
    for (size_t i = 0; i < current_model.mcv_values.size(); ++i)
    {
        const UInt64 guaranteed_rows = current_model.mcv_counts[i] + current_model.mcv_purged_rows[i];
        if (guaranteed_rows <= summary.maximum_error)
            continue;
        summary.frequent_rows += static_cast<Float64>(guaranteed_rows + current_model.mcv_estimated_forgotten_rows[i]);
        ++summary.frequent_values;
    }
    return summary;
}

std::optional<Float64> StatisticsHistogram::estimateLess(const Field & val) const
{
    auto converted = StatisticsUtils::tryConvertToFloat64(val, data_type);
    if (!converted)
        return std::nullopt;
    if (std::isnan(*converted))
        return 0.0;
    if (*converted == -std::numeric_limits<Float64>::infinity())
        return 0.0;
    if (*converted == std::numeric_limits<Float64>::infinity())
        return static_cast<Float64>(negative_inf_count + getFiniteCount());
    return static_cast<Float64>(negative_inf_count) + estimateFiniteBelow(*converted, false);
}

std::optional<Float64> StatisticsHistogram::estimateLessOrEqual(const Field & val) const
{
    auto converted = StatisticsUtils::tryConvertToFloat64(val, data_type);
    if (!converted)
        return std::nullopt;
    if (std::isnan(*converted))
        return 0.0;
    if (*converted == -std::numeric_limits<Float64>::infinity())
        return static_cast<Float64>(negative_inf_count);
    if (*converted == std::numeric_limits<Float64>::infinity())
        return static_cast<Float64>(negative_inf_count + getFiniteCount() + positive_inf_count);
    return static_cast<Float64>(negative_inf_count) + estimateFiniteBelow(*converted, true);
}

std::optional<Float64> StatisticsHistogram::estimateGreater(const Field & val) const
{
    auto converted = StatisticsUtils::tryConvertToFloat64(val, data_type);
    if (!converted)
        return std::nullopt;
    if (std::isnan(*converted) || *converted == std::numeric_limits<Float64>::infinity())
        return 0.0;
    const Float64 finite_rows = static_cast<Float64>(getFiniteCount());
    if (*converted == -std::numeric_limits<Float64>::infinity())
        return finite_rows + static_cast<Float64>(positive_inf_count);
    return static_cast<Float64>(positive_inf_count) + finite_rows - estimateFiniteBelow(*converted, true);
}

std::optional<Float64> StatisticsHistogram::estimateGreaterOrEqual(const Field & val) const
{
    auto converted = StatisticsUtils::tryConvertToFloat64(val, data_type);
    if (!converted)
        return std::nullopt;
    if (std::isnan(*converted))
        return 0.0;
    if (*converted == -std::numeric_limits<Float64>::infinity())
        return static_cast<Float64>(non_null_count - nan_count);
    if (*converted == std::numeric_limits<Float64>::infinity())
        return static_cast<Float64>(positive_inf_count);
    return static_cast<Float64>(positive_inf_count) + static_cast<Float64>(getFiniteCount()) - estimateFiniteBelow(*converted, false);
}

String StatisticsHistogram::getNameForLogs() const
{
    return fmt::format("Histogram({})", frequent_values.getRequestedValues());
}

ASTPtr StatisticsHistogram::getDescriptionAST() const
{
    auto ast = makeASTFunction("histogram", make_intrusive<ASTLiteral>(frequent_values.getRequestedValues()));
    ast->setKind(ASTFunction::Kind::STATISTICS);
    return ast;
}

size_t StatisticsHistogram::Model::allocatedBytes(size_t mcv_count, size_t residual_mean_count) const
{
    auto vector_bytes = [](const auto & vector, size_t size)
    { return std::max(vector.capacity(), size) * sizeof(typename std::decay_t<decltype(vector)>::value_type); };
    return vector_bytes(mcv_values, mcv_count) + vector_bytes(mcv_counts, mcv_count) + vector_bytes(mcv_purged_rows, mcv_count)
        + vector_bytes(mcv_estimated_forgotten_rows, mcv_count) + vector_bytes(mcv_prefix, mcv_count + 1)
        + residual_centroids.allocatedBytes(residual_mean_count);
}

size_t StatisticsHistogram::allocatedBytes() const
{
    /// The first estimation builds the model after the object is put into the statistics cache, see `getModel`, so
    /// count it even if it is not built yet: `getModel` reserves exactly these sizes for the MCVs, and at most these for
    /// the residual centroids, which are at most the centroids of the canonical residual. Compressing the residual does
    /// not add centroids. It can be built concurrently.
    std::lock_guard lock(model_mutex);
    const size_t mcv_count = frequent_values.size();
    const size_t residual_mean_count = residual.getCentroids().size();
    const size_t model_bytes
        = model ? model->allocatedBytes(mcv_count, residual_mean_count) : Model{}.allocatedBytes(mcv_count, residual_mean_count);

    return sizeof(*this) + data_type_name.capacity() + frequent_values.allocatedBytes() + residual.allocatedBytes()
        + spill_buffer.capacity() * sizeof(HistogramFrequentValues::Spill::value_type) + model_bytes;
}

bool StatisticsHistogram::isCompatibleWith(const IStatistics & other) const
{
    /// Different parameters are fine: the merged statistic keeps the parameters of the accumulating statistic.
    const auto * histogram = typeid_cast<const StatisticsHistogram *>(&other);
    return histogram && data_type_name == histogram->data_type_name;
}

bool StatisticsHistogram::mergeLosesInformation(const IStatistics & other) const
{
    /// The values evicted by a smaller summary can have more rows than the maximum error of this one, so this summary
    /// would track them if it was built from the rows. A smaller summary that has not evicted any row is exact.
    const auto * histogram = typeid_cast<const StatisticsHistogram *>(&other);
    return histogram && histogram->frequent_values.getCapacity() < frequent_values.getCapacity()
        && histogram->frequent_values.getMaximumError() != 0;
}

bool histogramStatisticsValidator(const SingleStatisticsDescription & description, const DataTypePtr & data_type)
{
    const bool is_internal_placeholder = !description.ast || description.ast->as<ASTIdentifier>();
    [[maybe_unused]] const auto parameters = StatisticsHistogram::getParametersFromDescription(description, !is_internal_placeholder);
    return removeLowCardinalityAndNullable(data_type)->isValueRepresentedByNumber();
}

StatisticsPtr histogramStatisticsCreator(const SingleStatisticsDescription & description, const DataTypePtr & data_type)
{
    return std::make_shared<StatisticsHistogram>(description, data_type);
}

}
