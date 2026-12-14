#include <Storages/Statistics/StatisticsStringHistogram.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/convertFieldToType.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>

#include <xxhash.h>

#include <algorithm>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_STATISTICS;
extern const int LOGICAL_ERROR;
}

namespace
{

/// The payload of `StatisticsStringHistogram`. It is not read by `StatisticsHistogram`, whose payload has a version of its
/// own: the class is chosen by the type of the column, which the statistics file stores.
constexpr UInt8 STRING_HISTOGRAM_PAYLOAD_VERSION = 1;

}

StatisticsStringHistogram::StatisticsStringHistogram(const SingleStatisticsDescription & description, const DataTypePtr & data_type_)
    : IHistogramStatistics(description)
    , data_type(removeLowCardinalityAndNullable(data_type_))
    , data_type_name(data_type_->getName())
    , frequent_values(StatisticsHistogram::getParametersFromDescription(description, false).mcv_values)
{
    if (const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(data_type.get()))
        fixed_string_size = fixed_string_type->getN();
    else if (!isString(data_type))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Histogram statistics of strings do not support type {}", data_type_name);
}

UInt64 StatisticsStringHistogram::hashValue(std::string_view bytes)
{
    /// The same as the SQL function `xxh3` of a `String`. Persisted, so it must not change.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wused-but-marked-unused"
    return XXH_INLINE_XXH3_64bits(bytes.data(), bytes.size());
#pragma clang diagnostic pop
}

void StatisticsStringHistogram::invalidateModel()
{
    std::lock_guard lock(model_mutex);
    model.reset();
}

void StatisticsStringHistogram::add(UInt64 hash)
{
    ++non_null_count;
    frequent_values.update(hash, spill_buffer);
    spill_buffer.clear();
}

void StatisticsStringHistogram::buildLowCardinality(const ColumnLowCardinality & column)
{
    const auto & dictionary = column.getDictionary();
    const auto & indexes = column.getIndexes();
    const size_t rows = indexes.size();

    /// A dictionary can be shared by many blocks and be larger than this one. Then the values of the rows are hashed.
    if (dictionary.size() > rows)
    {
        for (size_t row = 0; row < rows; ++row)
            if (!column.isNullAt(row))
                add(hashValue(column.getDataAt(row)));
        return;
    }

    /// Every value of the dictionary is hashed at most once. The rows are counted in their order, so the summary is the same
    /// as for the same values in a `String` column.
    VectorWithMemoryTracking<UInt64> hashes(dictionary.size());
    VectorWithMemoryTracking<UInt8> hashed(dictionary.size());
    for (size_t row = 0; row < rows; ++row)
    {
        const UInt64 index = indexes.getUInt(row);
        if (dictionary.isNullAt(index))
            continue;
        if (!hashed[index])
        {
            hashes[index] = hashValue(dictionary.getDataAt(index));
            hashed[index] = 1;
        }
        add(hashes[index]);
    }
}

void StatisticsStringHistogram::build(const ColumnPtr & column)
{
    const IColumn * values = column.get();
    const NullMap * null_map = nullptr;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(values))
    {
        values = &nullable->getNestedColumn();
        null_map = &nullable->getNullMapData();
    }

    /// The rows are counted one at a time in their order, so the purges happen after the same rows however the rows are split
    /// into blocks.
    auto build_rows = [&](const auto & typed_values)
    {
        for (size_t row = 0; row < typed_values.size(); ++row)
            if (!null_map || !(*null_map)[row])
                add(hashValue(typed_values.getDataAt(row)));
    };

    if (const auto * string_values = typeid_cast<const ColumnString *>(values))
        build_rows(*string_values);
    else if (const auto * fixed_string_values = typeid_cast<const ColumnFixedString *>(values))
        build_rows(*fixed_string_values);
    else if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(values); low_cardinality && !null_map)
        buildLowCardinality(*low_cardinality);
    else
    {
        /// Other representations of the column, e.g. a sparse column.
        for (size_t row = 0; row < column->size(); ++row)
            if (!column->isNullAt(row))
                add(hashValue(column->getDataAt(row)));
    }
    invalidateModel();
}

void StatisticsStringHistogram::finalize()
{
    if (frequent_values.isFinal())
        return;
    frequent_values.finalize(spill_buffer);
    spill_buffer.clear();
}

const HistogramFrequentHashes & StatisticsStringHistogram::getFinal(std::optional<HistogramFrequentHashes> & storage) const
{
    if (frequent_values.isFinal())
        return frequent_values;
    HistogramFrequentHashes::Spill spill;
    storage.emplace(frequent_values.getFinalized(spill));
    return *storage;
}

void StatisticsStringHistogram::merge(const StatisticsPtr & other_stats)
{
    const auto * other = typeid_cast<const StatisticsStringHistogram *>(other_stats.get());
    if (!other || data_type_name != other->data_type_name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot merge incompatible histogram statistics");

    /// Both summaries are used as `finalize` leaves them. This statistic is finalized first, so if it is `other`, `other` is
    /// final as well, and `merge` copies it before it modifies the summary. This (accumulating) statistic keeps its parameter.
    finalize();
    std::optional<HistogramFrequentHashes> other_finalized;
    const auto & other_frequent_values = other->getFinal(other_finalized);
    non_null_count += other->non_null_count;
    frequent_values.merge(other_frequent_values, spill_buffer);
    spill_buffer.clear();
    invalidateModel();
}

void StatisticsStringHistogram::serialize(WriteBuffer & buf, StatisticsFileVersion /*version*/)
{
    /// The statistic is written as `finalize` would leave it, but it is not finalized, so that building more rows gives the
    /// same result as if it was not written.
    std::optional<HistogramFrequentHashes> finalized;
    const auto & final_frequent_values = getFinal(finalized);

    writeBinary(STRING_HISTOGRAM_PAYLOAD_VERSION, buf);
    writeVarUInt(frequent_values.getRequestedValues(), buf);
    /// The summary size is stored beside `M`, so a payload does not depend on how `M` is rounded up.
    writeVarUInt(frequent_values.getCapacity(), buf);
    writeVarUInt(non_null_count, buf);
    final_frequent_values.serialize(buf);
}

void StatisticsStringHistogram::deserialize(ReadBuffer & buf, StatisticsFileVersion /*version*/)
{
    UInt8 payload_version = 0;
    readBinary(payload_version, buf);
    if (payload_version != STRING_HISTOGRAM_PAYLOAD_VERSION)
    {
        /// A payload of a newer version cannot be interpreted. Skip it instead of failing:
        /// `ColumnStatistics::deserialize` drops the statistic, and it is built again by a merge.
        unusable = true;
        return;
    }

    UInt64 stored_mcv_values = 0;
    readVarUInt(stored_mcv_values, buf);
    if (stored_mcv_values < HistogramFrequentHashes::MIN_VALUES || stored_mcv_values > HistogramFrequentHashes::MAX_VALUES)
        throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Invalid histogram number of most common values {}", stored_mcv_values);

    UInt64 stored_summary_size = 0;
    readVarUInt(stored_summary_size, buf);
    if (stored_summary_size < stored_mcv_values || stored_summary_size > HistogramFrequentHashes::MAX_VALUES)
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "Invalid histogram summary size {} for {} most common values",
            stored_summary_size,
            stored_mcv_values);

    UInt64 stored_non_null_count = 0;
    readVarUInt(stored_non_null_count, buf);

    /// Every hash is a possible value. The summary checks that its counters and its maximum error account for exactly the
    /// non-NULL rows.
    HistogramFrequentHashes restored_frequent_values(stored_mcv_values, stored_summary_size);
    restored_frequent_values.deserialize(buf, stored_non_null_count, 0, std::numeric_limits<UInt64>::max());

    frequent_values = std::move(restored_frequent_values);
    non_null_count = stored_non_null_count;
    unusable = false;
    invalidateModel();
}

const StatisticsStringHistogram::Model & StatisticsStringHistogram::getModel() const
{
    std::lock_guard lock(model_mutex);
    if (model)
        return *model;

    /// The model describes the statistic as `finalize` would leave it. Its items take at most the memory that
    /// `allocatedBytes` counts.
    Model result;
    std::optional<HistogramFrequentHashes> finalized;
    const auto & final_frequent_values = getFinal(finalized);
    result.maximum_error = final_frequent_values.getMaximumError();
    result.items = final_frequent_values.getSortedItems();
    for (const auto & item : result.items)
    {
        const UInt64 guaranteed_rows = item.count + item.purged_rows;
        if (guaranteed_rows <= result.maximum_error)
            continue;
        result.frequent_rows += guaranteed_rows;
        ++result.frequent_values;
    }

    model = std::move(result);
    return *model;
}

std::optional<UInt64> StatisticsStringHistogram::tryHashField(const Field & val) const
{
    /// The same conversion as `countmin` does: a shorter string is padded with zero bytes for a `FixedString(N)`.
    const Field converted = tryConvertFieldToType(val, *data_type);
    if (converted.getType() != Field::Types::String)
        return std::nullopt;
    const auto & bytes = converted.safeGet<String>();
    /// A longer string is no value of a `FixedString(N)`. It is left to the other statistics.
    if (fixed_string_size != 0 && bytes.size() != fixed_string_size)
        return std::nullopt;
    return hashValue(bytes);
}

std::optional<Float64> StatisticsStringHistogram::estimateEqual(const Field & val) const
{
    return estimateEqualWithBounds(val).rows;
}

IHistogramStatistics::EqualEstimate StatisticsStringHistogram::estimateEqualWithBounds(const Field & val) const
{
    auto answer = [](Float64 rows) { return EqualEstimate{.rows = rows, .bounds = std::nullopt}; };
    auto bounds = [](Float64 lower, Float64 upper) { return EqualEstimate{.rows = std::nullopt, .bounds = EqualBounds{lower, upper}}; };

    const auto hash = tryHashField(val);
    if (!hash)
        return {.rows = std::nullopt, .bounds = std::nullopt};
    if (non_null_count == 0)
        return answer(0.0);

    const auto & current_model = getModel();
    const UInt64 maximum_error = current_model.maximum_error;

    /// A tracked value: its guaranteed rows are a lower bound, and its counter plus delta an upper bound.
    const auto & items = current_model.items;
    const auto it = std::lower_bound(
        items.begin(), items.end(), *hash, [](const HistogramFrequentHashes::Item & item, UInt64 value) { return item.value < value; });
    if (it != items.end() && it->value == *hash)
    {
        const UInt64 guaranteed_rows = it->count + it->purged_rows;
        /// A value with more than delta guaranteed rows is certainly frequent (see `getNonFrequentSummary`).
        if (guaranteed_rows > maximum_error)
            return answer(static_cast<Float64>(guaranteed_rows));
        /// Otherwise the value can have entered the summary shortly before the end and have up to delta more rows.
        return bounds(static_cast<Float64>(guaranteed_rows), static_cast<Float64>(it->count + maximum_error));
    }

    /// If no row was evicted, the summary counts every value, so an untracked value does not occur.
    if (maximum_error == 0)
        return answer(0.0);

    /// Otherwise it occurs at most delta times.
    return bounds(0.0, static_cast<Float64>(maximum_error));
}

IHistogramStatistics::NonFrequentSummary StatisticsStringHistogram::getNonFrequentSummary() const
{
    const auto & current_model = getModel();
    NonFrequentSummary summary;
    summary.finite_rows = static_cast<Float64>(non_null_count);
    summary.maximum_error = current_model.maximum_error;
    summary.frequent_rows = static_cast<Float64>(current_model.frequent_rows);
    summary.frequent_values = current_model.frequent_values;
    return summary;
}

String StatisticsStringHistogram::getNameForLogs() const
{
    return fmt::format("Histogram({}) of hashes", frequent_values.getRequestedValues());
}

ASTPtr StatisticsStringHistogram::getDescriptionAST() const
{
    auto ast = makeASTFunction("histogram", make_intrusive<ASTLiteral>(frequent_values.getRequestedValues()));
    ast->setKind(ASTFunction::Kind::STATISTICS);
    return ast;
}

size_t StatisticsStringHistogram::allocatedBytes() const
{
    /// The first estimation builds the model after the object is put into the statistics cache, see `getModel`, so count it
    /// even if it is not built yet: its items are at most the counters of the summary.
    std::lock_guard lock(model_mutex);
    const size_t model_items = std::max(model ? model->items.capacity() : 0, frequent_values.size());
    return sizeof(*this) + data_type_name.capacity() + frequent_values.allocatedBytes()
        + spill_buffer.capacity() * sizeof(HistogramFrequentHashes::Spill::value_type)
        + model_items * sizeof(HistogramFrequentHashes::Item);
}

bool StatisticsStringHistogram::isCompatibleWith(const IStatistics & other) const
{
    /// Different parameters are fine: the merged statistic keeps the parameters of the accumulating statistic.
    const auto * histogram = typeid_cast<const StatisticsStringHistogram *>(&other);
    return histogram && data_type_name == histogram->data_type_name;
}

bool StatisticsStringHistogram::mergeLosesInformation(const IStatistics & other) const
{
    /// The same rule as `StatisticsHistogram::mergeLosesInformation`.
    const auto * histogram = typeid_cast<const StatisticsStringHistogram *>(&other);
    return histogram && histogram->frequent_values.getCapacity() < frequent_values.getCapacity()
        && (histogram->frequent_values.getMaximumError() != 0 || !histogram->frequent_values.isFinal());
}

UInt64 StatisticsStringHistogram::getMaximumError() const
{
    return getModel().maximum_error;
}

HistogramFrequentHashes::Items StatisticsStringHistogram::getFrequentValues() const
{
    std::optional<HistogramFrequentHashes> finalized;
    return getFinal(finalized).getSortedItems();
}

}
