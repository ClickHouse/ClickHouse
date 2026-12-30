#include <Storages/Statistics/Statistics.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/convertFieldToType.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/parseQuery.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Storages/Statistics/StatisticsBasic.h>
#include <Storages/Statistics/StatisticsCountMinSketch.h>
#include <Storages/Statistics/StatisticsMinMax.h>
#include <Storages/Statistics/StatisticsTDigest.h>
#include <Storages/Statistics/StatisticsUniq.h>
#include <Storages/Statistics/StatisticsUniqV2.h>
#include <Storages/StatisticsDescription.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/logger_useful.h>
#include <Common/ServerOwnedMemory.h>

#include <bit>

#include "config.h" /// USE_DATASKETCHES

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ILLEGAL_STATISTICS;
extern const int INCORRECT_QUERY;
extern const int NOT_IMPLEMENTED;
extern const int LOGICAL_ERROR;
}


bool StatisticsUtils::isSame(const IAggregateFunction & a, const IAggregateFunction & b)
{
    if (a.sizeOfData() != b.sizeOfData())
        return false;
    const auto & a_types = a.getArgumentTypes();
    const auto & b_types = b.getArgumentTypes();
    if (a_types.size() != b_types.size())
        return false;
    for (size_t i = 0; i < a_types.size(); ++i)
        if (!a_types[i]->equals(*b_types[i]))
            return false;
    return true;
}

void StatisticsUtils::updateMin(Field & accumulator, const Field & value)
{
    if (value.isNull())
        return;

    if (accumulator.isNull() || isNaNField(accumulator))
        accumulator = value;
    else if (!isNaNField(value) && value < accumulator)
        accumulator = value;
}

void StatisticsUtils::updateMax(Field & accumulator, const Field & value)
{
    if (value.isNull())
        return;

    if (accumulator.isNull() || isNaNField(accumulator))
        accumulator = value;
    else if (!isNaNField(value) && accumulator < value)
        accumulator = value;
}

bool StatisticsUtils::hasNaNInOneBoundOnly(const Field & min, const Field & max)
{
    return isNaNField(min) != isNaNField(max);
}

namespace
{

enum BoundsMask : UInt8
{
    HasMin = 1,
    HasMax = 2,
};

FormatSettings getBoundsFormatSettings()
{
    FormatSettings settings;
    /// `IColumn::getExtremes` gives a `UInt64` for a `Bool` column, and the bounds of statistics read from a
    /// part are compared with the ones built from the blocks of another part when they are merged.
    settings.binary.read_bool_field_as_int = true;
    return settings;
}

}

void StatisticsUtils::serializeBounds(const Field & min, const Field & max, const IDataType & data_type, WriteBuffer & buf)
{
    UInt8 mask = 0;
    if (!min.isNull())
        mask |= BoundsMask::HasMin;
    if (!max.isNull())
        mask |= BoundsMask::HasMax;
    writeBinaryLittleEndian(mask, buf);

    const auto serialization = data_type.getDefaultSerialization();
    const auto settings = getBoundsFormatSettings();
    if (mask & BoundsMask::HasMin)
        serialization->serializeBinary(min, buf, settings);
    if (mask & BoundsMask::HasMax)
        serialization->serializeBinary(max, buf, settings);
}

void StatisticsUtils::deserializeBounds(Field & min, Field & max, const IDataType & data_type, ReadBuffer & buf)
{
    UInt8 mask = 0;
    readBinaryLittleEndian(mask, buf);
    if (mask & ~(BoundsMask::HasMin | BoundsMask::HasMax))
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "Unknown flags {} of the bounds of statistics. The statistics file may be corrupted. "
            "Please run `ALTER TABLE [db.]table MATERIALIZE STATISTICS ALL` to regenerate the statistics.",
            static_cast<UInt32>(mask));

    const auto serialization = data_type.getDefaultSerialization();
    const auto settings = getBoundsFormatSettings();
    min = Field();
    max = Field();
    if (mask & BoundsMask::HasMin)
        serialization->deserializeBinary(min, buf, settings);
    if (mask & BoundsMask::HasMax)
        serialization->deserializeBinary(max, buf, settings);
}

UInt64 StatisticsUtils::getSerializedBoundsSize(const Field & min, const Field & max, const IDataType & data_type)
{
    const UInt64 value_size = data_type.getSizeOfValueInMemory();
    return sizeof(UInt8) + (min.isNull() ? 0 : value_size) + (max.isNull() ? 0 : value_size);
}

bool StatisticsUtils::isBoundOfType(const Field & bound, const IDataType & data_type)
{
    if (bound.isNull())
        return true;

    /// The same as `Field::safeGet` used by the serialization: `Bool`, `UInt64` and `Int64` are interchangeable.
    auto is_integer = [](Field::Types::Which which)
    {
        return which == Field::Types::Bool || which == Field::Types::UInt64 || which == Field::Types::Int64;
    };
    const auto expected = data_type.getDefault().getType();
    const auto actual = bound.getType();
    return actual == expected || (is_integer(actual) && is_integer(expected));
}

std::optional<Float64> StatisticsUtils::tryConvertToFloat64(const Field & value, const DataTypePtr & data_type)
{
    if (!data_type->isValueRepresentedByNumber())
        return {};

    try
    {
        if (value.getType() == Field::Types::String)
        {
            ReadBufferFromString buffer(value.safeGet<String>());
            Float64 result = 0;
            readFloatTextPrecise(result, buffer);
            assertEOF(buffer);
            return result;
        }

        return applyVisitor(FieldVisitorConvertToNumber<Float64>(), value);
    }
    catch (...)
    {
        tryLogCurrentException("StatisticsUtils", "Cannot convert field to Float64", LogsLevel::information);
        return {};
    }
}

namespace
{

/// Wider integer type used to compute `(v - mn)` and `(mx - mn)` without overflow,
/// before the result is converted to Float64.
/// Int256/UInt256 have no wider type, so they are intentionally omitted here and
/// fall back to the Float64 path in `interpolateLessLinear` instead.
template <typename T>
struct WiderIntType
{
    using type = T;
};
template <>
struct WiderIntType<UInt64>
{
    using type = UInt128;
};
template <>
struct WiderIntType<Int64>
{
    using type = Int128;
};
template <>
struct WiderIntType<UInt128>
{
    using type = UInt256;
};
template <>
struct WiderIntType<Int128>
{
    using type = Int256;
};

/// Computes (v - mn) / (mx - mn) * row_count as Float64. Widens to a larger type before
/// subtracting so that values near 2^53 are not collapsed by the eventual Float64 conversion
/// (this matters for `UInt64` / `Int64` ranges). Assumes mn <= v <= mx and mn < mx.
template <typename T>
Float64 interpolateLessLinearTyped(const Field & val, const Field & min, const Field & max, UInt64 row_count)
{
    T v = val.safeGet<T>();
    T mn = min.safeGet<T>();
    T mx = max.safeGet<T>();
    if (v < mn)
        return 0.0;
    if (v > mx)
        return static_cast<Float64>(row_count);
    if (mn == mx)
        return (v == mx) ? static_cast<Float64>(row_count) : 0.0;
    using W = typename WiderIntType<T>::type;
    return static_cast<Float64>(static_cast<W>(v) - static_cast<W>(mn)) / static_cast<Float64>(static_cast<W>(mx) - static_cast<W>(mn))
        * static_cast<Float64>(row_count);
}

}

std::optional<Float64> StatisticsUtils::interpolateLessLinear(
    const Field & val, const Field & min, const Field & max, UInt64 row_count, const DataTypePtr & data_type)
{
    /// Native-precision path when all three fields share the same numeric type.
    if (val.getType() == min.getType() && val.getType() == max.getType())
    {
        switch (val.getType())
        {
            case Field::Types::UInt64: return interpolateLessLinearTyped<UInt64>(val, min, max, row_count);
            case Field::Types::Int64: return interpolateLessLinearTyped<Int64>(val, min, max, row_count);
            case Field::Types::UInt128: return interpolateLessLinearTyped<UInt128>(val, min, max, row_count);
            case Field::Types::Int128: return interpolateLessLinearTyped<Int128>(val, min, max, row_count);
            /// Int256/UInt256 have no wider type, so `(v - mn)` and `(mx - mn)` can overflow
            /// inside `interpolateLessLinearTyped`. Fall through to the Float64 fallback below.
            case Field::Types::Float64: return interpolateLessLinearTyped<Float64>(val, min, max, row_count);
            default: break;
        }
    }

    /// Fallback: convert all three to Float64 (e.g. mismatched types or Decimal).
    auto val_as_float = tryConvertToFloat64(val, data_type);
    auto min_as_float = tryConvertToFloat64(min, data_type);
    auto max_as_float = tryConvertToFloat64(max, data_type);
    if (!val_as_float || !min_as_float || !max_as_float)
        return std::nullopt;
    return interpolateLessLinearTyped<Float64>(Field(*val_as_float), Field(*min_as_float), Field(*max_as_float), row_count);
}

namespace
{

/// Whether every value of `data_type` is represented by an integer, unscaled for the types with a scale, so that the
/// values between two bounds are among the integers between their representations.
bool hasCountableValues(const DataTypePtr & data_type)
{
    const WhichDataType which(removeLowCardinalityAndNullable(data_type));
    return which.isInteger() || which.isDecimal() || which.isEnum() || which.isIPv4()
        || which.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64();
}

/// `max - min + 1`, saturated at the maximum of `UInt64`; std::nullopt for a minimum above the maximum. The difference
/// of two values of a signed type fits in the unsigned type of the same width, where it is computed modulo 2^bits:
/// `max - min` of the extremes of `Int64` overflows `Int64`.
template <typename T>
std::optional<UInt64> countIntegersBetween(T min, T max)
{
    if (max < min)
        return std::nullopt;
    using Unsigned = make_unsigned_t<T>;
    const Unsigned difference = static_cast<Unsigned>(max) - static_cast<Unsigned>(min);
    if (difference >= std::numeric_limits<UInt64>::max())
        return std::numeric_limits<UInt64>::max();
    return static_cast<UInt64>(difference) + 1;
}

/// The span of the unscaled integers of two decimals, which have the scale of their column type.
template <typename T>
std::optional<UInt64> countDecimalsBetween(const Field & min, const Field & max)
{
    const auto & min_decimal = min.safeGet<DecimalField<T>>();
    const auto & max_decimal = max.safeGet<DecimalField<T>>();
    if (min_decimal.getScale() != max_decimal.getScale())
        return std::nullopt;
    /// `Decimal32` is widened, so that only 64-bit and wider integers are counted.
    using Native = std::conditional_t<sizeof(typename T::NativeType) < sizeof(Int64), Int64, typename T::NativeType>;
    return countIntegersBetween<Native>(min_decimal.getValue().value, max_decimal.getValue().value);
}

}

std::optional<UInt64> StatisticsUtils::getValueSpan(const Field & min, const Field & max, const DataTypePtr & data_type)
{
    if (!hasCountableValues(data_type) || min.getType() != max.getType())
        return std::nullopt;

    switch (min.getType())
    {
        case Field::Types::UInt64: return countIntegersBetween(min.safeGet<UInt64>(), max.safeGet<UInt64>());
        case Field::Types::Int64: return countIntegersBetween(min.safeGet<Int64>(), max.safeGet<Int64>());
        case Field::Types::Bool: return countIntegersBetween<UInt64>(min.safeGet<bool>(), max.safeGet<bool>());
        case Field::Types::IPv4:
            return countIntegersBetween<UInt64>(min.safeGet<IPv4>().toUnderType(), max.safeGet<IPv4>().toUnderType());
        case Field::Types::UInt128: return countIntegersBetween(min.safeGet<UInt128>(), max.safeGet<UInt128>());
        case Field::Types::Int128: return countIntegersBetween(min.safeGet<Int128>(), max.safeGet<Int128>());
        case Field::Types::UInt256: return countIntegersBetween(min.safeGet<UInt256>(), max.safeGet<UInt256>());
        case Field::Types::Int256: return countIntegersBetween(min.safeGet<Int256>(), max.safeGet<Int256>());
        /// Also `DateTime64` and `Time64`.
        case Field::Types::Decimal32: return countDecimalsBetween<Decimal32>(min, max);
        case Field::Types::Decimal64: return countDecimalsBetween<Decimal64>(min, max);
        case Field::Types::Decimal128: return countDecimalsBetween<Decimal128>(min, max);
        case Field::Types::Decimal256: return countDecimalsBetween<Decimal256>(min, max);
        default: return std::nullopt;
    }
}

/// Returns the first available uniq-style cardinality estimator (prefers Uniq over UniqV2 because Uniq has better precision).
static const IStatistics * findUniqStats(const ColumnStatistics::StatsMap & m)
{
    if (auto it = m.find(StatisticsType::Uniq); it != m.end())
        return it->second.get();
    if (auto it = m.find(StatisticsType::UniqV2); it != m.end())
        return it->second.get();
    return nullptr;
}

IStatistics::IStatistics(const SingleStatisticsDescription & stat_)
    : stat(stat_)
{
}

size_t IStatistics::fieldAllocatedBytes(const Field & field)
{
    /// A node of `std::map` holds the value and three pointers and a color.
    static constexpr size_t map_node_overhead = 4 * sizeof(void *);

    auto vector_allocated_bytes = [](const FieldVector & vector)
    {
        size_t res = vector.capacity() * sizeof(Field);
        for (const auto & element : vector)
            res += fieldAllocatedBytes(element);
        return res;
    };

    switch (field.getType())
    {
        case Field::Types::String:
            return field.safeGet<String>().capacity();
        case Field::Types::Array:
            return vector_allocated_bytes(field.safeGet<Array>());
        case Field::Types::Tuple:
            return vector_allocated_bytes(field.safeGet<Tuple>());
        case Field::Types::Map:
            return vector_allocated_bytes(field.safeGet<Map>());
        case Field::Types::Object:
        {
            size_t res = 0;
            for (const auto & [key, value] : field.safeGet<Object>())
                res += sizeof(Object::value_type) + map_node_overhead + key.capacity() + fieldAllocatedBytes(value);
            return res;
        }
        case Field::Types::AggregateFunctionState:
        {
            const auto & state = field.safeGet<AggregateFunctionStateData>();
            return state.name.capacity() + state.data.capacity();
        }
        default:
            return 0;
    }
}

ColumnStatistics::ColumnStatistics(const ColumnStatisticsDescription & stats_desc_)
    : stats_desc(stats_desc_)
{
}

namespace
{

/// Every row holds the default of its type. For Nullable, the values under the NULLs must be defaults too.
bool isFullColumnOfTypeDefaults(const IColumn & column)
{
    if (column.isConst() || column.isSparse())
        return false;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
        return nullable->hasOnlyTypeDefaults() && isFullColumnOfTypeDefaults(nullable->getNestedColumn());
    if (typeid_cast<const ColumnString *>(&column) || column.isFixedAndContiguous())
        return column.hasOnlyTypeDefaults();
    return false;
}

}

void ColumnStatistics::build(const ColumnPtr & column)
{
    rows += column->size();

    /// `basic` and `uniq_v2` read only the values of a sparse column, so for a non-empty column of type defaults a sparse
    /// column without values gives the same statistics. Not for an empty one: sparse values always hold the default.
    ColumnPtr type_defaults;
    if (!column->empty() && (stats.contains(StatisticsType::Basic) || stats.contains(StatisticsType::UniqV2))
        && isFullColumnOfTypeDefaults(*column))
    {
        auto sparse = ColumnSparse::create(column->cloneEmpty());
        sparse->insertManyDefaults(column->size());
        type_defaults = std::move(sparse);
    }

    for (const auto & stat : stats)
    {
        if (type_defaults && (stat.first == StatisticsType::Basic || stat.first == StatisticsType::UniqV2))
            stat.second->build(type_defaults);
        else
            stat.second->build(column);
    }
}

void ColumnStatistics::merge(const ColumnStatisticsPtr & other)
{
    rows += other->rows;
    for (const auto & stat_it : stats)
    {
        if (auto it = other->stats.find(stat_it.first); it != other->stats.end())
        {
            stat_it.second->merge(it->second);
        }
    }
    for (const auto & stat_it : other->stats)
    {
        if (!stats.contains(stat_it.first))
        {
            stats.insert(stat_it);
        }
    }
}

bool ColumnStatistics::structureEquals(const ColumnStatistics & other) const
{
    /// A collector is built once from the declared column type, so merging a part statistic built on a
    /// different type (e.g. a MODIFY COLUMN that flips nullability) feeds mismatched aggregate-state
    /// layouts to ColumnStatistics::merge. Treat a different declared type as a different structure so
    /// the merge path rebuilds the statistics instead of merging incompatible states. Compare type
    /// names rather than equals(): custom-named types like Bool share UInt8's typeid and compare equal
    /// under equals(), but carry a distinct serialized statistics layout, so a name difference matters.
    const auto & lhs_type = stats_desc.data_type;
    const auto & rhs_type = other.stats_desc.data_type;
    if (!lhs_type || !rhs_type || lhs_type->getName() != rhs_type->getName())
        return false;

    if (stats.size() != other.stats.size())
        return false;

    auto i = stats.begin();
    auto j = other.stats.begin();

    for (; i != stats.end(); ++i, ++j)
    {
        if (i->first != j->first)
            return false;
        if (!i->second->isCompatibleWith(*j->second))
            return false;
    }

    return true;
}

std::shared_ptr<ColumnStatistics> ColumnStatistics::cloneEmpty() const
{
    /// The statistics are recreated from their descriptions, which does not reproduce the structure of
    /// statistics deserialized from an older format (e.g. `basic` without a default-value count), so
    /// copy it explicitly: the clone must be compatible with the original (see `structureEquals`).
    auto result = MergeTreeStatisticsFactory::instance().get(stats_desc);
    for (const auto & [type, single_stats] : result->stats)
    {
        if (auto it = stats.find(type); it != stats.end())
            single_stats->copyStructureFrom(*it->second);
    }
    return result;
}

UInt64 IStatistics::estimateCardinality() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cardinality estimation is not implemented for this type of statistics");
}

std::optional<Float64> IStatistics::estimateEqual(const Field & /*val*/) const
{
    return std::nullopt;
}

std::optional<Float64> IStatistics::estimateLess(const Field & /*val*/) const
{
    return std::nullopt;
}

Float64 IStatistics::estimateRange(const Range & /*range*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Range estimation is not implemented for this type of statistics");
}

/// Notes:
/// - Statistics object usually only support estimation for certain types of predicates, e.g.
///    - TDigest: '< X' (less-than predicates)
///    - Count-min sketches: '= X' (equal predicates)
///    - Uniq (HyperLogLog): 'count distinct(*)' (column cardinality)
///
/// If multiple statistics objects in a column support estimating a predicate, we want to try statistics in order of descending accuracy
/// (e.g. MinMax statistics are simpler than TDigest statistics and thus worse for estimating 'less' predicates).
///
/// Sometimes, it is possible to combine multiple statistics in a clever way. For that reason, all estimation are performed in a central
/// place (here), and we don't simply pass the predicate to the first statistics object that supports it natively.

std::optional<Float64> ColumnStatistics::estimateLess(const Field & val) const
{
    /// Comparisons with NaN are always false, so `x < NaN` has zero selectivity.
    if (val.isNaN())
        return 0;

    if (stats.contains(StatisticsType::TDigest))
        if (auto result = stats.at(StatisticsType::TDigest)->estimateLess(val))
            return result;
    if (stats.contains(StatisticsType::Basic))
        if (auto result = stats.at(StatisticsType::Basic)->estimateLess(val))
            return result;
    if (stats.contains(StatisticsType::MinMax))
        if (auto result = stats.at(StatisticsType::MinMax)->estimateLess(val))
            return result;
    return std::nullopt;
}

std::optional<Float64> ColumnStatistics::estimateGreater(const Field & val) const
{
    /// Comparisons with NaN are always false, so `x > NaN` has zero selectivity.
    if (val.isNaN())
        return 0;

    if (auto less = estimateLess(val))
        return static_cast<Float64>(getNonNullRowCount()) - *less;
    return std::nullopt;
}

std::optional<Float64> ColumnStatistics::estimateEqual(const Field & val) const
{
    /// Comparisons with NaN are always false, so `x = NaN` has zero selectivity.
    if (val.isNaN())
        return 0;

    if (auto it = stats.find(StatisticsType::Basic); it != stats.end())
        if (auto estimate = it->second->estimateEqual(val))
            return estimate;

    const IStatistics * uniq_stats = findUniqStats(stats);
    if (stats_desc.data_type->isValueRepresentedByNumber() && uniq_stats != nullptr && stats.contains(StatisticsType::TDigest))
    {
        /// 2048 is the default number of buckets in TDigest. In this case, TDigest stores exactly one value (with many rows) for every bucket.
        if (uniq_stats->estimateCardinality() < 2048)
        {
            return stats.at(StatisticsType::TDigest)->estimateEqual(val);
        }
    }
#if USE_DATASKETCHES
    if (stats.contains(StatisticsType::CountMinSketch))
    {
        return stats.at(StatisticsType::CountMinSketch)->estimateEqual(val);
    }
#endif
    if (hasCardinality())
    {
        UInt64 distinct_values = estimateCardinality();
        if (distinct_values == 0 || rows == 0)
            return 0;
        /// Uniq ignores NULLs, so divide non-NULL row count by distinct values.
        /// `getNonNullRowCount` returns `rows` when null-count tracking is absent.
        return static_cast<Float64>(getNonNullRowCount()) / static_cast<Float64>(distinct_values);
    }

    return std::nullopt;
}

std::optional<Float64> ColumnStatistics::estimateRange(const Range & range) const
{
    if (range.empty())
        return 0;

    if (range.isInfinite())
        return static_cast<Float64>(getNonNullRowCount());

    if (range.left == range.right)
        return estimateEqual(range.left);

    if (range.left.isNegativeInfinity())
        return estimateLess(range.right);

    if (range.right.isPositiveInfinity())
        return estimateGreater(range.left);

    auto right_count = estimateLess(range.right);
    auto left_count = estimateLess(range.left);
    if (!right_count || !left_count)
        return std::nullopt;
    return *right_count - *left_count;
}

std::optional<UInt64> ColumnStatistics::getValueSpanOfBounds() const
{
    const Field * min = nullptr;
    const Field * max = nullptr;
    if (auto it = stats.find(StatisticsType::Basic); it != stats.end())
    {
        const auto & basic = assert_cast<const StatisticsBasic &>(*it->second);
        /// The source of a summary (of a data lake file) decides the distinct count from its own metadata, and bounds
        /// merged with a summary without bounds miss the values of its rows.
        if (!basic.hasNumericMinMax() || basic.includesSummary() || !basic.minMaxCoversAllValues())
            return std::nullopt;
        min = &basic.getMin();
        max = &basic.getMax();
    }
    else if (auto minmax_it = stats.find(StatisticsType::MinMax); minmax_it != stats.end())
    {
        const auto & minmax = assert_cast<const StatisticsMinMax &>(*minmax_it->second);
        min = &minmax.getMin();
        max = &minmax.getMax();
    }
    else
        return std::nullopt;

    return StatisticsUtils::getValueSpan(*min, *max, stats_desc.data_type);
}

std::optional<UInt64> ColumnStatistics::getCardinalityFromValueSpan() const
{
    /// The span is only an upper bound: the values between the bounds need not all occur. Those of a low-cardinality
    /// column, such as a status, a small enumeration or the days of a period, usually do, but a span close to the rows is
    /// typical of a key with gaps. TPC-H order keys use 8 of every 32 values, so their span is 4 times their distinct
    /// count but still below the rows of `lineitem`: taken as the distinct count, it made a join on the key look 4 times
    /// more selective than it is. So the span is taken only where the non-NULL rows average at least
    /// `min_rows_per_value_of_span` per value of it, which also keeps it below the guess of `default_cardinality_ratio` of
    /// the rows. A span above the rows, of a sparse key or a timestamp, is never taken.
    const auto span = getValueSpanOfBounds();
    if (!span || *span > getNonNullRowCount() / min_rows_per_value_of_span)
        return std::nullopt;
    return span;
}

bool ColumnStatistics::hasCardinality() const
{
    return external_cardinality || findUniqStats(stats) != nullptr || getCardinalityFromValueSpan().has_value();
}

UInt64 ColumnStatistics::estimateCardinality() const
{
    if (external_cardinality)
        return *external_cardinality;
    if (const IStatistics * uniq_stats = findUniqStats(stats))
    {
        return uniq_stats->estimateCardinality();
    }
    /// Without `uniq` statistics, the span of the bounds bounds the distinct values, e.g. 5 for the values 0 to 4. As
    /// the interpolation of ranges between the bounds, it takes the values to fill the span.
    if (const auto span = getCardinalityFromValueSpan())
        return *span;
    /// Otherwise, guess that a share of `default_cardinality_ratio` (10%) of the rows are distinct. A span too close to
    /// the non-NULL rows to be taken as the distinct count still bounds it, which can be below the guess where many rows
    /// are NULL.
    const UInt64 guess = UInt64(static_cast<Float64>(rows) * ConditionSelectivityEstimator::default_cardinality_ratio);
    if (const auto span = getValueSpanOfBounds())
        return std::min(guess, *span);
    return guess;
}

bool ColumnStatistics::hasNullCount() const
{
    if (auto it = stats.find(StatisticsType::Basic); it != stats.end())
        return assert_cast<const StatisticsBasic &>(*it->second).hasNullCount();
    return false;
}

bool ColumnStatistics::hasMinMax() const
{
    if (stats.contains(StatisticsType::MinMax))
        return true;
    if (auto it = stats.find(StatisticsType::Basic); it != stats.end())
        return assert_cast<const StatisticsBasic &>(*it->second).hasNumericMinMax();
    return false;
}

bool ColumnStatistics::hasSum() const
{
    auto it = stats.find(StatisticsType::Basic);
    return it != stats.end() && assert_cast<const StatisticsBasic &>(*it->second).hasSum();
}

UInt64 ColumnStatistics::getNullCount() const
{
    if (auto it = stats.find(StatisticsType::Basic); it != stats.end())
    {
        const auto & basic = assert_cast<const StatisticsBasic &>(*it->second);
        if (basic.hasNullCount())
            return basic.getNullCount();
    }
    return 0;
}

std::optional<Float64> ColumnStatistics::getAvgStringBytes() const
{
    if (auto it = stats.find(StatisticsType::Basic); it != stats.end())
    {
        const auto & basic = assert_cast<const StatisticsBasic &>(*it->second);
        if (basic.hasStringLengthAvg())
            return static_cast<Float64>(basic.getStringLengthAvg());
    }
    return std::nullopt;
}

UInt64 ColumnStatistics::getNonNullRowCount() const
{
    if (hasNullCount())
    {
        UInt64 null_count = getNullCount();
        return null_count <= rows ? rows - null_count : 0;
    }
    return rows;
}

UInt64 ColumnStatistics::estimateDefaults() const
{
    if (auto it = stats.find(StatisticsType::Basic); it != stats.end())
    {
        const auto & basic = assert_cast<const StatisticsBasic &>(*it->second);
        if (basic.hasDefaultCount())
            return basic.getDefaultCount();
    }
    return 0;
}

Float64 ColumnStatistics::estimateIsNull() const
{
    if (rows == 0)
        return 0.0;
    if (hasNullCount())
        return static_cast<Float64>(getNullCount()) / static_cast<Float64>(rows);
    return ConditionSelectivityEstimator::default_cond_equal_factor;
}

Float64 ColumnStatistics::estimateIsNotNull() const
{
    if (rows == 0)
        return 0.0;
    if (hasNullCount())
        return static_cast<Float64>(getNonNullRowCount()) / static_cast<Float64>(rows);
    return 1.0 - ConditionSelectivityEstimator::default_cond_equal_factor;
}

Estimate ColumnStatistics::getEstimate() const
{
    Estimate info;
    info.rows_count = rows;

    for (const auto & [type, _] : stats)
        info.types.insert(type);

    if (const IStatistics * uniq_stats = findUniqStats(stats))
        info.estimated_cardinality = uniq_stats->estimateCardinality();

    if (auto it = stats.find(StatisticsType::Basic); it != stats.end())
    {
        const auto & basic_stats = assert_cast<const StatisticsBasic &>(*it->second);
        if (basic_stats.hasNumericMinMax())
        {
            if (!basic_stats.getMin().isNull())
                info.estimated_min = basic_stats.getMin();
            if (!basic_stats.getMax().isNull())
                info.estimated_max = basic_stats.getMax();
            info.min_max_covers_all_values = basic_stats.minMaxCoversAllValues();
        }
        if (basic_stats.hasNullCount())
        {
            info.estimated_null_count = basic_stats.getNullCount();
            info.null_count_covers_all_rows = basic_stats.nullCountCoversAllRows();
        }
        if (basic_stats.hasDefaultCount())
            info.estimated_default_count = basic_stats.getDefaultCount();
        if (basic_stats.hasSum())
            info.estimated_sum = basic_stats.getSum();
    }
    else if (auto minmax_it = stats.find(StatisticsType::MinMax); minmax_it != stats.end())
    {
        const auto & minmax_stats = assert_cast<const StatisticsMinMax &>(*minmax_it->second);
        if (!minmax_stats.getMin().isNull())
            info.estimated_min = minmax_stats.getMin();
        if (!minmax_stats.getMax().isNull())
            info.estimated_max = minmax_stats.getMax();
    }

    return info;
}

namespace
{

/// Drop the statistics that were read but cannot be used, see `IStatistics::isUnusable`.
void dropUnusableStatistics(ColumnStatistics::StatsMap & stats, ColumnStatisticsDescription & stats_desc)
{
    for (auto it = stats.begin(); it != stats.end();)
    {
        if (it->second->isUnusable())
        {
            LOG_TRACE(
                getLogger("ColumnStatistics"),
                "Dropping {} statistics read from a file, they will be built again by a merge",
                statisticsTypeToString(it->first));
            stats_desc.types_to_desc.erase(it->first);
            it = stats.erase(it);
        }
        else
            ++it;
    }
}

}

void ColumnStatistics::serialize(WriteBuffer & buf, StatisticsFileVersion version) const
{
    if (version != StatisticsFileVersion::V4 && version != StatisticsFileVersion::V5)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot write statistics file of version {}", static_cast<UInt16>(version));

    /// Layout (V4 and V5, which differ only in the payload of `minmax` and `basic`):
    ///   UInt16  version
    ///   UInt64  stat_types_mask
    ///   String  stored_type_name   — column type at write time; deserialization returns nullptr on mismatch
    ///   UInt64  rows
    ///   For each set bit in mask (in ascending bit order):
    ///       UInt64  stat_size
    ///       <stat_size> bytes of per-statistics payload
    /// The per-stat size prefix lets a reader skip statistics types it doesn't recognize.
    writeBinaryLittleEndian(static_cast<UInt16>(version), buf);

    UInt64 stat_types_mask = 0;
    for (const auto & [type, _] : stats)
        stat_types_mask |= 1ULL << static_cast<UInt8>(type);

    writeBinaryLittleEndian(stat_types_mask, buf);
    writeStringBinary(stats_desc.data_type->getName(), buf);

    /// As the column row count is always useful, save it in any case
    writeBinaryLittleEndian(rows, buf);

    /// Write each statistics blob with a length prefix. Statistics that can compute their exact
    /// serialized size can stream directly to the destination; the others keep the temp-buffer
    /// fallback needed for the V4 prefix.
    for (const auto & [type, stat_ptr] : stats)
    {
        if (std::optional<UInt64> serialized_size = stat_ptr->getSerializedSize(version))
        {
            writeBinaryLittleEndian(*serialized_size, buf);

            const auto count_before = buf.count();
            stat_ptr->serialize(buf, version);
            const auto written = static_cast<UInt64>(buf.count() - count_before);
            if (written != *serialized_size)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Statistics serialization for type {} wrote {} bytes but declared {} bytes",
                    statisticsTypeToString(type), written, *serialized_size);

            continue;
        }

        String temp_data;
        WriteBufferFromString temp_buf(temp_data);
        stat_ptr->serialize(temp_buf, version);
        temp_buf.finalize();

        writeBinaryLittleEndian(static_cast<UInt64>(temp_data.size()), buf);
        buf.write(temp_data.data(), temp_data.size());
    }
}

std::shared_ptr<ColumnStatistics> ColumnStatistics::createBasicFromSummary(
    const DataTypePtr & data_type, UInt64 rows, const Field & min_value, const Field & max_value, std::optional<UInt64> null_count)
{
    SingleStatisticsDescription basic_desc(StatisticsType::Basic, nullptr, /*is_implicit_=*/ true);
    ColumnStatisticsDescription stats_desc;
    stats_desc.data_type = data_type;
    stats_desc.types_to_desc.emplace(StatisticsType::Basic, basic_desc);

    auto basic = std::make_shared<StatisticsBasic>(basic_desc, data_type);
    basic->build(rows, min_value, max_value, null_count);

    auto column_stats = std::make_shared<ColumnStatistics>(stats_desc);
    column_stats->stats.emplace(StatisticsType::Basic, std::move(basic));
    column_stats->rows = rows;
    return column_stats;
}

std::shared_ptr<ColumnStatistics> ColumnStatistics::deserialize(ReadBuffer & buf, const DataTypePtr & data_type)
{
    UInt16 version_raw{};
    readBinaryLittleEndian(version_raw, buf);
    if constexpr (std::endian::native == std::endian::big)
    {
        /// Old s390x files contain native-order counters and aggregate states. The statistics are
        /// optional, so ignore them like statistics for a stale column type until rematerialized.
        const auto old_version = static_cast<StatisticsFileVersion>(std::byteswap(version_raw));
        if (old_version >= StatisticsFileVersion::V1 && old_version <= StatisticsFileVersion::V5)
        {
            LOG_TRACE(getLogger("ColumnStatistics"), "Skipping legacy big-endian statistics until rematerialized");
            return nullptr;
        }
    }
    auto version = static_cast<StatisticsFileVersion>(version_raw);

    if (version != StatisticsFileVersion::V1 && version != StatisticsFileVersion::V2
        && version != StatisticsFileVersion::V3 && version != StatisticsFileVersion::V4
        && version != StatisticsFileVersion::V5)
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "Tried to read statistics file with unsupported format version {}. "
            "Please run `ALTER TABLE [db.]table MATERIALIZE STATISTICS ALL` to regenerate the statistics.",
            version_raw);

    UInt64 stat_types_mask = 0;
    readBinaryLittleEndian(stat_types_mask, buf);

    const auto & factory = MergeTreeStatisticsFactory::instance();
    ColumnStatisticsDescription stats_desc;
    stats_desc.data_type = data_type;

    /// V4 / V5 layout: stored_type_name, then per-stat size prefix. Return nullptr if the stored
    /// column type differs from the current type — statistics built on a different type are
    /// stale (e.g. a MODIFY COLUMN mutation is in progress) and must not be used.
    /// V3 is the same layout without `stored_type_name`, so it has no such guard, exactly like
    /// V1 / V2.
    ///
    /// V3 layout: same layout as V4 but without the `stored_type_name` field, and the only
    /// conflict is bit 4 of `stat_types_mask`, which meant the reverted `NullCount` in V3
    /// and means `Basic` in V4 — the deserializer skips it.
    if (version == StatisticsFileVersion::V3 || version == StatisticsFileVersion::V4 || version == StatisticsFileVersion::V5)
    {
        if (version != StatisticsFileVersion::V3)
        {
            String stored_type_name;
            readStringBinary(stored_type_name, buf);
            if (stored_type_name != data_type->getName())
            {
                LOG_TRACE(
                    getLogger("ColumnStatistics"),
                    "Skipping statistics: stored type {} does not match current column type {}. "
                    "Statistics will be ignored until rematerialized after the MODIFY COLUMN mutation completes.",
                    stored_type_name,
                    data_type->getName());
                return nullptr;
            }
        }

        UInt64 rows_value = 0;
        readBinaryLittleEndian(rows_value, buf);

        auto result = std::make_shared<ColumnStatistics>(stats_desc);
        result->rows = rows_value;

        for (size_t i = 0; i < static_cast<size_t>(StatisticsType::Max); ++i)
        {
            if (!(stat_types_mask & (1ULL << i)))
                continue;

            UInt64 stat_size = 0;
            readBinaryLittleEndian(stat_size, buf);

            auto type = static_cast<StatisticsType>(i);

            if (version == StatisticsFileVersion::V3 && type == StatisticsType::Basic)
            {
                /// In V3, this was the NullCount statistics -> ignore
                buf.ignore(stat_size);
                continue;
            }

            if (auto stat_ptr = factory.tryCreateSingle(type, data_type))
            {
                /// Track bytes consumed so we can detect a per-stat parser drift and either pad the
                /// remainder or refuse to continue on overrun (which would corrupt the next stat).
                const auto count_before = buf.count();
                stat_ptr->deserialize(buf, version);
                const auto consumed = static_cast<UInt64>(buf.count() - count_before);
                if (consumed < stat_size)
                    buf.ignore(stat_size - consumed);
                else if (consumed > stat_size)
                    throw Exception(
                        ErrorCodes::ILLEGAL_STATISTICS,
                        "Statistics deserialization for type {} consumed {} bytes but stat_size was {}. "
                        "The statistics file may be corrupted.",
                        statisticsTypeToString(type),
                        consumed,
                        stat_size);

                auto ast = make_intrusive<ASTIdentifier>(statisticsTypeToString(type));
                result->stats_desc.types_to_desc.emplace(type, SingleStatisticsDescription(type, ast, false));
                result->stats[type] = std::move(stat_ptr);
            }
            else
            {
                /// Unknown / unsupported statistics type for this column type. Skip it.
                buf.ignore(stat_size);
            }
        }

        dropUnusableStatistics(result->stats, result->stats_desc);
        return result;
    }

    /// V1 / V2 legacy path: no per-stat size prefix. All listed types must be known.
    std::vector<StatisticsType> stat_types;
    for (size_t i = 0; i < static_cast<UInt8>(StatisticsType::Max); ++i)
    {
        if (stat_types_mask & (1ULL << i))
            stat_types.push_back(static_cast<StatisticsType>(i));
    }
    stats_desc.types_to_desc = factory.get(stat_types, data_type);

    auto result = factory.get(stats_desc);
    readBinaryLittleEndian(result->rows, buf);

    for (const auto & [_, desc] : result->stats)
        desc->deserialize(buf, version);

    dropUnusableStatistics(result->stats, result->stats_desc);
    return result;
}

size_t ColumnStatistics::allocatedBytes() const
{
    /// A node of `std::map` holds the value and three pointers and a color.
    static constexpr size_t map_node_overhead = 4 * sizeof(void *);

    size_t res = sizeof(*this);
    for (const auto & [type, desc] : stats_desc.types_to_desc)
        res += sizeof(ColumnStatisticsDescription::StatisticsTypeDescMap::value_type) + map_node_overhead + desc.allocatedBytes();
    for (const auto & [type, single_stats] : stats)
        res += sizeof(StatsMap::value_type) + map_node_overhead + single_stats->allocatedBytes() + single_stats->descriptionAllocatedBytes();
    return res;
}

String ColumnStatistics::getNameForLogs() const
{
    String ret;
    for (const auto & [type, single_stats] : stats)
    {
        ret += single_stats->getNameForLogs();
        ret += " | ";
    }
    ret += "rows: " + std::to_string(rows);
    return ret;
}

ColumnsStatistics::ColumnsStatistics(const ColumnsDescription & columns, const NameSet & exclude_columns)
{
    const auto & factory = MergeTreeStatisticsFactory::instance();

    for (const auto & column : columns)
    {
        if (!column.statistics.empty() && !exclude_columns.contains(column.name))
            emplace(column.name, factory.get(column));
    }
}

ColumnsStatistics ColumnsStatistics::cloneEmpty() const
{
    ColumnsStatistics result;
    for (const auto & [column_name, stat] : *this)
        result.emplace(column_name, stat->cloneEmpty());
    return result;
}

namespace
{

/// A collector is built once from the declared column type, so a block column of a different type
/// mis-casts inside the aggregate function. Do not silently adapt the column here: a mismatch means
/// the mutation pipeline or metadata produced a column disagreeing with the statistics' metadata,
/// which is a bug to surface with diagnostics, not to hide.
void checkColumnTypeMatchesStatistics(const String & column_name, const ColumnStatisticsPtr & stat, const DataTypePtr & column_type)
{
    auto stats_data_type = stat->getDataType();
    if (!column_type->equals(*stats_data_type))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Type mismatch when building statistics for column '{}': statistics expect type {} but block has type {}",
            column_name,
            stats_data_type->getName(),
            column_type->getName());
}

}

void ColumnsStatistics::build(const Block & block)
{
    for (const auto & [column_name, stat] : *this)
    {
        const auto & col = block.getByName(column_name);
        checkColumnTypeMatchesStatistics(column_name, stat, col.type);
        stat->build(col.column);
    }
}

void ColumnsStatistics::buildIfExists(const Block & block)
{
    for (const auto & [column_name, stat] : *this)
    {
        if (!block.has(column_name))
            continue;
        const auto & col = block.getByName(column_name);
        checkColumnTypeMatchesStatistics(column_name, stat, col.type);
        stat->build(col.column);
    }
}

void ColumnsStatistics::merge(const ColumnsStatistics & other)
{
    for (const auto & [column_name, stat] : other)
    {
        auto it = find(column_name);
        if (it == end())
            emplace(column_name, stat);
        else
            it->second->merge(stat);
    }
}

Estimates ColumnsStatistics::getEstimates() const
{
    Estimates estimates;
    for (const auto & [column_name, stat] : *this)
        estimates.emplace(column_name, stat->getEstimate());
    return estimates;
}

void MergeTreeStatisticsFactory::registerCreator(StatisticsType stats_type, Creator creator)
{
    if (!creators.emplace(stats_type, std::move(creator)).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeTreeStatisticsFactory: the statistics creator type {} is not unique", stats_type);
}

void MergeTreeStatisticsFactory::registerValidator(StatisticsType stats_type, Validator validator)
{
    if (!validators.emplace(stats_type, std::move(validator)).second)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "MergeTreeStatisticsFactory: the statistics validator type {} is not unique", stats_type);
}

MergeTreeStatisticsFactory::MergeTreeStatisticsFactory()
{
    registerValidator(StatisticsType::MinMax, minMaxStatisticsValidator);
    registerCreator(StatisticsType::MinMax, minMaxStatisticsCreator);

    registerValidator(StatisticsType::Basic, basicStatisticsValidator);
    registerCreator(StatisticsType::Basic, basicStatisticsCreator);

    registerValidator(StatisticsType::TDigest, tdigestStatisticsValidator);
    registerCreator(StatisticsType::TDigest, tdigestStatisticsCreator);

    registerValidator(StatisticsType::Uniq, uniqStatisticsValidator);
    registerCreator(StatisticsType::Uniq, uniqStatisticsCreator);

    registerValidator(StatisticsType::UniqV2, uniqV2StatisticsValidator);
    registerCreator(StatisticsType::UniqV2, uniqV2StatisticsCreator);

#if USE_DATASKETCHES
    registerValidator(StatisticsType::CountMinSketch, countMinSketchStatisticsValidator);
    registerCreator(StatisticsType::CountMinSketch, countMinSketchStatisticsCreator);
#endif
}

MergeTreeStatisticsFactory & MergeTreeStatisticsFactory::instance()
{
    static MergeTreeStatisticsFactory instance = []
    {
        /// Lives as long as the process, not the query that first needs it.
        ServerOwnedMemoryScope not_charged_to_the_query;
        return MergeTreeStatisticsFactory();
    }();
    return instance;
}

void MergeTreeStatisticsFactory::validate(
    const ColumnStatisticsDescription & stats, const DataTypePtr & data_type, bool allow_deprecated_minmax) const
{
    for (const auto & [type, desc] : stats.types_to_desc)
    {
        if (type == StatisticsType::MinMax && !desc.is_implicit && !allow_deprecated_minmax)
            LOG_WARNING(
                getLogger("MergeTreeStatisticsFactory"),
                "Statistics type 'minmax' is deprecated. Use 'basic' instead, which is a superset of 'minmax'.");

        auto it = validators.find(type);
        if (it == validators.end())
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Unknown statistic type '{}'", type);

        if (!it->second(desc, data_type))
            throw Exception(
                ErrorCodes::ILLEGAL_STATISTICS, "Statistics of type '{}' does not support data type type {}", type, data_type->getName());
    }
}

ColumnStatisticsDescription
MergeTreeStatisticsFactory::cloneWithSupportedStatistics(const ColumnStatisticsDescription & stats, const DataTypePtr & data_type) const
{
    ColumnStatisticsDescription result;
    result.data_type = data_type;

    for (const auto & entry : stats.types_to_desc)
    {
        auto it = validators.find(entry.first);
        if (it == validators.end())
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Unknown statistic type '{}'", entry.first);

        if (it->second(entry.second, data_type))
            result.types_to_desc.insert(entry);
    }

    return result;
}

ColumnStatisticsPtr MergeTreeStatisticsFactory::get(const ColumnDescription & column_desc) const
{
    return get(column_desc.statistics);
}

ColumnStatisticsPtr MergeTreeStatisticsFactory::get(const ColumnStatisticsDescription & stats_desc) const
{
    auto column_stat = std::make_shared<ColumnStatistics>(stats_desc);

    for (const auto & [type, desc] : stats_desc.types_to_desc)
    {
        auto it = creators.find(type);
        if (it == creators.end())
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "Unknown statistic type '{}'. Available types: 'basic', 'countmin', 'minmax', 'tdigest', 'uniq' and 'uniq_v2'",
                type);

        auto stat_ptr = (it->second)(desc, stats_desc.data_type);
        column_stat->stats[type] = stat_ptr;
    }

    return column_stat;
}

ColumnStatisticsDescription::StatisticsTypeDescMap
MergeTreeStatisticsFactory::get(const std::vector<StatisticsType> & stat_types, const DataTypePtr & data_type) const
{
    ColumnStatisticsDescription::StatisticsTypeDescMap result;
    for (const auto & type : stat_types)
    {
        auto it = validators.find(type);
        if (it == validators.end())
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "Unknown statistic type '{}'. Available types: 'basic', 'countmin', 'minmax', 'tdigest', 'uniq' and 'uniq_v2'",
                type);

        auto ast = make_intrusive<ASTIdentifier>(statisticsTypeToString(type));
        SingleStatisticsDescription desc(type, ast, false);

        if (!it->second(desc, data_type))
            throw Exception(
                ErrorCodes::ILLEGAL_STATISTICS, "Statistics of type '{}' does not support data type {}", type, data_type->getName());

        result.emplace(type, desc);
    }
    return result;
}

StatisticsPtr MergeTreeStatisticsFactory::tryCreateSingle(StatisticsType type, const DataTypePtr & data_type) const
{
    auto vit = validators.find(type);
    if (vit == validators.end())
        return nullptr;

    auto ast = make_intrusive<ASTIdentifier>(statisticsTypeToString(type));
    SingleStatisticsDescription desc(type, ast, false);

    if (!vit->second(desc, data_type))
        return nullptr;

    auto cit = creators.find(type);
    if (cit == creators.end())
        return nullptr;

    return cit->second(desc, data_type);
}

static ColumnStatisticsDescription::StatisticsTypeDescMap parseColumnStatisticsFromString(const String & str)
{
    ParserStatisticsType stat_type_parser;
    auto stats_ast = parseQuery(stat_type_parser, "(" + str + ")", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    ColumnStatisticsDescription::StatisticsTypeDescMap result;

    for (const auto & arg : stats_ast->as<ASTFunction &>().arguments->children)
    {
        const auto * arg_func = arg->as<ASTFunction>();
        if (!arg_func)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a function for statistic type, got: {}", arg->formatForLogging());

        auto stat_type = stringToStatisticsType(arg_func->name);
        result.emplace(stat_type, SingleStatisticsDescription(stat_type, arg, true));
    }

    return result;
}

void removeImplicitStatistics(ColumnsDescription & columns)
{
    for (const auto & column : columns)
    {
        auto default_kind = column.default_desc.kind;
        if (default_kind == ColumnDefaultKind::Alias || default_kind == ColumnDefaultKind::Ephemeral)
            continue;

        columns.modify(
            column.name,
            [&](ColumnDescription & column_desc)
            {
                auto & stats = column_desc.statistics.types_to_desc;
                for (auto it = stats.begin(); it != stats.end();)
                {
                    if (it->second.is_implicit)
                        it = stats.erase(it);
                    else
                        ++it;
                }
            });
    }
}


void addImplicitStatistics(ColumnsDescription & columns, const String & statistics_types_str)
{
    if (statistics_types_str.empty())
        return;

    auto stats_ast_map = parseColumnStatisticsFromString(statistics_types_str);
    const auto & factory = MergeTreeStatisticsFactory::instance();

    for (const auto & column : columns)
    {
        auto default_kind = column.default_desc.kind;
        if (default_kind == ColumnDefaultKind::Alias || default_kind == ColumnDefaultKind::Ephemeral)
            continue;

        ColumnStatisticsDescription stats_desc;
        stats_desc.data_type = column.type;
        stats_desc.types_to_desc = stats_ast_map;
        stats_desc = factory.cloneWithSupportedStatistics(stats_desc, column.type);

        if (!stats_desc.empty())
        {
            columns.modify(
                column.name,
                [&](ColumnDescription & column_desc)
                { column_desc.statistics.merge(stats_desc, column.name, column.type, /*if_not_exists=*/true); });
        }
    }
}

bool canStatisticsTrackMinMax(const DataTypePtr & data_type)
{
    return removeLowCardinalityAndNullable(removeNullable(data_type))->isValueRepresentedByNumber();
}

bool canStatisticsTrackSum(const DataTypePtr & data_type)
{
    /// `Nullable` is summed over the non-NULL values; `LowCardinality` is not supported.
    /// The 512-bit types are left out: the state of their sum does not fit in `StatisticsBasicSumStateSize`,
    /// and making it larger would grow the statistics of every other column.
    WhichDataType which(removeNullable(data_type));
    return which.isIntegerOrDecimal() && !which.isInt512() && !which.isUInt512() && !which.isDecimal512();
}

}
