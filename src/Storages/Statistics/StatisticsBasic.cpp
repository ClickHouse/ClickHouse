#include <Storages/Statistics/StatisticsBasic.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/convertFieldToType.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/FieldVisitorWriteBinary.h>
#include <Common/assert_cast.h>
#include <Common/FieldVisitorToString.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <cmath>
#include <mutex>
#include <unordered_map>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_STATISTICS;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Enough for the `sum` state of every type of `canStatisticsTrackSum`: the sum of `Int256` or `Decimal256`.
constexpr size_t StatisticsBasicSumStateSize = 32;
constexpr size_t StatisticsBasicSumStateAlignment = 16;

/// Serialized feature bits inside a `basic` statistics blob. Stored as a UInt8 right after
/// `row_count` so new sub-statistics can be added without bumping the global file version: a
/// reader that doesn't know about a bit simply skips the block (size is implied by the bits).
enum BasicFeatureMask : UInt8
{
    NumericMinMax = 1u << 0,
    StringLengthSum = 1u << 1,
    DefaultCount = 1u << 2,
    ExactSum = 1u << 3,
};

/// `IColumn::isDefaultAt` compares the bits of a float, so it does not count `-0`, which still equals `0`.
bool containsFloat(const DataTypePtr & type)
{
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
        return std::ranges::any_of(
            tuple->getElements(), [](const DataTypePtr & element) { return containsFloat(removeLowCardinalityAndNullable(element)); });
    return isFloat(type);
}

std::optional<NullMapView> tryGetNullMap(const IColumn & column)
{
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
        return nullable->tryGetNullMapData();
    return std::nullopt;
}

/// Sum byte lengths of *non-NULL* values in `column`. `Const`, `Sparse` and `LowCardinality` columns are not
/// expanded: a block may repeat large values many times.
UInt64 sumNonNullStringBytes(const ColumnPtr & column)
{
    if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
        return sumNonNullStringBytes(column_const->getDataColumnPtr()) * column_const->size();

    if (const auto * sparse = typeid_cast<const ColumnSparse *>(column.get()))
    {
        /// The values start with the default, which stands for every default row.
        const auto & sparse_values = sparse->getValuesPtr();
        const UInt64 default_bytes = sumNonNullStringBytes(sparse_values->cut(0, 1));
        return sumNonNullStringBytes(sparse_values) - default_bytes + default_bytes * sparse->getNumberOfDefaultRows();
    }

    if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(column.get()))
    {
        /// NULL rows of `LowCardinality(Nullable(...))` point to the NULL position of the dictionary.
        const auto & dictionary = low_cardinality->getDictionary();
        const auto & dictionary_values = *dictionary.getNestedNotNullableColumn();
        const std::optional<size_t> null_index
            = dictionary.nestedColumnIsNullable() ? std::optional<size_t>(dictionary.getNullValueIndex()) : std::nullopt;
        UInt64 bytes = 0;
        for (size_t i = 0; i < low_cardinality->size(); ++i)
        {
            const size_t index = low_cardinality->getIndexAt(i);
            if (index != null_index)
                bytes += dictionary_values.byteSizeAt(index);
        }
        return bytes;
    }

    std::optional<NullMapView> null_map = tryGetNullMap(*column);

    ColumnPtr values = column;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(values.get()))
        values = nullable->getNestedColumnPtr();

    const size_t column_size = column->size();
    if (const auto * fs = typeid_cast<const ColumnFixedString *>(values.get()))
    {
        UInt64 non_null = column_size;
        if (null_map)
            non_null -= std::count(null_map->begin(), null_map->end(), 1);
        return fs->getN() * non_null;
    }
    if (const auto * s = typeid_cast<const ColumnString *>(values.get()))
    {
        if (!null_map)
            return s->byteSize();
        const auto & offsets = s->getOffsets();
        UInt64 bytes = 0;
        for (size_t i = 0; i < column_size; ++i)
            bytes += (offsets[i] - offsets[static_cast<ssize_t>(i) - 1] + sizeof(ColumnString::Offset)) * !(*null_map)[i];
        return bytes;
    }
    return 0;
}

/// The Field produced by `IColumn::insertDefault` for a column of `data_type`. It is the same for all
/// columns of a type, and the statistics of all columns of a data part are loaded at once, so it is
/// computed once per type. The cache outlives the tables, so the bytes it retains are bounded: types with a
/// long name (e.g. an `Enum` with many labels) or a large default (e.g. of a wide `FixedString`) are not cached,
/// and the cache is cleared when it has too many types.
Field getColumnDefaultField(const DataTypePtr & data_type)
{
    static constexpr size_t max_cached_types = 10000;
    static constexpr size_t max_cached_type_name_bytes = 256;
    static constexpr size_t max_cached_default_bytes = 256;

    static std::mutex mutex;
    static std::unordered_map<String, Field> default_fields;

    auto compute_default = [&]
    {
        auto default_col = data_type->createColumn();
        default_col->insertDefault();
        return std::pair{(*default_col)[0], default_col->byteSize()};
    };

    String type_name = data_type->getName();
    if (type_name.size() > max_cached_type_name_bytes)
        return compute_default().first;

    {
        std::lock_guard lock(mutex);
        if (auto it = default_fields.find(type_name); it != default_fields.end())
            return it->second;
    }

    auto [default_field, default_bytes] = compute_default();
    if (default_bytes > max_cached_default_bytes)
        return default_field;

    std::lock_guard lock(mutex);
    if (default_fields.size() >= max_cached_types)
        default_fields.clear();
    default_fields.emplace(std::move(type_name), default_field);
    return default_field;
}

/// The `sum` aggregate function over a column type, shared by all statistics of that type: the statistics of every part
/// are kept in memory, and a function object per statistics object would cost more than the state.
struct SumFunction
{
    AggregateFunctionPtr function;
    /// The `sum` state is a single number, so it serializes to the same number of bytes every time.
    UInt64 serialized_size = 0;
};

const SumFunction & getSumFunction(const DataTypePtr & data_type)
{
    static std::mutex mutex;
    static std::unordered_map<String, SumFunction> functions;

    const String type_name = data_type->getName();
    std::lock_guard lock(mutex);
    auto [it, inserted] = functions.try_emplace(type_name);
    if (!inserted)
        return it->second;

    try
    {
        AggregateFunctionProperties properties;
        auto function = AggregateFunctionFactory::instance().get("sum", NullsAction::EMPTY, {data_type}, {}, properties);
        if (function->allocatesMemoryInArena() || function->sizeOfData() > StatisticsBasicSumStateSize
            || function->alignOfData() > StatisticsBasicSumStateAlignment)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The state of `sum` over {} does not fit in Basic statistics", type_name);

        alignas(StatisticsBasicSumStateAlignment) char state[StatisticsBasicSumStateSize];
        function->create(state);
        WriteBufferFromOwnString buf;
        function->serialize(state, buf);
        function->destroy(state);

        it->second = {.function = std::move(function), .serialized_size = buf.count()};
    }
    catch (...)
    {
        functions.erase(it);
        throw;
    }
    return it->second;
}

}

struct StatisticsBasic::Sum
{
    explicit Sum(const SumFunction & function_) : function(function_) { function.function->create(state); }
    ~Sum() { function.function->destroy(state); }

    Sum(const Sum &) = delete;
    Sum & operator=(const Sum &) = delete;

    const SumFunction & function;
    alignas(StatisticsBasicSumStateAlignment) char state[StatisticsBasicSumStateSize]{};
};

StatisticsBasic::StatisticsBasic(const SingleStatisticsDescription & description, const DataTypePtr & data_type_)
    : IStatistics(description)
    , data_type(removeLowCardinalityAndNullable(removeNullable(data_type_)))
{
    tracks_numeric = canStatisticsTrackMinMax(data_type);
    tracks_string = isStringOrFixedString(data_type);

    /// Compute the column-level default once so `estimateEqual` can compare against the same
    /// value that `build` counts via `IColumn::isDefaultAt`.
    column_default_field = getColumnDefaultField(data_type);

    is_nullable = isNullableOrLowCardinalityNullable(data_type_) || column_default_field.isNull();

    if (canStatisticsTrackSum(data_type_))
        sum = std::make_unique<Sum>(getSumFunction(data_type));
}

StatisticsBasic::~StatisticsBasic() = default;

void StatisticsBasic::build(const ColumnPtr & column)
{
    const size_t column_size = column->size();

    const UInt64 defaults_in_block = column->getNumberOfDefaultRows();
    default_count += defaults_in_block;
    has_default_count = true;

    /// NULL rows in this block; used only to detect all-NULL blocks for the min/max guard below.
    const UInt64 nulls_in_block = is_nullable ? defaults_in_block : 0;

    if (tracks_numeric && nulls_in_block < column_size)
    {
        Field min_field;
        Field max_field;
        column->getExtremes(min_field, max_field, 0, column_size);

        StatisticsUtils::updateMin(min, min_field);
        StatisticsUtils::updateMax(max, max_field);
    }

    if (tracks_string)
        string_total_bytes += sumNonNullStringBytes(column);

    if (sum)
    {
        /// The function sums the type without `Nullable`, so a `Nullable` column is fed as its nested column and
        /// null map. A `Sparse` column of a `Nullable` type has NULL as its default, so only its values after the
        /// default at index 0 are summed, and none of them is NULL.
        auto values = column->convertToFullColumnIfConst();
        const IColumn * values_ptr = values.get();
        const auto * sparse = typeid_cast<const ColumnSparse *>(values_ptr);
        if (is_nullable && sparse)
        {
            const auto & nullable_values = assert_cast<const ColumnNullable &>(sparse->getValuesColumn());
            const IColumn * nested_ptr = &nullable_values.getNestedColumn();
            sum->function.function->addBatchSinglePlace(1, nullable_values.size(), sum->state, &nested_ptr, nullptr);
        }
        else if (const auto * nullable = typeid_cast<const ColumnNullable *>(values_ptr))
        {
            const IColumn * nested_ptr = &nullable->getNestedColumn();
            if (auto null_map = nullable->tryGetNullMapData())
                sum->function.function->addBatchSinglePlaceNotNull(0, column_size, sum->state, &nested_ptr, null_map->data(), nullptr);
            else
                sum->function.function->addBatchSinglePlace(0, column_size, sum->state, &nested_ptr, nullptr);
        }
        else if (sparse)
            sum->function.function->addBatchSparseSinglePlace(0, column_size, sum->state, &values_ptr, nullptr);
        else
            sum->function.function->addBatchSinglePlace(0, column_size, sum->state, &values_ptr, nullptr);
    }

    row_count += column_size;
}

void StatisticsBasic::merge(const StatisticsPtr & other_stats)
{
    const auto * other = typeid_cast<const StatisticsBasic *>(other_stats.get());
    if (!other)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot merge Basic statistics with a different type");

    if (tracks_numeric)
    {
        StatisticsUtils::updateMin(min, other->min);
        StatisticsUtils::updateMax(max, other->max);
        /// The merged bounds miss whatever the bounds of either side miss.
        min_max_covers_all_values = min_max_covers_all_values && other->min_max_covers_all_values;
    }
    if (tracks_string)
        string_total_bytes += other->string_total_bytes;

    if (has_default_count)
    {
        default_count += other->default_count;
    }
    /// The merged NULL count misses whatever the NULL count of either side misses.
    null_count_covers_all_rows = null_count_covers_all_rows && other->null_count_covers_all_rows;

    if (sum && other->sum)
        sum->function.function->merge(sum->state, other->sum->state, nullptr);
    else
        sum.reset();

    row_count += other->row_count;
}

void StatisticsBasic::build(UInt64 rows, const Field & min_value, const Field & max_value, std::optional<UInt64> null_count)
{
    row_count = rows;
    if (tracks_numeric)
    {
        min = min_value;
        max = max_value;
        /// Unlike a bound built from a column, a NULL bound of a summary is unknown: it misses the values of the rows
        /// unless all of them are NULL. A column whose default is not NULL has a value in every row.
        min_max_covers_all_values = (!min.isNull() && !max.isNull()) || (is_nullable && null_count && *null_count >= rows);
    }
    /// A summary has no byte lengths.
    tracks_string = false;
    /// For any other type the default count would count zeros, which a summary does not give. A summary without a NULL
    /// count keeps the structure of one, so that it merges with the summaries that have it, but counts none of its NULLs.
    has_default_count = is_nullable;
    default_count = is_nullable ? null_count.value_or(0) : 0;
    null_count_covers_all_rows = !is_nullable || null_count.has_value();
    /// Nor the sum.
    sum.reset();
}

void StatisticsBasic::serialize(WriteBuffer & buf, StatisticsFileVersion version)
{
    /// Bounds and NULL counts read back would be taken to cover every row.
    if (!min_max_covers_all_values)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot serialize Basic statistics whose min/max miss some values");
    if (!null_count_covers_all_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot serialize Basic statistics whose NULL count misses some rows");

    writeBinaryLittleEndian(row_count, buf);

    UInt8 mask = 0;
    if (tracks_numeric)
        mask |= BasicFeatureMask::NumericMinMax;
    if (tracks_string)
        mask |= BasicFeatureMask::StringLengthSum;
    if (has_default_count)
        mask |= BasicFeatureMask::DefaultCount;
    if (sum)
        mask |= BasicFeatureMask::ExactSum;
    writeBinaryLittleEndian(mask, buf);

    if (tracks_numeric)
    {
        if (version >= StatisticsFileVersion::V5)
        {
            StatisticsUtils::serializeBounds(min, max, *data_type, buf);
        }
        else
        {
            writeFieldBinary(min, buf);
            writeFieldBinary(max, buf);
        }
    }
    if (tracks_string)
        writeBinaryLittleEndian(string_total_bytes, buf);
    if (has_default_count)
        writeBinaryLittleEndian(default_count, buf);
    if (sum)
        sum->function.function->serialize(sum->state, buf);
}

std::optional<UInt64> StatisticsBasic::getSerializedSize(StatisticsFileVersion version) const
{
    UInt64 size = sizeof(row_count) + sizeof(UInt8);
    if (tracks_numeric)
    {
        if (version >= StatisticsFileVersion::V5)
            size += StatisticsUtils::getSerializedBoundsSize(min, max, *data_type);
        else
            size += getFieldBinarySize(min) + getFieldBinarySize(max);
    }
    if (tracks_string)
        size += sizeof(string_total_bytes);
    if (has_default_count)
        size += sizeof(default_count);
    if (sum)
        size += sum->function.serialized_size;
    return size;
}

void StatisticsBasic::deserialize(ReadBuffer & buf, StatisticsFileVersion version)
{
    readBinaryLittleEndian(row_count, buf);

    UInt8 mask = 0;
    readBinaryLittleEndian(mask, buf);

    if (mask & BasicFeatureMask::NumericMinMax)
    {
        if (version < StatisticsFileVersion::V5)
        {
            min = readFieldBinary(buf);
            max = readFieldBinary(buf);
            /// The bounds of the `Field` encoding have to be written again with the serialization of the column type.
            if (tracks_numeric && (!StatisticsUtils::isBoundOfType(min, *data_type) || !StatisticsUtils::isBoundOfType(max, *data_type)))
                is_unusable = true;
        }
        else if (tracks_numeric)
        {
            StatisticsUtils::deserializeBounds(min, max, *data_type, buf);
        }
        else
        {
            /// Only the types that track the bounds write them, and they are read with the type.
            throw Exception(
                ErrorCodes::ILLEGAL_STATISTICS,
                "Basic statistics of type {} have bounds. The statistics file may be corrupted. "
                "Please run `ALTER TABLE [db.]table MATERIALIZE STATISTICS ALL` to regenerate the statistics.",
                data_type->getName());
        }
    }

    if (mask & BasicFeatureMask::StringLengthSum)
    {
        readBinaryLittleEndian(string_total_bytes, buf);
    }

    has_default_count = (mask & BasicFeatureMask::DefaultCount) != 0;
    if (has_default_count)
        readBinaryLittleEndian(default_count, buf);

    /// The sum is the last field, so a type that does not track it may leave it unread.
    if (!(mask & BasicFeatureMask::ExactSum))
        sum.reset();
    else if (sum)
        sum->function.function->deserialize(sum->state, buf);
}

Field StatisticsBasic::getSum() const
{
    if (!sum)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Basic statistics have no sum");
    const auto & function = *sum->function.function;
    auto column = function.getResultType()->createColumn();
    function.insertResultInto(sum->state, *column, nullptr);
    return (*column)[0];
}

/// For repeated integer keys, a small part of the key space can hold a large share of the rows.
/// Fit a power distribution on [0, 1] to the measured mean. Its CDF is x^a and its mean is a/(a+1).
/// Mirror it for a concentration near the maximum. A mean at the midpoint gives linear interpolation.
template <typename T>
static Float64 estimateLessWithSkew(const StatisticsBasic & stats, UInt64 rows, Float64 linear)
{
    const T min = stats.getMin().safeGet<T>();
    const T max = stats.getMax().safeGet<T>();
    /// Keep linear interpolation for sparse domains and when the stored `sum` could have overflowed.
    T min_sum = 0;
    T max_sum = 0;
    if (static_cast<Int128>(max) - min + 1 >= rows
        || common::mulOverflow(min, rows, min_sum) || common::mulOverflow(max, rows, max_sum))
        return linear;

    const auto sum_field = stats.getSum();
    if (sum_field.getType() != stats.getMin().getType())
        return linear;

    const T sum = sum_field.safeGet<T>();
    const auto lower = static_cast<Float64>(static_cast<Int128>(sum) - min_sum);
    const auto upper = static_cast<Float64>(static_cast<Int128>(max_sum) - sum);
    if (lower <= 0 || upper <= 0 || lower == upper)
        return linear;

    const auto count = static_cast<Float64>(rows);
    if (lower < upper)
        return count * std::pow(linear / count, lower / upper);
    return -count * std::expm1(std::log1p(-linear / count) * (upper / lower));
}

std::optional<Float64> StatisticsBasic::estimateLess(const Field & val) const
{
    if (!tracks_numeric)
        return std::nullopt;
    if (row_count == 0 || min.isNull() || max.isNull())
        return std::nullopt;

    /// Total non-NULL rows known to the part: the linear-interpolation domain. Only subtract the
    /// default count when it counts NULLs (Nullable column); for a non-Nullable column the defaults
    /// are ordinary values that belong to the interpolation domain.
    const UInt64 non_null = (is_nullable && has_default_count && default_count <= row_count)
        ? (row_count - default_count)
        : row_count;
    if (non_null == 0)
        return 0.0;

    const auto linear = StatisticsUtils::interpolateLessLinear(val, min, max, non_null, data_type);
    if (hasSum() && min.getType() == max.getType() && linear && *linear > 0 && *linear < static_cast<Float64>(non_null))
    {
        if (min.getType() == Field::Types::UInt64)
            return estimateLessWithSkew<UInt64>(*this, non_null, *linear);
        if (min.getType() == Field::Types::Int64)
            return estimateLessWithSkew<Int64>(*this, non_null, *linear);
    }
    return linear;
}

std::optional<Float64> StatisticsBasic::estimateEqual(const Field & val) const
{
    /// Only a non-Nullable column exposes an exact equality-to-default count. For a Nullable column
    /// the default is NULL, whose selectivity is served by `IS NULL`, not by `col = <literal>`.
    if (is_nullable || !has_default_count)
        return std::nullopt;

    if (containsFloat(data_type))
        return std::nullopt;

    /// Coerce the literal to the column type (e.g. parse '0'); a value that does not convert cannot
    /// be the default. The try-variant returns NULL instead of throwing on an unconvertible field.
    Field converted = tryConvertFieldToType(val, *data_type);
    if (converted.isNull())
        return std::nullopt;

    /// `default_count` was built via `IColumn::isDefaultAt` (column-level zero). Compare the
    /// converted value against the same column-level default rather than `IDataType::getDefault()`,
    /// which can differ: `FixedString(N)` has column default N zero bytes vs. type default "",
    /// and `Enum` has column default raw 0 vs. type default the first enumerator name.
    if (converted != column_default_field)
        return std::nullopt;

    return static_cast<Float64>(default_count);
}

size_t StatisticsBasic::allocatedBytes() const
{
    size_t bytes = sizeof(*this) + fieldAllocatedBytes(min) + fieldAllocatedBytes(max) + fieldAllocatedBytes(column_default_field);
    if (sum)
        bytes += sizeof(Sum);
    return bytes;
}

String StatisticsBasic::getNameForLogs() const
{
    String result = "Basic: ";
    bool first = true;
    auto sep = [&](const char * label)
    {
        if (!first)
            result += ", ";
        result += label;
        result += '=';
        first = false;
    };

    if (tracks_numeric)
    {
        sep("minmax");
        result += "(" + applyVisitor(FieldVisitorToString(), min) + ", " + applyVisitor(FieldVisitorToString(), max) + ")";
    }
    if (tracks_string)
    {
        sep("string_length_avg");
        result += std::to_string(getStringLengthAvg());
    }
    if (has_default_count)
    {
        sep("default_count");
        result += std::to_string(default_count);
    }
    if (sum)
    {
        sep("sum");
        result += applyVisitor(FieldVisitorToString(), getSum());
    }
    if (first)
        result += "(empty)";
    return result;
}

Int64 StatisticsBasic::getStringLengthAvg() const
{
    /// Denominator = number of non-NULL rows we summed bytes over. When the column is Nullable the
    /// default count is the NULL count, so subtract it; otherwise every processed row contributed.
    const UInt64 non_null = (is_nullable && has_default_count && default_count <= row_count)
        ? (row_count - default_count)
        : row_count;
    if (non_null == 0)
        return 0;
    return static_cast<Int64>(string_total_bytes / non_null);
}

bool StatisticsBasic::isCompatibleWith(const IStatistics & other) const
{
    const auto * other_basic = typeid_cast<const StatisticsBasic *>(&other);
    if (!other_basic)
        return false;
    return tracks_numeric == other_basic->tracks_numeric
        && tracks_string == other_basic->tracks_string
        && has_default_count == other_basic->has_default_count;
}

void StatisticsBasic::copyStructureFrom(const IStatistics & other)
{
    const auto * other_basic = typeid_cast<const StatisticsBasic *>(&other);
    if (!other_basic)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot copy the structure of Basic statistics from a different type");
    /// The flags `isCompatibleWith` compares; a summary built without string lengths (see `build`) differs from its type.
    tracks_numeric = other_basic->tracks_numeric;
    tracks_string = other_basic->tracks_string;
    has_default_count = other_basic->has_default_count;
}

bool basicStatisticsValidator(const SingleStatisticsDescription & /*description*/, const DataTypePtr & /*data_type*/)
{
    /// `basic` supports any column type: a default-value count (`getNumberOfDefaultRows`) is defined
    /// for every column, and the numeric min/max and string-length sub-statistics are populated only
    /// for the applicable types. Numeric types additionally get min/max; String/FixedString get the
    /// average length; Nullable columns get a NULL count (the default of a Nullable type is NULL).
    return true;
}

StatisticsPtr basicStatisticsCreator(const SingleStatisticsDescription & description, const DataTypePtr & data_type)
{
    return std::make_shared<StatisticsBasic>(description, data_type);
}

}
