#include <Storages/Statistics/DynamicColumnStatistics.h>

#include <Columns/ColumnDynamic.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/Serializations/SerializationDynamicHelpers.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

DynamicColumnStatistics::DynamicColumnStatistics(const ColumnStatisticsDescription & stats_desc_, bool has_types_statistics_)
    : ColumnStatistics(stats_desc_)
    , has_types_statistics(has_types_statistics_)
{
}

void DynamicColumnStatistics::serializeBody(WriteBuffer & buf, StatisticsFileVersion version) const
{
    ColumnStatistics::serializeBody(buf, version);
    if (version < StatisticsFileVersion::V6)
        return;

    /// Statistics built for an older version have no types: an empty incomplete list says that.
    writeBinaryLittleEndian(static_cast<UInt8>(has_types_statistics && complete), buf);
    writeVarUInt(types_statistics.size(), buf);
    for (const auto & [type_name, type_stats] : types_statistics)
    {
        writeStringBinary(type_name, buf);
        writeVarUInt(type_stats->rows, buf);
        writeBinaryLittleEndian(type_stats->getStatTypesMask(), buf);
        type_stats->serializeStats(buf, version);
    }
}

bool DynamicColumnStatistics::deserializeBody(ReadBuffer & buf, StatisticsFileVersion version)
{
    if (!ColumnStatistics::deserializeBody(buf, version))
        return false;

    has_types_statistics = version >= StatisticsFileVersion::V6;
    if (!has_types_statistics)
        return true;

    UInt8 is_complete = 0;
    readBinaryLittleEndian(is_complete, buf);
    complete = is_complete != 0;

    UInt64 num_types = 0;
    readVarUInt(num_types, buf);
    for (UInt64 i = 0; i < num_types; ++i)
    {
        String type_name;
        readStringBinary(type_name, buf);
        ColumnStatisticsDescription type_desc;
        type_desc.data_type = DataTypeFactory::instance().tryGet(type_name);

        auto type_stats = std::make_shared<ColumnStatistics>(type_desc);
        readVarUInt(type_stats->rows, buf);
        UInt64 stat_types_mask = 0;
        readBinaryLittleEndian(stat_types_mask, buf);

        /// A type unknown to this version: its statistics are skipped, and its values are not counted.
        if (!type_desc.data_type)
        {
            for (size_t bit = 0; bit < 64; ++bit)
            {
                if (!(stat_types_mask & (1ULL << bit)))
                    continue;
                UInt64 stat_size = 0;
                readBinaryLittleEndian(stat_size, buf);
                buf.ignore(stat_size);
            }
            complete = false;
            continue;
        }

        type_stats->deserializeStats(buf, version, stat_types_mask);
        types_statistics.emplace(std::move(type_name), std::move(type_stats));
    }
    return true;
}

void DynamicColumnStatistics::build(const ColumnPtr & column)
{
    ColumnStatistics::build(column);
    if (!has_types_statistics)
        return;

    const auto full_column = column->convertToFullColumnIfConst();
    const auto flattened_column = flattenDynamicColumnWithoutIndexes(assert_cast<const ColumnDynamic &>(*full_column));
    for (size_t i = 0; i != flattened_column.types.size(); ++i)
    {
        const auto & values = flattened_column.columns[i];
        if (values->empty())
            continue;

        const auto & type = flattened_column.types[i];
        auto & type_stats = types_statistics[type->getName()];
        if (!type_stats)
            type_stats = createTypeStatistics(type);
        type_stats->build(values);
    }
}

ColumnStatisticsPtr DynamicColumnStatistics::createTypeStatistics(const DataTypePtr & type) const
{
    const auto & factory = MergeTreeStatisticsFactory::instance();
    return factory.get(factory.cloneWithSupportedStatistics(stats_desc, type, COMPATIBLE_STATISTICS_FILE_VERSION));
}

void DynamicColumnStatistics::merge(const ColumnStatisticsPtr & other)
{
    ColumnStatistics::merge(other);
    if (has_types_statistics)
        mergeTypesStatistics(typeid_cast<const DynamicColumnStatistics *>(other.get()));
}

void DynamicColumnStatistics::mergeTypesStatistics(const DynamicColumnStatistics * other)
{
    if (!other || !other->has_types_statistics)
    {
        complete = false;
        return;
    }

    complete = complete && other->complete;
    for (const auto & [type_name, other_type_stats] : other->types_statistics)
    {
        auto it = types_statistics.find(type_name);
        if (it == types_statistics.end())
        {
            /// A copy, because `other` may be shared through the statistics cache.
            auto type_stats = other_type_stats->cloneEmpty();
            type_stats->merge(other_type_stats);
            types_statistics.emplace(type_name, std::move(type_stats));
        }
        else if (it->second->structureEquals(*other_type_stats))
        {
            it->second->merge(other_type_stats);
        }
        else
        {
            types_statistics.erase(it);
            complete = false;
        }
    }
}

bool DynamicColumnStatistics::canMergeNestedStatistics(const ColumnStatistics & other) const
{
    if (!has_types_statistics)
        return true;

    const auto * other_dynamic = typeid_cast<const DynamicColumnStatistics *>(&other);
    if (!other_dynamic || !other_dynamic->has_types_statistics || !other_dynamic->complete)
        return false;

    for (const auto & [type_name, other_type_stats] : other_dynamic->types_statistics)
    {
        auto it = types_statistics.find(type_name);
        auto expected = it != types_statistics.end() ? it->second : createTypeStatistics(other_type_stats->getDataType());
        if (!expected->structureEquals(*other_type_stats) || (expected->hasSum() && !other_type_stats->hasSum()))
            return false;
    }
    return true;
}

ColumnStatisticsPtr DynamicColumnStatistics::cloneEmpty() const
{
    const auto version = has_types_statistics ? StatisticsFileVersion::V6 : COMPATIBLE_STATISTICS_FILE_VERSION;
    auto result = MergeTreeStatisticsFactory::instance().get(stats_desc, version);
    result->copyStructureFrom(*this);
    return result;
}

const ColumnStatistics * DynamicColumnStatistics::getSingleTypeStatistics() const
{
    if (!has_types_statistics || !complete || types_statistics.size() != 1)
        return nullptr;
    return types_statistics.begin()->second.get();
}

DataTypePtr DynamicColumnStatistics::getValuesType() const
{
    if (const auto * single_type_stats = getSingleTypeStatistics())
        return single_type_stats->getDataType();
    return getDataType();
}

std::vector<std::pair<String, ColumnStatisticsPtr>> DynamicColumnStatistics::getSubcolumnsStatistics() const
{
    std::vector<std::pair<String, ColumnStatisticsPtr>> result;
    if (!has_types_statistics || !complete)
        return result;

    for (const auto & [type_name, type_stats] : types_statistics)
    {
        if (canExtractedSubcolumnsBeInsideNullableOrLowCardinalityNullable(type_stats->getDataType()))
            result.emplace_back(type_name, std::make_shared<DynamicSubcolumnStatistics>(*type_stats, rows));
    }
    return result;
}

bool DynamicColumnStatistics::hasNullCount() const
{
    return ColumnStatistics::hasNullCount() || (has_types_statistics && complete);
}

UInt64 DynamicColumnStatistics::getNullCount() const
{
    if (ColumnStatistics::hasNullCount())
        return ColumnStatistics::getNullCount();
    if (!has_types_statistics || !complete)
        return 0;

    UInt64 values = 0;
    for (const auto & [_, type_stats] : types_statistics)
        values += type_stats->rows;
    return rows - std::min(rows, values);
}

std::optional<UInt64> DynamicColumnStatistics::getTypesCardinality() const
{
    if (!has_types_statistics || !complete)
        return std::nullopt;

    /// Values of different types are distinct: a value of `Dynamic` is compared with its type.
    UInt64 result = 0;
    for (const auto & [_, type_stats] : types_statistics)
    {
        if (!type_stats->hasCardinality())
            return std::nullopt;
        result += type_stats->estimateCardinality();
    }
    return result;
}

bool DynamicColumnStatistics::hasCardinality() const
{
    return ColumnStatistics::hasCardinality() || getTypesCardinality();
}

UInt64 DynamicColumnStatistics::estimateCardinality() const
{
    if (!ColumnStatistics::hasCardinality())
    {
        if (auto types_cardinality = getTypesCardinality())
            return *types_cardinality;
    }
    return ColumnStatistics::estimateCardinality();
}

std::optional<Float64> DynamicColumnStatistics::estimateLess(const Field & val) const
{
    if (const auto * single_type_stats = getSingleTypeStatistics())
        return single_type_stats->estimateLess(val);
    return ColumnStatistics::estimateLess(val);
}

std::optional<Float64> DynamicColumnStatistics::estimateEqual(const Field & val) const
{
    if (const auto * single_type_stats = getSingleTypeStatistics())
        return single_type_stats->estimateEqual(val);
    return ColumnStatistics::estimateEqual(val);
}

String DynamicColumnStatistics::getNameForLogs() const
{
    String ret = ColumnStatistics::getNameForLogs();
    for (const auto & [type_name, type_stats] : types_statistics)
        ret += " | " + type_name + ": (" + type_stats->getNameForLogs() + ")";
    if (!has_types_statistics || !complete)
        ret += " | types incomplete";
    return ret;
}

size_t DynamicColumnStatistics::allocatedBytes() const
{
    /// A node of `std::map` holds the value and three pointers and a color.
    static constexpr size_t map_node_overhead = 4 * sizeof(void *);

    size_t res = ColumnStatistics::allocatedBytes() - sizeof(ColumnStatistics) + sizeof(*this);
    for (const auto & [type_name, type_stats] : types_statistics)
        res += sizeof(decltype(types_statistics)::value_type) + map_node_overhead + type_name.capacity() + type_stats->allocatedBytes();
    return res;
}

DynamicSubcolumnStatistics::DynamicSubcolumnStatistics(const ColumnStatistics & values_statistics, UInt64 rows_)
    : ColumnStatistics(values_statistics.stats_desc)
    , subcolumn_type(makeNullableOrLowCardinalityNullableSafe(removeSimpleAggregateFunction(values_statistics.getDataType())))
    , values_rows(values_statistics.rows)
{
    stats = values_statistics.stats;
    rows = rows_;
}

void DynamicSubcolumnStatistics::throwNotSupported(std::string_view operation) const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Statistics of a subcolumn of type {} cannot be {}", subcolumn_type->getName(), operation);
}

void DynamicSubcolumnStatistics::serializeBody(WriteBuffer &, StatisticsFileVersion) const
{
    throwNotSupported("written");
}

bool DynamicSubcolumnStatistics::deserializeBody(ReadBuffer &, StatisticsFileVersion)
{
    throwNotSupported("read");
}

void DynamicSubcolumnStatistics::build(const ColumnPtr &)
{
    throwNotSupported("built");
}

void DynamicSubcolumnStatistics::merge(const ColumnStatisticsPtr &)
{
    throwNotSupported("merged");
}

ColumnStatisticsPtr DynamicSubcolumnStatistics::cloneEmpty() const
{
    throwNotSupported("cloned");
}

UInt64 DynamicSubcolumnStatistics::estimateCardinality() const
{
    if (hasCardinality())
        return ColumnStatistics::estimateCardinality();
    /// The NULLs are not values.
    return UInt64(static_cast<Float64>(values_rows) * ConditionSelectivityEstimator::default_cardinality_ratio);
}

Estimate DynamicSubcolumnStatistics::getEstimate() const
{
    auto estimate = ColumnStatistics::getEstimate();
    estimate.estimated_null_count = getNullCount();
    return estimate;
}

String DynamicSubcolumnStatistics::getNameForLogs() const
{
    return ColumnStatistics::getNameForLogs() + " | NULLs: " + std::to_string(getNullCount());
}

}
