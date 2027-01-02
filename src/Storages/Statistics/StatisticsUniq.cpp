#include <Storages/Statistics/StatisticsUniq.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnSparse.h>
#include <IO/NullWriteBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

StatisticsUniq::StatisticsUniq(const SingleStatisticsDescription & description, const DataTypePtr & data_type)
    : IStatistics(description)
{
    AggregateFunctionProperties properties;
    collector = AggregateFunctionFactory::instance().get("uniq", NullsAction::IGNORE_NULLS, {data_type}, Array(), properties);
    if (collector->allocatesMemoryInArena())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Aggregate function {} for {} statistics allocates memory in arena",
            collector->getName(), "uniq");

    state.reset(collector->sizeOfData(), collector->alignOfData());
    data = state.data();
    collector->create(data);
}

StatisticsUniq::~StatisticsUniq()
{
    collector->destroy(data);
}

void StatisticsUniq::build(const ColumnPtr & column)
{
    const IColumn * raw_column_ptr = nullptr;
    ColumnPtr used_dictionary;

    /// For sparse columns an extra default value may be added. That is ok since the uniq count is an estimation.
    if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(column.get()))
    {
        raw_column_ptr = &column_sparse->getValuesColumn();
    }
    else if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(column.get()))
    {
        /// The dictionary may be shared or keep keys that no row uses anymore, so take only the used ones.
        used_dictionary = column_low_cardinality->getMinimalDictionary(0, column_low_cardinality->size());
        raw_column_ptr = used_dictionary.get();
    }
    else
    {
        raw_column_ptr = column.get();
    }

    collector->addBatchSinglePlace(0, raw_column_ptr->size(), data, &raw_column_ptr, nullptr);
}

void StatisticsUniq::merge(const StatisticsPtr & other_stats)
{
    const StatisticsUniq * other = typeid_cast<const StatisticsUniq *>(other_stats.get());
    collector->merge(data, other->data, nullptr);
}

size_t StatisticsUniq::allocatedBytes() const
{
    /// The aggregate function state keeps its hash table or HyperLogLog counters on the heap,
    /// and there is no interface to get their size. A hash table is kept between a quarter and a half full, so its
    /// buffer is up to four times larger than the serialized elements; the HyperLogLog counters take about as much
    /// memory as their serialized form. Take the upper bound, so the cache does not grow over its limit.
    NullWriteBuffer serialized;
    collector->serialize(data, serialized);
    serialized.finalize();
    return sizeof(*this) + collector->sizeOfData() + 4 * serialized.count();
}

bool StatisticsUniq::isCompatibleWith(const IStatistics & other) const
{
    const auto * other_uniq = typeid_cast<const StatisticsUniq *>(&other);
    if (!other_uniq)
        return false;
    return StatisticsUtils::isSame(*collector, *other_uniq->collector);
}

void StatisticsUniq::serialize(WriteBuffer & buf, StatisticsFileVersion /*version*/)
{
    if (collector->getNestedFunction())
        writeBinary(true, buf);
    else
        writeBinary(false, buf);
    collector->serialize(data, buf);
}

void StatisticsUniq::deserialize(ReadBuffer & buf, StatisticsFileVersion /*version*/)
{
    bool is_null = false;
    readBinary(is_null, buf);
    auto nested_func = collector->getNestedFunction();
    /// when serialize is nullable, but we removed the nullable
    if (is_null && !nested_func)
    {
        bool serialize_flag = false;
        readBinary(serialize_flag, buf);
        if (!serialize_flag)
            return;
    }

    /// when serialize is not nullable, but we changed it to nullable
    if (!is_null && nested_func)
    {
        nested_func->deserialize(data, buf);
        return;
    }

    collector->deserialize(data, buf);
}

UInt64 StatisticsUniq::estimateCardinality() const
{
    auto column = collector->getResultType()->createColumn();
    collector->insertResultInto(data, *column, nullptr);
    return column->getUInt(0);
}

bool uniqStatisticsValidator(const SingleStatisticsDescription & /*description*/, const DataTypePtr & data_type)
{
    DataTypePtr inner_data_type = removeNullable(data_type);
    inner_data_type = removeLowCardinalityAndNullable(inner_data_type);
    return inner_data_type->isValueRepresentedByNumber() || isStringOrFixedString(inner_data_type) || isUUID(inner_data_type);
}

StatisticsPtr uniqStatisticsCreator(const SingleStatisticsDescription & description, const DataTypePtr & data_type)
{
    return std::make_shared<StatisticsUniq>(description, data_type);
}

}
