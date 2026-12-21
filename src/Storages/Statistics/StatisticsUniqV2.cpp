#include <Storages/Statistics/StatisticsUniqV2.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <IO/NullWriteBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_STATISTICS;
}

/// Use uniqCombined64 with K=12: Small(16 exact) → HashSet(up to 256) → HLL(~3 KB).
/// The 64-bit hash avoids collisions for high-cardinality columns (32-bit hashes degrade above ~65K distinct values).
static constexpr UInt64 UNIQ_COMBINED_PRECISION = 12;

StatisticsUniqV2::StatisticsUniqV2(const SingleStatisticsDescription & description, const DataTypePtr & data_type)
    : IStatistics(description)
{
    arena = std::make_unique<Arena>();
    AggregateFunctionProperties properties;
    collector = AggregateFunctionFactory::instance().get(
        "uniqCombined64", NullsAction::IGNORE_NULLS, {data_type}, Array{UNIQ_COMBINED_PRECISION}, properties);
    data = arena->alignedAlloc(collector->sizeOfData(), collector->alignOfData());
    collector->create(data);
    if (isObject(data_type))
        json_type = data_type;
}

StatisticsUniqV2::~StatisticsUniqV2()
{
    collector->destroy(data);
}

void StatisticsUniqV2::build(const ColumnPtr & column)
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

    if (const auto * dynamic_column = typeid_cast<const ColumnDynamic *>(raw_column_ptr))
    {
        /// `Dynamic` is not `Nullable`, so the collector would count `NULL` as a value.
        auto is_not_null = ColumnUInt8::create(dynamic_column->size());
        for (size_t i = 0; i < dynamic_column->size(); ++i)
            is_not_null->getData()[i] = !dynamic_column->isNullAt(i);
        const IColumn * columns[] = {raw_column_ptr, is_not_null.get()};
        collector->addBatchSinglePlace(0, raw_column_ptr->size(), data, columns, nullptr, /*if_argument_pos=*/1);
    }
    else
        collector->addBatchSinglePlace(0, raw_column_ptr->size(), data, &raw_column_ptr, nullptr);

    if (json_type)
        StatisticsUtils::forEachJSONPath(*column, *json_type, [&](const String & path, const DataTypePtr & path_type, const ColumnPtr & values)
        {
            if (auto * path_stats = tryGetOrCreatePath(path, path_type))
                path_stats->build(values);
        });
}

StatisticsUniqV2 * StatisticsUniqV2::tryGetOrCreatePath(const String & path, const DataTypePtr & path_type)
{
    auto it = paths.find(path);
    if (it == paths.end())
    {
        if (!isDynamic(path_type) && !uniqV2StatisticsValidator(stat, path_type))
            return nullptr;
        it = paths.emplace(path, std::make_shared<StatisticsUniqV2>(stat, path_type)).first;
    }
    return it->second.get();
}

void StatisticsUniqV2::merge(const StatisticsPtr & other_stats)
{
    const StatisticsUniqV2 * other = typeid_cast<const StatisticsUniqV2 *>(other_stats.get());
    collector->merge(data, other->data, arena.get());
    for (const auto & [path, other_path_stats] : other->paths)
        if (auto * path_stats = tryGetOrCreatePath(path, StatisticsUtils::getJSONPathType(*json_type, path)))
            path_stats->merge(other_path_stats);
}

size_t StatisticsUniqV2::allocatedBytes() const
{
    /// The aggregate function state keeps its hash table or HyperLogLog counters on the heap, outside of the arena,
    /// and there is no interface to get their size. A hash table is kept between a quarter and a half full, so its
    /// buffer is up to four times larger than the serialized elements; the HyperLogLog counters take about as much
    /// memory as their serialized form. Take the upper bound, so the cache does not grow over its limit.
    NullWriteBuffer serialized;
    collector->serialize(data, serialized);
    serialized.finalize();
    size_t res = sizeof(*this) + sizeof(Arena) + arena->allocatedBytes() + 4 * serialized.count();
    /// A node of `std::map` holds the value and three pointers and a color.
    for (const auto & [path, path_stats] : paths)
        res += sizeof(decltype(paths)::value_type) + 4 * sizeof(void *) + path.capacity() + path_stats->allocatedBytes()
            + path_stats->descriptionAllocatedBytes();
    return res;
}

bool StatisticsUniqV2::isCompatibleWith(const IStatistics & other) const
{
    const auto * other_v2 = typeid_cast<const StatisticsUniqV2 *>(&other);
    if (!other_v2)
        return false;
    return StatisticsUtils::isSame(*collector, *other_v2->collector);
}

void StatisticsUniqV2::serialize(WriteBuffer & buf, StatisticsFileVersion version)
{
    if (collector->getNestedFunction())
        writeBinary(true, buf);
    else
        writeBinary(false, buf);
    collector->serialize(data, buf);

    if (json_type)
    {
        writeVarUInt(paths.size(), buf);
        for (const auto & [path, path_stats] : paths)
        {
            writeStringBinary(path, buf);
            path_stats->serialize(buf, version);
        }
    }
}

void StatisticsUniqV2::deserialize(ReadBuffer & buf, StatisticsFileVersion version)
{
    bool is_null = false;
    readBinary(is_null, buf);

    /// Sanity check: If the nullable metadata disagrees, abort the load
    const bool collector_is_nullable = collector->getNestedFunction() != nullptr;
    if (is_null != collector_is_nullable)
        throw Exception(
            ErrorCodes::ILLEGAL_STATISTICS,
            "uniq_v2 statistics nullability ({}) does not match the current column type ({}); "
            "rebuild with ALTER TABLE ... MATERIALIZE STATISTICS.",
            is_null, collector_is_nullable);

    collector->deserialize(data, buf);

    if (json_type)
    {
        UInt64 num_paths = 0;
        readVarUInt(num_paths, buf);
        for (UInt64 i = 0; i < num_paths; ++i)
        {
            String path;
            readStringBinary(path, buf);
            auto path_stats = std::make_shared<StatisticsUniqV2>(stat, StatisticsUtils::getJSONPathType(*json_type, path));
            path_stats->deserialize(buf, version);
            paths.emplace(std::move(path), std::move(path_stats));
        }
    }
}

UInt64 StatisticsUniqV2::estimateCardinality() const
{
    if (UInt64 cached = cached_cardinality_plus_one)
        return cached - 1;

    auto column = collector->getResultType()->createColumn();
    collector->insertResultInto(data, *column, nullptr);
    /// When all input values are NULL the null-wrapper returns NULL (no non-null values seen).
    /// That means 0 distinct non-null values.
    const UInt64 cardinality = column->isNullAt(0) ? 0 : column->getUInt(0);

    cached_cardinality_plus_one = cardinality + 1;

    return cardinality;
}

bool uniqV2StatisticsValidator(const SingleStatisticsDescription & description, const DataTypePtr & data_type)
{
    DataTypePtr inner_data_type = removeNullable(data_type);
    inner_data_type = removeLowCardinalityAndNullable(inner_data_type);
    return inner_data_type->isValueRepresentedByNumber() || isStringOrFixedString(inner_data_type) || isUUID(inner_data_type)
        || (isObject(data_type) && !description.is_implicit);
}

StatisticsPtr uniqV2StatisticsCreator(const SingleStatisticsDescription & description, const DataTypePtr & data_type)
{
    return std::make_shared<StatisticsUniqV2>(description, data_type);
}

}
