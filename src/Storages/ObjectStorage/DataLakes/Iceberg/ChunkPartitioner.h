#pragma once

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Core/NamesAndTypes.h>
#include <Core/Range.h>
#include <Processors/Chunk.h>
#include <Processors/ISimpleTransform.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Functions/IFunction.h>

namespace DB
{

#if USE_AVRO

namespace Iceberg
{

class IcebergSchemaProcessor;

/// Metadata callers already have the source type by field ID and need no physical table header.
struct PartitionTransform
{
    PartitionTransform(const String & transform, const NameAndTypePair & source, const ContextPtr & context);

    FunctionOverloadResolverPtr function;
    std::optional<size_t> argument;
    bool is_truncate;
    /// The SQL result type also covers legacy `long` partition keys for `truncate` of an `int`.
    DataTypePtr transform_type;

    [[nodiscard]] DataTypePtr getPartitionType(bool source_is_int) const;
};

}

class ChunkPartitioner
{
public:
    explicit ChunkPartitioner(
        Poco::JSON::Array::Ptr partition_specification,
        const Iceberg::IcebergSchemaProcessor & schema_processor,
        Int32 schema_id,
        ContextPtr context,
        SharedHeader sample_block_);

    using PartitionKey = Row;
    struct PartitionKeyHasher
    {
        size_t operator()(const PartitionKey & key) const;

        mutable std::hash<String> hasher;
    };

    std::vector<std::pair<PartitionKey, Chunk>> partitionChunk(const Chunk & chunk);

    [[nodiscard]] const std::vector<String> & getColumns() const { return columns_to_apply; }

    /// Names of the partition spec fields. A manifest names its partition fields by them, not by the source columns.
    [[nodiscard]] const std::vector<String> & getPartitionFieldNames() const { return partition_field_names; }

    /// Types of the keys `partitionChunk` returns: Iceberg `int` for `truncate[W]` of an `int` column, else the transform function's type.
    [[nodiscard]] const DataTypes & getResultTypes() const { return result_data_types; }

private:
    SharedHeader sample_block;

    VectorWithMemoryTracking<Iceberg::PartitionTransform> transforms;
    std::vector<String> columns_to_apply;
    std::vector<bool> source_is_binary;
    std::vector<String> partition_field_names;
    DataTypes result_data_types;
    std::vector<bool> is_truncate_of_int;

    size_t max_partitions_count;
};

class IcebergPartitionCalculator final : public ISimpleTransform
{
public:
    explicit IcebergPartitionCalculator(
        Poco::JSON::Array::Ptr partition_specification,
        const Iceberg::IcebergSchemaProcessor & schema_processor,
        Int32 schema_id,
        ContextPtr context,
        SharedHeader sample_block_)
        : ISimpleTransform(sample_block_, sample_block_, true)
        , partitioner(partition_specification, schema_processor, schema_id, context, sample_block_)
        {}

    String getName() const override { return "IcebergStatisticsTransform"; }

    void transform(Chunk & chunk) override;
    Row getPartitionValue() const
    {
        return partition_value;
    }

    const ChunkPartitioner & getChunkPartitioner() const
    {
        return partitioner;
    }

protected:
    ChunkPartitioner partitioner;
    Row partition_value;
};

using IcebergPartitionCalculatorPtr = std::shared_ptr<IcebergPartitionCalculator>;


#endif

}
