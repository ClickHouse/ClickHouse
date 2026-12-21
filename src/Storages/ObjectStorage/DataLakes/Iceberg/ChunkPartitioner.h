#pragma once

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>

#include <Core/Range.h>
#include <Processors/Chunk.h>
#include <Processors/ISimpleTransform.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Functions/IFunction.h>

namespace DB
{

#if USE_AVRO

class ChunkPartitioner
{
public:
    /// Without a physical header only the partition transform types are resolved.
    explicit ChunkPartitioner(
        Poco::JSON::Array::Ptr partition_specification,
        Poco::JSON::Array::Ptr schema_fields,
        ContextPtr context,
        SharedHeader sample_block = nullptr);

    using PartitionKey = Row;
    struct PartitionKeyHasher
    {
        size_t operator()(const PartitionKey & key) const;

        mutable std::hash<String> hasher;
    };

    std::vector<std::pair<PartitionKey, Chunk>> partitionChunk(const Chunk & chunk);

    /// Names of the partition spec fields. A manifest names its partition fields by them, not by the source columns.
    [[nodiscard]] const std::vector<String> & getPartitionFieldNames() const { return partition_field_names; }

    /// Types of the keys `partitionChunk` returns: Iceberg `int` for `truncate[W]` of an `int` column, else the transform function's type.
    [[nodiscard]] const DataTypes & getResultTypes() const { return result_data_types; }

    /// Types of the transform functions. They also hold the `long` keys older ClickHouse versions recorded for `int` columns.
    [[nodiscard]] const DataTypes & getTransformResultTypes() const { return transform_result_data_types; }

private:
    VectorWithMemoryTracking<Iceberg::IcebergSchemaProcessor::PartitionSource> sources;
    std::vector<FunctionOverloadResolverPtr> functions;
    std::vector<std::optional<size_t>> function_params;
    std::vector<String> partition_field_names;
    DataTypes result_data_types;
    DataTypes transform_result_data_types;
    std::vector<bool> is_truncate_of_int;

    size_t max_partitions_count;
};

class IcebergPartitionCalculator final : public ISimpleTransform
{
public:
    explicit IcebergPartitionCalculator(
        Poco::JSON::Array::Ptr partition_specification,
        Poco::JSON::Array::Ptr schema,
        ContextPtr context,
        SharedHeader sample_block_)
        : ISimpleTransform(sample_block_, sample_block_, true)
        , partitioner(partition_specification, schema, context, sample_block_)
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
