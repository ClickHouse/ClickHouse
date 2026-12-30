#pragma once

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>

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
    explicit ChunkPartitioner(
        Poco::JSON::Array::Ptr partition_specification,
        Poco::JSON::Array::Ptr schema_fields,
        ContextPtr context,
        SharedHeader sample_block_);

    using PartitionKey = Row;
    struct PartitionKeyHasher
    {
        size_t operator()(const PartitionKey & key) const;

        mutable std::hash<String> hasher;
    };

    /// `ByCaller`: the caller writes other partition values than the computed ones, and checks them with `checkPartitionValues`.
    enum class ValueCheck
    {
        WhenPartitioning,
        ByCaller,
    };

    std::vector<std::pair<PartitionKey, Chunk>> partitionChunk(const Chunk & chunk, ValueCheck value_check = ValueCheck::WhenPartitioning);

    /// String partition values are stored as Avro strings in the manifest, which must be UTF-8,
    /// except those of a `binary` source column, which are Avro bytes.
    void checkPartitionValues(const PartitionKey & key) const;

    [[nodiscard]] const std::vector<String> & getColumns() const { return columns_to_apply; }

    /// Names of the partition spec fields. A manifest names its partition fields by them, not by the source columns.
    [[nodiscard]] const std::vector<String> & getPartitionFieldNames() const { return partition_field_names; }

    /// Types of the keys `partitionChunk` returns: Iceberg `int` for `truncate[W]` of an `int` column, else the transform function's type.
    [[nodiscard]] const DataTypes & getResultTypes() const { return result_data_types; }

    /// Types of the transform functions. They also hold the `long` keys older ClickHouse versions recorded for `int` columns.
    [[nodiscard]] const DataTypes & getTransformResultTypes() const { return transform_result_data_types; }

private:
    SharedHeader sample_block;

    std::vector<FunctionOverloadResolverPtr> functions;
    std::vector<std::optional<Iceberg::TransformArgument>> function_params;
    std::vector<String> columns_to_apply;
    std::vector<bool> source_is_binary;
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
