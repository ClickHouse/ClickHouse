#include <Storages/ObjectStorage/DataLakes/Iceberg/ChunkPartitioner.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Functions/FunctionFactory.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Core/Settings.h>
#include <Interpreters/Context_fwd.h>
#include <Common/isValidUTF8.h>

namespace DB
{

#if USE_AVRO

namespace Setting
{
    extern const SettingsUInt64 iceberg_insert_max_partitions;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
    extern const int NOT_IMPLEMENTED;
}

Iceberg::PartitionTransform::PartitionTransform(const String & transform, const NameAndTypePair & source, const ContextPtr & context)
{
    const auto parsed = parseTransformAndArgument(transform);
    if (!parsed)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown transform {}", transform);

    function = FunctionFactory::instance().get(parsed->transform_name, context);
    argument = parsed->argument;
    is_truncate = parsed->transform_name == "icebergTruncate";

    ColumnsWithTypeAndName arguments;
    if (argument)
        arguments.emplace_back(nullptr, make_intrusive<DataTypeUInt64>(), "");
    arguments.emplace_back(nullptr, source.type, source.name);
    transform_type = function->getReturnType(arguments);
}

/// `truncate[W]` keeps the Iceberg type of its source, while `icebergTruncate` widens `Int32` to `Int64`.
DataTypePtr Iceberg::PartitionTransform::getPartitionType(bool source_is_int) const
{
    if (!is_truncate || !source_is_int)
        return transform_type;

    DataTypePtr field_type = make_intrusive<DataTypeInt32>();
    return transform_type->isNullable() ? makeNullable(field_type) : field_type;
}

ChunkPartitioner::ChunkPartitioner(
    Poco::JSON::Array::Ptr partition_specification,
    const Iceberg::IcebergSchemaProcessor & schema_processor,
    Int32 schema_id,
    ContextPtr context,
    SharedHeader sample_block_)
    : sample_block(sample_block_)
    , max_partitions_count(context->getSettingsRef()[Setting::iceberg_insert_max_partitions])
{
    const auto schema_fields = schema_processor.getIcebergTableSchemaById(schema_id)->getArray(Iceberg::f_fields);
    const auto source_types = Iceberg::IcebergSchemaProcessor::collectIcebergPrimitiveTypesById(schema_fields);
    for (size_t i = 0; i != partition_specification->size(); ++i)
    {
        const auto field = partition_specification->getObject(static_cast<UInt32>(i));
        const auto source_id = field->getValue<Int32>(Iceberg::f_source_id);
        const auto type = source_types.find(source_id);
        if (type == source_types.end())
            throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Unknown or non-primitive Iceberg partition source ID {}", source_id);

        const auto source = schema_processor.resolvePartitionSource(schema_id, source_id, *sample_block);
        const auto & transform = transforms.emplace_back(field->getValue<String>(Iceberg::f_transform), source, context);
        const bool source_is_int = type->second == Iceberg::f_int;
        result_data_types.push_back(transform.getPartitionType(source_is_int));
        is_truncate_of_int.push_back(transform.is_truncate && source_is_int);
        columns_to_apply.push_back(source.name);
        source_is_binary.push_back(type->second == Iceberg::f_binary);
        partition_field_names.push_back(field->getValue<String>(Iceberg::f_name));
    }
}

size_t ChunkPartitioner::PartitionKeyHasher::operator()(const PartitionKey & key) const
{
    size_t result = 0;
    for (const auto & part_key : key)
        result ^= hasher(part_key.dump());
    return result;
}

std::vector<std::pair<ChunkPartitioner::PartitionKey, Chunk>>
ChunkPartitioner::partitionChunk(const Chunk & chunk)
{
    /// Not `chunk.empty()`: a chunk whose rows were all position-deleted has columns but no rows,
    /// and there is nothing to scatter in it either.
    if (!chunk.hasRows())
        return {};

    /// Mutation chunks can have extra virtual columns. Use the physical prefix to extract partition keys.
    auto block = *sample_block;
    for (size_t i = 0; i < block.columns(); ++i)
        block.getByPosition(i).column = chunk.getColumns().at(i);

    ColumnRawPtrs raw_columns;
    Columns functions_columns;
    for (size_t transform_ind = 0; transform_ind < transforms.size(); ++transform_ind)
    {
        const auto & transform = transforms[transform_ind];
        /// The final cast equals Java's 32-bit `v - (((v % W) + W) % W)` only while `2W - 1` fits in `int`.
        if (is_truncate_of_int[transform_ind] && transform.argument.value_or(0) > (1ULL << 30))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Writing an Iceberg `truncate[{}]` partition of the `int` column {} is not supported for widths above 2^30: "
                "Iceberg implementations compute different values for them",
                *transform.argument,
                columns_to_apply[transform_ind]);

        ColumnsWithTypeAndName arguments;
        if (transform.argument.has_value())
        {
            auto type = make_intrusive<DataTypeUInt64>();
            auto column_value = ColumnUInt64::create();
            column_value->insert(*transform.argument);
            auto const_column = ColumnConst::create(std::move(column_value), chunk.getNumRows());
            arguments.push_back(ColumnWithTypeAndName(const_column->clone(), type, "#"));
        }
        arguments.push_back(block.getColumnOrSubcolumnByName(columns_to_apply[transform_ind]));
        const auto & transform_result_type = transform.transform_type;
        const auto & partition_field_type = result_data_types[transform_ind];
        auto result
            = transform.function->build(arguments)->execute(arguments, transform_result_type, chunk.getNumRows(), false);
        /// A wrapping cast: it stores the 32-bit value Iceberg Java and iceberg-rust compute for an `int` near -2147483648.
        if (!transform_result_type->equals(*partition_field_type))
            result = castColumn(ColumnWithTypeAndName(result, transform_result_type, ""), partition_field_type);
        functions_columns.push_back(result);
        raw_columns.push_back(result.get());
    }

    /// Only the first row of each partition is asked for its key.
    auto get_partition = [&](size_t row_num)
    {
        ChunkPartitioner::PartitionKey partition_key(functions_columns.size());
        for (size_t transform_ind = 0; transform_ind < functions_columns.size(); ++transform_ind)
            functions_columns[transform_ind]->get(row_num, partition_key[transform_ind]);
        return partition_key;
    };

    std::vector<std::pair<ChunkPartitioner::PartitionKey, Chunk>> result;
    PODArray<size_t> partition_num_to_first_row;
    IColumn::Selector selector;
    buildScatterSelector(raw_columns, partition_num_to_first_row, selector, 0, Context::getGlobalContextInstance());

    size_t partitions_count = partition_num_to_first_row.size();
    if (partitions_count > max_partitions_count)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Too many partitions per insert operation: {}. The maximum allowed number of partitions is {}. To change this, use the `iceberg_insert_max_partitions` setting",
            partitions_count,
            max_partitions_count);
    chassert(partitions_count > 0);
    std::vector<std::pair<ChunkPartitioner::PartitionKey, MutableColumns>> result_columns;
    result_columns.reserve(partitions_count);

    for (size_t i = 0; i < partitions_count; ++i)
    {
        auto partition_key = get_partition(partition_num_to_first_row[i]);
        for (size_t transform_ind = 0; transform_ind < partition_key.size(); ++transform_ind)
        {
            /// String partition values are stored as Avro strings in the manifest, which must be UTF-8,
            /// except those of a `binary` source column, which are Avro bytes.
            if (partition_key[transform_ind].getType() != Field::Types::String || source_is_binary[transform_ind])
                continue;
            const auto & value = partition_key[transform_ind].safeGet<String>();
            if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(value.data()), value.size()))
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Cannot write a partition value that is not valid UTF-8 into Iceberg partition column '{}'",
                    columns_to_apply[transform_ind]);
        }
        result_columns.push_back({std::move(partition_key), chunk.cloneEmptyColumns()});
    }

    if (partitions_count == 1)
    {
        /// The whole chunk is one partition: share its columns instead of copying them.
        Columns columns = chunk.getColumns();
        for (auto & column : columns)
            if (!column->isFinalized())
                column = column->cloneFinalized();
        result.emplace_back(std::move(result_columns[0].first), Chunk(std::move(columns), chunk.getNumRows()));
        return result;
    }

    for (size_t col = 0; col < chunk.getNumColumns(); ++col)
    {
        auto scattered = chunk.getColumns()[col]->scatter(partitions_count, selector);
        for (size_t i = 0; i < partitions_count; ++i)
            result_columns[i].second[col] = std::move(scattered[i]);
    }

    result.reserve(result_columns.size());
    for (auto && [key, partition_columns] : result_columns)
    {
        size_t column_size = partition_columns[0]->size();
        result.push_back({key, Chunk(std::move(partition_columns), column_size)});
    }
    return result;
}

void IcebergPartitionCalculator::transform(Chunk & chunk)
{
    /// Position deletes upstream may filter a chunk down to zero rows (`skip_empty_chunks` only
    /// suppresses empty output, it does not shield `transform` from empty input). Skip it: the
    /// partition value is latched from the first non-empty chunk instead.
    if (!chunk.hasRows())
        return;

    if (!partition_value.empty())
        return;

    auto result = partitioner.partitionChunk(chunk);
    if (result.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Can not calculate partition when chunk have {} partitions", result.size());

    for (const auto & [partition_key, _] : result)
        partition_value = partition_key;
}

#endif

}
