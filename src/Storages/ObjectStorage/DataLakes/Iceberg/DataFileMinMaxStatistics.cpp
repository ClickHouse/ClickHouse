#include <Storages/ObjectStorage/DataLakes/Iceberg/DataFileMinMaxStatistics.h>

#if USE_AVRO

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergFieldParseHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>

namespace DB::Iceberg
{

namespace
{

bool hasExactBoundsInManifest(const IDataType & type)
{
    WhichDataType which(type);
    return which.isInt32() || which.isInt64() || which.isDate32() || which.isDateTime64();
}

}

std::optional<std::vector<RequestedMinMaxCountColumn>> getRequestedMinMaxCountColumns(
    const MinMaxCountColumns & columns, IcebergSchemaProcessor & schema_processor, Int32 schema_id)
{
    const auto table_schema = schema_processor.getClickHouseTableSchemaById(schema_id);

    std::vector<RequestedMinMaxCountColumn> result;
    for (const auto & column : columns)
    {
        auto table_column = table_schema->tryGetByName(column.column.name);
        if (!table_column)
            return {};

        const bool is_nullable = canContainNull(*table_column->type);
        auto type = removeNullable(table_column->type);
        if ((column.need_min || column.need_max) && (!hasExactBoundsInManifest(*type) || !type->equals(*removeNullable(column.column.type))))
            return {};

        auto field_id = schema_processor.tryGetColumnIDByName(schema_id, column.column.name);
        if (!field_id)
            return {};

        result.push_back(
            {.field_id = *field_id, .type = std::move(type), .is_nullable = is_nullable, .need_min = column.need_min, .need_max = column.need_max});
    }
    return result;
}

std::optional<MinMaxCountStatistics> getDataFileMinMaxCountStatistics(
    const ProcessedManifestFileEntry & entry,
    const IcebergSchemaProcessor & schema_processor,
    const std::vector<RequestedMinMaxCountColumn> & requested_columns,
    const UnorderedSetWithMemoryTracking<Int64> * unbound_field_ids)
{
    if (entry.matched_by_unconfirmed_names && !requested_columns.empty())
        return {};

    const auto & parsed_entry = *entry.parsed_entry;
    if (parsed_entry.record_count < 0)
        return {};

    MinMaxCountStatistics file_result;
    file_result.total_rows = parsed_entry.record_count;
    file_result.columns.resize(requested_columns.size());
    if (parsed_entry.record_count == 0)
        return file_result;

    for (size_t i = 0; i < requested_columns.size(); ++i)
    {
        const auto & requested = requested_columns[i];
        if (unbound_field_ids && unbound_field_ids->contains(requested.field_id))
            return {};
        auto file_column = schema_processor.tryGetFieldCharacteristics(entry.resolved_schema_id, requested.field_id);
        if (!file_column)
            return {};

        std::optional<Int64> nulls_count;
        if (auto info_it = parsed_entry.columns_infos.find(requested.field_id); info_it != parsed_entry.columns_infos.end())
            nulls_count = info_it->second.nulls_count;
        if (!nulls_count && !canContainNull(*file_column->type))
            nulls_count = 0;
        if (!requested.is_nullable)
        {
            if ((requested.need_min || requested.need_max) && nulls_count != 0)
                return {};
            nulls_count = 0;
        }
        if (!nulls_count || *nulls_count < 0 || *nulls_count > parsed_entry.record_count)
            return {};

        auto & column_result = file_result.columns[i];
        column_result.non_null_rows = parsed_entry.record_count - *nulls_count;
        if (column_result.non_null_rows == 0 || (!requested.need_min && !requested.need_max))
            continue;

        auto file_type = removeNullable(file_column->type);
        if (!file_type->equals(*requested.type) && !(WhichDataType(file_type).isInt32() && WhichDataType(requested.type).isInt64()))
            return {};

        /// TODO: Iceberg v4 tells whether the bounds are exact (`tight_stats`); require it instead of trusting the writer once v4 is supported.
        auto bounds_it = parsed_entry.value_bounds.find(requested.field_id);
        if (bounds_it == parsed_entry.value_bounds.end())
            return {};

        auto decode_bound = [&](const Field & bound, bool is_lower_bound) -> std::optional<Field>
        {
            String serialized;
            if (!bound.tryGet(serialized))
                return {};
            return deserializeFieldFromBinaryRepr(serialized, file_type, is_lower_bound, /*compensate_rounding=*/false);
        };

        if (requested.need_min)
        {
            auto lower_value = decode_bound(bounds_it->second.first, true);
            if (!lower_value)
                return {};
            column_result.min = std::move(*lower_value);
        }
        if (requested.need_max)
        {
            auto upper_value = decode_bound(bounds_it->second.second, false);
            if (!upper_value)
                return {};
            column_result.max = std::move(*upper_value);
        }
        if (requested.need_min && requested.need_max && column_result.max < column_result.min)
            return {};
    }
    return file_result;
}

void mergeMinMaxCountStatistics(MinMaxCountStatistics & to, const MinMaxCountStatistics & from)
{
    to.total_rows += from.total_rows;
    for (size_t i = 0; i < to.columns.size(); ++i)
    {
        auto & to_column = to.columns[i];
        const auto & from_column = from.columns[i];
        to_column.non_null_rows += from_column.non_null_rows;
        if (!from_column.min.isNull() && (to_column.min.isNull() || from_column.min < to_column.min))
            to_column.min = from_column.min;
        if (!from_column.max.isNull() && (to_column.max.isNull() || to_column.max < from_column.max))
            to_column.max = from_column.max;
    }
}

}

#endif
