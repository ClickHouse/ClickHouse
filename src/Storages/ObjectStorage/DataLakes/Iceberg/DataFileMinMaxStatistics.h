#pragma once

#include "config.h"

#if USE_AVRO

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <DataTypes/IDataType.h>
#include <Storages/MinMaxCountStatistics.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>

#include <optional>
#include <vector>

namespace DB::Iceberg
{

class IcebergSchemaProcessor;

struct RequestedMinMaxCountColumn
{
    Int32 field_id;
    DataTypePtr type;
    bool is_nullable;
    bool need_min;
    bool need_max;
};

std::optional<std::vector<RequestedMinMaxCountColumn>> getRequestedMinMaxCountColumns(
    const MinMaxCountColumns & columns, IcebergSchemaProcessor & schema_processor, Int32 schema_id);

std::optional<MinMaxCountStatistics> getDataFileMinMaxCountStatistics(
    const ProcessedManifestFileEntry & entry,
    const IcebergSchemaProcessor & schema_processor,
    const std::vector<RequestedMinMaxCountColumn> & requested_columns,
    const UnorderedSetWithMemoryTracking<Int64> * unbound_field_ids);

void mergeMinMaxCountStatistics(MinMaxCountStatistics & to, const MinMaxCountStatistics & from);

}

#endif
