#pragma once

#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/StorageObjectStorageConfiguration.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/NamesAndTypes.h>
#include <Common/MapWithMemoryTracking.h>

#include <functional>

namespace DB
{

class Chunk;

namespace HivePartitioningUtils
{
using HivePartitioningKeysAndValues = MapWithMemoryTracking<std::string_view, std::string_view>;

HivePartitioningKeysAndValues parseHivePartitioningKeysAndValues(const std::string & path);

HivePartitioningKeysAndValues parseHivePartitioningForQueue(const std::string & path);

/// Returns the value of `column_name` in `keys_and_values` (parsed from `path`), throws `INCORRECT_DATA` if the path does not have it.
std::string_view getPartitionValueFromPath(
    const HivePartitioningKeysAndValues & keys_and_values, const std::string & column_name, const std::string & path);

/// Converts the value of the Hive partition column `column_name` in `path` to `type`, throws `TYPE_MISMATCH` if `type` cannot hold it.
/// The value is percent-decoded and `__HIVE_DEFAULT_PARTITION__` gives NULL, or the type default for a type that cannot
/// hold NULL when `hive_format_settings.null_as_default` is set.
Field convertPartitionValueToType(
    std::string_view value,
    const IDataType & type,
    const std::string & column_name,
    const std::string & path,
    const FormatSettings & hive_format_settings);

/// Builds `FormatSettings` tailored for parsing hive partition values from a path.
/// Hive partition values are essentially a string-to-type cast, so we honour
/// `cast_string_to_date_time_mode` (rather than `date_time_input_format`) and
/// allow leading zeros in numeric values. If `format_settings` is provided it
/// is used as the base; otherwise a fresh `FormatSettings` is derived from the
/// context.
FormatSettings buildHiveFormatSettings(const std::optional<FormatSettings> & format_settings, const ContextPtr & context);

void addPartitionColumnsToChunk(
    Chunk & chunk,
    const NamesAndTypesList & hive_partition_columns_to_read_from_file_path,
    const std::string & path,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context);

std::function<ColumnsWithTypeAndName(const NameSet &, size_t)> makePartitionColumnsForDefaults(
    const NamesAndTypesList & columns,
    const std::string & path,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context);

NamesAndTypesList extractHivePartitionColumnsFromPath(
    const ColumnsDescription & storage_columns,
    const std::string & sample_path,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context);

/// Hive partition columns and file columns (Note that file columns might not contain the hive partition columns)
using HivePartitionColumnsWithFileColumnsPair = std::pair<NamesAndTypesList, NamesAndTypesList>;

/**
 * Before 25.8 hive partition columns were "virtual"
 * and were supported only for reads if the path is globbed.
 * After 25.8 we support both reads and writes and:
 * - reads no longer require globs in url to make hive partitioning work
 * - hive partition columns are no longer virtual, but physical
 * - required to be included in table schema, in TODO to be fixed.
 * There is a new storage level setting - partition_strategy (= "none" by default).
 * If partition_strategy = 'hive', we use the new support for hive partitioning.
 * If partition_strategy = 'none' and use_hive_partitioning (old query level setting) = 1
 * and there are hive partitioned paths,
 * then for compatibility we use old hive partitioning support with hive partition columns as virtual.
 */
HivePartitionColumnsWithFileColumnsPair setupHivePartitioningForObjectStorage(
    ColumnsDescription & columns,
    const StorageObjectStorageConfigurationPtr & configuration,
    const std::string & sample_path,
    bool inferred_schema,
    std::optional<FormatSettings> format_settings,
    ContextPtr context);

HivePartitionColumnsWithFileColumnsPair setupHivePartitioningForFileURLLikeStorage(
    ColumnsDescription & columns,
    const std::string & sample_path,
    bool inferred_schema,
    std::optional<FormatSettings> format_settings,
    ContextPtr context);

NamesAndTypesList extractHivePartitionColumnsFromPath(
    const ColumnsDescription & storage_columns,
    const std::string & sample_path,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context);
}

}
