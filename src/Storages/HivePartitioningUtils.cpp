#include <Storages/HivePartitioningUtils.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeString.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/Context.h>
#include <Interpreters/convertFieldToType.h>
#include <Functions/extractKeyValuePairs.h>
#include <Formats/EscapingRuleUtils.h>
#include <Formats/FormatFactory.h>
#include <Processors/Chunk.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/TypeTree.h>
#include <Common/Hex.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool use_hive_partitioning;
    extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int BAD_ARGUMENTS;
    extern const int TYPE_MISMATCH;
}

namespace HivePartitioningUtils
{

static HivePartitioningKeysAndValues parseHivePath(const String & path, const KeyValuePairExtractor & extractor)
{
    HivePartitioningKeysAndValues key_values;

    // cutting the filename to prevent malformed filenames that contain key-value-pairs from being extracted
    // not sure if we actually need to do that, but just in case. Plus, the previous regex impl took care of it
    const auto last_slash_pos = path.find_last_of('/');

    if (last_slash_pos == std::string::npos)
    {
        // nothing to extract, there is no path, just a filename
        return key_values;
    }

    std::string_view path_without_filename(path.data(), last_slash_pos);

    extractor.forEachPair(path_without_filename, [&](std::string_view key, std::string_view value)
    {
        auto [it, inserted] = key_values.try_emplace(key, value);
        if (!inserted && it->second != value)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Path '{}' to file with enabled hive-style partitioning contains duplicated partition key {} with different values, only unique keys are allowed", path, key);
    });

    return key_values;
}

HivePartitioningKeysAndValues parseHivePartitioningKeysAndValues(const String & path)
{
    // Quotes are literal in Hive partition names. NUL cannot occur in a filesystem path.
    static const KeyValuePairExtractor extractor({.key_value_delimiter = '=', .pair_delimiters = "/", .quoting_character = '\0'});
    return parseHivePath(path, extractor);
}

HivePartitioningKeysAndValues parseHivePartitioningForQueue(const String & path)
{
    // Ordered queues persist spans from the original quote-aware parser in Keeper.
    // Changing their boundaries would replay retained files after an upgrade.
    static const KeyValuePairExtractor extractor({.key_value_delimiter = '=', .pair_delimiters = "/"});
    return parseHivePath(path, extractor);
}

/// Decodes a partition value as Hive-style writers (pyarrow, DuckDB, Polars) encode it in the path: `%XX` escapes are
/// decoded (an invalid one stays as it is, as in `decodeURLComponent`), and the NULL directory name gives `std::nullopt`.
static std::optional<String> decodePartitionValue(std::string_view value)
{
    if (value == "__HIVE_DEFAULT_PARTITION__")
        return std::nullopt;

    String res;
    res.reserve(value.size());
    for (size_t i = 0; i < value.size(); ++i)
    {
        if (value[i] == '%' && i + 2 < value.size() && unhex(value[i + 1]) != 0xFF && unhex(value[i + 2]) != 0xFF)
        {
            res += static_cast<char>(unhex2(&value[i + 1]));
            i += 2;
        }
        else
            res += value[i];
    }
    return res;
}

std::string_view getPartitionValueFromPath(
    const HivePartitioningKeysAndValues & keys_and_values, const std::string & column_name, const std::string & path)
{
    const auto it = keys_and_values.find(column_name);
    if (it == keys_and_values.end())
    {
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Expected to find hive partitioning column {} in the path {}. "
            "Try it with hive partitioning disabled (partition_strategy = 'wildcard' and/or use_hive_partitioning = 0",
            column_name,
            path);
    }
    return it->second;
}

Field convertPartitionValueToType(
    std::string_view value,
    const IDataType & type,
    const std::string & column_name,
    const std::string & path,
    const FormatSettings & hive_format_settings)
{
    const auto decoded = decodePartitionValue(value);
    Field field = decoded ? convertFieldToType(Field(*decoded), type, nullptr, hive_format_settings) : Field();
    if (field.isNull() && !canContainNull(type))
    {
        if (!decoded && hive_format_settings.null_as_default)
            return type.getDefault();
        throw Exception(
            ErrorCodes::TYPE_MISMATCH,
            "Cannot convert '{}' from the path {} to type {} for the Hive partition column `{}`",
            value,
            path,
            type.getName(),
            column_name);
    }
    return field;
}

FormatSettings buildHiveFormatSettings(const std::optional<FormatSettings> & format_settings, const ContextPtr & context)
{
    FormatSettings hive_format_settings = format_settings.value_or(getFormatSettings(context));
    hive_format_settings.allow_number_leading_zeros = true;
    hive_format_settings.date_time_input_format = context->getSettingsRef()[Setting::cast_string_to_date_time_mode];
    return hive_format_settings;
}

NamesAndTypesList extractHivePartitionColumnsFromPath(
    const ColumnsDescription & storage_columns,
    const std::string & sample_path,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context)
{
    NamesAndTypesList hive_partition_columns_to_read_from_file_path;

    const auto hive_map = parseHivePartitioningKeysAndValues(sample_path);

    for (const auto & item : hive_map)
    {
        const std::string key(item.first);
        const std::string value(item.second);

        // if we know the type from the schema, use it.
        if (storage_columns.has(key))
        {
            hive_partition_columns_to_read_from_file_path.emplace_back(key, storage_columns.get(key).type);
        }
        else
        {
            const auto hive_format_settings = buildHiveFormatSettings(format_settings, context);
            const auto decoded = decodePartitionValue(value);
            DataTypePtr type = decoded ? tryInferDataTypeByEscapingRule(*decoded, hive_format_settings, FormatSettings::EscapingRule::Raw) : nullptr;
            /// The default partition, an empty value, `NULL`, `[]` or `{}` alone do not determine a type, and a type with `Nothing` anywhere in it
            /// (a `Variant` alternative included) cannot hold the other paths' values.
            if (!type || anyInTypeTree(*type, [](const IDataType & node) { return isNothing(node); }))
                type = make_intrusive<DataTypeString>();

            if (type->canBeInsideLowCardinality() && isStringOrFixedString(type))
            {
                hive_partition_columns_to_read_from_file_path.emplace_back(key, make_intrusive<DataTypeLowCardinality>(type));
            }
            else
            {
                hive_partition_columns_to_read_from_file_path.emplace_back(key, type);
            }
        }
    }

    return hive_partition_columns_to_read_from_file_path;
}

void addPartitionColumnsToChunk(
    Chunk & chunk,
    const NamesAndTypesList & hive_partition_columns_to_read_from_file_path,
    const std::string & path,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context)
{
    const auto hive_map = parseHivePartitioningKeysAndValues(path);

    const auto hive_format_settings = buildHiveFormatSettings(format_settings, context);

    for (const auto & column : hive_partition_columns_to_read_from_file_path)
    {
        const auto value = getPartitionValueFromPath(hive_map, column.getNameInStorage(), path);

        auto chunk_column = column.type->createColumnConst(chunk.getNumRows(), convertPartitionValueToType(value, *column.type, column.getNameInStorage(), path, hive_format_settings))->convertToFullColumnIfConst();
        chunk.addColumn(std::move(chunk_column));
    }
}

std::function<ColumnsWithTypeAndName(const NameSet &, size_t)> makePartitionColumnsForDefaults(
    const NamesAndTypesList & columns,
    const std::string & path,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context)
{
    if (columns.empty())
        return {};

    return [columns, path, hive_format_settings = buildHiveFormatSettings(format_settings, context)](
               const NameSet & read_by_defaults, size_t num_rows)
    {
        NamesAndTypesList read_columns;
        for (const auto & column : columns)
            if (read_by_defaults.contains(column.name))
                read_columns.push_back(column);

        ColumnsWithTypeAndName result;
        if (read_columns.empty())
            return result;

        const auto hive_map = parseHivePartitioningKeysAndValues(path);
        for (const auto & column : read_columns)
        {
            const auto value = getPartitionValueFromPath(hive_map, column.getNameInStorage(), path);
            auto field = convertPartitionValueToType(value, *column.type, column.getNameInStorage(), path, hive_format_settings);
            result.emplace_back(column.type->createColumnConst(num_rows, field), column.type, column.name);
        }
        return result;
    };
}

static void sanityCheckSchemaAndHivePartitionColumns(
    const NamesAndTypesList & hive_partition_columns_to_read_from_file_path,
    const ColumnsDescription & storage_columns,
    bool check_contained_in_schema)
{
    if (check_contained_in_schema)
    {
        for (const auto & column : hive_partition_columns_to_read_from_file_path)
        {
            if (!storage_columns.has(column.name))
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "All hive partitioning columns must be present in the schema. Missing column: {}. "
                    "If you do not want to use hive partitioning, try `use_hive_partitioning=0` and/or `partition_strategy != hive`",
                    column.name);
            }
        }
    }

    /// Check by names, not just by sized, because if table structure
    /// was manually specified and check_contained_in_schema == false,
    /// then partition columns might not be fully contained in schema (storage_columns)
    /// (which we allow for compatibility).
    if (storage_columns.getOrdinary().getNameSet() == hive_partition_columns_to_read_from_file_path.getNameSet())
    {
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "A hive partitioned file can't contain only partition columns. "
            "Try reading it with `use_hive_partitioning=0` and/or `partition_strategy != hive`");
    }
}

static NamesAndTypesList extractPartitionColumnsFromPathAndEnrichStorageColumns(
    ColumnsDescription & storage_columns,
    const std::string & path,
    bool inferred_schema,
    std::optional<FormatSettings> format_settings,
    ContextPtr context)
{
    auto hive_partition_columns_to_read_from_file_path = extractHivePartitionColumnsFromPath(storage_columns, path, format_settings, context);

    /// If the structure was inferred (not present in `columns_`),
    /// then we might need to enrich the schema with partition columns.
    /// Because they might not be present in the data and exist only in the path
    if (inferred_schema)
    {
        for (const auto & [name, type]: hive_partition_columns_to_read_from_file_path)
        {
            if (!storage_columns.has(name))
            {
                storage_columns.add({name, type});
            }
        }
    }
    return hive_partition_columns_to_read_from_file_path;
}

HivePartitionColumnsWithFileColumnsPair setupHivePartitioningForObjectStorage(
    ColumnsDescription & columns,
    const StorageObjectStorageConfigurationPtr & configuration,
    const std::string & sample_path,
    bool inferred_schema,
    std::optional<FormatSettings> format_settings,
    ContextPtr context)
{
    NamesAndTypesList hive_partition_columns_to_read_from_file_path;
    NamesAndTypesList file_columns;

    /*
     * If `partition_strategy=hive`, the partition columns shall be extracted from the `PARTITION BY` expression.
     * There is no need to read from the file's path.
     *
     * Otherwise, in case `use_hive_partitioning=1`, we can keep the old behavior of extracting it from the sample path.
     * And if the schema was inferred (not specified in the table definition), we need to enrich it with the path partition columns
     */
    if (configuration->partition_strategy && configuration->partition_strategy_type == PartitionStrategyFactory::StrategyType::HIVE)
    {
        hive_partition_columns_to_read_from_file_path = configuration->partition_strategy->getPartitionColumns();
        sanityCheckSchemaAndHivePartitionColumns(hive_partition_columns_to_read_from_file_path, columns, /* check_contained_in_schema */true);
    }
    else if (context->getSettingsRef()[Setting::use_hive_partitioning])
    {
        hive_partition_columns_to_read_from_file_path = extractPartitionColumnsFromPathAndEnrichStorageColumns(
            columns,
            configuration->getHivePartitioningPath(sample_path),
            inferred_schema,
            std::move(format_settings),
            context);
        sanityCheckSchemaAndHivePartitionColumns(hive_partition_columns_to_read_from_file_path, columns, /* check_contained_in_schema */false);
    }

    if (configuration->partition_columns_in_data_file)
    {
        file_columns = columns.getAllPhysical();
    }
    else
    {
        std::unordered_set<String> hive_partition_columns_to_read_from_file_path_set;

        for (const auto & [name, type] : hive_partition_columns_to_read_from_file_path)
        {
            hive_partition_columns_to_read_from_file_path_set.insert(name);
        }

        for (const auto & [name, type] : columns.getAllPhysical())
        {
            if (!hive_partition_columns_to_read_from_file_path_set.contains(name))
            {
               file_columns.emplace_back(name, type);
            }
        }
    }

    return {hive_partition_columns_to_read_from_file_path, file_columns};
}

HivePartitionColumnsWithFileColumnsPair setupHivePartitioningForFileURLLikeStorage(
    ColumnsDescription & columns,
    const std::string & sample_path,
    bool inferred_schema,
    std::optional<FormatSettings> format_settings,
    ContextPtr context)
{
    NamesAndTypesList hive_partition_columns_to_read_from_file_path;
    NamesAndTypesList file_columns;

    if (context->getSettingsRef()[Setting::use_hive_partitioning])
    {
        hive_partition_columns_to_read_from_file_path = extractPartitionColumnsFromPathAndEnrichStorageColumns(
            columns,
            sample_path,
            inferred_schema,
            std::move(format_settings),
            context);
    }

    sanityCheckSchemaAndHivePartitionColumns(hive_partition_columns_to_read_from_file_path, columns, /* check_contained_in_schema */false);

    /// Partition strategy is not implemented for File/URL storages,
    /// so there is no option to set whether hive partition columns are in the data file or not.
    file_columns = columns.getAllPhysical();

    return {hive_partition_columns_to_read_from_file_path, file_columns};
}

}

}
