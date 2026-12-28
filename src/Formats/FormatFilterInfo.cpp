#include <Formats/FormatFilterInfo.h>
#include <Common/Exception.h>
#include <Core/Settings.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/SelectQueryInfo.h>
#include <Parsers/ASTSelectQuery.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Common/FieldVisitorHash.h>
#include <Common/SipHash.h>
#include <Formats/FormatSettings.h>
#include <boost/functional/hash.hpp>

#include <ranges>

#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/convertFieldToType.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Columns/IColumn.h>
#include <Core/TypeId.h>
#include <Common/assert_cast.h>

#include <Interpreters/Context.h>
#include <Processors/QueryPlan/AdaptivePrewhereStepOrder.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SAMPLING_NOT_SUPPORTED;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
    extern const int TYPE_MISMATCH;
    extern const int INCORRECT_DATA;
}

namespace Setting
{
    extern const SettingsBool use_query_condition_cache;
    extern const SettingsBool use_parquet_row_group_sampling;
    extern const SettingsBool input_format_parquet_filter_push_down;
    extern const SettingsBool input_format_parquet_bloom_filter_push_down;
    extern const SettingsUInt64 input_format_parquet_dictionary_filter_push_down;
    extern const SettingsBool input_format_parquet_page_filter_push_down;
    extern const SettingsBool input_format_parquet_spatial_filter_push_down;
    extern const SettingsBool input_format_orc_filter_push_down;
    extern const SettingsBool input_format_parquet_case_insensitive_column_matching;
    extern const SettingsBool input_format_orc_case_insensitive_column_matching;
    extern const SettingsBool input_format_arrow_case_insensitive_column_matching;
    extern const SettingsBool input_format_parquet_allow_missing_columns;
    extern const SettingsBool input_format_orc_allow_missing_columns;
    extern const SettingsBool input_format_arrow_allow_missing_columns;
    extern const SettingsBool input_format_parquet_use_offset_index;
    extern const SettingsBool input_format_parquet_local_time_as_utc;
    extern const SettingsBool input_format_null_as_default;
    extern const SettingsDateTimeOverflowBehavior date_time_overflow_behavior;
    extern const SettingsBool input_format_parquet_allow_geoparquet_parser;
    extern const SettingsBool input_format_parquet_enable_json_parsing;
    extern const SettingsBool input_format_parquet_detect_variant_by_structure;
    extern const SettingsBool type_json_use_partial_match_to_skip_paths_by_regexp;
    extern const SettingsBool precise_float_parsing;
}

/// The entries for files are written from the row groups the reader pruned, not from evaluating the
/// condition. With a condition that is not a filter of rows (e.g. `indexHint`), a pruned row group
/// still has rows the query returns when it is not pruned, so a read with another set of enabled
/// pruning methods must not consult the entries of this one. The column matching settings decide
/// which physical column a predicate is evaluated against, so they are part of the key as well. So are
/// the settings allowing missing columns: a read that fills a missing column with defaults may cache
/// a verdict, and a read that must throw for that column would otherwise skip the file instead.
/// `input_format_parquet_use_offset_index` enables page pruning, and `input_format_parquet_local_time_as_utc`
/// decides the time zone in which the timestamp statistics are decoded. `input_format_null_as_default`
/// decides whether a `NULL` read into a non-`Nullable` column becomes the default, or throws: a read that
/// fills defaults may cache a verdict, and a read that must throw would otherwise skip the file instead.
/// `date_time_overflow_behavior` decides whether an out-of-range date is saturated or throws, for the same reason.
/// The rest change the values decoded from a file without changing their types, as in the identity of the
/// columns cache (see `ParquetV3BlockInputFormat`): e.g. `type_json_use_partial_match_to_skip_paths_by_regexp`
/// decides which paths of a `JSON` column decoded from a variant are skipped.
/// `queryConditionCacheSettingsSalt` covers it for the session, but a table may pin another value at `CREATE`.
UInt64 fileFormatPruningSettingsSalt(const Settings & settings)
{
    SipHash hash;
    hash.update(settings[Setting::input_format_parquet_filter_push_down].value);
    hash.update(settings[Setting::input_format_parquet_bloom_filter_push_down].value);
    hash.update(settings[Setting::input_format_parquet_dictionary_filter_push_down].value);
    hash.update(settings[Setting::input_format_parquet_page_filter_push_down].value);
    hash.update(settings[Setting::input_format_parquet_spatial_filter_push_down].value);
    hash.update(settings[Setting::input_format_orc_filter_push_down].value);
    hash.update(settings[Setting::input_format_parquet_case_insensitive_column_matching].value);
    hash.update(settings[Setting::input_format_orc_case_insensitive_column_matching].value);
    hash.update(settings[Setting::input_format_arrow_case_insensitive_column_matching].value);
    hash.update(settings[Setting::input_format_parquet_allow_missing_columns].value);
    hash.update(settings[Setting::input_format_orc_allow_missing_columns].value);
    hash.update(settings[Setting::input_format_arrow_allow_missing_columns].value);
    hash.update(settings[Setting::input_format_parquet_use_offset_index].value);
    hash.update(settings[Setting::input_format_parquet_local_time_as_utc].value);
    hash.update(settings[Setting::input_format_null_as_default].value);
    hash.update(static_cast<UInt64>(settings[Setting::date_time_overflow_behavior].value));
    hash.update(settings[Setting::input_format_parquet_allow_geoparquet_parser].value);
    hash.update(settings[Setting::input_format_parquet_enable_json_parsing].value);
    hash.update(settings[Setting::input_format_parquet_detect_variant_by_structure].value);
    hash.update(settings[Setting::type_json_use_partial_match_to_skip_paths_by_regexp].value);
    hash.update(settings[Setting::precise_float_parsing].value);
    return hash.get64();
}

/// The same settings as above, taken from the format settings a reader actually uses. Keep them in sync.
UInt64 fileFormatPruningSettingsSalt(const FormatSettings & format_settings)
{
    SipHash hash;
    hash.update(format_settings.parquet.filter_push_down);
    hash.update(format_settings.parquet.bloom_filter_push_down);
    hash.update(static_cast<UInt64>(format_settings.parquet.dictionary_filter_push_down));
    hash.update(format_settings.parquet.page_filter_push_down);
    hash.update(format_settings.parquet.spatial_filter_push_down);
    hash.update(format_settings.orc.filter_push_down);
    hash.update(format_settings.parquet.case_insensitive_column_matching);
    hash.update(format_settings.orc.case_insensitive_column_matching);
    hash.update(format_settings.arrow.case_insensitive_column_matching);
    hash.update(format_settings.parquet.allow_missing_columns);
    hash.update(format_settings.orc.allow_missing_columns);
    hash.update(format_settings.arrow.allow_missing_columns);
    hash.update(format_settings.parquet.use_offset_index);
    hash.update(format_settings.parquet.local_time_as_utc);
    hash.update(format_settings.null_as_default);
    hash.update(static_cast<UInt64>(format_settings.date_time_overflow_behavior));
    hash.update(format_settings.parquet.allow_geoparquet_parser);
    hash.update(format_settings.parquet.enable_json_parsing);
    hash.update(format_settings.parquet.detect_variant_by_structure);
    hash.update(format_settings.json.type_json_use_partial_match_to_skip_paths_by_regexp);
    hash.update(format_settings.precise_float_parsing);
    return hash.get64();
}

void ColumnMapper::setStorageColumnEncoding(ColumnNameToFieldId && storage_encoding_)
{
    chassert(storage_encoding.empty());
    storage_encoding = std::move(storage_encoding_);
    for (const auto & [column_name, field_id] : storage_encoding)
        if (!field_id_to_clickhouse_name.emplace(field_id, column_name).second)
            throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Duplicate field id {}", field_id);
}

bool ColumnMapper::isReservedIcebergFieldId(Int64 field_id)
{
    return field_id > 2147483447; /// Integer.MAX_VALUE - 200
}

bool ColumnMapper::isIcebergColumnName(const String & name) const
{
    /// The struct paths have one field for a name: the column, unless a field of a struct has this dot-joined name as well.
    if (const String * struct_path = getIcebergStructPath(name); struct_path && struct_path->empty())
        return true;
    return iceberg_ambiguous_names.contains(name);
}

String ColumnMapper::getIcebergParentPath(const String & path) const
{
    if (const String * struct_path = getIcebergStructPath(path))
        return *struct_path;
    /// A list element, map key or map value is named `element`, `key` or `value`.
    auto pos = path.rfind('.');
    return pos == String::npos ? String{} : path.substr(0, pos);
}

String ColumnMapper::getIcebergFieldPath(const String & path, const String & root) const
{
    /// A subcolumn path does not name list elements and map keys and values (`l.x` is the field `x` of the elements of `l`).
    auto is_reached_through_structs = [&](String field)
    {
        for (const String * struct_path = getIcebergStructPath(field); struct_path; struct_path = getIcebergStructPath(field))
        {
            if (*struct_path == root)
                return true;
            field = *struct_path;
        }
        return false;
    };
    for (size_t end = path.size(); end != String::npos && end > root.size(); end = path.rfind('.', end - 1))
    {
        String prefix = path.substr(0, end);
        if (storage_encoding.contains(prefix) && is_reached_through_structs(prefix))
            return prefix;
    }
    return {};
}

UInt64 ColumnMapper::getIcebergInitialDefaultsHash() const
{
    if (iceberg_initial_defaults.empty())
        return 0;
    /// The fields with one name are ordered by their ids.
    VectorWithMemoryTracking<std::tuple<std::string_view, Int64, const IcebergInitialDefault *, bool>> sorted;
    sorted.reserve(iceberg_initial_defaults.size());
    for (const auto & [path, initial_defaults] : iceberg_initial_defaults)
    {
        const bool is_ambiguous_name = iceberg_ambiguous_names.contains(path);
        for (const auto & initial_default : initial_defaults)
            sorted.emplace_back(path, initial_default.field_id, &initial_default, is_ambiguous_name);
    }
    std::sort(sorted.begin(), sorted.end());
    SipHash hash;
    hash.update(sorted.size());
    for (const auto & [path, field_id, initial_default, is_ambiguous_name] : sorted)
    {
        hash.update(path.size());
        hash.update(path);
        /// Which path gets the default: see `findIcebergInitialDefault`.
        hash.update(initial_default->is_column);
        hash.update(is_ambiguous_name);
        applyVisitor(FieldVisitorHash(hash), initial_default->value);
    }
    /// Which default a field of an absent struct needs the struct to have: see `getIcebergParentKind`.
    VectorWithMemoryTracking<std::string_view> fields_of_ambiguous_columns(
        iceberg_fields_of_ambiguous_columns.begin(), iceberg_fields_of_ambiguous_columns.end());
    std::sort(fields_of_ambiguous_columns.begin(), fields_of_ambiguous_columns.end());
    hash.update(fields_of_ambiguous_columns.size());
    for (const auto & path : fields_of_ambiguous_columns)
    {
        hash.update(path.size());
        hash.update(path);
    }
    return hash.get64();
}

const ColumnMapper::IcebergInitialDefault * ColumnMapper::findIcebergInitialDefault(const String & path, IcebergPathKind kind) const
{
    auto it = iceberg_initial_defaults.find(path);
    if (it == iceberg_initial_defaults.end())
        return nullptr;

    /// Only one field has the name: it is this field, whatever the kind.
    if (!iceberg_ambiguous_names.contains(path))
        return &it->second.front();

    /// The one of the two that has no default does not get the default of the other.
    const bool is_column = kind == IcebergPathKind::Column;
    for (const auto & initial_default : it->second)
        if (initial_default.is_column == is_column)
            return &initial_default;
    return nullptr;
}

void ColumnMapper::setIcebergInitialDefault(const String & path, IcebergInitialDefault && initial_default)
{
    auto & initial_defaults = iceberg_initial_defaults[path];
    auto it = std::ranges::find(initial_defaults, initial_default.field_id, &IcebergInitialDefault::field_id);
    if (it == initial_defaults.end())
        initial_defaults.push_back(std::move(initial_default));
    else
        *it = std::move(initial_default);
}

void ColumnMapper::removeIcebergInitialDefault(const String & path, Int64 field_id)
{
    auto it = iceberg_initial_defaults.find(path);
    if (it == iceberg_initial_defaults.end())
        return;
    std::erase_if(it->second, [&](const auto & initial_default) { return initial_default.field_id == field_id; });
    if (it->second.empty())
        iceberg_initial_defaults.erase(it);
}

/// `value` of the type `from` as a value of the type `to`, whose structs can have only some of the elements of the structs of
/// `from`, at any depth. A tuple cannot be converted to a tuple with fewer elements, so the elements are taken by name.
static Field projectIcebergInitialDefault(const Field & value, const DataTypePtr & from, const DataTypePtr & to)
{
    if (value.isNull())
        return convertFieldToTypeOrThrow(value, *to);

    const auto from_nested = removeNullable(from);
    const auto to_nested = removeNullable(to);
    const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from_nested.get());
    const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to_nested.get());
    if (from_tuple && to_tuple && from_tuple->hasExplicitNames() && to_tuple->hasExplicitNames()
        && value.getType() == Field::Types::Tuple)
    {
        const auto & elements = value.safeGet<Tuple>();
        Tuple result;
        result.reserve(to_tuple->getElements().size());
        for (size_t i = 0; i < to_tuple->getElements().size(); ++i)
        {
            const auto & name = to_tuple->getNameByPosition(i + 1);
            auto pos = from_tuple->tryGetPositionByName(name);
            if (!pos || *pos >= elements.size())
                throw Exception(
                    ErrorCodes::TYPE_MISMATCH, "Cannot read the Iceberg initial-default of type {} as {}: it has no element {}",
                    from->getName(), to->getName(), name);
            result.push_back(projectIcebergInitialDefault(elements[*pos], from_tuple->getElement(*pos), to_tuple->getElement(i)));
        }
        return result;
    }

    const auto * from_array = typeid_cast<const DataTypeArray *>(from_nested.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to_nested.get());
    if (from_array && to_array && value.getType() == Field::Types::Array)
    {
        const auto & elements = value.safeGet<Array>();
        Array result;
        result.reserve(elements.size());
        for (const auto & element : elements)
            result.push_back(projectIcebergInitialDefault(element, from_array->getNestedType(), to_array->getNestedType()));
        return result;
    }

    const auto * from_map = typeid_cast<const DataTypeMap *>(from_nested.get());
    const auto * to_map = typeid_cast<const DataTypeMap *>(to_nested.get());
    if (from_map && to_map && value.getType() == Field::Types::Map)
    {
        const auto & entries = value.safeGet<Map>();
        Map result;
        result.reserve(entries.size());
        for (const auto & entry : entries)
        {
            const auto & key_value = entry.safeGet<Tuple>();
            result.push_back(Tuple{
                projectIcebergInitialDefault(key_value.at(0), from_map->getKeyType(), to_map->getKeyType()),
                projectIcebergInitialDefault(key_value.at(1), from_map->getValueType(), to_map->getValueType())});
        }
        return result;
    }

    return convertFieldToTypeOrThrow(value, *to);
}

std::optional<Field> ColumnMapper::getIcebergInitialDefault(
    const String & field, const String & path, const DataTypePtr & type, IcebergPathKind kind) const
{
    const auto * initial_default = findIcebergInitialDefault(field, kind);
    if (!initial_default)
        return {};
    const auto & value = initial_default->value;
    const auto & field_type = initial_default->type;
    if (path == field)
        return projectIcebergInitialDefault(value, field_type, type);
    const String subcolumn_name = path.substr(field.size() + 1);
    auto subcolumn_type = field_type->tryGetSubcolumnType(subcolumn_name);
    if (!subcolumn_type)
        return {};
    auto column = field_type->createColumn();
    column->insert(value);
    auto subcolumn = field_type->getSubcolumn(subcolumn_name, std::move(column));
    return projectIcebergInitialDefault((*subcolumn)[0], subcolumn_type, type);
}

std::pair<ColumnNameMap, ColumnNameMap> ColumnMapper::makeMapping(
    const FieldIdToColumnName & format_encoding) const
{
    ColumnNameMap clickhouse_to_parquet_names;
    ColumnNameMap parquet_names_to_clickhouse;
    for (const auto & [column_name, field_id] : storage_encoding)
    {
        if (auto it = format_encoding.find(field_id); it != format_encoding.end())
        {
            clickhouse_to_parquet_names[column_name] = it->second;
            parquet_names_to_clickhouse[it->second] = column_name;
        }
        else
        {
            clickhouse_to_parquet_names[column_name] = column_name;
            parquet_names_to_clickhouse[column_name] = column_name;
        }
    }
    return {clickhouse_to_parquet_names, parquet_names_to_clickhouse};
}

void validateIcebergFieldIds(
    const DataTypePtr & type, const String & path, const ColumnNameToFieldId & field_ids)
{
    /// Nullable/LowCardinality are transparent in Iceberg field naming: the field id is on the inner type, under the same path.
    switch (type->getTypeId())
    {
        case TypeIndex::Nullable:
            validateIcebergFieldIds(assert_cast<const DataTypeNullable &>(*type).getNestedType(), path, field_ids);
            return;
        case TypeIndex::LowCardinality:
            validateIcebergFieldIds(assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType(), path, field_ids);
            return;
        default:
            break;
    }

    if (!field_ids.contains(path))
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Column '{}' has no field id in the Iceberg schema being written. The table schema "
            "likely changed concurrently (e.g. a column was renamed); retry the INSERT.",
            path);

    switch (type->getTypeId())
    {
        case TypeIndex::Tuple:
        {
            const auto & tuple = assert_cast<const DataTypeTuple &>(*type);
            size_t num_elements = tuple.getElements().size();
            for (size_t i = 0; i < num_elements; ++i)
                validateIcebergFieldIds(tuple.getElement(i), path + "." + tuple.getNameByPosition(i + 1), field_ids);
            break;
        }
        case TypeIndex::Array:
            validateIcebergFieldIds(assert_cast<const DataTypeArray &>(*type).getNestedType(), path + ".element", field_ids);
            break;
        case TypeIndex::Map:
        {
            const auto & map = assert_cast<const DataTypeMap &>(*type);
            validateIcebergFieldIds(map.getKeyType(), path + ".key", field_ids);
            validateIcebergFieldIds(map.getValueType(), path + ".value", field_ids);
            break;
        }
        default:
            break;
    }
}

std::optional<FileSampling> FileSampling::fromQuery(const SelectQueryInfo & query_info, const ContextPtr & context)
{
    if (!query_info.table_expression_modifiers && (!query_info.query || !query_info.query->as<ASTSelectQuery>()))
        return {};

    auto ratio = query_info.getSampleSizeRatio();
    if (!ratio)
        return {};

    if (!ratio->denominator || ratio->numerator > ratio->denominator)
        throw Exception(ErrorCodes::SAMPLING_NOT_SUPPORTED, "Parquet files support only fractional SAMPLE sizes between 0 and 1");
    if (query_info.getSampleOffsetRatio())
        throw Exception(ErrorCodes::SAMPLING_NOT_SUPPORTED, "Parquet files do not support SAMPLE with OFFSET");
    if (ratio->numerator == ratio->denominator)
        return {};

    /// Keep all bits of the parsed fraction until the division. Its numerator may itself have 128 bits.
    auto widen = [](ASTSampleRatio::BigNum value)
    {
        return (UInt256(static_cast<UInt64>(value >> 64)) << 64) | static_cast<UInt64>(value);
    };
    const auto threshold = static_cast<UInt64>((widen(ratio->numerator) << 64) / widen(ratio->denominator));
    return FileSampling{threshold, context->getSettingsRef()[Setting::use_parquet_row_group_sampling]};
}

FormatFilterInfo::FormatFilterInfo(
    std::shared_ptr<const ActionsDAG> filter_actions_dag_,
    const ContextPtr & context_,
    ColumnMapperPtr column_mapper_,
    FilterDAGInfoPtr row_level_filter_,
    PrewhereInfoPtr prewhere_info_,
    std::optional<FileSampling> sampling_)
    : filter_actions_dag(filter_actions_dag_)
    , context(context_)
    , row_level_filter(std::move(row_level_filter_))
    , prewhere_info(std::move(prewhere_info_))
    , column_mapper(column_mapper_)
    , sampling(sampling_)
{
    /// An unsampled row group says nothing about whether its rows match the predicate.
    if (!sampling && filter_actions_dag && context_->getSettingsRef()[Setting::use_query_condition_cache])
        condition_hash = computeConditionHash(*filter_actions_dag, prewhere_info, context_);
}

std::optional<size_t> FormatFilterInfo::computeConditionHash(
    const ActionsDAG & filter_actions_dag,
    const PrewhereInfoPtr & prewhere_info,
    const ContextPtr & context)
{
    /// PREWHERE runs before the row count this hash describes, so a row group PREWHERE empties looks
    /// like one the hashed condition rejected. A PREWHERE collected with the read's filters is inside
    /// `filter_actions_dag`, so the hash covers it; a join runtime filter is moved in afterwards.
    if (prewhere_info)
    {
        const auto * prewhere_node = prewhere_info->prewhere_actions.tryFindInOutputs(prewhere_info->prewhere_column_name);
        if (!prewhere_node || !VirtualColumnUtils::isDeterministic(prewhere_node))
            return {};
    }

    const auto & outputs = filter_actions_dag.getOutputs();
    if (outputs.size() != 1 || !VirtualColumnUtils::isDeterministic(outputs[0]))
        return {};

    const auto & settings = context->getSettingsRef();
    return queryConditionCacheHash(
        filter_actions_dag.getHash(),
        queryConditionCacheSettingsSalt(settings) ^ fileFormatPruningSettingsSalt(settings));
}

FormatFilterInfo::FormatFilterInfo() = default;

FormatFilterInfo::SetHashes FormatFilterInfo::getOrComputeSetHashes(
    const ColumnPtr & set_column, const String & hash_kind, const std::function<SetHashes()> & compute)
{
    std::shared_ptr<SetHashesEntry> entry;
    {
        std::lock_guard lock(set_hashes_mutex);
        auto & slot = set_hashes[std::make_pair(set_column.get(), hash_kind)];
        if (!slot)
        {
            slot = std::make_shared<SetHashesEntry>();
            slot->set_column = set_column;
        }
        entry = slot;
    }

    std::call_once(entry->computed, [&] { entry->hashes = compute(); });
    return entry->hashes;
}

bool FormatFilterInfo::hasFilter() const
{
    return filter_actions_dag || row_level_filter || prewhere_info || top_k_filter || sampling;
}

bool FormatFilterInfo::canTakeMinMaxFromStatistics(const DataTypePtr & type)
{
    const DataTypePtr nested = removeNullable(type);
    const WhichDataType which(nested);
    return !isBool(nested)
        && (which.isNativeInt() || which.isNativeUInt() || which.isDate() || which.isDate32() || which.isDateTime()
            || which.isDateTime64() || which.isDecimal());
}

namespace
{
    /// True if `base` already has a column that covers `name` - either `name` itself, or an
    /// ancestor of it (e.g. `t` covers subcolumn `t.a`). Requesting both the ancestor and the
    /// subcolumn from a format reader is redundant and some readers (e.g. Parquet's
    /// SchemaConverter) reject it as COLUMN_QUERIED_MORE_THAN_ONCE.
    bool isColumnCovered(const Block & base, const String & name)
    {
        if (base.has(name))
            return true;
        for (size_t pos = name.find('.'); pos != String::npos; pos = name.find('.', pos + 1))
            if (base.has(name.substr(0, pos)))
                return true;
        return false;
    }
}

Block FormatFilterInfo::buildKeyConditionInputs(
    Block base,
    const PrewhereInfoPtr & prewhere_info,
    const FilterDAGInfoPtr & row_level_filter)
{
    /// Inputs of PREWHERE and of a row-level filter are always storage columns, never subcolumns
    /// (e.g. `v.tag` next to `v` is a separate column), so match them by exact name.
    auto add_required = [&](const ActionsDAG & dag)
    {
        for (const auto & col : dag.getRequiredColumns())
            if (!base.has(col.name))
                base.insert({col.type->createColumn(), col.type, col.name});
    };
    if (row_level_filter)
        add_required(row_level_filter->actions);
    if (prewhere_info)
        add_required(prewhere_info->prewhere_actions);
    return base;
}

void FormatFilterInfo::initKeyConditionOnce(const Block & keys)
{
    std::call_once(
        init_flag,
        [&]
        {
            if (init_exception)
                std::rethrow_exception(copyMutableException(init_exception));

            try
            {
                Block all_inputs = buildKeyConditionInputs(keys, prewhere_info, row_level_filter);
                /// `row_level_filter`/`prewhere_info` are usually derived from `filter_actions_dag`
                /// (the WHERE clause) and so normally reference a superset of its columns, but that's
                /// not guaranteed - e.g. in the data lake schema-changed path they may be null while
                /// `filter_actions_dag` alone still drives spatial/row-group pruning. Make sure its
                /// required columns (e.g. the geometry column) end up in `additional_columns` too, or
                /// pruning code that looks the column up in the sample block silently no-ops.
                if (filter_actions_dag)
                    for (const auto & col : filter_actions_dag->getRequiredColumns())
                        if (!isColumnCovered(all_inputs, col.name))
                            all_inputs.insert({col.type->createColumn(), col.type, col.name});
                for (const auto & col : all_inputs)
                    if (!keys.has(col.name))
                        additional_columns.insert(col);

                if (!filter_actions_dag)
                    return;

                auto ctx = context.lock();
                if (!ctx)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Context has expired");

                ColumnsWithTypeAndName columns = all_inputs.getColumnsWithTypeAndName();
                Names names;
                names.reserve(columns.size());
                for (const auto & col : columns)
                    names.push_back(col.name);

                ActionsDAGWithInversionPushDown inverted_dag(filter_actions_dag->getOutputs().front(), ctx, /* boolean_context */ true);
                key_condition = std::make_shared<const KeyCondition>(
                    inverted_dag, ctx, names,
                    std::make_shared<ExpressionActions>(ActionsDAG(columns)));
            }
            catch (...)
            {
                /// Store the original as an immutable template that is only ever read
                /// (copied), and hand this caller a private copy too. Otherwise this
                /// thread would keep mutating the stored object (via `addMessage` up the
                /// stack) while a concurrent caller copies it here - a data race.
                init_exception = std::current_exception();
                std::rethrow_exception(copyMutableException(init_exception));
            }
        });
}

std::optional<std::shared_ptr<const KeyCondition>> FormatFilterInfo::tryGetJoinRuntimeFilterKeyCondition(const Block & keys)
{
    std::lock_guard lock(join_runtime_filter_mutex);
    if (join_runtime_filter_key_condition_built)
        return join_runtime_filter_key_condition;
    if (!join_runtime_filter_predicate)
        return nullptr;

    auto predicate = join_runtime_filter_predicate->tryGet();
    if (!predicate)
        return std::nullopt;

    join_runtime_filter_key_condition_built = true;
    auto ctx = context.lock();
    if (!*predicate || !ctx)
        return nullptr;

    ColumnsWithTypeAndName columns = keys.getColumnsWithTypeAndName();
    for (const auto & column : additional_columns)
        columns.push_back(column);

    /// The predicate reads each key as the type of the read step's output; KeyCondition would compare the statistics of
    /// a column of another type wrongly. Renamed, the column is unknown to the predicate, which then ignores that key.
    for (const auto * input : join_runtime_filter_predicate->getDescriptors()
            | std::views::transform(&RuntimeFilterIndexAnalysisDescriptor::getKeyInputs) | std::views::join)
    {
        auto it = std::ranges::find(columns, input->result_name, &ColumnWithTypeAndName::name);
        if (it != columns.end() && !it->type->equals(*input->result_type))
            it->name = "__join_runtime_filter_key_of_another_type_" + it->name;
    }

    Names names;
    names.reserve(columns.size());
    for (const auto & column : columns)
        names.push_back(column.name);

    ActionsDAGWithInversionPushDown inverted_dag((*predicate)->getOutputs().front(), ctx, /* boolean_context */ true);
    join_runtime_filter_key_condition = std::make_shared<const KeyCondition>(
        inverted_dag, ctx, names, std::make_shared<ExpressionActions>(ActionsDAG(columns)));
    return join_runtime_filter_key_condition;
}

std::shared_ptr<const KeyCondition> FormatFilterInfo::getPrewherePassCondition(const Block & keys)
{
    std::lock_guard lock(prewhere_pass_condition_mutex);
    if (prewhere_pass_condition_built)
        return prewhere_pass_condition;

    /// Without `need_filter` PREWHERE only computes columns, and a step that computes a column
    /// of the result has to run on every row.
    auto ctx = context.lock();
    const ActionsDAG::Node * filter_node = prewhere_info && prewhere_info->need_filter
        ? prewhere_info->prewhere_actions.tryFindInOutputs(prewhere_info->prewhere_column_name)
        : nullptr;

    std::shared_ptr<const KeyCondition> condition;
    if (ctx && filter_node)
    {
        ColumnsWithTypeAndName columns = keys.getColumnsWithTypeAndName();
        for (const auto & column : additional_columns)
            columns.push_back(column);

        Names names;
        DataTypes types;
        names.reserve(columns.size());
        types.reserve(columns.size());
        for (const auto & column : columns)
        {
            names.push_back(column.name);
            types.push_back(column.type);
        }

        ActionsDAGWithInversionPushDown inverted_dag(filter_node, ctx, /*boolean_context=*/ true);
        condition = std::make_shared<const KeyCondition>(
            inverted_dag, ctx, names, std::make_shared<ExpressionActions>(ActionsDAG(columns)),
            /*single_point_=*/ false, /*skip_analysis_=*/ false, /*require_ready_sets_=*/ true);

        /// A relaxed condition can tell that no row passes, but not that every row does,
        /// see `KeyCondition::isRelaxed`.
        if (condition->isRelaxed() || condition->mayClaimNestedNullOrNaN(types))
            condition = nullptr;
    }

    prewhere_pass_condition = std::move(condition);
    prewhere_pass_condition_built = true;
    return prewhere_pass_condition;
}

std::shared_ptr<AdaptivePrewhereStepOrder> FormatFilterInfo::getPrewhereStepOrder()
{
    std::lock_guard lock(prewhere_step_order_mutex);
    if (prewhere_step_order_built)
        return prewhere_step_order;

    if (auto ctx = context.lock())
        prewhere_step_order = AdaptivePrewhereStepOrder::create(prewhere_info, ctx->getSettingsRef());
    prewhere_step_order_built = true;
    return prewhere_step_order;
}

void FormatFilterInfo::sharePrewhereStepOrder(FormatFilterInfo & other)
{
    auto step_order = other.getPrewhereStepOrder();
    std::lock_guard lock(prewhere_step_order_mutex);
    prewhere_step_order = std::move(step_order);
    prewhere_step_order_built = true;
}

}
