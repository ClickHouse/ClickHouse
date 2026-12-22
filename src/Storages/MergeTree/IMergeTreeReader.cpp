#include <algorithm>
#include <cstddef>
#include <vector>
#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/MergeTreeReaderTextIndex.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#if CLICKHOUSE_CLOUD
#include <Storages/MergeTree/BorrowedMergeTreeDataPartInfoForReader.h>
#endif
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/Serializations/SerializationArray.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <DataTypes/Serializations/SerializationWrapper.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/escapeForFileName.h>
#include <Compression/CachedCompressedReadBuffer.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>
#include <Common/typeid_cast.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/getColumnFromBlock.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Databases/enableAllExperimentalSettings.h>


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool map_normalize_keys;
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace
{
    using OffsetColumns = std::map<std::string, ColumnPtr>;
}
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// Resolves a cross-type `Map` subcolumn (`key_<k>` / `exists_<k>`) read when a physical owner
/// column in a part has a different type (or timezone) from `requested_storage_type`.
/// Handles both direct columns (`m.exists_k`, `t.m.exists_k`) and collected `Nested` columns whose
/// leaf was renamed (`n.renamed.exists_k` while the part still holds flattened `n.m`): in the
/// renamed-Nested case, `part_subcolumn_name` begins with the old leaf name (`m.exists_k`), whereas
/// `requested_subcolumn_name` begins with the new leaf name (`renamed.exists_k`).
struct CrossTypeMapCastTarget
{
    String physical_nested_leaf; /// Non-empty only for collected `Nested` with leaf rename: extracts that leaf element from the physical `Nested` Tuple before casting.
    DataTypePtr cast_source_type;
    DataTypePtr cast_target_type;
    String extract_subcolumn_name;
};

/// Finds the longest tuple element name matching a prefix of `subcol` followed by `.`, returning
/// `(element_position, remaining_subcolumn_tail)`.
std::optional<std::pair<size_t, String>> findNestedTupleLeaf(const DataTypeTuple & tuple, const String & subcol)
{
    std::optional<size_t> best_pos;
    size_t best_len = 0;
    const auto & names = tuple.getElementNames();
    for (size_t i = 0; i < names.size(); ++i)
    {
        const auto & name = names[i];
        if (subcol.size() > name.size() && subcol.starts_with(name) && subcol[name.size()] == '.'
            && name.size() > best_len)
        {
            best_pos = i;
            best_len = name.size();
        }
    }
    if (!best_pos)
        return std::nullopt;
    return std::make_pair(*best_pos, subcol.substr(best_len + 1));
}

std::optional<CrossTypeMapCastTarget> resolveCrossTypeMapCastTarget(
    const DataTypePtr & physical_type,
    const DataTypePtr & requested_storage_type,
    const String & part_subcolumn_name,
    const String & requested_subcolumn_name)
{
    if (!physical_type || !requested_storage_type || part_subcolumn_name.empty())
        return std::nullopt;

    /// For `Nested` owners (both renamed and un-renamed flattened leaves), compare the physical
    /// leaf element's `Array(...)` type directly against the requested leaf element's `Array(...)`
    /// type so wide-part reads only deserialize that leaf instead of every sibling column of `n`.
    if (isNested(physical_type) && isNested(requested_storage_type))
    {
        const auto * part_array = typeid_cast<const DataTypeArray *>(physical_type.get());
        const auto * req_array = typeid_cast<const DataTypeArray *>(requested_storage_type.get());
        const auto * part_tuple = part_array ? typeid_cast<const DataTypeTuple *>(part_array->getNestedType().get()) : nullptr;
        const auto * req_tuple = req_array ? typeid_cast<const DataTypeTuple *>(req_array->getNestedType().get()) : nullptr;
        if (part_tuple && req_tuple)
        {
            auto part_leaf = findNestedTupleLeaf(*part_tuple, part_subcolumn_name);
            auto req_leaf = findNestedTupleLeaf(*req_tuple, requested_subcolumn_name);
            if (part_leaf && req_leaf)
            {
                if (part_leaf->second != req_leaf->second)
                    return std::nullopt;
                auto part_leaf_array_type = make_intrusive<DataTypeArray>(part_tuple->getElement(part_leaf->first));
                auto req_leaf_array_type = make_intrusive<DataTypeArray>(req_tuple->getElement(req_leaf->first));
                if (!isCrossTypeMapKeySubcolumn(part_leaf_array_type, req_leaf_array_type, req_leaf->second))
                    return std::nullopt;
                return CrossTypeMapCastTarget{
                    .physical_nested_leaf = part_tuple->getElementNames()[part_leaf->first],
                    .cast_source_type = std::move(part_leaf_array_type),
                    .cast_target_type = std::move(req_leaf_array_type),
                    .extract_subcolumn_name = std::move(req_leaf->second),
                };
            }
            if (part_subcolumn_name != requested_subcolumn_name)
                return std::nullopt;
        }
    }

    if (part_subcolumn_name != requested_subcolumn_name)
        return std::nullopt;

    if (!isCrossTypeMapKeySubcolumn(physical_type, requested_storage_type, requested_subcolumn_name))
        return std::nullopt;
    return CrossTypeMapCastTarget{
        .physical_nested_leaf = {},
        .cast_source_type = physical_type,
        .cast_target_type = requested_storage_type,
        .extract_subcolumn_name = requested_subcolumn_name,
    };
}

ColumnPtr extractCrossTypeMapSubcolumnFromPhysical(
    const CrossTypeMapCastTarget & target,
    const DataTypePtr & physical_type,
    ColumnPtr physical_column)
{
    ColumnPtr source_col = std::move(physical_column);
    if (!target.physical_nested_leaf.empty())
        source_col = physical_type->getSubcolumn(target.physical_nested_leaf, source_col);
    return extractCrossTypeMapSubcolumn(
        source_col, target.cast_source_type, target.cast_target_type, target.extract_subcolumn_name)->convertToFullColumnIfConst();
}

/// Reads a physical `Map` / `Tuple` column in a part whose type differs from the current storage
/// metadata, casts the physical owner to `requested_storage_type`, and extracts `key_<k>` or
/// `exists_<k>` directly into a column of the requested scalar subcolumn type.
class SerializationMapCastLookup final : public SerializationWrapper
{
public:
    SerializationMapCastLookup(
        const SerializationPtr & result_serialization_,
        const SerializationPtr & physical_serialization_,
        DataTypePtr physical_type_,
        CrossTypeMapCastTarget cast_target_,
        DataTypePtr full_column_type_,
        String full_column_nested_leaf_)
        : SerializationWrapper(result_serialization_)
        , physical_serialization(physical_serialization_)
        , physical_type(std::move(physical_type_))
        , cast_target(std::move(cast_target_))
        , full_column_type(std::move(full_column_type_))
        , full_column_nested_leaf(std::move(full_column_nested_leaf_))
    {
    }

    ColumnPtr extractFromFullColumn(ColumnPtr full_column) const
    {
        CrossTypeMapCastTarget full_target = cast_target;
        full_target.physical_nested_leaf = full_column_nested_leaf;
        return extractCrossTypeMapSubcolumnFromPhysical(full_target, full_column_type, std::move(full_column));
    }

    KindStack getKindStack() const override { return {Kind::DEFAULT}; }
    bool supportsPooling() const override { return false; }
    MutableColumnPtr createColumnForDeserialization(const IDataType & type) const override { return type.createColumn(); }

    void enumerateStreams(
        EnumerateStreamsSettings & settings,
        const StreamCallback & callback,
        const SubstreamData & data) const override
    {
        auto next_data = SubstreamData(physical_serialization)
            .withType(physical_type)
            .withDeserializeState(data.deserialize_state);
        physical_serialization->enumerateStreams(settings, callback, next_data);
    }

    void serializeBinaryBulkStatePrefix(const IColumn &, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStatePrefix is not implemented for SerializationMapCastLookup");
    }

    void serializeBinaryBulkWithMultipleStreams(const IColumn &, size_t, size_t, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkWithMultipleStreams is not implemented for SerializationMapCastLookup");
    }

    void serializeBinaryBulkStateSuffix(SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStateSuffix is not implemented for SerializationMapCastLookup");
    }

    void deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsDeserializeStatesCache * cache) const override
    {
        physical_serialization->deserializeBinaryBulkStatePrefix(settings, state, cache);
    }

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override
    {
        auto temp_col = physical_type->createColumn(*physical_serialization);
        physical_serialization->deserializeBinaryBulkWithMultipleStreams(*temp_col, limit, settings, state, cache);
        if (temp_col->empty())
            return;
        auto subcolumn = extractCrossTypeMapSubcolumnFromPhysical(cast_target, physical_type, std::move(temp_col));
        column.insertRangeFrom(*subcolumn, 0, subcolumn->size());
    }

private:
    SerializationPtr physical_serialization;
    DataTypePtr physical_type;
    CrossTypeMapCastTarget cast_target;
    DataTypePtr full_column_type;
    String full_column_nested_leaf;
};

}

IMergeTreeReader::IMergeTreeReader(
    MergeTreeDataPartInfoForReaderPtr data_part_info_for_read_,
    const NamesAndTypesList & columns_,
    const VirtualFields & virtual_fields_,
    const StorageSnapshotPtr & storage_snapshot_,
    const MergeTreeSettingsPtr & storage_settings_,
    UncompressedCache * uncompressed_cache_,
    ColumnsCache * columns_cache_,
    MarkCache * mark_cache_,
    const MarkRanges & all_mark_ranges_,
    const MergeTreeReaderSettings & settings_,
    const ValueSizeMap & avg_value_size_hints_)
    : data_part_info_for_read(data_part_info_for_read_)
    , avg_value_size_hints(avg_value_size_hints_)
    , part_columns(data_part_info_for_read->isWidePart()
        ? data_part_info_for_read->getColumnsDescriptionWithCollectedNested()
        : data_part_info_for_read->getColumnsDescription())
    , uncompressed_cache(uncompressed_cache_)
    , columns_cache(columns_cache_)
    , mark_cache(mark_cache_)
    , settings(settings_)
    , storage_settings(storage_settings_)
    , storage_snapshot(storage_snapshot_)
    , all_mark_ranges(all_mark_ranges_)
    , last_mark_to_read(getLastMark(all_mark_ranges_))
    , alter_conversions(data_part_info_for_read->getAlterConversions())
    , original_requested_columns(columns_)
    , converted_requested_columns((*storage_settings_)[MergeTreeSetting::share_nested_offsets]
        ? Nested::convertToSubcolumns(columns_)
        : columns_)
    , virtual_fields(virtual_fields_)
{
    /// Check the memory consumption before doing all the heavy-lifting such as
    /// initializing buffers, reading marks, etc. Maybe that's not needed?
    CurrentMemoryTracker::check();

    columns_to_read.reserve(getColumns().size());
    serializations.reserve(getColumns().size());

    if (data_part_info_for_read->isWidePart())
    {
        for (auto original = original_requested_columns.begin(), converted = converted_requested_columns.begin();
             original != original_requested_columns.end() && converted != converted_requested_columns.end();
             ++original, ++converted)
        {
            if (converted->getNameInStorage() != original->getNameInStorage())
                nested_leaf_of_converted_column.emplace(converted->name, original->getNameInStorage());
        }
    }

    const bool share_nested_offsets_setting = (*storage_settings)[MergeTreeSetting::share_nested_offsets];
    for (const auto & column : getColumns())
    {
        auto column_and_serialization_in_part = getColumnAndSerializationInPart(column);
        const auto & column_to_read = columns_to_read.emplace_back(std::move(column_and_serialization_in_part.column));
        auto & serialization = column_and_serialization_in_part.serialization;

        /// DROP/CLEAR invalidates both the physical and the current name; such a column is not filled from the marker.
        const bool dropped = alter_conversions
            && (alter_conversions->isColumnDropped(column_to_read.getNameInStorage(), share_nested_offsets_setting)
                || alter_conversions->isColumnDropped(column.getNameInStorage(), share_nested_offsets_setting));
        if (column_and_serialization_in_part.frozen && !dropped)
        {
            /// The subcolumn is taken from one row, so the whole frozen type is never materialized. A marker stands for
            /// `insert(getDefault())`, the value the writer checks before skipping; for `JSON` it differs from
            /// `createColumnConstWithDefaultValue`.
            const auto & frozen_type = column_to_read.getTypeInStorage();
            auto default_value = frozen_type->createColumn();
            default_value->insert(frozen_type->getDefault());
            ColumnPtr default_row = std::move(default_value);
            if (column_to_read.isSubcolumn())
            {
                if (isCrossTypeMapKeySubcolumn(frozen_type, column.getTypeInStorage(), column_to_read.getSubcolumnName()))
                {
                    default_row = castColumn({default_row, frozen_type, ""}, column.getTypeInStorage());
                    default_row = column.getTypeInStorage()->getSubcolumn(column_to_read.getSubcolumnName(), default_row);
                }
                else
                    default_row = frozen_type->getSubcolumn(column_to_read.getSubcolumnName(), default_row);
            }
            frozen_columns.push_back(
                {columns_to_read.size() - 1, column.getNameInStorage(), column.isSubcolumn(), default_row->convertToFullColumnIfConst(), isOncePerBlockSubcolumn(column_to_read)});
        }

        if (data_part_info_for_read->isCompactPart()
            && !data_part_info_for_read->getIndexGranularityInfo().mark_type.with_substreams)
        {
            auto it = serializations_of_full_columns.find(column_to_read.getNameInStorage());
            if (it == serializations_of_full_columns.end())
            {
                NameAndTypePair requested_column_in_storage{column.getNameInStorage(), column.getTypeInStorage()};
                it = serializations_of_full_columns.emplace(
                    column_to_read.getNameInStorage(),
                    column.isSubcolumn() ? getSerializationInPart(requested_column_in_storage) : serialization).first;
            }
            serializations.emplace_back(column.isSubcolumn() ? std::move(serialization) : it->second);
        }
        else
            serializations.emplace_back(std::move(serialization));
    }

    /// On-fly `UPDATE` and `DELETE` mutations are executed as steps ahead of PREWHERE, and their
    /// expressions (assignments and `WHERE` conditions) may read any column, so they would observe
    /// the substituted empty strings of the rows that PREWHERE rejects afterwards: for example,
    /// a pending `DELETE WHERE throwIf(empty(s)) = 0` would start throwing. Read the values in full then.
    const bool has_mutations_on_fly = alter_conversions && alter_conversions->hasMutations();

    /// The columns read from the part may be written to the columns cache and then served to other
    /// queries, which must not see the substituted empty strings. Read the values in full then.
    /// The readers of wide and compact parts write to the cache, but only for the parts the cache can hold
    /// (see `initColumnsCache` and `IMergeTreeDataPart::mayStoreColumnsInColumnsCache`).
    const bool may_write_to_columns_cache = columns_cache && settings.enable_columns_cache_writes
        && canUseColumnsCacheForPart(data_part_info_for_read->getTableUUID());

    if (settings.string_value_filters && !settings.string_value_filters->empty() && !has_mutations_on_fly && !may_write_to_columns_cache)
    {
        /// Count how many requested columns read from each storage column
        /// (e.g. a column requested together with its subcolumn).
        std::unordered_map<String, size_t> storage_column_use_count;
        for (const auto & column : getColumns())
            ++storage_column_use_count[column.getNameInStorage()];

        size_t pos = 0;
        for (const auto & column : getColumns())
        {
            size_t current_pos = pos++;

            /// Only full String and Nullable(String) columns are supported.
            if (column.isSubcolumn() || !isString(removeNullable(column.type)))
                continue;

            auto it = settings.string_value_filters->find(column.name);
            if (it == settings.string_value_filters->end())
                continue;

            /// If some other requested column reads from the same storage column (e.g. the `.size` subcolumn),
            /// the deserialized data may be shared between them through caches, so the values must be read in full.
            if (storage_column_use_count[column.getNameInStorage()] > 1)
                continue;

            /// If the column is overwritten by an on-fly mutation, PREWHERE is evaluated
            /// on the values computed by the mutation expression, not on the stored values,
            /// so the stored values must be read in full.
            if (alter_conversions && alter_conversions->getAllUpdatedColumns().contains(column.name))
                continue;

            /// Only the plain serialization reads values one by one and supports filtering.
            if (serializations[current_pos]->getKindStack() != ISerialization::KindStack{ISerialization::Kind::DEFAULT})
                continue;

            /// The key is the name in the part: it may differ from the requested name
            /// when the column is affected by a pending RENAME.
            string_value_filters_by_part_column_name.emplace(columns_to_read[current_pos].name, it->second);
        }
    }
}

StringValueFilterPtr IMergeTreeReader::getStringValueFilter(const NameAndTypePair & column_in_part) const
{
    if (string_value_filters_by_part_column_name.empty())
        return nullptr;

    auto it = string_value_filters_by_part_column_name.find(column_in_part.name);
    if (it == string_value_filters_by_part_column_name.end())
        return nullptr;

    return it->second;
}

const ValueSizeMap & IMergeTreeReader::getAvgValueSizeHints() const
{
    return avg_value_size_hints;
}

bool IMergeTreeReader::isColumnDroppedByPendingMutation(size_t pos) const
{
    /// Projection parts use a fake data_version of 0 (FAKE_RESULT_PART_FOR_PROJECTION),
    /// which causes all mutations to appear as "pending" even if the parent part
    /// has already had them applied. Skip the dropped-column check for projection parts
    /// to avoid incorrectly discarding valid column data during projection merges.
    /// This is consistent with `injectRequiredColumns` in MergeTreeBlockReadUtils.cpp
    /// which also skips alter_conversions for projection parts.
    if (data_part_info_for_read->isProjectionPart())
        return false;

    bool share_nested = (*storage_settings)[MergeTreeSetting::share_nested_offsets];
    return alter_conversions && alter_conversions->isColumnDropped(columns_to_read[pos].getNameInStorage(), share_nested);
}

bool IMergeTreeReader::isSystemColumnInvalidated(size_t pos) const
{
    return data_part_info_for_read->isSystemColumnInvalidated(columns_to_read[pos].getNameInStorage());
}

void IMergeTreeReader::fillVirtualColumns(Columns & columns, size_t rows) const
{
    chassert(columns.size() == getColumns().size());

    const auto * loaded_part_info = typeid_cast<const LoadedMergeTreeDataPartInfoForReader *>(data_part_info_for_read.get());
    bool is_borrowed = false;
#if CLICKHOUSE_CLOUD
    is_borrowed = typeid_cast<const BorrowedMergeTreeDataPartInfoForReader *>(data_part_info_for_read.get()) != nullptr;
#endif
    if (!loaded_part_info && !is_borrowed)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Filling of virtual columns is supported only for LoadedMergeTreeDataPartInfoForReader");

    const auto & storage_columns = storage_snapshot->metadata->columns;
    const auto & virtual_columns = storage_snapshot->metadata->virtuals;

    auto it = getColumns().begin();
    for (size_t pos = 0; pos < columns.size(); ++pos, ++it)
    {
        if (columns[pos] || storage_columns.has(it->name))
            continue;

        auto virtual_column = virtual_columns.tryGet(it->name, VirtualsKind::All, VirtualsMaterializationPlace::Reader);
        if (!virtual_column)
            continue;

        if (!it->type->equals(*virtual_column->type))
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Data type for virtual column {} mismatched. Requested type: {}, virtual column type: {}",
                it->name, it->type->getName(), virtual_column->type->getName());
        }

        if (MergeTreeRangeReader::virtuals_to_fill.contains(it->name))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Virtual column {} must be filled by range reader", it->name);

        /// Virtual columns for text index are filled in another place.
        if (isTextIndexVirtualColumn(it->name))
            continue;

        if (virtual_columns.getDefault(it->name))
            continue;

        Field field;
        if (auto field_it = virtual_fields.find(it->name); field_it != virtual_fields.end())
            field = field_it->second;
        else if (loaded_part_info)
            field = getFieldForConstVirtualColumn(it->name, *loaded_part_info->getDataPart());
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Virtual column {} is not supported for this part", it->name);

        columns[pos] = virtual_column->type->createColumnConst(rows, field)->convertToFullColumnIfConst();
    }
}

void IMergeTreeReader::fillMissingColumns(
    Columns & res_columns, bool & should_evaluate_missing_defaults, size_t num_rows,
    const NameSet & previous_step_columns) const
{
    try
    {
        for (const auto & frozen : frozen_columns)
        {
            if (res_columns[frozen.index])
                continue;

            /// A subcolumn whose parent a previous step produced is derived from it by `evaluateMissingDefaults`.
            if (frozen.is_subcolumn && previous_step_columns.contains(frozen.name_in_storage))
                continue;

            /// The distinct-paths subcolumn of a `JSON` column holds the paths in the first row of a block and nothing in the
            /// other rows; `distinctJSONPaths` would otherwise process the paths once per row.
            res_columns[frozen.index] = frozen.once_per_block
                ? frozen.default_row->cloneResized(num_rows)
                : ColumnConst::create(frozen.default_row, num_rows)->convertToFullColumnIfConst();
        }

        /// Do a quick check to see if doing any work is necessary to begin with. The frozen columns are filled before it:
        /// when they were all that was missing, the generic filler is skipped, as it walks the streams of every available
        /// array column to collect their offsets.
        size_t num_columns_to_read = res_columns.size();
        bool missing = false;
        auto requested_column = converted_requested_columns.begin();
        for (size_t i = 0; i < num_columns_to_read; i++, requested_column++)
        {
            if (!res_columns[i] || partially_read_columns.contains(requested_column->name))
            {
                missing = true;
                break;
            }
        }

        if (!missing)
        {
            should_evaluate_missing_defaults = false;
        }
        else
        {
            NamesAndTypesList available_columns(columns_to_read.begin(), columns_to_read.end());

            NameSet frozen_column_names;
            for (const auto & frozen : frozen_columns)
                frozen_column_names.insert(frozen.name_in_storage);

            const bool share_nested = (*storage_settings)[MergeTreeSetting::share_nested_offsets];
            DB::fillMissingColumns(
                res_columns,
                num_rows,
                converted_requested_columns,
                share_nested
                ? Nested::convertToSubcolumns(available_columns)
                : available_columns,
                partially_read_columns,
                storage_snapshot,
                frozen_column_names,
                share_nested,
                previous_step_columns);

            should_evaluate_missing_defaults
                = std::any_of(res_columns.begin(), res_columns.end(), [](const auto & column) { return column == nullptr; });
        }
    }
    catch (Exception & e)
    {
        /// Better diagnostics.
        const auto & part_storage = data_part_info_for_read->getDataPartStorage();
        e.addMessage(
            "(while reading from part " + part_storage->getFullPath()
            + " located on disk " + part_storage->getDiskName()
            + " of type " + part_storage->getDiskType() + ")");
        throw;
    }
}

bool IMergeTreeReader::mayEvaluateMissingDefaults() const
{
    if (!may_evaluate_missing_defaults)
        may_evaluate_missing_defaults = std::ranges::any_of(converted_requested_columns, [&](const NameAndTypePair & column)
        {
            return mayLeaveColumnToMissingDefaults(storage_snapshot, column);
        });
    return *may_evaluate_missing_defaults;
}

ContextPtr IMergeTreeReader::createContextForDefaultExpressions() const
{
    auto context_copy = Context::createCopy(data_part_info_for_read->getContext());
    /// Default/materialized expressions may contain experimental or suspicious types that can be
    /// disabled in the current context. We must not perform any checks during reads from existing tables.
    enableAllExperimentalSettings(context_copy);
    return context_copy;
}

ColumnsDescription IMergeTreeReader::buildCombinedColumnsForDefaultExpressions() const
{
    auto combined_columns = storage_snapshot->metadata->getColumns();
    if (!storage_snapshot->metadata->virtuals.empty())
    {
        for (const auto & virtual_column : storage_snapshot->metadata->virtuals)
            if (virtual_column.default_desc.expression)
                combined_columns.add(virtual_column);
    }
    return combined_columns;
}

void IMergeTreeReader::evaluateMissingDefaults(Block additional_columns, Columns & res_columns) const
{
    try
    {
        size_t num_columns = original_requested_columns.size();

        if (res_columns.size() != num_columns)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "invalid number of columns passed to MergeTreeReader::fillMissingColumns. "
                            "Expected {}, got {}", num_columns, res_columns.size());

        NameSet full_requested_columns_set;
        NamesAndTypesList full_requested_columns;

        /// Convert columns list to block. And convert subcolumns to full columns.
        /// Defaults should be executed on full columns to get correct values for subcolumns.
        /// TODO: rewrite with columns interface. It will be possible after changes in ExpressionActions.

        auto it = original_requested_columns.begin();
        for (size_t pos = 0; pos < num_columns; ++pos, ++it)
        {
            if (res_columns[pos])
            {
                /// If column is already read, request it as is.
                if (full_requested_columns_set.emplace(it->name).second)
                    full_requested_columns.emplace_back(it->name, it->type);

                additional_columns.insert({res_columns[pos], it->type, it->name});
            }
            else
            {
                /// If column or subcolumn is missed, request full column for correct evaluation of defaults of subcolumns.
                auto name_in_storage = it->getNameInStorage();
                if (full_requested_columns_set.emplace(name_in_storage).second)
                    full_requested_columns.emplace_back(name_in_storage, it->getTypeInStorage());
            }
        }

        auto context_copy = createContextForDefaultExpressions();
        auto combined_columns = buildCombinedColumnsForDefaultExpressions();
        const bool normalize_map_keys = (*storage_settings)[MergeTreeSetting::map_normalize_keys]
            && !data_part_info_for_read->getPartInfo().isPatch();

        auto dag = DB::evaluateMissingDefaults(
            additional_columns,
            full_requested_columns,
            combined_columns,
            context_copy,
            /*save_unneeded_columns=*/ true,
            /*null_as_default=*/ false,
            normalize_map_keys);

        if (dag)
        {
            /// When `map_normalize_keys` is enabled on a table that still has un-normalized
            /// legacy parts (or a column whose physical `Map` type was lazily converted on read),
            /// normalize any already-present physical `Map` columns consumed directly or through a
            /// subcolumn (e.g. `m.keys`, `m.values`, `m.size0`, `m.key_<k>`, `m.exists_<k>`) by
            /// the default/materialized DAG on a temporary copy, and re-extract those subcolumns
            /// from the normalized parent so `DEFAULT`/`MATERIALIZED` expressions evaluate against
            /// the canonical normalized keys (matching `INSERT`, `MATERIALIZE COLUMN`, and
            /// post-merge parts) without altering already-read `res_columns` in place.
            if (normalize_map_keys)
            {
                NameSet parents_to_normalize;
                std::vector<NameAndTypePair> subcolumns_to_extract;
                NameSet subcolumns_to_extract_names;
                for (const auto & input_name : dag->getRequiredColumnsNames())
                {
                    auto col_in_storage = combined_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, input_name);
                    if (!col_in_storage || !DataTypeMap::hasNormalizableMaps(*col_in_storage->getTypeInStorage()))
                        continue;

                    parents_to_normalize.insert(col_in_storage->getNameInStorage());
                    if (col_in_storage->isSubcolumn() && subcolumns_to_extract_names.insert(input_name).second)
                        subcolumns_to_extract.push_back(*col_in_storage);
                }

                for (auto & col : additional_columns)
                {
                    if (!parents_to_normalize.contains(col.name))
                        continue;
                    if (DataTypeMap::hasNormalizableMaps(*col.type))
                        col.column = normalizeMapColumnKeys(col.column, *col.type);
                }

                for (const auto & subcol : subcolumns_to_extract)
                {
                    const auto * parent_in_block = additional_columns.findByName(subcol.getNameInStorage());
                    if (!parent_in_block)
                        continue;

                    DataTypePtr expected_type;
                    if (const auto * existing = additional_columns.findByName(subcol.name))
                        expected_type = existing->type;
                    else if (auto inferred = parent_in_block->type->tryGetSubcolumnType(subcol.getSubcolumnName()))
                        expected_type = std::move(inferred);
                    else
                        expected_type = subcol.type;

                    NameAndTypePair target_subcol(
                        subcol.getNameInStorage(), subcol.getSubcolumnName(), parent_in_block->type, expected_type);
                    if (auto extracted = tryGetSubcolumnFromBlock(additional_columns, parent_in_block->type, target_subcol))
                    {
                        if (additional_columns.has(subcol.name))
                            additional_columns.getByName(subcol.name).column = std::move(extracted);
                        else
                            additional_columns.insert({extracted, expected_type, subcol.name});
                    }
                }
            }
            dag->addMaterializingOutputActions(/*materialize_sparse=*/ false);
            auto actions = std::make_shared<ExpressionActions>(
                std::move(*dag),
                ExpressionActionsSettings(context_copy->getSettingsRef()));
            actions->execute(additional_columns);
        }
        /// Move columns from block.
        it = original_requested_columns.begin();
        for (size_t pos = 0; pos < num_columns; ++pos, ++it)
        {
            if (res_columns[pos])
                continue;

            if (additional_columns.has(it->name))
            {
                res_columns[pos] = additional_columns.getByName(it->name).column;
                continue;
            }

            auto name_in_storage = it->getNameInStorage();

            if (it->isSubcolumn())
            {
                /// The parent may still be in its pre-`ALTER MODIFY` type here (an earlier on-fly step
                /// is not converted by performRequiredConversions); tryGetSubcolumnFromBlock casts it
                /// to the storage type before extracting.
                res_columns[pos] = tryGetSubcolumnFromBlock(additional_columns, it->getTypeInStorage(), *it);
                if (!res_columns[pos])
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Subcolumn {} of type {} cannot be extracted from a column in memory",
                        it->getSubcolumnName(), it->getTypeInStorage()->getName());
            }
            else
            {
                res_columns[pos] = additional_columns.getByName(name_in_storage).column;
            }
        }
    }
    catch (Exception & e)
    {
        /// Better diagnostics.
        const auto & part_storage = data_part_info_for_read->getDataPartStorage();
        e.addMessage(
            "(while reading from part " + part_storage->getFullPath()
            + " located on disk " + part_storage->getDiskName()
            + " of type " + part_storage->getDiskType() + ")");
        throw;
    }
}

bool IMergeTreeReader::isSubcolumnOffsetsOfNested(const String & name_in_storage, const NameAndTypePair & required_column) const
{
    if (!(*storage_settings)[MergeTreeSetting::share_nested_offsets])
        return false;

    /// We cannot read separate subcolumn with offsets from compact parts.
    if (!data_part_info_for_read->isWidePart() || !SerializationArray::isTopLevelArraySizesSubcolumn(required_column))
        return false;

    auto split = Nested::splitName(name_in_storage);
    if (split.second.empty())
        return false;

    auto nested_column = part_columns.tryGetColumn(GetColumnsOptions::All, split.first);
    if (!nested_column || !isNested(nested_column->type))
        return false;

    /// A column named `size0` takes the name of the shared array sizes. Read under any other name, they would be consumed
    /// once per reader of the shared stream. Only a table attached with such a column has one, see `MergeTreeData`.
    const auto & member_names = typeid_cast<const DataTypeNestedCustomName &>(*nested_column->type->getCustomName()).getNames();
    if (std::ranges::find(member_names, "size0") != member_names.end())
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Cannot read '{}': column '{}' is named like the array sizes the columns of Nested '{}' share, rename it",
            required_column.name, Nested::concatenateName(split.first, "size0"), split.first);

    return true;
}

bool IMergeTreeReader::isNameOfNestedOffsetsTaken(const String & nested_name, const String & subcolumn_name) const
{
    auto shared_offsets_name = Nested::concatenateName(nested_name, subcolumn_name);
    return part_columns.has(shared_offsets_name) || storage_snapshot->metadata->getColumns().has(shared_offsets_name);
}

String IMergeTreeReader::getNameOfSubstreamsCache(const NameAndTypePair & column_in_part) const
{
    if (column_in_part.isSubcolumn())
    {
        auto name_in_storage = column_in_part.getNameInStorage();
        if (isSubcolumnOffsetsOfNested(name_in_storage, column_in_part))
            return Nested::splitName(name_in_storage).first;
        return name_in_storage;
    }

    return column_in_part.getNameInStorage();
}

String IMergeTreeReader::getColumnNameInPart(const NameAndTypePair & required_column) const
{
    auto name_pair = getStorageAndSubcolumnNameInPart(required_column);
    return Nested::concatenateName(name_pair.first, name_pair.second);
}

namespace
{

/// The length of the name of the leaf of the `Nested` column that @required_column, requested as its subcolumn, is read
/// from: the leaf name may itself contain dots (`n.b.c` is the leaf `b.c` of `n`, see `Nested::splitName`), and it may be
/// followed by a real subcolumn of the leaf (`.size0`, `.null`), so the leaf is found among the elements of the `Nested`
/// type in the current metadata. The longest matching element wins: the leaves `x` and `x.y` may coexist, and a read of
/// `x.y` must not be taken for the subcolumn `y` of the leaf `x`.
/// But when the column was requested from the table as a subcolumn of the leaf, @leaf_in_storage is the name of the leaf
/// (`n.x` for `n.x.y.z` requested as the subcolumn `y.z` of `n.x`), and it is the leaf even if the longer leaf `x.y` is
/// requested as well: the table resolved the name to the column `n.x`.
std::optional<size_t> getNestedLeafLength(const NameAndTypePair & required_column, const String * leaf_in_storage)
{
    const auto & subcolumn_name = required_column.getSubcolumnName();

    if (leaf_in_storage)
    {
        auto [nested_name, leaf_name] = Nested::splitName(*leaf_in_storage);
        if (nested_name == required_column.getNameInStorage() && !leaf_name.empty() && subcolumn_name.starts_with(leaf_name)
            && (subcolumn_name.size() == leaf_name.size() || subcolumn_name[leaf_name.size()] == '.'))
            return leaf_name.size();
    }

    const auto & nested_names = typeid_cast<const DataTypeNestedCustomName &>(*required_column.getTypeInStorage()->getCustomName()).getNames();

    std::optional<size_t> leaf_length;
    for (const auto & element_name : nested_names)
    {
        bool is_prefix = subcolumn_name.starts_with(element_name)
            && (subcolumn_name.size() == element_name.size() || subcolumn_name[element_name.size()] == '.');

        if (is_prefix && (!leaf_length || element_name.size() > *leaf_length))
            leaf_length = element_name.size();
    }
    return leaf_length;
}

}

std::pair<String, String> IMergeTreeReader::getStorageAndSubcolumnNameInPart(
    const NameAndTypePair & required_column, std::optional<String> * nested_leaf_in_part) const
{
    auto name_in_storage = required_column.getNameInStorage();
    auto subcolumn_name = required_column.getSubcolumnName();

    if (nested_leaf_in_part)
        nested_leaf_in_part->reset();

    const String * leaf_in_storage = nullptr;
    if (auto it = nested_leaf_of_converted_column.find(required_column.name); it != nested_leaf_of_converted_column.end())
        leaf_in_storage = &it->second;

    if (alter_conversions->isColumnRenamed(name_in_storage))
    {
        name_in_storage = alter_conversions->getColumnOldName(name_in_storage);

        if (nested_leaf_in_part && !subcolumn_name.empty() && isNested(required_column.getTypeInStorage()))
        {
            if (auto leaf_length = getNestedLeafLength(required_column, leaf_in_storage))
                *nested_leaf_in_part = Nested::concatenateName(name_in_storage, subcolumn_name.substr(0, *leaf_length));
        }
    }
    else if (!subcolumn_name.empty() && isNested(required_column.getTypeInStorage()))
    {
        /** A leaf of a Nested column is requested as a subcolumn of its parent (`n.z` becomes the
          * subcolumn `z` of `n`, see `Nested::convertToSubcolumns`), while a pending rename of that
          * leaf is recorded under the flattened name `n.z`. The lookup above asks for the parent and
          * misses it, so the part is searched for a column that only exists there under its old name
          * and the values are read as defaults while the mutation is pending.
          * The leaf `x` must not be taken for the leaf `x.y` (see `getNestedLeafLength`), as it could have a
          * pending rename of its own.
          */
        auto leaf_length = getNestedLeafLength(required_column, leaf_in_storage);
        if (leaf_length)
        {
            auto leaf_name = Nested::concatenateName(name_in_storage, subcolumn_name.substr(0, *leaf_length));
            if (nested_leaf_in_part)
                *nested_leaf_in_part = leaf_name;

            if (alter_conversions->isColumnRenamed(leaf_name))
            {
                /// A rename cannot move a leaf to another Nested column, so the parent stays the same.
                auto old_leaf_split = Nested::splitName(alter_conversions->getColumnOldName(leaf_name));
                auto leaf_subcolumn_name = *leaf_length < subcolumn_name.size() ? subcolumn_name.substr(*leaf_length + 1) : String{};

                name_in_storage = old_leaf_split.first;
                subcolumn_name = Nested::concatenateName(old_leaf_split.second, leaf_subcolumn_name);
                if (nested_leaf_in_part)
                    *nested_leaf_in_part = Nested::concatenateName(old_leaf_split.first, old_leaf_split.second);
            }
        }
    }

    /// A special case when we read subcolumn of shared offsets of Nested.
    /// E.g. instead of requested column "n.arr1.size0" we must read column "n.size0" from disk.
    ///
    /// The shared sizes are read under the name `n.size0`, which a column of the table can have as well (a column
    /// `n.size0` next to the flattened columns `n.x` and `n.y`). The reader tells the columns it reads apart by name,
    /// so the sizes would be answered with that column: `length(n.x)`, rewritten into the subcolumn `n.x.size0`,
    /// returned the values of the column `n.size0`. The sizes are then read as the subcolumn of `n.x` itself.
    /// It is the same stream, read once for all the columns of `n`, see `getNameOfSubstreamsCache`.
    if (isSubcolumnOffsetsOfNested(name_in_storage, required_column))
    {
        auto nested_name = Nested::splitName(name_in_storage).first;
        if (!isNameOfNestedOffsetsTaken(nested_name, subcolumn_name))
            name_in_storage = nested_name;
    }

    return {name_in_storage, subcolumn_name};
}

bool IMergeTreeReader::isCrossTypeMapCastSubcolumn(size_t pos) const
{
    return pos < serializations.size() && typeid_cast<const SerializationMapCastLookup *>(serializations[pos].get()) != nullptr;
}

ColumnPtr IMergeTreeReader::extractCrossTypeMapCastSubcolumn(size_t pos, ColumnPtr physical_column) const
{
    const auto & cast_ser = assert_cast<const SerializationMapCastLookup &>(*serializations[pos]);
    return cast_ser.extractFromFullColumn(std::move(physical_column));
}

std::optional<NameAndTypePair> IMergeTreeReader::tryGetColumnInPart(
    const String & name_in_storage,
    const String & subcolumn_name,
    bool requested_as_nested,
    const std::optional<String> & nested_leaf_in_part) const
{
    auto name_in_part = Nested::concatenateName(name_in_storage, subcolumn_name);
    const auto & stored_columns = data_part_info_for_read->getColumnsDescription();

    /// The lookup goes through subcolumns because for a wide part the flattened columns of a `Nested` column are
    /// collected back into one column, whose subcolumns they become. A column of the table must not be answered that
    /// way by another column: a column named like a subcolumn of another column (`a.size0` next to an `Array` column
    /// `a`, created by `CREATE TABLE` or added by an older version) may be missing from a part, which then holds the
    /// subcolumn of the other column under its name. The column's default belongs there, not the sizes of `a`.
    bool is_missing = false;
    if (subcolumn_name.empty())
    {
        /// A column of the part that is not a collected `Nested` column is stored under its name, so the lookup
        /// in the stored columns is not needed. This is the common case, see `tryGetColumnOfPartForTable`.
        if (auto column_in_part = part_columns.tryGetPhysical(name_in_part); column_in_part && !isNested(column_in_part->type))
            return column_in_part;

        is_missing = !stored_columns.hasPhysical(name_in_part);
    }
    else if (!stored_columns.hasPhysical(name_in_part))
    {
        /// For the same reason a subcolumn is read only from the column that holds it in the table: a part that does
        /// not hold a column `a.x` next to a `JSON` column `a` extracts the subcolumn `a.x.y` from the default of `a.x`,
        /// not from the path `x.y` of `a`. For a wide part a `Nested` column is found here as the column collected from
        /// its flattened columns.
        auto parent_in_part = part_columns.tryGetPhysical(name_in_storage);
        is_missing = !parent_in_part;

        /// A column `a.x` of type `Array` is requested as the subcolumn `x` of a `Nested` column `a` (see
        /// `Nested::convertToSubcolumns`). Another kind of column `a` of the part, such as a `JSON` column, does not hold it:
        /// only a `Nested` column collected from the flattened columns, or the flattened column `a.x` itself.
        /// It is the flattened column of exactly this leaf: a stored column with a shorter name, such as `a.x` for the
        /// leaf `a.x.y`, is another column of the table, and its subcolumns or paths are not the values of the leaf.
        /// This holds for a `Nested` column collected from the flattened columns as well: a part that holds only `n.x`
        /// of type `Array(JSON)` collects it into `n`, whose subcolumn `x.y` is a path of `x`, not the leaf `n.x.y`.
        /// A `Nested` column stored as a whole (with `flatten_nested = 0`) holds its leaves itself.
        if (parent_in_part && requested_as_nested)
        {
            if (!isNested(parent_in_part->type))
                is_missing = !nested_leaf_in_part || !stored_columns.hasPhysical(*nested_leaf_in_part);
            else if (nested_leaf_in_part && !stored_columns.hasPhysical(name_in_storage))
                is_missing = !stored_columns.hasPhysical(*nested_leaf_in_part);
        }
    }

    if (is_missing)
        return {};

    /// If the part holds the column of the subcolumn, the subcolumn is read only from it. When the type of the
    /// column in the part has no such subcolumn (a `Tuple` column `a.key_x` that got an element `y` by a
    /// metadata-only `ALTER`), the default belongs there, not another split of the name: the key `x.y` of a `Map`
    /// column `a`, or the typed path `x.y` of a `JSON` column `a`, is another column of the table.
    auto is_read_from_other_column = [&](const NameAndTypePair & column_in_part)
    {
        return !subcolumn_name.empty() && !requested_as_nested && !stored_columns.hasPhysical(name_in_part)
            && column_in_part.getNameInStorage() != name_in_storage;
    };

    auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withRegularSubcolumns();
    if (auto column_in_part = part_columns.tryGetColumn(options, name_in_part); column_in_part && !is_read_from_other_column(*column_in_part))
        return column_in_part;

    /// Resolve a dynamic subcolumn against the serialization the part holds for its column, instead of building one.
    if (!subcolumn_name.empty())
    {
        auto parent_column = part_columns.tryGetColumn(GetColumnsOptions::AllPhysical, name_in_storage);
        auto parent_serialization = data_part_info_for_read->tryGetSerialization(name_in_storage);
        if (parent_column && parent_serialization)
        {
            if (auto subcolumn_type = parent_column->type->tryGetSubcolumnType(subcolumn_name, parent_serialization))
                return NameAndTypePair{name_in_storage, subcolumn_name, parent_column->type, subcolumn_type};
        }
    }

    /// Other splits of the name into a column and a subcolumn are resolved by the general lookup.
    auto column_in_part = part_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name_in_part);

    if (column_in_part && is_read_from_other_column(*column_in_part))
        return {};

    return column_in_part;
}

SerializationPtr IMergeTreeReader::tryGetSerializationFromPart(const NameAndTypePair & column_in_part) const
{
    /// Take a static subcolumn's serialization from the part instead of composing it from the column's
    /// serialization below (a walk over all the column's substreams).
    if (column_in_part.isSubcolumn())
    {
        if (auto serialization = data_part_info_for_read->tryGetSubcolumnSerialization(column_in_part.getNameInStorage(), column_in_part.getSubcolumnName()))
            return serialization->supportsPooling() ? serialization : nullptr;
    }

    auto serialization_in_part = data_part_info_for_read->tryGetSerialization(column_in_part.getNameInStorage());
    if (!serialization_in_part)
        return nullptr;

    /// A subcolumn is composed from the serialization of its column, never looked up by its own full name, which a
    /// column of the part can be named after: a column `n.a` next to the subcolumn `a` of a `Nested` column `n`.
    SerializationPtr serialization = column_in_part.isSubcolumn()
        ? column_in_part.getTypeInStorage()->getSubcolumnSerialization(column_in_part.getSubcolumnName(), serialization_in_part)
        : serialization_in_part;

    /// All the readers of the part use one serialization at once, so only one that is safe to use concurrently can be
    /// taken from it. `supportsPooling` is that property: a poolable serialization is shared by all of its users.
    return serialization->supportsPooling() ? serialization : nullptr;
}

IMergeTreeReader::ColumnAndSerializationInPart IMergeTreeReader::getColumnAndSerializationInPart(const NameAndTypePair & required_column) const
{
    std::optional<String> nested_leaf_in_part;
    auto name_pair = getStorageAndSubcolumnNameInPart(required_column, &nested_leaf_in_part);
    const bool requested_as_nested = isNested(required_column.getTypeInStorage());
    const auto & type_in_storage = required_column.getTypeInStorage();
    const auto & infos = data_part_info_for_read->getSerializationInfos();

    std::optional<NameAndTypePair> column_in_part;
    if (!name_pair.second.empty())
    {
        const auto & stored_columns = data_part_info_for_read->getColumnsDescription();
        const bool share_nested = (*storage_settings)[MergeTreeSetting::share_nested_offsets];
        auto physical = part_columns.tryGetPhysical(name_pair.first);

        /// Look at the owner before resolving the key in the part: even when `key_01` exists in
        /// both types, its meaning can change (e.g. `Map(UInt32, V)` -> `Map(String, V)`, value
        /// default change `Map(String, Int32)` -> `Map(String, String)`, or a timezone change on a
        /// `Nested` leaf that also has a pending `RENAME COLUMN`).
        /// For a flattened `Nested` leaf requested on a Wide part (`requested_as_nested`), first
        /// verify that the leaf physically exists in the part and is not dropped:
        /// - When `n` is a synthetic collected `Nested` column (`!stored_columns.hasPhysical("n")`),
        ///   a missing leaf `n.m` must fall through to missing-column / `DEFAULT` evaluation instead
        ///   of casting collected `n` (which only holds sibling leaves like `n.i`) to fill `m` with
        ///   type defaults.
        /// - When `n` in the part is not `Nested` (e.g. a `JSON` or `Tuple` column `n` next to
        ///   flattened `n.m`), `n` does not own `n.m`; resolve the standalone flattened leaf
        ///   `*nested_leaf_in_part` directly if present, or treat it as missing otherwise.
        auto cast_physical = physical;
        String cast_owner_name = name_pair.first;
        String cast_part_subcolumn = name_pair.second;
        String cast_requested_subcolumn = required_column.getSubcolumnName();
        DataTypePtr cast_requested_owner_type = type_in_storage;
        if (cast_physical && requested_as_nested)
        {
            const bool leaf_dropped = nested_leaf_in_part && alter_conversions
                && alter_conversions->isColumnDropped(*nested_leaf_in_part, share_nested);
            if (!isNested(cast_physical->type))
            {
                cast_physical.reset();
                if (nested_leaf_in_part && !leaf_dropped && stored_columns.hasPhysical(*nested_leaf_in_part))
                {
                    if (auto leaf_phys = part_columns.tryGetPhysical(*nested_leaf_in_part))
                    {
                        const auto * req_array = typeid_cast<const DataTypeArray *>(type_in_storage.get());
                        const auto * req_tuple = req_array ? typeid_cast<const DataTypeTuple *>(req_array->getNestedType().get()) : nullptr;
                        auto req_leaf = req_tuple ? findNestedTupleLeaf(*req_tuple, cast_requested_subcolumn) : std::nullopt;
                        if (req_leaf)
                        {
                            cast_physical = std::move(leaf_phys);
                            cast_owner_name = *nested_leaf_in_part;
                            cast_part_subcolumn = req_leaf->second;
                            cast_requested_subcolumn = req_leaf->second;
                            cast_requested_owner_type = make_intrusive<DataTypeArray>(req_tuple->getElement(req_leaf->first));
                        }
                    }
                }
            }
            else if (nested_leaf_in_part && !stored_columns.hasPhysical(name_pair.first)
                && (leaf_dropped || !stored_columns.hasPhysical(*nested_leaf_in_part)))
            {
                cast_physical.reset();
            }
        }

        if (cast_physical)
        {
            if (auto cast_target = resolveCrossTypeMapCastTarget(
                    cast_physical->type, cast_requested_owner_type, cast_part_subcolumn, cast_requested_subcolumn))
            {
                /// For a `Nested` leaf on a Wide part, read only the flattened leaf column
                /// `n.<leaf>` instead of deserializing every sibling column of `n`.
                NameAndTypePair source_in_part = *cast_physical;
                NameAndTypePair return_column_in_part{cast_owner_name, cast_part_subcolumn, cast_physical->type, required_column.type};
                const DataTypePtr full_column_type = cast_physical->type;
                const String full_column_nested_leaf = cast_target->physical_nested_leaf;
                if (!cast_target->physical_nested_leaf.empty() && data_part_info_for_read->isWidePart())
                {
                    if (auto leaf_in_part = tryGetColumnInPart(
                            cast_owner_name, cast_target->physical_nested_leaf, requested_as_nested, nested_leaf_in_part))
                    {
                        source_in_part = std::move(*leaf_in_part);
                        cast_target->physical_nested_leaf.clear();
                        /// In Wide parts `n.m` is stored as a standalone flattened column, so
                        /// `source_in_part` is a subcolumn of collected `n` (`n` + `m`) whose
                        /// substreams live under `n.m`. Keep `return_column_in_part` anchored at
                        /// `cast_owner_name` (`n`) because `tryGetSerializationFromPart` returns a
                        /// `SerializationSubcolumn` for `m` whose substreams start at `n` and add
                        /// the TupleElement `m` prefix automatically.
                    }
                }
                auto physical_serialization = tryGetSerializationFromPart(source_in_part);
                if (!physical_serialization)
                {
                    if (auto it = infos.find(source_in_part.getNameInStorage()); it != infos.end())
                        physical_serialization = IDataType::getSerialization(source_in_part, *it->second);
                    else
                        physical_serialization = IDataType::getSerialization(source_in_part, infos.getSettings());
                }
                auto cast_serialization = std::make_shared<SerializationMapCastLookup>(
                    required_column.type->getDefaultSerialization(),
                    std::move(physical_serialization),
                    source_in_part.type,
                    std::move(*cast_target),
                    full_column_type,
                    full_column_nested_leaf);
                return {std::move(return_column_in_part), std::move(cast_serialization)};
            }
        }

        /// After a pending `DROP` or `RENAME`, don't bind a resolved `Map` lookup to an unrelated
        /// physical column with the same dotted name (except in patch parts, which legitimately store
        /// sorting-key subcolumns such as `m.keys` / `m.values` / `m.key_k` as standalone physical
        /// columns without the owning `m`). Missing owners are defaulted later.
        if (!requested_as_nested
            && !data_part_info_for_read->getPartInfo().isPatch()
            && (DataTypeMap::hasNormalizableMaps(*type_in_storage) || (physical && DataTypeMap::hasNormalizableMaps(*physical->type))))
        {
            if (physical)
            {
                auto parent_serialization = data_part_info_for_read->tryGetSerialization(name_pair.first);
                auto subcolumn_type = parent_serialization
                    ? physical->type->tryGetSubcolumnType(name_pair.second, parent_serialization)
                    : physical->type->tryGetSubcolumnType(name_pair.second);
                if (subcolumn_type)
                    column_in_part.emplace(name_pair.first, name_pair.second, physical->type, std::move(subcolumn_type));
            }
        }
        else
            column_in_part = tryGetColumnInPart(name_pair.first, name_pair.second, requested_as_nested, nested_leaf_in_part);
    }
    else
        column_in_part = tryGetColumnInPart(name_pair.first, name_pair.second, requested_as_nested, nested_leaf_in_part);

    if (!column_in_part)
    {
        /// A column `a.x` requested as the subcolumn `x` of a `Nested` column `a` is missing from a part that has another
        /// kind of column `a`, such as a `JSON` column. The streams of the `Nested` column, like its shared sizes `a.size0`,
        /// must not be looked up in that column, so the column is read as the missing column `a.x` in its own right.
        if (requested_as_nested && !name_pair.second.empty())
        {
            auto parent_in_part = part_columns.tryGetPhysical(name_pair.first);
            if (parent_in_part && !isNested(parent_in_part->type))
            {
                NameAndTypePair missed_column{Nested::concatenateName(name_pair.first, name_pair.second), required_column.type};
                return {missed_column, IDataType::getSerialization(missed_column)};
            }
        }

        DataTypePtr type_in_part = type_in_storage;
        DataTypePtr requested_type_in_part = required_column.type;
        bool frozen = false;
        /// A subcolumn the marker type lacks is extracted from the converted parent, see `injectRequiredColumnsRecursively`.
        if (const auto * missing = infos.getMissingColumnInfo(name_pair.first); missing && !missing->type_name.empty()
            && !isSubcolumnMissingFromMarkerType(*data_part_info_for_read, name_pair.first, name_pair.second))
        {
            type_in_part = DataTypeFactory::instance().get(missing->type_name);
            if (!name_pair.second.empty() && isCrossTypeMapKeySubcolumn(type_in_part, type_in_storage, name_pair.second))
                requested_type_in_part = required_column.type;
            else
                requested_type_in_part = name_pair.second.empty()
                    ? type_in_part
                    : type_in_part->getSubcolumnType(name_pair.second);
            frozen = true;
        }

        NameAndTypePair missed_column{name_pair.first, name_pair.second, type_in_part, requested_type_in_part};
        return {missed_column, IDataType::getSerialization(missed_column), frozen};
    }

    /// The `Quantize` codec attaches a custom serialization that exposes companion subcolumns (`quantized`,
    /// `pq_codebook`) which the part's plain columns list (columns.txt) cannot represent - they round-trip to the bare
    /// type name and are lost. Honor that serialization directly: rebuilding it from the part's `SerializationInfo` via
    /// `IDataType::getSerialization(info)` would re-wrap it with the recorded kind stack and discard the companion
    /// streams, so the subcolumn read would fall back to recomputing it and fail. The same applies to the serialization
    /// the part stores, which is that re-wrapped one. This is restricted to that specific serialization (a Quantize
    /// column is always dense) so it does not interfere with the Default/Sparse kind stack of ordinary columns.
    if (const auto * custom = type_in_storage->getCustomSerialization();
        custom && typeidEquals(typeid(*custom), typeid(SerializationQuantizedVector)))
    {
        auto serialization = type_in_storage->getDefaultSerialization();
        if (required_column.isSubcolumn())
            serialization = type_in_storage->getSubcolumnSerialization(required_column.getSubcolumnName(), serialization);
        return {*column_in_part, std::move(serialization)};
    }

    /// The part holds the serialization of every column it stores, built with the same call as below, so take it
    /// instead of building an equal one for every reader.
    if (auto serialization = tryGetSerializationFromPart(*column_in_part))
        return {*column_in_part, serialization};

    if (auto it = infos.find(column_in_part->getNameInStorage()); it != infos.end())
        return {*column_in_part, IDataType::getSerialization(*column_in_part, *it->second)};

    return {*column_in_part, IDataType::getSerialization(*column_in_part, infos.getSettings())};
}

NameAndTypePair IMergeTreeReader::getColumnInPart(const NameAndTypePair & required_column) const
{
    return getColumnAndSerializationInPart(required_column).column;
}

SerializationPtr IMergeTreeReader::getSerializationInPart(const NameAndTypePair & required_column) const
{
    return getColumnAndSerializationInPart(required_column).serialization;
}

bool IMergeTreeReader::hasSubcolumnInPart(const String & name_in_part, const IDataType & type_in_part, const String & subcolumn_name) const
{
    /// A hit means the subcolumn is present; a miss is inconclusive (a dynamic path is never in the
    /// part's subcolumns), so fall back to resolving it against the column's serialization.
    if (data_part_info_for_read->tryGetSubcolumnSerialization(name_in_part, subcolumn_name))
        return true;

    /// Resolved against the serialization the part holds for the column, when there is one, instead of building one.
    if (auto serialization_in_part = data_part_info_for_read->tryGetSerialization(name_in_part))
        return type_in_part.tryGetSubcolumnType(subcolumn_name, serialization_in_part) != nullptr;

    return type_in_part.hasSubcolumn(subcolumn_name);
}

UInt64 IMergeTreeReader::getReadRangesPartHash()
{
    if (!read_ranges_part_hash)
        read_ranges_part_hash = sipHash64(data_part_info_for_read->getDataPartStorage()->getFullPath());
    return *read_ranges_part_hash;
}

void IMergeTreeReader::initColumnsCache(bool can_read)
{
    requested_column_names.reserve(getColumns().size());
    for (const auto & column : getColumns())
        requested_column_names.push_back(column.name);

    /// `columns_cache` is null when the cache is disabled or sized zero, see `getColumnsCacheIfEnabled`.
    const bool cache_possible = columns_cache
        && canUseColumnsCacheForPart(data_part_info_for_read->getTableUUID());

    columns_cache_reads_possible = cache_possible && settings.enable_columns_cache_reads && can_read;
    columns_cache_writes_possible = cache_possible && settings.enable_columns_cache_writes;

    if (!columns_cache_reads_possible && !columns_cache_writes_possible)
        return;

    stripes = ColumnsCacheStripes::forPart(data_part_info_for_read->getIndexGranularity());
    columns_cache_part_name = getColumnsCachePartName(data_part_info_for_read->getPartName(), data_part_info_for_read->getParentPartName());

    column_identities.reserve(requested_column_names.size());
    for (size_t pos = 0; pos < requested_column_names.size(); ++pos)
        column_identities.push_back(getColumnsCacheColumnIdentity(
            data_part_info_for_read->getTableUUID(), columns_cache_part_name, requested_column_names[pos],
            settings.columns_cache_schema_identity, columns_to_read[pos].name));

    /// Capture the invalidation generation once, before anything is read, so that any
    /// invalidation racing with this reader is observed. It is passed to `setMany` by every
    /// deferred write of the reader: the write is dropped if the table was invalidated or the
    /// whole cache dropped after this point. It is not refreshed when a later mark range
    /// starts, otherwise a reader that began before `SYSTEM DROP COLUMNS CACHE` would
    /// repopulate the cache from its next range. The schema token of the cache keys is not
    /// taken from here but from the metadata snapshot of the query
    /// (`settings.columns_cache_schema_identity`), so that it cannot disagree with the
    /// schema this read actually uses, see `getColumnsCacheColumnIdentity`.
    if (columns_cache_writes_possible)
        cache_table_generation = columns_cache->getInvalidationGeneration(data_part_info_for_read->getTableUUID());
}

bool IMergeTreeReader::canWriteToColumnsCache() const
{
    /// The query-wide estimate gate can disable cache writes while reads
    /// are already in flight: the estimate is accumulated as read
    /// pools build their tasks, and another pool of the same query may
    /// exceed the budget after this reader started. Consult the shared flag
    /// before writing so the estimate budget applies to the whole query.
    if (settings.columns_cache_writes_disabled
        && settings.columns_cache_writes_disabled->load(std::memory_order_relaxed))
        return false;

    /// The per-query runtime budget only grows during the query, so once it is exhausted the
    /// rest of the read is not worth copying either. 0 means half of the size limit the cache has
    /// now, which `autoResize` lowers under memory pressure, so it is resolved on every check.
    const auto & bytes_written = settings.columns_cache_bytes_written_so_far;
    if (bytes_written)
    {
        const size_t max_bytes = settings.columns_cache_max_bytes_to_write_to_cache != 0
            ? settings.columns_cache_max_bytes_to_write_to_cache
            : columns_cache->maxSizeInBytes() / 2;
        if (bytes_written->load(std::memory_order_relaxed) >= max_bytes)
            return false;
    }

    return true;
}

bool IMergeTreeReader::admitStripeToColumnsCache(size_t stripe)
{
    if (!stripe_admission || stripe_admission->first != stripe)
        stripe_admission.emplace(stripe, columns_cache->shouldAdmit());
    return stripe_admission->second;
}

void IMergeTreeReader::addPendingColumnsCacheEntry(size_t pos, size_t first_mark, size_t end_mark, ColumnPtr column)
{
    auto entry = makeColumnsCacheEntry();
    {
        ServerOwnedMemoryScope not_charged_to_query_or_user;
        entry->part_name = columns_cache_part_name;
        entry->column_name = requested_column_names[pos];
    }
    entry->table_uuid = data_part_info_for_read->getTableUUID();
    entry->schema_identity = settings.columns_cache_schema_identity;
    entry->first_mark = first_mark;
    entry->end_mark = end_mark;
    entry->row_begin = data_part_info_for_read->getIndexGranularity().getMarkStartingRow(first_mark);
    entry->rows = column->size();
    entry->key = ColumnsCacheKey{column_identities[pos], stripes.stripeOf(first_mark)};
    entry->column = std::move(column);

    pending_entries.push_back(std::move(entry));
}

void IMergeTreeReader::flushPendingColumnsCacheWrites()
{
    if (pending_entries.empty())
        return;

    std::vector<ColumnsCache::MappedPtr> entries;
    entries.swap(pending_entries);

    /// The budget is an advisory soft threshold, not a hard cap: the entries that cross it are
    /// stored in full and charged afterwards, so the total written may overshoot by up to the
    /// entries of one call (and slightly more under concurrency).
    /// This matches columns_cache_max_bytes_to_write_to_cache's docs.
    if (!canWriteToColumnsCache())
        return;

    /// Charge the budget only for entries that were actually inserted: a write that is rejected
    /// as stale or does not stay resident must not consume the budget, otherwise a query could
    /// exhaust the cap and skip later real inserts even though those bytes were never written.
    const size_t bytes_admitted = columns_cache->setMany(entries, cache_table_generation);
    if (bytes_admitted && settings.columns_cache_bytes_written_so_far)
        settings.columns_cache_bytes_written_so_far->fetch_add(bytes_admitted, std::memory_order_relaxed);
}

IColumn::MutablePtr & IMergeTreeReader::takeColumnForAppending(MutableColumns & res_columns, Columns & shared_columns, size_t pos)
{
    if (shared_columns[pos])
        res_columns[pos] = IColumn::mutate(std::move(shared_columns[pos]));
    return res_columns[pos];
}

void IMergeTreeReader::serveRowsFromColumnsCacheEntry(
    const ColumnsCacheEntry & entry, size_t pos, size_t row_begin, size_t rows, MutableColumns & res_columns, Columns & shared_columns) const
{
    const IColumn & cached_column = *entry.column;
    if (row_begin < entry.row_begin || entry.row_begin + cached_column.size() < row_begin + rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Columns cache entry of column {} of part {} holds rows [{}, {}), but rows [{}, {}) are requested",
            requested_column_names[pos], columns_cache_part_name,
            entry.row_begin, entry.row_begin + cached_column.size(), row_begin, row_begin + rows);
    const size_t offset = row_begin - entry.row_begin;

    if (!res_columns[pos] && !shared_columns[pos])
    {
        /// The first rows of the result column are the cached rows, so that the column keeps
        /// the structure the part gives it and a freshly created column would not have: the
        /// dynamic paths of a `JSON` column and the variants of a `Dynamic` column come from
        /// the prefix of the part, the value of a column stored as a single value per part is
        /// in the data, and a part with sparse serialization produces a `ColumnSparse`.
        /// Downstream behavior depends on all of these: some aggregate functions (for example
        /// `groupConcat`) have a sparse fast path that processes non-defaults first and all
        /// defaults at the end, while the full path preserves the natural row order.
        ///
        /// Rows that are the whole entry are the cached column itself, shared with the cache;
        /// other rows are a copy, which the read may go on to modify.
        if (offset == 0 && rows == cached_column.size())
            shared_columns[pos] = entry.column;
        else
            res_columns[pos] = IColumn::mutate(cached_column.cut(offset, rows));
        return;
    }

    auto & column = takeColumnForAppending(res_columns, shared_columns, pos);

    /// The result column already has its structure, from the granules before this one - read
    /// from the part or served from the cache, both of the same part. If the entry was written
    /// under different settings and holds a `ColumnSparse` while the result is a full column,
    /// insert from a full copy of the range so that `insertRangeFrom` is type-compatible.
    const bool cached_is_sparse = typeid_cast<const ColumnSparse *>(&cached_column) != nullptr;
    const bool dst_is_sparse = typeid_cast<const ColumnSparse *>(column.get()) != nullptr;
    if (cached_is_sparse && !dst_is_sparse)
    {
        auto full = cached_column.cut(offset, rows)->convertToFullColumnIfSparse();
        column->insertRangeFrom(*full, 0, rows);
    }
    else
    {
        /// The copy is what keeps the cached column immutable: the result column is mutated
        /// by the read in progress.
        column->insertRangeFrom(cached_column, offset, rows);
    }
}

bool IMergeTreeReader::isDistinctPathsSubcolumn(const NameAndTypePair & column)
{
    if (!column.isSubcolumn())
        return false;

    const auto & subcolumn_name = column.getSubcolumnName();
    const std::string_view special_name = DataTypeObject::SPECIAL_SUBCOLUMN_NAME_FOR_DISTINCT_PATHS_CALCULATION;
    return subcolumn_name == special_name || subcolumn_name.ends_with(fmt::format(".{}", special_name));
}

bool IMergeTreeReader::isOncePerBlockSubcolumn(const NameAndTypePair & column)
{
    return isDistinctPathsSubcolumn(column);
}

bool IMergeTreeReader::isColumnNotCacheable(const NameAndTypePair & column)
{
    return isDistinctPathsSubcolumn(column);
}

void IMergeTreeReader::performRequiredConversions(Columns & res_columns) const
{
    try
    {
        const NamesAndTypesList & required_columns = getColumns();
        size_t num_columns = required_columns.size();

        if (res_columns.size() != num_columns)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Invalid number of columns passed to MergeTreeReader::performRequiredConversions. "
                            "Expected {}, got {}", num_columns, res_columns.size());
        }

        /// We check types manually while iterating to avoid unnecessary copies
        Block copy_block;
        auto name_and_type = getColumns().begin();
        for (size_t pos = 0; pos < num_columns; ++pos, ++name_and_type)
        {
            if (res_columns[pos] == nullptr)
                continue;

            /** A column a pending mutation drops is not read from the part: the readers skip it and the
              * value comes from the current metadata - the column's default, in the requested type - so
              * the type the part carries says nothing about what is in `res_columns`. Converting from
              * that type builds the conversion for the part's type and hands it a column of another
              * one, which raises `Illegal column ... of first argument of function ...`.
              *
              * That is reachable whenever the dropped name is taken by a new column of a different type
              * before the drop's mutation has rewritten the part:
              *
              *     ALTER TABLE t DROP COLUMN c;               -- c UInt64 still in the part
              *     ALTER TABLE t ADD COLUMN c UInt32;         -- new column, absent from the part
              *     SELECT c FROM t;                           -- read as UInt32, not converted from UInt64
              */
            if (isColumnDroppedByPendingMutation(pos))
                continue;

            const auto & read_type = columns_to_read[pos].type;
            if (read_type->equals(*name_and_type->type))
                continue;
            copy_block.insert({res_columns[pos], read_type, name_and_type->name});
        }

        if (copy_block.empty())
            return;

        DB::performRequiredConversions(copy_block, getColumns(),
            data_part_info_for_read->getContext(),
            storage_snapshot->metadata->getColumns().getDefaults());

        /// Move columns from block.
        name_and_type = getColumns().begin();
        for (size_t pos = 0; pos < num_columns; ++pos, ++name_and_type)
            if (copy_block.has(name_and_type->name))
                res_columns[pos] = std::move(copy_block.getByName(name_and_type->name).column);
    }
    catch (Exception & e)
    {
        /// Better diagnostics.
        const auto & part_storage = data_part_info_for_read->getDataPartStorage();
        e.addMessage(
            "(while reading from part " + part_storage->getFullPath()
            + " located on disk " + part_storage->getDiskName()
            + " of type " + part_storage->getDiskType() + ")");
        throw;
    }
}

void IMergeTreeReader::updateAllMarkRanges(const MarkRanges & ranges)
{
    all_mark_ranges = ranges;
    last_mark_to_read = getLastMark(all_mark_ranges);
}

void IMergeTreeReader::updateReadRequestMap(MarkRangesPtr request_map)
{
    read_request_map = std::move(request_map);
}

std::optional<IMergeTreeReader::ColumnForOffsets>
IMergeTreeReader::findColumnForOffsets(const NameAndTypePair & required_column) const
{
    if (!(*storage_settings)[MergeTreeSetting::share_nested_offsets])
        return std::nullopt;

    auto get_offsets_streams = [](const auto & serialization, const auto & name_in_storage)
    {
        std::vector<std::pair<String, size_t>> offsets_streams;
        serialization->enumerateStreams([&](const auto & subpath)
        {
            if (subpath.empty() || subpath.back().type != ISerialization::Substream::ArraySizes)
                return;

            auto subname = ISerialization::getSubcolumnNameForStream(subpath);
            auto full_name = Nested::concatenateName(name_in_storage, subname);
            offsets_streams.emplace_back(full_name, ISerialization::getArrayLevel(subpath));
        });

        return offsets_streams;
    };

    auto required_name_in_storage = Nested::extractTableName(required_column.getNameInStorage());
    auto required_offsets_streams = get_offsets_streams(getSerializationInPart(required_column), required_name_in_storage);

    size_t max_matched_streams = 0;
    std::optional<ColumnForOffsets> result;

    /// Find column that has maximal number of matching
    /// offsets columns with required_column.
    for (const auto & part_column : Nested::convertToSubcolumns(data_part_info_for_read->getColumns()))
    {
        auto name_in_storage = Nested::extractTableName(part_column.name);
        if (name_in_storage != required_name_in_storage)
            continue;

        auto serialization = data_part_info_for_read->getSerialization(part_column);
        auto offsets_streams = get_offsets_streams(serialization, name_in_storage);
        NameToIndexMap offsets_streams_map(offsets_streams.begin(), offsets_streams.end());

        size_t i = 0;
        auto it = offsets_streams_map.end();
        for (; i < required_offsets_streams.size(); ++i)
        {
            auto current_it = offsets_streams_map.find(required_offsets_streams[i].first);
            if (current_it == offsets_streams_map.end())
                break;
            it = current_it;
        }

        if (i && (!result || i > max_matched_streams))
        {
            max_matched_streams = i;
            result.emplace(ColumnForOffsets{part_column, serialization, it->second});
        }
    }

    return result;
}

void IMergeTreeReader::checkNumberOfColumns(size_t num_columns_to_read) const
{
    if (num_columns_to_read != getColumns().size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "invalid number of columns passed to MergeTreeReader::readRows. "
            "Expected {}, got {}",
            converted_requested_columns.size(),
            num_columns_to_read);
}

String IMergeTreeReader::getMessageForDiagnosticOfBrokenPart(size_t from_mark, size_t max_rows_to_read) const
{
    const auto & data_part_storage = data_part_info_for_read->getDataPartStorage();
    return fmt::format(
        "(while reading from part {} in table {} located on disk {} of type {}, from mark {} with max_rows_to_read = {})",
        data_part_storage->getFullPath(),
        data_part_info_for_read->getTableName(),
        data_part_storage->getDiskName(),
        data_part_storage->getDiskType(),
        from_mark,
        max_rows_to_read);
}

MergeTreeReaderPtr createMergeTreeReaderCompact(
    const MergeTreeDataPartInfoForReaderPtr & read_info,
    const NamesAndTypesList & columns_to_read,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeSettingsPtr & storage_settings,
    const MarkRanges & mark_ranges,
    const VirtualFields & virtual_fields,
    UncompressedCache * uncompressed_cache,
    ColumnsCache * columns_cache,
    MarkCache * mark_cache,
    DeserializationPrefixesCache * deserialization_prefixes_cache,
    const MergeTreeReaderSettings & reader_settings,
    const ValueSizeMap & avg_value_size_hints,
    const ReadBufferFromFileBase::ProfileCallback & profile_callback);

MergeTreeReaderPtr createMergeTreeReaderWide(
    const MergeTreeDataPartInfoForReaderPtr & read_info,
    const NamesAndTypesList & columns_to_read,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeSettingsPtr & storage_settings,
    const MarkRanges & mark_ranges,
    const VirtualFields & virtual_fields,
    UncompressedCache * uncompressed_cache,
    ColumnsCache * columns_cache,
    MarkCache * mark_cache,
    DeserializationPrefixesCache * deserialization_prefixes_cache,
    const MergeTreeReaderSettings & reader_settings,
    const ValueSizeMap & avg_value_size_hints,
    const ReadBufferFromFileBase::ProfileCallback & profile_callback);

MergeTreeReaderPtr createMergeTreeReader(
    const MergeTreeDataPartInfoForReaderPtr & read_info,
    const NamesAndTypesList & columns_to_read,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeSettingsPtr & storage_settings,
    const MarkRanges & mark_ranges,
    const VirtualFields & virtual_fields,
    UncompressedCache * uncompressed_cache,
    ColumnsCache * columns_cache,
    MarkCache * mark_cache,
    DeserializationPrefixesCache * deserialization_prefixes_cache,
    const MergeTreeReaderSettings & reader_settings,
    const ValueSizeMap & avg_value_size_hints,
    const ReadBufferFromFileBase::ProfileCallback & profile_callback)
{
    if (read_info->isCompactPart())
        return createMergeTreeReaderCompact(
            read_info,
            columns_to_read,
            storage_snapshot,
            storage_settings,
            mark_ranges,
            virtual_fields,
            uncompressed_cache,
            columns_cache,
            mark_cache,
            deserialization_prefixes_cache,
            reader_settings,
            avg_value_size_hints,
            profile_callback);

    if (read_info->isWidePart())
        return createMergeTreeReaderWide(
            read_info,
            columns_to_read,
            storage_snapshot,
            storage_settings,
            mark_ranges,
            virtual_fields,
            uncompressed_cache,
            columns_cache,
            mark_cache,
            deserialization_prefixes_cache,
            reader_settings,
            avg_value_size_hints,
            profile_callback);

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown part type");
}

MergeTreeReaderPtr createMergeTreeReaderIndex(
    const IMergeTreeReader * main_reader,
    const IndexReadTask & index_read_task,
    const NamesAndTypesList & columns_to_read,
    const IndexGranulesMap & index_granules)
{
    const auto & index = index_read_task.index;
    if (index.index->index.type == "text")
    {
        auto it = index_granules.find(index.index->index.name);
        return createMergeTreeReaderTextIndex(main_reader, index_read_task, columns_to_read, it != index_granules.end() ? it->second : nullptr);
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create reader for index with type {}", index.index->index.type);
}

}
