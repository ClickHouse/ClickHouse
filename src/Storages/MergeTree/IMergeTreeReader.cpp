#include <cstddef>
#include <vector>
#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/NestedDefaultsReconciliation.h>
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
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/Serializations/SerializationArray.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/escapeForFileName.h>
#include <Compression/CachedCompressedReadBuffer.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSparse.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>
#include <Common/typeid_cast.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/getColumnFromBlock.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Databases/enableAllExperimentalSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace
{
    using OffsetColumns = std::map<std::string, ColumnPtr>;

    /// The columns of the part without those that pending mutations drop, or nothing if none of them is in the `Nested`
    /// of a requested column. Other readers use the cached columns of the part.
    std::optional<ColumnsDescription> getStoredColumnsWithoutDropped(
        const IMergeTreeDataPartInfoForReader & part, const NamesAndTypesList & requested_columns, bool share_nested_offsets)
    {
        /// Projection parts take no mutations into account, see `isColumnDroppedByPendingMutation`.
        auto alter_conversions = part.getAlterConversions();
        if (!alter_conversions || !alter_conversions->hasDroppedColumns() || part.isProjectionPart())
            return {};

        /// A requested column is looked up only among the columns of its `Nested`, under its name or its name before
        /// a pending rename. Every split of the name into a column and a subcolumn starts with its first part.
        auto get_nested_name = [](const String & name) { return name.substr(0, name.find('.')); };

        NameSet requested_nested_names;
        for (const auto & column : requested_columns)
        {
            auto name_in_storage = column.getNameInStorage();
            requested_nested_names.insert(get_nested_name(name_in_storage));
            if (alter_conversions->isColumnRenamed(name_in_storage))
                requested_nested_names.insert(get_nested_name(alter_conversions->getColumnOldName(name_in_storage)));
        }

        auto is_dropped = [&](const NameAndTypePair & column)
        {
            return alter_conversions->isColumnDropped(column.name, share_nested_offsets);
        };

        auto is_dropped_in_requested_nested = [&](const NameAndTypePair & column)
        {
            return is_dropped(column) && requested_nested_names.contains(get_nested_name(column.name));
        };

        if (std::ranges::none_of(part.getColumns(), is_dropped_in_requested_nested))
            return {};

        NamesAndTypesList columns;
        for (const auto & column : part.getColumns())
        {
            if (!is_dropped(column))
                columns.push_back(column);
        }
        return ColumnsDescription(std::move(columns));
    }
}
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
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
    , stored_columns_without_dropped(getStoredColumnsWithoutDropped(
        *data_part_info_for_read, columns_, (*storage_settings_)[MergeTreeSetting::share_nested_offsets]))
    , part_columns_without_dropped(stored_columns_without_dropped && data_part_info_for_read->isWidePart()
        && (*storage_settings_)[MergeTreeSetting::share_nested_offsets]
        ? std::optional<ColumnsDescription>(Nested::collect(stored_columns_without_dropped->getAllPhysical()))
        : std::nullopt)
    , part_columns(part_columns_without_dropped ? *part_columns_without_dropped
        : stored_columns_without_dropped ? *stored_columns_without_dropped
        : data_part_info_for_read->isWidePart() ? data_part_info_for_read->getColumnsDescriptionWithCollectedNested()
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
        if (column_and_serialization_in_part.in_place_of_dropped)
            columns_read_in_place_of_dropped.insert(column_to_read.name);

        /// A missing column, or a sizes subcolumn read as the shared sizes of its `Nested` (`getStorageAndSubcolumnNameInPart`).
        if (share_nested_offsets_setting)
        {
            auto nested_name = Nested::extractTableName(column.getNameInStorage());
            if ((column_and_serialization_in_part.storage_column_missing
                    || (column_to_read.getNameInStorage() == nested_name && isSubcolumnOffsetsOfNested(column.getNameInStorage(), column)))
                && !tryGetNestedSizesSourcesInPart(nested_name))
                columns_without_sizes_source.insert(column_to_read.name);
        }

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
                default_row = frozen_type->getSubcolumn(column_to_read.getSubcolumnName(), default_row);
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
            size_t current_pos = pos;
            ++pos;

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
    return isColumnDroppedByPendingMutation(columns_to_read[pos].getNameInStorage());
}

const ColumnsDescription & IMergeTreeReader::getStoredColumns() const
{
    return stored_columns_without_dropped ? *stored_columns_without_dropped : data_part_info_for_read->getColumnsDescription();
}

const NameSet * IMergeTreeReader::tryGetNestedSizesSourcesInPart(const String & nested_name)
{
    if (!nested_sizes_sources_in_part)
    {
        NameSet requested_nested_names;
        for (const auto & column : getColumns())
            requested_nested_names.insert(Nested::extractTableName(column.getNameInStorage()));

        /// Projection parts take no mutations into account, see `isColumnDroppedByPendingMutation`.
        auto sizes_sources = getNestedSizesSourcesInPart(
            requested_nested_names,
            storage_snapshot->metadata->getColumns(),
            data_part_info_for_read->getColumnsDescription(),
            data_part_info_for_read->isProjectionPart() ? nullptr : alter_conversions.get(),
            (*storage_settings)[MergeTreeSetting::share_nested_offsets]);

        nested_sizes_sources_in_part.emplace();
        for (auto & sizes_source : sizes_sources)
            (*nested_sizes_sources_in_part)[Nested::extractTableName(sizes_source.name)].insert(std::move(sizes_source.name_in_part));
    }

    auto it = nested_sizes_sources_in_part->find(nested_name);
    return it == nested_sizes_sources_in_part->end() ? nullptr : &it->second;
}

bool IMergeTreeReader::isColumnDroppedByPendingMutation(const String & name_in_part) const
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
    return alter_conversions && alter_conversions->isColumnDropped(name_in_part, share_nested);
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
        shared_offsets_of_missing_defaults.clear();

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
        /// A partially read column is registered under its name in the part, which differs from the requested name
        /// during a pending rename.
        size_t num_columns_to_read = res_columns.size();
        bool missing = false;
        for (size_t i = 0; i < num_columns_to_read; i++)
        {
            if (!res_columns[i] || partially_read_columns.contains(columns_to_read[i].name))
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
            NameSet partially_read_requested_columns;
            NameSet requested_columns_without_sizes;
            auto requested_column = converted_requested_columns.begin();
            for (size_t i = 0; i < num_columns_to_read; i++, requested_column++)
            {
                if (partially_read_columns.contains(columns_to_read[i].name))
                    partially_read_requested_columns.insert(requested_column->name);
                if (columns_without_sizes_source.contains(columns_to_read[i].name))
                    requested_columns_without_sizes.insert(requested_column->name);
            }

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
                partially_read_requested_columns,
                storage_snapshot,
                frozen_column_names,
                share_nested,
                previous_step_columns,
                requested_columns_without_sizes,
                settings.reconcile_missing_defaults_with_shared_offsets ? &shared_offsets_of_missing_defaults : nullptr);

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

ExpressionActionsPtr IMergeTreeReader::getMissingDefaultsActions(const Block & input, const NamesAndTypesList & requested_columns) const
{
    WriteBufferFromOwnString structure;
    auto write_column = [&](const auto & column)
    {
        writeStringBinary(column.name, structure);
        writeStringBinary(column.type->getName(), structure);
    };

    writeVarUInt(input.columns(), structure);
    std::ranges::for_each(input, write_column);
    std::ranges::for_each(requested_columns, write_column);

    const String & key = structure.str();
    auto it = missing_defaults_actions.find(key);
    if (it != missing_defaults_actions.end())
        return it->second;

    /// The values are not passed, because constants among them would be folded into the expressions.
    Block header = input.cloneWithoutColumns();
    /// The analysis does not accept an empty list of columns. It drops the unused ones, so the expressions do not require the dummy.
    if (header.empty())
        addDummyColumnWithRowCount(header, 0);

    auto context_copy = createContextForDefaultExpressions();
    auto dag = DB::evaluateMissingDefaults(header, requested_columns, buildCombinedColumnsForDefaultExpressions(), context_copy);

    ExpressionActionsPtr actions;
    if (dag)
    {
        dag->addMaterializingOutputActions(/*materialize_sparse=*/ false);
        actions = std::make_shared<ExpressionActions>(std::move(*dag), ExpressionActionsSettings(context_copy->getSettingsRef()));
    }

    missing_defaults_actions.emplace(key, actions);
    return actions;
}

void IMergeTreeReader::evaluateMissingDefaults(
    Block additional_columns, Columns & res_columns, size_t num_rows, NameSet * columns_evaluated_from_defaults) const
{
    try
    {
        size_t num_columns = original_requested_columns.size();

        if (res_columns.size() != num_columns)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "invalid number of columns passed to MergeTreeReader::fillMissingColumns. "
                            "Expected {}, got {}", num_columns, res_columns.size());

        NameSet full_requested_columns_set;
        NamesAndTypesList full_requested_columns;

        /// `EPHEMERAL` columns are only among the columns of the table, not among the virtual columns.
        const auto & combined_columns = storage_snapshot->metadata->getColumns();

        /// A subcolumn with the name of an `EPHEMERAL` column (`a.size0` of an array `a` next to `a.size0 EPHEMERAL`) is not
        /// that column. In the default expressions the name means the `EPHEMERAL` column, as on insert, so the subcolumn
        /// is kept out of the block they are evaluated on, and is extracted from its column, not taken by its name.
        auto is_subcolumn_named_as_ephemeral = [&](const NameAndTypePair & column)
        {
            if (!column.isSubcolumn())
                return false;
            const auto * description = combined_columns.tryGet(column.name);
            return description && description->default_desc.kind == ColumnDefaultKind::Ephemeral;
        };

        /// The same holds for the columns read by the previous steps (e.g. `a.size0` read for `PREWHERE`): an `EPHEMERAL`
        /// column is never read, so a column with its name there is such a subcolumn.
        /// The block may become empty, the number of rows is passed to the expressions separately.
        for (const auto & column : combined_columns)
            if (column.default_desc.kind == ColumnDefaultKind::Ephemeral && additional_columns.has(column.name))
                additional_columns.erase(column.name);

        /// Columns that are materialized rather than computed from a default expression: the ones
        /// produced by earlier steps and the ones read from the part below. Only they can be used
        /// as a source of the current shared `Nested` offsets. A column that an earlier step itself
        /// evaluated from a `DEFAULT` describes the offsets as they were at that step, so it is not
        /// a valid source and is skipped here.
        NameSet materialized_columns;
        for (const auto & elem : additional_columns)
            if (!columns_evaluated_from_defaults || !columns_evaluated_from_defaults->contains(elem.name))
                materialized_columns.insert(elem.name);

        /// Columns read from the part by this very step. They already went through the patches and
        /// on-fly mutations of the preceding steps, so they take precedence as an offsets source.
        NameSet current_step_columns;

        /// Convert columns list to block. And convert subcolumns to full columns.
        /// Defaults should be executed on full columns to get correct values for subcolumns.
        /// TODO: rewrite with columns interface. It will be possible after changes in ExpressionActions.

        /// Positions filled below from the evaluated defaults, as opposed to columns read from the part.
        std::vector<UInt8> was_missing(num_columns);

        auto it = original_requested_columns.begin();
        for (size_t pos = 0; pos < num_columns; ++pos, ++it)
        {
            was_missing[pos] = res_columns[pos] == nullptr;

            if (res_columns[pos] && is_subcolumn_named_as_ephemeral(*it))
            {
                /// Already read, it is returned as is.
                continue;
            }

            if (res_columns[pos])
            {
                /// If column is already read, request it as is.
                if (full_requested_columns_set.emplace(it->name).second)
                    full_requested_columns.emplace_back(it->name, it->type);

                additional_columns.insert({res_columns[pos], it->type, it->name});
                materialized_columns.insert(it->name);
                current_step_columns.insert(it->name);
            }
            else
            {
                /// If column or subcolumn is missed, request full column for correct evaluation of defaults of subcolumns.
                auto name_in_storage = it->getNameInStorage();
                if (full_requested_columns_set.emplace(name_in_storage).second)
                    full_requested_columns.emplace_back(name_in_storage, it->getTypeInStorage());
            }
        }

        auto evaluate_defaults = [&](Block & block)
        {
            /// The block may have no columns to take the number of rows from, so it is passed separately.
            if (auto actions = getMissingDefaultsActions(block, full_requested_columns))
                actions->execute(block, num_rows);
        };

        const bool need_reconcile = settings.reconcile_missing_defaults_with_shared_offsets && !shared_offsets_of_missing_defaults.empty();

        /// The columns available before evaluating the defaults: they are never recomputed below.
        NameSet source_column_names;
        if (need_reconcile)
            source_column_names = additional_columns.getNameSet();

        evaluate_defaults(additional_columns);

        /// On reads that feed merges and mutations, a missing column recomputed from its default
        /// expression must stay consistent with the array sizes the part already stores through the
        /// shared offsets of its Nested structure (salvaged by the paired fillMissingColumns call);
        /// otherwise the merge would write it next to sibling subcolumns with different array sizes
        /// and corrupt the shared offsets of the new part. A filter may have been applied between the
        /// two calls; the row counts then do not match and the offsets are not applicable.
        ///
        /// Other defaults (e.g. `MATERIALIZED length(n.b)`) may be computed from such a column, and
        /// they must see the reconciled value, not the one the expression produced. So whenever the
        /// reconciliation changes a column, it is fixed to the reconciled value, the evaluated defaults
        /// that depend on it are dropped and evaluated again, until nothing changes. The defaults that
        /// do not depend on a fixed column are kept as they are, so a non-deterministic one (`rand64()`)
        /// is not evaluated a second time, which would make it disagree with the columns fixed from
        /// its first value. Each round fixes at least one more column, so the loop terminates.
        if (need_reconcile)
        {
            /// The columns of the table and the virtual columns with a default expression.
            const auto columns_for_defaults = buildCombinedColumnsForDefaultExpressions();

            /// Resolves a name required by a default expression, which may be a subcolumn (`tmp.size0`,
            /// `n.b.size0`), to the longest prefix that is a column of the table.
            auto resolve_to_column = [&](const String & required_name)
            {
                String prefix = required_name;
                while (!columns_for_defaults.has(prefix))
                {
                    auto last_dot = prefix.rfind('.');
                    if (last_dot == String::npos)
                        return required_name;
                    prefix.resize(last_dot);
                }
                return prefix;
            };

            /// Whether the default of @column_name transitively reads any column of @others except itself.
            auto depends_on_any = [&](const String & column_name, const auto & others)
            {
                NameSet visited{column_name};
                std::vector<String> to_visit{column_name};
                while (!to_visit.empty())
                {
                    auto current = std::move(to_visit.back());
                    to_visit.pop_back();

                    auto column_default = columns_for_defaults.getDefault(current);
                    if (!column_default || !column_default->expression)
                        continue;

                    auto expression = column_default->expression->clone();
                    RequiredSourceColumnsVisitor::Data columns_context;
                    RequiredSourceColumnsVisitor(columns_context).visit(expression);

                    for (const auto & required_name : columns_context.requiredColumns())
                    {
                        auto required_column = resolve_to_column(required_name);
                        for (const auto & [other_name, _] : others)
                        {
                            if (other_name != column_name
                                && (required_column == other_name || required_name == other_name
                                    || required_name.starts_with(other_name + ".")))
                                return true;
                        }

                        if (visited.emplace(required_column).second)
                            to_visit.push_back(required_column);
                    }
                }
                return false;
            };

            NameSet reconciled_column_names;
            while (true)
            {
                std::unordered_map<String, ColumnWithTypeAndName> changed_columns;

                it = original_requested_columns.begin();
                for (size_t pos = 0; pos < num_columns; ++pos, ++it)
                {
                    if (!was_missing[pos] || it->isSubcolumn() || reconciled_column_names.contains(it->name)
                        || changed_columns.contains(it->name) || !additional_columns.has(it->name))
                        continue;

                    auto offsets_it = shared_offsets_of_missing_defaults.find(it->name);
                    if (offsets_it == shared_offsets_of_missing_defaults.end() || offsets_it->second.empty())
                        continue;

                    auto column = additional_columns.getByName(it->name).column->convertToFullColumnIfConst()->convertToFullColumnIfSparse();
                    auto offsets = refreshSharedOffsetsFromSibling(
                        it->name, offsets_it->second, additional_columns, materialized_columns, current_step_columns, column->size());
                    if (offsets.empty() || offsets.front()->size() != column->size())
                        continue;

                    /// Returns the very same column if it already agrees with the offsets.
                    auto reconciled = reconcileEvaluatedDefaultWithSharedOffsets(column, it->type, offsets);
                    if (reconciled.get() != column.get())
                        changed_columns.emplace(it->name, ColumnWithTypeAndName{reconciled, it->type, it->name});
                }

                if (changed_columns.empty())
                    break;

                /// A changed column computed from another changed one is fixed only in a later round,
                /// after it is recomputed from the reconciled value of its dependency.
                std::unordered_map<String, ColumnWithTypeAndName> fixed_columns;
                for (const auto & [name, column] : changed_columns)
                    if (!depends_on_any(name, changed_columns))
                        fixed_columns.emplace(name, column);

                /// Column defaults cannot form a cycle, but make sure that the loop progresses anyway.
                if (fixed_columns.empty())
                    fixed_columns = std::move(changed_columns);

                /// Drop the evaluated defaults computed from the values that are replaced now, so that
                /// they are evaluated again from the reconciled values; keep all the others. The columns
                /// read from the part, the stored values of a `MATERIALIZED` column among them, are kept
                /// as they are: nothing proves that the current expression produced them (`MODIFY COLUMN`
                /// replaces the expression without rewriting the data), and they already agree with the
                /// shared offsets of the part.
                Names columns_to_recompute;
                for (const auto & column : additional_columns)
                {
                    if (!source_column_names.contains(column.name)
                        && !reconciled_column_names.contains(column.name)
                        && !fixed_columns.contains(column.name) && depends_on_any(column.name, fixed_columns))
                        columns_to_recompute.push_back(column.name);
                }
                for (const auto & name : columns_to_recompute)
                    additional_columns.erase(name);

                for (auto & [name, column] : fixed_columns)
                {
                    reconciled_column_names.insert(name);
                    additional_columns.getByName(name).column = std::move(column.column);
                }

                evaluate_defaults(additional_columns);
            }
        }

        /// Move columns from block.
        it = original_requested_columns.begin();
        for (size_t pos = 0; pos < num_columns; ++pos, ++it)
        {
            bool named_as_ephemeral = is_subcolumn_named_as_ephemeral(*it);
            if (named_as_ephemeral && res_columns[pos])
                continue;

            if (!named_as_ephemeral && additional_columns.has(it->name))
            {
                auto column = additional_columns.getByName(it->name).column;

                if (was_missing[pos] && columns_evaluated_from_defaults)
                    columns_evaluated_from_defaults->insert(it->name);

                res_columns[pos] = std::move(column);
                continue;
            }

            auto name_in_storage = it->getNameInStorage();

            if (was_missing[pos] && columns_evaluated_from_defaults)
                columns_evaluated_from_defaults->insert(it->name);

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

Columns IMergeTreeReader::refreshSharedOffsetsFromSibling(
    const String & column_name,
    const Columns & cached_offsets,
    const Block & block,
    const NameSet & materialized_columns,
    const NameSet & current_step_columns,
    size_t num_rows) const
{
    if (cached_offsets.empty() || !(*storage_settings)[MergeTreeSetting::share_nested_offsets])
        return cached_offsets;

    auto split = Nested::splitName(column_name);
    if (split.second.empty())
        return cached_offsets;

    /// Only subcolumns of a `Nested` structure share their outermost offsets. With `flatten_nested`
    /// (the default) the structure is stored as flat `n.a`, `n.b` array columns and there is no
    /// physical column `n`, so look for flattened siblings as well as for a non-flattened `Nested`.
    const auto & columns_description = storage_snapshot->metadata->getColumns();
    auto nested_column = columns_description.tryGetColumn(GetColumnsOptions::AllPhysical, split.first);
    bool is_nested = nested_column ? isNested(nested_column->type) : columns_description.hasNested(split.first);
    if (!is_nested)
        return cached_offsets;

    /// The cached offsets were taken from the part in `fillMissingColumns`. Patches and on-fly
    /// mutations applied between that call and this one can change the array sizes of the whole
    /// `Nested` structure, so a sibling subcolumn present in the block is the current truth for the
    /// shared level.
    /// A sibling read by the current step reflects every patch and on-fly mutation applied so far,
    /// while one carried over from an earlier step may predate the ones applied in between. Look for
    /// a current-step sibling first and only then fall back to the columns of the earlier steps.
    auto find_sibling_offsets = [&](const NameSet & candidates) -> ColumnPtr
    {
        for (const auto & elem : block)
        {
            if (elem.name == column_name || !elem.column || !candidates.contains(elem.name))
                continue;

            auto sibling = Nested::splitName(elem.name);
            if (sibling.second.empty() || sibling.first != split.first)
                continue;

            auto full_column = elem.column->convertToFullColumnIfConst()->convertToFullColumnIfSparse();
            const auto * array = typeid_cast<const ColumnArray *>(full_column.get());
            if (!array || array->size() != num_rows)
                continue;

            return array->getOffsetsPtr();
        }

        return nullptr;
    };

    ColumnPtr current_offsets = find_sibling_offsets(current_step_columns);
    if (!current_offsets)
        current_offsets = find_sibling_offsets(materialized_columns);

    if (!current_offsets)
        return cached_offsets;

    const auto & cached_data = assert_cast<const ColumnUInt64 &>(*cached_offsets.front()).getData();
    const auto & current_data = assert_cast<const ColumnUInt64 &>(*current_offsets).getData();
    if (cached_data.size() == current_data.size()
        && std::equal(cached_data.begin(), cached_data.end(), current_data.begin()))
        return cached_offsets;

    /// The shared level moved, so the deeper levels cached along with it no longer describe the
    /// same elements. Reconcile at the shared level only.
    return Columns{current_offsets};
}

void IMergeTreeReader::filterSharedOffsetsOfMissingDefaults(const ColumnPtr & filter, size_t result_size) const
{
    if (shared_offsets_of_missing_defaults.empty())
        return;

    const auto & filter_data = assert_cast<const ColumnUInt8 &>(*filter).getData();
    for (auto & [_, offsets] : shared_offsets_of_missing_defaults)
    {
        if (offsets.empty())
            continue;

        /// These are cumulative offsets, and only the outermost level is row-aligned: applying a row
        /// filter to them directly would keep the wrong array lengths (a kept row would inherit the
        /// cumulative offset of the rows dropped before it) and, at the inner levels, would not even
        /// match the filter size. Rebuild the array shape the offsets describe, filter that shape,
        /// and read the filtered offsets back off it.
        const auto & innermost_offsets = assert_cast<const ColumnUInt64 &>(*offsets.back()).getData();
        size_t data_size = innermost_offsets.empty() ? 0 : innermost_offsets.back();

        ColumnPtr shape = ColumnUInt8::create(data_size, UInt8(0));
        for (auto it = offsets.rbegin(); it != offsets.rend(); ++it)
            shape = ColumnArray::create(shape, *it);

        shape = shape->filter(filter_data, result_size);

        for (auto & level_offsets : offsets)
        {
            const auto & array = assert_cast<const ColumnArray &>(*shape);
            level_offsets = array.getOffsetsPtr();
            shape = array.getDataPtr();
        }
    }
}

bool IMergeTreeReader::isSubcolumnOffsetsOfNested(const String & name_in_storage, const NameAndTypePair & required_column) const
{
    if (!(*storage_settings)[MergeTreeSetting::share_nested_offsets])
        return false;

    /// We cannot read separate subcolumn with offsets from compact parts.
    if (!data_part_info_for_read->isWidePart())
        return false;

    /// The columns of a `Nested` share only the sizes of their outer arrays, the subcolumn `size0`.
    if (required_column.getSubcolumnName() != "size0")
        return false;

    auto split = Nested::splitName(name_in_storage);
    if (split.second.empty())
        return false;

    auto nested_column = part_columns.tryGetColumn(GetColumnsOptions::All, split.first);
    if (!nested_column || !isNested(nested_column->type))
        return false;

    /// A subcolumn named `size0` can also be something else, such as a `Tuple` element or a path of `JSON` (`n.j.size0` of
    /// `Nested(j JSON)`): reading the shared sizes for it would return other data.
    if (!SerializationArray::isTopLevelArraySizesSubcolumn(required_column))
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
    /// The columns of a `Nested` share the cache of its sizes, which such a column must not take.
    if (!columns_without_sizes_source.empty() && columns_without_sizes_source.contains(column_in_part.name))
        return column_in_part.name;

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

std::optional<NameAndTypePair> IMergeTreeReader::tryGetColumnInPart(
    const String & name_in_storage,
    const String & subcolumn_name,
    bool requested_as_nested,
    const std::optional<String> & nested_leaf_in_part) const
{
    auto name_in_part = Nested::concatenateName(name_in_storage, subcolumn_name);
    const auto & stored_columns = getStoredColumns();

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
    auto column_in_part = tryGetColumnInPart(name_pair.first, name_pair.second, requested_as_nested, nested_leaf_in_part);

    const auto & infos = data_part_info_for_read->getSerializationInfos();

    if (!column_in_part)
    {
        const auto & storage_name_in_part = nested_leaf_in_part ? *nested_leaf_in_part : name_pair.first;
        const bool in_place_of_dropped = stored_columns_without_dropped && isColumnDroppedByPendingMutation(storage_name_in_part);
        /// A subcolumn that a stored column lacks still reads the streams of that column, its sizes too.
        const bool storage_column_missing = !getStoredColumns().hasPhysical(storage_name_in_part);

        /// A column `a.x` requested as the subcolumn `x` of a `Nested` column `a` is missing from a part that has another
        /// kind of column `a`, such as a `JSON` column. The streams of the `Nested` column, like its shared sizes `a.size0`,
        /// must not be looked up in that column, so the column is read as the missing column `a.x` in its own right.
        if (requested_as_nested && !name_pair.second.empty())
        {
            auto parent_in_part = part_columns.tryGetPhysical(name_pair.first);
            if (parent_in_part && !isNested(parent_in_part->type))
            {
                NameAndTypePair missed_column{Nested::concatenateName(name_pair.first, name_pair.second), required_column.type};
                return {missed_column, IDataType::getSerialization(missed_column), false, in_place_of_dropped, storage_column_missing};
            }
        }

        DataTypePtr type_in_part = required_column.getTypeInStorage();
        DataTypePtr requested_type_in_part = required_column.type;

        /// A missing leaf renamed by a pending mutation stays a subcolumn of `n` under its part name: shared sizes are read once.
        if (requested_as_nested && nested_leaf_in_part && name_pair.second != required_column.getSubcolumnName())
        {
            const auto & subcolumn_name = required_column.getSubcolumnName();
            size_t leaf_in_part_length = nested_leaf_in_part->size() - name_pair.first.size() - 1;
            String rest = name_pair.second.size() > leaf_in_part_length ? name_pair.second.substr(leaf_in_part_length + 1) : String{};
            String leaf_name = rest.empty() ? subcolumn_name : subcolumn_name.substr(0, subcolumn_name.size() - rest.size() - 1);

            DataTypePtr leaf_type = assert_cast<const DataTypeArray &>(*required_column.getTypeInStorage()->getSubcolumnType(leaf_name)).getNestedType();
            type_in_part = createNested({leaf_type}, {name_pair.second.substr(0, leaf_in_part_length)});
        }

        bool frozen = false;

        /// With `share_nested_offsets`, a leaf of a `Nested` structure is requested as a subcolumn of
        /// its parent (`n.b` becomes the subcolumn `b` of `n`, see `Nested::convertToSubcolumns`), while
        /// the part records the marker under the flattened name of the leaf. Look the marker up under
        /// that name, otherwise the leaf would be recomputed from its current `DEFAULT` instead of being
        /// filled with the frozen type default, disagreeing with its siblings in the shared offsets.
        /// The leaf name may contain dots and may be followed by a subcolumn of the leaf (`b.size0`),
        /// so the longest leaf with a marker wins.
        String marker_column_name = name_pair.first;
        String marker_subcolumn_name = name_pair.second;
        const auto * missing = infos.getMissingColumnInfo(marker_column_name);
        if (!missing && !name_pair.second.empty() && isNested(required_column.getTypeInStorage()))
        {
            const String prefix = name_pair.first + ".";
            for (const auto & marker : infos.getMissingColumns())
            {
                if (!marker.name.starts_with(prefix))
                    continue;

                std::string_view leaf = std::string_view(marker.name).substr(prefix.size());
                if (!name_pair.second.starts_with(leaf)
                    || (name_pair.second.size() != leaf.size() && name_pair.second[leaf.size()] != '.'))
                    continue;

                if (missing && missing->name.size() >= marker.name.size())
                    continue;

                missing = &marker;
                marker_column_name = marker.name;
                marker_subcolumn_name = name_pair.second.size() == leaf.size() ? String{} : name_pair.second.substr(leaf.size() + 1);
            }
        }

        /// A subcolumn the marker type lacks is extracted from the converted parent, see `injectRequiredColumnsRecursively`.
        if (missing && !missing->type_name.empty()
            && !isSubcolumnMissingFromMarkerType(*data_part_info_for_read, marker_column_name, marker_subcolumn_name))
        {
            type_in_part = getStoredDataType(missing->type_name);
            requested_type_in_part = marker_subcolumn_name.empty()
                ? type_in_part
                : type_in_part->getSubcolumnType(marker_subcolumn_name);
            frozen = true;

            NameAndTypePair frozen_column{marker_column_name, marker_subcolumn_name, type_in_part, requested_type_in_part};
            return {frozen_column, IDataType::getSerialization(frozen_column), frozen};
        }

        NameAndTypePair missed_column{name_pair.first, name_pair.second, type_in_part, requested_type_in_part};
        return {missed_column, IDataType::getSerialization(missed_column), frozen, in_place_of_dropped, storage_column_missing};
    }

    /// The `Quantize` codec attaches a custom serialization that exposes companion subcolumns (`quantized`,
    /// `pq_codebook`) which the part's plain columns list (columns.txt) cannot represent - they round-trip to the bare
    /// type name and are lost. Honor that serialization directly: rebuilding it from the part's `SerializationInfo` via
    /// `IDataType::getSerialization(info)` would re-wrap it with the recorded kind stack and discard the companion
    /// streams, so the subcolumn read would fall back to recomputing it and fail. The same applies to the serialization
    /// the part stores, which is that re-wrapped one. This is restricted to that specific serialization (a Quantize
    /// column is always dense) so it does not interfere with the Default/Sparse kind stack of ordinary columns.
    const auto & type_in_storage = required_column.getTypeInStorage();
    if (const auto * custom = type_in_storage->getCustomSerialization();
        custom && typeidEquals(typeid(*custom), typeid(SerializationQuantizedVector)))
    {
        auto serialization = type_in_storage->getDefaultSerialization();
        if (required_column.isSubcolumn())
            serialization = type_in_storage->getSubcolumnSerialization(required_column.getSubcolumnName(), serialization);
        return {*column_in_part, serialization};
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

            const auto & column_in_part = columns_to_read[pos];
            if (column_in_part.type->equals(*name_and_type->type))
                continue;
            copy_block.insert({res_columns[pos], column_in_part.type, name_and_type->name});
        }

        if (copy_block.empty())
            return;

        DB::performRequiredConversions(copy_block, getColumns(),
            data_part_info_for_read->getContext(),
            storage_snapshot->metadata->getColumns());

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
IMergeTreeReader::findColumnForOffsets(const NameAndTypePair & required_column)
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
    const auto * sizes_sources = tryGetNestedSizesSourcesInPart(required_name_in_storage);
    if (!sizes_sources)
        return std::nullopt;

    auto required_offsets_streams = get_offsets_streams(getSerializationInPart(required_column), required_name_in_storage);

    size_t max_matched_streams = 0;
    std::optional<ColumnForOffsets> result;

    /// Find column that has maximal number of matching
    /// offsets columns with required_column.
    for (const auto & part_column : Nested::convertToSubcolumns(getStoredColumns().getAllPhysical()))
    {
        auto name_in_storage = Nested::extractTableName(part_column.name);
        if (name_in_storage != required_name_in_storage || !sizes_sources->contains(part_column.name))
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
