#include <cstddef>
#include <vector>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <functional>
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


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace
{
    using OffsetColumns = std::map<std::string, ColumnPtr>;

/// A `DEFAULT` expression may read a subcolumn of a column, e.g. `z DEFAULT a + b.x`. When the block holds the whole
/// parent `b` (read, or evaluated by an earlier wave or step), the expression reads `b.x` as an input of its own, which is
/// not in the block. Extracts every such input from its parent in the block.
void addSubcolumnInputsFromParents(Block & block, const ActionsDAG & dag)
{
    for (const auto * input : dag.getInputs())
    {
        const auto & name = input->result_name;
        if (block.has(name))
            continue;

        /// The longest parent first, as the name of a column may contain dots too.
        for (size_t pos = name.rfind('.'); pos != std::string::npos && pos != 0; pos = name.rfind('.', pos - 1))
        {
            const auto * parent = block.findByName(name.substr(0, pos));
            if (!parent)
                continue;

            auto subcolumn_name = name.substr(pos + 1);
            auto subcolumn_type = parent->type->tryGetSubcolumnType(subcolumn_name);
            if (!subcolumn_type)
                continue;

            block.insert({parent->type->getSubcolumn(subcolumn_name, parent->column), subcolumn_type, name});
            break;
        }
    }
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
                default_row = frozen_type->getSubcolumn(column_to_read.getSubcolumnName(), default_row);
            frozen_columns.push_back(
                {columns_to_read.size() - 1, column.getNameInStorage(), default_row->convertToFullColumnIfConst(), isOncePerBlockSubcolumn(column_to_read)});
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

DataTypePtr IMergeTreeReader::getColumnTypeBeforeConversions(size_t pos, const DataTypePtr & requested_type) const
{
    /// A column a pending mutation drops is not read from the part: it is filled from the current metadata in the requested type.
    if (isColumnDroppedByPendingMutation(pos))
        return requested_type;
    return columns_to_read[pos].type;
}

bool IMergeTreeReader::isColumnFrozen(size_t pos) const
{
    return std::ranges::any_of(frozen_columns, [pos](const FrozenColumn & frozen) { return frozen.index == pos; });
}

bool IMergeTreeReader::isColumnMissingInPart(size_t pos) const
{
    if (isColumnDroppedByPendingMutation(pos))
        return true;

    return !isColumnFrozen(pos) && !data_part_info_for_read->getColumnPosition(columns_to_read[pos].getNameInStorage()).has_value();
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

const IMergeTreeReader::DefaultExpressionsGraph & IMergeTreeReader::getDefaultExpressionsGraph() const
{
    if (default_expressions_graph)
        return *default_expressions_graph;

    auto graph = std::make_unique<DefaultExpressionsGraph>();
    auto combined_columns = buildCombinedColumnsForDefaultExpressions();
    const auto & columns_in_part = data_part_info_for_read->getColumnsDescription();
    const bool share_nested = (*storage_settings)[MergeTreeSetting::share_nested_offsets];

    auto get_name_in_storage = [&](const String & name)
    {
        if (auto column = combined_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name))
            return column->getNameInStorage();
        return name;
    };

    /// By the same rules as reading: a pending `RENAME COLUMN` reads the column under its old name, and the data of a
    /// column a pending `DROP COLUMN` invalidates is ignored, even if the name was added again.
    auto is_stored_in_part = [&](const String & name)
    {
        String name_in_part = name;
        if (alter_conversions && alter_conversions->isColumnRenamed(name))
            name_in_part = alter_conversions->getColumnOldName(name);
        else if (alter_conversions && alter_conversions->columnHasNewName(name))
            return false;

        if (!columns_in_part.has(name_in_part))
            return false;

        /// See `isColumnDroppedByPendingMutation`.
        return !alter_conversions || data_part_info_for_read->isProjectionPart()
            || (!alter_conversions->isColumnDropped(name_in_part, share_nested) && !alter_conversions->isColumnDropped(name, share_nested));
    };

    for (const auto & name : storage_snapshot->metadata->getColumnsRequiredForSortingKey())
        graph->sorting_key_columns.insert(get_name_in_storage(name));

    for (const auto & [name, default_description] : combined_columns.getDefaults())
    {
        if (!default_description.expression)
            continue;

        /// Only the source columns the expression reads, not the arguments of its lambdas or its aliases.
        RequiredSourceColumnsVisitor::Data columns_context;
        auto expression = default_description.expression->clone();
        RequiredSourceColumnsVisitor(columns_context).visit(expression);

        auto & inputs = graph->inputs[name];
        for (const auto & identifier : columns_context.requiredColumns())
        {
            auto input = get_name_in_storage(identifier);
            if (input != name)
                inputs.insert(std::move(input));
        }

        if (!is_stored_in_part(name))
            graph->missing_in_part.insert(name);
    }

    default_expressions_graph = std::move(graph);
    return *default_expressions_graph;
}

VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> IMergeTreeReader::getWavesOfDefaults(
    const NamesAndTypesList & columns, const VectorWithMemoryTracking<size_t> & positions, const NameSet & patched_columns) const
{
    const auto & graph = getDefaultExpressionsGraph();

    NameSet patched_columns_in_storage;
    for (const auto & column : columns)
    {
        if (patched_columns.contains(column.name))
            patched_columns_in_storage.insert(column.getNameInStorage());
    }

    /// The level of a column is the number of patched columns it reads one after another through the columns the part does not
    /// store. A column is evaluated after its patched inputs are evaluated and patched.
    UnorderedMapWithMemoryTracking<String, size_t> levels;
    std::function<size_t(const String &)> get_level = [&](const String & name) -> size_t
    {
        /// Under the invariant that the value of a sort-key column never changes, its inputs are not updated.
        if (graph.sorting_key_columns.contains(name))
            return 0;

        auto [level_it, inserted] = levels.emplace(name, 0);
        if (!inserted)
            return level_it->second;

        size_t level = 0;
        if (auto it = graph.inputs.find(name); it != graph.inputs.end())
        {
            for (const auto & input : it->second)
            {
                if (graph.missing_in_part.contains(input))
                    level = std::max(level, get_level(input) + (patched_columns_in_storage.contains(input) ? 1 : 0));
            }
        }

        levels[name] = level;
        return level;
    };

    VectorWithMemoryTracking<NameAndTypePair> columns_vector(columns.begin(), columns.end());
    MapWithMemoryTracking<size_t, VectorWithMemoryTracking<size_t>> positions_by_level;
    for (size_t pos : positions)
        positions_by_level[get_level(columns_vector.at(pos).getNameInStorage())].push_back(pos);

    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> waves;
    waves.reserve(positions_by_level.size());
    for (auto & [_, level_positions] : positions_by_level)
        waves.push_back(std::move(level_positions));

    return waves;
}

VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> IMergeTreeReader::getWavesOfMissingDefaults(const Columns & res_columns, const NameSet & patched_columns) const
{
    VectorWithMemoryTracking<bool> null_positions(res_columns.size());
    for (size_t pos = 0; pos < res_columns.size(); ++pos)
        null_positions[pos] = res_columns[pos] == nullptr;

    if (waves_of_missing_defaults && waves_of_missing_defaults->null_positions == null_positions
        && waves_of_missing_defaults->patched_columns == patched_columns)
        return waves_of_missing_defaults->waves;

    VectorWithMemoryTracking<size_t> positions;
    for (size_t pos = 0; pos < res_columns.size(); ++pos)
    {
        if (null_positions[pos])
            positions.push_back(pos);
    }

    auto waves = getWavesOfDefaults(original_requested_columns, positions, patched_columns);
    waves_of_missing_defaults = WavesOfMissingDefaults{std::move(null_positions), patched_columns, waves};
    return waves;
}

bool IMergeTreeReader::defaultsReadAnyOf(const NamesAndTypesList & columns, const NameSet & changed_columns_in_storage) const
{
    const auto & graph = getDefaultExpressionsGraph();

    UnorderedMapWithMemoryTracking<String, bool> reads_changed;
    std::function<bool(const String &)> reads = [&](const String & name) -> bool
    {
        auto [it, inserted] = reads_changed.emplace(name, false);
        if (!inserted)
            return it->second;

        bool result = false;
        if (auto inputs_it = graph.inputs.find(name); inputs_it != graph.inputs.end())
        {
            for (const auto & input : inputs_it->second)
            {
                if (changed_columns_in_storage.contains(input) || (graph.missing_in_part.contains(input) && reads(input)))
                {
                    result = true;
                    break;
                }
            }
        }

        reads_changed[name] = result;
        return result;
    };

    return std::ranges::any_of(columns, [&](const NameAndTypePair & column) { return reads(column.getNameInStorage()); });
}

bool IMergeTreeReader::isColumnOfSortingKey(const String & name_in_storage) const
{
    return getDefaultExpressionsGraph().sorting_key_columns.contains(name_in_storage);
}

void IMergeTreeReader::evaluateDefaults(Block & block, const NamesAndTypesList & columns_to_evaluate) const
{
    try
    {
        NameSet names_to_evaluate;
        for (const auto & column : columns_to_evaluate)
            names_to_evaluate.insert(column.name);

        /// The expressions read every column but the ones they produce.
        Block inputs;
        for (const auto & column : block)
        {
            if (!names_to_evaluate.contains(column.name))
                inputs.insert(column);
        }

        /// For the `DEFAULT` expressions that read no column at all.
        addDummyColumnWithRowCount(inputs, block.rows());

        /// Defaults are evaluated on full columns to get correct values for subcolumns.
        NameSet full_requested_columns_set;
        NamesAndTypesList full_requested_columns;
        for (const auto & column : columns_to_evaluate)
        {
            auto name_in_storage = column.getNameInStorage();
            if (full_requested_columns_set.emplace(name_in_storage).second)
                full_requested_columns.emplace_back(name_in_storage, column.getTypeInStorage());
        }

        auto context_copy = createContextForDefaultExpressions();
        auto combined_columns = buildCombinedColumnsForDefaultExpressions();

        auto dag = DB::evaluateMissingDefaults(inputs, full_requested_columns, combined_columns, context_copy);

        if (dag)
        {
            addSubcolumnInputsFromParents(inputs, *dag);
            dag->addMaterializingOutputActions(/*materialize_sparse=*/ false);
            auto actions = std::make_shared<ExpressionActions>(
                std::move(*dag),
                ExpressionActionsSettings(context_copy->getSettingsRef()));
            actions->execute(inputs);
        }

        for (const auto & column : columns_to_evaluate)
        {
            auto & result = block.getByName(column.name);

            if (inputs.has(column.name))
                result.column = inputs.getByName(column.name).column;
            else if (column.isSubcolumn())
                result.column = tryGetSubcolumnFromBlock(inputs, column.getTypeInStorage(), column);
            else
                result.column = inputs.getByName(column.getNameInStorage()).column;
        }
    }
    catch (Exception & e)
    {
        const auto & part_storage = data_part_info_for_read->getDataPartStorage();
        e.addMessage(
            "(while reading from part " + part_storage->getFullPath()
            + " located on disk " + part_storage->getDiskName()
            + " of type " + part_storage->getDiskType() + ")");
        throw;
    }
}

void IMergeTreeReader::performConversionsWithDefaults(
    Block & block, const NamesAndTypesList & required_columns, const NameSet & columns_with_nulls_to_default) const
{
    DB::performRequiredConversions(
        block,
        required_columns,
        data_part_info_for_read->getContext(),
        storage_snapshot->metadata->getColumns().getDefaults(),
        /*forbid_default_defaults=*/ false,
        columns_with_nulls_to_default);
}

void IMergeTreeReader::evaluateMissingDefaults(
    Block additional_columns, Columns & res_columns, const DataTypes & types, const VectorWithMemoryTracking<size_t> * positions) const
{
    try
    {
        size_t num_columns = original_requested_columns.size();

        if (res_columns.size() != num_columns)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "invalid number of columns passed to MergeTreeReader::fillMissingColumns. "
                            "Expected {}, got {}", num_columns, res_columns.size());

        if (!types.empty() && types.size() != num_columns)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "invalid number of types passed to MergeTreeReader::evaluateMissingDefaults. "
                            "Expected {}, got {}", num_columns, types.size());

        VectorWithMemoryTracking<bool> is_evaluated(num_columns, positions == nullptr);
        if (positions)
        {
            for (size_t pos : *positions)
                is_evaluated.at(pos) = true;
        }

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
                /// If column is already read, request it as is, in the type it has: before the alter conversions it is
                /// the type in the part.
                const auto & type = types.empty() ? it->type : types[pos];
                if (full_requested_columns_set.emplace(it->name).second)
                    full_requested_columns.emplace_back(it->name, type);

                additional_columns.insert({res_columns[pos], type, it->name});
            }
            else if (is_evaluated[pos])
            {
                /// If column or subcolumn is missed, request full column for correct evaluation of defaults of subcolumns.
                auto name_in_storage = it->getNameInStorage();
                if (full_requested_columns_set.emplace(name_in_storage).second)
                    full_requested_columns.emplace_back(name_in_storage, it->getTypeInStorage());
            }
        }

        auto context_copy = createContextForDefaultExpressions();
        auto combined_columns = buildCombinedColumnsForDefaultExpressions();

        auto dag = DB::evaluateMissingDefaults(
            additional_columns,
            full_requested_columns,
            combined_columns,
            context_copy);

        if (dag)
        {
            addSubcolumnInputsFromParents(additional_columns, *dag);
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
            if (!res_columns[pos] && !is_evaluated[pos])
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

String IMergeTreeReader::getColumnNameInPart(const NameAndTypePair & required_column) const
{
    auto name_pair = getStorageAndSubcolumnNameInPart(required_column);
    return Nested::concatenateName(name_pair.first, name_pair.second);
}

std::pair<String, String> IMergeTreeReader::getStorageAndSubcolumnNameInPart(const NameAndTypePair & required_column) const
{
    auto name_in_storage = required_column.getNameInStorage();
    auto subcolumn_name = required_column.getSubcolumnName();

    if (alter_conversions->isColumnRenamed(name_in_storage))
    {
        name_in_storage = alter_conversions->getColumnOldName(name_in_storage);
    }
    else if (!subcolumn_name.empty() && isNested(required_column.getTypeInStorage()))
    {
        /** A leaf of a Nested column is requested as a subcolumn of its parent (`n.z` becomes the
          * subcolumn `z` of `n`, see `Nested::convertToSubcolumns`), while a pending rename of that
          * leaf is recorded under the flattened name `n.z`. The lookup above asks for the parent and
          * misses it, so the part is searched for a column that only exists there under its old name
          * and the values are read as defaults while the mutation is pending.
          */
        /// The leaf name may itself contain dots (`n.b.c` is the leaf `b.c` of `n`, see `Nested::splitName`),
        /// and it may be followed by a real subcolumn of the leaf (`.size0`, `.null`), so the leaf is found
        /// among the elements of the Nested type in the current metadata. The longest matching element wins:
        /// the leaves `x` and `x.y` may coexist, and a read of `x.y` must not be taken for the subcolumn `y`
        /// of the leaf `x`, which could have a pending rename of its own.
        const auto & nested_names = typeid_cast<const DataTypeNestedCustomName &>(*required_column.getTypeInStorage()->getCustomName()).getNames();

        std::optional<size_t> leaf_length;
        for (const auto & element_name : nested_names)
        {
            bool is_prefix = subcolumn_name.starts_with(element_name)
                && (subcolumn_name.size() == element_name.size() || subcolumn_name[element_name.size()] == '.');

            if (is_prefix && (!leaf_length || element_name.size() > *leaf_length))
                leaf_length = element_name.size();
        }

        if (leaf_length)
        {
            auto leaf_name = Nested::concatenateName(name_in_storage, subcolumn_name.substr(0, *leaf_length));

            if (alter_conversions->isColumnRenamed(leaf_name))
            {
                /// A rename cannot move a leaf to another Nested column, so the parent stays the same.
                auto old_leaf_split = Nested::splitName(alter_conversions->getColumnOldName(leaf_name));
                auto leaf_subcolumn_name = *leaf_length < subcolumn_name.size() ? subcolumn_name.substr(*leaf_length + 1) : String{};

                name_in_storage = old_leaf_split.first;
                subcolumn_name = Nested::concatenateName(old_leaf_split.second, leaf_subcolumn_name);
            }
        }
    }

    /// A special case when we read subcolumn of shared offsets of Nested.
    /// E.g. instead of requested column "n.arr1.size0" we must read column "n.size0" from disk.
    if (isSubcolumnOffsetsOfNested(name_in_storage, required_column))
        name_in_storage = Nested::splitName(name_in_storage).first;

    return {name_in_storage, subcolumn_name};
}

std::optional<NameAndTypePair> IMergeTreeReader::tryGetColumnInPart(const String & name_in_storage, const String & subcolumn_name) const
{
    auto name_in_part = Nested::concatenateName(name_in_storage, subcolumn_name);

    auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withRegularSubcolumns();
    if (auto column_in_part = part_columns.tryGetColumn(options, name_in_part))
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
    return part_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name_in_part);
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
    auto name_pair = getStorageAndSubcolumnNameInPart(required_column);
    auto column_in_part = tryGetColumnInPart(name_pair.first, name_pair.second);

    const auto & infos = data_part_info_for_read->getSerializationInfos();

    if (!column_in_part)
    {
        DataTypePtr type_in_part = required_column.getTypeInStorage();
        DataTypePtr requested_type_in_part = required_column.type;
        bool frozen = false;
        /// A subcolumn the marker type lacks is extracted from the converted parent, see `injectRequiredColumnsRecursively`.
        if (const auto * missing = infos.getMissingColumnInfo(name_pair.first); missing && !missing->type_name.empty()
            && !isSubcolumnMissingFromMarkerType(*data_part_info_for_read, name_pair.first, name_pair.second))
        {
            type_in_part = DataTypeFactory::instance().get(missing->type_name);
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

void IMergeTreeReader::performRequiredConversions(
    Columns & res_columns, const DataTypes & types, const NameSet & columns_with_nulls_to_default) const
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

            /// Inserted even without a conversion, as an input of the `DEFAULT` expressions of other conversions.
            if (!types.empty() && types[pos])
            {
                copy_block.insert({res_columns[pos], types[pos], name_and_type->name});
                continue;
            }

            auto type_before_conversions = getColumnTypeBeforeConversions(pos, name_and_type->type);
            if (type_before_conversions->equals(*name_and_type->type))
                continue;
            copy_block.insert({res_columns[pos], type_before_conversions, name_and_type->name});
        }

        if (copy_block.empty())
            return;

        DB::performRequiredConversions(copy_block, getColumns(),
            data_part_info_for_read->getContext(),
            storage_snapshot->metadata->getColumns().getDefaults(),
            /*forbid_default_defaults=*/ false,
            columns_with_nulls_to_default);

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
