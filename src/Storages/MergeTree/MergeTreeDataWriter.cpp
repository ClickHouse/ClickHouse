#include <algorithm>
#include <base/pathToString.h>
#include <memory>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/ColumnsHashing/Hash128ManyRows.h>
#include <Common/assert_cast.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Disks/createVolume.h>
#include <IO/HashingWriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/AggregationCommon.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/InsertDeduplication.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/MergedBlockOutputStream.h>
#include <Storages/MergeTree/RowOrderOptimizer.h>
#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>
#include <Common/ColumnsHashing.h>
#include <Common/DateLUTImpl.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/HashTable/HashMap.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/SessionTimezoneBlockerInThread.h>
#include <Common/intExp.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Common/quoteString.h>

#include <Interpreters/parseIdentifiersOrStringLiteralsWithSettings.h>
#include <Parsers/ASTSetQuery.h>
#include <Processors/TTL/ITTLAlgorithm.h>
#include <Processors/Merges/Algorithms/ReplacingSortedAlgorithm.h>
#include <Processors/Merges/Algorithms/MergingSortedAlgorithm.h>
#include <Processors/Merges/Algorithms/CollapsingSortedAlgorithm.h>
#include <Processors/Merges/Algorithms/SummingSortedAlgorithm.h>
#include <Processors/Merges/Algorithms/AggregatingSortedAlgorithm.h>
#include <Processors/Merges/Algorithms/VersionedCollapsingAlgorithm.h>
#include <Processors/Merges/Algorithms/GraphiteRollupSortedAlgorithm.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/DeduplicationTokenTransforms.h>

#include <fmt/ranges.h>

namespace ProfileEvents
{
    extern const Event MergeTreeDataWriterBlocks;
    extern const Event MergeTreeDataWriterBlocksAlreadySorted;
    extern const Event MergeTreeDataWriterRows;
    extern const Event MergeTreeDataWriterUncompressedBytes;
    extern const Event MergeTreeDataWriterCompressedBytes;
    extern const Event MergeTreeDataWriterSortingBlocksMicroseconds;
    extern const Event MergeTreeDataWriterMergingBlocksMicroseconds;
    extern const Event MergeTreeDataWriterProjectionsCalculationMicroseconds;
    extern const Event MergeTreeDataProjectionWriterBlocks;
    extern const Event MergeTreeDataProjectionWriterBlocksAlreadySorted;
    extern const Event MergeTreeDataProjectionWriterRows;
    extern const Event MergeTreeDataProjectionWriterUncompressedBytes;
    extern const Event MergeTreeDataProjectionWriterCompressedBytes;
    extern const Event MergeTreeDataProjectionWriterSortingBlocksMicroseconds;
    extern const Event MergeTreeDataProjectionWriterMergingBlocksMicroseconds;
    extern const Event MergeTreeDataWriterStatisticsCalculationMicroseconds;
    extern const Event RejectedInserts;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool finalize_projection_parts_synchronously;
    extern const SettingsBool materialize_skip_indexes_on_insert;
    extern const SettingsString exclude_materialize_skip_indexes_on_insert;
    extern const SettingsBool materialize_statistics_on_insert;
    extern const SettingsString exclude_materialize_statistics_on_insert;
    extern const SettingsUInt64 materialize_statistics_on_insert_max_table_size;
    extern const SettingsBool optimize_on_insert;
    extern const SettingsBool throw_on_max_partitions_per_insert_block;
    extern const SettingsUInt64 min_free_disk_bytes_to_perform_insert;
    extern const SettingsFloat min_free_disk_ratio_to_perform_insert;
    extern const SettingsUInt64 unique_key_max_encoded_size;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool add_implicit_is_deleted_column_constraint_for_replacing_engine;
    extern const MergeTreeSettingsBool add_implicit_sign_column_constraint_for_collapsing_engine;
    extern const MergeTreeSettingsBool assign_part_uuids;
    extern const MergeTreeSettingsBool enable_tuple_subfield_pruning;
    extern const MergeTreeSettingsUInt64 max_bytes_to_buffer_for_packed_part;
    extern const MergeTreeSettingsBool fsync_after_insert;
    extern const MergeTreeSettingsBool fsync_part_directory;
    extern const MergeTreeSettingsUniqueKeyConflictAction unique_key_conflict_action;
    extern const MergeTreeSettingsBool materialize_skip_indexes_on_merge;
    extern const MergeTreeSettingsString exclude_materialize_skip_indexes_on_merge;
    extern const MergeTreeSettingsUInt64 min_free_disk_bytes_to_perform_insert;
    extern const MergeTreeSettingsFloat min_free_disk_ratio_to_perform_insert;
    extern const MergeTreeSettingsBool optimize_row_order;
    extern const MergeTreeSettingsBool optimize_row_order_if_no_order_by;
    extern const MergeTreeSettingsBool compute_exact_num_defaults_for_sparse_columns;
    extern const MergeTreeSettingsFloat ratio_of_defaults_for_sparse_serialization;
    extern const MergeTreeSettingsMergeTreeSerializationInfoVersion serialization_info_version;
    extern const MergeTreeSettingsBool skip_empty_columns_on_insert;
    extern const MergeTreeSettingsMergeTreeStringSerializationVersion string_serialization_version;
    extern const MergeTreeSettingsMergeTreeNullableSerializationVersion nullable_serialization_version;
    extern const MergeTreeSettingsBool propagate_types_serialization_versions_to_nested_types;
    extern const MergeTreeSettingsMergeTreeMapSerializationVersion map_serialization_version;
    extern const MergeTreeSettingsMergeTreeMapSerializationVersion map_serialization_version_for_zero_level_parts;
    extern const MergeTreeSettingsBool materialize_projections_on_insert;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int TOO_MANY_PARTS;
    extern const int NOT_ENOUGH_SPACE;
}

namespace
{

/// Rejects invalid values of the `sign` column of `CollapsingMergeTree` and `VersionedCollapsingMergeTree` and of the
/// `is_deleted` column of `ReplacingMergeTree`. The insert-time merge (`optimize_on_insert`) rejects them too, except for
/// `VersionedCollapsingMergeTree`, but it can be disabled, and background merges keep such rows or fail on them.
void checkSignAndIsDeletedColumns(const Block & block, const MergeTreeData::MergingParams & merging_params, const MergeTreeSettings & settings)
{
    if ((merging_params.mode == MergeTreeData::MergingParams::Collapsing
            || merging_params.mode == MergeTreeData::MergingParams::VersionedCollapsing)
        && settings[MergeTreeSetting::add_implicit_sign_column_constraint_for_collapsing_engine])
    {
        const auto column = block.getColumnOrSubcolumnByName(merging_params.sign_column).column->convertToFullIfWrapped();
        const auto & signs = assert_cast<const ColumnInt8 &>(*column).getData();
        bool all_valid = true;
        for (const Int8 sign : signs)
            all_valid &= (sign == 1) | (sign == -1);
        if (!all_valid)
        {
            const Int8 sign = *std::ranges::find_if(signs, [](Int8 value) { return value != 1 && value != -1; });
            throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect data: Sign = {} (must be 1 or -1).", static_cast<Int32>(sign));
        }
    }
    else if (merging_params.mode == MergeTreeData::MergingParams::Replacing && !merging_params.is_deleted_column.empty()
        && settings[MergeTreeSetting::add_implicit_is_deleted_column_constraint_for_replacing_engine])
    {
        const auto column = block.getColumnOrSubcolumnByName(merging_params.is_deleted_column).column->convertToFullIfWrapped();
        const auto & values = assert_cast<const ColumnUInt8 &>(*column).getData();
        UInt8 all_bits = 0;
        for (const UInt8 value : values)
            all_bits |= value;
        if (all_bits > 1)
        {
            const UInt8 value = *std::ranges::find_if(values, [](UInt8 v) { return v > 1; });
            throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect data: is_deleted = {} (must be 1 or 0).", static_cast<UInt32>(value));
        }
    }
}

bool isOptimizeRowOrderExplicitlySet(const SettingsChanges & settings_changes)
{
    return settings_changes.tryGet("optimize_row_order") != nullptr;
}

}

void buildScatterSelector(
        const ColumnRawPtrs & columns,
        PODArray<size_t> & partition_num_to_first_row,
        IColumn::Selector & selector,
        size_t max_parts,
        ContextPtr context)
{
    /// Use generic hashed variant since partitioning is unlikely to be a bottleneck.
    using Data = HashMap<UInt128, size_t, UInt128TrivialHash>;
    Data partitions_map;

    size_t num_rows = columns[0]->size();
    size_t partitions_count = 0;
    size_t throw_on_limit = context->getSettingsRef()[Setting::throw_on_max_partitions_per_insert_block];

    ColumnsHashing::Hash128InOrder hashes(columns, num_rows);
    for (size_t i = 0; i < num_rows; ++i)
    {
        Data::key_type key = hashes.get(i);
        typename Data::LookupResult it = nullptr;
        bool inserted = false;
        partitions_map.emplace(key, it, inserted);

        if (inserted)
        {
            if (max_parts && partitions_count >= max_parts && throw_on_limit)
            {
                ProfileEvents::increment(ProfileEvents::RejectedInserts);
                throw Exception(ErrorCodes::TOO_MANY_PARTS,
                                "Too many partitions for single INSERT block (more than {}). "
                                "The limit is controlled by 'max_partitions_per_insert_block' setting. "
                                "Large number of partitions is a common misconception. "
                                "It will lead to severe negative performance impact, including slow server startup, "
                                "slow INSERT queries and slow SELECT queries. Recommended total number of partitions "
                                "for a table is under 1000..10000. Please note, that partitioning is not intended "
                                "to speed up SELECT queries (ORDER BY key is sufficient to make range queries fast). "
                                "Partitions are intended for data manipulation (DROP PARTITION, etc).", max_parts);
            }

            partition_num_to_first_row.push_back(i);
            it->getMapped() = partitions_count;

            ++partitions_count;

            /// Optimization for common case when there is only one partition - defer selector initialization.
            if (partitions_count == 2)
            {
                selector = IColumn::Selector(num_rows);
                std::fill(selector.begin(), selector.begin() + i, 0);
            }
        }

        if (partitions_count > 1)
            selector[i] = it->getMapped();
    }
    // Checking partitions per insert block again here outside the loop above
    // so we can log the total number of partitions that would have parts created
    if (max_parts && partitions_count >= max_parts && !throw_on_limit)
    {
        const auto & client_info = context->getClientInfo();
        LoggerPtr log = getLogger("MergeTreeDataWriter");

        LOG_WARNING(log, "INSERT query from initial_user {} (query ID: {}) inserted a block "
                         "that created parts in {} partitions. This is being logged "
                         "rather than throwing an exception as throw_on_max_partitions_per_insert_block=false.",
                         client_info.initial_user, client_info.initial_query_id, partitions_count);
    }
}

namespace
{

void updateTTLInfoValue(MergeTreeDataPartTTLInfo & ttl_info, time_t value, bool zero_ttl_never_expires)
{
    if (zero_ttl_never_expires)
        ttl_info.updateZeroAsNever(value);
    else
        ttl_info.update(value);
}

template <bool with_where, typename TTLType, typename WhereColumnType, typename ValueExtractor>
void updateTTLInfo(
    MergeTreeDataPartTTLInfo & ttl_info,
    PaddedSpan<const TTLType> ttl_data,
    const WhereColumnType * where_column,
    bool zero_ttl_never_expires,
    ValueExtractor && value_extractor)
{
    for (size_t i = 0; i < ttl_data.size(); ++i)
    {
        if constexpr (with_where)
        {
            /// Update ttl info only if row passes the filter.
            /// Rows that don't pass the filter should not affect TTL.
            if (where_column->getBool(i))
            {
                auto value = value_extractor(ttl_data[i]);
                updateTTLInfoValue(ttl_info, value, zero_ttl_never_expires);
            }
        }
        else
        {
            auto value = value_extractor(ttl_data[i]);
            updateTTLInfoValue(ttl_info, value, zero_ttl_never_expires);
        }
    }
}

template <bool with_where, typename WhereColumnType>
void updateTTLInfo(
    MergeTreeDataPartTTLInfo & ttl_info, const IColumn & ttl_column, const WhereColumnType * where_column, bool zero_ttl_never_expires)
{
    const auto & date_lut = DateLUT::serverTimezoneInstance();

    if (const ColumnUInt16 * column_date = typeid_cast<const ColumnUInt16 *>(&ttl_column))
    {
        updateTTLInfo<with_where>(ttl_info, column_date->getData(), where_column, zero_ttl_never_expires, [&date_lut](UInt16 val)
        {
            return date_lut.fromDayNum(DayNum(val));
        });
    }
    else if (const ColumnUInt32 * column_date_time = typeid_cast<const ColumnUInt32 *>(&ttl_column))
    {
        updateTTLInfo<with_where>(ttl_info, column_date_time->getData(), where_column, zero_ttl_never_expires, [](UInt32 val)
        {
            return val;
        });
    }
    else if (const ColumnInt32 * column_date_32 = typeid_cast<const ColumnInt32 *>(&ttl_column))
    {
        updateTTLInfo<with_where>(ttl_info, column_date_32->getData(), where_column, zero_ttl_never_expires, [&date_lut](Int32 val)
        {
            return date_lut.fromDayNum(ExtendedDayNum(val));
        });
    }
    else if (const ColumnDateTime64 * column_date_time_64 = typeid_cast<const ColumnDateTime64 *>(&ttl_column))
    {
        updateTTLInfo<with_where>(ttl_info, column_date_time_64->getData(), where_column, zero_ttl_never_expires, [scale = column_date_time_64->getScale()](DateTime64 val)
        {
            return val / intExp10OfSize<Int64>(scale);
        });
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type ({}) of result TTL column", ttl_column.getName());
    }
}

void updateTTLInfo(
    MergeTreeDataPartTTLInfo & ttl_info, const IColumn & ttl_column, const IColumn * where_column, bool zero_ttl_never_expires)
{
    if (where_column)
    {
        /// Add specialization for UInt8 because it's the most common type for filter
        if (const auto * where_column_uint8 = typeid_cast<const ColumnUInt8 *>(where_column))
            updateTTLInfo<true>(ttl_info, ttl_column, where_column_uint8, zero_ttl_never_expires);
        else
            updateTTLInfo<true>(ttl_info, ttl_column, where_column, zero_ttl_never_expires);
    }
    else
    {
        updateTTLInfo<false>(ttl_info, ttl_column, where_column, zero_ttl_never_expires);
    }
}

template <typename ColumnType>
bool hasRowsInFilter(const ColumnType & where_column)
{
    for (size_t i = 0; i < where_column.size(); ++i)
    {
        if (where_column.getBool(i))
            return true;
    }
    return false;
}

bool hasRowsInFilter(const IColumn & where_column)
{
    /// Add specialization for UInt8 because it's the most common type for filter
    if (const auto * where_column_uint8 = typeid_cast<const ColumnUInt8 *>(&where_column))
        return hasRowsInFilter(*where_column_uint8);
    else
        return hasRowsInFilter<IColumn>(where_column);
}

void updateTTLInfoConst(
    MergeTreeDataPartTTLInfo & ttl_info, const ColumnConst & ttl_column, const IColumn * where_column, bool zero_ttl_never_expires)
{
    if (where_column && !hasRowsInFilter(*where_column))
        return;

    if (typeid_cast<const ColumnUInt16 *>(&ttl_column.getDataColumn()))
    {
        const auto & date_lut = DateLUT::serverTimezoneInstance();
        updateTTLInfoValue(ttl_info, date_lut.fromDayNum(DayNum(ttl_column.getValue<UInt16>())), zero_ttl_never_expires);
    }
    else if (typeid_cast<const ColumnUInt32 *>(&ttl_column.getDataColumn()))
    {
        updateTTLInfoValue(ttl_info, ttl_column.getValue<UInt32>(), zero_ttl_never_expires);
    }
    else if (typeid_cast<const ColumnInt32 *>(&ttl_column.getDataColumn()))
    {
        const auto & date_lut = DateLUT::serverTimezoneInstance();
        updateTTLInfoValue(ttl_info, date_lut.fromDayNum(ExtendedDayNum(ttl_column.getValue<Int32>())), zero_ttl_never_expires);
    }
    else if (const ColumnDateTime64 * column_date_time_64 = typeid_cast<const ColumnDateTime64 *>(&ttl_column.getDataColumn()))
    {
        updateTTLInfoValue(
            ttl_info, ttl_column.getValue<DateTime64>() / intExp10OfSize<Int64>(column_date_time_64->getScale()), zero_ttl_never_expires);
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type ({}) of result TTL column", ttl_column.getName());
    }

}

/// Computes ttls and updates ttl infos
void updateTTL(
    const ContextPtr & context,
    const TTLDescription & ttl_entry,
    IMergeTreeDataPart::TTLInfos & ttl_infos,
    MergeTreeDataPartTTLInfo & ttl_info,
    const Block & block,
    bool update_part_min_max_ttls,
    bool zero_ttl_never_expires)
{
    SessionTimezoneBlockerInThread session_timezone_blocker;
    auto expr_and_set = ttl_entry.buildExpression(context);
    for (auto & subquery : expr_and_set.sets->getSubqueries())
        subquery->buildSetInplace(context);

    auto ttl_column = ITTLAlgorithm::executeExpressionAndGetColumn(expr_and_set.expression, block, ttl_entry.result_column);
    /// In some cases block can contain Sparse columns (for example, during direct deserialization into Sparse in input formats).
    ttl_column = ttl_column->convertToFullColumnIfSparse();
    ColumnPtr where_column;

    if (ttl_entry.where_expression_ast)
    {
        auto where_expr_and_set = ttl_entry.buildWhereExpression(context);
        for (auto & subquery : where_expr_and_set.sets->getSubqueries())
            subquery->buildSetInplace(context);

        where_column = ITTLAlgorithm::executeExpressionAndGetColumn(where_expr_and_set.expression, block, ttl_entry.where_result_column);
        if (where_column)
            where_column = where_column->convertToFullColumnIfConst();
    }

    if (const ColumnConst * column_const = typeid_cast<const ColumnConst *>(ttl_column.get()))
    {
        updateTTLInfoConst(ttl_info, *column_const, where_column.get(), zero_ttl_never_expires);
    }
    else
    {
        updateTTLInfo(ttl_info, *ttl_column, where_column.get(), zero_ttl_never_expires);
    }

    if (update_part_min_max_ttls)
        ttl_infos.updatePartMinMaxTTL(ttl_info);
}

void addSubcolumnsFromSortingKeyAndSkipIndicesExpression(const ExpressionActionsPtr & expr, Block & block, const ColumnsDescription & table_columns)
{
    /// Iterate over required columns in the expression and check if block doesn't have this column.
    /// It can happen only if required column is a actually a subcolumn of some column in the block.
    /// In this case we should add this subcolumn to the block as a separate column so it can be
    /// processed as a separate input in the expression actions.
    for (const auto & required_column : expr->getRequiredColumns())
    {
        if (!block.has(required_column))
            block.insert(table_columns.getSubcolumnFromBlock(block, required_column));
    }
}

MergeTreeIndices collectSkipIndicesToMaterialize(
    const StorageMetadataPtr & metadata_snapshot,
    bool materialize_skip_indexes,
    const String & exclude_indexes_string,
    const Settings & settings,
    const MergeTreeSettings & merge_tree_settings)
{
    MergeTreeIndices indices;
    if (!materialize_skip_indexes)
        return indices;

    std::unordered_set<String> exclude_index_names;
    if (!exclude_indexes_string.empty())
        exclude_index_names = parseIdentifiersOrStringLiteralsToSet(exclude_indexes_string, settings);

    /// Indices looking into virtual columns can't be correctly built at this stage.
    auto is_virtual_column_index = [&metadata_snapshot](const IndexDescription & index)
    {
        for (const auto & required_column : index.column_names)
            if (metadata_snapshot->isVirtualColumn(required_column))
                return true;

        return false;
    };

    for (const auto & index : metadata_snapshot->getSecondaryIndices())
    {
        if (exclude_index_names.contains(index.name))
            continue;

        if (is_virtual_column_index(index))
            continue;

        auto index_ptr = MergeTreeIndexFactory::instance().get(metadata_snapshot, index, merge_tree_settings);

        /// Inert indices (a removed index type kept only for attach compatibility) hold no data and
        /// cannot be materialized. Skip them so inserts into an attached legacy table do not throw.
        if (index_ptr->isInert())
            continue;

        indices.emplace_back(std::move(index_ptr));
    }

    return indices;
}

bool typeBlocksWholesalePruning(const DataTypePtr & type);

/// Recurse into the column at `path` (matching the layout of `full_type`) and add the
/// dotted leaf-subfield names of every all-default subtree into `expired`.
/// `path` is the dotted name reached so far ("data", "data.c2s", "data.c2s.gold").
///
/// The collected names are dotted subfield paths rooted at the top-level column,
/// suitable for `IMergedBlockOutputStream::removeEmptyColumnsFromPart` to prune
/// the corresponding substream files and narrow the column's Tuple type.
void collectExpiredLeavesRecursive(
    const String & path,
    const DataTypePtr & type,
    const IColumn & column,
    NameSet & expired)
{
    /// A constant column (for example, a constant `Tuple` expression in `INSERT SELECT`)
    /// holds a single value repeated for every row, so the subtree is all-default
    /// exactly when that single value is. Unwrap it to reach the per-element columns
    /// of the nested `ColumnTuple`.
    if (const auto * const_column = typeid_cast<const ColumnConst *>(&column))
    {
        collectExpiredLeavesRecursive(path, type, const_column->getDataColumn(), expired);
        return;
    }

    /// Skip types whose "all-zero memory" doesn't coincide with the type-default
    /// produced by `insertDefaultInto` on read. `Enum8`/`Enum16` are stored as `Int8`/
    /// `Int16` so `ColumnVector::hasOnlyTypeDefaults` reports true for an all-`0` column
    /// even when the enum's declared default is not value `0` (e.g. `Enum8('a' = 1)`
    /// has type-default `'a'`). In practice the column type system also forbids storing
    /// values not declared in the enum, so the data-loss case is mostly defensive — but
    /// since we cannot tell from the column alone whether `0` is a valid enum member,
    /// just refuse to prune any subtree rooted at an Enum.
    /// (Use `dynamic_cast` here because `typeid_cast` requires an exact type-id match
    /// and would miss the templated `DataTypeEnum<Int8>` / `DataTypeEnum<Int16>`.)
    if (dynamic_cast<const IDataTypeEnum *>(type.get()))
        return;

    /// Skip `Map`: in `with_buckets` serialization the bucketed value streams
    /// (`t.m.<bucket>.values.*`) are only discoverable from a written column +
    /// state. The narrowing cleanup path in
    /// `IMergedBlockOutputStream::removeEmptyColumnsFromPart` uses type-only
    /// `enumerateStreams`, so pruning a `Map` wrapper would leave its bucket payload
    /// streams (and corresponding `columns_substreams.txt` entries) on disk while
    /// `columns.txt` no longer mentions them. Conservatively never prune anything
    /// rooted at a `Map`.
    if (typeid_cast<const DataTypeMap *>(type.get()))
        return;

    if (column.hasOnlyTypeDefaults())
    {
        /// The entire subtree at `path` is all defaults: record `path` as expired.
        /// For named-Tuple subtrees this drops the whole subtree. For a `Nullable` leaf
        /// `hasOnlyTypeDefaults` is true only when every row is NULL (the Nullable
        /// type-default), so the value-loss case described below cannot trigger here.
        ///
        /// Refuse to drop the whole subtree if it contains an `Enum`, a `Map`, or a type with
        /// dynamic subcolumns such as `JSON` — none
        /// can be safely materialized from defaults at read time (see the discussion at
        /// `typeBlocksWholesalePruning` above). Recurse into the Tuple instead so we still get
        /// a chance to prune safe leaves inside.
        ///
        /// Also refuse when the type default is not the all-zero value that
        /// `hasOnlyTypeDefaults` checks for: a `Date32` stores zero as `1970-01-01`, but
        /// its type default, which a read materializes for the missing subfield, is
        /// `1900-01-01`. The default of a `Tuple` is all-zero only when the defaults of all
        /// its elements are, so a `Date32` leaf inside blocks the subtree and is kept.
        auto default_sample = type->createColumn();
        default_sample->insert(type->getDefault());
        if (typeBlocksWholesalePruning(type) || !default_sample->isDefaultAt(0))
        {
            /// Fall through to the Tuple recursion below; do not record this path.
        }
        else
        {
            expired.insert(path);
            return;
        }
    }

    /// Intentionally NOT recursing into `Nullable`. `Nullable(X)`'s type-default is NULL —
    /// `Nullable::isDefaultAt(i)` is just `isNullAt(i)`. Unwrapping the Nullable here and
    /// asking the inner column "are you all default?" would conflate "all NULL" with "all
    /// non-NULL zeros / empty strings" and prune the subfield in both cases, after which
    /// reads would materialize NULL where the original value was `toNullable(0)` or
    /// `toNullable('')`. The all-NULL case is already covered by the
    /// `hasOnlyTypeDefaults` short-circuit above.
    if (typeid_cast<const DataTypeNullable *>(type.get()))
        return;

    /// For Array(Tuple) / Map(K, Tuple): per-row sizes are shared across all element subfields,
    /// so we cannot prune individual subfields without losing size information. The "all rows
    /// are empty containers" case is already covered by `hasOnlyTypeDefaults` above.
    if (typeid_cast<const DataTypeArray *>(type.get()) || typeid_cast<const DataTypeMap *>(type.get()))
        return;

    /// Tuple: recurse into every element with the extended dotted path. Element names
    /// that contain `.` themselves would alias nested subtree paths (e.g. element name
    /// `a.b` is indistinguishable from the path `t.a.b` of nested element `b` under
    /// element `a`). In that case we cannot safely use the dotted path scheme; bail out
    /// for the whole tuple.
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        if (!tuple_type->hasExplicitNames())
            return;

        const auto * tuple_column = typeid_cast<const ColumnTuple *>(&column);
        if (!tuple_column)
            return;

        const auto & names = tuple_type->getElementNames();
        const auto & elements = tuple_type->getElements();
        for (const auto & name : names)
        {
            if (name.contains('.'))
                return;
        }
        for (size_t i = 0; i < elements.size(); ++i)
        {
            String element_path = path + "." + names[i];
            collectExpiredLeavesRecursive(element_path, elements[i], tuple_column->getColumn(i), expired);
        }
    }

    /// Scalar leaf type that is not all-default — keep.
}

bool typeContainsNamedTuple(const DataTypePtr & type)
{
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
        return tuple->hasExplicitNames();
    if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
        return typeContainsNamedTuple(array->getNestedType());
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type.get()))
        return typeContainsNamedTuple(nullable->getNestedType());
    if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
        return typeContainsNamedTuple(map->getValueType());
    return false;
}

/// Returns true if @type contains any subtree we refuse to prune wholesale even when
/// `hasOnlyTypeDefaults` reports true at a higher level. These are:
///
/// - `Enum8` / `Enum16`: the column's raw zero bytes may correspond to a declared enum
///   value, while `insertDefaultInto` on read would synthesize a *different* enum value
///   (the smallest declared) — a data-loss read mismatch when an outer wrapper is dropped.
///
/// - `Map`: bucketed map serialization (`with_buckets`) hides its payload streams behind
///   write state that `enumerateStreams` cannot recover from the type alone, so dropping
///   a `Map`-containing subtree would leave bucket payload streams orphaned on disk.
///
/// - Types with dynamic subcolumns (`JSON`, `Dynamic`): their type hints are not visible to
///   the structural walk below, and inserting `getDefault` into such a column is not the same
///   as the reconstruction of a missing element on read. For example, `JSON(e Enum8('negative' = -1,
///   'zero' = 0))` stores `'zero'` as a physical zero that looks like a default, but a read
///   reconstructs the missing element with the declared enum default `'negative'`.
bool typeBlocksWholesalePruning(const DataTypePtr & type)
{
    if (type->hasDynamicSubcolumns())
        return true;
    if (dynamic_cast<const IDataTypeEnum *>(type.get()))
        return true;
    if (typeid_cast<const DataTypeMap *>(type.get()))
        return true;
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        for (const auto & elem : tuple->getElements())
            if (typeBlocksWholesalePruning(elem))
                return true;
        return false;
    }
    if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
        return typeBlocksWholesalePruning(array->getNestedType());
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type.get()))
        return typeBlocksWholesalePruning(nullable->getNestedType());
    return false;
}

std::map<String, NameSet> collectExpiredTupleSubstreams(const NamesAndTypesList & columns, const Block & block)
{
    std::map<String, NameSet> expired_by_column;
    for (const auto & [name, type] : columns)
    {
        if (!typeContainsNamedTuple(type))
            continue;
        if (!block.has(name))
            continue;
        const auto & column = block.getByName(name).column;

        /// Do not prune at all if the top-level column is entirely default. Erasing a top-level
        /// column would semantically turn the part into "column is missing" — and a subsequent
        /// `ALTER MODIFY COLUMN ... DEFAULT <new_expr>` would re-materialize the column with the
        /// NEW default on read (the quirk tracked by #92475). By keeping the column physically
        /// present we pin the historical values to the language type-default (0 / '' / NULL)
        /// regardless of later DEFAULT changes. Named-Tuple subfields have no per-subfield
        /// DEFAULT syntax, so pruning a subfield can only ever fall back to the type-default,
        /// which keeps this optimization composable with the per-column DEFAULT RFC in #92475.
        if (column->hasOnlyTypeDefaults())
            continue;

        NameSet expired_for_this_column;
        collectExpiredLeavesRecursive(name, type, *column, expired_for_this_column);
        /// `collectExpiredLeavesRecursive` never inserts the top-level path here (the
        /// `hasOnlyTypeDefaults` short-circuit above guards that), but defend against future
        /// callers by erasing any top-level entry that might sneak in.
        expired_for_this_column.erase(name);
        if (!expired_for_this_column.empty())
            expired_by_column.emplace(name, std::move(expired_for_this_column));
    }
    return expired_by_column;
}

}

void MergeTreeTemporaryPart::cancel()
{
    for (auto & stream : streams)
    {
        stream.stream->cancel();
        stream.finalizer.cancel();
    }
    unique_key_index_writer.reset();

    /// The part is trying to delete leftovers here
    part.reset();
}

void MergeTreeTemporaryPart::finalize()
{
    /// Before `checksums.txt`, so a crash cannot leave the checksum durable while the SST is not.
    if (unique_key_index_writer)
    {
        unique_key_index_writer->waitFinished();
        unique_key_index_writer.reset();
    }

    for (auto & stream : streams)
        stream.finalizer.finish();

    /// Optimize files layout in the storage for better caching
    auto file_order_hint = part->getPreferredFileOrder();
    part->getDataPartStorage().setPreferredFileOrder(file_order_hint);

    part->getDataPartStorage().precommitTransaction();
    for (const auto & [_, projection] : part->getProjectionParts())
    {
        projection->getDataPartStorage().setPreferredFileOrder(file_order_hint);
        projection->getDataPartStorage().precommitTransaction();
    }

    /// If any minmax column is a virtual, the writer aggregated placeholder values for it. Drop the
    /// in-memory index so `getMinMaxIndex()` reloads from disk and applies the 0-level correction.
    const auto metadata_snapshot = part->getMetadataSnapshot();
    const auto data_settings = part->storage.getSettings();
    for (const auto & [minmax_column, _] : MergeTreeData::getMinMaxColumns(*metadata_snapshot, data_settings))
        if (metadata_snapshot->isVirtualColumn(minmax_column))
            part->setMinMaxIndex(nullptr);
}

/// This method must be called after rename and commit of part
/// because a correct path is required for the keys of caches.
void MergeTreeTemporaryPart::prewarmCaches()
{
    auto prewarm_caches = part->storage.getCachesToPrewarm(part->getBytesUncompressedOnDisk());

    /// `streams` also holds the streams written for this part's projections.
    auto marksOwner = [this](const String & projection_name) -> const IMergeTreeDataPart *
    {
        if (projection_name.empty())
            return part.get();

        const auto & projections = part->getProjectionParts();
        auto it = projections.find(projection_name);
        return it == projections.end() ? nullptr : it->second.get();
    };

    if (prewarm_caches.mark_cache)
    {
        for (const auto & stream : streams)
        {
            auto marks = stream.stream->releaseCachedMarks();
            if (const auto * owner = marksOwner(stream.projection_name))
                addMarksToCache(*owner, marks, prewarm_caches.mark_cache.get());
        }

        for (const auto & projection : released_projection_marks)
            if (const auto * owner = marksOwner(projection.projection_name))
                addMarksToCache(*owner, projection.marks, prewarm_caches.mark_cache.get());
    }

    if (prewarm_caches.index_mark_cache)
    {
        for (const auto & stream : streams)
        {
            auto index_marks = stream.stream->releaseCachedIndexMarks();
            if (const auto * owner = marksOwner(stream.projection_name))
                addMarksToCache(*owner, index_marks, prewarm_caches.index_mark_cache.get());
        }

        for (const auto & projection : released_projection_marks)
            if (const auto * owner = marksOwner(projection.projection_name))
                addMarksToCache(*owner, projection.index_marks, prewarm_caches.index_mark_cache.get());
    }

    if (prewarm_caches.primary_index_cache)
    {
        /// Index was already set during writing. Now move it to cache.
        part->moveIndexToCache(*prewarm_caches.primary_index_cache);
    }

    if (prewarm_caches.statistics_cache)
        part->loadStatisticsToCache(*prewarm_caches.statistics_cache);
}

BlocksWithPartition MergeTreeDataWriter::splitBlockIntoParts(
    Block && block, size_t max_parts, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, IColumn::Selector * out_selector)
{
    /// out_selector is left empty when the block is not split (a single resulting partition);
    /// the caller then knows every row belongs to the only partition.
    if (out_selector)
        out_selector->clear();

    BlocksWithPartition result;
    if (block.empty() || !block.rows())
    {
        return result;
    }

    metadata_snapshot->check(block, true);

    if (!metadata_snapshot->hasPartitionKey()) /// Table is not partitioned.
    {
        result.emplace_back(std::make_shared<Block>(std::move(block)), Row{});
        result[0].partition_id = result[0].partition.getID(metadata_snapshot->getPartitionKey().sample_block);
        return result;
    }

    Block block_copy = block;
    /// After expression execution partition key columns will be added to block_copy with names regarding partition function.
    auto partition_key_names_and_types = MergeTreePartition::executePartitionByExpression(metadata_snapshot, block_copy, context);

    Columns partition_columns;
    ColumnRawPtrs partition_columns_raw_ptrs;
    partition_columns.reserve(partition_key_names_and_types.size());
    partition_columns_raw_ptrs.reserve(partition_key_names_and_types.size());
    bool all_partition_columns_are_equal = true;
    for (const auto & element : partition_key_names_and_types)
    {
        partition_columns.emplace_back(block_copy.getColumnOrSubcolumnByName(element.name).column);
        partition_columns_raw_ptrs.emplace_back(partition_columns.back().get());
        if (!partition_columns.back()->hasEqualValues())
            all_partition_columns_are_equal = false;
    }
    auto get_partition = [&](size_t row_num)
    {
        Row partition(partition_columns.size());
        for (size_t i = 0; i < partition_columns.size(); ++i)
            partition[i] = (*partition_columns[i])[row_num];
        return partition;
    };

    if (all_partition_columns_are_equal)
    {
        /// A typical case is when there is one partition (you do not need to split anything).
        /// NOTE: returning a copy of the original block so that calculated partition key columns
        /// do not interfere with possible calculated primary key columns of the same name.
        result.emplace_back(std::make_shared<Block>(std::move(block)), get_partition(0));
        result[0].partition_id = result[0].partition.getID(metadata_snapshot->getPartitionKey().sample_block);
        return result;
    }

    PODArray<size_t> partition_num_to_first_row;
    IColumn::Selector selector;
    buildScatterSelector(partition_columns_raw_ptrs, partition_num_to_first_row, selector, max_parts, context);

    size_t partitions_count = partition_num_to_first_row.size();
    result.reserve(partitions_count);

    for (size_t i = 0; i < partitions_count; ++i)
        result.emplace_back(std::make_shared<Block>(block.cloneEmpty()), get_partition(partition_num_to_first_row[i]));

    for (size_t col = 0; col < block.columns(); ++col)
    {
        auto scattered = block.getByPosition(col).column->scatter(partitions_count, selector);
        for (size_t i = 0; i < partitions_count; ++i)
            result[i].block->getByPosition(col).column = std::move(scattered[i]);
    }

    for (auto & item : result)
        item.partition_id = item.partition.getID(metadata_snapshot->getPartitionKey().sample_block);

    /// Hand the row -> partition-index mapping to the caller (deduplication uses it).
    if (out_selector)
        *out_selector = std::move(selector);

    return result;
}

Block MergeTreeDataWriter::mergeBlock(
    Block && block,
    const StorageMetadataPtr & metadata_snapshot,
    const SortDescription & sort_description_by_names,
    IColumn::Permutation *& permutation,
    const MergeTreeData::MergingParams & merging_params)
{
    /// The sign, version and is_deleted columns may be subcolumns, which the merging algorithm reads as separate columns.
    for (const auto * column_name : {&merging_params.sign_column, &merging_params.version_column, &merging_params.is_deleted_column})
    {
        if (!column_name->empty() && !block.has(*column_name))
            block.insert(metadata_snapshot->getColumns().getSubcolumnFromBlock(block, *column_name));
    }

    SharedHeader header = std::make_shared<const Block>(std::move(block));
    OpenTelemetry::SpanHolder span("MergeTreeDataWriter::mergeBlock");

    size_t block_size = header->rows();
    span.addAttribute("clickhouse.rows", block_size);
    span.addAttribute("clickhouse.columns", header->columns());

    /// The block can lose all its rows before this point, e.g. when insert deduplication removes
    /// duplicate rows of a materialized view block. Merging algorithms do not expect an empty input.
    if (block_size == 0)
        return *header;

    /// A plain `MergeTree` merges nothing here, and its sorting key can name subcolumns, which the block does not have.
    PositionalSortDescription sort_description;
    if (merging_params.mode != MergeTreeData::MergingParams::Ordinary)
        sort_description = bindSortDescription(sort_description_by_names, *header);

    auto get_merging_algorithm = [&]() -> std::shared_ptr<IMergingAlgorithm>
    {
        switch (merging_params.mode)
        {
            /// There is nothing to merge in single block in ordinary MergeTree
            case MergeTreeData::MergingParams::Ordinary:
                return nullptr;
            case MergeTreeData::MergingParams::Replacing:
                return std::make_shared<ReplacingSortedAlgorithm>(
                    header, 1, sort_description, merging_params.is_deleted_column, merging_params.version_column, block_size + 1, /*block_size_bytes=*/0, /*max_dynamic_subcolumns=*/std::nullopt);
            case MergeTreeData::MergingParams::Collapsing:
                return std::make_shared<CollapsingSortedAlgorithm>(
                    header, 1, sort_description, merging_params.sign_column,
                    false, block_size + 1, /*block_size_bytes=*/0, /*max_dynamic_subcolumns=*/std::nullopt, getLogger("MergeTreeDataWriter"), /*out_row_sources_buf_=*/ nullptr,
                    /*use_average_block_sizes=*/ false, /*throw_if_invalid_sign=*/ true);
            case MergeTreeData::MergingParams::Summing: {
                auto required_columns = metadata_snapshot->getPartitionKey().expression->getRequiredColumns();
                required_columns.append_range(metadata_snapshot->getSortingKey().expression->getRequiredColumns());
                return std::make_shared<SummingSortedAlgorithm>(
                    header,
                    1,
                    sort_description,
                    merging_params.columns_to_sum,
                    required_columns,
                    block_size + 1,
                    /*block_size_bytes=*/0,
                    /*max_dynamic_subcolumns=*/std::nullopt,
                    "sumWithOverflow",
                    "sumMapWithOverflow",
                    true,
                    false,
                    merging_params.allow_tuple_element_aggregation);
            }
            case MergeTreeData::MergingParams::Aggregating:
                return std::make_shared<AggregatingSortedAlgorithm>(
                    header,
                    1,
                    sort_description,
                    block_size + 1,
                    /*block_size_bytes=*/0,
                    /*max_dynamic_subcolumns=*/std::nullopt,
                    merging_params.allow_tuple_element_aggregation);
            case MergeTreeData::MergingParams::VersionedCollapsing:
                return std::make_shared<VersionedCollapsingAlgorithm>(
                    header, 1, sort_description, merging_params.sign_column, block_size + 1, /*block_size_bytes=*/0, /*max_dynamic_subcolumns=*/std::nullopt);
            case MergeTreeData::MergingParams::Graphite:
                return std::make_shared<GraphiteRollupSortedAlgorithm>(
                    header, 1, sort_description, block_size + 1, /*block_size_bytes=*/0, /*max_dynamic_subcolumns=*/std::nullopt, merging_params.graphite_params, time(nullptr));
            case MergeTreeData::MergingParams::Coalescing:
            {
                auto required_columns = metadata_snapshot->getPartitionKey().expression->getRequiredColumns();
                required_columns.append_range(metadata_snapshot->getSortingKey().expression->getRequiredColumns());
                return std::make_shared<SummingSortedAlgorithm>(
                    header, 1, sort_description, merging_params.columns_to_sum,
                    required_columns, block_size + 1, /*block_size_bytes=*/0, /*max_dynamic_subcolumns=*/std::nullopt, "last_value", "last_value", false, true, merging_params.allow_tuple_element_aggregation);
            }
        }
    };

    auto merging_algorithm = get_merging_algorithm();
    if (!merging_algorithm)
        return *header;

    span.addAttribute("clickhouse.merging_algorithm", merging_algorithm->getName());

    Chunk chunk(header->getColumns(), block_size);

    IMergingAlgorithm::Input input;
    input.set(std::move(chunk));
    input.permutation = permutation;

    IMergingAlgorithm::Inputs inputs;
    inputs.push_back(std::move(input));
    merging_algorithm->initialize(std::move(inputs));

    IMergingAlgorithm::Status status = merging_algorithm->merge();

    /// Check that after first merge merging_algorithm is waiting for data from input 0.
    if (status.required_source != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Required source after the first merge is not 0. Chunk rows: {}, is_finished: {}, required_source: {}, algorithm: {}", status.chunk.getNumRows(), status.is_finished, status.required_source, merging_algorithm->getName());

    status = merging_algorithm->merge();

    /// Check that merge is finished.
    if (!status.is_finished)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Merge is not finished after the second merge.");

    /// Merged Block is sorted and we don't need to use permutation anymore
    permutation = nullptr;

    return header->cloneWithColumns(status.chunk.getColumns());
}


/// Omit columns that contain only their type default. The marker preserves the
/// inserted value; expression columns and patch parts are not eligible.
static void skipEmptyColumnsOnInsert(
    NamesAndTypesList & columns,
    const Block & block,
    SerializationInfoByName & infos,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettingsPtr & data_settings,
    bool is_patch)
{
    if (!(*data_settings)[MergeTreeSetting::skip_empty_columns_on_insert] || is_patch)
        return;

    /// Old replicas cannot read the marker format, so respect an explicitly pinned version.
    const MergeTreeSerializationInfoVersion serialization_version = (*data_settings)[MergeTreeSetting::serialization_info_version];
    if (serialization_version < MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS)
        return;

    const auto & columns_description = metadata_snapshot->getColumns();
    NameSet empty_columns;
    for (const auto & [col_name, type] : columns)
    {
        auto col_default = columns_description.getDefault(col_name);
        if (col_default && col_default->expression)
            continue;
        const auto & col_data = block.getByName(col_name);
        if (!col_data.column->hasOnlyTypeDefaults())
            continue;
        /// The frozen IDataType default must match the column's zero representation
        /// (unlike some Enum and Date32 defaults).
        auto default_sample = type->createColumn();
        default_sample->insert(type->getDefault());
        if (!default_sample->isDefaultAt(0))
            continue;
        empty_columns.insert(col_name);
    }
    if (empty_columns.empty())
        return;

    /// A part must retain at least one physical column.
    auto filtered = columns.eraseNames(empty_columns);
    if (filtered.empty())
    {
        size_t min_bytes = std::numeric_limits<size_t>::max();
        String keep_name;
        for (const auto & name : empty_columns)
        {
            size_t bytes = block.getByName(name).column->byteSize();
            if (bytes < min_bytes || (bytes == min_bytes && (keep_name.empty() || name < keep_name)))
            {
                min_bytes = bytes;
                keep_name = name;
            }
        }
        empty_columns.erase(keep_name);
        filtered = columns.eraseNames(empty_columns);
    }

    columns = std::move(filtered);
    for (const auto & name : empty_columns)
        infos.erase(name);

    SerializationInfoByName::MissingColumns mc;
    mc.reserve(empty_columns.size());
    for (const auto & name : empty_columns)
    {
        SerializationInfoByName::MissingColumnInfo info;
        info.name = name;
        info.type_name = block.getByName(name).type->getName();
        mc.push_back(std::move(info));
    }
    infos.setMissingColumns(std::move(mc));
}

/// The part writers expect a column to be sparse only if its serialization is sparse.
static void removeSparseColumnsNotSerializedAsSparse(Block & block, const NamesAndTypesList & columns, const SerializationInfoByName & infos)
{
    for (const auto & [column_name, _] : columns)
    {
        auto & column = block.getByName(column_name);
        if (!ISerialization::hasKind(infos.getKindStack(column_name), ISerialization::Kind::SPARSE))
            column.column = recursiveRemoveSparse(column.column);
    }
}


MergeTreeTemporaryPartPtr MergeTreeDataWriter::writeTempPart(
    BlockWithPartition & block,
    StorageMetadataPtr metadata_snapshot,
    ContextPtr context,
    bool may_have_leftover,
    bool defer_fsync,
    const MergeTreeTransactionPtr & txn)
{
    auto partition_id = block.partition.getID(metadata_snapshot->getPartitionKey().sample_block);
    return writeTempPartImpl(block, std::move(metadata_snapshot), std::move(partition_id), /*patch_part_index=*/ {}, std::move(context), data.insert_increment.get(), may_have_leftover, defer_fsync, txn);
}

MergeTreeTemporaryPartPtr MergeTreeDataWriter::writeTempPatchPart(
    BlockWithPartition & block,
    StorageMetadataPtr metadata_snapshot,
    String partition_id,
    PatchPartIndex patch_part_index,
    ContextPtr context,
    bool may_have_leftover)
{
    return writeTempPartImpl(block, std::move(metadata_snapshot), std::move(partition_id), std::move(patch_part_index), std::move(context), data.insert_increment.get(), may_have_leftover, /*defer_fsync=*/ false);
}

MergeTreeTemporaryPartPtr MergeTreeDataWriter::writeTempPartImpl(
    BlockWithPartition & block_with_partition,
    StorageMetadataPtr metadata_snapshot,
    String partition_id,
    std::optional<PatchPartIndex> patch_part_index,
    ContextPtr context,
    UInt64 block_number,
    bool may_have_leftover,
    bool defer_fsync,
    const MergeTreeTransactionPtr & txn)
{
    auto temp_part = std::make_unique<MergeTreeTemporaryPart>();
    Block & block = *block_with_partition.block;
    MergeTreePartition & partition = block_with_partition.partition;

    const auto & data_settings = data.getSettings();
    const auto & global_settings = context->getSettingsRef();

    auto columns = metadata_snapshot->getColumns().getAllPhysical().filter(block.getNames());

    /// Do not write _block_number and _block_offset for 0-level parts: block number is not known on this step.
    const auto minmax_columns = MergeTreeData::getMinMaxColumns(*metadata_snapshot, data_settings, MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY);
    auto minmax_idx = std::make_shared<IMergeTreeDataPart::MinMaxIndex>();
    minmax_idx->update(block, minmax_columns, metadata_snapshot->getColumns());

    const bool optimize_on_insert = !isPatchPartitionId(partition_id)
        && global_settings[Setting::optimize_on_insert]
        && data.merging_params.mode != MergeTreeData::MergingParams::Ordinary;
    UInt32 new_part_level = optimize_on_insert ? 1 : 0;
    MergeTreePartInfo new_part_info(std::move(partition_id), block_number, block_number, new_part_level);

    if (patch_part_index && !patch_part_index->empty())
        new_part_info.mutation = patch_part_index->getMaxDataVersion();

    auto indices = collectSkipIndicesToMaterialize(
        metadata_snapshot,
        global_settings[Setting::materialize_skip_indexes_on_insert],
        global_settings[Setting::exclude_materialize_skip_indexes_on_insert].toString(),
        global_settings,
        *data_settings);

    /// The engine merge below would aggregate skip index inputs like data columns, so they are computed from the merged rows.
    /// An expression named like an inserted column stays before the merge, where its result replaces that column.
    std::function<bool(const String &)> is_computed_before_merge;
    ExpressionActionsPtr expr_after_merge;
    if (optimize_on_insert)
    {
        SessionTimezoneBlockerInThread session_timezone_blocker;
        is_computed_before_merge = [&](const String & name) { return block.has(name); };
        expr_after_merge = data.getSkipIndicesExpression(metadata_snapshot, indices, std::not_fn(is_computed_before_merge));
    }

    /// If we need to calculate some columns to sort.
    if (metadata_snapshot->hasSortingKey() || metadata_snapshot->hasSecondaryIndices())
    {
        /// The table's expressions are computed in the time zone of background merges, which recompute them.
        SessionTimezoneBlockerInThread session_timezone_blocker;
        auto expr = data.getSortingKeyAndSkipIndicesExpression(metadata_snapshot, indices, is_computed_before_merge);
        addSubcolumnsFromSortingKeyAndSkipIndicesExpression(expr, block, metadata_snapshot->getColumns());
        expr->execute(block);
    }

    Names sort_columns = metadata_snapshot->getSortingKeyColumns();
    std::vector<bool> reverse_flags = metadata_snapshot->getSortingKeyReverseFlags();
    SortDescription sort_description;
    size_t sort_columns_size = sort_columns.size();
    sort_description.reserve(sort_columns_size);

    for (size_t i = 0; i < sort_columns_size; ++i)
    {
        if (!reverse_flags.empty() && reverse_flags[i])
            sort_description.emplace_back(sort_columns[i], -1, 1);
        else
            sort_description.emplace_back(sort_columns[i], 1, 1);
    }

    ProfileEvents::increment(ProfileEvents::MergeTreeDataWriterBlocks);

    /// Sort
    IColumn::Permutation * perm_ptr = nullptr;
    IColumn::Permutation perm;
    if (!sort_description.empty())
    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergeTreeDataWriterSortingBlocksMicroseconds);

        if (!isAlreadySorted(block, sort_description))
        {
            stableGetPermutation(block, sort_description, perm);
            perm_ptr = &perm;
        }
        else
            ProfileEvents::increment(ProfileEvents::MergeTreeDataWriterBlocksAlreadySorted);
    }

    /// An explicitly set table `optimize_row_order = 0` opts the table out of row order optimization
    /// even when `optimize_row_order_if_no_order_by` would enable it for a table without a sorting key.
    /// The conditions are ordered so that the table `SETTINGS` lookup happens only when the automatic
    /// path is actually in play - it must not cost anything on the insert hot path otherwise.
    const bool optimize_row_order_enabled = (*data_settings)[MergeTreeSetting::optimize_row_order]
        || ((*data_settings)[MergeTreeSetting::optimize_row_order_if_no_order_by]
            && !metadata_snapshot->hasSortingKey()
            && !metadata_snapshot->hasSettingChange("optimize_row_order"));
    if (optimize_row_order_enabled
        && data.merging_params.mode
            == MergeTreeData::MergingParams::Mode::Ordinary) /// Nobody knows if this optimization messes up specialized MergeTree engines.
    {
        RowOrderOptimizer::optimize(block, sort_description, perm);
        perm_ptr = &perm;
    }

    if (!new_part_info.isPatch())
        checkSignAndIsDeletedColumns(block, data.merging_params, *data_settings);

    if (optimize_on_insert)
    {
        SessionTimezoneBlockerInThread session_timezone_blocker;
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergeTreeDataWriterMergingBlocksMicroseconds);
        block = mergeBlock(std::move(block), metadata_snapshot, sort_description, perm_ptr, data.merging_params);
        data.merging_params.checkNestedArraySizes(block, columns, *data_settings);

        /// The merge may drop rows, so the min/max index of the part is computed again from the merged rows.
        /// Otherwise it may hold values of no stored row, and it is used to answer queries such as `max` of a column.
        minmax_idx = std::make_shared<IMergeTreeDataPart::MinMaxIndex>();
        minmax_idx->update(block, minmax_columns, metadata_snapshot->getColumns());
    }

    if (expr_after_merge)
    {
        SessionTimezoneBlockerInThread session_timezone_blocker;
        /// Sorting key expressions and subcolumns computed before the merge are computed again from the merged rows,
        /// as in a background merge.
        for (const auto * output : expr_after_merge->getActionsDAG().getOutputs())
            if (output->type != ActionsDAG::ActionType::INPUT && block.has(output->result_name))
                block.erase(output->result_name);
        const auto & table_columns = metadata_snapshot->getColumns();
        for (const auto & required_column : expr_after_merge->getRequiredColumns())
            if (block.has(required_column) && !table_columns.hasPhysical(required_column)
                && table_columns.hasSubcolumn(GetColumnsOptions::AllPhysical, required_column))
                block.erase(required_column);
        addSubcolumnsFromSortingKeyAndSkipIndicesExpression(expr_after_merge, block, metadata_snapshot->getColumns());
        expr_after_merge->execute(block);
    }

    /// A key the block repeats keeps one row here, so everything below sees only the rows the part keeps.
    SSTIndexWriter::SortedKeys unique_keys;
    if (metadata_snapshot->hasUniqueKey())
    {
        const size_t rows = block.rows();
        temp_part->unique_key_conflict_action = (*data_settings)[MergeTreeSetting::unique_key_conflict_action];
        unique_keys = SSTIndexWriter::sortKeysOnInsert(
            block,
            perm_ptr,
            metadata_snapshot,
            global_settings[Setting::unique_key_max_encoded_size],
            temp_part->unique_key_conflict_action);
        /// As after the merge above, the min/max index may hold values of a removed row.
        if (block.rows() != rows)
        {
            minmax_idx = std::make_shared<IMergeTreeDataPart::MinMaxIndex>();
            minmax_idx->update(block, minmax_columns, metadata_snapshot->getColumns());
        }
    }

    ColumnsStatistics statistics;
    if (global_settings[Setting::materialize_statistics_on_insert] && metadata_snapshot->hasStatistics())
    {
        const UInt64 max_table_size = global_settings[Setting::materialize_statistics_on_insert_max_table_size];
        /// Skip building statistics on INSERT for large tables (e.g. fact tables): they materialize
        /// statistics during merges instead, avoiding per-insert overhead.
        /// Setting value = 0 disables the limit.
        if (max_table_size == 0 || data.getTotalActiveSizeInBytes() + block.bytes() <= max_table_size)
        {
            ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergeTreeDataWriterStatisticsCalculationMicroseconds);
            NameSet exclude_column_names;
            const auto & exclude_columns_string = global_settings[Setting::exclude_materialize_statistics_on_insert].value;
            if (!exclude_columns_string.empty())
                exclude_column_names = parseIdentifiersOrStringLiteralsToSet(exclude_columns_string, global_settings);

            const auto & all_columns = metadata_snapshot->getColumns();
            statistics = ColumnsStatistics(all_columns, exclude_column_names);
            /// A non-physical column is never present in a written block, so `build` below would
            /// reject it. Every other absence stays an error.
            std::erase_if(statistics, [&](const auto & entry) { return !all_columns.hasPhysical(entry.first); });
            statistics.build(block);
        }
    }

    /// Size of part would not be greater than block.bytes() + epsilon
    size_t expected_size = block.bytes();

    /// If optimize_on_insert is true, block may become empty after merge. There
    /// is no need to create empty part. Since expected_size could be zero when
    /// part only contains empty tuples. As a result, check rows instead.
    if (block.rows() == 0)
        return temp_part;

    /// The name is built after the insert-time merge, because for the old format it holds the date range of the
    /// min/max index, which is restored from the name when the part is loaded.
    String part_name;
    if (data.format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
    {
        DayNum min_date(static_cast<DayNum::UnderlyingType>(minmax_idx->hyperrectangle[data.minmax_idx_date_column_pos].left.safeGet<UInt64>()));
        DayNum max_date(static_cast<DayNum::UnderlyingType>(minmax_idx->hyperrectangle[data.minmax_idx_date_column_pos].right.safeGet<UInt64>()));

        const auto & date_lut = DateLUT::serverTimezoneInstance();

        auto min_month = date_lut.toNumYYYYMM(min_date);
        auto max_month = date_lut.toNumYYYYMM(max_date);

        if (min_month != max_month)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part spans more than one month.");

        part_name = new_part_info.getPartNameV0(min_date, max_date);
    }
    else
        part_name = new_part_info.getPartNameV1();

    std::string temp_prefix = "tmp_insert_";
    const auto & temp_postfix = data.getPostfixForTempPartName();
    if (!temp_postfix.empty())
        temp_prefix += temp_postfix + "_";

    std::string part_dir = temp_prefix + part_name;

    DB::IMergeTreeDataPart::TTLInfos move_ttl_infos;
    const auto & move_ttl_entries = metadata_snapshot->getMoveTTLs();
    for (const auto & ttl_entry : move_ttl_entries)
        updateTTL(context, ttl_entry, move_ttl_infos, move_ttl_infos.moves_ttl[ttl_entry.result_column], block, false, false);

    const UInt64 & min_bytes_to_perform_insert =
            (*data_settings)[MergeTreeSetting::min_free_disk_bytes_to_perform_insert].changed
            ? (*data_settings)[MergeTreeSetting::min_free_disk_bytes_to_perform_insert]
            : global_settings[Setting::min_free_disk_bytes_to_perform_insert];

    const Float32 & min_ratio_to_perform_insert =
        (*data_settings)[MergeTreeSetting::min_free_disk_ratio_to_perform_insert].changed
        ? (*data_settings)[MergeTreeSetting::min_free_disk_ratio_to_perform_insert]
        : global_settings[Setting::min_free_disk_ratio_to_perform_insert];

    const bool is_system_database = (data.getStorageID().getDatabaseName() == DatabaseCatalog::SYSTEM_DATABASE);

    VolumePtr volume = data.getStoragePolicy()->getVolume(0);
    ReservationPtr reservation;

    if (!is_system_database && (min_bytes_to_perform_insert > 0 || min_ratio_to_perform_insert > 0.0f))
    {
        ReservationConstraints constraints(min_bytes_to_perform_insert, min_ratio_to_perform_insert);

        /// Try to reserve space on volume with constraints
        reservation = volume->reserve(expected_size, constraints);

        if (!reservation)
        {
            throw Exception(
                ErrorCodes::NOT_ENOUGH_SPACE,
                "Could not perform insert. "
                "None of the disks in volume '{}' have enough free space to meet the configured threshold. "
                "The threshold can be configured either in MergeTree settings or User settings, "
                "using the following settings: "
                "(1) `min_free_disk_bytes_to_perform_insert` = {} "
                "(2) `min_free_disk_ratio_to_perform_insert` = {}",
                volume->getName(),
                min_bytes_to_perform_insert,
                min_ratio_to_perform_insert);
        }
    }
    else
    {
        /// No free space check needed, use default reservation
        reservation = data.reserveSpacePreferringTTLRules(metadata_snapshot, expected_size, move_ttl_infos, time(nullptr), 0, true);
    }

    /// The `SingleDiskVolume` is stored on the part and lives for its whole lifetime, so build it in
    /// the dedicated arena (`build()` below self-scopes; the tail metadata is re-homed further down).
    VolumePtr data_part_volume;
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        data_part_volume = createVolumeFromReservation(reservation, volume);
    }

    /// The part directory name can be non-unique because of leftovers of previous runs.
    temp_part->temporary_directory_lock = data.claimTemporaryPartDirectory(data_part_volume->getDisk(), part_dir, may_have_leftover);

    auto part_format = data.choosePartFormat(expected_size, block.rows(), new_part_level, /*projection =*/nullptr);
    auto new_data_part = data.getDataPartBuilder(part_name, data_part_volume, part_dir, getReadSettings(), PartDirIntent::CreateFresh)
        .withPartFormat(part_format)
        .withPartInfo(new_part_info)
        .build();
    new_data_part->object_shared_data_serialization_version
        = data.chooseObjectSharedDataSerializationVersion(expected_size, /*is_insert =*/true, /*projection =*/nullptr);

    auto data_part_storage = new_data_part->getDataPartStoragePtr();
    data_part_storage->beginTransaction();
    if (auto max_bytes_to_buffer = (*data_settings)[MergeTreeSetting::max_bytes_to_buffer_for_packed_part])
        data_part_storage->setTemporaryDataForTransaction(context->getTempDataOnDisk(), max_bytes_to_buffer);

    if ((*data.storage_settings.get())[MergeTreeSetting::assign_part_uuids])
        new_data_part->uuid = UUIDHelpers::generateV4();

    SerializationInfo::Settings settings
    {
        static_cast<double>((*data_settings)[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]),
        true,
        (*data_settings)[MergeTreeSetting::compute_exact_num_defaults_for_sparse_columns],
        (*data_settings)[MergeTreeSetting::serialization_info_version],
        (*data_settings)[MergeTreeSetting::string_serialization_version],
        (*data_settings)[MergeTreeSetting::nullable_serialization_version],
        (*data_settings)[MergeTreeSetting::map_serialization_version_for_zero_level_parts],
        (*data_settings)[MergeTreeSetting::propagate_types_serialization_versions_to_nested_types],
    };
    SerializationInfoByName infos(columns, settings);
    infos.add(block);

    skipEmptyColumnsOnInsert(columns, block, infos, metadata_snapshot, data_settings, new_data_part->info.isPatch());
    removeSparseColumnsNotSerializedAsSparse(block, columns, infos);

    /// Detect named-Tuple subfields whose values in this block are entirely type-defaults
    /// and record them keyed by the owning top-level column. The finalize-phase
    /// `IMergedBlockOutputStream::removeEmptyColumnsFromPart` will prune the corresponding
    /// substream files and narrow the column's Tuple type accordingly.
    /// Wide parts only (matches the existing whole-column expiry path).
    /// Skipped for patch parts (mirrors `skip_empty_columns_on_insert`'s treatment).
    if ((*data_settings)[MergeTreeSetting::enable_tuple_subfield_pruning] && !new_part_info.isPatch())
    {
        auto expired_subfields = collectExpiredTupleSubstreams(columns, block);
        for (auto & [col_name, paths] : expired_subfields)
        {
            auto & dest = new_data_part->expired_subfields_by_column[col_name];
            dest.merge(std::move(paths));
        }
    }

    new_data_part->setColumns(columns, infos, metadata_snapshot->getMetadataVersion());

    if (patch_part_index)
        new_data_part->setPatchPartIndex(std::move(*patch_part_index));

    new_data_part->rows_count = block.rows();
    new_data_part->existing_rows_count = block.rows();
    new_data_part->partition = std::move(partition);
    new_data_part->setMinMaxIndex(std::move(minmax_idx));
    new_data_part->is_temp = true;
    /// In case of replicated merge tree with zero copy replication
    /// Here ClickHouse claims that this new part can be deleted in temporary state without unlocking the blobs
    /// The blobs have to be removed along with the part, this temporary part owns them and does not share them yet.
    new_data_part->remove_tmp_policy = IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::REMOVE_BLOBS;

    SyncGuardPtr sync_guard;

    data_part_storage->createDirectories();

    if ((*data_settings)[MergeTreeSetting::fsync_part_directory])
    {
        const auto disk = data_part_volume->getDisk();
        sync_guard = disk->getDirectorySyncGuard(data_part_storage->getFullPath());
    }

    if (metadata_snapshot->hasRowsTTL())
        updateTTL(context, metadata_snapshot->getRowsTTL(), new_data_part->ttl_infos, new_data_part->ttl_infos.table_ttl, block, true, true);

    for (const auto & ttl_entry : metadata_snapshot->getGroupByTTLs())
        updateTTL(context, ttl_entry, new_data_part->ttl_infos, new_data_part->ttl_infos.group_by_ttl[ttl_entry.result_column], block, true, false);

    for (const auto & ttl_entry : metadata_snapshot->getRowsWhereTTLs())
        updateTTL(context, ttl_entry, new_data_part->ttl_infos, new_data_part->ttl_infos.rows_where_ttl[ttl_entry.result_column], block, true, false);

    for (const auto & [name, ttl_entry] : metadata_snapshot->getColumnTTLs())
    {
        auto & column_ttl_info = new_data_part->ttl_infos.columns_ttl[name];
        updateTTL(context, ttl_entry, new_data_part->ttl_infos, column_ttl_info, block, false, true);
        new_data_part->ttl_infos.updatePartMinMaxColumnTTL(column_ttl_info);
    }

    const auto & recompression_ttl_entries = metadata_snapshot->getRecompressionTTLs();
    for (const auto & ttl_entry : recompression_ttl_entries)
        updateTTL(context, ttl_entry, new_data_part->ttl_infos, new_data_part->ttl_infos.recompression_ttl[ttl_entry.result_column], block, false, false);

    new_data_part->ttl_infos.update(move_ttl_infos);

    /// partition / ttl_infos / minmax (and patch source parts) are built above outside any
    /// dedicated-arena scope, so they were allocated in the default arenas. Re-home them into the
    /// dedicated arena, matching the merge / mutation / load paths.
    new_data_part->moveMetadataToDedicatedArena();

    /// Pass empty TTL infos so that `RECOMPRESS` codecs are not selected at insert time;
    /// recompression should happen during merges, not on the initial write path.
    /// The size of the part is not known before it is written, so the uncompressed size of the block is
    /// used as an estimate: a large insert gets the better compression right away, instead of writing
    /// the data with `LZ4` and rewriting it with the default codec on the first merge.
    auto compression_codec = data.getCompressionCodecForPart(metadata_snapshot, block.bytes(), {}, time(nullptr)).codec;

    auto index_granularity_ptr = createMergeTreeIndexGranularity(
        block,
        *data_settings,
        new_data_part->index_granularity_info,
        /*blocks_are_granules=*/ false);

    IMergedBlockOutputStream::GatheredData gathered_data;
    gathered_data.statistics = std::move(statistics);

    const auto & creating_txn = txn ? txn : context->getCurrentTransaction();
    const auto creation_tid = (data.supportsTransactions() && creating_txn) ? creating_txn->tid : Tx::NonTransactionalTID;
    auto out = std::make_unique<MergedBlockOutputStream>(
        new_data_part,
        data_settings,
        metadata_snapshot,
        columns,
        indices,
        compression_codec,
        std::move(index_granularity_ptr),
        creation_tid,
        block.bytes(),
        /*reset_columns=*/false,
        /*blocks_are_granules_size=*/false,
        context->getWriteSettings(),
        static_cast<WrittenOffsetSubstreams *>(nullptr),
        /*try_adaptive_codec=*/ false,
        std::make_shared<StreamBaseManifest>());

    Block permuted_columns_cache;
    out->writeWithPermutation(block, perm_ptr, &permuted_columns_cache);

    /// Write the `unique_key_index.sst`: `writeDenseIndexOnInsert`
    /// records its checksum in `gathered_data.checksums` (so it is covered by
    /// `CHECK TABLE`, part-size accounting, backup and fetches) and starts its
    /// upload; `MergeTreeTemporaryPart::finalize` waits for it.
    std::unique_ptr<SSTIndexWriter> unique_key_index_writer;
    if (metadata_snapshot->hasUniqueKey())
    {
        unique_key_index_writer = SSTIndexWriter::writeDenseIndexOnInsert(
            *data_part_storage,
            unique_keys,
            gathered_data.checksums,
            (*data_settings)[MergeTreeSetting::fsync_after_insert] && !defer_fsync,
            context);
    }

    if ((*data.getSettings())[MergeTreeSetting::materialize_projections_on_insert])
    {
        for (const auto & projection : metadata_snapshot->getProjections())
        {
            /// Commit-order projections use `_block_number` which is only finalized at commit time.
            /// Skip during insert; they will be built correctly during the first merge.
            if (projection.with_block_number)
                continue;

            Block projection_block;
            {
                SessionTimezoneBlockerInThread session_timezone_blocker;
                ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergeTreeDataWriterProjectionsCalculationMicroseconds);
                Block projection_input;
                for (const auto & name : projection.required_columns)
                    ProjectionDescription::insertRequiredColumn(projection_input, block, name, metadata_snapshot->getColumns());
                /// Preserve the row count so `calculateByQuery` checks missing inputs even when none of them are in the block.
                if (projection_input.columns() == 0)
                    projection_input.setRowsWithoutColumns(block.rows());
                projection_block = projection.calculate(projection_input, 0, *metadata_snapshot, context, perm_ptr);
                LOG_DEBUG(
                    log, "Spent {} ms calculating projection {} for the part {}", watch.elapsed() / 1000, projection.name, new_data_part->name);
            }

            /// A projection part is written even when no row passes the projection's `WHERE`:
            /// merges require all source parts to have the same set of projection parts.
            auto proj_temp_part
                = writeProjectionPart(data, projection_block, projection, new_data_part.get(), compression_codec, /*merge_is_needed=*/false, context);
            new_data_part->addProjectionPart(projection.name, std::move(proj_temp_part->part));

            if (global_settings[Setting::finalize_projection_parts_synchronously])
            {
                /// Finish each projection stream's finalizer immediately to release
                /// output stream memory (writer buffers, S3 write buffers, etc.).
                /// We cannot call proj_temp_part->finalize() here because the part
                /// has already been moved to new_data_part above. The projection
                /// part's precommitTransaction() will be handled later by the main
                /// temp_part->finalize() which iterates part->getProjectionParts().
                for (auto & stream : proj_temp_part->streams)
                {
                    stream.finalizer.finish();

                    /// The stream does not outlive this iteration, so its marks are taken now.
                    auto marks = stream.stream->releaseCachedMarks();
                    auto index_marks = stream.stream->releaseCachedIndexMarks();
                    if (!marks.empty() || !index_marks.empty())
                        temp_part->released_projection_marks.push_back({projection.name, std::move(marks), std::move(index_marks)});
                }
            }
            else
            {
                for (auto & stream : proj_temp_part->streams)
                {
                    stream.projection_name = projection.name;
                    temp_part->streams.emplace_back(std::move(stream));
                }
            }
        }
    }

    out->finalizeIndexGranularity();
    auto finalizer = out->finalizePartAsync(
        new_data_part,
        gathered_data,
        (*data_settings)[MergeTreeSetting::fsync_after_insert] && !defer_fsync);

    temp_part->part = new_data_part;
    temp_part->unique_key_index_writer = std::move(unique_key_index_writer);
    temp_part->streams.emplace_back(MergeTreeTemporaryPart::Stream{.stream = std::move(out), .finalizer = std::move(finalizer)});
    if (metadata_snapshot->hasUniqueKey() && perm_ptr)
        temp_part->sort_permutation = std::move(perm);

    ProfileEvents::increment(ProfileEvents::MergeTreeDataWriterRows, block.rows());
    ProfileEvents::increment(ProfileEvents::MergeTreeDataWriterUncompressedBytes, block.bytes());
    ProfileEvents::increment(ProfileEvents::MergeTreeDataWriterCompressedBytes, new_data_part->getBytesOnDisk());

    return temp_part;
}

MergeTreeTemporaryPartPtr MergeTreeDataWriter::writeProjectionPartImpl(
    const String & part_name,
    bool is_temp,
    bool is_insert,
    IMergeTreeDataPart * parent_part,
    const MergeTreeData & data,
    Block block,
    const ProjectionDescription & projection,
    CompressionCodecPtr compression_codec,
    MergeTreeIndices indices,
    const WriteSettings & write_settings,
    bool merge_is_needed,
    bool try_adaptive_codec,
    ContextPtr context,
    bool use_selected_codec)
{
    auto temp_part = std::make_unique<MergeTreeTemporaryPart>();
    const auto & metadata_snapshot = projection.metadata;

    MergeTreeDataPartType part_type;
    /// Size of part would not be greater than block.bytes() + epsilon
    size_t expected_size = block.bytes();
    // just check if there is enough space on parent volume
    MergeTreeData::reserveSpace(expected_size, parent_part->getDataPartStorage());
    part_type = data.choosePartFormat(expected_size, block.rows(), parent_part->info.level, &projection).part_type;

    auto new_data_part = parent_part->getProjectionPartBuilder(part_name, &projection, PartDirIntent::CreateFresh, is_temp).withPartType(part_type).build();
    new_data_part->object_shared_data_serialization_version
        = data.chooseObjectSharedDataSerializationVersion(expected_size, is_insert, &projection);
    auto projection_part_storage = new_data_part->getDataPartStoragePtr();
    auto data_settings = data.getSettings(&projection.settings_changes);

    /// A temporary projection part has its own transaction, so it does not get the temporary data
    /// of the parent part. Set it up the same way as a merge of projection parts does.
    if (is_temp)
    {
        projection_part_storage->beginTransaction();
        if (auto max_bytes_to_buffer = (*data_settings)[MergeTreeSetting::max_bytes_to_buffer_for_packed_part])
            projection_part_storage->setTemporaryDataForTransaction(context->getTempDataOnDisk(), max_bytes_to_buffer);
    }

    new_data_part->is_temp = is_temp;

    NamesAndTypesList columns = metadata_snapshot->getColumns().getAllPhysical().filter(block.getNames());
    SerializationInfo::Settings settings
    {
        static_cast<double>((*data_settings)[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]),
        true,
        (*data_settings)[MergeTreeSetting::compute_exact_num_defaults_for_sparse_columns],
        (*data_settings)[MergeTreeSetting::serialization_info_version],
        (*data_settings)[MergeTreeSetting::string_serialization_version],
        (*data_settings)[MergeTreeSetting::nullable_serialization_version],
        (*data_settings)[MergeTreeSetting::map_serialization_version_for_zero_level_parts],
        (*data_settings)[MergeTreeSetting::propagate_types_serialization_versions_to_nested_types],
    };
    SerializationInfoByName infos(columns, settings);
    infos.add(block);
    removeSparseColumnsNotSerializedAsSparse(block, columns, infos);

    new_data_part->setColumns(columns, infos, metadata_snapshot->getMetadataVersion());

    projection_part_storage->createDirectories();

    /// If we need to calculate some columns to sort.
    if (metadata_snapshot->hasSortingKey() || metadata_snapshot->hasSecondaryIndices())
    {
        SessionTimezoneBlockerInThread session_timezone_blocker;
        auto expr = data.getSortingKeyAndSkipIndicesExpression(metadata_snapshot, {});
        addSubcolumnsFromSortingKeyAndSkipIndicesExpression(expr, block, metadata_snapshot->getColumns());
        expr->execute(block);
    }

    Names sort_columns = metadata_snapshot->getSortingKeyColumns();
    std::vector<bool> reverse_flags = metadata_snapshot->getSortingKeyReverseFlags();
    SortDescription sort_description;
    size_t sort_columns_size = sort_columns.size();
    sort_description.reserve(sort_columns_size);

    for (size_t i = 0; i < sort_columns_size; ++i)
    {
        if (!reverse_flags.empty() && reverse_flags[i])
            sort_description.emplace_back(sort_columns[i], -1, 1);
        else
            sort_description.emplace_back(sort_columns[i], 1, 1);
    }

    ProfileEvents::increment(ProfileEvents::MergeTreeDataProjectionWriterBlocks);

    /// Sort
    IColumn::Permutation * perm_ptr = nullptr;
    IColumn::Permutation perm;
    if (!sort_description.empty())
    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergeTreeDataProjectionWriterSortingBlocksMicroseconds);

        if (!isAlreadySorted(block, sort_description))
        {
            stableGetPermutation(block, sort_description, perm);
            perm_ptr = &perm;
        }
        else
            ProfileEvents::increment(ProfileEvents::MergeTreeDataProjectionWriterBlocksAlreadySorted);
    }

    /// The `optimize_row_order_if_no_order_by` setting refers to the parent table having no explicit `ORDER BY`,
    /// not to the projection's own (often empty) sorting key. A sorted parent table may have unsorted/aggregate
    /// projections, and we should not broaden the new default to them. Explicit `optimize_row_order` keeps applying
    /// to projections as before, and an explicitly set table or projection `optimize_row_order = 0` opts out here as well.
    const auto & table_metadata_snapshot = parent_part->getMetadataSnapshot();
    const bool optimize_row_order_enabled = (*data_settings)[MergeTreeSetting::optimize_row_order]
        || ((*data_settings)[MergeTreeSetting::optimize_row_order_if_no_order_by]
            && !table_metadata_snapshot->hasSortingKey()
            && !isOptimizeRowOrderExplicitlySet(projection.settings_changes)
            && !table_metadata_snapshot->hasSettingChange("optimize_row_order"));
    if (optimize_row_order_enabled
        && data.merging_params.mode
            == MergeTreeData::MergingParams::Mode::Ordinary) /// Nobody knows if this optimization messes up specialized MergeTree engines.
    {
        RowOrderOptimizer::optimize(block, sort_description, perm);
        perm_ptr = &perm;
    }

    if (projection.type == ProjectionDescription::Type::Aggregate && merge_is_needed)
    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergeTreeDataProjectionWriterMergingBlocksMicroseconds);

        MergeTreeData::MergingParams projection_merging_params;
        projection_merging_params.mode = MergeTreeData::MergingParams::Aggregating;
        block = mergeBlock(std::move(block), metadata_snapshot, sort_description, perm_ptr, projection_merging_params);
    }

    /// The projection inherits the compression codec chosen for its parent part (passed in by the
    /// caller) instead of always selecting the size-aware default with a part size of `0`, which
    /// would pin every projection to `LZ4`. This way a projection of a large `ZSTD(3)` part gets the
    /// better ratio too, while projections of small parts (and freshly inserted parts) stay on `LZ4`.
    /// That inheritance is only sound while the parent's codec is a fact. If the parent part lost its
    /// `default_compression_codec.txt` and the codec was merely recovered from `checksums.txt`
    /// (`IMergeTreeDataPart::default_codec_is_approximate`), inheriting it would compress this
    /// projection - written here from scratch - with a guess, and `finalizePartOnDisk` would then
    /// record that guess in the projection's own codec file as authoritative metadata: a small
    /// post-flip part whose real default is `LZ4` but which recovers as `ZSTD(1)` would have its
    /// projection permanently relabelled after one rebuild. Nothing of the parent is reused for the
    /// projection data, so in that case choose the codec independently, exactly as a fresh write does.
    if (parent_part->default_codec_is_approximate && !use_selected_codec)
    {
        /// Pass empty TTL infos so that `RECOMPRESS` codecs are not selected here, matching the
        /// insert path; `expected_size` is the same upper bound used for the part format above.
        compression_codec = data.getCompressionCodecForPart(metadata_snapshot, expected_size, {}, time(nullptr)).codec;
    }

    auto index_granularity_ptr = createMergeTreeIndexGranularity(
        block,
        *data_settings,
        new_data_part->index_granularity_info,
        /*blocks_are_granules=*/ false);

    auto out = std::make_unique<MergedBlockOutputStream>(
        new_data_part,
        data_settings,
        metadata_snapshot,
        columns,
        indices,
        compression_codec,
        std::move(index_granularity_ptr),
        Tx::NonTransactionalTID,
        block.bytes(),
        /*reset_columns=*/ false,
        /*blocks_are_granules_size=*/ false,
        /// Temporary projection parts are written only by merges and mutations (`writeTempProjectionPart`), and a
        /// single one is installed as the projection of the resulting part by renaming, so it is a part of what
        /// replicas compare. Projections written on insert are not compared - other replicas fetch them.
        is_temp
            ? getWriteSettingsForMergeOrMutation(write_settings, data.supportsReplication())
            : write_settings,
        static_cast<WrittenOffsetSubstreams *>(nullptr),
        try_adaptive_codec,
        /// A separate instance: `<name>.proj/` is its own part directory.
        std::make_shared<StreamBaseManifest>());

    Block permuted_columns_cache;
    out->writeWithPermutation(block, perm_ptr, &permuted_columns_cache);
    out->finalizeIndexGranularity();
    auto finalizer = out->finalizePartAsync(new_data_part, IMergedBlockOutputStream::GatheredData{}, false);
    temp_part->part = new_data_part;
    temp_part->streams.emplace_back(MergeTreeTemporaryPart::Stream{.stream = std::move(out), .finalizer = std::move(finalizer)});

    ProfileEvents::increment(ProfileEvents::MergeTreeDataProjectionWriterRows, block.rows());
    ProfileEvents::increment(ProfileEvents::MergeTreeDataProjectionWriterUncompressedBytes, block.bytes());
    ProfileEvents::increment(ProfileEvents::MergeTreeDataProjectionWriterCompressedBytes, new_data_part->getBytesOnDisk());

    return temp_part;
}

MergeTreeTemporaryPartPtr MergeTreeDataWriter::writeProjectionPart(
    const MergeTreeData & data,
    Block block,
    const ProjectionDescription & projection,
    IMergeTreeDataPart * parent_part,
    CompressionCodecPtr compression_codec,
    bool merge_is_needed,
    ContextPtr context)
{
    const auto & query_settings = context->getSettingsRef();
    auto indices = collectSkipIndicesToMaterialize(
        projection.metadata,
        query_settings[Setting::materialize_skip_indexes_on_insert],
        query_settings[Setting::exclude_materialize_skip_indexes_on_insert].toString(),
        query_settings,
        *data.getSettings());

    return writeProjectionPartImpl(
        projection.name,
        false /* is_temp */,
        /*is_insert=*/ true,
        parent_part,
        data,
        std::move(block),
        projection,
        std::move(compression_codec),
        std::move(indices),
        context->getWriteSettings(),
        merge_is_needed,
        /*try_adaptive_codec=*/ false,
        context);
}

/// This is used for projection materialization process which may contain multiple stages of
/// projection part merges.
MergeTreeTemporaryPartPtr MergeTreeDataWriter::writeTempProjectionPart(
    const MergeTreeData & data,
    Block block,
    const ProjectionDescription & projection,
    IMergeTreeDataPart * parent_part,
    CompressionCodecPtr compression_codec,
    size_t block_num,
    bool use_selected_codec,
    bool is_explicit_recompression,
    ContextPtr context)
{
    const auto & table_settings = data.getSettings();
    auto indices = collectSkipIndicesToMaterialize(
        projection.metadata,
        (*table_settings)[MergeTreeSetting::materialize_skip_indexes_on_merge],
        (*table_settings)[MergeTreeSetting::exclude_materialize_skip_indexes_on_merge].toString(),
        context->getSettingsRef(),
        *table_settings);

    auto part_name = fmt::format("{}_{}", projection.name, block_num);
    auto new_part = writeProjectionPartImpl(
        part_name,
        /*is_temp=*/ true,
        /*is_insert=*/ false,
        parent_part,
        data,
        std::move(block),
        projection,
        std::move(compression_codec),
        std::move(indices),
        context->getWriteSettings(),
        /*merge_is_needed=*/ true,
        /*try_adaptive_codec=*/ !is_explicit_recompression,
        context,
        use_selected_codec);

    new_part->part->temp_projection_block_number = block_num;
    return new_part;
}

}
