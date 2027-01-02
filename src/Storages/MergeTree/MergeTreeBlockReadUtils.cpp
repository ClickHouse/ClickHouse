#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/IMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/PatchParts/PatchPartInfo.h>
#include <DataTypes/NestedUtils.h>
#include <Core/NamesAndTypes.h>
#include <Common/checkStackSize.h>
#include <Common/FailPoint.h>
#include <Common/typeid_cast.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/MergeTreeSelectProcessor.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Columns/ColumnConst.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>

#include <algorithm>
#include <unordered_set>


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
}

namespace FailPoints
{
    extern const char patch_parts_reverse_column_order[];
}

namespace
{

/// Whether the virtual column of a text index can be read from the index in the part (direct read).
bool canReadTextIndexVirtualColumnInPart(
    const StorageSnapshotPtr & storage_snapshot,
    const IndexReadTasks & index_read_tasks,
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const String & virtual_column_name)
{
    if (index_read_tasks.empty() || storage_snapshot->metadata->virtuals.empty())
        return false;

    const auto * virtual_column = storage_snapshot->metadata->virtuals.tryGetDescription(virtual_column_name, VirtualsKind::All, VirtualsMaterializationPlace::Reader);
    if (!virtual_column)
        return false;

    /// Name of the text index is embedded as a comment to the virtual column.
    auto it = index_read_tasks.find(virtual_column->comment);
    if (it == index_read_tasks.end())
        return false;

    return canReadTextIndexInPart(*it->second.index.index, data_part_info_for_reader);
}

/// Columns absent in part may depend on other absent columns so we are
/// searching all required physical columns recursively. Return true if found at
/// least one existing (physical) column in part.
bool injectRequiredColumnsRecursively(
    const String & column_name,
    const StorageSnapshotPtr & storage_snapshot,
    const AlterConversionsPtr & alter_conversions,
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const IndexReadTasks & index_read_tasks,
    const GetColumnsOptions & options,
    Names & columns,
    NameSet & required_columns,
    NameSet & injected_columns,
    bool is_default_dependency)
{
    /// This is needed to prevent stack overflow in case of cyclic defaults or
    /// huge AST which for some reason was not validated on parsing/interpreter
    /// stages.
    checkStackSize();

    /// In a default expression a name of an `EPHEMERAL` column means that column, as on insert, not a stored subcolumn
    /// of the same name, which `StorageSnapshot` resolves it to. The column is not stored: it is evaluated from its own
    /// default, so the inputs of that are read instead.
    if (is_default_dependency)
    {
        if (auto ephemeral_default = storage_snapshot->metadata->getColumns().getDefault(column_name);
            ephemeral_default && ephemeral_default->kind == ColumnDefaultKind::Ephemeral)
        {
            IdentifierNameSet identifiers;
            if (ephemeral_default->expression)
                ephemeral_default->expression->collectIdentifierNames(identifiers);

            bool result = false;
            for (const auto & identifier : identifiers)
                result |= injectRequiredColumnsRecursively(
                    identifier, storage_snapshot, alter_conversions, data_part_info_for_reader, index_read_tasks,
                    options, columns, required_columns, injected_columns, /*is_default_dependency=*/ true);
            return result;
        }
    }

    auto add_column = [&](const String & name)
    {
        /// Ensure each column is added only once
        if (!required_columns.contains(name))
        {
            columns.emplace_back(name);
            required_columns.emplace(name);
            injected_columns.emplace(name);
        }
    };

    auto column_in_storage = storage_snapshot->tryGetColumn(options, column_name);

    bool share_nested = true;
    if (const auto * merge_tree = dynamic_cast<const MergeTreeData *>(&storage_snapshot->storage))
        share_nested = (*merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets];

    if (column_in_storage)
    {
        auto column_name_in_part = column_in_storage->getNameInStorage();
        if (alter_conversions && alter_conversions->isColumnRenamed(column_name_in_part))
            column_name_in_part = alter_conversions->getColumnOldName(column_name_in_part);

        auto column_in_part = data_part_info_for_reader.getColumnsDescription().tryGetPhysical(column_name_in_part);

        if (column_in_part
            /// If the column was dropped by a pending mutation that hasn't been applied yet,
            /// the data in this part is stale. Treat it as missing so that the default value is used.
            /// This can happen if the column was dropped and then re-added with the same name.
            && !(alter_conversions && alter_conversions->isColumnDropped(column_name_in_part, share_nested)))
        {
            /// Resolved against the serialization the part holds for the column - which it always does, the column
            /// comes from its own list - instead of a newly built one.
            if (!column_in_storage->isSubcolumn()
                || column_in_part->type->tryGetSubcolumnType(
                       column_in_storage->getSubcolumnName(), data_part_info_for_reader.getSerialization(*column_in_part)))
            {
                add_column(column_name);
                return true;
            }

            /// Parent is present but the part's (older) type lacks the requested subcolumn (metadata-only
            /// `ALTER MODIFY COLUMN T -> Nullable(T)`). Read the parent so it can be converted and the
            /// subcolumn extracted from it, instead of being filled from the storage-type default.
            add_column(column_in_storage->getNameInStorage());
            return true;
        }
        else if (isTextIndexVirtualColumn(column_name_in_part)
            && canReadTextIndexVirtualColumnInPart(storage_snapshot, index_read_tasks, data_part_info_for_reader, column_name_in_part))
        {
            /// If there is a materialized text index in the part, use the virtual column directly.
            add_column(column_name);
            return true;
        }
        else if (const auto * missing = data_part_info_for_reader.getSerializationInfos().getMissingColumnInfo(column_name_in_part);
            missing && !missing->type_name.empty()
            && !(alter_conversions
                 && (alter_conversions->isColumnDropped(column_name_in_part, share_nested)
                     || alter_conversions->isColumnDropped(column_in_storage->getNameInStorage(), share_nested))))
        {
            /// Filled by the reader from the marker, which is not a physical column; a subcolumn the marker type lacks is extracted from
            /// the converted parent. A wide-part `Nested` leaf ignores the marker, so the inputs of its current default are still read.
            if (isSubcolumnMissingFromMarkerType(data_part_info_for_reader, column_name_in_part, column_in_storage->getSubcolumnName()))
                add_column(column_in_storage->getNameInStorage());
            else
                add_column(column_name);
        }

        /// A column the part does not store is materialized on read from its `DEFAULT` expression, but a
        /// patch part (a lightweight `UPDATE`) may supply its value. Read it, so that the patch is applied
        /// to it, instead of substituting its own default into the expression of the column that reads it.
        /// The column is not physical in this part, so this does not count as a column to read the row
        /// count from.
        /// A column without a `DEFAULT` of its own is read too: it is patched before the `DEFAULT` columns reading it
        /// are evaluated, or, if a missing sort-key column reads it, after their first evaluation, so that the sort-key
        /// column keeps the value its `DEFAULT` gave (see `MergeTreeReadersChain::executeActionsBeforePrewhere`).
        if (alter_conversions && alter_conversions->getColumnsUpdatedInPatches().contains(column_in_storage->getNameInStorage()))
            add_column(column_name);

        /// A sort-key column the part does not store keeps the value its `DEFAULT` gave before patches, as the rows
        /// of the part are sorted by it (see `IMergeTreeReader::getDefaultsDependingOn`). When a patch overwrites
        /// a column its expression reads, the `DEFAULT` columns reading it are evaluated again, and they must read
        /// that kept value, not one evaluated anew from the patched column. Read it, so that it is filled once,
        /// before the patches, exactly as if it was requested, whatever other columns are selected.
        else if (alter_conversions && alter_conversions->hasPatches())
        {
            if (getSortingKeyColumnsInStorage(*storage_snapshot->metadata).contains(column_in_storage->getNameInStorage()))
                add_column(column_name);
        }
    }

    /// Column doesn't have default value and don't exist in part
    /// don't need to add to required set.
    auto column_default = storage_snapshot->getDefault(column_name);

    /// A subcolumn does not have its own default expression: it is extracted from the evaluated
    /// default of the column in storage (see IMergeTreeReader::evaluateMissingDefaults),
    /// so the columns required by that expression must be read as well.
    if (!column_default && column_in_storage && column_in_storage->isSubcolumn())
        column_default = storage_snapshot->getDefault(column_in_storage->getNameInStorage());

    /// The analyzer builds `n` from the members `n.*` of a flattened `Nested`. Expanded once: a member's default may name `n`.
    if (share_nested && !column_in_storage && !column_default && required_columns.emplace(column_name).second)
    {
        bool result = false;
        for (const auto & member : storage_snapshot->metadata->getColumns().getNested(column_name))
            if (isArray(member.type))
                result |= injectRequiredColumnsRecursively(
                    member.name, storage_snapshot, alter_conversions, data_part_info_for_reader,
                    index_read_tasks, options, columns, required_columns, injected_columns, is_default_dependency);
        return result;
    }

    ASTPtr default_expression = column_default.has_value() ? column_default->expression : nullptr;
    if (!default_expression)
    {
        /// A `Nested` member the part lacks is read as arrays of the sizes its stored siblings share.
        if (column_in_storage && !column_in_storage->isSubcolumn() && share_nested && isArray(column_in_storage->type)
            && Nested::extractTableName(column_in_storage->name) != column_in_storage->name)
            add_column(column_name);
        return false;
    }

    /// Collect the source columns required for evaluation, not the formals of its lambdas, which may
    /// share a name with a table column the expression never reads (e.g. `x` in `arrayMap(x -> x + 1, [1])`).
    const NameSet identifiers = getColumnsReadByDefaultExpression(default_expression);

    bool result = false;
    for (const auto & identifier : identifiers)
        result |= injectRequiredColumnsRecursively(
            identifier, storage_snapshot, alter_conversions, data_part_info_for_reader, index_read_tasks,
            options, columns, required_columns, injected_columns, /*is_default_dependency=*/ true);

    return result;
}

}

namespace
{

/// The names an expression can refer to without reading a column: the formals of the enclosing lambdas,
/// and the aliases declared in the enclosing scopes.
struct DefaultExpressionScope
{
    NameSet lambda_formals;
    NameSet aliases;
};

/// The alias of `node` that hides a column of the same name, if any. `a AS a` reads the column `a`.
String getShadowingAlias(const IAST & node)
{
    String alias = node.tryGetAlias();
    if (alias.empty())
        return {};
    if (const auto * identifier = node.as<ASTIdentifier>(); identifier && identifier->name() == alias)
        return {};
    return alias;
}

/// Collects the aliases declared in a scope: the whole expression, or the body of a lambda.
/// The aliases declared in the body of a nested lambda are local to it.
void collectAliasesOfScope(const ASTPtr & node, NameSet & aliases)
{
    if (node->as<ASTSubquery>())
    {
        if (auto alias = getShadowingAlias(*node); !alias.empty())
            aliases.insert(alias);
        return;
    }

    /// The alias of a lambda, as in `(v -> v + 1) AS a`, names a callable: it does not hide the column `a`.
    if (const auto * function = node->as<ASTFunction>(); function && function->name == "lambda")
        return;

    if (auto alias = getShadowingAlias(*node); !alias.empty())
        aliases.insert(alias);

    for (const auto & child : node->children)
        collectAliasesOfScope(child, aliases);
}

void collectColumnsReadByDefaultExpression(const ASTPtr & node, const DefaultExpressionScope & scope, NameSet & result)
{
    checkStackSize();

    /// The expression of an alias is evaluated in its scope, but does not refer to itself: in `toString(x) AS x`, `x` is a column.
    std::optional<DefaultExpressionScope> scope_without_own_alias;
    const DefaultExpressionScope * current_scope = &scope;
    if (auto alias = getShadowingAlias(*node); !alias.empty() && scope.aliases.contains(alias))
    {
        scope_without_own_alias.emplace(scope);
        scope_without_own_alias->aliases.erase(alias);
        current_scope = &*scope_without_own_alias;
    }

    if (const auto * identifier = node->as<ASTIdentifier>())
    {
        if (!IdentifierSemantic::getColumnName(*identifier))
            return;

        /// A field of a lambda argument, such as `x.a` in `arrayMap(x -> x.a, arr)`, is resolved through the argument.
        if (current_scope->lambda_formals.contains(identifier->name())
            || (identifier->compound() && current_scope->lambda_formals.contains(identifier->name_parts.front())))
            return;

        if (current_scope->aliases.contains(identifier->name()))
            return;

        result.insert(identifier->name());
        return;
    }

    if (node->as<ASTSubquery>())
        return;

    if (const auto * function = node->as<ASTFunction>(); function && function->name == "lambda")
    {
        DefaultExpressionScope lambda_scope = *current_scope;
        for (const auto & name : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
        {
            lambda_scope.lambda_formals.insert(name);
            /// A formal hides an alias of the same name declared outside of the lambda.
            lambda_scope.aliases.erase(name);
        }

        const auto & body = function->arguments->children[1];
        collectAliasesOfScope(body, lambda_scope.aliases);
        collectColumnsReadByDefaultExpression(body, lambda_scope, result);
        return;
    }

    for (const auto & child : node->children)
        collectColumnsReadByDefaultExpression(child, *current_scope, result);
}

}

NameSet getColumnsReadByDefaultExpression(const ASTPtr & expression)
{
    /// Not `RequiredSourceColumnsData::requiredColumns`: it drops a name once an alias with that name is seen anywhere
    /// before it, regardless of the scope of the alias. Here an alias hides a column only in the scope it is declared in.
    DefaultExpressionScope scope;
    collectAliasesOfScope(expression, scope.aliases);

    NameSet result;
    collectColumnsReadByDefaultExpression(expression, scope, result);
    return result;
}

NameSet getSortingKeyColumnsInStorage(const StorageInMemoryMetadata & metadata)
{
    NameSet result;
    const auto & columns = metadata.getColumns();
    for (const auto & name : metadata.getColumnsRequiredForSortingKey())
    {
        if (auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name))
            result.insert(column->getNameInStorage());
        else
            result.insert(name);
    }
    return result;
}

bool canReadTextIndexInPart(const IMergeTreeIndex & index, const IMergeTreeDataPartInfoForReader & part_info)
{
    /// The index may be not materialized in this part (e.g. after `ALTER TABLE ADD INDEX`), or its files
    /// may be present on disk but absent from the checksums (e.g. left behind by a mutation). In both
    /// cases there is nothing to read from, and the virtual columns have to be computed from the column data.
    ///
    /// This must be the same check as the one in the index readers (`getDeserializedFormat`), and not
    /// `IMergeTreeDataPart::hasSecondaryIndex`, which also accepts index files that are not in the checksums.
    if (!index.getDeserializedFormat(part_info, index.getFileName()))
        return false;

    /// Patches are joined by the keys read in the first step, which the text index reader cannot read.
    auto alter_conversions = part_info.isProjectionPart() ? nullptr : part_info.getAlterConversions();
    return !alter_conversions || !alter_conversions->hasPatches();
}

bool isSubcolumnMissingFromMarkerType(
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader, const String & name_in_part, const String & subcolumn_name)
{
    if (subcolumn_name.empty())
        return false;
    const auto * missing = data_part_info_for_reader.getSerializationInfos().getMissingColumnInfo(name_in_part);
    return missing && !missing->type_name.empty()
        && !getStoredDataType(missing->type_name)->tryGetSubcolumnType(subcolumn_name);
}

/// Whether the read of the part extracts `subcolumn` from its own column: the part has the column, or its marker, in a type
/// that lacks the subcolumn (see `injectRequiredColumnsRecursively`).
static bool isSubcolumnExtractedFromColumnInPart(const IMergeTreeDataPartInfoForReader & part, const NameAndTypePair & subcolumn)
{
    auto name_in_storage = subcolumn.getNameInStorage();
    auto name_in_part = name_in_storage;
    auto alter_conversions = part.isProjectionPart() ? nullptr : part.getAlterConversions();
    if (alter_conversions && alter_conversions->isColumnRenamed(name_in_part))
        name_in_part = alter_conversions->getColumnOldName(name_in_part);

    bool share_nested = (*part.getStorageSettings())[MergeTreeSetting::share_nested_offsets];
    if (alter_conversions
        && (alter_conversions->isColumnDropped(name_in_part, share_nested) || alter_conversions->isColumnDropped(name_in_storage, share_nested)))
        return false;

    if (auto column_in_part = part.getColumnsDescription().tryGetPhysical(name_in_part))
        return !column_in_part->type->tryGetSubcolumnType(subcolumn.getSubcolumnName(), part.getSerialization(*column_in_part));

    return isSubcolumnMissingFromMarkerType(part, name_in_part, subcolumn.getSubcolumnName());
}

/** If some of the requested columns are not in the part,
  * then find out which columns may need to be read further,
  * so that you can calculate the DEFAULT expression for these columns.
  * Adds them to the `columns`.
  */
NameSet injectRequiredColumns(
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const StorageSnapshotPtr & storage_snapshot,
    const IndexReadTasks & index_read_tasks,
    bool with_subcolumns,
    Names & columns)
{
    NameSet required_columns{std::begin(columns), std::end(columns)};
    NameSet injected_columns;

    bool have_at_least_one_physical_column = false;
    AlterConversionsPtr alter_conversions;
    if (!data_part_info_for_reader.isProjectionPart())
        alter_conversions = data_part_info_for_reader.getAlterConversions();

    auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical)
        .withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader)
        .withSubcolumns(with_subcolumns);

    for (size_t i = 0; i < columns.size(); ++i)
    {
        /// We are going to fetch physical columns and system columns first
        if (!storage_snapshot->tryGetColumn(options, columns[i]))
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "There is no column or subcolumn {} in table", columns[i]);

        /// Copy columns[i] to avoid a dangling reference: injectRequiredColumnsRecursively may call
        /// columns.emplace_back, which can reallocate the vector and invalidate any reference into it.
        String column_name = columns[i];
        have_at_least_one_physical_column |= injectRequiredColumnsRecursively(
            column_name,
            storage_snapshot,
            alter_conversions,
            data_part_info_for_reader,
            index_read_tasks,
            options,
            columns,
            required_columns,
            injected_columns,
            /*is_default_dependency=*/ false);
    }

    /** Add a column of the minimum size.
        * Used in case when no column is needed or files are missing, but at least you need to know number of rows.
        * Adds to the columns.
        */
    if (!have_at_least_one_physical_column)
    {
        /// Use the intersection of part columns and metadata columns to find the minimum size column.
        /// The column must exist both physically in the part (to be readable) and in the current metadata
        /// (to be resolvable by the StorageSnapshot). This handles cases where the table schema has changed
        /// since the part was created: columns may have been added (not in the part) or dropped (not in metadata).
        const auto & part_columns = data_part_info_for_reader.getColumns();
        NamesAndTypesList available_columns;
        for (const auto & column : part_columns)
        {
            if (storage_snapshot->tryGetColumn(options, column.name))
                available_columns.push_back(column);
        }

        if (available_columns.empty())
            available_columns = part_columns;

        const auto minimum_size_column_name = data_part_info_for_reader.getColumnNameWithMinimumCompressedSize(available_columns);
        columns.push_back(minimum_size_column_name);
        /// correctly report added column
        injected_columns.insert(columns.back());
    }

    return injected_columns;
}

MergeTreeBlockSizePredictor::MergeTreeBlockSizePredictor(
    const MergeTreeDataPartInfoForReaderPtr & data_part_,
    const Names & columns,
    const Block & sample_block,
    const StorageMetadataPtr & metadata_snapshot_,
    bool allow_subcolumns_sizes_calculation_)
    : data_part(data_part_)
    , metadata_snapshot(metadata_snapshot_)
    , allow_subcolumns_sizes_calculation(allow_subcolumns_sizes_calculation_)
{
    number_of_rows_in_part = data_part->getRowCount();

    /// Initialize with sample block until update won't called.
    initialize(sample_block, {}, columns);
}

void MergeTreeBlockSizePredictor::initialize(const Block & sample_block, const Columns & columns, const Names & names, bool from_update)
{
    /// Columns that are read only by `PREWHERE` steps are absent from the result block (the header of the reading step
    /// contains only columns that are used later in the query), but they still occupy memory while the block is being read.
    /// Their sizes cannot be measured in `update`, so they keep the estimation obtained from the part in the constructor.
    size_t prewhere_only_fixed_columns_bytes_per_row = 0;
    std::vector<ColumnInfo> prewhere_only_dynamic_columns_infos;
    if (from_update)
    {
        for (const auto & [column_name, size_of_value] : fixed_columns_from_part)
        {
            if (!sample_block.has(column_name))
                prewhere_only_fixed_columns_bytes_per_row += size_of_value;
        }

        for (auto & info : dynamic_columns_infos)
        {
            if (!sample_block.has(info.name))
                prewhere_only_dynamic_columns_infos.push_back(std::move(info));
        }
    }

    fixed_columns_bytes_per_row = prewhere_only_fixed_columns_bytes_per_row;
    dynamic_columns_infos = std::move(prewhere_only_dynamic_columns_infos);

    std::unordered_set<String> names_set;
    if (!from_update)
        names_set.insert(names.begin(), names.end());

    size_t num_columns = sample_block.columns();
    for (size_t pos = 0; pos < num_columns; ++pos)
    {
        const auto & column_with_type_and_name = sample_block.getByPosition(pos);
        const auto & column_name = column_with_type_and_name.name;
        const auto & column_data = from_update ? columns[pos] : column_with_type_and_name.column;

        if (!from_update && !names_set.contains(column_name))
            continue;

        /// At least PREWHERE filter column might be const.
        if (typeid_cast<const ColumnConst *>(column_data.get()))
            continue;

        auto column_from_part = data_part->tryGetColumnForTable(column_name, metadata_snapshot->getColumns());
        if ((!column_from_part || !column_from_part->isSubcolumn()) && column_data->valuesHaveFixedSize())
        {
            size_t size_of_value = column_data->sizeOfValueIfFixed();
            fixed_columns_bytes_per_row += size_of_value;
            max_size_per_row_fixed = std::max(max_size_per_row_fixed, static_cast<double>(size_of_value));

            if (!from_update)
                fixed_columns_from_part.emplace_back(column_name, size_of_value);
        }
        else
        {
            ColumnInfo info;
            info.name = column_name;
            info.is_subcolumn = column_from_part && column_from_part->isSubcolumn();
            /// If column isn't fixed and doesn't have checksum, than take first
            ColumnSize column_size;
            if (info.is_subcolumn && allow_subcolumns_sizes_calculation)
                column_size = data_part->getSubcolumnSize(column_name);
            else
                column_size = data_part->getColumnSize(column_from_part ? column_from_part->getNameInStorage() : column_name);

            info.bytes_per_row_global = column_size.data_uncompressed
                ? static_cast<double>(column_size.data_uncompressed) / static_cast<double>(number_of_rows_in_part)
                : static_cast<double>(column_data->byteSize()) / static_cast<double>(std::max<size_t>(1, column_data->size()));

            dynamic_columns_infos.emplace_back(info);
        }
    }

    bytes_per_row_global = static_cast<double>(fixed_columns_bytes_per_row);
    for (auto & info : dynamic_columns_infos)
    {
        info.bytes_per_row = info.bytes_per_row_global;
        bytes_per_row_global += info.bytes_per_row_global;

        max_size_per_row_dynamic = std::max<double>(max_size_per_row_dynamic, info.bytes_per_row);
    }
    bytes_per_row_current = bytes_per_row_global;
}

void MergeTreeBlockSizePredictor::startBlock()
{
    block_size_bytes = 0;
    block_size_rows = 0;
    for (auto & info : dynamic_columns_infos)
        info.size_bytes = 0;
}

/// TODO: add last_read_row_in_part parameter to take into account gaps between adjacent ranges
void MergeTreeBlockSizePredictor::update(const Block & sample_block, const Columns & columns, size_t num_rows, double decay)
{
    if (columns.size() != sample_block.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Inconsistent number of columns passed to MergeTreeBlockSizePredictor. "
                        "Have {} in sample block and {} columns in list",
                        toString(sample_block.columns()), toString(columns.size()));

    if (!is_initialized_in_update)
    {
        /// Reinitialize with read block to update estimation for DEFAULT and MATERIALIZED columns without data.
        /// Columns that are read only by `PREWHERE` steps are absent from the read block and keep the estimation from the part.
        initialize(sample_block, columns, {}, true);
        is_initialized_in_update = true;
    }

    if (num_rows < block_size_rows)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Updated block has less rows ({}) than previous one ({})",
                        num_rows, block_size_rows);
    }

    size_t diff_rows = num_rows - block_size_rows;
    block_size_bytes = num_rows * fixed_columns_bytes_per_row;
    bytes_per_row_current = static_cast<double>(fixed_columns_bytes_per_row);
    block_size_rows = num_rows;

    /// Make recursive updates for each read row: v_{i+1} = (1 - decay) v_{i} + decay v_{target}
    /// Use sum of geometric sequence formula to update multiple rows: v{n} = (1 - decay)^n v_{0} + (1 - (1 - decay)^n) v_{target}
    /// NOTE: DEFAULT and MATERIALIZED columns without data has inaccurate estimation of v_{target}
    double alpha = std::pow(1. - decay, diff_rows);

    max_size_per_row_dynamic = 0;
    for (auto & info : dynamic_columns_infos)
    {
        auto position = sample_block.findPositionByName(info.name);
        if (!position)
        {
            /// The column is read only by `PREWHERE` steps, its actual size in the block is unknown.
            /// Keep the current estimation of bytes per row and account the estimated size of the column.
            info.size_bytes = static_cast<size_t>(info.bytes_per_row * static_cast<double>(num_rows));
            block_size_bytes += info.size_bytes;
            bytes_per_row_current += info.bytes_per_row;
            max_size_per_row_dynamic = std::max<double>(max_size_per_row_dynamic, info.bytes_per_row);
            continue;
        }

        size_t new_size = columns[*position]->byteSize();
        size_t diff_size = new_size - info.size_bytes;

        double local_bytes_per_row = static_cast<double>(diff_size) / static_cast<double>(diff_rows);
        info.bytes_per_row = alpha * info.bytes_per_row + (1. - alpha) * local_bytes_per_row;

        /// For subcolumns, the output column size can be much smaller than what was
        /// actually read from disk (e.g. a Map subcolumn reads the entire Map but
        /// only extracts one key's values). Prevent the estimate from dropping below
        /// the global average so that chunk sizes stay appropriate for the real I/O cost.
        if (info.is_subcolumn)
            info.bytes_per_row = std::max(info.bytes_per_row, info.bytes_per_row_global);

        info.size_bytes = new_size;
        block_size_bytes += new_size;
        bytes_per_row_current += info.bytes_per_row;

        max_size_per_row_dynamic = std::max<double>(max_size_per_row_dynamic, info.bytes_per_row);
    }
}

PrewhereExprStepPtr createLightweightDeleteStep(bool remove_filter_column)
{
    PrewhereExprStep step
    {
        .type = PrewhereExprStep::Filter,
        .actions = nullptr,
        .filter_column_name = RowExistsColumn::name,
        .remove_filter_column = remove_filter_column,
        .need_filter = true,
        .perform_alter_conversions = true,
        .columns_overwritten_by_chain = {},
        .mutation_version = std::nullopt,
    };

    return std::make_shared<PrewhereExprStep>(std::move(step));
}

void addPatchPartsColumns(
    MergeTreeReadTaskColumns & result,
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const StorageSnapshotPtr & storage_snapshot,
    const IndexReadTasks & index_read_tasks,
    const GetColumnsOptions & options,
    const PatchPartsForReader & patch_parts,
    const Names & all_columns_to_read,
    bool has_lightweight_delete)
{
    if (patch_parts.empty())
        return;

    NameSet required_key_columns;
    result.patch_columns.resize(patch_parts.size());
    result.patch_subcolumns_to_extract.resize(patch_parts.size());
    const bool table_has_part_offset_column = storage_snapshot->metadata->getColumns().has("_part_offset");

    for (size_t i = 0; i < patch_parts.size(); ++i)
    {
        NameSet patch_columns_to_read_set;

        const auto & patch_part_columns = patch_parts[i].part->getColumnsDescription();
        const auto & alter_conversions = patch_parts[i].part->getAlterConversions();

        for (const auto & column_name : all_columns_to_read)
        {
            auto column_in_storage = storage_snapshot->getColumn(options, column_name);
            auto column_name_in_patch = column_in_storage.getNameInStorage();

            if (alter_conversions && alter_conversions->isColumnRenamed(column_name_in_patch))
                column_name_in_patch = alter_conversions->getColumnOldName(column_name_in_patch);

            if (isPatchPartSystemColumn(column_name_in_patch) || !patch_part_columns.hasPhysical(column_name_in_patch))
                continue;

            /// The type of a patch part can lack a subcolumn of the type in storage (the codes of a `Quantized` codec): it is
            /// computed from the patched column, unless the part extracts it from its own, patched, column.
            if (column_in_storage.isSubcolumn()
                && !patch_part_columns.hasColumnOrSubcolumn(
                    GetColumnsOptions::All, Nested::concatenateName(column_name_in_patch, column_in_storage.getSubcolumnName())))
            {
                if (isSubcolumnExtractedFromColumnInPart(data_part_info_for_reader, column_in_storage))
                    continue;
                patch_columns_to_read_set.insert(column_in_storage.getNameInStorage());
                result.patch_subcolumns_to_extract[i].push_back(column_in_storage);
                continue;
            }

            /// Add requested column name, not the column name in patch, for correct query analysis and applying patches.
            /// This column name will be translated to the column name in patch in MergeTree reader.
            patch_columns_to_read_set.insert(column_name);
        }

        if (has_lightweight_delete && patch_part_columns.has(RowExistsColumn::name))
        {
            patch_columns_to_read_set.insert(RowExistsColumn::name);
        }

        auto patch_key_columns = getKeyColumnsRequiredForPatch(patch_parts[i]);
        patch_columns_to_read_set.insert(patch_key_columns.begin(), patch_key_columns.end());

        for (const auto & key_column_name : patch_key_columns)
        {
            /// The range reader supplies the row offsets when a column of the table hides `_part_offset`.
            if (patch_parts[i].mode != PatchMode::Merge || key_column_name != "_part_offset" || !table_has_part_offset_column)
                required_key_columns.insert(key_column_name);
        }

        Names patch_columns_to_read_names(patch_columns_to_read_set.begin(), patch_columns_to_read_set.end());

        fiu_do_on(FailPoints::patch_parts_reverse_column_order,
        {
            /// Simulate non-deterministic NameSet iteration producing different column
            /// orderings for different patches. This reproduces the bug fixed in
            /// getUpdatedHeader (applyPatches.cpp) where sortColumns() normalizes order
            /// before the positional assertCompatibleHeader comparison.
            if (i % 2 == 1)
                std::reverse(patch_columns_to_read_names.begin(), patch_columns_to_read_names.end());
        });

        result.patch_columns[i] = storage_snapshot->getColumnsByNames(options, patch_columns_to_read_names);

        /// A table column may hide a system column of the patch part.
        for (auto & column : result.patch_columns[i])
            if (auto system_column = getAllPatchPartSystemColumns().tryGetByName(column.name))
                column = *system_column;
    }

    auto & first_step_columns = result.pre_columns.empty() ? result.columns : result.pre_columns.front();
    auto first_step_columns_set = first_step_columns.getNameSet();

    /// `injectRequiredColumns` falls back to a minimum-size column when none of the names it is given resolves to one present in the part.
    auto names_to_read = first_step_columns.getNames();

    for (const auto & key_column_name : required_key_columns)
    {
        if (!first_step_columns_set.contains(key_column_name))
            names_to_read.push_back(key_column_name);
    }

    /// A key column absent from the part is materialized from its DEFAULT expression over this step's
    /// block alone, where an absent input of that expression yields its type's default, not its value.
    injectRequiredColumns(data_part_info_for_reader, storage_snapshot, index_read_tasks, options.with_subcolumns, names_to_read);

    for (const auto & name : names_to_read)
    {
        if (first_step_columns_set.insert(name).second)
            first_step_columns.push_back(storage_snapshot->getColumn(options, name));
    }
}

GetColumnsOptions getReadTaskColumnsOptions(bool with_subcolumns)
{
    return GetColumnsOptions(GetColumnsOptions::All)
        .withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader)
        .withSubcolumns(with_subcolumns);
}

MergeTreeReadTaskColumns getReadTaskColumns(
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const StorageSnapshotPtr & storage_snapshot,
    const Names & required_columns,
    const FilterDAGInfoPtr & row_level_filter,
    const PrewhereInfoPtr & prewhere_info,
    const PrewhereExprSteps & mutation_steps,
    const IndexReadTasks & index_read_tasks,
    const ExpressionActionsSettings & actions_settings,
    const MergeTreeReaderSettings & reader_settings,
    bool with_subcolumns)
{
    MergeTreeReadTaskColumns result;
    NameSet columns_from_previous_steps;
    Names column_to_read_after_prewhere = required_columns;

    /// Inject columns required for defaults evaluation
    injectRequiredColumns(data_part_info_for_reader, storage_snapshot, index_read_tasks, with_subcolumns, column_to_read_after_prewhere);

    const auto options = getReadTaskColumnsOptions(with_subcolumns);

    auto add_step = [&](const PrewhereExprStep & step)
    {
        /// Computation results from previous steps might be used in the current step as well. In such a case these
        /// computed columns will be present in the current step inputs. They don't need to be read from the disk so
        /// exclude them from the list of columns to read. This filtering must be done before injecting required
        /// columns to avoid adding unnecessary columns or failing to find required columns that are computation
        /// results from previous steps.
        /// Example: step1: sin(a)>b, step2: sin(a)>c

        /// If actions are empty then step is a filter step with a plain identifier as a filter column.
        Names required_source_columns;
        if (step.actions)
            required_source_columns = step.actions->getActionsDAG().getRequiredColumnsNames();
        else if (!step.filter_column_name.empty())
            required_source_columns = Names{step.filter_column_name};

        Names step_column_names;
        for (const auto & name : required_source_columns)
        {
            if (!columns_from_previous_steps.contains(name))
                step_column_names.push_back(name);
        }

        const bool has_adaptive_granularity = data_part_info_for_reader.getIndexGranularityInfo().mark_type.adaptive;

        /// If part has non-adaptive granularity we always have to read at least one column
        /// because we cannot determine the correct size of the last granule without reading data.
        if (!step_column_names.empty() || !has_adaptive_granularity)
        {
            injectRequiredColumns(
                data_part_info_for_reader, storage_snapshot,
                index_read_tasks, with_subcolumns, step_column_names);
        }

        /// More columns could have been added, filter them as well by the list of columns from previous steps.
        Names columns_to_read_in_step;
        for (const auto & name : step_column_names)
        {
            if (columns_from_previous_steps.emplace(name).second)
                columns_to_read_in_step.push_back(name);
        }

        /// Add results of the step to the list of already "known" columns so that we don't read or compute them again.
        if (step.actions && step.project_inputs)
        {
            /// A step that projects its inputs (an on-fly mutation step) keeps in the block only the outputs of its
            /// actions. Every other column, read in this step or in an earlier one, is gone after it, e.g. a subcolumn
            /// `b.x` read to evaluate `z DEFAULT b.x + 1` while the mutation outputs only its parent `b`. Such a column
            /// is not "known" to the later steps: the ones that need it, including the last one when the query selects
            /// it, read it again.
            columns_from_previous_steps.clear();
            for (const auto * output : step.actions->getActionsDAG().getOutputs())
                columns_from_previous_steps.insert(output->result_name);
        }
        else if (step.actions)
        {
            for (const auto & name : step.actions->getActionsDAG().getNames())
                columns_from_previous_steps.insert(name);
        }

        result.pre_columns.push_back(storage_snapshot->getColumnsByNames(options, columns_to_read_in_step));
    };

    for (const auto & step : mutation_steps)
        add_step(*step);

    if (prewhere_info || row_level_filter || !index_read_tasks.empty())
    {
        auto prewhere_actions = MergeTreeSelectProcessor::getPrewhereActions(
            row_level_filter,
            prewhere_info,
            index_read_tasks,
            actions_settings,
            reader_settings.enable_multiple_prewhere_read_steps,
            reader_settings.force_short_circuit_execution,
            reader_settings.read_ahead_prewhere_columns);

        for (const auto & step : prewhere_actions.steps)
            add_step(*step);
    }

    /// Remove columns read in prewehere from the list of columns to read.
    Names post_column_names;
    for (const auto & name : column_to_read_after_prewhere)
    {
        if (!columns_from_previous_steps.contains(name))
            post_column_names.push_back(name);
    }

    result.columns = storage_snapshot->getColumnsByNames(options, post_column_names);
    return result;
}

MergeTreeReadTaskColumns getReadTaskColumnsForMerge(
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const StorageSnapshotPtr & storage_snapshot,
    const Names & required_columns,
    const PrewhereExprSteps & mutation_steps)
{
    return getReadTaskColumns(
        data_part_info_for_reader,
        storage_snapshot,
        required_columns,
        /*row_level_filter=*/ nullptr,
        /*prewhere_info=*/ nullptr,
        mutation_steps,
        /*index_read_tasks*/ {},
        /*actions_settings=*/ {},
        /*reader_settings=*/ MergeTreeReaderSettings::createFromSettings(),
        storage_snapshot->storage.supportsSubcolumns());
}

}
