#include <Interpreters/inplaceBlockConversions.h>

#include <functional>
#include <utility>

#include <Core/Block.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Databases/enableAllExperimentalSettings.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTWithAlias.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnQBit.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Functions/FunctionFactory.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageDummy.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>

#include <Planner/CollectTableExpressionData.h>
#include <Planner/Utils.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>

namespace DB
{

namespace Setting
{
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

namespace
{
/// Add all required expressions for missing columns calculation
void addDefaultRequiredExpressionsRecursively(
    const Block & block,
    const String & required_column_name,
    DataTypePtr required_column_type,
    const ColumnsDescription & columns,
    ASTPtr default_expr_list_accum,
    NameSet & added_columns,
    bool null_as_default)
{
    checkStackSize();

    bool is_column_in_query = block.has(required_column_name);
    bool convert_null_to_default = false;

    if (is_column_in_query)
        convert_null_to_default = null_as_default && isNullableOrLowCardinalityNullable(block.findByName(required_column_name)->type) && !isNullableOrLowCardinalityNullable(required_column_type);

    if ((is_column_in_query && !convert_null_to_default) || added_columns.contains(required_column_name))
        return;

    auto column_default = columns.getDefault(required_column_name);

    if (column_default)
    {
        /// expressions must be cloned to prevent modification by the ExpressionAnalyzer
        auto column_default_expr = column_default->expression->clone();

        /// Our default may depend on columns with default expr which not present in block
        /// we have to add them to block too
        RequiredSourceColumnsVisitor::Data columns_context;
        RequiredSourceColumnsVisitor(columns_context).visit(column_default_expr);
        NameSet required_columns_names = columns_context.requiredColumns();
        auto required_type = make_intrusive<ASTLiteral>(columns.get(required_column_name).type->getName());

        auto expr = makeASTFunction("_CAST", column_default_expr, required_type);

        if (is_column_in_query && convert_null_to_default)
        {
            expr = makeASTFunction("ifNull", make_intrusive<ASTIdentifier>(required_column_name), std::move(expr));
            /// ifNull does not respect LowCardinality.
            /// It may be fixed later or re-implemented properly for identical types.
            expr = makeASTFunction("_CAST", std::move(expr), required_type);
        }
        default_expr_list_accum->children.emplace_back(setAlias(expr, required_column_name));

        added_columns.emplace(required_column_name);

        for (const auto & next_required_column_name : required_columns_names)
        {
            /// Required columns of the default expression should not be converted to NULL,
            /// since this map value to default and MATERIALIZED values will not work.
            ///
            /// Consider the following structure:
            /// - A Nullable(Int64)
            /// - X Int64 materialized coalesce(A, -1)
            ///
            /// With recursive_null_as_default=true you will get:
            ///
            ///     _CAST(coalesce(A, -1), 'Int64') AS X, NULL AS A
            ///
            /// And this will ignore default expression.
            bool recursive_null_as_default = false;
            addDefaultRequiredExpressionsRecursively(block,
                next_required_column_name, required_column_type,
                columns, default_expr_list_accum, added_columns,
                recursive_null_as_default);
        }
    }
    else if (columns.has(required_column_name))
    {
        /// In case of dictGet function we allow to use it with identifier dictGet(identifier, 'column_name', key_expression)
        /// and this identifier will be in required columns. If such column is not in ColumnsDescription we ignore it.

        /// This column is required, but doesn't have default expression, so lets use "default default"
        const auto & column = columns.get(required_column_name);
        auto default_value = column.type->getDefault();
        ASTPtr expr = make_intrusive<ASTLiteral>(default_value);
        if (is_column_in_query && convert_null_to_default)
        {
            /// We should CAST default value to required type, otherwise the result of ifNull function can be different type.
            auto cast_expr = makeASTFunction("_CAST", std::move(expr), make_intrusive<ASTLiteral>(columns.get(required_column_name).type->getName()));
            expr = makeASTFunction("ifNull", make_intrusive<ASTIdentifier>(required_column_name), std::move(cast_expr));
        }
        default_expr_list_accum->children.emplace_back(setAlias(expr, required_column_name));
        added_columns.emplace(required_column_name);
    }
}


ASTPtr defaultRequiredExpressions(const Block & block, const NamesAndTypesList & required_columns, const ColumnsDescription & columns, bool null_as_default)
{
    ASTPtr default_expr_list = make_intrusive<ASTExpressionList>();

    NameSet added_columns;
    for (const auto & column : required_columns)
        addDefaultRequiredExpressionsRecursively(block, column.name, column.type, columns, default_expr_list, added_columns, null_as_default);

    if (default_expr_list->children.empty())
        return nullptr;

    return default_expr_list;
}

ASTPtr convertRequiredExpressions(Block & block, const NamesAndTypesList & required_columns, const ColumnDefaults & column_defaults, bool forbid_default_defaults)
{
    ASTPtr conversion_expr_list = make_intrusive<ASTExpressionList>();
    for (const auto & required_column : required_columns)
    {
        if (!block.has(required_column.name))
            continue;

        const auto & column_in_block = block.getByName(required_column.name);
        if (column_in_block.type->equals(*required_column.type))
            continue;

        /// Converting a column from nullable to non-nullable may cause 'Cannot convert column' error when NULL values exist.
        /// Users should specify DEFAULT expression in ALTER MODIFY COLUMN statement to replace NULL values.
        if (isNullableOrLowCardinalityNullable(column_in_block.type) && !isNullableOrLowCardinalityNullable(required_column.type))
        {
            /// Before executing ALTER we explicitly check that user provided DEFAULT value to make it a conscious decision.
            /// However, we may still need to use type's default value in some cases
            /// (e.g. if a second ALTER removes the DEFAULT, but first is not completed).
            ASTPtr default_value;
            if (auto it = column_defaults.find(required_column.name); it != column_defaults.end())
                default_value = it->second.expression;
            else if (!forbid_default_defaults)
                default_value = make_intrusive<ASTLiteral>(required_column.type->getDefault());
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot convert column '{}' from nullable type {} to non-nullable type {}. "
                    "Please specify `DEFAULT` expression in ALTER MODIFY COLUMN statement",
                    required_column.name, column_in_block.type->getName(), required_column.type->getName());

            /// _CAST(if(isNull(col), _CAST(default, 'T'), _CAST(assumeNotNull(col), 'T')), 'T')
            auto is_null = makeASTFunction("isNull", make_intrusive<ASTIdentifier>(required_column.name));
            auto cast_default = makeASTFunction("_CAST", default_value, make_intrusive<ASTLiteral>(required_column.type->getName()));
            auto cast_value = makeASTFunction("_CAST", makeASTFunction("assumeNotNull", make_intrusive<ASTIdentifier>(required_column.name)), make_intrusive<ASTLiteral>(required_column.type->getName()));
            auto filled = makeASTFunction("if", std::move(is_null), std::move(cast_default), std::move(cast_value));
            auto convert_func = makeASTFunction("_CAST", std::move(filled), make_intrusive<ASTLiteral>(required_column.type->getName()));
            conversion_expr_list->children.emplace_back(setAlias(convert_func, required_column.name));

            continue;
        }

        auto cast_func = makeASTFunction(
            "_CAST", make_intrusive<ASTIdentifier>(required_column.name), make_intrusive<ASTLiteral>(required_column.type->getName()));

        conversion_expr_list->children.emplace_back(setAlias(cast_func, required_column.name));

    }
    return conversion_expr_list;
}

/// The expression list resolved against a table made of `header`'s columns, with the context the resolution ran in
/// (the planner needs the same one afterwards) and the table itself: the column nodes of the expression point at it
/// and it has to outlive them.
struct ResolvedExpressionList
{
    QueryTreeNodePtr expression;
    ContextMutablePtr context;
    std::shared_ptr<TableNode> table;
};

ResolvedExpressionList resolveExpressionList(const Block & header, const ASTPtr & expr_list, ContextPtr context)
{
    auto execution_context = Context::createCopy(context);
    /// Column defaults are stored SQL: read table names in them as written.
    execution_context->setAllowCompoundTableIdentifierQualification(false);
    auto expression = buildQueryTree(expr_list, execution_context);

    ColumnsDescription fake_column_descriptions{};
    // Add columns from index to ensure names are unique in case of duplicated columns.
    for (const auto & column : header.getIndexByName())
        fake_column_descriptions.add(ColumnDescription(column.first, header.getByPosition(column.second).type), /*after_column=*/ "", /*first=*/false, /*add_subcolumns=*/false);
    auto storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, fake_column_descriptions);
    auto fake_table_expression = std::make_shared<TableNode>(storage, execution_context);

    QueryAnalyzer analyzer(false);
    analyzer.resolve(expression, fake_table_expression, execution_context);

    return {std::move(expression), std::move(execution_context), std::move(fake_table_expression)};
}

std::optional<ActionsDAG> createExpressionsAnalyzer(
    const Block & header,
    ASTPtr expr_list,
    bool save_unneeded_columns,
    ContextPtr context)
{
    if (!expr_list)
        return {};

    auto resolved = resolveExpressionList(header, expr_list, context);
    auto & expression = resolved.expression;
    auto & execution_context = resolved.context;

    GlobalPlannerContextPtr global_planner_context = std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
    auto planner_context = std::make_shared<PlannerContext>(execution_context, global_planner_context, SelectQueryOptions{});

    collectSetsAndSourceColumns(expression, planner_context, true /*keep_alias_columns*/);

    auto actions = buildActionsDAGFromExpressionNode(expression, header.getColumnsWithTypeAndName(), planner_context, {}).first;
    chassert(expression->getChildren().size() == actions.getOutputs().size());

    NamesWithAliases result_columns;
    for (size_t i = 0; i < expression->getChildren().size(); ++i)
        result_columns.emplace_back(actions.getOutputs()[i]->result_name, expr_list->children[i]->getAliasOrColumnName());

    if (!save_unneeded_columns)
        actions.addAliases(result_columns);
    else
        actions.project(result_columns);

    // Output columns without expression as-is
    NameSet outputs;
    for (const auto & output : actions.getOutputs())
        outputs.insert(output->result_name);
    for (const auto & input : actions.getInputs())
        if (!outputs.contains(input->result_name))
            actions.getOutputs().push_back(input);

    return actions;
}
}

void performRequiredConversions(Block & block, const NamesAndTypesList & required_columns, ContextPtr context, const ColumnDefaults & column_defaults, bool forbid_default_defaults)
{
    ASTPtr conversion_expr_list = convertRequiredExpressions(block, required_columns, column_defaults, forbid_default_defaults);
    if (conversion_expr_list->children.empty())
        return;

    std::optional<ActionsDAG> dag = createExpressionsAnalyzer(block, conversion_expr_list, true, context);

    if (dag)
    {
        auto expression = std::make_shared<ExpressionActions>(std::move(*dag), ExpressionActionsSettings(context));
        expression->execute(block);
    }
}

static bool needConvertAnyNullToDefault(const Block & header, const NamesAndTypesList & required_columns, const ColumnsDescription & columns)
{
    for (const auto & required_column : required_columns)
    {
        if (columns.has(required_column.name) && isNullableOrLowCardinalityNullable(header.findByName(required_column.name)->type) && !isNullableOrLowCardinalityNullable(required_column.type))
            return true;
    }
    return false;
}

QueryTreeNodePtr resolveMissingDefaults(
    const Block & header,
    const NamesAndTypesList & required_columns,
    const ColumnsDescription & columns,
    ContextPtr context,
    bool null_as_default)
{
    ASTPtr expr_list = defaultRequiredExpressions(header, required_columns, columns, null_as_default);
    if (!expr_list)
        return nullptr;
    return resolveExpressionList(header, expr_list, context).expression;
}

std::optional<ActionsDAG> evaluateMissingDefaults(
    const Block & header,
    const NamesAndTypesList & required_columns,
    const ColumnsDescription & columns,
    ContextPtr context,
    bool save_unneeded_columns,
    bool null_as_default)
{
    if (!columns.hasDefaults() && (!null_as_default || !needConvertAnyNullToDefault(header, required_columns, columns)))
        return {};

    ASTPtr expr_list = defaultRequiredExpressions(header, required_columns, columns, null_as_default);
    return createExpressionsAnalyzer(header, expr_list, save_unneeded_columns, context);
}

/// Checks that a type-directed `enumerateStreams` walk over `column` cannot meet a column class
/// it does not expect. It descends exactly the levels whose serializations `assert_cast` the
/// column (`Array`, `Nullable`, `Tuple`, `Map`, `Variant`, the typed paths of `Object`, and the
/// class-only `Dynamic`) and accepts everything else: serializations of scalars do not type-check
/// the column, and leaf divergence (e.g. a part storing `UInt32` for a column widened to
/// `UInt64`) is legitimate.
/// A wrapper mismatch means the type and the column were resolved from different sources
/// (the table's metadata vs a data part with an older type), which the walk itself would report
/// only as a `Bad cast` between two column classes, with no indication of which column it was.
static bool columnMatchesTypeStructure(const IColumn & column, const IDataType & type)
{
    /// A lazily replicated column describes data of its nested column.
    if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(&column))
        return columnMatchesTypeStructure(*column_replicated->getNestedColumn(), type);

    /// A column may be stored sparse at any nesting level (e.g. an element of a `Tuple`):
    /// the serialization is built from the column's own serialization info, so
    /// `SerializationSparse::enumerateStreams` pairs the same type with the values column.
    if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(&column))
        return columnMatchesTypeStructure(column_sparse->getValuesColumn(), type);

    if (const auto * type_array = typeid_cast<const DataTypeArray *>(&type))
    {
        const auto * column_array = typeid_cast<const ColumnArray *>(&column);
        return column_array && columnMatchesTypeStructure(column_array->getData(), *type_array->getNestedType());
    }

    if (const auto * type_nullable = typeid_cast<const DataTypeNullable *>(&type))
    {
        const auto * column_nullable = typeid_cast<const ColumnNullable *>(&column);
        return column_nullable && columnMatchesTypeStructure(column_nullable->getNestedColumn(), *type_nullable->getNestedType());
    }

    /// `SerializationLowCardinality::enumerateStreams` descends into the dictionary's nested
    /// column using the type's dictionary type.
    if (const auto * type_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&type))
    {
        const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column);
        return column_low_cardinality && columnMatchesTypeStructure(
            *column_low_cardinality->getDictionary().getNestedColumn(), *type_low_cardinality->getDictionaryType());
    }

    if (const auto * type_tuple = typeid_cast<const DataTypeTuple *>(&type))
    {
        const auto * column_tuple = typeid_cast<const ColumnTuple *>(&column);
        if (!column_tuple || column_tuple->tupleSize() != type_tuple->getElements().size())
            return false;

        for (size_t i = 0; i < column_tuple->tupleSize(); ++i)
            if (!columnMatchesTypeStructure(column_tuple->getColumn(i), *type_tuple->getElement(i)))
                return false;

        return true;
    }

    if (const auto * type_map = typeid_cast<const DataTypeMap *>(&type))
    {
        const auto * column_map = typeid_cast<const ColumnMap *>(&column);
        return column_map && columnMatchesTypeStructure(column_map->getNestedColumn(), *type_map->getNestedType());
    }

    /// `SerializationVariant::enumerateStreams` walks every alternative declared by the type and
    /// pairs it with the column's variant of the same global discriminator, so the whole
    /// alternative list has to match, not only the outer class.
    if (const auto * type_variant = typeid_cast<const DataTypeVariant *>(&type))
    {
        const auto * column_variant = typeid_cast<const ColumnVariant *>(&column);
        if (!column_variant || column_variant->getNumVariants() != type_variant->getVariants().size())
            return false;

        for (size_t i = 0; i < type_variant->getVariants().size(); ++i)
            if (!columnMatchesTypeStructure(column_variant->getVariantByGlobalDiscriminator(i), *type_variant->getVariant(i)))
                return false;

        return true;
    }

    /// `SerializationObject::enumerateStreams` walks every typed path declared by the type and
    /// looks it up in the column, so the typed paths have to match. Dynamic paths and shared data
    /// are taken from the column itself, hence they need no check.
    if (const auto * type_object = typeid_cast<const DataTypeObject *>(&type))
    {
        const auto * column_object = typeid_cast<const ColumnObject *>(&column);
        if (!column_object || column_object->getTypedPaths().size() != type_object->getTypedPaths().size())
            return false;

        for (const auto & [path, path_type] : type_object->getTypedPaths())
        {
            auto it = column_object->getTypedPaths().find(path);
            if (it == column_object->getTypedPaths().end() || !columnMatchesTypeStructure(*it->second, *path_type))
                return false;
        }

        return true;
    }

    /// `SerializationQBit::enumerateStreams` pairs the type's nested tuple with the column's
    /// nested tuple, so they have to match structurally.
    if (const auto * type_qbit = typeid_cast<const DataTypeQBit *>(&type))
    {
        const auto * column_qbit = typeid_cast<const ColumnQBit *>(&column);
        return column_qbit && columnMatchesTypeStructure(*column_qbit->getTuple(), *type_qbit->getNestedType());
    }

    /// The internal structure of a `Dynamic` column is data-dependent: `enumerateStreams` takes
    /// both the type and the column of its variant from the column itself, so only the class is
    /// checked here.
    if (typeid_cast<const DataTypeDynamic *>(&type))
        return typeid_cast<const ColumnDynamic *>(&column) != nullptr;

    return true;
}

static std::unordered_map<String, ColumnPtr> collectOffsetsColumns(
    const NamesAndTypesList & available_columns, const Columns & res_columns, bool share_nested_offsets)
{
    std::unordered_map<String, ColumnPtr> offsets_columns;

    ISerialization::StreamFileNameSettings stream_settings;
    stream_settings.share_nested_offsets = share_nested_offsets;

    auto available_column = available_columns.begin();
    for (size_t i = 0; i < available_columns.size(); ++i, ++available_column)
    {
        if (res_columns[i] == nullptr || isColumnConst(*res_columns[i]))
            continue;

        /// Small hack. Currently sparse serialization is not supported with Arrays.
        if (res_columns[i]->isSparse())
            continue;

        if (!columnMatchesTypeStructure(*res_columns[i], *available_column->type))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Column {} is listed with type {} among available columns, but its data has "
                "incompatible structure {}. It is likely that a type resolved from the table's "
                "metadata was combined with a column read from a data part with an older type",
                backQuote(available_column->name), available_column->type->getName(), res_columns[i]->dumpStructure());

        auto serialization = available_column->type->getSerialization(*available_column->type->getSerializationInfo(*res_columns[i]));
        serialization->enumerateStreams([&](const auto & subpath)
        {
            if (subpath.empty() || subpath.back().type != ISerialization::Substream::ArraySizes)
                return;

            auto stream_name = ISerialization::getFileNameForStream(*available_column, subpath, stream_settings);
            const auto & current_offsets_column = subpath.back().data.column;

            /// If for some reason multiple offsets columns are present
            /// for the same nested data structure, choose the one that is not empty.
            if (current_offsets_column && !current_offsets_column->empty())
            {
                auto & offsets_column = offsets_columns[stream_name];
                if (!offsets_column)
                {
                    offsets_column = current_offsets_column;
                }
                else
                {
                    /// If we are inside Variant element, it may happen that
                    /// offsets are different, because when we read Variant
                    /// element as a subcolumn, we expand this column according
                    /// to the discriminators, so, offsets column can be changed.
                    /// In this case we should select the original offsets column
                    /// of this stream, which is the smallest one.
                    bool inside_variant_element = false;
                    for (const auto & elem : subpath)
                        inside_variant_element |= elem.type == ISerialization::Substream::VariantElement;

                    if (offsets_column->size() != current_offsets_column->size() && inside_variant_element)
                        offsets_column = offsets_column->size() < current_offsets_column->size() ? offsets_column : current_offsets_column;
                }
            }
        }, available_column->type, res_columns[i]);
    }

    return offsets_columns;
}

static ColumnPtr createColumnWithDefaultValue(const IDataType & data_type, const String & subcolumn_name, size_t num_rows)
{
    auto const_column = data_type.createColumnConstWithDefaultValue(num_rows);

    /// We must turn a constant column into a full column because the interpreter could infer
    /// that it is constant everywhere but in some blocks (from other parts) it can be a full column.

    if (subcolumn_name.empty())
        return const_column->convertToFullColumnIfConst();

    /// Firstly get subcolumn from const column and then replicate.
    ColumnPtr data_column = const_column->getDataColumnPtr();
    data_column = data_type.getSubcolumn(subcolumn_name, data_column);

    return ColumnConst::create(std::move(data_column), num_rows)->convertToFullColumnIfConst();
}

/// `column` may have come from `Nested::convertToSubcolumns`, which moves the subcolumn delimiter,
/// so only its full `name` still describes the metadata shape. Returns nothing without a snapshot.
static std::optional<NameAndTypePair> tryGetColumnInStorage(
    const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column)
{
    if (!storage_snapshot)
        return {};

    auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns();
    return storage_snapshot->tryGetColumn(options, column.name);
}

static bool hasDefault(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column)
{
    if (!storage_snapshot)
        return false;

    if (storage_snapshot->getDefault(column.name).has_value())
        return true;

    auto column_in_storage = tryGetColumnInStorage(storage_snapshot, column);
    auto name_in_storage = column_in_storage ? column_in_storage->getNameInStorage() : column.getNameInStorage();
    return storage_snapshot->getDefault(name_in_storage).has_value();
}

static bool isSubcolumnOfAvailableColumn(
    const StorageSnapshotPtr & storage_snapshot,
    const NameAndTypePair & column,
    const NamesAndTypesList & requested_columns,
    const NameSet & additional_available_columns)
{
    if (!column.isSubcolumn())
        return false;

    auto column_in_storage = tryGetColumnInStorage(storage_snapshot, column);

    /// Not a subcolumn according to the metadata: a plain column missing from the part,
    /// which the offsets branch below legitimately owns.
    if (!column_in_storage || !column_in_storage->isSubcolumn())
        return false;

    /// Both names must come from the table's metadata: a part's own column list can still hold the
    /// pre-rename name, while evaluateMissingDefaults looks the parent up by its metadata name.
    auto parent_name = column_in_storage->getNameInStorage();
    return requested_columns.contains(parent_name) || additional_available_columns.contains(parent_name);
}

bool mayLeaveColumnToMissingDefaults(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column)
{
    /// A superset of the two cases in which `fillMissingColumns` leaves a column unfilled.
    return hasDefault(storage_snapshot, column) || (storage_snapshot && column.isSubcolumn());
}

static String removeTupleElementsFromSubcolumn(String subcolumn_name, const Names & tuple_elements)
{
    /// Add a dot to the end of name for convenience.
    subcolumn_name += ".";
    for (const auto & elem : tuple_elements)
    {
        auto pos = subcolumn_name.find(elem + ".");
        if (pos != std::string::npos)
            subcolumn_name.erase(pos, elem.size() + 1);
    }

    if (subcolumn_name.ends_with("."))
        subcolumn_name.pop_back();

    return subcolumn_name;
}

void fillMissingColumns(
    Columns & res_columns,
    size_t num_rows,
    const NamesAndTypesList & requested_columns,
    const NamesAndTypesList & available_columns,
    const NameSet & partially_read_columns,
    StorageSnapshotPtr storage_snapshot,
    const NameSet & missing_columns,
    bool share_nested_offsets,
    const NameSet & additional_available_columns,
    std::unordered_map<String, Columns> * shared_offsets_of_missing_defaults)
{
    size_t num_columns = requested_columns.size();
    if (num_columns != res_columns.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Invalid number of columns passed to fillMissingColumns. Expected {}, got {}",
            num_columns, res_columns.size());

    /// For a missing column of a nested data structure
    /// we must create not a column of empty arrays,
    /// but a column of arrays of correct length.

    /// First, collect offset columns for all arrays in the block.
    auto offsets_columns = collectOffsetsColumns(available_columns, res_columns, share_nested_offsets);

    ISerialization::StreamFileNameSettings stream_settings;
    stream_settings.share_nested_offsets = share_nested_offsets;

    /// Insert default values only for columns without default expressions.
    auto requested_column = requested_columns.begin();
    for (size_t i = 0; i < num_columns; ++i, ++requested_column)
    {
        if (res_columns[i] && partially_read_columns.contains(requested_column->name))
            res_columns[i] = nullptr;

        /// Nothing to fill.
        if (res_columns[i])
            continue;

        /// Collect the offsets the part already stores for the array levels of the column: for a
        /// subcolumn of a Nested structure they come from the shared offsets streams (e.g.
        /// `n.size0`), read from a sibling subcolumn or salvaged from the partial read of the
        /// missing column itself.
        std::vector<ColumnPtr> current_offsets;
        size_t num_dimensions = 0;

        const auto * array_type = typeid_cast<const DataTypeArray *>(requested_column->type.get());
        if (array_type && !offsets_columns.empty())
        {
            num_dimensions = array_type->getNumberOfDimensions();
            current_offsets.resize(num_dimensions);

            SerializationPtr serialization = IDataType::getSerialization(*requested_column);
            serialization->enumerateStreams([&](const auto & subpath)
            {
                if (subpath.empty() || subpath.back().type != ISerialization::Substream::ArraySizes)
                    return;

                size_t level = ISerialization::getArrayLevel(subpath);
                /// It can happen if element of Array is Map.
                if (level >= num_dimensions)
                    return;

                auto stream_name = ISerialization::getFileNameForStream(*requested_column, subpath, stream_settings);
                auto it = offsets_columns.find(stream_name);
                if (it != offsets_columns.end())
                    current_offsets[level] = it->second;
            });

            for (size_t j = 0; j < num_dimensions; ++j)
            {
                if (!current_offsets[j])
                {
                    current_offsets.resize(j);
                    break;
                }
            }
        }

        /// The default is filled in evaluateMissingDefaults from the column's expression. The
        /// expression knows nothing about the array sizes the part already pins down through the
        /// shared Nested offsets, so export those offsets and let the caller reconcile the
        /// evaluated values with them (see reconcileEvaluatedDefaultWithSharedOffsets).
        /// But if the column was explicitly marked as missing (frozen default at write time),
        /// fill with type-defaults even if a DEFAULT expression exists.
        if (hasDefault(storage_snapshot, *requested_column) && !missing_columns.contains(requested_column->getNameInStorage()))
        {
            if (shared_offsets_of_missing_defaults && !current_offsets.empty())
                (*shared_offsets_of_missing_defaults)[requested_column->name] = current_offsets;
            continue;
        }

        /// Subcolumn missing from the part's (older) type but whose parent is available (read here
        /// or produced by an earlier step): defer to evaluateMissingDefaults instead of default-
        /// filling. Needs a storage_snapshot, i.e. a caller that runs that pass (not Memory engine).
        if (isSubcolumnOfAvailableColumn(storage_snapshot, *requested_column, requested_columns, additional_available_columns))
            continue;

        if (!current_offsets.empty())
        {
            /// The subcolumn path and the storage type must come from the metadata shape, not from
            /// the possibly remapped pair: `getBaseTypeOfArray` silently stops descending when a
            /// name does not resolve, so a mismatched pair yields a column of the wrong type.
            auto column_in_storage = tryGetColumnInStorage(storage_snapshot, *requested_column);
            const auto & column_for_type = column_in_storage ? *column_in_storage : *requested_column;

            /// Subcolumn names count arrays from the root of the column (`sizeN`, a JSON path below an array),
            /// so a subcolumn is taken from the whole column when the shared offsets are its outer arrays.
            const auto & type_in_storage = column_for_type.getTypeInStorage();
            const auto * array_in_storage = typeid_cast<const DataTypeArray *>(type_in_storage.get());
            if (column_for_type.isSubcolumn() && array_in_storage
                && array_in_storage->getNumberOfDimensions() >= current_offsets.size())
            {
                DataTypePtr element_type = type_in_storage;
                for (size_t level = 0; level < current_offsets.size(); ++level)
                    element_type = assert_cast<const DataTypeArray &>(*element_type).getNestedType();

                /// Every element is the default, so the subcolumn of one element is replicated.
                ColumnPtr column = createColumnWithDefaultValue(*element_type, "", 1);
                for (size_t level = 0; level < current_offsets.size(); ++level)
                    column = ColumnArray::create(column, ColumnUInt64::create(1, 1));

                column = type_in_storage->getSubcolumn(column_for_type.getSubcolumnName(), column);
                for (size_t level = 0; level < current_offsets.size(); ++level)
                    column = assert_cast<const ColumnArray &>(*column).getDataPtr();

                size_t data_size = assert_cast<const ColumnUInt64 &>(*current_offsets.back()).getData().back();
                column = ColumnConst::create(column, data_size)->convertToFullColumnIfConst();
                for (auto it = current_offsets.rbegin(); it != current_offsets.rend(); ++it)
                    column = ColumnArray::create(column, *it);

                res_columns[i] = std::move(column);
                continue;
            }

            Names tuple_elements;
            SerializationPtr serialization = IDataType::getSerialization(column_for_type);

            /// Collect names of tuple elements on the path to the requested subcolumn, so they are skipped while
            /// getting the base type of array. Elements below the requested subcolumn belong to its own value type
            /// and must be kept, otherwise the Tuple wrapper is lost.
            const auto & requested_subcolumn_name = column_for_type.getSubcolumnName();
            /// Substreams rather than subcolumns: an element shadowed in the subcolumn namespace still
            /// contributes a dimension here. One element is shared by many paths, hence the dedup.
            NameSet visited_elements;
            serialization->enumerateStreams([&](const auto & path)
            {
                for (size_t j = 0; j < path.size(); ++j)
                {
                    if (path[j].type != ISerialization::Substream::TupleElement)
                        continue;

                    auto subcolumn_name = ISerialization::getSubcolumnNameForStream(path, j + 1);
                    if (subcolumn_name != requested_subcolumn_name
                        && !requested_subcolumn_name.starts_with(subcolumn_name + "."))
                        continue;

                    if (visited_elements.emplace(subcolumn_name).second)
                        tuple_elements.push_back(path[j].name_of_substream);
                }
            }, column_for_type.type);

            /// The number of dimensions that belongs to the array itself but not shared in Nested column.
            /// For example for column "n Nested(a UInt64, b Array(UInt64))" this value is 0 for `n.a` and 1 for `n.b`.
            size_t num_empty_dimensions = num_dimensions - current_offsets.size();

            auto base_type = getBaseTypeOfArray(column_for_type.getTypeInStorage(), tuple_elements);
            auto scalar_type = createArrayOfType(base_type, num_empty_dimensions);
            size_t data_size = assert_cast<const ColumnUInt64 &>(*current_offsets.back()).getData().back();

            /// Remove names of tuple elements because they are already processed by 'getBaseTypeOfArray'.
            auto subcolumn_name = removeTupleElementsFromSubcolumn(requested_subcolumn_name, tuple_elements);
            res_columns[i] = createColumnWithDefaultValue(*scalar_type, subcolumn_name, data_size);

            for (auto it = current_offsets.rbegin(); it != current_offsets.rend(); ++it)
                res_columns[i] = ColumnArray::create(res_columns[i], *it);
        }
        else
        {
            res_columns[i] = createColumnWithDefaultValue(*requested_column->getTypeInStorage(), requested_column->getSubcolumnName(), num_rows);
        }
    }
}

ColumnPtr reconcileEvaluatedDefaultWithSharedOffsets(
    const ColumnPtr & evaluated_column,
    const DataTypePtr & type,
    const Columns & shared_offsets)
{
    if (shared_offsets.empty())
        return evaluated_column;

    ColumnPtr evaluated = evaluated_column->convertToFullColumnIfConst()->convertToFullColumnIfSparse();

    /// The array columns of the evaluated value at the levels the shared offsets pin down.
    std::vector<const ColumnArray *> evaluated_arrays;
    evaluated_arrays.reserve(shared_offsets.size());
    const IColumn * current_column = evaluated.get();
    for (size_t level = 0; level < shared_offsets.size(); ++level)
    {
        const auto * array = typeid_cast<const ColumnArray *>(current_column);
        /// The evaluated column is not an array at a pinned level; there is nothing to reconcile against.
        if (!array)
            return evaluated;
        evaluated_arrays.push_back(array);
        current_column = &array->getData();
    }

    auto shared_offsets_data = [&](size_t level) -> const ColumnArray::Offsets &
    {
        return assert_cast<const ColumnUInt64 &>(*shared_offsets[level]).getData();
    };

    auto size_at = [](const ColumnArray::Offsets & offsets, size_t pos)
    {
        return offsets[pos] - (pos == 0 ? 0 : offsets[pos - 1]);
    };

    size_t num_rows = evaluated->size();
    if (shared_offsets_data(0).size() != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot reconcile an evaluated default with shared offsets: expected {} rows, got {}",
            shared_offsets_data(0).size(), num_rows);

    /// Row-wise agreement of array sizes between the evaluated column and the shared offsets, at
    /// every pinned level.
    PaddedPODArray<UInt8> row_matches(num_rows, 1);
    size_t num_matching_rows = 0;

    for (size_t row = 0; row < num_rows; ++row)
    {
        bool match = true;

        /// Ranges of positions belonging to this row at the current level. The absolute positions
        /// may differ between the evaluated column and the shared offsets (other rows may have
        /// mismatched there), but the lengths of the ranges agree while this row's outer levels do.
        size_t evaluated_begin = row;
        size_t expected_begin = row;
        size_t count = 1;

        for (size_t level = 0; level < shared_offsets.size(); ++level)
        {
            const auto & evaluated_offsets = evaluated_arrays[level]->getOffsets();
            const auto & expected_offsets = shared_offsets_data(level);

            for (size_t pos = 0; pos < count; ++pos)
            {
                if (size_at(evaluated_offsets, evaluated_begin + pos) != size_at(expected_offsets, expected_begin + pos))
                {
                    match = false;
                    break;
                }
            }

            /// An empty range stays empty at the deeper levels, nothing more to compare.
            if (!match || count == 0)
                break;

            [[maybe_unused]] size_t evaluated_end = evaluated_offsets[evaluated_begin + count - 1];
            size_t expected_end = expected_offsets[expected_begin + count - 1];
            evaluated_begin = evaluated_begin == 0 ? 0 : evaluated_offsets[evaluated_begin - 1];
            expected_begin = expected_begin == 0 ? 0 : expected_offsets[expected_begin - 1];
            count = expected_end - expected_begin;
            chassert(evaluated_end - evaluated_begin == count);
        }

        row_matches[row] = match;
        num_matching_rows += match;
    }

    if (num_matching_rows == num_rows)
        return evaluated;

    /// The fallback: type-default values shaped by the shared offsets, exactly what a column
    /// without a default expression reads as (see the offsets branch of fillMissingColumns).
    DataTypePtr type_below_pinned_levels = type;
    for (size_t level = 0; level < shared_offsets.size(); ++level)
        type_below_pinned_levels = assert_cast<const DataTypeArray &>(*type_below_pinned_levels).getNestedType();

    size_t data_size = shared_offsets_data(shared_offsets.size() - 1).back();
    ColumnPtr fallback = type_below_pinned_levels->createColumnConstWithDefaultValue(data_size)->convertToFullColumnIfConst();
    for (auto it = shared_offsets.rbegin(); it != shared_offsets.rend(); ++it)
        fallback = ColumnArray::create(fallback, *it);

    if (num_matching_rows == 0)
        return fallback;

    auto result = type->createColumn();
    result->reserve(num_rows);
    for (size_t row = 0; row < num_rows; ++row)
        result->insertFrom(row_matches[row] ? *evaluated : *fallback, row);

    return result;
}

/// Whether `ast` calls a function whose result its arguments do not determine. A function that is not known here, such
/// as a user-defined one, is taken as one, and a subquery and an `IN` with a set read from a table as well.
static bool callsNonDeterministicFunction(const IAST & ast, const ContextPtr & context)
{
    if (ast.as<ASTSubquery>())
        return true;

    if (const auto * function = ast.as<ASTFunction>(); function && function->name != "lambda")
    {
        /// The set of `IN` is constant only when it is written in the expression, such as in `k IN (1, 2)`. A set
        /// read from a table, such as one of the `Set` engine, can change between two reads.
        if (functionIsInOrGlobalInOperator(function->name))
        {
            const auto * arguments = function->arguments ? function->arguments->as<ASTExpressionList>() : nullptr;
            if (!arguments || arguments->children.size() != 2)
                return true;

            const auto & set = arguments->children[1];
            const auto * set_function = set->as<ASTFunction>();
            if (!set->as<ASTLiteral>() && !(set_function && set_function->name == "tuple"))
                return true;
        }

        /// These are as deterministic as the aggregate function their arguments name, such as an unseeded
        /// `groupArraySample`, which is known only with the types of its arguments.
        static const NameSet functions_of_aggregate_functions{"arrayReduce", "arrayReduceInRanges", "initializeAggregation"};
        const auto resolver = FunctionFactory::instance().tryGet(function->name, context);
        if (!resolver || !resolver->isDeterministic() || functions_of_aggregate_functions.contains(resolver->getName()))
            return true;
    }

    return std::ranges::any_of(ast.children, [&](const ASTPtr & child) { return callsNonDeterministicFunction(*child, context); });
}

NameSet getNonDeterministicDefaults(
    const Names & column_names,
    const ColumnsDescription & columns,
    const std::function<bool(const String &)> & is_filled_from_default_in_some_part,
    ContextPtr context)
{
    const auto defaults = columns.getDefaults();

    /// The functions of a default are made as a reader makes them to fill a column, with the settings of the features they
    /// can use turned on (see `IMergeTreeReader::createContextForDefaultExpressions`): the query can have the settings the
    /// default was created with off.
    ContextMutablePtr context_for_defaults;

    /// For each column with a default visited, whether its default is non-deterministic. A subcolumn, which a default
    /// can read as well, is filled together with its column.
    std::unordered_map<String, bool> visited;
    std::function<bool(const String &)> is_non_deterministic = [&](const String & name)
    {
        const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
        if (!column)
            return false;

        const auto it = defaults.find(column->getNameInStorage());
        if (it == defaults.end() || !is_filled_from_default_in_some_part(it->first))
            return false;

        if (const auto visited_it = visited.find(it->first); visited_it != visited.end())
            return visited_it->second;

        RequiredSourceColumnsVisitor::Data required_columns;
        auto expression = it->second.expression->clone();
        RequiredSourceColumnsVisitor(required_columns).visit(expression);

        if (!context_for_defaults)
        {
            context_for_defaults = Context::createCopy(context);
            enableAllExperimentalSettings(context_for_defaults);
        }

        const bool result = callsNonDeterministicFunction(*it->second.expression, context_for_defaults)
            || std::ranges::any_of(required_columns.requiredColumns(), is_non_deterministic);
        visited.emplace(it->first, result);
        return result;
    };

    NameSet result;
    for (const auto & name : column_names)
    {
        if (is_non_deterministic(name))
            result.insert(name);
    }
    return result;
}

}
