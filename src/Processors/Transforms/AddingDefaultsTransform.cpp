#include <Common/typeid_cast.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>

#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSparse.h>
#include <Columns/FilterDescription.h>

#include <Core/callOnTypeIndex.h>
#include <Core/BlockMissingValues.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/NestedUtils.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
    extern const int TYPE_MISMATCH;
}

namespace Setting
{
    extern const SettingsBool analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested;
}


static void checkCalculated(const ColumnWithTypeAndName & col_read,
                            const ColumnWithTypeAndName & col_defaults,
                            size_t defaults_needed)
{
    size_t column_size = col_read.column->size();

    if (column_size != col_defaults.column->size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Mismatch column sizes while adding defaults");

    if (column_size < defaults_needed)
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Unexpected defaults count");

    if (!col_read.type->equals(*col_defaults.type))
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Mismatch column types while adding defaults");
}

static void mixNumberColumns(
    TypeIndex type_idx,
    MutableColumnPtr & column_mixed,
    const ColumnPtr & col_defaults,
    const BlockMissingValues::RowsBitMask & defaults_mask)
{
    auto call = [&](const auto & types)
    {
        using Types = std::decay_t<decltype(types)>;
        using DataType = typename Types::LeftType;

        if constexpr (!std::is_same_v<DataType, DataTypeString> && !std::is_same_v<DataType, DataTypeFixedString>)
        {
            using FieldType = typename DataType::FieldType;
            using ColVecType = ColumnVectorOrDecimal<FieldType>;

            auto col_read = typeid_cast<ColVecType *>(column_mixed.get());
            if (!col_read)
                return false;

            typename ColVecType::Container & dst = col_read->getData();

            if (auto const_col_defs = checkAndGetColumnConst<ColVecType>(col_defaults.get()))
            {
                FieldType value = checkAndGetColumn<ColVecType>(const_col_defs->getDataColumnPtr().get())->getData()[0];

                for (size_t i = 0; i < defaults_mask.size(); ++i)
                    if (defaults_mask[i])
                        dst[i] = value;

                return true;
            }
            if (auto col_defs = checkAndGetColumn<ColVecType>(col_defaults.get()))
            {
                auto & src = col_defs->getData();
                for (size_t i = 0; i < defaults_mask.size(); ++i)
                    if (defaults_mask[i])
                        dst[i] = src[i];

                return true;
            }
        }

        return false;
    };

    if (!callOnIndexAndDataType<void>(type_idx, call))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type on mixNumberColumns");
}

static MutableColumnPtr mixColumns(
    const ColumnWithTypeAndName & col_read,
    const ColumnWithTypeAndName & col_defaults,
    const BlockMissingValues::RowsBitMask & defaults_mask)
{
    size_t column_size = col_read.column->size();
    size_t defaults_needed = defaults_mask.size();

    MutableColumnPtr column_mixed = col_read.column->cloneEmpty();

    for (size_t i = 0; i < defaults_needed; ++i)
    {
        if (defaults_mask[i])
        {
            if (isColumnConst(*col_defaults.column))
                column_mixed->insert((*col_defaults.column)[i]);
            else
                column_mixed->insertFrom(*col_defaults.column, i);
        }
        else
            column_mixed->insertFrom(*col_read.column, i);
    }

    for (size_t i = defaults_needed; i < column_size; ++i)
        column_mixed->insertFrom(*col_read.column, i);

    return column_mixed;
}

/// The column of `columns` or `available_columns` that `name` is or is a subcolumn of, exact names first.
static String getColumnOfSubcolumn(const ColumnsDescription & columns, const Block & available_columns, const String & name)
{
    if (columns.has(name) || available_columns.has(name))
        return name;

    for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(name))
    {
        DataTypePtr type;
        if (const auto * column = columns.tryGet(String(column_name)))
            type = column->type;
        else if (const auto * available = available_columns.findByName(column_name))
            type = available->type;
        if (type && type->tryGetSubcolumnType(subcolumn_name))
            return String(column_name);
    }
    return name;
}

/// Columns that the default of `column_name` reads: directly, through a subcolumn, or through columns absent from
/// `available_columns`, whose defaults are inlined into the evaluation.
static NameSet getColumnsReadByDefault(
    const String & column_name,
    const ColumnsDescription & columns,
    const ColumnDefaults & column_defaults,
    const Block & available_columns,
    bool allow_compound_nested_members)
{
    NameSet result;
    NameSet visited{column_name};
    VectorWithMemoryTracking<ASTPtr> expressions{column_defaults.at(column_name).expression};
    while (!expressions.empty())
    {
        auto expression = expressions.back()->clone();
        expressions.pop_back();

        RequiredSourceColumnsVisitor::Data data;
        RequiredSourceColumnsVisitor(data).visit(expression);
        for (const auto & required : data.requiredColumns())
        {
            Names names{getColumnOfSubcolumn(columns, available_columns, required)};
            if (!columns.has(names.front()) && !available_columns.has(names.front()))
                for (const auto & column : columns.getFlattenedNested(required, allow_compound_nested_members))
                    names.push_back(column.name);
            for (const auto & name : names)
            {
                if (!visited.insert(name).second)
                    continue;

                result.insert(name);
                if (available_columns.has(name))
                    continue;
                if (auto it = column_defaults.find(name); it != column_defaults.end())
                    expressions.push_back(it->second.expression);
            }
        }
    }
    return result;
}


AddingDefaultsTransform::AddingDefaultsTransform(
    SharedHeader header,
    const ColumnsDescription & columns_,
    IInputFormat & input_format_,
    ContextPtr context_,
    const NamesAndTypesList & extra_inputs_,
    GetExtraInputs get_extra_inputs_,
    const NamesAndTypesList * requested_columns_)
    : ISimpleTransform(header, header, true)
    , columns(columns_)
    , column_defaults(columns.getDefaults())
    , input_format(input_format_)
    , context(context_)
    , get_extra_inputs(std::move(get_extra_inputs_))
    , available_columns(*header)
{
    for (const auto & column : extra_inputs_)
        available_columns.insert({column.type->createColumn(), column.type, column.name});

    if (requested_columns_)
    {
        columns_to_fill.emplace();
        for (const auto & column : *requested_columns_)
            columns_to_fill->insert(column.getNameInStorage());
    }
}


void AddingDefaultsTransform::onCancel() noexcept
{
    ISimpleTransform::onCancel();

    ExpressionActionsPtr actions;
    {
        std::lock_guard lock(current_actions_mutex);
        actions = current_actions;
    }

    if (!actions)
        return;

    for (const auto & node : actions->getNodes())
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION && node.function)
            node.function->cancelExecution();
    }
}


void AddingDefaultsTransform::transform(Chunk & chunk)
{
    if (column_defaults.empty())
        return;

    const auto * block_missing_values = input_format.getMissingValues();
    /// `BlockMissingValues::empty` is also true when the mask holds no columns at all, where the lookups below would be out of range.
    if (!block_missing_values || block_missing_values->empty())
        return;

    const auto & header = getOutputPort().getHeader();
    size_t num_rows = chunk.getNumRows();
    auto res = header.cloneWithColumns(chunk.detachColumns());

    /// Identify columns that need defaults computed
    VectorWithMemoryTracking<std::pair<String, size_t>> columns_needing_defaults;
    for (const auto & [col_name, col_default] : column_defaults)
    {
        if (!res.has(col_name))
            continue;
        size_t column_idx = res.getPositionByName(col_name);
        if (block_missing_values->hasDefaultBits(column_idx))
            columns_needing_defaults.emplace_back(col_name, column_idx);
    }

    const bool allow_compound_nested_members = context->getSettingsRef()[Setting::analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested];
    if (columns_to_fill)
    {
        NameSet needing;
        for (const auto & [col_name, col_idx] : columns_needing_defaults)
            needing.insert(col_name);
        NameSet needed;
        VectorWithMemoryTracking<String> to_visit;
        for (const auto & [col_name, col_idx] : columns_needing_defaults)
            if (columns_to_fill->contains(col_name) && needed.insert(col_name).second)
                to_visit.push_back(col_name);
        while (!to_visit.empty())
        {
            const String name = std::move(to_visit.back());
            to_visit.pop_back();
            for (const auto & read : getColumnsReadByDefault(name, columns, column_defaults, available_columns, allow_compound_nested_members))
                if (needing.contains(read) && needed.insert(read).second)
                    to_visit.push_back(read);
        }
        std::erase_if(columns_needing_defaults, [&](const auto & column) { return !needed.contains(column.first); });
    }

    if (columns_needing_defaults.empty())
    {
        chunk.setColumns(res.getColumns(), num_rows);
        return;
    }

    /// Build dependency graph: for each column needing defaults, find which other
    /// columns (that also need defaults) its default expression depends on.
    /// This is needed because if column `s` has DEFAULT concat('test', CAST(n, 'String'))
    /// and column `n` has DEFAULT 42, when inserting {"n": 2} we need to first compute
    /// n's defaults (for rows where n is missing), mix them into the block, and only
    /// then compute s's defaults so that s can see the correct values of n.
    UnorderedMapWithMemoryTracking<String, NameSet> dependencies;
    UnorderedSetWithMemoryTracking<String> columns_needing_defaults_set;
    for (const auto & [col_name, col_idx] : columns_needing_defaults)
        columns_needing_defaults_set.insert(col_name);

    NameSet read_by_defaults;
    for (const auto & [col_name, col_idx] : columns_needing_defaults)
    {
        NameSet deps;
        for (const auto & read : getColumnsReadByDefault(col_name, columns, column_defaults, available_columns, allow_compound_nested_members))
        {
            if (columns_needing_defaults_set.contains(read))
                deps.insert(read);
            read_by_defaults.insert(read);
        }
        dependencies[col_name] = std::move(deps);
    }

    const ColumnsWithTypeAndName extra_inputs = get_extra_inputs ? get_extra_inputs(read_by_defaults, num_rows) : ColumnsWithTypeAndName{};

    /// Process columns in dependency order (topological sort).
    /// In each iteration, process columns whose dependencies have all been satisfied.
    UnorderedSetWithMemoryTracking<String> processed;
    UnorderedMapWithMemoryTracking<size_t, MutableColumnPtr> mixed_columns;

    while (processed.size() < columns_needing_defaults.size())
    {
        /// Find columns ready to process (all dependencies satisfied)
        VectorWithMemoryTracking<std::pair<String, size_t>> ready;
        for (const auto & [col_name, col_idx] : columns_needing_defaults)
        {
            if (processed.contains(col_name))
                continue;

            bool all_deps_ready = true;
            for (const auto & dep : dependencies[col_name])
            {
                if (!processed.contains(dep))
                {
                    all_deps_ready = false;
                    break;
                }
            }
            if (all_deps_ready)
                ready.emplace_back(col_name, col_idx);
        }

        if (ready.empty())
        {
            /// Circular dependency detected - process all remaining columns together
            /// to preserve old behavior for edge cases
            for (const auto & [col_name, col_idx] : columns_needing_defaults)
            {
                if (!processed.contains(col_name))
                    ready.emplace_back(col_name, col_idx);
            }
        }

        /// Build evaluate_block: start from res (which has updated values from previous iterations),
        /// then remove only the columns we're computing defaults for in this iteration
        Block evaluate_block{res};
        for (const auto & column : extra_inputs)
            evaluate_block.insert(column);
        NamesAndTypesList required_columns_list;

        for (const auto & [col_name, col_idx] : ready)
        {
            if (evaluate_block.has(col_name))
                evaluate_block.erase(col_name);
            const auto & col = header.getByPosition(col_idx);
            required_columns_list.emplace_back(col.name, col.type);
        }

        if (!evaluate_block.columns())
            evaluate_block.insert({ColumnConst::create(ColumnUInt8::create(1, static_cast<UInt8>(0)), num_rows),
                                   std::make_shared<DataTypeUInt8>(), "_dummy"});

        /// Evaluate defaults for the ready columns
        auto dag = evaluateMissingDefaults(evaluate_block, required_columns_list, columns, context, false);
        if (dag)
        {
            auto extracting_subcolumns_dag = createSubcolumnsExtractionActions(available_columns, dag->getRequiredColumnsNames(), context);
            auto actions = std::make_shared<ExpressionActions>(
                ActionsDAG::merge(std::move(extracting_subcolumns_dag), std::move(*dag)),
                ExpressionActionsSettings(context, CompileExpressions::yes), true);

            /// Publish the actions before anything can observe the cancellation, so that a
            /// concurrent `onCancel` can always forward `cancelExecution` into a function that is
            /// about to run or already running. Publishing after the check below would leave a
            /// window where `onCancel` sees no actions and the evaluation still starts one action.
            {
                std::lock_guard lock(current_actions_mutex);
                current_actions = actions;
            }

            /// The task can be dispatched before the query is cancelled and start running after it:
            /// skip the whole default evaluation instead of running one action of it. A cancellation
            /// landing after this check reaches the running function through the published actions,
            /// if it supports interruption.
            if (isCancelled())
            {
                {
                    std::lock_guard lock(current_actions_mutex);
                    current_actions.reset();
                }
                chunk.setColumns(getOutputPort().getHeader().cloneEmptyColumns(), 0);
                return;
            }

            actions->execute(evaluate_block, false, false, &getCancellationFlag());

            {
                std::lock_guard lock(current_actions_mutex);
                current_actions.reset();
            }

            if (isCancelled())
            {
                chunk.setColumns(getOutputPort().getHeader().cloneEmptyColumns(), 0);
                return;
            }
        }

        /// Mix the computed defaults back into res
        for (const auto & [col_name, col_idx] : ready)
        {
            if (!evaluate_block.has(col_name))
            {
                processed.insert(col_name);
                continue;
            }

            const auto & column_def = evaluate_block.getByName(col_name);
            ColumnWithTypeAndName & column_read = res.getByPosition(col_idx);
            const auto & defaults_mask = block_missing_values->getDefaultsBitmask(col_idx);

            checkCalculated(column_read, column_def, defaults_mask.size());

            if (!defaults_mask.empty())
            {
                column_read.column = removeSpecialRepresentations(column_read.column);
                auto column_def_cleaned = removeSpecialRepresentations(column_def.column);

                /// TODO: FixedString
                if (isColumnedAsNumber(column_read.type) || isDecimal(column_read.type))
                {
                    MutableColumnPtr column_mixed = IColumn::mutate(std::move(column_read.column));
                    mixNumberColumns(column_read.type->getTypeId(), column_mixed, column_def_cleaned, defaults_mask);
                    column_read.column = std::move(column_mixed);
                }
                else
                {
                    ColumnWithTypeAndName column_def_for_mix{column_def_cleaned, column_def.type, column_def.name};
                    MutableColumnPtr column_mixed = mixColumns(column_read, column_def_for_mix, defaults_mask);
                    mixed_columns.emplace(col_idx, std::move(column_mixed));
                }
            }

            processed.insert(col_name);
        }

        /// Apply non-numeric mixed columns to res after each iteration
        /// so they're available for the next iteration's evaluate_block
        if (!mixed_columns.empty())
        {
            MutableColumns mutation = res.mutateColumns();
            for (auto & [position, mixed_col] : mixed_columns)
                mutation[position] = std::move(mixed_col);
            res.setColumns(std::move(mutation));
            mixed_columns.clear();
        }
    }

    chunk.setColumns(res.getColumns(), num_rows);
}

}
