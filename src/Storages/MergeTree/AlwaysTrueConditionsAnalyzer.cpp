#include <Storages/MergeTree/AlwaysTrueConditionsAnalyzer.h>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/SettingsEnums.h>
#include <DataTypes/IDataType.h>
#include <Functions/indexHint.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreePartMinMaxIndex.h>
#include <Storages/MergeTree/PartPrewhere.h>
#include <Storages/Statistics/StatisticsPartPruner.h>
#include <Storages/StorageInMemoryMetadata.h>


namespace DB
{

namespace
{

void collectInputs(const ActionsDAG::Node & node, NameSet & inputs, UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & visited)
{
    if (!visited.insert(&node).second)
        return;
    if (node.type == ActionsDAG::ActionType::INPUT)
        inputs.insert(node.result_name);
    for (const auto * child : node.children)
        collectInputs(*child, inputs, visited);

    /// `indexHint` has no children, its arguments are a separate DAG that the indexes analyze.
    if (node.type == ActionsDAG::ActionType::FUNCTION)
        if (const auto * index_hint = FunctionIndexHint::tryGet(node.function_base))
            for (const auto * argument : index_hint->getActions().getOutputs())
                collectInputs(*argument, inputs, visited);
}

}

AlwaysTrueConditionsAnalyzer::AlwaysTrueConditionsAnalyzer(
    const ActionsDAG::Node & predicate,
    const StorageMetadataPtr & metadata,
    const MergeTreeSettingsPtr & data_settings,
    const ContextPtr & context,
    bool use_statistics)
    : conjuncts(getPrewhereConjuncts(predicate))
{
    NameSet all_inputs;
    conjunct_inputs.reserve(conjuncts.size());
    for (const auto * conjunct : conjuncts)
    {
        conjunct_names.push_back(conjunct->result_name);
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
        auto & inputs = conjunct_inputs.emplace_back();
        collectInputs(*conjunct, inputs, visited);
        all_inputs.insert(inputs.begin(), inputs.end());
    }

    /// The columns with a range in a part: the partition key columns, by their slot in the part's min-max index,
    /// and the columns with min/max statistics.
    const auto minmax_columns = MergeTreeData::getMinMaxColumns(*metadata, data_settings, MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY);
    num_minmax_columns = minmax_columns.size();
    const auto & columns = metadata->getColumns();
    for (const auto & name : all_inputs)
    {
        const auto * column = columns.tryGet(name);
        if (!column)
            continue;

        /// `getExtremes` leaves out the values with a NULL or a NaN nested in an array, a map or a tuple, and
        /// such a value can fail a comparison that both bounds satisfy. So only columns of simple types are used.
        const auto type = removeLowCardinalityAndNullable(column->type);
        if (type->haveSubtypes() || isDynamic(type))
            continue;

        KeyColumn key_column;
        key_column.name = name;
        key_column.type = column->type;
        size_t slot = 0;
        for (const auto & minmax_column : minmax_columns)
        {
            if (minmax_column.name == name)
            {
                key_column.minmax_slot = slot;
                break;
            }
            ++slot;
        }
        key_column.has_statistics = use_statistics && statisticsHasMinMaxForPartPruning(column->statistics);
        if (!key_column.minmax_slot && !key_column.has_statistics)
            continue;

        key_columns.push_back(std::move(key_column));
    }

    if (key_columns.empty())
        return;

    NamesAndTypesList key_names_and_types;
    for (const auto & key_column : key_columns)
    {
        key_names_and_types.emplace_back(key_column.name, key_column.type);
        key_types.push_back(key_column.type);
    }
    const Names key_names = key_names_and_types.getNames();

    for (size_t i = 0; i < conjuncts.size() && i < max_conjuncts; ++i)
    {
        /// A number of another type used as a condition is left alone.
        if (!WhichDataType(removeLowCardinalityAndNullable(conjuncts[i]->result_type)).isUInt8())
            continue;

        /// Only the sets of `IN` that are already built are used, a subquery is not run for the proof.
        auto condition = std::make_unique<KeyCondition>(
            ActionsDAGWithInversionPushDown(conjuncts[i], context, /*boolean_context=*/ true),
            context,
            key_names,
            std::make_shared<ExpressionActions>(ActionsDAG(key_names_and_types)),
            /*single_point_=*/ false,
            /*skip_analysis_=*/ false,
            /*require_ready_sets_=*/ true);

        /// The min-max index and the statistics are aggregated by `getExtremes`, which skips NaN.
        condition->relaxAtomsOverNaNHidingColumns(key_types);

        /// A relaxed condition can be reported as true for all rows when it is not, so it proves nothing.
        if (condition->isRelaxed() || condition->alwaysUnknownOrTrue())
            continue;

        for (size_t key_index : condition->getUsedColumns())
        {
            if (key_columns[key_index].minmax_slot)
                uses_minmax = true;
            if (key_columns[key_index].has_statistics)
                statistics_columns.insert(key_columns[key_index].name);
        }

        candidates |= Mask{1} << i;
        conditions.emplace_back(i, std::move(condition));
    }
}

std::optional<AlwaysTrueConditionsAnalyzer::Mask> AlwaysTrueConditionsAnalyzer::getConjunctsReadingColumns(const Names & columns) const
{
    Mask result = 0;
    for (size_t i = 0; i < conjuncts.size(); ++i)
    {
        const bool reads_columns = std::ranges::any_of(conjunct_inputs[i], [&](const String & input)
        {
            return std::ranges::any_of(columns, [&](const String & column)
            {
                return input == column || (input.starts_with(column) && input.size() > column.size() && input[column.size()] == '.');
            });
        });

        if (!reads_columns)
            continue;

        if (i >= max_conjuncts || !(candidates & (Mask{1} << i)))
            return std::nullopt;

        result |= Mask{1} << i;
    }

    if (!result)
        return std::nullopt;
    return result;
}

AlwaysTrueConditionsAnalyzer::Mask AlwaysTrueConditionsAnalyzer::prove(const IMergeTreeDataPart & part, bool statistics_describe_read_values) const
{
    /// The min-max index of a projection part is the one of its parent part.
    if (!candidates || part.isProjectionPart() || part.isEmpty())
        return 0;

    MergeTreePartMinMaxIndexPtr minmax_index;
    if (uses_minmax)
    {
        minmax_index = part.getMinMaxIndex();
        if (minmax_index && (!minmax_index->initialized || minmax_index->hyperrectangle.size() < num_minmax_columns))
            minmax_index = nullptr;
    }

    std::optional<Estimates> estimates;
    if (statistics_describe_read_values && !statistics_columns.empty())
        estimates = part.tryGetEstimatesFromMemory(statistics_columns);

    Hyperrectangle hyperrectangle;
    hyperrectangle.reserve(key_columns.size());
    bool has_bound = false;

    for (const auto & key_column : key_columns)
    {
        const bool is_nullable = isNullableOrLowCardinalityNullable(key_column.type);
        std::optional<Range> range;

        /// Both describe the values as they are stored in the part, which a read converts to the current type.
        const auto part_column = part.tryGetColumn(key_column.name);
        if (part_column && isRepresentationPreservingConversion(part_column->type.get(), key_column.type.get()))
        {
            if (minmax_index && key_column.minmax_slot)
            {
                range = minmax_index->hyperrectangle[*key_column.minmax_slot];
            }
            else if (estimates && key_column.has_statistics)
            {
                auto it = estimates->find(key_column.name);
                if (it != estimates->end() && it->second.min_max_covers_all_values && it->second.null_count_covers_all_rows)
                    range = createRangeFromEstimate(it->second, is_nullable);
            }
        }

        if (range)
        {
            has_bound = true;
            hyperrectangle.push_back(std::move(*range));
        }
        else
        {
            hyperrectangle.push_back(is_nullable ? Range::createWholeUniverse() : Range::createWholeUniverseWithoutNull());
        }
    }

    if (!has_bound)
        return 0;

    Mask proven = 0;
    for (const auto & [index, condition] : conditions)
    {
        if (!condition->checkInHyperrectangle(hyperrectangle, key_types).can_be_false)
            proven |= Mask{1} << index;
    }
    return proven;
}

bool AlwaysTrueConditionsAnalyzer::statisticsDescribeReadValues(const AlterConversions & alter_conversions)
{
    return !alter_conversions.hasMutations() && !alter_conversions.hasPatches() && alter_conversions.getColumnsInvalidatingIndexes().empty();
}

String AlwaysTrueConditionsAnalyzer::describe(Mask mask) const
{
    String result;
    for (size_t i = 0; i < conjuncts.size() && i < max_conjuncts; ++i)
    {
        if (!(mask & (Mask{1} << i)))
            continue;
        if (!result.empty())
            result += ", ";
        result += conjunct_names[i];
    }
    return result;
}

}
