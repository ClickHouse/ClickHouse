#include <Storages/MergeTree/PartitionOfAdoptedParts.h>

#include <Columns/ColumnConst.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/SessionTimezoneBlockerInThread.h>
#include <Common/quoteString.h>
#include <Core/Range.h>
#include <Core/SettingsEnums.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <unordered_set>
#include <vector>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Whether every value of a column of this type is inside the range of the min-max index.
/// It is so only for the types with a total order that `IColumn::getExtremes` follows: it skips NaN in a column
/// of floating-point numbers, calculates the bounds of every element of a `Tuple` separately,
/// and does not calculate anything for the types like `Variant` and `Dynamic`.
/// Moreover, equal bounds of such a type mean that the column has a single value.
///
/// A `Nullable` column is not accepted: the index of a part with NULL has an infinite bound, but a part that was written
/// by an old version may not have it (see `MergeTreePartMinMaxIndex::update`), and such a part is not told from a part without NULL.
bool isBoundedByMinMaxIndex(const DataTypePtr & type)
{
    if (isNullableOrLowCardinalityNullable(type))
        return false;

    const WhichDataType which(removeLowCardinality(type));
    return which.isInteger()
        || which.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64()
        || which.isEnum()
        || which.isDecimal()
        || which.isStringOrFixedString()
        || which.isUUID()
        || which.isIPv4()
        || which.isIPv6();
}

/// Whether the expression uses only the columns from `columns`.
bool usesOnlyColumns(const ActionsDAG::Node & expression, const NameSet & columns)
{
    std::vector<const ActionsDAG::Node *> stack{&expression};
    std::unordered_set<const ActionsDAG::Node *> visited;
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (!visited.insert(node).second)
            continue;

        if (node->type == ActionsDAG::ActionType::INPUT && !columns.contains(node->result_name))
            return false;

        for (const auto * child : node->children)
            stack.push_back(child);
    }
    return true;
}

}

std::optional<MergeTreePartition> tryGetPartitionOfAdoptedParts(
    const MergeTreeData::DataPartsVector & src_parts,
    const MergeTreeData & src_data,
    const StorageMetadataPtr & src_metadata,
    const StorageMetadataPtr & dst_metadata,
    ContextPtr context,
    String & reason)
{
    if (dst_metadata->hasPartitionKey() && src_parts.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find a partition for an empty set of data parts");

    const auto src_minmax_columns = MergeTreeData::getMinMaxColumns(
        *src_metadata, src_data.getSettings(), MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY);

    /// The range of a column in all parts.
    auto get_range = [&](const NameAndTypePair & column, String & reason_of_no_range) -> std::optional<Range>
    {
        size_t position = 0;
        auto it = src_minmax_columns.begin();
        while (it != src_minmax_columns.end() && it->name != column.name)
        {
            ++it;
            ++position;
        }

        if (it == src_minmax_columns.end())
        {
            reason_of_no_range = fmt::format(
                "the partition key of the destination table uses column {}, and the partition key of the source table does not",
                backQuote(column.name));
            return {};
        }

        if (!it->type->equals(*column.type))
        {
            reason_of_no_range = fmt::format(
                "the values of column {} of type {} are not bounded by the min-max index of a data part",
                backQuote(column.name), column.type->getName());
            return {};
        }

        std::optional<Range> range;
        for (const auto & part : src_parts)
        {
            const auto index = part->getMinMaxIndex();
            if (!index->initialized || position >= index->hyperrectangle.size())
            {
                reason_of_no_range = fmt::format("data part {} has no min-max index for column {}", part->name, backQuote(column.name));
                return {};
            }

            /// A bound is infinite if the range is not known.
            const Range & part_range = index->hyperrectangle[position];
            if (part_range.left.isNull() || part_range.right.isNull())
            {
                reason_of_no_range = fmt::format("data part {} has no min-max index for column {}", part->name, backQuote(column.name));
                return {};
            }

            if (!range)
            {
                range = part_range;
            }
            else
            {
                if (accurateLess(part_range.left, range->left))
                    range->left = part_range.left;
                if (accurateLess(range->right, part_range.right))
                    range->right = part_range.right;
            }
        }

        return range;
    };

    return tryGetPartitionOfAdoptedParts(get_range, dst_metadata, context, reason);
}

std::optional<MergeTreePartition> tryGetPartitionOfAdoptedParts(
    const RangeOfAdoptedPartsGetter & get_range,
    const StorageMetadataPtr & dst_metadata,
    ContextPtr context,
    String & reason)
{
    /// A table without a partition key has one partition, and every part belongs to it.
    if (!dst_metadata->hasPartitionKey())
        return MergeTreePartition{};

    /// The partition and its proof use the time zone of merges, as `MergeTreePartition::create` does.
    SessionTimezoneBlockerInThread session_timezone_blocker;

    /// The partition key the values of a partition are calculated with, see `MergeTreePartition::create`.
    const auto partition_key = MergeTreePartition::adjustPartitionKey(dst_metadata, context);
    const NamesAndTypesList & key_columns = partition_key.expression->getRequiredColumnsWithTypes();
    if (key_columns.empty())
    {
        reason = "the partition key of the destination table uses no columns";
        return {};
    }

    /// The ranges of the columns of the partition key in all parts.
    Hyperrectangle hyperrectangle;
    DataTypes types;
    hyperrectangle.reserve(key_columns.size());
    types.reserve(key_columns.size());

    for (const auto & column : key_columns)
    {
        auto range = get_range(column, reason);
        if (!range)
            return {};

        if (!isBoundedByMinMaxIndex(column.type))
        {
            reason = fmt::format(
                "the values of column {} of type {} are not bounded by the min-max index of a data part",
                backQuote(column.name), column.type->getName());
            return {};
        }

        /// A bound is infinite if the range is not known.
        if (range->left.isNull() || range->right.isNull())
        {
            reason = fmt::format("the data parts have no min-max index for column {}", backQuote(column.name));
            return {};
        }

        hyperrectangle.push_back(std::move(*range));
        types.push_back(column.type);
    }

    /// The partition of the row with the minimum of every column. It is the partition of all rows if the partition is found at all.
    Block block;
    NameSet columns_with_single_value;
    {
        size_t i = 0;
        for (const auto & column : key_columns)
        {
            auto values = column.type->createColumn();
            values->insert(hyperrectangle[i].left);
            block.insert({std::move(values), column.type, column.name});

            if (accurateEquals(hyperrectangle[i].left, hyperrectangle[i].right))
                columns_with_single_value.insert(column.name);
            ++i;
        }
    }

    MergeTreePartition partition;
    partition.create(dst_metadata, std::move(block), 0, context);

    /// An expression of the partition key that uses only the columns with a single value has a single value,
    /// whatever its functions are. For every other expression, prove that the condition `expression = its value in the partition`
    /// is true for all rows inside the ranges of the columns. This is what the index analysis does
    /// to tell whether a query has to read a part, with the same min-max index.
    ActionsDAG dag = partition_key.expression->getActionsDAG().clone();
    ActionsDAG::NodeRawConstPtrs conjuncts;
    const auto function_equals = FunctionFactory::instance().get("equals", context);

    size_t i = 0;
    for (const auto & key_column : partition_key.sample_block)
    {
        const Field & value = partition.value[i];
        const size_t key_column_number = i;
        ++i;

        const auto & key_node = dag.findInOutputs(key_column.name);
        if (usesOnlyColumns(key_node, columns_with_single_value))
            continue;

        /// NULL is not equal to anything, so the condition cannot tell that the partition key is NULL for all rows.
        if (value.isNull())
        {
            reason = fmt::format("the partition key {} of the destination table is NULL", backQuote(key_column.name));
            return {};
        }

        const auto & value_node = dag.addColumn(
            key_column.type->createColumnConst(1, value), key_column.type, fmt::format("__partition_value_{}", key_column_number));
        conjuncts.push_back(&dag.addFunction(function_equals, {&key_node, &value_node}, {}));
    }

    if (conjuncts.empty())
        return partition;

    const ActionsDAG::Node * predicate = conjuncts.size() == 1
        ? conjuncts.front()
        : &dag.addFunction(FunctionFactory::instance().get("and", context), conjuncts, {});

    KeyCondition condition(
        ActionsDAGWithInversionPushDown(predicate, context, /*boolean_context=*/ false),
        context,
        key_columns.getNames(),
        std::make_shared<ExpressionActions>(ActionsDAG(key_columns), ExpressionActionsSettings(context)));
    condition.relaxAtomsOverNaNHidingColumns(types);

    /// A relaxed condition can be reported as true for all rows when it is not, so it proves nothing.
    if (condition.isRelaxed() || condition.checkInHyperrectangle(hyperrectangle, types).can_be_false)
    {
        String ranges;
        size_t column_number = 0;
        for (const auto & column : key_columns)
        {
            if (!ranges.empty())
                ranges += ", ";
            ranges += fmt::format("{} in {}", backQuote(column.name), hyperrectangle[column_number].toString());
            ++column_number;
        }

        reason = fmt::format(
            "cannot prove that all rows belong to one partition of the destination table by the ranges of the columns of its partition key: {}. "
            "The rows belong to different partitions, or a function of the partition key is not monotonic in the range of its argument",
            ranges);
        return {};
    }

    return partition;
}

MergeTreePartition getPartitionOfAdoptedParts(
    const MergeTreeData::DataPartsVector & src_parts,
    const MergeTreeData & src_data,
    const StorageMetadataPtr & src_metadata,
    const MergeTreeData & dst_data,
    const StorageMetadataPtr & dst_metadata,
    ContextPtr context)
{
    String reason;
    auto partition = tryGetPartitionOfAdoptedParts(src_parts, src_data, src_metadata, dst_metadata, context, reason);
    if (!partition)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Tables have different partition key, and data parts of partition {} of table {} cannot be attached to table {}: {}",
            src_parts.front()->info.getPartitionId(),
            src_data.getStorageID().getNameForLogs(),
            dst_data.getStorageID().getNameForLogs(),
            reason);
    return std::move(*partition);
}

}
