#include <Processors/Formats/Impl/MCAPFilter.h>

#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Core/Block.h>
#include <DataTypes/Utils.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatSettings.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Formats/Impl/MCAPColumns.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/VirtualColumnUtils.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

bool canThrow(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.column)
        return false;

    /// The logical functions take only numbers, but they do not tell that they cannot throw.
    const String name = node.function_base->getName();
    if (name == "and" || name == "or" || name == "not")
        return false;

    DataTypesWithConstInfo arguments;
    arguments.reserve(node.children.size());
    for (const auto * child : node.children)
        arguments.push_back({child->result_type, child->column != nullptr, child->column.get()});
    return node.function_base->canThrow(arguments);
}

}

MCAPFilter::MCAPFilter(const Block & header, const FormatSettings & format_settings, FormatFilterInfo * filter_info)
    : topic(format_settings.mcap.topic)
    , cast_settings(getMCAPCastSettings(format_settings))
{
    if (!filter_info || !filter_info->filter_actions_dag)
        return;

    initKeyCondition(header, *filter_info);
    initChannelCondition(*filter_info);
}

void MCAPFilter::initChannelCondition(const FormatFilterInfo & filter_info)
{
    const auto context = filter_info.context.lock();
    if (!context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Context has expired");

    /// A channel can have no messages, and then an exception for its values is not an error of the query. So the parts of the
    /// condition that can throw are left to the filter of rows.
    Block channel_columns;
    for (const auto & input : filter_info.filter_actions_dag->getRequiredColumns())
    {
        const auto column = tryGetMCAPColumn(input.name);
        if (column && isMCAPChannelColumn(*column) && canBeSafelyCast(getMCAPColumn(*column).type, input.type))
            channel_columns.insert({input.type->createColumn(), input.type, input.name});
    }
    if (channel_columns.empty())
        return;

    auto dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(
        filter_info.filter_actions_dag->getOutputs().front(), &channel_columns, context);
    /// The function `in` needs a built set to tell whether it can throw.
    if (!dag || !VirtualColumnUtils::buildSetsForDAG(*dag, context))
        return;

    auto atoms = ActionsDAG::extractConjunctionAtomsInWrittenOrder(dag->getOutputs().front());
    std::erase_if(atoms, [](const auto * atom)
    {
        const auto atom_dag = ActionsDAG::cloneSubDAG({atom}, /*remove_aliases=*/ true);
        return std::ranges::any_of(atom_dag.getNodes(), canThrow);
    });
    if (auto safe_dag = ActionsDAG::buildFilterActionsDAG(atoms))
        channel_condition = std::make_shared<const ExpressionActions>(std::move(*safe_dag), ExpressionActionsSettings(context));
}

void MCAPFilter::initKeyCondition(const Block & header, FormatFilterInfo & filter_info)
{
    filter_info.initKeyConditionOnce(header);
    const auto & condition = filter_info.key_condition;
    const auto & [log_time_name, log_time_type] = getMCAPColumn(MCAPColumn::LogTime);
    const auto * log_time = header.findByName(log_time_name);
    /// The condition gets the times of a chunk in the type of the format.
    if (!condition || condition->alwaysUnknownOrTrue() || !log_time || !log_time->type->equals(*log_time_type))
        return;

    key_condition = condition;
    log_time_key = header.getPositionByName(log_time_name);
    /// The keys are the columns of the header and then the additional columns.
    key_types = header.getDataTypes();
    for (const auto & column : filter_info.additional_columns)
        key_types.push_back(column.type);
}

void MCAPFilter::checkNewChannels(const MCAPChannels & channels)
{
    VectorWithMemoryTracking<UInt32> positions;
    for (size_t i = allowed_channels.size(); i < channels.size(); ++i)
    {
        const bool has_topic = topic.empty() || std::string_view(channels.getChannel(i).topic) == topic;
        allowed_channels.push_back(has_topic);
        if (has_topic)
            positions.push_back(static_cast<UInt32>(i));
    }
    if (!channel_condition || positions.empty())
        return;

    Block block;
    for (const auto & input : channel_condition->getRequiredColumnsWithTypes())
    {
        const MCAPColumn source = *tryGetMCAPColumn(input.name);
        ColumnWithTypeAndName column(createMCAPChannelColumn(source, channels, positions), getMCAPColumn(source).type, input.name);
        castColumnToRequestedType(column, input.type, cast_settings);
        block.insert(std::move(column));
    }

    size_t num_channels = positions.size();
    channel_condition->execute(block, num_channels);
    const auto & result = block.getByName(channel_condition->getActionsDAG().getOutputs().front()->result_name).column;
    const ColumnPtr mask = FilterDescription::preprocessFilterColumn(result);
    const auto & mask_data = assert_cast<const ColumnUInt8 &>(*mask).getData();
    for (size_t i = 0; i < num_channels; ++i)
        allowed_channels[positions[i]] = mask_data[i] != 0;
}

bool MCAPFilter::isChunkNeeded(const MCAPChunkIndex & chunk, const MCAPChannels & channels) const
{
    /// The channels of the chunk are not known if the writer did not write the message indexes.
    const bool has_channel = chunk.channel_ids.empty() || std::ranges::any_of(chunk.channel_ids, [&](UInt16 id)
    {
        return allowed_channels[channels.findChannel(id)];
    });
    if (!has_channel || !key_condition)
        return has_channel;

    Hyperrectangle ranges(key_types.size(), Range::createWholeUniverse());
    ranges[log_time_key] = Range(
        FieldRef(DecimalField<DateTime64>(mcapTimeToDateTime64(chunk.message_start_time), 9)), true,
        FieldRef(DecimalField<DateTime64>(mcapTimeToDateTime64(chunk.message_end_time), 9)), true);
    return key_condition->checkInHyperrectangle(ranges, key_types).can_be_true;
}

}
